#include "rt/reactor.h"

#include <cstdio>

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

namespace nvosd::rt {

namespace {
thread_local Reactor* tls_reactor = nullptr;
// epoll user data for the aio eventfd; fd watches use the FdWatch pointer.
constexpr uint64_t kAioTag = 1;
constexpr uint64_t kPostTag = 2;

[[noreturn]] void fail(const char* what, int err) {
  throw std::runtime_error(std::string(what) + ": " + std::strerror(err));
}
}  // namespace

Reactor::Reactor(ReactorOptions opts) : opts_(opts) {
  if (tls_reactor) throw std::logic_error("one Reactor per thread");
  epfd_ = epoll_create1(EPOLL_CLOEXEC);
  if (epfd_ < 0) fail("epoll_create1", errno);
  aio_efd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (aio_efd_ < 0) fail("eventfd", errno);
  if (int r = io_setup(opts_.aio_depth, &aio_); r < 0) fail("io_setup", -r);
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.u64 = kAioTag;
  if (epoll_ctl(epfd_, EPOLL_CTL_ADD, aio_efd_, &ev) < 0) fail("epoll_ctl", errno);
  post_efd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (post_efd_ < 0) fail("eventfd", errno);
  ev.data.u64 = kPostTag;
  if (epoll_ctl(epfd_, EPOLL_CTL_ADD, post_efd_, &ev) < 0) fail("epoll_ctl", errno);
  tls_reactor = this;
}

Reactor::~Reactor() {
  if (aio_) io_destroy(aio_);
  if (aio_efd_ >= 0) close(aio_efd_);
  if (post_efd_ >= 0) close(post_efd_);
  if (epfd_ >= 0) close(epfd_);
  tls_reactor = nullptr;
}

Reactor& Reactor::current() {
  if (!tls_reactor) throw std::logic_error("no Reactor on this thread");
  return *tls_reactor;
}

void Reactor::add_timer(Clock::time_point t, std::coroutine_handle<> h) {
  timers_.push(Timer{t, timer_seq_++, h});
}

void Reactor::run_timers() {
  auto now = Clock::now();
  while (!timers_.empty() && timers_.top().t <= now) {
    ready_.push_back(timers_.top().h);
    timers_.pop();
  }
}

FdWatch& Reactor::watch(int fd) {
  auto [it, inserted] = fds_.try_emplace(fd, nullptr);
  if (!inserted) throw std::logic_error("fd already watched");
  it->second.reset(new FdWatch(fd));
  epoll_event ev{};
  ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
  ev.data.ptr = it->second.get();
  if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
    int e = errno;
    fds_.erase(it);
    fail("epoll_ctl add", e);
  }
  return *it->second;
}

void Reactor::unwatch(int fd) {
  epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
  fds_.erase(fd);
}

bool Reactor::AioOp::await_suspend(std::coroutine_handle<> handle) {
  h = handle;
  cb.data = this;
  io_set_eventfd(&cb, r.aio_efd_);
  if (r.aio_inflight_ >= r.opts_.aio_depth || !r.aio_pending_.empty()) {
    r.aio_pending_.push_back(this);  // FIFO behind earlier waiters
    return true;
  }
  if (r.submit_aio(this)) return true;
  return false;  // resume at once with the error in res
}

// Returns true if the op was submitted or queued; false with op->res set
// on a hard error.
bool Reactor::submit_aio(AioOp* op) {
  iocb* p = &op->cb;
  int n = io_submit(aio_, 1, &p);
  if (n == 1) {
    ++aio_inflight_;
    return true;
  }
  if (n == -EAGAIN || n == 0) {  // kernel queue full: retry on completion
    aio_pending_.push_front(op);
    return true;
  }
  op->res = n;
  return false;
}

void Reactor::submit_pending_aio() {
  while (!aio_pending_.empty() && aio_inflight_ < opts_.aio_depth) {
    AioOp* op = aio_pending_.front();
    aio_pending_.pop_front();
    if (!submit_aio(op)) {
      ready_.push_back(op->h);  // hard error: resume with op->res
      continue;
    }
    if (!aio_pending_.empty() && aio_pending_.front() == op) break;  // EAGAIN
  }
}

Reactor::AioOp Reactor::pwrite(int fd, const void* buf, size_t len, uint64_t off) {
  AioOp op{*this, {}, 0, {}};
  io_prep_pwrite(&op.cb, fd, const_cast<void*>(buf), len, off);
  return op;
}
Reactor::AioOp Reactor::pread(int fd, void* buf, size_t len, uint64_t off) {
  AioOp op{*this, {}, 0, {}};
  io_prep_pread(&op.cb, fd, buf, len, off);
  return op;
}
Reactor::AioOp Reactor::pwritev(int fd, const iovec* iov, int iovcnt, uint64_t off) {
  AioOp op{*this, {}, 0, {}};
  io_prep_pwritev(&op.cb, fd, iov, iovcnt, off);
  return op;
}
Reactor::AioOp Reactor::fdatasync(int fd) {
  AioOp op{*this, {}, 0, {}};
  io_prep_fdsync(&op.cb, fd);
  return op;
}

void Reactor::post(std::function<void()> fn) {
  {
    std::lock_guard l(post_lock_);
    posted_.push_back(std::move(fn));
  }
  have_posted_.store(true, std::memory_order_release);
  uint64_t one = 1;
  [[maybe_unused]] auto r = ::write(post_efd_, &one, sizeof one);
}

void Reactor::run_posted() {
  if (!have_posted_.load(std::memory_order_acquire)) return;
  std::vector<std::function<void()>> fns;
  {
    std::lock_guard l(post_lock_);
    fns.swap(posted_);
    have_posted_.store(false, std::memory_order_relaxed);
  }
  for (auto& fn : fns) {
    auto t0 = Clock::now();
    fn();
    if (stall_us_) note_stall(t0, nullptr, "posted");
  }
}

// NVOSD_STALL_US=N: report every task that holds the reactor longer than N µs
// (resume functions are code addresses: addr2line -Cf -e BINARY ADDR).
void Reactor::note_stall(Clock::time_point t0, void* fn, const char* what) {
  auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count();
  if (us < stall_us_) return;
  std::fprintf(stderr, "reactor stall %lld us in %s %p\n", (long long)us, what, fn);
}

void Reactor::reap_aio() {
  if (!aio_inflight_) return;
  io_event evs[64];
  timespec zero{0, 0};
  for (;;) {
    int n = io_getevents(aio_, 0, 64, evs, &zero);
    if (n <= 0) break;
    for (int i = 0; i < n; ++i) {
      auto* op = static_cast<AioOp*>(evs[i].data);
      op->res = static_cast<long>(evs[i].res);
      --aio_inflight_;
      ready_.push_back(op->h);
    }
    if (n < 64) break;
  }
}

void Reactor::poll_events(bool block) {
  epoll_event evs[64];
  timespec ts{0, 0};
  timespec* tp = &ts;
  if (block) {
    if (timers_.empty()) {
      tp = nullptr;
    } else {
      auto d = timers_.top().t - Clock::now();
      auto ns = std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::nanoseconds>(d).count());
      ts.tv_sec = ns / 1'000'000'000;
      ts.tv_nsec = ns % 1'000'000'000;
    }
  }
  int n = epoll_pwait2(epfd_, evs, 64, tp, nullptr);
  if (n < 0) {
    if (errno == EINTR) return;
    fail("epoll_pwait2", errno);
  }
  for (int i = 0; i < n; ++i) {
    if (evs[i].data.u64 == kPostTag) {
      uint64_t cnt;
      [[maybe_unused]] auto r = ::read(post_efd_, &cnt, sizeof cnt);
      continue;  // run in run_posted()
    }
    if (evs[i].data.u64 == kAioTag) {
      uint64_t cnt;
      [[maybe_unused]] auto r = ::read(aio_efd_, &cnt, sizeof cnt);
      continue;  // completions are reaped below
    }
    auto* w = static_cast<FdWatch*>(evs[i].data.ptr);
    uint32_t e = evs[i].events;
    if (e & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
      w->rready_ = true;
      if (w->reader_) ready_.push_back(std::exchange(w->reader_, {}));
    }
    if (e & (EPOLLOUT | EPOLLHUP | EPOLLERR)) {
      w->wready_ = true;
      if (w->writer_) ready_.push_back(std::exchange(w->writer_, {}));
    }
  }
}

void Reactor::run() {
  // A stop() requested before run() (e.g. by a coroutine that failed
  // before its first suspension) makes run() return at once.
  for (;;) {
    ++loops_;
    while (!ready_.empty()) {
      auto h = ready_.front();
      ready_.pop_front();
      if (stall_us_) {
        auto t0 = Clock::now();
        void* fn = *static_cast<void**>(h.address());  // the frame's resume function
        h.resume();
        note_stall(t0, fn, "resume");
      } else {
        h.resume();
      }
    }
    if (stopping_) break;
    // (idle check below: nothing can ever wake us)
    if (!keep_alive_ && timers_.empty() && fds_.empty() && !aio_inflight_ &&
        aio_pending_.empty() && !have_posted_.load(std::memory_order_acquire))
      break;
    if (opts_.poll) {
      reap_aio();  // check disk completions without waiting for the eventfd
      poll_events(false);
    } else {
      // Do not sleep with queued aio and nothing in flight to wake us.
      poll_events(aio_pending_.empty() || aio_inflight_ > 0);
    }
    reap_aio();
    submit_pending_aio();
    run_timers();
    run_posted();
  }
  stopping_ = false;  // the reactor may run again
}

}  // namespace nvosd::rt
