#include "rt/reactor.h"

#include <algorithm>
#include <chrono>
#include <cstdio>

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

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
  if (tls_reactor == this) tls_reactor = nullptr;  // else: made on another thread
}

Reactor* Reactor::current_or_null() { return tls_reactor; }

Reactor& Reactor::current() {
  if (!tls_reactor) throw std::logic_error("no Reactor on this thread");
  return *tls_reactor;
}

void Reactor::add_timer(Clock::time_point t, std::coroutine_handle<> h) {
  timers_.push(Timer{t, timer_seq_++, h});
}

void Reactor::add_idle(Clock::time_point due, std::coroutine_handle<> h) {
  // After those due at the same time.
  if (idle_.empty() || idle_.back().due <= due) {
    idle_.push_back({due, h});
    return;
  }
  auto it = idle_.end();
  while (it != idle_.begin() && std::prev(it)->due > due) --it;
  idle_.insert(it, {due, h});
}

// Background work: one task when nothing else is ready, and all those that
// have waited too long.
void Reactor::resume_idle() {
  if (ready_.empty()) {
    ready_.push_back(idle_.front().h);
    idle_.pop_front();
    if (idle_.empty()) return;
  }
  auto now = Clock::now();
  while (!idle_.empty() && idle_.front().due <= now) {
    ready_.push_back(idle_.front().h);
    idle_.pop_front();
  }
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
  auto it = fds_.find(fd);
  if (it == fds_.end()) return;
  // Nothing else would ever resume them (and free their frames).
  if (auto h = it->second->reader_) ready_.push_back(h);
  if (auto h = it->second->writer_) ready_.push_back(h);
  fds_.erase(it);
}

namespace {
IoKind kind_of(const iocb& cb) {
  switch (cb.aio_lio_opcode) {
    case IO_CMD_PREAD: case IO_CMD_PREADV: return IoKind::kRead;
    case IO_CMD_FDSYNC: case IO_CMD_FSYNC: return IoKind::kFlush;
    default: return IoKind::kWrite;
  }
}
uint64_t length(const iocb& cb) {
  if (cb.aio_lio_opcode != IO_CMD_PWRITEV) return cb.u.c.nbytes;
  uint64_t n = 0;
  for (size_t i = 0; i < cb.u.c.nbytes; ++i) n += static_cast<const iovec*>(cb.u.c.buf)[i].iov_len;
  return n;
}
}  // namespace

bool Reactor::AioOp::await_suspend(std::coroutine_handle<> handle) {
  h = handle;
  cb.data = this;
  io_set_eventfd(&cb, r.aio_efd_);
  if (auto f = g_io_faults.take(kind_of(cb))) fault = new IoFaults::Fault(*f);
  // Submitted in a batch once the ready tasks have run (one io_submit for
  // every I/O started in this pass, e.g. a commit's log record and data).
  r.aio_pending_.push_back(this);
  return true;
}

thread_local AioStats g_aio_stats;

void Reactor::show(const Sent& l, IoSign::Oldest& o) {
  constexpr auto relaxed = std::memory_order_relaxed;
  if (l.first) {
    const iocb& cb = l.first->cb;
    o.kind.store(kind_of(cb), relaxed);
    o.off.store(uint64_t(cb.u.c.offset), relaxed);
    o.len.store(length(cb), relaxed);
  }
  o.sent.store(l.first ? l.first->sent : 0, relaxed);
}

void Reactor::link(AioOp* op, int64_t begun, int64_t now) {
  Sent& l = sent_list(*op);
  op->begun = begun;
  op->sent = now;
  op->prev = l.last;
  op->next = nullptr;
  (l.last ? l.last->next : l.first) = op;
  l.last = op;
  if (l.first == op) show(l, &l == &sent_ios_ ? sign_.io : sign_.flush);
}

void Reactor::unlink(AioOp* op) {
  Sent& l = sent_list(*op);
  const bool first = l.first == op;
  (op->prev ? op->prev->next : l.first) = op->next;
  (op->next ? op->next->prev : l.last) = op->prev;
  if (first) show(l, &l == &sent_ios_ ? sign_.io : sign_.flush);
}

// It goes on, with its op->res.
void Reactor::answered(AioOp* op, int64_t now) {
  constexpr auto relaxed = std::memory_order_relaxed;
  if (op->begun > sign_.newest_answered.load(relaxed)) sign_.newest_answered.store(op->begun, relaxed);
  sign_.last_answer.store(now, relaxed);
  unlink(op);
  ready_.push_back(op->h);
}

namespace {
// Tests: a call that does not come back.
void wait_for_fault(IoKind k, const IoFaults::Fault& f) {
  const auto until = Clock::now() + f.delay;
  while (f.what == IoFaults::Fault::kDelay ? Clock::now() < until : !g_io_faults.over(k, f.gen))
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
}
}  // namespace

Reactor::Blocking::Blocking(IoKind k) : r_(Reactor::current_or_null()) {
  if (!r_) return;
  r_->sign_.blocked_kind.store(k, std::memory_order_relaxed);
  r_->sign_.blocked.store(IoSign::ns(Clock::now()), std::memory_order_relaxed);
  if (auto f = g_io_faults.take(k)) wait_for_fault(k, *f);
}
Reactor::Blocking::~Blocking() {
  if (!r_) return;
  constexpr auto relaxed = std::memory_order_relaxed;
  IoSign& s = r_->sign_;
  // An answer as any other: also to what was sent before it, and has none.
  if (const int64_t begun = s.blocked.load(relaxed); begun > s.newest_answered.load(relaxed))
    s.newest_answered.store(begun, relaxed);
  s.last_answer.store(IoSign::ns(Clock::now()), relaxed);
  s.blocked.store(0, relaxed);
}

// Tests: op is one that the disk does not get, or whose answer nobody gets, until
// that is over.
Task<void> Reactor::hold(Reactor& r, AioOp* op) {
  const std::unique_ptr<IoFaults::Fault> f(std::exchange(op->fault, nullptr));
  const IoKind k = kind_of(op->cb);
  const auto until = Clock::now() + f->delay;
  while (f->what == IoFaults::Fault::kDelay ? Clock::now() < until : !g_io_faults.over(k, f->gen))
    co_await r.sleep_for(std::chrono::milliseconds(2));
  if (f->what == IoFaults::Fault::kHold) {
    r.unlink(op);
    r.aio_pending_.push_back(op);
  } else {
    r.answered(op, IoSign::ns(Clock::now()));
  }
}

// Submit queued ops, FIFO, as many as the context has room for, in as few
// io_submit calls as possible. An op the kernel rejects resumes with the
// error; on EAGAIN the rest wait for completions.
void Reactor::submit_pending_aio() {
  constexpr auto relaxed = std::memory_order_relaxed;
  while (!aio_pending_.empty() && aio_inflight_ < opts_.aio_depth) {
    if (AioOp* op = aio_pending_.front(); op->fault && op->fault->what == IoFaults::Fault::kHold) {
      aio_pending_.pop_front();
      const int64_t now = IoSign::ns(Clock::now());
      link(op, now, now);
      spawn(hold(*this, op));
      continue;
    }
    iocb* cbs[64];
    size_t k = std::min<size_t>({aio_pending_.size(), opts_.aio_depth - aio_inflight_, 64});
    uint64_t bytes = 0;
    for (size_t i = 0; i < k; ++i) {
      bytes += length(aio_pending_[i]->cb);
      if (i && bytes > kMaxSubmitBytes) k = i;
      else if (aio_pending_[i]->fault && aio_pending_[i]->fault->what == IoFaults::Fault::kHold) k = i;  // (next pass)
      else cbs[i] = &aio_pending_[i]->cb;
    }
    auto t0 = std::chrono::steady_clock::now();
    const int64_t now = IoSign::ns(t0);
    sign_.blocked_kind.store(IoKind::kSubmit, relaxed);
    sign_.blocked.store(now, relaxed);
    if (auto f = g_io_faults.take(IoKind::kSubmit)) wait_for_fault(IoKind::kSubmit, *f);
    int n = io_submit(aio_, long(k), cbs);
    const int64_t sent = IoSign::ns(std::chrono::steady_clock::now());
    sign_.blocked.store(0, relaxed);
    g_aio_stats.calls++;
    const uint64_t ns = uint64_t(sent - now);
    g_aio_stats.submit_ns += ns;
    if (ns > 20000) {
      g_aio_stats.slow++;
      g_aio_stats.slow_ns += ns;
    }
    if (n > 0) {
      g_aio_stats.n += n;
      aio_inflight_ += n;
      for (int i = 0; i < n; ++i) link(aio_pending_[i], now, sent);
      aio_pending_.erase(aio_pending_.begin(), aio_pending_.begin() + n);
      if (!aio_pending_.empty()) reap_aio();
      continue;
    }
    if (n == -EAGAIN || n == 0) break;  // kernel queue full: retry on completion
    AioOp* op = aio_pending_.front();  // the first op failed
    aio_pending_.pop_front();
    op->res = n;
    ready_.push_back(op->h);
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

bool Reactor::post(std::function<void()> fn) {
  // What this thread's reactor handed us in post_batched() comes first.
  if (Reactor* cur = tls_reactor; cur && cur != this && !cur->outbox_.empty()) cur->flush_outbox(this);
  bool taken;
  post_now(std::move(fn), &taken);
  return taken;
}

void Reactor::post_batched(std::function<void()> fn) {
  Reactor* cur = tls_reactor;
  if (!cur || cur == this || !cur->running_) {
    post(std::move(fn));
    return;
  }
  auto it = std::find_if(cur->outbox_.begin(), cur->outbox_.end(), [this](const Outbox& b) { return b.to == this; });
  if (it == cur->outbox_.end()) it = cur->outbox_.insert(it, Outbox{this, {}});
  it->fns.push_back(std::move(fn));
  if (!std::exchange(cur->outbox_waits_, true)) cur->outbox_since_ = Clock::now();
}

void Reactor::flush_outbox(Reactor* to) {
  bool taken;
  if (!to) outbox_waits_ = false;
  for (auto& b : outbox_) {
    if ((to && b.to != to) || b.fns.empty()) continue;
    auto fns = std::move(b.fns);
    b.fns.clear();
    if (fns.size() == 1) {
      b.to->post_now(std::move(fns[0]), &taken);
    } else {
      b.to->post_now([to = b.to, fns = std::move(fns)]() mutable {
        for (auto& fn : fns) {
          fn();
          to->run_deferred_if_late();
        }
      }, &taken);
    }
  }
}

uint64_t Reactor::posts() {
  std::lock_guard l(post_lock_);
  return posts_;
}

void Reactor::post_now(std::function<void()> fn, bool* taken) {
  {
    std::lock_guard l(post_lock_);
    posted_.push_back(std::move(fn));
    ++posts_;
    *taken = in_run_;
  }
  // seq_cst: pairs with run()'s sleeping_ store then have_posted_ load.
  have_posted_.store(true, std::memory_order_seq_cst);
  // A polling reactor checks have_posted_ on every loop: no wakeup needed
  // (the write is a syscall on another core's hot path), unless it went
  // to sleep after being idle.
  if (opts_.poll && !sleeping_.load(std::memory_order_seq_cst)) return;
  uint64_t one = 1;
  [[maybe_unused]] auto r = ::write(post_efd_, &one, sizeof one);
}

// run() has nothing left to do: end it, unless a post() got in first (it may
// not have set have_posted_ yet). Under the lock, so that every post() is
// either before the end, and run, or after it, and knows.
bool Reactor::end_run_unless_posted() {
  std::lock_guard l(post_lock_);
  if (!posted_.empty()) return false;
  in_run_ = false;
  return true;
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
    run_deferred_if_late();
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
    const int64_t now = IoSign::ns(Clock::now());
    for (int i = 0; i < n; ++i) {
      auto* op = static_cast<AioOp*>(evs[i].data);
      op->res = static_cast<long>(evs[i].res);
      --aio_inflight_;
      if (op->fault) spawn(hold(*this, op));
      else answered(op, now);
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
  if (block) sign_.asleep.store(true, std::memory_order_release);
  int n = epoll_pwait2(epfd_, evs, 64, tp, nullptr);
  if (block) sign_.asleep.store(false, std::memory_order_relaxed);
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

void Reactor::run_deferred() {
  while (!deferred_.empty()) {
    deferred_now_.swap(deferred_);  // (both keep their capacity)
    for (auto& fn : deferred_now_) fn();
    deferred_now_.clear();
  }
  if (outbox_waits_) flush_outbox(nullptr);  // (defers nothing)
}

void Reactor::run() {
  // A stop() requested before run() (e.g. by a coroutine that failed
  // before its first suspension) makes run() return at once.
  struct InRun {  // however run() ends (a posted function may throw)
    Reactor& r;
    explicit InRun(Reactor& re) : r(re) { set(true); }
    ~InRun() { set(false); }
    void set(bool on) {
      r.running_ = on;
      std::lock_guard l(r.post_lock_);
      r.in_run_ = on;
      r.sign_.asleep.store(!on, std::memory_order_release);
    }
  } in_run(*this);
  auto last_work = Clock::now();
  run_deferred();  // from before run()
  for (;;) {
    sign_.loops.store(++loops_, std::memory_order_release);
    bool worked = !ready_.empty();
    while (!ready_.empty()) {
      // Those ready now, then what they deferred (or before, if that takes long: a
      // reply does not wait for all the writes behind it); then those they made ready.
      for (size_t n = ready_.size(); n > 0; --n) {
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
        run_deferred_if_late();
      }
      run_deferred();
    }
    submit_pending_aio();  // the I/O those tasks started, in one batch
    // (ready_ has the tasks whose I/O was refused just now.)
    if (stopping_ && ready_.empty()) break;
    // (idle check below: nothing can ever wake us)
    if (!keep_alive_ && ready_.empty() && timers_.empty() && fds_.empty() && !aio_inflight_ &&
        aio_pending_.empty() && idle_.empty() && !have_posted_.load(std::memory_order_acquire) &&
        end_run_unless_posted())
      break;
    if (opts_.poll) {
      reap_aio();  // check disk completions without waiting for the eventfd
      bool sleep = false;
      if (opts_.poll_idle_us) {
        if (worked) {
          last_work = Clock::now();
        } else if (ready_.empty() && idle_.empty() && (aio_pending_.empty() || aio_inflight_ > 0) &&
                   Clock::now() - last_work >= std::chrono::microseconds(opts_.poll_idle_us)) {
          sleep = true;
        }
      }
      if (sleep) {
        sleeping_.store(true, std::memory_order_seq_cst);
        if (!have_posted_.load(std::memory_order_seq_cst)) poll_events(true);
        sleeping_.store(false, std::memory_order_relaxed);
        last_work = Clock::now();  // poll again for a while after waking
      } else {
        poll_events(false);
      }
    } else {
      // Do not sleep with queued aio and nothing in flight to wake us.
      poll_events(ready_.empty() && idle_.empty() && (aio_pending_.empty() || aio_inflight_ > 0));
    }
    reap_aio();
    submit_pending_aio();
    run_timers();
    run_posted();
    if (!idle_.empty()) resume_idle();
    run_deferred();  // what posted functions and idle tasks deferred
  }
  stopping_ = false;  // the reactor may run again
}

}  // namespace nvosd::rt
