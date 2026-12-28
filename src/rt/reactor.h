// The per-core event loop. One Reactor per thread, never shared.
//
// Backend today: epoll (sockets, eventfd, timers via epoll_pwait2) and libaio
// (O_DIRECT disk I/O, completions signalled on an eventfd). io_uring is the
// planned production backend behind the same interface; it is disabled on
// the development host (kernel.io_uring_disabled=2).
#pragma once

#include <libaio.h>

#include <chrono>
#include <cstdlib>
#include <coroutine>
#include <cstdint>
#include <atomic>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <sys/uio.h>
#include <unordered_map>
#include <vector>

#include "rt/io_faults.h"
#include "rt/io_sign.h"
#include "rt/task.h"

namespace nvosd::rt {

// io_submit cost (debugging): calls and total ns.
struct AioStats {
  uint64_t n = 0, calls = 0, submit_ns = 0;  // I/Os, io_submit calls, ns in them
  uint64_t slow = 0, slow_ns = 0;            // calls over 20 us
};
extern thread_local AioStats g_aio_stats;


using Clock = std::chrono::steady_clock;

class Reactor;

// Readiness state of one non-blocking fd (edge-triggered).
class FdWatch {
 public:
  int fd() const { return fd_; }

  struct Awaiter {
    FdWatch& w;
    bool write;
    bool await_ready() const noexcept { return write ? w.wready_ : w.rready_; }
    void await_suspend(std::coroutine_handle<> h) noexcept {
      (write ? w.writer_ : w.reader_) = h;
    }
    void await_resume() const noexcept {}
  };
  // After a read/write returned EAGAIN: clear readiness, then await.
  Awaiter readable() { rready_ = false; return {*this, false}; }
  Awaiter writable() { wready_ = false; return {*this, true}; }

 private:
  friend class Reactor;
  explicit FdWatch(int fd) : fd_(fd) {}
  int fd_;
  bool rready_ = true, wready_ = true;
  std::coroutine_handle<> reader_, writer_;
};

struct ReactorOptions {
  // Spin instead of sleeping in epoll: lowest latency, burns the core.
  bool poll = false;
  // With poll: sleep in epoll after this long without work (0: never).
  // An idle polling thread slows its hyperthread sibling; a sleeping one
  // costs a wakeup (an eventfd write by the poster) when work arrives.
  unsigned poll_idle_us = 0;
  unsigned aio_depth = 256;
  // What a task defers runs when the tasks ready with it have run, or between two of
  // them once it has waited this long (0: after the task).
  unsigned defer_us = 200;
  // The same for what it hands to other reactors (post_batched()). Shorter: a batch
  // has the work of many clients, some with little under way. And a post costs much less than the write to a socket that defer() is there to save.
  unsigned batch_us = 20;
};

class Reactor {
 public:
  explicit Reactor(ReactorOptions opts = {});
  ~Reactor();
  Reactor(const Reactor&) = delete;
  Reactor& operator=(const Reactor&) = delete;

  // The reactor of the calling thread (must exist).
  static Reactor& current();
  static Reactor* current_or_null();  // null outside reactor threads

  // Run until stop() is called and no work is ready; without keep_alive also
  // until nothing is left that could make work.
  void run();
  void stop() { stopping_ = true; }

  // Resume h on a later loop iteration.
  void schedule(std::coroutine_handle<> h) { ready_.push_back(h); }

  // Thread-safe: run fn on this reactor's thread (the only way other
  // threads, such as Ceph's MonClient, hand work to the reactor). True: a
  // run() is in progress and runs fn before it returns, unless stop() ends
  // it first. False: none is, and fn waits for the next run(). The reactor
  // must outlive the call.
  bool post(std::function<void()> fn);

  // Thread-safe, as post(). From another reactor's thread, while it runs:
  // fn goes at the end of that reactor's round of ready tasks, or between two
  // of them after ReactorOptions::batch_us, in one post() with all it handed
  // to this one until then, in order (also with its
  // plain post()s to this one, which send what it has first). Else post().
  void post_batched(std::function<void()> fn);
  // The post()s taken so far (a batch is one).
  uint64_t posts();

  // On this reactor's thread: run fn once the tasks ready now have run, or
  // between two of them after ReactorOptions::defer_us, in order (e.g. to
  // send in one write what several of them queued); the tasks they made ready
  // run after it. What fn defers runs then too. Runs before run() returns;
  // deferred outside run(), when that starts.
  void defer(std::function<void()> fn) {
    if (deferred_.empty()) deferred_since_ = Clock::now();
    deferred_.push_back(std::move(fn));
  }

  // Keep run() alive with no other work (a daemon's main reactor).
  void keep_alive(bool on) { keep_alive_ = on; }

  // Yield to other ready tasks.
  auto yield() {
    struct A {
      Reactor& r;
      bool await_ready() noexcept { return false; }
      void await_suspend(std::coroutine_handle<> h) { r.schedule(h); }
      void await_resume() noexcept {}
    };
    return A{*this};
  }

  // Background work: resume when the reactor has nothing else to do (a
  // pass that found no ready task), or after max_wait at the latest so
  // that it finishes under full load (shorter for urgent background work:
  // 0 resumes it on the next pass), whatever the others waiting asked for.
  // Each slice between yields should be short: what arrives meanwhile waits
  // for it.
  static constexpr auto kIdleMaxWait = std::chrono::milliseconds(1);
  auto yield_idle(Clock::duration max_wait = kIdleMaxWait) {
    struct A {
      Reactor& r;
      Clock::duration w;
      bool await_ready() noexcept { return false; }
      void await_suspend(std::coroutine_handle<> h) { r.add_idle(Clock::now() + w, h); }
      void await_resume() noexcept {}
    };
    return A{*this, max_wait};
  }

  // Timers.
  auto sleep_until(Clock::time_point t) {
    struct A {
      Reactor& r;
      Clock::time_point t;
      bool await_ready() noexcept { return t <= Clock::now(); }
      void await_suspend(std::coroutine_handle<> h) { r.add_timer(t, h); }
      void await_resume() noexcept {}
    };
    return A{*this, t};
  }
  auto sleep_for(Clock::duration d) { return sleep_until(Clock::now() + d); }

  // Watch a non-blocking fd. The watch lives until unwatch(fd), which
  // resumes the tasks waiting on it: they must check that their fd is still
  // open before they use it (or the watch) again.
  FdWatch& watch(int fd);
  void unwatch(int fd);

  // Disk I/O (fd opened with O_DIRECT; buffers and offsets aligned).
  // Result: bytes transferred, or -errno.
  struct AioOp {
    Reactor& r;
    iocb cb{};
    long res = 0;
    std::coroutine_handle<> h;
    int64_t begun = 0, sent = 0;  // before and after the call that sent it; 0: not yet
    AioOp *prev = nullptr, *next = nullptr;  // sent before and after it, no answer yet
    IoFaults::Fault* fault = nullptr;    // tests
    bool await_ready() noexcept { return false; }
    bool await_suspend(std::coroutine_handle<> handle);
    long await_resume() noexcept { return res; }
  };
  AioOp pwrite(int fd, const void* buf, size_t len, uint64_t off);
  AioOp pread(int fd, void* buf, size_t len, uint64_t off);
  AioOp pwritev(int fd, const iovec* iov, int iovcnt, uint64_t off);
  AioOp fdatasync(int fd);

  // Around a call on this thread that waits for the disk itself, and does not
  // come back before that answers. (Threads without a reactor: nothing.)
  class Blocking {
   public:
    explicit Blocking(IoKind k);
    ~Blocking();
    Blocking(const Blocking&) = delete;

   private:
    Reactor* r_;
  };

  // Counters for tests and metrics.
  uint64_t loops() const { return loops_; }
  // For a thread that watches this one. Goes with the reactor.
  const IoSign& sign() const { return sign_; }

 private:
  void add_timer(Clock::time_point t, std::coroutine_handle<> h);
  void add_idle(Clock::time_point due, std::coroutine_handle<> h);
  void resume_idle();
  void run_timers();
  void reap_aio();
  // Ops started since the last batch, and ops waiting while the context is
  // full (aio_depth in flight).
  void submit_pending_aio();
  // At most so much in one io_submit (or one I/O): the call waits while the device's
  // queue is full, and nobody takes answers meanwhile.
  static constexpr uint64_t kMaxSubmitBytes = 1 << 20;
  void poll_events(bool block);
  // I/Os sent that have no answer yet, in the order they were sent.
  struct Sent {
    AioOp *first = nullptr, *last = nullptr;
  };
  Sent& sent_list(const AioOp& op) { return op.cb.aio_lio_opcode == IO_CMD_FDSYNC ? sent_flushes_ : sent_ios_; }
  void link(AioOp* op, int64_t begun, int64_t now);
  void unlink(AioOp* op);
  void answered(AioOp* op, int64_t now);
  static void show(const Sent& l, IoSign::Oldest& o);
  static Task<void> hold(Reactor& r, AioOp* op);
  void run_posted();
  bool end_run_unless_posted();

  ReactorOptions opts_;
  int epfd_ = -1;
  int aio_efd_ = -1;
  io_context_t aio_ = nullptr;
  unsigned aio_inflight_ = 0;
  std::deque<AioOp*> aio_pending_;
  Sent sent_ios_, sent_flushes_;
  IoSign sign_;
  bool stopping_ = false;
  bool keep_alive_ = false;
  int post_efd_ = -1;
  std::mutex post_lock_;
  std::vector<std::function<void()>> posted_;
  uint64_t posts_ = 0;  // under post_lock_
  bool in_run_ = false;  // under post_lock_: run() will still look at posted_
  std::atomic<bool> have_posted_{false};
  std::atomic<bool> sleeping_{false};  // poll mode, in a blocking epoll wait
  uint64_t loops_ = 0;
  long long stall_us_ = getenv("NVOSD_STALL_US") ? atoll(getenv("NVOSD_STALL_US")) : 0;
  void note_stall(Clock::time_point t0, void* fn, const char* what);

  std::deque<std::coroutine_handle<>> ready_;
  std::vector<std::function<void()>> deferred_, deferred_now_;
  Clock::time_point deferred_since_;  // the first of deferred_
  void run_deferred();
  void run_deferred_if_late() {  // (looks at the clock only if there is something)
    if (deferred_.empty() && !outbox_waits_) return;
    const auto now = Clock::now();
    if (outbox_waits_ && now - outbox_since_ >= std::chrono::microseconds(opts_.batch_us)) flush_outbox(nullptr);
    if (!deferred_.empty() && now - deferred_since_ >= std::chrono::microseconds(opts_.defer_us)) run_deferred();
  }
  bool running_ = false;  // in run() (on this reactor's thread)
  struct Outbox {
    Reactor* to;
    std::vector<std::function<void()>> fns;
  };
  std::vector<Outbox> outbox_;  // post_batched() to others in this round
  bool outbox_waits_ = false;  // for the end of the round, since:
  Clock::time_point outbox_since_;
  void flush_outbox(Reactor* to);  // null: to all
  void post_now(std::function<void()> fn, bool* taken);
  struct IdleWaiter {
    Clock::time_point due;  // resume by then even under load
    std::coroutine_handle<> h;
  };
  std::deque<IdleWaiter> idle_;  // yield_idle(), the first due in front
  struct Timer {
    Clock::time_point t;
    uint64_t seq;
    std::coroutine_handle<> h;
    bool operator>(const Timer& o) const {
      return t != o.t ? t > o.t : seq > o.seq;
    }
  };
  std::priority_queue<Timer, std::vector<Timer>, std::greater<>> timers_;
  uint64_t timer_seq_ = 0;
  std::unordered_map<int, std::unique_ptr<FdWatch>> fds_;
};

}  // namespace nvosd::rt
