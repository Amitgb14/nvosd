#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "rt/aligned.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "rt/task.h"

using namespace nvosd::rt;
using namespace std::chrono_literals;

namespace {

Task<int> add(int a, int b) { co_return a + b; }
Task<int> chain(int n) {
  int sum = 0;
  for (int i = 0; i < n; ++i) sum += co_await add(i, 1);
  co_return sum;
}
Task<int> throws() {
  throw std::runtime_error("boom");
  co_return 0;
}

TEST(Task, ChainsValuesWithoutTheReactor) {
  Reactor r;
  int got = 0;
  spawn_fn([&]() -> Task<void> { got = co_await chain(1000); });
  r.run();
  EXPECT_EQ(got, 1000 * 999 / 2 + 1000);
}

TEST(Event, SetIfOnReactor) {
  auto ev = std::make_shared<Event>(), late = std::make_shared<Event>();
  int woken = 0;
  auto wait = [&woken](std::shared_ptr<Event> e) -> Task<void> {
    co_await e->wait();
    ++woken;
  };
  {
    Reactor r;
    spawn(wait(ev));
    spawn(wait(ev));
    spawn(wait(late));
    r.post([ev] { ev->set_if_on_reactor(); });
    r.run();
    EXPECT_EQ(woken, 2);
  }
  EXPECT_THROW(late->set(), std::exception);
  late->set_if_on_reactor();  // no reactor any more: nothing happens
  EXPECT_EQ(woken, 2);
}

// A task waiting on an fd that is unwatched resumes, so that it can end: it
// used to stay suspended for ever, and leak all it held.
TEST(Reactor, UnwatchResumesWaiters) {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv), 0);
  Reactor r;
  FdWatch& w = r.watch(sv[0]);
  bool open = true;
  int ended = 0;
  auto wait = [&](bool write) -> Task<void> {
    if (write) co_await w.writable();
    else co_await w.readable();
    EXPECT_FALSE(open);
    ++ended;
  };
  char buf[4096] = {};
  while (::write(sv[0], buf, sizeof buf) > 0) {}  // not writable, either
  spawn_fn([&]() -> Task<void> {
    co_await r.sleep_for(std::chrono::milliseconds(5));  // the first events are in
    spawn(wait(false));
    spawn(wait(true));
    co_await r.sleep_for(std::chrono::milliseconds(5));
    EXPECT_EQ(ended, 0);
    open = false;
    r.unwatch(sv[0]);
    r.unwatch(sv[0]);  // not watched: nothing to do
  });
  r.run();
  EXPECT_EQ(ended, 2);
  ::close(sv[0]);
  ::close(sv[1]);
}

TEST(Task, PropagatesExceptions) {
  Reactor r;
  std::string msg;
  spawn_fn([&]() -> Task<void> {
    try {
      co_await throws();
    } catch (const std::exception& e) {
      msg = e.what();
    }
  });
  r.run();
  EXPECT_EQ(msg, "boom");
}

TEST(Reactor, TimersFireInOrder) {
  Reactor r;
  std::vector<int> order;
  auto sleeper = [&](int id, auto d) -> Task<void> {
    co_await Reactor::current().sleep_for(d);
    order.push_back(id);
  };
  spawn(sleeper(3, 30ms));
  spawn(sleeper(1, 10ms));
  spawn(sleeper(2, 20ms));
  r.run();
  EXPECT_EQ(order, (std::vector<int>{1, 2, 3}));
}

TEST(Reactor, YieldInterleaves) {
  Reactor r;
  std::string s;
  auto w = [&](char c) -> Task<void> {
    for (int i = 0; i < 3; ++i) {
      s += c;
      co_await Reactor::current().yield();
    }
  };
  spawn(w('a'));
  spawn(w('b'));
  r.run();
  EXPECT_EQ(s, "ababab");
}

// Reads exactly n bytes from a non-blocking fd.
Task<std::string> read_n(FdWatch& w, size_t n) {
  std::string out;
  char buf[4096];
  while (out.size() < n) {
    ssize_t k = ::read(w.fd(), buf, std::min(sizeof buf, n - out.size()));
    if (k > 0) {
      out.append(buf, k);
    } else if (k < 0 && errno == EAGAIN) {
      co_await w.readable();
    } else {
      break;
    }
  }
  co_return out;
}

Task<void> write_all(FdWatch& w, std::string data) {
  size_t off = 0;
  while (off < data.size()) {
    ssize_t k = ::write(w.fd(), data.data() + off, data.size() - off);
    if (k > 0) {
      off += k;
    } else if (k < 0 && errno == EAGAIN) {
      co_await w.writable();
    } else {
      co_return;
    }
  }
}

TEST(Reactor, SocketPairMovesBigPayload) {
  Reactor r;
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv), 0);
  auto& a = r.watch(sv[0]);
  auto& b = r.watch(sv[1]);
  std::string payload(4 << 20, 'x');  // larger than socket buffers
  for (size_t i = 0; i < payload.size(); i += 4093) payload[i] = char('a' + i % 26);
  std::string got;
  spawn(write_all(a, payload));
  spawn_fn([&]() -> Task<void> {
    got = co_await read_n(b, payload.size());
    Reactor::current().unwatch(sv[0]);
    Reactor::current().unwatch(sv[1]);
  });
  r.run();
  EXPECT_EQ(got.size(), payload.size());
  EXPECT_TRUE(got == payload);
  close(sv[0]);
  close(sv[1]);
}

TEST(Reactor, DirectIoWriteThenRead) {
  char path[] = "/var/tmp/nvosd-rt-XXXXXX";
  int fd = mkstemp(path);
  ASSERT_GE(fd, 0);
  close(fd);
  fd = open(path, O_RDWR | O_DIRECT);
  ASSERT_GE(fd, 0) << "O_DIRECT not supported on /var/tmp";
  ASSERT_EQ(ftruncate(fd, 1 << 20), 0);
  Reactor r;
  AlignedBuf w(8192), rd(8192);
  for (size_t i = 0; i < w.size(); ++i) w.data()[i] = char(i * 7);
  long wres = 0, rres = 0, sres = -1;
  spawn_fn([&]() -> Task<void> {
    auto& re = Reactor::current();
    wres = co_await re.pwrite(fd, w.data(), w.size(), 65536);
    sres = co_await re.fdatasync(fd);
    rres = co_await re.pread(fd, rd.data(), rd.size(), 65536);
  });
  r.run();
  EXPECT_EQ(wres, 8192);
  EXPECT_EQ(sres, 0);
  EXPECT_EQ(rres, 8192);
  EXPECT_EQ(std::memcmp(w.data(), rd.data(), 8192), 0);
  close(fd);
  unlink(path);
}

// More concurrent I/O than the aio context holds: the excess waits in the
// reactor instead of failing with EAGAIN.
TEST(Reactor, AioBeyondQueueDepthWaits) {
  char path[] = "/var/tmp/nvosd-rt-XXXXXX";
  int tfd = mkstemp(path);
  ASSERT_GE(tfd, 0);
  close(tfd);
  int fd = open(path, O_RDWR | O_DIRECT);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(ftruncate(fd, 512 * 4096), 0);
  for (bool poll : {false, true}) {
    Reactor r(ReactorOptions{.poll = poll, .aio_depth = 4});
    AlignedBuf buf(4096);
    std::memset(buf.data(), 'q', 4096);
    int ok = 0, bad = 0;
    for (int i = 0; i < 512; ++i)
      spawn_fn([&, i]() -> Task<void> {
        long n = co_await Reactor::current().pwrite(fd, buf.data(), 4096, uint64_t(i) * 4096);
        (n == 4096 ? ok : bad)++;
      });
    r.run();
    EXPECT_EQ(ok, 512) << "poll=" << poll;
    EXPECT_EQ(bad, 0);
  }
  close(fd);
  unlink(path);
}

TEST(Reactor, PollModeRunsTheSameCode) {
  Reactor r(ReactorOptions{.poll = true});
  int n = 0;
  spawn_fn([&]() -> Task<void> {
    for (int i = 0; i < 3; ++i) {
      co_await Reactor::current().sleep_for(1ms);
      ++n;
    }
  });
  r.run();
  EXPECT_EQ(n, 3);
}

// A reactor that polls and then sleeps: each kind of event wakes it, and it
// does sleep (a core that never did would take all of its CPU).
TEST(Reactor, PollThenSleepWakesForEveryKindOfEvent) {
  Reactor r(ReactorOptions{.poll = true, .poll_idle_us = 500});
  r.keep_alive(true);
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv), 0);
  auto cpu_ms = [] {
    timespec t;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
    return double(t.tv_sec) * 1e3 + double(t.tv_nsec) / 1e6;
  };
  bool timer = false, posted = false, readable = false;
  double used = 0;
  std::thread t;
  spawn_fn([&]() -> Task<void> {
    const double c0 = cpu_ms();
    co_await Reactor::current().sleep_for(400ms);
    used = cpu_ms() - c0;
    timer = true;
    t = std::thread([&] {
      std::this_thread::sleep_for(50ms);
      r.post([&] { posted = true; });
      std::this_thread::sleep_for(50ms);
      EXPECT_EQ(::write(sv[1], "x", 1), 1);
    });
    FdWatch& w = r.watch(sv[0]);
    char c;
    while (::read(sv[0], &c, 1) != 1) co_await w.readable();
    readable = true;
    r.unwatch(sv[0]);
    r.stop();
  });
  r.run();
  t.join();
  EXPECT_TRUE(timer && posted && readable);
  EXPECT_LT(used, 200);  // of 400 ms
  close(sv[0]);
  close(sv[1]);
}

// Work posted just as the reactor goes to sleep is not left waiting.
TEST(Reactor, PostsAroundTheMomentItSleepsAreSeen) {
  Reactor r(ReactorOptions{.poll = true, .poll_idle_us = 50});
  r.keep_alive(true);
  int late = 0;
  std::thread t([&] {
    for (int i = 0; i < 4000; ++i) {
      std::atomic<bool> seen = false;
      r.post([&] { seen = true; });
      const auto t0 = std::chrono::steady_clock::now();
      bool counted = false;
      while (!seen) {
        if (!counted && std::chrono::steady_clock::now() - t0 > 1s) {
          counted = true;
          ++late;
          r.post([] {});
        }
      }
      const auto next = std::chrono::steady_clock::now() + std::chrono::microseconds(30 + i % 60);
      while (std::chrono::steady_clock::now() < next) {}
    }
    r.post([&r] { r.stop(); });
  });
  r.run();
  t.join();
  EXPECT_EQ(late, 0);
}

TEST(Reactor, PostFromAnotherThread) {
  Reactor r;
  r.keep_alive(true);
  int got = 0;
  std::thread t([&] {
    for (int i = 1; i <= 100; ++i) r.post([&got, i] { got += i; });
    r.post([&r] { r.stop(); });
  });
  r.run();
  t.join();
  EXPECT_EQ(got, 5050);
}

constexpr unsigned kNoLimit = 1u << 31;  // of defer_us: half an hour

// Keeps the reactor busy.
void spin(std::chrono::microseconds d) {
  for (auto end = Clock::now() + d; Clock::now() < end;) {
  }
}

// What is deferred goes ahead of tasks that are ready once it has waited for defer_us,
// and not before; its time starts when the first of it is deferred.
TEST(Reactor, DeferredWaitsForALimitedTime) {
  EXPECT_EQ(ReactorOptions{}.defer_us, 200u);
  EXPECT_EQ(ReactorOptions{}.batch_us, 20u);
  struct Case {
    unsigned limit, spin_us;
    const char* order;
  };
  for (bool poll : {false, true})
    for (auto [limit, spin_us, order] : {Case{20, 0, nullptr}, Case{20, 25, "a1b2cd"}, Case{0, 0, "a1b2cd"},
                                         Case{kNoLimit, 1000, "abcd12"}, Case{200000, 120000, "ab12cd"}}) {
      Reactor r(ReactorOptions{.poll = poll, .defer_us = limit});
      std::string s;
      for (char t : {'a', 'b', 'c', 'd'})
        spawn_fn([&, t]() -> Task<void> {
          co_await r.yield();
          if (t == 'a') r.defer([&] { s += '1'; });
          if (t == 'b') r.defer([&] { s += '2'; });
          s += t;
          spin(std::chrono::microseconds(spin_us));
        });
      r.run();
      if (order) {
        EXPECT_EQ(s, order) << "limit " << limit << " poll " << poll;
      } else {  // (this thread may lose its CPU for 20 us)
        EXPECT_EQ(s.size(), 6u);
        EXPECT_LT(s.find('1'), s.find('2'));
      }
    }
}

// The same between posted functions, and between those that another reactor's
// round handed over in one.
TEST(Reactor, DeferredGoesBetweenPostedFunctions) {
  for (bool batched : {false, true})
    for (unsigned limit : {20u, kNoLimit}) {
      Reactor r(ReactorOptions{.defer_us = limit});
      r.keep_alive(true);
      std::string s;
      std::thread t([&] {
        Reactor other;
        spawn_fn([&]() -> Task<void> {
          co_await other.yield();
          for (char c : {'a', 'b', 'c'}) {
            auto fn = [&, c] {
              if (c == 'a') r.defer([&] { s += '1'; });
              s += c;
              if (c == 'c') r.stop();
              spin(25us);
            };
            batched ? r.post_batched(fn) : void(r.post(fn));
          }
        });
        other.run();
      });
      t.join();  // all three are there when r starts
      EXPECT_EQ(r.posts(), batched ? 1u : 3u);
      r.run();
      EXPECT_EQ(s, limit == 20 ? "a1bc" : "abc1") << "batched " << batched;
    }
}

// What goes to other reactors has a limit of its own: it does not take along what is
// deferred, nor wait for it. At the end of the round both go.
TEST(Reactor, BatchesHaveTheirOwnLimit) {
  struct Case {
    unsigned defer_us, batch_us;
    int posted, deferred;  // before which task (3: at the end)
  };
  for (auto [defer_us, batch_us, posted, deferred] :
       {Case{kNoLimit, 20, 1, 3}, Case{20, kNoLimit, 1, 1}, Case{kNoLimit, kNoLimit, 3, 3}, Case{kNoLimit, 0, 1, 3}}) {
    Reactor to;  // (does not run)
    std::thread t([&, defer_us = defer_us, batch_us = batch_us, posted = posted, deferred = deferred] {
      Reactor r(ReactorOptions{.defer_us = defer_us, .batch_us = batch_us});
      const uint64_t before = to.posts();
      int p = 3, d = 3, late = 0;
      for (int i = 0; i < 3; ++i)
        spawn_fn([&, i]() -> Task<void> {
          co_await r.yield();
          if (i == 0) {
            to.post_batched([] {});
            to.post_batched([] {});
            r.defer([&] { late = 1; });
          }
          if (to.posts() > before) p = std::min(p, i);
          if (late) d = std::min(d, i);
          spin(25us);
        });
      r.run();
      EXPECT_EQ(p, posted) << defer_us << " " << batch_us;
      EXPECT_EQ(d, deferred) << defer_us << " " << batch_us;
      EXPECT_EQ(to.posts(), before + 1);  // both in one
      EXPECT_EQ(late, 1);
    });
    t.join();
  }
}

// defer(): after the tasks ready now, in order, also what a deferred function
// defers; then the tasks they made ready. A task that keeps yielding does not
// hold it back.
TEST(Reactor, DeferredRunsAfterThePassesTasks) {
  for (bool poll : {false, true}) {
    Reactor r(ReactorOptions{.poll = poll, .defer_us = kNoLimit});
    std::string s;
    spawn_fn([&]() -> Task<void> {
      co_await r.yield();
      s += "a";
      r.defer([&] { s += "1"; });
      r.defer([&] {
        s += "2";
        r.defer([&] { s += "3"; });
      });
      co_await r.yield();
      s += "c";
    });
    spawn_fn([&]() -> Task<void> {
      co_await r.yield();
      s += "b";
      co_await r.yield();
      s += "d";
    });
    bool spinning = true;
    int deferred = 0;
    spawn_fn([&]() -> Task<void> {
      while (spinning) co_await r.yield();
    });
    spawn_fn([&]() -> Task<void> {
      co_await r.yield();
      co_await r.yield();
      co_await r.yield();
      r.defer([&] { ++deferred; });
      co_await r.yield();
      EXPECT_EQ(deferred, 1);
      spinning = false;
    });
    r.run();
    EXPECT_EQ(s.substr(0, 7), "ab123cd") << "poll " << poll;
    EXPECT_EQ(deferred, 1);
  }
}

// What a task defers just before stop() runs before run() returns; so does
// what a posted function defers, in the pass that runs it.
TEST(Reactor, DeferredRunsBeforeRunReturns) {
  Reactor r(ReactorOptions{.defer_us = kNoLimit});  // (this thread may lose its CPU for a while)
  int n = 0;
  spawn_fn([&]() -> Task<void> {
    co_await r.yield();
    r.defer([&] { ++n; });
    r.stop();
  });
  r.run();
  EXPECT_EQ(n, 1);

  r.keep_alive(true);
  std::string s;
  std::thread t([&] {
    r.post([&] {
      s += "p";
      r.defer([&] { s += "d"; });
    });
    r.post([&] { s += "q"; });
    r.post([&] { r.stop(); });
  });
  t.join();  // all three are there when r starts, or "p" may get a pass of its own
  r.run();
  EXPECT_EQ(s, "pqd");
}

// What is deferred outside run() runs when that starts, before anything else, also
// if there is nothing else, or the reactor would sleep.
TEST(Reactor, DeferredOutsideRun) {
  Reactor r;
  std::string s;
  r.defer([&] {
    s += "a";
    r.defer([&] { s += "b"; });
  });
  EXPECT_EQ(s, "");
  r.run();
  EXPECT_EQ(s, "ab");
  r.run();
  EXPECT_EQ(s, "ab");

  spawn_fn([&]() -> Task<void> {
    co_await r.yield();
    s += "t";
  });
  r.defer([&] { s += "c"; });
  r.run();
  EXPECT_EQ(s, "abct");

  r.keep_alive(true);
  r.defer([&] { r.stop(); });
  r.run();  // (would sleep for ever)
}

// A reactor on its own thread, running until stopped.
struct OtherReactor {
  std::atomic<Reactor*> r{nullptr};
  std::thread t;
  OtherReactor() {
    t = std::thread([this] {
      Reactor own;
      own.keep_alive(true);
      r = &own;
      own.run();
    });
    while (!r) std::this_thread::yield();
  }
  ~OtherReactor() {
    r.load()->post([r = r.load()] { r->stop(); });
    t.join();
  }
};

// post_batched() from a running reactor: what one round hands to another
// reactor goes in one post(), in order, also around a plain post() there;
// and before run() returns.
TEST(Reactor, PostBatchedHandsARoundOverInOnePost) {
  std::vector<int> got;  // on b's thread until b stops
  uint64_t posts = 0, at_end = 0;
  {
    OtherReactor ob;
    Reactor& b = *ob.r;
    Reactor a;
    const uint64_t p0 = b.posts();
    spawn_fn([&]() -> Task<void> {
      co_await a.yield();
      for (int i = 0; i < 100; ++i) b.post_batched([&got, i] { got.push_back(i); });
      b.post([&got] { got.push_back(100); });
      b.post_batched([&got] { got.push_back(101); });
      co_await a.yield();
      posts = b.posts() - p0;
      b.post_batched([&got] { got.push_back(102); });
      a.stop();
    });
    a.run();
    at_end = b.posts() - p0;
  }
  EXPECT_EQ(posts, 3u);  // the hundred, the plain one, the last
  EXPECT_EQ(at_end, 4u);
  ASSERT_EQ(got.size(), 103u);
  for (int i = 0; i < 103; ++i) EXPECT_EQ(got[i], i);
}

// Off a running reactor, post_batched() posts at once.
TEST(Reactor, PostBatchedOffAReactorPostsAtOnce) {
  OtherReactor ob;
  Reactor& b = *ob.r;
  std::atomic<int> ran{0};
  const uint64_t p0 = b.posts();
  std::thread([&] { b.post_batched([&] { ++ran; }); }).join();
  EXPECT_EQ(b.posts() - p0, 1u);
  {
    Reactor a;  // made here, not running: nothing waits for its run()
    b.post_batched([&] { ++ran; });
    EXPECT_EQ(b.posts() - p0, 2u);
  }
  for (int i = 0; i < 1000 && ran < 2; ++i) std::this_thread::sleep_for(1ms);
  EXPECT_EQ(ran, 2);
}

// An fd that io_submit refuses: the task gets the error in the same run(),
// also when nothing else is left to do, and when stop() was called.
TEST(Reactor, RefusedIoResumesBeforeRunReturns) {
  for (bool poll : {false, true})
    for (bool stop : {false, true})
      for (int tasks : {1, 3, 65}) {  // 65: more than one io_submit takes
        Reactor r(ReactorOptions{.poll = poll, .poll_idle_us = 100});
        int ended = 0;
        for (int i = 0; i < tasks; ++i)
          spawn_fn([&]() -> Task<void> {
            if (stop) r.stop();
            // Twice: the second is refused in a later pass than the first.
            EXPECT_EQ(co_await r.fdatasync(-1), -EBADF);
            EXPECT_EQ(co_await r.fdatasync(-1), -EBADF);
            ++ended;
          });
        r.run();
        EXPECT_EQ(ended, tasks) << "poll=" << poll << " stop=" << stop;
        r.run();  // (so that a failure leaks nothing)
      }
}

// Resumes on the next pass, and has the reactor busy (a ready task) when it
// looks at its background work.
struct NextPass {
  Reactor& r;
  bool await_ready() noexcept { return false; }
  void await_suspend(std::coroutine_handle<> h) {
    r.post([&r = r, h] { r.schedule(h); });
  }
  void await_resume() noexcept {}
};

// Under load, background work resumes when its own wait is over, however long
// those before it may still wait.
TEST(Reactor, IdleWaitersResumeByTheirOwnDeadline) {
  Reactor r;
  const auto t0 = Clock::now();
  Clock::duration patient{};
  std::vector<uint64_t> passes;
  int left = 5;
  auto urgent = [&](Clock::duration wait) -> Task<void> {
    const uint64_t at = r.loops();
    co_await r.yield_idle(wait);
    passes.push_back(r.loops() - at);
    --left;
  };
  spawn_fn([&]() -> Task<void> {
    while (left) co_await NextPass{r};  // the load
  });
  spawn_fn([&]() -> Task<void> {
    co_await r.yield_idle(50ms);
    patient = Clock::now() - t0;
    --left;
  });
  spawn_fn([&]() -> Task<void> {
    co_await NextPass{r};
    spawn(urgent(0ms));
    spawn(urgent(0ms));
    spawn(urgent(-1ms));
    co_await urgent(0ms);
  });
  r.run();
  EXPECT_EQ(passes, (std::vector<uint64_t>{1, 1, 1, 1}));
  EXPECT_GE(patient, 50ms);
}

// With nothing else to do they resume at once, one a pass, in order of their
// deadlines; those with the same wait in the order they came.
TEST(Reactor, IdleWaitersResumeInOrderWhenIdle) {
  Reactor r;
  std::string s;
  auto w = [&](char c, Clock::duration wait) -> Task<void> {
    co_await r.yield_idle(wait);
    s += c;
  };
  const auto t0 = Clock::now();
  spawn(w('d', 20s));
  spawn(w('a', 10s));
  spawn(w('b', 10s));
  spawn(w('c', 10s));
  r.run();
  EXPECT_EQ(s, "abcd");
  EXPECT_LT(Clock::now() - t0, 5s);
}

// post() says whether the run() in progress takes the work. If it does, the
// work ran when run() returned; if not, the next run() runs it.
TEST(Reactor, PostSaysWhetherThisRunTakesIt) {
  Reactor r;
  int ran = 0;
  EXPECT_FALSE(r.post([&] {
    ++ran;
    EXPECT_TRUE(r.post([&] { ++ran; }));
  }));
  EXPECT_EQ(ran, 0);
  r.run();
  EXPECT_EQ(ran, 2);
  EXPECT_FALSE(r.post([&] { ++ran; }));
  spawn_fn([&]() -> Task<void> { r.stop(); co_return; });
  r.run();  // stopped at once: the work still waits
  EXPECT_EQ(ran, 2);
  EXPECT_FALSE(r.post([&] { throw std::runtime_error("out of run()"); }));
  EXPECT_THROW(r.run(), std::runtime_error);
  EXPECT_EQ(ran, 3);
  EXPECT_FALSE(r.post([&] { ++ran; }));  // that run() is over, too
  r.run();
  EXPECT_EQ(ran, 4);
}

// The same, posted just as run() has nothing left to do and returns: by
// several threads, so that run() waits for the lock of one while others post.
TEST(Reactor, PostsAroundTheMomentRunReturns) {
  constexpr int kRounds = 10000, kThreads = 3, kPosts = 4;
  for (bool poll : {false, true}) {
    Reactor r(ReactorOptions{.poll = poll, .poll_idle_us = 20});
    int taken = 0, left = 0, lost = 0, never = 0;
    int ran = 0;  // on this thread only
    std::atomic<int> go{0}, done{0}, in_time{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t)
      threads.emplace_back([&, t] {
        for (int i = 1; i <= kRounds; ++i) {
          while (go.load() != i) std::this_thread::yield();
          for (int n = (i * 7 + t * 31) % 400; n > 0; --n) std::atomic_signal_fence(std::memory_order_seq_cst);
          for (int k = 0; k < kPosts; ++k) in_time += r.post([&] { ++ran; });
          ++done;
        }
      });
    for (int i = 1; i <= kRounds; ++i) {
      ran = done = in_time = 0;
      spawn_fn([&]() -> Task<void> {
        co_await r.yield();
        go = i;  // in run(): a post() before it would say false, and run in it
        co_await r.yield_idle();
      });
      r.run();
      const int now = ran;
      while (done != kThreads) std::this_thread::yield();
      taken += in_time;
      left += kThreads * kPosts - in_time;
      lost += in_time != now;
      r.run();
      never += ran != kThreads * kPosts;
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(lost, 0) << "poll=" << poll << ", " << taken << " taken, " << left << " left";
    EXPECT_EQ(never, 0) << "poll=" << poll;
    if (!taken || !left)  // the threads never met, as on a single CPU
      std::cout << "poll=" << poll << ": " << taken << " taken, " << left << " left: not tested\n";
  }
}

// A reactor made on another thread and destroyed here leaves ours in place.
TEST(Reactor, DestroyingAnotherThreadsReactorKeepsOurs) {
  auto elsewhere = [] {
    std::unique_ptr<Reactor> r;
    std::thread([&] { r = std::make_unique<Reactor>(); }).join();
    return r;
  };
  EXPECT_EQ(Reactor::current_or_null(), nullptr);
  elsewhere().reset();
  EXPECT_EQ(Reactor::current_or_null(), nullptr);
  {
    Reactor ours;
    elsewhere().reset();
    EXPECT_EQ(Reactor::current_or_null(), &ours);
    int n = 0;
    spawn_fn([&]() -> Task<void> {
      co_await Reactor::current().yield();
      ++n;
    });
    ours.run();
    EXPECT_EQ(n, 1);
  }
  EXPECT_EQ(Reactor::current_or_null(), nullptr);  // and ours is gone when it goes
  Reactor again;
}

}  // namespace
