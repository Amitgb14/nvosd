#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <ctime>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "rt/aligned.h"
#include "rt/reactor.h"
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

}  // namespace
