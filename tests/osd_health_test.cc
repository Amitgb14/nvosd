// A disk that does not answer, a slow one, and a core that stands still
// (src/osd/health.h, src/rt/io_sign.h): the rule with a clock of the test's, then
// the real reactor and store, with I/O that is held back (src/rt/io_faults.h).
#include <fcntl.h>
#include <gtest/gtest.h>

#include <thread>

#include "osd/health.h"
#include "rt/aligned.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"
#include "temp_file.h"

using namespace nvosd;
using namespace std::chrono_literals;
using osd::Health;
using osd::HungRule;
using rt::IoFaults;
using rt::IoKind;
using Change = Health::Change;
using Why = HungRule::Hung::Why;

namespace {

constexpr int64_t S = 1'000'000'000;
const auto kDefaults = Health::Limits::seconds(15, 150);

// ------------------------------------------------------------------ the rule

// An OSD's cores and disk; a look each second.
struct HealthTest : ::testing::Test {
  Health h;
  Health::Limits limits = kDefaults;
  std::vector<HungRule::Core> cores = std::vector<HungRule::Core>(1);
  int64_t now = 1000 * S;
  bool cores_too = true;
  std::vector<int> run = {1};  // which cores run

  void SetUp() override { look(); }
  Change look() {
    for (size_t i = 0; i < cores.size(); ++i)
      if (run[i]) ++cores[i].loops;
    return h.look(now, cores, limits, cores_too);
  }
  // Until something changes, for `secs` at most: after how many seconds.
  std::pair<int, Change> wait(int secs, std::function<void()> each = [] {}) {
    for (int i = 1; i <= secs; ++i) {
      now += S;
      each();
      if (auto c = look(); c != Change::kNone) return {i, c};
    }
    return {secs, Change::kNone};
  }
  void send(int core = 0, IoKind k = IoKind::kWrite) {
    (k == IoKind::kFlush ? cores[core].flush : cores[core].io) = {now, k, 4096, 8192};
  }
  // One that was sent `ago` is answered (not the oldest).
  void answer(int64_t ago = 0, int core = 0) {
    cores[core].last_answer = now;
    cores[core].newest_answered = std::max(cores[core].newest_answered, now - ago);
  }
  void done(int core = 0) {
    answer(now - cores[core].io.sent, core);
    cores[core].io = {};
  }
};
using P = std::pair<int, Change>;

TEST_F(HealthTest, SilenceAtTheTimeNotBefore) {
  send();
  EXPECT_EQ(wait(14), P(14, Change::kNone));
  EXPECT_TRUE(h.healthy());
  EXPECT_EQ(wait(100), P(1, Change::kUnhealthy));
  EXPECT_FALSE(h.healthy());
  EXPECT_FALSE(h.may_boot());
  EXPECT_EQ(h.why().text(),
            "a write of 8192 bytes at 4096 of the disk has had no answer for 15.0 s, nor has any other I/O (core 0)");
  EXPECT_EQ(wait(1000), P(135, Change::kEnd));  // 150 s in all
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));  // said once
  done();
  look();
  EXPECT_FALSE(h.healthy());  // it is too late
}

TEST_F(HealthTest, IdleForAnHourThenOneIo) {
  EXPECT_EQ(wait(3600), P(3600, Change::kNone));
  send();
  EXPECT_EQ(wait(100), P(15, Change::kUnhealthy));
}

TEST_F(HealthTest, OneLostAmongMany) {
  send();
  // Those sent up to 14 s later are answered: that can be a queue.
  EXPECT_EQ(wait(14, [&] { answer(); }), P(14, Change::kNone));
  EXPECT_EQ(wait(100, [&] { answer(); }), P(1, Change::kUnhealthy));
  EXPECT_EQ(h.why().why, Why::kOvertaken);
}

// Lost, others go on for a while, and then there is no more load.
TEST_F(HealthTest, OneLostAndThenNoLoad) {
  send();
  EXPECT_EQ(wait(10, [&] { answer(); }), P(10, Change::kNone));
  EXPECT_EQ(wait(100), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().why, Why::kSilence);
}

// A queue of 100 s, answered in order.
TEST_F(HealthTest, AnOverloadedDiskIsOnlySlow) {
  send();
  EXPECT_EQ(wait(1000, [&] {
              answer(100 * S);
              cores[0].io.sent = now - 100 * S;  // the oldest is as old as that
            }),
            P(1000, Change::kNone));
}

TEST_F(HealthTest, AFlushMayBeOvertakenForFourTimesAsLong) {
  send(0, IoKind::kFlush);
  EXPECT_EQ(wait(59, [&] { answer(); }), P(59, Change::kNone));
  EXPECT_EQ(wait(100, [&] { answer(); }), P(1, Change::kUnhealthy));
  EXPECT_EQ(wait(1000, [&] { answer(); }), P(90, Change::kEnd));
}

TEST_F(HealthTest, AFlushInSilenceMayNot) {
  send(0, IoKind::kFlush);
  EXPECT_EQ(wait(100), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().text(), "a flush of the disk has had no answer for 15.0 s, nor has any other I/O (core 0)");
}

// The flush is the older one, but it is the write that is lost.
TEST_F(HealthTest, AWriteBehindASlowFlush) {
  send(0, IoKind::kFlush);
  wait(5, [&] { answer(); });
  send();
  EXPECT_EQ(wait(100, [&] { answer(); }), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().io.kind, IoKind::kWrite);
}

TEST_F(HealthTest, TheFlushIsBoundedByTheEnd) {
  limits = Health::Limits::seconds(15, 40);
  EXPECT_EQ(limits.flush(), 40 * S);
  EXPECT_EQ(Health::Limits::seconds(15, 0).flush(), 60 * S);
  EXPECT_EQ(Health::Limits::seconds(15, 10).flush(), 15 * S);
  send(0, IoKind::kFlush);
  EXPECT_EQ(wait(100, [&] { answer(); }), P(40, Change::kEnd));
}

TEST_F(HealthTest, OneCoresIoIsLost) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  send(1);
  EXPECT_EQ(wait(100, [&] { answer(0, 0); }), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().core, 1u);
}

// Core 1's queue is long, core 0's I/O is answered in between: one device.
TEST_F(HealthTest, OneCoreWaitsWhileAnotherIsAnswered) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  EXPECT_EQ(wait(1000, [&] {
              answer(20 * S, 0);
              cores[1].io.sent = now - 30 * S;
            }),
            P(1000, Change::kNone));
}

TEST_F(HealthTest, HealthyAgainAndBootsAfterAWhile) {
  send();
  EXPECT_EQ(wait(20), P(15, Change::kUnhealthy));
  wait(10);
  done();
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  EXPECT_TRUE(h.healthy());
  EXPECT_EQ(h.lasted(), 11 * S);
  wait(14);
  EXPECT_FALSE(h.may_boot());
  wait(1);
  EXPECT_TRUE(h.may_boot());
  EXPECT_EQ(h.times(), 1u);
}

// It answers for 10 s and hangs for 20, in turn: it never boots, and says how often.
TEST_F(HealthTest, ADiskThatHangsInTurnDoesNotBoot) {
  send();
  EXPECT_EQ(wait(20), P(15, Change::kUnhealthy));
  for (int i = 0; i < 20; ++i) {
    done();
    EXPECT_EQ(wait(1), P(1, Change::kHealthy));
    for (int s = 0; s < 10; ++s) {
      wait(1, [&] { answer(); });
      EXPECT_FALSE(h.may_boot());
    }
    send();
    EXPECT_EQ(wait(20, [&] { EXPECT_FALSE(h.may_boot()); }), P(15, Change::kUnhealthy));
  }
  EXPECT_EQ(h.times(), 21u);
}

// Not long enough to be unhealthy, but no disk to boot with either.
TEST_F(HealthTest, ShortHangsPutTheBootOff) {
  send();
  wait(15);
  done();
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  for (int i = 0; i < 10; ++i) {
    wait(6);
    send();
    EXPECT_EQ(wait(10), P(10, Change::kNone));
    done();
    EXPECT_FALSE(h.may_boot());
  }
  wait(20);
  EXPECT_TRUE(h.may_boot());
}

TEST_F(HealthTest, ACoreThatStandsStill) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  run[1] = 0;
  EXPECT_EQ(wait(14), P(14, Change::kNone));
  EXPECT_EQ(wait(100), P(1, Change::kUnhealthy));
  EXPECT_EQ(h.why().text(), "core 1 has stood still for 15.0 s");
  run[1] = 1;
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  run[1] = 0;
  EXPECT_EQ(wait(1000).second, Change::kUnhealthy);
  EXPECT_EQ(wait(1000), P(135, Change::kEnd));
}

TEST_F(HealthTest, ASleepingCoreIsNotStill) {
  run[0] = 0;
  cores[0].asleep = true;
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));
  send();  // but its I/O counts
  EXPECT_EQ(wait(100), P(15, Change::kUnhealthy));
}

// Opening or closing a store: busy for longer than the end, with an I/O under way
// whose answer it has not taken.
TEST_F(HealthTest, ABusyCoreWhileTheOsdStartsOrStops) {
  cores_too = false;
  send();
  run[0] = 0;
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));
  run[0] = 1;  // now it runs, but may not have come to its answers yet
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));  // there is none
}

TEST_F(HealthTest, ABlockingCallCountsAlways) {
  cores_too = false;
  run[0] = 0;
  cores[0].blocked = now;
  cores[0].blocked_kind = IoKind::kRead;
  EXPECT_EQ(wait(100), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().text(), "core 0 waits in a read of the disk for 15.0 s");
  EXPECT_EQ(wait(1000), P(135, Change::kEnd));
}

// SIGSTOP, a paused machine: we have not looked for an hour, and the cores have
// not taken their answers.
TEST_F(HealthTest, NothingIsKnownOfTheTimeWeWereStopped) {
  send();
  wait(10);
  now += 3600 * S;
  EXPECT_EQ(look(), Change::kNone);
  EXPECT_EQ(wait(14), P(14, Change::kNone));
  EXPECT_EQ(wait(100), P(1, Change::kUnhealthy));
  now += 3600 * S;
  EXPECT_EQ(look(), Change::kHealthy);  // (as far as we know)
  EXPECT_FALSE(h.may_boot());
}

// A busy machine: our looks come 4 s apart.
TEST_F(HealthTest, LateLooksStillFindIt) {
  send();
  int64_t t0 = now;
  while (h.healthy() && now - t0 < 100 * S) {
    now += 4 * S;
    look();
  }
  EXPECT_EQ(now - t0, 16 * S);
}

TEST_F(HealthTest, ZeroTurnsEitherOff) {
  limits = Health::Limits::seconds(0, 150);
  send();
  EXPECT_EQ(wait(1000), P(150, Change::kEnd));
  h = Health();
  limits = Health::Limits::seconds(15, 0);
  look();
  now += S;
  send();
  EXPECT_EQ(wait(1000), P(15, Change::kUnhealthy));
  EXPECT_EQ(wait(10000), P(10000, Change::kNone));
  limits = Health::Limits::seconds(0, 0);  // while it hangs
  EXPECT_TRUE(limits.off());
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  EXPECT_TRUE(h.may_boot());
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));
}

TEST_F(HealthTest, OddLimits) {
  EXPECT_TRUE(Health::Limits::seconds(-1, -150).off());
  const auto huge = Health::Limits::seconds(INT64_MAX, INT64_MAX);
  EXPECT_GT(huge.unhealthy, 0);
  EXPECT_GE(huge.flush(), huge.unhealthy);
  EXPECT_GT(Health::Limits::seconds(INT64_MAX, 0).flush(), 0);
  EXPECT_EQ(Health::Limits::seconds(1, 150).every(), S / 5);
  EXPECT_EQ(kDefaults.every(), S);
  EXPECT_EQ(Health::Limits::seconds(0, 0).every(), S);
  limits = Health::Limits::seconds(150, 15);  // the end first
  send();
  EXPECT_EQ(wait(1000), P(15, Change::kEnd));
}

// ------------------------------------------------ the reactor and the store

struct WatchTest : ::testing::Test {
  TempFile file;
  store::StoreOptions opts;
  rt::Reactor r;
  std::atomic<int> bad{0}, good{0}, ends{0};
  std::mutex lock;
  std::string said;
  std::unique_ptr<osd::HealthWatch> w;

  WatchTest() {
    opts.log_size = 32 << 20;
    opts.cache_bytes = 0;
  }
  ~WatchTest() override {
    rt::g_io_faults.clear();
    w.reset();
  }
  void watch(std::chrono::milliseconds t, std::chrono::milliseconds end) {
    const Health::Limits l{std::chrono::nanoseconds(t).count(), std::chrono::nanoseconds(end).count()};
    w = std::make_unique<osd::HealthWatch>(
        std::vector<const rt::IoSign*>{&r.sign()},
        osd::HealthWatch::Env{.limits = [l] { return l; },
                              .tell = [this](const std::string& s, bool b) { note(s), ++(b ? bad : good); },
                              .end = [this](const std::string& s) { note(s), ++ends; }});
  }
  void note(const std::string& s) {
    std::lock_guard l(lock);
    said += s + "\n";
  }
  std::string text() {
    std::lock_guard l(lock);
    return said;
  }
  void run(std::function<rt::Task<void>()> fn) {
    bool ended = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await fn();
      ended = true;
    });
    r.run();
    EXPECT_TRUE(ended);
  }
  rt::Task<bool> until(std::function<bool()> f, rt::Clock::duration max = 20s) {
    const auto end = rt::Clock::now() + max;
    while (!f() && rt::Clock::now() < end) co_await r.sleep_for(1ms);
    co_return f();
  }
  static hobject_t obj(int i) { return hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, i, 1, ""); }
  static store::Txn write(int i, size_t len = 4096) {
    ceph::bufferlist bl;
    bl.append(std::string(len, char('a' + i % 26)));
    store::Txn t;
    t.write(obj(i), 0, bl);
    return t;
  }
  rt::Task<std::unique_ptr<store::Store>> open() {
    std::string err;
    auto s = co_await store::Store::open(file.path(), opts, &err);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  rt::Task<void> check(store::Store& s, int n) {
    for (int i = 0; i < n; ++i) {
      ceph::bufferlist out;
      EXPECT_EQ(co_await s.read(obj(i), 0, 4096, &out), 0) << i;
      EXPECT_EQ(out.to_str(), std::string(4096, char('a' + i % 26))) << i;
    }
  }
  rt::Task<void> mkfs() { EXPECT_EQ(co_await store::Store::mkfs(file.path(), 256 << 20, opts), 0); }
};

// Each kind of I/O, not sent or not answered: noticed, and once it goes on all
// commits are there, in their order.
struct HeldTest : WatchTest, ::testing::WithParamInterface<std::pair<IoKind, IoFaults::Fault::What>> {};
TEST_P(HeldTest, IsNoticedAndGoesOn) {
  const auto [kind, what] = GetParam();
  if (kind == IoKind::kFlush) opts.durability = store::Durability::kFlush;
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    auto s = co_await open();
    EXPECT_EQ(co_await s->commit(write(0)), 0);
    watch(300ms, 0ms);
    co_await r.sleep_for(500ms);
    EXPECT_EQ(bad, 0);  // idle
    rt::g_io_faults.set(kind, {.what = what});
    std::vector<int> order;
    rt::WaitGroup wg;
    const auto t0 = rt::Clock::now();
    for (int i = 1; i <= 8; ++i) {
      wg.add();
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        if (kind == IoKind::kRead) {
          ceph::bufferlist out;
          EXPECT_EQ(co_await s->read(obj(0), 0, 4096, &out), 0);
        } else {
          EXPECT_EQ(co_await s->commit(write(i)), 0);
        }
        order.push_back(i);
        wg.done();
      });
    }
    EXPECT_TRUE(co_await until([&] { return bad == 1; }));
    EXPECT_GE(rt::Clock::now() - t0, 300ms);
    EXPECT_FALSE(w->healthy());
    EXPECT_FALSE(w->may_boot());
    EXPECT_NE(text().find(std::string("a ") + rt::name(kind)), std::string::npos) << text();
    EXPECT_TRUE(order.empty());
    const auto over = rt::Clock::now();
    rt::g_io_faults.clear();
    co_await wg.wait();
    EXPECT_EQ(order.size(), 8u);
    EXPECT_TRUE(kind == IoKind::kRead || std::is_sorted(order.begin(), order.end()));
    EXPECT_TRUE(co_await until([&] { return good == 1; }));
    EXPECT_TRUE(w->healthy());
    EXPECT_TRUE(co_await until([&] { return w->may_boot(); }));
    EXPECT_GE(rt::Clock::now() - over, 300ms);
    EXPECT_EQ(w->times(), 1u);
    if (kind != IoKind::kRead) co_await check(*s, 9);
    co_await s->close();
    s.reset();
    if (kind != IoKind::kRead) {  // and on the disk
      s = co_await open();
      co_await check(*s, 9);
      co_await s->close();
    }
  });
}
INSTANTIATE_TEST_SUITE_P(Kinds, HeldTest,
                         ::testing::Values(std::pair(IoKind::kRead, IoFaults::Fault::kHold),
                                           std::pair(IoKind::kRead, IoFaults::Fault::kHoldAnswer),
                                           std::pair(IoKind::kWrite, IoFaults::Fault::kHold),
                                           std::pair(IoKind::kWrite, IoFaults::Fault::kHoldAnswer),
                                           std::pair(IoKind::kFlush, IoFaults::Fault::kHold),
                                           std::pair(IoKind::kFlush, IoFaults::Fault::kHoldAnswer)));

// One write is lost, and reads go on.
TEST_F(WatchTest, OneLostWriteWhileReadsGoOn) {
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    auto s = co_await open();
    EXPECT_EQ(co_await s->commit(write(0)), 0);
    watch(300ms, 0ms);
    rt::g_io_faults.set(IoKind::kWrite, {.what = IoFaults::Fault::kHold, .times = 1});
    bool committed = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await s->commit(write(1)), 0);
      committed = true;
    });
    const auto end = rt::Clock::now() + 20s;
    while (!bad && rt::Clock::now() < end) {
      co_await check(*s, 1);
      co_await r.sleep_for(1ms);
    }
    EXPECT_EQ(bad, 1);
    EXPECT_NE(text().find("but later I/O has"), std::string::npos) << text();
    EXPECT_FALSE(committed);
    rt::g_io_faults.clear();
    EXPECT_TRUE(co_await until([&] { return committed; }));
    co_await s->close();
  });
}

// Every I/O late by 2/3 of the time, for longer than the end: opening a new store
// and closing it, commits, a checkpoint, the replay of a log.
TEST_F(WatchTest, ASlowDiskThatAnswers) {
  opts.durability = store::Durability::kFlush;
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    watch(600ms, 1200ms);
    for (IoKind k : {IoKind::kRead, IoKind::kWrite, IoKind::kFlush})
      rt::g_io_faults.set(k, {.what = IoFaults::Fault::kDelay, .delay = 400ms});
    const auto t0 = rt::Clock::now();
    auto s = co_await open();
    rt::WaitGroup wg;
    for (int i = 0; i < 300; ++i) {  // more than the queue takes
      wg.add();
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        co_await r.sleep_for(std::chrono::milliseconds(5 * i));
        EXPECT_EQ(co_await s->commit(write(i, 64 << 10)), 0);
        wg.done();
      });
    }
    co_await wg.wait();
    co_await s->checkpoint();
    co_await s->close();
    EXPECT_GT(rt::Clock::now() - t0, 3s);
  });
  EXPECT_EQ(text(), "");
  EXPECT_EQ(ends, 0);
}

// A long replay: a crash (no close) after many commits, each record read late.
TEST_F(WatchTest, ALongReplay) {
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    {
      auto s = co_await open();
      for (int i = 0; i < 30; ++i) EXPECT_EQ(co_await s->commit(write(i)), 0);
    }
    watch(150ms, 300ms);
    rt::g_io_faults.set(IoKind::kRead, {.what = IoFaults::Fault::kDelay, .delay = 60ms});
    const auto t0 = rt::Clock::now();
    auto s = co_await open();
    EXPECT_GE(s->stats().replayed_records, 30u);
    EXPECT_GT(rt::Clock::now() - t0, 900ms);
    rt::g_io_faults.clear();
    co_await check(*s, 30);
    co_await s->close();
  });
  EXPECT_EQ(text(), "");
}

// A store of the oldest format becomes one of today's, on a slow disk.
TEST_F(WatchTest, AConversion) {
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v1.img.xz > " + file.path()).c_str()), 0);
  run([&]() -> rt::Task<void> {
    watch(150ms, 300ms);
    for (IoKind k : {IoKind::kRead, IoKind::kWrite})
      rt::g_io_faults.set(k, {.what = IoFaults::Fault::kDelay, .delay = 60ms});
    const auto t0 = rt::Clock::now();
    auto s = co_await open();
    EXPECT_GT(rt::Clock::now() - t0, 400ms);
    rt::g_io_faults.clear();
    co_await s->close();
  });
  EXPECT_EQ(text(), "");
}

// The core works on something for longer than the end, with an I/O under way: right
// while a store is opened, converted, or closed; not while the OSD serves.
TEST_F(WatchTest, ABusyCore) {
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    watch(200ms, 500ms);
    bool read = false;
    auto busy = [&](rt::Clock::duration d) -> rt::Task<void> {
      read = false;
      rt::spawn_fn([&]() -> rt::Task<void> {
        rt::AlignedBuf b(4096);
        const int fd = ::open(file.path().c_str(), O_RDONLY | O_DIRECT);
        EXPECT_EQ(co_await r.pread(fd, b.data(), 4096, 0), 4096);
        ::close(fd);
        read = true;
      });
      co_await r.sleep_for(0ms);
      co_await r.yield();
      std::this_thread::sleep_for(d);
      EXPECT_TRUE(co_await until([&] { return read; }));
    };
    co_await busy(1500ms);
    EXPECT_EQ(text(), "");
    w->cores_count(true);
    co_await busy(350ms);
    EXPECT_TRUE(co_await until([&] { return good == 1; }));
    EXPECT_EQ(ends, 0);
    EXPECT_NE(text().find("core 0 has stood still for 0.2"), std::string::npos) << text();
    co_await busy(1500ms);
    EXPECT_EQ(ends, 1);
  });
}

// A core asleep for longer than the end, in both ways to sleep.
TEST(Sign, ASleepingReactorShowsIt) {
  for (bool poll : {false, true}) {
    rt::Reactor r({.poll = poll, .poll_idle_us = 1000});
    EXPECT_TRUE(r.sign().asleep);  // not run() yet
    int ends = 0, bad = 0;
    osd::HealthWatch w({&r.sign()}, {.limits = [] { return Health::Limits{100'000'000, 200'000'000}; },
                                     .tell = [&](const std::string&, bool) { ++bad; },
                                     .end = [&](const std::string&) { ++ends; }});
    w.cores_count(true);
    rt::spawn_fn([&]() -> rt::Task<void> { co_await r.sleep_for(1s); });
    r.run();
    std::this_thread::sleep_for(400ms);  // nor after it
    w.stop();
    EXPECT_EQ(bad + ends, 0) << poll;
  }
}

// Hung while the store is opened: in the calls that wait for the disk themselves,
// and later.
TEST_F(WatchTest, HungWhileOpened) {
  run([&]() -> rt::Task<void> { co_await mkfs(); });
  for (int skip : {0, 8}) {
    SCOPED_TRACE(skip);
    ends = 0;
    watch(100ms, 300ms);
    std::thread later([&] {
      while (!ends) std::this_thread::sleep_for(1ms);
      rt::g_io_faults.clear();
    });
    run([&]() -> rt::Task<void> {
      if (skip) rt::g_io_faults.set(IoKind::kWrite, {.what = IoFaults::Fault::kHold});
      else rt::g_io_faults.set(IoKind::kRead, {.what = IoFaults::Fault::kHold});
      auto s = co_await open();
      co_await s->close();
    });
    later.join();
    EXPECT_EQ(ends, 1);
    w.reset();
  }
}

// Closing waits for the I/O, and that is noticed.
TEST_F(WatchTest, HungWhileClosed) {
  run([&]() -> rt::Task<void> {
    co_await mkfs();
    auto s = co_await open();
    watch(100ms, 300ms);
    rt::g_io_faults.set(IoKind::kWrite, {.what = IoFaults::Fault::kHold});
    bool closed = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await s->commit(write(1)), 0);
    });
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await s->close();
      closed = true;
    });
    EXPECT_TRUE(co_await until([&] { return ends == 1; }));
    EXPECT_FALSE(closed);
    rt::g_io_faults.clear();
    EXPECT_TRUE(co_await until([&] { return closed; }));
  });
}

// I/O that the kernel refuses was never under way.
TEST_F(WatchTest, RefusedIoIsNotUnderWay) {
  run([&]() -> rt::Task<void> {
    rt::AlignedBuf b(4096);
    EXPECT_LT(co_await r.pread(-1, b.data(), 4096, 0), 0);
    EXPECT_EQ(r.sign().io.sent, 0);
    EXPECT_EQ(r.sign().blocked, 0);
  });
}

// The oldest one is shown, in whatever order they are answered.
TEST_F(WatchTest, TheOldestIsShown) {
  run([&]() -> rt::Task<void> {
    const int fd = ::open(file.path().c_str(), O_RDWR | O_DIRECT);
    EXPECT_EQ(ftruncate(fd, 1 << 20), 0);
    rt::WaitGroup wg;
    auto read = [&](uint64_t off, std::chrono::milliseconds late) {
      wg.add();
      rt::g_io_faults.set(IoKind::kRead, {.what = IoFaults::Fault::kDelay, .times = 1, .delay = late});
      rt::spawn_fn([&, off]() -> rt::Task<void> {
        rt::AlignedBuf b(4096);
        EXPECT_EQ(co_await r.pread(fd, b.data(), 4096, off), 4096);
        wg.done();
      });
    };
    auto& io = r.sign().io;
    read(0, 200ms);
    read(4096, 50ms);  // in the middle: first
    read(8192, 400ms);
    co_await r.sleep_for(20ms);
    EXPECT_EQ(io.off, 0u);
    const int64_t first = io.sent;
    EXPECT_GT(first, 0);
    co_await r.sleep_for(100ms);
    EXPECT_EQ(io.off, 0u);
    EXPECT_EQ(io.sent, first);
    EXPECT_TRUE(co_await until([&] { return io.off == 8192; }));
    EXPECT_NE(io.sent, 0);
    EXPECT_EQ(io.len, 4096u);
    co_await wg.wait();
    EXPECT_EQ(io.sent, 0);
    ::close(fd);
  });
}

TEST(IoFaults, WhatALineSays) {
  IoFaults f;
  EXPECT_TRUE(f.parse(""));
  EXPECT_FALSE(f.take(IoKind::kRead));
  EXPECT_TRUE(f.parse("write hold 2\nflush delay=1500\n"));
  EXPECT_FALSE(f.take(IoKind::kRead));
  EXPECT_EQ(f.take(IoKind::kFlush)->delay, 1500ms);
  EXPECT_EQ(f.take(IoKind::kWrite)->what, IoFaults::Fault::kHold);
  EXPECT_TRUE(f.take(IoKind::kWrite));
  EXPECT_FALSE(f.take(IoKind::kWrite));
  for (auto bad : {"write", "write stop", "disk hold", "write hold -1", "write hold x", "write hold 1 2", "write delay=",
                   "write delay=-5", "write delay=1s", "all delay=99999999999999999999"})
    EXPECT_FALSE(f.parse(bad)) << bad;
  EXPECT_TRUE(f.take(IoKind::kFlush));  // as before
  EXPECT_TRUE(f.parse("all hold-answer"));
  for (IoKind k : {IoKind::kRead, IoKind::kWrite, IoKind::kFlush})
    EXPECT_EQ(f.take(k)->what, IoFaults::Fault::kHoldAnswer);
}

}  // namespace
