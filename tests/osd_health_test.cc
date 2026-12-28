// A disk that does not answer, a slow one, and a core that stands still
// (src/osd/health.h, src/rt/io_sign.h): the rule with a clock of the test's, then
// the real reactor and store, with I/O that is held back (src/rt/io_faults.h).
#include <fcntl.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <random>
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

// An OSD's cores and disk; a look each second. An I/O without an answer is found a look
// after the limit: only then is it sure that its core had looked for the answer.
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
      if (run[i]) cores[i].loops += 1000;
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
  EXPECT_EQ(wait(15), P(15, Change::kNone));
  EXPECT_TRUE(h.healthy());
  EXPECT_EQ(wait(100), P(1, Change::kUnhealthy));
  EXPECT_FALSE(h.healthy());
  EXPECT_FALSE(h.may_boot());
  EXPECT_EQ(h.why().text(),
            "a write of 8192 bytes at 4096 of the disk has had no answer for 16.0 s, nor has any other I/O (core 0)");
  EXPECT_EQ(wait(1000), P(135, Change::kEnd));  // 151 s in all
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));  // said once
  done();
  look();
  EXPECT_FALSE(h.healthy());  // it is too late
}

TEST_F(HealthTest, IdleForAnHourThenOneIo) {
  EXPECT_EQ(wait(3600), P(3600, Change::kNone));
  send();
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));
}

TEST_F(HealthTest, OneLostAmongMany) {
  send();
  // Those sent up to 14 s later are answered: that can be a queue.
  EXPECT_EQ(wait(14, [&] { answer(); }), P(14, Change::kNone));
  EXPECT_EQ(wait(100, [&] { answer(); }), P(2, Change::kUnhealthy));
  EXPECT_EQ(h.why().why, Why::kOvertaken);
}

// Lost, others go on for a while, and then there is no more load.
TEST_F(HealthTest, OneLostAndThenNoLoad) {
  send();
  EXPECT_EQ(wait(10, [&] { answer(); }), P(10, Change::kNone));
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));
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
  EXPECT_EQ(wait(100, [&] { answer(); }), P(2, Change::kUnhealthy));
  EXPECT_EQ(wait(1000, [&] { answer(); }), P(90, Change::kEnd));
}

TEST_F(HealthTest, AFlushInSilenceMayNot) {
  send(0, IoKind::kFlush);
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));
  EXPECT_EQ(h.why().text(), "a flush of the disk has had no answer for 16.0 s, nor has any other I/O (core 0)");
}

// The flush is the older one, but it is the write that is lost.
TEST_F(HealthTest, AWriteBehindASlowFlush) {
  send(0, IoKind::kFlush);
  wait(5, [&] { answer(); });
  send();
  EXPECT_EQ(wait(100, [&] { answer(); }), P(16, Change::kUnhealthy));
  EXPECT_EQ(h.why().io.kind, IoKind::kWrite);
}

TEST_F(HealthTest, TheFlushIsBoundedByTheEnd) {
  limits = Health::Limits::seconds(15, 40);
  EXPECT_EQ(limits.flush(), 40 * S);
  EXPECT_EQ(Health::Limits::seconds(15, 0).flush(), 60 * S);
  EXPECT_EQ(Health::Limits::seconds(15, 10).flush(), 15 * S);
  send(0, IoKind::kFlush);
  EXPECT_EQ(wait(100, [&] { answer(); }), P(41, Change::kEnd));
}

TEST_F(HealthTest, OneCoresIoIsLost) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  send(1);
  EXPECT_EQ(wait(100, [&] { answer(0, 0); }), P(16, Change::kUnhealthy));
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
  EXPECT_EQ(wait(20), P(16, Change::kUnhealthy));
  wait(10);
  done();
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  EXPECT_TRUE(h.healthy());
  EXPECT_EQ(h.lasted(), 11 * S);
  wait(14, [&] { answer(); });
  EXPECT_FALSE(h.may_boot());
  wait(100);  // no hang, but nothing was asked
  EXPECT_FALSE(h.may_boot());
  wait(1, [&] { answer(101 * S); });  // sent a second before that time was over
  EXPECT_FALSE(h.may_boot());
  wait(1, [&] { answer(101 * S); });  // and this one just when it was
  EXPECT_TRUE(h.may_boot());
  EXPECT_EQ(h.times(), 1u);
}

// It answers for 10 s and hangs for 20, in turn: it never boots, and says how often.
TEST_F(HealthTest, ADiskThatHangsInTurnDoesNotBoot) {
  send();
  EXPECT_EQ(wait(20), P(16, Change::kUnhealthy));
  for (int i = 0; i < 20; ++i) {
    done();
    EXPECT_EQ(wait(1), P(1, Change::kHealthy));
    for (int s = 0; s < 10; ++s) {
      wait(1, [&] { answer(); });
      EXPECT_FALSE(h.may_boot());
    }
    send();
    EXPECT_EQ(wait(20, [&] { EXPECT_FALSE(h.may_boot()); }), P(16, Change::kUnhealthy));
  }
  EXPECT_EQ(h.times(), 21u);
}

// Not long enough to be unhealthy, but no disk to boot with either.
TEST_F(HealthTest, ShortHangsPutTheBootOff) {
  send();
  wait(16);
  done();
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  for (int i = 0; i < 10; ++i) {
    wait(6);
    send();
    EXPECT_EQ(wait(10), P(10, Change::kNone));
    done();
    EXPECT_FALSE(h.may_boot());
  }
  wait(20, [&] { answer(); });
  EXPECT_TRUE(h.may_boot());
}

// Core 1's flush is lost, and there is no other load. Once core 0's I/O is answered it is
// healthy, as a flush may be overtaken for 60 s; but if it booted after 15, it would be up
// only until then.
TEST_F(HealthTest, AHungFlushPutsTheBootOff) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  send(1, IoKind::kFlush);
  EXPECT_EQ(wait(20), P(16, Change::kUnhealthy));
  wait(24);  // 40 s
  EXPECT_EQ(wait(1, [&] { answer(); }), P(1, Change::kHealthy));
  EXPECT_EQ(wait(17, [&] {  // 58 s
              answer();
              EXPECT_FALSE(h.may_boot());
            }),
            P(17, Change::kNone));
  EXPECT_FALSE(h.may_boot());
  wait(1, [&] {
    answer(now - cores[1].flush.sent, 1);
    cores[1].flush = {};
    answer();
  });
  wait(13, [&] { answer(); });
  EXPECT_FALSE(h.may_boot());
  wait(1, [&] { answer(); });
  EXPECT_TRUE(h.may_boot());
  EXPECT_EQ(h.times(), 1u);
}

// The boot waits for the shorter one of the time when it became unhealthy and that of now.
TEST_F(HealthTest, AnotherTimeWhileTheBootWaits) {
  struct { int64_t before, now; int waits; } cases[] = {
      {15, 15, 15}, {15, 16, 15}, {15, 3600, 15}, {15, INT64_MAX, 15}, {60, 15, 15}, {15, 5, 5}, {15, 1, 1}};
  for (auto& c : cases)
    for (bool healthy_first : {true, false}) {
      SCOPED_TRACE(testing::Message() << c.before << ", then " << c.now << (healthy_first ? "" : ", while unhealthy"));
      h = {};
      cores.assign(1, {});
      limits = Health::Limits::seconds(c.before, 0);
      look();
      send();
      EXPECT_EQ(wait(100).second, Change::kUnhealthy);
      if (!healthy_first) limits = Health::Limits::seconds(c.now, 0);
      done();
      EXPECT_EQ(wait(1), P(1, Change::kHealthy));
      limits = Health::Limits::seconds(c.now, 0);
      wait(c.waits - 1, [&] { answer(); });
      EXPECT_FALSE(h.may_boot());
      wait(1, [&] { answer(); });
      EXPECT_TRUE(h.may_boot());
    }
  // Off: at once.
  limits = kDefaults;
  send();
  EXPECT_EQ(wait(100).second, Change::kUnhealthy);
  limits = Health::Limits::seconds(0, 0);
  EXPECT_FALSE(h.may_boot());
  wait(1);
  EXPECT_TRUE(h.may_boot());
}

// It answers for 2 or 3 s and hangs for 6, in turn, with a limit of 4 s, and all that asks
// it is a probe, a second after the last one was answered. However that falls together with
// the looks: it has never answered for 4 s, so there is no boot. (With 3 s there was one, as
// in hung-check.sh, while it was enough to see no hang: when the 4 s were over, the probe
// that hung had only just been sent.)
TEST(HealthProbe, ShortTurnsNeverBoot) {
  constexpr int64_t ms = 1'000'000;
  const auto limits = Health::Limits::seconds(4, 0);
  auto run = [&](int64_t good, int64_t turn, int64_t look, bool sleeps) {
    Health h;
    HungRule::Core c;
    c.asleep = sleeps;
    const int64_t t0 = 1'000'000;
    int64_t sent = 0, next = t0;
    bool was_down = false;
    for (int64_t t = t0; t < t0 + 150'000; t += 100) {
      // First a long one, then in turn.
      const bool answers = t < t0 + 5000 || (t > t0 + 20'000 && (t - t0 + turn) % (6000 + good) < good);
      if (!sleeps) c.loops += 2;
      if (!sent && t >= next) {
        sent = t;
        c.io = {t * ms, IoKind::kRead, 0, 4096};
        c.loops += 2;
      }
      if (sent && answers) {
        c.last_answer = t * ms;
        c.newest_answered = sent * ms;
        c.io = {};
        c.loops += 2;
        sent = 0;
        next = t + 1000;
      }
      if ((t - t0) % 800 != look) continue;
      h.look(t * ms, {c}, limits, true);
      was_down |= !h.may_boot();
      ASSERT_FALSE(was_down && h.may_boot()) << "after " << t - t0 << " ms";
    }
    ASSERT_TRUE(was_down);
  };
  for (bool sleeps : {false, true})
    for (int64_t good : {2000, 3000})
      for (int64_t turn = 0; turn < 6000 + good; turn += 100)
        for (int64_t look = 0; look < 800; look += 100) {
          SCOPED_TRACE(testing::Message() << "answers for " << good << " ms, turn " << turn << ", look " << look
                                          << (sleeps ? ", asleep" : ", awake"));
          run(good, turn, look, sleeps);
          if (HasFatalFailure()) return;
        }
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
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));
}

// Opening or closing a store: busy for longer than the end, with an I/O under way
// whose answer it has not taken.
TEST_F(HealthTest, ABusyCoreWhileTheOsdStartsOrStops) {
  cores_too = false;
  send();
  run[0] = 0;
  EXPECT_EQ(wait(1000), P(1000, Change::kNone));
  ++cores[0].loops;  // now it runs, but may not have come to its answers yet
  EXPECT_EQ(wait(1), P(1, Change::kNone));
  run[0] = 1;  // it has, many times, and there is none
  EXPECT_EQ(wait(1), P(1, Change::kEnd));
}

// The same with a core beside it whose I/O goes on, sent later and answered.
TEST_F(HealthTest, ABusyCoreBesideOneThatIsAnswered) {
  cores_too = false;
  cores.resize(2);
  run = {1, 1};
  wait(1);
  send(1);
  run[1] = 0;
  EXPECT_EQ(wait(1000, [&] { answer(); }), P(1000, Change::kNone));
  // One pass, which had not come to its answers when we looked; then it takes it.
  ++cores[1].loops;
  EXPECT_EQ(wait(1, [&] { answer(); }), P(1, Change::kNone));
  done(1);
  run[1] = 1;
  EXPECT_EQ(wait(1000, [&] { answer(); }), P(1000, Change::kNone));
  send(1);  // and a lost one is found
  EXPECT_EQ(wait(100, [&] { answer(); }), P(16, Change::kUnhealthy));
}

// The start is over, and with it what a core did for longer than the end: a look
// right then, before the core has begun its next pass.
TEST_F(HealthTest, WhatWasBeforeTheSwitchDoesNotCount) {
  cores_too = false;
  run[0] = 0;
  EXPECT_EQ(wait(200), P(200, Change::kNone));
  cores_too = true;
  EXPECT_EQ(look(), Change::kNone);
  EXPECT_EQ(wait(14), P(14, Change::kNone));
  EXPECT_EQ(wait(100), P(1, Change::kUnhealthy));
}

// A full queue: core 1 waits for 40 s to hand over its I/O, and core 0 gets answers,
// to what it had sent before.
TEST_F(HealthTest, ABlockedCallIsSlowAsOtherIo) {
  cores.resize(2);
  run = {1, 1};
  wait(1);
  const int64_t t0 = now;
  auto block = [&](IoKind k) {
    cores[1].blocked = now;
    cores[1].blocked_kind = k;
    run[1] = 0;
  };
  block(IoKind::kSubmit);
  EXPECT_EQ(wait(1000, [&] { answer(now - t0); }), P(1000, Change::kNone));
  // What core 0 sent 15 s later is answered: this one is lost.
  cores[1].blocked = now;
  EXPECT_EQ(wait(100, [&] { answer(); }), P(15, Change::kUnhealthy));
  EXPECT_EQ(h.why().text(), "core 1 waits in a submission of I/O of the disk for 15.0 s");
  cores[1].blocked = 0;
  run[1] = 1;
  EXPECT_EQ(wait(1), P(1, Change::kHealthy));
  block(IoKind::kFlush);  // has four times as long
  EXPECT_EQ(wait(100, [&] { answer(); }), P(60, Change::kUnhealthy));
}

// Busy for longer than the end, with an I/O that was answered long ago, and then nothing
// to do: it says that it sleeps before it looks for answers. A look just then.
TEST_F(HealthTest, ABusyCoreThatGoesToSleep) {
  for (int busy : {20, 200}) {
    h = Health();
    cores_too = false;
    cores[0] = {};
    run[0] = 1;
    wait(3);
    send();
    run[0] = 0;
    EXPECT_EQ(wait(busy), P(busy, Change::kNone));
    ++cores[0].loops;
    cores[0].asleep = true;
    EXPECT_EQ(wait(1), P(1, Change::kNone));
    done();
    cores[0].asleep = false;
    run[0] = 1;
    EXPECT_EQ(wait(100), P(100, Change::kNone));
  }
}

// Many short calls that wait for the disk, in one pass: not a core that stands still.
TEST_F(HealthTest, ALongPassOfBlockingCalls) {
  run[0] = 0;
  EXPECT_EQ(wait(1000, [&] { answer(); }), P(1000, Change::kNone));
  EXPECT_EQ(wait(1000, [&] { cores[0].blocked = now; }), P(1000, Change::kNone));
  cores[0].blocked = 0;
  EXPECT_EQ(wait(100), P(16, Change::kUnhealthy));  // now it stands still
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
  EXPECT_EQ(wait(15), P(15, Change::kNone));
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
  EXPECT_EQ(now - t0, 20 * S);
}

TEST_F(HealthTest, ZeroTurnsEitherOff) {
  limits = Health::Limits::seconds(0, 150);
  send();
  EXPECT_EQ(wait(1000), P(151, Change::kEnd));
  h = Health();
  limits = Health::Limits::seconds(15, 0);
  look();
  now += S;
  send();
  EXPECT_EQ(wait(1000), P(16, Change::kUnhealthy));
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
  EXPECT_EQ(wait(1000), P(16, Change::kEnd));
}

// ------------------------------------------- the rule against a model of an OSD

// Cores that work, wait for the disk in a call, and sleep as rt::Reactor does (it says so
// before it looks for answers, also after long work), a disk
// that answers in any order, and looks at any time. In ms.
struct Model {
  static constexpr int64_t T = 15'000, End = 40'000, kNever = INT64_MAX / 4;
  struct Io {
    int64_t begun, sent, due;  // due: when the disk answers
    IoKind kind;
  };
  struct Core {
    std::vector<Io> ios;
    enum { kWork, kCall, kSubmit, kReap, kSleep } at = kReap;
    int64_t until = 0, begun = 0;
    int calls = 0, sends = 0;  // still to do in this pass
    IoKind call = IoKind::kRead;
    HungRule::Core sign;
  };
  std::mt19937_64 rng;
  std::vector<Core> cores;
  int64_t now = 1'000'000, lost = 0;  // when an I/O was lost
  IoKind lost_kind = IoKind::kRead;
  bool counted = false;  // cores that stand still
  bool dozed = false;    // a core just went to sleep
  int64_t longest;       // a core works or waits so long at a time
  int64_t slowest;       // I/O

  int64_t any(int64_t a, int64_t b) { return std::uniform_int_distribution<int64_t>(a, b)(rng); }
  bool one_in(int n) { return any(1, n) == 1; }
  // Mostly short, now and then up to the most.
  int64_t span(int64_t most, int seldom) { return one_in(seldom) ? any(0, most) : any(0, std::min<int64_t>(most, 20)); }

  Model(uint64_t seed, int64_t longest_, int64_t slowest_) : rng(seed), longest(longest_), slowest(slowest_) {
    cores.resize(size_t(any(1, 4)));
  }
  static void show(Core& c) {
    c.sign.io = c.sign.flush = {};
    for (auto& io : c.ios) {  // the oldest first, as they were sent
      auto& o = io.kind == IoKind::kFlush ? c.sign.flush : c.sign.io;
      if (!o.sent) o = {io.sent * 1'000'000, io.kind, 0, 0};
    }
  }
  static void answered(Core& c, int64_t begun, int64_t t) {
    c.sign.last_answer = t * 1'000'000;
    c.sign.newest_answered = std::max(c.sign.newest_answered, begun * 1'000'000);
  }
  void begin(Core& c) {
    ++c.sign.loops;
    c.calls = one_in(20) ? int(any(1, 5)) : 0;
    c.sends = one_in(3) && c.ios.size() < 40 ? int(any(1, 4)) : 0;
    work(c);
  }
  void work(Core& c) {
    c.at = Core::kWork;
    c.until = now + span(counted ? std::min(longest, T - 1500) : longest, 300);
  }
  void sleep(Core& c) {
    c.at = Core::kSleep;
    c.sign.asleep = dozed = true;
    c.until = one_in(10) ? now + any(0, 100'000) : now + any(0, 50);
  }
  // One core until `now`; true: it went on.
  bool step(Core& c) {
    if (c.at == Core::kSleep) {
      const bool wake = now >= c.until || std::any_of(c.ios.begin(), c.ios.end(), [&](auto& io) { return io.due <= now; });
      if (!wake) return false;
      c.sign.asleep = false;
      c.at = Core::kReap;
    }
    if (now < c.until && c.at != Core::kReap) return false;
    switch (c.at) {
      case Core::kCall:
        answered(c, c.begun, now);
        c.sign.blocked = 0;
        --c.calls;
        work(c);
        return true;
      case Core::kWork:
        c.begun = now;
        c.sign.blocked = now * 1'000'000;
        if (c.calls) {
          c.at = Core::kCall;
          c.call = c.sign.blocked_kind = IoKind(any(0, 2));
          c.until = now + std::min(span(slowest, 50), T - 1);
        } else if (c.sends) {
          c.at = Core::kSubmit;
          c.sign.blocked_kind = IoKind::kSubmit;
          c.until = now + std::min(span(slowest, 200), T - 1);
        } else {
          c.sign.blocked = 0;
          c.at = Core::kReap;
          if (one_in(4)) {  // that was after it looked for answers, and the next pass has nothing to do
            ++c.sign.loops;
            sleep(c);
            return false;  // (a look may come right now)
          }
        }
        return true;
      case Core::kSubmit:
        c.sign.blocked = 0;
        for (; c.sends; --c.sends)  // some of them done before the call is over
          c.ios.push_back({c.begun, now, any(c.begun, now) + span(slowest, 10), IoKind(any(0, 2))});
        show(c);
        c.at = Core::kReap;
        return true;
      case Core::kReap: {
        for (auto& io : c.ios)
          if (io.due <= now) answered(c, io.begun, now);
        std::erase_if(c.ios, [&](auto& io) { return io.due <= now; });
        show(c);
        if (one_in(5)) {
          sleep(c);
        } else {
          begin(c);
        }
        return true;
      }
      case Core::kSleep: break;
    }
    return false;
  }
  void pass(int64_t ms) {
    auto steps = [&] {
      dozed = false;
      for (auto& c : cores)
        for (int n = 0; n < 5 && step(c); ++n) {}
    };
    for (int64_t end = now + ms; now < end; now += 10) steps();
    // Every other time up to when a core goes to sleep: there is little time to see that.
    if (one_in(2))
      for (int i = 0; i < 20 && !dozed; ++i, now += 10) steps();
  }
  // From now on one I/O has no answer, ever. False: none is under way.
  bool lose() {
    Core& c = cores[size_t(any(0, int64_t(cores.size()) - 1))];
    if (c.at == Core::kCall && one_in(2)) {
      lost = now, lost_kind = c.call;
      c.until = kNever;
      return true;
    }
    if (c.ios.empty()) return false;
    Io& io = c.ios[size_t(any(0, int64_t(c.ios.size()) - 1))];
    if (io.due <= now) return false;
    lost = now, lost_kind = io.kind;
    io.due = kNever;
    return true;
  }
  // All of us stopped for a while, and the disk as well.
  void stopped(int64_t ms) {
    now += ms;
    for (auto& c : cores) {
      c.until += ms;
      for (auto& io : c.ios) io.due += ms;
    }
  }
  void count(bool on) {
    counted = on;
    if (on)
      for (auto& c : cores)
        if (c.at == Core::kWork) c.until = std::min(c.until, now + T - 1500);
  }
  Change look(Health& h, bool with_end = true) {
    std::vector<HungRule::Core> s;
    for (auto& c : cores) s.push_back(c.sign);
    return h.look(now * 1'000'000, std::move(s), {T * 1'000'000, with_end ? End * 1'000'000 : 0}, counted);
  }
};

// A disk that answers everything within the limit, and an OSD that does anything:
// never unhealthy, never the end.
TEST(HealthModel, AHealthyOsdStaysHealthy) {
  uint64_t looks = 0;
  for (uint64_t seed = 1; seed <= 150; ++seed) {
    // At the start and the stop a core may work for longer than the end.
    Model m(seed, seed % 3 ? 100'000 : 10'000, seed % 2 ? Model::T : 200);
    Health h;
    for (int i = 0; i < 2000; ++i, ++looks) {
      m.pass(m.one_in(20) ? m.any(10, 4900) : m.any(900, 1100));
      if (m.one_in(100)) m.count(!m.counted);
      if (m.one_in(300)) m.stopped(m.any(5000, 200'000));
      const auto c = m.look(h);
      ASSERT_EQ(c, Change::kNone) << "seed " << seed << ", look " << i << ": " << h.why().text();
    }
    ASSERT_TRUE(h.healthy() && h.may_boot() && h.times() == 0);
  }
  EXPECT_EQ(looks, 300'000u);
}

// The same, and one I/O is lost: found within a fixed time, and never before it is as
// old as the limit. What was sent last before that time may take T to be answered, and
// then silence T; a core that works or waits comes to its answers two passes later.
TEST(HealthModel, ALostIoIsFoundInTime) {
  constexpr int64_t T = Model::T, kPass = 6 * 2 * 3000, kLooks = 4 * 1100;
  int kinds[3] = {}, calls = 0;
  for (uint64_t seed = 1; seed <= 1500; ++seed) {
    Model m(seed, 3000, seed % 2 ? 3000 : 200);
    m.counted = seed % 5;
    Health h;
    for (int i = int(m.any(3, 40)); i; --i) {
      m.pass(m.any(900, 1100));
      ASSERT_EQ(m.look(h, false), Change::kNone) << "seed " << seed << ": " << h.why().text();
    }
    while (!m.lose()) m.pass(10);
    const bool flush = m.lost_kind == IoKind::kFlush;
    ++kinds[int(m.lost_kind)];
    const int64_t bound = (flush ? 4 : 1) * T + 3000 + T + 2 * kPass + kLooks;
    Change c;
    do {
      m.pass(m.any(900, 1100));
      c = m.look(h, false);
    } while (c == Change::kNone && m.now - m.lost < 10 * bound);
    ASSERT_EQ(c, Change::kUnhealthy) << "seed " << seed;
    ASSERT_LE(m.now - m.lost, bound) << "seed " << seed << ": " << h.why().text();
    ASSERT_GE(h.why().age, T * 1'000'000) << "seed " << seed;
    calls += h.why().why == Why::kBlocked;
  }
  for (int n : kinds) EXPECT_GT(n, 50);
  EXPECT_GT(calls, 20);
}

// ------------------------------------------------------------ the log, the end

struct FullPipe {
  int fd[2];
  FullPipe() {
    EXPECT_EQ(pipe2(fd, O_NONBLOCK), 0);
    const std::string s(4096, 'x');
    while (::write(fd[1], s.data(), s.size()) > 0) {}
    fcntl(fd[1], F_SETFL, 0);
  }
  std::string rest() {
    std::string out(1 << 20, 0);
    fcntl(fd[0], F_SETFL, O_NONBLOCK);
    const ssize_t n = ::read(fd[0], out.data(), out.size());
    out.resize(n > 0 ? size_t(n) : 0);
    out.erase(0, out.find_first_not_of('x'));
    return out;
  }
};

TEST(Say, WritesInOrderAndDoesNotWaitForLong) {
  FullPipe p;
  const auto t0 = rt::Clock::now();
  for (int i = 0; i < 150; ++i) EXPECT_FALSE(osd::say("line " + std::to_string(i), 1ms, p.fd[1]));
  EXPECT_LT(rt::Clock::now() - t0, 5s);
  std::string got;
  const auto end = rt::Clock::now() + 10s;
  while (got.find("line 99\n") == got.npos && rt::Clock::now() < end) {
    got += p.rest();
    std::this_thread::sleep_for(1ms);
  }
  EXPECT_EQ(got.substr(0, 14), "line 0\nline 1\n");
  EXPECT_TRUE(osd::say("and on", 10s, p.fd[1]));  // the log goes on
  EXPECT_TRUE(p.rest().ends_with("and on\n"));
}
// A pipe that does not block, as Ceph's log makes ours: no line is lost, nor a part of one.
TEST(Say, ANonBlockingPipeThatIsFull) {
  FullPipe p;
  fcntl(p.fd[1], F_SETFL, O_NONBLOCK);
  const std::string line(100'000, 'a');  // more than it takes
  EXPECT_FALSE(osd::say(line, 50ms, p.fd[1]));
  std::string got;
  const auto end = rt::Clock::now() + 10s;
  while (!got.ends_with("\n") && rt::Clock::now() < end) {
    got += p.rest();
    std::this_thread::sleep_for(1ms);
  }
  EXPECT_EQ(got, line + "\n");
}
// The log takes nothing, and the times are shorter than a wait for it: still the end.
TEST(Say, TheWatchDoesNotWaitForTheLog) {
  FullPipe p;
  rt::IoSign s;  // of a core in a call that does not come back
  s.asleep = false;
  s.blocked = rt::IoSign::ns(rt::Clock::now());
  std::atomic<int> ends{0};
  auto env = osd::HealthWatch::alone("osd.0: ", [] { return Health::Limits::seconds(1, 3); }, p.fd[1]);
  env.end = [&](const std::string&) { ++ends; };
  const auto t0 = rt::Clock::now();
  osd::HealthWatch w({&s}, env);
  while (!ends && rt::Clock::now() - t0 < 10s) std::this_thread::sleep_for(10ms);
  EXPECT_EQ(ends, 1);
  EXPECT_GE(rt::Clock::now() - t0, 3s);
  EXPECT_LT(rt::Clock::now() - t0, 5s);
  EXPECT_EQ(w.times(), 1u);
  p.rest();  // the writer of the log goes on before the pipe goes
  EXPECT_TRUE(osd::say("done", 10s, p.fd[1]));
}
TEST(Say, AClosedLog) { EXPECT_TRUE(osd::say("nobody", 10s, 1000)); }

// The end with a log that takes nothing: marked down first, and the process ends.
using EndDeathTest = ::testing::Test;
TEST(EndDeathTest, TheLogDoesNotHoldItUp) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  FullPipe marked;
  marked.rest();
  auto end = [&] {
    FullPipe log;
    dup2(log.fd[1], 2);
    osd::end_hung([&] { EXPECT_EQ(::write(marked.fd[1], "down", 4), 4); }, "why", 1500ms);
  };
  const auto t0 = rt::Clock::now();
  EXPECT_EXIT(end(), ::testing::ExitedWithCode(1), "");
  EXPECT_LT(rt::Clock::now() - t0, 20s);
}
TEST(EndDeathTest, SaysWhyAndAborts) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(osd::end_hung([] {}, "the reason", 60s), ::testing::KilledBySignal(SIGABRT), "the reason");
}
// Not even if asking the monitors hangs.
TEST(EndDeathTest, NorDoesMarkingDown) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(osd::end_hung([] { std::this_thread::sleep_for(1h); }, "x", 500ms), ::testing::ExitedWithCode(1), "");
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
    const auto end = rt::Clock::now() + 20s;
    while (!w->may_boot() && rt::Clock::now() < end) {
      EXPECT_TRUE(co_await s->probe());  // as the OSD does
      co_await r.sleep_for(5ms);
    }
    EXPECT_TRUE(w->may_boot());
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

// One write is lost, and all that is answered are reads that wait on the core.
TEST_F(WatchTest, OneLostWriteWhileBlockingReadsGoOn) {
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
      ceph::bufferlist out;
      EXPECT_EQ(s->read_now(obj(0), 0, 4096, &out), 0);
      co_await r.sleep_for(5ms);
    }
    EXPECT_EQ(bad, 1);
    EXPECT_NE(text().find("a write of"), std::string::npos) << text();
    EXPECT_NE(text().find("but later I/O has"), std::string::npos) << text();
    rt::g_io_faults.clear();
    EXPECT_TRUE(co_await until([&] { return committed; }));
    co_await s->close();
  });
}

// Handing over I/O takes long, for a full queue: little at a time, and what was
// answered meanwhile is taken. All of it for longer than the end.
TEST_F(WatchTest, SlowSubmissions) {
  run([&]() -> rt::Task<void> {
    const int fd = ::open(file.path().c_str(), O_RDWR | O_DIRECT);
    constexpr int kIos = 30;
    EXPECT_EQ(ftruncate(fd, kIos << 20), 0);
    watch(300ms, 600ms);
    w->cores_count(true);
    rt::g_io_faults.set(IoKind::kSubmit, {.what = IoFaults::Fault::kDelay, .delay = 50ms});
    const uint64_t calls = rt::g_aio_stats.calls;
    rt::WaitGroup wg;
    for (int i = 0; i < kIos; ++i) {
      wg.add();
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        rt::AlignedBuf b(1 << 20);
        std::memset(b.data(), 'a' + i % 26, 1 << 20);
        EXPECT_EQ(co_await r.pwrite(fd, b.data(), 1 << 20, uint64_t(i) << 20), 1 << 20);
        wg.done();
      });
    }
    co_await wg.wait();
    EXPECT_EQ(rt::g_aio_stats.calls - calls, uint64_t(kIos));  // 1 MiB each
    EXPECT_EQ(text(), "");
    // Small ones still go together, and one larger than the limit goes alone.
    rt::g_io_faults.clear();
    const uint64_t before = rt::g_aio_stats.calls;
    for (size_t len : {size_t(4096), size_t(4096), size_t(4096), size_t(4 << 20), size_t(4096)}) {
      wg.add();
      rt::spawn_fn([&, len]() -> rt::Task<void> {
        rt::AlignedBuf b(len);
        EXPECT_EQ(co_await r.pread(fd, b.data(), len, 0), long(len));
        EXPECT_EQ(b.data()[len - 1], char('a' + (len - 1) / (1 << 20)));
        wg.done();
      });
    }
    co_await wg.wait();
    EXPECT_EQ(rt::g_aio_stats.calls - before, 3u);
    // One that never returns.
    rt::g_io_faults.set(IoKind::kSubmit, {.what = IoFaults::Fault::kHold});
    std::thread later([&] {
      while (!ends) std::this_thread::sleep_for(1ms);
      rt::g_io_faults.clear();
    });
    rt::AlignedBuf b(4096);
    EXPECT_EQ(co_await r.pread(fd, b.data(), 4096, 0), 4096);
    later.join();
    EXPECT_NE(text().find("core 0 waits in a submission of I/O"), std::string::npos) << text();
    ::close(fd);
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
  EXPECT_TRUE(f.parse("write hold 2\nflush delay=1500\nsubmit hold 1"));
  EXPECT_FALSE(f.take(IoKind::kRead));
  EXPECT_EQ(f.take(IoKind::kFlush)->delay, 1500ms);
  EXPECT_TRUE(f.take(IoKind::kSubmit));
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
  EXPECT_FALSE(f.take(IoKind::kSubmit));
}

}  // namespace
