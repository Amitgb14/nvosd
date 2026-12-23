// Booting and leaving the OSDMap (src/osd/boot_state.h).
#include <gtest/gtest.h>

#include <functional>

#include "osd/boot_state.h"

using namespace nvosd;
using namespace std::chrono_literals;
using osd::BootState;
using Change = osd::BootState::Change;

namespace {

// An OSD and its monitor: as osd.cc does, every map is followed by a boot if
// one is due.
struct BootTest : ::testing::Test {
  rt::Reactor r;
  BootState b;
  int boots = 0, mark_downs = 0;

  Change map(bool up) {
    Change c = b.on_map(up);
    if (b.should_boot()) {
      ++boots;
      b.boot_sent();
    }
    return c;
  }
  void at(rt::Clock::duration d, std::function<void()> fn) {
    rt::spawn_fn([this, d, fn]() -> rt::Task<void> {
      co_await r.sleep_for(d);
      fn();
    });
  }
  // Leaves while what was planned with at() happens; how long it took.
  rt::Clock::duration leave(bool want, rt::Clock::duration timeout = 5s) {
    auto t0 = rt::Clock::now();
    rt::Clock::duration took{};
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await b.leave(r, timeout, [&] { ++mark_downs; }), want);
      took = rt::Clock::now() - t0;
    });
    r.run();
    return took;
  }
};

TEST_F(BootTest, BootsOnceUntilUp) {
  EXPECT_EQ(map(false), Change::kNone);
  EXPECT_EQ(map(false), Change::kNone);  // other maps while the boot is on its way
  EXPECT_EQ(boots, 1);
  EXPECT_EQ(map(true), Change::kUp);
  EXPECT_EQ(map(true), Change::kNone);
  EXPECT_EQ(boots, 1);
}

TEST_F(BootTest, WronglyMarkedDownBootsAgain) {
  map(false);
  map(true);
  EXPECT_EQ(map(false), Change::kDown);
  EXPECT_EQ(boots, 2);
  map(true);
  map(false);
  EXPECT_EQ(boots, 3);
}

// The race: the map that marks us down arrives while we shut down.
TEST_F(BootTest, MarkedDownWhileLeavingDoesNotBoot) {
  map(false);
  map(true);
  at(30ms, [&] { EXPECT_EQ(map(false), Change::kDown); });
  at(60ms, [&] { map(false); });  // and one more map before we exit
  EXPECT_LT(leave(true), 2s);     // done with the map, not after the timeout
  EXPECT_EQ(mark_downs, 1);
  EXPECT_EQ(boots, 1);
}

// Stopped just after booting: the boot is still at the monitors.
TEST_F(BootTest, BootInFlightIsMarkedDownWhenItArrives) {
  map(false);
  at(30ms, [&] {
    EXPECT_EQ(mark_downs, 0);
    map(true);
  });
  at(90ms, [&] {
    EXPECT_EQ(mark_downs, 1);
    map(false);
  });
  leave(true);
  EXPECT_EQ(mark_downs, 1);
  EXPECT_EQ(boots, 1);
}

TEST_F(BootTest, AnswerEndsTheWait) {
  map(false);
  map(true);
  at(30ms, [&] { b.mark_down_answered(); });  // refused: no map marks us down
  EXPECT_LT(leave(true), 2s);
  map(false);
  EXPECT_EQ(boots, 1);
}

TEST_F(BootTest, NoAnswerTimesOut) {
  map(false);
  map(true);
  EXPECT_GE(leave(false, 50ms), 50ms);
  map(false);  // too late, and still no boot
  EXPECT_EQ(boots, 1);
}

// osd_mon_shutdown_timeout of 0 or less: ask, but do not wait.
TEST_F(BootTest, NoTimeToWaitStillAsks) {
  for (auto timeout : {0s, -5s}) {
    b = BootState();
    boots = mark_downs = 0;
    map(false);
    map(true);
    EXPECT_LT(leave(false, timeout), 1s);
    map(false);
    EXPECT_EQ(mark_downs, 1);
    EXPECT_EQ(boots, 1);
  }
}

// Wrongly marked down, and stopped before the boot that follows is done.
TEST_F(BootTest, StoppedWhileBootingAgain) {
  map(false);
  map(true);
  map(false);
  EXPECT_EQ(boots, 2);
  at(30ms, [&] { map(true); });
  at(60ms, [&] { map(false); });
  EXPECT_LT(leave(true), 2s);
  EXPECT_EQ(mark_downs, 1);
  EXPECT_EQ(boots, 2);
}

// The monitors never take the boot: there is nothing to mark down.
TEST_F(BootTest, BootNeverAnsweredTimesOut) {
  map(false);
  EXPECT_GE(leave(false, 50ms), 50ms);
  EXPECT_EQ(mark_downs, 0);
  EXPECT_EQ(boots, 1);
}

TEST_F(BootTest, NeverBootedLeavesAtOnce) {
  EXPECT_LT(leave(true), 1s);
  map(false);
  EXPECT_EQ(mark_downs, 0);
  EXPECT_EQ(boots, 0);
}

}  // namespace
