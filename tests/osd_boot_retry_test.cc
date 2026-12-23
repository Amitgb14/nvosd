// When an OSD that is not up asks to be (src/osd/boot_retry.h).
#include <gtest/gtest.h>

#include "osd/boot_retry.h"

using namespace std::chrono_literals;
using nvosd::osd::BootRetry;
using Next = BootRetry::Next;
using State = BootRetry::State;

namespace {

const nvosd::rt::Clock::time_point t0 = nvosd::rt::Clock::now();

// All OSDs died at once: we have the newest map, and no other will come.
TEST(BootRetry, BootsAtOnceWithTheNewestMap) {
  BootRetry b;
  const State s{.have = 24};
  ASSERT_TRUE(b.ask(s, t0));
  EXPECT_EQ(b.answered(s, 24), Next::kBoot);
}

TEST(BootRetry, GetsTheMapsItMissesFirst) {
  BootRetry b;
  ASSERT_TRUE(b.ask({.have = 24}, t0));
  EXPECT_EQ(b.answered({.have = 24}, 25), Next::kGetMaps);  // one behind
  ASSERT_TRUE(b.ask({.have = 25}, t0 + 5s));
  EXPECT_EQ(b.answered({.have = 25}, 25), Next::kBoot);
}

TEST(BootRetry, AMapThatCameWhileAskingCounts) {
  BootRetry b;
  ASSERT_TRUE(b.ask({.have = 24}, t0));
  EXPECT_EQ(b.answered({.have = 26}, 25), Next::kBoot);  // newer than the answer
}

TEST(BootRetry, WithoutAnyMapItGetsOne) {
  BootRetry b;
  ASSERT_TRUE(b.ask({}, t0));
  EXPECT_EQ(b.answered({}, 0), Next::kGetMaps);
  ASSERT_TRUE(b.ask({}, t0 + 5s));
  EXPECT_EQ(b.answered({}, 1), Next::kGetMaps);
}

// Lost with a monitor: again, but not before there was time for an answer.
TEST(BootRetry, RepeatsABootThatHadNoEffect) {
  BootRetry b;
  const State s{.have = 24};
  ASSERT_TRUE(b.ask(s, t0));
  EXPECT_EQ(b.answered(s, 24), Next::kBoot);
  b.sent(t0 + 1s);
  EXPECT_FALSE(b.ask(s, t0 + 1s));
  EXPECT_FALSE(b.ask(s, t0 + 6s - 1ns));
  EXPECT_TRUE(b.ask(s, t0 + 6s));
}

// A boot sent on a new map counts too: no second one on its heels.
TEST(BootRetry, WaitsAfterABootSentElsewhere) {
  BootRetry b;
  b.sent(t0);
  EXPECT_FALSE(b.ask({.have = 24}, t0 + 1s));
  EXPECT_TRUE(b.ask({.have = 24}, t0 + 5s));
}

TEST(BootRetry, OneQuestionAtATime) {
  BootRetry b;
  const State s{.have = 24};
  ASSERT_TRUE(b.ask(s, t0));
  EXPECT_FALSE(b.ask(s, t0 + 1h));                       // no monitor answers
  EXPECT_EQ(b.answered(s, std::nullopt), Next::kNothing);  // the session was lost
  EXPECT_TRUE(b.ask(s, t0 + 1h));
}

TEST(BootRetry, NothingToDoWhileUp) {
  BootRetry b;
  EXPECT_FALSE(b.ask({.up = true, .have = 24}, t0));
  ASSERT_TRUE(b.ask({.have = 24}, t0));
  EXPECT_EQ(b.answered({.up = true, .have = 25}, 25), Next::kNothing);  // up meanwhile
  EXPECT_TRUE(b.ask({.have = 26}, t0 + 5s));                            // and down again
}

// The map would have us up with no process behind it.
TEST(BootRetry, NeverWhileLeaving) {
  BootRetry b;
  EXPECT_FALSE(b.ask({.leaving = true, .have = 24}, t0));
  ASSERT_TRUE(b.ask({.have = 24}, t0));
  EXPECT_EQ(b.answered({.leaving = true, .have = 24}, 24), Next::kNothing);
}

// noup set: not now, but once it is cleared.
TEST(BootRetry, WaitsUntilItMayBoot) {
  BootRetry b;
  ASSERT_TRUE(b.ask({.have = 24, .may_boot = false}, t0));
  EXPECT_EQ(b.answered({.have = 24, .may_boot = false}, 24), Next::kNothing);
  ASSERT_TRUE(b.ask({.have = 25}, t0 + 5s));
  EXPECT_EQ(b.answered({.have = 25}, 25), Next::kBoot);
}

}  // namespace
