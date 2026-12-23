// A client's ops that come upon data that cannot be read (osd/read_repair.h).
#include <gtest/gtest.h>

#include <errno.h>
#include <string>

#include "osd/read_repair.h"
#include "rt/reactor.h"

using namespace nvosd;
using namespace nvosd::osd;

namespace {

// Runs with a copy that is `bad`; what was called: r(un), f(ix).
struct Case {
  bool bad = true;
  bool stays_bad = false;   // also after a repair
  bool swallowed = false;   // the ops succeed in spite of it (a class method)
  Repair repair = Repair::kDone;
  std::string calls;
  int result = 1;

  bool go() {
    rt::Reactor r(rt::ReactorOptions{});
    bool ok = false, done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      auto run = [&](bool* unreadable) -> rt::Task<int> {
        calls += 'r';
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
        *unreadable = bad;
        co_return bad && !swallowed ? -EIO : 0;
      };
      auto fix = [&]() -> rt::Task<Repair> {
        calls += 'f';
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
        if (repair == Repair::kDone && !stays_bad) bad = false;
        co_return repair;
      };
      ok = co_await run_repairing(run, fix, &result);
      done = true;
    });
    r.run();
    EXPECT_TRUE(done);
    return ok;
  }
};

TEST(ReadRepair, GoodDataRunsOnce) {
  Case c{.bad = false};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "r");
  EXPECT_EQ(c.result, 0);
}
TEST(ReadRepair, RepairedAndRunAgain) {
  Case c;
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rfr");
  EXPECT_EQ(c.result, 0);
}
TEST(ReadRepair, NoOtherCopyIsAnError) {
  Case c{.repair = Repair::kNoCopy};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rf");
  EXPECT_EQ(c.result, -EIO);
}
// A device that damages what is written to it: an answer, not a loop.
TEST(ReadRepair, BadAgainIsAnError) {
  Case c{.stays_bad = true};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rfr");
  EXPECT_EQ(c.result, -EIO);
}
// A class method that went on without the data runs again with it.
TEST(ReadRepair, AnErrorThatTheOpsSwallowed) {
  Case c{.swallowed = true};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rfr");
  EXPECT_EQ(c.result, 0);
}
// What a method made of data it did not get counts for nothing.
TEST(ReadRepair, ASwallowedErrorWithNoOtherCopy) {
  Case c{.swallowed = true, .repair = Repair::kNoCopy};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rf");
  EXPECT_EQ(c.result, -EIO);
}
TEST(ReadRepair, ASwallowedErrorThatStays) {
  Case c{.stays_bad = true, .swallowed = true};
  EXPECT_TRUE(c.go());
  EXPECT_EQ(c.calls, "rfr");
  EXPECT_EQ(c.result, -EIO);
}
TEST(ReadRepair, ThePgMoved) {
  Case c{.repair = Repair::kMoved};
  EXPECT_FALSE(c.go());
  EXPECT_EQ(c.calls, "rf");
}

}  // namespace
