// The full state an OSD reports to the monitors: as ceph-osd works it out.
#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <vector>

#include "osd/full_state.h"
#include "osd/store_waits.h"

using nvosd::full_bits;
using nvosd::full_state;

namespace {

// Ceph's defaults: nearfull 0.85, backfillfull 0.90, full 0.95, failsafe 0.97.
unsigned st(double r) { return full_state(r, 0.85f, 0.90f, 0.95f, 0.97f); }

TEST(FullState, ByRatio) {
  EXPECT_EQ(st(0.0), 0u);
  EXPECT_EQ(st(0.85), 0u);  // strictly above, as ceph-osd
  EXPECT_EQ(st(0.86), unsigned(CEPH_OSD_NEARFULL));
  EXPECT_EQ(st(0.91), unsigned(CEPH_OSD_BACKFILLFULL));
  EXPECT_EQ(st(0.96), unsigned(CEPH_OSD_FULL));
  EXPECT_EQ(st(0.99), unsigned(CEPH_OSD_FULL));  // failsafe: still full
}

TEST(FullState, RatiosOutOfOrderAreRaised) {
  // backfillfull below nearfull counts as nearfull; full below that as well.
  EXPECT_EQ(full_state(0.86, 0.85f, 0.50f, 0.60f, 0.97f), unsigned(CEPH_OSD_FULL));
  EXPECT_EQ(full_state(0.80, 0.85f, 0.50f, 0.60f, 0.97f), 0u);
}

TEST(FullState, UnsetRatiosUseFailsafe) {
  EXPECT_EQ(full_state(0.96, 0, 0, 0, 0.97f), 0u);
  EXPECT_EQ(full_state(0.98, 0, 0, 0, 0.97f), unsigned(CEPH_OSD_FULL));
  EXPECT_EQ(full_state(0.98, 0, 0, 0, 97.0f), unsigned(CEPH_OSD_FULL));  // percent
}

TEST(FullState, WritesPastTheFailsafeRatio) {
  using nvosd::FullAction;
  using nvosd::full_action;
  const unsigned w = CEPH_OSD_FLAG_WRITE, rw = CEPH_OSD_FLAG_RWORDERED, r = CEPH_OSD_FLAG_READ,
                 tr = CEPH_OSD_FLAG_FULL_TRY, force = CEPH_OSD_FLAG_FULL_FORCE;
  for (float conf : {0.97f, 97.0f}) {  // a percentage never triggered
    // Whether it writes does not go by the flags: the client may leave WRITE
    // out, or set it on a read.
    for (unsigned f : {0u, r, w, rw, w | tr, w | force, tr}) {
      EXPECT_EQ(full_action(0.96, conf, true, false, f), FullAction::kRun);
      EXPECT_EQ(full_action(0.98, conf, true, true, f), FullAction::kRun);  // a delete
      EXPECT_EQ(full_action(0.98, conf, false, false, f), FullAction::kRun);
    }
    // Dropped only if the client sends it again by itself.
    for (unsigned f : {w, rw, w | r, w | rw})
      EXPECT_EQ(full_action(0.98, conf, true, false, f), FullAction::kDrop) << f;
    for (unsigned f : {0u, r, w | tr, w | force, rw | tr, tr})
      EXPECT_EQ(full_action(0.98, conf, true, false, f), FullAction::kEnospc) << f;
  }
}

// A write next to a DELETE used to go through with it, and find no space.
TEST(FullState, OnlyDeletesFreeSpace) {
  using nvosd::only_deletes;
  struct Op {
    struct { int op; } op;
  };
  using Ops = std::vector<Op>;
  const Op del{{CEPH_OSD_OP_DELETE}};
  EXPECT_FALSE(only_deletes(Ops{}));
  EXPECT_TRUE(only_deletes(Ops{del}));
  EXPECT_TRUE(only_deletes(Ops{del, del}));
  EXPECT_TRUE(only_deletes(Ops{{{CEPH_OSD_OP_STAT}}, {{CEPH_OSD_OP_ASSERT_VER}}, del}));
  EXPECT_FALSE(only_deletes(Ops{{{CEPH_OSD_OP_STAT}}}));
  for (int w : {CEPH_OSD_OP_WRITE, CEPH_OSD_OP_WRITEFULL, CEPH_OSD_OP_WRITESAME, CEPH_OSD_OP_APPEND,
                CEPH_OSD_OP_ZERO, CEPH_OSD_OP_CREATE, CEPH_OSD_OP_SETXATTR, CEPH_OSD_OP_OMAPSETVALS,
                CEPH_OSD_OP_OMAPSETHEADER, CEPH_OSD_OP_ROLLBACK, CEPH_OSD_OP_CALL}) {
    EXPECT_FALSE(only_deletes(Ops{del, {{w}}})) << ceph_osd_op_name(w);
    EXPECT_FALSE(only_deletes(Ops{{{w}}, del})) << ceph_osd_op_name(w);
    EXPECT_FALSE(only_deletes(Ops{{{w}}})) << ceph_osd_op_name(w);
  }
}

TEST(FullState, MapBits) {
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_EXISTS), 0u);
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_NEARFULL));
  EXPECT_EQ(full_bits(CEPH_OSD_FULL | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_FULL));
}

// "Full" for a dropped write is said until the map has shown it.
TEST(FullReport, UntilTheMapHasShownIt) {
  using nvosd::FullReport;
  using namespace std::chrono_literals;
  constexpr unsigned F = CEPH_OSD_FULL, N = CEPH_OSD_NEARFULL;
  const FullReport::Time t{1h};
  using Send = std::optional<unsigned>;
  {
    FullReport r;
    EXPECT_EQ(r.next(0, true, 0, 10, t), Send());  // nothing to say
    r.must_show(0);
    EXPECT_EQ(r.next(0, true, 0, 10, t), Send());
    // Dropped at 80%. The message is lost, twice.
    r.must_show(10);
    EXPECT_EQ(r.next(0, true, 0, 10, t + 1s), Send(F));
    EXPECT_EQ(r.next(0, true, 0, 10, t + 2s), Send());
    EXPECT_EQ(r.next(0, true, 0, 10, t + 3s), Send(F));
    EXPECT_EQ(r.next(0, true, 0, 11, t + 5s), Send(F));  // (another map, not with it)
    EXPECT_EQ(r.sent(), F);
    // Shown: over at once, and the end of it is said again too if it is lost.
    EXPECT_EQ(r.next(0, true, F, 12, t + 6s), Send(0));
    EXPECT_EQ(r.next(0, true, F, 12, t + 7s), Send());
    EXPECT_EQ(r.next(0, true, F, 12, t + 8s), Send(0));
    EXPECT_EQ(r.next(0, true, 0, 13, t + 9s), Send());
    EXPECT_EQ(r.next(0, true, 0, 13, t + 99s), Send());
  }
  {
    // It passes nearfull meanwhile: that must not take its place.
    FullReport r;
    r.must_show(10);
    EXPECT_EQ(r.next(0, true, 0, 10, t), Send(F));
    for (int i = 1; i < 9; ++i) EXPECT_NE(r.next(N, true, i > 4 ? N : 0, 10, t + i * 1s), Send(N)) << i;
    EXPECT_EQ(r.next(N, true, F, 11, t + 10s), Send(N));
    EXPECT_EQ(r.next(N, true, N, 12, t + 11s), Send());
  }
  {
    // Dropped by a core whose map is newer than the reporter's: "full" in the
    // older one may be what its client saw before it sent the write.
    FullReport r;
    r.must_show(12);
    r.must_show(11);
    EXPECT_EQ(r.next(0, true, F, 11, t), Send());
    EXPECT_EQ(r.next(0, true, 0, 12, t + 1s), Send(F));
    EXPECT_EQ(r.next(0, true, F, 13, t + 2s), Send(0));
  }
  {
    // The store is full by its use as well: it stays.
    FullReport r;
    r.must_show(10);
    EXPECT_EQ(r.next(F, true, 0, 10, t), Send(F));
    EXPECT_EQ(r.next(F, true, F, 11, t + 1s), Send());
    EXPECT_EQ(r.next(F, true, F, 12, t + 9s), Send());
    EXPECT_EQ(r.next(0, true, F, 12, t + 10s), Send(0));
  }
}

// Monitors that do what they are told, a tick later; a client that sends its write
// whenever the flag is off, to a store that has no room for it. How many maps?
struct Flag {
  nvosd::FullReport r;
  unsigned have = 0, epoch = 10, maps = 0;
  nvosd::FullReport::Time now{std::chrono::hours(1)};
  void run(int seconds, unsigned by_use, bool room, bool client) {
    for (int i = 0; i < seconds; ++i, now += std::chrono::seconds(1)) {
      if (client && have != CEPH_OSD_FULL) r.must_show(epoch);
      if (auto s = r.next(by_use, room, have, epoch, now)) {
        have = *s;
        ++epoch;
        ++maps;
      }
    }
  }
};
TEST(FullReport, StaysAsLongAsThereIsNoRoom) {
  for (const unsigned by_use : {0u, unsigned(CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_BACKFILLFULL)})
    for (const bool client : {false, true}) {
      Flag f;
      f.run(3600, by_use, false, client);
      EXPECT_EQ(f.have, unsigned(CEPH_OSD_FULL));  // also with no write to say so
      EXPECT_EQ(f.maps, 1u);
      f.run(10, by_use, true, false);  // room again: it goes, once
      EXPECT_EQ(f.have, by_use);
      EXPECT_EQ(f.maps, 2u);
      f.run(3600, by_use, true, false);
      EXPECT_EQ(f.maps, 2u);
    }
}
// Room that comes and goes with each checkpoint.
TEST(FullReport, NotWithEveryCheckpoint) {
  Flag f;
  for (int i = 0; i < 100; ++i) {
    f.run(2, 0, false, true);
    f.run(3, 0, true, true);
  }
  EXPECT_EQ(f.maps, 1u);
}
// A write that comes back and back, though there is room for the usual ones.
TEST(FullReport, LongerEachTime) {
  Flag f;
  f.run(120, 0, true, true);
  EXPECT_LE(f.maps, 20u);
  EXPECT_GE(f.maps, 4u);  // (it does go, for the write to come back)
  f.maps = 0;
  f.run(3600, 0, true, true);
  EXPECT_LE(f.maps, 3600u / 15);
  // Long after, a drop is the first one again: over at once.
  f.run(200, 0, true, false);
  f.maps = 0;
  f.run(1, 0, true, true);
  f.run(3, 0, true, false);
  EXPECT_EQ(f.have, 0u);
  EXPECT_EQ(f.maps, 2u);
}

}  // namespace

// The OSD's log says that commits waited for the store: when it is worth a line,
// and not over and over (#116).
TEST(StoreWaits, SaysWhatCommitsWaitedFor) {
  using namespace std::chrono_literals;
  nvosd::StoreWaits w;
  nvosd::store::StoreStats s;
  auto t = std::chrono::steady_clock::now();
  EXPECT_EQ(w.report(s, t), "");  // nothing yet
  s.room_waits = 3;
  s.room_wait_us = 99999;
  EXPECT_EQ(w.report(s, t), "");  // just below
  s.room_wait_us = 100000;
  s.fullness = 0.74;
  s.last_ckpt_us = 1941000;
  EXPECT_EQ(w.report(s, t),
            "commits waited for the store: 3 for free space, 100 ms; 0 for the log or the memory of the index, 0 ms "
            "(74% full, last checkpoint 1941 ms)");
  EXPECT_EQ(w.report(s, t + 1h), "");  // idle since
  // Within a minute: kept for the next line, which counts only what is new.
  s.room_waits += 1;
  s.room_wait_us += 853000;
  s.log_waits += 2;
  s.memory_waits += 5;
  s.log_wait_us += 60000;
  EXPECT_EQ(w.report(s, t + 59s), "");
  const std::string line = w.report(s, t + 60s);
  EXPECT_NE(line.find(" 1 for free space, 853 ms; 7 for the log or the memory of the index, 60 ms"), std::string::npos)
      << line;
  // The two count together.
  s.room_wait_us += 50000;
  s.log_wait_us += 50000;
  EXPECT_NE(w.report(s, t + 2min), "");
}

TEST(StoreWaits, LargestCountsFit) {
  nvosd::StoreWaits w;
  nvosd::store::StoreStats s;
  s.room_waits = s.log_waits = s.room_wait_us = s.last_ckpt_us = UINT64_MAX / 2;
  const std::string line = w.report(s, {});
  EXPECT_EQ(line.back(), ')') << line;
}
