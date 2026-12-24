// The full state an OSD reports to the monitors: as ceph-osd works it out.
#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <vector>

#include "osd/full_state.h"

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
    EXPECT_EQ(r.next(0, 0, 10, t), Send());  // nothing to say
    r.must_show(0);
    EXPECT_EQ(r.next(0, 0, 10, t), Send());
    // Dropped at 80%. The message is lost, twice.
    r.must_show(10);
    EXPECT_EQ(r.next(0, 0, 10, t + 1s), Send(F));
    EXPECT_EQ(r.next(0, 0, 10, t + 2s), Send());
    EXPECT_EQ(r.next(0, 0, 10, t + 3s), Send(F));
    EXPECT_EQ(r.next(0, 0, 11, t + 5s), Send(F));  // (another map, not with it)
    EXPECT_EQ(r.sent(), F);
    // Shown: over at once, and the end of it is said again too if it is lost.
    EXPECT_EQ(r.next(0, F, 12, t + 6s), Send(0));
    EXPECT_EQ(r.next(0, F, 12, t + 7s), Send());
    EXPECT_EQ(r.next(0, F, 12, t + 8s), Send(0));
    EXPECT_EQ(r.next(0, 0, 13, t + 9s), Send());
    EXPECT_EQ(r.next(0, 0, 13, t + 99s), Send());
  }
  {
    // It passes nearfull meanwhile: that must not take its place.
    FullReport r;
    r.must_show(10);
    EXPECT_EQ(r.next(0, 0, 10, t), Send(F));
    for (int i = 1; i < 9; ++i) EXPECT_NE(r.next(N, i > 4 ? N : 0, 10, t + i * 1s), Send(N)) << i;
    EXPECT_EQ(r.next(N, F, 11, t + 10s), Send(N));
    EXPECT_EQ(r.next(N, N, 12, t + 11s), Send());
  }
  {
    // Dropped by a core whose map is newer than the reporter's: "full" in the
    // older one may be what its client saw before it sent the write.
    FullReport r;
    r.must_show(12);
    r.must_show(11);
    EXPECT_EQ(r.next(0, F, 11, t), Send());
    EXPECT_EQ(r.next(0, 0, 12, t + 1s), Send(F));
    EXPECT_EQ(r.next(0, F, 13, t + 2s), Send(0));
  }
  {
    // The store is full by its use as well: it stays.
    FullReport r;
    r.must_show(10);
    EXPECT_EQ(r.next(F, 0, 10, t), Send(F));
    EXPECT_EQ(r.next(F, F, 11, t + 1s), Send());
    EXPECT_EQ(r.next(F, F, 12, t + 9s), Send());
    EXPECT_EQ(r.next(0, F, 12, t + 10s), Send(0));
  }
}

}  // namespace
