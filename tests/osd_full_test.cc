// The full state an OSD reports to the monitors: as ceph-osd works it out.
#include <gtest/gtest.h>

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

TEST(FullState, MapBits) {
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_EXISTS), 0u);
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_NEARFULL));
  EXPECT_EQ(full_bits(CEPH_OSD_FULL | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_FULL));
}

}  // namespace
