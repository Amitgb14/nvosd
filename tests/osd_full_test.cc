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
  const unsigned tr = CEPH_OSD_FLAG_FULL_TRY;
  for (float conf : {0.97f, 97.0f})  // a percentage never triggered
    for (unsigned f : {0u, unsigned(CEPH_OSD_FLAG_READ), unsigned(CEPH_OSD_FLAG_WRITE)}) {
      // The client may leave the WRITE flag out, or set it on a read.
      EXPECT_EQ(full_action(0.96, conf, true, false, f), FullAction::kRun);
      EXPECT_EQ(full_action(0.98, conf, true, false, f), FullAction::kDrop);
      EXPECT_EQ(full_action(0.98, conf, true, false, f | tr), FullAction::kEnospc);  // was dropped, with no answer
      EXPECT_EQ(full_action(0.96, conf, true, false, f | tr), FullAction::kRun);
      EXPECT_EQ(full_action(0.98, conf, true, true, f), FullAction::kRun);  // a delete
      EXPECT_EQ(full_action(0.98, conf, false, false, f), FullAction::kRun);
      EXPECT_EQ(full_action(0.98, conf, false, false, f | tr), FullAction::kRun);
    }
}

TEST(FullState, MapBits) {
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_EXISTS), 0u);
  EXPECT_EQ(full_bits(CEPH_OSD_UP | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_NEARFULL));
  EXPECT_EQ(full_bits(CEPH_OSD_FULL | CEPH_OSD_NEARFULL), unsigned(CEPH_OSD_FULL));
}

}  // namespace
