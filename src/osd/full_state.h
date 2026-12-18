// How full an OSD tells the monitors it is (MOSDFull), as ceph-osd works it
// out (OSDService::recalc_full_state, OSD::send_full_update). The monitors
// keep it in the OSD map: from it come the OSD_NEARFULL / OSD_BACKFILLFULL /
// OSD_FULL health warnings and the pools' full flags, which make clients
// stop writing with an answer instead of waiting.
#pragma once

#include <algorithm>

#include "include/rados.h"

namespace nvosd {

// The OSD map state bit for a used fraction `ratio` (0..1), given the map's
// nearfull, backfillfull and full ratios and osd_failsafe_full_ratio: one of
// CEPH_OSD_FULL, CEPH_OSD_BACKFILLFULL, CEPH_OSD_NEARFULL, or 0. As in
// ceph-osd, each ratio is at least the one below it, and ratios not set
// (<= 0) all become the failsafe ratio.
inline unsigned full_state(double ratio, float nearfull, float backfillfull, float full,
                           float failsafe) {
  if (failsafe > 1.0f) failsafe /= 100.0f;  // also accepted as a percentage
  backfillfull = std::max(backfillfull, nearfull);
  full = std::max(full, backfillfull);
  failsafe = std::max(failsafe, full);
  if (full <= 0 || backfillfull <= 0 || nearfull <= 0) full = backfillfull = nearfull = failsafe;
  if (ratio > full) return CEPH_OSD_FULL;  // failsafe included
  if (ratio > backfillfull) return CEPH_OSD_BACKFILLFULL;
  if (ratio > nearfull) return CEPH_OSD_NEARFULL;
  return 0;
}

// The full bits of an OSD map state, as full_state() gives them.
inline unsigned full_bits(unsigned osd_state) {
  if (osd_state & CEPH_OSD_FULL) return CEPH_OSD_FULL;
  if (osd_state & CEPH_OSD_BACKFILLFULL) return CEPH_OSD_BACKFILLFULL;
  if (osd_state & CEPH_OSD_NEARFULL) return CEPH_OSD_NEARFULL;
  return 0;
}

}  // namespace nvosd
