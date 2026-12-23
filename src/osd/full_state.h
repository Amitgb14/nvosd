// How full an OSD tells the monitors it is (MOSDFull), as ceph-osd works it
// out (OSDService::recalc_full_state, OSD::send_full_update). The monitors
// keep it in the OSD map: from it come the OSD_NEARFULL / OSD_BACKFILLFULL /
// OSD_FULL health warnings and the pools' full flags, which make clients
// stop writing with an answer instead of waiting.
#pragma once

#include <algorithm>

#include "include/rados.h"

namespace nvosd {

// osd_failsafe_full_ratio as a fraction: it is also accepted as a percentage.
inline float failsafe_ratio(float conf) { return conf > 1.0f ? conf / 100.0f : conf; }

// What to do with a client's write when the store is `used` (0..1) full.
enum class FullAction { kRun, kDrop, kEnospc };
// Past the failsafe ratio a commit could find no space, which stops the OSD.
// So the write is dropped, and the client resends it when the map changes; one
// with FULL_TRY asked for an answer instead of a wait and gets -ENOSPC.
// (ceph-osd lets FULL_TRY through here.) Deletes run: they free space.
// writes, deletes: what the ops do, whatever op_flags say.
inline FullAction full_action(double used, float failsafe_conf, bool writes, bool deletes,
                              unsigned op_flags) {
  if (!writes || deletes || used < failsafe_ratio(failsafe_conf))
    return FullAction::kRun;
  return op_flags & CEPH_OSD_FLAG_FULL_TRY ? FullAction::kEnospc : FullAction::kDrop;
}

// The OSD map state bit for a used fraction `ratio` (0..1), given the map's
// nearfull, backfillfull and full ratios and osd_failsafe_full_ratio: one of
// CEPH_OSD_FULL, CEPH_OSD_BACKFILLFULL, CEPH_OSD_NEARFULL, or 0. As in
// ceph-osd, each ratio is at least the one below it, and ratios not set
// (<= 0) all become the failsafe ratio.
inline unsigned full_state(double ratio, float nearfull, float backfillfull, float full,
                           float failsafe) {
  failsafe = failsafe_ratio(failsafe);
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
