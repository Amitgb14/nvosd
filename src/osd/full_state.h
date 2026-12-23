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
// So the write is dropped, if the client sends it again when the full flags
// change: Objecter does for ops it takes for writes (Op::respects_full). The
// others get -ENOSPC, or they would wait for ever: FULL_TRY and FULL_FORCE,
// and class methods that write but are sent as reads (librados' exec()).
// (ceph-osd lets FULL_TRY through here, and drops the rest.) Deletes run: they
// free space (see only_deletes()).
// writes, deletes: what the ops do, whatever op_flags say.
inline FullAction full_action(double used, float failsafe_conf, bool writes, bool deletes,
                              unsigned op_flags) {
  if (!writes || deletes || used < failsafe_ratio(failsafe_conf))
    return FullAction::kRun;
  const bool resent = (op_flags & (CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_RWORDERED)) &&
                      !(op_flags & (CEPH_OSD_FLAG_FULL_TRY | CEPH_OSD_FLAG_FULL_FORCE));
  return resent ? FullAction::kDrop : FullAction::kEnospc;
}

// Whether a message's ops free space and write nothing: `deletes` above. One
// that writes next to its DELETE could find no space. A class method may write.
template <typename Ops>
bool only_deletes(const Ops& ops) {
  bool deletes = false;
  for (auto& o : ops) {
    if (o.op.op == CEPH_OSD_OP_DELETE) deletes = true;
    else if ((o.op.op & CEPH_OSD_OP_MODE_WR) || o.op.op == CEPH_OSD_OP_CALL) return false;
  }
  return deletes;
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
