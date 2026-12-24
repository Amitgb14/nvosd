// How full an OSD tells the monitors it is (MOSDFull), as ceph-osd works it
// out (OSDService::recalc_full_state, OSD::send_full_update). The monitors
// keep it in the OSD map: from it come the OSD_NEARFULL / OSD_BACKFILLFULL /
// OSD_FULL health warnings and the pools' full flags, which make clients
// stop writing with an answer instead of waiting.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>

#include "include/rados.h"

namespace nvosd {

// osd_failsafe_full_ratio as a fraction: it is also accepted as a percentage.
inline float failsafe_ratio(float conf) { return conf > 1.0f ? conf / 100.0f : conf; }

// Does the client send the op again when the full flags change? Objecter does for
// ops it takes for writes (Op::respects_full).
inline bool sent_again(unsigned op_flags) {
  return (op_flags & (CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_RWORDERED)) &&
         !(op_flags & (CEPH_OSD_FLAG_FULL_TRY | CEPH_OSD_FLAG_FULL_FORCE));
}

// What to do with a client's write when the store is `used` (0..1) full.
enum class FullAction { kRun, kDrop, kEnospc };
// Past the failsafe ratio a commit could find no space, which stops the OSD.
// So the write is dropped, if the client sends it again. The
// others get -ENOSPC, or they would wait for ever: FULL_TRY and FULL_FORCE,
// and class methods that write but are sent as reads (librados' exec()).
// (ceph-osd lets FULL_TRY through here, and drops the rest.) Deletes run: they
// free space (see only_deletes()).
// writes, deletes: what the ops do, whatever op_flags say.
inline FullAction full_action(double used, float failsafe_conf, bool writes, bool deletes,
                              unsigned op_flags) {
  if (!writes || deletes || used < failsafe_ratio(failsafe_conf))
    return FullAction::kRun;
  return sent_again(op_flags) ? FullAction::kDrop : FullAction::kEnospc;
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

// What to tell the monitors, and when. A dropped write waits for the map to say
// that this OSD is full, and no longer: so "full" is said until the map has
// shown it, whatever the store has room for by then, and if messages are lost.
class FullReport {
 public:
  using Time = std::chrono::steady_clock::time_point;
  static constexpr auto kAgain = std::chrono::seconds(2);

  // A write was dropped with the map at `epoch`. (0: nothing.)
  void must_show(uint32_t epoch) { show_from_ = std::max(show_from_, epoch); }

  // Now and then. by_use: the state the store's use gives. have: the map's, in
  // `epoch`. The state to send, if any.
  std::optional<unsigned> next(unsigned by_use, unsigned have, uint32_t epoch, Time now) {
    if (show_from_ && have == CEPH_OSD_FULL && epoch >= show_from_) show_from_ = 0;
    const unsigned want = show_from_ ? CEPH_OSD_FULL : by_use;
    if (want == have) {
      sent_ = want;
      return std::nullopt;
    }
    if (want == sent_ && now - at_ < kAgain) return std::nullopt;
    sent_ = want;
    at_ = now;
    return want;
  }
  unsigned sent() const { return sent_; }  // last

 private:
  uint32_t show_from_ = 0;  // the map has yet to show "full", in this epoch or later
  unsigned sent_ = 0;
  Time at_{};
};

}  // namespace nvosd
