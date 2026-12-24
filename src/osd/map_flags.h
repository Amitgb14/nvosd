// The flags with which an operator keeps the OSDs quiet: norecover, nobackfill,
// norebalance, noscrub, nodeep-scrub and nosnaptrim. What each allows, as in ceph-osd,
// where PeeringState does nothing of it. Asked by the primary before each next piece of work;
// what is on its way ends.
//
// Not asked: recovery of an object that a client's op waits for (recover_object()), scrubs
// that somebody asked for, repairs, and peering.
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "include/ceph_features.h"
#include "include/rados.h"
#include "osd/osd_types.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::osd {

// map: OSDMap::get_flags(). pool: pg_pool_t::get_flags().
inline bool may_recover(uint32_t map) { return !(map & CEPH_OSDMAP_NORECOVER); }
// degraded: the PG has fewer good copies than it should, not only some in the wrong place.
// norecover stops backfill, too: ceph-osd has one queue for both.
inline bool may_backfill(uint32_t map, bool degraded) {
  return may_recover(map) && !(map & CEPH_OSDMAP_NOBACKFILL) && (degraded || !(map & CEPH_OSDMAP_NOREBALANCE));
}
// A periodic scrub. (noscrub does not stop the deep ones.)
inline bool may_scrub(uint32_t map, uint64_t pool, bool deep) {
  return deep ? !(map & CEPH_OSDMAP_NODEEP_SCRUB) && !(pool & pg_pool_t::FLAG_NODEEP_SCRUB)
              : !(map & CEPH_OSDMAP_NOSCRUB) && !(pool & pg_pool_t::FLAG_NOSCRUB);
}
inline bool may_trim(uint32_t map) { return !(map & CEPH_OSDMAP_NOSNAPTRIM); }

// Which periodic scrub to start: a deep one (true), a shallow one, or none.
inline std::optional<bool> scrub_to_start(uint32_t map, uint64_t pool, bool deep_due, bool shallow_due) {
  if (deep_due && may_scrub(map, pool, true)) return true;
  if (shallow_due && may_scrub(map, pool, false)) return false;
  return std::nullopt;
}

// Those of them that are set in the map.
inline constexpr uint32_t kQuietFlags = CEPH_OSDMAP_NORECOVER | CEPH_OSDMAP_NOBACKFILL |
                                        CEPH_OSDMAP_NOREBALANCE | CEPH_OSDMAP_NOSCRUB |
                                        CEPH_OSDMAP_NODEEP_SCRUB | CEPH_OSDMAP_NOSNAPTRIM;

// Where a PG's work waits until it may go on. It looks again when it is told to.
class Gate {
 public:
  // With each map; when the PG becomes degraded, or no more; and when it changes, stops or goes.
  void look_again() {
    if (auto e = std::exchange(changed_, nullptr)) e->set_if_on_reactor();
  }
  bool waited_at() const { return changed_ != nullptr; }
  // True once may(). False if the PG changed (live() is false): touch nothing.
  template <typename May, typename Live>
  rt::Task<bool> pass(May may, Live live) {
    for (;;) {
      if (!live()) co_return false;  // (then this may be gone, too)
      if (may()) co_return true;
      if (!changed_) changed_ = std::make_shared<rt::Event>();
      auto e = changed_;
      co_await e->wait();
    }
  }

 private:
  std::shared_ptr<rt::Event> changed_;
};

}  // namespace nvosd::osd
