// A client that sends an op with an older map than ours gets the maps it lacks, as from
// ceph-osd (OSDService::maybe_share_map()). Without that it learns of a change only when a
// request of its is late, or not at all: as long as the primary stays, all its writes are
// answered. And until it has the map it does not send again what an interval change asks for
// (resent.h).
#pragma once

#include <algorithm>
#include <atomic>
#include <optional>

#include "include/types.h"

namespace nvosd::osd {

// The client of a connection sent an op with its map of epoch `sent`; ours is `ours`. knows:
// up to where it was sent maps over this connection. Returns after which epoch it needs
// them, for one op of these that come at the same time (on any core), and not again.
inline std::optional<epoch_t> maps_to_share(std::atomic<epoch_t>& knows, epoch_t sent, epoch_t ours) {
  if (sent >= ours) return {};
  epoch_t was = knows.load(std::memory_order_relaxed);
  do {
    if (was >= ours) return {};
  } while (!knows.compare_exchange_weak(was, ours, std::memory_order_relaxed));
  return std::max(was, sent);
}

}  // namespace nvosd::osd
