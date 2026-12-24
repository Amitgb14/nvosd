// How large the reply to an op may get, as far as the op says it: that counts
// for what the client may use as soon as the op is here (net::charge_more).
#pragma once

#include <algorithm>
#include <cstdint>
#include <vector>

#include "osd/osd_types.h"

namespace nvosd::osd {

inline uint64_t expected_reply(const std::vector<OSDOp>& ops) {
  // No object is larger (the default of osd_max_object_size). A read of
  // "everything" does not say how much: as much as an object usually has.
  constexpr uint64_t kObject = 128 << 20, kAll = 4 << 20, kMost = 1 << 30;
  uint64_t n = 0;
  for (auto& o : ops)
    switch (o.op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SYNC_READ:
      case CEPH_OSD_OP_SPARSE_READ:
        n += o.op.extent.length ? std::min<uint64_t>(o.op.extent.length, kObject) : kAll;
        break;
      default:
        break;
    }
  return std::min(n, kMost);
}

}  // namespace nvosd::osd
