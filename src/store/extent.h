// The per-block csums of an extent (Extent::csums) that are worth keeping.
#pragma once

#include <map>
#include <memory>
#include <vector>

#include "store/store.h"

namespace nvosd::store {

// The csums that check a piece's blocks: its blocks' own, and the one before
// them (the seed of the first). Storing only these keeps the index small
// when small overwrites split a large write in many pieces.
struct CsumRange {
  uint32_t first = 0, n = 0;
};
inline CsumRange csum_range(const Extent& e) {
  if (!e.csums || e.len == 0) return {};
  uint32_t b0 = e.skip / 4096, b1 = (uint64_t(e.skip) + e.len - 1) / 4096;
  uint32_t first = b0 ? b0 - 1 : 0;
  return {first, b1 - first + 1};
}

// The csums read so far, by allocation: the pieces of one share them again,
// as they did before they were written. For one object.
using CsumShare = std::map<uint64_t, std::shared_ptr<std::vector<uint32_t>>>;
// Room for the csums of e's allocation (alloc_blocks is set), its own if
// `share` is null. Blocks no piece here covers stay 0 (nothing reads them),
// but the last is the whole allocation's crc.
inline std::shared_ptr<std::vector<uint32_t>> csum_room(const Extent& e, CsumShare* share) {
  std::shared_ptr<std::vector<uint32_t>> v;
  if (share) {
    auto& kept = (*share)[e.alloc];
    if (!kept || kept->size() != e.alloc_blocks) kept = std::make_shared<std::vector<uint32_t>>(e.alloc_blocks);
    v = kept;
  } else {
    v = std::make_shared<std::vector<uint32_t>>(e.alloc_blocks);
  }
  v->back() = e.crc;
  return v;
}

}  // namespace nvosd::store
