// Objects as pushes, for recovery, backfill and repair (recovery.cc,
// scrub.cc), apart from the PG so that it can be tested by itself.
#pragma once

#include <algorithm>
#include <vector>

#include "os/Transaction.h"
#include "osd/osd_types.h"
#include "rt/task.h"
#include "store/store.h"

namespace nvosd::osd {

// Set on a push when the source does not have the object.
inline constexpr const char* kAbsentAttr = "@absent";
// Set too when the source has the object but could not read it. Such a push
// says nothing about the object: never remove another copy because of it.
// (With kAbsentAttr, so that an OSD that does not know this one does not
// take the push for an empty object.)
inline constexpr const char* kReadErrorAttr = "@read_error";

inline bool is_absent(const PushOp& p) { return p.attrset.count(kAbsentAttr) > 0; }
inline bool is_unreadable(const PushOp& p) { return p.attrset.count(kReadErrorAttr) > 0; }

// Some object of pushes could not be read.
inline bool unreadable(const std::vector<PushOp>& pushes) {
  return std::any_of(pushes.begin(), pushes.end(), is_unreadable);
}
// Whether pushes (an object's clones, then itself) bring the object: only
// then may anyone count it as recovered.
inline bool carries_object(const std::vector<PushOp>& pushes) {
  return !pushes.empty() && !is_absent(pushes.back()) && !unreadable(pushes);
}

// Whether the object pushed is at this (user) version, as the store keeps it.
bool is_at_version(const PushOp& p, uint64_t version);

// Into t: the object's data as in p, which is at the same version as ours. The
// rest of ours is good, and stays: its omap may be larger than what one
// transaction can hold.
void replace_data(const PushOp& p, const coll_t& c, const ghobject_t& o, ceph::os::Transaction& t);

// oid as a push at version v. Its data comes from the disk and is checked
// against its stored checksums: the receiver stores what it gets with new
// ones, so damage sent on would look like good data there. *err: why the
// object could not be read, else 0.
rt::Task<PushOp> read_push(store::Store& store, hobject_t oid, eversion_t v, int* err);

}  // namespace nvosd::osd
