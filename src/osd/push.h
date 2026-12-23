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

// Where a pushed object is put together that does not fit in one record of the
// store's log (its omap can be of any size: clients write it bit by bit). The
// name is short, and as long for every object: it counts in what a value takes.
hobject_t recovery_temp(const hobject_t& oid);

// The changes that put the pushed objects in place of ours, all at once: into
// *t. If that is more than `piece` bytes of log (store::fits_in_record), then
// *before has transactions of up to `piece` each, to commit first and in
// order, which make them under names of their own (recovery_temp), and *t only
// gives them the right ones. `max` is what the store takes: a single attr or
// omap value of more than `piece` gets a transaction for itself. False, and
// nothing in *before or *t, if one is over `max`: it cannot be stored here.
// (From an OSD with a larger log, and written before there were limits.)
bool place_pushes(const std::vector<const PushOp*>& pushes, const coll_t& c, shard_id_t shard,
                  uint64_t piece, uint64_t max, std::vector<ceph::os::Transaction>* before,
                  ceph::os::Transaction* t);

// Whether the store has room for the objects beside what it has: they need it
// when *before is not empty, until *t removes the old ones. (A commit without
// room stops the OSD.)
bool room_beside(store::Store& store, const std::vector<const PushOp*>& pushes);

// Removes what a crash left between *before and *t: at the start, when no
// recovery runs. How many, or -errno.
rt::Task<int> remove_recovery_temps(store::Store& store);

}  // namespace nvosd::osd
