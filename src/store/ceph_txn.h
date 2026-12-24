// Translate Ceph's ObjectStore::Transaction (what PeeringState, PGLog and
// MOSDRepOp carry) into our store's Txn.
//
// Objects keep their full ghobject_t names (shard id, generation).
// Collection ops (create, remove, split bits, split, merge), clones, clone
// ranges and renames translate; hints are dropped. Ops Ceph no longer sends
// (collection add, remove and move, collection attrs and renames, the first
// split and clone range) return -EOPNOTSUPP.
//
// nvosd convention: an attr named kVersionAttr (an encoded u64) sets the
// object's version in the store rather than an attr, so the primary and its
// replicas keep the same user version.
#pragma once

#include <string>

#include "os/Transaction.h"
#include "store/store.h"

namespace nvosd::store {

inline constexpr const char* kVersionAttr = "@version";

// Returns 0, or -EOPNOTSUPP (*err names the op) when the transaction uses
// something we do not implement; out is then incomplete.
int from_ceph(ceph::os::Transaction& t, Txn* out, std::string* err);
// What a transaction needs at most, by a look at its ops and sizes alone: more
// than any store has if that does not say it (it clones). See Store::need().
Need need_at_most(ceph::os::Transaction& t);

// Whether t, translated, takes at most `max` bytes of a store's log
// (Txn::record_bound()). Cheap for the usual small one.
bool fits_in_record(ceph::os::Transaction& t, uint64_t max);

}  // namespace nvosd::store
