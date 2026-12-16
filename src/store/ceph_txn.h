// Translate Ceph's ObjectStore::Transaction (what PeeringState, PGLog and
// MOSDRepOp carry) into our store's Txn.
//
// Collections are not stored: objects are keyed by hobject_t alone, and
// collection ops (create, remove, hints, split bits) are ignored. Clones,
// renames, collection moves, splits and merges are not supported yet.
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

}  // namespace nvosd::store
