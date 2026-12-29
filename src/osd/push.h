// Objects as pushes, for recovery, backfill and repair (recovery.cc,
// scrub.cc), apart from the PG so that it can be tested by itself.
#pragma once

#include <algorithm>
#include <functional>
#include <optional>
#include <vector>

#include "osd/peer_room.h"
#include "osd/room_line.h"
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
// serial: another one for each try.
hobject_t recovery_temp(const hobject_t& oid, uint64_t serial);

// The changes that put the pushed objects in place of ours, all at once: into
// *t. If that is more than `piece` bytes of log (store::fits_in_record), then
// *before has transactions of up to `piece` each, to commit first and in
// order (store_pieces), which make them under names of their own, *temps, and
// *t only gives them the right ones. `max` is what the store takes: a single attr or
// omap value of more than `piece` gets a transaction for itself. False, and
// nothing in *before or *t, if one is over `max`: it cannot be stored here.
// (From an OSD with a larger log, and written before there were limits.)
bool place_pushes(const std::vector<const PushOp*>& pushes, const coll_t& c, shard_id_t shard,
                  uint64_t piece, uint64_t max, std::vector<ceph::os::Transaction>* before,
                  std::vector<hobject_t>* temps, ceph::os::Transaction* t);

// Room for t, which puts pushed objects in place, in the part of the store that
// clients' writes may fill: what is past it is for deletes and for writes that the
// PG log has. Waits as a client's write does (own_room()), or clients that keep the
// store busy would have it refused again and again. live() is asked at each try. 0:
// queue t at once. -ENOSPC; -ERESTART (not live); or an error of the store. leave:
// the bytes that stay free beside it, for the writes of the PGs' primaries
// (Osd::leave_free()). line: where it waits, with all others of the store.
using Leave = std::function<uint64_t()>;
bool room_now(const store::Store& store, ceph::os::Transaction& t, uint64_t leave, const RoomLine* line = nullptr);  // with no wait: false if in doubt
rt::Task<int> room_for_push(store::Store& store, ceph::os::Transaction& t, Leave leave, std::function<bool()> live,
                            std::chrono::milliseconds wait = kPromised, RoomLine* line = nullptr, bool front = false);

// The bytes the pushes add to what the store has of these objects.
int64_t bytes_added(const store::Store& store, const std::vector<PushOp>& pushes);

// Commits `before`, one after another, each once there is room as above. They change only `temps`, so when one
// finds no space nothing is lost: these are removed again. live() is asked after
// each; false: the same. 0; -ENOSPC or -ERESTART (not live), with no temp left;
// -ESHUTDOWN: the store closes, the next start removes them; or another error
// of the store. One caller at a time for a store, or many large objects that
// would fit one by one leave each other no space.
rt::Task<int> store_pieces(store::Store& store, std::vector<ceph::os::Transaction> before,
                           std::vector<hobject_t> temps, Leave leave, std::function<bool()> live,
                           std::chrono::milliseconds wait = kPromised, RoomLine* line = nullptr);

// That turn. For those that wait behind one that was refused for want of room its wait
// counts as theirs: they are refused with it, not one by one.
struct PiecesTurn {
  rt::Mutex mutex;
  bool refused = false;  // the last one
  void unlock(bool no_room) {
    refused = no_room;
    mutex.unlock();
  }
};
// Locks it. How long to wait for room then, of `wait`.
rt::Task<std::chrono::milliseconds> wait_for_turn(PiecesTurn& turn, std::chrono::milliseconds wait = kPromised);

// Removes them again, when the transaction that was to put them in place (*t of
// place_pushes) was refused.
rt::Task<int> remove_pieces(store::Store& store, std::vector<hobject_t> temps);

// What the store has of the pushed objects: the version of each, none if it is not
// there. If this changes while the pieces are committed, the pushes are too old.
std::vector<std::optional<uint64_t>> stored_versions(
    const store::Store& store, const std::vector<const PushOp*>& pushes);

// Removes what a crash left between *before and *t: at the start, when no
// recovery runs. How many, or -errno.
rt::Task<int> remove_recovery_temps(store::Store& store);

}  // namespace nvosd::osd
