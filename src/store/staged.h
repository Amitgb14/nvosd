// A transaction too large for one record of the log, whose bulk is one
// object's omap: a PG's log, missing set and info, when peering rewrites them.
//
// The object is not changed bit by bit: a crash in between would leave half of
// the old omap and half of the new. The new one is made under another name, by
// as many transactions as it takes. Then one small transaction removes the old
// object, renames the new one, and has everything else that belongs to it. A
// crash leaves the old object or the new one, and at worst an unfinished one
// under the other name, which the next start removes.
//
// Removals of other objects (divergent ones) can be too many for that last
// transaction. Then a list of them is made in the same way, takes effect with
// the switch, and is worked off after it, also after a crash. Until that is
// done the object lacks the key `guard`, without which nobody takes it for
// complete: not an older build either, which does not know the list.
#pragma once

#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "rt/task.h"
#include "store/store.h"

namespace nvosd::store {

// What the new omap of an object takes, in bytes of it: pages half full, and those that the
// checkpoints meanwhile write anew.
inline constexpr uint64_t kOmapTakes = 3;
// What of that stays, once the checkpoints are through.
inline constexpr uint64_t kOmapKeeps = 2;
// So many bytes of log at most for one of its transactions, unless a single value needs more:
// others' commits go in between.
inline constexpr uint64_t kStagedStep = 2 << 20;

// The omap of an object as it is, in bytes: all, and what of it a transaction leaves as it is.
// That goes into the second copy, too.
struct OldKeys {
  uint64_t all = 0, stay = 0;
};

struct Staged {
  ghobject_t meta;    // the object with the large omap (no data)
  std::string guard;  // a key of its omap
  // For tests: after each transaction; false: stop there, as a crash would.
  std::function<bool()> after_commit = {};
  // Called when the store has refused it in one: it goes in several.
  std::function<void()> begins = {};
  // Called before that, when it begins to count in Store::staged_left(): before the first try.
  std::function<void()> counts = {};
  // If set: here goes what meta has, once that is read. Known from a try before: it counts at once.
  std::optional<OldKeys>* old_keys = nullptr;
  // For tests: false: in several, also when one would do.
  bool try_whole = true;
  // The switch is done, and there is no space to remove a single object more: true
  // once that is to be tried again. (Not set, or false: -ENOSPC. All is not as before
  // then: the next start goes on with the removals.) It keeps its turn meanwhile.
  std::function<rt::Task<bool>()> again = {};
  // If set: leaves free what the store keeps for commits that nobody can refuse any more
  // (Store::slack()), and so many bytes besides, asked at each step; in one or in several.
  // -ENOSPC before it takes that. For a PG log, which can wait. (The switch and the removals
  // may take it.)
  std::function<uint64_t()> leave = {};
  // With `leave`: so many bytes of the slack it may take all the same.
  std::function<uint64_t()> into_slack = {};
  // No space for it in one: do not try it in several, which takes more.
  bool small = false;
  // For tests: true: the store has no space for the next step of the removals.
  std::function<bool()> refuse_removal = {};
};

// Whether txn may be too large for one record, and has to go through
// commit_staged(). By a bound: a large write mostly takes far less.
bool too_large(const Store& s, const Txn& txn);

// Like Store::commit(), all or nothing. Nobody else may change txn's objects
// until it returns (commits called before may still run: it lets them finish).
// First it is tried in one, as Store::commit() does: what that takes is never
// refused here (but see Staged::leave). Else, with nothing changed: -E2BIG, if what is left of txn
// without changes to meta's omap and removals is too large still, or a single
// value is; or -ENOSPC.
// Those that go in several take turns, one at a time in a store: the space for
// the second copy, and for the removals, is needed once.
// Txn::track is one record for all of it: with the times of the last commit, the one that calls on_applied, and
// with every wait, also for the turn, in admit() and in Staged::again, and for the index pages it reads itself.
rt::Task<int> commit_staged(Store& s, Txn txn, Staged how);

// At the start, before anyone reads the objects: finishes, or removes, what a
// crash left. How many there were, or -errno. A list of removals counts only as
// long as its meta is there without the guard: an older build may have made
// the PG again, or removed it, since. Then the list goes, and nothing else.
rt::Task<int> recover_staged(Store& s);

// Several transactions as one, in their order, less all that they do to meta's omap
// keys in `ranges` ([first, last)): these are removed. edit: called for each other
// pair they set there, and may change it. Those with a record (Txn::track): the first has all that the whole then
// waits for, the others get its times (Txn::joined).
Txn join_without(std::vector<Txn> txns, const ghobject_t& meta,
                 const std::vector<std::pair<std::string, std::string>>& ranges,
                 const std::function<void(const std::string&, ceph::bufferlist&)>& edit = {});

}  // namespace nvosd::store
