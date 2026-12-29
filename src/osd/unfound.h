// Objects that no OSD of a PG has at the version of its log: how `ceph pg <id>
// mark_unfound_lost revert|delete` gives them up, and which OSDs may have them
// though Ceph's MissingLoc knows of none. Apart from the PG so that it can be
// tested by itself. docs/DESIGN.md, "Unfound objects".
//
// An object here is a head with its clones, as everywhere in recovery: the log
// has entries for heads only.
#pragma once

#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "osd/MissingLoc.h"
#include "osd/PGLog.h"
#include "osd/prior_version.h"
#include "osd/osd_types.h"
#include "rt/task.h"
#include "store/ceph_txn.h"

namespace nvosd::osd {

using LogEntries = mempool::osd_pglog::list<pg_log_entry_t>;

// What a command answers: 0 or -errno, and a line of text.
using CommandAnswer = std::pair<int, std::string>;

// Why mark_unfound_lost does nothing: Ceph's checks, in its order, with its words
// (PrimaryLogPG::do_command). none: go on.
struct MarkState {
  bool primary = false;
  // Ceph does not ask for this: while a PG peers it says that there are no unfound
  // objects, and 0.
  bool active = false;
  std::string state;
  uint64_t unfound = 0;     // without those that are being reverted
  bool all_asked = false;   // no OSD is left that might have one
};
inline std::optional<CommandAnswer> refuse_mark(const std::string& mode, const MarkState& s) {
  if (mode != "revert" && mode != "delete")
    return CommandAnswer{-EINVAL, "mode must be 'revert' or 'delete'; mark not yet implemented"};
  if (!s.primary) return CommandAnswer{-EROFS, "not primary"};
  if (!s.active) return CommandAnswer{-EBUSY, "pg is " + s.state + ", not active: try again"};
  if (!s.unfound) return CommandAnswer{0, "pg has no unfound objects"};
  if (!s.all_asked)
    return CommandAnswer{-EINVAL, "pg has " + std::to_string(s.unfound) +
                                      " unfound objects but we haven't probed all sources, not marking lost"};
  return std::nullopt;
}

// The version of oid that an OSD has, by its missing set; 0: none, or it does not miss it.
template <class Missing>
eversion_t older_copy(const Missing& missing, const hobject_t& oid) {
  auto it = missing.get_items().find(oid);
  return it == missing.get_items().end() ? eversion_t() : it->second.have;
}

// As PrimaryLogPG::pick_newest_available(): among `me` and the others of `acting`.
// (One that turned out not to have it says 0: PG::do_recover_object().)
template <class Missing>
eversion_t newest_available(const hobject_t& oid, pg_shard_t me, const Missing& mine,
                            const std::set<pg_shard_t>& acting,
                            const std::map<pg_shard_t, pg_missing_t>& peers) {
  eversion_t v = older_copy(mine, oid);
  for (auto& s : acting)
    if (auto p = peers.find(s); s != me && p != peers.end()) v = std::max(v, older_copy(p->second, oid));
  return v;
}

// The log entries that give up these objects (each with the version it is missing
// at), numbered from the one after last_update. newest(oid): what a revert goes
// back to; 0: the object goes, as with revert == false.
template <class Newest>
LogEntries lost_entries(bool revert, const std::vector<std::pair<hobject_t, eversion_t>>& objects,
                        eversion_t last_update, epoch_t epoch, utime_t now, Newest newest) {
  LogEntries l;
  eversion_t v(epoch, last_update.version);
  for (auto& [oid, need] : objects) {
    ++v.version;
    const eversion_t to = revert ? newest(oid) : eversion_t();
    l.emplace_back(to == eversion_t() ? pg_log_entry_t::LOST_DELETE : pg_log_entry_t::LOST_REVERT, oid, v, need, 0,
                   osd_reqid_t(), now, 0);
    if (to != eversion_t()) l.back().reverting_to = to;
    l.back().mark_unrollbackable();
  }
  return l;
}
// After they were added to an OSD's log. PGLog::recover_got() goes by the first entry
// whose object is missing, and stops the OSD if it has none though objects are. It has
// none if nothing was missing before: that OSD's disk lost the objects, and its log does
// not know. (Ceph sees to that only when the first entry is a LOST_DELETE.)
inline void point_at_missing(PGLog& log) {
  if (log.get_missing().num_missing()) log.reset_complete_to(nullptr, false);
}
// So many in one message, and one transaction.
inline constexpr size_t kLostAtOnce = 500;

// The object is missing at `need` as it is being reverted: to which version.
inline std::optional<eversion_t> reverts_to(const PGLog::IndexedLog& log, const hobject_t& oid, eversion_t need) {
  if (!log.logged_object(oid)) return std::nullopt;
  const pg_log_entry_t& e = *log.objects.find(oid)->second;
  if (!e.is_lost_revert() || e.version != need) return std::nullopt;
  return e.reverting_to;
}

// Whether one of these entries is an object's at `need`. While they are on their way to
// the PG's OSDs nothing is to be reverted: if we did, and died, and nobody else had the
// entry, it would be divergent. Then our copy, which is not missing any more, is removed
// (PGLog::_merge_object_divergent_entries()), and with it perhaps the last older one.
inline bool gives_up(const LogEntries& entries, eversion_t need) {
  return !entries.empty() && entries.front().version <= need && need <= entries.back().version;
}

// The reverts of a PG in an interval. The log says what an object goes back to, but its
// entry can be trimmed before the object is recovered.
class Reverts {
 public:
  void add(const LogEntries& entries) {
    for (auto& e : entries) {
      if (e.is_lost_revert()) add(e.soid, e.version, e.reverting_to);
      else to_.erase(e.soid);
    }
  }
  void add(const hobject_t& oid, eversion_t need, eversion_t to) { to_[oid] = {need, to}; }
  void recovered(const hobject_t& oid) { to_.erase(oid); }
  void clear() { to_.clear(); }
  std::optional<eversion_t> to(const PGLog::IndexedLog& log, const hobject_t& oid, eversion_t need) const {
    if (auto t = reverts_to(log, oid, need)) return t;
    const auto i = to_.find(oid);
    return i == to_.end() || i->second.first != need ? std::nullopt : std::optional(i->second.second);
  }
  // MissingLoc finds out by itself that a source is down, but not for those that
  // add_location() told it of.
  template <class Down>
  void drop_sources(MissingLoc& loc, Down down) const {
    for (auto& [oid, r] : to_)
      for (auto& s : std::set<pg_shard_t>(loc.get_locations(oid)))
        if (down(s.osd)) loc.remove_location(oid, s);
  }

 private:
  std::map<hobject_t, std::pair<eversion_t, eversion_t>> to_;
};

// What a command gives up next: of `todo`, which it takes them from, those that are
// unfound now, at the version they are missing at now. Another command can have given
// some up since, or they were found.
inline std::vector<std::pair<hobject_t, eversion_t>> next_batch(
    std::set<hobject_t>* todo, const std::vector<std::pair<hobject_t, eversion_t>>& unfound) {
  std::vector<std::pair<hobject_t, eversion_t>> v;
  for (auto& o : unfound) {
    if (v.size() == kLostAtOnce) break;
    if (todo->erase(o.first)) v.push_back(o);
  }
  return v;
}

// Gives up all that is unfound at the start, batch after batch. How many; none: the PG
// changed meanwhile, and nobody knows how many.
//   unfound()       those that are unfound now, and at which version
//   asked(batch)    whether nobody is left to ask for these. An OSD can have come up since
//                   the last batch, and one of them be on its way from there: it must not
//                   be given up now
//   commit(batch)   Task<bool>: once it is on every OSD of the PG; false: cancelled
//   live()          false: a new interval. commit() can have ended well and the interval
//                   be over before we go on: then nothing is unfound, and not all is done
//   done(batch)     recovery may take them now
template <typename Unfound, typename Asked, typename Commit, typename Live, typename Done>
rt::Task<std::optional<size_t>> give_up_all(Unfound unfound, Asked asked, Commit commit, Live live, Done done) {
  // What the revert of one batch leaves unfound is for the next command, not for this.
  std::set<hobject_t> todo;
  for (auto& [oid, need] : unfound()) todo.insert(oid);
  const size_t n = todo.size();
  for (;;) {
    const auto batch = next_batch(&todo, unfound());
    if (batch.empty()) co_return n;
    if (!asked(batch)) co_return std::nullopt;
    if (!co_await commit(batch) || !live()) co_return std::nullopt;
    done(batch);
  }
}

// Who has the copy that a revert goes back to.
inline std::set<pg_shard_t> revert_sources(const hobject_t& oid, eversion_t to,
                                           const std::map<pg_shard_t, pg_missing_t>& peers) {
  std::set<pg_shard_t> s;
  for (auto& [shard, missing] : peers)
    if (older_copy(missing, oid) == to) s.insert(shard);
  return s;
}

// OSDs whose log says nothing of oid, as a backfill has not got there (or they came
// back so late that it starts anew; at last_backfill itself Ceph is not sure and does
// not ask either). Their copies stay on their disks until then,
// and backfill waits for the unfound objects. Ceph does not ask them.
inline std::set<pg_shard_t> not_backfilled(const hobject_t& oid, pg_shard_t me,
                                           const std::map<pg_shard_t, pg_info_t>& peers) {
  std::set<pg_shard_t> s;
  for (auto& [shard, info] : peers)
    if (shard != me && !info.dne() && !info.is_empty() && info.last_backfill <= oid) s.insert(shard);
  return s;
}

// Which of those were asked, in an interval of the PG.
class LateAsked {
 public:
  void asked(const hobject_t& oid, pg_shard_t s) { asked_[oid].insert(s); }
  void recovered(const hobject_t& oid) { asked_.erase(oid); }
  void clear() { asked_.clear(); }
  // down(osd): one that went down can have its copies again when it is back. (Not by
  // peer_info: PeeringState has removed it from there before it tells us.)
  template <class Down>
  void forget(Down down) {
    for (auto& [oid, a] : asked_) std::erase_if(a, [&](const pg_shard_t& s) { return down(s.osd); });
  }
  std::set<pg_shard_t> left(const hobject_t& oid, std::set<pg_shard_t> of) const {
    if (const auto a = asked_.find(oid); a != asked_.end())
      for (auto& s : a->second) of.erase(s);
    return of;
  }

 private:
  std::map<hobject_t, std::set<pg_shard_t>> asked_;
};

// Whether a copy that says nothing of itself but its attributes is the one at
// `want`: a version is given once in a PG, so equal versions are equal objects.
// An object that was written last by a build before #113 does not say its version.
// `known`: we know from its OSD's missing set which one it has.
enum class Known { kNo, kYes };
inline bool is_copy_at(const ceph::bufferlist* mtime, version_t user_version, eversion_t want, Known known) {
  const auto v = stored_version(mtime, user_version);
  return v && (*v == want || (known == Known::kYes && v->epoch == 0));
}
inline bool is_copy_at(const PushOp& p, eversion_t want, Known known) {
  auto attr = [&](const char* k) {
    auto it = p.attrset.find(k);
    return it == p.attrset.end() ? nullptr : &it->second;
  };
  version_t uv = 0;
  if (auto* bl = attr(store::kVersionAttr); bl && bl->length() == sizeof(uint64_t)) {
    auto i = bl->cbegin();
    uint64_t n;
    ceph::decode(n, i);
    uv = n;
  }
  return is_copy_at(attr(kMtimeAttr), uv, want, known);
}

// The attribute of a copy that is taken back, which has another version from now
// on. Everything else stays: the mtime, and the version that users see.
inline ceph::bufferlist reverted(const ceph::bufferlist& mtime, eversion_t v) {
  utime_t t;
  auto p = mtime.cbegin();
  decode(t, p);
  return encode_mtime(t, v);
}

// An OSD whose log ends before the primary's begins. PeeringState keeps neither
// bound of it: the OSD is sent a new info, and its objects are on nobody's list.
struct LateOsd {
  eversion_t tail, head;            // its log
  eversion_t our_tail, our_head;
  std::string text(int osd, uint64_t unfound) const {
    std::ostringstream o;
    o << "osd." << osd << " came back too late for its log: that ends at " << head << " (from " << tail
      << "), and ours begins at " << our_tail << " (to " << our_head << "). It is taken for backfill while " << unfound
      << " objects are unfound; its disk is asked for them";
    return o.str();
  }
};
inline std::map<pg_shard_t, LateOsd> late_osds(const std::map<pg_shard_t, pg_info_t>& peers, eversion_t our_tail,
                                               eversion_t our_head) {
  std::map<pg_shard_t, LateOsd> late;
  for (auto& [shard, info] : peers)
    if (!info.dne() && !info.is_empty() && info.last_update < our_tail)
      late[shard] = {info.log_tail, info.last_update, our_tail, our_head};
  return late;
}

// A PG's objects as its stats count them, heads that clients see: counted by a
// scrub, chunk by chunk, while writes go on.
struct ObjectCount {
  int64_t objects = 0, bytes = 0;
  hobject_t to;  // counted up to here
  void add(const hobject_t& o, uint64_t size, bool whiteout) {
    if (o.is_head() && !whiteout) ++objects, bytes += size;
  }
  // (Those to the chunk that is being scrubbed wait.)
  void written(const hobject_t& o, int64_t n, int64_t b) {
    if (o < to) objects += n, bytes += b;
  }
};

}  // namespace nvosd::osd
