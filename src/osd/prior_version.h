// pg_log_entry_t::prior_version: the version of the object that the entry's write
// replaced, 0 for a new object. Peering needs it when an OSD comes back with
// writes that no other has (PGLog::_merge_object_divergent_entries()): from 0 it
// knows that the object goes, else which version is to be recovered.
//
// The store does not keep the version of an object, so it comes from the PG log.
// An object whose last entry is trimmed has some version up to the log's tail.
// The tail itself then serves as well: every OSD that can merge logs with us has
// got that far, so it is no version that never was.
//
// Builds before this wrote the version of the PG's last write instead, of
// whatever object. Those logs are put right as they are read or received.
#pragma once

#include <algorithm>
#include <unordered_map>

#include "osd/PGLog.h"

namespace nvosd::osd {

inline eversion_t replaced_by(const pg_log_entry_t& last) {
  return last.is_delete() ? eversion_t() : last.version;
}
inline eversion_t trimmed_prior(eversion_t tail) { return std::max(tail, eversion_t(0, 1)); }

// For the next write to oid. stored: the store has its head, a whiteout too.
inline eversion_t prior_version(const PGLog::IndexedLog& log, const hobject_t& oid, bool stored) {
  if (log.logged_object(oid)) return replaced_by(*log.objects.find(oid)->second);
  return stored ? trimmed_prior(log.tail) : eversion_t();
}

// A log from the disk or from a peer (entries: all of it, after `tail`). How many
// entries were wrong. Of a first entry one cannot tell whether it created its
// object, unless nothing was ever trimmed. It is then taken not to have: an object
// too many is asked for, in vain, but none is given up.
template <typename Entries>
size_t correct_prior_versions(Entries& entries, eversion_t tail) {
  std::unordered_map<hobject_t, const pg_log_entry_t*> last;
  size_t wrong = 0;
  for (auto& e : entries) {
    if (e.is_error()) continue;
    auto [it, first] = last.try_emplace(e.soid, &e);
    // (Nothing trimmed: the tail is 0, and so is the version before the first.)
    const eversion_t is = first ? std::min(e.prior_version, tail) : replaced_by(*it->second);
    it->second = &e;
    if (e.prior_version == is) continue;
    e.prior_version = is;
    ++wrong;
  }
  return wrong;
}

// An entry that a primary sent with a write, before it is in our log. stored():
// as for prior_version(), asked only if the primary is of an older build.
template <typename Stored>
bool correct_prior_version(pg_log_entry_t& e, const PGLog::IndexedLog& log, Stored&& stored) {
  if (log.log.empty() || e.is_error()) return false;
  const auto& before = log.log.back();
  if (e.prior_version != before.version || (before.soid == e.soid && !before.is_delete())) return false;
  e.prior_version = prior_version(log, e.soid, stored());
  return true;
}

}  // namespace nvosd::osd
