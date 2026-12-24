// pg_log_entry_t::prior_version: the version of the object that the entry's write
// replaced, 0 for a new object. Peering needs it when an OSD comes back with
// writes that no other has (PGLog::_merge_object_divergent_entries()): from 0 it
// knows that the object goes, else which version is to be recovered. The first
// divergent entry of an object has to say the same on every OSD, or the primary
// stops (MissingLoc::add_active_missing()). So nobody works it out by itself: the
// primary takes it from the object, and all keep what it sent.
// docs/DESIGN.md, "Prior versions".
#pragma once

#include <algorithm>
#include <optional>
#include <unordered_map>
#include <unordered_set>

#include "include/encoding.h"
#include "include/utime.h"
#include "osd/PGLog.h"
#include "store/ceph_txn.h"

namespace nvosd::osd {

// Our object attribute: the mtime, then the version of the object's last
// write. Builds before #113 wrote the mtime alone, and read no further.
inline constexpr const char* kMtimeAttr = "@mtime";
inline constexpr unsigned kMtimeSize = 8, kMtimeAndVersionSize = 20;
inline ceph::bufferlist encode_mtime(utime_t mtime, eversion_t version) {
  ceph::bufferlist bl;
  encode(mtime, bl);
  encode(version, bl);
  return bl;
}

// The version of an object that is there, a whiteout too, by its attribute (null:
// it has none). 0'user_version if that has no version. None: it is damaged.
inline std::optional<eversion_t> stored_version(const ceph::bufferlist* mtime, version_t user_version) {
  eversion_t v;
  if (!mtime) return {};
  if (mtime->length() == kMtimeSize) {
    v = eversion_t(0, user_version);
  } else if (mtime->length() == kMtimeAndVersionSize) {
    auto p = mtime->cbegin(kMtimeSize);
    decode(v, p);
    if (v.epoch == 0) return {};
  }
  if (v == eversion_t()) return {};  // that would mean a new object
  return v;
}

// What the primary logs as the prior version, stored being the object's (0: there
// is none). Without a version it takes the one of the object's last entry in its
// log. If that is trimmed, the log's tail: the object can be older, but not newer.
// That matters, since Ceph takes an OSD whose log ends before the version to
// recover for one that cannot have it (MissingLoc::add_source_info()).
inline eversion_t prior_version(const PGLog::IndexedLog& log, const hobject_t& oid, eversion_t stored) {
  if (stored == eversion_t() || stored.epoch != 0) return stored;
  if (log.logged_object(oid)) return log.objects.find(oid)->second->version;
  return std::max(log.tail, stored);
}

// What a write leaves with its object, and its log entry.
inline void set_version(ceph::os::Transaction& t, const coll_t& c, const ghobject_t& o,
                        utime_t mtime, eversion_t v, version_t user_version) {
  ceph::bufferlist m = encode_mtime(mtime, v), ver;
  ceph::encode(uint64_t(user_version), ver);
  t.setattr(c, o, kMtimeAttr, m);
  t.setattr(c, o, store::kVersionAttr, ver);
}
inline pg_log_entry_t log_entry(const PGLog::IndexedLog& log, const hobject_t& oid, bool modify,
                                eversion_t v, eversion_t stored, version_t user_version,
                                const osd_reqid_t& reqid, utime_t mtime) {
  return pg_log_entry_t(modify ? pg_log_entry_t::MODIFY : pg_log_entry_t::DELETE, oid, v,
                        prior_version(log, oid, stored), user_version, reqid, mtime, 0);
}

// ---- Logs with entries of builds before #113. They have the version of the PG's
// last write, of whatever object. And the first entry after them of an object can
// have a log's tail. For right entries these change nothing.

// A log from the disk, which was never trimmed (tail 0): an object's first entry
// made it. How many entries were wrong.
template <typename Entries>
size_t correct_creations(Entries& entries, eversion_t tail) {
  if (tail != eversion_t()) return 0;
  std::unordered_set<hobject_t> seen;
  size_t wrong = 0;
  for (auto& e : entries) {
    if (e.is_error() || !seen.insert(e.soid).second || e.prior_version == eversion_t()) continue;
    e.prior_version = eversion_t();
    ++wrong;
  }
  return wrong;
}

// The last entry of `log`, which is to be rewound, that `other` has too: as
// PGLog::merge_log() and proc_replica_log() find it.
inline eversion_t last_common(const pg_log_t& log, const pg_log_t& other) {
  const eversion_t tails = std::max(log.tail, other.tail);
  for (auto e = other.log.rbegin(); e != other.log.rend(); ++e)
    if (e->version <= log.head) return std::max(tails, e->version);
  return tails;
}

// Before Ceph rewinds a log to `common`: it asserts that each entry after that
// names the object's entry before it. The object's first one there stays as it was
// sent: it is what the OSDs compare. Entries up to `common` stay, too.
template <typename Entries>
size_t link_divergent(Entries& entries, eversion_t common) {
  std::unordered_map<hobject_t, const pg_log_entry_t*> last;
  auto e = entries.end();
  while (e != entries.begin() && std::prev(e)->version > common) --e;
  size_t wrong = 0;
  for (; e != entries.end(); ++e) {
    if (e->is_error()) continue;
    auto [it, first] = last.try_emplace(e->soid, &*e);
    if (first) continue;
    const eversion_t is = it->second->is_delete() ? eversion_t() : it->second->version;
    it->second = &*e;
    if (e->prior_version == is) continue;
    e->prior_version = is;
    ++wrong;
  }
  return wrong;
}

}  // namespace nvosd::osd
