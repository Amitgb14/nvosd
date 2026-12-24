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

namespace nvosd::osd {

// The attribute kMtimeAttr: the mtime, then the version of the object's last
// write. Builds before #113 wrote the mtime alone, and read no further.
inline constexpr unsigned kMtimeSize = 8, kMtimeAndVersionSize = 20;
inline ceph::bufferlist encode_mtime(utime_t mtime, eversion_t version) {
  ceph::bufferlist bl;
  encode(mtime, bl);
  encode(version, bl);
  return bl;
}

// For a write to an object that is there, a whiteout too; mtime: its attribute,
// null if it has none. Where the attribute has no version it is 0'user_version:
// not 0, and as the primary sends it, the same in all logs. None: the attribute
// is damaged.
inline std::optional<eversion_t> prior_version(const ceph::bufferlist* mtime, version_t user_version) {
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

// ---- Logs with entries of builds before #113. They have the version of the PG's
// last write, of whatever object. And the first entry after them of an object
// has 0'user_version. For right entries these change nothing.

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
