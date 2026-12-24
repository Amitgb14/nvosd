// Scrub's comparison of an object's copies (scrub.cc), apart from the PG so
// that it can be tested by itself.
#pragma once

#include <algorithm>
#include <map>
#include <optional>
#include <string>

#include "include/buffer.h"
#include "osd/osd_types.h"
#include "osd/prior_version.h"

namespace nvosd::osd {

// Where a chunk ends whose first name is first, if next is the first one past its
// limit (pg_end: there is none). Never between an object's clones and its head: writes
// and snap trim go by the head, also when they make or remove clones. So before
// the object that next belongs to; or behind it if the chunk has nothing else.
inline hobject_t chunk_end(const hobject_t& first, const hobject_t& next, const hobject_t& pg_end) {
  if (!(next < pg_end)) return pg_end;
  const hobject_t before = next.get_object_boundary();
  return first < before ? before : next.get_max_object_boundary();
}

// What must match across copies.
struct Signature {
  bool exists = false;
  uint64_t size = 0;
  std::map<std::string, ceph::bufferlist, std::less<>> attrs;
  bool deep = false;
  bool read_error = false;  // its data does not match its checksum, or cannot be read
  uint32_t digest = 0, omap_digest = 0;
  // Its version cannot be read (kMtimeAttr): it takes no writes.
  bool damaged() const {
    if (!exists) return false;
    const auto it = attrs.find(kMtimeAttr);
    return !stored_version(it == attrs.end() ? nullptr : &it->second, 1);
  }
  bool operator==(const Signature& o) const {
    if (exists != o.exists) return false;
    if (!exists) return true;
    if (read_error != o.read_error) return false;
    if (size != o.size || attrs.size() != o.attrs.size()) return false;
    for (auto& [k, v] : attrs) {
      auto it = o.attrs.find(k);
      if (it == o.attrs.end() || !it->second.contents_equal(v)) return false;
    }
    return !deep || (digest == o.digest && omap_digest == o.omap_digest);
  }
};

inline Signature sig_of(const ScrubMap& m, const hobject_t& o, bool deep) {
  Signature s;
  auto it = m.objects.find(o);
  if (it == m.objects.end()) return s;
  s.exists = true;
  s.size = it->second.size;
  s.attrs = it->second.attrs;
  s.deep = deep;
  s.read_error = it->second.read_error;
  s.digest = it->second.digest;
  s.omap_digest = it->second.omap_digest;
  return s;
}

// Whether a's data cannot be read, and all else of it is as in auth (attrs:
// the version, too). Then its data is all that a repair has to replace.
inline bool only_data_bad(const Signature& a, const Signature& auth) {
  if (!a.exists || !a.deep || !a.read_error) return false;
  Signature s = a;
  s.read_error = false;
  s.digest = auth.digest;
  return s == auth;
}

// What differs, for the cluster log.
inline std::string diff(const Signature& a, const Signature& auth) {
  if (!a.exists) return "missing";
  if (!auth.exists) return a.read_error ? "read error (checksum); " : "should not exist";
  std::string out;
  if (a.read_error) out += "read error (checksum); ";
  if (a.damaged()) out += std::string("attr ") + kMtimeAttr + " is damaged; ";
  if (a.size != auth.size) out += "size " + std::to_string(a.size) + " != " + std::to_string(auth.size) + "; ";
  for (auto& [k, v] : auth.attrs) {
    auto it = a.attrs.find(k);
    if (it == a.attrs.end()) out += "attr " + k + " missing; ";
    else if (!it->second.contents_equal(v)) out += "attr " + k + " differs; ";
  }
  for (auto& [k, v] : a.attrs)
    if (!auth.attrs.count(k)) out += "extra attr " + k + "; ";
  if (a.deep && !a.read_error && a.digest != auth.digest) out += "data digest differs; ";
  if (a.deep && a.omap_digest != auth.omap_digest) out += "omap digest differs; ";
  return out;
}

// The copy the others are held to: from the largest group of equal copies
// that exist and could be read, their version too (ties: the primary's group).
// None if no copy that exists is so: a bad copy must never replace another.
inline std::optional<pg_shard_t> authoritative(const std::map<pg_shard_t, Signature>& sigs,
                                               pg_shard_t primary) {
  std::optional<pg_shard_t> auth;
  size_t best = 0;
  for (auto& [s, sig] : sigs) {
    if (!sig.exists || sig.read_error || sig.damaged()) continue;
    size_t n = std::count_if(sigs.begin(), sigs.end(), [&](auto& x) { return x.second == sig; });
    if (n > best || (n == best && s == primary)) {
      best = n;
      auth = s;
    }
  }
  return auth;
}

// What a repair did, for the logs. later: copies that wait for ours, which was bad
// too and is mended first.
inline std::string repair_result(uint64_t fixed, uint64_t later) {
  std::string out = ", " + std::to_string(fixed) + " fixed";
  if (later) out += ", " + std::to_string(later) + " left for another repair: repair again";
  return out;
}

}  // namespace nvosd::osd
