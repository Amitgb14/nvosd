// What a PG's statistics count, as ceph-osd counts it: every object that is stored,
// so clones and whiteouts (a deleted head that keeps its clones) too; and of a clone
// the bytes that it does not share with the next newer one or the head.
#pragma once

#include <algorithm>
#include <cstdint>
#include <vector>

#include "osd/osd_types.h"

namespace nvosd::osd {

// (No asserts, as SnapSet::get_clone_bytes() has: a scrub reads damaged ones, too.)
inline int64_t clone_bytes(const SnapSet& ss) {
  int64_t bytes = 0;
  for (auto cid : ss.clones) {
    const auto size = ss.clone_size.find(cid);
    if (size == ss.clone_size.end()) continue;
    const auto shared = ss.clone_overlap.find(cid);
    const uint64_t n = shared == ss.clone_overlap.end() ? 0 : shared->second.size();
    bytes += size->second - std::min<uint64_t>(size->second, n);
  }
  return bytes;
}

// Takes the snapshots that gone(snapshot) names from the clones. Those that no
// other needs leave the set: they are in *removed. False: nothing changed.
template <typename Gone>
bool trim_clones(SnapSet& ss, Gone gone, std::vector<snapid_t>* removed) {
  bool changed = false;
  for (size_t i = 0; i < ss.clones.size();) {
    const snapid_t cid = ss.clones[i];
    auto& snaps = ss.clone_snaps[cid];
    if (!std::erase_if(snaps, gone)) { ++i; continue; }
    changed = true;
    if (!snaps.empty()) { ++i; continue; }
    // The next older clone's overlap with its newer neighbour shrinks to what
    // both shared.
    if (i > 0) {
      auto& prev = ss.clone_overlap[ss.clones[i - 1]];
      interval_set<uint64_t> both;
      both.intersection_of(prev, ss.clone_overlap[cid]);
      prev = std::move(both);
    }
    ss.clone_overlap.erase(cid);
    ss.clone_size.erase(cid);
    ss.clone_snaps.erase(cid);
    ss.clones.erase(ss.clones.begin() + i);
    removed->push_back(cid);
  }
  return changed;
}

// The change d, where `have` may be of an older build, which counted neither clones
// nor whiteouts: when one goes that was never counted, it was not among the objects
// either, nor were its bytes (clones go in a trim, which leaves the head's data as
// it is). The next scrub counts them all.
inline object_stat_sum_t never_counted(object_stat_sum_t d, const object_stat_sum_t& have) {
  if (have.num_object_clones + d.num_object_clones < 0) d.num_bytes = std::max<int64_t>(0, d.num_bytes);
  for (auto n : {&object_stat_sum_t::num_object_clones, &object_stat_sum_t::num_whiteouts}) {
    const int64_t less = std::max<int64_t>(0, -(have.*n + d.*n));
    d.*n += less;
    d.num_objects += less;
  }
  d.num_bytes = std::max(d.num_bytes, -std::max<int64_t>(0, have.num_bytes));
  return d;
}

// A PG's objects counted by a scrub, chunk by chunk, while writes go on.
struct ObjectCount {
  object_stat_sum_t sum;
  hobject_t to;  // counted up to here
  // ss: a head's.
  void add(const hobject_t& o, uint64_t size, bool whiteout, const SnapSet& ss) {
    ++sum.num_objects;
    if (o.is_snap()) {
      ++sum.num_object_clones;  // (its bytes: with its head, which knows what is shared)
      return;
    }
    if (whiteout) ++sum.num_whiteouts;
    else sum.num_bytes += size;
    sum.num_bytes += clone_bytes(ss);
  }
  void add_omap(uint64_t keys, uint64_t bytes) {
    sum.num_objects_omap += keys > 0;
    sum.num_omap_keys += keys;
    sum.num_omap_bytes += bytes;
  }
  // (Those to the chunk that is being scrubbed wait.)
  void written(const hobject_t& o, const object_stat_sum_t& d) {
    if (!(o < to)) return;
    sum.num_objects += d.num_objects;
    sum.num_object_clones += d.num_object_clones;
    sum.num_whiteouts += d.num_whiteouts;
    sum.num_bytes += d.num_bytes;
  }
  bool matches(const object_stat_sum_t& s) const {
    return sum.num_objects == s.num_objects && sum.num_object_clones == s.num_object_clones &&
           sum.num_whiteouts == s.num_whiteouts && sum.num_bytes == s.num_bytes;
  }
  // "got 5/3 objects, ...": counted / what the statistics say.
  std::string text(const object_stat_sum_t& s) const {
    auto n = [](int64_t got, int64_t had, const char* what) {
      return std::to_string(got) + "/" + std::to_string(had) + " " + what;
    };
    return "stat mismatch, got " + n(sum.num_objects, s.num_objects, "objects, ") +
           n(sum.num_object_clones, s.num_object_clones, "clones, ") +
           n(sum.num_whiteouts, s.num_whiteouts, "whiteouts, ") + n(sum.num_bytes, s.num_bytes, "bytes");
  }
  void correct(object_stat_sum_t* s) const {
    s->num_objects = sum.num_objects;
    s->num_object_clones = sum.num_object_clones;
    s->num_whiteouts = sum.num_whiteouts;
    s->num_bytes = sum.num_bytes;
  }
  // Only a deep scrub reads the omap; no write changes these.
  void set_omap(object_stat_sum_t* s) const {
    s->num_objects_omap = sum.num_objects_omap;
    s->num_omap_keys = sum.num_omap_keys;
    s->num_omap_bytes = sum.num_omap_bytes;
  }
};

}  // namespace nvosd::osd
