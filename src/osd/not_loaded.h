// The PGs that are in a store of this OSD and could not be loaded, and why (#241).
//
// The OSD must not say that it has nothing of them: writes may be nowhere else, and a primary that hears "empty" goes
// on without them. To say nothing is not enough, as their primaries wait for an OSD that is up. So it stays
// down with them, as ceph-osd, which does not start. While there are any, or a core has yet to load its PGs,
// nothing is removed for good either (no deleted pool, no objects of a PG), and no newer osdmap is stored: see
// Osd::look_ahead().
//
// For all cores together: a PG can be in the store of a core that is not the one asked for it. Thread-safe.
#pragma once

#include <atomic>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <utility>

#include "osd/osd_types.h"

namespace nvosd::osd {

class NotLoaded {
 public:
  explicit NotLoaded(unsigned cores) {
    for (unsigned c = 0; c < cores; ++c) loading_.insert(c);
    left_ = cores;
  }
  // The core has loaded its PGs, and has named those that it could not. True: all cores have.
  bool loaded(unsigned core) {
    std::lock_guard l(lock_);
    loading_.erase(core);
    left_ = int(loading_.size());
    return loading_.empty();
  }
  bool loading() const { return left_; }
  bool all_loaded() const { return !left_ && !count_; }

  void add(unsigned core, spg_t pgid, std::string why) {
    std::lock_guard l(lock_);
    auto [i, added] = pgs_[pgid].insert_or_assign(core, One{std::move(why)});
    if (added) ++count_, ++there_;
  }
  bool has(spg_t pgid) const {
    if (!there_) return false;  // (as good as always)
    std::lock_guard l(lock_);
    return pgs_.contains(pgid);
  }
  // Those in the core's store.
  std::map<spg_t, std::string> of(unsigned core) const {
    std::map<spg_t, std::string> v;
    if (!there_) return v;
    std::lock_guard l(lock_);
    for (auto& [pgid, cores] : pgs_)
      if (auto i = cores.find(core); i != cores.end()) v.emplace(pgid, i->second.why);
    return v;
  }
  // Of all cores. (In the stores of several: what one of them says.)
  std::map<spg_t, std::string> all() const {
    std::map<spg_t, std::string> v;
    std::lock_guard l(lock_);
    for (auto& [pgid, cores] : pgs_) v.emplace(pgid, cores.begin()->second.why);
    return v;
  }
  // The pool is deleted in a map that the cores do not have yet: its PGs keep the OSD down no more. They stay here,
  // and are not answered for, until their core has that map and calls remove().
  template <class Deleted>
  void pools_gone(Deleted&& deleted) {
    std::lock_guard l(lock_);
    for (auto& [pgid, cores] : pgs_) {
      if (!deleted(pgid.pool())) continue;
      for (auto& [core, one] : cores)
        if (!std::exchange(one.gone, true)) --count_;
    }
  }
  void remove(unsigned core, spg_t pgid) {
    std::lock_guard l(lock_);
    auto i = pgs_.find(pgid);
    if (i == pgs_.end()) return;
    auto j = i->second.find(core);
    if (j == i->second.end()) return;
    if (!j->second.gone) --count_;
    --there_;
    i->second.erase(j);
    if (i->second.empty()) pgs_.erase(i);
  }

 private:
  struct One {
    std::string why;
    bool gone = false;
  };
  mutable std::mutex lock_;
  std::map<spg_t, std::map<unsigned, One>> pgs_;  // by the core whose store it is in
  std::set<unsigned> loading_;
  // count_: that keep the OSD down. there_: all.
  std::atomic<int> count_{0}, there_{0}, left_{0};
};

}  // namespace nvosd::osd
