// The PGs that are in a store of this OSD and could not be loaded, and why (#241).
//
// The OSD must not say that it has nothing of them: writes may be nowhere else, and a primary that hears "empty" goes
// on without them. To say nothing is not enough, as their primaries wait for an OSD that is up. So it stays
// down with them, as ceph-osd, which does not start. While there are any, or a core has yet to load its PGs,
// nothing is removed for good either: no deleted pool, no objects of a PG.
//
// For all cores together: a PG can be in the store of a core that is not the one asked for it. Thread-safe.
#pragma once

#include <atomic>
#include <map>
#include <mutex>
#include <set>
#include <string>

#include "osd/osd_types.h"

namespace nvosd::osd {

class NotLoaded {
 public:
  // Before the first core loads its PGs, and once each has.
  void begin(int cores) { loading_ = cores; }
  void loaded() {
    if (loading_ > 0) --loading_;
  }
  bool all_loaded() const { return !loading_ && !count_; }

  void add(unsigned core, spg_t pgid, std::string why) {
    std::lock_guard l(lock_);
    if (pgs_[pgid].insert_or_assign(core, std::move(why)).second) ++count_;
  }
  bool has(spg_t pgid) const {
    if (!count_) return false;  // (as good as always)
    std::lock_guard l(lock_);
    return pgs_.contains(pgid);
  }
  // Those in the core's store.
  std::map<spg_t, std::string> of(unsigned core) const {
    std::map<spg_t, std::string> v;
    if (!count_) return v;
    std::lock_guard l(lock_);
    for (auto& [pgid, cores] : pgs_)
      if (auto i = cores.find(core); i != cores.end()) v.emplace(pgid, i->second);
    return v;
  }
  void remove(unsigned core, spg_t pgid) {
    std::lock_guard l(lock_);
    auto i = pgs_.find(pgid);
    if (i == pgs_.end() || !i->second.erase(core)) return;
    if (i->second.empty()) pgs_.erase(i);
    --count_;
  }

 private:
  mutable std::mutex lock_;
  std::map<spg_t, std::map<unsigned, std::string>> pgs_;  // by the core whose store it is in
  std::atomic<int> count_{0}, loading_{0};
};

}  // namespace nvosd::osd
