// What an OSD has to say of a pool, in its log, in the cluster log and in `ceph health`: once in
// the logs, and in the health for as long as it is so.
#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "osd/OSDMap.h"
#include "osd/osd_types.h"

namespace nvosd::osd {

class PoolNotice {
 public:
  struct Say {
    std::vector<std::string> log, cluster_log;  // new since the last time
    std::string health;                         // as it is now; empty: nothing
  };
  struct Text {
    std::string what;  // said again when this changes
    std::string text;
  };
  // While the OSD is up. texts: of the pools that have something to say. here: the pools that this
  // OSD leads PGs of. Of all OSDs the primary of a pool's first PG tells the cluster log: when it
  // sees it for the first time.
  Say look(const OSDMap& map, int whoami, const std::set<int64_t>& here, const std::map<int64_t, Text>& texts) {
    Say say;
    std::map<int64_t, std::string> seen;
    size_t shown = 0, more = 0;
    for (auto& [id, t] : texts) {
      seen[id] = t.what;
      const auto before = seen_.find(id);
      if (before == seen_.end() || before->second != t.what) {
        int first = -1;
        map.pg_to_acting_osds(pg_t(0, id), nullptr, &first);
        if (first < 0) seen.erase(id);  // nobody can tell it now: look again
        if (first == whoami) {
          say.cluster_log.push_back(t.text);
          said_[id] = t.what;  // (it is in the OSD's log with that)
        }
      }
      if (!here.count(id)) continue;
      if (std::string& said = said_[id]; said != t.what) {
        said = t.what;
        say.log.push_back(t.text);
      }
      if (shown == kPools) ++more;
      else ++shown, say.health += (say.health.empty() ? "" : "; ") + t.text;
    }
    if (more) say.health += "; and " + std::to_string(more) + " more pools";
    std::erase_if(said_, [&](auto& s) { return !texts.count(s.first); });
    seen_ = std::move(seen);  // (without those that are gone: if it comes again, it is said again)
    return say;
  }

 private:
  static constexpr size_t kPools = 10;   // in one OSD's line of `ceph health detail`
  std::map<int64_t, std::string> seen_;  // of all pools
  std::map<int64_t, std::string> said_;  // those that are in this OSD's log
};

}  // namespace nvosd::osd
