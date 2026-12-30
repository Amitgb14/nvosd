// nvosd stores all data as it was written (docs/DESIGN.md). The monitors take Ceph's
// compression options all the same, and ask no OSD. So the OSD says that they do nothing:
// once in its log and in the cluster log, and in `ceph health` for as long as they are set.
#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/ceph_context.h"
#include "include/stringify.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"

namespace nvosd::osd {

// The name of the health check. (The manager makes one of each entry of osd_stat_t::os_alerts,
// whatever its name; it has a summary of its own only for BlueStore's.)
inline constexpr const char* kNoCompression = "NVOSD_NO_COMPRESSION";

// The compression options of a pool, "compression_mode = force, ...": empty if there are none, or
// if its mode or its algorithm is none, which is what it gets here.
inline std::string pool_compression(const pool_opts_t& opts) {
  std::string all;
  for (auto key : {pool_opts_t::COMPRESSION_MODE, pool_opts_t::COMPRESSION_ALGORITHM})
    if (std::string v; opts.get(key, &v) && v == "none") return {};
  auto add = [&](const char* name, auto value, pool_opts_t::key_t key) {
    if (opts.get(key, &value)) all += (all.empty() ? "" : ", ") + std::string(name) + " = " + stringify(value);
  };
  add("compression_mode", std::string(), pool_opts_t::COMPRESSION_MODE);
  add("compression_algorithm", std::string(), pool_opts_t::COMPRESSION_ALGORITHM);
  add("compression_required_ratio", 0.0, pool_opts_t::COMPRESSION_REQUIRED_RATIO);
  add("compression_max_blob_size", int64_t(0), pool_opts_t::COMPRESSION_MAX_BLOB_SIZE);
  add("compression_min_blob_size", int64_t(0), pool_opts_t::COMPRESSION_MIN_BLOB_SIZE);
  return all;
}

// The OSD's own, from ceph.conf, the command line or `ceph config`: those that are not at
// their default. None while the mode is none (its default) or the algorithm is empty: then nobody
// asks for compression. (BlueStore's; a cluster can have them for its ceph-osds.)
inline std::vector<std::pair<std::string, std::string>> own_compression(CephContext* cct) {
  std::vector<std::pair<std::string, std::string>> all;
  if (std::string mode; cct->_conf.get_val("bluestore_compression_mode", &mode) == 0 && mode == "none") return all;
  for (const char* end : {"mode", "algorithm", "required_ratio", "min_blob_size", "min_blob_size_hdd",
                          "min_blob_size_ssd", "max_blob_size", "max_blob_size_hdd", "max_blob_size_ssd"}) {
    const std::string name = std::string("bluestore_compression_") + end;
    std::string now;
    const auto usual = cct->_conf.get_val_default(name);
    if (cct->_conf.get_val(name, &now) != 0 || !usual || now == *usual) continue;
    if (now.empty()) return {};  // (the algorithm: no compression)
    all.emplace_back(name, now);
  }
  return all;
}

class CompressionNotice {
 public:
  struct Say {
    std::vector<std::string> log, cluster_log;  // new since the last time
    std::string health;                         // as it is now; empty: nothing
  };
  // While the OSD is up. here: the pools that this OSD leads PGs of. Of all OSDs the primary of a
  // pool's first PG tells the cluster log: when it sees the setting for the first time.
  Say look(const OSDMap& map, int whoami, const std::set<int64_t>& here,
           const std::vector<std::pair<std::string, std::string>>& own) {
    Say say;
    std::map<int64_t, std::string> set;
    std::set<int64_t> wanted;  // all with a setting
    size_t shown = 0, more = 0;
    for (auto& [id, pool] : map.get_pools()) {
      const std::string what = pool_compression(pool.opts);
      if (what.empty()) continue;
      set[id] = what;
      wanted.insert(id);
      const std::string& name = map.get_pool_name(id);
      const std::string text = "pool '" + name + "' has " + what + ", but nvosd does not compress: its data is stored " +
                               "uncompressed. To end this: ceph osd pool set " + name + " compression_mode none";
      const auto seen = seen_.find(id);
      if (seen == seen_.end() || seen->second != what) {
        int first = -1;
        map.pg_to_acting_osds(pg_t(0, id), nullptr, &first);
        if (first < 0) set.erase(id);  // nobody can tell it now: look again
        if (first == whoami) {
          say.cluster_log.push_back(text);
          said_[id] = what;  // (it is in the OSD's log with that)
        }
      }
      if (!here.count(id)) continue;
      if (std::string& said = said_[id]; said != what) {
        said = what;
        say.log.push_back(text);
      }
      if (shown == kPools) ++more;
      else ++shown, say.health += (say.health.empty() ? "" : "; ") + text;
    }
    if (more) say.health += "; and " + std::to_string(more) + " more pools";
    std::erase_if(said_, [&](auto& s) { return !wanted.count(s.first); });
    seen_ = std::move(set);  // (without those that are gone: set again, it is said again)

    std::string mine, end;
    for (auto& [name, value] : own) {
      mine += (mine.empty() ? "" : ", ") + name + " = " + value;
      end += (end.empty() ? "" : ", ") + name;
    }
    if (!mine.empty()) {
      const std::string text = "has " + mine + ", but nvosd does not compress: all data is stored uncompressed. " +
                               "To end this take it out of ceph.conf or `ceph config` (" + end + ")";
      if (mine != own_) say.log.push_back(text);
      say.health += (say.health.empty() ? "" : "; ") + text;
    }
    own_ = std::move(mine);
    return say;
  }

 private:
  static constexpr size_t kPools = 10;   // in one OSD's line of `ceph health detail`
  std::map<int64_t, std::string> seen_;  // settings, of all pools
  std::map<int64_t, std::string> said_;  // those that are in this OSD's log
  std::string own_;
};

}  // namespace nvosd::osd
