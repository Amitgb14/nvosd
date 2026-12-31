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
#include "osd/pool_notice.h"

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
  using Say = PoolNotice::Say;
  // As PoolNotice::look(). own: own_compression().
  Say look(const OSDMap& map, int whoami, const std::set<int64_t>& here,
           const std::vector<std::pair<std::string, std::string>>& own) {
    std::map<int64_t, PoolNotice::Text> texts;
    for (auto& [id, pool] : map.get_pools()) {
      const std::string what = pool_compression(pool.opts);
      if (what.empty()) continue;
      const std::string& name = map.get_pool_name(id);
      texts[id] = {what, "pool '" + name + "' has " + what + ", but nvosd does not compress: its data is stored " +
                             "uncompressed. To end this: ceph osd pool set " + name + " compression_mode none"};
    }
    Say say = pools_.look(map, whoami, here, texts);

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
  PoolNotice pools_;
  std::string own_;
};

}  // namespace nvosd::osd
