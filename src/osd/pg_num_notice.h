// nvosd does not split or merge PGs yet (#15). When a pool's pg_num grows, the new PGs stay
// unknown: ops on their objects hang, and Ceph has no way back. When it is to shrink, two PGs at a
// time take no writes until their OSDs are ready to merge. The monitors ask no OSD before. So the
// OSD warns while a pool's pg_num can change, or has; and it refuses merges.
#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osd/pool_notice.h"

namespace nvosd::osd {

inline constexpr const char* kPgNumChange = "NVOSD_PG_NUM";  // the health check, see kNoCompression

// A PG that was made when its pool had fewer PGs, and has not been split. bits: of its
// collection in the store, or -ENOENT.
inline bool is_unsplit(pg_t pgid, int bits, unsigned pg_num) {
  return bits >= 0 && unsigned(bits) < pgid.get_split_bits(pg_num);
}

inline constexpr const char* kOncePgpIsThere = "once `ceph osd pool ls detail` shows no pgp_num_target for it";

// What there is to say of a pool's pg_num. grew: it did, with PGs in it.
inline std::optional<PoolNotice::Text> pg_num_text(const std::string& name, const pg_pool_t& pool, bool grew) {
  const unsigned now = pool.get_pg_num(), target = pool.get_pg_num_target();
  const bool fixed = pool.has_flag(pg_pool_t::FLAG_NOPGCHANGE);
  const std::string n = std::to_string(now), set = "ceph osd pool set " + name + " ", fix = set + "nopgchange true";
  if (grew)
    return PoolNotice::Text{"grew " + n + (fixed ? " fixed" : ""),
                            "pool '" + name + "' grew to pg_num " + n + ", but nvosd does not split PGs yet: its new PGs " +
                                "stay unknown, and ops on their objects hang. The objects are still stored. Setting pg_num " +
                                "back does not help. Do not move its PGs" + (fixed ? "" : "; to keep it as it is: " + fix)};
  // The monitors take no change now, of the manager neither. It lowers pgp_num before it merges, and
  // raises it again in steps: a flag that came before the last one keeps PGs together on few OSDs.
  // Not while pg_num has a way to go, too: without the flag the manager would change that.
  if (const unsigned at = pool.get_pgp_num(), to = pool.get_pgp_num_target(); fixed && target == now && at != to)
    return PoolNotice::Text{"pgp " + std::to_string(at) + " " + std::to_string(to),
                            "pgp_num of pool '" + name + "' is " + std::to_string(at) + " and was to be " + std::to_string(to) +
                                ", but nopgchange stops the manager: its PGs are not spread as they should be. To end this: " +
                                set + "nopgchange false, and true again " + kOncePgpIsThere};
  if (fixed) return std::nullopt;
  if (target != now)
    return PoolNotice::Text{"target " + n + " " + std::to_string(target),
                            "pool '" + name + "' is to go from pg_num " + n + " to " + std::to_string(target) +
                                ", but nvosd does not " + (target < now ? "merge" : "split") + " PGs yet" +
                                (target < now ? ": it refuses" : "") + ". To end this: " + set + "pg_num " + n + ", then " + fix + " " + kOncePgpIsThere};
  if (pool.pg_autoscale_mode == pg_pool_t::pg_autoscale_mode_t::ON)
    return PoolNotice::Text{"autoscaler", "the autoscaler may change pg_num of pool '" + name + "', but nvosd does not split " +
                                              "or merge PGs yet: objects could not be reached any more. To end this: " + fix};
  return std::nullopt;
}

class PgNumNotice {
 public:
  // As PoolNotice::look(). unsplit: pools of which a PG here is_unsplit(); this OSD speaks of them
  // also if it leads none of their PGs.
  PoolNotice::Say look(const OSDMap& map, int whoami, const std::set<int64_t>& here, const std::set<int64_t>& unsplit) {
    std::map<int64_t, PoolNotice::Text> texts;
    for (auto& [id, pool] : map.get_pools()) {
      const unsigned first = first_.try_emplace(id, pool.get_pg_num()).first->second;
      if (auto t = pg_num_text(map.get_pool_name(id), pool, pool.get_pg_num() > first || unsplit.count(id)))
        texts[id] = std::move(*t);
    }
    std::erase_if(first_, [&](auto& f) { return !map.have_pg_pool(f.first); });
    std::set<int64_t> ours = here;
    ours.insert(unsplit.begin(), unsplit.end());
    return pools_.look(map, whoami, ours, texts);
  }

 private:
  PoolNotice pools_;
  std::map<int64_t, unsigned> first_;  // pg_num of each pool when it was seen first
};

// The PGs that the monitors want to merge into another, where this OSD has one of the two. To be
// answered with "not ready" until the map shows no attempt: then both PGs take writes again. (Not
// only by the primary: it may be a ceph-osd, which would say that it is ready.)
inline std::vector<pg_t> merges_to_refuse(const OSDMap& map, int whoami) {
  std::vector<pg_t> all;
  for (auto& [id, pool] : map.get_pools()) {
    if (pool.get_pg_num_pending() >= pool.get_pg_num()) continue;
    const pg_t source(pool.get_pg_num() - 1, id);  // (they go one by one)
    for (auto& pg : {source, source.get_parent()}) {
      std::vector<int> acting;
      map.pg_to_acting_osds(pg, acting);
      if (std::find(acting.begin(), acting.end(), whoami) == acting.end()) continue;
      all.push_back(source);
      break;
    }
  }
  return all;
}

}  // namespace nvosd::osd
