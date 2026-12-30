// A map of three OSDs with a pool, to change step by step.
#pragma once
#include <gtest/gtest.h>

#include <functional>
#include <string>
#include <vector>

#include "global/global_context.h"
#include "osd/OSDMap.h"

class OsdMapTest : public ::testing::Test {
 protected:
  void SetUp() override {
    uuid_d fsid;
    fsid.generate_random();
    g_ceph_context->_conf.set_val_or_die("osd_crush_chooseleaf_type", "0");
    g_ceph_context->_conf.set_val_or_die("osd_pool_default_size", "3");
    map.build_simple_with_pool(g_ceph_context, 1, fsid, 3, 0, 0);
    a = map.get_pools().begin()->first;
    change([&](OSDMap::Incremental& i) {
      for (int o = 0; o < 3; ++o) {
        entity_addr_t addr;
        addr.parse(("v2:127.0.0.1:" + std::to_string(1 + o) + "/1").c_str());
        i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(addr);
        i.new_weight[o] = CEPH_OSD_IN;
        i.new_xinfo[o].features = CEPH_FEATURES_ALL;
      }
    });
    name = map.get_pool_name(a);
    first(0);
  }
  void change(std::function<void(OSDMap::Incremental&)> f) {
    OSDMap::Incremental i(map.get_epoch() + 1);
    i.fsid = map.get_fsid();
    f(i);
    ASSERT_EQ(map.apply_incremental(i), 0);
  }
  // The primary of the pool's first PG.
  void first(int osd) {
    change([&](OSDMap::Incremental& i) {
      const std::vector<int32_t> all{osd, (osd + 1) % 3, (osd + 2) % 3};
      i.new_pg_temp[pg_t(0, a)] = mempool::osdmap::vector<int32_t>(all.begin(), all.end());
      i.new_primary_temp[pg_t(0, a)] = osd;
    });
  }
  template <typename T>
  void set(int64_t pool, pool_opts_t::key_t k, T v) {
    change([&](OSDMap::Incremental& i) {
      if (!i.new_pools.count(pool)) i.new_pools[pool] = *map.get_pg_pool(pool);
      i.new_pools[pool].opts.set(k, v);
    });
  }
  void unset(pool_opts_t::key_t k) {
    change([&](OSDMap::Incremental& i) {
      i.new_pools[a] = *map.get_pg_pool(a);
      i.new_pools[a].opts.unset(k);
    });
  }
  int64_t another(const std::string& n) {
    const int64_t id = map.get_pool_max() + 1;
    change([&](OSDMap::Incremental& i) {
      i.new_pool_max = id;
      i.new_pools[id] = *map.get_pg_pool(a);
      i.new_pools[id].opts = pool_opts_t();
      i.new_pool_names[id] = n;
    });
    return id;
  }
  OSDMap map;
  int64_t a = 0;  // the pool
  std::string name;
};
