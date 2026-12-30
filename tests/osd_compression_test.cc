// Compression options do nothing here: which ones the OSD says that of, where, and how often.
#include <gtest/gtest.h>

#include "global/global_context.h"
#include "global/global_init.h"
#include "osd/no_compression.h"

using namespace nvosd::osd;
using Own = std::vector<std::pair<std::string, std::string>>;

namespace {

class CompressionTest : public ::testing::Test {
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
  void mode(const std::string& m) { set(a, pool_opts_t::COMPRESSION_MODE, m); }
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
  // "log lines/cluster log lines, health"
  std::string look(CompressionNotice& n, int osd, std::set<int64_t> here, Own own = {}) {
    last = n.look(map, osd, here, own);
    return std::to_string(last.log.size()) + "/" + std::to_string(last.cluster_log.size()) +
           (last.health.empty() ? "" : " warns");
  }
  OSDMap map;
  int64_t a = 0;
  std::string name;
  CompressionNotice::Say last;
};

TEST(PoolCompression, EachOption) {
  auto of = [](auto... f) {
    pool_opts_t o;
    (f(o), ...);
    return pool_compression(o);
  };
  auto set = [](pool_opts_t::key_t k, auto v) { return [=](pool_opts_t& o) { o.set(k, v); }; };
  const auto mode = [&](std::string m) { return set(pool_opts_t::COMPRESSION_MODE, m); };
  const auto alg = set(pool_opts_t::COMPRESSION_ALGORITHM, std::string("zstd"));
  EXPECT_EQ(of(), "");
  EXPECT_EQ(of(mode("none")), "");
  for (std::string m : {"passive", "aggressive", "force"}) EXPECT_EQ(of(mode(m)), "compression_mode = " + m);
  EXPECT_EQ(of(alg), "compression_algorithm = zstd");
  EXPECT_EQ(of(set(pool_opts_t::COMPRESSION_REQUIRED_RATIO, 0.5)), "compression_required_ratio = 0.5");
  EXPECT_EQ(of(set(pool_opts_t::COMPRESSION_MAX_BLOB_SIZE, int64_t(65536))), "compression_max_blob_size = 65536");
  EXPECT_EQ(of(set(pool_opts_t::COMPRESSION_MIN_BLOB_SIZE, int64_t(4096))), "compression_min_blob_size = 4096");
  EXPECT_EQ(of(alg, mode("force")), "compression_mode = force, compression_algorithm = zstd");
  EXPECT_EQ(of(alg, mode("none")), "");  // it is off: what it would be does not matter
  const auto no_alg = set(pool_opts_t::COMPRESSION_ALGORITHM, std::string("none"));
  EXPECT_EQ(of(no_alg), "");
  EXPECT_EQ(of(no_alg, mode("force")), "");
  EXPECT_EQ(of(set(pool_opts_t::CSUM_TYPE, int64_t(1)), set(pool_opts_t::SCRUB_MIN_INTERVAL, 5.0)), "");
}

TEST(OwnCompression, OnlyThoseThatAreSet) {
  auto& conf = g_ceph_context->_conf;
  EXPECT_EQ(own_compression(g_ceph_context), Own());
  conf.set_val_or_die("bluestore_compression_mode", "none");  // as it is by itself
  EXPECT_EQ(own_compression(g_ceph_context), Own());
  for (std::string name : {"min_blob_size", "min_blob_size_hdd", "min_blob_size_ssd", "max_blob_size",
                           "max_blob_size_hdd", "max_blob_size_ssd"}) {
    name = "bluestore_compression_" + name;
    const std::string usual = *conf.get_val_default(name);
    conf.set_val_or_die(name, "8192");
    EXPECT_EQ(own_compression(g_ceph_context), Own()) << name;  // the mode is none: nobody asks for it
    conf.set_val_or_die("bluestore_compression_mode", "force");
    EXPECT_EQ(own_compression(g_ceph_context), (Own{{"bluestore_compression_mode", "force"}, {name, "8192"}}));
    conf.set_val_or_die("bluestore_compression_mode", "none");
    conf.set_val_or_die(name, usual);
  }
  conf.set_val_or_die("bluestore_compression_algorithm", "lz4");
  conf.set_val_or_die("bluestore_compression_required_ratio", "0.5");
  EXPECT_EQ(own_compression(g_ceph_context), Own());
  conf.set_val_or_die("bluestore_compression_mode", "aggressive");
  conf.set_val_or_die("bluestore_compression_algorithm", "lz4");
  conf.set_val_or_die("bluestore_compression_required_ratio", "0.5");
  const Own own = own_compression(g_ceph_context);
  EXPECT_EQ(own.size(), 3u);
  EXPECT_EQ(own[0], std::make_pair(std::string("bluestore_compression_mode"), std::string("aggressive")));
  conf.set_val_or_die("bluestore_compression_algorithm", "");  // no compression
  EXPECT_EQ(own_compression(g_ceph_context), Own());
  for (auto& [n, v] : own) conf.set_val_or_die(n, *conf.get_val_default(n));
  EXPECT_EQ(own_compression(g_ceph_context), Own());
}

// Set, changed and taken away while the OSDs run: a line each time, not with each map.
TEST_F(CompressionTest, OncePerSetting) {
  CompressionNotice n[3];
  auto all = [&] {
    std::string s;
    for (int o = 0; o < 3; ++o) s += (o ? ", " : "") + look(n[o], o, {a});
    return s;
  };
  EXPECT_EQ(all(), "0/0, 0/0, 0/0");
  mode("aggressive");
  EXPECT_EQ(all(), "0/1 warns, 1/0 warns, 1/0 warns");  // one tells the cluster log
  EXPECT_EQ(last.health, "pool '" + name + "' has compression_mode = aggressive, but nvosd does not compress: its data is "
            "stored uncompressed. To end this: ceph osd pool set " + name + " compression_mode none");
  EXPECT_EQ(last.log[0], last.health);
  for (int i = 0; i < 3; ++i) {
    change([](OSDMap::Incremental&) {});
    EXPECT_EQ(all(), "0/0 warns, 0/0 warns, 0/0 warns");
  }
  first(1);  // another primary: it has been said
  EXPECT_EQ(all(), "0/0 warns, 0/0 warns, 0/0 warns");
  mode("force");
  EXPECT_EQ(all(), "1/0 warns, 0/1 warns, 1/0 warns");
  mode("none");
  EXPECT_EQ(all(), "0/0, 0/0, 0/0");
  mode("force");  // again
  EXPECT_EQ(all(), "1/0 warns, 0/1 warns, 1/0 warns");
  unset(pool_opts_t::COMPRESSION_MODE);
  EXPECT_EQ(all(), "0/0, 0/0, 0/0");
  set(a, pool_opts_t::COMPRESSION_ALGORITHM, std::string("snappy"));
  EXPECT_EQ(all(), "1/0 warns, 0/1 warns, 1/0 warns");
  change([&](OSDMap::Incremental& i) { i.old_pools.insert(a); });
  EXPECT_EQ(all(), "0/0, 0/0, 0/0");
}

// Set before the OSD started, and no PG of the pool here, or only later.
TEST_F(CompressionTest, AtTheStart) {
  mode("passive");
  CompressionNotice primary, other;
  EXPECT_EQ(look(primary, 0, {a}), "0/1 warns");
  EXPECT_EQ(look(primary, 0, {a}), "0/0 warns");
  EXPECT_EQ(look(other, 2, {}), "0/0");
  EXPECT_EQ(look(other, 2, {a}), "1/0 warns");
  EXPECT_EQ(look(other, 2, {}), "0/0");  // its PGs went, and came back
  EXPECT_EQ(look(other, 2, {a}), "0/0 warns");
  // The cluster log hears of it also from an OSD whose PGs are not there yet.
  CompressionNotice early;
  EXPECT_EQ(look(early, 0, {}), "0/1");
  EXPECT_EQ(look(early, 0, {a}), "0/0 warns");
}

// Nobody serves the first PG when it is set: told once somebody does.
TEST_F(CompressionTest, NoPrimary) {
  CompressionNotice n;
  EXPECT_EQ(look(n, 0, {a}), "0/0");
  const auto up = [&](bool u) {
    change([&](OSDMap::Incremental& i) {
      for (int o = 0; o < 3; ++o)
        if (u) {
          i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = map.get_addrs(o);
        } else {
          i.new_state[o] = CEPH_OSD_UP;
          i.new_pg_temp[pg_t(0, a)].clear();  // (as the monitors do)
          i.new_primary_temp[pg_t(0, a)] = -1;
        }
    });
  };
  mode("force");
  up(false);
  EXPECT_EQ(look(n, 0, {a}), "1/0 warns");
  EXPECT_EQ(look(n, 0, {a}), "0/0 warns");
  mode("passive");  // changed meanwhile
  EXPECT_EQ(look(n, 0, {a}), "1/0 warns");
  EXPECT_NE(last.log[0].find("compression_mode = passive"), std::string::npos);
  EXPECT_EQ(look(n, 0, {a}), "0/0 warns");
  up(true);
  first(0);
  EXPECT_EQ(look(n, 0, {a}), "0/1 warns");
  EXPECT_EQ(look(n, 0, {a}), "0/0 warns");
}

TEST_F(CompressionTest, SeveralPools) {
  CompressionNotice n;
  const int64_t b = another("b"), c = another("c");
  look(n, 0, {a, b, c});
  mode("force");
  set(c, pool_opts_t::COMPRESSION_MODE, std::string("passive"));
  look(n, 0, {a, b, c});
  EXPECT_EQ(last.log.size() + last.cluster_log.size(), 2u);
  EXPECT_NE(last.health.find("pool '" + name + "' has compression_mode = force"), std::string::npos);
  EXPECT_NE(last.health.find("; pool 'c' has compression_mode = passive"), std::string::npos);
  EXPECT_EQ(last.health.find("pool 'b'"), std::string::npos);
  mode("none");
  EXPECT_EQ(look(n, 0, {a, b, c}), "0/0 warns");
  EXPECT_EQ(last.health.find("pool 'c'"), 0u);
  // Very many: the warning stays short.
  std::set<int64_t> all{a, b, c};
  for (int i = 0; i < 11; ++i) {
    const int64_t id = another("p" + std::to_string(i));
    set(id, pool_opts_t::COMPRESSION_MODE, std::string("force"));
    all.insert(id);
  }
  look(n, 0, all);
  EXPECT_EQ(last.log.size() + last.cluster_log.size(), 11u);
  EXPECT_TRUE(last.health.ends_with("; and 2 more pools")) << last.health;
}

TEST_F(CompressionTest, TheOsdsOwn) {
  CompressionNotice n;
  const Own own{{"bluestore_compression_mode", "aggressive"}, {"bluestore_compression_algorithm", "lz4"}};
  EXPECT_EQ(look(n, 0, {a}, own), "1/0 warns");
  EXPECT_EQ(last.health, "has bluestore_compression_mode = aggressive, bluestore_compression_algorithm = lz4, but nvosd does "
            "not compress: all data is stored uncompressed. To end this take it out of ceph.conf or `ceph config` "
            "(bluestore_compression_mode, bluestore_compression_algorithm)");
  EXPECT_EQ(look(n, 0, {a}, own), "0/0 warns");
  mode("force");  // and a pool
  EXPECT_EQ(look(n, 0, {a}, own), "0/1 warns");
  EXPECT_NE(last.health.find("compression_mode none; has bluestore_compression_mode"), std::string::npos);
  EXPECT_EQ(look(n, 0, {a}, {own[0]}), "1/0 warns");
  mode("none");
  EXPECT_EQ(look(n, 0, {a}), "0/0");
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<const char*> args;
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
