// A pool whose pg_num can change, does, or has: what the OSD says of it, and which merges it refuses.
#include <gtest/gtest.h>

#include "global/global_context.h"
#include "global/global_init.h"
#include "osd/pg_num_notice.h"
#include "osd_map_test.h"

using namespace nvosd::osd;
using Mode = pg_pool_t::pg_autoscale_mode_t;

namespace {

class PgNumTest : public OsdMapTest {
 protected:
  void SetUp() override {
    OsdMapTest::SetUp();
    pool([](pg_pool_t& p) { p.pg_autoscale_mode = Mode::OFF; });
    pgs(8);
  }
  void pool(std::function<void(pg_pool_t&)> f) {
    change([&](OSDMap::Incremental& i) { f(i.new_pools[a] = *map.get_pg_pool(a)); });
  }
  void pgs(unsigned n) {
    pool([n](pg_pool_t& p) {
      p.set_pg_num(n);
      p.set_pgp_num(n);
      p.set_pg_num_target(n);
      p.set_pgp_num_target(n);
    });
  }
  std::string look(PgNumNotice& n, int osd, std::set<int64_t> unsplit = {}) {
    last = n.look(map, osd, {a}, unsplit);
    return std::to_string(last.log.size()) + "/" + std::to_string(last.cluster_log.size()) +
           (last.health.empty() ? "" : " warns");
  }
  bool says(const std::string& s) const { return last.health.find(s) != std::string::npos; }
  PoolNotice::Say last;
};

TEST(Unsplit, BitsOfThePg) {
  auto old = [](unsigned ps, unsigned was, unsigned now) {
    return is_unsplit(pg_t(ps, 1), pg_t(ps, 1).get_split_bits(was), now);
  };
  for (unsigned ps = 0; ps < 8; ++ps) {
    EXPECT_FALSE(old(ps, 8, 8));
    EXPECT_TRUE(old(ps, 8, 16));
    EXPECT_TRUE(old(ps, 8, 64));
    EXPECT_EQ(old(ps, 8, 9), ps == 0);  // only PG 0 is to be split
    EXPECT_FALSE(old(ps, 16, 8));       // fewer
  }
  EXPECT_TRUE(old(0, 1, 2));
  EXPECT_FALSE(old(0, 1, 1));
  EXPECT_FALSE(is_unsplit(pg_t(0, 1), -ENOENT, 16));  // not in the store
  EXPECT_FALSE(is_unsplit(pg_t(9, 1), 4, 8));         // no PG of the pool any more
}

TEST_F(PgNumTest, WhenItCanChange) {
  PgNumNotice n;
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.pg_autoscale_mode = Mode::WARN; });  // the manager only says what it would do
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.pg_autoscale_mode = Mode::ON; });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_EQ(last.health, "the autoscaler may change pg_num of pool '" + name + "', but nvosd does not split or merge PGs yet: "
            "objects could not be reached any more. To end this: ceph osd pool set " + name + " nopgchange true");
  change([](OSDMap::Incremental&) {});
  EXPECT_EQ(look(n, 0), "0/0 warns");
  pool([](pg_pool_t& p) { p.set_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.unset_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  pool([](pg_pool_t& p) { p.pg_autoscale_mode = Mode::OFF; });
  EXPECT_EQ(look(n, 0), "0/0");
}

TEST_F(PgNumTest, Shrinking) {
  PgNumNotice n;
  look(n, 0);
  pool([](pg_pool_t& p) { p.set_pg_num_target(4); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_EQ(last.health, "pool '" + name + "' is to go from pg_num 8 to 4, but nvosd does not merge PGs yet: it refuses. To "
            "end this: ceph osd pool set " + name + " pg_num 8, then ceph osd pool set " + name + " nopgchange true "
            "once `ceph osd pool ls detail` shows no pgp_num_target for it");
  for (int i = 0; i < 3; ++i) {  // each attempt of the manager, and its end: nothing new
    pool([](pg_pool_t& p) { p.set_pg_num_pending(7); });
    EXPECT_EQ(look(n, 0), "0/0 warns");
    pool([](pg_pool_t& p) { p.set_pg_num_pending(8); });
    EXPECT_EQ(look(n, 0), "0/0 warns");
  }
  pool([](pg_pool_t& p) { p.set_pg_num_target(8); });
  EXPECT_EQ(look(n, 0), "0/0");
}

// Set back, but the flag came before the manager had raised pgp_num again: it cannot any more.
TEST_F(PgNumTest, PgpNumStaysBehind) {
  PgNumNotice n;
  look(n, 0);
  pool([](pg_pool_t& p) { p.set_pgp_num(4); });
  EXPECT_EQ(look(n, 0), "0/0");  // on its way
  pool([](pg_pool_t& p) { p.set_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_EQ(last.health, "pgp_num of pool '" + name + "' is 4 and was to be 8, but nopgchange stops the manager: its PGs are "
            "not spread as they should be. To end this: ceph osd pool set " + name + " nopgchange false, and true again "
            "once `ceph osd pool ls detail` shows no pgp_num_target for it");
  EXPECT_EQ(look(n, 0), "0/0 warns");
  pool([](pg_pool_t& p) { p.unset_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.set_pgp_num(7); p.set_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  pool([](pg_pool_t& p) { p.set_pgp_num(8); });
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.set_pgp_num(4); p.set_pgp_num_target(4); });  // somebody wants it so
  EXPECT_EQ(look(n, 0), "0/0");
  pool([](pg_pool_t& p) { p.set_pgp_num(8); });  // to go down, and stopped
  EXPECT_EQ(look(n, 0), "0/1 warns");
}

// The flag also holds a pg_num that is not at its target, and pgp_num's target went with that one: nobody is
// told to take the flag away, as the manager would then go on.
TEST_F(PgNumTest, TheFlagHoldsAnOpenTarget) {
  for (const unsigned target : {4u, 7u, 9u, 16u, 2048u}) {
    pgs(8);
    PgNumNotice n;
    look(n, 0);
    pool([&](pg_pool_t& p) { p.set_pg_num_target(target); p.set_pgp_num_target(target); });
    EXPECT_EQ(look(n, 0), "0/1 warns") << target;
    EXPECT_FALSE(says("nopgchange false")) << last.health;
    for (const unsigned pgp : {8u, 6u}) {  // (6: on its way down when the flag came)
      pool([&](pg_pool_t& p) { p.set_pgp_num(pgp); p.set_flag(pg_pool_t::FLAG_NOPGCHANGE); });
      EXPECT_EQ(look(n, 0), "0/0") << target << " " << pgp << ": " << last.health;
    }
    // As a pool is made with more PGs than the monitors start one with, and the flag from the default.
    PgNumNotice later;
    EXPECT_EQ(look(later, 0), "0/0") << target << ": " << last.health;
    pool([](pg_pool_t& p) { p.unset_flag(pg_pool_t::FLAG_NOPGCHANGE); });
  }
}

TEST_F(PgNumTest, Growing) {
  PgNumNotice n;
  look(n, 0);
  pool([](pg_pool_t& p) { p.set_pg_num_target(16); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_TRUE(says("from pg_num 8 to 16, but nvosd does not split PGs yet. To end this"));
  pgs(12);
  pool([](pg_pool_t& p) { p.set_pg_num_target(16); });
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_TRUE(says("grew to pg_num 12"));
  pgs(16);
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_TRUE(says("grew to pg_num 16, but nvosd does not split PGs yet"));
  EXPECT_TRUE(says("nopgchange true"));
  pool([](pg_pool_t& p) { p.set_pg_num_target(8); });  // that does not help
  EXPECT_EQ(look(n, 0), "0/0 warns");
  EXPECT_TRUE(says("grew to pg_num 16"));
  pool([](pg_pool_t& p) { p.set_flag(pg_pool_t::FLAG_NOPGCHANGE); });  // still bad, but it stays as it is
  EXPECT_EQ(look(n, 0), "0/1 warns");
  EXPECT_TRUE(says("grew to pg_num 16"));
  EXPECT_FALSE(says("nopgchange"));
  // An OSD that starts now has only its PGs to tell by; not one whose pool was made like this.
  PgNumNotice later, other;
  EXPECT_EQ(look(later, 1, {a}), "1/0 warns");
  EXPECT_TRUE(says("grew to pg_num 16"));
  EXPECT_EQ(look(other, 2), "0/0");  // (its target is 8, but nothing can change)
}

// Its PGs moved, and their new primaries started anew: only who kept an old copy knows, and leads none.
TEST_F(PgNumTest, GrewAndMovedAway) {
  pgs(16);
  PgNumNotice primary, kept;
  EXPECT_EQ(look(primary, 0), "0/0");
  auto say = kept.look(map, 1, {}, {a});
  EXPECT_EQ(say.log.size(), 1u);
  EXPECT_NE(say.health.find("pool '" + name + "' grew to pg_num 16"), std::string::npos) << say.health;
  EXPECT_EQ(kept.look(map, 1, {}, {}).health, "");  // a pool it has nothing of
}

TEST_F(PgNumTest, OtherPools) {
  PgNumNotice n;
  look(n, 0);
  const int64_t b = another("b");
  change([&](OSDMap::Incremental& i) { i.new_pools[b] = *map.get_pg_pool(b); i.new_pools[b].set_pg_num(32); });
  look(n, 0);  // (b is not here)
  EXPECT_FALSE(says("pool 'b'"));
  change([&](OSDMap::Incremental& i) { i.old_pools.insert(a); });
  EXPECT_EQ(n.look(map, 0, {a, b}, {a}).health.find("'" + name + "'"), std::string::npos);  // deleted
}

TEST_F(PgNumTest, RefusedMerges) {
  using Pgs = std::vector<pg_t>;
  EXPECT_EQ(merges_to_refuse(map, 0), Pgs());
  pool([](pg_pool_t& p) { p.set_pg_num_target(4); });
  EXPECT_EQ(merges_to_refuse(map, 0), Pgs());  // not tried yet
  pool([](pg_pool_t& p) { p.set_pg_num_pending(7); });
  for (int o = 0; o < 3; ++o) EXPECT_EQ(merges_to_refuse(map, o), Pgs{pg_t(7, a)}) << o;
  EXPECT_EQ(merges_to_refuse(map, 3), Pgs());  // has neither of the two
  auto only = [&](unsigned ps, std::vector<int32_t> osds) {
    change([&](OSDMap::Incremental& i) {
      i.new_pg_temp[pg_t(ps, a)] = mempool::osdmap::vector<int32_t>(osds.begin(), osds.end());
    });
  };
  only(7, {0});
  only(3, {1});  // the one that it would go into
  EXPECT_EQ(merges_to_refuse(map, 0), Pgs{pg_t(7, a)});
  EXPECT_EQ(merges_to_refuse(map, 1), Pgs{pg_t(7, a)});
  EXPECT_EQ(merges_to_refuse(map, 2), Pgs());
  pool([](pg_pool_t& p) { p.set_pg_num_pending(8); });  // the monitors dropped it
  EXPECT_EQ(merges_to_refuse(map, 0), Pgs());
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<const char*> args;
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
