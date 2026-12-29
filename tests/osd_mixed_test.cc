// Which messages about a PG nvosd exchanges with other kinds of OSD
// (src/osd/mixed_pg.h).
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDPGInfo2.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGQuery2.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDRepOp.h"
#include "osd/mixed_pg.h"

using namespace nvosd::osd;

namespace {

// osd.0-2 are nvosd, osd.3-5 ceph-osd, osd.6 was never up.
class MixedTest : public ::testing::Test {
 protected:
  MixedTest() {
    fsid.generate_random();
    map.build_simple_with_pool(cct.get(), 1, fsid, 7, 3, 3);
    pool = map.get_pools().begin()->first;
    pg = pg_t(0, pool);
    apply([&](OSDMap::Incremental& i) {
      for (int o = 0; o < 6; ++o) {
        auto at = [&](int port) {
          entity_addr_t a;
          a.parse("v2:127.0.0.1:" + std::to_string(port) + "/" + std::to_string(o + 1));
          return entity_addrvec_t(a);
        };
        bool ours = o < 3;
        i.new_up_client[o] = at(6800 + o * 4);
        i.new_up_cluster[o] = at(6800 + o * 4 + (ours ? 0 : 1));
        i.new_hb_back_up[o] = at(6800 + o * 4 + (ours ? 0 : 2));
        i.new_hb_front_up[o] = at(6800 + o * 4 + (ours ? 0 : 3));
        i.new_weight[o] = CEPH_OSD_IN;
      }
    });
  }
  template <class F>
  void apply(F&& f) {
    OSDMap::Incremental i(map.get_epoch() + 1);
    i.fsid = fsid;
    f(i);
    ASSERT_EQ(map.apply_incremental(i), 0);
  }
  using V = std::vector<int>;
  void place(V up, V acting = {}) {
    apply([&](OSDMap::Incremental& i) {
      i.new_pg_upmap[pg] = mempool::osdmap::vector<int>(up.begin(), up.end());
      i.new_pg_temp[pg] = mempool::osdmap::vector<int>(acting.begin(), acting.end());
    });
    V u, a;
    map.pg_to_up_acting_osds(pg, u, a);
    ASSERT_EQ(u, up);
    ASSERT_EQ(a, acting.empty() ? up : acting);
  }
  pg_info_t info(unsigned version) {
    pg_info_t i{spg_t(pg)};
    i.history.epoch_created = 1;
    if (version) i.last_update = eversion_t(2, version);
    return i;
  }
  ceph::ref_t<Message> notify(unsigned version) {
    return ceph::make_message<MOSDPGNotify2>(
        spg_t(pg), pg_notify_t(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, 1, 1, info(version),
                               PastIntervals(), PG_FEATURE_CLASSIC_ALL));
  }
  ceph::ref_t<Message> log(unsigned version) {
    return ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, 1,
                                         info(version), 1);
  }
  ceph::ref_t<Message> query() {
    return ceph::make_message<MOSDPGQuery2>(
        spg_t(pg), pg_query_t(pg_query_t::INFO, shard_id_t::NO_SHARD, shard_id_t::NO_SHARD,
                              pg_history_t(), 1));
  }
  // Messages that carry or change data, or presume a shared PG.
  std::vector<ceph::ref_t<Message>> data() {
    auto push = ceph::make_message<MOSDPGPush>();
    auto pull = ceph::make_message<MOSDPGPull>();
    auto rep = ceph::make_message<MOSDRepOp>();
    auto lost = ceph::make_message<MOSDPGUpdateLogMissing>();
    auto known = ceph::make_message<MOSDPGUpdateLogMissingReply>();
    push->pgid = pull->pgid = rep->pgid = lost->pgid = known->pgid = spg_t(pg);
    return {push, pull, rep, lost, known,
            ceph::make_message<MOSDPGInfo2>(spg_t(pg), info(5), 1, 1, std::nullopt, std::nullopt)};
  }

  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  uuid_d fsid;
  OSDMap map;
  int64_t pool = 0;
  pg_t pg;
};

TEST_F(MixedTest, KindOfOsd) {
  for (int o = 0; o < 3; ++o) EXPECT_TRUE(is_nvosd(map, o)) << o;
  for (int o = 3; o < 6; ++o) EXPECT_FALSE(is_nvosd(map, o)) << o;
  EXPECT_FALSE(is_nvosd(map, 99));
  // Down: still what it was, while messages from it may be on their way.
  apply([](OSDMap::Incremental& i) { i.new_state[3] = CEPH_OSD_UP; });
  EXPECT_FALSE(is_nvosd(map, 3));
}

TEST_F(MixedTest, MixedByUpOrActing) {
  place({0, 1, 2});
  EXPECT_FALSE(is_mixed(map, pg));
  place({3, 4, 5});
  EXPECT_FALSE(is_mixed(map, pg));
  place({0, 1, 3});
  EXPECT_TRUE(is_mixed(map, pg));
  place({3, 0});
  EXPECT_TRUE(is_mixed(map, pg));
  place({3, 4, 5}, {0, 1, 2});  // up on one kind, acting on the other
  EXPECT_TRUE(is_mixed(map, pg));
  place({0});
  EXPECT_FALSE(is_mixed(map, pg));
  EXPECT_FALSE(is_mixed(map, pg_t(0, pool + 100)));  // a pool that is gone
}

TEST_F(MixedTest, NvosdPeersExchangeEverything) {
  for (auto& up : {V{0, 1, 2}, V{0, 1, 3}}) {
    place(up);
    for (auto& m : data()) EXPECT_TRUE(may_exchange(map, 1, *m)) << *m;
    EXPECT_TRUE(may_exchange(map, 1, *notify(5)));
    EXPECT_TRUE(may_exchange(map, 1, *query()));
  }
}

TEST_F(MixedTest, NothingAboutAMixedPg) {
  for (auto& up : {V{0, 1, 3}, V{3, 0, 1}}) {
    place(up);
    for (auto& m : data()) EXPECT_FALSE(may_exchange(map, 3, *m)) << *m;
    for (auto& m : {notify(0), notify(5), log(0), log(5), query()})
      EXPECT_FALSE(may_exchange(map, 3, *m)) << *m;
  }
}

// The PG moved as a whole, from us or to us.
TEST_F(MixedTest, OnlyNothingToTellAcrossAMove) {
  for (auto& up : {V{3, 4, 5}, V{0, 1, 2}}) {
    place(up);
    EXPECT_TRUE(may_exchange(map, 3, *query()));
    EXPECT_TRUE(may_exchange(map, 3, *notify(0)));
    EXPECT_TRUE(may_exchange(map, 3, *log(0)));
    EXPECT_FALSE(may_exchange(map, 3, *notify(1)));  // a single write counts
    EXPECT_FALSE(may_exchange(map, 3, *log(1)));
    for (auto& m : data()) EXPECT_FALSE(may_exchange(map, 3, *m)) << *m;
  }
}

TEST_F(MixedTest, MessagesAboutNoPgPass) {
  place({0, 1, 3});
  EXPECT_TRUE(may_exchange(map, 3, *ceph::make_message<MOSDPing>()));
  spg_t p;
  EXPECT_FALSE(pg_of(*ceph::make_message<MOSDPGRemove>(), &p));  // checked per PG in osd.cc
}

// The check is made for every message, so also with maps that say little.
TEST_F(MixedTest, UnknownPeerAndDeletedPool) {
  place({0, 1, 2});
  EXPECT_TRUE(may_exchange(map, 99, *notify(5)));
  pg = pg_t(0, pool + 100);
  EXPECT_FALSE(may_exchange(map, 3, *notify(5)));
  EXPECT_TRUE(may_exchange(map, 3, *notify(0)));
}

}  // namespace
