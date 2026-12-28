// Heartbeats and failure reports (src/osd/peers.cc), with a stand-in monitor
// session (tests/fake) and the time given to each round.
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/config.h"
#include "messages/MOSDFailure.h"
#include "osd/mon_session.h"
#include "osd/peers.h"

using namespace nvosd;
using namespace std::chrono_literals;

namespace {

constexpr int kOsds = 30;  // more than osd_heartbeat_min_peers: not everyone pings everyone
constexpr int kX = 20;     // the OSD each test is about

class HeartbeatTest : public ::testing::Test {
 protected:
  HeartbeatTest() {
    mon.id.generate_random();
    map = std::make_shared<OSDMap>();
    map->build_simple(cct.get(), 1, mon.id, kOsds);
    apply([](OSDMap::Incremental& i) {
      for (int o = 0; o < kOsds; ++o) {
        entity_addr_t a;
        a.parse("v2:127.0.0.1:1/" + std::to_string(o + 1));  // nothing listens there
        entity_addrvec_t v(a);
        i.new_up_client[o] = i.new_up_cluster[o] = v;
        i.new_hb_back_up[o] = i.new_hb_front_up[o] = v;
      }
    });
    server.emplace(cct.get(), nullptr, entity_name_t::OSD(0), map->get_addrs(0), nullptr);
    peers.emplace(cct.get(), 0, *server, reactor, mon, stamps);
    peers->on_map(map, 1);
    for (int o = 10; o <= 22; ++o) targets.insert(o);
    peers->set_hb_peers(1, targets);
  }

  template <class F>
  void apply(F&& f) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*map);
    OSDMap::Incremental i(map->get_epoch() + 1);
    i.fsid = mon.id;
    f(i);
    ASSERT_EQ(next->apply_incremental(i), 0);
    map = next;
  }
  void reply(int osd) {
    auto m = ceph::make_message<MOSDPing>(mon.id, map->get_epoch(), MOSDPing::PING_REPLY, utime_t(),
                                          ceph::signedspan{}, ceph::signedspan{}, 1, 0, std::nullopt);
    m->set_src(entity_name_t::OSD(osd));
    peers->handle_ping(nullptr, m, now);
  }
  // n rounds, osd_heartbeat_interval apart; the peers we ping answer, except
  // the silent ones.
  void rounds(int n, std::set<int> silent = {}) {
    while (n--) {
      now += std::chrono::seconds(cct->_conf->osd_heartbeat_interval);
      peers->heartbeat_round(now);
      for (int o : targets)
        if (!silent.count(o)) reply(o);
    }
  }
  int past_grace() const {
    return cct->_conf->osd_heartbeat_grace / cct->_conf->osd_heartbeat_interval + 2;
  }
  void drop(int o) { targets.erase(o); peers->set_hb_peers(1, targets); }
  void add(int o) { targets.insert(o); peers->set_hb_peers(1, targets); }
  // Reports sent since the last call: +osd for a failure, -osd for a report
  // taken back.
  std::vector<int> reports() {
    std::vector<int> out;
    for (auto& m : mon.sent) {
      auto& f = static_cast<MOSDFailure&>(*m);
      out.push_back(f.if_osd_failed() ? f.get_target_osd() : -f.get_target_osd());
    }
    mon.sent.clear();
    return out;
  }
  using V = std::vector<int>;

  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  rt::Reactor reactor{rt::ReactorOptions{}};
  osd::MonSession mon;
  osd::HbStamps stamps;
  std::shared_ptr<OSDMap> map;
  std::optional<net::Msgr2Server> server;
  std::optional<osd::Peers> peers;
  std::set<int> targets;
  rt::Clock::time_point now = rt::Clock::now();
};

// Our disk hangs (osd/health.h): a ping gets no answer, but counts for the sender's
// times; ours go on, and nobody is reported for it.
TEST_F(HeartbeatTest, UnfitWeDoNotAnswerButStillPing) {
  bool fit = true;
  peers->healthy = [&] { return fit; };
  rounds(2);
  fit = false;
  auto ping = ceph::make_message<MOSDPing>(mon.id, map->get_epoch(), MOSDPing::PING, utime_t(), ceph::signedspan{},
                                           ceph::signedspan{}, 7, 0, std::nullopt);
  ping->set_src(entity_name_t::OSD(kX));
  peers->handle_ping(nullptr, ping, now);  // (an answer would need the connection)
  EXPECT_EQ(peers->stats().pings_unanswered, 1u);
  EXPECT_EQ(stamps.get(kX)->up_from, 7u);
  rounds(past_grace());
  EXPECT_EQ(reports(), std::vector<int>{});
}

TEST_F(HeartbeatTest, SilentPeerIsReportedOnceAndTakenBack) {
  rounds(3);
  EXPECT_EQ(reports(), V{});
  rounds(past_grace() + 5, {kX});
  EXPECT_EQ(reports(), V{kX});
  rounds(1);  // answers again
  EXPECT_EQ(reports(), V{-kX});
}

// The session with the monitors was lost, and maybe the report in it. One that answers
// before the next round is taken back all the same: the report may have got there.
TEST_F(HeartbeatTest, ReportedAgainInANewSession) {
  rounds(3);
  peers->report_again();
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{kX});
  peers->report_again();
  peers->report_again();
  rounds(5, {kX});
  EXPECT_EQ(reports(), V{kX});
  peers->report_again();
  reply(kX);
  EXPECT_EQ(reports(), V{-kX});
  rounds(3);
  EXPECT_EQ(reports(), V{});
}

TEST_F(HeartbeatTest, PeerThatNeverAnsweredIsReported) {
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{kX});
}

// A remap: osd.20 shares no PG with us any more. It is up, and only silent
// because we do not ping it.
TEST_F(HeartbeatTest, FormerPeerIsNotReported) {
  rounds(3);
  drop(kX);
  rounds(3 * past_grace());
  EXPECT_EQ(reports(), V{});
}

TEST_F(HeartbeatTest, PeerThatComesBackGetsAWholeGrace) {
  rounds(3);
  drop(kX);
  rounds(2);
  reply(kX);  // late
  rounds(3 * past_grace());
  add(kX);
  rounds(1);
  EXPECT_EQ(reports(), V{});
  rounds(3);
  EXPECT_EQ(reports(), V{});
  rounds(past_grace(), {kX});  // but real silence is still reported
  EXPECT_EQ(reports(), V{kX});
}

TEST_F(HeartbeatTest, LateReplyJustBeforeComingBackDoesNotCount) {
  rounds(3);
  drop(kX);
  rounds(3);
  reply(kX);
  add(kX);
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{kX});
}

TEST_F(HeartbeatTest, ReportOfAFormerPeerIsTakenBackOnce) {
  rounds(3);
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{kX});
  drop(kX);
  rounds(past_grace());
  EXPECT_EQ(reports(), V{-kX});
}

// Down in the map: nothing to take back.
TEST_F(HeartbeatTest, PeerMarkedDownIsForgotten) {
  rounds(3);
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{kX});
  apply([](OSDMap::Incremental& i) { i.new_state[kX] = CEPH_OSD_UP; });  // toggles it
  peers->on_map(map, 1);
  rounds(past_grace(), {kX});
  EXPECT_EQ(reports(), V{});
}

// We were paused: the missing replies are ours.
TEST_F(HeartbeatTest, OurOwnStallReportsNobody) {
  rounds(3);
  now += 10min;
  rounds(1);
  rounds(3);
  EXPECT_EQ(reports(), V{});
}

}  // namespace
