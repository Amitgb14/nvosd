// Fencing (osd/fence.h): which clients the OSD map's blocklist hits, and
// which accepted ops are refused because of it. That Osd asks at the right
// places is checked on a cluster: scripts/fence-check.sh.
#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/ceph_argparse.h"
#include "common/Clock.h"
#include "global/global_init.h"
#include "osd/backoff.h"
#include "osd/fence.h"
#include "osd/held.h"

using namespace nvosd::osd;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;

entity_addr_t addr(const std::string& s) {
  entity_addr_t a;
  EXPECT_TRUE(a.parse(s.c_str())) << s;
  return a;
}
template <typename... S>
entity_addrvec_t addrs(S... s) {
  entity_addrvec_t v;
  (v.v.push_back(addr(s)), ...);
  return v;
}
template <typename... S>
ClientFence client(S... s) {
  return ClientFence(addrs(s...));
}

// Maps, one after the other, as the monitors make them.
struct Maps {
  std::unique_ptr<OSDMap> m = std::make_unique<OSDMap>();
  uuid_d fsid;
  Maps() {
    m->build_simple(g_ctx.get(), 1, fsid, 1);
    next([](auto& i) { i.new_require_osd_release = ceph_release_t::squid; });
  }
  template <typename F>
  const OSDMap& next(F f) {
    OSDMap::Incremental i(m->get_epoch() + 1);
    i.fsid = fsid;
    f(i);
    auto n = std::make_unique<OSDMap>();
    n->deepish_copy_from(*m);
    EXPECT_EQ(n->apply_incremental(i), 0);
    m = std::move(n);
    return *m;
  }
  static entity_addr_t entry(const std::string& s) {
    auto a = addr(s);
    a.set_type(entity_addr_t::TYPE_ANY);
    return a;
  }
  static entity_addr_t range(const std::string& s) {
    entity_addr_t a;
    EXPECT_TRUE(a.parse(s.substr(0, s.find('/')).c_str()));
    a.set_type(entity_addr_t::TYPE_CIDR);
    a.set_nonce(std::stoi(s.substr(s.find('/') + 1)));  // the prefix length
    return a;
  }
  const OSDMap& add(const std::string& s) {
    return next([&](auto& i) { i.new_blocklist[entry(s)] = ceph_clock_now() + utime_t(3600, 0); });
  }
  const OSDMap& rm(const std::string& s) {
    return next([&](auto& i) { i.old_blocklist.push_back(entry(s)); });
  }
  const OSDMap& add_range(const std::string& s) {
    return next([&](auto& i) { i.new_range_blocklist[range(s)] = ceph_clock_now() + utime_t(3600, 0); });
  }
  const OSDMap& rm_range(const std::string& s) {
    return next([&](auto& i) { i.old_range_blocklist.push_back(range(s)); });
  }
  const OSDMap& other() {
    return next([](auto&) {});
  }
};
}  // namespace

TEST(Fence, ByAddressAndNonce) {
  Maps maps;
  // Two clients on a host, or behind one NAT address: only the nonce differs.
  auto a = client("10.0.0.1:0/77"), b = client("10.0.0.1:0/78"), other = client("10.0.0.2:0/77");
  EXPECT_FALSE(a.listed(*maps.m));
  auto& m = maps.add("10.0.0.1:0/77");
  EXPECT_TRUE(a.listed(m));
  EXPECT_FALSE(b.listed(m));
  EXPECT_FALSE(other.listed(m));
}

TEST(Fence, WhicheverProtocolTheClientSpeaks) {
  Maps maps;
  auto& m = maps.add("10.0.0.1:0/77");
  EXPECT_TRUE(client("v1:10.0.0.1:0/77").listed(m));
  EXPECT_TRUE(client("v2:10.0.0.1:0/77").listed(m));
  EXPECT_TRUE(client("any:10.0.0.1:0/77").listed(m));
}

TEST(Fence, ByWholeAddress) {
  Maps maps;
  auto& m = maps.add("10.0.0.1:0/0");
  EXPECT_TRUE(client("10.0.0.1:0/77").listed(m));
  EXPECT_TRUE(client("10.0.0.1:6800/78").listed(m));
  EXPECT_FALSE(client("10.0.0.2:0/77").listed(m));
}

TEST(Fence, ByRange) {
  Maps maps;
  auto& m = maps.add_range("10.0.0.0/30");
  EXPECT_TRUE(client("10.0.0.0:0/1").listed(m));
  EXPECT_TRUE(client("10.0.0.3:0/1").listed(m));
  EXPECT_FALSE(client("10.0.0.4:0/1").listed(m));
  EXPECT_FALSE(client("[2001:db8::1]:0/1").listed(m));
  auto& all = maps.add_range("10.1.0.7/32");
  EXPECT_TRUE(client("10.1.0.7:0/1").listed(all));
  EXPECT_FALSE(client("10.1.0.6:0/1").listed(all));
  auto& six = maps.add_range("2001:db8::/64");
  EXPECT_TRUE(client("[2001:db8::1]:0/1").listed(six));
  EXPECT_FALSE(client("[2001:db8:0:1::1]:0/1").listed(six));
  auto& gone = maps.rm_range("10.0.0.0/30");
  EXPECT_FALSE(client("10.0.0.1:0/1").listed(gone));
}

TEST(Fence, AnyOfSeveralAddresses) {
  Maps maps;
  auto c = client("v2:10.0.0.1:0/77", "v1:192.168.0.1:0/77");
  EXPECT_FALSE(c.listed(*maps.m));
  EXPECT_TRUE(c.listed(maps.add("192.168.0.1:0/77")));
  EXPECT_FALSE(c.listed(maps.rm("192.168.0.1:0/77")));
  EXPECT_TRUE(c.listed(maps.add("10.0.0.1:0/77")));
}

TEST(Fence, WithoutAnAddress) {  // a connection we made; a client with a blank one
  Maps maps;
  maps.add_range("10.0.0.0/8");
  auto& m = maps.add("10.0.0.1:0/0");
  EXPECT_FALSE(client().listed(m));
  entity_addr_t blank;
  blank.set_nonce(5);
  EXPECT_FALSE(ClientFence(entity_addrvec_t(blank)).listed(m));
}

// The answer kept is for one map only: entries come and go, and another core
// may still be at an older map.
TEST(Fence, FollowsTheMap) {
  Maps maps;
  auto c = client("10.0.0.1:0/77");
  std::vector<std::unique_ptr<OSDMap>> all;
  for (int i = 0; i < 3; ++i) {
    maps.add("10.0.0.1:0/77");
    all.push_back(std::make_unique<OSDMap>());
    all.back()->deepish_copy_from(*maps.m);
    maps.rm("10.0.0.1:0/77");
    all.push_back(std::make_unique<OSDMap>());
    all.back()->deepish_copy_from(*maps.m);
  }
  for (int round = 0; round < 3; ++round)
    for (size_t i = 0; i < all.size(); ++i) EXPECT_EQ(c.listed(*all[i]), i % 2 == 0) << i;
  std::vector<std::thread> t;
  std::atomic<int> wrong{0};
  for (size_t n = 0; n < 4; ++n)
    t.emplace_back([&, n] {
      for (int k = 0; k < 100000; ++k) {
        const size_t i = (k / 7 + n) % all.size();
        if (c.listed(*all[i]) != (i % 2 == 0)) ++wrong;
      }
    });
  for (auto& x : t) x.join();
  EXPECT_EQ(wrong, 0);
}

TEST(Fence, AMapWithoutEpochIsLookedUpToo) {  // the kept answer starts as none
  OSDMap m;
  EXPECT_FALSE(client("10.0.0.1:0/77").listed(m));
}

struct AcceptedTest : ::testing::Test {
  Maps maps;
  AcceptedOps ops;
  std::shared_ptr<const ClientFence> a = std::make_shared<ClientFence>(addrs("10.0.0.1:0/77")),
                                     b = std::make_shared<ClientFence>(addrs("10.0.0.1:0/78"));
  epoch_t had = maps.m->get_epoch();  // the core's map
  void on_map(const OSDMap& m) {
    ops.on_map(m, had);
    had = m.get_epoch();
  }
};

TEST_F(AcceptedTest, TheWaitingOpsOfTheClientOnly) {
  const epoch_t e = maps.m->get_epoch();
  auto a1 = ops.add(a, e), a2 = ops.add(a, e - 1), b1 = ops.add(b, e);
  on_map(maps.other());
  EXPECT_FALSE(a1->fenced || a2->fenced || b1->fenced);
  on_map(maps.add("10.0.0.1:0/77"));
  EXPECT_TRUE(a1->fenced && a2->fenced);
  EXPECT_FALSE(b1->fenced);
}

// Its client is told to keep some: those of this connection, and no later ones.
TEST_F(AcceptedTest, ToldToKeep) {
  const epoch_t e = maps.m->get_epoch();
  auto op = [](const char* name) {
    hobject_t o(object_t(name), "", CEPH_NOSNAP, 0, 1, "");
    spg_t pg(pg_t(0, 1));
    return ceph::make_message<MOSDOp>(0, 1, o, pg, 1, 0, 0);
  };
  auto a1 = ops.add(a, e, op("x")), a2 = ops.add(a, e, op("y")), b1 = ops.add(b, e, op("x")),
       bare = ops.add(a, e);
  ops.told_to_keep(a.get(), [](const MOSDOp& o) { return o.get_hobj().oid.name == "x"; });
  auto later = ops.add(a, e, op("x"));
  EXPECT_TRUE(a1->sent_again);
  EXPECT_FALSE(a2->sent_again || b1->sent_again || bare->sent_again || later->sent_again);
  EXPECT_FALSE(a1->stopped());  // it may end
}

// Held for its object, which is missing or being scrubbed, or for its PG
// (held.h): it is marked there, comes out in its place, and still marked.
TEST_F(AcceptedTest, WhileTheyAreHeld) {
  struct Held {
    uint64_t seq;
    std::shared_ptr<AcceptedOp> op;
  };
  const epoch_t e = maps.m->get_epoch();
  HeldOps<int, Held> held;
  held.hold(1, {3, ops.add(b, e)});
  held.hold(1, {1, ops.add(a, e)});
  held.hold(1, {2, ops.add(a, e)});
  held.hold(2, {4, ops.add(a, e)});
  held.hold({5, ops.add(a, e)});
  on_map(maps.add("10.0.0.1:0/77"));
  on_map(maps.rm("10.0.0.1:0/77"));
  std::string got;
  auto add = [&](std::vector<Held> v) {
    for (auto& h : v) got += std::to_string(h.seq) + (h.op->fenced ? "x " : " ");
  };
  add(held.take_all());
  EXPECT_EQ(got, "1x 2x 3 4x 5x ");
  // Those that must wait for the object again, and one that comes now.
  got.clear();
  held.hold(1, {3, ops.add(b, e)});
  held.hold(1, {6, ops.add(a, maps.m->get_epoch())});
  on_map(maps.other());
  add(held.take(1));
  EXPECT_EQ(got, "3 6 ");
  EXPECT_TRUE(ops.empty());
}

// It waited longer than the entry lasted.
TEST_F(AcceptedTest, StayFencedWhenTheEntryIsGone) {
  auto op = ops.add(a, maps.m->get_epoch());
  on_map(maps.add("10.0.0.1:0/77"));
  on_map(maps.rm("10.0.0.1:0/77"));
  EXPECT_TRUE(op->fenced);
  // One that comes now is not.
  auto later = ops.add(a, maps.m->get_epoch());
  on_map(maps.other());
  EXPECT_FALSE(later->fenced);
}

// Our map is behind the client's: it sent the op after its entry was gone.
TEST_F(AcceptedTest, NotForAnEntryTheClientHadPassed) {
  auto op = ops.add(a, maps.m->get_epoch() + 2);
  auto old = ops.add(a, maps.m->get_epoch());
  on_map(maps.add("10.0.0.1:0/77"));
  on_map(maps.rm("10.0.0.1:0/77"));
  EXPECT_FALSE(op->fenced);
  EXPECT_TRUE(old->fenced);
  on_map(maps.add("10.0.0.1:0/77"));
  EXPECT_TRUE(op->fenced);
}

// The map it waits for is the one with the entry.
TEST_F(AcceptedTest, ListedInTheMapItWasSentWith) {
  auto op = ops.add(a, maps.m->get_epoch() + 1);
  on_map(maps.add("10.0.0.1:0/77"));
  EXPECT_TRUE(op->fenced);
}

TEST_F(AcceptedTest, FinishedOpsAreForgotten) {
  EXPECT_TRUE(ops.empty());
  auto op = ops.add(a, 1);
  auto copy = op;  // held, then dispatched again
  op.reset();
  EXPECT_FALSE(ops.empty());
  copy.reset();
  EXPECT_TRUE(ops.empty());
  on_map(maps.add("10.0.0.1:0/77"));
  std::vector<std::shared_ptr<AcceptedOp>> many;
  for (int i = 0; i < 1000; ++i) many.push_back(ops.add(i % 2 ? a : b, 1));
  std::erase_if(many, [n = 0](auto&) mutable { return n++ % 3 == 0; });
  on_map(maps.other());
  for (auto& o : many) EXPECT_EQ(o->fenced, o->client == a);
  many.clear();
  EXPECT_TRUE(ops.empty());
}

// It is done with, but the store and the PG still have its record (#104): it is not taken for one that may still
// run, or its client would be cut off for a gap in the maps that has nothing to do with it.
TEST_F(AcceptedTest, ARecordDoesNotKeepItsOp) {
  int closed = 0;
  auto c = std::make_shared<ClientFence>(addrs("10.0.0.1:0/79"), [&] { ++closed; });
  auto h = std::make_shared<OpHistory>();
  spg_t pgid;
  auto msg = ceph::make_message<MOSDOp>(0, 5, hobject_t(), pgid, had, CEPH_OSD_FLAG_WRITE, 0);
  auto again = ceph::make_message<MOSDOp>(0, 5, hobject_t(), pgid, had, CEPH_OSD_FLAG_WRITE, 0);
  auto op = ops.add(c, had, msg);
  op->track(h, OpEvents::Clock::now(), OpEvents::Clock::now());
  auto commit = LiveOp::commit_track(op->record);
  auto pg = op->record;
  ASSERT_TRUE(commit);
  EXPECT_TRUE(ops.has_another(*again));
  std::vector<KeptOpRef> now;
  ops.in_flight(&now);
  ASSERT_EQ(now.size(), 1u);
  EXPECT_EQ(now[0]->reqid.tid, 5u);
  op.reset();
  EXPECT_TRUE(ops.empty());
  EXPECT_FALSE(ops.has_another(*again));
  EXPECT_EQ(msg->get_nref(), 1);  // nor its message, which counts for the client's budget
  EXPECT_EQ(h->kept(OpEvents::Clock::now()).size(), 1u);
  now.clear();
  ops.in_flight(&now);
  EXPECT_TRUE(now.empty());
  maps.other();
  maps.other();
  on_map(maps.other());
  EXPECT_EQ(closed, 0);
}

TEST_F(AcceptedTest, OpsMayOutliveTheCore) {
  std::shared_ptr<AcceptedOp> op;
  {
    AcceptedOps gone;
    op = gone.add(a, 1);
  }
  op.reset();
}

// The monitors had trimmed maps that we miss: an entry may have come and gone
// in one. The client starts over, with all its ops.
TEST_F(AcceptedTest, AGapInTheMaps) {
  int closed = 0;
  auto c = std::make_shared<ClientFence>(addrs("10.0.0.1:0/79"), [&] { ++closed; });
  auto o1 = ops.add(c, had), o2 = ops.add(c, had), b1 = ops.add(b, had + 3);
  on_map(maps.other());
  EXPECT_FALSE(o1->stopped());
  maps.add("10.0.0.1:0/79");
  on_map(maps.rm("10.0.0.1:0/79"));
  EXPECT_FALSE(o1->fenced);  // not known: it must not be told so
  EXPECT_TRUE(o1->stopped() && o2->stopped());
  EXPECT_EQ(closed, 1);
  // Sent with the map after the gap: nothing in it was missed.
  EXPECT_FALSE(b1->stopped());
  // What the same connection had sent after it stops too: the order is kept.
  EXPECT_TRUE(ops.add(c, had)->stopped());
  auto again = std::make_shared<ClientFence>(addrs("10.0.0.1:0/79"));
  auto o3 = ops.add(again, had);
  on_map(maps.other());
  EXPECT_FALSE(o3->stopped());
}

TEST_F(AcceptedTest, AGapThatTheClientHadPassedInPart) {
  auto just = ops.add(a, had + 3), before = ops.add(b, had + 2);
  maps.other();
  maps.other();
  on_map(maps.other());
  EXPECT_FALSE(just->stopped());   // it knew all but the map that came now
  EXPECT_TRUE(before->stopped());  // sent with a map that we never saw
}

TEST_F(AcceptedTest, AGapAndListedAfterIt) {
  auto op = ops.add(a, had);
  maps.other();
  on_map(maps.add("10.0.0.1:0/77"));
  EXPECT_TRUE(op->fenced);
  EXPECT_FALSE(a->dropped());  // it is told
}

// Closing a connection may end its ops.
TEST_F(AcceptedTest, OpsThatEndWithTheConnection) {
  std::vector<std::shared_ptr<AcceptedOp>> held;
  auto c = std::make_shared<ClientFence>(addrs("10.0.0.1:0/79"), [&] { held.clear(); });
  for (int i = 0; i < 10; ++i) held.push_back(ops.add(c, had));
  maps.other();
  on_map(maps.other());
  EXPECT_TRUE(held.empty() && ops.empty());
}

// A client is told to keep its ops (backoff.h): those held here are dropped, as
// they come again. A fenced one is refused then: the entry can be gone when it
// would come, and the client that took over would not expect its write.
TEST(Fence, HandedBackOpsThatAreFencedAreRefused) {
  struct Held {
    uint64_t seq;
    std::shared_ptr<AcceptedOp> accepted;
  };
  Maps maps;
  AcceptedOps ops;
  auto a = std::make_shared<const ClientFence>(addrs("10.0.0.1:0/77"));
  auto b = std::make_shared<const ClientFence>(addrs("10.0.0.2:0/78"));
  auto on_map = [&](const OSDMap& m) { ops.on_map(m, m.get_epoch() - 1); };
  HeldOps<int, Held> held;
  held.hold({1, ops.add(a, maps.m->get_epoch())});     // for the PG
  held.hold(5, {2, ops.add(a, maps.m->get_epoch())});  // for an object
  held.hold({3, ops.add(b, maps.m->get_epoch())});     // another client's
  on_map(maps.add("10.0.0.1:0/77"));
  on_map(maps.rm("10.0.0.1:0/77"));
  held.hold(5, {4, ops.add(a, maps.m->get_epoch())});  // sent since
  std::vector<uint64_t> refused;
  auto refuse = [&](const Held& o) { refused.push_back(o.seq); };
  hand_back(held, [&](const Held& o) { return o.accepted->client == a; }, refuse);
  std::sort(refused.begin(), refused.end());
  EXPECT_EQ(refused, (std::vector<uint64_t>{1, 2}));
  auto left = held.take_all();
  ASSERT_EQ(left.size(), 1u);
  EXPECT_EQ(left[0].seq, 3u);
  left.clear();
  EXPECT_TRUE(ops.empty());
}

TEST(Fence, MapsThatMayListMore) {
  Maps maps;
  const epoch_t e = maps.m->get_epoch();
  EXPECT_FALSE(may_list_more(maps.other(), e));
  EXPECT_TRUE(may_list_more(maps.add("10.0.0.1:0/77"), e + 1));
  EXPECT_FALSE(may_list_more(maps.other(), e + 2));
  EXPECT_FALSE(may_list_more(maps.rm("10.0.0.1:0/77"), e + 3));
  EXPECT_TRUE(may_list_more(maps.add_range("10.0.0.0/8"), e + 4));
  // Full, after a gap: the entry may have come in one we never saw.
  ceph::bufferlist b;
  maps.other().encode(b, CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED);
  OSDMap full;
  full.decode(b);
  EXPECT_FALSE(full.check_new_blocklist_entries());
  EXPECT_TRUE(may_list_more(full, e + 1));
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"mon_host", "127.0.0.1:1"}, {"log_file", ""}, {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
