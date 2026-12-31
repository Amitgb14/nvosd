// Our client (src/client) against stand-in OSDs on loopback connections: which
// replies complete a write, and how it shuts down. Auth is "none"; there is no
// monitor.
#include <gtest/gtest.h>

#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "auth/KeyRing.h"
#include "auth/none/AuthNoneProtocol.h"
#include "client/client.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "include/rados.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "net/fanout.h"

using namespace nvosd;
using namespace std::chrono_literals;

namespace {
namespace net = nvosd::net;  // (some header has a ::net)
boost::intrusive_ptr<CephContext> g_ctx;
constexpr int kOsds = 4;
constexpr uint32_t kAck = CEPH_OSD_FLAG_ACK, kOndisk = CEPH_OSD_FLAG_ONDISK;

AuthAuthorizer* no_auth(int) {
  auto a = new AuthNoneAuthorizer;
  EntityName n;
  n.from_str("client.x");
  a->build_authorizer(n, 5);
  return a;
}
}  // namespace

namespace nvosd::client {
struct ClientTester {
  static int init(Client& c) {
    std::string err;
    return c.init(&err);
  }
  // The client's side of its OSD connections, counting what it handled.
  static void serve(Client& c, uint64_t* handled) {
    entity_addr_t a;
    a.set_type(entity_addr_t::TYPE_MSGR2);
    a.set_nonce(1);
    c.srv_ = std::make_unique<net::Msgr2Server>(
        g_ctx.get(), nullptr, entity_name_t::CLIENT(5), entity_addrvec_t(a),
        [&c, handled](std::shared_ptr<net::Msgr2Conn> conn, ceph::ref_t<Message> m) {
          c.handle_reply(std::move(conn), std::move(m));
          ++*handled;
        });
    c.srv_->set_authorizer_fn(no_auth);
  }
  static void set_map(Client& c, std::shared_ptr<const OSDMap> m) {
    c.map_ = std::move(m);
    c.have_map_.set();
  }
  // Every unanswered write is sent again now.
  static void resend(Client& c) {
    for (auto& [tid, p] : c.pending_) c.send_op(tid, *p);
  }
  // Every unanswered write was sent long ago.
  static void age(Client& c) {
    for (auto& [tid, p] : c.pending_) p->sent -= std::chrono::seconds(10);
  }
};
}  // namespace nvosd::client

namespace {
using client::Client;
using client::ClientTester;

// Refreshes the map without a monitor, slowly if asked.
struct TestClient : Client {
  using Client::Client;
  int refresh_map(std::string* err) override {
    ++started;
    std::this_thread::sleep_for(delay);
    ++finished;
    *err = "no monitor";
    return -EIO;
  }
  std::chrono::milliseconds delay{0};
  std::atomic<int> started{0}, finished{0};
};

struct FakeOsd {
  FakeOsd(rt::Reactor& r, int id) : listener(r, "127.0.0.1", 0) {
    addr.parse(("v2:127.0.0.1:" + std::to_string(listener.port())).c_str());
    srv = std::make_unique<net::Msgr2Server>(
        g_ctx.get(), &keys, entity_name_t::OSD(id), entity_addrvec_t(addr),
        [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
          conn = c;
          if (m->get_type() == CEPH_MSG_OSD_OP) {
            auto op = ceph::ref_cast<MOSDOp>(m);
            op->finish_decode();
            ops.push_back(op);
          }
          if (m->get_type() == CEPH_MSG_OSD_BACKOFF) acks.push_back(ceph::ref_cast<MOSDBackoff>(m));
        });
    rt::spawn(srv->serve(listener));
  }
  net::TcpListener listener;
  KeyRing keys;
  entity_addr_t addr;
  std::unique_ptr<net::Msgr2Server> srv;
  std::shared_ptr<net::Msgr2Conn> conn;  // the client's
  std::vector<ceph::ref_t<MOSDOp>> ops;
  std::vector<ceph::ref_t<MOSDBackoff>> acks;
};

class ClientTest : public ::testing::Test {
 protected:
  const eversion_t v1{10, 5}, v2{12, 5};

  // f with acting set {0, 1, 2} on every PG, all connected.
  template <typename F>
  void run(F f) {
    g_ctx->_conf.set_val_or_die("osd_crush_chooseleaf_type", "0");
    for (int i = 0; i < kOsds; ++i) osds.push_back(std::make_unique<FakeOsd>(r, i));
    uuid_d fsid;
    fsid.generate_random();
    map = std::make_shared<OSDMap>();
    map->build_simple_with_pool(g_ctx.get(), 1, fsid, kOsds, 0, 0);
    pool = map->get_pools().begin()->first;
    apply({0, 1, 2}, [&](OSDMap::Incremental& i) {
      for (int o = 0; o < kOsds; ++o) {
        i.new_up_client[o] = i.new_up_cluster[o] = entity_addrvec_t(osds[o]->addr);
        i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(osds[o]->addr);
        i.new_weight[o] = CEPH_OSD_IN;
      }
    });
    ClientTester::serve(c, &handled);
    ClientTester::set_map(c, map);
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await c.connect_all();
      co_await until([&] {
        for (auto& o : osds)
          if (!o->conn) return false;
        return true;
      });
      try {
        co_await f();
      } catch (const std::exception& e) {
        ADD_FAILURE() << e.what();
      }
      done = true;
      c.stop();
      r.stop();
    });
    r.run();
    EXPECT_TRUE(done);
  }

  // A new epoch where every PG has this acting set, the first its primary.
  template <typename F>
  void apply(std::vector<int> acting, F&& f) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*map);
    OSDMap::Incremental i(map->get_epoch() + 1);
    i.fsid = map->get_fsid();
    for (unsigned ps = 0; ps < map->get_pg_pool(pool)->get_pg_num(); ++ps) {
      i.new_pg_temp[pg_t(ps, pool)] = mempool::osdmap::vector<int>(acting.begin(), acting.end());
      i.new_primary_temp[pg_t(ps, pool)] = acting[0];
    }
    f(i);
    ASSERT_EQ(next->apply_incremental(i), 0);
    map = next;
  }
  void acting(std::vector<int> a) {
    apply(std::move(a), [](OSDMap::Incremental&) {});
    ClientTester::set_map(c, map);
  }

  template <typename F>
  rt::Task<bool> until(F f, rt::Clock::duration limit = 5s) {
    auto end = rt::Clock::now() + limit;
    while (!f() && rt::Clock::now() < end) co_await r.sleep_for(1ms);
    EXPECT_TRUE(f());
    co_return f();
  }

  // A write; its result shows up in `result`.
  void write(bool fanout = true) {
    result.reset();
    rt::spawn_fn([this, fanout]() -> rt::Task<void> {
      ceph::bufferlist bl;
      bl.append("data");
      result = co_await c.write(pool, "o", 0, bl, fanout);
    });
  }
  // The n-th op that reached an OSD.
  rt::Task<ceph::ref_t<MOSDOp>> op(int osd, size_t n = 1) {
    if (!co_await until([&] { return osds[osd]->ops.size() >= n; }))
      throw std::runtime_error("no op");
    co_return osds[osd]->ops[n - 1];
  }
  // From an OSD; returns once the client has handled it.
  rt::Task<void> reply(int osd, const MOSDOp& to, uint32_t flags, eversion_t v, int res = 0) {
    auto m = ceph::make_message<MOSDOpReply>(&to, res, map->get_epoch(), flags, true);
    m->set_reply_versions(v, 0);
    auto want = handled + 1;
    osds[osd]->conn->send(std::move(m));
    co_await until([&] { return handled >= want; });
    co_await r.yield();
    co_await r.yield();
  }
  // As the OSD sends them (Osd::handle_op, Osd::ack_client).
  rt::Task<void> early(int osd, const MOSDOp& to, eversion_t v) { return reply(osd, to, kAck, v); }
  rt::Task<void> usual(int osd, const MOSDOp& to, eversion_t v, int res = 0) {
    return reply(osd, to, kAck | kOndisk, v, res);
  }
  rt::Task<void> replica_ack(int osd, ceph_tid_t tid, eversion_t v) {
    spg_t none;
    auto req = ceph::make_message<MOSDOp>(0, tid, hobject_t(), none, 1, net::kOpFanout, 0);
    co_await reply(osd, *req, kOndisk, v);
  }

  rt::Reactor r{rt::ReactorOptions{}};
  std::vector<std::unique_ptr<FakeOsd>> osds;
  std::shared_ptr<OSDMap> map;
  int64_t pool = 0;
  uint64_t handled = 0;
  std::optional<int> result;
  TestClient c{g_ctx.get(), r};
};

// Reads into our memory (osd/oob_wire.h): what we ask for, and what we make of the answer.
struct ReadTest : ClientTest {
  void read(bool into = true) {
    got.reset();
    rt::spawn_fn([this, into]() -> rt::Task<void> {
      std::optional<oob::Delivery> d;
      if (into) {
        d.emplace();
        d->token = "a token";
      }
      got = co_await c.read(pool, "o", 4096, 1 << 20, d);
    });
  }
  // As the OSD says it: data in the reply, and res about the transfer (none: it knows nothing of it).
  rt::Task<void> answer(int osd, const MOSDOp& to, const std::string& data, std::vector<oob::Result> res, int r = 0) {
    auto m = ceph::make_message<MOSDOpReply>(&to, r, map->get_epoch(), kAck | kOndisk, true);
    std::vector<OSDOp> ops(1);
    ops[0].outdata.append(data);
    m->claim_ops(ops);
    if (!res.empty()) oob::encode_with(*m, osds[osd]->conn->features(), res);
    const auto want = handled + 1;
    osds[osd]->conn->send(std::move(m));
    co_await until([&] { return handled >= want; });
    co_await r_yield();
  }
  rt::Task<void> r_yield() {
    co_await r.yield();
    co_await r.yield();
  }
  static oob::Result said(uint32_t flags, uint64_t bytes = 0, uint32_t crc = 0) {
    oob::Result x;
    x.flags = flags;
    x.bytes = bytes;
    x.crc32c = crc;
    return x;
  }
  static constexpr uint32_t kLanded = oob::Result::kLanded, kDeclined = oob::Result::kDeclined;
  std::optional<client::ReadReply> got;
};

TEST_F(ReadTest, Answers) {
  run([&]() -> rt::Task<void> {
    struct Case {
      std::string data;
      std::vector<oob::Result> res;
      int r;
      bool landed, settled;
    };
    size_t n = 0;
    for (const Case& x : {Case{"", {said(kLanded, 1 << 20, 7)}, 1 << 20, true, true},
                          {"in the reply", {said(kDeclined)}, 12, false, true},
                          {"in the reply", {said(0)}, 12, false, false},  // some of it may still come
                          {"in the reply", {}, 12, false, true},          // an OSD that knows nothing of it
                          {"", {said(kDeclined)}, 0, false, true}}) {     // at the object's end
      read();
      auto m = co_await op(0, ++n);
      EXPECT_EQ(m->ops.size(), 1u);
      EXPECT_EQ(m->ops[0].op.op, CEPH_OSD_OP_READ);
      EXPECT_EQ(m->ops[0].op.extent.offset, 4096u);
      EXPECT_EQ(m->ops[0].op.extent.length, 1u << 20);
      EXPECT_FALSE(m->get_flags() & CEPH_OSD_FLAG_WRITE);
      const auto d = oob::deliveries_of(*m);
      EXPECT_EQ(d.size(), 1u);
      if (d.size() == 1) {
        EXPECT_EQ(d[0].token, "a token");
      }
      co_await answer(0, *m, x.data, x.res);
      EXPECT_TRUE(got) << n;
      if (!got) co_return;
      EXPECT_EQ(got->r, x.r) << n;
      EXPECT_EQ(got->data.to_str(), x.data) << n;
      EXPECT_EQ(got->landed, x.landed) << n;
      EXPECT_EQ(got->settled, x.settled) << n;
      EXPECT_EQ(got->crc32c, x.landed ? 7u : 0u) << n;
    }
    read();
    auto m = co_await op(0, ++n);
    co_await answer(0, *m, "", {said(kDeclined)}, -ENOENT);
    EXPECT_TRUE(got && got->r == -ENOENT && got->settled);
    read(false);  // without a place for it
    m = co_await op(0, ++n);
    EXPECT_TRUE(oob::deliveries_of(*m).empty());
    co_await answer(0, *m, "data", {});
    EXPECT_TRUE(got && got->r == 4 && got->settled && !got->landed);
    EXPECT_EQ(c.stats().reads, n);
    EXPECT_EQ(c.stats().landed, 1u);
  });
}

// Sent again: the new primary is not asked to write into our memory, as the old one may still do
// so. We know that it is over only if it is the old one's answer that we get.
TEST_F(ReadTest, SentAgain) {
  run([&]() -> rt::Task<void> {
    for (size_t n : {1, 2}) {
      acting({0, 1, 2});
      read();
      auto m = co_await op(0, n);
      acting({1, 0, 2});
      ClientTester::resend(c);
      auto m2 = co_await op(1, n);
      EXPECT_EQ(m2->get_retry_attempt(), 1);
      EXPECT_TRUE(oob::deliveries_of(*m2).empty());
      co_await answer(0, *m, "", {said(kLanded, 1 << 20)});  // no longer the primary's
      EXPECT_FALSE(got);
      co_await answer(1, *m2, "in the reply", {});
      EXPECT_TRUE(got && got->r == 12 && !got->landed && !got->settled);
    }
    // To the same OSD, and the first one's answer comes after all.
    acting({0, 1, 2});
    read();
    auto m = co_await op(0, 3);
    ClientTester::resend(c);
    co_await op(0, 4);
    co_await answer(0, *m, "", {said(kLanded, 1 << 20)});
    EXPECT_TRUE(got && got->landed && got->settled);
  });
}

TEST_F(ClientTest, UsualReplyCompletes) {
  run([&]() -> rt::Task<void> {
    for (bool fanout : {false, true}) {
      write(fanout);
      auto m = co_await op(0, fanout ? 2 : 1);
      EXPECT_EQ(m->get_retry_attempt(), 0);
      EXPECT_FALSE(m->has_flag(CEPH_OSD_FLAG_RETRY));
      EXPECT_EQ(bool(m->get_flags() & net::kOpFanout), fanout);
      EXPECT_FALSE(result);
      co_await usual(0, *m, v1);
      EXPECT_EQ(result, 0);
    }
    write();
    auto m = co_await op(0, 3);
    co_await usual(0, *m, v1, -EAGAIN);  // sent again later
    EXPECT_FALSE(result);
    co_await usual(0, *m, v1, -ENOSPC);
    EXPECT_EQ(result, -ENOSPC);
    EXPECT_EQ(c.stats().usual, 3u);
    EXPECT_EQ(c.stats().fanout, 0u);
  });
}

// The primary and each replica, in any order; twice from one is not two.
TEST_F(ClientTest, FanoutNeedsEveryone) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0, 1);
    co_await early(0, *m, v1);
    co_await replica_ack(1, m->get_tid(), v1);
    co_await replica_ack(1, m->get_tid(), v1);
    co_await replica_ack(3, m->get_tid(), v1);  // not in the acting set
    EXPECT_FALSE(result);
    co_await replica_ack(2, m->get_tid(), v1);
    EXPECT_EQ(result, 0);

    write();
    m = co_await op(0, 2);
    co_await replica_ack(2, m->get_tid(), v1);
    co_await replica_ack(1, m->get_tid(), v1);
    EXPECT_FALSE(result);
    co_await early(0, *m, v1);
    EXPECT_EQ(result, 0);
    EXPECT_EQ(c.stats().fanout, 2u);

    acting({3});  // one copy: the primary's reply is all
    write();
    m = co_await op(3, 1);
    co_await early(3, *m, v1);
    EXPECT_EQ(result, 0);
    co_await usual(3, *m, v1);  // late: no effect
    EXPECT_EQ(c.stats().fanout, 3u);
  });
}

// The ticket's case: osd.1 acked as a replica, and is the primary when the
// ack arrives.
TEST_F(ClientTest, OldReplicaAckFromTheNewPrimaryIsNotTheReply) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0);
    acting({1, 0, 2});
    ClientTester::resend(c);
    auto m2 = co_await op(1);
    EXPECT_EQ(m2->get_tid(), m->get_tid());
    EXPECT_EQ(m2->get_retry_attempt(), 1);
    EXPECT_TRUE(m2->has_flag(CEPH_OSD_FLAG_RETRY));
    co_await replica_ack(1, m->get_tid(), v1);
    EXPECT_FALSE(result);
    // Nor is it the primary's half of a fan-out.
    co_await replica_ack(0, m->get_tid(), v2);
    co_await replica_ack(2, m->get_tid(), v2);
    EXPECT_FALSE(result);
    co_await early(1, *m2, v2);
    EXPECT_EQ(result, 0);
    EXPECT_EQ(c.stats().usual, 0u);
  });
}

// Acks of the first attempt's write do not count for the second's, whether
// they come before or after its own.
TEST_F(ClientTest, AcksOfAnEarlierIntervalDoNotCount) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0);
    acting({1, 0, 2});
    ClientTester::resend(c);
    auto m2 = co_await op(1);
    co_await replica_ack(2, m->get_tid(), v1);
    co_await early(1, *m2, v2);
    co_await replica_ack(0, m->get_tid(), v2);
    EXPECT_FALSE(result);  // osd.2 has only v1
    co_await replica_ack(2, m->get_tid(), v2);
    EXPECT_EQ(result, 0);

    write();  // v2's acks first, then a late v1
    m = co_await op(1, 2);
    acting({0, 1, 2});
    ClientTester::resend(c);
    m2 = co_await op(0, 2);
    co_await replica_ack(2, m->get_tid(), v2);
    co_await replica_ack(2, m->get_tid(), v1);
    co_await replica_ack(1, m->get_tid(), v2);
    EXPECT_FALSE(result);
    co_await early(0, *m2, v2);
    EXPECT_EQ(result, 0);
  });
}

// The primary stays, a replica changes: its reply to the first attempt, late,
// does not complete the second.
TEST_F(ClientTest, EarlyReplyOfAnEarlierAttemptDoesNotCount) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0);
    co_await replica_ack(1, m->get_tid(), v1);
    acting({0, 1});
    ClientTester::resend(c);
    auto m2 = co_await op(0, 2);
    co_await early(0, *m, v1);
    co_await replica_ack(1, m->get_tid(), v1);
    EXPECT_FALSE(result);
    co_await early(0, *m2, v2);
    EXPECT_FALSE(result);
    co_await replica_ack(1, m->get_tid(), v2);
    EXPECT_EQ(result, 0);
  });
}

// The old primary, now a replica: its replies are not a replica's ack.
TEST_F(ClientTest, OldPrimarysRepliesAreNotAcks) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0);
    acting({1, 0});
    ClientTester::resend(c);
    auto m2 = co_await op(1);
    co_await early(1, *m2, v2);
    co_await early(0, *m, v2);
    co_await usual(0, *m, v2);
    EXPECT_FALSE(result);
    co_await replica_ack(0, m->get_tid(), v2);
    EXPECT_EQ(result, 0);
  });
}

// The loop: one refresh at a time, then what is still unanswered goes again.
TEST_F(ClientTest, UnansweredWritesAreSentAgain) {
  run([&]() -> rt::Task<void> {
    write();
    co_await op(0, 1);
    for (int i = 2; i <= 3; ++i) {
      ClientTester::age(c);
      auto m = co_await op(0, i);
      EXPECT_EQ(m->get_retry_attempt(), i - 1);
      EXPECT_EQ(c.started, i - 1);
      EXPECT_EQ(c.finished, i - 1);
    }
    co_await usual(0, *osds[0]->ops.back(), v1);
    EXPECT_EQ(result, 0);
    EXPECT_EQ(c.stats().resends, 2u);
  });
}

// An OSD that keeps no ops of ours (osd/backoff.h) must hear that we know, and
// gets them again when it says so, not two seconds later.
TEST_F(ClientTest, ToldToWait) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0, 1);
    auto tell = [&](uint8_t what) {
      const hobject_t h = m->get_hobj().get_head();
      osds[0]->conn->send(ceph::make_message<MOSDBackoff>(m->get_spg(), 7, what, 42, h, h));
    };
    tell(CEPH_OSD_BACKOFF_OP_BLOCK);
    EXPECT_TRUE(co_await until([&] { return !osds[0]->acks.empty(); }));
    auto& ack = *osds[0]->acks.at(0);
    EXPECT_EQ(ack.op, CEPH_OSD_BACKOFF_OP_ACK_BLOCK);
    EXPECT_EQ(ack.id, 42u);
    EXPECT_EQ(ack.pgid, m->get_spg());
    const auto t = rt::Clock::now();
    tell(CEPH_OSD_BACKOFF_OP_UNBLOCK);
    auto again = co_await op(0, 2);
    EXPECT_LT(rt::Clock::now() - t, 1500ms);
    co_await usual(0, *again, v1);
    EXPECT_EQ(result, 0);
  });
}

// Nothing is sent to a blocked range, or a new write would pass one that the OSD
// dropped; then all of it, in order. Elsewhere, and on a new connection, they go.
TEST_F(ClientTest, NothingIsSentWhileToldToWait) {
  run([&]() -> rt::Task<void> {
    write();
    auto m = co_await op(0, 1);
    const spg_t pg = m->get_spg();
    const hobject_t h = m->get_hobj().get_head();
    auto tell = [&](uint8_t what, uint64_t id, hobject_t begin, hobject_t end) {
      osds[0]->conn->send(ceph::make_message<MOSDBackoff>(pg, 7, what, id, begin, end));
    };
    tell(CEPH_OSD_BACKOFF_OP_BLOCK, 42, h, h);
    tell(CEPH_OSD_BACKOFF_OP_BLOCK, 43, hobject_t(), hobject_t::get_max());
    EXPECT_TRUE(co_await until([&] { return osds[0]->acks.size() == 2; }));
    write();
    ClientTester::resend(c);
    co_await r.sleep_for(50ms);
    EXPECT_EQ(osds[0]->ops.size(), 1u);
    tell(CEPH_OSD_BACKOFF_OP_UNBLOCK, 43, hobject_t(), hobject_t::get_max());
    co_await r.sleep_for(50ms);
    EXPECT_EQ(osds[0]->ops.size(), 1u);  // still told to wait with the object
    tell(CEPH_OSD_BACKOFF_OP_UNBLOCK, 42, h, h);
    EXPECT_TRUE(co_await until([&] { return osds[0]->ops.size() == 3; }));
    EXPECT_EQ(osds[0]->ops[1]->get_tid(), m->get_tid());
    EXPECT_GT(osds[0]->ops[2]->get_tid(), m->get_tid());
    // The OSD forgets it with the connection, and so do we.
    tell(CEPH_OSD_BACKOFF_OP_BLOCK, 44, h, h);
    EXPECT_TRUE(co_await until([&] { return osds[0]->acks.size() == 3; }));
    osds[0]->conn->close();
    co_await r.sleep_for(50ms);
    ClientTester::resend(c);
    EXPECT_TRUE(co_await until([&] { return osds[0]->ops.size() == 5; }));
    ClientTester::resend(c);  // now that it is connected again
    EXPECT_TRUE(co_await until([&] { return osds[0]->ops.size() == 7; }));
  });
}

// The reactor stops while the map is being fetched (nvosd-bench is done):
// shutdown() waits for the thread.
TEST_F(ClientTest, ShutdownWaitsForTheRefreshThread) {
  ASSERT_EQ(ClientTester::init(c), 0);
  c.delay = 500ms;
  run([&]() -> rt::Task<void> {
    write();
    co_await op(0);
    ClientTester::age(c);
    co_await until([&] { return c.started == 1; });
    EXPECT_EQ(c.finished, 0);
  });
  c.shutdown();
  EXPECT_EQ(c.finished, 1);
  c.shutdown();  // no effect
}

TEST_F(ClientTest, ShutdownWithoutARefresh) {
  ASSERT_EQ(ClientTester::init(c), 0);
  run([&]() -> rt::Task<void> { co_return; });
  c.shutdown();
  EXPECT_EQ(c.started, 0);
}

// The real refresh, waiting for an answer from a monitor that never comes:
// shutdown() ends the wait, instead of hanging.
TEST(ClientShutdown, EndsARefreshThatWaitsForTheMonitor) {
  struct RealRefresh : Client {
    using Client::Client;
    int refresh_map(std::string* err) override {
      started = true;
      result = Client::refresh_map(err);
      finished = true;
      return result;
    }
    std::atomic<bool> started{false}, finished{false};
    std::atomic<int> result{0};
  };
  rt::Reactor r{rt::ReactorOptions{}};
  RealRefresh c(g_ctx.get(), r);
  ASSERT_EQ(ClientTester::init(c), 0);
  auto map = std::make_shared<OSDMap>();
  uuid_d fsid;
  map->build_simple_with_pool(g_ctx.get(), 1, fsid, 1, 0, 0);  // its OSD is down
  ClientTester::set_map(c, map);
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await c.wait_for_map();
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await c.write(map->get_pools().begin()->first, "o", 0, {}, true);
    });
    ClientTester::age(c);
    for (int i = 0; i < 5000 && !c.started; ++i) co_await r.sleep_for(1ms);
    co_await r.sleep_for(100ms);
    EXPECT_TRUE(c.started);
    EXPECT_FALSE(c.finished);
    c.stop();
    r.stop();
  });
  r.run();
  auto t0 = std::chrono::steady_clock::now();
  c.shutdown();
  EXPECT_LT(std::chrono::steady_clock::now() - t0, 5s);
  EXPECT_TRUE(c.finished);
  EXPECT_LT(c.result, 0);
}
}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"auth_cluster_required", "none"}, {"auth_service_required", "none"},
      {"auth_client_required", "none"},  {"mon_host", "127.0.0.1:1"},
      {"log_file", ""},                  {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
