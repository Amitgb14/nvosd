// Watch/notify (src/osd/watch.cc) over real loopback connections: what each
// watcher and the notifier get, also when a watcher's connection closes and
// it reconnects. Auth is "none"; no cluster is needed.
#include <gtest/gtest.h>

#include <algorithm>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "auth/KeyRing.h"
#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "messages/MCommand.h"
#include "messages/MWatchNotify.h"
#include "net/msgr2.h"
#include "osd/watch.h"

using namespace nvosd;
using namespace nvosd::osd;
using namespace std::chrono_literals;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;

using ConnRef = std::shared_ptr<net::Msgr2Conn>;
using Missed = std::vector<std::pair<uint64_t, uint64_t>>;  // (client, cookie)

ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 7, 1, ""); }

// One client session: both ends, and the watch messages that arrived.
struct Session {
  ConnRef client, osd;
  std::vector<ceph::ref_t<MWatchNotify>> got;
};

class WatchTest : public ::testing::Test {
 protected:
  static constexpr uint64_t kCookie = 11;
  const hobject_t oid = obj("o");
  const entity_name_t w1 = entity_name_t::CLIENT(101), w2 = entity_name_t::CLIENT(102),
                      notifier = entity_name_t::CLIENT(200);

  WatchTest() : listener(r, "127.0.0.1", 0) {
    addr.parse(("v2:127.0.0.1:" + std::to_string(listener.port())).c_str());
    srv = std::make_unique<net::Msgr2Server>(
        g_ctx.get(), &keys, entity_name_t::OSD(1), entity_addrvec_t(addr),
        [this](ConnRef c, ceph::ref_t<Message> m) {
          if (m->get_type() == MSG_COMMAND) accepted = c;
          if (m->get_type() != CEPH_MSG_WATCH_NOTIFY) return;
          for (auto& s : sessions)
            if (s->client == c) s->got.push_back(ceph::ref_cast<MWatchNotify>(m));
        });
    srv->set_authorizer_fn([](int) -> AuthAuthorizer* {
      auto a = new AuthNoneAuthorizer;
      EntityName n;
      n.from_str("client.x");
      a->build_authorizer(n, 5);
      return a;
    });
  }

  template <typename F>
  void run(F f) {
    rt::spawn(srv->serve(listener));
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      try {
        co_await f();
      } catch (const std::exception& e) {
        ADD_FAILURE() << e.what();
      }
      done = true;
      r.stop();
    });
    r.run();
    EXPECT_TRUE(done);
  }

  // own: the addresses that the client gives as its own (none: the OSD's).
  template <typename... S>
  rt::Task<std::shared_ptr<Session>> session(S... own) {
    entity_addrvec_t v;
    for (std::string o : std::initializer_list<std::string>{own...}) {
      entity_addr_t x;
      EXPECT_TRUE(x.parse(o.c_str())) << o;
      v.v.push_back(x);
    }
    srv->set_myaddrs(v.v.empty() ? entity_addrvec_t(addr) : v);
    auto s = std::make_shared<Session>();
    s->client = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    sessions.push_back(s);
    s->client->start_reading();
    accepted = nullptr;
    s->client->send(ceph::make_message<MCommand>(uuid_d()));
    while (!accepted) co_await r.sleep_for(1ms);
    s->osd = std::exchange(accepted, nullptr);
    co_return s;
  }
  // What the OSD sent so far has arrived.
  rt::Task<void> settle() { co_await r.sleep_for(30ms); }

  void watch(const entity_name_t& who, Session& s, uint64_t cookie = kCookie, uint32_t timeout = 30,
             bool will_ping = true) {
    reg.connect(oid, who, {cookie, timeout, will_ping}, s.osd);
  }
  // The same by a message of w1 whose write is in the PG log.
  void logged(Session& s, int watch_op, uint64_t cookie = kCookie) {
    spg_t pg(pg_t(0, 1));
    auto m = ceph::make_message<MOSDOp>(0, 1, oid, pg, 1, 0, 0);
    m->get_header().src = w1;
    m->ops.resize(1);
    m->ops[0].op.op = CEPH_OSD_OP_WATCH;
    m->ops[0].op.watch.op = watch_op;
    m->ops[0].op.watch.cookie = cookie;
    reg.apply_logged(*m, oid, 30, s.osd);
  }
  uint64_t notify(Session& from, const std::string& payload = "hello", uint32_t timeout = 5) {
    NotifyReq n;
    n.cookie = 77;
    n.notify_id = reg.next_notify_id();
    n.timeout = timeout;
    n.payload = bl(payload);
    reg.notify(oid, notifier, n, 9, from.osd);
    return n.notify_id;
  }
  void ack(const entity_name_t& who, uint64_t id, const std::string& reply = "",
           std::optional<uint64_t> cookie = kCookie) {
    NotifyAck a;
    a.notify_id = id;
    a.watch_cookie = cookie;
    a.reply = bl(reply);
    reg.ack(oid, who, a);
  }
  // The notifies' timers fire.
  void time_out() {
    auto t = std::exchange(timers, {});
    for (auto& f : t) f();
  }
  // A map whose blocklist has these addresses.
  static std::unique_ptr<OSDMap> blocklist(std::vector<entity_addr_t> addrs) {
    auto m = std::make_unique<OSDMap>();
    uuid_d fsid;
    m->build_simple(g_ctx.get(), 1, fsid, 1);
    OSDMap::Incremental i(2);
    for (auto a : addrs) {
      a.set_type(entity_addr_t::TYPE_ANY);
      i.new_blocklist[a] = ceph_clock_now() + utime_t(3600, 0);
    }
    i.fsid = fsid;
    i.new_require_osd_release = ceph_release_t::squid;  // (older ones list other address types)
    EXPECT_EQ(m->apply_incremental(i), 0);
    return m;
  }
  static bool everywhere(const hobject_t&) { return true; }
  size_t watchers(const hobject_t& o) {
    obj_list_watch_response_t l;
    reg.list(o, &l);
    return l.entries.size();
  }
  // The payloads of the notifies a watcher got, in order.
  static std::vector<std::string> payloads(const Session& s) {
    std::vector<std::string> out;
    for (auto& m : s.got)
      if (m->opcode == CEPH_WATCH_EVENT_NOTIFY) out.push_back(m->bl.to_str());
    return out;
  }
  struct Result {
    int rc = 0;
    std::map<std::pair<uint64_t, uint64_t>, std::string> replies;
    Missed missed;
  };
  // What the notifier was told, in order.
  static std::vector<Result> results(const Session& s) {
    std::vector<Result> out;
    for (auto& m : s.got) {
      if (m->opcode != CEPH_WATCH_EVENT_NOTIFY_COMPLETE) continue;
      Result res;
      res.rc = m->return_code;
      std::map<std::pair<uint64_t, uint64_t>, ceph::bufferlist> replies;
      auto data = m->get_data();
      auto p = data.cbegin();
      ceph::decode(replies, p);
      ceph::decode(res.missed, p);
      for (auto& [k, v] : replies) res.replies[k] = v.to_str();
      out.push_back(res);
    }
    return out;
  }
  using V = std::vector<std::string>;

  rt::Reactor r{rt::ReactorOptions{}};
  net::TcpListener listener;
  KeyRing keys;
  entity_addr_t addr;
  std::unique_ptr<net::Msgr2Server> srv;
  std::vector<std::shared_ptr<Session>> sessions;
  ConnRef accepted;
  std::vector<std::function<void()>> timers;
  std::vector<double> delays;
  WatchRegistry reg{[this](double d, std::function<void()> f) {
    delays.push_back(d);
    timers.push_back(std::move(f));
  }};
};

TEST_F(WatchTest, NotifyCompletesWhenAllHaveAcked) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session(), n = co_await session();
    watch(w1, *a);
    watch(w2, *b);
    auto id = notify(*n);
    co_await settle();
    EXPECT_EQ(payloads(*a), V{"hello"});
    EXPECT_EQ(payloads(*b), V{"hello"});
    EXPECT_EQ(delays, std::vector<double>{5});
    ack(w1, id, "one");
    ack(w1, id, "again");  // no effect
    ack(w1, id + 1000);    // no such notify
    co_await settle();
    EXPECT_TRUE(results(*n).empty());
    ack(w2, id, "two");
    co_await settle();
    auto res = results(*n);
    EXPECT_EQ(res.size(), 1u);
    if (res.empty()) co_return;
    EXPECT_EQ(res[0].rc, 0);
    EXPECT_EQ(res[0].replies.size(), 2u);
    EXPECT_EQ((res[0].replies[{101, kCookie}]), "one");
    EXPECT_EQ((res[0].replies[{102, kCookie}]), "two");
    EXPECT_TRUE(res[0].missed.empty());
    time_out();  // done already: nothing more
    co_await settle();
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// What waits for watchers is limited, and is all given back in the end.
TEST_F(WatchTest, WaitingNotifiesAreLimited) {
  constexpr uint64_t kMost = WatchRegistry::kMostBytes;
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    EXPECT_TRUE(reg.room_for(kMost));
    EXPECT_FALSE(reg.room_for(kMost + 1));
    notify(*n, std::string(1000, 'x'));  // nobody watches: done at once
    EXPECT_EQ(reg.notify_bytes(), 0u);
    watch(w1, *a);
    watch(w2, *a);
    auto first = notify(*n, std::string(kMost - 10, 'x'));
    EXPECT_EQ(reg.notify_bytes(), kMost - 10);
    EXPECT_TRUE(reg.room_for(10));
    EXPECT_FALSE(reg.room_for(11));
    ack(w1, first, std::string(11, 'r'));  // no room: as if it had not come
    EXPECT_EQ(reg.notify_bytes(), kMost - 10);
    ack(w1, first, std::string(10, 'r'));
    EXPECT_EQ(reg.notify_bytes(), kMost);
    EXPECT_TRUE(reg.room_for(0));
    ack(w2, first);
    EXPECT_EQ(reg.notify_bytes(), 0u);
    // Timed out, or the PG is another OSD's.
    notify(*n, "12345");
    time_out();
    EXPECT_EQ(reg.notify_bytes(), 0u);
    notify(*n, "12345");
    reg.discard(everywhere);
    EXPECT_EQ(reg.notify_bytes(), 0u);
    watch(w1, *a);
    for (size_t i = 0; i < WatchRegistry::kMostNotifies; ++i) {
      EXPECT_TRUE(reg.room_for(0));
      notify(*n, "");
    }
    EXPECT_FALSE(reg.room_for(0));
    time_out();
    EXPECT_TRUE(reg.room_for(0));
  });
}

TEST_F(WatchTest, NotifyWithoutWatchersCompletesAtOnce) {
  run([&]() -> rt::Task<void> {
    auto n = co_await session();
    notify(*n);
    co_await settle();
    auto res = results(*n);
    EXPECT_EQ(res.size(), 1u);
    EXPECT_TRUE(!res.empty() && res[0].rc == 0 && res[0].missed.empty());
  });
}

// Disconnected when the notify starts: it is waited for, and gets the notify
// when it reconnects.
TEST_F(WatchTest, DisconnectedWatcherGetsTheNotifyOnReconnect) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a);
    a->osd->close();
    auto id = notify(*n);
    co_await settle();
    EXPECT_TRUE(results(*n).empty());  // pending
    auto a2 = co_await session();
    watch(w1, *a2);
    co_await settle();
    EXPECT_EQ(payloads(*a2), V{"hello"});
    if (!a2->got.empty()) {
      EXPECT_EQ(a2->got[0]->cookie, kCookie);
      EXPECT_EQ(a2->got[0]->notify_id, id);
      EXPECT_EQ(a2->got[0]->ver, 9u);
      EXPECT_EQ(a2->got[0]->notifier_gid, 200u);
    }
    ack(w1, id, "late");
    co_await settle();
    auto res = results(*n);
    EXPECT_EQ(res.size(), 1u);
    if (res.empty()) co_return;
    EXPECT_EQ(res[0].rc, 0);
    EXPECT_EQ((res[0].replies[{101, kCookie}]), "late");
    EXPECT_TRUE(res[0].missed.empty());
  });
}

// The connection breaks after the notify was sent, before the ack: sent
// again, all that are pending, in order, and only what this watcher owes.
TEST_F(WatchTest, PendingNotifiesAreSentAgainInOrder) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session(), n = co_await session();
    watch(w1, *a);
    watch(w2, *b);
    auto acked = notify(*n, "acked");
    notify(*n, "two");
    notify(*n, "three");
    ack(w1, acked);
    reg.connect(obj("other"), w1, {kCookie, 30, true}, b->osd);  // no notify there
    co_await settle();
    a->osd->close();
    auto a2 = co_await session();
    watch(w1, *a2);
    co_await settle();
    EXPECT_EQ(payloads(*a2), (V{"two", "three"}));
    EXPECT_EQ(payloads(*b), (V{"acked", "two", "three"}));  // once each
  });
}

// Another cookie of the same client owes its own acks.
TEST_F(WatchTest, OnlyTheReconnectedCookieIsSentTo) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a, 1);
    watch(w1, *a, 2);
    auto id = notify(*n);
    a->osd->close();
    auto a2 = co_await session();
    watch(w1, *a2, 2);
    co_await settle();
    EXPECT_EQ(payloads(*a2), V{"hello"});
    EXPECT_TRUE(!a2->got.empty() && a2->got[0]->cookie == 2);
    ack(w1, id, "", 2);
    co_await settle();
    EXPECT_TRUE(results(*n).empty());
    ack(w1, id, "", std::nullopt);  // an old client: all its cookies
    co_await settle();
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// A watch op on the connection the watch has: nothing is sent twice.
TEST_F(WatchTest, SameConnectionIsNotSentToAgain) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a);
    notify(*n);
    watch(w1, *a);
    co_await settle();
    EXPECT_EQ(payloads(*a), V{"hello"});
  });
}

// Moved to a new connection while the old one is still open (its end was not
// seen yet).
TEST_F(WatchTest, NewConnectionBeforeTheOldOneCloses) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), a2 = co_await session(), n = co_await session();
    watch(w1, *a);
    auto id = notify(*n);
    watch(w1, *a2);
    a->osd->close();
    co_await settle();
    EXPECT_EQ(payloads(*a2), V{"hello"});
    ack(w1, id);
    co_await settle();
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// It breaks again before the ack, and once more.
TEST_F(WatchTest, EveryReconnectSendsAgain) {
  run([&]() -> rt::Task<void> {
    auto n = co_await session();
    auto a = co_await session();
    watch(w1, *a);
    auto id = notify(*n);
    for (int i = 0; i < 3; ++i) {
      a->osd->close();
      a = co_await session();
      watch(w1, *a);
      co_await settle();
      EXPECT_EQ(payloads(*a), V{"hello"});
    }
    ack(w1, id);
    a->osd->close();
    a = co_await session();
    watch(w1, *a);  // acked: no more
    co_await settle();
    EXPECT_TRUE(a->got.empty());
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// It never comes back: reported as missed, once; a reconnect after that gets
// nothing. One that acked and then went away has not missed anything.
TEST_F(WatchTest, TimeoutReportsWhoIsMissing) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session(), n = co_await session();
    watch(w1, *a);
    watch(w2, *b);
    a->osd->close();
    auto id = notify(*n);
    ack(w2, id, "two");
    b->osd->close();
    time_out();
    co_await settle();
    auto res = results(*n);
    EXPECT_EQ(res.size(), 1u);
    if (res.empty()) co_return;
    EXPECT_EQ(res[0].rc, -ETIMEDOUT);
    EXPECT_EQ(res[0].replies.size(), 1u);
    EXPECT_EQ(res[0].missed, (Missed{{101, kCookie}}));
    auto a2 = co_await session();
    watch(w1, *a2);
    ack(w1, id, "too late");
    co_await settle();
    EXPECT_TRUE(a2->got.empty());
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// The watch ends (unwatch, its timeout, the object's removal): the notify
// does not wait for it any more.
TEST_F(WatchTest, NotifyEndsWithTheLastWatch) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    size_t want = 0;
    for (int how = 0; how < 3; ++how) {
      auto s = co_await session();
      watch(w1, *s, kCookie, how == 1 ? 1 : 30);
      s->osd->close();
      notify(*n);
      co_await settle();
      EXPECT_EQ(results(*n).size(), want) << how;
      if (how == 0) reg.unwatch(oid, w1, kCookie);
      if (how == 1) {
        reg.sweep();  // not yet
        co_await settle();
        EXPECT_EQ(results(*n).size(), want);
        co_await r.sleep_for(1050ms);
        reg.sweep();
      }
      if (how == 2) reg.object_removed(oid);
      co_await settle();
      auto res = results(*n);
      EXPECT_EQ(res.size(), ++want) << how;
      EXPECT_TRUE(!res.empty() && res.back().rc == 0 && res.back().missed.empty()) << how;
    }
  });
}

// No ping for longer than its timeout: as in Ceph, a notify does not wait for
// it, and its next ping is told to reconnect.
TEST_F(WatchTest, WatcherPastItsTimeoutIsNotWaitedFor) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session(), n = co_await session();
    watch(w1, *a, kCookie, 1);
    watch(w2, *b, kCookie, 1, false);  // never pings: alive while connected
    co_await r.sleep_for(1050ms);
    auto id = notify(*n);
    ack(w2, id);
    co_await settle();
    EXPECT_TRUE(a->got.empty());
    EXPECT_EQ(payloads(*b), V{"hello"});
    EXPECT_EQ(results(*n).size(), 1u);
    ceph_osd_op op{};
    op.watch.cookie = kCookie;
    op.watch.op = CEPH_OSD_WATCH_OP_PING;
    EXPECT_EQ(reg.check(oid, w1, op), -ETIMEDOUT);
    op.watch.op = CEPH_OSD_WATCH_OP_RECONNECT;
    EXPECT_EQ(reg.check(oid, w1, op), 0);
    watch(w1, *a, kCookie, 1);
    op.watch.op = CEPH_OSD_WATCH_OP_PING;
    EXPECT_EQ(reg.check(oid, w1, op), 0);
  });
}

// The notifier went away: the watchers are still told, and nothing is left.
TEST_F(WatchTest, NotifierGone) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a);
    a->osd->close();
    auto id = notify(*n);
    n->osd->close();
    auto a2 = co_await session();
    watch(w1, *a2);
    co_await settle();
    EXPECT_EQ(payloads(*a2), V{"hello"});
    ack(w1, id);
    time_out();
    co_await settle();
    EXPECT_TRUE(results(*n).empty());
  });
}
// A client that was told to keep its ops keeps its pings, too: it counts as heard
// of, but only while it is connected, and has its timeout after that.
TEST_F(WatchTest, ToldToWaitIsHeardOf) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session();
    watch(w1, *a, kCookie, 1);
    watch(w2, *b, kCookie, 1);
    auto told = [&](const net::Msgr2Conn& c, const hobject_t& o) { return &c == a->osd.get() && o == oid; };
    for (int i = 0; i < 3; ++i) {
      co_await r.sleep_for(600ms);
      reg.sweep(told);
    }
    EXPECT_EQ(watchers(oid), 1u);  // not the other one
    co_await r.sleep_for(600ms);
    reg.sweep();
    EXPECT_EQ(watchers(oid), 1u);
    a->osd->close();
    co_await r.sleep_for(600ms);
    reg.sweep(told);
    EXPECT_EQ(watchers(oid), 0u);
  });
}

// Only by the connection that the watch is on, the newest: not by an older one
// that still looks open, and was told to wait when it was the client's.
TEST_F(WatchTest, ToldToWaitOnAnOlderConnection) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), b = co_await session();
    watch(w1, *a, kCookie, 1);
    watch(w1, *b, kCookie, 1);
    watch(w1, *a, kCookie, 1);  // late: changes nothing
    const net::Msgr2Conn* told = b->osd.get();
    auto is_told = [&](const net::Msgr2Conn& c, const hobject_t&) { return &c == told; };
    for (int i = 0; i < 2; ++i) {
      co_await r.sleep_for(600ms);
      reg.sweep(is_told);
      EXPECT_EQ(watchers(oid), 1u);
    }
    told = a->osd.get();
    for (int i = 0; i < 2; ++i) {
      co_await r.sleep_for(600ms);
      reg.sweep(is_told);
    }
    EXPECT_EQ(watchers(oid), 0u);
  });
}

// One that never pings (LEGACY_WATCH), connected for longer than its timeout:
// the timeout starts when it disconnects, so it can still reconnect.
TEST_F(WatchTest, NeverPingingWatcherHasItsTimeoutToReconnect) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a, kCookie, 1, false);
    for (int round = 0; round < 2; ++round) {  // each connection has its own timeout
      co_await r.sleep_for(1050ms);
      reg.sweep();
      a->osd->close();
      auto id = notify(*n);
      reg.sweep();
      reg.sweep();
      co_await settle();
      EXPECT_EQ(results(*n).size(), size_t(round));  // still waited for
      a = co_await session();
      watch(w1, *a, kCookie, 1, false);
      co_await settle();
      EXPECT_EQ(payloads(*a), V{"hello"});
      ack(w1, id);
      co_await settle();
      EXPECT_EQ(results(*n).size(), size_t(round + 1));
    }
    // It does not come back: dropped once the timeout is over.
    a->osd->close();
    notify(*n);
    reg.sweep();
    co_await r.sleep_for(1050ms);
    EXPECT_EQ(watchers(oid), 1u);
    reg.sweep();
    EXPECT_EQ(watchers(oid), 0u);
    co_await settle();
    EXPECT_EQ(results(*n).size(), 3u);
  });
}

// A client is listed by its own address, which it keeps when it reconnects
// (its socket's port does not): librbd compares it with its lock's.
TEST_F(WatchTest, WatcherKeepsItsAddress) {
  run([&]() -> rt::Task<void> {
    auto listed = [&] {
      obj_list_watch_response_t l;
      reg.list(oid, &l);
      EXPECT_EQ(l.entries.size(), 1u);
      return l.entries.empty() ? entity_addr_t() : l.entries.front().addr;
    };
    EXPECT_FALSE(reg.address_of(oid, w1));
    std::set<entity_addr_t> sockets;
    std::shared_ptr<Session> s;
    for (int i = 0; i < 3; ++i) {
      auto next = co_await session("127.0.0.1:0/77");  // the old one is still there
      sockets.insert(next->osd->peer_addr());
      watch(w1, *next);
      EXPECT_EQ(listed().get_legacy_str(), "127.0.0.1:0/77");
      EXPECT_EQ(reg.address_of(oid, w1), listed());
      if (s) s->osd->close();
      s = next;
    }
    EXPECT_EQ(sockets.size(), 3u);
    s->osd->close();
    EXPECT_EQ(listed().get_legacy_str(), "127.0.0.1:0/77");  // it has its timeout to come back
    EXPECT_FALSE(reg.address_of(oid, w2));
    EXPECT_FALSE(reg.address_of(obj("other"), w1));
    // Several addresses: the first, as ceph-osd.
    auto two = co_await session("v2:10.0.0.1:0/5", "v1:10.0.0.2:0/5");
    watch(w1, *two);
    EXPECT_EQ(listed().get_legacy_str(), "10.0.0.1:0/5");
  });
}

// A watch whose message also wrote (an old lock's address), and was cancelled
// by a new interval after the write was in the log: its ops do not run again.
TEST_F(WatchTest, WatchesOfALoggedMessage) {
  run([&]() -> rt::Task<void> {
    auto s = co_await session("127.0.0.1:0/77");
    auto logged = [&](std::vector<std::pair<int, uint64_t>> ops, uint32_t timeout = 0) {
      spg_t pg(pg_t(0, 1));
      auto m = ceph::make_message<MOSDOp>(0, 1, oid, pg, 1, 0, 0);
      m->get_header().src = w1;
      m->ops.resize(ops.size() + 1);
      m->ops.back().op.op = CEPH_OSD_OP_CREATE;
      for (size_t i = 0; i < ops.size(); ++i) {
        m->ops[i].op.op = CEPH_OSD_OP_WATCH;
        m->ops[i].op.watch.op = ops[i].first;
        m->ops[i].op.watch.cookie = ops[i].second;
        m->ops[i].op.watch.timeout = timeout;
      }
      reg.apply_logged(*m, oid, 33, s->osd);
      obj_list_watch_response_t l;
      reg.list(oid, &l);
      std::map<uint64_t, uint32_t> r;  // cookie, timeout
      for (auto& e : l.entries) {
        EXPECT_EQ(e.name, w1);
        EXPECT_EQ(e.addr.get_legacy_str(), "127.0.0.1:0/77");
        r[e.cookie] = e.timeout_seconds;
      }
      return r;
    };
    using R = std::map<uint64_t, uint32_t>;
    EXPECT_EQ(logged({}), R{});
    EXPECT_EQ(logged({{CEPH_OSD_WATCH_OP_PING, 1}}), R{});
    EXPECT_EQ(logged({{CEPH_OSD_WATCH_OP_WATCH, 1}}), (R{{1, 33}}));
    EXPECT_EQ(logged({{CEPH_OSD_WATCH_OP_WATCH, 1}}), (R{{1, 33}}));  // twice
    EXPECT_EQ(logged({{CEPH_OSD_WATCH_OP_RECONNECT, 2}, {CEPH_OSD_WATCH_OP_LEGACY_WATCH, 3}}, 7),
              (R{{1, 33}, {2, 7}, {3, 7}}));
    EXPECT_EQ(logged({{CEPH_OSD_WATCH_OP_UNWATCH, 1}, {CEPH_OSD_WATCH_OP_UNWATCH, 9}}), (R{{2, 7}, {3, 7}}));
  });
}

// Two messages of one client with the same cookie, on two connections. The first
// one's write commits late, or it is found in the log late: what it does to the
// watch comes after the second one's. The newer connection has the watch,
// whichever comes last, and whether or not we know that the old one is dead.
TEST_F(WatchTest, TheNewerConnectionKeepsTheWatch) {
  run([&]() -> rt::Task<void> {
    auto n = co_await session();
    size_t done = 0;
    for (bool known : {true, false})
      for (bool late : {true, false})
        for (int how : {0, int(CEPH_OSD_WATCH_OP_WATCH), int(CEPH_OSD_WATCH_OP_RECONNECT), int(CEPH_OSD_WATCH_OP_UNWATCH)}) {
          SCOPED_TRACE((known ? "old one closed, " : "old one open, ") + std::string(late ? "late, " : "in order, ") +
                       std::to_string(how));
          auto a = co_await session(), a2 = co_await session();
          auto first = [&] { how ? logged(*a, how) : watch(w1, *a); };
          if (!late) first();
          if (known) a->osd->close();
          watch(w1, *a2);
          if (late) first();
          EXPECT_EQ(watchers(oid), 1u);
          auto id = notify(*n);
          co_await settle();
          EXPECT_EQ(payloads(*a2), V{"hello"});
          EXPECT_TRUE(a->got.empty());
          ceph_osd_op ping{};
          ping.watch.cookie = kCookie;
          ping.watch.op = CEPH_OSD_WATCH_OP_PING;
          EXPECT_EQ(reg.check(oid, w1, ping), 0);
          ack(w1, id);
          co_await settle();
          EXPECT_EQ(results(*n).size(), ++done);
          reg.unwatch(oid, w1, kCookie);
        }
  });
}

// The newer connection closed as well, before the late one takes effect: the
// watch is that of the newer one still, and has its timeout to come back.
TEST_F(WatchTest, NorDoesALateOneTakeOverAClosedOne) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), a2 = co_await session(), n = co_await session();
    watch(w1, *a2, kCookie, 1);
    a2->osd->close();
    a2->client->close();
    sessions.erase(std::find(sessions.begin(), sessions.end(), a2));
    a2.reset();  // nothing is left of it
    co_await settle();
    watch(w1, *a, kCookie, 30);
    notify(*n);
    co_await settle();
    EXPECT_TRUE(a->got.empty());
    EXPECT_TRUE(results(*n).empty());
    co_await r.sleep_for(1050ms);
    reg.sweep();
    EXPECT_EQ(watchers(oid), 0u);
    co_await settle();
    EXPECT_EQ(results(*n).size(), 1u);
  });
}

// The connection closed before the watch took effect, and the client does not
// come back: no watch, and no notify waits for one. One that it had before
// ends after its timeout. (If it comes back, it sends the message again.)
TEST_F(WatchTest, NoWatchForAClosedConnection) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session();
    watch(w1, *a, kCookie, 1);
    auto a2 = co_await session();
    a->osd->close();
    a2->osd->close();
    watch(w1, *a2, kCookie, 30);
    watch(w1, *a2, kCookie + 1, 30);
    reg.connect(obj("other"), w1, {kCookie, 30, true}, a2->osd);
    EXPECT_EQ(watchers(oid), 1u);
    EXPECT_EQ(watchers(obj("other")), 0u);
    EXPECT_FALSE(reg.address_of(obj("other"), w1));
    notify(*n);
    co_await r.sleep_for(1050ms);
    reg.sweep();
    EXPECT_EQ(watchers(oid), 0u);
    co_await settle();
    EXPECT_EQ(results(*n).size(), 1u);
    // It ended its watch and closed at once: that counts all the same.
    auto a3 = co_await session();
    watch(w1, *a3);
    a3->osd->close();
    logged(*a3, CEPH_OSD_WATCH_OP_UNWATCH);
    EXPECT_EQ(watchers(oid), 0u);
  });
}

// A dead, blocklisted client does not hold up a notify; a connected one is
// told. Not another client with the same IP, nor one whose socket has the port
// in the entry.
TEST_F(WatchTest, BlocklistedWatchersAreDropped) {
  run([&]() -> rt::Task<void> {
    for (bool alive : {false, true}) {
      auto a = co_await session("127.0.0.1:0/77", "10.0.0.7:0/77"), b = co_await session("127.0.0.1:0/78"),
           n = co_await session("127.0.0.1:0/79");
      watch(w1, *a);
      watch(w1, *a, 12);
      reg.connect(obj("other"), w1, {kCookie, 30, true}, a->osd);
      watch(w2, *b);
      if (!alive) a->osd->close();
      auto id = notify(*n);
      ack(w2, id, "two");
      co_await settle();
      EXPECT_TRUE(results(*n).empty());
      auto map = blocklist({a->osd->peer_ident_addrs().v[alive]});
      reg.drop_blocklisted(*blocklist({}), everywhere);
      reg.drop_blocklisted(*blocklist({b->osd->peer_addr()}), everywhere);
      EXPECT_EQ(watchers(oid), 3u);
      reg.drop_blocklisted(*map, [&](const hobject_t& o) { return o != oid; });  // another PG
      co_await settle();
      EXPECT_TRUE(results(*n).empty());
      EXPECT_EQ(watchers(obj("other")), 0u);
      reg.drop_blocklisted(*map, everywhere);
      co_await settle();
      auto res = results(*n);
      EXPECT_EQ(res.size(), 1u);
      EXPECT_TRUE(!res.empty() && res[0].rc == 0 && res[0].missed.empty() && res[0].replies.size() == 1);
      EXPECT_EQ(watchers(oid), 1u);  // the other client stays
      int told = 0;
      for (auto& m : a->got) told += m->opcode == CEPH_WATCH_EVENT_DISCONNECT;
      EXPECT_EQ(told, alive ? 3 : 0);
      reg.unwatch(oid, w2, kCookie);
    }
  });
}

// The PG has another primary: nothing is left of its watches and notifies,
// nobody is answered, and other PGs' stay.
TEST_F(WatchTest, DiscardForgetsAPgsWatchesAndNotifies) {
  run([&]() -> rt::Task<void> {
    auto a = co_await session(), n = co_await session(), n2 = co_await session();
    const auto other = obj("other");
    watch(w1, *a);
    reg.connect(other, w1, {kCookie, 30, true}, a->osd);
    auto id = notify(*n);
    NotifyReq q;
    q.notify_id = reg.next_notify_id();
    q.timeout = 5;
    reg.notify(other, notifier, q, 1, n2->osd);
    reg.discard([&](const hobject_t& o) { return o == oid; });
    EXPECT_EQ(watchers(oid), 0u);
    EXPECT_EQ(watchers(other), 1u);
    ack(w1, id);
    time_out();
    co_await settle();
    EXPECT_TRUE(results(*n).empty());
    EXPECT_EQ(results(*n2).size(), 1u);
    // The PG is back: the watcher has gone meanwhile, and is not waited for.
    notify(*n);
    co_await settle();
    auto res = results(*n);
    EXPECT_EQ(res.size(), 1u);
    EXPECT_TRUE(!res.empty() && res[0].rc == 0 && res[0].missed.empty());
  });
}
// What goes ahead of ops held for a scrub.
TEST_F(WatchTest, MayOvertake) {
  run([&]() -> rt::Task<void> {
    auto s = co_await session();
    auto op = [](int code, int watch_op = 0, uint64_t cookie = kCookie) {
      OSDOp o;
      o.op.op = code;
      if (code == CEPH_OSD_OP_WATCH) {
        o.op.watch.op = watch_op;
        o.op.watch.cookie = cookie;
      }
      return o;
    };
    const auto ack = op(CEPH_OSD_OP_NOTIFY_ACK), ping = op(CEPH_OSD_OP_WATCH, CEPH_OSD_WATCH_OP_PING);
    auto may = [&](std::vector<OSDOp> ops, uint32_t flags = 0) {
      return reg.may_overtake(oid, w1, ops, flags);
    };
    EXPECT_TRUE(may({ack}));
    EXPECT_FALSE(may({ping}));  // no such watch: its WATCH may be held
    watch(w1, *s);
    EXPECT_TRUE(may({ping}));
    EXPECT_TRUE(may({ack, ping, ack}));
    EXPECT_FALSE(may({op(CEPH_OSD_OP_WATCH, CEPH_OSD_WATCH_OP_PING, kCookie + 1)}));
    EXPECT_FALSE(reg.may_overtake(oid, w2, {ping}, 0));
    EXPECT_FALSE(reg.may_overtake(obj("other"), w1, {ping}, 0));
    EXPECT_FALSE(may({ack}, CEPH_OSD_FLAG_RWORDERED));
    EXPECT_FALSE(may({}));
    for (int w : {CEPH_OSD_WATCH_OP_WATCH, CEPH_OSD_WATCH_OP_RECONNECT, CEPH_OSD_WATCH_OP_UNWATCH})
      EXPECT_FALSE(may({op(CEPH_OSD_OP_WATCH, w)}));
    for (int c : {CEPH_OSD_OP_READ, CEPH_OSD_OP_STAT, CEPH_OSD_OP_NOTIFY, CEPH_OSD_OP_WRITE})
      EXPECT_FALSE(may({ack, op(c)}));
    s->osd->close();  // it has to reconnect, and that may be held
    EXPECT_FALSE(may({ping}));
    EXPECT_TRUE(may({ack}));
  });
}
TEST(WatchDiscard, OnlyForAnotherPrimary) {
  EXPECT_TRUE(WatchRegistry::moved_away(0, 3));
  EXPECT_TRUE(WatchRegistry::moved_away(4, 3));
  EXPECT_FALSE(WatchRegistry::moved_away(3, 3));   // still, or again, us
  EXPECT_FALSE(WatchRegistry::moved_away(0, 0));
  EXPECT_FALSE(WatchRegistry::moved_away(-1, 3));  // no primary for now
  EXPECT_FALSE(WatchRegistry::moved_away(pg_shard_t().osd, 0));  // as PeeringState says it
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
