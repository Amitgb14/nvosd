// What OSDs send each other when their connections are cut (src/osd/peers.cc,
// src/net/session.cc): real sockets, with a proxy in front of every OSD that
// cuts them, and a stand-in monitor session (tests/fake).
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <random>
#include <set>
#include <thread>

#include "auth/KeyRing.h"
#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "messages/MCommand.h"
#include "osd/mon_session.h"
#include "osd/peers.h"

using namespace nvosd;
using namespace std::chrono_literals;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;

// Passes connections on to a port, until it cuts them.
class Proxy {
 public:
  static constexpr int64_t kNever = 1ll << 60;
  struct Link {
    int fd[2];
    rt::FdWatch* w[2];
    int64_t left[2];  // bytes until it is cut: from the one that connected, to it
    bool cut = false;
  };

  Proxy(rt::Reactor& r, int to) : r_(r), in_(r, "127.0.0.1", 0), to_(to) {}
  ~Proxy() {
    cut_all();
    for (int fd : kept_) ::close(fd);
  }
  int port() const { return in_.port(); }
  void start() { rt::spawn(serve()); }
  void cut_all() {
    for (auto& l : links_) cut(*l);
    links_.clear();
  }
  int open() const {
    int n = 0;
    for (auto& l : links_) n += !l->cut;
    return n;
  }

  // Within a second, bytes are on the way in a link that is open, to the one that
  // connected or from it. Without running the reactor: they were written before.
  bool waiting_in_a_link(bool to_it) const {
    for (int i = 0; i < 100; ++i) {
      for (auto& l : links_) {
        pollfd p{l->fd[to_it], POLLIN, 0};
        if (!l->cut && ::poll(&p, 1, 0) == 1) return true;
      }
      ::usleep(10000);
    }
    return false;
  }

  // The bytes that go through before a new link is cut, in each direction.
  std::function<std::pair<int64_t, int64_t>()> budget = [] { return std::pair(kNever, kNever); };
  bool refuse = false;
  bool keep_far = false;  // a cut is noticed only by the one that connected
  int links = 0, cuts = 0;

 private:
  void cut(Link& l) {
    if (std::exchange(l.cut, true)) return;
    ++cuts;
    for (int fd : l.fd) {
      if (fd == l.fd[1] && keep_far) {
        kept_.push_back(fd);
        r_.unwatch(fd);
        continue;
      }
      linger lg{1, 0};
      setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
      r_.unwatch(fd);
      ::close(fd);
    }
  }
  rt::Task<void> serve() {
    auto open = in_.open();
    for (;;) {
      int a = co_await in_.accept();
      if (a < 0) co_return;
      ++links;
      if (refuse) {
        ::close(a);
        continue;
      }
      sockaddr_in to{};
      to.sin_family = AF_INET;
      to.sin_port = htons(to_);
      to.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      int b = -1;
      try {
        b = co_await net::tcp_connect(r_, reinterpret_cast<sockaddr*>(&to), sizeof to);
      } catch (const net::NetError&) {
      }
      if (b < 0 || !*open) {
        ::close(a);
        if (b >= 0) ::close(b);
        if (!*open) co_return;
        continue;
      }
      auto [up, down] = budget();
      auto l = std::make_shared<Link>(Link{{a, b}, {&r_.watch(a), &r_.watch(b)}, {up, down}});
      std::erase_if(links_, [](auto& x) { return x->cut; });
      links_.push_back(l);
      rt::spawn(pump(this, open, l, 0));
      rt::spawn(pump(this, open, l, 1));
    }
  }
  static rt::Task<void> pump(Proxy* p, std::shared_ptr<const bool> open, std::shared_ptr<Link> l,
                             int from) {
    std::vector<char> buf(65536);
    const int to = 1 - from;
    while (!l->cut) {
      if (l->left[from] <= 0) {
        p->cut(*l);
        co_return;
      }
      ssize_t k = ::recv(l->fd[from], buf.data(), std::min<int64_t>(buf.size(), l->left[from]), 0);
      if (k < 0 && errno == EAGAIN) {
        co_await l->w[from]->readable();
        continue;
      }
      if (k <= 0) {
        p->cut(*l);
        co_return;
      }
      l->left[from] -= k;
      for (ssize_t done = 0; done < k;) {
        ssize_t n = ::send(l->fd[to], buf.data() + done, k - done, MSG_NOSIGNAL);
        if (n > 0) {
          done += n;
          continue;
        }
        if (errno != EAGAIN) {
          p->cut(*l);
          co_return;
        }
        co_await l->w[to]->writable();
        if (l->cut) co_return;
      }
    }
  }

  rt::Reactor& r_;
  net::TcpListener in_;
  const int to_;
  std::vector<std::shared_ptr<Link>> links_;
  std::vector<int> kept_;
};

AuthAuthorizer* authorizer(const std::string& name) {
  auto a = new AuthNoneAuthorizer;
  EntityName n;
  n.from_str(name);
  a->build_authorizer(n, 5);
  return a;
}

ceph::ref_t<Message> numbered(uint64_t n, size_t bytes = 0) {
  auto m = ceph::make_message<MCommand>(uuid_d());
  m->set_tid(n);
  if (bytes) {
    ceph::bufferlist bl;
    bl.append(std::string(bytes, char('a' + n % 26)));
    m->set_data(bl);
  }
  return m;
}

// An OSD, as far as its peers can tell. The proxy's address is its own.
struct Node {
  Node(rt::Reactor& r, int id, const uuid_d& fsid, uint32_t nonce, bool sessions = true)
      : id(id), listener(r, "127.0.0.1", 0), proxy(r, listener.port()) {
    mon.id = fsid;
    addr.parse(("v2:127.0.0.1:" + std::to_string(proxy.port())).c_str());
    addr.set_nonce(nonce);
    srv.emplace(g_ctx.get(), &keys, entity_name_t::OSD(id), entity_addrvec_t(addr),
                [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
                  if (m->get_type() == MSG_OSD_PING) {
                    ++pings;
                    if (on_ping) on_ping(c, ceph::ref_cast<MOSDPing>(m));
                    return;
                  }
                  EXPECT_EQ(m->get_connection()->get_peer_type(), CEPH_ENTITY_TYPE_OSD);
                  bytes += m->get_data().length();
                  got[m->get_source().num()].push_back(m->get_tid());
                });
    srv->set_authorizer_fn([id](int) { return authorizer("osd." + std::to_string(id)); });
    if (sessions) srv->set_sessions(&in);
    peers.emplace(g_ctx.get(), id, *srv, r, mon, stamps);
    peers->on_reset = [this](int osd) { ++lost[osd]; };
    rt::spawn(srv->serve(listener));
    proxy.start();
  }

  const int id;
  net::TcpListener listener;
  Proxy proxy;
  entity_addr_t addr;
  KeyRing keys;
  osd::MonSession mon;
  osd::HbStamps stamps;
  net::InSessions in;
  std::optional<net::Msgr2Server> srv;
  std::optional<osd::Peers> peers;
  std::map<int, std::vector<uint64_t>> got;  // by sender
  std::map<int, int> lost;                   // on_reset, by peer
  int pings = 0;
  std::function<void(std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<MOSDPing>)> on_ping;
  uint64_t bytes = 0;
};

std::vector<uint64_t> upto(uint64_t n, uint64_t from = 1) {
  std::vector<uint64_t> v;
  while (from <= n) v.push_back(from++);
  return v;
}

class PeersTest : public ::testing::Test {
 protected:
  PeersTest() {
    fsid.generate_random();
    map = std::make_shared<OSDMap>();
    map->build_simple(g_ctx.get(), 1, fsid, 3);
    for (int i = 0; i < 2; ++i) nodes[i] = std::make_unique<Node>(r, i, fsid, i + 1);
    for (int i = 0; i < 2; ++i) up(i);
    tell();
  }
  void change(const std::function<void(OSDMap::Incremental&)>& f) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*map);
    OSDMap::Incremental i(map->get_epoch() + 1);
    i.fsid = fsid;
    f(i);
    ASSERT_EQ(next->apply_incremental(i), 0);
    map = next;
  }
  void up(int o) {  // at its node's address
    change([&](OSDMap::Incremental& i) {
      entity_addrvec_t v(nodes[o]->addr);
      i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = v;
    });
  }
  void down(int o) {
    change([&](OSDMap::Incremental& i) { i.new_state[o] = CEPH_OSD_UP; });  // toggles it
  }
  void tell(int o) { nodes[o]->peers->on_map(map, map->is_up(o) ? map->get_up_from(o) : 0); }
  void tell() {
    for (int o = 0; o < 2; ++o) tell(o);
  }
  Node& a() { return *nodes[0]; }
  Node& b() { return *nodes[1]; }
  void send(int from, int to, uint64_t n, size_t bytes = 0) {
    nodes[from]->peers->send(to, numbered(n, bytes));
  }
  rt::Task<bool> until(std::function<bool()> f, rt::Clock::duration limit = 10s) {
    for (auto end = rt::Clock::now() + limit; rt::Clock::now() < end;) {
      if (f()) co_return true;
      co_await r.sleep_for(1ms);
    }
    // The whole process may have stood still until now: what has come meanwhile counts.
    for (int i = 0; i < 100 && !f(); ++i) co_await r.sleep_for(1ms);
    co_return f();
  }
  template <typename F>
  void run(F f) {
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      try {
        co_await f();
      } catch (const std::exception& e) {
        ADD_FAILURE() << e.what();
      }
      for (auto& n : nodes) {
        n->peers->shutdown();
        n->proxy.cut_all();
      }
      co_await r.sleep_for(20ms);
      done = true;
      r.stop();
    });
    r.run();
    EXPECT_TRUE(done);
  }

  rt::Reactor r;
  uuid_d fsid;
  std::shared_ptr<OSDMap> map;
  std::unique_ptr<Node> nodes[2];
};

TEST_F(PeersTest, ArriveInOrderAndAreLetGo) {
  run([&]() -> rt::Task<void> {
    std::vector<ceph::ref_t<Message>> sent;
    for (uint64_t i = 1; i <= 1000; ++i) {
      sent.push_back(numbered(i));
      a().peers->send(1, sent.back());
    }
    EXPECT_EQ(a().peers->held(1), 1000u);
    EXPECT_TRUE(co_await until([&] { return a().peers->held(1) == 0; }));
    EXPECT_EQ(b().got[0], upto(1000));
    for (auto& m : sent) EXPECT_EQ(m->get_nref(), 1);
    EXPECT_EQ(b().proxy.links, 1);
  });
}

// At each byte of the first connection, in either direction: the banner, the
// handshake, the messages and the ACK.
TEST_F(PeersTest, CutAtEveryByte) {
  // A handshake that hangs must fail here, and not end by its own limit and be tried again.
  const auto limit = std::to_string(g_ctx->_conf->ms_connection_ready_timeout);
  g_ctx->_conf.set_val_or_die("ms_connection_ready_timeout", "0");
  run([&]() -> rt::Task<void> {
    // More than an uncut connection takes, with 3 messages and their ACK.
    const int64_t whole[] = {4000, 2000};
    uint64_t n = 0;
    int before_ident = 0, uncut[2] = {};
    for (int way = 0; way < 2; ++way) {
      for (int64_t at = 0; at < whole[way]; ++at) {
        down(1);  // a new session each time
        tell(0);
        up(1);
        tell(0);
        b().got.clear();
        const int cuts = b().proxy.cuts, links = b().proxy.links;
        b().proxy.budget = [&, first = true]() mutable {
          if (!std::exchange(first, false)) return std::pair(Proxy::kNever, Proxy::kNever);
          return way ? std::pair(Proxy::kNever, at) : std::pair(at, Proxy::kNever);
        };
        for (int i = 0; i < 3; ++i) send(0, 1, ++n);
        const bool there = co_await until([&] { return b().got[0].size() >= 3; }, 60s);
        EXPECT_TRUE(there) << way << " " << at << ": " << b().got[0].size() << " came, " << b().proxy.links - links
                           << " connections, " << b().proxy.cuts - cuts << " cut, " << b().proxy.open() << " open, "
                           << a().peers->held(1) << " messages held";
        if (!there) co_return;
        EXPECT_EQ(b().got[0], upto(n, n - 2)) << way << " " << at;
        // The rest of the first connection: messages after the cut, too.
        send(0, 1, ++n);
        EXPECT_TRUE(co_await until([&] { return b().got[0].size() >= 4; }, 60s)) << way << " " << at;
        EXPECT_EQ(b().got[0], upto(n, n - 3)) << way << " " << at;
        before_ident += b().proxy.links > links + 1;
        uncut[way] += b().proxy.cuts <= cuts + 1;  // (the last round's connection)
        if (::testing::Test::HasFailure()) co_return;
      }
    }
    EXPECT_GT(before_ident, 500);
    for (int n : uncut) EXPECT_GT(n, 0);  // it went through all of it
    EXPECT_EQ(a().lost[1], 0);
  });
  g_ctx->_conf.set_val_or_die("ms_connection_ready_timeout", limit);
}

// Both send to each other all the time, from the same moment on; connections
// are cut at random, in every phase.
TEST_F(PeersTest, RandomCutsBothWaysMatchModel) {
  run([&]() -> rt::Task<void> {
    std::minstd_rand rng(20261223);
    for (auto& n : nodes)
      n->proxy.budget = [&] {
        auto some = [&]() -> int64_t { return rng() % 3 ? Proxy::kNever : rng() % (rng() % 2 ? 2000 : 300000); };
        return std::pair(some(), some());
      };
    uint64_t sent[2] = {0, 0};
    auto enough = [&] { return a().proxy.cuts > 20 && b().proxy.cuts > 20; };
    for (int round = 0; round < 1500 || (!enough() && round < 100000); ++round) {
      const int who = rng() % 2;
      switch (rng() % 8) {
        case 0: nodes[who]->proxy.cut_all(); break;
        case 1: co_await r.sleep_for(std::chrono::microseconds(rng() % 3000)); break;
        case 2: send(who, 1 - who, ++sent[who], rng() % 200000); break;
        default:
          for (int i = rng() % 40; i >= 0; --i) send(who, 1 - who, ++sent[who], rng() % 3000);
      }
    }
    for (auto& n : nodes) n->proxy.budget = [] { return std::pair(Proxy::kNever, Proxy::kNever); };
    EXPECT_TRUE(co_await until([&] { return !a().peers->held(1) && !b().peers->held(0); }, 30s));
    EXPECT_EQ(b().got[0], upto(sent[0]));
    EXPECT_EQ(a().got[1], upto(sent[1]));
    EXPECT_TRUE(enough());
    EXPECT_EQ(a().lost[1] + b().lost[0], 0);
  });
}

// The receiver acknowledges at once after 64 messages or 1 MiB, else after 100 ms.
TEST_F(PeersTest, AcksComeInBatches) {
  run([&]() -> rt::Task<void> {
    uint64_t n = 0;
    send(0, 1, ++n);
    EXPECT_TRUE(co_await until([&] { return !a().peers->held(1); }));
    for (int count : {63, 64, 65}) {
      for (int i = 0; i < count; ++i) send(0, 1, ++n);
      EXPECT_TRUE(co_await until([&] { return b().got[0].size() == n; }));
      co_await r.sleep_for(20ms);
      EXPECT_EQ(a().peers->held(1), count < 64 ? 63u : count - 64u);
      EXPECT_TRUE(co_await until([&] { return !a().peers->held(1); }, 1s));
    }
    for (size_t bytes : {(1u << 20) - 1, 1u << 20, (1u << 20) + 1}) {
      send(0, 1, ++n, bytes);
      EXPECT_TRUE(co_await until([&] { return b().got[0].size() == n; }));
      co_await r.sleep_for(20ms);
      // (The empty front of the message counts as well.)
      if (bytes >= 1u << 20) EXPECT_EQ(a().peers->held(1), 0u) << bytes;
      EXPECT_TRUE(co_await until([&] { return !a().peers->held(1); }, 1s));
    }
    EXPECT_EQ(b().got[0], upto(n));
  });
}

// A connection cut while nothing is under way is made again when there is
// something to send, not before.
TEST_F(PeersTest, IdleConnectionCut) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return !a().peers->held(1) && b().got[0].size() == 1; }));
    b().proxy.cut_all();
    co_await r.sleep_for(300ms);
    EXPECT_EQ(b().proxy.links, 1);
    send(0, 1, 2);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 2; }));
    EXPECT_EQ(b().got[0], upto(2));
    EXPECT_EQ(b().proxy.links, 2);
  });
}

// Nobody accepts for a while: attempts get rarer, and nothing is lost.
TEST_F(PeersTest, UnreachableForAWhile) {
  run([&]() -> rt::Task<void> {
    b().proxy.refuse = true;
    for (int i = 1; i <= 10; ++i) send(0, 1, i);
    co_await r.sleep_for(1500ms);
    EXPECT_GE(b().proxy.links, 4);
    EXPECT_LE(b().proxy.links, 8);
    b().proxy.refuse = false;
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 10; }, 2s));
    EXPECT_EQ(b().got[0], upto(10));
  });
}

// What was held for a peer that is down is freed, and it is left alone; when
// it is up again (the same process), it gets only what is new.
TEST_F(PeersTest, PeerMarkedDown) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 1; }));
    b().proxy.refuse = true;
    b().proxy.cut_all();
    auto m = numbered(2, 100000);
    a().peers->send(1, m);
    co_await r.sleep_for(50ms);
    EXPECT_EQ(m->get_nref(), 2);
    down(1);
    tell(0);
    EXPECT_EQ(m->get_nref(), 1);
    EXPECT_EQ(a().peers->held(1), 0u);
    send(0, 1, 3);  // it is down: dropped
    EXPECT_EQ(a().peers->held(1), 0u);
    const int links = b().proxy.links;
    co_await r.sleep_for(1200ms);
    EXPECT_EQ(b().proxy.links, links);
    b().proxy.refuse = false;
    up(1);
    tell(0);
    send(0, 1, 4);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 2; }));
    co_await r.sleep_for(50ms);
    EXPECT_EQ(b().got[0], (std::vector<uint64_t>{1, 4}));
  });
}

// We were marked down and are up again: a new session, without what was held.
TEST_F(PeersTest, WeWereMarkedDown) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 1; }));
    b().proxy.refuse = true;
    b().proxy.cut_all();
    send(0, 1, 2);
    down(0);
    tell(0);
    EXPECT_EQ(a().peers->held(1), 0u);
    send(0, 1, 3);
    up(0);
    tell(0);
    EXPECT_EQ(a().peers->held(1), 0u);
    b().proxy.refuse = false;
    for (int i = 4; i <= 6; ++i) send(0, 1, i);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 4; }));
    EXPECT_EQ(b().got[0], (std::vector<uint64_t>{1, 4, 5, 6}));
    EXPECT_EQ(b().in.size(), 1u);  // in the place of the last one
  });
}

// Another process at the same port (before our map says so) gets nothing that
// was for the last one; what we send once the map has it arrives.
TEST_F(PeersTest, PeerRestarted) {
  run([&]() -> rt::Task<void> {
    for (int i = 1; i <= 3; ++i) send(0, 1, i);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 3; }));
    b().srv->set_myaddrs([&] {
      b().addr.set_nonce(77);
      return entity_addrvec_t(b().addr);
    }());
    net::InSessions fresh;
    b().srv->set_sessions(&fresh);
    b().got.clear();
    b().proxy.cut_all();
    send(0, 1, 4);
    co_await r.sleep_for(50ms);
    EXPECT_EQ(a().lost[1], 1);
    for (int i = 5; i <= 6; ++i) send(0, 1, i);
    co_await r.sleep_for(400ms);
    EXPECT_GT(b().proxy.links, 3);  // it tried
    EXPECT_EQ(a().peers->held(1), 2u);
    EXPECT_TRUE(b().got[0].empty());
    EXPECT_EQ(fresh.size(), 0u);
    up(1);  // at the new address
    tell(0);
    EXPECT_EQ(a().peers->held(1), 0u);
    for (int i = 7; i <= 9; ++i) send(0, 1, i);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 3; }));
    EXPECT_EQ(b().got[0], upto(9, 7));
    b().srv->set_sessions(&b().in);
    b().proxy.cut_all();
    a().peers->shutdown();
    co_await r.sleep_for(20ms);
  });
}

// The peer is the same, but does not know the session: we are told, and what
// follows arrives in a new one.
TEST_F(PeersTest, SessionForgotten) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 1 && !a().peers->held(1); }));
    // As the OSD: what must be sent again goes first in the new session.
    a().peers->on_reset = [&](int osd) {
      ++a().lost[osd];
      send(0, 1, 100);
    };
    net::InSessions fresh;
    b().srv->set_sessions(&fresh);
    b().proxy.cut_all();
    send(0, 1, 2);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 2; }));
    send(0, 1, 3);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 3; }));
    EXPECT_EQ(b().got[0], (std::vector<uint64_t>{1, 100, 3}));
    EXPECT_EQ(a().lost[1], 1);
    b().srv->set_sessions(&b().in);
    a().peers->shutdown();
    b().proxy.cut_all();
    co_await r.sleep_for(20ms);
  });
}

// An OSD of a build without sessions, as the one that accepts: messages get
// through, none is kept, and a reset is reported (the OSD sends its replica
// ops again).
TEST_F(PeersTest, PeerOfAnOlderBuildAccepts) {
  b().srv->set_sessions(nullptr);
  run([&]() -> rt::Task<void> {
    for (int i = 1; i <= 100; ++i) send(0, 1, i);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 100; }));
    EXPECT_EQ(b().got[0], upto(100));
    EXPECT_EQ(a().peers->held(1), 0u);
    b().proxy.cut_all();
    EXPECT_TRUE(co_await until([&] { return a().lost[1] == 1; }));
    send(0, 1, 101);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 101; }));
    EXPECT_EQ(b().got[0], upto(101));
  });
}

// ... and as the one that connects.
TEST_F(PeersTest, PeerOfAnOlderBuildConnects) {
  run([&]() -> rt::Task<void> {
    for (int i = 0; i < 2; ++i) {
      auto c = co_await a().srv->connect(b().addr, CEPH_ENTITY_TYPE_OSD);
      EXPECT_FALSE(c->lossless());
      c->start_reading();
      c->send(numbered(i + 1));
      EXPECT_TRUE(co_await until([&] { return b().got[0].size() == size_t(i + 1); }));
      c->close();
    }
    EXPECT_EQ(b().in.size(), 0u);
  });
}

// Pings that were lost with a connection do not come later.
TEST_F(PeersTest, HeartbeatsAreLossy) {
  run([&]() -> rt::Task<void> {
    a().peers->set_hb_peers(1, {1});
    auto now = rt::Clock::now();
    a().peers->heartbeat_round(now);
    EXPECT_TRUE(co_await until([&] { return b().pings == 1; }));
    EXPECT_EQ(a().peers->held(1, osd::Peers::kHeartbeat), 0u);
    EXPECT_EQ(b().in.size(), 0u);
    b().proxy.cut_all();
    co_await r.sleep_for(50ms);
    EXPECT_EQ(a().lost[1], 0);  // nothing of a PG's was lost
    a().peers->heartbeat_round(now + 6s);
    EXPECT_TRUE(co_await until([&] { return b().pings == 2; }));
  });
}

// What an OSD sends another is written before send() returns, not once the tasks that
// are ready have run: messages of PGs, heartbeats, and the answers to these.
TEST_F(PeersTest, WrittenBeforeTheCallerGoesOn) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return a().peers->held(1) == 0; }));
    co_await r.sleep_for(50ms);  // nothing is on the way any more
    EXPECT_FALSE(b().proxy.waiting_in_a_link(false));
    send(0, 1, 2);
    EXPECT_TRUE(b().proxy.waiting_in_a_link(false));
    EXPECT_TRUE(co_await until([&] { return a().peers->held(1) == 0; }));

    a().peers->set_hb_peers(1, {1});
    const auto now = rt::Clock::now();
    a().peers->heartbeat_round(now);
    EXPECT_TRUE(co_await until([&] { return b().pings == 1; }));
    co_await r.sleep_for(50ms);
    bool answered = false;
    b().on_ping = [&](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDPing> m) {
      EXPECT_FALSE(b().proxy.waiting_in_a_link(true));
      c->write_at_once();  // as Osd::handle_message() does
      b().peers->handle_ping(std::move(c), std::move(m), rt::Clock::now());
      answered = b().proxy.waiting_in_a_link(true);
    };
    EXPECT_FALSE(b().proxy.waiting_in_a_link(false));
    a().peers->heartbeat_round(now + 6s);
    EXPECT_TRUE(b().proxy.waiting_in_a_link(false));
    EXPECT_TRUE(co_await until([&] { return b().pings == 2; }));
    EXPECT_TRUE(answered);
    b().on_ping = {};
  });
}

// It would not decode the next time either: the others must not wait for it.
TEST_F(PeersTest, MessageThatDoesNotDecode) {
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    auto bad = numbered(2);
    bad->set_type(0x7ff0);
    a().peers->send(1, bad);
    send(0, 1, 3);
    EXPECT_TRUE(co_await until([&] { return b().got[0].size() == 2 && !a().peers->held(1); }));
    EXPECT_EQ(b().got[0], (std::vector<uint64_t>{1, 3}));
    EXPECT_EQ(b().proxy.links, 1);
  });
}

// The OSDs cut their connections themselves (nvosd-osd
// --inject-socket-failures), also in handshakes.
TEST_F(PeersTest, InjectedFailures) {
  for (auto& n : nodes) n->srv->set_cut_one_in(150);
  run([&]() -> rt::Task<void> {
    for (int i = 1; i <= 2000; ++i) {
      send(0, 1, i, i % 5000);
      send(1, 0, i, i % 300);
      if (i % 10 == 0) co_await r.sleep_for(1ms);
    }
    EXPECT_TRUE(co_await until([&] { return a().got[1].size() == 2000 && b().got[0].size() == 2000; }, 60s));
    EXPECT_EQ(b().got[0], upto(2000));
    EXPECT_EQ(a().got[1], upto(2000));
    EXPECT_GT(a().peers->stats().resets + b().peers->stats().resets, 20u);
  });
}

// Shut down with messages waiting, while a connection is being made, and
// while one is up: everything is freed.
TEST_F(PeersTest, ShutdownAtAnyPoint) {
  run([&]() -> rt::Task<void> {
    auto m = numbered(1);
    for (int us : {0, 100, 300, 1000, 3000, 20000, 150000}) {
      a().peers.emplace(g_ctx.get(), 0, *a().srv, r, a().mon, a().stamps);
      tell(0);
      a().peers->send(1, m);
      co_await r.sleep_for(std::chrono::microseconds(us));
      a().peers->shutdown();
      a().peers->send(1, m);
      a().peers.emplace(g_ctx.get(), 0, *a().srv, r, a().mon, a().stamps);  // the last one is gone
      co_await r.sleep_for(50ms);
      EXPECT_EQ(m->get_nref(), 1) << us;
      EXPECT_EQ(b().proxy.open(), 0) << us;
    }
  });
}

// The peer is marked down and is up again, while we connect to it, at any point
// of the handshake: that connection is not for the session after that, which
// may not even have begun.
TEST_F(PeersTest, PeerDownAndUpWhileWeConnect) {
  run([&]() -> rt::Task<void> {
    uint64_t n = 0;
    auto away_and_back = [&] {
      down(1);
      tell(0);
      up(1);
      tell(0);
      // As in an OSD: heartbeats go on, and the PGs may have nothing to send yet.
      a().peers->send(1,
                      ceph::make_message<MOSDPing>(fsid, map->get_epoch(), MOSDPing::PING, utime_t(),
                                                   ceph::signedspan(), ceph::signedspan(), 0, 0,
                                                   std::nullopt),
                      osd::Peers::kHeartbeat);
    };
    for (int i = 0; i < 400 && !HasFailure(); ++i) {
      send(0, 1, ++n);
      if (i % 40) co_await r.sleep_for(std::chrono::microseconds(i % 40 * 50));
      away_and_back();
      EXPECT_EQ(a().peers->held(1), 0u);
      if (i % 80 >= 40) co_await r.sleep_for(5ms);  // else the next session begins at once
      const size_t before = b().got[0].size();
      send(0, 1, ++n);
      EXPECT_TRUE(co_await until([&] { return b().got[0].size() > before && b().got[0].back() == n; })) << i;
      away_and_back();
    }
    EXPECT_TRUE(std::is_sorted(b().got[0].begin(), b().got[0].end()));
    EXPECT_EQ(std::adjacent_find(b().got[0].begin(), b().got[0].end()), b().got[0].end());
  });
}

// ------------------------------------------------------------ the receiver's cores

// osd.1 with several cores, that share the sessions. All messages are for a PG
// on core 0: the other cores post them to it, as Osd::handle_message does.
class CoresTest : public PeersTest {
 protected:
  static constexpr int kCores = 3;
  struct Core {
    std::thread thread;
    std::unique_ptr<rt::Reactor> reactor;
    std::unique_ptr<net::Msgr2Server> srv;
  } cores[kCores];
  net::InSessions sessions;
  std::vector<uint64_t> got;  // by the PG, on core 0
  std::atomic<size_t> count{0};
  std::atomic<int> served[kCores] = {};
  std::function<int()> route;                         // the core for the next connection
  std::function<void(int core, uint64_t n)> handler;  // on each message, with its session locked
  net::TcpListener listener{r, "127.0.0.1", 0};
  Proxy proxy{r, listener.port()};

  CoresTest() {
    std::atomic<int> ready{0};
    for (int i = 0; i < kCores; ++i)
      cores[i].thread = std::thread([&, i] {
        cores[i].reactor = std::make_unique<rt::Reactor>();
        cores[i].reactor->keep_alive(true);
        ++ready;
        cores[i].reactor->run();
        cores[i].srv.reset();
      });
    while (ready < kCores) std::this_thread::yield();
    proxy.start();
    b().addr.set_port(proxy.port());
    for (int i = 0; i < kCores; ++i)
      on(i, [this, i] {
        cores[i].srv = std::make_unique<net::Msgr2Server>(
            g_ctx.get(), &b().keys, entity_name_t::OSD(1), entity_addrvec_t(b().addr),
            [this, i](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message> m) {
              const uint64_t n = m->get_tid();
              ++served[i];
              if (handler) handler(i, n);
              auto pg = [this, n] {
                got.push_back(n);
                ++count;
              };
              if (i == 0) pg();
              else cores[0].reactor->post(pg);
            });
        cores[i].srv->set_sessions(&sessions);
      });
    up(1);
    tell(0);
    rt::spawn(b().srv->serve(listener, [this](int fd, const entity_addr_t& peer) {
      auto& c = cores[route()];
      c.reactor->post([&c, fd, peer] { c.srv->adopt(fd, peer); });
    }));
  }
  ~CoresTest() override {
    for (auto& c : cores) {
      c.reactor->post([&c] { c.reactor->stop(); });
      c.thread.join();
    }
  }
  // Run f there, and wait for it.
  void on(int core, std::function<void()> f) {
    std::atomic<bool> done{false};
    cores[core].reactor->post([&] {
      f();
      done = true;
    });
    while (!done) std::this_thread::yield();
  }
  // Messages in pairs: while old_core has the first in hand, with the session
  // locked, the connection is cut and the next ones go to the cores in then,
  // one shortly after the other; the last of them gets the second message.
  void takeovers(int pairs, const std::function<int(int)>& old_core, std::vector<int> then) {
    std::atomic<uint64_t> in_hand{0};
    int to = 0;
    route = [&] { return to; };
    handler = [&](int, uint64_t n) {
      in_hand = n;
      if (n % 2) usleep(6000);
    };
    std::minstd_rand rng(5);
    run([&]() -> rt::Task<void> {
      uint64_t n = 0;
      for (int i = 0; i < pairs; ++i) {
        to = old_core(i);
        proxy.cut_all();
        send(0, 1, ++n);
        EXPECT_TRUE(co_await until([&] { return in_hand == n; }));
        for (int core : then) {
          to = core;
          proxy.cut_all();
          if (core != then.back()) co_await r.sleep_for(std::chrono::microseconds(rng() % 2500));
        }
        send(0, 1, ++n);
        EXPECT_TRUE(co_await until([&] { return count >= n; })) << i;
        if (HasFailure()) break;
      }
      a().peers->shutdown();
      proxy.cut_all();
      co_await r.sleep_for(50ms);
    });
    on(0, [&] { EXPECT_EQ(got, upto(2 * pairs)); });
    EXPECT_EQ(sessions.size(), 1u);
  }
};

// Each new connection may be served by another core than the last, and still
// nothing overtakes.
TEST_F(CoresTest, ConnectionsMoveBetweenCores) {
  route = [next = 0]() mutable { return next++ % kCores; };
  std::minstd_rand rng(7);
  run([&]() -> rt::Task<void> {
    uint64_t n = 0;
    for (int round = 0; round < 400; ++round) {
      for (int i = rng() % 60; i >= 0; --i) send(0, 1, ++n, rng() % 2000);
      if (rng() % 2) co_await r.sleep_for(std::chrono::microseconds(rng() % 2500));
      if (rng() % 3 == 0) proxy.cut_all();
    }
    // On a slow machine few of these got through: let each core have some.
    for (int i = 0; i < 4 * kCores; ++i) {
      send(0, 1, ++n);
      EXPECT_TRUE(co_await until([&] { return !a().peers->held(1); }, 30s));
      proxy.cut_all();
    }
    EXPECT_TRUE(co_await until([&] { return count >= n; }));
    a().peers->shutdown();
    proxy.cut_all();
    co_await r.sleep_for(50ms);
    EXPECT_EQ(count, n);
    EXPECT_EQ(sessions.size(), 1u);
    for (auto& s : served) EXPECT_GT(s, 0);
  });
  on(0, [&] { EXPECT_EQ(got, upto(got.size())); });
}

// The PG's core takes over: what the old core posted to it comes first, not
// what it reads itself. (Without that, about one in ten goes wrong.)
TEST_F(CoresTest, ThePgsCoreTakesOver) {
  takeovers(400, [](int i) { return 1 + i % 2; }, {0});
}
// Neither is the PG's: both post to it.
TEST_F(CoresTest, AThirdCoreTakesOver) {
  takeovers(100, [](int) { return 1; }, {2});
}
// The PG's core had it, and runs the message itself.
TEST_F(CoresTest, AnotherCoreTakesOverFromThePgs) {
  takeovers(100, [](int) { return 0; }, {1});
}
// The first to take over may still wait for the session when the next comes.
TEST_F(CoresTest, TwoTakeoversInARow) { takeovers(50, [](int) { return 1; }, {2, 0}); }
TEST_F(CoresTest, TwoTakeoversInARowToAThirdCore) { takeovers(50, [](int) { return 1; }, {0, 2}); }

// Not only a resumed session: a new one (we came up again, say) comes after
// what the last one's connection still had in hand.
TEST_F(CoresTest, ANewSessionComesAfterTheLast) {
  int to = 0;
  std::atomic<uint64_t> in_hand{0};
  route = [&] { return to; };
  handler = [&](int, uint64_t n) {
    in_hand = n;
    if (n % 2) usleep(6000);
  };
  run([&]() -> rt::Task<void> {
    uint64_t n = 0;
    for (int i = 0; i < 400 && !HasFailure(); ++i) {
      to = 1;
      proxy.cut_all();
      send(0, 1, ++n);
      EXPECT_TRUE(co_await until([&] { return in_hand == n; }));
      to = 0;
      down(1);
      tell(0);
      up(1);
      tell(0);
      send(0, 1, ++n);
      EXPECT_TRUE(co_await until([&] { return count >= n; })) << i;
    }
  });
  on(0, [&] { EXPECT_EQ(got, upto(800)); });
}

// A connection that lost its session, but has not heard of it, still has the
// peer's next message in its buffer: it must not count. Its core is made to
// read it between the takeover and the close.
class LateReaderTest : public CoresTest, public ::testing::WithParamInterface<bool> {};
TEST_P(LateReaderTest, AddsNothing) {
  const bool new_session = GetParam();
  int to = 1;
  route = [&] { return to; };
  proxy.keep_far = true;  // the receiver notices nothing
  run([&]() -> rt::Task<void> {
    send(0, 1, 1);
    EXPECT_TRUE(co_await until([&] { return !a().peers->held(1); }));
    // Core 1 is busy while the message arrives. In its next pass it finds the
    // socket readable, and before it reads is busy again: with block[1].
    std::atomic<bool> in[2] = {}, go[2] = {};
    auto block = [&](int i) {
      cores[1].reactor->post([&, i] {
        in[i] = true;
        while (!go[i]) std::this_thread::yield();
      });
    };
    block(0);
    EXPECT_TRUE(co_await until([&] { return in[0].load(); }));
    send(0, 1, 2);
    co_await r.sleep_for(30ms);
    block(1);
    go[0] = true;
    EXPECT_TRUE(co_await until([&] { return in[1].load(); }));
    to = 2;
    proxy.cut_all();
    if (new_session) {
      down(1);
      tell(0);
      up(1);
      tell(0);
    }
    send(0, 1, 3);
    const size_t before_late = new_session ? 2 : 3;
    EXPECT_TRUE(co_await until([&] { return count >= before_late; }));
    const int links = proxy.links;
    go[1] = true;
    co_await r.sleep_for(50ms);
    send(0, 1, 4);
    EXPECT_TRUE(co_await until([&] { return count > before_late && !a().peers->held(1); }));
    co_await r.sleep_for(20ms);
    EXPECT_EQ(proxy.links, links);  // and does not disturb the one that has it
    EXPECT_EQ(served[1], 1);
  });
  on(0, [&] { EXPECT_EQ(got, new_session ? std::vector<uint64_t>({1, 3, 4}) : upto(4)); });
}
INSTANTIATE_TEST_SUITE_P(Session, LateReaderTest, ::testing::Bool(),
                         [](auto& i) { return i.param ? "New" : "Resumed"; });

// ------------------------------------------------------------ InSessions

using net::InSessions;
using Result = InSessions::Result;

struct InSessionsTest : ::testing::Test {
  InSessions::Attempt attempt(uint64_t gseq, uint64_t cookie = 1, int osd = 3, uint32_t nonce = 1) {
    entity_addr_t a;
    a.parse("v2:127.0.0.1:1");
    a.set_nonce(nonce);
    return {osd, a, cookie, gseq};
  }
  InSessions s;
};

TEST_F(InSessionsTest, ALaterAttemptWins) {
  auto g = s.open(attempt(5), 0, nullptr);
  ASSERT_EQ(g.result, Result::kOk);
  ASSERT_NE(g.my_cookie, 0u);
  g.session->in_seq = 7;
  EXPECT_EQ(s.resume(attempt(4), g.my_cookie, nullptr).result, Result::kStale);
  EXPECT_EQ(s.resume(attempt(5), g.my_cookie, nullptr).result, Result::kStale);
  EXPECT_EQ(s.open(attempt(5, 2), 0, nullptr).result, Result::kStale);
  auto again = s.resume(attempt(6), g.my_cookie, nullptr);
  EXPECT_EQ(again.result, Result::kOk);
  EXPECT_EQ(again.in_seq, 7u);
  EXPECT_EQ(s.open(attempt(6, 2), 0, nullptr).result, Result::kStale);
  auto fresh = s.open(attempt(7, 2), 0, nullptr);  // a new session of the same core
  EXPECT_EQ(fresh.result, Result::kOk);
  EXPECT_EQ(fresh.in_seq, 0u);
  EXPECT_EQ(s.size(), 1u);
  EXPECT_EQ(s.resume(attempt(8), g.my_cookie, nullptr).result, Result::kUnknown);
}

// Its answer was lost: the peer asks for the same session again.
TEST_F(InSessionsTest, OpenedTwice) {
  auto one = s.open(attempt(1), 0, nullptr), two = s.open(attempt(2), 0, nullptr);
  EXPECT_EQ(two.result, Result::kOk);
  EXPECT_EQ(s.resume(attempt(3), one.my_cookie, nullptr).result, Result::kUnknown);
  EXPECT_EQ(s.resume(attempt(4), two.my_cookie, nullptr).result, Result::kOk);
}

TEST_F(InSessionsTest, UnknownSessions) {
  EXPECT_EQ(s.resume(attempt(1), 1, nullptr).result, Result::kUnknown);
  auto g = s.open(attempt(1), 0, nullptr);
  EXPECT_EQ(s.resume(attempt(2, 1, 4), g.my_cookie, nullptr).result, Result::kUnknown);     // osd
  EXPECT_EQ(s.resume(attempt(2, 1, 3, 2), g.my_cookie, nullptr).result, Result::kUnknown);  // nonce
  EXPECT_EQ(s.resume(attempt(2, 2), g.my_cookie, nullptr).result, Result::kUnknown);
  EXPECT_EQ(s.resume(attempt(2), g.my_cookie + 1, nullptr).result, Result::kUnknown);
  // Which leaves the attempt free to open one.
  EXPECT_EQ(s.open(attempt(2, 2), 0, nullptr).result, Result::kOk);
}

TEST_F(InSessionsTest, OneForEachCoreOfAPeer) {
  auto a = s.open(attempt(1, 1), 0, nullptr);
  auto b = s.open(attempt(1, 1ull << 48 | 1), 0, nullptr);  // each core counts its own attempts
  EXPECT_EQ(b.result, Result::kOk);
  EXPECT_EQ(s.size(), 2u);
  EXPECT_EQ(s.resume(attempt(2, 1), a.my_cookie, nullptr).result, Result::kOk);
}

TEST_F(InSessionsTest, TrimForgetsOnlyWhoIsGone) {
  const auto t = InSessions::Clock::now();
  auto none = [](int, const entity_addr_t&) { return false; };
  s.open(attempt(1, 1, 3), 0, nullptr);
  s.open(attempt(1, 1, 4), 0, nullptr);
  auto held = s.open(attempt(1, 1, 5), 0, nullptr);  // as a connection does
  auto four = [](int osd, const entity_addr_t&) { return osd == 4; };
  s.trim(four, t);
  EXPECT_EQ(s.size(), 3u);
  s.trim(four, t + InSessions::kKeep - 1s);
  EXPECT_EQ(s.size(), 3u);
  s.trim(four, t + InSessions::kKeep);
  EXPECT_EQ(s.size(), 2u);
  held = {};
  s.trim(none, t + 10 * InSessions::kKeep);  // the time counts from here
  EXPECT_EQ(s.size(), 2u);
  s.trim(none, t + 11 * InSessions::kKeep);
  EXPECT_EQ(s.size(), 0u);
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
