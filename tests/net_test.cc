// The msgr2 server against peers that misbehave: none of them may take the
// process down or keep its memory. Auth is "none"; no cluster is needed.
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <linux/filter.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <future>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "auth/KeyRing.h"
#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "include/crc32c.h"
#include "messages/MCommand.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MWatchNotify.h"
#include "net/msgr2.h"
#include "os/Transaction.h"

using namespace nvosd;
using namespace std::chrono_literals;
namespace v2 = ceph::msgr::v2;

namespace nvosd::net {
// Sends frames that Msgr2Conn::send() never would.
struct Msgr2ConnTest {
  static void send_message_frame(Msgr2Conn& c, const std::string& header) {
    v2::segment_bls_t segs(2);
    segs[0].append(header);
    segs[1].append("abc");
    auto f = v2::MessageFrame::Decode(segs);  // takes the segments as they are
    c.outq_.claim_append(f.get_buffer(c.tx_asm_));
    c.kick();
  }
  // From now on what `from` sends to `to` is encrypted, as in secure mode. Only between two
  // frames: to is to be in the server's handler. (Ceph's frame code asks for rx when it
  // sends, too. The other way must stay quiet: from waits for a plain preamble.)
  static void encrypt(Msgr2Conn& from, Msgr2Conn& to) {
    AuthConnectionMeta m;
    m.con_mode = CEPH_CON_MODE_SECURE;
    m.connection_secret = std::string(m.get_connection_secret_length(), 's');
    auto pair = [&](Msgr2Conn& c, bool crossed) {
      return ceph::crypto::onwire::rxtx_t::create_handler_pair(c.srv_.cct(), m, true, crossed);
    };
    from.crypto_ = pair(from, false);
    to.crypto_.rx = std::move(pair(to, true).rx);
  }
  // As if its machine were gone: its kernel drops all that comes for it, and answers nothing.
  static void deafen(Msgr2Conn& c) {
    sock_filter drop = BPF_STMT(BPF_RET | BPF_K, 0);
    const sock_fprog all{1, &drop};
    ASSERT_EQ(setsockopt(c.stream_.fd(), SOL_SOCKET, SO_ATTACH_FILTER, &all, sizeof all), 0);
  }
  // The same for both ways. `from` reads nothing before (peer(who, false)), and from now on.
  static void encrypt_both(Msgr2Conn& from, Msgr2Conn& to) {
    AuthConnectionMeta m;
    m.con_mode = CEPH_CON_MODE_SECURE;
    m.connection_secret = std::string(m.get_connection_secret_length(), 's');
    from.crypto_ = ceph::crypto::onwire::rxtx_t::create_handler_pair(from.srv_.cct(), m, true, false);
    to.crypto_ = ceph::crypto::onwire::rxtx_t::create_handler_pair(to.srv_.cct(), m, true, true);
    from.start_reading();
  }
  // No more of a frame than its preamble block, encrypted, with an empty inline buffer.
  static void send_secure_preamble(Msgr2Conn& c, const std::string& block) {
    ceph::bufferlist bl;
    bl.append(block);
    bl.append_zero(v2::FRAME_PREAMBLE_INLINE_SIZE);
    c.crypto_.tx->reset_tx_handler({bl.length()});
    c.crypto_.tx->authenticated_encrypt_update(bl);
    c.outq_.claim_append(c.crypto_.tx->authenticated_encrypt_final());
    c.kick();
  }
  static int fd(Msgr2Conn& c) { return c.stream_.fd(); }
  static void send_as(Msgr2Conn& c, ceph::ref_t<Message> m, uint64_t seq) { c.transmit(m.get(), seq); }
  static void send_raw(Msgr2Conn& c, const std::string& bytes) {
    c.outq_.append(bytes);
    c.kick();
  }
  // A message as c would send it now. It is not sent.
  static ceph::bufferlist frame(Msgr2Conn& c, ceph::ref_t<Message> m) {
    c.writing_ = true;  // (only queued)
    c.send(std::move(m));
    c.writing_ = false;
    return std::exchange(c.outq_, {});
  }
  static uint64_t received(Msgr2Conn& c) { return c.stream_.received(); }
  // The first n bytes of a message.
  static void send_part(Msgr2Conn& c, ceph::ref_t<Message> m, size_t n) {
    ceph::bufferlist part;
    part.substr_of(frame(c, std::move(m)), 0, n);
    c.outq_ = std::move(part);
    c.kick();
  }
  // A message with one byte changed (SIZE_MAX: the last), or one whose end says that it was given up.
  static void send_changed(Msgr2Conn& c, ceph::ref_t<Message> m, std::function<void(char*, size_t)> f) {
    std::string s = frame(c, std::move(m)).to_str();
    f(s.data(), s.size());
    send_raw(c, s);
  }
  static void send_damaged(Msgr2Conn& c, ceph::ref_t<Message> m, size_t at) {
    send_changed(c, std::move(m), [at](char* p, size_t n) { p[at == SIZE_MAX ? n - 1 : at] ^= 1; });
  }
  static void send_aborted(Msgr2Conn& c, ceph::ref_t<Message> m) {
    send_changed(c, std::move(m), [](char* p, size_t n) {
      reinterpret_cast<v2::epilogue_crc_rev1_block_t*>(p + n - sizeof(v2::epilogue_crc_rev1_block_t))->late_status = FRAME_LATE_STATUS_ABORTED;
    });
  }
  static const std::shared_ptr<std::atomic<int>>& ops(Msgr2Conn& c) { return c.ops_; }
  static size_t queued(Msgr2Conn& c) { return c.outq_.length(); }
  // Sent, and not taken by the peer's machine yet.
  static uint64_t under_way(Msgr2Conn& c) { return c.stream_.sent() - c.stream_.acked(); }
  static void send_ack(Msgr2Conn& c, uint64_t seq) {
    auto f = v2::AckFrame::Encode(seq);
    c.outq_.claim_append(f.get_buffer(c.tx_asm_));
    c.kick();
  }
};
}  // namespace nvosd::net

namespace {
boost::intrusive_ptr<CephContext> g_ctx;

std::string banner() {
  std::string b(CEPH_BANNER_V2_PREFIX);
  uint16_t len = 16;
  uint64_t supported = CEPH_MSGR2_SUPPORTED_FEATURES, required = 0;
  b.append(reinterpret_cast<char*>(&len), 2);
  b.append(reinterpret_cast<char*>(&supported), 8);
  b.append(reinterpret_cast<char*>(&required), 8);
  return b;
}

std::string preamble(uint32_t segment_len, uint8_t flags) {
  v2::preamble_block_t p{};
  p.tag = uint8_t(v2::Tag::HELLO);
  p.num_segments = 1;
  p.segments[0].length = segment_len;
  p.segments[0].alignment = 8;
  p.flags = flags;
  p.crc = ceph_crc32c(0, reinterpret_cast<unsigned char*>(&p), sizeof p - sizeof p.crc);
  return std::string(reinterpret_cast<char*>(&p), sizeof p);
}

// Of a message with segments of these lengths.
std::string message_preamble(const std::vector<uint32_t>& lens) {
  v2::preamble_block_t p{};
  p.tag = uint8_t(v2::Tag::MESSAGE);
  p.num_segments = uint8_t(lens.size());
  for (size_t i = 0; i < lens.size(); ++i) {
    p.segments[i].length = lens[i];
    p.segments[i].alignment = 8;
  }
  p.crc = ceph_crc32c(0, reinterpret_cast<unsigned char*>(&p), sizeof p - sizeof p.crc);
  return std::string(reinterpret_cast<char*>(&p), sizeof p);
}

class NetTest : public ::testing::Test {
 protected:
  explicit NetTest(rt::ReactorOptions o = {}) : r(o), listener(r, "127.0.0.1", 0) {
    addr.parse(("v2:127.0.0.1:" + std::to_string(listener.port())).c_str());
    srv = std::make_unique<net::Msgr2Server>(
        g_ctx.get(), &keys, entity_name_t::OSD(1), entity_addrvec_t(addr),
        [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
          got += m->get_type() == MSG_COMMAND;
          last = c;
          if (on_message) on_message(c, m);
          if (hold) held.push_back(std::move(m));
        });
    srv->set_authorizer_fn([this](int) -> AuthAuthorizer* {
      auto a = new AuthNoneAuthorizer;
      EntityName n;
      n.from_str(name);
      a->build_authorizer(n, 5);
      return a;
    });
    g_ctx->_conf.set_val_or_die("ms_connection_ready_timeout", "10");
  }

  // Run the server and f; the test ends when f does.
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

  // A socket to the server that has sent bytes.
  rt::Task<std::unique_ptr<net::TcpStream>> raw(std::string bytes) {
    int fd = co_await net::tcp_connect(r, addr.get_sockaddr(), addr.get_sockaddr_len());
    auto s = std::make_unique<net::TcpStream>(r, fd);
    ceph::bufferlist bl;
    bl.append(bytes);
    if (bl.length()) co_await s->write_all(bl);
    co_return s;
  }
  // The server closes s (what it still sends first is ignored) within limit.
  rt::Task<bool> closes(net::TcpStream& s, rt::Clock::duration limit) {
    auto end = rt::Clock::now() + limit;
    char buf[4096];
    while (rt::Clock::now() < end) {
      ssize_t k = ::recv(s.fd(), buf, sizeof buf, 0);
      if (k == 0 || (k < 0 && errno != EAGAIN)) co_return true;
      if (k < 0) co_await r.sleep_for(5ms);
    }
    co_return false;
  }
  // The server still serves: a message gets through.
  rt::Task<void> expect_serving() {
    uint64_t before = got;
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    c->send(ceph::make_message<MCommand>(uuid_d()));
    for (int i = 0; i < 400 && got == before; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, before + 1);
    c->close();
  }

  rt::Reactor r;
  net::TcpListener listener;
  entity_addr_t addr;
  KeyRing keys;
  std::unique_ptr<net::Msgr2Server> srv;
  uint64_t got = 0;
  std::weak_ptr<net::Msgr2Conn> last;  // the message in got came on it
  std::string name = "client.x";       // in our authorizers
  net::InSessions sessions;
  std::function<void(const std::shared_ptr<net::Msgr2Conn>&, const ceph::ref_t<Message>&)> on_message;
  // Declared before what holds messages: their shares go back to it.
  net::ClientBudget budget{1};
  bool hold = false;
  std::vector<ceph::ref_t<Message>> held;
};

// ------------------------------------------------------------ limits for clients

class LimitTest : public NetTest {
 protected:
  explicit LimitTest(rt::ReactorOptions o = {}) : NetTest(o) {}
  // In run(), first: what a client may cost.
  void limit(uint64_t messages, uint64_t bytes, std::function<void(net::ClientLimits&)> f = {}) {
    budget.attach(0);
    budget.set_caps(messages, bytes);
    net::ClientLimits l;
    l.budget = &budget;
    if (f) f(l);
    srv->set_client_limits(l);
  }
  static ceph::ref_t<Message> command(size_t data = 0) {
    auto m = ceph::make_message<MCommand>(uuid_d());
    ceph::bufferlist bl;
    bl.append(std::string(data, 'x'));
    m->set_data(bl);
    return m;
  }
  rt::Task<std::shared_ptr<net::Msgr2Conn>> peer(std::string who, bool read = true) {
    name = std::move(who);
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    if (read) c->start_reading();
    co_return c;
  }
  template <typename F>
  rt::Task<bool> until(F f, rt::Clock::duration limit = 3s) {
    for (auto end = rt::Clock::now() + limit; rt::Clock::now() < end;) {
      if (f()) co_return true;
      co_await r.sleep_for(2ms);
    }
    co_return f();
  }
  // Nothing is in use any more: all of the cap can be had (half for one message).
  bool all_back() {
    const auto cap = budget.caps();
    auto a = budget.try_take(cap.bytes / 2);
    return a && (cap.messages == 1 || budget.try_take(cap.bytes - cap.bytes / 2)) && budget.waiting() == 0;
  }
};

// The server's replies to ops: when they go to the socket.
class ReplyTest : public LimitTest {
 protected:
  // No limit by time, else a thread that loses its CPU for a while would write early.
  explicit ReplyTest(rt::ReactorOptions o = {.defer_us = 1u << 31}) : LimitTest(o) {}
  static ceph::ref_t<MOSDOp> op(int tid) {
    spg_t pg(pg_t(0, 1));
    return ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, 1, ""), pg, 1, 0, 0);
  }
  static void reply(net::Msgr2Conn& c, MOSDOp& op) {
    c.send(ceph::make_message<MOSDOpReply>(&op, 0, 1, CEPH_OSD_FLAG_ONDISK, true), net::answered(op));
  }
  std::vector<ceph::ref_t<MOSDOp>> ops;
  std::shared_ptr<net::Msgr2Conn> client, server;
  // A client with n ops under way, all read.
  rt::Task<void> begin(int n) {
    limit(0, 0);
    on_message = [this](auto& c, auto& m) {
      if (m->get_type() != CEPH_MSG_OSD_OP) return;
      server = c;
      ops.push_back(ceph::ref_cast<MOSDOp>(m));
    };
    client = co_await peer("client.x");
    for (int i = 0; i < n; ++i) client->send(op(i));
    EXPECT_TRUE(co_await until([&] { return ops.size() == size_t(n); }));
  }
  void end() {
    ops.clear();
    client->close();
    server->close();
    client = server = nullptr;
    on_message = {};
  }
};

TEST_F(ReplyTest, TheOnlyOpIsAnsweredAtOnce) {
  run([&]() -> rt::Task<void> {
    co_await begin(1);
    for (int i = 1; i <= 3; ++i) {
      const uint64_t w = server->writes();
      reply(*server, *ops.back());
      EXPECT_EQ(server->writes(), w + 1);
      // Its message may stay for a while: it counts no more.
      client->send(op(i));
      EXPECT_TRUE(co_await until([&] { return ops.size() == size_t(i + 1); }));
    }
    // An op that is dropped without an answer does not count, either.
    client->send(op(4));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 5; }));
    ops.erase(ops.begin() + 3);
    const uint64_t w = server->writes();
    reply(*server, *ops.back());
    EXPECT_EQ(server->writes(), w + 1);
    end();
  });
}

TEST_F(ReplyTest, SeveralOpsAreAnsweredInOneWrite) {
  run([&]() -> rt::Task<void> {
    co_await begin(5);
    uint64_t w = server->writes();
    // By tasks of their own, with one op left: at the end of the round.
    int ran = 0;
    for (int i = 0; i < 4; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        co_await r.yield();
        reply(*server, *ops[i]);
        if (++ran < 4) { EXPECT_EQ(server->writes(), w); }
      });
    while (ran < 4) co_await r.yield();
    co_await r.yield();
    EXPECT_EQ(server->writes(), w + 1);
    // The last one takes along what still waits, and nothing is left for later.
    client->send(op(5));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 6; }));
    reply(*server, *ops[4]);
    EXPECT_EQ(server->writes(), w + 1);
    reply(*server, *ops[5]);
    EXPECT_EQ(server->writes(), w + 2);
    EXPECT_EQ(net::Msgr2ConnTest::queued(*server), 0u);
    co_await r.yield();
    EXPECT_EQ(server->writes(), w + 2);
    // What is no reply to an op is collected with one op under way or none.
    server->send(command());
    EXPECT_EQ(server->writes(), w + 2);
    co_await r.yield();
    EXPECT_EQ(server->writes(), w + 3);
    end();
  });
}

// The same when the ops are answered on another core, for their PG is there: the
// replies come over together, and the first knows of the others. The only one is
// written at once here, too; and one that comes too late still counts down.
TEST_F(ReplyTest, AnswersFromAnotherCore) {
  std::atomic<rt::Reactor*> other{nullptr};
  std::thread t([&] {
    rt::Reactor o;
    o.keep_alive(true);
    other = &o;
    o.run();
  });
  while (!other) std::this_thread::yield();
  run([&]() -> rt::Task<void> {
    for (int n : {1, 2, 16}) {
      co_await begin(n);
      const uint64_t w = server->writes(), posts = r.posts();
      std::atomic<bool> done{false};
      uint64_t writes = 0;
      size_t queued = 1;
      other.load()->post([&] {
        for (auto& o : ops) reply(*server, *o);
        // Runs here after the batch, and before what that deferred.
        r.post([&] {
          writes = server->writes() - w;
          queued = net::Msgr2ConnTest::queued(*server);
          done = true;
        });
      });
      EXPECT_TRUE(co_await until([&] { return done.load(); }));
      EXPECT_EQ(writes, 1u) << n;
      EXPECT_EQ(queued, 0u) << n;
      EXPECT_EQ(r.posts(), posts + 2);
      end();
    }
    // The only op's reply is in the queue when send() returns; one of two waits for the
    // end of the round. What was batched before goes first.
    for (int n : {1, 2}) {
      co_await begin(n);
      std::vector<uint64_t> tids;
      on_message = [&](auto&, auto& m) { tids.push_back(m->get_tid()); };
      const uint64_t posts = r.posts();
      std::atomic<uint64_t> batched{9}, sent{9};
      other.load()->post([&] {
        auto first = command();
        first->set_tid(100);
        server->send(std::move(first));
        batched = r.posts() - posts;
        reply(*server, *ops[0]);
        sent = r.posts() - posts;
      });
      EXPECT_TRUE(co_await until([&] { return tids.size() == 2; }));
      EXPECT_EQ(batched, 0u);
      EXPECT_EQ(sent, n == 1 ? 2u : 0u);
      EXPECT_EQ(r.posts() - posts, n == 1 ? 2u : 1u);
      EXPECT_EQ(tids, (std::vector<uint64_t>{100, 0}));
      end();
    }
    co_await begin(2);
    auto count = net::Msgr2ConnTest::ops(*server);
    EXPECT_EQ(*count, 2);
    server->close();
    std::atomic<bool> done{false};
    other.load()->post([&] {
      for (int i = 0; i < 2; ++i) reply(*server, *ops[0]);  // (once only)
      r.post([&] { done = true; });
    });
    EXPECT_TRUE(co_await until([&] { return done.load(); }));
    EXPECT_EQ(*count, 1);
    ops.clear();
    EXPECT_EQ(*count, 0);
    end();
  });
  other.load()->post([&] { other.load()->stop(); });
  t.join();
}

// Ops that came together and are answered while they are read: there is always one
// under way at most, but more are here.
TEST_F(ReplyTest, OpsThatCameTogetherAreAnsweredTogether) {
  run([&]() -> rt::Task<void> {
    co_await begin(1);
    reply(*server, *ops[0]);
    ops.clear();
    const uint64_t w = server->writes();
    int answers = 0;
    on_message = [&](auto& c, auto& m) {
      if (m->get_type() == CEPH_MSG_OSD_OP) reply(*c, static_cast<MOSDOp&>(*m)), ++answers;
    };
    for (int i = 0; i < 20; ++i) client->send(op(i));  // (in one write)
    EXPECT_TRUE(co_await until([&] { return answers == 20; }));
    EXPECT_EQ(server->writes(), w + 1);
    EXPECT_EQ(net::Msgr2ConnTest::queued(*server), 0u);
    end();
  });
}

// With other ops under way a reply waits for 200 us, no longer.
class LateReplyTest : public ReplyTest {
 protected:
  LateReplyTest() : ReplyTest({}) {}
};
TEST_F(LateReplyTest, AReplyDoesNotWaitForALongRound) {
  run([&]() -> rt::Task<void> {
    co_await begin(2);
    const uint64_t w = server->writes();
    int ran = 0, before = -1;
    for (int i = 0; i < 16; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        co_await r.yield();
        if (i == 0) reply(*server, *ops[0]);
        if (server->writes() > w && before < 0) before = i;
        for (auto end = rt::Clock::now() + 110us; rt::Clock::now() < end;) {
        }
        ++ran;
      });
    while (ran < 16) co_await r.yield();
    EXPECT_GE(before, 1);
    EXPECT_LE(before, 2);  // (1: this thread lost its CPU for a while)
    EXPECT_EQ(server->writes(), w + 1);
    end();
  });
}

TEST_F(LimitTest, ReadingStopsAtTheCap) {
  run([&]() -> rt::Task<void> {
    for (auto [messages, bytes] : {std::pair<uint64_t, uint64_t>{3, 0}, {0, 3500}}) {
      limit(messages, bytes);
      hold = true;
      got = 0;
      auto a = co_await peer("client.x"), b = co_await peer("client.x");
      for (int i = 0; i < 5; ++i) {
        a->send(command(1000));
        b->send(command(1000));
      }
      EXPECT_TRUE(co_await until([&] { return got == 3; }));
      co_await r.sleep_for(50ms);
      EXPECT_EQ(got, 3u);
      EXPECT_EQ(budget.waiting(), 2u);
      // The cluster's own daemons do not wait.
      for (auto who : {"osd.1", "mon.a", "mgr.x"}) {
        const auto before = got;
        auto o = co_await peer(who);
        o->send(command(5000));
        EXPECT_TRUE(co_await until([&] { return got == before + 1; })) << who;
        EXPECT_FALSE(last.lock()->limited()) << who;
        held.pop_back();
        --got;
        o->close();
      }
      // One goes, the next comes.
      held.erase(held.begin());
      EXPECT_TRUE(co_await until([&] { return got == 4; }));
      co_await r.sleep_for(20ms);
      EXPECT_EQ(got, 4u);
      hold = false;
      held.clear();
      EXPECT_TRUE(co_await until([&] { return got == 10; }));
      EXPECT_TRUE(all_back());
      a->close();
      b->close();
      co_await r.sleep_for(10ms);
    }
  });
}

TEST_F(LimitTest, MessageLargerThanTheCap) {
  run([&]() -> rt::Task<void> {
    limit(0, 1000);
    auto a = co_await peer("client.x");
    hold = true;
    for (int i = 0; i < 5; ++i) a->send(command(3 << 20));
    for (uint64_t i = 2; i <= 5; ++i) {
      EXPECT_TRUE(co_await until([&] { return got == i; }));
      co_await r.sleep_for(20ms);
      EXPECT_EQ(got, i);  // two at a time: each counts for half
      held.erase(held.begin());
    }
    held.clear();
    EXPECT_TRUE(all_back());
    a->close();
  });
}

// A client's message may have so many bytes in all of its segments, in plain and in
// encrypted frames: one less and just as many get through.
TEST_F(LimitTest, LongestMessage) {
  run([&]() -> rt::Task<void> {
    constexpr uint64_t kMost = 200000;
    uint64_t length = 0;
    on_message = [&](auto&, auto& m) {
      length = sizeof(ceph_msg_header2) + m->get_payload().length() + m->get_middle().length() + m->get_data().length();
    };
    limit(0, 0);
    auto a = co_await peer("client.x");
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 1; }));
    const uint64_t rest = length;  // all but the data
    a->close();
    limit(0, 1 << 20, [](auto& l) { l.message = kMost; });
    for (bool secure : {false, true})
      for (int more : {-1, 0, 1}) {
        a = co_await peer("client.x");
        got = 0;
        auto note = on_message;
        if (secure) {
          on_message = [&](auto& c, auto&) { net::Msgr2ConnTest::encrypt(*a, *c); };
          a->send(command());
          EXPECT_TRUE(co_await until([&] { return got == 1; }));
          got = 0;
          on_message = note;
        }
        a->send(command(kMost - rest + more));
        if (more <= 0) {
          EXPECT_TRUE(co_await until([&] { return got == 1; })) << secure << more;
          EXPECT_EQ(length, kMost + more);
          a->send(command());  // it goes on
          EXPECT_TRUE(co_await until([&] { return got == 2; })) << secure << more;
          a->close();
        } else {
          EXPECT_TRUE(co_await until([&] { return a->closed(); })) << secure;
          EXPECT_EQ(got, 0u);
        }
        EXPECT_TRUE(co_await until([&] { return all_back(); })) << secure << more;
      }
    // The cluster's own daemons may send more.
    for (auto who : {"osd.1", "mon.a", "mgr.x"}) {
      got = 0;
      a = co_await peer(who);
      a->send(command(kMost * 2));
      EXPECT_TRUE(co_await until([&] { return got == 1; })) << who;
      a->close();
    }
    co_await expect_serving();
  });
}

// An op whose data is too much: it comes without it, and the connection goes on. (#225: it was closed. librados
// sends all ops again then, this one, too, so that neither it nor those behind it were ever answered.)
class TooLongOpTest : public LimitTest {
 protected:
  static constexpr uint64_t kMost = 1000000;
  static ceph::ref_t<MOSDOp> op(int tid, uint64_t data, size_t name = 1) {
    spg_t pg(pg_t(0, 1));
    auto m = ceph::make_message<MOSDOp>(7, tid, hobject_t(object_t(std::string(name, 'o')), "", CEPH_NOSNAP, 0, 1, ""), pg, 1, 0, 0);
    ceph::bufferlist bl;
    // (Not one byte over and over: the crc is to depend on the order of the pieces.)
    std::string piece(100003, 0);
    for (size_t i = 0; i < piece.size(); ++i) piece[i] = char(i * 7 + i / 251);
    for (uint64_t left = data; left > 0; left -= std::min<uint64_t>(left, piece.size()))
      bl.append(piece.data(), std::min<uint64_t>(left, piece.size()));
    OSDOp o;  // (as librados: the data is the op's)
    o.op.op = CEPH_OSD_OP_WRITE;
    o.op.extent.length = data;
    o.indata = std::move(bl);
    m->ops.push_back(std::move(o));
    m->set_retry_attempt(3);
    return m;
  }
  struct Got {
    ceph_tid_t tid;
    uint64_t data;
    bool too_long;
    int64_t used;  // of the budget, by all
  };
  std::vector<Got> ops;
  uint64_t rest = 0;  // what an op has besides its data
  void note(const ceph::ref_t<Message>& m) {
    if (m->get_type() != CEPH_MSG_OSD_OP) return;
    auto& o = static_cast<MOSDOp&>(*m);
    ops.push_back({o.get_tid(), o.get_data_len(), net::too_long(o), budget.used().bytes});
    rest = sizeof(ceph_msg_header2) + o.get_payload().length() + o.get_middle().length();
    o.finish_decode();  // what is needed for an answer is there
    EXPECT_EQ(o.get_retry_attempt(), 3);
    EXPECT_EQ(o.get_oid().name, "o");
    EXPECT_EQ(o.ops.at(0).indata.length(), o.get_data_len());
  }
  // A client; secure: what it sends is encrypted from its second message on.
  rt::Task<std::shared_ptr<net::Msgr2Conn>> client(bool secure) {
    auto a = co_await peer("client.x");
    on_message = [this, a, secure](auto& c, auto&) { if (secure) net::Msgr2ConnTest::encrypt(*a, *c); };
    const auto before = got;
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == before + 1; }));
    on_message = [this](auto&, auto& m) { note(m); };
    ops.clear();
    co_return a;
  }
  // What comes behind the data (secure: with the tag).
  static int64_t end_of_frame(bool secure) {
    return secure ? sizeof(v2::epilogue_secure_rev1_block_t) + 16 : sizeof(v2::epilogue_crc_rev1_block_t);
  }
  // How much data an op may have to be just as long as is allowed.
  rt::Task<uint64_t> fits() {
    limit(0, 0);
    auto a = co_await client(false);
    a->send(op(1, 1));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 1; }));
    a->close();
    co_return kMost - rest;
  }
};

TEST_F(TooLongOpTest, ComesWithoutItsData) {
  run([&]() -> rt::Task<void> {
    const uint64_t most = co_await fits();
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    for (bool secure : {false, true}) {
      auto a = co_await client(secure);
      // Around the limit, around whole pieces of 256 KiB and blocks of the cipher, and far more.
      std::vector<uint64_t> lens = {most - 1, most, most + 1, most + 2, most + 15, most + 16, most + 17};
      for (uint64_t n : {4u, 5u, 32u})
        for (int d : {-16, -1, 0, 1, 16}) lens.push_back(n * (256 << 10) + d);
      lens.push_back(200 << 20);
      int tid = 0;
      for (uint64_t n : lens) {
        ops.clear();
        a->send(op(++tid, n));
        a->send(op(++tid, 10));  // it goes on
        EXPECT_TRUE(co_await until([&] { return ops.size() == 2; }, 20s)) << secure << " " << n;
        if (ops.size() != 2) break;
        EXPECT_EQ(ops[0].tid, ceph_tid_t(tid - 1));
        EXPECT_EQ(ops[0].data, n);
        EXPECT_EQ(ops[0].too_long, n > most) << n;
        EXPECT_FALSE(ops[1].too_long);
        EXPECT_EQ(ops[1].data, 10u);
      }
      EXPECT_FALSE(a->closed());
      a->close();
      EXPECT_TRUE(co_await until([&] { return all_back(); })) << secure;
    }
    co_await expect_serving();
  });
}

// It counts for what is kept of it, however long it is, and so many at once take no more.
TEST_F(TooLongOpTest, TakesNoMemory) {
  run([&]() -> rt::Task<void> {
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    for (bool secure : {false, true}) {
      auto a = co_await client(secure);
      hold = true;
      for (int i = 0; i < 20; ++i) a->send(op(i, 20 << 20));
      EXPECT_TRUE(co_await until([&] { return ops.size() == 20; }, 20s));
      EXPECT_GE(budget.used().bytes, 20 * (256 << 10));
      EXPECT_LE(budget.used().bytes, 20 * (300 << 10) + (8 << 20));  // (and what the core has in stock)
      std::set<const char*> buffers;
      for (auto& m : held)
        if (m->get_type() == CEPH_MSG_OSD_OP)
          for (auto& b : m->get_data().buffers()) buffers.insert(b.raw_c_str());
      EXPECT_EQ(buffers.size(), 20u);  // one for each
      hold = false;
      held.clear();
      a->close();
      EXPECT_TRUE(co_await until([&] { return all_back(); }));
    }
  });
}

// With the budget used up it waits as any other, which is no stop of the client's; the others go on after it.
TEST_F(TooLongOpTest, WaitsForItsShare) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.message = kMost, l.stalled = 150ms; });
    auto a = co_await client(false);
    auto b = co_await peer("client.x");
    hold = true;
    a->send(op(1, 10));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 1; }));
    b->send(op(2, 5 << 20));
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    co_await r.sleep_for(600ms);
    EXPECT_FALSE(b->closed());
    EXPECT_EQ(ops.size(), 1u);
    hold = false;
    held.clear();
    EXPECT_TRUE(co_await until([&] { return ops.size() == 2; }));
    EXPECT_TRUE(ops.back().too_long);
    // Gone while it waits, and closed by us.
    hold = true;
    a->send(op(3, 10));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 3; }));
    b->send(op(4, 5 << 20));
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    b->close();
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 0; }));
    hold = false;
    held.clear();
    a->close();
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
  });
}

// The client stops in the middle, or its connection ends there.
TEST_F(TooLongOpTest, StopsInTheMiddle) {
  run([&]() -> rt::Task<void> {
    limit(0, 100 << 20, [](auto& l) { l.message = kMost, l.stalled = 300ms; });
    for (bool secure : {false, true}) {
      // Counted from the end if negative. In the header (secure: it comes with the preamble, 96 bytes in all),
      // after it, in the front, in the data; before the last byte of the data, after it, and before the end's last.
      const int64_t end = end_of_frame(secure);
      for (int64_t n : std::vector<int64_t>{secure ? 96 : 40, secure ? 97 : 77, 120, 300000, -end - 1, -end, -end + 1, -1})
        for (bool gone : {false, true}) {
          auto a = co_await client(secure);
          auto m = net::Msgr2ConnTest::frame(*a, op(1, 3 << 20));
          net::Msgr2ConnTest::send_raw(*a, m.to_str().substr(0, n < 0 ? m.length() + n : n));
          co_await r.sleep_for(20ms);
          EXPECT_FALSE(a->closed()) << secure << n;
          if (gone) a->close();
          EXPECT_TRUE(co_await until([&] { return a->closed(); })) << secure << n;
          EXPECT_TRUE(ops.empty()) << secure << n;
          EXPECT_TRUE(co_await until([&] { return last.expired() && all_back(); })) << secure << n;
        }
    }
    co_await expect_serving();
  });
}

// Only its data may be too much, and only an op's. A damaged one is no op, and neither is one that the sender gave up.
TEST_F(TooLongOpTest, OthersCloseTheConnection) {
  run([&]() -> rt::Task<void> {
    const uint64_t most = co_await fits();
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    for (bool secure : {false, true})
      for (int what = 0; what < 7; ++what) {
        auto a = co_await client(secure);
        auto m = op(1, most + 1);
        if (what == 0) {  // its front
          m = op(1, 1, kMost);
        } else if (what == 1) {
          a->send(command(kMost));
        }
        // Where in the frame a byte is changed: the header, the front, the first and the last piece, the end.
        const size_t at[] = {0, 0, 40, 120, 1000, kMost - 100, 0};
        if (what == 0) a->send(std::move(m));
        else if (what > 1) net::Msgr2ConnTest::send_damaged(*a, std::move(m), what == 6 ? SIZE_MAX : at[what]);
        EXPECT_TRUE(co_await until([&] { return a->closed(); })) << secure << what;
        EXPECT_TRUE(ops.empty()) << secure << what;
        EXPECT_TRUE(co_await until([&] { return all_back(); })) << secure << what;
      }
    // Given up at its end: nothing comes of it, and the connection goes on.
    auto a = co_await client(false);
    net::Msgr2ConnTest::send_aborted(*a, op(1, most + 1));
    a->send(op(2, 10));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 1; }));
    EXPECT_EQ(ops[0].tid, 2u);
    a->close();
    co_await expect_serving();
  });
}

// Several at once, faster than they are read: the timers and other clients of the core go on. (While each only
// let other ready tasks run, the reactor's pass went on for as long as any of them had data in its socket.)
TEST_F(TooLongOpTest, OthersGoOnMeanwhile) {
  // From threads: what sends on this core cannot be ahead of what reads there.
  auto send_all = [](int fd, const ceph::bufferlist& bl) {
    for (auto& b : bl.buffers())
      for (size_t at = 0; at < b.length();) {
        const ssize_t k = ::send(fd, b.c_str() + at, b.length() - at, MSG_NOSIGNAL);
        pollfd p{fd, POLLOUT, 0};
        if (k > 0) at += k;
        else if (errno != EAGAIN || ::poll(&p, 1, 10000) <= 0) return;
      }
  };
  run([&]() -> rt::Task<void> {
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    constexpr int kClients = 4;
    constexpr uint64_t kPiece = 256 << 10;
    for (bool secure : {false, true}) {
      const uint64_t data = secure ? 64 << 20 : 200 << 20, pieces = data / kPiece;
      std::vector<std::shared_ptr<net::Msgr2Conn>> conns, servers;
      std::vector<ceph::bufferlist> frames;
      ceph::bufferptr part(1 << 20);
      std::memset(part.c_str(), 'x', part.length());
      for (int i = 0; i < kClients; ++i) {
        conns.push_back(co_await client(secure));
        servers.push_back(last.lock());
        auto m = op(1, 0);
        for (uint64_t n = 0; n < data; n += part.length()) m->ops[0].indata.append(part);
        m->ops[0].op.extent.length = data;
        frames.push_back(net::Msgr2ConnTest::frame(*conns.back(), std::move(m)));
      }
      auto small = co_await client(secure);
      int long_ones = 0;
      uint64_t small_ones = 0, ticks = 0, most = 0;
      bool end = false;
      int tasks = 2;
      on_message = [&](auto&, auto& m) {
        note(m);
        if (ops.back().too_long) ++long_ones;
        else if (++small_ones, long_ones == 0) small->send(op(100, 10));  // the next one
      };
      rt::spawn_fn([&]() -> rt::Task<void> {
        for (; !end; ++ticks) co_await r.sleep_for(1us);
        --tasks;
      });
      // How much is read in one pass of the reactor.
      rt::spawn_fn([&]() -> rt::Task<void> {
        for (uint64_t before = 0; !end;) {
          uint64_t now = 0;
          for (auto& c : servers) now += net::Msgr2ConnTest::received(*c);
          if (before) most = std::max(most, now - before);
          before = now;
          co_await r.yield_idle(rt::Clock::duration::zero());
        }
        --tasks;
      });
      small->send(op(100, 10));
      std::vector<std::thread> threads;
      for (int i = 0; i < kClients; ++i)
        threads.emplace_back(send_all, net::Msgr2ConnTest::fd(*conns[i]), std::cref(frames[i]));
      EXPECT_TRUE(co_await until([&] { return long_ones == kClients; }, 20s)) << secure;
      end = true;
      EXPECT_TRUE(co_await until([&] { return tasks == 0; }));
      for (auto& t : threads) t.join();
      // One piece of each, and what is read ahead. (No times: how long a pass takes is up to the machine.)
      EXPECT_LE(most, 2 * kClients * (kPiece + (64 << 10))) << secure;
      EXPECT_GE(ticks, pieces / 4) << secure;
      EXPECT_GE(small_ones, pieces / 16) << secure;
      small->close();
      for (auto& c : conns) c->close();
      servers.clear();
      EXPECT_TRUE(co_await until([&] { return all_back(); })) << secure;
    }
    co_await expect_serving();
  });
}

// The connection is closed while the last piece's turn is over, with the frame's end and the next message read
// ahead: neither the op nor that message comes any more.
TEST_F(TooLongOpTest, ClosedAfterTheLastPiece) {
  run([&]() -> rt::Task<void> {
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    for (bool secure : {false, true}) {
      auto a = co_await client(secure);
      auto server = last.lock();
      const auto before = net::Msgr2ConnTest::received(*server), commands = got;
      // (The last piece is so short that it is read by way of the stream's own buffer.)
      auto all = net::Msgr2ConnTest::frame(*a, op(1, 5 * (256 << 10) + 10)).to_str();
      const size_t part = all.size() - end_of_frame(secure) - 1;
      all += net::Msgr2ConnTest::frame(*a, command()).to_str();
      net::Msgr2ConnTest::send_raw(*a, all.substr(0, part));
      EXPECT_TRUE(co_await until([&] { return net::Msgr2ConnTest::received(*server) == before + part; }));
      net::Msgr2ConnTest::send_raw(*a, all.substr(part));  // (in one write, and read by one)
      for (auto end = rt::Clock::now() + 3s; net::Msgr2ConnTest::received(*server) < before + all.size();) {
        if (rt::Clock::now() > end) break;
        co_await r.yield_idle(rt::Clock::duration::zero());
      }
      EXPECT_TRUE(ops.empty()) << secure << ": the test came too late";
      server->close();
      co_await r.sleep_for(20ms);
      EXPECT_TRUE(ops.empty()) << secure;
      EXPECT_EQ(got, commands) << secure;
      a->close();
      server = nullptr;
      EXPECT_TRUE(co_await until([&] { return last.expired() && all_back(); })) << secure;
    }
    co_await expect_serving();
  });
}

// Without crcs of the data (ms_crc_data=false) there are none to look at, as for any other op.
TEST_F(TooLongOpTest, WithoutCrcs) {
  g_ctx->_conf.set_val_or_die("ms_crc_data", "false");
  run([&]() -> rt::Task<void> {
    const uint64_t most = co_await fits();
    limit(0, 100 << 20, [](auto& l) { l.message = kMost; });
    auto a = co_await client(false);
    ceph_tid_t tid = 0;
    for (uint64_t n : {uint64_t(5000), most, most + 1, uint64_t(3 << 20)})
      for (bool damaged : {false, true}) {
        ops.clear();
        if (damaged) net::Msgr2ConnTest::send_damaged(*a, op(++tid, n), 2000);  // (in its data)
        else a->send(op(++tid, n));
        a->send(op(++tid, 10));
        EXPECT_TRUE(co_await until([&] { return ops.size() == 2; })) << n << damaged;
        if (ops.size() != 2) break;
        EXPECT_EQ(ops[0].tid, tid - 1);
        EXPECT_EQ(ops[0].data, n);
        EXPECT_EQ(ops[0].too_long, n > most) << n;
      }
    EXPECT_FALSE(a->closed());
    if (a->closed()) co_return;  // (nothing to change in a frame that is not made)
    // The preamble has a crc of its own, and the end is still looked at.
    net::Msgr2ConnTest::send_aborted(*a, op(++tid, most + 1));
    ops.clear();
    a->send(op(++tid, 10));
    EXPECT_TRUE(co_await until([&] { return ops.size() == 1; }));
    EXPECT_EQ(ops.at(0).tid, tid);
    a->close();
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
  });
  g_ctx->_conf.set_val_or_die("ms_crc_data", "true");
}

// The cluster's own daemons, and clients without a limit, send as much as they like.
TEST_F(TooLongOpTest, NotForDaemons) {
  run([&]() -> rt::Task<void> {
    for (const std::string who : {"osd.1", "client.x"}) {
      limit(0, 100 << 20, [&](auto& l) { l.message = who == "osd.1" ? kMost : 0; });
      auto a = co_await peer(who);
      ops.clear();
      on_message = [this](auto&, auto& m) { note(m); };
      a->send(op(1, 3 << 20));
      EXPECT_TRUE(co_await until([&] { return ops.size() == 1; })) << who;
      EXPECT_FALSE(ops.at(0).too_long) << who;
      EXPECT_EQ(ops.at(0).data, 3u << 20) << who;
      a->close();
    }
  });
}

// Refused by its preamble alone: nothing of the message comes after it.
TEST_F(LimitTest, TooLongByThePreamble) {
  run([&]() -> rt::Task<void> {
    constexpr uint32_t kMost = 100000, kHeader = sizeof(ceph_msg_header2), kAll = UINT32_MAX;
    limit(1, 0, [](auto& l) { l.message = kMost; });
    auto refused = [&](const char* who, std::vector<uint32_t> lens) -> rt::Task<bool> {
      auto a = co_await peer(who);
      net::Msgr2ConnTest::send_raw(*a, message_preamble(lens));
      const bool closed = co_await until([&] { return a->closed(); }, 100ms);
      a->close();
      EXPECT_TRUE(co_await until([&] { return all_back(); }));
      co_return closed;
    };
    const uint32_t rest = kMost - kHeader;
    EXPECT_FALSE(co_await refused("client.x", {kHeader, 0, 0, rest}));
    EXPECT_FALSE(co_await refused("client.x", {kHeader, rest - 20, 10, 10}));
    for (std::vector<uint32_t> lens : std::vector<std::vector<uint32_t>>{
             {kMost + 1}, {kHeader, rest + 1}, {kHeader, 0, rest + 1}, {kHeader, rest + 1, 0, 1}, {kHeader + 1, 0, 0, rest},
             {kHeader, 0, 0, kAll}, {kAll, kAll, kAll, kAll}, {kHeader, 1u << 31, 1u << 31, 1}})
      EXPECT_TRUE(co_await refused("client.x", lens)) << lens.size() << " segments, the last " << lens.back();
    // Too much only in the last: what it is decides, and that comes next.
    EXPECT_FALSE(co_await refused("client.x", {kHeader, 0, 0, rest + 1}));
    EXPECT_FALSE(co_await refused("client.x", {kHeader, rest - 20, 10, 11}));
    // Without a limit for clients, and for an OSD: what the format has room for. (One that is not
    // refused waits for the second segment, so that there is never a buffer for the last.)
    limit(1, 0);
    for (auto who : {"client.x", "osd.1"}) {
      EXPECT_FALSE(co_await refused(who, {kHeader, 16, 0, kAll - 4096 - kHeader - 16})) << who;
      EXPECT_TRUE(co_await refused(who, {kHeader, 16, 0, kAll - 4096 - kHeader - 16 + 1})) << who;
      EXPECT_TRUE(co_await refused(who, {kHeader, 1u << 31, 1u << 31, 1})) << who;
      EXPECT_TRUE(co_await refused(who, {kAll, kAll, kAll, kAll})) << who;
    }
    co_await expect_serving();
  });
}

// In secure mode a segment is decrypted by one call, whose length is an int. By the preamble
// alone: one that is not refused waits for the segment before, so there is no buffer of 2 GiB.
TEST_F(LimitTest, LongestSecureSegment) {
  run([&]() -> rt::Task<void> {
    constexpr uint32_t kHeader = sizeof(ceph_msg_header2), kMost = 0x7FFFFFF0;  // (a multiple of 16, as on the wire)
    limit(0, 0);
    auto refused = [&](const char* who, bool secure, std::vector<uint32_t> lens) -> rt::Task<bool> {
      auto a = co_await peer(who);
      if (secure) {
        on_message = [&](auto& c, auto&) { net::Msgr2ConnTest::encrypt(*a, *c); };
        const auto before = got;
        a->send(command());
        EXPECT_TRUE(co_await until([&] { return got == before + 1; }));
        on_message = nullptr;
        net::Msgr2ConnTest::send_secure_preamble(*a, message_preamble(lens));
      } else {
        net::Msgr2ConnTest::send_raw(*a, message_preamble(lens));
      }
      const bool closed = co_await until([&] { return a->closed(); }, 100ms);
      a->close();
      EXPECT_TRUE(co_await until([&] { return all_back(); }));
      co_return closed;
    };
    for (auto who : {"client.x", "osd.1"}) {
      for (uint32_t n : {kMost - 1, kMost}) {
        EXPECT_FALSE(co_await refused(who, true, {kHeader, 16, 0, n})) << who << n;
        EXPECT_FALSE(co_await refused(who, true, {kHeader, 16, n, 0x7FFF0000})) << who << n;  // the sum may be more
      }
      for (uint32_t n : {kMost + 1, uint32_t(INT32_MAX), 1u << 31, 3u << 30}) {
        EXPECT_TRUE(co_await refused(who, true, {kHeader, 16, 0, n})) << who << n;
        EXPECT_TRUE(co_await refused(who, true, {kHeader, 16, n, 16})) << who << n;
        EXPECT_TRUE(co_await refused(who, true, {kHeader, n})) << who << n;
        EXPECT_FALSE(co_await refused(who, false, {kHeader, 16, 0, n})) << who << n;  // plain: nothing to decrypt
      }
      EXPECT_TRUE(co_await refused(who, true, {3u << 30, 16})) << who;
    }
    co_await expect_serving();
  });
}

// The log names one refused message in so long, for all servers (cores) that share the time.
TEST_F(LimitTest, SaidOnceInAWhile) {
  const auto t = rt::Clock::now();
  net::OnceIn say(10s);
  EXPECT_TRUE(say.due(t));  // the first, at once
  EXPECT_FALSE(say.due(t));
  EXPECT_FALSE(say.due(t + 10s - 1ns));
  EXPECT_TRUE(say.due(t + 10s));
  EXPECT_FALSE(say.due(t + 20s - 1ns));  // from the last one that was said
  EXPECT_FALSE(say.due(t));              // a core whose time was read before
  EXPECT_TRUE(say.due(t + 1h));
  EXPECT_TRUE(net::OnceIn(10s).due(rt::Clock::time_point{}));  // right after the machine's start
  // Many at once: one of them, in each interval.
  std::atomic<int> said = 0;
  {
    std::vector<std::jthread> all;
    for (int i = 0; i < 8; ++i)
      all.emplace_back([&] { for (int n = 1; n <= 1000; ++n) said += say.due(t + 1h + 10s * n); });
  }
  EXPECT_LE(said, 1000);
  EXPECT_GE(said, 1);
  for (int n = 1001; n <= 1200; ++n) {
    said = 0;
    std::vector<std::jthread> all;
    for (int i = 0; i < 4; ++i) all.emplace_back([&] { said += say.due(t + 1h + 10s * n); });
    all.clear();
    EXPECT_EQ(said, 1);
  }
  // A connection asks before it says so, and is closed either way.
  run([&]() -> rt::Task<void> {
    net::OnceIn shared(1h);
    limit(0, 0, [&](auto& l) { l.message = 1000; l.say_too_long = &shared; });
    for (int i = 0; i < 2; ++i) {
      auto a = co_await peer("client.x");
      a->send(command(1000));
      EXPECT_TRUE(co_await until([&] { return a->closed(); }));
      EXPECT_FALSE(shared.due(rt::Clock::now()));
    }
    limit(0, 0);  // (shared goes)
    // Clients and OSDs apart: neither keeps the other's line out of the log.
    const uint32_t n = UINT32_MAX;
    for (const std::string who : {"client.x", "osd.1"}) {
      net::OnceIn clients(1h), peers(1h);
      limit(0, 0, [&](auto& l) { l.message = 1000; l.say_too_long = &clients; l.say_peer_too_long = &peers; });
      auto a = co_await peer(who);
      net::Msgr2ConnTest::send_raw(*a, message_preamble({sizeof(ceph_msg_header2), 0, 0, n}));
      EXPECT_TRUE(co_await until([&] { return a->closed(); })) << who;
      EXPECT_EQ(clients.due(rt::Clock::now()), who == "osd.1") << who;
      EXPECT_EQ(peers.due(rt::Clock::now()), who != "osd.1") << who;
      limit(0, 0);
    }
    co_await expect_serving();
  });
}

// Lengths that wrap around in 32 bits once they are padded: nothing was read for them,
// and in secure mode an assert in Ceph's frame code ended the process.
TEST_F(LimitTest, LengthsThatWrap) {
  run([&]() -> rt::Task<void> {
    constexpr uint32_t kHeader = sizeof(ceph_msg_header2);
    limit(0, 1 << 20);
    for (bool secure : {true, false})
      for (auto who : {"client.x", "osd.1"})
        for (uint32_t n : {0xFFFFFFF1u, 0xFFFFFFFCu, 0xFFFFFFFFu, 0xFFFFFFF0u})
          for (size_t segments = 1; segments <= 4; ++segments) {
            std::vector<uint32_t> lens(segments, 0);
            lens[0] = kHeader;
            lens.back() = n;
            auto a = co_await peer(who);
            if (secure) {
              on_message = [&](auto& c, auto&) { net::Msgr2ConnTest::encrypt(*a, *c); };
              const auto before = got;
              a->send(command());
              EXPECT_TRUE(co_await until([&] { return got == before + 1; }));
              on_message = nullptr;
              net::Msgr2ConnTest::send_secure_preamble(*a, message_preamble(lens));
            } else {
              net::Msgr2ConnTest::send_raw(*a, message_preamble(lens));
            }
            EXPECT_TRUE(co_await until([&] { return a->closed(); }, 1s))
                << (secure ? "secure, " : "plain, ") << who << ", segment " << segments << " of " << n;
            a->close();
          }
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
    co_await expect_serving();
  });
}

// It does not wait for a share first, and others are served meanwhile. The limit as it is now counts, not the one
// when the client connected.
TEST_F(LimitTest, TooLongWithNothingLeft) {
  run([&]() -> rt::Task<void> {
    limit(1, 0);
    auto a = co_await peer("client.x"), b = co_await peer("client.x");
    hold = true;
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 1; }));
    limit(1, 0, [](auto& l) { l.message = 1000; });
    b->send(command(1000));
    EXPECT_TRUE(co_await until([&] { return b->closed(); }));
    EXPECT_FALSE(a->closed());
    EXPECT_EQ(budget.waiting(), 0u);
    hold = false;
    held.clear();
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 2; }));
    a->close();
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
  });
}

// Between the authentication and the end of the handshake, from anybody.
TEST_F(NetTest, LongFrameInTheHandshake) {
  run([&]() -> rt::Task<void> {
    entity_addrvec_t many;
    for (int i = 0; i < 1000; ++i) many.v.push_back(addr);
    for (const char* who : {"client.x", "osd.1"}) {
      name = who;
      srv->set_myaddrs(many);  // (CLIENT_IDENT has them)
      bool failed = false;
      try {
        co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
      } catch (const net::NetError&) {
        failed = true;
      }
      EXPECT_TRUE(failed) << who;
      srv->set_myaddrs(entity_addrvec_t(addr));
      co_await expect_serving();
    }
  });
}

// What an op needs for its reply counts, too.
TEST_F(LimitTest, ChargeMore) {
  run([&]() -> rt::Task<void> {
    limit(0, 100000);
    auto a = co_await peer("client.x");
    hold = true;
    on_message = [](auto&, auto& m) { net::charge_more(*m, 200000); };
    for (int i = 0; i < 3; ++i) a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 2; }));
    co_await r.sleep_for(20ms);
    EXPECT_EQ(got, 2u);  // (half of the cap for each)
    held.clear();
    EXPECT_TRUE(co_await until([&] { return got == 3; }));
    held.clear();
    EXPECT_TRUE(all_back());
    a->close();
    auto o = co_await peer("osd.1");  // no share: nothing happens
    o->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 4; }));
    o->close();
  });
}

// The client is gone, while its connection waits for a share and is not read.
TEST_F(LimitTest, HangUpWhileStopped) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.stalled = 600ms; });
    hold = true;
    auto a = co_await peer("client.x"), b = co_await peer("client.x");
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 1; }));
    b->send(command());
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    b->close();
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 0; }));
    held.clear();
    co_await r.sleep_for(20ms);
    EXPECT_EQ(got, 1u);
    EXPECT_TRUE(all_back());
    // Closed on our side while it waits.
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 2; }));
    auto ours = last;
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    ours.lock()->close();
    EXPECT_EQ(budget.waiting(), 0u);
    held.clear();
    EXPECT_TRUE(co_await until([&] { return ours.expired(); }));
    EXPECT_TRUE(all_back());
    a->close();
  });
}

// The same with more than the sockets hold: the end of its stream does not get here. A small one behind it in
// the line, for which there is room, comes in all the same, with nothing given back. In front: a message, or an op
// that is too long. A client that is still there keeps its place, and its connection.
TEST_F(LimitTest, GoneWithMuchUnsentHoldsUpNobody) {
  run([&]() -> rt::Task<void> {
    constexpr uint64_t kMost = 1000000;
    for (bool too_long : {false, true})
      for (bool secure : {false, true}) {
        SCOPED_TRACE(std::string(too_long ? "too long" : "a message") + (secure ? ", secure" : ""));
        const uint64_t cap = too_long ? 1 << 20 : 80 << 20;
        limit(0, cap, [&](auto& l) { l.stalled = 600ms, l.message = too_long ? kMost : 0; });
        got = 0;
        auto a = co_await peer("client.x"), c = co_await peer("client.x");
        auto b = co_await peer("client.x", !secure);
        if (secure) {
          on_message = [&](auto& s, auto&) { net::Msgr2ConnTest::encrypt_both(*b, *s); };
          b->send(command());
          EXPECT_TRUE(co_await until([&] { return got == 1; }));
          on_message = {};
          got = 0;
        }
        hold = true;
        a->send(command(cap / 2));                                      // (half of the cap)
        a->send(command(too_long ? cap / 2 - (200 << 10) : cap / 4));  // 200 KiB are free, or 20 MiB
        EXPECT_TRUE(co_await until([&] { return got == 2; }));
        ceph::ref_t<Message> large = command(30 << 20);
        if (too_long) {
          spg_t pg(pg_t(0, 1));
          auto op = ceph::make_message<MOSDOp>(7, 1, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, 1, ""), pg, 1, 0, 0);
          OSDOp o;
          o.op.op = CEPH_OSD_OP_WRITE;
          o.indata.append(std::string(30 << 20, 'x'));
          op->ops.push_back(std::move(o));
          large = op;
        }
        b->send(large);
        EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
        c->send(command(10));
        EXPECT_TRUE(co_await until([&] { return budget.waiting() == 2; }));
        co_await r.sleep_for(200ms);
        EXPECT_EQ(budget.waiting(), 2u);  // in the order they came
        EXPECT_FALSE(b->closed());
        EXPECT_EQ(got, 2u);
        b->close();
        EXPECT_TRUE(co_await until([&] { return got == 3; }));
        EXPECT_EQ(budget.waiting(), 0u);
        hold = false;
        held.clear();
        a->close();
        c->close();
        EXPECT_TRUE(co_await until([&] { return all_back(); }));
        if (HasFailure()) co_return;
      }
  });
}

// Its machine is gone while it waits: closed after the time in which a peer must take something, not
// when TCP gives up what it sends (a quarter of an hour).
TEST_F(LimitTest, MachineGoneWhileItWaits) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.stalled = 600ms; });
    hold = true;
    auto a = co_await peer("client.x"), b = co_await peer("client.x");
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 1; }));
    b->send(command());
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    co_await r.sleep_for(1s);
    EXPECT_EQ(budget.waiting(), 1u);  // (it answers)
    net::Msgr2ConnTest::deafen(*b);
    co_await r.sleep_for(300ms);
    EXPECT_EQ(budget.waiting(), 1u);
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 0; }));
    held.clear();
    a->close();
    b->close();
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
    EXPECT_EQ(got, 1u);
  });
}

// It waits while replies to it are under way, all of them with the kernel: once it reads nothing, and is closed like
// any other that takes nothing for so long; once it reads slowly, and stays, for longer than that time.
TEST_F(LimitTest, WaitsWithRepliesUnderWay) {
  run([&]() -> rt::Task<void> {
    constexpr auto kStalled = 1000ms;
    limit(1, 0, [&](auto& l) { l.stalled = kStalled; });
    for (bool reads : {false, true}) {
      SCOPED_TRACE(reads ? "reads slowly" : "reads nothing");
      got = 0;
      std::weak_ptr<net::Msgr2Conn> ours;
      on_message = [&](auto& c, auto&) {
        ours = c;
        const int most = 1 << 20;  // (as much as the kernel allows: the reply is to fit)
        setsockopt(net::Msgr2ConnTest::fd(*c), SOL_SOCKET, SO_SNDBUF, &most, sizeof most);
        c->send(command(300 << 10));
      };
      auto a = co_await peer("client.x"), b = co_await peer("client.x", false);
      const int fd = net::Msgr2ConnTest::fd(*b), small = 16 << 10;
      setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
      b->send(command());
      EXPECT_TRUE(co_await until([&] { return got == 1; }));
      on_message = {};
      hold = true;
      a->send(command());
      EXPECT_TRUE(co_await until([&] { return got == 2; }));
      b->send(command());
      EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
      const auto began = rt::Clock::now();
      auto under_way = [&] {  // and nothing is queued with us
        auto c = ours.lock();
        return c && net::Msgr2ConnTest::queued(*c) == 0 && net::Msgr2ConnTest::under_way(*c) > 0;
      };
      EXPECT_TRUE(under_way()) << "this tests nothing";
      if (reads) {
        // Some 500 KB/s. (Its machine tells of free room only when all of this small buffer is free. So the time
        // between two such news is what counts, and is to be well below the time allowed.) More replies come,
        // before all is taken.
        char buf[16 << 10];
        auto last = began;
        while (rt::Clock::now() < began + 3 * kStalled) {
          auto c = ours.lock();
          if (!c) break;
          if (net::Msgr2ConnTest::under_way(*c) < (150 << 10)) c->send(command(100 << 10));
          c.reset();
          if (under_way()) last = rt::Clock::now();
          (void)!::recv(fd, buf, sizeof buf, MSG_DONTWAIT);
          co_await r.sleep_for(30ms);
        }
        EXPECT_GT(last - began, 2 * kStalled) << "nothing was under way: this tests nothing";
        EXPECT_FALSE(ours.expired());
        EXPECT_EQ(budget.waiting(), 1u);
        hold = false;
        held.clear();
        EXPECT_TRUE(co_await until([&] { return got == 3; }));  // its turn comes
      } else {
        co_await r.sleep_for(kStalled / 2);
        EXPECT_EQ(budget.waiting(), 1u);
        EXPECT_TRUE(co_await until([&] { return ours.expired(); }));
        EXPECT_GT(rt::Clock::now() - began, kStalled);
        EXPECT_EQ(budget.waiting(), 0u);
        hold = false;
        held.clear();
        EXPECT_EQ(got, 2u);
      }
      a->close();
      b->close();
      EXPECT_TRUE(co_await until([&] { return all_back(); }));
      if (HasFailure()) co_return;
    }
  });
}

// What it is sent while it waits says which of its messages we have handled: not the one that waits.
TEST_F(LimitTest, WaitsAndIsToldWhatWasHandled) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.stalled = 600ms; });
    auto a = co_await peer("client.x"), b = co_await peer("client.x", false);
    for (uint64_t i = 1; i <= 3; ++i) {
      b->send(command());
      EXPECT_TRUE(co_await until([&] { return got == i; }));
    }
    hold = true;
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 4; }));
    b->send(command());
    EXPECT_TRUE(co_await until([&] { return budget.waiting() == 1; }));
    // Nothing else comes for it: frames of one segment, each with a checksum behind it.
    constexpr size_t kFrame = sizeof(v2::preamble_block_t) + sizeof(ceph_le64) + sizeof(ceph_le32);
    std::string came;
    EXPECT_TRUE(co_await until([&] {
      char buf[4096];
      if (auto n = ::recv(net::Msgr2ConnTest::fd(*b), buf, sizeof buf, MSG_DONTWAIT); n > 0) came.append(buf, n);
      return came.size() >= 3 * kFrame;
    }));
    for (size_t at = 0; at + kFrame <= came.size(); at += kFrame) {
      v2::preamble_block_t p;
      ceph_le64 seq;
      memcpy(&p, came.data() + at, sizeof p);
      memcpy(&seq, came.data() + at + sizeof p, sizeof seq);
      EXPECT_EQ(p.tag, uint8_t(v2::Tag::ACK));
      EXPECT_EQ(p.num_segments, 1);
      EXPECT_EQ(p.segments[0].length, sizeof seq);
      EXPECT_EQ(uint64_t(seq), 3u);
    }
    EXPECT_EQ(budget.waiting(), 1u);
    hold = false;
    held.clear();
    EXPECT_TRUE(co_await until([&] { return got == 5; }));
    a->close();
    b->close();
    EXPECT_TRUE(co_await until([&] { return all_back(); }));
  });
}

// Waiting for its share does not make a connection a stalled one, nor does
// having nothing to say.
TEST_F(LimitTest, WaitingAndIdleAreNotStalled) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.stalled = 150ms; });
    hold = true;
    auto a = co_await peer("client.x"), b = co_await peer("client.x");
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return got == 1; }));
    b->send(command());
    co_await r.sleep_for(600ms);
    EXPECT_FALSE(a->closed());
    EXPECT_FALSE(b->closed());
    held.clear();
    EXPECT_TRUE(co_await until([&] { return got == 2; }));
    held.clear();
    a->close();
    b->close();
  });
}

// The peer stops in the middle of a message, which has a share by then.
TEST_F(LimitTest, HalfAMessage) {
  run([&]() -> rt::Task<void> {
    limit(1, 0, [](auto& l) { l.stalled = 300ms; });
    for (size_t n : {33, 100, 5000, 100000}) {
      auto a = co_await peer("client.x");
      net::Msgr2ConnTest::send_part(*a, command(200000), n);
      EXPECT_TRUE(co_await until([&] { return a->closed(); })) << n;
      EXPECT_EQ(got, 0u);
      EXPECT_TRUE(all_back()) << n;
    }
    // Slow, but not stalled.
    auto a = co_await peer("client.x");
    ceph::bufferlist all;
    net::Msgr2ConnTest::send_part(*a, command(10), 40);
    co_await r.sleep_for(200ms);
    EXPECT_FALSE(a->closed());
    a->close();
  });
}

// No share for a message that does not decode, and none is lost with it.
TEST_F(LimitTest, BadFrames) {
  run([&]() -> rt::Task<void> {
    limit(1, 0);
    auto a = co_await peer("client.x");
    net::Msgr2ConnTest::send_message_frame(*a, std::string(sizeof(ceph_msg_header2), '\xff'));
    EXPECT_TRUE(co_await until([&] { return a->closed(); }));
    EXPECT_TRUE(all_back());
    // 3 GiB for a frame that is no message: refused before they are read.
    a = co_await peer("client.x");
    net::Msgr2ConnTest::send_raw(*a, preamble(3u << 30, 0));
    EXPECT_TRUE(co_await until([&] { return a->closed(); }));
    EXPECT_TRUE(all_back());
  });
}

// A client that asks and does not read the answers.
TEST_F(LimitTest, RepliesThatNobodyReads) {
  constexpr size_t kReply = 1 << 20;
  constexpr uint64_t kAsks = 100;
  run([&]() -> rt::Task<void> {
    for (bool all : {false, true}) {
      limit(0, 0, [&](auto& l) {
        l.queued = all ? 1 << 30 : 8 * kReply;
        l.all_queued = all ? 8 * kReply : 0;
      });
      got = 0;
      uint64_t replies = 0;
      on_message = [&](auto& c, auto&) {
        if (c->peer_entity().is_client() && c->limited()) c->send(command(kReply));
        else ++replies;
      };
      auto a = co_await peer("client.x", false);
      for (uint64_t i = 0; i < kAsks; ++i) a->send(command());
      co_await r.sleep_for(200ms);
      EXPECT_LT(got, kAsks);
      EXPECT_GE(srv->clients_queued(), 8 * kReply);
      EXPECT_LE(srv->clients_queued(), 9 * kReply + 4096);
      // Another one is served meanwhile: it has little queued.
      const auto before = replies;
      auto b = co_await peer("client.x");
      b->send(command());
      EXPECT_TRUE(co_await until([&] { return replies == before + 1; }));
      a->start_reading();
      EXPECT_TRUE(co_await until([&] { return replies == before + 1 + kAsks; }, 10s));
      EXPECT_EQ(srv->clients_queued(), 0u);
      a->close();
      b->close();
      on_message = nullptr;
      co_await r.sleep_for(10ms);
    }
  });
}

// ... and never does.
TEST_F(LimitTest, StalledReaderIsClosed) {
  run([&]() -> rt::Task<void> {
    limit(0, 0, [](auto& l) { l.stalled = 300ms; l.queued = 8 << 20; });
    std::weak_ptr<net::Msgr2Conn> ours;
    on_message = [&](auto& c, auto&) {
      ours = c;
      c->send(command(20 << 20));
    };
    auto a = co_await peer("client.x", false);
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return !ours.expired(); }));
    EXPECT_GT(srv->clients_queued(), 8u << 20);
    EXPECT_TRUE(co_await until([&] { return ours.expired(); }));
    EXPECT_EQ(srv->clients_queued(), 0u);
    a->close();
  });
}

// Slow is not stalled: about 400 KB/s, with a limit in which our socket never
// has a third of its buffer free, and so takes nothing more.
TEST_F(LimitTest, SlowReaderIsNotClosed) {
  run([&]() -> rt::Task<void> {
    limit(0, 0, [](auto& l) { l.stalled = 1200ms; });
    std::weak_ptr<net::Msgr2Conn> ours;
    on_message = [&](auto& c, auto&) {
      ours = c;
      c->send(command(20 << 20));
    };
    auto a = co_await peer("client.x", false);
    const int fd = net::Msgr2ConnTest::fd(*a), small = 256 << 10;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return !ours.expired(); }));
    std::vector<char> buf(40 << 10);
    size_t read = 0;
    for (auto end = rt::Clock::now() + 5s; rt::Clock::now() < end && !ours.expired();) {
      if (auto n = ::recv(fd, buf.data(), buf.size(), MSG_DONTWAIT); n > 0) read += n;
      co_await r.sleep_for(100ms);
    }
    EXPECT_FALSE(ours.expired()) << "closed after " << read << " bytes";
    EXPECT_GT(read, 1u << 20);
    // Then it stops.
    EXPECT_TRUE(co_await until([&] { return ours.expired(); }, 5s));
    a->close();
  });
}

// Notifies are not what the client asked for, and stopping to read from it does
// not end them: with too many of them queued it is closed. Not for the replies
// that it has yet to read, however many.
TEST_F(LimitTest, NotifiesToOneThatDoesNotRead) {
  constexpr uint64_t kMiB = 1 << 20;
  run([&]() -> rt::Task<void> {
    limit(0, 0, [](auto& l) { l.queued = 8 * kMiB; });
    std::weak_ptr<net::Msgr2Conn> ours;
    uint64_t replies = 0, notified = 0;
    on_message = [&](auto& c, auto& m) {
      if (c->limited()) {
        ours = c;
        for (int i = 0; i < 5; ++i) c->send(command(4 * kMiB));
      } else {
        ++(m->get_type() == CEPH_MSG_WATCH_NOTIFY ? notified : replies);
      }
    };
    auto notify = [&](size_t bytes) {
      ceph::bufferlist bl;
      bl.append(std::string(bytes, 'n'));
      if (auto c = ours.lock()) c->send(ceph::make_message<MWatchNotify>(1, 1, 1, CEPH_WATCH_EVENT_NOTIFY, bl));
    };
    auto a = co_await peer("client.x", false);
    a->send(command());
    EXPECT_TRUE(co_await until([&] { return !ours.expired(); }));
    EXPECT_GT(srv->clients_queued(), 12 * kMiB);
    for (int i = 0; i < 3; ++i) notify(2 * kMiB);
    EXPECT_FALSE(ours.expired());
    a->start_reading();
    EXPECT_TRUE(co_await until([&] { return replies == 5 && notified == 3; }, 10s));
    // Read: they do not count any more.
    for (int round = 0; round < 3; ++round) {
      for (int i = 0; i < 4; ++i) notify(2 * kMiB);
      EXPECT_TRUE(co_await until([&, n = 3u + 4 * (round + 1)] { return notified == n; }, 10s));
    }
    EXPECT_FALSE(ours.expired());
    a->close();
    EXPECT_TRUE(co_await until([&] { return ours.expired(); }));

    auto b = co_await peer("client.x", false);
    b->send(command());
    EXPECT_TRUE(co_await until([&] { return !ours.expired(); }));
    for (int i = 0; i < 5; ++i) notify(2 * kMiB);
    EXPECT_FALSE(ours.expired());  // (the last one was let in: 8 MiB and a bit were there)
    notify(1);
    EXPECT_TRUE(co_await until([&] { return ours.expired(); }));
    EXPECT_EQ(srv->clients_queued(), 0u);
    b->close();
  });
}

// Aborted the process (an assert in Ceph's frame code), before any auth.
TEST_F(NetTest, CompressedFlagWithoutCompression) {
  run([&]() -> rt::Task<void> {
    auto s = co_await raw(banner() + preamble(8, FRAME_EARLY_DATA_COMPRESSED) + std::string(64, 'x'));
    EXPECT_TRUE(co_await closes(*s, 2s));
    co_await expect_serving();
  });
}

TEST_F(NetTest, HugeFrameBeforeAuth) {
  run([&]() -> rt::Task<void> {
    // (The last ones wrap around with the crc's 4 bytes.)
    for (uint32_t n : {3u << 30, (1u << 20) + 1, 0xFFFFFFFBu, 0xFFFFFFFCu, 0xFFFFFFFDu, 0xFFFFFFFFu}) {
      auto s = co_await raw(banner() + preamble(n, 0));
      EXPECT_TRUE(co_await closes(*s, 2s)) << n;  // at once: not after 3 GiB
    }
    co_await expect_serving();
  });
}

// A replicated write whose segments have odd lengths and alignments, of which only
// the header and `data` are sent. The buffer for the data is made before it comes: a
// length just below 4 GiB, and the bytes before the page, are more than 32 bits hold.
TEST_F(NetTest, OddFramesOfAReplicatedWrite) {
  auto frame = [](std::vector<std::pair<uint32_t, uint16_t>> segments, const std::string& data) {
    v2::preamble_block_t p{};
    p.tag = uint8_t(v2::Tag::MESSAGE);
    p.num_segments = segments.size();
    for (size_t i = 0; i < segments.size(); ++i) {
      p.segments[i].length = segments[i].first;
      p.segments[i].alignment = segments[i].second;
    }
    p.crc = ceph_crc32c(0, reinterpret_cast<unsigned char*>(&p), sizeof p - sizeof p.crc);
    ceph_msg_header2 h{};
    h.type = MSG_OSD_REPOP;
    std::string s(reinterpret_cast<char*>(&p), sizeof p), head(reinterpret_cast<char*>(&h), sizeof h);
    head.resize(segments[0].first);
    if (!head.empty()) {
      uint32_t crc = ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(head.data()), head.size());
      head.append(reinterpret_cast<char*>(&crc), 4);
    }
    return s + head + data;
  };
  constexpr uint32_t kHeader = sizeof(ceph_msg_header2);
  run([&]() -> rt::Task<void> {
    for (std::string who : {"osd.1", "client.x"}) {
      name = who;
      auto send = [&](const std::string& bytes) -> rt::Task<std::shared_ptr<net::Msgr2Conn>> {
        auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
        c->start_reading();
        net::Msgr2ConnTest::send_raw(*c, bytes);
        co_await r.sleep_for(20ms);
        co_return c;
      };
      for (uint32_t len : {0xffffffffu, 0xfffff005u, 0xfffff004u, 0xfffff003u}) {
        auto c = co_await send(frame({{kHeader, 8}, {0, 8}, {0, 8}, {len, 4096}}, "abc"));
        // Too long for one buffer with what comes before the page: closed at once.
        if (who == "osd.1" && len > UINT32_MAX - 4092) {
          for (int i = 0; i < 400 && !c->closed(); ++i) co_await r.sleep_for(5ms);
          EXPECT_TRUE(c->closed()) << len;
        }
        c->close();
      }
      // Complete frames, with crcs that are wrong: closed, whatever is in them.
      const std::string junk(3 * 4096, 'j');
      for (uint16_t align : {0, 1, 3, 8, 512, 4095, 4096, 4097, 8192, 12288, 32768, 65535})
        for (auto& f : {frame({{kHeader, 8}, {0, 8}, {0, 8}, {8192, align}}, junk),
                        frame({{kHeader, 8}, {0, 8}, {8192, align}}, junk),       // no data segment
                        frame({{kHeader - 1, 8}, {0, 8}, {0, 8}, {8192, align}}, junk),
                        frame({{0, 8}, {0, 8}, {0, 8}, {8192, align}}, junk)}) {
          auto c = co_await send(f);
          for (int i = 0; i < 400 && !c->closed(); ++i) co_await r.sleep_for(5ms);
          EXPECT_TRUE(c->closed()) << align;
        }
    }
    name = "client.x";
    co_await expect_serving();
  });
}

// header() casts the segment whatever its length: a crash if it is empty.
TEST_F(NetTest, BadMessageHeaderLength) {
  run([&]() -> rt::Task<void> {
    for (size_t n : {size_t(0), size_t(8), sizeof(ceph_msg_header2) - 1, sizeof(ceph_msg_header2) + 1}) {
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
      c->start_reading();
      net::Msgr2ConnTest::send_message_frame(*c, std::string(n, '\xff'));
      for (int i = 0; i < 400 && !c->closed(); ++i) co_await r.sleep_for(5ms);
      EXPECT_TRUE(c->closed()) << n;
    }
    co_await expect_serving();
  });
}

// accept() failing with EMFILE terminated the process.
TEST_F(NetTest, AcceptWithoutFileDescriptors) {
  run([&]() -> rt::Task<void> {
    rlimit old{};
    EXPECT_EQ(getrlimit(RLIMIT_NOFILE, &old), 0);
    // Connected, but not accepted before the limit is in place.
    int c = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    int top = ::dup(c);
    ::close(top);
    rlimit low = old;
    low.rlim_cur = top;  // no fd below it is free
    EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &low), 0);
    EXPECT_TRUE(::connect(c, addr.get_sockaddr(), addr.get_sockaddr_len()) == 0 || errno == EINPROGRESS);
    co_await r.sleep_for(300ms);
    char b;
    EXPECT_EQ(::recv(c, &b, 1, 0), -1);  // nobody serves it yet
    EXPECT_EQ(errno, EAGAIN);
    EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &old), 0);
    co_await r.sleep_for(300ms);
    EXPECT_EQ(::recv(c, &b, 1, 0), 1);  // the server's banner
    ::close(c);
    co_await expect_serving();
  });
}

TEST_F(NetTest, HandshakeTimeout) {
  g_ctx->_conf.set_val_or_die("ms_connection_ready_timeout", "1");
  run([&]() -> rt::Task<void> {
    auto good = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    good->start_reading();
    auto silent = co_await raw("");
    auto partial = co_await raw(banner());
    EXPECT_FALSE(co_await closes(*silent, 500ms));
    EXPECT_TRUE(co_await closes(*silent, 2s));
    EXPECT_TRUE(co_await closes(*partial, 2s));
    EXPECT_FALSE(good->closed());  // the limit is on the handshake only
    good->send(ceph::make_message<MCommand>(uuid_d()));
    for (int i = 0; i < 400 && !got; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, 1u);
    good->close();
  });
}

// The authorizer's id (5, see the fixture) counts, not what the client says.
TEST_F(NetTest, ClientIdMustBeTheTickets) {
  run([&]() -> rt::Task<void> {
    auto as = [&](entity_name_t who) -> rt::Task<bool> {
      net::Msgr2Server client(g_ctx.get(), nullptr, who, entity_addrvec_t(addr),
                              [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
      client.set_authorizer_fn([](int) -> AuthAuthorizer* {
        auto a = new AuthNoneAuthorizer;
        EntityName n;
        n.from_str("client.x");
        a->build_authorizer(n, 5);
        return a;
      });
      try {
        auto c = co_await client.connect(addr, CEPH_ENTITY_TYPE_OSD);
        c->close();
        c.reset();
        co_await r.sleep_for(20ms);  // it uses client until it is gone
        co_return true;
      } catch (const net::NetError&) {
      }
      co_await r.sleep_for(20ms);
      co_return false;
    };
    EXPECT_TRUE(co_await as(entity_name_t::CLIENT(5)));
    EXPECT_FALSE(co_await as(entity_name_t::CLIENT(6)));
    EXPECT_FALSE(co_await as(entity_name_t::CLIENT(0)));
    EXPECT_FALSE(co_await as(entity_name_t::CLIENT(-1)));
    EXPECT_TRUE(co_await as(entity_name_t::OSD(1)));  // an OSD's number is its own
    co_await expect_serving();
  });
}

// ------------------------------------------------------------ sessions between OSDs
// (More in osd_peers_test.)

// Only with the key of the OSD it says it is: another could end that OSD's
// session, or swallow its messages.
TEST_F(NetTest, SessionNeedsTheOsdsOwnKey) {
  srv->set_sessions(&sessions);
  run([&]() -> rt::Task<void> {
    for (auto [who, granted] : {std::pair("osd.1", true), {"client.x", false}, {"osd.2", false},
                                {"osd.x", false}, {"osd.1x", false}, {"client.1", false}, {"mon.1", false}}) {
      name = who;
      auto s = std::make_shared<net::OutSession>(0, true);
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD, 0, 0, s);
      EXPECT_EQ(c->lossless(), granted) << who;
      c->start_reading();
      const uint64_t before = got;
      s->attach(c);
      s->send(ceph::make_message<MCommand>(uuid_d()));
      for (int i = 0; i < 400 && got == before; ++i) co_await r.sleep_for(5ms);
      EXPECT_EQ(got, before + 1) << who;
      c->close();
    }
    EXPECT_EQ(sessions.size(), 1u);
  });
}

// The address has the nonce of the process that the session is with.
TEST_F(NetTest, SessionForAnotherAddress) {
  srv->set_sessions(&sessions);
  name = "osd.1";
  run([&]() -> rt::Task<void> {
    auto other = addr;
    other.set_nonce(9);
    bool refused = false;
    try {
      co_await srv->connect(other, CEPH_ENTITY_TYPE_OSD, 0, 0, std::make_shared<net::OutSession>(0, true));
    } catch (const net::NetError&) {
      refused = true;
    }
    EXPECT_TRUE(refused);
    EXPECT_EQ(sessions.size(), 0u);
    // (As before for a lossy one, and for clients.)
    auto c = co_await srv->connect(other, CEPH_ENTITY_TYPE_OSD);
    c->close();
    co_await expect_serving();
  });
}

// A session has one connection: the next one takes it over, also if nobody
// noticed that the last one is dead.
TEST_F(NetTest, NextConnectionTakesTheSessionOver) {
  srv->set_sessions(&sessions);
  name = "osd.1";
  run([&]() -> rt::Task<void> {
    auto s = std::make_shared<net::OutSession>(0, true);
    std::shared_ptr<net::Msgr2Conn> old;
    for (uint64_t i = 1; i <= 5; ++i) {
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD, 0, 0, s);
      c->start_reading();
      s->attach(c);
      s->send(ceph::make_message<MCommand>(uuid_d()));
      for (int k = 0; k < 400 && (got < i || (old && !old->closed())); ++k) co_await r.sleep_for(5ms);
      EXPECT_EQ(got, i);
      EXPECT_TRUE(!old || old->closed());
      old = c;
    }
    co_await r.sleep_for(50ms);
    EXPECT_EQ(got, 5u);  // none came twice
    EXPECT_EQ(sessions.size(), 1u);
    old->close();
  });
}

// Neither end takes numbers that cannot be right.
TEST_F(NetTest, SessionWithWrongNumbers) {
  srv->set_sessions(&sessions);
  name = "osd.1";
  run([&]() -> rt::Task<void> {
    auto s = std::make_shared<net::OutSession>(0, true);
    auto open = [&]() -> rt::Task<std::shared_ptr<net::Msgr2Conn>> {
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD, 0, 0, s);
      c->start_reading();
      s->attach(c);
      co_return c;
    };
    auto closes = [&](std::shared_ptr<net::Msgr2Conn> c) -> rt::Task<bool> {
      for (int i = 0; i < 400 && !c->closed(); ++i) co_await r.sleep_for(5ms);
      co_return c->closed();
    };
    auto c = co_await open();
    net::Msgr2ConnTest::send_as(*c, ceph::make_message<MCommand>(uuid_d()), 2);  // where is 1?
    EXPECT_TRUE(co_await closes(c));
    EXPECT_EQ(got, 0u);
    c = co_await open();
    s->send(ceph::make_message<MCommand>(uuid_d()));
    for (int i = 0; i < 400 && s->held(); ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, 1u);
    EXPECT_EQ(s->held(), 0u);
    net::Msgr2ConnTest::send_as(*c, ceph::make_message<MCommand>(uuid_d()), 1);  // had it
    co_await r.sleep_for(50ms);
    EXPECT_FALSE(c->closed());
    EXPECT_EQ(got, 1u);
    auto theirs = last.lock();
    EXPECT_TRUE(theirs);
    if (!theirs) co_return;
    net::Msgr2ConnTest::send_ack(*theirs, 1);  // again
    co_await r.sleep_for(50ms);
    EXPECT_FALSE(c->closed());
    net::Msgr2ConnTest::send_ack(*theirs, 2);  // never sent
    EXPECT_TRUE(co_await closes(c));
  });
}

// --inject-socket-failures: off unless asked for, and only for OSDs' connections.
TEST_F(NetTest, InjectedCuts) {
  run([&]() -> rt::Task<void> {
    auto survive = [&](net::Msgr2Server& s) -> rt::Task<int> {
      int n = 0;
      for (int i = 0; i < 20; ++i) {
        try {
          auto c = co_await s.connect(addr, CEPH_ENTITY_TYPE_OSD);
          c->start_reading();
          for (int k = 0; k < 20; ++k) c->send(ceph::make_message<MCommand>(uuid_d()));
          co_await r.sleep_for(5ms);
          n += !c->closed();
          c->close();
        } catch (const net::NetError&) {
        }
      }
      co_return n;
    };
    EXPECT_EQ(co_await survive(*srv), 20);
    srv->set_cut_one_in(1);
    EXPECT_EQ(co_await survive(*srv), 0);
    srv->set_cut_one_in(4294967295u);
    EXPECT_EQ(co_await survive(*srv), 20);
    // A client's connection to a server that cuts: never.
    net::Msgr2Server client(g_ctx.get(), nullptr, entity_name_t::CLIENT(5), entity_addrvec_t(addr),
                            [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
    client.set_authorizer_fn([](int) -> AuthAuthorizer* {
      auto a = new AuthNoneAuthorizer;
      EntityName n;
      n.from_str("client.x");
      a->build_authorizer(n, 5);
      return a;
    });
    srv->set_cut_one_in(1);
    const int kept = co_await survive(client);
    EXPECT_EQ(kept, 20);
    srv->set_cut_one_in(0);
    EXPECT_EQ(co_await survive(*srv), 20);
    co_await r.sleep_for(20ms);
  });
}

// What one pass of the reactor sends on a connection goes out in one write,
// in order; and also what functions posted from another thread send.
TEST_F(NetTest, MessagesOfOnePassGoInOneWrite) {
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    co_await r.sleep_for(20ms);
    const uint64_t w0 = c->writes();
    for (int i = 0; i < 10; ++i) c->send(ceph::make_message<MCommand>(uuid_d()));
    co_await r.yield();
    EXPECT_EQ(c->writes() - w0, 1u);
    for (int i = 0; i < 400 && got < 10; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, 10u);

    std::thread t([&] {
      for (int i = 0; i < 5; ++i) r.post([c] { c->send(ceph::make_message<MCommand>(uuid_d())); });
    });
    t.join();
    for (int i = 0; i < 400 && got < 15; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, 15u);
    c->close();
  });
}

// After write_at_once(), as to other OSDs, a message is on the socket when send()
// returns. What was queued before goes with the first one, and only once.
TEST_F(NetTest, MessagesToOsdsAreWrittenAtOnce) {
  std::vector<uint64_t> tids;
  on_message = [&](auto&, auto& m) { tids.push_back(m->get_tid()); };
  auto command = [](uint64_t tid) {
    auto m = ceph::make_message<MCommand>(uuid_d());
    m->set_tid(tid);
    return m;
  };
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    co_await r.sleep_for(20ms);
    uint64_t w = c->writes();
    c->send(command(1));
    EXPECT_EQ(c->writes(), w);  // later: the test would show nothing else
    c->write_at_once();
    c->send(command(2));
    EXPECT_EQ(c->writes(), ++w);
    EXPECT_EQ(net::Msgr2ConnTest::queued(*c), 0u);
    for (uint64_t i = 3; i <= 5; ++i) {
      c->send(command(i));
      EXPECT_EQ(c->writes(), ++w);
      EXPECT_EQ(net::Msgr2ConnTest::queued(*c), 0u);
    }
    co_await r.yield();
    EXPECT_EQ(c->writes(), w);  // nothing was left for the end of the round
    for (int i = 0; i < 400 && got < 5; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(tids, (std::vector<uint64_t>{1, 2, 3, 4, 5}));
    c->close();
    c->send(command(6));
    EXPECT_EQ(c->writes(), w);
  });
}

// The data of a replicated write lies on pages when it is here, so that the store
// writes it from there; that of other messages lies as it always did.
TEST_F(NetTest, DataOfAReplicatedWriteLiesAligned) {
  name = "osd.1";
  const coll_t cid(spg_t(pg_t(3, 1)));
  const ghobject_t oid(hobject_t(object_t("x"), "", CEPH_NOSNAP, 3, 1, ""));
  std::vector<std::string> sent;
  size_t repops = 0, commands = 0;
  on_message = [&](auto&, auto& m) {
    const auto& data = m->get_data();
    if (m->get_type() == MSG_COMMAND) {
      EXPECT_EQ(data.to_str(), sent.back());
      EXPECT_TRUE(data.is_page_aligned());
      ++commands;
      return;
    }
    auto op = ceph::ref_cast<MOSDRepOp>(m);
    op->finish_decode();
    ceph::os::Transaction t;
    auto p = const_cast<ceph::bufferlist&>(op->get_middle()).cbegin();
    auto d = data.cbegin();
    t.decode(op->get_middle().length() ? p : d, d);
    const auto& want = sent.at(repops++);
    size_t writes = 0;
    for (auto i = t.begin(); i.have_op();) {
      auto* o = i.decode_op();
      if (o->op != ceph::os::Transaction::OP_WRITE) continue;
      ceph::bufferlist got;
      i.decode_bl(got);
      EXPECT_EQ(got.to_str(), want);
      EXPECT_EQ(got.get_num_buffers(), want.empty() ? 0u : 1u) << want.size();
      if (want.size() >= CEPH_PAGE_SIZE) EXPECT_TRUE(got.is_page_aligned()) << want.size();
      ++writes;
    }
    EXPECT_EQ(writes, 1u);
  };
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    for (size_t n : {0, 1, 4091, 4092, 4095, 4096, 4097, 65536, 1 << 20, (4 << 20) + 5}) {
      std::string s(n, '\0');
      for (size_t i = 0; i < n; ++i) s[i] = char(i * 31 + i / 4096);
      sent.push_back(s);
      ceph::os::Transaction t;
      ceph::bufferlist bl, p, d;
      bl.append(s);
      t.touch(cid, oid);
      t.write(cid, oid, 0, n, bl);
      t.encode(p, d, CEPH_FEATURES_ALL);
      auto m = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(1), spg_t(pg_t(3, 1)), oid.hobj, 0, 1, 1,
                                             repops + 1, eversion_t(1, repops + 1));
      m->set_txn_payload(p);
      m->set_data(d);
      const size_t before = repops;
      c->send(std::move(m));
      for (int i = 0; i < 400 && repops == before; ++i) co_await r.sleep_for(5ms);
      EXPECT_EQ(repops, before + 1);
    }
    sent.push_back(std::string(3 * CEPH_PAGE_SIZE, 'c'));
    auto m = ceph::make_message<MCommand>(uuid_d());
    ceph::bufferlist bl;
    bl.append(sent.back());
    m->set_data(bl);
    c->send(std::move(m));
    for (int i = 0; i < 400 && !commands; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(commands, 1u);
    c->close();
  });
}

// Only for other OSDs: a client's message of that type is read as any other.
TEST_F(NetTest, ReplicatedWriteOfAClientIsReadAsAnyOther) {
  std::string got_data;
  bool aligned = false;
  on_message = [&](auto&, auto& m) {
    got_data = m->get_data().to_str();
    aligned = m->get_data().is_page_aligned();
  };
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);  // client.x
    c->start_reading();
    auto m = ceph::make_message<MOSDRepOp>();
    ceph::bufferlist bl;
    bl.append(std::string(3 * CEPH_PAGE_SIZE, 'r'));
    m->set_data(bl);
    c->send(std::move(m));
    for (int i = 0; i < 400 && got_data.empty(); ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got_data, bl.to_str());
    EXPECT_TRUE(aligned);
    c->close();
  });
}

// Every connection of an OutSession is of that kind, with a session or without.
TEST_F(NetTest, SessionsWriteAtOnce) {
  srv->set_sessions(&sessions);
  name = "osd.1";
  run([&]() -> rt::Task<void> {
    for (bool offer : {true, false}) {
      auto s = std::make_shared<net::OutSession>(0, offer);
      got = 0;
      s->send(ceph::make_message<MCommand>(uuid_d()));  // waits for the connection
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD, 0, 0, s);
      EXPECT_EQ(c->lossless(), offer);
      c->start_reading();
      uint64_t w = c->writes();
      s->attach(c);
      EXPECT_EQ(c->writes(), ++w);
      s->send(ceph::make_message<MCommand>(uuid_d()));
      EXPECT_EQ(c->writes(), ++w);
      for (int i = 0; i < 400 && got < 2; ++i) co_await r.sleep_for(5ms);
      EXPECT_EQ(got, 2u);
      c->close();
    }
  });
}

// From another core's reactor: all arrive, in order, and before the close.
TEST_F(NetTest, SendAndCloseFromAnotherCore) {
  std::vector<uint64_t> tids;
  on_message = [&](auto&, auto& m) { tids.push_back(m->get_tid()); };
  std::atomic<rt::Reactor*> other{nullptr};
  std::thread t([&] {
    rt::Reactor o;
    o.keep_alive(true);
    other = &o;
    o.run();
  });
  while (!other) std::this_thread::yield();
  run([&]() -> rt::Task<void> {
    for (int round = 0; round < 20; ++round) {
      tids.clear();
      auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
      c->start_reading();
      co_await r.sleep_for(1ms);
      const uint64_t posts = r.posts();
      std::atomic<bool> sent{false};
      other.load()->post([&, c] {
        for (uint64_t i = 1; i <= 3; ++i) {
          auto m = ceph::make_message<MCommand>(uuid_d());
          m->set_tid(i);
          c->send(std::move(m));
        }
        c->close();
        EXPECT_FALSE(c->closed());  // not on this thread
        EXPECT_EQ(r.posts(), posts);
        sent = true;
      });
      for (int i = 0; i < 400 && (tids.size() < 3 || !c->closed()); ++i) co_await r.sleep_for(5ms);
      EXPECT_TRUE(sent);
      EXPECT_TRUE(c->closed());
      EXPECT_EQ(tids, (std::vector<uint64_t>{1, 2, 3}));
      EXPECT_EQ(r.posts(), posts + 1);  // the four in one
    }
  });
  // One that writes at once (the answer to a ping): in the queue when send() returns,
  // after what was batched before.
  run([&]() -> rt::Task<void> {
    tids.clear();
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    co_await r.sleep_for(1ms);
    const uint64_t posts = r.posts();
    std::promise<void> flag;
    auto set = flag.get_future();
    std::atomic<bool> first{false};
    other.load()->post([&, c] {
      auto send = [&](uint64_t tid) {
        auto m = ceph::make_message<MCommand>(uuid_d());
        m->set_tid(tid);
        c->send(std::move(m));
      };
      send(1);
      EXPECT_EQ(r.posts(), posts);
      first = true;
      set.wait();
      send(2);
      EXPECT_EQ(r.posts(), posts + 2);
      send(3);
      EXPECT_EQ(r.posts(), posts + 3);
    });
    while (!first) co_await r.yield();
    c->write_at_once();
    flag.set_value();
    for (int i = 0; i < 400 && tids.size() < 3; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(tids, (std::vector<uint64_t>{1, 2, 3}));
    c->close();
  });
  other.load()->post([&] { other.load()->stop(); });
  t.join();
}

// A message sent just before close() still goes out, as one sent earlier
// does; and the connection is freed.
TEST_F(NetTest, CloseSendsWhatWasQueuedAndFreesTheConnection) {
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    co_await r.sleep_for(20ms);
    c->send(ceph::make_message<MCommand>(uuid_d()));
    c->close();
    std::weak_ptr<net::Msgr2Conn> w = c;
    c.reset();
    for (int i = 0; i < 400 && got < 1; ++i) co_await r.sleep_for(5ms);
    EXPECT_EQ(got, 1u);
    co_await r.sleep_for(20ms);
    EXPECT_TRUE(w.expired());
  });
}

// The core a connection is served on, by its peer's port: Linux gives
// connect() even ports (since 4.6), so the rule must spread those over all
// cores, for any number of cores.
TEST(PortCore, EvenPortsReachEveryCore) {
  for (unsigned n : {1u, 2u, 3u, 4u, 6u, 8u}) {
    std::set<unsigned> even, odd;
    for (unsigned p = 32768; p < 32768 + 4 * n; ++p) {
      const unsigned c = net::port_core(p, n);
      EXPECT_LT(c, n);
      (p % 2 ? odd : even).insert(c);
    }
    EXPECT_EQ(even.size(), n) << n << " cores";
    EXPECT_EQ(odd.size(), n) << n << " cores";
  }
  EXPECT_EQ(net::port_core(40001, 0), 0u);
}

// tcp_connect with a port class binds a local port that names that core.
TEST_F(NetTest, ConnectFromAPortThatNamesTheCore) {
  run([&]() -> rt::Task<void> {
    for (unsigned n : {2u, 3u, 4u}) {
      for (unsigned core = 0; core < n; ++core) {
        for (int i = 0; i < 4; ++i) {
          int fd = co_await net::tcp_connect(r, addr.get_sockaddr(), addr.get_sockaddr_len(), n, core);
          sockaddr_storage ss{};
          socklen_t len = sizeof ss;
          EXPECT_EQ(::getsockname(fd, reinterpret_cast<sockaddr*>(&ss), &len), 0);
          const unsigned port = ntohs(reinterpret_cast<sockaddr_in*>(&ss)->sin_port);
          EXPECT_EQ(net::port_core(port, n), core) << "port " << port << ", " << n << " cores";
          ::close(fd);
        }
      }
    }
  });
}

// A closed connection is freed, though its reader was waiting on the socket.
TEST_F(NetTest, CloseFreesTheConnection) {
  run([&]() -> rt::Task<void> {
    auto c = co_await srv->connect(addr, CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    co_await r.sleep_for(20ms);
    std::weak_ptr<net::Msgr2Conn> w = c;
    c->close();
    c.reset();
    co_await r.sleep_for(20ms);
    EXPECT_TRUE(w.expired());
  });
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
