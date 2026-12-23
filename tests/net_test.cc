// The msgr2 server against peers that misbehave: none of them may take the
// process down or keep its memory. Auth is "none"; no cluster is needed.
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <memory>
#include <string>
#include <vector>

#include "auth/KeyRing.h"
#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "include/crc32c.h"
#include "messages/MCommand.h"
#include "net/msgr2.h"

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

class NetTest : public ::testing::Test {
 protected:
  NetTest() : listener(r, "127.0.0.1", 0) {
    addr.parse(("v2:127.0.0.1:" + std::to_string(listener.port())).c_str());
    srv = std::make_unique<net::Msgr2Server>(
        g_ctx.get(), &keys, entity_name_t::OSD(1), entity_addrvec_t(addr),
        [this](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message> m) { got += m->get_type() == MSG_COMMAND; });
    srv->set_authorizer_fn([](int) -> AuthAuthorizer* {
      auto a = new AuthNoneAuthorizer;
      EntityName n;
      n.from_str("client.x");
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
};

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
    auto s = co_await raw(banner() + preamble(3u << 30, 0));
    EXPECT_TRUE(co_await closes(*s, 2s));  // at once: not after 3 GiB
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
