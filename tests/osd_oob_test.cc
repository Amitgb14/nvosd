// Reads into the client's memory: what the messages say (osd/oob_wire.h), and the transfers over
// libfabric's tcp provider on loopback (osd/oob_push.h, with NVOSD_RDMA).
#include <gtest/gtest.h>

#include <thread>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "osd/oob_push.h"
#include "osd/oob_window.h"
#include "osd/oob_wire.h"

using namespace nvosd;
using namespace std::chrono_literals;
using oob::Delivery;
using oob::Result;

namespace {
constexpr uint64_t kFeatures = CEPH_FEATURES_SUPPORTED_DEFAULT;

ceph::ref_t<MOSDOp> request(size_t ops, size_t snaps = 0) {
  const hobject_t o(object_t("an object"), "a key", CEPH_NOSNAP, 77, 3, "a namespace");
  spg_t pg(pg_t(5, 3));
  auto m = ceph::make_message<MOSDOp>(1, 42, o, pg, 9, CEPH_OSD_FLAG_READ, kFeatures);
  for (size_t i = 0; i < ops; ++i) m->read(i * 4096, 4096);
  std::vector<snapid_t> s;
  for (size_t i = snaps; i > 0; --i) s.push_back(i);
  m->set_snaps(s);
  m->set_snap_seq(snaps);
  return m;
}
// What the other side has of it: the same bytes, decoded.
template <typename M>
ceph::ref_t<M> across(Message& m) {
  m.encode(kFeatures, 0);
  auto n = ceph::make_message<M>();
  n->set_header(m.get_header());
  ceph::bufferlist front, data;
  front.append(m.get_payload().to_str());
  data.append(m.get_data().to_str());
  n->set_payload(front);
  n->set_data(data);
  n->decode_payload();
  if constexpr (std::is_same_v<M, MOSDOp>) n->finish_decode();
  return n;
}
Delivery delivery(std::string token, uint64_t base = 0, uint32_t flags = 0) {
  Delivery d;
  d.token = std::move(token);
  d.base = base;
  d.flags = flags;
  return d;
}
std::string hex(const ceph::bufferlist& bl) {
  std::string s;
  for (unsigned char c : bl.to_str()) {
    char b[3];
    snprintf(b, sizeof b, "%02x", c);
    s += b;
  }
  return s;
}
}  // namespace

// By hand, from the draft's encode(): a version, the oldest that can read it, the length, the fields.
TEST(OobWire, Bytes) {
  ceph::bufferlist d, r;
  encode(delivery("ab", 0x1122, 9), d);
  EXPECT_EQ(hex(d), "0101" "12000000" "02000000" "6162" "2211000000000000" "09000000");
  Result x;
  x.bytes = 0x10;
  x.crc64 = 0x20;
  x.flags = Result::kLanded | Result::kRanges;
  x.ranges.push_back({1, 2, 3, 4});
  x.crc32c = 5;
  encode(x, r);
  EXPECT_EQ(hex(r), "0101" "3e000000" "1000000000000000" "2000000000000000" "14000000" "01000000"
                    "0101" "1c000000" "0100000000000000" "0200000000000000" "0300000000000000" "04000000"
                    "05000000");
}

// A peer so old that it gets an older layout: nothing behind that.
TEST(OobWire, OldPeer) {
  auto q = request(1);
  auto plain = ceph::make_message<MOSDOpReply>(q.get(), 0, 9, 0, true), with = ceph::make_message<MOSDOpReply>(q.get(), 0, 9, 0, true);
  plain->encode_payload(0);
  oob::encode_with(*with, 0, std::vector<Result>(1));
  EXPECT_NE(with->get_header().version, 8);
  EXPECT_EQ(with->get_payload().to_str(), plain->get_payload().to_str());
  EXPECT_TRUE(oob::results_of(*with).empty());
}

TEST(OobWire, Crc32c) {  // the check value of CRC-32C
  ceph::bufferlist bl;
  bl.append("1234");
  bl.append("56789");
  EXPECT_EQ(oob::crc32c(bl), 0xe3069283u);
}

TEST(OobWire, Request) {
  for (size_t snaps : {0, 1, 5})
    for (size_t ops : {1, 2, 16}) {
      auto m = request(ops, snaps);
      std::vector<Delivery> d(ops);
      d[ops - 1] = delivery(std::string(oob::kMaxToken, 'x'), 1ull << 40, Delivery::kCrc32c);
      oob::encode_with(*m, kFeatures, d);
      auto n = across<MOSDOp>(*m);
      EXPECT_EQ(n->ops.size(), ops);  // (as an OSD of today reads it)
      EXPECT_EQ(n->get_hobj().oid.name, "an object");
      const auto got = oob::deliveries_of(*n);
      ASSERT_EQ(got.size(), ops);
      EXPECT_EQ(got[ops - 1].token, d[ops - 1].token);
      EXPECT_EQ(got[ops - 1].base, 1ull << 40);
      EXPECT_EQ(got[ops - 1].flags, Delivery::kCrc32c);
      if (ops > 1) {
        EXPECT_TRUE(got[0].token.empty());
      }
    }
}

TEST(OobWire, RequestWithout) {
  auto m = request(2);
  EXPECT_TRUE(oob::deliveries_of(*across<MOSDOp>(*m)).empty());
}

// One for each op, or none counts; a token that is too long is none.
TEST(OobWire, RequestThatDoesNotFit) {
  for (size_t n : {0, 1, 3}) {
    auto m = request(2);
    oob::encode_with(*m, kFeatures, std::vector<Delivery>(n, delivery("t")));
    EXPECT_TRUE(oob::deliveries_of(*across<MOSDOp>(*m)).empty()) << n;
  }
  auto m = request(1);
  oob::encode_with(*m, kFeatures, std::vector{delivery(std::string(oob::kMaxToken + 1, 'x'))});
  EXPECT_TRUE(oob::deliveries_of(*across<MOSDOp>(*m)).empty());
}

// Cut anywhere behind today's last field, or with any byte there changed: the request is read as
// today, and nothing breaks. (Whole fields that are changed are the client's to say.)
TEST(OobWire, RequestCutOrChanged) {
  auto plain = request(2, 3);
  plain->encode(kFeatures, 0);
  const std::string without = plain->get_payload().to_str();
  auto m = request(2, 3);
  oob::encode_with(*m, kFeatures, std::vector{delivery("token one", 1), delivery("token two", 2)});
  m->encode(kFeatures, 0);
  const std::string all = m->get_payload().to_str();
  ASSERT_EQ(all.substr(0, without.size()), without);  // what it says today does not change
  auto read = [&](const std::string& bytes) {
    auto n = ceph::make_message<MOSDOp>();
    n->set_header(m->get_header());
    ceph::bufferlist front;
    front.append(bytes);
    n->set_payload(front);
    n->decode_payload();
    n->finish_decode();
    EXPECT_EQ(n->ops.size(), 2u);
    return oob::deliveries_of(*n);
  };
  EXPECT_EQ(read(all).size(), 2u);
  for (size_t cut = without.size(); cut < all.size(); ++cut) EXPECT_TRUE(read(all.substr(0, cut)).empty()) << cut;
  for (size_t i = without.size(); i < all.size(); ++i)
    for (unsigned char x : {0x00, 0x7f, 0xff}) {
      std::string bad = all;
      bad[i] = char(x);
      for (auto& d : read(bad)) EXPECT_LE(d.token.size(), oob::kMaxToken);
    }
}

TEST(OobWire, Reply) {
  auto q = request(2);
  for (bool data : {false, true}) {
    auto m = ceph::make_message<MOSDOpReply>(q.get(), 0, 9, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, false);
    std::vector<OSDOp> ops(2);
    if (data) ops[1].outdata.append("in the reply");
    m->claim_ops(ops);
    m->set_reply_versions(eversion_t(9, 5), 5);
    std::vector<Result> r(2);
    r[0].bytes = 4096;
    r[0].flags = Result::kLanded | Result::kCrc32c;
    r[0].crc32c = 0x12345678;
    r[1].flags = Result::kDeclined;
    oob::encode_with(*m, kFeatures, r);
    auto n = across<MOSDOpReply>(*m);
    EXPECT_EQ(n->get_user_version(), 5u);
    std::vector<OSDOp> out;
    n->claim_ops(out);
    ASSERT_EQ(out.size(), 2u);
    EXPECT_EQ(out[1].outdata.to_str(), data ? "in the reply" : "");
    const auto got = oob::results_of(*n);
    ASSERT_EQ(got.size(), 2u);
    EXPECT_EQ(got[0].bytes, 4096u);
    EXPECT_EQ(got[0].crc32c, 0x12345678u);
    EXPECT_EQ(got[0].flags, r[0].flags);
    EXPECT_EQ(got[1].flags, Result::kDeclined);
  }
  auto m = ceph::make_message<MOSDOpReply>(q.get(), 0, 9, 0, true);
  EXPECT_TRUE(oob::results_of(*across<MOSDOpReply>(*m)).empty());
}

#ifndef NVOSD_RDMA
TEST(OobPush, NotBuilt) {
  std::string err;
  EXPECT_FALSE(oob::Pusher::open({.provider = "tcp"}, &err));
  EXPECT_NE(err.find("built without RDMA"), std::string::npos);
  EXPECT_FALSE(oob::Window::open("tcp", "", 4096, &err));
}
#else
namespace {
// A client that lends its memory.
struct Lender {
  explicit Lender(size_t size) {
    std::string err;
    w = oob::Window::open("tcp", "127.0.0.1", size, &err);
    if (!w) throw std::runtime_error(err);
    clear();
  }
  void clear() { memset(w->data(), '.', w->size()); }
  std::string mem() {
    w->sync();
    return {w->data(), w->size()};
  }
  std::string token(size_t off, size_t len) { return w->token(off, len); }
  std::unique_ptr<oob::Window> w;
};
ceph::bufferlist some(size_t len, size_t piece, int seed = 1) {
  ceph::bufferlist bl;
  std::string s(len, 0);
  for (size_t i = 0; i < len; ++i) s[i] = char((i * 31 + i / 4096 + size_t(seed)) & 0x7f);
  for (size_t at = 0; at < len; at += piece) {
    ceph::bufferptr p(ceph::buffer::copy(s.data() + at, std::min(piece, len - at)));  // (each its own memory)
    bl.push_back(std::move(p));
  }
  return bl;
}
constexpr uint64_t MiB = 1 << 20;

class OobPush : public ::testing::Test {
 protected:
  void open(oob::PushOptions o = {}) {
    o.provider = "tcp";
    o.node = "127.0.0.1";
    std::string err;
    p = oob::Pusher::open(o, &err);
    ASSERT_TRUE(p) << err;
  }
  oob::Pusher::Pushed push(const Delivery& d, const ceph::bufferlist& bl, rt::Clock::duration start = 5s,
                           rt::Clock::duration land = 8s) {
    oob::Pusher::Pushed out;
    rt::Reactor r;
    r.keep_alive(true);
    rt::spawn_fn([&]() -> rt::Task<void> {
      const auto now = rt::Clock::now();
      out = co_await p->push(d, bl, now + start, now + land);
      r.stop();
    });
    r.run();
    return out;
  }
  std::unique_ptr<oob::Pusher> p;
};
}  // namespace

TEST_F(OobPush, UnknownProvider) {
  std::string err;
  EXPECT_FALSE(oob::Pusher::open({.provider = "nosuch"}, &err));
  EXPECT_NE(err.find("nosuch"), std::string::npos) << err;
}

// The bytes, all of them, where they belong, and none beside.
TEST_F(OobPush, Lands) {
  open();
  Lender c(20 * MiB);
  for (auto [len, piece, base] : {std::tuple<size_t, size_t, uint64_t>{MiB, MiB, 0}, {MiB + 1, 4096, 5},
                                  {4 * MiB, 128 << 10, 4096}, {16 * MiB, 4 * MiB, 3 * MiB}}) {
    c.clear();
    const auto bl = some(len, piece);
    const auto d = delivery(c.token(7, 20 * MiB - 7), base);
    ASSERT_TRUE(p->can(d, len));
    const auto r = push(d, bl);
    ASSERT_EQ(r.r, 0) << strerror(-r.r);
    EXPECT_TRUE(r.started);
    EXPECT_TRUE(r.complete);  // (what a reply says of it: kLanded)
    std::string want(20 * MiB, '.');
    want.replace(7 + base, len, bl.to_str());
    EXPECT_TRUE(c.mem() == want) << len;
  }
  EXPECT_EQ(p->stats().pushed, 4u);
  EXPECT_EQ(p->stats().bytes, MiB + MiB + 1 + 4 * MiB + 16 * MiB);
}

TEST_F(OobPush, Checksum) {
  open();
  Lender c(MiB);
  const auto bl = some(MiB, 4096);
  EXPECT_EQ(push(delivery(c.token(0, MiB)), bl).crc32c, 0u);
  EXPECT_EQ(push(delivery(c.token(0, MiB), 0, Delivery::kCrc32c), bl).crc32c, oob::crc32c(bl));
}

TEST_F(OobPush, WhatCanGo) {
  open({.largest = 4 * MiB});
  Lender c(8 * MiB);
  const auto t = c.token(0, 4 * MiB);
  auto can = [&](uint64_t len, uint64_t base = 0, uint32_t flags = 0) { return p->can(delivery(t, base, flags), len); };
  EXPECT_FALSE(can(0));
  EXPECT_FALSE(can(MiB - 1));
  EXPECT_TRUE(can(MiB));
  EXPECT_TRUE(can(4 * MiB));
  EXPECT_FALSE(can(4 * MiB + 1));
  EXPECT_TRUE(can(MiB, 3 * MiB));  // up to the window's end
  EXPECT_FALSE(can(MiB, 3 * MiB + 1));
  EXPECT_FALSE(can(MiB, 4 * MiB));
  EXPECT_FALSE(can(MiB, UINT64_MAX));
  EXPECT_FALSE(can(MiB, UINT64_MAX - MiB + 1));
  EXPECT_TRUE(can(MiB, 0, Delivery::kCrc32c | Delivery::kCrc64 | Delivery::kPriorSettled));
  EXPECT_FALSE(can(MiB, 0, Delivery::kPull));
  EXPECT_FALSE(can(MiB, 0, 1u << 31));
  for (std::string bad : {"", "x", "0:100000:abc:1:2:1:0123", t.substr(0, t.size() / 3).c_str()})
    EXPECT_FALSE(p->can(delivery(bad), MiB)) << bad;
  std::string other = t;  // of another wire
  const auto dot = other.find(':', other.find("ofi1:") + 5);
  other.replace(other.find("ofi1:") + 5, dot - other.find("ofi1:") - 5, "shm.1");
  EXPECT_FALSE(p->can(delivery(other), MiB));
}

TEST_F(OobPush, TooLateToStart) {
  open();
  Lender c(MiB);
  const auto r = push(delivery(c.token(0, MiB)), some(MiB, MiB), 0s);
  EXPECT_EQ(r.r, -ETIMEDOUT);
  EXPECT_FALSE(r.started);
  EXPECT_TRUE(c.mem() == std::string(MiB, '.'));
  EXPECT_EQ(p->stats().expired, 1u);
}

// A client that is gone: an error in time, and the next one is served.
TEST_F(OobPush, ClientIsGone) {
  open();
  Lender gone(MiB), c(MiB);
  const auto t = gone.token(0, MiB);
  gone.w.reset();
  const auto t0 = rt::Clock::now();
  EXPECT_LT(push(delivery(t), some(MiB, MiB), 1s, 2s).r, 0);
  EXPECT_LT(rt::Clock::now() - t0, 4s);
  const auto bl = some(MiB, MiB, 2);
  EXPECT_EQ(push(delivery(c.token(0, MiB)), bl).r, 0);
  EXPECT_TRUE(c.mem() == bl.to_str());
}

// Memory that is lent no more, or never was: nothing is written there.
TEST_F(OobPush, WrongKey) {
  open();
  Lender c(2 * MiB);
  const auto old = c.token(0, 2 * MiB);
  c.w->revoke();
  EXPECT_LT(push(delivery(old), some(MiB, MiB), 1s, 2s).r, 0);
  EXPECT_TRUE(c.mem() == std::string(2 * MiB, '.'));
}

// More at once than there are threads: each gets its own bytes or a refusal, and every one an answer.
TEST_F(OobPush, ManyAtOnce) {
  open({.threads = 2, .most_waiting = 8});
  constexpr size_t kMany = 40;
  Lender c(kMany * MiB);
  std::vector<ceph::bufferlist> data;
  std::vector<Delivery> d;
  for (size_t i = 0; i < kMany; ++i) {
    data.push_back(some(MiB, 64 << 10, int(i)));
    d.push_back(delivery(c.token(0, kMany * MiB), i * MiB));
  }
  std::vector<oob::Pusher::Pushed> out(kMany);
  size_t done = 0;
  rt::Reactor r;
  r.keep_alive(true);
  for (size_t i = 0; i < kMany; ++i)
    rt::spawn_fn([&, i]() -> rt::Task<void> {
      const auto now = rt::Clock::now();
      out[i] = co_await p->push(d[i], data[i], now + 5s, now + 8s);
      if (++done == kMany) r.stop();
    });
  r.run();
  const std::string mem = c.mem();
  size_t there = 0;
  for (size_t i = 0; i < kMany; ++i) {
    const std::string_view got(mem.data() + i * MiB, MiB);
    if (out[i].r == 0) {
      ++there;
      EXPECT_TRUE(got == data[i].to_str()) << i;
    } else {
      EXPECT_EQ(out[i].r, -EBUSY);
      EXPECT_FALSE(out[i].started);
      EXPECT_TRUE(got == std::string(MiB, '.')) << i;
    }
  }
  EXPECT_GE(there, 8u);
  EXPECT_EQ(p->stats().pushed, there);
  EXPECT_EQ(p->stats().refused, kMany - there);
}

// While some wait: they are refused, those that run end, and nobody waits for ever.
TEST_F(OobPush, Stop) {
  open({.threads = 1});
  Lender c(16 * MiB);
  const auto bl = some(16 * MiB, MiB);
  const auto d = delivery(c.token(0, 16 * MiB));
  size_t done = 0, refused = 0;
  {  // (one reactor for a thread: push() below has its own)
    rt::Reactor r;
    r.keep_alive(true);
    for (int i = 0; i < 20; ++i)
      rt::spawn_fn([&]() -> rt::Task<void> {
        const auto now = rt::Clock::now();
        const auto x = co_await p->push(d, bl, now + 5s, now + 8s);
        refused += x.r == -ESHUTDOWN || x.r == -EBUSY;  // (waiting when it stopped, or later)
        if (++done == 20) r.stop();
      });
    std::thread stop([&] { p->stop(); });
    r.run();
    stop.join();
  }
  EXPECT_EQ(done, 20u);
  EXPECT_GE(refused, 1u);
  EXPECT_EQ(push(d, bl).r, -EBUSY);  // and none after
}
#endif

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args{argv[0]};
  std::map<std::string, std::string> defaults;
  auto cct = global_init(&defaults, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(cct.get());
  return RUN_ALL_TESTS();
}
