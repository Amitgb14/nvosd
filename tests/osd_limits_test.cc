// How large a client's write may be (osd/write_limits.h), as the ops and class
// methods meet it in OpCtx: on a real store with the smallest log an OSD has.
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <random>

#include "global/global_init.h"
#include "global/global_context.h"
#include "objclass/objclass.h"
#include "osd/log_name.h"
#include "osd/objclass.h"
#include "osd/op_ctx.h"
#include "osd/reply_size.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"

using namespace nvosd;
using namespace nvosd::osd;
using store::Store;
using store::Txn;

namespace {

boost::intrusive_ptr<CephContext> g_ctx;
constexpr uint64_t kMiB = 1 << 20;

ceph::bufferlist data(uint64_t n, char c = 'd') {
  ceph::bufferlist b;
  b.append(std::string(n, c));
  return b;
}

class Conf {  // options for one test
 public:
  Conf(const std::string& k, const std::string& v) : k_(k) {
    EXPECT_EQ(g_ctx->_conf.get_val(k, &old_), 0);
    EXPECT_EQ(g_ctx->_conf.set_val(k, v), 0) << k << "=" << v;
    g_ctx->_conf.apply_changes(nullptr);
  }
  ~Conf() {
    g_ctx->_conf.set_val(k_, old_);
    g_ctx->_conf.apply_changes(nullptr);
  }

 private:
  std::string k_, old_;
};

WriteLimits limits() { return WriteLimits(g_ctx->_conf); }

// The longest message that is read: what it counts for, but always every write that is allowed.
TEST(WriteLimits, LongestMessage) {
  const uint64_t any = 0, write = 90 * kMiB;
  EXPECT_EQ(longest_message(limits().message, 500'000'000), 250'000'000u);  // as it comes
  EXPECT_EQ(longest_message(write, 0), 256 * kMiB);                        // no cap
  EXPECT_EQ(longest_message(write, 1), 106 * kMiB);
  EXPECT_EQ(longest_message(write, 2 * 106 * kMiB), 106 * kMiB);
  EXPECT_EQ(longest_message(write, 2 * 106 * kMiB + 2), 106 * kMiB + 1);
  EXPECT_EQ(longest_message(write, UINT64_MAX), UINT64_MAX / 2);
  EXPECT_EQ(longest_message(1000 * kMiB, 0), 1016 * kMiB);
  EXPECT_EQ(longest_message(any, 500'000'000), any);
  EXPECT_EQ(longest_message(any, 0), any);
  EXPECT_EQ(longest_message(UINT64_MAX, 1000), UINT64_MAX);
  for (const char* v : {"4", "90", "1000000"}) {  // (4 is the least it can be)
    Conf c("osd_max_write_size", v);
    const uint64_t w = limits().message, l = longest_message(w, 1000);
    EXPECT_EQ(w, std::stoull(v) * kMiB);
    EXPECT_EQ(l, w + 16 * kMiB) << v;
  }
}

TEST(WriteLimits, Extents) {
  const uint64_t max = 128 * kMiB;  // osd_max_object_size's default
  const auto l = limits();
  ASSERT_EQ(l.object_size, max);
  EXPECT_EQ(l.check_extent(0, 0), 0);
  EXPECT_EQ(l.check_extent(0, max - 1), 0);
  EXPECT_EQ(l.check_extent(0, max), 0);
  EXPECT_EQ(l.check_extent(0, max + 1), -EFBIG);
  EXPECT_EQ(l.check_extent(max - 1, 1), 0);
  EXPECT_EQ(l.check_extent(max - 1, 2), -EFBIG);
  EXPECT_EQ(l.check_extent(max, 0), -EFBIG);  // as in Ceph
  // Near 2^64, where the sum is small again.
  EXPECT_EQ(l.check_extent(UINT64_MAX, 0), -EFBIG);
  EXPECT_EQ(l.check_extent(UINT64_MAX, 1), -EFBIG);
  EXPECT_EQ(l.check_extent(UINT64_MAX, UINT64_MAX), -EFBIG);
  EXPECT_EQ(l.check_extent(4096, UINT64_MAX - 4095), -EFBIG);
  EXPECT_EQ(l.check_extent(UINT64_MAX - 4095, 4096), -EFBIG);
  EXPECT_EQ(l.check_extent(1, UINT64_MAX), -EFBIG);
  // Data made here: one object's worth in a message.
  EXPECT_EQ(l.check_made(max, 0), 0);
  EXPECT_EQ(l.check_made(max, 1), -EMSGSIZE);
  EXPECT_EQ(l.check_made(1, max - 1), 0);
  EXPECT_EQ(l.check_made(1, max), -EMSGSIZE);
  EXPECT_EQ(l.check_made(UINT64_MAX, 1), -EMSGSIZE);
}

TEST(WriteLimits, MessagesAndNames) {
  const auto l = limits();
  auto o = [](size_t name, size_t key, size_t ns) {
    return hobject_t(object_t(std::string(name, 'n')), std::string(key, 'k'), CEPH_NOSNAP, 0, 1, std::string(ns, 's'));
  };
  const uint64_t max = 90 * kMiB;
  EXPECT_EQ(l.check_message(o(1, 0, 0), 0, true), 0);
  EXPECT_EQ(l.check_message(o(1, 0, 0), max - 1, true), 0);
  EXPECT_EQ(l.check_message(o(1, 0, 0), max, true), 0);
  EXPECT_EQ(l.check_message(o(1, 0, 0), max + 1, true), -EMSGSIZE);
  EXPECT_EQ(l.check_message(o(1, 0, 0), max + 1, false), 0);  // reads
  EXPECT_EQ(l.check_message(o(2048, 2047, 256), 0, true), 0);
  EXPECT_EQ(l.check_message(o(2049, 0, 0), 0, true), -ENAMETOOLONG);
  EXPECT_EQ(l.check_message(o(1, 2049, 0), 0, false), -ENAMETOOLONG);
  EXPECT_EQ(l.check_message(o(1, 0, 257), 0, true), -ENAMETOOLONG);
}

// A name in the log is one line and no more than 100 characters, whatever the client chose.
TEST(LogName, EscapedAndCut) {
  using nvosd::osd::log_name;
  EXPECT_EQ(log_name(""), "");
  EXPECT_EQ(log_name("rbd_data.1 a~"), "rbd_data.1 a~");
  EXPECT_EQ(log_name("a\nosd.1 b\r\x1b[2J"), "a%0aosd.1 b%0d%1b[2J");
  EXPECT_EQ(log_name(std::string("\0\x1f\x7f\x80\xff%:/", 8)), "%00%1f%7f%80%ff%25%3a%2f");
  for (size_t n : {99, 100, 101, 1 << 20}) {
    EXPECT_EQ(log_name(std::string(n, 'x')), std::string(std::min<size_t>(n, 100), 'x')) << n;
    EXPECT_EQ(log_name(std::string(n, '\n')).size(), 100u) << n;
  }
  EXPECT_EQ(log_name(std::string(99, 'x') + "\n"), std::string(99, 'x') + "%");
}

TEST(WriteLimits, Options) {
  const hobject_t o(object_t("o"), "", CEPH_NOSNAP, 0, 1, "");
  const std::string largest = "9223372036854775807";
  EXPECT_LT(g_ctx->_conf.set_val("osd_max_write_size", "0"), 0);  // Ceph takes 4 (MiB) and more
  auto any = limits();
  any.message = 0;
  EXPECT_EQ(any.check_message(o, UINT64_MAX, true), 0);
  {
    Conf c("osd_max_write_size", "4");
    EXPECT_EQ(limits().check_message(o, 4 * kMiB, true), 0);
    EXPECT_EQ(limits().check_message(o, 4 * kMiB + 1, true), -EMSGSIZE);
  }
  {
    Conf c("osd_max_write_size", largest);  // not a small number when it is made bytes
    EXPECT_EQ(limits().check_message(o, 1ull << 40, true), 0);
  }
  {
    Conf c("osd_max_object_size", "0");  // ceph-osd then takes no write at all, too
    EXPECT_EQ(limits().check_extent(0, 0), -EFBIG);
  }
  {
    Conf c("osd_max_object_size", largest);  // extents have 32 bits
    EXPECT_EQ(limits().check_extent(0, UINT32_MAX), 0);
    EXPECT_EQ(limits().check_extent(1, UINT32_MAX), -EFBIG);
    EXPECT_EQ(limits().check_extent(UINT64_MAX, 2), -EFBIG);
  }
  {
    Conf c("osd_max_object_name_len", largest);
    EXPECT_EQ(limits().object_name, 64u << 10);
  }
  EXPECT_EQ(limits().check_attr(100, UINT64_MAX), 0);  // osd_max_attr_size: 0, any
  EXPECT_EQ(limits().check_attr(101, 0), -ENAMETOOLONG);
  Conf a("osd_max_attr_size", "10"), n("osd_max_attr_name_len", "1000");
  EXPECT_EQ(limits().check_attr(256, 10), 0);
  EXPECT_EQ(limits().check_attr(256, 11), -EFBIG);
  EXPECT_EQ(limits().check_attr(257, 10), -ENAMETOOLONG);  // BlueStore's
  EXPECT_LT(g_ctx->_conf.set_val("osd_max_attr_size", "-1"), 0);
  EXPECT_LT(g_ctx->_conf.set_val("osd_max_attr_size", "many"), 0);
}

class LimitsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-limits-XXXXXX";
    int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    close(fd);
    path = p;
  }
  void TearDown() override { unlink(path.c_str()); }

  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 512 * kMiB, opts), 0);
      std::string err;
      st = co_await Store::open(path, opts, &err);
      EXPECT_TRUE(st) << err;
      if (st) {
        co_await f();
        co_await st->close();
      }
      st.reset();
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }

  // A client's message, whose ops the test runs by itself.
  struct Msg {
    ceph::ref_t<MOSDOp> m;
    ObjectStore::Transaction t;
    PG::WriteInfo wi;
    std::unique_ptr<OpCtx> ctx;
    OpCtx* operator->() { return ctx.get(); }
  };
  std::unique_ptr<Msg> msg(const std::string& name = "o") {
    auto x = std::make_unique<Msg>();
    spg_t pg(pg_t(0, 1));
    x->m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t(name), "", CEPH_NOSNAP, 0, 1, ""), pg, 1,
                                      CEPH_OSD_FLAG_WRITE, 0);
    x->ctx = std::make_unique<OpCtx>(*st, g_ctx.get(), map, pg, *x->m, nullptr, x->t, x->wi);
    return x;
  }
  // Commits it, as each OSD does, with all else that it adds.
  rt::Task<int> commit(Msg& x) {
    Txn t;
    EXPECT_EQ(store::from_ceph(x.t, &t, nullptr), 0);
    // The PG's own part, at its largest.
    std::map<std::string, ceph::bufferlist> log{{"entry", data(8 << 10)}};
    for (int i = 0; i < 10000; ++i) log["dup_" + std::to_string(i)] = data(180);
    std::vector<std::string> trimmed;
    for (int i = 0; i < 10000; ++i) trimmed.push_back("0000000001.00000000000000" + std::to_string(i));
    const hobject_t meta(object_t(""), "", CEPH_NOSNAP, 0, 1, "");
    t.omap_setkeys(meta, log);
    t.omap_rmkeys(meta, trimmed);
    co_return co_await st->commit(std::move(t));
  }

  OSDMap map;
  std::string path;
  std::unique_ptr<Store> st;
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = kMinLog, .min_log = kMinLog};
};

// The most omap a message may write: one byte more is refused, and what is let
// through commits on the smallest log.
TEST_F(LimitsTest, OmapAroundTheLimit) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(st->max_record(), kMinMaxRecord);
    auto fits = [&](uint64_t n) {
      auto x = msg();
      (*x)->omap_set({{"k", data(n)}});
      return (*x)->check_record();
    };
    uint64_t lo = 0, hi = 2 * kMaxClientRecord;  // lo fits, hi does not
    EXPECT_EQ(fits(hi), -EMSGSIZE);
    while (hi - lo > 1) (fits((lo + hi) / 2) == 0 ? lo : hi) = (lo + hi) / 2;
    EXPECT_GT(lo, 11 * kMiB);  // what an MDS writes at once, and more
    EXPECT_LT(lo, kMaxClientRecord);
    for (uint64_t n : {lo - 1, lo}) {
      auto x = msg();
      (*x)->omap_set({{"k", data(n)}});
      EXPECT_EQ((*x)->check_record(), 0);
      EXPECT_EQ(co_await commit(*x), 0) << n;
    }
  });
}

// Each kind of change counts, in one op or in many small ones.
TEST_F(LimitsTest, EverythingCounts) {
  run([&]() -> rt::Task<void> {
    const std::string longname(2048, 'n');
    using F = std::function<void(OpCtx&, int)>;
    struct Case {
      const char* what;
      std::string name;
      int few, many;  // so many ops are let through, so many not
      F op;
    };
    const std::vector<Case> cases{
        {"omap values", "o", 100, 130, [](OpCtx& c, int i) { c.omap_set({{std::to_string(i), data(100 << 10)}}); }},
        {"omap keys", "o", 100, 130, [](OpCtx& c, int i) { c.omap_set({{std::to_string(i) + std::string(100 << 10, 'k'), {}}}); }},
        {"many keys in an op", "o", 1, 12, [](OpCtx& c, int i) {
           std::map<std::string, ceph::bufferlist> kv;
           for (int k = 0; k < 60000; ++k) kv[std::to_string(i) + "." + std::to_string(k)] = data(8);
           c.omap_set(kv);
         }},
        {"removed keys", "o", 100, 130, [](OpCtx& c, int i) { c.omap_rm({std::to_string(i) + std::string(100 << 10, 'k')}); }},
        {"key ranges", "o", 50, 65, [](OpCtx& c, int) { c.omap_rm_range(std::string(100 << 10, 'a'), std::string(100 << 10, 'b')); }},
        {"omap headers", "o", 100, 130, [](OpCtx& c, int) { c.omap_set_header(data(100 << 10)); }},
        {"xattrs", "o", 100, 130, [](OpCtx& c, int i) { EXPECT_EQ(c.setattr(user_attr(std::to_string(i)), data(100 << 10)), 0); }},
        {"removed xattrs", "o", 10000, 100000, [](OpCtx& c, int) { c.rmattr(user_attr(std::string(100, 'x'))); }},
        {"small writes", "o", 1000, 60000, [](OpCtx& c, int i) { EXPECT_EQ(c.write(uint64_t(i) * 8, data(1)), 0); }},
        {"the object's name", longname, 1000, 6000, [](OpCtx& c, int) { c.setattr(user_attr("a"), data(1)); }},
        {"the blocks of a large write", longname, 1, 5, [](OpCtx& c, int i) { EXPECT_EQ(c.write(i * 8 * kMiB, data(8 * kMiB)), 0); }},
        {"class method, omap", "o", 100, 130, [](OpCtx& c, int i) {
           std::map<std::string, ceph::bufferlist> kv{{std::to_string(i), data(100 << 10)}};
           EXPECT_EQ(cls_cxx_map_set_vals(&c, &kv), 0);
         }},
        {"class method, a value at a time", "o", 100, 130, [](OpCtx& c, int i) {
           auto v = data(100 << 10);
           EXPECT_EQ(cls_cxx_map_set_val(&c, std::to_string(i), &v), 0);
         }},
    };
    for (auto& k : cases)
      for (int n : {k.few, k.many}) {
        auto x = msg(k.name);
        for (int i = 0; i < n; ++i) k.op(*x->ctx, i);
        (*x)->finish_snaps(SnapContext());
        EXPECT_EQ((*x)->check_record(), n == k.few ? 0 : -EMSGSIZE) << k.what << ", " << n;
        if (n == k.few) EXPECT_EQ(co_await commit(*x), 0) << k.what;
      }
    // A usual large write is far from it, whatever its alignment.
    for (uint64_t off : {uint64_t(0), uint64_t(1), uint64_t(4095)}) {
      auto x = msg();
      EXPECT_EQ((*x)->write(off, data(90 * kMiB)), 0);
      EXPECT_EQ((*x)->check_record(), 0) << off;
    }
    auto x = msg();  // nothing written, nothing refused
    EXPECT_EQ((*x)->check_record(), 0);
  });
}

// cls_rbd's own method, loaded as the OSD does.
TEST_F(LimitsTest, ARealClassMethod) {
  ClassHost host(g_ctx.get(), NVOSD_CLASS_DIR, {});
  run([&]() -> rt::Task<void> {
    for (uint64_t n : {kMiB, 11 * kMiB, 13 * kMiB, 30 * kMiB}) {
      auto x = msg();
      ceph::bufferlist in, out;
      encode(std::map<std::string, ceph::bufferlist>{{"k", data(n)}}, in);
      bool wr = false;
      EXPECT_EQ(host.call(*x->ctx, "rbd", "metadata_set", in, &out, &wr), 0);
      EXPECT_TRUE((*x)->writes);
      EXPECT_EQ((*x)->check_record(), n < kMaxClientRecord ? 0 : -EMSGSIZE) << n;
      if (n < kMaxClientRecord) EXPECT_EQ(co_await commit(*x), 0);
    }
  });
}

// A class method's read does not use the data cache: nothing goes in, whatever it says of the data's use, and
// what is there stays.
TEST_F(LimitsTest, AClassMethodsReadLeavesTheCache) {
  run([&]() -> rt::Task<void> {
    const uint64_t n = 64 << 10;
    auto w = msg();
    EXPECT_EQ((*w)->write(0, data(n)), 0);
    EXPECT_EQ(co_await commit(*w), 0);
    const hobject_t o = w->m->get_hobj();
    auto cached = [&] { return st->stats().cache_bytes; };
    EXPECT_EQ(cached(), 0u);
    for (uint64_t want : {uint64_t(0), n}) {
      for (uint32_t f : {uint32_t(0), uint32_t(CEPH_OSD_OP_FLAG_FADVISE_WILLNEED), uint32_t(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)}) {
        auto x = msg();
        ceph::bufferlist out;
        EXPECT_EQ(cls_cxx_read2(x->ctx.get(), 0, n, &out, f), int(n));
        EXPECT_TRUE(out.contents_equal(data(n)));
        EXPECT_EQ(cached(), want) << f;
      }
      ceph::bufferlist b;  // and now it is cached
      EXPECT_EQ(co_await st->read(o, 0, n, &b), 0);
      EXPECT_EQ(cached(), n);
    }
  });
}

// A snapshot's clone takes little of the log, however much the object has. The
// SnapSet, which is as long as the client's list of snapshots, does count.
TEST_F(LimitsTest, ClonesAndSnapSets) {
  run([&]() -> rt::Task<void> {
    for (int i = 0; i < 5; ++i) {
      auto x = msg();
      (*x)->omap_set({{"k" + std::to_string(i), data(10 * kMiB)}});
      EXPECT_EQ((*x)->setattr(user_attr("a" + std::to_string(i)), data(kMiB)), 0);
      EXPECT_EQ((*x)->check_record(), 0);
      EXPECT_EQ(co_await commit(*x), 0);
    }
    {
      auto x = msg();
      EXPECT_EQ((*x)->write(0, data(1)), 0);
      (*x)->finish_snaps(SnapContext(5, {5}));
      EXPECT_EQ((*x)->check_record(), 0);
      EXPECT_EQ(co_await commit(*x), 0);
      hobject_t clone = (*x)->oid;
      clone.snap = 5;
      const auto on = st->lookup(clone);
      EXPECT_TRUE(on);
      if (on) EXPECT_EQ(st->omap_all(*on).size(), 5u);
    }
    {  // back to it: again the clone's all, with no room taken
      auto x = msg();
      EXPECT_EQ((*x)->rollback(5), 0);
      EXPECT_EQ((*x)->check_record(), 0);
    }
    for (auto [n, want] : {std::pair(1000, 0), {2000000, -EMSGSIZE}}) {
      std::vector<snapid_t> snaps;
      for (int i = n + 5; i > 5; --i) snaps.push_back(i);
      auto x = msg();
      EXPECT_EQ((*x)->write(0, data(1)), 0);
      (*x)->finish_snaps(SnapContext(n + 5, snaps));
      EXPECT_EQ((*x)->check_record(), want) << n;
    }
  });
}

// WRITESAME and ZERO: sizes are looked at before anything is built.
TEST_F(LimitsTest, DataMadeFromALength) {
  run([&]() -> rt::Task<void> {
    const uint64_t object = 128 * kMiB, message = 90 * kMiB;
    auto same = [&](uint64_t off, uint64_t len, uint64_t unit) {
      auto x = msg();
      const int r = (*x)->write_same(off, len, data(unit));
      if (r < 0) {
        EXPECT_TRUE(x->t.empty());
        EXPECT_FALSE((*x)->writes);
        EXPECT_FALSE((*x)->exists);
      } else {
        EXPECT_EQ((*x)->size, off + len);
      }
      return r;
    };
    EXPECT_EQ(same(0, 1, 1), 0);
    EXPECT_EQ(same(0, message, 1), 0);
    EXPECT_EQ(same(0, message + 1, 1), -EMSGSIZE);
    EXPECT_EQ(same(object - 4096, 4096, 512), 0);
    EXPECT_EQ(same(object - 4096, 4608, 512), -EFBIG);
    for (uint64_t len : {object + 1, uint64_t(1) << 32, uint64_t(1) << 40, UINT64_MAX}) {
      EXPECT_EQ(same(0, len, 1), -EFBIG) << len;
      EXPECT_EQ(same(UINT64_MAX - len + 1, len, 1), -EFBIG) << len;  // their sum is 0
    }
    {  // what it writes, in one buffer
      auto x = msg("s");
      ceph::bufferlist abc;
      abc.append("a");
      abc.append(std::string("bc"));
      EXPECT_EQ((*x)->write_same(1, 3000, abc), 0);
      EXPECT_EQ(co_await commit(*x), 0);
      ceph::bufferlist out;
      EXPECT_EQ(co_await st->read((*x)->oid, 0, UINT64_MAX, &out), 0);
      std::string want(1, '\0');
      for (int i = 0; i < 1000; ++i) want += "abc";
      EXPECT_EQ(out.to_str(), want);
    }
    {  // many in one message
      auto x = msg();
      EXPECT_EQ((*x)->write_same(0, 64 * kMiB, data(1)), 0);
      EXPECT_EQ((*x)->write_same(0, 64 * kMiB, data(1)), 0);
      EXPECT_EQ((*x)->write_same(0, 1, data(1)), -EMSGSIZE);
      EXPECT_EQ((*x)->zero(0, 1), -EMSGSIZE);
    }
    {
      auto x = msg();
      EXPECT_EQ((*x)->write(0, data(1000)), 0);
      EXPECT_EQ((*x)->zero(0, object), 0);  // only up to the object's end
      EXPECT_EQ(x->wi.bytes_written, 2000u);
      EXPECT_EQ((*x)->zero(1000, 1), 0);
      EXPECT_EQ((*x)->size, 1000u);
      EXPECT_EQ((*x)->zero(0, object + 1), -EFBIG);
      EXPECT_EQ((*x)->zero(500, UINT64_MAX - 100), -EFBIG);
      EXPECT_EQ((*x)->zero(UINT64_MAX, 1), -EFBIG);
    }
  });
}

// Units that do not go into the doubling evenly.
TEST_F(LimitsTest, WriteSameRepeatsTheUnit) {
  run([&]() -> rt::Task<void> {
    for (uint64_t unit : {1, 2, 3, 511, 4096, 5000})
      for (uint64_t times : {1, 2, 3, 7, 64}) {
        std::string u, want;
        for (uint64_t i = 0; i < unit; ++i) u += char('a' + i * 7 % 26);
        for (uint64_t i = 0; i < times; ++i) want += u;
        ceph::bufferlist d;  // (in two buffers)
        d.append(u.substr(0, unit / 2));
        d.append_zero(0);
        ceph::bufferlist rest;
        rest.append(u.substr(unit / 2));
        d.claim_append(rest);
        auto x = msg();
        EXPECT_EQ((*x)->write_same(0, want.size(), d), 0);
        EXPECT_EQ(co_await commit(*x), 0);
        ceph::bufferlist got;
        EXPECT_EQ(co_await st->read((*x)->oid, 0, want.size(), &got), 0);
        EXPECT_TRUE(got.to_str() == want) << unit << " " << times;
      }
  });
}

// A write trims no more of the PG log than kRecordRoom has room for.
TEST(ExpectedReply, Sizes) {
  auto op = [](int what, uint64_t len) {
    OSDOp o;
    o.op.op = what;
    o.op.extent.length = len;
    return o;
  };
  using V = std::vector<OSDOp>;
  EXPECT_EQ(expected_reply({}), 0u);
  EXPECT_EQ(expected_reply(V{op(CEPH_OSD_OP_WRITE, 4 * kMiB), op(CEPH_OSD_OP_STAT, 0)}), 0u);
  EXPECT_EQ(expected_reply(V{op(CEPH_OSD_OP_READ, 1)}), 1u);
  EXPECT_EQ(expected_reply(V{op(CEPH_OSD_OP_READ, 4096), op(CEPH_OSD_OP_SPARSE_READ, 100),
                             op(CEPH_OSD_OP_SYNC_READ, 4)}),
            4200u);
  EXPECT_EQ(expected_reply(V{op(CEPH_OSD_OP_READ, 0)}), 4 * kMiB);           // all there is
  EXPECT_EQ(expected_reply(V{op(CEPH_OSD_OP_READ, UINT64_MAX)}), 128 * kMiB);  // no object is larger
  EXPECT_EQ(expected_reply(V(1000, op(CEPH_OSD_OP_READ, UINT64_MAX))), 1024 * kMiB);
}

// The options as Osd::update_client_limits reads them.
TEST(ClientLimits, Options) {
  auto& conf = g_ctx->_conf;
  auto cap = [&] { return conf.get_val<uint64_t>("osd_client_message_cap"); };
  auto size = [&] { return conf.get_val<Option::size_t>("osd_client_message_size_cap"); };
  EXPECT_EQ(cap(), 256u);
  EXPECT_EQ(size(), 500 * kMiB);
  for (auto name : {"osd_client_message_cap", "osd_client_message_size_cap"}) {
    EXPECT_EQ(conf.set_val(name, "0"), 0) << name;
    EXPECT_LT(conf.set_val(name, "-1"), 0) << name;
    EXPECT_LT(conf.set_val(name, "many"), 0) << name;
  }
  EXPECT_EQ(cap(), 0u);
  EXPECT_EQ(size(), 0u);
  EXPECT_LT(conf.set_val("osd_client_message_cap", "18446744073709551615"), 0);
  EXPECT_EQ(conf.set_val("osd_client_message_cap", "9223372036854775807"), 0);  // the largest
  EXPECT_EQ(cap(), uint64_t(INT64_MAX));
  EXPECT_EQ(conf.set_val("osd_client_message_size_cap", "4M"), 0);
  EXPECT_EQ(size(), 4 * kMiB);
  conf.rm_val("osd_client_message_cap");
  conf.rm_val("osd_client_message_size_cap");
}

TEST(LogTrim, Options) {
  EXPECT_EQ(log_trim(0, 0, 100, 10000), 0u);
  EXPECT_EQ(log_trim(3000, 3000, 100, 10000), 0u);
  EXPECT_EQ(log_trim(3099, 3000, 100, 10000), 0u);
  EXPECT_EQ(log_trim(3100, 3000, 100, 10000), 100u);
  EXPECT_EQ(log_trim(3001, 3000, 0, 10000), 1u);
  EXPECT_EQ(log_trim(13000, 3000, 100, 10000), 10000u);
  EXPECT_EQ(log_trim(13001, 3000, 100, 10000), 10000u);
  EXPECT_EQ(log_trim(500000, 3000, 100, 200000), kMaxLogTrim);
  EXPECT_EQ(log_trim(UINT64_MAX, 0, 100, UINT64_MAX), kMaxLogTrim);
  EXPECT_EQ(log_trim(500000, 3000, UINT64_MAX, UINT64_MAX), 0u);
  EXPECT_EQ(log_trim(500000, 3000, 100, 50), 50u);  // they contradict each other: the most wins
  EXPECT_EQ(log_trim(500000, 3000, 100, 0), 0u);
  EXPECT_EQ(log_trim(500000, 3000, 20000, 200000), kMaxLogTrim);
}

TEST_F(LimitsTest, OffsetsAndClassMethods) {
  run([&]() -> rt::Task<void> {
    const uint64_t object = 128 * kMiB;
    auto x = msg();
    auto& c = *x->ctx;
    auto one = data(1);
    EXPECT_EQ(c.write(object, one), -EFBIG);
    EXPECT_EQ(c.write(UINT64_MAX, one), -EFBIG);
    EXPECT_EQ(cls_cxx_write(&c, -1, 1, &one), -EFBIG);  // 2^64 - 1
    EXPECT_EQ(cls_cxx_setxattr(&c, std::string(101, 'n').c_str(), &one), -ENAMETOOLONG);
    EXPECT_FALSE(c.writes);  // nothing was changed
    EXPECT_FALSE(c.exists);
    EXPECT_TRUE(x->t.empty());

    EXPECT_EQ(c.write(object - 1, one), 0);
    EXPECT_EQ(c.write(c.size, one), -EFBIG);  // an append to a full object
    EXPECT_EQ(c.truncate(object - 1), 0);
    EXPECT_EQ(c.truncate(object), -EFBIG);
    EXPECT_EQ(c.truncate(UINT64_MAX), -EFBIG);
    EXPECT_EQ(cls_cxx_truncate(&c, -1), -EFBIG);
    EXPECT_EQ(cls_cxx_write_zero(&c, 0, -1), -EFBIG);
    EXPECT_EQ(c.size, object - 1);
    EXPECT_EQ(cls_cxx_setxattr(&c, std::string(100, 'n').c_str(), &one), 0);
    Conf small("osd_max_object_size", "1000");
    auto y = msg();
    EXPECT_EQ((*y)->write_full(data(1000)), 0);
    EXPECT_EQ((*y)->write_full(data(1001)), -EFBIG);
    EXPECT_EQ((*y)->size, 1000u);  // still the first one's
    co_return;
  });
}

// Reads whose offset and length are fields, too: cut to what there is.
TEST_F(LimitsTest, ReadsPastTheEnd) {
  run([&]() -> rt::Task<void> {
    auto x = msg();
    EXPECT_EQ((*x)->write(0, data(5000)), 0);
    EXPECT_EQ(co_await commit(*x), 0);
    auto y = msg();
    const hobject_t o = (*y)->oid;
    for (auto [off, len, want] : std::vector<std::array<uint64_t, 3>>{
             {0, UINT64_MAX, 5000}, {4999, UINT64_MAX, 1}, {5000, 1, 0}, {5000, UINT64_MAX, 0},
             {UINT64_MAX, 1, 0}, {UINT64_MAX, UINT64_MAX, 0}, {UINT64_MAX - 10, 20, 0}, {1, UINT64_MAX - 1, 4999}}) {
      ceph::bufferlist a, b;
      EXPECT_EQ(co_await st->read(o, off, len, &a), 0) << off << " " << len;
      EXPECT_EQ(a.length(), want) << off << " " << len;
      EXPECT_EQ((*y)->read_now(off, len, &b), 0);
      EXPECT_EQ(b.length(), want) << off << " " << len;
    }
  });
}

// The version that submit_write() gets for the log entry, from the object as it is
// before each kind of write; and what comes of objects of older builds.
TEST_F(LimitsTest, WhatAWriteFinds) {
  run([&]() -> rt::Task<void> {
    const coll_t c(spg_t(pg_t(0, 1)));
    const hobject_t head(object_t("o"), "", CEPH_NOSNAP, 0, 1, "");
    const ghobject_t g(head, ghobject_t::NO_GEN, shard_id_t::NO_SHARD);
    uint64_t version = 0;
    bool old_build = false;
    PGLog::IndexedLog log;
    // One message as the OSD runs it, with submit_write()'s own steps for the
    // version and the log entry. The entry's prior version.
    auto write = [&](std::function<void(OpCtx&)> op, snapid_t snap = 0) -> rt::Task<eversion_t> {
      auto x = msg();
      op(*x->ctx);
      (*x)->finish_snaps(snap ? SnapContext(snap, {snap}) : SnapContext());
      EXPECT_EQ((*x)->check_object(), 0);
      const bool stored = (*x)->exists || !(*x)->snapset.clones.empty();
      ++version;
      if (stored) {  // (submit_write())
        set_version(x->t, c, g, utime_t(version, 0), eversion_t(2, version), version);
        if (old_build) {
          ceph::bufferlist m;
          encode(utime_t(version, 0), m);
          x->t.setattr(c, g, kMtimeAttr, m);
        }
      }
      const auto e = log_entry(log, head, stored, eversion_t(2, version), x->wi.old_version, version,
                               osd_reqid_t(), utime_t(version, 0));
      EXPECT_EQ(e.is_delete(), !stored);
      EXPECT_EQ(e.version, eversion_t(2, version));
      EXPECT_EQ(e.user_version, version);
      log.log.push_back(e);
      log.head = e.version;
      log.index(log.log.back());
      EXPECT_EQ(co_await commit(*x), 0);
      EXPECT_EQ(st->lookup(head) != nullptr, stored);
      const auto on = st->lookup(head);
      if (on && !old_build) EXPECT_EQ(before_write(on).old_version, e.version);
      if (on) EXPECT_EQ(on->version, version);
      co_return e.prior_version;
    };
    auto at = [](uint64_t v) { return eversion_t(2, v); };
    auto put = [](OpCtx& x) { EXPECT_EQ(x.write(0, data(4096)), 0); };
    auto rm = [](OpCtx& x) { x.remove(); };
    EXPECT_EQ(before_write(st->lookup(head)).old_version, eversion_t()) << "none";
    EXPECT_FALSE(before_write(st->lookup(head)).damaged);
    EXPECT_EQ(co_await write(put), eversion_t()) << "new";          // 1
    EXPECT_EQ(co_await write(put), at(1)) << "written over";        // 2
    EXPECT_EQ(co_await write(put, 5), at(2)) << "cloned";           // 3
    hobject_t clone = head;
    clone.snap = 5;
    EXPECT_EQ(before_write(st->lookup(clone)).old_version, at(2)) << "the clone has the version it had as the head";
    EXPECT_EQ(co_await write([](OpCtx& x) { EXPECT_EQ(x.rollback(5), 0); }, 5), at(3));  // 4
    EXPECT_EQ(before_write(st->lookup(head)).old_version, at(4)) << "rolled back: not the clone's version";
    EXPECT_EQ(co_await write(rm, 5), at(4)) << "deleted, its clone stays";  // 5
    EXPECT_TRUE(is_whiteout(st->lookup(head)));
    auto w = before_write(st->lookup(head));  // as a snap trim, too
    EXPECT_FALSE(w.existed);
    EXPECT_EQ(w.old_size, 0u);
    EXPECT_EQ(w.old_version, at(5)) << "a whiteout";
    EXPECT_EQ(co_await write(put, 5), at(5)) << "made again over a whiteout";  // 6
    EXPECT_FALSE(is_whiteout(st->lookup(head)));
    // An older build in between.
    old_build = true;
    co_await write(put, 5);  // 7
    old_build = false;
    EXPECT_EQ(co_await write(put, 5), at(7)) << "of the older form: by the log";  // 8
    old_build = true;
    EXPECT_EQ(co_await write(rm, 5), at(8));  // 9
    old_build = false;
    EXPECT_EQ(co_await write(put, 5), at(9)) << "over an older whiteout";  // 10
    EXPECT_EQ(co_await write(rm, 5), at(10));
    Txn trim;  // of the last clone: the whiteout goes, too
    trim.remove(g);
    EXPECT_EQ(co_await st->commit(std::move(trim)), 0);
    EXPECT_EQ(co_await write(put), eversion_t()) << "made again";
    EXPECT_EQ(co_await write(rm), at(12));
    EXPECT_EQ(co_await write(put), eversion_t()) << "made again after a delete";
    // A damaged attribute: no write, not a guess; reads go on.
    for (unsigned n : {0, 7, 9, 19, 21}) {
      Txn t;
      t.setattr(g, kMtimeAttr, data(n));
      EXPECT_EQ(co_await st->commit(std::move(t)), 0);
      for (auto& op : std::vector<std::function<void(OpCtx&)>>{put, rm}) {
        auto x = msg();
        EXPECT_EQ((*x)->check_object(), 0) << "a read";
        op(*x->ctx);
        (*x)->finish_snaps(SnapContext());
        EXPECT_EQ((*x)->check_object(), -EIO) << n;
      }
    }
    Txn t;
    t.rmattr(g, kMtimeAttr);
    EXPECT_EQ(co_await st->commit(std::move(t)), 0);
    EXPECT_TRUE(before_write(st->lookup(head)).damaged);
  });
}

// fits_in_record's quick answer is never yes where the bound says no, and
// never wrong otherwise, for transactions of any make.
TEST(FitsInRecord, AsTheBound) {
  std::mt19937 rng(7);
  auto rnd = [&](uint64_t n) { return rng() % n; };
  const coll_t c{spg_t(pg_t(1, 7))};
  for (int round = 0; round < 3000; ++round) {
    ceph::os::Transaction t;
    std::vector<ghobject_t> os;
    for (int i = 0; i < 3; ++i)
      os.emplace_back(hobject_t(object_t(std::string(1 + rnd(round % 2 ? 2000 : 20), 'a' + i)), "", CEPH_NOSNAP, 1, 7, ""));
    for (uint64_t n = rnd(12); n > 0; --n) {
      const auto& o = os[rnd(3)];
      auto v = data(rnd(3000));
      switch (rnd(9)) {
        case 0: t.write(c, o, rnd(100000), v.length(), v); break;
        case 1: t.zero(c, o, rnd(100000), rnd(100000)); break;
        case 2: t.setattr(c, o, "a", v); break;
        case 3: {
          std::map<std::string, ceph::bufferlist, std::less<>> kv;
          for (uint64_t k = rnd(50); k > 0; --k) kv["x" + std::to_string(k)] = data(rnd(4));
          t.setattrs(c, o, kv);
          break;
        }
        case 4: {
          std::map<std::string, ceph::bufferlist> kv;
          for (uint64_t k = rnd(50); k > 0; --k) kv["x" + std::to_string(k)] = data(rnd(40));
          t.omap_setkeys(c, o, kv);
          break;
        }
        case 5: t.clone(c, o, os[rnd(3)]); break;
        case 6: t.omap_rmkeyrange(c, o, std::string(rnd(3000), 'a'), "b"); break;
        case 7: t.remove(c, o); break;
        case 8: t.truncate(c, o, rnd(1000)); break;
      }
    }
    Txn txn;
    ASSERT_EQ(store::from_ceph(t, &txn, nullptr), 0);
    const uint64_t bound = txn.record_bound();
    EXPECT_FALSE(store::fits_in_record(t, bound - 1));
    EXPECT_TRUE(store::fits_in_record(t, bound));
    EXPECT_TRUE(store::fits_in_record(t, bound + rnd(1 << 20)));
  }
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"mon_host", "127.0.0.1:1"}, {"log_file", ""}, {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
