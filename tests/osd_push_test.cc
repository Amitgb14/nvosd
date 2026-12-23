// Objects as pushes (osd/push.h), from a real store on a file.
#include <fcntl.h>
#include <sys/stat.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include "osd/push.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"

using namespace nvosd;
using namespace nvosd::osd;
using store::Store;
using store::Txn;

namespace {

constexpr uint64_t kB = 4096;

hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 7, 1, ""); }
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}

class PushTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-push-XXXXXX";
    int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    close(fd);
    path = p;
  }
  void TearDown() override { unlink(path.c_str()); }

  // f(store) on a new store.
  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      std::string err;
      auto s = co_await Store::open(path, opts, &err);
      EXPECT_TRUE(s) << err;
      if (s) {
        co_await f(*s);
        co_await s->close();
      }
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }
  rt::Task<void> write(Store& s, const hobject_t& o, uint64_t off, std::string data) {
    Txn t;
    t.write(o, off, bl(data));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  }
  // Damage the byte of o at off, on the disk.
  void rot(Store& s, const hobject_t& o, uint64_t off) {
    int fd = ::open(path.c_str(), O_RDWR);
    char c = 0;
    const off_t at = s.disk_offset(o, off);
    EXPECT_EQ(::pread(fd, &c, 1, at), 1);
    c ^= 1;
    EXPECT_EQ(::pwrite(fd, &c, 1, at), 1);
    EXPECT_EQ(::fsync(fd), 0);
    ::close(fd);
  }
  static void expect_unreadable(const PushOp& p, const hobject_t& o, int err) {
    EXPECT_EQ(err, -EIO);
    EXPECT_EQ(p.soid, o);
    EXPECT_TRUE(is_unreadable(p));
    EXPECT_TRUE(is_absent(p));  // for OSDs that know only this one
    EXPECT_EQ(p.data.length(), 0u);
    EXPECT_FALSE(carries_object({p}));
  }

  std::string path;
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
};

TEST_F(PushTest, WholeObject) {
  run([&](Store& s) -> rt::Task<void> {
    const auto o = obj("a");
    const std::string data = std::string(kB, 'a') + std::string(kB + 100, 'b');
    Txn t;
    t.write(o, 0, bl(data));
    t.setattr(o, "_x", bl("1"));
    t.omap_setkeys(o, {{"k", bl("v")}});
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    int err = 1;
    PushOp p = co_await read_push(s, o, eversion_t(3, 4), &err);
    EXPECT_EQ(err, 0);
    EXPECT_TRUE(carries_object({p}));
    EXPECT_EQ(p.version, eversion_t(3, 4));
    EXPECT_EQ(p.recovery_info.size, data.size());
    EXPECT_EQ(p.data.to_str(), data);
    EXPECT_EQ(p.attrset.at("_x").to_str(), "1");
    EXPECT_EQ(p.attrset.count(store::kVersionAttr), 1u);
    EXPECT_EQ(p.omap_entries.at("k").to_str(), "v");
  });
}

TEST_F(PushTest, SizesAroundABlock) {
  run([&](Store& s) -> rt::Task<void> {
    for (uint64_t n : {uint64_t(1), kB - 1, kB, kB + 1, 64 * kB, 1024 * kB + 1}) {
      const auto o = obj("s" + std::to_string(n));
      co_await write(s, o, 0, std::string(n, 'x'));
      int err = 1;
      PushOp p = co_await read_push(s, o, eversion_t(), &err);
      EXPECT_EQ(err, 0) << n;
      EXPECT_EQ(p.data.to_str(), std::string(n, 'x')) << n;
      EXPECT_EQ(p.recovery_info.size, n);
      rot(s, o, n - 1);  // its last byte
      p = co_await read_push(s, o, eversion_t(), &err);
      expect_unreadable(p, o, err);
    }
  });
}

TEST_F(PushTest, EmptyObjectIsNotAbsent) {
  run([&](Store& s) -> rt::Task<void> {
    Txn t;
    t.touch(obj("e"));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    int err = 1;
    PushOp p = co_await read_push(s, obj("e"), eversion_t(), &err);
    EXPECT_EQ(err, 0);
    EXPECT_TRUE(carries_object({p}));
    EXPECT_EQ(p.recovery_info.size, 0u);
    EXPECT_TRUE(p.data_included.empty());
  });
}

TEST_F(PushTest, HolesAreNotSent) {
  run([&](Store& s) -> rt::Task<void> {
    const auto o = obj("h");
    co_await write(s, o, 2 * kB, std::string(kB, 'm'));
    co_await write(s, o, 10 * kB, std::string(50, 'z'));
    int err = 1;
    PushOp p = co_await read_push(s, o, eversion_t(), &err);
    EXPECT_EQ(err, 0);
    EXPECT_EQ(p.recovery_info.size, 10 * kB + 50);
    EXPECT_EQ(p.data.length(), p.data_included.size());
    EXPECT_FALSE(p.data_included.intersects(0, 2 * kB));
    EXPECT_FALSE(p.data_included.intersects(3 * kB, kB));
    // Put together as the receiver does.
    std::string got(p.recovery_info.size, '\0');
    uint64_t pos = 0;
    for (auto i = p.data_included.begin(); i != p.data_included.end(); ++i) {
      got.replace(i.get_start(), i.get_len(), p.data.to_str().substr(pos, i.get_len()));
      pos += i.get_len();
    }
    std::string want(10 * kB + 50, '\0');
    want.replace(2 * kB, kB, std::string(kB, 'm'));
    want.replace(10 * kB, 50, std::string(50, 'z'));
    EXPECT_TRUE(got == want);
  });
}

TEST_F(PushTest, AbsentIsNotAReadError) {
  run([&](Store& s) -> rt::Task<void> {
    int err = 1;
    PushOp p = co_await read_push(s, obj("none"), eversion_t(), &err);
    EXPECT_EQ(err, 0);
    EXPECT_TRUE(is_absent(p));
    EXPECT_FALSE(is_unreadable(p));
    EXPECT_FALSE(carries_object({p}));
  });
}

// Damage anywhere, also in a piece a later write put there, and also when a
// good copy of the data is still in the store's cache.
TEST_F(PushTest, DamageIsAReadError) {
  run([&](Store& s) -> rt::Task<void> {
    for (uint64_t at : {uint64_t(0), 3 * kB + 5, 7 * kB, 8 * kB - 1}) {
      const auto o = obj("d" + std::to_string(at));
      co_await write(s, o, 0, std::string(8 * kB, 'd'));
      co_await write(s, o, 3 * kB, std::string(kB, 'e'));
      ceph::bufferlist cached;
      EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &cached), 0);
      rot(s, o, at);
      int err = 0;
      PushOp p = co_await read_push(s, o, eversion_t(), &err);
      expect_unreadable(p, o, err);
    }
  });
}

// The disk returns less than asked for.
TEST_F(PushTest, FailedReadIsAReadError) {
  run([&](Store& s) -> rt::Task<void> {
    const auto o = obj("f");
    co_await write(s, o, 0, std::string(4 * kB, 'f'));
    struct stat st;
    EXPECT_EQ(::stat(path.c_str(), &st), 0);
    EXPECT_EQ(::truncate(path.c_str(), s.disk_offset(o, kB)), 0);
    int err = 0;
    PushOp p = co_await read_push(s, o, eversion_t(), &err);
    expect_unreadable(p, o, err);
    EXPECT_EQ(::truncate(path.c_str(), st.st_size), 0);
  });
}

// A repair takes only a copy at the version of the one it replaces.
TEST_F(PushTest, VersionOfAPush) {
  run([&](Store& s) -> rt::Task<void> {
    const auto o = obj("v");
    Txn t;
    t.write(o, 0, bl("data"));
    t.set_version(o, 7);
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    int err = 1;
    PushOp p = co_await read_push(s, o, eversion_t(3, 4), &err);
    EXPECT_TRUE(is_at_version(p, 7));
    EXPECT_FALSE(is_at_version(p, 6));
    EXPECT_FALSE(is_at_version(p, 8));
    p.attrset[store::kVersionAttr] = bl("short");
    EXPECT_FALSE(is_at_version(p, 7));
    p.attrset.erase(store::kVersionAttr);
    EXPECT_FALSE(is_at_version(p, 0));
    EXPECT_FALSE(is_at_version(co_await read_push(s, obj("none"), eversion_t(), &err), 0));
  });
}

// Commits t, a Ceph transaction, as the OSD does.
rt::Task<int> commit(Store& s, ceph::os::Transaction t) {
  Txn txn;
  std::string err;
  EXPECT_EQ(store::from_ceph(t, &txn, &err), 0) << err;
  co_return co_await s.commit(std::move(txn));
}

// A repair of data alone: shorter, longer and with other holes than what is
// there; the rest stays, also an omap that no log record could hold.
TEST_F(PushTest, ReplacedData) {
  run([&](Store& s) -> rt::Task<void> {
    const auto good = obj("good"), bad = obj("bad"), empty = obj("empty");
    const std::string a(3 * kB, 'a'), b(100, 'b');
    Txn t;
    t.write(good, 0, bl(a));
    t.write(good, 10 * kB, bl(b));
    t.truncate(good, 11 * kB);
    t.write(bad, kB, bl(std::string(20 * kB, 'x')));
    t.setattr(bad, "_k", bl("attr"));
    t.omap_setheader(bad, bl("header"));
    t.set_version(bad, 7);
    t.touch(empty);
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    std::map<std::string, ceph::bufferlist> omap;
    for (int i = 0; i < 40; ++i) {  // 2 MB, with a log that takes records of 1 MiB
      std::map<std::string, ceph::bufferlist> kv{{"k" + std::to_string(100 + i), bl(std::string(50000, 'o'))}};
      omap.insert(kv.begin(), kv.end());
      Txn m;
      m.omap_setkeys(bad, kv);
      EXPECT_EQ(co_await s.commit(std::move(m)), 0);
    }
    const coll_t c(spg_t(pg_t(0, 1), shard_id_t::NO_SHARD));
    int err = 0;
    for (auto& from : {good, empty, good}) {
      PushOp p = co_await read_push(s, from, eversion_t(), &err);
      ceph::os::Transaction t2;
      replace_data(p, c, ghobject_t(bad), t2);
      EXPECT_EQ(co_await commit(s, std::move(t2)), 0);
      ceph::bufferlist x, y;
      EXPECT_EQ(co_await s.read_verify(from, &x), 0);
      EXPECT_EQ(co_await s.read_verify(bad, &y), 0);
      EXPECT_TRUE(x.contents_equal(y));
      PushOp q = co_await read_push(s, bad, eversion_t(), &err);
      EXPECT_EQ(q.data_included, p.data_included);  // the holes, too
      EXPECT_EQ(q.recovery_info.size, p.recovery_info.size);
      EXPECT_EQ(q.attrset["_k"].to_str(), "attr");
      EXPECT_EQ(q.omap_header.to_str(), "header");
      EXPECT_TRUE(q.omap_entries == omap);
      EXPECT_TRUE(is_at_version(q, 7));
    }
    // All of it in one transaction, as recovery writes it, is refused, and
    // that changes nothing.
    PushOp q = co_await read_push(s, bad, eversion_t(), &err);
    ceph::os::Transaction all;
    all.remove(c, ghobject_t(bad));
    replace_data(q, c, ghobject_t(bad), all);
    all.omap_setkeys(c, ghobject_t(bad), q.omap_entries);
    EXPECT_EQ(co_await commit(s, std::move(all)), -E2BIG);
    PushOp still = co_await read_push(s, bad, eversion_t(), &err);
    EXPECT_TRUE(still.data.contents_equal(q.data));
    EXPECT_TRUE(still.omap_entries == omap);
    co_await write(s, obj("later"), 0, "x");
  });
}

// A repair for which there is no space is refused, with nothing changed; just
// enough space, and it is done.
TEST_F(PushTest, ReplacedDataWithoutSpace) {
  run([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    const std::string data(4 << 20, 'd');
    co_await write(s, o, 0, data);
    co_await write(s, o, 0, data.substr(0, kB));  // (two pieces)
    int err = 0, fill = 0;
    const PushOp p = co_await read_push(s, o, eversion_t(), &err);
    auto repair = [&]() -> rt::Task<int> {
      ceph::os::Transaction t;
      replace_data(p, coll_t(spg_t(pg_t(0, 1), shard_id_t::NO_SHARD)), ghobject_t(o), t);
      co_return co_await commit(s, std::move(t));
    };
    auto same = [&]() -> rt::Task<void> {
      ceph::bufferlist b;
      EXPECT_EQ(co_await s.read_verify(o, &b), 0);
      EXPECT_TRUE(b.to_str() == data);
    };
    int rc = 0;
    while ((rc = co_await repair()) == 0 && fill < 4000) {
      co_await same();
      co_await write(s, obj("fill" + std::to_string(fill++)), 0, std::string(16 * kB, 'f'));
    }
    EXPECT_EQ(rc, -ENOSPC);
    EXPECT_GT(fill, 100);
    co_await same();
    // Space for one more: again, and nothing leaked in the refused ones.
    for (int i = 0; i < 5; ++i) EXPECT_EQ(co_await repair(), -ENOSPC);
    for (int i = 0; i < 8; ++i) {
      Txn t;
      t.remove(obj("fill" + std::to_string(i)));
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    }
    EXPECT_EQ(co_await repair(), 0);
    co_await same();
    const auto r = co_await s.fsck(true);
    EXPECT_EQ(r.errors, r.orphans);  // (no collection here)
  });
}

TEST(Pushes, OneBadCloneMakesThemAllUnusable) {
  PushOp good, absent, bad;
  absent.attrset[kAbsentAttr];
  bad.attrset[kAbsentAttr];
  bad.attrset[kReadErrorAttr];
  EXPECT_FALSE(carries_object({}));
  EXPECT_TRUE(carries_object({good}));
  EXPECT_TRUE(carries_object({absent, good}));  // a clone trimmed meanwhile
  EXPECT_FALSE(carries_object({bad, good}));
  EXPECT_FALSE(carries_object({good, bad}));
  EXPECT_FALSE(carries_object({good, absent}));
  EXPECT_TRUE(unreadable({bad, good}));
  EXPECT_FALSE(unreadable({absent, good}));
}

}  // namespace
