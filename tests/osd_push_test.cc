// Objects as pushes (osd/push.h), from a real store on a file.
#include <fcntl.h>
#include <sys/stat.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include "osd/push.h"
#include "osd/write_limits.h"
#include "rt/reactor.h"
#include "rt/sync.h"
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
  void run(F&& f, uint64_t log = 0) {  // log: its size, on a larger store
    if (log) opts.log_size = log;
    rt::Reactor r(rt::ReactorOptions{});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, log ? 8 * log : 64 << 20, opts), 0);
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

// Recovery, backfill and scrub's repair all send an object so: with the attribute
// that has its version, or with the older form, as it is. The copies stay equal.
TEST_F(PushTest, TheVersionTravelsAsItIs) {
  run([&](Store& s) -> rt::Task<void> {
    const coll_t c(spg_t(pg_t(0, 1)));
    for (unsigned n : {8, 20})
      for (snapid_t snap : {snapid_t(CEPH_NOSNAP), snapid_t(4)}) {
        auto o = obj("v" + std::to_string(n));
        o.snap = snap;
        const auto mtime = bl(std::string(n, 'm'));
        Txn t;
        t.write(o, 0, bl(std::string(kB, 'a')));
        t.setattr(o, "@mtime", mtime);
        t.set_version(ghobject_t(o), 7);
        EXPECT_EQ(co_await s.commit(std::move(t)), 0);
        int err = 1;
        // (What is asked for is a label, and does not get into the object.)
        std::vector<PushOp> pushes{co_await read_push(s, o, eversion_t(9, 99), &err)};
        EXPECT_EQ(err, 0);
        Txn rm;
        rm.remove(o);
        EXPECT_EQ(co_await s.commit(std::move(rm)), 0);
        std::vector<ceph::os::Transaction> before;
        std::vector<hobject_t> temps;
        ceph::os::Transaction last;
        EXPECT_TRUE(place_pushes({&pushes[0]}, c, shard_id_t::NO_SHARD, 16 << 20, s.max_record(), &before, &temps, &last));
        EXPECT_TRUE(before.empty());
        Txn put;
        EXPECT_EQ(store::from_ceph(last, &put, nullptr), 0);
        EXPECT_EQ(co_await s.commit(std::move(put)), 0);
        const auto on = s.lookup(o);
        EXPECT_TRUE(on) << n;
        if (!on) co_return;
        EXPECT_TRUE(on->xattrs.at("@mtime").contents_equal(mtime)) << n;
        EXPECT_EQ(on->version, 7u);
      }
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

// ---- pushes into a store

constexpr uint64_t kMiB = 1 << 20;
const coll_t kColl{spg_t(pg_t(1, 7))};

PushOp push_of(const hobject_t& o, const std::string& data, std::map<std::string, ceph::bufferlist> omap) {
  PushOp p;
  p.soid = o;
  p.recovery_info.size = data.size();
  if (!data.empty()) p.data_included.insert(0, data.size());
  p.data = bl(data);
  p.attrset["_x"] = bl("new");
  p.omap_header = bl("header");
  p.omap_entries = std::move(omap);
  return p;
}

rt::Task<void> commit_all(Store& s, std::vector<ceph::os::Transaction>& ts) {
  for (auto& t : ts) {
    Txn txn;
    EXPECT_EQ(store::from_ceph(t, &txn, nullptr), 0);
    EXPECT_LE(txn.record_bound(), s.max_record());
    EXPECT_EQ(co_await s.commit(std::move(txn)), 0);
  }
}

// An object larger than one record of the log: in pieces, in place of the old
// one only at the end.
TEST_F(PushTest, PlacesWhatIsLargerThanARecord) {
  run([&](Store& s) -> rt::Task<void> {
    const auto head = obj("o"), other = obj("small");
    const uint64_t max = s.max_record(), piece = max / 2;
    Txn old;
    old.write(head, 0, bl("old"));
    old.setattr(head, "_gone", bl("1"));
    old.omap_setkeys(head, {{"gone", bl("1")}});
    EXPECT_EQ(co_await s.commit(std::move(old)), 0);

    std::map<std::string, ceph::bufferlist> kv;
    for (int i = 0; i < 100; ++i) kv["k" + std::to_string(i)] = bl(std::string(50000, char('a' + i % 26)));
    kv["alone"] = bl(std::string(piece + 1000, 'A'));  // more than a piece, less than the most
    std::string data;
    for (int i = 0; data.size() < 5 * kMiB + 123; ++i) data += std::to_string(i) + ",";
    std::vector<PushOp> pushes{push_of(other, "tiny", {}), push_of(head, data, kv)};
    std::vector<const PushOp*> ps{&pushes[0], &pushes[1]};
    std::vector<ceph::os::Transaction> before, last(1);
    std::vector<hobject_t> temps;
    EXPECT_TRUE(place_pushes(ps, kColl, shard_id_t::NO_SHARD, piece, max, &before, &temps, &last[0]));
    EXPECT_GT(before.size(), 5u);
    co_await commit_all(s, before);
    ceph::bufferlist out;
    EXPECT_EQ(co_await s.read(head, 0, UINT64_MAX, &out), 0);
    EXPECT_EQ(out.to_str(), "old");  // until the last one
    EXPECT_FALSE(s.lookup(other));
    co_await commit_all(s, last);
    int err = 1;
    PushOp got = co_await read_push(s, head, eversion_t(), &err);
    EXPECT_EQ(err, 0);
    EXPECT_EQ(got.data.to_str(), data);
    EXPECT_EQ(got.omap_header.to_str(), "header");
    EXPECT_EQ(got.attrset.count("_gone"), 0u);
    EXPECT_EQ(got.attrset.at("_x").to_str(), "new");
    EXPECT_EQ(got.omap_entries.size(), kv.size());
    EXPECT_TRUE(got.omap_entries == kv);
    got = co_await read_push(s, other, eversion_t(), &err);
    EXPECT_EQ(got.data.to_str(), "tiny");
    EXPECT_EQ(co_await remove_recovery_temps(s), 0);  // nothing is left
    EXPECT_EQ((co_await s.fsck(true)).crc_errors, 0u);
  });
}

TEST_F(PushTest, PlacesASmallOneAtOnce) {
  run([&](Store& s) -> rt::Task<void> {
    for (uint64_t n : {uint64_t(0), uint64_t(1), kB, 2 * kMiB}) {
      PushOp p = push_of(obj("s"), std::string(n, 'd'), {{"k", bl("v")}});
      std::vector<ceph::os::Transaction> before, last(1);
      std::vector<hobject_t> temps;
      EXPECT_TRUE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, s.max_record(), s.max_record(), &before, &temps, &last[0]));
      EXPECT_TRUE(before.empty()) << n;
      co_await commit_all(s, last);
      int err = 1;
      PushOp got = co_await read_push(s, p.soid, eversion_t(), &err);
      EXPECT_EQ(got.data.to_str(), std::string(n, 'd'));
      EXPECT_TRUE(got.omap_entries == p.omap_entries);
    }
  });
}

// A large object as apply_pushes stores it: 0, or why not.
rt::Task<int> store_large(Store& s, rt::Mutex& turn, const PushOp& p, std::function<bool()> live) {
  std::vector<ceph::os::Transaction> before;
  std::vector<hobject_t> temps;
  ceph::os::Transaction last;
  EXPECT_TRUE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, kMaxClientRecord, s.max_record(), &before, &temps, &last));
  EXPECT_FALSE(before.empty());
  co_await turn.lock();
  int r = co_await store_pieces(s, std::move(before), std::move(temps), [] { return uint64_t(0); }, std::move(live), std::chrono::milliseconds(0));
  turn.unlock();
  if (r < 0) co_return r;
  Txn t;
  EXPECT_EQ(store::from_ceph(last, &t, nullptr), 0);
  EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  co_return 0;
}

// The transaction that puts the pieces in place is refused: they go, and the old
// object stays as it was.
TEST_F(PushTest, RemovesThePiecesOfARefusedOne) {
  run([&](Store& s) -> rt::Task<void> {
    for (int objects : {1, 3}) {
      std::vector<PushOp> pushes;
      std::vector<const PushOp*> ps;
      for (int i = 0; i < objects; ++i) {
        Txn t;
        t.write(obj("r" + std::to_string(i)), 0, bl("old"));
        EXPECT_EQ(co_await s.commit(std::move(t)), 0);
        pushes.push_back(
            push_of(obj("r" + std::to_string(i)), "new",
                    {{"k1", bl(std::string(700000, '1'))}, {"k2", bl(std::string(700000, '2'))}}));
      }
      for (auto& p : pushes) ps.push_back(&p);
      std::vector<ceph::os::Transaction> before;
      std::vector<hobject_t> temps;
      ceph::os::Transaction last;
      EXPECT_TRUE(place_pushes(ps, kColl, shard_id_t::NO_SHARD, kMiB, s.max_record(), &before,
                               &temps, &last));
      EXPECT_EQ(int(temps.size()), objects);
      EXPECT_EQ(co_await store_pieces(s, std::move(before), temps, [] { return uint64_t(0); }, [] { return true; }), 0);
      for (auto& o : temps) EXPECT_TRUE(s.lookup(o));
      EXPECT_EQ(co_await remove_pieces(s, temps), 0);
      for (auto& o : temps) EXPECT_FALSE(s.lookup(o));
      EXPECT_EQ(co_await remove_recovery_temps(s), 0);
      for (auto& p : pushes) {
        ceph::bufferlist out;
        EXPECT_EQ(co_await s.read(p.soid, 0, UINT64_MAX, &out), 0);
        EXPECT_EQ(out.to_str(), "old");
      }
    }
  });
}

PushOp large(const hobject_t& o, int mib, int round) {
  std::map<std::string, ceph::bufferlist> kv;
  for (int i = 0; i < mib; ++i) kv["k" + std::to_string(i)] = bl(std::string(kMiB, char('a' + (i + round) % 26)));
  return push_of(o, "data", std::move(kv));
}

// A store that fills up by 4 MiB at a time, with `n` pushes at once at every
// step and client writes in between: each push is stored whole or refused with
// the old object as it was, and nothing else is left. With space again, all are
// stored.
class PushFillTest : public PushTest, public ::testing::WithParamInterface<int> {};

TEST_P(PushFillTest, StoredOrRefused) {
  const int n = GetParam(), mib = n == 1 ? 40 : n == 2 ? 20 : 14;
  run([&](Store& s) -> rt::Task<void> {
    rt::Mutex turn;
    std::vector<int> round(n, 0);  // what each object has
    int stored = 0, refused = 0, writes = 0, fills = 0;
    auto step = [&](int now) -> rt::Task<int> {
      rt::WaitGroup g, w;
      bool done = false;
      int bad = 0;
      g.add(n);
      for (int i = 0; i < n; ++i)
        rt::spawn_fn([&, i]() -> rt::Task<void> {
          const PushOp p = large(obj("o" + std::to_string(i)), mib, now);
          const int r = co_await store_large(s, turn, p, [] { return true; });
          EXPECT_TRUE(r == 0 || r == -ENOSPC) << r;
          if (r == 0) round[i] = now;
          ++(r == 0 ? stored : refused);
          bad += r != 0;
          g.done();
        });
      w.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!done) {  // (without space, see #98, they fail)
          Txn t;
          t.write(obj("client"), 0, bl(std::string(64 << 10, 'c')));
          t.omap_setkeys(obj("log"), {{"e" + std::to_string(writes % 100), bl(std::string(200, 'l'))}});
          const int r = co_await s.commit(std::move(t));
          EXPECT_TRUE(r == 0 || r == -ENOSPC) << r;
          ++writes;
          co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(500));
        }
        w.done();
      });
      co_await g.wait();
      done = true;
      co_await w.wait();
      for (int i = 0; i < n; ++i) {
        auto on = s.lookup(obj("o" + std::to_string(i)));
        EXPECT_TRUE(on);
        if (!on) continue;
        auto kv = s.omap_all(*on);
        EXPECT_EQ(int(kv.size()), mib);
        EXPECT_EQ(kv["k0"].to_str(), std::string(kMiB, char('a' + round[i] % 26)));
      }
      co_return bad;
    };
    EXPECT_EQ(co_await step(1), 0);
    const auto objects = s.stats().objects;
    int now = 1;
    for (bool full = false; !full && !::testing::Test::HasFailure();) {
      Txn t;
      t.write(obj("f" + std::to_string(fills)), 0, bl(std::string(4 * kMiB, 'f')));
      const int r = co_await s.commit(std::move(t));
      full = r != 0;
      fills += r == 0;
      if (fills >= 40) co_await step(++now);  // (there is room for sure before)
      EXPECT_EQ(s.stats().objects, objects + fills);
      EXPECT_EQ(co_await remove_recovery_temps(s), 0);
    }
    std::cout << n << " at once: " << stored << " stored, " << refused << " refused, " << fills << " fills, " << writes
              << " client writes" << std::endl;
    EXPECT_GT(stored, 5 * n);
    EXPECT_GT(refused, n);
    for (int i = 0; i < fills; ++i) {
      Txn t;
      t.remove(obj("f" + std::to_string(i)));
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    }
    EXPECT_EQ(co_await step(++now), 0);
    EXPECT_EQ((co_await s.fsck(true)).crc_errors, 0u);
  }, 64 * kMiB);
}
INSTANTIATE_TEST_SUITE_P(AtOnce, PushFillTest, ::testing::Values(1, 2, 8));

// A small object, as apply_pushes stores it: 0, or why not.
rt::Task<int> store_small(Store& s, const PushOp& p, std::function<bool()> live) {
  std::vector<ceph::os::Transaction> before;
  std::vector<hobject_t> temps;
  ceph::os::Transaction last;
  EXPECT_TRUE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, kMaxClientRecord, s.max_record(), &before, &temps, &last));
  EXPECT_TRUE(before.empty());
  if (!room_now(s, last, 0))
    if (int r = co_await room_for_push(s, last, [] { return uint64_t(0); }, std::move(live), std::chrono::milliseconds(0)); r < 0) co_return r;
  Txn t;
  EXPECT_EQ(store::from_ceph(last, &t, nullptr), 0);
  const int r = co_await s.commit(std::move(t));
  EXPECT_EQ(r, 0);  // it would stop the OSD
  co_return r;
}

// On a full store those that wait for their turn are refused with the first one,
// not each after a wait of its own.
TEST_F(PushTest, ThoseInLineAreRefusedTogether) {
  run([&](Store& s) -> rt::Task<void> {
    PiecesTurn turn;
    const auto wait = std::chrono::milliseconds(600);
    std::vector<rt::Clock::duration> took;
    const auto began = rt::Clock::now();
    rt::WaitGroup g;
    g.add(4);
    for (int i = 0; i < 4; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        const PushOp p = large(obj("o" + std::to_string(i)), 14, 1);
        std::vector<ceph::os::Transaction> before;
        std::vector<hobject_t> temps;
        ceph::os::Transaction last;
        EXPECT_TRUE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, kMaxClientRecord, s.max_record(), &before, &temps, &last));
        const auto left = co_await wait_for_turn(turn, wait);
        EXPECT_LE(left, wait);
        EXPECT_GE(left.count(), 0);
        // (No room: all of the store is to stay free.)
        EXPECT_EQ(co_await store_pieces(s, std::move(before), std::move(temps), [&] { return s.data_size(); },
                                        [] { return true; }, left), -ENOSPC);
        turn.unlock(true);
        took.push_back(rt::Clock::now() - began);
        g.done();
      });
    co_await g.wait();
    EXPECT_GE(took.front(), wait);                                        // the first one has its time
    EXPECT_LT(took.back(), wait + std::chrono::milliseconds(500));        // 2.4 s one by one
    EXPECT_GT(co_await wait_for_turn(turn, wait), wait - std::chrono::milliseconds(50));  // no wait: all its time
    // Behind one that was stored it has all its time as well, however long that took.
    bool second = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await wait_for_turn(turn, wait), wait);
      turn.unlock(false);
      second = true;
    });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(second);
    turn.unlock(false);
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(second);
  }, 64 * kMiB);
}

// Pushes of any size, by the thousand, to a store with no room: each is refused
// with the old object as it was. They take nothing of what is kept for deletes
// and for the writes that the PG log has.
TEST_F(PushTest, NoRoomForASmallOne) {
  run([&](Store& s) -> rt::Task<void> {
    auto yes = [] { return true; };
    co_await write(s, obj("o"), 0, "old");
    int fills = 0;
    for (int r = 0; r == 0; ++fills)
      r = co_await store_small(s, push_of(obj("f" + std::to_string(fills)), std::string(kMiB, 'f'), {}), yes);
    --fills;
    EXPECT_GT(fills, 100);
    int tiny = 0;  // (these have some room left)
    for (int r = 0; r == 0 && tiny < 20000; ++tiny)
      r = co_await store_small(s, push_of(obj("t" + std::to_string(tiny)), "", {{"k", bl(std::string(3000, 'v'))}}), yes);
    EXPECT_LT(tiny, 20000);
    const auto objects = s.stats().objects;
    const uint64_t slack = s.slack();
    EXPECT_GT(slack, 0u);
    for (uint64_t n : {uint64_t(0), uint64_t(1), kB, kB + 1, kMiB, 8 * kMiB})
      for (int i = 0; i < 20; ++i) {
        const int r = co_await store_small(s, push_of(obj("o"), std::string(n, 'n'), {{"k", bl(std::string(3000, 'v'))}}), yes);
        if (n >= kMiB) EXPECT_EQ(r, -ENOSPC) << n;
      }
    EXPECT_EQ(s.stats().objects, objects);
    // What a primary has logged is still taken, and so are deletes.
    Txn logged;
    logged.write(obj("logged"), 0, bl(std::string(64 << 10, 'l')));
    EXPECT_EQ(co_await s.commit(std::move(logged)), 0);
    Txn t;
    for (int i = 0; i < 20; ++i) t.remove(obj("f" + std::to_string(i)));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    // There is room after a checkpoint. If the reservation, or the interval,
    // ended meanwhile, the push is too old.
    const PushOp late = push_of(obj("late"), std::string(8 * kMiB, 'n'), {});
    int asked = 0;
    EXPECT_EQ(co_await store_small(s, late, [&] { ++asked; return false; }), -ERESTART);
    EXPECT_EQ(asked, 1);
    EXPECT_FALSE(s.lookup(obj("late")));
    EXPECT_EQ(co_await store_small(s, late, yes), 0);
    EXPECT_EQ((co_await s.fsck(true)).crc_errors, 0u);
  }, 64 * kMiB);
}

TEST_F(PushTest, BytesAdded) {
  run([&](Store& s) -> rt::Task<void> {
    co_await write(s, obj("o"), 0, std::string(1000, 'x'));
    PushOp absent;
    absent.soid = obj("o");
    absent.attrset[kAbsentAttr];
    EXPECT_EQ(bytes_added(s, {}), 0);
    EXPECT_EQ(bytes_added(s, {absent}), 0);
    EXPECT_EQ(bytes_added(s, {push_of(obj("new"), std::string(5000, 'y'), {})}), 5000);
    EXPECT_EQ(bytes_added(s, {push_of(obj("o"), std::string(1000, 'y'), {})}), 0);
    EXPECT_EQ(bytes_added(s, {push_of(obj("o"), "", {})}), -1000);
    EXPECT_EQ(bytes_added(s, {push_of(obj("new"), "12", {}), push_of(obj("o"), std::string(1001, 'y'), {})}), 3);
  });
}

// The PG changes after any piece: the old object stays, and nothing else.
TEST_F(PushTest, StopsWhenThePgChanges) {
  run([&](Store& s) -> rt::Task<void> {
    rt::Mutex turn;
    co_await write(s, obj("o"), 0, "old");
    const PushOp p = large(obj("o"), 40, 0);
    int pieces = 0;
    for (int stop = 1;; ++stop) {
      int asked = 0;
      const int r = co_await store_large(s, turn, p, [&] { return ++asked < stop; });
      if (r == 0) {
        pieces = asked;
        EXPECT_EQ(stop, pieces + 1);  // not before
        break;
      }
      EXPECT_EQ(r, -ERESTART);
      EXPECT_EQ(asked, stop);
      EXPECT_EQ(s.stats().objects, 1u);
      ceph::bufferlist out;
      EXPECT_EQ(co_await s.read(obj("o"), 0, UINT64_MAX, &out), 0);
      EXPECT_EQ(out.to_str(), "old");
      if (stop > 100) break;
    }
    EXPECT_GE(pieces, 4);
    EXPECT_EQ(s.stats().objects, 1u);
    int err = 1;
    PushOp got = co_await read_push(s, obj("o"), eversion_t(), &err);
    EXPECT_TRUE(got.omap_entries == p.omap_entries);
  }, 64 * kMiB);
}

// Somebody writes to the object, makes it or removes it between two pieces: what
// is there by then stays. (A write to another one changes nothing.)
TEST_F(PushTest, StopsWhenTheObjectChanges) {
  run([&](Store& s) -> rt::Task<void> {
    enum { kWrite, kMake, kRemove, kOther };
    for (int what : {kWrite, kMake, kRemove, kOther}) {
      rt::Mutex turn;
      const auto o = obj("o" + std::to_string(what));
      auto put = [&](const hobject_t& o, const char* data, uint64_t version) {
        Txn t;
        t.write(o, 0, bl(data));
        t.set_version(o, version);
        return t;
      };
      if (what != kMake) EXPECT_EQ(co_await s.commit(put(o, "old", 76)), 0);
      const PushOp p = large(o, 40, 0);
      const std::vector<const PushOp*> ps{&p};
      const auto then = stored_versions(s, ps);
      EXPECT_EQ(then[0], what == kMake ? std::nullopt : std::optional<uint64_t>(76));
      int asked = 0;
      rt::WaitGroup g;
      const int r = co_await store_large(s, turn, p, [&] {
        if (++asked == 1) {
          g.add();
          rt::spawn_fn([&]() -> rt::Task<void> {
            Txn t;
            if (what == kRemove) t.remove(o);
            else t = put(what == kOther ? obj("other") : o, "new", 77);
            EXPECT_EQ(co_await s.commit(std::move(t)), 0);
            g.done();
          });
        }
        return stored_versions(s, ps) == then;
      });
      co_await g.wait();
      EXPECT_EQ(co_await remove_recovery_temps(s), 0);
      if (what == kOther) {
        EXPECT_EQ(r, 0);
        continue;
      }
      EXPECT_EQ(r, -ERESTART) << what;
      EXPECT_EQ(bool(s.lookup(o)), what != kRemove);
      if (what == kRemove) continue;
      ceph::bufferlist out;
      EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &out), 0);
      EXPECT_EQ(out.to_str(), "new");
    }
  }, 64 * kMiB);
}

// The store closes in the middle: no error of the store, and the next start
// finds the old object and removes the rest.
TEST_F(PushTest, StoreClosesInTheMiddle) {
  int left = 0;
  run([&](Store& s) -> rt::Task<void> {
    rt::Mutex turn;
    co_await write(s, obj("o"), 0, "old");
    rt::WaitGroup g;
    bool closing = false;
    const PushOp p = large(obj("o"), 40, 0);
    const int r = co_await store_large(s, turn, p, [&] {
      if (!closing && s.stats().objects > 1) {  // the first piece is there
        closing = true;
        g.add();
        rt::spawn_fn([&]() -> rt::Task<void> {
          co_await s.close();
          g.done();
        });
      }
      return true;
    });
    EXPECT_EQ(r, -ESHUTDOWN);
    co_await g.wait();
    std::string err;
    auto again = co_await Store::open(path, opts, &err);
    EXPECT_TRUE(again) << err;
    if (!again) co_return;
    left = co_await remove_recovery_temps(*again);
    EXPECT_EQ(again->stats().objects, 1u);
    co_await again->close();
  }, 64 * kMiB);
  EXPECT_EQ(left, 1);
}

// A value that no transaction can hold: refused, and nothing is changed.
TEST_F(PushTest, RefusesAValueTheLogCannotTake) {
  run([&](Store& s) -> rt::Task<void> {
    const uint64_t max = s.max_record();
    for (int what = 0; what < 3; ++what) {
      PushOp p = push_of(obj("v"), "d", {});
      const auto v = bl(std::string(max, 'v'));
      if (what == 0) p.omap_entries["k"] = v;
      if (what == 1) p.attrset["_big"] = v;
      if (what == 2) p.omap_header = v;
      std::vector<ceph::os::Transaction> before;
      std::vector<hobject_t> temps;
      ceph::os::Transaction last;
      EXPECT_FALSE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, max / 2, max, &before, &temps, &last)) << what;
      EXPECT_TRUE(before.empty());
      EXPECT_TRUE(last.empty());
    }
    co_return;
  });
}

// The largest value of every kind that a client's write may bring, to objects
// whose names are the worst for the temporary one: it can be recovered to the
// OSD with the smallest log.
TEST_F(PushTest, PlacesTheLargestAcceptedValue) {
  run([&](Store& s) -> rt::Task<void> {
    const std::string dots(300, '.'), most(2048, '%'), ns(256, '_');
    for (const hobject_t& o : {obj("o"), obj(dots), obj(most),
                               hobject_t(object_t(most), most, CEPH_NOSNAP, 5, 1, ns),
                               hobject_t(object_t("."), "", CEPH_NOSNAP, 5, 1, ns)})
      for (int kind = 0; kind < 3; ++kind) {
        auto change = [&](uint64_t n) {
          ceph::os::Transaction t;
          const ghobject_t g(o);
          auto v = bl(std::string(n, 'v'));
          std::map<std::string, ceph::bufferlist> kv{{"k", v}};
          if (kind == 0) t.omap_setkeys(kColl, g, kv);
          if (kind == 1) t.omap_setheader(kColl, g, v);
          if (kind == 2) t.setattr(kColl, g, "_v", v);
          return t;
        };
        uint64_t yes = 0, no = 16 * kMiB;
        while (no - yes > 1) {
          const uint64_t n = (yes + no) / 2;
          auto t = change(n);
          (store::fits_in_record(t, kMaxClientRecord) ? yes : no) = n;
        }
        EXPECT_GT(yes, 11 * kMiB);
        PushOp p = push_of(o, "data", {});
        const auto v = bl(std::string(yes, 'v'));
        if (kind == 0) p.omap_entries["k"] = v;
        if (kind == 1) p.omap_header = v;
        if (kind == 2) p.attrset["_v"] = v;
        std::vector<ceph::os::Transaction> before, last(1);
        std::vector<hobject_t> temps;
        // (Even with no more room than the client's write had.)
        EXPECT_TRUE(place_pushes({&p}, kColl, shard_id_t::NO_SHARD, kMaxClientRecord,
                                 kMaxClientRecord, &before, &temps, &last[0])) << kind << " " << o;
        co_await commit_all(s, before);
        co_await commit_all(s, last);
        int err = 1;
        PushOp got = co_await read_push(s, o, eversion_t(), &err);
        EXPECT_EQ(err, 0);
        EXPECT_TRUE(got.omap_entries == p.omap_entries);
        EXPECT_TRUE(got.omap_header.contents_equal(p.omap_header));
        EXPECT_TRUE(got.attrset["_v"].contents_equal(p.attrset["_v"]));
        Txn rm;
        rm.remove(o);
        EXPECT_EQ(co_await s.commit(std::move(rm)), 0);
      }
  }, kMinLog);
}

// A crash before the last transaction leaves the old object, and pieces that
// the next start removes. Other objects, of any pool, stay.
TEST_F(PushTest, RemovesWhatACrashLeft) {
  run([&](Store& s) -> rt::Task<void> {
    std::vector<hobject_t> stay{obj("o"), hobject_t(object_t("maps"), "", CEPH_NOSNAP, 0, -1, ""),
                                hobject_t(object_t("z"), "", 5, 9, 0, "ns")};
    Txn t;
    for (auto& o : stay) t.write(o, 0, bl("old"));
    for (int i = 0; i < 600; ++i)  // several batches, and pools
      t.touch(recovery_temp(hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, i * 7919, i % 3, ""), i % 2));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    EXPECT_EQ(co_await remove_recovery_temps(s), 600);
    EXPECT_EQ(s.stats().objects, stay.size());
    for (auto& o : stay) EXPECT_TRUE(s.lookup(o));
    EXPECT_EQ(co_await remove_recovery_temps(s), 0);
  });
}

// (Clones and heads, namespaces and keys: none may share a name.)
TEST(RecoveryTemp, NamesAreApart) {
  std::set<hobject_t> names;
  for (snapid_t snap : {snapid_t(CEPH_NOSNAP), snapid_t(1), snapid_t(2)})
    for (const char* key : {"", "k"})
      for (const char* ns : {"", "n"}) {
        const hobject_t o(object_t("o"), key, snap, 5, 7, ns), t = recovery_temp(o, UINT64_MAX);
        EXPECT_TRUE(t.is_temp());
        EXPECT_EQ(t.get_hash(), o.get_hash());  // in the PG's collection
        EXPECT_TRUE(names.insert(t).second) << o;
        EXPECT_EQ(t.oid.name.size(), 40u);
      }
}

}  // namespace
