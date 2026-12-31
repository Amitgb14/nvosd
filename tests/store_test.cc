#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <iostream>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/deleter.h"
#include "rt/aligned.h"
#include "rt/reactor.h"
#include "store/btree.h"
#include "store/ceph_txn.h"
#include "store/store.h"

using namespace nvosd;
using store::Store;
using store::StoreOptions;
using store::Txn;

namespace {

hobject_t obj(const std::string& name, int64_t pool = 1) {
  return hobject_t(object_t(name), "", CEPH_NOSNAP, std::hash<std::string>{}(name) & 0xffffffff, pool, "");
}
// An object with a chosen hash (its placement: pg ps = hash & (2^bits - 1)).
hobject_t obj_h(const std::string& name, uint32_t hash, int64_t pool = 1) {
  return hobject_t(object_t(name), "", CEPH_NOSNAP, hash, pool, "");
}
coll_t pg_coll(uint32_t ps, int64_t pool = 1, shard_id_t shard = shard_id_t::NO_SHARD) {
  return coll_t(spg_t(pg_t(ps, pool), shard));
}
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
std::string str(const ceph::bufferlist& b) { return b.to_str(); }
// In one buffer, `skew` bytes after the start of a page.
ceph::bufferlist paged(const std::string& s, size_t skew = 0) {
  ceph::bufferptr p = ceph::buffer::create_page_aligned(skew + s.size());
  std::memcpy(p.c_str() + skew, s.data(), s.size());
  p.set_offset(skew);
  p.set_length(s.size());
  ceph::bufferlist b;
  b.push_back(std::move(p));
  return b;
}
// Bytes that differ from block to block.
std::string pattern(size_t n, uint32_t seed) {
  std::mt19937 rng(seed);
  std::string s(n, '\0');
  for (auto& c : s) c = char(rng());
  return s;
}

class StoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-store-XXXXXX";
    int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    close(fd);
    path = p;
  }
  void TearDown() override { unlink(path.c_str()); }

  // Run a coroutine to completion on a fresh reactor.
  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{.aio_depth = aio_depth});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await f();
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }
  rt::Task<std::unique_ptr<Store>> open() {
    std::string err;
    auto s = co_await Store::open(path, opts, &err);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  rt::Task<std::string> read_all(Store& s, const hobject_t& o) {
    ceph::bufferlist out;
    int r = co_await s.read(o, 0, UINT64_MAX, &out);
    co_return r < 0 ? "<" + std::to_string(r) + ">" : str(out);
  }

  // An object's omap; empty if there is no such object.
  static std::map<std::string, std::string> omap(Store& s, const ghobject_t& o) {
    std::map<std::string, std::string> out;
    if (auto on = s.lookup(o))
      for (auto& [k, v] : s.omap_all(*on)) out[k] = str(v);
    return out;
  }
  static std::map<std::string, std::string> omap(Store& s, const hobject_t& o) { return omap(s, ghobject_t(o)); }
  rt::Task<void> fsck_clean(Store& s, bool deep = true) {
    auto r = co_await s.fsck(deep);
    EXPECT_EQ(r.errors, r.orphans);  // (most tests make no collections)
    EXPECT_EQ(r.lone_pages, 0u);
    for (auto& w : r.problems)
      if (w.find("in no collection") == std::string::npos) ADD_FAILURE() << w;
  }

  unsigned aio_depth = 256;
  std::string path;
  StoreOptions opts{.durability = store::Durability::kLab,
                    .log_size = 4 << 20};
};

// close() used to shut the device under commits that were still running, and
// under those its own checkpoint had just woken.
TEST_F(StoreTest, CloseWaitsForRunningCommits) {
  opts.log_size = 1 << 20;
  const int n = 12;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::vector<int> rc(n, 1);
    for (int i = 0; i < n; ++i)  // more than the log holds: some wait for a checkpoint
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj("w" + std::to_string(i)), 0, bl(std::string(8192, char('a' + i))));
        t.omap_setkeys(obj("w" + std::to_string(i)), {{"k", bl(std::string(200 << 10, 'v'))}});
        rc[i] = co_await s->commit(std::move(t));
      });
    co_await s->close();
    for (int i = 0; i < n; ++i) EXPECT_EQ(rc[i], 0) << i;
    Txn t;
    t.touch(obj("late"));
    EXPECT_EQ(co_await s->commit(std::move(t)), -ESHUTDOWN);
    s.reset();
    s = co_await open();
    for (int i = 0; i < n; ++i)
      EXPECT_EQ(co_await read_all(*s, obj("w" + std::to_string(i))), std::string(8192, char('a' + i))) << i;
    EXPECT_EQ(s->lookup(obj("late")), nullptr);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The task that waits to return freed space kept a closed store, and its open
// device, for good when the reactor stopped before the task woke, as nvstore's
// does at umount: the space of an image removed after that never came back.
TEST_F(StoreTest, ClosedStoreLetsGoOfTheDevice) {
  auto open_fds = [&] {
    int n = 0;
    for (int fd = 0; fd < 1024; ++fd) {
      char to[256];
      ssize_t l = ::readlink(("/proc/self/fd/" + std::to_string(fd)).c_str(), to, sizeof to);
      n += l > 0 && std::string_view(to, l) == path;
    }
    return n;
  };
  rt::Reactor r(rt::ReactorOptions{.aio_depth = aio_depth});
  bool waited = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 2; ++i) {  // the second frees the first's blocks
      Txn t;
      t.write(obj("a"), 0, bl(std::string(64 << 10, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_EQ(open_fds(), 1);
    waited = true;
    co_await s->close();
    s.reset();
    r.stop();
  });
  r.run();
  EXPECT_TRUE(waited);
  EXPECT_EQ(open_fds(), 0);
}

// Writers that never stop do not hold up close(): it refuses new commits.
TEST_F(StoreTest, CloseDuringWrites) {
  opts.log_size = 1 << 20;
  const int writers = 4;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::vector<int> acked(writers, 0), last(writers, 0);
    rt::WaitGroup wg;
    wg.add(writers);
    for (int w = 0; w < writers; ++w)
      rt::spawn_fn([&, w]() -> rt::Task<void> {
        for (int i = 0; last[w] == 0; ++i) {
          Txn t;
          t.write(obj(std::to_string(w) + "." + std::to_string(i % 50)), 0,
                  bl(std::to_string(i) + std::string(5000, 'x')));
          last[w] = co_await s->commit(std::move(t));
          if (last[w] == 0) acked[w] = i + 1;
        }
        wg.done();
      });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(100));
    co_await s->close();
    co_await wg.wait();
    s.reset();
    s = co_await open();
    for (int w = 0; w < writers; ++w) {
      EXPECT_EQ(last[w], -ESHUTDOWN);
      EXPECT_GT(acked[w], 0);
      for (int i = std::max(0, acked[w] - 50); i < acked[w]; ++i)
        EXPECT_EQ(co_await read_all(*s, obj(std::to_string(w) + "." + std::to_string(i % 50))),
                  std::to_string(i) + std::string(5000, 'x'));
    }
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A transaction too large for the log is refused, and takes no space.
TEST_F(StoreTest, TooLargeTransactionTakesNoSpace) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const uint64_t used = s->stats().data_bytes_used;
    for (int i = 0; i < 5; ++i) {
      Txn t;
      t.write(obj("a"), 0, bl(std::string(4 << 20, 'a')));
      t.omap_setkeys(obj("a"), {{"k", bl(std::string(opts.log_size / 4, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), -E2BIG);
    }
    EXPECT_EQ(s->stats().data_bytes_used, used);
    EXPECT_EQ(s->lookup(obj("a")), nullptr);
    Txn t;
    t.touch(obj("b"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->close();
  });
}

// record_bound() is never below what a transaction takes in the log, and one
// at max_record() is committed, whatever free blocks there are for its data.
TEST_F(StoreTest, RecordBound) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    EXPECT_EQ(s->max_record(), opts.log_size / 4 - 4096);
    // No two free blocks side by side, but at the end.
    for (int i = 0; i < 6000; ++i) {
      Txn t;
      t.write(obj("f" + std::to_string(i)), 0, bl(std::string(4096, 'f')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    std::string rest(1 << 20, 'r');
    for (int i = 0, r = 0; r == 0; ++i) {
      Txn t;
      t.write(obj("r" + std::to_string(i)), 0, bl(rest));
      r = co_await s->commit(std::move(t));
      EXPECT_TRUE(r == 0 || r == -ENOSPC) << r;
    }
    for (int i = 0; i < 6000; i += 2) {
      Txn t;
      t.remove(obj("f" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    co_await s->checkpoint();
    // Commits t alone, twice: its bound, and what the log then has more. (A
    // record that did not fit before the log's end counts what it left there:
    // the next one starts after it.)
    const uint64_t max = s->max_record();
    auto check = [&](Txn t, const char* what) -> rt::Task<void> {
      const uint64_t bound = t.record_bound();
      EXPECT_LE(bound, max) << what;
      uint64_t took = UINT64_MAX;
      for (int i = 0; i < 2; ++i) {
        co_await s->checkpoint();
        const uint64_t before = s->stats().log_used;
        Txn again = t;
        EXPECT_EQ(co_await s->commit(std::move(again)), 0) << what;
        took = std::min(took, s->stats().log_used - before);
      }
      EXPECT_LE(took, bound) << what;
    };
    const std::string name(1500, 'n');
    const auto big = obj(name);
    const uint64_t splits = s->stats().split_writes;
    {
      Txn t;
      t.write(big, 100, bl(std::string(2 << 20, 'w')));  // 513 blocks, an entry each
      co_await check(std::move(t), "a write in pieces");
    }
    EXPECT_GT(s->stats().split_writes, splits);
    {
      Txn t;
      for (int i = 0; i < 400; ++i) t.setattr(big, "_a" + std::to_string(i), bl("v"));
      co_await check(std::move(t), "many small ops");
    }
    {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (int i = 0; i < 300; ++i) kv["k" + std::to_string(i)];
      t.omap_setkeys(big, kv);
      std::vector<std::string> rm;
      for (auto& [k, v] : kv) rm.push_back(k);
      t.omap_rmkeys(big, rm);
      t.omap_rmkeyrange(big, std::string(5000, 'a'), std::string(5000, 'b'));
      t.omap_setheader(big, bl(std::string(10000, 'h')));
      t.clone(big, obj(name + "2"));
      t.clone_range(ghobject_t(big), ghobject_t(obj(name + "3")), 0, 5000, 7);
      t.rename(ghobject_t(obj(name + "3")), ghobject_t(obj(name + "4")));
      t.remove(obj(name + "4"));
      t.create_collection(pg_coll(1, 99), 1);
      t.remove_collection(pg_coll(1, 99));
      co_await check(std::move(t), "one of each");
    }
    // Just at the most, and past it by more than the bound is too high.
    auto omap_of = [&](uint64_t bound) {
      Txn empty;
      empty.omap_setkeys(big, {{"k", bl("")}});
      Txn t;
      t.omap_setkeys(big, {{"k", bl(std::string(bound - empty.record_bound(), 'v'))}});
      EXPECT_EQ(t.record_bound(), bound);
      return t;
    };
    co_await check(omap_of(max - 1), "just below");
    co_await check(omap_of(max), "at the most");
    EXPECT_EQ(co_await s->commit(omap_of(max + Txn::kRecordBase + 8192)), -E2BIG);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A store whose log is too small for what its user commits is refused, at mkfs
// and, for one made before, when it is opened; and left as it is.
TEST_F(StoreTest, MinLog) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    {
      auto s = co_await open();
      Txn t;
      t.write(obj("a"), 0, bl("old"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->close();
    }
    const StoreOptions any = opts;
    std::string err;
    opts.min_log = opts.log_size + 1;
    EXPECT_FALSE(co_await Store::open(path, opts, &err));
    EXPECT_NE(err.find("too small"), std::string::npos) << err;
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), -ENOSPC);
    for (uint64_t least : {opts.log_size, opts.log_size - 1}) {
      opts.min_log = least;
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, obj("a")), "old");
      co_await s->close();
    }
    // Shards: a quarter of a region is the log at most, or half to get to the least.
    opts = any;
    opts.log_size = 1 << 30;
    opts.min_log = 16 << 20;
    const uint64_t around = (1 << 20) + 4096;  // the shard table and its copies
    EXPECT_EQ(co_await Store::mkfs(path, around + 2 * (31 << 20), opts, 2), -ENOSPC);
    for (uint64_t region : {32 << 20, 63 << 20, 64 << 20, 80 << 20}) {
      EXPECT_EQ(co_await Store::mkfs(path, around + 2 * region, opts, 2), 0) << region;
      for (unsigned i = 0; i < 2; ++i) {
        auto s = co_await Store::open(path, opts, &err, i);
        EXPECT_TRUE(s) << err;
        if (!s) co_return;
        EXPECT_EQ(s->stats().log_size, std::max<uint64_t>(region / 4, 16 << 20));
        co_await s->close();
      }
    }
    opts = any;
  });
}

// A clone's record names its source only: the omap and attrs copied may be
// larger than any one transaction could write (a snapshot of such an object
// used to be refused, which stops the OSD).
TEST_F(StoreTest, CloneOfAnOmapLargerThanARecord) {
  std::map<std::string, std::string> want;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 1000; ++i) {  // 2 MB, and a record takes 1 MB
      Txn t;
      std::string k = "k" + std::to_string(i), v(2000, char('a' + i % 26));
      want[k] = v;
      t.omap_setkeys(obj("a"), {{k, bl(v)}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    Txn t;
    t.clone(obj("a"), obj("c"));
    t.omap_rmkeys(obj("a"), {"k0"});
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_TRUE(omap(*s, obj("c")) == want);
  });  // (not closed: the clone is replayed)
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_TRUE(omap(*s, obj("c")) == want);
    EXPECT_EQ(omap(*s, obj("a")).size(), want.size() - 1);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A client may send omap_rm_range with first > last: an empty range. It used
// to crash the OSD (and its replicas), and would again at replay.
TEST_F(StoreTest, OmapRmRangeInverted) {
  auto a = obj("a");
  auto keys = [&](Store& s) {
    std::string k;
    for (auto& [n, v] : omap(s, a)) k += n;
    return k;
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    std::map<std::string, ceph::bufferlist> kv;
    for (char c = 'a'; c <= 'j'; ++c) kv[std::string(1, c)] = bl("v");
    t.omap_setkeys(a, kv);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    for (auto [first, last] : {std::pair{"f", "c"}, {"z", "a"}, {"zz", "b"}, {"c", "c"}}) {
      Txn t2;
      t2.omap_rmkeyrange(a, first, last);
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      EXPECT_EQ(keys(*s), "abcdefghij") << first << ".." << last;
    }
    Txn t3;
    t3.omap_rmkeyrange(a, "c", "f");
    EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
    EXPECT_EQ(keys(*s), "abfghij");
    // No close: the log is replayed.
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(keys(*s), "abfghij");
    co_await s->close();
  });
}

TEST_F(StoreTest, WriteReadOverwriteTruncateRemove) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto a = obj("a");
    Txn t1;
    t1.write(a, 0, bl("hello world"));
    EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
    EXPECT_EQ(co_await read_all(*s, a), "hello world");

    Txn t2;  // unaligned overwrite in the middle, extends nothing
    t2.write(a, 6, bl("WORLD"));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    EXPECT_EQ(co_await read_all(*s, a), "hello WORLD");

    Txn t3;  // write past the end leaves a hole of zeros
    t3.write(a, 13, bl("!"));
    EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
    EXPECT_EQ(co_await read_all(*s, a), std::string("hello WORLD\0\0!", 14));

    ceph::bufferlist part;
    EXPECT_EQ(co_await s->read(a, 4, 4, &part), 0);
    EXPECT_EQ(str(part), "o WO");

    Txn t4;
    t4.truncate(a, 5);
    t4.setattr(a, "_", bl("attr"));
    t4.set_version(a, 7);
    EXPECT_EQ(co_await s->commit(std::move(t4)), 0);
    EXPECT_EQ(co_await read_all(*s, a), "hello");
    EXPECT_EQ(s->lookup(a)->version, 7u);
    EXPECT_EQ(str(s->lookup(a)->xattrs.at("_")), "attr");

    Txn t5;
    t5.remove(a);
    EXPECT_EQ(co_await s->commit(std::move(t5)), 0);
    EXPECT_EQ(s->lookup(a), nullptr);
    EXPECT_EQ(co_await read_all(*s, a), "<-2>");
    // Freed blocks are reusable only after a checkpoint passes the free.
    EXPECT_GT(s->stats().data_bytes_used, 0u);
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().data_bytes_used, 0u);
    co_await s->close();
  });
}

// Inline small writes: in the log until a checkpoint moves them (shared by
// a clone), after replay too.
TEST_F(StoreTest, InlineWritesMoveAtCheckpoint) {
  opts.inline_max = 16 << 10;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto head = obj("h");
    hobject_t snap = head;
    snap.snap = 5;
    {
      auto s = co_await open();
      Txn t1;
      t1.write(head, 0, bl(std::string(8192, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
      EXPECT_EQ(s->stats().data_bytes_used, 0u);  // in the log
      Txn t2;
      t2.clone(head, snap);
      t2.write(head, 4096, bl(std::string(4096, 'b')));
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      Txn big;  // larger than inline_max: to the data region
      big.write(obj("big"), 0, bl(std::string(32 << 10, 'c')));
      EXPECT_EQ(co_await s->commit(std::move(big)), 0);
      EXPECT_EQ(s->stats().data_bytes_used, 32u << 10);
      co_await s->checkpoint();
      // Moved, still shared: the clone's 8K and the head's new 4K block.
      EXPECT_EQ(s->stats().data_bytes_used, (32u << 10) + 12288u);
      Txn t3;
      t3.write(head, 0, bl(std::string(4096, 'd')));
      EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
      // crash: no close; t3 replays from the log
    }
    {
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, snap), std::string(8192, 'a'));
      EXPECT_EQ(co_await read_all(*s, head), std::string(4096, 'd') + std::string(4096, 'b'));
      co_await s->checkpoint();
      EXPECT_EQ(co_await read_all(*s, head), std::string(4096, 'd') + std::string(4096, 'b'));
      co_await s->close();
    }
  });
}

// Free space in 1-block holes (4K objects, every other one removed): a
// 1 MiB write fits no single run, so it goes in pieces. It used to fail
// with ENOSPC, which aborts the OSD.
// Small and large writes interleaved, then the large objects removed: with
// one allocation area, the freed space is 1 MiB runs between small blocks
// and 2 MiB writes must be split. With separate areas the large objects'
// space is contiguous again.
TEST_F(StoreTest, SmallWritesDoNotFragmentLargeSpace) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const std::string mib(1 << 20, 'L'), two(2 << 20, 'T');
    const int rounds = int(s->stats().data_bytes_total * 7 / 10 / (1280 << 10));
    for (int i = 0; i < rounds; ++i) {
      Txn t;
      for (int k = 0; k < 64; ++k) t.write(obj("s" + std::to_string(i * 64 + k)), 0, bl(std::string(4096, 's')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      Txn l;
      l.write(obj("l" + std::to_string(i)), 0, bl(mib));
      EXPECT_EQ(co_await s->commit(std::move(l)), 0);
    }
    {
      Txn t;
      for (int i = 0; i < rounds; ++i) t.remove(obj("l" + std::to_string(i)));
      for (int i = 0; i < rounds * 64; i += 2) t.remove(obj("s" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();  // the frees take effect
    const uint64_t split0 = s->stats().split_writes;
    for (int i = 0; i < rounds / 2; ++i) {
      Txn t;
      t.write(obj("t" + std::to_string(i)), 0, bl(two));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_EQ(s->stats().split_writes, split0);
    EXPECT_LE(s->stats().small_chunks, 3u);
    EXPECT_EQ(co_await read_all(*s, obj("t0")), two);
    EXPECT_EQ(co_await read_all(*s, obj("s1")), std::string(4096, 's'));
    co_await s->close();
  });
}

TEST_F(StoreTest, LargeWriteIntoFragmentedSpace) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    std::string big(1 << 20, '\0');
    for (size_t i = 0; i < big.size(); ++i) big[i] = char('a' + (i * 7919) % 26);
    {
      auto s = co_await open();
      const uint64_t blocks = s->stats().data_bytes_total / 4096;
      for (uint64_t i = 0; i < blocks;) {  // fill the data region
        Txn t;
        const int n = i < blocks * 3 / 4 ? 256 : 8;
        for (int k = 0; k < n && i < blocks; ++k, ++i)
          t.write(obj("f" + std::to_string(i)), 0, bl(std::string(4096, 'x')));
        if (co_await s->commit(std::move(t)) < 0) break;  // full
      }
      for (uint64_t i = 0; i < blocks; i += 32) {  // every other one goes
        Txn t;
        for (uint64_t k = i; k < std::min(blocks, i + 32); k += 2) t.remove(obj("f" + std::to_string(k)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();  // the frees take effect
      Txn w;
      w.write(obj("big"), 0, bl(big));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      EXPECT_GE(s->stats().split_writes, 1u);
      EXPECT_EQ(co_await read_all(*s, obj("big")), big);
      // Each piece from the caller's buffer.
      const uint64_t split = s->stats().split_writes, direct = store::g_commit_prof.direct_bytes;
      Txn p;
      p.write(obj("paged"), 0, paged(big));
      EXPECT_EQ(co_await s->commit(std::move(p)), 0);
      EXPECT_GT(s->stats().split_writes, split);
      EXPECT_EQ(store::g_commit_prof.direct_bytes - direct, big.size());
      EXPECT_EQ(co_await read_all(*s, obj("paged")), big);
      // crash: no close
    }
    {
      auto s = co_await open();  // replays the pieces
      EXPECT_EQ(co_await read_all(*s, obj("big")), big);
      EXPECT_EQ(co_await read_all(*s, obj("paged")), big);
      EXPECT_EQ(co_await read_all(*s, obj("f1")), std::string(4096, 'x'));
      co_await s->close();
    }
  });
}

TEST_F(StoreTest, ReplayAfterReopen) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    {
      auto s = co_await open();
      for (int i = 0; i < 50; ++i) {
        Txn t;
        t.write(obj("o" + std::to_string(i)), 0, bl("data-" + std::to_string(i)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      Txn t;
      t.remove(obj("o3"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      // No close(): simulate a crash after the acks (lab mode, no flush, but
      // the writes did complete).
    }
    auto s = co_await open();
    EXPECT_EQ(s->stats().replayed_records, 51u);
    EXPECT_EQ(co_await read_all(*s, obj("o7")), "data-7");
    EXPECT_EQ(co_await read_all(*s, obj("o49")), "data-49");
    EXPECT_EQ(s->lookup(obj("o3")), nullptr);
    EXPECT_EQ(s->stats().objects, 49u);
    co_await s->close();
  });
}

TEST_F(StoreTest, LogWrapsAndCheckpointsKeepData) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);  // 4 MiB log
    {
      auto s = co_await open();
      std::string big(4096, 'x');
      for (int i = 0; i < 5000; ++i) {  // ~20 MB of records: wraps many times
        Txn t;
        big[0] = char('a' + i % 26);
        t.write(obj("k" + std::to_string(i % 100)), 0, bl(big));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      EXPECT_GT(s->stats().checkpoints, 3u);
      // Overwrites free old blocks: after a checkpoint only the 100 live
      // objects use space.
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().data_bytes_used, 4096u * 100);
    }
    auto s = co_await open();
    for (int k = 0; k < 100; ++k) {
      int last = 4900 + k;  // last i with i % 100 == k
      auto v = co_await read_all(*s, obj("k" + std::to_string(k)));
      EXPECT_EQ(v.size(), 4096u);
      EXPECT_EQ(v[0], char('a' + last % 26)) << "k" << k;
    }
    co_await s->close();
  });
}

TEST_F(StoreTest, TornLastWriteIsNotReplayed) {
  uint64_t alloc = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t1;
    t1.write(obj("a"), 0, bl("first"));
    EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
    Txn t2;
    t2.write(obj("b"), 0, bl("second"));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    alloc = s->lookup(obj("b"))->extents.begin()->second.alloc;
  });
  // The record of b is on disk, but its data block is not (torn write).
  int fd = ::open(path.c_str(), O_RDWR | O_DIRECT);
  rt::AlignedBuf junk(4096);
  std::memset(junk.data(), 0x5a, 4096);
  ASSERT_EQ(pwrite(fd, junk.data(), 4096, alloc), 4096);
  close(fd);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await read_all(*s, obj("a")), "first");
    EXPECT_EQ(s->lookup(obj("b")), nullptr);
    co_await s->close();
  });
}

TEST_F(StoreTest, FullDeviceReturnsEnospc) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 16 << 20, opts), 0);  // 16 MiB, 4 of them log
    auto s = co_await open();
    std::string mb(1 << 20, 'z');
    int ok = 0, r = 0;
    for (int i = 0; i < 20 && r == 0; ++i) {
      Txn t;
      t.write(obj("f" + std::to_string(i)), 0, bl(mb));
      r = co_await s->commit(std::move(t));
      if (r == 0) ++ok;
    }
    EXPECT_EQ(r, -ENOSPC);
    EXPECT_GE(ok, 3);
    Txn t;  // deleting makes room again (after a checkpoint)
    t.remove(obj("f0"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    Txn t2;
    t2.write(obj("g"), 0, bl(mb));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    co_await s->close();
  });
}

TEST_F(StoreTest, FlushModeGroupsCommits) {
  opts.durability = store::Durability::kFlush;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    int done = 0;
    rt::WaitGroup wg;
    wg.add(64);
    for (int i = 0; i < 64; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj("g" + std::to_string(i)), 0, bl("x"));
        if (co_await s->commit(std::move(t)) == 0) ++done;
        wg.done();
      });
    co_await wg.wait();
    EXPECT_EQ(done, 64);
    auto st = s->stats();
    EXPECT_GE(st.flushes, 1u);
    EXPECT_LT(st.flushes, 64u);  // grouped
    EXPECT_EQ(st.durable_lsn, st.next_lsn);
    co_await s->close();
  });
}

// Commits made at the same time share log records, and replay from them.
TEST_F(StoreTest, CommitsMadeTogetherShareARecord) {
  constexpr int kN = 64;
  uint64_t records = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const uint64_t before = s->stats().next_lsn;
    std::vector<int> acks;
    rt::WaitGroup wg;
    wg.add(kN);
    for (int i = 0; i < kN; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj("g" + std::to_string(i)), 0, bl("data" + std::to_string(i)));
        t.write(obj("same"), uint64_t(i % 3) * 1000, bl(std::string(3000, char('0' + i))));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        acks.push_back(i);
        wg.done();
      });
    co_await wg.wait();
    EXPECT_TRUE(std::is_sorted(acks.begin(), acks.end()));
    records = s->stats().next_lsn - before;
    EXPECT_LE(records, 4u);
    // No close: a crash.
  });
  std::string same(5000, '\0');
  for (int i = 0; i < kN; ++i) same.replace(size_t(i % 3) * 1000, 3000, std::string(3000, char('0' + i)));
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(s->stats().replayed_records, records);
    for (int i = 0; i < kN; ++i)
      EXPECT_EQ(co_await read_all(*s, obj("g" + std::to_string(i))), "data" + std::to_string(i));
    EXPECT_EQ(co_await read_all(*s, obj("same")), same);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A shared record whose data did not all reach the disk is not replayed at
// all: none of its commits was acked.
TEST_F(StoreTest, TornSharedRecordIsDroppedWhole) {
  uint64_t alloc = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t0;
    t0.write(obj("a"), 0, bl("first"));
    EXPECT_EQ(co_await s->commit(std::move(t0)), 0);
    const uint64_t before = s->stats().next_lsn;
    rt::WaitGroup wg;
    wg.add(8);
    for (int i = 0; i < 8; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(i == 3 ? obj("a") : obj("b" + std::to_string(i)), 0, bl("later"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        wg.done();
      });
    co_await wg.wait();
    EXPECT_EQ(s->stats().next_lsn - before, 1u);
    alloc = s->lookup(obj("b5"))->extents.begin()->second.alloc;
  });
  int fd = ::open(path.c_str(), O_RDWR | O_DIRECT);
  rt::AlignedBuf junk(4096);
  std::memset(junk.data(), 0x5a, 4096);
  ASSERT_EQ(pwrite(fd, junk.data(), 4096, off_t(alloc)), 4096);
  close(fd);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await read_all(*s, obj("a")), "first");
    EXPECT_EQ(s->stats().objects, 1u);
    co_await fsck_clean(*s);
    EXPECT_EQ(s->stats().data_bytes_used, 4096u);
    co_await s->close();
  });
}

// Whatever part of a shared record's writes reached the disk before a crash,
// its commits are all there or none is, and older ones are whole.
TEST_F(StoreTest, AnyPartOfASharedRecordIsAllOrNothing) {
  constexpr int kN = 12;
  constexpr uint64_t kSize = 32 << 20;
  auto image = [&] {
    std::string b(kSize, '\0');
    int fd = ::open(path.c_str(), O_RDONLY);
    EXPECT_EQ(::pread(fd, b.data(), b.size(), 0), ssize_t(b.size()));
    ::close(fd);
    return b;
  };
  std::string before, after;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, kSize, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < kN; ++i) {
      Txn t;
      t.write(obj("o" + std::to_string(i)), 0, bl(std::string(9000, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    before = image();
    const uint64_t lsn = s->stats().next_lsn;
    rt::WaitGroup wg;
    wg.add(kN);
    for (int i = 0; i < kN; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        // The keys make the record several blocks long. The first is longer
        // than a block: without one in its middle, only the checksum tells.
        Txn t;
        t.write(obj("o" + std::to_string(i)), 4096, bl(std::string(4096, 'b')));
        t.omap_setkeys(obj("o" + std::to_string(i)), {{"k", bl(std::string(i ? 1500 : 16000, 'v'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        wg.done();
      });
    co_await wg.wait();
    EXPECT_EQ(s->stats().next_lsn - lsn, 1u);
    after = image();
  });
  std::vector<uint64_t> changed;
  for (uint64_t at = 0; at < kSize; at += 4096)
    if (before.compare(at, 4096, after, at, 4096) != 0) changed.push_back(at);
  ASSERT_GE(changed.size(), size_t(kN) + 4);
  std::mt19937 rng(3);
  // Without one block each, then random parts, then all.
  const size_t rounds = changed.size() + 20;
  for (size_t round = 0; round <= rounds; ++round) {
    std::string img = before;
    size_t n = 0;
    for (size_t i = 0; i < changed.size(); ++i)
      if (round == rounds || (round < changed.size() ? i != round : rng() % 2)) {
        img.replace(changed[i], 4096, after, changed[i], 4096);
        ++n;
      }
    int fd = ::open(path.c_str(), O_WRONLY);
    ASSERT_EQ(::pwrite(fd, img.data(), img.size(), 0), ssize_t(img.size()));
    ::close(fd);
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      const bool all = n == changed.size();
      for (int i = 0; i < kN; ++i) {
        const auto o = obj("o" + std::to_string(i));
        EXPECT_EQ(co_await read_all(*s, o), all ? std::string(4096, 'a') + std::string(4096, 'b') + std::string(808, 'a')
                                                : std::string(9000, 'a')) << "round " << round;
        EXPECT_EQ(omap(*s, o).size(), all ? 1u : 0u);
      }
      co_await fsck_clean(*s);
    });
  }
}

// Whole blocks that lie aligned in one buffer go to the disk from there (#105);
// everything else from a copy. Either way the same is read back.
TEST_F(StoreTest, WholeAlignedBlocksAreNotCopied) {
  constexpr size_t kB = 4096;
  struct Case {
    std::string name;
    std::string want;
    ceph::bufferlist data;
    bool direct;
  };
  std::vector<Case> cases;
  auto add = [&](std::string name, size_t n, auto make, bool direct) {
    auto d = pattern(n, cases.size());
    cases.push_back({std::move(name), d, make(d), direct});
  };
  auto at = [](size_t skew) { return [skew](const std::string& d) { return paged(d, skew); }; };
  auto parts = [](size_t first) {
    return [first](const std::string& d) {
      auto b = paged(d.substr(0, first));
      b.claim_append(*std::make_unique<ceph::bufferlist>(paged(d.substr(first))));
      return b;
    };
  };
  add("a block", kB, at(0), true);
  add("one byte less", kB - 1, at(0), false);
  add("one byte more", kB + 1, at(0), false);
  add("three blocks", 3 * kB, at(0), true);
  add("1 MiB", 1 << 20, at(0), true);
  add("1 MiB and a byte", (1 << 20) + 1, at(0), false);
  add("a byte off", 2 * kB, at(1), false);
  add("a sector off", 2 * kB, at(512), false);
  add("a page off", 2 * kB, at(kB), true);
  add("two buffers", 4 * kB, parts(2 * kB), false);
  add("two buffers, cut inside a block", 2 * kB, parts(100), false);
  add("in the middle of a larger buffer", 2 * kB, [](const std::string& d) {
    ceph::bufferlist b;
    b.substr_of(paged(std::string(kB, 'x') + d + std::string(kB, 'y')), kB, d.size());
    return b;
  }, true);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (auto& c : cases) {
      store::g_commit_prof = store::CommitProf();
      Txn t;
      t.write(obj(c.name), 0, c.data);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << c.name;
      EXPECT_EQ(store::g_commit_prof.direct_bytes, c.direct ? c.want.size() : 0) << c.name;
      EXPECT_EQ(store::g_commit_prof.copied_bytes, c.direct ? 0 : c.want.size()) << c.name;
      EXPECT_TRUE(co_await read_all(*s, obj(c.name)) == c.want) << c.name;
    }
    // At an offset that is no block's, one buffer for two objects, a clone.
    store::g_commit_prof = store::CommitProf();
    const auto d = pattern(8 * kB, 77);
    auto shared = paged(d);
    Txn t;
    t.write(obj("off"), 10, shared);
    t.write(obj("same"), 0, shared);
    t.clone(obj("same"), obj("clone"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(store::g_commit_prof.direct_bytes, 2 * d.size());
    // crash: no close
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    for (auto& c : cases) EXPECT_TRUE(co_await read_all(*s, obj(c.name)) == c.want) << c.name;
    const auto d = pattern(8 * kB, 77);
    EXPECT_TRUE(co_await read_all(*s, obj("off")) == std::string(10, '\0') + d);
    EXPECT_TRUE(co_await read_all(*s, obj("same")) == d);
    EXPECT_TRUE(co_await read_all(*s, obj("clone")) == d);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Small writes that go in the log record are part of one buffer there.
TEST_F(StoreTest, InlineWritesAreCopiedThoughAligned) {
  opts.inline_max = 8192;
  const auto d = pattern(8192, 1), e = pattern(12288, 2);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    store::g_commit_prof = store::CommitProf();
    Txn t;
    t.write(obj("inline"), 0, paged(d));
    t.write(obj("blocks"), 0, paged(e));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(store::g_commit_prof.copied_bytes, d.size());
    EXPECT_EQ(store::g_commit_prof.direct_bytes, e.size());
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_TRUE(co_await read_all(*s, obj("inline")) == d);
    EXPECT_TRUE(co_await read_all(*s, obj("blocks")) == e);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The caller may drop its buffer at once (a client that disconnects, a PG that
// goes): the store keeps it until the write has ended, well or not, and no longer.
TEST_F(StoreTest, CallersBufferIsKeptUntilItIsWritten) {
  for (bool fails : {false, true}) {
    const auto d = pattern(256 << 10, 5);
    bool held = false;
    int writes = 0, freed = 0;
    auto mem = std::make_unique<rt::AlignedBuf>(d.size());
    std::memcpy(mem->data(), d.data(), d.size());
    opts.cut_write = nullptr;
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      opts.cut_write = [&](StoreOptions::Write what, uint64_t len) -> uint64_t {
        if (what != StoreOptions::Write::kCommit) return StoreOptions::kInFlight - 1;
        if (len) ++writes;
        return held ? StoreOptions::kInFlight : StoreOptions::kInFlight - 1;
      };
      auto s = co_await open();
      held = true;
      int rc = 1;
      rt::spawn_fn([&]() -> rt::Task<void> {
        Txn t;
        {
          ceph::bufferlist b;
          b.push_back(ceph::bufferptr(ceph::buffer::claim_buffer(d.size(), mem->data(), make_deleter([&] {
            ++freed;
            std::memset(mem->data(), 0xdb, mem->size());  // as if it were used again
          }))));
          t.write(obj("a"), 0, std::move(b));
        }
        rc = co_await s->commit(std::move(t));
      });
      auto& r = rt::Reactor::current();
      while (!writes) co_await r.sleep_for(std::chrono::milliseconds(1));
      co_await r.sleep_for(std::chrono::milliseconds(20));
      EXPECT_EQ(freed, 0);
      EXPECT_EQ(rc, 1);
      rlimit old;
      getrlimit(RLIMIT_FSIZE, &old);
      auto sig = signal(SIGXFSZ, SIG_IGN);
      if (fails) {
        rlimit none{0, old.rlim_max};
        setrlimit(RLIMIT_FSIZE, &none);
      }
      held = false;
      while (rc == 1 || !freed) co_await r.sleep_for(std::chrono::milliseconds(1));
      setrlimit(RLIMIT_FSIZE, &old);
      signal(SIGXFSZ, sig);
      EXPECT_EQ(rc, fails ? -EIO : 0);
      EXPECT_EQ(freed, 1);
      if (!fails) EXPECT_TRUE(co_await read_all(*s, obj("a")) == d);
      co_await s->close();
    });
    opts.cut_write = nullptr;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (fails) EXPECT_EQ(s->lookup(obj("a")), nullptr);
      else EXPECT_TRUE(co_await read_all(*s, obj("a")) == d);
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// When another commit's write fails, all that wait return at once, though their own
// data may be on its way still: the buffer stays until that has ended.
TEST_F(StoreTest, CallersBufferOutlivesACommitThatFailedEarly) {
  const auto d = pattern(256 << 10, 6);
  rt::AlignedBuf mem(d.size());
  std::memcpy(mem.data(), d.data(), d.size());
  bool held = true, seen = false;
  int freed = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    opts.cut_write = [&](StoreOptions::Write what, uint64_t len) -> uint64_t {
      constexpr uint64_t kAll = StoreOptions::kInFlight - 1;
      if (what != StoreOptions::Write::kCommit) return kAll;
      if (len == d.size()) seen = true;
      else if (len) return kAll;  // (0: the one that is held is asked for again)
      return held ? StoreOptions::kInFlight : kAll;
    };
    auto s = co_await open();
    auto& r = rt::Reactor::current();
    int rc = 1;
    rt::spawn_fn([&]() -> rt::Task<void> {
      ceph::bufferlist b;
      b.push_back(ceph::bufferptr(ceph::buffer::claim_buffer(d.size(), mem.data(), make_deleter([&] { ++freed; }))));
      Txn t;
      t.write(obj("a"), 0, std::move(b));
      rc = co_await s->commit(std::move(t));
    });
    while (!seen) co_await r.sleep_for(std::chrono::milliseconds(1));
    rlimit old;
    getrlimit(RLIMIT_FSIZE, &old);
    auto sig = signal(SIGXFSZ, SIG_IGN);
    rlimit none{0, old.rlim_max};
    setrlimit(RLIMIT_FSIZE, &none);
    Txn t;
    t.write(obj("b"), 0, bl("lost"));
    EXPECT_EQ(co_await s->commit(std::move(t)), -EIO);
    setrlimit(RLIMIT_FSIZE, &old);
    signal(SIGXFSZ, sig);
    for (int i = 0; i < 1000 && rc == 1; ++i) co_await r.sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(rc, -EIO);
    EXPECT_EQ(freed, 0);  // its write is not over
    held = false;
    for (int i = 0; i < 1000 && !freed; ++i) co_await r.sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(freed, 1);
    co_await s->close();
  });
}

// A store that closes waits for a write from the caller's buffer, too.
TEST_F(StoreTest, CloseWaitsForAWriteFromTheCallersBuffer) {
  const auto d = pattern(256 << 10, 7);
  bool held = true, seen = false, closed = false;
  int freed = 0, rc = 1;
  rt::AlignedBuf mem(d.size());
  std::memcpy(mem.data(), d.data(), d.size());
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    opts.cut_write = [&](StoreOptions::Write what, uint64_t len) -> uint64_t {
      constexpr uint64_t kAll = StoreOptions::kInFlight - 1;
      if (what != StoreOptions::Write::kCommit) return kAll;
      if (len == d.size()) seen = true;
      else if (len) return kAll;
      return held ? StoreOptions::kInFlight : kAll;
    };
    auto s = co_await open();
    auto& r = rt::Reactor::current();
    rt::spawn_fn([&]() -> rt::Task<void> {
      ceph::bufferlist b;
      b.push_back(ceph::bufferptr(ceph::buffer::claim_buffer(d.size(), mem.data(), make_deleter([&] { ++freed; }))));
      Txn t;
      t.write(obj("a"), 0, std::move(b));
      rc = co_await s->commit(std::move(t));
    });
    while (!seen) co_await r.sleep_for(std::chrono::milliseconds(1));
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await s->close();
      closed = true;
    });
    co_await r.sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(closed);
    EXPECT_EQ(freed, 0);
    held = false;
    for (int i = 0; i < 1000 && !(closed && freed); ++i) co_await r.sleep_for(std::chrono::milliseconds(1));
    EXPECT_TRUE(closed);
    EXPECT_EQ(freed, 1);
    EXPECT_EQ(rc, 0);
  });
  opts.cut_write = nullptr;
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_TRUE(co_await read_all(*s, obj("a")) == d);
    co_await s->close();
  });
}

// A transaction that is refused lets go of the buffer, and takes no space.
TEST_F(StoreTest, RefusedTransactionLetsGoOfTheCallersBuffer) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const auto used = s->stats().data_bytes_used;
    rt::AlignedBuf mem(64 << 10);
    int freed = 0;
    {
      ceph::bufferlist b;
      b.push_back(ceph::bufferptr(ceph::buffer::claim_buffer(mem.size(), mem.data(), make_deleter([&] { ++freed; }))));
      Txn t;
      t.write(obj("a"), 0, std::move(b));
      t.setattr(obj("a"), "large", bl(std::string(2 << 20, 'v')));  // more than a record holds
      EXPECT_EQ(co_await s->commit(std::move(t)), -E2BIG);
    }
    EXPECT_EQ(freed, 1);
    EXPECT_EQ(s->stats().data_bytes_used, used);
    co_await s->close();
  });
}

// What a replica gets of the primary's transaction, as Msgr2Conn::read_frame()
// lays it out: with the length of the first write just before a page. Also Ceph's
// layouts with whole pages first, and with everything in one buffer.
TEST_F(StoreTest, ReplicatedWholeBlocksAreNotCopied) {
  const auto d = pattern(1 << 20, 9);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    coll_t cid(spg_t(pg_t(3, 1)));
    Txn c;
    c.create_collection(cid, 4);
    EXPECT_EQ(co_await s->commit(std::move(c)), 0);
    struct Layout {
      uint64_t made, sent;  // features: of the transaction, of the encoding
      size_t skew;          // where its data begins in a page
      bool direct;
    };
    for (auto l : {Layout{0, CEPH_FEATURES_ALL, 4096 - 4, true}, Layout{0, CEPH_FEATURES_ALL, 0, false},
                   Layout{CEPH_FEATURES_ALL, CEPH_FEATURES_ALL, 0, true}, Layout{0, 0, 0, false}}) {
      ceph::os::Transaction t(l.made);
      t.write(cid, ghobject_t(obj("x")), 0, d.size(), paged(d));
      auto attr = bl("attr");
      t.setattr(cid, ghobject_t(obj("x")), "_u", attr);
      ceph::bufferlist p, data;
      t.encode(p, data, l.sent);
      EXPECT_EQ(data.length() != 0, l.sent != 0);
      p = bl(str(p));
      if (data.length()) data = paged(str(data), l.skew);
      ceph::os::Transaction got;
      auto pi = p.cbegin(), di = data.cbegin();
      got.decode(pi, di);
      Txn out;
      std::string err;
      EXPECT_EQ(store::from_ceph(got, &out, &err), 0) << err;
      store::g_commit_prof = store::CommitProf();
      EXPECT_EQ(co_await s->commit(std::move(out)), 0);
      if (l.sent) EXPECT_EQ(store::g_commit_prof.direct_bytes, l.direct ? d.size() : 0) << l.made << " " << l.skew;
      EXPECT_EQ(store::g_commit_prof.direct_bytes + store::g_commit_prof.copied_bytes, d.size());
      EXPECT_TRUE(co_await read_all(*s, obj("x")) == d);
    }
    co_await s->close();
  });
}

// A write that fails: every commit that shared it says so, as do later ones,
// and what was acked before is there after a restart.
TEST_F(StoreTest, FailedWriteFailsAllCommitsOfItsRecord) {
  struct NoWrites {  // every write to a file fails with EFBIG
    rlimit old;
    sighandler_t sig = signal(SIGXFSZ, SIG_IGN);
    NoWrites() {
      getrlimit(RLIMIT_FSIZE, &old);
      rlimit none{0, old.rlim_max};
      setrlimit(RLIMIT_FSIZE, &none);
    }
    ~NoWrites() {
      setrlimit(RLIMIT_FSIZE, &old);
      signal(SIGXFSZ, sig);
    }
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t0;
    t0.write(obj("a"), 0, bl("kept"));
    EXPECT_EQ(co_await s->commit(std::move(t0)), 0);
    std::vector<int> rc;
    {
      NoWrites w;
      rt::WaitGroup wg;
      wg.add(8);
      for (int i = 0; i < 8; ++i)
        rt::spawn_fn([&, i]() -> rt::Task<void> {
          Txn t;
          t.write(obj(i ? "b" + std::to_string(i) : "a"), 0, bl("lost"));
          rc.push_back(co_await s->commit(std::move(t)));
          wg.done();
        });
      co_await wg.wait();
    }
    EXPECT_EQ(rc, std::vector<int>(8, -EIO));
    Txn t1;
    t1.touch(obj("late"));
    EXPECT_EQ(co_await s->commit(std::move(t1)), -EIO);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await read_all(*s, obj("a")), "kept");
    EXPECT_EQ(s->stats().objects, 1u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Two commits that fill the room of one record to the last byte share it; one
// byte more and they do not. Both replay.
TEST_F(StoreTest, CommitsAroundTheSizeOfASharedRecord) {
  std::map<std::string, size_t> want;
  run([&]() -> rt::Task<void> {
    opts.log_size = 32 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    const uint64_t checkpoints = s->stats().checkpoints;
    // How many records two commits with attrs of 1000 and `large` bytes take.
    auto records = [&](size_t large) -> rt::Task<uint64_t> {
      const uint64_t lsn = s->stats().next_lsn;
      rt::WaitGroup wg;
      wg.add(2);
      for (size_t part : {size_t(1000), large})
        rt::spawn_fn([&, part]() -> rt::Task<void> {
          const std::string name = std::to_string(1000000 + large) + (part == large ? "l" : "s");
          Txn t;
          t.setattr(obj(name), "a", bl(std::string(part, 'x')));
          want[name] = part;
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          wg.done();
        });
      co_await wg.wait();
      co_return s->stats().next_lsn - lsn;
    };
    size_t fits = 2000, over = 256 << 10;
    EXPECT_EQ(co_await records(fits), 1u);
    EXPECT_EQ(co_await records(over), 2u);
    while (over - fits > 1) {
      const size_t mid = (fits + over) / 2;
      const uint64_t n = co_await records(mid);
      (n == 1 ? fits : over) = mid;
    }
    for (size_t size = fits - 4; size <= over + 4; ++size) {
      const uint64_t used = s->stats().log_used;
      const uint64_t n = co_await records(size);
      EXPECT_EQ(n, size <= fits ? 1u : 2u) << size - fits;
      if (n == 1) EXPECT_EQ(s->stats().log_used - used, 64u << 10);  // the room kept for it
    }
    EXPECT_EQ(s->stats().checkpoints, checkpoints);  // all of it is replayed
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(s->stats().objects, want.size());
    for (auto& [name, part] : want) {
      auto on = s->lookup(obj(name));
      EXPECT_TRUE(on && on->xattrs.at("a").length() == part) << name;
    }
    co_await s->close();
  });
}

// Commits that are refused (no space, too large) among others made at the
// same time: the others are not touched by it.
TEST_F(StoreTest, RefusedCommitsLeaveTheirNeighboursAlone) {
  std::map<int, int> rc;
  auto body = [](int i) { return std::string(300 << 10, char('a' + i % 26)); };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
    auto s = co_await open();
    rt::WaitGroup wg;
    wg.add(100);
    for (int i = 0; i < 100; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj("w" + std::to_string(i)), 0, bl(body(i)));
        if (i % 10 == 5) t.omap_setkeys(obj("w" + std::to_string(i)), {{"k", bl(std::string(opts.log_size / 4, 'v'))}});
        rc[i] = co_await s->commit(std::move(t));
        wg.done();
      });
    co_await wg.wait();
    // No close: a crash.
  });
  int ok = 0, full = 0, large = 0;
  for (auto& [i, r] : rc) ++(r == 0 ? ok : r == -ENOSPC ? full : large);
  EXPECT_GT(ok, 20);
  EXPECT_GT(full, 10);
  EXPECT_GT(large, 0);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    for (auto& [i, r] : rc) {
      const auto o = obj("w" + std::to_string(i));
      if (r == 0) EXPECT_TRUE(co_await read_all(*s, o) == body(i)) << i;
      else EXPECT_EQ(s->lookup(o), nullptr) << i;
    }
    co_await fsck_clean(*s);
    EXPECT_EQ(s->stats().data_bytes_used, uint64_t(ok) * (300 << 10));
    co_await s->close();
  });
}

// Many committers on a small log: records of all sizes, full ones, wraps,
// checkpoints in between, inline data in some rounds; then a crash.
TEST_F(StoreTest, SharedRecordsOnASmallLogMatchModel) {
  opts.log_size = 1 << 20;
  std::map<std::string, std::pair<std::string, std::map<std::string, std::string>>> model;
  std::mt19937 rng(77);
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0); });
  for (int round = 0; round < 6; ++round) {
    opts.inline_max = round % 3 == 2 ? 4096 : 0;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      auto check = [&]() -> rt::Task<void> {
        EXPECT_EQ(s->stats().objects, model.size());
        for (auto& [n, m] : model) {
          EXPECT_EQ(co_await read_all(*s, obj(n)), m.first) << n;
          EXPECT_EQ(omap(*s, obj(n)), m.second) << n;
        }
        co_await fsck_clean(*s);
      };
      co_await check();
      const uint64_t before = s->stats().next_lsn;
      constexpr int kWorkers = 32, kEach = 60;
      rt::WaitGroup wg;
      wg.add(kWorkers);
      for (int w = 0; w < kWorkers; ++w)
        rt::spawn_fn([&]() -> rt::Task<void> {
          for (int i = 0; i < kEach; ++i) {
            const std::string n = "o" + std::to_string(rng() % 60);
            Txn t;
            const unsigned what = rng() % 10;
            if (what == 0) {
              t.remove(obj(n));
              model.erase(n);
            } else {
              auto& m = model[n];
              const uint64_t off = rng() % 20000, len = 1 + rng() % (what < 8 ? 4096 : 70000);
              const std::string d(len, char('a' + rng() % 26));
              t.write(obj(n), off, bl(d));
              if (m.first.size() < off + len) m.first.resize(off + len, '\0');
              m.first.replace(off, len, d);
              if (what > 6) {
                const std::string k = "k" + std::to_string(rng() % 5), v(1 + rng() % 40000, char('A' + rng() % 26));
                t.omap_setkeys(obj(n), {{k, bl(v)}});
                m.second[k] = v;
              }
            }
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
          wg.done();
        });
      co_await wg.wait();
      if (!opts.inline_max) EXPECT_LT(s->stats().next_lsn - before, uint64_t(kWorkers * kEach) / 2);
      EXPECT_GT(s->stats().checkpoints, 1u);
      co_await check();
      if (round % 2) co_await s->close();  // else: a crash
    });
  }
}

// Small writes stay in the log until a checkpoint. One that a later write
// splits has two pieces in a block there, counted as any shared block is. fsck
// did not see those pieces, but checked the count if clones shared data in the
// same group of 128 blocks: the log's end and the data's start are in one.
TEST_F(StoreTest, FsckCountsPiecesInTheLog) {
  opts.log_size = 1 << 20;
  opts.inline_max = 4096;
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c = pg_coll(0);
    Txn t;
    t.create_collection(c, 0);
    for (int i = 0; i < 8; ++i) {  // the first data blocks
      t.write(obj("d" + std::to_string(i)), 0, bl(std::string(64 << 10, 'd')));
      t.clone(obj("d" + std::to_string(i)), obj("e" + std::to_string(i)));
    }
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    const std::string want = std::string(1000, 'a') + std::string(10, 'b') + std::string(3086, 'a');
    int split = 0;
    for (int i = 0; i < 300; ++i) {  // all over the log, more than once
      const auto o = obj("s" + std::to_string(i % 5));
      Txn w, over;
      w.write(o, 0, bl(std::string(4096, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      over.write(o, 1000, bl(std::string(10, 'b')));
      EXPECT_EQ(co_await s->commit(std::move(over)), 0);
      split += s->lookup(o)->extents.size() == 3;
      auto r = co_await s->fsck(false);
      EXPECT_EQ(r.errors, 0u) << i << ": " << (r.problems.empty() ? "" : r.problems[0]);
      EXPECT_EQ(co_await read_all(*s, o), want);
      if (r.errors) break;
    }
    EXPECT_GT(split, 0);
    EXPECT_GT(s->stats().checkpoints, 3u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Far more concurrent commits than the aio queue holds (regression: the
// overflow failed with EAGAIN, then every later commit hung).
TEST_F(StoreTest, ManyConcurrentCommitsOnASmallAioQueue) {
  aio_depth = 8;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    int ok = 0;
    rt::WaitGroup wg;
    wg.add(2000);
    for (int i = 0; i < 2000; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj("c" + std::to_string(i % 300)), 0, bl(std::to_string(i)));
        if (co_await s->commit(std::move(t)) == 0) ++ok;
        wg.done();
      });
    co_await wg.wait();
    EXPECT_EQ(ok, 2000);
    co_await s->close();
  });
}

// Free space in 1-block holes: no run fits a 1 MiB write. Finding that out
// takes a search of the whole bitmap, on the core's only thread, so it must
// happen once and not for every such write, until blocks are freed.
TEST_F(StoreTest, FailedRunSearchIsNotRepeated) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const std::string big(1 << 20, 'b');
    const uint64_t blocks = s->stats().data_bytes_total / 4096;
    for (uint64_t i = 0; i < blocks;) {  // fill the data region
      Txn t;
      for (int k = 0; k < 256 && i < blocks; ++k, ++i)
        t.write(obj("f" + std::to_string(i)), 0, bl(std::string(4096, 'x')));
      if (co_await s->commit(std::move(t)) < 0) break;  // full
    }
    for (uint64_t i = 0; i < blocks; i += 512) {  // every other one goes
      Txn t;
      for (uint64_t k = i; k < std::min(blocks, i + 512); k += 2) t.remove(obj("f" + std::to_string(k)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();  // the frees take effect

    const uint64_t scans = s->stats().alloc_full_scans;
    for (int i = 0; i < 8; ++i) {
      Txn w;
      w.write(obj("big" + std::to_string(i)), 0, bl(big));
      co_await s->commit(std::move(w));  // in pieces, or ENOSPC: not the point here
    }
    EXPECT_EQ(s->stats().alloc_full_scans - scans, 1u);

    // A long run is freed: the next write must find it.
    Txn t;
    for (int i = 0; i < 8; ++i) t.remove(obj("big" + std::to_string(i)));
    for (uint64_t k = blocks / 2; k < blocks / 2 + 1024; ++k) t.remove(obj("f" + std::to_string(k)));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    Txn w;
    w.write(obj("after"), 0, bl(big));
    EXPECT_EQ(co_await s->commit(std::move(w)), 0);
    const auto on = s->lookup(obj("after"));
    EXPECT_NE(on, nullptr);
    if (on) {
      EXPECT_EQ(on->extents.size(), 1u);
    }
    EXPECT_EQ(co_await read_all(*s, obj("after")), big);
    co_await s->close();
  });
}

// A read hands out the buffers the disk read into (no zero fill, no copy into
// a result buffer: for large objects those passes cost the shard's thread more
// than the I/O), and zeros only holes.
TEST_F(StoreTest, ReadsReturnTheIoBuffers) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::string data(3 * 4096, '\0');
    for (size_t i = 0; i < data.size(); ++i) data[i] = char('a' + i % 23);
    auto a = obj("a");
    Txn t;
    t.write(a, 0, bl(data));
    t.write(a, 5 * 4096 + 7, bl("tail"));  // a hole before it
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);

    ceph::bufferlist part;
    EXPECT_EQ(co_await s->read(a, 100, 5000, &part), 0);
    EXPECT_EQ(str(part), data.substr(100, 5000));
    EXPECT_EQ(part.get_num_buffers(), 1u);
    if (part.get_num_buffers() == 1) {
      // The 4 KiB-aligned buffer the disk read into, not a 5000-byte copy.
      EXPECT_EQ(part.front().raw_length(), 2u * 4096);
      EXPECT_EQ(reinterpret_cast<uintptr_t>(part.front().c_str() - 100) % 4096, 0u);
    }

    std::string want = data + std::string(2 * 4096 + 7, '\0') + "tail";
    EXPECT_EQ(co_await read_all(*s, a), want);
    ceph::bufferlist mid;  // starts in data, ends in the hole
    EXPECT_EQ(co_await s->read(a, 3 * 4096 - 10, 30, &mid), 0);
    EXPECT_EQ(str(mid), want.substr(3 * 4096 - 10, 30));
    co_await s->close();
  });
}

// Repeat reads come from the data cache, without I/O; data written over,
// or written to blocks that were freed and used again, is never served
// stale.
TEST_F(StoreTest, DataCacheServesRepeatReadsAndNeverStaleData) {
  opts.cache_bytes = 8 << 20;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto fill = [](char c, size_t n) {
      std::string d(n, '\0');
      for (size_t i = 0; i < n; ++i) d[i] = char(c + i % 13);
      return d;
    };
    auto a = obj("a");
    std::string d1 = fill('a', 64 << 10);
    Txn t;
    t.write(a, 0, bl(d1));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);

    EXPECT_EQ(co_await read_all(*s, a), d1);
    auto st = s->stats();
    EXPECT_EQ(st.cache_misses, 1u);
    EXPECT_EQ(st.cache_hits, 0u);
    EXPECT_EQ(st.cache_bytes, 64u << 10);
    ceph::bufferlist part;  // inside the cached range
    EXPECT_EQ(co_await s->read(a, 5000, 9000, &part), 0);
    EXPECT_EQ(str(part), d1.substr(5000, 9000));
    EXPECT_EQ(s->stats().cache_hits, 1u);
    EXPECT_EQ(s->stats().cache_misses, 1u);

    // Overwrite: new blocks, so a miss, and the new data.
    std::string d2 = fill('A', 8 << 10);
    Txn t2;
    t2.write(a, 4096, bl(d2));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    std::string want = d1;
    want.replace(4096, d2.size(), d2);
    EXPECT_EQ(co_await read_all(*s, a), want);

    // Freed blocks used again: delete everything, checkpoint (frees go
    // back to the allocator), write other data, which may land on the same
    // blocks, and read it.
    for (int round = 0; round < 3; ++round) {
      Txn d;
      d.remove(a);
      EXPECT_EQ(co_await s->commit(std::move(d)), 0);
      co_await s->checkpoint();
      std::string d3 = fill(char('k' + round), 64 << 10);
      Txn w;
      w.write(a, 0, bl(d3));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      EXPECT_EQ(co_await read_all(*s, a), d3);
      EXPECT_EQ(co_await read_all(*s, a), d3);
    }
    co_await s->close();
  });
}

// Reads that are not to be kept (Store::read(), keep): served from the cache,
// but it stays as it was.
TEST_F(StoreTest, AReadThatIsNotKeptLeavesTheCacheAsItWas) {
  constexpr uint64_t kObj = 64 << 10;
  opts.cache_bytes = 8 * kObj;  // eight of them; one over an eighth is not kept
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto data = [](int i) { return std::string(kObj, char('a' + i)); };
    auto name = [](int i) { return obj("o" + std::to_string(i)); };
    for (int i = 0; i < 12; ++i) {
      Txn t;
      t.write(name(i), 0, bl(data(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    // Reads one: was it there?
    auto hit = [&](int i, bool keep) -> rt::Task<bool> {
      const auto was = s->stats();
      ceph::bufferlist out;
      EXPECT_EQ(co_await s->read(name(i), 0, UINT64_MAX, &out, keep), 0);
      EXPECT_EQ(str(out), data(i));
      const auto is = s->stats();
      EXPECT_EQ(is.cache_hits + is.cache_misses, was.cache_hits + was.cache_misses + 1);
      if (!keep) {
        EXPECT_EQ(is.cache_bytes, was.cache_bytes);
      }
      co_return is.cache_hits > was.cache_hits;
    };
    // An empty cache stays empty.
    EXPECT_FALSE(co_await hit(0, false));
    EXPECT_FALSE(co_await hit(0, false));
    EXPECT_EQ(s->stats().cache_bytes, 0u);
    // A full one keeps what it has, whatever is read past it.
    for (int i = 0; i < 8; ++i) EXPECT_FALSE(co_await hit(i, true));
    EXPECT_EQ(s->stats().cache_bytes, 8 * kObj);
    for (int i = 8; i < 12; ++i) EXPECT_FALSE(co_await hit(i, false));
    // What is there is served, and is not the newest for it: 0 goes for 8, not 1.
    EXPECT_TRUE(co_await hit(0, false));
    EXPECT_FALSE(co_await hit(8, true));
    EXPECT_TRUE(co_await hit(1, false));
    EXPECT_FALSE(co_await hit(0, false));
    // With keep it is: 2 goes for 9, not 1.
    EXPECT_TRUE(co_await hit(1, true));
    EXPECT_FALSE(co_await hit(9, true));
    EXPECT_TRUE(co_await hit(1, false));
    EXPECT_FALSE(co_await hit(2, false));
    co_await s->close();
  });
}

// The same for a read of which a part is cached, with a hole in it, and for two of
// the same data at once, of which one is to be kept.
TEST_F(StoreTest, AReadThatIsNotKeptBesideWhatIsCached) {
  constexpr uint64_t kPart = 32 << 10;
  opts.cache_bytes = 8 << 20;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const auto a = obj("a");
    const std::string one(kPart, '1'), two(kPart, '2'), whole = one + std::string(kPart, '\0') + two;
    Txn t;
    t.write(a, 0, bl(one));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn u;
    u.write(a, 2 * kPart, bl(two));
    EXPECT_EQ(co_await s->commit(std::move(u)), 0);
    ceph::bufferlist part, all, none;
    EXPECT_EQ(co_await s->read(a, 0, kPart, &part), 0);
    EXPECT_EQ(s->stats().cache_bytes, kPart);
    EXPECT_EQ(co_await s->read(a, 0, UINT64_MAX, &all, false), 0);
    EXPECT_EQ(str(all), whole);
    auto st = s->stats();
    EXPECT_EQ(st.cache_bytes, kPart);
    EXPECT_EQ(st.cache_hits, 1u);
    EXPECT_EQ(st.cache_misses, 2u);
    EXPECT_EQ(co_await s->read(a, 3 * kPart, 1, &none, false), 0);  // past the end
    EXPECT_EQ(none.length(), 0u);
    EXPECT_EQ(co_await s->read(obj("b"), 0, 1, &none, false), -ENOENT);

    for (const bool first : {false, true}) {
      const auto o = obj(first ? "kept first" : "kept last");
      Txn w;
      w.write(o, 0, bl(one));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      const uint64_t was = s->stats().cache_bytes;
      rt::WaitGroup g;
      for (const bool keep : {first, !first}) {
        g.add();
        rt::spawn_fn([&, keep]() -> rt::Task<void> {
          ceph::bufferlist out;
          EXPECT_EQ(co_await s->read(o, 0, UINT64_MAX, &out, keep), 0);
          EXPECT_EQ(str(out), one);
          g.done();
        });
      }
      co_await g.wait();
      EXPECT_EQ(s->stats().cache_bytes, was + kPart);
    }
    co_await s->close();
  });
}

// NVOSD_LAT's profile (g_store_prof_on): where a commit's time goes (until
// durable, log writes, flushes) and a read's (cache or disk, checksums); and
// nothing counted when it is off.
TEST_F(StoreTest, ProfileCountsWhereCommitsAndReadsSpendTime) {
  opts.durability = store::Durability::kFlush;
  opts.cache_bytes = 8 << 20;
  const bool was = store::g_store_prof_on;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    store::g_store_prof_on = true;
    store::g_commit_prof = store::CommitProf();
    store::g_read_prof = store::ReadProf();
    auto a = obj("a");
    Txn t;
    t.write(a, 0, bl(std::string(64 << 10, 'x')));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    const auto cp = store::g_commit_prof;
    EXPECT_EQ(cp.n, 1u);
    EXPECT_GT(cp.durable_ns, 0u);
    EXPECT_EQ(cp.groups, 1u);
    EXPECT_GT(cp.group_write_ns, 0u);
    EXPECT_GE(cp.flushes, 1u);
    EXPECT_GT(cp.flush_ns, 0u);

    EXPECT_EQ(co_await read_all(*s, a), std::string(64 << 10, 'x'));  // from the disk
    auto rp = store::g_read_prof;
    EXPECT_EQ(rp.n, 1u);
    EXPECT_EQ(rp.misses, 1u);
    EXPECT_EQ(rp.hits, 0u);
    EXPECT_GT(rp.disk_ns, 0u);
    EXPECT_GT(rp.check_ns, 0u);
    EXPECT_GE(rp.total_ns, rp.disk_ns);
    EXPECT_EQ(co_await read_all(*s, a), std::string(64 << 10, 'x'));  // from the cache
    ceph::bufferlist none;
    EXPECT_EQ(co_await s->read(obj("none"), 0, 10, &none), -ENOENT);
    rp = store::g_read_prof;
    EXPECT_EQ(rp.n, 3u);  // the one that found nothing too
    EXPECT_EQ(rp.hits, 1u);
    EXPECT_EQ(rp.misses, 1u);

    store::g_store_prof_on = false;
    Txn t2;
    t2.write(a, 0, bl("y"));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    co_await read_all(*s, a);
    EXPECT_EQ(store::g_read_prof.n, 3u);
    EXPECT_EQ(store::g_read_prof.misses, 1u);
    EXPECT_EQ(store::g_commit_prof.groups, 1u);
    EXPECT_EQ(store::g_commit_prof.durable_ns, cp.durable_ns);
    co_await s->close();
  });
  store::g_store_prof_on = was;
}

// Large read buffers go back to the store when the last reference drops and
// are used again: a new one costs the kernel page faults and zeroing (most
// of io_submit's time for a 2 MiB read when the allocator has returned the
// memory to the system).
TEST_F(StoreTest, LargeReadBuffersAreReused) {
  opts.cache_bytes = 0;  // the cache would keep them
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::string da(1 << 20, '\0'), db(1 << 20, '\0');
    for (size_t i = 0; i < da.size(); ++i) {
      da[i] = char('a' + i % 23);
      db[i] = char('A' + i % 19);
    }
    auto a = obj("a"), b = obj("b");
    Txn t;
    t.write(a, 0, bl(da));
    t.write(b, 0, bl(db));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);

    auto rd = [&](const hobject_t& o) -> rt::Task<ceph::bufferlist> {
      ceph::bufferlist r;
      EXPECT_EQ(co_await s->read(o, 0, 1 << 20, &r), 0);
      co_return r;
    };
    EXPECT_EQ(str(co_await rd(a)), da);  // dropped at once
    EXPECT_EQ(s->stats().read_buf_allocs, 1u);
    ceph::bufferlist ra = co_await rd(a);  // the same buffer again
    EXPECT_EQ(str(ra), da);
    EXPECT_EQ(s->stats().read_buf_allocs, 1u);
    ceph::bufferlist rb = co_await rd(b);  // ra still holds the first one
    EXPECT_EQ(str(rb), db);
    EXPECT_EQ(s->stats().read_buf_allocs, 2u);
    ra.clear();
    rb.clear();
    EXPECT_EQ(str(co_await rd(b)), db);
    EXPECT_EQ(str(co_await rd(a)), da);
    EXPECT_EQ(s->stats().read_buf_allocs, 2u);

    ceph::bufferlist kept = co_await rd(a);  // outlives the store
    co_await s->close();
    s.reset();
    EXPECT_EQ(str(kept), da);
  });
}

// Space freed by deletes comes back once the store has been idle a while,
// without another commit to start a checkpoint (a deleted pool's space
// stayed used on an idle OSD until it restarted). Only after a quiet
// spell: commits that keep coming do not start extra checkpoints.
TEST_F(StoreTest, FreedSpaceReturnsOnAnIdleStore) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto& r = rt::Reactor::current();
    uint64_t empty = s->stats().data_bytes_used;
    std::string d(1 << 20, 'x');
    Txn t;
    for (int i = 0; i < 4; ++i) t.write(obj("o" + std::to_string(i)), 0, bl(d));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(s->stats().data_bytes_used, empty + (4u << 20));
    co_await s->checkpoint();
    uint64_t ckpts = s->stats().checkpoints;

    Txn rm;
    for (int i = 0; i < 4; ++i) rm.remove(obj("o" + std::to_string(i)));
    EXPECT_EQ(co_await s->commit(std::move(rm)), 0);
    EXPECT_EQ(s->stats().data_bytes_used, empty + (4u << 20));  // held until a checkpoint

    // Busy: a small write every 200 ms for 1.4 s; no checkpoint yet.
    for (int i = 0; i < 7; ++i) {
      co_await r.sleep_for(std::chrono::milliseconds(200));
      Txn w;
      w.write(obj("busy"), 0, bl("b"));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
    }
    EXPECT_EQ(s->stats().checkpoints, ckpts);
    EXPECT_GE(s->stats().data_bytes_used, empty + (4u << 20));

    // Idle: the space returns.
    co_await r.sleep_for(std::chrono::milliseconds(1500));
    EXPECT_EQ(s->stats().checkpoints, ckpts + 1);
    EXPECT_EQ(s->stats().data_bytes_used, empty + 4096);  // "busy" is left
    co_await s->close();
  });
}

// Four objects of 1 MiB, and their removal while a checkpoint runs that began before it: what
// it frees is too new for that one, and nothing is written afterwards (#226).
struct RemovedDuringACheckpoint {
  bool hold = false;
  uint64_t empty = 0, checkpoints = 0;  // bytes used before; stats().checkpoints before the one that runs
  rt::Task<void> make(Store& s, int removed = 4) {
    empty = s.stats().data_bytes_used;
    Txn t;
    for (int i = 0; i < 4; ++i) t.write(obj("o" + std::to_string(i)), 0, bl(std::string(1 << 20, 'x')));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    checkpoints = s.stats().checkpoints;
    hold = true;
    rt::spawn_fn([&s]() -> rt::Task<void> { co_await s.checkpoint(); });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(s.stats().checkpoints, checkpoints);  // it runs, and is held
    for (int i = 0; i < removed; i += 2) co_await remove(s, i, i + 2);
  }
  static rt::Task<void> remove(Store& s, int from, int to) {
    Txn rm;
    for (int i = from; i < to; ++i) rm.remove(obj("o" + std::to_string(i)));
    EXPECT_EQ(co_await s.commit(std::move(rm)), 0);
  }
  uint64_t used(Store& s) const { return s.stats().data_bytes_used - empty; }
};

TEST_F(StoreTest, SpaceFreedDuringACheckpointReturnsOnAnIdleStore) {
  opts.idle_ckpt_ms = 100;
  RemovedDuringACheckpoint x;
  opts.hold_ckpt = [&] { return x.hold; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto& r = rt::Reactor::current();
    co_await x.make(*s);
    x.hold = false;
    for (int i = 0; i < 100 && x.used(*s); ++i) co_await r.sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(x.used(*s), 0u);
    // Then it rests: one checkpoint more than the one that ran, and no other.
    co_await r.sleep_for(std::chrono::milliseconds(500));
    EXPECT_EQ(s->stats().checkpoints, x.checkpoints + 2);
    co_await s->close();
    s.reset();
    s = co_await open();
    EXPECT_EQ(x.used(*s), 0u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The same again while the checkpoint runs that the waiter itself started: it goes on waiting, for the next one.
TEST_F(StoreTest, SpaceFreedDuringTheIdleCheckpointReturnsToo) {
  opts.idle_ckpt_ms = 100;
  RemovedDuringACheckpoint x;
  bool held = false;
  opts.hold_ckpt = [&] { return held = x.hold; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto& r = rt::Reactor::current();
    auto until = [&](auto done) -> rt::Task<void> {
      for (int i = 0; i < 2000 && !done(); ++i) co_await r.sleep_for(std::chrono::milliseconds(1));
      EXPECT_TRUE(done());
    };
    co_await x.make(*s, 2);
    x.hold = false;
    co_await until([&] { return s->stats().checkpoints == x.checkpoints + 1; });
    held = false;
    x.hold = true;
    co_await until([&] { return held; });  // the waiter's
    EXPECT_EQ(s->stats().checkpoints, x.checkpoints + 1);
    co_await x.remove(*s, 2, 4);
    EXPECT_GE(x.used(*s), 4u << 20);  // (and the blocks it holds ready for pages of the index)
    x.hold = false;
    co_await until([&] { return s->stats().checkpoints == x.checkpoints + 2; });
    EXPECT_EQ(x.used(*s), 2u << 20);  // the second removal was too new for it
    co_await until([&] { return !x.used(*s); });
    co_await r.sleep_for(std::chrono::milliseconds(500));
    EXPECT_EQ(s->stats().checkpoints, x.checkpoints + 3);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Without checkpoints of an idle store (idle_ckpt_ms 0) none starts by itself; the next one asked for frees it.
TEST_F(StoreTest, SpaceFreedDuringACheckpointWaitsIfIdleOnesAreOff) {
  opts.idle_ckpt_ms = 0;
  RemovedDuringACheckpoint x;
  opts.hold_ckpt = [&] { return x.hold; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    co_await x.make(*s);
    x.hold = false;
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(500));
    EXPECT_EQ(s->stats().checkpoints, x.checkpoints + 1);
    EXPECT_EQ(x.used(*s), 4u << 20);
    co_await s->checkpoint();
    EXPECT_EQ(x.used(*s), 0u);
    co_await s->close();
  });
}

// The checkpoint fails: the store has failed, none follows it, and close() returns. The removals are there.
TEST_F(StoreTest, SpaceFreedDuringACheckpointThatFails) {
  opts.idle_ckpt_ms = 50;
  RemovedDuringACheckpoint x;
  opts.hold_ckpt = [&] { return x.hold; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    co_await x.make(*s);
    rlimit old;
    auto sig = signal(SIGXFSZ, SIG_IGN);
    getrlimit(RLIMIT_FSIZE, &old);
    rlimit none{0, old.rlim_max};
    setrlimit(RLIMIT_FSIZE, &none);
    x.hold = false;
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(200));
    setrlimit(RLIMIT_FSIZE, &old);
    signal(SIGXFSZ, sig);
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(s->stats().checkpoints, x.checkpoints);
    Txn t;
    t.touch(obj("late"));
    EXPECT_EQ(co_await s->commit(std::move(t)), -EIO);
    co_await s->close();
    s.reset();
    s = co_await open();
    EXPECT_EQ(co_await read_all(*s, obj("o0")), "<-2>");
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The store goes while that checkpoint runs or right after it, by close() or without: nothing touches it afterwards.
TEST_F(StoreTest, StoreGoesWithSpaceFreedDuringACheckpoint) {
  opts.idle_ckpt_ms = 100;
  for (const bool closed : {true, false})
    for (const int after_ms : {-1, 0, 50, 100, 105}) {  // -1: while it runs
      SCOPED_TRACE(std::string(closed ? "closed " : "dropped ") + std::to_string(after_ms));
      RemovedDuringACheckpoint x;
      opts.hold_ckpt = [&] { return x.hold; };
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
        auto s = co_await open();
        auto& r = rt::Reactor::current();
        co_await x.make(*s);
        x.hold = false;
        if (after_ms >= 0) {
          while (s->stats().checkpoints == x.checkpoints) co_await r.sleep_for(std::chrono::milliseconds(1));
          if (after_ms) co_await r.sleep_for(std::chrono::milliseconds(after_ms));
        }
        if (closed) co_await s->close();
        s.reset();
        co_await r.sleep_for(std::chrono::milliseconds(300));
        s = co_await open();
        if (s) {
          EXPECT_EQ(co_await read_all(*s, obj("o0")), "<-2>");
          co_await fsck_clean(*s);
          co_await s->close();
        }
      });
    }
}

// A store dropped without close() while freed space waits for an idle
// checkpoint: the waiting task must not touch it afterwards.
TEST_F(StoreTest, IdleCheckpointWaitOutlivesTheStore) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    t.write(obj("a"), 0, bl(std::string(1 << 20, 'a')));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn rm;
    rm.remove(obj("a"));
    EXPECT_EQ(co_await s->commit(std::move(rm)), 0);
    s.reset();
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1500));
  });
}

// A read that returns whole extents carries their stored crc32c in the
// buffers' crc cache, so the messenger's frame crc needs no pass over the
// data. So do whole blocks of an extent. Parts of blocks (the stored crc
// covers the rest of the block too) are computed as before.
TEST_F(StoreTest, WholeExtentReadsCarryTheirCrc) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto fill = [](size_t n, char base) {
      std::string d(n, '\0');
      for (size_t i = 0; i < n; ++i) d[i] = char(base + i % 29);
      return d;
    };
    std::string one = fill(64 << 10, 'a');          // one extent
    std::string two = fill(48 << 10, 'b') + fill(16 << 10, 'c');  // two extents
    std::string odd = fill((8 << 10) + 100, 'd');   // not whole blocks
    std::string over = fill(64 << 10, 'e');         // overwritten in the middle
    Txn t;
    t.write(obj("one"), 0, bl(one));
    t.write(obj("two"), 0, bl(two.substr(0, 48 << 10)));
    t.write(obj("odd"), 0, bl(odd));
    t.write(obj("over"), 0, bl(over));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn t2;
    t2.write(obj("two"), 48 << 10, bl(two.substr(48 << 10)));
    over.replace(4096, 10, "0123456789");
    t2.write(obj("over"), 4096, bl("0123456789"));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);

    ceph::buffer::track_cached_crc(true);
    auto check = [&](const char* name, const std::string& want, int cached) -> rt::Task<void> {
      ceph::bufferlist r;
      EXPECT_EQ(co_await s->read(obj(name), 0, want.size(), &r), 0);
      EXPECT_EQ(str(r), want) << name;
      int h0 = ceph::buffer::get_cached_crc() + ceph::buffer::get_cached_crc_adjusted();
      uint32_t direct = ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(want.data()), want.size());
      EXPECT_EQ(r.crc32c(-1), direct) << name;
      EXPECT_EQ(ceph::buffer::get_cached_crc() + ceph::buffer::get_cached_crc_adjusted() - h0, cached)
          << name;
    };
    co_await check("one", one, 1);
    co_await check("two", two, 2);
    co_await check("odd", odd, 0);
    co_await check("over", over, 1);  // the block before what was written over
    ceph::buffer::track_cached_crc(false);
    co_await s->close();
  });
}

TEST_F(StoreTest, SecondOpenIsRefused) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::string err;
    auto s2 = co_await Store::open(path, opts, &err);
    EXPECT_FALSE(s2);
    EXPECT_NE(err.find("in use"), std::string::npos) << err;
    EXPECT_LT(co_await Store::mkfs(path, 64 << 20, opts), 0);  // nor reformatted
    co_await s->close();
  });
}

// Random operations against a simple model, with reopens in between.
TEST_F(StoreTest, MatchesModelAcrossReopens) {
  std::map<std::string, std::string> model;
  std::mt19937 rng(1234);
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0); });
  for (int round = 0; round < 6; ++round) {
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      for (auto& [k, v] : model) EXPECT_EQ(co_await read_all(*s, obj(k)), v) << k;
      for (int i = 0; i < 400; ++i) {
        std::string k = "m" + std::to_string(rng() % 20);
        auto& v = model[k];
        Txn t;
        switch (rng() % 4) {
          case 0:
          case 1: {
            uint64_t off = rng() % 9000, len = 1 + rng() % 9000;
            if (rng() % 2) len = 4096 * (1 + rng() % 4);  // whole blocks
            std::string d(len, char('A' + rng() % 26));
            for (auto& c : d) c = char(c + rng() % 3);
            t.write(obj(k), off, rng() % 2 ? paged(d) : bl(d));
            if (v.size() < off + len) v.resize(off + len, '\0');
            v.replace(off, len, d);
            break;
          }
          case 2: {
            uint64_t size = rng() % 12000;
            t.truncate(obj(k), size);
            v.resize(size, '\0');
            break;
          }
          case 3:
            t.remove(obj(k));
            model.erase(k);
            break;
        }
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      for (auto& [k, v] : model) EXPECT_EQ(co_await read_all(*s, obj(k)), v) << k;
      if (round % 2) co_await s->close();  // else: "crash"
    });
  }
}

// Omap and xattr ops against a model, across crashes, clean closes and
// checkpoints (the small log forces many).
TEST_F(StoreTest, OmapAndAttrsMatchModelAcrossReopens) {
  struct M {
    std::map<std::string, std::string> omap, attrs;
    std::string header;
  };
  std::map<std::string, M> model;
  std::mt19937 rng(99);
  auto key = [&] { return "k" + std::to_string(rng() % 40); };
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0); });
  for (int round = 0; round < 6; ++round) {
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      auto check = [&] {
        for (auto& [name, m] : model) {
          auto on = s->lookup(obj(name));
          ASSERT_NE(on, nullptr) << name;
          std::map<std::string, std::string> om, at;
          om = omap(*s, obj(name));
          for (auto& [k, v] : on->xattrs) at[k] = str(v);
          EXPECT_EQ(om, m.omap) << name;
          EXPECT_EQ(at, m.attrs) << name;
          EXPECT_EQ(str(on->omap_header), m.header) << name;
        }
      };
      check();
      for (int i = 0; i < 3000; ++i) {
        std::string name = "p" + std::to_string(rng() % 4);
        auto& m = model[name];
        Txn t;
        t.touch(obj(name));
        switch (rng() % 7) {
          case 0:
          case 1: {
            std::map<std::string, ceph::bufferlist> kv;
            for (int n = 1 + rng() % 4; n; --n) {
              auto k = key();
              auto v = std::string(1 + rng() % 300, char('a' + rng() % 26));
              kv[k] = bl(v);
              m.omap[k] = v;
            }
            t.omap_setkeys(obj(name), std::move(kv));
            break;
          }
          case 2: {
            auto k = key();
            t.omap_rmkeys(obj(name), {k});
            m.omap.erase(k);
            break;
          }
          case 3: {
            auto a = key(), b = key();
            if (b < a) std::swap(a, b);
            t.omap_rmkeyrange(obj(name), a, b);
            m.omap.erase(m.omap.lower_bound(a), m.omap.lower_bound(b));
            break;
          }
          case 4:
            if (rng() % 8 == 0) {
              t.omap_clear(obj(name));
              m.omap.clear();
              m.header.clear();
            } else {
              m.header = "h" + std::to_string(i);
              t.omap_setheader(obj(name), bl(m.header));
            }
            break;
          case 5: {
            auto k = "a" + std::to_string(rng() % 5);
            m.attrs[k] = std::to_string(i);
            t.setattr(obj(name), k, bl(m.attrs[k]));
            break;
          }
          case 6:
            if (rng() % 4 == 0) {
              t.rmattrs(obj(name));
              m.attrs.clear();
            } else {
              auto k = "a" + std::to_string(rng() % 5);
              t.rmattr(obj(name), k);
              m.attrs.erase(k);
            }
            break;
        }
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      check();
      EXPECT_GT(s->stats().checkpoints, 0u);
      if (round % 2) co_await s->close();  // else: "crash"
    });
  }
}

}  // namespace


namespace {

// A Ceph transaction, as PeeringState / PGLog / MOSDRepOp produce it,
// applied through the translation.
TEST_F(StoreTest, CephTransactionTranslates) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    coll_t cid(spg_t(pg_t(3, 1)));
    ghobject_t o(obj("x")), meta(obj("meta"));
    ceph::os::Transaction t;
    t.create_collection(cid, 4);
    ceph::bufferlist hint;
    ceph::encode(uint32_t(8), hint);
    t.collection_hint(cid, ceph::os::Transaction::COLL_HINT_EXPECTED_NUM_OBJECTS, hint);
    t.touch(cid, meta);
    auto hello = bl("hello");
    t.write(cid, o, 0, 5, hello);
    t.zero(cid, o, 8, 4);
    auto attr = bl("attr");
    t.setattr(cid, o, "_u", attr);
    ceph::bufferlist v;
    ceph::encode(uint64_t(42), v);
    t.setattr(cid, o, store::kVersionAttr, v);
    std::map<std::string, ceph::bufferlist> kv{{"a", bl("1")}, {"b", bl("2")}, {"c", bl("3")}};
    t.omap_setkeys(cid, meta, kv);
    t.omap_rmkey(cid, meta, "a");
    auto hdr = bl("hdr");
    t.omap_setheader(cid, meta, hdr);
    // Round trip through the wire encoding, as a replica receives it.
    ceph::bufferlist wire;
    encode(t, wire);
    ceph::os::Transaction t2;
    auto p = wire.cbegin();
    decode(t2, p);
    Txn txn;
    std::string err;
    EXPECT_EQ(store::from_ceph(t2, &txn, &err), 0) << err;
    EXPECT_EQ(co_await s->commit(std::move(txn)), 0);
    EXPECT_EQ(co_await read_all(*s, obj("x")), std::string("hello\0\0\0\0\0\0\0", 12));
    auto on = s->lookup(obj("x"));
    EXPECT_EQ(on->version, 42u);
    EXPECT_EQ(str(on->xattrs.at("_u")), "attr");
    EXPECT_EQ(on->xattrs.count(store::kVersionAttr), 0u);
    auto m = s->lookup(obj("meta"));
    EXPECT_EQ(omap(*s, obj("meta")).size(), 2u);
    EXPECT_EQ(omap(*s, obj("meta")).at("c"), "3");
    EXPECT_EQ(str(m->omap_header), "hdr");

    ceph::os::Transaction cl;  // clone translates (snapshots)
    cl.clone(cid, o, ghobject_t(obj("y")));
    Txn txn2;
    EXPECT_EQ(store::from_ceph(cl, &txn2, &err), 0) << err;
    EXPECT_EQ(co_await s->commit(std::move(txn2)), 0);
    EXPECT_EQ(co_await read_all(*s, obj("y")), std::string("hello\0\0\0\0\0\0\0", 12));
    EXPECT_EQ(str(s->lookup(obj("y"))->xattrs.at("_u")), "attr");
    co_await s->close();
  });
}

// Ceph's collection ops, renames and clone ranges translate, with the
// objects' shard ids and generations; the old ops Ceph no longer sends do
// not.
TEST_F(StoreTest, CephCollectionsRenamesAndCloneRangesTranslate) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::string err;
    auto apply = [&](ceph::os::Transaction& t) -> rt::Task<int> {
      ceph::bufferlist wire;  // as a replica receives it
      encode(t, wire);
      ceph::os::Transaction t2;
      auto p = wire.cbegin();
      decode(t2, p);
      Txn txn;
      int r = store::from_ceph(t2, &txn, &err);
      if (r < 0) co_return r;
      co_return co_await s->commit(std::move(txn));
    };
    const coll_t parent = pg_coll(1), child = pg_coll(3), ec = pg_coll(1, 1, shard_id_t(2));
    const ghobject_t tmp(obj_h("tmp", 0x3, hobject_t::get_temp_pool(1)));
    const ghobject_t fin(obj_h("fin", 0x3)), clone(obj_h("cl", 0x3));
    const ghobject_t shard(obj_h("s", 0x1), 7, shard_id_t(2)), shard2(obj_h("s", 0x1), 8, shard_id_t(2));

    ceph::os::Transaction t1;
    t1.create_collection(parent, 1);
    t1.create_collection(ec, 1);
    auto data = bl("abcdefgh");
    t1.write(parent, tmp, 0, 8, data);
    t1.collection_move_rename(parent, tmp, parent, fin);
    t1.clone_range(parent, fin, clone, 2, 4, 1);
    t1.write(ec, shard, 0, 8, data);
    t1.try_rename(ec, shard, shard2);
    t1.try_rename(ec, ghobject_t(obj("missing")), ghobject_t(obj("still missing")));
    EXPECT_EQ(co_await apply(t1), 0) << err;
    EXPECT_EQ(co_await read_all(*s, fin.hobj), "abcdefgh");
    EXPECT_EQ(s->lookup(tmp), nullptr);
    EXPECT_EQ(co_await read_all(*s, clone.hobj), std::string("\0cdef", 5));
    EXPECT_EQ(s->lookup(shard), nullptr);
    ceph::bufferlist out;
    EXPECT_EQ(co_await s->read(shard2, 0, 100, &out), 0);
    EXPECT_EQ(str(out), "abcdefgh");

    ceph::os::Transaction t2;  // split ps 1 of 2 into 1 and 3 of 4
    t2.create_collection(child, 2);
    t2.split_collection(parent, 2, 3, child);
    EXPECT_EQ(co_await apply(t2), 0) << err;
    std::vector<ghobject_t> ls;
    ghobject_t next;
    EXPECT_EQ(s->collection_list(child, ghobject_t(), ghobject_t::get_max(), 100, &ls, &next), 0);
    EXPECT_EQ(ls, (std::vector<ghobject_t>{clone, fin}));

    ceph::os::Transaction t3;
    t3.merge_collection(child, parent, 1);
    t3.collection_set_bits(ec, 3);
    EXPECT_EQ(co_await apply(t3), 0) << err;
    EXPECT_EQ(s->list_collections(), (std::vector<coll_t>{parent, ec}));
    EXPECT_EQ(s->collection_bits(ec), 3);

    ceph::os::Transaction t4;  // a removal Ceph checks
    t4.remove_collection(parent);
    EXPECT_EQ(co_await apply(t4), -ENOTEMPTY);

    ceph::os::Transaction old;  // ops Ceph no longer sends
    old.collection_move(parent, ec, ghobject_t(obj("x")));
    EXPECT_EQ(co_await apply(old), -EOPNOTSUPP);
    co_await s->close();
  });
}

}  // namespace

namespace {

// Fuzzy checkpoints: with a 1-byte slice, a checkpoint yields after every
// object and omap chunk, so the concurrent committers below change the
// index while it is encoded. Data, omap and attrs must match the model
// across crashes and clean closes, and the allocation must hold exactly
// the blocks the objects reference.
TEST_F(StoreTest, FuzzyCheckpointsUnderConcurrentCommits) {
  opts.ckpt_slice_us = 0;  // others run between any two steps
  struct M {
    std::string data;
    std::map<std::string, std::string> omap;
    std::string attr;
  };
  std::map<std::string, M> model;
  std::mt19937 rng(4242);
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0); });
  for (int round = 0; round < 8; ++round) {
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      auto check = [&]() -> rt::Task<void> {
        for (auto& [name, m] : model) {
          EXPECT_EQ(co_await read_all(*s, obj(name)), m.data) << name;
          auto on = s->lookup(obj(name));
          if (!on) {
            ADD_FAILURE() << "missing " << name;
            continue;
          }
          EXPECT_EQ(omap(*s, obj(name)), m.omap) << name;
          auto a = on->xattrs.find("a");
          EXPECT_EQ(a == on->xattrs.end() ? "" : str(a->second), m.attr) << name;
        }
        EXPECT_EQ(s->stats().objects, model.size());
      };
      co_await check();
      // Allocation: exactly the blocks the objects reference are in use
      // (replay over a fuzzy checkpoint must not leave one queued to free).
      co_await s->checkpoint();
      {
        std::set<uint64_t> blocks;
        for (auto& [name, m] : model)
          if (auto on = s->lookup(obj(name)))
            for (auto& [off, e] : on->extents)
              for (uint64_t b = (e.alloc + e.skip) / 4096; b * 4096 < e.alloc + e.skip + e.len; ++b) blocks.insert(b);
        EXPECT_EQ(s->stats().data_bytes_used, blocks.size() * 4096) << "round " << round;
      }
      // Four committers on disjoint objects, plus checkpoints, in parallel.
      rt::WaitGroup wg;
      wg.add(5);
      bool stop = false;
      int left = 4, commits = 0;
      for (int w = 0; w < 4; ++w) {
        rt::spawn_fn([&, w]() -> rt::Task<void> {
          for (int i = 0; i < 300; ++i) {
            std::string name = "f" + std::to_string(w) + "_" + std::to_string(rng() % 100);
            Txn t;
            switch (rng() % 6) {
              case 0:
              case 1: {
                auto& m = model[name];
                uint64_t off = rng() % 12000, len = 1 + rng() % 9000;
                std::string d(len, char('a' + rng() % 26));
                t.write(obj(name), off, bl(d));
                if (m.data.size() < off + len) m.data.resize(off + len, '\0');
                m.data.replace(off, len, d);
                break;
              }
              case 2: {
                auto& m = model[name];
                std::map<std::string, ceph::bufferlist> kv;
                for (int n = 1 + rng() % 5; n; --n) {
                  auto k = "k" + std::to_string(rng() % 30);
                  auto v = std::string(1 + rng() % 200, char('A' + rng() % 26));
                  kv[k] = bl(v);
                  m.omap[k] = v;
                }
                t.touch(obj(name));
                t.omap_setkeys(obj(name), std::move(kv));
                break;
              }
              case 3: {
                auto& m = model[name];
                auto k = "k" + std::to_string(rng() % 30);
                t.touch(obj(name));
                t.omap_rmkeys(obj(name), {k});
                m.omap.erase(k);
                break;
              }
              case 4: {
                auto& m = model[name];
                m.attr = std::to_string(i);
                t.touch(obj(name));
                t.setattr(obj(name), "a", bl(m.attr));
                if (rng() % 2) {
                  uint64_t size = rng() % 10000;
                  t.truncate(obj(name), size);
                  m.data.resize(size, '\0');
                }
                break;
              }
              case 5:
                t.remove(obj(name));
                model.erase(name);
                break;
            }
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
            // Stop checkpointing with a quarter of the commits to go: the
            // last checkpoint is fuzzy and a crash replays records over it.
            if (++commits == 900) stop = true;
          }
          --left;
          wg.done();
        });
      }
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!stop) co_await s->checkpoint();
        wg.done();
      });
      co_await wg.wait();
      co_await check();
      EXPECT_GT(s->stats().checkpoints, 2u);
      if (round % 2) co_await s->close();  // else: "crash"
    });
  }
}

TEST_F(StoreTest, FuzzyCheckpointsWithClonesRenamesAndOmapClears) {
  opts.ckpt_slice_us = 0;  // others run between any two steps
  struct M {
    std::string data;
    std::map<std::string, std::string> omap;
    std::string attr;
  };
  std::map<std::string, M> model;
  std::mt19937 rng(777);
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0); });
  for (int round = 0; round < 8; ++round) {
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      auto check = [&]() -> rt::Task<void> {
        for (auto& [name, m] : model) {
          EXPECT_EQ(co_await read_all(*s, obj(name)), m.data) << name;
          auto on = s->lookup(obj(name));
          if (!on) {
            ADD_FAILURE() << "missing " << name;
            continue;
          }
          EXPECT_EQ(omap(*s, obj(name)), m.omap) << name;
          auto a = on->xattrs.find("a");
          EXPECT_EQ(a == on->xattrs.end() ? "" : str(a->second), m.attr) << name;
        }
        EXPECT_EQ(s->stats().objects, model.size());
      };
      co_await check();
      // Allocation: exactly the blocks the objects reference are in use
      // (replay over a fuzzy checkpoint must not leave one queued to free).
      co_await s->checkpoint();
      {
        std::set<uint64_t> blocks;
        for (auto& [name, m] : model)
          if (auto on = s->lookup(obj(name)))
            for (auto& [off, e] : on->extents)
              for (uint64_t b = (e.alloc + e.skip) / 4096; b * 4096 < e.alloc + e.skip + e.len; ++b) blocks.insert(b);
        EXPECT_EQ(s->stats().data_bytes_used, blocks.size() * 4096) << "round " << round;
      }
      // Four committers on disjoint objects, plus checkpoints, in parallel.
      rt::WaitGroup wg;
      wg.add(5);
      bool stop = false;
      int left = 4, commits = 0;
      for (int w = 0; w < 4; ++w) {
        rt::spawn_fn([&, w]() -> rt::Task<void> {
          for (int i = 0; i < 300; ++i) {
            std::string name = "f" + std::to_string(w) + "_" + std::to_string(rng() % 100);
            Txn t;
            switch (rng() % 10) {
              case 0:
              case 1: {
                auto& m = model[name];
                uint64_t off = rng() % 12000, len = 1 + rng() % 9000;
                std::string d(len, char('a' + rng() % 26));
                t.write(obj(name), off, bl(d));
                if (m.data.size() < off + len) m.data.resize(off + len, '\0');
                m.data.replace(off, len, d);
                break;
              }
              case 2: {
                auto& m = model[name];
                std::map<std::string, ceph::bufferlist> kv;
                for (int n = 1 + rng() % 60; n; --n) {
                  auto k = "k" + std::to_string(rng() % 600);
                  auto v = std::string(1 + rng() % 200, char('A' + rng() % 26));
                  kv[k] = bl(v);
                  m.omap[k] = v;
                }
                t.touch(obj(name));
                t.omap_setkeys(obj(name), std::move(kv));
                break;
              }
              case 3: {
                auto& m = model[name];
                auto k = "k" + std::to_string(rng() % 600);
                t.touch(obj(name));
                t.omap_rmkeys(obj(name), {k});
                m.omap.erase(k);
                break;
              }
              case 4: {
                auto& m = model[name];
                m.attr = std::to_string(i);
                t.touch(obj(name));
                t.setattr(obj(name), "a", bl(m.attr));
                if (rng() % 2) {
                  uint64_t size = rng() % 10000;
                  t.truncate(obj(name), size);
                  m.data.resize(size, '\0');
                }
                break;
              }
              case 5:
                t.remove(obj(name));
                model.erase(name);
                break;
              case 6: {  // omap_clear, then a few keys (as rmattr, then setattr)
                auto& m = model[name];
                t.touch(obj(name));
                t.omap_clear(obj(name));
                m.omap.clear();
                std::map<std::string, ceph::bufferlist> kv;
                for (int n = rng() % 4; n; --n) {
                  auto k = "c" + std::to_string(rng() % 50);
                  kv[k] = bl(k);
                  m.omap[k] = k;
                }
                if (!kv.empty()) t.omap_setkeys(obj(name), std::move(kv));
                break;
              }
              case 7:
              case 8:
              case 9: {  // clone, or copy_from: clone, remove, rename a temp
                std::string src = "f" + std::to_string(w) + "_" + std::to_string(rng() % 100);
                if (src == name || !model.count(src)) {
                  t.touch(obj(name));
                  model[name];
                  break;
                }
                if (rng() % 3 == 0) {
                  t.clone(ghobject_t(obj(src)), ghobject_t(obj(name)));
                  model[name] = model[src];
                } else {
                  std::string tmp = "tmp" + std::to_string(w);
                  t.clone(ghobject_t(obj(src)), ghobject_t(obj(tmp)));
                  if (model.count(name)) t.clone(ghobject_t(obj(name)), ghobject_t(obj(name + "_snap")));
                  if (model.count(name)) model[name + "_snap"] = model[name];
                  t.remove(obj(name));
                  t.rename(ghobject_t(obj(tmp)), ghobject_t(obj(name)));
                  model[name] = model[src];
                }
                break;
              }
            }
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
            // Stop checkpointing with a quarter of the commits to go: the
            // last checkpoint is fuzzy and a crash replays records over it.
            if (++commits == 900) stop = true;
          }
          --left;
          wg.done();
        });
      }
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!stop) co_await s->checkpoint();
        wg.done();
      });
      co_await wg.wait();
      co_await check();
      EXPECT_GT(s->stats().checkpoints, 2u);
      if (round % 2) co_await s->close();  // else: "crash"
    });
  }
}

}  // namespace

namespace {

// A checkpoint of megabytes reads back whole after a clean close and after a
// crash with records to replay on top.
TEST_F(StoreTest, LargeCheckpointReadsBack) {
  std::map<std::string, std::string> model;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    for (int b = 0; b < 50; ++b) {  // ~3.5 MB of omap
      std::map<std::string, ceph::bufferlist> kv;
      for (int i = 0; i < 100; ++i) {
        auto k = "key" + std::to_string(b * 100 + i);
        auto v = std::string(700, char('a' + (b + i) % 26));
        kv[k] = bl(v);
        model[k] = v;
      }
      Txn t;
      t.touch(obj("big"));
      t.omap_setkeys(obj("big"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->close();
  });
  auto check = [&](Store& s) {
    auto on = s.lookup(obj("big"));
    ASSERT_NE(on, nullptr);
    std::map<std::string, std::string> om;
    om = omap(s, obj("big"));
    EXPECT_EQ(om, model);
  };
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    check(*s);
    EXPECT_EQ(s->stats().replayed_records, 0u);
    co_await s->checkpoint();
    Txn t;  // after the checkpoint: replayed after the "crash"
    t.omap_rmkeys(obj("big"), {"key7"});
    model.erase("key7");
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    check(*s);
    EXPECT_GT(s->stats().replayed_records, 0u);
    co_await s->close();
  });
}

}  // namespace

// Clones share data with their source, stay unchanged when the source is
// written, and survive replay (the record holds the clone's whole state,
// so replay from a checkpoint whose source is newer gives the same clone).
TEST_F(StoreTest, CloneSharesDataAndSurvivesReplay) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto head = obj("h");
    hobject_t snap = head;
    snap.snap = 5;
    {
      auto s = co_await open();
      Txn t1;
      t1.write(head, 0, bl(std::string(8192, 'a')));
      t1.setattr(head, "_x", bl("v1"));
      t1.omap_setkeys(head, {{"k", bl("1")}});
      t1.set_version(head, 3);
      EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
      uint64_t used = s->stats().data_bytes_used;

      Txn t2;  // clone, then overwrite the head in the same transaction
      t2.clone(head, snap);
      t2.write(head, 4096, bl(std::string(4096, 'b')));
      t2.setattr(head, "_x", bl("v2"));
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      // Only the overwritten block is new: the clone shares the rest.
      EXPECT_EQ(s->stats().data_bytes_used, used + 4096);
      EXPECT_EQ(co_await read_all(*s, snap), std::string(8192, 'a'));
      EXPECT_EQ(co_await read_all(*s, head), std::string(4096, 'a') + std::string(4096, 'b'));
      EXPECT_EQ(str(s->lookup(snap)->xattrs.at("_x")), "v1");
      EXPECT_EQ(omap(*s, snap).at("k"), "1");
      EXPECT_EQ(s->lookup(snap)->version, 3u);

      co_await s->checkpoint();  // checkpoint after the clone, then more writes
      Txn t3;
      t3.write(head, 0, bl(std::string(4096, 'c')));
      EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
      // crash: no close
    }
    {
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, snap), std::string(8192, 'a'));
      EXPECT_EQ(co_await read_all(*s, head), std::string(4096, 'c') + std::string(4096, 'b'));
      // Removing the head keeps the clone's data; removing both frees all.
      Txn t4;
      t4.remove(head);
      EXPECT_EQ(co_await s->commit(std::move(t4)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(co_await read_all(*s, snap), std::string(8192, 'a'));
      EXPECT_EQ(s->stats().data_bytes_used, 8192u);
      Txn t5;
      t5.remove(snap);
      EXPECT_EQ(co_await s->commit(std::move(t5)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().data_bytes_used, 0u);
      Txn t6;  // the source must exist
      t6.clone(head, snap);
      EXPECT_EQ(co_await s->commit(std::move(t6)), -ENOENT);
      co_await s->close();
    }
    {
      // Replay of a clone record whose source changed after it, from the
      // start of the log (no checkpoint since mkfs).
      EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      {
        auto s = co_await open();
        Txn a;
        a.write(head, 0, bl("old"));
        EXPECT_EQ(co_await s->commit(std::move(a)), 0);
        Txn b;
        b.clone(head, snap);
        EXPECT_EQ(co_await s->commit(std::move(b)), 0);
        Txn c;
        c.write(head, 0, bl("new"));
        EXPECT_EQ(co_await s->commit(std::move(c)), 0);
      }
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, snap), "old");
      EXPECT_EQ(co_await read_all(*s, head), "new");
      co_await s->close();
    }
  });
}

// A device formatted for 4 OSD cores: 4 independent stores, each in its
// own region, locked on its own, replayed on its own.
TEST_F(StoreTest, ShardsAreSeparateStores) {
  run([&]() -> rt::Task<void> {
    constexpr unsigned kShards = 4;
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts, kShards), 0);
    unsigned n = 0;
    std::string err;
    EXPECT_EQ(Store::shards(path, &n, &err), 0) << err;
    EXPECT_EQ(n, kShards);
    std::vector<std::unique_ptr<Store>> s;
    for (unsigned i = 0; i < kShards; ++i) {
      s.push_back(co_await Store::open(path, opts, &err, i));
      EXPECT_TRUE(s.back()) << err;
    }
    // Same names in every shard, different data (small and in extents).
    auto data = [](unsigned shard, int k) {
      return std::string(k % 2 ? 100 : 70000, char('a' + shard)) + std::to_string(k);
    };
    for (int k = 0; k < 40; ++k)
      for (unsigned i = 0; i < kShards; ++i) {
        Txn t;
        t.write(obj("o" + std::to_string(k)), 0, bl(data(i, k)));
        EXPECT_EQ(co_await s[i]->commit(std::move(t)), 0);
      }
    auto again = co_await Store::open(path, opts, &err, 1);
    EXPECT_FALSE(again);
    EXPECT_NE(err.find("in use"), std::string::npos) << err;
    EXPECT_FALSE(co_await Store::open(path, opts, &err, kShards));
    EXPECT_LT(co_await Store::mkfs(path, 256 << 20, opts, kShards), 0);
    // Shard 2 "crashes" (no close: its log is replayed); the others close.
    for (unsigned i = 0; i < kShards; ++i)
      if (i != 2) co_await s[i]->close();
    s.clear();
    for (unsigned i = 0; i < kShards; ++i) {
      auto st = co_await Store::open(path, opts, &err, i);
      EXPECT_TRUE(st) << err;
      if (!st) co_return;
      EXPECT_EQ(st->stats().objects, 40u);
      if (i == 2) EXPECT_EQ(st->stats().replayed_records, 40u);
      for (int k = 0; k < 40; ++k)
        EXPECT_EQ(co_await read_all(*st, obj("o" + std::to_string(k))), data(i, k));
      co_await st->close();
    }
  });
}

// Ceph names an object by ghobject_t: the hobject_t, plus a shard id
// (erasure coding) and a generation (EC rollback). Objects that differ only
// in those are different objects, through checkpoints and log replay.
TEST_F(StoreTest, GhobjectKeysKeepShardAndGeneration) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto o = obj("x");
    ghobject_t plain(o);
    ghobject_t shard1(o, ghobject_t::NO_GEN, shard_id_t(1));
    ghobject_t shard1gen5(o, 5, shard_id_t(1));
    auto check = [&](Store& s) -> rt::Task<void> {
      for (auto& [g, want] : std::vector<std::pair<ghobject_t, std::string>>{
               {plain, "plain"}, {shard1, "shard 1"}, {shard1gen5, "shard 1 gen 5"}}) {
        ceph::bufferlist out;
        EXPECT_EQ(co_await s.read(g, 0, 100, &out), 0) << g;
        EXPECT_EQ(str(out), want) << g;
        if (!s.lookup(g)) {
          ADD_FAILURE() << "missing " << g;
          continue;
        }
        EXPECT_EQ(str(s.lookup(g)->xattrs.at("_")), want) << g;
      }
      EXPECT_EQ(co_await read_all(s, o), "plain");  // hobject_t: no shard, no generation
    };
    {
      auto s = co_await open();
      Txn t;
      t.write(o, 0, bl("plain"));
      t.setattr(o, "_", bl("plain"));
      for (auto& [g, v] : std::vector<std::pair<ghobject_t, std::string>>{
               {shard1, "shard 1"}, {shard1gen5, "shard 1 gen 5"}}) {
        t.write(g, 0, bl(v));
        t.setattr(g, "_", bl(v));
      }
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await check(*s);
      co_await s->checkpoint();  // in the checkpoint
      Txn t2;                    // and in the log only: replayed at the next open
      t2.write(ghobject_t(o, 9, shard_id_t(2)), 0, bl("log only"));
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      // no close
    }
    auto s = co_await open();
    co_await check(*s);
    ceph::bufferlist out;
    EXPECT_EQ(co_await s->read(ghobject_t(o, 9, shard_id_t(2)), 0, 100, &out), 0);
    EXPECT_EQ(str(out), "log only");
    EXPECT_EQ(s->lookup(ghobject_t(o, 9, shard_id_t(1))), nullptr);
    co_await s->close();
  });
}

// A store made before ghobject_t keys (tests/data/make_v1_store.cc): its
// checkpoint and its log records still open, and it takes new writes.
TEST_F(StoreTest, OpensAStoreOfTheOldFormat) {
  std::string cmd = "xz -dc " NVOSD_TEST_DATA "/store-v1.img.xz > " + path;
  ASSERT_EQ(system(cmd.c_str()), 0);
  auto a = obj("a");
  hobject_t a3 = a;
  a3.snap = 3;
  auto check = [&](Store& s) -> rt::Task<void> {
    EXPECT_EQ(co_await read_all(s, a), "OLD format a");
    EXPECT_EQ(co_await read_all(s, a3), "old format a");
    const auto on = s.lookup(a);
    if (!on) {
      ADD_FAILURE() << "a is missing";
      co_return;
    }
    EXPECT_EQ(on->version, 4u);
    EXPECT_EQ(str(on->xattrs.at("_")), "attr a");
    EXPECT_EQ(omap(s, a).size(), 3u);  // k3 is from a log record
    EXPECT_EQ(omap(s, a).at("k3"), "v3");
    EXPECT_EQ(str(on->omap_header), "hdr");
    EXPECT_EQ(co_await read_all(s, obj("c")), "after the checkpoint");
    EXPECT_EQ(s.lookup(obj("b")), nullptr);  // removed in a log record
  };
  run([&]() -> rt::Task<void> {
    {
      auto s = co_await open();
      co_await check(*s);
      Txn t;
      t.write(obj("d"), 0, bl("new"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      // no close: the new record replays after the new checkpoint
    }
    auto s = co_await open();
    co_await check(*s);
    EXPECT_EQ(co_await read_all(*s, obj("d")), "new");
    co_await s->close();
  });
}

// A store in format 4 (tests/data/make_v4_store.cc): its checkpoint and its
// log records, with collections, shards and generations, clone ranges,
// renames and a split, read as they were written.
TEST_F(StoreTest, OpensAStoreOfFormat4) {
  std::string cmd = "xz -dc " NVOSD_TEST_DATA "/store-v4.img.xz > " + path;
  ASSERT_EQ(system(cmd.c_str()), 0);
  const coll_t c0 = pg_coll(0, 1), c1 = pg_coll(1, 1), ec = pg_coll(0, 1, shard_id_t(2));
  auto o = [](const std::string& name, uint32_t hash) { return ghobject_t(obj_h(name, hash)); };
  const hobject_t sh(object_t("s"), "", CEPH_NOSNAP, 0x30, 1, "");
  auto check = [&](Store& s) -> rt::Task<void> {
    EXPECT_EQ(s.list_collections(), (std::vector<coll_t>{coll_t::meta(), c0, ec, c1}));
    EXPECT_EQ(s.collection_bits(c0), 2);
    EXPECT_EQ(s.collection_bits(c1), 2);
    EXPECT_EQ(s.collection_bits(ec), 2);
    ceph::bufferlist out;
    EXPECT_EQ(co_await s.read(o("a", 0x10), 0, 100, &out), 0);
    EXPECT_EQ(str(out), "format 4 a");
    const auto a = s.lookup(o("a", 0x10));
    if (!a) {
      ADD_FAILURE() << "a is missing";
      co_return;
    }
    EXPECT_EQ(a->version, 7u);
    EXPECT_EQ(str(a->xattrs.at("_")), "attr a");
    EXPECT_EQ(omap(s, o("a", 0x10)).size(), 2u);
    EXPECT_EQ(str(a->omap_header), "hdr");
    out.clear();
    EXPECT_EQ(co_await s.read(o("part", 0x10), 0, 100, &out), 0);
    EXPECT_EQ(str(out), "rmat 4");
    EXPECT_EQ(s.lookup(o("b", 0x21)), nullptr);
    out.clear();
    EXPECT_EQ(co_await s.read(o("b2", 0x21), 0, 30000, &out), 0);
    EXPECT_EQ(str(out), std::string(20000, 'b'));
    EXPECT_EQ(s.lookup(ghobject_t(sh, 5, shard_id_t(2))), nullptr);
    out.clear();
    EXPECT_EQ(co_await s.read(ghobject_t(sh, 6, shard_id_t(2)), 0, 100, &out), 0);
    EXPECT_EQ(str(out), "shard 2 gen 5");
    std::vector<ghobject_t> ls;
    ghobject_t next;
    EXPECT_EQ(s.collection_list(c1, ghobject_t(), ghobject_t::get_max(), 100, &ls, &next), 0);
    EXPECT_EQ(ls, std::vector<ghobject_t>{o("b2", 0x21)});
  };
  run([&]() -> rt::Task<void> {
    {
      auto s = co_await open();
      co_await check(*s);
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
      Txn t;
      t.write(o("d", 0x10), 0, bl("new"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      // no close: the new record replays after the new checkpoint
    }
    auto s = co_await open();
    co_await check(*s);
    EXPECT_EQ(co_await read_all(*s, obj_h("d", 0x10)), "new");
    co_await s->close();
  });
}

// Collections: created with their split bits, changed, removed, and kept
// through checkpoints and log replay.
TEST_F(StoreTest, CollectionsAreKeptAcrossReopens) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    const coll_t meta = coll_t::meta(), c0 = pg_coll(0), c1 = pg_coll(1),
                 ec = pg_coll(2, 3, shard_id_t(1));
    {
      auto s = co_await open();
      EXPECT_TRUE(s->list_collections().empty());
      Txn t;
      t.create_collection(meta, 0);
      t.create_collection(c0, 2);
      t.create_collection(c1, 2);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      Txn t2;  // only in the log
      t2.create_collection(ec, 4);
      t2.set_collection_bits(c0, 3);
      t2.remove_collection(c1);
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      // no close
    }
    auto s = co_await open();
    EXPECT_EQ(s->list_collections(), (std::vector<coll_t>{meta, c0, ec}));
    EXPECT_TRUE(s->collection_exists(c0));
    EXPECT_FALSE(s->collection_exists(c1));
    EXPECT_EQ(s->collection_bits(c0), 3);
    EXPECT_EQ(s->collection_bits(ec), 4);
    EXPECT_EQ(s->collection_bits(c1), -ENOENT);
    co_await s->close();
    auto s2 = co_await open();  // and from a checkpoint alone
    EXPECT_EQ(s2->list_collections(), (std::vector<coll_t>{meta, c0, ec}));
    EXPECT_EQ(s2->collection_bits(c0), 3);
    co_await s2->close();
  });
}

// A PG's collection holds the objects of its pool (and of the pool's temp
// pool) whose hash matches its ps in its bits, of its shard; listing gives
// them in Ceph's order (temp objects first), a page at a time.
TEST_F(StoreTest, CollectionListGivesAPgsObjectsInOrder) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c1 = pg_coll(1), meta = coll_t::meta();
    const coll_t ec = pg_coll(1, 1, shard_id_t(2));
    Txn t;
    t.create_collection(meta, 0);
    t.create_collection(c1, 2);  // ps 1 of 4: hash & 3 == 1
    t.create_collection(pg_coll(3), 2);
    t.create_collection(ec, 2);
    std::set<ghobject_t> in_c1;
    for (uint32_t i = 0; i < 64; ++i) {
      uint32_t hash = i * 0x9e3779b1u;
      auto o = obj_h("o" + std::to_string(i), hash);
      t.touch(o);
      if ((hash & 3) == 1) in_c1.insert(ghobject_t(o));
    }
    auto tmp = obj_h("temp", 0x5, hobject_t::get_temp_pool(1));  // hash & 3 == 1
    t.touch(tmp);
    in_c1.insert(ghobject_t(tmp));
    t.touch(obj_h("other pool", 0x1, 2));
    t.touch(ghobject_t(obj_h("shard 2", 0x1), ghobject_t::NO_GEN, shard_id_t(2)));
    t.touch(obj_h("meta", 0x77, -1));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);

    std::vector<ghobject_t> all, page;
    ghobject_t next;
    for (ghobject_t start;;) {  // pages of 5
      page.clear();
      EXPECT_EQ(s->collection_list(c1, start, ghobject_t::get_max(), 5, &page, &next), 0);
      EXPECT_LE(page.size(), 5u);
      all.insert(all.end(), page.begin(), page.end());
      if (next.is_max()) break;
      start = next;
    }
    EXPECT_EQ(all.size(), in_c1.size());
    EXPECT_EQ(std::set<ghobject_t>(all.begin(), all.end()), in_c1);
    EXPECT_TRUE(std::is_sorted(all.begin(), all.end()));
    EXPECT_EQ(all.front(), ghobject_t(tmp));  // temp objects first

    page.clear();
    EXPECT_EQ(s->collection_list(ec, ghobject_t(), ghobject_t::get_max(), 100, &page, &next), 0);
    EXPECT_EQ(page, (std::vector<ghobject_t>{ghobject_t(obj_h("shard 2", 0x1), ghobject_t::NO_GEN, shard_id_t(2))}));
    page.clear();
    EXPECT_EQ(s->collection_list(meta, ghobject_t(), ghobject_t::get_max(), 100, &page, &next), 0);
    EXPECT_EQ(page, (std::vector<ghobject_t>{ghobject_t(obj_h("meta", 0x77, -1))}));
    EXPECT_TRUE(next.is_max());
    page.clear();
    EXPECT_EQ(s->collection_list(pg_coll(2), ghobject_t(), ghobject_t::get_max(), 100, &page, &next), -ENOENT);
    co_await s->close();
  });
}

// Collection ops are checked as BlueStore checks them, against the store
// as the transaction's earlier ops leave it; a transaction that fails a
// check changes nothing.
TEST_F(StoreTest, CollectionOpsAreChecked) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c = pg_coll(1);
    auto o = obj_h("x", 0x1);
    auto commit = [&](auto fill) -> rt::Task<int> {
      Txn t;
      fill(t);
      co_return co_await s->commit(std::move(t));
    };
    EXPECT_EQ(co_await commit([&](Txn& t) { t.remove_collection(c); }), -ENOENT);
    EXPECT_EQ(co_await commit([&](Txn& t) { t.set_collection_bits(c, 2); }), -ENOENT);
    EXPECT_EQ(co_await commit([&](Txn& t) {
      t.create_collection(c, 2);
      t.create_collection(c, 2);
    }), -EEXIST);
    EXPECT_FALSE(s->collection_exists(c));  // the first create did not happen either
    EXPECT_EQ(co_await commit([&](Txn& t) {
      t.create_collection(c, 2);
      t.write(o, 0, bl("x"));
    }), 0);
    EXPECT_EQ(co_await commit([&](Txn& t) {
      t.write(obj_h("y", 0x5), 0, bl("y"));  // also in c (0x5 & 3 == 1)
      t.remove_collection(c);
    }), -ENOTEMPTY);
    EXPECT_EQ(s->lookup(obj_h("y", 0x5)), nullptr);  // not applied
    EXPECT_EQ(co_await commit([&](Txn& t) {
      t.remove(o);
      t.remove_collection(c);  // empty once o is gone: same transaction
    }), 0);
    EXPECT_FALSE(s->collection_exists(c));
    co_await s->close();
  });
}

// Split and merge change only the collection table: objects stay where
// they are, and each collection then lists its share of them.
TEST_F(StoreTest, SplitAndMergeMoveNoData) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    const coll_t parent = pg_coll(1), child = pg_coll(3);  // ps 1 of 2 splits into 1 and 3 of 4
    auto list = [](Store& s, const coll_t& c) {
      std::vector<ghobject_t> out;
      ghobject_t next;
      EXPECT_EQ(s.collection_list(c, ghobject_t(), ghobject_t::get_max(), 1000, &out, &next), 0);
      std::set<std::string> names;
      for (auto& g : out) names.insert(g.hobj.oid.name);
      return names;
    };
    {
      auto s = co_await open();
      Txn t;
      t.create_collection(parent, 1);  // hash & 1 == 1
      for (uint32_t h : {0x1u, 0x3u, 0x5u, 0x7u}) t.write(obj_h("h" + std::to_string(h), h), 0, bl("data"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      uint64_t used = s->stats().data_bytes_used;

      Txn split;
      split.create_collection(child, 2);
      split.split_collection(parent, 2, child);
      EXPECT_EQ(co_await s->commit(std::move(split)), 0);
      EXPECT_EQ(s->collection_bits(parent), 2);
      EXPECT_EQ(list(*s, parent), (std::set<std::string>{"h1", "h5"}));
      EXPECT_EQ(list(*s, child), (std::set<std::string>{"h3", "h7"}));
      EXPECT_EQ(s->stats().data_bytes_used, used);  // no data written
      // no close: the split replays
    }
    {
      auto s = co_await open();
      EXPECT_EQ(list(*s, child), (std::set<std::string>{"h3", "h7"}));
      Txn bad;
      bad.split_collection(parent, 2, pg_coll(9));
      EXPECT_EQ(co_await s->commit(std::move(bad)), -ENOENT);
      Txn merge;
      merge.merge_collection(child, parent, 1);
      EXPECT_EQ(co_await s->commit(std::move(merge)), 0);
      EXPECT_FALSE(s->collection_exists(child));
      EXPECT_EQ(s->collection_bits(parent), 1);
      EXPECT_EQ(list(*s, parent), (std::set<std::string>{"h1", "h3", "h5", "h7"}));
      co_await s->close();
    }
    auto s = co_await open();
    EXPECT_EQ(s->list_collections(), (std::vector<coll_t>{parent}));
    EXPECT_EQ(co_await read_all(*s, obj_h("h7", 0x7)), "data");
    co_await s->close();
  });
}

// A store made before collections were kept has PGs whose collections it
// never recorded: removing one it does not know succeeds there, so nvosd-osd
// can still delete those PGs. New stores check.
TEST_F(StoreTest, StoreOfTheOldFormatAcceptsCollectionsItNeverSaw) {
  std::string cmd = "xz -dc " NVOSD_TEST_DATA "/store-v1.img.xz > " + path;
  ASSERT_EQ(system(cmd.c_str()), 0);
  run([&]() -> rt::Task<void> {
    {
      auto s = co_await open();
      Txn t;
      t.remove_collection(pg_coll(7));
      t.set_collection_bits(pg_coll(8), 3);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->close();
    }
    auto s = co_await open();  // still so after a checkpoint of the new format
    Txn t;
    t.remove_collection(pg_coll(9));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(s->collection_bits(pg_coll(8)), 3);
    co_await s->close();
  });
}

// Rename, as Ceph's recovery uses it: an object written as a temp object,
// its last piece written and the object renamed in one transaction. The
// data moves with it (no copy); the old name is gone.
// Ceph's recovery removes the object, then renames its temp copy onto
// the name, in one transaction.
TEST_F(StoreTest, RenameOntoAnObjectRemovedEarlierInTheTransaction) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t1;
    t1.write(obj("dst"), 0, bl("old"));
    t1.write(obj("src"), 0, bl("new"));
    EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
    Txn t2;
    t2.remove(obj("dst"));
    t2.rename(ghobject_t(obj("src")), ghobject_t(obj("dst")));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    EXPECT_EQ(co_await read_all(*s, obj("dst")), "new");
    EXPECT_EQ(s->lookup(obj("src")), nullptr);
    co_await s->close();
  });
}

// The omap of an object replaced (copy_from: clone the head, remove it,
// rename a temp object onto it), removed and made again, or cloned over, is
// the new one only: live, after log replay, and after a checkpoint.
TEST_F(StoreTest, ReplacedObjectsKeepOnlyTheirNewOmap) {
  auto keys = [](const std::string& p, int n) {
    std::map<std::string, ceph::bufferlist> m;
    for (int i = 0; i < n; ++i) m[p + std::to_string(i)] = bl("v");
    return m;
  };
  const ghobject_t head(obj("head")), clone(obj("head", 4)), tmp(obj("tmp")), tmp2(obj("tmp2")),
      other(obj("other"));
  auto check = [&](Store& s, const char* when) {
    auto n = [&](const ghobject_t& o) {
      const auto on = s.lookup(o);
      return on ? s.omap_all(*on).size() : size_t(999);
    };
    EXPECT_EQ(n(head), 3u) << when;
    EXPECT_EQ(n(clone), 5u) << when;
    EXPECT_EQ(n(tmp2), 2u) << when;
    EXPECT_EQ(n(other), 3u) << when;
    EXPECT_EQ(s.lookup(tmp), nullptr) << when;
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    {
      auto s = co_await open();
      Txn t1;
      t1.write(head, 0, bl("head"));
      t1.omap_setkeys(head, keys("h", 5));
      t1.write(tmp, 0, bl("tmp"));
      t1.omap_setkeys(tmp, keys("t", 3));
      t1.write(tmp2, 0, bl("tmp2"));
      t1.omap_setkeys(tmp2, keys("a", 7));
      t1.write(other, 0, bl("other"));
      t1.omap_setkeys(other, keys("o", 9));
      EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
      Txn t2;  // copy_from onto head, with a snapshot
      t2.clone(head, clone);
      t2.remove(head);
      t2.rename(tmp, head);
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      Txn t3;  // a temp object removed and made again
      t3.remove(tmp2);
      EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
      Txn t4;
      t4.write(tmp2, 0, bl("again"));
      t4.omap_setkeys(tmp2, keys("b", 2));
      t4.clone(head, other);  // clone over an object with its own omap
      EXPECT_EQ(co_await s->commit(std::move(t4)), 0);
      check(*s, "live");
      // no close: the records replay
    }
    {
      auto s = co_await open();
      check(*s, "after replay");
      co_await s->checkpoint();
    }
    auto s = co_await open();
    check(*s, "after a checkpoint");
    co_await s->close();
  });
}

// As BlueStore: a listing that stops at `end` gives next = end when an
// object of that name is in the collection, and "max" otherwise.
TEST_F(StoreTest, CollectionListGivesNextAsBlueStoreDoes) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c = pg_coll(0, 1);
    Txn t;
    t.create_collection(c, 0);
    std::vector<ghobject_t> objs;
    for (uint32_t h : {0x10u, 0x20u, 0x30u}) {
      objs.emplace_back(obj_h("o" + std::to_string(h), h));
      t.touch(objs.back());
    }
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    std::sort(objs.begin(), objs.end());
    std::vector<ghobject_t> ls;
    ghobject_t next;
    EXPECT_EQ(s->collection_list(c, objs[0], objs[1], 100, &ls, &next), 0);
    EXPECT_EQ(ls, std::vector<ghobject_t>{objs[0]});
    EXPECT_EQ(next, objs[1]);
    ls.clear();
    ghobject_t between = objs[1];
    between.hobj.oid.name += "x";  // after objs[1], before objs[2] (same hash)
    EXPECT_EQ(s->collection_list(c, objs[0], between, 100, &ls, &next), 0);
    EXPECT_EQ(ls.size(), 2u);
    EXPECT_TRUE(next.is_max());
    co_await s->close();
  });
}

TEST_F(StoreTest, RenameMovesAnObjectWithItsWritesInTheSameTransaction) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto tmp = obj_h("temp", 0x1, hobject_t::get_temp_pool(1));
    auto fin = obj_h("final", 0x1);
    const std::string a(8192, 'a'), b(4096, 'b');
    {
      auto s = co_await open();
      Txn t1;
      t1.write(tmp, 0, bl(a));
      t1.omap_setkeys(tmp, {{"k", bl("v")}});
      EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
      co_await s->checkpoint();
      uint64_t used = s->stats().data_bytes_used;
      Txn t2;
      t2.write(tmp, 8192, bl(b));
      t2.setattr(tmp, "_", bl("attr"));
      t2.rename(ghobject_t(tmp), ghobject_t(fin));
      t2.set_version(fin, 3);
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      EXPECT_EQ(s->lookup(tmp), nullptr);
      EXPECT_EQ(co_await read_all(*s, fin), a + b);
      EXPECT_EQ(s->stats().data_bytes_used, used + 4096);  // only the new piece
      Txn t3;  // the old name, used again
      t3.write(tmp, 0, bl("new temp"));
      EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
      // no close: replay from the checkpoint taken before the rename
    }
    auto s = co_await open();
    EXPECT_EQ(co_await read_all(*s, fin), a + b);
    EXPECT_EQ(str(s->lookup(fin)->xattrs.at("_")), "attr");
    EXPECT_EQ(omap(*s, fin).at("k"), "v");
    EXPECT_EQ(s->lookup(fin)->version, 3u);
    EXPECT_EQ(co_await read_all(*s, tmp), "new temp");

    Txn exists;  // onto an object that exists: refused, nothing done
    exists.write(obj("z"), 0, bl("z"));
    exists.rename(ghobject_t(tmp), ghobject_t(fin));
    EXPECT_EQ(co_await s->commit(std::move(exists)), -EEXIST);
    EXPECT_EQ(s->lookup(obj("z")), nullptr);
    EXPECT_EQ(co_await read_all(*s, tmp), "new temp");
    Txn missing;  // of an object that is not there: nothing to do, as in BlueStore
    missing.rename(ghobject_t(obj("nothing")), ghobject_t(obj("still nothing")));
    EXPECT_EQ(co_await s->commit(std::move(missing)), 0);
    EXPECT_EQ(s->lookup(obj("still nothing")), nullptr);
    co_await s->close();
  });
}

// clone_range: part of one object's data becomes part of another's,
// shared (no copy), as the object was after the transaction's earlier ops.
// Ceph's OSD reads an object as soon as its write is applied (in the
// index), before the data is on disk: such a read waits for the data
// rather than reading what the blocks held before. Each round overwrites
// the object, so without the wait a read gets the round before's data.
TEST_F(StoreTest, ReadRightAfterApplySeesTheNewData) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    int bad = 0, done = 0;
    for (int round = 0; round < 50; ++round) {
      std::string want(65536, char('a' + round % 26));
      Txn t;
      t.write(obj("o"), 0, bl(want));
      rt::WaitGroup wg;
      wg.add(2);
      t.on_applied = [&, want] {
        rt::spawn_fn([&, want]() -> rt::Task<void> {
          ceph::bufferlist out;
          int r = co_await s->read(obj("o"), 0, want.size(), &out);
          if (r != 0 || str(out) != want) { if (!bad) ADD_FAILURE() << "r=" << r << " got " << str(out).substr(0, 4) << " want " << want.substr(0, 4); ++bad; }
          ++done;
          wg.done();
        });
      };
      rt::spawn_fn([&, t = std::move(t)]() mutable -> rt::Task<void> {
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        wg.done();
      });
      co_await wg.wait();
    }
    EXPECT_EQ(done, 50);
    EXPECT_EQ(bad, 0);
    co_await s->close();
  });
}

// With verify_reads, a read of whole allocations from the disk checks
// them against the crc32c stored at write time and gives -EIO on a
// mismatch, rather than the bad data.
TEST_F(StoreTest, VerifiedReadsCatchCorruptData) {
  opts.verify_reads = true;
  uint64_t at = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    t.write(obj("good"), 0, bl(std::string(65536, 'g')));
    t.write(obj("bad"), 0, bl(std::string(65536, 'b')));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    at = s->lookup(obj("bad"))->extents.begin()->second.alloc;
    co_await s->close();
  });
  int fd = ::open(path.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(::pwrite(fd, "X", 1, at + 1000), 1);
  ::close(fd);
  for (bool verify : {true, false}) {
    opts.verify_reads = verify;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, obj("good")), std::string(65536, 'g'));
      ceph::bufferlist out;
      int r = co_await s->read(obj("bad"), 0, 65536, &out);
      if (verify) {
        EXPECT_EQ(r, -EIO);
        EXPECT_EQ(s->stats().read_crc_errors, 1u);
      } else {
        EXPECT_EQ(r, 0);
        EXPECT_EQ(str(out)[1000], 'X');
      }
      co_await s->close();
    });
  }
}

// fsck finds nothing in a store that clones, clone ranges and
// collections share data in; deep fsck finds a corrupt block; repair
// removes an object in no collection.
TEST_F(StoreTest, FsckChecksTheIndexAndTheData) {
  uint64_t at = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c = pg_coll(0, 1);
    Txn t;
    t.create_collection(c, 0);
    t.write(obj_h("a", 0x1), 0, bl(std::string(65536, 'a')));
    t.write(obj_h("b", 0x2), 0, bl(std::string(8192, 'b')));
    t.clone(obj_h("a", 0x1), obj_h("a clone", 0x3));
    t.clone_range(ghobject_t(obj_h("a", 0x1)), ghobject_t(obj_h("part", 0x4)), 4096, 8192, 0);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    auto r = co_await s->fsck(true);
    EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
    EXPECT_EQ(r.objects, 4u);
    EXPECT_EQ(r.blocks, 18u);  // a's, shared by its clones, and b's
    EXPECT_EQ(r.bytes_read, 65536u + 8192u);

    Txn t2;  // an object in no collection (pool 2 has none)
    t2.touch(obj_h("stray", 0x5, 2));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    r = co_await s->fsck(false);
    EXPECT_EQ(r.orphans, 1u);
    EXPECT_EQ(r.errors, 1u);
    r = co_await s->fsck(false, true);
    EXPECT_EQ(r.repaired, 1u);
    EXPECT_EQ(s->lookup(obj_h("stray", 0x5, 2)), nullptr);
    r = co_await s->fsck(false);
    EXPECT_EQ(r.errors, 0u);
    at = s->lookup(obj_h("b", 0x2))->extents.begin()->second.alloc;
    co_await s->close();
  });
  int fd = ::open(path.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(::pwrite(fd, "X", 1, at + 10), 1);
  ::close(fd);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    auto r = co_await s->fsck(false);
    EXPECT_EQ(r.errors, 0u);
    r = co_await s->fsck(true);
    EXPECT_EQ(r.crc_errors, 1u);
    EXPECT_EQ(r.errors, 1u);
    co_await s->close();
  });
}

// Many objects in no collection do not hide another error: it is named too.
TEST_F(StoreTest, FsckNamesErrorsAmongManyOrphans) {
  std::vector<uint64_t> at;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    for (uint32_t i = 0; i < 60; ++i) t.write(obj_h("o", i << 8), 0, bl(std::string(4096, 'o')));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    for (uint32_t i = 0; i < 60; ++i) at.push_back(s->disk_offset(obj_h("o", i << 8), 0));
    co_await s->close();
  });
  int fd = ::open(path.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  for (uint64_t a : at) ASSERT_EQ(::pwrite(fd, "X", 1, a), 1);
  ::close(fd);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    auto count = [](const Store::FsckReport& r, const char* what) {
      return std::count_if(r.problems.begin(), r.problems.end(),
                           [&](auto& p) { return p.find(what) != std::string::npos; });
    };
    auto r = co_await s->fsck(false);
    EXPECT_EQ(r.orphans, 60u);
    EXPECT_EQ(r.errors, 60u);
    EXPECT_EQ(count(r, "in no collection"), 20);
    r = co_await s->fsck(true);  // each is damaged as well
    EXPECT_EQ(r.errors, 120u);
    EXPECT_EQ(count(r, "in no collection"), 20);
    EXPECT_EQ(count(r, "crc32c"), 20);
    EXPECT_EQ(r.problems.size(), 40u);
    co_await s->close();
  });
}

// With verify_reads, every 4 KiB block a read takes from the disk is
// checked, also when the read covers part of a larger write.
TEST_F(StoreTest, VerifiedReadsCheckEvery4KiBBlock) {
  opts.verify_reads = true;
  uint64_t at = 0;
  std::string data;
  for (int i = 0; i < 16; ++i) data += std::string(4096, char('a' + i));
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    t.write(obj("o"), 0, bl(data));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn t2;  // a clone range sharing blocks 4..7
    t2.clone_range(ghobject_t(obj("o")), ghobject_t(obj("part")), 4 * 4096, 4 * 4096, 0);
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    at = s->lookup(obj("o"))->extents.begin()->second.alloc;
    co_await s->close();
  });
  int fd = ::open(path.c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(::pwrite(fd, "X", 1, at + 5 * 4096 + 7), 1);  // block 5
  ::close(fd);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    auto rd = [&](const hobject_t& o, uint64_t off, uint64_t len, int want) -> rt::Task<void> {
      ceph::bufferlist out;
      int r = co_await s->read(o, off, len, &out);
      EXPECT_EQ(r, want) << "read " << off << "~" << len;
      if (r == 0) EXPECT_EQ(str(out), data.substr(off + (o == obj("part") ? 4 * 4096 : 0), len));
    };
    co_await rd(obj("o"), 2 * 4096, 4096, 0);        // block 2: good
    co_await rd(obj("o"), 6 * 4096 + 100, 3000, 0);  // part of block 6: good
    co_await rd(obj("o"), 5 * 4096, 4096, -EIO);     // block 5
    co_await rd(obj("o"), 4 * 4096 + 10, 6000, -EIO);  // blocks 4 and 5
    co_await rd(obj("part"), 0, 4096, 0);            // the clone's block 0 is block 4
    co_await rd(obj("part"), 4096, 100, -EIO);       // and its block 1 is block 5
    auto r = co_await s->fsck(true);
    EXPECT_EQ(r.crc_errors, 1u);
    co_await s->close();
  });
}

TEST_F(StoreTest, CloneRangeSharesData) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto src = obj("src"), dst = obj("dst");
    const std::string a(4096, 'a'), b(4096, 'b'), c(4096, 'c'), x(16384, 'x');
    {
      auto s = co_await open();
      Txn t1;
      t1.write(src, 0, bl(a + b + c));
      t1.write(src, 20480, bl("tail"));  // a hole at 12288..20480
      t1.write(dst, 0, bl(x));
      EXPECT_EQ(co_await s->commit(std::move(t1)), 0);
      uint64_t used = s->stats().data_bytes_used;
      Txn t2;
      t2.clone_range(ghobject_t(src), ghobject_t(dst), 4096, 8192, 2048);  // b + c over x at 2048
      EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
      std::string want = x;
      want.replace(2048, 8192, b + c);
      EXPECT_EQ(co_await read_all(*s, dst), want);
      EXPECT_EQ(s->stats().data_bytes_used, used);  // shared, not copied

      Txn t3;  // to src's end, past dst's, with src's hole: zeros
      t3.clone_range(ghobject_t(src), ghobject_t(dst), 8192, 20484 - 8192, 16384);
      EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
      want += c + std::string(8192, '\0') + "tail";
      EXPECT_EQ(co_await read_all(*s, dst), want);

      Txn t4;  // src written first in the same transaction: the clone has it
      t4.write(src, 0, bl("NEW"));
      t4.clone_range(ghobject_t(src), ghobject_t(obj("new")), 0, 4096, 0);
      t4.write(src, 0, bl("LATER"));  // and not what comes after
      EXPECT_EQ(co_await s->commit(std::move(t4)), 0);
      EXPECT_EQ(co_await read_all(*s, obj("new")), "NEW" + a.substr(3));
      // no close
    }
    auto s = co_await open();
    auto got = co_await read_all(*s, dst);
    EXPECT_EQ(got.size(), 16384u + 12292u);
    EXPECT_EQ(got.substr(2048, 8192), b + c);
    EXPECT_EQ(co_await read_all(*s, obj("new")), "NEW" + a.substr(3));
    Txn t5;  // src overwritten: dst keeps its data
    t5.write(src, 0, bl(std::string(12288, 'z')));
    EXPECT_EQ(co_await s->commit(std::move(t5)), 0);
    EXPECT_EQ((co_await read_all(*s, dst)).substr(2048, 8192), b + c);

    Txn past;  // beyond src's end
    past.clone_range(ghobject_t(src), ghobject_t(dst), 20000, 4096, 0);
    EXPECT_EQ(co_await s->commit(std::move(past)), -EINVAL);
    Txn none;
    none.clone_range(ghobject_t(obj("none")), ghobject_t(dst), 0, 1, 0);
    EXPECT_EQ(co_await s->commit(std::move(none)), -ENOENT);
    co_await s->close();
  });
}

// clone() too copies the object as the transaction's earlier ops left it.
TEST_F(StoreTest, CloneSeesEarlierOpsOfItsTransaction) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto head = obj("head");
    hobject_t snap = head;
    snap.snap = 2;
    Txn t;
    t.write(head, 0, bl("first"));
    t.setattr(head, "_", bl("1"));
    t.clone(head, snap);
    t.write(head, 0, bl("SECOND"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await read_all(*s, snap), "first");
    EXPECT_EQ(str(s->lookup(snap)->xattrs.at("_")), "1");
    EXPECT_EQ(co_await read_all(*s, head), "SECOND");
    co_await s->close();
  });
}

// With inline writes on: a small write that a later op of its transaction
// clones goes to the data region (its place in the log is not known when
// the clone is recorded), and both objects survive replay.
TEST_F(StoreTest, InlineWriteClonedInItsTransaction) {
  opts.inline_max = 16 << 10;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto a = obj("a"), b = obj("b"), c = obj("c");
    {
      auto s = co_await open();
      Txn t;
      t.write(a, 0, bl("small"));
      t.clone_range(ghobject_t(a), ghobject_t(b), 0, 5, 0);
      t.rename(ghobject_t(a), ghobject_t(c));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      EXPECT_EQ(co_await read_all(*s, b), "small");
      EXPECT_EQ(co_await read_all(*s, c), "small");
      EXPECT_EQ(s->lookup(a), nullptr);
      // no close
    }
    auto s = co_await open();
    EXPECT_EQ(co_await read_all(*s, b), "small");
    EXPECT_EQ(co_await read_all(*s, c), "small");
    co_await s->close();
  });
}

TEST_F(StoreTest, UnshardedStoreIsShardZero) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    unsigned n = 0;
    std::string err;
    EXPECT_EQ(Store::shards(path, &n, &err), 0);
    EXPECT_EQ(n, 1u);
    EXPECT_FALSE(co_await Store::open(path, opts, &err, 1));
    auto s = co_await open();
    co_await s->close();
  });
}

// ------------------------------------ copies of the superblock and shard table

// Reads that touch these bytes of any file fail, as from a bad sector: the
// store's own reads come here, too.
std::atomic<uint64_t> g_unreadable_from{0}, g_unreadable_to{0};
struct Unreadable {
  Unreadable(uint64_t from, uint64_t to) {
    g_unreadable_from = from;
    g_unreadable_to = to;
  }
  ~Unreadable() { g_unreadable_to = g_unreadable_from = 0; }
};
extern "C" ssize_t pread64(int fd, void* buf, size_t n, off64_t off) {
  if (uint64_t(off) < g_unreadable_to && uint64_t(off) + n > g_unreadable_from) {
    errno = EIO;
    return -1;
  }
  return ::syscall(SYS_pread64, fd, buf, n, off);
}

// They are at the start, 1 MiB less a block in, and in the last block: of the
// device (the superblock, or the shard table), and of each shard's region.
class StoreCopiesTest : public StoreTest {
 protected:
  static constexpr uint64_t kB = 4096, kMiB = 1 << 20;
  static std::vector<uint64_t> places(uint64_t base, uint64_t size) {
    return {base, base + kMiB - kB, base + size - kB};
  }
  std::string raw(uint64_t off, uint64_t len = kB) {
    std::string b(len, '\0');
    int fd = ::open(path.c_str(), O_RDONLY);
    EXPECT_EQ(::pread(fd, b.data(), len, off), ssize_t(len)) << off;
    ::close(fd);
    return b;
  }
  void put(uint64_t off, const std::string& b) {
    int fd = ::open(path.c_str(), O_RDWR);
    EXPECT_EQ(::pwrite(fd, b.data(), b.size(), off), ssize_t(b.size())) << off;
    ::close(fd);
  }
  uint64_t file_size() {
    struct stat st;
    EXPECT_EQ(::stat(path.c_str(), &st), 0);
    return st.st_size;
  }
  void format(uint64_t size, unsigned shards = 1, int want = 0) {
    run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, size, opts, shards), want); });
  }
  // Writes `what` to an object of the shard, and closes the store.
  void write(const std::string& what, unsigned shard = 0) {
    run([&]() -> rt::Task<void> {
      std::string err;
      auto s = co_await Store::open(path, opts, &err, shard);
      EXPECT_TRUE(s) << err;
      if (!s) co_return;
      Txn t;
      if (!s->collection_exists(pg_coll(0))) t.create_collection(pg_coll(0), 0);  // (repair removes strays)
      t.write(obj("o"), 0, bl(what));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->close();
    });
  }
  // What it reads back, or "!" and why the store does not open. *said: what
  // the mount wrote to stderr.
  std::string read(unsigned shard = 0, std::string* said = nullptr) {
    std::string got;
    ::testing::internal::CaptureStderr();
    run([&]() -> rt::Task<void> {
      std::string err;
      auto s = co_await Store::open(path, opts, &err, shard);
      if (!s) {
        got = "!" + err;
        co_return;
      }
      got = co_await read_all(*s, obj("o"));
      co_await s->close();
    });
    const std::string e = ::testing::internal::GetCapturedStderr();
    if (said) *said = e;
    return got;
  }
  Store::FsckReport fsck(bool repair, unsigned shard = 0) {
    Store::FsckReport r;
    ::testing::internal::CaptureStderr();
    run([&]() -> rt::Task<void> {
      std::string err;
      auto s = co_await Store::open(path, opts, &err, shard);
      EXPECT_TRUE(s) << err;
      if (!s) co_return;
      r = co_await s->fsck(true, repair);
      co_await s->close();
    });
    ::testing::internal::GetCapturedStderr();
    return r;
  }
  // Damages a copy, so that it still shows whose it is.
  void hurt(uint64_t at) {
    std::string b = raw(at);
    b[33] ^= 1;
    put(at, b);
  }
  int restore(std::vector<std::string>* done, const std::string& save = "", std::string* why = nullptr) {
    std::string err;
    const int r = Store::restore_first(path, save, done, &err);
    EXPECT_EQ(err.empty(), r == 0) << err;
    if (why) *why = err;
    return r;
  }
  int shard_count(unsigned* n) {
    std::string err;
    *n = 0;
    return Store::shards(path, n, &err);
  }
};

// Any one or two of the three copies damaged, in several ways: the store
// opens, says so, and fsck with repair (only) writes them again.
TEST_F(StoreCopiesTest, AnyGoodSuperblockWillDo) {
  constexpr uint64_t kSize = 64 << 20;
  format(kSize);
  write("data");
  const auto at = places(0, kSize);
  const std::string good = raw(0);
  for (uint64_t a : at) EXPECT_TRUE(raw(a) == good) << a;
  std::string said;
  EXPECT_EQ(read(0, &said), "data");
  EXPECT_EQ(said, "");
  std::string flipped = good, torn = good;
  flipped[33] ^= 1;
  std::fill(torn.begin() + 32, torn.end(), 'T');
  const std::string zero(kB, '\0'), ones(kB, '\xff');
  for (const std::string& bad : {zero, ones, flipped, torn})
    for (unsigned which = 1; which < 7; ++which) {
      if (which & 1 && (bad == zero || bad == ones)) continue;  // RestoreWritesTheFirstBlocks
      SCOPED_TRACE(which);
      const uint64_t n = std::popcount(which);
      for (unsigned i = 0; i < 3; ++i)
        if (which >> i & 1) put(at[i], bad);
      EXPECT_EQ(read(0, &said), "data");
      for (unsigned i = 0; i < 3; ++i)
        EXPECT_EQ(said.find("superblock at " + std::to_string(at[i]) + " ") != std::string::npos, which >> i & 1)
            << said;
      auto r = fsck(false);
      EXPECT_EQ(r.bad_copies, n);
      EXPECT_EQ(r.errors - r.orphans, n);
      EXPECT_EQ(r.repaired, 0u);
      for (unsigned i = 0; i < 3; ++i) EXPECT_TRUE(raw(at[i]) == (which >> i & 1 ? bad : good));
      r = fsck(true);
      EXPECT_EQ(r.bad_copies, n);
      EXPECT_EQ(r.repaired, n);
      for (uint64_t a : at) EXPECT_TRUE(raw(a) == good) << a;
      r = fsck(false);
      EXPECT_EQ(r.bad_copies, 0u);
      EXPECT_EQ(read(0, &said), "data");
      EXPECT_EQ(said, "");
    }
  for (int byte : {8, 16, 23}) {  // in the magic number and the id: it does not show whose it is
    std::string b = good;
    b[byte] ^= 1;
    put(0, b);
    const std::string why = read();
    EXPECT_NE(why.find("no nvosd store here: copies"), std::string::npos) << why;
    EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;
    // Advice to restore only where that works: not beside our magic number.
    std::vector<std::string> done;
    EXPECT_EQ(why.find("PATH restore") != std::string::npos, byte == 8) << why;
    EXPECT_LT(restore(&done), 0);
    EXPECT_TRUE(raw(0) == b);
    const std::string save = path + ".saved";
    EXPECT_EQ(restore(&done, save) == 0, byte == 8);
    EXPECT_TRUE(raw(0) == (byte == 8 ? good : b));
    ::unlink(save.c_str());
  }
  put(0, good);
  for (uint64_t a : at) put(a, flipped);  // all three
  EXPECT_NE(read().find("no nvosd store here: the superblock is damaged"), std::string::npos);
}

// The shard table, and each shard's own superblock.
TEST_F(StoreCopiesTest, AnyGoodShardTableWillDo) {
  constexpr uint64_t kSize = 130 << 20, kRegion = 64 << 20;
  constexpr unsigned kShards = 2;
  format(kSize, kShards);
  for (unsigned i = 0; i < kShards; ++i) write("shard " + std::to_string(i), i);
  std::vector<std::vector<uint64_t>> sets{places(0, kSize)};
  for (unsigned i = 0; i < kShards; ++i) sets.push_back(places(kMiB + i * kRegion, kRegion));
  for (size_t k = 0; k < sets.size(); ++k) {
    const std::string good = raw(sets[k][0]);
    for (uint64_t a : sets[k]) EXPECT_TRUE(raw(a) == good) << a;
    for (unsigned which = 1; which < 7; ++which) {
      SCOPED_TRACE(std::to_string(k) + " " + std::to_string(which));
      const uint64_t n = std::popcount(which);
      for (unsigned i = 0; i < 3; ++i)
        if (which >> i & 1) hurt(sets[k][i]);
      unsigned shards;
      EXPECT_EQ(shard_count(&shards), 0);
      EXPECT_EQ(shards, kShards);
      const unsigned owner = k ? k - 1 : 0;  // shard 0 looks after the table
      for (unsigned i = 0; i < kShards; ++i) {
        std::string said;
        EXPECT_EQ(read(i, &said), "shard " + std::to_string(i));
        EXPECT_EQ(said.find(k ? "superblock at" : "shard table at") != std::string::npos, i == owner) << said;
        EXPECT_EQ(fsck(true, i).repaired, i == owner ? n : 0);
      }
      for (uint64_t a : sets[k]) EXPECT_TRUE(raw(a) == good) << a;
    }
    for (uint64_t a : sets[k]) hurt(a);  // all three: refused
    if (k == 0) {
      EXPECT_EQ(read(0).substr(0, 1), "!");
    } else {
      EXPECT_EQ(read(k - 1).substr(0, 1), "!");
      EXPECT_EQ(read(2 - k), "shard " + std::to_string(2 - k));  // the other one opens
    }
    for (uint64_t a : sets[k]) put(a, good);
  }
}

// Copies that differ, all good in themselves: the first one counts. Without
// it, one whose store is there.
TEST_F(StoreCopiesTest, CopiesThatDiffer) {
  constexpr uint64_t kSize = 64 << 20;
  const auto at = places(0, kSize);
  const std::string zero(kB, '\0');
  format(kSize);
  const std::string old = raw(0);
  format(kSize);
  write("new");
  const std::string now = raw(0);
  ASSERT_FALSE(old == now);
  put(at[1], old);
  put(at[2], old);
  std::string said;
  EXPECT_EQ(read(0, &said), "new");
  EXPECT_NE(said.find("superblock at " + std::to_string(at[1]) + " "), std::string::npos) << said;
  for (uint64_t gone : {at[1], at[2]}) {  // the first is gone, and one of the others is another store's
    put(at[0], now);
    hurt(at[0]);
    put(at[1], now);
    put(at[2], now);
    put(gone, old);
    EXPECT_EQ(read(), "new");
    EXPECT_EQ(fsck(true).repaired, 2u);
    for (uint64_t a : at) EXPECT_TRUE(raw(a) == now) << a;
  }
  hurt(at[0]);  // only another store's are left
  put(at[1], old);
  put(at[2], old);
  EXPECT_EQ(read().substr(0, 1), "!");
  std::vector<std::string> done;
  EXPECT_LT(restore(&done), 0);
  put(at[0], zero);
  EXPECT_LT(restore(&done), 0);
  // The first one says there is a store, whose data is not there: no other
  // is tried.
  put(at[0], old);
  put(at[1], now);
  put(at[2], now);
  EXPECT_EQ(read().substr(0, 1), "!");

  // The same for shards: a table of another mkfs, and a shard's superblock.
  constexpr uint64_t kSharded = 130 << 20, kRegion = 64 << 20;
  format(kSharded, 2);
  const std::string old_table = raw(0), old_sb = raw(kMiB);
  format(kSharded, 2);
  write("one", 1);
  const auto t = places(0, kSharded), sb = places(kMiB + kRegion, kRegion);
  hurt(t[0]);
  put(t[1], old_table);
  put(sb[1], old_sb);
  EXPECT_EQ(read(1), "one");
  EXPECT_EQ(fsck(true, 0).repaired, 2u);
  EXPECT_EQ(fsck(true, 1).repaired, 1u);
  put(sb[0], old_sb);  // good, and another store's: it is not passed over
  EXPECT_EQ(read(1).substr(0, 1), "!");
  EXPECT_LT(restore(&done), 0);
  EXPECT_EQ(read(0), "<-2>");
  EXPECT_TRUE(raw(t[0]) == raw(t[2]) && raw(t[1]) == raw(t[2]));
}

// mkfs leaves nothing of the store before it, whatever the sizes and the
// numbers of shards: with its own copies gone, there is no store.
TEST_F(StoreCopiesTest, MkfsLeavesNoStaleCopy) {
  const std::string zero(kB, '\0');
  struct Shape {
    uint64_t mib;
    unsigned shards;
  };
  const std::vector<Shape> shapes{{32, 1}, {128, 1}, {64, 2}, {130, 4}};
  for (auto& a : shapes)
    for (auto& b : shapes) {
      SCOPED_TRACE(std::to_string(a.mib) + "/" + std::to_string(a.shards) + " then " + std::to_string(b.mib) +
                   "/" + std::to_string(b.shards));
      ASSERT_EQ(::truncate(path.c_str(), 0), 0);
      format(a.mib * kMiB, a.shards);
      write("old");
      format(b.mib * kMiB, b.shards);
      EXPECT_EQ(read(), "<-2>");  // a new store, empty
      // The first is damaged: the new store still, or none, never the old.
      hurt(0);
      EXPECT_EQ(read(), "<-2>");
      std::vector<std::string> done;
      put(0, zero);
      EXPECT_EQ(restore(&done), 0);
      EXPECT_EQ(read(), "<-2>");
      for (uint64_t p : places(0, b.mib * kMiB)) put(p, zero);
      EXPECT_EQ(read().substr(0, 1), "!");
      EXPECT_LT(restore(&done), 0);
      // At the end of the file, and where the old store ended.
      for (uint64_t end : {file_size(), a.mib * kMiB}) {
        if (end > file_size()) continue;
        ASSERT_EQ(::truncate(path.c_str(), end), 0);
        EXPECT_EQ(read().substr(0, 1), "!");
        EXPECT_LT(restore(&done), 0);
      }
    }
  // The old store's last copy, where no copy of the new one goes, is cleared
  // too. First: the device grew before the new mkfs, and shrinks again after
  // it. Then: the new store is smaller, and the old one's other copies were
  // damaged, so only the end of the device tells of it.
  for (auto [was, now] : {std::pair<uint64_t, uint64_t>{32, 128}, {128, 32}}) {
    SCOPED_TRACE(was);
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    format(was * kMiB, 2);
    write("old", 1);
    EXPECT_FALSE(raw(was * kMiB - kB) == zero);
    if (was > now)
      for (uint64_t p : {uint64_t(0), kMiB - kB}) put(p, zero);
    ASSERT_EQ(::truncate(path.c_str(), std::max(was, now) * kMiB), 0);
    format(now * kMiB);
    EXPECT_TRUE(raw(was * kMiB - kB) == zero);
  }
}

// The device or file is not the store's size (any more): the copy near the
// start is found, and all are where the superblock says.
TEST_F(StoreCopiesTest, DeviceLargerThanTheStore) {
  constexpr uint64_t kSize = 64 << 20;
  const std::string zero(kB, '\0');
  for (unsigned shards : {1, 2}) {
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    format(kSize, shards);
    write("data");
    ASSERT_EQ(::truncate(path.c_str(), 2 * kSize + 100), 0);  // (and not whole blocks)
    hurt(0);
    EXPECT_EQ(read(), "data");
    EXPECT_EQ(fsck(true).repaired, 1u);
    EXPECT_TRUE(raw(0) == raw(kSize - kB));
    EXPECT_TRUE(raw(2 * kSize - kB) == zero);
    // mkfs of a part of the file leaves the rest of it alone.
    put(kSize, std::string(kB, 'k'));
    put(2 * kSize - kB, std::string(kB, 'k'));
    format(kSize, shards);
    EXPECT_TRUE(raw(kSize) == std::string(kB, 'k'));
    EXPECT_TRUE(raw(2 * kSize - kB) == std::string(kB, 'k'));
  }
}

// No store: refused, and nothing is written.
TEST_F(StoreCopiesTest, NoStoreIsRefused) {
  std::mt19937_64 rng(7);
  std::string noise(4 * kMiB, '\0');
  for (auto& c : noise) c = char(rng());
  for (const std::string& what : {std::string(4 * kMiB, '\0'), std::string(4 * kMiB, '\xff'), noise,
                                  std::string(kB, '\0'), std::string(kB, 'x'), std::string(kMiB, '\0'),
                                  std::string(100, 'x'), std::string()}) {
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    put(0, what);
    EXPECT_EQ(read().substr(0, 1), "!") << what.size();
    EXPECT_EQ(file_size(), what.size());
    EXPECT_TRUE(raw(0, what.size()) == what);
  }
}

// Something else has taken the device since: the copies left of the store do
// not make it one, and nothing is written over what is there now.
TEST_F(StoreCopiesTest, AnotherFormatOverAStoreIsRefused) {
  constexpr uint64_t kSize = 64 << 20;
  struct Magic {
    uint64_t at;
    std::string what;
  };
  for (unsigned shards : {1, 2})
    for (auto& m : {Magic{0, "bluestore block device\n"}, Magic{0, "XFSB"}, Magic{0, "LUKS\xba\xbe"},
                    Magic{0x200, "LABELONE"}, Magic{0x200, "EFI PART"}, Magic{0x1fe, "\x55\xaa"},
                    Magic{0x438, "\x53\xef"}}) {
      SCOPED_TRACE(m.what);
      format(kSize, shards);
      std::string b(kB, '\0');
      b.replace(m.at, m.what.size(), m.what);
      put(0, b);
      const std::string before = raw(0, kSize);
      const auto why = read();
      EXPECT_NE(why.find("no nvosd store here"), std::string::npos) << why;
      EXPECT_NE(why.find("the device holds"), std::string::npos) << why;
      EXPECT_EQ(why.find("restore"), std::string::npos) << why;  // it would be refused
      EXPECT_TRUE(raw(0, kSize) == before);
    }
}

// nvosd-store PATH stats: a line for each shard, and the same when asked again.
TEST_F(StoreCopiesTest, ToolTellsTheSizes) {
  for (unsigned shards : {1, 2}) {
    format(64 << 20, shards);
    auto lines = [&](const std::string& args, int want) {
      std::vector<std::string> v;
      FILE* f = popen((NVOSD_STORE_TOOL " " + path + " " + args + " 2>/dev/null").c_str(), "r");
      char buf[512];
      while (std::fgets(buf, sizeof(buf), f)) v.push_back(buf);
      const int st = pclose(f);
      EXPECT_EQ(WIFEXITED(st) ? WEXITSTATUS(st) : -1, want) << args;
      return v;
    };
    auto sizes = [&] {
      std::array<unsigned long long, 4> n{};
      const auto v = lines("stats", 0);
      EXPECT_EQ(v.size(), shards);
      if (!v.empty())
        EXPECT_EQ(std::sscanf(v[0].c_str(), "shard 0: objects %llu data %llu of %llu index %llu", &n[0], &n[1], &n[2], &n[3]), 4) << v[0];
      return n;
    };
    const auto empty = sizes();
    EXPECT_EQ(empty[0], 0u);
    EXPECT_EQ(empty[1], 0u);
    write("data");
    const auto one = sizes();
    EXPECT_EQ(one[0], 1u);
    EXPECT_GE(one[1], 4096u);
    EXPECT_GE(one[2], one[1]);
    EXPECT_GE(one[3], 4096u);
    EXPECT_EQ(one, sizes());
  }
}

// It opens the store. Wrong arguments are refused before that, a store in use or damaged is left as it is,
// and one of an older format is converted.
TEST_F(StoreCopiesTest, ToolTellsTheSizesOfOthers) {
  auto stats = [&](const std::string& more = "") {
    std::string said;
    FILE* f = popen((NVOSD_STORE_TOOL " " + path + " stats" + more + " 2>&1").c_str(), "r");
    char buf[512];
    while (std::fgets(buf, sizeof(buf), f)) said += buf;
    const int st = pclose(f);
    return std::to_string(WIFEXITED(st) ? WEXITSTATUS(st) : -1) + " " + said;
  };
  auto all = [&] { return raw(0, file_size()); };
  format(64 << 20);
  write("data");
  run([&]() -> rt::Task<void> {  // in use
    auto s = co_await open();
    const std::string before = all(), got = stats();
    EXPECT_TRUE(got.starts_with("1 ")) << got;
    EXPECT_NE(got.find("in use"), std::string::npos) << got;
    EXPECT_TRUE(all() == before);
    co_await s->close();
  });
  EXPECT_TRUE(stats().starts_with("0 shard 0: objects 1 "));
  put(0, std::string(kB, 'x'));  // damaged
  const std::string damaged = all(), got = stats();
  EXPECT_TRUE(got.starts_with("1 ")) << got;
  EXPECT_EQ(got.find("shard 0:"), std::string::npos) << got;
  EXPECT_TRUE(all() == damaged);

  ::unlink(path.c_str());
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v7.img.xz > " + path).c_str()), 0);
  const std::string old = all();
  EXPECT_TRUE(stats(" more").starts_with("2 usage"));
  EXPECT_TRUE(all() == old);
  const std::string first = stats();
  EXPECT_TRUE(first.starts_with("0 shard 0: objects ")) << first;
  EXPECT_FALSE(all() == old);
  EXPECT_EQ(stats(), first);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().replayed_records, 0u);  // the tool's checkpoint has them
    auto r = co_await s->fsck(true);
    EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
    co_await s->close();
  });
}

// nvosd-store PATH fsck [deep] [repair]
TEST_F(StoreCopiesTest, ToolRepairsThem) {
  auto tool = [&](const std::string& args) {
    const int st = system((NVOSD_STORE_TOOL " " + path + " " + args + " > /dev/null 2>&1").c_str());
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
  };
  for (unsigned shards : {1, 2}) {
    constexpr uint64_t kSize = 64 << 20;
    format(kSize, shards);
    write("data");
    run([&]() -> rt::Task<void> {  // in no collection, as the OSD's maps are: no error, and kept
      auto s = co_await open();
      Txn t;
      t.write(obj("maps", -1), 0, bl("the OSD's maps"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->close();
    });
    const std::string good = raw(0);
    EXPECT_EQ(tool("fsck"), 0);
    put(0, std::string(kB, '\0'));
    EXPECT_EQ(tool("fsck repair"), 1);  // it does not open
    EXPECT_EQ(tool("restore one two"), 2);
    EXPECT_EQ(tool("restore ''"), 2);
    EXPECT_EQ(tool("restore"), 0);
    EXPECT_TRUE(raw(0) == good);
    EXPECT_EQ(tool("restore"), 0);  // nothing to do
    put(0, std::string(kB, 'x'));
    EXPECT_EQ(tool("restore"), 1);  // it would replace data
    EXPECT_EQ(tool("restore " + path + ".saved"), 0);
    EXPECT_TRUE(raw(0) == good);
    // The undo of the help text.
    EXPECT_EQ(system(("dd status=none bs=4096 conv=notrunc,sparse if=" + path + ".saved of=" + path).c_str()), 0);
    EXPECT_TRUE(raw(0) == std::string(kB, 'x'));
    EXPECT_NE(raw(kMiB), std::string(kB, '\0'));  // (nothing else is touched)
    ::unlink((path + ".saved").c_str());
    EXPECT_EQ(tool("restore " + path + ".saved"), 0);
    ::unlink((path + ".saved").c_str());
    hurt(0);
    EXPECT_EQ(tool("fsck repare"), 2);
    EXPECT_EQ(tool("fsck"), 1);
    EXPECT_EQ(tool("fsck deep"), 1);
    EXPECT_FALSE(raw(0) == good);
    EXPECT_EQ(tool("fsck repair deep"), 0);
    EXPECT_TRUE(raw(0) == good);
    EXPECT_EQ(tool("fsck deep"), 0);
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_EQ(co_await read_all(*s, obj("maps", -1)), "the OSD's maps");
      co_await s->close();
    });
    for (uint64_t a : places(0, kSize)) put(a, std::string(kB, '\0'));
    EXPECT_EQ(tool("fsck repair"), 1);
    EXPECT_EQ(tool("restore"), 1);
  }
}

// A copy that cannot be read is as a damaged one; one that cannot be written
// again is not counted as repaired, and the store goes on.
TEST_F(StoreCopiesTest, CopyThatCannotBeReadOrWritten) {
  constexpr uint64_t kSize = 64 << 20;
  format(kSize);
  write("data");
  const std::string good = raw(0);
  ASSERT_EQ(::truncate(path.c_str(), kSize - kB), 0);  // the last block is not there
  std::string said;
  EXPECT_EQ(read(0, &said), "data");
  EXPECT_NE(said.find("superblock at " + std::to_string(kSize - kB) + " cannot be read"), std::string::npos) << said;

  ::signal(SIGXFSZ, SIG_IGN);
  struct rlimit was, low;
  ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &was), 0);
  low = was;
  low.rlim_cur = kSize - kB;  // nor can it be written
  ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &low), 0);
  auto r = fsck(true);
  EXPECT_EQ(::setrlimit(RLIMIT_FSIZE, &was), 0);
  ::signal(SIGXFSZ, SIG_DFL);
  EXPECT_EQ(r.bad_copies, 1u);
  EXPECT_EQ(r.repaired, 0u);
  EXPECT_NE(r.problems.at(0).find("cannot be written"), std::string::npos) << r.problems[0];
  EXPECT_EQ(file_size(), kSize - kB);
  EXPECT_EQ(read(), "data");

  EXPECT_EQ(fsck(true).repaired, 1u);
  EXPECT_TRUE(raw(kSize - kB) == good);
  EXPECT_EQ(fsck(false).bad_copies, 0u);
}

// Nothing the store does reaches the copies, also when it is full.
TEST_F(StoreCopiesTest, NothingElseIsWrittenThere) {
  for (unsigned shards : {1, 2}) {
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    constexpr uint64_t kSize = 34 << 20;
    const uint64_t region = shards == 1 ? kSize : 16 << 20;
    format(kSize, shards);
    std::vector<std::vector<uint64_t>> sets{places(0, kSize)};
    for (unsigned i = 0; shards > 1 && i < shards; ++i) sets.push_back(places(kMiB + i * region, region));
    std::vector<std::string> good;
    for (auto& v : sets) good.push_back(raw(v[0]));
    // Where the superblocks say things are. (A full store keeps some blocks
    // back, so writing does not show that the last one is not its own.)
    for (size_t k = shards > 1; k < sets.size(); ++k) {
      uint64_t f[10];  // magic, id, size, slot A, slot B, their size, log, its size, data, its size
      std::memcpy(f, good[k].data() + 8, sizeof f);
      EXPECT_EQ(f[2], region);
      EXPECT_EQ(f[3], kMiB);
      EXPECT_EQ(f[4], f[3] + f[5]);
      EXPECT_EQ(f[6], f[4] + f[5]);
      EXPECT_EQ(f[8], f[6] + f[7]);
      EXPECT_EQ(f[8] + f[9], region - kB);
    }
    run([&]() -> rt::Task<void> {
      for (unsigned i = 0; i < shards; ++i) {
        std::string err;
        auto s = co_await Store::open(path, opts, &err, i);
        EXPECT_TRUE(s) << err;
        if (!s) co_return;
        int rc = 0;
        for (uint64_t size : {256 << 10, 4 << 10})  // to the last block
          for (int k = 0; rc == 0 || (rc == -ENOSPC && k == 0); ++k) {
            Txn t;
            t.write(obj(std::to_string(size) + "." + std::to_string(k)), 0, bl(std::string(size, 'd')));
            rc = co_await s->commit(std::move(t));
          }
        EXPECT_EQ(rc, -ENOSPC);
        co_await s->checkpoint();
        co_await s->checkpoint();  // both slots
        co_await fsck_clean(*s);
        co_await s->close();
      }
    });
    for (size_t k = 0; k < sets.size(); ++k)
      for (uint64_t a : sets[k]) EXPECT_TRUE(raw(a) == good[k]) << a;
  }
}

// The smallest device mkfs takes works; one block less is refused, and the
// store that was there is left as it was. So are sizes that make no sense.
TEST_F(StoreCopiesTest, SmallestDevice) {
  opts.log_size = 1 << 20;
  // 1 MiB with the first two copies, two slots of 17 blocks, the log, 16 blocks and the last copy.
  for (unsigned shards : {1u, 2u}) {
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    uint64_t size = 0;
    run([&]() -> rt::Task<void> {
      for (uint64_t s = 0; size == 0 && s < 64 * kMiB; s += kB)
        if (int rc = co_await Store::mkfs(path, s, opts, shards); rc == 0) size = s;
        else {
          EXPECT_EQ(rc, -ENOSPC);
          EXPECT_EQ(file_size(), 0u);
          if (rc != -ENOSPC) co_return;
        }
    });
    ASSERT_GT(size, 0u);
    if (shards == 1) EXPECT_LE(size, 3 * kMiB);
    for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(read(i), "<-2>");  // (too small to write much to)
    const std::string before = raw(0, size);
    format(size - kB, shards, -ENOSPC);
    EXPECT_TRUE(raw(0, size) == before);
    hurt(0);
    EXPECT_EQ(read(shards - 1), "<-2>");
    EXPECT_EQ(fsck(true).bad_copies, 1u);
    EXPECT_TRUE(raw(0, kB) == before.substr(0, kB));
    format(size, 100000, -ENOSPC);
    opts.log_size = UINT64_MAX;
    format(size, 1, -ENOSPC);
    opts.log_size = 1 << 20;
    EXPECT_EQ(read(shards - 1), "<-2>");
  }
}

// A crash while the copies are written leaves any of them, whole or torn: the
// new store, if the first shows that it is one and any is whole, or none.
TEST_F(StoreCopiesTest, CrashBetweenTheCopies) {
  constexpr uint64_t kSize = 32 << 20;
  for (unsigned shards : {1, 2}) {
    format(kSize, shards);
    const std::string good = raw(0), zero(kB, '\0');
    const auto at = places(0, kSize);
    for (int k = 0; k < 27; ++k) {  // each: whole, torn in the middle, not written
      SCOPED_TRACE(k);
      bool any = false;
      for (int i = 0, d = k; i < 3; ++i, d /= 3) {
        put(at[i], d % 3 == 0 ? good : d % 3 == 1 ? good.substr(0, 34) + std::string(kB - 34, '\0') : zero);
        any |= d % 3 == 0;
      }
      any &= k % 3 != 2;
      const auto got = read();
      EXPECT_EQ(got.substr(0, any ? 4 : 1), any ? "<-2>" : "!") << got;
    }
  }
}

// mkfs over a store killed at any moment: the old store whole (it had not
// begun), none, or the new one; never the old one with parts missing.
TEST_F(StoreCopiesTest, MkfsKilled) {
  constexpr uint64_t kSize = 64 << 20;
  int old = 0, none = 0, fresh = 0;
  std::chrono::duration<double> took[2];
  for (int round = 0; round < 40; ++round) {
    const unsigned shards = 1 + round % 2;
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    format(kSize, 1);
    write("old");
    if (round < 2) {  // how long it takes
      const auto t0 = std::chrono::steady_clock::now();
      format(kSize, shards);
      took[shards - 1] = std::chrono::steady_clock::now() - t0;
      continue;
    }
    pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      run([&]() -> rt::Task<void> { co_await Store::mkfs(path, kSize, opts, shards); });
      ::_exit(0);
    }
    std::this_thread::sleep_for(took[shards - 1] * (round * round * 1.5 / 1600));
    ::kill(pid, SIGKILL);
    int st;
    ::waitpid(pid, &st, 0);
    const auto got = read();
    if (got == "old") ++old;
    else if (got == "<-2>") ++fresh;
    else if (got.find("no nvosd store here") != std::string::npos) ++none;
    else ADD_FAILURE() << got;
  }
  EXPECT_EQ(old + none + fresh, 38);
  std::cout << "old " << old << ", none " << none << ", new " << fresh << "\n";
}

// A store of an older build has one copy, and uses the places of the others:
// opened, filled, and checked with repair, it stays whole and gets none.
// tests/data/make_v8_store.cc made the last two.
TEST_F(StoreCopiesTest, OlderStoresHaveNoCopies) {
  struct Old {
    std::string name;
    unsigned shards;
  };
  for (auto& o : {Old{"store-v1", 1}, Old{"store-v4", 1}, Old{"store-v5", 1}, Old{"store-v6", 1}, Old{"store-v7", 1},
                  Old{"store-v8", 1}, Old{"store-v8-shards", 2}}) {
    SCOPED_TRACE(o.name);
    ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/" + o.name + ".img.xz > " + path).c_str()), 0);
    const std::string first = raw(0), gap = raw(kB, kMiB - kB), end = raw(file_size() - kB);
    unsigned n;
    EXPECT_EQ(shard_count(&n), 0);
    ASSERT_EQ(n, o.shards);
    if (o.name.starts_with("store-v8"))
      for (unsigned i = 0; i < n; ++i) {
        std::string said;
        EXPECT_EQ(read(i, &said), "shard " + std::to_string(i));
        EXPECT_EQ(said, "");
      }
    for (unsigned i = 0; i < n; ++i) {
      run([&]() -> rt::Task<void> {
        std::string err;
        auto s = co_await Store::open(path, opts, &err, i);
        EXPECT_TRUE(s) << err;
        if (!s) co_return;
        if (!s->collection_exists(pg_coll(0)) && s->keeps_collections()) {
          Txn t;
          t.create_collection(pg_coll(0), 0);
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        for (int k = 0, rc = 0; rc == 0; ++k) {  // full, to the last block
          Txn t;
          t.write(obj("fill" + std::to_string(k)), 0, bl(std::string(64 << 10, 'f')));
          rc = co_await s->commit(std::move(t));
        }
        for (int k = 0, rc = 0; rc == 0; ++k) {
          Txn t;
          t.write(obj("small" + std::to_string(k)), 0, bl(std::string(4096, 'f')));
          rc = co_await s->commit(std::move(t));
        }
        co_await s->close();
      });
      auto r = fsck(true, i);
      EXPECT_EQ(r.copies, 1u);
      EXPECT_EQ(r.bad_copies, 0u);
      EXPECT_EQ(r.errors, r.orphans);
      r = fsck(true, i);  // what repair wrote harmed nothing
      EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
    }
    EXPECT_TRUE(raw(0) == first);
    if (n > 1) EXPECT_TRUE(raw(kB, kMiB - kB) == gap);
    if (n > 1) EXPECT_TRUE(raw(file_size() - kB) == end);
    put(0, std::string(kB, '\0'));
    EXPECT_NE(read().find("no nvosd store here"), std::string::npos);
  }
}

// What an older build's mkfs, mount and commit write to a device: the blocks
// of its image (tests/data) that are not zero, and those it clears. The rest
// of the device stays as it was.
// After it over a store with copies: they are never taken for the older store's,
// and nothing is written when its first block is damaged.
TEST_F(StoreCopiesTest, OlderMkfsOverAStoreWithCopies) {
  const std::string zero(kB, '\0');
  for (std::string name : {"store-v8", "store-v8-shards"})
    for (unsigned shards : {1, 2}) {
      SCOPED_TRACE(name + " over " + std::to_string(shards));
      const unsigned old_shards = name == "store-v8" ? 1 : 2;
      ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/" + name + ".img.xz > " + path).c_str()), 0);
      const uint64_t size = file_size();
      const std::string old = raw(0, size);
      format(size, shards);
      for (unsigned i = 0; i < shards; ++i) write("STALE", i);
      std::set<uint64_t> cleared;  // the older slots' bitmaps, empty
      for (unsigned i = 0; i < old_shards; ++i) {
        uint64_t base = 0, f[6];  // magic, id, size, slot A, slot B, their size
        if (old_shards > 1) {
          uint64_t region;
          std::memcpy(&region, old.data() + 12, 8);
          base = kMiB + i * region;
        }
        std::memcpy(f, old.data() + base + 8, sizeof f);
        for (int k : {3, 4}) cleared.insert({base + f[k], base + f[k] + f[5] - kB});
      }
      for (uint64_t a = 0; a < size; a += kB)
        if (const std::string b = old.substr(a, kB); b != zero || cleared.count(a)) put(a, b);
      for (unsigned i = 0; i < old_shards; ++i) {
        std::string said;
        EXPECT_EQ(read(i, &said), "shard " + std::to_string(i));
        EXPECT_EQ(said, "");
        EXPECT_EQ(fsck(true, i).bad_copies, 0u);
      }
      const std::string first = raw(0);
      std::string flipped = first, torn = first;
      flipped[33] ^= 1;
      std::fill(torn.begin() + 32, torn.end(), 'T');
      for (const std::string& bad : {zero, std::string(kB, '\xff'), flipped, torn}) {
        put(0, bad);
        const std::string before = raw(0, size);
        for (unsigned i = 0; i < 2; ++i) EXPECT_EQ(read(i).substr(0, 1), "!");
        std::vector<std::string> done;
        EXPECT_LT(restore(&done), 0);
        EXPECT_TRUE(done.empty());
        EXPECT_TRUE(raw(0, size) == before);
      }
      if (old_shards == 1) continue;
      put(0, first);  // a shard's superblock
      put(kMiB, zero);
      const std::string before = raw(0, size);
      EXPECT_EQ(read(0).substr(0, 1), "!");
      std::vector<std::string> done;
      EXPECT_LT(restore(&done), 0);
      EXPECT_TRUE(raw(0, size) == before);
    }
}

// The device is something else's now, which has marked its first block, or
// only later ones, in a way we may never have heard of. Neither a mount nor
// restore takes the copies left of the store, or writes a byte.
TEST_F(StoreCopiesTest, DeviceInOtherUseIsRefused) {
  constexpr uint64_t kSize = 64 << 20;
  const std::string zero(kB, '\0');
  std::string swap = zero, f2fs = zero, text(kB, 'x'), few = zero;
  swap.replace(0xff6, 10, "SWAPSPACE2");
  f2fs.replace(0x400, 4, "\x10\x20\xf5\xf2");
  few[2000] = 1;  // one byte
  struct Use {
    std::string name;
    std::optional<std::string> first;             // none: left as it was
    std::vector<std::pair<uint64_t, uint64_t>> at;  // and blocks written further in
    bool restores = false;                        // the operator may say it is the store's
  };
  for (unsigned shards : {1, 2})
    for (auto& u : std::vector<Use>{{"swap", swap, {}},
                                    {"f2fs", f2fs, {}},
                                    {"unknown", text, {}, true},
                                    {"a little", few, {}, true},
                                    {"zeros", zero, {}, true},
                                    {"btrfs", zero, {{0x10000, 1}}},
                                    {"zfs", zero, {{0x2000, 60}}},
                                    {"zfs, first block left", {}, {{0x2000, 60}}},
                                    {"bitmap, first block left", {}, {{0x1000, 2}}},
                                    {"the last block of the gap", zero, {{kMiB - 2 * kB, 1}}}}) {
      SCOPED_TRACE(u.name + " " + std::to_string(shards));
      format(kSize, shards);
      for (unsigned i = 0; i < shards; ++i) write("data", i);
      if (u.first) put(0, *u.first);
      for (auto [a, n] : u.at)
        for (uint64_t k = 0; k < n; ++k) put(a + k * kB, std::string(kB, 'u'));
      const std::string before = raw(0, kSize);
      for (unsigned i = 0; i < shards; ++i) {
        const std::string why = read(i);
        EXPECT_NE(why.find(u.first ? "no nvosd store here" : "something has written to"), std::string::npos) << why;
        EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;  // it would destroy the store
      }
      EXPECT_TRUE(raw(0, kSize) == before);
      std::vector<std::string> done;
      if (u.restores) {
        EXPECT_NE(read().find("nvosd-store PATH restore"), std::string::npos);
        const std::string save = path + ".saved";
        const bool empty = *u.first == zero;
        if (!empty) {  // not without a file for what was there
          EXPECT_LT(restore(&done), 0);
          EXPECT_TRUE(done.empty());
          EXPECT_TRUE(raw(0, kSize) == before);
        }
        EXPECT_EQ(restore(&done, empty ? "" : save), 0);
        EXPECT_EQ(done.size(), empty ? 1u : 2u);
        std::string was(kB, '\0');
        int fd = ::open(save.c_str(), O_RDONLY);
        EXPECT_EQ(fd < 0, empty);
        if (fd >= 0) {
          EXPECT_EQ(::pread(fd, was.data(), kB, 0), ssize_t(kB));
          ::close(fd);
          ::unlink(save.c_str());
        }
        EXPECT_TRUE(was == *u.first);
        for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(read(i), "data");
      } else {
        EXPECT_LT(restore(&done), 0);
        EXPECT_TRUE(done.empty());
        EXPECT_TRUE(raw(0, kSize) == before);
      }
    }
  // The same in a shard's region, the table being good: its first MiB.
  for (auto& [first, gap] : std::vector<std::pair<std::string, bool>>{{swap, false}, {zero, true}, {zero, false}}) {
    format(kSize, 2);
    for (unsigned i = 0; i < 2; ++i) write("data", i);
    const std::string table = raw(0);
    uint64_t region;
    std::memcpy(&region, table.data() + 12, 8);
    const uint64_t base = kMiB + region;
    put(base, first);
    if (gap) put(base + 0x10000, text);
    const std::string before = raw(0, kSize);
    EXPECT_EQ(read(1).substr(0, 1), "!");
    EXPECT_TRUE(raw(0, kSize) == before);
    std::vector<std::string> done;
    const bool ok = first == zero && !gap;
    EXPECT_EQ(restore(&done) == 0, ok);
    if (ok) EXPECT_EQ(read(1), "data");
    else EXPECT_TRUE(raw(0, kSize) == before);
    EXPECT_EQ(read(0), "data");
  }
  auto refused = [&](const std::string& what, unsigned shard) {
    SCOPED_TRACE(what);
    const std::string before = raw(0, kSize);
    EXPECT_EQ(read(shard).substr(0, 1), "!");
    std::vector<std::string> done;
    EXPECT_LT(restore(&done), 0);
    EXPECT_TRUE(raw(0, kSize) == before);
  };
  // Our superblock is whole, and behind it is a partition table (sfdisk keeps
  // the first 446 bytes), of the device or in a shard's region.
  for (unsigned shards : {1, 2})
    for (uint64_t base : {uint64_t(0), kMiB}) {
      if (base && shards == 1) continue;
      for (auto& [at, magic] : std::vector<std::pair<uint64_t, std::string>>{{0x1fe, "\x55\xaa"}, {0x200, "EFI PART"}}) {
        format(kSize, shards);
        std::string b = raw(base);
        b.replace(at, magic.size(), magic);
        put(base, b);
        refused(magic, 0);
      }
    }
  // All first blocks are good; more than one block of a shard's gap is not.
  format(kSize, 2);
  for (uint64_t k : {1, 2}) put(kMiB + k * kB, text);
  refused("a shard's gap", 0);
  // The first block is plainly the store's, damaged, but a checkpoint is gone.
  format(kSize);
  write("data");
  hurt(0);
  put(kMiB, text);
  refused("a checkpoint", 0);
  // The first block is another store's, damaged; all else is as this one left it.
  format(kSize);
  const std::string other = raw(0);
  format(kSize);
  write("data");
  put(0, other);
  hurt(0);
  refused("another store's", 0);
  // One bad block in the gap, which nothing reads: a good store still opens.
  for (unsigned shards : {1, 2}) {
    format(kSize, shards);
    write("data");
    put(0x8000, text);
    EXPECT_EQ(read(), "data");
    put(0, zero);
    EXPECT_EQ(read().substr(0, 1), "!");
  }
}

// The first block is good, and blocks in the empty part, which nothing reads,
// are not: of the device, or of a shard's region.
TEST_F(StoreCopiesTest, BadUnusedBlocksDoNotLoseAGoodStore) {
  constexpr uint64_t kSize = 64 << 20;
  const std::string save = path + ".saved", x(kB, 'x'), y(kB, 'y'), zero(kB, '\0');
  struct Case {
    unsigned shards;
    uint64_t base;
  };
  for (auto [shards, base] : {Case{1, 0}, Case{2, 0}, Case{2, kMiB}}) {
    SCOPED_TRACE(std::to_string(shards) + " " + std::to_string(base));
    format(kSize, shards);
    for (unsigned i = 0; i < shards; ++i) write("data", i);
    const uint64_t a = base + 0x4000, b = base + 0x7000;
    std::vector<std::string> done;
    std::string why;

    // Not readable: one block, a few (one bad spot of the disk), all of them.
    for (auto [from, to] : {std::pair{a, a + kB}, {a, a + 4 * kB}, {base + kB, base + kMiB - kB}}) {
      Unreadable bad(from, to);
      for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(read(i), "data");
      EXPECT_EQ(fsck(true).errors, fsck(true).orphans);
      EXPECT_EQ(restore(&done), 0);
      EXPECT_TRUE(done.empty());
    }
    // But no copy is used then: here it is a doubt.
    const std::string first = raw(base);
    hurt(base);
    std::string before = raw(0, kSize);
    {
      Unreadable bad(a, a + kB);
      why = read();
      EXPECT_NE(why.find("left, but 1 block (at " + std::to_string(a) + ") that a store leaves empty cannot be read"),
                std::string::npos) << why;
      EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;
      EXPECT_LT(restore(&done, save), 0);
    }
    put(a, x);
    before.replace(a, kB, x);
    why = read();
    EXPECT_NE(why.find("left, but something has written to 1 block (at " + std::to_string(a) + ")"), std::string::npos)
        << why;
    EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;
    EXPECT_LT(restore(&done, save), 0);
    EXPECT_TRUE(raw(0, kSize) == before);
    put(base, first);

    // One written: opens. Two: refused, by name, until the operator says so.
    EXPECT_EQ(read(), "data");
    put(b, y);
    before = raw(0, kSize);
    const std::string names = "2 blocks (at " + std::to_string(a) + ", " + std::to_string(b) + ")";
    why = read();
    EXPECT_NE(why.find(names), std::string::npos) << why;
    EXPECT_NE(why.find("'nvosd-store PATH restore SAVE'"), std::string::npos) << why;
    EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;
    EXPECT_EQ(why.find("no nvosd store"), std::string::npos) << why;
    EXPECT_LT(restore(&done, "", &why), 0);  // no file
    EXPECT_NE(why.find(names), std::string::npos) << why;
    EXPECT_LT(restore(&done, path), 0);  // a file that is there
    EXPECT_LT(restore(&done, path + ".none/saved"), 0);
    EXPECT_TRUE(done.empty());
    EXPECT_TRUE(raw(0, kSize) == before);
    EXPECT_EQ(restore(&done, save), 0);
    EXPECT_EQ(done, (std::vector<std::string>{"saved " + names + " in " + save, "cleared " + names}));
    std::string want = before;
    want.replace(a, kB, zero);
    want.replace(b, kB, zero);
    EXPECT_TRUE(raw(0, kSize) == want);
    std::string saved(b + kB, '\0'), as(b + kB, '\0');
    as.replace(a, kB, x);
    as.replace(b, kB, y);
    int fd = ::open(save.c_str(), O_RDONLY);
    EXPECT_EQ(::pread(fd, saved.data(), saved.size(), 0), ssize_t(saved.size()));
    EXPECT_EQ(::lseek(fd, 0, SEEK_END), off_t(saved.size()));
    ::close(fd);
    EXPECT_TRUE(saved == as);
    ::unlink(save.c_str());
    for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(read(i), "data");

    // One is cleared too, for one who gives a file: then copies can be used.
    put(a, x);
    done.clear();
    EXPECT_EQ(restore(&done), 0);
    EXPECT_TRUE(done.empty());
    EXPECT_EQ(restore(&done, save), 0);
    EXPECT_TRUE(raw(a) == zero);
    ::unlink(save.c_str());

    // The store behind it is gone: its new owner's blocks stay.
    put(a, x);
    put(b, y);
    const uint64_t store = shards == 1 ? 0 : kMiB;  // (shard 0's)
    uint64_t slots[2];
    std::memcpy(slots, raw(store).data() + 32, sizeof(slots));
    for (uint64_t at : slots) put(store + at, x);
    before = raw(0, kSize);
    EXPECT_LT(restore(&done, save, &why), 0);
    EXPECT_NE(why.find("no checkpoint"), std::string::npos) << why;
    EXPECT_TRUE(raw(0, kSize) == before);
    EXPECT_NE(::access(save.c_str(), F_OK), 0);
  }
}

// A first block that cannot be read may be anyone's: refused, until restored.
TEST_F(StoreCopiesTest, FirstBlockThatCannotBeRead) {
  constexpr uint64_t kSize = 64 << 20;
  for (auto [shards, base] : {std::pair<unsigned, uint64_t>{1, 0}, {2, 0}, {2, kMiB}}) {
    SCOPED_TRACE(std::to_string(shards) + " " + std::to_string(base));
    format(kSize, shards);
    write("data");
    const std::string before = raw(0, kSize);
    {
      Unreadable bad(base, base + kB);
      const std::string why = read();
      EXPECT_NE(why.find("the first block cannot be read"), std::string::npos) << why;
      EXPECT_NE(why.find("nvosd-store PATH restore"), std::string::npos) << why;
      EXPECT_EQ(why.find("mkfs"), std::string::npos) << why;
      std::vector<std::string> done;
      EXPECT_EQ(restore(&done), 0);  // (writing makes a bad sector good)
      EXPECT_EQ(done.size(), 2u);    // that it was not saved, and what was written
    }
    EXPECT_TRUE(raw(0, kSize) == before);
    EXPECT_EQ(read(), "data");
  }
}

// restore writes the first blocks that are gone, and only those; not while the
// store is open.
TEST_F(StoreCopiesTest, RestoreWritesTheFirstBlocks) {
  constexpr uint64_t kSize = 130 << 20, kRegion = 64 << 20;
  const std::string zero(kB, '\0');
  for (unsigned shards : {1, 2}) {
    ASSERT_EQ(::truncate(path.c_str(), 0), 0);
    format(kSize, shards);
    std::vector<uint64_t> firsts{0};
    for (unsigned i = 0; shards > 1 && i < shards; ++i) firsts.push_back(kMiB + i * kRegion);
    std::vector<std::string> good, done;
    for (uint64_t a : firsts) good.push_back(raw(a));
    for (bool mounted : {false, true}) {  // (just after mkfs only one slot has a checkpoint)
      if (mounted)
        for (unsigned i = 0; i < shards; ++i) write("data", i);
      done.clear();
      EXPECT_EQ(restore(&done), 0);
      EXPECT_TRUE(done.empty());
      for (uint64_t a : firsts) put(a, zero);
      put(kMiB - kB, zero);  // one copy is enough
      const std::string before = raw(0, kSize);
      EXPECT_EQ(read().substr(0, 1), "!");
      EXPECT_TRUE(raw(0, kSize) == before);
      EXPECT_EQ(restore(&done), 0);
      EXPECT_EQ(done.size(), firsts.size());
      for (size_t k = 0; k < firsts.size(); ++k) EXPECT_TRUE(raw(firsts[k]) == good[k]);
      for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(read(i), mounted ? "data" : "<-2>");
      EXPECT_EQ(fsck(true).repaired, 1u);
    }
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_EQ(restore(&done), -EBUSY);
      co_await s->close();
    });
  }
  for (uint64_t a : places(0, kSize)) put(a, zero);  // no copy left
  std::vector<std::string> done;
  EXPECT_LT(restore(&done), 0);
  ASSERT_EQ(::truncate(path.c_str(), 0), 0);
  EXPECT_LT(restore(&done), 0);
}

// With shared_index, another thread reads the index under share_index()
// while the store's thread commits: creates, overwrites, attrs, omap,
// removes, and checkpoints that move inline data. Each commit sets attr
// "a", attr "b" and omap key "k" to the same value, so a reader that sees
// them differ saw half a commit.
TEST_F(StoreTest, SharedIndexReadsFromAnotherThread) {
  opts.shared_index = true;
  opts.inline_max = 4096;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> seen{0}, torn{0};
    std::thread reader([&] {
      while (!stop.load()) {
        for (int i = 0; i < 16; ++i) {
          auto l = s->share_index();
          const auto on = s->lookup(obj("o" + std::to_string(i)));
          if (!on) continue;
          auto a = on->xattrs.find("a"), b = on->xattrs.find("b");
          ceph::bufferlist k;
          uint64_t bytes = 0;
          for (auto& [off, e] : on->extents) bytes += e.len;
          if (a == on->xattrs.end() || b == on->xattrs.end() || !s->omap_get(*on, "k", &k) ||
              str(a->second) != str(b->second) || str(a->second) != str(k) ||
              bytes > on->size)
            ++torn;
          ++seen;
        }
      }
    });
    for (int n = 0; n < 4000; ++n) {
      auto o = obj("o" + std::to_string(n % 16));
      Txn t;
      if (n % 7 == 6) {
        t.remove(o);
      } else {
        auto v = std::to_string(n);
        t.write(o, (n % 3) * 4096, bl(std::string(100 + n % 900, 'x')));
        t.setattr(o, "a", bl(v));
        t.setattr(o, "b", bl(v));
        t.omap_setkeys(o, {{"k", bl(v)}});
      }
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    stop = true;
    reader.join();
    EXPECT_GT(seen.load(), 0u);
    EXPECT_EQ(torn.load(), 0u);
    EXPECT_GT(s->stats().checkpoints, 0u);
    co_await s->close();
  });
}

// read_cached() from another thread while the store's thread overwrites,
// reads (filling the cache), removes and checkpoints (freeing blocks for
// reuse). Each commit fills the object with one letter and sets attr "c"
// to it: a reader that gets other data than "c" says read stale or torn
// data from the cache.
TEST_F(StoreTest, CachedReadsFromAnotherThread) {
  opts.shared_index = true;
  opts.cache_bytes = 1 << 20;  // small: entries are evicted as well
  run([&]() -> rt::Task<void> {
    // Small, so freed blocks are soon written again.
    EXPECT_EQ(co_await Store::mkfs(path, 16 << 20, opts), 0);
    auto s = co_await open();
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> hits{0}, bad{0};
    std::thread reader([&] {
      while (!stop.load()) {
        for (int i = 0; i < 16; ++i) {
          auto l = s->share_index();
          auto o = obj("o" + std::to_string(i));
          const auto on = s->lookup(o);
          if (!on) continue;
          std::string c = str(on->xattrs.at("c"));
          uint64_t size = on->size;
          ceph::bufferlist out;
          if (!s->read_cached(ghobject_t(o), 0, UINT64_MAX, &out)) continue;
          ++hits;
          if (out.length() != size || str(out) != std::string(size, c[0])) ++bad;
        }
      }
    });
    for (int n = 0; n < 6000; ++n) {
      auto o = obj("o" + std::to_string(n % 16));
      Txn t;
      if (n % 11 == 10) {
        t.remove(o);
      } else {
        std::string c(1, char('a' + n % 26));
        t.write(o, 0, bl(std::string(4096 * (1 + n % 3), c[0])));
        t.truncate(o, 4096 * (1 + n % 3));
        t.setattr(o, "c", bl(c));
      }
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      ceph::bufferlist out;  // fills the cache
      co_await s->read(obj("o" + std::to_string((n * 7) % 16)), 0, UINT64_MAX, &out);
    }
    stop = true;
    reader.join();
    EXPECT_GT(hits.load(), 0u);
    EXPECT_EQ(bad.load(), 0u);
    EXPECT_GT(s->stats().checkpoints, 0u);
    co_await s->close();
  });
}

// read_cached() serves only what is all in the cache: not an object never
// read, then the same bytes as read() once read() has cached them, holes
// as zeros, and a range past the end as nothing.
TEST_F(StoreTest, CachedReadsMatchRead) {
  opts.shared_index = true;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    auto a = obj("a");
    Txn t;
    t.write(a, 0, bl(std::string(4096, 'x')));
    t.write(a, 3 * 4096, bl("tail"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    ceph::bufferlist out;
    {
      auto l = s->share_index();
      EXPECT_FALSE(s->read_cached(ghobject_t(a), 0, UINT64_MAX, &out));
      EXPECT_FALSE(s->read_cached(ghobject_t(obj("none")), 0, 10, &out));
    }
    ceph::bufferlist want;
    EXPECT_EQ(co_await s->read(a, 0, UINT64_MAX, &want), 0);
    {
      auto l = s->share_index();
      EXPECT_TRUE(s->read_cached(ghobject_t(a), 0, UINT64_MAX, &out));
      EXPECT_EQ(str(out), str(want));
      ceph::bufferlist part;
      EXPECT_TRUE(s->read_cached(ghobject_t(a), 4090, 4096 * 2, &part));
      EXPECT_EQ(str(part), std::string(6, 'x') + std::string(4096 * 2 - 6, '\0'));
      ceph::bufferlist past;
      EXPECT_TRUE(s->read_cached(ghobject_t(a), 1 << 20, 10, &past));
      EXPECT_EQ(past.length(), 0u);
    }
    EXPECT_GT(s->stats().cache_hits, 0u);
    co_await s->close();
  });
}

// An allocation split into many pieces by small overwrites: each piece is
// stored with the csums of its own blocks only, not of the allocation's.
TEST_F(StoreTest, PiecesOfALargeWriteKeepTheIndexSmall) {
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  std::string want(4 << 20, 'a');
  auto check = [&](Store& s) -> rt::Task<void> {
    EXPECT_TRUE(co_await read_all(s, obj("o")) == want);
    ceph::bufferlist part;  // from inside a piece, checked against its csums
    EXPECT_EQ(co_await s.read(obj("o"), 4096 * 511 + 100, 8192, &part), 0);
    EXPECT_TRUE(str(part) == want.substr(4096 * 511 + 100, 8192));
    auto r = co_await s.fsck(true);
    EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    Txn c;
    c.create_collection(pg_coll(0), 0);
    c.write(obj("o"), 0, bl(want));
    EXPECT_EQ(co_await s->commit(std::move(c)), 0);
    for (int i = 0; i < 1024; i += 2) {
      Txn t;
      t.write(obj("o"), i * 4096, bl(std::string(4096, 'x')));
      want.replace(i * 4096, 4096, 4096, 'x');
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    // (Its extents, about 40 KiB; a page each of bitmap and header.)
    EXPECT_LT(s->stats().index_bytes, 80u << 10);
    co_await check(*s);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    co_await check(*s);
    co_await s->close();
  });
}

// The tree compares keys as bytes: objects must sort as Ceph sorts them, or
// listings (backfill, PGNLS) would skip some. And names come back whole.
TEST(IndexKeys, SortAsGhobjectsDo) {
  std::mt19937 rng(3);
  std::vector<ghobject_t> all = {ghobject_t(), ghobject_t::get_max(), ghobject_t(hobject_t()),
                                 ghobject_t(hobject_t::get_max())};
  const std::string bytes[] = {"", "a", "ab", "b", std::string("a\0", 2), std::string("a\0b", 3), "\xff", "a\xff", "a\x01"};
  auto pick = [&] { return bytes[rng() % std::size(bytes)]; };
  for (int i = 0; i < 1500; ++i) {
    const uint32_t hashes[] = {0, 1, 0x80000000u, 0xffffffffu, uint32_t(rng())};
    const snapid_t snaps[] = {CEPH_NOSNAP, CEPH_SNAPDIR, 0, 1, 4};
    const int64_t pools[] = {-1, 0, 1, 7, -3, INT64_MIN};
    hobject_t h(object_t(pick()), pick(), snaps[rng() % 5], hashes[rng() % 5], pools[rng() % 6], pick());
    if (rng() % 3) h.set_key("");
    ghobject_t g(h);
    if (rng() % 2) g.shard_id = shard_id_t(int8_t(rng() % 3));
    if (rng() % 2) g.generation = rng() % 3;
    all.push_back(g);
  }
  std::vector<std::string> keys;
  for (auto& g : all) {
    keys.push_back(store::object_key(g));
    ghobject_t back;
    ASSERT_TRUE(store::parse_object_key(keys.back(), &back));
    EXPECT_EQ(back, g);
  }
  int wrong = 0;
  for (size_t i = 0; i < all.size(); ++i)
    for (size_t j = 0; j < all.size(); ++j)
      if ((all[i] < all[j]) != (keys[i] < keys[j]) && ++wrong < 5) ADD_FAILURE() << all[i] << " and " << all[j];
  EXPECT_EQ(wrong, 0);
}

// A checkpoint writes the pages that changed, not the index: with thousands
// of objects, a few changes cost the same few pages each time.
TEST_F(StoreTest, CheckpointWritesWhatChanged) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 20000;) {
      Txn t;
      for (int k = 0; k < 100; ++k, ++i) t.setattr(obj("o" + std::to_string(i)), "v", bl(std::string(200, 'v')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    const uint64_t index = s->stats().index_bytes;
    EXPECT_GT(index, 20000u * 250);
    for (int round = 0; round < 5; ++round) {
      for (int k = 0; k < 3; ++k) {
        Txn t;
        t.setattr(obj("o" + std::to_string(round * 1000 + k)), "v", bl("w"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();
      EXPECT_LT(s->stats().last_ckpt_bytes, 100u << 10);
    }
    co_await s->checkpoint();  // nothing changed: the header, and what the other slot lacks
    co_await s->checkpoint();
    EXPECT_LE(s->stats().last_ckpt_bytes, 16u << 10);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Callers page through a listing with one variable for both where it starts
// and where the next one does.
TEST_F(StoreTest, ListingsMayReuseTheirStart) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    const coll_t c = pg_coll(0);
    Txn t;
    t.create_collection(c, 0);
    for (int i = 0; i < 25; ++i) t.touch(obj("o" + std::to_string(i)));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    size_t plain = 0, async = 0;
    std::vector<ghobject_t> in_coll;
    for (hobject_t next; !next.is_max();) plain += s->list_range(next, hobject_t::get_max(), 10, &next).size();
    for (hobject_t next; !next.is_max();) {
      auto v = co_await s->list(next, hobject_t::get_max(), 10, &next);
      async += v.size();
    }
    for (ghobject_t next; !next.is_max();) {
      std::vector<ghobject_t> v;
      EXPECT_EQ(s->collection_list(c, next, ghobject_t::get_max(), 10, &v, &next), 0);
      in_coll.insert(in_coll.end(), v.begin(), v.end());
    }
    EXPECT_EQ(plain, 25u);
    EXPECT_EQ(async, 25u);
    EXPECT_EQ(in_coll.size(), 25u);
    co_await s->close();
  });
}

// An index many times larger than the memory it may take: every object is
// found, memory stays at the target, and a mount reads next to nothing.
TEST_F(StoreTest, IndexLargerThanItsMemory) {
  opts.index_memory = 2 << 20;
  constexpr int kObjects = 30000;
  auto value = [](int i) { return std::string(300, char('a' + i % 26)) + std::to_string(i); };
  auto check = [&](Store& s) -> rt::Task<void> {
    for (int i = 0; i < kObjects; i += 37) {
      auto o = obj("o" + std::to_string(i));
      co_await s.warm(o);
      auto on = s.lookup(o);
      EXPECT_TRUE(on && str(on->xattrs.at("v")) == value(i)) << i;
    }
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    auto s = co_await open();
    uint64_t most = 0;
    for (int i = 0; i < kObjects;) {
      Txn t;
      for (int k = 0; k < 20; ++k, ++i) t.setattr(obj("o" + std::to_string(i)), "v", bl(value(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      most = std::max(most, s->stats().index_memory);
    }
    EXPECT_GT(s->stats().index_bytes, 4 * opts.index_memory);
    EXPECT_LT(most, opts.index_memory + (512 << 10));
    co_await check(*s);
    EXPECT_LT(s->stats().index_memory, opts.index_memory + (512 << 10));
    EXPECT_EQ(s->stats().objects, uint64_t(kObjects));
    co_await fsck_clean(*s);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(s->stats().objects, uint64_t(kObjects));
    EXPECT_EQ(s->stats().replayed_records, 0u);
    EXPECT_LT(s->stats().index_memory, 64u << 10);  // the root page
    co_await check(*s);
    // Listing them all, a part at a time.
    hobject_t at;
    int n = 0;
    for (;;) {
      hobject_t next;
      auto some = co_await s->list(at, hobject_t::get_max(), 1000, &next);
      EXPECT_TRUE(std::is_sorted(some.begin(), some.end()));
      n += int(some.size());
      if (next.is_max()) break;
      at = next;
    }
    EXPECT_EQ(n, kObjects);
    EXPECT_LT(s->stats().index_memory, opts.index_memory + (512 << 10));
    co_await s->close();
  });
}

// An index entry too large to share a page (over 8 KiB: a large omap value,
// or an object with large attrs) got a page of its own, and the page after it
// then the same first key: a checkpoint lost the entries of all but one.
TEST_F(StoreTest, LargeIndexEntries) {
  opts.log_size = 16 << 20;
  for (size_t size : {4000, 8000, 8200, 9000, 16000, 70000, 1000000}) {
    std::map<std::string, std::string> want;
    auto check = [&](Store& s) {
      EXPECT_TRUE(omap(s, obj("a")) == want) << "values of " << size;
      for (int i = 0; i < 10; ++i) {
        auto on = s.lookup(obj("x" + std::to_string(i)));
        EXPECT_TRUE(on) << "attrs of " << size;
        if (on) EXPECT_TRUE(str(on->xattrs.at("big")) == std::string(size, char('a' + i)));
      }
    };
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
      auto s = co_await open();
      for (int i = 0; i < 10; ++i) {
        std::string k = "k" + std::to_string(i);
        want[k] = std::string(size, char('a' + i));
        want[k + ".small"] = "v";
        Txn t;
        t.omap_setkeys(obj("a"), {{k, bl(want[k])}, {k + ".small", bl("v")}});
        t.setattr(obj("x" + std::to_string(i)), "big", bl(want[k]));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();
      check(*s);
      co_await fsck_clean(*s);
      co_await s->close();
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      check(*s);
      co_await s->close();
    });
  }
}

// The same for many keys with a long part in common, which take little of a
// page each: all of them could go into one page at once.
TEST_F(StoreTest, LongSharedKeyPrefixes) {
  const std::string pre(1500, 'p');
  std::map<std::string, std::string> want;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 500; ++i) {
      std::string k = pre + std::to_string(1000 + i);
      want[k] = std::to_string(i);
      Txn t;
      t.omap_setkeys(obj("a"), {{k, bl(want[k])}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    EXPECT_TRUE(omap(*s, obj("a")) == want);
    co_await fsck_clean(*s);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_TRUE(omap(*s, obj("a")) == want);
    co_await s->close();
  });
}

// Entries of all sizes set, replaced and removed between checkpoints, so that
// the merge meets large ones next to pages it keeps, against a plain map.
TEST_F(StoreTest, IndexEntriesOfAllSizesAgainstAModel) {
  opts.log_size = 16 << 20;
  for (unsigned seed = 1; seed <= 4; ++seed) {
    std::mt19937 rnd(seed);
    std::map<std::string, std::map<std::string, std::string>> want;
    auto check = [&](Store& s) {
      for (auto& [o, m] : want) EXPECT_TRUE(omap(s, obj(o)) == m) << "seed " << seed << " object " << o;
    };
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    });
    for (int round = 0; round < 6; ++round) {
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        check(*s);
        for (int i = 0; i < 300; ++i) {
          const std::string o = "o" + std::to_string(rnd() % 3);
          auto& m = want[o];
          std::string k = std::to_string(rnd() % 400);
          if (rnd() % 4 == 0) k = std::string(900, 'p') + k;
          Txn t;
          if (rnd() % 4 == 0) {
            t.omap_rmkeys(obj(o), {k});
            m.erase(k);
          } else {
            static constexpr size_t kSizes[] = {0, 20, 300, 3900, 4090, 8100, 8200, 12000, 40000};
            m[k] = std::string(kSizes[rnd() % std::size(kSizes)], char('a' + rnd() % 26));
            t.omap_setkeys(obj(o), {{k, bl(m[k])}});
          }
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          if (rnd() % 60 == 0) {
            co_await s->checkpoint();
            check(*s);
          }
        }
        co_await fsck_clean(*s);
        if (round % 2) co_await s->close();  // else: replayed
      });
    }
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      check(*s);
      co_await s->close();
    });
  }
}

// One object with more omap than the index may take in memory: written, read
// by key and in order, trimmed by range, and gone when the object is.
TEST_F(StoreTest, OmapLargerThanMemory) {
  opts.index_memory = 2 << 20;
  constexpr int kKeys = 40000;
  auto key = [](int i) {
    char b[16];
    snprintf(b, sizeof b, "%08d", i);
    return std::string(b);
  };
  auto o = obj("big");
  auto count = [&](Store& s) -> rt::Task<int> {
    int n = 0;
    std::string at;
    for (bool more = true; more;) {
      int got = 0;
      std::string last;
      co_await s.read_index([&] {
        got = 0;
        auto on = s.lookup(o);
        if (!on) return;
        s.omap_scan(*on, at, !at.empty(), [&](std::string_view k, std::string_view v) {
          EXPECT_EQ(v.size(), 200u);
          last = k;
          return ++got < 500;
        });
      });
      n += got;
      at = last;
      more = got == 500;
    }
    co_return n;
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < kKeys;) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 0; k < 100; ++k, ++i) kv[key(i * 7919 % kKeys)] = bl(std::string(200, 'v'));
      Txn t;
      t.omap_setkeys(o, std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      EXPECT_LT(s->stats().index_memory, opts.index_memory + (512 << 10));
    }
    EXPECT_EQ(co_await count(*s), kKeys);
    ceph::bufferlist v;
    EXPECT_TRUE(s->omap_get(*s->lookup(o), key(12345), &v));
    EXPECT_FALSE(s->omap_get(*s->lookup(o), "x", &v));
    co_await s->checkpoint();
    Txn t;
    t.omap_rmkeyrange(o, key(1000), key(31000));
    t.omap_setkeys(o, {{key(2000), bl(std::string(200, 'n'))}});
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await count(*s), 10001);
    const uint64_t before = s->stats().index_bytes;
    co_await s->checkpoint();
    EXPECT_LT(s->stats().index_bytes, before / 2);
    // Whole pages of the range went without being read: little is written.
    EXPECT_LT(s->stats().last_ckpt_bytes, 200u << 10);
    EXPECT_EQ(co_await count(*s), 10001);
    // Dropped without a close.
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await count(*s), 10001);
    Txn t;
    t.remove(o);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await count(*s), 0);
    co_await s->checkpoint();
    EXPECT_LE(s->stats().index_bytes, 8u << 10);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A store filled with metadata: it refuses what does not fit, changes nothing
// then, still opens, and takes the deletes that make room (with the log
// entries and maps an OSD writes along with them).
TEST_F(StoreTest, FullOfMetadataStaysUsable) {
  int n = 0;
  auto value = [](int i) { return std::string(8000, char('a' + i % 26)); };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 32 << 20, opts), 0);
    auto s = co_await open();
    for (;; ++n) {
      Txn t;
      t.setattr(obj("o" + std::to_string(n)), "v", bl(value(n)));
      if (int rc = co_await s->commit(std::move(t)); rc < 0) {
        EXPECT_EQ(rc, -ENOSPC);
        break;
      }
    }
    EXPECT_GT(n, 1200);  // of about 27 MB
    EXPECT_GT(s->used_ratio(), 0.8);
    EXPECT_EQ(s->lookup(obj("o" + std::to_string(n))), nullptr);
    co_await fsck_clean(*s);
    // Dropped without a close.
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().objects, uint64_t(n));
    for (int i = 0; i < n / 2; ++i) {
      Txn t;
      t.omap_setkeys(obj("log"), {{"entry" + std::to_string(i), bl(std::string(300, 'l'))}});
      t.remove(obj("o" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i;
    }
    co_await s->checkpoint();
    EXPECT_LT(s->used_ratio(), 0.6);
    for (int i = 0; i < n / 4; ++i) {
      Txn t;
      t.setattr(obj("again" + std::to_string(i)), "v", bl(value(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i;
    }
    for (int i = n / 2; i < n; ++i) EXPECT_EQ(str(s->lookup(obj("o" + std::to_string(i)))->xattrs.at("v")), value(i));
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Every kind of change, against caches of next to no size and frequent
// checkpoints: fsck counts every block and reference each time, also after
// a crash.
TEST_F(StoreTest, EveryChangeKeepsTheIndexSound) {
  std::mt19937 rng(7);
  opts.index_memory = 256 << 10;
  opts.ckpt_slice_us = 0;
  auto rnd = [&](int n) { return int(rng() % n); };
  auto name = [&] { return obj("obj" + std::to_string(rnd(12)), rnd(2) + 1); };
  auto key = [&] { return std::string(1 + rnd(3), char('a' + rnd(8))); };
  for (int round = 0; round < 4; ++round)
    run([&]() -> rt::Task<void> {
      if (round == 0) EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      opts.inline_max = round % 2 ? 4096 : 0;
      auto s = co_await open();
      co_await fsck_clean(*s);
      for (int i = 0; i < 1500; ++i) {
        Txn t;
        for (int n = 1 + rnd(3); n > 0; --n) {
          auto o = name();
          switch (rnd(16)) {
            case 0: t.touch(o); break;
            case 1: case 2: case 3: t.write(o, rnd(60000), bl(std::string(1 + rnd(20000), 'x'))); break;
            case 4: t.truncate(o, rnd(60000)); break;
            case 5: t.remove(o); break;
            case 6: t.setattr(o, key(), bl(std::string(rnd(300), 'v'))); break;
            case 7: t.rmattr(o, key()); break;
            case 8: if (rnd(4) == 0) t.rmattrs(o); break;
            case 9: t.omap_setkeys(o, {{key(), bl(std::string(rnd(300), 'v'))}, {key(), bl("")}}); break;
            case 10: t.omap_rmkeys(o, {key(), key()}); break;
            case 11: {
              auto a = key(), b = key();
              if (b < a) std::swap(a, b);
              if (rnd(2)) t.omap_rmkeyrange(o, a, b);
              else if (rnd(4) == 0) t.omap_clear(o);
              else t.omap_setheader(o, bl(std::string(rnd(200), 'h')));
              break;
            }
            case 12: case 13: case 14: {
              auto dst = name();
              auto src = s->lookup(o);
              if (!src || !t.empty() || dst == o) break;
              n = 1;
              if (rnd(3) == 0) {
                t.clone(o, dst);
              } else if (rnd(2) && !s->lookup(dst)) {
                t.rename(ghobject_t(o), ghobject_t(dst));
              } else if (src->size > 1) {
                uint64_t off = rnd(src->size - 1), len = 1 + rnd(src->size - off);
                t.clone_range(ghobject_t(o), ghobject_t(dst), off, len, rnd(60000));
              }
              break;
            }
            case 15: {  // a collection made or removed; an EC shard's object
              auto c = pg_coll(rnd(4), 5);
              if (s->collection_exists(c)) t.remove_collection(c);
              else t.create_collection(c, 2);
              ghobject_t g(obj("ec", 9), rnd(3), shard_id_t(rnd(3)));
              if (rnd(2)) t.write(g, 0, bl(std::string(9000, 'e')));
              else t.remove(g);
              n = 1;
              break;
            }
          }
        }
        if (!t.empty()) EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        if (i % 50 == 0) co_await s->checkpoint();
        if (i % 100 == 0) {
          co_await fsck_clean(*s, i % 500 == 0);
        }
      }
      if (round % 2) co_await s->close();
    });
}

// Deep scrub's read: the stored crc and the data cache must not hide what is
// on the disk.
TEST_F(StoreTest, ReadVerifyFindsDamageOnDisk) {
  auto whole = obj("whole"), pieces = obj("pieces"), copy = obj("copy"), other = obj("other");
  std::string d(1 << 20, 0), e;
  std::mt19937 rng(7);
  for (auto& c : d) c = char(rng());
  auto damage = [&](int64_t at) {
    ASSERT_GE(at, 0);
    int fd = ::open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    char c;
    ASSERT_EQ(::pread(fd, &c, 1, at), 1);
    c ^= 1;
    ASSERT_EQ(::pwrite(fd, &c, 1, at), 1);
    ::fsync(fd);
    ::close(fd);
  };
  auto verify = [&](Store& s, const hobject_t& o, std::string* out) -> rt::Task<int> {
    ceph::bufferlist b;
    int r = co_await s.read_verify(o, &b);
    *out = str(b);
    co_return r;
  };
  int64_t at_whole = 0, at_shared = 0;
  std::string expect;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    t.write(whole, 0, bl(d));
    t.write(other, 0, bl("short"));
    // Overwritten in the middle (pieces of one allocation), then a hole and
    // an unaligned end.
    t.write(pieces, 0, bl(d.substr(0, 300000)));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn t2;
    t2.write(pieces, 5000, bl("overwritten"));
    t2.write(pieces, 400001, bl("end"));
    t2.truncate(pieces, 500000);
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    Txn t3;
    t3.clone(pieces, copy);
    EXPECT_EQ(co_await s->commit(std::move(t3)), 0);
    expect = co_await read_all(*s, pieces);
    EXPECT_EQ(expect.size(), 500000u);
    for (auto* o : {&pieces, &copy}) {
      EXPECT_EQ(co_await verify(*s, *o, &e), 0);
      EXPECT_TRUE(e == expect);
    }
    EXPECT_EQ(co_await verify(*s, whole, &e), 0);
    EXPECT_TRUE(e == d);
    EXPECT_EQ(co_await verify(*s, obj("none"), &e), -ENOENT);
    EXPECT_EQ(s->disk_offset(pieces, 350000), -1);  // the hole
    EXPECT_EQ(s->disk_offset(obj("none"), 0), -1);

    // Damaged while the good data is in the cache: read() still returns
    // that, read_verify() goes to the disk.
    EXPECT_EQ(co_await read_all(*s, whole), d);
    at_whole = s->disk_offset(whole, 700000);
    damage(at_whole);
    EXPECT_TRUE(co_await read_all(*s, whole) == d);
    EXPECT_EQ(co_await verify(*s, whole, &e), -EIO);
    at_shared = s->disk_offset(copy, 200000);
    co_await s->close();
  });
  damage(at_shared);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await verify(*s, whole, &e), -EIO);
    // Both objects sharing the damaged allocation; not the ones next to it.
    EXPECT_EQ(co_await verify(*s, pieces, &e), -EIO);
    EXPECT_EQ(co_await verify(*s, copy, &e), -EIO);
    EXPECT_EQ(co_await verify(*s, other, &e), 0);
    EXPECT_EQ(e, "short");
    // Written again (as repair does), it is good again.
    Txn t;
    t.remove(whole);
    t.write(whole, 0, bl(d));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await verify(*s, whole, &e), 0);
    EXPECT_TRUE(e == d);
    co_await s->close();
  });
}

TEST_F(StoreTest, ReadVerifyOfInlineData) {
  opts.inline_max = 4096;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    t.write(obj("a"), 0, bl("in the log"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    for (int i = 0; i < 2; ++i) {  // in the log, then moved to the data region
      ceph::bufferlist b;
      EXPECT_EQ(co_await s->read_verify(obj("a"), &b), 0);
      EXPECT_EQ(str(b), "in the log");
      co_await s->checkpoint();
    }
    co_await s->close();
  });
}

// A store in format 5 (tests/data/make_v5_store.cc): pieces stored with all
// of their allocation's csums, in the checkpoint and in log records.
TEST_F(StoreTest, OpensAStoreOfFormat5) {
  std::string cmd = "xz -dc " NVOSD_TEST_DATA "/store-v5.img.xz > " + path;
  ASSERT_EQ(system(cmd.c_str()), 0);
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  std::string c(16 * 4096, 'a');
  c.replace(3 * 4096, 4096, 4096, 'x');
  c.replace(8 * 4096, 4096, 4096, 'x');
  std::string a = c;
  a.replace(12 * 4096, 4096, 4096, 'y');
  auto o = [](const std::string& n) { return obj_h(n, 0x10); };
  for (int round = 0; round < 3; ++round) {  // format 5, then 6 without and with a close
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().replayed_records, round == 0 ? 1u : 0u);
      EXPECT_TRUE(co_await read_all(*s, o("a")) == a);
      EXPECT_TRUE(co_await read_all(*s, o("c")) == c);
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
      if (round) co_await s->close();
    });
  }
}

// A store in format 7 (tests/data/make_v7_store.cc): one count of pieces for
// an allocation, which stayed in use as a whole. Its records are replayed
// after the counts are converted, and the blocks no piece uses come free.
TEST_F(StoreTest, OpensAStoreOfFormat7) {
  std::string cmd = "xz -dc " NVOSD_TEST_DATA "/store-v7.img.xz > " + path;
  ASSERT_EQ(system(cmd.c_str()), 0);
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  const size_t kB = 4096;
  auto with = [&](std::string v, size_t at, size_t n, char c) { return v.replace(at, n, n, c); };
  const std::string plain(16 * kB, 'a');
  std::map<std::string, std::string> want;
  want["c"] = with(with(plain, 3 * kB, kB, 'x'), 8 * kB, kB, 'x');
  want["a"] = with(want["c"], 12 * kB, kB, 'y');
  want["s"] = want["g"] = with(plain, 5 * kB, kB, 's');
  want["t"] = with(plain, 100, 100, 'z');
  want["u"] = std::string(16 * kB, 'u');
  for (int round = 0; round < 3; ++round)
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().replayed_records, round == 0 ? 2u : 0u);
      for (auto& [n, v] : want) {
        EXPECT_TRUE(co_await read_all(*s, obj_h(n, 0x10)) == v) << n;
        ceph::bufferlist b;
        EXPECT_EQ(co_await s->read_verify(obj_h(n, 0x10), &b), 0) << n;
        EXPECT_TRUE(str(b) == v) << n;
      }
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, 0u) << (r.problems.empty() ? "" : r.problems[0]);
      // a and c: 16 blocks and "y". s and t: 16 and "s", "z". g, u: 16 each.
      EXPECT_EQ(s->stats().data_bytes_used, (17 + 18 + 16 + 16) * kB);
      if (round) co_await s->close();
    });
}

// Blocks of a large write that small ones replace come free, those left stay
// readable and checked, and what is allocated is what the objects hold.
TEST_F(StoreTest, OverwrittenPartsOfExtentsGiveSpaceBack) {
  opts.verify_reads = true;
  opts.cache_bytes = 1 << 20;
  const size_t kSize = 4 << 20, kB = 4096;
  std::mt19937 rng(3);
  std::map<std::string, std::string> model;
  auto o = [](const std::string& n) { return obj(n); };
  for (int round = 0; round < 3; ++round)
    run([&]() -> rt::Task<void> {
      if (round == 0) EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      auto s = co_await open();
      if (round == 0)
        for (int i = 0; i < 4; ++i) {
          auto& v = model["o" + std::to_string(i)] = std::string(kSize, char('a' + i));
          Txn t;
          t.write(o("o" + std::to_string(i)), 0, bl(v));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
      // More than the store could hold if the old blocks stayed.
      for (int i = 0; i < 6000; ++i) {
        const std::string n = "o" + std::to_string(rng() % 4);
        const size_t at = rng() % (kSize / kB) * kB;
        const char c = char('A' + rng() % 26);
        Txn t;
        t.write(o(n), at, bl(std::string(kB, c)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        model[n].replace(at, kB, kB, c);
      }
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().data_bytes_used, 4 * kSize);
      for (auto& [n, v] : model) EXPECT_TRUE(co_await read_all(*s, o(n)) == v) << n;
      co_await fsck_clean(*s);
      if (round == 1) co_await s->close();  // else as after a crash
    });
}

// The same for what clones share, and once they are gone.
TEST_F(StoreTest, ClonesGiveBackWhatNoneUses) {
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  const size_t kB = 4096, kBlocks = 300;
  auto o = [](const std::string& n) { return obj(n); };
  auto used = [&](Store& s) -> rt::Task<uint64_t> {
    co_await s.checkpoint();
    co_return s.stats().data_bytes_used / kB;
  };
  auto put = [&](Store& s, const std::string& n, size_t at, size_t len, char c) -> rt::Task<void> {
    Txn t;
    t.write(o(n), at, bl(std::string(len, c)));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  };
  std::string head(kBlocks * kB, 'a'), snap = head;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    co_await put(*s, "head", 0, head.size(), 'a');
    Txn t;
    t.clone(o("head"), o("snap"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await used(*s), kBlocks);
    for (size_t i = 10; i < 210; ++i) {  // both have the old ones: 200 more
      co_await put(*s, "head", i * kB, kB, 'h');
      head.replace(i * kB, kB, kB, 'h');
    }
    EXPECT_EQ(co_await used(*s), kBlocks + 200);
    for (size_t i = 200; i < 220; ++i) {  // 10 the clone had alone, 10 shared
      co_await put(*s, "snap", i * kB, kB, 's');
      snap.replace(i * kB, kB, kB, 's');
    }
    EXPECT_EQ(co_await used(*s), kBlocks + 210);
    co_await fsck_clean(*s);
  });
  run([&]() -> rt::Task<void> {  // after a crash
    auto s = co_await open();
    EXPECT_TRUE(co_await read_all(*s, o("head")) == head);
    EXPECT_TRUE(co_await read_all(*s, o("snap")) == snap);
    Txn t;
    t.remove(o("snap"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(co_await used(*s), kBlocks);
    EXPECT_TRUE(co_await read_all(*s, o("head")) == head);
    co_await fsck_clean(*s);

    // A range: only the blocks it has are kept by it.
    Txn u;
    u.clone_range(ghobject_t(o("head")), ghobject_t(o("part")), 250 * kB, 8 * kB, 0);
    u.remove(o("head"));
    EXPECT_EQ(co_await s->commit(std::move(u)), 0);
    EXPECT_EQ(co_await used(*s), 8u);
    EXPECT_TRUE(co_await read_all(*s, o("part")) == std::string(8 * kB, 'a'));
    co_await fsck_clean(*s);

    // Writes within a block: it stays while either side of them does.
    co_await put(*s, "part", 3 * kB + 100, 200, 'x');
    EXPECT_EQ(co_await used(*s), 9u);
    co_await put(*s, "part", 3 * kB, 100, 'y');
    EXPECT_EQ(co_await used(*s), 10u);
    co_await put(*s, "part", 3 * kB + 300, kB - 300, 'z');
    EXPECT_EQ(co_await used(*s), 10u);  // the old block is gone
    EXPECT_TRUE(co_await read_all(*s, o("part")) ==
                std::string(3 * kB, 'a') + std::string(100, 'y') + std::string(200, 'x') +
                    std::string(kB - 300, 'z') + std::string(4 * kB, 'a'));
    Txn v;
    v.truncate(o("part"), kB + 1);
    EXPECT_EQ(co_await s->commit(std::move(v)), 0);
    EXPECT_EQ(co_await used(*s), 2u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Inline writes, 64 KiB of them for each call of `put`, and then no two free
// blocks next to each other: more data than one record takes inline goes to
// the data region, so two-block writes behind them use up every longer run.
template <typename Put>
rt::Task<void> inline_into_single_blocks(Store& s, Put put) {
  const uint64_t blocks = s.stats().data_bytes_total / 4096;
  uint64_t n = 0;
  for (int rc = 0; rc == 0;) {  // fill it
    Txn t;
    for (int k = 0; k < 64; ++k) t.write(obj("f" + std::to_string(n + k)), 0, bl(std::string(4096, 'f')));
    rc = co_await s.commit(std::move(t));
    if (rc == 0) n += 64;
    else EXPECT_EQ(rc, -ENOSPC);
  }
  EXPECT_GT(n, blocks / 2);
  for (uint64_t i = 0; i < n; i += 64) {  // every other one goes
    Txn t;
    for (uint64_t k = i; k < i + 64; k += 2) t.remove(obj("f" + std::to_string(k)));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  }
  co_await s.checkpoint();  // the frees take effect
  const auto before = s.stats();
  for (int i = 0; i < 40 && s.stats().split_writes == before.split_writes; ++i) {
    Txn t;
    put(t, i);
    for (int k = 0; k < 32; ++k)
      t.write(obj("p" + std::to_string(i) + "." + std::to_string(k)), 0, bl(std::string(8192, 'p')));
    const int rc = co_await s.commit(std::move(t));
    EXPECT_EQ(rc, 0) << i << ": " << s.failure();
    if (rc) co_return;
  }
  EXPECT_GT(s.stats().split_writes, before.split_writes);  // so there is no longer run
  EXPECT_EQ(s.stats().checkpoints, before.checkpoints);    // and the inline data is in the log
}

std::string mixed(size_t n, unsigned seed) {
  std::string v(n, 0);
  for (size_t i = 0; i < n; ++i) v[i] = char('a' + (i * 7919 + i / 4096 + seed) % 26);
  return v;
}

// A checkpoint moves inline writes of several blocks into single free ones. It
// used to fail with "no space for the index", and the store with it (#117).
TEST_F(StoreTest, InlineWritesMoveIntoSingleBlocks) {
  opts.inline_max = 64 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  for (const size_t len : {size_t(4096), size_t(4097), size_t(8192), size_t(12000), size_t(64 << 10)}) {
    SCOPED_TRACE(len);
    std::map<std::string, std::string> want;
    auto check = [&](Store& s) -> rt::Task<void> {
      for (auto& [n, v] : want) EXPECT_TRUE(co_await read_all(s, obj(n)) == v) << n;
      EXPECT_EQ(co_await read_all(s, obj("f1")), std::string(4096, 'f'));
      co_await fsck_clean(s);
    };
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
      auto s = co_await open();
      const size_t each = (len + 4095) / 4096;
      co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
        for (size_t k = 0; k < 16 / each; ++k) {
          const auto n = "i" + std::to_string(i) + "." + std::to_string(k);
          t.write(obj(n), 0, bl(want[n] = mixed(len, unsigned(i * 16 + k))));
        }
        // (What is left of the 64 KiB, so that the two-block writes find none.)
        for (size_t k = 16 / each * each; k < 16; ++k) t.write(obj("r" + std::to_string(k)), 0, bl("rest"));
      });
      co_await s->checkpoint();
      EXPECT_EQ(s->failure(), "");
      if (len > 4096) EXPECT_GT(s->stats().split_moves, 0u);
      else EXPECT_EQ(s->stats().split_moves, 0u);
      co_await check(*s);
      Txn t;  // it goes on
      t.write(obj("after"), 0, bl(want["after"] = "x"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << s->failure();
      // crash: no close
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      co_await check(*s);
      Txn t;  // the parts give their blocks back
      for (auto& [n, v] : want) t.remove(obj(n));
      want.clear();
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << s->failure();
      co_await s->checkpoint();
      co_await check(*s);
      co_await s->close();
    });
  }
}

// The same for writes that clones share, of which later writes and truncates
// have left only parts, and for one that is all written over.
TEST_F(StoreTest, SharedInlineWritesMoveIntoSingleBlocks) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  std::map<std::string, std::string> want;
  auto check = [&](Store& s) -> rt::Task<void> {
    for (auto& [n, v] : want) EXPECT_TRUE(co_await read_all(s, obj(n)) == v) << n;
    co_await fsck_clean(s);
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
    auto s = co_await open();
    co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
      for (int k = 0; k < 4; ++k) {
        const auto n = "i" + std::to_string(i) + "." + std::to_string(k);
        t.write(obj(n), 0, bl(want[n] = mixed(16 << 10, unsigned(i * 4 + k))));
      }
    });
    auto commit = [&](Txn t) -> rt::Task<void> {
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << s->failure();
    };
    Txn c;
    c.clone(obj("i0.0"), obj("c0"));
    c.clone(obj("i0.0"), obj("c1"));
    c.clone_range(ghobject_t(obj("i0.1")), ghobject_t(obj("c2")), 5000, 6000, 100);
    co_await commit(std::move(c));
    want["c0"] = want["c1"] = want["i0.0"];
    want["c2"] = std::string(100, '\0') + want["i0.1"].substr(5000, 6000);
    Txn w;
    w.write(obj("i0.0"), 6000, bl(std::string(3000, 'W')));  // within its blocks 1 and 2
    w.truncate(obj("c1"), 4097);
    w.truncate(obj("i0.2"), 1);
    w.write(obj("i0.3"), 0, bl(std::string(16 << 10, 'O')));
    co_await commit(std::move(w));
    want["i0.0"].replace(6000, 3000, 3000, 'W');
    want["c1"].resize(4097);
    want["i0.2"].resize(1);
    want["i0.3"] = std::string(16 << 10, 'O');
    co_await s->checkpoint();
    EXPECT_EQ(s->failure(), "");
    EXPECT_GT(s->stats().split_moves, 0u);
    co_await check(*s);
    Txn d;  // what the others share stays
    d.remove(obj("i0.0"));
    d.remove(obj("c0"));
    co_await commit(std::move(d));
    want.erase("i0.0");
    want.erase("c0");
    co_await s->checkpoint();
    co_await check(*s);
    // crash: no close
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    co_await check(*s);
    co_await s->close();
  });
}

// A write of which one block is bad, moved in parts: that block stays bad (no
// new checksum makes it good), and the others can still be read.
TEST_F(StoreTest, BadInlineDataMovedInPartsStaysBad) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  const std::string v = mixed(16 << 10, 3);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
    auto s = co_await open();
    co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
      for (int k = 0; k < 4; ++k) t.write(obj("i" + std::to_string(i) + "." + std::to_string(k)), 0, bl(v));
    });
    s->inject_data_error(obj("i0.0"), Store::ReadFault::kBadData, opts.read_retries + 1);  // (its first block)
    co_await s->checkpoint();
    EXPECT_EQ(s->failure(), "");
    EXPECT_GT(s->stats().split_moves, 0u);
    // crash: no close
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    ceph::bufferlist b;
    EXPECT_EQ(co_await s->read(obj("i0.0"), 0, 4096, &b), -EIO);
    b.clear();
    EXPECT_EQ(co_await s->read(obj("i0.0"), 4096, 12 << 10, &b), 0);
    EXPECT_TRUE(str(b) == v.substr(4096));
    EXPECT_TRUE(co_await read_all(*s, obj("i0.1")) == v);
    Txn t;  // a repair
    t.write(obj("i0.0"), 0, bl(v.substr(0, 4096)));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_TRUE(co_await read_all(*s, obj("i0.0")) == v);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// One sector of an inline write cannot be read when it is moved: only its block
// is lost, whether the write goes in parts or whole.
TEST_F(StoreTest, UnreadableBlockOfInlineDataLosesNoOther) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  const std::string v = mixed(16 << 10, 5);
  for (const bool parts : {true, false}) {
    SCOPED_TRACE(parts);
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
      auto s = co_await open();
      if (parts) {
        co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
          for (int k = 0; k < 4; ++k) t.write(obj("i" + std::to_string(i) + "." + std::to_string(k)), 0, bl(v));
        });
      } else {
        Txn t;
        t.write(obj("i0.0"), 0, bl(v));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      // The read of all four blocks fails, then that of the first one.
      s->inject_data_error(obj("i0.0"), Store::ReadFault::kError, 2 * (opts.read_retries + 1));
      co_await s->checkpoint();
      EXPECT_EQ(s->failure(), "");
      EXPECT_EQ(s->stats().split_moves > 0, parts);
      // crash: no close
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      ceph::bufferlist b;
      EXPECT_EQ(co_await s->read(obj("i0.0"), 0, 4096, &b), -EIO);
      b.clear();
      EXPECT_EQ(co_await s->read(obj("i0.0"), 4096, 12 << 10, &b), 0);
      EXPECT_TRUE(str(b) == v.substr(4096));
      co_await s->close();
    });
  }
}

// The read of a whole inline write fails, and those of its blocks do not: all of
// it is kept, also without checksums by block (from before format 5). There, if one
// block cannot be read, nothing tells which others are good: all are errors.
TEST_F(StoreTest, ReadErrorOfInlineDataThatPasses) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  const std::string v = mixed(16 << 10, 7);
  for (const bool parts : {true, false})
    for (const bool csums : {true, false})
      for (const bool passes : {true, false}) {
        if (csums && !passes) continue;  // (UnreadableBlockOfInlineDataLosesNoOther)
        SCOPED_TRACE((parts ? "in parts" : "whole") + std::string(csums ? ", csums" : ", no csums") +
                     (passes ? ", passes" : ", stays"));
        run([&]() -> rt::Task<void> {
          EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
          auto s = co_await open();
          if (parts) {
            co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
              for (int k = 0; k < 4; ++k) t.write(obj("i" + std::to_string(i) + "." + std::to_string(k)), 0, bl(v));
            });
          } else {
            Txn t;
            t.write(obj("i0.0"), 0, bl(v));
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
          if (!csums) s->forget_csums(ghobject_t(obj("i0.0")));
          s->inject_data_error(obj("i0.0"), Store::ReadFault::kError, (passes ? 1 : 2) * (opts.read_retries + 1));
          co_await s->checkpoint();
          EXPECT_EQ(s->failure(), "");
          EXPECT_EQ(s->stats().split_moves > 0, parts);
          // crash: no close
        });
        run([&]() -> rt::Task<void> {
          auto s = co_await open();
          if (!s) co_return;
          if (passes) {
            EXPECT_TRUE(co_await read_all(*s, obj("i0.0")) == v);
            co_await fsck_clean(*s);
          } else {
            for (int k = 0; k < 4; ++k) {
              ceph::bufferlist b;
              EXPECT_EQ(co_await s->read(obj("i0.0"), k * 4096, 4096, &b), -EIO) << k;
            }
          }
          co_await s->close();
        });
      }
}

// Inline writes from before format 5 have no checksums by block, and a piece of
// one uses all its blocks. Moved in parts it uses its own only: the others are
// free again, and stay so when the pieces go.
TEST_F(StoreTest, InlineWritesWithoutCsumsMoveInParts) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  std::map<std::string, std::string> want;
  auto check = [&](Store& s) -> rt::Task<void> {
    for (auto& [n, v] : want) EXPECT_TRUE(co_await read_all(s, obj(n)) == v) << n;
    co_await fsck_clean(s);
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
    auto s = co_await open();
    auto commit = [&](Txn t) -> rt::Task<void> {
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << s->failure();
    };
    co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
      for (int k = 0; k < 4; ++k) {
        const auto n = "i" + std::to_string(i) + "." + std::to_string(k);
        t.write(obj(n), 0, bl(want[n] = mixed(16 << 10, unsigned(i * 4 + k))));
      }
    });
    for (auto& [n, v] : want) s->forget_csums(ghobject_t(obj(n)));
    Txn t;
    t.truncate(obj("i0.0"), 1);  // one block of four is left
    want["i0.0"].resize(1);
    // Two clones, of the first two blocks and of the last, and then only they.
    t.clone_range(ghobject_t(obj("i0.1")), ghobject_t(obj("c0")), 0, 5000, 0);
    t.clone_range(ghobject_t(obj("i0.1")), ghobject_t(obj("c1")), 13000, 2000, 0);
    want["c0"] = want["i0.1"].substr(0, 5000);
    want["c1"] = want["i0.1"].substr(13000, 2000);
    co_await commit(std::move(t));
    Txn d;
    d.remove(obj("i0.1"));
    want.erase("i0.1");
    co_await commit(std::move(d));
    co_await s->checkpoint();
    EXPECT_EQ(s->failure(), "");
    EXPECT_GT(s->stats().split_moves, 0u);
    co_await check(*s);
    // crash: no close
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    co_await check(*s);
    for (const std::string n : {"c0", "c1", "i0.0"}) {
      Txn t;
      t.remove(obj(n));
      want.erase(n);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      co_await check(*s);
    }
    co_await s->close();
  });
}

// Crashes at any point of a checkpoint that moves writes in parts, with commits
// going on: images of the disk taken meanwhile open with all that was acked, and
// the commit under way in full or not at all.
TEST_F(StoreTest, CrashWhileInlineWritesMoveInParts) {
  opts.inline_max = 16 << 10;
  opts.verify_reads = true;
  opts.cache_bytes = 0;
  using Model = std::map<std::string, std::string>;
  struct Image {
    std::string path;
    Model acked, next;  // next: with the commit that was under way
  };
  std::vector<Image> images;
  size_t during = 0, writes = 0;
  const std::string first = path;
  for (int round = 0; round < 2; ++round) {
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
      auto s = co_await open();
      Model acked;
      co_await inline_into_single_blocks(*s, [&](Txn& t, int i) {
        for (int k = 0; k < 4; ++k) {
          const auto n = "i" + std::to_string(i) + "." + std::to_string(k);
          t.write(obj(n), 0, bl(acked[n] = mixed(16 << 10, unsigned(i * 4 + k + round))));
        }
      });
      Model next = acked;
      bool moved = false, stop = false;
      rt::WaitGroup wg;
      wg.add(2);
      rt::spawn_fn([&]() -> rt::Task<void> {
        co_await s->checkpoint();
        moved = true;
        wg.done();
      });
      rt::spawn_fn([&]() -> rt::Task<void> {
        for (int i = 0; !stop && i < 200; ++i, ++writes) {
          const auto n = "i0." + std::to_string(i % 4), c = "c" + std::to_string(i % 3);
          const std::string v = mixed(6000, unsigned(1000 + i));
          Txn t;  // over a part of what is being moved, and a clone of the result
          t.write(obj(n), 4096 * (i % 3), bl(v));
          t.clone(obj(n), obj(c));
          next[n].replace(4096 * (i % 3), v.size(), v);
          next[c] = next[n];
          EXPECT_EQ(co_await s->commit(std::move(t)), 0) << s->failure();
          acked = next;
        }
        wg.done();
      });
      // An image in every pass of the reactor at first, then in fewer.
      size_t taken = 0;
      for (size_t pass = 0; !moved; ++pass) {
        if (taken < 6 && pass % (1 + taken * (3 * round + 2)) == 0) {
          Image im{first + "." + std::to_string(images.size()), acked, next};
          std::filesystem::copy_file(path, im.path);
          images.push_back(std::move(im));
          ++taken;
        }
        co_await rt::Reactor::current().yield_idle(rt::Clock::duration(0));  // (after its I/O)
      }
      during += taken;
      stop = true;
      co_await wg.wait();
      EXPECT_GT(s->stats().split_moves, 0u);
      EXPECT_EQ(s->failure(), "");
      // no close
    });
  }
  EXPECT_GE(during, 8u);
  EXPECT_GT(writes, 10u);
  for (auto& im : images) {
    SCOPED_TRACE(im.path);
    path = im.path;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      Model got;
      for (auto& [n, v] : im.next)
        if (s->lookup(obj(n))) got[n] = co_await read_all(*s, obj(n));
      EXPECT_TRUE(got == im.acked || got == im.next);
      co_await fsck_clean(*s, false);  // (all data at the end)
      co_await s->checkpoint();
      for (auto& [n, v] : got) EXPECT_TRUE(co_await read_all(*s, obj(n)) == v) << n;
      co_await fsck_clean(*s);
      co_await s->close();
    });
    unlink(im.path.c_str());
  }
  path = first;
}

// Data stays right on a store kept nearly full, where the holes in old
// extents are written again at once: with clones, writes of any size and
// place, checkpoints under way, inline data, and crashes.
TEST_F(StoreTest, ReusedHolesMatchModel) {
  std::mt19937 rng(11);
  opts.verify_reads = true;
  opts.ckpt_slice_us = 0;
  opts.index_memory = 256 << 10;
  opts.log_size = 1 << 20;
  std::map<std::string, std::string> model;
  auto rnd = [&](size_t n) { return size_t(rng() % n); };
  const size_t kMax = 1 << 20;
  size_t refused = 0, done = 0;
  double fullest = 0;
  bool failed = false;  // the store: what comes after it says nothing
  for (int round = 0; round < 6 && !failed; ++round)
    run([&]() -> rt::Task<void> {
      if (round == 0) EXPECT_EQ(co_await Store::mkfs(path, 14 << 20, opts), 0);
      opts.inline_max = round % 4 == 3 ? 8192 : 0;
      opts.cache_bytes = round % 2 ? 2 << 20 : 0;
      auto s = co_await open();
      if (!s) co_return;
      for (auto& [n, v] : model) EXPECT_TRUE(co_await read_all(*s, obj(n)) == v) << n << " after a mount";
      co_await fsck_clean(*s);
      for (int i = 0; i < 1200; ++i) {
        const std::string n = "m" + std::to_string(rnd(48));
        std::string to_name = n;  // what the commit changes, and to what
        std::optional<std::string> to_data;
        Txn t;
        const size_t what = i < 300 && round == 0 ? 0 : rnd(20);
        if (what < 15 || !model.count(n)) {
          size_t len = rnd(3) ? 4096 : 1 + rnd(rnd(3) ? 20000 : 600000), at = rnd(kMax - len);
          if (rnd(5)) at = at / 4096 * 4096;
          const char c = char('a' + rnd(26));
          t.write(obj(n), at, bl(std::string(len, c)));
          auto& v = to_data.emplace(model.count(n) ? model[n] : "");
          if (v.size() < at + len) v.resize(at + len, '\0');
          v.replace(at, len, len, c);
        } else if (what == 15 && rnd(4) == 0) {
          t.remove(obj(n));
        } else if (what <= 16) {
          const size_t to = kMax / 2 + rnd(kMax / 2);
          t.truncate(obj(n), to);
          to_data = model[n];
          to_data->resize(to, '\0');
        } else {
          const std::string m = "m" + std::to_string(rnd(48));
          if (m == n) continue;
          to_name = m;
          if (what < 19) {
            t.clone(obj(n), obj(m));
            to_data = model[n];
          } else {
            const size_t off = rnd(model[n].size() + 1), len = std::min(model[n].size() - off, rnd(kMax / 2)),
                         to = rnd(kMax / 2);
            if (len == 0) continue;
            t.clone_range(ghobject_t(obj(n)), ghobject_t(obj(m)), off, len, to);
            auto& v = to_data.emplace(model.count(m) ? model[m] : "");
            if (v.size() < to + len) v.resize(to + len, '\0');
            v.replace(to, len, model[n], off, len);
          }
        }
        const int rc = co_await s->commit(std::move(t));
        if (rc == 0) {
          if (to_data) model[to_name] = std::move(*to_data);
          else model.erase(to_name);
          ++done;
        } else {
          int now = rc;
          if (rc == -ENOSPC && !model.empty()) {
            ++refused;
            Txn u;  // make room
            const auto victim = std::next(model.begin(), rnd(model.size()));
            u.remove(obj(victim->first));
            now = co_await s->commit(std::move(u));
            model.erase(victim);
          }
          if (now != 0) {
            ADD_FAILURE() << "round " << round << ", commit " << i << ": " << rc << ", then " << now
                          << "; the store: " << (s->failure().empty() ? "has not failed" : s->failure());
            failed = true;
            co_return;
          }
        }
        fullest = std::max(fullest, s->stats().used_ratio());
        if (rnd(16) == 0 && !model.empty()) {
          const auto one = std::next(model.begin(), rnd(model.size()));
          ceph::bufferlist b;
          int got;  // (not `? co_await : co_await`: gcc 14 may run both)
          if (rnd(2)) got = co_await s->read_verify(obj(one->first), &b);
          else got = co_await s->read(obj(one->first), 0, UINT64_MAX, &b);
          EXPECT_EQ(got, 0) << one->first;
          EXPECT_TRUE(str(b) == one->second) << one->first;
        }
        if (i % 300 == 299) {
          co_await s->checkpoint();
          co_await fsck_clean(*s);
        }
      }
      if (round % 3 == 2) co_await s->close();
    });
  EXPECT_GT(fullest, 0.94);  // (2.5 % of so small a store is for removals only)
  EXPECT_GT(refused, 10u);
  EXPECT_GT(done, 4000u);
}

// ---- a store full of omap (#98)

std::map<std::string, std::string> omap_of(const Store& s, const hobject_t& o) {
  std::map<std::string, std::string> got;
  if (auto on = s.lookup(o))
    s.omap_scan(*on, "", false, [&](std::string_view k, std::string_view v) {
      got.emplace(k, v);
      return true;
    });
  return got;
}

// A page with one large value stays when an entry next to it changes: before,
// each such change needed room for the largest page there was, twice.
TEST_F(StoreTest, SmallChangesDoNotRewriteLargeOmapValues) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 16 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    std::map<std::string, std::string> model;
    for (int round = 0; round < 2; ++round) {
      auto s = co_await open();
      if (!s) co_return;
      if (round == 0) {
        Txn t;
        std::map<std::string, ceph::bufferlist> kv;
        // One block with its page's header just fits, one byte more does not.
        const size_t sizes[] = {1 << 20, 4000, 4096, 5000, 100, 1 << 20, 1 << 20};
        for (size_t i = 0; i < std::size(sizes); ++i)
          kv["k" + std::to_string(i) + "5"] = bl(model["k" + std::to_string(i) + "5"] = std::string(sizes[i], char('a' + i)));
        t.omap_setkeys(obj("o"), kv);
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        co_await s->checkpoint();
      }
      auto change = [&](std::vector<std::string> put, std::vector<std::string> rm) -> rt::Task<void> {
        Txn t;
        std::map<std::string, ceph::bufferlist> kv;
        for (auto& k : put) kv[k] = bl(model[k] = "v" + k);
        if (!kv.empty()) t.omap_setkeys(obj("o"), kv);
        if (!rm.empty()) t.omap_rmkeys(obj("o"), rm);
        for (auto& k : rm) model.erase(k);
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        co_await s->checkpoint();
        EXPECT_LT(s->stats().last_ckpt_bytes, 256u << 10);
        EXPECT_TRUE(omap_of(*s, obj("o")) == model);
        for (auto& [k, v] : model) {
          ceph::bufferlist got;
          EXPECT_TRUE(s->omap_get(*s->lookup(obj("o")), k, &got) && str(got) == v) << k;
        }
        co_await fsck_clean(*s);
      };
      co_await change({"k0", "k04", "k051", "k09"}, {});  // before and after it, in its page
      co_await change({"k5", "k6", "k7"}, {});            // between two of them, and after the last
      co_await change({"k050", "k0500"}, {"k04", "k051", "none", "k0"});
      co_await change({"k55 "}, {"k5", "k6"});
      co_await change({}, {"k050", "k0500", "k09", "k55 ", "k7"});
      co_await s->close();
    }
    auto s = co_await open();
    // Overwritten and removed ones go.
    Txn t;
    t.omap_setkeys(obj("o"), {{"k05", bl(model["k05"] = "small")}});
    t.omap_rmkeys(obj("o"), {"k55"});
    model.erase("k55");
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    EXPECT_TRUE(omap_of(*s, obj("o")) == model);
    EXPECT_LT(s->stats().index_bytes, 1300u << 10);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// As an OSD on a store that fills up: each write is let in by admit(), or
// refused, and goes with a log entry; the log is trimmed; some are deletes. No
// commit that was let in, no log's and no delete is refused, whatever the omap
// is like, however many run at once, and with crashes. Then all can be deleted.
struct FullCase {
  const char* name;
  std::vector<size_t> values;  // omap value sizes; 0: data
  uint64_t size;
  double least;  // the store gets that full, at least
};
void PrintTo(const FullCase& c, std::ostream* o) { *o << c.name; }
class FullStoreTest : public StoreTest, public ::testing::WithParamInterface<FullCase> {};
INSTANTIATE_TEST_SUITE_P(
    Omap, FullStoreTest,
    ::testing::Values(FullCase{"tiny", {10, 100}, 40 << 20, 0.6},
                      FullCase{"middle", {3000, 4090, 5000, 65536}, 64 << 20, 0.8},
                      FullCase{"large", {2 << 20}, 128 << 20, 0.8},
                      FullCase{"mix", {0, 100, 65536, 1 << 20}, 128 << 20, 0.8},
                      FullCase{"data", {0}, 64 << 20, 0.8}),
    [](auto& i) { return std::string(i.param.name); });
TEST_P(FullStoreTest, MatchesModel) {
  const FullCase& c = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.index_memory = 4 << 20;
  opts.log_size = 12 << 20;
  std::mt19937 rng(98);
  auto rnd = [&](size_t n) { return size_t(rng() % n); };
  std::map<std::string, std::map<std::string, std::string>> omaps;
  std::map<std::string, std::string> datas;
  std::set<std::string> busy;
  uint64_t log_head = 0, log_tail = 0;
  size_t refused = 0, written = 0, deleted = 0;
  double fullest = 0;
  int next = 0;
  auto log_key = [](uint64_t v) {
    char b[24];
    snprintf(b, sizeof(b), "%016llu", (unsigned long long)v);
    return std::string(b);
  };
  for (int round = 0; round < 3; ++round)
    run([&]() -> rt::Task<void> {
      if (round == 0) EXPECT_EQ(co_await Store::mkfs(path, c.size, opts), 0);
      auto s = co_await open();
      if (!s) co_return;
      for (auto& [n, m] : omaps) EXPECT_TRUE(omap_of(*s, obj(n)) == m) << n;
      for (auto& [n, d] : datas) EXPECT_TRUE(co_await read_all(*s, obj(n)) == d) << n;
      co_await fsck_clean(*s);
      rt::WaitGroup wg;
      int stop = 0;
      auto client = [&]() -> rt::Task<void> {
        for (int i = 0; i < 100000 && stop < 30; ++i) {
          const bool have = !omaps.empty() || !datas.empty();
          const bool full = refused && stop > 0;
          // Near the end: overwrites, deletes, clones and new ones.
          size_t what = full && have ? rnd(8) : 7;
          std::string n = "o" + std::to_string(next++);
          if (what < 6 && have) {
            auto pick = [&](auto& m) { return std::next(m.begin(), rnd(m.size()))->first; };
            n = datas.empty() || (!omaps.empty() && rnd(2)) ? pick(omaps) : pick(datas);
          }
          if (!busy.insert(n).second) continue;
          Txn t;
          std::optional<std::map<std::string, std::string>> omap;
          std::optional<std::string> data;
          std::string to = n;
          if (omaps.count(n)) omap = omaps[n];
          if (datas.count(n)) data = datas[n];
          const bool del = what < 1 && have;
          if (del) {
            t.remove(obj(n));
            omap.reset();
            data.reset();
          } else if (what == 1 && omap) {
            to = n + "c" + std::to_string(next++);
            busy.insert(to);
            t.clone(obj(n), obj(to));
          } else {
            const size_t v = c.values[rnd(c.values.size())];
            if ((v == 0 && !omap) || data) {
              data = std::string(4096 * (1 + rnd(64)), char('a' + rnd(26)));
              t.truncate(obj(n), 0);
              t.write(obj(n), 0, bl(*data));
            } else {
              const size_t size = v ? v : 100, keys = size > 100000 ? 1 : 1 + rnd(200000 / (size + 100));
              std::map<std::string, ceph::bufferlist> kv;
              if (!omap) omap.emplace();
              for (size_t k = 0; k < keys; ++k) {
                const std::string key = "k" + std::to_string(rnd(3 * keys));
                kv[key] = bl((*omap)[key] = std::string(size, char('a' + rnd(26))));
              }
              t.omap_setkeys(obj(n), kv);
            }
          }
          store::Need need = co_await s->need(t);
          // (The log may be longer once there is room.)
          int rc = 0;
          for (;;) {
            need.set_log(log_head - log_tail >= 110 ? log_head - log_tail - 99 : 0);
            if (s->has_room(need) || (rc = co_await s->admit(need)) != 0) break;
          }
          if (rc == 0) {
            // The PG log's part, which nobody asks room for.
            t.omap_setkeys(obj("log"), {{log_key(log_head++), bl(std::string(180, 'l'))},
                                        {"info", bl(std::string(900, 'i'))}});
            if (log_head - log_tail > 110) {
              std::vector<std::string> old;
              while (log_head - log_tail > 100) old.push_back(log_key(log_tail++));
              t.omap_rmkeys(obj("log"), old);
            }
            if (data) datas[to] = *data; else datas.erase(to);
            if (omap) omaps[to] = *omap; else omaps.erase(to);
            t.need = need;
            EXPECT_EQ(co_await s->commit(std::move(t)), 0) << (del ? "a delete" : "a write") << " of " << to
                                                            << " at " << s->fullness();
            ++(del ? deleted : written);
          } else {
            EXPECT_EQ(rc, -ENOSPC);
            EXPECT_FALSE(del);
            ++refused;
            ++stop;
          }
          busy.erase(n);
          busy.erase(to);
          fullest = std::max(fullest, s->fullness());
          EXPECT_EQ(s->stats().ckpt_over, 0u);
          if (::testing::Test::HasFailure()) co_return;
        }
      };
      const int clients = round == 1 ? 1 : 16;
      wg.add(clients);
      for (int i = 0; i < clients; ++i)
        rt::spawn_fn([&]() -> rt::Task<void> {
          co_await client();
          wg.done();
        });
      co_await wg.wait();
      if (round == 0) co_return;  // a crash
      if (round == 2) {           // the way out
        for (auto* m : {&omaps}) {
          for (auto& [n, v] : *m) {
            Txn t;
            t.remove(obj(n));
            EXPECT_TRUE((co_await s->need(t)).frees());
            EXPECT_EQ(co_await s->admit(co_await s->need(t)), 0);
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
          m->clear();
        }
        for (auto& [n, v] : datas) {
          Txn t;
          t.remove(obj(n));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        datas.clear();
        co_await s->checkpoint();
        EXPECT_LT(s->fullness(), 0.1);
        co_await fsck_clean(*s);
      }
      co_await s->close();
    });
  EXPECT_GT(fullest, c.least);
  EXPECT_GT(refused, 10u);
  EXPECT_GT(written, 50u);
  EXPECT_GT(deleted, 5u);
  std::cout << c.name << ": " << written << " written, " << refused << " refused, " << deleted << " deleted, "
            << fullest << " full at most" << std::endl;
}

// A transaction that removes a key and sets others is no delete: the room that is
// kept for those is not for it, and it is refused before its commit would fail.
TEST_F(StoreTest, ARemovedKeyMakesNoDelete) {
  run([&]() -> rt::Task<void> {
    opts.log_size = 16 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    auto s = co_await open();
    auto need = [&](auto fill) -> rt::Task<store::Need> {
      Txn t;
      fill(t);
      co_return co_await s->need(t);
    };
    const auto small = bl(std::string(10, 'v')), kib15 = bl(std::string(15000, 'v'));
    EXPECT_TRUE((co_await need([&](Txn& t) { t.remove(obj("a")); })).frees());
    EXPECT_TRUE((co_await need([&](Txn& t) { t.omap_rmkeys(obj("a"), {"k"}); })).frees());
    EXPECT_TRUE((co_await need([&](Txn& t) { t.omap_rmkeyrange(obj("a"), "a", "z"); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.remove(obj("a")); t.touch(obj("a")); t.setattr(obj("a"), "_x", bl("")); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.remove(obj("a")); t.setattr(obj("a"), "_@snapset", small); })).frees());
    // A delete that leaves the list of its clones.
    EXPECT_TRUE((co_await need([&](Txn& t) { t.remove(obj("a")); t.touch(obj("a")); t.setattr(obj("a"), "@snapset", small); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.omap_rmkeys(obj("a"), {"k"}); t.omap_setkeys(obj("a"), {{"j", small}}); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.omap_rmkeys(obj("a"), {"k"}); t.setattr(obj("a"), "x", small); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.omap_rmkeys(obj("a"), {"k"}); t.touch(obj("a")); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.omap_rmkeys(obj("a"), {"k"}); t.omap_setheader(obj("a"), small); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.remove(obj("a")); t.omap_setkeys(obj("a"), {{"j", small}}); })).frees());
    EXPECT_FALSE((co_await need([&](Txn& t) { t.remove(obj("a")); t.write(obj("a"), 0, small); })).frees());

    int n = 0;
    for (;; ++n) {
      Txn t;
      t.write(obj("f" + std::to_string(n)), 0, bl(std::string(1 << 20, 'f')));
      if (co_await s->admit(co_await s->need(t)) != 0) break;
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int refused = 0;
    for (int i = 0; i < 4000 && refused < 20 && !::testing::Test::HasFailure(); ++i) {
      Txn t;
      t.omap_rmkeys(obj("m"), {"none"});
      t.omap_setkeys(obj("m"), {{"k" + std::to_string(i), kib15}});
      const auto need = co_await s->need(t);
      if (co_await s->admit(need) != 0) { ++refused; continue; }
      t.need = need;
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i << " at " << s->fullness();
    }
    EXPECT_EQ(refused, 20);
    // Nor does a delete of an empty object that comes back with an attribute.
    refused = 0;
    for (int i = 0; i < 4000 && refused < 5 && !::testing::Test::HasFailure(); ++i) {
      const auto o = obj("e" + std::to_string(i));
      Txn t;
      t.remove(o);
      t.touch(o);
      t.setattr(o, "_x", kib15);
      const auto need = co_await s->need(t);
      if (co_await s->admit(need) != 0) { ++refused; continue; }
      t.need = need;
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i << " at " << s->fullness();
    }
    EXPECT_EQ(refused, 5);
    // Commits that asked nobody, as a replica's, until one is refused. What is
    // left then is for deletes: a key that goes as well opens no door to it.
    int rc = 0;
    for (int i = 0; rc == 0 && i < 4000; ++i) {
      Txn t;
      t.omap_setkeys(obj("m"), {{"n" + std::to_string(i), kib15}});
      rc = co_await s->commit(std::move(t));
    }
    EXPECT_EQ(rc, -ENOSPC);
    for (int i = 0; i < 5; ++i) {
      Txn t;
      t.omap_rmkeys(obj("m"), {"none"});
      t.omap_setkeys(obj("m"), {{"r" + std::to_string(i), kib15}});
      EXPECT_EQ(co_await s->commit(std::move(t)), -ENOSPC) << i;
    }
    for (int i = 0; i < n; ++i) {
      Txn t;
      t.remove(obj("f" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i;
    }
    co_await s->checkpoint();
    EXPECT_LT(s->fullness(), 0.5);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// What a store says of itself when small writes are refused: that it is full.
// used_ratio() did not count what the index needs.
TEST_F(StoreTest, FullnessCountsWhatTheIndexNeeds) {
  for (size_t value : {100, 65536, 3 << 20}) {
    SCOPED_TRACE(value);
    run([&]() -> rt::Task<void> {
      opts.idle_ckpt_ms = 0;
      opts.log_size = 16 << 20;
      EXPECT_EQ(co_await Store::mkfs(path, 160 << 20, opts), 0);
      auto s = co_await open();
      EXPECT_GE(s->fullness(), s->used_ratio());
      EXPECT_LT(s->fullness(), 0.05);
      const size_t keys = std::max<size_t>(1, 40000 / value);
      double before = 0;
      for (int i = 0;; ++i) {
        std::map<std::string, ceph::bufferlist> kv;
        for (size_t k = 0; k < keys; ++k) kv[std::to_string(rand()) + "." + std::to_string(k)] = bl(std::string(value, 'v'));
        Txn t;
        t.omap_setkeys(obj("o" + std::to_string(i)), kv);
        if (co_await s->admit(co_await s->need(t)) != 0) break;
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        if (::testing::Test::HasFailure()) co_return;
        before = s->fullness();
      }
      // The next small ones: refused only when the store says it is full.
      for (int i = 0;; ++i) {
        Txn t;
        t.omap_setkeys(obj("s" + std::to_string(i)), {{"k", bl(std::string(17 << 10, 's'))}});
        if (co_await s->admit(co_await s->need(t)) != 0) break;
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      std::cout << value << ": " << before << " when refused, then " << s->fullness() << ", used " << s->used_ratio()
                << std::endl;
      EXPECT_GT(s->fullness(), 0.97);
      EXPECT_DOUBLE_EQ(s->stats().fullness, s->fullness());
      const double full = s->fullness();
      co_await s->close();
      s = co_await open();  // the same for the next build that starts on it
      EXPECT_NEAR(s->fullness(), full, 0.02);
      co_await s->close();
    });
  }
}

// Clients' writes stop when fullness() is past the failsafe ratio, and it is
// looked at while they run: it must not be far ahead of what the store takes in
// the end. A store of omap with small values said full at less than half, by what
// its changes took in memory, and counted them twice while a checkpoint ran.
// Keys in order fill their leaves. Those that come in any order, to omaps that
// are there, fall into full ones, and each parts one: a page more for a few bytes.
class FullnessUnderLoadTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, bool>> {};
INSTANTIATE_TEST_SUITE_P(Omap, FullnessUnderLoadTest,
                         ::testing::Combine(::testing::Values(1, 100, 4000, 65536), ::testing::Bool()));
TEST_P(FullnessUnderLoadTest, IsNotFarAheadOfWhatIsThere) {
  const size_t value = std::get<0>(GetParam());
  const bool any_order = std::get<1>(GetParam());
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 384 << 20;  // as large as the rest, as a small OSD has it: few checkpoints
    EXPECT_EQ(co_await Store::mkfs(path, 768 << 20, opts), 0);
    auto s = co_await open();
    int next = 0;
    std::mt19937 rng(value);
    double most = 0;
    const int keys = std::min<int>(1000, (1 << 20) / value);
    // 32 writers. (Values of a byte take long.)
    const double enough = value == 1 ? 0.2 : 0.45;
    for (double at = 0; at < enough && next < 20000 && !HasFailure();) {
      rt::WaitGroup wg;
      wg.add(32);
      for (int w = 0; w < 32; ++w)
        rt::spawn_fn([&]() -> rt::Task<void> {
          for (int i = 0; i < 4; ++i) {
            Txn t;
            std::map<std::string, ceph::bufferlist> kv;
            char k[24];
            for (int j = 0; j < keys; ++j) {
              snprintf(k, sizeof k, "%08x-%05d", any_order ? unsigned(rng()) : next, j);
              kv[k] = bl(std::string(value, 'v'));
            }
            t.omap_setkeys(obj("o" + std::to_string(any_order ? next % 8 : next)), std::move(kv));
            ++next;
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
            most = std::max(most, s->fullness());
          }
          wg.done();
        });
      co_await wg.wait();
      if (most < 0.25) continue;
      const double before = std::max(most, s->fullness());
      co_await s->checkpoint();
      co_await s->checkpoint();
      at = s->fullness();
      EXPECT_LT(before, at + 0.10) << next << " writes";
      EXPECT_GT(before, at - 0.10) << next << " writes";
      most = 0;
    }
    std::cout << value << ": " << next << " writes, fullness " << s->fullness() << std::endl;
    EXPECT_GT(s->fullness(), enough - 0.05);
    co_await s->close();
  });
}

// Writes of many omap keys are refused near the end only, as few large ones:
// keys that go into one leaf count as one. At two blocks a key, a store a third
// full refused 40000 of them. And what is kept for a checkpoint is enough, also
// for keys all over an omap that the checkpoint before has just parted.
class ManyKeysTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, bool>> {};
INSTANTIATE_TEST_SUITE_P(Omap, ManyKeysTest,
                         ::testing::Combine(::testing::Values(7, 8, 1000, 10000, 40000), ::testing::Bool()));
TEST_P(ManyKeysTest, AreRefusedNearTheEndOnly) {
  const auto [keys, scattered] = GetParam();
  run([&, keys = keys, scattered = scattered]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 32 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, keys < 100 ? 80 << 20 : 160 << 20, opts), 0);
    auto s = co_await open();
    std::mt19937 rng(keys);
    std::map<std::string, std::string> model;  // of "hot"
    double at = 0;
    for (int i = 0; i < 200000; ++i) {
      // New objects, or keys all over one.
      const std::string o = scattered && i % 2 ? "hot" : "o" + std::to_string(i);
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 0; k < keys; ++k) {
        const std::string key = "k" + std::to_string(o == "hot" ? rng() % (keys < 100 ? 3000 : 60000) : k);
        const std::string v(keys < 100 ? 2000 : 100, char('a' + rng() % 26));
        kv[key] = bl(v);
      }
      Txn t;
      t.omap_setkeys(obj(o), kv);
      int rc = 0;
      store::Need n;
      for (;;) {
        n = co_await s->need(t);
        if (s->has_room(n) || (rc = co_await s->admit(n)) != 0) break;
      }
      if (rc != 0) {
        EXPECT_EQ(rc, -ENOSPC);
        EXPECT_TRUE(s->could_fit(n));
        at = s->fullness();
        break;
      }
      t.need = n;
      if (o == "hot")
        for (auto& [k, v] : kv) model[k] = v.to_str();
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      EXPECT_EQ(s->stats().ckpt_over, 0u);
      if (::testing::Test::HasFailure()) co_return;
      if (i % 7 == 3) rt::spawn_fn([&s]() -> rt::Task<void> { co_await s->checkpoint(); });
    }
    std::cout << keys << (scattered ? " scattered" : "") << " keys: refused at " << at << std::endl;
    EXPECT_GT(at, 0.75);
    if (scattered) EXPECT_TRUE(omap_of(*s, obj("hot")) == model);
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().ckpt_over, 0u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}
TEST_F(StoreTest, WriteLargerThanTheStoreDoesNotFit) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    store::Need n;
    EXPECT_TRUE(s->could_fit(n));
    n.blocks = 1024;
    EXPECT_TRUE(s->could_fit(n));
    n.blocks = 16384;
    EXPECT_FALSE(s->could_fit(n));
    n.blocks = 0;
    n.bytes = 60 << 20;
    EXPECT_FALSE(s->could_fit(n));
    co_await s->close();
  });
}

// What a clone was let in with counts from the moment it is committed, while it
// still reads what it copies, and only until it is in the index: many at once,
// with the index out of memory, get in while there is room, and none fails.
TEST_F(StoreTest, ClonesAtOnceDoNotGetTheSameRoom) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 32 << 20;
    opts.index_memory = 2 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 160 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 10; ++i) {
      Txn t;
      t.omap_setkeys(obj("o"), {{"k" + std::to_string(i), bl(std::string(1 << 20, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    int in = 0, out = 0;
    rt::WaitGroup wg;
    wg.add(24);
    for (int i = 0; i < 24; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.clone(obj("o"), obj("c" + std::to_string(i)));
        const store::Need n = co_await s->need(t);
        EXPECT_TRUE(n.clones);
        if (co_await s->admit(n) == 0 && s->has_room(n)) {
          ++in;
          t.need = n;
          const int rc = co_await s->commit(std::move(t));
          EXPECT_EQ(rc, 0) << i;
        } else {
          ++out;
        }
        wg.done();
      });
    co_await wg.wait();
    EXPECT_GE(in, 3);
    EXPECT_GT(out, 0);
    // Nothing is held any more: one that fits by itself gets in.
    co_await s->checkpoint();
    co_await s->checkpoint();
    for (int i = 0; i < 24; ++i) {
      Txn t;
      t.remove(obj("c" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    Txn t;
    t.clone(obj("o"), obj("again"));
    EXPECT_EQ(co_await s->admit(co_await s->need(t)), 0);
    co_await s->close();
  });
}

// close() while others wait in admit(): they get -ESHUTDOWN, and it ends.
TEST_F(StoreTest, AdmitEndsWhenTheStoreCloses) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 16 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0;; ++i) {
      Txn t;
      t.omap_setkeys(obj("o" + std::to_string(i)), {{"k", bl(std::string(1 << 20, 'v'))}});
      if (co_await s->commit(std::move(t)) != 0) break;
    }
    // A commit that waits for room keeps the queue from getting empty.
    int left = 6;
    rt::WaitGroup wg;
    wg.add(left);
    for (int i = 0; i < 6; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        store::Need n;
        n.keys = i < 3 ? 1 << 20 : 1;  // (no room for so many, ever)
        n.removes = i % 2;
        n.blocks = i % 2 ? 0 : 100000;
        for (int rc = 0; rc != -ESHUTDOWN;) {
          rc = co_await s->admit(n);
          EXPECT_TRUE(rc == 0 || rc == -ENOSPC || rc == -ESHUTDOWN) << rc;
          if (rc != -ESHUTDOWN) co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(200));
        }
        --left;
        wg.done();
      });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    co_await s->close();
    co_await wg.wait();
    EXPECT_EQ(left, 0);
  });
}

// A clone copies the omap: that takes room too. It was counted as one entry,
// and the checkpoint then found no space, which stops the store for good.
TEST_F(StoreTest, CloneOfALargeOmapNeedsRoom) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 16 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 28; ++i) {
      Txn t;
      t.omap_setkeys(obj("o"), {{"k" + std::to_string(i), bl(std::string(1 << 20, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int clones = 0, rc = 0;
    for (; clones < 20 && rc == 0; ++clones) {
      Txn t;
      t.clone(obj("o"), obj("c" + std::to_string(clones)));
      const store::Need n = co_await s->need(t);
      EXPECT_GT(n.bytes, 28u << 20);
      EXPECT_FALSE(n.frees());
      const int may = co_await s->admit(n);
      rc = co_await s->commit(std::move(t));
      if (may == 0) EXPECT_EQ(rc, 0);
    }
    EXPECT_EQ(rc, -ENOSPC);
    EXPECT_GE(clones, 2);
    co_await s->checkpoint();
    Txn t;
    t.remove(obj("c0"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);  // the store still runs
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A clone of more omap than the index's cache holds: commit() looked for all of
// it in memory again and again, and the store stood still.
TEST_F(StoreTest, CloneOfMoreOmapThanTheCacheHolds) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 4 << 20;
    opts.index_memory = 2 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    std::map<std::string, std::string> model;
    for (int i = 0; i < 12; ++i) {
      Txn t;
      const std::string k = "k" + std::to_string(i + 10);
      t.omap_setkeys(obj("o"), {{k, bl(model[k] = std::string(500 << 10, char('a' + i)))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    rt::WaitGroup wg;  // at once, so that some wait for memory
    wg.add(3);
    for (int i = 0; i < 3; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.clone(obj("o"), obj("c" + std::to_string(i)));
        const int rc = co_await s->commit(std::move(t));
        EXPECT_EQ(rc, 0);
        wg.done();
      });
    co_await wg.wait();
    for (int i = 0; i < 3; ++i) EXPECT_TRUE(omap_of(*s, obj("c" + std::to_string(i))) == model);
    co_await s->close();
  });
}

// Deleted omap gives its space back with no write after it: on a full cluster
// there is none, as the clients wait until it is no longer full.
TEST_F(StoreTest, DeletedOmapIsFreeSoonOnAnIdleStore) {
  run([&]() -> rt::Task<void> {
    opts.log_size = 16 << 20;
    opts.idle_ckpt_ms = 50;
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    int n = 0;
    for (;; ++n) {
      Txn t;
      t.omap_setkeys(obj("o" + std::to_string(n)), {{"k", bl(std::string(500000, 'v'))}});
      if (co_await s->admit(co_await s->need(t)) != 0) break;
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_GT(s->fullness(), 0.9);
    for (int i = 0; i < n; ++i) {
      Txn t;
      t.remove(obj("o" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (int i = 0; i < 100 && s->fullness() > 0.1; ++i)
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    EXPECT_LT(s->fullness(), 0.1);
    // Also on a store with much room: the last deletes of many find it so.
    for (int i = 0; i < 30; ++i) {
      Txn t;
      t.omap_setkeys(obj("o" + std::to_string(i)), {{"k", bl(std::string(500000, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    EXPECT_GT(s->fullness(), 0.2);
    EXPECT_LT(s->fullness(), 0.5);
    for (int i = 0; i < 30; ++i) {
      Txn t;
      if (i % 2) t.remove(obj("o" + std::to_string(i)));
      else t.omap_clear(obj("o" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (int i = 0; i < 100 && s->fullness() > 0.1; ++i)
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    EXPECT_LT(s->fullness(), 0.1);
    // Then it rests.
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(150));
    const uint64_t c = s->stats().checkpoints;
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(300));
    EXPECT_EQ(s->stats().checkpoints, c);
    co_await s->close();
  });
}

// A store that commit() alone filled to the brim, as older builds do: it says
// that it is full, lets no write in, and can be emptied.
TEST_F(StoreTest, StoreAlreadyFullCanBeEmptied) {
  run([&]() -> rt::Task<void> {
    opts.idle_ckpt_ms = 0;
    opts.log_size = 16 << 20;
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    int n = 0;
    {
      auto s = co_await open();
      for (int size : {1 << 20, 65536, 4096, 100})
        for (;; ++n) {
          Txn t;
          t.omap_setkeys(obj("o" + std::to_string(n)), {{"k", bl(std::string(size, 'v'))}});
          if (co_await s->commit(std::move(t)) != 0) break;
        }
      // crash
    }
    auto s = co_await open();
    EXPECT_GT(s->fullness(), 0.97);
    store::Need w;
    w.blocks = 1;
    w.keys = 2;
    EXPECT_FALSE(s->has_room(w));
    EXPECT_FALSE(s->has_room(w));
    EXPECT_EQ(co_await s->admit(w), -ENOSPC);
    // The OSD's maps still go in, each with the removal of an old one
    // (Osd::store_map()): it stops if not.
    const hobject_t maps(object_t("nvosd_osdmaps"), "", CEPH_NOSNAP, 0, -1, "");
    for (int e = 0; e < 5; ++e) {
      Txn t;
      t.touch(maps);
      t.omap_setkeys(maps, {{"m" + std::to_string(e), bl(std::string(10000, 'm'))}});
      t.omap_rmkeyrange(maps, "m0", "m" + std::to_string(e));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "map " << e;
    }
    const ghobject_t log = ghobject_t::make_pgmeta(1, 0, shard_id_t::NO_SHARD);
    for (int i = 0; i < n; ++i) {
      Txn t;
      t.remove(obj("o" + std::to_string(i)));
      t.omap_setkeys(log, {{std::to_string(i), bl(std::string(180, 'l'))}});
      EXPECT_EQ(co_await s->admit(co_await s->need(t)), 0);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i;
      if (::testing::Test::HasFailure()) co_return;
    }
    co_await s->checkpoint();
    EXPECT_LT(s->fullness(), 0.1);
    EXPECT_EQ(co_await s->admit(w), 0);
    co_await s->close();
    EXPECT_EQ(co_await s->admit(w), -ESHUTDOWN);
  });
}

// An inverted range, and a clone of the object in the same transaction.
TEST_F(StoreTest, OmapRmRangeInvertedThenClone) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn t;
    std::map<std::string, ceph::bufferlist> kv;
    for (char c = 'a'; c <= 'z'; ++c) kv[std::string(1, c)] = bl("v");
    t.omap_setkeys(obj("a"), kv);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn t2;
    t2.omap_rmkeyrange(obj("a"), "f", "c");
    t2.clone(obj("a"), obj("b"));
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    EXPECT_EQ(omap(*s, obj("b")).size(), 26u);
    EXPECT_EQ(omap(*s, obj("a")).size(), 26u);
    co_await s->close();
  });
}

// New objects as an OSD writes them, by some writers at once, and how long the
// longest commit took (#116).
struct NewObjects {
  Store& s;
  int next = 0;
  int rc = 0;               // of the first refused
  uint64_t longest_us = 0;
  bool log = false;         // with an entry in the PG log, and an old one trimmed
  static hobject_t oid(int i) {
    return hobject_t(object_t("new" + std::to_string(i)), "", CEPH_NOSNAP, uint32_t(i) * 2654435761u, 1, "");
  }
  static Txn txn(int i) {
    Txn t;
    const hobject_t o = oid(i);
    ceph::bufferlist data, attr;
    data.append(std::string(4096, char('a' + i % 26)));
    attr.append(std::string(280, 'x'));
    t.write(o, 0, data);
    t.setattr(o, "_", attr);
    return t;
  }
  rt::Task<void> write(int until, int writers = 16) {
    rt::WaitGroup wg;
    wg.add(writers);
    for (int w = 0; w < writers; ++w)
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (next < until && !rc) {
          const int i = next++;
          Txn t = txn(i);
          if (log) {
            const auto meta = ghobject_t::make_pgmeta(1, 0, shard_id_t::NO_SHARD);
            char key[32], old[32];
            std::snprintf(key, sizeof key, "%012d", i);
            std::snprintf(old, sizeof old, "%012d", i - 100);
            ceph::bufferlist entry;
            entry.append(std::string(180, 'l'));
            t.omap_setkeys(meta, {{key, entry}});
            t.omap_rmkeys(meta, {old});
          }
          const auto t0 = std::chrono::steady_clock::now();
          const int r = co_await s.commit(std::move(t));
          if (r < 0) rc = r;
          longest_us = std::max<uint64_t>(longest_us, std::chrono::duration_cast<std::chrono::microseconds>(
                                                          std::chrono::steady_clock::now() - t0).count());
        }
        wg.done();
      });
    co_await wg.wait();
  }
};

// Large objects written in small pieces have an extent for each: a small write to
// one of them does not take the room of all its extents again.
TEST_F(StoreTest, ASmallWriteDoesNotCountAllTheExtents) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    constexpr int kObjects = 40, kBlocks = 1024;
    EXPECT_EQ(co_await Store::mkfs(path, (256 + 64) << 20, opts), 0);
    auto s = co_await open();
    for (int b = 0; b < kBlocks; ++b)
      for (int i = 0; i < kObjects; i += 8) {
        Txn t;
        for (int o = i; o < i + 8; ++o) t.write(NewObjects::oid(o), uint64_t(b) * 4096, bl(std::string(4096, 'a')));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    for (int i = 0; i < 2; ++i) co_await s->checkpoint();  // (what they have freed is free)
    const double before = s->fullness();
    for (int o = 0; o < kObjects; ++o) {
      Txn t;
      t.write(NewObjects::oid(o), 0, bl(std::string(4096, 'b')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    const double grown = (s->fullness() - before) * 256 * 256;  // in blocks
    std::cout << "blocks counted for " << kObjects << " small writes: " << grown << std::endl;
    EXPECT_LT(grown, 500);  // (their extents, all of them, take some 300 in the tree)
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().ckpt_over, 0u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The room kept for a checkpoint is enough for extents, too, whatever they take in
// the tree: objects in pieces of a few bytes, of a block, and at odd places, with
// clones, until the store refuses, and overwritten there. No checkpoint takes more
// than was kept, and what was acked is there after a replay.
TEST_F(StoreTest, ManyExtentsToTheBrimFitWhatIsKept) {
  opts.log_size = 16 << 20;
  opts.idle_ckpt_ms = 0;
  for (const int kind : {0, 1, 2}) {
    SCOPED_TRACE(kind == 0 ? "blocks" : kind == 1 ? "a few bytes each" : "odd places, and clones");
    constexpr int kObjects = 13;
    constexpr uint64_t kSize = 4 << 20;
    std::vector<std::string> want(kObjects);
    std::map<std::string, std::string> clones;
    uint64_t refused = 0;
    std::mt19937 rng(kind);
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, (kind == 2 ? 96 : 66) << 20, opts), 0);
      auto s = co_await open();
      uint64_t most = 0, checkpoints = 0;
      for (int i = 0; i < 40000 && refused < 200; ++i) {
        const int o = int(rng() % kObjects);
        const uint64_t len = kind == 0 ? 4096 : kind == 1 ? 1 + rng() % 40 : 1 + rng() % 9000;
        uint64_t off = rng() % (kSize - len);
        if (kind == 0) off &= ~uint64_t(4095);
        const std::string data(len, char('a' + i % 26));
        Txn t;
        const std::string clone = "c" + std::to_string(i);
        const bool cloned = kind == 2 && i % 200 == 199 && !want[o].empty();
        if (cloned) t.clone(NewObjects::oid(o), obj(clone));
        t.write(NewObjects::oid(o), off, bl(data));
        const int rc = co_await s->commit(std::move(t));
        most = std::max(most, s->stats().ckpt_over);
        if (rc == -ENOSPC) {
          ++refused;
          continue;
        }
        EXPECT_EQ(rc, 0);
        if (rc) co_return;
        if (cloned) clones[clone] = want[o];
        if (want[o].size() < off + len) want[o].resize(off + len, 0);
        want[o].replace(off, len, data);
      }
      checkpoints = s->stats().checkpoints;
      std::cout << "kind " << kind << ": full " << s->fullness() << ", " << refused << " refused, " << checkpoints
                << " checkpoints, " << clones.size() << " clones" << std::endl;
      EXPECT_GT(refused, 0u);
      EXPECT_GT(checkpoints, 3u);
      EXPECT_EQ(most, 0u);
      // Dropped without a close.
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      for (int o = 0; o < kObjects; ++o)
        if (co_await read_all(*s, NewObjects::oid(o)) != want[o]) ADD_FAILURE() << "object " << o;
      for (auto& [c, data] : clones)
        if (co_await read_all(*s, obj(c)) != data) ADD_FAILURE() << "clone " << c;
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().ckpt_over, 0u);
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// Small overwrites of large objects on a store half full, with the PG logs of an
// OSD: nothing grows, and much more is free than what comes while a checkpoint
// runs, on an OSD some 4.4 % of the store. No commit waits, even if the checkpoint
// does not get on at all meanwhile.
TEST_F(StoreTest, SmallOverwritesOnAHalfFullStoreDoNotWait) {
  opts.log_size = 64 << 20;
  opts.ckpt_at = 0.9;
  opts.idle_ckpt_ms = 0;
  opts.index_memory = 256 << 20;
  Store* store = nullptr;
  bool hold = false, held = false;
  opts.hold_ckpt = [&] {
    if (!hold) return false;
    held = true;                          // its changes are frozen
    return store->stats().waiting == 0;  // (one that waits would wait for good)
  };
  run([&]() -> rt::Task<void> {
    constexpr int kObjects = 60, kBlocks = 1024, kWriters = 64, kPgs = 32, kLog = 50000;
    EXPECT_EQ(co_await Store::mkfs(path, (512 + 64) << 20, opts), 0);
    auto s = co_await open();
    store = s.get();
    for (int i = 0; i < kObjects; ++i) {
      Txn t;
      t.write(NewObjects::oid(i), 0, bl(std::string(kBlocks * 4096, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    std::mt19937 rng(1);
    int next = 0, rc = 0;
    double fullest = 0;
    auto write = [&](int until) -> rt::Task<void> {
      rt::WaitGroup wg;
      wg.add(kWriters);
      for (int w = 0; w < kWriters; ++w)
        rt::spawn_fn([&]() -> rt::Task<void> {
          while (next < until && !rc) {
            const int i = next++;
            Txn t;
            char key[32];
            std::snprintf(key, sizeof key, "%012d", i);
            const auto log = [](int i) { return ghobject_t::make_pgmeta(1, i % kPgs, shard_id_t::NO_SHARD); };
            t.omap_setkeys(log(i), {{key, bl(std::string(180, 'l'))}});
            std::snprintf(key, sizeof key, "%012d", i - kLog);
            if (i >= kLog) t.omap_rmkeys(log(i - kLog), {key});
            t.write(NewObjects::oid(int(rng() % kObjects)), (rng() % kBlocks) * 4096, bl(std::string(4096, 'b')));
            if (int r = co_await s->commit(std::move(t)); r < 0) rc = r;
            fullest = std::max(fullest, s->fullness());
          }
          wg.done();
        });
      co_await wg.wait();
    };
    co_await write(60000);  // (each block is an extent of its own after a while)
    for (int round = 0; round < 3; ++round) {
      co_await s->checkpoint();
      co_await write(next + 15000);  // (one starts by itself once an eighth of the store waits for it)
      const auto before = s->stats();
      hold = true;
      rt::WaitGroup ck;
      ck.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        co_await s->checkpoint();
        ck.done();
      });
      while (!held) co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(100));
      co_await write(next + 5750);
      const auto st = s->stats();
      std::cout << "full " << fullest << ", " << st.room_waits - before.room_waits << " waits for room" << std::endl;
      EXPECT_EQ(st.checkpoints, before.checkpoints) << "the checkpoint is over";
      // (Since the checkpoint began: 60000 writes at once can wait, if the drive is slow with one then.)
      EXPECT_EQ(st.room_waits, before.room_waits);
      hold = held = false;
      co_await ck.wait();
    }
    const auto st = s->stats();
    EXPECT_EQ(rc, 0);
    EXPECT_LT(fullest, 0.6);
    EXPECT_EQ(st.ckpt_over, 0u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Filled to the brim by many at once, with deletes in between, a third deleted,
// and filled again; dropped without a close each time. No checkpoint takes more
// than was kept for its pages, what was acked is there, and a store at the brim
// does not checkpoint for every commit.
TEST_F(StoreTest, FilledToTheBrimByManyAtOnce) {
  opts.log_size = 16 << 20;
  opts.ckpt_slice_us = 0;
  std::set<int> there;
  int next = 0;
  auto name = NewObjects::oid;
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0); });
  for (int round = 0; round < 3; ++round)
    run([&]() -> rt::Task<void> {
      std::mt19937 rng(round);
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().objects, there.size());
      for (int i : there) {
        const std::string data = co_await read_all(*s, name(i));
        if (data != std::string(4096, char('a' + i % 26))) ADD_FAILURE() << "object " << i;
      }
      co_await fsck_clean(*s);
      bool full = false;
      double fullest = 0;
      rt::WaitGroup wg;
      wg.add(16);
      for (int c = 0; c < 16; ++c)
        rt::spawn_fn([&]() -> rt::Task<void> {
          while (!full) {
            const bool del = rng() % 5 == 0 && !there.empty();
            Txn t;
            int i = next;
            if (del) {
              auto it = there.lower_bound(int(rng() % next));
              i = it == there.end() ? *there.begin() : *it;
              there.erase(i);
              t.remove(name(i));
            } else {
              t = NewObjects::txn(next++);
            }
            const int rc = co_await s->commit(std::move(t));
            fullest = std::max(fullest, s->fullness());
            EXPECT_EQ(s->stats().ckpt_over, 0u);
            if (rc == 0 && !del) there.insert(i);
            if (rc == 0) continue;
            EXPECT_EQ(rc, -ENOSPC);
            EXPECT_FALSE(del) << "a delete was refused";
            full = true;
          }
          wg.done();
        });
      co_await wg.wait();
      EXPECT_GT(fullest, 0.95);
      const auto before = s->stats();
      int n = 0;
      for (auto it = there.begin(); it != there.end();) {
        if (n++ % 3) {
          ++it;
          continue;
        }
        Txn t;
        t.remove(name(*it));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        it = there.erase(it);
        if (::testing::Test::HasFailure()) co_return;
      }
      const auto st = s->stats();
      std::cout << "round " << round << ": " << n << " objects at the brim (" << fullest << "), " << before.checkpoints
                << " checkpoints; " << st.checkpoints - before.checkpoints << " for the deletes" << std::endl;
      EXPECT_LT(st.checkpoints - before.checkpoints, uint64_t(n / 30));
      EXPECT_EQ(st.ckpt_over, 0u);
      // Dropped without a close.
    });
}

// close() while commits wait for what a checkpoint gives back, the log or free
// space: all of them go in, and are there afterwards. Nobody counts as waiting then.
TEST_F(StoreTest, CloseWhileCommitsWaitForACheckpoint) {
  opts.idle_ckpt_ms = 0;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold; };
  for (const bool log : {false, true}) {
    SCOPED_TRACE(log ? "log" : "free space");
    opts.log_size = log ? 8 << 20 : 32 << 20;
    std::vector<int> rc(log ? 900 : 60, 1);
    const size_t each = log ? 12 << 10 : 1 << 20;
    auto name = [](int i) { return obj("c" + std::to_string(i)); };
    auto waited = [&](const store::StoreStats& st) { return log ? st.log_wait_us : st.room_wait_us; };
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, log ? 256 << 20 : 128 << 20, opts), 0);
      auto s = co_await open();
      NewObjects w{*s};
      co_await w.write(3000);
      for (const bool there : {true, false}) {  // room that only the checkpoint gives back
        Txn t;
        if (there) t.write(obj("gone"), 0, bl(std::string(log ? 4096 : 45 << 20, 'g')));
        else t.remove(obj("gone"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      hold = true;
      rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); });
      const auto before = s->stats();
      for (int i = 0; i < int(rc.size()); ++i)
        rt::spawn_fn([&, i]() -> rt::Task<void> {
          Txn t;
          if (log) t.omap_setkeys(name(i), {{"k", bl(std::string(each, char('a' + i % 26)))}});
          else t.write(name(i), 0, bl(std::string(each, char('a' + i % 26))));
          rc[i] = co_await s->commit(std::move(t));
        });
      while (!s->stats().waiting && rc.back() == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      EXPECT_EQ(rc.back(), 1);  // they wait
      hold = false;
      co_await s->close();
      EXPECT_EQ(std::count(rc.begin(), rc.end(), 0), int(rc.size()));
      EXPECT_EQ(s->stats().waiting, 0u);
      EXPECT_GT(waited(s->stats()), waited(before));
      s.reset();
      s = co_await open();
      for (int i = 0; i < int(rc.size()); ++i) {
        const std::string want(each, char('a' + i % 26));
        if (log) EXPECT_EQ(omap(*s, name(i))["k"], want) << i;
        else EXPECT_EQ(co_await read_all(*s, name(i)), want) << i;
      }
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// A write fails while commits wait for a checkpoint, for the log or for free space: each
// ends with EIO, close() returns, and what was acked is there.
TEST_F(StoreTest, FailedWriteWhileCommitsWait) {
  struct NoWrites {
    rlimit old;
    sighandler_t sig = signal(SIGXFSZ, SIG_IGN);
    NoWrites() {
      getrlimit(RLIMIT_FSIZE, &old);
      rlimit none{0, old.rlim_max};
      setrlimit(RLIMIT_FSIZE, &none);
    }
    ~NoWrites() {
      setrlimit(RLIMIT_FSIZE, &old);
      signal(SIGXFSZ, sig);
    }
  };
  opts.idle_ckpt_ms = 0;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold; };
  for (const bool log : {false, true}) {
    SCOPED_TRACE(log ? "log" : "free space");
    opts.log_size = log ? 8 << 20 : 32 << 20;
    std::vector<int> rc(log ? 900 : 60, 1);
    const size_t each = log ? 12 << 10 : 1 << 20;
    auto name = [](int i) { return obj("c" + std::to_string(i)); };
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, log ? 256 << 20 : 128 << 20, opts), 0);
      auto s = co_await open();
      NewObjects w{*s};
      co_await w.write(3000);
      for (const bool there : {true, false}) {  // room that only the checkpoint gives back
        Txn t;
        if (there) t.write(obj("gone"), 0, bl(std::string(log ? 4096 : 45 << 20, 'g')));
        else t.remove(obj("gone"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      hold = true;
      rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); });
      const auto before = s->stats();
      auto waits = [&] {
        const auto st = s->stats();
        return log ? st.log_waits - before.log_waits : st.room_waits - before.room_waits;
      };
      rt::WaitGroup wg;
      wg.add(int(rc.size()));
      for (int i = 0; i < int(rc.size()); ++i)
        rt::spawn_fn([&, i]() -> rt::Task<void> {
          Txn t;
          if (log) t.omap_setkeys(name(i), {{"k", bl(std::string(each, char('a' + i % 26)))}});
          else t.write(name(i), 0, bl(std::string(each, char('a' + i % 26))));
          rc[i] = co_await s->commit(std::move(t));
          wg.done();
        });
      while (!waits() && rc.back() == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      EXPECT_EQ(rc.back(), 1);  // they wait
      {
        NoWrites none;
        hold = false;
        co_await wg.wait();
      }
      EXPECT_EQ(rc.back(), -EIO);
      for (int r : rc) EXPECT_TRUE(r == 0 || r == -EIO) << r;
      EXPECT_EQ(s->stats().waiting, 0u);
      EXPECT_GT(log ? s->stats().log_wait_us - before.log_wait_us : s->stats().room_wait_us - before.room_wait_us, 0u);
      co_await s->close();
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      for (int i = 0; i < int(rc.size()); ++i) {
        if (rc[i]) continue;
        const std::string want(each, char('a' + i % 26));
        if (log) EXPECT_EQ(omap(*s, name(i))["k"], want) << i;
        else EXPECT_EQ(co_await read_all(*s, name(i)), want) << i;
      }
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// The power goes at each write of a checkpoint that commits wait for: each piece
// of inline data, of the pages, of the bitmap, and the header, once lost and once
// torn in a sector; and at some of the commits' writes meanwhile. All after it is
// lost. And once that write is late: those that the store sends while it is under
// way get to the disk, and it does not. What was acked is there, nothing in part,
// and nothing else has changed.
TEST_F(StoreTest, CutAtEachWriteOfACheckpointThatCommitsWaitFor) {
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.inline_max = 4096;
  opts.ckpt_piece = 64 << 10;
  enum { kLost, kTorn, kLate, kWaiting, kPassed };
  constexpr int kOld = 30;
  constexpr size_t kOldSize = 256 << 10;
  auto pattern = [](int i, size_t n) { return std::string(n, char('a' + i % 26)); };
  auto old_name = [](int i) { return obj("old" + std::to_string(i)); };
  auto new_name = [](int i) { return obj("c" + std::to_string(i)); };
  int pages_passed = 0, commits_passed = 0;
  for (const bool log : {false, true}) {
    SCOPED_TRACE(log ? "log" : "free space");
    opts.cut_write = {};
    opts.ckpt_write_mbps = 0;
    opts.log_size = log ? 4 << 20 : 8 << 20;
    const int commits = log ? 120 : 40;
    const size_t data = log ? 3000 : 256 << 10, omap_len = log ? 30 << 10 : 500;
    const std::string before = path + ".before";
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
      auto s = co_await open();
      for (int i = 0; i < kOld; ++i) {
        Txn t;
        t.write(old_name(i), 0, bl(pattern(i, kOldSize)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();
      std::filesystem::copy_file(path, before, std::filesystem::copy_options::overwrite_existing);
      co_await s->close();
    });
    opts.ckpt_write_mbps = 200;
    using Write = StoreOptions::Write;
    std::map<Write, std::array<int, 5>> cuts;  // lost, torn, late; with a commit waiting; writes that passed a late one
    // (Which write is the 5th of all differs from run to run, but not what the first
    // of a kind is.)
    const Write kinds[] = {Write::kInline, Write::kPages, Write::kBits, Write::kHead, Write::kCommit};
    for (int k = 0; k < 15; ++k) {
      const Write kind = kinds[k / 3];
      const int how = k % 3;
      bool ended = false;  // the checkpoint was, before the cut
      for (int at = 0; !ended && !HasFailure(); at += kind == Write::kCommit ? 9 : 1) {
        SCOPED_TRACE((how == kTorn ? "torn: " : how == kLost ? "lost: " : "late: ") + std::to_string(int(kind)) + "." + std::to_string(at));
        std::filesystem::copy_file(before, path, std::filesystem::copy_options::overwrite_existing);
        std::vector<int> state(commits, 0);  // 1: sent, 2: acked
        bool armed = false, cut = false, late = false;
        int writes = 0, passed = 0;
        std::chrono::steady_clock::time_point since;
        Store* store = nullptr;
        opts.cut_write = [&](Write what, uint64_t len) -> uint64_t {
          if (len == 0 && !cut) return StoreOptions::kInFlight;  // the late one
          if (cut) return 0;
          passed += late;
          if (late || !armed || ended || what != kind || writes++ < at) return len;
          ++cuts[kind][how];
          cuts[kind][kWaiting] += store->stats().waiting > 0;
          if (how == kLate) {
            late = true;
            since = std::chrono::steady_clock::now();
            return StoreOptions::kInFlight;
          }
          cut = true;
          return how == kTorn ? std::max<uint64_t>(len / 2 / 512, 1) * 512 : 0;
        };
        run([&]() -> rt::Task<void> {
          auto s = co_await open();
          store = s.get();
          rt::WaitGroup wg;
          wg.add(300);
          for (int i = 0; i < 300; ++i)  // for the checkpoint to save, some with data in the log
            rt::spawn_fn([&, i]() -> rt::Task<void> {
              Txn t;
              t.setattr(NewObjects::oid(i), "a", bl(std::string(1000, 'x')));
              if (i % 50 == 0) t.write(NewObjects::oid(i), 0, bl(pattern(i, 3000)));
              EXPECT_EQ(co_await s->commit(std::move(t)), 0);
              wg.done();
            });
          co_await wg.wait();
          armed = true;
          wg.add(1 + 8);
          rt::spawn_fn([&]() -> rt::Task<void> {
            co_await s->checkpoint();
            ended = !cut;
            wg.done();
          });
          int next = 0, writers = 8;
          for (int w = 0; w < 8; ++w)
            rt::spawn_fn([&]() -> rt::Task<void> {
              while (next < commits && !cut && !ended) {
                const int i = next++;
                Txn t;
                if (i < kOld) t.remove(old_name(i));
                t.write(new_name(i), 0, bl(pattern(i, data)));
                t.omap_setkeys(new_name(i), {{"k", bl(pattern(i, omap_len))}});
                state[i] = 1;
                const int rc = co_await s->commit(std::move(t));
                if (cut) break;
                EXPECT_EQ(rc, 0);
                state[i] = 2;
              }
              --writers;
              wg.done();
            });
          while (!cut && (!ended || late)) {  // (the late one must not stay so for good)
            co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(100));
            if (!late) continue;
            // (Others pass it, if there is one that does not wait for this checkpoint itself.)
            const auto t = std::chrono::steady_clock::now() - since;
            const bool enough = passed > 0 || int(s->stats().waiting) >= writers;
            if (passed >= 12 || (enough && t > std::chrono::milliseconds(3)) || t > std::chrono::seconds(2)) cut = true;
          }
          cuts[kind][kPassed] += passed;
          co_await wg.wait();
          cut = true;  // dropped without a close
          co_await s->close();
        });
        opts.cut_write = {};
        run([&]() -> rt::Task<void> {
          auto s = co_await open();
          if (!s) co_return;
          for (int i = 0; i < std::max(commits, kOld); ++i) {
            const std::string got = co_await read_all(*s, i < commits ? new_name(i) : old_name(i));
            const bool in = i < commits && got == pattern(i, data);
            if (i < commits) {
              if (state[i] == 2) EXPECT_TRUE(in) << "commit " << i << " was acked";
              if (state[i] == 0) EXPECT_FALSE(in) << "commit " << i << " was never sent";
              if (in) EXPECT_EQ(omap(*s, new_name(i))["k"], pattern(i, omap_len)) << i;
              else EXPECT_FALSE(s->lookup(new_name(i))) << "commit " << i << " is there in part";
            }
            if (i >= kOld) continue;
            if (in) EXPECT_FALSE(s->lookup(old_name(i))) << i;
            else EXPECT_EQ(co_await read_all(*s, old_name(i)), pattern(i, kOldSize)) << "old object " << i;
          }
          for (int i = 0; i < 300; i += 50) EXPECT_EQ(co_await read_all(*s, NewObjects::oid(i)), pattern(i, 3000)) << i;
          co_await fsck_clean(*s);
          Txn t;
          t.setattr(obj("more"), "a", bl("m"));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          co_await s->close();
        });
      }
    }
    std::filesystem::remove(before);
    int held = 0;
    for (auto& [kind, n] : cuts) {
      std::cout << "kind " << int(kind) << ": " << n[kLost] << " lost, " << n[kTorn] << " torn, " << n[kLate] << " late and passed by "
                << n[kPassed] << ", " << n[kWaiting] << " with a commit waiting" << std::endl;
      EXPECT_GT(n[kLost], 0);
      EXPECT_GT(n[kTorn], 0);
      EXPECT_GT(n[kLate], 0);
      if (kind != Write::kCommit) held += n[kWaiting];
    }
    EXPECT_EQ(cuts.size(), 5u);
    EXPECT_GT(cuts[Write::kHead][kWaiting] + cuts[Write::kBits][kWaiting], 0);
    commits_passed += cuts[Write::kCommit][kPassed];
    pages_passed += cuts[Write::kPages][kPassed];
    EXPECT_GT(held, 5);
  }
  EXPECT_GT(commits_passed, 0);
  EXPECT_GT(pages_passed, 0);
}

// What admit() let in is never refused by commit(), with one checkpoint right
// after the other: a commit waiting meets another state of the store than the
// one it was let in with. Sizes at random, until the store is full.
TEST_F(StoreTest, AdmittedIsNotRefusedDuringCheckpoints) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  for (int seed = 0; seed < 6; ++seed) {
    SCOPED_TRACE(seed);
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 96 << 20, opts), 0);
      auto s = co_await open();
      std::mt19937 rng(seed);
      bool full = false;
      int next = 0, refused = 0;
      const int writers = 8;
      rt::WaitGroup wg, ck;
      wg.add(writers);
      ck.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!full) co_await s->checkpoint();
        ck.done();
      });
      for (int w = 0; w < writers; ++w)
        rt::spawn_fn([&]() -> rt::Task<void> {
          while (!full) {
            const int i = next++;
            Txn t;
            const auto o = obj("o" + std::to_string(i));
            switch (rng() % (seed % 2 ? 4 : 8)) {
              case 0: t.write(o, 0, bl(std::string(1 + rng() % (3 << 20), 'd'))); break;
              case 1: t.omap_setkeys(o, {{"k", bl(std::string(1 + rng() % (700 << 10), 'v'))}}); break;
              default: {
                std::map<std::string, ceph::bufferlist> kv;
                for (int k = rng() % 200; k >= 0; --k) kv["k" + std::to_string(k)] = bl(std::string(rng() % 300, 's'));
                t.omap_setkeys(o, kv);
              }
            }
            const store::Need n = co_await s->need(t);
            if (co_await s->admit(n) != 0) {
              full = true;
              break;
            }
            t.need = n;
            const int rc = co_await s->commit(std::move(t));
            if (rc != 0) {
              ADD_FAILURE() << "commit " << i << " was let in and refused: " << rc << ", full " << s->fullness();
              ++refused;
              full = true;
            }
          }
          wg.done();
        });
      co_await wg.wait();
      co_await ck.wait();
      const auto st = s->stats();
      std::cout << "seed " << seed << ": " << next << " commits, " << st.checkpoints << " checkpoints, room waits "
                << st.room_waits << ", log " << st.log_waits << ", full " << st.fullness << std::endl;
      EXPECT_EQ(st.ckpt_over, 0u);
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// What commits, and admit(), wait for is counted: how many, how long, and how many
// wait now. One that is refused at once has not waited.
TEST_F(StoreTest, WaitsForFreeSpaceAreCounted) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    auto write = [&](const std::string& name, uint64_t mib) -> rt::Task<int> {
      Txn t;
      t.write(obj(name), 0, bl(std::string(mib << 20, 'w')));
      co_return co_await s->commit(std::move(t));
    };
    EXPECT_EQ(co_await write("a", 30), 0);
    co_await s->checkpoint();
    EXPECT_EQ(co_await write("much", 200), -ENOSPC);  // more than the store has
    EXPECT_EQ(s->stats().room_waits, 0u);
    Txn t;
    t.remove(obj("a"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);  // free after the next checkpoint
    hold = true;
    int first = 1, second = 1, third = 1;
    store::Need need;
    need.blocks = (45 << 20) / 4096;
    need.keys = 1;
    rt::WaitGroup wg;
    wg.add(3);
    rt::spawn_fn([&]() -> rt::Task<void> { first = co_await write("b", 45); wg.done(); });
    rt::spawn_fn([&]() -> rt::Task<void> { second = co_await write("c", 1); wg.done(); });  // behind it
    rt::spawn_fn([&]() -> rt::Task<void> { third = co_await s->admit(need); wg.done(); });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(30));
    auto st = s->stats();
    EXPECT_EQ(st.waiting, 2u);  // the first commit, and admit()
    EXPECT_EQ(st.room_waits, 2u);
    EXPECT_EQ(st.room_wait_us, 0u);  // counted at its end
    hold = false;
    co_await wg.wait();
    st = s->stats();
    EXPECT_EQ(first, 0);
    EXPECT_EQ(second, 0);
    EXPECT_TRUE(third == 0 || third == -ENOSPC) << third;
    EXPECT_EQ(st.waiting, 0u);
    EXPECT_EQ(st.room_waits, 2u);
    EXPECT_GE(st.room_wait_us, 2 * 29000u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Pages of the index that are read while the core stands still are counted, and
// those that it reads without are not.
TEST_F(StoreTest, BlockingReadsOfTheIndexAreCounted) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 3000; ++i) {
      Txn t;
      t.setattr(NewObjects::oid(i), "a", bl(std::string(500, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    opts.shared_index = true;
    auto s = co_await open();
    const uint64_t before = s->stats().index_blocking;
    for (int i = 0; i < 1500; i += 100) co_await s->read_index([&] { EXPECT_TRUE(s->lookup(NewObjects::oid(i))); });
    EXPECT_EQ(s->stats().index_blocking, before);
    EXPECT_GT(s->stats().index_misses, 0u);
    bool read = false;
    std::thread other([&] {  // reads its pages itself; the core goes on
      for (int i = 0; i < 200; ++i)  // (they lie anywhere in the tree: most of it stays unread)
        s->with_index([&] { EXPECT_TRUE(s->lookup(NewObjects::oid(i))); });
      read = true;
    });
    other.join();
    EXPECT_TRUE(read);
    EXPECT_EQ(s->stats().index_blocking, before);
    for (int i = 1500; i < 3000; ++i) EXPECT_TRUE(s->lookup(NewObjects::oid(i)));
    EXPECT_GT(s->stats().index_blocking, before);
    co_await s->close();
  });
}

// A delete that admit() holds back behind other commits, with nothing that a
// checkpoint could free: it waits, once, however often it looks.
TEST_F(StoreTest, ADeleteThatWaitsInAdmitIsCountedOnce) {
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    Txn w;
    w.write(obj("a"), 0, bl("a"));
    EXPECT_EQ(co_await s->commit(std::move(w)), 0);
    co_await s->checkpoint();
    store::Need much;
    much.blocks = s->stats().data_bytes_total / 4096 - 1;
    auto others = s->announce(much);  // (commits on their way)
    EXPECT_TRUE(others);
    Txn t;
    t.remove(obj("a"));
    const store::Need need = co_await s->need(t);
    EXPECT_TRUE(need.frees());
    int rc = 1;
    rt::WaitGroup wg;
    wg.add();
    rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await s->admit(need); wg.done(); });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(40));
    EXPECT_EQ(rc, 1);
    EXPECT_EQ(s->stats().waiting, 1u);
    others.reset();
    co_await wg.wait();
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(s->stats().waiting, 0u);
    EXPECT_EQ(s->stats().room_waits, 1u);
    EXPECT_GE(s->stats().room_wait_us, 39000u);
    co_await s->close();
  });
}

// Commits that wait only for a checkpoint to move the last inline data out of the
// log are counted, too: else there would be time without a commit that waited.
TEST_F(StoreTest, WaitsForInlineDataToMoveAreCounted) {
  opts.idle_ckpt_ms = 0;
  opts.inline_max = 4096;
  Store* store = nullptr;
  bool armed = false, more = false, second = false, seen = false;
  opts.hold_ckpt = [&] {  // the first piece until there is another, that one until a commit waits
    if (!armed || seen) return false;
    if (!more) return true;
    if (!std::exchange(second, true)) return false;
    seen = store->stats().waiting > 0;
    return !seen;
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    store = s.get();
    auto write = [&](const std::string& name) -> rt::Task<void> {
      Txn t;
      t.write(obj(name), 0, bl(std::string(3000, 'i')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    };
    co_await write("a");
    armed = true;
    rt::WaitGroup wg;
    wg.add();
    rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); wg.done(); });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(2));
    co_await write("b");
    more = true;
    for (int i = 0; i < 2000 && !seen; ++i) {
      co_await write("c" + std::to_string(i));
      co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(100));
    }
    co_await wg.wait();
    const auto st = s->stats();
    EXPECT_TRUE(seen);
    EXPECT_EQ(st.log_waits, 1u);
    EXPECT_EQ(st.memory_waits, 0u);
    EXPECT_GT(st.log_wait_us, 0u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The first checkpoint of a store, with extents whose checksums take a little more
// than a page: each such entry takes two blocks, and the small one after it a page
// of its own. What the tree had, nothing, does not limit what is kept.
TEST_F(StoreTest, FirstCheckpointOfLargeExtents) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  for (const bool overwritten : {true, false})
    for (const int clones : {0, 1000}) {
      SCOPED_TRACE(std::string(overwritten ? "overwritten" : "as written") + ", clones: " + std::to_string(clones));
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 512 << 20, opts), 0);
        auto s = co_await open();
        const uint64_t first = s->stats().checkpoints;
        for (int i = 0; i < (clones ? 1 : 80); ++i) {
          Txn t;
          t.write(NewObjects::oid(i), 0, bl(std::string(4 << 20, 'a')));
          for (int k = 0; k < 5 && overwritten; ++k) t.write(NewObjects::oid(i), 4096 + k * 12288, bl(std::string(4096, 'b')));
          t.write(NewObjects::oid(i), 4 << 20, bl(std::string(4096, 'c')));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        for (int i = 1; i <= clones; ++i) {
          Txn t;
          t.clone(NewObjects::oid(0), NewObjects::oid(i));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        EXPECT_EQ(s->stats().checkpoints, first);  // all in one
        co_await s->checkpoint();
        std::cout << "index " << s->stats().index_bytes / 4096 << " blocks, over " << s->stats().ckpt_over << std::endl;
        EXPECT_EQ(s->stats().ckpt_over, 0u);
        co_await fsck_clean(*s);
        co_await s->close();
      });
    }
}

// Omap entries about as large as a page or two: many in a row, as in a PG's log, and
// with small ones between them, of the same commit or in the tree already.
TEST_F(StoreTest, LargePairsAloneAndBetweenSmallOnes) {
  opts.log_size = 128 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  enum { kAlone, kWithSmall, kInTree };
  for (const int small : {kAlone, kWithSmall, kInTree})
    for (const size_t size : {2030, 4020, 4080, 4100, 5000, 6200, 8180, 12300}) {
      SCOPED_TRACE(std::to_string(small) + ", " + std::to_string(size));
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 512 << 20, opts), 0);
        auto s = co_await open();
        constexpr int kPairs = 3000;
        auto put = [&](bool large, bool little) -> rt::Task<void> {
          for (int i = 0; i < kPairs; i += 100) {
            std::map<std::string, ceph::bufferlist> kv;
            for (int k = i; k < i + 100; ++k) {
              char key[24];
              std::snprintf(key, sizeof key, "k%06d", k);
              if (large) kv[key] = bl(std::string(size, 'v'));
              if (little) kv[std::string(key) + "+"] = bl("v");
            }
            Txn t;
            t.omap_setkeys(obj("o"), std::move(kv));
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
        };
        if (small == kInTree) {
          co_await put(false, true);
          co_await s->checkpoint();
        }
        const uint64_t before = s->stats().checkpoints;
        co_await put(true, small == kWithSmall);
        EXPECT_EQ(s->stats().checkpoints, before);  // all in one
        co_await s->checkpoint();
        EXPECT_EQ(s->stats().ckpt_over, 0u);
        EXPECT_EQ(omap(*s, obj("o")).size(), size_t(small == kAlone ? kPairs : 2 * kPairs));
        co_await fsck_clean(*s);
        co_await s->close();
      });
    }
}

// The same, with clones until the store refuses: the checkpoint has the room.
TEST_F(StoreTest, ClonesOfLargeExtentsToTheBrim) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 104 << 20, opts), 0);  // 40 MiB for data
    auto s = co_await open();
    Txn t;
    t.write(NewObjects::oid(0), 0, bl(std::string(4 << 20, 'a')));
    for (int k = 0; k < 5; ++k) t.write(NewObjects::oid(0), 4096 + k * 12288, bl(std::string(4096, 'b')));
    t.write(NewObjects::oid(0), 4 << 20, bl(std::string(4096, 'c')));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    const std::string want = co_await read_all(*s, NewObjects::oid(0));
    const uint64_t first = s->stats().checkpoints;
    int n = 1;
    store::Need clone;
    {
      Txn c;
      c.clone(NewObjects::oid(0), NewObjects::oid(n));
      clone = co_await s->need(c);
    }
    // (Until a commit would wait, so that no checkpoint runs before; admit() keeps
    // some more, which many small ones take, below.)
    for (; s->has_room(clone); ++n) {
      Txn c;
      c.clone(NewObjects::oid(0), NewObjects::oid(n));
      EXPECT_EQ(co_await s->commit(std::move(c)), 0);
    }
    EXPECT_EQ(s->stats().checkpoints, first);
    int rc = 0;
    for (; rc == 0; ++n) {
      Txn c;
      c.clone(NewObjects::oid(0), NewObjects::oid(n));
      rc = co_await s->commit(std::move(c));
    }
    EXPECT_EQ(rc, -ENOSPC);  // and not -EIO: the store goes on
    std::cout << n << " clones, full " << s->stats().fullness << ", over " << s->stats().ckpt_over << std::endl;
    EXPECT_EQ(s->stats().ckpt_over, 0u);
    Txn d;
    d.remove(NewObjects::oid(1));
    EXPECT_EQ(co_await s->commit(std::move(d)), 0);
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().ckpt_over, 0u);
    EXPECT_EQ(co_await read_all(*s, NewObjects::oid(2)), want);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The tree is empty as a checkpoint begins, and has thousands of leaves at its end.
// Each of them is changed meanwhile, by next to nothing, and the store filled until
// it refuses: the next checkpoint writes them all again, and has the room for it.
TEST_F(StoreTest, ATreeThatGrowsMeanwhileHasRoomForTheNextCheckpoint) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  Store* store = nullptr;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold && store->stats().waiting == 0; };
  constexpr int kPairs = 6000;
  for (const size_t size : {2040, 1000, 100}) {
    SCOPED_TRACE(size);
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 160 << 20, opts), 0);
      auto s = co_await open();
      store = s.get();
      auto put = [&](const char* tail, size_t len) -> rt::Task<void> {
        for (int i = 0; i < kPairs; i += 100) {
          std::map<std::string, ceph::bufferlist> kv;
          for (int k = i; k < i + 100; ++k) {
            char key[24];
            std::snprintf(key, sizeof key, "k%06d%s", k, tail);
            kv[key] = bl(std::string(len, 'v'));
          }
          Txn t;
          t.omap_setkeys(obj("o"), std::move(kv));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
      };
      co_await put("", size);
      const uint64_t before = s->stats().checkpoints;
      hold = true;
      rt::WaitGroup ck;
      ck.add();
      rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); ck.done(); });
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
      co_await put("+", 1);
      EXPECT_EQ(s->stats().checkpoints, before);
      int n = 0, rc = 0;
      for (const size_t kib : {1024, 64, 4})
        for (rc = 0; rc == 0; ++n) {
          Txn t;
          t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
          rc = co_await s->commit(std::move(t));
        }
      hold = false;
      co_await ck.wait();
      EXPECT_EQ(rc, -ENOSPC);  // and not -EIO: no checkpoint lacked room
      co_await s->checkpoint();
      std::cout << size << ": " << n << " fills, index " << s->stats().index_bytes / 4096 << " blocks" << std::endl;
      Txn t;
      t.remove(obj("fill0"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      EXPECT_EQ(s->stats().ckpt_over, 0u);
      EXPECT_EQ(omap(*s, obj("o")).size(), size_t(2 * kPairs));
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// No checkpoint took more than was kept for it, or lacked room.
void no_shortage(const Store& s) {
  EXPECT_EQ(s.failure(), "");
  EXPECT_EQ(s.stats().ckpt_over, 0u);
  EXPECT_EQ(s.stats().need_over, 0u);
  EXPECT_EQ(s.stats().kept_over, 0u);
}
// Two children in each page above the leaves: so many levels are enough. (Not for a store that
// a build before #182 has made.)
void low_tree(const Store& s) {
  const auto st = s.stats();
  EXPECT_LE(st.index_levels, uint64_t(std::bit_width(st.index_bytes / 4096 - st.index_above)));
}
std::string key_of(const char* head, int i, const char* tail = "") {
  char key[32];
  std::snprintf(key, sizeof key, "%s%06d%s", head, i, tail);
  return key;
}

// A tree of leaves that are full, and one checkpoint after the other with as much
// again, each changing what is there as well: both must have their room at once.
TEST_F(StoreTest, TwoCheckpointsOverATreeHaveTheirRoom) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  Store* store = nullptr;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold && store->stats().waiting == 0; };
  for (const bool admit : {false, true})
    for (const int more : {1000, 1500, 2500}) {
      SCOPED_TRACE(std::to_string(more) + (admit ? ", let in" : ""));
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
        auto s = co_await open();
        store = s.get();
        auto put = [&](int from, int to, const char* tail, size_t len) -> rt::Task<void> {
          for (int i = from; i < to; i += 100) {
            std::map<std::string, ceph::bufferlist> kv;
            for (int k = i; k < i + 100; ++k) kv[key_of("k", k, tail)] = bl(std::string(len, 'v'));
            Txn t;
            t.omap_setkeys(obj("o"), std::move(kv));
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
        };
        co_await put(0, 1000, "", 4000);
        co_await s->checkpoint();
        co_await put(0, 1000 + more, "+", 100);
        co_await put(1000, 1000 + more, "", 4000);
        const uint64_t before = s->stats().checkpoints;
        hold = true;
        rt::WaitGroup ck;
        ck.add();
        rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); ck.done(); });
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
        co_await put(0, 1000 + more, "!", 1);
        co_await put(0, 1000 + more, "-", 1);
        EXPECT_EQ(s->stats().checkpoints, before);
        int n = 0, rc = 0;
        for (const size_t kib : {1024, 64, 4})
          for (rc = 0; rc == 0; ++n) {
            Txn t;
            t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
            if (admit) rc = co_await s->admit(co_await s->need(t));
            if (rc == 0) rc = co_await s->commit(std::move(t));
          }
        hold = false;
        co_await ck.wait();
        EXPECT_EQ(rc, -ENOSPC);
        co_await s->checkpoint();
        no_shortage(*s);
        Txn t;
        t.remove(obj("fill0"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        EXPECT_EQ(omap(*s, obj("o")).size(), size_t(4 * (1000 + more)));
        co_await fsck_clean(*s);
        co_await s->close();
      });
      if (HasFailure()) return;
    }
}

// One transaction with thousands of large pairs and a small one after each, or a clone
// of an object that has them, on a store that has just the room for what it says it needs.
TEST_F(StoreTest, ManyLargePairsInOneTransactionHaveTheirRoom) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  constexpr int kPairs = 3000;
  for (const bool clone : {false, true})
    for (const bool admit : {false, true}) {
      SCOPED_TRACE(std::string(clone ? "clone" : "set") + (admit ? ", let in" : ""));
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
        auto s = co_await open();
        std::map<std::string, ceph::bufferlist> kv;
        for (int i = 0; i < kPairs; ++i) {
          kv[key_of("k", i)] = bl(std::string(4070, 'v'));
          kv[key_of("k", i, "+")] = bl("v");
        }
        Txn t;
        if (clone) {
          Txn first;
          first.omap_setkeys(obj("o"), kv);
          EXPECT_EQ(co_await s->commit(std::move(first)), 0);
          co_await s->checkpoint();
          t.clone(obj("o"), obj("c"));
        } else {
          t.omap_setkeys(obj("c"), kv);
        }
        const store::Need need = co_await s->need(t);
        EXPECT_GE(need.large, uint64_t(kPairs));
        auto room = [&] { return admit ? s->has_room(need) : s->commit_has_room(need); };
        int n = 0;
        for (size_t kib : {1024, 64, 4})  // until it would not fit, and then a little less
          for (;; ++n) {
            Txn w;
            w.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
            EXPECT_EQ(co_await s->commit(std::move(w)), 0);
            if (room()) continue;
            Txn d;
            d.remove(obj("fill" + std::to_string(n)));
            EXPECT_EQ(co_await s->commit(std::move(d)), 0);
            co_await s->checkpoint();
            break;
          }
        EXPECT_TRUE(room());
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        EXPECT_EQ(s->stats().need_over, 0u);
        co_await s->checkpoint();
        no_shortage(*s);
        EXPECT_EQ(omap(*s, obj("c")).size(), size_t(2 * kPairs));
        Txn d;
        d.remove(obj("fill0"));
        EXPECT_EQ(co_await s->commit(std::move(d)), 0);
        co_await fsck_clean(*s);
        co_await s->close();
      });
      if (HasFailure()) return;
    }
}

// Random changes of the index on a store that is nearly full, while checkpoints run:
// they are held for a while, so there are changes for the next one meanwhile. After
// each commit nothing more is needed than was said before it, and no checkpoint is
// short of room.
TEST_F(StoreTest, NearlyFullDuringCheckpointsMatchesModel) {
  using Omap = std::map<std::string, std::pair<size_t, char>>;
  opts.log_size = 48 << 20;
  opts.idle_ckpt_ms = 0;
  opts.index_memory = 1 << 30;
  Store* store = nullptr;
  int hold = 0;
  opts.hold_ckpt = [&] { return hold > 0 && store->stats().waiting == 0; };
  int refused = 0, both = 0;
  uint64_t checkpoints = 0;
  // (NVOSD_TEST_SEED: ten others from there on.)
  const char* from = std::getenv("NVOSD_TEST_SEED");
  const int first = from ? std::atoi(from) : 0;
  for (int seed = first; seed < first + 10; ++seed) {
    hold = 0;
    SCOPED_TRACE(seed);
    std::mt19937 rng(seed);
    std::map<std::string, Omap> model;
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, (seed % 3 == 0 ? 112 : 160) << 20, opts), 0);
      auto s = co_await open();
      store = s.get();
      bool running = false;
      std::vector<std::string> fills;
      int next = 0;
      // Every other time few objects with leaves that are full, but not of one entry
      // that stays as it is: each change in one writes it again, in parts. In waves:
      // large pairs, or a small one beside each, one commit after the other.
      const bool full_leaves = seed % 2;
      const int names = full_leaves ? 1 + seed / 2 % 2 : 6;
      int wave = 0, wave_end = 0, wave_no = 0, larges = 0;
      const std::vector<size_t> sizes = full_leaves ? std::vector<size_t>{0, 1, 100, 3950, 4000, 4000}
                                                    : std::vector<size_t>{0, 1, 100, 2030, 4000, 4025, 4070, 4100, 8130, 12000};
      for (int i = 0; i < 350 && !HasFailure(); ++i) {
        if (hold > 0) --hold;
        // (Between waves: one checkpoint takes the first two, and the third comes meanwhile.)
        const bool between = full_leaves && wave == wave_end && wave_no % 3 == 2;
        if (!running && (between || rng() % (full_leaves ? 40 : 8) == 0)) {
          running = true;
          hold = between ? 10 + int(rng() % 10) : int(rng() % 30);
          rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); running = false; });
          co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
        }
        const std::string name = "o" + std::to_string(rng() % names), to = "o" + std::to_string(rng() % 6);
        std::map<std::string, Omap> then = model;
        Txn t;
        std::string fill;
        bool only_removes = false;
        int what = int(rng() % 16);
        if (wave == wave_end && full_leaves && (wave_no % 3 != 0 || rng() % 6 == 0)) {
          // Large ones after those there are; one beside each of all; and two.
          if (++wave_no % 3 == 1) {
            if (larges >= 5000 || !model.count("o0")) larges = 0;
            wave = larges;
            larges += 500 * (1 + int(rng() % 5));
          } else {
            wave = 0;
          }
          wave_end = larges;
        }
        if (wave < wave_end) {
          what = 0;
          std::map<std::string, ceph::bufferlist> kv;
          auto put = [&](const std::string& tail, size_t len) {
            for (int k = wave; k < wave + 500; ++k) {
              kv[key_of("k", k) + tail] = bl(std::string(len, 'w'));
              then["o0"][key_of("k", k) + tail] = {len, 'w'};
            }
          };
          const std::string tail = std::to_string(wave_no % 7);
          if (wave_no % 3 == 1) put("", 4000);
          else put("+" + tail, wave_no % 3 == 2 ? 100 : 1);
          if (wave_no % 3 == 0) put("!" + tail, 1);
          t.omap_setkeys(obj("o0"), std::move(kv));
          wave += 500;
        } else if (s->fullness() < 0.9 && rng() % 3) {
          fill = "fill" + std::to_string(next++);
          t.write(obj(fill), 0, bl(std::string(size_t(4 + rng() % 4000) << 10, 'f')));
        } else if (what < 9) {
          const int counts[] = {1, 7, 8, 100, 1500};
          const int n = counts[rng() % 5], from = int(rng() % 3000), step = 1 + int(rng() % 3);
          const size_t a = sizes[rng() % sizes.size()], b = full_leaves ? a : sizes[rng() % sizes.size()];
          const char* tail[] = {"", "+", "-"};
          const char* with = tail[rng() % 3];
          std::map<std::string, ceph::bufferlist> kv;
          uint64_t bytes = 0;
          for (int k = 0; k < n && bytes < (5 << 20); ++k) {
            const size_t len = k % 2 ? a : b;
            const std::string key = key_of("k", from + k * step, with);
            const char c = char('a' + rng() % 26);
            kv[key] = bl(std::string(len, c));
            then[name][key] = {len, c};
            bytes += len;
          }
          t.omap_setkeys(obj(name), std::move(kv));
        } else if (what < 11 && !full_leaves && rng() % 2 && name != to && model.count(name)) {
          t.clone(obj(name), obj(to));
          then[to] = model[name];
        } else if (what == 11) {
          const std::string a = key_of("k", int(rng() % 3000)), b = key_of("k", int(rng() % 3000));
          t.omap_rmkeyrange(obj(name), std::min(a, b), std::max(a, b));
          if (auto m = then.find(name); m != then.end())
            m->second.erase(m->second.lower_bound(std::min(a, b)), m->second.lower_bound(std::max(a, b)));
        } else if (what == 12 && !(full_leaves && rng() % 4) && model.count(name)) {
          t.remove(obj(name));
          only_removes = true;
          then.erase(name);
        } else if (what == 9 && model.count(name) && !model.count("r" + name)) {
          t.rename(ghobject_t(obj(name)), ghobject_t(obj("r" + name)));  // and back, so that the names stay few
          t.rename(ghobject_t(obj("r" + name)), ghobject_t(obj(name)));
          t.rename(ghobject_t(obj("big0")), ghobject_t(obj("moved")));
          t.rename(ghobject_t(obj("moved")), ghobject_t(obj("big0")));
        } else if (what == 10 && model.count(name)) {  // pairs and a clone at once
          std::map<std::string, ceph::bufferlist> kv;
          for (int k = 0; k < 300; ++k) {
            const std::string key = key_of("k", int(rng() % 3000), "=") + std::string(k % 3 * 100, 'l');
            const size_t len = sizes[rng() % sizes.size()];
            kv[key] = bl(std::string(len, 'p'));
            then[name][key] = {len, 'p'};
          }
          t.omap_setkeys(obj(name), std::move(kv));
          t.setattr(obj(name), "a" + std::to_string(rng() % 3), bl(std::string(rng() % 9000, 'a')));
          if (name != to) t.clone(obj(name), obj(to)), then[to] = then[name];
        } else if (what == 13) {
          t.write(obj("big"), (rng() % 2000) * 4096, bl(std::string((1 + rng() % 300) * 4096, 'b')));
        } else if (what == 14) {
          t.clone(obj("big"), obj("big" + std::to_string(rng() % 3)));
        } else {
          if (fills.empty()) continue;
          const size_t k = rng() % fills.size();
          t.remove(obj(fills[k]));
          only_removes = true;
          fills.erase(fills.begin() + long(k));
        }
        int rc = rng() % 2 ? co_await s->admit(co_await s->need(t)) : 0;
        if (rc == 0) rc = co_await s->commit(std::move(t));
        EXPECT_TRUE(rc == 0 || rc == -ENOSPC || (rc == -ENOENT && what == 14)) << rc;
        if (only_removes) EXPECT_EQ(rc, 0) << "a removal is always let in";
        if (rc == 0) {
          model = std::move(then);
          if (!fill.empty()) fills.push_back(fill);
        }
        refused += rc == -ENOSPC;
        both += running;
        no_shortage(*s);
        if (HasFailure()) std::cerr << "at " << i << ", what " << what << (fill.empty() ? "" : ", fill") << std::endl;
      }
      hold = 0;
      while (running) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      co_await s->checkpoint();
      no_shortage(*s);
      checkpoints += s->stats().checkpoints;
      for (auto& [name, m] : model) {
        const auto got = omap(*s, obj(name));
        EXPECT_EQ(got.size(), m.size()) << name;
        for (auto& [k, v] : m)
          if (auto it = got.find(k); it == got.end() || it->second != std::string(v.first, v.second)) {
            ADD_FAILURE() << name << " " << k;
            break;
          }
      }
      co_await fsck_clean(*s);
      co_await s->close();
    });
    if (HasFailure()) break;
  }
  std::cout << checkpoints << " checkpoints, " << both << " commits during one, " << refused << " refused" << std::endl;
  EXPECT_GT(both, 100);
  EXPECT_GT(refused, 100);
}

// Random changes of all kinds against a model, with what a checkpoint may take
// looked at after each: extents with many checksums, and with few, clones, inline
// writes, attributes and omap entries of up to three pages. Half of the stores begin
// with a long first checkpoint, when the tree has nothing; some crash.
TEST_F(StoreTest, AllKindsMatchModelAndFitWhatIsKept) {
  struct M {
    std::string data;
    std::map<std::string, std::string> omap, attrs;
  };
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 256 << 20;
  uint64_t checked = 0;
  for (int seed = 0; seed < 10; ++seed) {
    SCOPED_TRACE(seed);
    std::mt19937 rng(seed);
    std::map<std::string, M> model;
    opts.inline_max = seed % 3 == 0 ? 4096 : 0;
    const int objects = 5 + int(rng() % 60);
    auto text = [&](size_t n) { return std::string(n, char('a' + rng() % 26)); };
    auto odd = [&](size_t most) {  // small, about a page, or anything
      const size_t n = rng() % 3 == 0 ? rng() % 60 : rng() % 2 ? 3900 + rng() % 400 : rng() % most;
      return std::min(n, most);
    };
    run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 512 << 20, opts), 0); });
    for (int round = 0; round < 3; ++round)
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        if (!s) co_return;
        auto check = [&](bool all) -> rt::Task<void> {
          no_shortage(*s);
          EXPECT_EQ(s->stats().objects, model.size());
          for (auto& [name, m] : model) {
            if (!all && rng() % 8) continue;
            EXPECT_TRUE(co_await read_all(*s, obj(name)) == m.data) << name;
            EXPECT_TRUE(omap(*s, obj(name)) == m.omap) << name;
            std::map<std::string, std::string> attrs;
            if (auto on = s->lookup(obj(name)))
              for (auto& [k, v] : on->xattrs) attrs[k] = str(v);
            EXPECT_TRUE(attrs == m.attrs) << name;
          }
        };
        co_await check(true);
        uint64_t used = 0;
        if (round == 0 && seed % 4 == 0)  // many segments with a checksum for each block, of one large write
          for (int i = 0; i < 100 + int(rng() % 200); ++i) {
            const std::string name = "o" + std::to_string(i % 2 ? rng() % 1000 + 100 : i) + "s";
            Txn t;
            if (i == 0) t.write(obj(name), 0, bl(model[name].data = text(4 << 20)));
            else {
              t.clone(obj("o0s"), obj(name));
              model[name] = model["o0s"];
            }
            const std::string d = text(4096);
            t.write(obj(name), 4 << 20, bl(d));
            model[name].data.replace(4 << 20, std::string::npos, d);
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          }
        for (int i = 0; i < 300 && !HasFailure(); ++i) {
          const std::string name = "o" + std::to_string(rng() % objects);
          auto& m = model[name];
          Txn t;
          t.touch(obj(name));
          auto write = [&](uint64_t off, uint64_t len) {
            const std::string d = text(len);
            t.write(obj(name), off, bl(d));
            if (m.data.size() < off + len) m.data.resize(off + len, '\0');
            m.data.replace(off, len, d);
            used += len;
          };
          switch (rng() % 12) {
            case 0:
              if (used < (120 << 20)) {
                write(0, (1 + rng() % 4) << 20);
                break;
              }
              [[fallthrough]];
            case 1:
            case 2: for (int k = 1 + rng() % 6; k; --k) write((rng() % 1100) * 4096, 4096); break;
            case 3: write(rng() % (1 << 20), 1 + rng() % 9000); break;
            case 4: for (int k = rng() % 40; k; --k) write(rng() % 300000, 1 + rng() % 40); break;
            case 5: {
              const uint64_t size = rng() % (4200 << 10);
              t.truncate(obj(name), size);
              m.data.resize(size, '\0');
              break;
            }
            case 6:
            case 7: {
              const std::string to = "o" + std::to_string(rng() % objects) + "c";
              const M copy = m;
              t.clone(obj(name), obj(to));
              model[to] = copy;
              break;
            }
            case 8: {
              const std::string k = "a" + std::to_string(rng() % 6), v = text(odd(9000));
              t.setattr(obj(name), k, bl(v));
              m.attrs[k] = v;
              break;
            }
            case 9: {
              std::map<std::string, ceph::bufferlist> kv;
              for (int n = 1 + rng() % 30; n; --n) {
                const std::string k = "k" + std::to_string(rng() % 200), v = text(odd(12000));
                kv[k] = bl(v);
                m.omap[k] = v;
              }
              t.omap_setkeys(obj(name), std::move(kv));
              break;
            }
            case 10: {
              std::string a = "k" + std::to_string(rng() % 200), b = "k" + std::to_string(rng() % 200);
              if (b < a) std::swap(a, b);
              if (rng() % 2) {
                t.omap_rmkeyrange(obj(name), a, b);
                m.omap.erase(m.omap.lower_bound(a), m.omap.lower_bound(b));
              } else {
                t.omap_rmkeys(obj(name), {a});
                m.omap.erase(a);
              }
              break;
            }
            case 11:
              if (rng() % 2) {
                t.remove(obj(name));
                model.erase(name);
              } else {
                t.omap_clear(obj(name));
                m.omap.clear();
              }
              break;
          }
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          // (Seeds that are even: the first one has a few hundred changes.)
          if (seed % 2 ? rng() % 20 == 0 : round > 0 && rng() % 60 == 0) {
            co_await s->checkpoint();
            co_await check(false);
            ++checked;
          }
        }
        co_await s->checkpoint();
        co_await check(true);
        ++checked;
        co_await fsck_clean(*s);
        if (rng() % 2) co_await s->close();  // else a crash
      });
    if (HasFailure()) break;
  }
  std::cout << checked << " checkpoints looked at" << std::endl;
}

// A store that has closed answers how much a transaction needs, though what that is
// lies in pages that are not in memory: nobody reads them any more.
TEST_F(StoreTest, AClosedStoreSaysWhatATransactionNeeds) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    {
      auto s = co_await open();
      for (int i = 0; i < 40; ++i) {
        Txn t;
        for (int k = 0; k < 100; ++k) t.setattr(obj("o" + std::to_string(i) + "." + std::to_string(k)), "a", bl(std::string(200, 'a')));
        t.omap_setkeys(obj("o" + std::to_string(i)), {{"k", bl(std::string(3000, 'v'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->close();
    }
    for (const std::string what : {"write", "keys", "clone"}) {
      auto s = co_await open();  // no page in memory
      co_await s->close();
      auto done = std::make_shared<bool>(false);
      auto t = std::make_shared<Txn>();
      if (what == "write") t->write(obj("o7"), 0, bl(std::string(4096, 'w')));
      if (what == "clone") t->clone(obj("o7"), obj("c"));
      if (what == "keys") {
        std::map<std::string, ceph::bufferlist> kv;
        for (int i = 0; i < 8; ++i) kv["k" + std::to_string(i)] = bl("v");
        t->omap_setkeys(obj("o7"), std::move(kv));
      }
      rt::spawn_fn([s = s.get(), done, t]() -> rt::Task<void> {
        co_await s->need(*t);
        *done = true;
      });
      for (int i = 0; i < 200 && !*done; ++i) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(5));
      EXPECT_TRUE(*done) << what;
    }
  });
}

// ---- what goes in on a full store (Index::blocks_for(), case 9)

// Fills a store to the brim with each kind of object, the last blocks with deletes that log,
// and then only removes: one after the other, in batches, or while a checkpoint runs.
// None is refused, and no checkpoint is short of room.
struct BrimCase {
  const char* name;
  int kind;  // 0: small data, 1: attributes only, 2: omap, 3: clones of scattered blocks, 4: long names, 5: a large pair,
             // 6: omap with keys of 2500 bytes that begin alike in twos, 7: such names
  uint64_t mib;
};
void PrintTo(const BrimCase& c, std::ostream* o) { *o << c.name; }
class BrimTest : public StoreTest, public ::testing::WithParamInterface<BrimCase> {
 protected:
  std::vector<hobject_t> have;
  std::mt19937 rng{7};
  int n = 0;
  hobject_t name() {
    const int kind = GetParam().kind;
    if (kind == 7) {
      const int i = n * 7919 % 1000003;  // (its hash says where it is: the same for both of two)
      return obj_h(std::string(1900, char('a' + i / 2 % 23)) + std::to_string(i), uint32_t(i / 2) * 2654435761u);
    }
    return obj((kind == 4 ? std::string(1500, char('a' + n % 23)) : "") + "o" + std::to_string(n * 7919 % 1000003));
  }
  // One of the kind. Several transactions, for a clone of scattered blocks.
  rt::Task<int> put(Store& s, size_t kib, bool admit) {
    const int kind = GetParam().kind;
    const hobject_t o = name();
    ++n;
    Txn t;
    if (kind == 0 || kind == 4 || kind == 7) t.write(o, 0, bl(std::string(kib << 10, 'd')));
    if (kind == 1) t.setattr(o, "_", bl(std::string(std::min<size_t>(kib << 10, 60000) / 8, 'a')));
    if (kind == 2) {
      std::map<std::string, ceph::bufferlist> kv;
      for (size_t i = 0; i < kib; ++i) kv["k" + std::to_string(i * 7919 % 10007)] = bl(std::string(800, 'v'));
      t.omap_setkeys(o, std::move(kv));
    }
    if (kind == 6) {
      std::map<std::string, ceph::bufferlist> kv;
      for (size_t i = 0; i < std::max<size_t>(kib / 4, 2); ++i) kv[key_of("k", int(i / 2)) + std::string(2500, char('a' + i / 2 % 26)) + char('0' + i % 2)] = bl(std::string(1600, 'v'));
      t.omap_setkeys(o, std::move(kv));
    }
    if (kind == 5) t.omap_setkeys(o, {{"k", bl(std::string(kib << 11, 'v'))}});
    if (kind == 3) {
      if (n % 3 == 1 || have.empty()) t.write(o, 0, bl(std::string(kib << 10, 'd')));
      else t.clone(have[rng() % have.size()], o);
    }
    if (admit)
      if (int rc = co_await s.admit(co_await s.need(t)); rc < 0) co_return rc;
    const int rc = co_await s.commit(std::move(t));
    if (rc == 0) have.push_back(o);
    co_return rc;
  }
  rt::Task<void> fill(Store& s, bool admit) {
    for (size_t kib : {1024, 256, 32, 4})
      while (co_await put(s, kib, admit) == 0) {
        // Blocks of clones are written anew here and there: what is shared is scattered.
        if (GetParam().kind != 3) continue;
        Txn t;
        for (int i = 0; i < 40; ++i) t.write(have[rng() % have.size()], (rng() % 256) * 4096, bl(std::string(4096, 'n')));
        co_await s.commit(std::move(t));
      }
  }
  // Deletes with a log entry, until one is refused: what they may take is gone.
  rt::Task<void> drain(Store& s) {
    for (int i = 0; i < 4000 && have.size() > 40; ++i) {
      Txn t;
      t.remove(obj("none"));
      t.omap_setkeys(obj("log" + std::to_string(rng() % 5000)), {{"e" + std::to_string(i), bl(std::string(3000, 'l'))}});
      if (co_await s.commit(std::move(t)) != 0) break;
    }
  }
};
INSTANTIATE_TEST_SUITE_P(Kinds, BrimTest,
                         ::testing::Values(BrimCase{"data", 0, 64}, BrimCase{"dataLarger", 0, 300}, BrimCase{"attrs", 1, 64},
                                           BrimCase{"omap", 2, 64}, BrimCase{"clones", 3, 64}, BrimCase{"clonesLarger", 3, 300},
                                           BrimCase{"names", 4, 64}, BrimCase{"pairs", 5, 100},
                                           BrimCase{"longKeys", 6, 100}, BrimCase{"longNames", 7, 64}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(BrimTest, RemovalsAlwaysGoIn) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  Store* store = nullptr;
  int hold = 0;
  opts.hold_ckpt = [&] { return hold > 0 && store->stats().waiting == 0; };
  for (const uint32_t batch : {1u, 30u, 1000u}) {
    SCOPED_TRACE(batch);
    have.clear();
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, GetParam().mib << 20, opts), 0);
      auto s = co_await open();
      store = s.get();
      co_await fill(*s, false);
      co_await drain(*s);
      store::Need usual;
      usual.blocks = 1;
      usual.keys = 2;
      EXPECT_FALSE(s->commit_has_room(usual)) << s->fullness();
      std::shuffle(have.begin(), have.end(), rng);
      int steps = 0;
      while (!have.empty() && !HasFailure()) {
        const std::vector<hobject_t> some(have.end() - std::min<long>(batch, long(have.size())), have.end());
        const size_t k = s->removals_that_fit(some.size());
        EXPECT_GE(k, 1u);
        std::rotate(have.end() - long(some.size()), have.end() - long(some.size()) + long(k), have.end());
        Txn t;
        for (size_t i = 0; i < k; ++i) t.remove(some[i]);
        EXPECT_EQ(co_await s->commit(std::move(t)), 0) << have.size() << " left, " << k << " at once";
        have.resize(have.size() - k);
        ++steps;
      }
      co_await s->checkpoint();
      no_shortage(*s);
      std::cout << GetParam().name << ": " << n << " objects, gone in " << steps << " steps and " << s->stats().checkpoints << " checkpoints\n";
      co_await fsck_clean(*s);
      co_await s->close();
    });
    if (HasFailure()) return;
  }
}
// The same on a store that an older build has filled: it kept nothing for removals.
TEST_P(BrimTest, AlsoOnAStoreOfAnOlderBuild) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  run([&]() -> rt::Task<void> {
    opts.keep_own = false;
    EXPECT_EQ(co_await Store::mkfs(path, GetParam().mib << 20, opts), 0);
    {
      auto s = co_await open();
      co_await fill(*s, true);
      co_await s->close();
    }
    opts.keep_own = true;
    auto s = co_await open();
    // A client's deletes with their log entries, then removals alone.
    for (size_t i = have.size() / 2; i > 0 && !HasFailure(); --i) {
      Txn t;
      t.remove(have.back());
      store::Need need = co_await s->need(t);
      need.set_log(1);
      EXPECT_EQ(co_await s->admit(need), 0) << i;
      t.need = need;
      t.omap_setkeys(obj("log"), {{"e" + std::to_string(i), bl(std::string(200, 'l'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << i;
      have.pop_back();
    }
    while (!have.empty() && !HasFailure()) {
      Txn t;
      t.remove(have.back());
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << have.size();
      have.pop_back();
    }
    co_await s->checkpoint();
    no_shortage(*s);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A store that is as full as usual writes make it, each let in with its log entry and with
// nothing else kept free (osd_failsafe_full_ratio 1). Then come those that nobody can refuse:
// writes that others have logged, for half of Store::slack(), and peering's. After them
// every client's delete still goes in, with its log entry.
class FullByUsualWritesTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, uint64_t>> {};
INSTANTIATE_TEST_SUITE_P(KindAndSize, FullByUsualWritesTest, ::testing::Combine(::testing::Values(0, 1, 2), ::testing::Values(64, 100, 300)));
TEST_P(FullByUsualWritesTest, TheRestGoesIn) {
  const auto [kind, mib] = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  run([&, kind = kind, mib = mib]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, mib << 20, opts), 0);
    auto s = co_await open();
    auto meta = [](int pg) { return ghobject_t(hobject_t(object_t(), "", CEPH_NOSNAP, pg, 1, "")); };
    int logged = 0;
    auto with_log = [&](Txn* t) {
      const int v = logged++;
      t->omap_setkeys(meta(v % 4), {{key_of("0000000005.", v), bl(std::string(180, 'l'))}, {"_info", bl(std::string(900, 'i'))}});
      if (v >= 4000) t->omap_rmkeys(meta(v % 4), {key_of("0000000005.", v - 4000)});
    };
    auto client = [&](Txn t) -> rt::Task<int> {
      store::Need need = co_await s->need(t);
      need.set_log(logged >= 4000);
      if (int rc = co_await s->admit(need); rc < 0) co_return rc;
      t.need = need;
      with_log(&t);
      co_return co_await s->commit(std::move(t));
    };
    int n = 0;
    auto make = [&](size_t kib) {
      Txn t;
      const hobject_t o = obj("o" + std::to_string(n * 7919 % 1000003));
      t.setattr(o, "_", bl(std::string(250, 'a')));
      if (kind == 0) t.write(o, 0, bl(std::string(kib << 10, 'd')));
      if (kind == 2) t.omap_setkeys(o, {{"k", bl(std::string(kib << 10, 'v'))}});
      if (kind == 1) t.setattr(o, "snapset", bl(std::string(kib * 16, 's')));
      return t;
    };
    for (size_t kib : {256, 64, 4})
      while (co_await client(make(kib)) == 0) ++n;
    EXPECT_GT(s->fullness(), 0.95);
    for (uint64_t left = s->slack() / 2; left > (128 << 10); left -= std::min<uint64_t>(left, 80 << 10), ++n) {
      Txn t = make(64);
      with_log(&t);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "logged";
    }
    for (int i = 0; i < 200; ++i) {
      Txn t;
      t.omap_setkeys(meta(i % 40), {{"_info", bl(std::string(900, char('a' + i % 26)))}, {"_biginfo", bl(std::string(700, 'b'))}, {"_epoch", bl(std::string(4, 'e'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "peering's";
    }
    for (int i = 0; i < n && !HasFailure(); ++i) {
      Txn t;
      t.remove(obj("o" + std::to_string(i * 7919 % 1000003)));
      EXPECT_EQ(co_await client(std::move(t)), 0) << "delete " << i << " of " << n;
    }
    co_await s->checkpoint();
    EXPECT_EQ(s->failure(), "");
    std::cout << n << " objects, slack " << s->slack() / 4096 << " blocks\n";
    co_await s->close();
  });
}

// What a commit needs is reckoned over the tree as it is. If it waits, the checkpoint that it
// waits for may make thousands of leaves out of the one that all its keys went into.
struct WaitCase {
  const char* name;
  bool log;  // it waits for the log, not for room
  int pairs;
  size_t len;
};
void PrintTo(const WaitCase& c, std::ostream* o) { *o << c.name; }
class WaitedTest : public StoreTest, public ::testing::WithParamInterface<WaitCase> {};
INSTANTIATE_TEST_SUITE_P(Waits, WaitedTest,
                         ::testing::Values(WaitCase{"room1500x4000", false, 1500, 4000}, WaitCase{"room3000x4000", false, 3000, 4000},
                                           WaitCase{"room1500x4070", false, 1500, 4070}, WaitCase{"room3000x4070", false, 3000, 4070},
                                           WaitCase{"log4000", true, 3000, 4000}, WaitCase{"log4070", true, 3000, 4070}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(WaitedTest, IsReckonedOverTheTreeThatIsThere) {
  const WaitCase c = GetParam();
  opts.log_size = (c.log ? 24 : 64) << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  Store* store = nullptr;
  bool hold = false;
  opts.hold_ckpt = [&] { return hold && store->stats().waiting == 0; };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
    auto s = co_await open();
    store = s.get();
    for (int i = 0; i < c.pairs; i += 100) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 100; ++k) kv[key_of("k", k)] = bl(std::string(c.len, 'v'));
      Txn t;
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    hold = true;
    rt::WaitGroup ck;
    ck.add();
    rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); ck.done(); });
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    std::map<std::string, ceph::bufferlist> kv;
    for (int k = 0; k < c.pairs; ++k) kv[key_of("k", k, "+")] = bl(std::string(c.log ? 600 : 1, 'v'));
    Txn t;
    t.omap_setkeys(obj("o"), std::move(kv));
    int n = 0;
    if (c.log) {
      // Room for it by the tree of now, and not much more; and none in the log.
      store::Need need = co_await s->need(t);
      need.blocks += (4 << 20) / 4096;
      for (; s->commit_has_room(need); ++n) {
        Txn d;
        d.write(obj("fill" + std::to_string(n)), 0, bl(std::string(1 << 20, 'f')));
        EXPECT_EQ(co_await s->commit(std::move(d)), 0);
      }
      while (s->stats().log_used + (1 << 20) < s->stats().log_size) {
        Txn l;
        l.omap_setkeys(obj("same"), {{"k", bl(std::string(100000, 'l'))}});
        EXPECT_EQ(co_await s->commit(std::move(l)), 0);
      }
      EXPECT_EQ(s->stats().log_waits, 0u);
    }
    for (const size_t kib : c.log ? std::vector<size_t>{} : std::vector<size_t>{1024, 64, 4})  // until such a one would wait
      for (;; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        if (!s->commit_has_room(co_await s->need(t))) break;
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    const int rc = co_await s->commit(std::move(t));
    EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
    if (c.log) EXPECT_EQ(s->stats().log_waits, 1u) << "it did not wait for the log";
    hold = false;
    co_await ck.wait();
    co_await s->checkpoint();
    co_await s->checkpoint();
    no_shortage(*s);
    EXPECT_EQ(omap(*s, obj("o")).size(), size_t(c.pairs * (rc == 0 ? 2 : 1)));
    Txn d;
    d.remove(obj("fill0"));
    EXPECT_EQ(co_await s->commit(std::move(d)), 0);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The same with one piece in every 5 MiB of the store, so that each has its own leaves of
// counts; and with an omap pair of 2.5 MiB somewhere, which makes the pages above them larger.
// The store is filled by others' logged writes, and by deletes that come with a log entry.
class ScatteredWideTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, bool>> {};
INSTANTIATE_TEST_SUITE_P(StoreAndPage, ScatteredWideTest, ::testing::Combine(::testing::Values(300, 1100), ::testing::Bool()));
TEST_P(ScatteredWideTest, EachRemovalGoesIn) {
  const auto [mib, large] = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.log_size = 32 << 20;
  run([&, mib = mib, large = large]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, uint64_t(mib) << 20, opts), 0);
    auto s = co_await open();
    if (large) {
      Txn t;
      t.omap_setkeys(obj("large"), {{"k", bl(std::string(5 << 19, 'l'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int pieces = 0;
    for (; pieces < (mib - 100) / 5; ++pieces) {
      Txn t;
      t.write(obj("image"), uint64_t(pieces) * 8192, bl(std::string(4096, 'i')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      for (int k = 0; k < 80; ++k) {  // small ones, as the piece: they are next to it
        Txn o;
        o.write(obj("other" + std::to_string(k % 16)), uint64_t(pieces * 5 + k / 16) << 16, bl(std::string(64 << 10, 'o')));
        EXPECT_EQ(co_await s->commit(std::move(o)), 0);
      }
    }
    for (const char* to : {"snap1", "snap2"}) {
      Txn t;
      t.clone(obj("image"), obj(to));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int n = 0;
    for (const size_t kib : {1024, 64, 4})
      for (int rc = 0; rc == 0; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        rc = co_await s->commit(std::move(t));
      }
    // (Each puts a new object's name into the tree, and frees nothing.)
    for (int rc = 0, i = 0; rc == 0 && i < 20000; ++i) {
      Txn t;
      t.remove(obj("none" + std::to_string(i)));
      t.omap_setkeys(obj("log" + std::to_string(i)), {{"entry", bl(std::string(3000, 'l'))}});
      rc = co_await s->commit(std::move(t));
      EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
    }
    for (const char* o : {"image", "snap1", "snap2"}) {
      Txn t;
      t.remove(obj(o));
      const store::Need need = co_await s->need(t);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << o << " of " << pieces << " pieces, counts " << need.counts;
      no_shortage(*s);
      co_await s->checkpoint();
      no_shortage(*s);
    }
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A step of a PG's removal, after a restart: objects in many pieces, which others share. None
// of their pages is in memory, and the core stands still for none.
TEST_F(StoreTest, ARemovalStepReadsWithoutBlocking) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  constexpr int kObjects = 30, kPieces = 512;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 300 << 20, opts), 0);
    auto s = co_await open();
    for (int p = 0; p < kPieces; ++p) {
      Txn t;
      for (int i = 0; i < kObjects; ++i) t.write(NewObjects::oid(i), uint64_t(p * 7 % kPieces) * 8192, bl(std::string(4096, 'p')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (int i = 0; i < kObjects; ++i) {
      Txn t;
      t.clone(NewObjects::oid(i), NewObjects::oid(1000 + i));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    hobject_t next;
    const auto objs = s->list_range(hobject_t(), hobject_t::get_max(), kObjects, &next);
    EXPECT_EQ(objs.size(), size_t(kObjects));
    const auto before = s->stats();
    const size_t n = s->removals_that_fit(objs.size());
    EXPECT_EQ(n, objs.size()) << "there is plenty of room";
    Txn t;
    for (size_t i = 0; i < n; ++i) t.remove(objs[i]);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    EXPECT_EQ(s->stats().index_blocking, before.index_blocking);
    EXPECT_GT(s->stats().index_misses, before.index_misses) << "all was in memory: this tests nothing";
    co_await s->close();
  });
}

// A delete that admit() can not let in, with no idle checkpoint to end its wait: others
// change the index until it has had its two. It makes one more itself, and is refused.
TEST_F(StoreTest, AdmitOfADeleteEndsWithoutTheIdleCheckpoint) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 120 << 20, opts), 0);
    auto s = co_await open();
    constexpr int kSmall = 20000;
    for (int i = 0; i < kSmall;) {
      Txn t;
      for (const int end = i + 500; i < end; ++i) t.touch(obj("small" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int n = 0;
    for (const size_t kib : {256, 4})
      for (int rc = 0; rc == 0; ++n) {
        Txn t;
        t.write(NewObjects::oid(n), 0, bl(std::string(kib << 10, 'f')));
        rc = co_await s->admit(co_await s->need(t));
        if (rc == 0) rc = co_await s->commit(std::move(t));
      }
    Txn d;
    d.remove(NewObjects::oid(0));
    store::Need need = co_await s->need(d);
    need.set_log(1);
    need.log_bytes = 100 << 20;  // more than there will be
    Txn change;  // else nothing is left to wait for
    change.remove(obj("small" + std::to_string(kSmall - 1)));
    EXPECT_EQ(co_await s->commit(std::move(change)), 0);
    const uint64_t first = s->stats().checkpoints;
    int rc = 1;
    rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await s->admit(need); });
    int last = 0;  // removals since the second
    for (int i = 0; i < kSmall && last < 50; ++i) {
      Txn t;
      t.remove(obj("small" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      last += s->stats().checkpoints >= first + 2;
    }
    EXPECT_EQ(rc, 1) << "it does not wait any more: this tests nothing";
    EXPECT_GE(s->stats().checkpoints, first + 2);
    for (int k = 0; k < 300 && rc == 1; ++k) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(rc, -ENOSPC) << "it still waits";
    if (rc == 1) co_await s->checkpoint();
    while (rc == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(10));
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Many renames in one transaction, as recovery of large objects sends them.
TEST_F(StoreTest, RenamesNeedNoMoreThanTheySay) {
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 20000;) {  // a tree with a leaf for each name
      Txn t;
      for (const int end = i + 500; i < end; ++i) t.setattr(obj("there" + std::to_string(i)), "_", bl(std::string(1500, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (const int n : {1, 10, 1000}) {
      Txn t, m;
      for (int i = 0; i < n; ++i) {
        const std::string o = std::to_string(i * 7919 % 100003) + "." + std::to_string(n);
        t.write(obj("a" + o), 0, bl(std::string(4096, 'd')));
        t.setattr(obj("a" + o), "_", bl(std::string(300, 'a')));
        m.rename(ghobject_t(obj("a" + o)), ghobject_t(obj("z" + o)));
      }
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(co_await s->commit(std::move(m)), 0);
      no_shortage(*s);
      co_await s->checkpoint();
      no_shortage(*s);
    }
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// An object written in blocks between those of others, and cloned (an RBD image with a
// snapshot): its delete changes the counts of all these places. On a full store it goes in,
// alone and with a log entry.
class ScatteredTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, int, bool>> {};
INSTANTIATE_TEST_SUITE_P(StoreAndObject, ScatteredTest, ::testing::Combine(::testing::Values(80, 400), ::testing::Values(4, 16), ::testing::Bool()));
TEST_P(ScatteredTest, OneDeleteGoesIn) {
  const auto [mib, object, admit] = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  run([&, mib = mib, object = object, admit = admit]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, uint64_t(mib) << 20, opts), 0);
    auto s = co_await open();
    const int blocks = object * 256, others = std::max(1, (mib - 45) / object / 2);
    for (int b = 0; b < blocks; b += 16) {
      for (int k = b; k < b + 16; ++k) {
        Txn t;
        t.write(obj("image"), uint64_t(k * 7 % blocks) * 4096, bl(std::string(4096, 'i')));
        t.write(obj("other" + std::to_string(k % 8)), uint64_t(k) * 4096 * (others - 1), bl(std::string(size_t(others - 1) * 4096 + 1, 'o')));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    }
    for (const char* to : {"snap1", "snap2"}) {
      Txn t;
      t.clone(obj("image"), obj(to));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    int n = 0;
    for (const size_t kib : {1024, 64, 4})
      for (int rc = 0; rc == 0; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        if (admit) rc = co_await s->admit(co_await s->need(t));
        if (rc == 0) rc = co_await s->commit(std::move(t));
      }
    for (const char* o : {"image", "snap1", "snap2"}) {
      Txn t;
      t.remove(obj(o));
      store::Need need = co_await s->need(t);
      if (admit) {  // a client's
        need.set_log(1);
        EXPECT_EQ(co_await s->admit(need), 0) << o;
        t.need = need;
        t.omap_setkeys(obj("log"), {{o, bl(std::string(200, 'l'))}, {"_info", bl(std::string(900, 'i'))}});
      }
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << o << ", keys " << need.keys << ", counts " << need.counts;
      no_shortage(*s);
    }
    co_await s->checkpoint();
    no_shortage(*s);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Keys longer than half a page that begin alike in twos (or fours), and no further: the
// references above the leaves are as long. A client may send such keys (#182).
struct LongCase {
  const char* name;
  int pairs, alike;   // so many in a row share all but the end
  size_t key, value;
  bool names;         // objects with one locator, and such names, instead of omap pairs
  bool one_by_one;    // a checkpoint after every 50
};
void PrintTo(const LongCase& c, std::ostream* o) { *o << c.name; }
class LongKeysTest : public StoreTest, public ::testing::WithParamInterface<LongCase> {};
INSTANTIATE_TEST_SUITE_P(Keys, LongKeysTest,
                         ::testing::Values(LongCase{"p20x2509", 20, 2, 2509, 1600, false, false},
                                           LongCase{"p100x2509", 100, 2, 2509, 1600, false, false},
                                           LongCase{"p400x2509", 400, 2, 2509, 1600, false, false},
                                           LongCase{"p8000x2509", 8000, 2, 2509, 1600, false, false},
                                           LongCase{"p8000x1009", 8000, 4, 1009, 1600, false, false},
                                           LongCase{"p400x9000", 400, 2, 9000, 10, false, false},
                                           LongCase{"p400x2509oneByOne", 400, 2, 2509, 1600, false, true},
                                           LongCase{"names400", 400, 2, 2000, 2500, true, false}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(LongKeysTest, TheIndexStaysWithinWhatIsKept) {
  const LongCase c = GetParam();
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 300 << 20, opts), 0);
    auto s = co_await open();
    uint64_t bytes = 0;
    auto key = [&](int i) {
      std::string k = key_of("k", i / c.alike) + std::string(c.key - 9, char('a' + i / c.alike % 26)) + key_of("", i % c.alike).substr(4);
      return k;
    };
    auto name = [&](int i) { return ghobject_t(hobject_t(object_t(key(i)), std::string(2000, 'l'), CEPH_NOSNAP, 77, 1, "")); };
    for (int i = 0; i < c.pairs;) {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (const int end = std::min(c.pairs, i + 50); i < end; ++i) {
        bytes += c.key + c.value + (c.names ? 2300 : 0);
        if (c.names) t.setattr(name(i), "a", bl(std::string(c.value, 'v')));
        else kv[key(i)] = bl(std::string(c.value, 'v'));
      }
      if (!c.names) t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (c.one_by_one) co_await s->checkpoint();
      if (HasFailure()) co_return;
    }
    co_await s->checkpoint();
    const auto st = s->stats();
    std::cout << c.name << ": " << bytes / 4096 << " blocks of pairs, index " << st.index_bytes / 4096 << ", over " << st.ckpt_over
              << ", " << (s->failure().empty() ? "lives" : s->failure()) << std::endl;
    no_shortage(*s);
    EXPECT_LE(st.index_bytes / 4096, 4 * bytes / 4096 + 64);
    if (HasFailure()) co_return;
    // One small change, and it is as after a mount.
    Txn t;
    if (c.names) t.remove(name(c.pairs / 2));
    else t.omap_rmkeys(obj("o"), {key(c.pairs / 2)});
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    no_shortage(*s);
    co_await s->close();
    s = co_await open();
    if (!c.names) EXPECT_EQ(omap(*s, obj("o")).size(), size_t(c.pairs - 1));
    co_await fsck_clean(*s);
    Txn d;
    if (!c.names) d.remove(obj("o"));
    for (int i = 0; i < c.pairs && c.names; ++i)
      if (i != c.pairs / 2) d.remove(name(i));
    EXPECT_EQ(co_await s->commit(std::move(d)), 0);
    co_await s->checkpoint();
    no_shortage(*s);
    EXPECT_LT(s->stats().index_bytes, 64u << 10);
    co_await s->close();
  });
}

// The same against a model: keys of lengths around each limit, alike in families of up to
// five, that come, change and go in any order, with objects that have the longest names that
// Ceph allows. Then some come up, down or at random with a checkpoint after each. Some stores
// crash, and all are opened again with what they have. At the end some are filled to the brim,
// opened again, and changed as long as they take it.
class LongKeysModelTest : public StoreTest, public ::testing::WithParamInterface<int> {};
INSTANTIATE_TEST_SUITE_P(Seeds, LongKeysModelTest, ::testing::Range(0, 12));
// (Of 240 more, those that found an object made again in the layer that had removed it. They
// go as they went then: without the orders and the full store.)
INSTANTIATE_TEST_SUITE_P(Found, LongKeysModelTest, ::testing::Values(118, 126, 133, 191));
TEST_P(LongKeysModelTest, LongKeysMatchModel) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 256 << 20;
  std::mt19937 rng(GetParam());
  const bool more = GetParam() < 100 || GetParam() >= 1000;
  // (With the 9 bytes that the index adds: 32, 33, a quarter, half and a whole page.)
  const std::vector<size_t> lengths{23, 24, 25, 100, 1009, 1010, 2027, 2028, 4040, 4063, 4064, 9000};
  const size_t one = GetParam() % 3 ? lengths[rng() % lengths.size()] : 0;  // else of all lengths
  std::map<std::string, std::map<std::string, std::string>> model;
  auto oid = [&](const std::string& n) {
    if (n[0] != 'L') return ghobject_t(obj(n));
    hobject_t o(object_t(std::string(2047, 'n') + n.back()), std::string(2048, 'l'), CEPH_NOSNAP, 77, 1, std::string(256, 's'));
    return ghobject_t(o);
  };
  auto key = [&]() {
    const int family = int(rng() % 300);
    const size_t len = one ? one : lengths[size_t(family) % lengths.size()];
    std::string k = key_of("k", family);
    k.resize(len - 1, char('a' + family % 26));
    return k + char('0' + rng() % 5);
  };
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 512 << 20, opts), 0); });
  for (int round = 0; round < 4 && !HasFailure(); ++round)
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      auto check = [&] {
        no_shortage(*s);
        EXPECT_EQ(s->stats().objects, model.size());
        for (auto& [name, m] : model) EXPECT_TRUE(omap(*s, oid(name)) == m) << name;
      };
      check();
      for (int i = 0; i < 250 && !HasFailure(); ++i) {
        const std::string name = (rng() % 4 ? "o" : "L") + std::to_string(rng() % 6);
        auto& m = model[name];
        Txn t;
        t.touch(oid(name));
        switch (rng() % 10) {
          case 0: {
            const std::string to = (rng() % 4 ? "o" : "L") + std::to_string(rng() % 6);
            if (to == name) break;
            const auto copy = m;
            t.clone(oid(name), oid(to));
            model[to] = copy;
            break;
          }
          case 1: {
            std::string a = key(), b = key();
            if (b < a) std::swap(a, b);
            t.omap_rmkeyrange(oid(name), a, b);
            m.erase(m.lower_bound(a), m.lower_bound(b));
            break;
          }
          case 2:
            if (rng() % 4 == 0) {
              t.remove(oid(name));
              model.erase(name);
              break;
            }
            [[fallthrough]];
          case 3: {
            std::set<std::string> gone;
            for (int n = 1 + int(rng() % 20); n; --n) gone.insert(key());
            t.omap_rmkeys(oid(name), {gone.begin(), gone.end()});
            for (auto& k : gone) m.erase(k);
            break;
          }
          default: {
            std::map<std::string, ceph::bufferlist> kv;
            for (int n = 1 + int(rng() % (rng() % 4 ? 5 : 60)); n; --n) {
              const std::string k = key(), v(rng() % 3 ? rng() % 100 : rng() % 5000, char('a' + rng() % 26));
              kv[k] = bl(v);
              m[k] = v;
            }
            t.omap_setkeys(oid(name), std::move(kv));
          }
        }
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        if (rng() % 25 == 0) {
          co_await s->checkpoint();
          no_shortage(*s);
        }
      }
      co_await s->checkpoint();
      check();
      low_tree(*s);
      if (more) {
        // One place among the others, and a step from it each time.
        const std::string name = round % 2 ? "L1" : "o1";
        const size_t len = one ? one : lengths[rng() % lengths.size()];
        const int family = int(rng() % 300);
        std::vector<int> steps(60);
        for (int i = 0; i < 60; ++i) steps[size_t(i)] = i;
        if (round % 3 == 0) std::reverse(steps.begin(), steps.end());
        if (round % 3 == 2) std::shuffle(steps.begin(), steps.end(), rng);
        for (size_t i = 0; i < steps.size() && !HasFailure(); ++i) {
          auto step = [&](size_t at) {
            std::string k = key_of("k", family);
            k.resize(std::max<size_t>(len, 12) - 4, 'm');
            return k + key_of("", steps[at]).substr(3);
          };
          Txn t;
          const std::string v(rng() % 2 ? 1600 : 3, 's');
          t.touch(oid(name));
          t.omap_setkeys(oid(name), {{step(i), bl(v)}});
          model[name][step(i)] = v;
          if (i > 4 && rng() % 4 == 0) {
            const std::string k = step(rng() % i);
            t.omap_rmkeys(oid(name), {k});
            model[name].erase(k);
          }
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          co_await s->checkpoint();
          no_shortage(*s);
          low_tree(*s);
        }
        check();
      }
      co_await fsck_clean(*s);
      if (rng() % 2) co_await s->close();  // else a crash
    });
  if (!more || HasFailure()) return;
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    for (const size_t kib : {1024, 64, 4})
      for (int rc = 0, n = 0; rc == 0; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(kib) + "." + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        rc = co_await s->commit(std::move(t));
        EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
      }
    co_await s->checkpoint();
    no_shortage(*s);
    co_await s->close();
  });
  for (int turn = 0; turn < 2 && !HasFailure(); ++turn)
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      for (int i = 0; i < 200 && !HasFailure(); ++i) {
        const std::string name = (rng() % 4 ? "o" : "L") + std::to_string(rng() % 6), k = key();
        Txn t;
        t.touch(oid(name));
        const bool gone = rng() % 3 == 0;
        if (gone) t.omap_rmkeys(oid(name), {k});
        else t.omap_setkeys(oid(name), {{k, bl("new")}});
        const int rc = co_await s->commit(std::move(t));
        EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
        if (rc == 0) {
          if (gone) model[name].erase(k);
          else model[name][k] = "new";
        }
        if (rng() % 40 == 0) co_await s->checkpoint();
      }
      co_await s->checkpoint();
      no_shortage(*s);
      low_tree(*s);
      for (auto& [name, m] : model) EXPECT_TRUE(omap(*s, oid(name)) == m) << name;
      co_await fsck_clean(*s);
      if (turn) co_await s->close();  // else a crash
    });
}

// A tree of long keys, and then small changes at many places: each parts a leaf, and the new
// reference is as long as what the keys in the tree have in common, not those that come. Also
// after a mount.
class LongKeysPartedTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<size_t, bool>> {};
INSTANTIATE_TEST_SUITE_P(KeyAndMount, LongKeysPartedTest, ::testing::Combine(::testing::Values(100, 1009, 1900, 2509), ::testing::Bool()));
TEST_P(LongKeysPartedTest, SmallChangesFit) {
  const auto [len, mount] = GetParam();
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  run([&, len = len, mount = mount]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 400 << 20, opts), 0);
    auto s = co_await open();
    constexpr int kPairs = 6000;
    auto key = [&](int i) { return key_of("k", i / 4) + std::string(len - 9, char('a' + i / 4 % 26)) + key_of("", i % 4).substr(4); };
    for (int i = 0; i < kPairs; i += 100) {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 100; ++k) kv[key(k)] = bl(std::string(100, 'v'));
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    if (mount) {
      co_await s->close();
      s = co_await open();
    }
    for (int turn = 0; turn < 3; ++turn) {
      for (int i = turn; i < kPairs; i += 4) {  // one of each four becomes larger
        Txn t;
        t.omap_setkeys(obj("o"), {{key(i), bl(std::string(1500, char('A' + turn)))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();
      no_shortage(*s);
    }
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// One small change, or a few, deep in a tree whose pages above the leaves are all large: each
// is a path that is written again. With room to spare, also after a mount; and on a full store,
// where a small object among those pairs still goes.
struct DeepCase {
  const char* name;
  int pairs;
  size_t len;
  bool mount, full;
};
void PrintTo(const DeepCase& c, std::ostream* o) { *o << c.name; }
class LongKeysDeepTest : public StoreTest, public ::testing::WithParamInterface<DeepCase> {};
INSTANTIATE_TEST_SUITE_P(Keys, LongKeysDeepTest,
                         ::testing::Values(DeepCase{"k1009", 8000, 1009, false, false}, DeepCase{"k2509", 6000, 2509, false, false},
                                           DeepCase{"k9000", 2000, 9000, false, false}, DeepCase{"k60000", 400, 60000, false, false},
                                           DeepCase{"k2509mount", 6000, 2509, true, false}, DeepCase{"k9000mount", 2000, 9000, true, false},
                                           DeepCase{"k60000mount", 400, 60000, true, false}, DeepCase{"k2509full", 6000, 2509, false, true},
                                           DeepCase{"k9000full", 2000, 9000, false, true}, DeepCase{"k60000full", 400, 60000, false, true}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(LongKeysDeepTest, AFewChangesFit) {
  const DeepCase c = GetParam();
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.ckpt_at = 0.95;
  opts.index_memory = 1 << 30;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 600 << 20, opts), 0);
    auto s = co_await open();
    auto key = [&](int i) { return key_of("k", i / 2) + std::string(c.len - 9, char('a' + i / 2 % 26)) + key_of("", i % 2).substr(4); };
    // Each pair is of an object of its own, in the order of the pairs.
    std::vector<int> have;
    for (int i = 0; i < c.pairs; i += 20) {
      Txn t;
      for (int k = i; k < i + 20; k += 2, have.push_back(k / 2))
        t.omap_setkeys(obj("p" + std::to_string(k / 2)), {{key(k), bl(std::string(1600, 'v'))}, {key(k + 1), bl(std::string(1600, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    no_shortage(*s);
    if (c.mount) {
      co_await s->close();
      s = co_await open();
    }
    // Room is kept for the paths to what changes, not for all that is long in the tree: with one
    // small change, all but 24 MiB of what is free can still be had.
    {
      Txn t;
      t.omap_setkeys(obj("small"), {{"k", bl("v")}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      store::Need n;
      n.blocks = uint64_t((1 - s->used_ratio()) * double(s->data_size()) / 4096) - (24 << 20) / 4096;
      EXPECT_TRUE(s->commit_has_room(n));
    }
    std::mt19937 rng(3);
    std::shuffle(have.begin(), have.end(), rng);
    if (c.full)
      for (const size_t kib : {1024, 64, 4})
        for (int rc = 0, n = 0; rc == 0; ++n) {
          Txn t;
          t.write(obj("fill" + std::to_string(kib) + "." + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
          rc = co_await s->commit(std::move(t));
        }
    for (const int some : {1, 1, 2, 3, 5, 10, 30, 80}) {
      for (int i = 0; i < some; ++i) {
        const int o = have.back();
        have.pop_back();
        Txn t;
        if (c.full || i % 2) t.remove(obj("p" + std::to_string(o)));
        else t.omap_setkeys(obj("p" + std::to_string(o)), {{key(2 * o), bl(std::string(3000, 'w'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0) << some;
      }
      co_await s->checkpoint();
      no_shortage(*s);
      if (HasFailure()) co_return;
    }
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Families of keys that are alike and fill less than a page each, but not two of them together
// (#200): one pair changed, and all leaves under its parent were read and written again, since
// each was joined with what was left over from the one before. Now it is a few blocks; and a
// store that is full of them, and of data, takes changes as long as it lets them in.
struct FamilyCase {
  int len, alike;
  size_t value;
};
void PrintTo(const FamilyCase& c, std::ostream* o) { *o << c.len << "x" << c.alike << "v" << c.value; }
class FamiliesTest : public StoreTest, public ::testing::WithParamInterface<FamilyCase> {};
INSTANTIATE_TEST_SUITE_P(Keys, FamiliesTest,
                         ::testing::Values(FamilyCase{140, 30, 1}, FamilyCase{1362, 8, 1}, FamilyCase{1900, 3, 1}, FamilyCase{60, 30, 1},
                                           FamilyCase{200, 20, 1}, FamilyCase{450, 5, 1}, FamilyCase{3000, 4, 1}, FamilyCase{140, 7, 1},
                                           FamilyCase{700, 3, 200}, FamilyCase{140, 1000, 1}));
TEST_P(FamiliesTest, OneChangeWritesAFewBlocks) {
  const FamilyCase c = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.log_size = 64 << 20;
  opts.index_memory = 256 << 20;
  const int n = std::min(100000, int((60 << 20) / (c.len + 20)));
  auto key = [&](int i) {
    std::string k = key_of("d", i / c.alike);
    k.resize(size_t(c.len) - 4, char('a' + i / c.alike % 26));
    return k + key_of("", i % c.alike).substr(2);
  };
  std::mt19937 rng(17);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 400 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < n; i += 500) {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < std::min(n, i + 500); ++k) kv[key(k)] = bl(std::string(c.value, 'v'));
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    // One is changed, one comes, one goes: at the start of a family, in it, at its end.
    uint64_t most = 0;
    for (int i = 0; i < 60; ++i) {
      const int at = int(rng() % uint32_t(n / c.alike)) * c.alike + (i % 4 == 0 ? 0 : i % 4 == 1 ? c.alike - 1 : int(rng() % uint32_t(c.alike)));
      Txn t;
      if (i % 3 == 0) t.omap_setkeys(obj("o"), {{key(at), bl("w")}});
      if (i % 3 == 1) t.omap_setkeys(obj("o"), {{key(at) + "+", bl("w")}});
      if (i % 3 == 2) t.omap_rmkeys(obj("o"), {key(at)});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      no_shortage(*s);
      most = std::max(most, s->stats().last_ckpt_bytes / 4096);
    }
    // (With the header, the bitmap's block, the leaf of the object, and those above both.)
    EXPECT_LE(most, 24u + 6 * uint64_t(c.len) / 1000);
    std::cout << "index " << s->stats().index_bytes / 4096 << " blocks, at most " << most << " written for one" << std::endl;
    low_tree(*s);
    co_await fsck_clean(*s, false);
    for (const size_t kib : {1024, 64, 4})
      for (int rc = 0, f = 0; rc == 0; ++f) {
        Txn t;
        t.write(obj("fill" + std::to_string(kib) + "." + std::to_string(f)), 0, bl(std::string(kib << 10, 'f')));
        rc = co_await s->commit(std::move(t));
      }
    co_await s->checkpoint();
    // Full: many before a checkpoint, far from each other.
    int taken = 0;
    for (int turn = 0; turn < 3; ++turn) {
      for (int i = 0; i < 200; ++i) {
        Txn t;
        t.omap_setkeys(obj("o"), {{key(int(rng() % uint32_t(n))), bl("z")}});
        const int rc = co_await s->commit(std::move(t));
        EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
        taken += rc == 0;
      }
      co_await s->checkpoint();
      no_shortage(*s);
    }
    EXPECT_GT(taken, 20);
    co_await fsck_clean(*s, false);
    co_await s->close();
    s = co_await open();
    EXPECT_TRUE(s);
    if (!s) co_return;
    no_shortage(*s);
    co_await s->close();
  });
}

// Numbers in the header that are wrong: the store opens, and fsck with repair counts them anew.
TEST_F(StoreTest, WrongNumbersOfTheIndexAreRepaired) {
  opts.idle_ckpt_ms = 0;
  for (const int64_t number : {int64_t(0), int64_t(1000000000), INT64_MAX}) {
    SCOPED_TRACE(number);
    opts.index_number = number;
    store::StoreStats right;
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
      auto s = co_await open();
      for (int i = 0; i < 40; ++i) {
        Txn t;
        t.omap_setkeys(obj("o"), {{key_of("k", i / 2) + std::string(2500, 'x') + std::to_string(i % 2), bl(std::string(1600, 'v'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      co_await s->checkpoint();
      right = s->stats();
      co_await s->close();
    });
    opts.index_number = -1;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_TRUE(s);
      if (!s) co_return;
      EXPECT_EQ(s->stats().index_above, uint64_t(number));
      auto r = co_await s->fsck(true);
      EXPECT_GE(r.errors, 1u);
      r = co_await s->fsck(true, true, true);
      EXPECT_GE(r.repaired, 1u);
      EXPECT_EQ(s->stats().index_above, right.index_above);
      EXPECT_EQ(s->stats().index_longest, right.index_longest);
      EXPECT_EQ(s->failure(), "");
      co_await fsck_clean(*s);
    });  // no close: it is in the header
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_EQ(s->stats().index_above, right.index_above);
      EXPECT_EQ(s->stats().index_longest, right.index_longest);
      EXPECT_TRUE(s->stats().index_keys_known);
      Txn t;
      t.remove(obj("o"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().index_levels, 0u);
      no_shortage(*s);
      co_await s->close();
    });
  }
}

// A few short keys in a checkpoint give a tree of long keys one level more, and what is
// committed while it runs is reckoned with that level: when it is done, no more is needed for
// these than was kept.
TEST_F(StoreTest, ALevelThatARunningCheckpointAdds) {
  opts.idle_ckpt_ms = 0;
  opts.log_size = 64 << 20;
  opts.index_memory = 256 << 20;
  bool held = false;
  opts.hold_ckpt = [&] { return held; };
  std::mt19937 rng(5);
  constexpr int kPairs = 14500;  // (so many that the root is nearly full)
  auto key = [](int i) { return key_of("d", i / 40) + std::string(240, char('a' + i / 40 % 26)) + key_of("", i % 40).substr(2); };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 400 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < kPairs; i += 500) {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 500; ++k) kv[key(k)] = bl(std::string(900, 'v'));
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    const uint64_t levels = s->stats().index_levels;
    EXPECT_GE(levels, 3u);
    int turns = 0;
    for (; s->stats().index_levels == levels && turns < 100 && !HasFailure(); ++turns) {
      Txn t;  // four short ones
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 0; k < 4; ++k) kv[key_of("d", int(rng() % (kPairs / 40))) + key_of("", int(rng() % 1000000))] = bl(std::string(900, 's'));
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      held = true;
      rt::WaitGroup wg;
      wg.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        co_await s->checkpoint();
        wg.done();
      });
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      for (int k = 0; k < 70; ++k) {
        Txn c;
        c.omap_setkeys(obj("o"), {{key(int(rng() % kPairs)), bl(std::string(900, 'w'))}});
        EXPECT_EQ(co_await s->commit(std::move(c)), 0);
      }
      held = false;
      co_await wg.wait();
      no_shortage(*s);
    }
    std::cout << "level " << s->stats().index_levels << " after " << turns << " checkpoints, index " << s->stats().index_bytes / 4096 << " blocks" << std::endl;
    EXPECT_EQ(s->stats().index_levels, levels + 1);
    co_await s->checkpoint();
    no_shortage(*s);
    co_await fsck_clean(*s, false);
    co_await s->close();
  });
}

// A store that a build from before #182 has damaged (tests/data/make_damaged_tree_store.cc): all
// its pages can be read, but keys are missing. fsck with repair does not count what is left
// and write it into a header: the older one may name a tree that is whole.
TEST_F(StoreTest, RepairLeavesTheHeadersOfADamagedTree) {
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-damaged-tree.img.xz > " + path).c_str()), 0);
  opts.idle_ckpt_ms = 0;
  opts.log_size = 4 << 20;
  auto bytes = [&] {
    std::ifstream f(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(f), {});
  };
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_TRUE(s);
    if (!s) co_return;
    EXPECT_FALSE(s->stats().index_keys_known);
    const std::string before = bytes();
    const auto checkpoints = s->stats().checkpoints;
    const auto r = co_await s->fsck(true, true, true);
    EXPECT_GE(r.errors, 1u);
    EXPECT_EQ(r.orphans, 0u);
    EXPECT_TRUE(std::any_of(r.problems.begin(), r.problems.end(), [](auto& w) { return w.find("keys out of order") != w.npos; }));
    EXPECT_EQ(r.repaired, 0u);
    EXPECT_EQ(s->stats().checkpoints, checkpoints);
    EXPECT_FALSE(s->stats().index_keys_known);
    EXPECT_TRUE(bytes() == before);
  });
}

// Orders that could make a tree of long keys grow at one place, a checkpoint after each step
// (#182: with descending keys each step added a level, until the level's byte wrapped and all
// was lost). The levels stay within what two children in each page make, no page is left
// with one, and every checkpoint has its room.
struct OrderCase {
  const char* order;
  int kind;  // 0: 9000 bytes, alike but for the end, 1: 2500, alike in twos, 2: 1500, alike, 3: names at Ceph's limits
             // 4: of any length, alike in families, 5: usual
};
void PrintTo(const OrderCase& c, std::ostream* o) { *o << c.order << c.kind; }
class LongKeysOrderTest : public StoreTest, public ::testing::WithParamInterface<OrderCase> {};
std::vector<OrderCase> order_cases() {
  std::vector<OrderCase> all;
  for (const char* o : {"down", "up", "random", "inward", "outward", "saw", "ranges", "queueUp", "queueDown", "zigzag"})
    for (int k = 0; k < 6; ++k) all.push_back({o, k});
  return all;
}
INSTANTIATE_TEST_SUITE_P(Orders, LongKeysOrderTest, ::testing::ValuesIn(order_cases()),
                         [](auto& i) { return i.param.order + std::to_string(i.param.kind); });
TEST_P(LongKeysOrderTest, TheTreeStaysLow) {
  const OrderCase c = GetParam();
  const std::string order = c.order;
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.index_memory = 256 << 20;
  std::mt19937 rng(11);
  // (More than 255 for the first one, which wrapped.)
  const int n = order == "down" && (c.kind == 0 || c.kind == 3) ? 600 : 240;
  auto key = [&](int i) -> std::string {
    char at[16];
    std::snprintf(at, sizeof at, "%06d", i);
    switch (c.kind) {
      case 0: return std::string(9000, 'a') + at;
      case 1: return key_of("k", i / 2) + std::string(2500, 'x') + at;
      case 2: return std::string(1500, 'a') + at;
      case 4: return key_of("k", i / 5) + std::string(size_t(i / 5 * 7919 % 6000), 'x') + at;
      default: return std::string("rbd_data.") + at;
    }
  };
  auto name = [&](int i) {
    char at[16];
    std::snprintf(at, sizeof at, "%06d", i);
    return ghobject_t(hobject_t(object_t(std::string(2042, 'n') + at), std::string(2048, 'l'), CEPH_NOSNAP, 77, 1, std::string(256, 's')));
  };
  std::vector<int> in(n);
  for (int i = 0; i < n; ++i) in[i] = i;
  if (order == "down" || order == "queueDown" || order == "saw") std::reverse(in.begin(), in.end());
  if (order == "random") std::shuffle(in.begin(), in.end(), rng);
  if (order == "inward" || order == "outward")
    for (int i = 0; i < n; ++i) in[order == "inward" ? i : n - 1 - i] = i % 2 ? n - 1 - i / 2 : i / 2;
  if (order == "zigzag")  // all between two that are there already, now from one side, now from the other
    for (int i = 0; i < n; ++i) in[i] = i < 40 ? (i < 20 ? i : n - 1 - (i - 20)) : i % 2 ? 20 + (i - 40) / 2 : n - 21 - (i - 40) / 2;
  std::set<int> have;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 600 << 20, opts), 0);
    auto s = co_await open();
    auto change = [&](const std::vector<int>& put, const std::vector<int>& gone, bool range = false) -> rt::Task<void> {
      Txn t;
      if (c.kind == 3) {
        for (int i : put) t.touch(name(i));
        for (int i : gone) t.remove(name(i));
      } else {
        std::map<std::string, ceph::bufferlist> kv;
        for (int i : put) kv[key(i)] = bl(std::string(size_t(i % 3 ? 2 : 1200), 'v'));
        if (!kv.empty()) t.omap_setkeys(obj("o"), std::move(kv));
        std::vector<std::string> ks;
        for (int i : gone) ks.push_back(key(i));
        if (range && !gone.empty()) t.omap_rmkeyrange(obj("o"), key(gone.front()), key(gone.back() + 1));
        else if (!ks.empty()) t.omap_rmkeys(obj("o"), std::move(ks));
      }
      for (int i : put) have.insert(i);
      for (int i : gone) have.erase(i);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      low_tree(*s);
    };
    uint64_t most_levels = 0, most = 0;
    for (int i = 0; i < n && !HasFailure(); ++i) {
      std::vector<int> gone;
      if (order.starts_with("queue") && i >= 40) gone = {in[i - 40]};
      co_await change({in[i]}, gone);
      if (order == "saw" && i % 5 == 4) {  // of each five the middle three go again
        co_await change({}, {in[i - 1], in[i - 2]});
        co_await change({}, {in[i - 3]});
      }
      if (order == "ranges" && i % 12 == 11) {
        std::vector<int> r;
        const int from = i - 11 + int(rng() % 4), to = from + 4 + int(rng() % 5);
        for (int k = from; k < to; ++k) r.push_back(k);
        co_await change({}, r, true);
      }
      most_levels = std::max(most_levels, s->stats().index_levels);
      most = std::max(most, s->stats().index_bytes / 4096);
      if (i % 60 == 59) co_await fsck_clean(*s, false);
    }
    // And all goes again: from the other end, half of it at random, then in one.
    std::vector<int> left(have.begin(), have.end());
    std::shuffle(left.begin(), left.end(), rng);
    for (size_t i = 0; i < left.size() / 2 && !HasFailure(); i += 3) co_await change({}, {left.begin() + long(i), left.begin() + long(std::min(i + 3, left.size() / 2))});
    no_shortage(*s);
    co_await fsck_clean(*s);
    std::cout << c.order << c.kind << ": levels " << most_levels << ", index " << most << " blocks" << std::endl;
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (c.kind == 3) {
      for (int i = 0; i < n; ++i) EXPECT_EQ(s->lookup(name(i)) != nullptr, have.contains(i)) << i;
    } else {
      const auto m = omap(*s, obj("o"));
      EXPECT_EQ(m.size(), have.size());
      for (int i : have) EXPECT_TRUE(m.contains(key(i))) << i;
    }
    co_await s->close();
  });
}

// A store of long keys, full to the brim, closed, opened: small changes go in as long as they are
// taken, and none that was taken makes a checkpoint lack room. Also if its header is of an older
// build, and what is above the leaves is counted at the mount.
class LongKeysFullTest : public StoreTest, public ::testing::WithParamInterface<std::tuple<int, size_t, bool>> {};
INSTANTIATE_TEST_SUITE_P(StoreKeyHeader, LongKeysFullTest,
                         ::testing::Combine(::testing::Values(128, 256), ::testing::Values(1500, 9000, 60000), ::testing::Bool()));
TEST_P(LongKeysFullTest, SmallChangesAfterAMount) {
  const auto [mib, len, numbers] = GetParam();
  opts.idle_ckpt_ms = 0;
  opts.log_size = 16 << 20;
  opts.ckpt_at = 0.95;
  opts.index_numbers = numbers;
  run([&, mib = mib, len = len]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, uint64_t(mib) << 20, opts), 0);
    auto s = co_await open();
    auto key = [&](int i) { return key_of("k", i / 2) + std::string(len, 'x') + std::to_string(i % 2); };
    const int objects = int(std::min<size_t>(800, (24 << 20) / len / 2));
    for (int o = 0; o < objects; ++o) {
      Txn t;
      t.omap_setkeys(obj("p" + std::to_string(o)), {{key(2 * o), bl(std::string(1600, 'v'))}, {key(2 * o + 1), bl(std::string(1600, 'v'))}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (const size_t kib : {1024, 64, 4})
      for (int rc = 0, n = 0; rc == 0; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(kib) + "." + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        rc = co_await s->commit(std::move(t));
      }
    co_await s->checkpoint();
    const auto was = s->stats();
    co_await s->close();
    for (int turn = 0; turn < 2; ++turn) {
      s = co_await open();
      if (!s) co_return;
      EXPECT_TRUE(s->stats().index_known);
      EXPECT_EQ(s->stats().index_keys_known, opts.index_numbers);
      EXPECT_EQ(s->stats().index_above, was.index_above) << turn;
      EXPECT_EQ(s->stats().index_wide, was.index_wide) << turn;
      int taken = 0;
      for (int o = 0; o < objects; ++o) {
        Txn t;
        t.omap_setkeys(obj("p" + std::to_string(o)), {{"small" + std::to_string(turn), bl("v")}});
        if (co_await s->commit(std::move(t)) != 0) break;
        ++taken;
      }
      co_await s->checkpoint();
      no_shortage(*s);
      if (turn == 0) std::cout << taken << " of " << objects << " taken" << std::endl;
      Txn t;  // and it can be made empty
      t.remove(obj("p" + std::to_string(turn)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      no_shortage(*s);
      if (HasFailure() || turn == 1) break;
      co_await s->close();
      break;
    }
    if (HasFailure()) co_return;
    s = co_await open();
    for (int o = 1; o < objects && !HasFailure(); o += 7) {
      Txn t;
      t.remove(obj("p" + std::to_string(o)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0) << o;
      if (o % 5 == 0) co_await s->checkpoint();
    }
    co_await s->checkpoint();
    no_shortage(*s);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// One long key among usual ones makes the store keep more room only while it is there.
TEST_F(StoreTest, ALongKeyThatIsGoneCostsNothing) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 400 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 20000; i += 1000) {
      Txn t;
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 1000; ++k) kv[key_of("k", k)] = bl(std::string(100, 'v'));
      t.omap_setkeys(obj("o"), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    EXPECT_LE(s->stats().index_longest, 256u);
    for (const char* how : {"object", "key", "range", "clear"}) {
      SCOPED_TRACE(how);
      const std::string longer(3000, 'l'), h = how;
      Txn t;
      t.omap_setkeys(obj("client"), {{longer, bl("v")}, {"other", bl("v")}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().index_longest, 3009u);
      EXPECT_GE(s->stats().index_long_keys, 1u);
      t = Txn();
      if (h == "object") t.remove(obj("client"));
      if (h == "key") t.omap_rmkeys(obj("client"), {longer});
      if (h == "range") t.omap_rmkeyrange(obj("client"), "l", "m");
      if (h == "clear") t.omap_clear(obj("client"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      EXPECT_EQ(s->stats().index_long_keys, 0u);
      EXPECT_LE(s->stats().index_longest, 256u);
      co_await fsck_clean(*s);
    }
    co_await s->close();
  });
}

// Many long keys that go at once: most of their leaves go without a look at what is in them, but
// for one, whether they have such keys.
TEST_F(StoreTest, LongKeysThatGoWithTheirLeaves) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 400 << 20, opts), 0);
    auto s = co_await open();
    // (3000: more than are looked at in one checkpoint. The rest counts on, until the tree is empty.)
    for (const int n : {40, 1000, 3000})
      for (const bool whole : {false, true}) {
        SCOPED_TRACE(n);
        for (int i = 0; i < n; i += 100) {
          Txn t;
          std::map<std::string, ceph::bufferlist> kv;
          for (int k = i; k < std::min(i + 100, n); ++k) kv[key_of("k", k) + std::string(600, 'x')] = bl(std::string(3000, 'v'));
          t.omap_setkeys(obj("o"), std::move(kv));
          t.setattr(obj("stays"), "_", bl("v"));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        co_await s->checkpoint();
        EXPECT_GE(s->stats().index_long_keys, uint64_t(n));
        Txn t;
        if (whole) t.remove(obj("o"));
        else t.omap_rmkeyrange(obj("o"), "k", "l");
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        co_await s->checkpoint();
        no_shortage(*s);
        if (n <= 1000) {
          EXPECT_EQ(s->stats().index_long_keys, 0u);
          EXPECT_LE(s->stats().index_longest, 256u);
        } else {
          EXPECT_GT(s->stats().index_long_keys, 0u);
          t = Txn();
          t.remove(obj("o"));
          t.remove(obj("stays"));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
          co_await s->checkpoint();
          EXPECT_EQ(s->stats().index_long_keys, 0u);
          EXPECT_EQ(s->stats().index_longest, 0u);
        }
        co_await fsck_clean(*s, false);
      }
    co_await s->close();
  });
}

// A tree that would need more levels than a page can say (here: than 3) stops the store before
// anything is written over: what was acked is in the log, and is there when it is opened again.
TEST_F(StoreTest, NoCheckpointWithMoreLevelsThanThereCanBe) {
  opts.log_size = 64 << 20;
  opts.idle_ckpt_ms = 0;
  opts.index_levels = 3;
  int acked = 0;
  auto key = [](int i) { return std::string(9000, 'a') + key_of("", 1000 - i); };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
    auto s = co_await open();
    for (int rc = 0; rc == 0 && acked < 200;) {
      Txn t;
      t.omap_setkeys(obj("o"), {{key(acked), bl("v")}});
      rc = co_await s->commit(std::move(t));
      if (rc == 0) {
        ++acked;
        co_await s->checkpoint();
      }
    }
    EXPECT_NE(s->failure(), "");
    EXPECT_LE(s->stats().index_levels, 3u);
    EXPECT_GT(acked, 8);
    EXPECT_LT(acked, 200);
  });
  opts.index_levels = 255;
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    const auto m = omap(*s, obj("o"));
    EXPECT_EQ(m.size(), size_t(acked));
    for (int i = 0; i < acked; ++i) EXPECT_TRUE(m.contains(key(i))) << i;
    co_await s->checkpoint();
    no_shortage(*s);
    low_tree(*s);
    EXPECT_GT(s->stats().index_levels, 3u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Attributes with names as long as Ceph takes (256), and values: they are in the object's
// entry, not in a key.
TEST_F(StoreTest, LongestAttributeNames) {
  opts.idle_ckpt_ms = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
    auto s = co_await open();
    auto oid = [](int i) { return ghobject_t(hobject_t(object_t(std::string(2047, 'n') + char('a' + i)), std::string(2048, 'l'), CEPH_NOSNAP, 77, 1, std::string(256, 's'))); };
    auto name = [](int i) { return "_" + std::string(252, 'a') + std::to_string(100 + i); };
    for (int o = 0; o < 20; ++o) {
      Txn t;
      for (int i = 0; i < 40; ++i) t.setattr(oid(o), name(i), bl(std::string(size_t(i * 50), 'v')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
    }
    no_shortage(*s);
    co_await fsck_clean(*s);
    co_await s->close();
    s = co_await open();
    for (int o = 0; o < 20; ++o) {
      const auto on = s->lookup(oid(o));
      EXPECT_TRUE(on);
      if (!on) continue;
      EXPECT_EQ(on->xattrs.size(), 40u);
      for (auto& [k, v] : on->xattrs) EXPECT_EQ(k.size(), 256u);
      Txn t;
      t.remove(oid(o));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    no_shortage(*s);
    EXPECT_EQ(s->stats().index_bytes, 0u);
    co_await s->close();
  });
}

// The header has what the tree is like above the leaves, and its longest key: the same after
// a mount, also after a crash, when the log has more. fsck_clean() compares them with the tree.
TEST_F(StoreTest, TheHeaderHasTheNumbersOfTheIndex) {
  opts.log_size = 32 << 20;
  opts.idle_ckpt_ms = 0;
  using Numbers = std::tuple<bool, uint64_t, uint64_t, uint64_t>;
  auto of = [](const Store& s) {
    const auto st = s.stats();
    return Numbers{st.index_known, st.index_above, st.index_wide, st.index_longest};
  };
  auto put = [](Store& s, int from, int n, size_t len) -> rt::Task<void> {
    Txn t;
    std::map<std::string, ceph::bufferlist> kv;
    for (int i = from; i < from + n; ++i) kv[key_of("k", i / 2) + std::string(len - 9, 'x') + key_of("", i % 2).substr(4)] = bl(std::string(1600, 'v'));
    t.omap_setkeys(obj("o"), std::move(kv));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  };
  Numbers was;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 200 << 20, opts), 0);
    auto s = co_await open();
    EXPECT_EQ(of(*s), Numbers(true, 0, 0, 0)) << "nothing in it";
    co_await put(*s, 0, 200, 100);
    co_await s->checkpoint();
    EXPECT_GT(s->stats().index_above, 0u);
    EXPECT_EQ(s->stats().index_wide, 0u);
    EXPECT_EQ(s->stats().index_longest, 109u);
    co_await fsck_clean(*s);
    co_await put(*s, 200, 200, 9000);
    co_await s->checkpoint();
    EXPECT_GT(s->stats().index_wide, 100u);
    EXPECT_EQ(s->stats().index_longest, 9009u);
    co_await fsck_clean(*s);
    was = of(*s);
    co_await put(*s, 400, 10, 12000);  // in the log only
    EXPECT_EQ(of(*s), was);
  });
  run([&]() -> rt::Task<void> {  // after a crash
    auto s = co_await open();
    // (The mount has put the log's into the tree. What was there before it knows from the header.)
    EXPECT_EQ(s->stats().index_longest, 12009u);
    EXPECT_GT(of(*s), was);
    co_await fsck_clean(*s);
    was = of(*s);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(of(*s), was);
    co_await fsck_clean(*s);
    Txn t;
    t.remove(obj("o"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    EXPECT_EQ(of(*s), Numbers(true, 0, 0, 0)) << "empty again";
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// A store with a tree of a build that did not write them: they are not known, and are not
// written as if they were, however many checkpoints come. Once the tree has been empty they
// are. tests/data/make_v8_tree_store.cc made it.
TEST_F(StoreTest, NumbersThatAnOlderBuildDidNotWrite) {
  opts.idle_ckpt_ms = 0;
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v8-tree.img.xz > " + path).c_str()), 0);
  uint64_t lone = 400;
  for (int turn = 0; turn < 3; ++turn)
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      // (What is above the leaves was counted at the first mount, and is in the header then.)
      EXPECT_TRUE(s->stats().index_known) << turn;
      EXPECT_FALSE(s->stats().index_keys_known) << turn;
      EXPECT_GT(s->stats().index_above, 10u);
      EXPECT_GE(s->stats().index_longest, 2509u);
      EXPECT_EQ(omap(*s, obj("o")).size(), 60u);
      Txn t;
      t.omap_setkeys(obj("new"), {{"k" + std::to_string(turn), bl("v")}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
      EXPECT_FALSE(s->stats().index_keys_known) << turn;
      no_shortage(*s);
      // It has pages with one child, which such builds made. Those that are written again are gone.
      const auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, r.orphans);
      EXPECT_LT(r.lone_pages, lone);
      lone = r.lone_pages;
      co_await s->close();
    });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    // All is there, and can be changed one by one, from the first on: that joins all of them.
    for (int i = 0; i < 60; ++i) {
      Txn t;
      t.omap_setkeys(obj("o"), {{key_of("k", i / 2) + std::string(2501, char('a' + i / 2 % 26)) + char('0' + i % 2), bl("less")}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (i % 5 == 0) co_await s->checkpoint();
    }
    co_await s->checkpoint();
    EXPECT_EQ(omap(*s, obj("o")).size(), 60u);
    no_shortage(*s);
    co_await fsck_clean(*s);
    Txn t;
    t.remove(obj("o"));
    t.remove(obj("new"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->checkpoint();
    EXPECT_TRUE(s->stats().index_keys_known);
    t = Txn();
    t.omap_setkeys(obj("o"), {{std::string(3000, 'k'), bl("v")}});
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_TRUE(s->stats().index_keys_known);
    EXPECT_EQ(s->stats().index_longest, 3009u);
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// What a transaction needs has its longest key in it, and what is long of all of them.
TEST_F(StoreTest, TheNeedHasTheLongKeys) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    Txn usual;
    usual.omap_setkeys(obj("o"), {{std::string(23, 'k'), bl("v")}});  // 32 with the 9 of the index
    const uint64_t name = store::object_key_size(ghobject_t(obj("o")));
    EXPECT_EQ(name, store::object_key(ghobject_t(obj("o"))).size());
    store::Need n = co_await s->need(usual);
    EXPECT_EQ(n.longest, std::max<uint64_t>(32, name));
    const uint64_t rest = name - std::min<uint64_t>(name, 32);
    EXPECT_EQ(n.long_bytes, rest);
    Txn t;
    t.omap_setkeys(obj("o"), {{std::string(24, 'k'), bl("v")}, {std::string(5000, 'k'), bl("v")}});
    n = co_await s->need(t);
    EXPECT_EQ(n.longest, 5009u);
    EXPECT_EQ(n.long_bytes, rest + 1 + 5009 - 32);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    Txn c;
    c.clone(obj("o"), obj("c"));  // the pairs go into the index again
    EXPECT_GE((co_await s->need(c)).longest, 5009u);
    // An object that is in the layer costs nothing more; one that it has removed is new again.
    Txn made, gone, again;
    const hobject_t x(object_t(std::string(2000, 'x')), "", CEPH_NOSNAP, 1, 1, "");
    made.touch(x), gone.remove(x), again.touch(x);
    const uint64_t held = (co_await s->need(made)).held;
    EXPECT_GT(held, 2000u);
    EXPECT_EQ(co_await s->commit(std::move(made)), 0);
    EXPECT_EQ((co_await s->need(again)).held, 0u);
    co_await s->checkpoint();
    EXPECT_EQ(co_await s->commit(std::move(gone)), 0);
    EXPECT_EQ((co_await s->need(again)).held, held);
    // Keys that a transaction sets and clones go in twice.
    Txn both;
    std::map<std::string, ceph::bufferlist> kv;
    for (int i = 0; i < 200; ++i) kv[key_of("k", i / 2) + std::string(2500, 'x') + std::to_string(i % 2)] = bl(std::string(1600, 'v'));
    both.omap_setkeys(obj("both"), std::move(kv));
    const uint64_t once = (co_await s->need(both)).long_bytes;
    both.clone(obj("both"), obj("copy"));
    EXPECT_GE((co_await s->need(both)).long_bytes, 2 * once - 100);
    EXPECT_EQ(co_await s->commit(std::move(both)), 0);
    co_await s->checkpoint();
    no_shortage(*s);
    // What could never go in is not said to fit, by any of those that are asked.
    store::Need far;
    far.keys = far.large = 2000;
    far.bytes = 2000 * 2600;
    EXPECT_TRUE(s->could_fit(far));
    EXPECT_EQ(far.long_refs(), 0u);
    const uint64_t size = far.size();
    far.longest = 2509;
    far.longs = 2000;
    far.long_bytes = 2000 * 2477;
    EXPECT_GT(far.long_refs(), 2000u);
    EXPECT_EQ(far.size(), size + 4096 * far.long_refs());
    if (!s->has_room(far)) EXPECT_FALSE(s->could_fit(far));
    // Names as long as Ceph allows, with bytes that take two in the index.
    for (const hobject_t& h : {hobject_t(object_t(std::string(2048, 'n')), "", CEPH_NOSNAP, 1, 1, std::string(256, 's')),
                               hobject_t(object_t(std::string(2048, '\0')), std::string(2048, 'l'), snapid_t(4), 1, 1, ""), hobject_t()})
      EXPECT_EQ(store::object_key_size(ghobject_t(h)), store::object_key(ghobject_t(h)).size());
    co_await s->close();
  });
}
