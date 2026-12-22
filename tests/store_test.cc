#include <fcntl.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <map>
#include <random>
#include <string>

#include "rt/aligned.h"
#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;
using store::Store;
using store::StoreOptions;
using store::Txn;

namespace {

hobject_t obj(const std::string& name, int64_t pool = 1) {
  return hobject_t(object_t(name), "", CEPH_NOSNAP, std::hash<std::string>{}(name) & 0xffffffff, pool, "");
}
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
std::string str(const ceph::bufferlist& b) { return b.to_str(); }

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

  unsigned aio_depth = 256;
  std::string path;
  StoreOptions opts{.durability = store::Durability::kLab,
                    .log_size = 4 << 20,
                    .ckpt_slot_size = 4 << 20};
};

// A client may send omap_rm_range with first > last: an empty range. It used
// to crash the OSD (and its replicas), and would again at replay.
TEST_F(StoreTest, OmapRmRangeInverted) {
  auto a = obj("a");
  auto keys = [&](Store& s) {
    std::string k;
    for (auto& [n, v] : s.lookup(a)->omap) k += n;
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
      Txn w;
      w.write(obj("big"), 0, bl(big));
      EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      EXPECT_GE(s->stats().split_writes, 1u);
      EXPECT_EQ(co_await read_all(*s, obj("big")), big);
      // crash: no close
    }
    {
      auto s = co_await open();  // replays the pieces
      EXPECT_EQ(co_await read_all(*s, obj("big")), big);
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
    EXPECT_EQ(co_await Store::mkfs(path, 16 << 20, opts), 0);  // 16 MiB - 12 MiB meta
    auto s = co_await open();
    std::string mb(1 << 20, 'z');
    int ok = 0, r = 0;
    for (int i = 0; i < 10 && r == 0; ++i) {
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
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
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
    const auto* on = s->lookup(obj("after"));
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
// data. Partial extents and lengths that are not whole blocks (the stored
// crc covers the zero padding) are computed as before.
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
    co_await check("over", over, 0);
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
            std::string d(len, char('A' + rng() % 26));
            for (auto& c : d) c = char(c + rng() % 3);
            t.write(obj(k), off, bl(d));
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
          auto* on = s->lookup(obj(name));
          ASSERT_NE(on, nullptr) << name;
          std::map<std::string, std::string> om, at;
          for (auto& [k, v] : on->omap) om[k] = str(v);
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

#include "store/ceph_txn.h"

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
    auto* on = s->lookup(obj("x"));
    EXPECT_EQ(on->version, 42u);
    EXPECT_EQ(str(on->xattrs.at("_u")), "attr");
    EXPECT_EQ(on->xattrs.count(store::kVersionAttr), 0u);
    auto* m = s->lookup(obj("meta"));
    EXPECT_EQ(m->omap.size(), 2u);
    EXPECT_EQ(str(m->omap.at("c")), "3");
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

}  // namespace

namespace {

// Fuzzy checkpoints: with a 1-byte slice, a checkpoint yields after every
// object and omap chunk, so the concurrent committers below change the
// index while it is encoded. Data, omap and attrs must match the model
// across crashes and clean closes, and the allocation must hold exactly
// the blocks the objects reference.
TEST_F(StoreTest, FuzzyCheckpointsUnderConcurrentCommits) {
  opts.ckpt_slice = 1;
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
          auto* on = s->lookup(obj(name));
          if (!on) {
            ADD_FAILURE() << "missing " << name;
            continue;
          }
          std::map<std::string, std::string> om;
          for (auto& [k, v] : on->omap) om[k] = str(v);
          EXPECT_EQ(om, m.omap) << name;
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
        std::set<std::pair<uint64_t, uint32_t>> allocs;
        for (auto& [name, m] : model)
          if (auto* on = s->lookup(obj(name)))
            for (auto& [off, e] : on->extents) allocs.emplace(e.alloc, e.alloc_blocks);
        uint64_t blocks = 0;
        for (auto& [a, n] : allocs) blocks += n;
        EXPECT_EQ(s->stats().data_bytes_used, blocks * 4096) << "round " << round;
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

}  // namespace

namespace {

// A checkpoint over 1 MiB is written in pieces, the first (with the length
// and checksum) last; it must read back whole after a clean close and
// after a crash with records to replay on top.
TEST_F(StoreTest, LargeCheckpointSpansPieces) {
  opts.ckpt_slot_size = 16 << 20;
  std::map<std::string, std::string> model;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    for (int b = 0; b < 50; ++b) {  // ~3.5 MB of omap: a 4-piece checkpoint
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
    auto* on = s.lookup(obj("big"));
    ASSERT_NE(on, nullptr);
    std::map<std::string, std::string> om;
    for (auto& [k, v] : on->omap) om[k] = str(v);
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
      EXPECT_EQ(str(s->lookup(snap)->omap.at("k")), "1");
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

namespace {

// The index must fit a checkpoint slot. A store whose index has no room left
// refuses the commit that would outgrow it (-ENOSPC, nothing changed), says
// it is full, goes on serving, and still opens; deletes make room again.
TEST_F(StoreTest, IndexFullRefusesCommitsAndStaysUsable) {
  std::map<std::string, std::string> model;
  int refused = -1;
  auto put = [&](int i) {
    Txn t;
    std::string v(8000, char('a' + i % 26));
    t.setattr(obj("o" + std::to_string(i)), "v", bl(v));
    return std::pair(std::move(t), v);
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 1000; ++i) {  // 8 MB of attrs into a 4 MiB slot
      auto [t, v] = put(i);
      int r = co_await s->commit(std::move(t));
      if (r < 0) {
        EXPECT_EQ(r, -ENOSPC);
        refused = i;
        break;
      }
      model["o" + std::to_string(i)] = v;
    }
    EXPECT_GT(refused, 480);
    EXPECT_LT(refused, 530);
    EXPECT_EQ(s->lookup(obj("o" + std::to_string(refused))), nullptr);
    EXPECT_GT(s->used_ratio(), 0.99);  // few data blocks in use: the index counts
    co_await s->checkpoint();
    Txn t;  // no growth: still taken
    t.set_version(obj("o0"), 9);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().objects, model.size());
    for (auto& [name, v] : model) {
      auto* on = s->lookup(obj(name));
      EXPECT_TRUE(on && str(on->xattrs.at("v")) == v) << name;
    }
    EXPECT_GT(s->used_ratio(), 0.99);
    for (int i = 0; i < refused / 2; ++i) {
      Txn t;
      t.remove(obj("o" + std::to_string(i)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_LT(s->used_ratio(), 0.6);
    auto [t, v] = put(refused);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await s->close();
  });
}

}  // namespace

namespace {

// StoreStats::index_bytes follows every kind of change: never less than what
// a checkpoint writes, at most the omap chunk headers more, and the same
// when counted afresh at mount.
TEST_F(StoreTest, IndexSizeIsTracked) {
  std::mt19937 rng(7);
  auto rnd = [&](int n) { return int(rng() % n); };
  auto name = [&] { return obj("obj" + std::to_string(rnd(12)), rnd(2) + 1); };
  auto key = [&] { return std::string(1 + rnd(3), char('a' + rnd(8))); };
  uint64_t before = 0;
  auto check = [&](Store& s) -> rt::Task<void> {
    co_await s.checkpoint();
    auto st = s.stats();
    uint64_t keys = 0;
    for (int64_t p : {1, 2})
      for (int i = 0; i < 12; ++i)
        if (auto* on = s.lookup(obj("obj" + std::to_string(i), p))) keys += on->omap.size();
    EXPECT_GE(st.index_bytes + 1, st.last_ckpt_bytes);  // 1: the end tag
    EXPECT_LE(st.index_bytes + 1, st.last_ckpt_bytes + 5 * keys);
    before = st.index_bytes;
  };
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 3000; ++i) {
      Txn t;
      for (int n = 1 + rnd(3); n > 0; --n) {
        auto o = name();
        switch (rnd(13)) {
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
          case 12: {
            auto dst = name();
            if (s->lookup(o) && t.empty() && !(dst == o)) {
              t.clone(o, dst);
              n = 1;
            }
            break;
          }
        }
      }
      if (!t.empty()) EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (i % 100 == 0) co_await check(*s);
    }
    co_await check(*s);
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(s->stats().index_bytes, before);
    co_await s->close();
  });
}

// Commits that replace objects while a checkpoint of a nearly full index
// runs: the snapshot can catch both the old and the new ones and not fit.
// It is then taken again, and the store goes on.
TEST_F(StoreTest, CheckpointOfAFullIndexUnderReplacement) {
  opts.log_size = 32 << 20;
  opts.ckpt_slice = 4 << 10;
  std::string v(8000, 'v');
  // Sorted by hash: the low ones are captured first.
  auto at = [](uint32_t hash) { return hobject_t(object_t("o"), "", CEPH_NOSNAP, hash, 1, ""); };
  std::vector<hobject_t> os;
  for (uint32_t i = 0; i < 1000; ++i) os.push_back(at(i * 1000));
  std::sort(os.begin(), os.end());
  size_t n = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    for (;; ++n) {
      Txn t;
      t.setattr(os[n], "v", bl(v));
      if (co_await s->commit(std::move(t)) < 0) break;
    }
    EXPECT_LT(n, 600u);
    rt::WaitGroup wg;
    wg.add(1);
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await s->checkpoint();
      wg.done();
    });
    for (size_t i = 0; i < 300; ++i) {  // the first ones go, new ones come last
      Txn t;
      t.remove(os[i]);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      Txn u;
      u.setattr(os[n + i], "v", bl(v));
      EXPECT_EQ(co_await s->commit(std::move(u)), 0);
    }
    co_await wg.wait();
    EXPECT_GE(s->stats().ckpt_retakes, 1u);
    // Dropped without a close: opens from that checkpoint and the log.
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().objects, n);
    for (size_t i = 0; i < n + 300; ++i) EXPECT_EQ(s->lookup(os[i]) != nullptr, i >= 300) << i;
    co_await s->close();
  });
}

// mkfs sizes the checkpoint slots from the device: enough index for a device
// full of data written in 4 KiB pieces.
TEST_F(StoreTest, CheckpointSlotsFollowTheDevice) {
  opts.ckpt_slot_size = 0;
  opts.durability = store::Durability::kLab;
  auto index_max = [&](uint64_t size, unsigned shards) {
    uint64_t max = 0;
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, size, opts, shards), 0);
      auto s = co_await open();
      auto st = s->stats();
      max = st.index_bytes_max;
      EXPECT_GE(max, st.data_bytes_total / 4096 * 32);
      co_await s->close();
    });
    return max;
  };
  EXPECT_NEAR(index_max(64 << 20, 1), 8 << 20, 4096);
  EXPECT_NEAR(index_max(2ull << 30, 1), 256 << 20, 4096);
  EXPECT_NEAR(index_max(2ull << 30, 4), 64 << 20, 1 << 20);
}

}  // namespace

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
