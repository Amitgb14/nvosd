// What the store's reads do with a disk that returns errors or other data than
// was written: damage on the image file itself, and injected errors.
#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <gtest/gtest.h>
#include <stdlib.h>
#include <unistd.h>

#include <algorithm>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "rt/reactor.h"
#include "store/store.h"
#include "temp_file.h"

using namespace nvosd;
using store::Store;
using store::StoreOptions;
using store::Txn;

namespace {

constexpr uint64_t kB = 4096;

hobject_t obj(const std::string& n, uint32_t hash = 7) {
  return hobject_t(object_t(n), "", CEPH_NOSNAP, hash, 1, "");
}
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
// Every block different, and every byte of a block tells where it is.
std::string pattern(size_t n, unsigned seed = 1) {
  std::mt19937 rng(seed);
  std::string s(n, 0);
  for (auto& c : s) c = char(rng());
  return s;
}

// Each test twice: without StoreOptions::shared_index (nvosd-osd) and with it
// (nvstore), where check() reads with read_here() too.
class StoreReadTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    opts.shared_index = GetParam();
    ASSERT_FALSE(path.empty());
  }

  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{});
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
  // f(store) on a new store, closed after it.
  template <typename F>
  void with_new(F&& f) {
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      auto s = co_await open();
      if (!s) co_return;
      co_await f(*s);
      co_await s->close();
    });
  }
  static rt::Task<void> write(Store& s, const hobject_t& o, uint64_t off, std::string data) {
    Txn t;
    t.write(o, off, bl(data));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  }
  // Changes one bit of the byte on the disk; the same again puts it back.
  void flip(int64_t at) {
    ASSERT_GE(at, 0);
    int fd = ::open(path.c_str(), O_RDWR);
    char c = 0;
    EXPECT_EQ(::pread(fd, &c, 1, at), 1);
    c ^= 1;
    EXPECT_EQ(::pwrite(fd, &c, 1, at), 1);
    EXPECT_EQ(::fsync(fd), 0);
    ::close(fd);
  }
  // Reads [off, off + len) every way: `want`, or -EIO and nothing in *out.
  // read_here() may also leave it to read() (-EAGAIN), as it does for
  // data in the log, an object with an error injected, and data whose
  // write failed (with shared_index; always without).
  static rt::Task<void> check(Store& s, const hobject_t& o, uint64_t off, uint64_t len,
                               const std::string* want, const std::string& what) {
    ceph::bufferlist a, b, c;
    const int ra = co_await s.read(o, off, len, &a);
    const int rb = s.read_now(o, off, len, &b);
    const int rc = s.read_here(o, off, len, &c);
    EXPECT_EQ(ra, want ? 0 : -EIO) << what << ": read " << off << "~" << len;
    EXPECT_EQ(rb, want ? 0 : -EIO) << what << ": read_now " << off << "~" << len;
    if (rc == -EAGAIN) {
      ++here_left;
      EXPECT_EQ(c.length(), 0u) << what << ": read_here";
    } else if (want) {
      ++here_read;
      EXPECT_EQ(rc, int(want->substr(std::min<uint64_t>(off, want->size()), len).size()))
          << what << ": read_here " << off << "~" << len;
      EXPECT_TRUE(c.to_str() == want->substr(std::min<uint64_t>(off, want->size()), len)) << what << ": read_here";
    } else {
      ++here_read;
      EXPECT_EQ(rc, -EIO) << what << ": read_here " << off << "~" << len;
      EXPECT_EQ(c.length(), 0u) << what << ": read_here";
    }
    if (want) {
      EXPECT_TRUE(a.to_str() == want->substr(std::min<uint64_t>(off, want->size()), len)) << what << ": read";
      EXPECT_TRUE(b.to_str() == want->substr(std::min<uint64_t>(off, want->size()), len)) << what << ": read_now";
      // What a messenger would put in the frame: the stored crc32c, or a new
      // one, is that of the bytes.
      ceph::bufferlist copy;
      copy.append(a.to_str());
      EXPECT_EQ(a.crc32c(-1), copy.crc32c(-1)) << what;
    } else {
      EXPECT_EQ(a.length(), 0u) << what;
      EXPECT_EQ(b.length(), 0u) << what;
    }
  }

  TempFile file;
  const std::string path = file.path();
  StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
  // check()'s reads by read_here(): done, and left to read().
  static inline uint64_t here_read = 0, here_left = 0;
};

// ------------------------------------------------------- damage on the disk

// Every size around a block, with the damage in the first byte, the last one,
// and what pads the last block (never returned, but the block is not what was
// written).
TEST_P(StoreReadTest, DamageAnywhereFailsTheRead) {
  with_new([&](Store& s) -> rt::Task<void> {
    for (uint64_t n : {uint64_t(1), kB - 1, kB, kB + 1, 16 * kB, 256 * kB, 256 * kB + 1}) {
      const auto o = obj("s" + std::to_string(n));
      const std::string data = pattern(n);
      co_await write(s, o, 0, data);
      std::vector<int64_t> places = {s.disk_offset(o, 0), s.disk_offset(o, n - 1)};
      if (n % kB) places.push_back(s.disk_offset(o, n - 1) + 1);
      for (int64_t at : places) {
        flip(at);
        co_await check(s, o, 0, UINT64_MAX, nullptr, "size " + std::to_string(n));
        flip(at);
      }
      co_await check(s, o, 0, UINT64_MAX, &data, "size " + std::to_string(n));
    }
  });
}

// Reads of a part: those that take the bad block from the disk fail, however
// little of it they want; those beside it do not.
TEST_P(StoreReadTest, PartialReadsAroundADamagedBlock) {
  opts.cache_bytes = 0;
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    const std::string data = pattern(16 * kB);
    co_await write(s, o, 0, data);
    flip(s.disk_offset(o, 5 * kB + 100));
    for (auto [off, len] : std::vector<std::pair<uint64_t, uint64_t>>{
             {5 * kB, kB}, {5 * kB, 1}, {5 * kB + 200, 10}, {6 * kB - 1, 1}, {4 * kB, 2 * kB},
             {5 * kB - 1, 2}, {6 * kB - 1, 2}, {0, 16 * kB}, {0, UINT64_MAX}})
      co_await check(s, o, off, len, nullptr, "over it");
    for (auto [off, len] : std::vector<std::pair<uint64_t, uint64_t>>{
             {0, 5 * kB}, {4 * kB + 1, kB - 1}, {6 * kB, kB}, {6 * kB, UINT64_MAX}, {6 * kB + 7, 100}, {5 * kB, 0},
             {16 * kB - 1, 100}, {16 * kB, 100}})
      co_await check(s, o, off, len, &data, "beside it");
  });
}

// An object of several pieces with a hole: small overwrites, unaligned.
TEST_P(StoreReadTest, PiecesAndHoles) {
  opts.cache_bytes = 0;
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    std::string data = pattern(8 * kB);
    co_await write(s, o, 0, data);
    const std::string mid = pattern(3000, 2);
    co_await write(s, o, 2 * kB + 500, mid);  // both sides of it stay in the old block
    data.replace(2 * kB + 500, mid.size(), mid);
    co_await write(s, o, 20 * kB + 1, "end");
    data.resize(20 * kB + 1, '\0');
    data += "end";
    co_await check(s, o, 0, UINT64_MAX, &data, "good");
    // The new piece.
    int64_t at = s.disk_offset(o, 2 * kB + 600);
    flip(at);
    co_await check(s, o, 0, UINT64_MAX, nullptr, "new piece");
    co_await check(s, o, 2 * kB + 499, 2, nullptr, "new piece");
    co_await check(s, o, 0, 2 * kB + 500, &data, "left of it");
    co_await check(s, o, 2 * kB + 500 + mid.size(), 100, &data, "right of it");
    flip(at);
    // The old block, below the new piece: no byte of it there is read, but
    // the block is not what was written.
    at = s.disk_offset(o, 2 * kB + 499);
    flip(at);
    co_await check(s, o, 2 * kB, 10, nullptr, "old block");
    co_await check(s, o, 2 * kB + 500, mid.size(), &data, "new piece alone");
    co_await check(s, o, 8 * kB, 12 * kB, &data, "the hole");
    flip(at);
    co_await check(s, o, 0, UINT64_MAX, &data, "put back");
  });
}

// Clones, whole and ranges, share the bad block; one that is written again has
// good data and the others do not.
TEST_P(StoreReadTest, ClonesShareTheDamage) {
  opts.cache_bytes = 0;
  with_new([&](Store& s) -> rt::Task<void> {
    const std::string data = pattern(16 * kB);
    co_await write(s, obj("head"), 0, data);
    Txn t;
    t.clone(obj("head"), obj("snap"));
    t.clone_range(ghobject_t(obj("head")), ghobject_t(obj("part")), 4 * kB, 4 * kB, 100);
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    flip(s.disk_offset(obj("head"), 5 * kB));
    co_await check(s, obj("head"), 5 * kB, kB, nullptr, "head");
    co_await check(s, obj("snap"), 5 * kB, kB, nullptr, "snap");
    co_await check(s, obj("part"), 100 + kB, 10, nullptr, "part");
    co_await check(s, obj("snap"), 6 * kB, 10 * kB, &data, "snap");
    std::string part = std::string(100, '\0') + data.substr(4 * kB, 4 * kB);
    co_await check(s, obj("part"), 0, 100 + kB, &part, "part");
    // As a repair does it.
    Txn r;
    r.remove(obj("head"));
    r.write(obj("head"), 0, bl(data));
    EXPECT_EQ(co_await s.commit(std::move(r)), 0);
    co_await check(s, obj("head"), 0, UINT64_MAX, &data, "repaired");
    co_await check(s, obj("snap"), 0, UINT64_MAX, nullptr, "snap still");
  });
}

// Inline data: in the log, then moved to the data region by a checkpoint. A
// bad copy stays bad when it is moved (it does not get a new checksum), and it
// does not stop the checkpoint, on which all other objects depend.
TEST_P(StoreReadTest, InlineDataInTheLog) {
  opts.inline_max = 8192;
  opts.cache_bytes = 0;
  with_new([&](Store& s) -> rt::Task<void> {
    const std::string a = pattern(5000), b = pattern(100, 2);
    co_await write(s, obj("a"), 0, a);
    co_await write(s, obj("b"), 0, b);
    co_await check(s, obj("a"), 0, UINT64_MAX, &a, "good");
    flip(s.disk_offset(obj("a"), 4500));
    for (int i = 0; i < 2; ++i) {
      co_await check(s, obj("a"), 0, UINT64_MAX, nullptr, "inline");
      co_await check(s, obj("a"), 4097, 1, nullptr, "inline");
      co_await check(s, obj("a"), 0, kB, &a, "its good block");
      co_await check(s, obj("b"), 0, UINT64_MAX, &b, "its neighbour");
      co_await s.checkpoint();
    }
    co_await write(s, obj("c"), 0, "still works");
  });
}

// Pieces of a write from before format 5 have one crc32c for all their blocks:
// a read of some checks them all.
TEST_P(StoreReadTest, PartialReadsOfAnOldFormat) {
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v4.img.xz > " + path).c_str()), 0);
  opts.cache_bytes = 0;
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    const auto o = obj("b2", 0x21);
    const std::string data(20000, 'b');
    co_await check(*s, o, 0, UINT64_MAX, &data, "whole");
    co_await check(*s, o, 9000, 10, &data, "part");
    co_await check(*s, o, 19999, 10, &data, "end");
    flip(s->disk_offset(o, 9000));
    co_await check(*s, o, 0, UINT64_MAX, nullptr, "whole");
    co_await check(*s, o, 9000, 10, nullptr, "part");
    co_await check(*s, o, 2 * kB, kB, nullptr, "its block");
    co_await s->close();
  });
}

// Many pieces left of such a write: each read takes it from the disk once, not
// once for each piece, whoever reads.
TEST_P(StoreReadTest, ManyPiecesOfAnOldFormat) {
  ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v4.img.xz > " + path).c_str()), 0);
  for (uint64_t cache : {0, 8 << 20}) {
    opts.cache_bytes = cache;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      const auto o = obj("b2", 0x21);
      std::string data(20000, 'b');
      uint64_t writes = 0;
      for (uint64_t at = 50; at < data.size(); at += 100, ++writes) {
        co_await write(*s, o, at, "x");
        data[at] = 'x';
      }
      const uint64_t once = 5 * kB + writes * kB;  // the old write, and each new one's block
      auto took = [&, last = s->stats().data_read]() mutable {
        const uint64_t now = s->stats().data_read;
        return now - std::exchange(last, now);
      };
      ceph::bufferlist b;
      EXPECT_EQ(s->read_now(o, 0, UINT64_MAX, &b), 0);
      EXPECT_TRUE(b.to_str() == data);
      EXPECT_EQ(took(), once) << "read_now";
      b.clear();
      EXPECT_EQ(co_await s->read_verify(obj("b2", 0x21), &b), 0);
      EXPECT_TRUE(b.to_str() == data);
      EXPECT_EQ(took(), once) << "read_verify";
      b.clear();
      EXPECT_EQ(co_await s->read(o, 0, UINT64_MAX, &b), 0);
      EXPECT_TRUE(b.to_str() == data);
      EXPECT_EQ(took(), once) << "read";
      co_await check(*s, o, 49, 3, &data, "around one of them");
      co_await check(*s, o, 4090, 2000, &data, "some");
      // Bad in one place: all its pieces are.
      if (!cache) {
        const int64_t bad = s->disk_offset(o, 10000);
        flip(bad);
        co_await check(*s, o, 0, 10, nullptr, "a piece of a bad write");
        co_await check(*s, o, 50, 1, &data, "a new write within it");
        flip(bad);
      }
      co_await s->close();
    });
  }
}

// More than one read has under way at once: just below, at and above it, with a
// hole; and damage in the last part, when the first ones are read already.
TEST_P(StoreReadTest, MoreThanIsReadAtOnce) {
  opts.cache_bytes = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 256 << 20, opts), 0);
    auto s = co_await open();
    if (!s) co_return;
    constexpr uint64_t kLimit = 32 << 20, kPart = 8 << 20;
    const auto o = obj("large");
    std::string data = pattern(kLimit + 3 * kB);
    data.replace(kPart, kB, std::string(kB, '\0'));  // never written
    for (uint64_t at = 0; at < data.size(); at += kPart) {
      const uint64_t from = at == kPart ? at + kB : at;
      co_await write(*s, o, from, data.substr(from, at + kPart - from));
    }
    for (uint64_t len : {kLimit, kLimit + kB, kLimit + 2 * kB, kLimit + 3 * kB})
      co_await check(*s, o, 0, len, &data, "large");
    flip(s->disk_offset(o, kLimit + 2 * kB));
    co_await check(*s, o, 0, kLimit + 2 * kB, &data, "before the damage");
    co_await check(*s, o, 0, UINT64_MAX, nullptr, "with it");
    ceph::bufferlist b;
    EXPECT_EQ(co_await s->read_verify(o, &b), -EIO);
    EXPECT_EQ(b.length(), 0u);
    co_await s->close();
  });
}

// Scrub and recovery leave room for others in the device's queue: at most 32 disk
// reads at once, just below, at and above that many pieces, and for many.
TEST_P(StoreReadTest, VerifyReadsAFewAtOnce) {
  opts.cache_bytes = 0;
  for (uint64_t blocks : {31, 32, 33, 1000})
    with_new([&](Store& s) -> rt::Task<void> {
      std::string data = pattern(blocks * kB);
      co_await write(s, obj("o"), 0, data);
      for (uint64_t k = 0; k < blocks; k += 2) {  // a piece for each block
        data.replace(k * kB, 1, "x");
        co_await write(s, obj("o"), k * kB, data.substr(k * kB, kB));
      }
      ceph::bufferlist b;
      EXPECT_EQ(co_await s.read_verify(obj("o"), &b), 0);
      EXPECT_TRUE(b.to_str() == data);
      EXPECT_EQ(s.stats().most_reads, std::min<uint64_t>(blocks, 32));
      co_await check(s, obj("o"), 0, UINT64_MAX, &data, "read");  // a client's: all at once
      EXPECT_EQ(s.stats().most_reads, blocks);
    });
}

// The cache takes good data only, and nothing of a read that failed; what it
// has already is still served.
TEST_P(StoreReadTest, NothingBadGetsIntoTheCache) {
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    const std::string data = pattern(64 * kB);
    co_await write(s, o, 0, data);
    const int64_t at = s.disk_offset(o, 30 * kB);
    flip(at);
    ceph::bufferlist b;
    EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), -EIO);
    EXPECT_EQ(s.stats().cache_bytes, 0u);
    EXPECT_FALSE(s.read_cached(ghobject_t(o), 30 * kB, 1, &b));
    flip(at);
    EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), 0);
    EXPECT_TRUE(b.to_str() == data);
    EXPECT_EQ(s.stats().cache_bytes, 64 * kB);
    flip(at);
    b.clear();
    EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), 0);  // from memory
    EXPECT_TRUE(b.to_str() == data);
    b.clear();
    EXPECT_EQ(co_await s.read_verify(o, &b), -EIO);
  });
}

// The disk returns less than asked for.
TEST_P(StoreReadTest, AShortReadIsAnError) {
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    co_await write(s, o, 0, pattern(4 * kB));
    const off_t size = 64 << 20;
    EXPECT_EQ(::truncate(path.c_str(), s.disk_offset(o, kB)), 0);
    co_await check(s, o, 0, UINT64_MAX, nullptr, "short");
    EXPECT_EQ(::truncate(path.c_str(), size), 0);
  });
}

// Reads at the same time as writes, clones and checkpoints of the same
// objects, with one object damaged: each read gives one of the states its
// object had, or an error for the damaged one, never anything else.
TEST_P(StoreReadTest, ReadsDuringWritesGiveAStateThatWas) {
  opts.cache_bytes = 256 << 10;
  opts.log_size = 1 << 20;
  with_new([&](Store& s) -> rt::Task<void> {
    constexpr size_t kSize = 8 * kB;
    co_await write(s, obj("bad"), 0, std::string(kSize, 'z'));
    flip(s.disk_offset(obj("bad"), 3 * kB));
    for (int i = 0; i < 4; ++i) co_await write(s, obj("o" + std::to_string(i)), 0, std::string(kSize, 'a'));
    bool stop = false;
    int reads = 0, wrong = 0;
    rt::WaitGroup wg;
    for (int w = 0; w < 4; ++w) {
      wg.add();
      rt::spawn_fn([&, w]() -> rt::Task<void> {
        std::mt19937 rng(w);
        for (int i = 0; i < 400; ++i) {
          const auto o = obj("o" + std::to_string(w));
          Txn t;  // the whole object, or one block of it: always one letter per block
          if (rng() % 2) t.write(o, 0, bl(std::string(kSize, char('a' + rng() % 26))));
          else t.write(o, rng() % 8 * kB, bl(std::string(kB, char('a' + rng() % 26))));
          if (rng() % 8 == 0) t.clone(o, obj("c" + std::to_string(w)));
          EXPECT_EQ(co_await s.commit(std::move(t)), 0);
        }
        stop = true;
        wg.done();
      });
      wg.add();
      rt::spawn_fn([&, w]() -> rt::Task<void> {
        std::mt19937 rng(100 + w);
        while (!stop) {
          ceph::bufferlist b;
          EXPECT_EQ(co_await s.read(obj("o" + std::to_string(rng() % 4)), 0, UINT64_MAX, &b), 0);
          const std::string got = b.to_str();
          bool ok = got.size() == kSize;
          for (size_t i = 0; ok && i < kSize; ++i) ok = got[i] == got[i / kB * kB] && got[i] >= 'a' && got[i] <= 'z';
          wrong += !ok;
          ++reads;
          b.clear();
          EXPECT_EQ(co_await s.read(obj("bad"), 0, UINT64_MAX, &b), -EIO);
          EXPECT_EQ(b.length(), 0u);
        }
        wg.done();
      });
    }
    co_await wg.wait();
    EXPECT_GT(reads, 50);
    EXPECT_EQ(wrong, 0);
  });
}

// ---------------------------------------------------------- injected errors

constexpr auto kBad = Store::ReadFault::kBadData;
constexpr auto kErr = Store::ReadFault::kError;

// An error that passes within read_retries more reads is never seen; one more
// is. Both kinds, in each way to read.
TEST_P(StoreReadTest, AnErrorThatPassesIsNotSeen) {
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o"), other = obj("other");
    const std::string data = pattern(3 * kB + 5);
    co_await write(s, o, 0, data);
    co_await write(s, other, 0, data);
    auto by = [&](int how, ceph::bufferlist* b) -> rt::Task<int> {
      int r;
      if (how == 0) r = co_await s.read(o, 0, UINT64_MAX, b);
      else if (how == 1) r = s.read_now(o, 0, UINT64_MAX, b);
      else r = co_await s.read_verify(o, b);
      co_return r;
    };
    EXPECT_EQ(s.stats().reread_ok, 0u);
    uint64_t passed = 0, bad = 0, err = 0;
    for (int how = 0; how < 3; ++how)
      for (auto fault : {kBad, kErr})
        for (int64_t times = 1; times <= 5; ++times) {
          const std::string what = "how " + std::to_string(how) + ", " + std::to_string(times) + " times";
          s.inject_data_error(o, fault, times);
          ceph::bufferlist b;
          const int r = co_await by(how, &b);
          EXPECT_EQ(r, times <= 3 ? 0 : -EIO) << what;
          EXPECT_TRUE(b.to_str() == (times <= 3 ? data : "")) << what;
          if (times <= 3) ++passed;
          else ++(fault == kBad ? bad : err);
          EXPECT_EQ(s.stats().reread_ok, passed) << what;
          EXPECT_EQ(s.stats().read_crc_errors, bad) << what;
          EXPECT_EQ(s.stats().read_io_errors, err) << what;
          b.clear();
          EXPECT_EQ(co_await s.read_verify(other, &b), 0);  // only this object
          s.inject_data_error(o, fault, 0);                 // what is left of it
          b.clear();
          EXPECT_EQ(co_await by(how, &b), 0) << what;
          EXPECT_TRUE(b.to_str() == data) << what;
        }
    // Nothing of a failed attempt is in the cache: it is good, from memory too.
    ceph::bufferlist b;
    s.inject_data_error(o, kBad, 3);
    EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), 0);
    b.clear();
    EXPECT_TRUE(s.read_cached(ghobject_t(o), 0, UINT64_MAX, &b));
    EXPECT_TRUE(b.to_str() == data);
  });
}

// One that stays, until the object is written again as a repair does it. Also
// for data that was in the cache.
TEST_P(StoreReadTest, AnErrorThatStays) {
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    const std::string data = pattern(300 * kB);
    co_await write(s, o, 0, data);
    co_await check(s, o, 0, UINT64_MAX, &data, "good");
    s.inject_data_error(o, kBad);
    for (int i = 0; i < 3; ++i) co_await check(s, o, kB, 10, nullptr, "injected");
    EXPECT_EQ(s.stats().cache_bytes, 0u);
    s.inject_data_error(obj("none"), kErr);  // no such object: nothing happens
    Txn t;
    t.remove(o);
    t.write(o, 0, bl(data));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    co_await check(s, o, 0, UINT64_MAX, &data, "written again");
  });
}

TEST_P(StoreReadTest, RetriesAsConfigured) {
  for (uint32_t n : {0u, 1u, 20u}) {
    opts.read_retries = n;
    with_new([&](Store& s) -> rt::Task<void> {
      const auto o = obj("o");
      const std::string data = pattern(kB);
      co_await write(s, o, 0, data);
      ceph::bufferlist b;
      if (n) {
        s.inject_data_error(o, kErr, n);
        EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), 0) << n;
        EXPECT_TRUE(b.to_str() == data);
        s.inject_data_error(o, kErr, 0);
      }
      s.inject_data_error(o, kErr, n + 1);  // all of them
      EXPECT_EQ(co_await s.read_verify(o, &b), -EIO) << n;
      b.clear();
      EXPECT_EQ(co_await s.read_verify(o, &b), 0) << n;
    });
  }
}

// With verify_reads off an error of the disk is one, bad data is not known.
TEST_P(StoreReadTest, UnverifiedReads) {
  opts.verify_reads = false;
  with_new([&](Store& s) -> rt::Task<void> {
    const auto o = obj("o");
    co_await write(s, o, 0, pattern(kB));
    s.inject_data_error(o, kErr);
    co_await check(s, o, 0, UINT64_MAX, nullptr, "error");
    s.inject_data_error(o, kBad);
    ceph::bufferlist b;
    EXPECT_EQ(co_await s.read(o, 0, UINT64_MAX, &b), 0);
    EXPECT_FALSE(b.to_str() == pattern(kB));
    EXPECT_EQ(co_await s.read_verify(o, &b), -EIO);  // this one always checks
  });
}

// The write of some data fails while other commits, whose writes succeed, are
// under way. The index has the data already; what is on the disk there is
// something else, and no read may give it, checked or not.
TEST_P(StoreReadTest, DataWhoseWriteFailedIsNeverRead) {
  opts.inline_max = kB;
  const std::string kept = pattern(16 * kB), lost = pattern(16 * kB, 2), small = "in the log";
  for (bool verify : {true, false}) {
    opts.verify_reads = verify;
    with_new([&](Store& s) -> rt::Task<void> {
      co_await write(s, obj("before"), 0, kept);
      const int64_t data_at = s.disk_offset(obj("before"), 0);
      rt::WaitGroup wg;
      auto send = [&](Txn t, int* rc) {
        wg.add();
        rt::spawn_fn([&s, &wg, rc, t = std::move(t)]() mutable -> rt::Task<void> {
          *rc = co_await s.commit(std::move(t));
          wg.done();
        });
      };
      // Writes behind the log, whose place is before the data's, fail with EFBIG.
      rlimit old;
      getrlimit(RLIMIT_FSIZE, &old);
      const auto sig = signal(SIGXFSZ, SIG_IGN);
      const rlimit no_data{rlim_t(data_at), old.rlim_max};
      setrlimit(RLIMIT_FSIZE, &no_data);
      int x_rc = 1, clone_rc = 1, early_rc = 1;
      std::vector<int> small_rc(32, 1);
      Txn x, clone;
      x.write(obj("x"), 0, bl(lost));
      clone.clone(obj("x"), obj("clone"));  // has x's blocks
      send(std::move(x), &x_rc);
      send(std::move(clone), &clone_rc);
      for (auto& rc : small_rc) {  // these only write to the log
        Txn t;
        t.write(obj("small" + std::to_string(&rc - small_rc.data())), 0, bl(small));
        send(std::move(t), &rc);
      }
      while (!s.lookup(obj("clone"))) co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(1));
      EXPECT_GE(s.disk_offset(obj("x"), 0), data_at);
      ceph::bufferlist early;  // (waits for the write)
      early_rc = co_await s.read(obj("x"), 0, UINT64_MAX, &early);
      co_await wg.wait();
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(50));  // all writes are over
      setrlimit(RLIMIT_FSIZE, &old);
      signal(SIGXFSZ, sig);
      EXPECT_EQ(x_rc, -EIO);
      EXPECT_EQ(clone_rc, -EIO);
      EXPECT_EQ(early_rc, -EIO);
      EXPECT_EQ(early.length(), 0u);
      for (auto name : {"x", "clone"}) {
        co_await check(s, obj(name), 0, UINT64_MAX, nullptr, name);
        ceph::bufferlist b;
        EXPECT_EQ(co_await s.read_verify(obj(name), &b), -EIO) << name << ": read_verify";
        EXPECT_EQ(b.length(), 0u) << name;
      }
      // What was there before is.
      co_await check(s, obj("before"), 0, UINT64_MAX, &kept, "before");
    });
  }
}

// Errors in an object's metadata: only that object, and gone when it is removed.
TEST_P(StoreReadTest, MetadataErrorUntilRemoved) {
  with_new([&](Store& s) -> rt::Task<void> {
    const auto a = obj("a"), b = obj("b");
    EXPECT_FALSE(s.has_mdata_error(ghobject_t(a)));
    co_await write(s, a, 0, "data");
    co_await write(s, b, 0, "data");
    s.inject_mdata_error(ghobject_t(a));
    EXPECT_TRUE(s.has_mdata_error(ghobject_t(a)));
    EXPECT_FALSE(s.has_mdata_error(ghobject_t(b)));
    Txn t;
    t.remove(a);
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    EXPECT_FALSE(s.has_mdata_error(ghobject_t(a)));
  });
}

// A bad read when a checkpoint moves inline data must not become bad data on
// the disk; one that stays must not stop the checkpoint.
TEST_P(StoreReadTest, InlineDataMovedDuringAnError) {
  opts.inline_max = kB;
  for (auto fault : {kBad, kErr})
    with_new([&](Store& s) -> rt::Task<void> {
      const std::string data = pattern(1000);
      co_await write(s, obj("passes"), 0, data);
      co_await write(s, obj("stays"), 0, data);
      s.inject_data_error(obj("passes"), fault, 2);
      s.inject_data_error(obj("stays"), fault);
      co_await s.checkpoint();
      co_await check(s, obj("passes"), 0, UINT64_MAX, &data, "passes");
      s.inject_data_error(obj("stays"), fault, 0);
      co_await check(s, obj("stays"), 0, UINT64_MAX, nullptr, "stays");
      co_await write(s, obj("stays"), 0, data);
      co_await check(s, obj("stays"), 0, UINT64_MAX, &data, "written again");
    });
}

// With no check on reads, nobody would see that what a checkpoint could not read
// moved: it fails, and the store with it. What was acked is in the log.
TEST_P(StoreReadTest, InlineDataNotReadAndNotChecked) {
  opts.inline_max = kB;
  opts.verify_reads = false;
  const std::string data = pattern(1000);
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
    auto s = co_await open();
    co_await write(*s, obj("a"), 0, data);
    s->inject_data_error(obj("a"), kErr, 2);  // passes: no harm
    uint64_t done = s->stats().checkpoints;
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().checkpoints, done + 1);
    co_await check(*s, obj("a"), 0, UINT64_MAX, &data, "passes");
    co_await write(*s, obj("b"), 0, data);
    s->inject_data_error(obj("b"), kErr);
    done = s->stats().checkpoints;
    co_await s->checkpoint();
    EXPECT_EQ(s->stats().checkpoints, done);
    s->inject_data_error(obj("b"), kErr, 0);
    ceph::bufferlist b;
    const int rc = co_await s->read(obj("b"), 0, UINT64_MAX, &b);
    EXPECT_TRUE(rc < 0 || b.to_str() == data) << rc;
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    for (auto name : {"a", "b"}) co_await check(*s, obj(name), 0, UINT64_MAX, &data, name);
    co_await s->close();
  });
}

// Pages of the index: omap, xattrs, objects. Read by the store's thread as it
// waits (lookup), by a task (warm, list), and by a checkpoint.
class StoreIndexReadTest : public StoreReadTest {
 protected:
  static constexpr int kObjects = 3000;
  void fill() {
    with_new([&](Store& s) -> rt::Task<void> {
      Txn t;
      for (int i = 0; i < kObjects; ++i) {
        t.setattr(name(i), "_a", bl("attr " + std::to_string(i)));
        t.omap_setkeys(name(i), {{"k", bl("omap " + std::to_string(i))}});
      }
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    });
  }
  static hobject_t name(int i) { return obj("o" + std::to_string(i), uint32_t(i) * 7919); }
  static void good(Store& s, int i) {
    const auto on = s.lookup(name(i));
    if (!on) {
      ADD_FAILURE() << i;
      return;
    }
    EXPECT_EQ(on->xattrs.at("_a").to_str(), "attr " + std::to_string(i));
    ceph::bufferlist v;
    EXPECT_TRUE(s.omap_get(*on, "k", &v));
    EXPECT_EQ(v.to_str(), "omap " + std::to_string(i));
  }
};

TEST_P(StoreIndexReadTest, AnErrorThatPassesIsNotSeen) {
  fill();
  for (auto fault : {kBad, kErr})
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      const uint64_t before = s->stats().reread_ok;
      s->inject_index_error(fault, 3);
      good(*s, 5);  // this thread waits for the disk
      EXPECT_EQ(s->stats().reread_ok, before + 1);
      s->inject_index_error(fault, 3);
      co_await s->warm(name(kObjects - 5));
      EXPECT_GE(s->stats().reread_ok, before + 2);
      good(*s, kObjects - 5);
      s->inject_index_error(fault, 2);
      auto r = co_await s->fsck(false);
      EXPECT_EQ(r.errors, r.orphans);
      // A checkpoint reads the pages it changes.
      Txn t;
      for (int i = 0; i < kObjects; i += 50) t.setattr(name(i), "_b", bl("b"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      s->inject_index_error(fault, 3);
      co_await s->checkpoint();
      s->inject_index_error(fault, 0);
      for (int i = 0; i < kObjects; ++i) good(*s, i);
      co_await s->close();
    });
}

// Nothing true can be said about any object then: the process ends, with a
// message, and does not take objects for missing.
TEST_P(StoreIndexReadTest, AnErrorThatStaysIsFatal) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  fill();
  for (auto fault : {kBad, kErr})
    for (bool wait : {false, true})
      EXPECT_DEATH(run([&]() -> rt::Task<void> {
                     auto s = co_await open();
                     s->inject_index_error(fault, -1);
                     if (wait) co_await s->warm(name(5));
                     else s->lookup(name(5));
                     _exit(0);
                   }),
                   fault == kBad ? "index is damaged.*bad checksum" : "index is damaged.*read error");
}

// Any one read of a mount returns bad data, once: the checkpoint's header, the
// bitmap, the index's root, each part of the log's records and the data they
// name. The mount finds all that was acknowledged.
TEST_P(StoreReadTest, ABadReadDuringAMountLosesNothing) {
  opts.inline_max = 1024;
  const std::string image = path;
  with_new([&](Store& s) -> rt::Task<void> { co_await write(s, obj("old"), 0, pattern(9000, 50)); });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    for (int i = 0; i < 6; ++i) co_await write(*s, obj("o" + std::to_string(i)), 0, pattern(i % 2 ? 500 : 9000, i));
    // no close: they are in the log
  });
  const TempFile copy;
  const std::string saved = copy.path();
  ASSERT_EQ(system(("cp --sparse=always " + image + " " + saved).c_str()), 0);
  for (int64_t k = 0; k < 40 && !HasFailure(); ++k) {  // (it takes fewer)
    ASSERT_EQ(system(("cp --sparse=always " + saved + " " + image).c_str()), 0);
    opts.bad_read_at_open = k;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().replayed_records, 6u) << "read " << k;
      const std::string old = pattern(9000, 50);
      co_await check(*s, obj("old"), 0, UINT64_MAX, &old, "read " + std::to_string(k));
      for (int i = 0; i < 6; ++i) {
        const std::string d = pattern(i % 2 ? 500 : 9000, i);
        co_await check(*s, obj("o" + std::to_string(i)), 0, UINT64_MAX, &d, "read " + std::to_string(k));
      }
      co_await s->close();
    });
  }
}

// Random operations against a model, with errors that pass injected in objects
// and in the index all the time: nobody notices.
TEST_P(StoreReadTest, ErrorsThatPassMatchModel) {
  std::map<std::string, std::string> model;
  std::mt19937 rng(5);
  opts.index_memory = 128 << 10;
  opts.cache_bytes = 256 << 10;
  opts.log_size = 1 << 20;
  auto rnd = [&](size_t n) { return size_t(rng() % n); };
  uint64_t passed = 0;
  for (int round = 0; round < 4; ++round)
    run([&]() -> rt::Task<void> {
      if (round == 0) EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts), 0);
      opts.inline_max = round % 2 ? 4096 : 0;
      auto s = co_await open();
      if (!s) co_return;
      for (int i = 0; i < 600; ++i) {
        const std::string n = "m" + std::to_string(rnd(30));
        const auto fault = rnd(2) ? kBad : kErr;
        if (rnd(3) == 0) s->inject_data_error(obj(n), fault, 1 + int64_t(rnd(3)));
        if (rnd(3) == 0) s->inject_index_error(fault, 1 + int64_t(rnd(3)));
        Txn t;
        auto& v = model[n];
        switch (rnd(4)) {
          case 0: case 1: {
            const size_t at = rnd(60000), len = 1 + rnd(20000);
            const std::string d = pattern(len, rng());
            t.write(obj(n), at, bl(d));
            if (v.size() < at + len) v.resize(at + len, '\0');
            v.replace(at, len, d);
            break;
          }
          case 2: {
            const size_t to = rnd(80000);
            t.truncate(obj(n), to);
            v.resize(to, '\0');
            break;
          }
          default: {
            const std::string m = "m" + std::to_string(rnd(30));
            t.touch(obj(n));
            if (m != n) {
              t.clone(obj(n), obj(m));
              model[m] = model[n];
            }
          }
        }
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        const auto& [name, want] = *std::next(model.begin(), rnd(model.size()));
        ceph::bufferlist b;
        const size_t at = rnd(want.size() + 1), len = 1 + rnd(40000);
        // One read of the disk for each piece: with several, the errors are
        // spread over them, and never more than three for one.
        EXPECT_EQ(co_await s->read(obj(name), at, len, &b), 0) << name;
        EXPECT_TRUE(b.to_str() == want.substr(at, len)) << name;
        ceph::bufferlist h;  // the same on this thread, or left to read()
        const int rh = s->read_here(obj(name), at, len, &h);
        if (rh != -EAGAIN) {
          EXPECT_EQ(rh, int(want.substr(at, len).size())) << name << ": read_here";
          EXPECT_TRUE(h.to_str() == want.substr(at, len)) << name << ": read_here";
          ++here_read;
        }
        if (i % 100 == 0) co_await s->checkpoint();
      }
      s->inject_index_error(kErr, 0);
      passed += s->stats().reread_ok;
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, r.orphans);
      if (round % 2) co_await s->close();
    });
  EXPECT_GT(passed, 100u);
}

// read_here() reads again blocks that are not what was written, as read()
// does: bad once and then good, it gives the data; bad for good, -EIO after
// 1 + read_retries reads. Its counts are the store's.
TEST_P(StoreReadTest, ReadHereReadsAgain) {
  if (!GetParam()) GTEST_SKIP() << "read_here() needs shared_index";
  opts.cache_bytes = 0;
  const std::string data = pattern(64 * kB);
  int64_t at = -1;
  int reads = 0;
  bool mend = true;
  opts.read_here_hook = [&] {
    if (++reads == 2 && mend) flip(at);  // put back before the second read
  };
  with_new([&](Store& s) -> rt::Task<void> {
    co_await write(s, obj("o"), 0, data);
    at = s.disk_offset(obj("o"), 100);
    flip(at);
    ceph::bufferlist b;
    EXPECT_EQ(s.read_here(obj("o"), 0, UINT64_MAX, &b), int(data.size()));
    EXPECT_TRUE(b.to_str() == data);
    EXPECT_EQ(reads, 2);
    EXPECT_EQ(s.stats().reread_ok, 1u);
    EXPECT_EQ(s.stats().read_crc_errors, 0u);
    flip(at);
    mend = false;
    reads = 0;
    ceph::bufferlist c;
    EXPECT_EQ(s.read_here(obj("o"), 0, UINT64_MAX, &c), -EIO);
    EXPECT_EQ(c.length(), 0u);
    EXPECT_EQ(reads, 1 + int(opts.read_retries));
    EXPECT_EQ(s.stats().read_crc_errors, 1u);
    EXPECT_EQ(s.stats().reread_ok, 1u);
  });
}

// An object with an error injected is read by read(), which has the table
// of them: read_here() leaves it (-EAGAIN), and reads it again once the
// error is gone.
TEST_P(StoreReadTest, ReadHereLeavesInjectedErrorsToRead) {
  if (!GetParam()) GTEST_SKIP() << "read_here() needs shared_index";
  opts.cache_bytes = 0;
  const std::string data = pattern(16 * kB);
  with_new([&](Store& s) -> rt::Task<void> {
    co_await write(s, obj("o"), 0, data);
    co_await write(s, obj("other"), 0, data);
    s.inject_data_error(obj("o"), kErr, -1);
    ceph::bufferlist b;
    EXPECT_EQ(s.read_here(obj("o"), 0, UINT64_MAX, &b), -EAGAIN);
    EXPECT_EQ(co_await s.read(obj("o"), 0, UINT64_MAX, &b), -EIO);
    EXPECT_EQ(b.length(), 0u);
    s.inject_data_error(obj("o"), kErr, 0);
    EXPECT_EQ(s.read_here(obj("o"), 0, UINT64_MAX, &b), int(data.size()));
    EXPECT_TRUE(b.to_str() == data);
  });
}

INSTANTIATE_TEST_SUITE_P(, StoreReadTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "SharedIndex" : "OwnIndex"; });
INSTANTIATE_TEST_SUITE_P(, StoreIndexReadTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "SharedIndex" : "OwnIndex"; });

}  // namespace
