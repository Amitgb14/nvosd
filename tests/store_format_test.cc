// Format 9 of the store (#167): log records that say up to where all is safe, a replay that
// goes by it, the upgrade from the formats before, and the way back to format 8.
#include <fcntl.h>
#include <stdio.h>
#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "include/crc32c.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

using namespace nvosd;
using store::Durability;
using store::Store;
using store::StoreOptions;
using store::Txn;
using Write = StoreOptions::Write;

namespace {

constexpr uint64_t kB = 4096;

hobject_t obj(const std::string& name) {
  return hobject_t(object_t(name), "", CEPH_NOSNAP, std::hash<std::string>{}(name) & 0xffffffff, 1, "");
}
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
std::string pattern(int i, size_t n) {
  std::string v(n, 0);
  for (size_t k = 0; k < n; ++k) v[k] = char('a' + (k / 512 + k + size_t(i) * 7) % 26);
  return v;
}
uint32_t crc(const std::string& s) { return ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(s.data()), s.size()); }

// A store's file, from outside: its records and its checkpoints' headers, to damage them, or to
// write such as the store itself would not. (Of a store alone on its device.)
class Image {
 public:
  explicit Image(const std::string& path, unsigned shard = 0) : fd_(::open(path.c_str(), O_RDWR | O_CLOEXEC)) {
    EXPECT_GE(fd_, 0);
    // A store for several cores: magic, shards, the size of each one's region.
    if (const std::string t = read(0, 20); t.substr(0, 8) == "DVSHARD1") {
      uint64_t region;
      std::memcpy(&region, t.data() + 12, 8);
      base_ = (1 << 20) + shard * region;
    } else {
      EXPECT_EQ(shard, 0u);
    }
    // [len][crc] magic, id, size, slot A, slot B, their size, log, its size, data, its size
    const std::string b = read(8, sizeof f_);
    std::memcpy(f_, b.data(), sizeof f_);
  }
  ~Image() { ::close(fd_); }
  Image(const Image&) = delete;

  std::string read(uint64_t at, size_t n) const {
    std::string b(n, 0);
    EXPECT_EQ(::pread(fd_, b.data(), n, off_t(base_ + at)), ssize_t(n));
    return b;
  }
  void write(uint64_t at, const std::string& b) const { EXPECT_EQ(::pwrite(fd_, b.data(), b.size(), off_t(base_ + at)), ssize_t(b.size())); }
  void flip(uint64_t at) const {
    auto b = read(at, 1);
    b[0] ^= 1;
    write(at, b);
  }

  struct Hdr {
    uint64_t magic, id, gen, lsn, vpos;
    uint32_t total, payload, payload_crc, flags, crc, pad;
  } __attribute__((packed));
  static constexpr uint32_t kWrap = 1, kSafe = 4;
  struct Rec {
    uint64_t at = 0;  // where in the file
    Hdr h{};
    std::string all;
    uint64_t safe() const {
      uint64_t v = 0;
      if (h.flags & kSafe) std::memcpy(&v, all.data() + sizeof h, 8);
      return v;
    }
    void set_safe(uint64_t v) {
      EXPECT_TRUE(h.flags & kSafe);
      std::memcpy(all.data() + sizeof h, &v, 8);
    }
    // The checksums again, after a change.
    void seal() {
      h.payload_crc = crc(all.substr(sizeof h, h.payload));
      std::memcpy(all.data(), &h, sizeof h);
      h.crc = crc(all.substr(0, offsetof(Hdr, crc)));
      std::memcpy(all.data(), &h, sizeof h);
    }
  };
  // Those of the newest mount, in order.
  std::vector<Rec> records() const {
    std::vector<Rec> v;
    const std::string log = read(f_[6], f_[7]);
    for (uint64_t at = 0; at < log.size(); at += kB) {
      Rec r;
      std::memcpy(&r.h, log.data() + at, sizeof r.h);
      if (r.h.magic != kRec || r.h.id != f_[1]) continue;
      if (crc(log.substr(at, offsetof(Hdr, crc))) != r.h.crc) continue;
      if (!v.empty() && r.h.gen < v[0].h.gen) continue;
      if (!v.empty() && r.h.gen > v[0].h.gen) v.clear();
      r.at = f_[6] + at;
      r.all = log.substr(at, r.h.flags & kWrap ? kB : r.h.total);
      v.push_back(std::move(r));
    }
    std::ranges::sort(v, {}, [](const Rec& r) { return r.h.lsn; });
    return v;
  }
  void write(const Rec& r) const { write(r.at, r.all); }
  uint64_t place(uint64_t vpos) const { return f_[6] + vpos % f_[7]; }

  // A checkpoint's header: "" if there is none.
  std::string head(int slot) const {
    const std::string b = read(f_[3 + slot], kB);
    uint32_t len, c;
    std::memcpy(&len, b.data(), 4);
    std::memcpy(&c, b.data() + 4, 4);
    if (len == 0 || len > f_[5]) return "";
    const std::string body = read(f_[3 + slot] + 8, len);
    return crc(body) == c ? body : "";
  }
  void write_head(int slot, const std::string& body) const {
    const uint32_t len = body.size(), c = crc(body);
    write(f_[3 + slot], std::string(reinterpret_cast<const char*>(&len), 4) + std::string(reinterpret_cast<const char*>(&c), 4) + body);
  }
  // The formats of the two, '0' for none, and which is the newer.
  std::string formats() const {
    std::string s;
    for (int i : {0, 1}) s += head(i).empty() ? '0' : head(i)[7];
    return s;
  }
  static uint64_t seq(const std::string& head) {
    uint64_t v = 0;
    if (!head.empty()) std::memcpy(&v, head.data() + 16, 8);
    return v;
  }
  int newer() const { return seq(head(1)) > seq(head(0)); }

  // The store as a build that knows format 8 would have written it, with its log: a header has the
  // tree before the collections (none here) and no list of parts, and the records no `safe`.
  void as_format_8() const {
    for (auto& r : records()) {
      if (r.h.flags & kWrap) continue;
      ASSERT_TRUE(r.h.flags & kSafe);
      auto data_at = [&] { return (sizeof r.h + r.h.payload + kB - 1) / kB * kB; };
      const std::string data = r.all.substr(data_at()), payload = r.all.substr(sizeof r.h + 8, r.h.payload - 8);
      Rec to = r;
      to.h.payload = payload.size();
      to.h.flags &= ~kSafe;
      to.all.replace(sizeof r.h, payload.size(), payload);
      const size_t at = (sizeof r.h + payload.size() + kB - 1) / kB * kB;
      std::fill(to.all.begin() + sizeof r.h + payload.size(), to.all.begin() + at, 0);
      to.all.replace(at, data.size(), data);  // (what is behind the payload begins at a block)
      to.seal();
      write(to);
    }
    for (int slot : {0, 1}) {
      const std::string h = head(slot);
      if (h.empty() || h[7] != '9') continue;
      auto u32 = [&](size_t at) {
        uint32_t v;
        std::memcpy(&v, h.data() + at, 4);
        return v;
      };
      ASSERT_EQ(u32(49), 0u);  // no collections
      const size_t parts = 53 + 4 + 4 * u32(53);
      ASSERT_EQ(u32(parts), 1u);
      const size_t tree = parts + 4 + 16;  // next id, objects, blocks, next page, largest; the root page
      const size_t page = tree + 4 * 8 + 4, known = page + 4 + u32(page);
      ASSERT_LT(known, h.size());
      std::string to = h.substr(0, 48) + h.substr(tree, known - tree) + h.substr(48, parts - 48) + h.substr(known + 1);
      to[7] = '8';
      write_head(slot, to);
    }
  }

 private:
  static constexpr uint64_t kRec = 0x3143455244564f4eull;  // "NVODREC1"
  int fd_;
  uint64_t base_ = 0;  // of the shard
  uint64_t f_[10];
};

class StoreFormatTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-format-XXXXXX";
    const int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    ::close(fd);
    path = p;
  }
  void TearDown() override {
    for (const char* end : {"", ".saved"}) ::unlink((path + end).c_str());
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
  rt::Task<std::unique_ptr<Store>> open(unsigned shard = 0) {
    std::string err;
    auto s = co_await Store::open(path, opts, &err, shard);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  // Why it does not open; "" if it does.
  std::string refused() {
    std::string err;
    run([&]() -> rt::Task<void> {
      auto s = co_await Store::open(path, opts, &err);
      if (s) err.clear();
    });
    return err;
  }
  void save() { copy(path, path + ".saved"); }
  void restore() { copy(path + ".saved", path); }
  static void copy(const std::string& from, const std::string& to) {
    ASSERT_EQ(system(("cp --sparse=always " + from + " " + to).c_str()), 0);
  }
  std::string bytes() const {
    std::string b(std::filesystem::file_size(path), 0);
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    EXPECT_EQ(::read(fd, b.data(), b.size()), ssize_t(b.size()));
    ::close(fd);
    return b;
  }
  void unpack(const std::string& image) {
    ASSERT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/" + image + ".img.xz > " + path).c_str()), 0);
  }
  static rt::Task<std::string> read_all(Store& s, const hobject_t& o) {
    ceph::bufferlist out;
    const int r = co_await s.read(o, 0, UINT64_MAX, &out);
    co_return r < 0 ? "<" + std::to_string(r) + ">" : out.to_str();
  }
  static rt::Task<void> put(Store& s, const std::string& name, const std::string& data, size_t omap = 0) {
    Txn t;
    t.write(obj(name), 0, bl(data));
    if (omap) t.omap_setkeys(obj(name), {{"k", bl(std::string(omap, 'o'))}});
    EXPECT_EQ(co_await s.commit(std::move(t)), 0) << name;
  }
  static rt::Task<void> remove(Store& s, const std::string& name) {
    Txn t;
    t.remove(obj(name));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0) << name;
  }
  static rt::Task<void> fsck_clean(Store& s) {
    auto r = co_await s.fsck(true);
    EXPECT_EQ(r.errors, r.orphans);
    for (auto& w : r.problems)
      if (w.find("in no collection") == std::string::npos) ADD_FAILURE() << w;
  }
  // All that is in a store: objects, attributes, omaps, data.
  static rt::Task<std::map<std::string, std::string>> contents(Store& s) {
    std::map<std::string, std::string> all;
    hobject_t next;
    std::vector<hobject_t> names;
    while (next < hobject_t::get_max()) {
      auto v = s.list_range(next, hobject_t::get_max(), 1024, &next);
      names.insert(names.end(), v.begin(), v.end());
    }
    for (auto& o : names) {
      std::string v = co_await read_all(s, o);
      const auto on = s.lookup(o);
      for (auto& [k, x] : on->xattrs) v += "|" + k + "=" + x.to_str();
      for (auto& [k, x] : s.omap_all(*on)) v += "|" + k + ":" + x.to_str();
      std::ostringstream n;
      n << o;
      all[n.str()] = v + "|" + std::to_string(on->version);
    }
    co_return all;
  }
  int tool(const std::string& args, std::string* out = nullptr) {
    FILE* f = popen((NVOSD_STORE_TOOL " " + path + " " + args + " 2>&1").c_str(), "r");
    EXPECT_TRUE(f);
    char b[4096];
    std::string all;
    while (const size_t n = fread(b, 1, sizeof b, f)) all.append(b, n);
    if (out) *out = all;
    return WEXITSTATUS(pclose(f));
  }

  // Objects o0, o1, ... of 9000 bytes, a commit after the other, with nothing saved but in the
  // log: so each record says that all before it were safe. Where their data is.
  std::vector<int64_t> write_and_crash(int n, size_t omap = 0) {
    std::vector<int64_t> at;
    run([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
      auto s = co_await open();
      for (int i = 0; i < n; ++i) {
        co_await put(*s, name(i), pattern(i, 9000), omap);
        at.push_back(s->disk_offset(obj(name(i)), 0));
      }
    });
    return at;
  }
  static std::string name(int i) { return "o" + std::to_string(i); }
  // Opened: the first `in` of n objects are there, but for the data of `bad`. What the mount said.
  std::string check(int n, int in, int bad = -1, uint64_t* unchecked = nullptr) {
    std::string notes;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().replayed_records, uint64_t(in));
      if (unchecked) *unchecked = s->stats().replayed_unchecked;
      for (int i = 0; i < n; ++i)
        EXPECT_EQ(co_await read_all(*s, obj(name(i))), i >= in ? "<-2>" : i == bad ? "<-5>" : pattern(i, 9000)) << i;
      for (auto& x : s->mount_notes()) notes += x + "\n";
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors - r.orphans, bad >= 0 && bad < in ? 1u : 0u);
      co_await put(*s, "more", "m");  // and it goes on
      co_await s->close();
      s = co_await open();
      EXPECT_TRUE(s->mount_notes().empty());  // a clean stop
      EXPECT_EQ(co_await read_all(*s, obj("more")), "m");
      co_await s->close();
    });
    return notes;
  }

  std::string path;
  StoreOptions opts{.durability = Durability::kLab, .log_size = 4 << 20, .idle_ckpt_ms = 0};
};

// Damaged data of each record, with the log saying that all below each number was safe: below it
// the replay goes on and the object's reads fail, from it on the replay ends there and says so.
TEST_F(StoreFormatTest, SafeRecordsAreNotChecked) {
  constexpr int n = 6;
  const auto at = write_and_crash(n);
  {
    const Image im(path);
    const auto recs = im.records();
    ASSERT_EQ(recs.size(), size_t(n));
    for (auto& r : recs) EXPECT_EQ(r.safe(), r.h.lsn);  // as the store writes them, one by one
  }
  save();
  for (int safe = 0; safe <= n && !HasFailure(); ++safe)  // so many are; n: as the store wrote it, all but the last
    for (int bad = 0; bad < n && !HasFailure(); ++bad) {
      SCOPED_TRACE("safe " + std::to_string(safe) + ", damaged " + std::to_string(bad));
      restore();
      {
        const Image im(path);
        auto recs = im.records();
        for (auto& r : recs) {
          if (safe < n) r.set_safe(std::min(r.h.lsn, recs[0].h.lsn + safe)), r.seal();
          im.write(r);
        }
        im.flip(at[bad] + 5000);
      }
      const int below = std::min(safe, n - 1);
      uint64_t unchecked = 0;
      const std::string notes = check(n, bad < below ? n : bad, bad, &unchecked);
      EXPECT_EQ(unchecked, uint64_t(std::min(below, bad < below ? n : bad)));
      if (bad < below) {
        EXPECT_EQ(notes, "");
      } else {
        std::ostringstream o;
        o << "the data of " << ghobject_t(obj(name(bad))) << " at 0 is not whole; " << n - bad - 1 << " later records skipped";
        EXPECT_NE(notes.find(o.str()), std::string::npos) << notes;
        EXPECT_NE(notes.find("usual after a power cut"), std::string::npos) << notes;
      }
    }
}

// A record that is not whole itself ends the log, and says where. What is behind it does not
// count, however whole it is and whatever it says is safe.
TEST_F(StoreFormatTest, NothingBehindATornRecordCounts) {
  constexpr int n = 6;
  const auto at = write_and_crash(n, 6000);  // (two blocks and more each)
  save();
  enum { kWhole, kHeader, kPayload, kBlocks };
  for (int how : {kWhole, kHeader, kPayload, kBlocks})
    for (int torn : {3, 5}) {  // in the middle; the one with the highest `safe`
      if (how == kWhole && torn == 5) continue;
      SCOPED_TRACE(std::to_string(how) + " " + std::to_string(torn));
      restore();
      {
        const Image im(path);
        auto recs = im.records();
        ASSERT_EQ(recs.size(), size_t(n));
        for (int i = 0; i < 3; ++i) recs[i].set_safe(0), recs[i].seal(), im.write(recs[i]);
        ASSERT_GT(recs[torn].h.total, kB);
        if (how == kHeader) im.flip(recs[torn].at + 30);
        if (how == kPayload) im.flip(recs[torn].at + 200);
        if (how == kBlocks) im.write(recs[torn].at + kB, std::string(recs[torn].h.total - kB, 0));
        im.flip(at[1]);
      }
      // Whole, or torn at the end: the others say that record 1 was safe.
      const bool safe = how == kWhole || torn == 5;
      const std::string notes = check(n, how == kWhole ? n : safe ? 5 : 1, 1);
      if (how == kWhole) EXPECT_EQ(notes, "");
      else if (!safe) {
        // What is behind the torn one proves that the one that ended the log was safe.
        EXPECT_NE(notes.find("o1"), std::string::npos) << notes;
        EXPECT_NE(notes.find("3 later records skipped"), std::string::npos) << notes;
        EXPECT_NE(notes.find("at least 4 records are lost"), std::string::npos) << notes;
      }
      else if (how == kHeader) EXPECT_EQ(notes, "");  // (not to be told from the usual end)
      else EXPECT_NE(notes.find("it is not whole itself"), std::string::npos) << notes;
    }
}

// Right where the log ends there is a whole record with the number and the place that come next,
// and a high `safe`: of an older mount it does not count. (Of this one it would.) Nor does
// one that says it was safe itself.
TEST_F(StoreFormatTest, WhatMayGiveASafe) {
  constexpr int n = 4;
  const auto at = write_and_crash(n);
  save();
  enum { kThisMount, kOlderMount, kOtherStore, kAboveItself };
  for (int how : {kThisMount, kOlderMount, kOtherStore, kAboveItself}) {
    SCOPED_TRACE(how);
    restore();
    {
      const Image im(path);
      auto recs = im.records();
      ASSERT_EQ(recs.size(), size_t(n));
      for (auto& r : recs) r.set_safe(0), r.seal(), im.write(r);
      auto next = recs.back();
      ++next.h.lsn;
      next.h.vpos += next.h.total;
      next.at = im.place(next.h.vpos);
      if (how == kOlderMount) --next.h.gen;
      if (how == kOtherStore) ++next.h.id;
      next.set_safe(next.h.lsn + (how == kAboveItself));
      next.seal();
      im.write(next);
      im.flip(at[1]);
    }
    if (how == kThisMount) {
      run([&]() -> rt::Task<void> {  // (the last write twice)
        auto s = co_await open();
        EXPECT_EQ(s->stats().replayed_records, uint64_t(n + 1));
        EXPECT_EQ(co_await read_all(*s, obj(name(1))), "<-5>");
        EXPECT_EQ(co_await read_all(*s, obj(name(n - 1))), pattern(n - 1, 9000));
      });
    } else {
      check(n, 1, 1);
    }
  }
}

// A log that goes round: the records behind the wrap say what was safe before it.
TEST_F(StoreFormatTest, SafeAcrossTheEndOfTheLog) {
  opts.log_size = 1 << 20;
  opts.ckpt_at = 0.95;
  int64_t at = -1;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 9; ++i) co_await put(*s, "x", "x", 90000);
    co_await s->checkpoint();
    for (int i = 0; i < 5; ++i) co_await put(*s, name(i), pattern(i, 9000), 90000);
    at = s->disk_offset(obj(name(0)), 0);
  });
  {
    const Image im(path);
    const auto recs = im.records();
    EXPECT_EQ(std::ranges::count_if(recs, [](auto& r) { return r.h.flags & Image::kWrap; }), 1);
    im.flip(at);
  }
  EXPECT_EQ(check(5, 5, 0), "");
}

// Data in the log itself is always checked: nobody writes over it, so this is damage. Those lost
// with it had been acknowledged, and the mount says that.
TEST_F(StoreFormatTest, DamagedDataInTheLogIsReported) {
  opts.inline_max = 16 << 10;
  write_and_crash(4);
  {
    const Image im(path);
    const auto recs = im.records();
    ASSERT_EQ(recs.size(), 4u);
    im.flip(recs[1].at + recs[1].h.total - 1);
  }
  const std::string notes = check(4, 1);
  EXPECT_NE(notes.find("o1"), std::string::npos) << notes;
  EXPECT_NE(notes.find("2 later records skipped"), std::string::npos) << notes;
  EXPECT_NE(notes.find("they were acknowledged"), std::string::npos) << notes;
}

// Damage in the middle of the log, with the numbers as the store writes them: whatever of the record
// is damaged, also its header, the mount says that this is no usual end, and how many are lost. The
// last one acknowledged has nobody behind it that says so.
TEST_F(StoreFormatTest, DamageInTheMiddleIsNotTheUsualEnd) {
  constexpr int n = 6;
  write_and_crash(n, 6000);
  save();
  enum { kHeader, kPayload, kGone, kGoneAndNext };
  for (int how : {kHeader, kPayload, kGone, kGoneAndNext})
    for (int bad : {0, 2, 4, 5}) {
      if (how == kGoneAndNext && bad >= 4) continue;
      SCOPED_TRACE(std::to_string(how) + " " + std::to_string(bad));
      restore();
      {
        const Image im(path);
        const auto recs = im.records();
        ASSERT_EQ(recs.size(), size_t(n));
        if (how == kHeader) im.flip(recs[bad].at + 30);
        if (how == kPayload) im.flip(recs[bad].at + 200);
        if (how >= kGone) im.write(recs[bad].at, std::string(recs[bad].h.total, 0));
        if (how == kGoneAndNext) im.write(recs[bad + 1].at, std::string(recs[bad + 1].h.total, 0));
      }
      const std::string notes = check(n, bad);
      if (bad == n - 1) {
        if (how != kPayload) EXPECT_EQ(notes, "");  // (not to be told from the usual end)
        else EXPECT_NE(notes.find("usual after a power cut"), std::string::npos) << notes;
        continue;
      }
      // The last one says that all before it were safe.
      const int later = n - 1 - bad - (how == kGoneAndNext);
      EXPECT_NE(notes.find(how == kPayload ? "it is not whole itself" : "it is not there"), std::string::npos) << notes;
      EXPECT_NE(notes.find(" " + std::to_string(later) + " later records skipped"), std::string::npos) << notes;
      EXPECT_NE(notes.find("at least " + std::to_string(n - 1 - bad) + " records are lost"), std::string::npos) << notes;
      EXPECT_EQ(notes.find("usual"), std::string::npos) << notes;
    }
}

// The same where the log goes round: the record that marks its end is gone, or its neighbours.
TEST_F(StoreFormatTest, DamageAtTheEndOfTheLog) {
  opts.log_size = 1 << 20;
  opts.ckpt_at = 2;  // never by itself
  uint64_t first = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 100; ++i) co_await put(*s, name(i), "x", 6000);
    co_await s->checkpoint();
    first = s->stats().next_lsn;
    for (int i = 0; i < 100; ++i) co_await put(*s, name(i), "y", 6000);
  });
  save();
  size_t mark = 0;
  std::vector<Image::Rec> recs;
  for (auto& r : Image(path).records())
    if (r.h.lsn >= first) recs.push_back(r);
  while (mark < recs.size() && !(recs[mark].h.flags & Image::kWrap)) ++mark;
  ASSERT_LT(mark + 3, recs.size());
  ASSERT_GT(mark, 0u);
  using Bad = std::pair<size_t, size_t>;  // the first, and how many
  for (const auto& [bad, n] : {Bad{mark - 1, 1}, Bad{mark, 1}, Bad{mark + 1, 1}, Bad{mark - 1, 2}, Bad{mark, 2}, Bad{mark - 1, 3}}) {
    SCOPED_TRACE(std::to_string(int(bad) - int(mark)) + ", " + std::to_string(n));
    restore();
    for (size_t i = bad; i < bad + n; ++i) Image(path).write(recs[i].at, std::string(kB, 0));
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      std::string notes;
      for (auto& x : s->mount_notes()) notes += x;
      // (The mark is no record that somebody waited for.)
      const size_t lost = recs.size() - 1 - bad - (bad <= mark);
      EXPECT_NE(notes.find("at least " + std::to_string(lost) + " records are lost"), std::string::npos) << lost << ": " << notes;
      co_await fsck_clean(*s);
      co_await s->close();
    });
  }
}

// A record that ends where the log does, so that there is no mark. Its header is whole, and its
// payload is not: it counts as lost.
TEST_F(StoreFormatTest, DamageOfTheLastBeforeTheLogGoesRound) {
  opts.log_size = 1 << 20;
  opts.ckpt_at = 2;  // never by itself
  constexpr uint64_t kRoom = 64 << 10;  // with less left there is a mark
  uint64_t big = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
    auto s = co_await open();
    for (int i = 0; i < 100; ++i) co_await put(*s, name(i), "x", 6000);
    co_await s->checkpoint();
    co_await put(*s, "first", "y");
    const auto last = Image(path).records().back();
    const uint64_t left = opts.log_size - (last.h.vpos + last.h.total) % opts.log_size;
    EXPECT_GT(left, kRoom);
    for (uint64_t n = kRoom; n < left; n += kB) co_await put(*s, "small", "y");
    big = s->stats().next_lsn;
    co_await put(*s, "big", "y", 62000);
    co_await put(*s, "behind", "y");
  });
  const auto recs = Image(path).records();
  ASSERT_GT(recs.size(), 2u);
  const auto& r = recs[recs.size() - 2];
  ASSERT_EQ(r.h.lsn, big);
  ASSERT_EQ(r.h.total, kRoom);
  ASSERT_EQ((r.h.vpos + r.h.total) % opts.log_size, 0u);
  ASSERT_FALSE(recs.back().h.flags & Image::kWrap);
  Image(path).flip(r.at + 2 * kB);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    std::string notes;
    for (auto& x : s->mount_notes()) notes += x;
    EXPECT_NE(notes.find("it is not whole itself; 1 later records skipped"), std::string::npos) << notes;
    EXPECT_NE(notes.find("at least 1 records are lost"), std::string::npos) << notes;
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Blocks freed and written again within one log belong to the last who wrote them. (The store
// does not do that yet: the second write's record is changed to name the first one's blocks.)
TEST_F(StoreFormatTest, BlocksWrittenAgainInOneLog) {
  for (const uint64_t first : {0, 1, 2})  // of three blocks one is written again
    for (const bool goes : {false, true}) {  // the second write is removed as well
      SCOPED_TRACE(std::to_string(first) + (goes ? " gone" : ""));
      int64_t a = -1, b = -1;
      uint64_t empty = 0;
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
        auto s = co_await open();
        empty = s->stats().data_bytes_used;
        co_await put(*s, "a", pattern(1, 3 * kB));
        a = s->disk_offset(obj("a"), 0);
        co_await remove(*s, "a");
        co_await put(*s, "b", pattern(2, kB));
        b = s->disk_offset(obj("b"), 0);
        if (goes) co_await remove(*s, "b");
        co_await put(*s, "last", "l");
      });
      {
        const Image im(path);
        auto recs = im.records();
        const uint64_t to = uint64_t(a) + first * kB;
        im.write(to, im.read(b, kB));
        im.write(b, std::string(kB, 'z'));
        const std::string old(reinterpret_cast<const char*>(&b), 8), now(reinterpret_cast<const char*>(&to), 8);
        auto& r = recs.at(2);
        const size_t p = r.all.find(old);
        ASSERT_NE(p, std::string::npos);
        r.all.replace(p, 8, now);
        r.seal();
        im.write(r);
      }
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        EXPECT_EQ(s->stats().replayed_records, goes ? 5u : 4u);
        EXPECT_EQ(s->stats().data_bytes_used, empty + (goes ? 1 : 2) * kB);
        co_await fsck_clean(*s);
        // All that is free is written: not over b.
        for (int i = 0, rc = 0; rc == 0; ++i) {
          Txn t;
          t.write(obj("f" + std::to_string(i)), 0, bl(std::string(i < 400 ? 64 << 10 : kB, 'f')));
          rc = co_await s->commit(std::move(t));
        }
        EXPECT_EQ(co_await read_all(*s, obj("b")), goes ? "<-2>" : pattern(2, kB));
        EXPECT_EQ(co_await read_all(*s, obj("last")), "l");
        co_await fsck_clean(*s);
        co_await s->close();
      });
    }
}

// While a write is under way none of those that are sealed meanwhile says it was safe, with
// flushes and without. If it is lost, so is all behind it.
TEST_F(StoreFormatTest, NothingUnderWayIsSafe) {
  for (auto d : {Durability::kLab, Durability::kPlp, Durability::kFlush})
    for (int late : {0, 1}) {  // of the two writes of a commit, its data and its record
      SCOPED_TRACE(std::to_string(int(d)) + " " + std::to_string(late));
      opts.durability = d;
      int writes = 0, acked = 0;
      bool armed = false, cut = false;
      uint64_t held = 0;  // the first record that is not all on the disk
      opts.cut_write = [&](Write what, uint64_t len) -> uint64_t {
        if (cut) return 0;
        if (!armed) return len;
        if (len == 0) return StoreOptions::kInFlight;  // the late one, asked again
        return what == Write::kCommit && writes++ == late ? StoreOptions::kInFlight : len;
      };
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
        auto s = co_await open();
        for (int i = 0; i < 2; ++i) co_await put(*s, name(i), pattern(i, 9000));
        held = s->stats().next_lsn;
        armed = true;
        rt::WaitGroup wg;
        wg.add(8);
        for (int i = 2; i < 10; ++i) {
          rt::spawn_fn([&, i]() -> rt::Task<void> {
            Txn t;
            t.write(obj(name(i)), 0, bl(pattern(i, 9000)));
            acked += co_await s->commit(std::move(t)) == 0 && !cut;
            wg.done();
          });
          co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(2));  // (each a record of its own)
        }
        cut = true;  // the power goes
        co_await wg.wait();
        co_await s->close();
      });
      opts.cut_write = {};
      EXPECT_EQ(acked, 0);
      EXPECT_GT(writes, 8);
      int behind = 0;
      for (auto& r : Image(path).records()) {
        EXPECT_LE(r.safe(), held) << r.h.lsn;
        behind += r.h.lsn > held;
      }
      EXPECT_GT(behind, 3);
      check(10, 2);
    }
}

// A header that a build to come has written: refused with the reason, nothing changed. If an
// older header is there beside it, that is not the store any more; a newer one is.
TEST_F(StoreFormatTest, NewerBuildsAreRefused) {
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
    auto s = co_await open();
    co_await put(*s, "a", "1");
    co_await s->checkpoint();
    co_await put(*s, "a", "2");
    co_await s->close();
  });
  ASSERT_EQ(Image(path).formats(), "99");
  save();
  enum { kFormat10, kTwoParts, kNoParts };
  for (int what : {kFormat10, kTwoParts, kNoParts})
    for (const bool other : {false, true}) {  // is there still a header beside it
      SCOPED_TRACE(std::to_string(what) + (other ? " and one before" : ""));
      restore();
      {
        const Image im(path);
        const int slot = im.newer();
        std::string h = im.head(slot);
        uint32_t crcs;  // six numbers, colls_tracked, no collections, the bitmap's checksums, the parts
        const size_t at = 6 * 8 + 1 + 4;
        std::memcpy(&crcs, h.data() + at, 4);
        const uint32_t parts = what == kTwoParts ? 2 : 0;
        ASSERT_EQ(h[at + 4 + 4 * crcs], 1);
        if (what == kFormat10) h[7] = '9' + 1;
        else h.replace(at + 4 + 4 * crcs, 4, reinterpret_cast<const char*>(&parts), 4);
        im.write_head(slot, h);
        if (!other) im.write_head(1 - slot, std::string(8, 0));
      }
      const std::string was = bytes(), why = refused();
      EXPECT_NE(why.find("written by a newer build"), std::string::npos) << why;
      EXPECT_NE(why.find(what == kFormat10 ? "format 10" : what == kTwoParts ? "in 2 parts" : "in 0 parts"), std::string::npos) << why;
      EXPECT_TRUE(bytes() == was);
    }
  // The one that cannot be read is the older of the two.
  restore();
  {
    const Image im(path);
    std::string h = im.head(1 - im.newer());
    h[7] = '9' + 1;
    im.write_head(1 - im.newer(), h);
  }
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (s) EXPECT_EQ(co_await read_all(*s, obj("a")), "2");
  });
  // Another byte of the magic number: nobody's.
  restore();
  {
    const Image im(path);
    for (int slot : {0, 1}) {
      std::string h = im.head(slot);
      h[6] = 'X';
      im.write_head(slot, h);
    }
  }
  EXPECT_EQ(refused(), "no valid checkpoint");
}

// Back to format 8 and up again, by the tool: after a clean stop and after none, twice in a row,
// for one core and two. What is written then has the older form.
TEST_F(StoreFormatTest, ToFormat8AndBack) {
  for (unsigned shards : {1u, 2u})
    for (const bool closed : {true, false}) {
      SCOPED_TRACE(std::to_string(shards) + (closed ? " closed" : ""));
      ASSERT_EQ(::truncate(path.c_str(), 0), 0);
      std::vector<std::map<std::string, std::string>> want(shards);
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 64 << 20, opts, shards), 0);
        for (unsigned i = 0; i < shards; ++i) {
          auto s = co_await open(i);
          for (int k = 0; k < 20; ++k) co_await put(*s, name(k), pattern(k + int(i), 9000), 300);
          co_await remove(*s, name(3));
          want[i] = co_await contents(*s);
          if (closed) co_await s->close();
        }
      });
      std::string out;
      for (int turn = 0; turn < 2; ++turn) {
        EXPECT_EQ(tool("to-format-8", &out), 0) << out;
        EXPECT_NE(out.find("format 8 now"), std::string::npos) << out;
        for (unsigned i = 0; i < shards; ++i) {
          const std::string f = Image(path, i).formats();
          EXPECT_NE(f.find('8'), std::string::npos) << i << ": " << f;
          EXPECT_EQ(f.find('9'), std::string::npos) << i << ": " << f;
        }
        if (turn == 0 && shards > 1) {  // it stopped between the two: the second has format 9
          run([&]() -> rt::Task<void> { co_await (co_await open(1))->close(); });
          EXPECT_NE(Image(path, 0).formats().find('8'), std::string::npos);
          EXPECT_NE(Image(path, 1).formats().find('9'), std::string::npos);
        }
      }
      EXPECT_NE(tool("to-format-8 now"), 0);  // (and does nothing)
      for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(Image(path, i).formats().find('9'), std::string::npos);
      run([&]() -> rt::Task<void> {
        for (unsigned i = 0; i < shards; ++i) {
          auto s = co_await open(i);
          EXPECT_EQ(s->stats().replayed_records, 0u);
          EXPECT_TRUE(co_await contents(*s) == want[i]);
          co_await fsck_clean(*s);
          co_await put(*s, "more", pattern(5, 9000));
          want[i] = co_await contents(*s);
        }
      });
      // As an older build goes on with it: its records do not say what is safe.
      for (unsigned i = 0; i < shards; ++i) {
        const Image im(path, i);
        im.as_format_8();
        EXPECT_EQ(im.formats().find('9'), std::string::npos);
        const auto recs = im.records();
        ASSERT_EQ(recs.size(), 1u);
        EXPECT_FALSE(recs[0].h.flags & Image::kSafe);
      }
      run([&]() -> rt::Task<void> {
        for (unsigned i = 0; i < shards; ++i) {
          auto s = co_await open(i);
          EXPECT_EQ(s->stats().replayed_records, 1u);
          EXPECT_EQ(s->stats().replayed_unchecked, 0u);
          EXPECT_TRUE(co_await contents(*s) == want[i]);
          co_await fsck_clean(*s);
          co_await s->close();
        }
      });
      for (unsigned i = 0; i < shards; ++i) EXPECT_EQ(Image(path, i).formats().find('8'), std::string::npos);
    }
}

// Commits under way are done first, and none is taken after: what the older build reads has all.
TEST_F(StoreFormatTest, NoCommitsAfterToFormat8) {
  int done = 0, refused = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
    auto s = co_await open();
    rt::WaitGroup wg;
    wg.add(20);
    for (int i = 0; i < 20; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        if (i >= 10) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(50));
        Txn t;
        t.write(obj(name(i)), 0, bl(pattern(i, 9000)));
        const int rc = co_await s->commit(std::move(t));
        EXPECT_EQ(rc, i < 10 ? 0 : -ESHUTDOWN) << i;
        ++(rc == 0 ? done : refused);
        wg.done();
      });
    co_await rt::Reactor::current().yield();
    EXPECT_EQ(co_await s->to_format_8(), 0);
    EXPECT_EQ(done, 10);
    co_await wg.wait();
    EXPECT_EQ(refused, 10);
    co_await s->close();
  });
  EXPECT_EQ(Image(path).formats().find('9'), std::string::npos);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().replayed_records, 0u);
    for (int i = 0; i < 20; ++i) EXPECT_EQ(co_await read_all(*s, obj(name(i))), i < 10 ? pattern(i, 9000) : "<-2>") << i;
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// Also those that wait for room in the log: a checkpoint in between lets them in, and the last
// one comes behind their records.
TEST_F(StoreFormatTest, ToFormat8WaitsForCommitsThatWait) {
  constexpr int kCommits = 150;
  opts.log_size = 4 << 20;
  opts.inline_max = 64 << 10;
  int done = 0;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 128 << 20, opts), 0);
    auto s = co_await open();
    rt::WaitGroup wg;
    wg.add(kCommits);
    for (int i = 0; i < kCommits; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        t.write(obj(name(i)), 0, bl(pattern(i, 60000)));
        const int rc = co_await s->commit(std::move(t));
        EXPECT_EQ(rc, 0) << i;
        done += rc == 0;
        wg.done();
      });
    for (int i = 0; i < 1000 && !s->stats().log_waits; ++i) co_await rt::Reactor::current().yield();
    EXPECT_GT(s->stats().log_waits, 0u);
    EXPECT_LT(done, kCommits);
    EXPECT_EQ(co_await s->to_format_8(), 0);
    EXPECT_EQ(done, kCommits);
    co_await wg.wait();
    co_await s->close();
  });
  EXPECT_EQ(Image(path).formats().find('9'), std::string::npos);
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_EQ(s->stats().replayed_records, 0u);
    for (int i = 0; i < kCommits; ++i) EXPECT_EQ(co_await read_all(*s, obj(name(i))), pattern(i, 60000)) << i;
    co_await fsck_clean(*s);
    co_await s->close();
  });
}

// The same on a store full to the brim: neither way needs room.
TEST_F(StoreFormatTest, ToFormat8OnAFullStore) {
  std::map<std::string, std::string> want;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(path, 24 << 20, opts), 0);
    auto s = co_await open();
    int n = 0;
    for (const size_t size : {256 << 10, 4 << 10, 0})
      for (int rc = 0; rc == 0; ++n) {
        Txn t;
        if (size) t.write(obj(name(n)), 0, bl(std::string(size, 'f')));
        else t.omap_setkeys(obj(name(n)), {{"k", bl(std::string(3000, 'o'))}});
        rc = co_await s->commit(std::move(t));
        if (rc) EXPECT_EQ(rc, -ENOSPC);
      }
    want = co_await contents(*s);
  });
  std::string out;
  EXPECT_EQ(tool("to-format-8", &out), 0) << out;
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    if (!s) co_return;
    EXPECT_TRUE(co_await contents(*s) == want);
    co_await fsck_clean(*s);
    co_await remove(*s, name(0));
    co_await s->close();
  });
}

// The power goes at each write of an upgrade, and of the way back: it is lost, or torn, and all
// after it is lost; or it is lost and later ones are not, up to the next flush, as a disk with a volatile
// cache may do. Then the store opens with all that was in it, and works.
TEST_F(StoreFormatTest, CutAtEachWriteOfAConversion) {
  int cuts = 0, kept = 0;
  for (const std::string from : {"store-v1", "store-v4", "store-v5", "store-v6", "store-v7", "store-v8", "8", "9"}) {
    SCOPED_TRACE(from);
    const bool back = from == "9";
    if (from.size() > 1) {
      unpack(from);
    } else {
      run([&]() -> rt::Task<void> {
        EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0);
        auto s = co_await open();
        for (int i = 0; i < 6; ++i) co_await put(*s, name(i), pattern(i, 9000), 300);
        co_await s->checkpoint();
        for (int i = 3; i < 9; ++i) co_await put(*s, name(i), pattern(i + 1, 5000), 300);
        co_await remove(*s, name(0));
      });
      if (!back) Image(path).as_format_8();  // with a log to replay, as an older build leaves it
    }
    save();
    std::map<std::string, std::string> want;
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (s) want = co_await contents(*s);
    });
    EXPECT_FALSE(want.empty());
    enum { kLost, kTorn, kLaterKept };
    for (const int how : {kLost, kTorn, kLaterKept}) {
      bool ended = false;
      for (int at = 0; !ended && !HasFailure(); ++at) {
        SCOPED_TRACE(std::to_string(how) + " at " + std::to_string(at));
        restore();
        bool cut = false, lost = false;
        int writes = 0;
        opts.durability = how == kLaterKept ? Durability::kFlush : Durability::kLab;
        opts.cut_write = [&](Write, uint64_t len) -> uint64_t {
          if (cut) return 0;
          if (writes++ != at) return len;
          lost = true;
          cut = how != kLaterKept;
          return how == kTorn ? std::max<uint64_t>(len / 2 / 512, 1) * 512 : 0;
        };
        // (A flush that comes back has all before it on the disk: so the power went before that.)
        opts.on_flush = [&] {
          if (lost && !cut) cut = true, ++kept;
        };
        run([&]() -> rt::Task<void> {
          std::string err;
          auto s = co_await Store::open(path, opts, &err);
          if (s && back) co_await s->to_format_8();
        });
        opts.cut_write = {};
        opts.on_flush = {};
        opts.durability = Durability::kLab;
        EXPECT_EQ(cut, lost);  // (nothing is left without a flush at the end)
        ended = !lost;
        cuts += lost;
        const std::string f = Image(path).formats();
        EXPECT_NE(f, "00");
        if (ended) {  // all written: one format is left
          EXPECT_EQ(f.find(back ? '9' : '8'), std::string::npos) << f;
          EXPECT_NE(f.find(back ? '8' : '9'), std::string::npos) << f;
        }
        for (int turn = 0; turn < 2; ++turn)
          run([&]() -> rt::Task<void> {
            auto s = co_await open();
            if (!s) co_return;
            if (turn == 0) {
              EXPECT_TRUE(co_await contents(*s) == want);
              co_await fsck_clean(*s);
              co_await put(*s, "more", "m");  // and another crash
            } else {
              EXPECT_EQ(co_await read_all(*s, obj("more")), "m");
              co_await s->close();
            }
          });
        EXPECT_EQ(Image(path).formats().find_first_not_of("90"), std::string::npos);
      }
    }
  }
  std::cout << cuts << " cuts, " << kept << " of them with later writes on the disk" << std::endl;
  EXPECT_GT(cuts, 60);
  EXPECT_GT(kept, 20);
}

// A store of format 9 as the build that brought it wrote it (tests/data/make_v9_store.cc).
TEST_F(StoreFormatTest, OpensAStoreOfFormat9) {
  unpack("store-v9");
  ASSERT_NE(Image(path).formats().find('9'), std::string::npos);
  for (int round = 0; round < 3; ++round)
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_EQ(s->stats().replayed_records, round ? 0u : 4u);
      EXPECT_EQ(s->stats().replayed_unchecked, round ? 0u : 2u);  // (the last may not have been safe)
      EXPECT_TRUE(s->mount_notes().empty());
      EXPECT_EQ(s->stats().objects, 4u);
      std::string a(9000, 'a');
      EXPECT_TRUE(co_await read_all(*s, obj("c")) == a);
      EXPECT_TRUE(co_await read_all(*s, obj("a")) == a.replace(4096, 4096, 4096, 'x'));
      EXPECT_TRUE(co_await read_all(*s, obj("b")) == std::string(9000, 'b'));
      EXPECT_EQ(co_await read_all(*s, obj("last")), "last\n");
      EXPECT_EQ(s->omap_all(*s->lookup(obj("a"))).at("k").to_str(), "v");
      co_await fsck_clean(*s);
      if (round) co_await s->close();
    });
}

// Random work with crashes, clean stops and the way back in between, against a model.
TEST_F(StoreFormatTest, ConversionsMatchModel) {
  std::mt19937 rng(9);
  std::map<std::string, std::string> model;
  opts.log_size = 1 << 20;
  run([&]() -> rt::Task<void> { EXPECT_EQ(co_await Store::mkfs(path, 40 << 20, opts), 0); });
  for (int round = 0; round < 40 && !HasFailure(); ++round) {
    int how = 0;
    run([&]() -> rt::Task<void> {
      opts.inline_max = round % 3 ? 0 : 4096;
      auto s = co_await open();
      if (!s) co_return;
      EXPECT_TRUE(s->mount_notes().empty());
      for (auto& [n, v] : model) EXPECT_TRUE(co_await read_all(*s, obj(n)) == v) << n << " in round " << round;
      EXPECT_EQ(s->stats().objects, model.size());
      for (int i = 0; i < 60; ++i) {
        const std::string n = name(rng() % 25);
        Txn t;
        if (rng() % 5 == 0 && model.count(n)) {
          t.remove(obj(n));
          model.erase(n);
        } else if (const std::string to = name(rng() % 25); rng() % 5 == 0 && model.count(n) && to != n) {
          t.clone(obj(n), obj(to));
          model[to] = model[n];
        } else {
          const size_t at = rng() % 30000;
          const std::string d = pattern(int(rng() % 1000), 1 + rng() % 20000);
          t.write(obj(n), at, bl(d));
          auto& v = model[n];
          if (v.size() < at + d.size()) v.resize(at + d.size(), 0);
          v.replace(at, d.size(), d);
        }
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        if (rng() % 40 == 0) co_await s->checkpoint();
      }
      co_await fsck_clean(*s);
      how = int(rng() % 4);
      if (how == 0) co_await s->close();
      if (how == 1) EXPECT_EQ(co_await s->to_format_8(), 0);
    });
    if (how == 2) Image(path).as_format_8();  // an older build crashed; 3: this one did
  }
}

}  // namespace
