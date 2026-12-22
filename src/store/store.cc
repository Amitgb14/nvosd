#include "store/store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <list>
#include <unordered_set>
#include <atomic>
#include <chrono>
#include <optional>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <utility>

#include "common/deleter.h"
#include "include/buffer_raw.h"
#include "include/crc32c.h"
#include "include/encoding.h"
#include "rt/aligned.h"

namespace nvosd::store {

namespace {

constexpr uint64_t kBlock = 4096;
constexpr uint64_t kSbMagic = 0x3142535344564f4eull;    // "NVODSSB1"
constexpr uint64_t kCkptMagic1 = 0x3154504b43564f4eull;  // "NVOCKPT1" (no omap)
constexpr uint64_t kCkptMagic2 = 0x3254504b43564f4eull;  // "NVOCKPT2"
constexpr uint64_t kCkptMagic3 = 0x3354504b43564f4eull;  // "NVOCKPT3" (fuzzy, streamed)
constexpr uint64_t kCkptMagic4 = 0x3454504b43564f4eull;  // "NVOCKPT4" (3, ghobject_t keys)
constexpr uint64_t kCkptMagic5 = 0x3554504b43564f4eull;  // "NVOCKPT5" (4, per-4 KiB csums)
constexpr uint64_t kCkptMagic = 0x3654504b43564f4eull;   // "NVOCKPT6" (5, csums of a piece's blocks only)
constexpr uint64_t kRecMagic = 0x3143455244564f4eull;   // "NVODREC1"
constexpr uint32_t kRecWrap = 1;
// The record names objects by ghobject_t (encode_oid); records without it,
// from stores made before, by hobject_t.
constexpr uint32_t kRecGhobj = 2;

uint64_t blocks_for(uint64_t bytes) { return (bytes + kBlock - 1) / kBlock; }
uint32_t crc(const char* p, size_t n) { return ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(p), n); }

struct Superblock {
  uint64_t store_id = 0;
  uint64_t dev_size = 0;
  uint64_t ckpt_off[2] = {0, 0};
  uint64_t ckpt_size = 0;
  uint64_t log_off = 0, log_size = 0;
  uint64_t data_off = 0, data_size = 0;

  void encode(ceph::bufferlist& bl) const {
    using ceph::encode;
    encode(kSbMagic, bl);
    encode(store_id, bl);
    encode(dev_size, bl);
    encode(ckpt_off[0], bl);
    encode(ckpt_off[1], bl);
    encode(ckpt_size, bl);
    encode(log_off, bl);
    encode(log_size, bl);
    encode(data_off, bl);
    encode(data_size, bl);
  }
  bool decode(ceph::bufferlist::const_iterator& p) {
    using ceph::decode;
    uint64_t magic;
    decode(magic, p);
    if (magic != kSbMagic) return false;
    decode(store_id, p);
    decode(dev_size, p);
    decode(ckpt_off[0], p);
    decode(ckpt_off[1], p);
    decode(ckpt_size, p);
    decode(log_off, p);
    decode(log_size, p);
    decode(data_off, p);
    decode(data_size, p);
    return true;
  }
};

// Record header, at the start of the record's first block.
struct RecHdr {
  uint64_t magic;
  uint64_t store_id;
  uint64_t gen;   // mount generation; replay accepts only the checkpoint's
  uint64_t lsn;
  uint64_t vpos;  // virtual log position (monotonic)
  uint32_t total_len;
  uint32_t payload_len;
  uint32_t payload_crc;
  uint32_t flags;
  uint32_t hdr_crc;  // over all fields above
  uint32_t pad;
} __attribute__((packed));

// An object name in records and checkpoints: the hobject_t, then a byte
// saying whether a shard id and a generation follow (most objects have
// neither). `ghobj` false reads the older form, the hobject_t alone.
void encode_oid(const ghobject_t& o, ceph::bufferlist& bl) {
  using ceph::encode;
  o.hobj.encode(bl);
  uint8_t f = (o.shard_id != shard_id_t::NO_SHARD ? 1 : 0) | (o.generation != ghobject_t::NO_GEN ? 2 : 0);
  encode(f, bl);
  if (f & 1) encode(o.shard_id.id, bl);
  if (f & 2) encode(o.generation, bl);
}
void decode_oid(ghobject_t& o, ceph::bufferlist::const_iterator& p, bool ghobj) {
  using ceph::decode;
  o = ghobject_t();
  o.hobj.decode(p);
  if (!ghobj) return;
  uint8_t f;
  decode(f, p);
  if (f & 1) decode(o.shard_id.id, p);
  if (f & 2) decode(o.generation, p);
}

// Ops as recorded in the log (resolved: allocations chosen).
enum RecKind : uint8_t {
  rTouch = 1, rWrite, rTruncate, rRemove, rSetAttr, rRmAttr, rVersion,
  rRmAttrs, rOmapSet, rOmapRm, rOmapRmRange, rOmapClear, rOmapHeader,
  // The destination's whole new state (not "copy of src"), so replay after
  // a fuzzy checkpoint, whose src may be newer, gives the same object.
  rClone,
  // A small write whose data is in the record itself, after the payload:
  // e.alloc is the data's offset from the end of the payload (rounded up
  // to a block). In the index the extent then points into the log, until
  // a checkpoint moves it to the data region.
  rWriteInline,
  // A collection exists with these split bits; a collection is gone. Both
  // set state, as replay onto a fuzzy checkpoint needs.
  rCollSet, rCollRm,
  // Part of the destination's data: its extents in [off, off + state->size)
  // become state's (offsets in the destination), the size grows to cover
  // them. Sets state too.
  rCloneRange,
};
constexpr uint64_t kInlinePerRecord = 64 << 10;  // inline data in one record

// One recorded op, decoded.
struct RecOp {
  uint8_t kind = 0;
  ghobject_t oid;
  uint64_t off = 0;  // write offset, truncate size, version
  Extent e;          // rWrite
  std::string name, name2;
  ceph::bufferlist data;
  std::map<std::string, ceph::bufferlist> kv;
  std::shared_ptr<Onode> state;  // rClone, rCloneRange
  coll_t cid;                    // rCollSet, rCollRm
  int bits = 0;                  // rCollSet
};

// The objects of a collection: up to two ranges of ghobject_t order (a PG's
// temp objects, then its own), as BlueStore's get_coll_range gives them.
std::vector<std::pair<ghobject_t, ghobject_t>> coll_ranges(const coll_t& cid, int bits) {
  constexpr uint32_t kMaxHash = std::numeric_limits<uint32_t>::max();
  ghobject_t start, end, temp_start, temp_end;
  spg_t pgid;
  if (cid.is_pg(&pgid)) {
    start.shard_id = pgid.shard;
    temp_start = start;
    start.hobj.pool = pgid.pool();
    temp_start.hobj.pool = hobject_t::get_temp_pool(pgid.pool());
    end = start;
    temp_end = temp_start;
    uint32_t reverse_hash = hobject_t::_reverse_bits(pgid.ps());
    start.hobj.set_bitwise_key_u32(reverse_hash);
    temp_start.hobj.set_bitwise_key_u32(reverse_hash);
    uint64_t end_hash = reverse_hash + (1ull << (32 - bits));
    if (end_hash > kMaxHash) {
      end.hobj.set_bitwise_key_u32(kMaxHash);
      temp_end.hobj.set_bitwise_key_u32(kMaxHash);
      end.hobj.nspace = "\xff";
      temp_end.hobj.nspace = "\xff";
    } else {
      end.hobj.set_bitwise_key_u32(uint32_t(end_hash));
      temp_end.hobj.set_bitwise_key_u32(uint32_t(end_hash));
    }
  } else {
    start.hobj.pool = -1;
    end = start;
    start.hobj.set_bitwise_key_u32(0);
    end.hobj.set_bitwise_key_u32(kMaxHash);
    end.hobj.nspace = "\xff";
    temp_start = temp_end = end;  // none
  }
  for (auto* g : {&start, &end, &temp_start, &temp_end}) g->generation = 0;
  std::vector<std::pair<ghobject_t, ghobject_t>> out;
  if (temp_start < temp_end) out.emplace_back(temp_start, temp_end);
  out.emplace_back(start, end);
  return out;
}
bool coll_contains(const std::vector<std::pair<ghobject_t, ghobject_t>>& ranges, const ghobject_t& o) {
  for (auto& [lo, hi] : ranges)
    if (!(o < lo) && o < hi) return true;
  return false;
}

// An extent's per-block csums follow it, as alloc_blocks' top bits say (an
// allocation is far below 2^30 blocks); extents of the formats before 5
// decode unchanged.
constexpr uint32_t kHasCsums = 0x80000000u;    // format 5: all of the allocation's
constexpr uint32_t kPieceCsums = 0x40000000u;  // format 6: those the piece needs (csum_range)

// The csums that check a piece's blocks: its blocks' own, and the one before
// them (the seed of the first). Storing only these keeps the index small
// when small overwrites split a large write in many pieces.
struct CsumRange {
  uint32_t first = 0, n = 0;
};
CsumRange csum_range(const Extent& e) {
  if (!e.csums || e.len == 0) return {};
  uint32_t b0 = e.skip / kBlock, b1 = (uint64_t(e.skip) + e.len - 1) / kBlock;
  uint32_t first = b0 ? b0 - 1 : 0;
  return {first, b1 - first + 1};
}
constexpr uint64_t kExtentFixed = 24;  // encode_extent() without csums
uint64_t extent_size(const Extent& e) { return kExtentFixed + 4 * uint64_t(csum_range(e).n); }
void encode_extent(const Extent& e, ceph::bufferlist& bl) {
  using ceph::encode;
  encode(e.alloc, bl);
  encode(e.alloc_blocks | (e.csums ? kPieceCsums : 0), bl);
  encode(e.skip, bl);
  encode(e.len, bl);
  encode(e.crc, bl);
  auto [first, n] = csum_range(e);
  if (n) bl.append(reinterpret_cast<const char*>(e.csums->data() + first), n * 4);
}
// The csums read so far, by allocation: the pieces of one share them again,
// as they did before they were written. For one object.
using CsumShare = std::map<uint64_t, std::shared_ptr<std::vector<uint32_t>>>;
void decode_extent(Extent& e, ceph::bufferlist::const_iterator& p, CsumShare* share = nullptr) {
  using ceph::decode;
  decode(e.alloc, p);
  decode(e.alloc_blocks, p);
  decode(e.skip, p);
  decode(e.len, p);
  decode(e.crc, p);
  e.csums.reset();
  const uint32_t has = e.alloc_blocks & (kHasCsums | kPieceCsums);
  if (!has) return;
  e.alloc_blocks &= ~has;
  if (e.alloc_blocks == 0 || uint64_t(e.skip) + e.len > uint64_t(e.alloc_blocks) * kBlock)
    throw ceph::buffer::malformed_input("bad extent");
  std::shared_ptr<std::vector<uint32_t>> v;
  if (share) {
    auto& kept = (*share)[e.alloc];
    if (!kept || kept->size() != e.alloc_blocks)
      kept = std::make_shared<std::vector<uint32_t>>(e.alloc_blocks);
    v = kept;
  } else {
    v = std::make_shared<std::vector<uint32_t>>(e.alloc_blocks);
  }
  e.csums = v;
  // Blocks no piece here covers stay 0 (nothing reads them), but the last
  // is the whole allocation's crc.
  CsumRange cr{0, e.alloc_blocks};
  if (has & kPieceCsums) cr = csum_range(e);
  p.copy(cr.n * 4, reinterpret_cast<char*>(v->data() + cr.first));
  v->back() = e.crc;
}
// The crc32c of a whole allocation, and per block for longer ones (see
// Extent::csums): one pass over the data.
void checksum(const char* p, uint32_t blocks, Extent& e) {
  if (blocks <= 1) {
    e.crc = crc(p, size_t(blocks) * kBlock);
    e.csums.reset();
    return;
  }
  auto v = std::make_shared<std::vector<uint32_t>>(blocks);
  uint32_t c = uint32_t(-1);
  for (uint32_t k = 0; k < blocks; ++k)
    (*v)[k] = c = ceph_crc32c(c, reinterpret_cast<const unsigned char*>(p) + size_t(k) * kBlock, kBlock);
  e.crc = c;
  e.csums = std::move(v);
}

// Large read buffers, kept for reuse. A new one costs the kernel page
// faults and zeroing when io_submit pins its pages; with tcmalloc returning
// freed memory to the system that was three quarters of io_submit's time
// for 2 MiB reads. A buffer comes back when the last bufferlist holding it
// lets go, maybe on another thread (a messenger's), and the pool lives on
// while any buffer is still out after the store has closed.
class ReadBufPool {
 public:
  static constexpr uint64_t kMin = 128 << 10;  // smaller: the allocator's own
  static constexpr unsigned kClasses = 8;      // 128 KiB to 16 MiB, powers of two
  static constexpr uint64_t kKeep = 64 << 20;  // most bytes kept free

  ~ReadBufPool() {
    for (auto& f : free_)
      for (char* p : f) std::free(p);
  }

  // An uninitialised buffer of n bytes (a multiple of kBlock), kBlock-aligned.
  static ceph::unique_leakable_ptr<ceph::buffer::raw> get(const std::shared_ptr<ReadBufPool>& self,
                                                          uint64_t n) {
    if (n < kMin || n > kMin << (kClasses - 1)) return ceph::buffer::create_aligned(n, kBlock);
    unsigned c = 0;
    while (kMin << c < n) ++c;
    char* p = nullptr;
    {
      std::lock_guard l(self->m_);
      if (auto& f = self->free_[c]; !f.empty()) {
        p = f.back();
        f.pop_back();
        self->held_ -= kMin << c;
      }
    }
    if (!p) {
      p = static_cast<char*>(std::aligned_alloc(kBlock, kMin << c));
      if (!p) throw std::bad_alloc();
      self->allocs_.fetch_add(1, std::memory_order_relaxed);
    }
    return ceph::buffer::claim_buffer(unsigned(n), p,
                                      make_deleter([pool = self, p, c] { pool->put(p, c); }));
  }
  uint64_t allocs() const { return allocs_.load(std::memory_order_relaxed); }

 private:
  void put(char* p, unsigned c) {
    {
      std::lock_guard l(m_);
      if (held_ + (kMin << c) <= kKeep) {
        free_[c].push_back(p);
        held_ += kMin << c;
        return;
      }
    }
    std::free(p);
  }

  std::mutex m_;
  std::vector<char*> free_[kClasses];
  uint64_t held_ = 0;
  std::atomic<uint64_t> allocs_{0};
};

// Data cache. Data is never overwritten in place, so what was read from a
// disk range stays right until those blocks are freed and can be written
// again: entries are keyed by disk offset and dropped when their blocks
// go back to the allocator. Hits return a piece of the cached buffer (no
// copy). Least recently used entries go first once over the limit.
class DataCache {
 public:
  void set_limit(uint64_t limit) { limit_ = limit; }
  // Used from other threads too (Store::read_cached): every call locks.
  void set_shared(bool shared) { shared_ = shared; }

  // The cached buffer holding [disk, disk + n), or false.
  bool get(uint64_t disk, uint64_t n, ceph::bufferptr* bp, uint64_t* from) {
    auto l = lock();
    if (by_disk_.empty()) return false;
    auto it = by_disk_.upper_bound(disk);
    if (it == by_disk_.begin()) return false;
    --it;
    if (it->first + it->second.bp.length() < disk + n) return false;
    lru_.splice(lru_.end(), lru_, it->second.lru);
    *bp = it->second.bp;
    *from = disk - it->first;
    return true;
  }
  void put(uint64_t disk, const ceph::bufferptr& bp) {
    uint64_t n = bp.length();
    if (n == 0 || n > limit_ / 8) return;
    auto l = lock();
    drop_locked(disk, disk + n);
    lru_.push_back(disk);
    by_disk_.emplace(disk, Entry{bp, std::prev(lru_.end())});
    bytes_ += n;
    while (bytes_ > limit_) erase(by_disk_.find(lru_.front()));
  }
  // Forget everything overlapping [lo, hi).
  void drop(uint64_t lo, uint64_t hi) {
    auto l = lock();
    drop_locked(lo, hi);
  }
  uint64_t bytes() const {
    auto l = lock();
    return bytes_;
  }

 private:
  std::unique_lock<std::mutex> lock() const {
    return shared_ ? std::unique_lock(m_) : std::unique_lock<std::mutex>();
  }
  void drop_locked(uint64_t lo, uint64_t hi) {
    if (by_disk_.empty()) return;
    auto it = by_disk_.lower_bound(lo);
    if (it != by_disk_.begin()) {
      auto p = std::prev(it);
      if (p->first + p->second.bp.length() > lo) it = p;
    }
    while (it != by_disk_.end() && it->first < hi) it = erase(it);
  }
  struct Entry {
    ceph::bufferptr bp;
    std::list<uint64_t>::iterator lru;
  };
  std::map<uint64_t, Entry>::iterator erase(std::map<uint64_t, Entry>::iterator it) {
    bytes_ -= it->second.bp.length();
    lru_.erase(it->second.lru);
    return by_disk_.erase(it);
  }
  uint64_t limit_ = 0;
  uint64_t bytes_ = 0;
  bool shared_ = false;
  mutable std::mutex m_;
  std::map<uint64_t, Entry> by_disk_;
  std::list<uint64_t> lru_;  // oldest first
};

// Free extents of a store's data region, in blocks: by start (to merge
// neighbours when blocks are freed) and by (length, start) (best fit, and the
// longest). Kept in step with the allocation bitmap, which stays the truth.
class FreeExtents {
 public:
  void clear() {
    by_off_.clear();
    by_size_.clear();
  }
  bool empty() const { return by_off_.empty(); }
  size_t size() const { return by_off_.size(); }
  // The lowest of the smallest extents of at least n blocks, or UINT64_MAX.
  uint64_t best_fit(uint64_t n) const {
    auto it = by_size_.lower_bound({n, 0});
    return it == by_size_.end() ? UINT64_MAX : it->second;
  }
  // The longest extent (the lowest of them): start and length; {0, 0} if none.
  std::pair<uint64_t, uint64_t> longest() const {
    if (by_size_.empty()) return {0, 0};
    uint64_t len = std::prev(by_size_.end())->first;
    return {by_size_.lower_bound({len, 0})->second, len};
  }
  // [b, b+n) leaves the free extents.
  void use(uint64_t b, uint64_t n) {
    uint64_t e = b + n;
    auto it = by_off_.upper_bound(b);
    if (it != by_off_.begin()) --it;
    while (it != by_off_.end() && it->first < e) {
      uint64_t s0 = it->first, e0 = s0 + it->second;
      if (e0 <= b) {
        ++it;
        continue;
      }
      auto nx = std::next(it);
      del(it);
      if (s0 < b) add(s0, b - s0);
      if (e0 > e) add(e, e0 - e);
      it = nx;
    }
  }
  // [b, b+n) joins them, merged with every extent it overlaps or touches.
  void free(uint64_t b, uint64_t n) {
    uint64_t s = b, e = b + n;
    auto it = by_off_.upper_bound(b);
    if (it != by_off_.begin()) --it;
    while (it != by_off_.end() && it->first <= e) {
      uint64_t s0 = it->first, e0 = s0 + it->second;
      if (e0 < s) {
        ++it;
        continue;
      }
      s = std::min(s, s0);
      e = std::max(e, e0);
      auto nx = std::next(it);
      del(it);
      it = nx;
    }
    add(s, e - s);
  }
  bool operator==(const FreeExtents& o) const { return by_off_ == o.by_off_; }

 private:
  void add(uint64_t b, uint64_t n) {
    by_off_[b] = n;
    by_size_.insert({n, b});
  }
  void del(std::map<uint64_t, uint64_t>::iterator it) {
    by_size_.erase({it->second, it->first});
    by_off_.erase(it);
  }
  std::map<uint64_t, uint64_t> by_off_;
  std::set<std::pair<uint64_t, uint64_t>> by_size_;
};

}  // namespace

thread_local CommitProf g_commit_prof;

struct Store::Impl {
  std::string path;
  StoreOptions opts;
  // Held exclusively while the index changes, with opts.shared_index
  // (Store::share_index()). Never held across a co_await.
  mutable std::shared_mutex index_mu;
  std::unique_lock<std::shared_mutex> lock_index() {
    return opts.shared_index ? std::unique_lock(index_mu) : std::unique_lock<std::shared_mutex>();
  }
  int fd = -1;
  uint64_t base = 0;  // where this store starts on the device (its shard's region)
  Superblock sb;
  rt::Reactor& r = rt::Reactor::current();

  // Index.
  std::map<ghobject_t, Onode> objects;
  // Collections and their split bits. A store made before collections were
  // kept (colls_tracked false) has collections it never saw: commit() then
  // accepts ops on unknown ones rather than failing them.
  std::map<coll_t, int> colls;
  bool colls_tracked = false;

  // Allocation: one bit per data block, and reference counts per allocation.
  std::vector<uint64_t> bitmap;
  uint64_t nblocks = 0, used_blocks = 0, next_fit = 0;
  // Free extents for large writes: outside small chunks (large_free), and
  // all of them (all_free, for when no extent outside small chunks fits).
  FreeExtents large_free, all_free;
  // Separate areas for small and large allocations: the data region is in
  // chunks of kChunk blocks, each free, small or large by what it holds.
  // Small writes (kSmallMax blocks or less) go into small chunks (taking a
  // free one, the lowest, when those are full), large ones anywhere but
  // small chunks. So small overwrites, freed and reallocated, do not chop
  // up the space large objects need. A chunk is free again when empty.
  static constexpr uint64_t kChunk = 1024;   // 4 MiB
  static constexpr uint64_t kSmallMax = 16;  // 64 KiB
  static constexpr uint64_t kPiece = 64;     // 256 KiB: pieces of a split write prefer runs this long
  enum : uint8_t { kFreeChunk = 0, kSmallChunk = 1, kLargeChunk = 2 };
  std::vector<uint32_t> chunk_used;  // blocks in use per chunk
  std::vector<uint8_t> chunk_cls;
  uint8_t alloc_cls = kLargeChunk;   // class a chunk takes when set_bits fills its first block
  uint64_t small_fit = 0;
  uint64_t alloc_full_scans = 0;  // allocate() calls that searched everything in vain
  // No free run is this long (or longer): the shortest length allocate() did
  // not find since blocks were last freed. Without it, every large write on a
  // store with fragmented free space scans the whole bitmap.
  uint64_t no_run_of = UINT64_MAX;
  uint64_t no_large_run_of = UINT64_MAX;  // the same, outside small chunks
  std::map<uint64_t, uint32_t> alloc_refs;  // alloc disk offset -> pieces
  // Inline writes' data, still in the log: log offset -> pieces.
  std::map<uint64_t, uint32_t> log_refs;
  uint64_t split_writes = 0;  // writes put in pieces (fragmented free space)
  uint64_t pending_free_blocks = 0;  // in pending_free: freed by the next checkpoint
  // Where the record being applied keeps its inline data (rWriteInline).
  uint64_t inline_base = 0;
  // Freed allocations, usable after a checkpoint passes their lsn.
  std::multimap<uint64_t, std::pair<uint64_t, uint32_t>> pending_free;
  int active_reads = 0;
  std::shared_ptr<ReadBufPool> read_bufs = std::make_shared<ReadBufPool>();
  DataCache cache;
  uint64_t cache_hits = 0, cache_misses = 0;
  std::atomic<uint64_t> shared_cache_hits{0};  // by read_cached(), on other threads
  uint64_t read_crc_errors = 0;
  uint64_t released_upto = 0;  // pending frees with lsn < this may be released

  // Log.
  uint64_t gen = 0;
  uint64_t next_lsn = 1;
  uint64_t head_v = 0;  // next record position
  uint64_t tail_v = 0;  // oldest position still needed (last checkpoint)
  // value = first lsn whose I/O has not completed (contiguously)
  rt::Watermark written;
  // value = first lsn not yet durable (== written, except in flush mode
  // where a group fdatasync moves it)
  rt::Watermark durable;
  std::map<uint64_t, bool> completed;  // lsn -> done, above written
  // Objects whose data a commit has not finished writing: object -> the
  // last such commit's lsn, and the same in lsn order to drop them as
  // writes complete. A commit is in the index (and so readable) before its
  // data is on disk; a read of such an object waits for the data.
  std::map<ghobject_t, uint64_t> unwritten;
  std::deque<std::pair<uint64_t, ghobject_t>> unwritten_q;
  bool flushing = false;
  uint64_t flushes = 0;
  rt::Watermark tail_moved;  // value = tail_v

  // Checkpoints.
  uint64_t ckpt_seq = 0;
  int ckpt_slot = 0;  // slot holding the newest valid checkpoint
  rt::Mutex ckpt_lock;
  rt::Mutex space_lock;  // commits waiting for log space, in order
  bool ckpt_wanted = false;
  // Idle checkpoints (opts.idle_ckpt_ms): one waiting task at most; it
  // holds `alive`, which the store clears when it closes or goes away.
  bool idle_waiting = false;
  std::shared_ptr<bool> alive = std::make_shared<bool>(true);
  uint64_t checkpoints = 0, replayed = 0;
  uint64_t ckpt_retakes = 0;  // snapshots taken again, in one go, to fit the slot
  uint64_t log_waits = 0, log_wait_us = 0;  // commits that waited for log space

  // How far the log is past the checkpoint trigger, 0..1 (1 at 90% full).
  // The checkpoint runs in background slices; the fuller the log, the more
  // of the reactor it takes, so that under full load it frees log space
  // before commits must wait for it.
  double ckpt_urgency() const {
    double fill = double(head_v - tail_v) / double(sb.log_size);
    double span = std::max(0.9 - opts.ckpt_at, 0.05);
    return std::clamp((fill - opts.ckpt_at) / span, 0.0, 1.0);
  }
  auto ckpt_yield() {
    double u = ckpt_urgency();
    return r.yield_idle(std::chrono::duration_cast<rt::Clock::duration>(rt::Reactor::kIdleMaxWait * (1.0 - u)));
  }
  uint64_t ckpt_slice_bytes() const { return uint64_t(opts.ckpt_slice * (1 + 7 * ckpt_urgency())); }
  uint64_t ckpt_slice_us_now() const { return uint64_t(opts.ckpt_slice_us * (1 + 7 * ckpt_urgency())); }
  uint64_t last_ckpt_bytes = 0, last_ckpt_us = 0;
  bool failed = false;

  // --------------------------------------------------------- index size

  // The index's size as encode_index() writes it, kept in step by apply()
  // and punch(). Exact but for the omap chunks' headers, counted once per
  // key (more than there can be): never less than the real size.
  uint64_t index_bytes = 0;
  // An extent: its offset and encode_extent().
  static uint64_t extent_bytes(const Extent& e) { return 8 + extent_size(e); }
  // What cutting a piece in two adds at most: an extent, and the csum of a
  // block both parts hold and of the one before each.
  static constexpr uint64_t kSplitBytes = 8 + kExtentFixed + 3 * 4;
  static constexpr uint64_t kChunkHdrBytes = 5;    // omap chunk: tag, count
  static constexpr uint64_t kCkptOverhead = 64;    // slot and body headers, tag 4, end tag
  uint64_t index_max() const { return sb.ckpt_size - std::min(sb.ckpt_size, kCkptOverhead); }
  // The last part of it is kept for commits that remove objects or add
  // little: an OSD writes a log entry with every delete, and its maps and PG
  // infos to start at all, so a store full to the brim could not be emptied.
  // Fullness is told against the rest.
  static constexpr uint64_t kSmallGrowth = 16 << 10;
  uint64_t index_soft_max() const { return index_max() - std::min<uint64_t>(index_max() / 16, 64 << 20); }

  static uint64_t attr_bytes(size_t name, size_t value) { return 8 + name + value; }
  static uint64_t omap_bytes(size_t key, size_t value) { return kChunkHdrBytes + 8 + key + value; }
  // An object with nothing in it: tag, name (encode_oid), size,
  // version, and the counts of extents, xattrs and omap header bytes.
  static uint64_t object_bytes(const ghobject_t& g) {
    const hobject_t& o = g.hobj;
    return 1 + (39 + o.get_key().size() + o.oid.name.size() + o.nspace.size()) +
           1 + (g.shard_id != shard_id_t::NO_SHARD ? 1 : 0) + (g.generation != ghobject_t::NO_GEN ? 8 : 0) +
           8 + 8 + 4 + 4 + 4;
  }
  static uint64_t coll_bytes(const coll_t& c) { return 1 + c.encoded_size() + 4; }
  static uint64_t content_bytes(const Onode& on) {
    uint64_t n = on.omap_header.length();
    for (auto& [off, e] : on.extents) n += extent_bytes(e);
    for (auto& [k, v] : on.xattrs) n += attr_bytes(k.size(), v.length());
    for (auto& [k, v] : on.omap) n += omap_bytes(k.size(), v.length());
    return n;
  }
  // The most these ops can add to the index (what they free not counted).
  uint64_t index_growth(const std::vector<RecOp>& recops) const {
    uint64_t n = 0;
    for (auto& op : recops) {
      bool creates = true;
      switch (op.kind) {
        case rWrite: case rWriteInline:
          n += extent_bytes(op.e) + kSplitBytes;  // its own, and the piece it may cut in two
          break;
        case rSetAttr:
          n += attr_bytes(op.name.size(), op.data.length());
          break;
        case rOmapSet:
          for (auto& [k, v] : op.kv) n += omap_bytes(k.size(), v.length());
          break;
        case rOmapHeader:
          n += op.data.length();
          break;
        case rClone:
          n += content_bytes(*op.state);
          break;
        case rCloneRange:
          n += content_bytes(*op.state) + kSplitBytes;
          break;
        case rCollSet:
          if (!colls.count(op.cid)) n += coll_bytes(op.cid);
          creates = false;
          break;
        case rTouch: case rTruncate: case rVersion:
          break;
        default:
          creates = false;
      }
      if (creates && !objects.count(op.oid)) n += object_bytes(op.oid);
    }
    return n;
  }

  // ------------------------------------------------------------ helpers

  uint64_t phys(uint64_t v) const { return sb.log_off + v % sb.log_size; }

  // A write failed: the store stops. Wake every waiter; each sees `failed`.
  void fail_store() {
    failed = true;
    written.advance(UINT64_MAX);
    durable.advance(UINT64_MAX);
    tail_moved.advance(UINT64_MAX);
  }

  rt::Task<int> pwrite_all(const char* buf, size_t len, uint64_t off) {
    long res = co_await r.pwrite(fd, buf, len, base + off);
    co_return res == long(len) ? 0 : (res < 0 ? int(res) : -EIO);
  }
  rt::Task<int> pread_all(char* buf, size_t len, uint64_t off) {
    long res = co_await r.pread(fd, buf, len, base + off);
    co_return res == long(len) ? 0 : (res < 0 ? int(res) : -EIO);
  }

  bool bit(uint64_t b) const { return bitmap[b / 64] >> (b % 64) & 1; }
  // Idempotent: used_blocks counts only bits that change.
  void set_bits(uint64_t b, uint64_t n, bool v) {
    // Classes of the chunks [b, b+n) touches, before the change.
    const uint64_t c0 = b / kChunk, c1 = n ? (b + n - 1) / kChunk + 1 : c0;
    uint8_t before_few[8];
    std::vector<uint8_t> before_many;
    uint8_t* before = before_few;
    if (c1 - c0 > 8) {
      before_many.resize(c1 - c0);
      before = before_many.data();
    }
    for (uint64_t c = c0; c < c1; ++c) before[c - c0] = chunk_cls[c];
    if (!v) {
      no_run_of = no_large_run_of = UINT64_MAX;  // the freed blocks may make a longer run
      cache.drop(sb.data_off + b * kBlock, sb.data_off + (b + n) * kBlock);  // may be rewritten
    }
    for (uint64_t i = b; i < b + n; ++i) {
      uint64_t& w = bitmap[i / 64];
      uint64_t m = 1ull << (i % 64);
      uint64_t c = i / kChunk;
      chunk_dirty[c] = 1;
      if (v && !(w & m)) {
        w |= m;
        ++used_blocks;
        if (chunk_used[c]++ == 0) chunk_cls[c] = alloc_cls;
      } else if (!v && (w & m)) {
        w &= ~m;
        --used_blocks;
        if (--chunk_used[c] == 0) chunk_cls[c] = kFreeChunk;
      }
    }
    if (v) all_free.use(b, n); else all_free.free(b, n);
    for (uint64_t c = c0; c < c1; ++c) {
      const uint64_t lo = std::max(b, c * kChunk), hi = std::min(b + n, (c + 1) * kChunk);
      const uint8_t was = before[c - c0], is = chunk_cls[c];
      if (was == kSmallChunk && is == kSmallChunk) continue;          // never in large_free
      if (was == kSmallChunk) large_free.free(c * kChunk, chunk_size(c));  // emptied: all free
      else if (is == kSmallChunk) large_free.use(c * kChunk, chunk_size(c));  // turned small
      else if (v) large_free.use(lo, hi - lo);
      else large_free.free(lo, hi - lo);
    }
#ifdef FX_CHECK
    fx_check();
#endif
  }
  // From the bitmap and chunk classes (after rebuild_alloc reclassifies).
  void fx_rebuild(FreeExtents* large, FreeExtents* all) const {
    large->clear();
    all->clear();
    for (uint64_t b = 0; b < nblocks;) {
      if (bit(b)) {
        ++b;
        continue;
      }
      uint64_t e = b + 1;
      while (e < nblocks && !bit(e)) ++e;
      all->free(b, e - b);
      for (uint64_t x = b; x < e;) {  // the parts outside small chunks
        uint64_t ce = std::min(e, (x / kChunk + 1) * kChunk);
        if (chunk_cls[x / kChunk] != kSmallChunk) large->free(x, ce - x);
        x = ce;
      }
      b = e;
    }
  }
#ifdef FX_CHECK
  // Debug: the extents equal those rebuilt from the bitmap (sampled).
  void fx_check() {
    static uint64_t calls = 0;
    if (++calls % FX_CHECK) return;
    FreeExtents l, a;
    fx_rebuild(&l, &a);
    if (!(l == large_free) || !(a == all_free)) {
      std::fprintf(stderr, "fx_check: free extents differ from the bitmap\n");
      std::abort();
    }
  }
#endif
  void reset_chunks() {
    chunk_used.assign((nblocks + kChunk - 1) / kChunk, 0);
    chunk_cls.assign(chunk_used.size(), kFreeChunk);
    chunk_free_.assign(chunk_used.size(), ChunkFree());
    chunk_dirty.assign(chunk_used.size(), 1);
    large_free.clear();
    all_free.clear();
    if (nblocks) {
      large_free.free(0, nblocks);
      all_free.free(0, nblocks);
    }
  }
  enum class Area { kAny, kSmall, kNotSmall };
  bool area_ok(uint64_t c, Area a) const {
    switch (a) {
      case Area::kSmall: return chunk_cls[c] == kSmallChunk && chunk_used[c] < kChunk;
      case Area::kNotSmall: return chunk_cls[c] != kSmallChunk;
      default: return true;
    }
  }
  // Free space per chunk: the longest free run in it, and the free runs at
  // its start and end; recomputed when the chunk changed (chunk_dirty).
  // Searches skip chunks that cannot hold a run instead of walking bits.
  struct ChunkFree {
    uint32_t longest = 0, prefix = 0, suffix = 0;
  };
  std::vector<ChunkFree> chunk_free_;
  std::vector<uint8_t> chunk_dirty;
  uint64_t chunk_size(uint64_t c) const { return std::min(kChunk, nblocks - c * kChunk); }
  const ChunkFree& chunk_free(uint64_t c) {
    ChunkFree& f = chunk_free_[c];
    if (!chunk_dirty[c]) return f;
    chunk_dirty[c] = 0;
    const uint64_t base = c * kChunk, sz = chunk_size(c);
    f = ChunkFree();
    if (chunk_used[c] == 0) {
      f.longest = f.prefix = f.suffix = uint32_t(sz);
      return f;
    }
    uint32_t run = 0;
    bool in_prefix = true;
    for (uint64_t i = 0; i < sz;) {
      uint64_t w = bitmap[(base + i) / 64];
      if (i % 64 == 0 && i + 64 <= sz && (w == 0 || w == ~0ull)) {  // whole word
        if (w == 0) {
          run += 64;
        } else {
          if (in_prefix) f.prefix = run;
          in_prefix = false;
          f.longest = std::max(f.longest, run);
          run = 0;
        }
        i += 64;
        continue;
      }
      if (bit(base + i)) {
        if (in_prefix) f.prefix = run;
        in_prefix = false;
        f.longest = std::max(f.longest, run);
        run = 0;
      } else {
        ++run;
      }
      ++i;
    }
    if (in_prefix) f.prefix = run;
    f.longest = std::max(f.longest, run);
    f.suffix = run;
    return f;
  }
  // First run of n free blocks within the area, in chunks from from's up
  // to to's: its first block, or UINT64_MAX. Runs may span chunks (not in
  // the small area: small runs stay within one chunk).
  uint64_t find_run(uint64_t from, uint64_t to, uint64_t n, Area a) {
    to = std::min(to, nblocks);
    if (from >= to) return UINT64_MAX;
    const uint64_t c1 = (to + kChunk - 1) / kChunk;
    uint64_t carry = 0;  // free blocks just before this chunk, in the area
    for (uint64_t c = from / kChunk; c < c1; ++c) {
      if (!area_ok(c, a)) {
        carry = 0;
        continue;
      }
      const ChunkFree& f = chunk_free(c);
      const uint64_t base = c * kChunk, sz = chunk_size(c);
      if (a != Area::kSmall && carry > 0 && carry + f.prefix >= n) return base - carry;
      if (f.longest >= n) {  // in this chunk
        uint64_t run = 0;
        for (uint64_t b = base; b < base + sz;) {
          if (b % 64 == 0 && bitmap[b / 64] == ~0ull) {
            run = 0;
            b += 64;
            continue;
          }
          if (bit(b)) run = 0;
          else if (++run == n) return b + 1 - n;
          ++b;
        }
      }
      if (a == Area::kSmall) continue;
      carry = f.longest == sz ? carry + sz : f.suffix;
    }
    return UINT64_MAX;
  }
  // Next-fit allocation of n contiguous blocks; returns disk offset or 0.
  uint64_t allocate(uint64_t n) {
    if (n == 0 || n > nblocks) return 0;
    if (n <= kSmallMax) {
      if (uint64_t at = allocate_small(n)) return at;
      // No small chunk has room and none is free: anywhere.
      if (uint64_t b = find_run(0, nblocks, n, Area::kAny); b != UINT64_MAX) return take(b, n, kSmallChunk);
      return 0;
    }
    // Best fit outside small chunks (the smallest free extent that holds
    // it, so long runs stay whole for the writes that need them); failing
    // that, best fit anywhere.
    if (uint64_t b = large_free.best_fit(n); b != UINT64_MAX) return take(b, n, kLargeChunk);
    if (n < no_run_of) {
      if (uint64_t b = all_free.best_fit(n); b != UINT64_MAX) return take(b, n, kLargeChunk);
      no_run_of = n;  // until blocks are freed
      ++alloc_full_scans;
    }
    return 0;
  }
  uint64_t take(uint64_t b, uint64_t n, uint8_t cls) {
    alloc_cls = cls;
    set_bits(b, n, true);
    alloc_cls = kLargeChunk;
    return sb.data_off + b * kBlock;
  }
  uint64_t allocate_small(uint64_t n) {
    for (int pass = 0; pass < 2; ++pass) {
      uint64_t b = pass == 0 ? find_run(small_fit, nblocks, n, Area::kSmall)
                             : find_run(0, small_fit + n, n, Area::kSmall);
      if (b != UINT64_MAX) {
        small_fit = b + n == nblocks ? 0 : b + n;
        return take(b, n, kSmallChunk);
      }
    }
    for (uint64_t c = 0; c < chunk_cls.size(); ++c)  // the lowest free chunk
      if (chunk_cls[c] == kFreeChunk && std::min(kChunk, nblocks - c * kChunk) >= n) {
        small_fit = c * kChunk + n;
        return take(c * kChunk, n, kSmallChunk);
      }
    return 0;
  }
  bool in_log(uint64_t alloc) const { return alloc >= sb.log_off && alloc < sb.log_off + sb.log_size; }
  // For a write no single free extent fits: a piece of it, up to n blocks.
  // Its disk offset, and *got blocks; 0 if the store has no free block. The
  // longest extent outside small chunks if it gives a long piece (kPiece
  // blocks, or all of n), else the longest anywhere: the fewest pieces.
  uint64_t allocate_some(uint64_t n, uint64_t* got) {
    *got = 0;
    if (n == 0 || used_blocks >= nblocks) return 0;
    auto [b, len] = large_free.longest();
    if (len < std::min(n, kPiece)) {
      auto [ab, alen] = all_free.longest();
      if (alen > len) std::tie(b, len) = std::make_pair(ab, alen);
    }
    if (len == 0) return 0;
    len = std::min(n, len);
    *got = len;
    return take(b, len, kLargeChunk);
  }

  void mark_used(const Extent& e) {
    if (in_log(e.alloc)) {
      ++log_refs[e.alloc];
      return;
    }
    auto [it, inserted] = alloc_refs.try_emplace(e.alloc, 0);
    if (inserted) {
      alloc_cls = e.alloc_blocks <= kSmallMax ? kSmallChunk : kLargeChunk;
      set_bits((e.alloc - sb.data_off) / kBlock, e.alloc_blocks, true);
      alloc_cls = kLargeChunk;
    }
    ++it->second;
  }
  void unref(const Extent& e, uint64_t lsn) {
    if (in_log(e.alloc)) {  // the log space is freed by checkpoints
      auto it = log_refs.find(e.alloc);
      if (it != log_refs.end() && --it->second == 0) log_refs.erase(it);
      return;
    }
    auto it = alloc_refs.find(e.alloc);
    if (it == alloc_refs.end()) return;
    if (--it->second == 0) {
      alloc_refs.erase(it);
      pending_free.emplace(lsn, std::make_pair(e.alloc, e.alloc_blocks));
      pending_free_blocks += e.alloc_blocks;
    }
  }
  void rebuild_alloc() {
    std::fill(bitmap.begin(), bitmap.end(), 0);
    reset_chunks();
    no_run_of = no_large_run_of = UINT64_MAX;
    used_blocks = 0;
    alloc_refs.clear();
    log_refs.clear();
    pending_free.clear();
    pending_free_blocks = 0;
    for (auto& [oid, on] : objects)
      for (auto& [off, e] : on.extents) mark_used(e);
    // A chunk's class is what most of its blocks hold (small writes
    // scattered over a store, from before areas, do not make every chunk
    // small).
    std::vector<uint32_t> small(chunk_cls.size(), 0);
    std::unordered_set<uint64_t> seen;  // an allocation counts once (clones share them)
    for (auto& [oid, on] : objects)
      for (auto& [off, e] : on.extents)
        if (!in_log(e.alloc) && e.alloc_blocks <= kSmallMax && seen.insert(e.alloc).second)
          small[(e.alloc - sb.data_off) / kBlock / kChunk] += e.alloc_blocks;
    for (size_t c = 0; c < chunk_cls.size(); ++c)
      if (chunk_used[c]) chunk_cls[c] = small[c] * 2 > chunk_used[c] ? kSmallChunk : kLargeChunk;
    fx_rebuild(&large_free, &all_free);
  }
  void release_frees() {
    if (active_reads > 0) return;  // a read may still use a freed block
    while (!pending_free.empty() && pending_free.begin()->first < released_upto) {
      auto [off, n] = pending_free.begin()->second;
      set_bits((off - sb.data_off) / kBlock, n, false);
      pending_free_blocks -= n;
      pending_free.erase(pending_free.begin());
    }
  }

  // Remove [lo, hi) from an object's extent map (splitting pieces).
  void punch(Onode& on, uint64_t lo, uint64_t hi, uint64_t lsn) {
    if (lo >= hi) return;
    auto it = on.extents.lower_bound(lo);
    if (it != on.extents.begin()) {
      auto prev = std::prev(it);
      if (prev->first + prev->second.len > lo) it = prev;
    }
    std::vector<std::pair<uint64_t, Extent>> keep;
    while (it != on.extents.end() && it->first < hi) {
      uint64_t s = it->first, e = s + it->second.len;
      Extent x = it->second;
      index_bytes -= extent_bytes(x);
      it = on.extents.erase(it);
      if (s < lo) {  // left remainder
        Extent l = x;
        l.len = lo - s;
        keep.emplace_back(s, l);
        mark_used(l);
      }
      if (e > hi) {  // right remainder
        Extent rr = x;
        rr.skip = x.skip + (hi - s);
        rr.len = e - hi;
        keep.emplace_back(hi, rr);
        mark_used(rr);
      }
      unref(x, lsn);
    }
    for (auto& [o, x] : keep)
      if (on.extents.emplace(o, x).second) index_bytes += extent_bytes(x);
  }

  static void decode_op(ceph::bufferlist::const_iterator& p, RecOp& op, bool ghobj) {
    using ceph::decode;
    decode(op.kind, p);
    if (op.kind == rCollSet || op.kind == rCollRm) {
      op.cid.decode(p);
      if (op.kind == rCollSet) decode(op.bits, p);
      return;
    }
    decode_oid(op.oid, p, ghobj);
    switch (op.kind) {
      case rTouch: case rRemove: case rRmAttrs: case rOmapClear:
        break;
      case rWrite: case rWriteInline:
        decode(op.off, p);
        decode_extent(op.e, p);
        break;
      case rTruncate: case rVersion:
        decode(op.off, p);
        break;
      case rSetAttr:
        decode(op.name, p);
        decode(op.data, p);
        break;
      case rRmAttr:
        decode(op.name, p);
        break;
      case rOmapSet:
        decode(op.kv, p);
        break;
      case rOmapRm: {
        std::set<std::string> keys;
        decode(keys, p);
        for (auto& k : keys) op.kv.emplace(k, ceph::bufferlist());
        break;
      }
      case rOmapRmRange:
        decode(op.name, p);
        decode(op.name2, p);
        break;
      case rOmapHeader:
        decode(op.data, p);
        break;
      case rCloneRange: {
        decode(op.off, p);
        auto st = std::make_shared<Onode>();
        decode(st->size, p);
        uint32_t n;
        decode(n, p);
        CsumShare share;
        while (n--) {
          uint64_t off;
          decode(off, p);
          decode_extent(st->extents[off], p, &share);
        }
        op.state = std::move(st);
        break;
      }
      case rClone: {
        auto st = std::make_shared<Onode>();
        decode(st->size, p);
        decode(st->version, p);
        uint32_t n;
        decode(n, p);
        CsumShare share;
        while (n--) {
          uint64_t off;
          decode(off, p);
          decode_extent(st->extents[off], p, &share);
        }
        decode(st->xattrs, p);
        decode(st->omap, p);
        decode(st->omap_header, p);
        op.state = std::move(st);
        break;
      }
      default:
        throw ceph::buffer::malformed_input("unknown record op");
    }
  }

  // Apply one recorded op to the index (live and replay share this).
  // apply()'s last object: a transaction's ops mostly hit one object in a
  // row (data, attrs, version; then the PG meta object's omap), and an
  // index lookup compares ghobject_ts all the way down the tree. Only
  // apply() erases objects, and it drops the cache first.
  std::map<ghobject_t, Onode>::iterator apply_last = objects.end();
  Onode& get_onode(const ghobject_t& oid) {
    if (apply_last == objects.end() || !(apply_last->first == oid)) {
      bool created;
      std::tie(apply_last, created) = objects.try_emplace(oid);
      if (created) index_bytes += object_bytes(oid);
    }
    return apply_last->second;
  }
  Onode* find_onode(const ghobject_t& oid) {
    if (apply_last != objects.end() && apply_last->first == oid) return &apply_last->second;
    auto it = objects.find(oid);
    if (it == objects.end()) return nullptr;
    apply_last = it;
    return &it->second;
  }

  void apply(ceph::bufferlist::const_iterator& p, uint64_t lsn, bool ghobj) {
    RecOp op;
    decode_op(p, op, ghobj);
    apply(op, lsn);
  }
  // A value kept in the index: its own exact-size buffer when it shares a
  // much larger one (a received message, a whole record), so it does not
  // pin that buffer for as long as the key lives.
  static void own(ceph::bufferlist& v) {
    if (v.length() == 0) return;
    if (v.get_num_buffers() == 1 && v.front().raw_length() <= v.length() + 64) return;
    v.rebuild();
  }
  void apply(RecOp& op, uint64_t lsn) {
    auto& oid = op.oid;
    switch (op.kind) {
      case rCollSet:
        if (colls.insert_or_assign(op.cid, op.bits).second) index_bytes += coll_bytes(op.cid);
        break;
      case rCollRm:
        if (colls.erase(op.cid)) index_bytes -= coll_bytes(op.cid);
        break;
      case rTouch:
        get_onode(oid);
        break;
      case rWriteInline:
        op.e.alloc += inline_base;
        [[fallthrough]];
      case rWrite: {
        auto& on = get_onode(oid);
        punch(on, op.off, op.off + op.e.len, lsn);
        mark_used(op.e);
        if (on.extents.emplace(op.off, op.e).second) index_bytes += extent_bytes(op.e);
        on.size = std::max(on.size, op.off + op.e.len);
        break;
      }
      case rTruncate: {
        auto& on = get_onode(oid);
        if (op.off < on.size) punch(on, op.off, on.size, lsn);
        on.size = op.off;
        break;
      }
      case rRemove: {
        if (Onode* on = find_onode(oid)) {
          punch(*on, 0, UINT64_MAX, lsn);
          index_bytes -= object_bytes(oid) + content_bytes(*on);
          objects.erase(std::exchange(apply_last, objects.end()));
        }
        break;
      }
      case rSetAttr: {
        own(op.data);
        auto [it, added] = get_onode(oid).xattrs.try_emplace(op.name);
        if (!added) index_bytes -= attr_bytes(op.name.size(), it->second.length());
        index_bytes += attr_bytes(op.name.size(), op.data.length());
        it->second = std::move(op.data);
        break;
      }
      case rRmAttr:
        if (Onode* on = find_onode(oid))
          if (auto it = on->xattrs.find(op.name); it != on->xattrs.end()) {
            index_bytes -= attr_bytes(op.name.size(), it->second.length());
            on->xattrs.erase(it);
          }
        break;
      case rRmAttrs:
        if (Onode* on = find_onode(oid)) {
          for (auto& [k, v] : on->xattrs) index_bytes -= attr_bytes(k.size(), v.length());
          on->xattrs.clear();
        }
        break;
      case rVersion:
        get_onode(oid).version = op.off;
        break;
      case rOmapSet: {
        auto& om = get_onode(oid).omap;
        for (auto& [k, v] : op.kv) {
          own(v);
          auto [it, added] = om.try_emplace(k);
          if (!added) index_bytes -= omap_bytes(k.size(), it->second.length());
          index_bytes += omap_bytes(k.size(), v.length());
          it->second = std::move(v);
        }
        break;
      }
      case rOmapRm:
        if (Onode* on = find_onode(oid))
          for (auto& [k, v] : op.kv)
            if (auto it = on->omap.find(k); it != on->omap.end()) {
              index_bytes -= omap_bytes(k.size(), it->second.length());
              on->omap.erase(it);
            }
        break;
      case rOmapRmRange:
        // first > last is an empty range, as in RocksDB. Clients can send
        // one, and the iterators below would then run off the map.
        if (op.name >= op.name2) break;
        if (Onode* on = find_onode(oid)) {
          auto& om = on->omap;
          auto first = om.lower_bound(op.name), last = om.lower_bound(op.name2);
          for (auto it = first; it != last; ++it)
            index_bytes -= omap_bytes(it->first.size(), it->second.length());
          om.erase(first, last);
        }
        break;
      case rOmapClear:
        if (Onode* on = find_onode(oid)) {
          for (auto& [k, v] : on->omap) index_bytes -= omap_bytes(k.size(), v.length());
          index_bytes -= on->omap_header.length();
          on->omap.clear();
          on->omap_header.clear();
        }
        break;
      case rOmapHeader: {
        own(op.data);
        auto& on = get_onode(oid);
        index_bytes += uint64_t(op.data.length()) - on.omap_header.length();
        on.omap_header = std::move(op.data);
        break;
      }
      case rClone: {
        auto& on = get_onode(oid);
        punch(on, 0, UINT64_MAX, lsn);
        index_bytes += content_bytes(*op.state) - content_bytes(on);
        on = *op.state;
        for (auto& [off, e] : on.extents) mark_used(e);
        break;
      }
      case rCloneRange: {
        auto& on = get_onode(oid);
        punch(on, op.off, op.off + op.state->size, lsn);
        for (auto& [off, e] : op.state->extents) {
          mark_used(e);
          if (on.extents.emplace(off, e).second) index_bytes += extent_bytes(e);
        }
        on.size = std::max(on.size, op.off + op.state->size);
        break;
      }
    }
  }

  // [lo, hi) out of an object's extent map, for a state that is no part of
  // the index (no references taken or dropped): punch() without accounting.
  static void punch_state(Onode& on, uint64_t lo, uint64_t hi) {
    if (lo >= hi) return;
    auto it = on.extents.lower_bound(lo);
    if (it != on.extents.begin()) {
      auto prev = std::prev(it);
      if (prev->first + prev->second.len > lo) it = prev;
    }
    std::vector<std::pair<uint64_t, Extent>> keep;
    while (it != on.extents.end() && it->first < hi) {
      uint64_t s = it->first, e = s + it->second.len;
      Extent x = it->second;
      it = on.extents.erase(it);
      if (s < lo) {
        Extent l = x;
        l.len = lo - s;
        keep.emplace_back(s, l);
      }
      if (e > hi) {
        Extent rr = x;
        rr.skip = x.skip + (hi - s);
        rr.len = e - hi;
        keep.emplace_back(hi, rr);
      }
    }
    for (auto& [o, x] : keep) on.extents.emplace(o, x);
  }
  // What a recorded op does to one object's state (none: no object), as
  // apply() does it to the index. commit() uses it to know an object as the
  // transaction's earlier ops leave it.
  static void apply_state(std::optional<Onode>& st, const RecOp& op) {
    auto on = [&]() -> Onode& {
      if (!st) st.emplace();
      return *st;
    };
    switch (op.kind) {
      case rTouch:
        on();
        break;
      case rWrite: case rWriteInline: {
        auto& o = on();
        punch_state(o, op.off, op.off + op.e.len);
        o.extents.emplace(op.off, op.e);
        o.size = std::max(o.size, op.off + op.e.len);
        break;
      }
      case rTruncate: {
        auto& o = on();
        if (op.off < o.size) punch_state(o, op.off, o.size);
        o.size = op.off;
        break;
      }
      case rRemove:
        st.reset();
        break;
      case rSetAttr:
        on().xattrs[op.name] = op.data;
        break;
      case rRmAttr:
        if (st) st->xattrs.erase(op.name);
        break;
      case rRmAttrs:
        if (st) st->xattrs.clear();
        break;
      case rVersion:
        on().version = op.off;
        break;
      case rOmapSet:
        for (auto& [k, v] : op.kv) on().omap[k] = v;
        break;
      case rOmapRm:
        if (st)
          for (auto& [k, v] : op.kv) st->omap.erase(k);
        break;
      case rOmapRmRange:
        if (st && op.name < op.name2)  // else empty, as in apply()
          st->omap.erase(st->omap.lower_bound(op.name), st->omap.lower_bound(op.name2));
        break;
      case rOmapClear:
        if (st) {
          st->omap.clear();
          st->omap_header.clear();
        }
        break;
      case rOmapHeader:
        on().omap_header = op.data;
        break;
      case rClone:
        st = *op.state;
        break;
      case rCloneRange: {
        auto& o = on();
        punch_state(o, op.off, op.off + op.state->size);
        for (auto& [off, e] : op.state->extents) o.extents.emplace(off, e);
        o.size = std::max(o.size, op.off + op.state->size);
        break;
      }
    }
  }

  void complete(uint64_t lsn) {
    completed[lsn] = true;
    uint64_t v = written.value();
    while (completed.count(v)) {
      completed.erase(v);
      ++v;
    }
    written.advance(v);
    while (!unwritten_q.empty() && unwritten_q.front().first < v) {
      auto it = unwritten.find(unwritten_q.front().second);
      if (it != unwritten.end() && it->second == unwritten_q.front().first) unwritten.erase(it);
      unwritten_q.pop_front();
    }
    if (opts.durability != Durability::kFlush) {
      durable.advance(v);
    } else if (!flushing && durable.value() < written.value()) {
      flushing = true;
      rt::spawn(flusher());
    }
  }

  // Flush mode: group commit. One fdatasync covers every record and data
  // write completed before it started; commits completing meanwhile are
  // covered by the next round.
  rt::Task<void> flusher() {
    while (durable.value() < written.value()) {
      uint64_t target = written.value();
      if (co_await device_flush() < 0) {
        fail_store();
        break;
      }
      ++flushes;
      durable.advance(target);
    }
    flushing = false;
  }
  rt::Task<int> device_flush() {
    long res = co_await r.fdatasync(fd);
    if (res == -EINVAL || res == -EOPNOTSUPP) res = ::fdatasync(fd) < 0 ? -errno : 0;  // no aio fsync
    co_return int(res);
  }

  // ---------------------------------------------------------- checkpoint

  // Fuzzy checkpoint index (format 3). The index is encoded in slices with
  // the reactor running in between, so commits go on and change it: each
  // object (and each omap chunk) is captured at some moment after the
  // checkpoint started. Replay re-applies every record from that start, and
  // every record sets state (a range's extents, a size, an attr, omap keys)
  // rather than changing it relatively, so re-applying records whose
  // effect, or a later state, the snapshot already holds ends in the same
  // index. checkpoint() writes the snapshot only once every record it can
  // hold is durable.
  // Stream: [u8 tag]... 1 = object (oid, size, version, extents, xattrs,
  // omap header), 2 = omap chunk of the last object (u32 n, pairs), 3 = a
  // collection (coll_t, bits), 4 = the store keeps collections, 0 = end.
  // A bufferlist value, encoded as encode(bufferlist) does (u32 length,
  // bytes) but copied: the index then holds a few large buffers rather than
  // a reference to every value, and frees in microseconds.
  static void encode_copy(const ceph::bufferlist& v, ceph::bufferlist& out) {
    ceph::encode((uint32_t)v.length(), out);
    for (const auto& b : v.buffers()) out.append(b.c_str(), b.length());
  }
  // With `yield` false the reactor does not run in between: the index as it
  // is at one moment.
  rt::Task<ceph::bufferlist> encode_index(bool yield = true) {
    using ceph::encode;
    ceph::bufferlist bl;
    size_t mark = 0;
    auto t0 = std::chrono::steady_clock::now();
    auto pause = [&]() -> bool {
      if (!yield) return false;
      bool due = bl.length() - mark >= ckpt_slice_bytes() ||
                 std::chrono::steady_clock::now() - t0 >= std::chrono::microseconds(ckpt_slice_us_now());
      if (!due) return false;
      mark = bl.length();
      return true;
    };
    // The collections first (few, and no yield among them): tag 4 says the
    // store keeps them, tag 3 is one collection and its bits.
    if (colls_tracked) encode(uint8_t(4), bl);
    for (auto& [cid, bits] : colls) {
      encode(uint8_t(3), bl);
      cid.encode(bl);
      encode(bits, bl);
    }
    // Iterators stay valid while we do not yield; after a yield they are
    // found again by key (the object, or omap key, may have gone).
    auto it = objects.begin();
    while (it != objects.end()) {
      const Onode& on = it->second;
      encode(uint8_t(1), bl);
      encode_oid(it->first, bl);
      encode(on.size, bl);
      encode(on.version, bl);
      encode((uint32_t)on.extents.size(), bl);
      for (auto& [off, e] : on.extents) {
        encode(off, bl);
        encode_extent(e, bl);
      }
      encode((uint32_t)on.xattrs.size(), bl);
      for (auto& [k, v] : on.xattrs) {
        encode(k, bl);
        encode_copy(v, bl);
      }
      encode_copy(on.omap_header, bl);
      // The omap in chunks.
      const auto* om = &it->second.omap;
      auto k = om->begin();
      bool gone = false;
      while (k != om->end()) {
        ceph::bufferlist chunk;
        uint32_t n = 0;
        for (; k != om->end() && (n == 0 || chunk.length() < opts.ckpt_slice); ++k, ++n) {
          encode(k->first, chunk);
          encode_copy(k->second, chunk);
        }
        encode(uint8_t(2), bl);
        encode(n, bl);
        bl.claim_append(chunk);
        if (k != om->end() && pause()) {
          ghobject_t oid = it->first;
          std::string key = std::prev(k)->first;
          co_await ckpt_yield();
          t0 = std::chrono::steady_clock::now();
          it = objects.find(oid);
          if (it == objects.end()) {  // removed meanwhile: go on after it
            it = objects.upper_bound(oid);
            gone = true;
            break;
          }
          om = &it->second.omap;
          k = om->upper_bound(key);
        }
      }
      if (gone) continue;
      if (pause()) {
        ghobject_t oid = it->first;
        co_await ckpt_yield();
        t0 = std::chrono::steady_clock::now();
        it = objects.upper_bound(oid);
        continue;
      }
      ++it;
    }
    encode(uint8_t(0), bl);
    co_return bl;
  }
  void decode_index_stream(ceph::bufferlist::const_iterator& p, bool ghobj) {
    using ceph::decode;
    Onode* cur = nullptr;
    for (;;) {
      uint8_t tag;
      decode(tag, p);
      if (tag == 0) break;
      if (tag == 1) {
        ghobject_t oid;
        decode_oid(oid, p, ghobj);
        Onode on;
        decode(on.size, p);
        decode(on.version, p);
        uint32_t ne;
        decode(ne, p);
        CsumShare share;
        for (uint32_t j = 0; j < ne; ++j) {
          uint64_t off;
          decode(off, p);
          Extent e;
          decode_extent(e, p, &share);
          on.extents.emplace(off, e);
        }
        uint32_t nx;
        decode(nx, p);
        for (uint32_t j = 0; j < nx; ++j) {
          std::string k;
          ceph::bufferlist v;
          decode(k, p);
          decode(v, p);
          on.xattrs[k] = std::move(v);
        }
        decode(on.omap_header, p);
        cur = &objects.insert_or_assign(std::move(oid), std::move(on)).first->second;
      } else if (tag == 3) {
        coll_t cid;
        int bits;
        cid.decode(p);
        decode(bits, p);
        colls[cid] = bits;
      } else if (tag == 4) {
        colls_tracked = true;
      } else if (tag == 2 && cur) {
        uint32_t n;
        decode(n, p);
        for (uint32_t j = 0; j < n; ++j) {
          std::string k;
          ceph::bufferlist v;
          decode(k, p);
          decode(v, p);
          cur->omap.emplace_hint(cur->omap.end(), std::move(k), std::move(v));
        }
      } else {
        throw ceph::buffer::malformed_input("bad checkpoint stream tag");
      }
    }
  }
  void decode_index(ceph::bufferlist::const_iterator& p, bool with_omap) {
    using ceph::decode;
    uint64_t n;
    decode(n, p);
    for (uint64_t i = 0; i < n; ++i) {
      ghobject_t oid;
      decode_oid(oid, p, false);
      Onode on;
      decode(on.size, p);
      decode(on.version, p);
      uint32_t ne;
      decode(ne, p);
      for (uint32_t j = 0; j < ne; ++j) {
        uint64_t off;
        decode(off, p);
        Extent e;
        decode_extent(e, p);
        on.extents.emplace(off, e);
      }
      uint32_t nx;
      decode(nx, p);
      for (uint32_t j = 0; j < nx; ++j) {
        std::string k;
        ceph::bufferlist v;
        decode(k, p);
        decode(v, p);
        on.xattrs[k] = std::move(v);
      }
      if (with_omap) {
        uint32_t no;
        decode(no, p);
        for (uint32_t j = 0; j < no; ++j) {
          std::string k;
          ceph::bufferlist v;
          decode(k, p);
          decode(v, p);
          on.omap.emplace_hint(on.omap.end(), std::move(k), std::move(v));
        }
        decode(on.omap_header, p);
      }
      objects.emplace(std::move(oid), std::move(on));
    }
  }

  // Slot content: [u32 len][u32 crc][body], body = header fields + index.
  // Checksummed, copied and written a piece at a time (opts.ckpt_piece,
  // paced to opts.ckpt_write_mbps) with the reactor running in between: no
  // buffer the size of the checkpoint, and client I/O does not queue
  // behind a long write. The first piece, holding len and crc, is written
  // last: until it is, the slot does not verify and mount uses the other.
  rt::Task<int> write_checkpoint(int slot, uint64_t seq, uint64_t lsn, uint64_t tail,
                                 ceph::bufferlist index) {
    using ceph::encode;
    ceph::bufferlist body;
    encode(kCkptMagic, body);
    encode(sb.store_id, body);
    encode(seq, body);
    encode(gen, body);
    encode(lsn, body);
    encode(tail, body);
    body.claim_append(index);
    uint64_t total = 8 + body.length();
    if (total > sb.ckpt_size) co_return -ENOSPC;
    const size_t piece_size = std::max<size_t>(kBlock, rt::align_up(opts.ckpt_piece));
    rt::AlignedBuf first(piece_size), cur(piece_size);
    uint64_t base = sb.ckpt_off[slot];
    auto put = [this, base, piece_size](const char* buf, size_t n, uint64_t piece) -> rt::Task<int> {
      auto t0 = rt::Clock::now();
      int rc = co_await pwrite_all(buf, n, base + piece * piece_size);
      // Paced, less so the fuller the log (up to 4x the rate).
      if (rc == 0 && opts.ckpt_write_mbps) {
        double mbps = opts.ckpt_write_mbps * (1 + 3 * ckpt_urgency());
        co_await r.sleep_until(t0 + std::chrono::nanoseconds(uint64_t(n * 1000 / mbps)));
      }
      co_return rc;
    };
    uint32_t c = -1;
    uint64_t pos = 8;  // next byte of the slot
    size_t since = 0;
    for (const auto& bp : body.buffers()) {
      const char* d = bp.c_str();
      size_t n = bp.length();
      while (n > 0) {
        uint64_t piece = pos / piece_size;
        size_t in = pos % piece_size;
        size_t k = std::min<size_t>({n, piece_size - in, opts.ckpt_slice});
        c = ceph_crc32c(c, reinterpret_cast<const unsigned char*>(d), k);
        std::memcpy((piece == 0 ? first : cur).data() + in, d, k);
        pos += k;
        d += k;
        n -= k;
        if (piece > 0 && pos % piece_size == 0) {  // a full piece after the first
          if (int rc = co_await put(cur.data(), piece_size, piece); rc < 0) co_return rc;
          since = 0;
        } else if ((since += k) >= ckpt_slice_bytes()) {
          since = 0;
          co_await ckpt_yield();
        }
      }
    }
    if (uint64_t piece = pos / piece_size; piece > 0 && pos % piece_size != 0)
      if (int rc = co_await put(cur.data(), rt::align_up(pos % piece_size), piece); rc < 0)
        co_return rc;
    uint32_t len = body.length();
    std::memcpy(first.data(), &len, 4);
    std::memcpy(first.data() + 4, &c, 4);
    co_return co_await put(first.data(), pos < piece_size ? rt::align_up(pos) : piece_size, 0);
  }

  struct CkptHead {
    bool valid = false;
    int format = 4;  // 1: no omap, 2: whole index at once, 3: stream, 4: 3 with ghobject_t, 5 and 6: with csums
    uint64_t seq = 0, gen = 0, lsn = 0, tail = 0;
    ceph::bufferlist index;
  };
  rt::Task<CkptHead> read_checkpoint(int slot) {
    CkptHead h;
    rt::AlignedBuf first(kBlock);
    if (co_await pread_all(first.data(), kBlock, sb.ckpt_off[slot]) < 0) co_return h;
    uint32_t len, c;
    std::memcpy(&len, first.data(), 4);
    std::memcpy(&c, first.data() + 4, 4);
    if (len == 0 || 8 + uint64_t(len) > sb.ckpt_size) co_return h;
    rt::AlignedBuf all(rt::align_up(8 + uint64_t(len)));
    // In pieces: one read returns a little less than 2 GiB at most.
    constexpr size_t kPieceMax = 64 << 20;
    for (size_t at = 0; at < all.size(); at += kPieceMax)
      if (co_await pread_all(all.data() + at, std::min(kPieceMax, all.size() - at),
                             sb.ckpt_off[slot] + at) < 0)
        co_return h;
    if (crc(all.data() + 8, len) != c) co_return h;
    ceph::bufferlist body;
    body.append(all.data() + 8, len);
    try {
      using ceph::decode;
      auto p = body.cbegin();
      uint64_t magic, id;
      decode(magic, p);
      decode(id, p);
      if ((magic != kCkptMagic && magic != kCkptMagic5 && magic != kCkptMagic4 && magic != kCkptMagic3 && magic != kCkptMagic2 &&
           magic != kCkptMagic1) ||
          id != sb.store_id)
        co_return h;
      h.format = magic == kCkptMagic    ? 6
                 : magic == kCkptMagic5 ? 5
                 : magic == kCkptMagic4 ? 4
                 : magic == kCkptMagic3 ? 3
                 : magic == kCkptMagic2 ? 2
                                        : 1;
      decode(h.seq, p);
      decode(h.gen, p);
      decode(h.lsn, p);
      decode(h.tail, p);
      p.copy(p.get_remaining(), h.index);
      h.valid = true;
    } catch (const ceph::buffer::error&) {
    }
    co_return h;
  }

  // Before a checkpoint frees log space: the inline data still in it moves
  // to the data region (read it back, write it to new blocks, point the
  // index there). Data written over since needs no move: only what the
  // index still references is in log_refs.
  // What to move: the inline data the index references now (taken with
  // the checkpoint's log position, so all of it is in records before the
  // new tail). Later records' data stays in the log until the next one.
  std::vector<std::pair<uint64_t, uint32_t>> inline_to_move() const {
    if (log_refs.empty()) return {};
    std::map<uint64_t, uint32_t> blocks;  // log offset -> blocks
    for (auto& [oid, on] : objects)
      for (auto& [off, e] : on.extents)
        if (in_log(e.alloc)) blocks.emplace(e.alloc, e.alloc_blocks);
    return {blocks.begin(), blocks.end()};
  }
  rt::Task<int> relocate_inline(std::vector<std::pair<uint64_t, uint32_t>> todo) {
    if (todo.empty()) co_return 0;
    std::map<uint64_t, std::pair<uint64_t, uint32_t>> moved;  // log offset -> data offset, blocks
    int err = 0;
    for (size_t i = 0; i < todo.size() && !err;) {
      size_t n = std::min<size_t>(64, todo.size() - i);
      rt::WaitGroup wg;
      wg.add(int(n));
      for (size_t j = 0; j < n; ++j) {
        auto [from, nb] = todo[i + j];
        uint64_t to = allocate(nb);
        if (!to) {
          err = -ENOSPC;
          wg.done();
          continue;
        }
        moved[from] = {to, nb};
        rt::spawn([](Impl* s, uint64_t from, uint64_t to, uint32_t nb, rt::WaitGroup* g,
                     int* e) -> rt::Task<void> {
          rt::AlignedBuf b(uint64_t(nb) * kBlock, rt::AlignedBuf::Uninit{});
          int rc = co_await s->pread_all(b.data(), b.size(), from);
          if (rc == 0) rc = co_await s->pwrite_all(b.data(), b.size(), to);
          if (rc < 0) *e = rc;
          g->done();
        }(this, from, to, nb, &wg, &err));
      }
      co_await wg.wait();
      i += n;
    }
    // Point every piece (including pieces split or cloned meanwhile) at
    // its new place, in one go.
    {
      auto l = lock_index();
      for (auto& [oid, on] : objects)
        for (auto& [off, e] : on.extents) {
          if (!in_log(e.alloc)) continue;
          auto it = moved.find(e.alloc);
          if (it == moved.end()) continue;
          if (err) continue;
          unref(e, 0);
          e.alloc = it->second.first;
          mark_used(e);
        }
    }
    // Blocks nobody points at any more (written over while moving), or
    // all of them after a failure.
    for (auto& [from, to] : moved)
      if (!alloc_refs.count(to.first)) set_bits((to.first - sb.data_off) / kBlock, to.second, false);
    if (err == 0 && opts.durability == Durability::kFlush) err = co_await device_flush();
    co_return err;
  }

  rt::Task<void> checkpoint() {
    co_await ckpt_lock.lock();
    ckpt_wanted = false;
    uint64_t lsn = next_lsn, tail = head_v;
    auto t0 = std::chrono::steady_clock::now();
    auto todo = inline_to_move();
    co_await durable.wait_for(lsn);  // the inline data to move is on disk
    if (int r = co_await relocate_inline(std::move(todo)); r < 0 || failed) {
      if (r < 0) fail_store();  // cannot free log space; commits will fail
      ckpt_lock.unlock();
      co_return;
    }
    ceph::bufferlist index = co_await encode_index();
    // The index fits its slot (commit() sees to it), but a fuzzy snapshot can
    // hold more than the index ever did: an object captured and then removed,
    // and one made since in the room it left. Then take it in one go, which
    // holds up commits meanwhile, but only on a store that is nearly full.
    if (index.length() > index_max()) {
      index.clear();
      index = co_await encode_index(false);
      ++ckpt_retakes;
    }
    uint64_t bytes = index.length();
    co_await durable.wait_for(next_lsn);  // every record the snapshot may hold
    if (failed) {
      ckpt_lock.unlock();
      co_return;
    }
    int slot = 1 - ckpt_slot;
    int rc = co_await write_checkpoint(slot, ckpt_seq + 1, lsn, tail, std::move(index));
    if (rc == 0 && opts.durability == Durability::kFlush) rc = co_await device_flush();
    if (rc < 0) {
      fail_store();  // cannot free log space; commits will fail
      ckpt_lock.unlock();
      co_return;
    }
    ++ckpt_seq;
    ckpt_slot = slot;
    tail_v = tail;
    ++checkpoints;
    last_ckpt_bytes = bytes;
    last_ckpt_us = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - t0).count();
    released_upto = lsn;
    release_frees();
    tail_moved.advance(tail_v);
    ckpt_lock.unlock();
  }

  void maybe_checkpoint() {
    if (ckpt_wanted || ckpt_lock.locked()) return;
    // When the log fills, or when much freed space waits for a checkpoint
    // (large objects deleted or overwritten take little log space).
    bool log_full = double(head_v - tail_v) >= opts.ckpt_at * double(sb.log_size);
    bool frees = pending_free_blocks >= nblocks / 8 ||
                 (pending_free_blocks > 0 && pending_free_blocks >= nblocks - used_blocks);
    if (!log_full && !frees) {
      if (opts.idle_ckpt_ms && !idle_waiting && frees_await_checkpoint()) {
        idle_waiting = true;
        rt::spawn(idle_checkpoint(this, alive));
      }
      return;
    }
    ckpt_wanted = true;
    rt::spawn(checkpoint());
  }

  // Freed space that only a checkpoint can release (not just a running read).
  bool frees_await_checkpoint() const {
    return !pending_free.empty() && std::prev(pending_free.end())->first >= released_upto;
  }

  // Waits for a spell of opts.idle_ckpt_ms with no commit, then checkpoints
  // if freed space still waits for one. Wakes in short steps, so a store
  // closed or dropped meanwhile is noticed (through `alive`, as the Impl
  // may be gone) without holding up its close.
  static rt::Task<void> idle_checkpoint(Impl* s, std::shared_ptr<bool> alive) {
    using namespace std::chrono;
    auto& r = rt::Reactor::current();
    auto quiet = milliseconds(s->opts.idle_ckpt_ms);
    auto step = std::min<rt::Clock::duration>(quiet, milliseconds(20));
    uint64_t lsn = s->next_lsn;
    auto since = rt::Clock::now();
    for (;;) {
      co_await r.sleep_for(step);
      if (!*alive) co_return;
      if (s->failed || !s->frees_await_checkpoint()) break;
      if (s->next_lsn != lsn) {  // a commit: start the quiet spell again
        lsn = s->next_lsn;
        since = rt::Clock::now();
        continue;
      }
      if (rt::Clock::now() - since < quiet) continue;
      if (s->ckpt_wanted || s->ckpt_lock.locked()) {  // one is on its way
        since = rt::Clock::now();
        continue;
      }
      s->ckpt_wanted = true;
      co_await s->checkpoint();
      if (!*alive) co_return;
      lsn = s->next_lsn;
      since = rt::Clock::now();
    }
    s->idle_waiting = false;
  }

  // -------------------------------------------------------------- replay

  // Returns false at the end of the valid log.
  rt::Task<bool> replay_one() {
    rt::AlignedBuf first(kBlock);
    if (co_await pread_all(first.data(), kBlock, phys(head_v)) < 0) co_return false;
    RecHdr h;
    std::memcpy(&h, first.data(), sizeof h);
    if (h.magic != kRecMagic || h.store_id != sb.store_id || h.gen != gen ||
        h.lsn != next_lsn || h.vpos != head_v)
      co_return false;
    if (crc(reinterpret_cast<const char*>(&h), offsetof(RecHdr, hdr_crc)) != h.hdr_crc) co_return false;
    const bool ghobj = h.flags & kRecGhobj;
    if (h.flags & kRecWrap) {
      ++next_lsn;
      head_v = (head_v / sb.log_size + 1) * sb.log_size;
      co_return true;
    }
    if (h.total_len < kBlock || h.total_len % kBlock || h.total_len > sb.log_size) co_return false;
    rt::AlignedBuf rec(h.total_len);
    std::memcpy(rec.data(), first.data(), kBlock);
    if (h.total_len > kBlock &&
        co_await pread_all(rec.data() + kBlock, h.total_len - kBlock, phys(head_v) + kBlock) < 0)
      co_return false;
    const char* payload = rec.data() + sizeof(RecHdr);
    if (sizeof(RecHdr) + h.payload_len > h.total_len || crc(payload, h.payload_len) != h.payload_crc)
      co_return false;
    ceph::bufferlist bl;
    bl.append(payload, h.payload_len);

    // Every data extent must be intact before any op is applied.
    try {
      using ceph::decode;
      auto p = bl.cbegin();
      uint32_t nops;
      decode(nops, p);
      for (uint32_t i = 0; i < nops; ++i) {
        RecOp op;
        decode_op(p, op, ghobj);
        if (op.kind == rWrite) {
          rt::AlignedBuf d(uint64_t(op.e.alloc_blocks) * kBlock);
          if (co_await pread_all(d.data(), d.size(), op.e.alloc) < 0 || crc(d.data(), d.size()) != op.e.crc)
            co_return false;
        } else if (op.kind == rWriteInline) {
          uint64_t at = rt::align_up(sizeof(RecHdr) + h.payload_len) + op.e.alloc;
          uint64_t n = uint64_t(op.e.alloc_blocks) * kBlock;
          if (at + n > h.total_len || crc(rec.data() + at, n) != op.e.crc) co_return false;
        }
      }
      p = bl.cbegin();
      decode(nops, p);
      inline_base = phys(head_v) + rt::align_up(sizeof(RecHdr) + h.payload_len);
      for (uint32_t i = 0; i < nops; ++i) apply(p, next_lsn, ghobj);
    } catch (const ceph::buffer::error&) {
      co_return false;
    }
    ++next_lsn;
    head_v += h.total_len;
    ++replayed;
    co_return true;
  }

  // --------------------------------------------------------------- commit

  // The collection ops of a transaction, checked against the store as its
  // earlier ops leave it (as BlueStore checks them). 0, or the error.
  int check_colls(const Txn& txn) const {
    std::map<coll_t, int> cv = colls;  // the table as the ops go
    bool need_exist = false;
    for (auto& op : txn.ops_) need_exist |= op.kind == Txn::kRmColl;
    // Objects the transaction creates (true) or removes (false) before a
    // collection removal, which needs the collection empty.
    std::map<ghobject_t, bool> made;
    const bool strict = colls_tracked;
    auto known = [&](const coll_t& c) { return cv.count(c) > 0; };
    for (auto& op : txn.ops_) {
      switch (op.kind) {
        case Txn::kMkColl:
          if (strict && known(op.cid)) return -EEXIST;
          cv[op.cid] = op.bits;
          break;
        case Txn::kCollBits:
          if (strict && !known(op.cid)) return -ENOENT;
          cv[op.cid] = op.bits;
          break;
        case Txn::kRmColl: {
          if (!known(op.cid)) {
            if (strict) return -ENOENT;
            break;
          }
          auto ranges = coll_ranges(op.cid, cv[op.cid]);
          for (auto& [lo, hi] : ranges)
            for (auto it = objects.lower_bound(lo); it != objects.end() && it->first < hi; ++it)
              if (auto m = made.find(it->first); m == made.end() || m->second) return -ENOTEMPTY;
          for (auto& [o, exists] : made)
            if (exists && coll_contains(ranges, o)) return -ENOTEMPTY;
          cv.erase(op.cid);
          break;
        }
        case Txn::kSplitColl:
          if (strict && (!known(op.cid) || !known(op.cid2))) return -ENOENT;
          if (strict && cv[op.cid2] != op.bits) return -EINVAL;
          cv[op.cid] = op.bits;
          break;
        case Txn::kMergeColl:
          if (strict && (!known(op.cid) || !known(op.cid2))) return -ENOENT;
          cv.erase(op.cid);
          cv[op.cid2] = op.bits;
          break;
        case Txn::kRemove:
          if (need_exist) made[op.oid] = false;
          break;
        case Txn::kRmAttr: case Txn::kRmAttrs: case Txn::kOmapRm: case Txn::kOmapRmRange:
        case Txn::kOmapClear:
          break;  // these do not create the object
        case Txn::kClone: case Txn::kCloneRange:
          if (need_exist) made[op.oid2] = true;
          break;
        case Txn::kRename:  // when `from` exists; if not, nothing changes
          if (need_exist && (made.count(op.oid) ? made[op.oid] : objects.count(op.oid) > 0)) {
            made[op.oid] = false;
            made[op.oid2] = true;
          }
          break;
        default:  // the rest create the object if it is not there
          if (need_exist) made[op.oid] = true;
          break;
      }
    }
    return 0;
  }

  rt::Task<int> commit(Txn txn) {
    if (failed) co_return -EIO;
    bool captures = false;  // ops that read an object's state: see below
    for (auto& op : txn.ops_)
      captures |= op.kind == Txn::kClone || op.kind == Txn::kCloneRange || op.kind == Txn::kRename;
    for (auto& op : txn.ops_)
      if (Txn::is_coll_op(op.kind)) {
        if (int r = check_colls(txn); r < 0) co_return r;
        break;
      }
    auto pt0 = std::chrono::steady_clock::now();
    using ceph::encode;
    // Resolve writes: allocate, copy into aligned buffers, checksum.
    struct DataIo {
      rt::AlignedBuf buf;
      uint64_t off;
    };
    std::vector<DataIo> data;
    std::vector<rt::AlignedBuf> inline_data;  // after the payload, in order
    uint64_t inline_bytes = 0;
    ceph::bufferlist payload;
    uint32_t nops = 0;
    ceph::bufferlist ops;
    // The ops as records (encoded into the log record) and as RecOps to apply
    // to the index, moved out of the transaction: no decode on this path.
    std::vector<RecOp> recops;
    recops.reserve(txn.ops_.size());
    auto rec = [&](uint8_t kind, Txn::Op& op) -> RecOp& {
      auto& r = recops.emplace_back();
      r.kind = kind;
      r.oid = std::move(op.oid);
      return r;
    };
    // Gives back the blocks taken for this transaction's writes so far.
    auto undo = [&] {
      for (auto& d : data) set_bits((d.off - sb.data_off) / kBlock, d.buf.size() / kBlock, false);
    };
    // Clones, clone ranges and renames record their source's state as the
    // transaction's earlier ops leave it: those sources, as the ops go
    // (none: the object does not exist), apart from the index, which the
    // ops reach only once the record is made.
    std::set<ghobject_t> sources;
    std::map<ghobject_t, std::optional<Onode>> view;
    std::map<ghobject_t, size_t> last_read;  // source -> index of the last op that reads it
    if (captures)
      for (size_t i = 0; i < txn.ops_.size(); ++i)
        if (auto& op = txn.ops_[i];
            op.kind == Txn::kClone || op.kind == Txn::kCloneRange || op.kind == Txn::kRename) {
          sources.insert(op.oid);
          last_read[op.oid] = i;
          if (op.kind == Txn::kRename) {  // whether the destination exists, as earlier ops leave it
            sources.insert(op.oid2);
            last_read[op.oid2] = i;
          }
        }
    size_t op_index = 0;
    auto state_of = [&](const ghobject_t& o) -> const Onode* {
      if (auto v = view.find(o); v != view.end()) return v->second ? &*v->second : nullptr;
      auto it = objects.find(o);
      return it == objects.end() ? nullptr : &it->second;
    };
    auto track = [&](size_t from) {
      for (size_t i = from; i < recops.size(); ++i) {
        const RecOp& r = recops[i];
        if (r.kind == rCollSet || r.kind == rCollRm || !sources.count(r.oid)) continue;
        auto [v, fresh] = view.try_emplace(r.oid);
        if (fresh)
          if (auto it = objects.find(r.oid); it != objects.end()) v->second = it->second;
        apply_state(v->second, r);
      }
    };
    // The record of "dst is now this whole object".
    auto record_clone = [&](const ghobject_t& dst, std::shared_ptr<Onode> st) {
      encode((uint8_t)rClone, ops);
      encode_oid(dst, ops);
      encode(st->size, ops);
      encode(st->version, ops);
      encode(uint32_t(st->extents.size()), ops);
      for (auto& [off, e] : st->extents) {
        encode(off, ops);
        encode_extent(e, ops);
      }
      encode(st->xattrs, ops);
      encode(st->omap, ops);
      encode(st->omap_header, ops);
      auto& r = recops.emplace_back();
      r.kind = rClone;
      r.oid = dst;
      r.state = std::move(st);
    };
    for (auto& op : txn.ops_) {
      ++nops;
      const size_t first_rec = recops.size();
      switch (op.kind) {
        case Txn::kTouch:
          encode((uint8_t)rTouch, ops);
          encode_oid(op.oid, ops);
          rec(rTouch, op);
          break;
        case Txn::kWrite: {
          if (op.data.length() == 0) {
            encode((uint8_t)rTouch, ops);
            encode_oid(op.oid, ops);
            rec(rTouch, op);
            break;
          }
          uint64_t nb = blocks_for(op.data.length());
          // Not when a later op of this transaction reads the object (a
          // clone of it): an inline extent's place in the log is known only
          // once the record has its place.
          auto lr = last_read.find(op.oid);
          bool read_later = lr != last_read.end() && lr->second > op_index;
          if (!read_later && op.data.length() <= opts.inline_max &&
              inline_bytes + nb * kBlock <= kInlinePerRecord) {
            // In the record: one I/O for the whole commit.
            rt::AlignedBuf b(nb * kBlock, rt::AlignedBuf::Uninit{});
            op.data.begin().copy(op.data.length(), b.data());
            std::memset(b.data() + op.data.length(), 0, b.size() - op.data.length());
            Extent e;
            e.alloc = inline_bytes;  // from the end of the payload, for now
            e.alloc_blocks = nb;
            e.len = op.data.length();
            checksum(b.data(), nb, e);
            encode((uint8_t)rWriteInline, ops);
            encode_oid(op.oid, ops);
            encode(op.off, ops);
            encode_extent(e, ops);
            inline_bytes += b.size();
            inline_data.push_back(std::move(b));
            auto& r = rec(rWriteInline, op);
            r.off = op.off;
            r.e = e;
            break;
          }
          uint64_t at = allocate(nb);
          if (!at) {
            // No run that long: the write goes in pieces, one record each,
            // into whatever runs are free.
            if (used_blocks + nb > nblocks) {
              undo();
              co_return -ENOSPC;
            }
            uint64_t done = 0, len = op.data.length();
            --nops;  // counted per piece below
            while (done < len) {
              uint64_t got = 0;
              uint64_t pat = allocate_some(blocks_for(len - done), &got);
              if (!pat) {  // cannot happen after the check above; be safe
                undo();
                co_return -ENOSPC;
              }
              uint64_t plen = std::min(len - done, got * kBlock);
              rt::AlignedBuf pb(got * kBlock, rt::AlignedBuf::Uninit{});
              op.data.begin(done).copy(plen, pb.data());
              std::memset(pb.data() + plen, 0, pb.size() - plen);
              Extent e;
              e.alloc = pat;
              e.alloc_blocks = got;
              e.skip = 0;
              e.len = plen;
              checksum(pb.data(), got, e);
              encode((uint8_t)rWrite, ops);
              encode_oid(op.oid, ops);
              encode(op.off + done, ops);
              encode_extent(e, ops);
              ++nops;
              data.push_back({std::move(pb), pat});
              auto& r = recops.emplace_back();
              r.kind = rWrite;
              r.oid = op.oid;
              r.off = op.off + done;
              r.e = e;
              done += plen;
            }
            ++split_writes;
            break;
          }
          rt::AlignedBuf b(nb * kBlock, rt::AlignedBuf::Uninit{});
          op.data.begin().copy(op.data.length(), b.data());
          std::memset(b.data() + op.data.length(), 0, b.size() - op.data.length());
          Extent e;
          e.alloc = at;
          e.alloc_blocks = nb;
          e.skip = 0;
          e.len = op.data.length();
          checksum(b.data(), nb, e);
          encode((uint8_t)rWrite, ops);
          encode_oid(op.oid, ops);
          encode(op.off, ops);
          encode_extent(e, ops);
          data.push_back({std::move(b), at});
          auto& r = rec(rWrite, op);
          r.off = op.off;
          r.e = e;
          break;
        }
        case Txn::kTruncate:
          encode((uint8_t)rTruncate, ops);
          encode_oid(op.oid, ops);
          encode(op.off, ops);
          rec(rTruncate, op).off = op.off;
          break;
        case Txn::kRemove:
          encode((uint8_t)rRemove, ops);
          encode_oid(op.oid, ops);
          rec(rRemove, op);
          break;
        case Txn::kSetAttr: {
          encode((uint8_t)rSetAttr, ops);
          encode_oid(op.oid, ops);
          encode(op.name, ops);
          encode(op.data, ops);
          auto& r = rec(rSetAttr, op);
          r.name = std::move(op.name);
          r.data = std::move(op.data);
          break;
        }
        case Txn::kRmAttr:
          encode((uint8_t)rRmAttr, ops);
          encode_oid(op.oid, ops);
          encode(op.name, ops);
          rec(rRmAttr, op).name = std::move(op.name);
          break;
        case Txn::kVersion:
          encode((uint8_t)rVersion, ops);
          encode_oid(op.oid, ops);
          encode(op.off, ops);
          rec(rVersion, op).off = op.off;
          break;
        case Txn::kRmAttrs:
          encode((uint8_t)rRmAttrs, ops);
          encode_oid(op.oid, ops);
          rec(rRmAttrs, op);
          break;
        case Txn::kOmapSet:
          encode((uint8_t)rOmapSet, ops);
          encode_oid(op.oid, ops);
          encode(op.kv, ops);
          rec(rOmapSet, op).kv = std::move(op.kv);
          break;
        case Txn::kOmapRm: {
          encode((uint8_t)rOmapRm, ops);
          encode_oid(op.oid, ops);
          std::set<std::string> keys;
          for (auto& [k, v] : op.kv) keys.insert(k);
          encode(keys, ops);
          rec(rOmapRm, op).kv = std::move(op.kv);
          break;
        }
        case Txn::kOmapRmRange: {
          encode((uint8_t)rOmapRmRange, ops);
          encode_oid(op.oid, ops);
          encode(op.name, ops);
          encode(op.name2, ops);
          auto& r = rec(rOmapRmRange, op);
          r.name = std::move(op.name);
          r.name2 = std::move(op.name2);
          break;
        }
        case Txn::kOmapClear:
          encode((uint8_t)rOmapClear, ops);
          encode_oid(op.oid, ops);
          rec(rOmapClear, op);
          break;
        case Txn::kOmapHeader:
          encode((uint8_t)rOmapHeader, ops);
          encode_oid(op.oid, ops);
          encode(op.data, ops);
          rec(rOmapHeader, op).data = std::move(op.data);
          break;
        case Txn::kClone: {
          const Onode* src = state_of(op.oid);
          if (!src) {
            undo();
            co_return -ENOENT;
          }
          record_clone(op.oid2, std::make_shared<Onode>(*src));
          break;
        }
        case Txn::kRename: {
          const Onode* src = state_of(op.oid);
          if (!src) {  // nothing to rename
            --nops;
            break;
          }
          if (state_of(op.oid2)) {
            undo();
            co_return -EEXIST;
          }
          // The destination takes the whole object, then the source goes:
          // its extents keep their references throughout.
          record_clone(op.oid2, std::make_shared<Onode>(*src));
          encode((uint8_t)rRemove, ops);
          encode_oid(op.oid, ops);
          rec(rRemove, op);
          ++nops;
          break;
        }
        case Txn::kCloneRange: {
          const Onode* src = state_of(op.oid);
          if (!src) {
            undo();
            co_return -ENOENT;
          }
          if (op.off + op.len > src->size) {
            undo();
            co_return -EINVAL;
          }
          // src's pieces in [off, off + len), at their places in dst.
          auto st = std::make_shared<Onode>();
          st->size = op.len;
          const uint64_t lo = op.off, hi = op.off + op.len;
          auto e = src->extents.lower_bound(lo);
          if (e != src->extents.begin()) {
            auto prev = std::prev(e);
            if (prev->first + prev->second.len > lo) e = prev;
          }
          for (; e != src->extents.end() && e->first < hi; ++e) {
            uint64_t a = std::max(lo, e->first), b = std::min(hi, e->first + e->second.len);
            if (a >= b) continue;
            Extent x = e->second;
            x.skip += a - e->first;
            x.len = b - a;
            st->extents.emplace(op.off2 + (a - lo), x);
          }
          encode((uint8_t)rCloneRange, ops);
          encode_oid(op.oid2, ops);
          encode(op.off2, ops);
          encode(st->size, ops);
          encode(uint32_t(st->extents.size()), ops);
          for (auto& [off, x] : st->extents) {
            encode(off, ops);
            encode_extent(x, ops);
          }
          auto& r = recops.emplace_back();
          r.kind = rCloneRange;
          r.oid = op.oid2;
          r.off = op.off2;
          r.state = std::move(st);
          break;
        }
        // Collections: checked above; each becomes "exists with these bits"
        // or "gone" records.
        case Txn::kMkColl: case Txn::kCollBits: case Txn::kSplitColl:
        case Txn::kRmColl: case Txn::kMergeColl: {
          auto set = [&](const coll_t& c, int bits) {
            encode((uint8_t)rCollSet, ops);
            c.encode(ops);
            encode(bits, ops);
            auto& r = recops.emplace_back();
            r.kind = rCollSet;
            r.cid = c;
            r.bits = bits;
          };
          auto rm = [&](const coll_t& c) {
            encode((uint8_t)rCollRm, ops);
            c.encode(ops);
            auto& r = recops.emplace_back();
            r.kind = rCollRm;
            r.cid = c;
          };
          if (op.kind == Txn::kRmColl) {
            rm(op.cid);
          } else if (op.kind == Txn::kMergeColl) {
            rm(op.cid);
            set(op.cid2, op.bits);
            ++nops;
          } else {
            set(op.cid, op.bits);  // create, new bits, or a split's source
          }
          break;
        }
      }
      if (!sources.empty()) track(first_rec);
      ++op_index;
    }
    auto pt1 = std::chrono::steady_clock::now();
    encode(nops, payload);
    payload.claim_append(ops);
    // allocate() set the blocks' bits, so they stay reserved while we wait
    // for log space; apply() adds the references (set_bits is idempotent).

    const uint64_t data_at = rt::align_up(sizeof(RecHdr) + payload.length());
    uint64_t rec_len = data_at + inline_bytes;
    if (rec_len + kBlock > sb.log_size / 4) co_return -E2BIG;

    // Reserve log space (a wrap record may be needed first). Commits that
    // wait for space keep their order (space_lock is FIFO), and none passes
    // a waiting one: callers (PG logs) rely on commits applying in order.
    auto have_space = [&] {
      uint64_t lap_end = (head_v / sb.log_size + 1) * sb.log_size;
      uint64_t need = head_v + rec_len > lap_end ? (lap_end - head_v) + rec_len : rec_len;
      return head_v + need - tail_v <= sb.log_size;
    };
    bool space_locked = false;
    if (!space_lock.idle() || !have_space()) {
      auto w0 = rt::Clock::now();
      ++log_waits;
      co_await space_lock.lock();
      space_locked = true;
      while (!have_space()) {
        if (!failed) {
          if (!ckpt_lock.locked()) rt::spawn(checkpoint());
          co_await tail_moved.wait_for(tail_v + 1);
        }
        if (failed) {
          space_lock.unlock();
          co_return -EIO;
        }
      }
      log_wait_us += std::chrono::duration_cast<std::chrono::microseconds>(rt::Clock::now() - w0).count();
    }

    // The index must still fit a checkpoint slot after this. (No wait from
    // here until it is applied.) The exact sum only when it may matter: the
    // ops add at most a few times their record's size. Commits that add
    // nothing always pass, so deletes can make room.
    if (index_bytes + 4 * uint64_t(payload.length()) > index_soft_max()) {
      const uint64_t grow = index_growth(recops);
      const bool reserve = grow <= kSmallGrowth ||
                           std::any_of(recops.begin(), recops.end(),
                                       [](const RecOp& op) { return op.kind == rRemove; });
      if (grow > 0 && index_bytes + grow > (reserve ? index_max() : index_soft_max())) {
        undo();
        if (space_locked) space_lock.unlock();
        co_return -ENOSPC;
      }
    }

    std::vector<std::pair<rt::AlignedBuf, uint64_t>> recs;  // buffer, vpos
    auto make_hdr = [&](rt::AlignedBuf& b, uint64_t lsn, uint64_t vpos, uint32_t total,
                        uint32_t flags, const ceph::bufferlist* pl) {
      RecHdr h{};
      h.magic = kRecMagic;
      h.store_id = sb.store_id;
      h.gen = gen;
      h.lsn = lsn;
      h.vpos = vpos;
      h.total_len = total;
      h.flags = flags;
      if (pl) {
        h.payload_len = pl->length();
        pl->begin().copy(pl->length(), b.data() + sizeof(RecHdr));
        h.payload_crc = crc(b.data() + sizeof(RecHdr), pl->length());
      }
      h.hdr_crc = crc(reinterpret_cast<const char*>(&h), offsetof(RecHdr, hdr_crc));
      std::memcpy(b.data(), &h, sizeof h);
    };
    uint64_t lap_end = (head_v / sb.log_size + 1) * sb.log_size;
    if (head_v + rec_len > lap_end) {
      rt::AlignedBuf w(kBlock);
      make_hdr(w, next_lsn, head_v, kBlock, kRecWrap, nullptr);
      recs.emplace_back(std::move(w), head_v);
      ++next_lsn;
      head_v = lap_end;
    }
    uint64_t lsn = next_lsn++;
    rt::AlignedBuf rb(rec_len, rt::AlignedBuf::Uninit{});
    std::memset(rb.data() + sizeof(RecHdr) + payload.length(), 0,
                rec_len - sizeof(RecHdr) - payload.length());
    make_hdr(rb, lsn, head_v, rec_len, kRecGhobj, &payload);
    for (uint64_t at = data_at; auto& b : inline_data) {
      std::memcpy(rb.data() + at, b.data(), b.size());
      at += b.size();
    }
    inline_base = phys(head_v) + data_at;
    recs.emplace_back(std::move(rb), head_v);
    head_v += rec_len;
    if (space_locked) space_lock.unlock();
    uint64_t first_lsn = lsn - (recs.size() - 1);

    auto pt2 = std::chrono::steady_clock::now();
    // Apply to the index now: later transactions build on this one.
    {
      auto l = lock_index();
      for (auto& op : recops) apply(op, lsn);
    }
    // Objects that now point at data this commit writes, or (clones) that
    // an earlier commit may still be writing.
    for (auto& op : recops)
      if (op.kind == rWrite || op.kind == rWriteInline || op.kind == rClone ||
          op.kind == rCloneRange) {
        unwritten[op.oid] = lsn;
        unwritten_q.emplace_back(lsn, op.oid);
      }
    if (auto f = std::move(txn.on_applied)) f();

    auto pt3 = std::chrono::steady_clock::now();
    g_commit_prof.n++;
    g_commit_prof.ops_ns += (pt1 - pt0).count();
    g_commit_prof.rec_ns += (pt2 - pt1).count();
    g_commit_prof.apply_ns += (pt3 - pt2).count();
    // Record(s) and data in parallel.
    rt::WaitGroup wg;
    int err = 0;
    auto io = [](Impl* s, const char* buf, size_t len, uint64_t off, rt::WaitGroup* g,
                 int* e) -> rt::Task<void> {
      int rc = co_await s->pwrite_all(buf, len, off);
      if (rc < 0) *e = rc;
      g->done();
    };
    wg.add(int(recs.size() + data.size()));
    for (auto& [b, v] : recs) rt::spawn(io(this, b.data(), b.size(), phys(v), &wg, &err));
    for (auto& d : data) rt::spawn(io(this, d.buf.data(), d.buf.size(), d.off, &wg, &err));
    co_await wg.wait();
    if (err < 0) {
      fail_store();  // the index already has the change; stop accepting writes
      co_return -EIO;
    }
    for (uint64_t l = first_lsn; l <= lsn; ++l) complete(l);
    co_await durable.wait_for(lsn + 1);
    if (failed) co_return -EIO;
    maybe_checkpoint();
    co_return 0;
  }

  // The data comes back in the buffers the disk read into (pieces of the
  // result, no copy and no zero fill); only holes are zeroed. For large
  // objects those extra passes over the data cost the shard's thread more
  // than the I/O itself.
  // Store::fsck. For a quiet store (at mount or unmount): a deep check
  // reads allocations while commits could free and reuse them.
  rt::Task<Store::FsckReport> fsck(bool deep, bool repair) {
    Store::FsckReport r;
    auto problem = [&](std::string what) {
      ++r.errors;
      if (r.problems.size() < 20) r.problems.push_back(std::move(what));
    };
    auto name = [](const ghobject_t& o) {
      std::ostringstream os;
      os << o;
      return os.str();
    };
    struct Alloc {
      uint32_t blocks;
      uint32_t crc;
    };
    std::map<uint64_t, Alloc> allocs;
    std::vector<std::pair<coll_t, std::vector<std::pair<ghobject_t, ghobject_t>>>> ranges;
    for (auto& [c, bits] : colls) ranges.emplace_back(c, coll_ranges(c, bits));
    std::vector<ghobject_t> orphans;
    const uint64_t data_end = sb.data_off + sb.data_size;
    for (auto& [oid, on] : objects) {
      ++r.objects;
      uint64_t end = 0;
      for (auto& [off, e] : on.extents) {
        ++r.extents;
        if (off < end) problem(name(oid) + ": extents overlap at " + std::to_string(off));
        end = off + e.len;
        if (e.len == 0) problem(name(oid) + ": empty extent at " + std::to_string(off));
        if (in_log(e.alloc)) continue;  // inline: checked at replay, moved by checkpoints
        if (e.alloc < sb.data_off || (e.alloc - sb.data_off) % kBlock ||
            e.alloc + uint64_t(e.alloc_blocks) * kBlock > data_end || e.alloc_blocks == 0) {
          problem(name(oid) + ": extent at " + std::to_string(off) + " outside the data region");
          continue;
        }
        if (e.skip + e.len > uint64_t(e.alloc_blocks) * kBlock)
          problem(name(oid) + ": extent at " + std::to_string(off) + " past its allocation");
        if (e.csums && (e.csums->size() != e.alloc_blocks || e.csums->back() != e.crc))
          problem(name(oid) + ": allocation " + std::to_string(e.alloc) + " has csums that do not match it");
        auto [it, fresh] = allocs.try_emplace(e.alloc, Alloc{e.alloc_blocks, e.crc});
        if (!fresh && (it->second.blocks != e.alloc_blocks || it->second.crc != e.crc))
          problem(name(oid) + ": allocation " + std::to_string(e.alloc) + " shared with another size or crc");
        if (!bit((e.alloc - sb.data_off) / kBlock))
          problem(name(oid) + ": allocation " + std::to_string(e.alloc) + " is free in the bitmap");
      }
      if (colls_tracked) {
        bool in = false;
        for (auto& [c, rs] : ranges)
          if (coll_contains(rs, oid)) {
            in = true;
            break;
          }
        if (!in) {
          ++r.orphans;
          problem(name(oid) + ": in no collection");
          orphans.push_back(oid);
        }
      }
    }
    r.allocations = allocs.size();
    uint64_t prev_end = 0;
    for (auto& [a, x] : allocs) {
      if (a < prev_end) problem("allocations overlap at " + std::to_string(a));
      prev_end = std::max(prev_end, a + uint64_t(x.blocks) * kBlock);
    }
    if (deep) {
      ++active_reads;  // keep freed blocks from reuse meanwhile
      for (auto& [a, x] : allocs) {
        uint64_t n = uint64_t(x.blocks) * kBlock;
        rt::AlignedBuf b(n, rt::AlignedBuf::Uninit{});
        if (int rc = co_await pread_all(b.data(), n, a); rc < 0) {
          problem("allocation " + std::to_string(a) + ": read error " + std::to_string(rc));
          continue;
        }
        r.bytes_read += n;
        if (crc(b.data(), n) != x.crc) {
          ++r.crc_errors;
          problem("allocation " + std::to_string(a) + ": data does not match its crc32c");
        }
      }
      --active_reads;
      release_frees();
    }
    if (repair && !orphans.empty()) {
      Txn t;
      for (auto& o : orphans) t.remove(o);
      if (co_await commit(std::move(t)) == 0) r.repaired += orphans.size();
    }
    co_return r;
  }

  // Store::read_cached(). Needs no check of unwritten: the cache holds only
  // data read from the disk, an entry goes when its blocks are freed, and
  // blocks the index (held still by the caller's lock) points at are not
  // free. Data in flight is in new blocks, so never in the cache.
  bool read_cached(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
    auto it = objects.find(o);
    if (it == objects.end()) return false;
    const Onode& on = it->second;
    if (off >= on.size) return true;
    len = std::min(len, on.size - off);
    ceph::bufferlist r;
    auto zeros = [&r](uint64_t n) {
      if (n == 0) return;
      ceph::bufferptr z = ceph::buffer::create(n);
      z.zero();
      r.append(std::move(z));
    };
    auto e = on.extents.lower_bound(off);
    if (e != on.extents.begin()) {
      auto prev = std::prev(e);
      if (prev->first + prev->second.len > off) e = prev;
    }
    uint64_t at = off, pieces = 0;
    for (; e != on.extents.end() && e->first < off + len; ++e) {
      uint64_t lo = std::max(off, e->first);
      uint64_t hi = std::min(off + len, e->first + e->second.len);
      uint64_t disk = e->second.alloc + e->second.skip + (lo - e->first);
      uint64_t a = disk / kBlock * kBlock;
      ceph::bufferptr bp;
      uint64_t from;
      if (in_log(a) || !cache.get(a, rt::align_up(disk + (hi - lo)) - a, &bp, &from)) return false;
      zeros(lo - at);
      r.append(ceph::bufferptr(std::move(bp), from + (disk - a), hi - lo));
      at = hi;
      ++pieces;
    }
    zeros(off + len - at);
    shared_cache_hits.fetch_add(pieces, std::memory_order_relaxed);
    out->claim_append(r);
    return true;
  }

  rt::Task<int> read(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
    // Data not on disk yet: wait for it (commits complete in lsn order),
    // then look again, as the object may have changed meanwhile.
    for (auto u = unwritten.find(o); u != unwritten.end(); u = unwritten.find(o)) {
      if (failed) co_return -EIO;
      co_await written.wait_for(u->second + 1);
    }
    auto it = objects.find(o);
    if (it == objects.end()) co_return -ENOENT;
    const Onode& on = it->second;
    if (off >= on.size) co_return 0;
    len = std::min(len, on.size - off);
    struct Piece {
      uint64_t disk;  // aligned start
      uint64_t span;  // aligned length
      uint64_t from;  // offset into the aligned buffer
      uint64_t to;    // offset into the result
      uint64_t n;
      bool whole;     // all of an extent's allocation: crc is its stored crc32c
      uint32_t crc;
      uint64_t alloc;  // the allocation's start and length, and its per-block csums
      uint64_t alloc_len;
      std::shared_ptr<const std::vector<uint32_t>> csums;
    };
    std::vector<Piece> pieces;
    auto e = on.extents.lower_bound(off);
    if (e != on.extents.begin()) {
      auto prev = std::prev(e);
      if (prev->first + prev->second.len > off) e = prev;
    }
    for (; e != on.extents.end() && e->first < off + len; ++e) {
      uint64_t lo = std::max(off, e->first);
      uint64_t hi = std::min(off + len, e->first + e->second.len);
      uint64_t disk = e->second.alloc + e->second.skip + (lo - e->first);
      uint64_t a = disk / kBlock * kBlock;
      uint64_t b = rt::align_up(disk + (hi - lo));
      const Extent& x = e->second;
      bool whole = x.skip == 0 && x.len == uint64_t(x.alloc_blocks) * kBlock && lo == e->first &&
                   hi == e->first + x.len;
      pieces.push_back({a, b - a, disk - a, lo - off, hi - lo, whole, x.crc, x.alloc,
                        uint64_t(x.alloc_blocks) * kBlock, x.csums});
    }
    // Pieces in the cache need no I/O (inline data in the log is not
    // cached: log space is reused without going through the allocator).
    std::vector<ceph::bufferptr> bufs(pieces.size());
    std::vector<size_t> miss;
    for (size_t i = 0; i < pieces.size(); ++i) {
      uint64_t from;
      if (!in_log(pieces[i].disk) && cache.get(pieces[i].disk, pieces[i].span, &bufs[i], &from)) {
        pieces[i].from += from;
        ++cache_hits;
      } else {
        miss.push_back(i);
      }
    }
    cache_misses += miss.size();
    if (!miss.empty()) {
      ++active_reads;
      rt::WaitGroup wg;
      int err = 0;
      // O_DIRECT needs aligned buffers.
      for (size_t i : miss) {
        auto raw = ReadBufPool::get(read_bufs, pieces[i].span);
        // The crc32c(-1) written with the extent, in the buffer's crc cache
        // (kept while the buffer is in the data cache: data is never
        // overwritten in place): the messenger's frame crc uses it and
        // skips a pass over the data. Should the disk return other data,
        // the client's frame check fails where an unchecked read would
        // have passed it on.
        if (pieces[i].whole) raw->set_crc({0, pieces[i].n}, {uint32_t(-1), pieces[i].crc});
        bufs[i] = ceph::bufferptr(std::move(raw));
      }
      auto io = [](Impl* s, char* buf, size_t n, uint64_t at, rt::WaitGroup* g, int* er) -> rt::Task<void> {
        int rc = co_await s->pread_all(buf, n, at);
        if (rc < 0) *er = rc;
        g->done();
      };
      wg.add(int(miss.size()));
      for (size_t i : miss) rt::spawn(io(this, bufs[i].c_str(), pieces[i].span, pieces[i].disk, &wg, &err));
      co_await wg.wait();
      // A piece read whole checks against the allocation's crc; a part
      // of a longer one, block by block against its csums (none in stores
      // made before format 5: such a part is not checked).
      auto good = [](const Piece& pc, const char* buf) {
        if (pc.disk == pc.alloc && pc.span == pc.alloc_len) return crc(buf, pc.span) == pc.crc;
        if (!pc.csums) return true;
        const auto& cs = *pc.csums;
        uint64_t b0 = (pc.disk - pc.alloc) / kBlock;
        for (uint64_t k = 0; k < pc.span / kBlock; ++k) {
          uint32_t seed = b0 + k == 0 ? uint32_t(-1) : cs[b0 + k - 1];
          if (ceph_crc32c(seed, reinterpret_cast<const unsigned char*>(buf) + k * kBlock, kBlock) !=
              cs[b0 + k])
            return false;
        }
        return true;
      };
      if (err == 0 && opts.verify_reads)
        for (size_t i : miss)
          if (!in_log(pieces[i].disk) && !good(pieces[i], bufs[i].c_str())) {
            ++read_crc_errors;
            err = -EIO;
          }
      // Before release_frees: a block freed meanwhile drops its entry there.
      if (err == 0 && opts.cache_bytes)
        for (size_t i : miss)
          if (!in_log(pieces[i].disk)) cache.put(pieces[i].disk, bufs[i]);
      --active_reads;
      release_frees();
      if (err < 0) co_return err;
    }
    auto zeros = [out](uint64_t n) {
      if (n == 0) return;
      ceph::bufferptr z = ceph::buffer::create(n);
      z.zero();
      out->append(std::move(z));
    };
    uint64_t at = 0;  // in the result
    for (size_t i = 0; i < pieces.size(); ++i) {
      zeros(pieces[i].to - at);  // a hole
      out->append(ceph::bufferptr(std::move(bufs[i]), pieces[i].from, pieces[i].n));
      at = pieces[i].to + pieces[i].n;
    }
    zeros(len - at);
    co_return 0;
  }

  rt::Task<int> read_verify(const hobject_t& o, ceph::bufferlist* out) {
    auto it = objects.find(ghobject_t(o));
    if (it == objects.end()) co_return -ENOENT;
    // Copied: the object may change while we wait for the disk. Its blocks
    // stay as they are until we finish (active_reads).
    const uint64_t size = it->second.size, tail = tail_v;
    const std::map<uint64_t, Extent> extents = it->second.extents;
    ++active_reads;
    int rc = 0;
    uint64_t at = 0;
    auto zeros = [&](uint64_t n) {
      if (n == 0) return;
      ceph::bufferptr z = ceph::buffer::create(n);
      z.zero();
      out->append(std::move(z));
    };
    ceph::bufferptr buf;  // the allocation read last: pieces of one are often neighbours
    uint64_t have = UINT64_MAX;
    for (auto& [off, e] : extents) {
      if (off >= size) break;
      if (e.alloc != have) {
        const uint64_t n = uint64_t(e.alloc_blocks) * kBlock;
        buf = ceph::bufferptr(ReadBufPool::get(read_bufs, n));
        have = e.alloc;
        rc = co_await pread_all(buf.c_str(), n, e.alloc);
        if (rc < 0) break;
        if (crc(buf.c_str(), n) != e.crc) {
          // Inline data whose log space a checkpoint freed meanwhile: it
          // has moved, not rotted. Again, from its new place.
          rc = in_log(e.alloc) && tail_v != tail ? -EAGAIN : -EIO;
          break;
        }
      }
      zeros(off - at);  // a hole
      const uint64_t n = std::min<uint64_t>(e.len, size - off);
      out->append(ceph::bufferptr(buf, e.skip, n));
      at = off + n;
    }
    if (rc == 0) zeros(size - at);
    --active_reads;
    release_frees();
    if (rc == -EAGAIN) {
      out->clear();
      co_return co_await read_verify(o, out);
    }
    co_return rc;
  }

};

Store::Store(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

bool Store::read_cached(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
  return impl_->read_cached(o, off, len, out);
}

std::shared_lock<std::shared_mutex> Store::share_index() const {
  return impl_->opts.shared_index ? std::shared_lock(impl_->index_mu)
                                  : std::shared_lock<std::shared_mutex>();
}

Store::~Store() {
  if (impl_) *impl_->alive = false;
  if (impl_ && impl_->fd >= 0) ::close(impl_->fd);
}

namespace {
// The shard table: a device split into regions, one store each (one per
// OSD core). At offset 0, in place of a store's superblock; a device
// without it holds one store at offset 0 (the format before shards).
constexpr uint64_t kShardMagic = 0x3144524148535644ull;  // "DVSHARD1"
constexpr uint64_t kShardTable = 1 << 20;               // regions start here

struct ShardTable {
  uint32_t shards = 1;
  uint64_t region = 0;  // bytes per region (0: one store, the whole device)
  uint64_t base(unsigned i) const { return region ? kShardTable + i * region : 0; }
};

// Opens the device. Each store takes a write lock on its first byte (an
// open-file-description lock: one per open, so the cores of one OSD each
// lock their own region, and a second process finds them taken); mkfs
// locks the whole device. -errno on failure (-EBUSY if locked).
int open_device(const std::string& path, bool create) {
  int flags = O_RDWR | O_DIRECT | O_CLOEXEC | (create ? O_CREAT : 0);
  int fd = ::open(path.c_str(), flags, 0600);
  return fd < 0 ? -errno : fd;
}
int lock_range(int fd, uint64_t off, uint64_t len) {
  struct flock fl{};
  fl.l_type = F_WRLCK;
  fl.l_whence = SEEK_SET;
  fl.l_start = off;
  fl.l_len = len;
  if (::fcntl(fd, F_OFD_SETLK, &fl) < 0) return errno == EAGAIN || errno == EACCES ? -EBUSY : -errno;
  return 0;
}

// Reads the shard table (synchronously). No table: one store.
int read_table(int fd, ShardTable* t) {
  rt::AlignedBuf b(kBlock);
  if (::pread(fd, b.data(), kBlock, 0) != ssize_t(kBlock)) return -EIO;
  uint64_t magic;
  std::memcpy(&magic, b.data(), 8);
  if (magic != kShardMagic) {
    *t = ShardTable{};
    return 0;
  }
  uint32_t c;
  std::memcpy(&t->shards, b.data() + 8, 4);
  std::memcpy(&t->region, b.data() + 12, 8);
  std::memcpy(&c, b.data() + 20, 4);
  if (crc(b.data(), 20) != c || t->shards == 0 || t->region == 0) return -EINVAL;
  return 0;
}
}  // namespace

int Store::shards(const std::string& path, unsigned* n, std::string* err) {
  int fd = open_device(path, false);
  if (fd < 0) {
    *err = path + ": " + std::strerror(-fd);
    return fd;
  }
  ShardTable t;
  int r = read_table(fd, &t);
  ::close(fd);
  if (r < 0) {
    *err = path + ": bad shard table";
    return r;
  }
  *n = t.shards;
  return 0;
}

// One store in [base, base + size) of fd.
static rt::Task<int> mkfs_region(int fd, uint64_t base, uint64_t size, StoreOptions opts);

// Each shard's checkpoint slot size, for shards of `region` bytes.
static uint64_t ckpt_slot_bytes(const StoreOptions& opts, uint64_t region, unsigned shards) {
  // The slot's length field and Ceph's bufferlists count in 32 bits.
  constexpr uint64_t kMax = 2ull << 30;
  uint64_t n = opts.ckpt_slot_size;
  if (n == 0) {
    // An extent takes 32 bytes of index, 40 with csums: about 1/100 of the
    // data when all of it is in 4 KiB pieces. The rest is for names, attrs
    // and omap.
    n = std::max<uint64_t>({region / 64, (256ull << 20) / shards, 32ull << 20});
    n = std::min(n, region / 8);
  } else if (shards > 1) {
    n = std::min(std::max<uint64_t>(n / shards, 32 << 20), region / 8);
  }
  return std::min(n, kMax);
}

rt::Task<int> Store::mkfs(const std::string& path, uint64_t size, StoreOptions opts,
                          unsigned shards) {
  int fd = open_device(path, true);
  if (fd < 0) co_return fd;
  if (int r = lock_range(fd, 0, 0); r < 0) {
    ::close(fd);
    co_return r;
  }
  struct stat st;
  fstat(fd, &st);
  if (S_ISREG(st.st_mode)) {
    if (posix_fallocate(fd, 0, size) != 0) {
      ::close(fd);
      co_return -ENOSPC;
    }
  } else {
    size = lseek(fd, 0, SEEK_END);
  }
  size = size / kBlock * kBlock;
  int rc = 0;
  if (shards <= 1) {
    opts.ckpt_slot_size = ckpt_slot_bytes(opts, size, 1);
    rc = co_await mkfs_region(fd, 0, size, opts);
  } else {
    // Regions of 1 MiB multiples. Each shard holds about 1/shards of the
    // objects: its log and checkpoint slots shrink with it.
    uint64_t region = (size - kShardTable) / shards / kShardTable * kShardTable;
    StoreOptions o = opts;
    uint64_t log = opts.log_size ? opts.log_size : size / 8;
    o.log_size = std::min(std::max<uint64_t>(log / shards, 64 << 20), region / 4);
    o.ckpt_slot_size = ckpt_slot_bytes(opts, region, shards);
    for (unsigned i = 0; i < shards && rc == 0; ++i)
      rc = co_await mkfs_region(fd, kShardTable + i * region, region, o);
    if (rc == 0) {
      rt::AlignedBuf b(kBlock);
      std::memset(b.data(), 0, kBlock);
      uint32_t n = shards;
      std::memcpy(b.data(), &kShardMagic, 8);
      std::memcpy(b.data() + 8, &n, 4);
      std::memcpy(b.data() + 12, &region, 8);
      uint32_t c = crc(b.data(), 20);
      std::memcpy(b.data() + 20, &c, 4);
      if (::pwrite(fd, b.data(), kBlock, 0) != ssize_t(kBlock)) rc = errno ? -errno : -EIO;
    }
  }
  if (rc == 0) rc = ::fsync(fd) < 0 ? -errno : 0;
  ::close(fd);
  co_return rc;
}

static rt::Task<int> mkfs_region(int fd, uint64_t base, uint64_t size, StoreOptions opts) {
  auto impl = std::make_unique<Store::Impl>();
  impl->fd = fd;
  impl->base = base;
  impl->opts = opts;
  impl->cache.set_limit(opts.cache_bytes);
  impl->cache.set_shared(opts.shared_index);
  impl->colls_tracked = true;
  auto& sb = impl->sb;
  sb.store_id = std::random_device{}() | uint64_t(std::random_device{}()) << 32;
  sb.dev_size = size;
  sb.ckpt_size = rt::align_up(opts.ckpt_slot_size);
  sb.ckpt_off[0] = kBlock;
  sb.ckpt_off[1] = kBlock + sb.ckpt_size;
  sb.log_off = kBlock + 2 * sb.ckpt_size;
  sb.log_size = rt::align_up(opts.log_size ? opts.log_size : size / 8);
  sb.data_off = sb.log_off + sb.log_size;
  if (sb.data_off + 16 * kBlock > size) co_return -ENOSPC;
  sb.data_size = size - sb.data_off;

  ceph::bufferlist bl;
  sb.encode(bl);
  rt::AlignedBuf b(kBlock);
  uint32_t len = bl.length(), c = bl.crc32c(-1);
  std::memcpy(b.data(), &len, 4);
  std::memcpy(b.data() + 4, &c, 4);
  bl.begin().copy(len, b.data() + 8);
  // Empty checkpoint in slot A: generation 1, log starts at lsn 1, pos 0.
  impl->gen = 1;
  int rc = co_await impl->write_checkpoint(0, 1, 1, 0, co_await impl->encode_index());
  if (rc == 0) {
    // Invalidate slot B (an old checkpoint of a previous store).
    rt::AlignedBuf zero(kBlock);
    rc = co_await impl->pwrite_all(zero.data(), kBlock, sb.ckpt_off[1]);
  }
  if (rc == 0) rc = co_await impl->pwrite_all(b.data(), kBlock, 0);
  impl->fd = -1;  // the caller's
  co_return rc;
}

rt::Task<std::unique_ptr<Store>> Store::open(const std::string& path, StoreOptions opts,
                                             std::string* err, unsigned shard) {
  auto impl = std::make_unique<Impl>();
  impl->path = path;
  impl->opts = opts;
  impl->cache.set_limit(opts.cache_bytes);
  impl->cache.set_shared(opts.shared_index);
  impl->fd = open_device(path, false);
  if (impl->fd < 0) {
    *err = path + ": " + std::strerror(-impl->fd);
    co_return nullptr;
  }
  ShardTable table;
  if (read_table(impl->fd, &table) < 0) {
    *err = path + ": bad shard table";
    ::close(impl->fd);
    co_return nullptr;
  }
  if (shard >= table.shards) {
    *err = path + ": no shard " + std::to_string(shard) + " (the store has " +
           std::to_string(table.shards) + ")";
    ::close(impl->fd);
    co_return nullptr;
  }
  impl->base = table.base(shard);
  if (int r = lock_range(impl->fd, impl->base, 1); r < 0) {
    *err = path + (table.shards > 1 ? " shard " + std::to_string(shard) : std::string()) + ": " +
           (r == -EBUSY ? std::string("in use by another process") : std::string(std::strerror(-r)));
    ::close(impl->fd);
    co_return nullptr;
  }
  Store* s = new Store(std::move(impl));
  std::unique_ptr<Store> store(s);
  Impl& m = *s->impl_;

  rt::AlignedBuf b(kBlock);
  if (co_await m.pread_all(b.data(), kBlock, 0) < 0) {
    *err = "cannot read the superblock";
    co_return nullptr;
  }
  uint32_t len, c;
  std::memcpy(&len, b.data(), 4);
  std::memcpy(&c, b.data() + 4, 4);
  ceph::bufferlist bl;
  if (len > kBlock - 8 || crc(b.data() + 8, len) != c) {
    *err = "no nvosd store here (run mkfs)";
    co_return nullptr;
  }
  bl.append(b.data() + 8, len);
  auto p = bl.cbegin();
  if (!m.sb.decode(p)) {
    *err = "bad superblock";
    co_return nullptr;
  }

  // Newest valid checkpoint.
  auto a = co_await m.read_checkpoint(0);
  auto bb = co_await m.read_checkpoint(1);
  if (!a.valid && !bb.valid) {
    *err = "no valid checkpoint";
    co_return nullptr;
  }
  auto& ck = (!bb.valid || (a.valid && a.seq > bb.seq)) ? a : bb;
  m.ckpt_slot = &ck == &a ? 0 : 1;
  m.ckpt_seq = ck.seq;
  m.gen = ck.gen;
  m.next_lsn = ck.lsn;
  m.head_v = m.tail_v = ck.tail;
  m.nblocks = m.sb.data_size / kBlock;
  m.bitmap.assign((m.nblocks + 63) / 64, 0);
  m.reset_chunks();
  try {
    auto ip = ck.index.cbegin();
    if (ck.format >= 3)
      m.decode_index_stream(ip, ck.format >= 4);
    else
      m.decode_index(ip, ck.format == 2);
  } catch (const ceph::buffer::error& e) {
    *err = std::string("corrupt checkpoint: ") + e.what();
    co_return nullptr;
  }
  for (auto& [oid, on] : m.objects)
    for (auto& [off, e] : on.extents) m.mark_used(e);

  while (co_await m.replay_one()) {
  }
  // Replaying onto a fuzzy checkpoint can drop and re-take an allocation's
  // last reference (queueing it to be freed while in use): rebuild the
  // allocation state from the final index. Nothing references the blocks
  // left free, and the checkpoint below is written before any new commit.
  m.rebuild_alloc();
  m.index_bytes = 0;
  for (auto& [oid, on] : m.objects)
    m.index_bytes += Impl::object_bytes(oid) + Impl::content_bytes(on);
  for (auto& [cid, bits] : m.colls) m.index_bytes += Impl::coll_bytes(cid);
  m.written.advance(m.next_lsn);
  m.durable.advance(m.next_lsn);
  m.tail_moved.advance(m.tail_v);

  // New generation: records written from now on cannot be confused with
  // stale records of the previous mount that lie beyond the replayed end.
  ++m.gen;
  co_await m.checkpoint();
  if (m.failed) {
    *err = "cannot write a checkpoint";
    // (A store filled by a version that did not check.)
    if (m.index_bytes > m.index_max())
      *err += ": the index (" + std::to_string(m.index_bytes) + " bytes) does not fit its slot (" +
              std::to_string(m.index_max()) + ")";
    co_return nullptr;
  }
  co_return store;
}

rt::Task<int> Store::commit(Txn txn) { co_return co_await impl_->commit(std::move(txn)); }

rt::Task<int> Store::read(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
  co_return co_await impl_->read(o, off, len, out);
}

rt::Task<int> Store::read_verify(const hobject_t& o, ceph::bufferlist* out) {
  co_return co_await impl_->read_verify(o, out);
}

int64_t Store::disk_offset(const hobject_t& o, uint64_t off) const {
  const Onode* on = lookup(o);
  if (!on) return -1;
  auto e = on->extents.upper_bound(off);
  if (e == on->extents.begin()) return -1;
  --e;
  if (off >= e->first + e->second.len) return -1;
  return int64_t(impl_->base + e->second.alloc + e->second.skip + (off - e->first));
}

int Store::read_now(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
  auto it = impl_->objects.find(o);
  if (it == impl_->objects.end()) return -ENOENT;
  const Onode& on = it->second;
  if (off >= on.size) return 0;
  len = std::min(len, on.size - off);
  ceph::bufferptr result = ceph::buffer::create(len);
  std::memset(result.c_str(), 0, len);
  auto e = on.extents.lower_bound(off);
  if (e != on.extents.begin()) {
    auto prev = std::prev(e);
    if (prev->first + prev->second.len > off) e = prev;
  }
  for (; e != on.extents.end() && e->first < off + len; ++e) {
    uint64_t lo = std::max(off, e->first);
    uint64_t hi = std::min(off + len, e->first + e->second.len);
    uint64_t disk = e->second.alloc + e->second.skip + (lo - e->first);
    uint64_t a = disk / kBlock * kBlock;
    uint64_t b = rt::align_up(disk + (hi - lo));
    rt::AlignedBuf buf(b - a);
    ssize_t k = ::pread(impl_->fd, buf.data(), b - a, impl_->base + a);
    if (k != ssize_t(b - a)) return k < 0 ? -errno : -EIO;
    std::memcpy(result.c_str() + (lo - off), buf.data() + (disk - a), hi - lo);
  }
  out->append(std::move(result));
  return 0;
}

const Onode* Store::lookup(const ghobject_t& o) const {
  auto it = impl_->objects.find(o);
  return it == impl_->objects.end() ? nullptr : &it->second;
}

std::vector<hobject_t> Store::list_range(const hobject_t& begin, const hobject_t& end,
                                         uint32_t max, hobject_t* next) const {
  std::vector<hobject_t> out;
  const ghobject_t gend(end);
  auto it = impl_->objects.lower_bound(ghobject_t(begin));
  for (; it != impl_->objects.end() && it->first < gend && out.size() < max; ++it)
    if (it->first.is_no_gen() && it->first.is_no_shard()) out.push_back(it->first.hobj);
  *next = (it != impl_->objects.end() && it->first < gend) ? it->first.hobj : end;
  return out;
}

std::vector<coll_t> Store::list_collections() const {
  std::vector<coll_t> out;
  for (auto& [c, bits] : impl_->colls) out.push_back(c);
  return out;
}

bool Store::collection_exists(const coll_t& c) const { return impl_->colls.count(c) > 0; }

int Store::collection_bits(const coll_t& c) const {
  auto it = impl_->colls.find(c);
  return it == impl_->colls.end() ? -ENOENT : it->second;
}

int Store::collection_list(const coll_t& c, const ghobject_t& start, const ghobject_t& end, uint32_t max,
                           std::vector<ghobject_t>* out, ghobject_t* next) const {
  auto ci = impl_->colls.find(c);
  if (ci == impl_->colls.end()) return -ENOENT;
  *next = ghobject_t::get_max();
  if (start.is_max() || start.hobj.is_max()) return 0;
  // The ranges are in order (a temp pool sorts below its pool).
  for (auto& [rs, re] : coll_ranges(c, ci->second)) {
    const ghobject_t& lo = start < rs ? rs : start;
    const ghobject_t& hi = end < re ? end : re;
    auto it = impl_->objects.lower_bound(lo);
    for (; it != impl_->objects.end() && it->first < hi; ++it) {
      if (out->size() >= max) {
        *next = it->first;
        return 0;
      }
      out->push_back(it->first);
    }
    // As BlueStore: an object named `end` is where the next listing starts.
    if (it != impl_->objects.end() && it->first == end) {
      *next = end;
      return 0;
    }
  }
  return 0;
}

rt::Task<Store::FsckReport> Store::fsck(bool deep, bool repair) {
  co_return co_await impl_->fsck(deep, repair);
}

rt::Task<void> Store::checkpoint() { co_await impl_->checkpoint(); }

rt::Task<void> Store::close() {
  co_await impl_->checkpoint();
  *impl_->alive = false;
  ::close(impl_->fd);
  impl_->fd = -1;
}

double Store::used_ratio() const {
  const Impl& m = *impl_;
  double data = m.nblocks ? double(m.used_blocks) / double(m.nblocks) : 0;
  double index = m.index_soft_max() ? double(m.index_bytes) / double(m.index_soft_max()) : 0;
  return std::min(1.0, std::max(data, index));
}

StoreStats Store::stats() const {
  const Impl& m = *impl_;
  StoreStats s;
  s.objects = m.objects.size();
  s.data_bytes_total = m.sb.data_size;
  s.data_bytes_used = m.used_blocks * kBlock;
  s.index_bytes = m.index_bytes;
  s.index_bytes_max = m.index_soft_max();
  s.alloc_full_scans = m.alloc_full_scans;
  for (auto c : m.chunk_cls) (c == Impl::kSmallChunk ? s.small_chunks : c == Impl::kLargeChunk ? s.large_chunks : s.free_chunks)++;
  s.read_buf_allocs = m.read_bufs->allocs();
  s.cache_hits = m.cache_hits + m.shared_cache_hits.load(std::memory_order_relaxed);
  s.read_crc_errors = m.read_crc_errors;
  s.cache_misses = m.cache_misses;
  s.cache_bytes = m.cache.bytes();
  s.log_used = m.head_v - m.tail_v;
  s.log_size = m.sb.log_size;
  s.next_lsn = m.next_lsn;
  s.durable_lsn = m.durable.value();
  s.checkpoints = m.checkpoints;
  s.ckpt_retakes = m.ckpt_retakes;
  s.last_ckpt_bytes = m.last_ckpt_bytes;
  s.last_ckpt_us = m.last_ckpt_us;
  s.replayed_records = m.replayed;
  s.flushes = m.flushes;
  s.split_writes = m.split_writes;
  s.log_waits = m.log_waits;
  s.log_wait_us = m.log_wait_us;
  return s;
}

}  // namespace nvosd::store
