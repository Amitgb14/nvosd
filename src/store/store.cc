#include "store/store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <iostream>
#include <list>
#include <unordered_map>
#include <atomic>
#include <chrono>
#include <optional>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <random>
#include <ranges>
#include <set>
#include <sstream>
#include <utility>

#include "common/deleter.h"
#include "include/buffer_raw.h"
#include "include/crc32c.h"
#include "include/encoding.h"
#include "rt/aligned.h"
#include "store/extent.h"
#include "store/index.h"
#include "store/staged.h"

namespace nvosd::store {

namespace {

// Calls that wait for the disk on this thread. What watches the reactor sees them.
namespace disk {
ssize_t pread(int fd, void* buf, size_t n, off_t off) {
  rt::Reactor::Blocking b(rt::IoKind::kRead);
  return ::pread(fd, buf, n, off);
}
ssize_t pwrite(int fd, const void* buf, size_t n, off_t off) {
  rt::Reactor::Blocking b(rt::IoKind::kWrite);
  return ::pwrite(fd, buf, n, off);
}
int fdatasync(int fd) {
  rt::Reactor::Blocking b(rt::IoKind::kFlush);
  return ::fdatasync(fd);
}
int fsync(int fd) {
  rt::Reactor::Blocking b(rt::IoKind::kFlush);
  return ::fsync(fd);
}
}  // namespace disk

constexpr uint64_t kBlock = 4096;
constexpr uint64_t kSbMagic = 0x3142535344564f4eull;    // "NVODSSB1"
constexpr uint64_t kCkptMagic1 = 0x3154504b43564f4eull;  // "NVOCKPT1" (no omap)
constexpr uint64_t kCkptMagic2 = 0x3254504b43564f4eull;  // "NVOCKPT2"
constexpr uint64_t kCkptMagic3 = 0x3354504b43564f4eull;  // "NVOCKPT3" (fuzzy, streamed)
constexpr uint64_t kCkptMagic4 = 0x3454504b43564f4eull;  // "NVOCKPT4" (3, ghobject_t keys)
constexpr uint64_t kCkptMagic5 = 0x3554504b43564f4eull;  // "NVOCKPT5" (4, per-4 KiB csums)
constexpr uint64_t kCkptMagic6 = 0x3654504b43564f4eull;  // "NVOCKPT6" (5, csums of a piece's blocks only)
constexpr uint64_t kCkptMagic7 = 0x3754504b43564f4eull;  // "NVOCKPT7" (the index is a tree: a header and the bitmap)
constexpr uint64_t kCkptMagic8 = 0x3854504b43564f4eull;  // "NVOCKPT8" (7, references counted by block)
constexpr uint64_t kCkptMagic = 0x3954504b43564f4eull;   // "NVOCKPT9" (8, a list of parts, records with kRecSafe)
constexpr int kFormat = 9;
constexpr uint64_t kRecMagic = 0x3143455244564f4eull;   // "NVODREC1"
constexpr uint32_t kRecWrap = 1;
// The record names objects by ghobject_t (encode_oid); records without it,
// from stores made before, by hobject_t.
constexpr uint32_t kRecGhobj = 2;
// The payload begins with a u64: all records below this number were durable, with their data,
// when this one was made (since format 9). See Store::Impl::find_safe().
constexpr uint32_t kRecSafe = 4;

uint64_t blocks_for(uint64_t bytes) { return (bytes + kBlock - 1) / kBlock; }
uint32_t crc(const char* p, size_t n) { return ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(p), n); }

// The first MiB of a device, and of each shard's region, is kept for the
// superblock (or the shard table) at its start and a copy in its last block.
// The third copy is in the last block of all. Neither the checkpoints, nor the
// log, nor the data are ever there. They are written by mkfs, and by fsck with
// repair; stores made before they were have the first only (copies == 0), and
// something else in the other places.
constexpr uint64_t kReserved = 1 << 20;
constexpr uint64_t kNearCopy = kReserved - kBlock;
std::array<uint64_t, 3> copy_places(uint64_t size) { return {0, kNearCopy, size - kBlock}; }

struct Superblock {
  uint64_t store_id = 0;
  uint64_t dev_size = 0;
  uint64_t ckpt_off[2] = {0, 0};
  uint64_t ckpt_size = 0;
  uint64_t log_off = 0, log_size = 0;
  uint64_t data_off = 0, data_size = 0;
  // Since there are copies. Older builds do not read what follows.
  uint32_t copies = 0;     // besides the first
  uint64_t device_id = 0;  // a shard's: that of its shard table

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
    encode(copies, bl);
    encode(device_id, bl);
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
    if (p.end()) return true;
    decode(copies, p);
    decode(device_id, p);
    return true;
  }
  // Was block `b`, damaged since, this very superblock? The magic number and
  // the store's id are still there.
  bool same(const char* b) const {
    return std::memcmp(b + 8, &kSbMagic, 8) == 0 && std::memcmp(b + 16, &store_id, 8) == 0;
  }
  // As it is on the disk: [u32 len][u32 crc][the fields], then zeros.
  rt::AlignedBuf block() const {
    ceph::bufferlist bl;
    encode(bl);
    rt::AlignedBuf b(kBlock);
    const uint32_t len = bl.length(), c = bl.crc32c(-1);
    std::memcpy(b.data(), &len, 4);
    std::memcpy(b.data() + 4, &c, 4);
    bl.begin().copy(len, b.data() + 8);
    return b;
  }
  static std::optional<Superblock> parse(const char* b) {
    uint32_t len, c;
    std::memcpy(&len, b, 4);
    std::memcpy(&c, b + 4, 4);
    if (len > kBlock - 8 || crc(b + 8, len) != c) return {};
    ceph::bufferlist bl;
    bl.append(b + 8, len);
    Superblock sb;
    try {
      auto p = bl.cbegin();
      if (!sb.decode(p)) return {};
    } catch (const ceph::buffer::error&) {
      return {};
    }
    return sb;
  }
  static size_t used(const char* b) {  // bytes of the block that say something
    uint32_t len;
    std::memcpy(&len, b, 4);
    return 8 + std::min<size_t>(len, kBlock - 8);
  }
};

// The shard table: a device split into regions, one store each (one per
// OSD core). At offset 0, in place of a store's superblock; a device
// without it holds one store at offset 0 (the format before shards).
constexpr uint64_t kShardMagic = 0x3144524148535644ull;  // "DVSHARD1"

struct ShardTable {
  uint32_t shards = 1;
  uint64_t region = 0;     // bytes per region (0: one store, the whole device)
  uint64_t device_id = 0;  // in its shards' superblocks too; 0: made before there were copies
  uint64_t dev_size = 0;   // the last copy is in its last block
  uint64_t base(unsigned i) const { return region ? kReserved + i * region : 0; }

  static constexpr size_t kUsed = 44;
  // [magic][shards][region][crc of these], all older builds read, then
  // [device_id][dev_size][crc of all].
  rt::AlignedBuf block() const {
    rt::AlignedBuf b(kBlock);
    std::memcpy(b.data(), &kShardMagic, 8);
    std::memcpy(b.data() + 8, &shards, 4);
    std::memcpy(b.data() + 12, &region, 8);
    uint32_t c = crc(b.data(), 20);
    std::memcpy(b.data() + 20, &c, 4);
    std::memcpy(b.data() + 24, &device_id, 8);
    std::memcpy(b.data() + 32, &dev_size, 8);
    c = crc(b.data(), 40);
    std::memcpy(b.data() + 40, &c, 4);
    return b;
  }
  // As Superblock::same(): the magic number and the device's id.
  bool same(const char* b) const { return has_magic(b) && std::memcmp(b + 24, &device_id, 8) == 0; }
  static bool has_magic(const char* b) { return std::memcmp(b, &kShardMagic, 8) == 0; }
  static std::optional<ShardTable> parse(const char* b) {
    if (!has_magic(b)) return {};
    ShardTable t;
    uint32_t c, c2;
    std::memcpy(&t.shards, b + 8, 4);
    std::memcpy(&t.region, b + 12, 8);
    std::memcpy(&c, b + 20, 4);
    if (crc(b, 20) != c || t.shards == 0 || t.region == 0) return {};
    std::memcpy(&t.device_id, b + 24, 8);
    std::memcpy(&t.dev_size, b + 32, 8);
    std::memcpy(&c2, b + 40, 4);
    if (t.device_id == 0 && t.dev_size == 0 && c2 == 0) return t;  // an older build's
    if (crc(b, 40) != c2 || t.device_id == 0) return {};
    return t;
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
  // Since format 7, whose checkpoints are the index at one moment, replay
  // starts from just the state the records were made in, and these say what
  // to do: copy an object, a part of one, or call it by another name.
  // (rClone and rCloneRange are only read, from stores made before.)
  rCloneOf, rCloneRangeOf, rRename,
};
constexpr uint64_t kInlinePerRecord = 64 << 10;  // inline data in one record

// One recorded op, decoded.
struct RecOp {
  uint8_t kind = 0;
  ghobject_t oid;    // rCloneOf, rCloneRangeOf, rRename: the source
  ghobject_t oid2;   // and the destination
  uint64_t off = 0;  // write offset, truncate size, version
  uint64_t len = 0, off2 = 0;  // rCloneRangeOf: length, destination offset
  Extent e;          // rWrite
  std::string name, name2;
  ceph::bufferlist data;
  std::map<std::string, ceph::bufferlist> kv;
  std::shared_ptr<Onode> state;  // rClone, rCloneRange (kv: rClone's omap)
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
void decode_extent(Extent& e, ceph::bufferlist::const_iterator& p, CsumShare* share = nullptr) {
  using ceph::decode;
  e = Extent();
  decode(e.alloc, p);
  decode(e.alloc_blocks, p);
  decode(e.skip, p);
  decode(e.len, p);
  decode(e.crc, p);
  const uint32_t has = e.alloc_blocks & (kHasCsums | kPieceCsums);
  if (!has) return;
  e.alloc_blocks &= ~has;
  if (e.alloc_blocks == 0 || uint64_t(e.skip) + e.len > uint64_t(e.alloc_blocks) * kBlock)
    throw ceph::buffer::malformed_input("bad extent");
  auto v = csum_room(e, share);
  e.csums = v;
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

// Are these what was written to blocks [first, first + n) of e's allocation?
// Several blocks from before format 5, not all of them: cannot be told (so
// reads take what blocks_used() says).
bool blocks_good(const Extent& e, uint64_t first, uint64_t n, const char* p) {
  if (first == 0 && n == e.alloc_blocks) return crc(p, n * kBlock) == e.crc;
  if (!e.csums) return true;
  const auto& cs = *e.csums;
  for (uint64_t k = first; k < first + n; ++k, p += kBlock)
    if (ceph_crc32c(k ? cs[k - 1] : uint32_t(-1), reinterpret_cast<const unsigned char*>(p), kBlock) != cs[k])
      return false;
  return true;
}

// The checksums, in *part, of blocks [first, first + n) of e's allocation (at
// p, as read), which get an allocation of their own. `good`: all of it is as it
// was written. If not, each block that is not, or cannot be told, gets a
// checksum its data does not have: it stays bad, and the others can be read.
void checksum_part(const Extent& e, uint32_t first, uint32_t n, const char* p, bool good, Extent& part) {
  auto v = std::make_shared<std::vector<uint32_t>>(n);
  uint32_t c = uint32_t(-1);
  for (uint32_t k = 0; k < n; ++k, p += kBlock) {
    c = ceph_crc32c(c, reinterpret_cast<const unsigned char*>(p), kBlock);
    if (!good && !(e.csums && blocks_good(e, first + k, 1, p))) c = ~c;
    (*v)[k] = c;
  }
  part.crc = c;
  if (n > 1) part.csums = std::move(v);
}

// How many pieces use each block, for a walk over all objects: a bit for a
// block that one does, a number only where more do.
class BlockCounts {
 public:
  static constexpr uint32_t kGroup = Index::kRefGroup;
  explicit BlockCounts(uint64_t blocks) : used_((blocks + kGroup - 1) / kGroup * (kGroup / 64), 0) {}
  // True if no piece used [b, b + n) before.
  bool add(uint64_t b, uint64_t n) {
    bool fresh = true;
    for (; n; ++b, --n) {
      uint64_t& w = used_[b / 64];
      const uint64_t m = 1ull << (b % 64);
      if (w & m) {
        uint32_t& c = more_[b / kGroup][b % kGroup];
        c = std::max(c, 1u) + 1;
        fresh = false;
      }
      w |= m;
    }
    return fresh;
  }
  bool used(uint64_t b) const { return used_[b / 64] >> (b % 64) & 1; }
  bool shared(uint64_t b) const {
    auto it = more_.find(b / kGroup);
    return it != more_.end() && it->second[b % kGroup] > 1;
  }
  uint64_t groups() const { return used_.size() / (kGroup / 64); }
  bool any(uint64_t group) const { return used_[group * 2] || used_[group * 2 + 1]; }
  static_assert(kGroup == 128);
  // As Index::refs() has them.
  Index::Refs of(uint64_t group) const {
    auto it = more_.find(group);
    return it == more_.end() ? Index::Refs{} : it->second;
  }
  const std::map<uint64_t, Index::Refs>& more() const { return more_; }

 private:
  std::vector<uint64_t> used_;
  std::map<uint64_t, Index::Refs> more_;
};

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
  void set_limit(uint64_t limit) {
    auto l = lock();
    limit_ = limit;
    while (bytes_ > limit_) erase(by_disk_.find(lru_.front()));
  }
  // Used from other threads too (Store::read_cached): every call locks.
  void set_shared(bool shared) { shared_ = shared; }

  // The cached buffer holding [disk, disk + n), or false. used: it is the newest now.
  bool get(uint64_t disk, uint64_t n, ceph::bufferptr* bp, uint64_t* from, bool used = true) {
    auto l = lock();
    if (by_disk_.empty()) return false;
    auto it = by_disk_.upper_bound(disk);
    if (it == by_disk_.begin()) return false;
    --it;
    if (it->first + it->second.bp.length() < disk + n) return false;
    if (used) lru_.splice(lru_.end(), lru_, it->second.lru);
    *bp = it->second.bp;
    *from = disk - it->first;
    return true;
  }
  void put(uint64_t disk, const ceph::bufferptr& bp) {
    uint64_t n = bp.length();
    auto l = lock();
    if (n == 0 || n > limit_ / 8) return;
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

// The long free runs of a store's data region (kMin blocks or more), by start
// (to merge neighbours when blocks are freed) and by (length, start) (best
// fit, and the longest). Kept in step with the allocation bitmap, which stays
// the truth and has the shorter runs too: on a fragmented store those are
// many, and would take far more memory than the bitmap.
class FreeRuns {
 public:
  static constexpr uint64_t kMin = 64;  // 256 KiB
  void clear() {
    by_off_.clear();
    by_size_.clear();
  }
  // The lowest of the smallest runs of at least n blocks, or UINT64_MAX.
  uint64_t best_fit(uint64_t n) const {
    auto it = by_size_.lower_bound({n, 0});
    return it == by_size_.end() ? UINT64_MAX : it->second;
  }
  // The longest run (the lowest of them): start and length; {0, 0} if none.
  std::pair<uint64_t, uint64_t> longest() const {
    if (by_size_.empty()) return {0, 0};
    uint64_t len = std::prev(by_size_.end())->first;
    return {by_size_.lower_bound({len, 0})->second, len};
  }
  void add(uint64_t b, uint64_t n) {
    if (n < kMin) return;
    by_off_[b] = n;
    by_size_.insert({n, b});
  }
  // [b, b+n) is in use.
  void use(uint64_t b, uint64_t n) {
    const uint64_t e = b + n;
    auto it = by_off_.upper_bound(b);
    if (it != by_off_.begin()) --it;
    while (it != by_off_.end() && it->first < e) {
      const uint64_t s0 = it->first, e0 = s0 + it->second;
      auto nx = std::next(it);
      if (e0 > b) {
        del(it);
        if (s0 < b) add(s0, b - s0);
        if (e0 > e) add(e, e0 - e);
      }
      it = nx;
    }
  }
  // [b, b+n) is free: one run with what is free around it. is_free(i) says
  // whether block i of [0, end) is, for the runs not kept here.
  template <typename F>
  void free(uint64_t b, uint64_t n, uint64_t end, F is_free) {
    use(b, n);  // (what was free of it already)
    uint64_t s = b, e = b + n;
    auto it = by_off_.upper_bound(b);
    if (it != by_off_.end() && it->first == e) {
      e += it->second;
      it = del(it);
    } else {
      while (e < end && is_free(e)) ++e;
    }
    if (it != by_off_.begin() && std::prev(it)->first + std::prev(it)->second == s) {
      s = std::prev(it)->first;
      del(std::prev(it));
    } else {
      while (s > 0 && is_free(s - 1)) --s;
    }
    use(s, e - s);  // (parts a caller has yet to report)
    add(s, e - s);
  }
  bool operator==(const FreeRuns& o) const { return by_off_ == o.by_off_; }

 private:
  std::map<uint64_t, uint64_t>::iterator del(std::map<uint64_t, uint64_t>::iterator it) {
    by_size_.erase({it->second, it->first});
    return by_off_.erase(it);
  }
  std::map<uint64_t, uint64_t> by_off_;
  std::set<std::pair<uint64_t, uint64_t>> by_size_;
};

}  // namespace

thread_local CommitProf g_commit_prof;
thread_local ReadProf g_read_prof;
bool g_store_prof_on = getenv("NVOSD_LAT") != nullptr;

struct Store::Impl : Index::Io, std::enable_shared_from_this<Store::Impl> {
  std::string path;
  StoreOptions opts;
  // Held exclusively while the index changes, with opts.shared_index
  // (Store::share_index()). Never held across a co_await.
  mutable std::shared_mutex index_mu;
  std::unique_lock<std::shared_mutex> lock_index() {
    return opts.shared_index ? std::unique_lock(index_mu) : std::unique_lock<std::shared_mutex>();
  }
  // Open until the last task that uses the store ends.
  int fd = -1;
  ~Impl() override {
    if (fd >= 0) ::close(fd);
  }
  uint64_t base = 0;  // where this store starts on the device (its shard's region)
  Superblock sb;
  // This device's shard table, if it has copies: shard 0 looks after them.
  std::optional<ShardTable> table;
  rt::Reactor& r = rt::Reactor::current();

  Index index{*this};
  // Collections and their split bits. A store made before collections were
  // kept (colls_tracked false) has collections it never saw: commit() then
  // accepts ops on unknown ones rather than failing them.
  std::map<coll_t, int> colls;
  bool colls_tracked = false;

  // Allocation: one bit per block of the data region, which holds the data
  // and the index's pages.
  std::vector<uint64_t> bitmap;
  uint64_t nblocks = 0, used_blocks = 0;
  uint64_t meta_blocks = 0;  // of used_blocks, the index's
  // Free runs for large writes: outside small chunks (large_free), and
  // all of them (all_free, for when no run outside small chunks fits).
  FreeRuns large_free, all_free;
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
  uint64_t short_run = FreeRuns::kMin - 1, short_at = 0;  // longest_short()
  uint64_t split_writes = 0;  // writes put in pieces (fragmented free space)
  uint64_t split_moves = 0;   // and inline ones that a checkpoint did

  // Freed blocks. They can be written again once a checkpoint without them
  // is on disk (until then a crash goes back to an index that has them), and
  // no read that may still use them runs.
  struct Freed {
    uint64_t lsn, block;
    uint32_t n;
  };
  std::deque<Freed> pending_free;  // by the transactions since the last checkpoint, in lsn order
  uint64_t pending_free_blocks = 0;
  struct Batch {  // passed by a checkpoint, waiting for reads
    uint64_t epoch;
    uint64_t tail;  // the log before this position is free too
    std::vector<std::pair<uint64_t, uint32_t>> data, meta;
  };
  std::deque<Batch> limbo;
  uint64_t free_epoch = 0;           // of the newest batch
  std::map<uint64_t, int> reading;   // the reads running, by the epoch they started in
  // A read of blocks the index named when it started.
  class Reading {
   public:
    explicit Reading(Impl* s) : s_(s), epoch_(s->free_epoch) { ++s_->reading[epoch_]; }
    ~Reading() { end(); }
    Reading(const Reading&) = delete;
    void end() {
      if (!s_) return;
      if (auto it = s_->reading.find(epoch_); --it->second == 0) s_->reading.erase(it);
      std::exchange(s_, nullptr)->release_frees();
    }

   private:
    Impl* s_;
    uint64_t epoch_;
  };

  // The bitmap as of the last checkpoint: the blocks its index uses. What
  // each checkpoint saves of it: the pages that changed.
  std::vector<uint64_t> saved_bits;
  struct BitsChange {
    uint64_t block;
    uint32_t n;
    bool used;
  };
  std::vector<BitsChange> bits_changes;    // by the transactions since
  std::set<uint32_t> bits_dirty[2];        // pages of it to write to each slot
  std::vector<uint32_t> bits_crc[2];       // the crc32c of each slot's pages

  std::shared_ptr<ReadBufPool> read_bufs = std::make_shared<ReadBufPool>();
  DataCache cache;
  uint64_t cache_hits = 0, cache_misses = 0;
  std::atomic<uint64_t> shared_cache_hits{0};  // by read_cached(), on other threads
  uint64_t read_crc_errors = 0, read_io_errors = 0, reread_ok = 0;  // (StoreStats)
  uint64_t data_read = 0;  // bytes, of data blocks
  uint64_t most_reads = 0;

  // Errors that tests inject (Store::inject_data_error): how many reads are
  // still to fail, or -1 for all.
  struct Fault {
    ReadFault fault;
    int64_t left;
  };
  std::map<ghobject_t, Fault> data_faults;
  std::set<ghobject_t> mdata_faults;
  // For the index, whose pages are read on other threads too.
  mutable std::atomic<int64_t> index_faults{0};
  std::atomic<ReadFault> index_fault{ReadFault::kBadData};
  int64_t bad_read_at_open = -1;  // StoreOptions' until the store is open, then -1

  // Inline writes, whose data is still in the log: the objects that have
  // any. A checkpoint moves it all to the data region first.
  std::set<ghobject_t> inline_objects;
  // Where the record being applied keeps its inline data (rWriteInline).
  uint64_t inline_base = 0;
  uint64_t inline_blocks = 0;  // of data written inline since the last checkpoint
  bool hold = false;  // commits wait: a checkpoint moves the last inline data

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

  // Commits apply in the order they were called: callers (PG logs) rely on
  // it. Each takes a number; one that has to wait (for index pages, log
  // space, a checkpoint) holds up those after it, but not the loading of
  // the pages they need.
  uint64_t next_turn = 0;
  rt::Watermark turn;  // the number of the commit that may go on

  // Checkpoints.
  uint64_t ckpt_seq = 0;
  int ckpt_slot = 0;  // slot holding the newest valid checkpoint
  rt::Mutex ckpt_lock;
  bool ckpt_wanted = false;   // one is about to start
  bool ckpt_running = false;  // one has started, and is not over
  rt::Watermark progress;     // grows when a checkpoint has made room
  // Background tasks end soon after the store closes or goes away.
  std::shared_ptr<bool> alive = std::make_shared<bool>(true);
  bool idle_waiting = false;  // one idle_checkpoint() at most
  rt::Mutex staged_turn;      // store/staged.h
  uint64_t staged_left = 0;
  int staged_unknown = 0;
  std::multiset<uint64_t> staged_peaks;
  uint64_t checkpoints = 0, replayed = 0;
  uint64_t need_over = 0, needs = 0, need_reads = 0;
  uint64_t log_waits = 0, log_wait_us = 0;  // commits that waited for log space
  int paced = 0;                            // commits waiting now
  uint64_t memory_waits = 0, memory_wait_us = 0;  // ... for the memory of changes not saved yet
  uint64_t commits_done = 0, commits_beside_ckpt = 0, clone_commits = 0;  // as in StoreStats
  uint64_t turn_waits = 0, turn_wait_us = 0, index_waits = 0, index_wait_us = 0;
  uint64_t room_waits = 0, room_wait_us = 0;  // commits, and admit(), that waited for free space
  uint64_t commit_space_waits = 0, commit_space_wait_us = 0;  // ... of these the commits
  uint64_t room_waiting = 0;                  // ... and wait now
  uint64_t last_ckpt_bytes = 0, last_ckpt_us = 0;
  std::vector<std::pair<uint64_t, uint32_t>> new_pages;  // allocated by the checkpoint running
  // Blocks taken for pages to come, and not used yet.
  static constexpr uint32_t kPageRun = 16;
  uint64_t page_run = 0;
  uint32_t page_run_n = 0;
  bool page_runs = true;
  struct PageWrite {
    uint64_t off;
    rt::AlignedBuf buf;
  };
  std::vector<PageWrite> page_writes;  // not sent yet
  uint64_t page_write_bytes = 0, ckpt_bytes = 0;
  rt::Clock::time_point slice_start;
  bool failed = false;
  std::string failure;  // why it failed

  // A store of an older format being read: its whole index becomes the first
  // layer of a tree. Its records are replayed onto a state that may already
  // have some of them, so what uses each block is only worked out at the end
  // (finish_conversion()).
  bool converting = false;
  // What checkpoints are written as: 9, or 8 once to_format_8() has begun.
  int format = kFormat;

  // How far the log is past the checkpoint trigger, 0..1 (1 at 90% full).
  // The checkpoint runs in background slices; the fuller the log, the more
  // of the reactor it takes, so that under full load it frees log space
  // before commits must wait for it. The same for the memory of the changes.
  double ckpt_urgency() const {
    double fill = double(head_v - tail_v) / double(sb.log_size);
    double span = std::max(0.9 - opts.ckpt_at, 0.05);
    double log = (fill - opts.ckpt_at) / span;
    double mem = double(index.live_bytes()) / (live_allowed() + 1);  // at 1 commits wait for it
    return std::clamp(std::max(log, mem), 0.0, 1.0);
  }
  auto ckpt_yield() {
    double u = ckpt_urgency();
    return r.yield_idle(std::chrono::duration_cast<rt::Clock::duration>(rt::Reactor::kIdleMaxWait * (1.0 - u)));
  }
  uint64_t ckpt_slice_us_now() const { return uint64_t(opts.ckpt_slice_us * (1 + 7 * ckpt_urgency())); }
  // Changes in memory: a checkpoint starts at a quarter of the index's
  // memory, commits wait for it at half.
  uint64_t layer_start() const { return index.limit() / 4; }
  uint64_t layer_max() const { return index.limit() / 2; }
  // While a checkpoint runs, commits take the memory that is left in step
  // with its progress: slowed down a little all along, when it cannot keep
  // up, and not stopped for the rest of it once all is taken.
  double live_allowed() const {
    const double left = double(layer_max() - std::min(layer_max(), index.frozen_bytes()));
    return left * (0.25 + 0.75 * index.merge_part());
  }

  // ------------------------------------------------------------ helpers

  // No more I/O, and the device can be opened again.
  void shut() {
    *alive = false;
    struct flock fl{};
    fl.l_type = F_UNLCK;
    fl.l_whence = SEEK_SET;
    fl.l_start = off_t(base);
    fl.l_len = 1;
    ::fcntl(fd, F_OFD_SETLK, &fl);
  }

  uint64_t phys(uint64_t v) const { return sb.log_off + v % sb.log_size; }
  uint64_t block_of(uint64_t disk) const { return (disk - sb.data_off) / kBlock; }
  bool in_log(uint64_t alloc) const { return alloc >= sb.log_off && alloc < sb.log_off + sb.log_size; }

  // A write failed: the store stops. Wake every waiter; each sees `failed`.
  // `why`: for people; the first one stays.
  void fail_store(std::string why) {
    if (!failed) failure = std::move(why);
    failed = true;
    written.advance(UINT64_MAX);
    durable.advance(UINT64_MAX);
    progress.advance(UINT64_MAX);
  }

  using Write = StoreOptions::Write;
  // For tests: the first n bytes of a write, and then what was there before.
  rt::Task<int> cut_short(const char* buf, size_t len, uint64_t off, size_t n) {
    if (n == 0) co_return 0;
    rt::AlignedBuf b(len, rt::AlignedBuf::Uninit{});
    if (co_await r.pread(fd, b.data(), len, base + off) != long(len)) co_return -EIO;
    std::memcpy(b.data(), buf, n);
    co_return co_await r.pwrite(fd, b.data(), len, base + off) == long(len) ? 0 : -EIO;
  }
  rt::Task<uint64_t> let_through(Write what, size_t len) {
    uint64_t n = opts.cut_write(what, len);
    while (n == StoreOptions::kInFlight) {
      co_await r.sleep_for(std::chrono::microseconds(100));
      n = opts.cut_write(what, 0);
    }
    co_return n;
  }
  rt::Task<void> held_by_test() {
    while (opts.hold_ckpt && !failed && opts.hold_ckpt()) co_await r.sleep_for(std::chrono::microseconds(100));
  }
  rt::Task<int> pwrite_all(const char* buf, size_t len, uint64_t off, Write what) {
    if (!*alive) co_return -EBADF;  // (the file may be another's by now)
    if (opts.cut_write) {
      const uint64_t n = co_await let_through(what, len);
      if (n < len) co_return co_await cut_short(buf, len, off, n);
    }
    long res = co_await r.pwrite(fd, buf, len, base + off);
    co_return res == long(len) ? 0 : (res < 0 ? int(res) : -EIO);
  }
  rt::Task<int> pwritev_all(const std::vector<iovec>& v, uint64_t off) {
    if (!*alive) co_return -EBADF;
    size_t len = 0;
    for (auto& i : v) len += i.iov_len;
    if (opts.cut_write) {
      const uint64_t n = co_await let_through(Write::kCommit, len);
      if (n < len) {
        rt::AlignedBuf b(len, rt::AlignedBuf::Uninit{});
        size_t at = 0;
        for (auto& i : v) std::memcpy(b.data() + std::exchange(at, at + i.iov_len), i.iov_base, i.iov_len);
        co_return co_await cut_short(b.data(), len, off, n);
      }
    }
    long res = co_await r.pwritev(fd, v.data(), int(v.size()), base + off);
    co_return res == long(len) ? 0 : (res < 0 ? int(res) : -EIO);
  }
  rt::Task<int> pread_all(char* buf, size_t len, uint64_t off) {
    if (!*alive) co_return -EBADF;
    long res = co_await r.pread(fd, buf, len, base + off);
    if (bad_read_at_open >= 0 && bad_read_at_open-- == 0) buf[0] ^= 1;
    co_return res == long(len) ? 0 : (res < 0 ? int(res) : -EIO);
  }

  // ------------------------------------------------ data as it was written

  // A read of blocks u of e's allocation, for o, has returned rc. 0: buf has
  // them as they were written (or it is not asked: !check). 1: read them again.
  // Else what is wrong: -EILSEQ (not what was written), or the disk's error.
  // buf is no use then.
  int judge(const ghobject_t& o, const Extent& e, BlockRange u, char* buf, int rc, bool check, uint32_t tries) {
    if (!*alive) return -EBADF;
    if (!data_faults.empty())
      if (auto f = data_faults.find(o); f != data_faults.end()) {
        buf[0] ^= 1;
        if (f->second.fault == ReadFault::kError) {
          rc = -EIO;
          std::memset(buf, 0x5a, u.n * kBlock);  // (nothing came from the disk)
        }
        if (f->second.left > 0 && --f->second.left == 0) data_faults.erase(f);
      }
    if (rc == 0 && check) {
      const auto c0 = g_store_prof_on ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point();
      if (!blocks_good(e, u.first, u.n, buf)) rc = -EILSEQ;
      if (g_store_prof_on) g_read_prof.check_ns += (std::chrono::steady_clock::now() - c0).count();
    }
    if (rc == 0) {
      if (tries) ++reread_ok;
      return 0;
    }
    if (tries < opts.read_retries) return 1;
    ++(rc == -EILSEQ ? read_crc_errors : read_io_errors);
    return rc;
  }
  // The caller keeps the blocks from being written again (Reading), and *e.
  rt::Task<int> read_blocks(const ghobject_t& o, const Extent& e, BlockRange u, char* buf, bool check) {
    const uint64_t n = u.n * kBlock;
    for (uint32_t tries = 0;; ++tries) {
      data_read += n;
      const long got = co_await r.pread(fd, buf, n, base + e.alloc + u.first * kBlock);
      const int rc = judge(o, e, u, buf, got == long(n) ? 0 : got < 0 ? int(got) : -EIO, check, tries);
      if (rc <= 0) co_return rc;
    }
  }
  int read_blocks_now(const ghobject_t& o, const Extent& e, BlockRange u, char* buf, bool check) {
    const uint64_t n = u.n * kBlock;
    for (uint32_t tries = 0;; ++tries) {
      data_read += n;
      const ssize_t got = disk::pread(fd, buf, n, off_t(base + e.alloc + u.first * kBlock));
      const int rc = judge(o, e, u, buf, got == ssize_t(n) ? 0 : got < 0 ? -errno : -EIO, check, tries);
      if (rc <= 0) return rc;
    }
  }
  // What callers of the store get for it: the disk's own errors are many (a
  // bad sector can be -ENODATA), and clients know some of them as something else.
  static int read_error(int rc) { return rc == 0 || rc == -EBADF ? rc : -EIO; }
  // The blocks to read for bytes [skip, skip + len) of e's allocation.
  static BlockRange blocks_for_read(const Extent& e, uint64_t skip, uint64_t len, bool check) {
    if (check && !e.csums) return blocks_used(e);  // only all of them can be checked
    return {skip / kBlock, (skip + len + kBlock - 1) / kBlock - skip / kBlock};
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
      no_run_of = UINT64_MAX;  // the freed blocks may make a longer run
      short_run = FreeRuns::kMin - 1;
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
    if (v) all_free.use(b, n); else free_any(b, n);
    for (uint64_t c = c0; c < c1; ++c) {
      const uint64_t lo = std::max(b, c * kChunk), hi = std::min(b + n, (c + 1) * kChunk);
      const uint8_t was = before[c - c0], is = chunk_cls[c];
      if (was == kSmallChunk && is == kSmallChunk) continue;          // never in large_free
      if (was == kSmallChunk) free_large(c * kChunk, chunk_size(c));  // emptied: all free
      else if (is == kSmallChunk) large_free.use(c * kChunk, chunk_size(c));  // turned small
      else if (v) large_free.use(lo, hi - lo);
      else free_large(lo, hi - lo);
    }
#ifdef FX_CHECK
    fx_check();
#endif
  }
  void free_any(uint64_t b, uint64_t n) {
    all_free.free(b, n, nblocks, [this](uint64_t i) { return !bit(i); });
  }
  void free_large(uint64_t b, uint64_t n) {
    large_free.free(b, n, nblocks,
                    [this](uint64_t i) { return !bit(i) && chunk_cls[i / kChunk] != kSmallChunk; });
  }
  // From the bitmap and chunk classes.
  void fx_rebuild(FreeRuns* large, FreeRuns* all) const {
    large->clear();
    all->clear();
    uint64_t run = 0, lrun = 0;  // free blocks just before b; those outside small chunks
    for (uint64_t b = 0; b < nblocks;) {
      const bool small = chunk_cls[b / kChunk] == kSmallChunk;
      const uint64_t w = bitmap[b / 64];
      const uint64_t n = b % 64 == 0 && b + 64 <= nblocks && (w == 0 || w == ~0ull) ? 64 : 1;
      if (!bit(b)) {
        run += n;
        if (small) {
          large->add(b - lrun, lrun);
          lrun = 0;
        } else {
          lrun += n;
        }
      } else {
        all->add(b - run, run);
        large->add(b - lrun, lrun);
        run = lrun = 0;
      }
      b += n;
    }
    all->add(nblocks - run, run);
    large->add(nblocks - lrun, lrun);
  }
#ifdef FX_CHECK
  // Debug: the extents equal those rebuilt from the bitmap (sampled).
  void fx_check() {
    static uint64_t calls = 0;
    if (++calls % FX_CHECK) return;
    FreeRuns l, a;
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
      large_free.add(0, nblocks);
      all_free.add(0, nblocks);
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
      if (n < FreeRuns::kMin) {  // a shorter run, not kept there
        uint64_t b = find_run(0, nblocks, n, Area::kNotSmall);
        if (b == UINT64_MAX) b = find_run(0, nblocks, n, Area::kAny);
        if (b != UINT64_MAX) return take(b, n, kLargeChunk);
      }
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
    if (len == 0) std::tie(b, len) = longest_short();
    if (len == 0) return 0;
    len = std::min(n, len);
    *got = len;
    return take(b, len, kLargeChunk);
  }
  // The longest run in a chunk, when there is none of FreeRuns::kMin blocks.
  // Runs only get shorter until blocks are freed (short_run): so a store in
  // small pieces is searched whole a few times, not once per piece.
  std::pair<uint64_t, uint64_t> longest_short() {
    const uint64_t chunks = chunk_cls.size();
    while (short_run > 0) {
      uint32_t longest = 0;
      for (uint64_t i = 0; i < chunks; ++i, short_at = short_at + 1 < chunks ? short_at + 1 : 0) {
        const uint32_t l = chunk_free(short_at).longest;
        longest = std::max(longest, l);
        if (l < short_run) continue;
        return {find_run(short_at * kChunk, (short_at + 1) * kChunk, l, Area::kAny), l};
      }
      short_run = longest;
    }
    return {0, 0};
  }

  // ------------------------------------------------------ index pages, bits

  // Blocks of the data region to and from the disk.
  int read_now(const PageRef& p, char* buf) const override {
    for (auto& [block, n] : p.runs) {
      const uint64_t len = uint64_t(n) * kBlock;
      if (block + n > nblocks) return -EINVAL;
      ssize_t k = disk::pread(fd, buf, len, base + sb.data_off + block * kBlock);
      if (k != ssize_t(len)) return k < 0 ? -errno : -EIO;
      buf += len;
    }
    return index_faults.load(std::memory_order_relaxed) ? fail_page(buf) : 0;
  }
  // A page was read, up to `end`: one more injected fault.
  int fail_page(char* end) const {
    int64_t left = index_faults.load();
    while (left > 0 && !index_faults.compare_exchange_weak(left, left - 1)) {
    }
    if (left == 0) return 0;
    if (index_fault == ReadFault::kError) return -EIO;
    end[-int64_t(kBlock)] ^= 1;  // (every block of a page has some of its bytes)
    return 0;
  }
  rt::Task<int> read(PageRef p, char* buf) override {
    for (auto& [block, n] : p.runs) {
      const uint64_t len = uint64_t(n) * kBlock;
      if (block + n > nblocks) co_return -EINVAL;
      if (int rc = co_await pread_all(buf, len, sb.data_off + block * kBlock); rc < 0) co_return rc;
      buf += len;
    }
    co_return index_faults.load(std::memory_order_relaxed) ? fail_page(buf) : 0;
  }
  bool closed() const override { return !*alive; }
  void end_page_run() {
    if (page_run_n) set_bits(page_run, page_run_n, false);
    page_run_n = 0;
  }
  bool allocate_page(uint32_t blocks, PageRef* p) override {
    // From a run of free blocks while there are some, so that pages made one
    // after the other are neighbours, and go out in few writes.
    if (page_run_n < blocks && blocks <= kPageRun / 4 && page_runs) {
      end_page_run();
      if (uint64_t at = allocate_small(kPageRun)) {
        page_run = block_of(at);
        page_run_n = kPageRun;
      } else {
        page_runs = false;  // not in this checkpoint: there may be many pages
      }
    }
    if (page_run_n >= blocks) {
      p->runs.emplace_back(page_run, blocks);
      new_pages.emplace_back(page_run, blocks);
      meta_blocks += blocks;
      page_run += blocks;
      page_run_n -= blocks;
      return true;
    }
    if (used_blocks + blocks > nblocks) return false;
    for (uint32_t left = blocks; left > 0;) {
      uint64_t got = left;
      uint64_t at = allocate(left);
      if (!at) at = allocate_some(left, &got);
      if (!at) return false;  // (the store fails: nothing to give back)
      p->runs.emplace_back(block_of(at), uint32_t(got));
      new_pages.emplace_back(block_of(at), uint32_t(got));
      meta_blocks += got;
      left -= uint32_t(got);
    }
    return true;
  }
  void write_page(const PageRef& p, const std::string& bytes) override {
    size_t at = 0;
    for (auto& [block, n] : p.runs) {
      PageWrite w{sb.data_off + block * kBlock, rt::AlignedBuf(uint64_t(n) * kBlock, rt::AlignedBuf::Uninit{})};
      const size_t k = std::min(bytes.size() - at, w.buf.size());
      std::memcpy(w.buf.data(), bytes.data() + at, k);
      std::memset(w.buf.data() + k, 0, w.buf.size() - k);
      at += k;
      page_write_bytes += w.buf.size();
      page_writes.push_back(std::move(w));
    }
  }
  void resumed() override { slice_start = rt::Clock::now(); }
  bool due() override {
    return page_write_bytes >= opts.ckpt_piece ||
           rt::Clock::now() - slice_start >= std::chrono::microseconds(ckpt_slice_us_now());
  }
  rt::Task<int> pause(bool all = false) override {
    if (paced) bump();  // commits that wait for its progress
    if (page_write_bytes >= opts.ckpt_piece || (all && page_write_bytes > 0)) {
      auto todo = std::exchange(page_writes, {});
      page_write_bytes = 0;
      std::sort(todo.begin(), todo.end(), [](auto& a, auto& b) { return a.off < b.off; });
      for (size_t i = 0; i < todo.size();) {  // neighbours in one write
        size_t j = i + 1;
        uint64_t len = todo[i].buf.size();
        while (j < todo.size() && todo[j].off == todo[i].off + len && len < opts.ckpt_piece)
          len += todo[j++].buf.size();
        int rc;
        if (j == i + 1) {
          rc = co_await paced_write(todo[i].buf.data(), len, todo[i].off, Write::kPages);
        } else {
          rt::AlignedBuf b(len, rt::AlignedBuf::Uninit{});
          for (uint64_t at = 0; size_t k : std::views::iota(i, j)) {
            std::memcpy(b.data() + at, todo[k].buf.data(), todo[k].buf.size());
            at += todo[k].buf.size();
          }
          rc = co_await paced_write(b.data(), len, todo[i].off, Write::kPages);
        }
        if (rc < 0) co_return rc;
        i = j;
      }
    } else {
      co_await ckpt_yield();
    }
    slice_start = rt::Clock::now();
    co_return failed ? -EIO : 0;
  }
  // A checkpoint's write: at opts.ckpt_write_mbps, or faster the fuller the
  // log (up to 4x).
  rt::Task<int> paced_write(const char* buf, size_t n, uint64_t off, Write what) {
    if (opts.hold_ckpt) co_await held_by_test();
    auto t0 = rt::Clock::now();
    int rc = co_await pwrite_all(buf, n, off, what);
    ckpt_bytes += n;
    if (rc == 0 && opts.ckpt_write_mbps) {
      double mbps = opts.ckpt_write_mbps * (1 + 3 * ckpt_urgency());
      co_await r.sleep_until(t0 + std::chrono::nanoseconds(uint64_t(double(n) * 1000 / mbps)));
    }
    co_return rc;
  }

  // The saved bitmap is in pages, at the end of each slot: the bits of
  // kBitsChunks chunks, then the chunks' classes.
  static constexpr uint64_t kBitsChunks = 31;
  static constexpr uint64_t kChunkBytes = kChunk / 8;
  static uint64_t bits_pages(uint64_t blocks) {
    return (blocks + kBitsChunks * kChunk - 1) / (kBitsChunks * kChunk);
  }
  // Room for the header (and the collections in it) before them.
  static uint64_t head_room(uint64_t region) { return region >= (1ull << 30) ? 256 << 10 : 64 << 10; }
  static uint64_t slot_bytes(uint64_t region) {
    const uint64_t pages = bits_pages(region / kBlock);
    return rt::align_up(head_room(region) + 4 * pages) + pages * kBlock;
  }
  uint64_t bits_off(int slot) const { return sb.ckpt_off[slot] + sb.ckpt_size - bits_pages(nblocks) * kBlock; }
  bool slot_fits() const { return bits_pages(nblocks) * kBlock + 4 * bits_pages(nblocks) + 2 * kBlock <= sb.ckpt_size; }
  void reset_bits() {
    const uint64_t words = (nblocks + kChunk - 1) / kChunk * (kChunk / 64);
    bitmap.assign(words, 0);
    saved_bits.assign(words, 0);
    used_blocks = 0;
    for (int s : {0, 1}) {
      bits_crc[s].assign(bits_pages(nblocks), 0);
      bits_dirty[s].clear();
      for (uint32_t p = 0; p < bits_pages(nblocks); ++p) bits_dirty[s].insert(p);
    }
  }
  void save_bits(uint64_t block, uint64_t n, bool used) {
    for (uint64_t b = block; b < block + n; ++b) {
      const uint64_t m = 1ull << (b % 64);
      if (used) saved_bits[b / 64] |= m;
      else saved_bits[b / 64] &= ~m;
    }
    for (uint64_t p = block / kChunk / kBitsChunks; p <= (block + n - 1) / kChunk / kBitsChunks; ++p)
      for (auto& d : bits_dirty) d.insert(uint32_t(p));
  }
  rt::Task<int> write_bits(int slot) {
    auto& dirty = bits_dirty[slot];
    while (!dirty.empty()) {
      const uint32_t first = *dirty.begin();
      uint32_t n = 0;
      while (n < std::max<uint64_t>(1, opts.ckpt_piece / kBlock) && dirty.erase(first + n)) ++n;
      rt::AlignedBuf b(uint64_t(n) * kBlock);
      std::memset(b.data(), 0, b.size());
      for (uint32_t i = 0; i < n; ++i) {
        char* p = b.data() + uint64_t(i) * kBlock;
        for (uint64_t k = 0; k < kBitsChunks; ++k) {
          const uint64_t c = (first + i) * kBitsChunks + k;
          if (c >= chunk_cls.size()) break;
          std::memcpy(p + k * kChunkBytes, &saved_bits[c * (kChunk / 64)], kChunkBytes);
          p[kBitsChunks * kChunkBytes + k] = char(chunk_cls[c]);
        }
        bits_crc[slot][first + i] = crc(p, kBlock);
      }
      if (int rc = co_await paced_write(b.data(), b.size(), bits_off(slot) + uint64_t(first) * kBlock, Write::kBits); rc < 0)
        co_return rc;
    }
    co_return 0;
  }
  // The bitmap of a mounted store: `slot`'s, which must match crcs. Pages
  // that differ in the other slot are written there by the next checkpoint.
  rt::Task<int> load_bits(int slot, const std::vector<uint32_t>& crcs) {
    const uint64_t pages = bits_pages(nblocks);
    if (crcs.size() != pages) co_return -EINVAL;
    reset_bits();
    bits_crc[slot] = crcs;
    bits_dirty[slot].clear();
    constexpr uint64_t kPages = 256;
    rt::AlignedBuf b(kPages * kBlock, rt::AlignedBuf::Uninit{});
    std::vector<uint8_t> cls(chunk_cls.size(), kFreeChunk);
    for (int s : {slot, 1 - slot})
      for (uint64_t at = 0; at < pages; at += kPages) {
        const uint64_t n = std::min(kPages, pages - at);
        int rc = co_await pread_all(b.data(), n * kBlock, bits_off(s) + at * kBlock);
        if (rc < 0 && s == slot) co_return rc;
        if (rc < 0) break;
        for (uint64_t i = 0; i < n; ++i) {
          const char* p = b.data() + i * kBlock;
          const bool same = crc(p, kBlock) == crcs[at + i];
          if (s != slot) {
            if (same) bits_dirty[s].erase(uint32_t(at + i));
            bits_crc[s][at + i] = crcs[at + i];
            continue;
          }
          if (!same) co_return -EIO;
          for (uint64_t k = 0; k < kBitsChunks; ++k) {
            const uint64_t c = (at + i) * kBitsChunks + k;
            if (c >= cls.size()) break;
            std::memcpy(&saved_bits[c * (kChunk / 64)], p + k * kChunkBytes, kChunkBytes);
            cls[c] = uint8_t(p[kBitsChunks * kChunkBytes + k]);
          }
        }
      }
    bitmap = saved_bits;
    chunk_dirty.assign(chunk_cls.size(), 1);
    for (uint64_t c = 0; c < chunk_cls.size(); ++c) {
      uint32_t n = 0;
      for (uint64_t w = 0; w < kChunk / 64; ++w) n += uint32_t(std::popcount(bitmap[c * (kChunk / 64) + w]));
      chunk_used[c] = n;
      used_blocks += n;
      chunk_cls[c] = !n ? uint8_t(kFreeChunk) : cls[c] == kSmallChunk ? uint8_t(kSmallChunk) : uint8_t(kLargeChunk);
    }
    fx_rebuild(&large_free, &all_free);
    co_return 0;
  }

  // ------------------------------------------------------- references, frees

  void bump() {
    if (!failed) progress.advance(progress.value() + 1);
  }

  // A piece points at a new allocation.
  void use_blocks(const Extent& e) {
    if (converting || in_log(e.alloc)) return;
    const uint64_t b = block_of(e.alloc);
    alloc_cls = e.alloc_blocks <= kSmallMax ? kSmallChunk : kLargeChunk;
    set_bits(b, e.alloc_blocks, true);  // (set already, but at a replay)
    alloc_cls = kLargeChunk;
    bits_changes.push_back({b, e.alloc_blocks, true});
  }
  // Blocks of the store, by the groups their counts are kept in:
  // fn(group, lo, hi), of its blocks [lo, hi).
  template <typename F>
  static void each_group(uint64_t b, uint64_t n, F fn) {
    constexpr uint64_t kG = Index::kRefGroup;
    for (const uint64_t end = b + n; b < end;) {
      const uint64_t g = b / kG, hi = std::min(end, (g + 1) * kG);
      fn(g, uint32_t(b - g * kG), uint32_t(hi - g * kG));
      b = hi;
    }
  }
  // One more piece uses n blocks of e's allocation from its block `first` on.
  void add_refs(const Extent& e, uint64_t first, uint64_t n) {
    if (converting) return;
    each_group(e.alloc / kBlock + first, n, [&](uint64_t g, uint32_t lo, uint32_t hi) {
      auto c = index.refs(g);
      for (uint32_t i = lo; i < hi; ++i) c[i] = std::max(c[i], 1u) + 1;
      index.set_refs(g, c);
    });
  }
  // One less: those no piece uses any more are free.
  void drop_refs(const Extent& e, uint64_t first, uint64_t n, uint64_t lsn) {
    if (converting || n == 0) return;
    const uint64_t at = e.alloc / kBlock + first;
    if (!e.shared) return free_blocks(e, at, n, lsn);
    uint64_t run = at, len = 0;  // free now
    each_group(at, n, [&](uint64_t g, uint32_t lo, uint32_t hi) {
      auto c = index.refs(g);
      bool changes = false;
      for (uint32_t i = lo; i < hi; ++i) {
        if (c[i] < 2) {
          if (len == 0) run = g * Index::kRefGroup + i;
          ++len;
          continue;
        }
        c[i] = c[i] == 2 ? 0 : c[i] - 1;
        changes = true;
        if (len) free_blocks(e, run, std::exchange(len, 0), lsn);
      }
      if (changes) index.set_refs(g, c);
    });
    if (len) free_blocks(e, run, len, lsn);
  }
  // How many pieces use each block from `at` on.
  void put_refs(uint64_t at, const std::vector<uint32_t>& pieces) {
    uint64_t k = 0;
    each_group(at, pieces.size(), [&](uint64_t g, uint32_t lo, uint32_t hi) {
      auto c = index.refs(g);
      for (uint32_t i = lo; i < hi; ++i, ++k) c[i] = pieces[k] < 2 ? 0 : pieces[k];
      index.set_refs(g, c);
    });
  }
  void free_blocks(const Extent& e, uint64_t at, uint64_t n, uint64_t lsn) {
    if (in_log(e.alloc)) return;  // (log space is freed by checkpoints)
    const uint64_t b = at - sb.data_off / kBlock;
    pending_free.push_back({lsn, b, uint32_t(n)});
    pending_free_blocks += n;
    bits_changes.push_back({b, uint32_t(n), false});
  }
  // Batches no running read may still use.
  void release_frees() {
    bool any = false;
    while (!limbo.empty() && (reading.empty() || reading.begin()->first >= limbo.front().epoch)) {
      Batch b = std::move(limbo.front());
      limbo.pop_front();
      for (auto& [block, n] : b.data) {
        set_bits(block, n, false);
        limbo_blocks -= n;
      }
      for (auto& [block, n] : b.meta) {
        set_bits(block, n, false);
        limbo_blocks -= n;
        meta_blocks -= n;
      }
      tail_v = b.tail;
      any = true;
    }
    if (any) keep_own(), bump();
  }

  // The first extent that ends after off.
  template <typename O>
  static auto first_extent(O& on, uint64_t off) {
    auto it = on.extents.lower_bound(off);
    if (it != on.extents.begin()) {
      auto prev = std::prev(it);
      if (prev->first + prev->second.len > off) it = prev;
    }
    return it;
  }

  // Remove [lo, hi) from an object's extent map (splitting pieces).
  void punch(Onode& on, uint64_t lo, uint64_t hi, uint64_t lsn) {
    if (lo >= hi) return;
    for (auto it = first_extent(on, lo); it != on.extents.end() && it->first < hi;) {
      const uint64_t s = it->first, e = s + it->second.len;
      Extent x = it->second;
      it = index.erase_extent(on, it);
      const bool left = s < lo, right = e > hi;
      Extent l, rr;
      // The blocks the left part uses end at `a`, those of the right one
      // begin at `b`. What is between is used no more. Or both have some:
      // [lo, hi) is within one block.
      uint64_t a = blocks_used(x).first, b = blocks_used(x).end();
      if (left) {
        l = x;
        l.len = uint32_t(lo - s);
        a = blocks_used(l).end();
      }
      if (right) {
        rr = x;
        rr.skip = uint32_t(x.skip + (hi - s));
        rr.len = uint32_t(e - hi);
        b = blocks_used(rr).first;
      }
      if (a <= b) {
        drop_refs(x, a, b - a, lsn);
      } else {
        add_refs(x, b, a - b);
        l.shared = rr.shared = true;
      }
      if (left) index.put_extent(on, s, std::move(l));
      if (right) {
        index.put_extent(on, hi, std::move(rr));
        break;
      }
      it = on.extents.lower_bound(lo);
    }
  }
  // -------------------------------------------------------------- records

  static void encode_op(const RecOp& op, ceph::bufferlist& bl) {
    using ceph::encode;
    encode(op.kind, bl);
    if (op.kind == rCollSet || op.kind == rCollRm) {
      op.cid.encode(bl);
      if (op.kind == rCollSet) encode(op.bits, bl);
      return;
    }
    encode_oid(op.oid, bl);
    switch (op.kind) {
      case rWrite: case rWriteInline:
        encode(op.off, bl);
        encode_extent(op.e, bl);
        break;
      case rTruncate: case rVersion:
        encode(op.off, bl);
        break;
      case rSetAttr:
        encode(op.name, bl);
        encode(op.data, bl);
        break;
      case rRmAttr:
        encode(op.name, bl);
        break;
      case rOmapSet:
        encode(op.kv, bl);
        break;
      case rOmapRm:  // as a std::set
        encode(uint32_t(op.kv.size()), bl);
        for (auto& [k, v] : op.kv) encode(k, bl);
        break;
      case rOmapRmRange:
        encode(op.name, bl);
        encode(op.name2, bl);
        break;
      case rOmapHeader:
        encode(op.data, bl);
        break;
      case rCloneOf: case rRename:
        encode_oid(op.oid2, bl);
        break;
      case rCloneRangeOf:
        encode_oid(op.oid2, bl);
        encode(op.off, bl);
        encode(op.len, bl);
        encode(op.off2, bl);
        break;
      default:
        break;
    }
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
        decode(op.kv, p);
        decode(st->omap_header, p);
        op.state = std::move(st);
        break;
      }
      case rCloneOf: case rRename:
        decode_oid(op.oid2, p, ghobj);
        break;
      case rCloneRangeOf:
        decode_oid(op.oid2, p, ghobj);
        decode(op.off, p);
        decode(op.len, p);
        decode(op.off2, p);
        break;
      default:
        throw ceph::buffer::malformed_input("unknown record op");
    }
  }

  // Applies one recorded op to the index (live and replay share this).
  void apply(RecOp& op, uint64_t lsn) {
    auto& oid = op.oid;
    switch (op.kind) {
      case rCollSet:
        colls.insert_or_assign(op.cid, op.bits);
        break;
      case rCollRm:
        colls.erase(op.cid);
        break;
      case rTouch:
        index.mutate(oid, true);
        break;
      case rWriteInline:
        op.e.alloc += inline_base;
        inline_objects.insert(oid);
        [[fallthrough]];
      case rWrite: {
        Onode& on = *index.mutate(oid, true);
        punch(on, op.off, op.off + op.e.len, lsn);
        use_blocks(op.e);
        on.size = std::max(on.size, op.off + op.e.len);
        index.put_extent(on, op.off, std::move(op.e));
        break;
      }
      case rTruncate: {
        Onode& on = *index.mutate(oid, true);
        if (op.off < on.size) punch(on, op.off, on.size, lsn);
        on.size = op.off;
        break;
      }
      case rRemove:
        remove(oid, lsn);
        removed = true;
        break;
      case rSetAttr:
        index.set_attr(*index.mutate(oid, true), op.name, std::move(op.data));
        break;
      case rRmAttr:
        if (Onode* on = index.mutate(oid, false)) index.rm_attr(*on, op.name);
        break;
      case rRmAttrs:
        if (Onode* on = index.mutate(oid, false)) index.clear_attrs(*on);
        break;
      case rVersion:
        index.mutate(oid, true)->version = op.off;
        break;
      case rOmapSet: {
        Onode& on = *index.mutate(oid, true);
        Index::LeafWalk leaves(index, on.nid);
        for (auto& [k, v] : op.kv) index.omap_set(on, k, v.to_str(), op.kv.size() < kWalk ? nullptr : &leaves);
        break;
      }
      case rOmapRm:
        if (Onode* on = index.mutate(oid, false)) {
          Index::LeafWalk leaves(index, on->nid);
          for (auto& [k, v] : op.kv) index.omap_rm(*on, k, op.kv.size() < kWalk ? nullptr : &leaves);
        }
        break;
      case rOmapRmRange:
        if (Onode* on = index.mutate(oid, false)) index.omap_rm_range(*on, op.name, op.name2);
        break;
      case rOmapClear:
        if (Onode* on = index.mutate(oid, false)) {
          index.omap_clear(*on);
          index.set_omap_header(*on, {});
          removed = true;
        }
        break;
      case rOmapHeader:
        index.set_omap_header(*index.mutate(oid, true), std::move(op.data));
        break;
      case rClone:  // an older store's record: the state itself
        remove(oid, lsn);
        put_object(oid, std::move(*op.state), op.kv);
        break;
      case rCloneRange: {
        Onode& on = *index.mutate(oid, true);
        punch(on, op.off, op.off + op.state->size, lsn);
        for (auto& [off, e] : op.state->extents) index.put_extent(on, off, e);
        on.size = std::max(on.size, op.off + op.state->size);
        break;
      }
      case rCloneOf: {
        if (oid == op.oid2 || !index.mutate(oid, false)) break;
        remove(op.oid2, lsn);  // (what the two share has other pieces: the source's)
        Onode& to = *index.mutate(op.oid2, true);
        Onode& from = *index.mutate(oid, false);
        for (auto& [off, e] : from.extents) {
          share(from, off, e, e);
          index.put_extent(to, off, e);
        }
        to.size = from.size;
        to.version = from.version;
        for (auto& [k, v] : from.xattrs) index.set_attr(to, k, v);
        index.set_omap_header(to, from.omap_header);
        Index::LeafWalk leaves(index, to.nid);
        index.omap_scan(from, "", false, [&](std::string_view k, std::string_view v) {
          index.omap_set(to, std::string(k), std::string(v), &leaves);
          return true;
        });
        if (inline_objects.count(oid)) inline_objects.insert(op.oid2);
        break;
      }
      case rCloneRangeOf: {
        Onode* from = index.mutate(oid, false);
        if (!from) break;
        const uint64_t lo = op.off, hi = op.off + op.len;
        std::vector<std::pair<uint64_t, Extent>> pieces;
        for (auto it = first_extent(*from, lo); it != from->extents.end() && it->first < hi; ++it) {
          const uint64_t a = std::max(lo, it->first), b = std::min(hi, it->first + it->second.len);
          if (a >= b) continue;
          Extent x = it->second;
          x.skip += uint32_t(a - it->first);
          x.len = uint32_t(b - a);
          share(*from, it->first, it->second, x);
          x.shared = true;
          pieces.emplace_back(op.off2 + (a - lo), std::move(x));
        }
        Onode& to = *index.mutate(op.oid2, true);
        punch(to, op.off2, op.off2 + op.len, lsn);
        for (auto& [off, x] : pieces) index.put_extent(to, off, std::move(x));
        to.size = std::max(to.size, op.off2 + op.len);
        if (inline_objects.count(oid)) inline_objects.insert(op.oid2);
        break;
      }
      case rRename:
        index.rename(oid, op.oid2);
        if (inline_objects.erase(oid)) inline_objects.insert(op.oid2);
        break;
    }
  }
  // e, at `off` in the object, gets a copy of its part x.
  void share(Onode& on, uint64_t off, Extent& e, const Extent& x) {
    const auto u = blocks_used(x);
    add_refs(x, u.first, u.n);
    if (!std::exchange(e.shared, true)) index.extent_changed(on, off);
  }
  void remove(const ghobject_t& oid, uint64_t lsn) {
    Onode* on = index.mutate(oid, false);
    if (!on) return;
    punch(*on, 0, UINT64_MAX, lsn);
    index.remove(oid);
    inline_objects.erase(oid);
    if (!data_faults.empty()) data_faults.erase(oid);  // (its data was the bad one)
    if (!mdata_faults.empty()) mdata_faults.erase(oid);
  }
  // A whole object, as older stores keep them.
  void put_object(const ghobject_t& oid, Onode st, const std::map<std::string, ceph::bufferlist>& omap) {
    if (index.find(oid)) index.remove(oid);
    Onode& on = *index.mutate(oid, true);
    on.size = st.size;
    on.version = st.version;
    for (auto& [off, e] : st.extents) index.put_extent(on, off, std::move(e));
    for (auto& [k, v] : st.xattrs) index.set_attr(on, k, std::move(v));
    index.set_omap_header(on, std::move(st.omap_header));
    for (auto& [k, v] : omap) index.omap_set(on, k, v.to_str());
  }

  // What apply() will read of the index for an op, read now: to run under
  // Index::read(), which gets its pages into memory without blocking.
  // (`copied`: [lo, hi) gets one more piece, else one less.)
  void look_at(const ghobject_t& o, uint64_t lo, uint64_t hi, bool copied = false) const {
    OnodeRef on = index.find(o);
    if (!on || lo >= hi) return;
    for (auto it = first_extent(*on, lo); it != on->extents.end() && it->first < hi; ++it) {
      const uint64_t s = it->first, e = s + it->second.len;
      const uint64_t a = std::max(lo, s), b = std::min(hi, e);
      if (!it->second.shared && !copied && !(s < a && b < e && b - a < 2 * kBlock)) continue;
      Extent x = it->second;
      x.skip += uint32_t(a - s);
      x.len = uint32_t(b - a);
      const auto u = blocks_used(x);
      each_group(x.alloc / kBlock + u.first, u.n, [&](uint64_t g, uint32_t, uint32_t) { index.refs(g); });
    }
  }
  void look_at_omap(const ghobject_t& o) const {
    if (OnodeRef on = index.find(o))
      index.omap_scan(*on, "", false, [](std::string_view, std::string_view) { return true; });
  }
  void look(const RecOp& op) const {
    switch (op.kind) {
      case rCollSet: case rCollRm:
        break;
      case rWrite: case rWriteInline:
        look_at(op.oid, op.off, op.off + op.e.len);
        break;
      case rTruncate:
        look_at(op.oid, op.off, UINT64_MAX);
        break;
      case rCloneOf:
        look_at_omap(op.oid);
        [[fallthrough]];
      case rRemove: case rRename:
        look_at(op.oid, 0, UINT64_MAX, op.kind == rCloneOf);
        if (op.kind != rRemove) look_at(op.oid2, 0, UINT64_MAX);
        break;
      case rCloneRangeOf:
        look_at(op.oid, op.off, op.off + op.len, true);
        look_at(op.oid2, op.off2, op.off2 + op.len);
        break;
      default:
        index.find(op.oid);
    }
  }
  void look(const Txn::Op& op) const {
    switch (op.kind) {
      case Txn::kMkColl: case Txn::kRmColl: case Txn::kCollBits: case Txn::kSplitColl: case Txn::kMergeColl:
        break;
      case Txn::kWrite:
        look_at(op.oid, op.off, op.off + op.data.length());
        break;
      case Txn::kTruncate:
        look_at(op.oid, op.off, UINT64_MAX);
        break;
      case Txn::kClone:
        look_at_omap(op.oid);
        [[fallthrough]];
      case Txn::kRemove: case Txn::kRename:
        look_at(op.oid, 0, UINT64_MAX);
        if (op.kind != Txn::kRemove) look_at(op.oid2, 0, UINT64_MAX);
        break;
      case Txn::kCloneRange:
        look_at(op.oid, op.off, op.off + op.len);
        look_at(op.oid2, op.off2, op.off2 + op.len);
        break;
      default:
        index.find(op.oid);
    }
  }
  // Runs fn once what it reads of the index is in memory (Index::read());
  // true if that took no waiting.
  template <typename F>
  bool read_ready(F& fn) const {
    std::vector<PageRef> pages;
    return Index::try_read(fn, &pages);
  }

  void complete(uint64_t lsn) {
    // (fail_store() has moved `written` past the commits that failed: what
    // they were to write stays unwritten.)
    if (failed) return;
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
    auto self = shared_from_this();
    while (durable.value() < written.value()) {
      uint64_t target = written.value();
      const auto f0 = std::chrono::steady_clock::now();
      const int fr = co_await device_flush();
      if (g_store_prof_on) {
        ++g_commit_prof.flushes;
        g_commit_prof.flush_ns += (std::chrono::steady_clock::now() - f0).count();
      }
      if (fr < 0) {
        fail_store(std::string("a flush: ") + std::strerror(-fr));
        break;
      }
      ++flushes;
      durable.advance(target);
    }
    flushing = false;
  }
  rt::Task<int> device_flush() {
    if (!*alive) co_return -EBADF;
    if (opts.on_flush) opts.on_flush();
    long res = co_await r.fdatasync(fd);
    if (res == -EINVAL || res == -EOPNOTSUPP) res = disk::fdatasync(fd) < 0 ? -errno : 0;  // no aio fsync
    co_return int(res);
  }

  // ---------------------------------------------------------- checkpoint

  struct Head {
    bool valid = false;
    int format = kFormat;  // 1: no omap, 2: whole index at once, 3: stream, 4: 3 with ghobject_t, 5 and 6: with csums, 7: a tree
    std::string refused;  // it is whole and this store's, but from a newer build: why not valid
    uint64_t seq = 0, gen = 0, lsn = 0, tail = 0;
    ceph::bufferlist index;  // the rest of an older one: the whole index
    uint64_t next_nid = 1, objects = 0;
    Index::Root root;
    bool colls_tracked = false;
    std::map<coll_t, int> colls;
    std::vector<uint32_t> bits_crc;
  };
  // [u32 len][u32 crc][body], in one write: torn, it does not verify, and a
  // mount uses the other slot.
  rt::Task<int> write_head(int slot, const Head& h) {
    using ceph::encode;
    ceph::bufferlist body;
    // The first six are the same in all formats, and stay so: read_head() goes by them with
    // one it does not know.
    encode(h.format == 8 ? kCkptMagic8 : kCkptMagic, body);
    encode(sb.store_id, body);
    encode(h.seq, body);
    encode(h.gen, body);
    encode(h.lsn, body);
    encode(h.tail, body);
    auto tree = [&] {
      encode(h.next_nid, body);
      encode(h.objects, body);
      encode(h.root.blocks, body);
      encode(h.root.next_page, body);
      encode(h.root.largest, body);
      std::string page;
      if (h.root.page) h.root.page.encode(page);
      encode(page, body);
    };
    const bool known = h.root.known && opts.index_numbers;
    auto numbers = [&] {
      encode(opts.index_number < 0 ? h.root.above : uint64_t(opts.index_number), body);
      encode(h.root.wide, body);
      encode(opts.index_number < 0 ? h.root.longest : uint64_t(opts.index_number), body);
      encode(h.root.long_keys, body);
      encode(h.root.keys_known, body);
    };
    if (h.format == 8) tree();
    encode(h.colls_tracked, body);
    encode(uint32_t(h.colls.size()), body);
    for (auto& [cid, bits] : h.colls) {
      cid.encode(body);
      encode(bits, body);
    }
    encode(h.bits_crc, body);
    if (h.format == 8) {
      if (known) numbers();  // (Builds from before these skip what is behind the last they know.)
    } else {
      // The parts of the index, each a tree with its own place in the log: replay starts at
      // the lowest, which is the header's. One so far (#167).
      encode(uint32_t(1), body);
      encode(h.lsn, body);
      encode(h.tail, body);
      tree();
      encode(known, body);
      if (known) numbers();
    }
    const uint64_t total = rt::align_up(8 + body.length());
    if (total + bits_pages(nblocks) * kBlock > sb.ckpt_size) co_return -ENOSPC;
    rt::AlignedBuf b(total);
    std::memset(b.data(), 0, total);
    const uint32_t len = body.length();
    body.begin().copy(len, b.data() + 8);
    const uint32_t c = crc(b.data() + 8, len);
    std::memcpy(b.data(), &len, 4);
    std::memcpy(b.data() + 4, &c, 4);
    ckpt_bytes += total;
    co_return co_await pwrite_all(b.data(), total, sb.ckpt_off[slot], Write::kHead);
  }
  // Collections are in the header: how many bytes there is room for.
  bool colls_fit(uint64_t more) const {
    uint64_t n = kBlock + 4 * bits_pages(nblocks) + more;
    for (auto& [c, bits] : colls) n += c.encoded_size() + 4;
    return n + bits_pages(nblocks) * kBlock <= sb.ckpt_size;
  }
  rt::Task<Head> read_head(int slot) {
    Head h;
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
      if (co_await pread_all(all.data() + at, std::min(kPieceMax, all.size() - at), sb.ckpt_off[slot] + at) < 0)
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
      if (id != sb.store_id) co_return h;
      switch (magic) {
        case kCkptMagic: h.format = 9; break;
        case kCkptMagic8: h.format = 8; break;
        case kCkptMagic7: h.format = 7; break;
        case kCkptMagic6: h.format = 6; break;
        case kCkptMagic5: h.format = 5; break;
        case kCkptMagic4: h.format = 4; break;
        case kCkptMagic3: h.format = 3; break;
        case kCkptMagic2: h.format = 2; break;
        case kCkptMagic1: h.format = 1; break;
        default:
          if (magic << 8 != kCkptMagic << 8 || magic < kCkptMagic) co_return h;  // (only the last byte is another)
          decode(h.seq, p);
          h.refused = "written by a newer build (format " + std::to_string((magic >> 56) - '0') +
                      "): this one knows formats up to " + std::to_string(kFormat);
          co_return h;
      }
      decode(h.seq, p);
      decode(h.gen, p);
      decode(h.lsn, p);
      decode(h.tail, p);
      if (h.format < 7) {
        p.copy(p.get_remaining(), h.index);
        h.valid = true;
        co_return h;
      }
      auto tree = [&] {
        decode(h.next_nid, p);
        decode(h.objects, p);
        decode(h.root.blocks, p);
        decode(h.root.next_page, p);
        decode(h.root.largest, p);
        std::string page;
        decode(page, p);
        const char* q = page.data();
        return page.empty() || h.root.page.decode(q, q + page.size());
      };
      if (h.format < 9 && !tree()) co_return h;
      decode(h.colls_tracked, p);
      uint32_t n;
      decode(n, p);
      while (n--) {
        coll_t cid;
        cid.decode(p);
        decode(h.colls[cid], p);
      }
      decode(h.bits_crc, p);
      bool known = false;
      if (h.format < 9) {
        known = !p.end();
      } else {
        uint32_t parts;
        decode(parts, p);
        if (parts != 1) {
          h.refused = "written by a newer build: its index is in " + std::to_string(parts) + " parts, and this one knows one";
          co_return h;
        }
        uint64_t lsn, tail;
        decode(lsn, p);
        decode(tail, p);
        if (lsn != h.lsn || tail != h.tail || !tree()) co_return h;
        decode(known, p);
      }
      if (known) {
        decode(h.root.above, p);
        decode(h.root.wide, p);
        decode(h.root.longest, p);
        decode(h.root.long_keys, p);
        decode(h.root.keys_known, p);
        h.root.known = true;
      }
      h.valid = true;
    } catch (const ceph::buffer::error&) {
    }
    co_return h;
  }

  // The inline data still in the log moves to the data region: read it back,
  // write it to new blocks, point the index there. So the tree never points
  // into the log. What is written over meanwhile needs no move. A write that no
  // run of free blocks holds goes into several, as in commit(): there are
  // blocks enough (have_room() keeps inline_blocks free). 0 or -errno.
  rt::Task<int> move_inline() {
    std::map<uint64_t, std::pair<ghobject_t, Extent>> todo;  // by log offset
    for (auto& o : inline_objects)      // (all of them in the live layer)
      if (OnodeRef on = index.find(o))
        for (auto& [off, e] : on->extents)
          if (in_log(e.alloc)) todo.try_emplace(e.alloc, o, e);
    co_await written.wait_for(next_lsn);  // it is on the disk
    if (failed) co_return -EIO;
    struct Run {
      uint32_t first = 0, n = 0;  // blocks of the write
      uint64_t to = 0;
      Extent sums = {};  // of a part: its crc and csums
    };
    struct Move {
      std::vector<Run> runs;         // one: all of it, with the csums it has
      std::vector<uint32_t> pieces;  // that use each block
      bool shared = false;
    };
    std::map<uint64_t, Move> moved;
    int err = 0;
    for (auto it = todo.begin(); it != todo.end() && !err;) {
      rt::WaitGroup wg;
      for (int n = 0; n < 64 && it != todo.end() && !err; ++n, ++it) {
        const uint64_t from = it->first;
        const uint32_t nb = it->second.second.alloc_blocks;
        Move m;
        if (const uint64_t to = allocate(nb)) m.runs.push_back({0, nb, to});
        for (uint32_t at = m.runs.empty() ? 0 : nb; at < nb;) {
          uint64_t got = 0;
          const uint64_t to = allocate_some(nb - at, &got);
          if (!to) {  // cannot happen: there is room
            err = -ENOSPC;
            break;
          }
          m.runs.push_back({at, uint32_t(got), to});
          at += uint32_t(got);
        }
        if (err) break;
        if (m.runs.size() > 1) ++split_moves;
        m.pieces.assign(nb, 0);
        auto* runs = &(moved[from] = std::move(m)).runs;  // (a map: it stays there)
        wg.add();
        rt::spawn([](Impl* s, const std::pair<ghobject_t, Extent>* what, std::vector<Run>* runs, rt::WaitGroup* g,
                     int* e) -> rt::Task<void> {
          const auto& [o, x] = *what;
          rt::AlignedBuf b(uint64_t(x.alloc_blocks) * kBlock);
          // Data that is bad for good moves as it is: its checksum moves with
          // it, so reads go on failing, and a repair can write it again. The
          // store, which needs this checkpoint, goes on.
          int rc = co_await s->read_blocks(o, x, {0, x.alloc_blocks}, b.data(), true);
          bool good = rc == 0;
          // An error of the disk, maybe of one sector: what else can be read is
          // kept. (Zeros for the rest: its checksum says that they are wrong.)
          if (rc < 0 && rc != -EILSEQ && rc != -EBADF && s->opts.verify_reads && x.alloc_blocks > 1) {
            for (uint32_t k = 0; k < x.alloc_blocks; ++k) {
              char* p = b.data() + uint64_t(k) * kBlock;
              const int one = co_await s->read_blocks(o, x, {k, 1}, p, true);
              if (one == -EBADF) rc = one;
              else if (one < 0 && one != -EILSEQ) std::memset(p, 0, kBlock);
            }
            // All there after all? Without csums only the whole can tell.
            good = blocks_good(x, 0, x.alloc_blocks, b.data());
          }
          // (With no check on reads nobody would see it: then an error of the disk
          // ends the checkpoint.)
          if (rc == -EILSEQ || (rc < 0 && rc != -EBADF && s->opts.verify_reads)) rc = 0;
          for (auto& run : *runs) {
            if (rc < 0) break;
            char* p = b.data() + uint64_t(run.first) * kBlock;
            if (runs->size() > 1) checksum_part(x, run.first, run.n, p, good, run.sums);
            if (s->opts.hold_ckpt) co_await s->held_by_test();
            rc = co_await s->pwrite_all(p, uint64_t(run.n) * kBlock, run.to, Write::kInline);
          }
          if (rc < 0) *e = rc;
          g->done();
        }(this, &it->second, runs, &wg, &err));
      }
      co_await wg.wait();
    }
    if (err) co_return err;
    // Point every piece (including pieces split or cloned meanwhile) at its
    // new place, in one go.
    auto l = lock_index();
    for (auto o = inline_objects.begin(); o != inline_objects.end();) {
      Onode* on = index.mutate(*o, false);
      bool left = false;
      if (on)
        for (auto x = on->extents.begin(); x != on->extents.end();) {
          auto& [off, e] = *x;
          auto m = in_log(e.alloc) ? moved.find(e.alloc) : moved.end();
          if (m == moved.end()) {
            left |= in_log(e.alloc);  // written since
            ++x;
            continue;
          }
          auto uses = [&m](const Extent& x, uint64_t first) {
            const auto u = blocks_used(x);
            for (uint64_t i = u.first; i < u.end(); ++i) ++m->second.pieces[first + i];
          };
          m->second.shared |= e.shared;
          const auto& runs = m->second.runs;
          if (runs.size() == 1) {
            uses(e, 0);
            e.alloc = runs[0].to;
            index.extent_changed(*on, off);
            ++x;
            continue;
          }
          // One piece for each run it has bytes in.
          const uint64_t at = off;
          const Extent was = e;
          index.erase_extent(*on, x);
          for (auto& run : runs) {
            const uint64_t lo = std::max<uint64_t>(was.skip, uint64_t(run.first) * kBlock);
            const uint64_t hi = std::min(uint64_t(was.skip) + was.len, uint64_t(run.first + run.n) * kBlock);
            if (lo >= hi) continue;
            Extent part = run.sums;
            part.alloc = run.to;
            part.alloc_blocks = run.n;
            part.skip = uint32_t(lo - uint64_t(run.first) * kBlock);
            part.len = uint32_t(hi - lo);
            part.shared = was.shared;
            // (Its own: without csums `was` used all of the write, the parts do not.)
            uses(part, run.first);
            index.put_extent(*on, at + (lo - was.skip), std::move(part));
          }
          x = on->extents.lower_bound(at + was.len);
        }
      o = left ? std::next(o) : inline_objects.erase(o);
    }
    for (auto& [from, m] : moved) {
      if (m.shared) put_refs(from / kBlock, std::vector<uint32_t>(m.pieces.size(), 0));
      for (auto& run : m.runs) {
        const auto first = m.pieces.begin() + run.first;
        if (m.shared) put_refs(run.to / kBlock, {first, first + run.n});
        for (uint32_t i = 0; i < run.n; ++i) {
          if (first[i]) bits_changes.push_back({block_of(run.to) + i, 1, true});
          else set_bits(block_of(run.to) + i, 1, false);  // written over meanwhile
        }
      }
    }
    co_return 0;
  }

  void start_checkpoint() {
    if (failed || ckpt_wanted || ckpt_lock.locked()) return;
    ckpt_wanted = true;
    rt::spawn(checkpoint());
  }
  // Store::log_wrote(). It can be called with the index locked, so the checkpoint starts a little
  // later; and also if one runs, which may have begun before the log was in: it is the next then.
  void log_wrote() {
    if (failed || closing) return;
    if (!std::exchange(log_changes, true))
      rt::Reactor::current().post([w = weak_from_this()] {
        auto s = w.lock();
        if (!s || !*s->alive || s->failed || s->closing || !s->log_changes) return;
        if (s->fullness() <= 0.5) s->log_changes = false;
        else if (!s->ckpt_wanted) {
          s->ckpt_wanted = true;
          rt::spawn(s->checkpoint());
        }
      });
  }
  rt::Task<void> checkpoint() {
    auto self = shared_from_this();
    co_await ckpt_lock.lock();
    ckpt_wanted = false;
    if (!failed && *alive) {
      ckpt_running = true;
      const int rc = co_await checkpoint_locked();
      ckpt_running = false;
      if (rc < 0 && !failed) {
        // It cannot free log space; commits will fail.
        fail_store(rc == -ENOSPC ? "no space for a checkpoint" : std::string("a checkpoint: ") + std::strerror(-rc));
      }
    }
    ckpt_lock.unlock();
    bump();  // the next one can start
    // What was freed while it ran waits for another, and the commits that freed it left that to us. (Only when the
    // store is idle: one that starts at once could follow the last without end, if that did not empty the log enough.)
    if (*alive) start_idle_wait();
  }
  // Moves inline data out of the log, freezes the changes made so far, merges
  // them into the tree, saves the bitmap's changes, and writes the header
  // that names it all into the other slot. The index is as it was at one
  // moment (a log position), so replay starts from there.
  rt::Task<int> checkpoint_locked() {
    const auto t0 = rt::Clock::now();
    slice_start = t0;
    ckpt_bytes = 0;
    new_pages.clear();
    page_runs = true;
    if (!inline_objects.empty())
      if (int rc = co_await move_inline(); rc < 0) co_return rc;
    if (!inline_objects.empty()) {  // written meanwhile: the rest, with commits held up
      hold = true;
      int rc = co_await move_inline();
      if (rc < 0) co_return rc;
    }
    Head h;
    std::vector<BitsChange> changes;
    {
      seal();  // its changes are in what is frozen
      h.format = format;
      auto l = lock_index();
      index.freeze();
      removed = false;
      log_taken = std::exchange(log_changes, false);
    }
    h.seq = ckpt_seq + 1;
    h.gen = gen;
    h.lsn = next_lsn;
    h.tail = head_v;
    h.next_nid = index.next_nid();
    h.objects = index.objects();
    h.colls_tracked = colls_tracked;
    h.colls = colls;
    changes.swap(bits_changes);
    inline_blocks = 0;
    if (std::exchange(hold, false)) bump();

    const int merged = co_await index.merge();
    end_page_run();
    if (merged < 0) co_return merged;
    co_await durable.wait_for(h.lsn);  // the data the frozen index names
    if (failed) co_return -EIO;
    for (size_t i = 0; i < changes.size(); ++i) {
      save_bits(changes[i].block, changes[i].n, changes[i].used);
      if (i % 256 == 255 && due())
        if (int rc = co_await pause(); rc < 0) co_return rc;
    }
    for (auto& [b, n] : new_pages) save_bits(b, n, true);
    for (auto& p : index.obsolete())
      for (auto& [b, n] : p.runs) save_bits(b, n, false);
    const int slot = 1 - ckpt_slot;
    if (int rc = co_await write_bits(slot); rc < 0) co_return rc;
    if (opts.durability == Durability::kFlush)
      if (int rc = co_await device_flush(); rc < 0) co_return rc;
    h.root = index.merged();
    h.bits_crc = bits_crc[slot];
    if (int rc = co_await write_head(slot, h); rc < 0) co_return rc;
    if (opts.durability == Durability::kFlush)
      if (int rc = co_await device_flush(); rc < 0) co_return rc;

    ckpt_seq = h.seq;
    ckpt_slot = slot;
    ++checkpoints;
    last_ckpt = rt::Clock::now();
    last_ckpt_bytes = ckpt_bytes;
    last_ckpt_us = uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(rt::Clock::now() - t0).count());
    Batch b;
    b.epoch = ++free_epoch;
    b.tail = h.tail;
    {
      auto l = lock_index();
      for (auto& p : index.switch_to_merged())
        for (auto& run : p.runs) b.meta.push_back(run);
    }
    while (!pending_free.empty() && pending_free.front().lsn < h.lsn) {
      auto& f = pending_free.front();
      b.data.emplace_back(f.block, f.n);
      pending_free_blocks -= f.n;
      pending_free.pop_front();
    }
    for (auto* v : {&b.data, &b.meta})
      for (auto& [block, n] : *v) limbo_blocks += n;
    limbo.push_back(std::move(b));
    log_taken = false;
    release_frees();
    co_await index.free_retired();
    co_return 0;
  }

  // The header of the checkpoint before the last one goes, as it is in another format.
  rt::Task<void> wipe_other_head() {
    rt::AlignedBuf zero(kBlock);
    std::memset(zero.data(), 0, kBlock);
    int rc = co_await pwrite_all(zero.data(), kBlock, sb.ckpt_off[1 - ckpt_slot], Write::kHead);
    if (rc == 0 && opts.durability == Durability::kFlush) rc = co_await device_flush();
    if (rc < 0) fail_store(std::string("the older checkpoint: ") + std::strerror(-rc));
  }
  // See Store::to_format_8(). No commit is taken from now on: the checkpoint starts behind the
  // last record, and there is only one form of those.
  rt::Task<int> to_format_8() {
    closing = true;
    co_await commits.wait();
    format = 8;  // (only now: a checkpoint they started has records behind it)
    co_await checkpoint();
    if (!failed) co_await wipe_other_head();
    co_return failed ? -EIO : 0;
  }

  // The memory of changes no checkpoint has saved yet.
  uint64_t changes_bytes() const { return index.layer_bytes() + bits_changes.capacity() * sizeof(BitsChange); }

  // Would a checkpoint free space? Blocks of data that nobody uses, or pages of
  // the index: what is removed from it is known there only (so not for a few
  // omap keys on a store with much room).
  bool space_waits() const { return !pending_free.empty() || removed || (index.dirty() && fullness() > 0.5); }
  rt::Clock::time_point last_ckpt{};  // when it was done
  bool removed = false;  // objects or omaps, since the last one began
  bool log_changes = false, log_taken = false;  // of PG logs: since then; in the one that runs

  void maybe_checkpoint() {
    if (ckpt_wanted || ckpt_lock.locked()) return;
    // When the log fills, when the changes take much memory, or when much
    // freed space waits for a checkpoint (large objects deleted or
    // overwritten take little log space).
    bool log_full = double(head_v - tail_v) >= opts.ckpt_at * double(sb.log_size);
    bool frees = pending_free_blocks >= nblocks / 8 ||
                 (pending_free_blocks > 0 && pending_free_blocks >= nblocks - used_blocks);
    // A store nearly full: what is deleted should be of use at once. (Clients
    // wait for it, and write nothing meanwhile that would fill the log.)
    const bool soon = opts.idle_ckpt_ms && removed && fullness() > 0.85 &&
                      rt::Clock::now() - last_ckpt >= std::chrono::milliseconds(opts.idle_ckpt_ms);
    if (!log_full && !frees && !soon && changes_bytes() < layer_start()) {
      start_idle_wait();
      return;
    }
    start_checkpoint();
  }

  void start_idle_wait() {
    if (failed || closing || !opts.idle_ckpt_ms || idle_waiting || !space_waits()) return;
    idle_waiting = true;
    rt::spawn(idle_checkpoint(weak_from_this()));
  }

  // Waits for a spell of opts.idle_ckpt_ms with no commit, then checkpoints
  // if freed space still waits for one. Wakes in short steps, so a store
  // closed or dropped meanwhile is noticed without holding up its close. It
  // does not keep the store while it sleeps: the reactor may stop before it
  // wakes, and the device would stay open for good.
  static rt::Task<void> idle_checkpoint(std::weak_ptr<Impl> w) {
    using namespace std::chrono;
    auto s = w.lock();
    if (!s) co_return;
    auto& r = rt::Reactor::current();
    auto quiet = milliseconds(s->opts.idle_ckpt_ms);
    auto step = std::min<rt::Clock::duration>(quiet, milliseconds(20));
    uint64_t lsn = s->next_lsn;
    auto since = rt::Clock::now();
    for (;;) {
      s.reset();
      co_await r.sleep_for(step);
      s = w.lock();
      if (!s || !*s->alive) co_return;
      if (s->failed || !s->space_waits()) break;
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
      if (!*s->alive) co_return;
      lsn = s->next_lsn;
      since = rt::Clock::now();
    }
    s->idle_waiting = false;
  }

  // ------------------------------------------------- stores of older formats

  void decode_index_stream(ceph::bufferlist::const_iterator& p, bool ghobj) {
    using ceph::decode;
    Onode* cur = nullptr;
    for (;;) {
      uint8_t tag;
      decode(tag, p);
      if (tag == 0) break;
      if (tag == 1) {
        cur = decode_object(p, ghobj, false);
      } else if (tag == 3) {
        coll_t cid;
        cid.decode(p);
        decode(colls[cid], p);
      } else if (tag == 4) {
        colls_tracked = true;
      } else if (tag == 2 && cur) {
        decode_omap(p, *cur);
      } else {
        throw ceph::buffer::malformed_input("bad checkpoint stream tag");
      }
    }
  }
  void decode_index(ceph::bufferlist::const_iterator& p, bool with_omap) {
    uint64_t n;
    ceph::decode(n, p);
    while (n--) decode_object(p, false, with_omap, !with_omap);
  }
  void decode_omap(ceph::bufferlist::const_iterator& p, Onode& on) {
    using ceph::decode;
    uint32_t n;
    decode(n, p);
    while (n--) {
      std::string k, v;
      decode(k, p);
      decode(v, p);  // (as a bufferlist's encoding)
      index.omap_set(on, k, std::move(v));
    }
  }
  // Formats 1 (no omap) and 2 (omap, then its header) have it here.
  Onode* decode_object(ceph::bufferlist::const_iterator& p, bool ghobj, bool omap, bool no_header = false) {
    using ceph::decode;
    ghobject_t oid;
    decode_oid(oid, p, ghobj);
    Onode st;
    decode(st.size, p);
    decode(st.version, p);
    uint32_t n;
    decode(n, p);
    CsumShare share;
    while (n--) {
      uint64_t off;
      decode(off, p);
      decode_extent(st.extents[off], p, &share);
    }
    decode(n, p);
    while (n--) {
      std::string k;
      decode(k, p);
      decode(st.xattrs[k], p);
    }
    std::map<std::string, ceph::bufferlist> kv;
    if (omap) decode(kv, p);
    if (!no_header) decode(st.omap_header, p);
    put_object(oid, std::move(st), kv);
    return index.mutate(oid, false);
  }

  // After an older store's log is replayed: its whole index is in memory.
  // What uses each block comes from that, once.
  int finish_conversion() {
    BlockCounts counts((sb.data_off + nblocks * kBlock) / kBlock);
    auto add = [&](const Extent& e) {
      const auto u = blocks_used(e);
      counts.add(e.alloc / kBlock + u.first, u.n);
    };
    std::vector<ghobject_t> all;
    all.reserve(index.objects());
    index.scan(ghobject_t(), [&](const ghobject_t& o) {
      all.push_back(o);
      return true;
    });
    std::unordered_map<uint64_t, uint32_t> allocs;  // offset -> blocks
    for (auto& o : all) {
      OnodeRef on = index.find(o);
      for (auto& [off, e] : on->extents) {
        const uint64_t end = e.alloc + uint64_t(e.alloc_blocks) * kBlock;
        if (!in_log(e.alloc) && (e.alloc < sb.data_off || end > sb.data_off + nblocks * kBlock)) return -EINVAL;
        if (e.len == 0 || uint64_t(e.skip) + e.len > uint64_t(e.alloc_blocks) * kBlock) return -EINVAL;
        allocs[e.alloc] = e.alloc_blocks;
        add(e);
      }
    }
    converting = false;
    std::vector<uint32_t> small(chunk_cls.size(), 0);
    for (auto& [g, n] : counts.more()) index.set_refs(g, n);
    for (auto& [at, blocks] : allocs) {
      if (in_log(at)) continue;
      const uint64_t b = block_of(at);
      for (uint32_t i = 0; i < blocks; ++i) {
        if (!counts.used(at / kBlock + i)) continue;
        set_bits(b + i, 1, true);
        bits_changes.push_back({b + i, 1, true});
        if (blocks <= kSmallMax) ++small[b / kChunk];
      }
      // (What no piece uses stays until the new checkpoint is on disk, too:
      // the older format counts it as in use.)
      replayed_blocks.emplace_back(b, blocks);
    }
    for (auto& o : all) {
      Onode* on = index.mutate(o, false);
      for (auto& [off, e] : on->extents) {
        if (in_log(e.alloc)) inline_objects.insert(o);
        const auto u = blocks_used(e);
        for (uint64_t i = u.first; i < u.end() && !e.shared; ++i) e.shared = counts.shared(e.alloc / kBlock + i);
        if (!e.shared) continue;
        index.extent_changed(*on, off);
      }
    }
    // What the replayed records wrote stays as it is until the new
    // checkpoint is on disk: a replay before that checks it again.
    for (auto& [b, n] : replayed_blocks)
      for (uint64_t i = b; i < b + n; ++i)
        if (!bit(i)) {
          set_bits(i, 1, true);
          pending_free.push_back({0, i, 1});
          ++pending_free_blocks;
        }
    replayed_blocks.clear();
    // A chunk's class is what most of its blocks hold (small writes
    // scattered over a store, from before areas, do not make every chunk
    // small).
    for (size_t c = 0; c < chunk_cls.size(); ++c)
      if (chunk_used[c]) chunk_cls[c] = small[c] * 2 > chunk_used[c] ? kSmallChunk : kLargeChunk;
    fx_rebuild(&large_free, &all_free);
    return index.blocks_needed() <= nblocks - used_blocks ? 0 : -ENOSPC;
  }

  // A store of format 7, before its log is replayed: its counts, one for an
  // allocation, become counts by block, and the blocks no piece uses are free
  // once the new checkpoint is on disk. 0 or -errno.
  rt::Task<int> convert_refs() {
    BlockCounts counts((sb.data_off + nblocks * kBlock) / kBlock);
    bool good = true;
    index.scan(ghobject_t(), [&](const ghobject_t& o) {
      OnodeRef on = index.find(o);
      for (auto& [off, e] : on->extents) {
        const auto u = blocks_used(e);
        if (e.alloc < sb.data_off || block_of(e.alloc) + u.end() > nblocks) good = false;
        else counts.add(e.alloc / kBlock + u.first, u.n);
      }
      return good;
    });
    if (!good) co_return -EINVAL;
    std::vector<uint64_t> kept(bitmap.size(), 0);
    auto keep = [&](uint64_t b) { kept[b / 64] |= 1ull << (b % 64); };
    co_await index.check_pages(
        [&](const PageRef& p) {
          for (auto& [b, n] : p.runs)
            for (uint64_t i = b; i < b + n && i < nblocks; ++i) keep(i);
        },
        [&](std::string) { good = false; });
    if (!good) co_return -EIO;
    const uint64_t first = sb.data_off / kBlock;
    for (uint64_t b = 0; b < nblocks;) {
      uint64_t e = b;
      while (e < nblocks && e - b < kChunk && bit(e) && !counts.used(first + e) && !(kept[e / 64] >> (e % 64) & 1)) ++e;
      if (e > b) {
        pending_free.push_back({0, b, uint32_t(e - b)});
        pending_free_blocks += e - b;
        bits_changes.push_back({b, uint32_t(e - b), false});
      }
      b = std::max(e, b + 1);
    }
    index.drop_refs7();
    for (auto& [g, n] : counts.more()) index.set_refs(g, n);
    co_return 0;
  }

  // -------------------------------------------------------------- replay

  // Data blocks the records written before a conversion wrote.
  std::vector<std::pair<uint64_t, uint32_t>> replayed_blocks;

  // A record as it is in the log: header and payload are whole, and it is the one that comes at
  // this place, with this number, in this generation. Nothing if one of these is not so.
  struct LogRec {
    RecHdr h;
    rt::AlignedBuf buf;  // all of it; of a wrap record its block
    uint64_t safe = 0;
    ceph::bufferlist ops;  // the payload, without `safe`
    uint64_t next(uint64_t v, uint64_t log_size) const {
      return h.flags & kRecWrap ? (v / log_size + 1) * log_size : v + h.total_len;
    }
  };
  bool torn = false;  // the last one read_record() did not return: its header is whole, and the rest is not
  rt::Task<std::optional<LogRec>> read_record(uint64_t v, uint64_t lsn) {
    torn = false;
    LogRec rec;
    RecHdr& h = rec.h;
    rec.buf = rt::AlignedBuf(kBlock);
    if (co_await pread_all(rec.buf.data(), kBlock, phys(v)) < 0) co_return std::nullopt;
    std::memcpy(&h, rec.buf.data(), sizeof h);
    if (h.magic != kRecMagic || h.store_id != sb.store_id || h.gen != gen || h.lsn != lsn || h.vpos != v)
      co_return std::nullopt;
    if (crc(reinterpret_cast<const char*>(&h), offsetof(RecHdr, hdr_crc)) != h.hdr_crc) co_return std::nullopt;
    if (h.flags & kRecWrap) co_return std::move(rec);
    torn = true;
    if (h.total_len < kBlock || h.total_len % kBlock || h.total_len > sb.log_size) co_return std::nullopt;
    if (h.total_len > kBlock) {
      rt::AlignedBuf all(h.total_len);
      std::memcpy(all.data(), rec.buf.data(), kBlock);
      if (co_await pread_all(all.data() + kBlock, h.total_len - kBlock, phys(v) + kBlock) < 0) co_return std::nullopt;
      rec.buf = std::move(all);
    }
    const char* payload = rec.buf.data() + sizeof(RecHdr);
    if (sizeof(RecHdr) + h.payload_len > h.total_len || crc(payload, h.payload_len) != h.payload_crc) co_return std::nullopt;
    size_t at = 0;
    if (h.flags & kRecSafe) {
      if (h.payload_len < sizeof rec.safe) co_return std::nullopt;
      std::memcpy(&rec.safe, payload, at = sizeof rec.safe);
      if (rec.safe > lsn) co_return std::nullopt;  // (nobody wrote that)
    }
    rec.ops.append(payload + at, h.payload_len - at);
    torn = false;
    co_return std::move(rec);
  }
  // Before the replay: which of its records were durable for sure, by what the later ones say. The
  // blocks these wrote may belong to a later write by now, so a replay does not look at them.
  // What is behind a record that is not whole says nothing: it may be of any age.
  uint64_t safe_below = 0;  // records with a lower number
  uint64_t log_ends = 0;    // the number of the first that is not whole
  bool torn_there = false;  // `torn` of that one
  rt::Task<void> find_safe() {
    uint64_t v = head_v, lsn = next_lsn;
    for (uint32_t tries = 0; tries <= opts.read_retries && v - tail_v < sb.log_size;) {
      auto rec = co_await read_record(v, lsn);
      if (!rec) {
        ++tries;
        continue;
      }
      tries = 0;
      safe_below = std::max(safe_below, rec->safe);
      v = rec->next(v, sb.log_size);
      ++lsn;
    }
    log_ends = lsn;
    torn_there = torn;
  }

  // Blocks a replayed record wrote that had been in use before: by an object that a record
  // before it removed. The last record that did.
  std::unordered_map<uint64_t, uint64_t> written_again;
  // After the replay: what they freed before that is not free.
  void keep_written_again() {
    if (written_again.empty()) return;
    std::deque<Freed> left;
    pending_free_blocks = 0;
    for (auto& f : pending_free)
      for (uint64_t i = f.block, run = 0; i <= f.block + f.n; ++i) {
        auto w = i < f.block + f.n ? written_again.find(i) : written_again.end();
        if (i < f.block + f.n && (w == written_again.end() || w->second <= f.lsn)) {
          ++run;
        } else if (run) {
          left.push_back({f.lsn, i - run, uint32_t(run)});
          pending_free_blocks += std::exchange(run, 0);
        }
      }
    pending_free.swap(left);
    written_again.clear();
  }

  // For people: what a mount found that is not as a clean stop leaves it.
  std::vector<std::string> mount_notes;
  std::string replay_end;  // why replay_one() did not take a record that is there
  uint64_t unchecked = 0;  // records whose data the replay did not look at, as they were safe
  // What is behind record `lsn` at `v`, which ended the replay: whole records of this mount with a
  // higher number. One that says `lsn` was safe proves that it was on the disk once: after a
  // power cut there is none, as nobody writes such a record before `lsn` is durable.
  struct Behind {
    uint64_t records = 0;  // but for those that only mark the log's end
    uint64_t safe = 0;     // the highest that one of them gives
    std::vector<uint64_t> marks;  // the numbers of those others, and of one that may have been such
  };
  // The next one is where this one ends, if its header is whole; else not far: so much is read,
  // from here and from where the log starts again. (A larger record hides those behind it.)
  static constexpr uint64_t kLookOn = 8 << 20;
  rt::Task<Behind> look_behind(uint64_t v, uint64_t lsn) {
    Behind b;
    const uint64_t end = tail_v + sb.log_size;
    const uint64_t piece = std::min(kLookOn, sb.log_size);  // at once: each mount does this, and a disk may be slow
    rt::AlignedBuf buf(piece, rt::AlignedBuf::Uninit{});
    uint64_t have = 0, have_n = 0;  // what of the log is in buf
    bool lap = false;               // looked at where the log starts again, since the last one found
    uint64_t want = lsn, at = v;    // the number behind the last whole header, and its place
    for (uint64_t from = v; v < end;) {
      const uint64_t lap_end = (v / sb.log_size + 1) * sb.log_size;
      if (v < have || v >= have + have_n) {
        have = v;
        have_n = std::min({piece, lap_end - v, end - v});
        if (co_await pread_all(buf.data(), have_n, phys(v)) < 0) std::memset(buf.data(), 0, have_n);
      }
      RecHdr h;
      std::memcpy(&h, buf.data() + (v - have), sizeof h);
      const bool ours = h.magic == kRecMagic && h.store_id == sb.store_id && h.gen == gen && h.lsn >= lsn && h.vpos == v &&
                        crc(reinterpret_cast<const char*>(&h), offsetof(RecHdr, hdr_crc)) == h.hdr_crc;
      if (ours) {
        // Some are gone, and the log went round there: one of them may have marked its end. (If
        // its header is whole, that says whether it did.)
        if (h.lsn > want && v / sb.log_size > at / sb.log_size) b.marks.push_back(want);
        auto rec = co_await read_record(v, h.lsn);
        if (rec && h.lsn > lsn) {
          if (h.flags & kRecWrap) b.marks.push_back(h.lsn);
          else ++b.records;
          b.safe = std::max(b.safe, rec->safe);
        }
        if (h.flags & kRecWrap) v = lap_end;
        else v += h.total_len >= kBlock && h.total_len % kBlock == 0 && h.total_len <= lap_end - v ? h.total_len : kBlock;
        from = at = v;
        want = h.lsn + 1;
        lap = false;
        continue;
      }
      v += kBlock;
      if (v >= from + kLookOn && !std::exchange(lap, true)) from = v = lap_end;
      else if (v >= from + kLookOn) break;
    }
    co_return b;
  }
  rt::Task<void> note_log_end() {
    const bool there = next_lsn < log_ends, itself = torn_there;
    const Behind b = co_await look_behind(head_v, next_lsn);
    const uint64_t safe = std::max(b.safe, safe_below);
    const bool was_safe = safe > next_lsn;
    if (!there && !itself && !was_safe) co_return;  // the usual end
    std::string s = "the log ends at record " + std::to_string(next_lsn) + ": ";
    if (!there) s += itself ? "it is not whole itself" : "it is not there";
    else s += replay_end.empty() ? "it cannot be read any more" : replay_end;
    s += "; " + std::to_string(b.records) + " later records skipped";
    if (was_safe)
      s += ". It was on the disk once, so this is damage, or the disk lost what it had called written: at least " +
           std::to_string(safe - next_lsn - uint64_t(std::ranges::count_if(b.marks, [&](uint64_t l) { return l < safe; }))) +
           " records are lost, though they were acknowledged";
    else
      s += ". This is usual after a power cut, for writes that nobody was told are done; if there was none, the last ones "
           "acknowledged may be lost";
    mount_notes.push_back(std::move(s));
  }

  // Returns false at the end of the valid log.
  rt::Task<bool> replay_one() {
    replay_end.clear();
    auto read = co_await read_record(head_v, next_lsn);
    if (!read) co_return false;
    const RecHdr& h = read->h;
    if (h.flags & kRecWrap) {
      ++next_lsn;
      head_v = read->next(head_v, sb.log_size);
      co_return true;
    }
    const rt::AlignedBuf& rec = read->buf;
    const ceph::bufferlist& bl = read->ops;
    const bool ghobj = h.flags & kRecGhobj, safe = next_lsn < safe_below;

    // Every data extent must be intact before any op is applied: of a record that may not have been
    // durable. (What is inline is in the log itself, where nobody writes over it.)
    std::vector<RecOp> ops;
    bool has_data = false;
    auto data_not_whole = [](const RecOp& op) {
      std::ostringstream o;
      o << "the data of " << op.oid << " at " << op.off << " is not whole";
      return o.str();
    };
    try {
      using ceph::decode;
      auto p = bl.cbegin();
      uint32_t nops;
      decode(nops, p);
      for (uint32_t i = 0; i < nops; ++i) {
        RecOp& op = ops.emplace_back();
        decode_op(p, op, ghobj);
        if (op.kind == rWrite) {
          if (op.e.alloc < sb.data_off || op.e.alloc_blocks == 0 ||
              block_of(op.e.alloc) + op.e.alloc_blocks > nblocks) {
            replay_end = "it names blocks outside the data region";
            co_return false;
          }
          has_data = true;
          if (safe) continue;
          rt::AlignedBuf d(uint64_t(op.e.alloc_blocks) * kBlock);
          if (co_await pread_all(d.data(), d.size(), op.e.alloc) < 0 || crc(d.data(), d.size()) != op.e.crc) {
            replay_end = data_not_whole(op);
            co_return false;
          }
        } else if (op.kind == rWriteInline) {
          uint64_t at = rt::align_up(sizeof(RecHdr) + h.payload_len) + op.e.alloc;
          uint64_t n = uint64_t(op.e.alloc_blocks) * kBlock;
          if (at + n > h.total_len || crc(rec.data() + at, n) != op.e.crc) {
            replay_end = data_not_whole(op);
            co_return false;
          }
        }
      }
    } catch (const ceph::buffer::error&) {
      replay_end = "it cannot be decoded";
      co_return false;
    }
    unchecked += safe && has_data;
    inline_base = phys(head_v) + rt::align_up(sizeof(RecHdr) + h.payload_len);
    for (auto& op : ops) {
      if (converting && op.kind == rWrite) replayed_blocks.emplace_back(block_of(op.e.alloc), op.e.alloc_blocks);
      if (op.kind == rWriteInline) inline_blocks += op.e.alloc_blocks;
      if (!converting && op.kind == rWrite)
        for (uint64_t b = block_of(op.e.alloc), i = b; i < b + op.e.alloc_blocks; ++i)
          if (bit(i)) written_again[i] = next_lsn;
      apply(op, next_lsn);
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
          bool empty = true;
          for (auto& [lo, hi] : ranges)
            if (empty)
              index.scan(lo, [&, &hi = hi](const ghobject_t& o) {
                if (!(o < hi)) return false;
                auto m = made.find(o);
                empty = m != made.end() && !m->second;
                return empty;
              });
          if (!empty) return -ENOTEMPTY;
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
          if (need_exist && (made.count(op.oid) ? made[op.oid] : index.find(op.oid) != nullptr)) {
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

  // Is there room for a transaction: `blocks` of data, and changes to about
  // `keys` entries of the index, `bytes` in all? With what is left for the
  // pages of the checkpoints to come: those must never fail for want of
  // space. A little more is kept for commits that remove something, and some
  // of it for small ones without data: an OSD writes a log entry with every
  // delete, and its maps and PG infos to start at all, so a store full to the
  // brim could not be emptied. Half of the reserve is for the large ones: what
  // others have logged already (a replica's write) is not to be refused.
  static constexpr uint64_t kSmallGrowth = 16 << 10;
  // What a commit that removes something may set and still count as one.
  static constexpr uint64_t kSmallPuts = 4 << 10;
  uint64_t reserve() const {
    return std::max(std::clamp<uint64_t>(nblocks / 64, 64, 4096), 2 * index.blocks_for(8, kSmallGrowth));
  }
  // What only transactions that remove objects, and do nothing else, may take: one of them
  // always goes in (Index::blocks_for(), case 9). All others leave it free, besides
  // what they left before: so what one kind may take that another may not is as it was.
  // It grows with the largest page, all of it, as the pages above the leaves do
  // (`wide` in Index::blocks_for()): those above the counts of shared blocks as well.
  uint64_t own(const Need& n = {}) const {
    if (!opts.keep_own) return 0;
    return (one_object(n) + own_counts) * own_wide(n);
  }
  // Without counts, by case 9: 64, or more with long keys in the tree. (With the 7 that
  // count_blocks_ has on top.)
  uint64_t one_object(const Need& n = {}) const { return std::max<uint64_t>(64, index.blocks_for(5, 512, n.longest) + 7); }
  uint64_t own_wide(const Need& n = {}) const {
    return 1 + std::max(index.largest(), n.largest / kBlock + 1) / 512;
  }
  // Of own(), for the counts of shared blocks: nblocks / 420, and less only on a store that
  // an older build has filled further than we would. What is there beyond the room that
  // deletes need is taken then, more with each checkpoint, until it is all.
  uint64_t own_counts = 0;
  void keep_own() {
    const uint64_t free = nblocks - used_blocks;
    const uint64_t others = slack() / 2 + reserve() / 2 + index.blocks_needed() + inline_blocks;
    const uint64_t room = (free - std::min(free, others)) / own_wide();
    own_counts = std::max(own_counts, std::min(nblocks / 420 + 4, room - std::min(room, one_object())));
  }
  static bool large(const Need& n) { return n.blocks || n.bytes > kSmallGrowth; }
  // `spare`: blocks that must be left on top.
  // (With what an entry has besides: an object's is some 200 bytes.)
  uint64_t needed(Need n) const {
    n.bytes += 256 * n.keys;
    return index.blocks_needed(n);
  }
  bool have_room(const Need& n, uint64_t spare = 0) const {
    const uint64_t free = nblocks - used_blocks;
    uint64_t keep = needed(n) + inline_blocks;
    if (!n.only_removes) keep += own(n);
    if (!n.removes || n.blocks || n.puts > kSmallPuts) keep += reserve() / (large(n) ? 2 : 4);
    return n.blocks + keep + spare <= free;
  }
  // For new transactions (Store::admit()): more is kept, so that no commit let
  // in is refused: a delete with its log entry, and the log's trim, always fits.
  uint64_t spare() const {
    return std::max(std::clamp<uint64_t>(nblocks / 64, 64, 4096), 2 * index.blocks_for(40, kSmallGrowth));
  }
  uint64_t slack() const { return spare() + reserve() / 2; }
  bool may_enter(Need n) const {
    uint64_t more = n.frees() ? 0 : slack();
    more -= std::min(more, n.into_slack);
    n.blocks += queued.blocks;
    n.keys += queued.keys + n.log_keys;
    n.bytes += queued.bytes + n.log_bytes;
    n.pairs += queued.pairs;
    n.large += queued.large;
    n.held += queued.held;
    n.counts += queued.counts;
    n.longest = std::max(n.longest, queued.longest);
    n.longs += queued.longs;
    n.long_bytes += queued.long_bytes;
    return have_room(n, more);
  }
  // What the commits that have not changed the index yet need.
  Need queued;
  class Queued {
   public:
    explicit Queued(Impl* s) : s_(s) {}
    ~Queued() { set({}); }
    Queued(const Queued&) = delete;
    void set(const Need& n) {
      auto& q = s_->queued;
      q.blocks += n.blocks - n_.blocks;
      q.keys += n.keys - n_.keys;
      q.bytes += n.bytes - n_.bytes;
      q.pairs += n.pairs - n_.pairs;
      q.large += n.large - n_.large;
      q.held += n.held - n_.held;
      q.counts += n.counts - n_.counts;
      q.longs += n.longs - n_.longs;
      q.long_bytes += n.long_bytes - n_.long_bytes;
      q.longest = q.keys || q.long_bytes ? std::max(q.longest, n.longest) : 0;  // (until none is queued)
      n_ = n;
    }

   private:
    Impl* s_;
    Need n_;
  };
  // An omap change of so many keys is looked up in the tree (Index::LeafWalk):
  // keys that go into one leaf rewrite it once.
  static constexpr size_t kWalk = 8;
  // exact: with that; reads the index.
  // Entries that change as an object goes, besides its own: the leaves at the ends of
  // its omap and of its extents. (And counts for blocks that others share: shares_of().)
  static constexpr uint64_t kMostGone = 4;
  uint64_t gone_of(const Onode& on) const {
    return (on.has_omap ? 2 : 0) + (on.segmented ? 2 : 0);
  }
  // Parts that the extents of an object make.
  static uint64_t parts_of(const Onode& on) {
    return on.extents.empty() ? 0 : std::min<uint64_t>(on.extents.size(), (on.size >> Index::kSegmentShift) + 1);
  }
  // Where the counts are of who shares its blocks, from lo to hi (Index::count_span()).
  uint64_t shares_of(const Onode& on, bool all = false, uint64_t lo = 0, uint64_t hi = UINT64_MAX) const {
    std::vector<uint64_t> groups;
    for (auto it = first_extent(on, lo); it != on.extents.end() && it->first < hi; ++it) {
      auto& e = it->second;
      if (e.alloc < sb.data_off || in_log(e.alloc) || !(all || e.shared)) continue;
      each_group(e.alloc / kBlock, e.alloc_blocks, [&](uint64_t g, uint32_t, uint32_t) {
        if (groups.empty() || groups.back() != g) groups.push_back(g);
      });
    }
    return Index::count_span(std::move(groups));
  }
  // An extent cut within a block makes two pieces that share it: a count more.
  uint64_t cut_at(const Onode& on, uint64_t at) const {
    const auto it = first_extent(on, at);
    if (it == on.extents.end() || it->first >= at) return 0;
    return (it->second.skip + (at - it->first)) % kBlock ? Index::kApart : 0;
  }
  // The leaves that the keys of large omap changes go into now.
  template <typename Ops, typename Omap>
  uint64_t walks_of(const Ops& ops, Omap omap) const {
    uint64_t n = 0;
    for (auto& op : ops)
      if (omap(op) && op.kv.size() >= kWalk) n += index.leaves_of(index.find(op.oid).get(), op.kv);
    return n;
  }
  static void put_key(Need* n, uint64_t size) {
    n->longest = std::max(n->longest, size);
    n->longs += Index::past_short(size) > 0;
    n->long_bytes += Index::past_short(size);
  }
  Need need_of(const Txn& txn, bool exact) const {
    Need n;
    const ghobject_t* last = nullptr;
    // Of the last object: its extents' bytes with what is written, whether they are in
    // parts, and the writes before that.
    uint64_t written = 0, before = 0, held = 0;
    bool parted = false;
    for (auto& op : txn.ops_) {
      if (!Txn::is_coll_op(op.kind)) {
        const bool again = last && *last == op.oid;
        OnodeRef on = exact ? index.find(op.oid) : nullptr;
        if (!again) {
          put_key(&n, object_key_size(op.oid));
          written = on ? on->extent_bytes : 0;
          parted = on && on->segmented;
          held = exact ? index.unheld(op.oid, on.get()) : 0;
          n.held += held;
        }
        // A write can change three parts of the extents more than it is long, if the
        // object has parts: where it begins and ends, and where an extent that it cuts
        // begins. The object gets its parts all at once.
        uint64_t parts = 0;
        if (op.kind == Txn::kWrite) {
          const uint64_t len = op.data.length();
          written += kExtent * blocks_for(len);
          if (!exact || parted || written > Index::kInlineExtents) {
            parts = (len >> Index::kSegmentShift) + 3;
            if (on && !std::exchange(parted, true)) parts += parts_of(*on);
            if (again) parts += 3 * std::exchange(before, 0);
          } else {
            before = again ? before + 1 : 1;
          }
        }
        n.keys += parts;
        if (op.kind == Txn::kRemove) {
          n.held -= std::exchange(held, 0);  // (it is not written again)
          n.keys += !exact ? 4 : on ? gone_of(*on) : 0;
          if (on) n.counts += shares_of(*on);
        } else {
          n.large += 1 + parts;
        }
        // What goes in a range changes the leaves at its ends: of the omap, and of the
        // extents. And blocks that others share are counted anew.
        if (op.kind == Txn::kWrite && on) {
          const uint64_t end = op.off + op.data.length();
          n.counts += shares_of(*on, false, op.off, end) + cut_at(*on, op.off) + cut_at(*on, end);
        }
        // (What the ops before have written, or cut, is not in the index yet.)
        if ((op.kind == Txn::kWrite || op.kind == Txn::kTruncate) && again) n.counts += 2 * Index::kApart;
        if (op.kind == Txn::kTruncate && on && op.off < on->size) {
          const uint64_t p = on->segmented ? parts_of(*on) : 0;
          n.keys += p;
          n.counts += cut_at(*on, op.off) + shares_of(*on, false, op.off);
          n.large += p;
        }
        if (op.kind == Txn::kOmapClear || op.kind == Txn::kOmapRmRange) n.keys += 2;
        if (op.kind == Txn::kRename || op.kind == Txn::kClone || op.kind == Txn::kCloneRange) put_key(&n, object_key_size(op.oid2));
        if (op.kind == Txn::kRename) ++n.keys, ++n.large;  // the old name, and the new one
        last = &op.oid;
      }
      n.removes |= op.kind == Txn::kRemove || op.kind == Txn::kOmapRm || op.kind == Txn::kOmapRmRange;
      n.drops |= op.kind == Txn::kRemove;
      n.creates |= op.kind == Txn::kTouch || op.kind == Txn::kClone || op.kind == Txn::kCloneRange ||
                   op.kind == Txn::kRename;
      // Not the OSD's own: a PG's object, with its log, has no name, and the maps
      // are in pool -1. It stops if those are refused, so they may go to the brim.
      if (const auto& o = op.oid.hobj; !o.oid.name.empty() && o.pool != -1) {
        if ((op.kind == Txn::kSetAttr && !op.name.starts_with('@')) || op.kind == Txn::kOmapHeader)
          n.puts += 1 + op.name.size() + op.data.length();
        if (op.kind == Txn::kOmapSet)
          for (auto& [k, v] : op.kv) n.puts += k.size() + v.length();
        n.puts_omap |= op.kind == Txn::kOmapHeader || (op.kind == Txn::kOmapSet && !op.kv.empty());
      }
      n.blocks += blocks_for(op.data.length()) * (op.kind == Txn::kWrite);
      if (exact && op.kv.size() >= kWalk) {
        n.keys += 1 + index.leaves_of(index.find(op.oid).get(), op.kv);
        n.bytes += kPair * op.kv.size();
        n.pairs += op.kv.size();
      } else {
        n.keys += 1 + op.kv.size();
      }
      n.bytes += op.name.size() + (op.kind == Txn::kWrite ? kExtent * blocks_for(op.data.length()) : op.data.length());
      if (!op.kv.empty()) {
        uint64_t bytes = 0, large = 0, largest = 0, longest = 0, longs = 0, past = 0;  // (here, not in n: kept in registers)
        for (auto& [k, v] : op.kv) {
          const uint64_t size = k.size() + v.length(), key = Index::kOmapKey + k.size(), more = Index::past_short(key);
          bytes += size;
          largest = std::max(largest, size);
          large += Index::large_pair(k.size(), v.length());
          longest = std::max(longest, key);
          longs += more > 0;
          past += more;
        }
        n.bytes += bytes;
        n.large += large;
        n.largest = std::max(n.largest, largest);
        n.longest = std::max(n.longest, longest);
        n.longs += longs;
        n.long_bytes += past;
      }
      if (op.kind != Txn::kWrite) n.largest = std::max<uint64_t>(n.largest, op.data.length());
    }
    n.only_removes = txn.only_removes();
    return n;
  }
  static constexpr uint64_t kPair = 48;  // an omap entry, besides its key and value
  // An extent, with its checksum: on a store without long runs of free blocks a write
  // goes in pieces, down to one block each.
  static constexpr uint64_t kExtent = 30;
  // What the clones of a transaction copy: each has entries of its own for the
  // omap and extents. Reads the index.
  Need need_of_clones(const Txn& txn) const {
    Need n;
    uint64_t keys = 0, bytes = 0, large = 0, counts = 0, longs = 0, long_bytes = 0;  // that the transaction itself put before
    for (auto& op : txn.ops_) {
      if (op.kind == Txn::kClone || op.kind == Txn::kCloneRange) {
        const OnodeRef to = index.find(op.oid2);
        n.held += index.unheld(op.oid2, to.get());
        if (to) n.keys += gone_of(*to), n.counts += shares_of(*to);
        if (OnodeRef on = index.find(op.oid)) {
          n.bytes += on->extent_bytes + 64 * on->extents.size();
          // (Of both: the first one's extents are marked as shared, too.)
          n.keys += 1 + 2 * parts_of(*on);
          n.large += 2 * (1 + parts_of(*on));
          n.counts += 4 * Index::kApart + shares_of(*on, true);
          if (op.kind == Txn::kClone) {
            n.bytes += on->omap_header.length();
            for (auto& [k, v] : on->xattrs) n.bytes += k.size() + v.length();
            n.largest = std::max(n.largest, on->memory);
            n.keys += 2;  // (one after the other, where the new object's go)
            index.omap_scan(*on, "", false, [&](std::string_view k, std::string_view v) {
              n.bytes += kPair + k.size() + v.size();
              ++n.pairs;
              put_key(&n, Index::kOmapKey + k.size());
              n.large += Index::large_pair(k.size(), v.size());
              n.largest = std::max<uint64_t>(n.largest, k.size() + v.size());
              return true;
            });
          }
        }
        n.keys += keys;
        n.bytes += bytes;
        n.large += large;
        n.counts += counts;
        n.longs += longs;
        n.long_bytes += long_bytes;  // (`longest` is in need_of())
      }
      if (op.kind == Txn::kWrite) counts += Index::kApart * (blocks_for(op.data.length()) + 1);  // (in pieces, all over the store)
      ++large;
      keys += op.kv.size();
      bytes += op.kind == Txn::kWrite ? 0 : op.data.length();
      for (auto& [k, v] : op.kv) {
        bytes += k.size() + v.length();
        longs += Index::past_short(Index::kOmapKey + k.size()) > 0;
        long_bytes += Index::past_short(Index::kOmapKey + k.size());
        large += Index::large_pair(k.size(), v.length());
      }
    }
    return n;
  }
  static bool clones(const Txn& txn) {
    return std::any_of(txn.ops_.begin(), txn.ops_.end(),
                       [](auto& op) { return op.kind == Txn::kClone || op.kind == Txn::kCloneRange; });
  }
  static void add(Need* n, const Need& more) {
    n->blocks += more.blocks;
    n->keys += more.keys;
    n->bytes += more.bytes;
    n->puts += more.bytes;
    n->pairs += more.pairs;
    n->large += more.large;
    n->held += more.held;
    n->counts += more.counts;
    n->largest = std::max(n->largest, more.largest);
    n->longest = std::max(n->longest, more.longest);
    n->longs += more.longs;
    n->long_bytes += more.long_bytes;
  }
  bool unsettled() const {
    return queued.keys || queued.blocks || index.dirty() || index.frozen() || !pending_free.empty() || !limbo.empty();
  }
  // A wait of a commit: in the store's counts and in its record, so that these cannot differ.
  class Waiting {
   public:
    Waiting(CommitTrack* t, CommitTrack::Cause c, uint64_t* n, uint64_t* us, uint64_t* us2 = nullptr)
        : w_(t ? &t->waits[c] : nullptr), us_(us), us2_(us2), t0_(rt::Clock::now()) {
      ++*n;
      if (w_ && w_->n++ == 0) w_->from = t0_;
    }
    Waiting(const Waiting&) = delete;
    ~Waiting() {
      const auto took = rt::Clock::now() - t0_;
      if (w_) w_->ns += uint64_t(std::chrono::nanoseconds(took).count());
      const auto us = uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(took).count());
      *us_ += us;
      if (us2_) *us2_ += us;
    }

   private:
    CommitTrack::Wait* w_;
    uint64_t *us_, *us2_;
    rt::Clock::time_point t0_;
  };
  // A transaction that waits for free space, counted once however often it looks.
  // (One that is refused at once has not waited.)
  class RoomWait {
   public:
    // commit: it is a commit's, for its record (if any) and the count of these.
    explicit RoomWait(Impl* s, bool commit = false, CommitTrack* t = nullptr) : s_(s), commit_(commit), t_(t) {}
    RoomWait(const RoomWait&) = delete;
    void begin() {
      if (w_) return;
      w_.emplace(t_, CommitTrack::kSpace, &s_->room_waits, &s_->room_wait_us, commit_ ? &s_->commit_space_wait_us : nullptr);
      if (commit_) ++s_->commit_space_waits;
      ++s_->room_waiting;
    }
    uint64_t last = 0;  // checkpoints until then: see wait_for_room()
    ~RoomWait() {
      if (w_) --s_->room_waiting;
    }

   private:
    Impl* s_;
    const bool commit_;
    CommitTrack* t_;
    std::optional<Waiting> w_;
  };
  // Waits until ok() says there is room. What a checkpoint frees may be all it
  // takes: two, as the first may have begun before the blocks were freed. (Two in all, also
  // for one that comes back with the same `wait`, as it needs something else by now.)
  template <typename Ok>
  rt::Task<int> wait_for_room(Ok ok, RoomWait* wait, bool refuse_closing = false) {
    if (!wait->last) wait->last = checkpoints + 2;
    for (const uint64_t last = wait->last; !ok();) {
      const bool frees = !pending_free.empty() || index.frozen() || index.dirty();
      if (limbo.empty() && !(frees && checkpoints < last)) co_return -ENOSPC;
      if (frees && checkpoints < last) start_checkpoint();
      wait->begin();
      co_await progress.wait_for(progress.value() + 1);
      if (failed) co_return -EIO;
      if (closing && refuse_closing) co_return -ESHUTDOWN;
    }
    co_return 0;
  }
  uint64_t limbo_blocks = 0;
  double fullness() const {
    if (!nblocks) return 0;
    const uint64_t freed = pending_free_blocks + limbo_blocks + index.obsolete_blocks();
    const uint64_t taken = used_blocks - std::min(used_blocks, freed) + inline_blocks +
                           index.bytes_to_tree() / kBlock + reserve() + spare() + own();
    return std::min(1.0, double(taken) / double(nblocks));
  }
  // Releases the next commit in line, whichever way this one ends.
  class Turn {
   public:
    explicit Turn(Impl* s) : s_(s), n_(s->next_turn++) {}
    ~Turn() { end(); }
    Turn(const Turn&) = delete;
    bool mine() const { return s_->turn.value() == n_; }
    auto wait() { return s_->turn.wait_for(n_); }
    void end() {
      if (s_) std::exchange(s_, nullptr)->turn.advance(n_ + 1);
    }

   private:
    Impl* s_;
    uint64_t n_;
  };

  // Commits running, for close(): it refuses new ones and waits for these.
  bool closing = false;
  rt::WaitGroup commits;
  struct Running {
    explicit Running(Impl* s) : s(s) { s->commits.add(); }
    ~Running() { s->commits.done(); }
    Running(const Running&) = delete;
    Impl* s;
  };

  // What a commit writes: a buffer of its own, or whole blocks where the caller
  // has them. Those are kept, and nobody may change them, until the write ends.
  class WriteBuf {
   public:
    WriteBuf(rt::AlignedBuf b) : own_(std::move(b)) {}
    WriteBuf(ceph::bufferptr p) : theirs_(std::move(p)) {}
    const char* data() const { return theirs_.length() ? theirs_.c_str() : own_.data(); }
    size_t size() const { return theirs_.length() ? theirs_.length() : own_.size(); }

   private:
    rt::AlignedBuf own_;
    ceph::bufferptr theirs_;
  };

  // Commits made in one pass of the reactor share a log record: an I/O costs
  // more CPU than the rest of a small commit. Their ops are one after the
  // other in it, as if they were one transaction, so a crash keeps all of them
  // or none (none is acked before all are written). Blocks next to each other
  // are given to small writes in turn, so their data goes in few writes too.
  struct Group {
    uint64_t lsn = 0, first_lsn = 0;  // (first_lsn: of a wrap record before it, if there is one)
    uint64_t room = 0;                // the most its record may take, kept free in the log
    uint32_t nops = 0;
    ceph::bufferlist ops;
    std::vector<rt::AlignedBuf> inline_data;                // after the payload, in order
    std::vector<std::pair<WriteBuf, uint64_t>> writes;      // buffer, where on the device
    rt::WaitGroup wg;
    int err = 0;
    std::chrono::steady_clock::time_point written{};

    static uint64_t payload_at(uint64_t ops_len) { return sizeof(RecHdr) + sizeof(uint64_t) + sizeof(uint32_t) + ops_len; }
    bool fits(uint64_t more) const { return payload_at(ops.length() + more) <= room; }
  };
  static constexpr uint64_t kGroupWrite = 256 << 10;  // the most data in one write
  std::shared_ptr<Group> open_group;  // takes more commits; its record has no place in the log yet
  // At most a quarter of the log in one record: there is room for it, and for
  // what a record leaves unused at the end of the log, once a checkpoint is done.
  uint64_t max_record() const { return sb.log_size / 4 - std::min(kBlock, sb.log_size / 4); }
  uint64_t group_room(uint64_t rec_len) const {
    return std::max(rec_len, std::min<uint64_t>(64 << 10, sb.log_size / 4));
  }

  rt::AlignedBuf make_record(uint64_t lsn, uint64_t vpos, uint64_t total, uint32_t flags,
                             const ceph::bufferlist& payload) const {
    rt::AlignedBuf b(total, rt::AlignedBuf::Uninit{});
    const uint64_t used = sizeof(RecHdr) + payload.length();
    payload.begin().copy(payload.length(), b.data() + sizeof(RecHdr));
    std::memset(b.data() + used, 0, rt::align_up(used) - used);
    RecHdr h{};
    h.magic = kRecMagic;
    h.store_id = sb.store_id;
    h.gen = gen;
    h.lsn = lsn;
    h.vpos = vpos;
    h.total_len = uint32_t(total);
    h.flags = flags;
    if (payload.length()) {
      h.payload_len = payload.length();
      h.payload_crc = crc(b.data() + sizeof(RecHdr), payload.length());
    }
    h.hdr_crc = crc(reinterpret_cast<const char*>(&h), offsetof(RecHdr, hdr_crc));
    std::memcpy(b.data(), &h, sizeof h);
    return b;
  }
  // A new group, for a record of rec_len bytes or more. There is space.
  void start_group(uint64_t room) {
    auto g = open_group = std::make_shared<Group>();
    g->room = room;
    g->first_lsn = next_lsn;
    const uint64_t lap_end = (head_v / sb.log_size + 1) * sb.log_size;
    if (head_v + room > lap_end) {
      g->writes.emplace_back(make_record(next_lsn++, head_v, kBlock, kRecWrap, {}), phys(head_v));
      head_v = lap_end;
    }
    g->lsn = next_lsn++;
  }
  // The open group, if there is one, takes no more commits: its record gets
  // its place in the log, and all of it is written.
  void seal() {
    auto g = std::exchange(open_group, nullptr);
    if (!g) return;
    ceph::bufferlist payload;
    // (Once the store has failed `durable` lets all go that wait for it: it says nothing then.)
    const uint64_t safe = failed ? 0 : std::min(durable.value(), g->first_lsn);
    ceph::encode(safe, payload);
    ceph::encode(g->nops, payload);
    payload.claim_append(g->ops);
    uint64_t at = rt::align_up(sizeof(RecHdr) + payload.length()), len = at;
    for (auto& b : g->inline_data) len += b.size();
    auto rec = make_record(g->lsn, head_v, len, kRecGhobj | kRecSafe, payload);
    for (auto& b : g->inline_data) {
      std::memcpy(rec.data() + at, b.data(), b.size());
      at += b.size();
    }
    g->inline_data.clear();
    g->writes.emplace_back(std::move(rec), phys(head_v));
    head_v += len;
    rt::spawn(write_group(this, std::move(g)));
  }
  // Once the other tasks that are ready have run, some of which may be commits.
  static rt::Task<void> seal_soon(std::shared_ptr<Impl> s, std::shared_ptr<Group> g) {
    co_await s->r.yield();
    if (s->open_group == g) s->seal();
  }
  // Record(s) and data in parallel, neighbours in one write.
  static rt::Task<void> write_group(Impl* s, std::shared_ptr<Group> g) {
    auto self = s->shared_from_this();
    const auto w0 = std::chrono::steady_clock::now();
    auto& w = g->writes;
    std::sort(w.begin(), w.end(), [](auto& a, auto& b) { return a.second < b.second; });
    auto io = [](Impl* s, Group* g, size_t i, size_t j) -> rt::Task<void> {
      std::vector<iovec> v;
      for (size_t k = i; k < j; ++k) v.push_back({const_cast<char*>(g->writes[k].first.data()), g->writes[k].first.size()});
      if (int rc = co_await s->pwritev_all(v, g->writes[i].second); rc < 0) g->err = rc;
      g->wg.done();
    };
    for (size_t i = 0, j; i < w.size(); i = j) {
      uint64_t len = w[i].first.size();
      for (j = i + 1; j < w.size() && w[j].second == w[i].second + len && len + w[j].first.size() <= kGroupWrite; ++j)
        len += w[j].first.size();
      g->wg.add();
      rt::spawn(io(s, g.get(), i, j));
    }
    co_await g->wg.wait();
    if (g->err == 0) g->written = std::chrono::steady_clock::now();
    if (g_store_prof_on) {
      ++g_commit_prof.groups;
      g_commit_prof.group_write_ns += (std::chrono::steady_clock::now() - w0).count();
    }
    if (g->err < 0) {
      // The index already has the change; stop accepting writes.
      s->fail_store(std::string("a commit's write: ") + std::strerror(-g->err));
      co_return;
    }
    for (uint64_t l = g->first_lsn; l <= g->lsn; ++l) s->complete(l);
  }

  rt::Task<int> commit(Txn txn) {
    using ceph::encode;
    if (closing) co_return -ESHUTDOWN;
    Running running(this);
    Turn my(this);
    auto pt0 = std::chrono::steady_clock::now();
    CommitTrack* const track = txn.track.get();
    const bool times = track && !txn.step;
    if (track && track->began == CommitTrack::Time{}) track->began = pt0;
    bool captures = false, coll_ops = false;
    for (auto& op : txn.ops_) {
      captures |= op.kind == Txn::kClone || op.kind == Txn::kCloneRange || op.kind == Txn::kRename;
      coll_ops |= Txn::is_coll_op(op.kind);
    }
    // What it was let in with counts from the start, until it is in the index:
    // what clones copy is only known once it is read.
    Need need = txn.need ? *txn.need : need_of(txn, false);
    need.keys += need.log_keys;
    need.bytes += need.log_bytes;
    Queued q(this);
    q.set(need);
    // What the ops read of the index, in memory. Not waiting for our turn
    // first, so that commits waiting for the disk do so together.
    uint64_t looked = 0;  // the tree it looked at
    auto look_all = [&] {
      for (auto& op : txn.ops_) look(op);
      if (coll_ops) check_colls(txn);
      need = need_of(txn, true);
      if (captures && clones(txn)) add(&need, need_of_clones(txn));
      looked = index.root().next_page;
    };
    auto read_index = [&](auto look) -> rt::Task<void> {
      Waiting w(track, CommitTrack::kIndex, &index_waits, &index_wait_us);
      co_await index.read(look);
    };
    if (!read_ready(look_all)) co_await read_index(look_all);
    if (!my.mine()) {
      Waiting w(track, CommitTrack::kTurn, &turn_waits, &turn_wait_us);
      while (!my.mine()) co_await my.wait();
    }
    // (Once read() is back we go on: what the ops read can be more than the
    // index's cache holds, and would never be found there all at once.)
    if (!failed && !read_ready(look_all)) co_await read_index(look_all);
    if (failed) co_return -EIO;

    q.set(need);
    // After a wait the tree may be another: keys that all went into one leaf may be in
    // thousands now. Then it is reckoned again, here and below.
    auto other_tree = [&] { return looked != index.root().next_page; };
    if (!have_room(need)) {
      RoomWait wait(this, true, track);
      do {
        if (int rc = co_await wait_for_room([&] { return other_tree() || have_room(need); }, &wait); rc < 0) co_return rc;
        while (other_tree())
          if (!read_ready(look_all)) co_await read_index(look_all);
        if (failed) co_return -EIO;
        q.set(need);
      } while (!have_room(need));
    }
    if (coll_ops) {
      if (int rc = check_colls(txn); rc < 0) co_return rc;
      uint64_t more = 0;
      for (auto& op : txn.ops_)
        if (op.kind == Txn::kMkColl || op.kind == Txn::kCollBits) more += op.cid.encoded_size() + 4;
      if (more && !colls_fit(more)) co_return -ENOSPC;
    }
    // Clones and renames: does what they need exist, as the transaction's
    // earlier ops leave it? The objects' sizes (none: no such object).
    std::set<const Txn::Op*> skipped;
    if (captures) {
      std::map<ghobject_t, std::optional<uint64_t>> view;
      auto size_of = [&](const ghobject_t& o) -> std::optional<uint64_t>& {
        auto [it, fresh] = view.try_emplace(o);
        if (fresh)
          if (OnodeRef on = index.find(o)) it->second = on->size;
        return it->second;
      };
      auto grow = [&](const ghobject_t& o, uint64_t to) {
        auto& s = size_of(o);
        s = std::max(s.value_or(0), to);
      };
      for (auto& op : txn.ops_) {
        switch (op.kind) {
          case Txn::kWrite:
            grow(op.oid, op.data.length() ? op.off + op.data.length() : 0);
            break;
          case Txn::kTruncate:
            size_of(op.oid) = op.off;
            break;
          case Txn::kRemove:
            size_of(op.oid).reset();
            break;
          case Txn::kTouch: case Txn::kSetAttr: case Txn::kVersion: case Txn::kOmapSet: case Txn::kOmapHeader:
            grow(op.oid, 0);
            break;
          case Txn::kClone:
            if (!size_of(op.oid)) co_return -ENOENT;
            size_of(op.oid2) = uint64_t(*size_of(op.oid));
            break;
          case Txn::kCloneRange:
            if (!size_of(op.oid)) co_return -ENOENT;
            if (op.off + op.len > *size_of(op.oid)) co_return -EINVAL;
            grow(op.oid2, op.off2 + op.len);
            break;
          case Txn::kRename:
            if (!size_of(op.oid)) {  // nothing to rename
              skipped.insert(&op);
              break;
            }
            if (size_of(op.oid2)) co_return -EEXIST;
            size_of(op.oid2) = uint64_t(*size_of(op.oid));
            size_of(op.oid).reset();
            break;
          default:
            break;
        }
      }
    }

    // The ops as records, to encode into the log record and to apply. Data
    // is checksummed and given its blocks. It is copied into aligned buffers
    // first, unless it is whole blocks that lie aligned in one buffer already.
    struct DataIo {
      WriteBuf buf;
      uint64_t off;
    };
    std::vector<DataIo> data;
    std::vector<rt::AlignedBuf> inline_data;  // after the payload, in order
    uint64_t inline_bytes = 0;
    ceph::bufferlist ops;
    // (Its blocks are taken from here on, and what it needs besides is what counts.)
    const uint64_t walks = walks_of(txn.ops_, [](auto& op) { return op.kind == Txn::kOmapSet || op.kind == Txn::kOmapRm; });
    std::vector<RecOp> recops;
    recops.reserve(txn.ops_.size());
    auto rec = [&](uint8_t kind, const ghobject_t& o) -> RecOp& {
      auto& op = recops.emplace_back();
      op.kind = kind;
      op.oid = o;
      return op;
    };
    auto rec_coll = [&](uint8_t kind, const coll_t& c, int bits) {
      auto& op = recops.emplace_back();
      op.kind = kind;
      op.cid = c;
      op.bits = bits;
    };
    // Bytes [from, from + len) of a write, to nb blocks at `at` (0: in the record).
    auto rec_write = [&](const Txn::Op& op, uint64_t from, uint64_t len, uint64_t at, uint64_t nb) {
      auto in = op.data.begin(from);
      ceph::bufferptr whole;
      if (at && len == nb * kBlock) {
        whole = in.get_current_ptr();
        if (whole.length() < len || !whole.is_aligned(kBlock)) whole = {};
        else whole.set_length(len);
      }
      rt::AlignedBuf b;
      if (whole.length()) {
        g_commit_prof.direct_bytes += len;
      } else {
        b = rt::AlignedBuf(nb * kBlock, rt::AlignedBuf::Uninit{});
        in.copy(len, b.data());
        std::memset(b.data() + len, 0, b.size() - len);
        g_commit_prof.copied_bytes += len;
      }
      auto& w = rec(at ? rWrite : rWriteInline, op.oid);
      w.off = op.off + from;
      w.e.alloc = at ? at : inline_bytes;  // inline: from the end of the payload, for now
      w.e.alloc_blocks = uint32_t(nb);
      w.e.len = uint32_t(len);
      checksum(whole.length() ? whole.c_str() : b.data(), uint32_t(nb), w.e);
      if (at) {
        data.push_back({whole.length() ? WriteBuf(std::move(whole)) : WriteBuf(std::move(b)), at});
      } else {
        inline_bytes += b.size();
        inline_data.push_back(std::move(b));
      }
    };
    // Gives back the blocks taken for this transaction's writes so far.
    auto undo = [&] {
      for (auto& d : data) set_bits(block_of(d.off), d.buf.size() / kBlock, false);
    };
    for (auto& op : txn.ops_) {
      switch (op.kind) {
        case Txn::kTouch: rec(rTouch, op.oid); break;
        case Txn::kRemove: rec(rRemove, op.oid); break;
        case Txn::kRmAttrs: rec(rRmAttrs, op.oid); break;
        case Txn::kOmapClear: rec(rOmapClear, op.oid); break;
        case Txn::kTruncate: rec(rTruncate, op.oid).off = op.off; break;
        case Txn::kVersion: rec(rVersion, op.oid).off = op.off; break;
        case Txn::kRmAttr: rec(rRmAttr, op.oid).name = std::move(op.name); break;
        case Txn::kOmapSet: rec(rOmapSet, op.oid).kv = std::move(op.kv); break;
        case Txn::kOmapRm: rec(rOmapRm, op.oid).kv = std::move(op.kv); break;
        case Txn::kOmapHeader: rec(rOmapHeader, op.oid).data = std::move(op.data); break;
        case Txn::kSetAttr: {
          auto& a = rec(rSetAttr, op.oid);
          a.name = std::move(op.name);
          a.data = std::move(op.data);
          break;
        }
        case Txn::kOmapRmRange: {
          auto& a = rec(rOmapRmRange, op.oid);
          a.name = std::move(op.name);
          a.name2 = std::move(op.name2);
          break;
        }
        case Txn::kClone: rec(rCloneOf, op.oid).oid2 = op.oid2; break;
        case Txn::kRename:
          if (!skipped.count(&op)) rec(rRename, op.oid).oid2 = op.oid2;
          break;
        case Txn::kCloneRange: {
          auto& a = rec(rCloneRangeOf, op.oid);
          a.oid2 = op.oid2;
          a.off = op.off;
          a.len = op.len;
          a.off2 = op.off2;
          break;
        }
        // Collections: checked above; each becomes "exists with these bits"
        // or "gone" records.
        case Txn::kRmColl: rec_coll(rCollRm, op.cid, 0); break;
        case Txn::kMergeColl:
          rec_coll(rCollRm, op.cid, 0);
          rec_coll(rCollSet, op.cid2, op.bits);
          break;
        case Txn::kMkColl: case Txn::kCollBits: case Txn::kSplitColl:
          rec_coll(rCollSet, op.cid, op.bits);  // create, new bits, or a split's source
          break;
        case Txn::kWrite: {
          const uint64_t len = op.data.length(), nb = blocks_for(len);
          if (len == 0) {
            rec(rTouch, op.oid);
            break;
          }
          if (len <= opts.inline_max && inline_bytes + nb * kBlock <= kInlinePerRecord) {
            rec_write(op, 0, len, 0, nb);  // in the record: one I/O for the whole commit
            break;
          }
          if (uint64_t at = allocate(nb)) {
            rec_write(op, 0, len, at, nb);
            break;
          }
          // No run that long: the write goes in pieces, one record each,
          // into whatever runs are free.
          for (uint64_t done = 0; done < len;) {
            uint64_t got = 0;
            const uint64_t at = allocate_some(blocks_for(len - done), &got);
            if (!at) {  // cannot happen: there is room
              undo();
              co_return -ENOSPC;
            }
            const uint64_t n = std::min(len - done, got * kBlock);
            rec_write(op, done, n, at, got);
            done += n;
            if (track) ++track->pieces;
          }
          ++split_writes;
          if (track) ++track->split;
          break;
        }
      }
    }
    for (auto& op : recops) encode_op(op, ops);
    auto pt1 = std::chrono::steady_clock::now();

    const uint64_t data_at = rt::align_up(Group::payload_at(ops.length()));
    const uint64_t rec_len = data_at + inline_bytes;
    if (rec_len > max_record()) {
      undo();
      co_return -E2BIG;
    }

    // Log space (a wrap record may be needed first), memory for the changes,
    // and no checkpoint moving the last inline data. Commits wait for them in
    // order: callers (PG logs) rely on it. (allocate() set the blocks' bits,
    // so they stay reserved meanwhile.)
    Need after = need;
    auto have_space = [&] {
      uint64_t lap_end = (head_v / sb.log_size + 1) * sb.log_size;
      const uint64_t most = (open_group ? open_group->room : 0) + group_room(rec_len);
      uint64_t need = head_v + most > lap_end ? (lap_end - head_v) + most : most;
      return head_v + need - tail_v <= sb.log_size;
    };
    auto have_memory = [&] {
      if (!index.dirty()) return changes_bytes() <= layer_max() || !index.frozen();
      if (changes_bytes() > layer_max()) return false;
      return !index.frozen() || double(index.live_bytes()) <= live_allowed();
    };
    // What depends on the tree and the layers, anew: the leaves that omap pairs go into, and
    // what the layer has not of the objects.
    auto look_recs = [&] {
      for (auto& op : recops) look(op);
      Need n = need;
      n.blocks = inline_bytes / kBlock;
      n.keys += walks_of(recops, [](auto& op) { return op.kind == rOmapSet || op.kind == rOmapRm; }) - walks;
      n.held = 0;
      std::set<ghobject_t> seen;
      for (auto& op : recops)
        for (auto* o : {&op.oid, &op.oid2})
          if (op.kind != rCollSet && op.kind != rCollRm && (o == &op.oid || op.kind == rCloneOf || op.kind == rCloneRangeOf || op.kind == rRename) &&
              seen.insert(*o).second)
            n.held += index.unheld(*o, index.find(*o).get());
      after = n;
      looked = index.root().next_page;
    };
    if (hold || !have_space() || !have_memory()) {
      const bool memory = !hold && have_space();
      Waiting w(track, memory ? CommitTrack::kMemory : CommitTrack::kLog, memory ? &memory_waits : &log_waits, &log_wait_us,
                memory ? &memory_wait_us : nullptr);
      RoomWait wait(this, true, track);
      for (bool ready = false;;) {
        if (failed) {
          undo();
          co_return -EIO;
        }
        if (!hold && have_space() && have_memory()) {
          if (ready && !other_tree()) break;
          if (!read_ready(look_recs)) co_await read_index(look_recs);
          ready = true;
          if (failed || other_tree() || have_room(after)) continue;
          if (int rc = co_await wait_for_room([&] { return other_tree() || have_room(after); }, &wait); rc < 0) {
            undo();
            co_return rc;
          }
          ready = false;
          continue;
        }
        ready = false;
        if (!hold && (!have_space() || changes_bytes() > layer_max())) start_checkpoint();
        ++paced;
        co_await progress.wait_for(progress.value() + 1);
        --paced;
      }
      need = after;
    }

    // No wait from here until it is applied. A commit with inline data has a
    // record of its own, whose place must be known now.
    const bool alone = inline_bytes > 0;
    if (open_group && (alone || !open_group->fits(ops.length()))) seal();
    const bool first = !open_group;
    if (first) start_group(group_room(rec_len));
    auto g = open_group;
    const uint64_t lsn = g->lsn;
    g->nops += uint32_t(recops.size());
    g->ops.claim_append(ops);
    for (auto& d : data) g->writes.emplace_back(std::move(d.buf), d.off);
    g->inline_data = std::move(inline_data);
    if (alone) {
      inline_base = phys(head_v) + data_at;
      inline_blocks += inline_bytes / kBlock;
    }

    auto pt2 = std::chrono::steady_clock::now();
    // Apply to the index now: later transactions build on this one.
    {
      const uint64_t most = needed(need);
      auto l = lock_index();
      for (auto& op : recops) apply(op, lsn);
      if (const uint64_t now = index.blocks_needed(); now > most) need_over = std::max(need_over, now - most);
    }
    // Objects that now point at data this commit writes, or (clones,
    // renames) that an earlier commit may still be writing.
    for (auto& op : recops) {
      const bool to2 = op.kind == rCloneOf || op.kind == rCloneRangeOf || op.kind == rRename;
      if (op.kind != rWrite && op.kind != rWriteInline && !to2) continue;
      const ghobject_t& o = to2 ? op.oid2 : op.oid;
      unwritten[o] = lsn;
      unwritten_q.emplace_back(lsn, o);
    }
    q.set({});
    if (auto f = std::move(txn.on_applied)) f();
    my.end();

    auto pt3 = std::chrono::steady_clock::now();
    ++commits_done;
    commits_beside_ckpt += ckpt_running;
    clone_commits += captures;
    if (track) ++track->commits;
    if (times) {
      track->applied = pt3;
      track->clones = captures;
      track->beside_ckpt = ckpt_running;
    }
    g_commit_prof.n++;
    g_commit_prof.ops_ns += (pt1 - pt0).count();
    g_commit_prof.rec_ns += (pt2 - pt1).count();
    g_commit_prof.apply_ns += (pt3 - pt2).count();
    if (alone) seal();
    else if (first) rt::spawn(seal_soon(shared_from_this(), g));
    // (Commits wait in the order they came, so they are acked in it.)
    co_await durable.wait_for(lsn + 1);
    if (g_store_prof_on) g_commit_prof.durable_ns += (std::chrono::steady_clock::now() - pt3).count();
    if (times) track->written = g->written;
    if (failed) co_return -EIO;
    if (times) track->durable = std::chrono::steady_clock::now();
    maybe_checkpoint();
    co_return 0;
  }

  // ---------------------------------------------------------------- fsck

  // Compares the copies of the superblock (and of the shard table, in shard
  // 0) with the one the store was opened from, calls bad for each that is not
  // the same, and with repair writes it again. They never change after mkfs,
  // so one that differs is damaged, or of another store. Returns how many it
  // wrote.
  rt::Task<uint64_t> check_copies(bool repair, std::function<void(std::string)> bad) {
    struct Set {
      const char* what;
      uint64_t base, size;
      rt::AlignedBuf want;
      size_t used;
    };
    std::vector<Set> sets;
    if (table) sets.push_back({"shard table", 0, table->dev_size, table->block(), ShardTable::kUsed});
    if (sb.copies) {
      auto b = sb.block();
      const size_t used = Superblock::used(b.data());
      sets.push_back({"superblock", base, sb.dev_size, std::move(b), used});
    }
    uint64_t wrote = 0;
    for (auto& s : sets)
      for (uint64_t at : copy_places(s.size)) {
        at += s.base;
        if (!*alive) co_return wrote;
        rt::AlignedBuf b(kBlock);
        const long n = co_await r.pread(fd, b.data(), kBlock, at);
        if (n == long(kBlock) && std::memcmp(b.data(), s.want.data(), s.used) == 0) continue;
        std::string what = "the " + std::string(s.what) + " at " + std::to_string(at) +
                           (n == long(kBlock) ? " is damaged or another store's" : " cannot be read");
        if (repair && *alive) {
          // One at a time, each on the disk before the next: a crash can
          // damage only one that was bad.
          long rc = co_await r.pwrite(fd, s.want.data(), kBlock, at);
          if (rc == long(kBlock)) rc = co_await device_flush();
          else if (rc >= 0) rc = -EIO;
          if (rc == 0) ++wrote;
          else what += ", and cannot be written: " + std::string(std::strerror(int(-rc)));
        }
        bad(std::move(what));
      }
    co_return wrote;
  }

  // Store::fsck. For a quiet store (at mount or unmount). Objects are read a
  // batch at a time, and what they use is noted in a bitmap: a store's index
  // can be larger than memory.
  rt::Task<Store::FsckReport> fsck(bool deep, bool repair, bool keep_strays) {
    Store::FsckReport r;
    auto problem = [&](std::string what) {
      ++r.errors;
      if (r.problems.size() < 20 + std::min<uint64_t>(r.orphans, 20)) r.problems.push_back(std::move(what));
    };
    auto name = [](const ghobject_t& o) {
      std::ostringstream os;
      os << o;
      return os.str();
    };
    r.copies = 1 + sb.copies;
    r.repaired += co_await check_copies(repair, [&](std::string what) {
      ++r.bad_copies;
      problem(std::move(what));
    });
    const uint64_t copy_errors = r.errors;
    std::vector<uint64_t> seen(bitmap.size(), 0);
    auto see = [&](uint64_t b, uint64_t n, const std::string& what) {
      bool twice = false;
      for (uint64_t i = b; i < b + n; ++i) {
        uint64_t& w = seen[i / 64];
        twice |= w >> (i % 64) & 1;
        w |= 1ull << (i % 64);
      }
      if (twice) problem("allocations overlap at " + what);
    };
    BlockCounts shared((sb.data_off + nblocks * kBlock) / kBlock);  // by pieces that may not be the only ones
    std::vector<std::pair<coll_t, std::vector<std::pair<ghobject_t, ghobject_t>>>> ranges;
    for (auto& [c, bits] : colls) ranges.emplace_back(c, coll_ranges(c, bits));
    std::vector<ghobject_t> orphans;
    const uint64_t data_end = sb.data_off + nblocks * kBlock;

    co_await ckpt_lock.lock();  // the tree stays, and no block is freed
    auto rd = std::make_unique<Reading>(this);
    auto check_data = [&](Extent e, BlockRange u) -> rt::Task<void> {
      const uint64_t n = u.n * kBlock;
      rt::AlignedBuf b(n, rt::AlignedBuf::Uninit{});
      const int rc = co_await read_blocks(ghobject_t(), e, u, b.data(), true);
      if (rc < 0 && rc != -EILSEQ) {
        problem("allocation " + std::to_string(e.alloc) + ": read error " + std::to_string(rc));
        co_return;
      }
      r.bytes_read += n;
      if (rc < 0) {
        ++r.crc_errors;
        problem("allocation " + std::to_string(e.alloc) + ": data does not match its crc32c");
      }
    };
    // The tree's pages first: a damaged one would stop the rest. (Wrong numbers in the header do not.)
    std::optional<Index::Numbers> counted;
    co_await index.check_pages(
        [&](const PageRef& p) {
          for (auto& [b, n] : p.runs) {
            if (b + n > nblocks) problem("index page " + std::to_string(p.id) + " outside the data region");
            else see(b, n, "index page " + std::to_string(p.id));
          }
        },
        problem, &r.lone_pages, &counted);
    const bool sound = r.errors == copy_errors + (counted ? counted->wrong : 0);
    if (sound) {
      ghobject_t at;
      for (bool more = true; more;) {
        std::vector<std::pair<ghobject_t, OnodeRef>> batch;
        ghobject_t next;
        auto take = [&] {
          batch.clear();
          more = false;
          index.scan(at, [&](const ghobject_t& o) {
            if (batch.size() == 64) {
              next = o;
              more = true;
              return false;
            }
            batch.emplace_back(o, index.find(o));
            return true;
          });
        };
        if (!read_ready(take)) co_await index.read(take);
        at = next;
        for (auto& [oid, on] : batch) {
          ++r.objects;
          uint64_t end = 0;
          for (auto& [off, e] : on->extents) {
            ++r.extents;
            if (off < end) problem(name(oid) + ": extents overlap at " + std::to_string(off));
            end = off + e.len;
            if (e.len == 0) problem(name(oid) + ": empty extent at " + std::to_string(off));
            if (in_log(e.alloc)) {  // inline: checked at replay, moved by checkpoints
              // Pieces that share a block of it are counted too, maybe in a
              // group with blocks of the data region.
              const auto u = blocks_used(e);
              for (uint64_t i = u.first; e.shared && i < u.end(); ++i) shared.add(e.alloc / kBlock + i, 1);
              continue;
            }
            if (e.alloc < sb.data_off || (e.alloc - sb.data_off) % kBlock ||
                e.alloc + uint64_t(e.alloc_blocks) * kBlock > data_end || e.alloc_blocks == 0) {
              problem(name(oid) + ": extent at " + std::to_string(off) + " outside the data region");
              continue;
            }
            if (uint64_t(e.skip) + e.len > uint64_t(e.alloc_blocks) * kBlock) {
              problem(name(oid) + ": extent at " + std::to_string(off) + " past its allocation");
              continue;
            }
            if (e.csums && (e.csums->size() != e.alloc_blocks || e.csums->back() != e.crc))
              problem(name(oid) + ": allocation " + std::to_string(e.alloc) + " has csums that do not match it");
            const auto u = blocks_used(e);
            const uint64_t b = block_of(e.alloc) + u.first;
            uint64_t unused = 0;
            for (uint64_t i = b; i < b + u.n; ++i) unused += !bit(i);
            if (unused)
              problem(name(oid) + ": " + std::to_string(unused) + " blocks of allocation " +
                      std::to_string(e.alloc) + " are free in the bitmap");
            // Those no other piece had yet, in runs.
            for (uint64_t i = 0; i < u.n;) {
              uint64_t n = u.n;
              if (e.shared) {
                const uint64_t at = e.alloc / kBlock + u.first;
                for (n = 0; i + n < u.n && shared.add(at + i + n, 1);) ++n;
              }
              if (n) {
                see(b + i, n, std::to_string(e.alloc));
                r.blocks += n;
                const bool whole = !e.csums && e.alloc_blocks > 1;  // all or nothing to check
                if (deep && (!whole || n == u.n)) co_await check_data(e, {u.first + i, n});
              }
              i += n + 1;  // (the one after them another piece had, or the end)
            }
          }
          if (colls_tracked && std::none_of(ranges.begin(), ranges.end(), [&](auto& c) {
                return coll_contains(c.second, oid);
              })) {
            ++r.orphans;
            // (Many of them leave room to name the other errors.)
            if (r.orphans <= 20) problem(name(oid) + ": in no collection");
            else ++r.errors;
            orphans.push_back(oid);
          }
        }
      }
      for (uint64_t g = 0; g < shared.groups(); ++g) {
        if (!shared.any(g)) continue;
        Index::Refs n;
        auto count = [&] { n = index.refs(g); };
        if (!read_ready(count)) co_await index.read(count);
        const auto want = shared.of(g);
        for (uint32_t i = 0; i < n.size(); ++i)
          if (n[i] != want[i]) {
            problem("block " + std::to_string(g * Index::kRefGroup + i) + ": " + std::to_string(want[i]) +
                    " pieces, counted as " + std::to_string(n[i]));
            break;
          }
      }
      // Blocks in use that belong to nothing.
      for (auto& f : pending_free)
        for (uint64_t i = f.block; i < f.block + f.n; ++i) seen[i / 64] |= 1ull << (i % 64);
      for (auto& b : limbo)
        for (auto* l : {&b.data, &b.meta})
          for (auto& [block, n] : *l)
            for (uint64_t i = block; i < block + n; ++i) seen[i / 64] |= 1ull << (i % 64);
      uint64_t lost = 0;
      for (size_t i = 0; i < seen.size(); ++i) lost += uint64_t(std::popcount(bitmap[i] & ~seen[i]));
      if (lost && next_turn == turn.value()) problem(std::to_string(lost) + " blocks in use belong to nothing");
    }
    // (Of a damaged tree nothing is written: the older header may name one that is whole.)
    const bool numbers = repair && sound && counted && (counted->wrong || !index.root().keys_known);
    if (numbers) {
      auto l = lock_index();
      index.set_numbers(*counted);
    }
    rd.reset();
    ckpt_lock.unlock();
    bump();
    if (numbers) {  // into the header
      co_await checkpoint();
      if (!failed) r.repaired += counted->wrong;
    }
    if (repair && !keep_strays && !orphans.empty()) {
      // A few at a time: a full store has no room to change much of its index.
      for (size_t i = 0, n; i < orphans.size(); i += n) {
        Txn t;
        for (n = 0; n < 16 && i + n < orphans.size(); ++n) t.remove(orphans[i + n]);
        if (co_await commit(std::move(t)) != 0) break;
        r.repaired += n;
      }
    }
    co_return r;
  }

  // A piece of a read: which blocks, and where its bytes are in them and in the
  // result.
  struct Piece {
    Extent e;       // copied: the object may change while we wait
    BlockRange u;   // the blocks to read
    uint64_t from;  // offset into them
    uint64_t to;    // offset into the result
    uint64_t n;
    uint64_t disk() const { return e.alloc + u.first * kBlock; }
    uint64_t span() const { return u.n * kBlock; }
  };
  // The pieces of [off, off + len) of on, all within its size, to be checked or not.
  static std::vector<Piece> pieces_of(const Onode& on, uint64_t off, uint64_t len, bool check) {
    std::vector<Piece> pieces;
    auto e = on.extents.lower_bound(off);
    if (e != on.extents.begin()) {
      auto prev = std::prev(e);
      if (prev->first + prev->second.len > off) e = prev;
    }
    for (; e != on.extents.end() && e->first < off + len; ++e) {
      const uint64_t lo = std::max(off, e->first), hi = std::min(off + len, e->first + e->second.len);
      const Extent& x = e->second;
      const uint64_t skip = x.skip + (lo - e->first);
      const BlockRange u = blocks_for_read(x, skip, hi - lo, check);
      pieces.push_back({x, u, skip - u.first * kBlock, lo - off, hi - lo});
    }
    return pieces;
  }
  // The pieces that take the same blocks, together: these are read once. (A
  // write from before format 5 is read whole for each piece that is left of
  // it; two pieces can be in one block.) In the order of the first of each.
  static std::vector<std::vector<uint32_t>> by_blocks(const std::vector<Piece>& pieces) {
    std::vector<std::vector<uint32_t>> units;
    units.reserve(pieces.size());
    std::map<std::pair<uint64_t, uint64_t>, size_t> seen;
    for (uint32_t i = 0; i < pieces.size(); ++i) {
      if (pieces.size() > 1) {
        auto [it, fresh] = seen.try_emplace({pieces[i].disk(), pieces[i].span()}, units.size());
        if (!fresh) {
          units[it->second].push_back(i);
          continue;
        }
      }
      units.push_back({i});
    }
    return units;
  }

  // Reads one unit's blocks. In the buffer goes the crc32c they were written
  // with, if they are all under one (kept while the buffer is in the data
  // cache: data is never overwritten in place): the messenger's frame crc uses
  // it and skips a pass over the data. (Unverified data that is not this fails
  // the client's check of the frame.)
  static rt::Task<void> read_unit(Impl* s, const ghobject_t* o, const Piece* pc, bool check, ceph::bufferptr* out,
                                  rt::WaitGroup* g, int* err) {
    auto buf = ReadBufPool::get(s->read_bufs, pc->span());  // (aligned, for O_DIRECT)
    ceph::buffer::raw* raw = buf.get();
    *out = ceph::bufferptr(std::move(buf));
    const auto [first, n] = pc->u;
    const auto* cs = pc->e.csums.get();
    const bool to_end = first + n == pc->e.alloc_blocks;
    const int rc = co_await s->read_blocks(*o, pc->e, pc->u, out->c_str(), check);
    if (rc < 0) *err = read_error(rc);
    else if ((to_end || cs) && (first == 0 || cs))
      raw->set_crc({0, pc->span()},
                   {first ? (*cs)[first - 1] : uint32_t(-1), to_end ? pc->e.crc : (*cs)[first + n - 1]});
    g->done();
  }

  // The most one read has under way at once: bytes (or one unit, if larger),
  // and disk reads for scrub and recovery. The device takes a limited number,
  // first come first served: clients' reads wait behind them.
  static constexpr uint64_t kReadAtOnce = 32 << 20;
  static constexpr size_t kVerifyAtOnce = 32;

  // The len bytes of the pieces, holes as zeros, into *out: from the data cache
  // (if it is to be used) or the disk. On an error nothing is added to *out.
  // keep: what comes from the disk goes into the cache (see Store::read()).
  rt::Task<int> read_pieces(const ghobject_t& o, std::vector<Piece> pieces, uint64_t len, bool use_cache, bool keep,
                            bool check, ceph::bufferlist* out, size_t at_once = SIZE_MAX) {
    Reading guard(this);  // the blocks stay as they are until we finish
    std::vector<ceph::bufferptr> bufs(pieces.size());
    auto units = by_blocks(pieces);
    // Those in the cache need no I/O (inline data in the log is not cached: log
    // space is reused without going through the allocator).
    std::vector<std::vector<uint32_t>*> miss;
    for (auto& unit : units) {
      const Piece& pc = pieces[unit[0]];
      ceph::bufferptr b;
      uint64_t from;
      if (use_cache && !in_log(pc.disk()) && cache.get(pc.disk(), pc.span(), &b, &from, keep)) {
        for (uint32_t i : unit) {
          bufs[i] = b;
          pieces[i].from += from;
        }
        ++cache_hits;
      } else {
        miss.push_back(&unit);
      }
    }
    if (use_cache) cache_misses += miss.size();
    if (use_cache && g_store_prof_on) {
      g_read_prof.hits += units.size() - miss.size();
      g_read_prof.misses += miss.size();
    }
    for (size_t i = 0; i < miss.size();) {
      std::vector<ceph::bufferptr> got(miss.size() - i);
      rt::WaitGroup wg;
      int err = 0;
      size_t j = i;
      for (uint64_t bytes = 0; j < miss.size(); ++j) {
        const Piece& pc = pieces[miss[j]->front()];
        if (j > i && (bytes + pc.span() > kReadAtOnce || j - i == at_once)) break;
        bytes += pc.span();
        wg.add();
        rt::spawn(read_unit(this, &o, &pc, check, &got[j - i], &wg, &err));
      }
      most_reads = std::max<uint64_t>(most_reads, j - i);
      const auto d0 = std::chrono::steady_clock::now();
      co_await wg.wait();
      if (use_cache && g_store_prof_on) g_read_prof.disk_ns += (std::chrono::steady_clock::now() - d0).count();
      if (err) co_return err;
      for (size_t k = i; k < j; ++k) {
        ceph::bufferptr& b = got[k - i];
        const Piece& pc = pieces[miss[k]->front()];
        // Before the guard goes: a block freed meanwhile drops its entry there.
        if (use_cache && keep && opts.cache_bytes && !in_log(pc.disk())) cache.put(pc.disk(), b);
        uint64_t used = 0;
        for (uint32_t p : *miss[k]) used += pieces[p].n;
        // A little of much (a write from before format 5): do not keep it all
        // until the caller is done with the little.
        const bool copy = b.length() > ReadBufPool::kMin && used < b.length() / 4;
        for (uint32_t p : *miss[k]) {
          bufs[p] = copy ? ceph::bufferptr(ceph::buffer::copy(b.c_str() + pieces[p].from, pieces[p].n)) : b;
          if (copy) pieces[p].from = 0;
        }
      }
      i = j;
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

  // o points at data whose write failed: the index has it, the disk does not.
  bool lost(const ghobject_t& o) const { return failed && unwritten.count(o); }

  // Store::read_cached(). Needs no check of unwritten: the cache holds only
  // data read from the disk, an entry goes when its blocks are freed, and
  // blocks the index (held still by the caller's lock) points at are not
  // free. Data in flight is in new blocks, so never in the cache.
  bool read_cached(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
    OnodeRef found;
    auto find = [&] { found = index.find(o); };
    if (!read_ready(find) || !found) return false;
    const Onode& on = *found;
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

  // Counts a read's time in g_read_prof, however it ends.
  struct ProfRead {
    std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
    ~ProfRead() {
      ++g_read_prof.n;
      g_read_prof.total_ns += (std::chrono::steady_clock::now() - t0).count();
    }
  };
  rt::Task<int> read(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out, bool keep) {
    std::optional<ProfRead> prof;
    if (g_store_prof_on) prof.emplace();
    auto since = [](std::chrono::steady_clock::time_point t) { return uint64_t((std::chrono::steady_clock::now() - t).count()); };
    // Data not on disk yet: wait for it (commits complete in lsn order),
    // then look again, as the object may have changed meanwhile.
    OnodeRef found;
    auto find = [&] { found = index.find(o); };
    for (;;) {
      const auto w0 = std::chrono::steady_clock::now();
      if (auto u = unwritten.find(o); u != unwritten.end()) {
        if (lost(o)) co_return -EIO;
        co_await written.wait_for(u->second + 1);
        if (prof) ++g_read_prof.unwritten_waits, g_read_prof.unwritten_ns += since(w0);
      } else if (read_ready(find)) {
        break;
      } else {
        co_await index.read(find);
        if (prof) ++g_read_prof.index_reads, g_read_prof.index_ns += since(w0);
      }
    }
    if (!found) co_return -ENOENT;
    const Onode& on = *found;
    if (off >= on.size) co_return 0;
    len = std::min(len, on.size - off);
    co_return co_await read_pieces(o, pieces_of(on, off, len, opts.verify_reads), len, true, keep, opts.verify_reads,
                                   out);
  }

  rt::Task<int> read_verify(const hobject_t& o, ceph::bufferlist* out) {
    const ghobject_t name(o);
    OnodeRef found;
    auto find = [&] { found = index.find(name); };
    if (!read_ready(find)) co_await index.read(find);
    if (!found) co_return -ENOENT;
    if (lost(name)) co_return -EIO;
    const uint64_t size = found->size;
    co_return co_await read_pieces(name, pieces_of(*found, 0, size, true), size, false, false, true, out,
                                   kVerifyAtOnce);
  }

};

Store::Store(std::shared_ptr<Impl> impl) : impl_(std::move(impl)) {}

bool Store::read_cached(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
  return impl_->read_cached(o, off, len, out);
}

std::shared_lock<std::shared_mutex> Store::share_index() const {
  return impl_->opts.shared_index ? std::shared_lock(impl_->index_mu)
                                  : std::shared_lock<std::shared_mutex>();
}

Store::~Store() {
  if (!*impl_->alive) return;
  // Not closed: as after a crash. Tasks still running end when they notice.
  impl_->shut();
  impl_->fail_store("not closed");
}

namespace {
// Opens the device. Each store takes a write lock on its first byte (an
// open-file-description lock: one per open, so the cores of one OSD each
// lock their own region, and a second process finds them taken); mkfs
// locks the whole device. -errno on failure (-EBUSY if locked).
int open_device(const std::string& path, bool create) {
  int flags = O_RDWR | O_DIRECT | O_CLOEXEC | (create ? O_CREAT : 0);
  rt::Reactor::Blocking b(rt::IoKind::kRead);  // (a dead device may hang here already)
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

bool read_block(int fd, uint64_t off, rt::AlignedBuf& b) {
  return disk::pread(fd, b.data(), kBlock, off) == ssize_t(kBlock);
}
bool write_block(int fd, uint64_t off, const rt::AlignedBuf& b) {
  return disk::pwrite(fd, b.data(), kBlock, off) == ssize_t(kBlock);
}

// A sign in the first block that something else has the device: a name for
// it, or "". Never complete: what is refused does not depend on it.
std::string other_format(const char* b) {
  static constexpr struct {
    size_t at;
    std::string_view magic, what;
  } kKnown[] = {
      {0, "bluestore block device", "a BlueStore device"}, {0, "XFSB", "an XFS file system"},
      {0, "LUKS\xba\xbe", "a LUKS volume"},                {0x200, "LABELONE", "an LVM volume"},
      {0x200, "EFI PART", "a partition table"},            {0x1fe, "\x55\xaa", "a partition table or boot sector"},
      {0x438, "\x53\xef", "an ext file system"},          {0x400, "\x10\x20\xf5\xf2", "an f2fs file system"},
      {0xff6, "SWAPSPACE2", "swap space"},                 {0xff6, "SWAP-SPACE", "swap space"},
  };
  for (auto& k : kKnown)
    if (std::string_view(b + k.at, k.magic.size()) == k.magic) return std::string(k.what);
  return "";
}

bool all_zero(const char* p, size_t n) { return p[0] == 0 && std::memcmp(p, p + 1, n - 1) == 0; }

// Between the first copy and the second, mkfs leaves zeros, and no nvosd build
// that knows a store with copies writes there. An older build's mkfs does (its
// checkpoint is 4 KiB in), and so do most file systems and volume managers.
// Which blocks there are not zero, and which cannot be read.
struct Gap {
  std::vector<uint64_t> written, unreadable;  // where on the device
};
Gap look_in_gap(int fd, uint64_t base) {
  constexpr uint64_t kGap = kNearCopy - kBlock;
  rt::AlignedBuf all(kGap);
  Gap g;
  if (disk::pread(fd, all.data(), kGap, base + kBlock) == ssize_t(kGap) && all_zero(all.data(), kGap)) return g;
  for (uint64_t at = base + kBlock; at < base + kNearCopy; at += kBlock) {
    if (!read_block(fd, at, all)) g.unreadable.push_back(at);
    else if (!all_zero(all.data(), kBlock)) g.written.push_back(at);
  }
  return g;
}

// "3 blocks (at 4096, 8192, 12288)"
std::string name_blocks(const std::vector<uint64_t>& at) {
  std::string s = std::to_string(at.size()) + (at.size() == 1 ? " block (at " : " blocks (at ");
  for (size_t i = 0; i < at.size() && i < 8; ++i) s += (i ? ", " : "") + std::to_string(at[i]);
  return s + (at.size() > 8 ? ", ...)" : ")");
}

// Beside a good first block: may something else have the device, or this
// shard's region? Something that leaves the first block alone (mdadm, ZFS) has
// then written to the gap. Nothing of ours is there, so a block that cannot be
// read is no sign of that and no loss, and one that is not zero may be damage.
bool gap_in_use(const Gap& g) { return g.written.size() > 1; }
std::string gap_problem(const Gap& g) {
  return "its superblock is good, but something has written to " + name_blocks(g.written) +
         " that a store leaves empty, so something else may use the device now; if nothing does, "
         "'nvosd-store PATH restore SAVE' saves these blocks in the file SAVE and clears them";
}

// How many of the two checkpoint slots begin with one of that store's. *odd:
// the other has something else than zeros, or cannot be read.
int own_slots(int fd, uint64_t base, const Superblock& sb, bool* odd) {
  rt::AlignedBuf b(kBlock);
  int own = 0;
  *odd = false;
  for (uint64_t off : sb.ckpt_off) {
    uint64_t magic, id;  // [u32 len][u32 crc][magic][store_id]: write_head()
    if (off % kBlock || !read_block(fd, base + off, b)) {
      *odd = true;
      continue;
    }
    std::memcpy(&magic, b.data() + 8, 8);
    std::memcpy(&id, b.data() + 16, 8);
    if (magic << 8 == kCkptMagic << 8 && id == sb.store_id) ++own;  // (of any format: only the last byte differs)
    else if (!all_zero(b.data(), kBlock)) *odd = true;
  }
  return own;
}

// Before a copy is used in place of the first block: is nothing in the gap?
// (Here a block that cannot be read is a doubt, too.) If not, *why.
bool gap_is_empty(int fd, uint64_t base, std::string* why) {
  const Gap g = look_in_gap(fd, base);
  if (!g.written.empty()) *why = "something has written to " + name_blocks(g.written) + " that a store leaves empty";
  else if (!g.unreadable.empty()) *why = name_blocks(g.unreadable) + " that a store leaves empty cannot be read";
  return g.written.empty() && g.unreadable.empty();
}

// Is everything where the superblock's copy says as that store left it? Both
// checkpoint slots begin with one of its own (or the second with zeros, when
// it had none yet), and nothing is in the gap. If not, *why.
bool store_is_there(int fd, uint64_t base, const Superblock& sb, std::string* why) {
  bool odd;
  if (own_slots(fd, base, sb, &odd) == 0 || odd) {
    *why = "the checkpoints are not all that store's";
    return false;
  }
  return gap_is_empty(fd, base, why);
}

// What stands at the first place of a superblock or shard table.
// `asked`: an operator says that the device holds this store
// (Store::restore_first()); a mount has only what is on the disk.
//
// A mount takes a copy in place of the first block only when that is plainly
// the same superblock or table, damaged: its magic number and id are there.
// Anything else (zeros, another format, known or not, another store of ours, a
// block that cannot be read) may mean the device has other data now, on which
// the mount would write.
template <typename T>
bool may_replace(const T& copy, const char* first, bool asked, std::string* why) {
  if (first) {
    if (auto what = other_format(first); !what.empty()) {
      *why = "the device holds " + what;
      return false;
    }
    if (copy.same(first)) return true;
    if (!std::memcmp(first, &kShardMagic, 8) || !std::memcmp(first + 8, &kSbMagic, 8)) {
      *why = "the first block has the id of another nvosd store (or that id is damaged)";
      return false;  // (nor would restore: no advice to try it)
    }
    if (asked) return true;
    *why = "the first block does not show that it is that store's";
  } else {
    if (asked) return true;
    *why = "the first block cannot be read";
  }
  if (!asked)
    *why += "; if nothing else has used the device since, 'nvosd-store PATH restore' writes it again";
  return false;
}

// The superblock of a shard of a good table. None: *why. *copied: from a copy.
// asked: also if the shard's gap is in use, for the caller to look at.
std::optional<Superblock> find_shard_superblock(int fd, const ShardTable& t, unsigned shard, bool asked,
                                                std::string* why, bool* copied) {
  const uint64_t base = t.base(shard);
  *copied = false;
  *why = "no good superblock for shard " + std::to_string(shard);
  rt::AlignedBuf first(kBlock), b(kBlock);
  const bool readable = read_block(fd, base, first);
  if (readable)
    if (auto sb = Superblock::parse(first.data())) {  // it counts, whatever the copies say
      if (sb->device_id != t.device_id) {
        *why = "shard " + std::to_string(shard) + " has the superblock of another store";
      } else if (t.device_id && !other_format(first.data()).empty()) {
        *why = "shard " + std::to_string(shard) + " holds " + other_format(first.data());
      } else if (Gap g; t.device_id && !asked && gap_in_use(g = look_in_gap(fd, base))) {
        *why = "shard " + std::to_string(shard) + ": " + gap_problem(g);
      } else {
        return sb;
      }
      return {};
    }
  if (t.device_id == 0) return {};  // from before there were copies
  for (uint64_t at : {kNearCopy, t.region - kBlock}) {
    if (!read_block(fd, base + at, b)) continue;
    auto sb = Superblock::parse(b.data());
    if (!sb || sb->device_id != t.device_id) continue;
    std::string no;
    if (!store_is_there(fd, base, *sb, &no) ||
        !may_replace(*sb, readable ? first.data() : nullptr, asked, &no)) {
      *why += ": a copy is left, but " + no;
      return {};
    }
    *copied = true;
    return sb;
  }
  return {};
}

// The same for a table's copy: each shard is as its own superblock left it.
bool store_is_there(int fd, const ShardTable& t, std::string* why) {
  if (!gap_is_empty(fd, 0, why)) return false;
  for (unsigned i = 0; i < t.shards; ++i) {
    bool copied;
    auto sb = find_shard_superblock(fd, t, i, true, why, &copied);
    if (!sb || !store_is_there(fd, t.base(i), *sb, why)) return false;
  }
  return true;
}

// What a device holds: a shard table, or the superblock of its one store, or
// neither, and err says why.
struct Found {
  std::optional<ShardTable> table;
  std::optional<Superblock> sb;
  bool copied = false;  // from a copy: the first is damaged
  int rc = 0;           // -ENOENT: no store; -EIO or -EINVAL: there may have been one
  std::string err;
  uint64_t id() const { return table ? table->device_id : sb ? sb->store_id : 0; }
};

// A copy that is where it says it should be (`at` is not the first's place).
template <typename T>
bool copy_at(const T& t, uint64_t at) {
  return at == kNearCopy || at == t.dev_size - kBlock;
}
// The copy in this block of the device, if it holds one.
Found parse_copy(const rt::AlignedBuf& b, uint64_t at) {
  Found f;
  if (auto t = ShardTable::parse(b.data()); t && t->device_id && copy_at(*t, at)) f.table = t;
  else if (auto sb = Superblock::parse(b.data()); sb && sb->copies && !sb->device_id && copy_at(*sb, at)) f.sb = sb;
  return f;
}

uint64_t whole_blocks(int fd) {
  const off_t end = ::lseek(fd, 0, SEEK_END);
  return end < 0 ? 0 : uint64_t(end) / kBlock * kBlock;
}

// Reads the first block (synchronously), and writes nothing. If it is good, it
// counts, whatever the copies say. If not, a copy may (may_replace()) whose
// store is there. asked: also a good first block with a gap in use, for the
// caller to look at.
Found find_store(int fd, bool asked = false) {
  Found f;
  rt::AlignedBuf first(kBlock), b(kBlock);
  const bool readable = read_block(fd, 0, first);
  if (readable) {
    f.table = ShardTable::parse(first.data());
    if (!f.table) f.sb = Superblock::parse(first.data());
    if (f.sb && f.sb->device_id) f.sb.reset();  // a shard's: not here
    if (f.table || f.sb) {
      if (!(f.table ? f.table->device_id != 0 : f.sb->copies != 0)) return f;  // an older store: nothing more to go by
      // Something else may have the device and have left our first bytes
      // alone. sfdisk keeps the first 446; mdadm begins 4 KiB in.
      std::string no;
      if (auto what = other_format(first.data()); !what.empty())
        no = "no nvosd store here: there was one, but now the device holds " + what;
      else if (Gap g; !asked && gap_in_use(g = look_in_gap(fd, 0)))
        no = "not opened: " + gap_problem(g);
      if (no.empty()) return f;
      f = {};
      f.rc = -ENOENT;
      f.err = no;
      return f;
    }
  }
  const uint64_t size = whole_blocks(fd);
  std::string why;
  Found got;
  for (uint64_t at : {kNearCopy, size - kBlock}) {
    if (size <= kNearCopy || !read_block(fd, at, b)) continue;
    Found c = parse_copy(b, at);
    if (!c.table && !c.sb) continue;
    if (!(c.table ? store_is_there(fd, *c.table, &why) : store_is_there(fd, 0, *c.sb, &why))) {
      if (auto what = readable ? other_format(first.data()) : ""; !what.empty()) why = "the device holds " + what;
      continue;
    }
    const char* p = readable ? first.data() : nullptr;
    if (!(c.table ? may_replace(*c.table, p, asked, &why) : may_replace(*c.sb, p, asked, &why))) continue;
    if (!got.id()) got = c;
  }
  if (got.id()) {
    got.copied = true;
    return got;
  }
  const bool was_table = readable && ShardTable::has_magic(first.data());
  f.rc = !readable ? -EIO : was_table ? -EINVAL : -ENOENT;
  // (mkfs is no advice where there may be a store.)
  f.err = !readable ? "cannot read the superblock"
          : was_table ? "bad shard table"
          : std::memcmp(first.data() + 8, &kSbMagic, 8) == 0
              ? "no nvosd store here: the superblock is damaged, and there is no good copy"
              : "no nvosd store here (run mkfs)";
  if (!why.empty()) f.err = "no nvosd store here: copies of a superblock or shard table are left, but " + why;
  else if (readable)
    if (auto what = other_format(first.data()); !what.empty()) f.err += ": the device holds " + what;
  return f;
}

// Before a mkfs of `size` bytes: no copy stays of a store that was here, of
// whatever size, also when the device has another since. (`end`: the device's
// before mkfs, or the file's.) On the disk before anything else is written.
int wipe_copies(int fd, uint64_t size, uint64_t end, const ShardTable& table) {
  rt::AlignedBuf b(kBlock);
  const rt::AlignedBuf zero(kBlock);
  std::set<uint64_t> wipe, last;
  if (end) last.insert(end - kBlock);
  for (uint64_t at : copy_places(size)) {
    wipe.insert(at);
    last.insert(at);
  }
  // Where the stores these are of had their last copies.
  for (uint64_t at : std::set<uint64_t>(last)) {
    if (!read_block(fd, at, b)) continue;
    if (auto t = ShardTable::parse(b.data()); t && t->dev_size) last.insert(t->dev_size - kBlock);
    if (auto sb = Superblock::parse(b.data()); sb && sb->copies) last.insert(sb->dev_size - kBlock);
  }
  for (uint64_t at : last)  // maybe past `size`, where a file has something else
    if (read_block(fd, at, b))
      if (Found f = parse_copy(b, at); f.table || f.sb) wipe.insert(at);
  for (uint64_t at : wipe)
    if (!write_block(fd, at, zero)) return errno ? -errno : -EIO;
  // The gap is empty (look_in_gap()), and no first block of a shard is left.
  const rt::AlignedBuf start(kReserved);
  for (unsigned i = 0; i <= (table.region ? table.shards : 0); ++i)
    if (disk::pwrite(fd, start.data(), kReserved, i ? table.base(i - 1) : 0) != ssize_t(kReserved))
      return errno ? -errno : -EIO;
  return disk::fsync(fd) < 0 ? -errno : 0;
}

// The first last: until it is there a mount needs another good one.
int write_copies(int fd, uint64_t base, uint64_t size, const rt::AlignedBuf& b) {
  const auto places = copy_places(size);
  for (auto at = places.rbegin(); at != places.rend(); ++at)
    if (!write_block(fd, base + *at, b)) return errno ? -errno : -EIO;
  return 0;
}

uint64_t random_id() {
  for (;;)
    if (uint64_t id = std::random_device{}() | uint64_t(std::random_device{}()) << 32) return id;
}
}  // namespace

int Store::shards(const std::string& path, unsigned* n, std::string* err) {
  int fd = open_device(path, false);
  if (fd < 0) {
    *err = path + ": " + std::strerror(-fd);
    return fd;
  }
  const Found f = find_store(fd);
  ::close(fd);
  *n = f.table ? f.table->shards : 1;  // (nothing there: open() says so)
  if (f.rc < 0 && f.rc != -ENOENT) {
    *err = path + ": " + f.err;
    return f.rc;
  }
  return 0;
}

namespace {
// Writes the blocks to a new file, each at the place it has on the device (the
// file is sparse), so that 'dd conv=notrunc,sparse' puts them back. On the
// disk when this returns; on a failure the file is gone again.
int save_blocks(const std::string& file, const std::vector<std::pair<uint64_t, rt::AlignedBuf>>& blocks) {
  int fd = ::open(file.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
  if (fd < 0) return -errno;
  int rc = 0;
  for (auto& [at, b] : blocks)
    if (rc == 0 && !write_block(fd, at, b)) rc = errno ? -errno : -EIO;
  if (rc == 0 && ::fsync(fd) < 0) rc = -errno;
  ::close(fd);
  const auto slash = file.rfind('/');
  const std::string dir = slash == std::string::npos ? "." : file.substr(0, slash + 1);
  if (int d = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); d >= 0) {
    if (rc == 0 && ::fsync(d) < 0) rc = -errno;
    ::close(d);
  } else if (rc == 0) {
    rc = -errno;
  }
  if (rc < 0) ::unlink(file.c_str());
  return rc;
}
}  // namespace

int Store::restore_first(const std::string& path, const std::string& save, std::vector<std::string>* done,
                         std::string* err) {
  int fd = open_device(path, false);
  if (fd < 0) {
    *err = path + ": " + std::strerror(-fd);
    return fd;
  }
  auto fail = [&](int rc, const std::string& what) {
    ::close(fd);
    *err = path + ": " + what;
    return rc;
  };
  if (int r = lock_range(fd, 0, 0); r < 0)
    return fail(r, r == -EBUSY ? "in use by another process" : std::strerror(-r));
  const Found f = find_store(fd, true);
  if (!f.table && !f.sb) return fail(f.rc, f.err);
  // All of it is decided before anything is written.
  struct Write {
    uint64_t at;
    rt::AlignedBuf block;
    std::string what;
  };
  std::vector<Write> todo;
  std::vector<uint64_t> clear;  // in the gaps
  // (A store without copies has other things there.) One block does not stop
  // a mount, so it is cleared only for one who gave a file.
  auto look = [&](uint64_t base) {
    const Gap g = look_in_gap(fd, base);
    if (gap_in_use(g) || !save.empty()) clear.insert(clear.end(), g.written.begin(), g.written.end());
  };
  std::string stranger;  // whose checkpoints are none of its own
  auto check = [&](uint64_t base, const Superblock& sb) {
    bool odd;
    if (own_slots(fd, base, sb, &odd) == 0) stranger = "no checkpoint of the store is left";
  };
  if (f.table) {
    if (f.table->device_id) look(0);
    for (unsigned i = 0; i < f.table->shards; ++i) {
      std::string why;
      bool copied;
      auto sb = find_shard_superblock(fd, *f.table, i, true, &why, &copied);
      if (!sb) return fail(-ENOENT, why);
      if (copied) todo.push_back({f.table->base(i), sb->block(), "the superblock of shard " + std::to_string(i)});
      if (f.table->device_id) look(f.table->base(i));
      check(f.table->base(i), *sb);
    }
  } else {
    if (f.sb->copies) look(0);
    check(0, *f.sb);
  }
  if (!clear.empty() && !stranger.empty())
    return fail(-ENOENT, "something has written to " + name_blocks(clear) + ", and " + stranger);
  if (f.copied)  // last: until it is there, there is no store
    todo.push_back({0, f.table ? f.table->block() : f.sb->block(), f.table ? "the shard table" : "the superblock"});

  // What is replaced, unless zeros, is kept in a file.
  std::vector<std::pair<uint64_t, rt::AlignedBuf>> old;
  std::vector<uint64_t> at = clear, unreadable;
  for (auto& w : todo) at.push_back(w.at);
  for (uint64_t a : at) {
    rt::AlignedBuf b(kBlock);
    if (!read_block(fd, a, b)) unreadable.push_back(a);
    else if (!all_zero(b.data(), kBlock)) old.emplace_back(a, std::move(b));
  }
  if (!old.empty()) {
    at.clear();
    for (auto& [a, b] : old) at.push_back(a);
    if (save.empty())
      return fail(-EINVAL, "nothing written: there is something in " + name_blocks(at) +
                               "; to replace it, name a new file to save it in: 'nvosd-store PATH restore SAVE'");
    if (int r = save_blocks(save, old); r < 0)
      return fail(r, "nothing written: cannot save " + name_blocks(at) + " in " + save + ": " + std::strerror(-r));
    done->push_back("saved " + name_blocks(at) + " in " + save);
  }
  if (!unreadable.empty()) done->push_back("not saved, cannot be read: " + name_blocks(unreadable));

  const rt::AlignedBuf zero(kBlock);
  for (uint64_t a : clear)
    if (!write_block(fd, a, zero)) return fail(errno ? -errno : -EIO, "cannot clear the block at " + std::to_string(a));
  if (!clear.empty()) {
    if (disk::fsync(fd) < 0) return fail(-errno, "cannot clear " + name_blocks(clear));
    done->push_back("cleared " + name_blocks(clear));
  }
  for (auto& w : todo) {
    if (!write_block(fd, w.at, w.block) || disk::fsync(fd) < 0)
      return fail(errno ? -errno : -EIO, "cannot write " + w.what + " at " + std::to_string(w.at));
    done->push_back("wrote " + w.what + " at " + std::to_string(w.at));
  }
  ::close(fd);
  return 0;
}

// Where things go in a store of `size` bytes; none if it is too small.
static std::optional<Superblock> layout(uint64_t size, const StoreOptions& opts) {
  Superblock sb;
  sb.copies = copy_places(size).size() - 1;
  sb.dev_size = size;
  sb.ckpt_size = Store::Impl::slot_bytes(size);
  sb.ckpt_off[0] = kReserved;
  sb.ckpt_off[1] = kReserved + sb.ckpt_size;
  sb.log_off = kReserved + 2 * sb.ckpt_size;
  const uint64_t log = opts.log_size ? opts.log_size : size / 8;
  if (log > size) return {};
  sb.log_size = rt::align_up(log);
  sb.data_off = sb.log_off + sb.log_size;
  if (sb.data_off + 17 * kBlock > size) return {};
  sb.data_size = size - kBlock - sb.data_off;  // the last block: a copy
  return sb;
}

// One store at base of fd, but for its superblock's copies.
static rt::Task<int> mkfs_region(int fd, uint64_t base, const Superblock& sb, StoreOptions opts);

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
  const uint64_t end = whole_blocks(fd);
  if (!S_ISREG(st.st_mode)) size = end;
  size = size / kBlock * kBlock;
  // Regions of 1 MiB multiples, between the shard table's copies. Each shard
  // holds about 1/shards of the objects: its log shrinks with it.
  ShardTable table;
  StoreOptions o = opts;
  if (shards > 1) {
    table.shards = shards;
    table.region = size < kReserved + kBlock ? 0 : (size - kReserved - kBlock) / shards / kReserved * kReserved;
    table.device_id = random_id();
    table.dev_size = size;
    uint64_t log = opts.log_size ? opts.log_size : size / 8;
    o.log_size = std::min(std::max<uint64_t>(log / shards, 64 << 20), table.region / 4);
    if (o.log_size < opts.min_log) o.log_size = std::min(opts.min_log, table.region / 2);
  }
  auto sb = layout(shards > 1 ? table.region : size, o);
  if (!sb || sb->log_size < opts.min_log) {  // a store that is there stays
    ::close(fd);
    co_return -ENOSPC;
  }
  if (S_ISREG(st.st_mode)) {
    if (posix_fallocate(fd, 0, size) != 0) {
      ::close(fd);
      co_return -ENOSPC;
    }
  }
  // The copies are what makes a store: none while it is being written, and
  // any one of them is enough once it is all on the disk.
  int rc = wipe_copies(fd, size, end, table);
  auto flush = [&] { return disk::fsync(fd) < 0 ? -errno : 0; };
  sb->device_id = table.device_id;
  for (unsigned i = 0; i < table.shards && rc == 0; ++i) {
    sb->store_id = random_id();
    rc = co_await mkfs_region(fd, table.base(i), *sb, o);
    if (rc == 0 && table.region) rc = write_copies(fd, table.base(i), table.region, sb->block());
  }
  if (rc == 0) rc = flush();
  if (rc == 0) rc = write_copies(fd, 0, size, table.region ? table.block() : sb->block());
  if (rc == 0) rc = flush();
  ::close(fd);
  co_return rc;
}

static rt::Task<int> mkfs_region(int fd, uint64_t base, const Superblock& sb, StoreOptions opts) {
  auto impl = std::make_shared<Store::Impl>();
  impl->fd = fd;
  impl->base = base;
  impl->opts = opts;
  impl->opts.ckpt_write_mbps = 0;  // nobody to make way for
  impl->sb = sb;
  // Empty checkpoint in slot A: generation 1, log starts at lsn 1, pos 0.
  impl->nblocks = sb.data_size / kBlock;
  impl->reset_chunks();
  impl->reset_bits();
  int rc = co_await impl->write_bits(0);
  Store::Impl::Head h;
  h.seq = h.gen = h.lsn = 1;
  h.colls_tracked = true;
  h.bits_crc = impl->bits_crc[0];
  if (rc == 0) rc = co_await impl->write_head(0, h);
  if (rc == 0) {
    // Invalidate slot B (an old checkpoint of a previous store).
    rt::AlignedBuf zero(kBlock);
    rc = co_await impl->pwrite_all(zero.data(), kBlock, sb.ckpt_off[1], StoreOptions::Write::kHead);
  }
  impl->fd = -1;  // the caller's
  co_return rc;
}

rt::Task<std::unique_ptr<Store>> Store::open(const std::string& path, StoreOptions opts,
                                             std::string* err, unsigned shard) {
  auto impl = std::make_shared<Impl>();
  impl->path = path;
  impl->opts = opts;
  impl->cache.set_limit(opts.cache_bytes);
  impl->cache.set_shared(opts.shared_index);
  impl->index.set_shared(opts.shared_index);
  impl->index.set_limit(opts.index_memory);
  impl->index.set_read_retries(opts.read_retries);
  impl->bad_read_at_open = opts.bad_read_at_open;
  impl->fd = open_device(path, false);
  if (impl->fd < 0) {
    *err = path + ": " + std::strerror(-impl->fd);
    co_return nullptr;
  }
  Found found = find_store(impl->fd);
  if (!found.table && !found.sb) {
    *err = path + ": " + found.err;
    co_return nullptr;
  }
  const ShardTable table = found.table.value_or(ShardTable{});
  if (shard >= table.shards) {
    *err = path + ": no shard " + std::to_string(shard) + " (the store has " +
           std::to_string(table.shards) + ")";
    co_return nullptr;
  }
  impl->base = table.base(shard);
  if (int r = lock_range(impl->fd, impl->base, 1); r < 0) {
    *err = path + (table.shards > 1 ? " shard " + std::to_string(shard) : std::string()) + ": " +
           (r == -EBUSY ? std::string("in use by another process") : std::string(std::strerror(-r)));
    co_return nullptr;
  }
  Store* s = new Store(std::move(impl));
  std::unique_ptr<Store> store(s);
  Impl& m = *s->impl_;

  // Again, now that no mkfs can run: the one before may have been cut short.
  found = find_store(m.fd);
  if (found.table.value_or(ShardTable{}).base(shard) != m.base ||
      (found.table && shard >= found.table->shards)) {
    *err = path + ": formatted again while it was being opened";
    co_return nullptr;
  }
  if (found.table) {
    std::string why;
    bool copied;
    found.sb = find_shard_superblock(m.fd, *found.table, shard, false, &why, &copied);
    if (found.table->device_id && shard == 0) m.table = found.table;
    if (!found.sb) found.err = "not opened: " + why;
  }
  if (!found.sb) {
    *err = path + ": " + found.err;
    co_return nullptr;
  }
  m.sb = *found.sb;
  if (m.sb.log_size < opts.min_log) {
    *err = path + ": its log of " + std::to_string(m.sb.log_size >> 20) + " MiB per core is too small (at least " +
           std::to_string(opts.min_log >> 20) + " MiB): make the store again, larger or for fewer cores";
    co_return nullptr;
  }

  // Newest valid checkpoint.
  // (One that cannot be read is read again: the older one is not as good, the
  // log it needs may be gone.)
  Impl::Head a, bb;
  for (uint32_t tries = 0; tries <= opts.read_retries && !(a.valid && bb.valid); ++tries) {
    if (!a.valid) a = co_await m.read_head(0);
    if (!bb.valid) bb = co_await m.read_head(1);
  }
  // (The one before a header that we cannot read is not the store any more.)
  for (auto* h : {&a, &bb})
    if (!h->refused.empty() && !(a.valid && a.seq > h->seq) && !(bb.valid && bb.seq > h->seq)) {
      *err = h->refused;
      co_return nullptr;
    }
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
  m.reset_chunks();
  m.converting = ck.format < 7;
  if (!m.converting) {
    int rc = co_await m.load_bits(m.ckpt_slot, ck.bits_crc);
    for (uint32_t i = 0; i < opts.read_retries && rc < 0; ++i) rc = co_await m.load_bits(m.ckpt_slot, ck.bits_crc);
    if (rc < 0) {
      *err = "corrupt checkpoint: cannot read the allocation bitmap";
      co_return nullptr;
    }
    m.colls = std::move(ck.colls);
    m.colls_tracked = ck.colls_tracked;
    m.meta_blocks = ck.root.blocks;
    m.index.set_blocks(m.nblocks);
    m.index.set_most_levels(m.opts.index_levels);
    m.index.load(ck.root, ck.next_nid, ck.objects);
    if (rc = co_await m.index.check_root(); rc < 0) {
      *err = "corrupt index: cannot read its root page";
      co_return nullptr;
    }
  } else {
    m.reset_bits();
    if (!m.slot_fits()) {
      *err = "cannot convert this store to the current format: its checkpoint slots are too small";
      co_return nullptr;
    }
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
    ck.index.clear();
  }

  if (ck.format == 7)
    if (int rc = co_await m.convert_refs(); rc < 0) {
      *err = rc == -EIO ? "corrupt index: cannot read a page of it"
                        : "corrupt checkpoint: an extent outside the data region";
      co_return nullptr;
    }
  // What ends the log is a record that is not whole, however often it is read:
  // those after a read that failed once were acknowledged too.
  // (Where the first walk found the end it has read so often already: not again, on a slow disk
  // each read counts.)
  co_await m.find_safe();
  for (uint32_t tries = 0; m.next_lsn < m.log_ends && tries <= opts.read_retries;) {
    if (co_await m.replay_one()) tries = 0;
    else ++tries;
  }
  co_await m.note_log_end();
  m.keep_written_again();
  m.written.advance(m.next_lsn);
  m.durable.advance(m.next_lsn);
  const bool converted = ck.format < kFormat;
  if (m.converting)
    if (int rc = m.finish_conversion(); rc < 0) {
      *err = rc == -ENOSPC ? "cannot convert this store to the current format: not enough free space for its index"
                           : "corrupt checkpoint: an extent outside the data region";
      co_return nullptr;
    }

  m.bad_read_at_open = -1;

  // New generation: records written from now on cannot be confused with
  // stale records of the previous mount that lie beyond the replayed end.
  ++m.gen;
  co_await m.checkpoint();
  if (converted && !m.failed) {
    // The checkpoint in the older format goes: a version that knows only
    // that one would mount the store as it was.
    co_await m.wipe_other_head();
  }
  if (m.failed) {
    *err = "cannot write a checkpoint: " + m.failure;
    co_return nullptr;
  }
  co_await m.check_copies(false, [&](std::string what) {
    std::cerr << "nvosd store: " << path << ": " << what
              << "; the store was opened from a good copy, and fsck with repair writes this one again" << std::endl;
  });
  m.keep_own();
  co_return store;
}

rt::Task<int> Store::to_format_8() {
  auto m = impl_;
  co_return co_await m->to_format_8();
}
const std::vector<std::string>& Store::mount_notes() const { return impl_->mount_notes; }

rt::Task<int> Store::commit(Txn txn) {
  auto m = impl_;
  co_return co_await m->commit(std::move(txn));
}

rt::Task<int> Store::read(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out, bool keep) {
  auto m = impl_;
  co_return co_await m->read(o, off, len, out, keep);
}

rt::Task<int> Store::read_verify(const hobject_t& o, ceph::bufferlist* out) {
  auto m = impl_;
  co_return co_await m->read_verify(o, out);
}

int64_t Store::disk_offset(const hobject_t& o, uint64_t off) const {
  const OnodeRef on = lookup(o);
  if (!on) return -1;
  auto e = on->extents.upper_bound(off);
  if (e == on->extents.begin()) return -1;
  --e;
  if (off >= e->first + e->second.len) return -1;
  return int64_t(impl_->base + e->second.alloc + e->second.skip + (off - e->first));
}

void Store::inject_data_error(const ghobject_t& o, ReadFault fault, int64_t times) {
  impl_->data_faults.erase(o);
  if (times == 0) return;
  impl_->data_faults[o] = {fault, times};
  if (const OnodeRef on = lookup(o))
    for (auto& [off, e] : on->extents) {
      const auto u = blocks_used(e);
      impl_->cache.drop(e.alloc + u.first * kBlock, e.alloc + u.end() * kBlock);
    }
}
void Store::inject_mdata_error(const ghobject_t& o) {
  auto l = impl_->lock_index();
  impl_->mdata_faults.insert(o);
}
bool Store::has_mdata_error(const ghobject_t& o) const {
  return !impl_->mdata_faults.empty() && impl_->mdata_faults.count(o);
}
void Store::inject_index_error(ReadFault fault, int64_t times) {
  impl_->index_fault = fault;
  impl_->index_faults = times;
}

int Store::read_now(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
  const OnodeRef found = lookup(o);
  if (!found) return -ENOENT;
  if (impl_->lost(o)) return -EIO;
  const Onode& on = *found;
  if (off >= on.size) return 0;
  len = std::min(len, on.size - off);
  ceph::bufferptr result = ceph::buffer::create(len);
  std::memset(result.c_str(), 0, len);
  const bool check = impl_->opts.verify_reads;
  const auto pieces = Impl::pieces_of(on, off, len, check);
  for (auto& unit : Impl::by_blocks(pieces)) {
    const auto& pc = pieces[unit[0]];
    rt::AlignedBuf buf(pc.span(), rt::AlignedBuf::Uninit{});
    if (int rc = impl_->read_blocks_now(o, pc.e, pc.u, buf.data(), check); rc < 0) return Impl::read_error(rc);
    for (uint32_t i : unit) std::memcpy(result.c_str() + pieces[i].to, buf.data() + pieces[i].from, pieces[i].n);
  }
  out->append(std::move(result));
  return 0;
}

OnodeRef Store::lookup(const ghobject_t& o) const { return impl_->index.find(o); }

rt::Task<void> Store::read_index(std::function<void()> fn) {
  auto m = impl_;
  if (!m->read_ready(fn)) co_await m->index.read(std::move(fn));
}
rt::Task<void> Store::read_for_commit(std::function<void()> fn, CommitTrack* track) {
  auto m = impl_;
  if (m->read_ready(fn)) co_return;
  Impl::Waiting w(track, CommitTrack::kIndex, &m->index_waits, &m->index_wait_us);
  co_await m->index.read(std::move(fn));
}
rt::Task<bool> Store::space_for_commit(std::function<rt::Task<bool>()> wait, CommitTrack* track) {
  auto m = impl_;
  Impl::RoomWait w(m.get(), true, track);
  w.begin();
  const bool more = co_await wait();
  co_return more;
}
rt::Task<void> Store::warm(ghobject_t o) {
  auto m = impl_;
  auto find = [&] { m->index.find(o); };
  if (!m->read_ready(find)) co_await m->index.read(find);
}
void Store::with_index(const std::function<void()>& fn) const {
  std::vector<PageRef> pages;
  for (int i = 0; i < 16; ++i) {
    {
      auto l = share_index();
      if (Index::try_read(fn, &pages)) return;
    }
    impl_->index.load_now(pages);  // the store's thread goes on meanwhile
  }
  auto l = share_index();
  fn();
}
void Store::set_memory(uint64_t data_cache, uint64_t index) {
  impl_->cache.set_limit(data_cache);
  impl_->opts.cache_bytes = data_cache;
  impl_->index.set_limit(index);
}

bool Store::omap_get(const Onode& on, std::string_view key, ceph::bufferlist* value) const {
  std::string v;
  if (!impl_->index.omap_get(on, key, &v)) return false;
  value->append(v);
  return true;
}
void Store::omap_scan(const Onode& on, std::string_view from, bool after,
                      const std::function<bool(std::string_view, std::string_view)>& fn) const {
  impl_->index.omap_scan(on, from, after, fn);
}
std::map<std::string, ceph::bufferlist> Store::omap_all(const Onode& on) const {
  std::map<std::string, ceph::bufferlist> out;
  omap_scan(on, "", false, [&](std::string_view k, std::string_view v) {
    out.emplace_hint(out.end(), std::string(k), ceph::bufferlist())->second.append(v);
    return true;
  });
  return out;
}

std::vector<hobject_t> Store::list_range(const hobject_t& begin, const hobject_t& end,
                                         uint32_t max, hobject_t* next) const {
  std::vector<hobject_t> out;
  const ghobject_t from(begin), gend(end);  // copies: *next may be either
  *next = gend.hobj;
  impl_->index.scan(from, [&](const ghobject_t& o) {
    if (!(o < gend)) return false;
    if (out.size() >= max) {
      *next = o.hobj;
      return false;
    }
    if (o.is_no_gen() && o.is_no_shard()) out.push_back(o.hobj);
    return true;
  });
  return out;
}
rt::Task<std::vector<hobject_t>> Store::list(hobject_t begin, hobject_t end, uint32_t max, hobject_t* next) {
  std::vector<hobject_t> out;
  auto fn = [&] { out = list_range(begin, end, max, next); };
  auto m = impl_;
  if (!m->read_ready(fn)) co_await m->index.read(fn);
  co_return out;
}

std::vector<coll_t> Store::list_collections() const {
  std::vector<coll_t> out;
  for (auto& [c, bits] : impl_->colls) out.push_back(c);
  return out;
}

bool Store::keeps_collections() const { return impl_->colls_tracked; }

bool Store::collection_exists(const coll_t& c) const { return impl_->colls.count(c) > 0; }

int Store::collection_bits(const coll_t& c) const {
  auto it = impl_->colls.find(c);
  return it == impl_->colls.end() ? -ENOENT : it->second;
}

int Store::collection_list(const coll_t& c, const ghobject_t& first, const ghobject_t& last, uint32_t max,
                           std::vector<ghobject_t>* out, ghobject_t* next) const {
  const ghobject_t start = first, end = last;  // *next may be either
  auto ci = impl_->colls.find(c);
  if (ci == impl_->colls.end()) return -ENOENT;
  *next = ghobject_t::get_max();
  if (start.is_max() || start.hobj.is_max()) return 0;
  // The ranges are in order (a temp pool sorts below its pool).
  for (auto& [rs, re] : coll_ranges(c, ci->second)) {
    const ghobject_t& lo = start < rs ? rs : start;
    const ghobject_t& hi = end < re ? end : re;
    bool done = false;
    impl_->index.scan(lo, [&](const ghobject_t& o) {
      if (!(o < hi)) {
        // As BlueStore: an object named `end` is where the next listing starts.
        if ((done = o == end)) *next = end;
        return false;
      }
      if (out->size() >= max) {
        *next = o;
        done = true;
        return false;
      }
      out->push_back(o);
      return true;
    });
    if (done) return 0;
  }
  return 0;
}

rt::Task<Store::FsckReport> Store::fsck(bool deep, bool repair, bool keep_strays) {
  auto m = impl_;
  co_return co_await m->fsck(deep, repair, keep_strays);
}

rt::Task<void> Store::checkpoint() {
  auto m = impl_;
  co_await m->checkpoint();
}

rt::Task<void> Store::close() {
  impl_->closing = true;
  co_await impl_->commits.wait();  // (they start the checkpoints they need)
  co_await impl_->checkpoint();
  while (impl_->ckpt_lock.locked()) {  // another that began meanwhile
    co_await impl_->ckpt_lock.lock();
    impl_->ckpt_lock.unlock();
  }
  impl_->shut();
}

rt::Task<bool> Store::probe() {
  auto m = impl_;
  rt::AlignedBuf b(kBlock);
  co_return co_await m->pread_all(b.data(), kBlock, 0) == 0;
}

uint64_t Store::max_record() const { return impl_->max_record(); }
rt::Mutex& Store::staged_turn() { return impl_->staged_turn; }
rt::Task<void> Store::take_staged_turn(CommitTrack* track) {
  auto m = impl_;
  if (m->staged_turn.locked()) {
    Impl::Waiting w(track, CommitTrack::kTurn, &m->turn_waits, &m->turn_wait_us);
    co_await m->staged_turn.lock();
  } else {
    co_await m->staged_turn.lock();
  }
}
uint64_t Store::staged_left() const {
  return impl_->staged_left + (impl_->staged_peaks.empty() ? 0 : *impl_->staged_peaks.rbegin());
}
uint64_t Store::staged_unknown() const {
  if (!impl_->staged_unknown) return 0;
  return std::max<uint64_t>(1, kOmapTakes * (impl_->meta_blocks * kBlock + impl_->changes_bytes()));
}
void Store::StagedLeft::unknown(bool yes) {
  s_.impl_->staged_unknown += int(yes) - int(std::exchange(unknown_, yes));
}
void Store::StagedLeft::set(uint64_t bytes, uint64_t peak) {
  if (peak != peak_) {
    auto& peaks = s_.impl_->staged_peaks;
    if (peak_) peaks.erase(peaks.find(peak_));
    if (peak) peaks.insert(peak);
    peak_ = peak;
  }
  s_.impl_->staged_left += bytes - bytes_;
  if (std::exchange(bytes_, bytes) && !bytes) s_.log_wrote();
}

bool Txn::only_removes() const {
  return !ops_.empty() && std::all_of(ops_.begin(), ops_.end(), [](auto& op) { return op.kind == kRemove || op.kind == kRmColl; });
}
size_t Txn::removals() const {
  return size_t(std::count_if(ops_.begin(), ops_.end(), [](auto& op) { return op.kind == kRemove; }));
}
void Txn::keep_half() {
  ops_.erase(ops_.begin() + long((ops_.size() + 1) / 2), ops_.end());
}
uint64_t Txn::record_bound() const {
  static_assert(kRecordBase >= sizeof(RecHdr) + sizeof(uint32_t) + kBlock + kInlinePerRecord);
  uint64_t n = kRecordBase;
  for (auto& op : ops_) {
    if (is_coll_op(op.kind)) {
      n += 64 + op.cid.encoded_size() + op.cid2.encoded_size();
      continue;
    }
    n += op_bytes(op.oid) + op_bytes(op.oid2) + op.name.size() + op.name2.size();
    n += op.kind == kWrite ? write_bytes(op.oid, op.data.length()) : op.data.length();
    for (auto& [k, v] : op.kv) n += kPairBytes + k.size() + v.length();
  }
  return n;
}
void Store::log_wrote() { impl_->log_wrote(); }
bool Store::log_settles() const { return (impl_->log_changes || impl_->log_taken) && !impl_->failed; }
bool Store::has_room(const Need& n) const { return impl_->may_enter(n); }
bool Store::commit_has_room(const Need& n) const { return impl_->have_room(n); }
size_t Store::removals_that_fit(size_t n) const {
  for (; n > 1; n /= 2) {
    Need most;  // (need_of(): each its own entry, gone_of(), and where shared blocks are counted)
    most.keys = n * (1 + Impl::kMostGone);
    most.counts = UINT32_MAX;
    most.removes = most.drops = most.only_removes = true;
    if (impl_->may_enter(most)) break;
  }
  return n;
}
rt::Task<Need> Store::need(const Txn& txn, bool commit, CommitTrack* track) {
  Impl& m = *impl_;
  Need n;
  auto look = [&] {
    n = m.need_of(txn, true);
    if ((n.clones = Impl::clones(txn))) Impl::add(&n, m.need_of_clones(txn));
  };
  ++m.needs;
  if (m.read_ready(look)) co_return n;
  if (m.closing) {  // nobody reads the pages any more: what is known without them
    n = m.need_of(txn, false);
    n.clones = Impl::clones(txn);
    co_return n;
  }
  ++m.need_reads;
  std::optional<Impl::Waiting> w;
  if (commit) w.emplace(track, CommitTrack::kIndex, &m.index_waits, &m.index_wait_us);
  co_await m.index.read(look);
  co_return n;
}
rt::Task<int> Store::admit(Need n, bool commit, CommitTrack* track) {
  auto m = impl_;
  if (m->closing) co_return -ESHUTDOWN;
  if (m->failed) co_return -EIO;
  if (m->may_enter(n)) co_return 0;
  Impl::Running running(m.get());
  Impl::RoomWait wait(m.get(), commit, track);
  for (;;) {
    const int rc = co_await m->wait_for_room([&] { return m->may_enter(n); }, &wait, true);
    // What frees space is not refused for the commits before it: it waits, until
    // there are none and no checkpoint has anything left to free.
    if (rc != -ENOSPC || !n.frees() || !m->unsettled()) co_return rc;
    wait.begin();
    co_await m->r.sleep_for(std::chrono::milliseconds(5));
    if (m->failed) co_return -EIO;
    if (m->closing) co_return -ESHUTDOWN;
    wait.last = 0;  // two more checkpoints, for what others have changed since
  }
}
double Store::fullness() const { return impl_->fullness(); }
uint64_t Need::long_refs() const {
  if (longest <= Index::kLongKey) return 0;
  return Index::long_above(keys + large + bytes / (kBlock / 2), longs, Index::past_short(longest), long_bytes);
}
bool Store::could_fit(const Need& n) const {
  const Impl& m = *impl_;
  return n.blocks + n.long_refs() + 2 * (n.keys + (n.counts + 4) / 5 + n.log_keys) + (n.bytes + n.log_bytes) / (kBlock / 2) + m.reserve() + m.spare() + m.own(n) < m.nblocks * 9 / 10;
}
std::shared_ptr<void> Store::announce(Need n) {
  if (n.blocks >= impl_->nblocks) return nullptr;
  n.keys += n.log_keys;
  n.bytes += n.log_bytes;
  struct Expected {
    std::shared_ptr<Impl> impl;
    Impl::Queued q{impl.get()};
  };
  auto e = std::make_shared<Expected>(impl_);
  e->q.set(n);
  return e;
}
uint64_t Store::slack() const { return impl_->slack() * kBlock; }
uint64_t Store::data_size() const { return impl_->nblocks * kBlock; }

const std::string& Store::failure() const { return impl_->failure; }
void Store::forget_csums(const ghobject_t& o) {
  Impl& m = *impl_;
  auto l = m.lock_index();
  Onode* on = m.index.mutate(o, false);
  if (!on) return;
  std::vector<uint64_t> at;
  for (auto& [off, e] : on->extents)
    if (e.csums) at.push_back(off);
  for (uint64_t off : at) {
    auto it = on->extents.find(off);
    Extent e = it->second;
    m.index.erase_extent(*on, it);
    e.csums.reset();
    m.index.put_extent(*on, off, std::move(e));
  }
}
double Store::used_ratio() const {
  const Impl& m = *impl_;
  return m.nblocks ? double(m.used_blocks) / double(m.nblocks) : 0;
}

StoreStats Store::stats() const {
  const Impl& m = *impl_;
  StoreStats s;
  s.objects = m.index.objects();
  s.data_bytes_total = m.sb.data_size;
  s.fullness = m.fullness();
  s.ckpt_over = m.index.merge_over();
  s.need_over = m.need_over;
  s.needs = m.needs;
  s.need_reads = m.need_reads;
  s.kept_over = m.index.kept_over();
  s.data_bytes_used = (m.used_blocks - m.meta_blocks) * kBlock;
  s.index_bytes = m.meta_blocks * kBlock;
  s.index_above = m.index.root().above;
  s.index_wide = m.index.root().wide;
  s.index_longest = m.index.root().longest;
  s.index_known = m.index.root().known;
  s.index_long_keys = m.index.root().long_keys;
  s.index_keys_known = m.index.root().keys_known;
  s.index_levels = m.index.root().levels;
  s.index_memory = m.changes_bytes() + m.index.cache_bytes();
  s.index_changes = m.changes_bytes();
  s.index_misses = m.index.page_misses();
  s.alloc_full_scans = m.alloc_full_scans;
  for (auto c : m.chunk_cls) (c == Impl::kSmallChunk ? s.small_chunks : c == Impl::kLargeChunk ? s.large_chunks : s.free_chunks)++;
  s.read_buf_allocs = m.read_bufs->allocs();
  s.cache_hits = m.cache_hits + m.shared_cache_hits.load(std::memory_order_relaxed);
  s.read_crc_errors = m.read_crc_errors;
  s.read_io_errors = m.read_io_errors;
  s.data_read = m.data_read;
  s.most_reads = m.most_reads;
  s.reread_ok = m.reread_ok + m.index.reread_ok();
  s.cache_misses = m.cache_misses;
  s.cache_bytes = m.cache.bytes();
  s.log_used = m.head_v - m.tail_v;
  s.log_size = m.sb.log_size;
  s.next_lsn = m.next_lsn;
  s.durable_lsn = m.durable.value();
  s.checkpoints = m.checkpoints;
  s.last_ckpt_bytes = m.last_ckpt_bytes;
  s.last_ckpt_us = m.last_ckpt_us;
  s.replayed_records = m.replayed;
  s.replayed_unchecked = m.unchecked;
  s.flushes = m.flushes;
  s.split_writes = m.split_writes;
  s.split_moves = m.split_moves;
  s.log_waits = m.log_waits;
  s.log_wait_us = m.log_wait_us;
  s.memory_waits = m.memory_waits;
  s.memory_wait_us = m.memory_wait_us;
  s.commits = m.commits_done;
  s.commits_beside_ckpt = m.commits_beside_ckpt;
  s.clone_commits = m.clone_commits;
  s.turn_waits = m.turn_waits;
  s.turn_wait_us = m.turn_wait_us;
  s.space_waits = m.commit_space_waits;
  s.space_wait_us = m.commit_space_wait_us;
  s.index_waits = m.index_waits;
  s.index_wait_us = m.index_wait_us;
  s.index_blocking = m.index.blocking_reads();
  s.waiting = uint64_t(m.paced) + m.room_waiting;
  s.room_waits = m.room_waits;
  s.room_wait_us = m.room_wait_us;
  return s;
}

}  // namespace nvosd::store
