// The object store, v0 (M1): one shard, single core.
//
// Device layout (4 KiB blocks):
//   superblock | (nothing) | copy | checkpoint slot A | checkpoint slot B |
//   log ring | data and index | copy
// The first copy of the superblock is in the last block of the first MiB, the
// second in the last block of all. On a device with several shards the shard
// table and its copies have these places, and each shard's region, in between,
// has this layout too. Stores made before there were copies have slot A right
// after the superblock, and data to the end: the superblock says where.
//
// - Data is never overwritten in place: every write goes to fresh blocks
//   (copy-on-write); blocks freed by an overwrite or delete are reused only
//   after a checkpoint has passed the record that freed them.
// - Every transaction goes in a log record (metadata only, with a crc32c of
//   each data extent), which those committed at the same time share. The
//   record and its data are written in parallel; the transaction is
//   acknowledged when both are durable and every earlier record is durable
//   too (acks in log order).
// - The index (objects -> extents, xattrs, sizes, omap) is a copy-on-write
//   B+tree on the disk, as of the last checkpoint, plus what changed since,
//   in memory (index.h). A checkpoint writes the tree's changed pages, and
//   in a slot the changed parts of the allocation bitmap and a header that
//   names the tree's root. A mount reads the newest valid slot and replays
//   the log from there; it stops at the first record that is torn, or whose
//   data checksum does not match if no later record says that it was durable.
// - What it takes in memory follows StoreOptions (and set_memory()), not the
//   number of objects.
// - Durability: kPlp and kLab issue no flushes (power-loss-protected NVMe,
//   or a lab machine where losing the newest writes on power loss is
//   acceptable); kFlush (volatile write cache) makes commits durable with
//   a group fdatasync: one flush covers every commit written before it.
//
#pragma once

#include <algorithm>
#include <functional>
#include <cstdint>
#include <map>
#include <optional>
#include <memory>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "common/hobject.h"
#include "include/buffer.h"
#include "osd/osd_types.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "rt/task.h"
#include "store/commit_track.h"

namespace nvosd::store {

enum class Durability { kPlp, kLab, kFlush };

struct StoreOptions {
  Durability durability = Durability::kLab;
  uint64_t log_size = 1ull << 30;        // bytes; 0 = 1/8 of the device
  // Memory for the index: changes no checkpoint has saved yet (one starts
  // when they take a quarter of it, commits wait at half), and caches of
  // its pages and of objects.
  uint64_t index_memory = 256ull << 20;
  double ckpt_at = 0.5;                  // checkpoint when the log is this full
  // Writes up to this size go in their log record (one I/O per commit)
  // and move to the data region at the next checkpoint. Off by default:
  // under load (3 OSDs, size 3, 4K random writes at QD128) it cost ~10%
  // (31.5k vs 35.0k IOPS): a 4K write takes 8K of log instead of 4K, so
  // checkpoints come twice as often, and each copies the data again.
  uint64_t inline_max = 0;
  // A checkpoint works in slices of about this long, with commits running in
  // between.
  uint64_t ckpt_slice_us = 15;
  // Checkpoint writes go in pieces of this size at no more than this rate,
  // so client I/O does not queue behind them on the device (0: no limit).
  uint64_t ckpt_piece = 128 << 10;
  uint64_t ckpt_write_mbps = 400;
  // Data cache: recently read data, by where it is on the disk, so repeat
  // reads skip the disk (0: off). Per store, so per OSD core.
  uint64_t cache_bytes = 512ull << 20;
  // Space freed by deletes and overwrites returns at the next checkpoint,
  // and only commits start checkpoints: an idle store would hold it until
  // it is written to again or restarted. After this long without a commit,
  // a store with such space waiting checkpoints to return it (0: never).
  uint32_t idle_ckpt_ms = 1000;
  // Check every 4 KiB block a read takes from the disk against the crc32c
  // stored when it was written. Data that does not match is read again, then
  // the read fails with -EIO: neither the caller nor the cache gets it. Costs
  // a pass over the data, which the messenger then need not make.
  bool verify_reads = true;
  // How often a read of the disk that failed, or whose data or index page does
  // not match its checksum, is repeated before it counts as an error.
  uint32_t read_retries = 3;
  // For tests: this read of the disk while the store is opened (0: the first)
  // returns bad data, once. -1: none.
  int64_t bad_read_at_open = -1;
  // For tests: called before each write of the store, but for repairs, with what
  // it is and its size: so many bytes of it get to the disk. Fewer, as at a power
  // cut: the store is not told. kInFlight: it stays under way while others go on;
  // asked again and again with a size of 0, until the answer is another.
  static constexpr uint64_t kInFlight = UINT64_MAX;
  enum class Write { kCommit, kInline, kPages, kBits, kHead };  // (all but the first: a checkpoint's)
  std::function<uint64_t(Write, uint64_t)> cut_write = {};
  bool index_numbers = true;  // for tests: false writes headers as builds before #182 do, see Index::Root::known
  int64_t index_number = -1;  // for tests: 0 or more: headers have this of the pages above the leaves, and as the longest key
  uint32_t index_levels = 255;  // for tests: a checkpoint that needs more levels above the leaves fails
  // For tests: asked before each write of a checkpoint but the header, which
  // waits as long as this is true. So a test does not depend on the disk's speed.
  bool keep_own = true;  // for tests: false fills it as builds before #167 do, which kept nothing for removals
  std::function<bool()> hold_ckpt = {};
  std::function<void()> on_flush = {};  // for tests: called before each flush of the disk
  // Let other threads read the index while holding Store::share_index():
  // the store's thread then takes it exclusively whenever it changes the
  // index (applying a commit, moving inline data at a checkpoint). Off:
  // only the store's thread reads the index, with no lock.
  bool shared_index = false;
  // mkfs and open refuse a store whose log is smaller (0: any): the log says
  // how large a transaction can be (Store::max_record()).
  uint64_t min_log = 0;
};

// A piece of an object's data: len bytes at byte skip of an allocation
// (alloc_blocks 4 KiB blocks at disk offset alloc). Overwrites split pieces.
// A piece uses the blocks its data is in; those no piece uses are freed.
struct Extent {
  uint64_t alloc = 0;
  uint32_t alloc_blocks = 0;
  uint32_t skip = 0;
  uint32_t len = 0;
  uint32_t crc = 0;  // crc32c of the whole allocation as written
  // For allocations of more than one block (format 5): the crc32c from the
  // allocation's start through each 4 KiB block, so (*csums)[k] checks
  // block k from seed (*csums)[k - 1] (-1 for block 0), and back() == crc.
  // Shared by the pieces of one allocation. Only those the object's pieces
  // need are saved: the others may be 0 after a mount. Null in stores made before
  // format 5, and for one-block allocations (crc checks the block).
  std::shared_ptr<const std::vector<uint32_t>> csums;
  // Other pieces may use some of its blocks too: the index has their number
  // for each block. Not set: this is the only one.
  bool shared = false;
};

// An object, less its omap (which can be larger than memory: see
// Store::omap_scan()).
struct Onode {
  uint64_t size = 0;
  uint64_t version = 0;
  std::map<uint64_t, Extent> extents;  // logical offset -> piece
  std::map<std::string, ceph::bufferlist, std::less<>> xattrs;
  ceph::bufferlist omap_header;

  // The index's own (store/index.h).
  uint64_t nid = 0;        // names its omap and extents in the tree; a rename keeps it
  bool has_omap = false;   // it had an omap key once
  bool segmented = false;  // its extents have tree entries of their own
  uint64_t extent_bytes = 0;            // the extents' size in the tree, about
  uint64_t memory = 0;                  // about what it takes in memory
  uint64_t extent_memory = 0;           // of that, for the extents
  std::set<uint64_t> dirty_segments;    // extents changed since the last checkpoint
  uint32_t big = 0;  // of its entries in the layer it is in, those that may take more than a block
};
using OnodeRef = std::shared_ptr<const Onode>;

// What a transaction takes of a store, about, and at most: blocks for its data,
// and entries of the index with their bytes (those that go into one leaf of
// the tree count as one).
struct Need {
  uint64_t blocks = 0, keys = 0, bytes = 0;
  bool removes = false;
  bool clones = false;
  bool drops = false;      // it removes an object
  bool puts_omap = false;  // it sets omap keys, or the header
  // Bytes of the attributes and omap it sets, less the OSD's own: the PG's log, the
  // maps, and attributes named "@..." (a client's begin with "_").
  uint64_t puts = 0;
  bool creates = false;    // it may make an object
  // Frees space, and adds nothing: runs on a full store too. (What a delete
  // leaves for the object's snapshots goes with it, as "@snapset".) One that
  // removes something and sets a key or an attribute is a write.
  bool frees() const {
    return removes && blocks == 0 && !puts_omap && puts == 0 && bytes <= (16 << 10) && (drops || !creates);
  }
  // Omap pairs it sets, if there are many: then `keys` has only the leaves they go into.
  uint64_t pairs = 0;
  // Entries that may take more than a page: such pairs, and objects.
  uint64_t large = 0;
  // Bytes of the objects it changes that the index has already, and will write again.
  uint64_t held = 0;
  // Where the entries of the index are that count who shares blocks (Index::count_span()).
  uint64_t counts = 0;
  // Bytes of the largest omap pair in it, or attributes.
  uint64_t largest = 0;
  // The longest key that it puts into the index, how many are longer than Index::kShortKey,
  // and what all of them have past that: the index's pages above the leaves are larger for them.
  uint64_t longest = 0, longs = 0, long_bytes = 0;
  // It removes objects, and does nothing else: what the store keeps for that is for it.
  bool only_removes = false;
  // In bytes, as the store counts it: a leaf is written as two, half full.
  uint64_t size() const { return (blocks + long_refs() + 2 * (keys + (counts + 4) / 5)) * 4096 + 2 * bytes; }
  // Blocks above the leaves, for long keys alone (more than Index::kLongKey bytes).
  uint64_t long_refs() const;
  // The PG log's part, which goes with it: an entry and the PG's info, and
  // `trimmed` entries that go away (each may leave a short one, its reqid).
  uint64_t log_keys = 0, log_bytes = 0;
  // Blocks of Store::slack() that it may take, for Store::admit() and has_room().
  uint64_t into_slack = 0;
  void set_log(uint64_t trimmed) {
    log_keys = 4 + std::min(3 * trimmed, 24 + trimmed / 2);  // (next to each other)
    log_bytes = 4096 + 256 * trimmed;
  }
};

// One atomic change. The OSD builds one per client MOSDOp.
class Txn {
 public:
  // Called once the transaction is in the index (what lookups and the
  // next transactions see), before it is on disk: commit() returns later.
  std::function<void()> on_applied;
  // What it was let in with (Store::need(), with the PG log's part): others are
  // not let in on the same room before commit() has looked for itself.
  std::optional<Need> need;
  // Filled in while it commits, on the store's core. None: nobody wants to know. A new one for each transaction,
  // and the same for each try of it.
  std::shared_ptr<CommitTrack> track;
  // One of several commits for a transaction, and not the last: `track` gets what it waits for, not its times.
  bool step = false;
  // Of transactions that are joined in this one (join_without()): commit_staged() gives them its times. What it
  // waits for is in `track` alone, so that it is counted once.
  std::vector<std::shared_ptr<CommitTrack>> joined;

  // Objects are named as Ceph names them, by ghobject_t (an hobject_t, a
  // shard id and a generation); the hobject_t forms name the object with no
  // shard and no generation, as replicated pools do.
  void touch(const ghobject_t& o) { ops_.emplace_back(kTouch, o); }
  // Whole blocks that lie aligned in one buffer are written from there: nobody
  // may change them until commit() returns (the store holds a reference).
  void write(const ghobject_t& o, uint64_t off, ceph::bufferlist data) {
    Op op(kWrite, o);
    op.off = off;
    op.data = std::move(data);
    ops_.push_back(std::move(op));
  }
  void truncate(const ghobject_t& o, uint64_t size) {
    Op op(kTruncate, o);
    op.off = size;
    ops_.push_back(std::move(op));
  }
  void remove(const ghobject_t& o) { ops_.emplace_back(kRemove, o); }
  void setattr(const ghobject_t& o, std::string name, ceph::bufferlist v) {
    Op op(kSetAttr, o);
    op.name = std::move(name);
    op.data = std::move(v);
    ops_.push_back(std::move(op));
  }
  void rmattr(const ghobject_t& o, std::string name) {
    Op op(kRmAttr, o);
    op.name = std::move(name);
    ops_.push_back(std::move(op));
  }
  void rmattrs(const ghobject_t& o) { ops_.emplace_back(kRmAttrs, o); }
  void set_version(const ghobject_t& o, uint64_t v) {
    Op op(kVersion, o);
    op.off = v;
    ops_.push_back(std::move(op));
  }
  void omap_setkeys(const ghobject_t& o, std::map<std::string, ceph::bufferlist> kv) {
    Op op(kOmapSet, o);
    op.kv = std::move(kv);
    ops_.push_back(std::move(op));
  }
  void omap_rmkeys(const ghobject_t& o, std::vector<std::string> keys) {
    Op op(kOmapRm, o);
    for (auto& k : keys) op.kv.emplace(std::move(k), ceph::bufferlist());
    ops_.push_back(std::move(op));
  }
  // Removes keys in [first, last).
  void omap_rmkeyrange(const ghobject_t& o, std::string first, std::string last) {
    Op op(kOmapRmRange, o);
    op.name = std::move(first);
    op.name2 = std::move(last);
    ops_.push_back(std::move(op));
  }
  void omap_clear(const ghobject_t& o) { ops_.emplace_back(kOmapClear, o); }
  // dst becomes a copy of src as the transaction's earlier ops leave it
  // (data shared, not copied): size, version, data, xattrs, omap.
  // -ENOENT if src does not exist.
  void clone(const ghobject_t& src, const ghobject_t& dst) {
    Op op(kClone, src);
    op.oid2 = dst;
    ops_.push_back(std::move(op));
  }
  // dst's bytes [dstoff, dstoff + len) become src's [srcoff, srcoff + len),
  // shared, with src as the earlier ops leave it; dst grows to cover them.
  // -ENOENT if src does not exist, -EINVAL if the range passes its end.
  void clone_range(const ghobject_t& src, const ghobject_t& dst, uint64_t srcoff, uint64_t len,
                   uint64_t dstoff) {
    Op op(kCloneRange, src);
    op.oid2 = dst;
    op.off = srcoff;
    op.len = len;
    op.off2 = dstoff;
    ops_.push_back(std::move(op));
  }
  // The object called `from` is called `to` from now on, with its data,
  // attrs and omap (nothing is copied). -EEXIST if `to` exists; nothing is
  // done if `from` does not exist (Ceph's collection_move_rename and
  // try_rename, as BlueStore does them).
  void rename(const ghobject_t& from, const ghobject_t& to) {
    Op op(kRename, from);
    op.oid2 = to;
    ops_.push_back(std::move(op));
  }
  void omap_setheader(const ghobject_t& o, ceph::bufferlist h) {
    Op op(kOmapHeader, o);
    op.data = std::move(h);
    ops_.push_back(std::move(op));
  }

  // Collections, as Ceph's: a collection is a PG (or a PG shard, or the
  // meta collection) and holds the objects whose names fall in its range,
  // which its split bits decide. Objects are not stored per collection, so
  // splits and merges move no data. commit() checks these as BlueStore
  // does: -EEXIST to create one that exists, -ENOENT for one that does not,
  // -ENOTEMPTY to remove one with objects; a transaction that fails a check
  // changes nothing. Ops on objects do not check their collection.
  void create_collection(const coll_t& c, int bits) { coll_op(kMkColl, c, c, bits); }
  void remove_collection(const coll_t& c) { coll_op(kRmColl, c, c, 0); }
  void set_collection_bits(const coll_t& c, int bits) { coll_op(kCollBits, c, c, bits); }
  // Ceph's split: dst (created before, with `bits`) takes the objects of
  // src that fall in its range, and src's bits become `bits`.
  void split_collection(const coll_t& src, int bits, const coll_t& dst) { coll_op(kSplitColl, src, dst, bits); }
  // Ceph's merge: src goes away, its objects join dst, whose bits become `bits`.
  void merge_collection(const coll_t& src, const coll_t& dst, int bits) { coll_op(kMergeColl, src, dst, bits); }

  void touch(const hobject_t& o) { touch(ghobject_t(o)); }
  void write(const hobject_t& o, uint64_t off, ceph::bufferlist data) { write(ghobject_t(o), off, std::move(data)); }
  void truncate(const hobject_t& o, uint64_t size) { truncate(ghobject_t(o), size); }
  void remove(const hobject_t& o) { remove(ghobject_t(o)); }
  void setattr(const hobject_t& o, std::string name, ceph::bufferlist v) {
    setattr(ghobject_t(o), std::move(name), std::move(v));
  }
  void rmattr(const hobject_t& o, std::string name) { rmattr(ghobject_t(o), std::move(name)); }
  void rmattrs(const hobject_t& o) { rmattrs(ghobject_t(o)); }
  void set_version(const hobject_t& o, uint64_t v) { set_version(ghobject_t(o), v); }
  void omap_setkeys(const hobject_t& o, std::map<std::string, ceph::bufferlist> kv) {
    omap_setkeys(ghobject_t(o), std::move(kv));
  }
  void omap_rmkeys(const hobject_t& o, std::vector<std::string> keys) { omap_rmkeys(ghobject_t(o), std::move(keys)); }
  void omap_rmkeyrange(const hobject_t& o, std::string first, std::string last) {
    omap_rmkeyrange(ghobject_t(o), std::move(first), std::move(last));
  }
  void omap_clear(const hobject_t& o) { omap_clear(ghobject_t(o)); }
  void clone(const hobject_t& src, const hobject_t& dst) { clone(ghobject_t(src), ghobject_t(dst)); }
  void omap_setheader(const hobject_t& o, ceph::bufferlist h) { omap_setheader(ghobject_t(o), std::move(h)); }
  bool empty() const { return ops_.empty(); }
  size_t size() const { return ops_.size(); }

  // The most the transaction can take in the log, wherever its data goes: a
  // store commits it when this is at most Store::max_record(). Data goes to
  // the data region, but a write takes a log entry for each of its blocks when
  // no two free ones are next to each other. A clone takes little: its entry
  // names the source.
  bool only_removes() const;  // objects, or collections
  size_t removals() const;           // objects
  void keep_half();                  // of one that only removes objects: the first half, or one
  uint64_t record_bound() const;
  // Its parts: a record with no ops; an op on o, less the attr names, values
  // and omap pairs it has (kPairBytes more for each pair); a write to o.
  static constexpr uint64_t kRecordBase = 80 << 10;
  static constexpr uint64_t kPairBytes = 8;
  static uint64_t op_bytes(const ghobject_t& o) {
    return 128 + o.hobj.oid.name.size() + o.hobj.get_key().size() + o.hobj.nspace.size();
  }
  static uint64_t write_bytes(const ghobject_t& o, uint64_t len) {
    return (len / 4096 + 1) * (op_bytes(o) + 4);
  }

 private:
  friend class Store;
  friend class StagedCommit;
  enum Kind : uint8_t {
    kTouch = 1, kWrite, kTruncate, kRemove, kSetAttr, kRmAttr, kVersion,
    kRmAttrs, kOmapSet, kOmapRm, kOmapRmRange, kOmapClear, kOmapHeader, kClone,
    kMkColl, kRmColl, kCollBits, kSplitColl, kMergeColl,
    kCloneRange, kRename,
  };
  static bool is_coll_op(Kind k) { return k >= kMkColl && k <= kMergeColl; }
  struct Op {
    Op(Kind k, const ghobject_t& o) : kind(k), oid(o) {}
    Kind kind;
    ghobject_t oid;
    ghobject_t oid2;  // kClone, kCloneRange, kRename: the destination
    uint64_t off = 0;
    uint64_t len = 0, off2 = 0;  // kCloneRange: length, destination offset
    ceph::bufferlist data;
    std::string name, name2;
    std::map<std::string, ceph::bufferlist> kv;  // omap keys (values unused for kOmapRm)
    coll_t cid, cid2;  // collection ops: the collection, and split's or merge's other one
    int bits = 0;
  };
  void coll_op(Kind k, const coll_t& c, const coll_t& c2, int bits) {
    Op op(k, ghobject_t());
    op.cid = c;
    op.cid2 = c2;
    op.bits = bits;
    ops_.push_back(std::move(op));
  }
  std::vector<Op> ops_;
};

// Commit CPU before the I/O (debugging): ns sums over n commits.
struct CommitProf {
  uint64_t n = 0, ops_ns = 0, rec_ns = 0, apply_ns = 0;
  uint64_t direct_bytes = 0, copied_bytes = 0;  // data written from the caller's buffer, and from a copy
  // With g_store_prof_on: applied -> durable, summed over the commits; the
  // log records (each with its group's data) written, and how long each
  // took; device flushes (flush durability) and their time.
  uint64_t durable_ns = 0;
  uint64_t groups = 0, group_write_ns = 0;
  uint64_t flushes = 0, flush_ns = 0;
};
extern thread_local CommitProf g_commit_prof;
// Where the time of client reads (read()) goes, with g_store_prof_on.
struct ReadProf {
  uint64_t n = 0, total_ns = 0;
  uint64_t unwritten_waits = 0, unwritten_ns = 0;  // for data still being written
  uint64_t index_reads = 0, index_ns = 0;          // for index pages from the disk
  uint64_t hits = 0, misses = 0;                   // read units: from the cache, the disk
  uint64_t disk_ns = 0;                            // for the disk
  uint64_t check_ns = 0;                           // checking checksums (any read, scrub too)
};
extern thread_local ReadProf g_read_prof;
extern bool g_store_prof_on;  // NVOSD_LAT is set; tests may set it

struct StoreStats {
  uint64_t objects = 0;
  uint64_t data_bytes_total = 0;
  uint64_t data_bytes_used = 0;
  uint64_t index_bytes = 0;    // the index's pages on the disk (not in data_bytes_used)
  // Of the index's tree, as Index::Root has it: the blocks above the leaves, what of them is
  // beyond a block for each page, the levels above the leaves; the longest key, and how many
  // are long; and whether these are known.
  uint64_t index_above = 0, index_wide = 0, index_levels = 0, index_longest = 0, index_long_keys = 0;
  bool index_known = false, index_keys_known = false;
  uint64_t index_memory = 0;   // what it takes in memory: changes and caches
  uint64_t index_changes = 0;  // the changes alone
  uint64_t index_misses = 0;   // pages that were not in memory
  // ... and read while the thread that asked stood still: the store's core, or a reader
  // on another that did not get all it needed in 16 tries (Store::with_index()).
  uint64_t index_blocking = 0;
  uint64_t small_chunks = 0, large_chunks = 0, free_chunks = 0;  // 4 MiB allocation areas
  uint64_t alloc_full_scans = 0;  // searches of all free space that found no run long enough
  uint64_t read_buf_allocs = 0;   // large read buffers allocated (not reused)
  uint64_t cache_hits = 0, cache_misses = 0;  // read pieces served from memory, or from disk
  uint64_t data_read = 0;        // bytes of data asked of the disk by reads, also again
  uint64_t most_reads = 0;       // the most disk reads that one read had under way at once
  uint64_t read_crc_errors = 0;  // data that did not match its checksum, however often it was read
  uint64_t read_io_errors = 0;   // data the disk did not return, however often it was asked
  uint64_t reread_ok = 0;        // reads, of data and index pages, that were good when repeated
  uint64_t cache_bytes = 0;                   // data held in the cache
  uint64_t log_used = 0, log_size = 0;
  uint64_t next_lsn = 0, durable_lsn = 0;
  uint64_t checkpoints = 0;
  uint64_t last_ckpt_bytes = 0, last_ckpt_us = 0;  // written, start to done
  uint64_t replayed_records = 0;
  uint64_t replayed_unchecked = 0;  // of these, with data that the mount did not look at: see Store::open()
  uint64_t flushes = 0;
  uint64_t split_writes = 0;  // writes put in pieces: no free run was long enough
  uint64_t split_moves = 0;   // and inline writes, when a checkpoint moved them
  // Commits that waited for log space, or for a checkpoint to move the last inline data
  // out of the log; and how long, with those that waited for memory.
  uint64_t log_waits = 0, log_wait_us = 0;
  uint64_t memory_waits = 0;                // ... as the changes took too much memory
  uint64_t memory_wait_us = 0;              // (a part of log_wait_us)
  // Commits: how many went into the index, how many of them while a checkpoint ran, and how many
  // cloned or renamed objects. Waits for the commits before, and for index pages from the disk (a commit can have
  // several of these), and how long. What one waited for is in its CommitTrack.
  uint64_t commits = 0, commits_beside_ckpt = 0, clone_commits = 0;
  uint64_t turn_waits = 0, turn_wait_us = 0;
  uint64_t index_waits = 0, index_wait_us = 0;
  uint64_t space_waits = 0, space_wait_us = 0;  // commits that waited for free space (a part of room_waits)
  uint64_t waiting = 0;  // that wait for any of this now (of commits one: the others are behind it)
  uint64_t room_waits = 0, room_wait_us = 0;  // commits, and admit(), that waited for free space, and how long

  double fullness = 0;                      // Store::fullness()
  // Blocks, at most, and more than 0 is a bug: that a checkpoint took past what was kept
  // for it; that a commit needed past its Need; and that the next checkpoint needs past
  // what was kept for it while the one before ran.
  uint64_t needs = 0, need_reads = 0;  // calls of Store::need(), and those that read the index from the disk
  uint64_t ckpt_over = 0, need_over = 0, kept_over = 0;

  // As Store::used_ratio().
  double used_ratio() const {
    return data_bytes_total ? double(data_bytes_used + index_bytes) / double(data_bytes_total) : 0;
  }
};

class Store {
 public:
  // Format a device or image file (created/extended to size bytes if a
  // file) as `shards` stores, one per OSD core, each in its own region.
  static rt::Task<int> mkfs(const std::string& path, uint64_t size, StoreOptions opts,
                            unsigned shards = 1);
  // How many shards the device was formatted with. Blocking.
  static int shards(const std::string& path, unsigned* n, std::string* err);
  // For an operator who knows that nothing else has used the device since,
  // where a mount refuses it for doubt:
  // - writes first blocks (the superblock, or the shard table and the shards'
  //   superblocks) again from their copies, when nothing in them says whose
  //   they were;
  // - beside good first blocks, clears what something has written where a store
  //   leaves the device empty.
  // Refused, with nothing written, if there are plain signs of another owner.
  // Data that is replaced goes to the new file `save` first, each block at its
  // place on the device; refused if there is any and `save` is "".
  // *done: what was done. Blocking; 0 or -errno.
  static int restore_first(const std::string& path, const std::string& save, std::vector<std::string>* done,
                           std::string* err);
  // Mount one shard: load its checkpoint, replay its log. Shards are
  // independent stores; each is used from one thread. *err explains failures.
  // The data of records that were durable for sure before the stop is not
  // checked: if it is damaged, reads of the object say so. The log ends at the
  // first record that may not have been, and is not whole: see mount_notes().
  static rt::Task<std::unique_ptr<Store>> open(const std::string& path, StoreOptions opts,
                                               std::string* err, unsigned shard = 0);
  ~Store();
  // For people, from open(): where the log ended if that was not its usual end, with
  // the object if it is one's data. Empty after a clean stop.
  const std::vector<std::string>& mount_notes() const;
  // Write the store as builds before format 9 read it (0 or -errno), then close() it: the
  // next open() by this build converts it again. No commit is taken after this (-ESHUTDOWN). A crash
  // leaves a store that this build opens, and older ones if it was far enough.
  rt::Task<int> to_format_8();

  // Apply and make durable. Returns 0 or -errno (-ENOSPC, -E2BIG, -EIO, and
  // -ESHUTDOWN once close() was called). All but -EIO leave the store as it was.
  rt::Task<int> commit(Txn txn);

  // Is there room for a transaction, and some to spare: for the commits that
  // cannot be refused (PG logs, peering, recovery, deletes, and what others
  // have logged already)? Of all it will have in it: also the PG log's part, if
  // that is added later (Need::set_log). commit() keeps less back, so one that
  // comes right after a yes, with no wait between, finds its space. Commits that
  // wait their turn count as done (Txn::need).
  // has_room() goes by the store as it is, admit() first waits for what
  // checkpoints free: 0, or -ENOSPC (-EIO, -ESHUTDOWN). They may change the tree:
  // ask need() again.
  // commit: it is for a commit that follows (commit_staged()): its wait counts as that one's, and is in `track`.
  rt::Task<int> admit(Need n, bool commit = false, CommitTrack* track = nullptr);
  bool has_room(const Need& n) const;
  // The same as commit() goes by, without what the others keep to spare. For the
  // OSD's own, which may use the last of the room.
  bool commit_has_room(const Need& n) const;
  // How many of n objects one transaction can remove now, whichever they are: one at least,
  // which goes in if it waits. By the most that commit() can reckon for so many, so nothing is
  // looked up: with plenty of room that is all of them.
  size_t removals_that_fit(size_t n) const;
  // Would there be, if the store were nearly empty?
  bool could_fit(const Need& n) const;
  // Bytes that commit() takes when has_room() says no.
  uint64_t slack() const;
  // What a transaction needs. (Reads the index.)
  // commit: it is for a commit that follows, as in admit(): for commit_staged().
  rt::Task<Need> need(const Txn& txn, bool commit = false, CommitTrack* track = nullptr);
  // One that will be committed later counts from now on, for has_room() and admit(),
  // until this goes: right before its commit(). Null, and it does not count, if its
  // size is not known (need_at_most() of a clone).
  std::shared_ptr<void> announce(Need n);

  // Reads see every committed transaction. Without keep the data cache serves
  // what it has, but stays as it is: nothing goes in, and what is there does
  // not count as used.
  rt::Task<int> read(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out, bool keep = true);
  // A coroutine of its own, so the ghobject_t lives in its frame while the
  // read runs (the read keeps a reference to it).
  rt::Task<int> read(const hobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out, bool keep = true) {
    co_return co_await read(ghobject_t(o), off, len, out, keep);
  }
  // The whole object, for deep scrub: always from the disk, never the data
  // cache, with every allocation it uses checked against the crc32c stored
  // when it was written, whatever StoreOptions::verify_reads says. -EIO if
  // one does not match.
  rt::Task<int> read_verify(const hobject_t& o, ceph::bufferlist* out);
  // Where the object's byte at off is on the device, or -1 (a hole, or no
  // such object). For tests and tools that damage the disk itself.
  int64_t disk_offset(const hobject_t& o, uint64_t off) const;
  // For tests: the next `times` reads of the disk fail (-1: all from now on,
  // 0: none any more), with an error or with bad data. Those for o's data, by
  // its name, until it is removed (what the cache has of it is dropped); or
  // those for pages of the index, where an error that stays is fatal. A read
  // that is repeated counts each time. From the store's thread.
  enum class ReadFault { kBadData, kError };
  void inject_data_error(const ghobject_t& o, ReadFault fault, int64_t times = -1);
  void inject_data_error(const hobject_t& o, ReadFault fault, int64_t times = -1) {
    inject_data_error(ghobject_t(o), fault, times);
  }
  // What needs o's metadata is to fail, until o is removed. For callers that can
  // say so (NvStore): they ask has_mdata_error(), as they would lookup().
  void inject_mdata_error(const ghobject_t& o);
  bool has_mdata_error(const ghobject_t& o) const;
  void inject_index_error(ReadFault fault, int64_t times);
  // For tests: the object's pieces have no checksums by block, as those a store
  // wrote before format 5 (all of an allocation is read to check it).
  void forget_csums(const ghobject_t& o);
  // [off, off + len) of o into *out without I/O, when every piece of it
  // is in the data cache (holes read as zeros; nothing past the end):
  // true. Else false and nothing done: read() it. With
  // StoreOptions::shared_index any thread may call it under
  // share_index(); without, only the store's thread.
  bool read_cached(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out);
  // The same, blocking the calling thread (object-class methods, which are
  // synchronous). Only for objects with no write in flight.
  int read_now(const ghobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out);
  int read_now(const hobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out) {
    return read_now(ghobject_t(o), off, len, out);
  }
  // With StoreOptions::shared_index, a thread other than the store's may
  // call lookup(), use the Onode it returns, and call collection_exists(),
  // collection_bits() and collection_list(), while it holds this lock.
  // Without it the lock is empty: only the store's thread may read.
  std::shared_lock<std::shared_mutex> share_index() const;
  // The calls below that read the index (const) block the thread when they
  // need a page of it that is not in memory. read_index() and with_index()
  // avoid that: they run fn, which makes such calls, as often as it takes to
  // find all it needs in memory, reading what it missed in between. So fn
  // starts afresh each time, and does nothing but read. read_index() is for
  // the store's thread, which runs other tasks meanwhile. with_index() is
  // for the others: it takes share_index() for fn, and not to read pages.
  rt::Task<void> read_index(std::function<void()> fn);
  void with_index(const std::function<void()>& fn) const;
  rt::Task<void> warm(ghobject_t o);  // the object into memory, for lookup()
  rt::Task<void> warm(hobject_t o) { return warm(ghobject_t(o)); }

  // Null: no such object. It says what the object is until the next commit
  // that changes it.
  OnodeRef lookup(const ghobject_t& o) const;
  OnodeRef lookup(const hobject_t& o) const { return lookup(ghobject_t(o)); }
  // An object's omap: one key (its value is added to *value; false: no such
  // key), and the keys from `from` on (after it, if `after`) in order until
  // fn returns false.
  bool omap_get(const Onode& on, std::string_view key, ceph::bufferlist* value) const;
  void omap_scan(const Onode& on, std::string_view from, bool after,
                 const std::function<bool(std::string_view, std::string_view)>& fn) const;
  std::map<std::string, ceph::bufferlist> omap_all(const Onode& on) const;
  // Objects with no shard and no generation in [begin, end), in hobject_t
  // sort order, at most max. *next is the first object not returned, or end
  // when the range is exhausted.
  std::vector<hobject_t> list_range(const hobject_t& begin, const hobject_t& end,
                                    uint32_t max, hobject_t* next) const;
  // The same, without blocking.
  rt::Task<std::vector<hobject_t>> list(hobject_t begin, hobject_t end, uint32_t max, hobject_t* next);

  // Collections.
  std::vector<coll_t> list_collections() const;
  // Has every object a collection? (Not in a store made before they were kept.)
  bool keeps_collections() const;
  bool collection_exists(const coll_t& c) const;
  int collection_bits(const coll_t& c) const;  // or -ENOENT
  // Objects of collection c in [start, end), in ghobject_t order, at most
  // max. *next is the first object of c not returned, or the max object
  // when there is none. 0, or -ENOENT for no such collection.
  int collection_list(const coll_t& c, const ghobject_t& start, const ghobject_t& end, uint32_t max,
                      std::vector<ghobject_t>* out, ghobject_t* next) const;

  // Checks the index: its pages, every extent inside the data region and
  // within its allocation, an object's extents apart, allocations shared
  // only whole (clones) and as counted, none overlapping, no block in use
  // for nothing, and (stores that keep collections) every object in a
  // collection. deep also reads every allocation and
  // checks its crc32c. The copies of the superblock must all be the same (and
  // those of the shard table, which shard 0 checks). repair writes the bad
  // copies again and removes objects in no collection (unless keep_strays:
  // nvosd-osd has its maps in one); data that
  // fails its crc is left to Ceph's scrub, which repairs it from a copy.
  struct FsckReport {
    uint64_t objects = 0, extents = 0, blocks = 0, bytes_read = 0;
    uint64_t errors = 0;     // everything found, below included
    uint64_t crc_errors = 0, orphans = 0, repaired = 0;
    uint64_t copies = 0;      // of the superblock, the first included (1: an older store)
    uint64_t bad_copies = 0;  // of the superblock and the shard table
    uint64_t lone_pages = 0;  // of the index, with one child: older builds made them (#182)
    std::vector<std::string> problems;  // the first few, described
  };
  rt::Task<FsckReport> fsck(bool deep, bool repair = false, bool keep_strays = false);
  rt::Task<void> checkpoint();
  // Refuses new commits, waits for those running, checkpoints, and closes the
  // device.
  rt::Task<void> close();
  StoreStats stats() const;
  // Why the store takes no commits any more (they return -EIO). Empty: it does.
  const std::string& failure() const;
  // Reads one block of the disk, which no cache has: does it answer?
  rt::Task<bool> probe();
  // The largest Txn::record_bound() that commit() takes for sure; for more it
  // may return -E2BIG.
  uint64_t max_record() const;
  // How full the store is, 0..1: the share of the data region that data and
  // index take (cheap: for every write).
  double used_ratio() const;
  // For commit_staged(): one at a time in a store.
  rt::Mutex& staged_turn();
  // Locks it. The wait counts as a commit's for its turn.
  rt::Task<void> take_staged_turn(CommitTrack* track);
  // read_index(), and a wait for free space that is over when wait() returns: counted as a commit's.
  rt::Task<void> read_for_commit(std::function<void()> fn, CommitTrack* track);
  rt::Task<bool> space_for_commit(std::function<rt::Task<bool>()> wait, CommitTrack* track);
  // The bytes, about, that the commit_staged() calls under way have still to write, 0
  // without one. Others leave them free. Not in fullness(): it is soon over. Of those in line
  // for their turn: what each adds in the end, and once what the largest takes meanwhile.
  uint64_t staged_left() const;
  // Some of those do not know yet how much of what is there they have to write again: they read
  // it. Then: about what that takes at most, for all of them. Else 0. By the index, its pages and
  // what is in memory of it: they write no other entries, and no two of them the same. (About:
  // a page has what its keys begin with only once, and the count of a log has it in each.)
  uint64_t staged_unknown() const;
  // A PG log has written, all of it or a part before it was refused or given up. What it wrote
  // counts twice in fullness(), the old pages and the new, until a checkpoint has taken it in:
  // log_settles() until then. That checkpoint starts at once, so this ends soon. (Not on a store
  // half empty at most: there it refuses nobody.) StagedLeft calls it as it goes to 0.
  void log_wrote();
  bool log_settles() const;
  // One's part of that; given back when this goes.
  class StagedLeft {
   public:
    explicit StagedLeft(Store& s) : s_(s) {}
    ~StagedLeft() {
      unknown(false);
      set(0);
    }
    // peak: so much more, which those with one take one after the other.
    StagedLeft(const StagedLeft&) = delete;
    void set(uint64_t bytes, uint64_t peak = 0);
    void unknown(bool yes);  // see staged_unknown()

   private:
    Store& s_;
    uint64_t bytes_ = 0, peak_ = 0;
    bool unknown_ = false;
  };
  // How full it is for new data, 0..1: also what the index's next pages and the
  // commits that cannot be refused need, and without what checkpoints will free.
  // At 1 nothing but small transactions and deletes goes in. As cheap.
  double fullness() const;
  uint64_t data_size() const;  // bytes of the data region
  // Changes StoreOptions::cache_bytes and index_memory.
  void set_memory(uint64_t data_cache, uint64_t index);

  struct Impl;

 private:
  explicit Store(std::shared_ptr<Impl> impl);
  std::shared_ptr<Impl> impl_;  // its background tasks hold it too
};

}  // namespace nvosd::store
