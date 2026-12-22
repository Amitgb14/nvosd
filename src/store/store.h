// The object store, v0 (M1): one shard, single core.
//
// Device layout (4 KiB blocks):
//   superblock | checkpoint slot A | checkpoint slot B | log ring | data
//
// - Data is never overwritten in place: every write goes to fresh blocks
//   (copy-on-write); blocks freed by an overwrite or delete are reused only
//   after a checkpoint has passed the record that freed them.
// - Every transaction is one log record (metadata only, with a crc32c of
//   each data extent). The record and its data are written in parallel;
//   the transaction is acknowledged when both are durable and every
//   earlier record is durable too (acks in log order).
// - The index (objects -> extents, xattrs, sizes) is in memory. At mount it
//   is rebuilt from the newest valid checkpoint plus the log; replay stops
//   at the first record that is torn or whose data checksum does not match.
// - Durability: kPlp and kLab issue no flushes (power-loss-protected NVMe,
//   or a lab machine where losing the newest writes on power loss is
//   acceptable); kFlush (volatile write cache) makes commits durable with
//   a group fdatasync: one flush covers every commit written before it.
//
// Later (design doc): B-tree instead of the in-memory index, one shard per
// core, small writes inside the log record, per-4K checksums on reads.
#pragma once

#include <algorithm>
#include <functional>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/hobject.h"
#include "include/buffer.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::store {

enum class Durability { kPlp, kLab, kFlush };

struct StoreOptions {
  Durability durability = Durability::kLab;
  uint64_t log_size = 1ull << 30;        // bytes; 0 = 1/8 of the device
  // Bytes per checkpoint slot (two per shard), fixed at mkfs. The whole
  // index must fit one, so this limits how much the store can index: past
  // it, commits get -ENOSPC. 0: from the device's size (1/64 of it, enough
  // for data written in 4 KiB pieces throughout; at most 2 GiB per shard).
  uint64_t ckpt_slot_size = 0;
  double ckpt_at = 0.5;                  // checkpoint when the log is this full
  // Writes up to this size go in their log record (one I/O per commit)
  // and move to the data region at the next checkpoint. Off by default:
  // under load (3 OSDs, size 3, 4K random writes at QD128) it cost ~10%
  // (31.5k vs 35.0k IOPS): a 4K write takes 8K of log instead of 4K, so
  // checkpoints come twice as often, and each copies the data again.
  uint64_t inline_max = 0;
  // A checkpoint encodes, checksums and writes the index in slices of about
  // this many bytes, with commits running in between.
  uint64_t ckpt_slice = 64 << 10;
  uint64_t ckpt_slice_us = 15;  // ...or after about this much work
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
};

// A piece of an object's data: len bytes at byte skip of an allocation
// (alloc_blocks 4 KiB blocks at disk offset alloc). Overwrites split pieces;
// an allocation is freed when no piece references it.
struct Extent {
  uint64_t alloc = 0;
  uint32_t alloc_blocks = 0;
  uint32_t skip = 0;
  uint32_t len = 0;
  uint32_t crc = 0;  // crc32c of the whole allocation as written
};

struct Onode {
  uint64_t size = 0;
  uint64_t version = 0;
  std::map<uint64_t, Extent> extents;  // logical offset -> piece
  std::map<std::string, ceph::bufferlist, std::less<>> xattrs;
  std::map<std::string, ceph::bufferlist, std::less<>> omap;
  ceph::bufferlist omap_header;
};

// One atomic change. The OSD builds one per client MOSDOp.
class Txn {
 public:
  // Called once the transaction is in the index (what lookups and the
  // next transactions see), before it is on disk: commit() returns later.
  std::function<void()> on_applied;

  void touch(const hobject_t& o) { ops_.emplace_back(kTouch, o); }
  void write(const hobject_t& o, uint64_t off, ceph::bufferlist data) {
    Op op(kWrite, o);
    op.off = off;
    op.data = std::move(data);
    ops_.push_back(std::move(op));
  }
  void truncate(const hobject_t& o, uint64_t size) {
    Op op(kTruncate, o);
    op.off = size;
    ops_.push_back(std::move(op));
  }
  void remove(const hobject_t& o) { ops_.emplace_back(kRemove, o); }
  void setattr(const hobject_t& o, std::string name, ceph::bufferlist v) {
    Op op(kSetAttr, o);
    op.name = std::move(name);
    op.data = std::move(v);
    ops_.push_back(std::move(op));
  }
  void rmattr(const hobject_t& o, std::string name) {
    Op op(kRmAttr, o);
    op.name = std::move(name);
    ops_.push_back(std::move(op));
  }
  void rmattrs(const hobject_t& o) { ops_.emplace_back(kRmAttrs, o); }
  void set_version(const hobject_t& o, uint64_t v) {
    Op op(kVersion, o);
    op.off = v;
    ops_.push_back(std::move(op));
  }
  void omap_setkeys(const hobject_t& o, std::map<std::string, ceph::bufferlist> kv) {
    Op op(kOmapSet, o);
    op.kv = std::move(kv);
    ops_.push_back(std::move(op));
  }
  void omap_rmkeys(const hobject_t& o, std::vector<std::string> keys) {
    Op op(kOmapRm, o);
    for (auto& k : keys) op.kv.emplace(std::move(k), ceph::bufferlist());
    ops_.push_back(std::move(op));
  }
  // Removes keys in [first, last).
  void omap_rmkeyrange(const hobject_t& o, std::string first, std::string last) {
    Op op(kOmapRmRange, o);
    op.name = std::move(first);
    op.name2 = std::move(last);
    ops_.push_back(std::move(op));
  }
  void omap_clear(const hobject_t& o) { ops_.emplace_back(kOmapClear, o); }
  // dst becomes a copy of src as it was before this transaction (data
  // shared, not copied): size, version, data, xattrs, omap.
  void clone(const hobject_t& src, const hobject_t& dst) {
    Op op(kClone, src);
    op.oid2 = dst;
    ops_.push_back(std::move(op));
  }
  void omap_setheader(const hobject_t& o, ceph::bufferlist h) {
    Op op(kOmapHeader, o);
    op.data = std::move(h);
    ops_.push_back(std::move(op));
  }
  bool empty() const { return ops_.empty(); }
  size_t size() const { return ops_.size(); }

 private:
  friend class Store;
  enum Kind : uint8_t {
    kTouch = 1, kWrite, kTruncate, kRemove, kSetAttr, kRmAttr, kVersion,
    kRmAttrs, kOmapSet, kOmapRm, kOmapRmRange, kOmapClear, kOmapHeader, kClone,
  };
  struct Op {
    Op(Kind k, const hobject_t& o) : kind(k), oid(o) {}
    Kind kind;
    hobject_t oid;
    hobject_t oid2;  // kClone: the destination
    uint64_t off = 0;
    ceph::bufferlist data;
    std::string name, name2;
    std::map<std::string, ceph::bufferlist> kv;  // omap keys (values unused for kOmapRm)
  };
  std::vector<Op> ops_;
};

// Commit CPU before the I/O (debugging): ns sums over n commits.
struct CommitProf {
  uint64_t n = 0, ops_ns = 0, rec_ns = 0, apply_ns = 0;
};
extern thread_local CommitProf g_commit_prof;

struct StoreStats {
  uint64_t objects = 0;
  uint64_t data_bytes_total = 0;
  uint64_t data_bytes_used = 0;
  // The index as a checkpoint holds it (never less than its real size), and
  // the most a checkpoint slot takes.
  uint64_t index_bytes = 0, index_bytes_max = 0;
  uint64_t small_chunks = 0, large_chunks = 0, free_chunks = 0;  // 4 MiB allocation areas
  uint64_t alloc_full_scans = 0;  // searches of all free space that found no run long enough
  uint64_t read_buf_allocs = 0;   // large read buffers allocated (not reused)
  uint64_t cache_hits = 0, cache_misses = 0;  // read pieces served from memory, or from disk
  uint64_t cache_bytes = 0;                   // data held in the cache
  uint64_t log_used = 0, log_size = 0;
  uint64_t next_lsn = 0, durable_lsn = 0;
  uint64_t checkpoints = 0;
  uint64_t ckpt_retakes = 0;  // snapshots taken again, in one go, to fit the slot
  uint64_t last_ckpt_bytes = 0, last_ckpt_us = 0;  // size, start to done
  uint64_t replayed_records = 0;
  uint64_t flushes = 0;
  uint64_t split_writes = 0;  // writes put in pieces: no free run was long enough
  uint64_t log_waits = 0, log_wait_us = 0;  // commits that waited for log space, and how long

  double index_ratio() const {
    return index_bytes_max ? double(index_bytes) / double(index_bytes_max) : 0;
  }
  // As Store::used_ratio().
  double used_ratio() const {
    double data = data_bytes_total ? double(data_bytes_used) / double(data_bytes_total) : 0;
    return std::min(1.0, std::max(data, index_ratio()));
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
  // Mount one shard: load its checkpoint, replay its log. Shards are
  // independent stores; each is used from one thread. *err explains failures.
  static rt::Task<std::unique_ptr<Store>> open(const std::string& path, StoreOptions opts,
                                               std::string* err, unsigned shard = 0);
  ~Store();

  // Apply and make durable. Returns 0 or -errno (-ENOSPC, -EIO). -ENOSPC
  // (no data blocks, or no room in the index) leaves the store as it was.
  rt::Task<int> commit(Txn txn);

  // Reads see every committed transaction.
  rt::Task<int> read(const hobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out);
  // The whole object, for deep scrub: always from the disk, never the data
  // cache, with every allocation it uses checked against the crc32c stored
  // when it was written. -EIO if one does not match. (read() only attaches
  // the stored crc to the buffers: their crc32c() then says what was
  // written, not what the disk returned.)
  rt::Task<int> read_verify(const hobject_t& o, ceph::bufferlist* out);
  // Where the object's byte at off is on the device, or -1 (a hole, or no
  // such object). For tests and tools that damage the disk itself.
  int64_t disk_offset(const hobject_t& o, uint64_t off) const;
  // The same as read(), blocking the calling thread (object-class methods, which are
  // synchronous). Only for objects with no write in flight.
  int read_now(const hobject_t& o, uint64_t off, uint64_t len, ceph::bufferlist* out);
  const Onode* lookup(const hobject_t& o) const;
  // Objects in [begin, end) in hobject_t sort order, at most max. *next is
  // the first object not returned, or end when the range is exhausted.
  std::vector<hobject_t> list_range(const hobject_t& begin, const hobject_t& end,
                                    uint32_t max, hobject_t* next) const;

  rt::Task<void> checkpoint();
  rt::Task<void> close();  // checkpoint, wait for I/O, close the device
  StoreStats stats() const;
  // How full the store is, 0..1: the allocated share of the data region or
  // the index's share of its checkpoint slot, whichever is more (cheap: for
  // every write).
  double used_ratio() const;

  struct Impl;

 private:
  explicit Store(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace nvosd::store
