# nvstore: nvosd's store as a Ceph ObjectStore backend

Status: steps 1 to 7 done, with gaps (see "Order of work").
Written 2026-12-21 against nvosd main 1a43bd2 and Ceph v21.2.0
(`third_party/ceph`).

Decided on 2026-12-23 (#17): production runs on `nvosd-osd`, see "The path to
production" in `docs/DESIGN.md`. The comparison below is from before that.

## Goal

Run nvosd's store under Ceph's own `ceph-osd`, as a third backend beside
BlueStore and MemStore (`osd objectstore = nvstore`), so that an OSD on it
has every feature `ceph-osd` has: erasure coding, PG split and merge,
snapshots and SnapMapper, Ceph's scrubber, mClock, recovery and backfill
reservations, cache tiering, the admin socket and `ceph-objectstore-tool`.

nvosd's own daemon (`nvosd-osd`) stays as it is. The two share the store
code; they are different ways to run it.

## Why a backend, and not more nvosd-osd

Three ways were weighed:

| Way | Features | Speed kept | Size |
|---|---|---|---|
| **A. Store backend for classic `ceph-osd`** (this note) | All of `ceph-osd`'s | The store's (see below); not the OSD layer's | An adapter and store changes |
| B. Store under crimson-osd (`FuturizedStore`) | Crimson's, which are fewer than classic's | More: crimson is one thread per core, as nvosd is | The store must move from our reactor to Seastar |
| C. Add the missing features to `nvosd-osd` | Each one written again | All | Erasure coding, split/merge, reservations, tiering...: most of the ~47,000 lines of Ceph's OSD code that nvosd replaces |

A is the only way to "every feature" in a bounded amount of work, because
the features live in the OSD layer and `ceph-osd` already has them. B is
worth a second look once crimson reaches feature parity; most of the store
work below (collections, object names, the new operations) would carry
over to it.

## What speed to expect

Where nvosd's wins come from decides what A keeps. Not measured yet;
these are the hypotheses the first benchmark (step 5) must test.

(BlueStore most likely ran with its settings for hard disks in LLMCACHE.md: #204.)

| Win of `nvosd-osd` over BlueStore (LLMCACHE.md) | Mostly from | Kept by A? |
|---|---|---|
| Large first reads (1.1–2× BlueStore) | the store's read path: few, large, direct reads | probably |
| Repeat reads, and 92 ms vs 142 ms repeat hits at 16k tokens | the store's data cache | probably |
| Large puts at size 1 | the allocator and one log record per transaction | probably, in part |
| 4 KiB reads at a third of the CPU, 1.4–1.6× the IOPS | the OSD layer: no op queue, no thread handoffs, our msgr2 | mostly not |
| Low write latency at queue depth 1 | both | in part |

So A should keep most of what matters for the KV cache (large objects)
and lose most of what matters for small random I/O. If the store's part
turns out small, A is still the way to every feature, but not a reason
to choose nvstore over BlueStore.

## How Ceph loads a store

There is no runtime plugin: `ObjectStore::create()` in
`src/os/ObjectStore.cc` is a fixed list of names (`memstore`, `bluestore`).
nvstore is therefore a patch to Ceph:

- `src/os/nvstore/` in the Ceph tree: the adapter, and nvosd's store
  sources (`store.cc`, `ceph_txn.cc`, `rt/`), copied or pulled in as a
  submodule;
- one line in `ObjectStore::create()` under `#ifdef WITH_NVSTORE`;
- a CMake option `WITH_NVSTORE` (default off), linking liburing or libaio
  as nvosd does;
- ceph-volume: an `nvstore` objectstore class beside
  `ceph_volume/objectstore/{lvm,raw}.py`, so `ceph-volume raw prepare
  --objectstore nvstore` works; cephadm passes the option through.

We keep the patch in this repository (`ceph-patches/`) and rebase it on
each Ceph release we support, until it is upstream, if ever.

## Ceph's store interface, function by function

`ObjectStore.h` has about 80 virtual functions; 43 must be implemented,
the rest have defaults. "Have" means nvosd's store does it today; "Change"
and "New" are work.

### Lifecycle and device

| Function | State | Work |
|---|---|---|
| `mkfs`, `mount`, `umount` | Have (`Store::mkfs`, `Store::open`, `close`) per shard | Mount all shards; start their reactor threads |
| `mount_readonly`, `umount_readonly` | New | Open without replaying into new log space; for `ceph-objectstore-tool` |
| `test_mount_in_use` | Have (a write lock on each shard's first byte) | Expose |
| `fsck`, `repair`, `quick_fix` | New | fsck: walk the index, check every extent is allocated once and every allocated block is referenced; deep fsck also reads data and checks its crc32c. Repair: free leaked blocks |
| `get_type`, `get_fsid`, `set_fsid` | Superblock has no fsid | Add the OSD fsid to the superblock |
| `write_meta`, `read_meta` | New | A small key/value area in the superblock region (BlueStore uses its label) |
| `statfs`, `pool_statfs` | Store has totals (`StoreStats`) | Sum over shards; per-pool usage counted in the index |
| `get_devices`, `is_rotational`, `get_default_device_class`, `get_numa_node`, `collect_metadata` | New | Report the NVMe device; class `ssd` (or `nvme`) |
| `mkjournal`, `needs_journal`, `wants_journal`, `allows_journal` | n/a | 0 / false, as BlueStore |
| `validate_hobject_key`, `get_max_attr_name_length` | New | Limits of the log record format |
| `estimate_objects_overhead` | New | Index bytes per object |
| `get_min_alloc_size` | 4 KiB | Expose |
| `has_builtin_csum` | **false** for now | See "Checksums" |
| `get_cur_stats`, `get_perf_counters`, `refresh_perf_counters` | `StoreStats` | Map to a Ceph `PerfCounters` |
| `flush`, `flush_commit` | New | Wait for, or call back after, every commit queued so far |
| `set_cache_shards`, `flush_cache`, `dump_cache_stats` | Data cache exists | Map onto it |
| `compact`, `snapshot` | Defaults | |
| `inject_data_error`, `inject_mdata_error` | Done | As in BlueStore: only with `bluestore_debug_inject_read_err`, until the object is removed; not yet tried in a Ceph build |

### Collections

| Function | State | Work |
|---|---|---|
| `create_new_collection`, `open_collection` | **None**: the store has no collections; nvosd-osd ignores `OP_MKCOLL` | New: a collection table, saved in the checkpoint and logged |
| `list_collections`, `collection_exists` | New | From the table |
| `collection_bits` | New | From the table (`OP_COLL_SET_BITS`) |
| `collection_empty`, `collection_list` | `list_range` over hobject order | Range scan of the collection's hash range, by `ghobject_t` order |
| `collection_list_legacy` | New | Same, in the old nibblewise order (only for old OSDs; may return -EOPNOTSUPP if Ceph allows) |
| `set_collection_commit_queue` | New | Deliver the collection's commit callbacks to that queue |
| `set_collection_opts` | New | Accept and ignore, as BlueStore mostly does |

### Objects

| Function | State | Work |
|---|---|---|
| `exists`, `stat` | Have (`lookup`) | Keyed by `ghobject_t` |
| `read`, `readv` | Have (`read`, coroutine) | Called from Ceph's threads: see "Threads" |
| `fiemap` | New | From the extent map |
| `getattr`, `getattrs` | Have (in the onode) | |
| `omap_get`, `omap_get_header`, `omap_get_values`, `omap_check_keys`, `omap_iterate` | Omap is a sorted map in the onode | Expose; `omap_iterate` with lower/upper-bound seek |
| `dump_onode` | New | Debug output |

### Transactions

`queue_transactions(ch, tls, op, handle)` is the write path. Ceph's
transaction is already decoded by `ceph_txn.cc` into our `Txn`. What it
does not take today:

| Ceph op | State | Work |
|---|---|---|
| `OP_TOUCH`, `CREATE`, `WRITE`, `ZERO`, `TRUNCATE`, `REMOVE`, `SETATTR(S)`, `RMATTR(S)`, `CLONE`, `OMAP_*`, `SETALLOCHINT`, `COLL_HINT` | Have | |
| `OP_MKCOLL`, `OP_RMCOLL`, `OP_COLL_SET_BITS` | Ignored | Real: collection table |
| `OP_CLONERANGE2` (`OP_CLONERANGE`) | **New** | Share the source's extents for the range (extents are already reference-counted per allocation, so no data copy) |
| `OP_COLL_MOVE_RENAME` | **New** | Move an onode to a new name and collection (temp object → PG, recovery) |
| `OP_TRY_RENAME` | **New** | Same within a collection, no error if absent (erasure coding's rollback objects) |
| `OP_SPLIT_COLLECTION2` | **New** | Metadata only: see "Split and merge" |
| `OP_MERGE_COLLECTION` | **New** | Metadata only on one shard; a copy across shards |
| `OP_COLL_ADD`, `OP_COLL_REMOVE`, `OP_COLL_MOVE`, `OP_COLL_(SET\|RM)ATTR(S)`, `OP_COLL_RENAME`, `OP_SPLIT_COLLECTION` | Old ops, not sent by today's OSD | Refuse, as BlueStore does (it returns -EOPNOTSUPP for the collection attributes and aborts on the rest) |

Callbacks: Ceph attaches `on_applied`, `on_commit` and
`on_applied_sync` contexts to each transaction (`register_on_*`). `on_commit` goes to the
collection's commit queue (or a finisher) once the record is durable;
`on_applied_sync` runs when the change is in the index, which is our
`Txn::on_applied`.

## Object names

The store keys objects by `hobject_t`. Ceph's interface uses `ghobject_t`:
an `hobject_t` plus a shard id (erasure coding) and a generation (EC
rollback). Replicated pools use `NO_SHARD` and `NO_GEN`.

- Key the index by `ghobject_t`, compared as Ceph compares it, so a
  collection's objects stay one contiguous range.
- The log record and checkpoint encode the shard and generation (two
  small fields; a format change, see "On disk").
- Temporary objects (pool `-2 - pool`) and the PG meta object live in
  their PG's collection, as in BlueStore.

## Threads

`ceph-osd` calls the store from many threads at once: its op shard
workers (by default 8 shards on SSD), recovery, scrub and the finisher.
nvosd's store is single-threaded per shard: each shard is owned by one
reactor thread, with no locks.

- Each store shard keeps its own reactor thread (pinned, polling or
  epoll, as in nvosd-osd).
- **Collection → shard** is fixed when the collection is created, saved
  in the collection table, and inherited by split children (see below).
- **Writes**: `queue_transactions` decodes the transaction on the
  caller's thread (as BlueStore does), then hands the `Txn` to the
  shard's reactor (`Reactor::run`, which other threads may already call)
  and returns. Durability callbacks come back through the collection's
  commit queue.
- **Reads** are synchronous in Ceph's interface: the caller posts the
  read to the shard's reactor and blocks on a completion. BlueStore's
  readers block on I/O as well; the added cost is one handoff each way.
- **Metadata reads** (`stat`, `getattr`, omap) would pay that handoff for
  a memory lookup. First version: the same post-and-wait. If the
  handoff shows in profiles, let other threads read the index under a
  per-shard reader lock, or publish onodes with RCU.
- Ordering: Ceph requires that transactions on one collection apply in
  the order queued. One collection is on one shard, and a reactor runs
  its queue in order, so this holds.

- **Slow ops**: `ceph-osd` hands `queue_transactions` its tracked op, and the
  store adds its part as events (`src/nvstore/op_events.h`): `nvstore: queued`,
  what the commit waited for and how long (`log_wait`, `space_wait`,
  `memory_wait`, `turn_wait`, `index_miss`: DESIGN, "The slowest writes"),
  `clone`, `ckpt_running`, `applied`, `written` (how long before
  `durable`) and `durable`. `ceph tell osd.N
  dump_historic_ops` and the like, and `ceph daemon osd.N ...`, are
  `ceph-osd`'s own and show them. A wait is said once it is over: of a write
  that hangs in the store, `dump_ops_in_flight` shows `nvstore: queued` last,
  and not what it waits for (nvosd-osd does show it). With
  `osd_enable_op_tracker` off the store records nothing.

This handoff is where A loses nvosd-osd's small-I/O advantage: Ceph's own
op queue plus a cross-thread hop to the store. Measure it in step 5.

## Shards and placement

nvosd's device is formatted as N equal regions, one store per core
(`Store::mkfs(..., shards)`). nvosd-osd places a PG by
`(ps ^ pool * 0x9e3779b1) % N`, which moves PGs between cores when
pg_num changes; that is one reason nvosd-osd has no PG split.

For nvstore:

- Place a new collection on the shard with the most free space (ties: by
  hash), and record it. Do not derive it from the PG id.
- Equal fixed regions fill unevenly. First version: report the fullest
  shard's use as the OSD's use (so Ceph's full ratios act early), and
  warn in `ceph health` when shards differ by more than 10%.
- Later: let a shard borrow free allocation areas (4 MiB chunks) from
  another, or give the store one shared allocator with per-shard
  reservations.

## Split and merge

Objects sort by pool, then by the bit-reversed hash, so a PG and all its
children cover contiguous key ranges.

- **Split** (`OP_SPLIT_COLLECTION2`): add the child collection to the
  table, on the parent's shard, with the new bits. No object moves: the
  child's objects are already a sub-range of the parent's. One log
  record.
- **Merge** (`OP_MERGE_COLLECTION`): if source and target are on the same
  shard, a table change. If not, copy the source's objects to the
  target's shard (read, write, delete), which costs a full copy of that
  PG. To make it rare: place a split child on its parent's shard (above),
  so a merge of two former siblings needs no copy.

## Checksums

BlueStore checks a crc32c per 4 KiB block (by default) on every read, and
says so with `has_builtin_csum() == true`, which lets PrimaryLogPG skip its
own data digest. nvosd's store keeps a crc32c per 4 KiB block too, and
checks it at log replay and on every read from the disk
(`nvstore_verify_reads`, on by default). A bad read is repeated up to three
times, then it is `-EIO`: Ceph reads another replica and repairs.

- `has_builtin_csum()` is still `false`: Ceph keeps its own data digests,
  so nothing is lost but some CPU.

## Memory

The index is a B+tree on the disk with bounded caches (DESIGN.md, "The
index as built"): onodes, extent maps and omap are read as needed, so an
object's omap, or all of them, can be larger than memory. (Up to store format
6 the whole index was in memory, about 1,350 bytes per object and 350 per
omap key, which made nvstore a store for data pools only.)

Each second the adapter sets every shard's data cache and index memory from
`osd_memory_target`: what the rest of the OSD leaves, two fifths of it for the
index. `nvstore_cache_size` fixes the data cache; 0, the default, does not.
The shards' counters (`index_memory`, `index_changes`, `index_misses`,
`memory_waits` and others) are in the output of the OSD's admin command
`dump_objectstore_kv_stats` (`ceph daemon osd.N dump_objectstore_kv_stats`).

## On disk

New fields: the OSD fsid and meta area in the superblock, the collection
table, `ghobject_t` shard and generation in records, and later per-4 KiB
checksums. The collection table and object names (step 1) came without a
reformat: a record says in its header how it names objects, and the
checkpoint format went from 3 to 4. Later changes should do the same
where they can.

nvosd-osd should move to the same format, so there is one store.

## Tests

1. **Ceph's store tests**: `ceph_test_objectstore`
   (`src/test/objectstore/store_test.cc`), with `"nvstore"` added to the
   store types its test suites are instantiated with. It is the test
   BlueStore must pass: transactions, clone ranges, omap,
   collection split and merge, listing order, attributes, many corner
   cases. Passing it is the bar for step 3.
2. nvosd's own store tests, kept passing.
3. Crash tests: nvosd's store tests already reopen without a close and
   with a torn last write (`tests/store_test.cc`); add the same through
   the adapter, and a process killed mid-load.
4. Ceph's `ceph_test_rados` and the `rados` suites of teuthology on a
   small cluster of nvstore OSDs, with thrashing (OSDs killed, PGs split
   and merged, pools with erasure coding).
5. `ceph-objectstore-tool` export and import of a PG.

## Order of work

Each step ends with something that runs.

1. **Store: collections and names.** Collection table, `ghobject_t` keys,
   rename, clone range, split and merge on one shard. Unit tests in the
   nvosd tree. nvosd-osd keeps working on the new format.
   *Done.* As built: stores made before still open (their records and
   checkpoints are read as before; `tests/data/store-v1.img.xz` is one)
   and accept collection ops on collections they never recorded, so no
   reformat is needed. Collection ops are checked before anything is
   written, so a failed check leaves the store as it was (BlueStore aborts
   the OSD instead). Clones, clone ranges and renames read their source as
   the transaction's earlier ops leave it. A store-only benchmark of 4 KiB
   replicated-style commits showed no measurable change in commit CPU
   (median 5.8 vs 5.5 µs before I/O over 5 runs each, ranges overlapping)
   or in wall time. nvosd-osd was not run on a cluster with it.
2. **Adapter, single shard.** `src/os/nvstore/` in a Ceph build: mount,
   transactions, reads, listing, omap, callbacks, statfs, meta.
   `ceph_test_objectstore` runs; fix until most of it passes.
   *Done.* `src/nvstore/` here, built into Ceph by
   `ceph-patches/0001-os-add-nvstore-backend.patch` (against v21.2.0) and
   `scripts/build-ceph-nvstore.sh`. Ceph's threads hand each call to the
   shard's reactor and wait for it; `queue_transactions` returns once the
   transaction is applied and readable, and its commit callbacks go to
   the collection's commit queue. Meta (fsid, type, whoami) are files in
   the OSD directory, as BlueStore's; the store is `<dir>/block`. The
   first run passed 73 of 77 tests; the rest found store bugs, now fixed
   with tests here (a read right after a commit saw zeros until the data
   I/O finished; a rename onto an object removed earlier in the same
   transaction; `collection_list`'s `next` at the end bound).
3. **All of `ceph_test_objectstore` passes**, then several shards, with
   the threading above.
   *Done.* 79 of 80 pass with one shard and with four (the one skipped is
   BlueFS's own), including two synthetic runs added for nvstore (50,000
   random ops each, fsck after) and a PG merge across shards checked
   before and after a remount. **But several shards do not work in a
   cluster**: the OSD writes SnapMapper's object, in the meta collection,
   inside PG transactions, so with snapshots a transaction needs two
   shards at once, and the store cannot commit across shards atomically.
   One shard is the default; `mkfs` refuses more unless
   `nvstore_experimental_shards` is set. Several shards need either
   cross-shard commits or SnapMapper's keys kept per PG.
4. **A cluster.** ceph-volume and cephadm support; a 3-OSD cluster from
   our image; RBD, RADOS, an EC pool, a pg_num change up and down.
   `ceph_test_rados` with thrashing.
   *Done on a small cluster, not with cephadm.* `scripts/nvstore-cluster.sh`
   makes one monitor, one manager and two OSDs on 127.0.0.1 (nvstore,
   BlueStore or nvosd-osd); `scripts/nvstore-cluster-check.sh` checks it.
   On nvstore all pass: RADOS objects with data, xattrs and omap; an RBD
   image imported and exported identical, and a snapshot unchanged by
   4 KiB writes; a 2+1 EC pool; pg_num 16 -> 64 -> 8 with every object
   checked; 4,000 `ceph_test_rados` ops with snapshots while OSDs were
   killed with `kill -9` six times, clean after. Two gaps: the monitor
   refuses `allow_ec_overwrites` unless every OSD is BlueStore (a check
   in the monitor, which the patch does not change), so EC pools for RBD
   or CephFS need a monitor change; ceph-volume and cephadm do not know
   nvstore yet.
   With OSD restarts, `ceph_test_rados` then failed in about half the
   runs with stale omap keys. That was a Ceph v21.2.0 bug, on BlueStore
   too: a copy_from that replaces an object marked its omap clean when
   the source had none, so a replica that missed it kept its old keys
   through recovery. `ceph-patches/0002` fixes it; the check `copyfrom`
   reproduces it (fails on both stores without the patch, passes on
   both with it).
5. **Measure.** The KV-cache benchmark and the 4 KiB tests on nvstore,
   BlueStore and nvosd-osd, same host. Decides whether nvstore is worth
   shipping, and whether the read handoff needs a lock-free path.
   *Done for RADOS, on the small cluster* (`scripts/nvstore-bench.sh`;
   two OSDs of 3 GiB on image files on one NVMe drive, pool size 2,
   `rados bench`, 15 s a workload, mean of 2 runs, durability `flush` on
   all three):

   > **Unfair to BlueStore (#204).** The stores were in image files. BlueStore takes a file for a hard disk and ran with its
   > settings for hard disks (one queue, not 8, and small writes twice to the drive), while nvstore, in the same `ceph-osd`,
   > says that it is no hard disk and got those for an SSD. This holds for all tables and times against BlueStore in this
   > step. To be measured again.

   | Workload | BlueStore | nvstore | nvstore, zero-filled image | nvosd-osd || FlashStore, lab build |
   |---|---|---|---|---|---|
   | 4 MiB writes, 16 in flight | 1.57 GB/s | 1.78 | **2.02** | 1.09 | 0.72 |
   | 4 MiB reads, sequential | 4.28 GB/s | 4.41 | **4.67** | 3.90 | 2.64 |
   | 4 MiB reads, random | 7.16 GB/s | 8.38 | **8.65** | 8.27 | 6.19 |
   | 16 MiB writes, 8 in flight | 1.58 GB/s | 1.63 | **1.66** | 1.23 | 0.86 |
   | 16 MiB reads | 2.59 GB/s | 2.64 | 3.16 | **3.20** | 2.24 |
   | 4 KiB writes, 32 in flight | 1,948 IOPS | 3,547 | **4,300** | 3,013 | 875 |
   | 4 KiB reads, random, 32 in flight | 161,839 IOPS | 144,056 | 143,974 | **168,776** | 127,220 |
   | 4 KiB writes, one at a time | 4.66 ms | 11.43 | **2.46** | 6.70 | 2.59 |

   nvstore is ahead of BlueStore on every write and large read, and 11%
   behind on small random reads, where nvosd-osd, with its own OSD
   layer, is ahead of both. The likely cost is the handoff from Ceph's
   threads to the shard's reactor and back (not profiled); a lock-free
   path is the thing to try.
   One-at-a-time writes were slow on image files because XFS converts a
   fallocated block on its first write, inside the next fdatasync; a
   zero-filled image (as a raw device behaves) takes 2.46 ms, against
   BlueStore's 4.66 (BlueStore and nvosd-osd were not measured on filled
   images). nvosd-osd's large writes are slower than both here, with one
   core per OSD. The KV-cache benchmark (vLLM and LMCache, time to first token;
   `LLMCACHE.md`), on one-OSD
   clusters of each: with 4 prompts at once a request takes 143 ms on
   nvstore, 167 on BlueStore and 141 on nvosd-osd; with 8, 141, 160 and
   140; a 16k-token prompt alone 208, 216 and 226 ms. Worth shipping: yes, for data pools, after the gaps below.
   FlashStore, croit's Rust OSD, was added on 2026-12-21: its packages
   only store data through SPDK on a whole NVMe drive, so it was built
   from croit's source (77f3aec) with the `lab` file device and run by
   `OBJECTSTORE=flashstore` (one store shard and core per OSD, zero-filled
   images, `--no-discard`). It is behind on everything but one-at-a-time
   writes, and the KV cache with 4 prompts at once takes 265 ms
   (LLMCACHE.md). That is its lab file device, which runs every read and
   write synchronously on the OSD's core and completes writes after one
   fdatasync per batch, not its production path (SPDK or io_uring on a raw
   drive), which this host cannot run: not a verdict on FlashStore.

   **Measured again on 2026-12-22**, nvstore against BlueStore only, with
   the on-disk index (store format 7) and shared log records, `main` at
   bcc07da. Mean of 3 runs, the lowest and highest in brackets:

   (BlueStore with its settings for hard disks, too: #204.)

   | Workload | BlueStore | nvstore | nvstore / BlueStore |
   |---|---|---|---|
   | 4 MiB writes, 16 in flight | 1.77 GB/s (1.70-1.88) | 1.95 (1.79-2.17) | 1.10, ranges overlap |
   | 4 MiB reads, sequential | 3.95 GB/s (3.84-4.07) | 3.84 (3.53-4.00) | 0.97, ranges overlap |
   | 4 MiB reads, random | 5.50 GB/s (5.31-5.84) | **8.11** (7.53-8.40) | 1.48, partly from memory: see below |
   | 16 MiB writes, 8 in flight | 1.65 GB/s (1.61-1.69) | 1.69 (1.68-1.72) | 1.03, ranges overlap |
   | 16 MiB reads | 2.42 GB/s (2.36-2.53) | **2.83** (2.74-2.93) | 1.17 |
   | 4 KiB writes, 32 in flight | 3,001 IOPS (2,585-3,226) | **4,003** (3,531-4,899) | 1.33 |
   | 4 KiB reads, random, 32 in flight | 145,381 IOPS (143,235-146,753) | 146,593 (146,002-147,598) | 1.01, ranges overlap |

   4 KiB, one at a time (`bench/lat.py`, 6 s each), in µs:

   | Operation | BlueStore avg | nvstore avg | BlueStore p99 | nvstore p99 |
   |---|---|---|---|---|
   | Write, new object | 5,663 (3,863-6,576) | **2,599** (2,317-2,940) | 11,037 | **6,385** |
   | Overwrite | 4,359 (4,219-4,455) | **2,024** (1,962-2,124) | 8,758 | **4,843** |
   | Random read | 94 (94-94) | 89 (89-91) | 141 | 146 |

   nvstore is clearly ahead on small writes and 16 MiB reads. Large writes,
   sequential 4 MiB reads and 4 KiB reads are about level; the 11% it was
   behind on 4 KiB random reads is gone.

   The 1.48 on random 4 MiB reads is not the drive's: part of them came from
   nvstore's data cache, which held more of the small data set than
   BlueStore's. With `nvstore_cache_size` at 32 MiB nvstore read 6.34 and
   5.96 GB/s, about 1.12 times BlueStore's 5.50. In the same runs 16 MiB
   reads (2.95 and 2.89 GB/s) and the latencies of single 4 KiB writes (2.2
   to 2.5 ms, overwrites 2.1 to 2.2) were about as in the tables. Those were
   two runs of 6 s a workload, later and not in turns with BlueStore, whose
   cache was not limited.

   An OSD held 443 MiB of memory at the end on nvstore and 225 on BlueStore,
   both under the same `osd_memory_target`. In one more run of each, looked
   at in detail (434 and 212 MiB), 163 MiB of nvstore's was freed memory not
   yet given back to the system (BlueStore: 19), which nvstore does only
   above the target, and about 83 MiB was its data cache.

   Setup: `scripts/nvstore-bench.sh` with 8 s a workload, on two OSDs of
   3 GiB, pool size 2, flushes on. The same `ceph-osd` binary ran both
   stores. Fresh cluster for each run, in the order nvstore, BlueStore,
   BlueStore, nvstore, nvstore, BlueStore. Unlike `nvstore-cluster.sh` as
   it is: BlueStore's images were zero-filled too, `osd_memory_target` was
   2 GiB, and each OSD had two physical cores of its own (`taskset`), apart
   from the client and the monitor.
   Limits: one host, image files on one consumer NVMe drive without
   power-loss protection, so the write latencies are mostly its flushes. No
   recovery, no nearly full store, and data sets under 1 GiB. The absolute
   numbers are not comparable with the table above, which had no CPU
   pinning and 15 s runs.
6. **Memory and checksums.** Measure the index's memory; decide data
   pools only or an on-disk omap. Per-4 KiB read checksums.
   *Done.* Measured with the store alone: about 1,350 bytes of memory per
   object as the OSD writes them (with its 250-byte `_` attr and 30-byte
   snapset), and about 350 bytes per omap key (38-byte key, 64-byte
   value). A million 4 MiB objects (4 TB) is about 1.3 GiB, fine; RGW
   bucket indexes or CephFS metadata, with millions of omap keys, are
   not. Decision then: **data pools only**, until an
   on-disk omap. *Lifted* by the B+tree of store format 7 (see "Memory");
   RGW and CephFS metadata pools are not tried on it yet. Checksums: every 4 KiB block (store format 5;
   4 bytes per block in the index); with `nvstore_verify_reads` (on by
   default) every block read from disk is checked and a bad one returns
   `-EIO`, which Ceph's OSD handles by reading the object from a replica
   and rewriting it (not yet tried on the cluster). A write from before format 5 has one checksum for all its
   blocks: a read of a part reads and checks them all.
7. **fsck and repair**, `ceph-objectstore-tool` support, upgrade tests
   between nvstore format versions.
   *Done.* `Store::fsck` checks the index (extents inside their
   allocations, blocks used by one piece only or counted as shared,
   the bitmap, every object in a collection); deep
   fsck reads every block in use and checks its checksum; repair removes
   orphan objects and writes damaged copies of the superblock again
   (`docs/DESIGN.md`). The adapter's `fsck()`/`repair()` run it on every
   shard. `ceph-objectstore-tool` works on a stopped OSD (it needed
   `mount_readonly()`): list-pgs, list, fsck, deep fsck, and a PG
   exported, removed and imported back (check `tool`). Upgrades: the
   store has had formats 3 to 8; images of formats 3, 4, 5 and 7 are in
   `tests/data` and open, replay and fsck clean in the unit tests.

Steps 1 to 3 are the bulk of the work. Rough size, to be checked after
step 1: the adapter a few thousand lines, the store changes about a
thousand.

## Risks and open questions

- **Speed**: if most of nvosd's gain is in its OSD layer, nvstore is
  slower than nvosd-osd and may not beat BlueStore by enough. Step 5
  answers this; steps 1–4 are needed before it can be measured.
- **Index size**: the index shares the region with the data and counts as
  used in `statfs`, so Ceph's full ratios stop clients first. Ceph looks only
  every few seconds: clients that fill the last few percent faster than that
  still get a transaction refused, which stops the OSD (Ceph's stores cannot
  refuse a write). Some space is therefore kept for deletes and small
  transactions, so such an OSD starts again, reports itself full and can be
  emptied.
- **No way back** to a build from before format 8 once a newer one has opened
  the store. From format 9 to 8 there is one: `nvosd-store DIR/block to-format-8`
  with the OSD stopped, as the last command (`docs/DESIGN.md`, "The index as built").
- **One shard per OSD in a cluster** (step 3): an OSD uses one core for
  its store; several need cross-shard commits.
- **EC overwrites** are refused by the monitor for any store but
  BlueStore; nvstore now checks every 4 KiB read, so the monitor's check
  could accept it.
- **Uneven shards**: fixed regions per core; a full shard makes the OSD
  full early.
- **Keeping up with Ceph**: an out-of-tree patch against a fast-moving
  interface (`omap_iterate` is recent). Pin to Ceph releases.
- **Licence**: no issue expected: nvosd is LGPL-2.1 or LGPL-3, as Ceph
  (`COPYING`).
- Open: one reactor thread per shard as now, or run shards on Ceph's own
  op shard threads (fewer threads, but Ceph's threads block)?
