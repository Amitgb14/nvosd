# A Ceph OSD for NVMe: design

Status: draft for discussion, 2026-12-16. Working name: **the OSD** (name
to be chosen).

## What was built (as of 2026-12-18)

Milestones M0 to M5 are done except RDMA, and each OSD runs on several
cores. The rest of this doc is the plan as written on 2026-12-16; this
section says where the code follows it and where it differs. Results are
in `bench/results/`.

| Area | Design | Built |
| --- | --- | --- |
| Disk I/O | io_uring with NVMe passthrough, polling | libaio with O_DIRECT, completions on an eventfd, one `io_submit` per reactor pass. io_uring is off on the development host (`kernel.io_uring_disabled = 2`). |
| Threads | One thread per core, PGs hashed to cores | As designed: one reactor thread per core (`--cores`, `--cpus` to pin), PGs hashed to cores, messages passed between cores. A core polls, and sleeps in epoll after 2 ms without work (`--poll-idle-us`; `--poll`: never, `--no-poll`: at once). |
| Store | Copy-on-write extents, redo log and a B-tree per core; small writes inline in the log | Copy-on-write data, one region of the device per core. Metadata-only log records, written in parallel with the data; transactions committed in the same pass of the reactor share one, and small writes next to each other go to the disk in one. The index (objects, xattrs, extents, omap) is a copy-on-write B+tree on the disk, with what changed since the last checkpoint, and caches of its pages and objects, in memory. A background checkpoint writes the pages on the way to what changed; a mount reads the tree's root and replays the log. See "The index as built". Inline small writes exist but are off: under load they cost about 10%. |
| Allocation | Not specified | A bitmap in 4 MiB chunks, each free, small or large: writes of 64 KiB or less go to small chunks, larger ones outside them, so small overwrites do not fragment the space large objects need. Large writes take the smallest free extent that holds them (best fit, from trees of free extents kept in step with the bitmap, which stays the truth), outside small chunks first; a write no single extent fits is split over the longest. Freed blocks are reused after the next checkpoint, and an idle store checkpoints within a second (`idle_ckpt_ms`) so freed space shows up in `ceph df` without new writes. |
| Reads | Not specified | A data cache per core (its size follows `osd_memory_target`; `--cache-mb` fixes it), keyed by disk offset and dropped when blocks are freed: repeat reads need no I/O. Reads return the buffers the disk read into (no copy), from a pool of reused large buffers. A read whose op says that its data will not be needed again (`LIBRADOS_OP_FLAG_FADVISE_DONTNEED` or `NOCACHE`, without `WILLNEED`) is served from the cache but leaves it as it is (`osd/cache_hint.h`; BlueStore does not keep such data either, but counts what was there as used). `rbd export` and the copies of librbd do so. The README says how a loader sets it, and which of librbd's reads lose it ("Loading an LLM model faster"). Reads by class methods do not use the data cache, with a hint or without. A replica serves no client's reads (an op for a PG whose primary is another OSD is dropped), so no hint gets to one. NvStore ignores the hints, in `read_cached()` too. |
| Checksums | crc32c per 4K block, checked on every read | crc32c per data extent in the log record, checked at replay, and handed to the messenger with whole-extent reads so frames need no second pass. Checked on every read from the disk, 4K block by block; a bad read is repeated, then the object is repaired from a replica (see "The store"). Deep scrub reads every copy from the disk, checks it against these checksums and compares the replicas. |
| Durability | PLP NVMe only, no flush | Three modes: PLP and lab (no flushes), flush (group `fdatasync`). |
| Full device | Reserves for peering and deletes | The OSD reports its fullest core's region to the cluster, and drops client writes (not deletes that write nothing else) past `osd_failsafe_full_ratio`, as classic OSDs do; those the client would not send again get ENOSPC. The same happens to a write that its store, or a replica's, has no room for, before the PG log has it. See "Full OSDs". It reports nearfull, backfillfull and full to the monitors (`MOSDFull`), so `ceph health` shows OSD_NEARFULL/OSD_FULL and pools are flagged full as with classic OSDs. The index takes its space from the same region as the data and counts as used, with what its next checkpoint needs. |
| Network | msgr2 on io_uring sockets | Own msgr2 server on the reactor using Ceph's frame code. A reply goes to a client at once if that connection has no other op under way (nor one that is received and not read). Else what one round of ready tasks sends it goes in one write, or what was sent so far once the first of it has waited 200 µs (`ReactorOptions::defer_us`; not within one task, such as the ops that one connection sent together). What a core hands to another in a round goes in one batch, or after 20 µs (`batch_us`: the batch has many clients' work, and is cheaper to send than a socket write); the only op that a connection has under way goes to its PG's core at once, and so does its reply on the way back; what goes to another OSD is written at once, so that it works while we go on; between OSDs, sessions that survive a connection reset (see "Connections between OSDs"); monitor traffic on Ceph's `MonClient` and `AsyncMessenger`. |
| Replication | Primary-copy, replicas sent first | As designed: one `MOSDRepOp`, built once, sent to both replicas before the local commit (written to their sockets, not left for the end of the reactor's round); ack after all copies are durable. Up to 4 plain writes to one object commit at once (pipelined); readers, class calls and other ops wait for them. (Class calls were pipelined until 7ea4cc1, which left rbd object maps invalid under load.) |
| Client fan-out (M5) | Replicas ack the client | Done: with our client, each replica acks the client directly, one network hop less per write. |
| RDMA (M5) | Replica traffic over RDMA | Not started. |
| Peering, recovery | Ceph's `PeeringState` unchanged | As designed: peering, recovery, backfill, scrub and repair (M4), snapshots and snap trim. |
| Object classes | Stock `libcls_rbd` and `libcls_lock` | As designed (M3): the object-class host loads the stock libraries; omap, xattrs and watch/notify work, so librbd runs on nvosd. The S3 gateway's classes (`rgw`, `rgw_gc`, `user`, `version`, `refcount`, `log`, `timeindex`, `queue`, `2pc_queue`, `fifo`, `otp`) are compiled with nvosd from Ceph's unchanged sources (`cmake/classes.cmake`), since Ceph builds three of them only with the whole gateway. Each class is taken from `osd_class_dir` if it is there and loads, else from `build/nvosd/classes`. As in `ceph-osd`, a class sees the PG's last user version and the number of the op, which counts every `cls_cxx_*` call that did not fail: `cls_log` and the bucket index make keys of them. And as there, xattrs read as they were before the message, for clients' ops too: the gateway deletes an object and then checks its version in one message. (A deleted object with clones has no xattrs for a message that may write, and does not exist for one that only reads.) Not there: `cls_cas` (`cls_get_manifest_ref_count`), and in `cls_get_object_info` the watchers, digests, last request and truncate sequence. What of S3 was tested: README, "S3". |
| Client capabilities | cephx caps enforced as `ceph-osd` does | Every client op is checked against its key's osd caps with Ceph's `OSDCap` (`src/osd/op_caps.cc`); refused ops get EPERM, and caps that are missing or do not parse allow nothing. Stricter than `ceph-osd` here: a grant with an object prefix never allows a listing, whatever locator key the client sends; a client's id must be its ticket's; op codes that neither read nor write need a write cap; caps followed by other bytes count as broken. A connection keeps the caps it was opened with, as with classic OSDs. Whatever the caps, a client cannot reach a PG's own object (empty name), write at a snapshot or over a clone, answer a notify through another object, or use another client's id. Whether a message writes is decided by its ops, never by `CEPH_OSD_FLAG_WRITE`, also for duplicates, scrub and a full store. Classes must be in `osd_class_load_list`, read when the first class is called: a change needs a restart. |
| Fencing | Blocklisted clients refused as `ceph-osd` does | Every client op is checked against the OSD map's blocklist (address and nonce, whole address, range) and refused with EBLOCKLISTED (`src/osd/fence.h`): when it comes, and once more just before its write gets its place in the PG log. Ops that wait in between (for a map, their PG, an object, a scrub) are marked when a map with the entry comes, and stay refused if the entry is removed or expires while they wait; `ceph-osd` would run them then. What was under way before is ordered before anything of the new owner, whose ops carry the epoch of the map with the entry and wait until the OSD has it. Listings are refused too. Blocklisted clients' watches are dropped. Clients are known by the address they give themselves (`IP:0/nonce`, the same after a reconnect), as in `ceph-osd`: in watches, locks, for object classes and in the blocklist. It is the client's word: one that lies can dodge the blocklist, or take a lock in another client's name, so that breaking the lock fences that one; with the address `IP:0/0` even every client on that IP, as such an entry stands for the whole address. Fencing stops clients that do not know they have lost their lock, not hostile ones: take away their key for that. Upgrading from a build without it: "Fencing after an upgrade". The capabilities' network check goes by the socket's address. |
| Placement | CRUSH as classic OSDs | `crush_location` and `osd_crush_update_on_start` honoured at start, so a restarted OSD stays where it was put. |
| Correctness | Deterministic simulation, sanitizers, fuzzing | Unit tests for the runtime (24), msgr2 against misbehaving peers and its sessions (12), messages between OSDs while connections are cut (32), client capabilities and what no client may do (37), fencing (20), OSD placement and full state (16), the room in replicas' stores (85, with a real store filled by many primaries), the order of writes dropped for want of room (6, with a model of the clients), heartbeats (8), booting (20), objects as recovery sends them, and into a full store (27), which reply answers which recovery or scrub request (21), which OSD an object is pulled from, when again, and the order of a backfill (30), a backfill while clients write, delete and make objects again (7), the order of ops that wait or start again (38), unfound objects (46), which log entries stay for writes that are sent again (32, two of them with a model of clients, and 50 in an OSD, one with a model of clients, too), when a PG's old copies go (15), what comes for a PG while its copy is removed, and PG logs that wait for room, what a revert asks the monitors, and the counts of misplaced and degraded objects (97), scrub's comparison and chunks (9), the cluster's flags and trimming, and the order of scrubs, and what a PG tells the cluster log (54), what is kept, sent again and left out for the cluster log (17) and store (217: crash and replay, torn writes, model checks across reopens, checkpoints under load, an index and an omap larger than their memory, stores filled to the end, allocation, data cache, damage on the disk). Cluster checks: `scripts/m3-check.sh` (RBD), `scripts/caps-check.sh` (client capabilities), `scripts/fence-check.sh` (blocklisted clients), `scripts/m4-check.sh` (recovery, backfill, kill -9, scrub, thrash; passes in full on a `scripts/quickstart.sh` cluster). The store's tests also pass under AddressSanitizer and UBSan (built by hand, not in CMake yet). Simulation and fuzzing not started. |
| Memory allocator | Not specified | tcmalloc, as `ceph-osd` uses. |

| Milestone | State |
| --- | --- |
| M0: build against Ceph, see the cluster | Done |
| M1: one OSD, size 1, store v0 | Done |
| M2: size 3, heartbeats, PeeringState, replicated writes | Done, with a latency round |
| M3: omap, watch/notify, cls_rbd, librbd | Done, with RBD and pool snapshots; fio and a VM boot not run (not installed) |
| M4: recovery, backfill, scrub, crash checks | Done; deterministic simulation not started |
| M5: client fan-out, RDMA | Fan-out done; RDMA not started |
| Multi-core OSD | Done |

> **Most likely unfair to BlueStore (#204).** Its store was in an image file, which BlueStore takes for a hard disk, so it ran
> with its settings for hard disks: one queue, not 8, and small writes went to the drive twice. How much that changes is
> not known; small writes are the likeliest to differ. To be measured again.

Where nvosd stands against BlueStore on one host (3 OSDs each, same NVMe
drive, no flushes on either side): a 4K write with three copies at queue
depth 1 takes about half the time, and under load nvosd does more I/O per
second on about half the CPU per operation. Reads of 256 KiB to 2 MiB are
1.2 to 2 times faster on first read; repeat reads are about even with
BlueStore since the data cache (before it, BlueStore was about twice as
fast).

### Results of 2026-12-18 (main at 42940e4)

Most likely unfair to BlueStore: it ran with its settings for hard disks (#204, see above).

Same host and drive; nvosd OSDs pinned to 2 cores each; rbd images, 4K
random. Latency is one request at a time; load is 4 clients with 32 in
flight each.

| 4K latency, p50 / p99 µs | nvosd 3 copies | BlueStore 3 copies | nvosd 1 copy | BlueStore 1 copy |
| --- | --- | --- | --- | --- |
| Write | 169 / 254 | 288 / 2305 | 102 / 144 | 183 / 1564 |
| Read | 45 / 120 | 108 / 151 | 44 / 120 | 112 / 155 |

| 4K under load | Write IOPS | CPU µs/write | Read IOPS | CPU µs/read |
| --- | --- | --- | --- | --- |
| nvosd, 3 copies | 33.3k | 134 | 166k | 17 |
| BlueStore, 3 copies | 33.1k | 278 | 122k | 49 |
| nvosd, 1 copy | 83.3k | 46 | 159k | 17 |
| BlueStore, 1 copy | 94.6k | 78 | 123k | 47 |

- nvosd writes take 40-45% less time at the median and 9-11 times less at
  p99; reads take less than half the time.
- Under load nvosd matches BlueStore's write IOPS with three copies (on
  half the CPU) and reads 30-36% more; with one copy BlueStore writes
  about 14% more, on 1.7 times the CPU per write.
- End to end, vLLM time to first token with the KV cache on each store,
  three copies (16k-token prompt): nvosd 177 ms, BlueStore 208 ms, MinIO 205 ms; with
  4 x 4k prompts at once 148 / 176 / 219 ms, and 8 x 2k 156 / 203 /
  223 ms. With the cache split into 1 MiB objects nvosd takes 138 ms
  (92 ms on a repeat hit), BlueStore 147 ms.
- Fixed today: rbd object maps went invalid under load (class calls were
  pipelined with writes, 7ea4cc1); freed space was not returned on an
  idle store (ced53de); a restart moved OSDs in CRUSH (c0e5801); full
  states were not reported to the monitors (42940e4).
- Checks: unit tests pass; `scripts/m4-check.sh` passes in full (recovery,
  backfill, kill -9, scrub and repair, 12 thrash rounds); `ceph health`
  shows nearfull and full on nvosd OSDs and clears when space returns.

Next: background defragmentation, RDMA.

## FlashStore (croit) compared, as of 2026-12-21

croit's FlashStore OSD (public preview since 9-10 November 2026, general
availability planned for Q1 2027) follows the same design as nvosd. It was
read from croit's product page, the `croit/ceph-rust` repository (snapshot
of 2026-12-01) and the Ceph blog post of 2026-12-07; nothing below was
run here.

### Design

| | FlashStore | nvosd |
| --- | --- | --- |
| Language and base | New OSD in Rust | C++, linking Ceph v21.2.0 code (PeeringState, PGLog, CRUSH, msgr2 frames) |
| Threads | One thread per core, a PG owned by one core, lock-free rings; core 0 also serves monitors, managers, heartbeats and maps | The same, core 0 included |
| Disk I/O | io_uring (NVMe passthrough where the kernel allows) or SPDK | libaio with O_DIRECT; io_uring passthrough planned |
| Store | Per shard: WAL, copy-on-write B+tree, allocator, device queue; data in fresh 4K extents | Per core: copy-on-write data, metadata-only log record, copy-on-write B+tree for the index and omap |
| Omap | Own LSM engine, RocksDB optional | In the store, no RocksDB |
| Checksums | Not documented | crc32c per 4K block, checked at replay, on every read from the disk and by deep scrub |
| Network | Kernel TCP on io_uring, optional RDMA (RoCEv2), zero-copy receive on some NICs | Own msgr2 server on the reactor; RDMA not started |
| Client fan-out | Not described | Done (M5) with our client |
| Durability | PLP NVMe only; `--allow-vwc` for lab drives without PLP | `plp`, `lab` or `flush` mode |
| Ack point | The blog says once durable in the WAL; croit says on media on every replica | After the log record and its extents are durable on all replicas |

### Features and state

| | FlashStore | nvosd |
| --- | --- | --- |
| Replicated pools | Yes | Yes |
| Erasure coding | Yes ("FastEC", experimental) | Not in scope |
| RBD | Yes, and its own Rust client libraries (librustyrados, librustyrbd) | Yes, with stock cls_rbd and cls_lock; snapshots |
| RGW, CephFS | Not measured; Rust versions planned for Q1 2027 | Not in scope |
| Recovery, backfill, scrub | Not documented | Done; `scripts/m4-check.sh` |
| Mixed PGs with classic OSDs | Yes | No; pools of nvosd OSDs only. nvosd refuses a mixed PG: its I/O waits, with a cluster log error |
| Migration from BlueStore | Wipe a drive, bring it back as FlashStore, backfill | Data move between pools |
| Ceph releases | 21.2.0 (the product page also lists 20.2.5 and 20.2.4) | 21.2.0 |
| Delivery | Unsigned packages for Debian, Ubuntu and Alma on GitHub; no fee | Source only |
| License | LGPL-3.0 daemon, MPL-2.0 or LGPL client libraries | LGPL-2.1 or LGPL-3 |
| Maturity | Public preview, "not yet recommended for production data" | Lab only, on-disk format still changes |

### Published results

The setups differ, so these numbers do not compare directly with nvosd's.

- croit (5 hosts with AMD EPYC 9455P, 30 NVMe OSDs, 6 cores each, 2 x 200
  Gbit/s, kernel TCP, against BlueStore on Ceph 21.2.0, one run per
  test): at 48 clients x QD16, throughput +50% replicated and +54% EC,
  p99 -52% and -57%, CPU per op -36% and -37%. **4K replicated QD1 IOPS
  +9% on average** (at most +18%). 4 MiB writes +14 to +28%, reads +1 to
  +4%. Omap +22%.
- Ceph blog (4 hosts with EPYC 7742, 24 Samsung PM983, 100 GbE, size 3,
  fio on librbd): 4K random reads over 3.3M IOPS, about twice BlueStore,
  read p99 under 2 ms. 4K random write p99 worse than BlueStore, with a
  spike above QD64. Large reads slightly below BlueStore. The build used
  had to be patched to start (a heap overflow in a hardware check).
- nvosd (one host, 3 OSDs on one NVMe drive, `lab` mode; see the results
  of 2026-12-18 above): 4K size-3 QD1 write p50/p99 169/254 µs against
  BlueStore's 288/2305 µs; the same write IOPS as BlueStore under load on
  half the CPU, 36% more read IOPS. (BlueStore most likely with its settings for hard disks: #204.)

### What it means for nvosd

- FlashStore is ahead on breadth: EC, mixed PGs with BlueStore,
  packages, SPDK and RDMA, and tests on clusters of several hosts.
- Its published gains are in throughput, reads and CPU; at 4K QD1
  replicated writes it shows only +9%. That is nvosd's goal, and client
  fan-out is a step FlashStore does not describe. nvosd's lead there
  still has to hold on several hosts over a real network, on PLP drives
  in `plp` mode.
- To close the gap: tests on several hosts, a versioned on-disk format, io_uring or SPDK and RDMA, and mixed PGs with classic
  OSDs for migration.

### Testing FlashStore next to nvosd

FlashStore needs a whole NVMe namespace per OSD (no partitions, image
files or loop devices), PLP (or `--allow-vwc` in a lab), 4096-byte
sectors (512 only warns), io_uring allowed for the `ceph` group, 2 GiB of
hugepages and 4 to 8 physical cores per OSD. The development host fails
the first two: its only NVMe drive (a 990 PRO, 512-byte sectors, no PLP)
holds the system, and io_uring is disabled (`kernel.io_uring_disabled =
2`). A fair test needs a second NVMe drive, or better hosts with several
PLP drives, running `bench/compare.sh` on FlashStore, nvosd and BlueStore
on the same drives.

## Delivering it and testing it with others

### How it is delivered today

- **Source only**, in the public GitHub repository `Amitgb14/nvosd`. There
  are no packages or public prebuilt binaries yet; `deploy/` builds a
  container image and adds nvosd OSDs to an existing cluster.
- **License:** nvosd links Ceph's code, so it is LGPL-2.1 or LGPL-3 like
  Ceph (`COPYING`); anyone given a binary must be able to get the source.
- **Lab use only.** Do not put data you want to keep on it:
  - the on-disk format still changes between commits (a new build may need
    `--mkfs`), with no upgrade path;
  - deterministic simulation, sanitizers and fuzzing have not run;
  - it has been tested on one host only (all OSDs on one NVMe drive,
    loopback network), mostly in `lab` durability mode (no flushes).

### What a tester needs

- Linux on x86-64. Built on Rocky Linux 10 with GCC 14 (C++23), CMake 3.25
  or later, Ninja, GoogleTest, libaio, and Ceph's own build dependencies
  (`third_party/ceph/install-deps.sh`).
- About 20 GB for the Ceph build tree, and an hour or more for the first
  Ceph build.
- podman, for the test cluster's monitor and manager
  (image `quay.io/ceph/ceph:v21.2.0`).
- An NVMe drive, or image files on one. Each nvosd OSD wants 2 or more
  CPU cores of its own.

### Build and unit tests

```
git clone --recurse-submodules https://github.com/Amitgb14/nvosd.git
cd nvosd
scripts/build-ceph.sh                     # Ceph v21.2.0 libraries, once
cmake -S . -B build/nvosd -G Ninja
ninja -C build/nvosd
build/nvosd/rt_test && build/nvosd/store_test
```

### A test cluster on one machine

`scripts/test-cluster.sh` runs a monitor and a manager in podman (data
under `build/cluster`, monitor port 13300) and nvosd OSDs as processes.
It shares the 6800-7300 port range with any other Ceph cluster on the
machine, so run only one at a time. To remove it: stop each OSD
(`nvosd-stop ID`, `bluestore-stop ID`), then `down`, then `purge`, which
deletes the stores and refuses while an OSD still uses one. The container
names are the same for every cluster on the machine: `up` refuses, and
`down` and `purge` leave the containers alone, if they belong to a cluster
in another directory.

```
scripts/test-cluster.sh up
for i in 1 2 3; do                        # three nvosd OSDs
  id=$(scripts/test-cluster.sh create-osd)
  build/nvosd/tools/osd/nvosd-osd --osd-data build/cluster/osd/$id --mkfs --size 8 --cores 2
  scripts/test-cluster.sh nvosd-start $id --cpus $((2*i))-$((2*i+1))
  scripts/test-cluster.sh ceph osd crush add osd.$id 0.01 host=$(hostname -s) root=default
  scripts/test-cluster.sh ceph osd crush rm-device-class $id
  scripts/test-cluster.sh ceph osd crush set-device-class nvosd $id
done
scripts/test-cluster.sh ceph osd crush rule create-replicated nv default osd nvosd
scripts/test-cluster.sh ceph osd pool create nv3 32 32 replicated nv
```

Before adding any other kind of OSD, keep every pool on one kind. The
default CRUSH rule takes any OSD, and the manager's `.mgr` pool uses it
(`quickstart.sh` does this):

```
scripts/test-cluster.sh ceph osd pool set .mgr crush_rule nv
```

For a comparison on the same drive, `scripts/test-cluster.sh
bluestore-create 4` adds a classic BlueStore OSD (and `bluestore-start ID
nosync` runs it without flushes, matching nvosd's lab mode).

These steps are the ones the scripts and the development cluster use, but
nobody has yet run them from scratch on another machine.

### What to run

| Check | Command | Shows |
| --- | --- | --- |
| Mixed clusters | `scripts/mixed-check.sh` | a pool moved between nvosd and BlueStore OSDs waits, nothing crashes, and it comes back with its data |
| Unit tests | `rt_test`, `store_test` | runtime and store, including crash and replay |
| Connections between OSDs | `osd_peers_test`, `net_test` | no message lost, repeated or out of order while connections are cut |
| Large transactions | `staged_test` | a PG log too large for one transaction, with a crash after each step and at any time |
| Reads | `store_read_test`, `osd_read_repair_test` | damage on the disk in every kind of read, errors that pass or stay, client ops that need a repair first |
| Scripts | `tests/scripts_test.sh` (in `ctest`) | `test-cluster.sh` and `m4-check.sh` report failures and never delete a running OSD's store; the scripts in `bench/model-load` and `bench/key-length` touch no other cluster, clean up when interrupted, and leave nothing that holds a lock; against stubs, no cluster needed |
| Placement | `scripts/m0-check.sh` | CRUSH placement matches Ceph's |
| Client capabilities | `scripts/caps-check.sh` | with real cephx keys (read-only, one pool, namespace, object prefix, class methods, pool tag, `profile rbd`): what a key allows works, the rest gets EPERM; and `nvosd-bad-client` sends what no Ceph client would (messages cut short, a PG's own object, another client's id, a write over a clone) |
| Fencing | `scripts/fence-check.sh` | an RBD image's lock is taken over while its owner writes, or wakes up later: none of its writes land in the new owner's data; the same with a lock that an older build stored; ops that wait in the OSD when the blocklist entry comes; every kind of op and entry; a client that reconnects keeps its address and its lock |
| S3 | `osd_classes_test`, `osd_class_symbols_test.sh`, `classes_cmake_test.sh` (in `ctest`); `scripts/s3-check.sh` | every class of the gateway loads and finds all it calls in `nvosd-osd`; the number of the op, versions and object info as `ceph-osd` gives them; a Ceph source without one of their files is refused at configure. On the cluster `radosgw` with everything on nvosd: README, "S3" |
| RBD | `scripts/m3-check.sh` (pools `nvrbd`, `nvsnap`) | librbd, locks, watch/notify, snapshots |
| Write limits | `scripts/limits-check.sh` | writes that no store's log takes are refused, every OSD stays up; an object with more omap than a log record is recovered, backfilled and scrubbed. Smallest log per core, with room for that object twice: `quickstart.sh --size 6 --cores 16`. Three large writes are tested only with room for them, 330 MiB free for each PG on an OSD: `quickstart.sh --size 16 --cores 1`, or `--size 5` with pool `nv3` made again with 4 PGs |
| Overload | `scripts/overload-check.sh` | 2 GiB of writes for inactive PGs, 4 GiB of replies to clients that do not read: every OSD's memory stays bounded, others are served, no OSD is marked down, and in the end every op is done; also with the caps changed at runtime; appends are done once and in order when a client is told to wait with many objects, then with their PG; and appends that were applied, but not answered, when the interval changed are done once, with 5000 writes of another client before they come again and a log of 1000, with another primary and with the same. By itself: `net_budget_test`, `net_test`, `osd_held_test` |
| Different logs | `scripts/small-log-check.sh OLD_NVOSD_OSD` | an object that one OSD's log cannot take: backfill, recovery and repair go on with the others. Needs a build from before the limits, and a cluster of `quickstart.sh --size 7 --cores 1` |
| Failures | `scripts/m4-check.sh` | recovery, backfill, kill -9 of one OSD and of all at once, scrub, a primary with unreadable copies, client reads of damaged copies, a recovery source without the object, resent writes, thrash (with `mon_osd_min_down_reporters` at 1 meanwhile, put back after); every object checked against a model. With `M4_CUT=100` the OSDs also cut the connections between them at random meanwhile |
| Hung disk, without a cluster | `osd_health_test`, `osd_hung_start_test.sh` (in `ctest`) | the rule by itself, against a model, and with the real reactor and store; an OSD started on a dead disk, also with a log that takes nothing |
| Statistics | `StatsMatchModel` in `osd_caps_test`; `scripts/clone-stats-check.sh [OLD_NVOSD_OSD]` (`quickstart.sh --size 3`) | the counts against what the store has, with random writes, rollbacks and trims while a scrub counts; on the cluster `rados df` against `rados listsnaps`: writes, recovery, another primary, backfill, a deep scrub, trims, and an upgrade from a build that counts no clones |
| Unfound objects | `scripts/unfound-check.sh` (`quickstart.sh --size 3`) | the one OSD with the newest copies comes back too late for its log, and they are taken from its disk; `mark_unfound_lost revert` and `delete`, with snapshots, with clients that wait, with a replica that hangs, a primary that is killed and the lost OSD coming back meanwhile; copies with clones whose snapshots are gone since; with `OLD_OSD=NVOSD_OSD`, refused while an older build is in the PG |
| Hung disk | `scripts/hung-check.sh` (`quickstart.sh --size 3`) | reads, writes, flushes or a single write of one OSD are never answered: it is marked down, clients go on, no write is lost or done twice, and it is back once the disk answers; it ends when that takes too long, also with one other OSD only; a disk that takes a second for each I/O is left alone |
| Old copies | `scripts/stray-check.sh` (`quickstart.sh --size 3`) | copies of a PG on OSDs that no longer serve it go once the PG is clean, and none that is needed: moves; restarts of all OSDs, of the primary and of the OSD with the old copy; an OSD that was away; copies in use again while they are removed; SIGKILL of all OSDs during recovery, backfill and removals. Pools of one, two and three copies: the PGs in the stores compared with the map, every object read, a deep scrub at the end |
| Flags | `scripts/flags-check.sh` (`quickstart.sh --size 3`), or only some of its steps | `norecover`, `nobackfill`, `norebalance`, `noscrub`, `nodeep-scrub` and `nosnaptrim`: with the flag set the work is there and does not move, unset it ends, with no restart; also set in the middle of a backfill. A read under `norecover`, a degraded PG under `norebalance`, a scrub that is asked for under `noscrub` |
| Compression options | `osd_compression_test`; `scripts/compression-check.sh` (`quickstart.sh --size 3`) | which options warn, where and how often; on a cluster the warning comes and goes, the cluster log has it once, and data is written and read meanwhile |
| `pg_num` | `osd_pg_num_test`; `scripts/pg-num-check.sh` (`quickstart.sh --size 3`) | when the OSD warns, and which merges it refuses; on a cluster a pool that is to shrink goes on working, one that grew is warned of, also after a restart |
| PG log size | `scripts/pg-log-check.sh` (`quickstart.sh --size 2 --cores 8`) | logs of thousands of entries with names of 2 KiB, on the smallest store log: merged by a replica and by a primary, divergent, written while the OSD is killed; objects that only a lost OSD had, also in logs of an older build (`created`, `twice`, `upgrade`), and stores written by both builds in turn (`back`); an OSD that is behind and one with writes of its own, back at once on objects of an older build (`missed`); objects that only an OSD has which no longer serves the PG (`stray`); an object whose version is damaged (`damaged`); and a backfill that removes 9000 objects |
| Full OSDs | `scripts/full-check.sh`, on a cluster of its own with small stores (`quickstart.sh --osds 3 --size 2 --cores 1`; `toofull`, `noroom`, `above` and `waysout` put all their data on one core, and stop at once where it does not fit; `waysout` needs pool `nv3` empty, removes it, and makes it again) | pools filled with omap (small, middle, large values), data, and all of it, until writes are refused: no OSD stops, also when one restarts, what was acked is there, and deletes give the space back; `recovery_toofull` and `backfill_toofull`, by the ratios, half way through a backfill, and for one object that does not fit beside its old copy; what gets an OSD out of the first (`waysout`); writes of one client to one object, some of them without room, arrive in the order it sent them |
| Stored maps | `osd_maps_test`; `scripts/old-maps-check.sh`; `scripts/maps-check.sh OLD_NVOSD_OSD`; `scripts/map-wait.sh` (measures) | maps against those of simulated monitors, with crashes, damage, wrong CRCs, no room and maps larger than a log record; what clients with an older map are sent, also those whose op waits here as its PG moves; how long clients wait when their PG gets another primary; on the cluster, with a build from before maps were stored as incrementals: upgrade, refusal by the old build, a damaged map, the way back and up again, with data |
| Latency | `bench/compare.sh LABEL` | 4K QD1 and QD16, nvosd against BlueStore |
| Against BlueStore | `scripts/bluestore-bench.sh` (`quickstart.sh --osds 3 --cores 2 --size 4 --bluestore 3 --bs-size 4`) | 4 KiB, one and three copies, both stores in turns: librados and RBD, one at a time and under load, CPU for each request, and with flushes. **It does not start by itself: the whole machine froze twice while it ran (29 December 2026, #204), and the cause is not known.** Who wants it all the same, with nothing unsaved on the machine, sets `NVOSD_BLUESTORE_BENCH=may-freeze` |
| Cost of a change | `bench/write-cost.sh cpu\|iops BEFORE AFTER` | 4 KiB overwrites at QD1, 16 and 64 with two builds of `nvosd-osd` in turn: CPU time per write or IOPS, and how far off the difference can be. For single steps of a write without a cluster: `build/nvosd/tools/bench/nvosd-op-cost` (`--check`, in `ctest`: only whether it runs) |
| Slowest writes | `commit_track_test`, `osd_op_history_test`, `DumpOpsTest` in `osd_maps_test`, `RecordsTest` in `osd_removal_test`; `scripts/slow-ops-check.sh` (`quickstart.sh --size 3 --cores 8`) | what a commit waited for, the history against a model and next to Ceph's own, and each stage of a real write on a primary and on a replica; on a cluster the stages of a write on all three OSDs, a replica with a slow disk that is named, a write that hangs, one that waits for the log, and the options at runtime |
| Where a write's time goes | `bench/write-time.sh` (`quickstart.sh --osds 3 --cores 1 --size 4`) | a 4 KiB write of three copies at QD1, stage by stage, next to 17 December (`bench/results/latency-1.md`); the result is `bench/results/write-time.md` |
| Checkpoints | `build/nvosd/tools/bench/nvosd-ckpt-stall FILE --size-gb 3` | no cluster: commits per second, the longest commit while new objects are written, and what commits waited for; `--overwrites N` after them, `--full PERCENT`, `--omap 1`, `--qd`, `--log-mb`, `--index-mb` |
| Loading a model | `bench/model-load/prepare.sh` once, then `bench/model-load/run.sh MODEL_DIR` | seconds, GB/s and CPU to load safetensors through S3, CephFS and RBD, from nvosd, nvosd `--no-poll`, BlueStore and a local file |
| First reads after a start | `MODEL_DIR=... bench/model-load/cluster.sh nvosd bench/model-load/cold.sh`; without a cluster `bench/read-buffers/run.sh build/nvosd/read-buffers FILE` | GB/s, page faults and CPU for a GB of 4 MiB reads that find an empty data cache, a full one, their data in it, or no cache; and what new memory costs a read: the page faults apart from the zeroing |
| Short and long keys | `bench/key-length/prepare.sh` once, then `bench/key-length/run.sh` | requests a second, latency, size of the index and bytes written, with object names and omap keys of 16, 128 and 512 bytes, on nvosd and on BlueStore in turns (`STORES`), with 64 MiB of memory for metadata and with 4 GiB in all; `FILE=bench/key-length/limit.sh`: whether the client limits it; results in `bench/results/key-length.md` |
| Fan-out | `build/nvosd/tools/bench/nvosd-bench --pool nv3 --qd 1 --mode both` | with and without client fan-out |
| Load | `rados bench`, `rbd bench` | throughput; deep-scrub the pool afterwards |

To report a problem: the OSD's log (`build/osdN.log`), the commit, the
command, and `ceph health detail`. `NVOSD_LAT=1` makes an OSD print
per-stage latency every few seconds.
For slow writes: `ceph tell osd.N dump_historic_ops_by_duration` ("The slowest writes").

### Before wider testing

1. `scripts/quickstart.sh` sets up the test cluster from scratch (the
   steps above); it still needs a run on a second machine.
2. A container image or packages, so testers need not build Ceph.
3. CI: build, unit tests and the M3/M4 checks on every commit, with
   sanitizer builds.
4. A versioned on-disk format.
5. Tests on several hosts over a real network, and on power-loss-protected
   NVMe in `plp` mode.

## Goal

The lowest **4K write latency at queue depth 1** on a replicated (size 3)
Ceph pool on NVMe, with Ceph's durability guarantees unchanged. Throughput
and large I/O matter, but every design choice is judged first by the 4K
QD1 replicated write.

Target to validate in M2 (25/100 GbE, kernel TCP, PLP NVMe): **under 100 µs
average and under 200 µs p99** for a 4K replicated write. For reference,
Ceph's own Reef tests reported under 500 µs average for BlueStore on NVMe.

## Decisions

| Area | Decision | Main trade-off accepted |
|---|---|---|
| Language | C++, reusing Ceph's code (LGPL) | We own memory safety: sanitizers, fuzzing, simulation |
| Ceph base | Pinned Ceph release, Umbrella v21.2.x, as a git submodule | We follow Ceph's internal API changes on every rebase |
| Compatibility | Clusters of only our OSDs first; Ceph's mons, mgrs and clients unchanged | Migration needs a data move between pools, until mixed PGs (later) |
| Threads | Own event loop, one thread per core, one PG owned by one core | A hot PG is limited to one core |
| Disk I/O | io_uring with NVMe passthrough (`uring_cmd`), polling; SPDK later behind the same interface | A little slower than SPDK |
| Store | Copy-on-write extents + redo log + own B-tree, one set per core; small writes inline in the log | We own a B-tree, an allocator and crash recovery |
| Durability | Power-loss-protected (PLP) NVMe only; ack when completion arrives, no flush | Consumer drives only in lab mode (FUA on every write) |
| Replication | Primary-copy (Ceph's), replicas sent **first**, ack after all replicas are durable | Same hop count as Ceph until client fan-out (M5) |
| Correctness | Deterministic simulation of the whole OSD from day one | Every disk, network and timer access goes through an interface |
| Op pipeline | C++20 coroutines on our own event loop (no Seastar) | We write the task type and scheduler ourselves |
| Build | Ceph configured with its own CMake (`scripts/build-ceph.sh`); we build the targets we link, then link against that tree | A Ceph build tree next to ours (~10-20 GB) |
| Monitor traffic | Ceph's own `MonClient` and messenger on core 0 (not on the hot path) | A few Ceph threads in the process |

Not in scope at first: HDD, mixed PGs with classic OSDs, erasure coding,
CephFS, RGW pools, cache tiering, msgr v1.

No compression, decided on 2026-12-28 (#70): data is stored as it was written. The
options for it are refused as clearly as an OSD can: the monitors take them without
asking it, so it warns (see "Compression options" below). `NvStore` under `ceph-osd`
does not compress either, and does not say so yet (#199).

### The path to production: `nvosd-osd`

Decided on 2026-12-23 (#17): production runs on our own daemon, `nvosd-osd`,
not on nvstore under a stock `ceph-osd`. #17 had proposed the opposite. The
price is that we must supply ourselves what `ceph-osd` already has. nvstore
stays in the tree; its tickets (#51, #73, #74, #79) come after these.

It is a direction, not a release: `nvosd-osd` is still for test clusters
only. The order of the work (#80 has the state of each ticket):

1. **No lost or wrong data, no hangs, and no write that stops an OSD:**
   order of ops after an interval change (#91), checksums on client reads
   (#7), read retries and injected errors (#69), messages lost between OSDs
   (#8), writes too large for the log (#89), WRITESAME without a size limit
   (#90), blocklisted clients (#86), client addresses (#87), a store full of
   omap (#98), a PG log too large for one transaction (#99). Done:
   capabilities (#9).
2. **Bounded memory and load:** recovery and backfill limits (#12), recovery
   in pieces (#76), stored OSD maps (#11). Done: client messages (#13).
3. **Running it:** admin commands and slow requests (#75), sharing maps
   (#14), PG split and merge (#15). Until #15 is done `pg_num` must not
   change: the OSDs warn (`NVOSD_PG_NUM`, see "`pg_num`" below), and
   `nopgchange` on every pool on nvosd OSDs is the protection.
4. **Trust:** CI with sanitizers (#77), simulation and fuzzing (#78), and
   tests on several hosts with PLP drives (#18). These start as early as
   there is room, not last.

Not placed yet: the store's own tickets (#16, #68, #70, #71, #72).

Erasure coding stays out of scope: pools on nvosd OSDs are replicated only.

## What we reuse from Ceph, and what we write

Checked against `~/ceph` (crimson already reuses most of the first list).

**Reuse (link from the Ceph tree):**

| Component | Where | Used for |
|---|---|---|
| Encoding, `bufferlist` | `src/include/denc.h`, `src/common/buffer.cc` | Every message and on-disk struct |
| OSD types | `src/osd/osd_types.*` | `pg_t`, `hobject_t`, `pg_log_entry_t`, `pg_info_t`… |
| OSDMap + CRUSH | `src/osd/OSDMap.*`, `src/crush/` | Placement, epochs, up/acting sets |
| Peering state machine | `src/osd/PeeringState.*` via `PeeringListener` | Peering, intervals, PG states (crimson does the same) |
| PG log | `src/osd/PGLog.*` | Log, missing sets, divergent entries |
| Messages | `src/messages/MOSDOp.h`, `MOSDOpReply.h`, `MOSDRepOp.h`, `MOSDRepOpReply.h`, `MOSDPing.h`, `MOSDBoot.h`, `MOSDPGLog.h`… | Exact wire format |
| msgr2 framing and crypto | `src/msg/async/frames_v2.*`, `crypto_onwire.*` | msgr2 frames, crc and secure modes |
| cephx, monitor client | `src/auth/`, `src/mon/MonClient.*` | Authentication, maps, boot |
| Object classes | `src/objclass/objclass.h` API, `src/cls/*` | Load the stock `libcls_rbd.so`, `libcls_lock.so`; compile the S3 gateway's |
| ObjectStore::Transaction | `src/os/Transaction.*` | Input format of our store (peering and `MOSDRepOp` both produce it) |

**Write ourselves:**

- The OSD core: per-core event loop, PG ownership, op pipeline, op ordering
  per object, cross-core rings.
- The network layer for clients and replicas: msgr2 connections on our
  event loop (io_uring sockets), using Ceph's frame code but not
  AsyncMessenger (thread pool and locks). Monitor traffic (maps, boot,
  auth) uses Ceph's `MonClient` and messenger unchanged, on core 0.
- The store: log, B-tree, allocator, extent maps, checksums, replay.
- `PeeringListener` implementation and the replicated backend (like
  crimson's `replicated_backend.cc`, without Seastar).
- The object-class host (the `cls_cxx_*` functions), like
  `src/crimson/osd/objclass.cc`.
- Simulation harness, crash tests, benchmarks.

**Rule for reused code:** it may allocate and run on our core threads, but
must not block or take contended locks on the hot path. `CephContext`
service threads (config, admin socket, log) are allowed off the hot path.
Where reused code breaks this rule, we wrap it or replace that piece.

## Process layout

```
   core 0                     core 1..N-1
 ┌──────────────────────┐   ┌───────────────────────────┐
 │ mon client, osdmap   │   │ event loop (io_uring)     │
 │ boot, heartbeats     │   │  connections owned here   │
 │ admin, metrics       │   │  PGs owned here           │
 │ store shard 0 (meta) │   │  store shard(s)           │
 └─────────┬────────────┘   │  NVMe queue pair          │
           │ new osdmap     └──────────┬────────────────┘
           └── immutable map, shared ──┘  SPSC rings between cores
```

- One OSD process per NVMe device; it pins one thread per core it is given.
- **PG → core**: fixed hash of `(pool, pg seed)`; needs PGs per OSD much
  larger than cores (check with the autoscaler; warn at startup).
- **OSDMap**: core 0 receives it, a helper thread makes the map of each epoch
  (see "Stored maps"), and core 0 stores it and publishes an immutable copy
  (reference counted, read without locks); cores switch epoch at a safe point.
- **Cross-core**: a message that arrives on core A for a PG on core B moves
  through a single-producer ring with ownership of its buffers, no copy. A
  client connection is moved to the core of the PG it uses most.

## The 4K write, step by step

Replicated size 3, primary P, replicas R1 and R2.

1. Client → P: `MOSDOp` (one frame, crc mode).
2. P (on the PG's core): check epoch, order per object, build the PG log
   entry and the `ObjectStore::Transaction`.
3. **P sends `MOSDRepOp` to R1 and R2 first**, then submits its own log
   write. The network trip and P's local write overlap.
4. Each OSD: one NVMe write of one log record = header + PG log entry +
   metadata change + 4K data inline (8K total, 4K aligned). PLP device:
   completion = durable.
5. R1, R2 → P: `MOSDRepOpReply` (committed).
6. P has its own completion and both replies → `MOSDOpReply` to client.
7. Later, off the latency path: the inline data moves to its extent and the
   B-tree is updated; the log space is freed at a checkpoint.

Latency budget (to measure in M1/M2): two network round trips
(client↔P, P↔R) plus one NVMe write (overlapping) plus CPU. Everything
else (B-tree, allocation, extent placement) is kept off this path.

## The store

- **Shards**: the device is split into shards, one or more per core. Each
  shard has its own redo log (a ring), B-tree, allocator and checkpoint
  slots. No shared state between cores.
- **Log record**: holds a whole `ObjectStore::Transaction` (data ≤ 16K
  inline, larger data written to new extents in parallel with the record),
  the PG log entry, and a crc32c of every data block. Ack only after the
  record and its extents are durable, in log order.
- **Large writes**: data goes to fresh extents (never overwritten in
  place), so a crash never leaves half-old, half-new data.
- **No copy of whole blocks**: a write of whole 4K blocks that lies aligned
  in one buffer goes to the disk from the buffer the message came in, on the
  primary and on the replicas (`Msgr2Conn::read_frame()` lays the data of an
  `MOSDRepOp` so). The store keeps the buffer until the write has ended, and
  nobody may change it before. All else is copied first: data inline in the
  log, a last block that is not full, data in several buffers or not aligned.
  On a replica that is also a write that comes after another write or a change
  of an xattr in the same transaction, and one over an encrypted connection.
- **B-tree**: one per shard; holds collections, object metadata (onodes),
  xattrs, omap, extent maps, PG log and info, allocator state. Updated in
  memory, written at checkpoints; the log is replayed after a crash.
- **Checksums**: crc32c per 4K block, checked on every read from the disk
  (`StoreOptions::verify_reads`), also of index pages and of data still in the
  log. A read that fails or does not match is repeated up to three times
  (`read_retries`): some errors are of the read, not of the data. The OSD says
  in its log how many were good then (a device to look at). Nothing of a bad
  read gets to the caller or into the data cache.
  - *Data that stays bad*: when a client's op needs it (a read, a compare, a
    class method), the primary writes its copy again from another OSD's that
    is at the same version, and runs the message's ops again from the start.
    The client gets `EIO` when no other copy is good, or when the store is
    past `osd_failsafe_full_ratio` or does not take the repair (no space);
    this never stops the OSD, and the cluster log says why. Only the data is
    replaced: xattrs and omap have checksums of their own. Blocks that a read does not need are not looked at. A repaired
    clone no longer shares blocks with its head. Repairs are in the cluster
    log and in the OSD's `num_shards_repaired`, for which the monitors warn
    (`OSD_TOO_MANY_REPAIRS`). Recovery and scrub repair the same way.
  - *An index page that stays bad* (xattrs, omap, object metadata) stops the
    OSD: it cannot tell what it does not know. The others go on without it.
  - *Tests* inject errors that pass or stay with `Store::inject_data_error`
    and `inject_index_error`; there is none, and no cost, unless asked for.
- **Space**: reserves so peering and deletes can still run when the device
  is full (see "Full OSDs").

Open: whether checkpoint writes need their own NVMe queue to keep them away
from the hot path.

### The index as built

(`src/store/btree.h`, `src/store/index.h`; store format 9.)

- **Tree**: one per shard, in the data region next to the data. Pages are
  4 KiB (more when one entry is larger), written once to fresh blocks, each
  named in its parent with its crc32c. A page above the leaves names two at least,
  and is larger for it when their keys are long (#182). A checkpoint leaves a page with one large
  entry as it is when only entries next to it change. Entries: an object (size, xattrs,
  small extent maps), a segment of a large extent map, one omap key, the
  counts of a group of blocks that clones share. A rename does not move the omap
  or extents.
- **Changes** since the last checkpoint are in memory, above the tree. A
  checkpoint freezes them (new ones go to a new layer), merges them into the
  tree while commits go on, then writes the changed parts of the allocation
  bitmap and a header naming the new root. The old tree stays whole until
  then, so a crash at any point leaves one good tree plus the log. The merge
  reads the leaves it will need ahead (up to 128), and writes new pages next
  to each other, so many go in one write.
- **Memory**: the index gets a limit. A checkpoint starts when changes take
  a quarter of it. While it runs, commits may add to the new layer in step
  with its progress, up to half of the limit for both layers: when it cannot
  keep up they slow down a little all along instead of stopping at the end.
  The log and freed blocks only come back at the end of a checkpoint: commits that
  run out of either wait until then (#167). The OSD's log says so when they waited
  100 ms and more in all, at most once a minute, and for what.
  The caches of pages and objects share the rest. Each second every core sets its data cache and index from
  `osd_memory_target`: what the rest of the process leaves, two fifths for
  the index, at least 32 MiB. nvstore does the same.
- **Pages not in memory**: a lookup that misses reads the pages and starts
  again, so the core goes on with other work. Synchronous callers (object
  class methods, log replay) block the thread instead.
- **Mount** reads the header, the bitmap and the tree's root, then replays
  the log. At its end the header has the blocks of the pages above the leaves, what
  of them is beyond a block each, the longest key and how many are long: the room for a
  checkpoint is reckoned with them. Older builds, of format 8, skip them, and write none.
  After one of those the pages above the leaves are read at the mount, before the log is
  replayed; the longest key counts as half a page then, until the tree has been empty once, or fsck with repair
  has counted all. Do not go back to a build from before #182 while the store has keys of more
  than about 1000 bytes (long object names, omap keys): it reads them, but loses them at its
  first checkpoint, whatever is changed.
  The OSD finds its PGs from the collections, without listing
  objects.
- **Blocks in use**: a piece of an extent uses the blocks its data is in, and
  no others: what small writes replace in a large extent is free after the
  next checkpoint. (Each block's crc32c is checked from the one before it, so
  what is left can still be checked.) Clones share blocks: where more than one
  piece uses a block the index has their number, in groups of 128 blocks, and
  the last one frees it.
- **Format 7** (one count for a whole allocation, freed as a whole) is
  converted at the first mount, which reads the whole index once and finds the
  blocks nothing uses.
- **Older stores** (formats 3 to 6) are converted at the first mount: that
  one loads the old index in memory as before, and needs free space for the
  tree. After it, older builds cannot open the store.

- **Format 9** (#167) differs from 8 in two things. A log record says up to which number all
  records before it were durable, with their data, when it was made; and the header has a list of
  the index's parts, one so far. A store of format 8 is converted at its first mount, with one
  checkpoint; nothing else is rewritten.
- **Replay** walks the log twice. The first walk reads the records alone and finds the highest number
  that one of them gives as safe. What is behind a record that is not whole does not count, nor does
  one of an older mount. The second walk applies them. It reads and checks the data of a record only
  if that may not have been durable: that of the others may have been freed and written again since
  (which the store does not do yet). Data in the log itself (`inline_max`) is always checked.
- **What a mount says** about the log, for each core (nvosd-osd on stderr, nvstore in the OSD's log):
  - *Nothing* after a clean stop, or if the log had its usual end. Data below the safe number that is
    damaged does not show here, but at the first read or deep scrub, as an error of that object, which
    a repair mends from another copy. Before format 9 it ended the replay without a word, and
    all writes after it were lost.
  - `the log ends at record L: the data of OBJECT at OFFSET is not whole; N later records skipped`, or
    `... it is not whole itself`. After a power cut that is usual, for writes that nobody was told are
    done, and the line says so. (The last record acknowledged has none behind it that calls it safe: if
    that one is damaged, the line is the same.)
  - `... It was on the disk once, so this is damage ... at least K records are lost, though they were
    acknowledged`: a later record says that this one was safe. So also with `it is not there`, if the header
    is gone. For that the mount looks on behind the end of the log, for 8 MiB, and as much from where the log
    starts again; damage in front of a record larger than that shows as the usual end.
  - A power cut with durability `lab` on a disk with a volatile cache may lose data that was called safe.
    Then those objects' reads fail, where before the store went back to the last whole write.
- **Way back** to a build that knows format 8: stop the OSD, `nvosd-store PATH to-format-8` (for
  nvstore PATH is `DIR/block`), and start the older build. No command of this build but `restore` may
  touch the store in between, not even `list`: each opens the store and converts it again. For
  nvosd-osd from before the maps were stored as incrementals (#134) `maps-to-old-form` is needed too, and
  comes first: `to-format-8` is always the last.
- **An older build refuses a store of format 9** with `no valid checkpoint` (nvstore: `start_shards shard
  0: no valid checkpoint`, and the mount fails with EIO). That is no damage. Do not format the device:
  start the newer build, or use the way back. From format 9 on a build that meets a newer format
  says `written by a newer build (format N)`.

### Copies of the superblock and the shard table

(`src/store/store.cc`: `copy_places()`, `find_store()`, `Store::Impl::check_copies()`.)

Without its superblock a store cannot be opened, and without the shard table
none of the device's stores can. mkfs writes both three times: at offset 0, in
the last block of the first MiB, and in the last block of all. A device with
several shards has the table in these places, and each shard's region, which
starts 1 MiB in, its superblock in the same places of its own. No checkpoint,
log or data is ever there. (BlueStore's `bluestore_bdev_label_multi` puts copies
of its label at 0, 1, 10, 100 and 1000 GiB and keeps the allocator off them;
here the superblock says where everything is, so leaving room is enough.)

- **They never change** after mkfs, so there is no newest one to look for:
  a copy that differs is damaged, or from another mkfs.
- **Which one counts**: the first, if it is good, whatever the others say.
  If not, a mount takes the one 1 MiB in, or the last, only when all of this
  holds: the first block still has our magic number and *that copy's* id (the
  store's, or for a table the device's: every mkfs makes new ones), so it is
  plainly the same block, damaged; both checkpoint slots are that store's; and
  the rest of the first MiB, which mkfs leaves empty and nothing of ours
  writes to, is still empty. All of it is read before anything is written (a
  mount writes: it replays the log and makes a checkpoint).
- **Why so strict**: copies further in outlive the store. An older build's
  mkfs does not know them, and mkswap writes one block. Without this rule a
  mount after either brought the replaced store back and wrote over the live
  data. Zeros, a block that cannot be read, or one we do not know may be
  damage or may be another owner, and the disk does not say which (a
  GPT disk with an unreadable first block can have the whole gap empty). So
  the device is refused, as it was before there were copies. A list of other
  formats, ours or libblkid's, cannot be complete and only gives a better
  message; libblkid also looks at the end of the device, where client data
  that resembles something would stop a good store.
- **A good first block is not always enough** either: sfdisk keeps the first 446
  bytes, and mdadm and ZFS leave the whole block. A store with copies is refused
  if its first block has the mark of a format we know, or if more than one block
  of the empty part is written to (one alone may be damage). A block there that
  cannot be *read* is no sign of an owner and no loss, so beside a good first
  block it stops nothing, however many there are. Where a copy is to be used
  it does: then the empty part is what the decision rests on.
- **When the operator knows** that nothing else has used the device:
  `nvosd-store PATH restore [SAVE]`.
  - Writes first blocks again from a copy. It does without the id in the first
    block, and still refuses, writing nothing, if that block has the magic
    number with another id (another store's, or the id is damaged) or the mark of
    a format we know, or if the slots or the empty part are not as the store
    left them.
  - Beside good first blocks, clears what is written in the empty part, if
    there is still a checkpoint of each store.
  - What it replaces, other than zeros, goes to the new file SAVE first, each
    block at its place on the device. Without SAVE it replaces no data. To undo:
    `dd if=SAVE of=PATH bs=4096 conv=notrunc,sparse`.
- **Messages** advise mkfs only if neither a superblock nor a copy is found.
  Else they say what is in the way, and name the blocks.
- **A mount** with a copy damaged says so on stderr and changes none.
  `nvosd-store PATH fsck repair` (and nvstore's repair) writes the bad ones
  again, one at a time. Shard 0 looks after the table.
- **mkfs** first clears the first MiB (of each shard's region too) and all
  copies, also the last one of an older store of another size, then writes the
  store, then the copies, each step on the disk before the next. A crash
  leaves the new store or none.
- **Not noticed**: a new owner that leaves the first 24 bytes, the rest of the
  first MiB and the start of both slots as they were, and that we do not know.
- **Older stores** open as before and have the first copy only: the other
  places are in use there, so repair does not add any. A new mkfs does.
  **Older builds** open and write new stores: the format is still 8, and they
  skip the fields they do not know. They do not use the copies: with the first
  one damaged they find no store until this build has written it again.
- **Space**: up to 1 MiB + 4 KiB per shard, and with several shards the same for
  the device. The smallest device is larger by this too.

Known limits:

- Cloning an object copies its omap keys through memory.
- A large read's buffer leaves the data cache when a small write replaces part
  of it (the disk blocks under that part are used again).
- An omap read inside a class method, and the listing when a PG is deleted,
  block the core for pages not in memory.
- Small overwrites spread over many objects cost more CPU than with the
  whole index in memory: each checkpoint rewrites most leaves, on the core
  that serves the commits.
- A store nearly full refuses a transaction whose changes to the index need
  more pages than are left, also a very large delete: delete in smaller ones.
  What they need is counted for the worst case, each leaf of the tree that
  changes written as two: 40000 keys all over a large omap need tens of MiB.

### Stored maps

(`src/osd/map_store.h`, `map_builder.h`, `helper.h`, `Osd::process_maps()`.)

An OSD keeps the maps of the last 200 epochs in core 0's store: its PGs go on
from the epoch each had when it stopped. A map is stored before any PG sees it.

- **Form**: the incrementals as the monitors sent them, those of a message (up
  to 40) in one commit, as omap values of `nvosd_osdmap_dir`. With them a full map
  every 50 epochs, or once the incrementals are larger than it, as the data of
  an object. A start reads the full map that the oldest epoch needs and
  applies the rest. What is older than that full map goes.
- **Large ones** (over 64 KiB, or an eighth of a log record) have an object of
  their own, with only its extents in the log and the index, so a map may be larger
  than a log record. If the store has no room for data they go into omap in
  pieces, which may use the last of the room.
- **The helper thread** (`nvosd-maps`, not on the cores' CPUs if there are others)
  decodes, applies, encodes and frees maps, one message after the other. The
  next one waits until these are stored and published. A stop waits for the message it
  works on and drops it.
- **CRC**: an incremental has the CRC of the full map it makes. As
  `ceph-osd` does, the OSD encodes its map and compares; if it differs, it asks the
  monitors for the full map (again every 5 s until a good one is there) and uses nothing
  before. Maps that come meanwhile are held, up to 32 MiB of them. If this build encodes that full map with another CRC too, it cannot
  encode as the monitors do (a cluster of mixed releases): it says so once and
  uses maps without that check, until one fits again or the monitors encode
  with other features. So such a cluster is asked for one full map, not for each. A
  map or an incremental damaged by its own CRC is never used. While the check is
  off, a map that went wrong in our memory is not noticed; so that it does not
  last, the full map stored now and then is the monitors' own, asked for when it
  is due. Ours is stored only if theirs has not come after 250 epochs.
- **Missing maps**: the monitors send each map once. `Osd::catch_up()` is the one
  place that asks for them: whenever the OSD knows of an epoch it has not (a
  message dropped or with a gap, an op (also one its client is told to keep) or a peer with a newer epoch, the
  monitors' answer to a boot), it subscribes from the epoch it has, and again after
  5 s (up to 80 s apart) until it is there.
- **A full store**: incrementals go in while anything does, those of a message one
  by one if they do not fit together. A full map with no
  room is put off; after 250 epochs without one it goes in pieces into the last of
  the room, if that leaves enough for the next 80 epochs (then older maps can
  go), tried again when there are 10 more. It is also put off while a PG log is written
  in core 0's store or waits for room there: the next map brings it once the log is in, or, if the
  monitors' own came while there was a log, one of the next 10.
  Without room for an incremental, maps older than 80 epochs go
  first. If that is not enough, the OSD stops and says why. The number of
  incrementals since the last full map has no limit: all OSDs would reach it at
  about the same time. A start with a long chain takes longer.
- **A damaged map**: the OSD names the epoch, and gets the maps from there on
  from the monitors before it loads a PG; also if it is the full map that all
  others need. If no map comes for 60 s it does not
  start.
- **In memory** are the newest `osd_map_cache_size` maps (50, as in `ceph-osd`; at
  least 1, at most 200), decoded once for all cores: about 1 MiB each with 1,000
  OSDs, 4 MiB with 4,000. A running PG goes along with each new map and needs no
  old one. For the client whose write is dropped for want of room, the OSD keeps
  which pools were full in each of the last 200 epochs. `osd_memory_target` covers the maps, as all
  that the process has.
- **Older ones stay as long as a PG may ask for them**, 200 in all at most. A PG that
  is made here starts with the map of the epoch that the message names, and goes through all after
  it. Notifies and the monitors name a new one, but a primary's log the one in which it began to
  peer, which is old if another OSD did not answer for long. Two rules cover it:
  - That primary has asked us about the PG before, and said since when its interval
    is. The maps from there on stay until the PG is here, is no longer to be, or has
    another primary.
  - Every map stays for 20 minutes after the next one came: an OSD that hung gets many at once,
    and only then what was sent to it meanwhile. And a primary that hung itself asks late; after
    `mon_osd_report_timeout` (15 minutes) it is marked down, which is a new interval.

  So many new maps within 20 minutes, or a PG that peers for long, cost the memory of up to 200.
  A PG that asks for a map that is not there is not made, nor one with a hole in the
  maps after its epoch: a change of its OSDs in there would be missing in its history. The log says
  so. No stored map is read again while the OSD runs.
- **Not covered**: a primary that hung for more than 20 minutes and 50 epochs, and was not marked down
  (`nodown`). It asks too late, and then wants its PG made from an epoch whose map has gone (with
  all 200 maps in memory, after 200 epochs). The PG is not made, and its primary waits for that until a new interval. The
  cluster log names the PG, once for each interval, and the way out: `ceph pg repeer PGID`.
- **Upgrade**: maps that older builds stored (full ones, omap of `nvosd_osdmaps`) are read
  and age out. The commit of the first new map also puts a value there that
  is no map: `nvosd-osd` of older builds decodes all of them when it starts,
  and refuses the store ("corrupt stored osdmap: ... cannot decode v=255")
  before it changes anything. (Builds from before format 9 refuse the store before
  they come to the maps, with "no valid checkpoint".)
- **The way back**: with the OSD stopped, `nvosd-store PATH maps-to-old-form` of
  this version, then `nvosd-store PATH to-format-8`, then start the older build. In this
  order: every command but `restore` makes the store format 9 again. The first one writes the last 200 maps in full
  beside the others and exchanges them in one commit, so a crash leaves a store
  that this build or the older one starts on. It is refused, and nothing
  changed, if core 0's store has no room for them (200 full maps; 100 MB with
  1,000 OSDs), if one is too large for a log record, or if one is damaged.

Not solved: a start decodes all 200 maps, and has them in memory for its first 20
minutes: about 190 MiB with 1,000 OSDs and 750 MiB with 4,000. And each core
still works out the placement of its PGs for every new map.

### Full OSDs

(`Store::Impl::have_room()`, `Store::admit()`, `Store::fullness()`,
`Osd::room_for_write()`, `src/osd/peer_room.h`, `src/osd/dropped.h`,
`src/osd/full_state.h`.)

A checkpoint writes the changed pages of the index anew while the old ones are
still in use, and must never fail for want of space. So a commit is refused
(-ENOSPC) when its data, the pages all changes since the last checkpoint may
take, and a reserve do not fit. The OSD stops when a commit fails: the PG log
and the other replicas have the write by then. Hence:

- **How full**: `Store::fullness()` is what statfs, `MOSDFull` and the failsafe
  check go by. It counts the blocks in use, less what the next checkpoint
  frees, and what the changes in memory will take in the tree (not what they take
  in memory: for small omap values that is several times as much), the reserve (1/64 of the region, 256 KiB to
  16 MiB) and as much again to spare. (BlueStore's statfs, too, counts its
  omap; its RocksDB has room of its own to compact in.) A store of 1 GiB per
  core or more says some 32 MiB per core more than it holds.
- **Room for a write**: after a client op ran and before it gets its log entry,
  the primary asks its store for room for what the op changes (a clone copies
  the omap), the log entry and the log's trim, with the spare part on top. Omap
  keys count by the leaves of the tree they fall into. The answer goes with the
  transaction and counts until it is in the index, so many PGs of a core at once
  do not get the same room. Mostly a look at the op's sizes settles it. Else the
  op waits, see below. Then it is dropped, and the OSD says that
  it is full, whatever its fullness: the client sends it again when the flags
  change. ENOSPC is for clients that would not, and for a write that only its
  size keeps out: an empty store would not hold it, or usual ones still have
  room. The full flags would hold up all the others for it, again and again.
- **Replicas**: each `MOSDRepOpReply` says how much more the replica takes from
  that PG: a quarter of its room up to the failsafe ratio, over its PGs, and
  less on a small store: full comes early enough for one more 4 MiB write from
  every PG. The primary keeps what its writes need within that. If it heard
  nothing newer than 2 s it sends one at a time, and one that needs more than the
  share goes alone; writes wait in line, so small ones do not pass that one for
  ever. To a replica that said it is full goes no write at all, of any size,
  until it says otherwise: each would come out of what the replica keeps back.
  A client that gets an answer (FULL_TRY, FULL_FORCE, which the MDS sets, and an `exec()`
  that writes, which is sent as a read) has ENOSPC at once, except if the replica says
  that a PG log is why ("PG logs of any size"); for the others the write waits until the OSD
  map says full too, and is dropped then. What a full replica said counts for 2 s. Then, and at the
  first write of an interval, the primary asks: an `MOSDRepOp` of version 0 with
  nothing in it, which the replica answers as one it has had, and asks again
  after 1 s if no answer came. The number is in `result`; `ceph-osd` and older
  builds send 0, which sets no limit, and ignore it.
- **Large writes**: one that needs more than the share, and more than a 4 MiB
  write does, does not go to the replica at all, as it could be more than there
  is. The client gets ENOSPC, also when much of the store is free (but not while a PG log
  is what makes the share small: then it waits). The OSD's log
  says what a write needs and what the PG may send, once in 30 s for each core. Data count by
  their size; a few thousand omap keys all over a large omap take 32 MiB. (If the
  primary heard nothing for 2 s it asks first.) From what fill, by the room of one
  core's store and its PGs (`never`: not even an empty store takes it):

  | Store per core | PGs per core | 8 MiB | 16 MiB | 32 MiB |
  | --- | --- | --- | --- | --- |
  | 1 GiB | 16 | 45% | never | never |
  | 1 GiB | 50 | never | never | never |
  | 10 GiB | 50 | 81% | 66% | 35% |
  | 10 GiB | 100 | 65% | 33% | never |
  | 100 GiB | 50 | 95% | 94% | 91% |
  | 100 GiB | 100 | 94% | 91% | 84% |
  | 100 GiB | 200 | 91% | 84% | 72% |
  | 1000 GiB | 100 | 97% | 96% | 96% |
  | 1000 GiB | 200 | 96% | 96% | 94% |

  A small write can be a large one: the first after a snapshot copies the object's
  omap, and counts for twice its size. With 40 MiB of omap a write of one byte needs
  80 MiB, and 16 KiB without a snapshot. On cores of 384 MiB, where a PG may send
  15 MiB, it gets ENOSPC, though the store is 15% full (#122).

- **Order after a drop**: a dropped write comes back after later ones that had
  room, being smaller say, and would undo them. So each leaves a mark, for its
  object and its client's connection, and later writes of that client to the
  object are dropped as well (deletes too; ENOSPC if the client would not send
  them again) until it is back. The client sends all it has no answer to again,
  in order, once it has seen the pool's full flag come and go. So a later write
  that it sent with a map that new does not wait either: the dropped one came
  before it, or was given up. Marks go with the connection and when the OSD is
  no longer the primary, as the client sends everything again then. Other clients
  do not wait.
- **The report**: an OSD is full, whatever part of it is used, as long as one of
  its cores has no room for a usual write from each PG, and 5 s longer. (A small
  store with many PGs gets there far below the full ratio. What the next checkpoint
  frees counts as room.) And one that dropped a
  write says so until the OSD map has shown it, though it has room by then or
  passes nearfull meanwhile, every 2 s if the message is lost: without it those
  clients would wait for ever. If the same comes back within a minute the flag
  stays longer each time, up to 32 s. Each change is a new OSD map, and makes all
  clients send their waiting writes again.
- **Logged writes**: a replica commits what its primary has logged at once, from
  the spare part and half of the reserve. Nothing waits for room there. So that it
  is there, all else that brings data leaves free one usual write from every PG, and
  the shares that this core told the primaries in the last 4 to 5 s (the 2 s that one
  counts, and the way there; kept by the second): the store's own clients, what recovery and backfill
  push or pull, and a repair (`Osd::leave_free()`). A pushed object without that room
  is refused, as below. While shares are out they stop earlier, by up to a quarter of
  what is left. If the room is not enough all the same the OSD stops, as `ceph-osd` does.
  How full a store gets (before #118, when no more than a fifth of it was kept, in
  brackets where that differs, worked out with `room_end()`). A store's size here is its
  room for data, without the log:

  | Store of a core | 30 PGs | 100 PGs | 200 PGs |
  |---|---|---|---|
  | 1 GiB | 89% | 58% (78%) | 14% (78%) |
  | 10 GiB | 97% | 96% | 91% |
  | 100 GiB | 97% | 97% | 97% |
  | 500 GiB | 97% | 97% | 97% |

  With some 230 PGs or more for each GiB it takes no data at all. An OSD whose PGs take
  more than a fifth of a store says so in its log at the start, and when PGs come.
  **After an upgrade** a small store with many PGs can be above its new end: it is full,
  takes deletes, peering and what primaries have logged, and recovery to it pauses. It
  goes on by itself once there is room, so such a PG can stay degraded until something
  is deleted.
- **Waiting for our own store**: a client's write that finds no room beside all that
  asks again every 50 ms for up to 4 s, by when the shares have run out, and each
  time the store makes what room a checkpoint can. On a store that is full it is
  refused after those 4 s. (Longer beside PG logs that are written or wait for room: "PG
  logs of any size".) Clients' writes and pushes wait in one
  line for each core (`RoomLine`), in the order they came. Only the first makes the
  store try. A smaller one goes past it if there is room for that now; during the first
  one's tries all of those together, pushes too, take no more than it needs itself, so it
  gets in. One that has to wait for a replica meanwhile holds up nobody in this line, and
  comes back to where it stood.
  The 4 s begin again when a first one gets its room: while the line moves nobody is
  refused. A write that also stood in its PG's
  line for the replicas keeps its place there meanwhile, and the PG's others wait
  behind it.
- **Accepted all the same**: deletes, peering and the PG log. A delete is what
  only removes: with a key or a client's attribute set as well it is a write. One
  exception: behind a dropped write of the same client to the object a delete is
  dropped too, or gets ENOSPC with FULL_TRY (see the order above). Near full a write
  trims 200 log entries at most. An OSD that an older build filled until it
  stopped starts, says that it is full, and takes deletes.
- **After deletes**: removed omap is free at the next checkpoint. A store makes
  one after a quiet second if objects or omaps went away, or if it is over half
  full and anything changed, and over 85% one a second while
  objects or omaps are removed.
- **Recovery and backfill, by the ratios**: a backfill is refused when the
  target's core would pass the backfillfull ratio with the bytes it and others
  under way will bring, and stops when it has passed it (`backfill_toofull`).
  The target counts for itself what it has: the primary's numbers, which come
  with each write, say that everything is there. (Omap is not in these bytes,
  as in Ceph.) Recovery stops when the map has an OSD of the PG full
  (`recovery_toofull`). Both give their reservations back and try again. A
  client's op that waits for a missing object goes on meanwhile, held here or kept by
  its client (`MOSDBackoff`): the object is tried again for it, after 100 ms to 10 s.
  Eight such tries run at a time on each core, beside each PG's own recovery, in the
  order the objects were asked for: each can have a whole object in memory. A pause
  between two tries does not count, and a try that hangs loses its turn after 3 to 6 s:
  the OSD it waits for may have died without being marked down yet, or be very slow.
  All tries together, with those that lost their turn, are 32 at most on each core. At
  that limit the next begins when one of them ends: by the answer, or when the interval
  changes, as when the OSD is marked down. An OSD whose disk never answers, but which
  still answers pings, is not marked down: until somebody stops it these tries hang, as
  all writes to its PGs do, and the clients of other PGs wait for those PGs' own recovery
  (#144).
  One whose read repair is cancelled
  with the recovery or backfill runs again, before those that wait for the object.
- **A pushed object without room**: it needs room beside the old copy, in the
  part that clients' writes may use, also when it is stored in pieces. It waits for
  that as a client's write does, up to 4 s for each piece. Then the push is refused
  to the primary, which goes on with the other objects. A read repair without room
  gives the client EIO. A small store with many PGs that an older build filled past
  the end above (58% with 100 PGs on 1 GiB) recovers only once something is deleted.
  While only refused ones are left, the PG shows `recovery_toofull` or
  `backfill_toofull`, also far below every ratio, keeps its reservations, and
  tries them again every 30 s. In a refusal the object is followed by three names
  that do not exist (two: it changed meanwhile, one: too large for the log); an
  OSD that knows only two and one takes it for too large, and waits longer from
  try to try.
- **A full OSD that misses objects** (#203) does not get out of that by itself, as with
  `ceph-osd`: recovery to it waits (`recovery_toofull`), and what it misses, a list in its
  store, takes room until the objects are there. What helps goes by what made it full, so look at
  `ceph osd df` first (tried with `scripts/full-check.sh waysout`, but for what is said below):
  - **Its use is above the full ratio**, 95%. One of these, until nothing is missing:
    - `ceph osd set-full-ratio 0.96`, then back to 0.95. The ratio must be above the use of the fullest
      OSD, and below 0.97, the failsafe ratio. It holds for the whole cluster, and clients write again, too.
    - `ceph config set osd/class:nvosd osd_debug_skip_full_check_in_recovery true`, then
      `ceph config rm osd/class:nvosd osd_debug_skip_full_check_in_recovery`: only recovery goes on. (The class
      is that of the nvosd OSDs in your cluster.) It is a developers' option: never leave it on, and **never set
      it for all OSDs**. A BlueStore OSD aborts when it gets an object above the failsafe ratio; nvosd refuses it.

    Watch `ceph osd df` meanwhile. From 97% on neither helps, only deletes, or more room (not tried).
  - **Its use is below the full ratio, and the map says `OSD_FULL` all the same**: it has too many PGs for
    its size. Neither of the two helps: the OSD itself refuses the objects, for the room it keeps for its
    PGs' writes. Remove a pool that is not needed, delete data (step `above`), or move PGs to
    other OSDs (not tried; each PG less gives 4.5 MiB on its core). The OSD's log says "PGs are many
    for a store of" only if that makes it full below some 78%.

  The second is for small stores only. With the PGs spread evenly over 8 cores that room makes an
  OSD full before the 95% from some 140 PGs on at 9.4 GB, 1100 at 100 GB, 10600 at 1 TB and
  42400 at 4 TB (worked out with `room_end()`; `mon_max_pg_per_osd` is 500). An object that is
  missing takes some 320 bytes with a name of 100 bytes, and 8.2 KB with one of 2 KiB: the name is in it
  twice, and an entry of more than 4 KiB has blocks of its own, here two. (Measured on a test store, with
  10000 and 5000 of them.) With up to 1200 PGs, one outage leaves some 340000 at most if one other OSD is the
  primary of all of them, and up to 40000 more for each further one (`--resent-log-entries`). With more PGs it
  can be more, as each keeps at least 250 log entries (`osd_min_pg_log_entries`): 10600 PGs, 2.65 million.
  340000 are 0.11% of 100 GB and 0.011% of 1 TB, with names of 2 KiB 2.8% and 0.28%. A backfill begins with
  none. Several outages with no recovery between them can leave more.
- **Pushes that are too old**: when the primary stops a recovery or backfill, in
  the same interval too, what the target is still storing of it is dropped. The
  object may be deleted by the time it would be in place.

Not covered: new PGs beyond what a checkpoint's header holds
(`colls_fit()`), and an OSD map larger than 16 KiB when only deletes still
fit.

## Replication and peering

- Peering uses Ceph's `PeeringState` unchanged; we implement
  `PeeringListener` (writes go through our store as Transactions).
- Replica messages are Ceph's own (`MOSDRepOp` / `MOSDRepOpReply`), so the
  later step to mixed PGs with classic OSDs keeps the same wire format.
- Copies of a PG on OSDs that no longer serve it go once the PG is clean and that
  is on the primary's disk (`osd/strays.h`), if it is still clean and in the same
  interval then. While copies are missing or incomplete, none goes. An OSD that
  is down at that time is told when it comes back and says that it has a copy;
  once, as long as it stays up. What comes for a PG while the last transaction of
  its removal is on its way (a query, a notify, a create) waits for that, and then
  finds no PG.
- A recovery, backfill or scrub reply is taken only by a request that still
  waits for it: it repeats the epoch the request carried (`min_epoch`,
  `query_epoch`) or, for a scrub map, the request's message id (tid).
  Anything else is late and dropped.
- An OSD that turns out not to have an object it should have is marked as
  missing it (as Ceph does): recovery asks the next one, and gives it a copy
  afterwards. The object is unfound when none is left; recovery goes on when
  an OSD that has it turns up. An OSD that has the object but could not read
  it is not marked, unlike in Ceph: when only such are left, recovery
  asks them again every 30 s. Client ops on the object wait until then
  ("Unfound objects").
- Client ops on one object run in the order they came, also those that wait
  (for the PG, or for the object while a shard misses it, or for the end of the
  chunk that a scrub reads, if they write to it) and those that an interval
  change cancels, which start again: each keeps its number, and later ones wait
  for it (`osd/held.h`).
- An op waits only before it begins; from then on it lets nothing overtake it.
  So scrub holds the writes that come for its chunk, waits for those that have
  begun, and reads. A read is held only behind such a write to its object;
  notify acks and pings of watches not even then. A write waits for one chunk,
  not for the scrub: 64 names (heads and clones), or one object with all its
  clones, as a chunk never ends between a clone and its head. A read that repairs
  its copy waits for the chunk too, but not while scrub still waits for a write
  to the same object: that one may be behind it.
- A watch belongs to the newest connection on which its client asked for it
  (`osd/watch.h`): a WATCH, UNWATCH or ping that takes effect late, because its
  write took long to commit, changes nothing about it. One case is left: the
  client has ended the watch on the newer connection, or on the same one, before
  a late WATCH takes effect, and the OSD still takes the connection of that one
  for open. The watch is back then, and notifies wait for it, until it has not
  been pinged for its timeout (30 s by default). To see that, the OSD would have
  to remember ended watches for as long as a write can take.
- **Client writes have limits** (`osd/write_limits.h`), checked before the PG
  log or a replica sees the write. Those of `ceph-osd`, with its error codes:
  `osd_max_write_size` (EMSGSIZE), `osd_max_object_size` (EFBIG),
  `osd_max_attr_size` (EFBIG), `osd_max_attr_name_len`, and the lengths of
  object names and namespaces (ENAMETOOLONG). And one of ours: a transaction
  is one record in the store's log, at most a quarter of it, and an OSD that
  cannot commit has to stop. So the omap, xattrs, names and extents that a
  message writes, also through class methods, may take 12 MiB of log
  (EMSGSIZE). Also ours: WRITESAME and ZERO, whose data the client does not
  send, make at most `osd_max_object_size` bytes together in a message, and one
  WRITESAME at most `osd_max_write_size` (EMSGSIZE). The room in the log is
  worked out for the worst case, a log entry for each block of data. A clone's
  entry only names its source. For this to hold on every replica no OSD runs
  with a log below 64 MiB per core: mkfs makes none, and an OSD with an older,
  smaller store does not start (one of 256 MiB per core or less; make it
  again). And a write trims at most 10000 entries of the PG log,
  also with a larger `osd_pg_log_trim_max`: the next ones trim the rest.
- **An object can be larger than that**, as clients write its omap bit by bit.
  Recovery and backfill then store it under a temporary name in several
  transactions, and the last one puts it in place of the old copy (and marks it
  recovered). The pieces are committed one after another, for one push at a time
  on each core, while the PG goes on with client writes to other objects. They
  touch nothing but the temporary object: if one finds no space, or the PG
  changes meanwhile, that object is removed and the old copy stays. After a crash
  the next start removes it. This takes room for both copies for a while: an OSD
  without it refuses the object. The last, small transaction
  may use what the store keeps back (see "Full OSDs").
- **An object that an OSD cannot store** has a single omap value or xattr that
  its log does not take, written before there were limits on OSDs with larger
  logs; or the OSD has no room for it beside the old copy (of any size). The OSD says so in the cluster log and to the primary (a push reply
  that older builds do not take for one: they wait, as before, until the PG's
  OSDs change). The primary goes on with the other objects and tries this one
  again every 30 s if there was no room; else after 30 s, then after twice as
  long each time, up to 8 minutes; at once in a new interval, and within 30 s
  after a write to the object. In a recovery, client ops on it wait, as for an
  unfound object. In a backfill they run, and the target gets their log entries
  only, as for any object that it does not have yet; it is not taken for
  complete before it has all. A repair leaves the error. The way out is a
  larger store for that OSD, or, during a backfill, to remove the value; not if
  a clone has it, too: snapshots are trimmed only once the PG is clean.
- **Misplaced and degraded objects** (`PG::target_has()`): the counts fall while a PG is copied,
  after each group of up to 8 objects, also for what the primary itself was missing. Ceph's
  `PeeringState` counts, from what each OSD has; for a backfill target we tell it, since targets
  are filled one after the other. When a backfill stops, what the target has after
  `last_backfill` counts no more, as it goes on from there. A target is told only of objects
  through `last_backfill`, with each write and each batch: it keeps these statistics, and a
  later primary goes by them. (One that a build before this left half full says that it has
  all objects: too few are shown as misplaced until its backfill has ended. So does one
  that was away in the middle of its backfill, by what clients deleted before `last_backfill`
  meanwhile; what they made there is shown until the end. Its log tells what to copy, but not
  what clones the target had, so it is not counted; as in Ceph.)
- **The cluster's flags** (`osd/map_flags.h`), as in `ceph-osd`. The primary looks at
  them before each next piece of work: what is on its way ends, and it goes on with
  the map that unsets the flag. `PeeringState` does nothing of it.
  - `norecover` holds recovery *and* backfill, `nobackfill` backfill, `norebalance`
    backfill of PGs that are not degraded. (Looked at for each target: once the PG was
    degraded while one is filled, that one goes on to its end; the next one may be held.) A PG that is held back stays `recovering` or
    `backfilling` and keeps its reservations. An object that a client's op waits for is
    recovered all the same.
  - `noscrub` and `nodeep-scrub`, of the cluster or of the pool: periodic scrubs do not
    begin, and one that runs is given up at its next chunk; it is still due, and begins
    anew. Each is for its own kind: `noscrub` leaves deep scrubs alone. Scrubs and
    repairs that somebody asked for run.
  - `nosnaptrim`: clones stay, and the snapshot is not marked purged.
  - Only the two for scrub exist for a pool. Not shown, with or without the flag: the PG
    states `snaptrim` and `snaptrim_wait`.
- **Compression options** (`osd/no_compression.h`) do nothing here. The monitors take
  `ceph osd pool set POOL compression_mode force` for any pool. Writes go on, are stored
  uncompressed, and get no error. What the operator sees:
  - `NVOSD_NO_COMPRESSION` in `ceph health detail`, a warning with a line for each OSD that
    leads PGs of the pool: the pool, its options, and the command that ends it. It goes when
    the options do, or with `compression_mode none` (or `compression_algorithm none`). Mode and
    algorithm are taken away with `unset`, the numbers with 0. An OSD can have such a warning by any name
    (`osd_stat_t::os_alerts`); the manager's summary says only how many OSDs have it. The line of
    an OSD that is down stays as it was until that OSD is back, out or removed: the manager keeps
    its last report, as for BlueStore's warnings.
  - One line in the cluster log for each setting, from the primary of the pool's first PG, and
    one in the log of each OSD that leads PGs of it. Not with each map; again when the
    setting changes, and when an OSD starts.
  - The same warning, and a line in the OSD's own log, for `bluestore_compression_*` options
    that the OSD was given in `ceph.conf` or by `ceph config` and that are not at their default,
    if `bluestore_compression_mode` is one of them. With mode `none`, the default, nobody asks for
    compression, and the others mean nothing.
- **`pg_num`** (`osd/pg_num_notice.h`) must not change: nvosd does not split or merge PGs yet
  (#15), and the monitors ask no OSD.
  - `NVOSD_PG_NUM` in `ceph health detail`, with a line in the cluster log and in the OSD's, as for
    compression options: for a pool whose autoscaler is on, whose `pg_num` is to change, or grew.
    The pool flag `nopgchange` ends the first two for good: the monitors then refuse a change, the
    manager's too.
  - **Growing cannot be refused.** The new PGs stay `unknown`, ops on their objects hang, and
    `pg_num` cannot be set back: the manager merges only PGs that are clean. The objects are still
    in the store, under the PG they came from. An OSD that starts later knows such a PG by the split
    bits of its collection, which are those of the smaller `pg_num`: any copy it has, also one that
    stays when the PG has moved, as the copies made after that have the new bits.
  - A PG of a pool that grew still has its children's objects. If it moves to another OSD, that one
    gets only what is the PG's by the new `pg_num`; so the old copy is not removed ("our copy
    stays" in the log) until the pool is deleted. Not so in a store from before collections were
    kept: it has no split bits for its old PGs. There the copy goes, its children's objects stay in
    the store without a PG, and after a restart nothing tells that the pool grew.
  - **Shrinking is refused.** The monitors announce each merge (`pg_num_pending`), and both PGs take
    no writes until their OSDs are ready. Each nvosd OSD that has one of the two answers "not ready",
    at most a second later, and the monitors drop the attempt. The manager tries again, so ops on
    these two PGs wait a moment again and again until somebody sets `pg_num` back. Meanwhile the
    manager lowers `pgp_num`, and raises it again in steps after that. `nopgchange` stops this as
    well, so a pool with the flag whose `pgp_num` is not at its target is warned of, too. Not if
    `pg_num` is not at its target either: the way out is to take the flag away for a while, and the
    manager would then go on to change `pg_num`.
- **The cluster log** (`osd/cluster_log.h`): what a PG says of damaged, unreadable and unfound
  objects, and what the OSD says of itself, goes to the monitors as in `ceph-osd` (`ceph -w`,
  `ceph log last`), and warnings and errors also to the OSD's own log. A core only queues its
  message; the monitor session's thread sends them, within a second. They are kept until the
  monitors have them, also while there is no session, 1000 at most.
  - At most 100 at once and then ten a second, for warnings and errors, and as many of the
    others. The sum of a scrub and what the health watch says are not held to that, and have the
    last 100 of the 1000 to themselves. What is left out is counted, and the count is in the
    cluster log.
  - What a lost session took with it is sent again. An answer of the monitors counts only for what
    it is surely for: MonClient may deliver a message from before the new session first. A message
    can be in the cluster log twice, as with `ceph-osd`: the monitors know only the last 50 again.
    So no more than 50 are on their way at once, unless no answer comes for 5 s.
  - Nothing is sent before the start of the session is over: until then the cluster's fsid may not be
    known (if `ceph.conf` has none), and the monitors drop what has another one, without an answer.
  - A clean stop waits until the monitors have the last ones, 2 s at most. Without monitors it
    takes up to 7 s, with the 5 s for being marked down, and the time to close the stores.
- **What a PG's statistics count** (`osd/pg_stats.h`), so `rados df`, `ceph df` and pool quotas:
  as in ceph-osd, all objects that are stored. A clone is an object and counts in `num_object_clones`,
  too; so does what is left of a deleted object that has clones (`num_whiteouts`). Of a clone
  `num_bytes` has what it does not share. The primary counts with each write and trim, the
  replicas take its numbers.
  - Every scrub counts again, and corrects them. That is a line in the OSD's log. Only if the
    scrub also found damaged objects is it an error in the cluster log, and left to a repair.
  - Builds before this counted only the objects that clients see and their bytes. After an upgrade the
    clones that are there are missing until each PG's next scrub, once a day by default. Until then
    its writes and trims go on counting as before, only what clients see, as nobody can tell which clones
    were counted. A PG's statistics have a mark once all is counted (`dirty_stats_invalid`, which
    is true here: nothing counts `num_objects_dirty`). No format changes; older builds hand it on. From
    then on a pool with snapshots shows more objects and bytes than before, which can reach a quota that
    it did not reach.
  - **No way back for the numbers:** an older build never takes a counted clone out again, not in a trim, a
    scrub or a repair. After a downgrade such pools show too much for good, and can reach a quota with
    space free. The same goes for a PG that was counted while an older OSD is its primary, so during a rolling
    upgrade, and for an upgrade after a downgrade; there a scrub by this build puts it right.
  - A rollback leaves what the newest clone and the head still share, as in ceph-osd. Older builds forgot
    all of it. Such clones count in full, and `listsnaps` shows them so, until they are trimmed.
  - `num_objects_omap`, `num_omap_keys` and `num_omap_bytes` (the values) are those of the last deep
    scrub. In ceph-osd the first of them goes with each write; here a write does not
    know whether an object's last key goes. There is no warning about objects with much omap.
- **Which PG is scrubbed next** (`osd/scrub_turn.h`): each core scrubs one PG at a time.
  What somebody asked for comes first, repairs before scrubs, each in the order they came;
  then the periodic scrub that is due for longest. After eight requests in a row one periodic
  scrub goes first, if any is due. Repairs that keep coming do hold up scrubs that were asked for.
  - A periodic one that is given up goes to the back. A stamp in the future (a clock was set
    back) counts as due for longest: one scrub puts it right.
  - A request for a PG that is not clean waits for that, and holds nobody up; one that comes
    while a scrub runs begins after it. When the PG's interval changes meanwhile, it begins
    again, behind the others of its kind: three tries in all.
  - A request is dropped after the third, and when another OSD is the PG's primary (by the map
    that the mgr had when it sent it, or a newer one). The cluster log says so, as an error, and
    to ask for it again; not when the pool was deleted. It is not kept over a restart.
    So is a request whose PG is not here (yet) once that map has come.
  - At most one begins a second on each core: with an interval of fewer seconds than a core has
    PGs, all get their turn, but less often than that.
- Ack only after **all** replicas in the acting set are durable (Ceph's
  rule). No quorum acks: they break the PG log guarantees.
- Later (M5), without changing the on-disk format:
  - **Client fan-out**: our client library sends the write to all replicas
    and the primary only orders it; saves one network trip.
  - **RDMA** for replica traffic, then one-sided writes into the replica's
    log.

### PG logs of any size

A PG's log, missing set and info are the omap of one object, and change with
the writes they are about, in one transaction. A transaction is one record of
the store's log and takes at most a quarter of it (`Store::max_record()`, 16 MiB
with the smallest log). A client's write is far below that. Peering is not: an
OSD that was away merges thousands of entries, and with names of 2 KiB each
takes up to 7 KiB, three times the name in the log and the missing set. 7000
such objects, with the default options, were 40 MiB in one transaction. The
store refused it and the OSD stopped, at each start again (#99).

BlueStore has no such limit (RocksDB takes the batch, a large one goes to
several log blocks), so Ceph writes the log with one transaction
(`PGLog::write_log_and_missing`, which says what is dirty), and relies on it. We
keep that rule, and do it in several (`src/store/staged.h`):

1. The object as it is to be is made under another name, by transactions of up
   to 2 MiB: what the old one has and the change does not touch, then the change.
2. One small transaction removes the old object, renames the new one (a rename
   copies nothing), and has all else that the change is about: objects written
   or removed, the collection.

- *A crash* leaves the old log or the new one, with the info, missing set and
  objects that belong to it. What is left under the other name goes at the next
  start. Without space it is refused in step 1, and the old log is there.
- *Others beside it*: from when such a log begins until it ends, or is given up (one of 1 MiB
  or more also while it is tried in one transaction), what it still has to write counts as three times its bytes (`Store::staged_left()`), and
  clients, recovery and repair leave that free. The old entries that stay are written again, so
  they count, too. How many bytes that is must be read first. That takes longer the more there
  is, 220 to 250 ms for 24 MB that are not in memory. Until then they count as about all that they can
  be: three times the index, its pages and its changes in memory (`Store::staged_unknown()`).
  The second copy has the same entries, so its pages take no more, and that is so for all logs that
  read at a time together. (The count once they are read can be somewhat higher: a page has what
  its keys begin with only once, the count has each key whole.) A write that does not fit beside that looks again every 10 ms, starts
  no checkpoint, and for the first in line about none of this counts as its time. Primaries' shares go without it: they are
  promises, which the log leaves free, and if it is refused for them they are all told. Of the
  logs in line behind it only what each adds in the end counts, and once what the largest takes meanwhile. It is off the shares that
  primaries are told, too. They wait for it, and that wait does not run out: only when there is
  no room besides the log are they refused after 4 s. (One that gets an answer waits 30 s at
  most, `kLogsWritten`.) It is no part of `Store::fullness()`, so the OSD does not say it is
  full for it. But what a log has written so far does count there, so beside a log the failsafe
  ratio refuses no write: it waits for room like the others. That holds until a checkpoint has
  taken in what the log wrote, also one that was refused or given up: until then the old pages
  and the new ones count. The log's end starts that checkpoint (`Store::log_settles()`; not on a
  store at most half full: there only a write just above its PG's share could be refused for it).
  Before, recovery could take the room
  of a log that had enough when it began.
- *At another primary*: while a log is written on a replica's core, waits there, or has just ended, the share it
  tells is small or nothing, and the answer says why (`net::kRepBehindLog`). No write is refused for that: a
  large one waits at the primary, and so does one whose client gets an answer. The latter gets
  ENOSPC 30 s after it came to the OSD, or once that is 7 s ago and the map has the replica as
  full. If a log then waits on the primary's own core it can take up to 7 s more. All writes
  that wait hold their share of the budget for clients' messages ("The budget"; 256 messages for
  the OSD): when so many wait, no other client's op is read before one of them ends. These look
  every 50 ms, have no place in the PG's line, and the PG's others pass them. Usual writes wait
  in line, as for any replica that says "full", and the PG's later ones behind them. The answer of an older build does
  not say it: refused at once, as before.
- *Others beside one that waits* (see "Then the PG waits"): it counts in the same way, with
  the old entries that its last try has read, and of several what each adds, and once what the
  largest takes meanwhile, or
  clients and recovery would take what deletes free, bit by bit, and it would never have
  enough. A client's write to the core's own store that would have room but for that log is
  not refused before the log has waited 7 s: until then it may wait only for shares to run
  out, and the full flag stops the clients of all OSDs. But it waits 7 s at most in all. Then
  it is dropped until the flag has come and gone, also a large one; with FULL_TRY it gets
  ENOSPC. Pushes are refused after 4 s.
- *A full store* (#126): nothing is kept free for the second log. It takes room beside
  the first, with the list of divergent objects, and for twice the index as it then is
  (what the store keeps for a checkpoint). That is much more than the log: 6000 divergent
  objects, a transaction of some 50 MiB, were refused with 105 MiB free. So on a store as
  full as clients may fill it, a log too large for one record can find no space. That
  takes a log over a quarter of the core's store log: long object names with small cores
  or 16 and more. 10,000 entries with names of 2 KiB fit in one record of the default
  store log.
- *What it leaves free*: the store's slack, and what this core has promised to other primaries
  in the last 4 to 5 s (`Staged::leave`), a usual write for each at least. A replica must commit what its primary has logged, and takes it from there: the
  OSD stopped when the second log had used it up. So a log that can wait is refused with a
  little more space free than it would fit in, also if it goes in one record. The switch, the
  removals, and what takes a log's place when its PG is removed may take the slack. It does
  not leave one write free for every PG, as clients and recovery do: it would find no
  room on any store that clients have filled. But a primary that heard a share longer ago, and
  has written nothing since, may still send one write by it: that is left free as well, for
  all of them, until it is told "full" or the interval is over. (For a fifth of the store at
  most before #118: such writes could then find no room.) A log that does not fit beside
  those waits, all are told, and it goes in some 5 s later. So it does with so many PGs that
  their writes would take more than the whole store: that never keeps a log out for longer.
  The OSD says so once in its log. While it waits the core promises nothing new, so
  the promises run out, and it is tried again then: some 5 s later.
- *Then the PG waits* (`LogWait` in `src/osd/pg_commits.h`), at most 2 minutes from its
  first refusal. The same transaction is tried again when there is more room, once a
  minute, and at the end. Nothing in memory goes back for it: to all others it is a
  commit that takes long, and what counts as on the disk is only told after a commit. The
  PG's later transactions wait behind it, so a new interval gives it no more time. The OSD
  says that it is full once that takes 7 s (OSD_FULL), so clients stop filling it. A PG log
  waits only for space; any other commit that fails stops the OSD.
- *Smaller logs* (#140): those below 1 MiB, from some 16 KiB up, wait in the same way. When an
  OSD comes back, many PGs write theirs at once: on a full core of 256 MiB, 96 of 100 such
  logs were refused. They may take half of the store's slack at once, and all of it
  with the last try at the end of the 2 minutes. Nothing is reserved for them, and none is
  written in several steps for want of space. What is smaller is a few entries, and
  stops the OSD if there is no room for it, as before.
- *The primaries hear it at once*: when the first log of a core starts to wait, the core sends
  the primary of each of its other PGs (those that are backfilled to it, too) an answer without
  a write that says "full". One that had written nothing for some time would else send one more
  write by an old share. Older builds take it as the answer that it is.
- *Why not for ever*: a PG is active once all its OSDs have the log. An OSD that is up and
  waits keeps the PG out of service on all of them; one that is down does not. So at the
  end it says why, has itself marked down, and stops.
- *How long the PG can be without service for this*: the 2 minutes, and some seconds until the OSD is
  marked down and the others have peered, 124 s for the slowest client in `pg-log-check.sh fullprimary`. If room
  comes earlier, until up to 5 s after that. The clients' reads and writes wait and get no error, whether
  the OSD is the PG's primary or a replica. As the primary it is rare: by default an OSD that is more than 100
  objects behind is not the primary before it has them (`osd_force_auth_primary_missing_objects`,
  `osd_async_recovery_min_cost`), and gets its log as a replica.
- *The next start* on a store still full does not boot (a note in the store,
  `src/osd/short_note.h`): each boot would cost the PG 2 minutes more, and have the monitors
  wait `mon_osd_down_out_interval` anew, so that the copies are never made elsewhere. It runs, stays down,
  and boots once there is room. For a log from 1 MiB up that is what it takes in several
  transactions, if that is less than in one: with long names the bound for one can be more than the
  store has (#213). That is three times what it has, with the old keys that stay, and also room for its
  largest transaction besides what is there by then: each is let in by such a bound, too. Should
  a log be refused all the same after such a boot, the next note asks for an eighth more than the last
  one, so the OSD does not boot and stop without end. To have it give up its PGs, which makes room:
  `ceph osd add-noin N`; once it is out, it boots, and they are removed. Then `ceph osd rm-noin N` and
  `ceph osd in N`. (Neither helps while the OSD has a PG that it cannot load, see below.) An older build does not know the note, and boots. The note counts no PG
  that is not in the store any more, nor one whose log has changed since. There is
  none if the log went in and only removals that belong to it found no space: the next
  start goes on with these.
- *Several OSDs full at once*: if they stopped and stay down, PGs with too few OSDs left are
  not active, no client can delete in them, and nothing makes room by itself. `noin` and `out`
  do not help either, as nobody else can take the PGs. Then start them with
  `nvosd-osd --boot-without-room`, for that one start (the note stays until the logs are in
  or there is room; it does not help an OSD that has a PG which it cannot load). The PGs whose logs need no room are served at once: delete in them with
  `rados --force-full`, or whole pools, from the first minute on. The logs that wait are tried again
  as room comes. An OSD that has none after 2 minutes stops again: start it again so, and go on
  deleting.
- *The PG is removed while its log waits*: that would wait for the room it makes. So
  the log and all behind it, with the first step of the removal, go in as one, without the
  log's entries. Should a new interval end the removal, all of the log is written again.
- *Several PGs*: an OSD mostly diverges in all its PGs. Each would have its second
  log before the first one switches, and they would refuse each other, at each
  start again. So large logs of a core are written one at a time, removals included
  (`Store::staged_turn()`); only PGs with a large log wait for each other.
- *Divergent objects* to remove can be too many for step 2. Then their names go
  in a list, made like the log; it counts from step 2 on and is worked off in
  batches, also after a crash, and on a store that is full by then (smaller
  batches). Until that is done the PG info lacks its version
  key, so that no older build takes the PG for complete.
- *Little space*: the store keeps room for the next checkpoint by the number of
  entries a commit changes, up to twice its index. So when twice the index as it
  will be does not fit, steps take 512 KiB at most, and objects are always removed
  by the list. (With 5000 divergent objects of the longest names, a core of
  256 MiB was refused at 51% full.) 7600 such objects then need 93% of that core.
- *Order*: the PG's later transactions wait until it is done (`PgCommits`);
  other PGs go on. What waits counts for the store's room as if it were being
  committed (`Store::announce()`), or others would take it. Not behind a PG log
  that may wait: that would have to leave the room free, and while it waits for some, so would the
  deletes that make it.
- *Formats*: none changes. An older build reads the log, old or new. It ignores
  a half made one, which takes space until a newer build starts. Only when an OSD
  is killed while it works off a list is there no way back at once: an older
  build does not load the PG ("incomplete PG info"), then fails to make it again,
  and its OSD stops, at each start. Start the newer build once, then go back.
  A store from before collections were kept lets the older build make the PG
  again; the list then no longer counts, and the newer build drops it.
- *What fits in one record* still goes in one: only the store knows how large it
  is, so it is asked first. (`Txn::record_bound()` is a bound, and high for large
  writes to an object with a long name.)

Other transactions that are no client's: backfill removes what the primary does
not have, as many objects at once as a record takes (that was any number, and
stopped an OSD in the same way); the removal of a PG or a pool takes 1000 at most, whatever
`osd_target_transaction_size` says, and fewer on a store with little room, down to one. What is
left of a deleted pool goes at the start; if there is no room even for that, it is tried
again every 5 s. Snap trim is one object with its clones. An
OSD map is one value: one of more than 16 MiB does not fit in the smallest log and
stops the OSD (noted on #11).

### Limits for clients

What clients make an OSD hold is limited, however many there are and whatever
their PGs do. This is for connections of clients only, as their key says: OSDs,
monitors and managers never wait for clients (`net/msgr2.h`, `ClientLimits`).

| What | Limit | At the limit |
| --- | --- | --- |
| Messages received, until they are freed | `osd_client_message_cap` (256) and `osd_client_message_size_cap` (500 MB) for the OSD, all cores; 0: none. Read every second | connections are not read from; first come, first served |
| One message, all of its segments together | half of `osd_client_message_size_cap`, but at least `osd_max_write_size` and 16 MiB: 250 MB as it comes. Without a cap 256 MiB, or that if it is more. Seen in the frame's preamble, before there is memory for it | an op whose data is too much gets EMSGSIZE, as from `ceph-osd`, from whichever OSD it reached. Its data is read and checked, for the connection has to go on after it, but in one buffer of 256 KiB, and it counts for that (`read_too_long()`). Any other message, an op whose other parts are too much, and one from an old client that knows msgr2.0 only: the connection is closed. Both with a line in the log (one in 10 s for the OSD, all cores; those of other OSDs are counted apart, so that no client keeps them out of the log). A write over `osd_max_write_size` and within this is read, and refused in its PG |
| Replies a client has not read | 64 MiB for each; for all of a core, its part of the size cap, except those with less than 64 KiB | that client is not read from. Notifies come without being asked for: with more than 64 MiB of those queued, it is closed at the next one |
| A client whose machine takes (acknowledges) no byte of what is sent to it, or that stops in the middle of a message | 60 s | closed |
| Notifies that wait for watchers | 64 MiB of payloads and answers and 16384 notifies, on each core | the notifier gets EBUSY |

- **The budget** (`net/client_budget.h`). A message takes its share once its
  frame's preamble has told its size, before there is a buffer for it, and the
  share goes back when the message is freed: answered, refused, dropped or
  cancelled, there is no way around it. So an op counts wherever it waits. The
  data that a read asks for counts from the start. One message counts for
  half of the cap at most, however large it is. Each core keeps a small stock of
  shares, so that cores do not write one counter for every message (from 33
  cores on, with the usual cap of 256 messages, there is too little for that);
  when somebody has to wait, all stocks go back.
- **OSDs, monitors and managers** may send messages of just under 4 GiB, all segments
  together: a push has an object whole, with its omap and all of its clones, so that a
  smaller limit could keep an object from ever being recovered. In secure mode one segment
  has less than 2 GiB, whoever sends it: it is decrypted by one call, whose length is an
  `int`. So there a push with 2 GiB or more of data does not get through, and the object
  is not recovered; it needs pushes in parts, or a segment read into several buffers. An
  OSD's own session with the monitors and the manager is Ceph's messenger, and has none of
  these limits; nobody can connect to it. Frames that are no messages have at most
  4 KiB in a segment, from anybody, from the end of the authentication on.
- **One PG does not use it all** (`osd/backoff.h`). With half of the budget in
  use, or when a message waits for it, a client whose op has to wait (for the PG
  to be active, an object that a shard misses, or a map) is told to keep its ops
  for that PG or object: Ceph's `MOSDBackoff`. Those held here are dropped. As
  soon as a message has to wait, the same is done for all that is held already.
  When they can run, or the PG is another OSD's, the client is told to go on, and
  sends all of them again in their order; but only after it has acknowledged the
  first message, else ops sent before that would get between them. This also
  keeps room for the messages that held ops wait for: a notify's acks, or the
  unlock by a lock's owner. A held op that is fenced already is refused then. One
  that the client keeps is looked at when it comes again, as in `ceph-osd`: by the
  blocklist as it is then. Ops that wait for a scrub are held: that ends by itself.
- **While our copy of the PG is removed**, and we are its primary again: held ops keep
  their share, and clients keep waiting, until the PG is made again and active. If it
  goes to another OSD before that, the ops are dropped with that map, and the clients
  may go on.
- **Backoffs are limited, too**: 64 for objects of one PG for each client. Then it
  is told to wait with the whole PG, until half of those objects are there.
- **Never both kinds.** Ceph's client looks at one backoff only for an op. With one
  for the PG and others for its objects it would send ops that it was told to keep,
  and a new write could run before an older one came again. So before the one for a
  PG, whether for their number or because the PG stopped serving, those for its
  objects are ended; only the OSD remembers the objects.
- **An op that runs** when its client is told to wait may succeed, but not start
  again: if the interval changed under it, it is dropped, even when the client may go
  on by then. The client sends it again, after older ones that were dropped. One that
  still waits for its object is dropped, and one that fails gets no answer: the client
  may have sent it again by then, and that copy could run after the answer that it
  failed.
- **With writes dropped for want of room** (`osd/dropped.h`). Ceph's client that may
  go on sends all it has for the PG or object, also what the pool's full flag holds
  back. If there is no room for such a write, no other flag has to come: later ones
  of the client to the object are dropped until it is back, or until one comes with a
  newer map than it had (then the client gave it up). `osd_dropped_test` runs both
  together against a model of the client.
- **A write that is in the PG log already** when its client is told to keep it, and that
  is dropped before it is looked up there, keeps its entry until it is back: "Writes sent
  again after an interval change".
- **Watches** of a client that was told to wait, and has acknowledged it, do not time
  out while it is connected: it keeps its pings, too.
- **A closed connection** takes its held ops with it, also those that wait for a
  map that never comes. A client that hangs up while it is not read from is
  noticed within 2 s, one that is idle and whose host is gone by TCP keepalive (90 s).
- **A client that waits for its share** may be gone without our seeing it: the end of
  its stream can be behind data that has no room here, and all behind it in the line
  would wait for it. So it is sent an ACK of what was handled in each round of
  `watch_peer()` (2 s), one at a time; if it has hung up, its kernel answers with a
  reset, and the next round closes the connection: after about 4 s at most. One whose
  host is gone, or cut off, takes nothing, and is closed after the 60 s of the table, not
  the 90 s of keepalive, which does not ask while something is under way. The same goes
  for a client that is there but reads nothing of its replies for 60 s while it waits:
  its receive buffer is full, and takes no ACK either. It connects again and sends its
  ops again, at the end of the line; nothing is lost. One that reads slowly stays.

A client that reads extremely slowly can still count as stalled: its machine
acknowledges more only once a good part of its receive buffer is free, and that
must happen within the 60 s.

Not limited by this: a message larger than half of the cap takes more memory than
it counts for; replies whose size the op does not say (omap, class methods), until
they are in the send queue; 64 KiB of receive buffer for each connection; and what is held for clients that do not know backoffs (older than
Luminous) can use up the budget, though no more than that.

### Writes sent again after an interval change
A client that has no answer to a write sends it again when the PG's interval changes. If it
was applied, its request id is in the PG log, and it is answered from there. But all the
client's older unanswered writes come before it, and other clients write too. When these were
more than the log holds, its entry was trimmed by the time it came, and it was applied
twice: a doubled append (#131). `ceph-osd` has the same gap: its `dups` reach back
`osd_pg_log_dups_tracked` versions (3000), those in the log included.

So the primary does not trim what may be asked for (`osd/resent.h`). Its replicas trim what
it trims, so the entries are on every OSD's disk, and after a restart, or with another
primary, they are found in the log and held anew. The store's format does not change.

- **From when a PG is active,** the entries of every client in the log stay, from its
  oldest on. Clients send in the order of their request numbers, on a new connection too. So
  a client is done when a write came over the connection that is open now, sent with a
  map of this interval, with the number of its newest entry or a later one, and it is
  owed nothing.
- **Owed** is a write up to that number that came, but was dropped before it was looked up (its client
  is told to wait, the store is full), or whose answer is not sent, or was sent less than
  2 s ago. When the connection is gone, the client starts anew. Dropped while an earlier copy of
  it still waits here (for the PG, or of a connection that is gone) counts too: that one may run. It
  counts over a change as well, though the log has no entry of it yet.
- **Of several copies** of a write the last one that was sent counts, as the client ignores the
  answers to the others. So these end no wait for it, though they may come in between: a client can be
  ahead of us by two changes, and each copy waits here for its map. One that waits for a map is owed
  from then on: we may not know yet of the change for which it was sent. And so is a write whose client
  was told to wait while it ran, and may go on before the answer: it has sent it again. (Not if the
  later copy is here already and has found the entry. If it found none it can have to wait after that,
  and is then looked up again.)
- **A copy from before the change** that still runs says only that the client sends that
  write again. So that it learns of the change, a client whose op came with an older map is sent
  the maps it lacks, as by `ceph-osd` (`osd/map_share.h`): once for each connection and
  epoch, at most `osd_map_message_max` maps (40) and `osd_map_message_max_bytes`, and only the
  newest `osd_map_share_max_epochs` (40). If that is not all, the client asks the monitors. A
  client whose op waits here when the PG goes to another OSD is sent them too: it may send nothing more. One
  that never gets the map is not waited for longer than one of which nothing comes. While the client's map pauses writes, or the pool is full, no later write counts.
- **A client of which nothing comes** is waited for `--resent-wait-s` (120): one with
  unanswered writes sends them as soon as it has the map. The same time holds for a dropped
  write once its client may go on: it can have given it up. Not waited for at all: a
  blocklisted client, once we know its connection; and one whose last answer this OSD, the primary
  before too, sent over 30 s ago on a connection that is still open and has taken all. Otherwise
  one idle client is enough to let the log grow for that long.
- **Limit:** `--resent-log-entries` (40000) more entries than usual, about, in all PGs that an
  OSD is primary of. At the limit the oldest go, whoever's they are, and the others stay. A client whose
  entries are all gone, and that is owed nothing, is not waited for any more. One has
  some 750 bytes in memory and 215 on the disk, with names as RBD's: 30 MB for the OSD's own,
  and more for those that it holds as a replica. (300,000 would be 224 MB.) They count until
  they are trimmed: up to 200 with each write, or 200 a second when none come. What a log
  had beyond the usual length before the change does not count, up to as much again: the
  usual length falls when an OSD gets more PGs.
- **Recovery:** while entries are held, an OSD that was away for longer than the usual log reaches
  can still recover from the log, and needs no backfill.
- **Room:** what is held must not be what fills a store, as writes stand still for room when it is nearly
  full. So each PG may hold only a part of what is free for usual writes ("A full OSD"): 1/16 of it, divided by the
  PGs of the core. It goes by the bytes of the entries, with their names, and by the store that has the least,
  the primary's or a replica's. From 75% full on, on any of them, or with less than 18 MiB for each PG of a core,
  nothing is held. With 215 bytes for each entry and stores half full, by estimate:

  | Store of a core | PGs | Held for each PG |
  |---|---|---|
  | 100 GiB | 50 | all 40000 |
  | 10 GiB | 50 | 20000 |
  | 2 GiB | 20 | 10000 |

  When the limit falls, 200 entries at most go with each write, or each second. What was let go is
  not taken again before the store is less than 70% full and the limit is twice what it was then, also not after
  another change: else a fill that goes up and down around the limit would write and trim the same entries
  over and over. In numbers that is well below 70%, as the room is counted up to where usual writes begin to wait (93 to 97%
  full): let go at 75%, a PG holds again below some 53 to 57%, and what clients that only might come had, let go at 70%,
  below some 43 to 47%. In between it has its usual log, and so the gap above. Only the running OSD knows this:
  after a restart the limits begin anew. The limit is worked out once a second. A replica says in its replies whether
  it is 70 or 75% full; an older build does not, and counts by its share of room, or not at all if it does not tell that.
- **Who goes first:** clients that only might come, before those that send their writes again now. As a log is trimmed from its
  oldest entry on, that is a choice between PGs, not within one. A PG counts as one with a client that sends for the first
  5 s after a change, and as long as a client that has come is not done, or is owed something. Others hold nothing from
  70% full on, and get no more than three quarters of `--resent-log-entries`; once all hold more than that, they let go.
- When an entry goes that a client may ask for, the OSD's log says so, once in each interval, with
  the reason. With either option at 0 nothing is held.
- **Trimming without a write:** the primary trims, and tells its replicas once, with a message that
  has a new meaning, though no new form: `MOSDPGUpdateLogMissing` without entries and with request
  number 0. No answer comes, and it is not sent again. A replica that skips it (it misses objects,
  is short of room, or its connection was just cut) keeps the longer log until the PG's
  next write: for a PG that nobody writes to that can be for good.
- **Upgrades:** an older build as a replica answers that message, which the primary ignores, and trims
  with the next write. One that is primary trims as before, so the gap is there until all OSDs are
  upgraded. An older build that is started on a store with a long log trims it with its first writes.

Not solved: an answer that is lost, more writes than the log holds after it, and only then
an interval change, or a new connection. Nothing tells an OSD that an answer arrived, so the
same is true of an answer that is lost more than 2 s after it was sent, and of a client that
was stopped for longer than 30 s and has not read what its machine has for it. And with the fan-out of
our own client (`net/fanout.h`): a write that the replicas answered counts as answered, also if the
answer of one is lost and then the interval changes, or if the client was told to wait meanwhile, and
hears that it may go on before the answer of a replica, which comes over another connection.

### Prior versions

A log entry has the version its object had before the write (`prior_version`), 0
if there was none. Peering reads it when an OSD comes back with writes that no
other has: 0 means that the object came to be with them and goes, anything else
is the version to recover. Until #113 we wrote the version of the PG's last write
there, of whatever object. A new object was then looked for on OSDs that never
had it, and the PG was never clean; an object written twice stopped the primary
at an assertion of Ceph's merge.

The first entry of an object that only returning OSDs have must say the same on
all of them, or the primary stops (`MissingLoc`). So nobody works the value out
from its own log: the primary takes it from the object, as Ceph does, and all keep
what it sent.

- *Format*: the version of an object's last write (`eversion_t`, 12 bytes) is in
  its attribute `@mtime`, behind the time (8 bytes). Each write sets it anew. The
  length says which form it is: 8 bytes, without a version, or 20. Anything else,
  none at all, or a version that cannot be, is damage: writes to the object are
  refused with EIO, its snapshots are not trimmed (its PG tries again each minute),
  both are reported, and a repair takes another copy, never a damaged one, also if
  there are only two. If the primary's copy is damaged and another one too, the first
  repair mends the primary's, and says that it takes a second one for the other.
  Recovery and backfill copy a damaged attribute as it is, since there may be no other
  copy: scrub finds it, and a repair is for that. The data can still be read. It costs 12 bytes for each object and clone, in
  the index and in the record and the replicas' message of each write.
- *Not an attribute of its own*: a build before #113 would leave that as it is while
  it writes the object, and it would be wrong from then on. `@mtime` it writes
  whole, with 8 bytes: the version is not known, but never wrong.
- *Objects without a version*, last written by an older build: the primary takes
  the version of the object's last entry in its log, which is the right one. If that
  is trimmed, it takes the log's tail: the object may be older, but not newer. A
  version too low would do harm: an OSD that is behind would count as a source of the
  object, and recovery would bring back old data. As the primary sends the value, it
  is the same in all logs. The next write ends this; nothing is converted.
- *It goes with the object*: a whiteout keeps it, a clone has the one its head
  had, a rollback gives the head a new one, and recovery, backfill and scrub's repair
  send all attributes as they are. So copies of an object never have two forms: one
  transaction or one copy made them, also with OSDs of both builds. Scrub therefore
  compares the attribute as any other, and a difference is a real one.
- *An old copy of the PG* on an OSD that no longer serves it can be the only one to
  take such an object from. It goes only once the PG is clean, and that is when no
  OSD misses anything: what a merge leaves different is in the missing set
  (`osd_prior_test`), and a version that nobody has keeps the PG from being clean.
- *Divergent objects go with their clones.* A clone made by a write has no entry
  of its own, so nothing else would remove it. The others' come with the head.

Logs may still have entries of older builds, and first writes to objects without
a version. Two rules deal with them (`src/osd/prior_version.h`); for right entries
they change nothing:

- *Before a log is rewound*, a returning OSD's own or the primary's copy of a
  peer's: among the entries after the last common one, each names the object's
  entry before it, which is what Ceph asserts. The object's first one there stays
  as it was sent, and entries up to the last common one are never touched.
- *A log that was never trimmed*, when it is loaded: an object's first entry made it,
  and gets 0.

*Going back*: an older build reads and writes such objects and logs, and this one can
take over again, any number of times (`pg-log-check.sh back`). Its maps must have the
old form each time, and its store format 8 (`nvosd-store PATH maps-to-old-form`, then
`to-format-8`, "Stored maps"). The logs it finds are
right where this build wrote them.

*OSDs of both builds in a PG* can be written to and recover. What an older build
writes as the primary is wrong as it was. When an OSD comes back with writes that
no other has, and an older build wrote an object twice among them, then an OSD of
the older build that merges that log stops: the returning one, or an older
primary. It did so before #113. With this build on both, it does not, but for the first case below.

*Not solved*, all for logs or objects of older builds only:

- Two OSDs come back at once that need different versions of an object: an older
  build made the divergent entry of one of them, or the entry names a log's tail. The
  primary stops, as it did before #113, and again at each start. Only both at once is
  a problem, and no OSD has to be made again: stop one of the two, let the other
  recover, then start the first.
- An object made by a write that only a lost OSD has, in a log that was trimmed (or
  after a delete that all have): nobody can tell that it was new. It is looked for
  for ever, and the PG is not clean. No OSD stops for it, and no object is given up.
- The prior version, or the log's tail in its place, can itself be one that no other
  OSD got to. The object is then unfound until the others have written something and
  the PG peers again.
- A PG that an older build has left stalled stays so, since the missing object is
  written down with it: make the OSD that misses it again, empty.

### Unfound objects

An object is unfound when the PG's log names a version of it that no OSD in reach
has. Reads and writes of it wait. Its PG shows `recovery_unfound`, and does not
backfill.

**An OSD that came back too late** (#132). While the only OSD with the newest copies is
away, clients write on. Once the PG's log has been trimmed past the end of that OSD's
log, its log is of no use when it comes back: it is taken for backfill, from the start.
In Ceph that is a dead end. Nobody looks for the objects on it, as its log says
nothing of them any more; backfill would write over them, but waits for the unfound
ones; and to take the OSD out again does not help, since the PG's info on its disk
was reset when it joined.

- The primary says so, in its log and in the cluster log, with where the OSD's log
  ends and where its own begins.
- Backfill has not touched the objects, so they are still on the OSD's disk. The
  primary asks for them there (`osd/unfound.h`, `not_backfilled()`): each
  OSD, once in an interval, for each unfound object that a backfill of it has not
  reached. It takes a copy only if the version written with the object is the one
  that is missing. A version is given once in a PG, so it is the same object, with its
  clones. Nothing is to be done by hand: start the OSD, and do not make it anew. It can
  run an older build; the primary cannot. It need not be in the PG: one that was marked
  out, or is no longer a backfill target, is asked too when it comes up.
- Objects last written by a build before #113 do not say their version, and are not
  taken. For these the OSD has to come back before its log is too old: raise
  `osd_target_pg_log_entries_per_osd` and `osd_max_pg_log_entries` while it is away.

**To give them up**, when the OSD that has them is gone for good, as with Ceph:

```
ceph osd lost ID --yes-i-really-mean-it         # it will not come back
ceph pg PGID mark_unfound_lost revert|delete    # or: ceph tell PGID mark_unfound_lost ...
```

`revert` goes back to the newest older copy on the PG's OSDs, and deletes an object that
has none; `delete` deletes all. The checks and answers are Ceph's, and so are the log
entries (`LOST_REVERT`, `LOST_DELETE`), sent to the PG's OSDs with Ceph's
`MOSDPGUpdateLogMissing`. The rest is recovery, which goes on from the log after
a restart or with another primary. The client's key needs `allow *` for the OSDs. What is
different from Ceph:

- An object goes, or goes back, with its clones: recovery handles them as one
  everywhere. A snapshot taken after the older copy shows that copy.
- The older copy comes back without the clones whose snapshots were deleted and trimmed while
  the OSD with it was away (`src/osd/purged_snaps.h`). The OSD map does not list these
  snapshots any more, so nothing would trim the clones. The primary asks the monitors, with
  the message that `ceph-osd` sends when it boots (`MMonGetPurgedSnaps`), and removes the
  clones in the transaction that takes the copy back. Ceph takes them back, and a later scrub
  of its snapshot index has them trimmed. While the monitors do not answer the object is not
  recovered; nothing else waits for that, and their answer starts it again. (They are not asked
  in a pool that never had a snapshot, nor for a copy of the primary's own that has no clones.)
  A deleted object that was kept for such clones only is deleted, by an entry in the log once
  no OSD misses it. If the primary stops before that, the next scrub of the PG finds it, or the
  next trim. Clones that a revert of an older build brought back stay.
- One command at a time runs in a PG. The `ceph` tool sends a second one again until the
  first is done.
- While the PG is not active the answer is `EBUSY`, not "no unfound objects".
- An OSD of the PG with a build that does not know the message would drop it, and its
  log would lack the entries. So the primary asks first; without an answer in
  5 s nothing is changed (`EOPNOTSUPP`, with the OSD's number).
- As long as an OSD that came back late has not been asked for all objects, the answer is
  the one for sources that were not probed.
- Nothing is reverted before every OSD of the PG has the log entries on its disk. In Ceph
  a primary that dies before that can lose its older copy.
- If the older copy turns out not to be there, or cannot be read, another OSD's is taken.
  If there is none, the object is unfound again. The command can be repeated, and takes
  the next older one. So it can if the entry was trimmed from
  the log before the object was recovered and the PG has a new interval since; in the same one
  the primary remembers it.
- `list_unfound` and `query` are not there.

The PG's number of objects and bytes is only right again after a scrub, which counts them.

### Connections between OSDs

`PeeringState` and the PG code count on Ceph's lossless connections: what an
OSD sends to another arrives, once and in order, or the peer is marked down and
the PG has a new interval. Until #8 our connections were lossy, as a client's
are. After a reset only the primary's replica ops were sent again; a lost
notify, log, push, scan or scrub map left the PG waiting until its next
interval. There were two ways to mend that:

| | A session that outlives its connections (chosen) | A resend path for each kind of message |
| --- | --- | --- |
| Where | Once, in the messenger (`net/session.h`, `osd/peers.cc`) | In peering, recovery, backfill, scrub, and the replica's replies: about twenty kinds of message, and each new one |
| Peering | `PeeringState` stays as it is in Ceph | Its events may not come twice or out of order, so it needs its own numbers and duplicate checks: a change to Ceph's code |
| Detecting a loss | The receiver says how far it got | A timeout for each kind, too short under load or too long to wait for |
| Duplicates | Dropped by sequence number | Each handler must recognise them |
| Cost | Sent messages are kept until acknowledged; a small ACK frame per 64 messages, 1 MiB or 100 ms | None while nothing fails |
| Testing | One place, where the connection can be cut at every byte | Every kind, at every step |

How it works:

- What the PGs send to a peer, replies included, goes out on a connection that
  the sender made. So there is one session per direction and per sending core,
  and two OSDs that connect to each other at the same moment do not collide.
- The sender keeps each message until it is acknowledged. After a reset it
  connects again, at once and then every 100 ms to 1 s, and the receiver says
  how far it got (msgr2's `SESSION_RECONNECT`). An idle connection is made
  again only when there is something to send.
- The receiver's cores share the sessions, since any of them may serve the next
  connection. That one takes the session over and closes the last one, also
  when nobody noticed that the last one was dead.
- Messages for one PG run in the order they were sent, also when the session
  moves to another core between two of them (which happens when the two OSDs
  have different numbers of cores). A core runs a message at once if the PG is
  its own, and else `post()`s it to the PG's core, in both cases with the
  session locked. Taking the session over needs the same lock, and from then on
  the old connection adds nothing, not even what it has already received. So
  the old core is done with message N, run or posted, before the new one can
  have N+1. What keeps the order from there on:

  | The PG's core is | N was | N+1 is | Kept by |
  | --- | --- | --- | --- |
  | the old one | run at once | posted | the lock: N has run before the takeover |
  | the new one | posted | run at once | the new core first runs what was posted to it before the takeover, and only then answers the handshake and reads (`run_posted_first`) |
  | a third one | posted | posted | the lock and the queue: N was posted first, and posts run in their order |
  | both, the session stays | run at once | run at once | one connection takes over from another on the same core, one after the other |

  Several takeovers in a row are the same: whatever an earlier core had, it ran
  or posted before the last one got the lock. The same holds when a new session
  replaces the last one of its sender.
- A session is with one process: the address has its nonce. An OSD that has
  restarted gets nothing that was meant for the one before it.
- The sender drops what it holds when its map says that the peer is down or
  has moved, or that it came up again itself. The PGs have a new interval then.
- Only an OSD that authenticated with its own key is granted a session.
- Heartbeats stay lossy: a late ping is worth nothing.
- A message that does not decode is logged and skipped. Sent again it would be
  the same, and hold up all that follow.

Upgrades: an OSD asks for a session with a flag in msgr2's ident frame that
older builds ignore. To and from those, connections are lossy as before, and
the primary sends its replica ops again; so the hangs of #8 can still happen
until all OSDs are upgraded. Nothing on the disk changes, and going back to an
older build is possible.

A connection is served on the core its peer's port names, `(port / 2) % cores`
(`net::port_core`); a peer's core binds such a port. Builds before it used
`port % cores`, which put clients only on even cores (Linux gives `connect()`
even ports), and with 2 cores all on core 0. While builds are mixed, a peer's
connection may land on another core than its own: its messages go to the PG's
core as they do between OSDs with different numbers of cores, one hop more
until both are upgraded.

Limits:

- What is held for a peer that cannot be reached, but is up in the map, has no
  limit of its own. The clients' ops in flight bound it, and it is freed when
  the peer is marked down.
- A connection that dies without a reset is noticed only when TCP gives up, or
  when missed heartbeats get the peer marked down.
- If the receiver no longer has the session while both are up, what was held is
  lost, and only replica ops are sent again. It forgets a session only after 15
  minutes without a connection, and then only if its map does not have the
  sender at that address.

`nvosd-osd --inject-socket-failures N` cuts connections between OSDs, one in N
times that it reads or writes one (Ceph's `ms_inject_socket_failures`). It is
off by default, and for tests only.

### The slowest writes

`ceph tell osd.N` takes four of ceph-osd's commands, and answers with the same fields:

| Command | Shows |
| --- | --- |
| `dump_historic_ops` | the slowest writes of the last ten minutes, in the order they came |
| `dump_historic_ops_by_duration` | the same, the slowest first |
| `dump_historic_slow_ops` | the last ones that took 10 s or more |
| `dump_ops_in_flight` | what is under way now, reads too |

Each write has its events with their times:

- `initiated`: its message was received. If it was held: `waiting for a newer map`, `waiting for the PG`,
  or what else it waited for.
- `reached_pg`, `started` (it has its object), `sub_op_sent`, `op_commit` (our store),
  `sub_op_commit_rec from osd.N` for each replica, `commit_sent`. The replica whose answer came last is
  the one the client waited for: its own history has the same write, under the same request id.
- `store: ...`: when the commit began, was applied, written and durable, and when it first waited for
  something. `tags` say for what, how often and how long: `turn_wait` (the commits before it),
  `index_miss`, `space_wait`, `log_wait`, `memory_wait` (`src/store/commit_track.h`).

A record belongs to its op (`AcceptedOp`, `ReplicaOp`; `src/osd/op_history.h`). When the op goes away,
however it ended, the record is offered to its core's history, which copies it only if it is slow enough to be kept.
An op that starts again after a new interval stays one record, with the store's part of the last try. The
same request sent again is another op, with a record of its own. The cores share nothing: the core of the
command's connection asks each for its own, and the last to answer puts them together.

The options are Ceph's, and are looked at once a second: `osd_op_history_size` (20),
`osd_op_history_duration` (600 s), `osd_op_history_slow_op_size` (20), `osd_op_history_slow_op_threshold`
(10 s), and `osd_enable_op_tracker`; with that one off nothing is recorded, and the commands say so. What is
different from ceph-osd:

- Only through `ceph tell`, with a key that has `allow *`: there is no admin socket (`ceph daemon`) yet.
- The history has writes only. The commands take no filters.
- When the machine's clock is set back, ops that come in the next second look older than they are. (Ceph's
  do too.)

With `nvstore` in `ceph-osd` it is the other way round: the commands are `ceph-osd`'s, and the store adds its
events to them (NVSTORE.md, "Threads").

### A disk that does not answer

A dying disk may give no error, just nothing. Until #144 the OSD then went on answering
heartbeats, and the writes of all PGs it has a copy of hung without an end: commits
complete in order, so one lost write is enough. Now a thread of its own
(`osd/health.h`) looks each second at what the cores show of their I/O
(`rt/io_sign.h`). It is not a core's work: that may be stuck in the kernel.

| After | Ceph's option | What happens |
| --- | --- | --- |
| 15 s | `osd_op_thread_timeout` | Said in the log and the cluster log. No answer to heartbeats, so the others report the OSD and the monitors mark it down, about 35 to 45 s after the disk stopped; it does not boot meanwhile |
| 150 s | `osd_op_thread_suicide_timeout` | Said again. The OSD asks the monitors to mark it down, and aborts |

Both are read at each look, so `ceph config set` works at once; 0 turns either off.

- **Slow is not dead.** The age of an I/O says little: 256 of 4 MiB take a disk of
  60 MB/s 17 s. It hangs if for the oldest one nothing at all was answered for the time
  (silence), or if one sent that much later was answered (overtaken: this one is lost).
  A flush may be overtaken for 4 times as long, though not past the second time: writes
  go on beside a large one. Neither overload nor a checkpoint looks like that. The same
  goes for a call that waits for the disk itself, also `io_submit` on a full queue: it
  gets 1 MiB at a time, and answers are taken in between.
- **In doubt, for the OSD.** To end a healthy one is the worst this can do, on all hosts
  at once. An I/O is without an answer only up to the time when its core surely looked
  for answers: a busy core, or a late look of ours, says nothing about the disk. That
  makes it a second later. A random test runs the rule against a model of an OSD.
- **A core that stands still** for as long counts as well, as in Ceph, but not while the
  OSD starts or stops: opening a store may take a core longer. I/O counts from the first
  read, so an OSD that is started again on its dead disk says so and ends too.
- **We were stopped** (SIGSTOP, a paused machine): the times begin anew.
- **It answers again**: so do we, and reports are taken back. If we were marked down, we
  boot once the disk has answered for the first time again, 15 s: when it has answered an
  I/O that was sent after that time. For that we read a block each second. So a disk that
  hangs in turns does not take the OSD up and down. Nor do we boot while a flush is
  overtaken for longer than that, though it may take 4 times as long. If the first time is
  changed meanwhile, the shorter one counts. The log says how often it was.
- **Two OSDs**: the monitors want two others to report an OSD
  (`mon_osd_min_down_reporters`), and there is only one. Clients wait until the end, when
  the OSD asks for it itself. `osd_op_thread_suicide_timeout` can be made shorter there.
  It does not ask earlier, as `ceph-osd` does not: two others are to agree first.
- **Why it asks before it ends**: the kernel waits for I/O under way when a process ends,
  before it closes its connections. So the process can stay for as long as the kernel
  gives the disk, and a new one finds the store in use.
- **The log may be on that disk too.** So it comes last, from a thread of its own that is
  waited for one second, and 10 s after the end began the process exits whatever happens.
- **Applying a map** waits for the store. Heartbeats and the request to be marked down
  do not: they need neither the new map nor, at the end, a core.

`ceph-osd` measures its op threads. Those wait for reads; writes and flushes are for
other threads, which it does not watch, and where an op thread waits for BlueStore's
queue the times are off. Here each I/O counts.

Not done: `ceph-osd` stops when it was marked down 6 times in 10 minutes
(`osd_max_markdown_count`); `nvstore` in `ceph-osd` has only what that measures; a core
that stands still for less than seconds is #102.

`nvosd-osd --inject-hung-io FILE` holds I/O back, for `scripts/hung-check.sh` and `scripts/flags-check.sh`.

### PGs that cannot be loaded

At its start an OSD loads the PGs that are in its stores. If one cannot be loaded, **the OSD runs, but does not boot**: it is
down for the cluster (`src/osd/not_loaded.h`). This happens when

- the PG's info or epoch is missing, its info, log or epoch cannot be read, or its info is of too old a form,
- its collection is there without the object that has its info and log,
- there is no osdmap for its epoch, nor a later one that has its pool,
- it is in the store of another core than the one that is to have it.

A PG whose pool is deleted does not count: its objects are purged. Nor does what a removal by a build before #114 could leave in a store from before collections
were kept: the PG's epoch and info, written once more after the end, with no log and no object, clone or piece of a recovery. Exactly that is as no PG, with a line in the OSD's log.

*Not seen*: a log whose entries are missing. It cannot be told from an empty one: after a split a sound log may have no entry between its tail and its head.

- *Why*: builds before this one went on without the PG, and answered that it is empty (#241). A primary that hears this
  goes on without the writes that only this OSD may still have. Told to make the PG, the OSD aborted, or, on a store from
  before collections were kept, could make a new PG over the old one. To be up and give no answer is no way out: the primary asks each OSD that is up
  and waits for it, so the PG would be inactive even with two good copies elsewhere. With the OSD down, the PG goes on where the other copies
  suffice, and waits ("down") where a write may be only here. `ceph-osd` aborts in the same cases (it skips a PG whose epoch it cannot
  read, though). The price is the same, too: all PGs of this OSD miss a copy until it boots, or until they are
  made elsewhere after `mon_osd_down_out_interval`.
- *When it is down*: after a clean stop at once. After a crash the newest map may still have the OSD up at its old address. Then its PGs are inactive until other OSDs have
  reported it: after `osd_heartbeat_grace` (20 s) with enough reporters (`mon_osd_min_down_reporters`, 2, from different hosts), else, in a small cluster or if all died at
  once, after up to `mon_osd_report_timeout` (15 minutes). `ceph-osd` that aborts at its start has the same wait. `ceph osd down N` ends it at once.
- *What stays as it is*: nothing is removed for good while such a PG is there, on any core: no objects of deleted pools, and none of a loaded PG
  that is to go. Snapshots are trimmed, and objects recovered and scrubbed, only by an OSD that is up.
- *The osdmaps stay, too* (`Osd::look_ahead()`): no newer one is stored, and none reaches the loaded PGs, as if the process did not run. So a later start
  goes on from the map that the OSD had, asks the monitors for all since, and the PG learns who may have had writes in between. (Stored maps are
  trimmed to about 200. If they went on, the PG would start with a much later one, and could go active without the writes of an OSD that had it meanwhile.)
  The monitors keep their maps back to when all PGs were last clean, so it takes no space here. Newer maps are followed in memory, one at a time, for one thing: once the pools of all
  such PGs are deleted, the OSD goes on by itself, from the map that it had. If some of them do not come or cannot be read, it asks for the newest full map.
  Such an answer may come late, when the OSD already goes on. A full map that is further on than the next one is taken, then as always, only if the monitors' oldest map, which the message names, is
  not before it. Else the OSD asks for what is between. (If a message does not name it, the OSD asks once from its own map, and takes what comes.)
  A PG whose epoch is later than the newest stored map does not get its map, then, by waiting or by another start. A sound
  store has no such PG, as a map is stored before any PG goes on to it.
- *If the PG's map is already gone at a start*, because an older build ran on without the PG and dropped it, the PG starts with the oldest map that is there, as before. What is in
  between is not known then, and a write that only another OSD has can be missed. The cluster log has a warning that names the PG and both epochs. It can also come after a long time down for which the
  monitors had no maps any more; then it does no harm. Which of the two it is, the oldest map of the monitors would tell: if that is not later than the PG's epoch, what is between is
  still there, and matters. The OSD does not ask yet (#250).
- *How it is seen*: `ceph osd tree` shows the OSD down though its process runs. The cluster log (`ceph log last`) has an error for each PG,
  "osd.N stays down: pg P is in its store, but cannot be loaded: REASON"; at most 10 for the OSD, the last with the number of the others. They come when all cores have looked at their PGs. The OSD's own log has
  all of them. Without a connection to the monitors at that moment the lines wait in the OSD, and are sent once there is one. If the monitors cannot be
  reached at the start at all, the OSD ends after 30 s with an error, before it looks at its PGs: then only its own log says anything.
- *After an upgrade an OSD that used to start may stay down.* It had such a PG before, and nobody was told. So upgrade one OSD at a time, and wait
  until it is up and the PGs are clean before the next. To know it beforehand, look in the OSD's log at its last start for "cannot load", "skipped" and
  "found in the store of core". Do not go back to the older build to get the OSD up: it would say again that the PG is empty.
- *What to do*: if the cause can be put right (the device, the right build), do that and start the OSD again; the PG is loaded as before.
  Not so with "no osdmap for its epoch": the newest maps in the store are lost, and there is no way to put them back.
  Otherwise leave it down until the PGs that it had are `active+clean` on other OSDs (`ceph osd out N` starts that at once), then remove the OSD and make it
  anew. If a PG is `down` or `incomplete` without this OSD, its data may be only here: do not format the device, and do not use `ceph osd lost`, before
  all else has been tried. There is no option to boot in spite of such a PG:
  `--boot-without-room`, and out with `noin` (see "The next start", on a store still full, above), help against missing room only.
- *If the PG's pool is deleted* while the OSD stays down, the PG no longer counts. With the last one gone the OSD boots.

### Fencing after an upgrade

Builds before #86 did not refuse blocklisted clients, and stored the address of
the client's socket (`IP:port/0`) in locks instead of the client's own
(`IP:0/nonce`).

**Fencing works only once all OSDs are upgraded.** One that still runs an older
build refuses nobody, and it is the primary of some of an image's objects.

A lock with an old address would fence nobody: librbd blocklists what the lock
says. So:

- The address is replaced in the stored lock as soon as its owner registers a
  watch on the object or changes the lock's cookie. librbd does so by itself,
  seconds after the OSD's restart. It is a write like any other: in the watch's
  own transaction, in the PG log, allowed by the caps that a watch needs.
- Until then `get_info` shows the owner's address if it watches the object, else
  a blank one. librbd does not break such a lock (EBUSY inside; the client that
  wants it goes on waiting), as it could not fence the owner; nor should krbd,
  which checks the same (not tried). `rbd lock rm` fails too (EINVAL).

The price: **the lock of an owner that died before the upgrade, or never came
back after it, has to be removed by hand.** Fence the owner first, unless it is
certain that its host is down:

```
rbd lock ls POOL/IMAGE         # Locker: client.4123, ID: "auto 1234...",
                               # Address: (unrecognized address family 0)/0
ceph tell mon.\* sessions      # the one with "global_id": 4123: its "addrs",
                               # here "addr": "10.0.0.5:0", "nonce": 77
ceph osd blocklist add 10.0.0.5:0/77 86400
rbd lock rm --rbd-blocklist-on-break-lock=false POOL/IMAGE "auto 1234..." client.4123
```

The entry ends after the time given (in seconds; without one, after an hour:
`mon_osd_blocklist_default_expire`), and a client that was only frozen writes
again from then on. End the old client, or its host, before that. If the nonce
is 0, the entry is for all clients on that IP.

A client that is not among the sessions may still live: the monitors forget one
that is frozen or cut off after some minutes. The stored lock says on which host
it ran; make sure there that it does not any more:

```
rados -p POOL getxattr rbd_header.IMAGE_ID lock.rbd_lock > lock
ceph-dencoder type rados::cls::lock::lock_info_t import lock decode dump_json
```

The option of `rbd lock rm` says that it is to blocklist nobody.

rbd-mirror has such a lock too, for its leader, on the object
`rbd_mirror_leader` of each mirrored pool. If the daemon that was the leader
died before the upgrade, the others go on waiting and there is no new leader.
Fence the old one as above, then remove its lock with `rados` (`rbd lock` is for
images only); another daemon becomes the leader by itself:

```
rados -p POOL lock info rbd_mirror_leader rbd_lock     # "name": "client.4123", "cookie": "auto 1234..."
rados -p POOL lock break rbd_mirror_leader rbd_lock client.4123 --lock-cookie "auto 1234..."
```

(The commands were tried on such a lock, rbd-mirror itself was not.) Locks that
end by themselves (with a duration) do so as before.

## Testing correctness

- **Deterministic simulation**: disk, network, clock and randomness are
  interfaces. In simulation, many OSDs run in one process on one thread,
  with seeded faults: lost and reordered messages, crashes at any I/O,
  torn writes, slow disks. Every failure replays from its seed.
- **Crash tests on real devices**: kill -9 and power-cut emulation at
  random points, then check that all acknowledged writes survive.
- **Interop tests**: a real Ceph cluster (mons, mgr, librbd, fio
  `verify`) with our OSDs, made by localceph.
- **Sanitizers and fuzzing**: ASan/UBSan/TSan builds in CI; fuzz every
  decoder of network and disk input.

## Milestones

| | Scope | Proves |
|---|---|---|
| M0 | Build against pinned Ceph; msgr2 + cephx to mons (Ceph's `MonClient`); get osdmap; CRUSH placement matches `ceph osd map` and `osdmaptool` | We build and link against Ceph and see the cluster as it does |
| M1 | One OSD, one core, size 1: coroutine event loop, our io_uring msgr2 server, io_uring store (log + inline data), `MOSDOp` write/read | 4K QD1 latency vs BlueStore, size 1 |
| M2 | Boot, heartbeats, `PeeringState` for clean start, replicas sent first, size 3, many cores | **4K QD1 replicated latency vs BlueStore** |
| M3 | omap, xattrs, watch/notify, object-class host with stock `cls_rbd` / `cls_lock` | librbd and fio on RBD, a VM boots |
| M4 | Full peering, recovery, backfill, scrub; simulation and crash tests pass | No acknowledged write is ever lost |
| M5 | Client fan-out, RDMA replica traffic | Below the primary-copy latency floor |

Decision point after M2: if the replicated 4K latency is not clearly
better than BlueStore, stop and find out why before M3.

## Risks

- **Ceph's internal APIs change** between releases; reused code expects
  Ceph's threading and context. Mitigation: pin a release, keep reuse
  behind a thin layer, rebase per release.
- **Reused code on the hot path** (`bufferlist`, message decode) may
  allocate or use atomics too much. Mitigation: measure in M1; per-core
  allocators; replace pieces that cost.
- **Hot PGs** limited to one core (a known problem in croit's design,
  now FlashStore; see the comparison above).
  Mitigation: measure early; PG-to-core rebalancing.
- **Crimson overlap**: same language, same reuse. What makes us different
  is the narrow scope (PLP NVMe, replicated, RBD first), our own store and
  no Seastar. If that difference does not show in M2's numbers, stop.
- **Memory safety in C++**: a bug corrupts data. Mitigation: simulation,
  sanitizers, fuzzing, checksums on every block.

## Open questions

- Name of the project (working name `nvosd`, repo `~/workspace/nvosd`).
- Hardware for M1/M2: hosts, PLP NVMe models, NIC speed, RDMA.
