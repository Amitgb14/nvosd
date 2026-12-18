# A Ceph OSD for NVMe: design

Status: draft for discussion, 2026-12-16. Working name: **the OSD** (name
to be chosen).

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
CephFS, RGW pools, cache tiering, msgr v1, compression.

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
| Object classes | `src/objclass/objclass.h` API, `src/cls/*` | Load the stock `libcls_rbd.so`, `libcls_lock.so` |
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
- **OSDMap**: core 0 receives it and publishes an immutable copy per epoch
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
- **B-tree**: one per shard; holds collections, object metadata (onodes),
  xattrs, omap, extent maps, PG log and info, allocator state. Updated in
  memory, written at checkpoints; the log is replayed after a crash.
- **Checksums**: crc32c per 4K block, checked on every read; a mismatch is
  an error the PG recovers from a replica (and scrub repairs).
- **Space**: reserves so peering and deletes can still run when the device
  is full.

Open: B-tree page size and cache sizing; whether checkpoint writes need
their own NVMe queue to keep them away from the hot path.

## Replication and peering

- Peering uses Ceph's `PeeringState` unchanged; we implement
  `PeeringListener` (writes go through our store as Transactions).
- Replica messages are Ceph's own (`MOSDRepOp` / `MOSDRepOpReply`), so the
  later step to mixed PGs with classic OSDs keeps the same wire format.
- Ack only after **all** replicas in the acting set are durable (Ceph's
  rule). No quorum acks: they break the PG log guarantees.
- Later (M5), without changing the on-disk format:
  - **Client fan-out**: our client library sends the write to all replicas
    and the primary only orders it; saves one network trip.
  - **RDMA** for replica traffic, then one-sided writes into the replica's
    log.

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
- **Hot PGs** limited to one core (a known problem in croit's design).
  Mitigation: measure early; PG-to-core rebalancing.
- **Crimson overlap**: same language, same reuse. What makes us different
  is the narrow scope (PLP NVMe, replicated, RBD first), our own store and
  no Seastar. If that difference does not show in M2's numbers, stop.
- **Memory safety in C++**: a bug corrupts data. Mitigation: simulation,
  sanitizers, fuzzing, checksums on every block.

## Open questions

- Name of the project (working name `nvosd`, repo `~/workspace/nvosd`).
- Hardware for M1/M2: hosts, PLP NVMe models, NIC speed, RDMA.
