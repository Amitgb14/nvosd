# Changelog

Each release of nvosd, newest first. The version is `project(VERSION)` in
`CMakeLists.txt`, with the pre-release label `NVOSD_PRERELEASE` ("beta");
`nvosd-osd --version` and `ceph osd metadata` show it with the commit built
from, e.g. `0.0.1-beta (b1d6c29692)`.

## 0.0.1-beta (unreleased)

The first version for testers. Lab software: do not keep data on it that you
cannot lose. Built against Ceph v21.2.0. What is built, and how, is in
`docs/DESIGN.md`; this is the short list.

### What it is

- A whole OSD daemon, `nvosd-osd`, for NVMe, not a backend inside
  `ceph-osd`. Monitors, managers and clients see an ordinary OSD.
- One reactor thread per core, libaio with `O_DIRECT`, and a copy-on-write
  store with a log, checkpoints and its index on the disk, one region per core.
- Ceph's own code where it matters: `PeeringState`, PG log, CRUSH,
  `MonClient` and the msgr2 frames.

### What it does

- Replicated pools: peering, recovery, backfill, scrub and repair, snapshots.
- omap, xattrs, watch/notify and object classes: RBD, and S3 through Ceph's
  own gateway.
- Clients' cephx capabilities and the blocklist, as `ceph-osd`.
- Checksums checked on every read from the disk; a bad copy is repaired from
  a replica.
- Three durability modes: `flush` (default), `plp` (drives with power-loss
  protection only) and `lab` (no flushes: data is lost in a power failure).
- Memory for caches follows `osd_memory_target`.
- Client fan-out with nvosd's own C++ client: replicas answer the client
  directly.
- `deploy/`: a container image, and a script that adds nvosd OSDs to an
  existing cluster under a CRUSH root of their own.
- `nvosd-osd --version`, and `nvosd_version` in the OSD's metadata.

### Known limits

- Not supported: erasure-coded pools, compression, cache tiering, HDDs,
  msgr v1, and PGs shared with `ceph-osd` OSDs. Every pool lives on one kind
  of OSD.
- `pg_num` must not change: nvosd does not split or merge PGs (#15). Keep the
  autoscaler off; `nvosd-deploy.sh pool` does. `ceph health detail` warns
  (`NVOSD_PG_NUM`), and OSDs refuse to merge.
- The number of cores is fixed when the store is made (#16).
- An OSD with a PG in its store that it cannot load stays down, as `ceph-osd`
  does. After an upgrade that can be one that used to start: upgrade one OSD at
  a time ("PGs that cannot be loaded" in `docs/DESIGN.md`, #241).
- Tested on one host only: one NVMe drive, loopback network, mostly in `lab`
  mode (#18).
- No deterministic simulation or fuzzing yet (#78).
- A newer build converts older stores at the first start; older builds cannot
  open them after that. From store format 9 there is a way back to format 8,
  `nvosd-store PATH to-format-8` ("Way back" in `docs/DESIGN.md`).
