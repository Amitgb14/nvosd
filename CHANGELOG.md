# Changelog

Each release of nvosd, newest first. The version is `project(VERSION)` in
`CMakeLists.txt`, with the pre-release label `NVOSD_PRERELEASE` ("beta");
`nvosd-osd --version` and `ceph osd metadata` show it with the commit built
from, e.g. `0.0.1-beta (b1d6c29692)`.

## 0.0.1-beta (unreleased)

The first version given to testers: a beta. Lab software: the on-disk format
can still change between commits, with no upgrade path, so do not keep data
on it that you cannot lose. Built against Ceph v21.2.0.

### What it is

- A whole OSD daemon, `nvosd-osd`, for NVMe, not a backend inside
  `ceph-osd`. Monitors, managers and clients see an ordinary OSD.
- One reactor thread per core on C++20 coroutines, libaio with `O_DIRECT`,
  and a copy-on-write store of 4 KiB blocks with a log and fuzzy
  checkpoints, one store region per core.
- Ceph's own code where it matters: `PeeringState`, PG log, CRUSH,
  `MonClient` and the msgr2 wire format.

### Added

- **OSD**: boot, OSD maps, heartbeats and failure reports, PG statistics to
  the manager.
- **Replication**: replicated pools, PG log and resends; one repop message
  covers both replicas; up to 4 writes to one object commit together.
- **RADOS features**: omap, xattrs, watch/notify, and object classes through
  the stock `cls_rbd` and `cls_lock`, so librbd works. RBD self-managed
  and pool snapshots, with snap trim.
- **Recovery**: log-based recovery, backfill, scrub and repair.
- **Multi-core**: one reactor and one store region per core
  (`--cores`, `--cpus`), and polling modes (`--poll`, `--poll-idle-us`).
  Warns about hyperthread siblings.
- **Client fan-out** with nvosd's own C++ client: each replica
  acknowledges the client directly, one network hop less per write.
- **Store**:
  - three durability modes: `flush` (flush the drive's cache on each
    commit), `plp` (drives with power-loss protection) and `lab` (no
    flushes);
  - group commit and batched aio;
  - a data cache for repeat reads (`--cache-mb`);
  - reads that return the disk's buffers without copying, with the crc32c
    stored at write time.
- **Placement and capacity**: an OSD moves to its `crush_location` on start,
  as `ceph-osd` does. It reports nearfull, backfillfull and full to the
  monitors, and drops writes past the failsafe full ratio.
- **Deployment** (`deploy/`):
  - a container image on Ceph's v21.2.0 image;
  - `nvosd-deploy.sh` to add nvosd OSDs to an existing cluster, under
    their own CRUSH root, next to `ceph-osd` OSDs;
  - a guide (`deploy/README.md`).
- **Version**: `nvosd-osd --version`, and `nvosd_version` in the OSD
  metadata.
- **Licence**: LGPL-2.1 or LGPL-3, as Ceph (`COPYING`).
- **Tests and checks**:
  - unit tests for the runtime, the store (crash and replay, torn writes,
    model checks), placement, full state and version;
  - cluster checks for RBD (`scripts/m3-check.sh`) and for failures
    (`scripts/m4-check.sh`: recovery, backfill, `kill -9`, scrub, thrash);
  - `scripts/quickstart.sh` builds and starts a test cluster in one step.
- **Benchmarks**:
  - 4K QD1 and QD16 writes against BlueStore (`README.md`);
  - an LLM KV-cache workload against BlueStore and MinIO, from storage up
    to time to first token in vLLM with LMCache (`LLMCACHE.md`).

### Fixed during development

- **Space**:
  - writes failed with "no space" while space was free but fragmented: a
    write may now use several free runs;
  - finding free space slowed down as the store filled: per-chunk
    summaries, separate areas for small and large writes, and a trial of
    best-fit allocation from trees of free extents;
  - freed space came back late: checkpoints keep up under load, and an
    idle store checkpoints to return space;
  - a full OSD left clients waiting with no health warning.
- **Placement**: an OSD always moved itself to `root=default` on start,
  where other pools' rules could place data on it.
- **Reads**: data was copied on every read, and large read buffers were
  allocated per read.
- **RBD**: object maps broke because class calls did not wait for writes in
  flight.
- **Recovery**: PG ranges past a pool's end, and backfill of new clones.
- **Hangs**: an aio queue overflow could hang the store.

### Known limits

- **Not supported**: erasure-coded, CephFS and RGW pools; compression;
  cache tiering; HDDs; msgr v1; and PGs shared with `ceph-osd` OSDs. Every
  pool lives on one kind of OSD.
- **`pg_num` cannot change**: nvosd does not split or merge PGs. After a
  pool's `pg_num` grows (by hand or by the PG autoscaler), the new PGs stay
  `unknown` and their objects cannot be read. `nvosd-deploy.sh pool` creates
  nvosd pools with the autoscaler off, `setup` turns it off on existing
  ones, and `status` warns about any left on.
- **Tested on one host** only (one NVMe drive, loopback network), mostly in
  `lab` durability mode.
- **Checksums**: not checked on reads, only at log replay and by deep scrub.
- **Not started**: deterministic simulation, sanitizers and fuzzing.
- **Format**: the on-disk format has no version check yet, and no upgrade
  path: to change builds, remove the OSD and add it again.
