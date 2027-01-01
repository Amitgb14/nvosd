# nvosd (working name)

> **Warning: this is an experimental project, not for production use.**
> It can lose or corrupt data, and the on-disk format may change without an
> upgrade path. Use it only on test clusters, with data you can afford to lose.

A Ceph OSD for NVMe, built for the lowest 4K replicated write latency.
C++, reusing Ceph's own code (LGPL). Design, what was built, and how to
test it: `docs/DESIGN.md`.

## Build

```
scripts/build-ceph.sh                     # Ceph v21.2.0 (third_party/ceph) with its own CMake
cmake -S . -B build/nvosd -G Ninja
ninja -C build/nvosd
```

## M0: see the cluster as Ceph does

`nvosd-probe` connects to the monitors (msgr2 + cephx, Ceph's MonClient),
fetches the OSDMap and maps objects to PGs and OSDs with Ceph's CRUSH code.

```
. ~/.local/share/localceph/env            # CEPH_CONF, CEPH_KEYRING
build/nvosd/tools/probe/nvosd-probe --pool rbd myobject
scripts/m0-check.sh                       # compare with osdmaptool and `ceph osd map`
```

## Status

| Milestone | What | Check |
|---|---|---|
| M0 | MonClient, OSDMap, CRUSH from Ceph's code | `scripts/m0-check.sh` |
| M1 | store (copy-on-write data, log, fuzzy checkpoints), msgr2, single-OSD pools | `tests/store_test`, rados bench |
| M2 | replication with Ceph's PeeringState and PG log | rados bench on a size-3 pool |
| M3 | RBD (stock cls_rbd/cls_lock), omap, watch/notify, snapshots | `scripts/m3-check.sh` |
| M4 | recovery (log-based), backfill, scrub and repair, crash and thrash tests | `scripts/m4-check.sh` |
| Cores | one reactor thread per core, PGs split between cores, one store region per core | `tests/store_test`, `m4-check.sh` on multi-core OSDs |
| M5 | client fan-out: replicas ack our client directly (no RDMA: not on this host) | `nvosd-bench` |

### S3

Ceph's gateway (`radosgw`, from Ceph's own image, unchanged) runs with all its pools on nvosd.
The object classes that it calls are built with nvosd, into `build/nvosd/classes`
(`cmake/classes.cmake`; the class `otp` needs `liboath-devel`).
`scripts/s3-check.sh` checks it on a test cluster of three OSDs (`scripts/quickstart.sh`), in about a minute:

- **Tested**: one realm, zone and gateway; objects from 0 bytes to 21 MiB, ranges, overwrites, copies, metadata;
  8 requests at a time; listings in pages and by directories; uploads in parts, finished and given up; deletes, one by
  one and many at once; an OSD killed and started again; the counts of bucket and user; the garbage collection;
  multi-factor codes (`radosgw-admin mfa`).
- **Not tested**: several gateways at once, resharding, versioned buckets, lifecycle rules, multisite,
  notifications, Swift, and any load over a long time.

### Upgrades: pool quotas

Builds since #146 count snapshots' clones, and the bytes that a clone does not share,
in the statistics of a pool, as `ceph-osd` does; older ones left them out. So after an
upgrade a pool with snapshots shows more objects and bytes, once its PGs were scrubbed (once a
day by default), and **can reach its quota (`max_objects`, `max_bytes`) earlier than before**:
then no more is written to it (clients wait). Before the upgrade compare `ceph osd pool get-quota POOL`
with what its snapshots take (`rados listsnaps`), and raise the quota if it is close.

Once **all** OSDs run the new build, scrub the pools that have snapshots (`ceph osd pool scrub POOL`): while
older OSDs are still there, they count some clones wrong.

**There is no way back for these numbers.** An older build never takes a counted clone out again, even when the
snapshots are removed, and its scrubs and repairs do not correct it. The data is not affected. If you go back
to one, raise or remove the quotas of pools with snapshots, or clients can wait though there is space.

### `pg_num` must not change

nvosd does not split or merge PGs yet (#15). If `pg_num` of a pool grows, objects in the new PGs cannot be
reached any more, and Ceph has no way back. Keep every pool as it was made, also from the autoscaler:

```
ceph osd pool set POOL nopgchange true                            # a pool that is there
ceph config set global osd_pool_default_flag_nopgchange true      # all that are made from now on
```

`ceph health detail` has `NVOSD_PG_NUM` for a pool on nvosd OSDs whose `pg_num` may change, is about to, or
did. OSDs refuse to merge PGs: a pool that is to shrink goes on working. The manager lowers its `pgp_num`
meanwhile. So after `pg_num` was set back, set `nopgchange` only once `ceph osd pool ls detail` shows no
`pgp_num_target` for the pool: the flag stops that, too. `NVOSD_PG_NUM` tells if it came too early.

### No compression

nvosd stores data as it was written. `ceph osd pool set POOL compression_mode ...` and the other
`compression_*` options succeed for any pool, as the monitors do not ask the OSDs, but do nothing here:
writes go on, uncompressed. While one is set, `ceph health detail` has `NVOSD_NO_COMPRESSION` with the pool's
name, and the cluster log has a line. To end it: `ceph osd pool set POOL compression_mode none`.
A `bluestore_compression_mode` other than `none` for the OSDs themselves, in `ceph.conf` or `ceph config`, warns
as well; in a cluster that also has BlueStore OSDs, set them for those only (`ceph config set osd/class:CLASS ...`).

### Cores

An OSD runs one reactor thread per core. The store is formatted for a
number of cores (`nvosd-osd --osd-data DIR --mkfs --size GiB --cores N`):
the device is split into N regions, one independent store each. Each core
owns the PGs that hash to it (the same PGs on every OSD with N cores), with
their store, op locks, watches and its own connections to the peer OSDs.
Core 0 also keeps the monitor session, receives and stores the maps (and
hands them to the other cores), boots, sends beacons, heartbeats and
stats.

A connection is served by the core its peer's port names (port % N). Our
OSD peers connect from core i using a port that names core i, so
replication between OSDs with the same N never crosses cores. A client
op that arrives on another core is passed to its PG's core and the reply
passed back (a post to the other reactor: no syscall when polling).
`--cpus 2-5` pins core i's thread to the i-th CPU listed. A core polls for
work and sleeps after 2 ms without any; `--poll-idle-us N` changes that
time, `--poll` (or 0) never sleeps, and `--no-poll` sleeps whenever there is no
work (the least CPU, and the slowest requests take longer). Give each core
a physical core of its own: a polling thread on the other hyperthread slows
it by ~30% (the OSD warns about siblings in its own list).

Measured (3 OSDs on one 8-core Ryzen, 4K random, size-1 pool, 4 clients
at QD32): writes 62k / 90k / 111k IOPS and reads 134k / 163k / 227k
with 1 / 2 / 4 cores per OSD. QD1 replicated write latency, pinned and
polling: 131 µs with 1 core, 136 µs with 2 (each on its own physical
core: the cross-core hop costs ~5–9 µs), 162 µs with 4 (12 polling
threads on 8 physical cores).

### Loading an LLM model faster

What helps today, measured with Qwen2.5-3B on one host (`bench/results/model-load.md`;
another machine, and above all a real network, can give other numbers). CephFS and RBD
were mounted with `ceph-fuse` and `rbd-fuse`; the kernel's clients were not measured, and
may behave differently:

- **Use a loader that streams**, in vLLM `--load-format runai_streamer`. From `ceph-fuse`
  and `rbd-fuse` it took about half the time of vLLM's normal loader (2.3 s instead of 4.2 to 5.1 s
  for 6.2 GB). From a local file it does not help: the normal loader was the fastest there.
- **If it has to be vLLM's normal loader**: on a FUSE mount it reads through the
  mount's read-ahead, 128 KiB there. An operator can raise it, as root, after each mount
  with `ceph-fuse` or `rbd-fuse`:
  `echo 4096 > /sys/class/bdi/$(mountpoint -d DIR)/read_ahead_kb`. That should help, but is
  not measured. vLLM's `--safetensors-load-strategy prefetch` made it slower, and `eager`
  not faster (a 1.5B model, two runs each, with other work on the machine).
- **One read at once is enough from S3** (`RUNAI_STREAMER_CONCURRENCY=1`): 2.86 GB/s,
  and 2.10 GB/s with 32, always measured in the order 1, 8, 32. From `ceph-fuse` and
  `rbd-fuse`, 1, 8 and 32 gave about the same.
- **`--no-poll` saves CPU, not time.** `nvosd-osd --no-poll` took 25 to 30 % less CPU per
  GB through S3, and less than half of it through `ceph-fuse` and `rbd-fuse`. The loads took
  as long, or up to 3 % longer. Small single requests get slower with it (see Cores).
- **If a KV cache or other hot data is on the same OSDs**, a loader that reads through
  librbd or librados can say that the model need not stay in the OSDs' data cache:
  `Image.read(off, len, rados.LIBRADOS_OP_FLAG_FADVISE_DONTNEED)` in Python,
  `rbd_read2()` and `rbd_aio_read2()` in C, with each read. Without it a model of 1 GiB
  pushed hot data out of a cache of 384 MB: 42 to 46 % of the reads of it were hits during
  the load, and 70 to 74 % in the 3 s after it. With it all were. That was a
  program of ours: the loaders named above read through a mount or S3, and `rbd-fuse` does
  not set the hint. Two kinds of librbd's reads lose it:
  - Reads of an image that is a clone, of what is still in its parent. Flatten the clone first
    (`rbd flatten`).
  - librbd's own read-ahead for reads in sequence: up to 512 KiB at a time, and only in the first
    50 MB after an image is opened. With `LIBRADOS_OP_FLAG_FADVISE_RANDOM` beside it there is none.

### Names for a KV cache

Use short object names and omap keys, a hash of 32 to 64 characters for example: once the index no longer
fits in its memory, small reads with keys of 512 bytes ran at about half the speed of those with 16, and while it fits, single first reads
after a restart were 15 to 37 % slower. If omap keys have to be long, let them begin
alike and differ at the end, which cost little (up to 8 %); for values of 1 MiB the length made no difference in speed (`bench/results/key-length.md`).

### Client fan-out (M5)

Our client (`src/client`) can ask for a write's replicas to ack it
directly (`src/net/fanout.h`): the primary replies as soon as its own copy
is on disk, each replica acks the client when its copy is, and the client
completes the write when it has all of them. That takes the replica ->
primary -> client hop off the write path. Stock clients see no change.
The primary still holds the object until every replica committed, so what
anyone reads is on every replica; a replica that cannot reach the client
makes the primary send the usual reply.

`nvosd-bench --pool nv3 --qd 1 --mode both` alternates usual and fan-out
runs. On 3 OSDs (2 cores each, pinned, polling), size 3, 4K random
writes at QD1: average 113 -> 99 µs, p50 104 -> 90 µs (p99 about the
same). At QD16 fan-out costs ~4% throughput (three replies per write
instead of one). An OSD restart under fan-out load: every write
completed (8 resends), deep scrub clean.

### With BlueStore OSDs in the same cluster

Every pool must stay on one kind of OSD: give it a CRUSH rule for one device
class. That includes the manager's `.mgr` pool, which uses the default rule,
and that rule takes any OSD. When you add nvosd OSDs to an existing cluster,
first move the pools on the default rule to one for the class of the OSDs
they are on, for example:

```
ceph osd crush rule create-replicated on_ssd default host ssd
ceph osd pool set .mgr crush_rule on_ssd
```

nvosd refuses a PG that would span both kinds, or that moved to the other
kind: its I/O waits, and the cluster log has an error that names the PG. Go
by that error, not by the PG's state: Ceph goes on showing the last one
reported, which can be `active+clean`. The data stays where it is, and the PG
goes on once the rule names the kind that has the data. To move a pool to
the other kind, copy its data to a new pool.

`scripts/test-cluster.sh` runs the test cluster (a monitor and a mgr in
containers, BlueStore and nvosd OSDs as processes); the checks run against
it. `nvosd-store` looks at and changes a stopped OSD's store (as
ceph-objectstore-tool does), for tests.

## Licence

LGPL-2.1 or LGPL-3, at your option, as Ceph: see `COPYING`. nvosd links
Ceph's code, so whoever is given a binary or image must be able to get its
source. Releases: `CHANGELOG.md`. An image, and nvosd OSDs in a cluster that
already runs: `deploy/README.md`.
