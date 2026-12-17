# nvosd (working name)

A Ceph OSD for NVMe, built for the lowest 4K replicated write latency.
C++, reusing Ceph's own code (LGPL). Design:
`~/workspace/ceph-forge/docs/osd/DESIGN.md`.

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
`--cpus 2-5` pins core i's thread to the i-th CPU listed.

`scripts/test-cluster.sh` runs the test cluster (a monitor and a mgr in
containers, BlueStore and nvosd OSDs as processes); the checks run against
it. `nvosd-store` looks at and changes a stopped OSD's store (as
ceph-objectstore-tool does), for tests.
