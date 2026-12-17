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

`scripts/test-cluster.sh` runs the test cluster (a monitor and a mgr in
containers, BlueStore and nvosd OSDs as processes); the checks run against
it. `nvosd-store` looks at and changes a stopped OSD's store (as
ceph-objectstore-tool does), for tests.
