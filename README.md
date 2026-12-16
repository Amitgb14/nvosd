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
