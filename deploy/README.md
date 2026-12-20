# Deploying nvosd OSDs next to ceph-osd

A draft for testers: an nvosd container image, and a script that adds
nvosd OSDs to an existing Ceph v21.2.0 cluster. With it, a cluster can run
some of its OSDs as `ceph-osd` (BlueStore) and the rest as nvosd, for
example half and half. nvosd is lab software (see `docs/DESIGN.md`,
"Delivering it and testing it with others"): do not keep data on it that
you cannot lose.

## What nvosd supports

| Works on nvosd | Not supported (use ceph-osd pools) |
|---|---|
| Replicated RADOS pools (librados) | Erasure-coded pools |
| RBD, with snapshots (stock `cls_rbd`, `cls_lock`) | CephFS pools |
| omap, xattrs, watch/notify | RGW pools |
| Peering, recovery, backfill, scrub and repair | Compression, cache tiering |
| Pool snapshots and snap trim | HDDs (NVMe only) |
| Nearfull/full reporting (since 42940e4) | msgr v1 (msgr2 only) |
| | PGs shared with ceph-osd OSDs |
| | Changing a pool's `pg_num` (PG split or merge): `nvosd-deploy.sh pool` keeps the autoscaler off |

**Keep `pg_num` fixed.** nvosd cannot split a PG. If a pool's `pg_num`
grows, by hand or by the PG autoscaler (on by default in Ceph), the new PGs
stay `unknown` and the objects that now belong to them cannot be read: in
a test, 15 of 40 objects after 8 -> 16. So pick each nvosd pool's
`pg_num` for its final size, and keep the autoscaler off. The script does
this by default:

- `nvosd-deploy.sh pool NAME PGS` creates pools with the autoscaler off;
- `nvosd-deploy.sh setup`, run again, turns it off on every pool on the
  `nvosd` rule (pools made with plain `ceph osd pool create`, say);
- `nvosd-deploy.sh status` warns about any that still have it on.

Pools on `ceph-osd` keep their autoscaler.

Checked by the repository's cluster scripts: `scripts/m3-check.sh` (RBD)
and `scripts/m4-check.sh` (recovery, backfill, kill -9, scrub, thrash); see
`docs/DESIGN.md` for the status of each part. fio on RBD and a VM booting
from it have not been run. Deterministic simulation, sanitizers and fuzzing
have not started.

## How the two kinds share a cluster

nvosd is a whole OSD (its own daemon, `nvosd-osd`), not a BlueStore-like
backend inside `ceph-osd`. Monitors, managers and clients see it as an
ordinary OSD. But **nvosd and `ceph-osd` cannot yet hold copies of the same
PG** (mixed PGs are later work), so every pool must live on one kind:

```
root default   (unchanged)          root nvosd   (added by the script)
  host a: osd.0 osd.1 (ceph-osd)       host a-nvosd: osd.6 osd.7
  host b: osd.2 osd.3 (ceph-osd)       host b-nvosd: osd.8 osd.9
  host c: osd.4 osd.5 (ceph-osd)       host c-nvosd: osd.10 osd.11

rule replicated_rule -> root default      rule nvosd -> root nvosd
pools: rbd, cephfs_data, ...              pools: kvcache, fast-rbd, ...
```

nvosd OSDs go under a CRUSH root of their own, so rules that take the
`default` root (every rule a cluster has before this) never place data on
them, and only pools with the `nvosd` rule use them. Each OSD's `ceph.conf`
sets `crush_location = root=nvosd host=HOST-nvosd`, because an OSD moves
itself to its `crush_location` on every start (as `ceph-osd` does with
`osd_crush_update_on_start`). This needs an nvosd build that honours
`crush_location`; earlier builds always moved to `root=default`, where
other pools' rules would place data on them. A pool cannot move
between the two kinds by changing its rule: backfill would mix them in
its PGs. Copy the data instead: `rbd migration`, `rbd export | rbd import`,
or, for a cache such as an LLM KV cache, a new pool that fills again.

## Get the image

The image is `quay.io/ceph/ceph:v21.2.0` plus `nvosd-osd`, the
`libceph-common` it was built with, any library the base image lacks, and
the licence texts (`/usr/share/licenses/nvosd`). It works only with Ceph
v21.2.0 clusters, the version nvosd is built against.

**Prebuilt**, on GitHub's registry. The package is private: ask for
access, then log in with a GitHub token that has `read:packages`:

```
podman login ghcr.io                      # user: your GitHub name; password: the token
podman pull ghcr.io/amitgb14/nvosd:0.0.1-beta-9aaaed4a68
podman run --rm ghcr.io/amitgb14/nvosd:0.0.1-beta-9aaaed4a68 --version
#   nvosd-osd 0.0.1-beta (9aaaed4a68)
```

Tags are `VERSION-COMMIT`; `CHANGELOG.md` lists what each version has.

**Or build it** on a machine with an nvosd build (`README.md`:
`scripts/build-ceph.sh`, then `ninja -C build/nvosd`), running Rocky Linux
10 like Ceph's v21.2.0 image:

```
deploy/build-image.sh registry.example.com/nvosd:0.0.1-beta   # no tag: localhost/nvosd:<commit>
podman push registry.example.com/nvosd:0.0.1-beta
```

In what follows, `IMAGE` is the image to run.

## In a Ceph cluster (cephadm): half the OSDs on nvosd

For a new cluster, deploy it as usual (`cephadm`), with `ceph-osd` OSDs on
half the NVMe drives and the other half left empty. For an existing
cluster, either add new drives for nvosd, or free some: drain and remove
those OSDs (`ceph orch osd rm ID --zap`) and wait for the data to move.

Then, as root, on each host with drives for nvosd:

```
export CEPH="cephadm shell -- ceph"     # or plain "ceph" with an admin keyring
export IMAGE=ghcr.io/amitgb14/nvosd:0.0.1-beta-9aaaed4a68   # after podman login ghcr.io
deploy/nvosd-deploy.sh setup            # once per cluster: root and rule "nvosd"
deploy/nvosd-deploy.sh add --device /dev/disk/by-id/nvme-XYZ --yes-destroy-data \
    --cores 2 --cpus 8-9                # prints the new OSD id
deploy/nvosd-deploy.sh unit 0 > /etc/systemd/system/nvosd-osd@.service
systemctl daemon-reload; systemctl enable nvosd-osd@ID    # start at boot
```

and pools for it:

```
deploy/nvosd-deploy.sh pool kvcache 128                        # application rados
deploy/nvosd-deploy.sh pool vms 64 --application rbd           # then: rbd pool init vms
```

`pool` keeps the PG autoscaler off (see "Keep `pg_num` fixed" above);
`--size N` sets the number of copies (default: the cluster's).

Check that it works:

```
ceph osd tree                            # the new OSDs under root nvosd, up
ceph osd metadata ID | grep nvosd_version
ceph pg ls-by-pool kvcache | head        # its PGs on nvosd OSDs only, active+clean
rados -p kvcache bench 10 write --no-cleanup && rados -p kvcache bench 10 seq
rados -p kvcache cleanup
```

RBD works too (`rbd pool init` on a pool with the `nvosd` rule). CephFS,
RGW and erasure-coded pools do not: keep them on `ceph-osd` (see "What
nvosd supports").

## In localceph

[localceph](https://github.com/Amitgb14/localceph) runs a Ceph v21.2.0
cluster on one machine, each daemon in a rootless podman container, for
development and tests. nvosd OSDs join it as more containers, with their
stores in image files. Everything below runs as your user, no root.

1. Start localceph, and get the image (see "Get the image"):

   ```
   cd ~/localceph                       # your localceph folder
   ./localceph.sh up                    # Ceph v21.2.0, the default
   podman login ghcr.io
   ```

2. Point the script at localceph and the image:

   ```
   export CEPH="$PWD/localceph.sh ceph"
   export IMAGE=ghcr.io/amitgb14/nvosd:0.0.1-beta-9aaaed4a68
   NV=/path/to/nvosd/deploy             # this folder
   ```

3. Make the CRUSH root and rule. localceph is one host, so copies go to
   different OSDs, not hosts:

   ```
   $NV/nvosd-deploy.sh setup --failure-domain osd
   ```

4. Add nvosd OSDs on image files. Each file takes its full size on disk
   at once, and each core keeps about 1.5 GiB of it for its log, so an 8
   GiB file with one core holds about 6.5 GiB of data. Three OSDs, for 3
   copies (one is enough for size 1):

   ```
   for i in 1 2 3; do
     $NV/nvosd-deploy.sh add --file ~/.local/share/nvosd-disks/osd$i.img --size 8 --cores 1
   done
   ```

   Each prints its OSD id. The address is localceph's (127.0.0.1); the
   directories go to `~/.local/share/nvosd/ID`. `--cpus 4` pins an OSD's
   thread to CPU 4; rootless podman cannot pin the container itself, so
   only nvosd's own pinning applies. Add `--lab` to skip flushes, faster
   and fine for throwaway tests (data is lost on power failure).

5. A pool on them, with the PG autoscaler off. localceph's pools default
   to one copy; ask for 3 with three OSDs:

   ```
   $NV/nvosd-deploy.sh pool nvtest 32 --size 3     # --size 1 with one OSD
   ./localceph.sh ceph osd tree         # root nvosd with the new OSDs, up
   ./localceph.sh ceph -s               # PGs active+clean
   ```

6. Use it, from `./localceph.sh shell`:

   ```
   rados -p nvtest bench 3 write --no-cleanup
   rados -p nvtest bench 3 seq
   rados -p nvtest cleanup
   ```

   Keep write benchmarks short: `rados bench` writes as fast as it can, and
   10 seconds filled a 6.5 GiB OSD in a test. A full OSD shows as
   `OSD_FULL` and `POOL_FULL` in `ceph -s`, and writes wait until data is
   deleted (`rados -p nvtest cleanup`, or delete the pool).

   For RBD: `rbd pool init nvtest`, then `rbd create nvtest/img --size 1G`.
   localceph's S3 (RGW) pools stay on its BlueStore OSDs.

Day to day:

- `$NV/nvosd-deploy.sh status` lists them; `podman logs nvosd-osd.ID` is
  an OSD's log.
- Before `./localceph.sh down`, stop them (`$NV/nvosd-deploy.sh stop ID`);
  after `./localceph.sh up`, start them again (`start ID`). localceph does
  not know about them, and an OSD without monitors only waits.
- Before `./localceph.sh purge`, stop them and delete their files:
  `~/.local/share/nvosd` and the image files. The cluster they belong to
  goes away, so there is nothing to remove from it.
- Keep localceph at Ceph v21.2.0 (no `upgrade --to` a later release) while
  it has nvosd OSDs.
- To take one out of a running localceph: `$NV/nvosd-deploy.sh remove ID
  --yes`, then delete its image file.

Choices for `add`:

- `--durability flush` (default) flushes the drive's cache on every
  commit. `plp` skips flushes and is only safe on drives with power-loss
  protection. `--lab` runs with neither and loses data on power failure;
  it is for tests only, as in the benchmarks in `LLMCACHE.md`.
- `--cores N` (default 2): reactor threads, one store region each; give
  each its own CPU with `--cpus`, and keep those CPUs away from other
  OSDs. nvosd's numbers in `LLMCACHE.md` are with 2 pinned cores per OSD.
- `--addr IP`: the address it serves on (default: this host's address in
  the cluster's `public_network`). nvosd uses one address for clients and
  for other OSDs.
- `--cache-mb N`: memory for each store's data cache (one store per core;
  default 512 MiB each, so 1 GiB for 2 cores). Repeated reads are served
  from it; `0` turns it off.
- `--poll`: each core busy-polls the drive and the network instead of
  waiting for events. Lower latency for single requests, but each core
  keeps a CPU at 100%, so pin them with `--cpus`, to physical cores (not
  two hyperthreads of one core: they slow each other by about 30%). The
  script warns when `--cpus` is missing. Default: event mode. The
  benchmarks in `LLMCACHE.md` were all in event mode.
- `--poll-idle-us N`: poll, but sleep after N microseconds without work: a
  middle ground for OSDs that are often idle.
- `--port N`: the OSD's port (default: any free one, as `ceph-osd` picks
  from its range). A firewall that opens only fixed ports needs it; give
  each OSD on a host its own port.
- `--poll`, `--poll-idle-us`, `--port`, `--cpus` and `--cache-mb` are kept
  in the OSD's `run.env` and used on every start. To change them, edit
  `/var/lib/nvosd/ID/run.env` (`~/.local/share/nvosd/ID` when not root;
  `POLL=on` or microseconds, `PORT`, `CPUS`,
  `CACHE`) and restart the OSD.
- `--file PATH --size GiB` stores the OSD in an image file, for tests.
  Each store keeps about 1.5 GiB for its log and checkpoints (per OSD
  core), so a 4 GiB file holds about 2.5 GiB of data.
- Full OSDs: nvosd reports nearfull, backfillfull and full to the monitors
  as ceph-osd does (since 42940e4), so OSD_NEARFULL and OSD_FULL appear and
  full pools are flagged. Older builds don't, and their clients hang when an
  OSD fills: watch `ceph osd df` with them.
- The device must be a whole, unused NVMe namespace: the script refuses
  partitions, mounted devices, LVM or other holders, and devices with a
  filesystem or other signature.

`setup --failure-domain osd` makes the rule spread copies over OSDs rather
than hosts, for clusters with nvosd on fewer hosts than a pool's size.

## Running it

- Each OSD runs in a container `nvosd-osd.ID` (host network), with its
  directory in `/var/lib/nvosd/ID`, or `~/.local/share/nvosd/ID` when run
  without root (keyring, fsid, `ceph.conf`, `block`).
  `podman logs nvosd-osd.ID` is its log.
- `deploy/nvosd-deploy.sh status | start ID | stop ID`.
- `deploy/nvosd-deploy.sh remove ID --yes` marks it out, waits until its
  data has moved (`ceph osd safe-to-destroy`), stops and purges it. The
  device is not wiped.
- cephadm does not manage these OSDs and reports them as stray daemons;
  `ceph config set mgr mgr/cephadm/warn_on_stray_daemons false` silences it.
- Upgrades: the on-disk format still changes between nvosd commits with no
  upgrade path. To change the image, remove the OSD and add it again.

## Tests

`deploy/test-deploy.sh` checks the script against stand-ins for `ceph`
and `podman` (what it asks of the cluster, what it refuses, and that a
failed add leaves nothing behind). It needs no cluster.
