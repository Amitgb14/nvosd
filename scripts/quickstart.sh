#!/usr/bin/env bash
# Quickstart: build nvosd and start a test cluster on this machine with
# nvosd OSDs (and, if asked, classic BlueStore OSDs to compare with), a
# 3-copy pool on each kind, and wait until every PG is active+clean.
#
#   scripts/quickstart.sh [options]
#     --osds N         nvosd OSDs (default 3)
#     --cores C        cores per nvosd OSD (default 2)
#     --size GiB       store size per nvosd OSD, an image file (default 8)
#     --bluestore N    also N BlueStore OSDs (default 0)
#     --bs-size GiB    image size per BlueStore OSD (default 8)
#     --no-pin         do not pin nvosd cores to CPUs
#     --no-build       use the binaries already in build/
#
# Uses scripts/test-cluster.sh: a monitor and a manager in podman (data in
# build/cluster, monitor port 13300), nvosd OSDs as processes. Refuses to
# run if a test cluster already exists; remove it first: stop each nvosd OSD
# (scripts/test-cluster.sh nvosd-stop ID), then
#   scripts/test-cluster.sh down; scripts/test-cluster.sh purge
# Lab use only: stores are image files, OSDs run without flushes.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
tc=scripts/test-cluster.sh
D=${NVOSD_CLUSTER:-$root/build/cluster}

osds=3 cores=2 size=8 bs=0 bs_size=8 pin=1 build=1
while [[ $# -gt 0 ]]; do
  case $1 in
    --osds) osds=$2; shift 2 ;;
    --cores) cores=$2; shift 2 ;;
    --size) size=$2; shift 2 ;;
    --bluestore) bs=$2; shift 2 ;;
    --bs-size) bs_size=$2; shift 2 ;;
    --no-pin) pin=0; shift ;;
    --no-build) build=0; shift ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown option: $1 (see --help)" >&2; exit 2 ;;
  esac
done

say() { printf '\n== %s\n' "$*"; }
die() { echo "quickstart: $*" >&2; exit 1; }
c() { "$tc" ceph "$@"; }

# ---- Checks before changing anything ----
for t in podman uuidgen cmake ninja g++; do
  command -v "$t" >/dev/null || die "$t not found (see docs/DESIGN.md, 'What a tester needs')"
done
(( osds >= 1 && cores >= 1 && size >= 2 )) || die "need --osds >= 1, --cores >= 1, --size >= 2"
# What an OSD needs for each core (kMinLog in src/osd/write_limits.h): 128 MiB,
# of what is left of the store after its first MiB and its last block.
(( (size * 1024 - 2) / cores >= 128 )) ||
  die "--size $size is too small for --cores $cores: an OSD needs more than 128 MiB for each core"
if [[ ! -e $D/etc/ceph.conf ]] && podman container exists nvosd-mon 2>/dev/null; then
  die "the container nvosd-mon exists, of a cluster in another directory: remove that first ('$tc up' says where it is)"
fi
if [[ -e $D/etc/ceph.conf ]]; then
  die "a test cluster already exists ($D). Remove it first: $tc nvosd-stop ID for each nvosd OSD; $tc down; $tc purge"
fi
need=$(( osds * size + bs * bs_size + 2 ))
free=$(df -BG --output=avail "$root/build" 2>/dev/null | tail -1 | tr -dc 0-9 || echo 0)
[[ -d $root/build ]] || free=$(df -BG --output=avail "$root" | tail -1 | tr -dc 0-9)
(( free >= need )) || die "need about ${need} GiB free under $root/build, have ${free} GiB"
ncpu=$(nproc)
if (( pin && (2 + osds * cores) > ncpu )); then
  echo "note: $((osds * cores)) OSD cores from CPU 2 do not fit in $ncpu CPUs; not pinning"
  pin=0
fi

# ---- Build ----
if (( build )); then
  say "Building (the first Ceph build takes an hour or more)"
  [[ -f third_party/ceph/CMakeLists.txt ]] || git submodule update --init --recursive
  scripts/build-ceph.sh
  [[ -f build/nvosd/build.ninja ]] || cmake -S . -B build/nvosd -G Ninja
  ninja -C build/nvosd
  build/nvosd/rt_test >/dev/null && build/nvosd/store_test >/dev/null || die "unit tests failed"
  echo "unit tests passed"
fi
[[ -x build/nvosd/tools/osd/nvosd-osd ]] || die "build/nvosd/tools/osd/nvosd-osd missing (drop --no-build)"

# ---- Monitor and manager ----
say "Starting the monitor and manager"
"$tc" up >/dev/null
c -s >/dev/null || die "the monitor does not answer"

# ---- nvosd OSDs ----
nv_ids=()
for ((i = 0; i < osds; i++)); do
  id=$("$tc" create-osd)
  say "nvosd osd.$id: $size GiB, $cores cores"
  build/nvosd/tools/osd/nvosd-osd --osd-data "$D/osd/$id" --mkfs --size "$size" --cores "$cores" >/dev/null
  args=()
  if (( pin )); then
    a=$(( 2 + i * cores ))
    args=(--cpus "$a-$(( a + cores - 1 ))")
  fi
  "$tc" nvosd-start "$id" "${args[@]}" >/dev/null || die "osd.$id did not start; see build/osd$id.log"
  c osd crush add "osd.$id" 0.01 "host=$(hostname -s)" root=default >/dev/null
  c osd crush rm-device-class "$id" >/dev/null 2>&1 || true
  c osd crush set-device-class nvosd "$id" >/dev/null
  nv_ids+=("$id")
done

# A PG must not span nvosd and other OSDs, but the default CRUSH rule takes
# any OSD. Before any other kind joins: pools made without a rule, and the
# manager's own .mgr pool, go to the nvosd OSDs.
c osd crush rule create-replicated nv default osd nvosd >/dev/null
nv_rule=$(c osd crush rule dump nv | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["rule_id"])')
c config set global osd_pool_default_crush_rule "$nv_rule" >/dev/null
for _ in $(seq 60); do c osd pool set .mgr crush_rule nv >/dev/null 2>&1 && break; sleep 1; done
[[ $(c osd pool get .mgr crush_rule) == *" nv" ]] || die "the .mgr pool did not appear, or did not take the rule nv"

# ---- BlueStore OSDs (optional) ----
bs_ids=()
for ((i = 0; i < bs; i++)); do
  say "BlueStore OSD: $bs_size GiB"
  id=$("$tc" bluestore-create "$bs_size" | tail -1)
  "$tc" bluestore-start "$id" nosync >/dev/null
  bs_ids+=("$id")
done

# ---- CRUSH rules and pools ----
say "Pools"
copies=$(( osds < 3 ? osds : 3 ))
pool() {  # pool NAME RULE COPIES
  c osd pool create "$1" 32 32 replicated "$2" --autoscale-mode=off >/dev/null
  c osd pool set "$1" size "$3" --yes-i-really-mean-it >/dev/null
  c osd pool set "$1" min_size $(( $3 > 1 ? 2 : 1 )) >/dev/null
  c osd pool application enable "$1" rbd >/dev/null
  echo "pool $1: $3 copies on rule $2"
}
pool nv3 nv "$copies"
if (( bs > 0 )); then
  c osd crush rule create-replicated bs default osd bluestore >/dev/null
  pool bs3 bs $(( bs < 3 ? bs : 3 ))
fi

# ---- Wait until clean ----
say "Waiting for all PGs to be active+clean"
for _ in $(seq 180); do
  s=$(c pg stat 2>/dev/null || true)
  re='^([0-9]+) pgs: ([0-9]+) active\+clean;'
  if [[ $s =~ $re && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]]; then ok=1; break; fi
  sleep 1
done
echo "$s"
[[ ${ok:-0} == 1 ]] || die "PGs not clean after 3 minutes; see '$tc ceph health detail'"

# ---- Smoke test ----
say "Smoke test: write and read back one object"
podman exec nvosd-mon sh -c 'head -c 1048576 /dev/urandom >/tmp/qs.in &&
  rados -p nv3 put quickstart /tmp/qs.in && rados -p nv3 get quickstart /tmp/qs.out &&
  cmp /tmp/qs.in /tmp/qs.out && rados -p nv3 rm quickstart && rm -f /tmp/qs.in /tmp/qs.out' ||
  die "write and read back on nv3 failed"
echo "ok"

cat <<EOF

Test cluster ready.
  nvosd OSDs: ${nv_ids[*]} (logs build/osdN.log)$( (( bs > 0 )) && echo "
  BlueStore OSDs: ${bs_ids[*]} (podman logs nvosd-osdN)")
  pools: nv3$( (( bs > 0 )) && echo ", bs3")

Next:
  # cluster status
  $tc ceph -s
  # 4K writes, 16 in flight, for 10 s
  podman exec nvosd-mon rados bench -p nv3 10 write -b 4096 -t 16
  # recovery, backfill, crash and scrub checks (about 15 minutes)
  scripts/m4-check.sh
  # CEPH_CONF and CEPH_KEYRING for your own clients
  eval "\$($tc env)"

Stop each nvosd OSD with '$tc nvosd-stop ID', then '$tc down'.
'$tc purge' then removes everything.
EOF
