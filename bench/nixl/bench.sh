#!/usr/bin/env bash
# LMCache's native NIXL connector -> NIXL RADOS plugin -> nvosd or BlueStore,
# with the connector's reactor off and on. See bench/results/NIXL.md.
#
#   bench/nixl/bench.sh build               image, NIXL + RADOS plugin, nxbench
#   bench/nixl/bench.sh up nvosd|bluestore  fresh cluster: 2 OSDs, size-1 pool
#   bench/nixl/bench.sh run LABEL           the matrix; CSV in build/nixl-bench
#   bench/nixl/bench.sh down                remove that cluster and its data
#   bench/nixl/bench.sh summary FILE.csv... medians, reactor off against on
#
# run takes about 90 s; env: CELLS ("size_kib,keys,in_flight ..."), WORKERS,
# REPS, SECONDS_PER_PHASE, EXTRA (plugin parameters, e.g. status_wait_us=1000).
# The cluster has its own containers (nxb-*) and port, and keeps its stores in
# /dev/shm (10 GiB) unless NVOSD_CLUSTER says otherwise. `up` and `down` erase
# NVOSD_CLUSTER. NVOSD_BUILD and CEPH_SRC point at another checkout's build/
# and third_party/ceph, for use from a worktree. Lab use only: neither OSD flushes.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
NIXL_REV=9889507f3c740abd762e41f4506778c8d53df01e    # ai-dynamo/nixl PR 2420
LMCACHE_REV=651dc0d70be7ea17785116e0a3ee64a1f022941e # LMCache/LMCache PR 5745
export NVOSD_NAME=nxb MON_PORT=${MON_PORT:-13411}
export NVOSD_CLUSTER=${NVOSD_CLUSTER:-/dev/shm/nxb-cluster}
export NVOSD_BUILD=${NVOSD_BUILD:-$root/build}
CEPH_SRC=${CEPH_SRC:-$root/third_party/ceph}
W=$NVOSD_BUILD/nixl-bench
IMG=localhost/nvosd-nixl-bench
tc() { "$root/scripts/test-cluster.sh" "$@"; }
box() {
  podman run --rm --net=host --security-opt label=disable -v "$W:/w" \
    -v "$root/bench/nixl:/src:ro" --entrypoint bash "$@"
}

fetch() {  # fetch DIR URL REV
  [[ $(git -C "$W/$1" rev-parse HEAD 2>/dev/null) == "$3" ]] && return
  git init -q "$W/$1"
  git -C "$W/$1" fetch -q --depth 1 "$2" "$3"
  git -C "$W/$1" checkout -q FETCH_HEAD
}

build() {
  mkdir -p "$W/img"
  fetch nixl https://github.com/ai-dynamo/nixl "$NIXL_REV" &
  local a=$!
  fetch lmcache https://github.com/LMCache/LMCache "$LMCACHE_REV" &
  local b=$!
  rm -rf "$W/img/rados"
  cp -rL "$CEPH_SRC/src/include/rados" "$W/img/rados"
  cp "$root/bench/nixl/Dockerfile" "$W/img/"
  podman build -q -t "$IMG" "$W/img"
  wait "$a"; wait "$b"
  box -e JOBS="${JOBS:-$(( ($(nproc) + 1) / 2 ))}" "$IMG" -ec '
    git config --global --add safe.directory "*"
    cd /w/nixl
    [ -f bld/build.ninja ] || meson setup bld --prefix=/w/inst --libdir=lib64 --buildtype=release \
      -Denable_plugins=RADOS -Dwerror=false -Dbuild_tests=false -Dbuild_examples=false >/w/meson.log
    ninja -C bld -j "$JOBS" >/w/ninja.log || { tail -30 /w/ninja.log; exit 1; }
    meson install -C bld --no-rebuild >/dev/null
    test -f /w/inst/lib64/plugins/libplugin_RADOS.so
    s=/w/lmcache/csrc/storage_backends
    g++ -std=c++20 -O2 -pthread -I$s -I$s/nixl -I/w/inst/include \
      /src/nxbench.cpp $s/nixl/connector.cpp $s/nixl/storage.cpp \
      /w/inst/lib64/libnixl.so /w/inst/lib64/libnixl_build.so /w/inst/lib64/libserdes.so \
      -Wl,-rpath,/w/inst/lib64 -o /w/nxbench'
  echo "built $W/nxbench"
}

down() {
  local i
  for i in 0 1; do tc nvosd-stop $i >/dev/null 2>&1 || true; done
  tc down >/dev/null
  tc purge
}

up() {
  local kind=$1 i id cpus pid
  [[ $kind == nvosd || $kind == bluestore ]] || { echo "up nvosd|bluestore" >&2; exit 2; }
  down
  tc up >/dev/null
  tc ceph config set global osd_pool_default_pg_autoscale_mode off
  for i in 0 1; do
    cpus=$((i * 2))-$((i * 2 + 1))
    if [[ $kind == nvosd ]]; then
      id=$(tc create-osd)
      "$NVOSD_BUILD/nvosd/tools/osd/nvosd-osd" --osd-data "$NVOSD_CLUSTER/osd/$id" \
        --mkfs --size 5 --cores 2 >/dev/null 2>&1
      tc nvosd-start "$id" --cpus "$cpus" >/dev/null
    else
      id=$(tc bluestore-create 5)
      tc bluestore-start "$id" nosync >/dev/null
      pid=$(podman inspect -f '{{.State.Pid}}' "nxb-osd$id")
      taskset -acp "$cpus" "$pid" >/dev/null
    fi
  done
  tc ceph osd pool create nxb 32 32 replicated --autoscale-mode=off --size 1
  tc ceph osd pool application enable nxb nxb
  for i in $(seq 30); do
    tc ceph pg stat | grep -Eq '^([0-9]+) pgs: \1 active\+clean;' && break
    sleep 1
  done
  tc ceph pg stat
}

run() {
  local label=$1 out=$W/$1.csv
  box -v "$NVOSD_CLUSTER/etc:/etc/ceph:ro" -e L="$label" -e NIXL_PLUGIN_DIR=/w/inst/lib64/plugins \
    -e CELLS="${CELLS:-1536,1,64 9216,8,8 9216,1,32 49152,4,4}" -e WORKERS="${WORKERS:-1 4}" \
    -e REPS="${REPS:-3}" -e T="${SECONDS_PER_PHASE:-0.4}" -e EXTRA="${EXTRA:-}" \
    -e CPUS="4-$(($(nproc) - 1))" "$IMG" -c '
    for ((rep = 0; rep < REPS; rep++)); do
      for cell in $CELLS; do for w in $WORKERS; do for m in 0 1; do
        r=$(( (m + rep) % 2 ))   # swap the order every repeat
        taskset -c "$CPUS" timeout 60 /w/nxbench /etc/ceph/ceph.conf nxb "$L" $r $w ${cell//,/ } "$T" $EXTRA ||
          echo "$L,FAILED,$r,$w,$cell"
      done; done; done
    done' >"$out"
  summary "$out"
}
summary() { python3 "$root/bench/nixl/summary.py" "$@"; }

case ${1:-} in
  build) build ;;
  up) up "${2:-nvosd}" ;;
  run) run "${2:?label}" ;;
  down) down ;;
  summary) shift; summary "$@" ;;
  *) sed -n '2,19p' "$0"; exit 2 ;;
esac
