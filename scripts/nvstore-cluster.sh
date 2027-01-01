#!/usr/bin/env bash
# A small local Ceph cluster whose OSDs run on nvstore (or BlueStore, to
# compare), built by scripts/build-ceph-nvstore.sh. For tests: one host,
# files as devices, no authentication.
#
#   scripts/nvstore-cluster.sh start      make and start the cluster
#   scripts/nvstore-cluster.sh stop       stop its daemons
#   scripts/nvstore-cluster.sh wipe       stop, and delete its data
#   scripts/nvstore-cluster.sh ceph ...   run the ceph CLI against it
#   scripts/nvstore-cluster.sh env        print the environment to use its
#                                         tools by hand (eval "$(... env)")
#   scripts/nvstore-cluster.sh kill-osd N / stop-osd N / start-osd N / osd-dir N
#
# Environment: CLUSTER_DIR (default build/nvstore-cluster), BIN (Ceph's
# build bin/), OBJECTSTORE (nvstore|bluestore, for ceph-osd; nvosd to run
# nvosd's own nvosd-osd, NVOSD_OSD, instead; or flashstore to run croit's
# FlashStore OSD, built with its `lab` feature for file devices, from
# FLASHSTORE_BIN), OSDS (2), OSD_SIZE (8G),
# NVSTORE_SHARDS (1), PORT (first of ten ports; 41000), BIND_PORTS (below),
# ZERO_FILL (1: write
# zeros over an nvstore image before mkfs; see below).
#
# Everything listens on 127.0.0.1, on PORT..PORT+9 only: the monitor on
# PORT, the manager and the OSDs (four each) in the rest. Ten ports hold
# one monitor, one manager and two OSDs.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
dir=${CLUSTER_DIR:-$root/build/nvstore-cluster}
bin=${BIN:-$root/build/ceph-nvstore/bin}
build=$(cd "$bin/.." && pwd)
src=${CEPH_SRC_DIR:-$(sed -n 's/^CMAKE_HOME_DIRECTORY:INTERNAL=//p' "$build/CMakeCache.txt")}
store=${OBJECTSTORE:-nvstore}
nosd=${OSDS:-2}
osd_size=${OSD_SIZE:-8G}
shards=${NVSTORE_SHARDS:-1}
port=${PORT:-${CONCH_PORT:-41000}}
# The manager's and the OSDs' ports: by default the nine after the monitor's;
# BIND_PORTS=A-B to leave some of them to other programs (one OSD needs five
# with the manager, for instance 41005-41009, leaving 41001-41004 free).
bind=${BIND_PORTS:-$((port + 1))-$((port + 9))}
conf=$dir/ceph.conf
nvosd_osd=${NVOSD_OSD:-$root/build/nvosd/tools/osd/nvosd-osd}
# croit-flashstore-osd and croit-flashstore-tool, built from croit's source
# (github.com/croit/ceph-rust) with
#   cargo build --release -p croit-flashstore-osd --features knet,mimalloc,lab
#   cargo build --release -p croit-flashstore-tool --features mimalloc
# The released packages have no file device. One OSD gets four ports, so ten
# ports hold two OSDs: the manager's first, then 4 per OSD.
fs_bin=${FLASHSTORE_BIN:-$root/build/flashstore}

export LD_LIBRARY_PATH=$build/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
export PYTHONPATH=$build/lib/cython_modules/lib.3:$src/src/pybind${PYTHONPATH:+:$PYTHONPATH}
export CEPH_CONF=$conf

ceph() { "$bin/ceph" -c "$conf" "$@"; }

size_bytes() { numfmt --from=iec "$1"; }

write_conf() {
  local fsid=$1
  mkdir -p "$dir/run" "$dir/log"
  cat > "$conf" <<EOF
[global]
fsid = $fsid
mon_host = v2:127.0.0.1:$port
public_addr = 127.0.0.1
public_network = 127.0.0.1/32
ms_bind_msgr1 = false
ms_bind_msgr2 = true
ms_bind_port_min = ${bind%-*}
ms_bind_port_max = ${bind#*-}
auth_cluster_required = none
auth_service_required = none
auth_client_required = none
run_dir = $dir/run
admin_socket = $dir/run/\$name.asok
log_file = $dir/log/\$name.log
pid_file = $dir/run/\$name.pid
osd_pool_default_size = 2
osd_pool_default_min_size = 1
osd_crush_chooseleaf_type = 0
osd_pool_default_pg_autoscale_mode = off
mon_allow_pool_delete = true
mon_allow_pool_size_one = true
mon_warn_on_pool_no_redundancy = false
mon_data_avail_warn = 2
mon_data_avail_crit = 1
erasure_code_dir = $build/lib
plugin_dir = $build/lib
osd_class_dir = $build/lib
mgr_module_path = $src/src/pybind/mgr
mgr_initial_modules =
mgr_data = $dir/mgr.\$id
mon_data = $dir/mon.\$id
osd_data = $dir/osd.\$id
osd_objectstore = $(case $store in nvosd|flashstore) echo nvstore ;; *) echo "$store" ;; esac)
nvstore_block_size = $(size_bytes "$osd_size")
nvstore_shards = $shards
nvstore_durability = flush
bluestore_block_size = $(size_bytes "$osd_size")
bluestore_block_create = true
bluestore_fsck_on_mount = false
# A store in a file counts as a hard disk for BlueStore, and not for nvstore: the same settings for both (#204).
bluestore_debug_enforce_settings = ssd
debug_ms = 0
EOF
}

start_osd() {
  local id=$1
  if [[ -d $dir/fs/ceph-$id ]]; then  # FlashStore: four ports from flashstore_port_base
    nohup "$fs_bin/croit-flashstore-osd" run --id "$id" --conf "$conf" \
      --set osd_data="$dir/fs/ceph-$id" -f >"$dir/log/flashstore.$id.log" 2>&1 &
    echo $! >"$dir/run/osd.$id.pid"
    return
  fi
  if [[ -d $dir/nvosd/$id ]]; then  # nvosd's own OSD: one port, in the foreground
    nohup "$nvosd_osd" --osd-data "$dir/nvosd/$id" -c "$conf" --addr 127.0.0.1 \
      --port $((${bind%-*} + 1 + id)) --durability flush >"$dir/log/nvosd-osd.$id.log" 2>&1 &
    echo $! >"$dir/run/osd.$id.pid"
    return
  fi
  "$bin/ceph-osd" -i "$id" -c "$conf"
}

start() {
  if [[ -f $conf ]]; then  # made before: just start the daemons
    "$bin/ceph-mon" -i a -c "$conf"
    "$bin/ceph-mgr" -i x -c "$conf"
    for d in "$dir"/osd.* "$dir"/nvosd/* "$dir"/fs/ceph-*; do
      [[ -d $d ]] || continue
      local n=${d##*/}
      n=${n#ceph-}
      start_osd "${n#osd.}"
    done
    return
  fi
  local fsid
  fsid=$(uuidgen)
  write_conf "$fsid"
  "$bin/ceph-authtool" --create-keyring "$dir/keyring" --gen-key -n mon. --cap mon 'allow *' >/dev/null
  "$bin/monmaptool" --create --fsid "$fsid" --addv a "[v2:127.0.0.1:$port]" "$dir/monmap" >/dev/null
  mkdir -p "$dir/mon.a"
  "$bin/ceph-mon" --mkfs -i a -c "$conf" --monmap "$dir/monmap" --keyring "$dir/keyring"
  "$bin/ceph-mon" -i a -c "$conf"
  mkdir -p "$dir/mgr.x"
  "$bin/ceph-mgr" -i x -c "$conf"
  for ((i = 0; i < nosd; i++)); do
    local uuid id
    if [[ $store == flashstore ]]; then
      # The tool registers the OSD with the monitor itself. A zero-filled
      # image and --no-discard, for the reason given for nvstore below
      # (FlashStore's own prepare would punch holes in all of it).
      mkdir -p "$dir/fs"
      cat >>"$conf" <<EOF
[osd.$i]
flashstore_port_base = $((${bind%-*} + 1 + 4 * i))
flashstore_cores = $shards
flashstore_hugepages_mb = 0
EOF
      dd if=/dev/zero of="$dir/fs/block$i" bs=16M count=$(($(size_bytes "$osd_size") >> 24)) \
        oflag=direct status=none
      "$fs_bin/croit-flashstore-tool" prepare --dev "file:$dir/fs/block$i" --id "$i" \
        --store-shards "$shards" --no-discard --conf "$conf" --mon-host "v2:127.0.0.1:$port" \
        --osd-data-root "$dir/fs" >"$dir/log/flashstore.$i.prepare" 2>&1
      start_osd "$i"
      continue
    fi
    uuid=$(uuidgen)
    id=$(ceph osd new "$uuid")
    if [[ $store == nvosd ]]; then
      mkdir -p "$dir/nvosd/$id"
      ceph auth get-or-create "osd.$id" mon 'allow profile osd' mgr 'allow profile osd' \
        osd 'allow *' >"$dir/nvosd/$id/keyring"
      echo "$uuid" >"$dir/nvosd/$id/fsid"
      "$nvosd_osd" --osd-data "$dir/nvosd/$id" --mkfs --size $(($(size_bytes "$osd_size") >> 30)) \
        --cores 1 >"$dir/log/nvosd-osd.$id.mkfs" 2>&1
    else
      mkdir -p "$dir/osd.$id"
      # On a filesystem, a fallocated block the store writes for the first
      # time makes the next fdatasync commit filesystem metadata too: a
      # 4 KiB write at queue depth 1 took 10.7 ms instead of 4.6. A raw
      # device has no such cost; zeros give an image file the same.
      if [[ $store == nvstore && ${ZERO_FILL:-1} == 1 ]]; then
        dd if=/dev/zero of="$dir/osd.$id/block" bs=16M count=$(($(size_bytes "$osd_size") >> 24)) \
          oflag=direct status=none
      fi
      "$bin/ceph-osd" -i "$id" -c "$conf" --mkfs --osd-uuid "$uuid" >/dev/null 2>"$dir/log/osd.$id.mkfs"
    fi
    start_osd "$id"
  done
  for ((t = 0; t < 120; t++)); do
    up=$(ceph osd stat -f json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["num_up_osds"])' || echo 0)
    [[ $up == "$nosd" ]] && break
    sleep 1
  done
  ceph -s
}

stop_pidfile() {
  local f=$1 pid
  [[ -f $f ]] || return 0
  pid=$(cat "$f")
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid"
    for ((t = 0; t < 60 && $(kill -0 "$pid" 2>/dev/null && echo 1 || echo 0); t++)); do sleep 0.5; done
    kill -0 "$pid" 2>/dev/null && kill -9 "$pid"
  fi
  rm -f "$f"
}

stop() {
  for f in "$dir"/run/osd.*.pid; do [[ -e $f ]] && stop_pidfile "$f"; done
  stop_pidfile "$dir/run/mgr.x.pid"
  stop_pidfile "$dir/run/mon.a.pid"
}

case ${1:-} in
  start) start ;;
  stop) stop ;;
  wipe) stop; rm -rf "$dir" ;;
  ceph) shift; ceph "$@" ;;
  env)
    echo "export LD_LIBRARY_PATH='$LD_LIBRARY_PATH' PYTHONPATH='$PYTHONPATH' CEPH_CONF='$conf' PATH='$bin':\$PATH"
    ;;
  kill-osd) kill -9 "$(cat "$dir/run/osd.$2.pid")"; rm -f "$dir/run/osd.$2.pid" ;;
  stop-osd)  # SIGTERM, and wait for it to exit
    pid=$(cat "$dir/run/osd.$2.pid")
    kill "$pid"
    for ((t = 0; t < 120; t++)); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    rm -f "$dir/run/osd.$2.pid" ;;
  osd-dir)
    for d in "$dir/osd.$2" "$dir/nvosd/$2" "$dir/fs/ceph-$2"; do [[ -d $d ]] && echo "$d" && break; done ;;
  start-osd) start_osd "$2" ;;
  *) sed -n '2,20p' "$0"; exit 1 ;;
esac
