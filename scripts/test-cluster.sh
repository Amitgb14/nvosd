#!/usr/bin/env bash
# A small Ceph cluster for nvosd tests: 1 mon + 1 mgr, no OSDs, in podman.
# Separate from localceph: own container names (nvosd-*), mon port 13300,
# data under build/cluster. Do not run at the same time as localceph (both
# use the 6800-7300 port range for mgr and OSDs).
#
# Usage: scripts/test-cluster.sh up | down | purge | status
#        scripts/test-cluster.sh ceph ARGS...          (any ceph command)
#        scripts/test-cluster.sh create-osd            (prints the new id)
#        scripts/test-cluster.sh env                   (CEPH_CONF, CEPH_KEYRING)
#        scripts/test-cluster.sh bluestore-create [GiB] (classic BlueStore OSD
#                                 on an image file; prints the id)
#        scripts/test-cluster.sh bluestore-start ID [nosync]
#        scripts/test-cluster.sh bluestore-stop ID
#        scripts/test-cluster.sh nvosd-start ID [nvosd-osd options...]
#        scripts/test-cluster.sh nvosd-stop ID   (SIGTERM, waits for exit)
#   NVOSD_NAME=x: containers x-mon, x-mgr, x-osdN, label x=1, and OSD logs
#   and pids in the cluster directory, to run beside another test cluster
#   (give it its own NVOSD_CLUSTER and MON_PORT). NVOSD_BUILD: build directory.
#   nosync: LD_PRELOAD shim making fsync/fdatasync no-ops (lab mode, for
#   comparing with nvosd --durability lab; never for data you want).
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
build=${NVOSD_BUILD:-$root/build}
D=${NVOSD_CLUSTER:-$root/build/cluster}
N=${NVOSD_NAME:-nvosd}
[[ $N == nvosd ]] && run=$build || run=$D
IMAGE=${IMAGE:-quay.io/ceph/ceph:v21.2.0}
RT=${RT:-podman}
MON_PORT=${MON_PORT:-13300}
IP=127.0.0.1

vols=(-v "$D/etc:/etc/ceph:z" -v "$D/mon:/var/lib/ceph/mon:z" -v "$D/mgr:/var/lib/ceph/mgr:z")
ctool() { local p=$1; shift; "$RT" run --rm -i --net=host "${vols[@]}" --entrypoint "$p" "$IMAGE" "$@"; }
running() { "$RT" container inspect -f '{{.State.Running}}' "$1" 2>/dev/null | grep -q true; }
start() {  # start NAME PROG ARGS...
  local name=$1 prog=$2; shift 2
  "$RT" rm -f "$name" >/dev/null 2>&1 || true
  "$RT" run -d --name "$name" --label "$N=1" --net=host "${vols[@]}" \
    --entrypoint "$prog" "$IMAGE" -f --default-log-to-file=false \
    --default-log-to-stderr=true --default-err-to-stderr=true \
    --default-mon-cluster-log-to-stderr=true "$@" >/dev/null
}
ceph_cmd() { "$RT" exec -i "$N-mon" ceph --connect-timeout 15 "$@"; }

create() {
  mkdir -p "$D"/{etc,mon,mgr,osd}
  local fsid; fsid=$(uuidgen)
  cat >"$D/etc/ceph.conf" <<CONF
[global]
fsid = $fsid
mon_host = v2:$IP:$MON_PORT
public_network = $IP/32
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
auth_allow_insecure_global_id_reclaim = false
osd_pool_default_size = 1
osd_pool_default_min_size = 1
mon_allow_pool_size_one = true
mon_warn_on_pool_no_redundancy = false
osd_crush_chooseleaf_type = 0
mon_allow_pool_delete = true
mon_data_avail_warn = 5
mon_data_avail_crit = 2
# Every OSD is on this host: count failure reporters per OSD, not per host.
mon_osd_reporter_subtree_level = osd
CONF
  ctool ceph-authtool --create-keyring /etc/ceph/ceph.mon.keyring --gen-key -n mon. --cap mon 'allow *' >/dev/null
  ctool ceph-authtool --create-keyring /etc/ceph/ceph.client.admin.keyring --gen-key -n client.admin \
    --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' --cap mds 'allow *' >/dev/null
  ctool ceph-authtool /etc/ceph/ceph.mon.keyring --import-keyring /etc/ceph/ceph.client.admin.keyring >/dev/null
  ctool monmaptool --create --fsid "$fsid" --addv a "[v2:$IP:$MON_PORT]" /etc/ceph/monmap >/dev/null
  mkdir -p "$D/mon/ceph-a"
  ctool ceph-mon --mkfs -i a --monmap /etc/ceph/monmap --keyring /etc/ceph/ceph.mon.keyring
  chmod 600 "$D"/etc/*.keyring
}

up() {
  [[ -f $D/etc/ceph.conf ]] || create
  running "$N-mon" || start "$N-mon" ceph-mon -i a --public-addrv "[v2:$IP:$MON_PORT]"
  for _ in $(seq 30); do ceph_cmd -s >/dev/null 2>&1 && break; sleep 1; done
  if [[ ! -f $D/mgr/ceph-x/keyring ]]; then
    mkdir -p "$D/mgr/ceph-x"
    ceph_cmd auth get-or-create mgr.x mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
      >"$D/mgr/ceph-x/keyring"
  fi
  running "$N-mgr" || start "$N-mgr" ceph-mgr -i x
  for _ in $(seq 60); do ceph_cmd mgr stat -f json 2>/dev/null | grep -q '"available": *true' && break; sleep 1; done
  status
}

create_osd() {
  local uuid id dir
  uuid=$(uuidgen)
  id=$(ceph_cmd osd new "$uuid")
  dir=$D/osd/$id
  mkdir -p "$dir"
  ceph_cmd auth get-or-create "osd.$id" mon 'allow profile osd' mgr 'allow profile osd' \
    osd 'allow *' >"$dir/keyring"
  chmod 600 "$dir/keyring"
  echo "$uuid" >"$dir/fsid"
  echo "$id"
}

# Classic BlueStore OSD for comparisons. CRUSH device class "bluestore".
osd_vols() { echo -v "$D/osd/$1:/var/lib/ceph/osd/ceph-$1:z" -v "$build:/nvosd-build:ro,z"; }
bluestore_create() {
  local size=${1:-4} id uuid
  id=$(create_osd)
  uuid=$(cat "$D/osd/$id/fsid")
  # shellcheck disable=SC2046
  "$RT" run --rm -i --net=host "${vols[@]}" $(osd_vols "$id") --entrypoint ceph-osd "$IMAGE" \
    --mkfs -i "$id" --osd-uuid "$uuid" --osd-objectstore bluestore \
    --bluestore-block-create=true --bluestore-block-size "$((size << 30))" \
    --osd-data "/var/lib/ceph/osd/ceph-$id" --keyring "/var/lib/ceph/osd/ceph-$id/keyring" \
    --default-log-to-file=false >/dev/null 2>&1
  ceph_cmd osd crush add "osd.$id" 0.01 "host=$(hostname -s)" root=default >/dev/null
  ceph_cmd osd crush rm-device-class "$id" >/dev/null 2>&1 || true
  ceph_cmd osd crush set-device-class bluestore "$id" >/dev/null
  echo "$id"
}
bluestore_start() {
  local id=$1 env=()
  [[ ${2:-} == nosync ]] && env=(-e LD_PRELOAD=/nvosd-build/nosync.so)
  if [[ ${2:-} == nosync && ! -f $build/nosync.so ]]; then
    printf 'int fsync(int fd){return 0;}\nint fdatasync(int fd){return 0;}\n' |
      gcc -x c -shared -fPIC -nostdlib -O2 -o "$build/nosync.so" -
  fi
  "$RT" rm -f "$N-osd$id" >/dev/null 2>&1 || true
  # shellcheck disable=SC2046
  "$RT" run -d --name "$N-osd$id" --label "$N=1" --net=host "${env[@]}" "${vols[@]}" \
    $(osd_vols "$id") --entrypoint ceph-osd "$IMAGE" -f -i "$id" \
    --osd-data "/var/lib/ceph/osd/ceph-$id" --keyring "/var/lib/ceph/osd/ceph-$id/keyring" \
    --osd-class-update-on-start=false --osd-crush-update-on-start=false \
    --default-log-to-file=false --default-log-to-stderr=true >/dev/null
  for _ in $(seq 60); do
    ceph_cmd osd dump -f json 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if any(o['osd']==$id and o['up'] for o in d['osds']) else 1)" && break
    sleep 1
  done
  ceph_cmd osd tree
}

# Our OSD, on the host. Log: build/osdID.log, pid: build/osdID.pid.
nvosd_start() {
  local id=$1; shift
  local pidf=$run/osd$id.pid log=$run/osd$id.log
  if [[ -f $pidf ]] && kill -0 "$(cat "$pidf")" 2>/dev/null; then
    echo "osd.$id already running (pid $(cat "$pidf"))" >&2; return 1
  fi
  nohup "$build/nvosd/tools/osd/nvosd-osd" --osd-data "$D/osd/$id" -c "$D/etc/ceph.conf" "$@" \
    >"$log" 2>&1 &
  echo $! >"$pidf"
  for _ in $(seq 60); do
    grep -q "is up in epoch" "$log" && { cat "$log"; return 0; }
    kill -0 "$(cat "$pidf")" 2>/dev/null || { cat "$log"; return 1; }
    sleep 0.5
  done
  echo "osd.$id did not come up; see $log" >&2; return 1
}
nvosd_stop() {
  local id=$1 pidf=$run/osd$1.pid pid
  [[ -f $pidf ]] || return 0
  pid=$(cat "$pidf")
  if kill -TERM "$pid" 2>/dev/null; then
    for _ in $(seq 120); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    if kill -0 "$pid" 2>/dev/null; then
      echo "osd.$id did not exit in 60s; killing" >&2; kill -9 "$pid"
    fi
  fi
  rm -f "$pidf"
  tail -1 "$run/osd$id.log"
}

status() { ceph_cmd -s; }

case ${1:-} in
  up) up ;;
  down) "$RT" ps -aq --filter label="$N"=1 | xargs -r "$RT" rm -f >/dev/null 2>&1 || true; "$RT" rm -f "$N-mgr" "$N-mon" >/dev/null 2>&1 || true; echo "stopped (data kept in $D)" ;;
  purge) "$RT" rm -f "$N-mgr" "$N-mon" >/dev/null 2>&1 || true; "$RT" unshare rm -rf "$D"; echo "removed $D" ;;
  status) status ;;
  ceph) shift; ceph_cmd "$@" ;;
  create-osd) create_osd ;;
  nvosd-start) shift; nvosd_start "$@" ;;
  nvosd-stop) nvosd_stop "$2" ;;
  bluestore-create) shift; bluestore_create "$@" ;;
  bluestore-start) shift; bluestore_start "$@" ;;
  bluestore-stop) "$RT" stop -t 30 "$N-osd$2" >/dev/null; "$RT" rm -f "$N-osd$2" >/dev/null ;;
  env) echo "export CEPH_CONF=$D/etc/ceph.conf CEPH_KEYRING=$D/etc/ceph.client.admin.keyring" ;;
  *) sed -n '2,23p' "$0"; exit 2 ;;
esac
