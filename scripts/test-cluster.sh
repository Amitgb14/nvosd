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
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
D=${NVOSD_CLUSTER:-$root/build/cluster}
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
  "$RT" run -d --name "$name" --label nvosd=1 --net=host "${vols[@]}" \
    --entrypoint "$prog" "$IMAGE" -f --default-log-to-file=false \
    --default-log-to-stderr=true --default-err-to-stderr=true \
    --default-mon-cluster-log-to-stderr=true "$@" >/dev/null
}
ceph_cmd() { "$RT" exec -i nvosd-mon ceph --connect-timeout 15 "$@"; }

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
  running nvosd-mon || start nvosd-mon ceph-mon -i a --public-addrv "[v2:$IP:$MON_PORT]"
  for _ in $(seq 30); do ceph_cmd -s >/dev/null 2>&1 && break; sleep 1; done
  if [[ ! -f $D/mgr/ceph-x/keyring ]]; then
    mkdir -p "$D/mgr/ceph-x"
    ceph_cmd auth get-or-create mgr.x mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
      >"$D/mgr/ceph-x/keyring"
  fi
  running nvosd-mgr || start nvosd-mgr ceph-mgr -i x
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

status() { ceph_cmd -s; }

case ${1:-} in
  up) up ;;
  down) "$RT" rm -f nvosd-mgr nvosd-mon >/dev/null 2>&1 || true; echo "stopped (data kept in $D)" ;;
  purge) "$RT" rm -f nvosd-mgr nvosd-mon >/dev/null 2>&1 || true; "$RT" unshare rm -rf "$D"; echo "removed $D" ;;
  status) status ;;
  ceph) shift; ceph_cmd "$@" ;;
  create-osd) create_osd ;;
  env) echo "export CEPH_CONF=$D/etc/ceph.conf CEPH_KEYRING=$D/etc/ceph.client.admin.keyring" ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
