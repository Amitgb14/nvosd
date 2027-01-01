#!/usr/bin/env bash
# A small Ceph cluster for nvosd tests: 1 mon + 1 mgr, no OSDs, in podman.
# Separate from localceph: own container names (nvosd-*), mon port 13300,
# data under build/cluster. Do not run at the same time as localceph (both
# use the 6800-7300 port range for mgr and OSDs).
#
# Usage: scripts/test-cluster.sh up | down | purge | status
#                                 (purge deletes all data; it refuses while
#                                 an OSD runs on it: stop the OSDs first)
#                                 (up, down and purge leave the containers of
#                                 a cluster in another directory alone)
#        scripts/test-cluster.sh ceph ARGS...          (any ceph command)
#        scripts/test-cluster.sh create-osd            (prints the new id)
#        scripts/test-cluster.sh env                   (CEPH_CONF, CEPH_KEYRING)
#        scripts/test-cluster.sh bluestore-create [GiB] (classic BlueStore OSD
#                                 on an image file; prints the id)
#        scripts/test-cluster.sh bluestore-start ID [nosync]
#        scripts/test-cluster.sh bluestore-stop ID
#        scripts/test-cluster.sh nvosd-start ID [nvosd-osd options...]
#                                 (NVOSD_OSD: the program, if another build's)
#        scripts/test-cluster.sh nvosd-stop ID   (SIGTERM, waits for exit)
#   nosync: LD_PRELOAD shim making fsync/fdatasync no-ops (lab mode, for
#   comparing with nvosd --durability lab; never for data you want).
set -euo pipefail
shopt -s inherit_errexit  # a failure in $(...) counts, too
root=$(cd "$(dirname "$0")/.." && pwd)
D=${NVOSD_CLUSTER:-$root/build/cluster}
IMAGE=${IMAGE:-quay.io/ceph/ceph:v21.2.0}
RT=${RT:-podman}
MON_PORT=${MON_PORT:-13300}
IP=127.0.0.1

die() { echo "test-cluster: $*" >&2; exit 1; }
vols=(-v "$D/etc:/etc/ceph:z" -v "$D/mon:/var/lib/ceph/mon:z" -v "$D/mgr:/var/lib/ceph/mgr:z")
ctool() { local p=$1; shift; "$RT" run --rm -i --net=host "${vols[@]}" --entrypoint "$p" "$IMAGE" "$@"; }
running() { "$RT" container inspect -f '{{.State.Running}}' "$1" 2>/dev/null | grep -q true; }
# The container names are the same for every cluster on this host, whichever
# directory it is in. All of them that exist, "NAME STATE" a line:
containers() {
  "$RT" ps -a --format '{{.Names}} {{.State}}' | awk '$1 ~ /^nvosd-(mon|mgr|osd[0-9]+)$/'
}
# Whether container $1 is of the cluster in $D; its data is in $theirs if not.
ours() {
  theirs=$("$RT" container inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/ceph"}}{{.Source}}{{end}}{{end}}' "$1") ||
    die "cannot tell whose container $1 is; nothing done"
  [[ $theirs && $(realpath -m "$theirs") == "$(realpath -m "$D/etc")" ]] && return 0
  theirs=${theirs%/etc}
  return 1
}
# Before a container of that name is used, replaced or removed.
refuse_theirs() {
  local all n
  all=$(containers) || die "cannot list the containers; nothing done"
  for n; do
    if grep -q "^$n " <<<"$all" && ! ours "$n"; then
      die "the container $n is of another cluster, in ${theirs:-?}; nothing done.
To remove its containers (its data stays): NVOSD_CLUSTER=${theirs:-DIR} $0 down"
    fi
  done
}
# Removes our containers among the names on stdin; tells of the others.
remove_ours() {
  local n _ mine=()
  while read -r n _; do
    [[ $n ]] || continue
    if ours "$n"; then mine+=("$n"); else echo "left $n alone: it is of another cluster, in ${theirs:-?}" >&2; fi
  done
  [[ ${#mine[@]} == 0 ]] || "$RT" rm -f "${mine[@]}" >/dev/null 2>&1 || true
  for n in "${mine[@]}"; do ! running "$n" || die "cannot stop $n; nothing deleted"; done
}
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
osd_pool_default_pg_autoscale_mode = off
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
  refuse_theirs nvosd-mon nvosd-mgr
  [[ -f $D/etc/ceph.conf ]] || create
  running nvosd-mon || start nvosd-mon ceph-mon -i a --public-addrv "[v2:$IP:$MON_PORT]"
  local ok="" key=$D/mgr/ceph-x/keyring old=-1
  for _ in $(seq 30); do
    ceph_cmd -s >/dev/null 2>&1 && { ok=1; break; }
    running nvosd-mon || die "the monitor exited; see $RT logs nvosd-mon"
    sleep 1
  done
  [[ $ok ]] || die "the monitor does not answer; see $RT logs nvosd-mon"
  if [[ ! -s $key ]]; then  # (a failed "up" of an older script left an empty one)
    mkdir -p "$D/mgr/ceph-x"
    ceph_cmd auth get-or-create mgr.x mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
      >"$key.new" && [[ -s $key.new ]] || { rm -f "$key.new" "$key"; die "cannot create the manager's key"; }
    mv "$key.new" "$key"
  fi
  if ! running nvosd-mgr; then
    # The monitor's map may still have the last manager as available: wait
    # for a newer one.
    old=$(mgr_stat epoch) || die "cannot read the manager's state"
    start nvosd-mgr ceph-mgr -i x
  fi
  ok=""
  for _ in $(seq 60); do
    [[ $(mgr_stat available || true) == True ]] && (( $(mgr_stat epoch || echo -1) > old )) && { ok=1; break; }
    running nvosd-mgr || die "the manager exited; see $RT logs nvosd-mgr"
    sleep 1
  done
  [[ $ok ]] || die "the manager did not become available; see $RT logs nvosd-mgr"
  status
}
mgr_stat() { ceph_cmd mgr stat -f json 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1" 2>/dev/null; }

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
osd_vols() { echo -v "$D/osd/$1:/var/lib/ceph/osd/ceph-$1:z" -v "$root/build:/nvosd-build:ro,z"; }
# BlueStore takes a store in a file for a hard disk (it finds no drive behind it), and then has one queue, not 8, and
# writes small data twice: not what it does on the NVMe drive that the file is on (#204).
BLUESTORE_SSD=--bluestore-debug-enforce-settings=ssd
bluestore_create() {
  local size=${1:-4} id uuid
  id=$(create_osd)
  uuid=$(cat "$D/osd/$id/fsid")
  # shellcheck disable=SC2046
  "$RT" run --rm -i --net=host "${vols[@]}" $(osd_vols "$id") --entrypoint ceph-osd "$IMAGE" \
    --mkfs -i "$id" --osd-uuid "$uuid" --osd-objectstore bluestore $BLUESTORE_SSD \
    --bluestore-block-create=true --bluestore-block-size "$((size << 30))" \
    --osd-data "/var/lib/ceph/osd/ceph-$id" --keyring "/var/lib/ceph/osd/ceph-$id/keyring" \
    --default-log-to-file=false >/dev/null 2>&1
  ceph_cmd osd crush add "osd.$id" 0.01 "host=$(hostname -s)" root=default >/dev/null
  ceph_cmd osd crush rm-device-class "$id" >/dev/null 2>&1 || true
  ceph_cmd osd crush set-device-class bluestore "$id" >/dev/null
  echo "$id"
}
# The epoch in which osd.$1 last came up; empty if it is down.
up_from() {
  ceph_cmd osd dump -f json 2>/dev/null | python3 -I -c '
import json, sys
print(*[o["up_from"] for o in json.load(sys.stdin)["osds"] if o["osd"] == int(sys.argv[1]) and o["up"]])' "$1" 2>/dev/null
}
bluestore_start() {
  local id=$1 env=() before now meta
  refuse_theirs nvosd-mon "nvosd-osd$id"
  [[ ${2:-} == nosync ]] && env=(-e LD_PRELOAD=/nvosd-build/nosync.so)
  if [[ ${2:-} == nosync && ! -f $root/build/nosync.so ]]; then
    printf 'int fsync(int fd){return 0;}\nint fdatasync(int fd){return 0;}\n' |
      gcc -x c -shared -fPIC -nostdlib -O2 -o "$root/build/nosync.so" -
  fi
  # After a crash the map can have it up from before: wait for a newer epoch.
  before=$(up_from "$id") || die "cannot read the OSD map"
  "$RT" rm -f "nvosd-osd$id" >/dev/null 2>&1 || true
  # shellcheck disable=SC2046
  "$RT" run -d --name "nvosd-osd$id" --label nvosd=1 --net=host "${env[@]}" "${vols[@]}" \
    $(osd_vols "$id") --entrypoint ceph-osd "$IMAGE" -f -i "$id" $BLUESTORE_SSD \
    --osd-data "/var/lib/ceph/osd/ceph-$id" --keyring "/var/lib/ceph/osd/ceph-$id/keyring" \
    --osd-class-update-on-start=false --osd-crush-update-on-start=false \
    --default-log-to-file=false --default-log-to-stderr=true >/dev/null
  for _ in $(seq 60); do
    now=$(up_from "$id" || true)
    if [[ $now && $now != "$before" ]]; then
      meta=$(ceph_cmd osd metadata "$id") || die "osd.$id is up, but its metadata cannot be read: does the monitor answer?"
      grep -q '"rotational": "0"' <<<"$meta" || die "osd.$id does not run with BlueStore's settings for an SSD (rotational in: ceph osd metadata $id)"
      ceph_cmd osd tree; return 0
    fi
    running "nvosd-osd$id" || die "osd.$id exited; see $RT logs nvosd-osd$id"
    sleep 1
  done
  die "osd.$id did not come up; see $RT logs nvosd-osd$id"
}

# Our OSD, on the host. Log: build/osdID.log, pid: build/osdID.pid.
nvosd_start() {
  local id=$1; shift
  local pidf=$root/build/osd$id.pid log=$root/build/osd$id.log
  if [[ -f $pidf ]] && kill -0 "$(cat "$pidf")" 2>/dev/null; then
    echo "osd.$id already running (pid $(cat "$pidf"))" >&2; return 1
  fi
  # This start writes a new log: what a crash left in the old one is kept (no-crash.sh).
  "$root/scripts/no-crash.sh" --put-away "$id"
  # In a session of its own: a stop signal to the script that starts it (no-crash.sh, timeout, a terminal) goes to
  # that one's process group, and must not stop the OSD. (No job control here, so setsid keeps the pid.)
  setsid nohup "${NVOSD_OSD:-$root/build/nvosd/tools/osd/nvosd-osd}" --osd-data "$D/osd/$id" -c "$D/etc/ceph.conf" "$@" \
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
  local id=$1 pidf=$root/build/osd$1.pid pid
  [[ -f $pidf ]] || return 0
  pid=$(cat "$pidf")
  if kill -TERM "$pid" 2>/dev/null; then
    for _ in $(seq 120); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    if kill -0 "$pid" 2>/dev/null; then
      echo "osd.$id did not exit in 60s; killing" >&2; kill -9 "$pid"
    fi
  fi
  rm -f "$pidf"
  tail -1 "$root/build/osd$id.log"
}

status() { ceph_cmd -s; }

# What uses the stores in $D, one a line: containers of BlueStore OSDs that
# are not stopped, and processes that were given a store as --osd-data or
# have a file in one open (not the pid files: those can be missing or old).
store_users() {
  local all n state
  all=$(containers) || return 1
  while read -r n state; do
    [[ $n == nvosd-osd* ]] && ours "$n" || continue
    [[ ${state,,} =~ ^(exited|stopped|created|configured|initialized|dead)$ ]] || echo "container $n"
  done <<<"$all"
  python3 -I - "$D/osd" <<'PY'
import os, sys

# Where the stores are: a real path, and the id of the OSD. An OSD's directory
# or a file in it (block) can be a link to another disk.
root = os.path.realpath(sys.argv[1])
places = {}
for osd in os.listdir(root) if os.path.isdir(root) else []:
    d = os.path.join(root, osd)
    places[d] = places[os.path.realpath(d)] = osd
    try:
        places.update((os.path.realpath(os.path.join(d, f)), osd) for f in os.listdir(d))
    except OSError:  # not a directory, or not ours to read
        pass


def osd_of(path):
    if path.startswith(root + "/"):  # even if it was deleted already
        return path[len(root) + 1:].split("/")[0]
    while path not in places and len(path) > 1:
        path = os.path.dirname(path)
    return places.get(path)


def link(path):
    try:
        return os.readlink(path)
    except OSError:  # it ended, or it is another user's
        return ""


for pid in filter(str.isdigit, os.listdir("/proc")):
    proc = "/proc/" + pid
    try:
        with open(proc + "/cmdline", "rb") as f:
            args = os.fsdecode(f.read()).split("\0")
    except OSError:
        continue
    used = set()
    for i, a in enumerate(args):
        opt, eq, val = a.partition("=")
        if opt.replace("_", "-") == "--osd-data":
            val = val if eq else args[i + 1] if i + 1 < len(args) else ""
            used.add(os.path.realpath(os.path.join(link(proc + "/cwd"), val)))
    try:
        used.update(link(proc + "/fd/" + fd) for fd in os.listdir(proc + "/fd"))
    except OSError:
        pass
    for i in sorted({osd_of(u) for u in used if u.startswith("/")} - {None}):
        print("osd.%s: pid %s (%s)" % (i, pid, os.path.basename(args[0]) or "?"))
PY
}
# Never under a running OSD: it would go on without its files, keep their disk
# space, and block a new OSD with its id.
refuse_if_used() {
  local users
  users=$(store_users) || die "purge: cannot tell whether an OSD is running; nothing deleted"
  [[ -z $users ]] || die "purge: the OSD stores in $D are in use; nothing deleted:
$users
Stop the OSDs first: $0 nvosd-stop ID (bluestore-stop ID for a container)"
}
purge() {
  refuse_if_used  # before the monitor goes: a clean stop needs it
  local all links
  all=$(containers) || die "purge: cannot list the containers; nothing deleted"
  remove_ours < <(grep -E '^nvosd-(mon|mgr) ' <<<"$all")
  refuse_if_used  # one started meanwhile
  links=$(find "$D/osd/" -maxdepth 2 -type l -printf '%l\n' 2>/dev/null || true)
  "$RT" unshare rm -rf "$D"
  echo "removed $D"
  [[ -z $links ]] || printf 'its links pointed to these, which are still there:\n%s\n' "$links"
}
down() {
  local all
  all=$(containers) || die "cannot list the containers; nothing done"
  remove_ours <<<"$all"
  echo "stopped (data kept in $D)"
}

case ${1:-} in
  up) up ;;
  down) down ;;
  purge) purge ;;
  status) status ;;
  ceph) shift; ceph_cmd "$@" ;;
  create-osd) create_osd ;;
  nvosd-start) shift; nvosd_start "$@" ;;
  nvosd-stop) nvosd_stop "$2" ;;
  bluestore-create) shift; bluestore_create "$@" ;;
  bluestore-start) shift; bluestore_start "$@" ;;
  bluestore-stop) refuse_theirs "nvosd-osd$2"; "$RT" stop -t 30 "nvosd-osd$2" >/dev/null; "$RT" rm -f "nvosd-osd$2" >/dev/null ;;
  env) echo "export CEPH_CONF=$D/etc/ceph.conf CEPH_KEYRING=$D/etc/ceph.client.admin.keyring" ;;
  *) sed -n '2,23p' "$0"; exit 2 ;;
esac
