#!/usr/bin/env bash
# Add nvosd OSDs to an existing Ceph cluster (v21.2.0), next to its
# ceph-osd OSDs, and run them from the nvosd container image.
#
#   nvosd-deploy.sh setup [--failure-domain host|osd]
#       Once per cluster: the CRUSH root "nvosd" and the rule "nvosd". Run
#       again, it turns the PG autoscaler off on every pool on that rule.
#   nvosd-deploy.sh pool NAME PGS [--size N] [--application APP]
#       A pool on nvosd, with the PG autoscaler off: nvosd cannot split PGs,
#       so pg_num must never change (application default rados).
#   nvosd-deploy.sh add (--device DEV --yes-destroy-data | --file PATH --size GiB)
#                       [--cores N] [--cpus LIST] [--durability flush|plp]
#                       [--lab] [--addr IP] [--host NAME] [--cache-mb N]
#                       [--poll | --poll-idle-us N | --no-poll] [--port N]
#       Create an OSD, format DEV (or an image file, for tests), put it in
#       the nvosd root and start it. Prints its id. A core polls, and sleeps
#       after 2 ms without work; --poll-idle-us N changes that time, --poll
#       never sleeps (one CPU busy per core: pin with --cpus), --no-poll
#       sleeps at once. --port fixes its port (default: any free one). Later
#       starts keep these choices.
#   nvosd-deploy.sh start ID | stop ID | status
#   nvosd-deploy.sh unit ID          print a systemd unit that runs it
#   nvosd-deploy.sh remove ID --yes  drain it, stop it, purge it
#
# One cluster, two kinds of OSD. nvosd OSDs cannot yet share a PG with
# ceph-osd OSDs, so they live under a CRUSH root of their own ("nvosd",
# hosts named HOST-nvosd) and only pools with the "nvosd" rule use them;
# rules that take the "default" root never reach them. See deploy/README.md.
#
# Run on the OSD's host, with an admin ceph CLI: as root for a cluster
# with devices, or as a user with rootless podman and --file OSDs (as with
# localceph). Environment:
#   CEPH       the ceph command (default "ceph"; e.g. "cephadm shell -- ceph"
#              or "localceph.sh ceph")
#   IMAGE      the nvosd image (default localhost/nvosd:latest)
#   DATA_ROOT  where OSD directories go (default /var/lib/nvosd as root,
#              ~/.local/share/nvosd otherwise)
#   RT         podman (default) or docker
set -euo pipefail
read -ra CEPH <<<"${CEPH:-ceph}"
IMAGE=${IMAGE:-localhost/nvosd:latest}
if [[ $EUID == 0 ]]; then DATA_ROOT=${DATA_ROOT:-/var/lib/nvosd}; else DATA_ROOT=${DATA_ROOT:-$HOME/.local/share/nvosd}; fi
RT=${RT:-podman}
ROOT_BUCKET=nvosd CLASS=nvosd RULE=nvosd

die() { echo "nvosd-deploy: $*" >&2; exit 1; }
ceph_() { "${CEPH[@]}" "$@"; }
usage() { sed -n '2,26p' "$0"; exit "${1:-0}"; }
name() { echo "nvosd-osd.$1"; }
undo() {
  local rc=$?
  echo "nvosd-deploy: failed; removing osd.$undo_id" >&2
  "$RT" rm -f "$(name "$undo_id")" >/dev/null 2>&1 || true
  ceph_ osd purge "$undo_id" --yes-i-really-mean-it >/dev/null 2>&1 || true
  rm -rf "${undo_dir:?}"
  [[ -z $undo_file ]] || rm -f "$undo_file"
  exit "$rc"
}

setup() {
  local fd=host
  while [[ $# -gt 0 ]]; do
    case $1 in
      --failure-domain) fd=$2; shift 2 ;;
      *) die "setup: unknown option $1" ;;
    esac
  done
  ceph_ osd crush ls "$ROOT_BUCKET" >/dev/null 2>&1 || ceph_ osd crush add-bucket "$ROOT_BUCKET" root >/dev/null
  if ! ceph_ osd crush rule ls | grep -qx "$RULE"; then
    # No device class: the root holds only nvosd OSDs, and Ceph refuses a
    # class rule on a root with no device of that class yet.
    ceph_ osd crush rule create-replicated "$RULE" "$ROOT_BUCKET" "$fd"
  fi
  local p
  for p in $(autoscaling_pools); do
    ceph_ osd pool set "$p" pg_autoscale_mode off >/dev/null
    echo "pool $p: PG autoscaler turned off (nvosd cannot split PGs)"
  done
  echo "root $ROOT_BUCKET and rule $RULE ready (failure domain $fd)."
  echo "Pools on nvosd: $(basename "$0") pool NAME PGS (keeps the autoscaler off)"
}

# Pools on the nvosd rule whose PG autoscaler is on: it would raise
# pg_num, and nvosd cannot split PGs (objects in the new PGs are lost).
autoscaling_pools() {
  local rule
  rule=$(ceph_ osd crush rule dump "$RULE" -f json 2>/dev/null |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["rule_id"])' 2>/dev/null) || return 0
  ceph_ osd pool ls detail -f json | python3 -c '
import json, sys
for p in json.load(sys.stdin):
    if p["crush_rule"] == int(sys.argv[1]) and p.get("pg_autoscale_mode") != "off":
        print(p["pool_name"])' "$rule"
}

pool() {
  local name=${1:-} pgs=${2:-} size="" app=rados
  [[ -n $name && -n $pgs ]] || die "pool: give NAME PGS"
  shift 2
  while [[ $# -gt 0 ]]; do
    case $1 in
      --size) size=$2; shift 2 ;;
      --application) app=$2; shift 2 ;;
      *) die "pool: unknown option $1" ;;
    esac
  done
  [[ $pgs =~ ^[1-9][0-9]*$ ]] || die "pool: PGS must be a number (it can never change: pick it for the pool's final size)"
  [[ -z $size || $size =~ ^[1-9][0-9]*$ ]] || die "pool: --size must be a number"
  ceph_ osd crush rule dump "$RULE" -f json >/dev/null 2>&1 || die "no rule $RULE; run setup first"
  ceph_ osd pool create "$name" "$pgs" "$pgs" replicated "$RULE" --autoscale-mode off
  if [[ -n $size ]]; then
    if [[ $size == 1 ]]; then ceph_ osd pool set "$name" size 1 --yes-i-really-mean-it
    else ceph_ osd pool set "$name" size "$size"; fi
  fi
  ceph_ osd pool application enable "$name" "$app" >/dev/null
  echo "pool $name: $pgs PGs on rule $RULE, autoscaler off${size:+, size $size}, application $app"
}

# A device we may format: a whole, unused block device.
check_device() {
  local dev=$1 real base
  real=$(readlink -f "$dev")
  [[ -b $real ]] || die "$dev is not a block device"
  base=$(basename "$real")
  [[ -e /sys/class/block/$base/partition ]] && die "$dev is a partition; give a whole device"
  if compgen -G "/sys/class/block/$base/$base*" >/dev/null; then
    die "$dev has partitions; wipe it first (wipefs -a) if it is really unused"
  fi
  if [[ -n $(ls -A "/sys/class/block/$base/holders" 2>/dev/null) ]]; then
    die "$dev is in use (LVM, dm or md holds it; a ceph-osd's device?)"
  fi
  grep -q "^$real " /proc/mounts && die "$dev is mounted"
  local sig
  sig=$(blkid -p -o value -s TYPE "$real" 2>/dev/null || true)
  [[ -z $sig ]] || die "$dev holds a $sig signature; wipe it first if it is really unused"
}

# This host's address in the cluster's public network.
public_addr() {
  local net mon
  net=$(ceph_ config get mon public_network 2>/dev/null | tr -d '[:space:]' | cut -d, -f1)
  if [[ -z $net ]]; then
    # Not in the monitors' config (localceph keeps it in ceph.conf only):
    # this host's address on the way to the first monitor.
    mon=$(ceph_ mon dump -f json 2>/dev/null | python3 -c '
import json, sys
a = json.load(sys.stdin)["mons"][0]["public_addrs"]["addrvec"][0]["addr"]
print(a.rsplit(":", 1)[0].strip("[]"))') || die "no public_network and no monitor address; pass --addr IP"
    ip route get "$mon" | sed -n 's/.* src \([^ ]*\).*/\1/p' | head -1 | grep . ||
      die "no route to the monitor at $mon; pass --addr IP"
    return
  fi
  python3 - "$net" <<'PY' || die "no address of this host is in $net; pass --addr IP"
import ipaddress, subprocess, sys
net = ipaddress.ip_network(sys.argv[1], strict=False)
for line in subprocess.run(["ip", "-o", "addr"], capture_output=True, text=True).stdout.splitlines():
    a = ipaddress.ip_interface(line.split()[3]).ip
    if a in net:
        print(a); sys.exit(0)
sys.exit(1)
PY
}

add() {
  local dev="" file="" size="" cores=2 cpus="" dur=flush lab=0 addr="" host="" cache="" yes=0 poll="" port=""
  while [[ $# -gt 0 ]]; do
    case $1 in
      --device) dev=$2; shift 2 ;;
      --file) file=$2; shift 2 ;;
      --size) size=$2; shift 2 ;;
      --cores) cores=$2; shift 2 ;;
      --cpus) cpus=$2; shift 2 ;;
      --durability) dur=$2; shift 2 ;;
      --lab) lab=1; shift ;;
      --addr) addr=$2; shift 2 ;;
      --host) host=$2; shift 2 ;;
      --cache-mb) cache=$2; shift 2 ;;
      --poll | --poll-idle-us | --no-poll)
        [[ -z $poll ]] || die "add: one of --poll, --poll-idle-us and --no-poll"
        case $1 in
          --poll) poll=on; shift ;;
          --no-poll) poll=off; shift ;;
          *) poll=${2:--}; shift 2 ;;
        esac ;;
      --port) port=$2; shift 2 ;;
      --yes-destroy-data) yes=1; shift ;;
      *) die "add: unknown option $1" ;;
    esac
  done
  [[ -n $dev || -n $file ]] || die "add: give --device DEV or --file PATH --size GiB"
  [[ -z $poll || $poll == on || $poll == off || $poll =~ ^[0-9]+$ ]] || die "add: --poll-idle-us takes microseconds"
  [[ -z $port || ($port =~ ^[0-9]+$ && $port -ge 1 && $port -le 65535) ]] || die "add: --port takes 1-65535"
  [[ $cores =~ ^[1-9][0-9]*$ ]] || die "add: --cores takes a number from 1"
  [[ -z $size || $size =~ ^[1-9][0-9]*$ ]] || die "add: --size takes whole GiB"
  [[ -z $cache || $cache =~ ^[0-9]+$ ]] || die "add: --cache-mb takes MiB"
  [[ ( $poll == on || $poll == 0 ) && -z $cpus ]] &&
    echo "warning: --poll without --cpus: each core busy-polls an unpinned CPU; pin them to physical cores" >&2
  [[ -n $dev && -n $file ]] && die "add: --device or --file, not both"
  if [[ $lab == 1 ]]; then
    dur=lab
    echo "warning: --lab: no flushes; data is lost on power failure. Tests only." >&2
  fi
  [[ $dur == lab && $lab == 0 ]] && die "lab mode (no flushes) needs --lab"
  case $dur in
    flush | plp | lab) ;;
    *) die "--durability is flush (default) or plp (drives with power-loss protection only)" ;;
  esac
  if [[ -n $dev ]]; then
    [[ $yes == 1 ]] || die "formatting $dev destroys what is on it: add --yes-destroy-data"
    check_device "$dev"
  else
    [[ -n $size ]] || die "add: --file needs --size GiB"
    [[ -e $file ]] && die "$file exists; give a new path"
  fi
  ceph_ osd crush rule ls | grep -qx "$RULE" || die "run '$0 setup' first"
  [[ -n $addr ]] || addr=$(public_addr)
  [[ -n $host ]] || host=$(hostname -s)
  "$RT" image exists "$IMAGE" 2>/dev/null || "$RT" image inspect "$IMAGE" >/dev/null 2>&1 ||
    die "image $IMAGE not found (deploy/build-image.sh, or set IMAGE)"

  local uuid id dir
  uuid=$(cat /proc/sys/kernel/random/uuid)
  id=$(ceph_ osd new "$uuid")
  [[ $id =~ ^[0-9]+$ ]] || die "ceph osd new: $id"
  dir=$DATA_ROOT/$id  # nvosd-osd takes its id from the directory's name
  # From here on, undo everything if a step fails or the script dies.
  undo_id=$id undo_dir=$dir undo_file=$file
  trap undo EXIT
  mkdir -p "$dir"
  ceph_ auth get-or-create "osd.$id" mon 'allow profile osd' mgr 'allow profile osd' osd 'allow *' >"$dir/keyring"
  chmod 600 "$dir/keyring"
  echo "$uuid" >"$dir/fsid"
  ceph_ config generate-minimal-conf >"$dir/ceph.conf"
  # On every start an OSD moves itself to its crush_location (by default
  # host=<this host> root=default, where other pools' rules would find it).
  printf '[osd]\n\tcrush_location = root=%s host=%s\n' "$ROOT_BUCKET" "$host-nvosd" >>"$dir/ceph.conf"
  local weight
  if [[ -n $dev ]]; then
    weight=$(python3 -c "print(round($(blockdev --getsize64 "$(readlink -f "$dev")") / 2**40, 4))")
  else
    weight=$(python3 -c "print(round($size / 1024, 4))")
    mkdir -p "$(dirname "$file")"
  fi
  {
    echo "DEV=$dev"
    echo "FILE=$file"
    echo "CORES=$cores"
    echo "CPUS=$cpus"
    echo "DUR=$dur"
    echo "ADDR=$addr"
    echo "CACHE=$cache"
    echo "POLL=$poll"
    echo "PORT=$port"
  } >"$dir/run.env"
  # Format: the store is DIR/block, a link to the device or the file.
  if [[ -n $dev ]]; then
    ln -sfn "$(readlink -f "$dev")" "$dir/block"
    "$RT" run --rm --device "$(readlink -f "$dev")" -v "$dir:$dir:z" "$IMAGE" \
      --osd-data "$dir" --mkfs --cores "$cores" >&2
  else
    ln -sfn "$file" "$dir/block"
    "$RT" run --rm -v "$dir:$dir:z" -v "$(dirname "$file"):$(dirname "$file"):z" "$IMAGE" \
      --osd-data "$dir" --mkfs --size "$size" --cores "$cores" >&2
  fi
  ceph_ osd crush add "osd.$id" "$weight" root="$ROOT_BUCKET" host="$host-nvosd" >/dev/null
  ceph_ osd crush rm-device-class "$id" >/dev/null 2>&1 || true
  ceph_ osd crush set-device-class "$CLASS" "$id" >/dev/null
  start "$id" >&2
  trap - EXIT
  echo "$id"
}

start() {
  local id=$1 dir=$DATA_ROOT/$1 args=() opts=()
  [[ -f $dir/run.env ]] || die "no OSD $id under $DATA_ROOT"
  local DEV FILE CORES CPUS DUR ADDR CACHE POLL="" PORT=""  # older run.env files lack the last two
  # shellcheck disable=SC1091
  . "$dir/run.env"
  if [[ -n $DEV ]]; then  # device names can change across reboots
    ln -sfn "$(readlink -f "$DEV")" "$dir/block"
    opts+=(--device "$(readlink -f "$DEV")")
  else
    opts+=(-v "$(dirname "$FILE"):$(dirname "$FILE"):z")
  fi
  if [[ -n $CPUS ]]; then
    args+=(--cpus "$CPUS")  # nvosd pins each core's thread itself
    # The container's cgroup too, when the runtime may: rootless podman
    # usually has no cpuset controller delegated, and would refuse.
    [[ $("$RT" info --format '{{.Host.Security.Rootless}}' 2>/dev/null) == true ]] ||
      opts+=(--cpuset-cpus "$CPUS")
  fi
  [[ -n $CACHE ]] && args+=(--cache-mb "$CACHE")
  [[ $POLL == on ]] && args+=(--poll)
  [[ $POLL == off ]] && args+=(--no-poll)
  [[ $POLL =~ ^[0-9]+$ ]] && args+=(--poll-idle-us "$POLL")
  [[ -n $PORT ]] && args+=(--port "$PORT")
  "$RT" rm -f "$(name "$id")" >/dev/null 2>&1 || true
  "$RT" run -d --name "$(name "$id")" --label nvosd-osd="$id" --net=host \
    --stop-timeout 60 "${opts[@]}" -v "$dir:$dir:z" "$IMAGE" \
    --osd-data "$dir" -c "$dir/ceph.conf" --addr "$ADDR" --durability "$DUR" "${args[@]}" >/dev/null
  local i
  for i in $(seq 60); do
    if "$RT" logs "$(name "$id")" 2>&1 | grep -q "is up in epoch"; then
      echo "osd.$id is up"
      return 0
    fi
    "$RT" container inspect -f '{{.State.Running}}' "$(name "$id")" 2>/dev/null | grep -q true || break
    sleep 1
  done
  "$RT" logs "$(name "$id")" 2>&1 | tail -20 >&2
  die "osd.$id did not come up"
}

stop() { "$RT" stop -t 60 "$(name "$1")" >/dev/null && "$RT" rm -f "$(name "$1")" >/dev/null; echo "osd.$1 stopped"; }

status() {
  "$RT" ps -a --filter label=nvosd-osd --format '{{.Names}}  {{.Status}}'
  ceph_ osd tree "$ROOT_BUCKET" 2>/dev/null || ceph_ osd tree
  local p
  for p in $(autoscaling_pools); do
    echo "warning: pool $p is on nvosd with the PG autoscaler on; nvosd cannot split PGs:" \
      "run '$(basename "$0") setup' (or: ceph osd pool set $p pg_autoscale_mode off)" >&2
  done
}

unit() {
  local id=$1 self
  self=$(readlink -f "$0")
  cat <<UNIT
# /etc/systemd/system/nvosd-osd@.service, then: systemctl enable --now nvosd-osd@$id
[Unit]
Description=nvosd OSD %i
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
Environment=IMAGE=$IMAGE DATA_ROOT=$DATA_ROOT RT=$RT
ExecStart=$self start %i
ExecStop=$self stop %i
TimeoutStopSec=90

[Install]
WantedBy=multi-user.target
UNIT
}

remove() {
  local id=$1 yes=${2:-}
  [[ $yes == --yes ]] || die "remove: add --yes (moves osd.$id's data away, then deletes the OSD)"
  ceph_ osd out "$id" >/dev/null
  echo "waiting until osd.$id's data has moved..."
  # Why it still waits, each time that changes. (A PG of any pool that is "unknown" is enough,
  # also one that has nothing to do with this OSD: then it waits until that is mended.)
  local why= had=
  until why=$(ceph_ osd safe-to-destroy "$id" 2>&1 >/dev/null); do
    [[ $why == "$had" ]] || echo "not yet: $why"
    had=$why
    sleep "${NVOSD_POLL_S:-10}"
  done
  stop "$id" || true
  ceph_ osd purge "$id" --yes-i-really-mean-it >/dev/null
  rm -rf "${DATA_ROOT:?}/$id"
  echo "osd.$id removed; its device was not wiped"
}

case ${1:-} in
  setup) shift; setup "$@" ;;
  add) shift; add "$@" ;;
  pool) shift; pool "$@" ;;
  start) start "${2:?id}" ;;
  stop) stop "${2:?id}" ;;
  status) status ;;
  unit) unit "${2:?id}" ;;
  remove) remove "${2:?id}" "${3:-}" ;;
  -h | --help) usage ;;
  *) usage 2 ;;
esac
