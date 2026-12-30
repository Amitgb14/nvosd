#!/usr/bin/env bash
# The OSDs' stored maps (docs/DESIGN.md, "Stored maps"), on the test cluster's three
# nvosd OSDs, with an nvosd-osd from before they were stored as incrementals:
#   the upgrade of a cluster with data, one OSD after the other; the old build
#   refuses the store after it and changes nothing; an OSD with a damaged map (an incremental, the full map) gets it from the
#   monitors; the way back (nvosd-store maps-to-old-form, then to-format-8), the old build on it, and up
#   again. After each: all PGs clean, no object lost or changed. Some two minutes.
#   scripts/maps-check.sh OLD_NVOSD_OSD
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
[[ -x ${1:-} ]] || { sed -n '2,9p' "$0"; exit 2; }
OLD=$(realpath "$1") NEW=$(realpath build/nvosd/tools/osd/nvosd-osd) STORE=build/nvosd/tools/store/nvosd-store
D=${NVOSD_CLUSTER:-build/cluster}
POOL=nvmaps
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; c -s || true; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
start() { NVOSD_OSD=$2 scripts/test-cluster.sh nvosd-start "$1" >/dev/null || { tail -3 "build/osd$1.log"; fail "osd.$1 did not start"; }; }
store() { "$STORE" "$D/osd/$1/block" "${@:2}"; }
# The last command of this build before the old one starts: each other makes it format 9 again.
format_8() { store "$1" to-format-8 >/dev/null || fail "osd.$1: to-format-8"; }
newest_at_start() { sed -nE 's/^store( shard 0)? mounted:.* maps [0-9]+\.\.([0-9]+).*/\2/p' "build/osd$1.log" | tail -1; }
epoch() { c osd dump -f json 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["epoch"])'; }
# So many new maps, by a flag that changes nothing here.
maps() { timeout 100 podman exec nvosd-mon bash -c 'for ((i = 0; i < '"$1"'; i += 2)); do ceph osd set nosnaptrim; ceph osd unset nosnaptrim; done' >/dev/null 2>&1 || fail "new maps"; }
clean() {
  c pg dump_stuck unclean -f json >/dev/null 2>&1 || return 1
  { c osd dump -f json; echo; c pg dump pgs -f json; } 2>/dev/null | python3 -I -c '
import json, sys
osds, pgs = [json.loads(x) for x in sys.stdin.read().split("\n") if x.strip()]
up = {o["osd"]: o["up_from"] for o in osds["osds"] if o["up"]}
sys.exit(not (len(up) == 3 and all(p["state"] == "active+clean" and int(p["reported_epoch"]) >= max(up[o] for o in p["acting"]) for p in pgs["pg_stats"])))' 2>/dev/null
}
until_clean() { for _ in $(seq 60); do clean && return 0; sleep 1; done; fail "$1: not clean"; }
data() { # data write N | check N: N objects, each with data and omap of its own
  timeout 100 podman exec -i nvosd-mon python3 -I - "$POOL" "$@" <<'P'
import hashlib, rados, sys
pool, what, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
r = rados.Rados(conffile="/etc/ceph/ceph.conf"); r.connect(timeout=20)
io = r.open_ioctx(pool)
val = lambda i: hashlib.sha256(b"%d" % i).digest() * (64 + i % 500)
bad = 0
for i in range(n):
    o = "o%d" % i
    if what == "write":
        io.write_full(o, val(i))
        with rados.WriteOpCtx() as op:
            io.set_omap(op, ("k",), (val(i)[:32],)); io.operate_write_op(op, o)
    else:
        with rados.ReadOpCtx() as op:
            it, _ = io.get_omap_vals(op, "", "", 10); io.operate_read_op(op, o)
            bad += io.read(o, 1 << 20) != val(i) or dict(it) != {"k": val(i)[:32]}
if what == "check":
    bad += len(list(io.list_objects())) != n
sys.exit(bad != 0)
P
}
good() { until_clean "$1"; data check "$N" || fail "$1: objects are lost or changed"; ok "$1"; }
trap 'c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true' EXIT

for o in "${OSDS[@]}"; do stop "$o"; done
for o in "${OSDS[@]}"; do
  if [[ $(store "$o" maps-to-old-form) != *"old form"* ]]; then fail "osd.$o: the way back before we begin"; fi
  format_8 "$o"
  start "$o" "$OLD"
  [[ $o != "${OSDS[0]}" ]] || base=$(newest_at_start "$o")
done
c osd pool create $POOL 16 16 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1
N=300; data write $N || fail "writes"
maps 30
good "the old build, with data"

for o in "${OSDS[@]}"; do
  stop "$o"; start "$o" "$NEW"
  # The last full map without an incremental: an old build that stores those itself has added no full one.
  [[ $o != "${OSDS[0]}" ]] || grep -q "nvosd_osdmap_dir" "$OLD" || base=$(newest_at_start "$o")
  [[ $o != "${OSDS[1]}" ]] || { data write $N || fail "writes to a mixed cluster"; }
done
[[ -n $base ]] || fail "osd.${OSDS[0]} does not say which maps it has"
maps 60
good "upgraded one by one, writes in between"

A=${OSDS[0]}; stop "$A"
sum() { store "$A" list | sort | sha256sum; }
before=$(sum)
if NVOSD_OSD=$OLD scripts/test-cluster.sh nvosd-start "$A" >/dev/null 2>&1; then fail "the old build starts on the new store"; fi
grep -q "no valid checkpoint" "build/osd$A.log" || fail "the old build says: $(tail -1 "build/osd$A.log")"
[[ $(sum) == "$before" ]] || fail "the old build changed the store"
# With the format it knows it gets as far as the maps, and refuses those.
format_8 "$A"
if NVOSD_OSD=$OLD scripts/test-cluster.sh nvosd-start "$A" >/dev/null 2>&1; then
  # (A build that knows both forms of the maps, and only the format not, may start.)
  grep -q "nvosd_osdmap_dir" "$OLD" || fail "the old build starts on the new maps"
  stop "$A"
else
  grep -q "corrupt stored osdmap" "build/osd$A.log" || fail "the old build says of the maps: $(tail -1 "build/osd$A.log")"
  [[ $(sum) == "$before" ]] || fail "the old build changed the store, once it could open it"
fi
start "$A" "$NEW"
good "the old build refuses the new store; the new one goes on"

# damaged EPOCH OBJECT KEY: osd.A starts at the first try with that map from the monitors.
damaged() {
  store "$A" setomap -1 "$2" "$3" nonsense >/dev/null || fail "cannot damage map $1"
  maps 6
  start "$A" "$NEW"
  grep -q "stored osdmap of epoch $1 is damaged" "build/osd$A.log" || fail "osd.$A does not say that map $1 is damaged"
  grep -q "has osdmaps $1\.\..* from the monitors" "build/osd$A.log" || fail "osd.$A did not get map $1"
  stop "$A"; start "$A" "$NEW"
  ! grep -q "is damaged" "build/osd$A.log" || fail "map $1 is still damaged"
}
stop "$A"
e=$(($(epoch) - 20))
damaged "$e" nvosd_osdmap_dir "i$(printf %010u "$e")"
good "a damaged map ($e) comes from the monitors again"

# The last full map: all incrementals since then start from it. (Not any other: where there is an incremental too, nobody
# reads the full map, and nobody would miss it.)
stop "$A"; e=$base
damaged "$e" nvosd_osdmaps "$(printf %010u "$e")"
good "the damaged full map that the others need ($e) comes from the monitors again"

for o in "${OSDS[@]}"; do stop "$o"; done
for o in "${OSDS[@]}"; do store "$o" maps-to-old-form | grep -q "maps written in the old form" || fail "osd.$o: the way back"; format_8 "$o"; done
for o in "${OSDS[@]}"; do start "$o" "$OLD"; done
good "the way back: the old build on all three"
N=400; data write $N || fail "writes"; maps 10
good "the old build goes on"

for o in "${OSDS[@]}"; do stop "$o"; start "$o" "$NEW"; done
maps 6
good "up again"
for o in "${OSDS[@]}"; do
  stop "$o"; store "$o" fsck deep >"build/fsck$o" || { cat "build/fsck$o"; fail "fsck of osd.$o"; }
  start "$o" "$NEW"
done
good "the stores are sound"
echo "maps-check: all passed"
