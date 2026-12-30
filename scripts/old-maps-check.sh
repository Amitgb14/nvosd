#!/usr/bin/env bash
# PGs that are made with an old epoch (docs/DESIGN.md, "Stored maps"), on the test cluster's
# three nvosd OSDs, with osd_map_cache_size = 50:
#   one OSD is away for 80 epochs, with writes meanwhile: its PGs need no old map for that;
#   PGs get a third copy while one OSD is frozen (SIGSTOP) for 80 epochs. Their primaries wait
#   for its answer so long, and then have the PGs made from the epoch in which that began: on the
#   frozen one, which gets the 80 maps at once, and on another one that had answered long ago.
# After each: all PGs clean, no object lost or changed. Some three minutes.
#   scripts/old-maps-check.sh
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
POOL=nvoldmaps LATE=nvlate A=
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; c -s || true; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
start() { scripts/test-cluster.sh nvosd-start "$1" --osd_map_cache_size=50 >/dev/null || { tail -3 "build/osd$1.log"; fail "osd.$1 did not start"; }; }
epoch() { c osd dump -f json 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["epoch"])'; }
# At least so many new maps, by a flag that changes nothing here.
maps() {
  local to; to=$(($(epoch) + $1))
  timeout 300 podman exec nvosd-mon bash -c 'for ((i = 0; i < '"$1"'; i += 2)); do ceph osd set nosnaptrim; ceph osd unset nosnaptrim; done' >/dev/null 2>&1 || fail "new maps"
  (($(epoch) >= to)) || fail "only $(epoch) of $to epochs"
}
clean() {
  { c osd dump -f json; echo; c pg dump pgs -f json; } 2>/dev/null | python3 -I -c '
import json, sys
osds, pgs = [json.loads(x) for x in sys.stdin.read().split("\n") if x.strip()]
up = {o["osd"]: o["up_from"] for o in osds["osds"] if o["up"]}
want = sum(p["pg_num"] for p in osds["pools"])
sys.exit(not (len(up) == 3 and len(pgs["pg_stats"]) == want and all(p["state"] == "active+clean" and int(p["reported_epoch"]) >= max(up[o] for o in p["acting"]) for p in pgs["pg_stats"])))' 2>/dev/null
}
until_clean() { for _ in $(seq 60); do clean && return 0; sleep 1; done; fail "$1: not clean"; }
data() { # data POOL write|check FROM TO
  timeout 100 podman exec -i nvosd-mon python3 -I - "$@" <<'P'
import hashlib, rados, sys
pool, what, a, b = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
r = rados.Rados(conffile="/etc/ceph/ceph.conf"); r.connect(timeout=20)
io = r.open_ioctx(pool)
val = lambda i: hashlib.sha256(b"%d" % i).digest() * (64 + i % 500)
bad = 0
for i in range(a, b):
    if what == "write": io.write_full("o%d" % i, val(i))
    else: bad += io.read("o%d" % i, 1 << 20) != val(i)
if what == "check": bad += len(list(io.list_objects())) != b - a
sys.exit(bad != 0)
P
}
made() { grep -oE 'is made from epoch [0-9]+' "build/osd$1.log" | grep -oE '[0-9]+' | sort -n || true; }
trap '[[ -z $A ]] || kill -CONT "$(cat "build/osd$A.pid")" 2>/dev/null || true; c osd unset nodown >/dev/null 2>&1 || true; for p in $POOL $LATE; do c osd pool rm $p $p --yes-i-really-really-mean-it >/dev/null 2>&1 || true; done' EXIT

for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
c osd pool create $POOL 16 16 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1
data $POOL write 0 200 || fail "writes"
until_clean "before"

A=${OSDS[0]}
stop "$A"; maps 40; data $POOL write 200 300 || fail "writes without osd.$A"; maps 40; start "$A"
until_clean "osd.$A is back"
data $POOL check 0 300 || fail "objects are lost or changed"
[[ -z $(made "$A") ]] || fail "osd.$A made PGs that it had: from $(made "$A" | tr '\n' ' ')"
ok "an outage of 80 epochs needs no old map"

c osd pool create $LATE 16 16 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $LATE size 2 >/dev/null 2>&1
data $LATE write 0 100 || fail "writes"
until_clean "the pool of two copies"
at=$(epoch)
c osd set nodown >/dev/null 2>&1
kill -STOP "$(cat "build/osd$A.pid")"
c osd pool set $LATE size 3 >/dev/null 2>&1
maps 80
for o in "${OSDS[@]}"; do [[ -z $(made "$o") ]] || fail "osd.$o has made PGs: nobody waits for osd.$A"; done
kill -CONT "$(cat "build/osd$A.pid")"
c osd unset nodown >/dev/null 2>&1
until_clean "a third copy, 80 epochs late"
data $LATE check 0 100 && data $POOL check 0 300 || fail "objects are lost or changed"
other=0
for o in "${OSDS[@]}"; do
  read -r -a from <<<"$(made "$o" | tr '\n' ' ')"
  for e in ${from[@]+"${from[@]}"}; do ((e >= at && e < at + 10)) || fail "osd.$o made a PG from epoch $e (want about $at)"; done
  [[ $o == "$A" ]] && ((${#from[@]} == 0)) && fail "osd.$A made no PG from an old epoch: this tests nothing"
  [[ $o == "$A" ]] || ((other += ${#from[@]})) || true
  echo "     osd.$o made ${#from[@]} PGs from an old epoch"
done
((other)) || fail "the others made no PG from an old epoch: this tests nothing"
ok "PGs that began 80 epochs ago, in epoch $at, are made"
echo "old-maps-check: all passed"
