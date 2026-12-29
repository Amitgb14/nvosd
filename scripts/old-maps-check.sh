#!/usr/bin/env bash
# Maps older than those that an OSD has decoded in memory (docs/DESIGN.md, "Stored maps"),
# on the test cluster's three nvosd OSDs, with osd_map_cache_size = 50:
#   one OSD is away for 80 epochs, with writes meanwhile: it needs no old map for that;
#   PGs get a third OSD, which is frozen (SIGSTOP) for 80 epochs: their primaries wait for its
#   answer so long. Then it makes them with the map of the epoch in which that began, and only
#   its disk has that one. After each: all PGs clean, no object lost or changed. Some three minutes.
#   scripts/old-maps-check.sh
set -euo pipefail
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
reads() { grep -hoE 'read osdmaps [0-9]+\.\.[0-9]+ again' "build/osd$1.log" || true; }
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
[[ -z $(reads "$A") ]] || fail "osd.$A needed old maps for PGs that it had: $(reads "$A")"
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
[[ -z $(reads "$A") ]] || fail "osd.$A is not frozen"
kill -CONT "$(cat "build/osd$A.pid")"
c osd unset nodown >/dev/null 2>&1
until_clean "a third copy, 80 epochs late"
data $LATE check 0 100 && data $POOL check 0 300 || fail "objects are lost or changed"
from=$(reads "$A" | grep -oE '[0-9]+' | sort -n | head -1 || true)
[[ -n $from ]] || fail "osd.$A says nothing of old maps: this tests nothing"
((from >= at && from < at + 10)) || fail "osd.$A read maps from $from on (want about $at)"
ok "PGs that begin 80 epochs ago: osd.$A read maps from $from on"
echo "old-maps-check: all passed"
