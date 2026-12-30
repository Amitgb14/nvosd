#!/usr/bin/env bash
# nvosd and BlueStore OSDs in one cluster (scripts/quickstart.sh --bluestore N):
# a pool whose CRUSH rule moves to the other kind of OSD, or to both, must
# wait without crashing any OSD, and come back with its data when the rule is
# put right. Makes and deletes the pool "mixcheck".
#   scripts/mixed-check.sh
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
POOL=mixcheck WAIT=${WAIT:-12}
c() { timeout 120 podman exec nvosd-mon ceph "$@"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; exit 1; }
up() { c osd dump -f json | python3 -I -c 'import json,sys; print(*[o["osd"] for o in json.load(sys.stdin)["osds"] if o["up"]])'; }
rule_of() { c osd pool set $POOL crush_rule "$1" >/dev/null 2>&1; }
states() { c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys; d=json.load(sys.stdin); d=d.get("pg_stats",d); print(*sorted({p["state"] for p in d}))'; }
clean() { for _ in $(seq 60); do [[ $(states) == active+clean ]] && return 0; sleep 1; done; return 1; }
# Every OSD still runs: one that just crashed can still be up in the map.
# (nvosd has no "ceph tell": its process.)
alive() {
  local o
  for o in $ALL; do
    if [[ -f build/osd$o.pid ]]; then kill -0 "$(cat "build/osd$o.pid")" 2>/dev/null
    else timeout 20 podman exec nvosd-mon ceph tell "osd.$o" version >/dev/null 2>&1; fi ||
      { echo "osd.$o is gone"; return 1; }
  done
}
errors() { c log last 1000 error cluster 2>/dev/null | grep -c "is not supported: it waits" || true; }
drop_pool() { c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true; }
sums() { for i in $(seq 20); do timeout 60 podman exec nvosd-mon sh -c "rados -p $POOL get o$i - | sha256sum" || return 1; done; }

ALL=$(up)
[[ $(c osd crush class ls) == *bluestore* && $(c osd crush class ls) == *nvosd* ]] ||
  { echo "needs nvosd and BlueStore OSDs (quickstart.sh --bluestore N)"; exit 1; }
[[ $(c osd pool get .mgr crush_rule) == *" nv" ]] || fail ".mgr is not on the nvosd OSDs"
c osd crush rule create-replicated both default osd >/dev/null 2>&1
n=$(wc -w <<<"$ALL")

# FROM: where the data is. TO: the other kind, or both (a copy on every OSD).
for t in "nv bs" "nv both" "bs nv" "bs both"; do
  read -r from to <<<"$t"
  drop_pool
  c osd pool create $POOL 8 8 replicated "$from" --autoscale-mode=off >/dev/null 2>&1
  c osd pool set $POOL size 1 --yes-i-really-mean-it >/dev/null 2>&1
  c osd pool set $POOL min_size 1 >/dev/null 2>&1
  clean || fail "pool on $from not clean"
  for i in $(seq 20); do
    timeout 60 podman exec nvosd-mon sh -c "head -c 20000 /dev/urandom | rados -p $POOL put o$i -" || fail "write"
  done
  before=$(sums) || fail "read"
  e0=$(errors)
  rule_of "$to"
  [[ $to == both ]] && c osd pool set $POOL size "$n" --yes-i-really-mean-it >/dev/null 2>&1
  sleep "$WAIT"
  a=$(alive) || fail "$from -> $to: $a"
  # Not the PGs' states: nobody reports a refused PG, so the last one stays.
  for i in 1 2 3 4; do
    ! timeout 15 podman exec nvosd-mon timeout 3 rados -p $POOL get "o$i" - >/dev/null 2>&1 ||
      fail "$from -> $to: o$i can be read"
  done
  (( $(errors) > e0 )) || fail "$from -> $to: no error in the cluster log"
  [[ $to == both ]] && c osd pool set $POOL size 1 --yes-i-really-mean-it >/dev/null 2>&1
  rule_of "$from"
  clean || fail "$from -> $to -> $from: not clean again: $(states)"
  [[ $(sums) == "$before" ]] || fail "$from -> $to -> $from: data differs"
  a=$(alive) || fail "$from -> $to -> $from: $a"
  ok "$from -> $to waits, and is back with its data on $from"
done
drop_pool
echo "Mixed check passed"
