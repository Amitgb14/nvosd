#!/usr/bin/env bash
# The flags with which an operator keeps the OSDs quiet (src/osd/map_flags.h), on a test
# cluster of three nvosd OSDs (quickstart.sh --size 3). For each: with the flag set the work is
# there and does not move; unset, it ends, and no OSD was restarted for it.
#   recover    norecover: an OSD was down during writes. An object that is read is recovered
#   backfill   nobackfill, norebalance and norecover: an OSD goes out, and once more with the
#              flag set in the middle. norebalance does not hold a degraded PG
#   scrub      noscrub and nodeep-scrub, of the cluster and of a pool; one that is asked for runs
#   trim       nosnaptrim: a removed snapshot
# About five minutes.
#   scripts/flags-check.sh [recover|backfill|scrub|trim|all]
set -euo pipefail
cd "$(dirname "$0")/.."
WHAT=${1:-all}
[[ $WHAT =~ ^(recover|backfill|scrub|trim|all)$ ]] || { sed -n '2,12p' "$0"; exit 2; }
T=$(mktemp -d)
HOLD=8  # seconds in which nothing may move (the OSDs report every 5)
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 100 podman exec nvosd-mon rados "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
A=${OSDS[0]}
FLAGS=(norecover nobackfill norebalance noscrub nodeep-scrub nosnaptrim)
start() { scripts/test-cluster.sh nvosd-start "$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 "${@:2}" >/dev/null || fail "osd.$1 did not start"; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
clean_up() {
  for f in "${FLAGS[@]}"; do c osd unset "$f"; done
  for o in "${OSDS[@]}"; do c osd in "$o"; done
  c osd pool rm flags flags --yes-i-really-really-mean-it
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
set_flag() { c osd set "$1" >/dev/null 2>&1; }
unset_flag() { c osd unset "$1" >/dev/null 2>&1; }
# Of the pool: objects that miss a copy (degraded), are in the wrong place (misplaced), clones.
count() { c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
pool, what = sys.argv[1:]
print(sum(p["stat_sum"][what] for p in json.load(sys.stdin)["pg_stats"] if p["pgid"].startswith(pool + ".")))' "$POOL" "$1"; }
stamps() { c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
pool, what = sys.argv[1:]
print(sorted((p["pgid"], p[what]) for p in json.load(sys.stdin)["pg_stats"] if p["pgid"].startswith(pool + ".")))' "$POOL" "$1"; }
until_true() { local _; for _ in $(seq "$1"); do eval "$2" && return; sleep 1; done; return 1; }
wait_clean() {
  until_true 100 '[[ $(count num_objects_degraded) == 0 && $(count num_objects_misplaced) == 0 ]] && c pg stat | grep -qE " [0-9]+ active\+clean;"' ||
    fail "$1: not clean in time: $(c pg stat)"
}
# $1: a count that is above 0 and stays as it is.
stays() {
  until_true 30 "((\$(count $1) > 0))" || fail "$2: no $1 to hold back"
  sleep "$HOLD"
  local a b; a=$(count "$1"); sleep "$HOLD"; b=$(count "$1")
  [[ $a == "$b" && $a != 0 ]] || fail "$2: $1 went from $a to $b"
}
pids() { for o in "${OSDS[@]}"; do cat "build/osd$o.pid"; done | tr '\n' ' '; }
c osd pool create flags 16 16 >/dev/null 2>&1
c osd pool set flags size 2 >/dev/null 2>&1
POOL=$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print([p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == "flags"][0])')
write() { R bench -p flags "$1" write -b 65536 -t 16 --no-cleanup --run-name "$2" >/dev/null || fail "writes"; }
write 5 first
wait_clean "start"

recover() {
  stop "$A"
  until_true 40 'c osd dump | grep -qE "^osd\.$A +down"' || fail "osd.$A is not down"
  R put seen scripts/flags-check.sh -p flags
  write 3 while-down
  set_flag norecover
  start "$A"
  stays num_objects_degraded norecover
  local before; before=$(count num_objects_degraded)
  timeout 20 podman exec nvosd-mon rados -p flags get seen - | cmp -s - scripts/flags-check.sh || fail "norecover: a read waits"
  (($(count num_objects_degraded) > before / 2)) || fail "norecover: one read had all recovered"
  local p; p=$(pids)
  unset_flag norecover
  wait_clean norecover
  [[ $p == "$(pids)" ]] || fail "norecover: an OSD restarted"
  ok "norecover: held, a read is served, goes on"
}

backfill() {
  local f p; p=$(pids)
  for f in nobackfill norebalance norecover; do
    set_flag "$f"
    c osd out "$A" >/dev/null 2>&1
    stays num_objects_misplaced "$f"
    unset_flag "$f"
    wait_clean "$f"
    ok "$f: backfill held, goes on"
    c osd in "$A" >/dev/null 2>&1
    until_true 30 '(($(count num_objects_misplaced) > 0))' || true  # (it may be done by now)
    set_flag "$f"
    sleep "$HOLD"
    if (($(count num_objects_misplaced) > 0)); then
      stays num_objects_misplaced "$f in the middle"
      ok "$f: held in the middle"
    else
      echo "note $f: the backfill was done before the flag came"
    fi
    unset_flag "$f"
    wait_clean "$f, back"
  done
  [[ $p == "$(pids)" ]] || fail "backfill: an OSD restarted"
  set_flag norebalance
  stop "$A"
  until_true 40 'c osd dump | grep -qE "^osd\.$A +down"' || fail "osd.$A is not down"
  c osd out "$A" >/dev/null 2>&1
  until_true 90 '(($(count num_objects_degraded) == 0))' || fail "norebalance held degraded PGs"
  ok "norebalance: degraded PGs are backfilled"
  unset_flag norebalance
  start "$A"
  c osd in "$A" >/dev/null 2>&1
  wait_clean "norebalance, end"
}

scrub() {
  local o where a pg
  for o in "${OSDS[@]}"; do stop "$o"; start "$o" --osd-scrub-min-interval 2; done
  wait_clean scrub
  for where in cluster pool; do
    if [[ $where == cluster ]]; then set_flag noscrub; else c osd pool set flags noscrub 1 >/dev/null 2>&1; fi
    sleep "$HOLD"
    a=$(stamps last_scrub_stamp)
    sleep $((2 * HOLD))
    [[ $a == "$(stamps last_scrub_stamp)" ]] || fail "noscrub ($where): PGs were scrubbed"
    pg=$POOL.0
    c pg deep-scrub "$pg" >/dev/null 2>&1
    until_true 30 "[[ \$(stamps last_scrub_stamp) != \"$a\" ]]" || fail "noscrub ($where): one that was asked for does not run"
    a=$(stamps last_scrub_stamp)
    if [[ $where == cluster ]]; then unset_flag noscrub; else c osd pool set flags noscrub 0 >/dev/null 2>&1; fi
    until_true 40 "[[ \$(stamps last_scrub_stamp) != \"$a\" ]]" || fail "noscrub ($where): none after it was unset"
    ok "noscrub ($where): held, one that is asked for runs, goes on"
  done
  for o in "${OSDS[@]}"; do stop "$o"; start "$o" --osd-scrub-min-interval 100000 --osd-deep-scrub-interval 2; done
  wait_clean deep-scrub
  set_flag nodeep-scrub
  sleep "$HOLD"
  a=$(stamps last_deep_scrub_stamp)
  sleep $((2 * HOLD))
  [[ $a == "$(stamps last_deep_scrub_stamp)" ]] || fail "nodeep-scrub: PGs were scrubbed"
  unset_flag nodeep-scrub
  until_true 40 "[[ \$(stamps last_deep_scrub_stamp) != \"$a\" ]]" || fail "nodeep-scrub: none after it was unset"
  ok "nodeep-scrub: held, goes on"
  for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
  wait_clean "scrub, end"
}

trim() {
  c osd pool mksnap flags s1 >/dev/null 2>&1
  local i
  seq 100 >"$T/data"
  podman cp "$T/data" nvosd-mon:/tmp/flags-data >/dev/null
  c osd pool mksnap flags s0 >/dev/null 2>&1
  for i in $(seq 30); do R -p flags put "t$i" /tmp/flags-data; done
  c osd pool mksnap flags s2 >/dev/null 2>&1
  for i in $(seq 30); do R -p flags put "t$i" /tmp/flags-data; done
  set_flag nosnaptrim
  c osd pool rmsnap flags s2 >/dev/null 2>&1
  stays num_object_clones nosnaptrim
  unset_flag nosnaptrim
  until_true 60 '(($(count num_object_clones) == 0))' || fail "nosnaptrim: clones stay after it was unset"
  ok "nosnaptrim: held, goes on"
}

for s in recover backfill scrub trim; do [[ $WHAT != "$s" && $WHAT != all ]] || "$s"; done
echo "PASS"
