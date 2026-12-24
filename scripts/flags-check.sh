#!/usr/bin/env bash
# The flags with which an operator keeps the OSDs quiet (src/osd/map_flags.h), on a test
# cluster of three nvosd OSDs (quickstart.sh --size 3). In each step the work is there and does
# not move while the flag is set; unset, it ends, and no OSD was restarted for it.
#   norecover           an OSD was down during writes; an object that is read is recovered
#   nobackfill          an OSD goes out; and comes back, with the flag set in the middle
#   norebalance         the same; and it does not hold a degraded PG
#   norecover-backfill  the same as nobackfill: norecover holds backfill, too
#   noscrub             periodic scrubs; one that is asked for runs
#   noscrub-pool        the same with the pool's flag
#   nodeep-scrub        periodic deep scrubs
#   nosnaptrim          a removed snapshot
# About ten minutes.
#   scripts/flags-check.sh [STEP...]     (all without one)
set -euo pipefail
cd "$(dirname "$0")/.."
ALL=(norecover nobackfill norebalance norecover-backfill noscrub noscrub-pool nodeep-scrub nosnaptrim)
STEPS=("${@:-${ALL[@]}}")
for s in "${STEPS[@]}"; do [[ " ${ALL[*]} " == *" $s "* ]] || { sed -n '2,15p' "$0"; exit 2; }; done
T=$(mktemp -d)
HOLD=11  # seconds: longer than the OSDs and the manager take to report
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 100 podman exec -i nvosd-mon rados -p flags "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
A=${OSDS[0]}
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
start() { scripts/test-cluster.sh nvosd-start "$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 "${@:2}" >/dev/null || fail "osd.$1 did not start"; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
again() { local o; for o in "${OSDS[@]}"; do stop "$o"; start "$o" "$@"; done; }  # each OSD, with options
clean_up() {
  for f in norecover nobackfill norebalance noscrub nodeep-scrub nosnaptrim; do c osd unset "$f"; done
  for o in "${OSDS[@]}"; do alive "$o" || start "$o"; c osd in "$o"; done
  c osd pool rm flags flags --yes-i-really-really-mean-it
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
set_flag() { c osd set "$1" >/dev/null 2>&1; }
unset_flag() { c osd unset "$1" >/dev/null 2>&1; }
# pgs EXPRESSION: of p, the list of the pool's PGs, and all, that of the cluster's.
pgs() { c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
all = json.load(sys.stdin)["pg_stats"]
p = [x for x in all if x["pgid"].startswith(sys.argv[1] + ".")]
print(eval(sys.argv[2]))' "$POOL" "$1"; }
count() { pgs "sum(x['stat_sum']['$1'] for x in p)"; }
stamps() { pgs "' '.join(sorted(x['pgid'] + '=' + x['$1'] for x in p))"; }
until_true() { local _; for _ in $(seq "$1"); do "${@:2}" && return; sleep 1; done; return 1; }
some() { (($(count "$1") > 0)); }
none() { (($(count "$1") == 0)); }
changed() { [[ $(stamps "$1") != "$2" ]]; }
is_down() { c osd dump | grep -qE "^osd\.$1 +down"; }
is_clean() { [[ $(pgs "all(x['state'].startswith('active+clean') and not x['stat_sum']['num_objects_misplaced'] and not x['stat_sum']['num_objects_degraded'] for x in all)" 2>/dev/null) == True ]]; }
wait_clean() { until_true 120 is_clean || fail "$1: not clean in time: $(c pg stat)"; }
stays() {  # COUNTER WHAT: it is above 0 and stays as it is
  until_true 30 some "$1" || fail "$2: no $1: nothing to hold back"
  sleep "$HOLD"
  local a b; a=$(count "$1"); sleep "$HOLD"; b=$(count "$1")
  [[ $a == "$b" && $a != 0 ]] || fail "$2: $1 went from $a to $b"
}
pids() { local o; for o in "${OSDS[@]}"; do cat "build/osd$o.pid"; done | tr '\n' ' '; }
write() { R bench 60 write -b 4096 -t 64 --max-objects "$1" --no-cleanup --run-name "$2" >/dev/null || fail "writes"; }

recover() {
  local i n= before p
  stop "$A"
  until_true 40 is_down "$A" || fail "osd.$A is not down"
  for i in $(seq 12); do R put "seen$i" - <scripts/flags-check.sh; done
  write 3000 while-down
  set_flag norecover
  start "$A"
  stays num_objects_degraded norecover
  for i in $(seq 12); do  # one that osd.$A serves, which does not have it
    [[ $(c osd map flags "seen$i" -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["acting_primary"])') == "$A" ]] && n=seen$i
  done
  [[ $n ]] || fail "norecover: osd.$A has none of the objects to read"
  before=$(count num_objects_degraded)
  timeout 20 podman exec nvosd-mon rados -p flags get "$n" - | cmp -s - scripts/flags-check.sh || fail "norecover: a read waits"
  sleep "$HOLD"
  (($(count num_objects_degraded) > before - 20)) || fail "norecover: one read had many recovered"
  p=$(pids)
  unset_flag norecover
  wait_clean norecover
  [[ $p == "$(pids)" ]] || fail "norecover: an OSD restarted"
  ok "norecover: held, a read is served, goes on"
}

backfill() {  # FLAG
  local p; p=$(pids)
  set_flag "$1"
  c osd out "$A" >/dev/null 2>&1
  stays num_objects_misplaced "$1"
  unset_flag "$1"
  wait_clean "$1"
  ok "$1: backfill held, goes on"
  c osd in "$A" >/dev/null 2>&1
  until_true 30 some num_objects_misplaced || true  # (it may be done by now)
  set_flag "$1"
  sleep "$HOLD"
  if some num_objects_misplaced; then
    stays num_objects_misplaced "$1 in the middle"
    ok "$1: held in the middle"
  else
    echo "note $1: the backfill was done before the flag came"
  fi
  unset_flag "$1"
  wait_clean "$1, back"
  [[ $p == "$(pids)" ]] || fail "$1: an OSD restarted"
}

degraded() {
  set_flag norebalance
  stop "$A"
  until_true 40 is_down "$A" || fail "osd.$A is not down"
  c osd out "$A" >/dev/null 2>&1
  until_true 30 some num_objects_degraded || true
  until_true 90 none num_objects_degraded || fail "norebalance held degraded PGs"
  ok "norebalance: degraded PGs are backfilled"
  unset_flag norebalance
  start "$A"
  c osd in "$A" >/dev/null 2>&1
  wait_clean "norebalance, end"
}

scrub() {  # STEP STAMP HOW-TO-SET HOW-TO-UNSET
  local a b
  $3 >/dev/null 2>&1
  sleep "$HOLD"
  a=$(stamps "$2")
  sleep $((2 * HOLD))
  b=$(stamps "$2")
  [[ $a == "$b" ]] || fail "$1: PGs were scrubbed"
  c pg deep-scrub "$POOL.0" >/dev/null 2>&1
  until_true 40 changed "$2" "$a" || fail "$1: one that is asked for does not run"
  sleep "$HOLD"
  a=$(stamps "$2")
  $4 >/dev/null 2>&1
  until_true 40 changed "$2" "$a" || fail "$1: none after it was unset"
  ok "$1: held, one that is asked for runs, goes on"
}

trim() {
  local put='for i in $(seq 30); do head -c 100 /dev/urandom | rados -p flags put t$i - || exit 1; done'
  timeout 100 podman exec nvosd-mon sh -c "$put"
  c osd pool mksnap flags s1 >/dev/null 2>&1
  timeout 100 podman exec nvosd-mon sh -c "$put"
  set_flag nosnaptrim
  c osd pool rmsnap flags s1 >/dev/null 2>&1
  stays num_object_clones nosnaptrim
  unset_flag nosnaptrim
  until_true 60 none num_object_clones || fail "nosnaptrim: clones stay after it was unset"
  ok "nosnaptrim: held, goes on"
}

c osd pool create flags 16 16 --autoscale-mode=off >/dev/null 2>&1
c osd pool set flags size 2 >/dev/null 2>&1
c osd pool set flags min_size 1 >/dev/null 2>&1
POOL=$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print([p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == "flags"][0])')
write 20000 first
wait_clean "start"
for s in "${STEPS[@]}"; do
  case $s in
    norecover) recover ;;
    nobackfill) backfill nobackfill ;;
    norebalance) backfill norebalance; degraded ;;
    norecover-backfill) backfill norecover ;;
    noscrub) again --osd-scrub-min-interval 2; wait_clean "$s"; scrub "$s" last_scrub_stamp "set_flag noscrub" "unset_flag noscrub" ;;
    noscrub-pool) again --osd-scrub-min-interval 2; wait_clean "$s"; scrub "$s" last_scrub_stamp "c osd pool set flags noscrub 1" "c osd pool set flags noscrub 0" ;;
    nodeep-scrub) again --osd-scrub-min-interval 1000000 --osd-deep-scrub-interval 2; wait_clean "$s"; scrub "$s" last_deep_scrub_stamp "set_flag nodeep-scrub" "unset_flag nodeep-scrub" ;;
    nosnaptrim) trim ;;
  esac
  [[ $s != *scrub* ]] || { again; wait_clean "$s, end"; }
done
echo "PASS"
