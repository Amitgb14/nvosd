#!/usr/bin/env bash
# The flags with which an operator keeps the OSDs quiet (src/osd/map_flags.h), on a test
# cluster of three nvosd OSDs (quickstart.sh --size 3). In each step the work is there and does
# not move while the flag is set; unset, it ends, and no OSD was restarted for it.
#   norecover           an OSD was down during writes; an object that is read is recovered
#   nobackfill          an OSD goes out; unset for a moment and set again, the flag stops the
#                       backfill in the middle: the disks are slow meanwhile (--inject-hung-io).
#                       (By short PG logs, or recovery would do it all)
#   norebalance         the same; and it does not hold a degraded PG
#   norecover-backfill  the same as nobackfill: norecover holds backfill, too
#   noscrub             periodic scrubs; one that is asked for runs
#   noscrub-pool        the same with the pool's flag
#   nodeep-scrub        periodic deep scrubs
#   nosnaptrim          a removed snapshot
# About a quarter of an hour.
#   scripts/flags-check.sh [STEP...]     (all without one)
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
ALL=(norecover nobackfill norebalance norecover-backfill noscrub noscrub-pool nodeep-scrub nosnaptrim)
STEPS=("${@:-${ALL[@]}}")
for s in "${STEPS[@]}"; do [[ " ${ALL[*]} " == *" $s "* ]] || { sed -n '2,15p' "$0"; exit 2; }; done
T=$(mktemp -d)
: >"$T/disk"
HOLD=11  # seconds: longer than the OSDs and the manager take to report
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 100 podman exec -i nvosd-mon rados -p flags "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
A=${OSDS[0]}
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
EXTRA=(unknown)  # options for a step; the first one starts the OSDs anew
# (Nothing is held for clients that are gone, or the logs would not be short.)
SHORT=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1 --resent-log-entries 0)
start() { scripts/test-cluster.sh nvosd-start "$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 \
    --inject-hung-io "$T/disk" "${EXTRA[@]}" >/dev/null || fail "osd.$1 did not start"; }
# Each write of each OSD takes 100 ms longer (a backfill sends the next objects when the last are
# written: one of thousands of them takes many seconds, a new map about one), or no more. They
# look at the file every 100 ms.
disks() { [[ $1 == slow ]] && echo "write delay=100" >"$T/new" || : >"$T/new"; cat "$T/new" >"$T/disk"; sleep 0.3; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
again() {  # each OSD, with these options from now on
  [[ "$*" != "${EXTRA[*]}" ]] || return 0
  EXTRA=("$@")
  local o; for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
}
clean_up() {
  EXTRA=()  # (they may keep those of the last step)
  for f in norecover nobackfill norebalance noscrub nodeep-scrub nosnaptrim; do c osd unset "$f"; done
  for o in "${OSDS[@]}"; do alive "$o" || start "$o"; c osd in "$o"; done
  c osd pool rm flags flags --yes-i-really-really-mean-it
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
set_flag() { c osd set "$1" >/dev/null 2>&1; }
unset_flag() { c osd unset "$1" >/dev/null 2>&1; }
# pgs EXPRESSION: of p, the list of the pool's PGs, and every, that of the cluster's.
pgs() { c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
every = json.load(sys.stdin)["pg_stats"]
p = [x for x in every if x["pgid"].startswith(sys.argv[1] + ".")]
print(eval(sys.argv[2]))' "$POOL" "$1"; }
count() { pgs "sum(x['stat_sum']['$1'] for x in p)"; }
stamps() { pgs "' '.join(sorted(x['pgid'] + '=' + x['$1'] for x in p))"; }
until_true() { local _; for _ in $(seq "$1"); do "${@:2}" && return; sleep 1; done; return 1; }
degraded() { count num_objects_degraded; }
misplaced() { count num_objects_misplaced; }
clones() {  # of t1 to t30, as the objects have them (not the PGs' stats)
  timeout 60 podman exec nvosd-mon sh -c 'for i in $(seq 30); do rados -p flags listsnaps t$i || exit 1; done' |
    awk '$1 ~ /^[0-9]+$/ {n++} END {print n + 0}'
}
some() { (($("$1") > 0)); }
none() { local n; n=$("$1") && ((n == 0)); }
changed() { local n; n=$(stamps "$1") && [[ $n && $n != "$2" ]]; }  # (no answer is no change)
is_down() { c osd dump | grep -qE "^osd\.$1 +down"; }
# (Not the counts of other pools: with an OSD out, those with three copies have misplaced objects.)
is_clean() { [[ $(pgs "all(x['state'].startswith('active+clean') for x in every) and not any(x['stat_sum']['num_objects_misplaced'] or x['stat_sum']['num_objects_degraded'] for x in p)") == True ]]; }
wait_clean() { until_true 120 is_clean || fail "$1: not clean in time: $(c pg stat)"; }
stays() {  # COUNTER WHAT: it is above 0 and stays as it is
  until_true 30 some "$1" || fail "$2: no $1: nothing to hold back"
  sleep "$HOLD"
  local a b; a=$("$1"); sleep "$HOLD"; b=$("$1")
  [[ $a == "$b" && $a != 0 ]] || fail "$2: $1 went from $a to $b"
}
# Blocks of data in the stores of all OSDs: with no client, one more for each object (of 4 KiB) that a
# backfill has copied. A PG's misplaced objects do not say that, they are counted down when it is done.
stored() { c pg dump osds -f json 2>/dev/null | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
print(sum(o["statfs"]["data_stored"] for o in d.get("osd_stats", d) if o["osd"] >= 0) // 4096)'; }
still() { local a b; a=$(stored) && sleep "$HOLD" && b=$(stored) && [[ $a && $a == "$b" ]]; }
# Nothing is copied for a while: the count never rises from one look to the next. It may fall: blocks that
# were written over or freed count until the store's next checkpoint gives them back, and with slow disks that
# can end long after the flag has stopped the backfill (seen: 9 to 15 blocks less, 10 to 14 s after it).
# (Looked at each second, or a fall would hide what is copied in the same time.)
no_more() {
  local was now _
  was=$(stored) && [[ $was ]] || return 1
  for _ in $(seq "$HOLD"); do
    sleep 1
    now=$(stored) && [[ $now ]] && ((now <= was)) || return 1
    was=$now
  done
}
backfills() { local o; for o in "$@"; do cat "build/osd$o.log"; done | grep -c "backfill done" || true; }
pids() { local o; for o in "${OSDS[@]}"; do cat "build/osd$o.pid"; done | tr '\n' ' '; }
write() { R bench 60 write -b 4096 -t 64 --max-objects "$1" --no-cleanup --run-name "$2" >/dev/null || fail "writes"; }

primary_of() { c osd map flags "$1" -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["acting_primary"])'; }

# osd.$A is to be the primary of PGs while it misses objects of them, and serve one: so no async
# recovery, and no other primary because it misses more than 100 (RECOVER).
RECOVER=(--osd-async-recovery-min-cost 1000000 --osd-force-auth-primary-missing-objects 1000000)
recover() {
  local i n= before p
  for i in $(seq 100); do [[ $(primary_of "seen$i") != "$A" ]] || { n=seen$i; break; }; done
  [[ $n ]] || fail "norecover: osd.$A is the primary of nothing"
  stop "$A"
  until_true 40 is_down "$A" || fail "osd.$A is not down"
  R put "$n" - <scripts/flags-check.sh
  write 3000 while-down
  set_flag norecover
  start "$A"
  stays degraded norecover
  [[ $(primary_of "$n") == "$A" ]] || fail "norecover: osd.$A does not serve $n, which it misses"
  before=$(degraded)
  timeout 20 podman exec nvosd-mon rados -p flags get "$n" - | cmp -s - scripts/flags-check.sh || fail "norecover: a read waits"
  sleep "$HOLD"
  (($(degraded) > before - 20)) || fail "norecover: one read had many recovered"
  p=$(pids)
  unset_flag norecover
  wait_clean norecover
  [[ $p == "$(pids)" ]] || fail "norecover: an OSD restarted"
  ok "norecover: held, a read is served, goes on"
}

# With short logs, that are trimmed: an OSD that is new to a PG gets it by backfill.
short_logs() {
  again "${SHORT[@]}"
  write 4000 "trims$RANDOM"  # (a write trims 200 entries at most)
  wait_clean "short logs"
}

# Unset for about SECONDS. (By one ceph command, as a second one takes most of a second to start.)
for_a_moment() {  # FLAG SECONDS
  { echo "osd unset $1"; sleep "$2"; echo "osd set $1"; } | timeout 60 podman exec -i nvosd-mon ceph >/dev/null 2>&1
  c osd dump | grep -q "^flags.*$1" || fail "$1 is not set again"
}

backfill() {  # FLAG
  local p n t total first copied
  short_logs
  until_true 10 still || fail "$1: the stores change with nothing to do"  # (old copies go)
  p=$(pids) n=$(backfills "${OSDS[@]}")
  disks slow
  set_flag "$1"
  c osd out "$A" >/dev/null 2>&1
  stays misplaced "$1"
  total=$(misplaced) first=$(stored)
  no_more || fail "$1: objects are copied"
  ok "$1: backfill held"
  for t in 0 1 2 4; do  # let it go on for a moment, a longer one each time, until some is done
    for_a_moment "$1" "$t"
    sleep "$HOLD"
    copied=$(($(stored) - first))
    ((copied == 0)) || break
  done
  ((copied > 0 && copied < total)) || fail "$1: the flag did not come in the middle of the backfill ($copied of $total copied)"
  sleep "$HOLD"  # (what was on its way ends; with these disks that was seen to take 10 s)
  no_more || fail "$1: objects are copied with the flag set again"
  some misplaced || fail "$1: the backfill has ended with the flag set again"
  ok "$1: held in the middle ($copied of $total copied)"
  disks fast
  unset_flag "$1"
  wait_clean "$1"
  (($(backfills "${OSDS[@]}") > n)) || fail "$1: no backfill: this shows nothing"
  [[ $p == "$(pids)" ]] || fail "$1: an OSD restarted"
  c osd in "$A" >/dev/null 2>&1
  until_true 15 some misplaced || true
  wait_clean "$1, end"
  ok "$1: goes on"
}

degraded_pgs() {
  local others=("${OSDS[@]:1}") n
  short_logs
  n=$(backfills "${others[@]}")
  set_flag norebalance
  stop "$A"
  until_true 40 is_down "$A" || fail "osd.$A is not down"
  until_true 30 some degraded || fail "norebalance: no degraded PG"
  c osd out "$A" >/dev/null 2>&1
  until_true 90 none degraded || fail "norebalance held degraded PGs"
  (($(backfills "${others[@]}") > n)) || fail "norebalance: no backfill: this shows nothing"
  ok "norebalance: degraded PGs are backfilled"
  unset_flag norebalance
  start "$A"
  c osd in "$A" >/dev/null 2>&1
  until_true 15 some misplaced || true
  wait_clean "norebalance, end"
}

# Each core begins at most one scrub a second, of the PG that is due for longest: with a shorter
# time than a core has PGs, each gets its turn less often than that.
DUE=20
scrub() {  # STEP STAMP HOW-TO-ASK HOW-TO-SET HOW-TO-UNSET
  local a b
  $4 >/dev/null 2>&1
  sleep "$HOLD"
  a=$(stamps "$2")
  sleep $((2 * DUE + HOLD))
  b=$(stamps "$2")
  [[ $a == "$b" ]] || fail "$1: PGs were scrubbed"
  c pg "$3" "$POOL.0" >/dev/null 2>&1
  until_true $((DUE + 2 * HOLD)) changed "$2" "$a" || fail "$1: one that is asked for does not run"
  sleep "$HOLD"
  a=$(stamps "$2")
  $5 >/dev/null 2>&1
  until_true $((DUE + 2 * HOLD)) changed "$2" "$a" || fail "$1: none after it was unset"
  ok "$1: held, one that is asked for runs, goes on"
}

trim() {
  local put='for i in $(seq 30); do head -c 100 /dev/urandom | rados -p flags put t$i - || exit 1; done'
  timeout 100 podman exec nvosd-mon sh -c "$put"
  c osd pool mksnap flags s1 >/dev/null 2>&1
  timeout 100 podman exec nvosd-mon sh -c "$put"
  set_flag nosnaptrim
  c osd pool rmsnap flags s1 >/dev/null 2>&1
  stays clones nosnaptrim
  [[ $(clones) == 30 ]] || fail "nosnaptrim: $(clones) clones of 30"
  unset_flag nosnaptrim
  until_true 60 none clones || fail "nosnaptrim: clones stay after it was unset"
  ok "nosnaptrim: held, goes on"
}

c osd pool create flags 16 16 --autoscale-mode=off >/dev/null 2>&1
c osd pool set flags size 2 >/dev/null 2>&1
c osd pool set flags min_size 1 >/dev/null 2>&1
POOL=$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print([p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == "flags"][0])')
write 40000 first
wait_clean "start"
for s in "${STEPS[@]}"; do
  case $s in
    norecover) again "${RECOVER[@]}"; wait_clean "$s"; recover ;;
    nobackfill) backfill nobackfill ;;
    norebalance) backfill norebalance; degraded_pgs ;;
    norecover-backfill) backfill norecover ;;
    noscrub) again --osd-scrub-min-interval $DUE; wait_clean "$s"; scrub "$s" last_scrub_stamp scrub "set_flag noscrub" "unset_flag noscrub" ;;
    noscrub-pool) again --osd-scrub-min-interval $DUE; wait_clean "$s"; scrub "$s" last_scrub_stamp scrub "c osd pool set flags noscrub 1" "c osd pool set flags noscrub 0" ;;
    nodeep-scrub) again --osd-scrub-min-interval 1000000 --osd-deep-scrub-interval $DUE; wait_clean "$s"; scrub "$s" last_deep_scrub_stamp deep-scrub "set_flag nodeep-scrub" "unset_flag nodeep-scrub" ;;
    nosnaptrim) again; wait_clean "$s"; trim ;;
  esac
done
echo "PASS"
