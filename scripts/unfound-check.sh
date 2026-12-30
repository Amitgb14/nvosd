#!/usr/bin/env bash
# Objects that no OSD in reach has (docs/DESIGN.md, "Unfound objects"), on a test
# cluster of three nvosd OSDs (quickstart.sh --size 3), in a pool with one PG:
#   late      the one OSD that has them comes back too late for its log: it is taken for
#             backfill, the primary says so with both bounds, and gets them from its disk
#   revert    mark_unfound_lost revert: refused while an OSD is left to ask; then the older
#             copies are back, a new object is gone, snapshots are right, waiting ops are
#             answered; the lost OSD comes back
#   older     all three are there, and the new copies nowhere: a revert takes the older one
#             of the primary or of a replica, whoever has it on its disk; where both lost
#             it, the object stays unfound, and the next revert deletes it; a copy of the
#             primary or of a replica that cannot be read is no copy
#   twice     a second command while the first waits for a replica: it is not answered
#             before the first is done
#   delete    the same with delete; a deep scrub puts the PG's stats right, also when it
#             finds that the primary's disk lost an object
#   replica   a replica hangs in the middle of a revert, and is marked down
#   primary   the primary is killed as soon as the command is answered
#   early     the primary is killed before that, when the replica has not written the log
#             entries; a client waits for an object: its older copy is still there
#   again     the OSD that has them came back too late, was marked out and stopped before it
#             was asked, and comes up again outside the PG, whose OSDs stay the same; one
#             copy cannot be read, and is good when that OSD comes up once more
#   trimmed   snapshots were removed and trimmed while the OSD with the older copies was away: a
#             revert takes these back without the clones of those snapshots, and with that of
#             another; a deleted object leaves nothing; the copies are the primary's and a
#             replica's; also with the primary killed after that, and before it has written any
#   back      the OSD that has them comes back as the command runs: they are all as
#             they were, or all reverted
#   commands  what mark_unfound_lost answers without unfound objects, to nonsense, and to a
#             client that may not
#   old       a replica is of a build that does not know the command (OLD_OSD=...): refused,
#             and nothing is changed; not in `all` without OLD_OSD
# After each: all copies are the same (deep scrub). About twenty minutes.
#   scripts/unfound-check.sh [STEP|all]
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
WHAT=${1:-all}
STEPS=(commands late revert older twice delete replica primary early again trimmed back)
[[ -z ${OLD_OSD:-} ]] || STEPS+=(old)
[[ " ${STEPS[*]} all " == *" $WHAT "* ]] || { sed -n '2,34p' "$0"; exit 2; }
POOL=nvunfound N=6 T=$(mktemp -d)
STORE=build/nvosd/tools/store/nvosd-store
D=${NVOSD_CLUSTER:-build/cluster}
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; tail -n 5 "$T"/* 2>/dev/null || true; exit 1; }
ok() { echo "ok   $*"; }
py() { timeout 100 podman exec nvosd-mon python3 -I /tmp/unfound-check.py $POOL "$@"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
pid() { cat "build/osd$1.pid" 2>/dev/null; }
alive() { kill -0 "$(pid "$1")" 2>/dev/null; }
# A log of 20 entries: 21 writes, and an OSD comes back too late. (So none is held for clients
# that are gone. An older build does not know that option.)
start() {
  local short=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
  [[ ${NVOSD_OSD:-} ]] || short+=(--resent-log-entries 0)
  : >"$T/hang$1"
  scripts/test-cluster.sh nvosd-start "$1" "${@:2}" --inject-hung-io "$T/hang$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 \
    "${short[@]}" >/dev/null || fail "osd.$1 did not start"
}
hang() { printf '%s\n' "$2" >"$T/new"; cat "$T/new" >"$T/hang$1"; }  # as hung-check.sh
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
kill9() { local p; p=$(pid "$1"); kill -9 "$p"; while kill -0 "$p" 2>/dev/null; do sleep 0.1; done; }
own_reporters=$(c config get mon mon_osd_min_down_reporters)
clean_up() {
  set +e  # an OSD that a step stopped has no process to signal
  for o in "${OSDS[@]}"; do kill -CONT "$(pid "$o")"; c osd primary-affinity "$o" 1; done
  c config set mon mon_osd_min_down_reporters "$own_reporters"
  c config rm mon mon_allow_pool_size_one
  c auth del client.nvunfound
  c osd unset noup
  c osd unset nodown
  c osd unset nosnaptrim
  for o in "${OSDS[@]}"; do c osd in "$o"; done
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it
  for o in "${OSDS[@]}"; do alive "$o" || scripts/test-cluster.sh nvosd-start "$o"; done
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
until_() {  # until_ SECONDS WHAT COMMAND...
  local n=$(($1 * 2)) what=$2
  shift 2
  for ((; n > 0; n--)); do "$@" && return 0; sleep 0.5; done
  fail "not in time: $what"
}
# pg FIELD...: of the PG, as reported since the last change of its interval.
pg() {
  c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -I -c '
import json, sys
p = json.load(sys.stdin)["pg_stats"][0]
f = {"state": p["state"], "acting": ",".join(map(str, p["acting"])), "unfound": p["stat_sum"]["num_objects_unfound"],
     "scrubbed": p["last_deep_scrub_stamp"], "errors": p["stat_sum"]["num_scrub_errors"], "invalid": p["stats_invalid"],
     "count": "%d %d" % (p["stat_sum"]["num_objects"], p["stat_sum"]["num_bytes"])}
print(*[f[x] for x in sys.argv[1:]])' "$@"
}
# is ACTING STATE UNFOUND: just now, not from before a restart.
is() { local s; s=$(pg acting unfound state) || return 1; [[ $s =~ ^($1)\ $3\ $2$ ]]; }
osd_up() { c osd dump | grep -q "^osd.$1 $2 "; }
clean() { is "[0-9]+,[0-9]+,[0-9]+" "active\+clean" 0; }
said() { grep -qE -- "$2" "build/osd$1.log"; }
mark() {  # mark MODE: again while the PG peers (the monitor tells us of that late)
  local r
  for _ in $(seq 40); do
    r=0
    c pg "$PG" mark_unfound_lost "$1" >"$T/mark" 2>&1 || r=$?
    grep -q "EBUSY.*try again" "$T/mark" || return $r
    sleep 0.5
  done
  return $r
}
# The same everywhere, by a deep scrub, which also counts the objects anew.
same() {
  until_ 60 "active+clean ($(pg state acting unfound))" clean
  local t; t=$(pg scrubbed)
  c pg deep-scrub "$PG" >/dev/null 2>&1
  scrubbed() { [[ $(pg scrubbed) != "$t" && $(pg state) == active+clean ]]; }
  until_ 60 "deep scrub" scrubbed
  [[ $(pg errors) == 0 ]] || fail "$(pg errors) scrub errors"
}
podman cp scripts/unfound-check.py nvosd-mon:/tmp/unfound-check.py
c config set mon mon_osd_min_down_reporters 1

# A new pool. P: its primary; R, L: the others.
fresh() {
  for o in "${OSDS[@]}"; do alive "$o" || start "$o"; done
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c osd pool create $POOL 1 1 replicated nv --autoscale-mode=off >/dev/null 2>&1
  c osd pool set $POOL size 3 >/dev/null 2>&1
  c osd pool set $POOL min_size 1 >/dev/null 2>&1
  until_ 60 "a new pool" clean
  read -r P R L <<<"$(pg acting | tr , ' ')"
  PG=$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pgid"])')
  ID=${PG%%.*}
}
# The objects are written, and written again without osd.P, while R and L are there. Then R
# loses the new ones, as if its disk had lost them (its log says that it has them), and L
# goes away. So P has the older ones and knows of the new; they are on osd.L alone.
lose() {
  fresh
  py put old $N || fail "writes"
  stop "$P"
  until_ 40 "osd.$R as the primary" is "$R,$L" ".*active.*" 0
  py put new $N || fail "writes"
  stop "$R"
  until_ 40 "osd.$L alone" is "$L" ".*active.*" 0
  local o s n=0
  while read -r _ o s _; do
    [[ $o == lost* ]] || continue
    "$STORE" "$D/osd/$R/block" rm "$ID" "$o" "$s" >/dev/null || fail "rm of $o"
    n=$((n + 1))
  done <<<"$("$STORE" "$D/osd/$R/block" list "$ID")"
  ((n == 2 * N + 1)) || fail "$n objects and clones on osd.$R (want $((2 * N + 1)))"
  start "$R"
  until_ 40 "osd.$L and osd.$R" is "$R,$L" ".*active.*" 0
  stop "$L"
  start "$P"
  until_ 60 "$((N + 1)) unfound objects ($(pg state acting unfound))" is "$P,$R" ".*active.*recovery_unfound.*" $((N + 1))
}
in_cluster_log() { c log last 1000 error cluster | grep -qE -- "$1"; }
in_health() { c health detail | grep -qE -- "$1"; }
give_up_l() { c osd lost "$L" --yes-i-really-mean-it >/dev/null 2>&1 || fail "osd lost"; }
answered() { grep -q "pg has ${1:-$((N + 1))} objects unfound and apparently lost marking" "$T/mark" || fail "the answer: $(<"$T/mark")"; }
waits() {  # waits STATE I: a client in the background, until its ops wait
  py wait "$1" "$2" >"$T/wait" 2>&1 &
  W=$!
  until_ 20 "ops that wait" grep -q waiting "$T/wait"
}

step_commands() {
  fresh
  py put old $N
  for m in revert delete; do
    mark $m || fail "$m without unfound objects: $(<"$T/mark")"
    grep -q "pg has no unfound objects" "$T/mark" || fail "$m: $(<"$T/mark")"
  done
  ! mark mark || fail "mode mark"
  c tell "$PG" mark_unfound_lost revert 2>&1 | grep -q "no unfound" || fail "ceph tell"
  ! c pg "$ID.77" mark_unfound_lost revert >"$T/mark" 2>&1 || fail "a PG that is not there"
  c auth get-or-create client.nvunfound mon 'allow r' osd 'allow rwx' >"$T/key"
  podman cp "$T/key" nvosd-mon:/tmp/nvunfound.key
  ! c -n client.nvunfound -k /tmp/nvunfound.key tell "$PG" mark_unfound_lost revert >"$T/mark" 2>&1 || fail "without the caps"
  grep -qE "EACCES|Permission|denied" "$T/mark" || fail "without the caps: $(<"$T/mark")"
  py see old $N || fail "the objects"
  ok "mark_unfound_lost without unfound objects, for a PG that is not there, and without the caps"
}
step_late() {
  lose
  until_ 30 "the unfound objects in health detail" in_health "pg $ID\.0 .*$((N + 1)) unfound"
  py fill 60 || fail "writes to other objects"
  waits new 1
  start "$L"
  wait $W || fail "the ops that waited"
  same
  py see new $N between || fail "the objects"
  said "$P" "osd.$L came back too late for its log: that ends at [0-9]+'[0-9]+ .* begins at [0-9]+'[0-9]+ .* [0-9]+ objects are unfound" ||
    fail "osd.$P does not say why"
  until_ 30 "that in the cluster log" in_cluster_log "$ID\.0 osd.$L came back too late for its log"
  ok "objects of an OSD that came back too late for its log"
}
step_revert() {
  lose
  ! mark revert || fail "revert with osd.$L only down: $(<"$T/mark")"
  grep -q "haven't probed all sources" "$T/mark" || fail "revert with osd.$L only down: $(<"$T/mark")"
  waits old 1
  give_up_l
  mark revert || fail "revert: $(<"$T/mark")"
  answered
  wait $W || fail "the ops that waited"
  until_ 40 "nothing unfound" is "$P,$R" ".*active.*" 0
  py see old $N between || fail "the objects"
  start "$L"
  same
  py see old $N between || fail "the objects with osd.$L"
  for o in "$P" "$R"; do stop "$o"; done
  until_ 60 "osd.$L alone" is "$L" ".*active.*" 0
  py see old $N between || fail "the objects on osd.$L"
  ok "revert, and the lost OSD is back"
}
rm_on() {  # rm_on OSD I...: the heads lost<I> go from its disk
  local o=$1 i
  shift
  for i; do "$STORE" "$D/osd/$o/block" rm "$ID" "lost$i" >/dev/null || fail "rm of lost$i on osd.$o"; done
}
step_older() {
  fresh
  py put old $N || fail "writes"
  stop "$P"
  stop "$R"
  until_ 40 "osd.$L alone" is "$L" ".*active.*" 0
  py put new $N || fail "writes"
  stop "$L"
  local o s
  while read -r _ o s _; do
    [[ $o != lost* ]] || "$STORE" "$D/osd/$L/block" rm "$ID" "$o" "$s" >/dev/null || fail "rm of $o"
  done <<<"$("$STORE" "$D/osd/$L/block" list "$ID")"
  rm_on "$P" 0 1 4
  rm_on "$R" 3 4
  "$STORE" "$D/osd/$P/block" rot "$ID" lost2 >/dev/null || fail "rot of lost2"
  "$STORE" "$D/osd/$R/block" rot "$ID" lost1 >/dev/null || fail "rot of lost1"
  start "$L"
  start "$P"
  start "$R"
  until_ 60 "unfound objects ($(pg state acting unfound))" is "$P,$R,$L" ".*active.*recovery_unfound.*" $((N + 1))
  mark revert || fail "revert: $(<"$T/mark")"
  answered
  until_ 20 "lost2 read on osd.$P" said "$P" "lost2:head is to go back to .* or cannot be read"
  until_ 40 "lost1 and lost4 alone unfound ($(pg state unfound))" is "$P,$R,$L" ".*active.*recovery_unfound.*" 2
  said "$P" "osd.$R cannot read .*lost1:head" || fail "osd.$R was not asked for lost1"
  mark revert || fail "the second revert: $(<"$T/mark")"
  grep -q "pg has 2 objects unfound" "$T/mark" || fail "the second revert: $(<"$T/mark")"
  same
  py see old $N without=1 without=4 || fail "the objects"
  ok "older copies of the primary, of a replica, and of nobody"
}
step_twice() {
  lose
  give_up_l
  hang "$R" "write hold"
  mark revert &
  local m=$! r=0
  until_ 5 "the first command" said "$P" "lost1:head at .* is given up"
  timeout 20 podman exec nvosd-mon timeout 4 ceph pg "$PG" mark_unfound_lost delete >"$T/second" 2>&1 || r=$?
  [[ $r == 124 ]] || fail "the second was answered ($r) before the first was done: $(<"$T/second")"
  hang "$R" ""
  wait $m || fail "revert: $(<"$T/mark")"
  answered
  until_ 40 "nothing unfound" is "$P,$R" ".*active.*" 0
  mark delete || fail "delete: $(<"$T/mark")"
  grep -q "pg has no unfound objects" "$T/mark" || fail "delete: $(<"$T/mark")"
  py see old $N between || fail "the objects"
  start "$L"
  same
  ok "two commands at once"
}
step_delete() {
  lose
  give_up_l
  waits gone 2
  mark delete || fail "delete: $(<"$T/mark")"
  answered
  wait $W || fail "the ops that waited"
  py see gone $N || fail "the objects"
  start "$L"
  same
  py see gone $N || fail "the objects with osd.$L"
  counted() { [[ $(pg count) == "$(py count)" ]]; }
  until_ 20 "the stats: $(pg count), and there are $(py count)" counted
  # The same if the scrub finds that the primary's disk lost one.
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1
  lose
  py fill 7
  give_up_l
  mark delete || fail "delete: $(<"$T/mark")"
  start "$L"
  until_ 60 "active+clean" clean
  stop "$P"
  "$STORE" "$D/osd/$P/block" rm "$ID" fill3 >/dev/null || fail "rm of fill3"
  start "$P"
  until_ 60 "active+clean with osd.$P" is "$P,.*" "active\+clean" 0
  [[ $(pg invalid) == True ]] || fail "the stats are valid before a scrub"
  local t; t=$(pg scrubbed)
  c pg repair "$PG" >/dev/null 2>&1
  repaired() { [[ $(pg scrubbed) != "$t" && $(pg state) == active+clean ]]; }
  until_ 60 "repair" repaired
  until_ 20 "the stats after a repair: $(pg count), and there are $(py count)" counted
  same
  [[ $(pg invalid) == False ]] || fail "the stats are not valid after a scrub"
  until_ 20 "the stats: $(pg count), and there are $(py count)" counted
  ok "delete, and the stats are right"
}
step_replica() {
  lose
  give_up_l
  kill -STOP "$(pid "$R")"
  mark revert &
  local m=$!
  until_ 40 "osd.$R down" osd_up "$R" down
  wait $m || true  # (an error, as osd.R did not answer; or it was sent again)
  kill -CONT "$(pid "$R")"
  until_ 60 "osd.$R again" is "$P,$R" ".*active.*" "[0-9]+"
  mark revert || fail "revert, again: $(<"$T/mark")"
  until_ 40 "nothing unfound" is "$P,$R" ".*active.*" 0
  py see old $N between || fail "the objects"
  start "$L"
  same
  ok "a replica that hangs in the middle"
}
step_primary() {
  lose
  give_up_l
  mark revert || fail "revert: $(<"$T/mark")"
  kill9 "$P"
  answered
  start "$P"
  until_ 60 "nothing unfound" is "$P,$R" ".*active.*" 0
  py see old $N between || fail "the objects"
  start "$L"
  same
  py see old $N between || fail "the objects with osd.$L"
  ok "the primary killed right after the answer"
}
step_early() {
  lose
  give_up_l
  py hold 1 10 >"$T/wait" 2>&1 &
  until_ 20 "a read that waits" grep -q waiting "$T/wait"
  hang "$R" "write hold"
  timeout 20 podman exec nvosd-mon timeout 5 ceph pg "$PG" mark_unfound_lost revert >"$T/mark" 2>&1 &&
    fail "answered though osd.$R has not written it: $(<"$T/mark")"
  said "$P" "lost1:head at .* is given up" || fail "osd.$P did not begin: $(<"$T/mark")"
  wait  # the reader goes: osd.R alone would tell it that the object is not there
  kill9 "$P"
  c osd down "$P" >/dev/null 2>&1
  kill9 "$R"
  c osd down "$R" >/dev/null 2>&1
  start "$R"
  until_ 60 "osd.$R alone" is "$R" ".*active.*" 0
  py fill 1 || fail "a write that makes osd.$P's entries divergent"
  start "$P"
  until_ 60 "unfound objects again ($(pg state acting unfound))" is "$P,$R" ".*active.*recovery_unfound.*" $((N + 1))
  mark revert || fail "revert: $(<"$T/mark")"
  answered
  until_ 40 "nothing unfound" is "$P,$R" ".*active.*" 0
  py see old $N between || fail "the objects"
  start "$L"
  same
  py see old $N between || fail "the objects with osd.$L"
  ok "the primary killed before the replica had the log entries"
}
step_again() {
  lose
  py fill 60 || fail "writes to other objects"
  # osd.L joins, but its disk does not answer the primary's pulls.
  c osd set noup >/dev/null 2>&1
  start "$L" --cache-mb 0 &
  local s=$!
  until_ 30 "osd.$L has started" said "$L" "^loaded"
  c osd set nodown >/dev/null 2>&1  # osd.P is not to be marked down meanwhile
  kill -STOP "$(pid "$P")"
  c osd unset noup >/dev/null 2>&1
  until_ 40 "osd.$L up" said "$L" "is up in epoch"
  hang "$L" "read hold"
  kill -CONT "$(pid "$P")"
  wait $s
  until_ 10 "osd.$L taken for backfill" said "$P" "osd.$L came back too late for its log"
  until_ 20 "osd.$L a backfill target ($(pg state acting unfound))" is "$P,$R" ".*active.*remapped.*" "[1-9][0-9]*"
  c osd unset nodown >/dev/null 2>&1
  c osd out "$L" >/dev/null 2>&1
  kill9 "$L"
  c osd down "$L" >/dev/null 2>&1
  until_ 60 "unfound objects without osd.$L ($(pg state acting unfound))" is "$P,$R" ".*active.*recovery_unfound.*" $((N + 1))
  # One copy cannot be read, until osd.L was down once more.
  local at b=$D/osd/$L/block
  at=$("$STORE" "$b" where "$ID" lost1) || fail "where is lost1"
  dd if="$b" of="$T/bytes" bs=1 skip="$at" count=16 2>/dev/null
  "$STORE" "$b" rot "$ID" lost1 >/dev/null || fail "rot of lost1"
  start "$L"
  until_ 40 "all but lost1 found on osd.$L" is "$P,$R" ".*active.*recovery_unfound.*" 1
  said "$P" "osd.$L cannot read .*lost1:head" || fail "osd.$L was not asked for lost1"
  stop "$L"
  dd if="$T/bytes" of="$b" bs=1 seek="$at" conv=notrunc 2>/dev/null
  start "$L"
  until_ 40 "lost1 found on osd.$L" is "$P,$R" ".*active.*" 0
  py see new $N between || fail "the objects"
  c osd in "$L" >/dev/null 2>&1
  same
  py see new $N between || fail "the objects with osd.$L"
  ok "an OSD that comes up outside the PG"
}
heads_on() { "$STORE" "$D/osd/$1/block" list "$ID" | awk '$2 ~ /^lost/ && $3 == "head"' | wc -l; }
clones_on() { "$STORE" "$D/osd/$1/block" list "$ID" | awk '$2 ~ /^lost/ && $3 != "head"' | wc -l; }
no_snaps_queued() {
  c osd dump -f json | python3 -I -c '
import json, sys
sys.exit(any(q["pool"] == int(sys.argv[1]) and q["snaps"] for q in json.load(sys.stdin)["removed_snaps_queue"]))' "$ID"
}
rm_all_on() {  # rm_all_on OSD PATTERN: these objects and their clones go from its disk
  local o s
  while read -r _ o s _; do
    [[ ! $o =~ ^$2$ ]] || "$STORE" "$D/osd/$1/block" rm "$ID" "$o" "$s" >/dev/null || fail "rm of $o $s on osd.$1"
  done <<<"$("$STORE" "$D/osd/$1/block" list "$ID")"
}
step_trimmed() {
  local how o s n
  c config set mon mon_allow_pool_size_one true
  for how in "" ", the primary killed" ", the primary killed before it wrote"; do
    fresh
    py put layers $N || fail "writes"
    # (Only a clean PG is trimmed: one copy is all, for now.)
    for o in "$P" "$R"; do stop "$o"; c osd out "$o" >/dev/null 2>&1; done
    c osd pool set $POOL size 1 --yes-i-really-mean-it >/dev/null 2>&1 || fail "size 1"
    until_ 60 "osd.$L alone, clean ($(pg state acting))" is "$L" "active\+clean" 0
    py put again || fail "a write"  # (before the trim: its older version is the deleted one)
    # (Both in one pass: a pass for each writes more entries than the log keeps, and the others
    # would be backfilled.)
    c osd set nosnaptrim >/dev/null 2>&1 || fail "nosnaptrim"
    for s in gone1 gone2; do c osd pool rmsnap $POOL $s >/dev/null 2>&1 || fail "rmsnap $s"; done
    c osd unset nosnaptrim >/dev/null 2>&1 || fail "nosnaptrim"
    until_ 90 "the snapshots purged" no_snaps_queued
    py put over $N || fail "writes"
    stop "$L"
    n=$(clones_on "$L")
    ((n == N)) || fail "$n clones on osd.$L after the trim (want $N)"
    # The new ones are nowhere; osd.P has the older ones of lost0 to lost2, osd.R all.
    rm_all_on "$L" "lost.*"
    rm_all_on "$P" "lost[345]"
    n=$(clones_on "$R")
    ((n == 2 * N + 2)) || fail "$n clones on osd.$R before (want $((2 * N + 2)))"
    c osd pool set $POOL size 3 >/dev/null 2>&1
    for o in "$P" "$R"; do c osd in "$o" >/dev/null 2>&1; done
    for o in "$L" "$P" "$R"; do start "$o"; done
    until_ 60 "unfound objects ($(pg state acting unfound))" is "$P,$R,$L" ".*active.*recovery_unfound.*" $((N + 2))
    if [[ $how == *before* ]]; then
      hang "$P" "write hold"
      mark revert &
      n=$!
      until_ 10 "the revert to begin" said "$P" "lost1:head at .* is given up"
      kill9 "$P"
      start "$P"
      wait $n || true
      # (Again, if no other OSD had the log entries.)
      until_ 60 "the PG active" is "$P,$R,$L" ".*active.*" "[0-9]+"
      mark revert || fail "revert, again: $(<"$T/mark")"
    else
      mark revert || fail "revert: $(<"$T/mark")"
      [[ -z $how ]] || { kill9 "$P"; start "$P"; }
      answered $((N + 2))
    fi
    same
    py see layers $N || fail "the objects"
    for o in "${OSDS[@]}"; do stop "$o"; done
    for o in "${OSDS[@]}"; do
      n=$(clones_on "$o")
      ((n == N)) || fail "$n clones on osd.$o (want $N: those of the snapshot that is still there)"
      n=$(heads_on "$o")
      ((n == N)) || fail "$n heads on osd.$o (want $N: nothing of the deleted objects)"
    done
    ok "no clones of snapshots that are gone after a revert$how"
  done
}
step_back() {
  lose
  give_up_l
  start "$L" &
  local s=$! r=0
  sleep 0.$((RANDOM % 9))
  mark revert || r=$?
  wait $s
  same
  if py see new $N between >"$T/new" 2>&1; then ok "osd.$L came just then: it was in time (the command: $r)"
  else
    py see old $N between || fail "the objects are neither"
    ok "osd.$L came just then: reverted before (the command: $r)"
  fi
}
step_old() {
  lose
  give_up_l
  stop "$R"
  # (It refuses the maps' new form and the new format: that one last.)
  for way in maps-to-old-form to-format-8; do "$STORE" "$D/osd/$R/block" $way >/dev/null || fail "osd.$R: $way"; done
  NVOSD_OSD=$OLD_OSD start "$R"
  until_ 60 "unfound objects with the old build" is "$P,$R" ".*active.*recovery_unfound.*" $((N + 1))
  ! mark revert || fail "revert with an old build: $(<"$T/mark")"
  grep -q "no answer from osd.$R" "$T/mark" || fail "revert with an old build: $(<"$T/mark")"
  is "$P,$R" ".*active.*" $((N + 1)) || fail "something changed"
  py fill 3 || fail "writes after it"
  stop "$R"
  start "$R"
  until_ 60 "the new build" is "$P,$R" ".*active.*recovery_unfound.*" $((N + 1))
  mark delete || fail "delete: $(<"$T/mark")"
  # Now with the old build: what is left to do is Ceph's usual recovery of a deletion.
  start "$L"
  same
  py see gone $N || fail "the objects"
  ok "refused with an old build in the PG"
}
for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
for s in "${STEPS[@]}"; do
  [[ $WHAT != all && $WHAT != "$s" ]] || "step_$s"
done
echo "unfound check passed"
