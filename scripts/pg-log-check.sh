#!/usr/bin/env bash
# PG logs too large for one transaction, on a test cluster whose three nvosd OSDs
# have the smallest log there is (64 MiB per core), with the default options and
# object names of 2 KiB (docs/DESIGN.md, "PG logs of any size"):
#   behind     an OSD that missed 7000 writes merges their log entries, and has all
#              the objects missing; twice as much as a transaction takes
#   primary    it is the primary (by default another OSD is, until it has the objects), and gets
#              the log from another OSD
#   divergent  7600 objects of which a lost OSD has versions that nobody else has:
#              when it is back they go, with their log entries, and it gets the others'
#   created    20 objects that only a lost OSD has: they go when it is back, as a
#              replica and as the primary ("Prior versions" in docs/DESIGN.md)
#   twice      the same with 20 of each: written twice, deleted, made again, cloned
#              by it alone, new ones too
#   several    the same in two PGs of one core, 4000 objects each: they must not
#              refuse each other for want of space
#   killed     SIGKILL of the OSD again and again while it writes such a log
#   strays     backfill of an OSD that has 9000 objects deleted since (with a PG
#              log of 20 entries): it removes them, more than fit in a transaction
#   older      (only with OLD_NVOSD_OSD, a build from before this) SIGKILL while the
#              divergent objects are removed, then a start of the older build: it
#              stops and takes nothing for complete, and the new build goes on
#   full       the OSD's core is too full for the log beside the old one. The PG waits,
#              the OSD says it is full. Then: deletes make the room, and the log goes
#              in; or the pool is removed; or none comes in 2 minutes, and it stops, says why,
#              and stays down until there is room. All the time a client writes to other
#              PGs of that core
#   fullout    the same, and what an operator can do: --boot-without-room, for one start;
#              noin, and out, so that the OSD gives up its PGs
#   fullprimary  the first and the last case of `full`, with the OSD as the PG's primary: clients of the
#              PG wait, for reads too, and get no error; without room to the end another OSD becomes
#              the primary, and none of their writes is lost
#   upgrade    (only with OLD_NVOSD_OSD, a build from before prior versions were
#              right) `twice` with the older build's logs, all OSDs new when the lost
#              one is back
#   back       (only with that, too) stores that the older build made, then written
#              by this one, the older one, and this one again; with each two builds at
#              once, too
#   missed     (only with that, too) objects of the older build, whose last write one
#              OSD missed; after the upgrade the primary dies with a write to them
#              that nobody else has, and then both come back at once
#   stray      two copies: the primary comes back with writes of its own, the other
#              one is behind, and only a third OSD, which no longer serves the PG,
#              has the objects as they are to be: it keeps its copy until both have
#              them, and then it goes
#   damaged    the attribute with an object's version is damaged in the primary's
#              copy: writes to it are refused until a repair took another copy
#   small      many PGs whose logs are just below 1 MiB come at once to a core that clients
#              have filled as far as they may: they wait, the OSD stays up, and they go
#              in once deletes make room
# At the end every copy is the same (deep scrub). About 35 minutes.
#   scripts/pg-log-check.sh [behind|primary|divergent|created|twice|several|killed|strays|full|fullout|fullprimary|small|older|upgrade|back|missed|stray|damaged|all] [OLD_NVOSD_OSD]
# (default all; without an older build: all but that)
# For a cluster of quickstart.sh --size 2 --cores 8: with fewer cores the log is
# larger, and what is to be too large for a record fits.
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" 'no room for a PG log' "$0" "$@"
cd "$(dirname "$0")/.."
WHAT=${1:-all}
[[ $WHAT =~ ^(behind|primary|divergent|created|twice|several|killed|strays|full|fullout|fullprimary|small|older|upgrade|back|missed|stray|damaged|all)$ ]] || { sed -n '2,55p' "$0"; exit 2; }
OLD=${2:-}
[[ ! $WHAT =~ ^(older|upgrade|back|missed)$ || -x $OLD ]] || { echo "$WHAT needs the older build's nvosd-osd"; exit 2; }
D=${NVOSD_CLUSTER:-build/cluster}
POOL=nvpglog FILL=nvpgfill SMALL=nvpgsmall
EXTRA=()  # options for a step
WAS=     # PGs too many before the fill pool was removed, for fresh()
PG_NUM=1  # of the pool
FAST=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6)
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
py() { timeout 280 podman exec nvosd-mon python3 -I /tmp/pg-log-check.py $POOL "$@"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
# Before an older build starts (NVOSD_OSD): it refuses the maps as this one stores them, and the
# format: that one last, as each command brings it back.
for_older() {
  local way
  [[ -z ${NVOSD_OSD:-} ]] || for way in maps-to-old-form to-format-8; do
    build/nvosd/tools/store/nvosd-store "$D/osd/$1/block" $way >/dev/null || fail "osd.$1: $way"
  done
}
start() { for_older "$1"; scripts/test-cluster.sh nvosd-start "$1" "${FAST[@]}" "${EXTRA[@]}" >/dev/null || fail "osd.$1 did not start"; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
# Starts osd.$1 and returns as soon as its process runs, before it is up: peering
# writes a log within some tenths of a second from then. Then: kill_it.
launch() {
  for_older "$1"
  scripts/no-crash.sh --put-away "$1"; rm -f "build/osd$1.pid"
  scripts/test-cluster.sh nvosd-start "$1" "${FAST[@]}" "${EXTRA[@]}" >/dev/null 2>&1 &
  starter=$!
  for _ in $(seq 500); do alive "$1" && [[ -f build/osd$1.log ]] && return; sleep 0.01; done
  fail "osd.$1 did not start"
}
kill_it() {
  kill -9 "$(cat "build/osd$1.pid")"
  while alive "$1"; do sleep 0.02; done
  wait "$starter" || true
}
# Until osd.$1, just launched, writes a large PG log (did=log), or is active in the test
# pool's PG without one (did=active). Not by a time: a busy host is slow. The monitor
# is asked beside this, as the steps count milliseconds from the log's begin.
logs_or_active() {
  local end=$((SECONDS + 60)) asked=
  while ((SECONDS < end)); do
    if grep -q 'in several transactions' "build/osd$1.log"; then did=log; return; fi
    if [[ -z $asked ]]; then
      active_with "$1" & asked=$!
    elif ! kill -0 "$asked" 2>/dev/null; then
      if wait "$asked"; then
        did=active
        ! grep -q 'in several transactions' "build/osd$1.log" || did=log
        return
      fi
      asked=
      alive "$1" || fail "$2: osd.$1 stopped: $(grep -m1 'commit failed' "build/osd$1.log")"
    fi
    sleep 0.005
  done
  fail "$2: osd.$1 neither wrote a large PG log nor got active within a minute: $(state || true)"
}
# The PG is active with osd.$1, as reported since that came up the last time.
active_with() {
  { c osd dump -f json; echo; c pg ls-by-pool $POOL -f json; } 2>/dev/null | python3 -I -c '
import json, sys
osd = int(sys.argv[1])
osds, pgs = [json.loads(x) for x in sys.stdin.read().split("\n") if x.strip()]
o = next(o for o in osds["osds"] if o["osd"] == osd)
p = pgs["pg_stats"][0]
sys.exit(not (o["up"] and osd in p["acting"] and p["state"].startswith("active") and int(p["reported_epoch"]) > o["up_from"]))' "$1" 2>/dev/null
}
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
all_up() { for o in "${OSDS[@]}"; do alive "$o" || fail "$1: osd.$o stopped: $(grep -m1 'commit failed' "build/osd$o.log")"; done; }
logged() { grep -c 'in several transactions' "build/osd$1.log" || true; }
large() {  # osd.$1 did what this is about
  (($(logged "$1") > 0)) || fail "$2: osd.$1 wrote no large PG log"
}
state() { c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -I -c 'import json,sys; s=[p["state"] for p in json.load(sys.stdin)["pg_stats"]]; print(([x for x in s if not x.startswith("active")] + [x for x in s if x != "active+clean"] + s)[0])'; }
wait_clean() {
  local s=
  for _ in $(seq 120); do
    all_up "$1"
    s=$(state || true)
    # As reported since the last OSD came up.
    [[ $s == active+clean ]] && (($(c osd dump -f json | python3 -I -c 'import json,sys; print(sum(o["up"] for o in json.load(sys.stdin)["osds"]))') == 3)) && { sleep 2; [[ $(state) == active+clean ]] && return; }
    sleep 1
  done
  fail "$1: not clean in time: $s"
}
wait_active() {
  for _ in $(seq 60); do [[ $(state || true) == active* ]] && return; sleep 1; done
  fail "$1: not active"
}
scrub() {
  local before s
  before=$(c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys; print(*(p["last_deep_scrub_stamp"] for p in json.load(sys.stdin)["pg_stats"] if p["pgid"] == sys.argv[1]))' "$PG")
  c pg deep-scrub "$PG" >/dev/null 2>&1
  for _ in $(seq 60); do
    s=$(c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys; p=[p for p in json.load(sys.stdin)["pg_stats"] if p["pgid"] == sys.argv[1]][0]; print(p["last_deep_scrub_stamp"], p["state"], p["stat_sum"]["num_scrub_errors"])' "$PG")
    [[ $s == "$before "* ]] || { [[ $s == *" active+clean 0" ]] && return; fail "$1: deep scrub: $s"; }
    sleep 1
  done
  fail "$1: no deep scrub in time"
}
affinity() { for o in "${OSDS[@]}"; do c osd primary-affinity "$o" "$([[ $o == "$1" ]] && echo 1 || echo 0)" >/dev/null 2>&1; done; }
own_reporters=$(c config get mon mon_osd_min_down_reporters)
clean_up() {
  c osd unset noup >/dev/null 2>&1 || true
  rm -f "$D"/osd/*/block.before
  c osd pool rm $FILL $FILL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c osd pool rm $SMALL $SMALL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c config set mon mon_osd_min_down_reporters "$own_reporters" >/dev/null 2>&1 || true
  for o in "${OSDS[@]}"; do
    c osd primary-affinity "$o" 1 >/dev/null 2>&1 || true
    [[ $WHAT != all && $WHAT != fullout ]] || { c osd rm-noin "$o"; c osd in "$o"; } >/dev/null 2>&1 || true
  done
}
trap clean_up EXIT
c config set mon mon_osd_min_down_reporters 1
for o in "${OSDS[@]}"; do stop "$o"; done
for o in "${OSDS[@]}"; do start "$o"; done
for o in "${OSDS[@]}"; do
  cores=$(grep -oE '[0-9]+ cores' "build/osd$o.log" | head -1 | cut -d' ' -f1)
  (($(stat -c %s "$D/osd/$o/block") / cores <= 256 << 20)) || fail "osd.$o has not the smallest log: --size 2 --cores 8"
done
podman cp scripts/pg-log-check.py nvosd-mon:/tmp/pg-log-check.py
new_pool() {
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c osd pool create $POOL "$PG_NUM" "$PG_NUM" replicated nv --autoscale-mode=off >/dev/null 2>&1
  c osd pool set $POOL size 3 >/dev/null 2>&1; c osd pool set $POOL min_size 1 >/dev/null 2>&1
  read -r A B X <<<"$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(*json.load(sys.stdin)["up"])')"
  PG=$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pgid"])')
  affinity "$A"
  wait_clean "a new pool"
}
restart_with() {
  EXTRA=("$@")
  for o in "${OSDS[@]}"; do stop "$o"; done
  for o in "${OSDS[@]}"; do start "$o"; done
}
# How many PGs the OSDs have (as each says itself: `osd df` counts what the map
# gives it) more than the pools there are give them.
pgs_too_many() {
  c pg dump -f json 2>/dev/null | python3 -I -c '
import json, sys
m = json.load(sys.stdin)["pg_map"]
if len(sys.argv) > 2 and any(p["pgid"].startswith(sys.argv[1] + ".") for p in m["pg_stats"]):
    print("all")  # the pool is still in the map
else:
    print(max(0, sum(o["num_pgs"] for o in m["osd_stats"]) - sum(len(p["acting"]) for p in m["pg_stats"])))' "${PG%%.*}" "$@"
}
# A step's own pool, on OSDs started with these options: these stores are small.
# All of the pool before has to go, within a minute, also what a large PG log
# left behind. (Not by the space in use: objects without data free only the
# index's, and the store gives that back with its next checkpoint.)
fresh() {
  local n was
  was=${WAS:-$(pgs_too_many)} WAS=  # copies of other pools' PGs that their primary has not removed yet
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1
  for _ in $(seq 60); do
    n=$(pgs_too_many gone)
    [[ $n != all ]] && ((n <= was)) && break
    sleep 1
  done
  [[ $n != all ]] && ((n <= was)) || fail "the PG of the pool before is still on OSDs: $n PGs too many, $was before"
  restart_with "$@"
  for o in "${OSDS[@]}"; do
    n=$(grep -oE 'mounted: [0-9]+ objects' "build/osd$o.log" | grep -oE '[0-9]+' | sort -n | tail -1)
    ((n < 100)) || fail "osd.$o: $n objects of the pool before are still there"
  done
  new_pool
}
# A client beside step $1: 60 MiB for each of 8 cores, then writes of 4 KiB until
# beside_end. None may be dropped for want of room, and no OSD may say it is full
# (the monitor's log has that, also if it was short; the OSDs' logs do not).
said_full() {
  local l
  l=$(podman logs nvosd-mon 2>&1) && [[ $l == *osdmap* ]] || return 1
  grep -c OSD_FULL <<<"$l" || true
}
beside_begin() {
  full_before=$(said_full) || fail "$1: no log of the monitor"
  coproc BESIDE { timeout 280 podman exec -i nvosd-mon python3 -I /tmp/pg-log-check.py nv3 beside beside 120; }
  exec {bin}>&"${BESIDE[1]}" {bout}<&"${BESIDE[0]}"
  beside=$BESIDE_PID
  read -r -t 120 line <&$bout && [[ $line == ready ]] || fail "$1: the data beside it"
}
beside_end() {
  local n
  ! grep -h "no room for a write" build/osd*.log || fail "$1: a write beside it was dropped"
  n=$(said_full) || fail "$1: no log of the monitor"
  ((n == full_before)) || fail "$1: an OSD said it is full"
  echo >&$bin
  read -r -t 120 line <&$bout || fail "$1: the writes beside it"
  wait $beside || fail "$1: the writes beside it"
  exec {bin}>&- {bout}<&-
  echo "     beside it: $line"
}
# All of a step's entries, whatever the number of PGs makes of the default.
LONG=(--osd-min-pg-log-entries 8000 --osd-max-pg-log-entries 8000)
# Else an OSD that misses more than 100 objects does not become the primary: the PG goes to
# another one (pg_temp) until it has them, for either of these.
STAYS=(--osd-force-auth-primary-missing-objects 1000000 --osd-async-recovery-min-cost 1000000)
primary_now() { c osd map $POOL x -f json 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["acting_primary"])'; }
said() { grep -q "$1" "build/osd$X.log"; }
within() {  # SECONDS WHAT COMMAND...
  local end=$((SECONDS + $1)) what=$2; shift 2
  until "$@"; do ((SECONDS < end)) || fail "$what (not in time: $*)"; sleep 0.5; done
}
is_primary() { [[ $(primary_now) == "$1" ]]; }
new_pool

if [[ $WHAT == all || $WHAT == behind ]]; then
  stop "$X"
  py make behind 7000 || fail "writes"
  beside_begin behind
  start "$X"
  wait_clean behind; large "$X" behind
  beside_end behind
  scrub behind
  py check behind 7000 || fail "behind: objects"
  ok "an OSD that missed 7000 writes"
fi
if [[ $WHAT == all || $WHAT == primary ]]; then
  # Not into the pool of the step before: with its 7000 objects and their log on the core of 189 MiB
  # there are some 86 MiB left. This log takes 82, and the store keeps 7 for itself: the OSD would
  # wait for room for 2 minutes, and stop.
  [[ $WHAT != all ]] || fresh "${LONG[@]}"
  stop "$X"
  py make primary 7000 || fail "writes"
  beside_begin primary
  affinity "$X"  # also for the client beside it: its writes ask the store with the large log
  EXTRA+=("${STAYS[@]}")
  start "$X"
  within 60 "primary: osd.$X wrote no large PG log" said 'in several transactions'
  is_primary "$X" || fail "primary: osd.$(primary_now) is the primary, not osd.$X"
  wait_clean primary; large "$X" primary
  beside_end primary
  scrub primary
  py check primary 7000 || fail "primary: objects"
  ok "a primary that missed 7000 writes"
  affinity "$A"
  wait_clean "back to osd.$A"
fi
if [[ $WHAT == all || $WHAT == divergent ]]; then
  fresh "${LONG[@]}"
  py make lost 7600 || fail "writes"
  stop "$A"; stop "$B"  # osd.$X alone takes writes that nobody will have
  wait_active "osd.$X alone"
  py again lost 7600 || fail "writes to osd.$X alone"
  stop "$X"
  start "$A"; start "$B"
  c osd lost "$X" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$X"
  py make kept 100 || fail "writes without osd.$X"
  start "$X"
  wait_clean divergent; large "$X" divergent
  scrub divergent
  py check kept 100 || fail "divergent: objects"
  py check lost 7600 || fail "divergent: objects written by osd.$X alone"
  ok "7600 divergent objects"
fi
# What osd.$X alone writes, and what is to be there when it is back.
write_alone() {  # created | twice
  local op ops=("make new")
  [[ $1 == created ]] || ops+=(
    "again old" "again old"
    "make new2" "again new2" "again new2"
    "drop dropped"
    "drop remade" "make remade" "again remade"
    "make brief" "drop brief"
    "make newsnap" "snap newsnap" "snap newsnap"
    "snap snapped" "snap snapped")
  for op in "${ops[@]}"; do py $op 20 || return 1; done  # (set -e is off in here)
}
up_from() { c osd dump -f json | python3 -I -c 'import json,sys; print(*(o["up_from"] for o in json.load(sys.stdin)["osds"] if str(o["osd"]) == sys.argv[1]))' "$1"; }
both_at_once() {  # starts osd.$1 and osd.$2, for step $3
  local starters x y
  c osd set noup >/dev/null 2>&1
  launch "$1"; starters=$starter
  launch "$2"; starters+=" $starter"
  sleep 5  # they have the map, and wait
  c osd unset noup >/dev/null 2>&1
  # shellcheck disable=SC2086
  wait $starters || fail "$3: osd.$1 and osd.$2 did not start"
  x=$(up_from "$1") y=$(up_from "$2")
  all_up "$3"
  ((x - y <= 1 && y - x <= 1)) || fail "$3: osd.$1 came up in epoch $x and osd.$2 in $y: not at once, so this shows nothing"
}
# $1: created | twice. $2: replica | primary, what osd.$X is when it is back.
# All run this build then, whatever NVOSD_OSD was.
come_back() {
  local s name="$1, back as $2"
  for s in old dropped remade snapped; do py make $s 20 || fail "writes"; done
  stop "$A"; stop "$B"
  wait_active "osd.$X alone"
  write_alone "$1" || fail "writes to osd.$X alone"
  stop "$X"
  unset NVOSD_OSD
  start "$A"; start "$B"
  c osd lost "$X" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$X"
  py make kept 20 || fail "writes without osd.$X"
  [[ $2 == replica ]] || affinity "$X"
  start "$X"
  wait_clean "$name"
  scrub "$name"  # finds a clone left behind, too
  for s in kept old dropped remade snapped; do py check $s 20 || fail "$name: objects"; done
  for s in new new2 brief newsnap; do py gone $s 20 || fail "$name: objects of osd.$X alone"; done
}
for kind in created twice; do
  [[ $WHAT == all || $WHAT == "$kind" ]] || continue
  for as in replica primary; do
    fresh
    come_back $kind $as
    ok "objects that only osd.$X had: $kind, back as $as"
  done
done
if [[ -n $OLD && ( $WHAT == all || $WHAT == upgrade ) ]]; then
  for as in replica primary; do
    export NVOSD_OSD=$OLD
    fresh
    come_back twice $as
    grep -q "corrected the prior version" "build/osd$X.log" || fail "upgrade: osd.$X found nothing to correct"
    ok "logs of the older build, back as $as"
  done
fi
if [[ -n $OLD && ( $WHAT == all || $WHAT == back ) ]]; then
  # Which objects the builds of the turns before wrote last, and what each does
  # to them: writes, clones, deletes, makes again.
  turn() {  # NAME BUILD-OF-osd.$A BUILD-OF-THE-OTHERS ("": this one)
    local o s
    for o in "${OSDS[@]}"; do stop "$o"; done
    for o in "${OSDS[@]}"; do
      s=$3; [[ $o != "$A" ]] || s=$2
      if [[ -n $s ]]; then NVOSD_OSD=$s start "$o"; else start "$o"; fi
    done
    wait_clean "$1"
    for s in "${sets[@]}"; do py check "$s" 20 || fail "$1: objects of before"; done
    for s in "${sets[@]}"; do
      py snap "$s" 20 && py again "$s" 20 && py drop "$s" 20 && py make "$s" 20 || fail "$1: writes to $s"
    done
    s=t${#sets[@]}
    py make "$s" 20 && py snap "$s" 20 || fail "$1: writes"
    sets+=("$s")
    scrub "$1"  # as all copies are the same, whoever wrote them
    ok "$1"
  }
  export NVOSD_OSD=$OLD
  fresh
  unset NVOSD_OSD
  sets=()
  turn "a store of the older build" "$OLD" "$OLD"
  turn "then an older primary, new replicas" "$OLD" ""
  turn "a new primary, older replicas" "" "$OLD"
  turn "this build" "" ""
  turn "the older build again" "$OLD" "$OLD"
  turn "and this build again" "" ""
  # And peering, with objects and log entries of both.
  stop "$A"; stop "$B"
  wait_active "osd.$X alone"
  for s in "${sets[@]}"; do py again "$s" 20 && py again "$s" 20 || fail "writes to osd.$X alone"; done
  stop "$X"
  start "$A"; start "$B"
  c osd lost "$X" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$X"
  py make kept 20 || fail "writes without osd.$X"
  start "$X"
  wait_clean "back"
  scrub "back"
  for s in kept "${sets[@]}"; do py check "$s" 20 || fail "back: objects"; done
  ok "divergent writes after that"
fi
if [[ -n $OLD && ( $WHAT == all || $WHAT == missed ) ]]; then
  # Enough objects that the one that is behind still misses some when the other is
  # there: the primary then has to know what both of them need.
  n=4000
  export NVOSD_OSD=$OLD
  fresh "${LONG[@]}"
  py make old $n || fail "writes"
  stop "$X"
  py make old $n || fail "writes that osd.$X misses"
  stop "$A"; stop "$B"
  unset NVOSD_OSD
  start "$B"
  wait_active "osd.$B alone"
  py again old $n || fail "writes to osd.$B alone"
  stop "$B"
  start "$A"
  c osd lost "$B" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$B"
  py make kept 20 || fail "writes without osd.$B"
  both_at_once "$X" "$B" missed
  wait_clean "missed"
  scrub "missed"
  py check old $n && py check kept 20 || fail "missed: objects"
  ok "$n objects of the older build: osd.$X behind, osd.$B with writes of its own"
fi
if [[ $WHAT == all || $WHAT == stray ]]; then
  n=2000
  acting() { c pg map "$PG" -f json | python3 -I -c 'import json,sys; print(*json.load(sys.stdin)["acting"])'; }
  # Else peering lets the third OSD serve on, as the others miss many objects.
  fresh "${LONG[@]}" --osd-async-recovery-min-cost 1000000 --osd-force-auth-primary-missing-objects 1000000
  c osd pool set $POOL size 2 >/dev/null 2>&1
  read -r p q <<<"$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(*json.load(sys.stdin)["up"])')"
  for o in "${OSDS[@]}"; do [[ $o == "$p" || $o == "$q" ]] || third=$o; done
  affinity "$p"
  wait_clean "stray: two copies"
  py make old $n && py again old $n || fail "writes"
  stop "$q"
  c osd pg-upmap-items "$PG" "$q" "$third" >/dev/null 2>&1 || fail "stray: the PG does not move"
  for ((i = clean = 0; i < 60 && clean < 3; ++i)); do  # clean, and stays so, with these two
    [[ " $(acting) " == *" $third "* && $(state || true) == active+clean ]] && clean=$((clean + 1)) || clean=0
    sleep 1
  done
  ((clean == 3)) || fail "stray: not clean on osd.$p and osd.$third"
  py make old $n || fail "writes that osd.$q misses"
  stop "$third"
  wait_active "osd.$p alone"
  py again old $n || fail "writes to osd.$p alone"
  stop "$p"
  start "$third"
  c osd lost "$p" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$p"
  py make kept 20 || fail "writes without osd.$p"
  # The two without the third first: the PG waits for that one, as it may have
  # taken writes, and does nothing until it comes. Then it is a stray at once.
  stop "$third"
  c osd rm-pg-upmap-items "$PG" >/dev/null 2>&1 || fail "stray: the PG does not move back"
  start "$p"; start "$q"
  for _ in $(seq 20); do [[ $(state || true) != active* ]] && break; sleep 0.5; done
  [[ $(state) != active* ]] || fail "stray: the PG is active without osd.$third, so this shows nothing"
  start "$third"
  for _ in $(seq 10); do
    now=$(acting)
    [[ " $now " != *" $third "* ]] || fail "stray: osd.$third still serves the PG, so this shows nothing"
  done
  wait_clean "stray"
  [[ $now == *" "* ]] || fail "stray: the PG has only osd.$now"
  for _ in $(seq 60); do grep -q "pg $PG: our copy is removed" "build/osd$third.log" && break; sleep 1; done
  grep -q "pg $PG: our copy is removed" "build/osd$third.log" || fail "stray: osd.$third keeps its old copy"
  scrub "stray"
  py check old $n && py check kept 20 || fail "stray: objects"
  ok "$n objects only on osd.$third, which no longer serves the PG: recovered, then its copy went"
fi
if [[ $WHAT == all || $WHAT == damaged ]]; then
  fresh
  r() { timeout 60 podman exec -i nvosd-mon rados -p $POOL "$@"; }
  r put sound /etc/hostname && r put hurt /etc/hostname || fail "writes"
  stop "$A"
  build/nvosd/tools/store/nvosd-store "$D/osd/$A/block" setattr "${PG%%.*}" hurt @mtime damaged12 || fail "nvosd-store"
  start "$A"
  wait_clean "damaged"
  r get hurt - >/dev/null || fail "damaged: the data can no more be read"
  ! r put hurt /etc/passwd 2>/dev/null || fail "damaged: a write to it was taken"
  ! r rm hurt 2>/dev/null || fail "damaged: its removal was taken"
  r put sound /etc/passwd || fail "damaged: a write to another object"
  grep -q "no write to .*hurt.*damaged" "build/osd$A.log" || fail "damaged: osd.$A does not say why"
  c pg repair "$PG" >/dev/null 2>&1
  for _ in $(seq 60); do r put hurt /etc/passwd 2>/dev/null && break; sleep 1; done
  [[ $(r get hurt - | cksum) == $(podman exec nvosd-mon cat /etc/passwd | cksum) ]] || fail "damaged: not repaired"
  scrub "damaged"
  all_up "damaged"
  ok "a damaged version: refused, repaired, written again"
fi
if [[ $WHAT == all || $WHAT == several ]]; then
  PG_NUM=16
  fresh "${LONG[@]}"
  # Two keys whose PGs are on the same one of 8 cores (OsdShared::shard_of()).
  first=() keys='' pgs=()
  for i in $(seq 100); do
    pg=$(c osd map $POOL "k$i" -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pgid"])')
    core=$((0x${pg#*.} % 8))
    read -r k p <<<"${first[core]:-}" || true
    if [[ -z $k ]]; then first[core]="k$i $pg"; continue; fi
    [[ $p != "$pg" ]] && keys=$k,k$i pgs=("$p" "$pg") && break
  done
  [[ -n $keys ]] || fail "several: no two PGs of a core"
  py make lost 8000 "$keys" || fail "writes"
  stop "$A"; stop "$B"
  wait_active "osd.$X alone"
  py again lost 8000 "$keys" || fail "writes to osd.$X alone"
  stop "$X"
  start "$A"; start "$B"
  c osd lost "$X" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$X"
  py make kept 100 "$keys" || fail "writes without osd.$X"
  start "$X"
  wait_clean several
  for PG in "${pgs[@]}"; do
    grep -q "pg $PG: a PG log of .* in several transactions" "build/osd$X.log" || fail "several: osd.$X wrote no large log of $PG"
    scrub several
  done
  py check kept 100 "$keys" || fail "several: objects"
  py check lost 8000 "$keys" || fail "several: objects written by osd.$X alone"
  ok "2 x 4000 divergent objects in PGs of one core"
  PG_NUM=1
fi
if [[ $WHAT == all || $WHAT == killed ]]; then
  fresh
  stop "$X"
  py make killed 7000 || fail "writes"
  cp --sparse=always "$D/osd/$X/block" "$D/osd/$X/block.before"
  # Each start finds what the one before left, and is killed a little later. It takes
  # some tens of ms until the log is whole. Then the next start has none to write:
  # back to the store as it was, and sooner.
  cut=0 whole=0 ms=0 before=saved
  back() {
    cp --sparse=always "$D/osd/$X/block.before" "$D/osd/$X/block"
    before=saved whole=$((whole + 1)) ms=$((ms / 2))
  }
  for i in $(seq 40); do
    ((cut < 6)) || break
    launch "$X"
    logs_or_active "$X" killed
    if [[ $did == active ]]; then
      [[ $before == cut ]] || fail "killed: osd.$X, 7000 writes behind, is active and wrote no large PG log"
      # So the last kill came when the log was whole on the disk, but it had not said so.
      kill_it "$X"
      cut=$((cut - 1))
      back
      continue
    fi
    sleep "0.$(printf %03d $ms)"
    kill_it "$X"
    if grep -q 'transactions: done' "build/osd$X.log"; then back; continue; fi
    cut=$((cut + 1)) before=cut ms=$((ms + 5))
  done
  rm -f "$D/osd/$X/block.before"
  # (Of the last one it is not known if it was whole.)
  ((cut >= 6)) || fail "killed: only $cut of $i kills while it wrote a log, $whole when that was whole"
  start "$X"
  wait_clean killed
  scrub killed
  py check killed 7000 || fail "killed: objects"
  ok "SIGKILL while a log is written: $((cut - 1)) times or more; $whole times it was whole"
fi
if [[ $WHAT == all || $WHAT == strays ]]; then
  # Few others in the PG: backfill goes by ranges of 64 of the primary's objects,
  # and all of these are to be in one.
  # (And none is held for clients that are gone, or there is no backfill.)
  fresh --osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1 --resent-log-entries 0
  py make strays 9000 || fail "writes"
  stop "$X"
  py drop strays 9000 || fail "deletes"
  py make after 10 || fail "writes"
  start "$X"
  wait_clean strays
  grep -h "backfill done" build/osd*.log | grep -Eq ', (9[0-9]{3}|[0-9]{5,}) removed' || fail "strays: not removed by a backfill"
  scrub strays
  py check after 10 || fail "strays: objects"
  py gone strays 9000 || fail "strays: objects that are to be gone"
  ok "9000 objects that a backfill removes"
fi
core_pgs() {  # those of all pools on core $1 of osd.$X
  c pg dump pgs_brief -f json 2>/dev/null | python3 -I -c 'import json,sys
d = json.load(sys.stdin)
n = 0
for p in d["pg_stats"] if isinstance(d, dict) else d:
    pool, ps = p["pgid"].split(".")
    n += int(sys.argv[2]) in p["up"] and (int(ps, 16) ^ int(pool)) & 7 == int(sys.argv[1])
print(n)' "$1" "$X"
}
all_active() {  # all $2 PGs of pool $1. (`pg stat` leaves out those that the mgr has not heard of yet.)
  c pg dump pgs_brief -f json 2>/dev/null | python3 -I -c 'import json,sys
d = json.load(sys.stdin)
s = [p["state"] for p in (d["pg_stats"] if isinstance(d, dict) else d) if p["pgid"].startswith(sys.argv[1] + ".")]
sys.exit(len(s) != int(sys.argv[2]) or not all(x.startswith("active") for x in s))' "$1" "$2"
}
# osd.$X, behind by 7000 writes, comes back, and its core has no room for the log. What
# fills it is in a pool of one copy, in a PG that is on the same core of osd.$X. With "stop"
# it ends once osd.$X is stopped.
# FILL_PGS, FILL_MB: the fill pool's PGs, and what it puts on the core. CORE_PGS: the most PGs that
# the core may have then. AS_PRIMARY: it comes back as the primary, and two clients of the PG, one that
# writes and one that reads, go on until tick_end.
full_core() {
  local pool fill i pg up on n=${FILL_PGS:-128}
  fresh "${LONG[@]}"
  pool=${PG%%.*} FILL_KEY=
  # (By chance none of its PGs is on that core of osd.$X, with 64 of them in 4 of 100 runs: again,
  # with another id they are elsewhere. The same if the core then has more than CORE_PGS, those of
  # all pools: one with many is full earlier, with 14 at 69%, and what is to go in does not fit.)
  for _ in $(seq 10); do
    c osd pool create $FILL "$n" "$n" replicated nv --autoscale-mode=off >/dev/null 2>&1
    c osd pool set $FILL size 1 --yes-i-really-mean-it >/dev/null 2>&1 || fail "$1: a pool of one copy"
    c osd pool set $FILL min_size 1 >/dev/null 2>&1
    fill=$(c osd map $FILL x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pool_id"])')
    for i in $(seq 300); do
      read -r pg up <<<"$(c osd map $FILL "k$i" -f json | python3 -I -c 'import json,sys; m=json.load(sys.stdin); print(m["pgid"], *m["up"])')"
      # (OsdShared::shard_of(), of 8 cores.)
      if [[ $up == "$X" ]] && ((((0x${pg#*.} ^ fill) & 7) == (pool & 7))); then FILL_KEY=k$i; break; fi
    done
    within 60 "$1: the fill pool's PGs" all_active "$fill" "$n"
    on=$(core_pgs $((pool & 7)))
    [[ -z $FILL_KEY ]] || ((on > ${CORE_PGS:-11})) || break
    FILL_KEY=
    c osd pool rm $FILL $FILL --yes-i-really-really-mean-it >/dev/null 2>&1
  done
  [[ -n $FILL_KEY ]] || fail "$1: ten times no PG on the core, or too many: $on"
  filled "fill" || fail "$1: filling the core"
  # The client: 24 MiB, in two PGs on that core. All OSDs have them once it is ready.
  fill=$(c osd map nv3 x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pool_id"])')
  local keys=() pgs=" "
  for i in $(seq 300); do
    pg=$(c osd map nv3 "k$i" -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pgid"])')
    ((((0x${pg#*.} ^ fill) & 7) == (pool & 7))) && [[ $pgs != *" $pg "* ]] || continue
    keys+=("k$i") pgs+="$pg "
    ((${#keys[@]} < 2)) || break
  done
  ((${#keys[@]} == 2)) || fail "$1: no two PGs of nv3 on the core"
  coproc STREAM { timeout 900 podman exec -i nvosd-mon python3 -I /tmp/pg-log-check.py nv3 stream stream 24 "${keys[0]},${keys[1]}"; }
  exec {bin}>&"${STREAM[1]}" {bout}<&"${STREAM[0]}"
  stream=$STREAM_PID
  read -r -t 120 line <&$bout && [[ $line == ready ]] || fail "$1: the client beside it"
  stop "$X"
  [[ ${2:-} != stop ]] || return 0
  py make "$1" 7000 || fail "$1: writes"
  if [[ -n ${AS_PRIMARY:-} ]]; then
    rm -f build/tick.out  # of the run before
    exec {tin}> >(r=0; timeout 900 podman exec -i nvosd-mon python3 -I /tmp/pg-log-check.py $POOL tick tick 20 >build/tick.out 2>&1 || r=$?; echo "rc $r" >>build/tick.out)
    within 60 "$1: the PG's clients" grep -q ready build/tick.out
    affinity "$X"
    EXTRA+=("${STAYS[@]}")
  fi
  start "$X"
  within 60 "$1: osd.$X did not wait for room" said 'no room for a PG log'
  waits_since=$SECONDS
}
filled() { timeout 280 podman exec nvosd-mon python3 -I /tmp/pg-log-check.py $FILL "$1" data "${FILL_MB:-105}" "$FILL_KEY"; }
# No write of the client failed, however long it waited for the full flag to go.
stream_end() {
  echo >&$bin
  read -r -t 280 line <&$bout || fail "$1: the client beside it"
  wait $stream || fail "$1: the client beside it"
  exec {bin}>&- {bout}<&-
  echo "     beside it: $line"
}
# The PG's clients got no error, and what they wrote is there. The slowest write took $2 to $3
# seconds, and the slowest read.
tick_end() {
  local s took
  (trap '' PIPE; echo >&$tin) 2>/dev/null || true  # (they may have ended, with an error)
  exec {tin}>&-
  within 280 "$1: the PG's clients do not end" grep -q '^rc ' build/tick.out
  grep -q '^rc 0$' build/tick.out || fail "$1: the PG's clients: $(tail -3 build/tick.out)"
  took=$(grep -oE 'took [0-9]+' build/tick.out | cut -d' ' -f2)
  (($(wc -w <<<"$took") == 2)) || fail "$1: the PG's clients: $(tail -3 build/tick.out)"
  for s in $took; do
    ((s >= $2 && s <= $3)) || fail "$1: a client of the PG waited $s s, not $2 to $3: $(grep slowest build/tick.out)"
  done
  grep slowest build/tick.out | sed 's/^/     in the PG: /'
}
in_map() { c osd dump -f json 2>/dev/null | python3 -I -c 'import json,sys; o=[o for o in json.load(sys.stdin)["osds"] if o["osd"] == int(sys.argv[1])][0]; sys.exit(not o[sys.argv[2]])' "$X" "$1"; }
not_in_map() { local r=0; in_map "$1" || r=$?; ((r == 1)); }
active_now() { [[ $(state || true) == active* ]]; }
stopped() { ! alive "$X"; }
# Its PGs are still on the OSDs for a while. fresh() must not take them for copies that were
# there before, or it does not wait for the PG of its own pool: so count before.
rm_fill() { WAS=$(pgs_too_many); c osd pool rm $FILL $FILL --yes-i-really-really-mean-it >/dev/null 2>&1; }
# It waits for the 2 minutes, stops, and the PG goes on without it.
stops_full() {
  within 150 "$1: osd.$X did not stop" stopped
  local took=$((SECONDS - waits_since))
  ((took >= 100)) || fail "$1: osd.$X stopped after $took s: $(tail -3 "build/osd$X.log")"
  said 'still no room for its PG log' || fail "$1: osd.$X does not say why it stopped"
  within 10 "$1: osd.$X was not marked down" not_in_map up
  within 30 "$1: the PG does not go on without osd.$X" active_now
  py make beside 10 || fail "$1: writes without osd.$X"
}
# As start, but it need not come up.
start_down() {
  scripts/no-crash.sh --put-away "$X"; rm -f "build/osd$X.pid"
  scripts/test-cluster.sh nvosd-start "$X" "${FAST[@]}" "${EXTRA[@]}" "$@" >/dev/null 2>&1 &
  within 10 "osd.$X did not start" eval 'alive "$X" && said "store shard 7 mounted"'
}
stays_down() {
  start_down
  sleep 15
  alive "$X" || fail "$1: osd.$X stopped again: $(tail -3 "build/osd$X.log")"
  not_in_map up || fail "$1: osd.$X is up with a store as full"
  said 'stays down' || fail "$1: osd.$X does not say why it is down"
  active_now || fail "$1: the PG is not active"
}
if [[ $WHAT == all || $WHAT == full ]]; then
  full_core full
  within 20 "full: no OSD_FULL while it waits" eval 'c health detail 2>/dev/null | grep -q OSD_FULL'
  filled free || fail "full: deletes"
  within 90 "full: the log did not go in" said 'the PG log found its room'
  wait_clean full; scrub full
  py check full 7000 || fail "full: objects"
  stream_end full
  ok "a PG log waited for room, and deletes made it"
  rm_fill

  full_core gone
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1
  for o in "${OSDS[@]}"; do
    within 60 "gone: the PG is still on osd.$o" grep -q "pg $PG: our copy is removed" "build/osd$o.log"
  done
  sleep 3
  said 'the PG is removed: its log is not written' || fail "gone: osd.$X did not say so"
  all_up gone
  stream_end gone
  rm_fill
  ok "a pool removed while a PG log of it waited"

  full_core stopped
  stops_full stopped
  stays_down stopped
  rm_fill
  within 60 "stopped: osd.$X did not boot when there was room" in_map up
  wait_clean stopped; scrub stopped
  py check stopped 7000 || fail "stopped: objects"
  stream_end stopped
  ok "no room: osd.$X stopped after 2 minutes, stayed down, and is back since there is room"
fi
if [[ $WHAT == all || $WHAT == fullout ]]; then
  full_core out
  stops_full out
  kill_down() { kill -9 "$(cat "build/osd$X.pid")"; sleep 1; }
  stays_down out; kill_down
  # For one start only, with the note still there.
  start_down --boot-without-room
  within 60 "out: osd.$X did not boot with --boot-without-room" in_map up
  within 60 "out: its log does not wait again" said 'no room for a PG log'
  alive "$X" || fail "out: osd.$X stopped at once"
  kill_down
  c osd down "$X" >/dev/null 2>&1
  stays_down out
  c osd add-noin "$X" >/dev/null 2>&1; c osd out "$X" >/dev/null 2>&1
  c osd pool set $POOL size 2 >/dev/null 2>&1  # (two OSDs are left)
  within 60 "out: osd.$X did not boot" in_map up
  not_in_map in || fail "out: osd.$X is in again"
  # (There is room, or the PG went first.)
  within 120 "out: osd.$X has no room yet" said 'there is room again for\|needs no room any more'
  all_up out
  rm_fill
  c osd rm-noin "$X" >/dev/null 2>&1; c osd in "$X" >/dev/null 2>&1; c osd pool set $POOL size 3 >/dev/null 2>&1
  wait_clean out; scrub out
  py check out 7000 || fail "out: objects"
  stream_end out
  ok "no room: osd.$X, out and noin, gave up its PGs, and is back"
fi
if [[ $WHAT == all || $WHAT == fullprimary ]]; then
  AS_PRIMARY=1
  full_core fullprimary
  is_primary "$X" || fail "fullprimary: osd.$(primary_now) is the primary, not osd.$X"
  sleep 10
  ! active_now || fail "fullprimary: the PG is active without the log"
  filled free || fail "fullprimary: deletes"
  within 90 "fullprimary: the log did not go in" said 'the PG log found its room'
  is_primary "$X" || fail "fullprimary: osd.$X is no longer the primary"
  wait_clean fullprimary; scrub fullprimary
  py check fullprimary 7000 || fail "fullprimary: objects"
  tick_end fullprimary 10 100
  stream_end fullprimary
  ok "the primary's PG log waited for room, and deletes made it"
  rm_fill

  full_core pstopped
  is_primary "$X" || fail "pstopped: osd.$(primary_now) is the primary, not osd.$X"
  stops_full pstopped
  ! is_primary "$X" || fail "pstopped: osd.$X is still the primary"
  stays_down pstopped
  rm_fill
  within 60 "pstopped: osd.$X did not boot when there was room" in_map up
  wait_clean pstopped; scrub pstopped
  is_primary "$X" || fail "pstopped: osd.$X did not become the primary again"
  py check pstopped 7000 || fail "pstopped: objects"
  # What was written while osd.$X was down, and since: also now that it is the primary again.
  py check beside 10 || fail "pstopped: objects written while osd.$X was down"
  tick_end pstopped 100 160
  stream_end pstopped
  AS_PRIMARY=
  ok "no room for the primary's PG log: it stopped after 2 minutes, osd.$A or osd.$B went on, and it is back"
fi
if [[ $WHAT == all || $WHAT == small ]]; then
  # The fill first, while the core has few PGs: what clients leave free goes by their number.
  # With some 8 PGs the core of 189 MiB is full at about 83%, and the fill and the client beside it
  # bring it to 76%. A log takes three times its size while it is written: some 14 of them fit.
  # Then, while osd.$X is down, 160 PGs come, 20 on each core, with 140 entries each. (With them a
  # core is full at some 35%. The other two OSDs must stay below that: with 32 on each core it
  # would be less than 10%, and they would take no writes.) It misses all
  # the objects, so an entry takes up to 7 KiB (three times the name), and a log is just below
  # 1 MiB: the OSD writes it in one transaction. Those of its fullest core have to wait.
  # (With 10 PGs before that, all logs went in before the client's data was recovered: none waited.)
  FILL_PGS=64 FILL_MB=120 CORE_PGS=8
  full_core small stop
  c config set global mon_max_pg_per_osd 500 >/dev/null 2>&1
  c osd pool create $SMALL 160 160 replicated nv --autoscale-mode=off >/dev/null 2>&1
  c osd pool set $SMALL size 3 >/dev/null 2>&1; c osd pool set $SMALL min_size 1 >/dev/null 2>&1
  small=$(c osd map $SMALL x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pool_id"])')
  keys=() pgs=" "
  while read -r k pg; do  # a key for each of its PGs on that core
    ((((0x${pg#*.} ^ small) & 7) == (${PG%%.*} & 7))) && [[ $pgs != *" $pg "* ]] || continue
    keys+=("$k") pgs+="$pg "
  done < <(timeout 60 podman exec nvosd-mon python3 -I /tmp/pg-log-check.py $SMALL pgs k 2000)
  ((${#keys[@]} >= 18)) || fail "small: only ${#keys[@]} PGs on the core"
  IFS=, ; all_keys="${keys[*]}"; unset IFS
  each=140
  timeout 280 podman exec nvosd-mon python3 -I /tmp/pg-log-check.py $SMALL make small $((each * ${#keys[@]})) "$all_keys" || fail "small: writes"
  start "$X"
  # (Of 1 MiB and more it says MiB.)
  within 60 "small: no log below 1 MiB had to wait, so this shows nothing" said "pg $small\\.[0-9a-f]*: no room for a PG log of up to [0-9]* KiB"
  sleep 15
  all_up small
  waited=$(grep -o "pg $small\.[0-9a-f]*: no room for a PG log of up to [0-9]* [KM]iB" "build/osd$X.log")
  n=$(wc -l <<<"$waited")
  ! grep -q "pg $small\.[0-9a-f]*: a PG log of .*in several transactions" "build/osd$X.log" || fail "small: a log of 1 MiB or more"
  awk '$(NF) != "KiB" || $(NF-1) < 800 { bad = 1 } END { exit bad }' <<<"$waited" || fail "small: not just below 1 MiB: $waited"
  filled free || fail "small: deletes"
  logs_in() { (($(grep -c "pg $small\.[0-9a-f]*: the PG log found its room" "build/osd$X.log") >= $(grep -c "pg $small\.[0-9a-f]*: no room for a PG log" "build/osd$X.log"))); }
  within 60 "small: not all logs that waited are in" logs_in
  # What osd.$X misses, with names of 2 KiB, takes 6% of the core until it is recovered, and with
  # 28 PGs that is just too much: it stays full, and is not recovered. So the fill pool's PGs go.
  rm_fill
  for ((i = 0; i < 180; ++i)); do
    all_up small
    c pg ls-by-pool $SMALL -f json | python3 -I -c 'import json,sys; sys.exit(any(p["state"] != "active+clean" or len(p["acting"]) != 3 for p in json.load(sys.stdin)["pg_stats"]))' && break
    sleep 1
  done
  ((i < 180)) || fail "small: not clean in time"
  timeout 280 podman exec nvosd-mon python3 -I /tmp/pg-log-check.py $SMALL check small $((each * ${#keys[@]})) "$all_keys" || fail "small: objects"
  stream_end small
  ok "${#keys[@]} PG logs just below 1 MiB on a full core: $n waited, and all are in"
  WAS=$(pgs_too_many)
  c osd pool rm $SMALL $SMALL --yes-i-really-really-mean-it >/dev/null 2>&1
  unset FILL_PGS FILL_MB CORE_PGS
fi
if [[ -n $OLD && ( $WHAT == all || $WHAT == older ) ]]; then
  fresh "${LONG[@]}"
  py make older 7600 || fail "writes"
  stop "$A"; stop "$B"
  wait_active "osd.$X alone"
  py again older 7600 || fail "writes to osd.$X alone"
  stop "$X"
  cp --sparse=always "$D/osd/$X/block" "$D/osd/$X/block.before"
  start "$A"; start "$B"
  c osd lost "$X" --yes-i-really-mean-it >/dev/null 2>&1
  wait_active "without osd.$X"
  py make kept2 100 || fail "writes without osd.$X"
  # The removals take some tens of ms: look for them, later if the older build
  # finds the old log, sooner if all was done. (Each time from the store as it
  # was, or they would be done.)
  start_old() {
    export NVOSD_OSD=$OLD
    launch "$X"
    unset NVOSD_OSD
    local exe=
    for _ in $(seq 100); do
      exe=$(readlink "/proc/$(cat "build/osd$X.pid")/exe") || break
      [[ $exe == */nvosd-osd* ]] && break
      sleep 0.01
    done
    [[ $exe == "$(realpath "$OLD")" ]] || fail "older: '$exe' runs, not $OLD"
    wait "$starter" || true  # up, or stopped
  }
  hit= ms=150 step=80 tries=
  for i in $(seq 30); do
    launch "$X"
    logs_or_active "$X" older
    [[ $did == log ]] || fail "older: osd.$X is active and wrote no large PG log"
    sleep "0.$(printf %03d $ms)"
    kill_it "$X"
    tries+=" $ms"
    if grep -q 'transactions: done' "build/osd$X.log"; then
      ms=$((ms > step ? ms - step : 1))
    else
      start_old
      grep -q "incomplete PG info" "build/osd$X.log" && hit=$i && break
      ms=$((ms + step < 900 ? ms + step : 900))
      stop "$X" || true
    fi
    step=$((step > 16 ? step * 2 / 3 : 11))
    cp --sparse=always "$D/osd/$X/block.before" "$D/osd/$X/block"
  done
  [[ -n $hit ]] || fail "older: never killed during the removals (after ms:$tries)"
  for again in "" " again"; do
    [[ -z $again ]] || start_old
    for _ in $(seq 60); do alive "$X" || break; sleep 1; done
    cp "build/osd$X.log" "build/osd-older${again# }.log"
    ! alive "$X" || fail "older: the older build goes on$again without the PG"
    scripts/no-crash.sh --put-away "$X" 'store commit failed'  # (as it should: only here, and only this OSD)
  done
  start "$X"
  grep -q "half written when the OSD stopped" "build/osd$X.log" || fail "older: the list was not there any more"
  wait_clean older
  scrub older
  py check kept2 100 || fail "older: objects"
  py check older 7600 || fail "older: objects written by osd.$X alone"
  ok "an older build in between (try $hit); it stopped: $(grep -m1 'commit failed' build/osd-older.log | cut -c1-100)"
fi
echo "PG log check passed"
