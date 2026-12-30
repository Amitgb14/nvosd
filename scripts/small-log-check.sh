#!/usr/bin/env bash
# An object that one OSD's log cannot take, on the test cluster's three nvosd
# OSDs: two with a large log and one, made again here, with the smallest. The
# object has a 20 MiB omap value, which only a build from before the limits
# (docs/DESIGN.md) takes, so these two run such a build for a while. Backfill,
# recovery (push and pull) and repair of the PG must go on with the other
# objects and come back to that one without a hurry; client ops on it are done
# or wait, and are answered after an interval change; no OSD stops. And the old
# build as the primary does not take the refusal for "stored". Five minutes.
#   scripts/small-log-check.sh OLD_NVOSD_OSD
# For a cluster of quickstart.sh --size 7 --cores 1: it deletes one OSD's store. (7 GiB,
# as the first write to the object after a snapshot needs 41 MiB at once on each OSD, for
# every one of the 33 PGs on its core: DESIGN, "Large writes". 24 GiB of disk in all.)
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
[[ -x ${1:-} ]] || { sed -n '2,13p' "$0"; exit 2; }
OLD=$(realpath "$1") NEW=$(realpath build/nvosd/tools/osd/nvosd-osd) STORE=build/nvosd/tools/store/nvosd-store
D=${NVOSD_CLUSTER:-build/cluster}
POOL=nvsmall
[[ -x $STORE ]] || { echo "$STORE missing: build it first"; exit 1; }
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
py() { timeout 150 podman exec nvosd-mon python3 -I /tmp/limits-check.py $POOL "$@"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
running=()
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; for i in "${!running[@]}"; do [[ ${running[i]} != "$1" ]] || unset "running[i]"; done; }
start() {
  # (The older build refuses the maps as this one stores them, and the format: that one last.)
  [[ $2 != "$OLD" ]] || for way in maps-to-old-form to-format-8; do
    "$STORE" "${NVOSD_CLUSTER:-build/cluster}/osd/$1/block" $way >/dev/null || fail "osd.$1: $way"
  done
  NVOSD_OSD=$2 scripts/test-cluster.sh nvosd-start "$1" "${@:3}" >/dev/null || fail "osd.$1 did not start"; running+=("$1")
}
all_up() { for o in "${running[@]}"; do kill -0 "$(cat "build/osd$o.pid")" 2>/dev/null || fail "$1: osd.$o stopped"; done; }
# Both with the large log, on build $1, with options.
bigs() { for o in $A $B; do stop $o; done; for o in $A $B; do start $o "$@"; done; }
# A PG log too short for an empty OSD, which is then backfilled.
SHORT=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
until_() {  # until_ SECONDS WHAT COMMAND...
  local n=$1 what=$2; shift 2
  for ((; n > 0; n--)); do "$@" && return 0; all_up "$what"; sleep 1; done
  fail "$what: not in time ($*)"
}
# pg_is PRIMARY PATTERN: the PG's primary and state. Only as reported since all
# three OSDs are up: the monitor still has the state from before a restart.
pg_is() {
  { c osd dump -f json; echo; c pg ls-by-pool $POOL -f json; } 2>/dev/null | python3 -I -c '
import json, re, sys
osds, pgs = [json.loads(x) for x in sys.stdin.read().split("\n") if x.strip()]
p = pgs["pg_stats"][0]
ups = [o["up_from"] for o in osds["osds"] if o["osd"] in p["acting"] and o["up"]]
sys.exit(not (len(ups) == 3 and int(p["reported_epoch"]) >= max(ups) and p["acting_primary"] == int(sys.argv[1]) and len(p["acting"]) == 3 and re.fullmatch(sys.argv[2], p["state"])))' "$1" "$2" 2>/dev/null
}
clean() { pg_is "$1" 'active\+clean'; }
log_has() { grep -q -- "$2" "build/osd$1.log"; }
affinity() { for o in $A $B $X; do c osd primary-affinity "$o" "$([[ $o == "$1" ]] && echo 1 || echo 0)" >/dev/null 2>&1; done; }
clean_up() { c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true; rm -f "$D"/osd/*/block.saved; }
trap clean_up EXIT
clean_up
running=("${OSDS[@]}")
c osd pool create $POOL 1 1 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1; c osd pool set $POOL min_size 1 >/dev/null 2>&1
read -r A B X <<<"$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(*json.load(sys.stdin)["up"])')"
PG=$(c osd map $POOL x -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["pgid"])')
affinity "$A"
podman cp scripts/limits-check.py nvosd-mon:/tmp/limits-check.py
empty_store() {  # empty_store CORES [GIB]: 1 for a large log, 8 for the smallest
  rm -f "$D/osd/$X/block"
  "$NEW" --osd-data "$D/osd/$X" --mkfs --size "${2:-2}" --cores "$1" >/dev/null || fail "mkfs"
}
empty_small_store() { empty_store 8; }
# The smallest log as well, but 640 MiB for each core: with the three PGs that one has on
# such a cluster, each may send 45 MiB at once. (mkfs takes all of it on the host; what is
# empty goes back at once.)
empty_small_log() {
  rm -f "$D/osd/$X/block"
  local free; free=$(df --output=avail -BG "$D/osd/$X" | tail -1 | tr -dc 0-9)
  ((free >= 13)) || fail "needs 13 GiB free under $D for osd.$X's store, have $free"
  empty_store 16 10
  fallocate --dig-holes "$D/osd/$X/block"
}
echo "     osd.$X gets the smallest log; osd.$A and osd.$B keep theirs"

# ---- backfill
stop "$X"; empty_small_store
bigs "$OLD" "${SHORT[@]}"
py fill || fail "small writes"  # 400 objects
py huge big || fail "the old build does not take the value"
start "$X" "$NEW"
until_ 60 "backfill by the old build" log_has "$X" "cannot store .*big"
sleep 3; all_up "backfill by the old build"
! clean "$A" || fail "the old build took the refusal for a copy"
ok "an old primary: osd.$X is not taken for complete, nobody stopped"
bigs "$NEW" "${SHORT[@]}"
# (It goes on from where the old build got to.)
until_ 60 "backfill" log_has "$A" "backfill of osd.$X stalled, [1-9][0-9]* objects pushed, 1 not"
t0=$SECONDS
ok "backfill: goes on past that object"
for o in f1 big new; do py op $o || fail "a write to $o during it"; done
until_ 60 "the next look" eval '(( $(grep -c "backfill of osd.$X stalled" build/osd$A.log) >= 2 ))'
(( SECONDS - t0 >= 25 )) || fail "looked again after $((SECONDS - t0)) s"
py small big || fail "removing the value"
until_ 60 "backfill without the value" clean "$A"
ok "backfill: writes to that object and to others are done; it ends once the value is gone"

# The same with a snapshot: a write to the object makes a clone of what osd.$X
# does not have. It copies the value, which counts twice: 41 MiB, more than a PG may
# send to a small store (DESIGN, "Large writes"). Here it is about the log, so osd.$X
# has the room. Then a store with a larger log for osd.$X.
stop "$X"; empty_small_log
bigs "$OLD" "${SHORT[@]}"; py huge big || fail "the value"
bigs "$NEW" "${SHORT[@]}"; start "$X" "$NEW"
until_ 60 "backfill again" log_has "$A" "backfill of osd.$X stalled, 401 objects pushed, 1 not"
ok "backfill from nothing: all the other objects are on osd.$X"
podman exec nvosd-mon rados -p $POOL mksnap s1 >/dev/null
for o in f1 big; do py op $o || fail "a write to $o with a clone"; done
sleep 2; all_up "writes that make clones"
stop "$X"; empty_store 1; start "$X" "$NEW"
until_ 60 "backfill to a larger store" clean "$A"
ok "backfill: writes that make clones are done; it ends with a larger log"
py small big || fail "removing the value"
podman exec nvosd-mon rados -p $POOL rmsnap s1 >/dev/null
until_ 60 "trimming the clone" eval '[[ $(podman exec nvosd-mon rados -p $POOL listsnaps big | grep -Ec "^[0-9]") == 0 ]]'
stop "$X"; empty_small_store; start "$X" "$NEW"
until_ 60 "backfill to the small store" clean "$A"

# ---- recovery
stop "$X"; bigs "$OLD"
py huge big || fail "the value"; py fill || fail "small writes"
bigs "$NEW"; start "$X" "$NEW"
until_ 60 "recovery" log_has "$A" "recovery stalled, 0 unfound, 1 not"
ok "recovery: only that object is left"
py op f1 || fail "a write to another object"
got=$(py op big) && fail "a write to an object that osd.$X misses was done"
[[ $got == 110 ]] || fail "a write to that object: $got, not a timeout"
py op big 100 & waiting=$!
sleep 2; stop "$X"  # an interval change
wait $waiting || fail "the write that waited was not done after the interval change"
ok "recovery: a write to it waits, and is done when osd.$X is gone"
affinity "$X"; start "$X" "$NEW"
until_ 90 "pull" log_has "$X" "recovery stalled, 0 unfound, 1 not"
py op f1 || fail "a write to another object, osd.$X as the primary"
all_up "pull"
ok "recovery: the same with osd.$X as the primary"

# ---- repair. The object is on A and B, and osd.$X does not know: it is
# backfilled while they are without it, then they get their stores back.
affinity "$A"; stop "$X"
until_ 60 "osd.$A alone with osd.$B" eval 'c pg ls-by-pool $POOL -f json 2>/dev/null | grep -q "\"state\":\"active+undersized+degraded\""'
stop "$A"; stop "$B"
pool=${PG%.*}
for o in $A $B; do
  cp --reflink=auto "$D/osd/$o/block" "$D/osd/$o/block.saved"
  "$STORE" "$D/osd/$o/block" rm "$pool" big >/dev/null || fail "nvosd-store rm"
done
empty_small_store
for o in $A $B $X; do start "$o" "$NEW"; done
until_ 90 "backfill for the repair" clean "$A"
for o in $A $B $X; do stop "$o"; done
for o in $A $B; do mv "$D/osd/$o/block.saved" "$D/osd/$o/block"; done
for o in $A $B $X; do start "$o" "$NEW"; done
until_ 60 "clean before the repair" clean "$A"
repair() {
  until_ 60 "repair by osd.$1" eval "c pg repair $PG >/dev/null 2>&1; sleep 2; log_has $1 'pg $PG deep-scrub (repair): .* 1 errors, 0 fixed'"
  py op f1 || fail "a write after the repair"; py op big || fail "a write to that object after the repair"
  all_up "repair by osd.$1"
}
repair "$A"
log_has "$A" "osd.$X cannot store" || fail "osd.$X was not asked"
ok "repair: ends with the error left, and writes go on"
echo "small-log-check: all passed"
