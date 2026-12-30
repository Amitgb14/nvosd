#!/usr/bin/env bash
# Do the statistics count what is stored? The objects, clones and bytes of `rados df`
# against `rados listsnaps` of each object, on a test cluster of three nvosd OSDs
# (quickstart.sh --size 3). About five minutes.
#   writes     snapshots, and objects that are written, cut, deleted, made again and
#              rolled back after them
#   recovery   an OSD is down during the like, and is recovered
#   primaries  each OSD in turn is down: another one's numbers are shown
#   backfill   the same with more writes than the PG logs hold
#   scrub      a deep scrub finds nothing to correct; and it counts the omap
#   trim       the snapshots go, one by one
#   upgrade    (only with OLD_NVOSD_OSD, a build that counts no clones) until a scrub
#              only what clients see is counted, whatever clones come and go; the scrub counts all
#   scripts/clone-stats-check.sh [OLD_NVOSD_OSD]
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
OLD=${1:-}
[[ -z $OLD || -x $OLD ]] || { sed -n '2,16p' "$0"; exit 2; }
POOL=clonestats
N=24  # objects
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 100 podman exec -i nvosd-mon rados -p $POOL "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
# (Short PG logs: for the backfill. So nothing is kept in them for clients that send again; older builds do not know
# that option, nor do it. No scrub but those asked for.)
start() {
  local short=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
  [[ ${NVOSD_OSD:-} ]] || short+=(--resent-log-entries 0)
  scripts/test-cluster.sh nvosd-start "$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 "${short[@]}" >/dev/null ||
    fail "osd.$1 did not start"
}
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
clean_up() {
  unset NVOSD_OSD
  for f in noscrub nodeep-scrub; do c osd unset $f; done
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it
  for o in "${OSDS[@]}"; do stop "$o"; scripts/test-cluster.sh nvosd-start "$o"; done
} >/dev/null 2>&1
trap clean_up EXIT
until_() {  # until_ SECONDS WHAT COMMAND...
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do ((SECONDS < end)) || fail "not in time: $what"; sleep 1; done
}
# pgs EXPRESSION: of p, the list of the pool's PGs.
pgs() { c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -I -c '
import json, sys
p = json.load(sys.stdin)["pg_stats"]
print(eval(sys.argv[1]))' "$1"; }
is_down() { c osd dump | grep -qE "^osd\.$1 +down"; }
is_clean() { [[ $(pgs "len(p) == $PGS and all(x['state'] == 'active+clean' for x in p)") == True ]]; }
wait_clean() { until_ 120 "$1: clean" is_clean; }
# What is stored: "objects clones bytes", by each object's snapshots. A deleted object with
# clones is an object, too. stored heads: only what clients see, as older builds count.
stored() {
  timeout 100 podman exec nvosd-mon sh -c "for i in \$(seq $N); do rados -p $POOL listsnaps o\$i --format json 2>/dev/null; echo; done" |
    python3 -I -c '
import json, sys
objects = clones = size = 0
only = sys.argv[1:] == ["heads"]
for line in sys.stdin:
    if not line.strip(): continue
    of = json.loads(line)["clones"]
    here = [x for x in of if x["id"] != "head" and not only]
    clones += len(here)
    objects += len([x for x in of if x["id"] == "head"]) if only else len(here) + 1
    size += sum(x["size"] - sum(o["length"] for o in x.get("overlaps", [])) for x in here)
    size += sum(x["size"] for x in of if x["id"] == "head")
print(objects, clones, size)' "$@"
}
told() { R df --format json | python3 -I -c '
import json, sys
p = [x for x in json.load(sys.stdin)["pools"] if x["name"] == sys.argv[1]][0]
print(p["num_objects"], p["num_object_clones"], sys.argv[2])' $POOL "$(pgs "sum(x['stat_sum']['num_bytes'] for x in p)")"; }
same() {  # same WHAT [heads]: the OSDs report every few seconds
  local want got end=$((SECONDS + 40))
  want=$(stored "${@:2}") || fail "$1: listsnaps"
  until got=$(told) && [[ $got == "$want" ]]; do
    ((SECONDS < end)) || fail "$1: objects, clones, bytes: stored $want, told $got"
    sleep 1
  done
  ok "$1: $want (objects, clones, bytes)"
}
SNAPS=()
snap() { R mksnap "s$1" >/dev/null && SNAPS+=("s$1"); }
change() {  # change SNAPSHOT: some of the objects, in every way there is
  timeout 100 podman exec nvosd-mon sh -c "set -e; cd /tmp; P='rados -p $POOL'
    head -c 20000 /dev/urandom >cs-large; head -c 5000 /dev/urandom >cs-small
    for i in \$(seq $N); do
      case \$(((i + ${1#s}) % 8)) in
        0) \$P put o\$i cs-large ;;
        1) \$P put o\$i cs-small --offset 3000 ;;
        2) \$P rm o\$i 2>/dev/null || true ;;
        3) \$P truncate o\$i 1000 2>/dev/null || true ;;
        4) \$P rm o\$i 2>/dev/null || true; \$P put o\$i cs-small ;;
        5) [ $1 = s0 ] || \$P rollback o\$i $1 >/dev/null ;;  # (s0: there is none yet)
        6) \$P append o\$i cs-small ;;
      esac
    done; rm -f cs-large cs-small" || fail "changes after $1"
}
more_than_the_logs() {
  R bench 60 write -b 4096 -t 32 --max-objects 1000 --no-cleanup --run-name more >/dev/null &&
    R cleanup --run-name more >/dev/null || fail "writes"
}
scrubbed_since() { [[ $(pgs "all(x['last_deep_scrub_stamp'][:19] > '$1' and 'scrubbing' not in x['state'] for x in p)") == True ]]; }
scrub() {
  local t pg
  t=$(podman exec nvosd-mon date +%FT%T); sleep 1
  for pg in $(pgs "' '.join(x['pgid'] for x in p)"); do c pg deep-scrub "$pg" >/dev/null 2>&1; done
  until_ 120 "deep scrubs" scrubbed_since "$t"
}
mismatches() { local o; for o in "${OSDS[@]}"; do cat "build/osd$o.log"; done | grep -cE "^pg $ID\..*stat mismatch" || true; }
make_pool() {
  PGS=8
  c osd pool create $POOL $PGS $PGS replicated nv --size=3 --autoscale-mode=off >/dev/null 2>&1 || fail "pool"
  c osd pool application enable $POOL test >/dev/null 2>&1
  ID=$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print([p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == sys.argv[1]][0])' $POOL)
  SNAPS=()
  wait_clean "the pool"
}

for f in noscrub nodeep-scrub; do c osd set $f >/dev/null 2>&1; done
for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
make_pool
same "nothing"
change s0
same "no snapshot"
for s in 1 2 3; do snap $s; change s$s; done
same "writes"

down=${OSDS[0]}
stop "$down"
until_ 40 "osd.$down down" is_down "$down"
snap 4; change s4
same "recovery: osd.$down is down"
start "$down"
wait_clean recovery
same "recovery"

for o in "${OSDS[@]}"; do
  stop "$o"
  until_ 40 "osd.$o down" is_down "$o"
  same "primaries: osd.$o is down"
  start "$o"
  wait_clean primaries
done

stop "$down"
until_ 40 "osd.$down down" is_down "$down"
snap 5; change s5
more_than_the_logs
start "$down"
wait_clean backfill
[[ $(grep -c "^pg $ID\..*backfill done" <(for o in "${OSDS[@]}"; do cat "build/osd$o.log"; done)) -gt 0 ]] || fail "backfill: there was none"
same "backfill"
stop "${OSDS[1]}"  # what the backfilled OSD counts, too
until_ 40 "osd.${OSDS[1]} down" is_down "${OSDS[1]}"
change s5
same "backfill, with another OSD down"
start "${OSDS[1]}"
wait_clean "backfill, another OSD"

R setomapval o1 a 12345; R setomapval o1 b ""; R setomapval o2 c 123
scrub
same "scrub"
(($(mismatches) == 0)) || fail "scrub: it had to correct the statistics"
omap() { [[ $(pgs "' '.join(str(sum(x['stat_sum'][n] for x in p)) for n in ('num_objects_omap', 'num_omap_keys', 'num_omap_bytes'))") == "$1" ]]; }
until_ 30 "scrub: the omap" omap "2 3 8"
ok "scrub: nothing to correct, and the omap: 2 objects, 3 keys, 8 bytes"

while ((${#SNAPS[@]})); do
  R rmsnap "${SNAPS[0]}" >/dev/null; SNAPS=("${SNAPS[@]:1}")
  until_ 60 "trim" eval '[[ $(pgs "sum(x[\"snaptrimq_len\"] for x in p) + sum(\"snaptrim\" in x[\"state\"] for x in p)") == 0 ]]'
  sleep 6
  same "trim, ${#SNAPS[@]} snapshots left"
done
[[ $(stored) =~ ^[0-9]+\ 0\  ]] || fail "trim: clones are left"
c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1

if [[ $OLD ]]; then
  export NVOSD_OSD=$OLD
  for o in "${OSDS[@]}"; do
    stop "$o"
    build/nvosd/tools/store/nvosd-store "build/cluster/osd/$o/block" maps-to-old-form >/dev/null 2>&1 || true
    build/nvosd/tools/store/nvosd-store "build/cluster/osd/$o/block" to-format-8 >/dev/null || fail "osd.$o: to-format-8"  # (last)
    start "$o"
  done
  make_pool
  change s0
  for s in 1 2; do snap $s; change s$s; done
  sleep 12
  read -r heads clones _ <<<"$(told)"
  [[ $clones == 0 ]] || fail "upgrade: the older build counts clones ($clones): not one from before"
  unset NVOSD_OSD
  for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
  wait_clean upgrade
  # Until a scrub it goes on counting what clients see: no new clone, and no trim of an old or a new one.
  snap 3; change s3
  sleep 12
  same "upgrade, new clones, no scrub yet" heads
  [[ $(stored) != "$(stored heads)" ]] || fail "upgrade: there are no clones"
  R rmsnap s1 >/dev/null; R rmsnap s3 >/dev/null
  until_ 60 "upgrade: trim" eval '[[ $(for i in $(seq $N); do R listsnaps o$i 2>/dev/null; done | awk "\$2 ~ /(^|,)[13](,|\$)/" | wc -l) == 0 ]]'
  sleep 12
  same "upgrade, trimmed, no scrub yet" heads
  scrub
  same "upgrade, scrubbed"
  (($(mismatches) > 0)) || fail "upgrade: the scrubs corrected nothing"
  ! c log last 200 | grep -q "stat mismatch" || fail "upgrade: an alarm in the cluster log"
  R rmsnap s2 >/dev/null
  until_ 60 "upgrade: the last clones" eval '[[ $(stored) =~ ^[0-9]+\ 0\  ]]'
  same "upgrade, trimmed"
fi
echo "PASS"
