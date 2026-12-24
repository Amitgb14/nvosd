#!/usr/bin/env bash
# Copies of a PG on OSDs that no longer serve it (src/osd/strays.h): they go once
# the PG is clean, and no copy goes that is needed. On a test cluster of three
# nvosd OSDs (quickstart.sh --size 3), with pools of one, two and three copies:
#   moved   an OSD goes out and comes in again; then all OSDs restart
#   away    an OSD is down while the PGs that it had get clean elsewhere, and comes
#           back out of use: it has the only copy of some, and old ones of others
#   again   an OSD goes out and in, again and again while its PGs still move: old
#           copies are in use again
#   killed  SIGKILL of all OSDs, ten times, while PGs move: four times by recovery,
#           then by backfill (the OSDs keep the options for short PG logs after)
# After each: the stores have the copies that the map wants, and no others, of
# every pool of the cluster, and every object can be read and is as written.
# About six minutes.
#   scripts/stray-check.sh [moved|away|again|killed|all]
set -euo pipefail
cd "$(dirname "$0")/.."
WHAT=${1:-all}
[[ $WHAT =~ ^(moved|away|again|killed|all)$ ]] || { sed -n '2,16p' "$0"; exit 2; }
D=${NVOSD_CLUSTER:-build/cluster}
T=$(mktemp -d)
FAST=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6)
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 100 podman exec nvosd-mon rados "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
drop_pools() { for s in 1 2 3; do c osd pool rm stray$s stray$s --yes-i-really-really-mean-it; done; }
clean_up() {
  for o in "${OSDS[@]}"; do c osd in "$o"; done
  drop_pools
  c config rm global mon_allow_pool_size_one
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
start() { scripts/test-cluster.sh nvosd-start "$1" "${FAST[@]}" >/dev/null || fail "osd.$1 did not start"; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
each() { local o p=(); for o in "${OSDS[@]}"; do "$1" "$o" & p+=($!); done; for o in "${p[@]}"; do wait "$o" || fail "$1"; done; }
# Until every PG (of pool $2) is clean, as reported on the map of now or a later one.
wait_clean() {
  local e s=
  e=$(c osd dump -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
  for _ in $(seq 100); do
    s=$(c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
e, pool = int(sys.argv[1]), sys.argv[2]
pgs = [p for p in json.load(sys.stdin)["pg_stats"] if not pool or p["pgid"].startswith(pool + ".")]
bad = [p["pgid"] + " " + p["state"] for p in pgs
       if p["state"] not in ("active+clean", "active+clean+remapped") or int(p["reported_epoch"]) < e]
print(bad[0] if bad else "clean" if pgs else "no PGs")' "$e" "${2:-}" || true)
    [[ $s == clean ]] && return
    sleep 1
  done
  fail "$1: not clean in time: $s"
}
# How many the OSDs have finished since they started.
backfills() { local o; for o in "${OSDS[@]}"; do cat "build/osd$o.log"; done | grep -c "backfill done" || true; }
# The copies in the stores against those of the map. Stops the OSDs, and starts them.
copies() {
  sleep 8  # a removal takes some time
  c pg dump pgs -f json 2>/dev/null >"$T/pgs"
  c osd pool ls detail -f json >"$T/pools"
  for o in "${OSDS[@]}"; do alive "$o" || fail "$1: osd.$o stopped"; done
  each stop
  for o in "${OSDS[@]}"; do
    build/nvosd/tools/store/nvosd-store "$D/osd/$o/block" list >"$T/list$o" || fail "$1: the store of osd.$o"
  done
  python3 -I - "$T" "${OSDS[@]}" <<'P' || fail "$1: copies"
import collections, json, sys
t, osds = sys.argv[1], [int(o) for o in sys.argv[2:]]
names = {p["pool_id"]: p["pool_name"] for p in json.load(open(t + "/pools"))}
want, has = collections.Counter(), collections.Counter()
for p in json.load(open(t + "/pgs"))["pg_stats"]:
    for o in set(p["up"]) | set(p["acting"]):
        want[int(p["pgid"].split(".")[0]), o] += 1
for o in osds:
    for l in open(f"{t}/list{o}"):
        if " <pgmeta> " in l:
            has[int(l.split()[0]), o] += 1
for pool in sorted(names):
    print(f"     {names[pool]}: PGs in the store/in the map:",
          ", ".join(f"osd.{o} {has[pool, o]}/{want[pool, o]}" for o in osds))
sys.exit(any(has[k] != want[k] for k in set(has) | set(want)))
P
  each start
  wait_clean "$1, started again"
}
readback() {
  local s n
  for s in 1 2 3; do
    R -p stray$s bench 90 seq -t 16 >"$T/seq" 2>&1 || { tail -3 "$T/seq"; fail "$1: reading stray$s"; }
    n=$(awk '/^Total reads made/ {print $4}' "$T/seq")
    [[ $n == "${WROTE[$s]}" ]] || fail "$1: read $n of ${WROTE[$s]} objects of stray$s"
  done
  echo "     read back: ${WROTE[1]}, ${WROTE[2]} and ${WROTE[3]} objects"
}
checked() { copies "$1"; readback "$1"; ok "$1"; }

drop_pools >/dev/null 2>&1 || true
c config set global mon_allow_pool_size_one true >/dev/null
declare -A WROTE
for s in 1 2 3; do
  c osd pool create stray$s 8 8 --autoscale-mode=off >/dev/null 2>&1 || fail "pool stray$s"
  c osd pool set stray$s size $s --yes-i-really-mean-it >/dev/null 2>&1 || fail "size of stray$s"
  c osd pool set stray$s min_size 1 >/dev/null 2>&1 || fail "min_size of stray$s"
  c osd pool application enable stray$s rados >/dev/null 2>&1
done
wait_clean "new pools"
for s in 1 2 3; do
  R -p stray$s bench 10 write -b 4096 -t 16 --max-objects 20000 --no-cleanup >"$T/write" 2>&1 || { tail -3 "$T/write"; fail "writes to stray$s"; }
  WROTE[$s]=$(awk '/^Total writes made/ {print $4}' "$T/write")
done
O=${OSDS[0]}

if [[ $WHAT == all || $WHAT == moved ]]; then
  c osd out "$O" 2>/dev/null; wait_clean "moved: out"
  c osd in "$O" 2>/dev/null; wait_clean "moved: in"
  checked "moved"  # (this restarts them all)
  checked "moved, and all restarted"
fi

if [[ $WHAT == all || $WHAT == away ]]; then
  stop "$O"
  c osd down "$O" 2>/dev/null; c osd out "$O" 2>/dev/null
  wait_clean "away: down" "$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print(*(p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == "stray2"))')"
  start "$O"
  wait_clean "away: back"
  checked "away"
  c osd in "$O" 2>/dev/null; wait_clean "away: in"
fi

if [[ $WHAT == all || $WHAT == again ]]; then
  for i in 1 2 3 4 5 6 7 8; do
    o=${OSDS[i % 3]}
    c osd out "$o" 2>/dev/null; sleep "$((RANDOM % 3)).$((RANDOM % 10))"
    c osd in "$o" 2>/dev/null; sleep "$((RANDOM % 2)).$((RANDOM % 10))"
  done
  wait_clean "again"
  checked "again"
fi

if [[ $WHAT == all || $WHAT == killed ]]; then
  before=0 after=0
  for i in 1 2 3 4 5 6 7 8 9 10; do
    if ((i == 5)); then
      # Until now a PG's log had all its objects: moves were recovery. With short
      # logs, which need writes to get so, they are backfills.
      for o in "${OSDS[@]}"; do c osd in "$o" 2>/dev/null; done
      wait_clean "killed, long logs"
      each stop
      FAST+=(--osd-min-pg-log-entries 100 --osd-max-pg-log-entries 100 --osd-pg-log-trim-min 10)
      each start
      wait_clean "killed, short logs"
      for s in 1 2 3; do R -p stray$s bench 3 write -b 4096 -t 16 --run-name short >/dev/null 2>&1 || fail "killed: writes"; done
    fi
    c osd in "${OSDS[(i + 2) % 3]}" 2>/dev/null; c osd out "${OSDS[i % 3]}" 2>/dev/null
    if ((i > 4 && i % 2 == 0)); then  # as soon as the first of the backfills is done
      n=$(backfills)
      for _ in $(seq 500); do (($(backfills) > n)) && break; sleep 0.02; done
    else
      sleep "$((RANDOM % 4)).$((RANDOM % 9 + 1))"
    fi
    for o in "${OSDS[@]}"; do kill -9 "$(cat "build/osd$o.pid")"; done
    for o in "${OSDS[@]}"; do while alive "$o"; do sleep 0.02; done; done
    before=$((before + $(backfills)))
    each start
    # Every other time the next move comes while they still peer.
    ((i % 2)) || { wait_clean "killed, round $i"; after=$((after + $(backfills))); }
  done
  for o in "${OSDS[@]}"; do c osd in "$o" 2>/dev/null; done
  wait_clean "killed"
  echo "     backfills done before a kill: $before; that a kill had left to do: $after"
  ((before > 0 && after > 0)) || fail "killed: no kill was in the middle of the backfills"
  checked "killed"
fi
echo "stray check passed"
