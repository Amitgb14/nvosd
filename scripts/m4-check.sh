#!/usr/bin/env bash
# M4 live check: recovery, backfill and crashes on the test cluster's nvosd
# OSDs (the three in CRUSH class nvosd, or M4_OSDS="0 2 3"), on pool nvrec (created here; 8 PGs, size 3,
# min_size 1, so one OSD alone can serve it).
#
# Each round takes one OSD away, changes the data (writes, partial writes,
# appends, truncates, deletes, xattrs, omap, a pool snapshot), brings the
# OSD back while writes continue, waits for active+clean, then stops the
# other two and checks every object, xattr, omap value, snapshot read and
# the listing against the model (scripts/m4-data.py) from that OSD alone.
#   recovery  each OSD in turn: log-based recovery (it missed a few writes)
#   backfill  each OSD in turn: it missed more writes than the PG log keeps
#   crash     SIGKILL of an OSD during writes; then SIGKILL of a recovery
#             source while another OSD recovers from it
#   outage    SIGKILL of all OSDs at once during writes: they come up again
#             without help, and the writes go on; so does an OSD started
#             while noup was set
#   scrub     deep scrub finds damage made offline on replica copies (data,
#             xattr, omap, a deleted copy, bytes changed on the disk under
#             the store; nvosd-store), repair fixes it, a new deep scrub
#             finds nothing
#   thrash    random stops and SIGKILLs of one or two OSDs at a time during
#             writes (THRASH rounds, default 12); then every PG deep-scrubbed
#             with no errors and every OSD checked alone
# The OSDs run with a 20-entry PG log during the check (so backfill is
# reachable) and are restarted with their usual settings at the end.
#   scripts/m4-check.sh [recovery|backfill|crash|outage|scrub|thrash|all]   (default all)
set -euo pipefail
cd "$(dirname "$0")/.."
WHAT=${1:-all}
POOL=nvrec
BASE=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6)
SMALL=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
c() { timeout 120 podman exec nvosd-mon ceph "$@"; }
# The nvosd OSDs: M4_OSDS, else the cluster's CRUSH class nvosd (needs 3).
read -r -a OSDS <<<"${M4_OSDS:-$(c osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')}"
[[ ${#OSDS[@]} == 3 ]] || { echo "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none}); set M4_OSDS"; exit 1; }
A=${OSDS[0]} B=${OSDS[1]} C3=${OSDS[2]}
D() { timeout 1800 podman exec nvosd-mon python3 /tmp/m4-data.py $POOL /tmp/m4.json "$@"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; exit 1; }
stop() {  # a clean stop: the map must have it down once it is gone
  local dump
  scripts/test-cluster.sh nvosd-stop "$1" >/dev/null
  dump=$(c osd dump) || fail "ceph osd dump"
  ! grep -q "^osd\.$1 up " <<<"$dump" || fail "osd.$1 is still up after a clean stop"
}
kill9() {  # SIGKILL, and wait until it is gone
  local pid
  pid=$(cat "build/osd$1.pid")
  kill -9 "$pid" 2>/dev/null || return 0
  while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
}
start() {
  local id=$1
  shift
  scripts/test-cluster.sh nvosd-start "$id" "${BASE[@]}" "$@" >/dev/null || fail "osd.$id start"
}
start_small() { start "$1" "${SMALL[@]}"; }
wait_clean() {
  local s re='^([0-9]+) pgs: ([0-9]+) active\+clean;'
  for _ in $(seq "${1:-300}"); do
    s=$(c pg stat 2>/dev/null || true)
    [[ $s =~ $re && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0
    sleep 1
  done
  echo "not clean: $s"
  return 1
}
wait_pool_active() {
  for _ in $(seq 120); do
    c pg ls-by-pool $POOL 2>/dev/null |
      awk 'NR>1 && $1 ~ /^[0-9]+\./ && $0 !~ /active/ {bad=1} END {exit bad}' && return 0
    sleep 1
  done
  return 1
}
# Stop the others, check everything from osd.$1 alone, start them again.
verify_alone() {
  local v=$1 o
  for o in "${OSDS[@]}"; do [[ $o == "$v" ]] || stop "$o"; done
  wait_pool_active || fail "pool not active on osd.$v alone"
  D verify | sed "s/^/     osd.$v alone: /" || fail "data on osd.$v"
  for o in "${OSDS[@]}"; do [[ $o == "$v" ]] || start_small "$o"; done
  wait_clean || fail "not clean after verify on osd.$v"
}
# Take osd.$1 away, change data while it is away, bring it back while
# $3 more changes run, then check it alone. $5: "backfill" if backfill must
# have run (the primaries' logs say so; checked before verify_alone
# restarts them).
round() {
  local v=$1 n=$2 during=$3 snap=$4 want=${5:-} t0
  stop "$v"
  D mutate "$n" "$snap" >/dev/null || fail "writes while osd.$v down"
  t0=$(date +%s)
  start_small "$v"
  D mutate "$during" >/dev/null || fail "writes during recovery of osd.$v"
  wait_clean || fail "osd.$v did not recover"
  echo "     osd.$v back to clean in $(($(date +%s) - t0)) s"
  if [[ $want == backfill ]]; then
    local b
    b=$(cat build/osd*.log | grep -c "backfill done" || true)
    [[ $b -gt 0 ]] || fail "no backfill ran for osd.$v"
    echo "     $b PGs backfilled"
  fi
  verify_alone "$v"
}

T=build/nvosd/tools/store/nvosd-store
pool_id() { c osd pool ls detail | awk -v p="'$POOL'" '$3 == p {print $2}'; }
# Deep-scrub every PG of the pool (repair with $1=repair); wait for all.
scrub_pool() {
  local how=${1:-deep-scrub} pgs t0 n
  pgs=$(c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys; d=json.load(sys.stdin); d=d.get("pg_stats",d); print(" ".join(p["pgid"] for p in d))')
  t0=$(date -u +%Y-%m-%dT%H:%M:%S)
  for p in $pgs; do c pg "$how" "$p" >/dev/null 2>&1; done
  for _ in $(seq 300); do
    n=$(c pg ls-by-pool $POOL -f json | python3 -I -c '
import json,sys
d=json.load(sys.stdin); d=d.get("pg_stats",d)
print(sum(1 for p in d if p["last_deep_scrub_stamp"][:19] < sys.argv[1] or "scrubbing" in p["state"]))' "$t0")
    [[ $n == 0 ]] && return 0
    sleep 1
  done
  return 1
}
scrub_errors() {
  c pg ls-by-pool $POOL -f json | python3 -I -c '
import json,sys
d=json.load(sys.stdin); d=d.get("pg_stats",d)
print(sum(p["stat_sum"]["num_scrub_errors"] for p in d), sum(1 for p in d if "inconsistent" in p["state"]))'
}

podman cp scripts/m4-data.py nvosd-mon:/tmp/m4-data.py
# Fresh pool and model; OSDs with the small PG log.
c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
c osd pool create $POOL 8 8 replicated nv --autoscale-mode=off >/dev/null
c osd pool set $POOL size 3 >/dev/null
c osd pool set $POOL min_size 1 >/dev/null
for o in "${OSDS[@]}"; do stop "$o"; start_small "$o"; done
wait_clean || fail "cluster not clean at start"
podman exec nvosd-mon rm -f /tmp/m4.json
D seed 300 >/dev/null || fail seed
D verify >/dev/null || fail "seed verify"
ok "seeded 300 objects"

k=0
if [[ $WHAT == all || $WHAT == recovery ]]; then
  for v in "${OSDS[@]}"; do
    k=$((k + 1))
    round "$v" 60 60 "r$k"
    ok "log-based recovery of osd.$v"
  done
fi
if [[ $WHAT == all || $WHAT == backfill ]]; then
  for v in "${OSDS[@]}"; do
    k=$((k + 1))
    round "$v" 800 100 "r$k" backfill
    ok "backfill of osd.$v"
  done
fi
if [[ $WHAT == all || $WHAT == crash ]]; then
  # SIGKILL during writes: the writes go on with the other two.
  D mutate 400 >/dev/null &
  w=$!
  sleep 3
  kill9 "$B"
  wait $w || fail "writes across the SIGKILL of osd.$B"
  start_small "$B"
  wait_clean || fail "osd.$B did not recover after SIGKILL"
  verify_alone "$B"
  ok "SIGKILL of osd.$B during writes"
  # SIGKILL of a recovery source: osd.$C3 recovers, osd.$A dies on the way.
  stop "$C3"
  D mutate 800 crash >/dev/null || fail "writes while osd.$C3 down"
  start_small "$C3"
  sleep 1
  kill9 "$A"
  D mutate 100 >/dev/null || fail "writes after the SIGKILL of osd.$A"
  start_small "$A"
  wait_clean || fail "no recovery after SIGKILL of the source"
  verify_alone "$C3"
  verify_alone "$A"
  ok "SIGKILL of osd.$A while osd.$C3 recovers"
fi

if [[ $WHAT == all || $WHAT == outage ]]; then
  # Nobody is left to report the others: the map still has all of them up.
  for r in 1 2; do
    rm -f build/outage-over  # writes go on until all is over
    (while [[ ! -e build/outage-over ]]; do D mutate 300 >/dev/null || exit 1; done) &
    w=$!
    sleep 1.5
    mapfile -t pids < <(for o in "${OSDS[@]}"; do cat "build/osd$o.pid"; done)
    kill -9 "${pids[@]}"
    for p in "${pids[@]}"; do while kill -0 "$p" 2>/dev/null; do sleep 0.1; done; done
    # Round 2: one OSD comes back alone, and long before the others.
    for o in "${OSDS[@]}"; do start_small "$o"; [[ $r == 2 && $o == "$A" ]] && sleep 8; done
    for o in "${OSDS[@]}"; do
      for _ in $(seq 60); do grep -q "^osd.$o is up in epoch" "build/osd$o.log" && break; sleep 1; done
      grep -q "^osd.$o is up in epoch" "build/osd$o.log" || { kill "$w"; fail "osd.$o did not come up again"; }
    done
    sleep 2
    touch build/outage-over
    wait $w || fail "writes across the SIGKILL of all OSDs"
    wait_clean || fail "not clean after the SIGKILL of all OSDs"
    D verify >/dev/null || fail "data after the SIGKILL of all OSDs"
  done
  for v in "${OSDS[@]}"; do verify_alone "$v"; done
  ok "SIGKILL of all OSDs at once"
  # A boot that the monitors ignore (noup) is sent again.
  c osd set noup >/dev/null 2>&1
  stop "$B"
  start_small "$B" &  # (waits until it is up)
  w=$!
  sleep 8
  c osd dump | grep -q "^osd.$B down" || fail "osd.$B is up in spite of noup"
  c osd unset noup >/dev/null 2>&1
  wait $w || fail "osd.$B did not come up after noup"
  wait_clean || fail "not clean after noup"
  ok "a boot ignored for noup is sent again"
fi

if [[ $WHAT == all || $WHAT == scrub ]]; then
  scrub_pool || fail "deep scrub did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "deep scrub of good data: $e errors, $i inconsistent PGs"
  ok "deep scrub: no errors"
  # Damage copies on a replica of PG <pool>.0, offline.
  pg="$(pool_id).0"
  rep=$(c pg map "$pg" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\).*/\2/')
  stop "$rep"
  mapfile -t names < <("$T" "build/cluster/osd/$rep/block" list "$(pool_id)" |
    awk '$3 == "head" && $5 > 4096 {print $2}')
  victims=()
  for o in "${names[@]}"; do
    c osd map $POOL "$o" | grep -q "($pg)" && victims+=("$o")
    [[ ${#victims[@]} == 5 ]] && break
  done
  [[ ${#victims[@]} == 5 ]] || fail "not enough objects in $pg"
  "$T" "build/cluster/osd/$rep/block" corrupt "$(pool_id)" "${victims[0]}" >/dev/null
  "$T" "build/cluster/osd/$rep/block" setattr "$(pool_id)" "${victims[1]}" k0 tampered >/dev/null
  "$T" "build/cluster/osd/$rep/block" setomap "$(pool_id)" "${victims[2]}" m1 tampered >/dev/null
  "$T" "build/cluster/osd/$rep/block" rm "$(pool_id)" "${victims[3]}" >/dev/null
  "$T" "build/cluster/osd/$rep/block" rot "$(pool_id)" "${victims[4]}" >/dev/null
  start_small "$rep"
  wait_clean || fail "not clean after damaging osd.$rep"
  scrub_pool || fail "deep scrub did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 5 && $i == 1 ]] || fail "deep scrub found $e errors in $i PGs (want 5 in 1)"
  ok "deep scrub found the 5 damaged copies on osd.$rep"
  scrub_pool repair || fail "repair did not finish"
  scrub_pool || fail "deep scrub after repair did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "after repair: $e errors, $i inconsistent PGs"
  verify_alone "$rep"
  ok "repair"
fi
if [[ $WHAT == all || $WHAT == thrash ]]; then
  RANDOM=${SEED:-42}
  for r in $(seq "${THRASH:-12}"); do
    down=("${OSDS[RANDOM % 3]}")
    ((RANDOM % 3 == 0)) && { o=${OSDS[RANDOM % 3]}; [[ $o != "${down[0]}" ]] && down+=("$o"); }
    D mutate 120 >/dev/null &
    w=$!
    sleep $((RANDOM % 3 + 1))
    for o in "${down[@]}"; do
      if ((RANDOM % 2)); then kill9 "$o"; else stop "$o"; fi
    done
    sleep $((RANDOM % 4))
    wait $w || fail "writes in thrash round $r"
    D mutate 40 >/dev/null || fail "writes in thrash round $r"
    for o in "${down[@]}"; do start_small "$o"; done
    ((RANDOM % 2)) && { wait_clean || fail "not clean in thrash round $r"; }
    echo "     thrash round $r: osd.${down[*]} down"
  done
  wait_clean || fail "not clean after thrashing"
  D verify >/dev/null || fail "data after thrashing"
  scrub_pool || fail "deep scrub after thrashing"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "deep scrub after thrashing: $e errors"
  for v in "${OSDS[@]}"; do verify_alone "$v"; done
  ok "thrash: ${THRASH:-12} rounds, data and copies consistent"
fi

for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
wait_clean || fail "not clean at the end"
echo "M4 check passed"
