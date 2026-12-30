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
#   backfill  each OSD in turn: it missed more writes than the PG log keeps;
#             meanwhile objects are deleted, made again and changed in part
#             without a break, each up to a random moment (later changes would
#             hide what the backfill got wrong); then a deep scrub compares all
#             copies
#   limit     what the PGs hold for clients that may send writes again, as by default:
#             an OSD that missed more than the usual log, but no more than that, recovers
#             from the log; then one PG gets more writes than the OSD may hold, and is
#             backfilled
#   crash     SIGKILL of an OSD during writes; then SIGKILL of a recovery
#             source while another OSD recovers from it
#   outage    SIGKILL of all OSDs at once during writes: they come up again
#             without help, and the writes go on; so does an OSD started
#             while noup was set
#   scrub     deep scrub finds damage made offline on replica copies (data,
#             xattr, omap, a deleted copy, bytes changed on the disk under
#             the store; nvosd-store), repair fixes it, a new deep scrub
#             finds nothing; before that, writes and reads of one object without
#             a break while its PG is scrubbed again and again, also with interval
#             changes, keep their order
#   readerr   the primary's copies of a PG cannot be read (bit rot): log
#             recovery, backfill and repair use another replica's, and
#             nothing counts as recovered while there is no good copy
#   read      a client reads objects whose copy on the primary was damaged on the
#             disk, while the OSD was stopped or as it ran: it gets the right
#             data (in part, whole, many at once, by a class method, at a
#             snapshot), and the copy is repaired; an error if no copy is good
#             or there is no space, and the OSD goes on; also when the source of
#             a repair hangs, and then writes keep their order. Fills the OSDs, if they are small
#   absent    the OSD a primary recovers an object from does not have it: the
#             object is unfound while no other is there, and the cluster log
#             says so; then it comes from the other replica, and the OSD that
#             lacked it gets it too; the same
#             when that other one is no longer in the PG's acting set and comes
#             up later, and clients are waiting for the objects: their ops are
#             applied once each, in order
#   resend    writes that librados sends again after a reconnect, while a
#             replica is stalled, are applied once; and writes sent without a
#             break while that replica is marked down keep their order
#   thrash    random stops and SIGKILLs of one or two OSDs at a time during
#             writes (THRASH rounds, default 12); then every PG deep-scrubbed
#             with no errors and every OSD checked alone
#             While it runs, mon_osd_min_down_reporters is 1 for the monitors:
#             with two of three OSDs away, one is left to report a killed one,
#             and the default of 2 would leave it up in the map for ever. The
#             cluster's own setting is put back, also after a failure.
# The OSDs run with a 20-entry PG log during the check (so backfill is
# reachable; in `backfill` and `readerr` they also hold no more of it for clients
# that may send writes again) and are restarted with their usual settings at the end.
# M4_CUT=N: the OSDs cut the connections between them, at both ends, one in N
# times that they read or write one (nvosd-osd --inject-socket-failures), in
# whatever part runs: during peering, writes, recovery, backfill and scrub. 100
# is a cut every second or so. Default 0: never.
# M4_LONG=1: names of objects and xattrs as long as Ceph allows, and omap keys of
# 2.5 KB, alike but for their ends (#182).
#   scripts/m4-check.sh [recovery|backfill|limit|crash|outage|scrub|readerr|read|absent|resend|thrash|all]   (default all)
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
WHAT=${1:-all}
POOL=nvrec
BASE=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6)
SMALL=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
M4_CUT=${M4_CUT:-0} cuts=0
[[ $M4_CUT =~ ^[0-9]+$ ]] || { echo "M4_CUT must be a number"; exit 1; }
((10#$M4_CUT == 0)) || SMALL+=(--inject-socket-failures "$M4_CUT")
USUAL=("${SMALL[@]}")
count_cuts() {  # of osd.$1 since its start (which empties the log)
  local n
  n=$(grep -c "^cut the connection" "build/osd$1.log" 2>/dev/null || true)
  cuts=$((cuts + ${n:-0}))
}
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
  count_cuts "$1"
  dump=$(c osd dump) || fail "ceph osd dump"
  ! grep -q "^osd\.$1 up " <<<"$dump" || fail "osd.$1 is still up after a clean stop"
}
kill9() {  # SIGKILL, and wait until it is gone
  local pid
  pid=$(cat "build/osd$1.pid")
  kill -9 "$pid" 2>/dev/null || return 0
  while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
  count_cuts "$1"
}
start() {
  local id=$1
  shift
  scripts/test-cluster.sh nvosd-start "$id" "${BASE[@]}" "$@" >/dev/null || fail "osd.$id start"
}
# Nothing held for clients that are gone (--resent-log-entries), or usual: while a PG holds
# entries for them, an OSD that comes back recovers from the log, and needs no backfill.
hold() {
  local o
  SMALL=("${USUAL[@]}")
  [[ $1 == usual ]] || SMALL+=(--resent-log-entries 0)
  for o in "${OSDS[@]}"; do stop "$o"; start_small "$o"; done
  wait_clean || fail "not clean after a restart of all"
}
start_small() { local id=$1; shift; start "$id" "${SMALL[@]}" "$@"; }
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
# PGs backfilled, by the logs of the OSDs given (each log starts with its OSD).
backfills() {
  local o
  for o; do cat "build/osd$o.log"; done | grep -c "backfill done" || true
}
CHURN_SECS=2  # what the backfills of a round take, with the stalls
# Take osd.$1 away, change data while it is away, bring it back while
# more changes run ($3; or in a backfill round without a break until it is
# clean: churn), then check it alone. $5: "backfill" if backfill must
# have run (the primaries' logs say so; checked before verify_alone
# restarts them).
round() {
  local v=$1 n=$2 during=$3 snap=$4 want=${5:-} t0 o others=() old w e i pid t1
  for o in "${OSDS[@]}"; do [[ $o == "$v" ]] || others+=("$o"); done
  stop "$v"
  old=$(backfills "${others[@]}")  # of earlier rounds
  D mutate "$n" "$snap" >/dev/null || fail "writes while osd.$v down"
  t0=$(date +%s)
  if [[ $want == backfill ]]; then
    podman exec nvosd-mon rm -f /tmp/m4-churn.{ready,go,stop}
    churning=1
    trap put_back EXIT
    D churn /tmp/m4-churn $CHURN_SECS | sed 's/^/     meanwhile: /' &
    w=$!
    for _ in $(seq 60); do
      podman exec nvosd-mon test -e /tmp/m4-churn.ready && break
      sleep 1
    done
    podman exec nvosd-mon test -e /tmp/m4-churn.ready || fail "churn did not begin"
    start_small "$v"
    podman exec nvosd-mon touch /tmp/m4-churn.go
    t1=$(date +%s%N)
    # It stalls now and then: objects are made again while the primary waits
    # for its listing.
    pid=$(cat "build/osd$v.pid")
    for _ in $(seq 200); do
      stalled=$pid
      kill -STOP "$pid" || fail "osd.$v ended during its backfill"
      sleep 0.2
      kill -CONT "$pid"
      unset stalled
      sleep 0.1
      [[ $(backfills "${OSDS[@]}") -ge $((old + 8)) ]] && break
    done
    t1=$((($(date +%s%N) - t1) / 1000000))
    echo "     backfilled after $t1 ms"
    # (The last changes are spread over CHURN_SECS.)
    ((t1 >= CHURN_SECS * 500)) ||
      echo "     WARNING: over before half of the objects had their last change: lower CHURN_SECS"
    wait_clean || fail "osd.$v did not recover"
    podman exec nvosd-mon touch /tmp/m4-churn.stop
    unset churning
    wait $w || fail "writes during the backfill of osd.$v"
  else
    start_small "$v"
    D mutate "$during" >/dev/null || fail "writes during recovery of osd.$v"
  fi
  wait_clean || fail "osd.$v did not recover"
  echo "     osd.$v back to clean in $(($(date +%s) - t0)) s"
  if [[ $want == backfill ]]; then
    local b
    b=$(($(backfills "${OSDS[@]}") - old))
    [[ $b -gt 0 ]] || fail "no backfill ran for osd.$v"
    echo "     $b PGs backfilled"
    scrub_pool || fail "deep scrub after the backfill of osd.$v"
    read -r e i < <(scrub_errors)
    [[ $e == 0 && $i == 0 ]] || fail "copies differ after the backfill of osd.$v: $e errors, $i PGs"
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
# An operator hears of it: the cluster log has the object and the sum, health the PG.
told_of_damage() {  # PG ERRORS OSD OBJECT
  local log
  for _ in $(seq 30); do
    log=$(c log last 1000 error cluster)
    grep -qF "$1 deep-scrub $2 errors" <<<"$log" && grep -F "$1 shard osd.$3 " <<<"$log" | grep -qF ":$4:" &&
      c health detail | grep -qE "pg $1 is .*inconsistent" && return 0
    sleep 1
  done
  grep -F "$1 " <<<"$log" | tail -n 5
  c health detail | grep -F "$1" | head -n 5
  return 1
}
scrub_errors() {
  c pg ls-by-pool $POOL -f json | python3 -I -c '
import json,sys
d=json.load(sys.stdin); d=d.get("pg_stats",d)
print(sum(p["stat_sum"]["num_scrub_errors"] for p in d), sum(1 for p in d if "inconsistent" in p["state"]))'
}

# mon_osd_min_down_reporters=1 for the thrash, unless it is that already.
REPORTERS=mon_osd_min_down_reporters
one_reporter() {
  local now
  now=$(c config get mon.a $REPORTERS) || fail "cannot read $REPORTERS"
  ((now > 1)) || return 0
  own_reporters=$(c config dump -f json | python3 -I -c '
import json, sys
print(*[o["value"] for o in json.load(sys.stdin)
        if (o["section"], o["name"], o.get("mask", "")) == ("mon", sys.argv[1], "")])' $REPORTERS) ||
    fail "cannot read the cluster's configuration"
  trap put_back EXIT
  c config set mon $REPORTERS 1 || fail "cannot set $REPORTERS"
  now=$(c config get mon.a $REPORTERS) || fail "cannot read $REPORTERS"
  ((now <= 1)) || fail "$REPORTERS is $now for mon.a in spite of 1 for all monitors: thrash needs 1"
}
put_reporters_back() {
  [[ -v own_reporters ]] || return 0
  if [[ $own_reporters ]]; then c config set mon $REPORTERS "$own_reporters"; else c config rm mon $REPORTERS; fi || {
    echo "could not put $REPORTERS back (it was ${own_reporters:-not set} for mon)" >&2
    return 1  # and it is tried again at the exit
  }
  unset own_reporters
}

# What the cluster had before: at the end of a check, or the script's.
put_back() {
  [[ ! -v stalled ]] || kill -CONT "$stalled" 2>/dev/null || true  # (else it does not even end)
  [[ ! -v churning ]] || podman exec nvosd-mon touch /tmp/m4-churn.stop 2>/dev/null || true
  put_ratios_back || true
  put_reporters_back
}
# The full ratios, raised to fill the OSDs. $FILLED, the pool that filled them,
# goes first: with the usual ratios a full cluster takes no writes.
raise_ratios() {
  own_ratios=$(c osd dump -f json | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
print(*[round(d[k], 6) for k in ("nearfull_ratio", "backfillfull_ratio", "full_ratio")])') || fail "cannot read the full ratios"
  FILLED=$POOL
  trap put_back EXIT
  { c osd set-full-ratio 0.996 && c osd set-backfillfull-ratio 0.995 && c osd set-nearfull-ratio 0.994; } >/dev/null 2>&1 ||
    fail "cannot set the full ratios"
}
put_ratios_back() {
  [[ -v own_ratios ]] || return 0
  local near backfill full
  read -r near backfill full <<<"$own_ratios"
  c osd pool rm "$FILLED" "$FILLED" --yes-i-really-really-mean-it >/dev/null 2>&1 &&
    c osd set-nearfull-ratio "$near" >/dev/null 2>&1 && c osd set-backfillfull-ratio "$backfill" >/dev/null 2>&1 &&
    c osd set-full-ratio "$full" >/dev/null 2>&1 || {
    echo "could not remove the pool $FILLED and put the full ratios back (they were $own_ratios)" >&2
    return 1
  }
  unset own_ratios
}

# Until osd.$1 serves PG $pg with osd.$2 (or alone; as it says itself: the
# states of before are still shown for a while).
wait_serving() {
  for _ in $(seq 60); do
    c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -c '
import json, sys
pg, want = sys.argv[1], [int(x) for x in sys.argv[2:]]
for p in json.load(sys.stdin)["pg_stats"]:
    if p["pgid"] == pg: sys.exit(not (p["acting"] == want and "active" in p["state"]))
sys.exit(1)' "$pg" "$@" && return 0
    sleep 1
  done
  return 1
}
# Those of the object names on stdin that are in PG $pg.
in_pg() {
  podman exec -i nvosd-mon python3 -c '
import atexit, json, sys, rados
io = rados.Rados(conffile="/etc/ceph/ceph.conf"); atexit.register(io.shutdown); io.connect()
for n in sys.stdin.read().split():
    r, out, _ = io.mon_command(json.dumps({"prefix": "osd map", "pool": sys.argv[1], "object": n, "format": "json"}), b"")
    if json.loads(out)["pgid"] == sys.argv[2]: print(n)' $POOL "$pg"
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
D seed 300 ${M4_LONG:+long} >/dev/null || fail seed
D verify >/dev/null || fail "seed verify"
ok "seeded 300 objects${M4_LONG:+ with long names and keys}"

k=0
if [[ $WHAT == all || $WHAT == recovery ]]; then
  for v in "${OSDS[@]}"; do
    k=$((k + 1))
    round "$v" 60 60 "r$k"
    ok "log-based recovery of osd.$v"
  done
fi
if [[ $WHAT == all || $WHAT == backfill ]]; then
  hold nothing
  for v in "${OSDS[@]}"; do
    k=$((k + 1))
    round "$v" 800 - "r$k" backfill
    ok "backfill of osd.$v"
  done
  hold usual
fi
if [[ $WHAT == all || $WHAT == limit ]]; then
  pg="$(pool_id).0"
  read -r prim r1 r2 < <(c pg map "$pg" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\),\([0-9]*\)\].*/\1 \2 \3/')
  stop "$r1"
  old=$(backfills "$prim" "$r2")
  D mutate 600 >/dev/null || fail "writes while osd.$r1 down"
  start_small "$r1"
  wait_clean || fail "osd.$r1 did not recover"
  [[ $(backfills "${OSDS[@]}") == "$old" ]] || fail "a backfill ran, though the log was held"
  ok "osd.$r1 recovers from a log that is held"
  stop "$r1"
  read -r -a names < <(podman exec nvosd-mon python3 -I -c '
import json; print(*sorted(json.load(open("/tmp/m4.json"))["objs"]))' | tr ' ' '\n' | in_pg | tr '\n' ' ') || true
  [[ ${#names[@]} -gt 0 ]] || fail "no objects in $pg"
  # (Held are 40000 at most, or by the room in the stores less.)
  D flood 45000 "${names[@]}" || fail "many writes while osd.$r1 down"
  grep -E "^pg $pg: trims log entries .*(the OSD holds too many|store( here)? is short of room)" "build/osd$prim.log" | sed 's/^/     /' | grep . || fail "osd.$prim did not reach its limit"
  start_small "$r1"
  wait_clean || fail "osd.$r1 did not recover"
  grep -h "^pg $pg: backfill done" "build/osd$prim.log" | sed 's/^/     /' | grep . || fail "no backfill of $pg ran"
  scrub_pool || fail "deep scrub after the backfill of $pg"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "copies differ after the backfill of $pg: $e errors, $i PGs"
  for v in "${OSDS[@]}"; do verify_alone "$v"; done
  ok "backfill of a PG with more writes than an OSD holds"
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
  # Writes to one object without a break, and reads of its size, while its PG
  # is scrubbed as often as it can be. Then the same with interval changes.
  podman cp scripts/m4-resend.py nvosd-mon:/tmp/m4-resend.py
  for how in alone interval; do
    o="scrub-$how"
    read -r pg prim rep < <(c osd map $POOL "$o" | sed 's/.*(\([0-9]*\.[0-9a-f]*\)) -> .*acting (\[\([0-9]*\),\([0-9]*\).*/\1 \2 \3/')
    podman exec nvosd-mon sh -c "printf 'start;' | rados -p $POOL put $o -" || fail "write of $o"
    scrubs() { grep -cE "^pg $pg (deep-)?scrub.*: [0-9]+ objects" "build/osd$prim.log" || true; }
    n=$(scrubs)
    timeout 100 podman exec nvosd-mon python3 /tmp/m4-resend.py $POOL "$o" scrub &
    w=$!
    for ((i = 1; ; i++)); do
      kill -0 $w 2>/dev/null || break
      c pg $( ((i % 3)) && echo deep-scrub || echo repair) "$pg" >/dev/null 2>&1 || true
      [[ $how == interval ]] && ((i % 6 == 0)) && { c osd down "$rep" >/dev/null 2>&1 || true; }
      sleep 0.3
    done
    wait $w || fail "writes during scrubs ($how)"
    n=$(($(scrubs) - n))
    # One will do: it held up the writes to its chunk, thousands of them, and
    # let them go, and one that lost its order then shows in the object. More
    # end where writes are quick (9 to 13); where they are slow, each scrub
    # waits longer for those under way, and most are cancelled by an interval
    # change, after they have held writes too.
    [[ $n -ge 1 ]] || fail "no scrub of $pg ended during the writes"
    wait_clean 60 || fail "not clean after the writes during scrubs"
    ok "writes and reads during $n scrubs ($how): in order"
    podman exec nvosd-mon rados -p $POOL rm "$o"
  done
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
  told_of_damage "$pg" 5 "$rep" "${victims[4]}" || fail "the damage is not in the cluster log, or not in health"
  ok "the cluster log and health detail tell of it"
  scrub_pool repair || fail "repair did not finish"
  scrub_pool || fail "deep scrub after repair did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "after repair: $e errors, $i inconsistent PGs"
  verify_alone "$rep"
  ok "repair"
fi
if [[ $WHAT == all || $WHAT == readerr ]]; then
  hold nothing
  pg="$(pool_id).0"
  read -r prim r1 r2 < <(c pg map "$pg" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\),\([0-9]*\)\].*/\1 \2 \3/')
  # Rot the data of every head of the PG that has some on osd.$1 (stopped).
  rot_pg() {
    local o n=0 img="build/cluster/osd/$1/block"
    while read -r o; do
      "$T" "$img" rot "$(pool_id)" "$o" >/dev/null && n=$((n + 1))
    done < <("$T" "$img" list "$(pool_id)" | awk '$3 == "head" && $5 > 0 {print $2}' | in_pg)
    [[ $n -gt 0 ]] || fail "no objects to damage in $pg"
    echo "     $n objects of $pg damaged on osd.$1"
  }
  restored() { cat build/osd"$prim".log | grep -c ": restored " || true; }
  # The primary's copies are bad while a replica needs them: they come from
  # the other replica, and the damage goes nowhere.
  for how in recovery backfill; do
    stop "$r1"
    n=100; [[ $how == backfill ]] && n=800
    D mutate $n >/dev/null || fail "writes while osd.$r1 down"
    stop "$prim"
    rot_pg "$prim"
    start_small "$prim"
    wait_serving "$prim" "$r2" || fail "osd.$prim does not serve $pg"
    start_small "$r1"
    wait_clean || fail "$how of osd.$r1 from a damaged primary"
    [[ $(restored) -gt 0 ]] || fail "$how: osd.$prim restored nothing"
    if [[ $how == backfill ]]; then
      grep -q "backfill done" build/osd"$prim".log || fail "no backfill ran for osd.$r1"
    fi
    # Not every damaged object was needed: repair the rest, then look at all.
    scrub_pool repair || fail "repair did not finish"
    scrub_pool || fail "deep scrub after repair did not finish"
    read -r e i < <(scrub_errors)
    [[ $e == 0 && $i == 0 ]] || fail "$how: $e errors, $i inconsistent PGs after repair"
    verify_alone "$r1"
    verify_alone "$prim"
    ok "$how of osd.$r1 while osd.$prim cannot read its copies"
  done
  # Repair alone: the replicas' copies stay, the primary's come back.
  stop "$prim"
  rot_pg "$prim"
  start_small "$prim"
  wait_clean || fail "not clean after damaging osd.$prim"
  scrub_pool repair || fail "repair did not finish"
  scrub_pool || fail "deep scrub after repair did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "after repair: $e errors, $i inconsistent PGs"
  for v in "$prim" "$r1" "$r2"; do verify_alone "$v"; done
  ok "repair of a primary that cannot read its copies"
  # No good copy in reach: osd.$r1 must not count as recovered, and all is
  # well once osd.$r2 is back.
  stop "$r1"
  D mutate 100 >/dev/null || fail "writes while osd.$r1 down"
  stop "$prim"
  rot_pg "$prim"
  start_small "$prim"
  wait_serving "$prim" "$r2" || fail "osd.$prim does not serve $pg"
  stop "$r2"
  start_small "$r1"
  wait_serving "$prim" "$r1" || fail "osd.$prim does not serve $pg with osd.$r1"
  for _ in $(seq 30); do
    grep -q "$pg.*recovery stalled" build/osd"$prim".log && break
    sleep 1
  done
  sleep 6  # the next stats
  c pg ls-by-pool $POOL | awk -v p="$pg" '$1 == p' | grep -q degraded || fail "$pg lost its missing objects"
  grep -q "$pg.*recovery stalled" build/osd"$prim".log || fail "recovery of $pg did not stall"
  # Recovery tries again, but does not fill the log with the same errors.
  told() { grep -c "cannot read" build/osd"$prim".log || true; }
  stalls() { grep -c "$pg.*recovery stalled.*looking again" build/osd"$prim".log || true; }
  n=$(told) b=$(stalls)
  for _ in $(seq 45); do
    [[ $(stalls) -gt $b ]] && break
    sleep 1
  done
  [[ $(stalls) -gt $b ]] || fail "recovery of $pg does not try again"
  [[ $n -gt 0 && $(told) == "$n" ]] || fail "osd.$prim logged $n read errors, and $(told) after another try"
  start_small "$r2"
  wait_clean || fail "no recovery once osd.$r2 is back"
  scrub_pool repair || fail "repair did not finish"
  for v in "$r1" "$prim"; do verify_alone "$v"; done
  ok "no copy counts as recovered while none can be read"
  hold usual
fi

if [[ $WHAT == all || $WHAT == read ]]; then
  main=$POOL POOL=nvread  # one PG: one primary for all
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  c osd pool create $POOL 1 1 replicated nv --autoscale-mode=off >/dev/null
  c osd pool set $POOL size 3 >/dev/null
  c osd pool set $POOL min_size 1 >/dev/null
  wait_clean || fail "$POOL not clean"
  podman cp scripts/m4-read.py nvosd-mon:/tmp/m4-read.py
  RD() { timeout 300 podman exec nvosd-mon python3 /tmp/m4-read.py $POOL "$@"; }
  RD write >build/m4-read.objects || fail "writes to $POOL"
  prim=$(c pg map "$(pool_id).0" | sed 's/.*acting \[\([0-9]*\).*/\1/')
  others=()  # in the order in which a repair asks them
  for o in $(printf '%s\n' "${OSDS[@]}" | sort -n); do [[ $o == "$prim" ]] || others+=("$o"); done
  img="build/cluster/osd/$prim/block"
  # Where byte 50000 of object $2 (at snapshot $3) is in the image $1.
  place() { "$T" "$1" where "$(pool_id)" "$2" "$3" 50000 || fail "no place for $2 in $1"; }
  damage() { printf 'nvosd-bit-rot!!!' | dd of="$1" bs=1 seek="$2" conv=notrunc,fsync status=none; }
  tells() { grep -q "$1" "build/osd$prim.log" || fail "osd.$prim does not say: $1"; }
  running=()
  for o in "${OSDS[@]}"; do
    stop "$o"
    if [[ $o == "$prim" ]]; then
      while read -r group name snap; do
        at=$(place "$img" "$name" "$snap")
        if [[ $group == running ]]; then running+=("$at"); else damage "$img" "$at"; fi
      done <build/m4-read.objects
    else
      at=$(place "build/cluster/osd/$o/block" none head)
      damage "build/cluster/osd/$o/block" "$at"
      # As if they had missed a write: no copies of the primary's.
      "$T" "build/cluster/osd/$o/block" setversion "$(pool_id)" allold 99999 >/dev/null
      [[ $o != "${others[0]}" ]] || "$T" "build/cluster/osd/$o/block" setversion "$(pool_id)" oneold 99999 >/dev/null
    fi
    start_small "$o"
    wait_clean || fail "not clean after osd.$o was back"
  done
  rm -f build/m4-read.objects
  RD check stopped || fail "reads of copies damaged while osd.$prim was stopped"
  ok "reads of copies damaged while osd.$prim was stopped"
  for at in "${running[@]}"; do damage "$img" "$at"; done
  RD check running || fail "reads of copies damaged while osd.$prim ran"
  ok "reads of copies damaged while osd.$prim ran"
  n=$(grep -c ": restored " "build/osd$prim.log" || true)
  # (One or more for each object.)
  [[ $n -ge $((2 * ${#running[@]})) ]] || fail "osd.$prim restored $n objects (want $((2 * ${#running[@]})) or more)"
  RD eio none || fail "an object without a good copy"
  RD again none || fail "an object without a good copy, written again"
  ok "an error for an object without a good copy"
  RD good oneold || fail "an object of which one replica has another version"
  tells "restored .*:oneold:head from osd.${others[1]}"
  RD eio allold || fail "an object of which the replicas have another version"
  tells "osd.${others[1]} has another version of .*:allold:head"
  for o in oneold allold; do RD again $o || fail "$o written again"; done
  ok "copies at another version are not taken"
  # The source of the repair hangs, until the map has it down: the read is
  # answered in the next interval, from the other one.
  pid=$(cat "build/osd${others[0]}.pid")
  # So is a write that reads, before the later ones on its object.
  kill -STOP "$pid"
  RD order order &
  w=$!
  RD good interval || { kill -CONT "$pid"; fail "a read whose repair the interval change cancelled"; }
  wait $w || { kill -CONT "$pid"; fail "writes behind one whose repair the interval change cancelled"; }
  c osd dump | grep -q "^osd.${others[0]} down" || { kill -CONT "$pid"; fail "osd.${others[0]} was not marked down"; }
  kill -CONT "$pid"
  tells "restored .*:interval:head from osd.${others[1]}"
  wait_clean || fail "not clean after osd.${others[0]} hung"
  ok "an interval change during a repair"
  n=$(grep -c ": restored " "build/osd$prim.log" || true)
  for _ in $(seq 20); do  # the next stats
    told=$(c pg dump osds -f json 2>/dev/null | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
print(sum(o["num_shards_repaired"] for o in d.get("osd_stats", d)))')
    [[ $told -ge $n ]] && break
    sleep 1
  done
  [[ $told -ge $n ]] || fail "$told repairs in the OSDs' stats (want $n)"
  ok "$n copies restored, and counted in the OSDs' stats"
  # No repair on a store that is too full by osd_failsafe_full_ratio.
  stop "$prim"
  start_small "$prim" --osd-failsafe-full-ratio 0.0001
  wait_clean || fail "not clean"
  RD eio failsafe || fail "a read past the failsafe ratio"
  tells "cannot read .*:failsafe:head for a client: the OSD is too full"
  # Nor one for which there is no space: the OSD goes on, without it.
  total=$(c pg dump osds -f json 2>/dev/null | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
print(max(o["statfs"]["total"] for o in d.get("osd_stats", d)))')
  stop "$prim"
  start_small "$prim" --osd-failsafe-full-ratio 0.998
  wait_clean || fail "not clean"
  RD good failsafe || fail "a read back under the failsafe ratio"
  ok "no repair past the failsafe ratio"
  if ((total > 4 << 30)); then
    echo "     skipped: a repair without space (stores over 4 GiB take long to fill)"
  else
    raise_ratios
    pid=$(cat "build/osd$prim.pid")
    RD fill | sed 's/^/     filled: /' || fail "cannot fill the OSDs"
    # A repair leaves free what a client's write does: there are less than 4 MiB for it.
    # (If it is this OSD that refuses. The others have the usual failsafe ratio, and stop
    # earlier with more than 2.5 GiB for each core and fewer than 11 PGs on it; it could
    # have the 64 MiB then, and this step fails. Not with quickstart's 32 PGs.)
    c osd df | sed -n "s/^ *$prim /     osd.$prim: /p"
    RD eio large || fail "a read of 64 MiB that there is no space to write again"
    kill -0 "$pid" 2>/dev/null || fail "osd.$prim ended"
    tells "cannot read .*:large:head for a client: no space to write it again"
    RD drain || fail "drain"
    sleep 3
    RD good large || fail "a read once there is space again"
    kill -0 "$pid" 2>/dev/null || fail "osd.$prim ended"
    ok "a repair without space is an error, and no more"
  fi
  RD good large || fail "a large object"
  scrub_pool || fail "deep scrub did not finish"  # (all that was damaged was read since)
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "after the reads: $e errors, $i inconsistent PGs"
  put_ratios_back || fail "the full ratios are still raised"
  ok "every copy is repaired"
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
  POOL=$main
fi

if [[ $WHAT == all || $WHAT == absent ]]; then
  pg="$(pool_id).0"
  # lacks: asked before other (recovery asks in the order of their ids).
  read -r prim r1 r2 < <(c pg map "$pg" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\),\([0-9]*\)\].*/\1 \2 \3/')
  lacks=$((r1 < r2 ? r1 : r2)) other=$((r1 < r2 ? r2 : r1))
  heads() { "$T" "build/cluster/osd/$1/block" list "$(pool_id)" | awk '$3 == "head" && $2 != "<pgmeta>" {print $2, $7}' | sort; }
  unfound() {
    c pg ls-by-pool $POOL -f json | python3 -I -c '
import json, sys
print(sum(p["stat_sum"]["num_objects_unfound"] for p in json.load(sys.stdin)["pg_stats"] if p["pgid"] == sys.argv[1]))' "$pg"
  }
  # osd.$prim misses changes; two of the objects changed (victims) go from
  # osd.$lacks, and osd.$other, which has them, is stopped.
  lose_two() {
    stop "$prim"
    D mutate 100 >/dev/null || fail "writes while osd.$prim down"
    stop "$lacks"
    wait_serving "$other" || fail "$pg not served by osd.$other alone"
    mapfile -t victims < <(join <(heads "$prim") <(heads "$lacks") | awk '$2 != $3 {print $1}' | in_pg | head -2)
    [[ ${#victims[@]} == 2 ]] || fail "not enough changed objects in $pg"
    for o in "${victims[@]}"; do
      "$T" "build/cluster/osd/$lacks/block" rm "$(pool_id)" "$o" >/dev/null || fail "rm of $o on osd.$lacks"
    done
    start_small "$lacks"
    wait_serving "$r1" "$r2" || fail "$pg not served without osd.$prim"
    stop "$other"
  }
  wait_unfound() {  # until $1 objects are unfound
    for _ in $(seq 40); do
      n=$(unfound)
      [[ $n == "$1" ]] && return 0
      sleep 1
    done
    fail "$n objects of $pg unfound (want $1: ${victims[*]})"
  }
  lose_two
  start_small "$prim"
  wait_serving "$prim" "$lacks" || fail "osd.$prim does not serve $pg"
  wait_unfound 2
  for o in "${victims[@]}"; do
    for i in $(seq 30); do
      c log last 1000 error cluster | grep -F "$pg " | grep -F ":$o:" | grep -qF "is unfound: no OSD in reach has a good copy" && continue 2
      sleep 1
    done
    fail "the cluster log does not say that $o is unfound"
  done
  start_small "$other"
  wait_clean || fail "no recovery once osd.$other is back"
  [[ $(unfound) == 0 ]] || fail "objects of $pg still unfound"
  n=$(grep -c "osd.$lacks does not have .* to recover" "build/osd$prim.log" || true)
  [[ $n -ge 4 ]] || fail "osd.$prim asked osd.$lacks $n times (want 4: each object, alone and with osd.$other)"
  scrub_pool || fail "deep scrub did not finish"
  read -r e i < <(scrub_errors)
  [[ $e == 0 && $i == 0 ]] || fail "$e errors, $i inconsistent PGs after recovery"
  for v in "$prim" "$lacks"; do verify_alone "$v"; done
  ok "objects that a recovery source (osd.$lacks) does not have"

  # osd.$other has them, but is out and the pool has two copies now: it comes
  # up outside the PG, which stays in its interval. A client waits meanwhile.
  interval() {
    c pg ls-by-pool $POOL -f json | python3 -I -c '
import json, sys
print(*[p["mapping_epoch"] for p in json.load(sys.stdin)["pg_stats"] if p["pgid"] == sys.argv[1]])' "$pg"
  }
  lose_two
  c osd out "$other" >/dev/null 2>&1
  c osd pool set $POOL size 2 >/dev/null 2>&1
  c osd pool set $POOL min_size 1 >/dev/null 2>&1
  start_small "$prim"
  wait_serving "$prim" "$lacks" || fail "osd.$prim does not serve $pg with osd.$lacks"
  wait_unfound 2
  e0=$(interval)
  podman exec nvosd-mon timeout 90 rados -p $POOL get "${victims[0]}" /tmp/m4-held &
  w=$!
  # Many ops on the other, before, during and after its recovery.
  podman cp scripts/m4-held.py nvosd-mon:/tmp/m4-held.py
  timeout 200 podman exec nvosd-mon python3 -I /tmp/m4-held.py $POOL "${victims[1]}" "$other" &
  h=$!
  sleep 3
  kill -0 $w 2>/dev/null || fail "a read of ${victims[0]}, which is unfound, was answered"
  kill -0 $h 2>/dev/null || fail "an append to ${victims[1]}, which is unfound, was answered"
  start_small "$other"
  wait $w || fail "the read of ${victims[0]} still waits, with osd.$other up"
  wait $h || fail "ops held for ${victims[1]}"
  wait_unfound 0
  [[ $(interval) == "$e0" ]] || fail "the interval of $pg changed ($e0, $(interval)): the check shows nothing"
  c osd in "$other" >/dev/null 2>&1
  c osd pool set $POOL size 3 >/dev/null 2>&1
  c osd pool set $POOL min_size 1 >/dev/null 2>&1
  wait_clean || fail "not clean with osd.$other in again"
  for v in "$prim" "$lacks"; do verify_alone "$v"; done
  ok "objects found on an OSD (osd.$other) that is not in the PG any more"
fi

if [[ $WHAT == all || $WHAT == resend ]]; then
  # A replica of the object's PG is stalled, and the client's connections are
  # cut meanwhile, so librados sends every write in flight again.
  podman cp scripts/m4-resend.py nvosd-mon:/tmp/m4-resend.py
  n=0
  for how in reconnect reconnect interval; do  # interval: the stalled OSD is marked down too
    for kind in append check mixed $([[ $how == interval ]] && echo stream stream); do
      n=$((n + 1))
      o="resend-$n"
      rep=$(c osd map $POOL "$o" | sed 's/.*acting (\[[0-9]*,\([0-9]*\).*/\1/')
      pid=$(cat "build/osd$rep.pid")
      podman exec nvosd-mon sh -c "printf 'start;' | rados -p $POOL put $o -" || fail "write of $o"
      kill -STOP "$pid"
      timeout 100 podman exec nvosd-mon python3 /tmp/m4-resend.py $POOL "$o" $kind &
      w=$!
      sleep 3
      # The primary sees the new map only after the client, which sends ops
      # with it: they wait for the map, behind those that wait for osd.$rep.
      prim=$(cat "build/osd$(c osd map $POOL "$o" | sed 's/.*acting (\[\([0-9]*\),.*/\1/').pid")
      [[ $kind == stream ]] && kill -STOP "$prim"
      [[ $how == interval ]] && { c osd down "$rep" >/dev/null 2>&1 || fail "osd down $rep"; }
      [[ $kind == stream ]] && { sleep 1; kill -CONT "$prim"; }
      sleep 2
      kill -CONT "$pid"
      wait $w || fail "$kind writes resent ($how)"
      if [[ $how == interval ]]; then
        for _ in $(seq 20); do
          grep -q "osd.$rep marked down" "build/osd$rep.log" && break
          sleep 1
        done
        grep -q "osd.$rep marked down" "build/osd$rep.log" || fail "osd.$rep was not marked down"
      fi
      wait_clean 60 || fail "not clean after stalling osd.$rep"
      ok "$kind writes resent, osd.$rep stalled ($how): each applied once, in order"
    done
  done
  for o in $(seq "$n"); do podman exec nvosd-mon rados -p $POOL rm "resend-$o"; done
fi
if [[ $WHAT == all || $WHAT == thrash ]]; then
  one_reporter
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
  put_reporters_back || fail "$REPORTERS is still 1 for mon"
  ok "thrash: ${THRASH:-12} rounds, data and copies consistent"
fi

for o in "${OSDS[@]}"; do stop "$o"; start "$o"; done
wait_clean || fail "not clean at the end"
if ((10#$M4_CUT > 0)); then
  ((cuts > 0)) || fail "no connection was cut, in spite of M4_CUT=$M4_CUT"
  ok "all of it while connections between OSDs were cut ($cuts times)"
fi
echo "M4 check passed"
