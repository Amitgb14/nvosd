#!/usr/bin/env bash
# Copies of a PG on OSDs that no longer serve it (src/osd/strays.h): they go once
# the PG is clean, and no copy goes that is needed. On a test cluster of three
# nvosd OSDs (quickstart.sh --size 3), with pools of one, two and three copies:
#   moved     an OSD goes out and comes in again
#   restarts  old copies are there (made with osd_debug_no_purge_strays) when all
#             OSDs restart, or only the primary, or all but the OSD with the old
#             copies while that is down, which then comes back
#   away      an OSD is down while the PGs that it had get clean elsewhere, and comes
#             back out of use: it has the only copy of some, and old ones of others
#   again     an OSD comes in again while it removes its copies
#   killed    SIGKILL of all OSDs, 13 times: while PGs move by recovery and by
#             backfill, and while copies are removed (the OSDs keep the options
#             for short PG logs after)
# After each: the stores have the PGs that the map wants, and no others, of every
# pool of the cluster, and every object can be read and is as written. At the end
# a deep scrub finds all copies the same. About ten minutes.
#   scripts/stray-check.sh [moved|restarts|away|again|killed|all]
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
WHAT=${1:-all}
[[ $WHAT =~ ^(moved|restarts|away|again|killed|all)$ ]] || { sed -n '2,18p' "$0"; exit 2; }
D=${NVOSD_CLUSTER:-build/cluster}
T=$(mktemp -d)
# (Removals in many small steps, so that something can come in between.)
FAST=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6 --osd-target-transaction-size 1)
EXTRA=()  # options for a step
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
  c config rm mon paxos_propose_interval
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
alive() { kill -0 "$(cat "build/osd$1.pid" 2>/dev/null)" 2>/dev/null; }
start() { scripts/test-cluster.sh nvosd-start "$1" "${FAST[@]}" "${EXTRA[@]}" >/dev/null || fail "osd.$1 did not start"; }
stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
each() { local o p=(); for o in "${OSDS[@]}"; do "$1" "$o" & p+=($!); done; for o in "${p[@]}"; do wait "$o" || fail "$1"; done; }
# Until every PG (of pool $2) is clean, as reported on the map of now or a later one.
# (Remapped only if there are too few OSDs that are in; else it is yet to move.)
wait_clean() {
  local e s=
  e=$(c osd dump -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
  for _ in $(seq 100); do
    s=$(c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
e, pool = int(sys.argv[1]), sys.argv[2]
pgs = [p for p in json.load(sys.stdin)["pg_stats"] if not pool or p["pgid"].startswith(pool + ".")]
ok = lambda p: p["state"] == "active+clean" or p["state"] == "active+clean+remapped" and len(p["up"]) < len(p["acting"])
bad = [p["pgid"] + " " + p["state"] for p in pgs if not ok(p) or int(p["reported_epoch"]) < e]
print(bad[0] if bad else "clean" if pgs else "no PGs")' "$e" "${2:-}" || true)
    [[ $s == clean ]] && return
    sleep 1
  done
  fail "$1: not clean in time: $s"
}
# What the OSDs have logged since they started.
logged() { local o; for o in "${OSDS[@]}"; do cat "build/osd$o.log"; done | grep -c "$1" || true; }
backfills() { logged "backfill done"; }
# Removals that began and did not end: under way, or given up.
removals() { echo $(($(logged "removing our copy") - $(logged "our copy is removed"))); }
until_more() {  # until $1 gives more than $2, for ten seconds at most
  local _
  for _ in $(seq 400); do (($("$1") > $2)) && return; sleep 0.02; done
  return 1
}
# Compares the PGs in the stores with those of the map; $2: what may be.
#   none     no others
#   some     others, and there must be some (none may be missing)
#   but:OSD  others, but not of PGs whose primary is that OSD
# Stops the OSDs and starts them. Writes the others to $T/old: OSD, PG, primary.
copies() {
  c pg dump pgs -f json 2>/dev/null >"$T/pgs"
  c osd pool ls detail -f json >"$T/pools"
  local o
  for o in "${OSDS[@]}"; do alive "$o" || fail "$1: osd.$o stopped"; done
  each stop
  for o in "${OSDS[@]}"; do
    build/nvosd/tools/store/nvosd-store "$D/osd/$o/block" list >"$T/list$o" || fail "$1: the store of osd.$o"
  done
  python3 -I - "$T" "$2" "${OSDS[@]}" <<'P' || fail "$1: copies"
import json, sys
t, may, osds = sys.argv[1], sys.argv[2], [int(o) for o in sys.argv[3:]]
names = {p["pool_id"]: p["pool_name"] for p in json.load(open(t + "/pools"))}
pgs = {p["pgid"]: p for p in json.load(open(t + "/pgs"))["pg_stats"]}
want = {(p, o) for p in pgs for o in set(pgs[p]["up"]) | set(pgs[p]["acting"])}
has = {(l.split()[-1], o) for o in osds for l in open(f"{t}/list{o}") if " <pgmeta> " in l}
of = lambda s, pool, o: sum(1 for p, x in s if x == o and int(p.split(".")[0]) == pool)
for pool in sorted(names):
    print(f"     {names[pool]}: PGs in the store/in the map:",
          ", ".join(f"osd.{o} {of(has, pool, o)}/{of(want, pool, o)}" for o in osds))
missing, old = want - has, has - want
primary = lambda p: pgs[p]["acting_primary"] if p in pgs else -1
with open(t + "/old", "w") as f:
    for p, o in sorted(old):
        print(o, p, primary(p), file=f)
if missing:
    print("     missing:", *(f"{p} on osd.{o}" for p, o in sorted(missing)))
bad = [x for x in sorted(old) if may == "none" or may == f"but:{primary(x[0])}"]
if bad:
    print("     old:", *(f"{p} on osd.{o}" for p, o in bad))
if may == "some" and not old:
    print("     no old copies")
sys.exit(bool(missing or bad or (may == "some" and not old)))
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
# How many copies the OSDs have, those that are being removed too, that the map does
# not want; the bytes all OSDs store, which go down with each object removed; 1 if
# each OSD has reported twice since the reports $1, else 0; and these reports' numbers.
left() {
  c pg dump -f json 2>/dev/null | python3 -I -c '
import json, sys
m = json.load(sys.stdin)["pg_map"]
osds = sorted(m["osd_stats"], key=lambda o: o["osd"])
want = sum(len(set(p["up"]) | set(p["acting"])) for p in m["pg_stats"])
seq = [o["seq"] for o in osds]
first = [int(x) for x in sys.argv[1].split(",")] if sys.argv[1] else seq
print(sum(o["num_pgs"] for o in osds) - want, sum(o["statfs"]["data_stored"] for o in osds),
      int(all(a >= b + 2 for a, b in zip(seq, first))), ",".join(str(x) for x in first))' "$1"
}
# Until there are no more than $2 old copies. That takes as long as the disk makes it:
# it fails when nothing has gone for 90 s, and says what is there ($3: as in copies()).
settled() {
  local n=? bytes fresh first='' o least='' least_bytes='' since=$SECONDS
  while ((SECONDS - since < 90)); do
    for o in "${OSDS[@]}"; do alive "$o" || fail "$1: osd.$o stopped"; done
    if read -r n bytes fresh first <<<"$(left "$first")" && [[ $first ]] && ((fresh)); then
      ((n > $2)) || return 0
      if [[ ! $least ]] || ((n < least || bytes < least_bytes)); then
        least=$n least_bytes=$bytes since=$SECONDS
      fi
    fi
    sleep 1
  done
  echo "     $n old copies, $2 may stay, and nothing went for 90 s"
  copies "$1" "$3"
  fail "$1: old copies stay"
}
checked() { settled "$1" 0 none; copies "$1" none; readback "$1"; ok "$1"; }
stamps() { c pg dump pgs -f json 2>/dev/null | python3 -I -c '
import json, sys
pools = {str(p["pool_id"]) for p in json.load(open(sys.argv[1])) if p["pool_name"].startswith("stray")}
for p in json.load(sys.stdin)["pg_stats"]:
    if p["pgid"].split(".")[0] in pools:
        print(p["pgid"], p["last_deep_scrub_stamp"], p["state"], p["stat_sum"]["num_scrub_errors"])' "$T/pools"; }
deep_scrub() {
  local p rest left
  stamps >"$T/before"
  while read -r p rest; do c pg deep-scrub "$p" >/dev/null 2>&1; done <"$T/before"
  for _ in $(seq 100); do
    stamps >"$T/after"
    if grep -v ' 0$' "$T/after" || grep inconsistent "$T/after"; then fail "$1: deep scrub"; fi
    # Those whose stamp is the old one.
    left=$(awk 'NR == FNR {b[$1] = $2; next} b[$1] == $2' "$T/before" "$T/after" | wc -l)
    ((left)) || { ok "$1: deep scrub of $(wc -l <"$T/after") PGs, no errors"; return; }
    sleep 1
  done
  fail "$1: $left PGs without a deep scrub in time"
}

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
  checked "moved"
fi

# Moves PGs, and the old copies stay: the OSDs run with an option for that.
old_copies() {
  each stop
  EXTRA=(--osd-debug-no-purge-strays true)
  each start
  local o
  for o in "$O" "${OSDS[1]}"; do  # (two, so that PGs of two primaries have some)
    c osd out "$o" 2>/dev/null; wait_clean "$1: osd.$o out"
    c osd in "$o" 2>/dev/null; wait_clean "$1: osd.$o in"
  done
  copies "$1: old copies made" some
}
if [[ $WHAT == all || $WHAT == restarts ]]; then
  old_copies "all restarted"
  each stop; EXTRA=(); each start; wait_clean "all restarted"
  checked "all restarted"

  old_copies "the primary restarted"
  P=$(awk '{print $3}' "$T/old" | sort | uniq -c | sort -rn | awk 'NR == 1 {print $2}')
  n=$(awk -v p="$P" '$3 == p' "$T/old" | wc -l)
  others=$(awk -v p="$P" '$3 != p' "$T/old" | wc -l)
  stop "$P"; EXTRA=(); start "$P"; wait_clean "the primary restarted"
  settled "the primary restarted" "$others" "but:$P"
  EXTRA=(--osd-debug-no-purge-strays true)
  copies "the primary restarted" "but:$P"
  stayed=$(wc -l <"$T/old")
  echo "     osd.$P restarted: $n old copies of its PGs went; of PGs of other primaries $stayed of $others stayed"
  ((stayed > 0)) || fail "the primary restarted: no old copy stayed, so it does not show what the restart did"
  readback "the primary restarted"
  ok "the primary restarted"
  each stop; EXTRA=(); each start; wait_clean "the primary restarted, then all"
  checked "the primary restarted, then all"

  # The primaries restart first, without the OSD that has the old copies.
  old_copies "the stray restarted"
  S=$(awk '{print $1}' "$T/old" | sort | uniq -c | sort -rn | awk 'NR == 1 {print $2}')
  stop "$S"; c osd down "$S" 2>/dev/null
  EXTRA=()
  for o in "${OSDS[@]}"; do [[ $o == "$S" ]] || { stop "$o"; start "$o"; }; done
  start "$S"; wait_clean "the stray restarted"
  checked "the stray restarted"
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

# Adds to $T/again the removals of PGs of pool $1 that were given up as the copy is in use
# again: the last that the OSD logged of the PG is that a removal began, and it serves the
# PG. (Only that pool: each run makes a new one, so what the logs have from before, or of
# others' PGs, does not count.)
in_use_again() {
  c pg dump pgs -f json 2>/dev/null >"$T/pgs"
  python3 -I - "$T/pgs" "$1" "${OSDS[@]}" >>"$T/again" <<'P'
import json, re, sys
pool = re.escape(sys.argv[2])
pgs = {p["pgid"]: p["up"] + p["acting"] for p in json.load(open(sys.argv[1]))["pg_stats"]}
for o in sys.argv[3:]:
    began, last = {}, {}
    for l in open(f"build/osd{o}.log", errors="replace"):
        if m := re.search(rf"pg ({pool}\.\S+): (removing our copy|our copy is removed)", l):
            last[m[1]] = m[2].startswith("removing")
            began[m[1]] = began.get(m[1], 0) + last[m[1]]
    for p in last:
        if last[p] and int(o) in pgs.get(p, []):
            print(o, p, began[p])
P
}
# Fails if in_use_again found none. $1: how many of the 8 rounds had a removal under way.
again_seen() {
  local n
  n=$(sort -u "$T/again" | wc -l)
  echo "     rounds with a removal under way: $1 of 8; removals given up, with the copy in use again: $n"
  ((n > 0)) || fail "again: no copy was in use again while it was removed"
}
# "ceph osd in" at once: a removal takes some tenths of a second on a fast machine, and
# the command as long to start alone, then the monitor up to a second for the next map.
# So a client that is connected already gives it, and the monitor does not wait.
quick_mon() {
  c config set mon paxos_propose_interval 0.05
  coproc QUICK { podman exec -i nvosd-mon python3 -I -u -c '
import json, rados, sys
with rados.Rados(conffile="/etc/ceph/ceph.conf") as r:
    print("ready")
    for o in sys.stdin:
        print(r.mon_command(json.dumps({"prefix": "osd in", "ids": [o.strip()]}), b"")[0])' 2>/dev/null; }
  local l
  read -r -t 30 -u "${QUICK[0]}" l && [[ $l == ready ]] || fail "$1: no client for quick commands"
}
quick_in() {
  local l
  echo "$1" >&"${QUICK[1]}"
  read -r -t 30 -u "${QUICK[0]}" l && [[ $l == 0 ]] || fail "osd.$1 does not come in: ${l:-no answer}"
}
# The client goes, and the monitor waits as before: the steps after are not to differ.
quick_end() {
  local pid=${QUICK_PID:-}
  if [[ $pid ]]; then
    exec {QUICK[1]}>&-
    timeout 30 tail --pid="$pid" -f /dev/null || fail "$1: the client for quick commands does not end"
    wait "$pid" || true
  fi
  c config rm mon paxos_propose_interval || fail "$1: paxos_propose_interval stays set"
}
# Runs a command, and returns as soon as osd.$1 logs after it that it begins to remove a copy
# of a PG of pool $2 (30 s at most).
until_it_removes() {
  local o=$1 pool=$2 log r=0
  shift 2
  exec {log}< <(exec tail -n 0 -F "build/osd$o.log" 2>/dev/null)
  local tail=$!
  sleep 0.1  # (it reads from the end that the log has by then)
  "$@"
  timeout 30 grep -q -m1 "pg $pool\..*: removing our copy" <&"$log" || r=1
  kill "$tail" 2>/dev/null || true
  exec {log}<&-
  return $r
}
if [[ $WHAT == all || $WHAT == again ]]; then
  under_way=0
  : >"$T/again"
  quick_mon "again"
  pool=$(c osd pool ls detail -f json | python3 -I -c 'import json,sys; print(*(p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == "stray2"))')
  for i in 1 2 3 4 5 6 7 8; do
    o=${OSDS[i % 3]}
    # Its PGs move away, and it removes its copies: then it gets the PGs back.
    until_it_removes "$o" "$pool" c osd out "$o" 2>/dev/null && under_way=$((under_way + 1))
    quick_in "$o"
    ((i % 2)) || { wait_clean "again, round $i"; in_use_again "$pool"; }
  done
  quick_end "again"
  wait_clean "again"
  settled "again" 0 none
  again_seen "$under_way"
  checked "again"
fi

if [[ $WHAT == all || $WHAT == killed ]]; then
  before=0 after=0 cut=0 cut_rounds=0
  for i in 1 2 3 4 5 6 7 8 9 10 11 12 13; do
    if ((i == 5)); then
      # Until now a PG's log had all its objects: moves were recovery. With short
      # logs, which need writes to get so, they are backfills.
      for o in "${OSDS[@]}"; do c osd in "$o" 2>/dev/null; done
      wait_clean "killed, long logs"
      each stop
      FAST+=(--osd-min-pg-log-entries 100 --osd-max-pg-log-entries 100 --osd-pg-log-trim-min 10 --resent-log-entries 0)
      each start
      wait_clean "killed, short logs"
      for s in 1 2 3; do R -p stray$s bench 3 write -b 4096 -t 16 --run-name short >/dev/null 2>&1 || fail "killed: writes"; done
    fi
    ((i > 10)) && sleep 3  # (what the last move left to remove)
    n=$(removals)
    c osd in "${OSDS[(i + 2) % 3]}" 2>/dev/null; c osd out "${OSDS[i % 3]}" 2>/dev/null
    if ((i > 10)); then  # as soon as a copy is being removed
      until_more removals "$n" || echo "     round $i: no removal began in time"
    elif ((i > 4 && i % 2 == 0)); then  # as soon as the first of the backfills is done
      until_more backfills "$(backfills)" || true
    else
      sleep "$((RANDOM % 4)).$((RANDOM % 9 + 1))"
    fi
    for o in "${OSDS[@]}"; do kill -9 "$(cat "build/osd$o.pid")"; done
    for o in "${OSDS[@]}"; do while alive "$o"; do sleep 0.02; done; done
    before=$((before + $(backfills)))
    # Those that began with this move and did not end.
    n=$(($(removals) - n))
    if ((i > 10 && n > 0)); then cut=$((cut + n)) cut_rounds=$((cut_rounds + 1)); fi
    each start
    # Every other time the next move comes while they still peer.
    ((i % 2 && i < 10)) || { wait_clean "killed, round $i"; after=$((after + $(backfills))); }
  done
  for o in "${OSDS[@]}"; do c osd in "$o" 2>/dev/null; done
  wait_clean "killed"
  echo "     backfills done before a kill: $before; that a kill had left to do: $after; removals that began with the move and that a kill cut: $cut, in $cut_rounds of 3 rounds"
  ((before > 0 && after > 0)) || fail "killed: no kill was in the middle of the backfills"
  ((cut > 0)) || fail "killed: no kill was in the middle of a removal"
  checked "killed"
fi
deep_scrub "$WHAT"
echo "stray check passed"
