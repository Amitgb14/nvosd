#!/usr/bin/env bash
# Writes a store's log cannot take, on the test cluster's nvosd OSDs (three, in
# CRUSH class nvosd): large omap and xattr writes, many ops in one message, a
# class method that writes a large omap, sizes and offsets past every limit,
# and WRITESAME with a very large length. Each is refused with the error
# ceph-osd gives, and every OSD stays up. Then an object whose omap is larger
# than a log record: recovery to an OSD that missed a write to it, backfill to
# one whose PG log no longer has it, a snapshot and a scrub. About two minutes.
#   scripts/limits-check.sh
# Makes and deletes the pool nvlimits. The log per core is smallest with many
# cores on a small store (quickstart.sh --size 6 --cores 16). But three of the
# writes, 10 MiB of omap, 64 MiB of data and a small one after a snapshot of 40 MiB
# of omap, need room for a large write from every PG: with less they may get
# ENOSPC, and the check says so. They are tested with 330 MiB free for each PG on an
# OSD: quickstart.sh --size 16 --cores 1, or --size 5 with pool nv3 made again with 4 PGs.
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
POOL=nvlimits
# (And nothing held for clients that are gone, or an OSD that comes back needs no backfill.)
SMALL=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1 --resent-log-entries 0)
c() { timeout 120 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
py() { timeout 600 podman exec nvosd-mon python3 -I /tmp/limits-check.py "$@"; }
r() { timeout 120 podman exec nvosd-mon rados -p $POOL "$@"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
# The same processes, all in the map: none stopped, also none that came back.
pids() { for o in "${OSDS[@]}"; do cat "build/osd$o.pid"; done; }
all_up() {
  local p
  for p in $(pids); do kill -0 "$p" 2>/dev/null || fail "$1: an OSD stopped (pid $p); see build/osd*.log"; done
  echo "ok   $1: every OSD is up"
}
wait_clean() {
  local s
  for _ in $(seq 180); do
    s=$(c pg stat 2>/dev/null || true)
    [[ $s =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0
    all_up "waiting for clean" >/dev/null || exit 1
    sleep 1
  done
  fail "PGs not clean: $s"
}
restart() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; scripts/test-cluster.sh nvosd-start "$1" "${@:2}" >/dev/null || fail "osd.$1 did not start"; }
clean_up() { c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true; }
trap clean_up EXIT
clean_up
c osd pool create $POOL 4 4 replicated "$(c osd pool get nv3 crush_rule | awk '{print $2}')" --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1
c osd pool set $POOL min_size 1 >/dev/null 2>&1
wait_clean
podman cp scripts/limits-check.py nvosd-mon:/tmp/limits-check.py

# What a PG may send at once (docs/DESIGN.md, "Full OSDs"): a quarter of the free
# space, less what is kept, over the OSD's PGs. With several cores it goes by the
# PGs and the space of each: count on half.
sleep 6  # (the OSDs' stats)
cores=$(cat build/osd*.log | grep -oE ', [0-9]+ cores?$' | grep -oE '[0-9]+' | sort -n | tail -1)
room=$(c osd df -f json | python3 -I -c '
import json, sys
osds, half = sys.argv[1].split(), int(sys.argv[2] or 1) > 1
mib = [((n["kb_avail"] - 0.03 * n["kb"]) / 1024 - 4.5 * n["pgs"]) / (4 * max(1, n["pgs"]))
       for n in json.load(sys.stdin)["nodes"] if str(n["id"]) in osds]
print(max(0, int(min(mib) / (2 if half else 1))))' "${OSDS[*]}" "${cores:-1}")
echo "     a PG may send $room MiB at once"

bad=0
py $POOL refuse "$room" || bad=1
all_up "refused writes"
(( bad == 0 )) || fail "limits"

# More than half of osd_client_message_size_cap in one message (docs/DESIGN.md, "Limits for
# clients"): the OSD answers EMSGSIZE, says so in its log once in 10 s, takes no memory for the data, and the
# connection goes on.
hwm() { awk '/^VmHWM/ {print int($2 / 1024)}' "/proc/$(cat "build/osd$1.pid")/status"; }
said() { cat build/osd*.log | grep -c "bytes of data are more than a message may have" || true; }
primary_of() { c osd map $POOL "$1" -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["acting_primary"])'; }
to=$(primary_of toolong)
for i in $(seq 40) none; do [[ $(primary_of "beside$i") != "$to" ]] || break; done
[[ $i != none ]] || fail "no object found whose primary is osd.$to"
echo 5 >"/proc/$(cat "build/osd$to.pid")/clear_refs"; before=$(hwm "$to") lines=$(said)
cuts=$(cat build/osd*.log | grep -c "closing the connection: a message of" || true)
py $POOL toolong 700 "beside$i" & long=$!
py $POOL op "beside$i" 5 || fail "an op beside a message that is too long"
wait $long || fail "a message of 700 MiB"
after=$(hwm "$to") lines=$(($(said) - lines))
((after - before < 300)) || fail "a message of 700 MiB took $((after - before)) MiB of osd.$to's memory"
((lines == 1)) || fail "$lines lines about a message that is too long, not 1"
cut=$(cat build/osd*.log | grep -c "closing the connection: a message of" || true)
((cut == cuts)) || fail "$((cut - cuts)) connections were closed"
r stat toolong >/dev/null 2>&1 && fail "the write that is too long is there"
echo "ok   a message of 700 MiB: $((after - before)) MiB of memory, $lines lines in the log"
all_up "a message that is too long"

py $POOL grow big || fail "grow"
r mksnap s1 >/dev/null
# The first write to it after the snapshot copies all its omap. With no room for that
# (DESIGN, "Large writes") it is refused, and another object takes its place below.
obj=big
if ((room < 81)); then
  rc=0; py $POOL snapwrite "$room" big || rc=$?
  ((rc == 0 || rc == 3)) || fail "the first write after a snapshot"
  ((rc == 0)) || { obj=big2; py $POOL grow $obj || fail "grow"; }
fi
all_up "an omap larger than a log record"
# Away: a replica (the object is pushed to it), then the primary (it pulls).
acting=$(c osd map $POOL $obj -f json | python3 -I -c 'import json,sys; print(*json.load(sys.stdin)["acting"][:2])')
read -r primary replica <<<"$acting"
for o in "$replica" "$primary"; do
  scripts/test-cluster.sh nvosd-stop "$o" >/dev/null
  py $POOL touch $obj || fail "a write with osd.$o away"
  scripts/test-cluster.sh nvosd-start "$o" >/dev/null || fail "osd.$o did not start"
  wait_clean
  all_up "log recovery of it to osd.$o"
done
py $POOL verify $obj || fail "after recovery"

for o in "${OSDS[@]}"; do restart "$o" "${SMALL[@]}"; done
wait_clean
for o in "$replica" "$primary"; do
  scripts/test-cluster.sh nvosd-stop "$o" >/dev/null
  py $POOL touch $obj || fail "a write with osd.$o away"
  py $POOL fill || fail "writes with osd.$o away"
  scripts/test-cluster.sh nvosd-start "$o" "${SMALL[@]}" >/dev/null || fail "osd.$o did not start"
  wait_clean
  all_up "backfill of it to osd.$o"
done
grep -h "backfill done" build/osd*.log >/dev/null || fail "there was no backfill"
py $POOL verify $obj || fail "after backfill"

# Every copy, read from the disk and compared.
pgs() { c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys; [print(p["pgid"], p["last_deep_scrub_stamp"], p["state"]) for p in json.load(sys.stdin)["pg_stats"]]'; }
before=$(pgs | awk '{print $1, $2}')
while read -r pg _; do c pg deep-scrub "$pg" >/dev/null 2>&1; done <<<"$before"
for _ in $(seq 60); do
  now=$(pgs)
  [[ -z $(comm -12 <(sort <<<"$before") <(awk '{print $1, $2}' <<<"$now" | sort)) ]] && scrubbed=1 && break
  sleep 1
done
[[ ${scrubbed:-} ]] || fail "not deep-scrubbed after a minute: $now"
! grep -q inconsistent <<<"$now" || fail "scrub errors: $now"
r rm $obj
all_up "scrub and delete"
for o in "${OSDS[@]}"; do restart "$o"; done
wait_clean
echo "limits-check: all passed"
