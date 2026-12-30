#!/usr/bin/env bash
# A disk that does not answer (src/osd/health.h), on a test cluster of three nvosd
# OSDs (quickstart.sh --size 3), whose I/O is held back with --inject-hung-io while
# clients append to objects and read them:
#   off       control: with both times 0 the clients wait until the disk answers
#   replica   writes of an OSD that is no primary hang: it is marked down, the
#             clients go on; the disk answers again, and it is up again, but not before
#             it has answered for a while
#   primary   the same with the primary of all PGs
#   answers   the same with writes that are done, but not answered
#   reads     reads hang, on the primary
#   flushes   flushes hang, on OSDs with --durability flush
#   one       a single write is lost, all others are answered
#   turns     the disk hangs and answers in turn: the OSD does not go up and down
#   stop      SIGTERM while the disk hangs: marked down at once, and it ends in time
#   end       it hangs for ever, and there is one other OSD, too few to report it: the
#             OSD asks to be marked down, and ends
#   slow      each I/O takes a second: nothing happens
#   early     reads hang while an OSD mounts its store, before it has a monitor session: what it
#             says of that is in the cluster log once it is up. Its ceph.conf has no fsid: then it
#             knows the cluster's only from the monitors, which drop messages with another one
#   defaults  `primary` with Ceph's times (15 and 150 s), not in `all`
# In each step all records that were acknowledged are there, once and in order; at
# the end a deep scrub finds all copies the same. About ten minutes.
#   scripts/hung-check.sh [STEP|all]
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" 'the disk does not answer, or a core stands still' "$0" "$@"
cd "$(dirname "$0")/.."
WHAT=${1:-all}
STEPS=(off replica primary answers reads flushes one turns stop end slow early)
[[ " ${STEPS[*]} defaults all " == *" $WHAT "* ]] || { sed -n '2,27p' "$0"; exit 2; }
T=$(mktemp -d)
POOL=nvhung
LIMIT=4 END=60  # osd_op_thread_timeout and osd_op_thread_suicide_timeout
EXTRA=()
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; tail -n 15 "$T/client" 2>/dev/null || true; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
O=${OSDS[0]} OTHERS=("${OSDS[@]:1}")
pid() { cat "build/osd$1.pid" 2>/dev/null; }
alive() { kill -0 "$(pid "$1")" 2>/dev/null; }
start() {  # OSD [WHAT HANGS]
  printf '%s\n' "${2:-}" >"$T/hang$1"
  scripts/test-cluster.sh nvosd-start "$1" --osd-heartbeat-interval 1 --osd-heartbeat-grace 6 \
    --osd-op-thread-timeout "$LIMIT" --osd-op-thread-suicide-timeout "$END" --cache-mb 0 \
    --inject-hung-io "$T/hang$1" "${EXTRA[@]}" >/dev/null || fail "osd.$1 did not start"
}
stop() { : >"$T/hang$1"; scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; }
own_reporters=$(c config get mon mon_osd_min_down_reporters)
clean_up() {
  c config set mon mon_osd_min_down_reporters "$own_reporters"
  c config rm mon osd_heartbeat_grace
  for o in "${OSDS[@]}"; do : >"$T/hang$o"; c osd primary-affinity "$o" 1; done
  exec 7>&- || true
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it
  for o in "${OSDS[@]}"; do alive "$o" || scripts/test-cluster.sh nvosd-start "$o"; done
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
hang() { printf '%s\n' "$2" >"$T/new"; cat "$T/new" >"$T/hang$1"; T0=$(date +%s.%N); }
since() { awk -v a="$T0" -v b="$(date +%s.%N)" 'BEGIN {printf "%.0f", b - a}'; }
logs() { grep -cE "$2" "build/osd$1.log" || true; }  # lines of osd.$1's log
until_log() {  # OSD REGEX MORE_THAN SECONDS
  for _ in $(seq $(($4 * 10))); do (($(logs "$1" "$2") > $3)) && return; sleep 0.1; done
  return 1
}
is_down() { c osd dump -f json | python3 -I -c 'import json,sys; sys.exit([o["up"] for o in json.load(sys.stdin)["osds"] if o["osd"] == int(sys.argv[1])] != [0])' "$1"; }
until_down() { for _ in $(seq "$2"); do is_down "$1" && return; sleep 0.5; done; return 1; }  # OSD, half seconds
wait_clean() {
  local e s=
  e=$(c osd dump -f json | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
  for _ in $(seq 100); do
    s=$(c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -I -c '
import json, sys
pgs = json.load(sys.stdin)["pg_stats"]
bad = [p["pgid"] + " " + p["state"] for p in pgs if p["state"] != "active+clean" or int(p["reported_epoch"]) < int(sys.argv[1]) or len(p["acting"]) != 3]
print(bad[0] if bad else "clean" if pgs else "no PGs")' "$e" || true)
    [[ $s == clean ]] && return
    sleep 1
  done
  fail "$1: not clean in time: $s"
}
# The primary of all PGs: OSD $1, or any but it (-OSD).
primary() {
  local o
  for o in "${OSDS[@]}"; do
    if [[ $1 == -* ]]; then c osd primary-affinity "$o" "$([[ -$o == "$1" ]] && echo 0 || echo 1)"
    else c osd primary-affinity "$o" "$([[ $o == "$1" ]] && echo 1 || echo 0)"; fi
  done >/dev/null 2>&1
}
client_begin() {
  CLIENT=c$RANDOM
  mkfifo "$T/$CLIENT"
  timeout 600 podman exec -i nvosd-mon python3 -I /tmp/hung-check.py $POOL $CLIENT 16 <"$T/$CLIENT" >"$T/client" 2>&1 &
  CLIENT_PID=$!
  exec 7>"$T/$CLIENT"
  for _ in $(seq 100); do grep -q started "$T/client" && { sleep 2; return; }; sleep 0.1; done
  fail "$1: the client did not start"
}
# All it wrote is right, and it never waited longer than $2 s, but once for $3 at least.
client_end() {
  local rc=0 w
  echo >&7; exec 7>&-
  wait "$CLIENT_PID" || rc=$?
  ((rc == 0)) || fail "$1: the client's data (rc $rc)"
  w=$(sed -n 's/.*longest wait \([0-9]*\)\..*/\1/p' "$T/client")
  echo "     $(tail -n 1 "$T/client")"
  [[ $w ]] && ((w <= $2)) || fail "$1: a client waited for $w s, longer than $2"
  ((w >= ${3:-0})) || fail "$1: no client waited for ${3:-0} s, so it does not show that the disk hung"
}
podman cp scripts/hung-check.py nvosd-mon:/tmp/hung-check.py
c config set mon mon_osd_min_down_reporters 2  # (as it is by default)
c config set mon osd_heartbeat_grace 6  # the monitors go by their own
restart() { local o; for o in "${OSDS[@]}"; do stop "$o"; done; for o in "${OSDS[@]}"; do start "$o"; done; }
restart
c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
c osd pool create $POOL 8 8 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1; c osd pool set $POOL min_size 2 >/dev/null 2>&1
wait_clean "a new pool"
UNFIT="no heartbeats are answered" FIT="the disk answers again" UP="is up in epoch"

# $1: step, $2: what hangs, $3: what the log is to say. It is marked down, the clients go on,
# and once the disk answers, it is up again after $LIMIT s.
hung() {
  local down up t
  client_begin "$1"
  up=$(logs "$O" "$UP")
  hang "$O" "$2"
  until_log "$O" "$UNFIT" 0 $((6 * LIMIT)) || fail "$1: osd.$O did not notice"
  t=$(since)
  grep "$UNFIT" "build/osd$O.log" | tail -n 1 | sed 's/^/     /'
  [[ $(grep "$UNFIT" "build/osd$O.log") == *"$3"* ]] || fail "$1: not '$3'"
  ((t >= LIMIT)) || fail "$1: noticed after $t s, before the time"
  until_down "$O" 60 || fail "$1: osd.$O was not marked down"
  down=$(since)
  sleep 5
  is_down "$O" || fail "$1: it is up again while its disk hangs"
  : >"$T/hang$O"; T0=$(date +%s.%N)
  until_log "$O" "$FIT" 0 5 || fail "$1: it did not notice that the disk answers"
  until_log "$O" "$UP" "$up" $((LIMIT + 30)) || fail "$1: osd.$O did not boot again"
  t=$(since)
  ((t >= LIMIT - 1)) || fail "$1: it booted again after $t s already"
  client_end "$1" $((down + 10)) $((LIMIT - 1))
  wait_clean "$1"
  ok "$1: noticed, marked down after $down s, up again $t s after the disk answered"
}
want() { [[ $WHAT == "$1" || ($WHAT == all && $1 != defaults) ]]; }

if want off; then
  LIMIT=0 END=0; restart; wait_clean "off"
  client_begin "off"
  hang "$O" "write hold"
  sleep 30
  if is_down "$O"; then fail "off: osd.$O was marked down"; fi
  : >"$T/hang$O"
  client_end "off" 40 25
  (($(logs "$O" "$UNFIT") == 0)) || fail "off: it is not off"
  ok "off: the clients waited until the disk answered"
  LIMIT=4 END=60; restart; wait_clean "off, and on again"
fi
if want replica; then primary "-$O"; wait_clean "replica"; hung "replica" "write hold" "a write of"; fi
if want primary; then restart; primary "$O"; wait_clean "primary"; hung "primary" "write hold" "a write of"; fi
if want answers; then restart; primary "$O"; wait_clean "answers"; hung "answers" "write hold-answer" "a write of"; fi
if want reads; then restart; primary "$O"; wait_clean "reads"; hung "reads" "read hold" "a read of"; fi
if want flushes; then
  EXTRA=(--durability flush); restart; primary "$O"; wait_clean "flushes"
  hung "flushes" "flush hold" "a flush of"
  EXTRA=()
fi
if want one; then restart; primary "$O"; wait_clean "one"; hung "one" "write hold 1" "a write of"; fi

if want turns; then
  restart; primary "$O"; wait_clean "turns"
  client_begin "turns"
  up=$(logs "$O" "$UP")
  hang "$O" "all hold"
  until_down "$O" 60 || fail "turns: osd.$O was not marked down"
  for _ in 1 2 3 4 5 6; do
    : >"$T/hang$O"; sleep 2
    hang "$O" "all hold"; sleep 6
  done
  : >"$T/hang$O"
  n=$(($(logs "$O" "$UP") - up)) times=$(logs "$O" "$UNFIT")
  ((n == 0)) || fail "turns: it went up $n times"
  ((times >= 2)) || fail "turns: it noticed $times times only"
  until_log "$O" "$UP" "$up" $((LIMIT + 30)) || fail "turns: osd.$O did not boot again"
  client_end "turns" 25
  wait_clean "turns"
  ok "turns: unhealthy $times times, and up again once, when that was over"
fi

if want stop; then
  END=20; restart; primary "$O"; wait_clean "stop"
  client_begin "stop"
  hang "$O" "write hold"
  sleep 1
  p=$(pid "$O"); kill -TERM "$p"
  until_down "$O" 10 || fail "stop: osd.$O was not marked down at once"
  down=$(since)
  for _ in $(seq $(((END + 10) * 2))); do kill -0 "$p" 2>/dev/null || break; sleep 0.5; done
  kill -0 "$p" 2>/dev/null && fail "stop: the process is still there"
  t=$(since)
  ((t >= END - 1)) || fail "stop: it ended after $t s, so its disk did not hang"
  client_end "stop" 15
  start "$O"; wait_clean "stop"
  END=60
  ok "stop: marked down after $down s, ended after $t s"
fi

if want end; then
  END=20; restart; primary "$O"; wait_clean "end"
  c osd pool set $POOL min_size 1 >/dev/null 2>&1
  c osd set noout >/dev/null 2>&1
  stop "${OTHERS[1]}"
  until_down "${OTHERS[1]}" 20 || fail "end: osd.${OTHERS[1]} is not down"
  client_begin "end"
  hang "$O" "write hold"
  p=$(pid "$O")
  sleep $((END - 3))
  if is_down "$O"; then fail "end: one OSD was enough to have it marked down"; fi
  for _ in $(seq 40); do kill -0 "$p" 2>/dev/null || break; sleep 0.5; done
  kill -0 "$p" 2>/dev/null && fail "end: the process is still there"
  t=$(since)
  until_down "$O" 10 || fail "end: the process has ended, and the map still has it up"
  grep -q "stopping, after osd_op_thread_suicide_timeout" "build/osd$O.log" || fail "end: it does not say why it ended"
  grep "stopping, after" "build/osd$O.log" | head -n 1 | sed 's/^/     /'
  client_end "end" $((END + 15)) $((END - 2))
  start "$O"; start "${OTHERS[1]}"
  c osd unset noout >/dev/null 2>&1
  wait_clean "end"
  c osd pool set $POOL min_size 2 >/dev/null 2>&1
  END=60
  ok "end: it ended after $t s, was marked down, and the clients went on with one OSD"
fi

if want slow; then
  END=20; restart; primary "$O"; wait_clean "slow"
  client_begin "slow"
  for o in "${OSDS[@]}"; do hang "$o" "all delay=1000"; done
  sleep $((END + 15))
  for o in "${OSDS[@]}"; do : >"$T/hang$o"; done
  client_end "slow" 20 1
  for o in "${OSDS[@]}"; do (($(logs "$o" "$UNFIT|has stood still|stopping, after") == 0)) || fail "slow: osd.$o took its disk for dead"; done
  ok "slow: for $((END + 15)) s each I/O took a second, and nothing happened"
fi

if want early; then
  LIMIT=2; restart; wait_clean "early"
  # The first reads only ask how many cores the store has, and are watched with nothing but the OSD's
  # log to tell. Then the store is mounted, with a watch of its own, whose first line has no count.
  told() { grep "osd\.$O: .*$UNFIT" "build/osd$O.log" 2>/dev/null | grep -v "times since the start" || true; }
  in_clog() { c log last 1000 error cluster | grep -c "osd\.$O: .*$UNFIT" || true; }
  before=$(in_clog)
  stop "$O"; scripts/no-crash.sh --put-away "$O"
  { for _ in $(seq 280); do (($(told | wc -l) > 1)) && break; sleep 0.1; done; : >"$T/hang$O"; } &
  grep -v "^fsid" "${NVOSD_CLUSTER:-build/cluster}/etc/ceph.conf" >"$T/no-fsid.conf"
  EXTRA=(-c "$T/no-fsid.conf"); start "$O" "read delay=$((LIMIT * 1000 + 1000))"; EXTRA=()
  tr '\0' ' ' <"/proc/$(pid "$O")/cmdline" | grep -q "no-fsid.conf" || fail "early: it has another ceph.conf"
  (($(sed "/$UP/,\$d" "build/osd$O.log" | grep "osd\.$O: .*$UNFIT" | grep -vc "times since the start") > 1)) ||
    fail "early: it said nothing while the store was mounted, so this shows nothing"
  echo "     $(told | tail -n 1)"
  for i in $(seq 20); do (($(in_clog) > before)) && break; sleep 1; done
  (($(in_clog) > before)) || fail "early: that is in the OSD's own log, and not in the cluster log"
  LIMIT=4; restart; wait_clean "early"
  ok "early: what it said before it had a session is in the cluster log"
fi

if want defaults; then
  LIMIT=15 END=150; restart; primary "$O"; wait_clean "defaults"
  hung "defaults" "write hold" "a write of"
fi

# All copies the same.
stamps() { c pg ls-by-pool $POOL -f json | python3 -I -c 'import json,sys
for p in json.load(sys.stdin)["pg_stats"]: print(p["pgid"], p["last_deep_scrub_stamp"], p["state"], p["stat_sum"]["num_scrub_errors"])'; }
stamps >"$T/before"
while read -r p _; do c pg deep-scrub "$p" >/dev/null 2>&1; done <"$T/before"
for _ in $(seq 90); do
  stamps >"$T/after"
  if grep -v ' 0$' "$T/after" || grep inconsistent "$T/after"; then fail "deep scrub"; fi
  left=$(awk 'NR == FNR {b[$1] = $2; next} b[$1] == $2' "$T/before" "$T/after" | wc -l)
  ((left)) || { ok "deep scrub"; echo "Hung check passed"; exit 0; }
  sleep 1
done
fail "deep scrub: $left PGs without one in time"
