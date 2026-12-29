#!/usr/bin/env bash
# More than an OSD can hold, on the test cluster's nvosd OSDs (three, in CRUSH
# class nvosd): 2 GiB of writes to PGs that stay inactive (one OSD is away, and
# the pool wants three copies), then 4 GiB of replies to clients that do not
# read. The memory of every OSD stays within 1000 MiB of what it was (the caps
# are 500 MB for messages, and as much for replies), clients of other PGs are
# served meanwhile, no OSD is marked down, and in the end every op is done, and
# done right. Also with the cap changed at runtime, and lowered below what is
# held already. And a client that is told to wait with many objects and then with
# their whole PG has its writes done in order. And writes that are applied, but not answered when
# the interval changes, are done once, though many more than the PG log holds come before they are
# sent again: with another primary, and with the one that stays. About seven minutes. The OSDs
# need two cores or more (quickstart.sh --cores 2): a client's ops then wait on several cores
# of an OSD at once.
#   scripts/overload-check.sh [inactive] [stopped] [cap] [order]
#     [resent, or one of its two cases: resent-another, resent-same]
# Makes and deletes the pools nvheld, nvlive, nvorder and nvresent.
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
MORE=${OVERLOAD_MORE:-1000}  # MiB an OSD may grow by
c() { timeout 120 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
py() { timeout 600 podman exec nvosd-mon python3 -I /tmp/overload-check.py "$@"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
for o in "${OSDS[@]}"; do
  n=$(grep -oE '[0-9]+ cores?\b' "build/osd$o.log" | tail -1 | tr -dc 0-9)
  ((${n:-0} >= 2)) || fail "osd.$o has ${n:-?} core(s): at least 2 are needed"
done
PARTS=("$@"); [[ $# -gt 0 ]] || PARTS=(inactive stopped cap order resent)
want() { [[ " ${PARTS[*]} " == *" $1 "* ]]; }
rss() { awk '/^VmRSS/ {print int($2 / 1024)}' "/proc/$(cat "build/osd$1.pid")/status" 2>/dev/null || echo 0; }
wait_clean() {
  local s
  for _ in $(seq 180); do
    s=$(c pg stat 2>/dev/null || true)
    [[ $s =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0
    sleep 1
  done
  fail "PGs not clean: $s"
}
# PGs of the pool that serve. (+wait: until reads that the OSD that went away may
# still have answered are over.)
active() {
  c pg ls-by-pool "$1" -f json 2>/dev/null | grep -o '"state": *"[^"]*"' | grep '"active' | grep -vcE 'wait|laggy' || true
}
# By the logs of the OSDs that run all the time: a start empties the log.
downs() { cat "build/osd${OSDS[0]}.log" "build/osd${OSDS[1]}.log" | grep -c "marked down in epoch" || true; }
# The most memory each OSD given has, until `stop_watching`, over what it has now.
watch_rss() {
  watched=("$@")
  : >build/overload.rss
  for o in "$@"; do echo "$o $(rss "$o")"; done >build/overload.base
  (while :; do for o in "${watched[@]}"; do echo "$o $(rss "$o")"; done; sleep 0.3; done >>build/overload.rss) &
  watcher=$!
}
stop_watching() {
  kill "$watcher" 2>/dev/null; wait "$watcher" 2>/dev/null || true; watcher=
  local o base most bad=0
  for o in "${watched[@]}"; do
    base=$(awk -v o="$o" '$1 == o {print $2}' build/overload.base)
    most=$(awk -v o="$o" '$1 == o && $2 > m {m = $2} END {print m + 0}' build/overload.rss)
    echo "     osd.$o: $base MiB before, $most MiB at most"
    ((most - base <= MORE)) || bad=1
  done
  ((bad == 0)) || fail "$1: an OSD grew by more than $MORE MiB"
}
clean_up() {
  [[ -z ${watcher:-} ]] || kill "$watcher" 2>/dev/null
  for o in "${OSDS[@]}"; do kill -CONT "$(cat "build/osd$o.pid")"; done
  for o in ${stopped:-}; do scripts/test-cluster.sh nvosd-start "$o"; done
  podman exec nvosd-mon pkill -9 -f overload-check.py
  c config rm osd osd_client_message_cap
  c config rm osd osd_client_message_size_cap
  c config rm osd osd_max_pg_log_entries
  c config rm osd osd_min_pg_log_entries
  c config rm osd osd_pg_log_dups_tracked
  c config rm osd osd_target_pg_log_entries_per_osd
  for p in nvheld nvlive nvorder nvresent; do c osd pool rm $p $p --yes-i-really-really-mean-it; done
} >/dev/null 2>&1
trap 'clean_up || true' EXIT
clean_up || true
rule=$(c osd pool get nv3 crush_rule | awk '{print $2}')
for p in nvheld nvlive; do
  c osd pool create $p 16 16 replicated "$rule" --autoscale-mode=off
  c osd pool set $p size 3
done >/dev/null 2>&1
c osd pool set nvheld min_size 3 >/dev/null 2>&1
c osd pool set nvlive min_size 1 >/dev/null 2>&1
wait_clean
podman cp scripts/overload-check.py nvosd-mon:/tmp/overload-check.py
away=${OSDS[2]} here=("${OSDS[@]:0:2}")

# Writes for PGs that are inactive, by CLIENTS with MB each; then DO, if given.
inactive() {  # inactive NAME [CLIENTS MB [DO]]
  local before h served=1 clients=${2:-8} mb=${3:-256}
  scripts/test-cluster.sh nvosd-stop "$away" >/dev/null
  stopped=$away
  for _ in $(seq 60); do [[ $(active nvheld) == 0 && $(active nvlive) == 16 ]] && break; sleep 1; done
  [[ $(active nvheld) == 0 && $(active nvlive) == 16 ]] || fail "$1: active PGs: nvheld $(active nvheld), nvlive $(active nvlive)"
  before=$(downs)
  watch_rss "${here[@]}"
  py hold nvheld "$clients" "$mb" >build/overload.hold 2>&1 &
  h=$!
  for _ in $(seq 60); do [[ $(grep -c queued build/overload.hold) == "$clients" ]] && break; sleep 0.5; done
  [[ -z ${4:-} ]] || { sleep 2; "$4"; }
  py live nvlive 20 || served=0
  stop_watching "$1"
  ((served)) || fail "$1: a client of other PGs was not served"
  kill -0 $h 2>/dev/null || fail "$1: the writes did not wait: $(cat build/overload.hold)"
  scripts/test-cluster.sh nvosd-start "$away" >/dev/null || fail "osd.$away start"
  stopped=
  wait $h || fail "$1: the writes that waited: $(tail -3 build/overload.hold)"
  [[ $(downs) == "$before" ]] || fail "$1: an OSD was marked down"
  wait_clean
  echo "ok   $1: memory bounded, other PGs served, then every write done"
}

if want inactive; then inactive "2 GiB of writes for inactive PGs"; fi
if want stopped; then
  before=$(downs)
  watch_rss "${OSDS[@]}"
  py stopped nvlive 4 20 >build/overload.stopped 2>&1 &
  s=$!
  for _ in $(seq 60); do grep -q "all clients stopped" build/overload.stopped && break; sleep 0.5; done
  served=1
  py live nvlive 15 || served=0
  stop_watching "clients that do not read"
  ((served)) || fail "clients that do not read: another was not served"
  wait $s || fail "the reads of clients that were stopped: $(tail -3 build/overload.stopped)"
  [[ $(downs) == "$before" ]] || fail "clients that do not read: an OSD was marked down"
  echo "ok   4 GiB of replies to clients that do not read: memory bounded, others served, then every read right"
fi
if want cap; then
  # Few enough to be held here with the usual caps, but more than the small ones
  # allow: no message comes any more, until the clients are told to keep them.
  small_caps() {
    c config set osd osd_client_message_cap 16 >/dev/null
    c config set osd osd_client_message_size_cap 4M >/dev/null
    sleep 3
  }
  MORE=100 inactive "caps lowered below what is held" 2 12 small_caps
  # Small caps while it runs, then none at all.
  MORE=100 inactive "caps of 16 messages and 4 MiB"
  py live nvlive 3 || fail "small caps"
  c config set osd osd_client_message_cap 0 >/dev/null
  c config set osd osd_client_message_size_cap 0 >/dev/null
  sleep 3
  py live nvlive 3 || fail "no caps"
  echo "ok   caps changed at runtime"
fi
if want order; then
  # Objects that no OSD of the PG has (as in m4-check.sh absent): more than a
  # client is told to wait for one by one (64), so in the end with the whole PG.
  T=build/nvosd/tools/store/nvosd-store N=80
  # A long log: room for all that the client has under way (see below).
  c config set osd osd_max_pg_log_entries 400000 >/dev/null
  c config set osd osd_target_pg_log_entries_per_osd 400000000 >/dev/null
  c osd pool create nvorder 1 1 replicated "$rule" --autoscale-mode=off >/dev/null 2>&1
  c osd pool set nvorder size 3 >/dev/null 2>&1
  c osd pool set nvorder min_size 1 >/dev/null 2>&1
  wait_clean
  id=$(c osd pool ls detail | awk '$3 == "\x27nvorder\x27" {print $2}')
  read -r prim r1 r2 < <(c pg map "$id.0" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\),\([0-9]*\)\].*/\1 \2 \3/')
  serving() {  # serving OSD...: the PG is active with these
    local want="[$*]"
    for _ in $(seq 60); do
      c pg ls-by-pool nvorder -f json 2>/dev/null | python3 -I -c '
import json, sys
p = json.load(sys.stdin)["pg_stats"][0]
sys.exit(not (p["acting"] == json.loads(sys.argv[1]) and "active" in p["state"]))' "${want// /,}" && return 0
      sleep 1
    done
    fail "order: $id.0 is not served by $*"
  }
  # The entries that the PG's log keeps, by the OSD of the three that keeps the
  # fewest: what an OSD may have for all of its PGs, shared by them, within limits.
  log_length() {
    local all min max o n len least=
    all=$(c config get osd osd_target_pg_log_entries_per_osd)
    min=$(c config get osd osd_min_pg_log_entries) max=$(c config get osd osd_max_pg_log_entries)
    for o in "$prim" "$r1" "$r2"; do
      n=$(c pg ls-by-osd "$o" -f json 2>/dev/null | python3 -I -c 'import json, sys; print(len(json.load(sys.stdin)["pg_stats"]))')
      ((n > 0)) || return 1
      len=$((all > 0 ? all / n : min))
      ((len <= max)) || len=$max
      ((len >= min)) || len=$min
      [[ $least && $least -le $len ]] || least=$len
    done
    echo "$least"
  }
  logged() { c pg ls-by-pool nvorder -f json 2>/dev/null | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["pg_stats"][0]["log_size"])'; }
  osd_stop() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; stopped="${stopped:-} $1"; }
  osd_start() {
    scripts/test-cluster.sh nvosd-start "$1" >/dev/null || fail "osd.$1 start"
    stopped=$(tr ' ' '\n' <<<"$stopped" | grep -vx "$1" | tr '\n' ' ')
  }
  # The appends under way: a quarter of that at most. After an interval change a
  # client sends all that is not answered again, and one of them that was done already
  # is known by its entry in the log. When more writes than the log holds run before
  # it, that is `resent`, not what is looked for here. But
  # there have to be enough for new ones to be sent all the time that the client
  # waits, and just when it is told to go on (overload-check.py fails if not).
  len=$(log_length) && ((len >= 40)) || fail "order: how long is the log of $id.0? (${len:-})"
  most=$((len / 4))
  py names nvorder stream 16 "" || fail "order: objects to append to"
  py names nvorder lost $N first || fail "order: writes"
  osd_stop "$prim"
  serving "$r1" "$r2"
  py names nvorder lost $N second || fail "order: writes without osd.$prim"
  osd_stop "$r1"
  for k in $(seq 0 $((N - 1))); do
    "$T" "build/cluster/osd/$r1/block" rm "$id" "lost.$k" >/dev/null || fail "order: rm of lost.$k on osd.$r1"
  done
  osd_start "$r1"
  serving "$r1" "$r2"
  osd_stop "$r2"
  osd_start "$prim"
  serving "$prim" "$r1"
  c config set osd osd_client_message_cap 16 >/dev/null
  sleep 3
  py order nvorder lost $N $most >build/overload.order 2>&1 &
  h=$!
  for _ in $(seq 60); do grep -q "writes queued" build/overload.order && break; sleep 0.5; done
  sleep 5
  grep -q "writes done" build/overload.order && fail "order: the writes did not wait"
  told=$(grep -oE "clients told to wait: [0-9]+" "build/osd$prim.log" | tail -1) || fail "order: no client was told to wait"
  osd_start "$r2"
  wait $h || fail "order: $(tail -60 build/overload.order)"
  c config rm osd osd_client_message_cap >/dev/null
  wait_clean
  # Does it keep that many, or all there were? (The OSDs report it every few seconds.)
  sent=$(tail -1 build/overload.order | cut -d' ' -f1)
  need=$((sent < len ? sent : len))
  for _ in $(seq 30); do has=$(logged || echo 0); ((has >= need)) && break; sleep 1; done
  ((has >= need)) || fail "order: the log of $id.0 has $has entries, not $need: $most appends at once may be too many"
  echo "ok   writes in order after the client was told to wait with objects and their PG ($(tail -1 build/overload.order); $told; log of $has entries)"
fi
# Writes that are in the log of two OSDs, but not answered, as the third does not answer.
# Their client stops, the interval changes, another one writes more than the log and its dups
# hold, and the first goes on and sends its writes again.
resent() {  # resent another|same: the primary after the change
  local id p r1 r2 h n=100 log there known
  c osd pool create nvresent 1 1 replicated "$rule" --autoscale-mode=off >/dev/null 2>&1
  c osd pool set nvresent size 3 >/dev/null 2>&1
  c osd pool set nvresent min_size 1 >/dev/null 2>&1
  wait_clean
  id=$(c osd pool ls detail | awk '$3 == "\x27nvresent\x27" {print $2}')
  read -r p r1 r2 < <(c pg map "$id.0" | sed 's/.*acting \[\([0-9]*\),\([0-9]*\),\([0-9]*\)\].*/\1 \2 \3/')
  py resent nvresent $n >build/overload.resent 2>&1 &
  h=$!
  for _ in $(seq 60); do grep -q ready build/overload.resent && break; sleep 0.5; done
  kill -STOP "$(cat "build/osd$r2.pid")"
  for _ in $(seq 60); do grep -q "appends sent" build/overload.resent && break; sleep 0.5; done
  grep -q "$n appends sent, 0 answered" build/overload.resent || fail "resent $1: $(tail -3 build/overload.resent)"
  podman exec nvosd-mon pkill -STOP -f "overload-check.py resent"
  if [[ $1 == another ]]; then
    kill -9 "$(cat "build/osd$p.pid")" "$(cat "build/osd$r2.pid")"
    stopped="$p $r2"
    c osd down "$p" "$r2" >/dev/null 2>&1
    log=build/osd$r1.log
  else
    c osd down "$r2" >/dev/null 2>&1
    log=build/osd$p.log
  fi
  py names nvresent other 5000 x || fail "resent $1: writes of the other client"
  grep "may send again, which could then be" "$log" && fail "resent $1: the OSD did not hold them"
  # Without one that was applied and not answered this shows nothing. (Not all are: the primary
  # sends a replica that does not answer only so many.)
  there=$(py count nvresent) || fail "resent $1: the object"
  known=$(grep -oE "[0-9]+ before them" build/overload.resent | cut -d' ' -f1)
  ((there > known)) || fail "resent $1: none was applied without an answer ($there there, $known answered)"
  podman exec nvosd-mon pkill -CONT -f "overload-check.py resent"
  wait $h || fail "resent $1: $(tail -3 build/overload.resent)"
  kill -CONT "$(cat "build/osd$r2.pid")" 2>/dev/null || true
  for o in ${stopped:-}; do scripts/test-cluster.sh nvosd-start "$o" >/dev/null || fail "osd.$o start"; done
  stopped=
  wait_clean
  c osd pool rm nvresent nvresent --yes-i-really-really-mean-it >/dev/null 2>&1
  echo "ok   resent, $1 primary: $(tail -1 build/overload.resent); $((there - known)) were applied and not answered, before 5000 of another client"
}
if want resent || want resent-another || want resent-same; then
  for o in osd_min_pg_log_entries osd_max_pg_log_entries osd_pg_log_dups_tracked; do c config set osd $o 1000 >/dev/null; done
  sleep 3
  for how in another same; do
    if want resent || want "resent-$how"; then resent $how; fi
  done
fi
echo "Overload check passed"
