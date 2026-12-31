#!/usr/bin/env bash
# Live check of full OSDs, on a test cluster of three nvosd OSDs with small
# stores (scripts/quickstart.sh --osds 3 --size 2 --cores 1), and nothing else on
# it. One core: the pools of toofull and noroom have one PG, so all their data is
# in the store of one core, and has to fit there.
#   tiny | mid | large | data | small | mix
#             a pool is filled with that until writes are refused or wait: omap
#             of small, middle and large values, data, or all of it (see
#             full-fill.py). No OSD stops, the map says full, writes with
#             FULL_TRY go on without harm, an OSD restarts while full, all that
#             was acked is there, and deletes give the space back
#   toofull   recovery and backfill to an OSD past the full ratios wait as
#             recovery_toofull and backfill_toofull, also when it gets there
#             during the backfill, and go on when there is room
#   noroom    the same two states when only the store says that there is no room:
#             an object that does not fit beside its old copy, with the OSD far
#             from any ratio. The other objects arrive all the same
#   above     a store above its own end, as a small one with many PGs can be after an
#             upgrade: here the PGs come once it is filled. They peer all the same, the
#             OSD says why it is full, recovery to it pauses, and goes on by itself
#             after deletes
#   waysout   what gets an OSD out when recovery to it waits since OSDs are full: a higher full
#             ratio for a while, and osd_debug_skip_full_check_in_recovery, where OSDs are above
#             95% by use; on a store above its own end (as in above) that option does not
#             help, and fewer PGs do (docs/DESIGN.md, "A full OSD that misses objects")
#   order     writes of one client to one object, some without room, arrive in the
#             order it sent them
#   scripts/full-check.sh [KIND... | order | toofull | noroom | above | waysout | all]   (default all)
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
KINDS=(tiny mid large data small mix)
WHAT=("$@")
((${#WHAT[@]})) || WHAT=(all)
[[ ${WHAT[*]} != all ]] || WHAT=("${KINDS[@]}" order toofull noroom above waysout)
SECONDS_TO_FILL=${FULL_FILL_SECONDS:-120}
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
F() { timeout "$1" podman exec nvosd-mon python3 /tmp/full-fill.py "${@:2}"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; c -s || true; grep -h "commit failed\|abort" build/osd*.log | tail -5; exit 1; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || { echo "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"; exit 1; }
RETRY=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6 --osd-recovery-retry-interval 3 --osd-backfill-retry-interval 3)
# (And nothing held for clients that are gone, or an OSD that comes back needs no backfill.)
SMALL=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1 --resent-log-entries 0)
alive() {
  local o
  for o in "${OSDS[@]}"; do
    kill -0 "$(cat "build/osd$o.pid" 2>/dev/null)" 2>/dev/null || fail "osd.$o stopped: $*"
  done
}
restart() {
  local o=$1
  shift
  scripts/test-cluster.sh nvosd-stop "$o" >/dev/null || fail "stop of osd.$o"
  scripts/test-cluster.sh nvosd-start "$o" "${RETRY[@]}" "$@" >/dev/null || fail "start of osd.$o"
}
used() { c osd df -f json | python3 -I -c 'import json, sys; print(max(int(n["utilization"]) for n in json.load(sys.stdin)["nodes"]))'; }
until_() {  # SECONDS WHAT COMMAND...
  local n=$1 what=$2
  shift 2
  for _ in $(seq "$n"); do "$@" && return 0; sleep 1; done
  fail "$what: not within $n s"
}
full() { [[ $(c health detail) == *"OSD_FULL"* ]]; }
not_full() { local h; h=$(c health detail) && [[ $h == HEALTH_* && $h != *"OSD_FULL"* ]]; }
clean() {
  local s re='^([0-9]+) pgs: ([0-9]+) active\+clean;'
  s=$(c pg stat 2>/dev/null || true)
  [[ $s =~ $re && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]]
}
# The pool's PGs take writes: not at once when an OSD went away (its read lease
# must run out first).
writable() { ! c pg ls-by-pool "$1" 2>/dev/null | awk 'NR > 1 && $1 ~ /^[0-9]+\./' | grep -qE "peering|wait|unknown|inactive|stale"; }
away() {  # POOL: after an OSD was stopped
  sleep 2
  until_ 60 "pool $1 without osd.$v" writable "$1"
}
pgs_say() { [[ $(c pg dump pgs_brief 2>/dev/null) == *"$1"* ]]; }
pool() {  # NAME PGS
  c osd pool create "$1" "$2" "$2" replicated "${RULE:-nv}" --autoscale-mode=off >/dev/null 2>&1 || fail "pool $1"
  c osd pool set "$1" size 3 >/dev/null 2>&1 && c osd pool set "$1" min_size 2 >/dev/null 2>&1 || fail "size of pool $1"
  [[ $(c osd pool get "$1" size) == "size: 3" ]] || fail "pool $1 has no three copies"
  c osd pool application enable "$1" check >/dev/null 2>&1 || true
}
drop_pool() {
  c osd pool rm "$1" "$1" --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "removing pool $1"
  podman exec nvosd-mon rm -f "/tmp/full-$1.json"  # what was acked, for a next one of that name
}
below() { (($(used) < $1)); }

podman cp scripts/full-fill.py nvosd-mon:/tmp/full-fill.py
# Each ratio counts as no lower than the one before it.
ratios() { c osd set-nearfull-ratio "$1" && c osd set-backfillfull-ratio "$2" && c osd set-full-ratio "$3"; } >/dev/null 2>&1
restore() { ratios 0.85 0.90 0.95; }
pg_limit() { c config rm global mon_max_pg_per_osd >/dev/null 2>&1 || true; }  # (above raises it)
SKIP=osd_debug_skip_full_check_in_recovery
no_skip() { c config rm osd $SKIP >/dev/null 2>&1 || true; }  # (waysout sets it)
trap "restore; pg_limit; no_skip" EXIT

fill() {
  local kind=$1 p=full-$1 o=${OSDS[$((RANDOM % 3))]}
  pool "$p" 16
  F $((SECONDS_TO_FILL + 60)) "$p" fill "$kind" "$SECONDS_TO_FILL" || fail "$kind: the pool did not get full"
  sleep 3
  alive "$kind: filled"
  echo "     $(used)% used on the fullest OSD"
  F 60 "$p" churn 10
  alive "$kind: writes on a full pool"
  until_ 30 "$kind: the map says full" full
  restart "$o"
  until_ 120 "$kind: clean after osd.$o restarted while full" clean
  F 200 "$p" verify || fail "$kind: data"
  F 200 "$p" delete 100 || fail "$kind: deletes on a full pool"
  alive "$kind: deletes"
  until_ 60 "$kind: the space is back" below 30
  until_ 20 "$kind: no longer full" not_full
  F 60 "$p" fill "$kind" 2 || [[ $? == 2 ]] || fail "$kind: writes after the deletes"
  alive "$kind: writes again"
  drop_pool "$p"
  ok "full of $kind"
}

order() {
  pool full-order 16
  F $((SECONDS_TO_FILL + 60)) full-order fill data "$SECONDS_TO_FILL" || fail "order: the pool did not get full"
  F 160 full-order order 30 || fail "order"
  alive "order"
  drop_pool full-order
  until_ 60 "order: the space is back" below 30
  ok "writes that had to wait for room are in order"
}

toofull() {
  local v=${OSDS[2]} o
  for o in "${OSDS[@]}"; do restart "$o" "${SMALL[@]}"; done
  pool toofull 1
  until_ 60 "clean" clean
  F 60 toofull fill small 2 && fail "writes were refused" || [[ $? == 2 ]] || fail "writes"
  # Recovery: what osd.$v missed is in the log. (All OSDs are past a ratio of
  # 1%: a store counts what it keeps for itself.)
  restart "$v" --osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000
  for o in "${OSDS[@]:0:2}"; do restart "$o" --osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000; done
  until_ 60 "clean" clean
  scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
  away toofull
  F 60 toofull fill mid 40 1500 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  ratios 0.01 0.01 0.01
  until_ 30 "the OSDs are full" full
  scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" >/dev/null || fail "start of osd.$v"
  until_ 40 "recovery_toofull" pgs_say recovery_toofull
  alive "recovery to a full OSD"
  restore
  until_ 90 "clean once there is room" clean
  F 100 toofull verify || fail "data after the recovery"
  ok "recovery to a full OSD waits as recovery_toofull"
  # Backfill: refused at the start.
  for o in "${OSDS[@]}"; do restart "$o" "${SMALL[@]}"; done
  until_ 60 "clean" clean
  scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
  away toofull
  F 80 toofull fill small 60 60000 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  ratios 0.01 0.01 0.95
  scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" "${SMALL[@]}" >/dev/null || fail "start of osd.$v"
  until_ 40 "backfill_toofull" pgs_say backfill_toofull
  alive "backfill to a full OSD"
  # And while it runs: room for a moment at a time, less than a backfill takes
  # and long enough for a try (every 3 s) to fall into one.
  for _ in $(seq 12); do
    c osd set-backfillfull-ratio 0.90 >/dev/null 2>&1
    sleep 1.2
    c osd set-backfillfull-ratio 0.01 >/dev/null 2>&1
    sleep 1
    if clean || grep -q "backfill stops: too full" "build/osd$v.log"; then break; fi
  done
  if grep -q "backfill stops: too full" "build/osd$v.log"; then ok "a backfill under way stops as backfill_toofull"
  else echo "     (the backfill was over before the ratio changed)"; fi
  alive "a backfill under way"
  restore
  until_ 90 "clean once there is room" clean
  F 100 toofull verify || fail "data after the backfill"
  drop_pool toofull
  ok "backfill to a full OSD waits as backfill_toofull"
}

# How many objects of the pool some OSD has not.
missing() { c pg ls-by-pool "$1" -f json | python3 -I -c 'import json, sys; print(sum(p["stat_sum"]["num_objects_degraded"] for p in json.load(sys.stdin)["pg_stats"]))'; }
# (All objects of a backfill count as degraded until it is done.)
only_one_left() {
  if [[ $1 == recovery ]]; then [[ $(missing noroom) == 1 ]]
  else grep -qE "backfill of osd.$2 stalled, 1[0-9][0-9] objects pushed, 1 not" build/osd*.log; fi
}
no_longer() { ! pgs_say "$1"; }

noroom() {
  local v=${OSDS[2]} o what mib
  for what in recovery backfill; do
    local opts=("${SMALL[@]}")
    [[ $what == backfill ]] || opts=(--osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000)
    for o in "${OSDS[@]}"; do restart "$o" "${opts[@]}"; done
    pool noroom 1
    until_ 60 "clean" clean
    # A quarter of the store for the object, and half of it for data.
    mib=$(c osd df -f json | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["nodes"][0]["kb"] // 1024)')
    F 100 noroom giant $((mib / 4)) || fail "the large object"
    F 60 noroom fill data 50 $((52 * mib / 400)) && fail "writes were refused" || [[ $? == 2 ]] || fail "writes"
    until_ 60 "clean" clean
    scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
    away noroom
    F 60 noroom touch || fail "a write to the large object"
    F 60 noroom fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
    sleep 3
    echo "     $(used)% used before the $what"
    scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" "${opts[@]}" >/dev/null || fail "start of osd.$v"
    until_ 60 "${what}_toofull" pgs_say "${what}_toofull"
    grep -q "cannot store .*giant.*no room" "build/osd$v.log" || fail "$what: osd.$v did not refuse the object for want of room"
    until_ 90 "$what: the other objects are there" only_one_left "$what" "$v"
    alive "$what of an object with no room for it"
    F 60 noroom delete 100 data || fail "deletes"
    until_ 150 "$what: clean once there is room" clean
    until_ 10 "$what: no longer toofull" no_longer toofull
    F 200 noroom verify || fail "$what: data"
    alive "$what"
    drop_pool noroom
    until_ 60 "the space is back" below 30
    ok "$what of an object with no room for it waits as ${what}_toofull"
  done
}

peered() { ! c pg dump pgs_brief 2>/dev/null | awk '$1 ~ /^[0-9]+\./ {print $2}' | grep -qE "peering|unknown|creating|inactive|stale|down"; }

above() {
  local v=${OSDS[2]} o mib pgs left
  for o in "${OSDS[@]}"; do restart "$o" --osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000; done
  pool above 1
  until_ 60 "clean" clean
  mib=$(c osd df -f json | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["nodes"][0]["kb"] // 1024)')
  # 60% of the store for data, in 4 MiB each; then so many PGs that it ends at some 45%.
  F 100 above fill data 90 $((60 * mib / 400)) && fail "writes were refused" || [[ $? == 2 ]] || fail "writes"
  until_ 60 "clean" clean
  scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
  away above
  F 60 above fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  pgs=$((57 * mib / 450))
  c config set global mon_max_pg_per_osd 600 >/dev/null 2>&1 || fail "mon_max_pg_per_osd"
  pool above-pgs "$pgs"
  until_ 90 "above: the map says full" full
  scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" --osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000 >/dev/null ||
    fail "start of osd.$v"
  until_ 120 "above: $pgs PGs peer on full OSDs" peered
  echo "     $(used)% used with $pgs PGs more"
  for o in "${OSDS[@]}"; do grep -q "PGs are many for a store of" "build/osd$o.log" || fail "above: osd.$o does not say why it is full"; done
  until_ 60 "above: recovery_toofull" pgs_say recovery_toofull
  left=$(missing above)
  ((left > 0)) || fail "above: nothing is left to recover"
  sleep 15
  [[ $(missing above) == "$left" ]] || fail "above: recovery went on though the OSD is full"
  alive "recovery to a store above its end"
  F 60 above delete 100 data || fail "above: deletes"
  until_ 60 "above: no longer full" not_full
  until_ 150 "above: clean once there is room" clean
  until_ 10 "above: no longer toofull" no_longer toofull
  F 200 above verify || fail "above: data"
  alive "above"
  drop_pool above
  drop_pool above-pgs
  pg_limit
  until_ 60 "the space is back" below 30
  ok "recovery to a store above its end pauses, and goes on after deletes"
}

# Before anything runs: toofull, noroom and above need a store of 1000 MiB for the core of
# their PG, and noroom takes its sizes from the whole OSD.
if [[ " ${WHAT[*]} " =~ \ (toofull|noroom|above)\  ]]; then
  for o in "${OSDS[@]}"; do
    cores=$(sed -nE 's/^osd\.[0-9]+ listening on .*, ([0-9]+) cores?$/\1/p' "build/osd$o.log" | tail -1)
    [[ -n $cores ]] || fail "cannot tell from build/osd$o.log how many cores osd.$o has"
    mib=$(c osd df -f json | python3 -I -c 'import json, sys; print(next(n["kb"] for n in json.load(sys.stdin)["nodes"] if n["id"] == int(sys.argv[1])) // 1024)' "$o")
    if ((mib / cores < 1000)) || { ((cores > 1)) && [[ " ${WHAT[*]} " =~ \ (noroom|above)\  ]]; }; then
      echo "toofull, noroom and above do not fit: osd.$o has $mib MiB on $cores core(s). They need a cluster of"
      echo "scripts/quickstart.sh --osds 3 --size 2 --cores 1. (${KINDS[*]} and order also run on this one.)"
      exit 1
    fi
  done
fi

# The use of the fullest OSD in thousandths, as `used` in per cent.
used_1000() { c osd df -f json | python3 -I -c 'import json, sys; print(int(max(10 * n["utilization"] for n in json.load(sys.stdin)["nodes"])))'; }
stalled() {  # POOL WHAT: recovery waits, and not only between two tries
  local left
  until_ 60 "$2: recovery_toofull" pgs_say recovery_toofull
  left=$(missing "$1")
  ((left > 0)) || fail "$2: nothing is left to recover"
  sleep 15
  [[ $(missing "$1") == "$left" ]] || fail "$2: recovery went on though an OSD is full"
  echo "     $2: $left objects wait, $(($(used_1000) / 10)).$(($(used_1000) % 10))% used"
}
nothing_missing() { [[ $(missing "$1") == 0 ]]; }
waysout() {
  local v=${OSDS[2]} o mib pgs way left long=(--osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000)
  # The 32 PGs of quickstart.sh's pool alone would make these stores full before 95%.
  if [[ $(c osd pool ls) == *nv3* ]]; then
    [[ $(c df -f json | python3 -I -c 'import json, sys; print(sum(p["stats"]["objects"] for p in json.load(sys.stdin)["pools"] if p["name"] == "nv3"))') == 0 ]] ||
      fail "waysout: pool nv3 is not empty, and has to go"
    c osd pool rm nv3 nv3 --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "removing pool nv3"
  fi
  for way in ratio option; do
    for o in "${OSDS[@]}"; do restart "$o" "${long[@]}"; done
    pool waysout 1
    until_ 60 "clean" clean
    mib=$(c osd df -f json | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["nodes"][0]["kb"] // 1024)')
    # Up to 92% with large objects; then, while osd.$v is away, small ones until clients are stopped at 95%.
    F 150 waysout fill data 140 $((85 * mib / 400)) && fail "$way: writes were refused" || [[ $? == 2 ]] || fail "$way: writes"
    sleep 3
    while (($(used_1000) < 920)); do
      F 30 waysout fill data 20 2 && fail "$way: writes were refused" || [[ $? == 2 ]] || fail "$way: writes"
      sleep 3
    done
    until_ 60 "clean" clean
    scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
    away waysout
    # Some at a time: the map says full some seconds later, and by then the use would be past 96%.
    for _ in $(seq 60); do
      ! full || break
      F 40 waysout fill small 30 400 && break || [[ $? == 2 ]] || fail "$way: writes with osd.$v away"
      sleep 4
    done
    until_ 30 "$way: the map says full" full
    (($(used_1000) >= 950)) || fail "$way: not above 95% by use"
    (($(used_1000) < 960)) || fail "$way: above 96%"
    scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" "${long[@]}" >/dev/null || fail "$way: start of osd.$v"
    stalled waysout "$way"
    if [[ $way == ratio ]]; then
      c osd set-full-ratio 0.96 >/dev/null 2>&1 || fail "set-full-ratio"
    else
      c config set osd $SKIP true >/dev/null 2>&1 || fail "$SKIP"
    fi
    until_ 150 "$way: nothing is missing" nothing_missing waysout
    until_ 60 "$way: clean" clean
    restore; no_skip
    until_ 30 "$way: full as before, at 95%" full
    clean || fail "$way: not clean with the usual settings"
    alive "$way"
    F 60 waysout delete 50 data || fail "$way: deletes"
    until_ 60 "$way: no longer full" not_full
    F 200 waysout verify || fail "$way: data"
    drop_pool waysout
    until_ 60 "the space is back" below 30
    ok "OSDs above 95%: recovery goes on with $([[ $way == ratio ]] && echo "a full ratio of 0.96" || echo "$SKIP")"
  done
  # The store is above its own end, for the room it keeps for each PG.
  for o in "${OSDS[@]}"; do restart "$o" "${long[@]}"; done
  pool waysout 1
  until_ 60 "clean" clean
  F 100 waysout fill data 90 $((60 * mib / 400)) && fail "writes were refused" || [[ $? == 2 ]] || fail "writes"
  until_ 60 "clean" clean
  scripts/test-cluster.sh nvosd-stop "$v" >/dev/null
  away waysout
  F 60 waysout fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  pgs=$((57 * mib / 450))
  c config set global mon_max_pg_per_osd 600 >/dev/null 2>&1 || fail "mon_max_pg_per_osd"
  pool waysout-pgs "$pgs"
  until_ 90 "many PGs: the map says full" full
  scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" "${long[@]}" >/dev/null || fail "start of osd.$v"
  until_ 120 "many PGs: they peer on full OSDs" peered
  stalled waysout "many PGs"
  left=$(missing waysout)
  c osd set-full-ratio 0.96 >/dev/null 2>&1 || fail "set-full-ratio"
  sleep 20
  [[ $(missing waysout) == "$left" ]] || fail "many PGs: a higher full ratio helps, against the docs"
  restore
  c config set osd $SKIP true >/dev/null 2>&1 || fail "$SKIP"
  sleep 40
  [[ $(missing waysout) == "$left" ]] || fail "many PGs: $SKIP helps, against the docs"
  grep -q "cannot store .*no room" "build/osd$v.log" || fail "many PGs: osd.$v refused nothing, so $SKIP was not tried"
  no_skip
  alive "many PGs"
  drop_pool waysout-pgs
  until_ 60 "fewer PGs: no longer full" not_full
  until_ 150 "fewer PGs: clean" clean
  F 200 waysout verify || fail "fewer PGs: data"
  alive "fewer PGs"
  drop_pool waysout
  pg_limit
  until_ 60 "the space is back" below 30
  ok "a store above its own end: recovery goes on with fewer PGs, not with a higher ratio or $SKIP"
}
for w in "${WHAT[@]}"; do
  # What ran before may have filled the OSDs, and the flag stays a while: a pool made
  # now would get nothing.
  until_ 90 "$w: the space of what ran before is back" below 30
  until_ 90 "$w: no OSD is full" not_full
  if [[ $w == order || $w == toofull || $w == noroom || $w == above || $w == waysout ]]; then "$w"
  elif [[ " ${KINDS[*]} " == *" $w "* ]]; then fill "$w"
  else echo "unknown: $w (one of ${KINDS[*]} order toofull noroom above waysout all)"; exit 1; fi
done
if grep -h "store commit failed" build/osd*.log; then fail "a commit failed"; fi
echo "all checks passed"
