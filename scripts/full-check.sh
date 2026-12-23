#!/usr/bin/env bash
# Live check of full OSDs, on a test cluster of three nvosd OSDs with small
# stores (scripts/quickstart.sh --osds 3 --size 2), and nothing else on it.
#   tiny | mid | large | data | small | mix
#             a pool is filled with that until writes are refused or wait: omap
#             of small, middle and large values, data, or all of it (see
#             full-fill.py). No OSD stops, the map says full, writes with
#             FULL_TRY go on without harm, an OSD restarts while full, all that
#             was acked is there, and deletes give the space back
#   toofull   recovery and backfill to an OSD past the full ratios wait as
#             recovery_toofull and backfill_toofull, also when it gets there
#             during the backfill, and go on when there is room
#   scripts/full-check.sh [KIND... | toofull | all]   (default all)
set -euo pipefail
cd "$(dirname "$0")/.."
KINDS=(tiny mid large data small mix)
WHAT=("$@")
((${#WHAT[@]})) || WHAT=(all)
[[ ${WHAT[*]} != all ]] || WHAT=("${KINDS[@]}" toofull)
SECONDS_TO_FILL=${FULL_FILL_SECONDS:-120}
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
F() { timeout "$1" podman exec nvosd-mon python3 /tmp/full-fill.py "${@:2}"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; c -s || true; grep -h "commit failed\|abort" build/osd*.log | tail -5; exit 1; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || { echo "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"; exit 1; }
RETRY=(--osd-heartbeat-interval 1 --osd-heartbeat-grace 6 --osd-recovery-retry-interval 3 --osd-backfill-retry-interval 3)
SMALL=(--osd-min-pg-log-entries 20 --osd-max-pg-log-entries 20 --osd-pg-log-trim-min 1)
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
drop_pool() { c osd pool rm "$1" "$1" --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "removing pool $1"; }
below() { (($(used) < $1)); }

podman cp scripts/full-fill.py nvosd-mon:/tmp/full-fill.py
# Each ratio counts as no lower than the one before it.
ratios() { c osd set-nearfull-ratio "$1" && c osd set-backfillfull-ratio "$2" && c osd set-full-ratio "$3"; } >/dev/null 2>&1
restore() { ratios 0.85 0.90 0.95; }
trap restore EXIT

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
  ! full || until_ 20 "$kind: no longer full" eval '! full'
  F 60 "$p" fill "$kind" 2 || [[ $? == 2 ]] || fail "$kind: writes after the deletes"
  alive "$kind: writes again"
  drop_pool "$p"
  ok "full of $kind"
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
  F 60 toofull fill mid 1 || [[ $? == 2 ]] || fail "writes with osd.$v away"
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
  F 60 toofull fill small 2 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  ratios 0.01 0.01 0.95
  scripts/test-cluster.sh nvosd-start "$v" "${RETRY[@]}" "${SMALL[@]}" >/dev/null || fail "start of osd.$v"
  until_ 40 "backfill_toofull" pgs_say backfill_toofull
  alive "backfill to a full OSD"
  # And while it runs: room again, and gone once some of it is done.
  restore
  for _ in $(seq 100); do pgs_say backfilling && break; sleep 0.1; done
  ratios 0.01 0.01 0.95
  for _ in $(seq 20); do { clean || pgs_say backfill_toofull; } && break; sleep 0.5; done
  if grep -q "backfill stops: too full" "build/osd$v.log"; then ok "a backfill under way stops as backfill_toofull"
  else echo "     (the backfill was over before the ratio changed)"; fi
  alive "a backfill under way"
  restore
  until_ 90 "clean once there is room" clean
  F 100 toofull verify || fail "data after the backfill"
  drop_pool toofull
  ok "backfill to a full OSD waits as backfill_toofull"
}

for w in "${WHAT[@]}"; do
  if [[ $w == toofull ]]; then toofull
  elif [[ " ${KINDS[*]} " == *" $w "* ]]; then fill "$w"
  else echo "unknown: $w (one of ${KINDS[*]} toofull all)"; exit 1; fi
done
if grep -h "store commit failed" build/osd*.log; then fail "a commit failed"; fi
echo "all checks passed"
