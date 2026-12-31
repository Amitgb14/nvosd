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
#             help, and fewer PGs do (docs/DESIGN.md, "A full OSD that misses objects").
#             Pool nv3 is removed meanwhile, and made again at the end. It must be empty, and have
#             nothing that would be lost: snapshots (ever), quotas, compression, other settings
#   order     writes of one client to one object, some without room, arrive in the
#             order it sent them
#   scripts/full-check.sh [KIND... | order | toofull | noroom | above | waysout | all]   (default all)
# At the end, and when it is stopped, it puts back the usual full ratios, the options and the PG limit. The OSD
# that it stopped runs again, the pools that it made go, and nv3 is there. It says what it could not put back.
# (Not after kill -9.) The OSDs keep the options that the last step started them with.
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
KINDS=(tiny mid large data small mix)
WHAT=("$@")
((${#WHAT[@]})) || WHAT=(all)
[[ ${WHAT[*]} != all ]] || WHAT=("${KINDS[@]}" order toofull noroom above waysout)
SECONDS_TO_FILL=${FULL_FILL_SECONDS:-120}
c() { timeout "${C_SECONDS:-60}" podman exec nvosd-mon ceph "$@"; }
F() { timeout "$1" podman exec nvosd-mon python3 /tmp/full-fill.py "${@:2}"; }
exec {SAY}>&1  # for clean_up(); an OSD must not keep it open
tc() { scripts/test-cluster.sh "$@" {SAY}>&-; }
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
AWAY=  # an OSD that is stopped, or being stopped or started: the clean-up starts it
stop_osd() {
  AWAY=$1
  tc nvosd-stop "$1" >/dev/null || fail "stop of osd.$1"
}
start_osd() {  # ID [OPTIONS...]
  tc nvosd-start "$1" "${RETRY[@]}" "${@:2}" >/dev/null || fail "start of osd.$1"
  AWAY=
}
restart() {
  stop_osd "$1"
  start_osd "$@"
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
POOLS=()  # those that are there: the clean-up removes them
pool() {  # NAME PGS
  local r=0
  has_pool "$1" || r=$?  # (somebody may have made it since the start)
  ((r == 1)) || fail "pool $1 is there already, or the pools cannot be listed: it is not made, and not removed"
  POOLS+=("$1")
  c osd pool create "$1" "$2" "$2" replicated "${RULE:-nv}" --autoscale-mode=off >/dev/null 2>&1 || fail "pool $1"
  c osd pool set "$1" size 3 >/dev/null 2>&1 && c osd pool set "$1" min_size 2 >/dev/null 2>&1 || fail "size of pool $1"
  [[ $(c osd pool get "$1" size) == "size: 3" ]] || fail "pool $1 has no three copies"
  c osd pool application enable "$1" check >/dev/null 2>&1 || true
}
drop_pool() {
  c osd pool rm "$1" "$1" --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "removing pool $1"
  podman exec nvosd-mon rm -f "/tmp/full-$1.json"  # what was acked, for a next one of that name
  local p rest=()
  for p in "${POOLS[@]}"; do [[ $p == "$1" ]] || rest+=("$p"); done
  POOLS=("${rest[@]}")
}
below() { (($(used) < $1)); }

# Each ratio counts as no lower than the one before it.
ratios() { c osd set-nearfull-ratio "$1" && c osd set-backfillfull-ratio "$2" && c osd set-full-ratio "$3"; } >/dev/null 2>&1
restore() { ratios 0.85 0.90 0.95; }
pg_limit() { c config rm global mon_max_pg_per_osd >/dev/null 2>&1 || true; }  # (above raises it)
# Not for all OSDs: past the failsafe ratio, ceph-osd aborts when it gets a push.
SKIP=osd_debug_skip_full_check_in_recovery SKIP_WHO=osd/class:nvosd
skip() { c config set $SKIP_WHO $SKIP true >/dev/null 2>&1 || fail "$SKIP"; }
no_skip() { c config rm $SKIP_WHO $SKIP >/dev/null 2>&1 || true; }

# ---- Pool nv3, for waysout
has_pool() {
  local all
  all=$(c osd pool ls) || return 2
  grep -qxF -- "$1" <<<"$all"
}
# What makes nv3 more than an empty pool that make_nv3() can make again, one a line. Its settings:
nv3_has_more() {
  c osd dump -f json | python3 -I -c '
import json, sys
p = next(p for p in json.load(sys.stdin)["pools"] if p["pool_name"] == "nv3")
usual = {"snap_seq": 0, "pool_snaps": [], "removed_snaps": "[]", "quota_max_bytes": 0, "quota_max_objects": 0, "tiers": [],
         "tier_of": -1, "read_tier": -1, "write_tier": -1, "erasure_code_profile": "", "hit_set_count": 0,
         "expected_num_objects": 0, "fast_read": False, "is_stretch_pool": False, "options": {}, "pg_placement_num": p["pg_num"]}
for k, v in usual.items():
    if p.get(k, v) != v: print("%s: %s" % (k, json.dumps(p[k])))
new = {"hashpspool", "split_reads", "supports_omap", "creating", "nearfull", "backfillfull", "full"}
for f in sorted(set(p["flags_names"].split(",")) - new - {""}): print("flag " + f)
for app, m in p["application_metadata"].items():
    if m: print("metadata of application %s: %s" % (app, json.dumps(m)))'
}
# As the OSDs last reported it, some seconds ago. It has what `rados ls` does not list: objects that are left
# in snapshots only.
nv3_counted() {
  c df -f json | python3 -I -c 'import json, sys; print(*[p["stats"]["objects"] for p in json.load(sys.stdin)["pools"] if p["name"] == "nv3"])'
}
none_counted() { [[ $(nv3_counted) == 0 ]]; }
nv3_may_go() {
  local more objects r=0
  has_pool nv3 || r=$?
  ((r != 1)) || return 0
  ((r == 0)) || fail "waysout: cannot list the pools"
  more=$(nv3_has_more) || fail "waysout: cannot tell what pool nv3 has, and it has to go"
  [[ -z $more ]] || fail "waysout: pool nv3 has to go, and this would be lost: ${more//$'\n'/, }"
  for _ in $(seq 15); do ! none_counted || break; sleep 1; done  # (what was removed just now still counts)
  none_counted || fail "waysout: pool nv3 is not empty by ceph df, and has to go"
  # The pool itself, last: what came since is not in the reports.
  objects=$(timeout 60 podman exec nvosd-mon rados -p nv3 ls --all) || fail "waysout: cannot tell if pool nv3 is empty, and it has to go"
  [[ -z $objects ]] || fail "waysout: pool nv3 is not empty, and has to go"
}
nv3_is() {
  local k v
  for k in pg_num size min_size crush_rule pg_autoscale_mode; do
    v=$(c osd pool get nv3 $k) || return 1
    echo "${v##*: }"
  done
  c osd pool application get nv3 -f json | python3 -I -c 'import json, sys; print(*json.load(sys.stdin), sep="\n")'
}
NV3=  # what it was like, once it may be gone
remove_nv3() {
  local is r=0
  nv3_may_go
  has_pool nv3 || r=$?
  ((r != 1)) || return 0
  is=$(nv3_is) || fail "waysout: cannot tell what pool nv3 is like"
  NV3=$is
  c osd pool rm nv3 nv3 --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "removing pool nv3"
}
make_nv3() {  # also when it is there, or half made
  local is app
  mapfile -t is <<<"$NV3"
  c osd pool create nv3 "${is[0]}" "${is[0]}" replicated "${is[3]}" --autoscale-mode="${is[4]}" || return 1
  c osd pool set nv3 size "${is[1]}" --yes-i-really-mean-it || return 1
  c osd pool set nv3 min_size "${is[2]}" || return 1
  for app in "${is[@]:5}"; do
    [[ -z $app ]] || c osd pool application enable nv3 "$app" --yes-i-really-mean-it || return 1
  done
  [[ $(nv3_is) == "$NV3" ]] && NV3=
}

# ---- The clean-up. Whatever fails in it, the rest is done.
LEFT=
put_back() {  # COMMAND...: false if it could not
  local n
  for n in 1 2 3; do
    "$@" >/dev/null 2>&1 && return 0  # (in a trap, "return" alone gives what was before it)
    [[ ! $LEFT ]] || break  # (the monitor may be gone: not three times for each)
    sleep 2
  done
  LEFT=1
  [[ $1 != c ]] || set -- ceph "${@:2}"
  echo "FAIL not put back: $*"
  return 1
}
gone() {
  local r=0
  has_pool "$1" || r=$?
  ((r != 0)) || c osd pool rm "$1" "$1" --yes-i-really-really-mean-it || return 1
  ((r != 2)) && podman exec nvosd-mon rm -f "/tmp/full-$1.json"  # (also when it is gone: stopped between the two)
}
clean_up() {
  trap : INT TERM HUP  # (not '': the OSD that is started here would ignore them, too)
  exec >&$SAY 2>&1     # (a stop can come in a function whose output goes to /dev/null)
  set +e
  local o=$AWAY p C_SECONDS=20
  put_back c config rm $SKIP_WHO $SKIP
  put_back c config rm global mon_max_pg_per_osd
  put_back c osd set-nearfull-ratio 0.85
  put_back c osd set-backfillfull-ratio 0.90
  put_back c osd set-full-ratio 0.95
  for p in "${POOLS[@]}"; do put_back gone "$p"; done
  if [[ $o ]]; then
    put_back tc nvosd-stop "$o"  # (it may still be ending)
    [[ ! -f build/osd$o.log ]] || cp "build/osd$o.log" "build/osd$o-before-clean-up.log"  # the start writes a new one
    put_back tc nvosd-start "$o" "${RETRY[@]}"
  fi
  [[ ! $NV3 ]] || put_back make_nv3 || echo "     nv3 had (PGs, size, min_size, rule, autoscale mode, applications): ${NV3//$'\n'/ }"
  [[ ! $LEFT ]] || exit 1
}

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
  stop_osd "$v"
  away toofull
  F 60 toofull fill mid 40 1500 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  ratios 0.01 0.01 0.01
  until_ 30 "the OSDs are full" full
  start_osd "$v"
  until_ 40 "recovery_toofull" pgs_say recovery_toofull
  alive "recovery to a full OSD"
  restore
  until_ 90 "clean once there is room" clean
  F 100 toofull verify || fail "data after the recovery"
  ok "recovery to a full OSD waits as recovery_toofull"
  # Backfill: refused at the start.
  for o in "${OSDS[@]}"; do restart "$o" "${SMALL[@]}"; done
  until_ 60 "clean" clean
  stop_osd "$v"
  away toofull
  F 80 toofull fill small 60 60000 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  ratios 0.01 0.01 0.95
  start_osd "$v" "${SMALL[@]}"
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
    stop_osd "$v"
    away noroom
    F 60 noroom touch || fail "a write to the large object"
    F 60 noroom fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
    sleep 3
    echo "     $(used)% used before the $what"
    start_osd "$v" "${opts[@]}"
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
  stop_osd "$v"
  away above
  F 60 above fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  pgs=$((57 * mib / 450))
  c config set global mon_max_pg_per_osd 600 >/dev/null 2>&1 || fail "mon_max_pg_per_osd"
  pool above-pgs "$pgs"
  until_ 90 "above: the map says full" full
  start_osd "$v" --osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000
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

# Before anything is touched: the pools that the steps make, and remove, are not there. ("create" is content with one
# that is.)
there=$(c osd pool ls) || fail "cannot list the pools"
for w in "${WHAT[@]}"; do
  case $w in
    order) names=(full-order) ;;
    toofull | noroom) names=("$w") ;;
    above | waysout) names=("$w" "$w-pgs") ;;
    *) names=("full-$w") ;;
  esac
  for p in "${names[@]}"; do
    ! grep -qxF -- "$p" <<<"$there" || { echo "pool $p is there already, and $w would write to it and remove it"; exit 1; }
  done
done
# Also before: toofull, noroom, above and waysout need a store of 1000 MiB for the core of
# their PG, and all but toofull take their sizes from the whole OSD.
if [[ " ${WHAT[*]} " =~ \ (toofull|noroom|above|waysout)\  ]]; then
  for o in "${OSDS[@]}"; do
    cores=$(sed -nE 's/^osd\.[0-9]+ listening on .*, ([0-9]+) cores?$/\1/p' "build/osd$o.log" | tail -1)
    [[ -n $cores ]] || fail "cannot tell from build/osd$o.log how many cores osd.$o has"
    mib=$(c osd df -f json | python3 -I -c 'import json, sys; print(next(n["kb"] for n in json.load(sys.stdin)["nodes"] if n["id"] == int(sys.argv[1])) // 1024)' "$o")
    if ((mib / cores < 1000)) || { ((cores > 1)) && [[ " ${WHAT[*]} " =~ \ (noroom|above|waysout)\  ]]; }; then
      echo "toofull, noroom, above and waysout do not fit: osd.$o has $mib MiB on $cores core(s). They need a cluster of"
      echo "scripts/quickstart.sh --osds 3 --size 2 --cores 1. (${KINDS[*]} and order also run on this one.)"
      exit 1
    fi
  done
fi
[[ " ${WHAT[*]} " != *" waysout "* ]] || nv3_may_go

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
above_95() { full && (($(used_1000) >= 950)); }
nothing_missing() { [[ $(missing "$1") == 0 ]]; }
waysout() {
  local v=${OSDS[2]} o mib pgs way left long=(--osd-min-pg-log-entries 100000 --osd-max-pg-log-entries 100000)
  # The 32 PGs of quickstart.sh's pool alone would make these stores full before 95%.
  remove_nv3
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
    stop_osd "$v"
    away waysout
    # Some at a time: the map says full some seconds later, and by then the use would be past 96%. At the limit
    # it goes up and down a little, as checkpoints free space, and what is reported is some seconds old. So while
    # the map says full nothing is written, and it goes on if that was only for a moment.
    for _ in $(seq 60); do
      if full; then
        sleep 5
        ! above_95 || break
        continue
      fi
      F 40 waysout fill small 30 400 || [[ $? == 2 ]] || full || fail "$way: writes with osd.$v away"  # (full: just now)
      sleep 4
    done
    above_95 || fail "$way: not full and above 95% by use, but $(used_1000) in thousandths"
    (($(used_1000) < 960)) || fail "$way: above 96%"
    start_osd "$v" "${long[@]}"
    stalled waysout "$way"
    if [[ $way == ratio ]]; then
      c osd set-full-ratio 0.96 >/dev/null 2>&1 || fail "set-full-ratio"
    else
      skip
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
  stop_osd "$v"
  away waysout
  F 60 waysout fill small 20 60 || [[ $? == 2 ]] || fail "writes with osd.$v away"
  pgs=$((57 * mib / 450))
  c config set global mon_max_pg_per_osd 600 >/dev/null 2>&1 || fail "mon_max_pg_per_osd"
  pool waysout-pgs "$pgs"
  until_ 90 "many PGs: the map says full" full
  start_osd "$v" "${long[@]}"
  until_ 120 "many PGs: they peer on full OSDs" peered
  stalled waysout "many PGs"
  left=$(missing waysout)
  c osd set-full-ratio 0.96 >/dev/null 2>&1 || fail "set-full-ratio"
  sleep 20
  [[ $(missing waysout) == "$left" ]] || fail "many PGs: a higher full ratio helps, against the docs"
  restore
  skip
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
  if [[ $NV3 ]]; then
    make_nv3 >/dev/null 2>&1 || fail "pool nv3 could not be made again as it was"
    until_ 60 "clean with pool nv3" clean
  fi
  ok "a store above its own end: recovery goes on with fewer PGs, not with a higher ratio or $SKIP"
}

trap clean_up EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
podman cp scripts/full-fill.py nvosd-mon:/tmp/full-fill.py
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
