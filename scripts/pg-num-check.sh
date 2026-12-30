#!/usr/bin/env bash
# What happens when pg_num of a pool on nvosd changes, which nvosd cannot follow yet (#15).
# Needs a test cluster with 3 nvosd OSDs (scripts/quickstart.sh).
#   autoscaler  a pool whose autoscaler is on is warned of; nopgchange ends that, and stops changes
#   shrink      the OSDs refuse to merge: all objects can be read and written; warned until it is ended,
#               and also if nopgchange comes before pgp_num is back
#   grow        warned, in the cluster log once, also after a restart; the pool cannot be used after it
#   move        a PG of such a pool goes to another OSD: the old copy stays, as it has objects of new PGs,
#               also when its OSD starts anew
#   delete      such pools can be deleted: no OSD stops, and nothing of them is left
#   scripts/pg-num-check.sh
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
A=pgnum-a-$$ B=pgnum-b-$$ M=pgnum-m-$$
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
clean_up() { podman unpause nvosd-mgr || true; for p in $A $B $M; do c osd pool rm $p $p --yes-i-really-really-mean-it; done; } >/dev/null 2>&1
trap clean_up EXIT
until_() {  # until_ SECONDS WHAT COMMAND...
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do ((SECONDS < end)) || { c health detail; c osd pool ls detail | grep pgnum; fail "not in time: $what"; }; sleep 1; done
}
# (Into a variable first: grep -q leaves at the first match, and what writes to it then fails.)
warned() { local d; d=$(c health detail 2>/dev/null) && [[ $d == *NVOSD_PG_NUM* ]] && grep -qE "^ +osd\.[0-9]+ .*$1" <<<"$d"; }
silent() { local d; d=$(c health detail 2>/dev/null) && [[ $d == HEALTH_* ]] && ! grep -qE "^ +osd\.[0-9]+ .*'$1'" <<<"$d"; }
told() { c log last 2000 debug cluster 2>/dev/null | grep -cE "osd\.[0-9]+ .*$1" || true; }
set_() { c osd pool set "$@" >/dev/null 2>&1; }
make() { c osd pool create $1 8 8 replicated nv --size=${2:-3} --autoscale-mode=off >/dev/null 2>&1 && c osd pool application enable $1 test >/dev/null 2>&1; }
all() {  # all put|get POOL: each of 64 objects, one after the other per worker; prints how many worked
  timeout 100 podman exec -i nvosd-mon bash -c 'echo data >/tmp/d; seq 64 | xargs -P16 -I{} sh -c "timeout '"${3:-15}"' rados -p '$2' '$1' o{} \$([ '$1' = put ] && echo /tmp/d || echo /dev/null) 2>/dev/null && echo y" | grep -c y' || true
}
of_pool() {  # of_pool POOL FIELD
  c osd pool ls detail -f json 2>/dev/null | python3 -I -c '
import json, sys
print(next(p[sys.argv[2]] for p in json.load(sys.stdin) if p["pool_name"] == sys.argv[1]))' "$1" "$2"
}

make $A && make $B && make $M 2 || fail "pools"
[[ $(all put $A) == 64 && $(all put $B) == 64 && $(all put $M) == 64 ]] || fail "64 objects written to each pool"
until_ 40 "no warning before" silent $A

set_ $A pg_autoscale_mode on
until_ 40 "the autoscaler's warning" warned "autoscaler may change pg_num of pool '$A'.*ceph osd pool set $A nopgchange true"
set_ $A nopgchange true
until_ 40 "no warning with nopgchange" silent $A
! set_ $A pg_num 16 || fail "the monitors change pg_num in spite of nopgchange"
set_ $A nopgchange false && set_ $A pg_autoscale_mode off || fail "flags"
ok "autoscaler: warned, and stopped by nopgchange"

set_ $A pg_num 4 || fail "pg_num 4"
until_ 60 "the warning" warned "pool '$A' is to go from pg_num 8 to 4"
until_ 60 "an attempt that was refused" eval '[[ $(c osd pool ls detail | grep "'"'$A'"'" | grep -oE "lfor [0-9/]+") != "" ]]'
for i in 1 2 3; do
  [[ $(all put $A 30) == 64 && $(all get $A 30) == 64 ]] || fail "shrink: ops hang while the manager tries to merge"
done
[[ $(told "pool .$A. is to go from pg_num 8 to 4") == 1 ]] || fail "shrink: not once in the cluster log"
# nopgchange too early: pgp_num is still low. Whether it goes below 7 is chance: the manager leaves out that step in each
# round in which it tries the merge, and while PGs peer after it. From 7 it is back at 8 in one round, so the manager
# stands still meanwhile.
until_ 60 "pgp_num goes down" eval '(($(of_pool $A pg_placement_num) <= 7))'
podman pause nvosd-mgr >/dev/null || fail "the manager cannot be paused"
timeout 20 podman exec nvosd-mon sh -c "ceph osd pool set $A pg_num 8 && ceph osd pool set $A nopgchange true" >/dev/null 2>&1 || fail "pg_num 8, nopgchange"
podman unpause nvosd-mgr >/dev/null || fail "the manager does not go on"
pgp=$(of_pool $A pg_placement_num)
((pgp < 8)) || fail "shrink: pgp_num was back at once, so this shows nothing"
until_ 40 "the warning of pgp_num" warned "pgp_num of pool '$A' is $pgp and was to be 8, but nopgchange"
set_ $A nopgchange false || fail "nopgchange false"
until_ 150 "pgp_num is back" eval '[[ $(of_pool $A pg_placement_num) == 8 ]]'
set_ $A nopgchange true || fail "nopgchange true"
until_ 40 "no warning after the way back" silent $A
until_ 20 "no attempt is left" eval '[[ $(of_pool $A pg_num_pending) == 8 ]]'
[[ $(all get $A) == 64 ]] || fail "shrink: objects after the way back"
ok "shrink: refused, all objects read and written meanwhile, and ended"

set_ $B pg_num 16 || fail "pg_num 16"
until_ 60 "the warning" warned "pool '$B' grew to pg_num 16"
until_ 20 "the cluster log" eval '[[ $(told "pool .$B. grew to pg_num 16") == 1 ]]'
c health detail | grep -A3 NVOSD_PG_NUM | cut -c1-330
[[ $(all get $A) == 64 ]] || fail "grow: objects of the other pool"
n=$(all get $B 4)
((n < 64)) || fail "grow: nothing is lost? then this check and the warning are out of date"
o=${OSDS[0]}
scripts/test-cluster.sh nvosd-stop "$o" >/dev/null; scripts/test-cluster.sh nvosd-start "$o" >/dev/null || fail "osd.$o did not start"
until_ 60 "its own log after a restart" grep -q "pool '$B' grew to pg_num 16" "build/osd$o.log"
ok "grow: warned, also after a restart ($n of 64 objects can still be read)"

running() { local o; for o in "${OSDS[@]}"; do kill -0 "$(cat "build/osd$o.pid")" 2>/dev/null || return 1; done; }
set_ $M pg_num 16 || fail "pg_num 16 of $M"
until_ 60 "the warning of $M" warned "pool '$M' grew to pg_num 16"
read -r pg _ from <<<"$(c pg ls-by-pool $M -f json 2>/dev/null | python3 -I -c '
import json, sys
print(*[(p["pgid"], *p["acting"]) for p in json.load(sys.stdin)["pg_stats"] if len(p["acting"]) == 2][0])')"
to=$(python3 -I -c 'import json, sys; m = json.loads(sys.argv[1]); print(next(o for o in sys.argv[2:] if int(o) not in m["acting"]))' "$(c pg map "$pg" -f json 2>/dev/null)" "${OSDS[@]}")
c osd set-require-min-compat-client luminous >/dev/null 2>&1
c osd pg-upmap-items "$pg" "$from" "$to" >/dev/null 2>&1 || fail "move: pg-upmap-items $pg $from $to"
until_ 60 "the old copy stays" grep -q "pg $pg: our copy stays" "build/osd$from.log"
running || fail "move: an OSD stopped"
scripts/test-cluster.sh nvosd-stop "$from" >/dev/null; scripts/test-cluster.sh nvosd-start "$from" >/dev/null || fail "move: osd.$from did not start again"
until_ 60 "the old copy stays after a restart" grep -q "pg $pg: our copy stays" "build/osd$from.log"
running || fail "move: an OSD stopped after the restart"
ok "move: PG $pg from osd.$from to osd.$to, the old copy stays, also after a restart"

ids="$(of_pool $B pool_id)|$(of_pool $M pool_id)"
[[ $ids =~ ^[0-9]+\|[0-9]+$ ]] || fail "delete: the pools' ids: $ids"
for p in $B $M; do c osd pool rm $p $p --yes-i-really-really-mean-it >/dev/null 2>&1 || fail "delete $p"; done
# (Only of these pools: the logs can have those of others, and of an earlier check.)
collections() { local o n=0; for o in "${OSDS[@]}"; do n=$((n + $(grep -cE "pg ($ids)\.[0-9a-f]+: our copy is removed" "build/osd$o.log" || true))); done; echo $n; }
until_ 60 "24 copies of $B and 17 of $M are removed" eval '(($(collections) == 41))'
running || fail "delete: an OSD stopped"
until_ 40 "no warning after that" silent "pgnum-.*"
[[ $(all get $A) == 64 ]] || fail "delete: objects of the other pool"
ok "delete: no OSD stopped, and nothing is left"
echo PASS
