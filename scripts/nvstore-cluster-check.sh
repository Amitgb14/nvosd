#!/usr/bin/env bash
# Checks on a cluster made by scripts/nvstore-cluster.sh (same environment):
# RADOS, RBD, an erasure-coded pool, pg_num up and down,
# ceph-objectstore-tool on stopped OSDs, and (THRASH_KILLS=0: without the kills;
# THRASH_HOW=stop: clean stops, not kill -9; THRASH_KEEP=1: keep the pool
# when ceph_test_rados fails)
# ceph_test_rados while OSDs are killed and restarted. Makes its own pools
# and deletes them; each holds well under 1 GiB.
#
#   scripts/nvstore-cluster-check.sh [rados|rbd|ec|pgnum|tool|copyfrom|thrash]...  (default: all)
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cluster=$here/nvstore-cluster.sh
eval "$("$cluster" env)"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fails=0
ok() { echo "PASS $*"; }
bad() { echo "FAIL $*"; fails=$((fails + 1)); }

pool() {  # pool NAME PGS [erasure PROFILE]
  ceph osd pool create "$1" "$2" "$2" ${3:+"$3"} ${4:+"$4"} >/dev/null 2>&1
  ceph osd pool application enable "$1" rados >/dev/null 2>&1
}
drop() { ceph osd pool rm "$1" "$1" --yes-i-really-really-mean-it >/dev/null 2>&1; }
# Until the pool's PGs are all active+clean (or, with "active", all active).
settle() {
  local p=$1 want=${2:-clean} id n
  id=$(ceph osd pool ls detail -f json 2>/dev/null |
       python3 -c "import json,sys; print([x['pool_id'] for x in json.load(sys.stdin) if x['pool_name']=='$p'][0])")
  for ((t = 0; t < 600; t++)); do
    n=$(ceph pg ls-by-pool "$p" -f json 2>/dev/null | python3 -c "
import json,sys
pgs=json.load(sys.stdin)['pg_stats']
ok=[x for x in pgs if ('active+clean'==x['state'] if '$want'=='clean' else 'active' in x['state'])]
print(len(pgs)-len(ok))")
    pgn=$(ceph osd pool get "$p" pg_num 2>/dev/null | awk '{print $2}')
    tgt=$(ceph osd pool ls detail -f json 2>/dev/null |
          python3 -c "import json,sys; print([x['pg_num_target'] for x in json.load(sys.stdin) if x['pool_name']=='$p'][0])")
    [[ $n == 0 && $pgn == "$tgt" ]] && return 0
    sleep 1
  done
  return 1
}

# put N objects (random sizes, an xattr and an omap key each); check them
put_objs() {  # pool n
  for ((i = 0; i < $2; i++)); do
    head -c $((RANDOM * 32 + 1)) /dev/urandom > "$work/o$i"
    rados -p "$1" put "obj$i" "$work/o$i" && rados -p "$1" setxattr "obj$i" a "a$i" &&
      rados -p "$1" setomapval "obj$i" "k$i" "v$i" || return 1
  done
}
check_objs() {  # pool n -> prints count of bad objects
  local b=0
  for ((i = 0; i < $2; i++)); do
    rados -p "$1" get "obj$i" "$work/g" 2>/dev/null && cmp -s "$work/o$i" "$work/g" || { b=$((b + 1)); continue; }
    [[ $(rados -p "$1" getxattr "obj$i" a 2>/dev/null) == "a$i" ]] || { b=$((b + 1)); continue; }
    rados -p "$1" getomapval "obj$i" "k$i" 2>/dev/null | grep -q "v$i" || b=$((b + 1))
  done
  echo $b
}

t_rados() {
  pool chk_rados 32 && settle chk_rados || { bad "rados: pool"; return; }
  (cd "$work" && rados -p chk_rados bench 30 write -t 16 --max-objects 100 --no-cleanup >"$work/w" 2>&1 &&
    rados -p chk_rados bench 10 seq -t 16 >"$work/r" 2>&1) || { bad "rados bench"; drop chk_rados; return; }
  ok "rados bench: 100 x 4 MiB written ($(grep 'Bandwidth (MB' "$work/w" | awk '{print $3}') MB/s), read back ($(grep 'Bandwidth (MB' "$work/r" | awk '{print $3}') MB/s)"
  put_objs chk_rados 50 || bad "rados: put"
  local b
  b=$(check_objs chk_rados 50)
  [[ $b == 0 ]] && ok "rados: 50 objects with data, xattr and omap read back" || bad "rados: $b of 50 objects differ"
  drop chk_rados
}

t_rbd() {
  pool chk_rbd 32 && settle chk_rbd || { bad "rbd: pool"; return; }
  rbd pool init chk_rbd >/dev/null 2>&1
  head -c $((256 << 20)) /dev/urandom > "$work/img"
  rbd import --no-progress "$work/img" chk_rbd/img >/dev/null 2>&1 &&
    rbd export --no-progress chk_rbd/img "$work/img.out" >/dev/null 2>&1 &&
    cmp -s "$work/img" "$work/img.out" && ok "rbd: 256 MiB image imported and exported identical" ||
    bad "rbd: import/export"
  rbd snap create chk_rbd/img@s1 >/dev/null 2>&1
  rbd bench --io-type write --io-size 4K --io-pattern rand --io-threads 16 --io-total 32M chk_rbd/img >"$work/b" 2>&1 || bad "rbd bench"
  rbd export --no-progress chk_rbd/img@s1 "$work/img.snap" >/dev/null 2>&1 && cmp -s "$work/img" "$work/img.snap" &&
    ok "rbd: snapshot unchanged by 32 MiB of 4 KiB writes ($(tail -1 "$work/b" | awk '{print $6}') IOPS)" ||
    bad "rbd: snapshot changed"
  rm -f "$work"/img*
  drop chk_rbd
}

t_ec() {
  ceph osd erasure-code-profile set chk_ec21 k=2 m=1 crush-failure-domain=osd >/dev/null 2>&1
  pool chk_ec 16 erasure chk_ec21
  # Two OSDs hold two of the three shards: run degraded.
  ceph osd pool set chk_ec min_size 2 >/dev/null 2>&1
  settle chk_ec active || { bad "ec: pool"; return; }
  local b=0
  for ((i = 0; i < 20; i++)); do
    head -c $((RANDOM * 64 + 1)) /dev/urandom > "$work/e$i"
    rados -p chk_ec put "e$i" "$work/e$i" || b=$((b + 1))
  done
  for ((i = 0; i < 20; i++)); do
    rados -p chk_ec get "e$i" "$work/g" 2>/dev/null && cmp -s "$work/e$i" "$work/g" || b=$((b + 1))
  done
  [[ $b == 0 ]] && ok "ec 2+1: 20 objects written and read back" || bad "ec: $b bad"
  drop chk_ec
  ceph osd erasure-code-profile rm chk_ec21 >/dev/null 2>&1
}

t_pgnum() {
  pool chk_pg 16 && settle chk_pg || { bad "pgnum: pool"; return; }
  put_objs chk_pg 50 || bad "pgnum: put"
  ceph osd pool set chk_pg pg_num 64 >/dev/null 2>&1
  settle chk_pg && ok "pg_num 16 -> 64: clean" || bad "pg_num 16 -> 64: not clean"
  b=$(check_objs chk_pg 50); [[ $b == 0 ]] && ok "pg_num 64: 50 objects intact" || bad "pg_num 64: $b bad"
  ceph osd pool set chk_pg pg_num 8 >/dev/null 2>&1
  settle chk_pg && ok "pg_num 64 -> 8: clean" || bad "pg_num 64 -> 8: not clean"
  b=$(check_objs chk_pg 50); [[ $b == 0 ]] && ok "pg_num 8: 50 objects intact" || bad "pg_num 8: $b bad"
  drop chk_pg
}

t_thrash() {
  pool chk_thrash 16 && settle chk_thrash || { bad "thrash: pool"; return; }
  local osds kills=0
  osds=$(ceph osd ls 2>/dev/null)
  (cd "$work" && ceph_test_rados --pool chk_thrash --max-ops 4000 --objects 200 --max-in-flight 16 \
     --size 400000 --min-stride-size 40000 --max-stride-size 80000 --max-seconds 0 \
     --op read 100 --op write 100 --op delete 20 --op snap_create 10 --op snap_remove 10 \
     --op rollback 10 --op setattr 20 --op rmattr 20 --op copy_from 20 --op write_excl 20 \
     --op append 20 >"$work/thrash.log" 2>&1) &
  local tp=$!
  local i=0
  while kill -0 $tp 2>/dev/null; do
    sleep 20
    kill -0 $tp 2>/dev/null || break
    [[ ${THRASH_KILLS:-1} == 0 ]] && continue
    local o
    o=$(echo "$osds" | sed -n "$((i % $(echo "$osds" | wc -l) + 1))p")
    "$cluster" "${THRASH_HOW:-kill}-osd" "$o" && kills=$((kills + 1))
    sleep 10
    "$cluster" start-osd "$o" >/dev/null 2>&1
    i=$((i + 1))
  done
  wait $tp
  local rc=$?
  if [[ $rc == 0 ]]; then
    ok "ceph_test_rados: 4000 ops checked, $kills OSD restarts ($([[ ${THRASH_HOW:-kill} == kill ]] && echo "kill -9" || echo "clean stops"))"
  else
    bad "ceph_test_rados exit $rc ($kills kills): $(tail -3 "$work/thrash.log" | tr '\n' ' ')"
    cp "$work/thrash.log" "${THRASH_LOG:-/dev/null}" 2>/dev/null
    [[ ${THRASH_KEEP:-0} == 1 ]] && { echo "kept pool chk_thrash"; return; }
  fi
  settle chk_thrash && ok "after thrash: clean" || bad "after thrash: not clean"
  drop chk_thrash
}

# ceph-objectstore-tool on stopped OSDs: list the PGs, fsck and deep fsck,
# export a PG, remove it, import it back; fsck after a kill -9.
t_tool() {
  local d0 d1 pg n0 n1 cot=(ceph-objectstore-tool --no-mon-config)
  pool chk_tool 8 && settle chk_tool && put_objs chk_tool 30 || { bad "tool: pool"; return; }
  d0=$("$cluster" osd-dir 0)
  d1=$("$cluster" osd-dir 1)
  ceph osd set noout >/dev/null 2>&1
  "$cluster" stop-osd 0
  pg=$("${cot[@]}" --data-path "$d0" --op list-pgs 2>/dev/null | grep "^$(ceph osd pool ls detail | awk '/chk_tool/{print $2}')\." | head -1)
  [[ -n $pg ]] && ok "tool: list-pgs (found $pg)" || bad "tool: list-pgs shows no PG of the pool"
  "${cot[@]}" --data-path "$d0" --op fsck >"$work/fsck" 2>&1 && ok "tool: fsck" || bad "tool: fsck: $(tail -1 "$work/fsck")"
  "${cot[@]}" --data-path "$d0" --op fsck --deep 1 >"$work/fsck" 2>&1 && ok "tool: deep fsck" ||
    bad "tool: deep fsck: $(tail -1 "$work/fsck")"
  n0=$("${cot[@]}" --data-path "$d0" --pgid "$pg" --op list 2>/dev/null | wc -l)
  "${cot[@]}" --data-path "$d0" --pgid "$pg" --op export --file "$work/pg.export" >/dev/null 2>&1 &&
    "${cot[@]}" --data-path "$d0" --pgid "$pg" --op remove --force >/dev/null 2>&1 &&
    "${cot[@]}" --data-path "$d0" --op import --file "$work/pg.export" >/dev/null 2>&1
  n1=$("${cot[@]}" --data-path "$d0" --pgid "$pg" --op list 2>/dev/null | wc -l)
  [[ $n0 -gt 0 && $n0 == "$n1" ]] && ok "tool: export, remove, import $pg ($n1 objects)" ||
    bad "tool: export/remove/import $pg: $n0 objects before, $n1 after"
  rm -f "$work/pg.export"
  "$cluster" start-osd 0
  "$cluster" kill-osd 1
  "${cot[@]}" --data-path "$d1" --op fsck >"$work/fsck" 2>&1 && ok "tool: fsck after kill -9" ||
    bad "tool: fsck after kill -9: $(tail -1 "$work/fsck")"
  "$cluster" start-osd 1
  ceph osd unset noout >/dev/null 2>&1
  settle chk_tool || { bad "tool: not clean after"; drop chk_tool; return; }
  n0=$(check_objs chk_tool 30)
  [[ $n0 == 0 ]] && ok "tool: 30 objects intact after" || bad "tool: $n0 of 30 objects bad after"
  drop chk_tool
}

# copy_from of an object without omap over one with omap, while a replica is
# down; the replica back and recovered; then the primary stopped, so the
# replica serves the object, and one omap key set: the object must have
# that key only. Ceph v21.2.0 logs such a copy_from (a REPLACE) with the
# omap marked clean, so recovery pushed only the data and the replica kept
# the old keys, on BlueStore as on nvstore. They stay hidden while the
# object's info says it has no omap, and come back with the next key set.
# ceph-patches/0002 fixes it.
t_copyfrom() {
  local acting prim rep n
  pool chk_cf 8 && settle chk_cf || { bad "copyfrom: pool"; return; }
  head -c 100000 /dev/urandom >"$work/a"
  head -c 50000 /dev/urandom >"$work/b"
  rados -p chk_cf put A "$work/a" && rados -p chk_cf put B "$work/b" || { bad "copyfrom: put"; return; }
  for n in 1 2 3 4 5; do rados -p chk_cf setomapval A "k$n" "v$n"; done
  acting=$(ceph osd map chk_cf A | grep -oE 'acting \(\[[0-9,]+\]' | grep -oE '[0-9,]+')
  prim=${acting%%,*}
  rep=${acting#*,}
  ceph osd set noout >/dev/null 2>&1
  "$cluster" stop-osd "$rep"
  ceph osd down "$rep" >/dev/null 2>&1
  settle chk_cf active || { bad "copyfrom: not active with osd.$rep down"; return; }
  rados -p chk_cf cp B A || { bad "copyfrom: rados cp"; return; }
  "$cluster" start-osd "$rep" >/dev/null 2>&1
  settle chk_cf || { bad "copyfrom: not clean after osd.$rep came back"; return; }
  "$cluster" stop-osd "$prim"
  ceph osd down "$prim" >/dev/null 2>&1
  settle chk_cf active || { bad "copyfrom: not active with osd.$prim down"; return; }
  rados -p chk_cf setomapval A new v
  n=$(rados -p chk_cf listomapkeys A 2>/dev/null | wc -l)
  rados -p chk_cf get A "$work/g" 2>/dev/null && cmp -s "$work/b" "$work/g" || n="$n, and its data differs"
  "$cluster" start-osd "$prim" >/dev/null 2>&1
  ceph osd unset noout >/dev/null 2>&1
  settle chk_cf
  [[ $n == 1 ]] && ok "copyfrom: the recovered replica kept no old omap keys" ||
    bad "copyfrom: on the recovered replica A has $n omap keys after one was set (should be 1)"
  drop chk_cf
}

tests=("$@")
[[ ${#tests[@]} == 0 ]] && tests=(rados rbd ec pgnum tool copyfrom thrash)
for t in "${tests[@]}"; do "t_$t"; done
echo "$fails failed"
exit $((fails > 0))
