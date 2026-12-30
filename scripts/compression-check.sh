#!/usr/bin/env bash
# What an operator sees of a compression option on nvosd, which has no compression: a line in the
# cluster log that names the pool, once, and a warning in `ceph health detail` until the option is
# gone. Data goes on being stored. Needs a test cluster with 3 nvosd OSDs (scripts/quickstart.sh).
#   pool       compression_mode set, changed and set to none; writes and reads meanwhile
#   options    each of the other options by itself, set and unset
#   restart    an OSD that starts with the option set
#   own        the OSDs' own: by `ceph config`, and in ceph.conf
#   scripts/compression-check.sh
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
POOL=squeezed-$$  # another one each time: the cluster log keeps the lines of earlier runs
CONF=build/cluster/etc/ceph.conf
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
R() { timeout 60 podman exec -i nvosd-mon rados -p $POOL "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
again() { scripts/test-cluster.sh nvosd-stop "$1" >/dev/null; scripts/test-cluster.sh nvosd-start "$1" >/dev/null || fail "osd.$1 did not start"; }
clean_up() {
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it
  c config rm osd bluestore_compression_mode
  c config rm osd bluestore_compression_algorithm
  if grep -q compression "$CONF"; then
    sed -i '/bluestore_compression/d' "$CONF"
    again "${OSDS[0]}"
  fi
} >/dev/null 2>&1
trap clean_up EXIT
until_() {  # until_ SECONDS WHAT COMMAND...
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do ((SECONDS < end)) || { c health detail; fail "not in time: $what"; }; sleep 1; done
}
# (Into a variable first: grep -q leaves at the first match, and what writes to it then fails.)
warned() { local d; d=$(c health detail 2>/dev/null) && [[ $d == *NVOSD_NO_COMPRESSION* ]] && grep -qE "^ +osd\.[0-9]+ .*$1" <<<"$d"; }
silent() { local d; d=$(c health detail 2>/dev/null) && [[ $d == HEALTH_* && $d != *NVOSD_NO_COMPRESSION* ]]; }
told() { c log last 2000 debug cluster 2>/dev/null | grep -cE "osd\.[0-9]+ .*$1" || true; }  # in the cluster log
set_() { c osd pool set $POOL "$1" "$2" >/dev/null 2>&1 || fail "the monitor does not take $1 $2"; }

silent || fail "there is a warning before anything is set"
c osd pool create $POOL 8 8 replicated nv --size=3 --autoscale-mode=off >/dev/null 2>&1 || fail "pool"
c osd pool application enable $POOL test >/dev/null 2>&1
data() { head -c 1000000 /dev/zero | tr '\0' x; }
stored() { [[ $(data | R put $1 - && R get $1 - | sha256sum) == "$(data | sha256sum)" ]] || fail "$1: written and read"; }
stored before

set_ compression_mode aggressive
until_ 40 "the warning" warned "pool '$POOL' has compression_mode = aggressive.*ceph osd pool set $POOL compression_mode none"
c health detail 2>/dev/null | grep -E -A3 "NVOSD_NO_COMPRESSION" | cut -c1-260
stored while-set
until_ 20 "the line in the cluster log" eval '[[ $(told "pool .$POOL. has compression_mode = aggressive") == 1 ]]'
for i in 1 2 3; do c osd pool set $POOL pg_num_min $i >/dev/null 2>&1; sleep 2; done  # new maps
[[ $(told "pool .$POOL. has compression_mode = aggressive") == 1 ]] || fail "pool: told again with new maps"
set_ compression_mode force
until_ 40 "the changed warning" warned "compression_mode = force"
until_ 20 "the changed line" eval '[[ $(told "pool .$POOL. has compression_mode = force") == 1 ]]'
set_ compression_mode none
until_ 40 "no warning with none" silent
stored after
ok "pool: warned, told once for each setting, gone with none; data is stored"

for o in "compression_algorithm zstd" "compression_required_ratio 0.5" "compression_max_blob_size 65536" "compression_min_blob_size 8192"; do
  read -r k v <<<"$o"
  set_ compression_mode unset
  set_ "$k" "$v"
  until_ 40 "$k" warned "pool '$POOL' has $k = "
  set_ compression_mode none  # what the warning says to do
  until_ 40 "$k, with mode none" silent
  set_ compression_mode unset
  until_ 40 "$k again" warned "pool '$POOL' has $k = "
  [[ $k == compression_algorithm ]] && set_ "$k" unset || set_ "$k" 0  # (the monitors take no "unset" for numbers)
  until_ 40 "$k unset" silent
done
set_ compression_algorithm none
for i in $(seq 12); do silent || fail "options: a warning for compression_algorithm none"; sleep 1; done
set_ compression_algorithm unset
ok "options: each by itself, and gone when unset; none for algorithm none"

set_ compression_mode passive
until_ 40 "the warning" warned "compression_mode = passive"
again "${OSDS[0]}"
until_ 60 "clean" eval '[[ $(c pg ls-by-pool $POOL -f json 2>/dev/null | grep -o "\"state\":\"active+clean\"" | wc -l) == 8 ]]'
until_ 40 "the OSD that started" warned "compression_mode = passive"
until_ 20 "its log" grep -q "pool '$POOL' has compression_mode = passive" "build/osd${OSDS[0]}.log"
(($(told "pool .$POOL. has compression_mode = passive") <= 2)) || fail "restart: told more than once for each start"
c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1
until_ 40 "no warning without the pool" silent
ok "restart: warned, and gone with the pool"

c config set osd bluestore_compression_mode aggressive
until_ 40 "the OSDs' own" warned "has bluestore_compression_mode = aggressive"
c config rm osd bluestore_compression_mode
until_ 40 "the OSDs' own, removed" silent
c config set osd bluestore_compression_algorithm lz4  # with mode none nobody asks for compression
for i in $(seq 12); do silent || fail "own: a warning for the algorithm with mode none"; sleep 1; done
c config rm osd bluestore_compression_algorithm
printf '[osd]\nbluestore_compression_mode = force\nbluestore_compression_algorithm = lz4\n' >>"$CONF"
again "${OSDS[0]}"
until_ 40 "ceph.conf" warned "has bluestore_compression_mode = force, bluestore_compression_algorithm = lz4"
sed -i '/bluestore_compression/d' "$CONF"
again "${OSDS[0]}"
until_ 40 "ceph.conf, removed" silent
ok "own: by ceph config and in ceph.conf, and gone with them"
echo PASS
