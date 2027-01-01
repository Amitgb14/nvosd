#!/bin/bash
# run.sh [NAME]: short against long keys (#183), in object names and in omap keys, on one nvosd-osd and one BlueStore OSD
# (#202) with a pool of size 1, each in a cluster of its own (../model-load/cluster.sh): TURNS (3) turns, each with every
# case once on both, in another order, and the other store first. Prints the tables (sum.py); the raw output is in a new
# directory in $WORK/results. Ctrl-C ends it, and takes the cluster away first. Nothing else should run
# on the machine. First: ninja -C build/nvosd, prepare.sh.
#   STORES       "nvosd bluestore"; or one of them
#   SECS         seconds for each timed stage (1)        SMALL, LARGE  entries (5000 100000): the index fits, or not
#   CLIENTS      librados clients (4), see limit.sh      SIZE          GiB of the store (5); MIN_FREE: cluster.sh
#   OSD_CPUS, CLIENT_CPUS  where they run ("": anywhere). By default the OSD has the last two cores, and the
#                client all but the OSD's, with both threads of each.
#   CASES        "KIND:KEYLEN:SHAPE:VALUE:ENTRIES[:full] ...", instead of all. How much memory a store has: 64 MiB for
#                metadata, or with "full" 4 GiB in all (cases.sh). By default four cases of LARGE are measured with both.
#   FILE         instead of cases.sh, in one turn: limit.sh, whether the client limits the result; fits.sh, whether
#                the index fits in its memory with $CASES
#   LIMIT, STAGE_LIMIT  seconds for a turn, and for a call of the client: by default more with a longer SECS
#   BELOW        waits before each turn until the load is below this (off)
set -uo pipefail
[[ $# -le 1 && ${1:-} != -* ]] || { sed -n 2,17p "$0"; exit 2; }
H=$(cd "$(dirname "$0")" && pwd); export WORK=${WORK:-$H/../../build/key-length}; . "$H/../model-load/env.sh"
no() { echo "$*" >&2; exit 2; }
export PREFIX=${PREFIX:-nvkeys} MON_PORT=${MON_PORT:-23150} CORES=2 SIZE=${SIZE:-5}
export SECS=${SECS:-1} SMALL=${SMALL:-5000} LARGE=${LARGE:-100000} CLIENTS=${CLIENTS:-4} TURNS=${TURNS:-3}
for v in SMALL LARGE CLIENTS TURNS; do [[ ${!v} =~ ^[1-9][0-9]{0,8}$ ]] || no "$v is a whole number from 1 on: '${!v}'"; done
[[ ! ${BELOW:-} || $BELOW =~ ^[1-9][0-9]{0,3}$ ]] || no "BELOW is a load, a whole number from 1 on: '$BELOW'"
[[ $SECS =~ ^[0-9]{1,4}(\.[0-9]+)?$ && $SECS =~ [1-9] ]] || no "SECS is a time above 0: '$SECS'"
for v in SIZE ${LIMIT:+LIMIT} ${STAGE_LIMIT:+STAGE_LIMIT}; do [[ ${!v} =~ ^[1-9][0-9]{0,8}$ ]] || no "$v is a whole number from 1 on: '${!v}'"; done
for v in OSD_CPUS CLIENT_CPUS; do [[ ${!v:-} =~ ^([0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*)?$ ]] || no "$v is a list of CPUs, such as 6,7 or 0-5: '${!v}'"; done
read -ra OSDS <<<"${STORES-nvosd bluestore}"; [[ " ${OSDS[*]} " =~ ^\ (nvosd|bluestore|nvosd\ bluestore|bluestore\ nvosd)\ $ ]] || no "STORES is nvosd, bluestore or both: '${STORES-}'"
# Time for the timed stages: 4 for each of 26 cases, or 64 in limit.sh; 2 in a call of the client.
s=${SECS%.*}; export STAGE_LIMIT=${STAGE_LIMIT:-$((120 + 2 * (10#$s + 1)))}; LIMIT=${LIMIT:-$((1800 + 120 * 10#$s))}
cpus() { python3 -I -c 'import re,sys
print(*sorted({i for a, b in re.findall(r"(\d+)(?:-(\d+))?", sys.stdin.read()) for i in range(int(a), int(b or a) + 1)}))'; }
[[ ${OSD_CPUS+x} ]] ||   # the last two cores
  OSD_CPUS=$(lscpu -p=CPU,CORE | awk -F, '!/^#/ {if (!($2 in f)) {f[$2] = $1; n++} } END {if (n >= 4) print f[n-2] "," f[n-1]}')
if [[ -z ${CLIENT_CPUS+x} && $OSD_CPUS ]]; then   # all but the OSD's cores
  mine=" $(for x in $(cpus <<<"$OSD_CPUS"); do cat /sys/devices/system/cpu/cpu$x/topology/thread_siblings_list || echo $x; done 2>/dev/null | cpus) "
  CLIENT_CPUS=$(for ((x = 0; x < $(nproc --all); x++)); do [[ $mine == *" $x "* ]] || echo $x; done | paste -sd,)
fi
export OSD_CPUS CLIENT_CPUS=${CLIENT_CPUS:-}
all=(); for e in $SMALL $LARGE; do
  for l in 16 128 512; do all+=(obj:$l:differ:100:$e); done
  for k in 16:differ 128:common 128:differ 512:common 512:differ; do all+=(omap:$k:100:$e); done; done
for v in 4096:2000 1048576:400; do for l in 16 128 512; do all+=(obj:$l:differ:$v); done; done
for k in obj:16 obj:512 omap:16 omap:512; do all+=($k:differ:100:$LARGE:full); done
read -ra C <<<"${CASES:-${all[*]}}"
for x in "${C[@]}"; do [[ $x =~ ^(obj|omap):[0-9]+:(common|differ):[0-9]+:[0-9]+(:full)?$ ]] || no "not a case: '$x'"; done
FILE=${FILE:-$H/cases.sh}; [[ -f $FILE ]] || no "no $FILE"; [[ $FILE == */cases.sh ]] || TURNS=1
[[ $FILE != */fits.sh || ${OSDS[*]} == nvosd ]] || no "fits.sh knows nvosd only: set STORES=nvosd"
for f in $WORK/client $WORK/lib/librados.so.2; do [[ -e $f ]] || no "no $f: run prepare.sh"; done
for f in osd/nvosd-osd store/nvosd-store; do [[ -x $R/build/nvosd/tools/$f ]] || no "no build/nvosd/tools/$f: build it"; done
lock_work run.lock
mkdir -p $WORK/results; O=$(mktemp -d $WORK/results/$(date +%Y%m%d-%H%M%S)${1:+-${1//[^A-Za-z0-9_.-]/_}}-XXX) || exit 1; echo "raw output: $O"
{ git -C $R log --oneline -1; md5sum $R/build/nvosd/tools/osd/nvosd-osd; lscpu | grep "Model name"; echo "STORES=${OSDS[*]} SECS=$SECS SMALL=$SMALL LARGE=$LARGE CLIENTS=$CLIENTS OSD_CPUS=$OSD_CPUS CLIENT_CPUS=$CLIENT_CPUS"; } >$O/about 2>&1
exec 3>&2; child=; stop() { trap '' INT TERM HUP; [[ -z $child ]] || { echo "interrupted; taking the cluster away" >&3; kill -TERM $child; wait $child; }; exit 130; }
trap stop INT TERM HUP
bad=0 t0=$SECONDS k=${#C[@]}
for ((t = 1; t <= TURNS; t++)); do
  # Forward, backward, then from the middle on; and so on.
  D=(); for ((i = 0; i < k; i++)); do case $((t % 3)) in 1) j=$i ;; 2) j=$((k - 1 - i)) ;; 0) j=$(((i + k / 2) % k)) ;; esac; D+=(${C[j]}); done
  [[ ! ${BELOW:-} ]] || until awk -v b=$BELOW '{exit !($1 < b)}' /proc/loadavg; do sleep 2; done
  echo "$(date +%T) turn $t starts, load $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a $O/about
  for ((i = 0; i < ${#OSDS[@]}; i++)); do st=${OSDS[(i + t - 1) % ${#OSDS[@]}]} f=$O/turn-$t-$st
    TURN=$t CASES="${D[*]}" timeout -k 400 $LIMIT bash $H/../model-load/cluster.sh $st $FILE >$f 2>&1 & child=$!; wait $child; r=$?; child=; ((r == 0)) || bad=1
    echo "$(date +%T) turn $t $st rc $r, $((SECONDS - t0)) s so far, load $(cut -d' ' -f1 /proc/loadavg)" | tee -a $O/about; grep -hE "^fits|FAILED|GB free|cannot|another run|refuse" $f | head -${#C[@]}
  done
done
[[ $FILE == */fits.sh ]] || python3 -I $H/sum.py $O/turn-* | tee $O/table; exit $bad
