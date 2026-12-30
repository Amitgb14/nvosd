#!/usr/bin/env bash
# Where the time of a 4 KiB write goes, stage by stage, next to bench/results/latency-1.md of 17 December (#205), with
# the setup of that day: size 3, one write at a time, three nvosd OSDs of one core and 4 GiB on this host, each with all
# its threads on a CPU of its own (taskset 2, 3, 4), always polling, no flushes, NVOSD_LAT=1.
#   bench/write-time.sh [RAW]     RAW: where the raw output goes (build/write-time.raw)
# A turn starts the OSDs with NVOSD_LAT=1, writes new objects and then overwrites (bench/lat.py) for SECS each, and does
# the same for a half of SECS without NVOSD_LAT: what a client sees, and what the measuring costs. Every other turn
# begins without. An OSD reports every 9 s; only reports that lie wholly in the writing count. Prints the tables
# (write-time.py). A turn takes some 2 minutes with SECS=20. If the first turn fails, or has no number for a step, it
# stops there: the others would do the same.
# With stores in new files on XFS it measures XFS's first write to each block, in whole milliseconds: write the files
# through first (bench/results/write-time.md has how).
# On a test cluster of its own: scripts/quickstart.sh --osds 3 --cores 1 --size 4. Makes a pool and removes it, and
# starts the OSDs at its end as they were. Nothing else should run on the machine.
# From the environment: NVOSD_OSD (the build to measure; default: what each OSD runs), COMMIT (its name in the
# output; default: that of this tree), TURNS (5), SECS (20; at least 20, or no whole report is sure), CPUS ("2 3 4")
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
RAW=${1:-build/write-time.raw} TURNS=${TURNS:-5} SECS=${SECS:-20} CPUS=${CPUS-2 3 4}
[[ $# -le 1 && ${1:-} != -* ]] || { sed -n '2,/^set /{/^set /!s/^# \{0,1\}//p}' "$0"; exit 2; }
no() { echo "$*" >&2; exit 2; }
for v in TURNS SECS; do [[ ${!v} =~ ^[1-9][0-9]{0,3}$ ]] || no "$v is a whole number from 1 on: '${!v}'"; done
((SECS >= 20)) || no "SECS is 20 or more: the OSDs report every 9 s"
read -r -a cpus <<<"$CPUS"
((${#cpus[@]} == 3 && $(printf '%s\n' "${cpus[@]}" | grep -xE '[0-9]{1,4}' | sort -u | wc -l) == 3)) || no "CPUS are three CPUs, each another: '$CPUS'"
build=${NVOSD_OSD:-}
[[ ! $build || (-f $build && -x $build) ]] || no "NVOSD_OSD is not a program: '$build'"
P=writetime-$$ bad=0 touched=
# In a session of its own a second Ctrl-C does not reach what puts the OSDs back, nor the OSDs that it starts. (These take
# signals as always, also when clean_up ignores them.)
tc=(setsid -w env --default-signal=INT,TERM,HUP scripts/test-cluster.sh)
fail() { echo "FAIL $*" >&2; exit 1; }
c() { "${tc[@]}" ceph "$@"; }
read -r -a osds <<<"$(c osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')"
((${#osds[@]} == 3)) || fail "needs a test cluster with three nvosd OSDs, it has ${#osds[@]} (scripts/quickstart.sh --osds 3 --cores 1 --size 4)"
declare -a bins=() pids=()
for i in 0 1 2; do
  declare -a "own$i=()"
  mapfile -d '' -t "own$i" 2>/dev/null <"/proc/$(cat "build/osd${osds[i]}.pid" 2>/dev/null)/cmdline"
  declare -n a=own$i
  own=() bins[i]=""  # its program and its own options (test-cluster.sh gives --osd-data and -c)
  for ((k = 1; k < ${#a[@]}; k++)); do case ${a[k]} in
    --osd-data) bins[i]=${a[k - 1]}; ((++k)) ;;
    -c) ((++k)) ;;
    *) [[ ! ${bins[i]} ]] || own+=("${a[k]}") ;;
  esac; done
  [[ ${bins[i]} ]] || fail "osd.${osds[i]} does not run (build/osd${osds[i]}.pid)"
  a=("${own[@]}")
  unset -n a
done
clean() { local s; for _ in $(seq 240); do s=$(c pg stat 2>/dev/null); [[ $s =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0; sleep 0.5; done; return 1; }
start() {  # start lat|plain: pinned and polling, with NVOSD_LAT or without; start own: as they were
  local i o t bin; touched=1
  for i in 0 1 2; do "${tc[@]}" nvosd-stop "${osds[i]}" >/dev/null || return 1; done
  for i in 0 1 2; do o=${osds[i]} bin=${build:-${bins[i]}}; local -n mine=own$i
    case $1 in
      own) NVOSD_OSD=${bins[i]} "${tc[@]}" nvosd-start "$o" "${mine[@]}" ;;
      lat) NVOSD_OSD=$bin NVOSD_LAT=1 taskset -c "${cpus[i]}" "${tc[@]}" nvosd-start "$o" --poll ;;
      plain) NVOSD_OSD=$bin env -u NVOSD_LAT taskset -c "${cpus[i]}" "${tc[@]}" nvosd-start "$o" --poll ;;
    esac >/dev/null || return 1
    unset -n mine; pids[i]=$(<"build/osd$o.pid")
    [[ $1 == own ]] || for t in "/proc/$(<"build/osd$o.pid")"/task/*/status; do
      [[ $(awk '/^Cpus_allowed_list/ {print $2}' "$t" 2>/dev/null) =~ ^(${cpus[i]})?$ ]] || { echo "osd.$o: a thread is not on CPU ${cpus[i]}: $t" >&2; return 1; }
    done
  done
  clean
}
alive() {  # the processes that start() left (a dead one has no exe). Without one the pool goes on with two copies, and the next start would write over its log
  local i o
  for i in 0 1 2; do o=${osds[i]}; [[ $(readlink "/proc/${pids[i]}/exe" 2>/dev/null) ]] || { cp "build/osd$o.log" "$RAW.osd$o.log"; fail "osd.$o died in turn $t, $1: see $RAW.osd$o.log"; }; done
}
clean_up() { trap '' INT TERM HUP; trap - EXIT; c osd pool rm "$P" "$P" --yes-i-really-really-mean-it >/dev/null 2>&1
  [[ ! $touched ]] || start own || echo "the OSDs did not start again as they were" >&2; }
trap clean_up EXIT; trap 'clean_up; exit 130' INT TERM HUP   # (a second signal at once, as from timeout: it cleans up then)
raw() { echo "$*" >>"$RAW"; }
lat() {  # lat WHAT SECS KIND: lat.py, and with KIND lat the reports of the OSDs from it
  local l from to o r; l=$(podman exec nvosd-mon python3 /tmp/lat.py "$P" "$2" 4096 "$1" 2>&1 | grep -E "^$P .* from=[0-9.]+ to=[0-9.]+$"); r=$?; alive "$3, $1"; ((r == 0)) || { echo "FAILED: turn $t, $3: lat.py $1" >&2; bad=1; return; }
  raw "L $t $3 $l"; from=$(sed -E 's/.* from=([0-9.]+) .*/\1/' <<<"$l") to=${l##* to=}
  [[ $3 == lat ]] || return 0
  for o in "${osds[@]}"; do python3 -I bench/write-time.py pick "build/osd$o.log" "$from" "$to" | sed "s/^/S $t $1 $o /" >>"$RAW"; [[ ${PIPESTATUS[0]} == 0 ]] || { echo "FAILED: turn $t: osd.$o has no whole report in the writing ($1)" >&2; bad=1; }; done
}
podman cp bench/lat.py nvosd-mon:/tmp/lat.py >/dev/null 2>&1 || fail "no monitor"
mkdir -p "$(dirname "$RAW")" && : >"$RAW" || fail "cannot write $RAW"
raw "# $(date '+%F %T'), commit ${COMMIT:-$(git log -1 --format=%h 2>/dev/null || echo unknown)}, nvosd-osd $(sha256sum "${build:-${bins[0]}}" 2>/dev/null | cut -c1-12), kernel $(uname -r)"
raw "# $(sed -n 's/^model name.*: //p' /proc/cpuinfo | head -1), governor $(cat /sys/devices/system/cpu/cpu2/cpufreq/scaling_governor 2>/dev/null || echo unknown), CPUs ${cpus[*]}, turns $TURNS, $SECS s"
{ c osd pool create "$P" 32 32 replicated nv --autoscale-mode=off && c osd pool set "$P" size 3 && c osd pool set "$P" min_size 2; } >/dev/null 2>&1 || fail "pool $P"
for ((t = 1; t <= TURNS; t++)); do
  kinds="lat plain"; ((t % 2)) || kinds="plain lat"
  for k in $kinds; do
    start "$k" || fail "the OSDs did not start ($k)"
    [[ ${made:-} ]] || { podman exec nvosd-mon python3 /tmp/lat.py "$P" 1 4096 overwrite >/dev/null 2>&1 && made=1 || fail "cannot write to $P"; }  # makes the 64 objects of 4 MiB
    s=$SECS; [[ $k == lat ]] || s=$((SECS / 2))
    lat write "$s" "$k"; lat overwrite "$s" "$k"
  done
  if ((t == 1)); then  # does it work at all? (a "-" is a cell without a number; what is only listed at the end may have one)
    first=$(python3 -I bench/write-time.py table "$RAW" 2>&1) || bad=1
    [[ ${first%%### All that*} != *"| - |"* ]] || bad=1
    ((!bad)) || { echo "$first"; fail "the first turn did not measure all: stopped"; }
  fi
  raw "# turn $t: load $(cut -d' ' -f1-3 /proc/loadavg)"; echo "$(date +%T) turn $t of $TURNS, $SECONDS s so far, load $(cut -d' ' -f1 /proc/loadavg)"
done
python3 -I bench/write-time.py table "$RAW" || bad=1
exit $bad
