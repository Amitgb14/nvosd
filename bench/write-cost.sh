#!/usr/bin/env bash
# What a change costs a 4 KiB write: two builds of nvosd-osd in turn, on the
# nvosd OSDs of the test cluster (scripts/quickstart.sh), all of them running.
#   bench/write-cost.sh cpu|iops BEFORE AFTER [ROUNDS]    two binaries; 6 rounds
#     cpu   CPU time of all these OSDs for each write. They run with --no-poll, or
#           a core that waits for work would count, too. What else runs on the
#           machine matters less than for iops, but it does.
#     iops  as they run normally. Only on a machine with nothing else to do.
# The writes go to random places in OBJECTS objects of 4 MiB, which are made
# before the first round: the stores do not grow meanwhile. Each round starts both
# builds, in the other order than the round before, and writes at each depth for
# WARM seconds that do not count, then SECS that do. A round takes about 60 s. At
# the end, or when it is interrupted, it prints for each depth how AFTER compares
# with BEFORE in the same round: the mean, and the range in which the real
# difference is with 95 % (a cost can only be ruled out if it is outside of that).
# Then the objects (all nvb_* in the pool) are removed, and the OSDs run what they
# ran before. They keep their own options all the time.
# Keep the binaries outside of build/nvosd: a build would replace them.
# From the environment: DEPTHS="1 16 64" WARM=1 SECS=4 OBJECTS=64 POOL=nv3
# RT=podman BENCH=build/nvosd/tools/bench/nvosd-bench (the client, for both)
set -euo pipefail
usage() { sed -n '2,/^set /{/^set /!s/^# \{0,1\}//p}' "$0"; exit 2; }
number() { [[ $1 =~ ^[1-9][0-9]{0,5}$ ]]; }
mode=${1:-} before=${2:-} after=${3:-} rounds=${4:-6}
[[ $# -le 4 && ( $mode == cpu || $mode == iops ) ]] && number "$rounds" || usage
for b in "$before" "$after"; do
  [[ -f $b && -x $b ]] || { echo "not a program: '$b'" >&2; usage; }
done
WARM=${WARM:-1} SECS=${SECS:-4} OBJECTS=${OBJECTS:-64} POOL=${POOL:-nv3} RT=${RT:-podman} MON=nvosd-mon
read -r -a depths <<<"${DEPTHS:-1 16 64}"
for n in "$WARM" "$SECS" "$OBJECTS" "${depths[@]:-0}"; do
  number "$n" || { echo "WARM, SECS, OBJECTS and DEPTHS are whole numbers from 1 on: '$n'" >&2; exit 2; }
done
before=$(realpath "$before") after=$(realpath "$after")
root=$(cd "$(dirname "$0")/.." && pwd)
BENCH=$(realpath -m "${BENCH:-$root/build/nvosd/tools/bench/nvosd-bench}")
D=$(realpath -m "${NVOSD_CLUSTER:-$root/build/cluster}")
cd "$root"
fail() { echo "FAIL $*" >&2; exit 1; }
[[ -f $BENCH && -x $BENCH ]] || fail "no nvosd-bench at $BENCH: build it"
read -r -a osds <<<"$("$RT" exec $MON ceph osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')"
((${#osds[@]})) || fail "no test cluster with nvosd OSDs (scripts/quickstart.sh)"

# What each OSD runs now, and with which options (test-cluster.sh gives
# --osd-data and -c itself).
declare -A own_bin
for o in "${osds[@]}"; do
  args=()
  mapfile -d '' -t args 2>/dev/null <"/proc/$(cat "build/osd$o.pid" 2>/dev/null)/cmdline" || true
  declare -a "own_opts_$o=()"
  declare -n opts=own_opts_$o
  for ((i = 1; i < ${#args[@]}; ++i)); do
    case ${args[i]} in
      --osd-data) own_bin[$o]=${args[i - 1]}; ((++i)) ;;
      -c) ((++i)) ;;
      *) [[ ! ${own_bin[$o]:-} ]] || opts+=("${args[i]}") ;;
    esac
  done
  unset -n opts
  [[ ${own_bin[$o]:-} ]] || fail "osd.$o does not run (build/osd$o.pid)"
done

# In a session of its own, what interrupts us, as Ctrl-C or timeout, does not
# reach what it runs, nor the OSDs that it starts. These take signals as always,
# also when finish() ignores them.
apart=(setsid -w env --default-signal=INT,TERM,HUP)
declare -A pid
start() {  # all OSDs, with the build $1 ("": what they ran before) and more options
  local bin=$1 o
  shift
  pid=()
  for o in "${osds[@]}"; do "${apart[@]}" scripts/test-cluster.sh nvosd-stop "$o" >/dev/null || return 1; done
  for o in "${osds[@]}"; do
    local -n opts=own_opts_$o
    NVOSD_OSD=${bin:-${own_bin[$o]}} "${apart[@]}" scripts/test-cluster.sh nvosd-start "$o" "${opts[@]}" "$@" >/dev/null || return 1
    pid[$o]=$(cat "build/osd$o.pid") || return 1
  done
}
alive() {  # the same processes as start() left (a dead one has no exe)
  local o
  for o in "${osds[@]}"; do
    [[ $(readlink "/proc/${pid[$o]}/exe" 2>/dev/null) ]] || fail "osd.$o died; see build/osd$o.log"
  done
}
wait_clean() {
  for _ in $(seq 240); do
    "${apart[@]}" "$RT" exec $MON ceph pg stat 2>/dev/null | grep -Eq '^([0-9]+) pgs: \1 active\+clean;' && return 0
    sleep 0.5 || true
  done
  return 1
}
cpu() {  # ns so far, of all threads of these OSDs
  local o t a n=0
  for o in "${osds[@]}"; do
    for t in /proc/"${pid[$o]}"/task/*/schedstat; do
      { read -r a _ <"$t"; } 2>/dev/null && n=$((n + a))  # (a thread may end)
    done
  done
  echo $n
}
write() {  # at depth $1 for $2 s; more options
  local d=$1 s=$2
  shift 2
  timeout --foreground $((s + 120)) "$BENCH" -c "$D/etc/ceph.conf" -n client.admin --keyring "$D/etc/ceph.client.admin.keyring" \
    --pool "$POOL" --mode usual --rounds 1 --objects "$OBJECTS" --qd "$d" --seconds "$s" --warm 0 "$@" 2>&1
}
left() { "${apart[@]}" timeout 120 "$RT" exec $MON rados -p "$POOL" ls | { grep '^nvb_' || true; }; }
cleanup() {
  local names
  names=$(left) || return 1
  [[ ! $names ]] || xargs -n 500 "${apart[@]}" timeout 120 "$RT" exec $MON rados -p "$POOL" rm <<<"$names" || return 1
  names=$(left) && [[ ! $names ]]
}
summary() {
  "${apart[@]}" python3 -I - "$rows" "$mode" <<'PY'
import math, sys
rows = [l.split() for l in open(sys.argv[1])]
cpu = sys.argv[2] == "cpu"
# Student's t for 95 %, by the number of rounds less one (from 30 on: a bit wide).
T = [0, 12.71, 4.30, 3.18, 2.78, 2.57, 2.45, 2.36, 2.31, 2.26, 2.23, 2.20, 2.18, 2.16, 2.14, 2.13,
     2.12, 2.11, 2.10, 2.09, 2.09, 2.08, 2.07, 2.07, 2.06, 2.06, 2.06, 2.05, 2.05, 2.05, 2.04]
pct = lambda x: 100 * (math.exp(x) - 1)
print("AFTER against BEFORE, %s:" % ("CPU time per write in us" if cpu else "IOPS"))
for d in sorted({int(r[2]) for r in rows}):
    v = {(r[0], r[1]): float(r[4]) / 1000 if cpu else float(r[3]) for r in rows if int(r[2]) == d}
    both = [(v[r, "before"], v[r, "after"]) for r, w in v if w == "before" and (r, "after") in v]
    n = len(both)
    if not n:
        print("  QD%-3d no whole round" % d)
        continue
    x = [math.log(a / b) for b, a in both]
    m = sum(x) / n
    line = "  QD%-3d %8.1f -> %8.1f  %+5.1f %%" % (d, sum(b for b, _ in both) / n, sum(a for _, a in both) / n, pct(m))
    if n > 1:
        e = math.sqrt(sum((y - m) ** 2 for y in x) / (n - 1) / n) * T[min(n - 1, len(T) - 1)]
        line += "  (%+.1f to %+.1f)" % (pct(m - e), pct(m + e))
    print(line + "  %d round%s" % (n, "" if n == 1 else "s"))
PY
}

rows=$(mktemp)
finish() {  # finish [STATUS]
  local r=${1:-$?}
  trap '' INT TERM HUP  # (once more: go on, or OSDs or objects are left as they are)
  trap - EXIT
  [[ ! -s $rows ]] || summary || true
  rm -f "$rows"
  # First the OSDs: without them, removing the objects would wait for ever.
  if ! { start "" && wait_clean; }; then
    echo "FAIL could not start the OSDs again; objects nvb_* are left in pool $POOL" >&2
    r=1
  elif ! cleanup; then
    echo "FAIL objects nvb_* are left in pool $POOL" >&2
    r=1
  fi
  exit $r
}
trap finish EXIT
trap 'finish 130' INT TERM HUP  # (not exit: a second signal at once, as from timeout, would end finish as it begins)
more=()
[[ $mode == iops ]] || more=(--no-poll)
for ((r = 1; r <= rounds; ++r)); do
  order="before after"
  ((r % 2)) || order="after before"
  for w in $order; do
    start "${!w}" "${more[@]}" || fail "the OSDs do not start with ${!w}"
    wait_clean || fail "the PGs are not clean"
    if [[ $r$w == 1before ]]; then
      # New objects are whole; the first writes break them up. Not in round 1 alone.
      res=$(write 64 $((5 * WARM)) --fill) || fail "writes to pool $POOL: $res"
    fi
    for d in "${depths[@]}"; do
      res=$(write "$d" "$WARM") || fail "writes to pool $POOL: $res"
      alive
      c0=$(cpu)
      res=$(write "$d" "$SECS") || { alive; fail "writes to pool $POOL: $res"; }
      c1=$(cpu)
      alive
      read -r ops iops <<<"$(sed -n 's/^usual  *ops=\([0-9]*\) iops=\([0-9]*\) .*/\1 \2/p' <<<"$res")"
      ((${ops:-0} > 0 && ${iops:-0} > 0)) || fail "no writes in $SECS s: $res"
      ((ops * 10 >= iops * SECS * 9)) || fail "it wrote for much less than $SECS s: $res"
      ns=$(((c1 - c0) / ops))
      [[ $mode == iops ]] || ((ns > 0)) || fail "no CPU time measured"
      echo "$r $w $d $iops $ns" >>"$rows"
      if [[ $mode == cpu ]]; then
        printf 'round %d %-6s QD%-3d %7d ns of CPU per write (%d IOPS)\n' "$r" $w "$d" $ns "$iops"
      else
        printf 'round %d %-6s QD%-3d %7d IOPS\n' "$r" $w "$d" "$iops"
      fi
    done
  done
done
