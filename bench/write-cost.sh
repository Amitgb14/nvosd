#!/usr/bin/env bash
# What a change costs a 4 KiB write: two builds of nvosd-osd in turn, on the
# nvosd OSDs of the test cluster (scripts/quickstart.sh).
#   bench/write-cost.sh cpu|iops BEFORE AFTER [ROUNDS]    two binaries; 6 rounds
#     cpu   CPU time of all these OSDs for each write. They run with --no-poll, or
#           a core that waits for work would count, too. What else runs on the
#           machine matters less than for iops, but it does.
#     iops  as they run normally. Only on a machine with nothing else to do.
# Each round starts both builds, in the other order than the round before, and
# writes at each depth for WARM seconds that do not count, then SECS that do. A
# round takes about 45 s. At the end, or when it is interrupted, it prints for
# each depth how AFTER compares with BEFORE in the same round: the mean, and the
# range in which the real difference is with 95 % (a cost can only be ruled out
# if it is outside of that). Then the OSDs run the cluster's own build again.
# Keep the binaries outside of build/nvosd: a build would replace them.
# From the environment: DEPTHS="1 16 64" WARM=1 SECS=4 POOL=nv3 RT=podman
set -euo pipefail
usage() { sed -n '2,/^set /{/^set /!s/^# \{0,1\}//p}' "$0"; exit 2; }
number() { [[ $1 =~ ^[1-9][0-9]{0,5}$ ]]; }
mode=${1:-} before=${2:-} after=${3:-} rounds=${4:-6}
[[ $# -le 4 && ( $mode == cpu || $mode == iops ) ]] && number "$rounds" || usage
for b in "$before" "$after"; do
  [[ -f $b && -x $b ]] || { echo "not a program: '$b'" >&2; usage; }
done
WARM=${WARM:-1} SECS=${SECS:-4} POOL=${POOL:-nv3} RT=${RT:-podman} MON=nvosd-mon
read -r -a depths <<<"${DEPTHS:-1 16 64}"
for n in "$WARM" "$SECS" "${depths[@]:-0}"; do
  number "$n" || { echo "WARM, SECS and DEPTHS are whole numbers from 1 on: '$n'" >&2; exit 2; }
done
before=$(realpath "$before") after=$(realpath "$after")
cd "$(dirname "$0")/.."
fail() { echo "FAIL $*" >&2; exit 1; }
read -r -a osds <<<"$("$RT" exec $MON ceph osd crush class ls-osd nvosd 2>/dev/null | tr '\n' ' ')"
((${#osds[@]})) || fail "no test cluster with nvosd OSDs (scripts/quickstart.sh)"
opts=()
[[ $mode == iops ]] || opts=(--no-poll)

start() {  # all OSDs, with the build $1 ("": the cluster's own) and options
  local bin=$1 o
  shift
  for o in "${osds[@]}"; do scripts/test-cluster.sh nvosd-stop "$o" >/dev/null || return 1; done
  for o in "${osds[@]}"; do
    NVOSD_OSD=$bin scripts/test-cluster.sh nvosd-start "$o" "$@" >/dev/null || return 1
  done
}
wait_clean() {
  for _ in $(seq 240); do
    "$RT" exec $MON ceph pg stat 2>/dev/null | grep -Eq '^([0-9]+) pgs: \1 active\+clean;' && return 0
    sleep 0.5
  done
  return 1
}
cpu() {  # ns so far, of all threads of these OSDs
  local o t a n=0
  for o in "${osds[@]}"; do
    for t in /proc/"$(cat "build/osd$o.pid")"/task/*/schedstat; do
      read -r a _ <"$t" && n=$((n + a))
    done
  done
  echo $n
}
write() {  # at depth $1 for $2 s; no more than 2000 objects, over and over
  "$RT" exec $MON rados -p "$POOL" bench "$2" write -b 4096 -t "$1" --no-cleanup --max-objects 2000 2>&1
}
cleanup() {
  timeout 60 "$RT" exec $MON rados -p "$POOL" cleanup --prefix benchmark_data >/dev/null 2>&1 || true
}
summary() {
  python3 -I - "$rows" "$mode" <<'PY'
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
        continue
    x = [math.log(a / b) for b, a in both]
    m = sum(x) / n
    line = "  QD%-3d %8.1f -> %8.1f  %+5.1f %%" % (d, sum(b for b, _ in both) / n, sum(a for _, a in both) / n, pct(m))
    if n > 1:
        e = math.sqrt(sum((y - m) ** 2 for y in x) / (n - 1) / n) * T[min(n - 1, len(T) - 1)]
        line += "  (%+.1f to %+.1f)" % (pct(m - e), pct(m + e))
    print(line + "  %d rounds" % n)
PY
}

rows=$(mktemp)
finish() {
  local r=$?
  trap - EXIT
  trap : INT TERM  # (once more: go on, or the cluster stays without OSDs)
  [[ ! -s $rows ]] || summary || true
  rm -f "$rows"
  # First the OSDs: what interrupts us, as Ctrl-C or timeout, can end them too,
  # and without them the cleanup would wait for ever.
  if start "" && wait_clean; then
    cleanup
  else
    echo "could not start the OSDs again" >&2
    r=1
  fi
  exit $r
}
trap finish EXIT
trap 'exit 130' INT TERM
for ((r = 1; r <= rounds; ++r)); do
  order="before after"
  ((r % 2)) || order="after before"
  for w in $order; do
    start "${!w}" "${opts[@]}" || fail "the OSDs do not start with ${!w}"
    wait_clean || fail "the PGs are not clean"
    for d in "${depths[@]}"; do
      write "$d" "$WARM" >/dev/null || fail "writes to pool $POOL"
      c0=$(cpu)
      res=$(write "$d" "$SECS") || fail "writes to pool $POOL: $res"
      c1=$(cpu)
      ops=$(awk '/^Total writes made/ {print $NF}' <<<"$res")
      iops=$(awk '/^Average IOPS/ {print $NF}' <<<"$res")
      ((${ops:-0} > 0 && ${iops:-0} > 0)) || fail "no writes in $SECS s: $res"
      echo "$r $w $d $iops $(((c1 - c0) / ops))" >>"$rows"
      if [[ $mode == cpu ]]; then
        printf 'round %d %-6s QD%-3d %7d ns of CPU per write (%d IOPS)\n' "$r" $w "$d" $(((c1 - c0) / ops)) "$iops"
      else
        printf 'round %d %-6s QD%-3d %7d IOPS\n' "$r" $w "$d" "$iops"
      fi
    done
    cleanup
  done
done
