#!/usr/bin/env bash
# nvosd against BlueStore, 4 KiB, on one host (#204): what bench/results/M1.md, M2.md, latency-1.md and the results of
# 2026-12-18 in docs/DESIGN.md compare. With one copy and with three, both stores in turns, the other one first each time:
#   one at a time   librados (bench/lat.py): new objects, overwrites, reads; RBD (fio, without librbd's cache): random writes and reads
#   under load      librados: 16 writes at once (rados bench); RBD: 4 clients with 32 at once each, and the CPU for it
#   with flushes    one copy: one write at a time and 16 at once, both stores started again with flushes
# On a test cluster with both: scripts/quickstart.sh --osds 3 --cores 2 --size 4 --bluestore 3 --bs-size 4. Makes pools of
# its own and removes them, and starts the OSDs again without flushes at its end. Nothing else should run on the machine.
#   scripts/bluestore-bench.sh [plain|flush|all]   (default all)
# IT DOES NOT START BY ITSELF: the whole machine froze twice while it ran (29 December 2026), and the cause is not known.
# Who wants it all the same, with nothing unsaved on the machine, sets NVOSD_BLUESTORE_BENCH=may-freeze.
#   TURNS (3), SECS for each measurement (5), SIZE of the RBD image in MiB (1024), FIO_IMG (bench/model-load/prepare.sh)
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
WHAT=${1:-all} TURNS=${TURNS:-3} SECS=${SECS:-5} SIZE=${SIZE:-1024} FIO_IMG=${FIO_IMG:-localhost/nvload-fio:v21.2.0}
[[ $# -le 1 && $WHAT =~ ^(plain|flush|all)$ ]] || { sed -n 2,15p "$0"; exit 2; }
for v in TURNS SECS SIZE; do [[ ${!v} =~ ^[1-9][0-9]{0,4}$ ]] || { echo "$v is a whole number from 1 on: '${!v}'" >&2; exit 2; }; done
[[ ${NVOSD_BLUESTORE_BENCH:-} == may-freeze ]] || { echo "not started: the whole machine froze twice while this script ran (29 December 2026, #204), and the cause is not known.
To run it all the same, with nothing unsaved on this machine: NVOSD_BLUESTORE_BENCH=may-freeze $0 $*" >&2; exit 3; }
tc=scripts/test-cluster.sh D=${NVOSD_CLUSTER:-$PWD/build/cluster} P=bsbench-$$ bad=0 flushes=
c() { "$tc" ceph "$@"; }
fail() { echo "FAIL $*" >&2; exit 1; }
missed() { echo "FAILED: $*" >&2; bad=1; }
declare -A osds
for k in nvosd bluestore; do osds[$k]=$(c osd crush class ls-osd $k 2>/dev/null | tr '\n' ' '); [[ ${osds[$k]// /} ]] || fail "no $k OSDs: see --help"; done
for o in ${osds[bluestore]}; do meta=$(c osd metadata "$o" 2>/dev/null) || fail "cannot read the metadata of osd.$o: does the monitor answer?"
  grep -q '"rotational": "0"' <<<"$meta" || fail "osd.$o has BlueStore's settings for a hard disk (#204)"; done
pools() { local k n; for k in nvosd bluestore; do for n in 1 3; do echo "$P-$k-$n"; done; done; }
pid_of() { if [[ $1 == nvosd ]]; then cat "build/osd$2.pid"; else podman inspect -f '{{.State.Pid}}' "nvosd-osd$2"; fi; }
ticks() { local o t=0; for o in ${osds[$1]}; do t=$((t + $(sed 's/.*) //' "/proc/$(pid_of "$1" "$o")/stat" | awk '{print $12 + $13}'))); done; echo $t; }
clean() { local s; for _ in $(seq 300); do s=$(c pg stat 2>/dev/null); [[ $s =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0; sleep 0.5; done; return 1; }
# The options of an nvosd OSD, but for its directory and ceph.conf, which come first (test-cluster.sh), and --durability: own_ID.
# Read once, before the first stop: one that is stopped has none to read.
options() { local -n own=own_$1; local p i args=(); own=(); p=$(pid_of nvosd "$1" 2>/dev/null); [[ $p =~ ^[0-9]+$ ]] || return 1
  mapfile -d '' -t args 2>/dev/null <"/proc/$p/cmdline" || return 1
  for ((i = 0; i < ${#args[@]}; i++)); do [[ ${args[i]} != --osd-data ]] || break; done; ((i < ${#args[@]})) || return 1
  for ((; i < ${#args[@]}; i++)); do case ${args[i]} in --osd-data | -c | --durability) ((++i)) ;; *) own+=("${args[i]}") ;; esac; done; }
again() { local -n own=own_$1; "$tc" nvosd-stop "$1" 3>&-; "$tc" nvosd-start "$1" "${own[@]}" "${@:2}" 3>&-; }
# All OSDs again, with flushes ($1 = flush) or without; each with its own options, and all of them, also if one fails: $down names those.
restart() { local o; down=
  for o in ${osds[nvosd]}; do again "$o" $([[ $1 == plain ]] || echo --durability flush) || down+=" osd.$o"; done >/dev/null 2>&1
  for o in ${osds[bluestore]}; do podman stop -t 60 "nvosd-osd$o" 3>&-; "$tc" bluestore-start "$o" $([[ $1 == flush ]] || echo nosync) 3>&- || down+=" osd.$o"; done >/dev/null 2>&1
  [[ ! $down ]] || return 1; clean || { down=", but the PGs are not clean"; return 1; }; }
clean_up() { trap '' INT TERM HUP; trap - EXIT; local p; podman rm -f -t 0 nvosd-mon-fio >/dev/null 2>&1
  for p in $(pools); do c osd pool rm "$p" "$p" --yes-i-really-really-mean-it; done >/dev/null 2>&1
  [[ ! $flushes ]] || restart plain || echo "the OSDs did not all start again without flushes:$down. Do not measure on this cluster" >&3; rm -rf "$out"; }
out=$(mktemp -d) || exit 1
exec 3>&2   # (a signal can come while restart() is silent)
trap clean_up EXIT; trap 'clean_up; exit 130' INT TERM HUP   # (a second signal at once, as from timeout: it cleans up then)
result() { echo "R {\"mode\": \"$mode\", \"store\": \"$k\", \"copies\": $n, \"turn\": $t, \"what\": \"$1\", $2}" | tee -a "$out/r"; }
lat() { podman exec nvosd-mon python3 /tmp/lat.py "$pool" "$SECS" 4096 "$1" >"$out/lat" 2>&1 && l=$(sed -nE 's/.* iops=([0-9]+) .*p50=([0-9.]+)us p99=([0-9.]+)us.*/"iops": \1, "p50": \2, "p99": \3/p' "$out/lat") && [[ $l ]] &&
    result "librados, $2, 1" "$l" || missed "$pool lat.py $1: $(tail -1 "$out/lat")"; }
rbench() { podman exec nvosd-mon rados -p "$pool" bench "$SECS" write -b 4096 -t 16 >"$out/rb" 2>&1; local i; i=$(awk '/^Average IOPS:/ {print $3}' "$out/rb")
  [[ $i ]] && result "librados, new objects, 16" "\"iops\": $i" || missed "$pool rados bench: $(tail -1 "$out/rb")"; }
fio() { local rw=$1 jobs=$2 depth=$3 a b; a=$(ticks "$k")
  podman run --rm --name nvosd-mon-fio --net=host --security-opt label=disable -v "$D/etc:/etc/ceph" --entrypoint fio "$FIO_IMG" --name=x --ioengine=rbd --clientname=admin --pool="$pool" --rbdname=img \
    --rw="$rw" --bs="${4:-4k}" --iodepth="$depth" --numjobs="$jobs" --group_reporting ${5:---time_based --runtime="$SECS"} --size="${SIZE}M" --output-format=json >"$out/fio" 2>"$out/fio.err" || return 1
  b=$(ticks "$k"); l=$(python3 -I - "$out/fio" "$rw" $((b - a)) "$(getconf CLK_TCK)" <<'P'
import json, sys
s = open(sys.argv[1]).read()
j = json.loads(s[s.index("{"):])["jobs"][0]
r = j["read" if "read" in sys.argv[2] else "write"]
if j["error"] or not r["total_ios"]:
    sys.exit("no I/O, or an error: %d" % j["error"])
p = r["clat_ns"]["percentile"]
print('"iops": %.0f, "p50": %.1f, "p99": %.1f, "cpu": %.1f' % (r["iops"], p["50.000000"] / 1e3, p["99.000000"] / 1e3, 1e6 * int(sys.argv[3]) / int(sys.argv[4]) / r["total_ios"]))
P
  ); }
rbd() { local l=; fio "$1" "$2" "$3" && [[ $l ]] && result "RBD, random ${1#rand}s, $(($2 * $3))" "$l" || missed "$pool fio $1: $(tail -1 "$out/fio.err")"; }
podman cp bench/lat.py nvosd-mon:/tmp/lat.py >/dev/null 2>&1 || fail "no monitor"
[[ $WHAT == plain ]] || for o in ${osds[nvosd]}; do declare -a "own_$o"; options "$o" || fail "cannot read the options of osd.$o (build/osd$o.pid)"; done
mode=plain t=0 l=
for k in nvosd bluestore; do for n in 1 3; do pool=$P-$k-$n
  { c osd pool create "$pool" 32 32 replicated "$([[ $k == nvosd ]] && echo nv || echo bs)" --autoscale-mode=off && c osd pool set "$pool" size $n --yes-i-really-mean-it &&
    c osd pool set "$pool" min_size $((n / 2 + 1)) && c osd pool application enable "$pool" rbd; } >/dev/null 2>&1 || fail "pool $pool"
done; done
clean || fail "not clean"
if [[ $WHAT != flush ]]; then
  # Without librbd's cache: with it a write ends in the client's memory.
  for pool in $(pools); do k=nvosd; podman exec nvosd-mon rbd create "$pool/img" --size "$SIZE" >/dev/null 2>&1 && podman exec nvosd-mon rbd config image set "$pool/img" rbd_cache false >/dev/null 2>&1 && fio write 1 16 4M " " || fail "the image in $pool: $(tail -1 "$out/fio.err" 2>/dev/null)"; done
fi
turns() { local order; for ((t = 1; t <= TURNS; t++)); do order="nvosd bluestore"; ((t % 2)) || order="bluestore nvosd"
    for n in $1; do for k in $order; do pool=$P-$k-$n; "$2"; done; done; echo "$(date +%T) $mode, turn $t: $SECONDS s so far"; done; }
plain() { lat write "new objects"; lat overwrite overwrites; lat read reads; rbench; rbd randwrite 1 1; rbd randread 1 1; rbd randwrite 4 32; rbd randread 4 32; }
flush() { lat write "new objects"; lat overwrite overwrites; rbench; }
[[ $WHAT == flush ]] || turns "1 3" plain
if [[ $WHAT != plain ]]; then mode=flush flushes=1; restart flush || fail "the OSDs did not all start with flushes:$down"; turns 1 flush; fi
python3 -I - "$out/r" <<'P'
import json, statistics as st, sys
from collections import defaultdict
v = defaultdict(list)
for l in open(sys.argv[1]):
    r = json.loads(l[2:])
    for m in ("iops", "p50", "p99", "cpu"):
        if m in r and (m != "cpu" or r["what"].endswith("128")):
            v[r["mode"], r["copies"], r["what"], m, r["store"]].append(r[m])
num = lambda x: "%.0f" % x if x >= 100 else "%.1f" % x
cell = lambda a: "%s (%s to %s)" % (num(st.median(a)), num(min(a)), num(max(a))) if a else "-"
name = {"iops": "a second", "p50": "p50, us", "p99": "p99, us", "cpu": "CPU for each, us"}
for mode, copies in sorted({k[:2] for k in v}, key=lambda k: (k[0] != "plain", k[1])):
    print("### %d cop%s, %s flushes\n\n| | nvosd | BlueStore | |\n|---|---|---|---|" % (copies, "y" if copies == 1 else "ies", "with" if mode == "flush" else "without"))
    for what, m in dict.fromkeys(k[2:4] for k in v if k[:2] == (mode, copies)):
        a, b = v[mode, copies, what, m, "nvosd"], v[mode, copies, what, m, "bluestore"]
        apart = len(a) > 1 and len(b) > 1 and (min(a) > max(b) or max(a) < min(b))
        print("| %s: %s | %s | %s | %s |" % (what, name[m], cell(a), cell(b), "%+.0f%%" % (100 * (st.median(a) / st.median(b) - 1)) if apart else "~"))
    print()
P
exit $bad
