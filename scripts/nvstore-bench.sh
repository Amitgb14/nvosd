#!/usr/bin/env bash
# Step 5 of docs/NVSTORE.md: the same RADOS workloads on a cluster made by
# scripts/nvstore-cluster.sh (same environment), one line per result:
#
#   large-write / large-seq / large-rand   4 MiB objects (KV-cache blocks)
#   huge-write / huge-seq                 16 MiB objects
#   small-write / small-rand              4 KiB objects
#   qd1-write                             4 KiB writes, one at a time
#
# Each in its own size-2 pool, deleted after; under 1 GiB of data each.
#   scripts/nvstore-bench.sh [label]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
eval "$("$here/nvstore-cluster.sh" env)"
label=${1:-$(ceph osd metadata 0 -f json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("osd_objectstore","?"))')}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
secs=${BENCH_SECS:-15}

pool() {
  ceph osd pool create "$1" 32 32 >/dev/null 2>&1
  ceph osd pool application enable "$1" rados >/dev/null 2>&1
  for ((t = 0; t < 120; t++)); do
    ceph pg ls-by-pool "$1" 2>/dev/null | awk 'NR>1 && $1 ~ /^[0-9]/' | grep -vq 'active+clean' || break
    sleep 1
  done
}
drop() { ceph osd pool rm "$1" "$1" --yes-i-really-really-mean-it >/dev/null 2>&1; }
# bench POOL NAME ARGS...: one rados bench run, one result line
bench() {
  local p=$1 name=$2
  shift 2
  (cd "$work" && rados -p "$p" bench "$@" >"$work/out" 2>&1)
  python3 - "$label" "$name" "$work/out" <<'EOF'
import re, sys
label, name, path = sys.argv[1:]
t = open(path).read()
def g(k):
    m = re.search(r'^' + re.escape(k) + r':\s+([0-9.e+-]+)', t, re.M)
    return float(m.group(1)) if m else float('nan')
mbs, iops, lat = g('Bandwidth (MB/sec)'), g('Average IOPS'), g('Average Latency(s)') * 1e3
mx = g('Max latency(s)') * 1e3
print(f"{label:10s} {name:12s} {mbs:9.1f} MB/s {iops:9.0f} IOPS  avg {lat:8.2f} ms  max {mx:8.1f} ms")
EOF
}

pool b_large
bench b_large large-write "$secs" write -t 16 --max-objects 100 --no-cleanup
bench b_large large-seq "$secs" seq -t 16
bench b_large large-rand "$secs" rand -t 16
drop b_large

pool b_huge
bench b_huge huge-write "$secs" write -t 8 -b 16777216 -O 16777216 --max-objects 25 --no-cleanup
bench b_huge huge-seq "$secs" seq -t 8
drop b_huge

pool b_small
bench b_small small-write "$secs" write -t 32 -b 4096 -O 4096 --max-objects 20000 --no-cleanup
bench b_small small-rand "$secs" rand -t 32
drop b_small

pool b_qd1
bench b_qd1 qd1-write "$secs" write -t 1 -b 4096 -O 4096 --max-objects 5000
drop b_qd1
