#!/usr/bin/env bash
# nvosd vs BlueStore, 4K QD1 (and QD16 throughput), same test cluster,
# same drive. Pools: nvbench -> nvosd OSD, bsbench -> BlueStore OSD.
# Usage: bench/compare.sh LABEL [SECONDS]
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
label=$1 secs=${2:-10}
RT=${RT:-podman}
"$RT" cp "$root/bench/lat.py" nvosd-mon:/tmp/lat.py
for pool in ${POOLS:-nvbench bsbench}; do
  echo "== $label $pool"
  "$RT" exec nvosd-mon rados -p "$pool" bench "$secs" write -b 4096 -t 1 2>&1 |
    grep -E '^(Total writes made|Bandwidth|Average IOPS|Average Latency|Max latency|Min latency)'
  "$RT" exec nvosd-mon rados -p "$pool" bench "$secs" write -b 4096 -t 16 2>&1 |
    grep -E '^(Average IOPS|Average Latency)' | sed 's/^/QD16 /'
  for m in write overwrite read; do
    "$RT" exec nvosd-mon python3 /tmp/lat.py "$pool" "$secs" 4096 "$m"
  done
done
