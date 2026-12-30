#!/bin/bash
# run.sh BINARY FILE: every kind of buffer (buffers.cc) at 1, 8 and 32 reads at once, TURNS (3) times with the order turned
# round; prints the lines, then least and most of each. FILE is only read; it needs TOTAL (2048) MiB, which is also the
# memory it takes. CPUS: which CPUs, two or more for "ready" (none: any). Some 30 s. The machine should have nothing else to do.
set -uo pipefail
[[ -x ${1:-} && -f ${2:-} ]] || { sed -n 2,4p "$0"; exit 2; }
read -ra D <<<"${DEPTHS:-1 8 32}"; modes=(reused grow small huge ready) ok=0 pin=()
[[ -z ${CPUS:-} ]] || pin=(taskset -c "$CPUS")
a=$(awk '/^MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
((a >= ${TOTAL:-2048} + 4096)) || { echo "only $a MiB of memory free"; exit 1; }
echo "huge pages: $(</sys/kernel/mm/transparent_hugepage/enabled), defrag: $(</sys/kernel/mm/transparent_hugepage/defrag)"
out=$(for ((t = 0; t < ${TURNS:-3}; t++)); do
  for d in "${D[@]}"; do for m in "${modes[@]}"; do "${pin[@]}" "$1" "$2" "$m" depth="$d" total="${TOTAL:-2048}" || echo "FAILED: $m, $d at once"; done; done
  mapfile -t modes < <(printf '%s\n' "${modes[@]}" | tac)
done)
echo "$out"
! grep -q ^FAILED <<<"$out" || ok=1
python3 -I -c '
import collections, json, sys
r = collections.defaultdict(list)
for l in sys.stdin:
    if l.startswith("{"): j = json.loads(l); r[j["depth"], j["mode"]].append(j)
if not r: sys.exit("no results")
f = ["GBps", "submit_us", "faults_per_GB", "cpu_s_per_GB", "filler_cpu_s_per_GB", "late", "huge_mib"]
print("| At once | Buffers | Runs | " + " | ".join(f) + " |\n|" + "---|" * (len(f) + 3))
for (d, m), js in r.items():
    print(f"| {d} | {m} | {len(js)} | " + " | ".join(f"{min(j[k] for j in js):g} to {max(j[k] for j in js):g}" for k in f) + " |")' <<<"$out" || ok=1
exit $ok
