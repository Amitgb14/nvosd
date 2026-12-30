# cold.py FILE: the table of cold.sh's lines "C {json}": the median, and the least and the most.
import collections, json, statistics, sys
r = collections.defaultdict(list)
for l in open(sys.argv[1]):
    if l.startswith("C "): j = json.loads(l[2:]); r[j["depth"], j["pass"], j["cache"]].append(j)
if not r: sys.exit("no results")
f = {"GBps": "GB/s", "faults_per_GB": "Page faults for a GB", "system_s_per_GB": "System CPU, s for a GB",
     "user_s_per_GB": "User CPU, s for a GB", "from_drive": "Part from the drive", "peak_rss_mib": "Most memory, MiB"}
def show(v): return f"{statistics.median(v):g}" + (f" ({min(v):g} to {max(v):g})" if len(v) > 1 else "")
print("| At once | Pass | Data cache | Runs | " + " | ".join(f.values()) + " |\n|" + "---|" * (len(f) + 4))
order = ["first", "full", "warm", "hit"]
for (d, p, c), js in sorted(r.items(), key=lambda x: (x[0][0], order.index(x[0][1]), x[0][2] != "on")):
    print(f"| {d} | {p} | {c} | {len(js)} | " + " | ".join(show([j[k] for j in js]) for k in f) + " |")
