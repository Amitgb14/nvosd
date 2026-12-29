# sum.py [--md] FILE...: from the lines "R {json}": for each way, loader and number of reads the stores beside each other:
# median [least-most] of GB/s, and of the CPU seconds for a GB of the client, the OSD, and radosgw or the FUSE program.
import json, statistics as st, sys
md = "--md" in sys.argv; rows, stores = {}, []
for p in [a for a in sys.argv[1:] if a != "--md"]:
    for l in open(p):
        if l.startswith("R {"):
            r = json.loads(l[2:]); r["way_cpu_s"] = r.get("rgw_cpu_s", 0) + r.get("fuse_cpu_s", 0)
            rows.setdefault((r["model"], r["path"], r["loader"], r["threads"]), {}).setdefault(r["store"], []).append(r)
            if r["store"] not in stores: stores.append(r["store"])
def show(v): return f"{st.median(v):.2f} [{min(v):.2f}-{max(v):.2f}]"
def apart(a, b):  # no value of one lies between those of the other
    return max(a) < min(b) or max(b) < min(a)
head = ["model", "way", "loader", "reads", "store", "runs", "s", "GB/s", "against bluestore", "client", "osd", "rgw/fuse"]; out = []
for k in sorted(rows):
    for s in sorted(rows[k], key=stores.index):
        v = rows[k][s]; g = [x["GBps"] for x in v]; b = [x["GBps"] for x in rows[k].get("bluestore", [])]
        cpu = [show([x.get(n, 0) / (x["bytes"] / 1e9) for x in v]) if any(n in x for x in v) and any(x.get(n) for x in v) else "-" for n in ("client_cpu_s", "osd_cpu_s", "way_cpu_s")]
        d = "" if s in ("bluestore", "local") or not b else "too few runs" if min(len(g), len(b)) < 3 else f"{100 * (st.median(g) / st.median(b) - 1):+.0f} %" if apart(g, b) else "no difference shown"
        out.append([*map(str, k), s, str(len(v)), show([x["s"] for x in v]), show(g), d, *cpu])
if md:
    print("| " + " | ".join(head) + " |\n|" + "---|" * len(head)); [print("| " + " | ".join(o) + " |") for o in out]
else:
    w = [max(len(o[i]) for o in [head, *out]) for i in range(len(head))]
    for o in [head, *out]: print("  ".join(x.ljust(n) for x, n in zip(o, w)).rstrip())
print("\nclient, osd, rgw/fuse: CPU seconds for a GB. Median [least-most]. 'no difference shown': the runs of the two stores overlap.")
