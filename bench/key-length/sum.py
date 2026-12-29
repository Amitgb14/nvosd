#!/usr/bin/env python3
"""sum.py FILE...: the tables of bench/key-length from the lines "R {json}" of cases.sh or limit.sh.

Median (least to most) of the turns. Long keys are compared with those of 16 bytes only where the
ranges do not overlap, and there were two turns at least; "~" says that they do overlap."""
import json, statistics as st, sys
from collections import defaultdict

NAMES = [("fill", 16, "new, 16 at once"), ("write", 1, "written again, 1"), ("write", 16, "written again, 16"),
         ("read", 1, "read, 1"), ("read", 16, "read, 16"),
         ("cold", 1, "read after a restart, 1"), ("cold", 16, "read after a restart, 16")]


def num(x):
    return "%.0f" % x if x >= 100 else "%.1f" % x if x >= 10 else "%.2f" % x


def cell(v, base):
    if not v:
        return "-"
    s = num(st.median(v)) + (" (%s to %s)" % (num(min(v)), num(max(v))) if len(v) > 1 else "")
    if base and base is not v and len(v) > 1 and len(base) > 1:
        apart = min(v) > max(base) or max(v) < min(base)
        s += " %+.0f%%" % (100 * (st.median(v) / st.median(base) - 1)) if apart else " ~"
    return s


def table(head, rows):
    print("| | " + " | ".join(head) + " |")
    print("|---" * (len(head) + 1) + "|")
    for name, cells in rows:
        print("| %s | %s |" % (name, " | ".join(cells)))
    print()


def main(files):
    got = [json.loads(l[2:]) for f in files for l in open(f, errors="replace") if l.startswith("R {")]
    if not got:
        print("no results")
        return 1
    if "clients" in got[0]:
        n = sorted({r["clients"] for r in got})
        v = defaultdict(list)
        for r in got:
            v[r["kind"], r["klen"], r["value"], r["stage"], r["clients"]].append(r["iops"])
        print("Requests a second, 16 at once, by the number of librados clients\n")
        head = [str(c) for c in n]
        table(head, [("%s, keys of %d, values of %d, %s" % k, [cell(v[k + (c,)], None) for c in n])
                     for k in dict.fromkeys(k[:4] for k in v)])
        return 0
    v = defaultdict(list)
    for r in got:
        case = (r["kind"], r["value"], r["entries"])
        key = (r["klen"], r["shape"] if r["klen"] > 16 else "")
        s = r["stage"]
        if s == "index":
            v[case, key, "index"].append(r["bytes"] / 2**20)
        elif s == "memory":
            v[case, key, "memory"].append(r["kib"] / 1024)
        elif s == "drive":
            v[case, key, "drive"].append(r["bytes"] / r["ops"] / 1024)
        else:
            for m in ("iops", "p50", "p99"):
                v[case, key, s, r["depth"], m].append(r[m])
    for case in sorted({k[0] for k in v}, key=lambda c: (c[0], c[1], c[2])):
        keys = sorted({k[1] for k in v if k[0] == case})
        print("### %s, values of %d bytes, %d entries\n" % ({"obj": "Object names", "omap": "Omap keys"}[case[0]], case[1], case[2]))
        base = keys[0] if keys[0][0] == 16 else None
        row = lambda *what: [cell(v.get((case, k) + what), base and v.get((case, base) + what)) for k in keys]
        rows = [("%s: %s" % (name, u), row(s, d, m)) for s, d, name in NAMES
                for m, u in (("iops", "a second"), ("p50", "p50, us"), ("p99", "p99, us"))]
        rows += [("index, MiB", row("index")), ("written to the drive for each write, KiB", row("drive")),
                 ("memory of the OSD, MiB", row("memory"))]
        table(["%d%s" % (k[0], {"common": ", begin alike", "differ": ", differ" if case[0] == "omap" else "", "": ""}[k[1]]) for k in keys], rows)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
