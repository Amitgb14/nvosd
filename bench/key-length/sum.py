#!/usr/bin/env python3
"""sum.py FILE...: the tables of bench/key-length from the lines "R {json}" of cases.sh or limit.sh.

Median (least to most) of the turns. Long keys are compared with those of 16 bytes only where the
ranges do not overlap, and there were two turns at least; "~" says that they do overlap.
With results of nvosd and of BlueStore the two are compared in the same way, before the tables of each."""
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


WHAT = [((s, d, m), "%s: %s" % (name, u)) for s, d, name in NAMES
        for m, u in (("iops", "a second"), ("p50", "p50, us"), ("p99", "p99, us"))]
REST = [(("index",), "index, MiB"), (("drive",), "written to the drive for each write, KiB"),
        (("memory",), "memory of the OSD, MiB"), (("peak",), "the most memory it had, MiB")]
STORE = {"nvosd": "nvosd", "bluestore": "BlueStore"}
MEM = {"small": "64 MiB for metadata", "full": "4 GiB in all"}


def title(case):
    return "%s, values of %d bytes, %d entries" % ({"obj": "Object names", "omap": "Omap keys"}[case[0]], case[1], case[2])


def key_name(kind, k):
    return "%d%s" % (k[0], {"common": ", begin alike", "differ": ", differ" if kind == "omap" else "", "": ""}[k[1]])


def compare(v):
    """nvosd against BlueStore, for each case and memory; and first all where nvosd is behind."""
    both = {k[1:] for k in v if k[0] == "nvosd"} & {k[1:] for k in v if k[0] == "bluestore"}
    places = sorted({k[:3] for k in both}, key=lambda k: (k[0] != "small", k[1], k[2]))
    worse = []
    for mem, case, key in places:
        for what, name in WHAT + REST:
            a, b = (v.get((st, mem, case, key) + what) for st in ("nvosd", "bluestore"))
            if not a or not b or len(a) < 2 or len(b) < 2:
                continue
            speed = what[-1] == "iops"  # (of all else, less is better)
            if not (max(a) < min(b) if speed else min(a) > max(b)):
                continue
            by = st_ratio(b, a) if speed else st_ratio(a, b)
            if by >= 1.005:
                worse.append((not speed, -by, "| %s | %s | %s | %s | %s | %s | %+.0f%% |" % (
                    title(case), key_name(case[0], key), MEM[mem], name,
                    num(st.median(a)), num(st.median(b)), 100 * (st_ratio(a, b) - 1))))
    print("## nvosd next to BlueStore\n")
    if worse:
        print("Where nvosd is worse, with the ranges of the turns apart (fewer requests a second first, then what is higher):\n")
        print("| | Key | Memory | | nvosd | BlueStore | |\n|---|---|---|---|---|---|---|")
        print("\n".join(l for _, _, l in sorted(worse)) + "\n")
    else:
        print("nowhere is nvosd worse with the ranges of the turns apart\n")
    print("In each cell: nvosd, then BlueStore, medians; and how much more or less nvosd has.\n")
    for mem, case in dict.fromkeys(p[:2] for p in places):
        keys = sorted({p[2] for p in places if p[:2] == (mem, case)})
        rows = []
        for what, name in WHAT + REST:
            cells = []
            for k in keys:
                a, b = (v.get((st, mem, case, k) + what) for st in ("nvosd", "bluestore"))
                if not a or not b:
                    cells.append("-")
                    continue
                apart = len(a) > 1 and len(b) > 1 and (min(a) > max(b) or max(a) < min(b))
                cells.append("%s / %s %s" % (num(st.median(a)), num(st.median(b)),
                                             "%+.0f%%" % (100 * (st_ratio(a, b) - 1)) if apart else "~"))
            rows.append((name, cells))
        print("### %s, %s\n" % (title(case), MEM[mem]))
        table([key_name(case[0], k) for k in keys], rows)


def st_ratio(a, b):
    return st.median(a) / st.median(b) if st.median(b) else float("inf")


def main(files):
    got = [json.loads(l[2:]) for f in files for l in open(f, errors="replace") if l.startswith("R {")]
    if not got:
        print("no results")
        return 1
    if "clients" in got[0]:
        n = sorted({r["clients"] for r in got})
        v = defaultdict(list)
        for r in got:
            v[r.get("store", "nvosd"), r["kind"], r["klen"], r["value"], r["stage"], r["clients"]].append(r["iops"])
        print("Requests a second, 16 at once, by the number of librados clients\n")
        head = [str(c) for c in n]
        # (No store is named where all is nvosd's, as in the results from before #202.)
        named = {k[0] for k in v} != {"nvosd"}
        table(head, [((STORE[k[0]] + ": " if named else "") + "%s, keys of %d, values of %d, %s" % k[1:],
                      [cell(v.get(k + (c,)), None) for c in n])
                     for k in sorted(dict.fromkeys(k[:5] for k in v), key=lambda k: k[0] != "nvosd")])
        return 0
    v = defaultdict(list)
    for r in got:
        # (Results from before #202 are of nvosd, with little memory.)
        at = (r.get("store", "nvosd"), r.get("mem", "small"), (r["kind"], r["value"], r["entries"]),
              (r["klen"], r["shape"] if r["klen"] > 16 else ""))
        s = r["stage"]
        if s == "index":
            v[at + ("index",)].append(r["bytes"] / 2**20)
        elif s in ("memory", "peak"):
            v[at + (s,)].append(r["kib"] / 1024)
        elif s == "drive":
            v[at + ("drive",)].append(r["bytes"] / r["ops"] / 1024)
        else:
            for m in ("iops", "p50", "p99"):
                v[at + (s, r["depth"], m)].append(r[m])
    stores = sorted({k[0] for k in v}, reverse=True)
    if len(stores) > 1:
        compare(v)
    several = len({k[:2] for k in v}) > 1
    for store, mem, case in sorted({k[:3] for k in v}, key=lambda c: (stores.index(c[0]), c[1] != "small", c[2])):
        keys = sorted({k[3] for k in v if k[:3] == (store, mem, case)})
        name = STORE[store]
        print("### " + title(case) + (", %s, %s" % (name, MEM[mem]) if several else "") + "\n")
        get = lambda k, what: v.get((store, mem, case, k) + what)
        base = keys[0] if keys[0][0] == 16 else None
        rows = [(name, [cell(get(k, what), base and get(base, what)) for k in keys]) for what, name in WHAT + REST
                if what != ("peak",) or any(get(k, what) for k in keys)]
        table([key_name(case[0], k) for k in keys], rows)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
