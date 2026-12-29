#!/usr/bin/env python3
"""table.py DIR [reads|summary]: Markdown tables of the results run.sh left in DIR/res.

Hits by bytes of the clients' reads, percent: LRU, the difference of each other
way to it in points, and the most that is possible.
reads: hits by reads, without the most that is possible (known by bytes only),
for the cases whose objects differ in size; it is an error if others differ
from the hits by bytes.
summary: for each size of cache the least, the most and the mean difference
over the real traces' cases in which nothing else is read through the cache.
"""
import os
import sys

WAYS = ("2q", "arc", "s3fifo", "tinylfu")
HEAD = "| 2Q | ARC | S3-FIFO | W-TinyLFU |"


def rows(path, column):
    got = {}
    for l in open(path):
        if not l.startswith("#"):
            f = l.split()
            got.setdefault(f[0], {})[f[1].replace("2q25", "2q")] = float(f[column])
    return got


def size(limit):
    return f"{float(limit[:-1]) / 2**30:.1f} GiB" if limit.endswith("B") else limit + " %"


def table(cases, reads):
    print("| Case | Cache | LRU " + HEAD + ("" if reads else " Best possible |"))
    print("|---" * (7 if reads else 8) + "|")
    for name, by in cases:
        for limit, w in by[reads].items():
            if reads and "mixed" not in name:
                if w != {**by[False][limit], "best": w["best"]}:
                    sys.exit(f"{name}: hits by reads and by bytes differ")
                continue
            cells = [f"{w['lru']:.1f}"]
            for way in WAYS:
                d = w[way] - w["lru"] if way in w else None
                cells.append("" if d is None else f"**{d:+.1f}**" if d >= 3 else f"{d:+.1f}")
            print("|", " | ".join([name, size(limit), *cells] + ([] if reads else [f"{w['best']:.1f}"])), "|")


def summary(cases):
    kinds = ("", ".host", ".pool", ".pool-host", ".mixed", ".mixed-host")
    want = {t + k for t in ("conversation", "toolagent", "agentx") for k in kinds}
    chosen = [by[False] for name, by in cases if name in want]
    if len(chosen) != len(want):
        sys.exit("not all cases are there")
    print("| Cache " + HEAD + "\n|---|---|---|---|---|")
    for limit in chosen[0]:
        cells = []
        for way in WAYS:
            d = [c[limit][way] - c[limit]["lru"] for c in chosen]
            cells.append(f"{min(d):+.1f} to {max(d):+.1f}, {sum(d) / len(d):+.1f}")
        print("|", " | ".join([size(limit), *cells]), "|")


def main():
    folder, what = os.path.join(sys.argv[1], "res"), sys.argv[2] if sys.argv[2:] else ""
    if what not in ("", "reads", "summary"):
        sys.exit(__doc__)
    cases = []
    for name in sorted(n for n in os.listdir(folder) if not n.endswith(".tmp")):
        path = os.path.join(folder, name)
        cases.append((name, {True: rows(path, 2), False: rows(path, 3)}))
    summary(cases) if what == "summary" else table(cases, what == "reads")


if __name__ == "__main__":
    main()
