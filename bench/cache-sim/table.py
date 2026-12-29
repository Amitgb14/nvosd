#!/usr/bin/env python3
"""table.py DIR [reads]: a Markdown table of the results run.sh left in DIR/res.

Hits by bytes (or by reads) of the clients' reads, percent: LRU, the
difference of each other way to it in points, and the most that is possible.
"""
import os
import sys


def rows(path, column):
    got = {}
    for l in open(path):
        if not l.startswith("#"):
            f = l.split()
            got.setdefault(f[0], {})[f[1]] = float(f[column])
    return got


def main():
    folder, column = os.path.join(sys.argv[1], "res"), 2 if sys.argv[2:] == ["reads"] else 3
    print("| Case | Cache | LRU | 2Q | ARC | S3-FIFO | W-TinyLFU | Best possible |\n|---|---|---|---|---|---|---|---|")
    for name in sorted(n for n in os.listdir(folder) if not n.endswith(".tmp")):
        for limit, w in rows(os.path.join(folder, name), column).items():
            size = f"{float(limit[:-1]) / 2**30:.1f} GiB" if limit.endswith("B") else limit + " %"
            cells = [f"{w['lru']:.1f}"]
            for way in ("2q", "arc", "s3fifo", "tinylfu"):
                d = w[way] - w["lru"]
                cells.append(f"**{d:+.1f}**" if d >= 3 else f"{d:+.1f}")
            print("|", " | ".join([name, size, *cells, f"{w['best']:.1f}"]), "|")


if __name__ == "__main__":
    main()
