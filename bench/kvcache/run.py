#!/usr/bin/env python3
"""Runs the KV-cache workload (kvbench.py) against every backend.

  run.py pools                 create the kv* pools (nv and bs CRUSH rules)
  run.py rmpools               delete them
  run.py round N [BACKEND...]  one round; appends JSON lines to --out
  run.py report                Markdown tables of all rounds in --out

The client runs in the nvosd-mon container for every backend, MinIO included
(same Python, host network). Per phase the driver also records what the
storage servers did: CPU seconds and bytes read from and written to disk
(/proc/PID), which tells reads from disk from reads from a server's cache.

A round, per backend and chunk size (data deleted in between):
  put1/get1     64-128 chunks, 1 client: written, then each read once
  put8          512 MiB written by 8 clients
  get8          half of it, each chunk read once (first read)
  prefix64/16   the rest, as whole prefixes of 64 and 16 chunks
  loop1/8/16    random repeated reads (1/rank popularity) of the 512 MiB
  ploop16/64    repeated prefix loads
and at 1 MiB a 512-chunk prefix, once (prefix512).
"""
import argparse
import collections
import json
import lzma
import os
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# The checkout whose build/ has the test cluster: this one, unless told otherwise.
CLUSTER = os.environ.get("NVOSD_ROOT") or os.path.dirname(os.path.dirname(HERE))
KV_DIR = os.environ.get("KV_DIR", os.path.expanduser("~/.cache/nvosd-kvbench"))
PORT = int(os.environ.get("CONCH_PORT", "41000"))
KIB, MIB, GIB = 1 << 10, 1 << 20, 1 << 30
S3 = f"s3:127.0.0.1:{PORT}/kvcache"
# name: (client spec, what serves it). MinIO runs without flushes, as the OSDs
# do; the -sync ones are the stock server, measured for puts only.
BACKENDS = {
    "nvosd-3": ("rados:kvnv3", "nvosd"), "bluestore-3": ("rados:kvbs3", "bluestore"),
    "minio-ec": (S3, "ec"),
    "nvosd-1": ("rados:kvnv1", "nvosd"), "bluestore-1": ("rados:kvbs1", "bluestore"),
    "minio-1": (S3, "1"),
    "minio-ec-sync": (S3, "ec sync"), "minio-1-sync": (S3, "1 sync"),
}
SIZES = [256 * KIB, MIB, 2 * MIB]
DATASET = 512 * MIB


def sh(*cmd, **kw):
    return subprocess.run(cmd, check=True, text=True, capture_output=True, **kw).stdout


def ceph(*args):
    return sh("podman", "exec", "nvosd-mon", "ceph", "--connect-timeout", "15", *args)


def pools():
    for name, rule, size in (("kvnv3", "nv", 3), ("kvbs3", "bs", 3), ("kvnv1", "nv", 1), ("kvbs1", "bs", 1)):
        ceph("osd", "pool", "create", name, "32", "32", "replicated", rule,
             "--size", str(size), "--autoscale-mode", "off")
        if size == 1:
            ceph("osd", "pool", "set", name, "size", "1", "--yes-i-really-mean-it")
        ceph("osd", "pool", "set", name, "min_size", "2" if size == 3 else "1")
        ceph("osd", "pool", "application", "enable", name, "rados")


def rmpools():
    for name in ("kvnv3", "kvbs3", "kvnv1", "kvbs1"):
        ceph("osd", "pool", "rm", name, name, "--yes-i-really-really-mean-it")


def server_pids(kind):
    if kind == "nvosd":
        return [int(open(f"{CLUSTER}/build/osd{i}.pid").read()) for i in (0, 2, 3)]
    if kind == "bluestore":
        return [int(p) for i in (1, 4, 5) for p in sh("pgrep", "-f", f"^ceph-osd -f -i {i} ").split()]
    return [int(open(f"{KV_DIR}/minio.pid").read())]


def counters(pids):
    c = collections.Counter()
    for p in pids:
        f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()
        c["cpu"] += (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
        for line in open(f"/proc/{p}/io"):
            k, v = line.split(":")
            if k in ("read_bytes", "write_bytes"):
                c[k] += int(v)
    return c


def busy_cpus(secs=1.0):
    """CPUs' worth of other work on the host right now."""
    def snap():
        v = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
        return sum(v), v[3] + v[4]
    t0, i0 = snap()
    time.sleep(secs)
    t1, i1 = snap()
    return (1 - (i1 - i0) / (t1 - t0)) * os.cpu_count()


def osd_avail(cls):
    nodes = json.loads(ceph("osd", "df", "-f", "json"))["nodes"]
    return min(n["kb_avail"] * KIB for n in nodes if n["device_class"] == cls)


def osd_state():
    d = json.loads(ceph("osd", "dump", "-f", "json"))
    return [(o["osd"], o["up"], o["up_from"]) for o in d["osds"]]


def drop_page_cache():
    """Drops MinIO's chunks from the page cache, so that first reads come from
    disk. (BlueStore and nvosd write with O_DIRECT and do not keep what they
    write: their first reads do so anyway.)"""
    for d, _, files in os.walk(KV_DIR):
        for f in files:
            if f.startswith("part."):
                fd = os.open(os.path.join(d, f), os.O_RDONLY)
                os.fsync(fd)
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                os.close(fd)


class Round:
    def __init__(self, name, rnd, out):
        self.name, self.rnd, self.out = name, rnd, out
        self.spec, self.kind = BACKENDS[name]
        self.is_rados = self.spec.startswith("rados:")
        self.env = dict(os.environ)
        if not self.is_rados:
            sh(f"{HERE}/minio.sh", "start", *self.kind.split())
            for line in open(f"{KV_DIR}/keys"):
                self.env.update(kv.split("=", 1) for kv in line.split()[1:])
            if not os.path.isdir(f"{KV_DIR}/{'ec1' if self.kind.startswith('ec') else 'single'}/kvcache"):
                self.client("mkbucket")
        self.pids = server_pids(self.kind)

    def client(self, phase, **kw):
        args = [x for k, v in kw.items() for x in ((f"--{k}", str(v)) if v is not True else (f"--{k}",))]
        r = subprocess.run(["podman", "exec", "-i", "-e", "KV_ACCESS", "-e", "KV_SECRET", "nvosd-mon",
                            "python3", "-", phase, "--backend", self.spec, *args],
                           stdin=open(f"{HERE}/kvbench.py"), env=self.env, text=True, capture_output=True)
        if r.returncode:
            raise SystemExit(f"{self.name} {phase} {kw}: {r.stderr[-1500:]}")
        return json.loads(r.stdout)

    def phase(self, label, phase, **kw):
        c0 = counters(self.pids)
        r = self.client(phase, samples=True, **kw)
        c1 = counters(self.pids)
        r.update(label=label, name=self.name, round=self.rnd, server_cpu_s=round(c1["cpu"] - c0["cpu"], 2),
                 disk_read=c1["read_bytes"] - c0["read_bytes"], disk_write=c1["write_bytes"] - c0["write_bytes"])
        self.out.write(json.dumps(r) + "\n")
        self.out.flush()
        print(f"{self.name:12} {r['size'] >> 10:5}K {label:10} {r['gbps']:7.2f} GB/s  p50 {r['p50_ms']:8.2f}  "
              f"p99 {r['p99_ms']:8.2f} ms  disk r/w {r['disk_read'] / MIB:6.0f}/{r['disk_write'] / MIB:6.0f} MiB  "
              f"cpu s/c {r['server_cpu_s']:.2f}/{r['client_cpu_s']:.2f}", flush=True)

    def space(self, need):
        """Waits until every OSD keeps at least 12% free after `need` bytes."""
        if not self.is_rados:
            return
        floor = (780 if self.kind == "nvosd" else 480) * MIB
        for i in range(12):
            avail = osd_avail(self.kind)
            if avail - need >= floor:
                return
            if self.kind == "nvosd" and i % 6 == 5:
                # Deleted chunks become free space at a store checkpoint.
                # Before nvosd 27030b6 only log use started one, and data this
                # large uses little log. If waiting does not help, fill the
                # log with small metadata writes.
                t0 = time.time()
                self.client("churn", count=450000)
                print(f"{self.name}: {avail >> 20} MiB free; log filled in {time.time() - t0:.0f} s", flush=True)
            time.sleep(6)
        raise SystemExit(f"{self.name}: only {avail >> 20} MiB free on an OSD; stopping")

    def drop_cache(self):
        if not self.is_rados:
            drop_page_cache()

    def run_puts(self, sizes):
        for size in sizes:
            a = dict(size=size, seed=self.rnd, tag=f"r{self.rnd}-{size}-{int(time.time())}s", count=128)
            for label, clients, tag in (("put1", 1, "a"), ("put8", 8, "b")):
                k = dict(a, clients=clients, tag=a["tag"] + tag)
                self.phase(label, "put", **k)
                self.client("del", **k)

    def run(self, sizes):
        for size in sizes:
            n, tag = DATASET // size, f"r{self.rnd}-{size}-{int(time.time())}"
            n1 = 64 if size == 2 * MIB else 128
            base = dict(size=size, seed=self.rnd)
            self.space(n1 * size)
            a = dict(base, tag=tag + "a", count=n1, clients=1)
            self.phase("put1", "put", **a)
            self.drop_cache()
            self.phase("get1", "get", **a)
            self.client("del", **a)
            self.space(DATASET)
            b = dict(base, tag=tag + "b")
            self.phase("put8", "put", **b, count=n, clients=8)
            self.drop_cache()
            self.phase("get8", "get", **b, count=n // 2, clients=8)
            self.phase("prefix64", "prefix", **b, start=n // 2, count=n // 4, chunks=64)
            self.phase("prefix16", "prefix", **b, start=n * 3 // 4, count=n // 4, chunks=16)
            self.phase("loop8", "getloop", **b, count=n, clients=8, secs=3)
            self.phase("loop1", "getloop", **b, count=n, clients=1, secs=2)
            self.phase("loop16", "getloop", **b, count=n, clients=16, secs=2)
            self.phase("ploop64", "prefixloop", **b, count=n, chunks=64, secs=1.5)
            self.phase("ploop16", "prefixloop", **b, count=n, chunks=16, secs=1.5)
            self.client("del", **b, count=n, clients=8)
            if size == MIB:
                self.space(DATASET)
                c = dict(base, tag=tag + "c", count=n)
                self.client("put", **c, clients=8)
                self.drop_cache()
                self.phase("prefix512", "prefix", **c, chunks=512)
                self.client("del", **c, clients=8)

    def close(self):
        if not self.is_rados:
            sh(f"{HERE}/minio.sh", "stop")


def do_round(rnd, names, sizes, path):
    names = names or list(BACKENDS)
    names = names[rnd % len(names):] + names[:rnd % len(names)]  # a different order each round
    before = osd_state()
    with open(path, "a") as out:
        for name in names:
            for _ in range(60):  # let the last backend's work die down
                other = busy_cpus()
                if other < 0.8:
                    break
            else:
                raise SystemExit(f"the host stays busy ({other:.1f} CPUs); not measuring")
            r = Round(name, rnd, out)
            try:
                (r.run_puts if name.endswith("-sync") else r.run)(sizes)
            finally:
                r.close()
    if osd_state() != before:
        raise SystemExit("an OSD restarted during this round: discard it")
    print(f"round {rnd} done; no OSD restarted")


# ----------------------------------------------------------------- report

def pct(v, p):
    return v[min(len(v), max(1, -(-len(v) * p // 100))) - 1]


def report(path):
    runs = collections.defaultdict(list)
    for line in (lzma.open if path.endswith(".xz") else open)(path, "rt"):
        r = json.loads(line)
        runs[r["size"], r["label"], r["name"]].append(r)

    def cell(size, label, name):
        rs = runs.get((size, label, name))
        if not rs:
            return None
        lat = sorted(x for r in rs for x in r["lat_ms"])
        return dict(lat=lat, p50=pct(lat, 50), p99=pct(lat, 99), rounds=len(rs),
                    gbps=statistics.median(r["gbps"] for r in rs),
                    lo=min(r["gbps"] for r in rs), hi=max(r["gbps"] for r in rs),
                    ops=statistics.median(r["ops_s"] for r in rs),
                    disk=sum(r["disk_read"] for r in rs) / max(1, sum(r["bytes"] for r in rs)),
                    wamp=sum(r["disk_write"] for r in rs) / max(1, sum(r["bytes"] for r in rs)),
                    scpu=sum(r["server_cpu_s"] for r in rs) / (sum(r["bytes"] for r in rs) / 1e9),
                    ccpu=sum(r["client_cpu_s"] for r in rs) / (sum(r["bytes"] for r in rs) / 1e9))

    def sz(s):
        return f"{s >> 10} KiB" if s < MIB else f"{s >> 20} MiB"

    def table(title, labels, per_op):
        print(f"\n{title}\n")
        print("| Chunk | Backend | " + " | ".join(h for _, h in labels) + " |")
        print("|---|---|" + "---|" * len(labels))
        for size in SIZES:
            for name in BACKENDS:
                cs = [cell(size, lab, name) for lab, _ in labels]
                if any(cs):
                    print(f"| {sz(size)} | {name} | " + " | ".join(per_op(c) if c else "" for c in cs) + " |")

    def lat(c):
        return f"{c['p50']:.2f} / {c['p99']:.2f}"

    def thr(c):
        return f"{c['gbps']:.2f} ({c['lo']:.2f}-{c['hi']:.2f}), {c['ops']:.0f}"

    table("Latency, ms, p50 / p99", [("put1", "put, 1 client"), ("put8", "put, 8"), ("get1", "first get, 1"),
          ("get8", "first get, 8"), ("loop1", "repeat get, 1"), ("loop8", "repeat get, 8"),
          ("loop16", "repeat get, 16")], lat)
    table("Throughput, GB/s median (min-max of rounds), ops/s", [("put1", "put, 1 client"), ("put8", "put, 8"),
          ("get1", "first get, 1"), ("get8", "first get, 8"), ("loop8", "repeat get, 8"),
          ("loop16", "repeat get, 16")], thr)
    table("Prefix load, ms, median / worst (samples)", [("prefix16", "16 chunks, first"), ("prefix64", "64 chunks, first"),
          ("prefix512", "512 chunks, first"), ("ploop16", "16, repeat"), ("ploop64", "64, repeat")],
          lambda c: f"{c['p50']:.1f} / {c['lat'][-1]:.1f} ({len(c['lat'])})")
    table("Bytes from disk per byte served (gets) or written per byte put", [("put8", "put, 8"), ("get8", "first get, 8"),
          ("prefix64", "64-chunk prefix, first"), ("loop8", "repeat get, 8")],
          lambda c: f"{c['wamp'] if c is not None and c['disk'] < 0.02 and c['wamp'] > .5 else c['disk']:.2f}")
    table("CPU seconds per GB, servers + client", [("put8", "put, 8"), ("get8", "first get, 8"),
          ("loop8", "repeat get, 8")], lambda c: f"{c['scpu']:.2f} + {c['ccpu']:.2f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["pools", "rmpools", "round", "report"])
    ap.add_argument("args", nargs="*")
    ap.add_argument("--out", default=f"{HERE}/results/storage.jsonl",
                    help="results file (report also reads .xz)")
    ap.add_argument("--sizes", type=lambda s: [int(x) * KIB for x in s.split(",")], default=SIZES)
    a = ap.parse_args()
    if a.cmd == "pools":
        pools()
    elif a.cmd == "rmpools":
        rmpools()
    elif a.cmd == "report":
        report(a.out)
    else:
        os.makedirs(os.path.dirname(a.out), exist_ok=True)
        do_round(int(a.args[0]), a.args[1:], a.sizes, a.out)


if __name__ == "__main__":
    sys.exit(main())
