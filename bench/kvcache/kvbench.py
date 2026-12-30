#!/usr/bin/env python3
"""Synthetic LLM KV-cache client: chunks keyed by prefix hash, written once
and read many times, against RADOS (librados) or S3.

One phase per run, one JSON line on stdout. Standard library only, plus the
`rados` module for rados:POOL, so the same file runs in the Ceph container
for every backend (same interpreter, same harness; see run.py).

  put         every chunk written once, --clients processes
  get         every chunk read once, in random order
  getloop     random chunks (Zipf-like) for --secs
  prefix      whole prefixes of --chunks chunks, each once, one client with
              --inflight requests outstanding; latency is per prefix
  prefixloop  the same, repeatedly for --secs
  del         every chunk deleted
  churn       --count small metadata writes (no data) on 64 objects

Backends: rados:POOL | s3:HOST:PORT/BUCKET (keys from $KV_ACCESS and
$KV_SECRET) | file:DIR (for the tests).
"""
import argparse
import datetime
import hashlib
import hmac
import http.client
import json
import multiprocessing as mp
import os
import random
import resource
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

PREFIX_CHUNKS = 64  # chunks per synthetic prompt in the key chain
_BASE = random.Random(42).randbytes((4 << 20) + 4096)


def kv_bytes_per_token(layers, kv_heads, head_dim, dtype_bytes=2):
    return 2 * layers * kv_heads * head_dim * dtype_bytes


def pct(sorted_vals, p):
    """Nearest-rank percentile."""
    n = len(sorted_vals)
    return sorted_vals[min(n, max(1, -(-n * p // 100))) - 1]


def keys(tag, start, count):
    """Chunk keys: each is a hash of its prompt's chunks up to and including it."""
    out, first = [], start // PREFIX_CHUNKS * PREFIX_CHUNKS
    h = b""
    for i in range(first, start + count):
        if i % PREFIX_CHUNKS == 0:
            h = hashlib.sha256(f"{tag}/{i // PREFIX_CHUNKS}".encode()).digest()
        h = hashlib.sha256(h + i.to_bytes(8, "big")).digest()
        if i >= start:
            out.append("kv-" + h.hex()[:40])
    return out


def payload(key, size):
    h = hashlib.sha256(key.encode()).digest()
    off = h[0] * 16
    return h + _BASE[off:off + size - 32]


def check(key, size, data, full):
    if len(data) != size:
        raise RuntimeError(f"{key}: {len(data)} bytes, not {size}")
    ok = data == payload(key, size) if full else data[:32] == hashlib.sha256(key.encode()).digest()
    if not ok:
        raise RuntimeError(f"{key}: wrong contents")


# ---------------------------------------------------------------- backends

def sigv4(method, path, host, headers, payload_hash, access, secret, now, region="us-east-1"):
    """Headers of a signed S3 request (AWS Signature V4, no query string)."""
    ts, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    h = {"host": host, "x-amz-date": ts, "x-amz-content-sha256": payload_hash, **headers}
    names = ";".join(sorted(h))
    creq = "\n".join([method, path, "", *(f"{k}:{h[k]}" for k in sorted(h)), "", names, payload_hash])
    scope = f"{day}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{ts}\n{scope}\n{hashlib.sha256(creq.encode()).hexdigest()}"
    k = ("AWS4" + secret).encode()
    for part in (day, region, "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    del h["host"]
    h["Authorization"] = (f"AWS4-HMAC-SHA256 Credential={access}/{scope},"
                          f"SignedHeaders={names},Signature={sig}")
    return h


class S3:
    """Keep-alive HTTP connection per thread; payloads are not hashed."""

    def __init__(self, spec):
        self.host, self.bucket = spec.split("/", 1)
        self.access, self.secret = os.environ["KV_ACCESS"], os.environ["KV_SECRET"]
        self.tl = threading.local()

    def _req(self, method, key, body=None, size=0):
        c = getattr(self.tl, "c", None)
        if c is None:
            c = self.tl.c = http.client.HTTPConnection(self.host)
        path = f"/{self.bucket}" + (f"/{key}" if key else "")
        hdr = sigv4(method, path, self.host, {}, "UNSIGNED-PAYLOAD", self.access, self.secret,
                    datetime.datetime.now(datetime.timezone.utc))
        c.request(method, path, body=body, headers=hdr)
        r = c.getresponse()
        if method == "GET" and r.status == 200:
            if r.length != size:
                raise RuntimeError(f"GET {key}: length {r.length}")
            buf = getattr(self.tl, "buf", None)  # reused, as a pinned buffer would be
            if buf is None or len(buf) != size:
                buf = self.tl.buf = bytearray(size)
            mv, got = memoryview(buf), 0
            while got < size:
                n = r.readinto(mv[got:])
                if n <= 0:
                    raise RuntimeError(f"GET {key}: short read")
                got += n
            r.read()
            return buf
        text = r.read()
        if r.status not in (200, 204):
            raise RuntimeError(f"{method} {path}: {r.status} {text[:200]!r}")

    def open(self):
        """Connects this thread, so that no timed request pays for it."""
        self.tl.c = http.client.HTTPConnection(self.host)
        self.tl.c.connect()

    def mkbucket(self):
        self._req("PUT", "")

    def put(self, key, data):
        self._req("PUT", key, data)

    def get(self, key, size):
        return self._req("GET", key, size=size)

    def delete(self, key):
        self._req("DELETE", key)


class Rados:
    def __init__(self, pool):
        import rados
        self.cluster = rados.Rados(conffile=os.environ.get("CEPH_CONF", "/etc/ceph/ceph.conf"))
        self.cluster.connect(timeout=15)
        self.io = self.cluster.open_ioctx(pool)

    def put(self, key, data):
        self.io.write_full(key, data)

    def get(self, key, size):
        return self.io.read(key, size)

    def delete(self, key):
        self.io.remove_object(key)

    def churn(self, n):
        sem = threading.Semaphore(128)
        names = [f"churn-{i}" for i in range(64)]
        for o in names:
            self.io.write_full(o, b"x")
        for i in range(n):
            sem.acquire()
            self.io.aio_setxattr(names[i % 64], "n", str(i).encode(), lambda _c: sem.release())
        self.io.aio_flush()
        for o in names:
            self.io.remove_object(o)


class File:
    def __init__(self, d):
        self.d = d

    def put(self, key, data):
        with open(os.path.join(self.d, key), "wb") as f:
            f.write(data)

    def get(self, key, size):
        with open(os.path.join(self.d, key), "rb") as f:
            return f.read()

    def delete(self, key):
        os.unlink(os.path.join(self.d, key))


def connect(spec):
    kind, rest = spec.split(":", 1)
    return {"rados": Rados, "s3": S3, "file": File}[kind](rest)


# ----------------------------------------------------------------- phases

def op(be, phase, key, size, full=False):
    """One request; returns its start and end. Making and checking data is not timed."""
    if phase == "put":
        data = payload(key, size)
        t0 = time.perf_counter()
        be.put(key, data)
        return t0, time.perf_counter()
    t0 = time.perf_counter()
    if phase == "del":
        be.delete(key)
        return t0, time.perf_counter()
    data = be.get(key, size)
    t1 = time.perf_counter()
    check(key, size, data, full)
    return t0, t1


def zipf_order(rng, n):
    """Endless chunk indexes; popularity ~ 1/rank."""
    weights = [1 / (i + 1) for i in range(n)]
    while True:
        yield from rng.choices(range(n), weights, k=4096)


def worker(a, idx, barrier, conn):
    try:
        be = connect(a.backend)
        ks = keys(a.tag, a.start, a.count)
        rng = random.Random(1000 * a.seed + idx)
        lat = []
        if a.phase.startswith("prefix"):
            groups = [ks[i:i + a.chunks] for i in range(0, len(ks) - a.chunks + 1, a.chunks)]
            with ThreadPoolExecutor(a.inflight) as ex:
                # open every thread's connection before timing
                ready = threading.Barrier(a.inflight)

                def warm(_):
                    ready.wait()
                    if isinstance(be, S3):
                        be.open()
                list(ex.map(warm, range(a.inflight)))
                barrier.wait()
                deadline = time.perf_counter() + a.secs
                i = 0
                while i < len(groups) or (a.phase == "prefixloop" and time.perf_counter() < deadline):
                    g = groups[i % len(groups)]
                    t0 = time.perf_counter()
                    done = list(ex.map(lambda k: op(be, "get", k, a.size), g))
                    lat.append((t0, max(d[1] for d in done)))
                    i += 1
        else:
            if isinstance(be, S3):
                be.open()
            if a.phase == "getloop":
                order = zipf_order(rng, len(ks))
                random.Random(a.seed).shuffle(ks)
            else:
                random.Random(a.seed).shuffle(ks)
                ks = ks[idx::a.clients]
            barrier.wait()
            if a.phase == "getloop":
                deadline = time.perf_counter() + a.secs
                for i in order:
                    lat.append(op(be, "get", ks[i], a.size))
                    if lat[-1][1] >= deadline:
                        break
            else:
                for k in ks:
                    lat.append(op(be, a.phase, k, a.size, a.verify))
        ru = resource.getrusage(resource.RUSAGE_SELF)
        conn.send((lat, ru.ru_utime + ru.ru_stime, None))
    except Exception as e:  # reported by the parent
        barrier.abort()
        conn.send(([], 0, f"{type(e).__name__}: {e}"))


def run(a):
    ctx = mp.get_context("fork")
    barrier = ctx.Barrier(a.clients)
    procs = []
    for i in range(a.clients):
        rx, tx = ctx.Pipe(False)
        p = ctx.Process(target=worker, args=(a, i, barrier, tx))
        p.start()
        tx.close()
        procs.append((p, rx))
    spans, cpu, errs = [], 0.0, []
    for p, rx in procs:
        lat, c, err = rx.recv()
        p.join()
        spans += lat
        cpu += c
        if err:
            errs.append(err)
    if errs:  # a broken barrier in the others only echoes the first error
        raise RuntimeError(next((e for e in errs if "BrokenBarrier" not in e), errs[0]))
    wall = max(e for _, e in spans) - min(s for s, _ in spans)
    ms = sorted((e - s) * 1e3 for s, e in spans)
    per_op = a.size * (a.chunks if a.phase.startswith("prefix") else 1)
    total = 0 if a.phase == "del" else per_op * len(ms)
    r = {"phase": a.phase, "backend": a.backend, "size": a.size, "clients": a.clients,
         "ops": len(ms), "bytes": total, "errors": 0, "wall_s": round(wall, 4),
         "gbps": round(total / wall / 1e9, 4), "ops_s": round(len(ms) / wall, 1),
         "p50_ms": round(pct(ms, 50), 3), "p99_ms": round(pct(ms, 99), 3),
         "max_ms": round(ms[-1], 3), "client_cpu_s": round(cpu, 3),
         "lat_ms": [round(x, 3) for x in ms] if a.samples else None}
    if a.phase.startswith("prefix"):
        r.update(chunks=a.chunks, inflight=a.inflight)
    return r


def main(argv=None, out=sys.stdout):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("phase", choices=["put", "get", "getloop", "prefix", "prefixloop", "del",
                                      "churn", "mkbucket"])
    ap.add_argument("--backend", required=True)
    ap.add_argument("--size", type=int, default=1 << 20)
    ap.add_argument("--count", type=int, default=64)
    ap.add_argument("--start", type=int, default=0, help="first chunk of the dataset to use")
    ap.add_argument("--tag", default="t", help="dataset name; part of every key")
    ap.add_argument("--clients", type=int, default=1)
    ap.add_argument("--chunks", type=int, default=16)
    ap.add_argument("--inflight", type=int, default=16)
    ap.add_argument("--secs", type=float, default=5)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--verify", action="store_true", help="compare every byte (always: size and key)")
    ap.add_argument("--samples", action="store_true", help="include every latency")
    a = ap.parse_args(argv)
    if a.size - 32 > 4 << 20:
        ap.error("chunks are at most 4 MiB")
    if a.phase in ("churn", "mkbucket"):
        be = connect(a.backend)
        be.churn(a.count) if a.phase == "churn" else be.mkbucket()
        r = {"phase": a.phase, "ops": a.count}
    else:
        r = run(a)
    if out:
        print(json.dumps(r), file=out, flush=True)
    return r


if __name__ == "__main__":
    main()
