#!/usr/bin/env python3
"""Time to first token of vLLM with KV served by LMCache from each backend.

  ttft.py [BACKEND...] [--out FILE]     measure (needs run.py's pools)
  ttft.py report [--out FILE]           Markdown table

Per backend: an LMCache server with that backend as its only L2 and a vLLM
server (both on loopback, stopped at the end). Prompts are random tokens,
sent as token ids, one at a time, one output token. LMCache's own RAM is
bypassed (skip_l1 policies), vLLM's prefix cache is off, so every hit loads
its whole prefix from the backend:
  miss    first time a prompt is seen: full prefill (and the KV is stored)
  hit     the same prompt again, once it is stored; --repeat times
With --conc N, N different prompts of --tokens each go out at once, as N
misses and then N hits at a time (each request timed on its own).
`ram` keeps the KV in LMCache's RAM instead (the best a backend could do);
`none` is vLLM alone. NAME+split (RADOS only) stores LMCache's chunks (9 MiB
for this model) as 1 MiB objects instead of one object each.
"""
import argparse
import collections
import http.client
import json
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time

import kvbench  # the storage benchmark's client: S3
import run  # the storage benchmark's driver: backends, pools, MinIO

HERE = os.path.dirname(os.path.abspath(__file__))
KV_DIR = run.KV_DIR
VENV = f"{KV_DIR}/venv"
MODEL = os.environ.get("KV_MODEL", "Qwen/Qwen2.5-3B-Instruct")
P_LMC, P_LMC_HTTP, P_VLLM = run.PORT + 2, run.PORT + 3, run.PORT + 4
LENGTHS = (4096, 16384)
ENV = dict(os.environ, LMCACHE_TRACK_USAGE="false", DO_NOT_TRACK="1", VLLM_NO_USAGE_STATS="1",
           HF_HUB_OFFLINE="1", HF_HUB_DISABLE_TELEMETRY="1", PYTHONHASHSEED="0",
           PYTHONPATH=HERE, LD_LIBRARY_PATH=f"{KV_DIR}/cephlib")
ETC = f"{run.CLUSTER}/build/cluster/etc"


# A backend is a name of run.BACKENDS, or LABEL=rados:POOL for a pool of the
# cluster of $KV_CEPH_CONF (with $KV_CEPH_KEYRING; $KV_RADOS is its rados
# command), such as one made by nvosd's scripts/nvstore-cluster.sh. "+split"
# after either stores 1 MiB objects.
def conf():
    return (os.environ.get("KV_CEPH_CONF", f"{ETC}/ceph.conf"),
            os.environ.get("KV_CEPH_KEYRING", f"{ETC}/ceph.client.admin.keyring"))


def label(name):
    if "=" not in name:
        return name
    return name.split("=", 1)[0] + ("+split" if name.endswith("+split") else "")


def adapter(name):
    if name.startswith("fs:"):
        return {"type": "fs", "base_path": name[3:]}
    part = name.endswith("+split")
    base = name.removesuffix("+split")
    spec = base.split("=", 1)[1] if "=" in base else run.BACKENDS[base][0]
    if spec.startswith("rados:"):
        c, k = conf()
        return {"type": "plugin", "module_path": "rados_l2", "class_name": "RadosL2Adapter",
                "adapter_params": {"pool": spec[6:], "part_bytes": run.MIB if part else 0,
                                   "conf": c, "keyring": k}}
    keys = dict(kv.split("=", 1) for kv in open(f"{KV_DIR}/keys").read().split()[1:])
    return {"type": "s3", "s3_endpoint": f"kvcache.localhost:{run.PORT}", "s3_region": "us-east-1",
            "disable_tls": True, "s3_prefer_http2": False,
            "aws_access_key_id": keys["KV_ACCESS"], "aws_secret_access_key": keys["KV_SECRET"]}


def start(args, log):
    return subprocess.Popen(args, env=ENV, stdout=open(log, "w"), stderr=subprocess.STDOUT,
                            cwd=KV_DIR, start_new_session=True)


def stop(p):
    if p and p.poll() is None:
        os.killpg(p.pid, signal.SIGTERM)  # its own session: only what it started
        try:
            p.wait(30)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()


def wait_http(port, path, p, log, secs=300):
    for _ in range(secs * 2):
        if p.poll() is not None:
            break
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c.request("GET", path)
            if c.getresponse().status == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"no answer on port {port}; see {log}")


def ask(tokens):
    """Seconds to the first token, the prompt tokens served from cache, the text."""
    body = json.dumps({"model": MODEL, "prompt": tokens, "max_tokens": 1, "temperature": 0,
                       "stream": True, "stream_options": {"include_usage": True}})
    c = http.client.HTTPConnection("127.0.0.1", P_VLLM, timeout=120)
    c.connect()
    t0 = time.perf_counter()
    c.request("POST", "/v1/completions", body, {"Content-Type": "application/json"})
    r = c.getresponse()
    first, cached, text = None, 0, ""
    for line in r:
        if not line.startswith(b"data: {"):
            continue
        d = json.loads(line[6:])
        if d.get("choices") and first is None:
            first = time.perf_counter() - t0
            text = d["choices"][0]["text"]
        if d.get("usage"):
            cached = (d["usage"].get("prompt_tokens_details") or {}).get("cached_tokens") or 0
    if first is None:
        raise SystemExit(f"vLLM: HTTP {r.status}, no token")
    return first, cached, text


def ask_all(prompts, ask=ask):
    """ask() for every prompt at once, on its own thread; results in order."""
    res = [None] * len(prompts)

    def one(i):
        try:
            res[i] = ask(prompts[i])
        except BaseException as e:  # SystemExit too: report it in the caller
            res[i] = e

    ts = [threading.Thread(target=one, args=(i,)) for i in range(len(prompts))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    for r in res:
        if isinstance(r, BaseException):
            raise r
    return res


def make_room(name):
    """Empties the kv pools (RADOS: space is tight) before a prompt."""
    base = name.removesuffix("+split")
    if "=" in base:  # a pool of another cluster: empty it, and let its space come back
        run.sh(os.environ.get("KV_RADOS", "rados"), "-c", conf()[0], "purge", base.split("=", 1)[1][6:],
               "--yes-i-really-really-mean-it")
        time.sleep(3)
        return
    spec, kind = run.BACKENDS.get(base, ("", ""))
    if not spec.startswith("rados:"):
        return
    for s, _ in run.BACKENDS.values():  # the pools share the OSDs
        if s.startswith("rados:"):
            run.sh("podman", "exec", "nvosd-mon", "rados", "purge", s[6:], "--yes-i-really-really-mean-it")
    for _ in range(20):
        time.sleep(3)
        if run.osd_avail(kind) > 1000 * run.MIB:
            return
    raise SystemExit(f"{name}: no space for the next prompt")


def fresh_minio(kind):
    """Starts MinIO on empty drives with an empty bucket: chunks of an earlier
    run with the same seed would turn its misses into hits."""
    for d in ("single", "ec1", "ec2", "ec3", "ec4"):
        shutil.rmtree(f"{KV_DIR}/{d}", ignore_errors=True)
    run.sh(f"{HERE}/minio.sh", "start", *kind.split())
    keys = dict(kv.split("=", 1) for kv in open(f"{KV_DIR}/keys").read().split()[1:])
    os.environ.update(KV_ACCESS=keys["KV_ACCESS"], KV_SECRET=keys["KV_SECRET"])
    kvbench.S3(run.S3.removeprefix("s3:")).mkbucket()


def measure(name, a, out):
    lmc = vllm = None
    minio = name in run.BACKENDS and run.BACKENDS[name][0].startswith("s3:")
    try:
        if minio:
            fresh_minio(run.BACKENDS[name][1])
        extra = []
        if name != "none":
            cmd = [f"{VENV}/bin/lmcache", "server", "--host", "127.0.0.1", "--port", str(P_LMC),
                   "--http-host", "127.0.0.1", "--http-port", str(P_LMC_HTTP), "--disable-metrics",
                   "--chunk-size", "256", "--l1-size-gb", "6", "--no-l1-use-lazy",
                   "--max-workers", "4", "--eviction-policy", "LRU"]
            if name != "ram":
                cmd += ["--l2-adapter", json.dumps(adapter(name)),
                        "--l2-store-policy", "skip_l1", "--l2-prefetch-policy", "skip_l1"]
            lmc = start(cmd, f"{KV_DIR}/lmcache-{label(name).split(':')[0]}.log")
            wait_http(P_LMC_HTTP, "/healthcheck", lmc, f"{KV_DIR}/lmcache-{label(name).split(':')[0]}.log")
            extra = ["--kv-transfer-config", json.dumps(
                {"kv_connector": "LMCacheMPConnector", "kv_role": "kv_both",
                 "kv_connector_module_path": "lmcache.integration.vllm.lmcache_mp_connector",
                 "kv_connector_extra_config": {"lmcache.mp.host": "127.0.0.1", "lmcache.mp.port": P_LMC}})]
        vllm = start([f"{VENV}/bin/vllm", "serve", MODEL, "--host", "127.0.0.1", "--port", str(P_VLLM),
                      "--max-model-len", "20000", "--gpu-memory-utilization", "0.85",
                      "--no-enable-prefix-caching", "--enable-prompt-tokens-details",
                      "--max-num-seqs", "8", *extra], f"{KV_DIR}/vllm.log")
        wait_http(P_VLLM, "/health", vllm, f"{KV_DIR}/vllm.log")
        rng = random.Random(a.seed)
        for n in (512, 512, 2048):  # warm up, not counted
            ask([rng.randrange(1000, 100000) for _ in range(n)])
        if a.conc:
            ask_all([[rng.randrange(1000, 100000) for _ in range(2048)] for _ in range(a.conc)])
            return at_once(name, a, rng, minio, out)
        for n in LENGTHS:
            for p in range(a.prompts if n == LENGTHS[0] else max(1, a.prompts - 1)):
                tokens = [rng.randrange(1000, 100000) for _ in range(n)]
                make_room(name)
                miss, c0, text = ask(tokens)
                hits = []
                for _ in range(5 if name != "none" else 0):
                    time.sleep(3)  # the KV is stored after the answer
                    if minio:
                        run.drop_page_cache()
                    h = ask(tokens)
                    if h[1] >= n - 512:
                        hits = [h] + [ask(tokens) for _ in range(a.repeat - 1)]
                        break
                r = dict(name=label(name), tokens=n, prompt=p, seed=a.seed, miss_ms=round(miss * 1e3, 1), miss_cached=c0,
                         hit_ms=[round(h[0] * 1e3, 1) for h in hits], hit_cached=[h[1] for h in hits],
                         same_token=all(h[2] == text for h in hits))
                print(json.dumps(r), flush=True)
                if out:
                    out.write(json.dumps(r) + "\n")
                    out.flush()
    finally:
        stop(vllm)
        stop(lmc)
        if minio:
            run.sh(f"{HERE}/minio.sh", "stop")


def at_once(name, a, rng, minio, out):
    """--conc prompts of --tokens at a time: misses together, then hits together."""
    n = a.tokens
    for p in range(a.prompts):
        prompts = [[rng.randrange(1000, 100000) for _ in range(n)] for _ in range(a.conc)]
        make_room(name)
        t0 = time.perf_counter()
        miss = ask_all(prompts)
        miss_wall = time.perf_counter() - t0
        hits, walls = [], []
        for _ in range(5 if name != "none" else 0):
            time.sleep(3)  # the KV is stored after the answers
            if minio:
                run.drop_page_cache()
            t0 = time.perf_counter()
            h = ask_all(prompts)
            if all(x[1] >= n - 512 for x in h):
                hits, walls = [h], [time.perf_counter() - t0]
                for _ in range(a.repeat - 1):
                    t0 = time.perf_counter()
                    hits.append(ask_all(prompts))
                    walls.append(time.perf_counter() - t0)
                break
        flat = [x for b in hits for x in b]
        r = dict(name=label(name), tokens=n, conc=a.conc, prompt=p, seed=a.seed,
                 miss_ms=[round(x[0] * 1e3, 1) for x in miss], miss_cached=[x[1] for x in miss],
                 miss_wall_ms=round(miss_wall * 1e3, 1),
                 hit_ms=[round(x[0] * 1e3, 1) for x in flat], hit_cached=[x[1] for x in flat],
                 hit_wall_ms=[round(w * 1e3, 1) for w in walls],
                 same_token=all(b[i][2] == miss[i][2] for b in hits for i in range(a.conc)))
        print(json.dumps(r), flush=True)
        if out:
            out.write(json.dumps(r) + "\n")
            out.flush()


def report(path):
    rows = collections.defaultdict(lambda: ([], [], []))
    for line in open(path):
        r = json.loads(line)
        c = r.get("conc", 1)  # rows from before --conc are one at a time
        miss, first, rest = rows[r["tokens"], c, r["name"]]
        miss += r["miss_ms"] if isinstance(r["miss_ms"], list) else [r["miss_ms"]]
        first += r["hit_ms"][:c]
        rest += r["hit_ms"][c:]
    print("| Prompt | At once | Backend | Miss (prefill) | First hit | Repeat hits | Samples |\n"
          "|---|---|---|---|---|---|---|")
    for (n, c, name), v in sorted(rows.items(), key=lambda x: x[0][:2]):
        med = [f"{statistics.median(x):.0f}" if x else "" for x in v]
        print(f"| {n} | {c} | {name} | {' | '.join(med)} | {' / '.join(str(len(x)) for x in v)} |")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("names", nargs="+")
    ap.add_argument("--prompts", type=int, default=3, help="4k prompts; one fewer 16k ones (with --conc: rounds)")
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--conc", type=int, default=0, help="prompts sent at once (0: the one-at-a-time run)")
    ap.add_argument("--tokens", type=int, default=4096, help="prompt length with --conc")
    ap.add_argument("--out")
    a = ap.parse_args()
    if a.names == ["report"]:
        return report(a.out or f"{HERE}/results/ttft.jsonl")
    with open(a.out or os.devnull, "a") as out:
        for name in a.names:
            measure(name, a, out)


if __name__ == "__main__":
    sys.exit(main())
