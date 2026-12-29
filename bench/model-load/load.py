#!/usr/bin/env python3
"""Loads an LLM's safetensors once, the way vLLM does, and prints what it took as a line of JSON.

  load.py LOADER THREADS DEVICE FILE...

LOADER  vllm   vLLM's normal loader: safetensors through mmap, one tensor after the other
        vllm-prefetch, vllm-eager   the same with --safetensors-load-strategy prefetch or eager
        runai  Run:ai Model Streamer, THREADS reads at once (FILE may be s3://bucket/key)
        fast   fastsafetensors, THREADS reads at once
        read   no loader: THREADS threads read 8 MiB each into memory (what the path itself gives)
DEVICE  cuda:0 or cpu. The time ends when all tensors are there.
Every file must be out of the page cache before (run.sh does that).
WATCH="osd:PID rgw:PID ..." in the environment: the CPU seconds these take meanwhile are printed too,
and DISK=nvme0n1 what was read from that drive (all of it, by whatever program).
"""
import json, os, resource, sys, time

loader, threads, device, files = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4:]
os.environ["RUNAI_STREAMER_CONCURRENCY"] = str(threads)
os.environ.setdefault("RUNAI_STREAMER_LOG_LEVEL", "ERROR")


def tensors():
    if loader.startswith("vllm"):
        from vllm.model_executor.model_loader.weight_utils import safetensors_weights_iterator
        yield from safetensors_weights_iterator(files, False, loader[5:] or None)
    elif loader == "runai":
        from vllm.model_executor.model_loader.weight_utils import runai_safetensors_weights_iterator
        yield from runai_safetensors_weights_iterator(files, False)
    elif loader == "fast":
        from fastsafetensors import SafeTensorsFileLoader, SingleGroup
        f = SafeTensorsFileLoader(SingleGroup(), device, nogds=True, max_threads=threads)
        f.add_filenames({0: files})
        b = f.copy_files_to_device()
        for k in list(b.key_to_rank_lidx):
            yield k, b.get_tensor(k)
        b.close()
        f.close()


def read():
    import concurrent.futures as cf, mmap, threading
    part, local = 8 << 20, threading.local()
    def one(job):
        path, off = job
        if not hasattr(local, "fds"):
            local.fds, local.buf = {}, mmap.mmap(-1, part)
        if path not in local.fds:
            local.fds[path] = os.open(path, os.O_RDONLY)
        return os.preadv(local.fds[path], [local.buf], off)
    jobs = [(f, o) for f in files for o in range(0, os.path.getsize(f), part)]
    with cf.ThreadPoolExecutor(threads) as pool:
        return sum(pool.map(one, jobs))


def watched():
    out = {}
    for w in os.environ.get("WATCH", "").split():
        name, pid = w.split(":")
        f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        out[name + "_cpu_s"] = (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
    if d := os.environ.get("DISK"):
        out["disk_MB"] = int(open(f"/sys/block/{d}/stat").read().split()[2]) * 512 / 1e6
    return out


import torch
if loader != "read":
    import vllm.model_executor.model_loader.weight_utils  # not part of the time
if device.startswith("cuda"):
    torch.zeros(1).cuda()
w0 = watched()
c0, t0 = resource.getrusage(resource.RUSAGE_SELF), time.monotonic()
n, first, keep = 0, None, []
if loader == "read":
    n = read()
else:
    for _, t in tensors():
        first = first or time.monotonic() - t0
        # (A loader may use its buffer again: a copy, as the model has one.)
        keep.append(t.to(device, copy=True))
        n += t.nbytes
if device.startswith("cuda"):
    torch.cuda.synchronize()
s, c1 = time.monotonic() - t0, resource.getrusage(resource.RUSAGE_SELF)
w1 = watched()
print(json.dumps({"loader": loader, "threads": threads, "device": device, "s": round(s, 3), "GBps": round(n / s / 1e9, 3),
                  "bytes": n, "first_s": round(first or 0, 3),
                  "client_cpu_s": round(c1.ru_utime + c1.ru_stime - c0.ru_utime - c0.ru_stime, 2),
                  **{k: round(w1[k] - w0[k], 2) for k in w1}}))
