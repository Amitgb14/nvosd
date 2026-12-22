# KV-cache offload: LMCache -> NIXL -> nvosd

2026-12-22. Raw output: `nixl-nvosd.csv`, `nixl-bluestore.csv` (print them
with `bench/nixl/bench.sh summary`). Reproduce:

```
bench/nixl/bench.sh build
bench/nixl/bench.sh up nvosd;     bench/nixl/bench.sh run nvosd
bench/nixl/bench.sh up bluestore; bench/nixl/bench.sh run bluestore
bench/nixl/bench.sh down
```

## What is measured

LMCache keeps LLM KV cache in host memory (L1) and offloads it to storage
(L2). `bench/nixl/nxbench.cpp` drives LMCache's own C++ connector
(`nixl_native`) over NIXL's RADOS plugin, the way `lmcache bench l2` does:
each round issues F requests of K objects, then waits for all of them.
Both parts are open pull requests, pinned by commit in `bench.sh`:

- ai-dynamo/nixl #2420: the RADOS plugin.
- LMCache/LMCache #5745: a reactor for `nixl_native`, off by default. With
  it a worker keeps many requests outstanding instead of one at a time.

Stores overwrite a fixed set of objects. Before the load phase every object
is read back and compared.

## Setup

One host (8 cores / 16 threads), everything over loopback. Two OSDs, two
CPUs each (0-3), client on CPUs 4-15, size-1 pool, 32 PGs. Stores are 5 GiB
images **in RAM** (`/dev/shm`), no flushes on either side (nvosd `lab`,
BlueStore with the no-op fsync shim). BlueStore is stock ceph-osd v21.2.0.

## Results

GB/s, median of 3 runs with the reactor off -> on. "~": the ranges of the
two modes overlap, so read it as no difference.

| object | keys x in flight | workers | nvosd load | nvosd store | BlueStore load | BlueStore store |
|---|---|---|---|---|---|---|
| 1.5 MiB | 1 x 64 | 1 | 3.6 -> 8.9 | 2.7 -> 4.5 | 3.4 -> 8.3 | 1.9 -> 4.2 |
| 1.5 MiB | 1 x 64 | 4 | 6.2 -> 7.8 | 4.7 -> 4.4 ~ | 6.3 -> 8.1 | 3.0 -> 3.9 ~ |
| 1.5 MiB | 32 x 1 | 1 | 7.9 -> 8.9 ~ | 4.6 -> 4.7 ~ | - | - |
| 1.5 MiB | 32 x 1 | 4 | 6.9 -> 6.5 ~ | 4.2 -> 4.3 ~ | - | - |
| 9 MiB | 1 x 32 | 1 | 4.1 -> 6.6 | 2.5 -> 3.6 | 2.5 -> 4.7 | 1.9 -> 3.6 |
| 9 MiB | 1 x 32 | 4 | 5.5 -> 5.8 ~ | 3.4 -> 3.3 ~ | 4.0 -> 3.7 ~ | 2.9 -> 3.0 ~ |
| 9 MiB | 8 x 8 | 1 | 5.5 -> 5.9 ~ | 3.6 -> 3.5 ~ | 3.6 -> 4.1 | 3.1 -> 3.4 ~ |
| 9 MiB | 8 x 8 | 4 | 6.2 -> 5.8 ~ | 3.3 -> 3.3 ~ | 3.9 -> 3.8 ~ | 3.0 -> 3.1 ~ |
| 48 MiB | 4 x 4 | 1 | 5.0 -> 5.1 ~ | 3.2 -> 3.4 ~ | 2.8 -> 2.9 ~ | 2.5 -> 2.6 ~ |
| 48 MiB | 4 x 4 | 4 | 5.9 -> 6.2 ~ | 3.6 -> 3.5 ~ | 3.5 -> 3.5 ~ | 2.8 -> 3.0 |

- The reactor pays off with one key per request and one worker: 1.4-2.5x on
  nvosd. With 4 workers, or several keys per request, most of it is gone.
- On those loads one reactor worker beats four ordinary workers for about half
  the client CPU or less.
- It can cost latency: nvosd stores of 8 x 9 MiB, 8 in flight, went from
  98 to 150 ms (median per request) at the same throughput.
- With the reactor on and one worker, nvosd against BlueStore: about the
  same at 1.5 MiB; loads 1.4x at 9 MiB and 1.8x at 48 MiB; stores equal at
  9 MiB and 1.3x at 48 MiB.

## Limits

- No network delay and no drive: this shows the software path. On the SSD
  (990 PRO) stores fell from ~4.8 to ~1.4 GB/s partway through, probably
  its write cache running out, which hid any difference between modes.
- Other Ceph tests ran on the host at the same time. Ignore differences
  under about 15%.
- The two backends ran one after the other, not interleaved.
- One nvosd OSD counted 5 op errors per run at shutdown. They are not from
  the benchmark: the mgr's devicehealth database probes for SQLite journal
  objects that do not exist yet, and BlueStore answers the same way.
