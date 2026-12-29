# How fast an LLM's weights load from nvosd (#155)

2026-12-28. `nvosd-osd` of main be76207 with 4 cores, as it is (a core polls for 2 ms before it sleeps) and with
`--no-poll`, and BlueStore of Ceph v21.2.0. One OSD, size 1, its store in an image file on the machine's NVMe drive
(Samsung 990 PRO), no flushes. Ryzen 7 7700X, RTX 5070 Ti with 16 GB. vLLM 0.35.0, Run:ai Model Streamer 0.18.1,
fastsafetensors 0.5.0. Nothing else of weight ran on the machine. Script: `bench/model-load/run.sh`. Raw output: `model-load.txt`.

**nvosd loads a model about as fast as BlueStore does. What limits it is the way from the OSD to the loader, not the drive:
3B loads from the local file at 5.9 to 7.4 GB/s, both stores at 1.2 to 2.9 GB/s.** With `--no-poll` nvosd takes less CPU for it than BlueStore.

## How to read the numbers

Median [least-most] of three turns, with the order of the stores changed. Before each load the OSD was started again and
the page cache had nothing of the file; the drive's own counter showed that all came from there. `=`: the runs of the
two stores overlap, so no difference is shown. A percentage stands where they do not overlap. With three runs each that
still happens by chance in one of ten comparisons of equal stores, and there are 32 here: a few of the small ones may be
chance. For librbd, three more runs of each store (`extra.sh`) agree: behind with 1 read at once (there by 3 %, not 9 %),
ahead with 8; 32 was not repeated.

## Speed: Qwen2.5-3B-Instruct (6.2 GB) into the GPU, GB/s

| Way | Loader | Reads at once | nvosd | nvosd `--no-poll` | BlueStore | nvosd against BlueStore | `--no-poll` against BlueStore |
|---|---|---|---|---|---|---|---|
| S3 | Run:ai | 1 | 2.86 [2.81-2.89] | 2.90 [2.81-2.93] | 2.87 [2.85-3.02] | = | = |
| S3 | Run:ai | 8 | 2.36 [2.36-2.37] | 2.38 [2.38-2.38] | 2.46 [2.46-2.48] | -4 % | -3 % |
| S3 | Run:ai | 32 | 2.10 [2.05-2.10] | 2.03 [1.97-2.04] | 2.09 [2.09-2.17] | = | -3 % |
| CephFS | vLLM's own | 1 | 1.46 [1.44-1.47] | 1.50 [1.47-1.50] | 1.35 [1.33-1.35] | +8 % | +11 % |
| CephFS | Run:ai | 1 | 2.60 [2.45-2.71] | 2.65 [2.62-2.71] | 2.77 [2.61-2.80] | = | = |
| CephFS | Run:ai | 8 | 2.67 [2.59-2.69] | 2.67 [2.58-2.89] | 2.62 [2.57-2.85] | = | = |
| CephFS | Run:ai | 32 | 2.60 [2.52-2.62] | 2.67 [2.62-2.69] | 2.86 [2.70-3.52] | -9 % | -6 % |
| CephFS | none, plain reads | 32 | 2.76 [2.71-2.83] | 2.83 [2.76-2.85] | 2.97 [2.92-3.01] | -7 % | -5 % |
| RBD, `rbd-fuse` | vLLM's own | 1 | 1.21 [1.21-1.22] | 1.17 [1.17-1.17] | 1.18 [1.17-1.18] | +2 % | -1 % |
| RBD, `rbd-fuse` | Run:ai | 1 | 2.67 [2.52-2.68] | 2.58 [2.52-2.63] | 2.60 [2.56-2.66] | = | = |
| RBD, `rbd-fuse` | Run:ai | 8 | 2.63 [2.53-2.79] | 2.58 [2.54-2.85] | 2.56 [2.56-2.64] | = | = |
| RBD, `rbd-fuse` | Run:ai | 32 | 2.62 [2.59-3.16] | 2.54 [2.52-2.99] | 2.68 [2.61-2.75] | = | = |
| RBD, `rbd-fuse` | none, plain reads | 32 | 2.95 [2.94-2.96] | 2.98 [2.96-3.00] | 3.01 [2.96-3.01] | = | = |
| RBD, librbd | none, `fio` | 1 | 1.93 [1.86-1.97] | 1.91 [1.91-1.92] | 2.12 [2.06-2.25] | -9 % | -10 % |
| RBD, librbd | none, `fio` | 8 | 3.99 [3.91-4.07] | 3.94 [3.93-4.13] | 3.76 [3.75-3.85] | +6 % | +5 % |
| RBD, librbd | none, `fio` | 32 | 3.78 [3.75-3.81] | 3.67 [3.61-3.73] | 4.18 [4.16-4.20] | -10 % | -12 % |

"Plain reads" go to memory and not to the GPU. librbd reads the first 3.5 GB of the first file, 4 MiB each.

- Behind BlueStore: librbd with 1 and 32 reads at once, CephFS with 32. Why is not known; it is looked at next.
- Ahead: librbd with 8, and vLLM's own loader through CephFS.
- `--no-poll` against nvosd as it is: no difference shown, but for S3 with 8 (+1 %), S3 with 32 (-3 %), CephFS with 32 (+3 %), RBD, `rbd-fuse` with 1 (-3 %), RBD, librbd with 32 (-3 %).

## The local file, GB/s and seconds

| Loader | Reads at once | 3B: GB/s | 3B: seconds | 7B: GB/s | 7B: seconds |
|---|---|---|---|---|---|
| vLLM's own | 1 | 7.41 [7.40-7.43] | 0.83 [0.83-0.83] | 7.45 [7.43-7.45] | 2.05 [2.04-2.05] |
| Run:ai | 1 | 6.12 [5.94-6.19] | 1.01 [1.00-1.04] | 5.30 [4.68-6.00] | 2.87 [2.54-3.25] |
| Run:ai | 8 | 6.20 [5.98-6.29] | 1.00 [0.98-1.03] | 6.28 [6.22-6.44] | 2.42 [2.37-2.45] |
| Run:ai | 16 | 6.07 [5.86-6.16] | 1.02 [1.00-1.05] | 6.43 [6.35-6.57] | 2.37 [2.32-2.40] |
| Run:ai | 32 | 5.93 [5.81-6.22] | 1.04 [0.99-1.06] | 6.54 [6.32-6.60] | 2.33 [2.31-2.41] |
| fastsafetensors | 8 | 7.07 [7.07-7.10] | 0.87 [0.87-0.87] | no: GPU memory | - |
| none, plain reads | 1 | 7.40 [7.27-7.41] | 0.83 [0.83-0.85] | 7.31 [7.30-7.32] | 2.08 [2.08-2.09] |
| none, plain reads | 32 | 5.68 [5.67-5.72] | 1.09 [1.08-1.09] | 5.71 [5.71-5.72] | 2.67 [2.66-2.67] |

7B (15.2 GB) was loaded from the local file only: on a store it needs 40 GB of free
disk, which there was not when this was planned. Its
weights fit into this GPU, but nothing beside them: not what vLLM needs to run, nor fastsafetensors' second copy.

## CPU of the OSD, seconds for a GB

| Way | Loader | Reads at once | nvosd | nvosd `--no-poll` | BlueStore |
|---|---|---|---|---|---|
| S3 | Run:ai | 1 | 0.71 [0.70-0.71] | 0.52 [0.51-0.53] | 0.80 [0.77-0.81] |
| S3 | Run:ai | 8 | 0.77 [0.77-0.78] | 0.58 [0.58-0.58] | 0.87 [0.86-0.87] |
| S3 | Run:ai | 32 | 0.75 [0.74-0.76] | 0.52 [0.50-0.53] | 0.79 [0.77-0.80] |
| CephFS | vLLM's own | 1 | 1.00 [0.99-1.02] | 0.34 [0.34-0.34] | 0.44 [0.44-0.44] |
| CephFS | Run:ai | 1 | 0.91 [0.90-0.98] | 0.33 [0.33-0.33] | 0.43 [0.43-0.45] |
| CephFS | Run:ai | 8 | 0.91 [0.88-0.92] | 0.33 [0.32-0.34] | 0.43 [0.43-0.44] |
| CephFS | Run:ai | 32 | 0.91 [0.90-0.93] | 0.33 [0.32-0.33] | 0.43 [0.43-0.44] |
| CephFS | none, plain reads | 32 | 0.99 [0.97-1.00] | 0.42 [0.42-0.43] | 0.54 [0.54-0.55] |
| RBD, `rbd-fuse` | vLLM's own | 1 | 1.63 [1.59-1.63] | 0.38 [0.38-0.38] | 0.54 [0.54-0.56] |
| RBD, `rbd-fuse` | Run:ai | 1 | 0.90 [0.90-0.97] | 0.36 [0.36-0.37] | 0.50 [0.50-0.51] |
| RBD, `rbd-fuse` | Run:ai | 8 | 0.90 [0.87-0.93] | 0.37 [0.36-0.38] | 0.51 [0.49-0.51] |
| RBD, `rbd-fuse` | Run:ai | 32 | 0.92 [0.80-0.93] | 0.37 [0.36-0.38] | 0.48 [0.48-0.49] |
| RBD, `rbd-fuse` | none, plain reads | 32 | 1.24 [1.24-1.25] | 0.50 [0.49-0.50] | 0.65 [0.65-0.66] |
| RBD, librbd | none, `fio` | 1 | 1.02 [1.00-1.06] | 0.33 [0.33-0.33] | 0.32 [0.30-0.33] |
| RBD, librbd | none, `fio` | 8 | 0.66 [0.64-0.68] | 0.41 [0.39-0.42] | 0.45 [0.44-0.45] |
| RBD, librbd | none, `fio` | 32 | 0.63 [0.62-0.64] | 0.45 [0.45-0.48] | 0.53 [0.53-0.54] |

As it is, nvosd takes up to three times BlueStore's CPU, but for S3. That is polling: with `--no-poll` it takes less
than BlueStore everywhere, but for librbd with one read at once, where no difference is shown. `extra.sh` says the same,
three runs each, the first file through librbd:

| Reads at once | | GB/s | OSD's CPU seconds for a GB |
|---|---|---|---|
| 1 | nvosd | 2.08 [1.99-2.08] | 0.95 [0.95-0.98] |
| 1 | nvosd `--no-poll` | 1.95 [1.94-1.96] | 0.31 [0.31-0.32] |
| 1 | BlueStore | 2.15 [2.14-2.23] | 0.31 [0.29-0.31] |
| 8 | nvosd | 4.07 [3.97-4.23] | 0.65 [0.62-0.66] |
| 8 | nvosd `--no-poll` | 4.13 [4.10-4.16] | 0.39 [0.39-0.39] |
| 8 | BlueStore | 3.83 [3.75-3.89] | 0.45 [0.44-0.46] |

With one read at once `--no-poll` is 6 % slower there (the runs do not overlap); in the turns above it is not.

## CPU of the client, seconds for a GB (nvosd; BlueStore's are the same within 0.1)

| Way | Loader | Reads at once | loader | `radosgw` or FUSE program |
|---|---|---|---|---|
| S3 | Run:ai | 1 | 0.67 [0.67-0.68] | 0.62 [0.62-0.64] |
| S3 | Run:ai | 8 | 1.20 [1.15-1.28] | 0.95 [0.90-0.98] |
| S3 | Run:ai | 32 | 1.36 [1.29-1.43] | 1.00 [0.98-1.05] |
| CephFS | vLLM's own | 1 | 0.26 [0.26-0.26] | 0.76 [0.76-0.77] |
| CephFS | Run:ai | 1 | 0.20 [0.20-0.20] | 0.53 [0.52-0.54] |
| CephFS | Run:ai | 8 | 0.20 [0.20-0.20] | 0.53 [0.52-0.53] |
| CephFS | Run:ai | 32 | 0.19 [0.19-0.19] | 0.54 [0.53-0.54] |
| CephFS | none, plain reads | 32 | 0.39 [0.38-0.39] | 0.88 [0.88-0.89] |
| RBD, `rbd-fuse` | vLLM's own | 1 | 0.23 [0.23-0.23] | 0.36 [0.36-0.36] |
| RBD, `rbd-fuse` | Run:ai | 1 | 0.22 [0.21-0.22] | 0.57 [0.55-0.58] |
| RBD, `rbd-fuse` | Run:ai | 8 | 0.22 [0.21-0.23] | 0.58 [0.55-0.60] |
| RBD, `rbd-fuse` | Run:ai | 32 | 0.21 [0.21-0.23] | 0.57 [0.51-0.57] |
| RBD, `rbd-fuse` | none, plain reads | 32 | 0.68 [0.66-0.68] | 0.54 [0.54-0.55] |

## What limits the load

- **Not the drive**: it gives 7.4 GB/s to one reader of the local file.
- **Not the store alone**: BlueStore and nvosd are close to each other in every row, and librbd gets up to 4.2 GB/s from them.
- **vLLM's own loader through FUSE: small requests, one after the other.** It maps the file, and the mount's read-ahead is
  128 KiB. In a trace (1.5B, one run each, with other work on the machine) the loader's thread waited for a page 73 % of the
  time through `rbd-fuse` and 47 to 61 % through `ceph-fuse`; the FUSE program's threads waited for a request 60 and 77 %.
- **Loaders that read much at once: probably the one connection.** In the same trace the client's one network thread was on a
  CPU 64 to 72 % of the time and the OSD core with the connection 82 to 95 %; the other cores 30 to 53 %. That these two
  are the limit is a guess: one OSD cannot show it. (A core that polls counts as on a CPU.)
- **S3**: the loader and `radosgw` take 1.8 times the CPU of CephFS for a GB with 1 read at once, and 3.2 times with 32.

vLLM's own loader with other settings, same trace runs, 1.5B, GB/s, two runs where there are two numbers:

| | `rbd-fuse` | `ceph-fuse` |
|---|---|---|
| As it is | 1.11, 0.94 | 1.43, 1.05 |
| Mount option `max_readahead` of 4 MiB | not accepted | 1.33; the read-ahead stays 128 KiB |
| `--safetensors-load-strategy prefetch` | 0.68, 0.59 | 0.43, 0.38 |
| `--safetensors-load-strategy eager` | 0.49, 0.54 | 1.05, 0.64 |

`prefetch` was slower in all four pairs. `eager` was slower through `rbd-fuse`; through `ceph-fuse` the runs touch. The
read-ahead itself is a setting of the host: `/sys/class/bdi/MAJOR:MINOR/read_ahead_kb` of the mount, which only root can
write. It was not tried here.

## What nvosd itself loses time on

- **Fresh memory** (#174). After a start, each read's buffer stays in the data cache, so the next read needs new memory,
  which the kernel zeroes. The first read of the image gave 4.16 GB/s, the second 4.78 (one run). Shown: with the cache
  off, 4,500 to 7,600 page faults for each core instead of 122,000 to 161,000. Not known well: how much speed that costs.
- **Polling**: CPU, not time (above).
- librbd with 1 and 32 reads at once: open.

## What was not possible, and what this does not show

- **S3 does not work on nvosd as it is** (#169). Here it ran with the object classes of Ceph's image and one missing
  function added from outside (`cls_shim.cc`). The gateway's metadata and the bucket index were on a small BlueStore OSD,
  for all stores the same.
- **No kernel RBD and no kernel CephFS**: they need root. `rbd-fuse` and `ceph-fuse` were used instead. The kernel's
  clients may well be faster. Ceph's `rbd-fuse` can miss a file when many threads open it at once: it ran with
  `rbd-fuse-lock.patch`.
- One host, no real network, one OSD, one copy, no flushes. With more OSDs a client has more connections.
- 16 reads at once were measured from the local file only.
