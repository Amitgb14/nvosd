# What the first reads after an OSD's start cost (#174)

Measured on 30 December 2026, from 04:04 to 04:08, on a quiet machine, at 549bf59 (main 5b3759d and the measurement's own files):
`bench/model-load/cold.sh` with a model's file of 3.97 GB, one OSD with 4 cores, 4 MiB reads through librbd, `osd_memory_target`
as it comes, three runs with the data cache on and off in turn; and `bench/read-buffers/run.sh`, which reads the same file without an
OSD. All lines: `cold-reads.txt`, `read-buffers.txt`.

A first run, half an hour before, was beside a load of 5 of the 16 CPUs: speeds 2 to 12 % lower, and the same answer (0.2 to 0.4 s).

## Answer

**No fix: it is 0.1 to 0.4 s, once after each start of an OSD.** Until the data cache is full, each read's buffer is new memory. From
then on the buffers are used again, for data that was never read before, too.

| Reads at once | First read, cache empty | Cache full, other data | Cache off | 3.97 GB take longer by | System CPU more, for a GB |
|---|---|---|---|---|---|
| 1 | 1.99 GB/s (1.95 to 2.00) | 2.52 (2.46 to 2.67) | 2.66 (2.65 to 2.72) | 0.41 s | 0.08 s |
| 8 | 4.27 (4.11 to 4.28) | 4.96 (4.86 to 5.19) | 5.08 (4.79 to 5.17) | 0.13 s | 0.11 s |
| 32 | 4.05 (4.00 to 4.05) | 4.88 (4.86 to 4.94) | 4.67 (4.66 to 4.68) | 0.17 s | 0.11 s |

(Medians, least and most. "Longer": the first read against the one with the cache full.)

- **The first read is 14 to 21 % slower**, more than from run to run. But this ends with the cache's size, not with the model's: here after
  about 2.4 GB. That is 0.05 to 0.2 s for each GB of cache, so more with a larger `osd_memory_target`, and still once.
- **It is mostly the page faults.** The first read has 136,000 to 162,000 for a GB (all runs), with the cache full 1 to 24,000. By the
  medians, 141,000 to 153,000, all of them together are 2.3 to 2.5 GB in pages of 4 KiB: as much as the OSD's memory grew. So it gets
  no huge pages, though the host gives them to all.
- **Reads that hit the cache** (5.3 to 6.2 GB/s) are not concerned.

## What a fix could save

Without an OSD, CPU for a GB, all runs at 1, 8 and 32 reads at once:

| Buffers | CPU, s for a GB | Page faults for a GB |
|---|---|---|
| used again | 0.01 | 1 |
| new, pages of 4 KiB (as the OSD has them) | 0.21 to 0.23 | 244,000 |
| new, half of them in huge pages | 0.15 to 0.17 | 122,000 |
| new, all in huge pages | 0.06 to 0.09 | 478 |
| got ready by another thread | 0.01, and 0.07 to 0.08 there | 1 to 20 |

So about 0.15 s of the 0.22 are page faults, and about 0.06 are the zeroing. If this is ever to be done, for very large caches say: large
buffers at multiples of 2 MiB in `ReadBufPool::get()`, a few lines, which could take away most of it. **Not tried.** A thread
that keeps buffers ready would only save the rest, and is more to get wrong. Not to keep large reads in the cache would cost a KV
cache its hits.
