# What the first reads after an OSD's start cost (#174)

Measured on 30 December 2026 at bee938d (main 5b3759d and the measurement's own files): `bench/model-load/cold.sh` with a model's
file of 3.97 GB, one OSD with 4 cores, 4 MiB reads through librbd, `osd_memory_target` as it comes, three runs with the data cache
on and off in turn; and `bench/read-buffers/run.sh`, which reads the same file without an OSD. All lines: `cold-reads.txt`,
`read-buffers.txt`.

**Beside a load of 5 CPUs, to be repeated on a quiet machine:** five programs that have nothing to do with it used one CPU each of
the 16, all the time. What is
compared here ran beside the same load; the speeds themselves may be better on a quiet machine.

## Answer

**No fix: it is 0.2 to 0.4 s, once after each start of an OSD.** Until the data cache is full, each read's buffer is new memory. From
then on the buffers are used again, for data that was never read before, too.

| Reads at once | First read, cache empty | Cache full, other data | Cache off | 3.97 GB take longer by | System CPU more, for a GB |
|---|---|---|---|---|---|
| 1 | 1.94 GB/s (1.91 to 1.97) | 2.36 (2.31 to 2.53) | 2.60 (2.56 to 2.61) | 0.36 s | 0.12 s |
| 8 | 3.77 (3.66 to 3.86) | 4.61 (4.39 to 4.69) | 4.59 (4.58 to 4.71) | 0.19 s | 0.13 s |
| 32 | 3.62 (3.57 to 3.76) | 4.52 (4.42 to 4.57) | 4.24 (4.18 to 4.29) | 0.22 s | 0.16 s |

(Medians, least and most. "Longer": the first read against the one with the cache full.)

- **The first read is 17 to 20 % slower**, more than from run to run. But this ends with the cache's size, not with the model's: here after
  about 2.3 GB. That is 0.08 to 0.16 s for each GB of cache, so more with a larger `osd_memory_target`, and still once.
- **It is the page faults.** The first read has 138,000 to 157,000 for a GB, with the cache full 40 to 20,000. All of them
  together are 2.2 to 2.6 GB in pages of 4 KiB: as much as the OSD's memory grew. So it gets no huge pages, though the host gives them to all.
- **Reads that hit the cache** (5.0 to 5.8 GB/s) are not concerned.

## What a fix could save

Without an OSD, CPU for a GB, all runs at 1, 8 and 32 reads at once:

| Buffers | CPU, s for a GB | Page faults for a GB |
|---|---|---|
| used again | 0.01 | 1 |
| new, pages of 4 KiB (as the OSD has them) | 0.24 to 0.28 | 244,000 |
| new, half of them in huge pages | 0.17 to 0.20 | 122,000 |
| new, all in huge pages | 0.06 to 0.08 | 478 |
| got ready by another thread | 0.01, and 0.07 to 0.08 there | 1 to 20 |

So about 0.18 s of the 0.25 are page faults, and about 0.07 are the zeroing. If this is ever to be done, for very large caches say: large
buffers at multiples of 2 MiB in `ReadBufPool::get()`, a few lines, which could take away most of it. **Not tried.** A thread
that keeps buffers ready would only save the rest, and is more to get wrong. Not to keep large reads in the cache would cost a KV
cache its hits.
