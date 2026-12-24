# What the copy and the checksums cost a write (#105)

2026-12-24, `main` at 6d5a7f4, Ryzen 7 7700X. `nvosd-write-cost`, a store alone in an
image file on the machine's NVMe drive, thread CPU time, with other work on the machine.
Raw output of five runs: `write-cost.txt` (runs 3 and 4 were stopped after the first part;
runs 1 and 2 were made with earlier forms of the tool).

**One pass instead of two is not worth building for writes up to 1 MiB. Not copying at
all is worth trying for large writes. For 4 KiB writes neither matters.**

## The steps alone

us of CPU, median of five runs (lowest and highest). "In cache": the messenger has just
checked the data's crc, the usual case for a write from the network.

| Size | Copy | Checksums | Both, as now | One pass, block by block |
|---|---|---|---|---|
| 4 KiB, in cache | 0.09 | 0.08 | 0.14 | 0.14 (0.14-0.17) |
| 256 KiB, in cache | 4.5 | 3.8 | 7.8 (7.6-9.6) | 7.6 (7.4-7.7) |
| 1 MiB, in cache | 30 (18-44) | 14 | 38 (31-41) | 33 (31-36) |
| 4 MiB, in cache | 186 (171-301) | 66 | 257 (233-286) | 220 (189-234) |
| 1 MiB, not in cache | 33 (30-35) | 25 (24-32) | 49 (42-51) | 50 (45-51) |
| 4 MiB, not in cache | 271 (196-308) | 98 (86-133) | 360 (258-375) | 274 (222-286) |

Up to 1 MiB the second pass finds the data in the core's own caches, so it costs little
and one pass saves little: some 5 us at 1 MiB in cache, nothing seen when it is not. At
4 MiB, one pass saves 14 to 24 %. New buffers cost nothing extra: tcmalloc hands out the
same memory again (no page faults), and reusing buffers by hand was no faster.

## In the store

Three whole runs, 8 commits at a time, us of CPU per commit. "Loop" is the part of
`commit()` that allocates blocks, copies and checksums, by `g_commit_prof`.

| Size | No flushes: commit | of it the loop | With flushes: commit | of it the loop |
|---|---|---|---|---|
| 4 KiB | 3.6-4.5 | 1.0-1.3 | 8.5-9.4 | 2.1-2.3 |
| 1 MiB | 124-157 | 63-89 | 131-212 | 67-123 |

So it is about half of the store's CPU for a 1 MiB write. Of the whole OSD's, 557 us for
1 MiB and 104 us for 4 KiB (the figures in #105, from another build and another setup, so
this is an estimate), without flushes it is some 11 to 16 % at 1 MiB and about 1 % at 4 KiB. In the store
the loop takes longer than the steps alone; why was not looked into.

## What follows for #105

1. **One pass:** about 1 % of the OSD's CPU at 1 MiB, at best. Leave it, unless writes of
   4 MiB matter much.
2. **No copy, where the data is aligned:** some 30 us at 1 MiB, about 5 %. Frames carry a
   message's data page-aligned, and `Msgr2Conn::read_frame()` keeps that alignment, so a
   client's write of whole blocks could go to the disk from the buffer it came in. Not
   checked: whether the data in a replica's `MOSDRepOp` lies aligned too.
3. **No second checksum:** the messenger already goes over the data for the frame's crc.
   If it kept the crc at each 4 KiB, the store would need no pass of its own: another
   14 to 25 us at 1 MiB. Only for data of whole blocks, and more of a change.
4. **Durable writes without a separate flush** is about latency, which this does not
   measure.

Not measured: a whole OSD with any of these, and other CPUs.
