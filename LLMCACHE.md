# nvosd as a store for an LLM KV cache

Measured on 2026-12-17, on one host, against BlueStore OSDs and MinIO.

**These are results of 17 to 24 December 2026, not of today's nvosd.** Each
section names the build it measured. Much has changed since: a data cache,
checksums checked on every read, the index on the disk, and large writes
without a copy (#215). Measure again before relying on a number. "This
branch" is `nvosd/goal-find-out-whether-nvosd` (#1), where this was written;
its fixes to the store are on main. The BlueStore OSDs most likely ran with its
settings for hard disks, as in the other comparisons (#204), which may have
made them slower than they can be.

## Conclusion

**Update, 2026-12-21: nvstore, nvosd's store under Ceph's own OSD, keeps
the lead over BlueStore**: 143 vs 167 ms a request with 4 prompts at once,
level with nvosd-osd (141); see "nvstore: nvosd's store under Ceph's own
OSD".

**Update, 2026-12-18: on the current build nvosd is the fastest of the three
end to end.** A 16k-token prompt loads in 177 ms from nvosd (BlueStore 208,
MinIO 205), 138 ms with 1 MiB objects; with 4 or 8 prompts at once, 144-156
ms a request against 173-211 for BlueStore and 214-223 for MinIO. See "End
to end, on the current build". The rest of this section is about 27030b6,
the build first measured.

**nvosd works as a KV-cache store, and loading from it is far faster than
recomputing, but it is not the fastest choice here.** With vLLM and a 3B
model, a 16k-token prompt takes 1.57 s to the first token without a cache and
0.18-0.29 s with its KV loaded from nvosd. BlueStore does the same in
0.15-0.21 s and MinIO in 0.17-0.21 s.

| What a KV cache needs | nvosd against BlueStore (same replica count) |
|---|---|
| First read of a chunk (from disk), 1 client | Faster: p50 0.26 vs 0.33 ms (256 KiB), 0.63 vs 0.97 ms (1 MiB), 1.03 vs 1.71 ms (2 MiB), size 3 |
| First reads, 8 clients | Faster at 256 KiB (4.2 vs 3.3 GB/s), equal at 1 MiB, slower at 2 MiB (3.5 vs 4.3) |
| Repeated reads of hot chunks | About half the throughput: nvosd has no data cache and reads the disk every time |
| Puts, size 3, 8 clients | About half to two thirds: 0.74 vs 1.50, 0.92 vs 1.68, 1.12 vs 1.67 GB/s. With this branch's allocator fix: level at 256 KiB, about 80% at 1 and 2 MiB |
| Puts, size 3, 1 client | Faster at 256 KiB (p50 0.37 vs 0.54 ms), slower at 1 MiB (1.78 vs 1.22), about equal at 2 MiB |
| Tail latency under load | Worse: p99 of puts at 256 KiB, 8 clients, 11.5 vs 3.5 ms; of repeated reads of 1 MiB, 16 clients, 15 vs 5 ms |
| Server CPU per GB | Lower for puts and for first reads |

What nvosd is built for (low latency of a single small request) shows at one
client. A KV cache mostly moves large chunks in parallel, where that counts for
little. For this use, nvosd needs (in order of what the numbers suggest):

1. less fragmentation of its free space (the slow search for it is fixed on this
   branch): see "Why the
   large puts are slow" below;
2. better throughput for large reads in parallel (objects of 2 MiB and more),
   where fragmentation costs too;
3. perhaps a data cache, though a real KV cache usually has one in front of it
   (LMCache's RAM tier).

Until then, keep objects small: splitting LMCache's 9 MiB chunks into 1 MiB
objects cut the 16k-token hit on nvosd from 279 to 188 ms.

### Two nvosd problems this workload found

Both were fixed on main during this work, by the session that develops nvosd.

- **A crash.** On 70d1691 the first 1 MiB puts aborted osd.0 with `store commit
  failed: (28) No space left on device` while it had about 2.9 GiB free.
  `Store::allocate` wanted one contiguous run of free blocks per write, and
  4K random writes had fragmented the free space. Fixed in 7be6bc9 (a write
  may use several runs).
- **Space of deleted chunks came back late.** Freed blocks are reusable only
  after a checkpoint, and only log use started one; large objects use hardly
  any log. This was found by reading the code, not measured. 27030b6 also
  checkpoints when frees pile up: on it, about 12 GiB was written to each OSD
  in rounds of create and delete, with about 3 GiB free, without trouble.

All nvosd numbers below are from **27030b6**.

### Why the large puts are slow: fragmented free space

Profiled after the benchmark, on e484287 (27030b6 plus write pipelining),
where size-3 puts of 1 MiB with 8 clients ran at 0.79-0.86 GB/s.

The test cluster's OSDs had been through many 4K random-write tests, and their
free space was in pieces: osd.0 issued about 150 disk writes per 1 MiB put.
Such a put holds its core's only thread for about 1 ms before any I/O starts.

The same store code on a private file (one shard, 3.5 GiB, one thread, 4
writes or reads in flight, two runs each; "fragmented" = 4K holes, about 126
pieces per MiB):

| 1 MiB | Clean space | Fragmented | Fragmented, with the fix |
|---|---|---|---|
| Write, GB/s | 6.3-7.0 | 0.80 | 1.9-2.0 |
| CPU per write, ms | 0.07-0.08 | 1.13 | 0.36 |
| Read, GB/s | 6.1-7.4 | 2.1-2.2 | 2.1-2.2 |

- `Store::allocate` looks for one free run long enough for the whole write,
  testing one 4 KiB block at a time, and scans the entire bitmap before the
  write is split. That is about 0.8 of the 1.13 ms. The fix, on this
  branch, remembers the shortest length that was not found, until blocks are
  freed. Every other cluster number in this file is from before it.
- The rest is mostly the cost of submitting about 126 small I/Os. Only less
  fragmentation helps there, and with reads.

**On the cluster with the fix**: the same three OSDs and data, e484287 without
and with the fix, 8 clients, median (range) of 8-20 runs, GB/s:

| Puts | Before | With the fix | BlueStore |
|---|---|---|---|
| Size 3, 256 KiB | 0.34 (0.32-0.35) | 1.48 (1.32-1.66) | 1.50 (earlier rounds) |
| Size 3, 1 MiB | 0.82 (0.74-0.90) | 1.34 (1.24-1.52) | 1.71 (1.59-1.88, same session) |
| Size 3, 2 MiB | 1.02 (0.88-1.17) | 1.30 (1.11-1.39) | 1.67 (earlier rounds) |
| Size 1, 256 KiB | 0.74 (0.68-0.87) | 4.02 (3.67-4.51) | |
| Size 1, 1 MiB | 1.81 (1.65-2.07) | 3.17 (2.59-3.62) | |
| Size 1, 2 MiB | 2.33 (2.01-2.45) | 2.97 (2.79-3.20) | |

Left out: the last runs of the session, when the SSD's write speed fell to about
1.5 GB/s in all (0.48 GB/s at size 3). BlueStore fell to 0.5 GB/s at the same
time, and both were back to normal after 4.5 minutes of rest, so that was the
drive. "Before" at 256 KiB is also lower than the 0.74 GB/s in the tables below
(27030b6, the same day); more fragmentation is the likely reason, not checked.
Reads and time to first token were not measured again; the fix does not touch
reads.

**Separate areas for small and large writes** (24a0489 on the local branch
store-frag, on top of the fix; not in this branch) were measured next. The same
puts, 12 runs each, were slower than with the fix alone, while BlueStore did not
change (1.72 GB/s at 1 MiB):

| Puts, GB/s | With the fix | Separate areas (24a0489) | Second version (ab40da5) | Third version (88164a6) |
|---|---|---|---|---|
| Size 3, 256 KiB | 1.48 | 1.12 (0.99-1.22) | 0.59 (0.45-1.39) | 1.72 (1.58-1.80) |
| Size 3, 1 MiB | 1.34 | 1.08 (0.97-1.16) | 1.17 (1.05-1.29) | 1.50 (1.45-1.56) |
| Size 3, 2 MiB | 1.30 | 1.08 (1.01-1.22) | 1.29 (1.23-1.35) | 1.43 (1.38-1.50) |
| Size 1, 256 KiB | 4.02 | 3.16 (2.37-4.56) | 1.44 (1.07-3.44) | 4.58 (4.06-5.12) |
| Size 1, 1 MiB | 3.17 | 2.67 (2.17-3.22) | 3.17 (2.69-4.03) | 3.94 (3.32-4.24) |
| Size 1, 2 MiB | 2.97 | 2.58 (2.08-3.03) | 3.14 (2.96-3.34) | 3.35 (2.97-3.50) |

The OSDs held less data in the second run (54% full, not about 63%), so both
versions were also run on identical copies of osd.0's store: every 1 MiB write
was still split, and preparing one took 0.19-0.69 ms instead of 0.06 ms, with
76 pieces instead of 37 on one shard and 41 instead of 40 on the other. The
likely reason: old 4K data is spread over nearly every 4 MiB area, so on mount
they count as small, and a split write searches the few others again for each
piece. After 150,000 4K overwrites and deletes, 1 and 2 MiB puts ran at the same
0.9-1.2 GB/s. A freshly formatted store, which the change is meant for, was not
measured.

A second version (ab40da5) looks for runs of 256 KiB or more when it splits a
write. It is level with the fix alone at 2 MiB, below it at size 3 and 1 MiB,
and much slower at 256 KiB. On identical copies of osd.0's store it halves the
pieces per 1 MiB write (18 and 23 on the two shards, against 37 and 40 with the
fix alone), but preparing a write takes about 0.6 ms instead of 0.06. Counted on
those copies: at 256 KiB a successful search passes 250-460 MiB of the map on
average, because runs that long are rare, and every piece searches again. Left
out of the table: three runs of size 1, 2 MiB, when the SSD had slowed down
(BlueStore also had three such runs; its other nine had a median of 1.74 GB/s).

A third version (88164a6) keeps the longest free run of each 4 MiB area, so
searches skip areas that cannot fit the write. It is the fastest of the four at
every size: at size 3 level with or above BlueStore at 256 KiB (1.50 GB/s in
earlier rounds) and at 86-88% of it at 1 and 2 MiB (BlueStore at 1 MiB in the
same session: 1.71). On identical copies of osd.0's store, 3 runs each:

| | With the fix | Second version | Third version |
|---|---|---|---|
| 1 MiB, pieces per write, shard 0 / 1 | 36.6 / 40.3 | 17.9 / 23.2 | 18.6 / 23.6 |
| 1 MiB, ms to prepare a write | 0.06 / 0.06 | 0.56 / 0.75 | 0.07 / 0.07 |
| 256 KiB, pieces per write | 8.2 / 9.1 | 3.7 / 5.0 | 3.7 / 4.9 |
| 256 KiB, ms to prepare a write | 0.01 / 0.01 | 0.63 / 0.48 | 0.02 / 0.02 |

The copies are the cleaner comparison: on the cluster, "with the fix" ran on
fuller OSDs (about 63%) than the three later versions (54%). Left out: the 8 runs
of size 1 at 1 and 2 MiB in the first pass, when the SSD had slowed down.

**Reads on the third version** (88164a6), measured together with BlueStore: size
3, chunks written just before, 256 MiB per dataset (the BlueStore OSDs had no
room for 512), 4-5 rounds, median (range), GB/s. Raw data:
`bench/kvcache/results/reads-88164a6.jsonl.xz`.

| Reads | nvosd | BlueStore |
|---|---|---|
| First, 1 client, 256 KiB | 0.86 (0.80-0.92) | 0.63 (0.62-0.68) |
| First, 1 client, 1 MiB | 1.50 (1.20-1.53) | 0.97 (0.85-1.07) |
| First, 1 client, 2 MiB | 1.69 (1.56-1.76) | 1.09 (1.00-1.13) |
| First, 8 clients, 256 KiB | 4.45 (3.50-4.77) | 3.84 (3.57-3.92) |
| First, 8 clients, 1 MiB | 4.63 (4.43-4.75) | 4.81 (4.24-5.08) |
| First, 8 clients, 2 MiB | 3.75 (3.56-4.08) | 4.63 (4.19-4.66) |
| Repeat, 8 clients, 256 KiB | 4.89 (4.78-5.06) | 10.61 (10.43-11.09) |
| Repeat, 8 clients, 1 MiB | 5.10 (4.87-5.52) | 12.22 (11.96-12.47) |
| Repeat, 8 clients, 2 MiB | 4.19 (3.96-4.29) | 8.07 (7.92-8.17) |

With 8 clients, first reads are 5-9% above the tables below, but BlueStore's rose
by 7-15% too, so this shows no gain from the new allocation. And nvosd still
trails at 2 MiB although its disk reads were larger than BlueStore's (44-91 KiB
on average against 11-15): with chunks written by this version, fragmentation is
not what holds back large parallel reads.

What does: **one thread per shard**. Each nvosd OSD here has 2 cores, so the
cluster has 6 threads, and one thread does all the work of a read in its shard:
the disk I/Os, copying into the reply, checksums and the socket write. In a pool
with one PG (one shard), 2 MiB reads reached 2.67 GB/s with 2 clients and fell
to 2.0 with 8, with that thread 94% busy; 1 MiB reads peaked at 3.16 GB/s. In a
normal pool, 8 clients of 2 MiB loaded the six threads 16-78% (objects do not
spread evenly), so throughput stopped at about 4.3 GB/s from 4 clients on.
BlueStore spreads a read over several threads per OSD.

**Reads without copies** (51da06d on this branch, measured on 88164a6 plus it):
Store::read used to zero a result buffer, zero a buffer per piece, read into
those and copy each piece into the result. Now the result is made of the
buffers the disk read into. Offline, on a clean store, that halves the store's
CPU per read (2 MiB: 0.19 to 0.09 ms; 1 MiB: 0.10 to 0.04). On the cluster, the
same read benchmark as above (nvosd only: the BlueStore OSDs were too full;
BlueStore from the table above), median GB/s of 5 rounds, raw data in
`bench/kvcache/results/reads-51da06d.jsonl.xz`:

| Reads | Before | Without copies | BlueStore |
|---|---|---|---|
| First, 1 client, 256 KiB / 1 MiB / 2 MiB | 0.86 / 1.50 / 1.69 | 0.93 / 1.62 / 1.77 | 0.63 / 0.97 / 1.09 |
| First, 8 clients, 256 KiB / 1 MiB / 2 MiB | 4.45 / 4.63 / 3.75 | 4.76 / 5.01 / 4.72 | 3.84 / 4.81 / 4.63 |
| Repeat, 8 clients, 256 KiB / 1 MiB / 2 MiB | 4.89 / 5.10 / 4.19 | 5.54 / 5.70 / 5.29 | 10.61 / 12.22 / 8.07 |

First reads by 8 clients are now level with BlueStore at 1 and 2 MiB. The
layout of free space on disk changes between runs, which these numbers do not
control for, so take differences under about 10% as unproven. The shard
thread of the one-PG pool was still 93% busy, now mostly in the kernel (disk
I/O and socket writes: 54-57% system, 16-19% user, before 44-46% and 29-35%).

**Where the rest goes, and reused read buffers** (1862e76). An offline
benchmark that serves reads as a shard does (store read, the frame's crc32c,
sendmsg over loopback TCP to 8 receiving threads) splits the thread's
0.30 ms per 2 MiB read into io_submit 0.075, crc 0.053 and sendmsg 0.17 ms;
store bookkeeping is negligible. Three quarters of io_submit was page
faults: each read got a new buffer whose memory tcmalloc had returned to the
system, so pinning it for O_DIRECT faulted in and zeroed a fresh huge page.
The store now reuses buffers of 128 KiB to 16 MiB (at most 64 MiB kept per
shard): io_submit 0.021 ms, 0.25 ms per read, 5.2 to 6.05 GB/s offline.
sendmsg cannot be made cheaper here: each reply already takes one call and
never waits, sending in chunks with the crc per chunk was not faster, and
MSG_ZEROCOPY copies anyway when the receiver is on the same host. It would
matter with clients across a network.

On the cluster (88164a6 + 51da06d + 1862e76), same read benchmark, median
GB/s of 5 rounds, raw data in `bench/kvcache/results/reads-1862e76.jsonl.xz`:

| Reads, 256 KiB / 1 MiB / 2 MiB | Without copies | Reused buffers | BlueStore |
|---|---|---|---|
| First, 1 client | 0.93 / 1.62 / 1.77 | 0.93 / 1.61 / 1.87 | 0.63 / 0.97 / 1.09 |
| First, 8 clients | 4.76 / 5.01 / 4.72 | 4.88 / 5.20 / 4.92 | 3.84 / 4.81 / 4.63 |
| Repeat, 8 clients | 5.54 / 5.70 / 5.29 | 5.25 / 5.97 / 5.58 | 10.61 / 12.22 / 8.07 |

The gains (up to 6%) are within run-to-run noise. The OSDs took about 1,200
page faults in the whole single-shard test (they had taken some 100,000 per
shard thread before). The cluster's data is fragmented: disk reads averaged
53-108 KiB, so most pieces are below the pool's 128 KiB and were never
faulting, and the many I/Os per object cost more than the faults did. This
run's one-PG pool landed in fragmented space (53 KiB per disk read, 3.0 GB/s
at 2 MiB) where the last one was contiguous (1 MiB, 5.2 GB/s), which shows
that layout, not buffers, now sets the single-shard limit.

**Crc from the store** (67ad541). The frame's crc32c of a reply's data was a
second pass over every byte. Each extent already stores crc32c(-1) of its
allocation as written, so a read piece that is a whole allocation (a
multiple of 4 KiB, read entirely) now hands it to the messenger through the
buffer's crc cache. Offline serve benchmark: 0.25 to 0.22 ms of thread CPU
per 2 MiB read, 6.0 to 6.6 GB/s; sendmsg costs a little more (0.175 to
0.195 ms), as the data is no longer in the CPU cache from the crc pass. Not
yet measured on the cluster. If the disk returns other data than was
written, the client's frame check now fails instead of passing it on.

**Fresh stores, a data cache and crc from the store.** On 2026-12-18 the
nvosd OSDs were reformatted (fresh 8 GiB stores, so no fragmented old
data) and run read-trial 454f65b: 88164a6 + 51da06d + 1862e76, a data
cache of 512 MiB per core (290951b, by the nvosd session) and 67ad541.
Same read benchmark, median GB/s of 5 rounds, BlueStore measured in the
same runs; raw data in `bench/kvcache/results/reads-fresh-454f65b.jsonl.xz`:

| Reads, 256 KiB / 1 MiB / 2 MiB | nvosd before (b33f60d) | nvosd now | BlueStore |
|---|---|---|---|
| First, 1 client | 0.93 / 1.61 / 1.87 | 1.00 / 1.84 / 2.17 | 0.66 / 0.98 / 1.10 |
| First, 8 clients | 4.88 / 5.20 / 4.92 | 5.06 / 5.63 / 5.67 | 3.66 / 4.67 / 4.41 |
| Repeat, 1 client | 1.04 / 1.67 / 1.98 | 2.72 / 4.44 / 4.80 | 2.07 / 3.46 / 3.60 |
| Repeat, 8 clients | 5.25 / 5.97 / 5.58 | 10.52 / 10.62 / 8.19 | 10.98 / 12.00 / 8.02 |

First reads are now faster than BlueStore at every size (1.1-2x). Repeat
reads, served from the cache, went from about half of BlueStore to 1.3-1.4x
it with one client, and to level (2 MiB) or 4-12% behind (256 KiB and
1 MiB) with eight. A one-PG pool, read repeatedly (from the cache), gave
5.1-7.6 GB/s where it gave 2-3 before; three PGs: 8.1 GB/s at 2 MiB and 9.8
at 1 MiB with 8 clients (BlueStore 8.0 and 12.7).

### Small random reads (4 KiB)

Not a KV-cache workload, but where an OSD built like nvosd (one thread per
core, its own metadata store, no RocksDB) is expected to gain most: croit's
FlashStore, of the same design, doubled BlueStore's 4 KiB random-read IOPS in
a large cluster ([Ceph blog](https://ceph.io/en/news/blog/2026/flashstore-see-you-space-cowboy/)),
while large reads were slightly slower, as here.

Size-3 pools of 16,384 4 KiB objects; each pass reads every object once in a
random order (`get`), from disk on both: BlueStore's caches were dropped
before every pass (`ceph tell osd.N cache drop`) and each read cost exactly
one disk read on both. Build 88164a6 + 51da06d + 1862e76. Medians of 3 passes
(1 client) or 12 (others), 3 rounds; OSD CPU is all threads of all three
OSDs per read; raw data in `bench/kvcache/results/randread-4k.jsonl.xz`.

| Clients | nvosd IOPS | p50 / p99 ms | OSD CPU per read | BlueStore IOPS | p50 / p99 ms | OSD CPU per read |
|---|---|---|---|---|---|---|
| 1 | 9,659 | 0.097 / 0.130 | 28.5 µs | 7,082 | 0.133 / 0.179 | 86.4 µs |
| 4 | 36,584 | 0.103 / 0.139 | 25.5 µs | 25,212 | 0.150 / 0.237 | 90.7 µs |
| 16 | 97,918 | 0.140 / 0.494 | 25.0 µs | 67,654 | 0.206 / 0.485 | 90.2 µs |
| 32 | 118,066 | 0.213 / 0.869 | 24.4 µs | 75,890 | 0.357 / 1.070 | 84.4 µs |

nvosd does 1.4-1.6 times BlueStore's IOPS at about a third of its CPU per
read (3.5 times the reads per CPU second), with lower latency. Above 16
clients the Python client (on the same 16 CPUs) is close to its limit, so the
ceiling of either store is not measured. Writing and deleting small objects
also grew BlueStore's RocksDB by several hundred MiB per OSD until a manual
compaction.

**Writing and deleting many small objects in nvosd.** nvosd has no LSM tree:
the index is in memory, and its metadata lives in space reserved at mkfs
(a 1 GiB log, reused in a circle, and checkpoint slots of 256 MiB), so it
cannot grow into the data area as BlueStore's RocksDB did. Each write and
each delete is one log record of 4 KiB. A deleted object's blocks are
reusable after the next checkpoint, which starts when the log is half full
or when freed space waiting for one reaches 1/8 of the data area (or all of
the free space). Offline, main's store (e484287, default options, a 4 GiB
store with 2.5 GiB of data area) through 12 rounds of writing 16,384 4 KiB
objects with a 250-byte xattr and deleting them all: space in use rose by
64 MiB a round, to 256 MiB, and fell back to the live 64 MiB at every
fourth round, when the log reached 512 MiB and a checkpoint ran. After
reopening the store held nothing and replayed nothing. No manual step was
needed. The costs: a 4 KiB write takes 4 KiB of log as well as its data,
a delete 4 KiB of log, and up to 256 MiB here (at most 1/8 of the data
area) is held by deleted objects until the next checkpoint.

**A free-extent tree allocator, offline prototype.** nvosd finds free space
with a bitmap (one bit per 4 KiB block) and a next-fit scan; store-frag adds
separate areas for small and large writes and per-chunk summaries. The
prototype (on main e484287) keeps the bitmap and adds two trees of free
extents, by offset (to merge neighbours) and by (length, offset): a write
takes the smallest extent that fits (best fit); when none fits, the largest
one, for the fewest pieces. Main's 18 store tests pass on it. Compared
offline on the same operation sequences:

| Test | main (bitmap, next fit) | store-frag 88164a6 | free-extent tree |
|---|---|---|---|
| Aging at 80% full, disk reads per new large object, quarters 1-4 | 1.0, 3.0, 2.6, 3.1 | 1.0 throughout | 1.0 throughout |
| Aging at 95% full, same | 1.0, 5.0, 5.3, 6.0 | 1.0, 1.0, 1.2, 1.2 | 1.0 throughout |
| Aging at 95% full, CPU per write or delete, quarters 2-4 | 30-36 µs | 27-28 µs | 26-27 µs |
| Pre-fragmented: 1 MiB writes, pieces each, GB/s | 117, 1.02 | 116, 1.49 | 60, 1.83 |
| Pre-fragmented: 2 MiB writes, pieces each, GB/s | 233, 1.20 | 233, 1.51 | 119, 2.05 |
| Pre-fragmented: reading them, 1 MiB / 2 MiB, GB/s | 1.83 / 1.71 | 1.87 / 1.78 | 2.62 / 2.50 |

Aging: 1 GiB stores kept 80% or 95% full by random eviction while writing 4
times the data area, objects of 4 KiB (50% of them), 64 KiB (20%), 1 MiB
(20%) and 2 MiB (10%); after each quarter a checkpoint, then 64 recent large
objects read one at a time. Pre-fragmented: a store filled to 95% with 4 KiB
objects, 38% of them deleted at random, then 256 MiB of large writes at QD4.
Where free space is only small holes, taking the largest first halves the
pieces. Costs of the tree: two tree nodes per free extent (when free space is
in single blocks, about 100 bytes per free 4 KiB block, where the bitmap
takes a bit), and writes no longer move round the device as next fit does.
Final read throughput of the aged stores (3.8-5.3 GB/s at QD4) did not
follow the piece counts: a few pieces of hundreds of KiB cost the disk
little, but each costs the shard's thread an I/O. The prototype is a patch,
not committed.

Ported to store-frag (read-trial 454f65b), the tree alone broke store-frag's
separation of small and large writes: with small objects between large ones,
freed large objects leave runs too short for new ones
(`SmallWritesDoNotFragmentLargeSpace` failed). Combined with store-frag's
areas, keeping small writes in small chunks and giving large writes best fit
from the free extents outside them, it kept the areas but lost the gain on
fragmented space, where every chunk is small. The version that keeps both
has two sets of trees: free extents outside small chunks, tried first, and
all free extents, used when none outside fits (best fit), and for split
writes when the longest extent outside gives less than a 256 KiB piece.
read-trial's 24 store tests pass, and a debug check rebuilt the trees from
the bitmap after every change in them, and after every 512th change through
an aging run at 95% full, without a difference. Offline, against read-trial
as built:

| Test | read-trial | with the two trees |
|---|---|---|
| Aging at 95% full, disk reads per new large object, quarters 1-4 | 1.0, 1.1, 1.2, 1.2 | 1.0 throughout |
| Pre-fragmented: 1 MiB writes, pieces each, write / read GB/s | 117, 1.50 / 1.30 | 61, 1.98 / 1.85 |
| Pre-fragmented: 2 MiB writes, same | 234, 1.51 / 1.28 | 120, 1.97 / 1.84 |
| Pre-fragmented: CPU per 1 MiB / 2 MiB read | 0.69 / 1.39 ms | 0.49 / 0.99 ms |

The memory cost doubles: two tree nodes per free extent in each set. Not
measured on the cluster, whose fresh stores are mostly empty: every
allocator gives one piece per object there.

On the cluster (2026-12-18), an aging run in a size-3 pool with
`bench/kvcache/aging_client.py`: the same mix (4 KiB 50%, 64 KiB 20%, 1 MiB
20%, 2 MiB 10%), random eviction at a fixed live size, 8 threads, until twice
the live size was written; after each quarter, first reads of 96 large
objects written in it. Pass 1 on read-trial 454f65b (store-frag), 2,250 MiB
live, from 44% used; pass 2 on 6900e1a (the two trees), from 33% used after a
restart, so 2,920 MiB live to reach the same fill (88% at the end). Raw data
in `bench/kvcache/results/aging-cluster.jsonl.xz`.

| Quarter | puts GB/s, store-frag / trees | first reads GB/s | disk reads per large object |
|---|---|---|---|
| 1 | 1.52 / 1.60 | 0.61 / 6.10 | 1.38 / 1.31 |
| 2 | 1.59 / 1.65 | 6.26 / 5.22 | 1.28 / 1.48 |
| 3 | 0.92 / 0.89 | 6.89 / 6.37 | 1.07 / 1.04 |
| 4 | 0.73 / 0.72 | 6.97 / 6.87 | 1.12 / 1.07 |

Every disk read was 1 MiB in both passes: no large object was split, so
the allocators could not differ, and they did not (pass 1's first read in
quarter 1 includes one 210 ms outlier). The trees ran in the OSDs
under this load without an error. At this fill and churn store-frag does
not fragment; the trees' gain shows only on space already fragmented
(offline above). Two findings: deleted objects' space on an idle store
stays used until a commit starts a checkpoint or the OSD restarts (75% after
deleting the pool, 33% after a restart); and `ceph osd df` lags by seconds,
so a client-side fill guard needs margin.

### Single copy against MinIO, on the current build

MinIO keeps one copy, so its fair match is a size-1 pool. Rerun on
2026-12-18 on nvosd main 3e17a10 (allocator, read path, buffer pool, stored
crc, data cache and free-extent trees), same driver, 4 rounds of nvosd-1,
bluestore-1 and minio-1 (flushes removed). No OSD restarted. Raw data in
`bench/kvcache/results/storage-single-3e17a10.jsonl.xz`.

| Chunk | Backend | put, 1 client | put, 8 | first get, 1 | first get, 8 | repeat get, 8 | repeat get, 16 |
|---|---|---|---|---|---|---|---|
| 256 KiB | nvosd-1 | 1.12 (0.64-1.15), 4276 | 5.19 (4.28-5.39), 19809 | 0.99 (0.63-1.00), 3763 | 4.85 (3.99-5.28), 18495 | 10.97 (10.34-11.73), 41830 | 11.39 (10.67-11.61), 43431 |
| 256 KiB | bluestore-1 | 0.73 (0.59-0.74), 2767 | 3.94 (3.50-4.02), 15030 | 0.71 (0.64-0.73), 2724 | 3.52 (3.34-3.54), 13428 | 9.24 (9.16-9.69), 35240 | 10.97 (10.57-11.30), 41831 |
| 256 KiB | minio-1 | 0.31 (0.30-0.31), 1175 | 1.97 (1.90-2.01), 7526 | 0.47 (0.42-0.50), 1809 | 3.17 (3.08-3.20), 12087 | 4.46 (4.40-4.48), 17010 | 5.10 (5.03-5.14), 19447 |
| 1 MiB | nvosd-1 | 1.65 (1.48-1.90), 1573 | 4.55 (4.42-4.63), 4344 | 1.59 (1.26-1.82), 1515 | 5.84 (4.70-6.03), 5568 | 10.52 (10.14-10.98), 10032 | 8.95 (8.71-9.24), 8532 |
| 1 MiB | bluestore-1 | 1.27 (1.16-1.36), 1215 | 3.58 (3.24-3.95), 3418 | 1.12 (1.00-1.21), 1069 | 4.46 (4.39-4.49), 4253 | 11.00 (10.82-11.28), 10489 | 8.05 (7.94-8.09), 7677 |
| 1 MiB | minio-1 | 0.56 (0.56-0.57), 535 | 3.04 (3.02-3.06), 2897 | 1.08 (1.01-1.14), 1033 | 4.65 (1.55-4.80), 4439 | 7.35 (7.30-7.37), 7008 | 7.04 (7.00-7.09), 6712 |
| 2 MiB | nvosd-1 | 2.06 (1.99-2.11), 981 | 3.52 (3.35-3.61), 1680 | 2.06 (1.47-2.19), 982 | 5.41 (5.12-5.96), 2581 | 8.28 (7.89-8.46), 3949 | 7.96 (7.81-8.08), 3795 |
| 2 MiB | bluestore-1 | 1.40 (1.35-1.44), 668 | 3.20 (3.12-3.40), 1527 | 1.20 (1.09-1.25), 571 | 4.20 (3.94-4.34), 2001 | 7.76 (7.59-7.91), 3699 | 5.99 (5.90-6.04), 2856 |
| 2 MiB | minio-1 | 0.68 (0.68-0.69), 326 | 3.05 (3.01-3.09), 1452 | 1.42 (1.34-1.42), 676 | 6.06 (4.98-6.16), 2890 | 9.73 (9.66-9.89), 4640 | 8.90 (8.82-8.98), 4242 |

nvosd-1 is now ahead of minio-1 on every put and every single-client read,
and on 256 KiB and 1 MiB at 8 and 16 clients; minio-1 keeps first reads at
2 MiB with 8 clients (6.06 vs 5.41 GB/s), and its repeat reads at 2 MiB
(9.73 vs 8.28 GB/s, 8.90 vs 7.96 at 16). Repeat reads now come from
memory on both (0 bytes from disk); BlueStore still reads 15-21% of them
from disk. Against its own run on 27030b6, nvosd-1's repeat reads doubled
to tripled (4.97/5.57/3.78 -> 10.97/10.52/8.28 GB/s at 8 clients) and first
reads with 8 clients rose 14-49%.

So the put and large-read results below are for an aged, fragmented nvosd. A
store that only ever held large chunks should fragment far less and do better,
but that was not measured on a cluster. BlueStore's disk writes were small too
(about 12 KiB on average), yet it was twice as fast; it spreads the work over
more threads. The profiling scripts and the store benchmark are not in this
repository.

### End to end, on the current build

The vLLM + LMCache test of "Results: end to end", rerun on 2026-12-18 on
the nvosd branch crush-loc c0e5801 (main 7ea4cc1 with the idle checkpoint and
the crush location fixes; it has everything 3e17a10 has). Same model, setup
and prompts; one change to the driver: MinIO now starts on empty drives, as
the RADOS pools are purged, because chunks left from an earlier run with the
same seed turned its misses into hits. New: `--conc N` sends N different
prompts at once, as misses and then as hits, and times each request. Raw
data in `bench/kvcache/results/ttft-c0e5801.jsonl`. No OSD restarted. vLLM,
LMCache and the driver ran on CPUs 0-1 and 8-15, away from the nvosd OSDs
(2-7). localceph's four containers were up throughout, idle.

Median time to first token in ms, per request:

| Prompt | At once | Backend | Miss (prefill) | First hit | Repeat hits | Samples |
|---|---|---|---|---|---|---|
| 4096 | 1 | none | 296 |  |  | 3 / 0 / 0 |
| 4096 | 1 | ram | 300 | 22 | 19 | 3 / 3 / 12 |
| 4096 | 1 | nvosd-3 | 302 | **64** | **55** | 3 / 3 / 12 |
| 4096 | 1 | bluestore-3 | 302 | 77 | 61 | 3 / 3 / 12 |
| 4096 | 1 | minio-ec | 302 | 69 | 57 | 3 / 3 / 12 |
| 4096 | 1 | nvosd-1 | 302 | **62** | **55** | 3 / 3 / 12 |
| 4096 | 1 | bluestore-1 | 301 | 78 | 60 | 3 / 3 / 12 |
| 4096 | 1 | minio-1 | 302 | 68 | 56 | 3 / 3 / 12 |
| 4096 | 1 | nvosd-3+split | 302 | **49** | **39** | 3 / 3 / 12 |
| 4096 | 1 | bluestore-3+split | 302 | 52 | 40 | 3 / 3 / 12 |
| 4096 | 1 | nvosd-1+split | 301 | **49** | **40** | 3 / 3 / 12 |
| 4096 | 1 | bluestore-1+split | 301 | 55 | 41 | 3 / 3 / 12 |
| 16384 | 1 | none | 1565 |  |  | 2 / 0 / 0 |
| 16384 | 1 | ram | 1572 | 34 | 32 | 2 / 2 / 8 |
| 16384 | 1 | nvosd-3 | 1578 | **177** | **159** | 2 / 2 / 8 |
| 16384 | 1 | bluestore-3 | 1578 | 208 | 194 | 2 / 2 / 8 |
| 16384 | 1 | minio-ec | 1577 | 205 | 172 | 2 / 2 / 8 |
| 16384 | 1 | nvosd-1 | 1574 | 224 (182, 265) | **159** | 2 / 2 / 8 |
| 16384 | 1 | bluestore-1 | 1628 | 207 | 193 | 2 / 2 / 8 |
| 16384 | 1 | minio-1 | 1581 | 205 | 172 | 2 / 2 / 8 |
| 16384 | 1 | nvosd-3+split | 1578 | **138** | **92** | 2 / 2 / 8 |
| 16384 | 1 | bluestore-3+split | 1574 | 147 | 142 | 2 / 2 / 8 |
| 16384 | 1 | nvosd-1+split | 1574 | **133** | **95** | 2 / 2 / 8 |
| 16384 | 1 | bluestore-1+split | 1574 | 148 | 142 | 2 / 2 / 8 |
| 4096 | 4 | ram | 743 | 39 | 37 | 12 / 12 / 48 |
| 4096 | 4 | nvosd-3 | 748 | **148** | **140** | 12 / 12 / 48 |
| 4096 | 4 | bluestore-3 | 746 | 176 | 172 | 12 / 12 / 48 |
| 4096 | 4 | minio-ec | 762 | 219 | 181 | 12 / 12 / 48 |
| 4096 | 4 | nvosd-1 | 747 | **147** | **145** | 12 / 12 / 48 |
| 4096 | 4 | bluestore-1 | 751 | 173 | 174 | 12 / 12 / 48 |
| 4096 | 4 | minio-1 | 761 | 214 | 178 | 12 / 12 / 48 |
| 2048 | 8 | ram | 635 | 47 | 46 | 24 / 24 / 96 |
| 2048 | 8 | nvosd-3 | 639 | **156** | **142** | 24 / 24 / 96 |
| 2048 | 8 | bluestore-3 | 636 | 203 | 169 | 24 / 24 / 96 |
| 2048 | 8 | minio-ec | 653 | 223 | 194 | 24 / 24 / 96 |
| 2048 | 8 | nvosd-1 | 638 | **144** | **143** | 24 / 24 / 96 |
| 2048 | 8 | bluestore-1 | 636 | 211 | 173 | 24 / 24 / 96 |
| 2048 | 8 | minio-1 | 647 | 220 | 193 | 24 / 24 / 96 |
| 2048 | 8 | nvosd-3+split | 639 | **131** | **100** | 24 / 24 / 96 |
| 2048 | 8 | bluestore-3+split | 637 | 145 | 117 | 24 / 24 / 96 |

**nvosd is now the fastest store end to end.** It was the slowest on
27030b6:

- One prompt of 16k tokens, first hit, size 3: 279 -> 177 ms (BlueStore
  208, MinIO 205). With 1 MiB objects: 188 -> 138 ms (BlueStore 147), and
  repeat hits 92 ms, from nvosd's data cache, against 142 for BlueStore.
- Several prompts at once, where a serving engine spends its time: with 4
  prompts of 4k tokens, 148 ms a request against 173-176 for BlueStore and
  214-219 for MinIO; with 8 of 2k tokens, 144-156 ms against 203-211 and
  220-223. Every request of a batch loads 144 or 72 MiB, so 4 or 8 requests
  load 576 MiB at once, as one 16k prompt does.
- Hits stay 4-12 times faster than the prefill they replace (1.57 s at 16k;
  0.64-0.75 s per request for a batch).
- At 4k tokens, one at a time, the backends are close: 62-78 ms for a
  first hit (49-55 with 1 MiB objects), as the load is small next to vLLM's
  own work.

Notes:
- nvosd-1's 224 ms at 16k is the median of two first hits, 182 and 265 ms;
  its repeats (159) match nvosd-3. Every 1 MiB-object backend had one
  repeat of 134-154 ms at 4k, and several runs one batch of 250-320 ms; the
  medians are not moved by them.
- In 4 of the 48 batches (with `ram` as well as MinIO) a hit gave a first
  token different from its miss: a batch is not computed exactly as the same
  requests in another batch. One at a time, every hit gave the miss's token.
  All hits covered the whole prompt.
- `ram` (LMCache's own memory) stays 3-4 times faster than any store: a real
  deployment keeps it in front, and the store serves what does not fit.

### nvstore: nvosd's store under Ceph's own OSD

nvstore (branch nvosd/nvstore-design, docs/NVSTORE.md there) runs nvosd's
store as an ObjectStore backend of the stock ceph-osd, so the OSD keeps
all of Ceph's features. Measured on 2026-12-21 with the same driver, model,
prompts and seed as above, on three clusters made one after the other by
that branch's `scripts/nvstore-cluster.sh`, each with one monitor, one
manager and **one OSD** (8 GiB image file on the same NVMe drive; nvstore
on a zero-filled one) and a size-1 pool: nvstore (one shard), BlueStore,
and nvosd-osd (one core). The cluster on CPUs 2-7, vLLM, LMCache and the
driver on 0-1 and 8-15. Backends given as `nvstore-1=rados:kv1` (a pool
of `$KV_CEPH_CONF`'s cluster). Raw data in
`bench/kvcache/results/ttft-nvstore.jsonl`. MinIO was not rerun.

Median time to first token in ms, per request:

| Prompt | At once | Backend | Miss (prefill) | First hit | Repeat hits |
|---|---|---|---|---|---|
| 4096 | 1 | none | 295 | | |
| 4096 | 1 | ram | 299 | 22 | 19 |
| 4096 | 1 | nvstore-1 | 302 | **67** | **57** |
| 4096 | 1 | bluestore-1 | 301 | 78 | 61 |
| 4096 | 1 | nvosd-1 | 302 | 69 | 60 |
| 4096 | 1 | nvstore-1+split | 301 | **57** | **46** |
| 4096 | 1 | bluestore-1+split | 302 | 58 | 49 |
| 4096 | 1 | nvosd-1+split | 302 | 61 | 48 |
| 16384 | 1 | none | 1565 | | |
| 16384 | 1 | ram | 1573 | 34 | 32 |
| 16384 | 1 | nvstore-1 | 1578 | **208** | **187** |
| 16384 | 1 | bluestore-1 | 1576 | 216 | 197 |
| 16384 | 1 | nvosd-1 | 1577 | 226 | 191 |
| 16384 | 1 | nvstore-1+split | 1574 | **152** | 146 |
| 16384 | 1 | bluestore-1+split | 1578 | 157 | **144** |
| 16384 | 1 | nvosd-1+split | 1578 | 189 | 172 |
| 4096 | 4 | nvstore-1 | 749 | 143 | **140** |
| 4096 | 4 | bluestore-1 | 749 | 167 | 162 |
| 4096 | 4 | nvosd-1 | 751 | **141** | 148 |
| 2048 | 8 | nvstore-1 | 638 | 141 | **137** |
| 2048 | 8 | bluestore-1 | 643 | 160 | 143 |
| 2048 | 8 | nvosd-1 | 636 | **140** | 142 |

Samples as in the table above (one at a time: 3 or 2 prompts, 12 or 8
repeat hits; at once: 12 or 24 requests per column). Every hit covered
the whole prompt and gave the miss's first token.

- **nvstore keeps nvosd's lead where it counts.** With 4 prompts at
  once, 143 ms a request against 167 for BlueStore (14% less), level
  with nvosd-osd (141); with 8, 141 against 160. One at a time, it is
  the fastest of the three or level with BlueStore (16k with 1 MiB
  objects: 152 vs 157 first hit, 146 vs 144 repeat).
- **nvstore is level with or faster than nvosd-osd** here, though both
  serve from one core: Ceph's OSD layer does not cost the KV cache's
  large reads. nvosd-osd with 1 MiB objects at 16k (189 ms) is the
  outlier; with 2 cores and 3 OSDs it was 133-138 ms above.
- The gaps are smaller than on the 3-OSD cluster above (one OSD, one
  copy, a small cluster): these rows are for comparing the three stores
  with each other, not with the tables before.

### FlashStore (croit), lab build, on the same one-OSD shape

croit's FlashStore is a Rust OSD with the same aim as nvosd. Its released
packages (preview of 2026-12-01) only store data through SPDK on a whole
NVMe drive, and this host's only drive holds the system, so it was built
from croit's public source (commit 77f3aec) with the `lab` feature, which
adds a file device. Measured on 2026-12-21 like the nvstore section
above: one monitor and manager of the same Ceph build, **one FlashStore
OSD** with one store shard on one core (CPU 2; its other threads on 3-7),
an 8 GiB zero-filled image prepared with `--no-discard`, a size-1 pool.
Raw data in `bench/kvcache/results/ttft-flashstore.jsonl`; the other
columns are the nvstore section's.

Median time to first token in ms, per request (first hit / repeat hits):

| Prompt | At once | FlashStore | nvstore | BlueStore | nvosd-osd |
|---|---|---|---|---|---|
| 4096 | 1 | 86 / 66 | **67** / **57** | 78 / 61 | 69 / 60 |
| 4096, 1 MiB objects | 1 | 85 / 50 | **57** / **46** | 58 / 49 | 61 / 48 |
| 16384 | 1 | 262 / 206 | **208** / **187** | 216 / 197 | 226 / 191 |
| 16384, 1 MiB objects | 1 | 278 / **130** | **152** / 146 | 157 / 144 | 189 / 172 |
| 4096 | 4 | 265 / 154 | 143 / **140** | 167 / 162 | **141** / 148 |
| 2048 | 8 | 223 / 159 | 141 / **137** | 160 / 143 | **140** / 142 |

FlashStore's lab build is slower on first hits, by about half again with
several prompts at once, and level or ahead on repeat hits of 1 MiB
objects. That is its file device rather than its design: the device
runs every read and write synchronously on the OSD's core through the
page cache (so repeated reads come from RAM, and first reads and writes
stall the core) and completes writes after one `fdatasync` per batch.
croit's production paths (SPDK, or io_uring on a raw NVMe device) could
not run here, so **these numbers say nothing about FlashStore on its own
hardware**; they show only that it runs as a drop-in OSD under a stock
Ceph v21.2.0 monitor and serves an LMCache KV cache correctly (every hit
gave the same first token as the miss).

## Method

Host: Ryzen 7 7700X (8 cores, 16 threads), 61 GiB RAM, one Samsung 990 PRO
2 TB, RTX 5070 Ti 16 GB. Servers and clients share the host, the disk and the
loopback network.

| Backend | What it is | Copies |
|---|---|---|
| nvosd-3, nvosd-1 | 3 OSDs, 2 cores each, pinned to CPUs 2-7, epoll; no flushes ("lab") | pool size 3, 1 |
| bluestore-3, bluestore-1 | 3 OSDs of Ceph v21.2.0 in containers, not pinned; fsync disabled | pool size 3, 1 |
| minio-ec | 1 server, 4 drive directories on the same disk, EC 2+2, flushes removed | 2x space, survives 2 drives |
| minio-1 | 1 server, 1 drive directory, flushes removed | none |
| minio-ec-sync, minio-1-sync | the same with MinIO as released (puts only) | as above |

### Workload

`bench/kvcache/kvbench.py`. A chunk's key is a hash of its prompt up to and
including that chunk. Each chunk is written once and read many times. Chunks
are 256 KiB, 1 MiB and 2 MiB; the dataset is 512 MiB for each size, deleted
before the next.

- *put*: all chunks, 8 clients (1 client: 64-128 chunks).
- *first get*: each chunk read once after it was written. The servers' I/O
  counters confirm that these come from disk on every backend.
- *repeat get*: random chunks, popularity 1/rank. BlueStore serves about 70-80%
  of these from its cache and MinIO all of them from the page cache; nvosd
  none.
- *prefix load*: all chunks of a prompt, one client, 16 requests in flight.

Four rounds, in a different backend order each time. Percentiles are over all
requests of all rounds; throughput is the median round. No OSD restarted in
between (checked), and the cluster's other user kept off it meanwhile.

### How chunk sizes relate to tokens

One token of KV is `2 x layers x KV heads x head size x 2` bytes (fp16):
128 KiB for Llama-3.1-8B, 36 KiB for Qwen2.5-3B. So 256 tokens of an 8B model
are 32 MiB, and **1 MiB is one layer of them**. Chunks of 256 KiB to 2 MiB
therefore mean storage per layer (or a much smaller or compressed KV), not
whole chunks. Both readings are covered:

- 16 and 64 chunks: a 4k and a 16k prompt with one object per 256 tokens.
- 512 chunks of 1 MiB: the full KV (512 MiB) of a 4k prompt of Llama-3.1-8B.
  The 16k prompt (2 GiB) does not fit on the test OSDs.

### What makes the comparison fair, and what does not

- **Flushes.** The BlueStore OSDs run with fsync disabled and nvosd issues no
  flushes, so MinIO's were removed too (`build-minio.sh` drops its fdatasync
  and O_DSYNC; checked with strace). This stands for a drive with power-loss
  protection. The 990 PRO has none, and there the released MinIO has 5 to 40
  times the median put latency; the OSDs would pay for flushes as well.
- **Redundancy.** minio-1 has none, so it belongs with the size-1 pools.
  minio-ec belongs with the size-3 pools, but it writes 2 bytes per byte where
  they write 3.
- **Client.** The same Python client, in the same container, for every backend.
  RADOS goes through librados (C++, checksums its messages, returns a new buffer),
  S3 through a small HTTP client (signed requests, unsigned payload, reused
  buffer). The client's CPU time is in the last table.
- **CPU.** nvosd is limited to 6 pinned threads. BlueStore and MinIO may use
  the whole host.

## Results: storage

Prefix loads, first read, median ms (all samples in the full tables):

| Prefix | nvosd-3 | bluestore-3 | minio-ec | nvosd-1 | bluestore-1 | minio-1 |
|---|---|---|---|---|---|---|
| 16 x 256 KiB | 1.1 | 1.3 | 2.7 | 1.0 | 1.3 | 2.4 |
| 64 x 256 KiB | 3.3 | 3.8 | 11.0 | 3.5 | 3.8 | 9.3 |
| 16 x 1 MiB | 4.7 | 4.1 | 4.2 | 4.2 | 4.0 | 4.0 |
| 64 x 1 MiB | 16.7 | 13.2 | 16.8 | 16.6 | 12.6 | 15.6 |
| 512 x 1 MiB | 117.3 | 101.0 | 124.2 | 110.4 | 98.8 | 116.7 |
| 16 x 2 MiB | 10.1 | 7.8 | 6.4 | 10.0 | 8.3 | 6.6 |
| 64 x 2 MiB | 44.0 | 30.7 | 33.1 | 40.4 | 30.6 | 32.1 |

Loading the whole 512 MiB takes 99-124 ms on every backend, 4.3-5.4 GB/s.
By extrapolation the 2 GiB of a 16k prompt would take about 0.4 s on BlueStore
and 0.44-0.50 s on nvosd and MinIO. At 1 MiB the backends are close (within
about a third); at 2 MiB nvosd is up to 60% slower than the best.

MinIO is the slowest at 256 KiB, where it also uses by far the most CPU, and
the fastest reader at 2 MiB. With 8 clients its erasure-coded puts are about
twice as fast as nvosd's replicated ones at 1 and 2 MiB (and level at 256 KiB),
with a third fewer bytes written; with 1 client nvosd is faster.

### All tables

**Latency, ms, p50 / p99**

| Chunk | Backend | put, 1 client | put, 8 | first get, 1 | first get, 8 | repeat get, 1 | repeat get, 8 | repeat get, 16 |
|---|---|---|---|---|---|---|---|---|
| 256 KiB | nvosd-3 | 0.37 / 1.34 | 1.09 / 11.54 | 0.26 / 0.80 | 0.41 / 2.09 | 0.26 / 0.83 | 0.39 / 1.23 | 0.61 / 2.49 |
| 256 KiB | bluestore-3 | 0.54 / 1.25 | 1.28 / 3.45 | 0.33 / 0.89 | 0.54 / 2.05 | 0.12 / 0.46 | 0.17 / 0.67 | 0.31 / 1.04 |
| 256 KiB | minio-ec | 1.13 / 3.08 | 2.13 / 5.92 | 0.56 / 1.10 | 0.83 / 2.50 | 0.37 / 0.78 | 0.64 / 2.05 | 1.19 / 4.62 |
| 256 KiB | nvosd-1 | 0.22 / 1.58 | 0.34 / 7.20 | 0.27 / 1.26 | 0.40 / 1.75 | 0.26 / 0.85 | 0.38 / 1.23 | 0.56 / 2.69 |
| 256 KiB | bluestore-1 | 0.33 / 1.22 | 0.49 / 1.89 | 0.31 / 1.02 | 0.52 / 1.40 | 0.12 / 0.46 | 0.17 / 0.67 | 0.31 / 1.09 |
| 256 KiB | minio-1 | 0.83 / 1.06 | 0.96 / 2.39 | 0.54 / 0.71 | 0.63 / 1.67 | 0.33 / 0.48 | 0.44 / 1.10 | 0.70 / 2.72 |
| 256 KiB | minio-ec-sync | 13.91 / 22.32 | 39.21 / 78.75 |  |  |  |  |  |
| 256 KiB | minio-1-sync | 11.06 / 17.18 | 39.41 / 60.38 |  |  |  |  |  |
| 1 MiB | nvosd-3 | 1.78 / 4.53 | 8.44 / 18.04 | 0.63 / 2.36 | 1.60 / 5.04 | 0.60 / 1.74 | 1.46 / 4.19 | 2.83 / 15.23 |
| 1 MiB | bluestore-3 | 1.22 / 3.47 | 4.43 / 13.62 | 0.97 / 1.87 | 1.63 / 3.92 | 0.27 / 1.08 | 0.62 / 2.17 | 1.91 / 5.01 |
| 1 MiB | minio-ec | 2.32 / 4.51 | 4.12 / 8.69 | 0.92 / 2.74 | 1.67 / 3.75 | 0.61 / 1.08 | 1.15 / 2.88 | 2.25 / 6.36 |
| 1 MiB | nvosd-1 | 0.55 / 2.92 | 1.43 / 10.96 | 0.61 / 2.43 | 1.52 / 4.40 | 0.58 / 1.61 | 1.41 / 3.50 | 2.58 / 10.92 |
| 1 MiB | bluestore-1 | 0.73 / 2.24 | 2.00 / 3.94 | 0.88 / 1.82 | 1.52 / 4.19 | 0.27 / 1.07 | 0.62 / 2.15 | 1.94 / 5.02 |
| 1 MiB | minio-1 | 1.81 / 2.44 | 2.49 / 3.96 | 0.94 / 1.89 | 1.57 / 4.00 | 0.61 / 1.07 | 1.06 / 2.79 | 2.13 / 5.76 |
| 1 MiB | minio-ec-sync | 24.99 / 36.13 | 69.66 / 129.28 |  |  |  |  |  |
| 1 MiB | minio-1-sync | 14.28 / 21.14 | 35.34 / 60.20 |  |  |  |  |  |
| 2 MiB | nvosd-3 | 2.42 / 4.68 | 13.54 / 28.76 | 1.03 / 3.04 | 3.74 / 10.49 | 1.04 / 2.40 | 3.83 / 9.21 | 7.50 / 35.76 |
| 2 MiB | bluestore-3 | 2.26 / 5.92 | 8.74 / 20.32 | 1.71 / 3.54 | 3.38 / 7.15 | 0.52 / 2.00 | 1.93 / 5.03 | 5.21 / 12.59 |
| 2 MiB | minio-ec | 4.09 / 6.73 | 6.83 / 15.26 | 1.34 / 2.74 | 2.52 / 5.87 | 0.92 / 1.49 | 1.71 / 3.83 | 3.66 / 8.52 |
| 2 MiB | nvosd-1 | 0.96 / 2.71 | 3.81 / 15.97 | 1.04 / 2.80 | 3.94 / 9.82 | 1.07 / 2.44 | 4.26 / 9.40 | 7.45 / 32.95 |
| 2 MiB | bluestore-1 | 1.31 / 5.23 | 4.21 / 9.50 | 1.58 / 2.96 | 3.29 / 6.81 | 0.51 / 2.00 | 1.96 / 4.95 | 5.24 / 12.42 |
| 2 MiB | minio-1 | 2.96 / 3.72 | 4.74 / 7.55 | 1.37 / 2.65 | 2.53 / 5.58 | 0.93 / 1.46 | 1.64 / 3.78 | 3.52 / 7.84 |
| 2 MiB | minio-ec-sync | 26.26 / 38.11 | 86.23 / 137.05 |  |  |  |  |  |
| 2 MiB | minio-1-sync | 14.97 / 21.57 | 45.89 / 64.11 |  |  |  |  |  |

**Throughput, GB/s median (min-max of rounds), ops/s**

| Chunk | Backend | put, 1 client | put, 8 | first get, 1 | first get, 8 | repeat get, 8 | repeat get, 16 |
|---|---|---|---|---|---|---|---|
| 256 KiB | nvosd-3 | 0.65 (0.63-0.67), 2463 | 0.74 (0.64-1.04), 2816 | 0.94 (0.93-0.96), 3572 | 4.23 (3.42-4.67), 16145 | 4.87 (4.83-5.04), 18568 | 5.74 (5.69-6.00), 21904 |
| 256 KiB | bluestore-3 | 0.45 (0.43-0.47), 1710 | 1.50 (1.48-1.52), 5732 | 0.76 (0.63-0.76), 2891 | 3.34 (2.98-3.53), 12733 | 8.79 (8.50-8.92), 33525 | 10.92 (10.73-11.03), 41639 |
| 256 KiB | minio-ec | 0.21 (0.21-0.21), 805 | 0.83 (0.79-0.85), 3153 | 0.46 (0.43-0.48), 1763 | 2.19 (2.13-2.28), 8372 | 2.86 (2.84-2.86), 10903 | 2.83 (2.81-2.85), 10802 |
| 256 KiB | nvosd-1 | 0.98 (0.71-1.05), 3744 | 4.99 (2.33-5.50), 19052 | 0.85 (0.73-0.95), 3242 | 4.27 (4.21-4.91), 16270 | 4.97 (4.86-5.15), 18960 | 5.84 (5.62-6.00), 22264 |
| 256 KiB | bluestore-1 | 0.70 (0.63-0.77), 2684 | 3.67 (3.51-3.82), 13994 | 0.75 (0.64-0.82), 2851 | 3.60 (3.40-3.78), 13751 | 8.78 (8.66-8.95), 33499 | 10.82 (10.69-10.92), 41281 |
| 256 KiB | minio-1 | 0.31 (0.31-0.31), 1184 | 1.94 (1.87-2.04), 7412 | 0.47 (0.47-0.49), 1791 | 3.12 (3.01-3.19), 11905 | 4.38 (4.33-4.44), 16704 | 4.83 (4.72-4.88), 18429 |
| 256 KiB | minio-ec-sync | 0.02 (0.02-0.02), 69 | 0.05 (0.04-0.06), 191 |  |  |  |  |
| 256 KiB | minio-1-sync | 0.02 (0.02-0.02), 84 | 0.05 (0.04-0.06), 195 |  |  |  |  |
| 1 MiB | nvosd-3 | 0.57 (0.52-0.63), 540 | 0.92 (0.86-1.01), 881 | 1.42 (1.32-1.60), 1356 | 4.40 (3.11-4.85), 4199 | 5.14 (4.63-5.52), 4900 | 4.80 (4.45-4.89), 4577 |
| 1 MiB | bluestore-3 | 0.75 (0.70-0.81), 720 | 1.68 (1.67-1.70), 1602 | 0.99 (0.95-1.05), 943 | 4.42 (4.30-4.51), 4213 | 10.21 (10.12-10.32), 9737 | 7.86 (7.69-7.98), 7492 |
| 1 MiB | minio-ec | 0.43 (0.42-0.44), 414 | 1.82 (1.78-1.88), 1740 | 1.09 (1.04-1.10), 1035 | 4.58 (4.38-4.71), 4368 | 6.66 (6.53-6.81), 6354 | 6.53 (6.43-6.61), 6224 |
| 1 MiB | nvosd-1 | 1.15 (1.00-1.38), 1095 | 2.41 (2.22-2.65), 2301 | 1.40 (1.33-1.79), 1338 | 4.76 (4.10-4.97), 4542 | 5.57 (5.15-5.63), 5315 | 5.10 (4.81-5.30), 4862 |
| 1 MiB | bluestore-1 | 1.21 (1.13-1.30), 1150 | 3.57 (3.33-4.00), 3404 | 1.10 (1.04-1.25), 1048 | 4.85 (4.07-5.09), 4628 | 10.19 (9.98-10.58), 9717 | 7.84 (7.60-7.93), 7473 |
| 1 MiB | minio-1 | 0.56 (0.55-0.57), 534 | 3.01 (2.85-3.07), 2868 | 1.04 (1.04-1.06), 994 | 4.81 (4.39-4.92), 4590 | 7.15 (7.12-7.30), 6814 | 6.87 (6.86-6.96), 6549 |
| 1 MiB | minio-ec-sync | 0.04 (0.04-0.04), 39 | 0.10 (0.09-0.12), 100 |  |  |  |  |
| 1 MiB | minio-1-sync | 0.07 (0.07-0.07), 70 | 0.21 (0.18-0.24), 200 |  |  |  |  |
| 2 MiB | nvosd-3 | 0.79 (0.73-0.90), 376 | 1.12 (1.10-1.17), 536 | 1.88 (1.61-1.96), 894 | 3.45 (3.18-3.68), 1643 | 4.05 (3.99-4.26), 1933 | 3.98 (3.94-4.02), 1896 |
| 2 MiB | bluestore-3 | 0.81 (0.72-0.87), 387 | 1.67 (1.59-1.72), 795 | 1.16 (1.02-1.20), 553 | 4.34 (4.15-4.45), 2069 | 7.57 (7.41-7.68), 3611 | 5.92 (5.78-5.97), 2823 |
| 2 MiB | minio-ec | 0.49 (0.47-0.51), 233 | 2.15 (2.02-2.24), 1025 | 1.47 (1.44-1.62), 703 | 5.86 (5.69-5.91), 2794 | 9.09 (8.99-9.14), 4335 | 8.38 (8.35-8.52), 3998 |
| 2 MiB | nvosd-1 | 1.58 (1.20-1.81), 751 | 2.52 (2.44-2.96), 1204 | 1.86 (1.41-1.91), 888 | 3.62 (3.52-3.86), 1724 | 3.78 (3.68-4.35), 1804 | 3.75 (3.71-4.10), 1788 |
| 2 MiB | bluestore-1 | 1.24 (1.05-1.43), 592 | 3.20 (3.09-3.29), 1528 | 1.25 (1.15-1.38), 598 | 4.45 (4.29-4.65), 2122 | 7.55 (7.49-7.63), 3598 | 5.93 (5.79-5.98), 2825 |
| 2 MiB | minio-1 | 0.69 (0.68-0.70), 328 | 2.99 (2.97-3.02), 1428 | 1.49 (1.44-1.56), 709 | 5.88 (5.33-5.98), 2806 | 9.53 (9.46-9.57), 4543 | 8.77 (8.69-8.83), 4181 |
| 2 MiB | minio-ec-sync | 0.07 (0.07-0.08), 36 | 0.19 (0.14-0.23), 89 |  |  |  |  |
| 2 MiB | minio-1-sync | 0.14 (0.13-0.14), 66 | 0.35 (0.31-0.39), 168 |  |  |  |  |

**Prefix load, ms, median / worst (samples)**

| Chunk | Backend | 16 chunks, first | 64 chunks, first | 512 chunks, first | 16, repeat | 64, repeat |
|---|---|---|---|---|---|---|
| 256 KiB | nvosd-3 | 1.1 / 2.9 (128) | 3.3 / 6.6 (32) |  | 1.0 / 7.1 (5403) | 3.1 / 12.4 (1800) |
| 256 KiB | bluestore-3 | 1.3 / 2.7 (128) | 3.8 / 8.9 (32) |  | 1.1 / 6.6 (5169) | 3.3 / 7.3 (1771) |
| 256 KiB | minio-ec | 2.7 / 5.8 (128) | 11.0 / 15.3 (32) |  | 2.6 / 6.2 (2165) | 10.5 / 16.8 (559) |
| 256 KiB | nvosd-1 | 1.0 / 6.0 (128) | 3.5 / 7.0 (32) |  | 1.0 / 6.4 (5585) | 3.0 / 10.4 (1879) |
| 256 KiB | bluestore-1 | 1.3 / 2.9 (128) | 3.8 / 6.7 (32) |  | 1.1 / 4.7 (5138) | 3.3 / 7.4 (1780) |
| 256 KiB | minio-1 | 2.4 / 4.9 (128) | 9.3 / 12.3 (32) |  | 2.4 / 5.6 (2461) | 9.3 / 15.2 (632) |
| 1 MiB | nvosd-3 | 4.7 / 8.6 (32) | 16.7 / 22.2 (8) | 117.3 / 123.9 (4) | 4.5 / 8.8 (1258) | 15.7 / 22.4 (378) |
| 1 MiB | bluestore-3 | 4.1 / 7.0 (32) | 13.2 / 19.6 (8) | 101.0 / 103.3 (4) | 3.4 / 7.8 (1753) | 10.5 / 15.0 (561) |
| 1 MiB | minio-ec | 4.2 / 10.7 (32) | 16.8 / 21.1 (8) | 124.2 / 130.6 (4) | 3.3 / 9.0 (1724) | 13.2 / 20.5 (438) |
| 1 MiB | nvosd-1 | 4.2 / 7.2 (32) | 16.6 / 17.6 (8) | 110.4 / 120.5 (4) | 4.2 / 7.9 (1403) | 13.9 / 20.7 (429) |
| 1 MiB | bluestore-1 | 4.0 / 9.8 (32) | 12.6 / 16.3 (8) | 98.8 / 106.5 (4) | 3.2 / 7.1 (1820) | 10.5 / 15.3 (574) |
| 1 MiB | minio-1 | 4.0 / 10.7 (32) | 15.6 / 22.3 (8) | 116.7 / 127.3 (4) | 3.1 / 9.0 (1792) | 12.6 / 20.5 (462) |
| 2 MiB | nvosd-3 | 10.1 / 17.3 (16) | 44.0 / 50.3 (4) |  | 10.1 / 17.3 (578) | 38.2 / 46.2 (158) |
| 2 MiB | bluestore-3 | 7.8 / 15.9 (16) | 30.7 / 33.4 (4) |  | 6.4 / 11.3 (932) | 22.3 / 30.1 (268) |
| 2 MiB | minio-ec | 6.4 / 18.5 (16) | 33.1 / 33.7 (4) |  | 4.5 / 15.1 (1247) | 18.6 / 30.8 (314) |
| 2 MiB | nvosd-1 | 10.0 / 18.0 (16) | 40.4 / 43.9 (4) |  | 9.6 / 18.0 (607) | 35.7 / 44.9 (169) |
| 2 MiB | bluestore-1 | 8.3 / 13.9 (16) | 30.6 / 32.6 (4) |  | 6.4 / 12.1 (936) | 21.8 / 27.7 (274) |
| 2 MiB | minio-1 | 6.6 / 17.6 (16) | 32.1 / 33.2 (4) |  | 4.4 / 14.9 (1286) | 18.0 / 30.1 (326) |

**Bytes from disk per byte served (gets) or written per byte put**

| Chunk | Backend | put, 8 | first get, 8 | 64-chunk prefix, first | repeat get, 8 |
|---|---|---|---|---|---|
| 256 KiB | nvosd-3 | 3.05 | 1.00 | 1.00 | 1.00 |
| 256 KiB | bluestore-3 | 3.05 | 1.00 | 1.00 | 0.19 |
| 256 KiB | minio-ec | 2.06 | 2.00 | 2.00 | 0.00 |
| 256 KiB | nvosd-1 | 1.02 | 1.00 | 1.00 | 1.00 |
| 256 KiB | bluestore-1 | 1.02 | 1.00 | 1.00 | 0.19 |
| 256 KiB | minio-1 | 1.03 | 1.02 | 1.02 | 0.00 |
| 256 KiB | minio-ec-sync | 2.06 |  |  |  |
| 256 KiB | minio-1-sync | 1.03 |  |  |  |
| 1 MiB | nvosd-3 | 3.02 | 1.00 | 1.00 | 1.00 |
| 1 MiB | bluestore-3 | 3.02 | 1.00 | 1.00 | 0.23 |
| 1 MiB | minio-ec | 2.03 | 1.01 | 1.01 | 0.00 |
| 1 MiB | nvosd-1 | 1.00 | 1.00 | 1.00 | 1.00 |
| 1 MiB | bluestore-1 | 1.01 | 1.00 | 1.00 | 0.24 |
| 1 MiB | minio-1 | 1.01 | 1.00 | 1.00 | 0.00 |
| 1 MiB | minio-ec-sync | 2.03 |  |  |  |
| 1 MiB | minio-1-sync | 1.01 |  |  |  |
| 2 MiB | nvosd-3 | 3.01 | 1.00 | 1.00 | 1.00 |
| 2 MiB | bluestore-3 | 3.01 | 1.00 | 1.00 | 0.29 |
| 2 MiB | minio-ec | 2.02 | 1.00 | 1.00 | 0.00 |
| 2 MiB | nvosd-1 | 1.00 | 1.00 | 1.00 | 1.00 |
| 2 MiB | bluestore-1 | 1.00 | 1.00 | 1.00 | 0.27 |
| 2 MiB | minio-1 | 1.00 | 1.00 | 1.00 | 0.00 |
| 2 MiB | minio-ec-sync | 2.02 |  |  |  |
| 2 MiB | minio-1-sync | 1.00 |  |  |  |

**CPU seconds per GB, servers + client**

| Chunk | Backend | put, 8 | first get, 8 | repeat get, 8 |
|---|---|---|---|---|
| 256 KiB | nvosd-3 | 2.66 + 0.76 | 0.37 + 0.79 | 0.33 + 0.29 |
| 256 KiB | bluestore-3 | 3.99 + 0.86 | 0.93 + 0.88 | 0.46 + 0.34 |
| 256 KiB | minio-ec | 11.43 + 1.59 | 3.22 + 0.90 | 2.95 + 0.79 |
| 256 KiB | nvosd-1 | 0.47 + 0.60 | 0.34 + 0.81 | 0.32 + 0.29 |
| 256 KiB | bluestore-1 | 1.17 + 0.64 | 0.88 + 0.84 | 0.46 + 0.34 |
| 256 KiB | minio-1 | 3.82 + 0.86 | 1.39 + 0.66 | 1.47 + 0.62 |
| 256 KiB | minio-ec-sync | 12.22 + 1.74 |  |  |
| 256 KiB | minio-1-sync | 5.51 + 1.77 |  |  |
| 1 MiB | nvosd-3 | 2.61 + 0.86 | 0.46 + 0.83 | 0.40 + 0.32 |
| 1 MiB | bluestore-3 | 3.57 + 1.06 | 0.79 + 0.84 | 0.39 + 0.34 |
| 1 MiB | minio-ec | 4.51 + 0.78 | 1.45 + 0.52 | 1.14 + 0.43 |
| 1 MiB | nvosd-1 | 0.66 + 0.69 | 0.48 + 0.86 | 0.39 + 0.34 |
| 1 MiB | bluestore-1 | 0.95 + 0.97 | 0.76 + 0.83 | 0.39 + 0.35 |
| 1 MiB | minio-1 | 2.22 + 0.64 | 1.03 + 0.48 | 0.91 + 0.42 |
| 1 MiB | minio-ec-sync | 4.32 + 0.64 |  |  |
| 1 MiB | minio-1-sync | 2.09 + 0.58 |  |  |
| 2 MiB | nvosd-3 | 2.40 + 0.87 | 0.58 + 0.91 | 0.55 + 0.40 |
| 2 MiB | bluestore-3 | 3.81 + 1.15 | 0.90 + 0.91 | 0.52 + 0.53 |
| 2 MiB | minio-ec | 3.52 + 0.75 | 0.90 + 0.43 | 0.81 + 0.35 |
| 2 MiB | nvosd-1 | 0.71 + 0.85 | 0.56 + 0.95 | 0.54 + 0.40 |
| 2 MiB | bluestore-1 | 1.09 + 1.13 | 0.85 + 0.92 | 0.51 + 0.55 |
| 2 MiB | minio-1 | 2.14 + 0.85 | 0.77 + 0.41 | 0.66 + 0.35 |
| 2 MiB | minio-ec-sync | 2.94 + 0.46 |  |  |
| 2 MiB | minio-1-sync | 1.79 + 0.44 |  |  |

## Results: end to end

vLLM 0.35.0 with LMCache 0.5.9, Qwen2.5-3B-Instruct (bfloat16, 36 KiB of KV per
token, so a 256-token chunk is 9 MiB). Prompts of random tokens, one at a time.
vLLM's prefix cache is off and LMCache's RAM is bypassed, so each hit loads the
whole prefix from the backend: 144 MiB for 4k tokens, 576 MiB for 16k. Median
time to first token in ms; samples are misses / first hits / repeat hits.

| Prompt | Backend | Miss (prefill) | First hit | Repeat hits | Samples |
|---|---|---|---|---|---|
| 4096 | none | 296 |  |  | 3 / 0 / 0 |
| 4096 | ram | 299 | 22 | 19 | 3 / 3 / 12 |
| 4096 | nvosd-3 | 302 | 87 | 83 | 3 / 3 / 12 |
| 4096 | minio-ec | 306 | 77 | 60 | 3 / 3 / 12 |
| 4096 | bluestore-3 | 301 | 74 | 66 | 3 / 3 / 12 |
| 4096 | nvosd-1 | 301 | 87 | 82 | 3 / 3 / 12 |
| 4096 | bluestore-1 | 302 | 76 | 64 | 3 / 3 / 12 |
| 4096 | minio-1 | 303 | 72 | 60 | 3 / 3 / 12 |
| 4096 | nvosd-3+split | 301 | 62 | 59 | 3 / 3 / 12 |
| 4096 | bluestore-3+split | 302 | 58 | 42 | 3 / 3 / 12 |
| 4096 | nvosd-1+split | 301 | 62 | 58 | 3 / 3 / 12 |
| 16384 | none | 1565 |  |  | 2 / 0 / 0 |
| 16384 | ram | 1572 | 34 | 32 | 2 / 2 / 8 |
| 16384 | nvosd-3 | 1578 | 279 | 283 | 2 / 2 / 8 |
| 16384 | minio-ec | 1577 | 206 | 174 | 2 / 2 / 8 |
| 16384 | bluestore-3 | 1574 | 206 | 195 | 2 / 2 / 8 |
| 16384 | nvosd-1 | 1573 | 284 | 287 | 2 / 2 / 8 |
| 16384 | bluestore-1 | 1630 | 204 | 197 | 2 / 2 / 8 |
| 16384 | minio-1 | 1632 | 203 | 169 | 2 / 2 / 8 |
| 16384 | nvosd-3+split | 1574 | 188 | 182 | 2 / 2 / 8 |
| 16384 | bluestore-3+split | 1575 | 152 | 146 | 2 / 2 / 8 |
| 16384 | nvosd-1+split | 1574 | 185 | 180 | 2 / 2 / 8 |

- `none` is vLLM alone; `ram` is LMCache serving from its own memory, the
  best a backend could reach.
- `+split` stores each 9 MiB chunk as 1 MiB objects. The others keep one
  object per chunk.
- Storing costs no visible time on a miss: it happens after the answer.
- Every hit covered the whole prompt and gave the same first token as the full
  prefill.

LMCache has an S3 backend, used here for MinIO, but none for RADOS.
`bench/kvcache/rados_l2.py` is a plugin for it (about 200 lines, librados
through ctypes). It is good enough for this test, not for production.

## Caveats

- One host and one consumer SSD: three "replicas" share a disk, and there is
  no real network. Absolute numbers say little about a real cluster, and size 3
  is at its worst here.
- The datasets are small (512 MiB) because the OSDs are nearly full: BlueStore
  70-75%, nvosd 55-70%, with nvosd's free space fragmented, which costs
  nvosd a lot (see "Why the large puts are slow"). Repeated reads would hit BlueStore's and MinIO's
  memory less often with a cache larger than RAM; the first reads are the
  better guide for that case.
- Few samples for the largest loads: 4 per backend for 512 chunks and for 64
  chunks of 2 MiB; 2 prompts of 16k tokens end to end. Differences under about
  10% there mean nothing.
- End to end was one request at a time, with one model. `+split` was run only
  on three of the four RADOS pools.
- nvosd's client fan-out was not used: it exists only in nvosd's own C++
  client, and these tests use librados.
- The nvosd OSDs were in epoll mode; polling would lower single-client
  latency.

## Reproducing, and what was installed

```
bench/kvcache/build-minio.sh WORKDIR        # MinIO, stock and without flushes
bench/kvcache/run.py pools                  # kvnv3, kvbs3, kvnv1, kvbs1
bench/kvcache/run.py round 1                # ... round 4; appends to results/
bench/kvcache/ttft.py none ram nvosd-3 nvosd-3+split --out bench/kvcache/results/ttft.jsonl
bench/kvcache/run.py rmpools
bench/kvcache/run.py report --out bench/kvcache/results/storage.jsonl.xz
bench/kvcache/ttft.py nvosd-3 bluestore-3 --conc 4 --tokens 4096 --out bench/kvcache/results/ttft.jsonl
bench/kvcache/ttft.py report
python3 bench/kvcache/test_kvbench.py       # tests; test_rados_l2.py needs lmcache
python3 bench/kvcache/test_ttft.py
```

`run.py` finds the test cluster through `$NVOSD_ROOT`. Everything listens on
loopback, on `$CONCH_PORT` (default 41000) and the ports after it.

| What | Where |
|---|---|
| MinIO RELEASE.2025-10-15 (`minio`, `minio-nosync`) | `~/.local/bin` |
| vLLM 0.35.0, LMCache 0.5.9, torch 2.14.0 (CUDA 13.0), 9.7 GB | `~/.cache/nvosd-kvbench/venv` |
| librados from the Ceph v21.2.0 image | `~/.cache/nvosd-kvbench/cephlib` |
| MinIO's data and generated keys, logs | `~/.cache/nvosd-kvbench` |
| Qwen2.5-3B-Instruct, 5.8 GB | `~/.cache/huggingface` |

- MinIO no longer offers its server: the download site answers "410 Gone" (the
  project is archived) and the images on quay.io and Docker Hub cannot be
  pulled. It was built from the official source instead, as a Go module
  verified against the public checksum database.
- vLLM and LMCache pin conflicting versions of telemetry packages (and numpy,
  protobuf). LMCache was installed with `--no-deps` and its dependencies by
  name.
- Usage reporting of LMCache and vLLM was switched off.
