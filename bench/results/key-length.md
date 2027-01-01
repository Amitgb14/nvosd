# What long keys cost next to short ones (#183), and nvosd next to BlueStore (#202)

Two runs on 29 December 2026: the comparison with BlueStore comes first, then what long keys cost (nvosd alone).

# nvosd next to BlueStore (#202)

Code of main 050fe2f (the bench at 069398c), from 14:58 to 15:56. One OSD at a time, in a pool of size 1 with 32 PGs, both stores with the same two CPUs (6 and 7, two physical
cores), the same 5 GiB image file on the same drive (Samsung 990 PRO) and no flushes. BlueStore is `ceph-osd` v21.2.0 with its settings for an SSD (#204).
Raw output: `key-length-bluestore.txt`; all tables: `key-length-bluestore-tables.md`, made by `bench/key-length/sum.py`.

**nvosd answers more requests a second in 179 of 182 comparisons, by 12 % to 392 %; in the other three (reads of 1 MiB, 16 at once) the turns overlap. It is worse in the slowest
of small writes when 16 run at once, in the median time of 1 MiB reads at 16 at once, in the size of its index, in what it writes to the drive (mostly for omap keys; not
counted the same for both, see below), and in memory with 100,000 small objects read through a large data cache.**

## How BlueStore was set

Not all as it comes. Whom each setting helps:

| Setting | In which cases | Whom it helps |
|---|---|---|
| Settings for an SSD (`bluestore_debug_enforce_settings = ssd`) | all | BlueStore: for a store in a file it takes those for a hard disk (#204) |
| `bluefs_buffered_io = false`; the default is on | all, those with 4 GiB too | nvosd: RocksDB's files go past the kernel's page cache. That would be a second cache, which nvosd does not have, and beyond the 4 GiB |
| RocksDB compacted in full before the restart (`compact`) | all | BlueStore in the first reads after the restart, and in the size of its index, which is the one after it |
| Its own benchmark at each start left out (`osd_mclock_skip_benchmark`) | all | neither: it would run beside the measurement |
| No automatic sharing of the cache; 24 MiB for onodes, 24 MiB for RocksDB, and 16 MiB for RocksDB's onodes, 64 MiB in all; the rest of 4 GiB + 48 MiB for data | those with 64 MiB for metadata | nvosd: its one index has 64 MiB and uses them as it needs, a fixed split cannot |
| `osd_memory_target` = 4 GiB (the default), and its own sharing | those with 4 GiB in all | neither |
| Flushes that do nothing (`nosync`) | all | neither: nvosd ran without flushes, too |

nvosd: 2 cores that always poll. With 64 MiB for metadata a fixed data cache of 4 GiB leaves its index the least that it can have, 32 MiB a core; with 4 GiB in all, its own sharing.

## Where nvosd is worse

Only where the ranges of the three turns do not touch; 26 cases for each row.

| | nvosd against BlueStore | In how many cases |
|---|---|---|
| p99 of overwrites, 16 at once | 33 to 79 % higher (1.3 to 2.3 ms against 0.9 to 1.6) | 13 higher, 2 lower (1 MiB), 11 overlap |
| p99 of new entries, 16 at once | 31 to 78 % higher | 5 higher, all omap keys with 100,000 entries; 11 lower; 10 overlap |
| p50 of 1 MiB reads, 16 at once | 25 to 56 % higher (1.5 to 1.6 ms against 1.0 to 1.2) | all 3 with 1 MiB; requests a second overlap |
| Size of the index | 19 to 298 % larger | all 26; the most with omap keys that are short or begin alike |
| Written to the drive for each write | up to 77 % more | 10 more: 7 with 100,000 omap keys, 2 with values of 4 KiB, 1 with 100,000 names of 512 bytes; 3 the same within 0.5 %; 10 less, by up to 37 %; 3 overlap. **Not counted the same (#248), see below** |
| Memory of the OSD | 75 to 96 % more (606 to 714 MiB against 309 to 408) | 3: 100,000 names, with 64 MiB for metadata (#247); in the other 23 it is 4 to 50 % less |

- **The slowest small writes** are the one clear weakness that a client sees. In the same 13 cases the median is 15 to 44 % lower, and one at a time nvosd's p99 is lower in 23 of 26 cases (3 overlap). **It may be the
  cost of a new store file, not of nvosd (#227):** each case began on a new one. The first write to each block of it gives the kernel more to do (XFS, it seems; not traced), and beside an OSD that polls, as nvosd's
  did here, that work can wait for the scheduler's tick, 1 ms or more. #205 showed this with three OSDs that always poll, one write at a time; for these cases it is not checked yet. It would be to nvosd's
  disadvantage, in all rows with writes. BlueStore's file was new as well, but its threads sleep while they wait.
- **1 MiB reads:** #181 (one connection's large reads wait for the core that sends) looks like the reason. That was not checked here.
- **The index** holds the PG's log as ordinary entries, and does not compress what keys have in common, as RocksDB does. #72 is about the log's part.
- **Written to the drive (#248): the two numbers do not hold the same work, to nvosd's disadvantage.** Each is what the OSD wrote from the overwrites to its end. nvosd ends with a checkpoint, so its index pages
  are in it. BlueStore's RocksDB does not write its memory tables at its end, as they are in its log: their later flush and compaction are missing. It matters most where nvosd looks worst, with 100,000 omap keys
  (5.5 KiB against 3.1, +77 %); by how much is not known. The next run should compact BlueStore before its last stop as well, or give both numbers.
- **Memory (#247):** in these cases both may keep all data that is read. With `osd_memory_target` = 4 GiB and the same 100,000 names nvosd has 24 to 32 % less. What takes the memory was not looked into.

## Where it is better

How much more nvosd does in a second, from the least to the most of the cases whose turns do not overlap:

| | One at a time | 16 at once |
|---|---|---|
| New entries | | +36 to +200 % |
| Overwrites | +15 to +108 % | +13 to +73 % |
| Reads | +13 to +392 % | +56 to +358 % |
| The first reads after a restart | +12 to +78 % | +33 to +172 % |

**The largest of these are not fair to BlueStore.** They are the reads of 100,000 names with 64 MiB for metadata (up to 392 %). There BlueStore's memory had to be split by hand into fixed parts for its onodes and
for RocksDB, which is worse for it than its own sharing. With 4 GiB for each and their own sharing, the same reads are 49 to 51 % faster one at a time, and about twice as fast at 16 at once.
The cases with 4 GiB are the ones to quote: +12 to +169 %.

## How far this goes

- **One OSD, one copy, no flushes.** With flushes the drive's flush takes most of a write's time, and both stores should come closer together. That was to be measured for #204 and is not yet.
- **nvosd polls**, BlueStore sleeps between requests. What CPU each takes for a request was not measured here.
- Three turns: equals still look different by chance in about one of ten comparisons. A single small percentage proves nothing; the rows above hold because many cases agree.
- **What else ran.** The load before the turns was 1.64, 1.93 and 1.98, all three cluster locks were held. A watch every 15 s saw one foreign container, `silly_meninsky`, at 15:06:42, 7 s after
  BlueStore's first turn began. That is where the bench itself makes its helper OSD in a container without a name, as in the run below.
- The machine froze at 16:08, 12 minutes after this run had ended. The raw output is whole: 312 results in each of the six files, and the tables come out of them again.

# Long keys next to short ones (#183)

2026-12-29. `nvosd-osd` of main 1f6dfd4 (the bench at 69c7249): one OSD with 2 cores, pinned to two physical cores of its own, in a pool of
size 1 with 32 PGs, its store of 5 GiB in an image file on the machine's NVMe drive (Samsung 990 PRO), no flushes. Ryzen 7 7700X.
The client is a small librados program (`client.cc`) on the other six cores, four connections. BlueStore was not part of this run.
Raw output: `key-length.txt`, `key-length-limit.txt`; `bench/key-length/sum.py FILE` makes the tables from them.

**Short is better once the index is larger than its memory: with 100,000 entries, reads with keys of 512 bytes run at about half the speed,
in object names and in omap keys. As long as the index fits, reads from memory and overwrites are no more than 4 % slower with 512 bytes, but
the first reads after a restart are 15 to 37 % slower one at a time, new objects 9 to 16 %, and an overwritten small object writes 35 to 40 % more to the drive.
With values of 1 MiB no difference in speed was seen. Long omap keys that begin alike cost about as much as short ones.**

## How to read the numbers

Median (least to most) of three turns, each with the 22 cases in another order and a new store for each case. A percentage is against keys of 16
bytes, and stands only where the turns of the two do not overlap; `~`: they do, so no difference is claimed. With three turns each that still happens by
chance in one of ten comparisons of equals, and there are some 400 here: many of the small percentages, also those in favour of
long keys, are chance. The stages that read and write any entry again take 1 s each.

- **The index's memory** is 32 MiB for each core, the least that the OSD gives it. So "fits" and "does not fit" are about the size of the index next
  to 64 MiB, whatever the machine has. An OSD with more memory for it gets to the same place with more entries.
- **"Read after a restart"** reads entries that were not read since the OSD started, first one at a time, then others with 16 at once. "Read" is after all was read once.
  - An object's value comes from the drive each time. **An omap value is in a page of the index, with its neighbours:** after the page's first
    read the others come from memory. So for omap keys these rows are mostly reads from memory, above all with 16 at once, which comes second: there they say
    the same as "read, 16". What a read of omap keys from the drive costs with 16 at once was not measured.
  - They end when they have read their half of the entries, so most are shorter than 1 s, and the p99 of the small cases is weak (of 200 reads it is the second or third
    slowest):

    | | Reads | One at a time, s | 16 at once, s |
    |---|---|---|---|
    | Names, 100 bytes, 5,000 entries | 2,500 | 0.22 to 0.26 | 0.026 to 0.032 |
    | Names, 100 bytes, 100,000 entries | 7,300 to 10,000; 50,000 with 16 | 1 | 0.56 to 0.83 |
    | Names, 4 KiB, 2,000 entries | 1,000 | 0.09 to 0.11 | 0.011 to 0.013 |
    | Names, 1 MiB, 400 entries | 200 | 0.15 to 0.17 | 0.06 |
    | Omap keys, 5,000 entries | 2,500 | 0.08 to 0.12 | 0.012 to 0.017 |
    | Omap keys, 100,000 entries | 12,400 to 28,000; 50,000 with 16 | 1 | 0.24 to 0.61 |
- **The client** does not limit the reads: with 16 requests at once, small reads level off from two connections on. Small writes get slower
  with more connections (names of 16 bytes: 46,800 a second with one, 36,300 with four, 34,500 with eight). The numbers for writes are those of four, and not the most
  that an OSD can do.
- **What else ran.** All three cluster locks were held. The load at the start was 1.04 for `limit.sh`, and 1.92, 1.42 and 1.96 for the three turns. Three
  small Python programs of an earlier script test stayed, 1179038, 1179044 and 1179153 (stand-ins named `nvosd-osd`, under
  `/tmp/tmp.vT8OxCJlR8`): together less than 1 % of one CPU. A watch that looked every 15 s for others' builds, tests and containers reported one
  thing, a container `gracious_tharp` at 00:24:29. It was the bench's own: `bluestore-create` in `scripts/test-cluster.sh` runs `ceph-osd --mkfs` for the cluster's
  helper OSD in a container without a name. It lived for a second, 7 s after the start of turn 3 and before the first case; turns 1 and 2 have one at the same place (`podman events`).

## The prediction of #183, and what came out

| Expected, from reading the code | Measured |
|---|---|
| Values of 1 MiB: about equal | Yes: no throughput is clearly lower with long names. |
| Small entries, index in memory: short a little faster | For names a little: new ones 9 % slower with 512 bytes (16 % with values of 4 KiB), single reads 3 to 4 %, single ones after a restart 15 to 20 %. For omap keys at most 3 %, but the first reads after a restart: up to 37 %. |
| Index larger than its memory: short clearly faster | For reads yes: 47 to 55 % slower with 512 bytes, also after a restart for omap keys (27 to 32 % for names). |
| Many small writes: short clearly faster | For names yes: 25 to 31 % slower. For omap keys **no**: 5 to 10 %. |
| Omap keys that differ only at the end: close to short | Yes: the index is 10 % larger, not three times, and no throughput is more than 8 % lower. |
| A page holds some 30 entries with keys of 16 bytes and values of 100, some 6 with 512 | Yes, for the entries themselves: 125 and 621 bytes for an omap key with its value, some 33 and 6.6 in a page. The index for each is larger, 349 and 1,045 bytes, as it has the PG's log and free space too: see below. |

128 bytes are mostly as good as 16. The exceptions: with 100,000 names, 16 overwrites at once are 20 % slower and single reads after a restart 14 %; with omap keys that
differ, single reads after a restart are 14 % (5,000 entries) and 21 % (100,000) slower.

## Why an object name takes twice as much index as an omap key

An object name of 496 bytes more takes 1,430 bytes more index, an omap key 700. Counted in stores of 100,000 entries that were made in the same way (on 29 December, one
of each, beside other work on the machine), bytes for each entry. The count was made with a changed `nvosd-store` that is not in the repository, so the scripts here do not
repeat it; `nvosd-store PATH stats` gives the last row:

| | Name of 16 | Name of 512 | Omap key of 16 | Omap key of 512 |
|---|---|---|---|---|
| The object's key, or the omap entry with its value | 53 | 549 | 125 | 621 |
| The entry in the PG's log | 240 | 736 | 230 | 230 |
| The whole index, with where the data is, and what stays free in its pages | 321 | 1,755 | 349 | 1,045 |

- **The name is there twice:** as the object's key, and in the log entry of the last write, as Ceph's log needs it to recover the object. An omap write's entry
  names the object only, not the key. Each copy costs the same, 1.4 times its length, as pages are not full.
- **The second copy is bounded.** Ceph's defaults, which nvosd uses, keep 300,000 entries for an OSD, shared out among its PGs, and at most 10,000 for a PG. The run stayed below, so every
  entry was still in the log. With millions of objects the log stays as it is, and a long name costs about as much more as a long omap key does.
- **With short keys most of the index was the log:** some three quarters for names and two thirds for omap keys, before free space. That, too, holds for small stores only.

So nothing here is slower than it needs to be, and there is no ticket for it.

## Which names to use

- Keep object names short: a hash of 128 bits or 256 bits in hex (32 or 64 bytes) in place of a long name.
- If long omap keys are needed, put what they share first, and what differs last.
- For object names the order of the parts does not matter: the index sorts them by their hash (from reading the code, not measured).
- For large values it does not matter.

## Left out

Keys above 1,000 bytes (#182); more than 100,000 entries; size 3; OSDs with flushes; keys of other lengths, so where between 128 and 512 bytes it
gets worse is not known.

## All numbers

### Object names, values of 100 bytes, 5000 entries

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 32632 (32272 to 33958) | 32598 (29422 to 33281) ~ | 29766 (29504 to 30622) -9% |
| new, 16 at once: p50, us | 448 (435 to 458) | 449 (444 to 457) ~ | 509 (492 to 509) +14% |
| new, 16 at once: p99, us | 1875 (1741 to 2133) | 1674 (1652 to 2672) ~ | 1632 (1335 to 2045) ~ |
| written again, 1: a second | 9022 (8894 to 9204) | 9121 (8935 to 9167) ~ | 8771 (8563 to 8856) -3% |
| written again, 1: p50, us | 110 (109 to 110) | 110 (109 to 112) ~ | 112 (112 to 116) +2% |
| written again, 1: p99, us | 134 (127 to 135) | 132 (128 to 133) ~ | 149 (148 to 152) +11% |
| written again, 16: a second | 32580 (31729 to 32638) | 33463 (33096 to 33614) +3% | 33011 (32760 to 33507) +1% |
| written again, 16: p50, us | 436 (430 to 439) | 435 (428 to 438) ~ | 442 (434 to 444) ~ |
| written again, 16: p99, us | 2284 (2054 to 2379) | 1941 (1841 to 2020) -15% | 1899 (1860 to 1927) -17% |
| read, 1: a second | 36870 (36850 to 36873) | 36706 (36032 to 37038) ~ | 35644 (35562 to 35689) -3% |
| read, 1: p50, us | 26.7 (26.5 to 26.7) | 26.9 (26.6 to 27.0) ~ | 27.7 (27.7 to 27.7) +4% |
| read, 1: p99, us | 33.4 (32.2 to 33.4) | 32.0 (31.7 to 36.1) ~ | 33.2 (33.0 to 34.5) ~ |
| read, 16: a second | 199083 (196044 to 218118) | 219565 (150950 to 220828) ~ | 212721 (146022 to 213780) ~ |
| read, 16: p50, us | 78.2 (69.6 to 79.1) | 70.0 (69.2 to 104) ~ | 72.0 (71.9 to 108) ~ |
| read, 16: p99, us | 155 (140 to 158) | 134 (133 to 187) ~ | 138 (136 to 193) ~ |
| read after a restart, 1: a second | 11287 (10517 to 11500) | 10923 (10398 to 10988) ~ | 9564 (9541 to 9580) -15% |
| read after a restart, 1: p50, us | 84.7 (84.4 to 85.5) | 85.5 (84.9 to 86.3) ~ | 89.3 (88.9 to 89.6) +5% |
| read after a restart, 1: p99, us | 144 (143 to 150) | 149 (147 to 153) ~ | 152 (152 to 153) +6% |
| read after a restart, 16: a second | 87756 (87454 to 93862) | 88281 (82288 to 94364) ~ | 86906 (79250 to 89285) ~ |
| read after a restart, 16: p50, us | 175 (166 to 180) | 176 (166 to 190) ~ | 180 (175 to 198) ~ |
| read after a restart, 16: p99, us | 302 (281 to 312) | 302 (286 to 326) ~ | 310 (305 to 313) ~ |
| index, MiB | 1.59 (1.59 to 1.60) | 2.75 (2.75 to 2.75) +73% | 7.30 (7.30 to 7.30) +358% |
| written to the drive for each write, KiB | 6.55 (6.55 to 6.57) | 7.19 (7.19 to 7.20) +10% | 9.20 (9.19 to 9.21) +40% |
| memory of the OSD, MiB | 72.7 (72.3 to 72.7) | 75.8 (74.5 to 76.5) +4% | 87.4 (86.5 to 89.8) +20% |

### Object names, values of 100 bytes, 100000 entries

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 29252 (29214 to 30074) | 28100 (27239 to 28633) -4% | 21975 (21682 to 21989) -25% |
| new, 16 at once: p50, us | 489 (482 to 490) | 519 (500 to 524) +6% | 671 (665 to 672) +37% |
| new, 16 at once: p99, us | 2149 (2079 to 2248) | 2056 (2039 to 2254) ~ | 2244 (2173 to 2374) ~ |
| written again, 1: a second | 9109 (8748 to 9158) | 9373 (9269 to 9473) +3% | 6805 (6691 to 6806) -25% |
| written again, 1: p50, us | 107 (107 to 110) | 105 (105 to 106) -2% | 158 (157 to 158) +48% |
| written again, 1: p99, us | 130 (129 to 145) | 130 (130 to 132) ~ | 258 (252 to 272) +99% |
| written again, 16: a second | 30078 (29239 to 31180) | 23951 (21027 to 24889) -20% | 20795 (20792 to 21024) -31% |
| written again, 16: p50, us | 482 (455 to 502) | 592 (574 to 600) +23% | 696 (683 to 701) +44% |
| written again, 16: p99, us | 1934 (1816 to 1997) | 2286 (2055 to 3794) +18% | 2794 (2596 to 2795) +45% |
| read, 1: a second | 35158 (33051 to 35493) | 34298 (34233 to 34533) ~ | 16487 (15987 to 16757) -53% |
| read, 1: p50, us | 28.1 (27.9 to 28.9) | 28.6 (28.5 to 28.8) ~ | 36.5 (35.8 to 37.6) +30% |
| read, 1: p99, us | 34.2 (33.0 to 38.7) | 34.6 (34.0 to 36.7) ~ | 101 (99.9 to 110) +196% |
| read, 16: a second | 166100 (133359 to 169776) | 161911 (144171 to 163221) ~ | 87856 (84708 to 91396) -47% |
| read, 16: p50, us | 94.3 (91.3 to 118) | 96.0 (95.7 to 105) ~ | 172 (159 to 174) +82% |
| read, 16: p99, us | 191 (183 to 214) | 198 (195 to 234) ~ | 389 (386 to 416) +103% |
| read after a restart, 1: a second | 9993 (9969 to 10024) | 8625 (8554 to 8628) -14% | 7331 (7292 to 7368) -27% |
| read after a restart, 1: p50, us | 87.2 (87.1 to 87.6) | 132 (131 to 132) +51% | 140 (139 to 140) +60% |
| read after a restart, 1: p99, us | 152 (152 to 155) | 158 (154 to 160) ~ | 190 (189 to 190) +25% |
| read after a restart, 16: a second | 87834 (81519 to 90002) | 84857 (84035 to 85121) ~ | 60116 (59917 to 61843) -32% |
| read after a restart, 16: p50, us | 181 (175 to 194) | 186 (185 to 189) ~ | 260 (252 to 260) +43% |
| read after a restart, 16: p99, us | 302 (295 to 304) | 340 (334 to 341) +13% | 465 (455 to 469) +54% |
| index, MiB | 30.7 (30.7 to 30.7) | 57.4 (57.4 to 57.5) +87% | 167 (167 to 167) +445% |
| written to the drive for each write, KiB | 7.46 (7.35 to 7.50) | 9.39 (9.35 to 9.40) +26% | 12.5 (12.5 to 12.5) +67% |
| memory of the OSD, MiB | 604 (603 to 604) | 632 (626 to 633) +5% | 712 (711 to 714) +18% |

### Object names, values of 4096 bytes, 2000 entries

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 35465 (35006 to 36295) | 33401 (32640 to 34248) -6% | 29857 (28879 to 30276) -16% |
| new, 16 at once: p50, us | 432 (419 to 435) | 464 (460 to 470) +8% | 518 (490 to 521) +20% |
| new, 16 at once: p99, us | 922 (832 to 929) | 1165 (914 to 1525) ~ | 1756 (1237 to 2271) +90% |
| written again, 1: a second | 9033 (8787 to 9196) | 8952 (8904 to 9023) ~ | 8808 (8666 to 8954) ~ |
| written again, 1: p50, us | 110 (108 to 111) | 111 (110 to 111) ~ | 112 (112 to 117) +1% |
| written again, 1: p99, us | 135 (132 to 136) | 136 (131 to 141) ~ | 137 (131 to 139) ~ |
| written again, 16: a second | 31200 (30626 to 31840) | 32489 (32331 to 33440) +4% | 32194 (31024 to 33179) ~ |
| written again, 16: p50, us | 449 (445 to 464) | 439 (428 to 440) -2% | 458 (436 to 462) ~ |
| written again, 16: p99, us | 2110 (2108 to 2316) | 2086 (2034 to 2129) ~ | 1973 (1796 to 2048) -6% |
| read, 1: a second | 36337 (36243 to 36399) | 35434 (35283 to 36033) -2% | 34914 (34654 to 34922) -4% |
| read, 1: p50, us | 27.1 (27.1 to 27.2) | 27.4 (27.3 to 27.7) +1% | 28.3 (28.2 to 28.4) +4% |
| read, 1: p99, us | 32.2 (32.0 to 33.2) | 35.2 (32.6 to 35.8) ~ | 34.8 (34.2 to 34.9) +8% |
| read, 16: a second | 179472 (147227 to 184871) | 186563 (138194 to 187777) ~ | 209865 (207563 to 212193) +17% |
| read, 16: p50, us | 84.9 (82.6 to 107) | 82.7 (82.6 to 111) ~ | 73.4 (72.6 to 74.1) -14% |
| read, 16: p99, us | 180 (169 to 192) | 168 (166 to 206) ~ | 138 (137 to 141) -23% |
| read after a restart, 1: a second | 11518 (11221 to 11575) | 11014 (10687 to 11077) -4% | 9267 (9217 to 9650) -20% |
| read after a restart, 1: p50, us | 84.9 (84.8 to 86.8) | 86.1 (86.0 to 86.2) ~ | 91.7 (89.2 to 92.2) +8% |
| read after a restart, 1: p99, us | 141 (140 to 142) | 147 (147 to 151) +5% | 166 (152 to 170) +18% |
| read after a restart, 16: a second | 85589 (80376 to 88302) | 85553 (77614 to 88165) ~ | 85573 (83929 to 86427) ~ |
| read after a restart, 16: p50, us | 181 (175 to 193) | 181 (176 to 199) ~ | 179 (178 to 183) ~ |
| read after a restart, 16: p99, us | 291 (275 to 296) | 296 (286 to 303) ~ | 327 (305 to 328) +12% |
| index, MiB | 0.68 (0.68 to 0.68) | 1.14 (1.14 to 1.14) +68% | 2.96 (2.96 to 2.96) +336% |
| written to the drive for each write, KiB | 6.57 (6.53 to 6.59) | 7.14 (7.12 to 7.16) +9% | 8.90 (8.90 to 8.91) +35% |
| memory of the OSD, MiB | 52.0 (51.0 to 56.7) | 53.3 (53.3 to 53.4) ~ | 59.4 (59.1 to 61.4) +14% |

### Object names, values of 1048576 bytes, 400 entries

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 3517 (3504 to 3620) | 3607 (3391 to 3702) ~ | 3669 (3544 to 3729) ~ |
| new, 16 at once: p50, us | 4283 (4281 to 4369) | 4311 (4136 to 4799) ~ | 4383 (4054 to 4390) ~ |
| new, 16 at once: p99, us | 10849 (10150 to 11561) | 9198 (9097 to 11458) ~ | 9196 (9104 to 9652) -15% |
| written again, 1: a second | 1922 (1836 to 1948) | 1983 (1972 to 1987) +3% | 1868 (1826 to 1909) ~ |
| written again, 1: p50, us | 508 (505 to 532) | 483 (482 to 501) -5% | 506 (504 to 520) ~ |
| written again, 1: p99, us | 645 (634 to 764) | 755 (686 to 858) ~ | 769 (734 to 952) ~ |
| written again, 16: a second | 3912 (3558 to 3937) | 3787 (3773 to 3896) ~ | 3756 (3285 to 3846) ~ |
| written again, 16: p50, us | 4110 (4107 to 4541) | 4292 (4045 to 4295) ~ | 4381 (4135 to 4800) ~ |
| written again, 16: p99, us | 7739 (7587 to 9346) | 7986 (7778 to 8008) ~ | 7937 (7909 to 8883) ~ |
| read, 1: a second | 5182 (5177 to 5417) | 5315 (5175 to 5980) ~ | 5210 (4965 to 5639) ~ |
| read, 1: p50, us | 192 (190 to 192) | 192 (164 to 193) ~ | 190 (167 to 195) ~ |
| read, 1: p99, us | 283 (280 to 284) | 218 (211 to 239) -23% | 354 (343 to 354) +25% |
| read, 16: a second | 9502 (9289 to 10444) | 10494 (9222 to 10763) ~ | 9487 (9039 to 10401) ~ |
| read, 16: p50, us | 1659 (1450 to 1714) | 1463 (1430 to 1740) ~ | 1702 (1482 to 1775) ~ |
| read, 16: p99, us | 4188 (3392 to 4240) | 3476 (3345 to 4182) ~ | 4040 (3382 to 4352) ~ |
| read after a restart, 1: a second | 1309 (1289 to 1329) | 1323 (1210 to 1331) ~ | 1295 (1294 to 1310) ~ |
| read after a restart, 1: p50, us | 738 (732 to 742) | 732 (732 to 743) ~ | 751 (744 to 755) +2% |
| read after a restart, 1: p99, us | 1168 (1100 to 1171) | 1196 (1048 to 4034) ~ | 1072 (992 to 1111) ~ |
| read after a restart, 16: a second | 3162 (3141 to 3435) | 3459 (3196 to 3474) ~ | 3206 (3205 to 3361) ~ |
| read after a restart, 16: p50, us | 5158 (4754 to 5161) | 4725 (4541 to 5046) ~ | 4960 (4622 to 5032) ~ |
| read after a restart, 16: p99, us | 9500 (7765 to 9686) | 8358 (8003 to 8781) ~ | 8874 (7654 to 9011) ~ |
| index, MiB | 0.71 (0.71 to 0.71) | 0.80 (0.79 to 0.80) +12% | 1.18 (1.18 to 1.18) +66% |
| written to the drive for each write, KiB | 1029 (1029 to 1029) | 1030 (1030 to 1030) +0% | 1033 (1033 to 1034) +0% |
| memory of the OSD, MiB | 441 (440 to 441) | 441 (441 to 443) +0% | 442 (442 to 442) +0% |

### Omap keys, values of 100 bytes, 5000 entries

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 46135 (45471 to 47404) | 46978 (45512 to 47770) ~ | 45106 (43493 to 46379) ~ | 44607 (44376 to 44883) -3% | 44942 (44106 to 45440) -3% |
| new, 16 at once: p50, us | 328 (322 to 338) | 327 (320 to 344) ~ | 341 (330 to 342) ~ | 342 (336 to 349) ~ | 343 (330 to 346) ~ |
| new, 16 at once: p99, us | 691 (661 to 756) | 620 (613 to 918) ~ | 1360 (615 to 1494) ~ | 1246 (703 to 1310) ~ | 1122 (700 to 1124) ~ |
| written again, 1: a second | 10896 (10730 to 10896) | 11014 (10819 to 11077) ~ | 10870 (10858 to 10888) ~ | 10948 (10623 to 11085) ~ | 10892 (10512 to 10939) ~ |
| written again, 1: p50, us | 91.5 (91.3 to 94.3) | 90.9 (89.6 to 92.7) ~ | 90.9 (90.9 to 91.4) ~ | 90.2 (90.1 to 94.8) ~ | 92.4 (91.2 to 94.8) ~ |
| written again, 1: p99, us | 111 (111 to 112) | 109 (108 to 116) ~ | 110 (110 to 114) ~ | 110 (108 to 112) ~ | 110 (110 to 111) ~ |
| written again, 16: a second | 42115 (41725 to 42995) | 43480 (42464 to 45617) ~ | 42154 (41041 to 42566) ~ | 42321 (41731 to 42553) ~ | 42741 (40384 to 42897) ~ |
| written again, 16: p50, us | 349 (345 to 355) | 342 (327 to 354) ~ | 354 (349 to 362) ~ | 358 (352 to 365) ~ | 354 (351 to 371) ~ |
| written again, 16: p99, us | 1640 (1519 to 1805) | 1644 (1483 to 1652) ~ | 1548 (1509 to 1610) ~ | 1548 (1418 to 1597) ~ | 1525 (1516 to 1571) ~ |
| read, 1: a second | 36074 (35535 to 36083) | 34893 (34849 to 36020) ~ | 35775 (35330 to 36020) ~ | 35996 (35726 to 36030) ~ | 35094 (34346 to 35104) -3% |
| read, 1: p50, us | 27.4 (27.2 to 27.4) | 27.5 (27.4 to 27.5) ~ | 27.2 (27.1 to 27.6) ~ | 27.4 (27.3 to 27.6) ~ | 28.1 (28.0 to 28.2) +3% |
| read, 1: p99, us | 33.6 (33.6 to 36.0) | 36.4 (32.6 to 37.2) ~ | 34.6 (33.8 to 36.3) ~ | 33.2 (32.8 to 33.2) -1% | 33.9 (33.7 to 37.0) ~ |
| read, 16: a second | 186010 (145145 to 191432) | 184457 (175504 to 206334) ~ | 212093 (210485 to 213767) +14% | 187366 (182448 to 209302) ~ | 202148 (185712 to 208168) ~ |
| read, 16: p50, us | 82.6 (81.5 to 108) | 84.1 (74.1 to 86.6) ~ | 72.7 (72.0 to 73.0) -12% | 83.2 (73.7 to 85.7) ~ | 76.0 (74.2 to 84.1) ~ |
| read, 16: p99, us | 166 (160 to 194) | 169 (148 to 183) ~ | 137 (137 to 141) -17% | 163 (140 to 170) ~ | 148 (140 to 164) ~ |
| read after a restart, 1: a second | 31961 (31143 to 32046) | 30617 (29287 to 30736) -4% | 27583 (24177 to 27965) -14% | 29945 (28723 to 30467) -6% | 20174 (20158 to 20314) -37% |
| read after a restart, 1: p50, us | 27.1 (27.0 to 27.4) | 27.2 (27.1 to 27.8) ~ | 27.9 (27.6 to 28.0) +3% | 27.5 (27.4 to 29.5) ~ | 30.1 (29.7 to 30.8) +11% |
| read after a restart, 1: p99, us | 97.2 (95.0 to 102) | 97.1 (95.9 to 103) ~ | 102 (98.5 to 103) ~ | 99.9 (96.1 to 102) ~ | 101 (100 to 102) ~ |
| read after a restart, 16: a second | 184586 (145040 to 187147) | 189141 (181490 to 210558) ~ | 206321 (202863 to 213865) +12% | 175090 (168617 to 206059) ~ | 198078 (181375 to 201437) ~ |
| read after a restart, 16: p50, us | 81.9 (81.7 to 106) | 79.9 (71.1 to 85.2) ~ | 72.8 (70.0 to 73.9) -11% | 88.0 (72.8 to 89.5) ~ | 75.2 (74.5 to 84.4) ~ |
| read after a restart, 16: p99, us | 161 (157 to 193) | 161 (133 to 165) ~ | 136 (135 to 141) -15% | 169 (138 to 173) ~ | 159 (144 to 175) ~ |
| index, MiB | 1.67 (1.67 to 1.67) | 1.81 (1.80 to 1.81) +8% | 2.23 (2.23 to 2.23) +33% | 1.90 (1.90 to 1.90) +14% | 4.35 (4.35 to 4.35) +160% |
| written to the drive for each write, KiB | 2.49 (2.49 to 2.53) | 2.56 (2.41 to 2.59) ~ | 2.62 (2.61 to 2.62) +5% | 2.70 (2.70 to 2.74) +9% | 2.81 (2.79 to 2.84) +13% |
| memory of the OSD, MiB | 47.1 (46.9 to 49.2) | 46.9 (46.8 to 49.5) ~ | 48.9 (47.2 to 51.2) ~ | 48.8 (47.4 to 49.3) ~ | 49.0 (48.5 to 49.4) ~ |

### Omap keys, values of 100 bytes, 100000 entries

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 43057 (41978 to 43485) | 42960 (41362 to 45906) ~ | 44248 (42004 to 46124) ~ | 40977 (40567 to 41601) -5% | 40772 (39996 to 40885) -5% |
| new, 16 at once: p50, us | 339 (337 to 346) | 351 (327 to 353) ~ | 338 (327 to 348) ~ | 357 (351 to 372) +5% | 359 (358 to 371) +6% |
| new, 16 at once: p99, us | 1631 (1621 to 1656) | 1474 (1064 to 1742) ~ | 1257 (1029 to 1630) ~ | 1582 (1574 to 1669) ~ | 1616 (1582 to 1642) ~ |
| written again, 1: a second | 10493 (10471 to 10754) | 10683 (10351 to 10919) ~ | 10803 (10777 to 10960) +3% | 10514 (10323 to 10661) ~ | 10532 (10330 to 10558) ~ |
| written again, 1: p50, us | 93.8 (92.8 to 94.4) | 93.9 (88.9 to 94.8) ~ | 93.0 (90.0 to 93.2) ~ | 94.5 (92.0 to 94.9) ~ | 94.8 (93.6 to 95.6) ~ |
| written again, 1: p99, us | 119 (111 to 120) | 116 (112 to 123) ~ | 113 (110 to 120) ~ | 118 (118 to 124) ~ | 120 (119 to 121) ~ |
| written again, 16: a second | 41201 (40035 to 41498) | 40435 (39600 to 40775) ~ | 41536 (41456 to 42858) ~ | 38305 (37128 to 38716) -7% | 37002 (36729 to 38012) -10% |
| written again, 16: p50, us | 370 (359 to 378) | 370 (364 to 374) ~ | 361 (353 to 363) ~ | 394 (383 to 399) +6% | 397 (388 to 398) +7% |
| written again, 16: p99, us | 1453 (1399 to 1513) | 1640 (1478 to 1686) ~ | 1157 (1051 to 1386) -20% | 1534 (1451 to 1756) ~ | 1570 (1405 to 1583) ~ |
| read, 1: a second | 36265 (35551 to 36543) | 36512 (35766 to 36605) ~ | 35031 (34374 to 35367) -3% | 35907 (35813 to 36219) ~ | 16668 (16444 to 16954) -54% |
| read, 1: p50, us | 27.3 (27.0 to 27.8) | 27.1 (27.0 to 27.5) ~ | 27.9 (27.8 to 28.1) ~ | 27.5 (27.3 to 27.5) ~ | 79.4 (77.2 to 80.7) +191% |
| read, 1: p99, us | 32.3 (31.9 to 34.0) | 32.2 (31.9 to 33.7) ~ | 35.1 (33.7 to 37.3) ~ | 33.3 (32.6 to 33.7) ~ | 98.3 (96.5 to 107) +204% |
| read, 16: a second | 184794 (182237 to 207404) | 181030 (143772 to 181745) -2% | 207512 (186404 to 207981) ~ | 177962 (175164 to 201410) ~ | 92931 (80285 to 97877) -50% |
| read, 16: p50, us | 83.9 (74.0 to 85.5) | 86.2 (86.0 to 110) +3% | 74.2 (74.2 to 83.7) ~ | 87.0 (76.4 to 87.9) ~ | 155 (150 to 192) +85% |
| read, 16: p99, us | 168 (142 to 170) | 172 (170 to 194) +3% | 142 (140 to 165) ~ | 175 (147 to 186) ~ | 406 (355 to 408) +143% |
| read after a restart, 1: a second | 27724 (27664 to 27758) | 27584 (27546 to 28020) ~ | 21911 (21019 to 22051) -21% | 25519 (25502 to 25843) -8% | 12477 (12396 to 12528) -55% |
| read after a restart, 1: p50, us | 27.8 (27.8 to 28.0) | 27.9 (27.8 to 28.0) ~ | 29.1 (28.8 to 30.8) +5% | 28.4 (28.2 to 28.4) +2% | 89.9 (89.4 to 90.1) +223% |
| read after a restart, 1: p99, us | 97.6 (97.1 to 97.7) | 99.9 (98.0 to 102) +2% | 99.4 (98.5 to 100) +2% | 102 (100 to 103) +4% | 137 (136 to 137) +40% |
| read after a restart, 16: a second | 187683 (185339 to 210090) | 178497 (139601 to 183789) -5% | 188251 (185629 to 204521) ~ | 183610 (178548 to 199565) ~ | 94383 (82066 to 95026) -50% |
| read after a restart, 16: p50, us | 83.0 (73.3 to 84.0) | 87.3 (84.7 to 112) +5% | 78.9 (74.6 to 83.6) ~ | 84.9 (77.1 to 87.4) ~ | 160 (160 to 194) +93% |
| read after a restart, 16: p99, us | 163 (140 to 166) | 176 (168 to 204) +8% | 167 (146 to 170) ~ | 168 (150 to 173) ~ | 364 (353 to 375) +123% |
| index, MiB | 33.3 (33.3 to 33.3) | 33.0 (33.0 to 33.0) -1% | 43.6 (43.5 to 43.6) +31% | 36.6 (36.6 to 36.6) +10% | 99.6 (99.5 to 99.7) +199% |
| written to the drive for each write, KiB | 2.99 (2.97 to 3.06) | 3.30 (3.29 to 3.30) +10% | 3.62 (3.62 to 3.62) +21% | 3.78 (3.76 to 3.80) +26% | 5.54 (5.42 to 5.55) +85% |
| memory of the OSD, MiB | 144 (144 to 144) | 144 (144 to 153) ~ | 146 (145 to 151) +1% | 146 (145 to 151) +1% | 156 (155 to 159) +8% |

