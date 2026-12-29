# Would a smarter cache than LRU give a KV cache more hits? (#184, part 1)

A simulation of the data cache of `nvosd-osd`, from 28 and 29 December 2026. No cluster was used, and no time was measured: these
are hits only.

## Answer

**Only where an OSD's cache is about 1 % or less of the data it serves.** From 3 % on LRU is as good or better, unless something else is
read through the cache. Points of hits by bytes against LRU, on three real traces of LLM requests, over all their cases in which nothing
else is read (least to most, and mean; `table.py DIR summary`):

| Cache, of the data on the OSD | 2Q | ARC | S3-FIFO | W-TinyLFU |
|---|---|---|---|---|
| 1 % | -2.3 to +6.3, +1.6 | -3.5 to +5.0, +0.6 | -3.4 to +7.9, +2.7 | -22.6 to +11.3, +1.8 |
| 2 % | -0.9 to +2.5, +0.4 | -5.1 to +2.6, +0.2 | -3.4 to +5.1, +0.9 | -15.1 to +5.8, -3.7 |
| 3 % | -4.4 to -0.1, -1.4 | -3.1 to +1.8, -0.0 | -7.9 to -0.0, -2.7 | -18.6 to -1.8, -8.1 |
| 5 % | -3.5 to +0.0, -1.7 | -4.5 to +0.0, -1.5 | -6.6 to +0.0, -1.9 | -22.8 to -0.5, -9.2 |
| 10 % | -1.4 to +0.0, -0.5 | -1.9 to +0.0, -0.3 | -0.5 to +0.0, -0.1 | -20.0 to +0.0, -4.9 |
| 25 % | -0.0 to +0.0, -0.0 | -0.0 to +0.0, -0.0 | +0.0 to +0.0, +0.0 | -6.1 to +0.0, -0.4 |
| 50 % | +0.0 to +0.0, +0.0 | -0.0 to +0.0, -0.0 | +0.0 to +0.0, +0.0 | +0.0 to +0.0, +0.0 |

- **S3-FIFO gains most, at 1 %:** +5.3 on `conversation`, +2.3 on `toolagent`, -0.5 on `agentx`. So the ticket's limit of 3 points is passed
  in one of the three, and not by the mean.
- **At 2 % it is gone** (-0.1, -0.3, -0.1), but for clients that have memory of their own (+4.7 and +4.2 on the Mooncake traces). At 3 % S3-FIFO is worse.
- **No way is better than LRU everywhere.** W-TinyLFU is out: in many cases it loses more than 10 points.

## How much data is that on an OSD?

`osd_memory_target` is for one OSD. The default of 4 GiB leaves 2.4 GiB for data at most. The data to compare it with is what this OSD
serves, the objects whose primary it is. With three copies its drive holds three times that:

| Cache of 2.4 GiB is | 1 % | 2 % | 3 % | 5 % | 10 % |
|---|---|---|---|---|---|
| of data the OSD serves | 240 GiB | 120 GiB | 80 GiB | 48 GiB | 24 GiB |
| on its drive, three copies | 720 GiB | 360 GiB | 240 GiB | 144 GiB | 72 GiB |

So the 1 % row stands for a drive with 720 GiB or more on it, and the default memory. The traces themselves are smaller than that once they are spread
over some OSDs. LRU, and S3-FIFO against it, with 2.4 GiB and 4 cores for each OSD:

| Trace, all of it a pool on | 1 OSD | 2 OSDs | 4 OSDs | 8 OSDs |
|---|---|---|---|---|
| `conversation`, 167 GiB | 29.4, +2.6 | 45.0, -3.3 | 56.1, -5.2 | 58.0, -0.1 |
| `toolagent`, 156 GiB | 70.4, +0.5 | 77.7, -1.9 | 82.3, -1.9 | 82.6, 0 |
| `agentx`, 696 GiB | 68.1, **+7.0** | 92.3, -0.4 | 97.7, -0.3 | 98.3, 0 |

- The rows for 2.4 GiB in `cache-sim.txt` are such a pool on **one** OSD: 1.4 %, 1.5 % and 0.3 % of the data.
- **A full drive need not be a small cache.** The percentages are of what a trace wrote, in one hour for the Mooncake ones. Data that lies in a pool and is
  not asked for any more takes no part. Whether an OSD in use is at 1 % or at 5 % depends on what its clients still read, and that is not known.

## A model that is loaded in between

Hits by bytes of the KV cache's reads, percent. Eight models, each a tenth of the data, are read once each:

| Trace | Cache | LRU | ARC | S3-FIFO | LRU, the models' reads not kept |
|---|---|---|---|---|---|
| `conversation` | 1 % | 19.2 | 22.9 | **25.5** | 21.4 |
| | 2.4 GiB, one OSD | 24.4 | 28.7 | **30.4** | 29.4 |
| | 2 % | 28.9 | 35.7 | 33.6 | **37.2** |
| | 3 % | 33.3 | 40.8 | 37.0 | **45.7** |
| | 5 % | 36.1 | 44.1 | 41.9 | **54.3** |
| | 10 % | 42.5 | 48.6 | 47.6 | **58.0** |
| `toolagent` | 1 % | 65.5 | 67.0 | **67.9** | 66.1 |
| | 2.4 GiB, one OSD | 68.8 | 70.4 | 70.3 | 70.4 |
| | 2 % | 70.6 | 72.8 | 72.0 | **73.4** |
| | 3 % | 72.8 | 75.9 | 74.1 | **77.5** |
| | 5 % | 73.9 | 77.7 | 76.5 | **81.4** |
| | 10 % | 75.2 | 79.0 | 78.2 | **82.6** |

The last column is LRU without the models: they then change nothing.

- **At 5 and 10 %, on these two traces, what is let in matters more than what goes:** leaving the models out gives LRU 7 to 18 points, S3-FIFO
  with the models gives 3 to 6. It is so from 2 % on, by less.
- **At 1 % it is the other way round:** S3-FIFO with the models is better than LRU without them.
- **On `agentx`** the models cost LRU 0.2 points at most, at any size.
- Leaving them out never costs hits here, and helps LRU at every size up to 25 % on both traces.

What goes into the cache in `nvosd-osd` today, by the code:

- **Deep scrub, recovery and backfill do not:** they use `Store::read_verify()`, which leaves the data cache alone. The
  ticket's example of a backfill that pushes everything out does not happen.
- **What is written does not,** so the first read of an object always goes to the drive.
- **Every client read does.** nvosd does not look at the hints a client can send with a read
  (`LIBRADOS_OP_FLAG_FADVISE_DONTNEED` and `NOCACHE`). BlueStore does not keep such a read. That is #188.

## Keeping what is written

Tried as an aside (`.written`), since the first read of each object always misses. It is no clear gain: LRU at 1 % went from 21.4 to 14.1
on `conversation` and from 66.1 to 62.5 on `toolagent`, and from 96.5 to 97.7 on `agentx`. At 10 % it is better on all three (58.0 to
75.4, 82.6 to 91.5, 98.5 to 99.9).

## By requests

Where all objects have one size, the hits by requests are those by bytes. They differ in the `.mixed` cases, which have a table of their own in
`cache-sim.txt`. Means over the six of the real traces, against LRU:

| Cache | S3-FIFO by bytes | by requests | W-TinyLFU by bytes | by requests |
|---|---|---|---|---|
| 1 % | +3.2 | +2.4 | -2.2 | +3.5 |
| 2 % | 0.0 | +0.7 | -8.2 | -3.1 |
| 3 % | -3.3 | -2.7 | -12.5 | -8.1 |
| 5 % | -1.8 | -1.7 | -13.6 | -10.1 |
| 10 % | -0.1 | -0.1 | -9.0 | -5.8 |
| 2.4 GiB, one OSD | +1.9 | +3.2 | +2.9 | +8.2 |

The answer is the same. W-TinyLFU looks better by requests, as it prefers small objects, but still loses from 2 % on.

## What was simulated

- **Traces.** One object is what 512 tokens need, 1 MiB unless said otherwise. A request reads the stored
  objects from the start of its prompt and writes the missing ones.

| Trace | From | Requests | Data | Reads |
|---|---|---|---|---|
| `conversation` | Mooncake, one hour | 12,031 | 167 GiB | 103 GiB |
| `toolagent` | Mooncake, one hour | 23,608 | 156 GiB | 221 GiB |
| `agentx` | AgentX, 393 sessions, 32 at a time | 98,827 | 696 GiB | 40,527 GiB |
| `prompts` | made up: shared prompts by Zipf 0.9, and four times as much that is read once | | 242 GiB | 577 GiB |
| `4k-...` | made up: a million objects of 4 KiB, evenly or by Zipf 0.9 | | 3.8 GiB | 19 GiB |

- **Licences.** AgentX is marked Apache-2.0. The repository of Mooncake is under Apache-2.0; its folder of traces says nothing
  of its own. No trace is copied here: `run.sh` fetches them, at a fixed revision and with a checksum.
- **Cases.** `.host`: the clients keep 5 % of the data in their memory, and the store sees only what misses there. `.pool`: the
  pool holds half of the data, and the clients delete by LRU. `.model`, `.models`: one model eight times, or eight models
  once. `.copy`: all that is stored is read once, from the middle on. `.mixed`: objects of 256 KiB, 1, 4.5 and 9 MiB, by session.
- **The cache** as in `src/store/store.cc`: one for each of 4 cores, an entry over an eighth of it is not kept, an entry goes when its
  blocks are freed. With 1 or 16 cores (`.cores1`, `.cores16`) the three real traces differ by less than 0.6 points.
- **2Q** has BlueStore's settings (half for new entries, half remembered). With the paper's quarter (`.2q25`) it has 1.5 points less to 1.2 more.
- **W-TinyLFU** has a window fixed at 1 %; one that adapts may do better. Where several entries would have to go for a large one, that one must have been read
  more often than all of them together. This is one of several choices, and hard on large objects: the largest losses are in the `.mixed` cases.
  With one size it loses much too (15.1 points on `conversation` at 5 %).
- **Best possible** knows the future (Belady), and may keep an entry in part: with entries of different sizes too, nothing
  can have more hits by bytes. It counts the clients' reads alone, not those of a scan.
- **Checked** (`tests/cache_sim_test.cc`): each rule of each way by a sequence worked out by hand, LRU against a plain model, no way better than the best possible, and
  that against every possible choice on 200 small traces.

## What it cannot show

- **Time.** Whether more hits make a read or a first token faster, and what a way costs in CPU and memory. That is part 2.
- **Several requests at once.** Reads come one after the other here.
- **How `agentx` sessions overlap** is a choice: they have no common clock. With 128 at a time instead of 32 (`agentx.sessions128`) LRU has
  34.2 at 2.4 GiB instead of 68.1, and S3-FIFO 49.0 instead of 75.1. At 1 % S3-FIFO is then 2.5 points better, not 0.5 worse.
- **Other uses.** `prompts` and 4 KiB by Zipf gain more (up to 18 points), but they are made up, and were made so that
  a smart cache can win. On plain random reads all ways are the same, as they should be.

## Repeat it

```
bench/cache-sim/run.sh DIR && bench/cache-sim/table.py DIR
```

It takes about three minutes with 4 threads, 3 GB of disk and 5 GB of memory. `table.py DIR reads` counts requests, not bytes, and
`table.py DIR summary` makes the first table here.

All results: [cache-sim.txt](cache-sim.txt).
