# Would a smarter cache than LRU give a KV cache more hits? (#184, part 1)

A simulation of the data cache of `nvosd-osd`, from 28 December 2026. No cluster was used, and no time was measured: these
are hits only.

## Answer

**It depends on how large the cache is beside the data that is used at the same time.** On three real traces of LLM
requests, points of hits by bytes against LRU, over all their cases without a scan (least, most and mean):

| Cache | 2Q | ARC | S3-FIFO | W-TinyLFU |
|---|---|---|---|---|
| 1 % of the data, and 2.4 GiB | -2.3 to +6.4, +2.0 | -3.5 to +6.7, +0.9 | -3.4 to +8.5, **+3.0** | -22.6 to +11.3, +2.4 |
| 5 and 10 % | -3.5 to 0, -1.1 | -4.5 to 0, -0.9 | -6.6 to 0, -1.0 | -22.8 to 0, -7.1 |
| 25 and 50 % | 0 | 0 | 0 | -6.1 to 0, -0.2 |

- **Small cache:** S3-FIFO gains most. The limit of the ticket, 3 points, is passed: +5.3 on `conversation` at 1 %, +7.0 on
  `agentx` at 2.4 GiB. That is the usual case for nvosd: 2.4 GiB is what the default `osd_memory_target` of 4 GiB
  leaves for data at most, and a pool has hundreds of GiB.
- **From about 2 to 5 % on, LRU is as good or better.** No way is better than LRU everywhere.
- **W-TinyLFU is out:** in many cases it loses more than 10 points. (Its window is fixed at 1 % here; one that adapts may do better.)
- **What is let in matters more than what goes.** Where a client loads models through the cache, LRU loses up to 18 points; see below.

## A model that is loaded in between

`conversation`, hits by bytes of the KV cache's reads, percent. Eight models, each a tenth of the data, are read once each:

| Cache | LRU | ARC | S3-FIFO | LRU, the models' reads not kept |
|---|---|---|---|---|
| 1 % | 19.2 | 22.9 | 25.5 | 21.4 |
| 5 % | 36.1 | 44.1 | 41.9 | **54.3** |
| 10 % | 42.5 | 48.6 | 47.6 | **58.0** |

The last column is LRU without the models: they then change nothing.

What goes into the cache in `nvosd-osd` today, by the code:

- **Deep scrub, recovery and backfill do not:** they use `Store::read_verify()`, which leaves the data cache alone. The
  ticket's example of a backfill that pushes everything out does not happen.
- **What is written does not,** so the first read of an object always goes to the drive.
- **Every client read does.** nvosd does not look at the hints a client can send with a read
  (`LIBRADOS_OP_FLAG_FADVISE_DONTNEED` and `NOCACHE`). BlueStore does not keep such a read.

## Keeping what is written

Tried as an aside, since the first read of each object always misses. It is no clear gain: LRU at 1 % went from 21.4 to 14.1
on `conversation` and from 66.1 to 62.5 on `toolagent`, and from 96.5 to 97.7 on `agentx`. At 10 % it is better on all three (58.0 to
75.4, 82.6 to 91.5, 98.5 to 99.9). Where the clients have memory of their own, it gives nothing at 1 %.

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
  blocks are freed. With 1 or 16 cores `conversation`, `toolagent` and `agentx` differ by less than 0.6 points at 1 and 5 %.
- **2Q** has BlueStore's settings (half for new entries, half remembered); the paper's quarter differs by less than 1 point on the
  Mooncake traces.
- **Best possible** knows the future (Belady), and may keep an entry in part: with entries of different sizes too, nothing
  can have more hits by bytes. It counts the clients' reads alone, not those of a scan.
- **Checked** (`tests/cache_sim_test.cc`): cases worked out by hand, LRU against a plain model, no way better than the best possible, and
  that against every possible choice on 200 small traces.

## What it cannot show

- **Time.** Whether more hits make a read or a first token faster, and what a way costs in CPU and memory. That is part 2.
- **Several requests at once.** Reads come one after the other here.
- **How `agentx` sessions overlap** is a choice: they have no common clock. With 128 at a time instead of 32 LRU has
  34.2 at 2.4 GiB instead of 68.1, and S3-FIFO 49.0 instead of 75.1.
- **Other uses.** `prompts` and 4 KiB by Zipf gain more (up to 13 points), but they are made up, and were made so that
  a smart cache can win. On plain random reads all ways are the same, as they should be.

## Repeat it

```
bench/cache-sim/run.sh DIR && bench/cache-sim/table.py DIR
```

It takes about two minutes with 4 threads, 3 GB of disk and 5 GB of memory. `table.py DIR reads` counts reads, not bytes.

All results: [cache-sim.txt](cache-sim.txt).
