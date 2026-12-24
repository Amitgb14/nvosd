# What the write limits (#97) cost a 4 KiB write (#110)

2026-12-23. `nvosd-osd` before (7c47425) and after (c7658b2, merged as 0d8c405):
three OSDs of one core on one host, not pinned, size 3, stores in image files on the
machine's NVMe drive, no flushes. Raw output: `write-limits-op-cost.txt`,
`write-limits-cpu.txt`, `write-limits-slowdown.txt`.

**About 0.1 us of CPU time, some 0.1 % of what a write costs the OSDs. Nothing to
make faster.** This rests on the micro-benchmark. The CPU time on a cluster shows
no cost, but does not rule out 5 % by itself. IOPS before and after are not measured
yet: the first numbers here (in 370d805) were withdrawn, as they came from bursts of
2000 writes to new objects, not from a fixed time.

## The code alone

`nvosd-op-cost`, thread CPU time in ns, the best of 60 times 4000 calls, two runs:

| | ns |
|---|---|
| `check_message`, with its limits from the configuration | 1 |
| `check_record`, a client's 4 KiB write | 53-54 |
| the same with the PG log entry and an object_info in it | 69-70 |
| `Txn::record_bound` alone, the same two | 2 and 9 |
| `Refusals::changed`, `only_deletes`, `log_trim` | 0.5, 1.4 and 0.5 |
| an op's `OpCtx`: made, 4 KiB written, finished, checked | 302-309 before, 394-411 after |
| for scale: `from_ceph`, which each OSD does with each write | 1330-1360 |

Other runs had 64 to 92 ns between before and after instead of these 91 and 103.
`check_record` has the quick way for small transactions already: it adds up what the
transaction says of itself, and translates it only if that could be too much.

## CPU time per write, all three OSDs

`write-cost.sh cpu`, 8 whole rounds, with other work on the machine:

| | before | after | difference | 95 % |
|---|---|---|---|---|
| QD1 | 184.2 us | 189.9 us | +3.1 % | -4.2 to +11.0 % |
| QD16 | 116.6 us | 113.4 us | -2.6 % | -10.7 to +6.1 % |
| QD64 | 91.1 us | 92.2 us | +1.3 % | -7.8 to +11.4 % |

## Does nvosd get slower as it runs?

The withdrawn run (370d805, `write-limits-iops.txt`) lost a third of its IOPS within nine minutes, with both builds (QD16
from 16500 to 10000), while its pool grew to 198,000 objects. Looked at again, with the
build after #97 and other work on the machine:

- **Overwrites: no.** QD16 stayed at 18000 to 24000 IOPS and QD64 at 26000 to 30000 for
  eight minutes, with 200,000 objects more in the pool or without them.
- **New objects: in stretches.** At QD16 most steps of 20,000 objects ran at 13600 to
  19500 IOPS with no write above 5 ms. Around 240,000 it fell to 9200, with one write
  of 853 ms, then went back to 17000. On another cluster the step from 160,000 to
  200,000 was slow both times (11000 instead of 18000). The likely cause is found since
  (#116): during a checkpoint, writes wait for free space that is there, as the store
  keeps three times what it needs. It hits small stores and nearly full ones. A single
  store without a cluster shows it (up to 750 ms); on a cluster it is not shown yet.
  (The raw file's KiB per write are of the whole drive, mostly other jobs' work.)
- **The drive was not slow before the stages:** 4 KiB writes to a plain file next to it
  reached 53000 to 69000 IOPS at QD1 before each. They were not measured during a slow
  stretch. After the last stage it was 48000, and at QD16 145000 instead of some
  310000 to 340000.
- **Not explained:** the steady decline of the withdrawn run, which did not come back,
  and QD1 at some 800 IOPS in the first minute of one cluster (later 5000 to 8000).
