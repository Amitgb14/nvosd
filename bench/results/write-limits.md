# What the write limits (#97) cost a 4 KiB write (#110)

2026-12-23. `nvosd-osd` before (7c47425) and after (c7658b2, merged as 0d8c405):
three OSDs of one core on one host, size 3, stores in image files on the machine's
NVMe drive, no flushes. Raw output: `write-limits-cpu.txt`, `write-limits-iops.txt`.

**About 64 ns of CPU time, 0.05 % of what a write costs the OSDs at QD16. Nothing to
make faster.** The runs on the cluster show no cost, but they are too noisy to rule
out 5 % by themselves.

## The code alone

Thread CPU time in ns, the best of 60 times 4000 calls:

| | ns |
|---|---|
| `check_message`, with its limits from the configuration | 1 |
| `check_record`, a client's 4 KiB write | 49-56 |
| the same with the PG log entry and an object_info in it | 62-73 |
| `Txn::record_bound` alone, the same two | 2 and 9 |
| `Refusals::changed`, `only_deletes`, `log_trim` | 0.5, 1.5 and 0.5 |
| an op's `OpCtx`: made, 4 KiB written, finished, checked | 301 before, 365 after |
| for scale: `from_ceph`, which each OSD does with each write | 1330 |

`check_record` has the quick way for small transactions already: it adds up what the
transaction says of itself, and translates it only if that could be too much.

## CPU time per write, all three OSDs

`write-cost.sh cpu` in an earlier form, 6 rounds, `--no-poll`, with other work on the
machine:

| | before | after | difference | 95 % |
|---|---|---|---|---|
| QD1 | 225 us | 222 us | -1.0 % | -6.9 to +5.4 % |
| QD16 | 125 us | 127 us | +1.6 % | -4.0 to +7.5 % |
| QD64 | 103 us | 96 us | -5.9 % | -15.4 to +4.6 % |

## IOPS

`write-cost.sh iops`, all other test clusters stopped. 10 whole rounds of 11: the time
was up.

| | before | after | difference | 95 % |
|---|---|---|---|---|
| QD1 | 1523 | 1234 | -10.5 % | -28.3 to +11.7 % |
| QD16 | 13025 | 13151 | +1.6 % | -6.8 to +10.8 % |
| QD64 | 19799 | 18784 | -4.2 % | -19.3 to +13.6 % |

- The 14 % at QD16 that four rounds had suggested are ruled out, by both runs.
- 5 % are not. The difference within a round varies by 12 % at QD16 (standard
  deviation), so it would take some 100 rounds, well over an hour of a quiet machine.
- QD1 has its -10.5 % from the first round (4305 against 1636); without it -1.6 %
  (-7.4 to +4.6 %).
- Both builds became slower during the run: QD1 from 4300 to 1200, QD16 from 16500 to
  some 10000. The cause is not known. Such a drift falls on both, as the order
  changes from round to round, but it widens the ranges.
