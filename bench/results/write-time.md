# Where a 4 KiB write's time goes now, next to 17 December (#205)

2026-12-30, `nvosd-osd` of main 5b3759d (with #215). `bench/write-time.sh` at 6f29d71, five turns. Raw output of all runs: `write-time.txt`.
The numbers of 17 December are those of `latency-1.md`: one run then, so its own spread is not known.

**A write takes longer than on 17 December: 150 us instead of 123 for a new object (+22 %), 141 instead of 127 for an overwrite
(+11 %), one at a time, three copies.** No step got faster. Half of what a new object lost is CPU time on the replica. This is a measurement
only: which changes since then cost it was not looked into.

## Where the time goes, us

Averages; the median of the five turns, and the lowest to the highest. "Worse": every turn is above the old number, by more than 1 us.

| Step on the critical path | 17 December | New objects | | Overwrites |
|---|---|---|---|---|
| arrival, checks (arrival to submit) | 4 to 6 | 8.0 (8.0 to 8.0) | worse | 6.8 (6.6 to 7.0) |
| two repop sends, one after the other | 17 | 19.0 (18.7 to 19.0) | worse | 19.0 (18.6 to 19.2) |
| **replica: receive, decode, PG log, store CPU** | 13 | **26.3** (21.4 to 26.6) | **worse** | 19.9 (19.3 to 20.1) |
| replica: `io_submit` (record and data) | 9.4 | 10.0 (9.9 to 10.2) | same | 9.9 (9.9 to 10.1) |
| device write and completion | 17 | 20.0 (19.9 to 20.7) | worse | 20.7 (20.5 to 21.1) |
| **replica reply and both network notices** | 13 | **21.7** (20.7 to 22.2) | **worse** | 21.1 (20.2 to 21.6) |
| last ack to client reply sent | 10 | 12.7 (12.3 to 13.3) | worse | 12.8 (12.5 to 13.0) |
| **arrival to reply sent** | **91** | **117** (112 to 118) | worse | 110 (110 to 111) |
| the client, and both ways to it | 30 | 34.5 (33.3 to 34.9) | worse | 34.2 (31.7 to 35.5) |

- **Replica, +13 us:** 17.3 us of the 26.3 go into handing the transaction to the store (overwrites: 11.3), 14.3 of them into what the OSD calls "store commit, sync
  part" (overwrites: 9.0). What that part took then is not known: the "commit CPU" of 4 to 6 us in `latency-1.md` is probably another, narrower timer ("commit cpu: ops, record, apply",
  which came with the same commit, 7c3293f), so the two are not to be compared. These runs did not keep that line; `write-time.py` does from now on. The PG log takes 4 us, as it did.
- **The first turn is a case of its own for new objects:** its replica step took 21.4 us, turns 2 to 5 took 26.3, 26.6, 26.0 and 26.3. The store's part was 11.3, then 14.3 to 14.7; arrival to
  reply 112.4, then 116.6 to 118.4. Runs 1 and 2 show the same step in the store's part from turn 1 to 2 (12.0 to 15.0, and 12.0 to 14.7); overwrites do not show it in run 3. So a new object seems to cost more
  once the store has been written to; why was not looked into. By turn 1 alone the replica lost 8 us, not 13, and how much had been written before on 17 December is not known. **Compare only the same turns.**
- **Reply and notices, +9 us:** 9.6 of the 21.7 us are on the replica, from the commit to the reply on its way. That part was not listed apart then, so where the 9 us come from is not known.
- The network layer itself takes little: encoding, decoding and framing 0.4 to 0.5 us each for a message, writing to the socket 7.7 us (6.2 to 6.5 then).

## What the client sees, us (without `NVOSD_LAT`)

| | 17 December | New objects | 17 December | Overwrites |
|---|---|---|---|---|
| average | 123 | 150 (146 to 152) | 127 | 141 (137 to 143) |
| p50 | 118 | 146 (143 to 148) | 124 | 137 (132 to 141) |
| p99 | 164 | 192 (179 to 194) | 169 | 187 (180 to 193) |
| p99.9 | 401 | 827 (523 to 852) | 430 | 855 (766 to 884) |

All worse. `NVOSD_LAT=1`, on while the steps are measured, adds 1 to 3 us to the average.

## Setup, and what differs from 17 December

- **The same:** the machine (Ryzen 7 7700X, Samsung 990 PRO, XFS on LVM), size 3 with 32 PGs, three OSDs of one core, each with all its threads
  on one CPU (2, 3, 4), always polling, no flushes; one librados client in Python (`lat.py`) on the same machine.
- **Other than then:**
  - The store files were written through before (next section). On 17 December the pools were those of M2, so written to for a while, but nobody looked.
  - Five turns of 20 s with `NVOSD_LAT=1` and 10 s without, not one of 15 s. The OSDs start anew before each half.
  - No BlueStore OSDs beside them.
  - Kernel 6.12.0-211.43.1, CPU governor "performance"; neither was noted then, so a part of the difference can come from there.
  - The steps come from what the OSD reports. How `latency-1.md` reckoned them is not written down in every case, so single steps compare less surely
    than the sum and what the client sees.
- **While it ran:** nothing else of ours; load 3.3 to 3.8, of which 3 are the polling OSDs.

## Three runs, and why only the third counts

| Run | Store files | Result |
|---|---|---|
| 1 | new | turns 1 to 3 of 5 disturbed: 0.2 to 2.3 ms on average, but for the last two writings of turn 3; from there on steady, 141 to 158 us |
| 2 | new, with a record of the threads on CPUs 2 to 4 | stopped after two disturbed turns: 0.2 to 2.3 ms |
| 3 | written through first | all five turns steady: 137 to 153 us |

"Disturbed": a writing of the turn takes 400 us or more on average. In a new file on XFS each block is "unwritten" until its first write. To complete such a write a kernel thread needs
15 to 28 us on the OSD's CPU, not 1.2, and beside an OSD that polls it waits for the scheduler's tick, 1 ms and more. In run 2 these threads waited for a CPU 0.8 to 0.9 s of
each second in all but one of the writings (0.3 s in that one); in run 3 at most 1 ms (the lines "W" of the raw output; run 1 has no such record). That the longer work is XFS's change of the block from "unwritten"
to written fits all of this, but it was not traced. So runs 1 and 2 measure a new file, not nvosd's write path. That is a fault of its own, #227.

Written through, for each OSD while it is stopped, with `f` its store file:

    dd if=$f of=$f.new bs=4M oflag=direct conv=fsync && cmp $f $f.new && mv $f.new $f
    filefrag -v $f | grep -c unwritten    # 0
