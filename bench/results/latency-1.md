# Latency work, round 1: replicated 4K QD1 writes toward 100 µs

> **Most likely unfair to BlueStore (#204).** Its store was in an image file, which BlueStore takes for a hard disk, so it ran
> with its settings for hard disks: one queue, not 8, and small writes went to the drive twice. How much that changes is
> not known; small writes are the likeliest to differ. To be measured again.

2026-12-17. Same test cluster and pools as M2.md (`nv3`: 3 nvosd OSDs,
`bs3`: 3 BlueStore OSDs, size 3, one host, no flushes). Raw output:
`lat-pinned-poll.txt`, `lat-pinned-epoll.txt`, `lat-unpinned-poll.txt`
(nvosd), `lat-bluestore-ref.txt` (BlueStore, same session). "Pinned":
each nvosd OSD's threads on their own physical core (CPUs 2, 3, 4) with
`taskset`; BlueStore is not pinned.

## Result

| | lat.py write avg / p50 / p99 / p99.9 | rados bench QD1 | QD16 IOPS |
|---|---|---|---|
| M2 nvosd, poll | 138-149 / 129-144 / 203-235 / 1.9 ms | 137-172 µs | 10.5-14.3k |
| M2 nvosd, epoll | 166 / 159 / 238 / 321 µs | 161 µs | 13.8k |
| **now, pinned, poll** | **123 / 118 / 164 / 401 µs** | **125 µs** | **22.3k** |
| now, unpinned, poll | 123 / 115 / 168 / 1.6 ms | 123 µs | 22.9k |
| now, pinned, epoll | 136 / 131 / 183 / 524 µs | 138 µs | 21.5k |
| BlueStore (same session) | 304-307 / 289-292 / 905-912 / 2.7 ms | 320 µs | 15.8k |

Worst write: M2 240 ms (checkpoint stall), now 5-12 ms.

Target (< 100 µs avg, < 200 µs p99): p99 met in every mode; the average
is 23 µs over (poll) — not met.

## What changed (commits 9bfaafe, 7c3293f, a14f185)

| change | effect |
|---|---|
| fuzzy, sliced, idle-priority store checkpoints | max 245-375 ms -> ~5 ms; p99.9 1.5-2 ms -> 0.4-0.5 ms; ~10 µs of the average |
| tcmalloc for nvosd-osd | glibc malloc made every CPU step 1.3-2.5x slower after minutes of load; avg 130-148 -> 118-124 µs; QD16 +50% |
| one io_submit per reactor pass | 2 x 7.5 -> ~9.5 µs per commit |
| one MOSDRepOp for both replicas | sends 22 -> 17-19 µs |
| store applies ops from the transaction (no decode), compact index values | commit CPU 8.7 -> 4-6 µs; a PG log entry no longer pins a whole repop buffer |
| frames written by sendmsg straight from send() | 6.8 -> 6.2-6.5 µs per message |
| pinning the OSD threads (environment) | p99.9 1.5 ms -> 0.4 ms (scheduler interference); average unchanged |

## Where a write's time goes now (pinned, poll, NVOSD_LAT=1, averages)

Server side, op arrival to reply sent: ~91 µs. The client (python,
librados, its thread wake-ups, both localhost hops) adds ~30 µs that
nvosd does not control.

| step on the critical path | now | floor on this box |
|---|---|---|
| arrival, checks, PG log entry, encode | 4-6 µs | ~5 |
| two repop sends, one after the other | 17 µs | 10 (5 if sent in parallel) |
| replica: receive, decode, append_log, store CPU | 13 µs | ~8 |
| replica: io_submit (record + data) | 9.4 µs | 4.8-5.6 (measured, same file system) |
| device write + completion | ~17 µs | 12-15 |
| replica reply + both network notices | ~13 µs | ~10 (raw loopback RTT 9.6 µs) |
| last ack -> client reply sent | ~10 µs | ~7 |

Floors measured here: loopback TCP ping-pong (4.7 KB / 300 B, busy-poll)
9.6 µs RTT, `send()` 4.9 µs; libaio O_DIRECT 4K writes on this XFS file,
QD1: io_submit 4.7 µs for two writes, 15 µs to completion.

So the server path's floor is ~60-65 µs (client-seen ~90-95 µs): under
100 µs needs nearly every step at its floor. Not available here: io_uring
(`kernel.io_uring_disabled = 2`), NVMe poll queues, a raw NVMe device
(the store is a file on XFS on LVM), and C-state control for the client
(no root).

## Next candidates

- Send the two repops in parallel (a send thread, or the second replica
  first on another core): ~7 µs.
- The 2x io_submit cost inside the OSD versus the same writes in a test
  program (~4 µs per commit, on the replica's critical path): not
  explained yet.
- Replica path: Ceph's PG log append (4 µs) and message decode.
- Measure on a raw NVMe device and with the client on another host:
  this box's floors (file system I/O path, loopback TCP done twice per
  hop on one CPU set) are not a deployment's.
