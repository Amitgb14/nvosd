#!/usr/bin/env python3
# Client side of hung-check.sh: writers that append records to an object each, one
# after the other, and read back what they wrote. Runs where the test cluster's
# librados is.
#   hung-check.py POOL PREFIX WRITERS   until stdin ends; then checks that each record
#       that was acknowledged is there once, in order, and nothing else but the
#       last one, and says how many there were and how long the longest wait was.
import select
import sys
import threading
import time

import rados

pool, prefix, count = sys.argv[1], sys.argv[2], int(sys.argv[3])
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
cluster.connect()
io = cluster.open_ioctx(pool)
SIZE = 4096
stop = threading.Event()
acked, wrong, longest = [0] * count, [], [0.0] * count


def record(i, n):
    return (b"%s-%d:%d;" % (prefix.encode(), i, n)).ljust(SIZE, b".")


def writer(i):
    name = "%s-%d" % (prefix, i)
    n = 0
    while not stop.is_set():
        t = time.monotonic()
        io.append(name, record(i, n))
        acked[i] = n = n + 1
        back = n // 2
        if io.read(name, SIZE, back * SIZE) != (record(i, back) if back < n else b""):
            wrong.append("%s: record %d read back is another" % (name, back))
            return
        longest[i] = max(longest[i], time.monotonic() - t)
        time.sleep(0.01)


threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(count)]
for t in threads:
    t.start()
print("started", flush=True)
while not select.select([sys.stdin], [], [], 1)[0]:
    pass
stop.set()
end = time.monotonic() + 60
for t in threads:
    t.join(max(0, end - time.monotonic()))
if any(t.is_alive() for t in threads):
    print("%d of %d writers still wait for an answer; %d records acknowledged" %
          (sum(t.is_alive() for t in threads), count, sum(acked)), flush=True)
    import os
    os._exit(3)
for i in range(count):
    name = "%s-%d" % (prefix, i)
    size = io.stat(name)[0]
    if size != acked[i] * SIZE:
        wrong.append("%s: %d records acknowledged, %d bytes" % (name, acked[i], size))
    for n in range(acked[i]):
        if io.read(name, SIZE, n * SIZE) != record(i, n):
            wrong.append("%s: record %d of %d is not what was written" % (name, n, acked[i]))
            break
for w in wrong[:5]:
    print(w)
print("%d records, the longest wait %.1f s" % (sum(acked), max(longest)), flush=True)
cluster.shutdown()
sys.exit(1 if wrong else 0)
