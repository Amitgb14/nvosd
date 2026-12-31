#!/usr/bin/env python3
# QD1 latency percentiles through librados (runs in the test cluster's
# mon container). Usage: lat.py POOL SECONDS BS [write|overwrite|read]
#   write: a new object per op (like rados bench write)
#   overwrite: random 4K-aligned offsets in 64 x 4 MiB objects
#   read: random 4K-aligned reads in the 64 x 4 MiB objects of 'overwrite'
# Objects created by 'write' are deleted at the end. "from" and "to": when it measured,
# in seconds since 1970, without the preparations and that deletion.
import atexit, os, random, sys, time
import rados

pool, secs, bs = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
mode = sys.argv[4] if len(sys.argv) > 4 else "write"
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
atexit.register(c.shutdown)  # also after an error
c.connect()
io = c.open_ioctx(pool)
atexit.register(io.close)
data = os.urandom(bs)
lat = []
prefix = f"lat_{os.getpid()}_"
if mode in ("overwrite", "read"):
    for i in range(64):
        try:
            if io.stat(f"ow_{i}")[0] == 4 << 20:
                continue
        except rados.ObjectNotFound:
            pass
        io.write_full(f"ow_{i}", os.urandom(4 << 20))
# warm up
for i in range(200):
    io.write_full(f"warm_{i % 10}", data)
begun = time.time()
end = time.monotonic() + secs
i = 0
while time.monotonic() < end:
    t = time.perf_counter_ns()
    if mode == "write":
        io.write_full(prefix + str(i), data)
    elif mode == "overwrite":
        io.write(f"ow_{random.randrange(64)}", data, random.randrange((4 << 20) // bs) * bs)
    else:
        io.read(f"ow_{random.randrange(64)}", bs, random.randrange((4 << 20) // bs) * bs)
    lat.append(time.perf_counter_ns() - t)
    i += 1
ended = time.time()
lat.sort()
pct = lambda p: lat[min(len(lat) - 1, int(len(lat) * p))] / 1000
print(f"{pool} {mode} bs={bs} ops={len(lat)} iops={len(lat)/secs:.0f} "
      f"avg={sum(lat)/len(lat)/1000:.1f}us p50={pct(.5):.1f}us p99={pct(.99):.1f}us "
      f"p99.9={pct(.999):.1f}us max={lat[-1]/1000:.0f}us from={begun:.3f} to={ended:.3f}")
if mode == "write":
    for j in range(i):
        io.remove_object(prefix + str(j))
