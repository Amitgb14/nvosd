#!/usr/bin/env python3
# Client side of slow-ops-check.sh. Runs where the test cluster's librados is.
#   slow-ops-check.py POOL put NAME       writes an object of 4 KiB
#   slow-ops-check.py POOL omap SECONDS   sets omap values of 256 KiB, 32 at once
import sys
import threading
import time

import rados

pool, what, arg = sys.argv[1:4]
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
cluster.connect()
io = cluster.open_ioctx(pool)


def omap(i, end):
    n = 0
    while time.monotonic() < end:
        with rados.WriteOpCtx() as op:
            io.set_omap(op, ("k%d" % (n % 4),), (bytes(256 << 10),))
            io.operate_write_op(op, "omap-%d" % i)
        n += 1


if what == "put":
    io.write_full(arg, bytes(4096))
elif what == "omap":
    end = time.monotonic() + float(arg)
    threads = [threading.Thread(target=omap, args=(i, end), daemon=True) for i in range(32)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
else:
    sys.exit("unknown: " + what)
