#!/usr/bin/env python3
# Client side of pg-log-check.sh: objects with the longest names there may be, no
# data and one xattr. Runs where the test cluster's librados is.
#   pg-log-check.py POOL make SET COUNT   creates COUNT objects
#   pg-log-check.py POOL again SET COUNT  gives them another xattr
#   pg-log-check.py POOL snap SET COUNT   takes a snapshot, then writes 8 KiB to each
#   pg-log-check.py POOL check SET COUNT  each is there, with its xattr
#   pg-log-check.py POOL gone SET COUNT   none is there
#   pg-log-check.py POOL drop SET COUNT   removes them
#   pg-log-check.py POOL beside SET COUNT writes COUNT times 4 MiB, says so, writes 4 KiB
#                                         again and again until stdin ends, and removes all
#   pg-log-check.py POOL stream SET COUNT writes COUNT objects of 1 MiB, says so, and writes
#                                         them again and again until stdin ends, however long one
#                                         waits; then each is as written last. Removes them
#   pg-log-check.py POOL tick SET COUNT   gives COUNT objects in turn another xattr, ten times a second
#                                         until stdin ends, however long one waits; then each is as
#                                         written last. A second client reads COUNT others meanwhile,
#                                         and each is as written. Removes them all
#   pg-log-check.py POOL fill SET COUNT   writes COUNT times 1 MiB
#   pg-log-check.py POOL free SET COUNT   removes them, also if the pool is full
#   pg-log-check.py POOL pgs SET COUNT    prints COUNT locator keys, each with its PG
# With KEY,KEY,... after COUNT: in turn with these locator keys, so in their PGs.
import atexit
import json
import select
import sys
import threading
import time

import rados

pool, cmd, name, count = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_osd_op_timeout": "270" if cmd in ("stream", "tick") else "60"})
atexit.register(cluster.shutdown)
cluster.connect()
io = cluster.open_ioctx(pool)
keys = sys.argv[5].split(",") if len(sys.argv) > 5 else []


def at(i):
    if keys:
        io.set_locator_key(keys[i % len(keys)])


def key(i):
    n = "%s-%d-" % (name, i)
    return n + "n" * (2048 - len(n))


if cmd in ("make", "again", "snap", "drop"):
    running = []
    if cmd == "snap":
        io.set_self_managed_snap_write([io.create_self_managed_snap()])
    for i in range(count):
        with rados.WriteOpCtx() as op:
            if cmd == "make":
                op.new(rados.LIBRADOS_CREATE_IDEMPOTENT)
                op.set_xattr("i", str(i).encode())
            elif cmd == "again":
                op.set_xattr("i", b"again")
            elif cmd == "snap":
                op.write(b"s" * 8192)
            else:
                op.remove()
            at(i)
            running.append(io.operate_aio_write_op(op, key(i)))
        if len(running) == 64:
            running.pop(0).wait_for_complete()
    for c in running:
        c.wait_for_complete()
        if c.get_return_value() < 0:
            sys.exit("a write failed: %d" % c.get_return_value())
elif cmd in ("check", "gone"):
    there = {o.key for o in io.list_objects()}
    n = sum(key(i) in there for i in range(count))
    if n != (count if cmd == "check" else 0):
        sys.exit("%d of %d objects of %s are there" % (n, count, name))
    if cmd == "check":
        for i in range(0, count, max(count // 200, 1)):
            at(i)
            if io.get_xattr(key(i), "i") != str(i).encode():
                sys.exit("object %d has another's xattr" % i)
elif cmd == "stream":
    def data(n):
        return (b"%16d" % n) * (1 << 16)

    n, slowest = 0, 0
    while n < count or not select.select([sys.stdin], [], [], 0.02)[0]:
        t = time.time()
        at(n % count)
        io.write_full("%s-%d" % (name, n % count), data(n))
        n, slowest = n + 1, max(slowest, time.time() - t)
        if n == count:
            print("ready", flush=True)
    for i in range(count):
        at(i)
        last = n - 1 - (n - 1 - i) % count
        if io.read("%s-%d" % (name, i), 1 << 20) != data(last):
            sys.exit("object %d is not as written last" % i)
        io.remove_object("%s-%d" % (name, i))
    print("%d writes of 1 MiB, the slowest took %.1f s" % (n, slowest))
elif cmd == "tick":
    # Two clients, so that a read is sent also while a write waits.
    other = rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_osd_op_timeout": "270"})
    atexit.register(other.shutdown)
    other.connect()
    reads, end, bad = [], threading.Event(), []

    def reader():
        try:
            rio, n = other.open_ioctx(pool), 0
            while not end.is_set():
                o, t = "%s-read-%d" % (name, n % count), time.time()
                if rio.read(o) != o.encode():
                    raise ValueError("object %s is not as written" % o)
                reads.append(time.time() - t)
                n += 1
                end.wait(0.1)
        except Exception as e:
            bad.append("a read failed: %r" % e)

    for i in range(count):
        o = "%s-read-%d" % (name, i)
        io.write_full(o, o.encode())
    second = threading.Thread(target=reader)
    second.start()
    n, slowest, last = 0, 0, {}
    try:
        while n < count or not reads or not select.select([sys.stdin], [], [], 0.1)[0]:
            if bad:
                break
            o, t = "%s-%d" % (name, n % count), time.time()
            with rados.WriteOpCtx() as op:
                op.set_xattr("n", b"%d" % n)
                io.operate_write_op(op, o)
            last[o] = b"%d" % n
            n, slowest = n + 1, max(slowest, time.time() - t)
            if n == count:
                print("ready", flush=True)
    except Exception as e:
        bad.append("a write failed: %r" % e)
    end.set()
    second.join()
    if bad:
        sys.exit("; ".join(bad))
    for o, v in last.items():
        if io.get_xattr(o, "n") != v:
            sys.exit("object %s is not as written last" % o)
        io.remove_object(o)
    for i in range(count):
        io.remove_object("%s-read-%d" % (name, i))
    print("%d writes, the slowest took %.1f s" % (n, slowest))
    print("%d reads, the slowest took %.1f s" % (len(reads), max(reads)))
elif cmd == "fill":
    for i in range(count):
        at(i)
        io.write_full("%s-%d" % (name, i), bytes(1 << 20))
elif cmd == "pgs":
    for i in range(count):
        k = "%s%d" % (name, i)
        r, out, err = cluster.mon_command(
            json.dumps({"prefix": "osd map", "pool": pool, "object": k, "format": "json"}), b"")
        if r < 0:
            sys.exit("osd map: %d %s" % (r, err))
        print(k, json.loads(out)["pgid"])
elif cmd == "free":
    for i in range(count):
        with rados.WriteOpCtx() as op:
            op.remove()
            at(i)
            io.operate_write_op(op, "%s-%d" % (name, i), flags=64)  # LIBRADOS_OPERATION_FULL_TRY
elif cmd == "beside":
    for i in range(count):
        io.write_full("%s-data-%d" % (name, i), bytes(4 << 20))
    print("ready", flush=True)
    n, slowest = 0, 0
    while not select.select([sys.stdin], [], [], 0)[0]:
        t = time.time()
        io.write_full("%s-small-%d" % (name, n % 64), bytes(4096))
        n, slowest = n + 1, max(slowest, time.time() - t)
    for i in range(count):
        io.remove_object("%s-data-%d" % (name, i))
    for i in range(min(n, 64)):
        io.remove_object("%s-small-%d" % (name, i))
    print("%d small writes, the slowest took %.1f s" % (n, slowest))
else:
    sys.exit("unknown command")
