#!/usr/bin/env python3
# Client writes at and past the limits, for limits-check.sh (runs in the test
# cluster's mon container):
#   limits-check.py POOL refuse ROOM    writes that no OSD's log takes: refused. ROOM:
#                                       MiB that a PG may send at once (limits-check.sh)
#   limits-check.py POOL grow OBJECT    OBJECT's omap larger than one log record
#   limits-check.py POOL verify OBJECT  ... is as `grow` (and `touch`) left it
#   limits-check.py POOL touch OBJECT   one more key
#   limits-check.py POOL huge OBJECT    one omap value of 20 MiB (an older OSD takes it)
#   limits-check.py POOL small OBJECT   ... which goes again
#   limits-check.py POOL op OBJECT [S]  a write and a read of it, done in S seconds (10)
#   limits-check.py POOL toolong MIB BESIDE   a write of so much, more than a message may have:
#                                       refused; the client's next, to BESIDE, is answered,
#                                       and so are another client's reads of BESIDE meanwhile
#   limits-check.py POOL fill           many small writes (more than a short PG log keeps)
import os, struct, sys, time
import rados

MIB = 1 << 20
EFBIG, ENOSPC, ENAMETOOLONG, EMSGSIZE = 27, 28, 36, 90
pool, what = sys.argv[1:3]
c = rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_osd_op_timeout": sys.argv[4] if sys.argv[4:] and what not in ("snapwrite", "toolong") else "10" if what == "op" else "60"})
if what == "toolong":  # (or librados holds back the next op until this one is answered: 100 MiB)
    c.conf_set("objecter_inflight_op_bytes", str(4 << 30))
c.connect()
io = c.open_ioctx(pool)
failed = 0


def check(name, want, f):
    """f() gives 0 (or None), or raises; want: 0 or an errno."""
    global failed
    try:
        f()
        got = 0
    except rados.Error as e:
        got = abs(e.errno or 0) or -1
    failed += got != want
    print("%s %s: %d%s" % ("ok  " if got == want else "FAIL", name, got, "" if got == want else ", not %d" % want), flush=True)


def large(name, need, f):
    """No limit of the log, but it needs `need` MiB of room in each replica: more
    than a PG may send at once, on a small store with many PGs, is ENOSPC. True if
    it was done."""
    global failed
    try:
        f()
        got = 0
    except rados.Error as e:
        got = abs(e.errno or 0) or -1
    ok = got == 0 or (got == ENOSPC and need > room)
    failed += not ok
    print("%s %s: %d (needs %d MiB, a PG may send %d%s)" % ("ok  " if ok else "FAIL", name, got, need, room,
          ": not a test of the limit" if ok and got else ""), flush=True)
    return got == 0


def omap(obj, kv):
    with rados.WriteOpCtx() as op:
        io.set_omap(op, tuple(kv), tuple(kv.values()))
        io.operate_write_op(op, obj)


def many(obj, n, size):
    with rados.WriteOpCtx() as op:
        for i in range(n):
            io.set_omap(op, ("k%06d" % i,), (b"v" * size,))
        io.operate_write_op(op, obj)


def metadata(obj, size):  # cls_rbd's metadata_set: a class method that writes omap
    key, val = b"k", b"m" * size
    io.execute(obj, "rbd", "metadata_set",
               struct.pack("<II", 1, len(key)) + key + struct.pack("<I", len(val)) + val)


def value(i):
    return struct.pack("<I", i) * (MIB // 4)


room = int(sys.argv[3]) if what in ("refuse", "snapwrite") else 0
GROWN = 40  # MiB, in messages of 2: there is always room for such a one
if what == "refuse":
    check("a small omap write", 0, lambda: omap("o", {"k": b"v"}))
    ten = large("omap, 10 MiB (what an MDS may write)", 21, lambda: omap("o", {"k%d" % i: b"v" * MIB for i in range(10)}))
    check("omap, 30 MiB", EMSGSIZE, lambda: omap("o", {"k%d" % i: b"w" * MIB for i in range(30)}))
    check("the same to a new object", EMSGSIZE, lambda: omap("o-new", {"k": b"w" * (30 * MIB)}))
    check("one message, 300 ops of 100 KiB", EMSGSIZE, lambda: many("o", 300, 100 << 10))
    check("a class method, 30 MiB", EMSGSIZE, lambda: metadata("o", 30 * MIB))
    check("a class method, 1 MiB", 0, lambda: metadata("o", MIB))
    check("an xattr of 30 MiB", EMSGSIZE, lambda: io.set_xattr("o", "x", b"x" * (30 * MIB)))
    check("an xattr name of 100 bytes", 0, lambda: io.set_xattr("o", "n" * 100, b"x"))
    check("an xattr name of 101 bytes", ENAMETOOLONG, lambda: io.set_xattr("o", "n" * 101, b"x"))
    check("an object name of 2049 bytes", ENAMETOOLONG, lambda: io.write("n" * 2049, b"x"))
    check("data, 91 MiB", EMSGSIZE, lambda: io.write("o", b"d" * (91 * MIB)))
    check("data, 200 MiB", EMSGSIZE, lambda: io.write("o", b"d" * (200 * MIB)))  # (read, and refused)
    check("data, 4 MiB", 0, lambda: io.write("o", b"d" * (4 * MIB)))
    large("data, 64 MiB", 65, lambda: io.write("o", b"d" * (64 * MIB)))
    check("a write past the largest object", EFBIG, lambda: io.write("o", b"d", 128 * MIB))
    check("a write near 2^64", EFBIG, lambda: io.write("o", b"d", 2**64 - 1))
    check("truncate to 2^63", EFBIG, lambda: io.trunc("o", 2**63))
    check("writesame, 1 byte 2^31 - 1 times", EFBIG, lambda: io.writesame("o", b"s", 2**31 - 1, 0))
    check("writesame, 1 byte 100 Mi times", EMSGSIZE, lambda: io.writesame("o", b"s", 100 * MIB, 0))
    check("writesame, 1 byte 1 Mi times", 0, lambda: io.writesame("o", b"s", MIB, 0))
    if io.read("o", MIB + 1) != b"s" * MIB + b"d":
        failed += 1
        print("FAIL the data is not what the writes let through say")
    with rados.ReadOpCtx() as op:
        it, _ = io.get_omap_vals(op, "", "", 100)
        io.operate_read_op(op, "o")
        got = {k: v for k, v in it}
    want = {"k": b"v", **{"k%d" % i: b"v" * MIB for i in range(10 if ten else 0)}, "metadata_k": b"m" * MIB}
    if got != want:
        failed += 1
        print("FAIL the omap is not what the writes let through say:", {k: len(v) for k, v in got.items()})
    check("the refused object does not exist", 2, lambda: io.stat("o-new"))
    io.remove_object("o")
elif what == "grow":
    io.write_full(sys.argv[3], b"data" * 5000)
    for i in range(0, GROWN, 2):
        omap(sys.argv[3], {"k%04d" % j: value(j) for j in range(i, i + 2)})
elif what == "huge":
    omap(sys.argv[3], {"huge": b"h" * (20 * MIB)})
elif what == "small":
    with rados.WriteOpCtx() as op:
        io.remove_omap_keys(op, ("huge",))
        io.operate_write_op(op, sys.argv[3])
elif what == "toolong":  # (both go to one OSD, on one connection)
    # Another client reads a small object there, again and again until the long one is answered. The last of
    # these reads run while the OSD reads the long one: 100 ms are too short for so much.
    c2 = rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_osd_op_timeout": "30"})
    c2.connect()
    io2 = c2.open_ioctx(pool)
    io2.write_full(sys.argv[4], b"d")
    reads = []  # (begin, end)
    data = b"d" * (int(sys.argv[3]) * MIB)
    done = io.aio_write("toolong", data)
    beside = io.aio_write(sys.argv[4], b"d")
    end = time.time() + 30
    if done.is_complete():
        print("FAIL the client's next op was not sent before the long one was answered", flush=True)
        failed += 1
    while time.time() < end and not done.is_complete():
        t = time.time()
        io2.read(sys.argv[4], 1)
        if not done.is_complete():
            reads.append((t, time.time()))
    answered = time.time()
    while time.time() < end and not beside.is_complete():
        time.sleep(0.01)
    late = sum(answered - 0.1 <= t for t, _ in reads)
    longest = max((e - t for t, e in reads), default=30)
    ok = late > 0 and longest < 5
    failed += not ok
    print("%s another client's reads meanwhile: %d, %d of them in the last 100 ms, the longest %.0f ms"
          % ("ok  " if ok else "FAIL", len(reads), late, longest * 1000), flush=True)
    for name, op, want in ("a write of %s MiB" % sys.argv[3], done, -EMSGSIZE), ("the client's next one", beside, 0):
        got = op.get_return_value() if op.is_complete() else "no answer in 30 s"
        failed += got != want
        print("%s %s: %s" % ("ok  " if got == want else "FAIL", name, got), flush=True)
    sys.stdout.flush()
    os._exit(failed)  # (a shutdown would wait for a write without an answer)
elif what == "op":
    try:
        omap(sys.argv[3], {"op": b"1"})
        with rados.ReadOpCtx() as op:
            it, _ = io.get_omap_vals_by_keys(op, ("op",))
            io.operate_read_op(op, sys.argv[3])
            failed = dict(it) != {"op": b"1"}
    except rados.Error as e:
        print(abs(e.errno or 0))
        failed = 1
elif what == "snapwrite":  # the first write after a snapshot copies the omap, and that counts twice
    done = large("a small write after a snapshot of %d MiB of omap" % GROWN, 2 * GROWN + 1,
                 lambda: omap(sys.argv[4], {"touched": b"1"}))
    if not failed and not done:
        sys.exit(3)
elif what == "touch":
    omap(sys.argv[3], {"touched": b"1"})
elif what == "fill":
    done = [io.aio_write_full("f%d" % i, b"f") for i in range(400)]
    for d in done:
        d.wait_for_complete()
        failed += d.get_return_value() < 0
elif what == "verify":
    got, after = {}, ""
    while True:
        with rados.ReadOpCtx() as op:
            it, _ = io.get_omap_vals(op, after, "", 8)
            io.operate_read_op(op, sys.argv[3])
            part = {k: v for k, v in it}
        if not part:
            break
        got.update(part)
        after = max(part)
    want = {"k%04d" % j: value(j) for j in range(GROWN)}
    want["touched"] = b"1"
    if got != want or io.read(sys.argv[3], 1 << 20) != b"data" * 5000:
        failed += 1
        print("FAIL %s: %d of %d keys" % (sys.argv[3], len(got), len(want)))
sys.exit(1 if failed else 0)
