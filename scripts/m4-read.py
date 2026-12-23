#!/usr/bin/env python3
# Client reads of damaged copies, for m4-check.sh (runs in the test cluster's
# mon container):
#   m4-read.py POOL write         the objects; prints "KIND NAME SNAP" of each
#   m4-read.py POOL check GROUP   GROUP's reads give what was written
#   m4-read.py POOL none          an object without a good copy: an error, never
#                                 other bytes, until it is written again
# The check damages the byte at DAMAGE of each object between write and check.
import errno, json, random, struct, sys
import rados

STATE = "/tmp/m4-read.json"
SIZE, DAMAGE = 100000, 50000
pool, cmd = sys.argv[1:3]
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
c.conf_set("rados_osd_op_timeout", "60")
c.connect()
io = c.open_ioctx(pool)


def data(name):
    return random.Random(name).randbytes(SIZE)


def same(what, got, want):
    if got != want:
        sys.exit("%s: read %d bytes that are not what was written (%d)" % (what, len(got), len(want)))


def object_map(name):
    return io.execute(name, "rbd", "object_map_load", b"", 2 * SIZE)[1]


if cmd == "write":
    maps, snap = {}, None
    names = [(g, k) for g in ("stopped", "running") for k in ("full", "part", "far", "many", "compare", "write", "snap", "shared")]
    for g, k in names:
        io.write_full(g + "-" + k, data(g + "-" + k))
    io.create_snap("m4read")
    snap = io.lookup_snap("m4read").snap_id
    for g in ("stopped", "running"):
        io.write_full(g + "-snap", data("new"))        # the clone has blocks of its own
        io.write(g + "-shared", b"new", 0)             # and here the head's
        # A class method that reads data.
        io.execute(g + "-class", "rbd", "object_map_resize", struct.pack("<QB", 4 * SIZE, 1))
        maps[g] = object_map(g + "-class").hex()
        names.append((g, "class"))
    io.write_full("none", data("none"))
    with open(STATE, "w") as f:
        json.dump({"snap": snap, "maps": maps}, f)
    for g, k in names:
        print(g, g + "-" + k, snap if k == "snap" else "head")
elif cmd == "check":
    g = sys.argv[3]
    with open(STATE) as f:
        st = json.load(f)
    n = lambda k: g + "-" + k
    # Another block than the damaged one, that one in part, all.
    same("another block", io.read(n("far"), 4096, 0), data(n("far"))[:4096])
    same("a part", io.read(n("part"), 3000, DAMAGE - 1000), data(n("part"))[DAMAGE - 1000:DAMAGE + 2000])
    same("all", io.read(n("full"), SIZE + 1), data(n("full")))
    got = []
    ops = [io.aio_read(n("many"), SIZE, 0, lambda _, d: got.append(d)) for _ in range(32)]
    for o in ops:
        o.wait_for_complete_and_cb()
    for d in got:
        same("many at once", d or b"", data(n("many")))
    if len(got) != 32:
        sys.exit("many at once: %d answers of 32" % len(got))
    # A compare in a write.
    with rados.WriteOpCtx() as op:
        op.cmpext(data(n("compare"))[DAMAGE:DAMAGE + 100], DAMAGE)
        op.write(b"compared", 0)
        io.operate_write_op(op, n("compare"))
    same("after a compare", io.read(n("compare"), SIZE), b"compared" + data(n("compare"))[8:])
    # Writes that leave the damage in place, then a read.
    io.write(n("write"), b"x" * 1000, DAMAGE + 10)
    io.append(n("write"), b"more")
    w = data(n("write"))
    same("after writes", io.read(n("write"), SIZE + 10), w[:DAMAGE + 10] + b"x" * 1000 + w[DAMAGE + 1010:] + b"more")
    if object_map(n("class")).hex() != st["maps"][g]:
        sys.exit("a class method got other data")
    # At the snapshot, then the head.
    io.set_snap_read(st["snap"])
    same("a clone", io.read(n("snap"), SIZE), data(n("snap")))
    same("a clone with shared blocks", io.read(n("shared"), SIZE), data(n("shared")))
    io.set_snap_read(rados.LIBRADOS_SNAP_HEAD)
    same("the head of the clone", io.read(n("snap"), SIZE), data("new"))
    same("the head with shared blocks", io.read(n("shared"), SIZE), b"new" + data(n("shared"))[3:])
    same("another block's object", io.read(n("far"), SIZE), data(n("far")))
elif cmd == "none":
    for _ in range(3):
        try:
            io.read("none", SIZE)
            sys.exit("a read of an object without a good copy did not fail")
        except rados.Error as e:
            if getattr(e, "errno", None) != errno.EIO:
                sys.exit("a read of an object without a good copy: %r, not EIO" % e)
    same("its other blocks", io.read("none", 4096, 0), data("none")[:4096])
    io.write_full("none", data("again"))
    same("written again", io.read("none", SIZE), data("again"))
else:
    sys.exit("unknown command")
