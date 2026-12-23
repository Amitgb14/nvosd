#!/usr/bin/env python3
# Client reads of damaged copies, for m4-check.sh (runs in the test cluster's
# mon container):
#   m4-read.py POOL write         the objects; prints "KIND NAME SNAP" of each
#   m4-read.py POOL check GROUP   GROUP's reads give what was written
#   m4-read.py POOL good NAME     this object is as it was written
#   m4-read.py POOL eio NAME      a read of its damaged block is an error, never
#                                 other bytes; another block can be read
#   m4-read.py POOL order NAME    a write that has to read the damaged block, and
#                                 later ones, are applied in the order they came
#   m4-read.py POOL again NAME    it is written again, and can be read
#   m4-read.py POOL fill LEFT CORES...
#                                 fills the pool, which has one PG, until LEFT
#                                 bytes, or a little more, are free on the fullest
#                                 core of an OSD. CORES: of osd.0, osd.1, ...
#   m4-read.py POOL drain         removes what fill wrote
# The check damages the byte at DAMAGE of each object between write and check.
import errno, json, random, struct, sys, time
import rados

STATE = "/tmp/m4-read.json"
SIZE, DAMAGE, LARGE = 100000, 50000, 64 << 20
FILL = 4 << 20
pool, cmd = sys.argv[1:3]
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
c.conf_set("rados_osd_op_timeout", "60")
c.connect()
io = c.open_ioctx(pool)


def data(name):
    return random.Random(name).randbytes(LARGE if name == "large" else SIZE)


def omap(name):
    return {"k%04d" % i: random.Random(name + str(i)).randbytes(1000) for i in range(1000)}


# Bytes free for the PG where it has the least. An OSD says how full its fullest
# core is, as a share of all it has: a core has its part of that.
def free(cores):
    _, out, _ = c.mgr_command(json.dumps({"prefix": "pg dump", "dumpcontents": ["osds"], "format": "json"}), b"")
    d = json.loads(out)
    return min(o["statfs"]["available"] // cores[o["osd"]] for o in d.get("osd_stats", d))


def same(what, got, want):
    if got != want:
        sys.exit("%s: read %d bytes that are not what was written (%d)" % (what, len(got), len(want)))


def object_map(name):
    return io.execute(name, "rbd", "object_map_load", b"", 2 * SIZE)[1]


if cmd == "write":
    maps, snap = {}, None
    names = [(g, k) for g in ("stopped", "running") for k in ("full", "part", "far", "many", "compare", "write", "omap", "snap", "shared")]
    for g, k in names:
        io.write_full(g + "-" + k, data(g + "-" + k))
        if k == "omap":
            kv = omap(g + "-omap")
            with rados.WriteOpCtx() as op:
                io.set_omap(op, tuple(kv), tuple(kv.values()))
                io.operate_write_op(op, g + "-omap")
            io.set_xattr(g + "-omap", "attr", b"value")
    io.create_snap("m4read")
    snap = io.lookup_snap("m4read").snap_id
    for g in ("stopped", "running"):
        io.write_full(g + "-snap", data("new"))        # the clone has blocks of its own
        io.write(g + "-shared", b"new", 0)             # and here the head's
        # A class method that reads data.
        io.execute(g + "-class", "rbd", "object_map_resize", struct.pack("<QB", 4 * SIZE, 1))
        maps[g] = object_map(g + "-class").hex()
        names.append((g, "class"))
    for n in ("none", "oneold", "allold", "interval", "order", "failsafe"):
        io.write_full(n, data(n))
        names.append((n, None))
    large = data("large")
    for at in range(0, LARGE, FILL):
        io.write("large", large[at:at + FILL], at)
    names.append(("large", None))
    with open(STATE, "w") as f:
        json.dump({"snap": snap, "maps": maps}, f)
    for g, k in names:
        print(*((g, g + "-" + k, snap if k == "snap" else "head") if k else (g, g, "head")))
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
    # The rest of an object stays with its new data.
    same("with an omap", io.read(n("omap"), SIZE), data(n("omap")))
    with rados.ReadOpCtx() as op:
        it, _ = io.get_omap_vals(op, "", "", 2000)
        io.operate_read_op(op, n("omap"))
        if dict(it) != omap(n("omap")) or io.get_xattr(n("omap"), "attr") != b"value":
            sys.exit("a repair of data changed the omap or an xattr")
    # At the snapshot, then the head. (The clones of those written to since
    # have the damaged blocks, too.)
    io.set_read(st["snap"])
    same("the clone of a compare", io.read(n("compare"), SIZE), data(n("compare")))
    same("the clone of a write", io.read(n("write"), SIZE), data(n("write")))
    same("a clone", io.read(n("snap"), SIZE), data(n("snap")))
    same("a clone with shared blocks", io.read(n("shared"), SIZE), data(n("shared")))
    io.set_read(rados.LIBRADOS_SNAP_HEAD)
    same("the head of the clone", io.read(n("snap"), SIZE), data("new"))
    same("the head with shared blocks", io.read(n("shared"), SIZE), b"new" + data(n("shared"))[3:])
    same("another block's object", io.read(n("far"), SIZE), data(n("far")))
elif cmd == "good":
    name = sys.argv[3]
    want = data(name)
    for at in range(0, len(want), FILL):
        same(name, io.read(name, FILL, at), want[at:at + FILL])
elif cmd == "eio":
    name = sys.argv[3]
    for _ in range(3):
        try:
            io.read(name, SIZE)
            sys.exit("a read of an object without a good copy did not fail")
        except rados.Error as e:
            if getattr(e, "errno", None) != errno.EIO:
                sys.exit("a read of an object without a good copy: %r, not EIO" % e)
    same("its other blocks", io.read(name, 4096, 0), data(name)[:4096])
elif cmd == "order":
    name, want, ops = sys.argv[3], data(sys.argv[3]), []
    for i in range(20):
        rec = b"%03d;" % i
        with rados.WriteOpCtx() as op:
            if i == 0:
                op.cmpext(data(name)[DAMAGE:DAMAGE + 100], DAMAGE)
            op.append(rec)
            ops.append(io.operate_aio_write_op(op, name))
        want += rec
    for o in ops:
        o.wait_for_complete()
        if o.get_return_value() < 0:
            sys.exit("a write: error %d" % o.get_return_value())
    got = io.read(name, 2 * SIZE)
    if got != want:
        sys.exit("the writes are in the order %s" % got[SIZE:].decode())
elif cmd == "again":
    io.write_full(sys.argv[3], data("again"))
    same("written again", io.read(sys.argv[3], SIZE), data("again"))
elif cmd == "fill":
    left, cores, i = int(sys.argv[3]), [int(n) for n in sys.argv[4:]], 0
    # The OSDs' stats get here some seconds late, and a write too many ends an
    # OSD: only go by what no longer changes.
    def settled():
        last, same = free(cores), 0
        while same < 6:
            time.sleep(1)
            now = free(cores)
            last, same = now, same + 1 if now == last else 0
        return last

    while (more := settled() - left) > FILL:
        for _ in range(more // FILL):
            io.write_full("fill-%d" % i, bytes(FILL))
            i += 1
    print(i, "objects,", settled() >> 20, "MiB free")
elif cmd == "drain":
    for o in [o.key for o in io.list_objects() if o.key.startswith("fill-")]:
        io.remove_object(o)
else:
    sys.exit("unknown command")
