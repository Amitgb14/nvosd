#!/usr/bin/env python3
# Data for the M4 recovery checks: writes objects through librados and keeps
# a model of what the pool must hold, then checks the pool against it.
# Runs in the test cluster's mon container.
#   m4-data.py POOL STATE seed N          N objects (data, xattrs, omap)
#   m4-data.py POOL STATE mutate N [SNAP] N random changes: overwrite, partial
#                                         write, append, truncate, delete,
#                                         create, xattr, omap; with SNAP, a
#                                         pool snapshot first (its contents
#                                         are kept in the model)
#   m4-data.py POOL STATE churn FILE      deletes objects and makes them again,
#                                         those that mutate deleted too, and
#                                         changes parts of others as mutate does,
#                                         many at once, until FILE is there (how
#                                         much depends on the time; an error after
#                                         CHURN_MOST)
#   m4-data.py POOL STATE verify          every object, xattr, omap value and
#                                         snapshot read matches the model;
#                                         the listing matches too
# STATE is the model file (JSON). Deterministic for a given state (seeded).
import atexit, hashlib, json, os, random, sys, time
import rados

pool, state_path, cmd = sys.argv[1], sys.argv[2], sys.argv[3]
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
# On every way out, before the process takes its memory down: librados' threads
# read its options, and one that finds them gone ends us with an exception.
atexit.register(c.shutdown)
c.connect()
io = c.open_ioctx(pool)
atexit.register(io.close)

if os.path.exists(state_path):
    st = json.load(open(state_path))
else:
    st = {"objs": {}, "snaps": {}, "seq": 0}
rng = random.Random(st["seq"])
# Seconds: more than m4-check.sh waits for a backfill (its stalls, then 300 looks
# at the PGs), less than it gives any command here (1800).
CHURN_MOST = 1500


def sha(b):
    return hashlib.sha256(b).hexdigest()


# Object contents are generated from a seed, so the model stores only
# (seed, length) runs; a run's bytes are a function of them.
def gen(seed, n):
    r = random.Random(seed)
    return r.randbytes(n)


def content(o):
    out = bytearray(o["size"])
    for off, seed, n, keep in o["runs"]:  # keep: bytes still valid after truncates
        end = min(off + keep, o["size"])
        if off < end:
            out[off:end] = gen(seed, n)[: end - off]
    return bytes(out)


def write(name, off, n):
    o = st["objs"].setdefault(name, {"size": 0, "runs": [], "xattrs": {}, "omap": {}})
    seed = rng.getrandbits(32)
    io.write(name, gen(seed, n), off)
    o["runs"].append([off, seed, n, n])
    o["size"] = max(o["size"], off + n)


def truncated(o, n):
    o["size"] = n
    o["runs"] = [[off, s, l, min(k, n - off)] for off, s, l, k in o["runs"] if off < n]


def new_object(name):  # write_full: new data; xattrs and omap stay (as RADOS)
    old = st["objs"].pop(name, {"xattrs": {}, "omap": {}})
    n = rng.choice([512, 4096, 65536, 300000, 1 << 20])
    seed = rng.getrandbits(32)
    io.write_full(name, gen(seed, n))
    st["objs"][name] = {"size": n, "runs": [[0, seed, n, n]], "xattrs": old["xattrs"], "omap": old["omap"]}


def mutate_one():
    names = sorted(st["objs"])
    k = rng.random()
    if not names or k < 0.15:
        new_object("obj-%06d" % rng.randrange(1 << 20))
        return
    name = rng.choice(names)
    o = st["objs"][name]
    if k < 0.30:
        new_object(name)  # write_full
    elif k < 0.50:
        write(name, rng.randrange(0, max(1, o["size"])) & ~4095, rng.choice([4096, 8192, 65536]))
    elif k < 0.58:
        write(name, o["size"], rng.choice([100, 4096]))  # append
    elif k < 0.65:
        n = rng.randrange(0, o["size"] + 1)
        io.trunc(name, n)
        truncated(o, n)
    elif k < 0.75:
        io.remove_object(name)
        del st["objs"][name]
        st.setdefault("gone", []).append(name)
    elif k < 0.88:
        key, val = "k%d" % rng.randrange(8), "%x" % rng.getrandbits(64)
        io.set_xattr(name, key, val.encode())
        o["xattrs"][key] = val
    else:
        keys = ["m%d" % rng.randrange(20) for _ in range(3)]
        vals = ["%x" % rng.getrandbits(64) for _ in keys]
        with rados.WriteOpCtx() as op:
            io.set_omap(op, tuple(keys), tuple(v.encode() for v in vals))
            io.operate_write_op(op, name)
        o["omap"].update(dict(zip(keys, vals)))


def change(name):  # a part of an object that is there; completes later
    o = st["objs"][name]
    with rados.WriteOpCtx() as op:
        k = rng.random()
        if k < 0.6:  # overwrite, or append
            off = o["size"] if k < 0.2 else rng.randrange(0, max(1, o["size"])) & ~4095
            n, seed = rng.choice([100, 4096, 8192]), rng.getrandbits(32)
            op.write(gen(seed, n), off)
            o["runs"].append([off, seed, n, n])
            o["size"] = max(o["size"], off + n)
        elif k < 0.7:
            n = rng.randrange(0, o["size"] + 1)
            op.truncate(n)
            truncated(o, n)
        elif k < 0.85:
            key, val = "k%d" % rng.randrange(8), "%x" % rng.getrandbits(64)
            op.set_xattr(key, val.encode())
            o["xattrs"][key] = val
        else:
            kv = {"m%d" % rng.randrange(20): "%x" % rng.getrandbits(64) for _ in range(3)}
            io.set_omap(op, tuple(kv), tuple(v.encode() for v in kv.values()))
            o["omap"].update(kv)
        return io.operate_aio_write_op(op, name)


def churn(stop):
    gone = set(st.pop("gone", []))
    names = sorted(gone | set(st["objs"]))
    made = removed = changed = 0
    end = time.time() + CHURN_MOST
    while not os.path.exists(stop):
        if time.time() > end:
            sys.exit("churn: %s did not come" % stop)
        ops = []
        for name in rng.sample(names, min(128, len(names))):  # (the ops on one keep their order)
            if name in st["objs"] and rng.random() < 0.5:
                for _ in range(rng.choice([1, 1, 3])):
                    ops.append((name, change(name)))
                    changed += 1
                continue
            if name in st["objs"]:
                ops.append((name, io.aio_remove(name)))
                del st["objs"][name]
                removed += 1
                if rng.random() < 0.8:
                    continue  # until a later turn: a backfill finds it gone
            elif rng.random() < 0.5:
                continue
            n, seed = rng.choice([512, 4096, 65536]), rng.getrandbits(32)
            ops.append((name, io.aio_write_full(name, gen(seed, n))))
            st["objs"][name] = {"size": n, "runs": [[0, seed, n, n]], "xattrs": {}, "omap": {}}
            made += 1
        for name, op in ops:
            op.wait_for_complete()
            if op.get_return_value() < 0:
                sys.exit("churn: %s: error %d" % (name, op.get_return_value()))
    st["gone"] = [n for n in names if n not in st["objs"]]
    print("%d objects deleted, %d made again, %d changes of a part" % (removed, made, changed))


def check(name, o, snap=None):
    errs = []
    try:
        data = io.read(name, max(o["size"], 1) + 4096)
    except rados.ObjectNotFound:
        return ["%s%s: missing" % (name, "@" + snap if snap else "")]
    if sha(data) != sha(content(o)):
        errs.append("%s%s: data differs (%d bytes, want %d)" % (name, "@" + snap if snap else "", len(data), o["size"]))
    if snap:
        return errs
    for k, v in o["xattrs"].items():
        try:
            got = io.get_xattr(name, k).decode()
        except rados.Error:
            got = None
        if got != v:
            errs.append("%s: xattr %s = %r, want %r" % (name, k, got, v))
    if o["omap"]:
        with rados.ReadOpCtx() as op:
            it, _ = io.get_omap_vals(op, "", "", 1000)
            io.operate_read_op(op, name)
            got = {k: v.decode() for k, v in it}
        if got != o["omap"]:
            errs.append("%s: omap differs" % name)
    return errs


if cmd == "seed":
    for i in range(int(sys.argv[4])):
        new_object("obj-%06d" % i)
        if i % 10 == 0:
            key = "k0"
            io.set_xattr("obj-%06d" % i, key, b"seed")
            st["objs"]["obj-%06d" % i]["xattrs"][key] = "seed"
elif cmd == "mutate":
    if len(sys.argv) > 5:
        snap = sys.argv[5]
        io.create_snap(snap)
        st["snaps"][snap] = json.loads(json.dumps(st["objs"]))
    for _ in range(int(sys.argv[4])):
        mutate_one()
elif cmd == "churn":
    churn(sys.argv[4])
elif cmd == "verify":
    errs = []
    for name, o in sorted(st["objs"].items()):
        errs += check(name, o)
    listed = {o.key for o in io.list_objects()}
    for extra in sorted(listed - set(st["objs"])):
        errs.append("%s: listed but deleted" % extra)
    for snap, objs in st["snaps"].items():
        io.set_read(io.lookup_snap(snap).snap_id)
        for name, o in sorted(objs.items()):
            errs += check(name, o, snap)
        io.set_read(rados.LIBRADOS_SNAP_HEAD)
    for e in errs[:20]:
        print("FAIL", e)
    print("verify: %d objects, %d snapshots, %d errors" % (len(st["objs"]), len(st["snaps"]), len(errs)))
    sys.exit(1 if errs else 0)
else:
    sys.exit("unknown command " + cmd)

st["seq"] += 1
json.dump(st, open(state_path, "w"))
