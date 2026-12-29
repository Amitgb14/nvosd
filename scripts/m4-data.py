#!/usr/bin/env python3
# Data for the M4 recovery checks: writes objects through librados and keeps
# a model of what the pool must hold, then checks the pool against it.
# Runs in the test cluster's mon container.
#   m4-data.py POOL STATE seed N [long]   N objects (data, xattrs, omap); long: from
#                                         here on names of objects, xattrs and
#                                         omap keys are long, and alike but for
#                                         their ends
#   m4-data.py POOL STATE mutate N [SNAP] N random changes: overwrite, partial
#                                         write, append, truncate, delete,
#                                         create, xattr, omap; with SNAP, a
#                                         pool snapshot first (its contents
#                                         are kept in the model)
#   m4-data.py POOL STATE churn PATH SECS deletes half of the objects and makes
#                                         PATH.ready; then deletes, makes and
#                                         changes others without a break; from
#                                         PATH.go on, each object is left alone
#                                         after a random part of SECS; until
#                                         PATH.stop (an error after CHURN_MOST)
#   m4-data.py POOL STATE flood N NAME... N small writes to these objects, many at once
#   m4-data.py POOL STATE verify          every object, xattr, omap value and
#                                         snapshot read matches the model;
#                                         the listing matches too
# STATE is the model file (JSON). Deterministic for a given state (seeded).
import atexit, hashlib, json, os, random, sys, threading, time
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


# The names. Long ones: an object's as long as Ceph allows, an xattr's too, and omap keys
# of more than half a page of the store's index, alike in twos.
def obj_name(i):
    return "obj-" + "n" * 2037 + "%07d" % i if st.get("long") else "obj-%06d" % i


def xattr_name(i):
    return "k" + "x" * 97 + "%d" % i if st.get("long") else "k%d" % i


def omap_key(i):
    return "m%02d" % (i // 2) + "y" * 2500 + "%d" % (i % 2) if st.get("long") else "m%d" % i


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
        new_object(obj_name(rng.randrange(1 << 20)))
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
        key, val = xattr_name(rng.randrange(8)), "%x" % rng.getrandbits(64)
        io.set_xattr(name, key, val.encode())
        o["xattrs"][key] = val
    else:
        keys = [omap_key(rng.randrange(20)) for _ in range(3)]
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
            key, val = xattr_name(rng.randrange(8)), "%x" % rng.getrandbits(64)
            op.set_xattr(key, val.encode())
            o["xattrs"][key] = val
        else:
            kv = {omap_key(rng.randrange(20)): "%x" % rng.getrandbits(64) for _ in range(3)}
            io.set_omap(op, tuple(kv), tuple(v.encode() for v in kv.values()))
            o["omap"].update(kv)
        return io.operate_aio_write_op(op, name)


def churn(path, secs):
    """Changes objects while an OSD is backfilled. Each is left alone after a last
    change at a random moment: later ones would put right what the backfill got
    wrong, before anyone compares the copies."""
    count = {"deleted": 0, "made": 0, "changed": 0}
    under_way = []

    def reap(wait=False):
        left = []
        for name, op in under_way:
            if wait:
                op.wait_for_complete()
            if not op.is_complete():  # (asked once: it can complete at any time)
                left.append((name, op))
            elif op.get_return_value() < 0:
                sys.exit("churn: %s: error %d" % (name, op.get_return_value()))
        under_way[:] = left

    def delete(name):
        under_way.append((name, io.aio_remove(name)))
        del st["objs"][name]
        count["deleted"] += 1

    def make(name):
        n, seed = rng.choice([512, 4096, 65536]), rng.getrandbits(32)
        under_way.append((name, io.aio_write_full(name, gen(seed, n))))
        st["objs"][name] = {"size": n, "runs": [[0, seed, n, n]], "xattrs": {}, "omap": {}}
        count["made"] += 1

    def act(name):
        if name not in st["objs"]:
            make(name)
        elif rng.random() < 0.3:
            delete(name)
        else:
            under_way.append((name, change(name)))
            count["changed"] += 1

    # While the OSD is away: half of the objects go. Of all that are gone, half are
    # made again, once, and the others never.
    busy = sorted(st["objs"])
    rng.shuffle(busy)
    half = len(busy) // 2
    for name in busy[:half]:
        delete(name)
    reap(wait=True)
    again = sorted((set(st.pop("gone", [])) | set(busy[:half])) - set(st["objs"]))
    rng.shuffle(again)
    never = again[len(again) // 2:]
    del again[len(again) // 2:], busy[:half]
    count = dict.fromkeys(count, 0)
    last = {name: rng.uniform(0, secs) for name in busy + again}
    open(path + ".ready", "w").close()

    end = time.time() + CHURN_MOST
    start = None  # when the OSD is back
    while not os.path.exists(path + ".stop"):
        if time.time() > end:
            sys.exit("churn: %s.stop did not come" % path)
        if start is None and os.path.exists(path + ".go"):
            start = time.time()
        reap()
        if start is not None:
            now = time.time() - start
            for name in [n for n in again if last[n] <= now]:  # (whatever is under way)
                make(name)
                again.remove(name)
            for name in [n for n in busy if last[n] <= now]:
                act(name)
                busy.remove(name)
        if busy and len(under_way) < 128:
            for name in rng.sample(busy, min(8, len(busy))):
                act(name)
        time.sleep(0.002)
    reap(wait=True)
    st["gone"] = [n for n in last if n not in st["objs"]] + never
    print("%(deleted)d deletes, %(made)d creates, %(changed)d changes of a part" % count, end="")
    print("; %d of %d objects had their last change" % (len(last) - len(busy) - len(again), len(last)))
    if 0 in count.values() or busy or again:
        sys.exit("churn: the backfill was over too early for it")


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
    # (All of them: one too many is left from an older object of this name.)
    got = {k: v.decode() for k, v in io.get_xattrs(name)}
    if got != o["xattrs"]:
        errs.append("%s: xattrs %r, want %r" % (name, got, o["xattrs"]))
    with rados.ReadOpCtx() as op:
        it, _ = io.get_omap_vals(op, "", "", 1000)
        io.operate_read_op(op, name)
        got = {k: v.decode() for k, v in it}
    if got != o["omap"]:
        errs.append("%s: omap %r, want %r" % (name, got, o["omap"]))
    return errs


if cmd == "seed":
    if len(sys.argv) > 5:
        if sys.argv[5] != "long":
            sys.exit("seed: %s is not long" % sys.argv[5])
        st["long"] = True
    for i in range(int(sys.argv[4])):
        new_object(obj_name(i))
        if i % 2 == 0:
            key = xattr_name(0)
            io.set_xattr(obj_name(i), key, b"seed")
            st["objs"][obj_name(i)]["xattrs"][key] = "seed"
        if st.get("long"):  # (enough for a tree of them)
            kv = {omap_key(k): "seed" for k in range(i % 20 + 1)}
            with rados.WriteOpCtx() as op:
                io.set_omap(op, tuple(kv), tuple(v.encode() for v in kv.values()))
                io.operate_write_op(op, obj_name(i))
            st["objs"][obj_name(i)]["omap"].update(kv)
elif cmd == "mutate":
    if len(sys.argv) > 5:
        snap = sys.argv[5]
        io.create_snap(snap)
        st["snaps"][snap] = json.loads(json.dumps(st["objs"]))
    for _ in range(int(sys.argv[4])):
        mutate_one()
elif cmd == "churn":
    churn(sys.argv[4], float(sys.argv[5]))
elif cmd == "flood":
    room, failed = threading.Semaphore(128), []

    def written(op):
        if op.get_return_value() < 0:
            failed.append(op.get_return_value())
        room.release()

    names, last = sys.argv[5:], {}
    for i in range(int(sys.argv[4])):  # (in order for each object: the last one counts)
        name = names[i % len(names)]
        last[name] = seed = rng.getrandbits(32)
        room.acquire()
        io.aio_write_full(name, gen(seed, 512), oncomplete=written)
    io.aio_flush()
    for _ in range(128):
        room.acquire()
    if failed:
        sys.exit("flood: %d writes failed, the first with %d" % (len(failed), failed[0]))
    for name, seed in last.items():
        st["objs"][name].update(size=512, runs=[[0, seed, 512, 512]])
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
