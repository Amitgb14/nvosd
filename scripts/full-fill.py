#!/usr/bin/env python3
# Fills a pool until its OSDs take no more. Runs in the test
# cluster's mon container (podman cp it there first).
#   full-fill.py POOL fill KIND SECONDS [COUNT]
#                                         writes, 32 at a time, until they get
#                                         ENOSPC or wait for 5 s, or for SECONDS,
#                                         or COUNT objects.
#                                         KIND: tiny (omap, 1000 keys of 100
#                                         bytes an op), mid (omap, 4 of 64 KiB),
#                                         large (omap, one of 2 MiB), data (4 MiB
#                                         writes), small (4 KiB writes) or mix
#   full-fill.py POOL giant MIB           one object with so much omap
#   full-fill.py POOL touch               a small change to it
#   full-fill.py POOL churn SECONDS       on the full pool, with FULL_TRY:
#                                         writes the same again, and new objects
#   full-fill.py POOL order SECONDS       on the full pool: large and small appends
#                                         to each object, sent without waiting,
#                                         while deletes make room now and then:
#                                         they must arrive in the order sent
#   full-fill.py POOL delete PERCENT [KIND]  deletes that part of the objects (of KIND)
#   full-fill.py POOL verify              what was acked is there, and nothing else
# The state (what was acked) is /tmp/full-POOL.json. Exit 2: no op was refused.
# Exit 1: a fill stored nothing.
import atexit, errno, hashlib, json, os, random, sys, threading, time
import rados

pool, cmd = sys.argv[1], sys.argv[2]
path = f"/tmp/full-{pool}.json"
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
atexit.register(c.shutdown)
c.conf_set("rados_osd_op_timeout", "5" if cmd != "order" else "0")
c.connect()
io = c.open_ioctx(pool)
atexit.register(io.close)
# objects: name -> [kind, seed, state]. state: "ok" (acked), "maybe" (an op on it
# had no answer: its content is one or the other), "gone".
st = json.load(open(path)) if os.path.exists(path) else {"n": 0, "objs": {}}
FULL_TRY = getattr(rados, "LIBRADOS_OPERATION_FULL_TRY", 64)
KINDS = {"tiny": (1000, 100), "mid": (4, 65536), "large": (1, 2 << 20)}
lock = threading.Lock()


def omap(kind, seed):
    n, size = KINDS[kind]
    r = random.Random(seed)
    return [f"{seed:08x}-{i:05d}" for i in range(n)], [r.randbytes(size) for _ in range(n)]


def giant(i):
    return f"g{i:06d}", random.Random(i).randbytes(1 << 20)


def giant_ok(name, mib):
    after, i = "", 0
    while True:
        with rados.ReadOpCtx() as op:
            it, _ = io.get_omap_vals(op, after, "", 4)
            io.operate_read_op(op, name)
            got = list(it)
        for kv in got:
            if kv[0] != "touched":
                if tuple(kv) != giant(i):
                    return False
                i += 1
        if not got:
            return i == mib
        after = got[-1][0]


def data(kind, seed):
    return random.Random(seed).randbytes((4 << 20) if kind == "data" else 4096)


def write(name, kind, seed, done, flags=0):
    op = io.create_write_op()
    if kind in KINDS:
        io.set_omap(op, *(tuple(x) for x in omap(kind, seed)))
    else:
        op.write_full(data(kind, seed))
    comp = io.operate_aio_write_op(op, name, oncomplete=lambda x: done(x.get_return_value()), flags=flags)
    op.release()
    return comp


def many(jobs, width=32):
    """jobs yields (name, kind, seed, flags); counts by result, until jobs ends."""
    sem, res = threading.Semaphore(width), {}
    for name, kind, seed, flags in jobs:
        sem.acquire()

        def done(rc, name=name, kind=kind, seed=seed):
            with lock:
                res[rc] = res.get(rc, 0) + 1
                if rc == 0:
                    st["objs"][name] = [kind, seed, "ok"]
                elif rc not in (-errno.ENOSPC, -errno.EDQUOT):
                    st["objs"][name] = [kind, seed, "maybe"]
            sem.release()

        write(name, kind, seed, done, flags)
        yield res
    for _ in range(width):
        sem.acquire()
    yield res


def save():
    json.dump(st, open(path, "w"))


def says(res):
    return ", ".join(f"{n} {'ok' if not rc else errno.errorcode.get(-rc, rc)}" for rc, n in sorted(res.items()))


if cmd == "fill":
    kind, end = sys.argv[3], time.time() + float(sys.argv[4])
    refused, res = False, {}
    last = st["n"] + int(sys.argv[5]) if len(sys.argv) > 5 else float("inf")

    def jobs():
        while time.time() < end and not refused and st["n"] < last:
            st["n"] += 1
            k = kind if kind != "mix" else random.Random(st["n"]).choice(["tiny", "mid", "large", "data", "small"])
            yield f"{k}-{st['n']}", k, st["n"], 0

    for res in many(jobs()):
        refused = any(rc for rc in res)
    save()
    print(f"fill {kind}: {says(res)}")
    if not res.get(0):
        sys.exit("not one write was stored: the OSDs were full before")
    sys.exit(0 if refused else 2)
elif cmd in ("giant", "touch"):
    name, was = "giant", st["objs"].get("giant", ["giant", 0, "ok"])[1]
    more = [giant(i) for i in range(int(sys.argv[3]))] if cmd == "giant" else [("touched", b"1")]
    for i in range(0, len(more), 2):  # (2 MiB: there is always room for such a one)
        with rados.WriteOpCtx() as op:
            io.set_omap(op, *zip(*more[i : i + 2]))
            io.operate_write_op(op, name)
    st["objs"][name] = ["giant", len(more) if cmd == "giant" else was, "ok"]
    save()
elif cmd == "churn":
    end, rng = time.time() + float(sys.argv[3]), random.Random(st["n"])
    names = [n for n, o in st["objs"].items() if o[2] == "ok"]
    rng.shuffle(names)

    def jobs():
        while time.time() < end:
            st["n"] += 1
            if names and rng.random() < 0.3:  # an object of its own per op: no two race
                n = names.pop()
                yield n, st["objs"][n][0], st["objs"][n][1], FULL_TRY  # the same again
            else:
                k = rng.choice(list(KINDS) + ["data", "small"])
                yield f"{k}-{st['n']}", k, st["n"], FULL_TRY

    res = {}
    for res in many(jobs()):
        pass
    save()
    print(f"churn: {says(res)}")
elif cmd == "order":
    end = time.time() + float(sys.argv[3])
    SIZES = (4 << 20, 4096, 1 << 20, 4096, 64 << 10, 512 << 10, 4096)
    piece = lambda n, i: random.Random(f"{n}/{i}").randbytes(SIZES[i])
    filler = sorted(st["objs"])
    sent, slow, sem = {}, [0], threading.Semaphore(8)

    def one(n):
        t0, comps = time.time(), []
        for i in range(len(SIZES)):
            comps.append(io.aio_append(n, piece(n, i)))
        for x in comps:
            x.wait_for_complete()
        sent[n] = [x.get_return_value() for x in comps]
        slow[0] += time.time() - t0 > 1
        sem.release()

    def make_room():  # some at a time, then all, so that what waits gets done
        while filler:
            time.sleep(2)
            some = len(filler) // 20 + 1 if time.time() < end else len(filler)
            for n in filler[:some]:
                op = io.create_write_op()
                op.remove()
                try:
                    io.operate_write_op(op, n, flags=FULL_TRY)
                except rados.ObjectNotFound:  # its write had no answer
                    pass
                op.release()
                del st["objs"][n]
            del filler[:some]

    threads = [threading.Thread(target=make_room, daemon=True)]
    threads[0].start()
    while time.time() < end:
        sem.acquire()
        n = f"order-{len(threads)}"
        threads.append(threading.Thread(target=one, args=(n,), daemon=True))
        threads[-1].start()
    until = time.time() + 60
    for t in threads:
        t.join(max(0, until - time.time()))
    if any(t.is_alive() for t in threads):
        print(f"FAIL {sum(t.is_alive() for t in threads)} objects' writes got no answer")
        sys.stdout.flush()
        os._exit(1)
    if filler:
        sys.exit("FAIL the deletes stopped")
    bad = 0
    for n, rcs in sent.items():
        want = b"".join(piece(n, i) for i, rc in enumerate(rcs) if rc == 0)
        if any(rcs) or io.read(n, 8 << 20) != want:
            print(f"differs: {n}, results {rcs}, {io.stat(n)[0]} bytes of {len(want)}")
            bad += 1
        io.remove_object(n)
    save()
    if bad or not slow[0]:
        sys.exit(f"FAIL {bad} of {len(sent)} objects differ, {slow[0]} had to wait")
    print(f"order: {len(sent)} objects, {slow[0]} had to wait")
elif cmd == "delete":
    names = sorted(n for n, o in st["objs"].items() if len(sys.argv) < 5 or o[0] == sys.argv[4])
    names = names[: len(names) * int(sys.argv[3]) // 100]
    t0, slow = time.time(), 0
    for n in names:
        op = io.create_write_op()
        op.remove()
        for attempt in range(12):
            t = time.time()
            try:
                io.operate_write_op(op, n, flags=FULL_TRY)
                break
            except rados.ObjectNotFound:
                break
            except rados.TimedOut:
                slow += 1
        else:
            sys.exit(f"FAIL the delete of {n} gets no answer")
        op.release()
        del st["objs"][n]
    save()
    print(f"deleted {len(names)} in {time.time() - t0:.1f} s ({slow} timed out and sent again)")
elif cmd == "verify":
    bad, there = 0, {o.key for o in io.list_objects()}
    for n, (kind, seed, state) in st["objs"].items():
        if n not in there:
            bad += state == "ok"
            continue
        if kind == "giant":
            ok = giant_ok(n, seed)
        elif kind in KINDS:
            with rados.ReadOpCtx() as op:
                it, _ = io.get_omap_vals(op, "", "", 10000)
                io.operate_read_op(op, n)
                got = dict(it)
            ok = got == dict(zip(*omap(kind, seed)))
        else:
            ok = io.read(n, 8 << 20) == data(kind, seed)
        if not ok:
            print(f"differs: {n} ({state})")
            bad += 1
    extra = there - set(st["objs"])
    if bad or extra:
        sys.exit(f"FAIL {bad} acked objects missing or different, {len(extra)} that should not be there")
    print(f"verify: {len(st['objs'])} objects")
