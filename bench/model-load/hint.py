#!/usr/bin/env python3
"""hint.py fill|run LABEL: a KV cache's reads with a model loaded beside them, with and without the hint (hint.sh).

fill   HOT objects of 1 MiB in the pool kv, OTHER more (three times what the cache holds: its cores do not get the
       same share), and an image of MODEL MiB in the pool rbd.
run    ROUNDS times without the hint and with it, in the other order in every second round. Each time it reads the
       others, so that nothing of the image is cached any more, and the hot objects until they are all cached. Then 4
       threads read the hot ones at random, RATE a second in all (0: as fast as they can): 3 s alone, while the image
       is loaded through librbd (4 MiB each, 8 at once), and 3 s after. With the hint each of the loader's reads says
       LIBRADOS_OP_FLAG_FADVISE_DONTNEED. A line "H {json}" for each. What the OSD read from the drive (/io/bytes,
       which hint.sh writes) beyond the image is what the hot reads missed.
"""
import json, os, random, sys, threading, time
import rados, rbd

HOT, OTHER, MODEL, ROUNDS, RATE = (int(os.environ.get(k, d)) for k, d in (
    ("HOT", 200), ("OTHER", 1152), ("MODEL", 1024), ("ROUNDS", 3), ("RATE", 200)))
MiB, PART = 1 << 20, 4 << 20


def disk():
    time.sleep(0.2)  # (it is written every 0.05 s)
    return int(open("/io/bytes").read())


def block(i):
    return (b"%015d\n" % i) * (MiB // 16)


def threads(n, f):
    errors = []
    def run(k):
        try:
            f(k)
        except BaseException as e:
            errors.append(e)
    t = [threading.Thread(target=run, args=(k,)) for k in range(n)]
    for x in t: x.start()
    for x in t: x.join()
    if errors: raise errors[0]


def fill(kv, vol):
    threads(8, lambda k: [kv.write_full(f"kv{i}", block(i)) for i in range(k, HOT + OTHER, 8)])
    rbd.RBD().create(vol, "model", MODEL * MiB)
    with rbd.Image(vol, "model") as img:
        threads(8, lambda k: [img.write(os.urandom(PART), o) for o in range(k * PART, MODEL * MiB, 8 * PART)])


def load(vol, flags):
    """GB/s; the image is opened anew, as a loader does."""
    with rbd.Image(vol, "model", read_only=True) as img:
        t = time.monotonic()
        def part(k):
            for o in range(k * PART, MODEL * MiB, 8 * PART):
                if len(img.read(o, PART, flags)) != PART: raise RuntimeError("a short read of the image")
        threads(8, part)
        return MODEL * MiB / 1e9 / (time.monotonic() - t)


def hot_reads(kv, until):
    """Reads at random until until() says so: how many, their latency, and what the OSD read meanwhile."""
    lat, end, was = [[] for _ in range(4)], threading.Event(), disk()
    def reader(k):
        r, due = random.Random(), time.monotonic()
        while True:
            if RATE:
                due += r.expovariate(RATE / 4)
                if end.wait(max(0, due - time.monotonic())): break
            elif end.is_set(): break
            i, t = r.randrange(HOT), time.monotonic()
            if kv.read(f"kv{i}", MiB) != block(i): raise RuntimeError(f"kv{i} has other data")
            lat[k].append(time.monotonic() - t)
    def stop(_):
        try:
            until()
        finally:
            end.set()
    threads(5, lambda k: stop(k) if k == 4 else reader(k))
    l = sorted(x for y in lat for x in y)
    return {"reads": len(l), "p50_ms": round(l[len(l) // 2] * 1e3, 2), "p99_ms": round(l[int(len(l) * .99)] * 1e3, 2)}, disk() - was


def turn(kv, vol, flags):
    threads(4, lambda k: [kv.read(f"kv{i}", MiB) for i in range(HOT + k, HOT + OTHER, 4)])
    for _ in range(10):
        was = disk()
        threads(4, lambda k: [kv.read(f"kv{i}", MiB) for i in range(k, HOT, 4)])
        missed = disk() - was
        if missed < MiB: break
    else:
        raise RuntimeError(f"the hot objects do not fit into the cache: {missed / MiB:.0f} of {HOT} MiB missed the tenth time")
    out, speed = {}, []
    for phase, until in (("before", lambda: time.sleep(3)), ("during", lambda: speed.append(load(vol, flags))), ("after", lambda: time.sleep(3))):
        r, read = hot_reads(kv, until)
        missed = read - (MODEL * MiB if phase == "during" else 0)
        if missed < 0: raise RuntimeError(f"a part of the image was cached: {-missed / MiB:.0f} MiB")
        out[phase] = {**r, "hits": round(100 * (1 - missed / MiB / r["reads"]), 1)}
    return {**out, "model_GBps": round(speed[0], 2)}


def main():
    what, label = sys.argv[1:3]
    with rados.Rados(conffile="/etc/ceph/ceph.conf", rados_id="admin") as c, c.open_ioctx("kv") as kv, c.open_ioctx("rbd") as vol:
        if what == "fill": return fill(kv, vol)
        for n in range(ROUNDS):
            for hint in (False, True) if n % 2 == 0 else (True, False):
                r = turn(kv, vol, rados.LIBRADOS_OP_FLAG_FADVISE_DONTNEED if hint else 0)
                print("H", json.dumps({"store": label, "round": n + 1, "hint": hint, **r}), flush=True)


if __name__ == "__main__":
    main()
