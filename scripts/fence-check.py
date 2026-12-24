#!/usr/bin/env python3
# The clients of scripts/fence-check.sh (runs in the test cluster's mon
# container): one that is blocklisted, and one that takes over from it.
#   fence-check.py PART POOL [args]     exit status 1 if a check failed
import atexit, json, os, random, re, signal, socket, subprocess, sys, threading, time
import rados

ESHUTDOWN = 108  # EBLOCKLISTED
failed = False


def check(good, what):
    global failed
    failed |= not good
    print(("ok   " if good else "FAIL ") + what, flush=True)
    return good


def connect(pool, conf={}):
    c = rados.Rados(conffile="/etc/ceph/ceph.conf", conf=conf)
    # Before the process takes its memory down: see m4-data.py.
    atexit.register(c.shutdown)
    c.connect(timeout=20)
    io = c.open_ioctx(pool)
    atexit.register(io.close)
    return c, io


def mon(c, prefix, **k):
    r, out, err = c.mon_command(json.dumps({"prefix": prefix, "format": "json", **k}), b"")
    if r:
        raise SystemExit("FAIL %s: %d %s" % (prefix, r, err))
    return out


def blocklist(c, addr, op="add", **k):  # add or rm
    mon(c, "osd blocklist", blocklistop=op, addr=addr, **k)
    c.wait_for_latest_osdmap()


def open_image(io, name):
    import rbd
    img = rbd.Image(io, name)
    atexit.register(img.close)  # before its pool: the shutdown would wait for it
    return img


def addr_of(c):  # "IP:0/nonce", as librbd's locks and blocklist entries have it
    return re.search(r"(?:v1:|v2:|any:)?(\[[^\]]*\]|[\d.]+):(\d+/\d+)", c.get_addrs()).expand(r"\1:\2")


def error(f):  # 0, or the error f ends with
    try:
        f()
        return 0
    except Exception as e:  # rados and rbd have their own
        return abs(getattr(e, "errno", 0) or 0) or repr(e)


def finish(ops, limit=60):  # their results; None: not finished
    end = time.time() + limit
    while time.time() < end and not all(o.is_complete() for o in ops):
        time.sleep(0.02)
    return [o.get_return_value() if o.is_complete() else None for o in ops]


# ---- Locks as older builds stored them: with the address of the owner's
# socket, IP:port/0. One of today's is changed to that.
LOCK = "lock.rbd_lock"


def make_old(io, header):
    v, n = re.subn(rb"(\x01\0\0\0)....(\x10\0\0\0\x02\0)\0\0", lambda m: m[1] + bytes(4) + m[2] + b"\x9c\x41", io.get_xattr(header, LOCK), flags=re.S)
    assert n == 1, "no IPv4 address in the lock"
    io.set_xattr(header, LOCK, v)


def is_old(io, header):
    return b"\x02\0\x9c\x41" in io.get_xattr(header, LOCK)


def lockers(pool, header):  # as get_info shows them
    out = subprocess.run(["rados", "-p", pool, "lock", "info", header, "rbd_lock", "--format", "json"],
                         capture_output=True, text=True).stdout
    return [x["addr"] for x in json.loads(out)["lockers"]]


def watchers(pool, header):
    out = subprocess.run(["rados", "-p", pool, "listwatchers", header], capture_output=True, text=True).stdout
    return [re.sub(r"^\w+:(?=[\d\[])", "", x) for x in re.findall(r"watcher=(\S+)", out)]


# ---- An RBD image's lock is taken over while its owner still writes.
IMAGE, BLOCK = 32 << 20, 4096
RBD_CONF = {"rbd_cache": "false"}


def old_owner(pool, image, how=""):  # writes until its input ends
    import rbd
    c, io = connect(pool, RBD_CONF)
    img = rbd.Image(io, image)
    img.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
    if how == "oldlock":  # and its watch is registered again, as after the upgrade
        make_old(io, "rbd_header." + img.id())
        cut(c)
        end = time.time() + 15
        while is_old(io, "rbd_header." + img.id()) and time.time() < end:
            time.sleep(0.2)
    print("locked", flush=True)
    stop = threading.Event()
    threading.Thread(target=lambda: (sys.stdin.read(), stop.set()), daemon=True).start()
    done, comps, end = [], [], None
    while not (stop.is_set() and (not comps or (end and time.time() > end))):
        if stop.is_set() and not end:
            end = time.time() + 20
        while len(comps) < 32 and not stop.is_set():
            t = time.time()
            try:
                comps.append((t, img.aio_write(b"A" * BLOCK, random.randrange(IMAGE // BLOCK) * BLOCK, lambda x: None)))
            except Exception as e:
                done.append((t, -abs(getattr(e, "errno", 1) or 1)))
                time.sleep(0.01)
                break
        still = []
        for t, x in comps:
            if x.is_complete():
                done.append((t, x.get_return_value()))
            else:
                still.append((t, x))
        comps = still
        time.sleep(0.001)
    print(json.dumps(done), flush=True)
    os._exit(0)  # its image cannot be closed cleanly, and may not be


# how: broken (by hand), frozen (librbd breaks it itself), oldlock (the same,
# and the lock was taken from an older build)
def takeover(pool, how):
    import rbd
    c, io = connect(pool, RBD_CONF)
    image = "img-" + how
    rbd.RBD().create(io, image, IMAGE, order=20, old_format=False,
                     features=rbd.RBD_FEATURE_LAYERING | rbd.RBD_FEATURE_EXCLUSIVE_LOCK)
    old = subprocess.Popen([sys.executable, __file__, "old-owner", pool, image, how],
                           stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert old.stdout.readline() == "locked\n"
    time.sleep(2)
    img = open_image(io, image)
    if how != "broken":
        old.send_signal(signal.SIGSTOP)
    else:
        owner = list(img.lock_get_owners())[0]["owner"]
        img.lock_break(rbd.RBD_LOCK_MODE_EXCLUSIVE, owner)
    t0 = time.time()
    img.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
    t = time.time()
    want = b"B" * (1 << 20)
    for off in range(0, IMAGE, len(want)):
        img.write(want, off)
    if how != "broken":
        old.send_signal(signal.SIGCONT)
    lost, end = set(), time.time() + 6
    while time.time() < end:
        for off in range(0, IMAGE, len(want)):
            d = img.read(off, len(want))
            if d != want:
                lost.update(off + i for i in range(0, len(d), BLOCK) if d[i:i + BLOCK] != want[:BLOCK])
    out, _ = old.communicate(timeout=120)
    done = json.loads(out)
    check(not lost, "%s: the new owner's data stays (%d blocks overwritten by the old one)" % (how, len(lost)))
    late = [r for s, r in done if s > t]
    check(not any(r >= 0 for r in late),
          "%s: no write the old owner began after the takeover (%.1f s) succeeded (%d of %d did)" %
          (how, t - t0, sum(r >= 0 for r in late), len(late)))
    check(any(r == -ESHUTDOWN for _, r in done), "%s: the old owner is told (EBLOCKLISTED)" % how)
    check(any(r >= 0 for _, r in done), "%s: before, its writes worked" % how)


# ---- The owner of an old lock has died and will not say its address any more.
# To break its lock would fence nobody: librbd must not, and a person has to
# say that this is fine.
def dead_owner(pool):
    import rbd
    c, io = connect(pool, RBD_CONF)
    image = "img-dead"
    rbd.RBD().create(io, image, 1 << 20, old_format=False,
                     features=rbd.RBD_FEATURE_LAYERING | rbd.RBD_FEATURE_EXCLUSIVE_LOCK)
    old = subprocess.Popen([sys.executable, __file__, "old-owner", pool, image],
                           stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)
    img = open_image(io, image)
    header = "rbd_header." + img.id()
    end = time.time() + 20
    while error(lambda: io.get_xattr(header, LOCK)) and time.time() < end:
        time.sleep(0.2)
    own = lockers(pool, header)
    make_old(io, header)
    check(lockers(pool, header) == own and own[0] in watchers(pool, header),
          "old lock, its owner watches: shown with the owner's address %s" % own)
    old.kill()
    old.wait()
    end = time.time() + 45
    while own[0] in watchers(pool, header) and time.time() < end:
        time.sleep(1)
    s = lockers(pool, header)
    check(is_old(io, header) and s != own and "40001" not in s[0], "old lock, its owner is gone: no address %s" % s)

    def other():
        r = subprocess.run([sys.executable, __file__, "try-lock", pool, image], capture_output=True, text=True)
        return (r.stdout + r.stderr[-300:]).strip()

    def rbd_cmd(*a):
        r = subprocess.run(["rbd", *a], capture_output=True, text=True)
        return r.returncode, (r.stdout + r.stderr).strip()

    r = other()
    check(r in ("refused", "waits") and is_old(io, header), "librbd does not break it (another client %s)" % r)
    lock = json.loads(rbd_cmd("lock", "ls", "%s/%s" % (pool, image), "--format", "json")[1])[0]
    rm = "lock", "rm", "%s/%s" % (pool, image), lock["id"], lock["locker"]
    r = rbd_cmd(*rm)
    check(r[0] != 0 and is_old(io, header), "nor does 'rbd lock rm' (%d, %s)" % (r[0], r[1].splitlines()[-1:]))
    r = rbd_cmd(*rm, "--rbd-blocklist-on-break-lock=false")
    check(r[0] == 0 and error(lambda: lockers(pool, header)[0]) != 0, "'rbd lock rm' does without the blocklist (%d %s)" % r)
    r = other()
    check(r == "got it", "then another client gets the lock (%s)" % r)


# ---- The ops of one object wait in the OSD when the entry comes. The shell
# holds them up before, and lets go on "go".
def waits(pool, name, how, removed):
    old, oio = connect(pool)
    new, nio = connect(pool)
    start = b"start;"
    ops = []
    for i in range(40):  # each reads: they wait for the object's lock, one behind the other
        with rados.WriteOpCtx() as op:
            op.cmpext(start, 0)
            op.append(b"%04d;" % i)
            ops.append(oio.operate_aio_write_op(op, name))
    time.sleep(1)
    waiting = sum(not o.is_complete() for o in ops)
    a = addr_of(old)
    blocklist(new, a)
    got = []
    seen = nio.aio_read(name, 1 << 20, 0, lambda _, d: got.append(d))
    if removed:  # while they wait
        blocklist(new, a, "rm")
    time.sleep(1)
    print("go", flush=True)
    what = "ops waiting for the %s%s" % (how, ", entry removed meanwhile" if removed else "")
    if not check(finish([seen])[0] is not None and got, what + ": the new owner's read is answered"):
        return
    nio.write_full(name, b"new owner")
    res = finish(ops)
    time.sleep(1)
    n = sum(r is not None and r >= 0 for r in res)
    check(waiting >= 30, what + ": %d of 40 waited" % waiting)
    if how == "scrub":  # else some would be under way, to the replica that is stalled
        check(n == 0, what + ": none had begun")
    check(res == [0] * n + [-ESHUTDOWN] * (40 - n) and n < 40,
          what + ": %d were under way, the others refused (%s)" % (n, sorted(set(map(str, res)))))
    check(got[0] == start + b"".join(b"%04d;" % i for i in range(n)),
          what + ": the new owner sees those and no other")
    check(nio.read(name) == b"new owner", what + ": and nothing comes after")


# ---- What an entry applies to.
def listed(pool):
    admin, aio = connect(pool)
    c, io = connect(pool)
    a = addr_of(c)
    aio.write_full("obj", b"x")
    calls = {  # (not a listing: the Python module hides its errors; nvosd-bad-client has it)
        "write": lambda: io.write_full("obj", b"y"),
        "read": lambda: io.read("obj"),
        "stat": lambda: io.stat("obj"),
        "delete": lambda: io.remove_object("obj"),
        "class method": lambda: io.lock_exclusive("obj", "l", "c"),
        "read method": lambda: io.execute("obj", "lock", "list_locks", b""),
        "notify": lambda: io.notify("obj", "m", 1000),
        "watch": lambda: io.watch("obj", lambda *x: None).close(),
        "no such object": lambda: io.read("nothing"),
    }

    def all_calls():
        return {k: error(f) for k, f in calls.items() if k != "delete"}

    free = dict.fromkeys((k for k in calls if k != "delete"), 0) | {"no such object": 2}
    r = all_calls()
    check(r == free, "not listed: everything works %s" % r)
    io.unlock("obj", "l", "c")
    nonce = int(a.rsplit("/", 1)[1])
    # (Whole addresses and ranges would hit the cluster's own clients: they are
    # nvosd-bad-client's, which can be at another address.)
    for what, entry, hit in (("another nonce", "%s:0/%d" % (a.split(":")[0], nonce ^ 1), False),
                             ("another address", "127.0.0.10:0/%d" % nonce, False),
                             ("its address and nonce", a, True)):
        blocklist(admin, entry)
        c.wait_for_latest_osdmap()
        if hit:
            r = {k: error(f) for k, f in calls.items()}
            check(set(r.values()) == {ESHUTDOWN}, "%s listed: everything is refused %s" % (what, r))
            check(aio.read("obj") in (b"x", b"y"), "%s listed: others go on" % what)
        else:
            check(error(calls["write"]) == 0, "%s listed: not refused" % what)
        blocklist(admin, entry, "rm")
        c.wait_for_latest_osdmap()
        check(error(calls["write"]) == 0, "%s removed: it may write again" % what)
    blocklist(admin, a, expire=3.0)
    c.wait_for_latest_osdmap()
    r, t = error(calls["write"]), time.time()
    while error(calls["write"]) and time.time() < t + 40:
        time.sleep(0.5)
    check(r == ESHUTDOWN and error(calls["write"]) == 0, "an entry expires after %.0f s" % (time.time() - t))


# ---- A client that reconnects is still the same one.
def cut(c):  # its connections to the OSDs
    ports = {int(a["addr"].rsplit(":", 1)[1]) for o in json.loads(mon(c, "osd dump"))["osds"] if o["up"]
             for a in o["public_addrs"]["addrvec"]}
    n = 0
    for fd in os.listdir("/proc/self/fd"):
        try:
            s = socket.socket(fileno=os.dup(int(fd)))
        except OSError:
            continue
        try:
            if s.getpeername()[1] in ports:
                s.shutdown(socket.SHUT_RDWR)
                n += 1
        except (OSError, IndexError, TypeError):
            pass
        finally:
            s.close()
    return n


def reconnect(pool):
    import rbd
    c, io = connect(pool, RBD_CONF)
    me = addr_of(c)
    rbd.RBD().create(io, "img-re", 1 << 20, old_format=False,
                     features=rbd.RBD_FEATURE_LAYERING | rbd.RBD_FEATURE_EXCLUSIVE_LOCK)
    img = open_image(io, "img-re")
    img.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
    header = "rbd_header." + img.id()

    def shown():
        return watchers(pool, header), lockers(pool, header)

    check(shown() == ([me], [me]), "watch and lock show the client's own address, %s: %s" % (me, shown()))
    for i in range(3):
        n = cut(c)
        end = time.time() + 20
        while time.time() < end and error(lambda: img.write(b"%d" % i, 0)):
            time.sleep(0.2)
        time.sleep(1)
        s = shown()
        check(n > 0 and s == ([me], [me]), "after a reconnect (%d connections cut): %s" % (n, s))
    # Another client: the owner is alive, so its lock is not broken.
    other = subprocess.run([sys.executable, __file__, "try-lock", pool, "img-re"], capture_output=True, text=True)
    check(other.stdout.strip() in ("refused", "waits"), "another client does not get the lock (%s)" % (other.stdout + other.stderr[-300:]).strip())
    check(error(lambda: img.write(b"still", 0)) == 0 and img.is_exclusive_lock_owner(), "and its owner goes on writing")


def try_lock(pool, image):
    import rbd
    c, io = connect(pool, RBD_CONF)
    img = rbd.Image(io, image)
    res = []

    def take():
        try:
            img.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
            res.append("got it")
        except rbd.Error:
            res.append("refused")

    t = threading.Thread(target=take, daemon=True)  # librbd may try again for ever
    t.start()
    t.join(20)
    print(res[0] if res else "waits", flush=True)
    os._exit(0)


part, pool, args = sys.argv[1], sys.argv[2], sys.argv[3:]
if part == "old-owner":
    old_owner(pool, *args)
elif part == "try-lock":
    try_lock(pool, args[0])
elif part == "takeover":
    takeover(pool, args[0])
elif part == "dead-owner":
    dead_owner(pool)
elif part == "waits":
    waits(pool, args[0], args[1], args[2] == "removed")
elif part == "listed":
    listed(pool)
elif part == "reconnect":
    reconnect(pool)
sys.exit(1 if failed else 0)
