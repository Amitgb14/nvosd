#!/usr/bin/env python3
# Clients that ask for more than an OSD can hold, for overload-check.sh (runs
# in the test cluster's mon container):
#   overload-check.py hold POOL CLIENTS MB   each client queues MB of 256 KiB
#        writes at once and waits until all are done, however long that takes.
#        Then every object must have the last write to it
#   overload-check.py live POOL SECONDS      4 KiB writes, one after another:
#        how many, and how long the slowest took. Fails if one took over 5 s
#   overload-check.py stopped POOL CLIENTS SECONDS   each client asks for 1 GiB
#        in replies of 4 MiB, data and omap, and is stopped (SIGSTOP) before it reads the
#        replies. Goes on after SECONDS: every read must come back right
#   overload-check.py names POOL PREFIX N DATA   writes PREFIX.0 to PREFIX.N-1
#   overload-check.py order POOL PREFIX N MOST   writes to all of these, which
#        cannot be done yet. Until they are (240 s at most), numbers are appended to
#        other objects without a break, MOST under way at once: each must be there in
#        the end, once and in order
#   overload-check.py resent POOL N           appends numbers to one object, one by one until
#        there is no answer, then N at once, and says how many have one after
#        3 s. Each must be there in the end, once and in order
#   overload-check.py count POOL              how many of these are in the object
import os, signal, sys, threading, time
import rados

what, pool = sys.argv[1:3]
OBJECTS, PIECE = 8, 256 << 10


def client(**more):
    c = rados.Rados(conffile="/etc/ceph/ceph.conf")
    c.conf_set("objecter_inflight_ops", "1000000")
    c.conf_set("objecter_inflight_op_bytes", str(64 << 30))
    for k, v in more.items():
        c.conf_set(k, v)
    c.connect()
    return c, c.open_ioctx(pool)


def fork(n, fn):
    pids = []
    for i in range(n):
        pid = os.fork()
        if pid == 0:
            rc = 1
            try:
                rc = fn(i)
            except BaseException as e:
                print(f"client {i}: {type(e).__name__} {e}", flush=True)
            sys.stdout.flush()
            os._exit(rc)
        pids.append(pid)
    return pids


def wait(pids):
    return all([os.waitpid(p, 0)[1] == 0 for p in pids])


def piece(i, n):
    return (b"%04d%08d" % (i, n)) * (PIECE // 12)


def hold(i):
    c, io = client()
    n = int(sys.argv[4]) * (1 << 20) // PIECE
    done = [io.aio_write_full(f"hold.{i}.{k % OBJECTS}", piece(i, k)) for k in range(n)]
    print(f"client {i}: {n} writes queued", flush=True)
    for d in done:
        d.wait_for_complete()
    bad = [d.get_return_value() for d in done if d.get_return_value() != 0]
    for o in range(min(OBJECTS, n)):
        last = max(k for k in range(n - OBJECTS, n) if k % OBJECTS == o)
        if io.read(f"hold.{i}.{o}", PIECE) != piece(i, last):
            bad.append(f"hold.{i}.{o} does not have its last write")
    if bad:
        print(f"client {i}: {len(bad)} wrong: {bad[:3]}")
    return bool(bad)


def order():  # (pool with one PG)
    prefix, n, most = sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
    # As over a slow network: what an OSD says is heard up to 20 ms later, still in
    # order. So the client sends more before it hears that it is to wait, or may go on.
    c, io = client(ms_inject_delay_type="osd", ms_inject_delay_max="0.02", ms_inject_delay_probability="1")
    streams, sent, wrong, stop = 16, 0, [], threading.Event()
    # The even ones from the start: they, too, are then missing on the OSD that is
    # away. The odd ones only once the client waits, so that they are whole on every
    # OSD: an append to one need not wait for its recovery.
    # (The fault of a client with backoffs for a PG and for its objects at once shows
    # here only now and then: one run of three. osd_held_test always shows it.)
    count, kinds = [0] * streams, [range(0, streams, 2)]
    # The client numbers its ops as they are submitted (the tid in their request id).
    ids, last, one = {}, 0, threading.Lock()
    # Not the client's own limit (objecter_inflight_ops): the writes that wait count for that, too.
    room, give_up, full = threading.Semaphore(most), time.time() + 240, []

    def submit(key, op, *args):
        nonlocal last
        with one:
            last += 1
            ids[key] = f"client.{c.get_instance_id()}.0:{last}"
            return op(*args)

    def appends():
        nonlocal sent
        done = []
        while not stop.is_set() and time.time() < give_up:
            if not room.acquire(blocking=False):
                full.append(sent)
                room.acquire(timeout=0.5) and room.release()
                continue
            now = kinds[-1]
            k = now[sent % len(now)]
            n = count[k]
            count[k] += 1
            done.append(submit((k, n), io.aio_append, f"stream.{k}", b"%09d\n" % n, lambda _: room.release()))
            sent += 1
            if sent % 8 == 0:
                time.sleep(0.002)
        for d in done:
            d.wait_for_complete()
            if d.get_return_value() != 0:
                wrong.append(d.get_return_value())

    t = threading.Thread(target=appends)
    t.start()
    time.sleep(1)
    writes = [submit((prefix, k), io.aio_write_full, f"{prefix}.{k}", b"last %d" % k) for k in range(n)]
    time.sleep(2)
    kinds.append(range(streams))
    print("writes queued", flush=True)
    for d in writes:
        d.wait_for_complete()
        if d.get_return_value() != 0:
            wrong.append(d.get_return_value())
    print("writes done", flush=True)
    if full:
        wrong.append(f"no room for more appends after {full[0]}: nothing new was sent while the client waited")
    time.sleep(3)
    stop.set()
    t.join()
    wrong += [f"{prefix}.{k}" for k in range(n) if io.read(f"{prefix}.{k}") != b"last %d" % k]
    for k in range(streams):
        size = io.stat(f"stream.{k}")[0]
        data = b"".join(io.read(f"stream.{k}", 1 << 20, at) for at in range(0, size, 1 << 20))
        got = [int(x) for x in data.split()]
        want = list(range(count[k]))
        if got != want:
            at = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), min(len(got), len(want)))
            wrong.append(f"stream.{k}: {len(got)} of {len(want)}, from {at} on: {got[at:at + 6]}")
            where = {}
            for i, x in enumerate(got):
                where.setdefault(x, []).append(i * 10)
            for x, at in where.items():
                if len(at) > 1:
                    print(f"doubled: stream.{k} number {x} at offsets {at}, {ids.get((k, x))}", flush=True)
            for x in sorted(set(want) - set(where)):
                print(f"lost: stream.{k} number {x}, {ids[k, x]}", flush=True)
    print(f"{sent} appends in {streams} objects, {most} at once, {n} writes; {len(wrong)} wrong: {wrong[:4]}", flush=True)
    return not wrong


def resent():  # (stopped after it has said so, and let go on after the interval has changed)
    c, io = client(ms_inject_delay_type="osd", ms_inject_delay_max="5", ms_inject_delay_probability="0")
    n, done, last = int(sys.argv[3]), [], time.time()

    def append():
        done.append(io.aio_append("resent", b"%09d\n" % len(done)))

    # One after the other until an OSD answers no more, and then the rest at once: the
    # primary sends them only as long as it has just heard how much room that OSD has.
    append()
    while time.time() - last < 0.3:
        if done[-1].is_complete():
            if len(done) == 20:
                print("ready", flush=True)
            append()
            last = time.time()
        time.sleep(0.01)
    before = len(done) - 1
    while len(done) < before + n:
        append()
    time.sleep(3)
    print(f"{n} appends sent, {sum(d.is_complete() for d in done[before:])} answered, {before} before them", flush=True)
    # Answers from before the change come after the new map: it does not know them by then.
    c.conf_set("ms_inject_delay_probability", "1")
    for d in done:
        d.wait_for_complete()
    bad = [d.get_return_value() for d in done if d.get_return_value() != 0]
    got = [int(x) for x in io.read("resent", 1 << 20).split()]
    twice = len(got) - len(set(got))
    print(f"{len(done)} appends, {twice} of them twice; errors: {bad[:3]}", flush=True)
    return not bad and got == list(range(len(done)))


def live():
    c, io = client()
    end, n, slowest = time.time() + float(sys.argv[3]), 0, 0
    while time.time() < end:
        t = time.time()
        d = io.aio_write_full(f"live.{n % 64}", b"x" * 4096)
        while not d.is_complete():
            if time.time() - t > 5:
                print(f"     a write took over 5 s, after {n}", flush=True)
                os._exit(1)
            time.sleep(0.0002)
        n += 1
        slowest = max(slowest, time.time() - t)
    print(f"     {n} writes, the slowest {slowest * 1000:.0f} ms", flush=True)
    os._exit(0)


def omap_value(k, n):
    return b"%08d" % (k * 10000 + n) * 512  # 4 KiB


def reader(i):
    c, io = client()
    want = {k: b"%08d" % k * (1 << 19) for k in range(OBJECTS)}
    asked, right = [], [False] * 256

    def came(n, data):  # not kept: 1 GiB
        right[n] = data == want[n % OBJECTS]

    for n in range(256):
        k = n % OBJECTS
        if n % 4 == 0:  # (these are parts of the OSD's cache)
            asked.append((n, io.aio_read(f"big.{k}", 4 << 20, 0, lambda _, data, n=n: came(n, data)), None, None))
        else:  # made for each reply
            op = io.create_read_op()
            vals, _ = io.get_omap_vals(op, "", "", 1024)
            asked.append((n, io.operate_aio_read_op(op, f"big.{k}"), op, vals))
    os.kill(os.getpid(), signal.SIGSTOP)
    for n, d, op, vals in asked:
        d.wait_for_complete_and_cb()
        if op:
            got = [v for _, v in vals]
            right[n] = got == [omap_value(n % OBJECTS, j) for j in range(1024)]
            del got
            io.release_read_op(op)
        if not right[n]:
            print(f"client {i}: read {n} of big.{n % OBJECTS} gave {d.get_return_value()}")
            return 1
    return 0


if what == "hold":
    ok = wait(fork(int(sys.argv[3]), hold))
elif what == "names":
    c, io = client()
    for d in [io.aio_write_full(f"{sys.argv[3]}.{k}", b"%s" % sys.argv[5].encode()) for k in range(int(sys.argv[4]))]:
        d.wait_for_complete()
        assert d.get_return_value() == 0
    ok = True
elif what == "order":
    ok = order()
elif what == "resent":
    ok = resent()
elif what == "count":
    c, io = client()
    print(io.stat("resent")[0] // 10, flush=True)
    ok = True
elif what == "live":
    live()
else:
    c, io = client()
    for k in range(OBJECTS):
        io.write_full(f"big.{k}", b"%08d" % k * (1 << 19))
        for at in range(0, 1024, 256):
            with rados.WriteOpCtx() as op:
                io.set_omap(op, tuple(f"{j:04d}" for j in range(at, at + 256)),
                            tuple(omap_value(k, j) for j in range(at, at + 256)))
                io.operate_write_op(op, f"big.{k}")
    io.close()
    c.shutdown()
    pids = fork(int(sys.argv[3]), reader)
    for p in pids:
        os.waitpid(p, os.WUNTRACED)
    print("     all clients stopped", flush=True)
    time.sleep(float(sys.argv[4]))
    for p in pids:
        os.kill(p, signal.SIGCONT)
    ok = wait(pids)
os._exit(0 if ok else 1)
