#!/usr/bin/env python3
# Clients that ask for more than an OSD can hold, for overload-check.sh (runs
# in the test cluster's mon container):
#   overload-check.py hold POOL CLIENTS MB   each client queues MB of 256 KiB
#        writes at once and waits until all are done, however long that takes.
#        Then every object must have the last write to it
#   overload-check.py live POOL SECONDS      4 KiB writes, one after another:
#        how many, and how long the slowest took. Fails if one took over 5 s
#   overload-check.py stopped POOL CLIENTS SECONDS   each client asks for 1 GiB
#        in reads of 4 MiB, and is stopped (SIGSTOP) before it reads the
#        replies. Goes on after SECONDS: every read must come back right
import os, signal, sys, time
import rados

what, pool = sys.argv[1:3]
OBJECTS, PIECE = 8, 256 << 10


def client():
    c = rados.Rados(conffile="/etc/ceph/ceph.conf")
    c.conf_set("objecter_inflight_ops", "1000000")
    c.conf_set("objecter_inflight_op_bytes", str(64 << 30))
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


def reader(i):
    c, io = client()
    want = {k: b"%08d" % k * (1 << 19) for k in range(OBJECTS)}
    asked, right = [], [False] * 256

    def came(n, data):  # not kept: 1 GiB
        right[n] = data == want[n % OBJECTS]

    for n in range(256):
        asked.append(io.aio_read(f"big.{n % OBJECTS}", 4 << 20, 0, lambda _, data, n=n: came(n, data)))
    os.kill(os.getpid(), signal.SIGSTOP)
    for n, d in enumerate(asked):
        d.wait_for_complete_and_cb()
        if not right[n]:
            print(f"client {i}: read {n} of big.{n % OBJECTS} gave {d.get_return_value()}")
            return 1
    return 0


if what == "hold":
    ok = wait(fork(int(sys.argv[3]), hold))
elif what == "live":
    live()
else:
    c, io = client()
    for k in range(OBJECTS):
        io.write_full(f"big.{k}", b"%08d" % k * (1 << 19))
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
