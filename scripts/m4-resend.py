#!/usr/bin/env python3
# Resent writes, for m4-check.sh (runs in the test cluster's mon container):
#   m4-resend.py POOL OBJECT append|check|mixed|stream|scrub
# Queues writes on one object while one of its replicas is stalled, cuts
# this client's connections to the OSDs twice, so that librados sends them
# all again, and checks that each was applied exactly once, in order.
#   append  appends: they pipeline, the first ones are logged at once
#   check   appends that first compare the object's start: they read, so each
#           waits for the one before, most of them for the object's lock
#   mixed   both in turn
#   stream  both in turn, for 6 s without a break, and no connection is cut:
#           for an interval change meanwhile. The client asks for the newest map
#           all the time, so that it has the new one before the OSD does
#   scrub   as stream, without that, for 12 s: for scrubs meanwhile. Now and
#           then it asks for the object's size: that of all writes before
import atexit, json, os, socket, sys, threading, time
import rados

pool, name, kind = sys.argv[1:4]
STREAM = kind in ("stream", "scrub")
N = 100000 if STREAM else 40  # more than the OSD lets commit at once on one object
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
# On every way out, before the process takes its memory down: librados' threads
# read its options, and one that finds them gone ends us with an exception.
atexit.register(c.shutdown)
if STREAM:
    c.conf_set("objecter_inflight_ops", "1000000")  # do not wait for the first ones
c.connect()
io = c.open_ioctx(pool)
atexit.register(io.close)


def osd_ports():
    r, out, err = c.mon_command(json.dumps({"prefix": "osd dump", "format": "json"}), b"")
    assert r == 0, err
    return {int(a["addr"].rsplit(":", 1)[1]) for o in json.loads(out)["osds"] if o["up"]
            for a in o["public_addrs"]["addrvec"]}


def cut(ports):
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


stop = threading.Event()


def newest_map():
    while not stop.is_set():
        c.wait_for_latest_osdmap()
        time.sleep(0.0005)


ports = osd_ports()
if kind == "stream":
    t = threading.Thread(target=newest_map, daemon=True)
    t.start()
    atexit.register(lambda: (stop.set(), t.join()))  # before the shutdown above
t0 = time.time()
START = b"start;"  # the caller has written it
ops, want, sizes = [], START, []
for i in range(N):
    if STREAM:
        if time.time() > t0 + (12 if kind == "scrub" else 6):
            break
        time.sleep(0.0005)
    rec = b"%06d;" % i
    want += rec
    if kind == "append" or (kind in ("mixed", "stream") and i % 2 == 0):
        ops.append(io.aio_append(name, rec))
    else:
        with rados.WriteOpCtx() as op:
            op.cmpext(START, 0)
            op.append(rec)
            ops.append(io.operate_aio_write_op(op, name))
    if kind == "scrub" and i % 10 == 0:
        ops.append(io.aio_stat(name, lambda _, size, mtime, now=len(want): sizes.append((size, now))))
cuts = 0
for _ in range(0 if STREAM else 2):
    time.sleep(0.5)
    cuts += cut(ports)
waiting = sum(not o.is_complete() for o in ops)
errs = []
N = i if STREAM else N
if not cuts and not STREAM:
    errs.append("no connection to cut")
if not waiting and not STREAM:
    errs.append("no write was waiting: nothing was resent")
for i, o in enumerate(ops):
    end = time.time() + 60
    while not o.is_complete() and time.time() < end:
        time.sleep(0.05)
    if not o.is_complete():
        sys.exit("FAIL write %d did not finish" % i)
    if o.get_return_value() < 0:
        errs.append("write %d: error %d" % (i, o.get_return_value()))
bad = [(size, now) for size, now in sizes if size != now]
if bad:
    errs.append("%d of %d sizes are not those of the writes before; the first: %s, want %d" %
                (len(bad), len(sizes), *bad[0]))
got = io.read(name, 1 << 22)
if got != want:
    recs = got.split(b";")[1:-1]
    errs.append("%d records in the object, want %d; more than once: %d; %s" %
                (len(recs), N, len(recs) - len(set(recs)),
                 "in order" if recs == sorted(recs) else "out of order"))
for e in errs:
    print("FAIL", e)
print("     %d writes, %d waiting when resent, %d connections cut, %.1f s" % (N, waiting, cuts, time.time() - t0))
sys.exit(1 if errs else 0)
