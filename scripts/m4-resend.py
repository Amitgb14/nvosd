#!/usr/bin/env python3
# Resent writes, for m4-check.sh (runs in the test cluster's mon container):
#   m4-resend.py POOL OBJECT append|check|mixed
# Queues writes on one object while one of its replicas is stalled, cuts
# this client's connections to the OSDs twice, so that librados sends them
# all again, and checks that each was applied exactly once, in order.
#   append  appends: they pipeline, the first ones are logged at once
#   check   appends that first compare the object's start: they read, so each
#           waits for the one before, most of them for the object's lock
#   mixed   both in turn
import atexit, json, os, socket, sys, time
import rados

pool, name, kind = sys.argv[1:4]
N = 40  # more than the OSD lets commit at once on one object
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
# On every way out, before the process takes its memory down: librados' threads
# read its options, and one that finds them gone ends us with an exception.
atexit.register(c.shutdown)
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


ports = osd_ports()
t0 = time.time()
START = b"start;"  # the caller has written it
ops, want = [], START
for i in range(N):
    rec = b"%04d;" % i
    want += rec
    if kind == "append" or (kind == "mixed" and i % 2 == 0):
        ops.append(io.aio_append(name, rec))
    else:
        with rados.WriteOpCtx() as op:
            op.cmpext(START, 0)
            op.append(rec)
            ops.append(io.operate_aio_write_op(op, name))
cuts = 0
for _ in range(2):
    time.sleep(0.5)
    cuts += cut(ports)
waiting = sum(not o.is_complete() for o in ops)
errs = []
if not cuts:
    errs.append("no connection to cut")
if not waiting:
    errs.append("no write was waiting: nothing was resent")
for i, o in enumerate(ops):
    end = time.time() + 60
    while not o.is_complete() and time.time() < end:
        time.sleep(0.05)
    if not o.is_complete():
        sys.exit("FAIL write %d did not finish" % i)
    if o.get_return_value() < 0:
        errs.append("write %d: error %d" % (i, o.get_return_value()))
got = io.read(name, 1 << 20)
if got != want:
    recs = got.split(b";")[1:-1]
    errs.append("%d records in the object, want %d; more than once: %d; %s" %
                (len(recs), N, len(recs) - len(set(recs)),
                 "in order" if recs == sorted(recs) else "out of order"))
for e in errs:
    print("FAIL", e)
print("     %d writes, %d waiting when resent, %d connections cut, %.1f s" % (N, waiting, cuts, time.time() - t0))
sys.exit(1 if errs else 0)
