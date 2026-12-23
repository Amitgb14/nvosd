#!/usr/bin/env python3
# Ops on an object that is being recovered, for m4-check.sh (runs in the test
# cluster's mon container):
#   m4-held.py POOL OBJECT OSD
# Sends appends, and a stat after every third, to an object that cannot be
# served now, until some time after the first is answered; as fast as it can once
# OSD is up, which has the object. Some are held, others come while the object
# is recovered (that takes about a millisecond) or right after. Checks
# that each append is there once, in order, and that each stat saw those before
# it and no other. Then cuts the object to what it was.
import atexit, json, sys, threading, time
import rados

pool, name, osd = sys.argv[1:4]
c = rados.Rados(conffile="/etc/ceph/ceph.conf")
# On every way out, before the process takes its memory down: librados' threads
# read its options, and one that finds them gone ends us with an exception.
atexit.register(c.shutdown)
c.conf_set("objecter_inflight_ops", "1000000")  # do not wait for the held ones
c.connect()
io = c.open_ioctx(pool)
REC = 7
writes, stats = [], []
errs = []


def stat():
    n = len(writes)
    got = []
    stats.append((n, got, io.aio_stat(name, lambda comp, size, mtime: got.append(size))))


up = threading.Event()


def watch():
    while not up.is_set():
        _, out, _ = c.mon_command(json.dumps({"prefix": "osd dump", "format": "json"}), b"")
        if any(o["osd"] == int(osd) and o["up"] for o in json.loads(out)["osds"]):
            up.set()
        time.sleep(0.05)


watcher = threading.Thread(target=watch, daemon=True)
watcher.start()


@atexit.register
def leave():
    up.set()
    watcher.join()
    io.close()


held = 0
start, first = time.time(), None
while True:
    writes.append(io.aio_append(name, b"%06d;" % len(writes)))
    if len(writes) % 3 == 0:
        stat()
    if first is None:
        if writes[0].is_complete():
            first, held = time.time(), len(writes)
        elif time.time() - start > 90:
            sys.exit("FAIL the first append is not answered")
    elif time.time() - first > 2:
        break
    if first is not None or not up.is_set() or len(writes) > 100000:
        time.sleep(0.002)
for i, w in enumerate(writes + [s[2] for s in stats]):
    end = time.time() + 60
    while not w.is_complete() and time.time() < end:
        time.sleep(0.01)
    if not w.is_complete():
        sys.exit("FAIL op %d is not answered" % i)
    if w.get_return_value() < 0:
        errs.append("op %d: error %d" % (i, w.get_return_value()))
c.wait_for_latest_osdmap()
size, _ = io.stat(name)
base = size - REC * len(writes)
if base < 0:
    errs.append("%d bytes, less than the %d appends" % (size, len(writes)))
else:
    got = io.read(name, REC * len(writes) + 1, base)
    if got != b"".join(b"%06d;" % i for i in range(len(writes))):
        recs = got.split(b";")[:-1]
        bad = next((i for i, r in enumerate(recs) if r != b"%06d" % i), -1)
        errs.append("append %d is not where it should be: %r" % (bad, recs[max(bad - 2, 0):bad + 3]))
    wrong = [(n, (g[0] - base) / REC) for n, g, _ in stats if g and g[0] != base + REC * n]
    if wrong:
        errs.append("%d of %d stats out of order; the first after %d appends saw %g" % (len(wrong), len(stats), *wrong[0]))
    io.trunc(name, base)
for e in errs:
    print("FAIL", e)
print("     %s: %d appends, %d stats, %d appends sent before the first was answered" % (name, len(writes), len(stats), held))
sys.exit(1 if errs else 0)
