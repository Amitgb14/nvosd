# How long clients wait when the primary of their PG changes and the old one stays up (map-wait.sh).
# In the mon container: map-wait.py POOL SECONDS OSD...
# Each client has a session of its own and one object, which it writes again and again, one
# write at a time. Six PGs (size 2, three OSDs) move from their primary to the OSD without a
# copy, as the balancer does it (upmap), and back, twice.
import json, rados, sys, threading, time
pool, secs, osds, n = sys.argv[1], float(sys.argv[2]), [int(x) for x in sys.argv[3:]], 16
def session():
    r = rados.Rados(conffile="/etc/ceph/ceph.conf"); r.connect(timeout=20); return r
admin = session()
def mon(**kw):
    rc, out, err = admin.mon_command(json.dumps(dict(kw, format="json")), b"")
    if rc: sys.exit("%s: %s" % (kw, err))
    return out
primaries = lambda: [json.loads(mon(prefix="osd map", pool=pool, object="w%d" % i))["acting_primary"] for i in range(n)]
ops = [[] for _ in range(n)]  # (when it began, how long)
end, bad = [False], []
def client(i):
    try:
        io = session().open_ioctx(pool)
        while not end[0]:
            t = time.monotonic()
            io.write_full("w%d" % i, b"%d" % len(ops[i]))
            ops[i].append((t, time.monotonic() - t))
            time.sleep(0.01)
    except Exception as e:
        bad.append("client %d: %r" % (i, e))
threads = [threading.Thread(target=client, args=(i,), daemon=True) for i in range(n)]
for t in threads: t.start()
time.sleep(5)
moves, picks = [], {}
for i in range(n):
    p = json.loads(mon(prefix="osd map", pool=pool, object="w%d" % i))
    picks.setdefault(p["pgid"], p)
picks = list(picks.values())[:6]
for back in (0, 1, 0, 1):
    before, at = primaries(), time.monotonic()
    for p in picks:
        spare = [o for o in osds if o not in p["acting"]][0]
        if back: mon(prefix="osd rm-pg-upmap-items", pgid=p["pgid"])
        else: mon(prefix="osd pg-upmap-items", pgid=p["pgid"], id=[p["acting_primary"], spare])
    time.sleep(secs)
    after = primaries()
    moves.append((at, "moved back" if back else "moved away", [i for i in range(n) if before[i] != after[i]]))
end[0] = True
for t in threads: t.join()
waits, others = [], []
for at, name, hit in moves:
    longest = [max((d for t, d in ops[i] if t < at + secs and t + d > at), default=0) for i in range(n)]
    w = sorted(longest[i] for i in hit)
    o = max((longest[i] for i in range(n) if i not in hit), default=0)
    waits += w; others.append(o)
    print("%s: %d clients got another primary and waited %s s; the others at most %.2f s" % (name, len(hit), " ".join("%.2f" % x for x in w), o))
waits.sort()
if waits: print("all %d: median %.2f s, most %.2f s; the others at most %.2f s" % (len(waits), waits[len(waits) // 2], waits[-1], max(others)))
for b in bad: print(b)
sys.stdout.flush()
sys.exit(1 if bad or not waits else 0)
