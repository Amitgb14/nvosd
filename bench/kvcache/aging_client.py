# Aging test client, run inside the cluster's container (python3 rados):
#   aging_client.py POOL LIVE_MIB TOTAL_MIB [THREADS] [SEED]
# Keeps about LIVE_MIB of objects in POOL (sizes 4 KiB 50%, 64 KiB 20%, 1 MiB 20%,
# 2 MiB 10%), evicting random live objects, until TOTAL_MIB has been written, in 4
# quarters. After each quarter: up to 96 large objects written in it are read once
# (8 threads): GB/s, latency, and the disk's average read size (pieces). Stops
# writing if any nvosd OSD passes 92% used. One JSON line per quarter.
import json, os, random, sys, threading, time
import rados

pool, live_mib, total_mib = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
threads = int(sys.argv[4]) if len(sys.argv) > 4 else 8
seed = int(sys.argv[5]) if len(sys.argv) > 5 else 7
M = 1 << 20
SIZES = [(4096, 50), (64 << 10, 20), (M, 20), (2 * M, 10)]
payload = random.Random(1).randbytes(2 * M)

cl = rados.Rados(conffile=os.environ.get("CEPH_CONF", "/etc/ceph/ceph.conf"))
cl.connect()
io = cl.open_ioctx(pool)


def disk():
    for l in open("/proc/diskstats"):
        f = l.split()
        if f[2] == "dm-2":
            return int(f[3]), int(f[5])  # reads, sectors read
    return 0, 0


def max_nvosd_use():
    rc, out, _ = cl.mon_command(json.dumps({"prefix": "osd df", "format": "json"}), b"")
    nodes = json.loads(out)["nodes"]
    return max(n["utilization"] for n in nodes if n.get("device_class") == "nvosd")


rng = random.Random(seed)
lock = threading.Lock()
live = {}  # name -> size
names = []  # live names, for random eviction
live_bytes = written = 0
next_id = 0
stop = False


def pick():
    r = rng.randrange(100)
    for sz, w in SIZES:
        if r < w:
            return sz
        r -= w
    return SIZES[-1][0]


def next_op(limit, recent):
    global live_bytes, written, next_id
    with lock:
        if stop or written >= limit:
            return None
        sz = pick()
        if live_bytes + sz > live_mib * M and names:
            k = rng.randrange(len(names))
            name = names[k]
            names[k] = names[-1]
            names.pop()
            live_bytes -= live.pop(name)
            return ("rm", name, 0)
        name = f"age{next_id}"
        next_id += 1
        live[name] = sz
        names.append(name)
        live_bytes += sz
        written += sz
        if sz >= M:
            recent.append(name)
        return ("put", name, sz)


def worker(limit, recent, errs):
    while True:
        op = next_op(limit, recent)
        if op is None:
            return
        kind, name, sz = op
        try:
            if kind == "rm":
                io.remove_object(name)
            else:
                io.write_full(name, payload[:sz])
        except Exception as e:  # noqa: BLE001
            errs.append(f"{kind} {name}: {e}")


def guard():
    global stop
    while not stop:
        try:
            why = None
            if max_nvosd_use() > 92:
                why = "an nvosd OSD passed 92% used"
            rc, out, _ = cl.mon_command(json.dumps({"prefix": "osd stat", "format": "json"}), b"")
            st = json.loads(out)
            if st.get("num_up_osds", 0) < st.get("num_osds", 0):
                why = "an OSD is down"
            rc, out, _ = cl.mon_command(json.dumps({"prefix": "health", "format": "json"}), b"")
            if "OSD_FULL" in json.loads(out).get("checks", {}):
                why = "the cluster reports an OSD full"
            if why:
                stop = True
                print(json.dumps({"stopped": why}), flush=True)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(3)


g = threading.Thread(target=guard, daemon=True)
g.start()
for q in range(1, 5):
    recent, errs = [], []
    limit = total_mib * M * q // 4
    w0, t0 = written, time.time()
    ts = [threading.Thread(target=worker, args=(limit, recent, errs)) for _ in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    put_s = time.time() - t0
    put_gbps = (written - w0) / put_s / 1e9
    sample = [n for n in recent if n in live][-96:]
    lat, rlock = [], threading.Lock()
    it = iter(sample)

    def reader():
        while True:
            with rlock:
                n = next(it, None)
            if n is None:
                return
            a = time.time()
            io.read(n, live[n])
            with rlock:
                lat.append((time.time() - a) * 1e3)

    d0, t0 = disk(), time.time()
    rs = [threading.Thread(target=reader) for _ in range(threads)]
    for t in rs:
        t.start()
    for t in rs:
        t.join()
    dt, d1 = time.time() - t0, disk()
    nbytes = sum(live[n] for n in sample)
    lat.sort()
    reads = d1[0] - d0[0]
    print(json.dumps({
        "quarter": q, "written_mib": written // M, "live_mib": live_bytes // M, "put_gbps": round(put_gbps, 3),
        "read_objects": len(sample), "read_gbps": round(nbytes / dt / 1e9, 3) if sample else 0,
        "read_p50_ms": round(lat[len(lat) // 2], 2) if lat else 0, "read_p99_ms": round(lat[int(len(lat) * .99)], 2) if lat else 0,
        "disk_reads": reads, "disk_read_kib": round((d1[1] - d0[1]) * 512 / 1024 / reads, 1) if reads else 0,
        "disk_reads_per_object": round(reads / len(sample), 2) if sample else 0,
        "max_nvosd_use": round(max_nvosd_use(), 1), "errors": errs[:3], "n_errors": len(errs)}), flush=True)
    if stop:
        break
stop = True
io.close()
cl.shutdown()
