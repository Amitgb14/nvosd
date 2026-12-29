# where.py PID STOPFILE: what each reactor thread of PID does, looked at all the time until STOPFILE is there or PID has ended:
# on a CPU, or waiting in which system call, on which function of the kernel; and its CPU time and page faults.
import collections, glob, os, sys, time
pid, stop = sys.argv[1:]
NR = {"209": "io_submit", "208": "io_getevents", "333": "io_pgetevents", "232": "epoll_wait", "281": "epoll_pwait", "441": "epoll_pwait2", "202": "futex",
      "20": "writev", "46": "sendmsg", "0": "read", "1": "write", "19": "readv", "47": "recvmsg", "45": "recvfrom", "44": "sendto"}
def stat(t):
    f = open(t + "/stat").read().rsplit(")", 1)[1].split()
    return int(f[7]), int(f[11]) / 100, int(f[12]) / 100   # minor faults, user s, system s
def slurp(p):
    try: return open(p).read().strip()
    except OSError: return "?"
ts = glob.glob(f"/proc/{pid}/task/*"); a = {t: stat(t) for t in ts}
n = {t: collections.Counter() for t in ts}; t0 = time.time(); rounds = 0
def gone():
    s = slurp(f"/proc/{pid}/stat")
    return s == "?" or s.rsplit(")", 1)[1].split()[0] in "ZX"
while not os.path.exists(stop) and not gone():
    for t in ts:
        s = slurp(t + "/syscall").split(" ")[0]
        if s == "running": n[t]["on a CPU (or ready)"] += 1
        else: n[t][f"waits in {NR.get(s, s)}: {slurp(t + '/wchan')}"] += 1
    rounds += 1
d = time.time() - t0
print(f"where: {d:.2f} s, {rounds / d:.0f} looks a second at each thread")
for t in ts:
    try: b = stat(t)
    except OSError: print(f"  {t}: ended meanwhile"); continue
    f, u, s = (y - x for x, y in zip(a[t], b))
    if u + s < 0.03: continue
    print(f"  {slurp(t + '/comm')} {os.path.basename(t)}: user {u:.2f} s, system {s:.2f} s, {f} page faults; " + "; ".join(f"{100 * c / rounds:.1f}% {k}" for k, c in n[t].most_common(7)))
