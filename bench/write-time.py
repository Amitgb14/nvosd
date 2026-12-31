#!/usr/bin/env python3
# For write-time.sh.
#   write-time.py pick LOG FROM TO   the reports of an OSD (NVOSD_LAT=1) that lie wholly between two times (seconds since
#                                    1970): a line for each, as JSON. Exit status 1: there is none
#   write-time.py table RAW          the tables, from the raw output of write-time.sh. A file of several runs has a line
#                                    "# ---- NAME" before each: each gets its own tables
import datetime, json, re, statistics, sys
from collections import defaultdict

EVERY = 9.0  # seconds: an OSD reports what came since its last report, or since the last time that it looked
SLACK = 0.3  # ... or a bit later

LINE = re.compile(r"^  ([^:]+(?:: [^:]+)?): n=(\d+) avg=(\d+) p50<\d+ p99<\d+ p99\.9<\d+ us$")
NUM = r"([0-9.e+-]+)"
MORE = [  # a line, and (name, weight, value) of the numbers in it
    (re.compile(rf"^  msgr: sent (\d+) encode {NUM} frame {NUM} write {NUM} us/msg \((\d+) writes\); received (\d+) decode {NUM} handle {NUM} us/msg"),
     [("msgr: encode", 0, 1), ("msgr: frame", 0, 2), ("msgr: write", 0, 3), ("msgr: decode", 5, 6)]),
    (re.compile(rf"^  aio: (\d+) I/Os in (\d+) io_submit, {NUM} us per call"), [("aio: io_submit", 1, 2)]),
    # (The weight is the number of log writes: with one write at a time each commit has one.)
    (re.compile(rf"^  commit cpu: ops {NUM} record {NUM} apply {NUM} us; applied->durable {NUM} us; (\d+) log writes"),
     [("commit cpu: ops", 4, 0), ("commit cpu: record", 4, 1), ("commit cpu: apply", 4, 2)]),
]


def reports(text):
    "(time, lines) of each report; of its reads nothing"
    now = lines = None
    for l in text.splitlines():
        m = re.match(r"osd\.\d+(?:/\d+)? timing at (\S+)$", l)
        if m:
            if now is not None:
                yield now, lines
            now, lines, on = datetime.datetime.fromisoformat(m[1]).timestamp(), [], True
        elif now is not None:
            on = on and not l.endswith(" read latency:")
            if on:
                lines.append(l)
    if now is not None:
        yield now, lines


def values(lines):
    v = {}
    for l in lines:
        m = LINE.match(l)
        if m:
            v[m[1]] = [int(m[2]), float(m[3])]
        for r, names in MORE:
            m = r.match(l)
            for name, n, x in names if m else []:
                v[name] = [int(m[n + 1]), float(m[x + 1])]
    return v


def pick(log, begin, end):
    n = 0
    for at, lines in reports(open(log, errors="replace").read()):
        if at - EVERY - SLACK >= begin and at <= end:
            v = values(lines)
            if v:
                print(json.dumps(v))
                n += 1
    return n


# The steps of latency-1.md: what it had (from, to), and how it follows from the averages. They add up to the whole.
STEPS = [
    ("arrival, checks (arrival -> submit)", (4, 6), lambda g: g("arrival->submit")),
    ("two repop sends, one after the other", (17, 17), lambda g: g("primary: submit->repops sent")),
    ("replica: receive, decode, append_log, store CPU", (13, 13), lambda g: g("replica: received->queued")),
    ("replica: io_submit (record + data)", (9.4, 9.4), lambda g: g("aio: io_submit")),
    ("device write + completion", (17, 17), lambda g: g("replica: received->reply sent") - g("replica: received->queued")
     - g("replica: committed->reply sent") - g("aio: io_submit")),
    ("replica reply + both network notices", (13, 13), lambda g: g("submit->last replica") - g("primary: submit->repops sent")
     - g("replica: received->reply sent") + g("replica: committed->reply sent")),
    ("last ack -> client reply sent", (10, 10), lambda g: g("arrival->reply") - g("arrival->submit") - g("submit->last replica")),
    ("**arrival -> reply sent**", (91, 91), lambda g: g("arrival->reply")),
]
CLIENT = {("write", "avg"): 122.9, ("write", "p50"): 118.2, ("write", "p99"): 164.2, ("write", "p99.9"): 400.7,
          ("overwrite", "avg"): 127.3, ("overwrite", "p50"): 123.9, ("overwrite", "p99"): 169.1, ("overwrite", "p99.9"): 430.3}


def num(x):
    return "%.0f" % x if abs(x) >= 100 else "%.1f" % x


def cell(a):
    return "%s (%s to %s)" % (num(statistics.median(a)), num(min(a)), num(max(a))) if a else "-"


def verdict(a, old):
    "outside of the spread of the turns, and by more than the 1 us that the OSD cuts off"
    if len(a) < 2:
        return "one turn"
    return "worse" if min(a) > old[1] + 1 else "better" if max(a) < old[0] - 1 else "~"


def runs(raw):
    "(name, lines) of each run in the file; the only run of a file has no name"
    name, lines = None, []
    for l in open(raw):
        if l.startswith("# ---- "):
            if lines:
                yield name, lines
            name, lines = l[7:].strip(), []
        else:
            lines.append(l)
    yield name, lines


def table(raw, text):
    sums = defaultdict(lambda: [0, 0.0])  # (what, turn, name): weight, sum
    lat = defaultdict(list)
    turn_lat = {}
    for l in text:
        if l.startswith("#"):
            print(l[2:].rstrip() + "  ")
        elif l.startswith("L "):
            _, turn, kind, _, what, rest = l.split(" ", 5)
            if (what, kind, "avg", turn) in turn_lat:
                sys.exit("%s has turn %s twice: of several runs each needs a line '# ---- NAME' before it" % (raw, turn))
            for k, x in re.findall(r"(\S+)=([0-9.]+)us", rest):
                lat[what, kind, k].append(float(x))
                turn_lat[what, kind, k, turn] = float(x)
        elif l.startswith("S "):
            _, turn, what, _, rest = l.split(" ", 4)
            for name, (n, x) in json.loads(rest).items():
                s = sums[what, turn, name]
                s[0] += n
                s[1] += n * x
    avg = defaultdict(dict)  # (what, name): turn -> average
    for (what, turn, name), (n, s) in sums.items():
        if n:
            avg[what, name][turn] = s / n

    def per_turn(what, f):
        out = []
        for turn in sorted({t for w, t, _ in sums if w == what}, key=int):
            try:
                out.append((turn, f(lambda name: avg[what, name][turn])))
            except KeyError:  # this turn has no such line
                pass
        return out

    if not sums or not lat:
        sys.exit("no results in " + raw)
    print("\n### Where the time goes, us (averages; the median of the turns, and from the lowest to the highest)\n")
    print("| step on the critical path | 17 December | new objects | | overwrites |\n|---|---|---|---|---|")
    for name, old, f in STEPS:
        a, b = ([x for _, x in per_turn(w, f)] for w in ("write", "overwrite"))
        o = num(old[0]) if old[0] == old[1] else "%g to %g" % old
        print("| %s | %s | %s | %s | %s |" % (name, o, cell(a), verdict(a, old), cell(b)))
    rest = [[turn_lat[w, "lat", "avg", t] - x for t, x in per_turn(w, STEPS[-1][2]) if (w, "lat", "avg", t) in turn_lat] for w in ("write", "overwrite")]
    print("| the client, and both ways to it | 30 | %s | %s | %s |" % (cell(rest[0]), verdict(rest[0], (30, 30)), cell(rest[1])))
    print("\n### What the client sees, us\n")
    print("| | 17 December | now | | with NVOSD_LAT=1 |\n|---|---|---|---|---|")
    for (what, k), old in CLIENT.items():
        a = lat[what, "plain", k]
        print("| %s, %s | %s | %s | %s | %s |" % ("new objects" if what == "write" else "overwrites", k, num(old), cell(a), verdict(a, (old, old)), cell(lat[what, "lat", k])))
    print("\n### All that the OSDs measured, us\n\n| | new objects | overwrites |\n|---|---|---|")
    for name in dict.fromkeys(n for _, n in avg):
        print("| %s | %s | %s |" % (name, *(cell([x for _, x in per_turn(w, lambda g: g(name))]) for w in ("write", "overwrite"))))


if len(sys.argv) == 5 and sys.argv[1] == "pick":
    sys.exit(0 if pick(sys.argv[2], float(sys.argv[3]), float(sys.argv[4])) else 1)
elif len(sys.argv) == 3 and sys.argv[1] == "table":
    for name, text in runs(sys.argv[2]):
        if name:
            print("\n## %s\n" % name)
        table(sys.argv[2], text)
else:
    sys.exit("write-time.py pick LOG FROM TO | table RAW")
