#!/usr/bin/env python3
"""prep.py FORMAT IN.jsonl OUT.bin [SLOTS]: a trace of LLM requests in the form sim.cc reads.

One object is what 512 tokens need (blocks of a request that are not full are
left out). OUT holds 32-bit numbers: for each request, in the order of time,
how many objects it has, its session, and the objects' numbers from the start of
the prompt. Two requests share an object if all their tokens up to its end are
the same, and the model.

FORMAT mooncake: blocks of 512 tokens, one time for all.
FORMAT agentx: blocks of 64 tokens; each session has a time of its own and
shares nothing with others. SLOTS (32) sessions run at a time, in the order of
the file; when one ends, the next one starts.
"""
import array
import heapq
import json
import multiprocessing
import sys


def objects(ids, per, start, known):
    """The objects of a request: numbers by the one before and the blocks in it."""
    out, before = array.array("I"), start
    for i in range(0, len(ids) - per + 1, per):
        before = known.setdefault((before, *ids[i:i + per]), len(known))
        out.append(before)
    return out


def session(line):
    """[(time, objects)], how many objects, and the end's time, of one line of agentx."""
    known, reqs = {}, []
    for r in json.loads(line)["requests"]:
        reqs += r["requests"] if "requests" in r else [r]
    reqs = [r for r in reqs if "hash_ids" in r]
    reqs.sort(key=lambda r: r["t"])
    out = [(r["t"], objects(r["hash_ids"], 8, r["model"], known)) for r in reqs]
    return out, len(known), max((r["t"] + r.get("api_time", 0) for r in reqs), default=0)


def agentx(lines, slots, workers=6):
    free, first, runs = [0.0] * max(slots, 1), 0, []
    with multiprocessing.Pool(workers) as pool:
        for n, (reqs, count, end) in enumerate(pool.imap(session, lines)):
            start = heapq.heappop(free)
            heapq.heappush(free, start + end)
            runs += [(start + t, n, i, first, o) for i, (t, o) in enumerate(reqs)]
            first += count
    runs.sort(key=lambda r: r[:3])
    for _, n, _, base, o in runs:
        yield n, array.array("I", [base + x for x in o])


def mooncake(lines):
    known, sessions = {}, {}
    for r in sorted(map(json.loads, lines), key=lambda r: r["timestamp"]):
        full = r["hash_ids"][:r["input_length"] // 512]
        o = objects(full, 1, None, known)
        # No session is given: those with the same second object are taken as one.
        yield sessions.setdefault(tuple(full[:2]), len(sessions)), o


def main():
    fmt, src, dst = sys.argv[1:4]
    with open(src) as f, open(dst, "wb") as out:
        lines = (l for l in f if l.strip())
        for n, o in mooncake(lines) if fmt == "mooncake" else agentx(lines, int((sys.argv[4:] or [32])[0])):
            array.array("I", [len(o), n]).tofile(out)
            o.tofile(out)


if __name__ == "__main__":
    main()
