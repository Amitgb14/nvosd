#!/usr/bin/env bash
# The slowest writes and what they waited for (src/osd/op_history.h), as `ceph tell osd.N` shows them,
# on a test cluster of three nvosd OSDs (quickstart.sh --size 3 --cores 8: the smallest logs):
#   usual     a write is in the primary's history with its stages, and in both replicas' with the
#             same request id
#   replica   one replica's disk is slow: the primary names that one as the last to answer
#   flight    a write that hangs is among the ops in flight, and no longer once it is done
#   log       a slow disk and more large omap values than the log has room for: log_wait
#   options   a threshold set at runtime; the tracker off and on again
# About four minutes. Makes and deletes the pool nvslow.
#   scripts/slow-ops-check.sh [STEP...]
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
STEPS=(usual replica flight log options)
WANT=("$@"); [[ $# -gt 0 ]] || WANT=("${STEPS[@]}")
for s in "${WANT[@]}"; do [[ " ${STEPS[*]} " == *" $s "* ]] || { sed -n '2,13p' "$0"; exit 2; }; done
want() { [[ " ${WANT[*]} " == *" $1 "* ]]; }
POOL=nvslow
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
# The end takes both options away: not a value of somebody else.
CONF=$(c config dump) || fail "cannot read the options"
! grep -E 'osd_op_history_slow_op_threshold|osd_enable_op_tracker' <<<"$CONF" || fail "these are set already, and would be lost"
T=$(mktemp -d)
start() {
  : >"$T/io$1"
  scripts/test-cluster.sh nvosd-start "$1" --inject-hung-io "$T/io$1" >/dev/null || fail "osd.$1 did not start"
}
disk() { printf '%s\n' "$2" >"$T/new"; cat "$T/new" >"$T/io$1"; sleep 1; }  # OSD, what its I/O does
clean_up() {
  set +e
  for o in "${OSDS[@]}"; do : >"$T/io$o"; done
  [[ -z ${writer:-} ]] || kill "$writer"
  podman exec nvosd-mon pkill -9 -f slow-ops-check.py
  c config rm osd osd_op_history_slow_op_threshold
  c config rm osd osd_enable_op_tracker
  c osd pool rm $POOL $POOL --yes-i-really-really-mean-it
  # As they were: without the file, which goes.
  for o in "${OSDS[@]}"; do scripts/test-cluster.sh nvosd-stop "$o"; scripts/test-cluster.sh nvosd-start "$o"; done
  rm -rf "$T"
} >/dev/null 2>&1
trap clean_up EXIT
podman cp scripts/slow-ops-check.py nvosd-mon:/tmp/slow-ops-check.py
for o in "${OSDS[@]}"; do scripts/test-cluster.sh nvosd-stop "$o" >/dev/null; start "$o"; done
c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true
c osd pool create $POOL 1 1 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 3 >/dev/null 2>&1; c osd pool set $POOL min_size 2 >/dev/null 2>&1
for _ in $(seq 90); do
  read -r P R1 R2 <<<"$(c pg ls-by-pool $POOL -f json 2>/dev/null | python3 -I -c '
import json, sys
p = json.load(sys.stdin)["pg_stats"][0]
if p["state"] == "active+clean" and len(p["acting"]) == 3:
    print(p["acting_primary"], *[o for o in p["acting"] if o != p["acting_primary"]])' 2>/dev/null)" || true
  [[ ${R2:-} ]] && break
  sleep 1
done
[[ ${R2:-} ]] || fail "the pool's PG is not clean in time"
put() { timeout 120 podman exec nvosd-mon python3 -I /tmp/slow-ops-check.py $POOL put "$1"; }  # an object of 4 KiB
dump() { c tell "osd.$1" "$2" -f json; }
# look OSD COMMAND PYTHON [ARGS]: with `ops` the ops that are shown; ends with an error if an assertion does not hold.
look() {
  dump "$1" "$2" >"$T/dump" || return 1
  python3 -I -c '
import json, sys
d = json.load(open(sys.argv[1]))
ops = d["ops"] if "ops" in d else d["Ops"]
args = sys.argv[3:]
def of(name): return [o for o in ops if ":::" + name + ":head" in o["description"]]
def events(o): return [e["event"] for e in o["type_data"]["events"]]
def tags(o): return {t["tag"]: t for t in o["type_data"]["tags"]}
exec(sys.argv[2])' "$T/dump" "${@:3}"
}
shown() { echo "     the dump:"; head -c 3000 "$T/dump"; echo; }

if want usual; then
  put usual
  look "$P" dump_historic_ops '
o, = of("usual")
e = events(o)
assert e[0] == "initiated" and e[-1] == "commit_sent", e
for x in ("reached_pg", "started", "sub_op_sent", "op_commit", "store: durable"): assert e.count(x) == 1, (x, e)
for r in args: assert e.count("sub_op_commit_rec from osd." + r) == 1, e
print(o["description"].split("(")[1].split()[0])' "$R1" "$R2" >"$T/id" || { shown; fail "usual: the primary's record"; }
  for r in "$R1" "$R2"; do
    look "$r" dump_historic_ops '
o, = of("usual")
assert args[0] in o["description"], o["description"]
e = events(o)
assert e[0] == "initiated" and e[-1] == "commit_sent" and "store: durable" in e, e' "$(cat "$T/id")" || { shown; fail "usual: osd.$r's record"; }
  done
  ok "usual: request $(cat "$T/id") with its stages on osd.$P, and on osd.$R1 and osd.$R2"
fi
if want replica; then
  disk "$R2" "write delay=1500"
  put late
  disk "$R2" ""
  look "$P" dump_historic_ops_by_duration '
o = ops[0]
assert of("late") == [o], o["description"]
ev = [e for e in o["type_data"]["events"]]
late = [e for e in ev if e["event"] == "sub_op_commit_rec from osd." + args[0]]
assert len(late) == 1 and late[0]["duration"] >= 1.2, ev
assert events(o).index(late[0]["event"]) > max(events(o).index(x) for x in ("op_commit", "sub_op_commit_rec from osd." + args[1])), ev' "$R2" "$R1" ||
    { shown; fail "replica: osd.$R2 is not named as the late one"; }
  ok "replica: osd.$P names osd.$R2 as the last to answer, more than a second after the others"
fi
if want flight; then
  disk "$R1" "write hold"
  put held & writer=$!
  for i in $(seq 20); do
    look "$P" dump_ops_in_flight '
o, = of("held")
assert "sub_op_sent" in events(o) and "commit_sent" not in events(o), events(o)
assert d["num_ops"] == len(ops)' 2>"$T/why" && break
    ((i < 20)) || { cat "$T/why"; shown; fail "flight: the write that hangs is not shown"; }
    sleep 0.3
  done
  disk "$R1" ""
  wait "$writer" || fail "flight: the write failed"
  writer=
  look "$P" dump_ops_in_flight 'assert not of("held")' || { shown; fail "flight: it is done, and still shown"; }
  look "$P" dump_historic_ops 'assert len(of("held")) == 1' || { shown; fail "flight: it is not in the history once"; }
  ok "flight: a write that hangs is shown until it is done"
fi
if want log; then
  disk "$P" "write delay=30"
  timeout 180 podman exec nvosd-mon python3 -I /tmp/slow-ops-check.py $POOL omap 150 >"$T/omap" 2>&1 & writer=$!
  found=
  while kill -0 "$writer" 2>/dev/null; do
    if look "$P" dump_historic_ops_by_duration '
w = [o for o in ops if "log_wait" in tags(o)]
assert w
assert any("store: waiting, log_wait" in events(o) for o in w)
print(w[0]["duration"], json.dumps(tags(w[0])))' >"$T/found" 2>/dev/null; then found=1; break; fi
    sleep 1
  done
  disk "$P" ""
  podman exec nvosd-mon pkill -f slow-ops-check.py || true
  wait "$writer" 2>/dev/null || true
  writer=
  [[ $found ]] || { tail -n 3 "$T/omap"; shown; fail "log: no write shows that it waited for the log"; }
  ok "log: a write that waited for the log: $(head -c 400 "$T/found")"
fi
if want options; then
  c config set osd osd_op_history_slow_op_threshold 1
  sleep 4
  put quick
  disk "$R2" "write delay=1500"; put slow; disk "$R2" ""
  look "$P" dump_historic_slow_ops 'assert len(of("slow")) == 1 and not of("quick"), [o["description"] for o in ops]
assert d["threshold to keep"] == 1, d' || { shown; fail "options: the slow ops"; }
  c config set osd osd_enable_op_tracker false
  sleep 4
  put unseen
  if dump "$P" dump_historic_ops >"$T/dump" 2>"$T/off"; then shown; fail "options: the tracker is off, and it answers"; fi
  grep -q osd_enable_op_tracker "$T/off" || { cat "$T/off"; fail "options: it does not say why"; }
  c config rm osd osd_enable_op_tracker
  sleep 4
  put again
  look "$P" dump_historic_ops 'assert len(of("again")) == 1 and not of("unseen")' || { shown; fail "options: on again"; }
  ok "options: a threshold set at runtime, the tracker off and on again"
fi
echo "slow-ops-check: passed"
