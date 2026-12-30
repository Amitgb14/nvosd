#!/usr/bin/env bash
# Client capabilities on nvosd OSDs, with real cephx keys: read-only, one
# pool, a namespace, an object prefix, class methods, pool tags, no caps,
# profile rbd and rbd-read-only. What a key allows must work, what it does
# not must fail with EPERM. Then what no Ceph client sends (nvosd-bad-client):
# acks through other objects, a PG's own object, messages cut short, another
# client's id, writes over a clone. Takes about a minute.
#   scripts/caps-check.sh
# Makes and deletes the pools capsa and capsb and the keys client.caps-*.
# On OSDs with two or more cores it also covers ops passed between cores
# (every object of a set that spreads over all PGs).
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
D=${NVOSD_CLUSTER:-build/cluster}
bad=build/nvosd/tools/msgrtest/nvosd-bad-client
[[ -x $bad ]] || { echo "$bad missing: build it first"; exit 1; }
c() { timeout 60 podman exec -i nvosd-mon ceph "$@"; }
clean_up() {
  for p in capsa capsb; do c osd pool rm $p $p --yes-i-really-really-mean-it; done
  for k in ro one ns pre clsr tag none rbd rbdro; do c auth rm client.caps-$k; done
  podman exec nvosd-mon sh -c 'rm -rf /tmp/caps'
  rm -f "$hostkeys"
} >/dev/null 2>&1
hostkeys=$(mktemp)
trap clean_up EXIT
clean_up || true  # from an earlier run

for p in capsa capsb; do c osd pool create $p 16 16 replicated --autoscale-mode=off >/dev/null 2>&1; done
c osd pool application enable capsa rbd >/dev/null 2>&1
key() {  # key NAME OSDCAPS (none: no osd caps); every client may ask the monitors
  local caps=(mon 'profile rbd'); [[ -z $2 ]] || caps+=(osd "$2")
  c auth get-or-create "client.caps-$1" "${caps[@]}"
}
keys=$(key ro 'allow r pool=capsa'
  key one 'allow rwx pool=capsa'
  key ns 'allow rw pool=capsa namespace=n1'
  key pre 'allow rw pool=capsa object_prefix img.'
  key clsr 'allow r class-read pool=capsa'
  key tag 'allow rw tag rbd *=*'
  key none ''
  key rbd 'profile rbd pool=capsa'
  key rbdro 'profile rbd-read-only pool=capsa')
podman exec -i nvosd-mon sh -c 'mkdir -p /tmp/caps; cat >/tmp/caps/keyring' <<<"$keys"

failed=0
timeout 300 podman exec -i nvosd-mon bash -s <<'IN' || failed=1
cd /tmp/caps
bad=0
as() { local k=$1 t=$2; shift 2; timeout 30 "$t" --id "caps-$k" --keyring /tmp/caps/keyring "$@"; }
yes_() { local o; o=$(as "$@" 2>&1) && echo "ok   $*" || { echo "FAIL $* -> refused: $(tail -1 <<<"$o")"; bad=1; }; }
no() {
  local o r=0; o=$(as "$@" 2>&1) || r=$?
  if (( r == 0 )); then echo "FAIL $* -> allowed"; bad=1
  elif [[ $o == *"Operation not permitted"* ]]; then echo "ok   $* -> EPERM"
  else echo "FAIL $* -> $r, not EPERM: $(tail -1 <<<"$o")"; bad=1; fi
}
echo data >in
for p in capsa capsb; do
  rados -p $p put obj in; rados -p $p put img.1 in; rados -p $p -N n1 put obj in
done || { echo "FAIL the admin key cannot write"; exit 1; }
rados -p capsa lock get obj l1 >/dev/null || { echo "FAIL the admin key cannot lock"; exit 1; }

yes_ ro rados -p capsa get obj out
yes_ ro rados -p capsa stat obj
yes_ ro rados -p capsa ls
no ro rados -p capsa put obj in
no ro rados -p capsa rm obj
no ro rados -p capsa setxattr obj k v
no ro rados -p capsa setomapval obj k v
no ro rados -p capsa lock list obj
no ro rados -p capsb get obj out
no ro rados -p capsb ls

yes_ one rados -p capsa put mine in
yes_ one rados -p capsa lock get mine l
yes_ one rados -p capsa rm mine
no one rados -p capsb get obj out
no one rados -p capsb put obj in
no one rados -p capsb rm obj

yes_ ns rados -p capsa -N n1 put obj in
yes_ ns rados -p capsa -N n1 ls
no ns rados -p capsa -N n2 put obj in
no ns rados -p capsa get obj out
no ns rados -p capsa ls --all

yes_ pre rados -p capsa put img.1 in
no pre rados -p capsa get obj out
no pre rados -p capsa ls

yes_ clsr rados -p capsa lock list obj
no clsr rados -p capsa lock get obj l2

yes_ tag rados -p capsa put obj in
no tag rados -p capsb put obj in

no none rados -p capsa get obj out
no none rados -p capsa ls

yes_ rbd rbd create capsa/img --size 64M
yes_ rbd rbd bench --rbd-cache=false --io-type write --io-size 4K --io-total 1M capsa/img
yes_ rbd rbd snap create capsa/img@s
yes_ rbd rbd snap protect capsa/img@s
yes_ rbd rbd clone capsa/img@s capsa/child
yes_ rbd rbd children capsa/img@s
yes_ rbd rbd ls -l capsa
no rbd rados -p capsb get obj out
no rbd rados -p capsb ls
no rbd rbd create capsb/img --size 64M
yes_ rbdro rbd info capsa/img
yes_ rbdro rbd export capsa/child child.img
no rbdro rados -p capsa put obj in
no rbdro rbd snap create capsa/img@s2
no rbdro rbd rm capsa/child
yes_ rbd rbd rm capsa/child
yes_ rbd rbd snap unprotect capsa/img@s
yes_ rbd rbd snap rm capsa/img@s
yes_ rbd rbd rm capsa/img

# Watch and notify.
(sleep 4 | as one rados -p capsa watch obj) >w 2>&1 &
sleep 2
no ro rados -p capsb notify obj hello
yes_ ro rados -p capsa notify obj hello
no ro rados -p capsa watch obj </dev/null
wait
grep -q "NOTIFY cookie" w && echo "ok   the watcher got the notify" || { echo "FAIL no notify"; bad=1; }

# A class method that only says it reads (lock.get_info) removes an object
# whose ephemeral lock has expired: not for a key that may not write.
rados -p capsa put eph in
if python3 - <<'PY'
import atexit, rados, struct, sys, time
def s(b): return struct.pack("<I", len(b)) + b
def enc(b): return struct.pack("<BBI", 1, 1, len(b)) + b
def io(**k):
    c = rados.Rados(conffile="/etc/ceph/ceph.conf", **k); atexit.register(c.shutdown); c.connect(timeout=20)
    x = c.open_ioctx("capsa"); atexit.register(x.close)
    return c, x
admin, a = io()
clsr, r = io(name="client.caps-clsr", conf={"keyring": "/tmp/caps/keyring"})
# name, type 3 (exclusive, ephemeral), cookie, tag, description, 1 s, flags
a.execute("eph", "lock", "lock", enc(s(b"l") + b"\x03" + s(b"") * 3 + struct.pack("<II", 1, 0) + b"\0"))
r.execute("eph", "lock", "get_info", enc(s(b"l")))  # held: it only reads
time.sleep(1.5)
try: r.execute("eph", "lock", "get_info", enc(s(b"l")))
except rados.Error as e: print("     get_info:", e)
a.stat("eph")  # raises if it is gone
PY
then echo "ok   clsr cannot remove an object with a read method"
else echo "FAIL a read method removed an object"; bad=1; fi

# A write, then a method that throws on what it finds, with FAILOK: a success
# means the write was done.
if python3 - <<'PY'
import atexit, rados, struct
c = rados.Rados(conffile="/etc/ceph/ceph.conf"); atexit.register(c.shutdown); c.connect(timeout=20)
io = c.open_ioctx("capsa"); atexit.register(io.close)
with rados.WriteOpCtx() as op:
    io.set_omap(op, ("id_x",), (b"junk",)); io.operate_write_op(op, "trash")
with rados.WriteOpCtx() as op:
    op.write_full(b"new")
    op.execute("rbd", "trash_list", struct.pack("<IQ", 0, 10))
    op.set_flags(2)  # LIBRADOS_OP_FLAG_FAILOK, of the call
    io.operate_write_op(op, "trash")
assert io.read("trash") == b"new", "the write was lost"
PY
then echo "ok   a write beside a failing method is kept"
else echo "FAIL a write beside a failing method"; bad=1; fi

# A delete and a write in one message, on an object with a clone that shares
# nothing with the head: the snapshot must stay, also after the next write.
if python3 - <<'PY'
import atexit, rados
c = rados.Rados(conffile="/etc/ceph/ceph.conf"); atexit.register(c.shutdown); c.connect(timeout=20)
io = c.open_ioctx("capsa"); atexit.register(io.close)
io.write_full("recreated", b"snapped")
snap = io.create_self_managed_snap()
io.set_self_managed_snap_write([snap])
io.write_full("recreated", b"newhead")
def at_snap():
    io.set_read(snap)
    try: return io.read("recreated")
    finally: io.set_read(rados.LIBRADOS_SNAP_HEAD)
assert at_snap() == b"snapped", "setup"
with rados.WriteOpCtx() as op:
    op.remove(); op.write_full(b"again")
    io.operate_write_op(op, "recreated")
got = [at_snap()]
io.write_full("recreated", b"later")
got.append(at_snap())
assert got == [b"snapped"] * 2, f"the snapshot reads {got}"
PY
then echo "ok   a delete and a write in one message keep the snapshot"
else echo "FAIL a delete and a write in one message lose the snapshot"; bad=1; fi

# Objects in every PG, so on every core: one connection, many PGs.
as one rados bench -p capsa 2 write -b 4096 -t 8 --no-cleanup --run-name r >/dev/null 2>&1 ||
  { echo "FAIL bench with the pool's key"; bad=1; }
r=0; o=$(as ro rados bench -p capsa 2 write -b 4096 -t 8 --run-name x 2>&1) || r=$?
(( r != 0 )) && echo "ok   ro bench write refused" || { echo "FAIL ro bench write allowed"; bad=1; }
n=0; for i in $(seq 24); do as ro rados -p capsa put "n$i" in >/dev/null 2>&1 && n=$((n + 1)); done
(( n == 0 )) && [[ -z $(rados -p capsa ls | grep '^n[0-9]') ]] && echo "ok   24 objects refused" ||
  { echo "FAIL $n of 24 objects written"; bad=1; }
[[ $(rados -p capsb get obj -) == data ]] || { echo "FAIL capsb changed"; bad=1; }
exit $bad
IN
printf '%s\n' "$keys" >"$hostkeys"
for t in ack pgmeta cut gid clone resend; do
  timeout 60 "$bad" -c "$D/etc/ceph.conf" -k "$hostkeys" -n client.caps-one --pool capsa --test $t || failed=1
done
timeout 60 "$bad" -c "$D/etc/ceph.conf" -k "$hostkeys" -n client.caps-none --pool capsa --test held || failed=1
(( failed == 0 )) || { echo "Caps check FAILED"; exit 1; }
echo "Caps check passed"
