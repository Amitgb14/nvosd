#!/usr/bin/env bash
# scripts/test-cluster.sh, scripts/m3-check.sh, scripts/m4-check.sh, scripts/full-check.sh waysout, scripts/slow-ops-check.sh,
# bench/write-cost.sh, bench/write-time.sh,
# bench/model-load, bench/key-length and some
# functions of scripts/flags-check.sh and scripts/stray-check.sh against
# stubs of podman, of the ceph and rados commands, of nvosd-osd and of
# nvosd-bench: no cluster, no container, no root.
#   tests/scripts_test.sh [CASE...]     (default: every case)
# Each case runs copies of the scripts in a directory of its own. SCRIPTS=DIR
# takes them from there instead of this tree, WRITE_COST=FILE write-cost.sh,
# MODEL_LOAD=DIR bench/model-load, KEY_LENGTH=DIR bench/key-length.
set -uo pipefail
src=$(cd "$(dirname "$0")/.." && pwd)
SCRIPTS=${SCRIPTS:-$src/scripts} WRITE_COST=${WRITE_COST:-$src/bench/write-cost.sh}
MODEL_LOAD=${MODEL_LOAD:-$src/bench/model-load} KEY_LENGTH=${KEY_LENGTH:-$src/bench/key-length}
top=$(mktemp -d) || exit 1   # (without it the trap would be pkill -9 -f "/")
trap 'for f in "$top"/*/root/build/osd*.pid "$top"/*/st/procs; do [[ -f $f ]] && kill -9 $(<"$f"); done 2>/dev/null; pkill -9 -f "$top/"; rm -rf "$top"' EXIT

# ---- Stubs. Their state is the files in $ST. ----
mkdir "$top/bin"
cat >"$top/bin/sleep" <<'STUB'
#!/bin/bash
exec /usr/bin/sleep 0.005
STUB
cat >"$top/bin/podman" <<'STUB'
#!/bin/bash
# ST/ctr/NAME: a container; it holds its state. ST/etc/NAME: what it has at
# /etc/ceph. ST/cannot_inspect: names podman says nothing about. ST/dies: names that exit at once.
echo "podman $*" >>"$ST/calls"
readlink /proc/self/fd/* | grep -a "[./]lock$" >>"$ST/podman_locks"
cmd=$1; shift
case $cmd in
  run)
    name= detach= entry= etc= mkfs= data=
    while [[ $# -gt 0 ]]; do
      case $1 in
        -d) detach=1 ;;
        --name) name=$2; shift ;;
        -v) [[ $2 =~ ^(.*):/etc/ceph(:z)?$ ]] && etc=${BASH_REMATCH[1]}; [[ $2 =~ ^(.*):/var/lib/ceph/osd/ ]] && data=${BASH_REMATCH[1]}; shift ;;
        --mkfs) mkfs=1 ;;
        --entrypoint) entry=$2; shift ;;
        --create-keyring) echo "key" >"$NVOSD_CLUSTER/etc/$(basename "$2")"; shift ;;
      esac
      shift
    done
    if [[ $entry == fio ]]; then
      [[ -f $ST/fio_fails ]] && { echo "fio: engine rbd not loadable" >&2; exit 1; }
      echo '{"jobs": [{"error": 0, "read": {"io_bytes": 4096, "bw_bytes": 1e9, "runtime": 1000, "clat_ns": {"mean": 1}}}]}'
    fi
    if [[ $entry == rbd && -f $ST/import_hangs ]]; then  # its OSD is gone, and it ignores signals, as process 1 does
      trap '' TERM INT HUP
      [[ $name ]] && { echo "$etc" >"$ST/etc/$name"; echo running >"$ST/ctr/$name"; }
      touch "$ST/importing"
      for _ in $(seq 2000); do [[ $name && ! -f $ST/ctr/$name ]] && break; /usr/bin/sleep 0.02; done
      exit 137
    fi
    if [[ $mkfs ]]; then  # ST/mkfs_fails; ST/mkfs_conf: what each one found in ceph.conf for the OSD
      [[ -f $ST/mkfs_fails ]] && exit 1
      [[ ! $data ]] || { ls "$data" | tr '\n' ' ' >>"$ST/mkfs_dir"; echo >>"$ST/mkfs_dir"; touch "$data/block" "$data/type"; }
      [[ ! $etc ]] || sed -n '/^\[osd/,$p' "$etc/ceph.conf" | tr '\n' ';' >>"$ST/mkfs_conf"; echo >>"$ST/mkfs_conf"
    fi
    [[ $detach ]] || exit 0
    [[ -f $ST/ctr/$name ]] && { echo "name in use" >&2; exit 125; }
    echo "$etc" >"$ST/etc/$name"
    if grep -qx "$name" "$ST/dies" 2>/dev/null; then echo exited >"$ST/ctr/$name"; exit 0; fi
    echo running >"$ST/ctr/$name"
    if [[ $name == *-osd* ]]; then mkdir -p "$ST/pids"; /usr/bin/sleep 300 >/dev/null 2>&1 & echo $! >"$ST/pids/$name"; echo $! >>"$ST/procs"; fi
    [[ $name == *-mgr && ! -f $ST/mgr_never ]] && echo $(($(<"$ST/mgr_epoch") + 1)) >"$ST/mgr_epoch" && echo true >"$ST/mgr_available"
    [[ $name == *-osd* && ! -f $ST/osd_never ]] && date +%s%N >"$ST/up/${name##*-osd}"
    exit 0 ;;
  container)
    [[ $1 == exists ]] && { [[ -f $ST/ctr/$2 ]]; exit; }
    f=$ST/ctr/${*: -1}  # inspect -f FORMAT NAME: running, or its mounts
    [[ -f $f ]] || exit 125
    [[ $3 == *Mounts* ]] && { grep -qx "${*: -1}" "$ST/cannot_inspect" 2>/dev/null && exit 125; cat "$ST/etc/${*: -1}"; exit; }
    [[ $(<"$f") == running ]] && echo true || echo false ;;
  rm) for n in "$@"; do [[ $n == -* ]] || grep -qx "$n" "$ST/cannot_rm" 2>/dev/null || { rm -f "$ST/ctr/$n"; [[ ! -f $ST/pids/$n ]] || { kill -9 "$(<"$ST/pids/$n")"; rm "$ST/pids/$n"; } 2>/dev/null; }; done ;;
  inspect) cat "$ST/pids/${*: -1}" ;;
  stop) [[ ! -f $ST/stop_fails ]] || exit 125; [[ ! -f $ST/pids/${*: -1} ]] || { kill -9 "$(<"$ST/pids/${*: -1}")"; rm "$ST/pids/${*: -1}"; } 2>/dev/null; echo exited >"$ST/ctr/${*: -1}" ;;
  ps)
    [[ -f $ST/ps_fails ]] && exit 125
    for f in "$ST"/ctr/*; do
      [[ -f $f ]] || continue
      s=$(<"$f")
      if [[ " $* " == *" -aq "* ]]; then basename "$f"
      elif [[ " $* " == *" -a "* ]]; then echo "$(basename "$f") $s"
      elif [[ $s == running ]]; then basename "$f"; fi
    done ;;
  unshare) exec "$@" ;;
  image) [[ ! -f $ST/no_image ]]; exit ;;
  logs)  # ST/signal_cleanup: model-load's cluster.sh gets it while it cleans up
    if [[ -f $ST/signal_cleanup ]]; then sig=$(<"$ST/signal_cleanup"); rm "$ST/signal_cleanup"; kill -"$sig" -- -"$(<"$ST/ml.pid")"; /usr/bin/sleep 0.1; fi ;;
  cp) ;;
  exec)
    [[ $1 == -i ]] && shift
    shift  # nvosd-mon
    prog=$1; shift
    case $prog in
      ceph) [[ $1 == --connect-timeout ]] && shift 2; exec "$STUBS/ceph" "$@" ;;
      python3) [[ $1 != /tmp/lat.py ]] || exec "$STUBS/lat-py" "${@:2}"; exec "$STUBS/m4-data" "$@" ;;
      rados) exec "$STUBS/rados" "$@" ;;
    esac ;;
esac
STUB
cat >"$top/bin/ceph" <<'STUB'
#!/bin/bash
# ST/config: "SECTION NAME VALUE" lines. ST/up/ID: an OSD that is up, its up_from.
echo "ceph $*" >>"$ST/calls"
[[ -f $ST/mon_never ]] && exit 1
opt=mon_osd_min_down_reporters
get() { awk -v s="$1" -v n="$opt" '$1 == s && $2 == n {print $3}' "$ST/config"; }
case "$*" in
  "mgr stat -f json") echo "{\"epoch\": $(<"$ST/mgr_epoch"), \"available\": $(<"$ST/mgr_available"), \"active_name\": \"x\"}" ;;
  "auth get-or-create "*)
    [[ -f $ST/auth_fails ]] && exit 13
    [[ -f $ST/auth_empty ]] || printf '[x]\nkey = abc\n' ;;
  "osd new "*) [[ -f $ST/new_fails ]] && exit 1; echo 0 ;;
  "osd dump -f json"*)
    sep=; echo -n '{"osds": ['
    for i in 0 1 2 3; do
      if [[ -f $ST/up/$i ]]; then u="1, \"up_from\": $(<"$ST/up/$i")"; else u='0, "up_from": 7'; fi
      echo -n "$sep{\"osd\": $i, \"up\": $u}"; sep=,
    done
    echo ']}' ;;
  "osd dump") for i in 0 1 2; do [[ -f $ST/up/$i ]] && echo "osd.$i up   in" || echo "osd.$i down in"; done ;;
  "osd crush class ls-osd bluestore") cat "$ST/bs_class" 2>/dev/null ;;
  "osd crush class ls-osd nvosd") printf '0\n1\n2\n' ;;
  "tell osd."*" compact") [[ ! -f $ST/compact_fails ]] || exit 1 ;;
  "tell osd."*" bluefs files list -f json") echo '[{"name": "db/1.sst", "size": 1048576}, {"name": "db/2.sst", "size": 2097152}, {"name": "db.wal/3.log", "size": 999}]' ;;
  "osd metadata "*) [[ ! -f $ST/metadata_fails ]] || exit 1; echo "{\"id\": $3, \"bluestore_bdev_rotational\": \"1\", \"rotational\": \"$(cat "$ST/rotational" 2>/dev/null || echo 0)\"}" ;;
  "pg stat") echo "8 pgs: 8 active+clean; 0 B data" ;;
  "tell 1.0 query -f json")  # ST/mgr_moves: how often it is still on the measured OSD; ST/mkfs_dir: a store was made
    n=$(cat "$ST/mgr_moves" 2>/dev/null || echo 0); ((n == 0)) || { echo $((n - 1)) >"$ST/mgr_moves"; echo "moving" >>"$ST/mkfs_dir"; }
    echo "{\"state\": \"active+clean\", \"acting\": [$((n > 0))]}" ;;
  "pg ls-by-pool "*" -f json") echo '{"pg_stats": []}' ;;
  "config dump -f json")
    [[ -f $ST/config_fails ]] && exit 1
    awk 'BEGIN {printf "["} {printf "%s{\"section\": \"%s\", \"name\": \"%s\", \"value\": \"%s\", \"mask\": \"\"}", (NR > 1 ? "," : ""), $1, $2, $3} END {print "]"}' "$ST/config" ;;
  "config get mon.a $opt")
    [[ -f $ST/config_fails ]] && exit 1
    for s in mon.a mon global; do v=$(get $s); [[ $v ]] && { echo "$v"; exit 0; }; done
    echo 2 ;;
  "config "[sr]*)
    # ST/restore_fails: how often putting the setting back fails.
    n=$(cat "$ST/restore_fails" 2>/dev/null || echo 0)
    if ((n > 0)) && [[ $* != "config set mon $opt 1" ]]; then echo $((n - 1)) >"$ST/restore_fails"; exit 1; fi ;;&
  "config set "*) sed -i "/^$3 $4 /d" "$ST/config"; echo "$3 $4 $5" >>"$ST/config" ;;
  "config rm "*) sed -i "/^$3 $4 /d" "$ST/config" ;;
esac
exit 0
STUB
cat >"$top/bin/m4-data" <<'STUB'
#!/bin/bash
# m4-data.py POOL STATE CMD ...: notes what the setting is during each change.
[[ $4 == mutate ]] && "$STUBS/ceph" config get mon.a mon_osd_min_down_reporters >>"$ST/during"
if [[ $4 == mutate && -f $ST/signal_m4 ]]; then kill -"$(<"$ST/signal_m4")" "$(<"$ST/m4.pid")"; /usr/bin/sleep 0.3; fi
[[ $4 == mutate && -f $ST/mutate_fails ]] && exit 1
exit 0
STUB
# For m4-check.sh, in place of test-cluster.sh. ST/backfill: who logs one.
cat >"$top/bin/fake-cluster" <<'STUB'
#!/bin/bash
cd "$(dirname "$0")/.."
id=$2
case $1 in
  nvosd-stop)
    kill -9 "$(cat "build/osd$id.pid" 2>/dev/null)" 2>/dev/null
    rm -f "$ST/up/$id" "build/osd$id.pid" ;;
  nvosd-start)
    /usr/bin/sleep 300 >/dev/null 2>&1 &
    echo $! >"build/osd$id.pid"; echo $! >>"$ST/procs"
    echo "osd.$id is up in epoch 9" >"build/osd$id.log"
    echo x >>"$ST/starts"; echo "$*" >>"$ST/start_args"
    [[ " $* " == *" --inject-socket-failures "* && ! -f $ST/no_cuts ]] && echo "cut the connection to osd.1 (injected)" >>"build/osd$id.log"
    case $(cat "$ST/backfill" 2>/dev/null) in
      others) for o in "$ST"/up/*; do [[ -f $o ]] && echo "1.0 backfill done" >>"build/osd${o##*/}.log"; done ;;
      self) echo "1.0 backfill done" >>"build/osd$id.log" ;;
      before) (($(wc -l <"$ST/starts") <= 3)) && echo "1.0 backfill done" >>"build/osd$id.log" ;;
    esac
    echo 9 >"$ST/up/$id" ;;
esac
exit 0
STUB
cat >"$top/bin/nvosd-osd" <<'STUB'
#!/usr/bin/python3 -I
import os, signal, sys, time
signal.signal(signal.SIGINT, signal.SIG_DFL); signal.signal(signal.SIGTERM, signal.SIG_DFL)  # it takes them also if whoever started it ignores them
data = sys.argv[sys.argv.index("--osd-data") + 1]
if "--mkfs" in sys.argv:
    sys.exit()
if not os.path.exists(os.environ["ST"] + "/no_open"):
    f = open(data + "/block", "a")
with open(os.environ["ST"] + "/osd_args", "a") as args:
    args.write(" ".join(sys.argv[1:]) + "\n")
print("osd.%s is up in epoch 5" % os.path.basename(data), flush=True)
again = os.environ["ST"] + "/signal_again"  # to write-cost.sh, while it starts them
if os.path.exists(again):
    sig = int(open(again).read())
    os.unlink(again)
    os.killpg(int(open(os.environ["ST"] + "/wc.pid").read()), sig)
while True:
    time.sleep(0.002)  # (uses some CPU time)
STUB
cat >"$top/bin/curl" <<'STUB'
#!/bin/bash
# ST/port_taken: someone else's gateway answers. After ours was started something answers, too, if it runs or not.
echo "curl $*" >>"$ST/curls"
[[ $* == "-s -o /dev/null "* ]] && { [[ -f $ST/port_taken || -f $ST/ctr/nvload-rgw ]]; exit; }
[[ ! -f $ST/curl_fails ]]
STUB
cat >"$top/bin/fuse" <<'STUB'
#!/bin/bash
# ceph-fuse, rbd-fuse: goes on in the background, and mounts nothing.
exec -a "$0" /usr/bin/python3 -I -c 'import os, time
if os.fork() == 0:
    os.setsid(); [os.dup2(os.open("/dev/null", os.O_RDWR), i) for i in range(3)]; time.sleep(60)' "$@"
STUB
cat >"$top/bin/load-python" <<'STUB'
#!/bin/bash
# The Python with the loaders. ST/hang: a load that does not end.
[[ -f $ST/hang ]] && { touch "$ST/hanging"; exec /usr/bin/sleep 60; }
echo "{\"loader\": \"$2\", \"threads\": $3, \"s\": 1, \"GBps\": 1, \"bytes\": 1000000000}"
STUB
# For bluestore-bench.sh, in place of test-cluster.sh: notes each stop and start in ST/again. ST/signal_stop ID: a signal comes
# while that one stops. ST/start_fails "ID WHAT": it does not start, with flushes or plain.
cat >"$top/bin/bb-cluster" <<'STUB'
#!/bin/bash
cd "$(dirname "$0")/.."
cmd=$1 id=${2:-}
case $cmd in
  ceph) shift; exec "$STUBS/ceph" "$@" ;;
  nvosd-stop)
    [[ $(cat "$ST/signal_stop" 2>/dev/null) != "$id" ]] || { rm "$ST/signal_stop"; kill -TERM "$(<"$ST/bb.pid")"; }
    kill -9 "$(<"build/osd$id.pid")"; rm "build/osd$id.pid" ;;
  nvosd-start)
    shift 2; how=plain; [[ " $* " != *" --durability flush "* ]] || how=flush
    echo "osd.$id $*" >>"$ST/again"
    [[ $(cat "$ST/start_fails" 2>/dev/null) != "$id $how" ]] || exit 1
    "$STUBS/nvosd-osd" --osd-data "$PWD/$id" -c ceph.conf "$@" >/dev/null 2>&1 &
    echo $! >"build/osd$id.pid"; echo $! >>"$ST/procs"; /usr/bin/sleep 0.2 ;;
  bluestore-start) echo "osd.$id bluestore ${3:-flush}" >>"$ST/again"; [[ $(cat "$ST/start_fails" 2>/dev/null) != "$id bluestore" ]] ;;
esac
STUB
cat >"$top/bin/lat-py" <<'STUB'
#!/usr/bin/python3 -I
# lat.py POOL SECONDS BS MODE: says that it wrote for SECONDS, and the OSDs with NVOSD_LAT=1 report as they do: some of
# the warm-up, two in the writing (30 us and 3 x 50 us), one of the clean-up. ST/lat_fails; ST/no_report: only the others;
# ST/no_aio: without that line. ST/lat_signal: a signal to the script; ST/lat_group "SIG": to its group, and once more while
# the OSDs start again. ST/lat_kills SECONDS: osd.1 dies during a writing that long.
import datetime, os, signal, sys, time
st, (pool, secs, _, mode) = os.environ["ST"], sys.argv[1:]
open(st + "/lat", "a").write("%s %s\n" % (mode, secs))
if os.path.exists(st + "/lat_signal"):
    os.unlink(st + "/lat_signal"); os.kill(int(open(st + "/wt.pid").read()), signal.SIGTERM); time.sleep(0.2)
if os.path.exists(st + "/lat_group"):
    sig = open(st + "/lat_group").read().strip(); os.unlink(st + "/lat_group")
    open(st + "/signal_again", "w").write(sig); os.killpg(int(open(st + "/wc.pid").read()), int(sig)); time.sleep(0.2)
if os.path.exists(st + "/lat_fails"):
    sys.exit("no pool")
begin = time.time()
end = begin + float(secs)
for i in "012":
    pid = open("build/osd%s.pid" % i).read().strip()
    env = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
    open(st + "/started", "a").write("osd.%s lat=%d\n" % (i, b"NVOSD_LAT=1" in env))
    if b"NVOSD_LAT=1" not in env:
        continue
    with open("build/osd%s.log" % i, "w") as f:  # (no time passes here: the next writing must not find these)
        for at, n, us in (begin + 5, 9, 900), (begin + 10, 100, 30), (begin + 19, 300, 50), (end + 3, 9, 900):
            if os.path.exists(st + "/no_report") and us < 900:
                continue
            stamp = datetime.datetime.fromtimestamp(at).astimezone().strftime("%Y-%m-%dT%H:%M:%S.%f%z")
            line = lambda name, x: "  %s: n=%d avg=%d p50<%d p99<%d p99.9<%d us\n" % (name, n, x, x, x, x)
            f.write("osd.%s timing at %s\nosd.%s write latency (primary):\n" % (i, stamp, i))
            for name, x in (("arrival->submit", 4), ("primary: submit->repops sent", 6), ("submit->last replica", us + 20), ("arrival->reply", us + 30),
                            ("replica: received->queued", 5), ("replica: committed->reply sent", 3), ("replica: received->reply sent", us)):
                f.write(line(name, x))
            if not os.path.exists(st + "/no_aio"):
                f.write("  aio: 12 I/Os in %d io_submit, 7.5 us per call; 0 over 20 us, 0 us each\n" % n)
                f.write("  commit cpu: ops 2.5 record 1 apply 3.25 us; applied->durable 20 us; %d log writes, 15 us each; 0 flushes, 0 us each; data 1 MiB as it came, 0 MiB copied\n" % n)
            f.write("osd.%s read latency:\n" % i + line("arrival->reply", 7777))
if os.path.exists(st + "/lat_kills") and secs == open(st + "/lat_kills").read().strip():
    open("build/osd1.log", "a").write("the reason\n"); os.kill(int(open("build/osd1.pid").read()), signal.SIGKILL); time.sleep(0.05)
print("%s %s bs=4096 ops=1000 iops=100 avg=100.0us p50=90.0us p99=150.0us p99.9=300.0us max=900us from=%.3f to=%.3f" % (pool, mode, begin, end))
STUB
cat >"$top/bin/rados" <<'STUB'
#!/bin/bash
# rados -p POOL ls | rm NAME...: the objects are files in ST/objects.
shift 2; cmd=$1; shift
if [[ $(cat "$ST/signal_at" 2>/dev/null) == "$cmd "* ]]; then  # "CMD SIG": to write-cost.sh
  read -r _ sig <"$ST/signal_at"; rm "$ST/signal_at"
  kill -"$sig" -- -"$(<"$ST/wc.pid")"; /usr/bin/sleep 0.1
fi
case $cmd in
  ls) ls "$ST/objects" ;;
  rm) [[ -f $ST/rm_fails ]] && exit 1; cd "$ST/objects" && rm "$@" ;;
esac
STUB
cat >"$top/bin/nvosd-bench" <<'STUB'
#!/bin/bash
# As "SECS seconds" of writes: 1000 IOPS, 900 with a build named "after". Call N:
# ST/signal "N SIG [again]" sends it to write-cost.sh and what is in its process
# group, ST/kill_osd, ST/short, ST/errors "N": what goes wrong then.
echo "$*" >>"$ST/bench"
n=$(wc -l <"$ST/bench") iops=1000 secs=0
for ((i = 1; i <= $#; ++i)); do
  j=$((i + 1))
  case ${!i} in
    --fill) touch "$ST"/objects/nvb_{0..63} ;;
    --seconds) secs=${!j} ;;
  esac
done
osd=$(tr '\0' ' ' <"/proc/$(<build/osd0.pid)/cmdline")
echo "$osd" >>"$ST/measured"
[[ $osd == */after\ * ]] && iops=900
[[ $iops == 900 && $n -gt 5 && -f $ST/vary ]] && iops=800  # at one depth: from round 2 on
/usr/bin/sleep 0.03
at() { [[ $(cut -d' ' -f1 "$ST/$1" 2>/dev/null) == "$n" ]]; }
if at signal; then
  read -r _ sig again <"$ST/signal"
  [[ $again ]] && echo "$sig" >"$ST/signal_again"
  kill -"$sig" -- -"$(<"$ST/wc.pid")"
  /usr/bin/sleep 0.2
fi
at kill_osd && { kill -9 "$(<build/osd1.pid)"; /usr/bin/sleep 0.05; }
at short && secs=0.1
at errors && { echo "write nvb_1: -5"; exit 1; }
awk -v i=$iops -v s="$secs" 'BEGIN {printf "usual   ops=%d iops=%d avg=1.0us\n", i * s, i}'
STUB
cat >"$top/bin/key-client" <<'STUB'
#!/bin/bash
# The client of bench/key-length. ST/key_fails: "KEYLEN STAGE" that fails. ST/hang: it does not end,
# if it is to do the stage that is in there.
echo "$*" >>"$ST/key_calls"
[[ -f $ST/hang && "$*" == *"$(<"$ST/hang")"* ]] && { touch "$ST/hanging"; exec /usr/bin/sleep 60; }
klen=$5
for s in "${@:10}"; do
  IFS=: read -r what depth _ <<<"$s"
  [[ "$klen $what" != "$(cat "$ST/key_fails" 2>/dev/null)" ]] || { echo "client: $what of entry 1: -5" >&2; exit 1; }
  echo "{\"stage\": \"$what\", \"depth\": $depth, \"ops\": 10, \"secs\": 1, \"iops\": $((100000 / klen)), \"p50\": 1, \"p99\": 2, \"client_cpu\": 1}"
done
STUB
printf '#!/bin/bash\necho "shard 0: objects 5 data 0 of 9 index 1048576"\necho "shard 1: objects 5 data 0 of 9 index 1048576"\n' >"$top/bin/key-store"
chmod +x "$top"/bin/*

# ---- Helpers ----
bad=0 failed=0 cases=()
no() { echo "     FAIL $*"; bad=$((bad + 1)); }
expect() { local want=$1; shift; [[ $rc == "$want" ]] || no "$* (exit $rc, want $want): $(tail -3 "$ST/out")"; }
says() { grep -q -- "$1" "$ST/out" || no "does not say '$1': $(tail -3 "$ST/out")"; }
fresh() {  # a new root, with an empty stub cluster
  export R=$top/$1/root ST=$top/$1/st STUBS=$top/bin
  export NVOSD_CLUSTER=$R/build/cluster
  mkdir -p "$R/build/nvosd/tools/osd" "$ST"/{ctr,etc,up}
  cp -r "$SCRIPTS" "$R/scripts"
  cp "$top/bin/nvosd-osd" "$R/build/nvosd/tools/osd/"
  echo 1 >"$ST/mgr_epoch"; echo false >"$ST/mgr_available"; : >"$ST/config"; : >"$ST/calls"
}
export PATH=$top/bin:$PATH
unset RT IMAGE NVOSD_OSD NVOSD_BLUESTORE_BENCH MON_PORT M4_OSDS THRASH SEED M4_CUT WARM SECS DEPTHS OBJECTS POOL BENCH
tc() { timeout 60 "$R/scripts/test-cluster.sh" "$@" >"$ST/out" 2>&1; rc=$?; }
m4() {
  { (echo "$BASHPID" >"$ST/m4.pid"; exec "$R/scripts/m4-check.sh" "$@") >"$ST/out" 2>&1; } 2>/dev/null  # ("Terminated")
  rc=$?
}
use_fake_cluster() { cp "$top/bin/fake-cluster" "$R/scripts/test-cluster.sh"; }
KEYRING() { echo "$NVOSD_CLUSTER/mgr/ceph-x/keyring"; }
reporters() { grep -E '^(mon|global|mon\.a) ' "$ST/config" | sort | tr '\n' ';'; }

# ---- up ----
t_up() {
  tc up; expect 0 "up"
  [[ -s $(KEYRING) ]] || no "no key for the manager"
  tc up; expect 0 "up of a running cluster"
  [[ $(grep -c "run -d" "$ST/calls") == 2 ]] || no "started them again"
  tc down; expect 0 "down"
  tc up; expect 0 "up after down"
}
t_up_mgr_never_available() {
  touch "$ST/mgr_never"
  tc up; expect 1 "up without a manager"; says manager
}
t_up_mgr_exits() {
  echo nvosd-mgr >"$ST/dies"
  tc up; expect 1 "up with a manager that exits"; says manager
}
# The monitor remembers the last manager: "available" says nothing yet.
t_up_mgr_available_is_old() {
  tc up; expect 0 "up"; tc down
  touch "$ST/mgr_never"
  tc up; expect 1 "up, the map still has the old manager"; says manager
}
t_up_mon_never_answers() {
  touch "$ST/mon_never"
  tc up; expect 1 "up without a monitor"; says monitor
  [[ ! -e $(KEYRING) ]] || no "left a keyring"
}
t_up_key_fails_then_works() {
  local how
  for how in auth_fails auth_empty; do
    touch "$ST/$how"
    tc up; expect 1 "up without the manager's key ($how)"
    [[ -z $(ls "$NVOSD_CLUSTER/mgr/ceph-x" 2>/dev/null) ]] || no "$how left $(ls "$NVOSD_CLUSTER/mgr/ceph-x")"
    tc up; expect 1 "a second up ($how)"
    [[ ! -e $ST/ctr/nvosd-mgr ]] || no "started a manager without a key"
    rm "$ST/$how"
  done
  tc up; expect 0 "up once the key can be made"
  [[ -s $(KEYRING) ]] || no "no key for the manager"
}
# As an older version of the script left it.
t_up_replaces_an_empty_keyring() {
  mkdir -p "$NVOSD_CLUSTER/mgr/ceph-x"; : >"$(KEYRING)"
  tc up; expect 0 "up"
  [[ -s $(KEYRING) ]] || no "used the empty keyring"
}

# ---- bluestore-create, bluestore-start ----
t_bluestore_start() {
  tc bluestore-create 1; expect 0 "create"
  tc bluestore-start 0; expect 0 "start"
}
t_bluestore_ssd_settings() {  # as on the drive that the file is on, and not those for a hard disk (#204)
  tc bluestore-create 1; expect 0 "create"; tc bluestore-start 0; expect 0 "start"
  [[ $(grep -c "entrypoint ceph-osd .*--bluestore-debug-enforce-settings=ssd" "$ST/calls") == 2 ]] || no "not at both, mkfs and start: $(grep "ceph-osd" "$ST/calls")"
  echo 1 >"$ST/rotational"; tc bluestore-stop 0; tc bluestore-start 0; expect 1 "an OSD with the settings for a hard disk"; says "settings for an SSD"
  echo 0 >"$ST/rotational"; touch "$ST/metadata_fails"; tc bluestore-stop 0; tc bluestore-start 0; expect 1 "no answer about its settings"; says "metadata cannot be read"
  ! grep -q "settings for an SSD" "$ST/out" || no "it says that the settings are wrong, and does not know"
  grep -q "^bluestore_debug_enforce_settings = ssd$" "$R/scripts/nvstore-cluster.sh" || no "nvstore-cluster.sh has no such setting"
}
bb() { NVOSD_BLUESTORE_BENCH=${FREEZE-may-freeze} timeout 60 "$R/scripts/bluestore-bench.sh" "$@" >"$ST/out" 2>&1; rc=$?; }
t_bluestore_bench_needs_leave() {  # the machine froze while it ran: by default it does nothing, whatever else is asked
  local v; tc up; echo 3 >"$ST/bs_class"; : >"$ST/calls"
  for v in "" yes 1 "may-freeze "; do FREEZE=$v bb; expect 3 "NVOSD_BLUESTORE_BENCH='$v'"; says "froze twice"; says "NVOSD_BLUESTORE_BENCH=may-freeze"; done
  for v in plain flush all; do FREEZE= bb $v; expect 3 "$v"; done
  (unset NVOSD_BLUESTORE_BENCH; exec "$R/scripts/bluestore-bench.sh") >"$ST/out" 2>&1; rc=$?; expect 3 "not set at all"
  [[ ! -s $ST/calls ]] || no "it asked the cluster: $(head -3 "$ST/calls")"
  FREEZE= bb --help; expect 2 "the help"; says "froze twice"
}
t_bluestore_bench_refuses() {  # wrong options, no cluster with both stores, and BlueStore with the settings for a hard disk
  export TMPDIR=$ST/tmp; mkdir "$TMPDIR"
  local v; for v in --help x "plain flush"; do bb "$v"; expect 2 "$v"; done; bb plain flush; expect 2 "two"
  for v in 0 -1 x 1.5; do for k in TURNS SECS SIZE; do (export $k=$v; bb; expect 2 "$k=$v"; says "$k is"; exit $bad) || bad=1; done; done
  bb; expect 1 "no BlueStore OSD"; says "no bluestore OSDs"
  tc up; echo 0 >"$ST/bs_class"; echo 1 >"$ST/rotational"; : >"$ST/calls"
  bb; expect 1 "with a hard disk's settings"; says "settings for a hard disk"; ! grep -q "pool create" "$ST/calls" || no "it made a pool"
  touch "$ST/metadata_fails"; bb; expect 1 "no answer about the settings"; says "cannot read the metadata of osd.0"; ! grep -q "hard disk" "$ST/out" || no "it says hard disk, and does not know"
  [[ -z $(ls "$TMPDIR") ]] || no "it left $(ls "$TMPDIR")"
}
# Three nvosd OSDs, each with CPUs of its own, and one of BlueStore. Only stand-ins: bb-cluster above.
bb_cluster() {
  local i; tc up; cp "$top/bin/bb-cluster" "$R/scripts/test-cluster.sh"; echo 3 >"$ST/bs_class"; touch "$ST/no_open"
  for i in 0 1 2; do "$R/scripts/test-cluster.sh" nvosd-start $i --cpus $((2 * i + 2)),$((2 * i + 3)) --cache-mb "7$i"; done; rm "$ST/again"
}
bb_flush() {  # (it runs as a process of its own, so that the signal finds it)
  (exec timeout --foreground 60 env --default-signal=INT,TERM,HUP TURNS=1 NVOSD_BLUESTORE_BENCH=may-freeze bash -c 'echo $$ >"$ST/bb.pid"; exec "$R/scripts/bluestore-bench.sh" flush') >"$ST/out" 2>&1; rc=$?
}
bb_ends() {  # how each was started last: with its own options, without flushes
  local i; for i in 0 1 2; do [[ $(grep "^osd.$i " "$ST/again" | tail -1) == "osd.$i --cpus $((2 * i + 2)),$((2 * i + 3)) --cache-mb 7$i" ]] || no "$1: osd.$i ends as: $(grep "^osd.$i " "$ST/again" | tail -1)"; done
  [[ $(grep "^osd.3 " "$ST/again" | tail -1) == "osd.3 bluestore nosync" ]] || no "$1: BlueStore ends as: $(grep "^osd.3 " "$ST/again" | tail -1)"
}
t_bluestore_bench_starts_them_as_they_were() {
  bb_cluster; bb_flush; says "with flushes"; bb_ends "to the end"
  [[ $(grep -c -- "--durability flush$" "$ST/again") == 3 ]] || no "with flushes: $(cat "$ST/again")"
  [[ $(grep -oE "^osd.[0-9]" "$ST/again" | tr '\n' ' ') == "osd.0 osd.1 osd.2 osd.3 osd.0 osd.1 osd.2 osd.3 " ]] || no "the order: $(cat "$ST/again")"
  ! grep -q "did not all start" "$ST/out" || no "it says that some did not start"
}
t_bluestore_bench_signal_in_a_stop() {  # that OSD has no pid file and no command line any more
  local i; for i in 0 1 2; do rm -f "$ST/again"; bb_cluster; echo $i >"$ST/signal_stop"; bb_flush; expect 130 "a signal while osd.$i stops"
    [[ ! -f $ST/signal_stop ]] || no "no signal came"; bb_ends "a signal while osd.$i stops"; done
}
t_bluestore_bench_a_start_fails() {
  bb_cluster; echo "1 flush" >"$ST/start_fails"; bb_flush; expect 1 "osd.1 does not start with flushes"; says "did not all start with flushes: osd.1$"; bb_ends "osd.1 did not start with flushes"
  # Nor without: it is named, and the others are not left as they are.
  rm "$ST/again"; bb_cluster; echo "1 plain" >"$ST/start_fails"; bb_flush; says "again without flushes: osd.1\. Do not measure"; bb_ends "osd.1 does not start again"
  rm "$ST/again" "$ST/start_fails"; bb_cluster; echo "3 bluestore" >"$ST/start_fails"; touch "$ST/stop_fails"; echo 2 >"$ST/signal_stop"; bb_flush
  expect 130 "BlueStore's container is gone"; says "again without flushes: osd.3\."; bb_ends "BlueStore's container is gone"
}
t_bluestore_bench_no_options() {  # one whose options cannot be read: nothing is stopped, no pool is made
  bb_cluster; rm "$R/build/osd1.pid"; : >"$ST/calls"; bb_flush; expect 1 "no pid file of osd.1"; says "options of osd.1"
  echo 1 >"$R/build/osd1.pid"; bb_flush; expect 1 "the pid of something else"; says "options of osd.1"; echo 99999999 >"$R/build/osd1.pid"; bb_flush; expect 1 "a pid that is gone"; says "options of osd.1"
  [[ ! -e $ST/again ]] || no "it stopped some: $(cat "$ST/again")"; ! grep -q "pool create" "$ST/calls" || no "it made a pool"
}
# The head of this script, where /tmp is full. (Its trap kills by the name of that directory: here pkill, kill and rm only note it.)
t_scripts_test_without_tmp() {
  (pkill() { echo "pkill $*" >>"$ST/killed"; }; kill() { echo "kill $*" >>"$ST/killed"; }; rm() { echo "rm $*" >>"$ST/killed"; }; export -f pkill kill rm
   TMPDIR=$ST/none bash -c "$(sed -n '1,/^trap /p' "$src/tests/scripts_test.sh")" "$src/tests/scripts_test.sh") >"$ST/out" 2>&1; rc=$?
  expect 1 "no directory for it"; [[ ! -e $ST/killed ]] || no "it would do: $(cat "$ST/killed")"
}
t_bluestore_bench_signal_in_the_cleanup() {  # it fails (the stub's fio writes nothing), and a signal comes just as it cleans up
  tc up; echo 0 >"$ST/bs_class"; sed -i 's/^clean_up() { /&touch "$ST\/ending"; for ((k = 0; k < 300000; k++)); do :; done; /' "$R/scripts/bluestore-bench.sh"
  (echo "$BASHPID" >"$ST/bb.pid"; exec timeout --foreground 60 env --default-signal=INT,TERM,HUP bash -c 'echo $$ >"$ST/bb.pid"; NVOSD_BLUESTORE_BENCH=may-freeze exec "$R/scripts/bluestore-bench.sh" plain') >"$ST/out" 2>&1 &
  soon test -e "$ST/ending"; kill -TERM "$(<"$ST/bb.pid")"; wait $!
  says "the image in"; [[ $(grep -o "osd pool create bsbench-[^ ]*" "$ST/calls" | sort -u | wc -l) == 4 ]] || no "it made no pools"
  [[ $(grep -o "osd pool rm bsbench-[^ ]*" "$ST/calls" | sort -u | wc -l) == 4 ]] || no "it left pools: $(grep "pool rm" "$ST/calls")"
}
t_bluestore_start_never_up() {
  touch "$ST/osd_never"
  tc bluestore-start 0; expect 1 "an OSD that never comes up"; says "osd.0"
}
t_bluestore_start_exits() {
  echo nvosd-osd0 >"$ST/dies"
  tc bluestore-start 0; expect 1 "an OSD that exits"; says "osd.0"
}
# Killed and started again: the map has it up from before.
t_bluestore_start_up_is_old() {
  tc bluestore-start 0; expect 0 "start"
  touch "$ST/osd_never"
  tc bluestore-start 0; expect 1 "an OSD only up from its last life"; says "osd.0"
  rm "$ST/osd_never"
  tc bluestore-start 0; expect 0 "start again"
}
t_bluestore_start_mon_never_answers() {
  touch "$ST/mon_never"
  tc bluestore-start 0; expect 1 "no monitor"
}
t_bluestore_create_without_an_id() {
  touch "$ST/new_fails"
  tc bluestore-create 1; expect 1 "no id"
  ! grep -q -- --mkfs "$ST/calls" || no "made a store without an id"
}

# ---- purge ----
stores() { local i; for i; do mkdir -p "$NVOSD_CLUSTER/osd/$i"; echo data >"$NVOSD_CLUSTER/osd/$i/fsid"; done; }
kept() {
  [[ -s $NVOSD_CLUSTER/osd/0/fsid ]] || no "$1: deleted the store"
  [[ -f $ST/ctr/nvosd-mon ]] || no "$1: removed the monitor, which the OSDs need to stop"
}
t_purge() {
  tc up; stores 0
  tc purge; expect 0 "purge"
  [[ ! -e $NVOSD_CLUSTER ]] || no "left the data"
  [[ -z $(ls "$ST/ctr") ]] || no "left $(ls "$ST/ctr")"
  tc purge; expect 0 "purge of nothing"
}
t_purge_with_nvosd_running() {
  tc up; stores 0 1
  tc nvosd-start 0; expect 0 "start osd.0"; tc nvosd-start 1; expect 0 "start osd.1"
  tc purge; expect 1 "purge with two OSDs"; says "osd.0"; says "osd.1"; kept "two OSDs"
  tc nvosd-stop 1
  mv "$R/build/osd0.pid" "$ST/procs"  # a lost pid file
  tc purge; expect 1 "purge without the pid file"; says "$(<"$ST/procs")"; kept "no pid file"
  mv "$ST/procs" "$R/build/osd0.pid"
  tc nvosd-stop 0
  tc purge; expect 0 "purge once they are stopped"
  [[ ! -e $NVOSD_CLUSTER ]] || no "left the data"
}
t_purge_with_an_osd_still_starting() {  # its store is not open yet
  tc up; stores 0; touch "$ST/no_open"
  tc nvosd-start 0; expect 0 "start"
  tc purge; expect 1 "purge"; kept "starting"
}
t_purge_through_a_symlink() {
  tc up; stores 0; tc nvosd-start 0; expect 0 "start"
  ln -s "$NVOSD_CLUSTER" "$ST/link"
  NVOSD_CLUSTER=$ST/link tc purge; expect 1 "purge of a link to it"; kept "a link"
  NVOSD_CLUSTER=$NVOSD_CLUSTER/ tc purge; expect 1 "purge with a / at the end"; kept "a /"
}
# The store is on another disk: the OSD's directory, or only its block file,
# is a link.
t_purge_with_a_store_elsewhere() {
  tc up; stores 0 1; mkdir "$ST/disk"
  mv "$NVOSD_CLUSTER/osd/1" "$ST/disk/one"; ln -s "$ST/disk/one" "$NVOSD_CLUSTER/osd/1"
  tc nvosd-start 1; expect 0 "start"
  tc purge; expect 1 "purge, the OSD's directory is a link"; says "osd.1: pid"; kept "a linked OSD"
  tc nvosd-stop 1
  : >"$ST/disk/block"; ln -s "$ST/disk/block" "$NVOSD_CLUSTER/osd/0/block"
  /usr/bin/sleep 300 <"$ST/disk/block" & echo $! >"$ST/procs"  # as nvosd-store
  tc purge; expect 1 "purge, the block file is a link"; says "osd.0: pid"; kept "a linked block file"
  kill "$(<"$ST/procs")"; wait "$(<"$ST/procs")" 2>/dev/null; rm "$ST/procs"
  mkdir "$ST/disk/one-more"; echo x >"$ST/disk/one-more/f"
  /usr/bin/sleep 300 <"$ST/disk/one-more/f" & echo $! >"$ST/procs"  # not the OSD's
  tc purge; expect 0 "purge once they are stopped"; says "$ST/disk/one"
  [[ -s $ST/disk/one/fsid ]] || no "deleted behind a link"
  kill "$(<"$ST/procs")"; wait "$(<"$ST/procs")" 2>/dev/null; rm "$ST/procs"
}
# The containers' names are the same for every cluster: those of one whose
# data is elsewhere stay, running or not, and so does its map.
theirs_stay() {
  local n
  for n in nvosd-mon nvosd-mgr nvosd-osd0; do
    [[ $(cat "$ST/ctr/$n" 2>&1) == "$2" ]] || no "$1: their $n is $(cat "$ST/ctr/$n" 2>&1), was $2"
  done
}
t_another_clusters_containers_stay() {
  local mine=$NVOSD_CLUSTER state n
  export NVOSD_CLUSTER=$ST/other; mkdir "$ST/other"
  tc up; expect 0 "their up"; tc bluestore-start 0; expect 0 "their OSD"
  NVOSD_CLUSTER=$mine
  for state in running exited; do
    for n in nvosd-mon nvosd-mgr nvosd-osd0; do echo $state >"$ST/ctr/$n"; done
    tc up; expect 1 "up, theirs $state"; says "$ST/other"; theirs_stay up $state
    [[ ! -e $mine/etc/ceph.conf ]] || no "up made a cluster all the same"
    tc bluestore-start 0; expect 1 "bluestore-start, theirs $state"; theirs_stay bluestore-start $state
    tc bluestore-stop 0; expect 1 "bluestore-stop, theirs $state"; theirs_stay bluestore-stop $state
    tc down; expect 0 "down, theirs $state"; says "$ST/other"; theirs_stay down $state
    stores 0
    tc purge; expect 0 "purge, theirs $state"; says "$ST/other"; theirs_stay purge $state
    [[ ! -e $mine && -s $ST/other/etc/ceph.conf ]] || no "purge removed the wrong data"
  done
  # Only the manager is theirs.
  rm "$ST/ctr/nvosd-mon"
  tc up; expect 1 "up, their manager"; [[ -f $ST/ctr/nvosd-mgr ]] || no "up removed their manager"
  NVOSD_CLUSTER=$ST/other tc down; expect 0 "their down"
  [[ -z $(ls "$ST/ctr") ]] || no "their own down left $(ls "$ST/ctr")"
  tc up; expect 0 "up once theirs are gone"
}
t_containers_of_a_linked_cluster_are_ours() {
  tc up; expect 0 "up"
  ln -s "$NVOSD_CLUSTER" "$ST/link"
  NVOSD_CLUSTER=$ST/link tc up; expect 0 "up through a link"
  NVOSD_CLUSTER=$ST/link tc down; expect 0 "down through a link"
  [[ -z $(ls "$ST/ctr") ]] || no "left $(ls "$ST/ctr")"
}
t_whose_containers_cannot_be_told() {
  tc up; stores 0; echo nvosd-mon >"$ST/cannot_inspect"
  local c
  for c in up down purge; do tc $c; expect 1 "$c, podman inspect fails"; kept "$c"; done
}
t_purge_with_a_stale_pid_file() {  # its pid is now someone else's
  tc up; stores 0; echo $$ >"$ST/pid"; cp "$ST/pid" "$R/build/osd0.pid"
  tc purge; expect 0 "purge"
  rm "$R/build/osd0.pid"
}
t_purge_with_another_clusters_osd() {
  tc up; stores 0
  mkdir -p "$ST/other/osd/0"
  NVOSD_CLUSTER=$ST/other tc nvosd-start 0; expect 0 "start"
  tc purge; expect 0 "purge"
  [[ -e $ST/other/osd/0/block ]] || no "deleted the other cluster"
}
t_purge_with_bluestore() {
  tc up; stores 0; tc bluestore-start 0; expect 0 "start"
  tc purge; expect 1 "purge with a BlueStore OSD"; says "nvosd-osd0"; kept bluestore
  echo paused >"$ST/ctr/nvosd-osd0"
  tc purge; expect 1 "purge with a paused one"; kept paused
  tc bluestore-stop 0
  echo "$NVOSD_CLUSTER/etc" >"$ST/etc/nvosd-osd5"; echo exited >"$ST/ctr/nvosd-osd5"  # stopped: in nobody's way, and it stays
  tc purge; expect 0 "purge once it is stopped"
  [[ -f $ST/ctr/nvosd-osd5 ]] || no "removed a stopped container"
}
t_purge_cannot_tell() {
  tc up; stores 0; touch "$ST/ps_fails"
  tc purge; expect 1 "purge, podman does not answer"; kept "podman fails"
}
t_purge_cannot_stop_the_monitor() {
  tc up; stores 0; echo nvosd-mon >"$ST/cannot_rm"
  tc purge; expect 1 "purge, the monitor stays"; kept "monitor stays"
}

# ---- m4-check.sh ----
t_backfill_seen() {
  use_fake_cluster
  local who
  for who in others self; do
    echo $who >"$ST/backfill"
    m4 backfill; expect 0 "backfill logged by $who"; says "backfill of osd.2"; says "M4 check passed"
  done
}
t_backfill_not_seen() {
  use_fake_cluster
  m4 backfill; expect 1 "no backfill at all"; says "no backfill ran for osd.0"
  echo "1.0 backfill done" >"$R/build/osd7.log"
  m4 backfill; expect 1 "only an OSD that is not under test"; says "no backfill ran for osd.0"
  rm -f "$ST/starts"; echo before >"$ST/backfill"
  m4 backfill; expect 1 "only before the round"; says "no backfill ran for osd.0"
}
one_all_along() { [[ $(sort -u "$ST/during") == 1 ]] || no "$1: mon_osd_min_down_reporters was $(sort -u "$ST/during" | xargs) in the thrash"; }
t_thrash_reporters() {
  use_fake_cluster; export THRASH=2
  local before
  for before in "" "mon X 3;" "global X 2;" "global X 4;mon X 3;" "mon other 5;" "mon X 1;" "global X 1;" "mon X 0;"; do
    before=${before//X/mon_osd_min_down_reporters}
    tr ';' '\n' <<<"$before" | sed '/^$/d' >"$ST/config"; : >"$ST/calls"; rm -f "$ST/during"
    m4 thrash; expect 0 "thrash ('$before')"
    [[ $(reporters) == "$before" ]] || no "setting was '$before', is '$(reporters)'"
    case $before in
      *" 1;" | *" 0;") ! grep -Eq "ceph config (set|rm)" "$ST/calls" || no "touched '$before'" ;;
      *) one_all_along "'$before'" ;;
    esac
  done
}
t_thrash_reporters_after_a_failure() {
  use_fake_cluster; export THRASH=1
  echo "mon mon_osd_min_down_reporters 3" >"$ST/config"
  touch "$ST/mutate_fails"
  m4 thrash; expect 1 "thrash that fails"; one_all_along failure
  [[ $(reporters) == "mon mon_osd_min_down_reporters 3;" ]] || no "left '$(reporters)'"
  rm "$ST/mutate_fails"
  local s
  for s in TERM HUP; do
    echo $s >"$ST/signal_m4"
    m4 thrash; [[ $rc != 0 ]] || no "passed in spite of SIG$s"
    [[ $(reporters) == "mon mon_osd_min_down_reporters 3;" ]] || no "SIG$s left '$(reporters)'"
  done
}
# It cannot be put back: the check fails, and tries once more as it ends.
t_thrash_reporters_not_put_back() {
  use_fake_cluster; export THRASH=1
  local before
  for before in "" "mon mon_osd_min_down_reporters 3"; do
    echo "$before" | sed '/^$/d' >"$ST/config"
    echo 1 >"$ST/restore_fails"
    m4 thrash; expect 1 "thrash, putting '$before' back fails once"; says "FAIL.*mon_osd_min_down_reporters"
    ! grep -q "M4 check passed\|^ok   thrash" "$ST/out" || no "says it passed"
    [[ $(reporters) == "${before:+$before;}" ]] || no "did not try again: '$(reporters)'"
    echo 99 >"$ST/restore_fails"
    m4 thrash; expect 1 "thrash, putting '$before' back never works"; says "FAIL.*mon_osd_min_down_reporters"
    rm "$ST/restore_fails"
  done
}
# Set for the monitor by name, it wins over ours: say so, do not stall.
t_thrash_reporters_overridden() {
  use_fake_cluster; export THRASH=1
  echo "mon.a mon_osd_min_down_reporters 2" >"$ST/config"
  m4 thrash; expect 1 "thrash"; says mon_osd_min_down_reporters
  [[ $(reporters) == "mon.a mon_osd_min_down_reporters 2;" ]] || no "left '$(reporters)'"
  : >"$ST/config"; touch "$ST/config_fails"
  m4 thrash; expect 1 "thrash, the setting cannot be read"
  [[ -z $(reporters) ]] || no "changed what it could not read"
}
t_cut_connections() {
  local v
  use_fake_cluster
  m4 none; expect 0 "m4-check"
  ! grep -q -- --inject "$ST/start_args" || no "cuts connections by default"
  M4_CUT=0 m4 none; expect 0 "M4_CUT=0"
  ! grep -q -- --inject "$ST/start_args" || no "cuts connections with M4_CUT=0"
  : >"$ST/start_args"
  M4_CUT=100 m4 none; expect 0 "M4_CUT=100"; says "were cut (3 times)"
  [[ $(grep -c -- "--inject-socket-failures 100" "$ST/start_args") == 3 ]] || no "not for each OSD"
  ! tail -3 "$ST/start_args" | grep -q -- --inject || no "still cut after the check"
  touch "$ST/no_cuts"
  M4_CUT=100 m4 none; expect 1 "no cuts"; says "no connection was cut"
  for v in -1 x 1.5; do M4_CUT=$v m4 none; expect 1 "M4_CUT=$v"; says "must be a number"; done
}
t_other_checks_leave_reporters() {
  use_fake_cluster
  m4 recovery; expect 0 recovery
  ! grep -Eq "ceph config (set|rm)" "$ST/calls" || no "touched the configuration"
}

# ---- no-crash.sh ----
nc_setup() {  # a check script that does what $ST/does says; it hangs after "started", and cleans up slowly
  mkdir -p "$R/build"; cat >"$R/scripts/some-check.sh" <<'CHECK'
#!/usr/bin/env bash
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" "${EXPECTED:-}" "$0" "$@"
trap 'echo begun >>"$ST/cleaned"; /usr/bin/sleep 0.3; echo done >>"$ST/cleaned"' EXIT
trap 'exit 7' INT TERM HUP
cd "$(dirname "$0")/.."
. "$ST/does"
CHECK
  chmod +x "$R/scripts/some-check.sh"
}
nc() { echo "$1" >"$ST/does"; timeout 60 "$R/scripts/some-check.sh" >"$ST/out" 2>&1; rc=$?; }
t_no_crash() {
  nc_setup; tc up; stores 1
  nc 'exit 0'; expect 0 "nothing happened"
  nc 'exit 3'; expect 3 "the check's own status"
  nc 'echo "*** Caught signal" >>build/osd1.log'; expect 1 "a crash"; says "FAIL an OSD crashed"; says "osd1: "
  nc 'exit 0'; expect 0 "an old crash"
  nc 'echo "osd2: FAILED ceph_assert" >>build/osd-crashes.log'; expect 1 "a crash before a new start"; says "osd2: "
  # As an OSD that aborts writes it: the message, the signal handler's line, and both again with the last events.
  # shellcheck disable=SC2016
  local a='aborts() { local i; for i in 1 2; do echo "osd.cc: 9: ceph_abort_msg(\"$2\")"; echo "-1 *** Caught signal (Aborted) **"; done >>"build/$1.log"; }; '
  EXPECTED='of the test' nc "$a aborts osd1 'of the test'"; expect 0 "one that is meant"
  EXPECTED='of the test' nc "$a aborts osd1 'of the test'; scripts/test-cluster.sh nvosd-start 1 >/dev/null; scripts/test-cluster.sh nvosd-stop 1 >/dev/null"
  expect 0 "one that is meant, before a new start"
  EXPECTED='of the test' nc "$a aborts osd1 another"; expect 1 "another than is meant"; says "osd1: .*another"
  EXPECTED='of the test' nc "$a aborts osd1 'of the test'; aborts osd2 another"; expect 1 "another of another OSD"; says "osd2: "
  ! grep -q "osd1: " "$ST/out" || no "it names the OSD whose abort is meant"
  EXPECTED='of the test' nc "$a aborts osd1 'of the test'; echo '*** Caught signal (Segmentation fault) **' >>build/osd1.log"
  expect 1 "another signal after one that is meant"
  EXPECTED='of the test' nc "$a aborts osd1 'of the test'; scripts/test-cluster.sh nvosd-start 1 >/dev/null; echo '*** Caught signal (Aborted) **' >>build/osd1.log; scripts/test-cluster.sh nvosd-stop 1 >/dev/null"
  expect 1 "an abort without a message, a start after one that is meant"
  nc 'true & wait $!; echo $! >build/osd0.pid'; expect 1 "an OSD that is gone"; says "not running any more: osd0"
}
t_no_crash_put_away() {  # a log that the check takes away: its crashes still count, but for one that this step wants
  nc_setup
  local a='aborts() { local i; for i in 1 2; do echo "osd.cc: 9: ceph_abort_msg(\"$2\")"; echo "*** Caught signal (Aborted) **"; done >>"build/$1.log"; }; away() { scripts/no-crash.sh --put-away "$@" || exit 9; }; '
  nc "$a aborts osd1 full; away 1 full; [[ ! -e build/osd1.log ]]"; expect 0 "meant in this step"
  nc "$a aborts osd1 full; away 1"; expect 1 "not said to be meant"; says "osd1: .*full"
  nc "$a aborts osd1 full; away 1 other"; expect 1 "another is meant"
  nc "$a aborts osd1 full; aborts osd2 full; away 1 full"; expect 1 "the same of another OSD"; says "osd2: "
  ! grep -q "osd1: " "$ST/out" || no "it names the OSD whose abort is meant"
  nc "$a aborts osd1 full; away 1 full; aborts osd1 full"; expect 1 "the same again later"
  nc "$a aborts osd1 full; echo '*** Caught signal (Segmentation fault) **' >>build/osd1.log; away 1 full"; expect 1 "another crash in the same log"
  nc "$a away 1 full; : >build/osd1.log; away 1; away 1"; expect 0 "no log, an empty one"
  EXPECTED=full nc "$a aborts osd1 full; away 1"; expect 0 "meant in the whole check"
}
t_no_crash_expected() {  # what the checks expect, as they say it: an assert in Ceph's sources is never meant
  nc_setup
  local f e s n=0
  for f in "$SCRIPTS"/*-check.sh; do
    e=$(sed -n "s/^\[\[ .*NO_CRASH.*no-crash.sh\" '\([^']*\)' .*/\1/p" "$f"); [[ $e ]] || continue
    n=$((n + 1))
    EXPECTED=$e nc "echo 'ceph_abort_msg(\"$e\")' >>build/osd1.log; echo '*** Caught signal (Aborted) **' >>build/osd1.log"; expect 0 "$(basename "$f"): the abort it wants"
    for s in PGLog.cc PGLog.h PeeringState.cc; do
      EXPECTED=$e nc "echo '/ceph/src/osd/$s: 100: FAILED ceph_assert(x)' >>build/osd2.log; echo '*** Caught signal (Aborted) **' >>build/osd2.log"
      expect 1 "$(basename "$f"): an assert in $s"
    done
  done
  ((n == 2)) || no "$n checks expect an abort, not 2: hung-check.sh and pg-log-check.sh"
}
t_no_logs_taken_away() {  # by a check itself: a crash in them would not count
  ! grep -nE '(rm|mv) [^#]*build/osd[^ ]*\.log' "$SCRIPTS"/*-check.sh || no "use no-crash.sh --put-away"
}
t_no_crash_stopped() {  # to the guard alone, and as from timeout: to it, then to its group. The check cleans up, once.
  nc_setup; echo 'touch "$ST/started"; /usr/bin/sleep 20; exit 0' >"$ST/does"
  local sig how pid t0
  for sig in TERM INT HUP; do for how in alone group; do
    rm -f "$ST/started" "$ST/cleaned"; t0=$SECONDS
    # shellcheck disable=SC2016
    setsid -w env --default-signal=INT,TERM,HUP bash -c 'echo $$ >"$ST/nc.pid"; exec "$R/scripts/some-check.sh"' >"$ST/out" 2>&1 &
    soon test -e "$ST/started"; pid=$(<"$ST/nc.pid"); kill -$sig "$pid"; [[ $how == alone ]] || kill -$sig -- "-$pid"
    wait $!; rc=$?
    [[ $rc != 0 ]] || no "$sig, $how: it says that all is well"
    [[ $(tr '\n' ' ' <"$ST/cleaned") == "begun done " ]] || no "$sig, $how: cleaned up: $(tr '\n' ' ' <"$ST/cleaned")"
    ((SECONDS - t0 <= 10)) || no "$sig, $how: ended after $((SECONDS - t0)) s"
  done; done
}
t_no_crash_leaves_osds() {  # one that the check started goes on, whoever gets the signal, and stops when it is told to
  nc_setup; tc up; stores 0
  # shellcheck disable=SC2016
  echo 'scripts/test-cluster.sh nvosd-start 0 >/dev/null && touch "$ST/started"; /usr/bin/sleep 20; exit 0' >"$ST/does"
  local sig how pid osd
  for sig in TERM INT HUP; do for how in alone group; do
    rm -f "$ST/started"
    # shellcheck disable=SC2016
    setsid -w env --default-signal=INT,TERM,HUP bash -c 'echo $$ >"$ST/nc.pid"; exec "$R/scripts/some-check.sh"' >"$ST/out" 2>&1 &
    soon test -e "$ST/started"; pid=$(<"$ST/nc.pid") osd=$(<"$R/build/osd0.pid")
    kill -$sig "$pid"; [[ $how == alone ]] || kill -$sig -- "-$pid"
    wait $!; rc=$?
    [[ $rc != 0 ]] || no "$sig, $how: it says that all is well"
    grep -q "nvosd-osd" "/proc/$osd/cmdline" 2>/dev/null || no "$sig, $how: osd.0 does not run any more"
    ! grep -q "not running any more" "$ST/out" || no "$sig, $how: $(tail -1 "$ST/out")"
    tc nvosd-stop 0; expect 0 "$sig, $how: stop"
    ! kill -0 "$osd" 2>/dev/null || no "$sig, $how: osd.0 did not stop"
  done; done
}
t_no_crash_in_every_check() {  # m0 and the one of NvStore have no nvosd OSDs
  local f
  for f in "$SCRIPTS"/*-check.sh; do
    [[ $f == */m0-check.sh || $f == */nvstore-cluster-check.sh ]] || grep -q '^\[\[ ${NO_CRASH:-} \]\] || exec .*/no-crash.sh' "$f" || no "$(basename "$f") does not call no-crash.sh"
  done
}

# ---- quickstart ----
t_quickstart_size_for_cores() {  # before it makes anything
  local s
  mkdir -p "$NVOSD_CLUSTER/etc"; touch "$NVOSD_CLUSTER/etc/ceph.conf"  # it stops at the next check
  for s in "2 16" "2 17" "3 24" "4 32" "2 100000"; do
    "$R/scripts/quickstart.sh" --no-build --size ${s% *} --cores ${s#* } >"$ST/out" 2>&1; rc=$?
    expect 1 "size and cores $s"; says "128 MiB for each core"
  done
  for s in "2 1" "2 8" "2 15" "3 23" "4 16" "8 2"; do
    "$R/scripts/quickstart.sh" --no-build --size ${s% *} --cores ${s#* } >"$ST/out" 2>&1; rc=$?
    expect 1 "size and cores $s"; says "already exists"
  done
}

# ---- write-time ----
wt_setup() { wc_setup; cp "$src"/bench/{write-time.sh,write-time.py,lat.py} "$R/bench/"; }  # its OSDs run different builds, with different options
wt() { CPUS=${CPUS-0 1 2} timeout 100 bash -c 'echo $$ >"$ST/wt.pid"; exec "$R/bench/write-time.sh" "$@"' wt "$@" >"$ST/out" 2>&1; rc=$?; }
t_write_time_refuses() {
  wt_setup; local v
  for v in --help -x; do wt "$v"; expect 2 "$v"; says "write-time.sh"; done; wt a b; expect 2 "two"
  for v in 0 -1 x 1.5; do TURNS=$v wt; expect 2 "TURNS=$v"; says "TURNS is"; SECS=$v wt; expect 2 "SECS=$v"; says "SECS is"; done
  SECS=19 wt; expect 2 "SECS=19"; says "20 or more"
  for v in "" 1 "0 1" "0 1 1" "0 1 x" "0 1 2 3" "0-1 2 3"; do CPUS=$v wt; expect 2 "CPUS=$v"; says "three CPUs"; done
  NVOSD_OSD=$ST/nothing wt; expect 2 "a build that is not there"; says "not a program"
  [[ ! -e $ST/lat ]] || no "it wrote"; osds_as_before "refused"
  kill -9 "$(<"$R/build/osd1.pid")"; wt; expect 1 "an OSD that does not run"; says "osd.1 does not run"
}
t_write_time() {
  wt_setup; TURNS=2 wt; expect 0 "two turns"; osds_as_before "two turns"
  # Reports of 100 writes with 30 us and 300 with 50: 45 in the store and on the wire, 75 in all. Those of the warm-up and the clean-up have 900.
  says "| arrival, checks (arrival -> submit) | 4 to 6 | 4.0 (4.0 to 4.0) | ~ | 4.0 (4.0 to 4.0) |"
  says "| two repop sends, one after the other | 17.0 | 6.0 (6.0 to 6.0) | better |"
  says "| replica: io_submit (record + data) | 9.4 | 7.5 (7.5 to 7.5) | better |"
  says "| device write + completion | 17.0 | 29.5 (29.5 to 29.5) | worse |"
  says "| replica reply + both network notices | 13.0 | 17.0 (17.0 to 17.0) | worse |"
  says "| last ack -> client reply sent | 10.0 | 6.0 (6.0 to 6.0) | better |"
  says "| \\*\\*arrival -> reply sent\\*\\* | 91.0 | 75.0 (75.0 to 75.0) | better |"
  says "| the client, and both ways to it | 30 | 25.0 (25.0 to 25.0) | better |"
  says "| new objects, avg | 123 | 100 (100 to 100) | better | 100 (100 to 100) |"
  says "| commit cpu: apply | 3.2 (3.2 to 3.2) |"
  ! grep -q "7777 (\|900 (" "$ST/out" || no "it counts reads, or what is not the writing"
  [[ $(tr '\n' ';' <"$ST/lat") == "overwrite 1;write 20;overwrite 20;write 10;overwrite 10;write 10;overwrite 10;write 20;overwrite 20;" ]] || no "it wrote: $(tr '\n' ';' <"$ST/lat")"
  [[ $(cut -d= -f2 "$ST/started" | uniq -c | tr -s ' \n' ' ') == " 9 1 12 0 6 1 " ]] || no "NVOSD_LAT: $(uniq -c "$ST/started")"
  grep -q "osd pool rm writetime-" "$ST/calls" || no "it left its pool"
  [[ $(grep -c "^S " "$R/build/write-time.raw") == 24 ]] || no "$(grep -c "^S " "$R/build/write-time.raw") reports in the raw output"
  NVOSD_OSD=$ST/builds/after TURNS=1 wt "$ST/raw"; expect 0 "another build, one turn"; says "one turn"; [[ -s $ST/raw ]] || no "no raw output where it was asked for"
  osds_as_before "another build"
}
t_write_time_fails() {  # nothing to count, no writing, a signal: it says so, and all is as before
  wt_setup; local v; touch "$ST/no_report"; TURNS=1 wt; expect 1 "no whole report"; says "osd.0 has no whole report"; osds_as_before "no report"; rm "$ST/no_report"
  for v in no_report no_aio; do  # it does not go on to a second turn
    : >"$ST/lat"; touch "$ST/$v"; TURNS=3 wt; expect 1 "$v, three turns"; says "the first turn did not measure all: stopped"; osds_as_before "$v"; rm "$ST/$v"
    [[ $(wc -l <"$ST/lat") == 5 ]] || no "$v: $(wc -l <"$ST/lat") writings, not those of one turn"
  done
  touch "$ST/lat_fails"; TURNS=1 wt; expect 1 "no writing"; says "cannot write"; osds_as_before "no writing"; rm "$ST/lat_fails"
  touch "$ST/lat_signal"; TURNS=1 wt; expect 130 "a signal"; osds_as_before "a signal"
  for v in 20 10; do  # an OSD dies: with NVOSD_LAT, after its reports; and without
    echo "$v" >"$ST/lat_kills"; TURNS=1 wt; rm "$ST/lat_kills"; expect 1 "an OSD dies ($v s)"; says "osd.1 died in turn 1"; osds_as_before "an OSD dies ($v s)"
    grep -q "the reason" "$R/build/write-time.raw.osd1.log" || no "its log is gone ($v s)"; rm -f "$R/build/write-time.raw.osd1.log"
  done
  local made gone  # (a call through podman is in ST/calls twice: only the lines of ceph count)
  made=$(sed -n 's/^ceph osd pool create \(writetime-[0-9]*\) .*/\1/p' "$ST/calls") gone=$(sed -n 's/^ceph osd pool rm \(writetime-[0-9]*\) .*/\1/p' "$ST/calls")
  [[ $(wc -l <<<"$made") == 7 && $made == "$gone" ]] || no "pools made: $(echo $made); removed: $(echo $gone)"
}

t_write_time_interrupted() {  # as Ctrl-C does, to the whole group; and once more while it starts the OSDs as they were
  wt_setup; local sig
  for sig in 2 15 1; do
    echo "$sig" >"$ST/lat_group"
    # shellcheck disable=SC2016
    TURNS=1 CPUS="0 1 2" timeout 100 setsid -w env --default-signal=INT,TERM,HUP bash -c 'echo $$ >"$ST/wc.pid"; exec "$R/bench/write-time.sh"' >"$ST/out" 2>&1; rc=$?
    expect 130 "signal $sig twice"; [[ ! -e $ST/signal_again ]] || no "signal $sig: the second was not sent"
    osds_as_before "signal $sig twice"
  done
}
t_write_time_table() {  # the tables from files alone: of each run by itself, and what was checked in
  wt_setup; local x=$ST/x
  one() { printf 'L 1 %s p %s bs=4096 ops=9 iops=9 avg=%s.0us p50=1us p99=1us p99.9=1us max=1us from=1 to=2\n' lat write "$1" plain write "$1"; printf 'S 1 write 0 {"arrival->reply": [9, %s]}\n' "$1"; }
  tab() { python3 -I "$R/bench/write-time.py" table "$1" >"$ST/out" 2>&1; rc=$?; }
  { echo "# ---- run 1: a"; one 100; echo "# ---- run 2: b"; one 300; } >"$x"; tab "$x"; expect 0 "two runs"
  [[ $(grep -c "^## run" "$ST/out") == 2 ]] || no "not two runs"; says "^| new objects, avg | 123 | 100 "; says "^| new objects, avg | 123 | 300 "
  { one 100; one 300; } >"$x"; tab "$x"; expect 1 "two runs without a line between them"; says "turn 1 twice"
  tab "$src/bench/results/write-time.txt"; expect 0 "the results"; [[ $(grep -c "^## run" "$ST/out") == 3 ]] || no "not three runs"
  says "| \\*\\*arrival -> reply sent\\*\\* | 91.0 | 117 (112 to 118) | worse | 110 (110 to 111) |"
}

# ---- write-cost ----
wc_setup() {  # a stub cluster with three OSDs that run, the first one pinned
  local i
  mkdir -p "$R/bench" "$R/build/nvosd/tools/bench" "$ST/objects" "$ST/builds"
  cp "$WRITE_COST" "$R/bench/write-cost.sh"
  cp "$top/bin/nvosd-bench" "$R/build/nvosd/tools/bench/"
  for i in before after mine; do cp "$top/bin/nvosd-osd" "$ST/builds/$i"; done
  tc up; stores 0 1 2; touch "$ST/objects/theirs"
  tc nvosd-start 0 --cpus 2-2; expect 0 "start osd.0"
  tc nvosd-start 1 --durability "flush"; NVOSD_OSD=$ST/builds/mine tc nvosd-start 2; expect 0 "start osd.2"
  osds_as_before "the setup"
}
run_wc() {  # in a process group of its own, as in a terminal
  # shellcheck disable=SC2016
  SECS=${SECS:-2} timeout 100 setsid -w env --default-signal=INT,TERM,HUP bash -c \
    'echo $$ >"$ST/wc.pid"; exec "$R/bench/write-cost.sh" "$@"' wc "$@" >"$ST/out" 2>&1
  rc=$?
}
cost() { run_wc "$1" "$ST/builds/before" "$ST/builds/after" "${@:2}"; }
osds_as_before() {  # each with its own build and options
  local i got want bin=$R/build/nvosd/tools/osd/nvosd-osd
  for i in 0 1 2; do
    want=
    [[ $i == 0 ]] && want="--cpus 2-2 "
    [[ $i == 1 ]] && want="--durability flush "
    [[ $i == 2 ]] && bin=$ST/builds/mine
    got=$(tr '\0' ' ' 2>/dev/null <"/proc/$(cat "$R/build/osd$i.pid" 2>/dev/null)/cmdline")
    [[ $got == *" $bin --osd-data $NVOSD_CLUSTER/osd/$i -c $NVOSD_CLUSTER/etc/ceph.conf $want" ]] || no "$1: osd.$i runs '$got'"
  done
}
wc_clean() {  # and nothing of ours is left in the pool, nor anything else removed
  osds_as_before "$1"
  [[ $(ls "$ST/objects") == theirs ]] || no "$1: the pool has $(ls "$ST/objects" | wc -l) objects"
  rm -f "$ST"/{bench,measured,signal,kill_osd,short,errors}
}
t_write_cost_options() {
  wc_setup
  local b=$ST/builds/before a=$ST/builds/after v
  run_wc; expect 2 "no arguments"; says "bench/write-cost.sh cpu|iops"
  run_wc speed "$b" "$a"; expect 2 "another mode"
  run_wc cpu "$b"; expect 2 "one build"
  run_wc cpu "$b" "$ST/nothing"; expect 2 "a build that is not there"; says "not a program"
  run_wc cpu "$ST" "$a"; expect 2 "a directory"; says "not a program"
  run_wc cpu "$b" "$a" 1 2; expect 2 "too many"
  for v in 0 -1 many 1.5 1000000 ""; do [[ ! $v ]] || { run_wc cpu "$b" "$a" "$v"; expect 2 "ROUNDS=$v"; }; done
  for v in 0 -1 x 1.5; do
    SECS=$v run_wc cpu "$b" "$a"; expect 2 "SECS=$v"; says "whole numbers"
    WARM=$v run_wc cpu "$b" "$a"; expect 2 "WARM=$v"
    OBJECTS=$v run_wc cpu "$b" "$a"; expect 2 "OBJECTS=$v"
    DEPTHS="1 $v" run_wc cpu "$b" "$a"; expect 2 "DEPTHS=1 $v"
  done
  DEPTHS=" " run_wc cpu "$b" "$a"; expect 2 "no DEPTHS"
  BENCH=$ST/nothing run_wc cpu "$b" "$a"; expect 1 "no nvosd-bench"; says "build it"
  [[ ! -e $ST/bench ]] || no "it wrote"
  wc_clean "bad options"
}
t_write_cost_iops() {
  wc_setup
  cost iops 2; expect 0 "two rounds"
  for d in 1 16 64; do
    says "QD$d  *1000.0 ->  *900.0  -10.0 %  (-10.0 to -10.0)  2 rounds"
  done
  grep -q no-poll "$ST/measured" && no "it measured with --no-poll"
  [[ $(sed 's/.*--cpus 2-2 $/x/' "$ST/measured" | sort -u) == x ]] || no "osd.0 was not pinned"
  [[ $(grep -c -- --fill "$ST/bench") == 1 ]] || no "it made the objects more than once"
  grep -q -- "--qd 16 --seconds 2 " "$ST/bench" || no "it did not write for SECS"
  wc_clean "two rounds"
  DEPTHS=8 cost iops 1; expect 0 "one round"; says "QD8  *1000.0 ->  *900.0  -10.0 %  1 round$"
  wc_clean "one round"
  touch "$ST/vary"  # -10 % and then -20 %, with a t of 12.71
  DEPTHS=1 cost iops 2; expect 0 "rounds that differ"
  says "QD1  *1000.0 ->  *850.0  -15.1 %  (-59.9 to +79.4)  2 rounds"
  [[ $(grep -o 'before --\|after --' "$ST/measured" | uniq | tr -d '\n -') == beforeafterbefore ]] || no "not in alternating order"
  wc_clean "rounds that differ"
}
t_write_cost_cpu() {
  wc_setup
  DEPTHS=1 cost cpu 2; expect 0 "two rounds"; says "ns of CPU per write (900 IOPS)"; says "2 rounds"
  [[ $(sed 's/.*--cpus 2-2 --no-poll $/x/' "$ST/measured" | sort -u) == x ]] || no "it measured without --no-poll"
  wc_clean "cpu"
}
# At depth 1 the 4th call is the first of the second build. Once in a round that is
# not whole, once after one; the second signal comes while the OSDs start again.
t_write_cost_interrupted() {
  wc_setup
  local sig again
  for sig in 2 15 1; do
    for again in "" again; do
      echo "4 $sig $again" >"$ST/signal"
      DEPTHS=1 cost iops 3; expect 130 "signal $sig $again"; says "round 1 before"
      [[ ! -e $ST/signal_again ]] || no "the second signal was not sent"
      wc_clean "signal $sig $again"
    done
  done
  # While it removes the objects: after an interruption, and after a whole run.
  for sig in 2 15 1; do
    for again in ls rm; do
      echo "$again $sig" >"$ST/signal_at"; echo "4 $sig" >"$ST/signal"
      DEPTHS=1 cost iops 3; expect 130 "signal $sig, and at rados $again"
      [[ ! -e $ST/signal_at ]] || no "no second signal at $again"
      wc_clean "signal $sig, and at rados $again"
      echo "$again $sig" >"$ST/signal_at"
      DEPTHS=1 cost iops 1; expect 0 "signal $sig at rados $again"; says "1 round$"
      wc_clean "signal $sig at rados $again"
    done
  done
  echo "7 15 again" >"$ST/signal"
  DEPTHS=1 cost iops 3; expect 130 "in round 2"; says "-10.0 %  1 round$"
  wc_clean "in round 2"
}
t_write_cost_interrupted_twice() {  # timeout signals the script, and then its group: the second comes just as finish begins
  wc_setup; sed -i '/^finish() {/,/^}/ s/^  local r=.*/&; touch "$ST\/ending"; for ((k = 0; k < 300000; k++)); do :; done/' "$R/bench/write-cost.sh"
  grep -q 'ST/ending' "$R/bench/write-cost.sh" || no "the test does not fit write-cost.sh"
  local sig; for sig in TERM INT HUP; do rm -f "$ST/ending"
    cost iops 2 & soon test -e "$ST/bench"; kill -$sig "$(<"$ST/wc.pid")"; soon test -e "$ST/ending"; kill -$sig -- "-$(<"$ST/wc.pid")"; wait $!
    wc_clean "$sig twice"; done
}
t_write_cost_build_does_not_start() {
  wc_setup
  printf '#!/bin/sh\necho no; exit 1\n' >"$ST/builds/after"
  DEPTHS=1 cost iops 2; expect 1 "it exits"; says "do not start with .*after"; says "no whole round"
  wc_clean "a build that does not start"
}
t_write_cost_osd_dies() {
  wc_setup
  local mode
  for mode in iops cpu; do
    echo 5 >"$ST/kill_osd"
    DEPTHS=1 cost $mode 2; expect 1 "an OSD dies, $mode"; says "osd.1 died"
    wc_clean "an OSD dies, $mode"
  done
}
t_write_cost_bad_measurement() {
  wc_setup
  echo 3 >"$ST/short"
  DEPTHS=1 cost iops 1; expect 1 "a short one"; says "much less than 2 s"; wc_clean "a short one"
  echo 3 >"$ST/errors"
  DEPTHS=1 cost iops 1; expect 1 "a failed write"; says "nvb_1: -5"; wc_clean "a failed write"
  echo 1 >"$ST/errors"
  DEPTHS=1 cost iops 1; expect 1 "a failed fill"; wc_clean "a failed fill"
}
t_write_cost_objects_left() {
  wc_setup
  touch "$ST/rm_fails"
  DEPTHS=1 cost iops 1; expect 1 "rm fails"; says "are left in pool"
  osds_as_before "rm fails"
  rm "$ST/rm_fails"  # the next run removes them, too
  DEPTHS=1 cost iops 1; expect 0 "the next run"; wc_clean "the next run"
}
t_write_cost_osd_not_running() {
  wc_setup
  tc nvosd-stop 2
  cost iops 1; expect 1 "an OSD does not run"; says "osd.2 does not run"
  [[ ! -e $ST/bench ]] || no "it wrote"
  NVOSD_OSD=$ST/builds/mine tc nvosd-start 2; wc_clean "an OSD does not run"
}

# ---- flags-check.sh: its functions that ask for the PGs' stats ----
t_flags_check_no_answer_is_no_change() {
  eval "$(sed -n '/^pgs() {/,/^changed() /p' "$R/scripts/flags-check.sh")"
  declare -F changed >/dev/null || { no "no changed() in flags-check.sh"; return; }
  local POOL=3 answer old
  c() { [[ $answer ]] && echo "$answer"; }
  pg() { echo "{\"pg_stats\": [{\"pgid\": \"$1\", \"last_scrub_stamp\": \"$2\"}]}"; }
  answer=$(pg 3.0 t1); old=$(stamps last_scrub_stamp)
  [[ $old == 3.0=t1 ]] || no "the stamps are '$old'"
  ! changed last_scrub_stamp "$old" || no "the same stamps count as changed"
  answer=$(pg 3.0 t2); changed last_scrub_stamp "$old" || no "a new stamp does not count"
  answer=; ! changed last_scrub_stamp "$old" 2>/dev/null || no "no answer counts as a change"
  answer='{"pg_st'; ! changed last_scrub_stamp "$old" 2>/dev/null || no "half an answer counts as a change"
  answer=$(pg 4.0 t2); ! changed last_scrub_stamp "$old" || no "an answer without the pool's PGs counts as a change"
}

# Is something copied with nobackfill set? COUNTS: what the stores have, look by look ("-": no answer).
t_flags_check_only_more_is_copying() {
  eval "$(sed -n '/^no_more() {/,/^}/p' "$R/scripts/flags-check.sh")"
  declare -F no_more >/dev/null || { no "no no_more() in flags-check.sh"; return; }
  local HOLD=5
  stored() { local a; read -r a <"$ST/looks"; sed -i 1d "$ST/looks"; [[ $a != - ]] || return 1; echo "$a"; }
  sleep() { :; }
  looks() { tr ' ' '\n' <<<"$2" >"$ST/looks"; rc=0; no_more || rc=1; [[ $rc == "$1" ]] || no "$2: $rc, want $1"; }
  looks 0 "5 5 5 5 5 5"
  looks 0 "0 0 0 0 0 0"
  looks 0 "61666 61651 61642 61642 61642 61642"  # as recorded: blocks that wait for a checkpoint are given back
  looks 0 "5 5 5 5 5 4"
  looks 1 "5 5 5 5 5 6"
  looks 1 "5 6 6 6 6 6"
  looks 1 "61666 61651 61655 61642 61642 61642"  # copied while others are given back: less in the end
  looks 1 "- 5 5 5 5 5"
  looks 1 "5 5 - 5 5 5"
  looks 1 "5 5 5 5 5 -"
}

# Functions of stray-check.sh, in this shell (each case has one of its own).
stray_functions() {
  local f
  for f in "$@"; do eval "$(sed -n "/^$f() {/,/^}/p" "$SCRIPTS/stray-check.sh")"; declare -F "$f" >/dev/null || no "no $f() in stray-check.sh"; done
  T=$ST/t OSDS=(0 1 2)
  mkdir -p "$T"
  fail() { echo "FAIL $*"; exit 1; }
}
# The step 'again' shows something only if a removal of its own pool (7) was given up.
t_stray_again_counts_its_own_pool() {
  stray_functions in_use_again again_seen
  mkdir -p "$ST/run/build"; cd "$ST/run" || return
  c() { echo '{"pg_stats": [{"pgid": "1.0", "up": [0, 1, 2], "acting": [0, 1, 2]},
    {"pgid": "7.1", "up": [0, 1], "acting": [0, 1]}, {"pgid": "7.2", "up": [1, 2], "acting": [1, 2]},
    {"pgid": "17.1", "up": [0, 1], "acting": [0, 1]}, {"pgid": "71.0", "up": [0, 1], "acting": [0, 1]}]}'; }
  seen() {  # LOG of osd.0, exit code, what for
    : >"$T/again"; : >build/osd1.log; : >build/osd2.log
    printf "$1" >build/osd0.log
    in_use_again 7
    (again_seen 0 >"$ST/seen"); local rc=$?
    [[ $rc == "$2" ]] || no "$3: exit $rc, not $2: $(cat "$ST/seen")"
  }
  local on='removing our copy, as the PG is clean' off='our copy is removed'
  seen "" 1 "an empty log"
  seen "pg 1.0: $on\n" 1 "only PG 1.0"
  seen "pg 6.1: $on\npg 17.1: $on\npg 71.0: $on\n" 1 "pools of runs before, and others whose number has a 7"
  seen "pg 7.1: $on\npg 7.1: $off\n" 1 "a removal that ended"
  seen "pg 7.2: $on\n" 1 "a PG that the OSD does not serve"
  seen "pg 1.0: $on\npg 7.1: $on\n" 0 "one of its own"
  seen "pg 7.1: $on\npg 7.1: $off\npg 7.1: $on\n" 0 "one that ended, then one given up"
}
# After 'again' the monitor waits as before, and the client is gone.
t_stray_again_quick_client_ends() {
  stray_functions quick_mon quick_in quick_end
  c() { "$STUBS/ceph" "$@"; }
  podman() { echo ready; while read -r _; do echo 0; done; echo gone >"$ST/client"; }
  quick_mon t 2>/dev/null
  grep -q paxos_propose_interval "$ST/config" || no "the setting is not there meanwhile"
  local pid=$QUICK_PID
  quick_in 1
  quick_end t
  [[ -f $ST/client ]] || no "the client was not at its end"
  kill -0 "$pid" 2>/dev/null && no "the client still runs"
  grep -q paxos_propose_interval "$ST/config" && no "the setting stays"
  true
}

# ---- bench/model-load ----
ml_setup() {
  W=$R/build/model-load C=$R/bench/model-load
  mkdir -p "$R/bench" "$W/fuse" "$ST/3B"; cp -r "$MODEL_LOAD" "$C"
  cp "$top/bin/fuse" "$W/fuse/ceph-fuse"; cp "$top/bin/fuse" "$W/fuse/rbd-fuse"
  cp "$top/bin/load-python" "$ST/py"; head -c 5000 /dev/zero >"$ST/3B/a.safetensors"; echo "${1:-true}" >"$ST/file"
}
ml() {  # in a process group of its own, as in a terminal, and with a lock that the caller holds
  # shellcheck disable=SC2016
  (cd "$ST" && MODEL_DIR=$ST/3B MODEL=3B THREADS=${THREADS-1} DEV=cpu MIN_FREE=-9999 SIZE=${SIZE:-1} PY=${PY:-$ST/py} timeout 90 setsid -w env --default-signal=INT,TERM,HUP bash -c \
    'echo $$ >"$ST/ml.pid"; exec 8>"$ST/callers.lock"; flock 8; exec bash "$@"' ml "$@") >"$ST/out" 2>&1
  rc=$?
}
soon() { for _ in $(seq 500); do "$@" && return 0; /usr/bin/sleep 0.02; done; no "never: $*"; return 1; }
ml_signalled() {  # ml_signalled SIG PID|-PGID FILE SECONDS: once FILE is there; the script must end within SECONDS
  local t0=$SECONDS; soon test -e "$3"; kill -"$1" -- "$2$(<"$ST/ml.pid")"; wait "$!"
  ((SECONDS - t0 <= $4)) || no "signal $1: ended after $((SECONDS - t0)) s"
}
ml_clean() {
  [[ ! -e $W/lane/build/cluster ]] || no "$1: left the cluster"
  [[ -z $(ls "$ST/ctr" | grep nvload) ]] || no "$1: left $(ls "$ST/ctr" | tr '\n' ' ')"
  ! pgrep -f "$ST/hang|$W/|$C/" >/dev/null || no "$1: still runs: $(pgrep -af "$W/|$C/" | cut -c1-200)"
  flock -n "$ST/callers.lock" true || no "$1: something still holds the caller's lock"
  flock -n "$W/lock" true || no "$1: something still holds the lock"
}
theirs() { local c; for c; do echo running >"$ST/ctr/$c"; echo "$ST/other/etc" >"$ST/etc/$c"; done; }
t_model_load_callers_cluster() {  # NVOSD_CLUSTER is the caller's own
  ml_setup; stores 0; ml "$C/cluster.sh" nvosd "$ST/file"; expect 0 "a run"
  [[ -s $NVOSD_CLUSTER/osd/0/fsid ]] || no "deleted the caller's cluster"
  ml_clean "a run"
}
t_model_load_another_runs_containers() {
  ml_setup; theirs nvload-mon nvload-mgr nvload-rgw nvload-mds
  ml "$C/cluster.sh" nvosd "$ST/file"; expect 1 "with another checkout's run going on"
  [[ $(ls "$ST/ctr" | wc -l) == 4 ]] || no "removed another run's: left $(ls "$ST/ctr" | tr '\n' ' ')"
  rm "$ST"/ctr/*; theirs nvload-rgw nvload-mds  # only these two
  ml "$C/cluster.sh" nvosd "$ST/file"
  [[ $(ls "$ST/ctr" | wc -l) == 2 ]] || no "the gateway: left $(ls "$ST/ctr" | tr '\n' ' ')"
}
t_model_load_same_checkout_twice() {
  ml_setup; mkdir -p "$W/lane/build/cluster"; : >"$W/lock"
  exec 7>"$W/lock"; flock 7; ml "$C/cluster.sh" nvosd "$ST/file"; exec 7>&-
  expect 97 "while a run goes on"; says "another run"
  [[ -e $W/lane/build/cluster && ! -s $ST/calls ]] || no "touched the run that goes on"
  local s
  for s in run.sh prepare.sh; do
    exec 7>"$W/run.lock"; flock 7; ml "$C/$s" "$ST/3B"; exec 7>&-
    expect 97 "$s while a run goes on"; says "another run"
    [[ ! -e $W/results && -e $W/fuse/rbd-fuse ]] || no "$s did something"
  done
}
t_model_load_after_a_crash() {  # old pid files: one of someone else's process, one of our OSD
  ml_setup; local D=$W/lane/build/cluster mine other
  mkdir -p "$D/osd/1" "$D/osd/2"
  /usr/bin/sleep 60 & other=$!; echo $other >"$W/lane/build/osd1.pid"
  "$R/build/nvosd/tools/osd/nvosd-osd" --osd-data "$D/osd/2" >/dev/null & mine=$!; echo $mine >"$W/lane/build/osd2.pid"
  "$W/fuse/rbd-fuse" -c "$D/etc/ceph.conf" "$ST/elsewhere"
  ml "$C/cluster.sh" nvosd "$ST/file"; expect 0 "after a crash"
  kill -0 $other 2>/dev/null || no "stopped a process that is not its own"
  ! kill -0 $mine 2>/dev/null || no "left the OSD of the run before"
  [[ ! -e $W/lane/build/osd1.pid ]] || no "left the pid file"
  kill $other; ml_clean "after a crash"
}
# rbd-fuse stayed and held the caller's lock; the mount can be anywhere, or not there any more.
t_model_load_fuse_ends_and_holds_no_lock() {
  local how
  ml_setup
  for how in true false "touch $ST/now; bg /usr/bin/sleep 60"; do
    cat >"$ST/file" <<FILE
rbd_mount; fs_mount; F rbd-fuse -c \$D/etc/ceph.conf $ST/elsewhere
[[ \$(fuse_pids | wc -l) == 3 ]] || echo "only \$(fuse_pids | wc -l)"
for p in \$(fuse_pids) \$(osd_pid); do readlink /proc/\$p/fd/* | grep "[./]lock\$" | sed "s/^/pid \$p holds /"; done
$how
FILE
    rm -f "$ST/now"
    if [[ $how == touch* ]]; then ml "$C/cluster.sh" nvosd "$ST/file" & ml_signalled TERM "" "$ST/now" 10; else ml "$C/cluster.sh" nvosd "$ST/file"; fi
    ! grep -E "holds|only" "$ST/out" || no "$how: $(grep -E "holds|only" "$ST/out" | head -3)"
    [[ ! -s $ST/podman_locks ]] || no "podman gets a lock: $(sort -u "$ST/podman_locks")"
    ml_clean "FUSE, $how"
  done
}
t_model_load_interrupted() {  # where.py watches a process that lives on
  local sig
  # (Who sleeps says itself that it is there. A signal is lost if it comes when bash has forked and not yet run the
  # program, and an INT also while it waits for a program that then ends as usual, such as touch.)
  ml_setup "python3 -I \$H/where.py $$ \$B/stop >/dev/null & bash -c ': >$ST/now; exec /usr/bin/sleep 60'"
  for sig in INT TERM; do
    rm -f "$ST/now"; ml "$C/cluster.sh" nvosd "$ST/file" & ml_signalled $sig - "$ST/now" 20; ml_clean "SIG$sig"
  done
  for sig in INT TERM; do  # and while it cleans up
    echo true >"$ST/file"; echo $sig >"$ST/signal_cleanup"; ml "$C/cluster.sh" nvosd "$ST/file"
    [[ ! -e $ST/signal_cleanup ]] || no "the signal was not sent"
    ml_clean "SIG$sig in the cleanup"
  done
}
t_model_load_where_ends_with_its_process() {
  ml_setup; /usr/bin/sleep 60 & local p=$! w
  timeout 10 python3 -I "$C/where.py" $p "$ST/stop" >"$ST/out" & w=$!
  /usr/bin/sleep 0.3; kill $p; wait $p 2>/dev/null; wait $w || no "goes on after the process has ended"
  /usr/bin/sleep 60 & p=$!; timeout 10 python3 -I "$C/where.py" $p "$ST/stop" >"$ST/out" & w=$!
  /usr/bin/sleep 0.3; touch "$ST/stop"; wait $w || no "goes on after the stop file"; says "looks a second"; kill $p
}
t_model_load_stopped_in_a_load() {  # as by the time limit: TERM to cluster.sh, which must not wait for the load
  ml_setup; touch "$ST/hang"
  ml "$C/cluster.sh" nvosd "$C/turn.sh" & ml_signalled TERM "" "$ST/hanging" 10; ml_clean "stopped in a load"
}
t_model_load_run_interrupted() {
  ml_setup; local sig
  cat >"$C/cluster.sh" <<'STUB'
echo "$1" >>"$ST/started"; trap '/usr/bin/sleep 0.3; echo "$1" >>"$ST/cleaned"; exit 1' TERM; touch "$ST/now"; /usr/bin/sleep 60 & wait $!
STUB
  for sig in INT TERM HUP; do
    rm -f "$ST"/{now,started,cleaned}; ml "$C/run.sh" "$ST/3B" & ml_signalled $sig - "$ST/now" 10; expect_run 130 "$sig"
    [[ $(cat "$ST/started") == nvosd ]] || no "$sig: went on: $(tr '\n' ' ' <"$ST/started")"
    [[ -s $ST/cleaned ]] || no "$sig: did not wait for the cleanup"
  done
  touch "$ST/hang"; rm -f "$ST/started"; ml "$C/run.sh" "$ST/3B" & ml_signalled INT - "$ST/hanging" 5  # in a local load
  [[ ! -e $ST/started ]] || no "went on after a local load"
}
expect_run() { grep -q interrupted "$ST/out" || no "$2: does not say that it was interrupted: $(tail -2 "$ST/out")"; }
t_model_load_run_refuses_first() {  # and the results of the run before stay
  ml_setup; mkdir -p "$W/results" "$ST/empty"; echo old >"$W/results/turn-1-nvosd"
  LOCAL=$ST/nowhere ml "$C/run.sh" "$ST/3B"; expect 2 "a wrong LOCAL"; says "nowhere"
  LOCAL=$ST/empty ml "$C/run.sh" "$ST/3B"; expect 2 "a LOCAL without safetensors"
  PY=$ST/nopy ml "$C/run.sh" "$ST/3B"; expect 2 "no Python"
  touch "$ST/no_image"; ml "$C/run.sh" "$ST/3B"; expect 2 "no image with fio"; says "prepare.sh"; rm "$ST/no_image"
  mv "$W/fuse/rbd-fuse" "$ST/"; ml "$C/run.sh" "$ST/3B"; expect 2 "without prepare.sh"; says "prepare.sh"; mv "$ST/rbd-fuse" "$W/fuse/"
  truncate -s $(((1 << 31) / 3 + 2)) "$ST/3B/a.safetensors"; ml "$C/run.sh" "$ST/3B"; expect 2 "a model that does not fit"; says "SIZE=2"
  truncate -s $(((1 << 31) / 3 + 1)) "$ST/3B/a.safetensors"; EXTRA=0 TURNS=0 ml "$C/run.sh" "$ST/3B"; ! grep -q "too large" "$ST/out" || no "refuses a model that just fits"
  [[ $(cat "$W/results/turn-1-nvosd") == old ]] || no "deleted the results of the run before"
}
t_model_load_relative_paths() {
  ml_setup; sed -i 's/fs_mount || return 1/true/' "$C/turn.sh"
  TURNS=1 EXTRA=0 STORES=nvosd PY=./py WORK=../root/build/model-load ml "$C/run.sh" 3B
  grep -q '^R .*"path": "s3"' "$W"/results/*/turn-1-nvosd || no "no load with a relative PY and WORK: $(tail -3 "$W"/results/*/turn-1-nvosd)"
}
t_model_load_a_way_fails() {  # the others go on, each failure is named
  ml_setup; local l; touch "$ST/curl_fails"
  ml "$C/cluster.sh" nvosd "$C/turn.sh"; expect 1 "S3 and FUSE fail"; ml_clean "S3 and FUSE fail"
  for l in "FAILED: nvosd 3B s3" "FAILED: nvosd 3B cephfs" "FAILED: nvosd 3B rbd" '"path": "librbd"'; do says "$l"; done
  touch "$ST/fio_fails"; ml "$C/cluster.sh" nvosd "$C/turn.sh"; expect 1 "fio fails"; says "FAILED: fio.*engine rbd not loadable"
}
t_model_load_stopped_in_an_import() {  # in the turn and in extra.sh; a signal to the script alone, or to all
  local f to
  ml_setup; sed -i -E 's/^way (s3|cephfs) .*//' "$C/turn.sh"; touch "$ST/import_hangs"
  for f in turn.sh extra.sh; do for to in "" -; do
    rm -f "$ST/importing"; ml "$C/cluster.sh" nvosd "$C/$f" & ml_signalled TERM "$to" "$ST/importing" 10; ml_clean "$f, TERM $to"
  done; done
  rm -f "$ST/importing"; EXTRA=0 LIMIT=3 STORES=nvosd TURNS=1 ml "$C/run.sh" "$ST/3B"; ml_clean "the time limit"
  [[ -e $ST/importing ]] || no "the time limit did not come in the import"
}
t_model_load_stopped_twice() {  # timeout signals the script, and then its group: the second comes just as the cleanup begins
  ml_setup; sed -i -E 's/^way (s3|cephfs) .*//' "$C/turn.sh"; touch "$ST/import_hangs"
  sed -i 's/^cleanup() { /&for ((k = 0; k < 100000; k++)); do :; done; /' "$C/cluster.sh"; grep -q '^cleanup() { for' "$C/cluster.sh" || no "the test does not fit cluster.sh"
  ml "$C/cluster.sh" nvosd "$C/turn.sh" & soon test -e "$ST/importing"; kill -TERM "$(<"$ST/ml.pid")"; /usr/bin/sleep 0.05
  ml_signalled TERM "" "$ST/importing" 10; ml_clean "TERM twice"
}
t_model_load_another_gateway() {  # answers at our port: nothing may be written to it, or deleted there
  ml_setup; touch "$ST/port_taken"; sed -i -E '/^way cephfs |^if way rbd /d' "$C/turn.sh"
  ml "$C/cluster.sh" nvosd "$C/turn.sh"; says "port 23180 is in use"; says "FAILED: nvosd 3B s3"
  rm "$ST/port_taken"; echo nvload-rgw >"$ST/dies"  # ours cannot bind and exits
  ml "$C/cluster.sh" nvosd "$C/turn.sh"; says "radosgw has ended"
  ! grep -E -- "PUT|DELETE|-T " "$ST/curls" || no "wrote to another gateway: $(grep -cE -- "PUT|DELETE|-T " "$ST/curls") calls"
  rm "$ST/dies"; ml "$C/cluster.sh" nvosd "$C/turn.sh"; grep -q -- "-X DELETE" "$ST/curls" || no "ours: nothing written"
  ! grep -q testkey "$ST/curls" || no "a key that every run has"
}
t_model_load_librbd_size() {  # whole 4 MiB, 3300 MiB at most, and not past the end of the file
  ml_setup; local z; sed -i -E 's/^way (s3|cephfs) .*//; s/way rbd rbd_way;//' "$C/turn.sh"
  for z in "4194304 4194304" "4194305 4194304" "3460300799 3456106496" "3460300800 3460300800" "3464495104 3460300800"; do
    rm -f "$ST/calls"; truncate -s ${z% *} "$ST/3B/a.safetensors"; ml "$C/cluster.sh" nvosd "$C/turn.sh"; expect 0 "a file of ${z% *}"
    grep -q -- "--size=${z#* } " "$ST/calls" || no "a file of ${z% *}: $(grep -o -- "--size=[^ ]*" "$ST/calls" | head -1)"
  done
}
t_model_load_cold() {  # cold.sh: each pass with the cache on and off, a failed one is named, and a signal does not wait for the end
  ml_setup; THREADS="1 8" RUNS=2 ml "$C/cluster.sh" nvosd "$C/cold.sh"; expect 0 "cold.sh"; ml_clean "cold.sh"
  [[ $(grep -c '^C {' "$ST/out") == 24 ]] || no "$(grep -c '^C {' "$ST/out") lines, not 24"
  says "| 8 | full | off | 2 |"; says "| 1 | hit | on | 2 |"; ! grep "| hit | off" "$ST/out" || no "hits without a cache"
  # Each start: the first one, then on and off for 2 depths, twice. The cache's option comes beside the caller's.
  local l got want; for l in nvosd nvosd-no-poll; do
    [[ $l == nvosd ]] || { rm "$ST/osd_args"; THREADS="1 8" RUNS=2 ml "$C/cluster.sh" $l "$C/cold.sh"; expect 0 "cold.sh, $l"; ml_clean "cold.sh, $l"; }
    want="9 4 $([[ $l == nvosd ]] && echo 0 || echo 9)"
    got="$(wc -l <"$ST/osd_args") $(grep -c -- "--cache-mb 0" "$ST/osd_args") $(grep -c -- "--no-poll" "$ST/osd_args")"
    [[ $got == "$want" ]] || no "$l: starts, without a cache, without polling: $got, not $want"
  done
  ml "$C/cluster.sh" bluestore "$C/cold.sh"; expect 2 "cold.sh with BlueStore"; ml_clean "cold.sh with BlueStore"
  touch "$ST/import_hangs"; ml "$C/cluster.sh" nvosd "$C/cold.sh" & ml_signalled TERM "" "$ST/importing" 10; ml_clean "cold.sh, TERM"
  rm "$ST/import_hangs"; touch "$ST/fio_fails"; RUNS=1 ml "$C/cluster.sh" nvosd "$C/cold.sh"; expect 1 "cold.sh, fio fails"; says "FAILED: cache off, 1 at once, run 1"; says "no results"
}
t_model_load_image() {  # IMG is for all of Ceph
  ml_setup; IMG=example/ceph:x ml "$C/cluster.sh" bluestore "$ST/file"; expect 0 "with IMG"
  ! grep "podman run" "$ST/calls" | grep -v example/ceph:x | grep . >&2 || no "runs another image"
}
t_model_load_prepare_not_ours() {
  ml_setup; rm "$W/fuse/ceph-fuse"; echo mine >"$W/fuse/notes"; mkdir -p "$R/build/ceph"; touch "$R/build/ceph/CMakeCache.txt"
  ml "$C/prepare.sh"; expect 2 "a directory that is not from prepare.sh"
  [[ -s $W/fuse/notes && -e $W/fuse/rbd-fuse ]] || no "deleted it"
}

# ---- bench/key-length ----
kl_setup() {
  W=$R/build/key-length C=$R/bench/key-length
  mkdir -p "$R/bench" "$W/lib" "$R/build/nvosd/tools/store"; cp -r "$MODEL_LOAD" "$R/bench/model-load"; cp -r "$KEY_LENGTH" "$C"
  cp "$top/bin/key-client" "$W/client"; touch "$W/lib/librados.so.2"; cp "$top/bin/key-store" "$R/build/nvosd/tools/store/nvosd-store"
}
kl() { PGS=7 STORES=${STORES-nvosd} SECS=${SECS-1} OSD_CPUS=${OSD_CPUS-} TURNS=${TURNS-1} CASES=${CASES-obj:16:differ:100:10 obj:512:differ:100:10} ml "$C/run.sh" "$@"; }
kl_clean() {
  ml_clean "$1"; [[ -z $(ls "$ST/ctr") ]] || no "$1: left $(ls "$ST/ctr" | tr '\n' ' ')"
  flock -n "$W/run.lock" true || no "$1: something still holds the run's lock"
}
t_key_length_options() {
  kl_setup; local v k
  for v in 0 -1 x 1.5 ""; do [[ ! $v ]] || { TURNS=$v kl; expect 2 "TURNS=$v"; }; done
  for v in 0 0.0 -1 x 1.; do SECS=$v kl; expect 2 "SECS=$v"; done
  for v in obj:16 key:16:differ:100:10 obj:16:both:100:10 obj:-1:differ:100:10; do CASES="obj:16:differ:100:10 $v" kl; expect 2 "CASES=$v"; says "not a case: '$v'"; done
  for k in SMALL LARGE CLIENTS SIZE LIMIT STAGE_LIMIT; do for v in 0 -1 x 1.5; do (export $k=$v; kl; expect 2 "$k=$v"; says "$k is"; exit $bad) || bad=1; done; done
  for k in OSD_CPUS CLIENT_CPUS; do for v in x -1 1, 1-; do (export $k=$v; kl; expect 2 "$k=$v"; says "$k is"; exit $bad) || bad=1; done; done
  for v in 0 -1 x 1.5; do BELOW=$v kl; expect 2 "BELOW=$v"; done
  for v in "" x "nvosd x" "nvosd nvosd" "bluestore nvosd bluestore" "*"; do STORES=$v kl; expect 2 "STORES=$v"; says "STORES is"; done
  for v in obj:16:differ:100:10: obj:16:differ:100:10:half obj:16:differ:100:10:full:full; do CASES=$v kl; expect 2 "CASES=$v"; says "not a case: '$v'"; done
  FILE=$C/fits.sh STORES="nvosd bluestore" kl; expect 2 "fits.sh with BlueStore"; says "nvosd only"
  kl --help; expect 2 "--help"; says "run.sh \[NAME\]"
  FILE=$ST/none kl; expect 2 "no such FILE"
  rm "$W/client"; kl; expect 2 "without a client"; says "run prepare.sh"
  [[ ! -s $ST/calls && ! -e $W/results ]] || no "it started something"
}
t_key_length_turns() {
  kl_setup; TURNS=3 kl a/b; expect 0 "three turns"; kl_clean "three turns"
  says "turn 1 starts, load [0-9.]"; says "raw output: .*-a_b-"; says "| | 16 | 512 |"; says "read, 1: a second | 6250 (6250 to 6250) | 195 (195 to 195) -97% |"
  says "index, MiB | 2.00 (2.00 to 2.00) | 2.00 (2.00 to 2.00) ~ |"; says "written to the drive for each write, KiB"
  # Each turn has every case, and the second begins with the last one.
  [[ $(grep -o "keys obj [0-9]* .* fill" "$ST/key_calls" | cut -d' ' -f3 | tr '\n' ' ') == "16 512 512 16 512 16 " ]] || no "the order: $(grep -o "keys obj [0-9]* .* fill" "$ST/key_calls" | cut -d' ' -f3 | tr '\n' ' ')"
  rm "$ST/key_calls"; CASES="obj:16:differ:100:10" TURNS=1 BELOW=9999 kl; expect 0 "the load is low enough"; says "turn 1 starts, load [0-9.]"
  rm "$ST/key_calls"; CASES= kl; [[ $(grep -c " fill:16" "$ST/key_calls") == 26 ]] || no "all cases: $(grep -c " fill:16" "$ST/key_calls"), not 26"
  FILE=$C/limit.sh kl; expect 0 "limit.sh"; says "| | 1 | 2 | 4 | 8 |"; kl_clean limit.sh; says "^| obj, keys of 16"
  STORES="nvosd bluestore" FILE=$C/limit.sh kl; expect 0 "limit.sh, two stores"; kl_clean "limit.sh, two stores"
  says "^| nvosd: obj, keys of 16, values of 100, read |"; says "^| BlueStore: obj, keys of 16, values of 100, read |"
  STORES=bluestore FILE=$C/limit.sh kl; expect 0 "limit.sh, BlueStore"; says "^| BlueStore: obj, keys of 16"
}
t_key_length_limit_two_stores() {  # their numbers are not mixed
  local s i; for s in "nvosd 200000" "bluestore 90000"; do for i in 1 2; do
    echo "R {\"store\": \"${s% *}\", \"mem\": \"small\", \"kind\": \"obj\", \"klen\": 16, \"shape\": \"differ\", \"value\": 100, \"entries\": 10, \"clients\": $i, \"turn\": 1, \"stage\": \"read\", \"depth\": 16, \"iops\": $((${s#* } + i)), \"p50\": 1, \"p99\": 1}"; done; done >"$ST/lines"
  sum() { python3 -I "$KEY_LENGTH/sum.py" "$@" >"$ST/out" 2>&1; rc=$?; }
  sum "$ST/lines"; expect 0 "both"; says "^| nvosd: obj, keys of 16, values of 100, read | 200001 | 200002 |$"; says "^| BlueStore: obj, keys of 16, values of 100, read | 90001 | 90002 |$"
  sed 's/"store": "[a-z]*", //' "$ST/lines" | head -2 >"$ST/old"; sum "$ST/old"; expect 0 "from before #202"; says "^| obj, keys of 16, values of 100, read | 200001 | 200002 |$"
  sed 3d "$ST/lines" >"$ST/part"; sum "$ST/part"; expect 0 "one is missing"; says "^| BlueStore: .* | - | 90002 |$"
}
t_key_length_two_stores() {
  kl_setup; TURNS=2 STORES="nvosd bluestore" CASES="obj:16:differ:100:10 obj:512:differ:100:10:full" kl; expect 0 "two stores"; kl_clean "two stores"
  [[ $(grep -oE "turn [12] (nvosd|bluestore) rc 0" "$ST/out" | cut -d' ' -f2,3 | tr '\n' ',') == "1 nvosd,1 bluestore,2 bluestore,2 nvosd," ]] || no "the order: $(grep " rc " "$ST/out")"
  says "## nvosd next to BlueStore"; says "| index, MiB | 2.00 / 3.00 -33% |"; says "| read, 1: a second | 6250 / 6250 ~ |"
  # (Of the list of what is worse only what the stubs say themselves: memory is that of their real processes.)
  ! grep -E "^\| Object names.*\| (index, MiB|[a-z]+, [0-9]+: (a second|p50, us|p99, us)) \|" "$ST/out" || no "it calls nvosd worse in what is the same"
  says "### Object names, values of 100 bytes, 10 entries, BlueStore, 64 MiB for metadata"; says "entries, nvosd, 4 GiB in all"; says "the most memory it had"
  # Each case gets an empty store of the same OSD, and its own settings; nothing of the last case's.
  # (And once for the helper OSD of each of the four clusters.)
  [[ $(grep -c "^fsid keyring $" "$ST/mkfs_dir") == 8 ]] || no "what mkfs found: $(sort "$ST/mkfs_dir" | uniq -c)"
  [[ $(grep -c "autotune = false;bluestore_cache_size = 4345298944;" "$ST/mkfs_conf") == 2 ]] || no "small: $(sort "$ST/mkfs_conf" | uniq -c)"
  [[ $(grep -c "^\[osd.0\];osd_memory_target = 4294967296;bluefs_buffered_io = false;osd_mclock_skip_benchmark = true;$" "$ST/mkfs_conf") == 2 ]] || no "full: $(sort "$ST/mkfs_conf" | uniq -c)"
  [[ $(grep -c "nosync.so .*--name nvkeys-osd0\|--name nvkeys-osd0 .*nosync.so" "$ST/calls") -ge 8 ]] || no "BlueStore with flushes"
}
t_key_length_mgr_pool() {  # nothing is emptied while the manager's pool is still there
  kl_setup; echo 5 >"$ST/mgr_moves"; STORES=bluestore CASES=obj:16:differ:100:10 kl; expect 0 "it moves"; kl_clean "it moves"
  [[ $(uniq "$ST/mkfs_dir" | tail -2 | tr '\n' ',') == "moving,fsid keyring ," ]] || no "the order: $(tr '\n' ',' <"$ST/mkfs_dir")"
  echo 9999 >"$ST/mgr_moves"; kl; expect 1 "it never moves"; says "no empty store"; kl_clean "it never moves"
}
t_key_length_bluestore_fails() {
  kl_setup; touch "$ST/compact_fails"; STORES=bluestore kl; expect 1 "no compaction"; says "FAILED: obj:16:differ:100:10: the restart"; kl_clean "no compaction"; rm "$ST/compact_fails"
  echo "16 cold" >"$ST/key_fails"; STORES=bluestore kl; expect 1 "cold fails"; says "FAILED: obj:16:differ:100:10, .*cold:.* -5"; says "| | .*512 |"; kl_clean "cold fails"; rm "$ST/key_fails"
  local at; for at in fill cold write; do echo "$at:" >"$ST/hang"; rm -f "$ST/hanging"; STORES=bluestore kl & ml_signalled TERM - "$ST/hanging" 10; kl_clean "TERM in BlueStore's $at"; done
}
t_key_length_a_case_fails() {  # it is named, and the others go on
  kl_setup; local s
  for s in fill cold all read write; do
    echo "16 $s" >"$ST/key_fails"; kl; expect 1 "$s fails"; says "FAILED: obj:16:differ:100:10, .*$s:.* -5"; says "| | .*512 |"; kl_clean "$s fails"
  done
  rm "$ST/key_fails"; echo 'exit 1' >"$R/build/nvosd/tools/store/nvosd-store"; kl; expect 1 "no index size"; says "the restart"; kl_clean "no index size"
}
t_key_length_stopped() {
  kl_setup; local sig to at; touch "$ST/hang"
  for sig in TERM INT; do for to in "" -; do for at in cases:fill cases:cold cases:write limit:fill limit:read; do
    echo "${at#*:}:" >"$ST/hang"; rm -f "$ST/hanging"
    FILE=$C/${at%:*}.sh kl & ml_signalled $sig "$to" "$ST/hanging" 10; kl_clean "$sig to $to in $at"
  done; done; done
  echo fill: >"$ST/hang"
  rm -f "$ST/hanging"; LIMIT=3 kl; expect 1 "the time limit"; kl_clean "the time limit"
}
t_key_length_cpus() {  # each of the two set alone, both, and none
  kl_setup; local v cores others
  about() { grep -ho "SECS=.*" "$W"/results/*/about; rm -r "$W/results"; }
  klc() { (unset OSD_CPUS CLIENT_CPUS; export PGS=7 TURNS=1 CASES=obj:16:differ:100:10 "$@"; ml "$C/run.sh"; expect 0 "$*"; exit $bad) || bad=1; }
  cores=$(lscpu -p=CORE | grep -v "^#" | sort -u | wc -l)
  klc CLIENT_CPUS=0; [[ $(about) == *" CLIENT_CPUS=0" ]] || no "CLIENT_CPUS alone is not kept"
  klc OSD_CPUS=0; others=$(about); others=,${others##*=},
  ((cores < 2)) || [[ $others != ,, && $others != *,0,* ]] || no "OSD_CPUS=0 alone: the client has $others"
  for v in $(sed 's/-/ /; s/,/ /g' /sys/devices/system/cpu/cpu0/topology/thread_siblings_list); do [[ $others != *,$v,* ]] || no "the client has the OSD's core: $others"; done
  klc OSD_CPUS=0 CLIENT_CPUS=0; [[ $(about) == *" OSD_CPUS=0 CLIENT_CPUS=0" ]] || no "both set are not kept"
  klc OSD_CPUS=; [[ $(about) == *" OSD_CPUS= CLIENT_CPUS=" ]] || no "OSD_CPUS= still pins the client"
}
t_key_length_long_stages() {  # the time limits grow with SECS, and one that is set is kept
  kl_setup; sed -i 's/^exec 3>&2/echo "limits $LIMIT $STAGE_LIMIT"; exit; &/' "$C/run.sh"
  SECS=1 kl; says "limits 1920 124"; SECS=0.5 kl; says "limits 1800 122"; SECS=60 kl; says "limits 9000 242"; SECS=0090.5 kl; says "limits 12600 302"
  SECS=60 LIMIT=7 STAGE_LIMIT=8 kl; says "limits 7 8"
}
t_key_length_fits() {
  kl_setup; FILE=$C/fits.sh kl; expect 0 "fits.sh"; says "fits obj:16:differ:100:10: 0 pages in some 9 s, 6250 reads"; says "fits obj:512:"; kl_clean fits.sh
  echo "16 read" >"$ST/key_fails"; FILE=$C/fits.sh kl; expect 1 "fits.sh, a read fails"; says "FAILED: obj:16"; says "fits obj:512:"; kl_clean "fits.sh, a read fails"
}
t_key_length_another_runs_containers() {
  kl_setup; theirs nvkeys-mon nvkeys-mgr nvkeys-osd0
  kl; expect 1 "with another checkout's run going on"
  [[ $(ls "$ST/ctr" | wc -l) == 3 ]] || no "removed another run's: left $(ls "$ST/ctr" | tr '\n' ' ')"
}
t_key_length_tables() {  # no difference is claimed where the turns overlap, nor from one turn
  sums() { local v k; rc=0; for v; do IFS=, read -r k i <<<"$v"; echo "R {\"kind\": \"obj\", \"klen\": $k, \"shape\": \"differ\", \"value\": 100, \"entries\": 9, \"turn\": 1, \"stage\": \"read\", \"depth\": 1, \"ops\": 1, \"iops\": $i, \"p50\": 1, \"p99\": 1}"; done >"$ST/in"
    python3 -I "$KEY_LENGTH/sum.py" "$ST/in" >"$ST/out" 2>&1 || rc=$?; }
  sums 16,100 16,120 16,110 512,99 512,80 512,90; says "a second | 110 (100 to 120) | 90.0 (80.0 to 99.0) -18% |"
  sums 16,100 16,120 16,110 512,100 512,80 512,90; says "a second | 110 (100 to 120) | 90.0 (80.0 to 100) ~ |"
  sums 16,100 512,50; says "a second | 100 | 50.0 |"
  sums 512,50 512,60; says "a second | 55.0 (50.0 to 60.0) |"
  both() { sums "$@"; python3 -I -c 'import json, sys
for i, l in enumerate(open(sys.argv[1])):
    r = json.loads(l[2:]); r["store"] = "bluestore" if r["klen"] == 512 else "nvosd"; r["klen"] = 16; print("R " + json.dumps(r))' "$ST/in" >"$ST/in2"; python3 -I "$KEY_LENGTH/sum.py" "$ST/in2" >"$ST/out" 2>&1; }
  both 16,50 16,60 512,70 512,80; says "| Object names, values of 100 bytes, 9 entries | 16 | 64 MiB for metadata | read, 1: a second | 55.0 | 75.0 | -27% |"; says "read, 1: a second | 55.0 / 75.0 -27% |"
  both 16,50 16,70 512,70 512,80; says "nowhere is nvosd worse"; says "read, 1: a second | 60.0 / 75.0 ~ |"
  both 16,50 512,70; says "nowhere is nvosd worse"; says "| 50.0 / 70.0 ~ |"
  both 16,90 16,95 512,70 512,80; says "nowhere is nvosd worse"; says "+23% |"
  # More requests a second, but a p99 that is higher, and a larger index: it says so. A turn's range that touches the other's does not count, nor less than 0.5 %.
  worse() { python3 -I - "$@" >"$ST/in" <<'PY'
import json, sys
for t in 0, 1:
    for store, iops, p99, index in ("nvosd", 200, float(sys.argv[1]), 3 << 20), ("bluestore", 100, 30, int(sys.argv[2])):
        at = {"store": store, "kind": "obj", "klen": 16, "shape": "differ", "value": 100, "entries": 9, "turn": t}
        print("R " + json.dumps(dict(at, stage="read", depth=1, ops=1, iops=iops + t, p50=5, p99=p99 + t)))
        print("R " + json.dumps(dict(at, stage="index", depth=0, bytes=index, objects=1)))
PY
    python3 -I "$KEY_LENGTH/sum.py" "$ST/in" >"$ST/out" 2>&1; }
  worse 60 $((2 << 20)); says "Where nvosd is worse"; says "| read, 1: p99, us | 60.5 | 30.5 | +98% |"; says "| index, MiB | 3.00 | 2.00 | +50% |"; ! grep -q "read, 1: a second | [0-9.]* | " "$ST/out" || no "it calls more requests worse"
  worse 60 0; says "| index, MiB | 3.00 | 0.00 | +inf% |"
  worse 31 $(((3 << 20) - 9)); says "nowhere is nvosd worse"
  sums; [[ $rc == 1 ]] || no "no results, exit $rc"; says "no results"
}

# ---- m3-check.sh ----
# With an rbd whose bench writes what the second gives, as Ceph's does, on a
# clock that only sleep moves. (Its rados knows no snapshots: we look at RBD's part.)
m3() {
  mkdir -p "$ST"/{bin,img,tmp}; echo 100 >"$ST/clock"
  cat >"$ST/bin/date" <<'STUB'
#!/bin/bash
cat "$ST/clock"
STUB
  cat >"$ST/bin/sleep" <<'STUB'
#!/bin/bash
echo $(($(<"$ST/clock") + 1)) >"$ST/clock.$$"; mv "$ST/clock.$$" "$ST/clock"
exec /usr/bin/sleep 0.005
STUB
  cat >"$ST/bin/podman" <<'STUB'
#!/bin/bash
shift 2  # exec nvosd-mon
exec "$@"
STUB
  cat >"$ST/bin/rados" <<'STUB'
#!/bin/bash
echo "watcher= reply NOTIFY cookie"
STUB
  cat >"$ST/bin/rbd" <<'STUB'
#!/bin/bash
# An image or a snapshot is a file: what was imported, and a line for each different write.
# (What was imported need not end in a newline: the first write may stand in its last line.)
# ST/lost: writes are acknowledged and lost.
f() { echo "$ST/img/${1//\//_}"; }
a=(); for x in "$@"; do [[ $x == --rbd-cache=* ]] || a+=("$x"); done
set -- "${a[@]}"; l=$(f "${*: -1}")
case "$1 $2" in
  "info "*) echo "features: layering, exclusive-lock, object-map" ;;
  "create "*) : >"$(f "$2")" ;;
  "import "*) cp "$2" "$l" ;;
  "export "*) cat "$(f "$2")" ;;
  "bench "*)
    [[ $* == *"--io-type write"* ]] && echo "$(<"$ST/clock") $l" >>"$ST/writes"
    [[ $* != *"--io-type write"* || -f $ST/lost ]] || grep -aq "write $(<"$ST/clock")$" "$l" || echo "write $(<"$ST/clock")" >>"$l" ;;
  "diff "*) printf 'Offset Length Type\n0 4096 data\n' ;;
  "snap create") cp "${l%@*}" "$l" ;;
  "snap rollback") cp "$l" "${l%@*}" ;;
  "clone "*) cp "$(f "$2")" "$l" ;;
esac
exit 0
STUB
  chmod +x "$ST"/bin/*
  sed -i "s|/tmp|$ST/tmp|g; s/head -c 32M/head -c 32K/" "$R/scripts/m3-check.sh"
  PATH=$ST/bin:$PATH timeout 60 "$R/scripts/m3-check.sh" >"$ST/out" 2>&1; rc=$?
}
t_m3_writes_in_later_seconds() {
  m3; says "^ok   rbd snapshots"
  [[ $(grep -c m3snap "$ST/writes") == 2 ]] || no "writes to the image: $(cat "$ST/writes")"
  [[ -z $(grep -E 'm3snap|m3child' "$ST/writes" | cut -d' ' -f1 | uniq -d) ]] || no "two writes in one second: $(cat "$ST/writes")"
}
t_m3_lost_write() {
  touch "$ST/lost"
  m3; expect 1 "m3-check with writes that are lost"; says "^head did not change"; says "^FAIL rbd snapshots"
}

# ---- full-check.sh waysout ----
# A cluster of three OSDs that fills up, in $ST/world: `podman` for it, and test-cluster.sh. ST/stop_at: a pattern; at the
# first command like it the script gets TERM (ST/stop_with_ratio, ST/stop_with_option: not before that is set). ST/fails: commands that fail. ST/nv3_later: an object that is in nv3 from the
# second look on. ST/appears: "COMMAND:POOL", a pool that somebody else makes at the first such command. ST/df_late: the first report of the use of a full OSD is an old one.
world() {
  mkdir -p "$ST/bin"
  cat >"$ST/bin/podman" <<'STUB'
#!/usr/bin/python3 -I
import json, os, re, signal, sys, time
st, root, argv = os.environ["ST"], os.environ["R"], sys.argv[1:]
line = " ".join(argv)
open(st + "/calls", "a").write(line + "\n")
def text(name):
    try: return open(st + "/" + name).read().strip()
    except OSError: return ""
now = text("world")
at = (not os.path.exists(st + "/stop_with_option") or '"osd/class' in now) and (not os.path.exists(st + "/stop_with_ratio") or '"ratio": 0.96' in now)
if text("stop_at") and re.search(text("stop_at"), line) and at:
    os.unlink(st + "/stop_at"); open(st + "/stopped", "w").write(line)
    os.kill(int(text("fc.pid")), signal.SIGTERM); time.sleep(5)
if text("fails") and re.search(text("fails"), line): sys.exit(1)
w = json.load(open(st + "/world"))
if text("appears") and re.search(text("appears").split(":")[0], line):
    w["pools"][text("appears").split(":")[1]] = {"objects": "x"}; os.unlink(st + "/appears")
pools, away = w["pools"], [o for o in "012" if not os.path.exists(root + "/build/osd%s.pid" % o)]
many = any(n.endswith("-pgs") for n in pools)
full = lambda: w["use"] / 100 >= w["ratio"] or many
skips = any(c.endswith("osd_debug_skip_full_check_in_recovery true") for c in w["config"])
if not away and not many and (not full() or skips): w["missing"] = 0
def done(out="", rc=0):
    open(st + "/world.new", "w").write(json.dumps(w)); os.rename(st + "/world.new", st + "/world")
    if out: print(out)
    sys.exit(rc)
if argv[0] == "cp" or argv[2] == "rm": done()
prog, a = argv[2], argv[3:]
if prog == "rados":
    objects = pools[a[1]].get("objects", "")
    if text("nv3_later"): pools["nv3"]["objects"] = "late"
    done(objects)
if prog == "python3":  # full-fill.py POOL CMD ...
    if a[2] == "fill":
        kind = a[3]
        if full(): done("not one write was stored: the OSDs were full before", 1)
        if a[1].startswith("full-"): w["use"] = 96; done()
        count = int(a[5]) if len(a) > 5 else 1
        w["use"] += count * 4 / 2048 * 100 if kind == "data" else 0.6
        if away and kind == "small": w["missing"] += count
        done(rc=2)
    if a[2] == "delete": w["use"] = 5 if a[1].startswith("full-") else 50
    done()
say = " ".join(a)
if say == "osd crush class ls-osd nvosd": done("0\n1\n2")
if say == "osd pool ls": done("\n".join(pools))
if a[:3] == ["osd", "pool", "create"]:
    pools.setdefault(a[3], {"pg_num": a[4], "size": "3", "min_size": "2", "crush_rule": a[7], "pg_autoscale_mode": a[8].split("=")[1], "apps": []}); done()
if a[:3] == ["osd", "pool", "rm"]:
    del pools[a[3]]
    if a[3] == "waysout": w["use"], w["missing"] = 5, 0
    done()
if a[:3] == ["osd", "pool", "set"]: pools[a[3]][a[4]] = a[5]; done()
if a[:3] == ["osd", "pool", "get"]: done("%s: %s" % (a[4], pools[a[3]][a[4]])) if a[4] in pools[a[3]] else sys.exit(22)
if a[:4] == ["osd", "pool", "application", "get"]: done(json.dumps({n: {} for n in pools[a[4]]["apps"]}))
if a[:4] == ["osd", "pool", "application", "enable"]:
    if a[5] not in pools[a[4]]["apps"]: pools[a[4]]["apps"].append(a[5])
    done()
if a[0] == "osd" and a[1].startswith("set-"):
    w["ratios"][a[1]] = a[2]
    if a[1] == "set-full-ratio": w["ratio"] = float(a[2])
    done()
if a[0] == "config":
    w["config"] = [c for c in w["config"] if not c.startswith(" ".join(a[2:4]) + " ")] + ([" ".join(a[2:5])] if a[1] == "set" else []); done()
if say == "df -f json": done(json.dumps({"pools": [{"name": n, "stats": {"objects": p.get("counted", 0)}} for n, p in pools.items()]}))  # what was reported last
if say == "osd dump -f json":
    done(json.dumps({"pools": [dict({"pool_name": n, "pg_num": int(p.get("pg_num", 1)), "pg_placement_num": int(p.get("pg_num", 1)), "snap_seq": 0, "pool_snaps": [], "removed_snaps": "[]",
                                     "quota_max_bytes": 0, "options": {}, "tier_of": -1, "erasure_code_profile": "", "flags_names": "hashpspool,split_reads,supports_omap",
                                     "application_metadata": {x: {} for x in p.get("apps", [])}}, **p.get("dump", {})) for n, p in pools.items()]}))
use = w["use"]
if say == "osd df -f json" and full() and text("df_late"): os.unlink(st + "/df_late"); use = 94.9
if say == "osd df -f json": done(json.dumps({"nodes": [{"id": i, "kb": w["mib"] * 1024, "utilization": use} for i in range(3)]}))
if say == "health detail": done("HEALTH_ERR OSD_FULL" if full() else "HEALTH_OK")
if say == "pg stat": done("9 pgs: %d active+clean; 0 B data" % (8 if away or w["missing"] else 9))
if a[:2] == ["pg", "ls-by-pool"]: done(json.dumps({"pg_stats": [{"stat_sum": {"num_objects_degraded": w["missing"]}}]}) if "json" in a else "PG\n1.0 active")
if say == "pg dump pgs_brief": done("1.0 active+recovery_toofull" if w["missing"] and not away else "1.0 active+clean")
done()
STUB
  cat >"$R/scripts/test-cluster.sh" <<'STUB'
#!/bin/bash
cd "$(dirname "$0")/.."
echo "$*" >>"$ST/osds"
f=build/osd$2.pid
case $1 in
  nvosd-stop) [[ ! -f $f ]] || kill -9 "$(<"$f")"; rm -f "$f" ;;
  nvosd-start)
    [[ ! -f $f ]] || exit 1
    ls -l /proc/self/fd >>"$ST/fds"; setsid /usr/bin/sleep 300 >/dev/null 2>&1 &
    echo $! >"$f"; echo $! >>"$ST/procs"
    printf 'osd.%s listening on x, store y, %s core\ncannot store z: no room\n' "$2" "${CORES:-1}" >"build/osd$2.log" ;;
esac
STUB
  chmod +x "$ST/bin/podman" "$R/scripts/test-cluster.sh"
  local o
  for o in 0 1 2; do "$R/scripts/test-cluster.sh" nvosd-start $o; done
  NV3='{"pg_num": "48", "size": "2", "min_size": "1", "crush_rule": "other", "pg_autoscale_mode": "warn", "apps": ["rbd", "check"]}'
  echo "{\"use\": 5, \"missing\": 0, \"mib\": ${MIB:-2048}, \"ratio\": 0.95, \"config\": [], \"ratios\": {}, \"pools\": {\".mgr\": {}, \"nv3\": $NV3}}" >"$ST/world"
  : >"$ST/osds"
}
full_check() {
  { (echo "$BASHPID" >"$ST/fc.pid"; PATH=$ST/bin:$PATH exec timeout 100 "$R/scripts/full-check.sh" "$@") >"$ST/out" 2>&1; } 2>/dev/null
  rc=$?
}
pools_are() {  # JSON
  python3 -I - "$ST/world" "$1" <<'PY' || no "$2: the pools are $(cat "$ST/world")"
import json, sys
sys.exit(json.load(open(sys.argv[1]))["pools"] != json.loads(sys.argv[2]))
PY
}
as_before() {  # WHEN
  local o
  pools_are "{\".mgr\": {}, \"nv3\": $NV3}" "$1"
  grep -q '"config": \[\]' "$ST/world" || no "$1: left an option: $(cat "$ST/world")"
  for o in nearfull-ratio.*0.85 backfillfull-ratio.*0.90 full-ratio.*0.95; do
    grep -qE "\"set-${o%%.*}\": \"${o#*\*}\"" "$ST/world" || no "$1: the ratios: $(cat "$ST/world")"
  done
  for o in 0 1 2; do kill -0 "$(cat "$R/build/osd$o.pid")" 2>/dev/null || no "$1: osd.$o does not run"; done
}
untouched() {  # WHEN
  ! grep -E ' (pool (rm|create|set)|config|osd set-|cp|rm) ' "$ST/calls" || no "$1: it changed the cluster"
  [[ ! -s $ST/osds ]] || no "$1: it restarted OSDs"
}
t_full_waysout() {
  world; full_check waysout
  expect 0 "waysout"; says "a full ratio of 0.96"; says "recovery goes on with osd_debug_skip"; says "goes on with fewer PGs"; says "all checks passed"
  as_before "after a good run"
  ! grep -E " ([3-9]|[1-9][0-9]+) -> $ST/out" "$ST/fds" || no "an OSD keeps the script's output open"
  ! grep 'config set osd ' "$ST/calls" || no "the option was for BlueStore OSDs, too"
}
t_full_waysout_use_is_reported_late() {  # seen on a cluster: full, and 94.9% used
  world; echo x >"$ST/df_late"; full_check waysout; expect 0 "the map says full before the use does"
  [[ ! -f $ST/df_late ]] || no "never looked at the use"
}
stopped_at() {  # PATTERN [STEP]
  rm -f "$ST/stopped"
  world; echo "$1" >"$ST/stop_at"; full_check "${2:-waysout}"
  [[ -f $ST/stopped ]] || no "never came to '$1'"
  [[ $rc != 0 ]] || no "stopped at '$1': exit 0"
  as_before "stopped at '$1'"
}
t_full_waysout_stopped_removing_nv3() { stopped_at "pool rm nv3"; }
t_full_waysout_stopped_without_nv3() { stopped_at "pool create waysout "; }
t_full_waysout_stopped_with_an_osd_away() {
  stopped_at "waysout fill small 30"
  [[ -f $R/build/osd2-before-clean-up.log ]] || no "the log of the OSD is gone"
}
t_full_waysout_stopped_with_another_ratio() { touch "$ST/stop_with_ratio"; stopped_at "ls-by-pool waysout"; }
t_full_waysout_stopped_with_the_option() {
  touch "$ST/stop_with_option"; stopped_at "ls-by-pool waysout"
}
t_full_waysout_stopped_with_many_pgs() { stopped_at "pool create waysout-pgs"; stopped_at "pool rm waysout-pgs"; }
t_full_waysout_stopped_making_nv3() { stopped_at "pool set nv3 min_size"; }
# One thing cannot be put back: the others are all the same, and it says which one.
t_full_waysout_clean_up_fails() {
  world; echo "pool create waysout-pgs" >"$ST/stop_at"; echo "set-nearfull-ratio" >"$ST/fails"; full_check waysout
  expect 1 "a clean-up that fails"; says "FAIL not put back: ceph osd set-nearfull-ratio 0.85"
  pools_are "{\".mgr\": {}, \"nv3\": $NV3}" "clean-up without one ratio"
  grep -q '"config": \[\]' "$ST/world" || no "left an option: $(cat "$ST/world")"
  grep -q '"ratio": 0.95' "$ST/world" || no "left the full ratio: $(cat "$ST/world")"
}
t_full_waysout_cannot_make_nv3() {
  world; echo "pool create waysout-pgs" >"$ST/stop_at"; echo "pool create nv3" >"$ST/fails"; full_check waysout
  expect 1 "nv3 cannot be made"; says "FAIL not put back: make_nv3"; says "nv3 had .*: 48 2 1 other warn rbd check"
}
t_full_waysout_wrong_size() {
  local what
  for what in waysout all above; do
    CORES=8 world; : >"$ST/calls"; full_check $what; expect 1 "$what on 8 cores"; says "do not fit"; untouched "$what on 8 cores"
  done
  MIB=999 world; : >"$ST/calls"; full_check waysout; expect 1 "waysout on 999 MiB"; says "do not fit"; untouched "999 MiB"
  MIB=8192 CORES=8 world; : >"$ST/calls"; full_check waysout; expect 1 "waysout on 8 cores of 1 GiB"; untouched "8 cores of 1 GiB"
}
t_full_waysout_nv3_has_data() {
  world; sed -i 's/"nv3": {/"nv3": {"objects": "x", /' "$ST/world"; full_check waysout
  expect 1 "nv3 with an object"; says "nv3 is not empty"; untouched "nv3 with an object"
  world; echo "rados" >"$ST/fails"; full_check waysout
  expect 1 "nv3 that cannot be listed"; says "cannot tell if pool nv3 is empty"; untouched "nv3 that cannot be listed"
}
# An object that is only left in a snapshot is not in `rados ls`.
t_full_waysout_nv3_counts_objects() {
  world; sed -i 's/"nv3": {/"nv3": {"counted": 1, /' "$ST/world"; full_check waysout
  expect 1 "nv3 with an object by ceph df"; says "nv3 is not empty by ceph df"; untouched "nv3 with an object by ceph df"
}
# What make_nv3() would not make again.
t_full_waysout_nv3_has_more() {
  local more
  for more in '"snap_seq": 3' '"pool_snaps": [{"snapid": 1, "name": "s"}]' '"removed_snaps": "[1~1]"' '"quota_max_bytes": 1000' '"quota_max_objects": 5' \
    '"options": {"compression_mode": "aggressive"}' '"erasure_code_profile": "k2m1"' '"tier_of": 4' '"pg_placement_num": 8' \
    '"flags_names": "hashpspool,nodelete"' '"application_metadata": {"rbd": {"k": "v"}}'; do
    world; sed -i "s/\"nv3\": {/\"nv3\": {\"dump\": {${more//\//\\/}}, /" "$ST/world"; full_check waysout
    expect 1 "nv3 with $more"; says "this would be lost: "; untouched "nv3 with $more"
  done
  says "metadata of application rbd"
  world; echo "osd dump" >"$ST/fails"; full_check waysout
  expect 1 "a map that cannot be had"; says "cannot tell what pool nv3 has"; untouched "a map that cannot be had"
}
# The older steps put back the same: stopped with an OSD away, with the full ratios down, and with many PGs.
t_full_toofull_stopped() { stopped_at "toofull fill mid" toofull; stopped_at "set-full-ratio 0.01" toofull; }
t_full_noroom_stopped() { stopped_at "noroom touch" noroom; }
t_full_above_stopped() { stopped_at "above fill small" above; stopped_at "pg dump" above; }
# A pool of that name that was there is not the script's to remove.
t_full_pool_is_there() {
  local p what
  for what in toofull:toofull noroom:noroom above:above above-pgs:above waysout:waysout waysout-pgs:waysout full-order:order full-tiny:tiny; do
    p=${what%:*}
    world; sed -i "s/\"nv3\": {/\"$p\": {\"objects\": \"x\"}, &/" "$ST/world"; full_check "${what#*:}"
    expect 1 "pool $p is there"; says "pool $p is there already"
    untouched "pool $p is there"
    pools_are "{\".mgr\": {}, \"$p\": {\"objects\": \"x\"}, \"nv3\": $NV3}" "pool $p was there"
  done
}
# Made by somebody else after the start: it stays, too.
t_full_pool_comes_later() {
  world; echo "health detail:toofull" >"$ST/appears"; full_check toofull
  [[ ! -f $ST/appears ]] || no "the pool never came"
  expect 1 "a pool toofull that came later"; says "pool toofull is there already"
  pools_are "{\".mgr\": {}, \"toofull\": {\"objects\": \"x\"}, \"nv3\": $NV3}" "a pool toofull that came later"
}
# Stopped when the pool has just gone: the list of what was acked in it goes, too. (A next run would miss its objects.)
t_full_stopped_when_the_pool_is_gone() {
  stopped_at "pool rm full-tiny" tiny
  ! grep -q "^FAIL" "$ST/out" || no "it ended before it was stopped: $(cat "$ST/out")"
  grep -q "rm -f /tmp/full-full-tiny.json" "$ST/calls" || no "/tmp/full-full-tiny.json is left"
}
t_full_fill_stopped() { stopped_at "full-tiny churn" tiny; stopped_at "full-tiny verify" tiny; }
t_full_order_stopped() { stopped_at "full-order order" order; }
t_full_waysout_nv3_gets_data() {  # after the first look
  world; touch "$ST/nv3_later"; echo x >"$ST/nv3_later"; full_check waysout
  expect 1 "nv3 gets an object"; says "nv3 is not empty"
  ! grep "pool rm nv3" "$ST/calls" || no "removed nv3 with the object"
}
t_full_waysout_another_pool_nv30() {
  world; sed -i 's/"nv3": {/"nv30": {"objects": "x", /' "$ST/world"; full_check waysout; expect 0 "a pool nv30, and no nv3"
  ! grep -E "pool (rm|create) nv3" "$ST/calls" || no "removed or made nv3"
  grep -q '"nv30": {"objects": "x"' "$ST/world" || no "nv30 changed: $(cat "$ST/world")"
}

# ---- slow-ops-check.sh ----
# Three OSDs with one PG (osd.0 is its primary), in $ST/slow: `podman`, and test-cluster.sh. What an OSD's I/O does is in the
# file that it was started with; nothing takes that long here, the records only say so. They look as those of src/osd/op_history.cc.
# ST/stop_at: a pattern; at the first command like it the script gets TERM. ST/without: events that no record has.
slow_world() {
  mkdir -p "$ST/bin" "$ST/tmp" "$ST/slow"
  rm -f "$ST/slow"/*
  cat >"$ST/bin/podman" <<'STUB'
#!/usr/bin/python3 -I
import fcntl, json, os, re, signal, sys, time
st, argv = os.environ["ST"], sys.argv[1:]
line = " ".join(argv)
def text(name):
    try: return open(st + "/" + name).read().strip()
    except OSError: return ""
with open(st + "/calls", "a") as f: f.write(line + "\n")
if text("stop_at") and re.search(text("stop_at"), line):
    os.rename(st + "/stop_at", st + "/stopped")
    os.kill(int(text("slow.pid")), signal.SIGTERM); time.sleep(0.5)
class World:  # one command at a time
    def __enter__(self):
        self.lock = open(st + "/slow/lock", "w"); fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.w = json.loads(text("slow/world") or '{"pools": {}, "config": {}, "ops": [], "n": 0}')
        if os.path.exists(st + "/slow/new_start"): os.unlink(st + "/slow/new_start"); self.w["ops"] = []  # the history was in memory
        return self.w
    def __exit__(self, *_):
        with open(st + "/slow/new", "w") as f: json.dump(self.w, f)
        os.rename(st + "/slow/new", st + "/slow/world"); self.lock.close()
def io(osd):  # what its writes do
    return open(text("slow/io%d" % osd)).read().strip() if text("slow/io%d" % osd) else ""
def delay(osd): return int((re.search(r"delay=(\d+)", io(osd)) or [0, 0])[1]) / 1000
def record(osd, o):  # as dump_op()
    ev, at = [], 0.0
    def add(what, t):
        nonlocal at
        if not (text("without") and re.search(text("without"), what)): ev.append({"event": what, "time": "x", "duration": round(t - at, 6)}); at = t
    own = o["delay"][osd]
    add("initiated", 0)
    if osd == 0: add("reached_pg", 0)
    add("started", 0)
    if osd == 0: add("sub_op_sent", 0)
    add("store: commit began", 0)
    if o["log"] and osd == 0: add("store: waiting, log_wait", 0)
    for x in ("applied", "written", "durable"): add("store: " + x, own)
    add("op_commit", own)
    if osd == 0:
        for d, r in sorted((o["delay"][r], r) for r in (1, 2)):
            if o["done"] or "hold" not in io(r): add("sub_op_commit_rec from osd.%d" % r, max(d, at))
    if o["done"]: add("commit_sent", at)
    name = "1.0 1:4a5f0b1c:::%s:head" % o["name"]
    tags = [{"tag": "log_wait", "count": 1, "duration": own}] if o["log"] and osd == 0 and not text("without") else []
    return {"description": ("osd_op(%s %s [writefull 0~4096] e9)" if osd == 0 else "osd_repop(%s %s e9)") % (o["id"], name), "initiated_at": "x", "age": 1.0,
            "duration": at, "continuous": False, "type_data": {"flag_point": ev[-1]["event"] if ev else "", "events": ev, "tags": tags}}
def took(osd, o): return max(o["delay"]) if osd == 0 else o["delay"][osd]
if argv[0] == "cp": sys.exit()
prog, a = argv[2], argv[3:]
if prog == "pkill":
    clients = [n for n in os.listdir(st + "/slow") if n.startswith("client")]
    for n in clients:
        os.unlink(st + "/slow/" + n)
        try: os.kill(int(n[6:]), signal.SIGKILL)
        except OSError: pass
    sys.exit(not clients)
if prog == "python3":  # -I slow-ops-check.py POOL WHAT ARG
    signal.signal(signal.SIGTERM, signal.SIG_IGN)  # who called podman is ended, not what runs in the container
    open(st + "/slow/client%d" % os.getpid(), "w")
    pool, what, arg = a[2:5]
    def write(name, log=False):
        with World() as w:
            if pool not in w["pools"]: sys.exit("no pool " + pool)
            w["n"] += 1
            tracked = w["config"].get("osd_enable_op_tracker") != "false"
            o = {"id": "client.4.0:%d" % w["n"], "name": name, "delay": [delay(i) for i in range(3)], "log": log, "done": False}
            if tracked: w["ops"].append(o)
        while any("hold" in io(i) for i in range(3)): time.sleep(0.005)
        with World() as w:
            for x in w["ops"]: x["done"] = x["done"] or x["id"] == o["id"]
    if what == "put": write(arg)
    else:
        for i in range(6): write("omap-%d" % i, delay(0) > 0 and i > 3); time.sleep(0.05)
        if not text("without"): time.sleep(20)
    sys.exit()
say = " ".join(a)
with World() as w:
    out = ""
    if say == "osd crush class ls-osd nvosd": out = "0\n1" if os.path.exists(st + "/two_osds") else "0\n1\n2"
    elif say == "config dump": out = "\n".join(["WHO MASK LEVEL OPTION VALUE RO"] + ["osd advanced %s %s" % x for x in w["config"].items()])
    elif a[:3] == ["config", "set", "osd"]: w["config"][a[3]] = a[4]
    elif a[:3] == ["config", "rm", "osd"]: w["config"].pop(a[3], None)
    elif a[:3] == ["osd", "pool", "create"]: w["pools"][a[3]] = {}
    elif a[:3] == ["osd", "pool", "rm"]:
        if not w["pools"].pop(a[3], None) is not None: sys.exit(2)
    elif a[:3] == ["osd", "pool", "set"]: w["pools"][a[3]][a[4]] = a[5]
    elif a[:2] == ["pg", "ls-by-pool"]: out = json.dumps({"pg_stats": [{"state": "active+clean", "acting": [0, 1, 2], "acting_primary": 0}]})
    elif a[0] == "tell":
        osd, how = int(a[1][4:]), a[2]
        if not os.path.exists(st + "/slow/runs%d" % osd): sys.exit("osd.%d does not run" % osd)
        if w["config"].get("osd_enable_op_tracker") == "false":
            print('Error EINVAL: ... Please enable "osd_enable_op_tracker", and ...', file=sys.stderr); sys.exit(22)
        limit = float(w["config"].get("osd_op_history_slow_op_threshold", 10))
        done = [o for o in w["ops"] if o["done"]][-20:]
        if how == "dump_ops_in_flight":
            ops = [record(osd, o) for o in w["ops"] if not o["done"]]; out = json.dumps({"ops": ops, "num_ops": len(ops)})
        elif how == "dump_historic_slow_ops":
            out = json.dumps({"num to keep": 20, "threshold to keep": limit, "Ops": [record(osd, o) for o in done if took(osd, o) >= limit]})
        else:
            if how.endswith("_by_duration"): done.sort(key=lambda o: -took(osd, o))
            out = json.dumps({"size": 20, "duration": 600, "ops": [record(osd, o) for o in done]})
    else: sys.exit("the stub does not know: " + say)
if out: print(out)
STUB
  cat >"$R/scripts/test-cluster.sh" <<'STUB'
#!/bin/bash
case $1 in
  nvosd-stop) rm -f "$ST/slow/runs$2" "$ST/slow/io$2" ;;
  nvosd-start)
    [[ ! -f $ST/slow/runs$2 ]] || exit 1
    [[ ${3:-} != --inject-hung-io ]] || echo "$4" >"$ST/slow/io$2"
    touch "$ST/slow/runs$2" "$ST/slow/new_start" ;;
  *) exit 1 ;;
esac
STUB
  chmod +x "$ST/bin/podman" "$R/scripts/test-cluster.sh"
  local o
  for o in 0 1 2; do "$R/scripts/test-cluster.sh" nvosd-start $o; done
}
slow_ops() {
  { (echo "$BASHPID" >"$ST/slow.pid"; PATH=$ST/bin:$PATH TMPDIR=$ST/tmp NO_CRASH=1 exec timeout --foreground 100 "$R/scripts/slow-ops-check.sh" "$@") >"$ST/out" 2>&1; } 2>/dev/null
  rc=$?
}
slow_as_before() {  # WHEN
  local o
  python3 -I -c 'import json, sys; w = json.load(open(sys.argv[1])); sys.exit(bool(w["pools"] or w["config"]))' "$ST/slow/world" ||
    no "$1: left a pool or an option: $(head -c 300 "$ST/slow/world")"
  for o in 0 1 2; do
    [[ -f $ST/slow/runs$o ]] || no "$1: osd.$o does not run"
    [[ ! -f $ST/slow/io$o ]] || no "$1: osd.$o still takes its I/O's faults from a file"
  done
  [[ -z $(ls "$ST/tmp") ]] || no "$1: left $(ls "$ST/tmp")"
  for o in {1..100}; do pgrep -f "$ST/bin/podman" >/dev/null || return 0; /usr/bin/sleep 0.02; done  # (the one that sent TERM ends by itself)
  no "$1: a client still runs"
}
t_slow_ops() {
  local step
  slow_world; slow_ops
  expect 0 "slow-ops-check"; says "^slow-ops-check: passed"
  for step in usual replica flight log options; do says "^ok   $step: "; done
  slow_as_before "after a good run"
  slow_ops flight; expect 0 "one step"; [[ $(grep -c '^ok ' "$ST/out") == 1 ]] || no "more than one step ran"
  : >"$ST/calls"; slow_ops flihgt; expect 2 "a step that there is not"; [[ ! -s $ST/calls ]] || no "it began all the same"
}
t_slow_ops_stopped() {
  local at step
  for at in ":pool set nvslow min_size" ":put late" ":put held" "flight:dump_ops_in_flight" ":omap 150" "log:dump_historic_ops_by" \
            ":dump_historic_slow_ops" ":put unseen"; do
    step=${at%%:*} at=${at#*:}
    slow_world; rm -f "$ST/stopped"; echo "$at" >"$ST/stop_at"; slow_ops $step
    [[ -f $ST/stopped ]] || no "never came to '$at'"
    [[ $rc != 0 ]] || no "stopped at '$at': exit 0"
    ! grep -q "passed" "$ST/out" || no "stopped at '$at': says that it passed"
    slow_as_before "stopped at '$at'"
  done
}
t_slow_ops_missing_events() {  # each step sees that its events are not there
  local x
  for x in "usual:sub_op_commit_rec" "usual:store: durable" "replica:sub_op_commit_rec" "flight:sub_op_sent" "log:log_wait"; do
    slow_world; echo "${x#*:}" >"$ST/without"; slow_ops "${x%%:*}"
    expect 1 "${x%%:*} without '${x#*:}'"; says "^FAIL ${x%%:*}: "
    slow_as_before "${x%%:*} without '${x#*:}'"
    rm "$ST/without"
  done
}
t_slow_ops_an_option_is_set() {  # by somebody else: it stays, and nothing is begun
  slow_world; echo '{"pools": {}, "config": {"osd_enable_op_tracker": "true"}, "ops": [], "n": 0}' >"$ST/slow/world"
  slow_ops; expect 1 "an option that is set already"; says "^FAIL these are set already"
  grep -q '"osd_enable_op_tracker": "true"' "$ST/slow/world" || no "it is gone"
  ! grep -qE "pool|config (set|rm)" "$ST/calls" || no "it began all the same"
  [[ -z $(ls "$ST/tmp") ]] || no "left $(ls "$ST/tmp")"
  slow_world; touch "$ST/two_osds"; slow_ops; expect 1 "two OSDs"; says "^FAIL need exactly 3"
  slow_as_before "with two OSDs"
}

run_case() {
  fresh "$1"
  "$1"
  [[ $bad == 0 ]] && echo "ok   ${1#t_}" || echo "FAIL ${1#t_}"
}
# shellcheck disable=SC2046,SC2068
for f in ${@:-$(compgen -A function t_)}; do
  f=t_${f#t_}
  declare -F "$f" >/dev/null || { echo "no case ${f#t_}"; exit 2; }
  while (($(jobs -pr | wc -l) >= 4)); do wait -n; done
  run_case "$f" >"$top/$f.log" 2>&1 &
  cases+=("$f")
done
wait
for f in "${cases[@]}"; do
  cat "$top/$f.log"
  [[ $(tail -n 1 "$top/$f.log") == "ok   ${f#t_}" ]] || failed=$((failed + 1))
done
echo "${#cases[@]} cases, $failed failed"
[[ $failed == 0 && ${#cases[@]} -gt 0 ]]
