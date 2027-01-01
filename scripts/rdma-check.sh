#!/usr/bin/env bash
# Reads into the client's memory (docs/DESIGN.md, "Reads into the client's memory"), over
# libfabric's tcp provider: no RDMA card is needed. Every read is compared. Needs a build with
# -DNVOSD_RDMA=ON and a test cluster with 3 nvosd OSDs and pool nv3 (scripts/quickstart.sh).
# Restarts the OSDs, and leaves them without --rdma.
#   pushed   reads of 4 MiB and 1 MiB land there; those of 64 KiB come in the reply
#   off      OSDs without --rdma: asked for, but in the reply
#   killed   an OSD is killed while they run: every read ends, and has the right data
#   scripts/rdma-check.sh
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
bench=build/nvosd/tools/bench/nvosd-bench tc=scripts/test-cluster.sh D=${NVOSD_CLUSTER:-build/cluster}
admin=(-c "$D/etc/ceph.conf" -n client.admin -k "$D/etc/ceph.client.admin.keyring")
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
out=$(mktemp)
trap 'rm -f "$out"' EXIT
OSDS=(0 1 2)
restart() {  # with these options
  local o
  for o in "${OSDS[@]}"; do $tc nvosd-stop "$o" >/dev/null; $tc nvosd-start "$o" "$@" >"$out" || { cat "$out"; fail "osd.$o did not start"; }; done
  clean
}
clean() {
  for _ in $(seq 60); do
    [[ $($tc ceph pg stat 2>/dev/null) =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && return 0
    sleep 1
  done
  $tc ceph pg stat; fail "the PGs are not clean"
}
reads() {  # reads OPTIONS...: sets n (reads that asked for it and others) and landed
  timeout 100 $bench "${admin[@]}" --pool nv3 --read --rdma tcp --rdma-addr 127.0.0.1 --objects 16 --verify "$@" >"$out" 2>&1 ||
    { cat "$out"; fail "nvosd-bench $*"; }
  grep -E "^(usual|rdma) |^client: [0-9]+ reads" "$out"
  read -r n landed < <(sed -nE 's/^client: ([0-9]+) reads, ([0-9]+) written.*/\1 \2/p' "$out")
}

restart --rdma tcp
reads --fill --bs 4194304 --qd 4 --mode rdma --rounds 1 --seconds 3 --warm 1
((n > 0 && landed == n)) || fail "4 MiB: $landed of $n landed"
reads --bs 1048576 --qd 8 --mode rdma --rounds 1 --seconds 3 --warm 1
((n > 0 && landed == n)) || fail "1 MiB: $landed of $n landed"
reads --bs 65536 --qd 8 --mode rdma --rounds 1 --seconds 2 --warm 0
((n > 0 && landed == 0)) || fail "64 KiB: $landed of $n landed"
ok "pushed"

reads --bs 4194304 --qd 4 --mode rdma --rounds 1 --seconds 15 --warm 0 & w=$!
sleep 4
kill -9 "$(cat build/osd1.pid)"; rm -f build/osd1.pid
sleep 3
$tc nvosd-start 1 --rdma tcp >/dev/null || fail "osd.1 did not start again"
wait $w || fail "reads while an OSD was killed"
clean
ok "killed"

for o in "${OSDS[@]}"; do $tc nvosd-stop "$o" | grep -oE "reads into clients' memory.*" || fail "osd.$o says nothing of them"; done
restart
reads --bs 4194304 --qd 4 --mode rdma --rounds 1 --seconds 2 --warm 0
((n > 0 && landed == 0)) || fail "without --rdma: $landed of $n landed"
ok "off"
