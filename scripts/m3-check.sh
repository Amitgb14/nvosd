#!/usr/bin/env bash
# M3 live check: RBD on nvosd OSDs through Ceph's stock cls_rbd/cls_lock.
#   scripts/m3-check.sh [POOL [SNAPPOOL]]   (defaults nvrbd, nvsnap; both must
#   exist on nvosd OSDs; SNAPPOOL is used for pool snapshots, so not an RBD pool)
# Checks: pool init, image create/info/resize, 4K writes and reads with
# exclusive-lock + object-map, object-map check, two writers on one image
# (lock handoff over watch/notify), random data round trip, rados watch/notify,
# RBD snapshots (snapshot reads, diff, rollback, protect/clone/flatten, trim),
# pool snapshots (reads at a snap, delete with clones, rollback, trim).
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
POOL=${1:-nvrbd}
SNAPPOOL=${2:-nvsnap}
R() { timeout 300 podman exec nvosd-mon "$@"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; exit 1; }

for p in "$POOL" "$SNAPPOOL"; do  # (nvosd cannot follow a change of pg_num: ops would hang, #15)
  m=$(R ceph osd pool get "$p" pg_autoscale_mode) || fail "no pool $p"
  [[ $m != *": on"* ]] || fail "the autoscaler of pool $p is on: ceph osd pool set $p pg_autoscale_mode off"
done
R rbd pool init "$POOL" || fail "rbd pool init"
R rbd rm "$POOL/m3img" >/dev/null 2>&1 || true
R rbd create "$POOL/m3img" --size 256M || fail "rbd create"
R rbd info "$POOL/m3img" | grep "exclusive-lock, object-map" >/dev/null || fail "rbd info"
ok "pool init, create, info"

b=(rbd bench --rbd-cache=false --io-size 4K --io-pattern rand)
R "${b[@]}" --io-type write --io-threads 1 --io-total 8M "$POOL/m3img" >/dev/null || fail "write bench"
R "${b[@]}" --io-type read --io-threads 16 --io-total 8M "$POOL/m3img" >/dev/null || fail "read bench"
R rbd object-map check "$POOL/m3img" >/dev/null 2>&1 || fail "object-map check"
ok "4K writes, reads, object-map check"

R "${b[@]}" --io-type write --io-threads 1 --io-total 2M "$POOL/m3img" >/dev/null &
R "${b[@]}" --io-type write --io-threads 1 --io-total 2M "$POOL/m3img" >/dev/null || fail "second writer"
wait $! || fail "first writer"
ok "two writers (exclusive-lock handoff)"

R sh -c "head -c 32M /dev/urandom > /tmp/m3.bin
  rbd rm $POOL/m3imp >/dev/null 2>&1 || true
  rbd import --rbd-cache=false /tmp/m3.bin $POOL/m3imp >/dev/null 2>&1
  a=\$(sha256sum < /tmp/m3.bin); b=\$(rbd export --rbd-cache=false $POOL/m3imp - 2>/dev/null | sha256sum)
  rm -f /tmp/m3.bin; [ \"\$a\" = \"\$b\" ]" || fail "import/export round trip"
R rbd resize --size 64M --allow-shrink "$POOL/m3imp" >/dev/null 2>&1 || fail "resize"
ok "random data round trip, resize"

R rados -p "$POOL" put m3watch /etc/hostname
timeout 30 podman exec nvosd-mon sh -c "sleep 6 | rados -p $POOL watch m3watch" >/tmp/m3-watch.$$ 2>&1 &
sleep 3
R rados -p "$POOL" listwatchers m3watch | grep watcher= >/dev/null || fail "listwatchers"
R rados -p "$POOL" notify m3watch m3hello | grep reply >/dev/null || fail "notify reply"
wait || true
grep -q "NOTIFY cookie" /tmp/m3-watch.$$ || fail "watcher did not get the notify"
rm -f /tmp/m3-watch.$$
ok "watch, listwatchers, notify"

# RBD snapshots. Each sub-check prints its name on failure.
queue_empty() {  # the monitor pruned every removed snapshot of pool $1
  for _ in $(seq 30); do
    R ceph osd pool ls detail | grep -A2 "'$1'" | grep -q removed_snaps_queue || return 0
    sleep 1
  done
  return 1
}
# rbd bench seeds its offsets and its data with time() in whole seconds: two runs
# in one second write the same. So w() begins in a later second than what came
# before it.
R sh -c "set -e; cd /tmp; head -c 32M /dev/urandom > m3s.bin
  for i in m3snap m3child; do rbd rm $POOL/\$i >/dev/null 2>&1 || true; done
  rbd import --rbd-cache=false m3s.bin $POOL/m3snap >/dev/null 2>&1
  rbd snap create $POOL/m3snap@a >/dev/null 2>&1
  w() { s=\$(date +%s); while [ \$(date +%s) = \$s ]; do sleep 0.1; done
    rbd bench --rbd-cache=false --io-type write --io-size 4K --io-threads 4 --io-total \$2 --io-pattern rand \$1 >/dev/null 2>&1; }
  sum() { rbd export --rbd-cache=false \$1 - 2>/dev/null | sha256sum; }
  w $POOL/m3snap 4M
  rbd snap create $POOL/m3snap@b >/dev/null 2>&1; B=\$(sum $POOL/m3snap)
  w $POOL/m3snap 4M
  O=\$(sha256sum < m3s.bin)
  [ \"\$(sum $POOL/m3snap@a)\" = \"\$O\" ] || { echo 'snapshot a != original'; exit 1; }
  [ \"\$(sum $POOL/m3snap@b)\" = \"\$B\" ] || { echo 'snapshot b changed'; exit 1; }
  [ \"\$(sum $POOL/m3snap)\" != \"\$B\" ] || { echo 'head did not change'; exit 1; }
  [ \$(rbd diff --from-snap b $POOL/m3snap | wc -l) -gt 1 ] || { echo 'rbd diff empty'; exit 1; }
  rbd snap protect $POOL/m3snap@a
  rbd clone $POOL/m3snap@a $POOL/m3child
  [ \"\$(sum $POOL/m3child)\" = \"\$O\" ] || { echo 'clone != parent snapshot'; exit 1; }
  w $POOL/m3child 2M
  [ \"\$(sum $POOL/m3snap@a)\" = \"\$O\" ] || { echo 'child write changed the parent'; exit 1; }
  C=\$(sum $POOL/m3child); rbd flatten $POOL/m3child >/dev/null 2>&1
  [ \"\$(sum $POOL/m3child)\" = \"\$C\" ] || { echo 'flatten changed data'; exit 1; }
  rbd snap rm $POOL/m3snap@b >/dev/null 2>&1
  rbd snap rollback $POOL/m3snap@a >/dev/null 2>&1
  [ \"\$(sum $POOL/m3snap)\" = \"\$O\" ] || { echo 'rollback'; exit 1; }
  rbd object-map check $POOL/m3snap >/dev/null 2>&1 || { echo 'object-map check'; exit 1; }
  rbd snap unprotect $POOL/m3snap@a; rbd snap rm $POOL/m3snap@a >/dev/null 2>&1
  rm -f m3s.bin" || fail "rbd snapshots"
queue_empty "$POOL" || fail "removed rbd snapshots not trimmed"
ok "rbd snapshots: reads, diff, protect/clone/flatten, rollback, trim"

R sh -c "set -e; cd /tmp; P='rados -p $SNAPPOOL'
  echo one > m3a; echo second > m3b; echo three > m3c
  at() { \$P -s m3s1 get \$1 m3out >/dev/null 2>&1 && cat m3out; }  # -s prints to stdout
  \$P rmsnap m3s1 >/dev/null 2>&1 || true  # from an earlier failed run
  for o in m3o m3gone m3new; do \$P rm \$o >/dev/null 2>&1 || true; done
  \$P put m3o m3a; \$P put m3gone m3a
  \$P mksnap m3s1 >/dev/null; \$P put m3o m3b; \$P rm m3gone
  [ \"\$(at m3o)\" = one ] || { echo 'read at snapshot'; exit 1; }
  [ \"\$(\$P get m3o -)\" = second ] || { echo 'head'; exit 1; }
  [ \"\$(at m3gone)\" = one ] || { echo 'deleted object at snapshot'; exit 1; }
  ! \$P get m3gone - >/dev/null 2>&1 || { echo 'deleted head readable'; exit 1; }
  ! \$P ls | grep -qx m3gone || { echo 'whiteout listed'; exit 1; }
  \$P put m3new m3c
  ! at m3new >/dev/null || { echo 'new object visible at older snapshot'; exit 1; }
  \$P rollback m3o m3s1 >/dev/null
  [ \"\$(\$P get m3o -)\" = one ] || { echo 'rollback'; exit 1; }
  \$P rmsnap m3s1 >/dev/null
  rm -f m3a m3b m3c m3out" || fail "pool snapshots"
queue_empty "$SNAPPOOL" || fail "removed pool snapshots not trimmed"
[ "$(R rados -p "$SNAPPOOL" listsnaps m3o | grep -cv '^head\|^cloneid\|seq:')" = 0 ] || fail "clones left after trim"
ok "pool snapshots: reads, whiteout, rollback, trim"

R rbd rm "$POOL/m3img" >/dev/null 2>&1
R rbd rm "$POOL/m3imp" >/dev/null 2>&1
R rbd rm "$POOL/m3snap" >/dev/null 2>&1
R rbd rm "$POOL/m3child" >/dev/null 2>&1
ok "rbd rm"
echo "M3 check passed"
