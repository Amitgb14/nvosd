#!/usr/bin/env bash
# M3 live check: RBD on nvosd OSDs through Ceph's stock cls_rbd/cls_lock.
#   scripts/m3-check.sh [POOL]   (default nvrbd; the pool must exist, on nvosd OSDs)
# Checks: pool init, image create/info/resize, 4K writes and reads with
# exclusive-lock + object-map, object-map check, two writers on one image
# (lock handoff over watch/notify), random data round trip, rados watch/notify.
set -euo pipefail
POOL=${1:-nvrbd}
R() { timeout 300 podman exec nvosd-mon "$@"; }
ok() { echo "ok   $*"; }
fail() { echo "FAIL $*"; exit 1; }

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

R rbd rm "$POOL/m3img" >/dev/null 2>&1
R rbd rm "$POOL/m3imp" >/dev/null 2>&1
ok "rbd rm"
echo "M3 check passed"
