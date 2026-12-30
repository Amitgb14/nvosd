#!/usr/bin/env bash
# How long a client waits when its PG gets another primary and the old one stays up, on
# the test cluster's three nvosd OSDs (#14). 16 clients write while six PGs move to
# another OSD, as the balancer moves them (upmap), and back, twice. About a minute.
#   scripts/map-wait.sh [SECONDS after each change (14)]
set -euo pipefail
cd "$(dirname "$0")/.."
POOL=nvmapwait SECS=${1:-14}
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
fail() { echo "FAIL $*"; exit 1; }
read -r -a OSDS <<<"$(c osd crush class ls-osd nvosd | tr '\n' ' ')"
[[ ${#OSDS[@]} == 3 ]] || fail "need exactly 3 nvosd OSDs (found: ${OSDS[*]:-none})"
trap 'c osd pool rm $POOL $POOL --yes-i-really-really-mean-it >/dev/null 2>&1 || true' EXIT
c osd pool create $POOL 32 32 replicated nv --autoscale-mode=off >/dev/null 2>&1
c osd pool set $POOL size 2 >/dev/null 2>&1
for _ in $(seq 60); do [[ $(c pg ls-by-pool $POOL 2>/dev/null | grep -c 'active+clean') == 32 ]] && break; sleep 1; done
podman cp scripts/map-wait.py nvosd-mon:/tmp/map-wait.py >/dev/null
podman exec nvosd-mon python3 /tmp/map-wait.py $POOL "$SECS" "${OSDS[@]}"
