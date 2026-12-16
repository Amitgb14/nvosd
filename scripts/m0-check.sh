#!/usr/bin/env bash
# M0 acceptance check for nvosd-probe.
#
# 1. offline: build an OSDMap with Ceph's official osdmaptool/crushtool (from
#    the release container image: 12 OSDs, 4 hosts, 2 racks, size 3, one
#    OSD out) and compare every PG's acting set with nvosd-probe's.
# 2. live (if CEPH_CONF is set): fetch the map from the monitors over msgr2 +
#    cephx and compare N random objects with `ceph osd map`.
#
# Env: IMAGE (default quay.io/ceph/ceph:v21.2.0), RT (podman), N (50),
#      POOL (live pool, default: first pool), CEPH (command running `ceph`,
#      default: `ceph`; with localceph: "$HOME/workspace/localceph/localceph.sh ceph").
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
probe=${PROBE:-$root/build/nvosd/tools/probe/nvosd-probe}
IMAGE=${IMAGE:-quay.io/ceph/ceph:v21.2.0}
RT=${RT:-podman}
N=${N:-50}
fail=0
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

ceph_tool() {  # run an official Ceph tool from the image, $work mounted at /w
  local tool=$1; shift
  "$RT" run --rm -v "$work:/w:z" --entrypoint "$tool" "$IMAGE" "$@" 2>/dev/null
}

echo "== offline: PG placement vs official osdmaptool ($IMAGE)"
ceph_tool crushtool --build --num_osds 12 \
  host straw2 3 rack straw2 2 root straw2 0 -o /w/crush >/dev/null
ceph_tool osdmaptool /w/map --createsimple 12 --with-default-pool \
  --pg_bits 7 --osd_pool_default_size 3 --clobber >/dev/null
ceph_tool osdmaptool /w/map --import-crush /w/crush >/dev/null
# osdmaptool applies --mark-* in memory only (one --mark-out per call), so
# both tools get the same flags.
ceph_tool osdmaptool /w/map --mark-up-in --mark-out 4 --test-map-pgs-dump --pool 1 \
  | grep -P '^\d+\.[0-9a-f]+\t' >"$work/want"
"$probe" --no-mon-config --osdmap "$work/map" --mark-up-in --mark-out 4 \
  --pool rbd --dump-pgs >"$work/got"
n=$(wc -l <"$work/want")
if ((n > 0)) && diff -u "$work/want" "$work/got" >"$work/diff"; then
  echo "ok: $n PGs identical"
else
  echo "FAIL: placement differs (or no PGs)"; head -20 "$work/diff"; fail=1
fi

if [[ -n ${CEPH_CONF:-} ]]; then
  CEPH=${CEPH:-ceph}
  POOL=${POOL:-$($CEPH osd pool ls | head -1)}
  echo "== live: $N objects in pool '$POOL' vs ceph osd map"
  "$probe" --pool "$POOL" --random "$N" >"$work/live"
  bad=0
  while read -r line; do
    obj=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["objname"])' "$line")
    ref=$($CEPH osd map "$POOL" "$obj" -f json)
    if ! python3 - "$line" "$ref" <<'PY'
import json, sys
a, b = json.loads(sys.argv[1]), json.loads(sys.argv[2])
keys = ["epoch", "pool_id", "raw_pgid", "pgid", "up", "up_primary",
        "acting", "acting_primary"]
diff = {k: (a.get(k), b.get(k)) for k in keys if a.get(k) != b.get(k)}
if diff:
    print("  differs:", a["objname"], diff)
    sys.exit(1)
PY
    then bad=$((bad + 1)); fi
  done <"$work/live"
  if ((bad == 0)); then echo "ok: $N objects identical"; else echo "FAIL: $bad of $N differ"; fail=1; fi
else
  echo "== live: skipped (set CEPH_CONF and CEPH_KEYRING)"
fi
exit $fail
