#!/usr/bin/env bash
# Build Ceph with the nvstore backend (docs/NVSTORE.md): ceph-osd,
# ceph_test_objectstore and the tools a small test cluster needs.
#
#   scripts/build-ceph-nvstore.sh [extra ninja targets]
#
# Copies Ceph (third_party/ceph, pinned) to $NVSTORE_CEPH_SRC, applies
# ceph-patches/*.patch there, and builds in $NVSTORE_CEPH_BUILD. nvstore's
# sources are compiled from this tree (NVOSD_DIR), so edits here are picked
# up by the next build. Leaves third_party/ceph and build/ceph alone.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
src=${NVSTORE_CEPH_SRC:-$root/build/ceph-nvstore-src}
build=${NVSTORE_CEPH_BUILD:-$root/build/ceph-nvstore}
if [[ ! -f $src/.nvstore-patched ]]; then
  mkdir -p "$src"
  rsync -a --exclude=.git "$root/third_party/ceph/" "$src/"
  for p in "$root"/ceph-patches/*.patch; do
    patch -d "$src" -p1 --forward < "$p"
  done
  touch "$src/.nvstore-patched"
fi
mkdir -p "$build"
if [[ ! -f $build/build.ninja ]]; then
  cmake -S "$src" -B "$build" -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
    -DWITH_CCACHE=ON -DWITH_MANPAGE=OFF -DWITH_TESTS=ON \
    -DWITH_MGR_DASHBOARD_FRONTEND=OFF -DWITH_SPDK=OFF -DWITH_SEASTAR=OFF \
    -DWITH_CRIMSON=OFF -DWITH_RADOSGW=OFF -DWITH_CEPHFS=OFF -DWITH_LTTNG=OFF \
    -DWITH_BREAKPAD=OFF -DWITH_JAEGER=OFF -DWITH_RDMA=OFF \
    -DWITH_NVSTORE=ON -DNVOSD_DIR="$root"
fi
targets=(ceph-osd ceph-mon ceph-mgr ceph-authtool monmaptool crushtool ceph-conf rados
  ceph-objectstore-tool ceph_test_objectstore "$@")
ninja -C "$build" "${targets[@]}"
