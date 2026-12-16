#!/usr/bin/env bash
# Configure Ceph (pinned in third_party/ceph) with its own CMake and build the
# libraries nvosd links. Usage: scripts/build-ceph.sh [extra ninja targets]
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
src=$root/third_party/ceph
build=${CEPH_BUILD:-$root/build/ceph}
mkdir -p "$build"
if [[ ! -f $build/build.ninja ]]; then
  cmake -S "$src" -B "$build" -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
    -DWITH_CCACHE=ON -DWITH_MANPAGE=OFF -DWITH_TESTS=OFF \
    -DWITH_MGR_DASHBOARD_FRONTEND=OFF -DWITH_SPDK=OFF -DWITH_SEASTAR=OFF \
    -DWITH_CRIMSON=OFF -DWITH_RADOSGW=OFF -DWITH_CEPHFS=OFF -DWITH_LTTNG=OFF \
    -DWITH_BREAKPAD=OFF -DWITH_JAEGER=OFF -DWITH_RDMA=OFF
fi
# Libraries nvosd links, plus the object classes it will load (M3).
targets=(ceph-common global common_utf8 extblkdev fmt cls_rbd cls_lock "$@")
ninja -C "$build" "${targets[@]}"
