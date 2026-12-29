#!/bin/bash
# prepare.sh: once, before run.sh: takes librados out of Ceph's image and builds client.cc with it, into $WORK
# (build/key-length). Changes nothing outside it. Needs podman, g++ and Ceph's source (CEPH_SRC, third_party/ceph).
set -euo pipefail
H=$(cd "$(dirname "$0")" && pwd); export WORK=${WORK:-$H/../../build/key-length}; . "$H/../model-load/env.sh"; lock_work run.lock; lock_work
S=$(readlink -f "${CEPH_SRC:-$R/third_party/ceph}")/src/include
[[ -f $S/rados/librados.hpp ]] || { echo "no $S/rados/librados.hpp: set CEPH_SRC"; exit 2; }
mkdir -p $WORK/lib
podman run --rm --security-opt label=disable -v $WORK/lib:/out --entrypoint sh $IMG -c 'cp -L /usr/lib64/librados.so.2 /usr/lib64/ceph/libceph-common.so.2 /out/'
# librados looks for libceph-common in /usr/lib64/ceph first, where another version can be: the client has it loaded already.
g++ -std=c++20 -O2 -Wall -I$S -o $WORK/client $H/client.cc -Wl,--no-as-needed $WORK/lib/libceph-common.so.2 $WORK/lib/librados.so.2 -Wl,-rpath-link,$WORK/lib -Wl,--unresolved-symbols=ignore-in-shared-libs -lpthread
missing=$(LD_LIBRARY_PATH=$WORK/lib ldd -r $WORK/client 2>&1 | grep -E "not found|undefined symbol|/usr/lib64/ceph/" || true); [[ -z $missing ]] || { echo "the client does not get its libraries:$missing"; exit 1; }
echo "ready: $WORK"
