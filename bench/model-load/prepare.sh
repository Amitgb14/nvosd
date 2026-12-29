#!/bin/bash
# prepare.sh: once, before run.sh: takes the object classes, ceph-fuse and their libraries out of Ceph's image, and
# builds rbd-fuse (which no image has) with rbd-fuse-lock.patch, all into $WORK. Changes nothing outside it.
# Builds the image FIO_IMG with fio and its rbd engine, if there is none (dnf, from the network).
# Needs podman, fuse3 with its headers, and Ceph as scripts/build-ceph.sh builds it (CEPH_BUILD, by default build/ceph).
# The loaders are not installed here. $PY must have vllm, runai-model-streamer with its s3 part, and fastsafetensors.
set -euo pipefail
H=$(cd "$(dirname "$0")" && pwd); . "$H/env.sh"; lock_work run.lock; lock_work
CB=$(readlink -f "${CEPH_BUILD:-$R/build/ceph}") L=$WORK/fuse
C=$(sed -n "s/^CMAKE_HOME_DIRECTORY:INTERNAL=//p" $CB/CMakeCache.txt)   # its source
# From another IMG, nothing of the one before may stay. (But it must be ours: $WORK can be any directory.)
for d in "fuse ceph-fuse" "classes libcls_rbd.so"; do read -r d f <<<"$d"
  [[ ! -e $WORK/$d || -e $WORK/$d/$f || -z $(ls -A $WORK/$d) ]] || { echo "$WORK/$d is not from prepare.sh: nothing done"; exit 2; }; done
rm -rf $WORK/fuse $WORK/classes; mkdir -p $WORK/classes $L $WORK/src
podman image exists $FIO_IMG || printf 'FROM %s\nRUN dnf install -y fio fio-engine-rbd && dnf clean all\n' $IMG >$WORK/src/Containerfile.fio
podman image exists $FIO_IMG || podman build -q -t $FIO_IMG -f $WORK/src/Containerfile.fio $WORK/src >/dev/null
podman run --rm --security-opt label=disable -v $WORK:/out --entrypoint sh $IMG -c '
  cp -L /usr/lib64/rados-classes/libcls_*.so /out/classes/; cp -L /usr/bin/ceph-fuse /usr/lib64/librbd.so.1 /usr/lib64/librados.so.2 /out/fuse/
  for b in ceph-fuse librbd.so.1; do ldd /out/fuse/$b; done | awk "/=> \//{print \$3}" | sort -u | while read l; do
    case $l in */libc.so*|*ld-linux*|*libpthread*|*/libm.so*|*libstdc*|*libgcc*|*libdl*|*librt*|*libresolv*) ;; *) cp -nL $l /out/fuse/;; esac; done'
g++ -O2 -shared -fPIC -o $WORK/cls_shim.so $H/cls_shim.cc
cp $C/src/rbd_fuse/rbd-fuse.cc $WORK/src/
patch -s $WORK/src/rbd-fuse.cc $H/rbd-fuse-lock.patch
# (Compiled as Ceph compiles a file of its own.)
F=$(ninja -C $CB -t commands src/global/CMakeFiles/libglobal_objs.dir/global_init.cc.o | tail -1)
F=$(sed -E 's/ -o [^ ]+ -c .*//; s/-MF [^ ]+//; s/-MT [^ ]+//; s/ -MD//; s/^.*&& //' <<<"$F")
(cd $CB && CCACHE_DISABLE=1 eval "$F -DFUSE_USE_VERSION=35 -DHAVE_LIBFUSE=1 -I/usr/include/fuse3 -I$C/src/rbd_fuse -c $WORK/src/rbd-fuse.cc -o $WORK/src/rbd-fuse.o")
g++ -o $L/rbd-fuse $WORK/src/rbd-fuse.o $CB/lib/libglobal.a $L/librbd.so.1 $L/librados.so.2 $L/libceph-common.so.2 /usr/lib64/libfuse3.so \
  -Wl,-rpath-link,$L -Wl,--unresolved-symbols=ignore-in-shared-libs $(ls $CB/lib/*.a | grep -iE "crc|erasure_code_objs|fmt" | head -3) -lpthread -ldl
echo "ready: $WORK"
