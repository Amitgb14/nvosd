#!/usr/bin/env bash
# cmake/classes.cmake against a Ceph source tree that lacks files: configure must stop and
# name every one, with its class.   tests/classes_cmake_test.sh CMAKE CEPH_SRC
set -uo pipefail
cmake=$1 src=$2 bad=0
here=$(cd "$(dirname "$0")/.." && pwd)
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
no() { echo "FAIL $*"; bad=1; }
mkdir -p "$d/ceph/src/common" "$d/p" "$d/built/lib"
cp -r "$src/src/cls" "$d/ceph/src/"
cp "$src/src/common/ceph_json.cc" "$d/ceph/src/common/"
cat >"$d/p/CMakeLists.txt" <<P
cmake_minimum_required(VERSION 3.25)
project(p CXX)
set(CEPH_SRC $d/ceph)
set(CEPH_BUILD $d/built)
add_library(ceph_deps INTERFACE)
include($here/cmake/classes.cmake)
message(STATUS "classes: \${NVOSD_CLASSES}")
P
conf() { rm -rf "$d/b"; out=$("$cmake" -S "$d/p" -B "$d/b" "$@" 2>&1); rc=$?; }
conf
[[ $rc == 0 && $out == *"classes: rbd;lock;rgw;rgw_gc;user;version;refcount;log;timeindex;queue;2pc_queue;fifo"* ]] ||
  no "all files there: $rc $out"
conf -DLIBOATH_LIBRARY=
[[ $rc == 0 && $out == *"liboath not found"* && $out == *"fifo"* && $out != *";otp"* ]] || no "without liboath: $rc $out"
rm "$d/ceph/src/cls/log/cls_log.cc"
conf
[[ $rc != 0 && $out == *"class log: src/cls/log/cls_log.cc"* && $out == *"cmake/classes.cmake"* ]] || no "one missing: $rc $out"
rm "$d/ceph/src/cls/queue/cls_queue_src.cc"  # three classes have it
conf
for c in log:src/cls/log/cls_log.cc {rgw_gc,queue,2pc_queue}:src/cls/queue/cls_queue_src.cc; do
  [[ $rc != 0 && $out == *"class ${c%%:*}: ${c#*:}"* ]] || no "$c not named: $rc $out"
done
[[ $out != *"class fifo"* ]] || no "named one that is there: $out"
[[ $bad == 0 ]] && echo ok
exit $bad
