#!/usr/bin/env bash
# Each object class finds in nvosd-osd all that it calls: loaded with the program, with
# every symbol looked up at once. A missing one ends it before it starts.
#   tests/osd_class_symbols_test.sh NVOSD_OSD DIR CLASS...
set -uo pipefail
osd=$1 dir=$2 bad=0 n=0
shift 2
start() { "$@" "$osd" --osd-data "$d/0" 2>&1; }
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
mkdir "$d/0"  # no fsid in it: a program that starts says so
says="cannot read the OSD uuid"
for c; do
  so=$dir/libcls_$c.so
  [[ -r $so ]] || { echo "FAIL $c: no $so"; bad=1; continue; }
  out=$(start env LD_BIND_NOW=1 LD_PRELOAD="$so")
  # (A library that cannot be preloaded is only warned of.)
  [[ $out == *"$says"* && $out != *"$so"* ]] || { echo "FAIL $c: $out"; bad=1; }
  n=$((n + 1))
done
((n > 2)) || { echo "FAIL only $n classes"; bad=1; }
# And it does see a symbol that is nowhere.
echo 'void nvosd_is_not_there(void); void f(void) { nvosd_is_not_there(); }' |
  ${CC:-cc} -x c -shared -fPIC -o "$d/libcls_none.so" - || bad=1
out=$(start env LD_BIND_NOW=1 LD_PRELOAD="$d/libcls_none.so")
[[ $out == *nvosd_is_not_there* && $out != *"$says"* ]] || { echo "FAIL a missing symbol went unseen: $out"; bad=1; }
[[ $bad == 0 ]] && echo "ok: $n classes"
exit $bad
