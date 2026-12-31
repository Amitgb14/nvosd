#!/usr/bin/env bash
# nvosd-osd's options that are numbers: what it takes and what it refuses.
#   tests/osd_options_test.sh NVOSD_OSD
set -uo pipefail
osd=$1 bad=0
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
mkdir "$d/0"  # no fsid in it: with good options, that is what it says
try() {  # WANT OPTION VALUE
  local want=$1 out
  shift
  out=$("$osd" --osd-data "$d/0" "$@" 2>&1)
  [[ $out == *"$want"* ]] || { echo "FAIL $*: $out"; bad=1; }
}
for v in 0 1 200 4294967295; do try "cannot read the OSD uuid" --inject-socket-failures "$v"; done
for v in -1 4294967296 1.5 ten 5x ""; do try "--inject-socket-failures must be a number" --inject-socket-failures "$v"; done
for o in --resent-wait-s --resent-log-entries; do
  for v in 0 1 40000 4294967295; do try "cannot read the OSD uuid" $o "$v"; done
  for v in -1 4294967296 1.5 ten 5x ""; do try "$o must be a number" $o "$v"; done
done
# (Either one switches it off, whatever the other says.)
try "cannot read the OSD uuid" --resent-wait-s 0 --resent-log-entries 4294967295
try "cannot read the OSD uuid" --inject-hung-io "$d/none"  # (the file may come later)
try "cannot read the OSD uuid" --boot-without-room  # (it takes no value)
for v in tcp "verbs;ofi_rxm" nosuch; do try "cannot read the OSD uuid" --rdma "$v"; done  # (opened later)
try "--rdma must be the name" --rdma ""
try "cannot read the OSD uuid" --rdma tcp --rdma-addr 127.0.0.1
try "cannot read the OSD uuid" --rdma-addr 127.0.0.1 --rdma tcp
try "--rdma-addr must be" --rdma tcp --rdma-addr ""
try "says nothing without --rdma" --rdma-addr 127.0.0.1
[[ $bad == 0 ]] && echo ok
exit $bad
