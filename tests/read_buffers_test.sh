#!/bin/bash
# read_buffers_test.sh BINARY DIR: bench/read-buffers/buffers.cc reads all of what it is told to in every mode, refuses
# what it cannot do, and its modes differ in what they are for. DIR: where a test file of 33 MiB may be.
set -uo pipefail
B=$1 T=$(mktemp -d "$2/read-buffers.XXXXXX") bad=0; trap 'rm -rf "$T"' EXIT; trap 'exit 1' INT TERM HUP
no() { echo "FAIL $*"; bad=1; }
head -c $((33 << 20)) /dev/urandom >"$T/f"; head -c 4096 "$T/f" >"$T/small"; sum=$(md5sum <"$T/f")
get() { python3 -I -c 'import json, sys; print(int(json.loads(sys.argv[1])[sys.argv[2]]))' "$1" "$2"; }
declare -A faults
for m in reused grow small huge ready; do
  for o in "depth=1 size=4 total=32" "depth=8 size=1 total=33" "depth=256 size=16 total=16"; do
    # shellcheck disable=SC2086
    l=$("$B" "$T/f" $m $o) || { no "$m $o: exit $?"; continue; }
    [[ $o != depth=1* ]] || faults[$m]=$(get "$l" faults_per_GB)
    [[ $(get "$l" GBps) -ge 0 && $l == *"\"mode\": \"$m\""* ]] || no "$m $o: $l"
  done
done
# 4 KiB pages: 244,141 of them in a GB. Huge ones depend on the host's settings and free memory: no claim here.
((${faults[small]:-0} >= 240000)) || no "small: only ${faults[small]:-0} page faults for a GB"
((${faults[reused]:-999999} < 24000)) || no "reused: ${faults[reused]:-no} page faults for a GB"
refuses() { local rc=0; "$B" "$@" >"$T/out" 2>&1 || rc=$?; [[ $rc == "$want" && -s $T/out ]] || no "$*: exit $rc, not $want"; }
want=2; refuses; refuses "$T/f"; refuses "$T/f" none; refuses "$T" small; refuses "$T/small" small
for o in depth=0 depth=257 depth=-1 depth= depth size=0 size=17 size=x total=0 total=16385 total=99999999999999999999 "size=4 total=33" total=36 what=1; do
  # shellcheck disable=SC2086
  refuses "$T/f" small $o
done
want=1; refuses "$T/none" small
[[ $(md5sum <"$T/f") == "$sum" ]] || no "it wrote to the file"
[[ $bad == 0 ]] && echo "ok"
exit $bad
