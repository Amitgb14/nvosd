#!/usr/bin/env bash
# nvosd-osd started on a disk that does not answer, as after it has ended itself for
# that: it says so and ends, also when nobody reads its log. No cluster needed.
#   tests/osd_hung_start_test.sh NVOSD_OSD
set -uo pipefail
osd=$1 bad=0
d=$(mktemp -d /var/tmp/nvosd-start-XXXXXX)  # (not /tmp: that may not do O_DIRECT)
trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$d"' EXIT
mkdir "$d/0"
cd "$d" || exit 1  # (where a core would go)
ulimit -c 0
echo 11111111-2222-3333-4444-555555555555 >"$d/0/fsid"
printf '[global]\nmon_host = v2:127.0.0.1:1\nauth_client_required = none\nlog_file = \n' >"$d/conf"
"$osd" --osd-data "$d/0" -c "$d/conf" --mkfs --size 2 >"$d/mkfs" 2>&1 || { cat "$d/mkfs"; exit 1; }
fail() { echo "FAIL $*"; tail -n 20 "$d/$c.log" | cut -c1-300; exit 1; }
run() {  # FAULTS T SUICIDE SECONDS: its exit status; 137: it still ran
  echo "$1" >"$d/$c.faults"
  timeout -s KILL "$4" "$osd" --osd-data "$d/0" -c "$d/conf" --no-mon-config --inject-hung-io "$d/$c.faults" \
    --osd-op-thread-timeout "$2" --osd-op-thread-suicide-timeout "$3"
}

dead() {
  local t=$SECONDS rc
  run "read hold" 1 3 40 >"$d/$c.log" 2>&1; rc=$?
  ((rc != 0 && rc != 137 && SECONDS - t >= 3)) || fail "a dead disk: rc $rc after $((SECONDS - t)) s"
  grep -q "osd.0: core 0 waits in a read of the disk for 1\..*no heartbeats" "$d/$c.log" || fail "it does not say that the disk hangs"
  grep -q "osd.0: core 0 waits in a read .*: stopping, after osd_op_thread_suicide_timeout" "$d/$c.log" || fail "it does not say why it ends"
}
full_log() {  # a log that takes nothing: a pipe that is full
  local t=$SECONDS rc
  : >"$d/$c.log"
  mkfifo "$d/pipe"
  exec 5<>"$d/pipe"
  python3 -I -c 'import os
os.set_blocking(5, False)
try:
    while True: os.write(5, b"x" * 4096)
except BlockingIOError: pass
os.set_blocking(5, True)'
  run "read hold" 1 3 60 >&5 2>&1; rc=$?
  ((rc != 0 && rc != 137)) || fail "a dead disk and a full log: rc $rc after $((SECONDS - t)) s"
}
slow() {  # but it answers: the store is mounted, long after the time of the end
  run "read delay=400" 1 2 12 >"$d/$c.log" 2>&1
  grep -q "mounted" "$d/$c.log" || fail "a slow disk: not mounted"
  if grep -E "waits in|has had no answer|stopping, after" "$d/$c.log"; then fail "a slow disk was taken for a dead one"; fi
}
# (Side by side on one store: the dead ones do not get as far as to lock it.)
pids=()
for c in dead full_log slow; do ($c) & pids+=($!); done
for p in "${pids[@]}"; do wait "$p" || bad=1; done
((bad)) || echo ok
exit $bad
