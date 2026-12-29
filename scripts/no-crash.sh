#!/usr/bin/env bash
# Runs a check script, and fails if an nvosd OSD of the test cluster crashed meanwhile or in the
# script's clean-up: the checks themselves look at what clients see, and at one OSD or another.
#   scripts/no-crash.sh EXPECTED SCRIPT [ARGS...]
# EXPECTED: a pattern (grep -E) of messages with which an OSD may end itself here; '' for none. The
# check scripts call it by themselves:
#   [[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
set -uo pipefail
B=$(cd "$(dirname "$0")/.." && pwd)/build
expected=$1
shift
CRASH='ceph_abort_msg\(|FAILED ceph_assert|\*\*\* Caught signal|terminate called|Segmentation fault|AddressSanitizer'
# All crashes in the logs, "osd.N: message" a line. (test-cluster.sh keeps those of a log that a new start
# writes over, in osd-crashes.log.)
crashes() {
  local f
  cat "$B/osd-crashes.log" 2>/dev/null
  for f in "$B"/osd[0-9]*.log; do
    [[ -f $f ]] && grep -aE "$CRASH" "$f" | sed "s/^/$(basename "$f" .log): /"
  done
}
gone() {  # OSDs that were started, not stopped, and do not run
  local f
  for f in "$B"/osd[0-9]*.pid; do
    [[ -f $f ]] && ! kill -0 "$(cat "$f")" 2>/dev/null && basename "$f" .pid
  done
}
before=$(crashes | sort) gone_before=$(gone)
NO_CRASH=1 "$@"
r=$?
sleep 3  # what the clean-up set off
new=$(comm -13 <(printf "%s\n" "$before") <(crashes | sort) | { [[ $expected ]] && grep -vE "$expected" || cat; } | sort -u)
lost=$(comm -13 <(sort <<<"$gone_before") <(gone | sort))
[[ -z $new ]] || { echo "FAIL an OSD crashed (build/osd*.log, build/osd-crashes.log):"; cut -c1-250 <<<"$new"; }
[[ -z $lost ]] || echo "FAIL not running any more: $lost"
[[ -z $new$lost || $r != 0 ]] || r=1
exit $r
