#!/usr/bin/env bash
# Runs a check script, and fails if an nvosd OSD of the test cluster crashed meanwhile or in the
# script's clean-up: the checks themselves look at what clients see, and at one OSD or another.
#   scripts/no-crash.sh EXPECTED SCRIPT [ARGS...]
# EXPECTED: a pattern (grep -E) of messages with which an OSD may end itself here; '' for none. The
# check scripts call it by themselves:
#   [[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
#   scripts/no-crash.sh --put-away ID [MEANT]
# Removes osd.ID's log, before a new start or because the check wants an empty one, and keeps the crashes in it
# for the end; not those with the message MEANT, for an OSD that has just ended itself as the step wants it.
set -uo pipefail
B=$(cd "$(dirname "$0")/.." && pwd)/build
put_away=
[[ ${1:-} != --put-away ]] || { put_away=osd$2; set -- "${3:-}"; }
expected=$1
shift
CRASH='ceph_abort_msg\(|FAILED ceph_assert|\*\*\* Caught signal|terminate called|Segmentation fault|AddressSanitizer'
# The crashes in the log of one OSD, "osdN: message" a line, after a line that says that a log begins.
in_log() { grep -aE "$CRASH" "$B/$1.log" | sed -e "1i $1: (a log)" -e "s/^/$1: /"; }
# Without those that are meant. Each abort writes its message, and then Ceph's signal handler "*** Caught signal
# (Aborted) **", both again with the last events: that one goes with the message before it in the same log.
unmeant() {
  MEANT=$expected LC_ALL=C awk '
    $2 == "(a" && $3 == "log)" { meant[$1] = 0; next }
    ENVIRON["MEANT"] != "" && $0 !~ /Caught signal/ && $0 ~ ENVIRON["MEANT"] { meant[$1] = 1; next }
    /Caught signal \(Aborted\)/ && meant[$1] { next }
    !/Caught signal/ { meant[$1] = 0 }
    { print }'
}
if [[ $put_away ]]; then
  [[ -f $B/$put_away.log ]] || exit 0
  # (The first line again: unmeant() takes it out.)
  in_log "$put_away" | unmeant | sed "1i $put_away: (a log)" >>"$B/osd-crashes.log"
  rm -f "$B/$put_away.log"
  exit
fi
# All crashes in the logs. (test-cluster.sh keeps those of a log that a new start writes over, in osd-crashes.log.)
crashes() {
  local f
  {
    cat "$B/osd-crashes.log" 2>/dev/null
    for f in "$B"/osd[0-9]*.log; do [[ -f $f ]] && in_log "$(basename "$f" .log)"; done
  } | unmeant
}
gone() {  # OSDs that were started, not stopped, and do not run
  local f
  for f in "$B"/osd[0-9]*.pid; do
    [[ -f $f ]] && ! kill -0 "$(cat "$f")" 2>/dev/null && basename "$f" .pid
  done
}
before=$(crashes | sort) gone_before=$(gone)
# A stop signal goes to the script once, and we wait for its clean-up. It has a process group of its own: from
# timeout or a terminal the signal would come to it twice, and the second can end a clean-up that just begins.
child="" stop="" sent=""
send() { [[ ! $stop || ! $child || $sent ]] || { sent=1; kill -TERM -- "-$child" 2>/dev/null; }; }
trap 'stop=1; send' INT TERM HUP
set -m
NO_CRASH=1 "$@" <&0 &
child=$!
set +m
send  # if it came before we knew the child
while :; do  # (a signal ends "wait", not the script)
  wait "$child"
  r=$?
  kill -0 "$child" 2>/dev/null || break
done
[[ ! $stop || $r != 0 ]] || r=130
sleep 3  # what the clean-up set off
new=$(comm -13 <(printf "%s\n" "$before") <(crashes | sort) | sort -u)
lost=$(comm -13 <(sort <<<"$gone_before") <(gone | sort))
[[ -z $new ]] || { echo "FAIL an OSD crashed (build/osd*.log, build/osd-crashes.log):"; cut -c1-250 <<<"$new"; }
[[ -z $lost ]] || echo "FAIL not running any more: $lost"
[[ -z $new$lost || $r != 0 ]] || r=1
exit $r
