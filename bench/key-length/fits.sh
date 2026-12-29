# For cluster.sh: whether the index fits in its memory, for each of $CASES: the pages of it that an OSD still reads while
# entries are read that were all read before (none or hardly any: it fits). Lines "fits CASE: N pages in T s, R reads".
# (With NVOSD_LAT the OSD writes its numbers to its log every 9 s that it works.)
ONLY_FUNCTIONS=1; . $(dirname "$FILE")/cases.sh; export NVOSD_LAT=1
pages() { grep -oE "[0-9]+ pages read" build/osd$id.log | tail -$CORES | awk '{n += $1} END {print n + 0}'; }
for x in $CASES; do
  use $x; fresh && client fill:16 >/dev/null && stop_osd && start_osd && client all:16 read:16:10 >/dev/null || { say "FAILED: $x"; ok=1; continue; }
  a=$(pages); client read:16:10 >/dev/null || { ok=1; continue; }
  echo "fits $x: $(($(pages) - a)) pages in some 9 s, $(sed -n 's/.*"iops": \([0-9]*\).*/\1/p' $B/out) reads a second"; done
[[ $ok == 0 ]]
