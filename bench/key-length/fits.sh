# For cluster.sh: whether the index fits in its memory, for each of $CASES: the pages of it that an OSD still reads while
# entries are read that were all read before (none or hardly any: it fits). Lines "fits CASE: N pages in T s, R reads".
# (With NVOSD_LAT the OSD writes its numbers to its log every 9 s that it works.)
ONLY_FUNCTIONS=1; . $(dirname "$FILE")/cases.sh; export NVOSD_LAT=1
pages() { awk '/ timing at / {core = $1} /^  index: / && match($0, /[0-9]+ pages read/) {n[core] = substr($0, RSTART) + 0} END {for (c in n) s += n[c]; print s + 0}' build/osd$id.log; }
for x in $CASES; do
  use $x; fresh && client fill:16 >/dev/null && stop_osd && start_osd && client all:16 read:16:10 >/dev/null || { say "FAILED: $x"; ok=1; continue; }
  a=$(pages); client read:16:10 >/dev/null || { ok=1; continue; }
  echo "fits $x: $(($(pages) - a)) pages in some 9 s, $(sed -n 's/.*"iops": \([0-9]*\).*/\1/p' $B/out) reads a second"; done
[[ $ok == 0 ]]
