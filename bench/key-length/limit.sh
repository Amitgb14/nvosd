# For cluster.sh: whether the client limits what cases.sh measures: the same requests, 16 at once, from 1, 2, 4 and 8
# librados clients. As many as run.sh uses are enough if twice as many do not get more done.
ONLY_FUNCTIONS=1; . $(dirname "$FILE")/cases.sh
for x in obj:16:differ:100:$SMALL obj:512:differ:100:$SMALL omap:512:differ:100:$SMALL obj:16:differ:1048576:400; do
  use $x; fresh && CLIENTS=4 client fill:16 all:16 >/dev/null || { say "FAILED: $x"; ok=1; continue; }
  for CLIENTS in 1 2 4 8 8 4 2 1; do client read:16:$SECS write:16:$SECS >$B/limit.out || ok=1   # (no pipe: end_jobs would not see the client)
    sed "s/\"turn\"/\"clients\": $CLIENTS, \"turn\"/" $B/limit.out; done; done
[[ $ok == 0 ]]
