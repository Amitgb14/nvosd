#!/usr/bin/env bash
# Fencing on nvosd OSDs, with real clients: a client whose address is in the
# cluster's blocklist gets EBLOCKLISTED, and nothing it sent is applied once
# another client has taken over from it.
#   takeover   the lock of an RBD image is broken while its owner writes, and
#              taken by librbd from an owner that is frozen and wakes up later:
#              none of its writes land in the new owner's data
#   oldlock    a lock that an older build stored, with an address that fences
#              nobody: taken from a frozen owner that was there since; and one
#              whose owner died before, which only a person can remove
#   waits      ops that wait in the OSD when the entry comes, behind others on
#              their object (a replica is stalled), for their PG (below
#              min_size) and for a scrub of their object: refused when they get
#              to run, also if the entry has been removed again by then; and
#              pings and acks, which do not wait for a scrub, are refused too
#   listed     entries by address and nonce, whole address and range, removed
#              and expired ones, on every kind of op (also nvosd-bad-client)
#   reconnect  a client whose connections break keeps its address in watches and
#              locks, and its lock
#   late       the same while the write of its WATCH waits for a stalled replica:
#              the watch stays on the new connection when it commits
#   fanout     our own client (nvosd-bench), whose writes the replicas ack
#   scripts/fence-check.sh [PART...]    (default: all, about three minutes)
# Makes and deletes the pools fence and fence1 (one PG). Needs three nvosd OSDs.
set -euo pipefail
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
cd "$(dirname "$0")/.."
c() { timeout 60 podman exec -i nvosd-mon ceph "$@"; }
P() { timeout 200 podman exec -i nvosd-mon python3 -I /tmp/fence-check.py "$@"; }
stalled=
tmp=$(mktemp -d)
D=${NVOSD_CLUSTER:-build/cluster}
admin=(-c "$D/etc/ceph.conf" -n client.admin -k "$D/etc/ceph.client.admin.keyring")
bench=build/nvosd/tools/bench/nvosd-bench bad=build/nvosd/tools/msgrtest/nvosd-bad-client
for x in $bench $bad; do [[ -x $x ]] || { echo "$x missing: build it first"; exit 1; }; done
clean_up() {
  [[ $stalled ]] && kill -CONT "$stalled"
  for p in fence fence1; do c osd pool rm $p $p --yes-i-really-really-mean-it; done
  podman exec nvosd-mon rm -f /tmp/fence-check.py
  rm -rf "$tmp"
} >/dev/null 2>&1
trap clean_up EXIT
want=" ${*:-takeover oldlock waits late listed reconnect fanout} "
failed=0

for p in fence fence1; do c osd pool rm $p $p --yes-i-really-really-mean-it >/dev/null 2>&1 || true; done
c osd pool create fence 16 16 replicated --size=3 --autoscale-mode=off >/dev/null 2>&1
c osd pool create fence1 1 1 replicated --size=3 --autoscale-mode=off >/dev/null 2>&1
c osd pool application enable fence rbd >/dev/null 2>&1
podman cp scripts/fence-check.py nvosd-mon:/tmp/fence-check.py
for _ in $(seq 60); do
  s=$(c pg ls-by-pool fence1 --format json 2>/dev/null | grep -o '"state":"[^"]*"' || true)
  [[ $s == '"state":"active+clean"' ]] && break
  sleep 0.5
done

clean() {
  for _ in $(seq 60); do
    s=$(c pg stat)
    [[ $s =~ ^([0-9]+)\ pgs:\ ([0-9]+)\ active\+clean\; && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && break
    sleep 0.5
  done
}
scrub() {  # holds the writes to the PG's few objects: its replica is stalled
  c pg deep-scrub "$(c osd map fence1 x | sed 's/.*(\([0-9]*\.[0-9a-f]*\)) -> .*/\1/')" >/dev/null 2>&1
  sleep 2
}
# nvosd-bad-client's test $1, with a replica stalled from its "ready" to its "go";
# $2: run before it goes on.
stalled_test() {
  local rep w
  rm -f "$tmp/line"
  mkfifo "$tmp/line"
  rep=$(c osd map fence1 x | sed 's/.*acting (\[[0-9]*,\([0-9]*\).*/\1/')
  timeout 60 $bad "${admin[@]}" --pool fence1 --test "$1" <>"$tmp/line" >"$tmp/$1" 2>&1 & w=$!
  said() { for _ in $(seq 100); do grep -q "^$1" "$2" && break; kill -0 $w 2>/dev/null || break; sleep 0.2; done; }
  said ready "$tmp/$1"
  stalled=$(<"build/osd$rep.pid")
  kill -STOP "$stalled"
  ${2:-true}
  echo >"$tmp/line"
  said go "$tmp/$1"
  kill -CONT "$stalled"
  stalled=
  wait $w || failed=1
  grep -E "^(ok|FAIL)" "$tmp/$1" || { cat "$tmp/$1"; failed=1; }
  clean
}

# Alone: they stall an OSD.
if [[ $want == *" waits "* ]]; then
  n=0
  for how in object PG scrub; do
    for removed in kept removed; do
      n=$((n + 1))
      podman exec nvosd-mon sh -c "printf 'start;' | rados -p fence1 put o$n -"
      rep=$(c osd map fence1 o$n | sed 's/.*acting (\[[0-9]*,\([0-9]*\).*/\1/')
      stalled=$(<"build/osd$rep.pid")
      [[ $how == PG ]] && c osd pool set fence1 min_size 3 >/dev/null 2>&1
      kill -STOP "$stalled"
      [[ $how == PG ]] && { c osd down "$rep" >/dev/null 2>&1; sleep 1; }
      [[ $how == scrub ]] && scrub
      P waits fence1 o$n "$how" $removed >"$tmp/waits" 2>&1 & w=$!
      for _ in $(seq 150); do
        grep -q "^go" "$tmp/waits" && break
        kill -0 $w 2>/dev/null || break
        sleep 0.2
      done
      kill -CONT "$stalled"
      stalled=
      wait $w || failed=1
      grep -v "^go" "$tmp/waits" || true
      [[ $how == PG ]] && c osd pool set fence1 min_size 2 >/dev/null 2>&1
      clean
    done
  done
  stalled_test pass scrub
fi
[[ $want == *" late "* ]] && stalled_test late

# These do not disturb each other.
parts=()
[[ $want == *" takeover "* ]] && parts+=("takeover fence broken" "takeover fence frozen")
[[ $want == *" oldlock "* ]] && parts+=("takeover fence oldlock" "dead-owner fence")
if [[ $want == *" listed "* ]]; then
  parts+=("listed fence1")
  timeout 60 $bad "${admin[@]}" --pool fence --test fence 2>&1 || failed=1
fi
[[ $want == *" reconnect "* ]] && parts+=("reconnect fence")
pids=()
for i in "${!parts[@]}"; do
  # shellcheck disable=SC2086
  P ${parts[i]} >"$tmp/part$i" 2>&1 & pids+=($!)
done
if [[ $want == *" fanout "* ]]; then
  timeout 60 $bench "${admin[@]}" --pool fence --mode fanout --qd 8 --rounds 1 --seconds 6 >"$tmp/fanout" 2>&1 & w=$!
  sleep 4
  addr=$(sed -n 's/^client address: \(any:\)\?//p' "$tmp/fanout")
  c osd blocklist add "$addr" 60 >/dev/null 2>&1
  wait $w || true
  c osd blocklist rm "$addr" >/dev/null 2>&1
  if [[ $(grep -c "^write .*: -108" "$tmp/fanout") == 8 ]] && grep -q " [1-9][0-9]* completed by fan-out" "$tmp/fanout"; then
    echo "ok   fan-out client: $(tail -1 "$tmp/fanout")"
  else
    echo "FAIL fan-out client"; cat "$tmp/fanout"; failed=1
  fi
fi
for i in "${!pids[@]}"; do
  wait "${pids[i]}" || { failed=1; echo "FAIL ${parts[i]}"; }
  cat "$tmp/part$i"
  echo "     (${parts[i]}: done $SECONDS s after the start)"
done
if ((failed)); then echo "Fence check FAILED"; exit 1; fi
echo "Fence check passed"
