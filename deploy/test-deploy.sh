#!/usr/bin/env bash
# Tests for nvosd-deploy.sh with stand-ins for ceph and podman: what it
# asks of the cluster, what it refuses, and that a failed add leaves
# nothing behind. No cluster, container or root needed.
#
#   deploy/test-deploy.sh
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fails=0

mkdir -p "$T/bin"
# ceph: logs each call; answers what the script reads.
cat >"$T/bin/ceph" <<'EOF'
#!/bin/bash
echo "ceph $*" >>"$T/calls"
case "$*" in
  "osd new "*) echo 42 ;;
  "osd crush rule ls") echo replicated_rule; [[ -f $T/rule ]] && echo nvosd ;;
  "osd crush rule create-replicated nvosd"*) touch "$T/rule" ;;
  "osd crush rule dump nvosd -f json") [[ -f $T/rule ]] && echo '{"rule_id": 1, "rule_name": "nvosd"}' || exit 2 ;;
  "osd pool ls detail -f json") cat "$T/pools" 2>/dev/null || echo '[]' ;;
  "osd crush ls nvosd") [[ -f $T/root ]] || exit 2 ;;
  "osd crush add-bucket nvosd root") touch "$T/root" ;;
  "auth get-or-create osd.42"*) printf '[osd.42]\n\tkey = x\n' ;;
  "config generate-minimal-conf") printf '[global]\n\tfsid = f\n\tmon_host = v2:127.0.0.1:3300\n' ;;
  "osd safe-to-destroy"*)
    # $T/unsafe: a reason for each time that it is asked before it says yes
    [[ -s $T/unsafe ]] || exit 0
    head -1 "$T/unsafe" >&2; sed -i 1d "$T/unsafe"; exit 11 ;;
  "config get mon public_network") [[ -f $T/pubnet ]] && cat "$T/pubnet" ;;
  "mon dump -f json") echo '{"mons":[{"public_addrs":{"addrvec":[{"type":"v2","addr":"127.0.0.1:3300","nonce":0}]}}]}' ;;
esac
exit 0
EOF
# podman: logs each call; the OSD comes up unless $T/down exists.
cat >"$T/bin/podman" <<'EOF'
#!/bin/bash
echo "podman $*" >>"$T/calls"
case "$1 $2" in
  "image exists") exit 0 ;;
  "info --format") [[ -f $T/rootless ]] && echo true || echo false ;;
  "logs "*) [[ -f $T/down ]] || echo "osd.42 is up in epoch 7" ;;
  "container inspect") [[ -f $T/down ]] && echo false || echo true ;;
esac
exit 0
EOF
chmod +x "$T/bin/ceph" "$T/bin/podman"
export PATH="$T/bin:$PATH" T DATA_ROOT=$T/data IMAGE=img

run() { "$here/nvosd-deploy.sh" "$@" >"$T/out" 2>"$T/err"; }
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; sed 's/^/     /' "$T/err" | tail -5; fails=$((fails + 1)); }
called() { grep -qsF -- "$1" "$T/calls"; }
reset() { rm -f "$T/calls" "$T/down" "$T/rootless" "$T/pubnet" "$T/pools"; rm -rf "$T/data" "$T/img"; }

# add before setup: refused, nothing created
reset
if ! run add --file "$T/img/b" --size 2 --addr 127.0.0.1 && ! called "osd new"; then
  ok "add before setup is refused"; else bad "add before setup is refused"; fi

# setup: its own root, and a rule on that root and the nvosd class
reset
run setup
if called "osd crush add-bucket nvosd root" && called "osd crush rule create-replicated nvosd nvosd host" && ! called "create-replicated nvosd nvosd host nvosd"; then
  ok "setup makes root nvosd and rule nvosd"; else bad "setup makes root nvosd and rule nvosd"; fi

# pools on nvosd: always without the PG autoscaler (nvosd cannot split PGs)
reset
run pool kv 64
if called "osd pool create kv 64 64 replicated nvosd --autoscale-mode off" &&
  called "osd pool application enable kv rados"; then
  ok "pool creates an nvosd pool with the autoscaler off"; else bad "pool creates an nvosd pool with the autoscaler off"; fi
reset
run pool vm 32 --size 2 --application rbd
called "osd pool set vm size 2" && called "osd pool application enable vm rbd" &&
  ok "pool sets size and application" || bad "pool sets size and application"
reset
if ! run pool kv 64x && ! called "osd pool create"; then ok "pool refuses a bad PG count"; else bad "pool refuses a bad PG count"; fi
cat >"$T/pools" <<'J'
[{"pool_name": "old", "crush_rule": 1, "pg_autoscale_mode": "on"},
 {"pool_name": "fixed", "crush_rule": 1, "pg_autoscale_mode": "off"},
 {"pool_name": "rbd", "crush_rule": 0, "pg_autoscale_mode": "on"}]
J
run setup
if called "osd pool set old pg_autoscale_mode off" && ! called "osd pool set rbd" && ! called "osd pool set fixed"; then
  ok "setup turns the autoscaler off on nvosd pools only"; else bad "setup turns the autoscaler off on nvosd pools only"; fi
run status
grep -q "old" "$T/err" && grep -q "autoscale" "$T/err" && ! grep -q "rbd" "$T/err" &&
  ok "status warns about nvosd pools with the autoscaler on" || bad "status warns about nvosd pools with the autoscaler on"

# add on an image file
reset
if run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --host h1 --cpus 2-3 && [[ $(cat "$T/out") == 42 ]]; then
  ok "add prints the new id"; else bad "add prints the new id"; fi
called "osd crush add osd.42 0.002 root=nvosd host=h1-nvosd" && ok "OSD goes under root nvosd, host h1-nvosd" ||
  bad "OSD goes under root nvosd, host h1-nvosd"
called "osd crush set-device-class nvosd 42" && ok "device class nvosd" || bad "device class nvosd"
called "--mkfs --size 2 --cores 2" && ok "formats with 2 cores" || bad "formats with 2 cores"
grep "run -d" "$T/calls" | grep -qF -- "--durability flush" && ok "flush mode by default" || bad "flush mode by default"
grep "run -d" "$T/calls" | grep -qF -- "--cpuset-cpus 2-3" && grep "run -d" "$T/calls" | grep -qF -- "--cpus 2-3" &&
  ok "pinned to the CPUs given" || bad "pinned to the CPUs given"
grep -qF "crush_location = root=nvosd host=h1-nvosd" "$T/data/42/ceph.conf" &&
  ok "its ceph.conf keeps it in root nvosd across restarts" || bad "its ceph.conf keeps it in root nvosd across restarts"
[[ $(readlink "$T/data/42/block") == "$T/img/b" && $(stat -c %a "$T/data/42/keyring") == 600 ]] &&
  ok "block link and private keyring" || bad "block link and private keyring"

grep "run -d" "$T/calls" | grep -qE -- "--poll|--port" && bad "the OSD's own polling and a free port by default" ||
  ok "the OSD's own polling and a free port by default"

# polling and a fixed port, kept for later starts
reset
if run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --cpus 2,3 --poll --port 6900 &&
  grep "run -d" "$T/calls" | grep -qE -- "--poll( |$)" && grep "run -d" "$T/calls" | grep -qF -- "--port 6900"; then
  ok "--poll and --port reach the OSD"; else bad "--poll and --port reach the OSD"; fi
rm -f "$T/calls"
run start 42
grep "run -d" "$T/calls" | grep -qF -- "--port 6900" && grep "run -d" "$T/calls" | grep -qE -- "--poll( |$)" &&
  ok "a restart keeps --poll and --port" || bad "a restart keeps --poll and --port"
reset
run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --cpus 2,3 --poll-idle-us 50
grep "run -d" "$T/calls" | grep -qF -- "--poll-idle-us 50" && ok "--poll-idle-us reaches the OSD" ||
  bad "--poll-idle-us reaches the OSD"
reset
run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --no-poll
n=$(grep "run -d" "$T/calls" | grep -cE -- "--no-poll( |$)")
run start 42
[[ $n == 1 && $(grep "run -d" "$T/calls" | grep -cE -- "--no-poll( |$)") == 2 ]] &&
  ok "--no-poll reaches the OSD, also after a restart" || bad "--no-poll reaches the OSD, also after a restart"
reset
if run add --file "$T/img/b" --size 2 --addr 127.0.0.1 && ! grep -q "without --cpus" "$T/err"; then
  ok "no warning without --poll"; else bad "no warning without --poll"; fi
reset
if run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --poll && grep -q "warning: --poll without --cpus" "$T/err"; then
  ok "polling without pinned CPUs warns"; else bad "polling without pinned CPUs warns"; fi
for o in "--port 0" "--port 65536" "--port x" "--poll-idle-us -1" "--poll-idle-us" "--poll --no-poll" "--no-poll --poll-idle-us 5" \
  "--cores 0" "--cores x" "--cores -1" "--size 0" "--size 1.5" "--size x" "--cache-mb -1" "--cache-mb x"; do
  reset
  # shellcheck disable=SC2086
  if ! run add --file "$T/img/b" --size 2 --addr 127.0.0.1 $o && ! called "osd new"; then
    ok "add refuses $o"; else bad "add refuses $o"; fi
done

# rootless podman (localceph): no cgroup cpuset, so only nvosd pins its threads
reset
touch "$T/rootless"
if run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --cpus 2-3 &&
  ! grep "run -d" "$T/calls" | grep -qF -- "--cpuset-cpus" && grep "run -d" "$T/calls" | grep -qF -- "--cpus 2-3"; then
  ok "rootless: threads pinned without a cgroup cpuset"; else bad "rootless: threads pinned without a cgroup cpuset"; fi

# not root and no DATA_ROOT: OSD directories go under the user's home
reset
if [[ $EUID != 0 ]]; then
  if (unset DATA_ROOT; HOME=$T/home run add --file "$T/img/b" --size 2 --addr 127.0.0.1) &&
    [[ -f $T/home/.local/share/nvosd/42/run.env ]]; then
    ok "without root, OSDs go under ~/.local/share/nvosd"; else bad "without root, OSDs go under ~/.local/share/nvosd"; fi
fi

# the address: public_network from the monitors' config, else the route to them
reset
echo 127.0.0.0/8 >"$T/pubnet"
run add --file "$T/img/b" --size 2
grep "run -d" "$T/calls" | grep -qF -- "--addr 127.0.0.1 " && ok "address from public_network" ||
  bad "address from public_network"
reset
if run add --file "$T/img/b" --size 2 && grep "run -d" "$T/calls" | grep -qF -- "--addr 127.0.0.1 "; then
  ok "no public_network (localceph): the address on the route to the monitors"
else bad "no public_network (localceph): the address on the route to the monitors"; fi

# an OSD added before these options still starts
reset
mkdir -p "$T/data/42"
printf 'DEV=\nFILE=%s\nCORES=2\nCPUS=\nDUR=flush\nADDR=127.0.0.1\nCACHE=\n' "$T/img/b" >"$T/data/42/run.env"
if run start 42 && ! grep "run -d" "$T/calls" | grep -qE -- "--poll|--port"; then
  ok "an older OSD directory still starts"; else bad "an older OSD directory still starts"; fi

# --lab, and bad modes
reset
run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --lab
grep "run -d" "$T/calls" | grep -qF -- "--durability lab" && ok "--lab runs without flushes" || bad "--lab runs without flushes"
reset
if ! run add --file "$T/img/b" --size 2 --addr 127.0.0.1 --durability lab && ! called "osd new"; then
  ok "lab mode needs --lab"; else bad "lab mode needs --lab"; fi

# a device needs --yes-destroy-data, before anything is created
reset
if ! run add --device /dev/null --addr 127.0.0.1 && grep -q "yes-destroy-data" "$T/err" && ! called "osd new"; then
  ok "a device needs --yes-destroy-data"; else bad "a device needs --yes-destroy-data"; fi
reset
if ! run add --device /dev/null --yes-destroy-data --addr 127.0.0.1 && ! called "osd new"; then
  ok "a non-block device is refused"; else bad "a non-block device is refused"; fi

# an OSD that does not come up is removed again
reset
touch "$T/down"
if ! run add --file "$T/img/b" --size 2 --addr 127.0.0.1 && called "osd purge 42" && [[ ! -e $T/data/42 ]]; then
  ok "a failed add purges the OSD and its directory"; else bad "a failed add purges the OSD and its directory"; fi

# remove needs --yes; with it, drains then purges
reset
if ! run remove 42 && ! called "osd out"; then ok "remove needs --yes"; else bad "remove needs --yes"; fi
reset
mkdir -p "$T/data/42"
run remove 42 --yes
if called "osd out 42" && called "osd purge 42" && [[ ! -e $T/data/42 ]]; then
  ok "remove drains and purges"; else bad "remove drains and purges"; fi
# it says why it waits, once for each reason, and purges only after that
reset
mkdir -p "$T/data/42"
printf '%s\n' "EAGAIN: 2 pgs" "EAGAIN: 2 pgs" "EAGAIN: 1 pgs" >"$T/unsafe"
NVOSD_POLL_S=0 run remove 42 --yes
if [[ $(grep -c "not yet: EAGAIN: 2 pgs" "$T/out") == 1 && $(grep -c "not yet: EAGAIN: 1 pgs" "$T/out") == 1 ]] &&
  [[ $(grep -c safe-to-destroy "$T/calls") == 4 ]] && called "osd purge 42"; then
  ok "remove says why it waits"; else bad "remove says why it waits"; fi

echo "$fails failed"
exit $((fails > 0))
