#!/bin/bash
# cluster.sh STORE FILE: a cluster of its own with one OSD to measure (STORE: nvosd, nvosd-no-poll or bluestore), size 1,
# and a small BlueStore one (class "meta") for the metadata of S3, the same for all; then runs FILE (bash, with the
# functions below), and takes all of it away again. No root. From run.sh; needs what prepare.sh makes.
#   SIZE  GiB of the store (9), CORES of nvosd-osd (4), WORK (build/model-load), MIN_FREE GiB that must stay free (20)
#   SHIM=0 CLASSES=0: without cls_shim.cc, and with the object classes of our own build only
set -uo pipefail
H=$(cd "$(dirname "$0")" && pwd) n=${PREFIX:-nvload}; . $H/env.sh; B=$WORK
LABEL=$1 STORE=${1%-no-poll} FILE=$(readlink -f "$2") SIZE=${SIZE:-9} CORES=${CORES:-4} RGWPORT=${RGWPORT:-23180}; OSDARGS=; [[ $1 != *-no-poll ]] || OSDARGS=--no-poll
[[ $STORE == nvosd || $STORE == bluestore ]] && [[ -f $FILE ]] || { sed -n 2,7p "$0"; exit 2; }
g=$(df --output=avail -BG $R/build | tail -1 | tr -dc 0-9); ((g >= ${MIN_FREE:-20} + SIZE + 1)) || { echo "only $g GB free"; exit 98; }
lock_work; mkdir -p $B/lane/build/nvosd/tools && cd -P $B/lane || exit 1
rm -rf scripts; cp -r $R/scripts scripts; [[ -e build/nvosd/tools/osd ]] || ln -s $R/build/nvosd/tools/osd build/nvosd/tools/osd
sed -i "s/nvosd-mon/$n-mon/g; s/nvosd-mgr/$n-mgr/g; s/nvosd-osd\\\$/$n-osd\\\$/g; s/\\^nvosd-(/^$n-(/g; s/== nvosd-osd\\*/== $n-osd*/; s/nvosd=1/$n=1/g" scripts/*
[[ ${SHIM:-1} == 0 ]] || { printf '#!/bin/bash\nLD_PRELOAD=%s exec %s "$@"\n' $B/cls_shim.so $R/build/nvosd/tools/osd/nvosd-osd >$B/osd-shim.sh; chmod +x $B/osd-shim.sh; export NVOSD_OSD=$B/osd-shim.sh; }
export MON_PORT=${MON_PORT:-23140}; tc=T D=$PWD/build/cluster
export NVOSD_CLUSTER=$D IMAGE=$IMG   # not the ones of the caller
T() { ( close_fds; exec scripts/test-cluster.sh "$@" ); }
c() { $tc ceph "$@"; }
cold() { sync "$@"; local f; for f; do dd if="$f" iflag=nocache count=0 status=none || return 1; done
  (($(fincore -nbo RES "$@" | paste -sd+ | bc) < 4194304)) || { echo "still in the page cache: $*"; return 1; }; }
say() { echo "$(date +%T) $*"; }
# Whether the container $1 is of this cluster, and not of one with the same names in another directory.
ours() { local e; e=$(podman container inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/ceph"}}{{.Source}}{{end}}{{end}}' $1 2>/dev/null) && [[ $e && $(realpath -m "$e") == "$D/etc" ]]; }
rm_ours() { local x; for x; do ! ours $x || podman rm -f -t 10 $x >/dev/null; done; }
# Whether the process $1 is the nvosd-osd of this cluster's osd.$2 (a pid file can be old, and its pid someone else's now).
our_osd() { grep -qzE '(^|/)nvosd-osd[^/]*$' /proc/$1/cmdline && grep -qzxF -- "$D/osd/$2" /proc/$1/cmdline; } 2>/dev/null
# The FUSE programs of this cluster that run, wherever they are mounted; and their end: none may stay, nor its mount.
fuse_pids() { local p; for p in $(pgrep -f "^$B/fuse/(ceph|rbd)-fuse "); do grep -qzxF -- "$D/etc/ceph.conf" /proc/$p/cmdline 2>/dev/null && echo $p; done; true; }
mounted() { grep -qE "^[^ ]+ $1 fuse\.(ceph|rbd)-fuse " /proc/mounts; }   # (mountpoint fails if its program is gone)
end_fuse() { local s i p m ms=($B/mnt); for p in $(fuse_pids); do ms+=($(tr '\0' '\n' </proc/$p/cmdline | tail -1)); done
  for m in "${ms[@]}"; do ! mounted $m || fusermount3 -u $m; done
  for s in 0 TERM KILL; do p=$(fuse_pids); [[ $p ]] || break; kill -$s $p 2>/dev/null; for i in $(seq 50); do [[ $(fuse_pids) ]] || break; sleep 0.2; done; done
  for m in "${ms[@]}"; do ! mounted $m || fusermount3 -uz $m; done; [[ -z $(fuse_pids) ]]; }
ct() { local name=$1; shift; rm_ours $n-$name; podman run -d --name $n-$name --label $n=1 --net=host -v $D/etc:/etc/ceph:z --entrypoint "$1" $IMG "${@:2}" >/dev/null; }
down() { local p i; rm_client; end_fuse || echo "a FUSE program does not end: $(fuse_pids)"
  for p in build/osd*.pid; do [[ -f $p ]] || continue; i=${p#build/osd} i=${i%.pid}; if our_osd $(<$p) $i; then $tc nvosd-stop $i; else rm -f $p; fi; done
  rm_ours $n-rgw $n-mds; $tc down; $tc purge; }
# bg PROGRAM...: runs it so that a signal is acted on at once, and not when it has ended; cleanup ends it.
bg() { ( close_fds; exec "$@" ) & wait $!; }
# rbd and fio in a container (rbd_c). As its process 1 rbd ignores TERM, and without its OSD it waits for ever: removed by
# name, before the OSDs stop. Twice, as podman may just be about to make it.
rm_client() { ! ours $n-client || podman rm -f -t 0 $n-client >/dev/null; }
end_jobs() { local j; j=$(jobs -p); [[ -z $j ]] || kill $j; rm_client; [[ -z $j ]] || wait $j; rm_client; } 2>/dev/null
cleanup() { trap '' INT TERM HUP; trap - EXIT; end_jobs; mkdir -p $B/logs; for x in rgw mds osd${id:-9}; do podman logs --tail 3000 $n-$x >$B/logs/$x.log 2>&1; done; cp build/osd*.log $B/logs/; [[ $rc == 0 ]] || c -s >$B/logs/status 2>&1; down >$B/logs/down 2>&1; }
# What a run before this one left, after a crash.
mkdir -p $B/logs; [[ ! -e build/cluster && -z $(fuse_pids) ]] || down >$B/logs/down-before 2>&1; [[ ! -e build/cluster ]] || { echo "cannot take away the cluster in $D: $(tail -3 $B/logs/down-before)"; exit 1; }
rc=1; trap cleanup EXIT; trap "exit 1" TERM INT HUP
$tc up >/dev/null || exit 1
mkdir -p $D/ceph-run; crush() { c osd crush rm-device-class $1; c osd crush set-device-class $2 $1; c osd crush rule create-replicated $2 default osd $2; }
meta=$($tc bluestore-create 3 | tail -1); $tc bluestore-start $meta nosync >/dev/null || exit 1; crush $meta meta >/dev/null 2>&1
if [[ $STORE == nvosd ]]; then
  id=$($tc create-osd); build/nvosd/tools/osd/nvosd-osd --osd-data $D/osd/$id --mkfs --size $SIZE --cores $CORES >/dev/null || exit 1
  [[ ${CLASSES:-1} == 0 ]] || printf '[osd.%s]\nosd_class_dir = %s\n' $id $B/classes >>$D/etc/ceph.conf
  $tc nvosd-start $id $OSDARGS >/dev/null || exit 1; c osd crush add osd.$id 0.01 host=$(hostname -s) root=default >/dev/null 2>&1
else id=$($tc bluestore-create $SIZE | tail -1); $tc bluestore-start $id nosync >/dev/null || exit 1; fi
crush $id data >/dev/null 2>&1
c config set global osd_pool_default_crush_rule $(c osd crush rule dump ${RGWMETA:-meta} | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["rule_id"])')
c config set global osd_pool_default_pg_autoscale_mode off
for _ in $(seq 30); do c osd pool set .mgr crush_rule meta >/dev/null 2>&1 && break; sleep 1; done
pool() { c osd pool create $1 ${4:-32} ${4:-32} replicated $2 --autoscale-mode=off --yes-i-really-mean-it && c osd pool application enable $1 $3; } >/dev/null 2>&1
restart() { if [[ $STORE == nvosd ]]; then $tc nvosd-stop $id; $tc nvosd-start $id ${OSDARGS:-}; else podman stop -t 60 $n-osd$id; $tc bluestore-start $id nosync; fi >/dev/null 2>&1 || return 1
  for _ in $(seq 60); do c pg stat 2>/dev/null | grep -qE '^([0-9]+) pgs: \1 active\+clean;' && return 0; sleep 0.3; done; return 1; }
osd_pid() { [[ $STORE == nvosd ]] && cat build/osd$id.pid || podman inspect -f '{{.State.Pid}}' $n-osd$id; }
S3KEY=$n-$RANDOM$RANDOM$RANDOM   # of this run only: no other gateway takes it
rgw_runs() { [[ $(podman container inspect -f '{{.State.Running}}' $n-rgw 2>/dev/null) == true ]]; }
A() { podman exec -i $n-mon radosgw-admin "$@"; }
rgw_up() { pool .rgw.root ${RGWMETA:-meta} rgw 8; pool m.index meta rgw 8; pool m.data data rgw; pool m.extra meta rgw 8; pool all.index data rgw 8; pool all.data data rgw; pool all.extra data rgw 8
  c auth get-or-create client.rgw.a mon 'allow rw' osd 'allow rwx' >$D/etc/ceph.client.rgw.a.keyring; chmod 644 $D/etc/ceph.client.rgw.a.keyring
  A realm create --rgw-realm=m --default && A zonegroup create --rgw-zonegroup=m --master --default && A zone create --rgw-zonegroup=m --rgw-zone=m --master --default || return 1
  for r in m all; do A zonegroup placement add --rgw-zonegroup=m --placement-id=$r
    A zone placement add --rgw-zone=m --placement-id=$r --data-pool=$r.data --index-pool=$r.index --data-extra-pool=$r.extra || return 1; done
  A period update --commit || return 1
  A user create --uid=u --display-name=u --access-key=$S3KEY --secret-key=testsecret || return 1
  ! curl -s -o /dev/null http://127.0.0.1:$RGWPORT || { echo "port $RGWPORT is in use: set RGWPORT"; return 1; }
  ct rgw radosgw -f -n client.rgw.a --rgw-realm=m --rgw-zonegroup=m --rgw-zone=m --keyring=/etc/ceph/ceph.client.rgw.a.keyring --rgw-max-put-size=$((100 << 30)) --rgw-frontends="beast endpoint=127.0.0.1:$RGWPORT" --default-log-to-stderr=true --default-log-to-file=false || return 1
  for _ in $(seq 40); do rgw_runs || { echo "radosgw has ended"; return 1; }; curl -s -o /dev/null http://127.0.0.1:$RGWPORT && { rgw_runs; return; }; sleep 1; done; return 1; }
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user $S3KEY:testsecret "$@"; }
s3_put() { # s3_put m|all FILE... (all: the index is on the measured store too)
  local r=$1 f; shift; s3 -X PUT http://127.0.0.1:$RGWPORT/model-$r -d "<CreateBucketConfiguration><LocationConstraint>m:$r</LocationConstraint></CreateBucketConfiguration>" || return 1
  for f; do s3 -T $(readlink -f $f) -H "x-amz-content-sha256: UNSIGNED-PAYLOAD" http://127.0.0.1:$RGWPORT/model-$r/$(basename $f) || return 1; done; }
fs_up() { c config set mds mds_root_ino_uid $(id -u); c config set mds mds_root_ino_gid $(id -g); pool fs.meta data cephfs 8; pool fs.data data cephfs; c fs new m fs.meta fs.data >/dev/null 2>&1 || return 1
  c auth get-or-create mds.a mon 'profile mds' mgr 'profile mds' mds 'allow *' osd 'allow *' >$D/etc/ceph.mds.a.keyring; chmod 644 $D/etc/ceph.mds.a.keyring
  ct mds ceph-mds -f -i a --keyring /etc/ceph/ceph.mds.a.keyring --default-log-to-stderr=true --default-log-to-file=false || return 1
  for _ in $(seq 40); do c mds stat 2>/dev/null | grep -q "up:active" && return 0; sleep 1; done; return 1; }
F() { ( close_fds; unset PYTHONPATH; export LD_LIBRARY_PATH=$B/fuse; exec timeout 60 $B/fuse/"$@" -c $D/etc/ceph.conf -k $D/etc/ceph.client.admin.keyring --run-dir=$D/ceph-run --admin-socket= --log-file= $B/mnt ); }
fs_mount() { mkdir -p $B/mnt; F ceph-fuse -n client.admin --fuse_allow_other=false >$B/fuse.log 2>&1; mountpoint -q $B/mnt || { say "ceph-fuse FAILED"; tail -5 $B/fuse.log; return 1; }; }
rbd_mount() { mkdir -p $B/mnt; F rbd-fuse >$B/fuse.log 2>&1; mountpoint -q $B/mnt || { say "rbd-fuse FAILED"; tail -5 $B/fuse.log; return 1; }; }
fuse_pid() { pgrep -f "^$B/fuse/$1 .*$B/mnt" | tail -1; }
rbd_c() { rm_client; bg podman run --rm --name $n-client --label $n=1 --net=host --security-opt label=disable -v $D/etc:/etc/ceph -v $(dirname $1):/m:ro --entrypoint "$2" ${IMG2:-$IMG} "${@:3}"; }
# fio_read IMAGE DEPTH SIZE: reads it from the start, 4 MiB each; fio's JSON is in $B/fio.json.
fio_read() { IMG2=$FIO_IMG rbd_c $B/x fio --name=r --ioengine=rbd --clientname=admin --pool=rbd --rbdname=$1 --rw=read --bs=4M --iodepth=$2 --size=$3 --output-format=json >$B/fio.json 2>$B/fio.err &&
  python3 -I -c 'import json,sys; s=sys.stdin.read(); j=json.loads(s[s.index("{"):])["jobs"][0]; sys.exit(j["error"] or not j["read"]["io_bytes"])' <$B/fio.json 2>/dev/null && return 0
  say "FAILED: fio, $LABEL, $2 at once: $(cat $B/fio.err $B/fio.json | grep -v "^ *[]\"{}]" | grep . | head -3 | tr '\n' ' ' | cut -c1-300)"; return 1; }
say "cluster is up: $LABEL osd.$id, helper osd.$meta"
. "$FILE"; rc=$?; say "rc $rc"; exit $rc
