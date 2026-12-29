#!/bin/bash
# cluster.sh STORE FILE: a cluster of its own with one OSD to measure (STORE: nvosd, nvosd-no-poll or bluestore), size 1,
# and a small BlueStore one (class "meta") for the metadata of S3, the same for all; then runs FILE (bash, with the
# functions below), and takes all of it away again. No root. From run.sh; needs what prepare.sh makes.
#   SIZE  GiB of the store (9), CORES of nvosd-osd (4), WORK (build/model-load), MIN_FREE GiB that must stay free (20)
#   SHIM=0 CLASSES=0: without cls_shim.cc, and with the object classes of our own build only
set -uo pipefail
H=$(cd "$(dirname "$0")" && pwd) R=$(cd "$(dirname "$0")/../.." && pwd) n=${PREFIX:-nvload}; B=${WORK:-$R/build/model-load}
LABEL=$1 STORE=${1%-no-poll} FILE=$(readlink -f "$2") SIZE=${SIZE:-9} CORES=${CORES:-4} RGWPORT=${RGWPORT:-23180}; OSDARGS=; [[ $1 != *-no-poll ]] || OSDARGS=--no-poll
[[ $STORE == nvosd || $STORE == bluestore ]] && [[ -f $FILE ]] || { sed -n 2,7p "$0"; exit 2; }
g=$(df --output=avail -BG $R/build | tail -1 | tr -dc 0-9); ((g >= ${MIN_FREE:-20} + SIZE + 1)) || { echo "only $g GB free"; exit 98; }
mkdir -p $B/lane/build/nvosd/tools && cd $B/lane || exit 1
rm -rf scripts; cp -r $R/scripts scripts; [[ -e build/nvosd/tools/osd ]] || ln -s $R/build/nvosd/tools/osd build/nvosd/tools/osd
sed -i "s/nvosd-mon/$n-mon/g; s/nvosd-mgr/$n-mgr/g; s/nvosd-osd\\\$/$n-osd\\\$/g; s/\\^nvosd-(/^$n-(/g; s/== nvosd-osd\\*/== $n-osd*/; s/nvosd=1/$n=1/g" scripts/*
[[ ${SHIM:-1} == 0 ]] || { printf '#!/bin/bash\nLD_PRELOAD=%s exec %s "$@"\n' $B/cls_shim.so $R/build/nvosd/tools/osd/nvosd-osd >$B/osd-shim.sh; chmod +x $B/osd-shim.sh; export NVOSD_OSD=$B/osd-shim.sh; }
export MON_PORT=${MON_PORT:-23140}; tc=scripts/test-cluster.sh D=$PWD/build/cluster IMG=${IMG:-quay.io/ceph/ceph:v21.2.0}
c() { $tc ceph "$@"; }
cold() { sync "$@"; local f; for f; do dd if="$f" iflag=nocache count=0 status=none || return 1; done
  (($(fincore -nbo RES "$@" | paste -sd+ | bc) < 4194304)) || { echo "still in the page cache: $*"; return 1; }; }
say() { echo "$(date +%T) $*"; }
ct() { local name=$1; shift; podman run -d --name $n-$name --label $n=1 --net=host -v $D/etc:/etc/ceph:z --entrypoint "$1" $IMG "${@:2}" >/dev/null; }
down() { mountpoint -q $B/mnt && fusermount3 -u $B/mnt; for p in build/osd*.pid; do [[ -f $p ]] && { i=${p#build/osd}; $tc nvosd-stop ${i%.pid}; }; done
  podman rm -f -t 10 $n-rgw $n-mds; $tc down; $tc purge; }
cleanup() { trap - EXIT; mkdir -p $B/logs; for x in rgw mds osd${id:-9}; do podman logs --tail 3000 $n-$x >$B/logs/$x.log 2>&1; done; cp build/osd*.log $B/logs/; [[ $rc == 0 ]] || c -s >$B/logs/status 2>&1; down >$B/logs/down 2>&1; }
[[ ! -e build/cluster ]] || down >/dev/null 2>&1
rc=1; trap cleanup EXIT; trap "exit 1" TERM INT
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
A() { podman exec -i $n-mon radosgw-admin "$@"; }
rgw_up() { pool .rgw.root ${RGWMETA:-meta} rgw 8; pool m.index meta rgw 8; pool m.data data rgw; pool m.extra meta rgw 8; pool all.index data rgw 8; pool all.data data rgw; pool all.extra data rgw 8
  c auth get-or-create client.rgw.a mon 'allow rw' osd 'allow rwx' >$D/etc/ceph.client.rgw.a.keyring; chmod 644 $D/etc/ceph.client.rgw.a.keyring
  A realm create --rgw-realm=m --default && A zonegroup create --rgw-zonegroup=m --master --default && A zone create --rgw-zonegroup=m --rgw-zone=m --master --default || return 1
  for r in m all; do A zonegroup placement add --rgw-zonegroup=m --placement-id=$r
    A zone placement add --rgw-zone=m --placement-id=$r --data-pool=$r.data --index-pool=$r.index --data-extra-pool=$r.extra || return 1; done
  A period update --commit || return 1
  A user create --uid=u --display-name=u --access-key=testkey --secret-key=testsecret || return 1
  ct rgw radosgw -f -n client.rgw.a --rgw-realm=m --rgw-zonegroup=m --rgw-zone=m --keyring=/etc/ceph/ceph.client.rgw.a.keyring --rgw-frontends="beast endpoint=127.0.0.1:$RGWPORT" --default-log-to-stderr=true --default-log-to-file=false
  for _ in $(seq 40); do curl -s -o /dev/null http://127.0.0.1:$RGWPORT && return 0; sleep 1; done; return 1; }
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user testkey:testsecret "$@"; }
s3_put() { # s3_put m|all FILE... (all: the index is on the measured store too)
  local r=$1 f; shift; s3 -X PUT http://127.0.0.1:$RGWPORT/model-$r -d "<CreateBucketConfiguration><LocationConstraint>m:$r</LocationConstraint></CreateBucketConfiguration>" || return 1
  for f; do s3 -T $(readlink -f $f) -H "x-amz-content-sha256: UNSIGNED-PAYLOAD" http://127.0.0.1:$RGWPORT/model-$r/$(basename $f) || return 1; done; }
fs_up() { c config set mds mds_root_ino_uid $(id -u); c config set mds mds_root_ino_gid $(id -g); pool fs.meta data cephfs 8; pool fs.data data cephfs; c fs new m fs.meta fs.data >/dev/null 2>&1 || return 1
  c auth get-or-create mds.a mon 'profile mds' mgr 'profile mds' mds 'allow *' osd 'allow *' >$D/etc/ceph.mds.a.keyring; chmod 644 $D/etc/ceph.mds.a.keyring
  ct mds ceph-mds -f -i a --keyring /etc/ceph/ceph.mds.a.keyring --default-log-to-stderr=true --default-log-to-file=false
  for _ in $(seq 40); do c mds stat 2>/dev/null | grep -q "up:active" && return 0; sleep 1; done; return 1; }
F() { ( unset PYTHONPATH; export LD_LIBRARY_PATH=$B/fuse; exec timeout 60 $B/fuse/"$@" -c $D/etc/ceph.conf -k $D/etc/ceph.client.admin.keyring --run-dir=$D/ceph-run --admin-socket= --log-file= $B/mnt ); }
fs_mount() { mkdir -p $B/mnt; F ceph-fuse -n client.admin --fuse_allow_other=false >$B/fuse.log 2>&1; mountpoint -q $B/mnt || { say "ceph-fuse FAILED"; tail -5 $B/fuse.log; return 1; }; }
rbd_mount() { mkdir -p $B/mnt; F rbd-fuse >$B/fuse.log 2>&1; mountpoint -q $B/mnt || { say "rbd-fuse FAILED"; tail -5 $B/fuse.log; return 1; }; }
umnt() { mountpoint -q $B/mnt || return 0; fusermount3 -u $B/mnt; for _ in $(seq 40); do mountpoint -q $B/mnt || return 0; sleep 0.3; done; return 1; }
fuse_pid() { pgrep -f "^$B/fuse/$1 .*$B/mnt" | tail -1; }
rbd_c() { podman run --rm --net=host --security-opt label=disable -v $D/etc:/etc/ceph -v $(dirname $1):/m:ro --entrypoint "$2" ${IMG2:-$IMG} "${@:3}"; }
say "cluster is up: $LABEL osd.$id, helper osd.$meta"
. "$FILE"; rc=$?; say "rc $rc"; exit $rc
