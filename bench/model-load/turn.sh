# For cluster.sh: one store, every way to it, every loader, once. Lines "R {json}" are the results (sum.py).
# A way that fails is named, and the others still run.
ok=0; : ${THREADS:=1 8 32} ${DEV:=cuda:0} ${MODEL:=$(basename $MODEL_DIR)}
export AWS_ACCESS_KEY_ID=$S3KEY AWS_SECRET_ACCESS_KEY=testsecret AWS_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true AWS_ENDPOINT_URL=http://127.0.0.1:$RGWPORT RUNAI_STREAMER_S3_ENDPOINT=http://127.0.0.1:$RGWPORT RUNAI_STREAMER_S3_USE_VIRTUAL_ADDRESSING=0
SRC=($MODEL_DIR/*.safetensors); N=(); for f in "${SRC[@]}"; do N+=($(basename $f)); done
L() { WATCH="osd:$(osd_pid) $W" bg timeout -k 10 200 $PY $H/load.py "$@" 2>$B/err >$B/out || { ok=1; say "FAILED: $STORE $MODEL $path $*"; grep -E "Error|error" $B/err | tail -3 | cut -c1-300; return; }
  echo "R $(tail -1 $B/out | sed "s/^{/{\"store\": \"$LABEL\", \"model\": \"$MODEL\", \"path\": \"$path\", \"turn\": ${TURN:-0}, /")"; }
src_cold() { cold $(readlink -f "${SRC[@]}"); }   # what is written is read cold, and none of it stays
empty() { local i; for i in $(seq 60); do [[ -z $(podman exec $n-mon rados -p $1 ls | head -1) ]] && return; sleep 1; done; }
fsrun() { end_fuse && restart && $1 || return 1; W="fuse:$(fuse_pid $2)"; L $3 $4 $DEV "${N[@]/#/$B/mnt/}"; }

s3_way() { rgw_up >$B/rgw_up.log 2>&1 || { tail -2 $B/rgw_up.log; return 1; }; W="rgw:$(podman inspect -f '{{.State.Pid}}' $n-rgw)"
  s3_put m "${SRC[@]}" && src_cold || return 1; say "s3: written"
  local t; for t in $THREADS; do restart || return 1; L runai $t $DEV "${N[@]/#/s3://model-m/}"; done; }
s3_off() { local f; ! rgw_runs || for f in "${N[@]}"; do s3 -X DELETE http://127.0.0.1:$RGWPORT/model-m/$f; done; A gc process --include-all; rm_ours $n-rgw; [[ $1 == 0 ]] && empty m.data || c osd pool rm m.data m.data --yes-i-really-really-mean-it; } >/dev/null 2>&1
cephfs_way() { fs_up && fs_mount || return 1
  local i t; for i in "${!SRC[@]}"; do dd if="${SRC[i]}" of=$B/mnt/${N[i]} bs=8M status=none conv=fsync || return 1; done; src_cold || return 1; say "cephfs: written"
  fsrun fs_mount ceph-fuse vllm 1 || return 1; for t in $THREADS; do fsrun fs_mount ceph-fuse runai $t || return 1; done; fsrun fs_mount ceph-fuse read 32; }
cephfs_off() { ! mountpoint -q $B/mnt || { rm -f $B/mnt/*.safetensors; empty fs.data; }; end_fuse; rm_ours $n-mds; }
rbd_put() { pool rbd data rbd; local i f; for i in "${!SRC[@]}"; do f=$(readlink -f "${SRC[i]}"); rbd_c $f rbd import --no-progress /m/$(basename $f) rbd/${N[i]} || return 1; done; src_cold || return 1; say "rbd: written"; }
rbd_way() { local t; fsrun rbd_mount rbd-fuse vllm 1 || return 1; for t in $THREADS; do fsrun rbd_mount rbd-fuse runai $t || return 1; done; fsrun rbd_mount rbd-fuse read 32; }
librbd() { local d p a b z; z=$(($(stat -Lc %s "${SRC[0]}") >> 22 << 22)); ((z < 3300 << 20)) || z=$((3300 << 20)); for d in $THREADS; do restart || return 1; p=$(osd_pid); a=$(awk '{print $14+$15}' /proc/$p/stat); fio_read ${N[0]} $d $z || { ok=1; continue; }
  b=$(awk '{print $14+$15}' /proc/$p/stat); python3 -I -c '
import json,sys; s=sys.stdin.read(); r=json.loads(s[s.index("{"):])["jobs"][0]["read"]
print("R", json.dumps({"store":sys.argv[1],"model":sys.argv[2],"path":"librbd","turn":int(sys.argv[3]),"loader":"fio","threads":int(sys.argv[4]),"s":r["runtime"]/1000,"GBps":round(r["bw_bytes"]/1e9,3),"bytes":r["io_bytes"],"osd_cpu_s":int(sys.argv[5])/100}))' $LABEL $MODEL ${TURN:-0} $d $((b-a)) <$B/fio.json || ok=1; done; }

way() { path=$1; shift; "$@" || { ok=1; say "FAILED: $STORE $MODEL $path; the other ways go on"; return 1; }; }
src_cold || exit 1
way s3 s3_way; s3_off $?
way cephfs cephfs_way; cephfs_off
if way rbd rbd_put; then way rbd rbd_way; end_fuse; way librbd librbd; fi
df -h $B | tail -1; [[ $ok == 0 ]]
