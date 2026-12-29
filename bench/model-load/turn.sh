# For cluster.sh: one store, every way to it, every loader, once. Lines "R {json}" are the results (sum.py).
ok=0
export AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret AWS_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true AWS_ENDPOINT_URL=http://127.0.0.1:$RGWPORT RUNAI_STREAMER_S3_ENDPOINT=http://127.0.0.1:$RGWPORT RUNAI_STREAMER_S3_USE_VIRTUAL_ADDRESSING=0
SRC=($MODEL_DIR/*.safetensors); N=(); for f in "${SRC[@]}"; do N+=($(basename $f)); done
cold $(readlink -f "${SRC[@]}") || exit 1   # what is written next is read cold; none of it stays
L() { WATCH="osd:$(osd_pid) $W" timeout 200 $PY $H/load.py "$@" 2>$B/err >$B/out || { ok=1; say "FAILED: $STORE $MODEL $path $*"; grep -E "Error|error" $B/err | tail -3 | cut -c1-300; return; }
  echo "R $(tail -1 $B/out | sed "s/^{/{\"store\": \"$LABEL\", \"model\": \"$MODEL\", \"path\": \"$path\", \"turn\": ${TURN:-0}, /")"; }
path=s3; rgw_up >$B/rgw_up.log 2>&1 || { say "rgw FAILED"; exit 1; }; W="rgw:$(podman inspect -f '{{.State.Pid}}' $n-rgw)"
s3_put m "${SRC[@]}" || exit 1; cold $(readlink -f "${SRC[@]}"); say "s3: written"
for t in $THREADS; do restart || exit 1; L runai $t $DEV "${N[@]/#/s3://model-m/}"; done
for f in "${N[@]}"; do s3 -X DELETE http://127.0.0.1:$RGWPORT/model-m/$f; done; A gc process --include-all >/dev/null 2>&1; podman rm -f -t 5 $n-rgw >/dev/null
for _ in $(seq 60); do [[ -z $(podman exec $n-mon rados -p m.data ls | head -1) ]] && break; sleep 1; done
path=cephfs; fs_up && fs_mount || { say "cephfs FAILED"; exit 1; }
for i in "${!SRC[@]}"; do dd if="${SRC[i]}" of=$B/mnt/${N[i]} bs=8M status=none conv=fsync || exit 1; done; cold $(readlink -f "${SRC[@]}"); say "cephfs: written"
fsrun() { umnt; restart && $1 || exit 1; W="fuse:$(fuse_pid $2)"; L $3 $4 $DEV "${N[@]/#/$B/mnt/}"; }
fsrun fs_mount ceph-fuse vllm 1; for t in $THREADS; do fsrun fs_mount ceph-fuse runai $t; done; fsrun fs_mount ceph-fuse read 32
rm -f $B/mnt/*.safetensors; for _ in $(seq 60); do [[ -z $(podman exec $n-mon rados -p fs.data ls | head -1) ]] && break; sleep 1; done; umnt; podman rm -f -t 5 $n-mds >/dev/null
path=rbd; pool rbd data rbd; for i in "${!SRC[@]}"; do rbd_c $(readlink -f "${SRC[i]}") rbd import --no-progress /m/$(basename $(readlink -f "${SRC[i]}")) rbd/${N[i]} || exit 1; done; cold $(readlink -f "${SRC[@]}"); say "rbd: written"
fsrun rbd_mount rbd-fuse vllm 1; for t in $THREADS; do fsrun rbd_mount rbd-fuse runai $t; done; fsrun rbd_mount rbd-fuse read 32; umnt
for d in $THREADS; do restart; p=$(osd_pid); a=$(awk '{print $14+$15}' /proc/$p/stat)
  j=$(IMG2=$FIO_IMG rbd_c $B/x fio --name=r --ioengine=rbd --clientname=admin --pool=rbd --rbdname=${N[0]} --rw=read --bs=4M --iodepth=$d --size=3300M --output-format=json 2>/dev/null)
  b=$(awk '{print $14+$15}' /proc/$p/stat); python3 -I -c '
import json,sys; j=json.loads(sys.argv[1][sys.argv[1].index("{"):])["jobs"][0]; r=j["read"]
print("R", json.dumps({"store":sys.argv[2],"model":sys.argv[3],"path":"librbd","turn":int(sys.argv[4]),"loader":"fio","threads":int(sys.argv[5]),"s":r["runtime"]/1000,"GBps":round(r["bw_bytes"]/1e9,3),"bytes":r["io_bytes"],"osd_cpu_s":int(sys.argv[6])/100}))' "$j" $LABEL $MODEL ${TURN:-0} $d $((b-a)) || ok=1; done
df -h /home | tail -1; [[ $ok == 0 ]]
