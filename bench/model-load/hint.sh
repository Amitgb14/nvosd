# For cluster.sh: what the load of a model does to the hits of a KV cache on the same OSD, without and with the hint
# that the model's data is not to be cached (hint.py). A cache of CACHE_MB (384) in all. For nvosd only: BlueStore's cache does
# not come to hold all of the hot data in this way. Two minutes. Needs the image IMG only:
#   SHIM=0 CLASSES=0 SIZE=4 bench/model-load/cluster.sh nvosd bench/model-load/hint.sh
: ${CACHE_MB:=384}; [[ $STORE == nvosd ]] || { say "hint.sh is for nvosd only"; exit 2; }
pool kv data rados; pool rbd data rbd
OSDARGS="${OSDARGS:-} --cache-mb $((CACHE_MB / CORES))"   # (it is for each core)
hint() { rm_client; bg podman run --rm --name $n-client --label $n=1 --net=host --security-opt label=disable -v $D/etc:/etc/ceph -v $H:/b:ro -v $B/io:/io:ro \
  -e HOT -e OTHER=$((CACHE_MB * 3)) -e MODEL -e ROUNDS -e RATE --entrypoint python3 $IMG -I /b/hint.py $1 $LABEL; }
mkdir -p $B/io; echo 0 >$B/io/bytes
hint fill && restart && p=$(osd_pid) && [[ -r /proc/$p/io ]] || { say "FAILED: no data, or no counters of the OSD"; exit 1; }
( close_fds; while b=$(awk '/^read_bytes/ {print $2}' /proc/$p/io 2>/dev/null) && [[ $b ]]; do echo $b >$B/io/new && mv $B/io/new $B/io/bytes; sleep 0.05; done ) &
hint run
