# For cluster.sh, outside the turns that count. The OSD's CPU as it polls by default (2 ms before it sleeps) and with --no-poll
# (nvosd; BlueStore: as it is), $RUNS times in turn; then one run with NVOSD_LAT of librbd's 4 MiB reads, 8 at once.
ok=0
SRC=($MODEL_DIR/*.safetensors); f=$(readlink -f "${SRC[0]}")
cold $f || exit 1
ticks() { awk '{print $14+$15}' /proc/$1/stat; }
pool rbd data rbd; rbd_c $f rbd import --no-progress /m/$(basename $f) rbd/m || exit 1; cold $f; say "written"
FIO() { IMG2=$FIO_IMG rbd_c $B/x fio --name=r --ioengine=rbd --clientname=admin --pool=rbd --rbdname=m --rw=read --bs=4M --iodepth=$1 --size=$((($(stat -Lc %s $f) >> 22) << 22)) --output-format=json 2>/dev/null; }
one() { restart || return 1; p=$(osd_pid); sleep 1; a=$(ticks $p); sleep 3; b=$(ticks $p); echo "idle $mode: $((b-a)) ticks of 10 ms in 3 s"
  for q in 1 8; do [[ $q == 1 ]] || { restart || return 1; p=$(osd_pid); }; a=$(ticks $p); j=$(FIO $q); b=$(ticks $p)
    python3 -I -c '
import json,sys; j=json.loads(sys.argv[1][sys.argv[1].index("{"):])["jobs"][0]["read"]
print("X", json.dumps({"store":sys.argv[2],"mode":sys.argv[3],"qd":int(sys.argv[4]),"s":j["runtime"]/1000,"GBps":round(j["bw_bytes"]/1e9,3),"osd_cpu_s_per_GB":round(int(sys.argv[5])/100/(j["io_bytes"]/1e9),3)}))' "$j" $STORE "$mode" $q $((b-a)) || return 1; done; }
modes=(default); [[ $STORE != nvosd ]] || modes=(default no-poll)
for r in $(seq ${RUNS:-3}); do for mode in "${modes[@]}"; do OSDARGS=; [[ $mode == default ]] || OSDARGS=--$mode; one || ok=1; done; modes=($(printf '%s\n' "${modes[@]}" | tac)); done
if [[ $STORE == nvosd ]]; then OSDARGS=; export NVOSD_LAT=1; restart || ok=1; l=$(wc -l <build/osd$id.log); p=$(osd_pid)
  for pass in first second; do rm -f $B/stop; python3 -I $H/where.py $p $B/stop >$B/where.$pass & sleep 0.2; j=$(FIO 8); touch $B/stop; wait $!; echo "$pass read of the image:"; cut -c1-420 $B/where.$pass
    python3 -I -c 'import json,sys; j=json.loads(sys.argv[1][sys.argv[1].index("{"):])["jobs"][0]["read"]; print("  GB/s", round(j["bw_bytes"]/1e9,3))' "$j"; sleep 8; done; unset NVOSD_LAT
  python3 -I -c 'import json,sys; j=json.loads(sys.argv[1][sys.argv[1].index("{"):])["jobs"][0]["read"]; print("LAT run: GB/s", round(j["bw_bytes"]/1e9,3), "client mean ms", round(j["clat_ns"]["mean"]/1e6,2))' "$j" || ok=1
  tail -n +$((l+1)) build/osd$id.log | grep -E "timing at|read latency|hop to|arrival->reply|store reads|msgr:|aio:|reads|disk|check" | cut -c1-260 | head -80; fi
[[ $ok == 0 ]]
