# For cluster.sh: what the first reads after a start cost (#174). The model's first file as an image, read through librbd,
# 4 MiB each, at 1, 8 and 32 at once (THREADS), RUNS (3) times, with the data cache on and off in turn. After each start:
#   first  the image, with nothing cached          full  the image again: the cache is full, and of other data than is read
#   warm   its first HIT (512) MiB                 hit   the same again, from the cache
# The image must be larger than the data cache (three fifths of osd_memory_target at most), or "full" is hits, too: the
# table says what part came from the drive. Lines "C {json}", then the table (cold.py).
# For nvosd and nvosd-no-poll. Some 6 minutes for 4 GB:
#   MODEL_DIR=... bench/model-load/cluster.sh nvosd bench/model-load/cold.sh
[[ $STORE == nvosd ]] || { say "cold.sh is for nvosd only"; exit 2; }
ok=0 SRC=($MODEL_DIR/*.safetensors); f=$(readlink -f "${SRC[0]}"); z=$(($(stat -Lc %s "$f") >> 22 << 22)); h=$((${HIT:-512} << 20)); ((h <= z)) || h=$z
cold $f || exit 1
pool rbd data rbd; rbd_c $f rbd import --no-progress /m/$(basename $f) rbd/m || exit 1; cold $f; say "written"
# Of the whole OSD: page faults, CPU in ticks of 10 ms (user, system), bytes read from the drive.
now() { sed 's/.*) //' /proc/$p/stat | awk '{printf "%s %s %s ", $8, $12, $13}'; awk '/^read_bytes/ {print $2}' /proc/$p/io; }
pass() { local a b; a=$(now); fio_read m $2 $3 || return 1; b=$(now)   # pass NAME DEPTH SIZE
  python3 -I -c '
import json,sys; s=sys.stdin.read(); j=json.loads(s[s.index("{"):])["jobs"][0]["read"]; g=j["io_bytes"]/1e9
f,u,y,r=(int(y)-int(x) for x,y in zip(sys.argv[5].split(),sys.argv[6].split()))
print("C", json.dumps({"cache":sys.argv[1],"pass":sys.argv[2],"depth":int(sys.argv[3]),"run":int(sys.argv[4]),"GBps":round(j["bw_bytes"]/1e9,3),"faults_per_GB":round(f/g),"user_s_per_GB":round(u/100/g,3),"system_s_per_GB":round(y/100/g,3),"from_drive":round(r/1e9/g,3),"peak_rss_mib":int(sys.argv[7])//1024}))' \
    $cache $1 $2 $r "$a" "$b" $(awk '/^VmHWM/ {print $2}' /proc/$p/status) <$B/fio.json >$B/cold.line && tee -a $B/cold.out <$B/cold.line; }
depths=(${THREADS:-1 8 32}) caches=(on off) base=$OSDARGS; : >$B/cold.out   # base: nvosd-no-poll's option
for r in $(seq ${RUNS:-3}); do for d in "${depths[@]}"; do for cache in "${caches[@]}"; do
  OSDARGS=$base; [[ $cache == on ]] || OSDARGS="$base --cache-mb 0"
  { restart && p=$(osd_pid) && pass first $d $z && pass full $d $z && { [[ $cache == off ]] || { pass warm $d $h && pass hit $d $h; }; }; } || { ok=1; say "FAILED: cache $cache, $d at once, run $r"; }
done; done; caches=(${caches[1]} ${caches[0]}); done   # (not in a pipe: a signal would wait for its end)
python3 -I $H/cold.py $B/cold.out || ok=1
[[ $ok == 0 ]]
