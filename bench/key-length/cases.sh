# For cluster.sh: every one of $CASES once. Lines "R {json}" are the results (sum.py). Each case has a store of its own:
# written, the OSD restarted, read from the drive, read once whole, read again, written again. A case that fails is
# named, and the others still run.
ok=0 PGS=${PGS:-32} store=$R/build/nvosd/tools/store/nvosd-store
# With a fixed data cache that takes all of a core's share, the index gets its least: 32 MiB for each core
# (store/memory_target.h), whatever else the process holds. No more than what is read goes in the data cache.
OSDARGS="--cache-mb 4096${OSD_CPUS:+ --cpus $OSD_CPUS}"
client() { local on=(); [[ -z ${CLIENT_CPUS:-} ]] || on=(taskset -c $CLIENT_CPUS)
  bg timeout -k 5 ${STAGE_LIMIT:-120} env LD_LIBRARY_PATH=$B/lib "${on[@]}" $B/client $D/etc/ceph.conf $D/etc/ceph.client.admin.keyring keys $kind $klen $shape $vsize $entries $CLIENTS "$@" >$B/out 2>$B/err ||
    { say "FAILED: $case, $*: $(tail -2 $B/err | tr '\n' ' ' | cut -c1-300)"; return 1; }; emit <$B/out; }
emit() { sed "s/^{/R {\"kind\": \"$kind\", \"klen\": $klen, \"shape\": \"$shape\", \"value\": $vsize, \"entries\": $entries, \"turn\": ${TURN:-0}, /"; }
io_of() { local k v; while read -r k v; do [[ $k != write_bytes: ]] || { echo $v; return 0; }; done </proc/$1/io; return 1; } 2>/dev/null
kb() { sed -n "s/^$2:[[:space:]]*\([0-9]*\) kB/\1/p" /proc/$1/status; }
# Stops the OSD; $written: what it wrote to its drive in its life, with the checkpoint that it ends with. (The last look
# before it is gone, some 2 ms: it still tells the monitors after that checkpoint.)
stop_osd() { local p v; p=$(osd_pid); rm -f $B/io
  ( close_fds; last=; while v=$(io_of $p); do last=$v; done; echo $last >$B/io ) & v=$!
  $tc nvosd-stop $id >/dev/null 2>&1 || return 1; wait $v; written=$(<$B/io); [[ $written ]]; }
start_osd() { $tc nvosd-start $id $OSDARGS >/dev/null 2>&1; }
clean() { local i s; for i in $(seq 100); do s=$(c pg stat 2>/dev/null); [[ $s != "$((PGS + 1)) pgs: $((PGS + 1)) active+clean;"* ]] || return 0; sleep 0.2; done; echo "not clean: $s"; return 1; }
fresh() { c osd pool rm keys keys --yes-i-really-really-mean-it >/dev/null 2>&1; $tc nvosd-stop $id >/dev/null 2>&1; rm -f $D/osd/$id/block
  $R/build/nvosd/tools/osd/nvosd-osd --osd-data $D/osd/$id --mkfs --size $SIZE --cores $CORES >/dev/null && start_osd && pool keys data rados $PGS && clean; }
index() { $store $D/osd/$id/block stats | awk '{o += $4; i += $NF} END {if (!NR) exit 1; print o, i}'; }
use() { case=$1; IFS=: read -r kind klen shape vsize entries <<<"$1"; }
one() { use $1; local before objs idx ops
  fresh || { say "FAILED: $case: no empty store"; return 1; }
  client fill:16 || return 1
  stop_osd && read -r objs idx < <(index) && start_osd || { say "FAILED: $case: the restart"; return 1; }
  echo "{\"stage\": \"index\", \"depth\": 0, \"bytes\": $idx, \"objects\": $objs}" | emit
  client cold:1:$SECS cold:16:$SECS all:16 read:1:$SECS read:16:$SECS || return 1
  echo "{\"stage\": \"memory\", \"depth\": 0, \"kib\": $(kb $(osd_pid) VmRSS)}" | emit
  before=$(io_of $(osd_pid)); client write:1:$SECS write:16:$SECS || return 1
  ops=$(sed -n 's/.*"ops": \([0-9]*\).*/\1/p' $B/out | paste -sd+ | bc)
  stop_osd || { say "FAILED: $case: the stop"; return 1; }
  echo "{\"stage\": \"drive\", \"depth\": 0, \"bytes\": $((written - before)), \"ops\": $ops}" | emit; }
[[ ${ONLY_FUNCTIONS:-} ]] || for x in $CASES; do t1=$SECONDS; one $x || ok=1; say "$x: $((SECONDS - t1)) s"; done
[[ $ok == 0 ]]
