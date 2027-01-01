# For cluster.sh: every one of $CASES once. Lines "R {json}" are the results (sum.py). Each case has a store of its own:
# written, the OSD restarted, read from the drive, read once whole, read again, written again. A case that fails is
# named, and the others still run.
ok=0 PGS=${PGS:-32} store=$R/build/nvosd/tools/store/nvosd-store
# What the store may keep in memory, $mem; the same for both stores:
#   small  64 MiB of metadata, and all data that is read. nvosd: with a fixed data cache that takes all of a core's
#          share, the index gets its least, 32 MiB for each core (store/memory_target.h), whatever else the process
#          holds. BlueStore: a cache of 4 GiB + 48 MiB, of which its onodes and RocksDB have 24 MiB each; and 16 MiB
#          for RocksDB's onodes, which without autotuning have a cache of their own (rocksdb_cache_size, else 512
#          MiB). A fixed split is worse for it than one that follows the need, as nvosd's one index does.
#   full   Ceph's default, osd_memory_target = 4 GiB, and each store shares it out by itself
# RocksDB's log and tables go past the page cache (bluefs_buffered_io is on by default), as all else of both stores:
# else the kernel has a second cache for BlueStore. The OSD's own benchmark at each start is left out. (That BlueStore
# has its settings for an SSD is in scripts/test-cluster.sh.)
settings() { local conf=$D/etc/ceph.conf; [[ -f $D/base.conf ]] || cp $conf $D/base.conf
  { cat $D/base.conf; printf '[osd.%s]\nosd_memory_target = 4294967296\n' $id
    [[ $STORE == nvosd ]] || printf '%s\n' "bluefs_buffered_io = false" "osd_mclock_skip_benchmark = true"
    [[ $STORE == nvosd || $mem == full ]] || printf '%s\n' "bluestore_cache_autotune = false" "bluestore_cache_size = $((4144 << 20))" \
      "bluestore_cache_meta_ratio = 0.00579151" "bluestore_cache_kv_ratio = 0.00579151" "bluestore_cache_kv_onode_ratio = 0" "rocksdb_cache_size = $((16 << 20))"; } >$conf.new && mv $conf.new $conf
  OSDARGS=${OSD_CPUS:+--cpus $OSD_CPUS}; [[ $mem == full ]] || OSDARGS+=" --cache-mb 4096"; }
client() { local on=(); [[ -z ${CLIENT_CPUS:-} ]] || on=(taskset -c $CLIENT_CPUS)
  bg timeout -k 5 ${STAGE_LIMIT:-120} env LD_LIBRARY_PATH=$B/lib "${on[@]}" $B/client $D/etc/ceph.conf $D/etc/ceph.client.admin.keyring keys $kind $klen $shape $vsize $entries $CLIENTS "$@" >$B/out 2>$B/err ||
    { say "FAILED: $case, $*: $(tail -2 $B/err | tr '\n' ' ' | cut -c1-300)"; return 1; }; emit <$B/out; }
emit() { sed "s/^{/R {\"store\": \"$STORE\", \"mem\": \"$mem\", \"kind\": \"$kind\", \"klen\": $klen, \"shape\": \"$shape\", \"value\": $vsize, \"entries\": $entries, \"turn\": ${TURN:-0}, /"; }
io_of() { local k v; while read -r k v; do [[ $k != write_bytes: ]] || { echo $v; return 0; }; done </proc/$1/io; return 1; } 2>/dev/null
kb() { sed -n "s/^$2:[[:space:]]*\([0-9]*\) kB/\1/p" /proc/$1/status; }
# Stops the OSD; $written: what it wrote to its drive in its life, with the checkpoint that it ends with. (The last look
# before it is gone, some 2 ms: it still tells the monitors after that checkpoint.)
stop_osd() { local p v; p=$(osd_pid); rm -f $B/io
  ( close_fds; last=; while v=$(io_of $p); do last=$v; done; echo $last >$B/io ) & v=$!
  end_osd || return 1; wait $v; written=$(<$B/io); [[ $written ]]; }
end_osd() { if [[ $STORE == nvosd ]]; then $tc nvosd-stop $id; else podman stop -t 60 $n-osd$id; fi >/dev/null 2>&1; }
start_osd() { if [[ $STORE == nvosd ]]; then $tc nvosd-start $id $OSDARGS >/dev/null 2>&1; return; fi
  $tc bluestore-start $id nosync >/dev/null 2>&1 && { [[ ! ${OSD_CPUS:-} ]] || taskset -acp $OSD_CPUS $(osd_pid) >/dev/null; }; }
mkfs() { local d=/var/lib/ceph/osd/ceph-$id
  if [[ $STORE == nvosd ]]; then rm -f $D/osd/$id/block; $R/build/nvosd/tools/osd/nvosd-osd --osd-data $D/osd/$id --mkfs --size $SIZE --cores $CORES >/dev/null; return; fi
  find $D/osd/$id -mindepth 1 ! -name keyring ! -name fsid -delete   # the same OSD, with an empty store
  podman run --rm --name $n-mkfs --label $n=1 --net=host -v $D/etc:/etc/ceph:z -v $D/osd/$id:$d:z --entrypoint ceph-osd $IMG --mkfs -i $id --osd-uuid $(<$D/osd/$id/fsid) \
    --osd-objectstore bluestore --bluestore-debug-enforce-settings=ssd --bluestore-block-create=true --bluestore-block-size $((SIZE << 30)) --osd-data $d --keyring $d/keyring --default-log-to-file=false >$B/mkfs.log 2>&1; }
clean() { local i s; for i in $(seq 100); do s=$(c pg stat 2>/dev/null); [[ $s != "$((PGS + 1)) pgs: $((PGS + 1)) active+clean;"* ]] || return 0; sleep 0.2; done; echo "not clean: $s"; return 1; }
# The manager's pool can begin on the OSD that is measured, and then moves to the helper: before it is there, that OSD
# must not be emptied, else its objects are lost and the cluster is never clean. (Asked of the PG itself: what the
# manager lists can be from before the move.)
mgr_moved() { local i; [[ ! ${MOVED:-} ]] || return 0; for i in $(seq 200); do
    c tell 1.0 query -f json 2>/dev/null | python3 -I -c 'import json, sys
p = json.load(sys.stdin); sys.exit(p["state"] != "active+clean" or p["acting"] != [int(sys.argv[1])])' $meta 2>/dev/null && { MOVED=1; return 0; }; sleep 0.3; done
  echo "the manager's pool is not on the helper OSD"; return 1; }
fresh() { mgr_moved || return 1; c osd pool rm keys keys --yes-i-really-really-mean-it >/dev/null 2>&1; end_osd; settings
  mkfs && start_osd && pool keys data rados $PGS && clean; }
# Before the restart both stores put their metadata in order: nvosd ends with a checkpoint, and BlueStore's RocksDB is
# compacted, so that none of that runs behind the reads. The size of the metadata is that after it: the
# index, or RocksDB's tables.
settle() { [[ $STORE == nvosd ]] || { c tell osd.$id compact >/dev/null 2>&1 && idx=$(c tell osd.$id bluefs files list -f json 2>/dev/null | python3 -I -c 'import json, sys
n = [f["size"] for f in json.load(sys.stdin) if f["name"].endswith(".sst")]; assert n; print(sum(n))'); }; }
index() { [[ $STORE == nvosd ]] || { echo 0 $idx; return; }; $store $D/osd/$id/block stats | awk '{o += $4; i += $NF} END {if (!NR) exit 1; print o, i}'; }
use() { case=$1; IFS=: read -r kind klen shape vsize entries mem <<<"$1"; mem=${mem:-small}; }
one() { use $1; local before objs idx= ops
  fresh || { say "FAILED: $case: no empty store"; return 1; }
  client fill:16 || return 1
  settle && stop_osd && read -r objs idx < <(index) && cold $D/osd/$id/block && start_osd || { say "FAILED: $case: the restart"; return 1; }
  echo "{\"stage\": \"index\", \"depth\": 0, \"bytes\": $idx, \"objects\": $objs}" | emit
  client cold:1:$SECS cold:16:$SECS all:16 read:1:$SECS read:16:$SECS || return 1
  echo "{\"stage\": \"memory\", \"depth\": 0, \"kib\": $(kb $(osd_pid) VmRSS)}" | emit
  before=$(io_of $(osd_pid)); client write:1:$SECS write:16:$SECS || return 1
  ops=$(sed -n 's/.*"ops": \([0-9]*\).*/\1/p' $B/out | paste -sd+ | bc)
  echo "{\"stage\": \"peak\", \"depth\": 0, \"kib\": $(kb $(osd_pid) VmHWM)}" | emit
  stop_osd || { say "FAILED: $case: the stop"; return 1; }
  echo "{\"stage\": \"drive\", \"depth\": 0, \"bytes\": $((written - before)), \"ops\": $ops}" | emit; }
[[ ${ONLY_FUNCTIONS:-} ]] || for x in $CASES; do t1=$SECONDS; one $x || ok=1; say "$x: $((SECONDS - t1)) s"; done
[[ $ok == 0 ]]
