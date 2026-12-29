#!/bin/bash
# run.sh [DIR [CASE...]]: fetches the traces, builds the simulator and runs all cases (or those whose name
# holds one of CASE); results in DIR/res/CASE (DIR: build/cache-sim). table.py makes the tables.
# JOBS (4, at most 6) threads. Needs 3 GB of disk and 5 GB of memory, and three minutes or more.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd) dir=${1:-$here/../../build/cache-sim} jobs=${JOBS:-4}
shift || true
mkdir -p "$dir/res" && cd "$dir" && dir=$PWD
# Both are fetched, none is in this repository. AgentX is marked Apache-2.0; Mooncake's repository is under
# Apache-2.0, its folder of traces says nothing of its own.
fetch() {  # NAME SHA256 URL FORMAT SLOTS...: NAME.jsonl, and a .bin of it for each of SLOTS (see prep.py)
  local f=$1.jsonl slots
  if [ ! -s "$f" ]; then
    curl -sSfL --retry 3 "$3" -o "$1.part" || { echo "cannot fetch $3" >&2; exit 1; }
    mv "$1.part" "$f"
  fi
  echo "$2  $f" | sha256sum -c --quiet ||
    { echo "$dir/$f is not the file these results are from: delete it to fetch it again" >&2; exit 1; }
  for slots in "${@:5}"; do
    [ -s "$(bin "$1" "$slots")" ] && continue
    python3 "$here/prep.py" "$4" "$f" "$1.tmp" "$slots"
    mv "$1.tmp" "$(bin "$1" "$slots")"
  done
}
prep=$(sha256sum "$here/prep.py" | cut -c1-12)
bin() { echo "$1.$2.$prep.bin"; }  # (one made by another prep.py is not taken)
mooncake=https://raw.githubusercontent.com/kvcache-ai/Mooncake/1066808d935040e0692104cbf9f5bad316d2aee3/FAST25-release/traces
fetch conversation b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df $mooncake/conversation_trace.jsonl mooncake 0
fetch toolagent 48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71 $mooncake/toolagent_trace.jsonl mooncake 0
fetch agentx 29b6a19e751ff5230771519aab755f80a0f43a4ba9cf96b72d3a6a437ec99276 \
  https://huggingface.co/datasets/semianalysisai/cc-traces-weka-062126/resolve/23f152f6f0f9399a85901b89a6458def0ef16729/traces.jsonl agentx 32 128
g++ -std=c++20 -O2 -o sim "$here/sim.cc" -pthread

only=("$@")
run() {  # CASE ARGS...
  local name=$1 o ok=${#only[@]}
  shift
  for o in "${only[@]}"; do [[ $name != *$o* ]] || ok=0; done
  [ "$ok" = 0 ] || return 0
  { echo "# sim $*"; nice -n 19 ./sim -j "$jobs" "$@"; } >"res/$name.tmp" && mv "res/$name.tmp" "res/$name"
}
osd=2576980378  # 2.4 GiB: the most that the default osd_memory_target of an OSD leaves for data
sizes=1,2,3,5,10,25,50,${osd}B
for t in conversation toolagent agentx prompts; do
  case $t in
    prompts) f=prompts:262144:1 ;;
    agentx) f=$(bin $t 32) ;;
    *) f=$(bin $t 0) ;;
  esac
  run $t -l $sizes $f
  run $t.host -l $sizes -m .05 $f           # memory at the clients for 5 % of the data
  run $t.pool -l $sizes -p .5 $f            # a pool that is always full
  run $t.pool-host -l $sizes -p .5 -m .05 $f
  run $t.model -l $sizes -x model $f        # the same model loaded 8 times
  run $t.models -l $sizes -x models $f      # 8 models, each once
  run $t.copy -l $sizes -x copy $f          # all that is stored read once
  run $t.mixed -l $sizes -s mixed $f        # objects of 256 KiB to 9 MiB
  run $t.mixed-host -l $sizes -s mixed -m .05 $f
  [ $t = prompts ] && continue
  for n in 2 4 8; do  # the pool on so many OSDs of 4 cores, each with 2.4 GiB
    run $t.osds$n -l $((n * osd))B -c $((4 * n)) $f
  done
  run $t.cores1 -l $sizes -c 1 $f
  run $t.cores16 -l $sizes -c 16 $f
  run $t.written -l $sizes -W $f            # what is written is kept, too
  run $t.2q25 -l $sizes -w lru,2q25,best $f  # 2Q with the paper's quarter for new entries
done
run agentx.sessions128 -l $sizes "$(bin agentx 128)"  # 128 sessions at a time, not 32
run small-9m -s 9437184 prompts:1820:1      # 16 GiB of objects of 9 MiB: an eighth of a small cache is less
run small-256k -s 262144 prompts:65536:1    # the same data in objects of 256 KiB
run 4k-random -s 4096 objects:1000000:5000000:0:1
run 4k-zipf -s 4096 objects:1000000:5000000:.9:1
run 4k-zipf-copy -s 4096 -x copy objects:1000000:5000000:.9:1
run 4k-zipf-models -s 4096 -x models objects:1000000:5000000:.9:1
