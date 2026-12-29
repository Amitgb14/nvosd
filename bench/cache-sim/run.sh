#!/bin/bash
# run.sh [DIR [CASE...]]: fetches the traces, builds the simulator and runs all cases (or those whose name
# holds one of CASE); results in DIR/res/CASE (DIR: build/cache-sim). table.py makes the tables.
# JOBS (4, at most 6) threads. Needs 3 GB of disk and 5 GB of memory, and some minutes.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd) dir=${1:-$here/../../build/cache-sim} jobs=${JOBS:-4}
shift || true
mkdir -p "$dir/res" && cd "$dir"
# Both are fetched, none is in this repository. AgentX is marked Apache-2.0; Mooncake's repository is under
# Apache-2.0, its folder of traces says nothing of its own.
fetch() {  # NAME SHA256 URL FORMAT
  [ -s "$1.bin" ] && return
  [ -s "$1.jsonl" ] || { curl -sfL --retry 3 "$3" -o "$1.part" && mv "$1.part" "$1.jsonl"; }
  echo "$2  $1.jsonl" | sha256sum -c --quiet || { echo "$1.jsonl is not the file these results are from" >&2; exit 1; }
  python3 "$here/prep.py" "$4" "$1.jsonl" "$1.tmp" && mv "$1.tmp" "$1.bin"
}
mooncake=https://raw.githubusercontent.com/kvcache-ai/Mooncake/1066808d935040e0692104cbf9f5bad316d2aee3/FAST25-release/traces
fetch conversation b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df $mooncake/conversation_trace.jsonl mooncake
fetch toolagent 48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71 $mooncake/toolagent_trace.jsonl mooncake
fetch agentx 29b6a19e751ff5230771519aab755f80a0f43a4ba9cf96b72d3a6a437ec99276 \
  https://huggingface.co/datasets/semianalysisai/cc-traces-weka-062126/resolve/23f152f6f0f9399a85901b89a6458def0ef16729/traces.jsonl agentx
g++ -std=c++20 -O2 -o sim "$here/sim.cc" -pthread

only=("$@")
run() {  # CASE ARGS...
  local name=$1 o ok=${#only[@]}
  shift
  for o in "${only[@]}"; do [[ $name == *$o* ]] && ok=0; done
  [ "$ok" = 0 ] || return 0
  { echo "# sim $*"; nice -n 19 ./sim -j "$jobs" "$@"; } >"res/$name.tmp" && mv "res/$name.tmp" "res/$name"
}
sizes=1,5,10,25,50,2576980378B  # and 2.4 GiB: what the default osd_memory_target leaves for data
for t in conversation toolagent agentx prompts; do
  f=$t.bin
  [ $t = prompts ] && f=prompts:262144:1
  run $t -l $sizes $f
  run $t.host -l $sizes -m .05 $f           # memory at the clients for 5 % of the data
  run $t.pool -l $sizes -p .5 $f            # a pool that is always full
  run $t.pool-host -l $sizes -p .5 -m .05 $f
  run $t.model -l $sizes -x model $f        # the same model loaded 8 times
  run $t.models -l $sizes -x models $f      # 8 models, each once
  run $t.copy -l $sizes -x copy $f          # all that is stored read once
  run $t.mixed -l $sizes -s mixed $f        # objects of 256 KiB to 9 MiB
  run $t.mixed-host -l $sizes -s mixed -m .05 $f
done
run small-9m -s 9437184 prompts:1820:1      # 16 GiB of objects of 9 MiB: an eighth of a small cache is less
run small-256k -s 262144 prompts:65536:1    # the same data in objects of 256 KiB
run 4k-random -s 4096 objects:1000000:5000000:0:1
run 4k-zipf -s 4096 objects:1000000:5000000:.9:1
run 4k-zipf-copy -s 4096 -x copy objects:1000000:5000000:.9:1
run 4k-zipf-models -s 4096 -x models objects:1000000:5000000:.9:1
