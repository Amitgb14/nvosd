#!/bin/bash
# run.sh MODEL_DIR [NAME]: how fast a model's safetensors load from nvosd-osd, from nvosd-osd --no-poll, from BlueStore
# and from the local file, cold, in TURNS (3) turns with the order changed; then what extra.sh does. Prints a table
# (sum.py); the raw output is in $WORK/results. An hour for 6 GB. The machine should have nothing else to do.
#   PY       a Python with vllm, runai-model-streamer[s3], fastsafetensors    DEV      cuda:0 (default) or cpu
#   FIO_IMG  an image with fio and its rbd engine                             DISK     the drive below build/ (nvme0n1)
#   LOCAL    more MODEL_DIRs, loaded from the local file only                 THREADS  reads at once ("1 8 32")
#   STORES   ("nvosd nvosd-no-poll bluestore"); SIZE and more: cluster.sh
# First: ninja -C build/nvosd, prepare.sh.
set -uo pipefail
[[ -d ${1:-} ]] || { sed -n 2,11p "$0"; exit 2; }
H=$(cd "$(dirname "$0")" && pwd) R=$(cd "$(dirname "$0")/../.." && pwd); export WORK=${WORK:-$R/build/model-load} PY=${PY:-python3} DEV=${DEV:-cuda:0} DISK=${DISK:-nvme0n1}
export FIO_IMG=${FIO_IMG:-localhost/localceph-fio:v21.2.0} THREADS=${THREADS:-1 8 32}; read -ra S <<<"${STORES:-nvosd nvosd-no-poll bluestore}"
O=$WORK/results all=0; mkdir -p $O; rm -f $O/*
run() { local o=$O/$1 t; shift; timeout -k 120 1800 "$@" >$o 2>&1; t=$?; ((t)) && all=1; echo "$(date +%T) $(basename $o) rc $t, load $(cut -d' ' -f1 /proc/loadavg)$( ((t == 0)) || grep -hE "FAILED|GB free" $o | head -3 | sed 's/^/; /' | tr '\n' ' ')"; }
model() { export MODEL_DIR=$(readlink -f $1) MODEL=${2:-$(basename $1)}; }
cold() { sync "$@"; local f; for f; do dd if="$f" iflag=nocache count=0 status=none || return 1; done; }
local_file() { local a f=($MODEL_DIR/*.safetensors) ok=0; for a in "vllm 1" "runai 1" "runai 8" "runai 16" "runai 32" "fast 8" "read 1" "read 32"; do cold $(readlink -f "${f[@]}") || return 1
  timeout 300 $PY $H/load.py $a $DEV "${f[@]}" 2>$O/err >$O/out && echo "R $(tail -1 $O/out | sed "s/^{/{\"store\": \"local\", \"model\": \"$MODEL\", \"path\": \"file\", \"turn\": $TURN, /")" || { ok=1; echo "FAILED $a: $(grep Error $O/err | tail -1 | cut -c1-200)"; }; done
  cold $(readlink -f "${f[@]}"); return $ok; }
for ((t = 1; t <= ${TURNS:-3}; t++)); do export TURN=$t
  for m in "$1" ${LOCAL:-}; do [[ $m == "$1" ]] && model $m ${2:-} || model $m; local_file >$O/local-$MODEL-$t 2>&1 || all=1; echo "$(date +%T) local-$MODEL-$t"; done
  model $1 ${2:-}; for s in "${S[@]}"; do run turn-$t-$s bash $H/cluster.sh $s $H/turn.sh; done
  S=("${S[@]:$((${#S[@]} - 1))}" "${S[@]:0:$((${#S[@]} - 1))}"); done
[[ ${EXTRA:-1} == 0 ]] || for s in nvosd bluestore; do run extra-$s bash $H/cluster.sh $s $H/extra.sh; done
rm -f $O/err $O/out; python3 -I $H/sum.py $O/local-* $O/turn-* | tee $O/table; exit $all
