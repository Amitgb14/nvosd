#!/bin/bash
# run.sh MODEL_DIR [NAME]: how fast a model's safetensors load from nvosd-osd, from nvosd-osd --no-poll, from BlueStore
# and from the local file, cold, in TURNS (3) turns with the order changed; then what extra.sh does. Prints a table
# (sum.py); the raw output is in a new directory in $WORK/results. An hour for 6 GB. The machine should have nothing else
# to do. Ctrl-C ends it, and takes the cluster away first.
#   PY       a Python with vllm, runai-model-streamer[s3], fastsafetensors    DEV      cuda:0 (default) or cpu
#   FIO_IMG  an image with fio and its rbd engine (prepare.sh builds one)     DISK     the drive below build/ (nvme0n1)
#   LOCAL    more MODEL_DIRs, loaded from the local file only                 THREADS  reads at once ("1 8 32")
#   STORES   ("nvosd nvosd-no-poll bluestore")    LIMIT  seconds for a store (1800); SIZE and more: cluster.sh
# First: ninja -C build/nvosd, prepare.sh.
set -uo pipefail
[[ -d ${1:-} ]] || { sed -n 2,12p "$0"; exit 2; }
H=$(cd "$(dirname "$0")" && pwd); . $H/env.sh; export PY=${PY:-python3} DEV=${DEV:-cuda:0} DISK=${DISK:-nvme0n1} SIZE=${SIZE:-9}
[[ $PY != */* || $PY == /* ]] || PY=$PWD/$PY   # (the link itself: a venv's Python is one)
read -ra S <<<"${STORES:-nvosd nvosd-no-poll bluestore}"; read -ra T <<<"${THREADS:-1 8 32}"
no() { echo "$*" >&2; exit 2; }
lock_work run.lock   # for the whole run: between two clusters, too
# All that can be seen before the first turn.
command -v $PY >/dev/null || no "no Python $PY"
for m in "$1" ${LOCAL:-}; do compgen -G "$m/*.safetensors" >/dev/null || no "no safetensors in $m"; done
podman image exists $FIO_IMG || no "no image $FIO_IMG with fio and its rbd engine: run prepare.sh, or set FIO_IMG"
for f in cls_shim.so classes fuse/ceph-fuse fuse/rbd-fuse; do [[ -e $WORK/$f ]] || no "no $WORK/$f: run prepare.sh"; done
b=$(stat -Lc %s "$1"/*.safetensors | paste -sd+ | bc)   # 6.2 GB went into 9 GiB
((SIZE << 30 >= b * 3 / 2)) || no "the model has $((b >> 20)) MiB: too large for a store of $SIZE GiB; set SIZE=$(((b * 3 / 2 >> 30) + 1)) (that much disk, and MIN_FREE, must be free)"
mkdir -p $WORK/results; O=$(mktemp -d $WORK/results/$(date +%Y%m%d-%H%M%S)-XXX) all=0 || exit 1; echo "raw output: $O"
# Each program in the background, so that a signal is acted on at once; timeout passes TERM on, and cluster.sh cleans up.
bg() { "$@" & child=$!; wait $child; local r=$?; child=; return $r; }
exec 3>&2; child=; stop() { trap '' INT TERM HUP; [[ -z $child ]] || { echo "interrupted; taking the cluster away" >&3; kill -TERM $child; wait $child; }; exit 130; }
trap stop INT TERM HUP
# (KILL comes late enough for a whole cleanup: the OSD's stop alone can take a minute.)
run() { local o=$O/$1 t; shift; bg timeout -k 400 ${LIMIT:-1800} "$@" >$o 2>&1; t=$?; ((t)) && all=1; echo "$(date +%T) $(basename $o) rc $t, load $(cut -d' ' -f1 /proc/loadavg)$( ((t == 0)) || grep -hE "FAILED|GB free|cannot|another run" $o | head -5 | sed 's/^/; /' | tr '\n' ' ')"; }
model() { export MODEL_DIR=$(readlink -f $1) MODEL=${2:-$(basename $1)}; }
cold() { sync "$@"; local f; for f; do dd if="$f" iflag=nocache count=0 status=none || return 1; done; }
local_file() { local a f=($MODEL_DIR/*.safetensors) ok=0; for a in "vllm 1" "runai 1" "runai 8" "runai 16" "runai 32" "fast 8" "read 1" "read 32"; do cold $(readlink -f "${f[@]}") || return 1
  bg timeout -k 10 300 $PY $H/load.py $a $DEV "${f[@]}" 2>$O/err >$O/out && echo "R $(tail -1 $O/out | sed "s/^{/{\"store\": \"local\", \"model\": \"$MODEL\", \"path\": \"file\", \"turn\": $TURN, /")" || { ok=1; echo "FAILED $a: $(grep Error $O/err | tail -1 | cut -c1-200)"; }; done
  cold $(readlink -f "${f[@]}"); return $ok; }
for ((t = 1; t <= ${TURNS:-3}; t++)); do export TURN=$t THREADS="${T[*]}"
  for m in "$1" ${LOCAL:-}; do [[ $m == "$1" ]] && model $m ${2:-} || model $m; local_file >$O/local-$MODEL-$t 2>&1 || all=1; echo "$(date +%T) local-$MODEL-$t"; done
  model $1 ${2:-}; for s in "${S[@]}"; do run turn-$t-$s bash $H/cluster.sh $s $H/turn.sh; done
  S=("${S[@]: -1}" "${S[@]:0:${#S[@]}-1}") T=("${T[@]:1}" "${T[0]}"); done
[[ ${EXTRA:-1} == 0 ]] || for s in nvosd bluestore; do run extra-$s bash $H/cluster.sh $s $H/extra.sh; done
rm -f $O/err $O/out; python3 -I $H/sum.py $O/local-* $O/turn-* | tee $O/table; exit $all
