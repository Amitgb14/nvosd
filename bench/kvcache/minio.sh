#!/usr/bin/env bash
# MinIO for the KV-cache comparison, on 127.0.0.1 only.
#   minio.sh start 1|ec [sync]   single drive | 4 drive directories (EC:2)
#                        sync: the stock server; default: the build without
#                        flushes (build-minio.sh)
#   minio.sh stop        stops the server; its data stays in $KV_DIR
# Data and the generated access keys (mode 0600, never committed) are in $KV_DIR.
set -euo pipefail
KV_DIR=${KV_DIR:-$HOME/.cache/nvosd-kvbench}
PORT=${CONCH_PORT:-41000}
mkdir -p "$KV_DIR"

stop() {
  local pid
  pid=$(cat "$KV_DIR/minio.pid" 2>/dev/null || true)
  if [[ -n $pid && $(readlink "/proc/$pid/exe" 2>/dev/null) == */minio* ]]; then
    kill "$pid"
    while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
  fi
}

case ${1:-} in
  start)
    stop
    if [[ ! -f $KV_DIR/keys ]]; then
      (umask 077; printf 'export KV_ACCESS=kv%s KV_SECRET=%s\n' \
        "$(openssl rand -hex 6)" "$(openssl rand -hex 20)" >"$KV_DIR/keys")
    fi
    # shellcheck disable=SC1091
    . "$KV_DIR/keys"
    case ${2:-} in
      1) dirs=("$KV_DIR/single") ;;
      ec) dirs=("$KV_DIR/ec1" "$KV_DIR/ec2" "$KV_DIR/ec3" "$KV_DIR/ec4") ;;
      *) echo "start 1|ec [sync]" >&2; exit 2 ;;
    esac
    bin=minio-nosync
    [[ ${3:-} == sync ]] && bin=minio
    mkdir -p "${dirs[@]}"
    MINIO_ROOT_USER=$KV_ACCESS MINIO_ROOT_PASSWORD=$KV_SECRET MINIO_UPDATE=off MINIO_DOMAIN=localhost \
      nohup "$HOME/.local/bin/$bin" server --address "127.0.0.1:$PORT" \
      --console-address "127.0.0.1:$((PORT + 1))" "${dirs[@]}" \
      >"$KV_DIR/minio.log" 2>&1 </dev/null &
    echo $! >"$KV_DIR/minio.pid"
    for _ in $(seq 100); do
      curl -sf "http://127.0.0.1:$PORT/minio/health/cluster" >/dev/null && exit 0
      sleep 0.2
    done
    cat "$KV_DIR/minio.log" >&2
    exit 1 ;;
  stop) stop ;;
  *) sed -n '2,9p' "$0"; exit 2 ;;
esac
