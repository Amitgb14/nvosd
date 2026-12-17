#!/usr/bin/env bash
# Builds MinIO from its official source (the Go module, checked against
# sum.golang.org; MinIO no longer offers binaries or images) as
#   ~/.local/bin/minio         unchanged
#   ~/.local/bin/minio-nosync  without fdatasync and O_DSYNC, to compare with
#                              OSDs that issue no flushes either (the BlueStore
#                              OSDs' nosync.so, nvosd's lab durability)
#   build-minio.sh WORKDIR     (Go's module cache goes to WORKDIR/go)
set -euo pipefail
W=$(realpath "$1")
BIN=$HOME/.local/bin
export GOPATH=$W/go CGO_ENABLED=0 GOFLAGS=-modcacherw
mkdir -p "$W/empty" "$BIN"
cd "$W/empty"
GOBIN=$BIN nice go install -p 4 -trimpath github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z
src=$(echo "$GOPATH"/pkg/mod/github.com/minio/minio@*)
dst=$W/minio-nosync-$$  # a patched copy of the source
cp -r "$src" "$dst"
cd "$dst"
sed -i 's/return syscall.Fdatasync(int(f.Fd()))/return nil/; /^\t"syscall"$/d' internal/disk/fdatasync_linux.go
sed -i 's/writeMode = 0x1000 |/writeMode =/' cmd/xl-storage_noatime_supported.go
nice go build -p 4 -trimpath -o "$BIN/minio-nosync" .
ls -l "$BIN/minio" "$BIN/minio-nosync"
