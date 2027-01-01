#!/usr/bin/env bash
# Build the nvosd OSD container image from this checkout's build tree.
#
#   deploy/build-image.sh [TAG]      (default: localhost/nvosd:<commit>)
#
# Needs a finished build (README: scripts/build-ceph.sh, then ninja -C
# build/nvosd) and podman (or RT=docker). The image is Ceph's v21.2.0 image
# plus nvosd-osd, so its Ceph version must match the one nvosd was built
# against (third_party/ceph). NVOSD_ROOT: the checkout whose build/ to use
# (default: this one).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=${NVOSD_ROOT:-$(dirname "$here")}
RT=${RT:-podman}
bin=$root/build/nvosd/tools/osd/nvosd-osd
lib=$root/build/ceph/lib/libceph-common.so.2
for f in "$bin" "$lib"; do
  [[ -f $f ]] || { echo "build-image: $f not found; build nvosd first" >&2; exit 1; }
done
commit=$(git -C "$root" rev-parse --short HEAD)
dirty=$(git -C "$root" status --porcelain -- src tools | head -1)
[[ -z $dirty ]] || commit=$commit-dirty
tag=${1:-localhost/nvosd:$commit}

ctx=$(mktemp -d)
trap 'rm -rf "$ctx"' EXIT
mkdir -p "$ctx/stage/lib" "$ctx/stage/licenses"
cp "$here"/../COPYING "$here"/../COPYING-* "$ctx/stage/licenses/"
# Without debug info: 80+ MiB smaller, same code.
objcopy --strip-debug "$bin" "$ctx/stage/nvosd-osd"
cp -L "$lib" "$ctx/stage/lib/libceph-common.so.2"
# Libraries the base image lacks (libatomic, for one): from this host,
# which must run the base image's OS (Rocky Linux 10 for Ceph v21.2.0).
base=$(sed -n 's/^ARG BASE=//p' "$here/Containerfile")
missing=$("$RT" run --rm -v "$ctx/stage:/s:ro,z" --entrypoint sh "$base" \
  -c 'LD_LIBRARY_PATH=/s/lib ldd /s/nvosd-osd' | awk '/not found/ {print $1}')
for m in $missing; do
  p=$(ldd "$bin" | awk -v l="$m" '$1 == l {print $3}')
  [[ -f $p ]] || { echo "build-image: $m is needed and not on this host" >&2; exit 1; }
  cp -L "$p" "$ctx/stage/lib/$m"
  echo "adding $m from this host"
done
cat >"$ctx/stage/nvosd-osd.sh" <<'W'
#!/bin/sh
LD_LIBRARY_PATH=/usr/lib64/nvosd${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH} exec /usr/libexec/nvosd/nvosd-osd "$@"
W
# The binary's own version ("0.0.1-beta (9aaaed4a68)"); builds older than
# --version print their usage instead.
version=$("$RT" run --rm -v "$ctx/stage:/s:ro,z" --entrypoint sh "$base" \
  -c 'LD_LIBRARY_PATH=/s/lib /s/nvosd-osd --version' 2>/dev/null | sed -n 's/^nvosd-osd //p')
version=${version:-unknown}
cp "$here/Containerfile" "$ctx/"
"$RT" build --build-arg "COMMIT=$commit" --build-arg "VERSION=$version" -t "$tag" -f "$ctx/Containerfile" "$ctx"
echo "built $tag"
