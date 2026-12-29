#!/usr/bin/env bash
# S3 with everything on nvosd: Ceph's gateway (radosgw, from Ceph's unchanged image) on a
# test cluster that has no other OSDs, as quickstart.sh makes it (three OSDs). About a minute.
#   realm    a realm, a zone, pools of 3 copies and a user (radosgw-admin)
#   objects  a bucket; objects from 0 bytes to 21 MiB, overwritten, listed in pages, uploaded
#            in parts, copied, 8 requests at a time; each is read back and compared
#   restart  one OSD is killed and started again: all is there, then it is deleted
#   after    the gateway's counts, multi-factor codes, and its garbage collection: no data
#            may be left in the pool
#   scripts/s3-check.sh
# RGW_PORT (13380): the gateway's port on 127.0.0.1. Makes and deletes the pools s3check.*,
# the key client.rgw.s3check and the container nvosd-rgw.
# Not covered: several gateways, resharding, versioned buckets, lifecycle, multisite,
# notifications, Swift.
[[ ${NO_CRASH:-} ]] || exec "$(dirname "$0")/no-crash.sh" '' "$0" "$@"
set -euo pipefail
cd "$(dirname "$0")/.."
D=$(realpath -m "${NVOSD_CLUSTER:-build/cluster}")
IMAGE=${IMAGE:-quay.io/ceph/ceph:v21.2.0} PORT=${RGW_PORT:-13380} NAME=nvosd-rgw Z=s3check
fail() { echo "FAIL $*"; exit 1; }
ok() { echo "ok   $*"; }
[[ $PORT =~ ^[1-9][0-9]{0,4}$ && $PORT -le 65535 ]] || fail "RGW_PORT is a port: '$PORT'"
c() { timeout 60 podman exec nvosd-mon ceph "$@"; }
# (The names of the realm and zones in a pool of our own: .rgw.root can be another gateway's.)
OPTS=(--rgw-realm=$Z --rgw-zonegroup=$Z --rgw-zone=$Z)
for x in realm zonegroup zone period; do OPTS+=("--rgw-$x-root-pool=$Z.root"); done
A() { timeout 100 podman exec nvosd-mon radosgw-admin "${OPTS[@]}" "$@"; }
OSDS=$(c osd crush class ls-osd nvosd)
[[ $(wc -w <<<"$OSDS") -ge 3 && $(sort <<<"$OSDS") == "$(c osd ls | sort)" ]] ||
  fail "needs three nvosd OSDs or more, and no others (nvosd: $(echo $OSDS))"
! podman container exists $NAME || fail "there is a container $NAME already: if nobody uses it, podman rm -f $NAME"
! (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null || fail "port $PORT is in use: set RGW_PORT"
started=""
# What our OSDs say from now on. (Their logs can have older lines, and one starts afresh with the OSD.)
declare -A seen
for o in $OSDS; do seen[$o]=$(stat -c %s "build/osd$o.log") || fail "no log of osd.$o in build"; done
said=""
said_by() { said+=$(tail -c +$((seen[$1] + 1)) "build/osd$1.log" | grep -E 'cannot load class|not marked WR|Operation not supported' | sort | uniq -c || true); }
KEYRING=ceph.client.rgw.$Z.keyring
clean_up() {
  local p
  [[ -z $started ]] || podman rm -f -t 5 $NAME
  for p in $(c osd pool ls | grep "^$Z\."); do c osd pool rm "$p" "$p" --yes-i-really-really-mean-it; done
  c auth rm client.rgw.$Z
  rm -f "$D/etc/$KEYRING"
} >/dev/null 2>&1
# (A second signal at once, as from timeout, does not end it before it has cleaned up.)
end() { trap '' INT TERM HUP; trap - EXIT; clean_up || true; exit "$1"; }
trap 'end $?' EXIT
trap 'end 1' INT TERM HUP
clean_up || true  # from an earlier run

# ---- realm
for p in root rgw.log rgw.control rgw.meta rgw.otp rgw.buckets.index rgw.buckets.non-ec rgw.buckets.data; do
  c osd pool create $Z.$p 8 8 replicated --autoscale-mode=off >/dev/null 2>&1 &&
    c osd pool set $Z.$p size 3 >/dev/null 2>&1 && c osd pool set $Z.$p min_size 2 >/dev/null 2>&1 &&
    c osd pool application enable $Z.$p rgw >/dev/null 2>&1 || fail "cannot create the pool $Z.$p"
done
c auth get-or-create client.rgw.$Z mon 'allow rw' osd 'allow rwx tag rgw *=*' >"$D/etc/$KEYRING"
chmod 644 "$D/etc/$KEYRING"  # the gateway runs as another user
A realm create --default >/dev/null
A zonegroup create --master --default >/dev/null
A zone create --master --default >/dev/null
A period update --commit >/dev/null
SECRET=$(python3 -I -c 'import secrets; print(secrets.token_hex(16))')
A user create --uid=$Z --display-name=$Z --access-key=$Z --secret-key="$SECRET" >/dev/null
started=1
podman run -d --name $NAME --label nvosd=1 --net=host -v "$D/etc:/etc/ceph:z" --entrypoint radosgw "$IMAGE" \
  -f -n client.rgw.$Z --keyring=/etc/ceph/$KEYRING "${OPTS[@]}" --rgw-frontends="beast endpoint=127.0.0.1:$PORT" \
  --default-log-to-stderr=true --default-log-to-file=false >/dev/null
for _ in $(seq 60); do
  curl -s -o /dev/null "http://127.0.0.1:$PORT" && break
  [[ $(podman container inspect -f '{{.State.Running}}' $NAME) == true ]] || fail "radosgw ended: $(podman logs --tail 5 $NAME 2>&1)"
  sleep 0.5
done
ok "a realm, a user, and the gateway runs"

client() { timeout 300 python3 -I scripts/s3-check.py "$PORT" $Z "$SECRET" "$1" | tee "$tmp" | grep -v '^objects '; }
tmp=$(mktemp)
trap 'rc=$?; clean_up || true; rm -f "$tmp"; exit $rc' EXIT
show() { echo "radosgw's last lines:"; podman logs --tail 15 $NAME 2>&1; }
client before || { show; exit 1; }

# ---- the counts: of the bucket's index, and of the user (cls_user)
read -r _ objects bytes < <(grep '^objects ' "$tmp")
counts() { python3 -I -c '
import json, sys
j = json.load(sys.stdin)
u = j["usage"]["rgw.main"] if "usage" in j else j["stats"]
print(u["num_objects"], u["size"])'; }
got=$(A bucket stats --bucket=$Z | counts)
[[ $got == "$objects $bytes" ]] || fail "bucket stats says $got, not $objects $bytes"
got=$(A user stats --uid=$Z --sync-stats | counts)
[[ $got == "$objects $bytes" ]] || fail "user stats says $got, not $objects $bytes"
[[ $(A bucket check --bucket=$Z | tr -d ' \n') == *'"invalid_multipart_entries":[]'* ]] || fail "bucket check"
ok "the bucket's and the user's counts: $objects objects, $bytes bytes"

# ---- multi-factor codes (cls_otp)
if [[ -e build/nvosd/classes/libcls_otp.so ]]; then
  A mfa create --uid=$Z --totp-serial=s1 --totp-seed=00112233445566778899 >/dev/null || fail "mfa create"
  [[ $(A mfa list --uid=$Z) == *s1* ]] || fail "mfa list"
  code=$(python3 -I -c '
import hashlib, hmac, struct, time
d = hmac.new(bytes.fromhex("00112233445566778899"), struct.pack(">Q", int(time.time()) // 30), hashlib.sha1).digest()
o = d[-1] & 15
print("%06d" % ((struct.unpack(">I", d[o:o + 4])[0] & 0x7fffffff) % 10**6))')
  A mfa check --uid=$Z --totp-serial=s1 --totp-pin="$code" >/dev/null 2>&1 || fail "mfa check refuses the right code"
  ! A mfa check --uid=$Z --totp-serial=s1 --totp-pin=1 >/dev/null 2>&1 || fail "mfa check takes a wrong code"
  A mfa remove --uid=$Z --totp-serial=s1 >/dev/null || fail "mfa remove"
  ok "multi-factor codes"
fi

# ---- restart
o=$(head -1 <<<"$OSDS")
pid=$(cat "build/osd$o.pid")
kill -9 "$pid"
for _ in $(seq 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
said_by "$o"
seen[$o]=0
scripts/test-cluster.sh nvosd-start "$o" >/dev/null || fail "osd.$o did not start again"
ok "osd.$o killed and started again"
client after || { show; exit 1; }

# ---- garbage: what is deleted goes from the pool (cls_rgw_gc, cls_refcount)
A gc process --include-all >/dev/null
left=$(podman exec nvosd-mon rados -p $Z.rgw.buckets.data ls)
[[ -z $left ]] || fail "$(wc -l <<<"$left") objects are left in the data pool: $(head -3 <<<"$left" | tr '\n' ' ')"
[[ $(A gc list --include-all | tr -d ' \n') == "[]" ]] || fail "gc list is not empty"
ok "the garbage collection leaves nothing"

# ---- no class was missing, and nothing was refused as unknown
for o in $OSDS; do said_by "$o"; done
[[ -z $said ]] || fail "the OSDs say: $(head -5 <<<"$said")"
echo "S3 check passed"
