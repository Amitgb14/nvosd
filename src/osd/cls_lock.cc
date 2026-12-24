#include "osd/cls_lock.h"

#include "cls/lock/cls_lock_ops.h"
#include "cls/lock/cls_lock_types.h"
#include "common/Clock.h"
#include "include/rados/objclass.h"

namespace nvosd::osd {

using namespace rados::cls::lock;

namespace {

constexpr const char* kPrefix = "lock.";

// Reads lock state, trimming expired lockers. -ENOENT if the object does
// not exist; an absent xattr is an empty lock.
int read_lock(ClsObject& o, const std::string& name, lock_info_t* info) {
  if (!o.exists) return -ENOENT;
  *info = lock_info_t();
  auto bl = o.getxattr(kPrefix + name);
  if (!bl) return 0;
  try {
    auto p = bl->cbegin();
    decode(*info, p);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  utime_t now = ceph_clock_now();
  std::erase_if(info->lockers, [&](auto& kv) {
    return !kv.second.expiration.is_zero() && kv.second.expiration < now;
  });
  if (info->lockers.empty() && cls_lock_is_ephemeral(info->lock_type)) o.remove();
  return 0;
}

void write_lock(ClsObject& o, const std::string& name, const lock_info_t& info) {
  ceph::bufferlist bl;
  encode(info, bl, CEPH_FEATURES_ALL);
  o.setxattr(kPrefix + name, std::move(bl));
}

template <typename T>
int decode_in(const ceph::bufferlist& in, T* op) {
  try {
    auto p = in.cbegin();
    decode(*op, p);
    return 0;
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
}

int do_lock(ClsObject& o, const cls_lock_lock_op& op) {
  bool exclusive = cls_lock_is_exclusive(op.type);
  bool fail_if_exists = !(op.flags & LOCK_FLAG_MAY_RENEW);
  bool must_exist = op.flags & LOCK_FLAG_MUST_RENEW;
  if (!cls_lock_is_valid(op.type) || op.name.empty() || (!fail_if_exists && must_exist))
    return -EINVAL;
  lock_info_t info;
  if (int r = read_lock(o, op.name, &info); r < 0 && r != -ENOENT) return r;
  if (!info.lockers.empty() && op.tag != info.tag) return -EBUSY;
  locker_id_t id(o.client, op.cookie);
  if (auto it = info.lockers.find(id); it != info.lockers.end()) {
    if (fail_if_exists && !must_exist) return -EEXIST;
    info.lockers.erase(it);
  } else if (must_exist) {
    return -ENOENT;
  }
  if (!info.lockers.empty() && (exclusive || info.lock_type != op.type)) return -EBUSY;
  info.lock_type = op.type;
  info.tag = op.tag;
  utime_t expiration;
  if (!op.duration.is_zero()) {
    expiration = ceph_clock_now();
    expiration += op.duration;
  }
  entity_addr_t addr = o.client_addr;
  addr.set_type(entity_addr_t::TYPE_LEGACY);  // as Ceph stores it
  info.lockers[id] = locker_info_t(expiration, addr, op.description);
  write_lock(o, op.name, info);
  o.exists = true;
  return 0;
}

int remove_locker(ClsObject& o, const std::string& name, const entity_name_t& who,
                  const std::string& cookie) {
  lock_info_t info;
  if (int r = read_lock(o, name, &info); r < 0) return r;
  entity_name_t w = who;
  auto it = info.lockers.find(locker_id_t(w, cookie));
  if (it == info.lockers.end()) return -ENOENT;
  info.lockers.erase(it);
  if (cls_lock_is_ephemeral(info.lock_type))
    o.remove();
  else
    write_lock(o, name, info);
  return 0;
}

// Only the client's address has a nonce, only a socket's a port.
bool is_socket_addr(const entity_addr_t& a) { return a.is_ip() && a.get_port() && !a.get_nonce(); }

}  // namespace

bool cls_lock_own_addr(ClsObject& o) {
  entity_addr_t own = o.client_addr;
  own.set_type(entity_addr_t::TYPE_LEGACY);
  if (!o.exists || own.is_blank_ip() || is_socket_addr(own)) return false;
  bool any = false;
  for (auto& n : o.xattr_names()) {
    if (!n.starts_with(kPrefix)) continue;
    auto bl = o.getxattr(n);
    if (!bl) continue;
    lock_info_t info;
    try {
      auto p = bl->cbegin();
      decode(info, p);
    } catch (const ceph::buffer::error&) {
      continue;  // an attribute that only has such a name
    }
    bool changed = false;
    for (auto& [id, l] : info.lockers) {
      if (id.locker != o.client || !is_socket_addr(l.addr)) continue;
      l.addr = own;
      changed = true;
    }
    if (changed) write_lock(o, n.substr(strlen(kPrefix)), info);
    any |= changed;
  }
  return any;
}

void cls_lock_fix_addrs(ceph::bufferlist* reply,
                        const std::function<std::optional<entity_addr_t>(const entity_name_t&)>& own_addr) {
  cls_lock_get_info_reply info;
  try {
    auto p = reply->cbegin();
    decode(info, p);
  } catch (const ceph::buffer::error&) {
    return;
  }
  bool changed = false;
  for (auto& [id, l] : info.lockers) {
    if (!is_socket_addr(l.addr)) continue;
    l.addr = own_addr(id.locker).value_or(entity_addr_t());
    l.addr.set_type(entity_addr_t::TYPE_LEGACY);
    changed = true;
  }
  if (!changed) return;
  reply->clear();
  encode(info, *reply, CEPH_FEATURES_ALL);
}

int cls_lock_method_flags(const std::string& method) {
  if (method == "lock" || method == "unlock" || method == "break_lock")
    return CLS_METHOD_RD | CLS_METHOD_WR;
  if (method == "get_info" || method == "list_locks" || method == "assert_locked")
    return CLS_METHOD_RD;
  return -EOPNOTSUPP;
}

int cls_lock_call(const std::string& method, const ceph::bufferlist& in,
                  ceph::bufferlist* out, ClsObject& o) {
  if (method == "lock") {
    cls_lock_lock_op op;
    if (int r = decode_in(in, &op)) return r;
    return do_lock(o, op);
  }
  if (method == "unlock") {
    cls_lock_unlock_op op;
    if (int r = decode_in(in, &op)) return r;
    return remove_locker(o, op.name, o.client, op.cookie);
  }
  if (method == "break_lock") {
    cls_lock_break_op op;
    if (int r = decode_in(in, &op)) return r;
    return remove_locker(o, op.name, op.locker, op.cookie);
  }
  if (method == "get_info") {
    cls_lock_get_info_op op;
    if (int r = decode_in(in, &op)) return r;
    lock_info_t info;
    if (int r = read_lock(o, op.name, &info); r < 0) return r;
    cls_lock_get_info_reply reply;
    reply.lockers = info.lockers;
    reply.lock_type = info.lock_type;
    reply.tag = info.tag;
    encode(reply, *out, CEPH_FEATURES_ALL);
    return 0;
  }
  if (method == "list_locks") {
    if (!o.exists) return -ENOENT;
    cls_lock_list_locks_reply reply;
    for (auto& n : o.xattr_names())
      if (n.starts_with(kPrefix)) reply.locks.push_back(n.substr(strlen(kPrefix)));
    encode(reply, *out);
    return 0;
  }
  if (method == "assert_locked") {
    cls_lock_assert_op op;
    if (int r = decode_in(in, &op)) return r;
    if (!cls_lock_is_valid(op.type) || op.name.empty()) return -EINVAL;
    lock_info_t info;
    if (int r = read_lock(o, op.name, &info); r < 0) return r;
    if (info.lockers.empty() || info.lock_type != op.type || info.tag != op.tag) return -EBUSY;
    if (!info.lockers.count(locker_id_t(o.client, op.cookie))) return -EBUSY;
    return 0;
  }
  return -EOPNOTSUPP;
}

}  // namespace nvosd::osd
