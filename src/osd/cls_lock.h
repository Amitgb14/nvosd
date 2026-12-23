// The "lock" object class (rados::cls::lock), implemented natively.
//
// Same wire format and semantics as Ceph's cls_lock (whose encodings we
// reuse from cls/lock/cls_lock_ops.h): the lock state is the user xattr
// "lock.<name>", expired lockers are trimmed when it is read, and an
// ephemeral exclusive lock removes the object when its last locker leaves.
#pragma once

#include <functional>
#include <optional>
#include <string>

#include "include/buffer.h"
#include "msg/msg_types.h"

namespace nvosd::osd {

// The object as seen by the ops of one message so far.
struct ClsObject {
  bool exists = false;
  std::function<std::optional<ceph::bufferlist>(const std::string&)> getxattr;  // user names
  std::function<void(const std::string&, ceph::bufferlist)> setxattr;
  std::function<void(const std::string&)> rmxattr;
  std::function<std::vector<std::string>()> xattr_names;
  std::function<void()> remove;
  entity_name_t client;
  entity_addr_t client_addr;
};

// The method's flags (CLS_METHOD_RD, CLS_METHOD_WR), as cls_lock registers
// it; -EOPNOTSUPP for an unknown method.
int cls_lock_method_flags(const std::string& method);

// Returns the method's result; out receives its output. -EOPNOTSUPP for an
// unknown method.
int cls_lock_call(const std::string& method, const ceph::bufferlist& in,
                  ceph::bufferlist* out, ClsObject& obj);

// Older builds stored a locker's socket address (IP:port/0) where Ceph stores
// the client's own (IP:0/nonce). Such a locker looks dead to librbd, as no
// watcher has its address, and to blocklist it fences nobody. In a reply of
// get_info, put the client's own address in its place, if own_addr knows it:
// librbd watches the object that it locks.
void cls_lock_fix_addrs(ceph::bufferlist* reply,
                        const std::function<std::optional<entity_addr_t>(const entity_name_t&)>& own_addr);

}  // namespace nvosd::osd
