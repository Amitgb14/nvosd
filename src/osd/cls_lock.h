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

}  // namespace nvosd::osd
