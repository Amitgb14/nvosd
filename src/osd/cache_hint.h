// What a client says with a read about its use of the data later on
// (librados' LIBRADOS_OP_FLAG_FADVISE_*, a flag of each op, not of the message).
#pragma once

#include <cstdint>

#include "include/rados.h"

namespace nvosd {

// Is the data that a read brings from the disk kept in the data cache? As
// BlueStore has it with bluestore_default_buffered_read: yes, but not for a
// client that will not need it again, unless it also says that it will.
// RANDOM and SEQUENTIAL say nothing about that.
inline bool keep_in_cache(uint32_t op_flags) {
  return (op_flags & CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) ||
         !(op_flags & (CEPH_OSD_OP_FLAG_FADVISE_DONTNEED | CEPH_OSD_OP_FLAG_FADVISE_NOCACHE));
}

}  // namespace nvosd
