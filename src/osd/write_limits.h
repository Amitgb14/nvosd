// How large a client's write may be: the limits and error codes of ceph-osd
// (PrimaryLogPG::do_op and do_osd_ops), and what a store's log takes.
//
// A transaction is one record in the store's log, at most a quarter of it.
// The store refuses a larger one, and an OSD that cannot commit has to stop:
// so does each replica, and again when the client sends the write once more.
// So the primary decides, before the PG log or a replica sees the write, by a
// bound that holds for every OSD: none runs with a log below kMinLog.
#pragma once

#include <algorithm>
#include <cerrno>
#include <cstdint>

#include "common/config_proxy.h"
#include "common/hobject.h"
#include "include/rados.h"

namespace nvosd::osd {

// StoreOptions::min_log of an OSD's store.
inline constexpr uint64_t kMinLog = 64 << 20;
// The largest record its store takes (Store::max_record()).
inline constexpr uint64_t kMinMaxRecord = kMinLog / 4 - 4096;
// What each OSD adds to the client's part: the PG log entry (it has the
// object's name again), the removal of trimmed entries (kMaxLogTrim of them,
// some 40 bytes each, and as many dups of up to 200), PG info.
inline constexpr uint64_t kRecordRoom = 4 << 20;
// The most log entries that one write trims, whatever osd_pg_log_trim_max says
// (this is its default). The next writes trim the rest.
inline constexpr uint64_t kMaxLogTrim = 10000;
// The most a client's transaction may take (store::fits_in_record). An MDS
// writes directories in pieces of up to 10 MiB (mds_dir_max_commit_size).
inline constexpr uint64_t kMaxClientRecord = kMinMaxRecord - kRecordRoom;

// How many of the `entries` in a PG log a write trims, to leave `target`:
// osd_pg_log_trim_min or more, or none, and osd_pg_log_trim_max at most.
inline uint64_t log_trim(uint64_t entries, uint64_t target, uint64_t trim_min, uint64_t trim_max) {
  if (entries <= target) return 0;
  const uint64_t n = std::min(entries - target, trim_max);
  if (n < trim_min && trim_max >= trim_min) return 0;
  return std::min(n, kMaxLogTrim);
}

// The longest message that is kept from a client, all of it: osd_max_write_size is
// looked at once it is here; this is before there is memory for it, and an op's data is
// thrown away as it comes (net::too_long()). Both are answered with EMSGSIZE. One message is to take no more than what it counts
// for, half of the cap (net::ClientBudget); but a write that is allowed always gets here,
// with what the message has besides its data. Where the two contradict each other (a cap
// below 212 MiB, with the usual osd_max_write_size), the write wins, and counts for less
// than it takes.
// max_write: 0: any, and any message is read, as far as the format goes (0).
inline constexpr uint64_t kMessageRoom = 16 << 20, kLongestUncapped = 256 << 20;
inline uint64_t longest_message(uint64_t max_write, uint64_t size_cap) {
  if (max_write == 0) return 0;
  return std::max(std::min(max_write, UINT64_MAX - kMessageRoom) + kMessageRoom, size_cap ? size_cap / 2 : kLongestUncapped);
}

struct WriteLimits {
  uint64_t message = 0;      // bytes of data in one message; 0: any
  uint64_t object_size = 0;  // an object's end
  uint64_t attr_value = 0;   // 0: any
  uint64_t attr_name = 0;
  uint64_t object_name = 0, nspace = 0;

  WriteLimits() = default;
  explicit WriteLimits(const ConfigProxy& conf)
      : message(std::min<uint64_t>(conf->osd_max_write_size, UINT64_MAX >> 20) << 20),
        // An extent's length has 32 bits; ceph-osd, too, has no objects of 4 GiB.
        object_size(std::min<uint64_t>(conf->osd_max_object_size, UINT32_MAX)),
        attr_value(conf->osd_max_attr_size),
        attr_name(std::min<uint64_t>(conf->osd_max_attr_name_len, 256)),  // as with BlueStore
        // kRecordRoom has these in it.
        object_name(std::min<uint64_t>(conf->osd_max_object_name_len, 64 << 10)),
        nspace(std::min<uint64_t>(conf->osd_max_object_namespace_len, 64 << 10)) {}

  // A message for object o with data_len bytes of data.
  int check_message(const hobject_t& o, uint64_t data_len, bool writes) const {
    if (o.oid.name.size() > object_name || o.get_key().size() > object_name || o.nspace.size() > nspace)
      return -ENAMETOOLONG;
    if (writes && message && data_len > message) return -OSD_WRITETOOBIG;
    return 0;
  }
  // Ceph's check_offset_and_length: a change to [off, off + len), or of the
  // size to off (len 0).
  int check_extent(uint64_t off, uint64_t len) const {
    return off >= object_size || len > object_size || off + len > object_size ? -EFBIG : 0;
  }
  int check_attr(uint64_t name_len, uint64_t value_len) const {
    if (attr_value && value_len > attr_value) return -EFBIG;
    return name_len > attr_name ? -ENAMETOOLONG : 0;
  }
  // Data that the client did not send (WRITESAME, ZERO), of which the message's
  // earlier ops made `made` bytes: all of it is in memory at once, so it may
  // not be more than one object has.
  int check_made(uint64_t len, uint64_t made) const {
    return len > object_size || made > object_size - len ? -OSD_WRITETOOBIG : 0;
  }
};

}  // namespace nvosd::osd
