// What Ceph's PGLog has us do with the objects of divergent log entries.
#pragma once

#include <functional>
#include <utility>

#include "os/ObjectStore.h"
#include "osd/PGLog.h"

namespace nvosd::osd {

// ss: the head's, as it is in the store.
inline void remove_with_clones(ceph::os::Transaction& t, const coll_t& c, shard_id_t shard,
                               const hobject_t& head, const SnapSet& ss) {
  for (auto cid : ss.clones) {
    hobject_t co = head;
    co.snap = cid;
    t.remove(c, ghobject_t(co, ghobject_t::NO_GEN, shard));
  }
  t.remove(c, ghobject_t(head, ghobject_t::NO_GEN, shard));
}

struct LogHandler : PGLog::LogEntryHandler {
  using Remove = std::function<void(const hobject_t&)>;
  // Removes a head and its clones: one made by a divergent write has no log
  // entry of its own, and others come back with the head.
  explicit LogHandler(Remove r) : remove_all_(std::move(r)) {}
  void rollback(const pg_log_entry_t&) override {
    ceph_abort_msg("rollback of a PG log entry: not used by replicated pools");
  }
  void rollforward(const pg_log_entry_t&) override {}
  void trim(const pg_log_entry_t&) override {}
  void trim_after_remove(const pg_log_entry_t&) override {}
  void remove(const hobject_t& hoid) override { remove_all_(hoid); }
  void try_stash(const hobject_t&, version_t) override {}
  void partial_write(pg_info_t*, eversion_t, const pg_log_entry_t&) override {}

 private:
  Remove remove_all_;
};

}  // namespace nvosd::osd
