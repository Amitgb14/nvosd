// Fencing: ops of clients that are in the OSD map's blocklist are refused.
//
// Whoever takes over from a client that may still be alive (librbd, when it
// breaks an image's lock) has the monitors blocklist it, waits until it has
// the OSD map with the entry itself, and only then goes on. Its ops carry that
// map's epoch, and an OSD does not run them before it has the map too. So all
// that is left for the OSD is: no op of a listed client may start once the OSD
// has the map. What started before is ordered before anything of the new owner
// by the object's lock.
//
// "Start" is when a write gets its place in the PG log. An op may have waited
// long before that: for a map, its PG, an object, a scrub, a read. Hence
// AcceptedOps, which marks all of a client's ops when the entry comes. The
// mark stays when the entry expires or is removed: the new owner has taken
// over all the same.
#pragma once

#include <algorithm>
#include <atomic>
#include <boost/intrusive/list.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

#include "messages/MOSDOp.h"
#include "msg/msg_types.h"
#include "osd/op_history.h"
#include "osd/OSDMap.h"

namespace nvosd::osd {

// A client connection's addresses, as the client gives them: these are what
// the blocklist holds (its socket's port changes with each connection). They
// are the client's word, also for ceph-osd: the blocklist stops one that has
// lost its lock and does not know, not one that lies.
class ClientFence {
 public:
  // close: closes the connection, from any core.
  explicit ClientFence(entity_addrvec_t addrs, std::function<void()> close = nullptr)
      : addrs_(std::move(addrs)), close_(std::move(close)) {}

  // Whether one of them is in m's blocklist: by address and nonce, whole
  // address, or range. Any core; the answer for the last map is kept, as a
  // lookup copies and hashes each address twice and tries every range.
  bool listed(const OSDMap& m) const {
    const uint64_t e = uint64_t(m.get_epoch()) << 1;
    const uint64_t k = known_.load(std::memory_order_relaxed);
    if ((k & ~uint64_t(1)) == e) return k & 1;
    const bool r = m.is_blocklisted(addrs_);
    known_.store(e | r, std::memory_order_relaxed);
    return r;
  }

  // Whether the client was listed meanwhile cannot be known (a gap in the
  // maps). End the connection, and none of its ops may start from now on, on
  // any core: the client sends them again, in order and with a newer map.
  void drop() const {
    if (!dropped_.exchange(true) && close_) close_();
  }
  bool dropped() const { return dropped_.load(); }
  entity_addr_t addr() const { return addrs_.v.empty() ? entity_addr_t() : addrs_.front(); }

 private:
  const entity_addrvec_t addrs_;
  const std::function<void()> close_;
  mutable std::atomic<bool> dropped_{false};
  mutable std::atomic<uint64_t> known_{~uint64_t(0)};  // epoch << 1 | listed
};

// A client op, from when a core accepts it until it is done with it.
struct AcceptedOp : boost::intrusive::list_base_hook<
                        boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
  AcceptedOp(std::shared_ptr<const ClientFence> c, epoch_t e, ceph::ref_t<const MOSDOp> o)
      : client(std::move(c)), sent(e), op(std::move(o)) {}
  ~AcceptedOp() {
    if (record) record->finish(write || (op && (op->get_flags() & CEPH_OSD_FLAG_WRITE)), [this](KeptOp* k) { describe(k); });
  }
  const std::shared_ptr<const ClientFence> client;
  const epoch_t sent;   // the client's map when it sent the op
  bool fenced = false;  // refuse it: listed in a map that came since
  // Its client was told to keep it (backoff.h) after we had accepted it, and will
  // send it again: if it runs already it may succeed, but not fail, and it does not
  // start (again) here, not even once the client may go on. Older ones were dropped
  // then, and are still to come.
  bool sent_again = false;
  bool later_found = false;  // a later copy of it is here, and has found its entry in the PG's log
  const ceph::ref_t<const MOSDOp> op;
  bool write = false;  // found to be one: the history keeps only these
  // Null if it is not tracked. By itself, as the store and the PG may hold it when we are done with the op: this one
  // must be gone then, as those that are here say what may still run (has_another(), on_map()).
  std::shared_ptr<LiveOp> record;
  void track(std::shared_ptr<OpHistory> h, OpEvents::Time received, OpEvents::Time now) {
    record = std::make_shared<LiveOp>();
    record->track(std::move(h), received, now);
  }
  void mark(OpEvents::What w) {
    if (record) record->mark(w);
  }
  void describe(KeptOp* k) const {
    k->addr = client->addr();
    if (!op) return;
    k->reqid = op->get_reqid();
    k->pgid = op->get_spg();
    k->oid = op->get_hobj();
    k->epoch = op->get_map_epoch();
    k->set_parts(op->ops);
  }
  // It must not start: refuse it if fenced, else forget it.
  bool stopped() const { return fenced || client->dropped(); }
};

// Those of one core.
class AcceptedOps {
 public:
  std::shared_ptr<AcceptedOp> add(std::shared_ptr<const ClientFence> c, epoch_t sent,
                                  ceph::ref_t<const MOSDOp> m = nullptr) {
    auto op = std::make_shared<AcceptedOp>(std::move(c), sent, std::move(m));
    ops_.push_back(*op);
    return op;
  }
  // The core has a new map: before anything runs with it. Every map, in
  // order, as an entry may be gone in the next one. (Not one that the client
  // had passed when it sent the op: it knew then.) prev: the epoch of the
  // core's map before. If the monitors had trimmed some in between, an entry
  // may have come and gone in one of these.
  void on_map(const OSDMap& m, epoch_t prev) {
    std::vector<std::shared_ptr<const ClientFence>> unsure;
    for (auto& op : ops_) {
      if (!op.fenced && m.get_epoch() >= op.sent) op.fenced = op.client->listed(m);
      if (!op.fenced && std::max(prev + 1, op.sent) < m.get_epoch()) unsure.push_back(op.client);
    }
    for (auto& c : unsure) c->drop();
  }
  // The client is told to keep those for which which(op) is true.
  template <typename Which>
  void told_to_keep(const ClientFence* c, Which which) {
    for (auto& a : ops_)
      if (a.client.get() == c && a.op && which(*a.op)) a.sent_again = true;
  }
  // It has found its entry in the log: said to the earlier copies of it that are here.
  void found(const MOSDOp& op) {
    for (auto& a : ops_)
      if (same(a, op) && a.op->get_retry_attempt() < op.get_retry_attempt()) a.later_found = true;
  }
  // One with the same request id: its client sent it before, perhaps over another connection.
  bool has_another(const MOSDOp& op) const {
    return std::any_of(ops_.begin(), ops_.end(), [&](const AcceptedOp& a) { return same(a, op); });
  }
  bool empty() const { return ops_.empty(); }
  // Those that are tracked, as they are now.
  void in_flight(std::vector<KeptOpRef>* out) const {
    for (auto& a : ops_) {
      if (!a.record) continue;
      KeptOp k = a.record->kept();
      a.describe(&k);
      out->push_back(std::make_shared<const KeptOp>(std::move(k)));
    }
  }

 private:
  static bool same(const AcceptedOp& a, const MOSDOp& op) {
    return a.op && a.op.get() != &op && a.op->get_tid() == op.get_tid() && a.op->get_reqid() == op.get_reqid();
  }
  boost::intrusive::list<AcceptedOp, boost::intrusive::constant_time_size<false>> ops_;
};

// Whether next, which follows the map with epoch prev, may list clients that
// it did not: for watches. A full map (after a gap) does not say.
inline bool may_list_more(const OSDMap& next, epoch_t prev) {
  return next.check_new_blocklist_entries() || next.get_epoch() != prev + 1;
}

}  // namespace nvosd::osd
