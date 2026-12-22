// Recovery and backfill, with Ceph's messages and PeeringState's
// bookkeeping, as ReplicatedBackend and PrimaryLogPG do them:
// - log-based recovery: the primary pulls the objects it misses from a
//   shard that has them, then pushes to each replica that misses them
//   (or tells it to delete them);
// - backfill: for each backfill target, the primary walks its objects in
//   hobject order in batches: it lists the target's objects in the batch
//   range (scan), removes the ones we no longer have, pushes ours, then
//   moves the target's last_backfill.
// An object travels whole in one PushOp (its data extents, attrs, omap):
// fine for RBD's 4 MiB objects; chunking is for later. A head travels with
// its clones in log-based recovery: the PG log records writes to heads
// only (a clone is made by its head's write).
#include <algorithm>
#include <iostream>

#include "common/errno.h"
#include "include/Context.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/pg.h"
#include "store/ceph_txn.h"
#include "store/store.h"

namespace nvosd::osd {

namespace {
// Set on a push when the source does not have the object.
constexpr const char* kAbsentAttr = "@absent";
// Set too when the source has the object but could not read it. Such a push
// says nothing about the object: never remove another copy because of it.
// (With kAbsentAttr, so that an OSD that does not know this one does not
// take the push for an empty object.)
constexpr const char* kReadErrorAttr = "@read_error";
constexpr size_t kRecoveryParallel = 8;
constexpr uint32_t kBackfillBatch = 64;
constexpr auto kReadErrorRetry = std::chrono::seconds(30);

bool is_pgmeta(const hobject_t& o) { return o.pool >= 0 && o.oid.name.empty(); }

hobject_t head_of(const hobject_t& o) {
  hobject_t h = o;
  h.snap = CEPH_NOSNAP;
  return h;
}
}  // namespace

// ------------------------------------------------------------ plumbing

rt::Task<ceph::ref_t<Message>> PG::await_reply(WaitKey k) {
  if (auto it = early_replies_.find(k); it != early_replies_.end()) {  // came first
    auto m = std::move(it->second);
    early_replies_.erase(it);
    co_return m;
  }
  auto w = std::make_shared<Wait>();
  if (auto it = waits_.find(k); it != waits_.end()) it->second->done.set();  // superseded
  waits_[k] = w;
  co_await w->done.wait();
  co_return w->reply;
}

bool PG::deliver(const WaitKey& k, ceph::ref_t<Message> m) {
  auto it = waits_.find(k);
  if (it == waits_.end()) {
    // A reply to a request sent before its waiter got here (several sent,
    // waited for one by one): keep it for the waiter.
    early_replies_[k] = std::move(m);
    return false;
  }
  auto w = std::move(it->second);
  waits_.erase(it);
  w->reply = std::move(m);
  w->done.set();
  return true;
}

void PG::cancel_recovery() {
  ++rec_gen_;
  auto ws = std::move(waits_);
  waits_.clear();
  early_replies_.clear();
  for (auto& [k, w] : ws) w->done.set();
  backfill_started_.clear();
}

rt::Task<void> PG::commit(ObjectStore::Transaction t) {
  auto ev = std::make_shared<rt::Event>();
  t.register_on_commit(new LambdaContext([ev](int) { ev->set(); }));
  osd_.queue_transaction(*this, std::move(t));
  co_await ev->wait();
}

bool PG::should_send_op(pg_shard_t peer, const hobject_t& oid) const {
  if (peer == whoami_ || !ps_.get_backfill_targets().count(peer)) return true;
  if (auto it = backfill_started_.find(peer); it != backfill_started_.end() && oid <= it->second)
    return true;
  return oid <= ps_.get_peer_info(peer).last_backfill;
}

// ------------------------------------------------------------ objects as pushes

rt::Task<PushOp> PG::build_push(const hobject_t& oid, eversion_t v) {
  store::Store& store = osd_.store();
  auto alive = alive_;
  PushOp p;
  p.soid = oid;
  p.version = v;
  p.recovery_info.soid = oid;
  p.recovery_info.version = v;
  p.before_progress.first = true;
  p.after_progress.data_complete = p.after_progress.omap_complete = true;
  store::OnodeRef on;
  co_await store.read_index([&] {
    p.omap_entries.clear();
    on = store.lookup(oid);
    if (on) p.omap_entries = store.omap_all(*on);
  });
  if (!on) {
    p.attrset[kAbsentAttr];
    co_return p;
  }
  p.recovery_info.size = on->size;
  for (auto& [k, val] : on->xattrs) p.attrset[k] = val;
  ceph::bufferlist ver;
  ceph::encode(uint64_t(on->version), ver);
  p.attrset[store::kVersionAttr] = std::move(ver);
  p.omap_header = on->omap_header;
  interval_set<uint64_t> ranges;
  for (auto& [off, e] : on->extents)
    if (off < on->size) ranges.union_insert(off, std::min<uint64_t>(e.len, on->size - off));
  // `on` may change across the reads below: everything is copied above.
  for (auto i = ranges.begin(); i != ranges.end(); ++i) {
    ceph::bufferlist bl;
    int r = co_await store.read(oid, i.get_start(), i.get_len(), &bl);
    if (r < 0 || bl.length() != i.get_len()) {
      p = PushOp();
      p.soid = oid;
      p.attrset[kAbsentAttr];
      if (*alive && store.lookup(oid)) {  // else removed while we read it
        p.attrset[kReadErrorAttr];
        get_clog_error() << pgid_ << " cannot read " << oid << ": " << cpp_strerror(r < 0 ? r : -EIO);
        std::cerr << "pg " << pgid_ << ": cannot read " << oid << ": "
                  << cpp_strerror(r < 0 ? r : -EIO) << std::endl;
      }
      co_return p;
    }
    p.data.claim_append(bl);
  }
  p.data_included = std::move(ranges);
  co_return p;
}

bool PG::unreadable(const std::vector<PushOp>& pushes) {
  return std::any_of(pushes.begin(), pushes.end(),
                     [](const PushOp& p) { return p.attrset.count(kReadErrorAttr) > 0; });
}

rt::Task<std::vector<PushOp>> PG::build_pushes(const hobject_t& oid, eversion_t v,
                                               bool with_clones) {
  store::Store& store = osd_.store();
  auto alive = alive_;  // callers look at it too, and drop what we return
  std::vector<PushOp> out;
  if (with_clones && oid.snap == CEPH_NOSNAP) {
    co_await store.warm(oid);
    SnapSet ss = load_snapset(store.lookup(oid));
    for (auto cid : ss.clones) {
      hobject_t c = oid;
      c.snap = cid;
      co_await store.warm(c);
      if (!*alive) co_return out;
      if (store.lookup(c)) out.push_back(co_await build_push(c, v));
    }
    if (!*alive) co_return out;
  }
  out.push_back(co_await build_push(oid, v));
  co_return out;
}

void PG::remove_with_clones(const hobject_t& head, ObjectStore::Transaction& t) {
  coll_t c(pgid_);
  SnapSet ss = load_snapset(osd_.store().lookup(head));
  for (auto cid : ss.clones) {
    hobject_t co = head;
    co.snap = cid;
    t.remove(c, ghobject_t(co, ghobject_t::NO_GEN, pgid_.shard));
  }
  t.remove(c, ghobject_t(head, ghobject_t::NO_GEN, pgid_.shard));
}

// Recovery and backfill only ever change objects of this PG: anything else
// sent to us is a bug on the sender's side (it would change another PG's,
// or another pool's, objects), refused here.
bool PG::owns(const hobject_t& o) const {
  unsigned pg_num = ps_.get_pgpool().info.get_pg_num();
  if (pgid_.pgid.contains(pgid_.get_split_bits(pg_num), o)) return true;
  lderr(osd_.cct()) << "pg " << pgid_ << ": refusing a recovery change to " << o
                    << ", not in this PG" << dendl;
  return false;
}

void PG::apply_pushes(const std::vector<PushOp>& pushes, ObjectStore::Transaction& t,
                      bool* absent) {
  coll_t c(pgid_);
  auto g = [&](const hobject_t& o) { return ghobject_t(o, ghobject_t::NO_GEN, pgid_.shard); };
  for (auto& p : pushes) {
    if (!owns(p.soid)) continue;
    if (p.attrset.count(kAbsentAttr)) {
      if (absent) *absent = true;
      continue;
    }
    if (p.soid.snap == CEPH_NOSNAP) {
      // Our clones of this head that its new SnapSet no longer lists
      // (trimmed while we were away).
      SnapSet mine = load_snapset(osd_.store().lookup(p.soid)), theirs;
      if (auto it = p.attrset.find(kSnapsetAttr); it != p.attrset.end()) {
        auto q = it->second.cbegin();
        theirs.decode(q);
      }
      for (auto cid : mine.clones)
        if (std::find(theirs.clones.begin(), theirs.clones.end(), cid) == theirs.clones.end()) {
          hobject_t co = p.soid;
          co.snap = cid;
          t.remove(c, g(co));
        }
    }
    t.remove(c, g(p.soid));
    t.touch(c, g(p.soid));
    uint64_t pos = 0;
    for (auto i = p.data_included.begin(); i != p.data_included.end(); ++i) {
      ceph::bufferlist bl;
      bl.substr_of(p.data, pos, i.get_len());
      pos += i.get_len();
      t.write(c, g(p.soid), i.get_start(), i.get_len(), bl);
    }
    t.truncate(c, g(p.soid), p.recovery_info.size);
    for (auto& [k, v] : p.attrset) {
      ceph::bufferlist bl = v;
      t.setattr(c, g(p.soid), k, bl);
    }
    if (p.omap_header.length()) t.omap_setheader(c, g(p.soid), p.omap_header);
    if (!p.omap_entries.empty()) t.omap_setkeys(c, g(p.soid), p.omap_entries);
  }
}

// ------------------------------------------------------------ log-based recovery

void PG::on_recovery_reserved() {
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  uint64_t gen = rec_gen_;
  osd->after(0, [osd, pgid, gen] {
    PG* pg = osd->find_pg(pgid);
    if (pg && pg->rec_gen_ == gen) rt::spawn(pg->recovery_loop());
  });
}

rt::Task<void> PG::recovery_loop() {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  for (;;) {
    std::vector<hobject_t> todo;
    for (auto& [oid, item] : ps_.get_pg_log().get_missing().get_items())
      if (!ps_.get_missing_loc().is_unfound(oid)) todo.push_back(oid);
    for (auto& peer : ps_.get_acting_recovery_backfill()) {
      if (peer == whoami_) continue;
      auto pm = ps_.get_peer_missing().find(peer);
      if (pm == ps_.get_peer_missing().end()) continue;
      for (auto& [oid, item] : pm->second.get_items()) todo.push_back(oid);
    }
    std::sort(todo.begin(), todo.end());
    todo.erase(std::unique(todo.begin(), todo.end()), todo.end());
    if (todo.empty()) break;
    size_t recovered = 0;
    for (size_t i = 0; i < todo.size();) {
      size_t n = std::min(kRecoveryParallel, todo.size() - i);
      rt::WaitGroup wg;
      wg.add(n);
      for (size_t j = 0; j < n; ++j)
        rt::spawn_fn([this, alive, &wg, &recovered, oid = todo[i + j]]() -> rt::Task<void> {
          if (*alive && co_await recover_object(oid) == 0) ++recovered;
          wg.done();
        });
      co_await wg.wait();
      if (!live()) co_return;
      i += n;
    }
    if (recovered == 0) break;  // what is left cannot be recovered now
  }
  if (!live()) co_return;
  epoch_t e = get_osdmap_epoch();
  if (ps_.needs_recovery()) {
    std::cerr << "pg " << pgid_ << ": recovery stalled, " << ps_.get_num_unfound()
              << " unfound; waiting for a peer that has them" << std::endl;
    co_return;
  }
  if (ps_.needs_backfill())
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::RequestBackfill()));
  else
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::AllReplicasRecovered()));
}

rt::Task<int> PG::recover_object(const hobject_t& oid) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  for (int tries = 0; is_missing_anywhere(oid); ++tries) {
    if (tries == 3 || !ps_.is_primary() || !ps_.is_active() ||
        ps_.get_missing_loc().is_unfound(oid))
      co_return kCancelled;
    if (auto it = recovering_.find(oid); it != recovering_.end()) {
      auto ev = it->second;
      co_await ev->wait();
    } else {
      int r = co_await do_recover_object(oid);
      if (r < 0) co_return kCancelled;
    }
    if (!*alive || gen != rec_gen_) co_return kCancelled;
  }
  co_return 0;
}

rt::Task<int> PG::do_recover_object(const hobject_t& oid) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  Osd* osd = &osd_;
  auto ev = std::make_shared<rt::Event>();
  recovering_[oid] = ev;
  co_await osd->lock_object(oid);
  struct Done {
    PG* pg;
    Osd* osd;
    hobject_t oid;
    std::shared_ptr<rt::Event> ev;
    std::shared_ptr<bool> alive;
    ~Done() {
      osd->unlock_object(oid);
      if (*alive)
        if (auto it = pg->recovering_.find(oid); it != pg->recovering_.end() && it->second == ev)
          pg->recovering_.erase(it);
      ev->set();
    }
  } done{this, osd, oid, ev, alive};
  if (!live()) co_return kCancelled;

  // 1. Here.
  const auto& items = ps_.get_pg_log().get_missing().get_items();
  if (auto it = items.find(oid); it != items.end()) {
    eversion_t need = it->second.need;
    bool del = it->second.is_delete();
    ObjectStore::Transaction t;
    if (del) {
      remove_with_clones(oid, t);
    } else {
      std::optional<pg_shard_t> from;
      for (auto& s : ps_.get_missing_loc().get_locations(oid))
        if (s != whoami_) {
          from = s;
          break;
        }
      if (!from) co_return -EAGAIN;
      auto m = ceph::make_message<MOSDPGPull>();
      m->from = whoami_;
      m->pgid = spg_t(pgid_.pgid, from->shard);
      m->map_epoch = get_osdmap_epoch();
      m->min_epoch = ps_.get_last_peering_reset();
      PullOp po;
      po.soid = oid;
      po.recovery_info.soid = oid;
      po.recovery_info.version = need;
      po.recovery_progress.first = true;
      m->set_pulls({po});
      osd->send_to_osd(from->osd, m);
      auto reply = co_await await_reply({kPull, from->osd, oid});
      if (!live() || !reply) co_return kCancelled;
      bool absent = false;
      apply_pushes(static_cast<MOSDPGPush*>(reply.get())->pushes, t, &absent);
      if (absent) {
        std::cerr << "pg " << pgid_ << ": osd." << from->osd << " does not have " << oid
                  << " to recover" << std::endl;
        co_return -ENOENT;
      }
    }
    ps_.recover_got(oid, need, del, t);
    co_await commit(std::move(t));
    if (!live()) co_return kCancelled;
  }

  // 2. Each replica that misses it.
  auto peers = ps_.get_acting_recovery_backfill();
  for (auto& peer : peers) {
    if (peer == whoami_) continue;
    auto pm = ps_.get_peer_missing().find(peer);
    if (pm == ps_.get_peer_missing().end() || !pm->second.is_missing(oid)) continue;
    auto item = pm->second.get_items().at(oid);
    ceph::ref_t<Message> reply;
    if (item.is_delete()) {
      auto m = ceph::make_message<MOSDPGRecoveryDelete>(
          whoami_, spg_t(pgid_.pgid, peer.shard), get_osdmap_epoch(), ps_.get_last_peering_reset());
      m->objects.push_back({oid, item.need});
      osd->send_to_osd(peer.osd, m);
      reply = co_await await_reply({kDelete, peer.osd, oid});
    } else {
      auto pushes = co_await build_pushes(oid, item.need, true);
      if (!live()) co_return kCancelled;
      // Still missing there: the replica must not count it as recovered.
      if (unreadable(pushes)) co_return -EIO;
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = whoami_;
      m->pgid = spg_t(pgid_.pgid, peer.shard);
      m->map_epoch = get_osdmap_epoch();
      m->min_epoch = ps_.get_last_peering_reset();
      m->pushes = std::move(pushes);
      m->compute_cost(osd->cct());
      osd->send_to_osd(peer.osd, m);
      reply = co_await await_reply({kPush, peer.osd, oid});
    }
    if (!live() || !reply) co_return kCancelled;
    ps_.on_peer_recover(peer, oid, item.need);
  }
  object_stat_sum_t st;
  st.num_objects_recovered = 1;
  if (const auto on = osd->store().lookup(oid)) st.num_bytes_recovered = on->size;
  ps_.object_recovered(oid, st);
  co_return 0;
}

// The source of a pull: answer with the object (and its clones).
void PG::handle_pull(ceph::ref_t<MOSDPGPull> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  auto alive = alive_;
  rt::spawn_fn([this, alive, m]() -> rt::Task<void> {
    for (auto& po : m->take_pulls()) {
      auto pushes = co_await build_pushes(po.soid, po.recovery_info.version, true);
      if (!*alive) co_return;
      auto r = ceph::make_message<MOSDPGPush>();
      r->from = whoami_;
      r->pgid = spg_t(pgid_.pgid, m->from.shard);
      r->map_epoch = get_osdmap_epoch();
      r->min_epoch = m->min_epoch;
      r->pushes = std::move(pushes);
      r->compute_cost(osd_.cct());
      osd_.send_to_osd(m->from.osd, r);
    }
  });
}

void PG::send_push_reply(ceph::ref_t<MOSDPGPush> m) {
  auto r = ceph::make_message<MOSDPGPushReply>();
  r->from = whoami_;
  r->pgid = spg_t(pgid_.pgid, m->from.shard);
  r->map_epoch = get_osdmap_epoch();
  r->min_epoch = m->min_epoch;
  PushReplyOp op;
  op.soid = m->pushes.back().soid;
  r->replies.push_back(op);
  osd_.send_to_osd(m->from.osd, r);
}

void PG::handle_push(ceph::ref_t<MOSDPGPush> m) {
  if (deleted_ || m->pushes.empty() ||
      m->map_epoch < ps_.get_info().history.same_interval_since)
    return;
  if (ps_.is_primary()) {  // the answer to our pull
    deliver({kPull, m->from.osd, m->pushes.back().soid}, m);
    return;
  }
  if (ps_.get_primary().osd != m->from.osd) return;
  ObjectStore::Transaction t;
  apply_pushes(m->pushes, t);
  const PushOp& head = m->pushes.back();
  if (ps_.get_pg_log().get_missing().is_missing(head.soid))
    ps_.recover_got(head.soid, head.version, false, t);
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  epoch_t interval = ps_.get_info().history.same_interval_since;
  t.register_on_commit(new LambdaContext([osd, pgid, interval, m](int) {
    PG* pg = osd->find_pg(pgid);
    if (pg && pg->ps_.get_info().history.same_interval_since == interval) pg->send_push_reply(m);
  }));
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_push_reply(ceph::ref_t<MOSDPGPushReply> m) {
  if (m->replies.empty()) return;
  deliver({kPush, m->from.osd, m->replies.back().soid}, m);
}

void PG::handle_recovery_delete(ceph::ref_t<MOSDPGRecoveryDelete> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  if (ps_.get_primary().osd != m->from.osd) return;
  ObjectStore::Transaction t;
  for (auto& [oid, v] : m->objects) {
    if (!owns(oid)) continue;
    remove_with_clones(oid, t);
    if (ps_.get_pg_log().get_missing().is_missing(oid)) ps_.recover_got(oid, v, true, t);
  }
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  pg_shard_t me = whoami_;
  t.register_on_commit(new LambdaContext([osd, pgid, me, m](int) {
    PG* pg = osd->find_pg(pgid);
    if (!pg) return;
    auto r = ceph::make_message<MOSDPGRecoveryDeleteReply>();
    r->from = me;
    r->pgid = spg_t(pgid.pgid, m->from.shard);
    r->map_epoch = pg->get_osdmap_epoch();
    r->min_epoch = m->min_epoch;
    r->objects = m->objects;
    osd->send_to_osd(m->from.osd, r);
  }));
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_recovery_delete_reply(ceph::ref_t<MOSDPGRecoveryDeleteReply> m) {
  if (m->objects.empty()) return;
  deliver({kDelete, m->from.osd, m->objects.front().first}, m);
}

// ------------------------------------------------------------ backfill

void PG::on_backfill_reserved() {
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  uint64_t gen = rec_gen_;
  osd->after(0, [osd, pgid, gen] {
    PG* pg = osd->find_pg(pgid);
    if (pg && pg->rec_gen_ == gen) rt::spawn(pg->backfill_loop());
  });
}

rt::Task<void> PG::backfill_loop() {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  Osd* osd = &osd_;
  store::Store& store = osd->store();
  const pg_pool_t& pool = ps_.get_pgpool().info;
  const hobject_t pg_begin = pgid_.pgid.get_hobj_start();
  const hobject_t pg_end = pg_objects_end(pgid_.pgid, pool.get_pg_num());
  std::vector<pg_shard_t> targets(ps_.get_backfill_targets().begin(),
                                  ps_.get_backfill_targets().end());
  uint64_t pushed = 0, removed = 0;
  for (auto peer : targets) {
    spg_t tpg(pgid_.pgid, peer.shard);
    // The target has everything up to last_backfill (inclusive).
    hobject_t done = ps_.get_peer_info(peer).last_backfill;
    hobject_t from = done.is_min() ? pg_begin : done;  // list from (inclusive)
    for (;;) {
      // Ours in [from, next): one batch.
      hobject_t next;
      auto raw = co_await store.list(from, pg_end, kBackfillBatch, &next);
      if (!live()) co_return;
      std::vector<hobject_t> ours;
      for (auto& o : raw)
        if (!(o == done) && !is_pgmeta(o)) ours.push_back(o);
      bool last = next == pg_end;
      // From here, writes to the batch's objects reach the target in full;
      // the pushes below (each under the object's lock) then carry the
      // object as it is after any such write.
      // (Through the head of the batch's last object: its head is pushed
      // with it, even when the listing stopped among its clones.)
      backfill_started_[peer] = last || raw.empty() ? hobject_t::get_max() : head_of(raw.back());
      // Theirs in the same range: remove what we do not have.
      osd->send_to_osd(peer.osd, ceph::make_message<MOSDPGScan>(
                                     MOSDPGScan::OP_SCAN_GET_DIGEST, whoami_, get_osdmap_epoch(),
                                     get_osdmap_epoch(), tpg, from, last ? pg_end : next));
      auto reply = co_await await_reply({kScan, peer.osd, from});
      if (!live() || !reply) co_return;
      std::map<hobject_t, eversion_t> theirs;
      try {
        auto p = reply->get_data().cbegin();
        ceph::decode(theirs, p);
      } catch (const ceph::buffer::error&) {
        co_return;
      }
      auto rm = ceph::make_message<MOSDPGBackfillRemove>(tpg, get_osdmap_epoch());
      for (auto& [o, v] : theirs) {
        co_await store.warm(o);
        if (!live()) co_return;
        if (!is_pgmeta(o) && !store.lookup(o)) rm->ls.emplace_back(o, v);
      }
      removed += rm->ls.size();
      if (!rm->ls.empty()) osd->send_to_osd(peer.osd, rm);
      // Ours, by head: each head with its clones as they are when pushed
      // (under the head's lock). A write since we listed the batch may
      // have made a clone the listing does not have; it travels too. (A
      // write between setting backfill_started_ and the push reaches the
      // target before the object does; the push then replaces it all.)
      std::vector<hobject_t> heads;
      for (auto& o : ours) {
        hobject_t h = head_of(o);
        if (heads.empty() || heads.back() != h) heads.push_back(h);
      }
      bool read_error = false;
      for (size_t i = 0; i < heads.size();) {
        size_t n = std::min(kRecoveryParallel, heads.size() - i);
        rt::WaitGroup wg;
        wg.add(n);
        for (size_t j = 0; j < n; ++j)
          rt::spawn_fn([this, alive, gen, osd, peer, tpg, &wg, &pushed, &theirs, &read_error,
                        h = heads[i + j]]() -> rt::Task<void> {
            co_await osd->lock_object(h);
            if (*alive && gen == rec_gen_) {
              auto pushes = co_await build_pushes(h, eversion_t(), true);
              if (*alive && gen == rec_gen_) {
                if (unreadable(pushes)) {
                  read_error = true;  // leave theirs alone
                } else if (pushes.back().attrset.count(kAbsentAttr)) {
                  // Deleted since we listed it: theirs goes, clones too.
                  auto rm = ceph::make_message<MOSDPGBackfillRemove>(tpg, get_osdmap_epoch());
                  for (auto& [o, v] : theirs)
                    if (head_of(o) == h) rm->ls.emplace_back(o, v);
                  if (rm->ls.empty() || rm->ls.back().first != h) rm->ls.emplace_back(h, eversion_t());
                  osd->send_to_osd(peer.osd, rm);
                } else {
                  size_t count = pushes.size();
                  auto m = ceph::make_message<MOSDPGPush>();
                  m->from = whoami_;
                  m->pgid = tpg;
                  m->map_epoch = get_osdmap_epoch();
                  m->min_epoch = ps_.get_last_peering_reset();
                  m->pushes = std::move(pushes);
                  m->compute_cost(osd->cct());
                  osd->send_to_osd(peer.osd, m);
                  if (co_await await_reply({kPush, peer.osd, h})) pushed += count;
                }
              }
            }
            osd->unlock_object(h);
            wg.done();
          });
        co_await wg.wait();
        if (!live()) co_return;
        i += n;
      }
      if (read_error) {
        // The target does not have the whole batch, so it must not be taken
        // for complete: stay in backfill, and do the batch again later.
        co_await osd->reactor().sleep_for(kReadErrorRetry);
        if (!live()) co_return;
        continue;
      }
      if (last) break;
      // The batch is on the target now (through its last object's head).
      done = head_of(raw.back());
      from = next;
      ps_.update_peer_last_backfill(peer, done);
      auto pm = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_PROGRESS,
                                                   get_osdmap_epoch(), get_osdmap_epoch(), tpg);
      pm->last_backfill = done;
      pm->stats = ps_.get_info().stats;
      osd->send_to_osd(peer.osd, pm);
    }
    ps_.update_peer_last_backfill(peer, hobject_t::get_max());
    auto fm = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_FINISH,
                                                 get_osdmap_epoch(), get_osdmap_epoch(), tpg);
    fm->last_backfill = hobject_t::get_max();
    fm->stats = ps_.get_info().stats;
    osd->send_to_osd(peer.osd, fm);
    auto ack = co_await await_reply({kBackfillAck, peer.osd, hobject_t::get_max()});
    if (!live() || !ack) co_return;
  }
  std::cerr << "pg " << pgid_ << ": backfill done, " << pushed << " objects pushed, " << removed
            << " removed" << std::endl;
  epoch_t e = get_osdmap_epoch();
  queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::Backfilled()));
}

// The target of a scan: our objects in [begin, end), with their versions.
void PG::handle_scan(ceph::ref_t<MOSDPGScan> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  if (m->op == MOSDPGScan::OP_SCAN_DIGEST) {
    deliver({kScan, m->from.osd, m->begin}, m);
    return;
  }
  auto alive = alive_;
  rt::spawn_fn([this, alive, m]() -> rt::Task<void> {
    std::map<hobject_t, eversion_t> objs;
    store::Store& store = osd_.store();
    const pg_pool_t& pool = ps_.get_pgpool().info;
    const hobject_t end = std::min(m->end, pg_objects_end(pgid_.pgid, pool.get_pg_num()));
    for (hobject_t next = m->begin; next < end;) {
      auto batch = co_await store.list(next, end, 1024, &next);
      for (auto& o : batch) {
        if (is_pgmeta(o)) continue;
        co_await store.warm(o);
        const store::OnodeRef on = store.lookup(o);
        objs[o] = eversion_t(0, on ? on->version : 0);
      }
      if (!*alive) co_return;
    }
    auto r = ceph::make_message<MOSDPGScan>(MOSDPGScan::OP_SCAN_DIGEST, whoami_, get_osdmap_epoch(),
                                            m->query_epoch, spg_t(pgid_.pgid, m->from.shard),
                                            m->begin, m->end);
    ceph::encode(objs, r->get_data());
    osd_.send_to_osd(m->from.osd, r);
  });
}

void PG::handle_backfill(ceph::ref_t<MOSDPGBackfill> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  int from = m->get_source().num();
  if (m->op == MOSDPGBackfill::OP_BACKFILL_FINISH_ACK) {
    deliver({kBackfillAck, from, hobject_t::get_max()}, m);
    return;
  }
  if (ps_.get_primary().osd != from) return;
  ObjectStore::Transaction t;
  bool finish = m->op == MOSDPGBackfill::OP_BACKFILL_FINISH;
  ps_.update_backfill_progress(m->last_backfill, m->stats, !finish, t);
  if (finish) {
    Osd* osd = &osd_;
    spg_t pgid = pgid_;
    t.register_on_commit(new LambdaContext([osd, pgid, m, from](int) {
      PG* pg = osd->find_pg(pgid);
      if (!pg) return;
      epoch_t e = pg->get_osdmap_epoch();
      osd->send_to_osd(from, ceph::make_message<MOSDPGBackfill>(
                                 MOSDPGBackfill::OP_BACKFILL_FINISH_ACK, e, m->query_epoch,
                                 spg_t(pgid.pgid, pg->ps().get_primary().shard)));
      osd->queue_pg_event(pgid,
                          std::make_shared<PGPeeringEvent>(e, e, RecoveryDone()));
    }));
  }
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_backfill_remove(ceph::ref_t<MOSDPGBackfillRemove> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  ObjectStore::Transaction t;
  coll_t c(pgid_);
  for (auto& [o, v] : m->ls)
    if (owns(o)) t.remove(c, ghobject_t(o, ghobject_t::NO_GEN, pgid_.shard));
  osd_.queue_transaction(*this, std::move(t));
}

}  // namespace nvosd::osd
