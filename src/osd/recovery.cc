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
// fine for RBD's 4 MiB objects; chunking is for later. One that is too large
// for a transaction is stored in several (push.h). A head travels with
// its clones in log-based recovery: the PG log records writes to heads
// only (a clone is made by its head's write).
#include <algorithm>
#include <iostream>

#include "common/dout.h"
#include "common/errno.h"
#include "include/Context.h"
#include "osd/log_handler.h"
#include "osd/full_state.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/pg.h"
#include "osd/pull.h"
#include "osd/push.h"
#include "store/ceph_txn.h"
#include "store/store.h"

#define dout_subsys ceph_subsys_osd

namespace nvosd::osd {

namespace {
constexpr size_t kRecoveryParallel = 8;
constexpr uint32_t kBackfillBatch = 64;
constexpr auto kReadErrorRetry = std::chrono::seconds(30);

bool is_pgmeta(const hobject_t& o) { return o.pool >= 0 && o.oid.name.empty(); }
}  // namespace

// ------------------------------------------------------------ plumbing

template <typename M>
void PG::deliver(ceph::ref_t<M> m) {
  const auto tag = tag_of(*m);
  if (tag && !replies_.deliver(*tag, m))
    ldout(osd_.cct(), 5) << "pg " << pgid_ << ": nobody waits for " << *m << " from osd."
                         << tag->key.osd << ", dropped" << dendl;
}

void PG::cancel_recovery() {
  ++rec_gen_;
  gate_.look_again();
  replies_.cancel_all();
  for (auto& [peer, reach] : backfill_reach_)  // a backfill begins again from last_backfill
    if (ps_.has_peer_info(peer))
      const_cast<pg_info_t&>(ps_.get_peer_info(peer)).stats.stats.sum.sub(reach.ahead);  // (ps_ is ours)
  backfill_reach_.clear();
  refusals_.clear();
  read_errors_.clear();
  unrepaired_.clear();
  deferring_recovery_ = recovery_runs_ = false;
}

rt::Task<void> PG::commit(ObjectStore::Transaction t) {
  auto ev = std::make_shared<rt::Event>();
  t.register_on_commit(new LambdaContext([ev](int) { ev->set(); }));
  osd_.queue_transaction(*this, std::move(t));
  co_await ev->wait();
}

rt::Task<int> PG::try_commit(ObjectStore::Transaction t) {
  struct State {
    rt::Event done;
    int r = 0;
  };
  auto s = std::make_shared<State>();
  t.register_on_commit(new LambdaContext([s](int) { s->done.set(); }));
  osd_.queue_transaction(*this, std::move(t), [s](int r) {
    s->r = r;
    s->done.set();
  });
  co_await s->done.wait();
  co_return s->r;
}

bool PG::should_send_op(pg_shard_t peer, const hobject_t& oid) const {
  if (peer == whoami_ || !ps_.get_backfill_targets().count(peer)) return true;
  const hobject_t& last_backfill = ps_.get_peer_info(peer).last_backfill;
  auto it = backfill_reach_.find(peer);
  return it == backfill_reach_.end() ? oid <= last_backfill
                                     : it->second.gets_writes(oid, last_backfill);
}

void PG::target_has(pg_shard_t peer, const object_stat_sum_t& more) {
  // (update_complete_backfill_object_stats() is for all targets at once: ours are filled one after
  // the other.)
  const_cast<pg_info_t&>(ps_.get_peer_info(peer)).stats.stats.sum.add(more);  // (ps_ is ours)
  backfill_reach_[peer].ahead.add(more);
}

pg_stat_t PG::stats_for(pg_shard_t peer) const {
  const pg_stat_t& ours = ps_.get_info().stats;
  if (peer == whoami_ || !ps_.get_backfill_targets().count(peer) || !ps_.get_peer_info(peer).is_incomplete())
    return ours;
  const auto reach = backfill_reach_.find(peer);
  return stats_for_target(ours, ps_.get_peer_info(peer).stats,
                          reach == backfill_reach_.end() ? object_stat_sum_t() : reach->second.ahead);
}

// ------------------------------------------------------------ objects as pushes

rt::Task<PushOp> PG::build_push(const hobject_t& oid, eversion_t v) {
  auto alive = alive_;
  int err = 0;
  PushOp p = co_await read_push(osd_.store(), oid, v, &err);
  // (Once: recovery comes back to it every 30 s.)
  if (err < 0 && *alive && read_errors_.is_new(p.soid, whoami_.osd)) {
    get_clog_error() << pgid_ << " cannot read " << p.soid << ": " << cpp_strerror(err);
    std::cerr << "pg " << pgid_ << ": cannot read " << p.soid << ": " << cpp_strerror(err)
              << std::endl;
  }
  co_return p;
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

rt::Task<bool> PG::restore_own_copy(const hobject_t& o, int* why) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  std::vector<pg_shard_t> from;
  for (auto& s : ps_.get_actingset()) {
    if (s == whoami_ || ps_.get_backfill_targets().count(s)) continue;
    auto pm = ps_.get_peer_missing().find(s);
    if (pm == ps_.get_peer_missing().end() || pm->second.is_missing(head_of(o))) continue;
    from.push_back(s);
  }
  // Ours is bad in its data only: what else it says holds (the index has
  // checksums of its own), so another copy that is not at its version is no
  // copy of it.
  co_await osd_.store().warm(o);
  if (!*alive || gen != rec_gen_) co_return false;
  std::optional<uint64_t> version;
  if (const auto on = osd_.store().lookup(o)) version = on->version;
  for (auto& s : from) {
    int r = co_await repair_copy(o, s, whoami_, version);
    if (!*alive || gen != rec_gen_) co_return false;
    if (r == 0) {
      std::cerr << "pg " << pgid_ << ": restored " << o << " from osd." << s.osd << std::endl;
      co_return true;
    }
    if (why && (r == -E2BIG || r == -ENOSPC || r == -ERESTART)) *why = r;
    if (r == -E2BIG || r == -ENOSPC) break;  // so it would be from any other
  }
  co_return false;
}

rt::Task<Repair> PG::repair_unreadable(hobject_t o, bool in_write) {
  auto alive = alive_;
  const uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  // Scrub compares the object as it is: as a write does, wait until it is
  // done with it. (For an op that writes, it waits already.)
  while (!in_write && repair_must_wait(o)) {
    co_await wait_scrub_range();
    if (!live()) co_return Repair::kCancelled;
  }
  const char* why = "no other OSD has a good copy";
  Repair did = Repair::kNoCopy;
  // As a client's write: what is left is for deletes.
  if (osd_.store().fullness() >= failsafe_ratio(osd_.cct()->_conf->osd_failsafe_full_ratio)) {
    why = "the OSD is too full to write it again";
  } else {
    if (!in_write) write_started(o);
    int refused = 0;
    did = co_await restore_or_again(live, [&] { return restore_own_copy(o, &refused); });
    if (*alive && !in_write) write_finished(o);
    if (did == Repair::kCancelled) co_return did;
    if (refused == -ENOSPC) why = "no space to write it again";
    if (refused == -ERESTART) why = "it changed while it was written again";
    if (refused == -E2BIG) why = "too large to be written again in one transaction";
  }
  if (did == Repair::kDone) {
    unrepaired_.erase(o);
    get_clog_error() << pgid_ << " osd." << whoami_.osd << " could not read " << o
                     << " for a client: repaired from another copy";
  } else if (unrepaired_.insert(o).second) {  // (clients may go on trying)
    get_clog_error() << pgid_ << " osd." << whoami_.osd << " cannot read " << o << " for a client: " << why;
    std::cerr << "pg " << pgid_ << ": cannot read " << o << " for a client: " << why << std::endl;
  }
  co_return did;
}

rt::Task<std::vector<PushOp>> PG::build_good_pushes(const hobject_t& oid, eversion_t v,
                                                    bool must_exist) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto pushes = co_await build_pushes(oid, v, true);
  std::vector<hobject_t> bad;
  for (auto& p : pushes)
    if (is_unreadable(p) || (must_exist && p.soid == oid && is_absent(p))) bad.push_back(p.soid);
  if (bad.empty()) co_return pushes;
  for (auto& o : bad) {
    if (!*alive || gen != rec_gen_) co_return pushes;
    if (!co_await restore_own_copy(o)) co_return pushes;
  }
  co_return co_await build_pushes(oid, v, true);
}

void PG::remove_with_clones(const hobject_t& head, ObjectStore::Transaction& t) {
  osd::remove_with_clones(t, coll_t(pgid_), pgid_.shard, head, load_snapset(osd_.store().lookup(head)));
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

rt::Task<PG::Stored> PG::apply_pushes(const std::vector<PushOp>& pushes,
                                      ObjectStore::Transaction& t, bool* absent,
                                      std::vector<hobject_t>* pieces) {
  coll_t c(pgid_);
  auto g = [&](const hobject_t& o) { return ghobject_t(o, ghobject_t::NO_GEN, pgid_.shard); };
  std::vector<const PushOp*> good;
  ObjectStore::Transaction last;
  for (auto& p : pushes) {
    if (!owns(p.soid)) continue;
    if (is_absent(p)) {
      if (absent) *absent = true;
      continue;
    }
    good.push_back(&p);
  }
  std::vector<ObjectStore::Transaction> before;
  std::vector<hobject_t> temps;
  // (Those in `before` are ours alone: no room for a PG log entry in them.)
  const char* why = nullptr;
  Stored result = Stored::kYes;
  if (!place_pushes(good, c, pgid_.shard, kMaxClientRecord, osd_.store().max_record(), &before,
                    &temps, &last)) {
    why = "an omap value or xattr of it is larger than its log takes";
    result = Stored::kTooLarge;
  } else if (!before.empty() || !room_now(osd_.store(), last, osd_.leave_free(), &osd_.room_line())) {
    const bool in_pieces = !before.empty();
    auto alive = alive_;
    const uint64_t gen = rec_gen_, ended = reservations_ended_;
    Osd& osd = osd_;
    const spg_t pgid = pgid_;
    // What the pushes are to replace. The primary holds the objects' locks, so
    // nothing should change it; if something does, they are too old.
    auto now = [&] {
      std::vector<eversion_t> need;
      const auto& missing = ps_.get_pg_log().get_missing().get_items();
      for (auto* p : good) {
        auto it = missing.find(p->soid);
        need.push_back(it == missing.end() ? eversion_t() : it->second.need);
      }
      return std::pair(std::move(need), stored_versions(osd.store(), good));
    };
    const auto then = now();
    auto same_pg = [&] { return *alive && gen == rec_gen_; };
    auto live = [&] { return same_pg() && ended == reservations_ended_ && now() == then; };
    const Leave leave = [&osd] { return osd.leave_free(); };
    if (pieces) *pieces = temps;
    std::chrono::milliseconds wait = kPromised;
    if (in_pieces) wait = co_await wait_for_turn(osd.pieces_turn());
    int r = -ERESTART;
    if (live()) {
      // A new interval waits for these, as for any commit, and so does the
      // removal of the PG.
      commit_started();
      ++placing_;
      r = in_pieces ? co_await store_pieces(osd.store(), std::move(before), std::move(temps), leave, live, wait, &osd.room_line())
                 : co_await room_for_push(osd.store(), last, leave, live, kPromised, &osd.room_line());
      if (*alive) {
        --placing_;
        commit_finished();
      }
    }
    if (in_pieces) osd.pieces_turn().unlock(r == -ENOSPC);
    if (r < 0 && r != -ENOSPC && r != -ERESTART && r != -ESHUTDOWN) {
      std::cerr << "pg " << pgid << ": store commit failed: " << cpp_strerror(r) << std::endl;
      ceph_abort_msg("store commit failed");
    }
    if (!same_pg() || r == -ESHUTDOWN) co_return Stored::kCancelled;
    if (r == -ENOSPC) {
      why = "there is no room for it beside the old copy";
      result = Stored::kNoRoom;
    } else if (r < 0) {
      std::cerr << "pg " << pgid << ": " << pushes.back().soid
                << " changed, or recovery stopped, while a copy of it was being stored: that copy is dropped"
                << std::endl;
      co_return Stored::kNotNow;
    }
  }
  if (why) {
    // (Once: recovery comes back to it.)
    if (read_errors_.is_new(pushes.back().soid, whoami_.osd)) {
      get_clog_error() << pgid_ << " osd." << whoami_.osd << " cannot store " << pushes.back().soid
                       << ": " << why;
      std::cerr << "pg " << pgid_ << ": cannot store " << pushes.back().soid
                << ": " << why << std::endl;
    }
    co_return result;
  }
  // Our clones of a head that its new SnapSet no longer lists (trimmed while we
  // were away).
  for (auto* p : good) {
    if (p->soid.snap != CEPH_NOSNAP) continue;
    SnapSet mine = load_snapset(osd_.store().lookup(p->soid)), theirs;
    if (auto it = p->attrset.find(kSnapsetAttr); it != p->attrset.end()) {
      auto q = it->second.cbegin();
      theirs.decode(q);
    }
    for (auto cid : mine.clones)
      if (std::find(theirs.clones.begin(), theirs.clones.end(), cid) == theirs.clones.end()) {
        hobject_t co = p->soid;
        co.snap = cid;
        t.remove(c, g(co));
      }
  }
  t.append(last);
  co_return Stored::kYes;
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

std::vector<hobject_t> PG::recoverable_objects() const {
  std::vector<hobject_t> v;
  auto add = [&](const auto& missing) {
    for (auto& [oid, item] : missing.get_items())
      if (can_recover(oid)) v.push_back(oid);
  };
  add(ps_.get_pg_log().get_missing());
  for (auto& peer : ps_.get_acting_recovery_backfill()) {
    if (peer == whoami_) continue;
    if (auto pm = ps_.get_peer_missing().find(peer); pm != ps_.get_peer_missing().end())
      add(pm->second);
  }
  std::sort(v.begin(), v.end());
  v.erase(std::unique(v.begin(), v.end()), v.end());
  return v;
}

// (It keeps its reservations: the others of its objects are where they belong,
// and it would begin again from the start. When the OSD map says that an OSD is
// full, it gives them back: stop_recovery_if_full(), handle_scan().)
rt::Task<void> PG::pause_recovery(uint64_t toofull) {
  auto alive = alive_;
  const uint64_t gen = rec_gen_;
  const bool full = refusals_.no_room();
  if (full) {
    ps_.state_set(toofull);
    publish_stats_to_osd();
  }
  auto over = pause_ = std::make_shared<rt::Event>();
  rt::spawn_fn([&reactor = osd_.reactor(), over]() -> rt::Task<void> {
    co_await reactor.sleep_for(kReadErrorRetry);
    over->set();
  });
  co_await over->wait();
  if (!full || !*alive || gen != rec_gen_ || deferring_recovery_) co_return;  // (PeeringState clears it)
  ps_.state_clear(toofull);
  publish_stats_to_osd();
}

rt::Task<void> PG::recovery_loop() {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  recovery_runs_ = true;
  auto live = [&] { return *alive && gen == rec_gen_ && !deferring_recovery_; };
  auto round = [&](const std::vector<hobject_t>& todo) -> rt::Task<size_t> {
    size_t recovered = 0;
    for (size_t i = 0; i < todo.size();) {
      // (Looked at also while a flag holds it back: it may get full then.)
      auto may = [this] {
        stop_recovery_if_full();
        return deferring_recovery_ || may_recover(ps_.get_osdmap()->get_flags());
      };
      if (!co_await gate_.pass(may, live) || !live()) break;
      size_t n = std::min(kRecoveryParallel, todo.size() - i);
      rt::WaitGroup wg;
      wg.add(n);
      for (size_t j = 0; j < n; ++j)
        rt::spawn_fn([this, alive, &wg, &recovered, oid = todo[i + j]]() -> rt::Task<void> {
          if (*alive && co_await recover_object(oid) == 0) ++recovered;
          wg.done();
        });
      co_await wg.wait();
      if (!live()) break;
      i += n;
      publish_stats_to_osd();  // (what we missed ourselves nobody else publishes)
    }
    co_return recovered;
  };
  // Every copy of what is left had a read error, which may pass, or an OSD
  // that misses it cannot store it.
  // Or it is to go back to an older copy, and the monitors have yet to say which
  // snapshots are gone: their answer ends the pause.
  auto pause = [&]() -> rt::Task<void> {
    const bool missed = std::exchange(purged_missed_, false);
    if (missed && purged_snaps_) co_return;  // it came meanwhile
    if (!missed)
      std::cerr << "pg " << pgid_ << ": recovery stalled, " << ps_.get_num_unfound() << " unfound, "
                << recoverable_objects().size() << " not readable or not storable; looking again in "
                << kReadErrorRetry.count() << " s" << std::endl;
    co_await pause_recovery(PG_STATE_RECOVERY_TOOFULL);
  };
  find_all_reverted();
  const bool done = co_await recover_in_rounds([this] { return recoverable_objects(); }, round, pause, live);
  if (!done || !live()) co_return;
  recovery_runs_ = false;
  epoch_t e = get_osdmap_epoch();
  if (ps_.needs_recovery()) {
    say_late();
    std::cerr << "pg " << pgid_ << ": recovery stalled, " << ps_.get_num_unfound()
              << " unfound; waiting for a peer that has them" << std::endl;
    // As Ceph's find_unfound: ask OSDs we have not asked yet what they have,
    // and leave Recovering, which ignores the DoRecovery that follows when
    // one of them has an object.
    PeeringCtx ctx;
    ps_.discover_all_missing(ctx);
    dispatch(ctx);
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::UnfoundRecovery()));
    co_return;
  }
  if (ps_.needs_backfill())
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::RequestBackfill()));
  else
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::AllReplicasRecovered()));
}

// PeeringState leaves Recovering for want of a source. One that turned up
// since recovery_loop ended was ignored: start again.
void PG::on_recovery_cancelled() {
  if (deferring_recovery_) {  // (DeferRecovery starts it again)
    cancel_recovery();
    return;
  }
  if (recoverable_objects().empty()) return;
  epoch_t e = get_osdmap_epoch();
  queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::DoRecovery()));
}

rt::Task<int> PG::recover_object(const hobject_t& oid) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  for (int tries = 0; is_missing_anywhere(oid); ++tries) {
    if (!ps_.is_primary() || !ps_.is_active()) co_return kCancelled;
    find_reverted(oid);
    if (tries == 3 || !can_recover(oid)) co_return kCancelled;
    int r = 0;
    if (auto it = recovering_.find(oid); it != recovering_.end()) {
      auto ev = it->second;
      co_await ev->wait();
    } else {
      r = co_await do_recover_object(oid);
    }
    if (!*alive || gen != rec_gen_) co_return kCancelled;
    if (r < 0 && r != -EAGAIN) co_return kCancelled;
  }
  co_return 0;
}

bool PG::knows_purged(const hobject_t& oid) {
  if (purged_snaps_) return true;
  // (A pool that never had a snapshot has no clones.)
  const pg_pool_t* pool = ps_.get_osdmap()->get_pg_pool(pgid_.pool());
  if (!pool || pool->get_snap_seq() == 0) return true;
  ask_purged(oid);
  return false;
}

void PG::ask_purged(const hobject_t& oid) {
  purged_missed_ = true;
  purged_waits_.insert(oid);
  if (!std::exchange(purged_asked_, true)) rt::spawn(purged_question());
}

void PG::forget_purged() {
  ++purged_gen_;
  purged_snaps_.reset();
  purged_waits_.clear();
  purged_asked_ = purged_missed_ = false;
}

rt::Task<void> PG::purged_question() {
  auto alive = alive_;
  const uint64_t gen = purged_gen_;
  Osd& osd = osd_;
  for (bool said = false;;) {
    const uint64_t pruned = snaps_pruned_;
    auto s = co_await osd.purged_snaps(pgid_.pool());
    if (!*alive || gen != purged_gen_) co_return;
    if (s && pruned == snaps_pruned_) {  // (else some are missing in it)
      purged_snaps_ = std::move(s);
      break;
    }
    if (!s && !std::exchange(said, true))
      std::cerr << "pg " << pgid_ << ": " << purged_waits_.size() << " objects cannot go back to an older copy yet: "
                << "the monitors do not say which snapshots are gone" << std::endl;
  }
  purged_asked_ = false;
  if (pause_) pause_->set();
  const spg_t pgid = pgid_;
  for (auto& oid : std::exchange(purged_waits_, {})) osd.recover_if_waited_for(pgid, oid);
}

bool PG::drop_purged_clones(std::vector<PushOp>& pushes, std::vector<snapid_t>* removed) {
  const hobject_t oid = pushes.back().soid;
  if (snapset_in(pushes.back()).clones.empty()) return true;
  if (!purged_snaps_) {  // (the map had more since the try began)
    ask_purged(oid);
    return false;
  }
  const auto& queue = ps_.get_osdmap()->get_removed_snaps_queue();
  const auto q = queue.find(pgid_.pool());
  auto gone = [&](snapid_t s) {
    return is_gone(s, *purged_snaps_, q == queue.end() ? nullptr : &q->second, ps_.get_info().purged_snaps);
  };
  drop_clones(pushes, gone, removed);
  if (!removed->empty())
    std::cerr << "pg " << pgid_ << ": " << oid << " goes back without " << removed->size()
              << " of its clones: their snapshots are gone" << std::endl;
  return true;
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
    const eversion_t have = it->second.have;
    // Set: it is given up at `need`, and gets this older version back.
    // It can be given up while we wait, at a newer version: a copy of `need` is then not
    // the one to store, and an OSD without it no reason to name that version again.
    // -EAGAIN: from the start, for the newer one.
    auto still = [&] {
      const auto now = items.find(oid);
      return now != items.end() && now->second.need == need;
    };
    const auto back_to = del ? std::nullopt : reverts_.to(ps_.get_pg_log().get_log(), oid, need);
    // (Before anything is read or asked for. If ours is that copy and has no clones, there is
    // nothing to know. Of another's we cannot tell before it is here.)
    if (back_to) {
      bool clones = true;
      if (have == *back_to) {
        co_await osd->store().warm(oid);
        if (!live()) co_return kCancelled;
        if (!still()) co_return -EAGAIN;
        if (const auto on = osd->store().lookup(oid))
          clones = on->xattrs.count(kSnapsetAttr) && !says_no_clones(on->xattrs);
      }
      if (clones && !knows_purged(oid)) co_return -EIO;  // again when we do
    }
    ObjectStore::Transaction t;
    bool here = false;
    if (back_to && have == *back_to) {
      // (Read, with its clones: nobody asks the others for it once it has the new version.)
      auto own = co_await build_pushes(oid, need, true);
      if (!live()) co_return kCancelled;
      if (!still()) co_return -EAGAIN;
      if (carries_object(own) && is_copy_at(own.back(), *back_to, Known::kYes)) {
        std::vector<snapid_t> gone;
        if (!drop_purged_clones(own, &gone)) co_return -EIO;  // again later
        const coll_t c(pgid_);
        const ghobject_t head(oid, ghobject_t::NO_GEN, pgid_.shard);
        auto attr = reverted(own.back().attrset[kMtimeAttr], need);
        t.setattr(c, head, kMtimeAttr, attr);
        if (auto ss = own.back().attrset.find(kSnapsetAttr); ss != own.back().attrset.end())
          t.setattr(c, head, kSnapsetAttr, ss->second);
        for (auto s : gone) {
          ghobject_t clone = head;
          clone.hobj.snap = s;
          t.remove(c, clone);
        }
        here = true;
      } else {
        std::cerr << "pg " << pgid_ << ": " << oid << " is to go back to " << *back_to
                  << ", but ours is another, or cannot be read: asking the others" << std::endl;
        ps_.force_object_missing(whoami_, oid, need);
        find_reverted(oid);
      }
    }
    std::vector<hobject_t> got{oid};  // its clones come with it
    if (del) {
      remove_with_clones(oid, t);
    } else if (!here) {
      if (refusals_.wait(oid, whoami_.osd, ceph::mono_clock::now())) co_return -EFBIG;
      // A source may not have the object, or fail to read it: try them all.
      auto ask = [&](pg_shard_t from) -> rt::Task<PullResult> {
        auto m = ceph::make_message<MOSDPGPull>();
        m->from = whoami_;
        m->pgid = spg_t(pgid_.pgid, from.shard);
        m->map_epoch = get_osdmap_epoch();
        m->min_epoch = ps_.get_last_peering_reset();
        PullOp po;
        po.soid = oid;
        po.recovery_info.soid = oid;
        po.recovery_info.version = need;
        po.recovery_progress.first = true;
        m->set_pulls({po});
        auto req = replies_.request({ReplyKind::kPull, from.osd, oid}, m->min_epoch);
        late_asked_.asking(oid, from);
        osd->send_to_osd(from.osd, m);
        const bool late = !ps_.get_missing_loc().get_locations(oid).count(from);
        auto reply = co_await req.reply();
        if (!live() || !still()) co_return PullResult::kCancelled;
        if (!reply) co_return PullResult::kReadError;  // it went down: check_recovery_sources()
        auto& pushes = static_cast<MOSDPGPush*>(reply.get())->pushes;
        if (carries_object(pushes)) {
          // Of these OSDs we know no version for sure: it has to be the right one.
          PushOp& head = pushes.back();
          if ((late || back_to) && !is_copy_at(head, need, Known::kNo)) {
            if (!back_to || !is_copy_at(head, *back_to, Known::kYes)) {
              std::cerr << "pg " << pgid_ << ": osd." << from.osd << " has another version of " << oid
                        << ", or one that does not say which: not taken for " << need << std::endl;
              co_return PullResult::kNoCopy;
            }
            head.attrset[kMtimeAttr] = reverted(head.attrset[kMtimeAttr], need);
          }
          if (back_to) {
            std::vector<snapid_t> gone;  // (apply_pushes() removes ours)
            if (!drop_purged_clones(pushes, &gone)) co_return PullResult::kNotStored;  // tried again later
          }
          const Stored s = co_await apply_pushes(pushes, t);
          if (!live() || !still()) co_return PullResult::kCancelled;
          if (s == Stored::kYes) {
            for (auto& p : pushes)
              if (!is_absent(p)) got.push_back(p.soid);
            co_return PullResult::kGot;
          }
          if (s == Stored::kCancelled) co_return PullResult::kCancelled;
          refusals_.refused(oid, whoami_.osd, ceph::mono_clock::now(), s != Stored::kTooLarge, s == Stored::kNoRoom);
          co_return PullResult::kNotStored;  // tried again later
        }
        const bool bad = unreadable(pushes);
        if (!bad || read_errors_.is_new(oid, from.osd))
          std::cerr << "pg " << pgid_ << ": osd." << from.osd
                    << (bad ? " cannot read " : " does not have ") << oid << " to recover"
                    << std::endl;
        // (A late one, or one with the older copy, is asked once: else there would be no
        // giving up the object.)
        co_return bad && !late && !back_to ? PullResult::kReadError : PullResult::kNoCopy;
      };
      // As Ceph's on_failed_pull: that OSD misses the object too. It is no
      // source any more, gets a copy below once we have one, and the object
      // is unfound when nobody else has it.
      auto drop = [&](pg_shard_t from) {
        if (!ps_.get_missing_loc().get_locations(oid).count(from)) {
          late_asked_.asked(oid, from);
        } else {
          ps_.force_object_missing(from, oid, need);
          find_reverted(oid);
        }
        if (ps_.get_missing_loc().is_unfound(oid)) say_late();
        if (!can_recover(oid)) {
          std::cerr << "pg " << pgid_ << ": " << oid << " is unfound" << std::endl;
          get_clog_error() << pgid_ << " " << oid << " is unfound: no OSD in reach has a good copy";
        }
        publish_stats_to_osd();
      };
      const PullResult r = co_await pull_from_any(
          whoami_,
          [&] {
            const auto& loc = ps_.get_missing_loc();
            return loc.is_unfound(oid) ? late_sources(oid) : loc.get_locations(oid);
          },
          ask, drop);
      if (r == PullResult::kCancelled) co_return live() && !still() ? -EAGAIN : kCancelled;
      if (r != PullResult::kGot) co_return -EIO;
    }
    ps_.recover_got(oid, need, del, t);
    co_await commit(std::move(t));
    if (!live()) co_return kCancelled;
    refusals_.stored(oid, whoami_.osd);
    // (The others' only once they have it, too.)
    for (auto& o : got) read_errors_.repaired(o, whoami_.osd);
  }

  // 2. Each replica that misses it. (One that cannot store it does not keep it
  // from the others.)
  bool refused = false;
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
      auto req = replies_.request({ReplyKind::kDelete, peer.osd, oid}, m->min_epoch);
      osd->send_to_osd(peer.osd, m);
      reply = co_await req.reply();
    } else if (refusals_.wait(oid, peer.osd, ceph::mono_clock::now())) {
      refused = true;
      continue;
    } else {
      auto pushes = co_await build_good_pushes(oid, item.need, true);
      if (!live()) co_return kCancelled;
      // Still missing there: the replica must not count it as recovered.
      if (!carries_object(pushes)) co_return -EIO;
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = whoami_;
      m->pgid = spg_t(pgid_.pgid, peer.shard);
      m->map_epoch = get_osdmap_epoch();
      m->min_epoch = ps_.get_last_peering_reset();
      m->pushes = std::move(pushes);
      m->compute_cost(osd->cct());
      auto req = replies_.request({ReplyKind::kPush, peer.osd, oid}, m->min_epoch);
      osd->send_to_osd(peer.osd, std::move(m));  // (not to be kept here while we wait)
      reply = co_await req.reply();
    }
    if (!live() || !reply) co_return kCancelled;
    if (!item.is_delete() && !push_stored(oid, peer, *reply)) {
      refused = true;
      continue;
    }
    ps_.on_peer_recover(peer, oid, item.need);
  }
  if (refused) co_return -EFBIG;  // as with a read error: again later
  object_stat_sum_t st;
  st.num_objects_recovered = 1;
  const auto on = osd->store().lookup(oid);
  if (on) st.num_bytes_recovered = on->size;
  // A whiteout is there for its clones. One that has none any more, as it went back to an
  // older copy without them, can go now that no OSD misses it.
  if (on && is_empty_whiteout(on->xattrs)) rt::spawn(osd->remove_whiteout(pgid_, oid));
  ps_.object_recovered(oid, st);
  read_errors_.recovered(oid);
  late_asked_.recovered(oid);
  reverts_.recovered(oid);
  osd->object_readable(pgid_, oid);  // the ops held for it
  co_return 0;
}

// ------------------------------------------------------------ unfound objects

std::set<pg_shard_t> PG::late_sources(const hobject_t& oid) const {
  if (deleted_ || !ps_.is_primary()) return {};
  eversion_t need;
  if (!ps_.get_missing_loc().needs_recovery(oid, &need) ||
      reverts_.to(ps_.get_pg_log().get_log(), oid, need))
    return {};
  auto s = late_asked_.left(oid, not_backfilled(oid, whoami_, ps_.get_peer_info()));
  std::erase_if(s, [&](const pg_shard_t& p) { return !ps_.get_osdmap()->is_up(p.osd); });
  return s;
}

// PeeringState starts recovery again only for an OSD whose log has an object.
void PG::recover_if_found() {
  if (deleted_ || !ps_.is_primary() || !ps_.is_active() || !ps_.is_recovery_unfound() || recovery_runs_) return;
  find_all_reverted();
  if (recoverable_objects().empty()) return;
  const epoch_t e = get_osdmap_epoch();
  queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::DoRecovery()));
}

bool PG::being_given_up(eversion_t need) const {
  return std::any_of(repops_.begin(), repops_.end(),
                     [&](auto& r) { return r.second->gives_up && gives_up(r.second->lost, need); });
}

std::vector<std::pair<hobject_t, eversion_t>> PG::unfound_objects() const {
  std::vector<std::pair<hobject_t, eversion_t>> v;
  for (auto& [oid, item] : ps_.get_missing_loc().get_needs_recovery())
    if (ps_.get_missing_loc().is_unfound(oid) && !being_given_up(item.need)) v.emplace_back(oid, item.need);
  return v;
}

bool PG::all_asked(const std::vector<std::pair<hobject_t, eversion_t>>& unfound) const {
  return ps_.all_unfound_are_queried_or_lost(ps_.get_osdmap()) &&
         std::all_of(unfound.begin(), unfound.end(), [&](auto& o) { return late_sources(o.first).empty(); });
}

void PG::find_reverted(const hobject_t& oid) {
  eversion_t need;
  const auto& loc = ps_.get_missing_loc();
  if (!loc.is_unfound(oid) || !loc.needs_recovery(oid, &need) || being_given_up(need)) return;
  const auto to = reverts_.to(ps_.get_pg_log().get_log(), oid, need);
  if (!to) return;
  reverts_.add(oid, need, *to);
  auto s = revert_sources(oid, *to, ps_.get_peer_missing());
  std::erase_if(s, [&](const pg_shard_t& p) { return !ps_.get_osdmap()->is_up(p.osd); });
  if (older_copy(ps_.get_pg_log().get_missing(), oid) == *to) s.insert(whoami_);
  ps_.set_revert_with_targets(oid, s);
}

void PG::find_all_reverted() {
  std::vector<hobject_t> all;
  for (auto& [oid, item] : ps_.get_missing_loc().get_needs_recovery())
    if (!item.is_delete()) all.push_back(oid);
  for (auto& oid : all) find_reverted(oid);
}

void PG::say_late() {
  const uint64_t n = ps_.is_primary() ? ps_.get_num_unfound() : 0;
  if (!n) return;
  for (auto& [s, l] : std::exchange(late_, {})) {
    std::cerr << "pg " << pgid_ << ": " << l.text(s.osd, n) << std::endl;
    get_clog_error() << pgid_ << " " << l.text(s.osd, n);
  }
}

// An OSD of another interval can go down while we ask it, and ours stays.
void PG::check_recovery_sources(const OSDMapRef& map) {
  auto down = [&](int osd) { return !map->is_up(osd); };
  replies_.cancel_pulls(down);
  late_asked_.forget(down);
  reverts_.drop_sources(const_cast<MissingLoc&>(ps_.get_missing_loc()), down);  // (ps_ is ours)
}

ceph::ref_t<MOSDPGUpdateLogMissing> PG::make_give_up(const Repop& r, pg_shard_t to) const {
  auto m = ceph::make_message<MOSDPGUpdateLogMissing>(r.lost, spg_t(pgid_.pgid, to.shard), whoami_.shard, r.epoch,
                                                      r.lpr, r.tid, r.trim_to, r.committed_to);
  m->set_priority(CEPH_MSG_PRIO_HIGH);
  return m;
}

// As PrimaryLogPG::submit_log_entries(). Without entries: only asks. With no wait
// from the version to the queue, as submit_write().
std::shared_ptr<PG::Repop> PG::submit_lost(LogEntries entries) {
  auto r = std::make_shared<Repop>();
  r->tid = ++last_tid_;
  r->gives_up = true;
  r->lc = ps_.get_info().last_complete;
  r->epoch = get_osdmap_epoch();
  r->lpr = ps_.get_last_peering_reset();
  r->trim_to = calc_trim_to();
  r->committed_to = ps_.get_pg_committed_to();
  r->lost = std::move(entries);
  ObjectStore::Transaction t;
  if (!r->lost.empty()) {
    r->v = r->lost.back().version;
    r->oid = r->lost.back().soid;
    ps_.merge_new_log_entries(r->lost, t, r->trim_to, r->committed_to);
    lost_entries_added();
    reverts_.add(r->lost);
    r->waiting.insert(whoami_);
  }
  repops_[r->tid] = r;
  for (auto& s : ps_.get_acting_recovery_backfill()) {
    if (s == whoami_) continue;
    r->waiting.insert(s);
    peer_room_.sent(s, 0);
    osd_.send_to_osd(s.osd, make_give_up(*r, s));
  }
  if (r->lost.empty()) {
    if (r->waiting.empty()) {
      repops_.erase(r->tid);
      r->done.set();
    }
    return r;
  }
  t.register_on_commit(new LambdaContext([osd = &osd_, pgid = pgid_, me = whoami_, tid = r->tid](int) {
    if (PG* pg = osd->find_pg(pgid)) pg->repop_ack(tid, me, eversion_t());
  }));
  osd_.queue_transaction(*this, std::move(t));
  return r;
}

rt::Task<CommandAnswer> PG::mark_unfound_lost(std::string mode) {
  if (giving_up_) co_return CommandAnswer{-EAGAIN, "another mark_unfound_lost runs in this pg: try again"};
  auto alive = alive_;
  giving_up_ = true;
  auto a = co_await give_up_unfound(std::move(mode));
  if (*alive) giving_up_ = false;
  co_return a;
}

rt::Task<CommandAnswer> PG::give_up_unfound(std::string mode) {
  const CommandAnswer changed{-EAGAIN, "the pg changed meanwhile"};
  auto alive = alive_;
  const epoch_t interval = ps_.get_info().history.same_interval_since;
  auto live = [this, alive, interval] {
    return *alive && !deleted_ && ps_.get_info().history.same_interval_since == interval;
  };
  auto refuse = [&] {
    MarkState s;
    s.primary = !deleted_ && ps_.is_primary();
    s.active = s.primary && ps_.is_active();
    s.state = pg_state_string(ps_.get_state());
    if (s.active) {
      find_all_reverted();
      const auto unfound = unfound_objects();
      s.unfound = unfound.size();
      s.all_asked = all_asked(unfound);
      if (!s.all_asked) recover_if_found();  // asks those that are up
    }
    return refuse_mark(mode, s);
  };
  if (auto a = refuse()) co_return *a;
  // A build from before this command drops the message without a word. The OSD
  // would then lack these log entries, and take the next write's.
  auto ask = submit_lost({});
  for (int i = 0; i < 100 && !ask->waiting.empty() && ask->result == 0; ++i) {
    co_await osd_.reactor().sleep_for(std::chrono::milliseconds(50));
    if (!live()) co_return changed;
  }
  if (ask->result < 0) co_return changed;
  if (!ask->waiting.empty()) {
    std::string who;
    for (auto& s : ask->waiting) {
      who += (who.empty() ? "osd." : ", osd.") + std::to_string(s.osd);
      peer_room_.acked(s, 0);
    }
    repops_.erase(ask->tid);
    co_return CommandAnswer{-EOPNOTSUPP, "no answer from " + who +
                                             " in 5 s: a build that does not know mark_unfound_lost, or it hangs; not "
                                             "marking lost"};
  }
  if (auto a = refuse()) co_return *a;  // (they may have been found)

  auto commit = [&](const auto& batch) -> rt::Task<bool> {
    auto entries = lost_entries(mode == "revert", batch, ps_.get_info().last_update, get_osdmap_epoch(),
                                ceph_clock_now(), [&](const hobject_t& oid) {
                                  return newest_available(oid, whoami_, ps_.get_pg_log().get_missing(),
                                                          ps_.get_acting_recovery_backfill(), ps_.get_peer_missing());
                                });
    for (auto& e : entries)
      std::cerr << "pg " << pgid_ << ": " << e.soid << " at " << e.prior_version << " is given up: "
                << (e.is_lost_revert() ? "back to " + stringify(e.reverting_to) : std::string("deleted")) << std::endl;
    auto r = submit_lost(std::move(entries));
    co_await r->done.wait();
    co_return r->result == 0;
  };
  auto recover = [&](const auto& batch) {
    for (auto& [oid, need] : batch) find_reverted(oid);
    publish_stats_to_osd();
    if (ps_.is_recovery_unfound()) {
      const epoch_t e = get_osdmap_epoch();
      queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::DoRecovery()));
    }
  };
  const auto n = co_await give_up_all([this] { return unfound_objects(); },
                                      [this](const auto& batch) { return all_asked(batch); }, commit, live, recover);
  if (!n) co_return changed;
  const std::string text = "pg has " + std::to_string(*n) + " objects unfound and apparently lost marking";
  get_clog_info() << pgid_ << " " << text;
  co_return CommandAnswer{0, text};
}

void PG::handle_update_log_missing(ceph::ref_t<MOSDPGUpdateLogMissing> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  const int primary = m->get_source().num();
  if (ps_.is_primary() || ps_.get_primary().osd != primary) return;
  auto reply = [osd = &osd_, primary, m, me = whoami_](PG& pg, eversion_t lc) {
    osd->send_to_osd(primary, ceph::make_message<MOSDPGUpdateLogMissingReply>(
                                  spg_t(pg.pgid_.pgid, pg.ps_.get_primary().shard), me.shard, pg.get_osdmap_epoch(),
                                  m->min_epoch, m->rep_tid, lc));
  };
  const eversion_t lc = ps_.get_info().last_complete;
  if (m->entries.empty()) {
    if (m->rep_tid) return reply(*this, lc);
    // trim_without_write(). With little room it waits for a write, which asks for that.
    if (m->pg_trim_to > ps_.get_pg_log().get_tail() && m->pg_trim_to <= lc && osd_.logs_may_grow())
      trim_log(m->pg_trim_to, m->pg_committed_to);
    return;
  }
  // Sent again, as with a repop: its answer comes with its commit, or it is done.
  const eversion_t v = m->entries.back().version;
  if (v <= ps_.get_info().last_update) {
    if (!replica_inflight_.count(v)) reply(*this, lc);
    return;
  }
  ObjectStore::Transaction t;
  ps_.append_log_entries_update_missing(m->entries, t, m->pg_trim_to, m->pg_committed_to);
  lost_entries_added();
  replica_inflight_.insert(v);
  t.register_on_commit(new LambdaContext(
      [osd = &osd_, pgid = pgid_, v, lc, interval = ps_.get_info().history.same_interval_since, reply](int) {
        PG* pg = osd->find_pg(pgid);
        if (!pg) return;
        pg->replica_inflight_.erase(v);
        if (pg->ps_.get_info().history.same_interval_since != interval) return;
        pg->ps_.update_last_complete_ondisk(lc);
        reply(*pg, lc);
      }));
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_update_log_missing_reply(ceph::ref_t<MOSDPGUpdateLogMissingReply> m) {
  if (m->map_epoch < ps_.get_info().history.same_interval_since) return;
  repop_ack(m->rep_tid, m->get_from(), m->last_complete_ondisk);
}

// The source of a pull: answer with the object (and its clones).
void PG::handle_pull(ceph::ref_t<MOSDPGPull> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  auto alive = alive_;
  rt::spawn_fn([this, alive, m]() -> rt::Task<void> {
    for (auto& po : m->take_pulls()) {
      auto pushes = co_await build_pushes(po.soid, po.recovery_info.version, true);
      if (!*alive) co_return;
      auto r = answer(*m, whoami_, get_osdmap_epoch());
      r->pushes = std::move(pushes);
      r->compute_cost(osd_.cct());
      osd_.send_to_osd(m->from.osd, r);
    }
  });
}

void PG::send_push_reply(ceph::ref_t<MOSDPGPush> m) {
  osd_.send_to_osd(m->from.osd, answer(*m, whoami_, get_osdmap_epoch()));
}

// Whether peer has stored the object we pushed, by its reply.
bool PG::push_stored(const hobject_t& oid, pg_shard_t peer, const Message& reply) {
  const auto& r = static_cast<const MOSDPGPushReply&>(reply);
  if (!push_refused(r)) {
    refusals_.stored(oid, peer.osd);
    return true;
  }
  const Refusal why = why_refused(r);
  const bool for_now = why != Refusal::kTooLarge;
  refusals_.refused(oid, peer.osd, ceph::mono_clock::now(), for_now, why == Refusal::kNoRoom);
  // (Once: we come back to it. The peer tells the cluster log.)
  if (read_errors_.is_new(oid, peer.osd))
    std::cerr << "pg " << pgid_ << ": osd." << peer.osd << " cannot store " << oid
              << (why == Refusal::kNoRoom ? ": no room" : for_now ? " now" : "") << std::endl;
  return false;
}

void PG::handle_push(ceph::ref_t<MOSDPGPush> m) {
  if (deleted_ || m->pushes.empty() ||
      m->map_epoch < ps_.get_info().history.same_interval_since)
    return;
  if (ps_.is_primary()) {  // the answer to our pull
    deliver(m);
    return;
  }
  if (ps_.get_primary().osd != m->from.osd ||
      !push_is_current(m->min_epoch, ps_.get_info().history.same_interval_since))
    return;
  if (!carries_object(m->pushes)) {
    // (From an older primary.) It has nothing for us: keep what we have, and
    // do not say that we recovered the object.
    std::cerr << "pg " << pgid_ << ": osd." << m->from.osd << " sent no copy of "
              << m->pushes.back().soid << ": not recovered" << std::endl;
    return;
  }
  rt::spawn(store_push(std::move(m)));  // (with no wait, as a rule)
}

rt::Task<void> PG::store_push(ceph::ref_t<MOSDPGPush> m) {
  ObjectStore::Transaction t;
  const Stored s = co_await apply_pushes(m->pushes, t);
  if (s == Stored::kCancelled) co_return;
  if (s != Stored::kYes) {
    osd_.send_to_osd(m->from.osd,
                     refusal(*m, whoami_, get_osdmap_epoch(),
                             s == Stored::kNoRoom   ? Refusal::kNoRoom
                             : s == Stored::kNotNow ? Refusal::kNotNow
                                                    : Refusal::kTooLarge));
    co_return;
  }
  // (With no wait from here to the queue: our missing set and the object.)
  if (!ps_.get_info().last_backfill.is_max()) {
    const int64_t bytes = bytes_added(osd_.store(), m->pushes);
    ps_.update_stats([&](pg_history_t&, pg_stat_t& stats) { add_bytes(&stats, bytes); return false; });
  }
  const PushOp& head = m->pushes.back();
  if (ps_.get_pg_log().get_missing().is_missing(head.soid))
    ps_.recover_got(head.soid, head.version, false, t);
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  epoch_t interval = ps_.get_info().history.same_interval_since;
  t.register_on_commit(new LambdaContext([osd, pgid, interval, m](int) {
    PG* pg = osd->find_pg(pgid);
    if (!pg || pg->ps_.get_info().history.same_interval_since != interval) return;
    for (auto& p : m->pushes)  // stored now, not before: log the next error of ours again
      if (!is_absent(p)) pg->read_errors_.repaired(p.soid, pg->whoami_.osd);
    pg->send_push_reply(m);
  }));
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_push_reply(ceph::ref_t<MOSDPGPushReply> m) {
  deliver(m);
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
    osd->send_to_osd(m->from.osd, answer(*m, me, pg->get_osdmap_epoch()));
  }));
  osd_.queue_transaction(*this, std::move(t));
}

void PG::handle_recovery_delete_reply(ceph::ref_t<MOSDPGRecoveryDeleteReply> m) {
  deliver(m);
}

// (Scrub's, here for deliver().)
void PG::handle_rep_scrub_map(ceph::ref_t<MOSDRepScrubMap> m) { deliver(m); }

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

// Without the reservation there is no backfill: stop. (It begins again from the
// target's last_backfill.)
void PG::on_backfill_suspended() { cancel_recovery(); }

// Out of Recovering, and in again: there PeeringState sees that an OSD is full,
// says recovery_toofull, and tries again every osd_recovery_retry_interval.
void PG::stop_recovery_if_full() {
  if (!recovery_runs_ || deferring_recovery_ || osd_.cct()->_conf->osd_debug_skip_full_check_in_recovery ||
      !ps_.get_osdmap()->check_full(ps_.get_acting_recovery_backfill()))
    return;
  std::cerr << "pg " << pgid_ << ": recovery stops: an OSD of it is full" << std::endl;
  deferring_recovery_ = true;
  epoch_t e = get_osdmap_epoch();
  queue_event(std::make_shared<PGPeeringEvent>(e, e, DeferRecovery(0)));
}

// A backfill of primary_bytes is to come. (How many of them we have the primary
// knows from the start of the interval: that leaves out what a backfill brought
// that was stopped since. We know better.)
bool PG::try_reserve_recovery_space(int64_t primary_bytes, int64_t) {
  primary_bytes = std::max<int64_t>(0, primary_bytes);
  const uint64_t more = bytes_to_come(primary_bytes, ps_.get_info().stats);
  if (!osd_.cct()->_conf->osd_debug_skip_full_check_in_backfill_reservation && osd_.backfill_full(more)) {
    std::cerr << "pg " << pgid_ << ": no backfill here: too full" << std::endl;
    return false;
  }
  backfill_bytes_ = primary_bytes;
  return true;
}

uint64_t PG::backfill_to_come() const {
  return backfill_bytes_ ? bytes_to_come(*backfill_bytes_, ps_.get_info().stats) : 0;
}

void PG::backfill_too_full() {
  if (!backfill_bytes_) return;
  std::cerr << "pg " << pgid_ << ": backfill stops: too full" << std::endl;
  backfill_bytes_.reset();  // (once: the event is for a target that has its reservation)
  epoch_t e = get_osdmap_epoch();
  queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::BackfillTooFull()));
}

namespace {
// As a PG's statistics count what is pushed (without absent ones); all: with clones and whiteouts.
object_stat_sum_t counted(const std::vector<PushOp>& pushes, bool all) {
  object_stat_sum_t n;
  for (auto& p : pushes) {
    if (is_absent(p)) continue;
    const bool clone = p.soid.is_snap(), whiteout = !clone && p.attrset.count(kWhiteoutAttr);
    if ((clone || whiteout) && !all) continue;
    ++n.num_objects;
    n.num_object_clones += clone;
    n.num_whiteouts += whiteout;
  }
  return n;
}
}  // namespace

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
  using Item = BackfillItem;
  for (auto peer : targets) {
    // One that began in a degraded PG goes on to its end: the count of what is missing can be 0
    // before that. (The next target's may be for objects that are only misplaced.)
    backfill_degraded_.try_emplace(peer, ps_.is_degraded());
    auto may = [&] {
      return may_backfill(ps_.get_osdmap()->get_flags(), backfill_degraded_.at(peer) || ps_.is_degraded());
    };
    spg_t tpg(pgid_.pgid, peer.shard);
    BackfillReach& reach = backfill_reach_[peer];  // (use it only while live())
    // The target has everything up to last_backfill (inclusive).
    hobject_t done = ps_.get_peer_info(peer).last_backfill;
    hobject_t from = done.is_min() ? pg_begin : list_after(done);
    // (With no wait since we looked, under the objects' locks.)
    auto remove = [&](std::vector<std::pair<hobject_t, eversion_t>> gone) {
      removed += gone.size();
      auto rm = ceph::make_message<MOSDPGBackfillRemove>(tpg, get_osdmap_epoch());
      rm->ls.assign(gone.begin(), gone.end());
      osd->send_to_osd(peer.osd, rm);
    };
    auto next_batch = [&]() -> rt::Task<std::optional<BackfillBatch<Item>>> {
      if (!co_await gate_.pass(may, live)) co_return std::nullopt;
      // Ours from there: one batch, through the head of its last object.
      hobject_t next;
      auto raw = co_await store.list(from, pg_end, kBackfillBatch, &next);
      if (!live()) co_return std::nullopt;
      BackfillBatch<Item> batch;
      batch.last = next == pg_end;
      if (!batch.last) next = list_after(head_of(raw.back()));
      // Ours, by head: each head with its clones as they are when pushed
      // (under the head's lock). A write since we listed the batch may
      // have made a clone the listing does not have; it travels too, as
      // does any write to the object before that.
      std::vector<hobject_t> writing;
      for (auto& [tid, r] : repops_) writing.push_back(r->oid);
      for (auto& h : reach.listed(raw, done, batch.last, writing)) batch.items.push_back({h, {}});
      // Theirs in the same range: remove what we do not have.
      auto sm = ceph::make_message<MOSDPGScan>(MOSDPGScan::OP_SCAN_GET_DIGEST, whoami_,
                                               get_osdmap_epoch(), get_osdmap_epoch(), tpg, from,
                                               batch.last ? pg_end : next);
      auto scan = replies_.request({ReplyKind::kScan, peer.osd, from}, sm->query_epoch);
      osd->send_to_osd(peer.osd, sm);
      auto reply = co_await scan.reply();
      if (!live() || !reply) co_return std::nullopt;
      std::map<hobject_t, eversion_t> theirs;
      try {
        auto p = reply->get_data().cbegin();
        ceph::decode(theirs, p);
      } catch (const ceph::buffer::error&) {
        co_return std::nullopt;
      }
      std::map<hobject_t, Item*> by_head;
      for (auto& i : batch.items) by_head[i.head] = &i;
      std::map<hobject_t, Item> unlisted;
      for (auto& [o, v] : theirs) {
        if (is_pgmeta(o)) continue;
        const hobject_t h = head_of(o);
        auto i = by_head.find(h);
        Item& item = i != by_head.end() ? *i->second
                                        : unlisted.try_emplace(h, Item{h, {}}).first->second;
        item.theirs.emplace_back(o, v);
      }
      std::vector<Item> others;
      for (auto& [h, i] : unlisted) others.push_back(std::move(i));
      auto look = [&store](const std::vector<hobject_t>& v) -> rt::Task<std::vector<bool>> {
        std::vector<bool> have;
        co_await store.read_index([&] {
          have.clear();
          for (auto& o : v) have.push_back(store.lookup(o) != nullptr);
        });
        co_return have;
      };
      auto there = co_await remove_unlisted(
          std::move(others), [osd](const hobject_t& h) { return osd->lock_object(h); },
          [osd](const hobject_t& h) { osd->unlock_object(h); }, look, remove, live);
      if (!live()) co_return std::nullopt;
      for (auto& i : there) batch.items.push_back(std::move(i));
      if (!batch.last) {
        done = head_of(raw.back());
        from = next;
      }
      co_return batch;
    };
    // One object; false: the target does not have it now.
    auto push = [&](const Item& i) -> rt::Task<bool> {
      const hobject_t& h = i.head;
      auto pushes = co_await build_good_pushes(h, eversion_t(), false);
      if (!live()) co_return false;
      if (unreadable(pushes)) co_return false;  // leave theirs alone
      const bool is_new = reach.sent(h);
      if (is_absent(pushes.back())) {
        // Deleted since we listed it: theirs goes, clones too.
        auto gone = i.theirs;
        if (gone.empty() || gone.back().first != h) gone.emplace_back(h, eversion_t());
        remove(std::move(gone));
        co_return true;
      }
      std::vector<hobject_t> sent;
      for (auto& p : pushes)
        if (!is_absent(p)) sent.push_back(p.soid);
      if (auto gone = only_theirs(i.theirs, sent); !gone.empty()) remove(std::move(gone));
      const size_t count = pushes.size();
      const object_stat_sum_t has = counted(pushes, counts_clones(ps_.get_info().stats));
      uint64_t bytes = 0;
      for (auto& p : pushes) bytes += p.data.length();
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = whoami_;
      m->pgid = tpg;
      m->map_epoch = get_osdmap_epoch();
      m->min_epoch = ps_.get_last_peering_reset();
      m->pushes = std::move(pushes);
      m->compute_cost(osd->cct());
      auto req = replies_.request({ReplyKind::kPush, peer.osd, h}, m->min_epoch);
      osd->send_to_osd(peer.osd, m);
      auto reply = co_await req.reply();
      if (!live() || !reply) co_return false;
      if (!push_stored(h, peer, *reply)) {
        reach.refused(h);
        if (!is_new) {  // counted by its writes; it gets no more of them
          object_stat_sum_t less;
          less.sub(has);
          target_has(peer, less);
        }
        co_return false;
      }
      pushed += count;
      if (is_new) target_has(peer, has);
      ps_.update_stats([&](pg_history_t&, pg_stat_t& stats) {
        stats.stats.sum.num_objects_recovered += sent.size();
        stats.stats.sum.num_bytes_recovered += bytes;
        return false;
      });
      co_return true;
    };
    auto push_all = [&](std::vector<Item> items) -> rt::Task<std::vector<Item>> {
      std::vector<Item> failed;
      for (size_t i = 0; i < items.size();) {
        if (!co_await gate_.pass(may, live)) break;
        size_t n = std::min(kRecoveryParallel, items.size() - i);
        rt::WaitGroup wg;
        wg.add(n);
        for (size_t j = 0; j < n; ++j)
          rt::spawn_fn([&, osd, item = &items[i + j]]() -> rt::Task<void> {
            const hobject_t h = item->head;
            if (refusals_.wait(h, peer.osd, ceph::mono_clock::now())) {
              failed.push_back(std::move(*item));
              wg.done();
              co_return;
            }
            co_await osd->lock_object(h);
            if (live() && !co_await push(*item)) failed.push_back(std::move(*item));
            osd->unlock_object(h);
            wg.done();
          });
        co_await wg.wait();
        i += n;
        if (live()) publish_stats_to_osd();
      }
      co_return failed;
    };
    auto tried = ceph::mono_clock::now();
    auto due = [&] {
      if (ceph::mono_clock::now() - tried < kReadErrorRetry) return false;
      tried = ceph::mono_clock::now();
      return true;
    };
    auto pause = [&](size_t behind) -> rt::Task<void> {
      std::cerr << "pg " << pgid_ << ": backfill of osd." << peer.osd << " stalled, " << pushed
                << " objects pushed, " << behind
                << " not readable or not storable; looking again in " << kReadErrorRetry.count()
                << " s" << std::endl;
      co_await pause_recovery(PG_STATE_BACKFILL_TOOFULL);
    };
    auto progress = [&] {
      ps_.update_peer_last_backfill(peer, done);
      reach.ahead = {};
      auto pm = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_PROGRESS,
                                                   get_osdmap_epoch(), get_osdmap_epoch(), tpg);
      pm->last_backfill = done;
      pm->stats = stats_for(peer);
      osd->send_to_osd(peer.osd, pm);
    };
    if (!co_await backfill_in_batches<Item>(next_batch, push_all, progress, due, pause, live))
      co_return;
    ps_.update_peer_last_backfill(peer, hobject_t::get_max());
    reach.ahead = {};
    publish_stats_to_osd();
    auto fm = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_FINISH,
                                                 get_osdmap_epoch(), get_osdmap_epoch(), tpg);
    fm->last_backfill = hobject_t::get_max();
    fm->stats = ps_.get_info().stats;
    auto finish =
        replies_.request({ReplyKind::kBackfillAck, peer.osd, hobject_t::get_max()}, fm->query_epoch);
    osd->send_to_osd(peer.osd, fm);
    auto ack = co_await finish.reply();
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
    deliver(m);
    return;
  }
  if (backfill_bytes_ && osd_.backfill_full(0)) {  // as Ceph: before each batch
    backfill_too_full();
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
    auto r = answer(*m, whoami_, get_osdmap_epoch());
    ceph::encode(objs, r->get_data());
    osd_.send_to_osd(m->from.osd, r);
  });
}

void PG::handle_backfill(ceph::ref_t<MOSDPGBackfill> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  int from = m->get_source().num();
  if (m->op == MOSDPGBackfill::OP_BACKFILL_FINISH_ACK) {
    deliver(m);
    return;
  }
  if (ps_.get_primary().osd != from) return;
  ObjectStore::Transaction t;
  bool finish = m->op == MOSDPGBackfill::OP_BACKFILL_FINISH;
  ps_.update_backfill_progress(m->last_backfill, m->stats, !finish, t);
  if (finish) {
    Osd* osd = &osd_;
    spg_t pgid = pgid_;
    epoch_t interval = ps_.get_info().history.same_interval_since;
    t.register_on_commit(new LambdaContext([osd, pgid, interval, m, from](int) {
      PG* pg = osd->find_pg(pgid);
      if (!pg || pg->ps_.get_info().history.same_interval_since != interval) return;
      epoch_t e = pg->get_osdmap_epoch();
      osd->send_to_osd(from, answer(*m, pg->ps().get_primary(), e));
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
  uint64_t bytes = store::Txn::kRecordBase;
  int64_t gone = 0;
  for (auto& [o, v] : m->ls) {
    if (!owns(o)) continue;
    const ghobject_t g(o, ghobject_t::NO_GEN, pgid_.shard);
    // There is no limit to how many the target has where we have a few.
    if (bytes += store::Txn::op_bytes(g); bytes > kMaxClientRecord) {
      osd_.queue_transaction(*this, std::exchange(t, ObjectStore::Transaction()));
      bytes = store::Txn::kRecordBase + store::Txn::op_bytes(g);
    }
    if (const auto on = osd_.store().lookup(g)) gone += on->size;
    t.remove(c, g);
  }
  ps_.update_stats([&](pg_history_t&, pg_stat_t& stats) { add_bytes(&stats, -gone); return false; });
  osd_.queue_transaction(*this, std::move(t));
}

}  // namespace nvosd::osd
