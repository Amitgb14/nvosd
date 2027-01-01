#include "osd/pg.h"
#include "osd/write_limits.h"

#include "net/fanout.h"

#include <algorithm>
#include <cmath>
#include <iostream>

#include "common/dout.h"
#include "include/Context.h"
#include "messages/MOSDPGCreated.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGRemove.h"
#include "osd/full_state.h"
#include "osd/osd.h"
#include "osd/log_handler.h"
#include "osd/pg_num_notice.h"
#include "osd/prior_version.h"
#include "osd/strays.h"
#include "store/ceph_txn.h"
#include "store/store.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix gen_prefix(*_dout)

namespace nvosd::osd {

namespace {

constexpr uint64_t kFewAtOnce = 200;  // entries that a write trims with little room, or to hold less
uint64_t names_of(const hobject_t& o) { return o.oid.name.size() + o.nspace.size() + o.get_key().size(); }

// Replicated pools: readable when we have the object, recoverable when
// anyone has it (Ceph's ReplicatedBackend predicates).
struct ReadablePred : IsPGReadablePredicate {
  pg_shard_t whoami;
  explicit ReadablePred(pg_shard_t w) : whoami(w) {}
  bool operator()(const std::set<pg_shard_t>& have) const override { return have.count(whoami); }
};
struct RecoverablePred : IsPGRecoverablePredicate {
  bool operator()(const std::set<pg_shard_t>& have) const override { return !have.empty(); }
};

// PGLog keeps the log and missing set protected; loading them from our
// store needs write access (Ceph's own loaders are PGLog members).
struct PGLogAccess : PGLog {
  static IndexedLog& log_of(PGLog& p) { return p.*(&PGLogAccess::log); }
  static pg_missing_tracker_t& missing_of(PGLog& p) { return p.*(&PGLogAccess::missing); }
};

}  // namespace

bool g_lat_enabled = getenv("NVOSD_LAT") != nullptr;
thread_local WriteLat g_write_lat;
thread_local ReadLat g_read_lat;
thread_local std::vector<SlowWrite> g_slowest;

void LatHist::add(double us) {
  int b = us <= 1 ? 0 : std::min<int>(kBuckets - 1, int(std::log2(us) * 4));
  ++n[b];
  ++count;
  sum_us += us;
}

double LatHist::pct(double q) const {
  uint64_t want = uint64_t(q * count), seen = 0;
  for (int b = 0; b < kBuckets; ++b) {
    seen += n[b];
    if (seen > want) return std::exp2((b + 1) / 4.0);  // bucket's upper bound
  }
  return 0;
}

PG::PG(Osd& osd, spg_t pgid, OSDMapRef map)
    : osd_(osd),
      pgid_(pgid),
      whoami_(osd.whoami(), pgid.shard),
      pgmeta_oid_(pgid.make_pgmeta_oid()),
      ps_(osd.cct(), whoami_, pgid,
          PGPool(map, pgid.pool(), *map->get_pg_pool(pgid.pool()),
                 map->get_pool_name(pgid.pool())),
          map, PG_FEATURE_CLASSIC_ALL, this, this) {
  ps_.set_backend_predicates(new ReadablePred(whoami_), new RecoverablePred());
}

PG::~PG() {
  *alive_ = false;
  cancel_recovery();
  for (auto& [oid, ev] : recovering_) ev->set_if_on_reactor();
  if (scrub_range_done_) scrub_range_done_->set_if_on_reactor();  // (the held ops go with their list)
}

std::ostream& PG::gen_prefix(std::ostream& out) const {
  return out << "nvosd osd." << whoami_.osd << " pg " << pgid_ << " ";
}
CephContext* PG::get_cct() const { return osd_.cct(); }
unsigned PG::get_subsys() const { return ceph_subsys_osd; }

// ------------------------------------------------------------ lifecycle

void PG::init_new(const PGCreateInfo& ci, PeeringCtx& ctx) {
  auto map = ps_.get_osdmap();
  std::vector<int> up, acting;
  int up_primary, acting_primary;
  map->pg_to_up_acting_osds(pgid_.pgid, &up, &up_primary, &acting, &acting_primary);
  int role = OSDMap::calc_pg_role(whoami_, acting);
  const pg_pool_t* pool = map->get_pg_pool(pgid_.pool());
  ctx.transaction.create_collection(coll_t(pgid_), pgid_.get_split_bits(pool->get_pg_num()));
  init_pg_ondisk(ctx.transaction, pgid_, pool);
  ps_.init(role, up, up_primary, acting, acting_primary, ci.history, ci.past_intervals,
           ctx.transaction);
}

int PG::load(std::string* err) {
  store::Store& store = osd_.store();
  const store::OnodeRef on = store.lookup(pgmeta_oid_.hobj);
  if (!on) {
    *err = "no pgmeta object";
    return -ENOENT;
  }
  pg_info_t info;
  PastIntervals past_intervals;
  try {
    ceph::bufferlist v, i, b, f;
    if (!store.omap_get(*on, infover_key, &v) || !store.omap_get(*on, info_key, &i) ||
        !store.omap_get(*on, biginfo_key, &b)) {
      *err = "incomplete PG info";
      return -EINVAL;
    }
    __u8 struct_v;
    auto p = v.cbegin();
    decode(struct_v, p);
    if (struct_v < pg_compat_struct_v) {
      *err = "PG info too old (v" + std::to_string(struct_v) + ")";
      return -EINVAL;
    }
    p = i.cbegin();
    decode(info, p);
    p = b.cbegin();
    decode(past_intervals, p);
    decode(info.purged_snaps, p);
    if (store.omap_get(*on, fastinfo_key, &f) && f.length()) {
      pg_fast_info_t fast;
      p = f.cbegin();
      decode(fast, p);
      fast.try_apply_to(&info);
    }
  } catch (const ceph::buffer::error& e) {
    *err = std::string("corrupt PG info: ") + e.what();
    return -EINVAL;
  }

  // The log, as PGLog::read_log_and_missing reads it from omap.
  int r = ps_.init_from_disk_state(
      std::move(info), std::move(past_intervals), [&](PGLog& pglog) -> int {
        const pg_info_t& inf = ps_.get_info();
        eversion_t can_rollback_to = inf.last_update;
        eversion_t rollback_info_trimmed_to;
        std::list<pg_log_entry_t> entries;
        std::list<pg_log_dup_t> dups;
        auto& missing = PGLogAccess::missing_of(pglog);
        missing.may_include_deletes = false;
        try {
          bool legacy = false;
          store.omap_scan(*on, "", false, [&](std::string_view key, std::string_view v) {
            if (key[0] == '_') return true;
            ceph::bufferlist val;
            val.append(v);
            auto bp = val.cbegin();
            if (key == "divergent_priors") {
              legacy = true;
              return false;
            } else if (key == "can_rollback_to") {
              decode(can_rollback_to, bp);
            } else if (key == "rollback_info_trimmed_to") {
              decode(rollback_info_trimmed_to, bp);
            } else if (key == "may_include_deletes_in_missing") {
              missing.may_include_deletes = true;
            } else if (key.starts_with("missing")) {
              hobject_t oid;
              pg_missing_item item;
              decode(oid, bp);
              decode(item, bp);
              missing.add(oid, std::move(item));
            } else if (key.starts_with("dup_")) {
              pg_log_dup_t dup;
              decode(dup, bp);
              dups.push_back(dup);
            } else {
              pg_log_entry_t e;
              e.decode_with_checksum(bp);
              entries.push_back(e);
            }
            return true;
          });
          if (legacy) {
            *err = "legacy divergent_priors in PG log";
            return -EINVAL;
          }
        } catch (const ceph::buffer::error& e) {
          *err = std::string("corrupt PG log: ") + e.what();
          return -EINVAL;
        }
        if (inf.pgid.is_no_shard()) rollback_info_trimmed_to = inf.last_update;
        if (size_t n = correct_creations(entries, inf.log_tail))
          std::cout << "pg " + stringify(pgid_) + ": corrected the prior version in " +
                           std::to_string(n) + " log entries of an older build\n"
                    << std::flush;
        PGLogAccess::log_of(pglog) =
            PGLog::IndexedLog(inf.last_update, inf.log_tail, can_rollback_to,
                              rollback_info_trimmed_to, std::move(entries), std::move(dups));
        missing.flush();
        return 0;
      });
  if (r < 0) return r;

  auto map = ps_.get_osdmap();
  std::vector<int> up, acting;
  int up_primary, acting_primary;
  map->pg_to_up_acting_osds(pgid_.pgid, &up, &up_primary, &acting, &acting_primary);
  ps_.init_primary_up_acting(up, acting, up_primary, acting_primary);
  ps_.set_role(OSDMap::calc_pg_role(whoami_, acting));
  return 0;
}

void PG::handle_initialize(PeeringCtx& ctx) {
  ps_.handle_event(PeeringState::Initialize{}, &ctx);
}

void PG::advance_map(OSDMapRef next, PeeringCtx& ctx) {
  if (deleted_) return;  // or it would write its info again, after its end
  stray_orders_.on_map([&](int osd) { return next->is_up(osd); });
  std::vector<int> up, acting;
  int up_primary, acting_primary;
  next->pg_to_up_acting_osds(pgid_.pgid, &up, &up_primary, &acting, &acting_primary);
  // (PeeringState asks only the last of the maps we go through.)
  new_blocklist_ |= may_list_more(*next, ps_.get_osdmap_epoch());
  ps_.advance_map(next, ps_.get_osdmap(), up, up_primary, acting, acting_primary, ctx);
  // Snapshots the monitor has pruned from the removed-snaps queue: stop
  // reporting them as purged (the monitor takes a still-reported, already
  // pruned snap as stale stats and stops pruning that pool). As Ceph's
  // PG::on_new_interval / advance of new_purged_snaps.
  const auto& np = next->get_new_purged_snaps();
  if (auto j = np.find(pgid_.pool()); j != np.end()) {
    ++snaps_pruned_;
    purged_snaps_.reset();
    interval_set<snapid_t> rm;
    for (auto k = j->second.begin(); k != j->second.end(); ++k) rm.insert(k.get_start(), k.get_len());
    interval_set<snapid_t> have;
    have.intersection_of(ps_.get_info().purged_snaps, rm);
    if (!have.empty()) ps_.adjust_purged_snaps([&](interval_set<snapid_t>& ps) { ps.subtract(have); });
  }
}

void PG::activate_map(PeeringCtx& ctx) {
  if (deleted_) return;
  ps_.activate_map(ctx);
  if (std::exchange(new_blocklist_, false)) check_blocklisted_watchers();
  stop_recovery_if_full();
}

void PG::check_blocklisted_watchers() { osd_.drop_blocklisted_watchers(*this); }

void PG::do_peering_event(PGPeeringEventRef evt, PeeringCtx& ctx) {
  if (deleted_) return;
  if (ps_.pg_has_reset_since(evt->get_epoch_requested()) ||
      ps_.pg_has_reset_since(evt->get_epoch_sent())) {
    ldout(osd_.cct(), 10) << "ignoring " << evt->get_desc() << ": pg has reset" << dendl;
    return;
  }
  // A second order to remove the copy: PeeringState aborts on it.
  if (dynamic_cast<const PeeringState::DeleteStart*>(evt->evt.get()) &&
      std::string_view(ps_.get_current_state()).starts_with("Started/ToDelete"))
    return;
  ldout(osd_.cct(), 10) << "handling " << evt->get_desc() << dendl;
  link_before_merge(*evt);
  ps_.handle_event(evt, &ctx);
  recover_if_found();
  if (const auto* n = dynamic_cast<const MNotifyRec*>(evt->evt.get());
      n && !n->notify.info.dne() && ps_.get_osdmap()->is_up(n->from.osd) && stray_orders_.owed(ps_, n->from)) {
    // (One that starts speaks before it is up: nothing would reach it yet.)
    std::vector<spg_t> copy{spg_t(pgid_.pgid, n->from.shard)};
    send_cluster_message(n->from.osd, ceph::make_message<MOSDPGRemove>(get_osdmap_epoch(), copy), 0, false);
  }
  ps_.write_if_dirty(ctx.transaction);
}

// evt may have PeeringState rewind a log: ours, or as the primary the one that a
// peer sent (but not when we fetch the log that is to be ours).
void PG::link_before_merge(const PGPeeringEvent& evt) {
  auto& mine = PGLogAccess::log_of(const_cast<PGLog&>(ps_.get_pg_log()));
  size_t n = 0;
  if (auto* l = dynamic_cast<const MLogRec*>(&evt.get_event())) {
    auto& theirs = l->msg->log;
    if (ps_.is_primary() && !std::string_view(ps_.get_current_state()).ends_with("/GetLog"))
      n = link_divergent(theirs.log, last_common(theirs, mine));
    else
      n = link_divergent(mine.log, last_common(mine, theirs));
  } else if (auto* i = dynamic_cast<const MInfoRec*>(&evt.get_event())) {
    if (!ps_.is_primary()) n = link_divergent(mine.log, i->info.last_update);
  }
  if (n)
    std::cout << "pg " + stringify(pgid_) + ": corrected the prior version in " + std::to_string(n) +
                     " divergent log entries\n"
              << std::flush;
}

void PG::report_damaged(const hobject_t& oid) {
  if (!read_errors_.is_new(oid, whoami_.osd)) return;
  std::cerr << "pg " << pgid_ << ": no write to " << oid << ": its attribute " << kMtimeAttr
            << " is damaged" << std::endl;
  get_clog_error() << pgid_ << " osd." << whoami_.osd << " refuses writes to " << oid
                   << ": its attribute " << kMtimeAttr << " is damaged; a repair takes another copy";
}

void PG::dispatch(PeeringCtx& ctx) {
  // Peering waits for the monitors to record our up_thru (WaitUpThru).
  if (ps_.get_need_up_thru()) osd_.send_alive(ps_.get_info().history.same_interval_since);
  for (auto& [osd, msgs] : ctx.message_map)
    for (auto& m : msgs) osd_.send_to_osd(osd, m);
  ctx.message_map.clear();
  if (!ctx.transaction.empty()) osd_.queue_transaction(*this, std::move(ctx.transaction), {}, nullptr, true);
  ctx.reset_transaction();
}

void PG::commit_finished() {
  if (--inflight_ == 0 && flush_waiting_) {
    flush_waiting_ = false;
    epoch_t e = get_osdmap_epoch();
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::IntervalFlush()));
  }
}

void PG::queue_event(PGPeeringEventRef evt, float delay) {
  osd_.queue_pg_event(pgid_, std::move(evt), delay);
}

// ------------------------------------------------------------- listener

void PG::prepare_write(pg_info_t& info, pg_info_t& last_written_info,
                       PastIntervals& past_intervals, PGLog& pglog, bool dirty_info,
                       bool dirty_big_info, bool need_write_epoch,
                       ObjectStore::Transaction& t) {
  std::map<std::string, ceph::bufferlist> km;
  std::string key_to_remove;
  auto i0 = std::chrono::steady_clock::now();
  // While a waiting log is gone from the disk (LogWait) and the copy goes, the info says that
  // there is none, however often it is written: after a crash the PG would be taken for one
  // that knows what it misses. If a new interval ends the removal, all of the log in memory
  // is written again once the PG is on this OSD: else nobody needs it, and it could wait for
  // room, and stop the OSD, for nothing. (Not once the PG's object is removed: that would make it again.)
  std::optional<pg_info_t> no_log;
  if (log_dropped_ && !deleted_ && !ps_.is_deleting() && (ps_.is_up(whoami_) || ps_.is_acting(whoami_))) {
    log_dropped_ = false;
    pglog.mark_log_for_rewrite();
    last_written_info = pg_info_t();  // the info goes with it, all of it
    dirty_info = true;
  } else if (log_dropped_) {
    no_log = info;
    no_log->log_tail = no_log->last_update;
  }
  if (dirty_big_info || dirty_info) {
    int r = prepare_info_keymap(osd_.cct(), &km, &key_to_remove, get_osdmap_epoch(), no_log ? *no_log : info,
                                last_written_info, past_intervals, dirty_big_info,
                                need_write_epoch, true, nullptr, this);
    ceph_assert(r == 0);
  }
  auto w0 = std::chrono::steady_clock::now();
  pglog.write_log_and_missing(t, &km, coll_t(pgid_), pgmeta_oid_,
                              ps_.get_pgpool().info.require_rollback());
  auto w1 = std::chrono::steady_clock::now();
  if (!km.empty()) t.omap_setkeys(coll_t(pgid_), pgmeta_oid_, km);
  auto w2 = std::chrono::steady_clock::now();
  if (g_lat_enabled && w2 - i0 > std::chrono::microseconds(150))
    std::cerr << "slow prepare_write: info " << std::chrono::duration_cast<std::chrono::microseconds>(w0 - i0).count()
              << " us, write_log_and_missing "
              << std::chrono::duration_cast<std::chrono::microseconds>(w1 - w0).count()
              << " us, setkeys " << std::chrono::duration_cast<std::chrono::microseconds>(w2 - w1).count()
              << " us, keys " << km.size() << " dirty_info " << dirty_info << " big " << dirty_big_info
              << std::endl;
  if (!key_to_remove.empty()) t.omap_rmkey(coll_t(pgid_), pgmeta_oid_, key_to_remove);
}

void PG::send_cluster_message(int osd, MessageRef m, epoch_t, bool) {
  if (m->get_type() == MSG_OSD_PG_REMOVE) stray_orders_.told(osd);
  osd_.send_to_osd(osd, std::move(m));
}

void PG::send_pg_created(pg_t pgid) { osd_.send_to_mon(new MOSDPGCreated(pgid)); }

ceph::signedspan PG::get_mnow() const { return osd_.hb().mnow(); }

HeartbeatStampsRef PG::get_hb_stamps(int peer) { return osd_.hb().get(peer); }

// One pending timer each: a newer schedule replaces the older (crimson
// cancels its timer the same way).
void PG::schedule_renew_lease(epoch_t plr, ceph::timespan delay) {
  uint64_t g = ++renew_gen_;
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  osd_.after(std::chrono::duration<float>(delay).count(), [osd, pgid, g, plr] {
    PG* pg = osd->find_pg(pgid);
    if (pg && pg->renew_gen_ == g)
      osd->queue_pg_event(pgid, std::make_shared<PGPeeringEvent>(plr, plr, RenewLease()));
  });
}

void PG::queue_check_readable(epoch_t lpr, ceph::timespan delay) {
  uint64_t g = ++readable_gen_;
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  osd_.after(std::chrono::duration<float>(delay).count(), [osd, pgid, g, lpr] {
    PG* pg = osd->find_pg(pgid);
    if (pg && pg->readable_gen_ == g)
      osd->queue_pg_event(pgid,
                          std::make_shared<PGPeeringEvent>(lpr, lpr, PeeringState::CheckReadable()));
  });
}

void PG::recheck_readable() {
  bool changed = false;
  auto mnow = get_mnow();
  if (ps_.state_test(PG_STATE_WAIT)) {
    auto prior = ps_.get_prior_readable_until_ub();
    if (mnow < prior) {
      queue_check_readable(ps_.get_last_peering_reset(), prior - mnow);
    } else {
      ps_.state_clear(PG_STATE_WAIT);
      ps_.clear_prior_readable_until_ub();
      changed = true;
    }
  }
  if (ps_.state_test(PG_STATE_LAGGY)) {
    auto ru = ps_.get_readable_until();
    if (ru != ru.zero() && mnow < ru) {
      ps_.state_clear(PG_STATE_LAGGY);
      changed = true;
    }
  }
  if (changed) {
    publish_stats_to_osd();
    if (!ps_.state_test(PG_STATE_WAIT) && !ps_.state_test(PG_STATE_LAGGY))
      osd_.pg_readable(pgid_);
  }
}

unsigned PG::get_target_pg_log_entries() const {
  auto* cct = osd_.cct();
  unsigned num_pgs = osd_.num_pgs();
  uint64_t target = cct->_conf.get_val<uint64_t>("osd_target_pg_log_entries_per_osd");
  uint64_t min_e = cct->_conf.get_val<uint64_t>("osd_min_pg_log_entries");
  uint64_t max_e = cct->_conf.get_val<uint64_t>("osd_max_pg_log_entries");
  if (num_pgs > 0 && target > 0) return std::clamp<uint64_t>(target / num_pgs, min_e, max_e);
  return min_e;
}

bool PG::try_flush_or_schedule_async() {
  if (inflight_ == 0) return true;
  flush_waiting_ = true;  // IntervalFlush when the last commit completes
  return false;
}

void PG::schedule_event_after(PGPeeringEventRef event, float delay) {
  queue_event(std::move(event), delay);
}

// No reservation scheduler yet: grant at once.
void PG::request_local_background_io_reservation(unsigned, PGPeeringEventURef on_grant,
                                                 PGPeeringEventURef) {
  queue_event(PGPeeringEventRef(std::move(on_grant)));
}
void PG::request_remote_recovery_reservation(unsigned, PGPeeringEventURef on_grant,
                                             PGPeeringEventURef) {
  queue_event(PGPeeringEventRef(std::move(on_grant)));
}

void PG::schedule_event_on_commit(ObjectStore::Transaction& t, PGPeeringEventRef on_commit) {
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  t.register_on_commit(new LambdaContext(
      [osd, pgid, on_commit](int) { osd->queue_pg_event(pgid, on_commit); }));
}

void PG::update_heartbeat_peers(std::set<int> peers) {
  osd_.set_hb_peers((uint64_t(pgid_.pool()) << 32) | pgid_.ps(), std::move(peers));
}

void PG::queue_want_pg_temp(const std::vector<int>& wanted) {
  osd_.want_pg_temp(pgid_.pgid, wanted);
}
void PG::clear_want_pg_temp() { osd_.clear_want_pg_temp(pgid_.pgid); }

void PG::publish_stats_to_osd() {
  if (!ps_.is_primary()) return;
  const bool degraded = ps_.is_degraded();
  if (auto s = ps_.prepare_stats_for_publish(pg_stats_, object_stat_collection_t()))
    pg_stats_ = std::move(s);
  // This is where it becomes degraded, with no new map: norebalance holds it no more.
  if (ps_.is_degraded() != degraded) gate_.look_again();
}

void PG::on_change(ObjectStore::Transaction&) {
  // Writes in flight are dropped; clients resend them after the interval
  // change, and peering settles which shards have them.
  cancel_repops();
  cancel_recovery();
  backfill_degraded_.clear();  // (not when it is only suspended)
  written_bytes_.clear();
  late_asked_.clear();
  reverts_.clear();
  forget_purged();
  late_.clear();
  if (!ps_.is_primary()) {
    resent_.clear();
    held_.end();
    give_back(0);
    scrub_moved_ = true;
    if (!ps_.get_osdmap()->have_pg_pool(pgid_.pool())) forget_scrub_request();  // (nothing to ask again)
    else if (scrub_asked_) drop_scrub_request(scrub_repair_asked_, "another OSD became its primary");
  }
  osd_.pg_interval_change(pgid_);
}

void PG::on_activate_complete() {
  epoch_t e = get_osdmap_epoch();
  if (osd_.resent_wait() > rt::Clock::duration(0)) {
    const auto& log = ps_.get_pg_log().get_log().log;
    resent_.begin(log, ps_.get_info().history.same_interval_since, rt::Clock::now(), osd_.resent_wait());
    entry_size_.clear();
    for (auto& e : log) entry_size_.add(names_of(e.soid));
    held_.begin(log.size(), get_target_pg_log_entries());
    work_out_limit(false);
    count_held();
    said_let_go_ = false;
  }
  if (ps_.needs_recovery()) {
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::DoRecovery()));
  } else if (ps_.needs_backfill()) {
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::RequestBackfill()));
  } else {
    queue_event(std::make_shared<PGPeeringEvent>(e, e, PeeringState::AllReplicasRecovered()));
  }
  publish_stats_to_osd();
  find_all_reverted();
  say_late();
  osd_.pg_readable(pgid_);
}

// For the commit of the transaction in which the PG became clean.
Context* PG::on_clean() {
  auto purge = purge_strays_once_clean(ps_, [osd = &osd_, pgid = pgid_]() -> PeeringState* {
    PG* pg = osd->find_pg(pgid);
    return pg && !pg->deleted_ ? &pg->ps_ : nullptr;
  });
  return new LambdaContext([purge = std::move(purge), osd = &osd_, pgid = pgid_](int r) {
    // With this option purge_strays() tells nobody, and no order may follow later.
    const bool stay = osd->cct()->_conf.get_val<bool>("osd_debug_no_purge_strays");
    if (purge(r) && !stay) osd->find_pg(pgid)->stray_orders_.purged();
  });
}

void PG::on_removal(ObjectStore::Transaction& t) {
  std::cerr << "pg " + stringify(pgid_) + ": removing our copy\n";
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  epoch_t e = get_osdmap_epoch();
  t.register_on_commit(new LambdaContext([osd, pgid, e](int) {
    osd->queue_pg_event(pgid, std::make_shared<PGPeeringEvent>(e, e, PeeringState::DeleteSome()));
  }));
}

std::pair<ghobject_t, bool> PG::do_delete_work(ObjectStore::Transaction& t, ghobject_t next) {
  const auto& pool = ps_.get_pgpool().info;
  hobject_t start = next.hobj.is_min() ? pgid_.pgid.get_hobj_start() : next.hobj;
  hobject_t end = pg_objects_end(pgid_.pgid, pool.get_pg_num());
  if (const int bits = osd_.store().collection_bits(coll_t(pgid_)); is_unsplit(pgid_.pgid, bits, pool.get_pg_num())) {
    // It has its children's objects, too (#15). While there is the pool, they are nowhere else:
    // who has the PG now got only those that are the PG's by the new pg_num.
    if (osd_.has_pool(pgid_.pool())) {
      if (!std::exchange(said_kept_, true))
        std::cerr << "pg " + stringify(pgid_) + ": our copy stays: pg_num grew, and it has objects that no other OSD has\n";
      const epoch_t e = get_osdmap_epoch();
      osd_.queue_pg_event(pgid_, std::make_shared<PGPeeringEvent>(e, e, PeeringState::DeleteSome()),
                          std::chrono::duration<float>(osd_.removal_pause()).count());
      return {ghobject_t(), true};
    }
    end = pg_objects_end(pgid_.pgid, 1u << bits);
  }
  const uint32_t batch = std::clamp<uint32_t>(osd_.cct()->_conf->osd_target_transaction_size, 1, kMaxRemovals);
  hobject_t after;
  auto objs = osd_.store().list_range(start, end, batch + 1, &after);
  // A pool's last PG ends at the global maximum: stop at the pool's end.
  std::erase_if(objs, [&](const hobject_t& o) { return o.pool != int64_t(pgid_.pool()); });
  coll_t cid(pgid_);
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  epoch_t e = get_osdmap_epoch();
  bool only_meta = objs.size() <= 1 && (objs.empty() || objs[0] == pgmeta_oid_.hobj);
  if (only_meta && placing_) {
    // The collection must be empty: until the pieces of a push are removed.
    osd->queue_pg_event(
        pgid, std::make_shared<PGPeeringEvent>(e, e, PeeringState::DeleteSome()), 0.1);
    return {ghobject_t(), true};
  }
  if (only_meta) {
    t.remove(cid, pgmeta_oid_);
    t.remove_collection(cid);
    ps_.set_delete_complete();
    deleted_ = true;
    t.register_on_commit(new LambdaContext([osd, pgid](int) { osd->remove_pg(pgid); }));
    return {ghobject_t(end), false};
  }
  std::erase(objs, pgmeta_oid_.hobj);
  objs.resize(osd_.store().removals_that_fit(objs.size()));
  for (auto& o : objs) t.remove(cid, ghobject_t(o));
  t.register_on_commit(new LambdaContext([osd, pgid, e](int) {
    osd->queue_pg_event(pgid, std::make_shared<PGPeeringEvent>(e, e, PeeringState::DeleteSome()));
  }));
  // Restart from the beginning: what we removed is gone by then.
  return {ghobject_t(), true};
}

epoch_t PG::cluster_osdmap_trim_lower_bound() { return osd_.trim_lower_bound(); }


PGLog::LogEntryHandlerRef PG::get_log_handler(ObjectStore::Transaction& t) {
  return std::make_unique<LogHandler>([this, &t](const hobject_t& o) { remove_with_clones(o, t); });
}

void PG::rebuild_missing_set_with_deletes(PGLog&) {
  ceph_abort_msg("rebuild_missing_set_with_deletes: not supported (pre-Luminous PG logs)");
}

PerfCounters& PG::get_peering_perf() { return osd_.perf_rs(); }
PerfCounters& PG::get_perf_logger() { return osd_.perf_osd(); }

void PG::log_state_enter(const char* state) {
  ldout(osd_.cct(), 5) << "enter " << state << dendl;
  // The logs are merged, and the others' infos still as they sent them: activation
  // replaces those of the ones that get a backfill.
  if (std::string_view(state).ends_with("/GetMissing")) {
    late_ = late_osds(ps_.get_peer_info(), ps_.get_info().log_tail, ps_.get_info().last_update);
    std::erase_if(late_, [&](auto& l) { return !ps_.get_acting_recovery_backfill().count(l.first); });
  }
}

OstreamTemp PG::get_clog_info() { return OstreamTemp(CLOG_INFO, &osd_.clog_sink()); }
OstreamTemp PG::get_clog_error() { return OstreamTemp(CLOG_ERROR, &osd_.clog_sink()); }
OstreamTemp PG::get_clog_debug() { return OstreamTemp(CLOG_DEBUG, &osd_.clog_sink()); }

// ------------------------------------------------------------ replication
//
// As Ceph's ReplicatedBackend: the primary ships the object transaction and
// the PG log entry to every acting (and recovery/backfill) shard, replicas
// first, then commits its own copy; the client gets its reply when every
// shard has the write on disk. Each shard writes its own PG log (in the
// same store transaction as the data).

ceph::ref_t<MOSDRepOp> PG::make_repop(const Repop& r, pg_shard_t to) {
  auto wr = ceph::make_message<MOSDRepOp>(r.reqid, whoami_, spg_t(pgid_.pgid, to.shard), r.oid,
                                          CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, r.epoch,
                                          r.lpr, r.tid, r.v);
  if (r.fo) wr->acks_wanted |= net::kRepAckClient;
  if (!should_send_op(to, r.oid)) {
    // Backfill has not reached the object there: the log entry only.
    ceph::bufferlist p, d;
    ObjectStore::Transaction().encode(p, d, ps_.get_min_peer_features());
    if (d.length()) {
      wr->set_txn_payload(p);
      wr->set_data(d);
    } else {
      wr->set_data(p);
    }
  } else if (r.txn_d.length()) {
    wr->set_txn_payload(r.txn_p);
    wr->set_data(r.txn_d);
  } else {
    wr->set_data(r.txn_p);
  }
  wr->logbl = r.logbl;
  wr->pg_stats = stats_for(to);
  wr->pg_trim_to = r.trim_to;
  wr->pg_committed_to = r.committed_to;
  wr->set_priority(CEPH_MSG_PRIO_HIGH);
  return wr;
}

rt::Task<int> PG::submit_write(const hobject_t& oid, const osd_reqid_t& reqid, utime_t mtime,
                               ObjectStore::Transaction t, const WriteInfo& w, eversion_t* v,
                               version_t* uv, const store::Need& need, FanOut* fo,
                               std::shared_ptr<LiveOp> op) {
  if (deleted_ || !ps_.is_primary() || !ps_.is_active()) co_return kCancelled;
  const pg_info_t& info = ps_.get_info();
  coll_t coll(pgid_);
  ghobject_t goid(oid, ghobject_t::NO_GEN, pgid_.shard);

  auto r = std::make_shared<Repop>();
  r->tid = ++last_tid_;
  r->oid = oid;
  r->reqid = reqid;
  if (op && op->tracked()) r->op = op;
  r->fo = fo;
  r->size = need.size();
  r->v = eversion_t(get_osdmap_epoch(), info.last_update.version + 1);
  r->lc = info.last_complete;
  r->epoch = get_osdmap_epoch();
  r->lpr = ps_.get_last_peering_reset();
  *v = r->v;
  *uv = std::max<version_t>(info.last_user_version, w.old_user_version) + 1;

  bool modify = w.exists || w.stored;
  if (modify) set_version(t, coll, goid, mtime, r->v, *uv);

  std::vector<pg_log_entry_t> log;
  log.push_back(log_entry(ps_.get_pg_log().get_log(), oid, modify, r->v, w.old_version, *uv, reqid, mtime));

  using SC = std::chrono::steady_clock;
  SC::time_point tp[8];
  int ntp = 0;
  auto mark = [&] { if (g_lat_enabled) tp[ntp++] = SC::now(); };
  mark();
  if (info.last_update == eversion_t())  // the PG's first write: there is nothing that was not counted
    ps_.update_stats([](pg_history_t&, pg_stat_t& s) { set_counts_clones(&s); return false; });
  const object_stat_sum_t change = never_counted(w.stats(counts_clones(info.stats)), info.stats.stats.sum);
  ps_.apply_op_stats(oid, change);
  for (auto& s : ps_.get_backfill_targets())
    if (oid > ps_.get_peer_info(s).last_backfill && should_send_op(s, oid)) target_has(s, change);
  if (scrub_counts_) scrub_counts_->written(oid, w.stats());  // (it counts them all)
  mark();

  r->trim_to = calc_trim_to();
  r->committed_to = ps_.get_pg_committed_to();
  if (resent_.holds()) entry_size_.add(names_of(oid));
  ps_.pre_submit_op(oid, log, r->v);
  mark();

  // Replicas first: their copies travel while we commit ours. (send_to_osd()
  // writes to the socket: Msgr2Conn::write_at_once().)
  t.encode(r->txn_p, r->txn_d, ps_.get_min_peer_features());
  ceph::encode(log, r->logbl);
  mark();
  // One message for every replica with the same shard (all of them in a
  // replicated pool, but for backfill targets): its payload is encoded once, by the first send (the
  // MOSDRepOp payload does not depend on the connection's features beyond
  // Octopus); each send frames it with that connection's sequence number.
  refusals_.changed(oid);
  ceph::ref_t<MOSDRepOp> rep;
  for (auto& s : ps_.get_acting_recovery_backfill()) {
    r->waiting.insert(s);
    if (s != whoami_) {
      peer_room_.sent(s, r->size);
      if (ps_.get_backfill_targets().count(s)) {  // (perhaps without the write, and with its own stats)
        osd_.send_to_osd(s.osd, make_repop(*r, s));
      } else {
        if (!rep || rep->pgid.shard != s.shard) rep = make_repop(*r, s);
        osd_.send_to_osd(s.osd, rep);
      }
      if (g_lat_enabled) r->sent_at.emplace_back(s, ceph_clock_now());
    }
  }

  if (g_lat_enabled)
    g_write_lat.sends.add(
        std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - r->started).count());
  mark();
  auto al0 = ceph::mono_clock::now();
  r->sent = al0;
  if (r->op && r->waiting.size() > 1) r->op->mark(OpEvents::kSubOpSent, OpEvents::Time(al0.time_since_epoch()));
  ps_.append_log(std::move(log), r->trim_to, r->v, r->committed_to, t, true, false);
  if (g_lat_enabled)
    g_write_lat.append_log.add(
        std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - al0).count());
  if (g_lat_enabled) r->logged = ceph::mono_clock::now();
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  pg_shard_t me = whoami_;
  ceph_tid_t tid = r->tid;
  t.register_on_commit(new LambdaContext([osd, pgid, me, tid](int) {
    if (PG* pg = osd->find_pg(pgid)) pg->repop_ack(tid, me, eversion_t());
  }));
  repops_[r->tid] = r;
  mark();
  osd_.queue_transaction(*this, std::move(t), {}, &need, false, LiveOp::commit_track(op));
  mark();
  if (g_lat_enabled) {
    auto us = [&](int i) {
      return std::chrono::duration_cast<std::chrono::microseconds>(tp[i + 1] - tp[i]).count();
    };
    auto total = std::chrono::duration_cast<std::chrono::microseconds>(tp[ntp - 1] - tp[0]).count();
    if (total > 200)
      std::cerr << "slow submit " << total << " us: stats " << us(0) << " trim+presubmit " << us(1)
                << " encode " << us(2) << " sends " << us(3) << " append_log " << us(4)
                << " queue_txn " << us(5) << " (log " << ps_.get_pg_log().get_log().log.size()
                << " dups " << ps_.get_pg_log().get_log().dups.size() << ")" << std::endl;
  }
  if (g_lat_enabled) r->queued = ceph::mono_clock::now();

  co_await r->done.wait();
  co_return r->result;
}

uint64_t PG::log_to_trim() const { return log_to_trim(osd_.cct()->_conf->osd_pg_log_trim_min, 1); }

uint64_t PG::log_to_trim(uint64_t at_least, uint64_t more) const {
  const auto& log = ps_.get_pg_log().get_log().log;
  const bool holding = resent_.holds() || held_.held();
  const uint64_t num = log_trim(log.size(), holding ? limit_.usual : get_target_pg_log_entries(), at_least,
                                osd_.cct()->_conf->osd_pg_log_trim_max);
  // Each takes some room before it frees any: on a store nearly full a write
  // must not find none because a long log is trimmed at once.
  // And what was held goes in small steps too, wherever it is short.
  const bool few = num > kFewAtOnce && (holding || osd_.store().fullness() > 0.8);
  const uint64_t most = few ? kFewAtOnce : num;
  if (!most || !resent_.holds()) return most;
  // Too many with those that come. (Where nothing may be held the log gets its usual length.)
  const uint64_t may = std::min(limit_.entries, taken_), will = held_.held() + more;
  const uint64_t over = !may ? most : will > may ? std::min(will - may, held_.held()) : 0;
  const uint64_t n = entries_to_trim(log, resent_.hold_from(), most, std::min(over, kFewAtOnce));
  return n < std::min(most, at_least) ? 0 : n;
}

void PG::write_looked_up(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c, const eversion_t* at) {
  if (osd_.resent_wait() == rt::Clock::duration(0) || !(resent_.holds() || resent_.is_old(op.get_map_epoch()))) return;
  resent_.looked_up(op.get_reqid(), at ? *at : ps_.get_pg_log().get_head(), op.get_hobj().get_head(),
                    op.get_map_epoch(), op.get_retry_attempt(), c, rt::Clock::now(),
                    [&] { return !osd_.pauses_writes(pgid_, op.get_map_epoch()); });
}
void PG::write_dropped(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c) {
  if (deleted_ || !ps_.is_primary() || osd_.resent_wait() == rt::Clock::duration(0)) return;
  eversion_t v;
  std::optional<eversion_t> at;
  version_t uv = 0;
  int rc = 0;
  std::vector<pg_log_op_return_item_t> rets;
  const auto& log = ps_.get_pg_log().get_log();
  // (One that only the dups know: it is not in the log for us to keep.)
  if (!log.get_request(op.get_reqid(), &v, &uv, &rc, &rets) || v <= log.tail) {
    if (!osd_.writes(op)) return;
    if (osd_.has_another_copy(op)) at = log.head;
  } else {
    at = v;
  }
  resent_.dropped(op.get_reqid(), at, op.get_hobj().get_head(), op.get_retry_attempt(), c, rt::Clock::now());
}
void PG::write_answered(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c, bool by_us) {
  resent_.answered(op.get_reqid(), op.get_retry_attempt(), c, rt::Clock::now(), by_us);
}

void PG::check_resent() {
  if (resent_.holds())
    resent_.tick(
        rt::Clock::now(), osd_.pauses_writes(pgid_, get_osdmap_epoch()),
        [this](const std::shared_ptr<net::Msgr2Conn>& c, const hobject_t& o, ceph_tid_t tid) {
          return osd_.still_kept(pgid_, c, o, tid);
        },
        [this](const std::shared_ptr<net::Msgr2Conn>& c) { return osd_.refuses(*c); });
  if (osd_.resent_wait() == rt::Clock::duration(0)) return;
  const auto& acting = ps_.get_acting_recovery_backfill();
  work_out_limit(std::all_of(acting.begin(), acting.end(), [&](auto& s) {
    return s == whoami_ || peer_room_.heard(s);
  }));  // (also when nothing is held: it may be for the next client)
  if (!resent_.holds() && !held_.held()) return give_back(0);
  count_held();
  trim_without_write();
}
const char* PG::short_of_room() const {
  if (!osd_.logs_may_grow()) return "the store here is short of room";
  return peer_room_.any_short() ? "a replica's store is short of room" : nullptr;
}
// What a write takes from held_in_all() is given back here, and what is held above that is to go.
void PG::count_held() {
  held_.count(ps_.get_pg_log().get_log().log.size(), limit_.usual);
  give_back(held_.held());
  if (held_.held() > taken_)
    taken_ += osd_.held_in_all().take(held_.held() - taken_, osd_.resent_entries(), limit_.sending);
}
void PG::give_back(uint64_t but) {
  if (taken_ > but) osd_.held_in_all().give(taken_ - but), taken_ = but;
}
void PG::work_out_limit(bool known) {
  const uint64_t all = osd_.resent_entries();
  limit_.usual = get_target_pg_log_entries();
  limit_.sending = resent_.sending(rt::Clock::now());
  const double full = std::max(osd_.store().fullness(), peer_room_.fullest());
  const uint64_t here = osd_.log_share(), there = peer_room_.least_beside_logs();
  entry_size_.forget(ps_.get_pg_log().get_log().log.size());
  const uint64_t each = entry_size_.mean(), held = held_.held() * each;
  // (Those that only might come are let go sooner: that says nothing for those that do. But the
  // other way round it does.)
  const uint64_t sending = room_sending_.look(full, std::min(here, there), kPeerWrite, limit_.sending ? held : 0, known);
  const uint64_t maybe = room_maybe_.look(full, std::min(here, there), kPeerWrite, limit_.sending ? 0 : held, known);
  limit_.entries = (limit_.sending ? sending : std::min(sending, maybe)) / each;
  const bool replica = there < here || peer_room_.fullest() > osd_.store().fullness();
  limit_.why = limit_.entries >= all ? nullptr
               : replica             ? "a replica's store is short of room"
                                     : "the store here is short of room";
  if (const uint64_t n = limit_.sending ? 0 : osd_.held_in_all().too_many(held_.held(), all);
      n && held_.held() - n < limit_.entries)
    limit_.entries = held_.held() - n, limit_.why = nullptr;
}

// What the log held for clients goes with the next writes. When none come it goes by
// itself: it takes memory, and the disk of each replica.
void PG::trim_without_write() {
  if (!held_.held() || deleted_ || !ps_.is_primary() || !ps_.is_active() || !repops_.empty() || short_of_room()) return;
  const eversion_t to = trim_to(log_to_trim(1, 0));
  if (to <= ps_.get_pg_log().get_tail()) return;
  // No entries, and nobody waits for an answer (0). A build that does not know this
  // trims with the next write, as before.
  Repop r;
  r.tid = 0;
  r.epoch = get_osdmap_epoch();
  r.lpr = ps_.get_last_peering_reset();
  r.trim_to = to;
  r.committed_to = ps_.get_pg_committed_to();
  for (auto& s : ps_.get_acting_recovery_backfill())
    if (s != whoami_) osd_.send_to_osd(s.osd, make_give_up(r, s));
  trim_log(to, r.committed_to);
  count_held();
}
void PG::trim_log(eversion_t to, eversion_t committed_to) {
  ObjectStore::Transaction t;
  ps_.append_log({}, to, committed_to, committed_to, t, true, false);
  osd_.queue_transaction(*this, std::move(t));
}

// PeeringState::calc_trim_to_aggressive's result (the OSD map has the
// PGLOG_HARDLIMIT flag on every current cluster) without its walk over the
// whole log from the newest entry: the entry that leaves exactly `target`
// entries is found from the oldest end, walking only the entries trimmed.
eversion_t PG::calc_trim_to() {
  if (resent_.holds() || held_.held()) {
    held_.count(ps_.get_pg_log().get_log().log.size(), limit_.usual);
    if (held_.held() >= taken_ && taken_ < limit_.entries)
      taken_ += osd_.held_in_all().take(std::min(HeldInAll::kAtOnce, limit_.entries - taken_), osd_.resent_entries(),
                                        limit_.sending);
  }
  return trim_to(log_to_trim());
}
eversion_t PG::trim_to(uint64_t num) {
  const auto& pglog = ps_.get_pg_log();
  const auto& log = pglog.get_log().log;
  eversion_t limit = std::min({pglog.get_head(), pglog.get_can_rollback_to(),
                               ps_.get_pg_committed_to()});
  if (limit == eversion_t() || num == 0) return trim_to_;
  auto it = log.begin();
  std::advance(it, num - 1);
  trim_to_ = std::max(trim_to_, std::min(it->version, limit));
  if (trim_to_ >= resent_.hold_from() && !std::exchange(said_let_go_, true)) {
    const char* why = held_.held() + 1 > limit_.entries ? limit_.why : nullptr;
    const auto [clients, writes] = resent_.waits_for();
    std::cerr << "pg " << pgid_ << ": trims log entries of writes that clients may send again, which could then be "
              << "applied twice: " << (why ? why : "the OSD holds too many") << " (" << clients << " clients, "
              << writes << " writes that came again; the log has " << log.size() << " entries)" << std::endl;
  }
  resent_.trimmed(trim_to_);
  return trim_to_;
}

void PG::repop_ack(ceph_tid_t tid, pg_shard_t from, eversion_t lcod, bool client_acked) {
  auto it = repops_.find(tid);
  if (it == repops_.end()) return;  // cancelled, or a duplicate reply
  Repop& r = *it->second;
  if (!r.waiting.erase(from)) return;
  if (r.op) from == whoami_ ? r.op->mark(OpEvents::kCommit) : r.op->mark(OpEvents::kSubOpCommit, OpEvents::Clock::now(), from.osd);
  if (r.fo) {
    if (from == whoami_) {
      if (auto f = std::move(r.fo->on_local)) f();
    } else if (!client_acked) {
      r.fo->replicas_acked = false;
    }
  }
  if (from != whoami_) {
    ps_.update_peer_last_complete_ondisk(from, lcod);
    peer_room_.acked(from, r.size);
    wake_writes();
  }
  if (g_lat_enabled) {
    auto now = ceph::mono_clock::now();
    if (from == whoami_) r.local_done = now;
    else r.replicas_done = now;
  }
  if (!r.waiting.empty()) return;
  if (g_lat_enabled) {
    auto us = [&](ceph::mono_time t) {
      return t == ceph::mono_time() ? 0.0
                                    : std::chrono::duration<double, std::micro>(t - r.started).count();
    };
    g_write_lat.local.add(us(r.local_done));
    g_write_lat.replicas.add(us(r.replicas_done));
    SlowWrite sw{us(ceph::mono_clock::now()), us(r.sent),        us(r.logged),
                 us(r.queued),                us(r.local_done),  us(r.replicas_done)};
    g_slowest.push_back(sw);
    std::sort(g_slowest.begin(), g_slowest.end(),
              [](auto& a, auto& b) { return a.total > b.total; });
    if (g_slowest.size() > 5) g_slowest.resize(5);
  }
  if (!r.gives_up || !r.lost.empty()) ps_.complete_write(r.v, r.lc);
  r.result = 0;
  r.done.set();
  repops_.erase(it);
}

void PG::handle_repop_reply(ceph::ref_t<MOSDRepOpReply> m) {
  m->finish_decode();
  if (!(m->ack_type & CEPH_OSD_FLAG_ONDISK)) return;
  if (m->map_epoch >= ps_.get_info().history.same_interval_since) {
    peer_room_.told(m->from, m->result, std::chrono::steady_clock::now(), m->ack_type & net::kRepBehindLog,
                     m->ack_type & net::kRepFilled    ? HoldRoom::kSending
                     : m->ack_type & net::kRepFilling ? HoldRoom::kMaybe
                                                      : 0);
    if (m->get_tid() == 0) wake_writes();  // the answer to ask_for_room()
  }
  if (g_lat_enabled) {
    if (auto it = repops_.find(m->get_tid()); it != repops_.end())
      for (auto& [s, t] : it->second->sent_at)
        if (s == m->from) g_write_lat.rep_rtt.add((double(m->get_recv_stamp()) - double(t)) * 1e6);
  }
  repop_ack(m->get_tid(), m->from, m->get_last_complete_ondisk(),
            m->ack_type & net::kRepAckClient);
  if (g_lat_enabled)
    g_write_lat.rep_ack.add((double(ceph_clock_now()) - double(m->get_recv_stamp())) * 1e6);
}

void PG::resend_repops(int osd) {
  for (auto& [tid, r] : repops_)
    for (auto& s : r->waiting)
      if (s.osd == osd && s != whoami_) {
        if (r->gives_up) osd_.send_to_osd(osd, make_give_up(*r, s));
        else osd_.send_to_osd(osd, make_repop(*r, s));
      }
}

void PG::cancel_repops() {
  for (auto& [tid, r] : repops_) {
    r->result = kCancelled;
    r->done.set();
  }
  repops_.clear();
  peer_room_.clear();
  wake_writes();
}

PeerRoom<pg_shard_t>::Go PG::peers_have_room(const hobject_t& oid, uint64_t size, bool dropped,
                                             uint64_t* place, PeerRoom<pg_shard_t>::Time::duration waited) {
  using Go = PeerRoom<pg_shard_t>::Go;
  auto go = Go::kYes;
  const auto now = std::chrono::steady_clock::now();
  const auto& map = ps_.get_osdmap();
  for (auto& s : ps_.get_acting_recovery_backfill()) {
    if (s == whoami_ || !should_send_op(s, oid)) continue;  // (such gets a log entry only)
    const bool full = map->exists(s.osd) && (map->get_state(s.osd) & CEPH_OSD_FULL);
    const auto r = peer_room_.check(s, size, full, dropped, now, waited);
    if (r == Go::kNoRoom || r == Go::kTooLarge) return r;
    if (r == Go::kYes) continue;
    if (go != Go::kBehindLog) go = r;
    if (peer_room_.ask(s, size, full, now)) ask_for_room(s);
  }
  if (go == Go::kBehindLog) {
    leave_line(std::exchange(*place, 0));
    return go;
  }
  if (!peer_room_.first_in_line(*place)) go = Go::kWait;
  if (go == Go::kWait && *place == 0) *place = peer_room_.stand_in_line();
  return go;
}
// A write the replica has long had, version 0: it does nothing but answer, as
// for one that is sent again (handle_repop); so does an older nvosd-osd.
// (ceph-osds are not in a PG with us: refuse_mixed().)
void PG::ask_for_room(pg_shard_t peer) {
  Repop r;
  r.tid = 0;  // of no write
  r.epoch = get_osdmap_epoch();
  r.lpr = ps_.get_last_peering_reset();
  ObjectStore::Transaction().encode(r.txn_p, r.txn_d, ps_.get_min_peer_features());
  ceph::encode(std::vector<pg_log_entry_t>(), r.logbl);
  osd_.send_to_osd(peer.osd, make_repop(r, peer));
}
// A replica says unasked how much room it has: the answer to ask_for_room(), which older builds
// take at any time as well.
void PG::tell_room() {
  // (Also as the target of a backfill, which is up but not acting: that gets writes, too.)
  if (deleted_ || ps_.is_primary() || !(ps_.is_acting(whoami_) || ps_.is_up(whoami_)) || ps_.get_primary().osd < 0) return;
  auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), ps_.get_primary(), spg_t(pgid_.pgid, whoami_.shard), hobject_t(),
                                         CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, get_osdmap_epoch(),
                                         ps_.get_info().history.same_interval_since, 0, eversion_t());
  auto r = ceph::make_message<MOSDRepOpReply>(q.get(), whoami_, 0, get_osdmap_epoch(), q->min_epoch, CEPH_OSD_FLAG_ONDISK);
  r->set_last_complete_ondisk(ps_.get_info().last_complete);
  set_room(*r);
  r->set_priority(CEPH_MSG_PRIO_HIGH);
  osd_.send_to_osd(ps_.get_primary().osd, std::move(r));
}
void PG::leave_line(uint64_t place) {
  if (place == 0) return;
  peer_room_.leave_line(place);
  wake_writes();  // the next one
}
rt::Task<void> PG::wait_for_peers() {
  if (!repop_acked_) repop_acked_ = std::make_shared<rt::Event>();
  auto acked = repop_acked_;
  // Without a write in flight nothing may come: what we wait for is the OSD map,
  // or the time to ask again.
  if (peer_room_.idle())
    osd_.after(0.05, [osd = &osd_, pgid = pgid_, acked] {
      if (PG* pg = osd->find_pg(pgid); pg && pg->repop_acked_ == acked) pg->wake_writes();
    });
  co_await acked->wait();
}

rt::Task<int> PG::wait_for_write(eversion_t v) {
  for (auto& [tid, r] : repops_) {
    if (r->v != v) continue;
    auto keep = r;
    co_await keep->done.wait();
    co_return keep->result;
  }
  // Not in flight: committed everywhere, or its interval ended and peering
  // has since made every shard agree on the log that holds it (Ceph
  // answers such resends from the log, too).
  co_return 0;
}

void PG::report_slow_writes(ceph::timespan age) {
  auto now = ceph::mono_clock::now();
  for (auto& [tid, r] : repops_) {
    if (r->reported || now - r->started < age) continue;
    r->reported = true;
    std::cerr << "pg " << pgid_ << " slow write " << r->oid << " v" << r->v << " tid " << tid
              << ": waiting for " << r->waiting << " since "
              << std::chrono::duration<double>(now - r->started).count() << " s ("
              << pg_state_string(ps_.get_state()) << ")" << std::endl;
  }
}

bool PG::is_missing_anywhere(const hobject_t& oid) const {
  if (ps_.get_pg_log().get_missing().is_missing(oid)) return true;
  for (auto& s : ps_.get_acting_recovery_backfill()) {
    if (s == whoami_) continue;
    auto it = ps_.get_peer_missing().find(s);
    if (it != ps_.get_peer_missing().end() && it->second.is_missing(oid)) return true;
  }
  return false;
}

bool PG::can_trim() const {
  if (!ps_.is_primary() || !ps_.is_active() || !ps_.is_clean()) return false;
  if (ps_.get_pg_log().get_missing().num_missing()) return false;
  for (auto& s : ps_.get_acting_recovery_backfill()) {
    if (s == whoami_) continue;
    auto it = ps_.get_peer_missing().find(s);
    if (it != ps_.get_peer_missing().end() && it->second.num_missing()) return false;
  }
  return true;
}

void PG::reply_repop(const ceph::ref_t<MOSDRepOp>& m, eversion_t lc, bool client_acked) {
  auto r = ceph::make_message<MOSDRepOpReply>(
      m.get(), whoami_, 0, get_osdmap_epoch(), m->get_min_epoch(),
      CEPH_OSD_FLAG_ONDISK | (client_acked ? net::kRepAckClient : 0));
  r->set_last_complete_ondisk(lc);
  set_room(*r);
  r->set_priority(CEPH_MSG_PRIO_HIGH);
  osd_.send_to_osd(m->get_source().num(), std::move(r));
}
void PG::set_room(MOSDRepOpReply& r) {
  bool behind_log = false;
  r.result = osd_.room_result(pgid_, &behind_log);
  if (behind_log) r.ack_type |= net::kRepBehindLog;
  if (const double full = osd_.store().fullness(); full >= HoldRoom::kMaybe)
    r.ack_type |= full >= HoldRoom::kSending ? net::kRepFilled : net::kRepFilling;
}

// It is in the primary's log: our store takes it now, from its reserve if need be.
void PG::handle_repop(ceph::ref_t<MOSDRepOp> m, std::shared_ptr<ReplicaOp> op) {
  m->finish_decode();
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;  // old interval
  int primary = m->get_source().num();
  if (ps_.get_primary().osd != primary) return;
  // Resent after a reset of a connection without a session: in flight here (its reply follows its
  // commit) or done.
  if (m->version <= ps_.get_info().last_update) {
    if (!replica_inflight_.count(m->version)) reply_repop(m, ps_.get_info().last_complete);
    return;
  }

  auto ts0 = ceph::mono_clock::now();
  auto step = [&](LatHist& h) {
    if (!g_lat_enabled) return;
    auto now = ceph::mono_clock::now();
    h.add(std::chrono::duration<double, std::micro>(now - ts0).count());
    ts0 = now;
  };
  ObjectStore::Transaction opt, t;
  std::vector<pg_log_entry_t> log;
  try {
    auto p = const_cast<ceph::bufferlist&>(m->get_middle()).cbegin();
    auto d = const_cast<ceph::bufferlist&>(m->get_data()).cbegin();
    opt.decode(m->get_middle().length() != 0 ? p : d, d);
    auto l = m->logbl.cbegin();
    ceph::decode(log, l);
  } catch (const ceph::buffer::error& e) {
    std::cerr << "pg " << pgid_ << ": bad repop from osd." << primary << ": " << e.what()
              << std::endl;
    return;
  }
  step(g_write_lat.rep_decode);
  ps_.update_stats([&](pg_history_t&, pg_stat_t& stats) {
    const bool backfilling = !ps_.get_info().last_backfill.is_max();
    const int64_t bytes = written_bytes_.next(m->pg_stats, !opt.empty());
    take_stats(&stats, m->pg_stats, backfilling);
    if (backfilling) add_bytes(&stats, bytes);
    return false;
  });
  step(g_write_lat.rep_stats);
  eversion_t lc = ps_.get_info().last_complete;
  ps_.append_log(std::move(log), m->pg_trim_to, m->version, m->pg_committed_to, t, true, false);
  t.append(opt);
  step(g_write_lat.rep_append);
  replica_inflight_.insert(m->version);
  Osd* osd = &osd_;
  spg_t pgid = pgid_;
  eversion_t v = m->version;
  epoch_t interval = ps_.get_info().history.same_interval_since;
  auto received = ceph::mono_clock::now();
  if (!op) op = osd->track_replica(*m);
  if (op) op->mark(OpEvents::kStarted);
  t.register_on_commit(new LambdaContext([osd, pgid, v, lc, interval, m, received, op](int) {
    if (op) op->mark(OpEvents::kCommit);
    if (g_lat_enabled)
      g_write_lat.replica.add(
          std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - received).count());
    PG* pg = osd->find_pg(pgid);
    if (!pg) return;
    pg->replica_inflight_.erase(v);
    if (pg->ps_.get_info().history.same_interval_since != interval) return;
    pg->ps_.update_last_complete_ondisk(lc);
    auto c0 = ceph_clock_now();
    // Fan-out: the client first (it waits for us), then the primary.
    bool acked = (m->acks_wanted & net::kRepAckClient) && osd->ack_client(m->reqid, v);
    pg->reply_repop(m, lc, acked);
    if (op) op->mark(OpEvents::kCommitSent);
    if (g_lat_enabled) {
      auto now = ceph_clock_now();
      g_write_lat.rep_post.add((double(now) - double(c0)) * 1e6);
      g_write_lat.rep_total.add((double(now) - double(m->get_recv_stamp())) * 1e6);
    }
  }));
  osd_.queue_transaction(*this, std::move(t), {}, nullptr, false, LiveOp::commit_track(op));
  step(g_write_lat.rep_queue);
  if (g_lat_enabled)
    g_write_lat.rep_pre.add((double(ceph_clock_now()) - double(m->get_recv_stamp())) * 1e6);
}

}  // namespace nvosd::osd
