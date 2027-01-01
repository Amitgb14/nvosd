// A placement group on this OSD: Ceph's PeeringState, unchanged, driven by
// our reactor. This class is its PeeringListener: it persists PG metadata
// (info, past intervals, PG log) in the pgmeta object's omap through our
// store, sends peering messages through Peers, and turns PeeringState's
// timers and reservations into reactor events.
//
// Scope (M2): clean peering, activation, PG creation and deletion.
// Recovery and backfill are M4: a PG that needs them is granted the
// reservation and then stays in recovering/backfilling, with client ops on
// it blocked (never served from stale data).
#pragma once

#include <memory>
#include <optional>
#include <set>
#include <string>

#include "common/ostream_temp.h"
#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDOp.h"
#include "net/msgr2.h"
#include "osd/backfill.h"
#include "osd/PGPeeringEvent.h"
#include "osd/map_flags.h"
#include "osd/op_history.h"
#include "osd/peer_room.h"
#include "osd/pg_stats.h"
#include "store/store.h"
#include "osd/PeeringState.h"
#include "osd/strays.h"
#include "osd/pull.h"
#include "osd/read_repair.h"
#include "osd/replies.h"
#include "osd/resent.h"
#include "osd/scrub_turn.h"
#include "osd/unfound.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::osd {

// Where a PG's objects end in the store's (hobject_t) order: as
// pg_t::get_hobj_end, except for a pool's last PG, for which that is the
// maximum object, past the pool and into every later pool's objects. Here
// it ends where the next pool begins.
inline hobject_t pg_objects_end(const pg_t& pgid, unsigned pg_num) {
  hobject_t e = pgid.get_hobj_end(pg_num);
  if (e.is_max()) return hobject_t(object_t(), "", 0, 0, int64_t(pgid.pool()) + 1, "");
  return e;
}

class Osd;

// Latency histogram, 1 µs .. ~16 s in 1/4-octave buckets (debugging).
struct LatHist {
  static constexpr int kBuckets = 96;
  uint64_t n[kBuckets] = {};
  uint64_t count = 0;
  double sum_us = 0;
  void add(double us);
  double pct(double q) const;
  void reset() { *this = LatHist(); }
};
struct WriteLat {
  LatHist queue, local, replicas, total;  // arrival->submit, submit->commits, arrival->reply
  LatHist hop;                            // received on the connection's core -> arrival (on the PG's)
  LatHist replica;                        // on replicas: repop received->committed
  LatHist sends, store;                   // primary: sending repops; any PG store commit
  LatHist append_log, translate;          // PeeringState::append_log; Ceph txn -> store txn
  // Replication hops (µs): primary, repop sent -> its reply received, and
  // reply received -> handled; replica, repop received -> queued to the
  // store, commit -> reply sent, received -> reply sent.
  LatHist rep_rtt, rep_ack, rep_pre, rep_post, rep_total;
  LatHist rep_decode, rep_stats, rep_append, rep_queue, store_submit;  // replica steps; store's sync part
};
// Reads (ops that write nothing), with g_lat_enabled: received on the
// connection's core -> run on the PG's (the hop between them and the wait
// for the core), run -> reply, and the store's reads in it.
struct ReadLat {
  LatHist hop, total, store;
};
extern thread_local ReadLat g_read_lat;  // per core
// The slowest writes' timelines (µs from submit), kept per report.
struct SlowWrite {
  double total = 0, sent = 0, logged = 0, queued = 0, local = 0, replicas = 0;
};
extern thread_local std::vector<SlowWrite> g_slowest;
extern bool g_lat_enabled;
extern thread_local WriteLat g_write_lat;  // per core


class PG : public PeeringState::PeeringListener, public DoutPrefixProvider {
 public:
  // map: the PG's current map (the create epoch, or its epoch on disk).
  PG(Osd& osd, spg_t pgid, OSDMapRef map);
  ~PG() override;

  const spg_t& pgid() const { return pgid_; }
  PeeringState& ps() { return ps_; }
  const PeeringState& ps() const { return ps_; }
  const ghobject_t& pgmeta_oid() const { return pgmeta_oid_; }
  bool deleted() const { return deleted_; }

  // A new PG: write its on-disk skeleton and initial state into ctx.
  void init_new(const PGCreateInfo& ci, PeeringCtx& ctx);
  // An existing PG: read info, past intervals and log from the store.
  int load(std::string* err);

  void handle_initialize(PeeringCtx& ctx);
  void advance_map(OSDMapRef next, PeeringCtx& ctx);
  void activate_map(PeeringCtx& ctx);
  void do_peering_event(PGPeeringEventRef evt, PeeringCtx& ctx);
  void link_before_merge(const PGPeeringEvent& evt);
  // A write was refused since our copy's version cannot be read.
  void report_damaged(const hobject_t& oid);
  // Send ctx's messages and commit its transaction.
  void dispatch(PeeringCtx& ctx);

  // The newest stats, for the mgr (primary only).
  std::optional<pg_stat_t> stats() const { return pg_stats_; }
  // Commits of this PG not yet complete (flushes wait for 0).
  int inflight_commits() const { return inflight_; }
  void commit_started() { ++inflight_; }
  void log_dropped() { log_dropped_ = true; }
  void commit_finished();

  // ---- replication, primary side
  // How a write changes the object, for the PG log and stats.
  struct WriteInfo {
    bool existed = false, exists = false;
    // The object stays in the store though not visible (a whiteout head
    // keeping its clones): logged as MODIFY, so recovery copies it.
    bool stored = false;
    bool whiteout = false;  // it was one before
    uint64_t old_size = 0, new_size = 0;
    int64_t clones = 0, clone_bytes = 0;  // more (or less) than before
    uint64_t bytes_written = 0;
    version_t old_user_version = 0;
    // The object's version before (stored_version()), 0 if there was none, visible
    // or not. Damaged: it cannot be read, so there is to be no write.
    eversion_t old_version;
    bool damaged = false;
    // The change of the PG's statistics (pg_stats.h: what they count). all: with clones
    // and whiteouts. Else what clients see, as older builds counted.
    object_stat_sum_t stats(bool all = true) const {
      object_stat_sum_t d;
      if (all) {
        d.num_object_clones = clones;
        d.num_whiteouts = int(stored) - int(whiteout);
        d.num_bytes = clone_bytes;
      }
      d.num_objects = int(exists) - int(existed) + d.num_whiteouts + d.num_object_clones;
      d.num_bytes += int64_t(new_size) - int64_t(old_size);
      d.num_wr = 1;
      d.num_wr_kb = (bytes_written + 1023) >> 10;
      return d;
    }
  };
  // Returned when the write was dropped by an interval change: no reply,
  // the client resends it.
  static constexpr int kCancelled = -ERESTART;
  // Give the write a version and PG log entry, send it to the replicas,
  // then commit it here; complete when every shard has it on disk.
  // Fan-out (net/fanout.h): the replicas ack the client; on_local runs at
  // our own commit (the primary's early reply). replicas_acked: whether
  // every replica acked the client (else the usual reply follows).
  struct FanOut {
    std::function<void()> on_local;
    bool replicas_acked = true;
  };
  rt::Task<int> submit_write(const hobject_t& oid, const osd_reqid_t& reqid, utime_t mtime,
                             ObjectStore::Transaction t, const WriteInfo& w, eversion_t* v,
                             version_t* uv, const store::Need& need, FanOut* fo = nullptr,
                             std::shared_ptr<LiveOp> op = nullptr);
  // A client op resent with a reqid in our log: wait until that write is
  // on disk everywhere (0), or kCancelled.
  rt::Task<int> wait_for_write(eversion_t v);
  void handle_repop_reply(ceph::ref_t<MOSDRepOpReply> m);
  // Before submit_write: may a write that needs so many bytes (Need::size()) go
  // to the replicas, or is one's store full? (Not for deletes: they free space.)
  // *place: of the write among those that wait, 0 at first. It leaves the line
  // with leave_line(), in the same interval, whatever became of it. waited: see PeerRoom::check();
  // one that waits for a PG log has no place, so the PG's others pass it.
  PeerRoom<pg_shard_t>::Go peers_have_room(const hobject_t& oid, uint64_t size, bool dropped, uint64_t* place,
                                           PeerRoom<pg_shard_t>::Time::duration waited = {});
  void leave_line(uint64_t place);
  // The replica that said it has the least room for this PG, and how much.
  std::optional<std::pair<pg_shard_t, uint64_t>> least_room() const { return peer_room_.least(); }
  void tell_room();  // the primary, if that is another OSD
  void set_room(MOSDRepOpReply& r);  // what there is here for this PG's writes
  rt::Task<void> wait_for_peers();  // for an ack, a while, or until the writes are cancelled
  void wake_writes() {
    if (auto e = std::move(repop_acked_)) e->set();
  }
  // How many log entries the next write trims.
  uint64_t log_to_trim() const;
  // at_least: or none; more: entries that come now.
  uint64_t log_to_trim(uint64_t at_least, uint64_t more) const;
  // resent.h, for a client's write: it was looked up in the log (at: its entry, if it is there);
  // it is dropped without that; its answer was sent, by_us: not by the replicas (net/fanout.h).
  void write_looked_up(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c, const eversion_t* at);
  void write_dropped(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c);
  void write_answered(const MOSDOp& op, const std::shared_ptr<net::Msgr2Conn>& c, bool by_us);
  // Every second.
  void check_resent();
  void count_held_now() { count_held(); }  // (tests)
  // As a backfill target: what the primary has more than we.
  uint64_t backfill_to_come() const;
  // A cluster connection to osd was reset: our repops to it may be lost.
  void resend_repops(int osd);
  bool is_missing_anywhere(const hobject_t& oid) const;
  // Snapshots can be trimmed: we are the primary, and every OSD has every object.
  bool can_trim() const;
  // Print the writes in flight for longer than age (once each).
  void report_slow_writes(ceph::timespan age);

  // ---- replication, replica side
  void handle_repop(ceph::ref_t<MOSDRepOp> m, std::shared_ptr<ReplicaOp> op = nullptr);

  // ---- recovery and backfill (recovery.cc)
  // Bring oid up to date on every shard now: 0, or kCancelled (interval
  // change, PG gone, or it cannot be recovered now). Once it is recovered, by
  // this call or later, Osd::object_readable is called.
  rt::Task<int> recover_object(const hobject_t& oid);
  // Our copy of o (a head or a clone) cannot be read, for a client's op that
  // holds the lock of its head: write it again from another shard's.
  // kCancelled says nothing of the copies. in_write: the op is counted by
  // write_started().
  rt::Task<Repair> repair_unreadable(hobject_t o, bool in_write);
  std::set<hobject_t> unrepaired_;  // those it could not, and said so in this interval
  // Messages from peers (the map epoch already reached).
  void handle_push(ceph::ref_t<MOSDPGPush> m);
  void handle_push_reply(ceph::ref_t<MOSDPGPushReply> m);
  void handle_pull(ceph::ref_t<MOSDPGPull> m);
  void handle_recovery_delete(ceph::ref_t<MOSDPGRecoveryDelete> m);
  void handle_recovery_delete_reply(ceph::ref_t<MOSDPGRecoveryDeleteReply> m);
  void handle_scan(ceph::ref_t<MOSDPGScan> m);
  void handle_backfill(ceph::ref_t<MOSDPGBackfill> m);
  void handle_backfill_remove(ceph::ref_t<MOSDPGBackfillRemove> m);

  // `ceph pg <id> mark_unfound_lost revert|delete`: give up the objects that no OSD
  // has, as Ceph does. The answer comes once every OSD of the PG has it on disk.
  // -EAGAIN: the PG changed meanwhile, or another such command runs: ask (again). (One
  // at a time: else one could answer that all is done while the other waits for it.)
  rt::Task<CommandAnswer> mark_unfound_lost(std::string mode);
  void handle_update_log_missing(ceph::ref_t<MOSDPGUpdateLogMissing> m);
  void handle_update_log_missing_reply(ceph::ref_t<MOSDPGUpdateLogMissingReply> m);

  // ---- scrub (scrub.cc)
  // Queue a scrub (ceph pg scrub/deep-scrub/repair); it starts when the
  // PG is active+clean.
  void request_scrub(bool deep, bool repair);
  // The scrub that could start now: one that was asked for, or one that is due
  // (osd_scrub_min_interval, osd_deep_scrub_interval). The OSD chooses among its PGs.
  std::optional<ScrubTurn> scrub_turn(utime_t now) const;
  void start_scrub(const ScrubTurn& t, utime_t now);
  bool scrubbing() const { return scrub_active_; }
  // Recovery or backfill waits, as the cluster's flags hold it back.
  bool held_back() const { return gate_.waited_at(); }
  // A write to oid that has not begun must wait for the chunk being scrubbed.
  bool scrub_blocks(const hobject_t& oid) const;
  // The same for a read repair, which has the object's lock: it goes ahead if
  // scrub still waits for a write to the object, as that one can be waiting for
  // the lock. Only then: no write can join these any more, but reads that come
  // upon a bad copy again and again would keep scrub from ever starting.
  bool repair_must_wait(const hobject_t& oid) const {
    return scrub_blocks(oid) && !(scrub_draining_ && writes_inflight_.count(oid.get_head()));
  }
  rt::Task<void> wait_scrub_range();
  // Client writes that have begun (scrub waits for those in its chunk).
  void write_started(const hobject_t& oid);
  void write_finished(const hobject_t& oid);
  std::shared_ptr<bool> alive() const { return alive_; }  // false once the PG is gone
  void handle_rep_scrub(ceph::ref_t<MOSDRepScrub> m);
  void handle_rep_scrub_map(ceph::ref_t<MOSDRepScrubMap> m);

  // ---- PeeringListener
  void prepare_write(pg_info_t& info, pg_info_t& last_written_info,
                     PastIntervals& past_intervals, PGLog& pglog, bool dirty_info,
                     bool dirty_big_info, bool need_write_epoch,
                     ObjectStore::Transaction& t) override;
  void scrub_requested(scrub_level_t level, scrub_type_t type) override {
    request_scrub(level == scrub_level_t::deep, type == scrub_type_t::do_repair);
  }
  uint64_t get_snap_trimq_size() const override { return 0; }
  void send_cluster_message(int osd, MessageRef m, epoch_t epoch,
                            bool share_map_update = false) override;
  void send_pg_created(pg_t pgid) override;
  ceph::signedspan get_mnow() const override;
  HeartbeatStampsRef get_hb_stamps(int peer) override;
  void schedule_renew_lease(epoch_t plr, ceph::timespan delay) override;
  void queue_check_readable(epoch_t lpr, ceph::timespan delay) override;
  void recheck_readable() override;
  unsigned get_target_pg_log_entries() const override;
  bool try_flush_or_schedule_async() override;
  void start_flush_on_transaction(ObjectStore::Transaction&) override {}
  void on_flushed() override {}
  void schedule_event_after(PGPeeringEventRef event, float delay) override;
  void request_local_background_io_reservation(unsigned priority,
                                               PGPeeringEventURef on_grant,
                                               PGPeeringEventURef on_preempt) override;
  void update_local_background_io_priority(unsigned) override {}
  void cancel_local_background_io_reservation() override {}
  void request_remote_recovery_reservation(unsigned priority, PGPeeringEventURef on_grant,
                                           PGPeeringEventURef on_preempt) override;
  void cancel_remote_recovery_reservation() override {}
  void schedule_event_on_commit(ObjectStore::Transaction& t,
                                PGPeeringEventRef on_commit) override;
  void update_heartbeat_peers(std::set<int> peers) override;
  void set_probe_targets(const std::set<pg_shard_t>&) override {}
  void clear_probe_targets() override {}
  void queue_want_pg_temp(const std::vector<int>& wanted) override;
  void clear_want_pg_temp() override;
  void publish_stats_to_osd() override;
  void clear_publish_stats() override { pg_stats_.reset(); }
  void check_recovery_sources(const OSDMapRef& map) override;
  void check_blocklisted_watchers() override;
  void clear_primary_state() override { trim_to_ = eversion_t(); }
  void on_pool_change() override {}
  void on_role_change() override {}
  void on_change(ObjectStore::Transaction& t) override;
  void on_activate(interval_set<snapid_t>) override {}
  void on_activate_complete() override;
  void on_new_interval() override { stray_orders_.new_interval(); }
  Context* on_clean() override;
  void on_activate_committed() override {}
  void on_active_exit() override {}
  void on_removal(ObjectStore::Transaction& t) override;
  std::pair<ghobject_t, bool> do_delete_work(ObjectStore::Transaction& t,
                                             ghobject_t next) override;
  void clear_ready_to_merge() override {}
  void set_not_ready_to_merge_target(pg_t, pg_t) override {}
  void set_not_ready_to_merge_source(pg_t) override {}
  void set_ready_to_merge_target(eversion_t, epoch_t, epoch_t) override {}
  void set_ready_to_merge_source(eversion_t) override {}
  void on_active_actmap() override { gate_.look_again(); }
  void on_active_advmap(const OSDMapRef&) override {}
  epoch_t cluster_osdmap_trim_lower_bound() override;
  void on_backfill_reserved() override;
  void on_backfill_suspended() override;
  void on_recovery_reserved() override;
  void on_recovery_cancelled() override;
  bool try_reserve_recovery_space(int64_t primary_bytes, int64_t local_bytes) override;
  // (Also when the primary stops for now, in this interval. A push that is still
  // being stored is too old then: the object may be gone when it is done.)
  void unreserve_recovery_space() override {
    backfill_bytes_.reset();
    ++reservations_ended_;
  }
  PGLog::LogEntryHandlerRef get_log_handler(ObjectStore::Transaction& t) override;
  void rebuild_missing_set_with_deletes(PGLog&) override;
  PerfCounters& get_peering_perf() override;
  PerfCounters& get_perf_logger() override;
  void log_state_enter(const char* state) override;
  void log_state_exit(const char*, utime_t, uint64_t, utime_t) override {}
  void dump_recovery_info(ceph::Formatter*) const override {}
  OstreamTemp get_clog_info() override;
  OstreamTemp get_clog_error() override;
  OstreamTemp get_clog_debug() override;
  epoch_t get_osdmap_epoch() const override { return ps_.get_osdmap_epoch(); }

  // ---- DoutPrefixProvider
  std::ostream& gen_prefix(std::ostream& out) const override;
  CephContext* get_cct() const override;
  unsigned get_subsys() const override;

 private:
  friend struct OsdTest;
  // Run evt on this PG later (never inside a PeeringState call).
  void queue_event(PGPeeringEventRef evt, float delay = 0);

  struct Repop {
    ceph_tid_t tid = 0;
    hobject_t oid;
    osd_reqid_t reqid;
    eversion_t v, lc;
    epoch_t epoch = 0, lpr = 0;
    eversion_t trim_to, committed_to;
    ceph::bufferlist txn_p, txn_d, logbl;  // encoded for replicas
    std::set<pg_shard_t> waiting;
    int result = 0;
    rt::Event done;
    ceph::mono_time started = ceph::mono_clock::now();
    ceph::mono_time local_done, replicas_done;
    ceph::mono_time sent, logged, queued;  // timeline (NVOSD_LAT)
    std::vector<std::pair<pg_shard_t, utime_t>> sent_at;  // per replica (NVOSD_LAT)
    bool reported = false;
    uint64_t size = 0;  // for peer_room_
    std::shared_ptr<LiveOp> op;  // the client op's record, if any: gets our and the replicas' answers
    FanOut* fo = nullptr;  // the waiting execute()'s, while repops_ has us
    // Not a write, but log entries that give up unfound objects; without any, the
    // question whether the others know this message.
    bool gives_up = false;
    LogEntries lost;
  };
  ceph::ref_t<MOSDRepOp> make_repop(const Repop& r, pg_shard_t to);
  ceph::ref_t<MOSDPGUpdateLogMissing> make_give_up(const Repop& r, pg_shard_t to) const;
  std::shared_ptr<Repop> submit_lost(LogEntries entries);
  rt::Task<CommandAnswer> give_up_unfound(std::string mode);
  bool giving_up_ = false;  // it runs
  // (PeeringState has the log, and shows it; ps_ is ours.)
  void lost_entries_added() { point_at_missing(const_cast<PGLog&>(ps_.get_pg_log())); }
  // A backfill target gets a write's transaction only for objects backfill
  // has reached (else only its log entry): as Ceph's should_send_op.
  bool should_send_op(pg_shard_t peer, const hobject_t& oid) const;

  // ---- recovery (recovery.cc)
  // Hand a reply to whoever waits for it, else drop it.
  template <typename M>
  void deliver(ceph::ref_t<M> m);
  void cancel_recovery();
  rt::Task<void> commit(ObjectStore::Transaction t);
  // The same for one that the store may refuse: 0, or -E2BIG or -ENOSPC and
  // nothing is changed.
  rt::Task<int> try_commit(ObjectStore::Transaction t);
  rt::Task<void> recovery_loop();
  rt::Task<void> backfill_loop();
  rt::Task<int> do_recover_object(const hobject_t& oid);
  // OSDs that may have an unfound object, though their logs say nothing of it, and
  // were not asked yet in this interval (unfound.h, not_backfilled()).
  std::set<pg_shard_t> late_sources(const hobject_t& oid) const;
  bool can_recover(const hobject_t& oid) const {
    return !ps_.get_missing_loc().is_unfound(oid) || !late_sources(oid).empty();
  }
  LateAsked late_asked_;
  Reverts reverts_;
  // Of an older copy that is taken back: without the clones whose snapshots were removed and
  // trimmed since. *removed: those. False: it is not known which (as knows_purged()).
  bool drop_purged_clones(std::vector<PushOp>& pushes, std::vector<snapid_t>* removed);
  // Whether we know which snapshots are gone, for oid to go back to an older copy. If not,
  // the monitors are asked, and nothing waits for that: the try is to end, so that others
  // have its turn, and oid is tried again when they have answered.
  bool knows_purged(const hobject_t& oid);
  void ask_purged(const hobject_t& oid);
  rt::Task<void> purged_question();  // one for the PG, until there is an answer or a new interval
  void forget_purged();
  // What the monitors said, until the map has more. Null: not asked yet.
  std::shared_ptr<const interval_set<snapid_t>> purged_snaps_;
  uint64_t snaps_pruned_ = 0;          // how often the map had more
  uint64_t purged_gen_ = 0;            // questions of an earlier interval are dropped
  bool purged_asked_ = false;          // a question is under way
  bool purged_missed_ = false;         // a try ended for want of the answer, since recovery looked
  std::set<hobject_t> purged_waits_;   // the objects that wait for it
  // Recovery stopped with objects unfound, and now there is an OSD to ask.
  void recover_if_found();
  // The log entry that gives oid up, at `need`, is not yet on every OSD of the PG.
  bool being_given_up(eversion_t need) const;
  // Those that a command would give up, and the versions they are missing at.
  std::vector<std::pair<hobject_t, eversion_t>> unfound_objects() const;
  // Nobody is left to ask for them.
  bool all_asked(const std::vector<std::pair<hobject_t, eversion_t>>& unfound) const;
  // If oid is being reverted: tells PeeringState who has the older copy.
  void find_reverted(const hobject_t& oid);
  void find_all_reverted();
  // Says once in an interval which OSDs came back too late, if objects are unfound.
  void say_late();
  std::map<pg_shard_t, LateOsd> late_;
  // What recovery can work on: missing here or on a peer, and not unfound (or an
  // OSD is left to ask).
  std::vector<hobject_t> recoverable_objects() const;
  // The object as pushes: its clones (when a head and with_clones), then
  // itself; one push with "@absent" if we do not have it.
  rt::Task<std::vector<PushOp>> build_pushes(const hobject_t& oid, eversion_t v,
                                             bool with_clones);
  rt::Task<PushOp> build_push(const hobject_t& oid, eversion_t v);
  // The same, for a primary that sends them to a peer, with the object's
  // lock held: a copy of ours that cannot be read is first restored from
  // another shard (with must_exist, one that is not there too). When no
  // shard has a good one, the pushes say so (see push.h).
  rt::Task<std::vector<PushOp>> build_good_pushes(const hobject_t& oid, eversion_t v,
                                                  bool must_exist);
  // *why, if given and it is not done: 0 for want of a good copy, else why the
  // store refused it.
  rt::Task<bool> restore_own_copy(const hobject_t& o, int* why = nullptr);
  // Write pushed objects (replacing ours) into t; *absent if the source
  // did not have the object. If it is not too large for one transaction, that is
  // all, with no wait. Else it is committed in pieces first, under another name
  // (store_pieces), while the PG goes on with others. Then t is what puts it in
  // place, as the PG is by now: queue it at once. Only for kYes; the others leave
  // nothing (kCancelled: the PG changed, touch nothing). *pieces: those names, to
  // remove if t can be refused (remove_pieces).
  // Without room for it in the store it is refused (kNoRoom), after at most the
  // time that a checkpoint takes: nothing waits here for room to come.
  // kNotNow: the object changed meanwhile, or the reservation ended.
  enum class Stored { kYes, kTooLarge, kNotNow, kNoRoom, kCancelled };
  bool owns(const hobject_t& o) const;
  rt::Task<Stored> apply_pushes(const std::vector<PushOp>& pushes, ObjectStore::Transaction& t,
                                bool* absent = nullptr,
                                std::vector<hobject_t>* pieces = nullptr);
  void remove_with_clones(const hobject_t& head, ObjectStore::Transaction& t);
  rt::Task<void> store_push(ceph::ref_t<MOSDPGPush> m);
  void send_push_reply(ceph::ref_t<MOSDPGPush> m);
  bool push_stored(const hobject_t& oid, pg_shard_t peer, const Message& reply);
  // Tells the primary that this backfill target is full, once.
  void backfill_too_full();
  void stop_recovery_if_full();
  // Recovery and backfill coroutines stop at an interval change (gen) or
  // when the PG goes (alive).
  std::shared_ptr<bool> alive_ = std::make_shared<bool>(true);
  uint64_t rec_gen_ = 0;
  Gate gate_;  // where they wait while the cluster's flags hold them back
  bool recovery_runs_ = false;       // recovery_loop(), in this interval
  bool deferring_recovery_ = false;  // it is to stop, for want of room
  // As a backfill target: the bytes that are to come, from the reservation on.
  std::optional<uint64_t> backfill_bytes_;
  uint64_t reservations_ended_ = 0;
  WrittenBytes written_bytes_;  // by the primary's stats, of a repop to the next
  // Until looking again at objects that are left behind: with `toofull` in the
  // PG's state if one of them is for want of room.
  rt::Task<void> pause_recovery(uint64_t toofull);
  std::shared_ptr<rt::Event> pause_;  // set: look again now
  bool recovery_running_ = false, backfill_running_ = false;
  PendingReplies replies_;
  std::map<hobject_t, std::shared_ptr<rt::Event>> recovering_;
  ReadErrors read_errors_;  // logged in this interval
  std::map<pg_shard_t, BackfillReach> backfill_reach_;  // per target
  std::map<pg_shard_t, bool> backfill_degraded_;  // was the PG, while the target was filled in this interval?
  // A backfill target has these objects after its last_backfill now (less than 0: no more). Those
  // up to there PeeringState counts.
  void target_has(pg_shard_t peer, const object_stat_sum_t& more);
  pg_stat_t stats_for(pg_shard_t peer) const;  // to send to it
  Refusals refusals_;                                 // by our peers, and by us

  // ---- scrub (scrub.cc)
  rt::Task<void> scrub_loop(ScrubTurn turn);
  bool may_scrub_now(bool deep) const;  // a periodic one
  void end_scrub_range();  // let the ops go that wait for it
  rt::Task<ScrubMap> build_scrub_map(hobject_t start, hobject_t end, bool deep);
  // version: given when only the data of our copy is bad. auth's must be at
  // it, and only the data is taken.
  rt::Task<int> repair_copy(const hobject_t& o, pg_shard_t auth, pg_shard_t bad,
                            std::optional<uint64_t> version = std::nullopt);
  bool scrub_active_ = false;
  // Those it has passed, with what writes changed since; only while it counts.
  std::optional<ObjectCount> scrub_counts_;
  uint64_t scrub_asked_ = 0;                        // the request's number; 0: none waits
  bool scrub_deep_asked_ = false, scrub_repair_asked_ = false;
  int scrub_tries_ = 0;                             // that ended early since it was asked for
  bool scrub_moved_ = false;                        // another OSD was the primary since one began
  void scrub_stopped(const ScrubTurn& t);           // before its end, by a change of the interval
  void forget_scrub_request() { scrub_asked_ = 0, scrub_deep_asked_ = scrub_repair_asked_ = false; }
  void drop_scrub_request(bool repair, const char* why);
  utime_t scrub_tried_;                             // when one began that did not end; else zero
  hobject_t scrub_begin_, scrub_end_;               // the chunk writes wait for
  std::shared_ptr<rt::Event> scrub_range_done_;     // set: the chunk is done
  bool scrub_draining_ = false;                     // still waiting for the chunk's writes
  uint32_t scrub_requests_ = 0;                     // sent so far (for their tids)
  std::multiset<hobject_t> writes_inflight_;
  void repop_ack(ceph_tid_t tid, pg_shard_t from, eversion_t lcod, bool client_acked = true);
  void reply_repop(const ceph::ref_t<MOSDRepOp>& m, eversion_t lc, bool client_acked = false);
  void cancel_repops();
  eversion_t calc_trim_to();
  // The version up to which that leaves with `num` entries. Never less than before.
  eversion_t trim_to(uint64_t num);
  // Without an entry: only trims.
  void trim_log(eversion_t to, eversion_t committed_to);

  Osd& osd_;
  spg_t pgid_;
  pg_shard_t whoami_;
  ghobject_t pgmeta_oid_;
  PeeringState ps_;
  std::optional<pg_stat_t> pg_stats_;
  int inflight_ = 0;
  int placing_ = 0;  // stores of pushes that have, or may have, an object under another name
  uint64_t renew_gen_ = 0, readable_gen_ = 0;
  bool flush_waiting_ = false;
  bool log_dropped_ = false;  // the log on the disk went, the one in memory did not
  bool deleted_ = false;
  bool said_kept_ = false;  // see do_delete_work()
  StrayOrders stray_orders_;
  bool new_blocklist_ = false;  // a map since the last activate_map() had entries
  std::map<ceph_tid_t, std::shared_ptr<Repop>> repops_;
  ceph_tid_t last_tid_ = 0;
  eversion_t trim_to_;  // as PeeringState's pg_trim_to: never moves back
  std::set<eversion_t> replica_inflight_;  // repops being committed here
  PeerRoom<pg_shard_t> peer_room_;
  Resent<net::Msgr2Conn, hobject_t> resent_;
  HeldCount held_;
  bool said_let_go_ = false;  // in this interval
  // How much may be held, worked out every second (and when the PG gets active), not for each write.
  struct HoldLimit {
    uint64_t usual = 0;     // get_target_pg_log_entries()
    uint64_t entries = 0;   // held at most
    bool sending = false;   // Resent::sending()
    const char* why = nullptr;  // nothing, or less than resent_entries, is held
  } limit_;
  HoldRoom room_sending_{HoldRoom::kSending}, room_maybe_{HoldRoom::kMaybe};
  EntrySize entry_size_;
  uint64_t taken_ = 0;  // of Osd::held_in_all()
  void work_out_limit(bool known);  // HoldRoom::look()
  void count_held();
  void give_back(uint64_t but);
  // Why the log may not be longer than usual now; null: it may.
  const char* short_of_room() const;
  void trim_without_write();
  std::shared_ptr<rt::Event> repop_acked_;  // or a place in the line is free
  void ask_for_room(pg_shard_t peer);
  std::string last_state_;
};

}  // namespace nvosd::osd
