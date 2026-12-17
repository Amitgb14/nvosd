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
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "osd/PGPeeringEvent.h"
#include "osd/PeeringState.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::osd {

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
  LatHist replica;                        // on replicas: repop received->committed
  LatHist sends, store;                   // primary: sending repops; any PG store commit
  LatHist append_log, translate;          // PeeringState::append_log; Ceph txn -> store txn
  // Replication hops (µs): primary, repop sent -> its reply received, and
  // reply received -> handled; replica, repop received -> queued to the
  // store, commit -> reply sent, received -> reply sent.
  LatHist rep_rtt, rep_ack, rep_pre, rep_post, rep_total;
  LatHist rep_decode, rep_stats, rep_append, rep_queue, store_submit;  // replica steps; store's sync part
};
// The slowest writes' timelines (µs from submit), kept per report.
struct SlowWrite {
  double total = 0, sent = 0, logged = 0, queued = 0, local = 0, replicas = 0;
};
extern std::vector<SlowWrite> g_slowest;
extern bool g_lat_enabled;
extern WriteLat g_write_lat;

// Our object attr holding the mtime (an encoded utime_t).
inline constexpr const char* kMtimeAttr = "@mtime";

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
  // Send ctx's messages and commit its transaction.
  void dispatch(PeeringCtx& ctx);

  // The newest stats, for the mgr (primary only).
  std::optional<pg_stat_t> stats() const { return pg_stats_; }
  // Commits of this PG not yet complete (flushes wait for 0).
  int inflight_commits() const { return inflight_; }
  void commit_started() { ++inflight_; }
  void commit_finished();

  // ---- replication, primary side
  // How a write changes the object, for the PG log and stats.
  struct WriteInfo {
    bool existed = false, exists = false;
    uint64_t old_size = 0, new_size = 0;
    uint64_t bytes_written = 0;
    version_t old_user_version = 0;
  };
  // Returned when the write was dropped by an interval change: no reply,
  // the client resends it.
  static constexpr int kCancelled = -ERESTART;
  // Give the write a version and PG log entry, send it to the replicas,
  // then commit it here; complete when every shard has it on disk.
  rt::Task<int> submit_write(const hobject_t& oid, const osd_reqid_t& reqid, utime_t mtime,
                             ObjectStore::Transaction t, const WriteInfo& w, eversion_t* v,
                             version_t* uv);
  // A client op resent with a reqid in our log: wait until that write is
  // on disk everywhere (0), or kCancelled.
  rt::Task<int> wait_for_write(eversion_t v);
  void handle_repop_reply(ceph::ref_t<MOSDRepOpReply> m);
  // A cluster connection to osd was reset: our repops to it may be lost.
  void resend_repops(int osd);
  bool is_missing_anywhere(const hobject_t& oid) const;
  // Print the writes in flight for longer than age (once each).
  void report_slow_writes(ceph::timespan age);

  // ---- replication, replica side
  void handle_repop(ceph::ref_t<MOSDRepOp> m);

  // ---- PeeringListener
  void prepare_write(pg_info_t& info, pg_info_t& last_written_info,
                     PastIntervals& past_intervals, PGLog& pglog, bool dirty_info,
                     bool dirty_big_info, bool need_write_epoch,
                     ObjectStore::Transaction& t) override;
  void scrub_requested(scrub_level_t, scrub_type_t) override {}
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
  void check_recovery_sources(const OSDMapRef&) override {}
  void check_blocklisted_watchers() override {}
  void clear_primary_state() override { trim_to_ = eversion_t(); }
  void on_pool_change() override {}
  void on_role_change() override {}
  void on_change(ObjectStore::Transaction& t) override;
  void on_activate(interval_set<snapid_t>) override {}
  void on_activate_complete() override;
  void on_new_interval() override {}
  Context* on_clean() override { return nullptr; }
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
  void on_active_actmap() override {}
  void on_active_advmap(const OSDMapRef&) override {}
  epoch_t cluster_osdmap_trim_lower_bound() override;
  void on_backfill_reserved() override;
  void on_backfill_suspended() override {}
  void on_recovery_reserved() override;
  void on_recovery_cancelled() override {}
  bool try_reserve_recovery_space(int64_t, int64_t) override { return true; }
  void unreserve_recovery_space() override {}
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
  };
  ceph::ref_t<MOSDRepOp> make_repop(const Repop& r, pg_shard_t to);
  void repop_ack(ceph_tid_t tid, pg_shard_t from, eversion_t lcod);
  void reply_repop(const ceph::ref_t<MOSDRepOp>& m, eversion_t lc);
  void cancel_repops();
  eversion_t calc_trim_to();

  Osd& osd_;
  spg_t pgid_;
  pg_shard_t whoami_;
  ghobject_t pgmeta_oid_;
  PeeringState ps_;
  std::optional<pg_stat_t> pg_stats_;
  int inflight_ = 0;
  uint64_t renew_gen_ = 0, readable_gen_ = 0;
  bool flush_waiting_ = false;
  bool deleted_ = false;
  std::map<ceph_tid_t, std::shared_ptr<Repop>> repops_;
  ceph_tid_t last_tid_ = 0;
  eversion_t trim_to_;  // as PeeringState's pg_trim_to: never moves back
  std::set<eversion_t> replica_inflight_;  // repops being committed here
  std::string last_state_;
};

}  // namespace nvosd::osd
