// The OSD: keeps the OSDMap (and recent maps, on disk), boots into the
// cluster, sends beacons, runs its PGs (Ceph's PeeringState), and executes
// client ops against the store.
//
// One OSD process runs one Osd per core ("shard"), each on its own
// reactor thread with its own PGs, store (a region of the device),
// connections to peers, op locks and watches: nothing on the I/O path is
// shared between cores. A PG belongs to one core (shard_of). A message
// that arrives on a connection served by another core is posted to the
// PG's core; replies are posted back to the connection's core.
//
// Core 0 also does what the OSD does once: the monitor session, receiving
// and storing maps (then handing each new map to every core), boot,
// up_thru, pg_temp, beacons, heartbeats, PG stats for the mgr, and
// accepting connections (each socket is served by one core, chosen by
// the peer's port; our OSD peers pick their port so that a connection
// from core i lands on core i).
#pragma once

#include <atomic>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "common/perf_counters.h"
#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOp.h"
#include "msg/msg_types.h"
#include "net/msgr2.h"
#include "osd/backoff.h"
#include "osd/boot_state.h"
#include "osd/cluster_log.h"
#include "osd/OSDMap.h"
#include "osd/boot_retry.h"
#include "osd/dropped.h"
#include "osd/fence.h"
#include "osd/full_state.h"
#include "osd/health.h"
#include "osd/held.h"
#include "osd/helper.h"
#include "osd/map_builder.h"
#include "osd/map_share.h"
#include "osd/map_store.h"
#include "osd/PGPeeringEvent.h"
#include "osd/mon_session.h"
#include "osd/not_loaded.h"
#include "osd/peers.h"
#include "osd/pg.h"
#include "osd/pg_commits.h"
#include "osd/purged_snaps.h"
#include "osd/push.h"
#include "osd/room_line.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/memory_target.h"
#include "store/store.h"
#include "osd/objclass.h"

class MOSDPGCreate2;

namespace nvosd::osd {

class PG;
class OpCtx;
class ClassHost;
class WatchRegistry;

struct OsdConfig {
  int whoami = -1;
  uuid_d osd_fsid;
  entity_addrvec_t public_addrs;
  double crush_weight = 0.01;  // TiB, as Ceph counts it
  std::string hostname;
  std::string store_path;
  store::StoreOptions store_opts;
  int64_t data_cache_fixed = -1;  // bytes per core; -1: by osd_memory_target
  std::vector<int> cpus;           // of the cores, if they are pinned
  rt::Clock::duration log_wait = LogWait().limit;  // (another one: for tests)
  std::function<void()> on_stop_short = {};  // for tests: instead of the abort
  rt::Clock::duration removal_pause = std::chrono::seconds(5);  // before a removal without room goes on
  bool boot_without_room = false;  // in spite of a note (short_note.h)
  uint32_t cut_one_in = 0;        // Msgr2Server::set_cut_one_in (tests)
  // resent.h: how long a PG waits after an interval change for a client that sends
  // nothing, and the log entries that the PGs of the OSD may hold for them beyond what
  // the logs hold anyway. 0, either: none.
  rt::Clock::duration resent_wait = std::chrono::minutes(2);
  uint64_t resent_entries = 40000;  // 750 bytes of memory each, on the replicas too
};

struct OsdStats {
  uint64_t ops = 0, writes = 0, reads = 0, errors = 0, not_found = 0, misdirected = 0, waited_for_map = 0;
  uint64_t waited_for_pg = 0, dup_ops = 0, fanout_replies = 0, fanout_acks = 0, pipelined = 0, unpipelined_writes = 0, last_unpipelined_flags = 0, snaps_trimmed = 0, recovery_waits = 0;
  uint64_t forwarded = 0;  // messages posted to another core
  uint64_t maps_shared = 0;     // messages with maps to clients whose map was older
  uint64_t failsafe_drops = 0;  // writes dropped: this core's store past the failsafe full ratio
  OsdStats& operator+=(const OsdStats& o);
};

class Osd;

// What the cores of one OSD share. Set up before the cores run; after
// that, only the thread-safe parts are used from more than one core.
struct OsdShared {
  OsdShared(CephContext* cct, OsdConfig cfg, unsigned nshards);
  ~OsdShared();

  // Blocking, before the cores serve: monitor session (posting to core
  // 0's reactor), CRUSH location. Returns 0 or -errno; *err explains.
  int start_mon(rt::Reactor& core0, std::string* err);

  // Watches the cores and their I/O, from before the stores are opened.
  void watch(std::vector<const rt::IoSign*> cores);
  // What a HealthWatch needs of an OSD that has no monitor session yet.
  static HealthWatch::Env watch_alone(CephContext* cct, int whoami);
  // Before the monitor session goes.
  void end_mon();
  static constexpr auto kLastWords = std::chrono::seconds(2);  // how long it waits for the monitors
  // For threads that are not cores: sent at once, with all that waits, also if core 0 hangs.
  // A core uses cluster_log.
  void clog(clog_type prio, const std::string& text);
  // What waits in cluster_log, sent by the session's thread. Any thread, and it does not wait.
  // Each second, and when a session or an answer comes.
  void post_clog();
  // The same here and now. all: see ClusterLog::take().
  void send_clog(bool all);
  // Lets what comes from the session into cluster_log. Nothing is sent before mon_ready():
  // MonSession::fsid() is not known until then, and the monitors drop what has another one.
  void use_mon(std::unique_ptr<MonSession> m);
  void mon_ready();

  // The core that owns a PG (the same on every OSD with as many cores).
  unsigned shard_of(spg_t pgid) const { return shard_of(pgid.pgid); }
  unsigned shard_of(pg_t pgid) const {
    return nshards == 1 ? 0 : (pgid.ps() ^ uint32_t(pgid.pool() * 0x9e3779b1u)) % nshards;
  }

  CephContext* const cct;
  const OsdConfig cfg;
  const unsigned nshards;
  // What the messages of clients may take. (Before all that can hold one.)
  net::ClientBudget client_budget;
  // The log's lines about messages that are not read: of clients, and of other OSDs.
  net::OnceIn say_too_long{std::chrono::seconds(10)}, say_peer_too_long{std::chrono::seconds(10)};
  std::vector<Osd*> shards;              // core i's Osd
  std::unique_ptr<MonSession> mon;       // thread-safe
  std::unique_ptr<HealthWatch> health;   // thread-safe; none in tests
  bool healthy() const { return !health || health->healthy(); }
  bool may_boot() const { return !health || health->may_boot(); }
  // For threads that are not cores: mon, while there is a session.
  std::mutex mon_lock;
  MonSession* mon_up = nullptr;
  std::atomic<epoch_t> epoch{0};         // of core 0's map
  std::unique_ptr<ClassHost> classes;    // thread-safe
  HbStamps hb;                           // thread-safe
  net::InSessions sessions;              // our peers', thread-safe
  PerfCounters* perf_osd = nullptr;      // thread-safe (atomic counters)
  PerfCounters* perf_rs = nullptr;
  std::atomic<int> total_pgs{0};
  HeldInAll held;                        // OsdConfig::resent_entries is the limit
  store::MemoryTarget memory;

  // Every second each core reports here what core 0 sends for the OSD:
  // its primary PGs' stats (for the mgr), last_epoch_clean (beacons) and
  // its store's space.
  struct CoreReport {
    std::map<pg_t, pg_stat_t> pg_stat;
    std::vector<pg_t> primary_pgs;
    epoch_t min_lec = 0;  // 0: no primary PGs
    store::StoreStats store;
    unsigned pgs = 0;
    std::set<int64_t> unsplit;  // pools, see is_unsplit()
    bool room = true;  // for usual writes, see Osd::has_usual_room()
    bool valid = false;
  };
  std::mutex report_lock;
  std::vector<CoreReport> reports;

  // Client connections by global id, for fan-out acks (net/fanout.h).
  void register_client(const std::shared_ptr<net::Msgr2Conn>& c);
  std::shared_ptr<net::Msgr2Conn> client_conn(uint64_t global_id);
  std::mutex clients_lock;
  std::unordered_map<uint64_t, std::weak_ptr<net::Msgr2Conn>> clients;
  std::atomic<uint64_t> reads_repaired{0};  // objects written again for a client's read
  ClusterLog cluster_log;                   // thread-safe
  std::mutex clog_send_lock;                // from take() until it is sent: they go in their order
  std::atomic<bool> clog_ready{false};      // see mon_ready()
  std::atomic<bool> clog_posted{false};     // post_clog()'s is not done yet
  ClogSink clog_sink{cluster_log, false}, clog_results{cluster_log, true};
  // A core dropped a write for want of room: the clients wait for the full flag
  // to come and go, so the monitors must hear of it, also if there is room again
  // by the next report.
  // This is the epoch of the core's map then (0: none). See FullReport.
  std::atomic<epoch_t> was_full{0};
  std::atomic<int> short_cores{0};  // whose store has a note that keeps the OSD down (short_note.h)
  NotLoaded not_loaded;             // thread-safe; the OSD does not boot with any, nor before all cores have loaded
  // Makes the maps, and frees old ones. (Last: it ends first.)
  Helper helper;
};

class Osd {
 public:
  using ClientBackoffs = Backoffs<net::Msgr2Conn, spg_t, hobject_t>;
  Osd(OsdShared& sh, unsigned shard, rt::Reactor& reactor);
  ~Osd();

  // On the core's reactor, first: mount the core's store (fails if
  // another process has it); core 0 also loads our stored maps. Before we
  // say anything to the cluster.
  rt::Task<int> mount(std::string* err);
  // On the core's reactor, after every core mounted: core 0's stored maps.
  void set_maps(const std::map<epoch_t, OSDMapRef>& maps);
  const std::map<epoch_t, OSDMapRef>& maps() const { return maps_; }
  // On the core's reactor, after OsdShared::start_mon: our server and
  // peer connections.
  void start();
  // Core 0, on its reactor, after every core's start() and before run(): if a
  // stored map is damaged, the maps from there on, from the monitors. PGs may be
  // at those epochs, so none is loaded without. Returns 0 or -errno.
  rt::Task<int> refetch_maps(std::string* err);
  // On the core's reactor: load PGs, (core 0: boot, and accept on
  // listener), run until stop().
  void run(net::TcpListener* listener);
  // Core 0, on its reactor: tell the monitor we go down.
  rt::Task<void> mark_down();
  // On the core's reactor: stop the PGs, close the store.
  rt::Task<void> stop();
  // Run fn on this core's reactor (any thread).
  // From another core: with the others it posts to this one in its round.
  void post(std::function<void()> fn) { reactor_.post_batched(std::move(fn)); }
  // Into this core's queue before returning (after what this thread's core
  // has handed it).
  void post_at_once(std::function<void()> fn) { reactor_.post(std::move(fn)); }
  unsigned shard() const { return shard_; }

  bool is_up() const { return up_; }
  epoch_t epoch() const { return map_ ? map_->get_epoch() : 0; }
  const OsdStats& stats() const { return stats_; }
  // Whether the PG logs may be longer than usual: not when this store is short of room.
  bool logs_may_grow() const;
  // How long a client is waited for that may send writes again; 0: not at all.
  rt::Clock::duration resent_wait() const { return cfg_.resent_entries ? cfg_.resent_wait : rt::Clock::duration(0); }
  // The log entries that all PGs hold for that, and how many they may.
  HeldInAll& held_in_all() { return sh_.held; }
  uint64_t resent_entries() const { return cfg_.resent_entries; }
  // The share of the room here that a PG has (peer_room.h); 0 while a PG log waits for room.
  uint64_t log_share() const;
  // A client still has to keep a write of its that was dropped: it was told to, or we had no room.
  bool still_kept(spg_t pgid, const std::shared_ptr<net::Msgr2Conn>& c, const hobject_t& head, ceph_tid_t tid) const {
    const auto d = dropped_.find(pgid);
    return backoffs_.blocks(c.get(), pgid, head) || (d != dropped_.end() && d->second.marked(head, c, tid));
  }
  // Another copy of a client's op waits or runs here.
  bool has_another_copy(const MOSDOp& op) const { return op.get_retry_attempt() && accepted_.has_another(op); }
  // By its ops: the message's flags do not say it of a class call.
  bool writes(const MOSDOp& op) const;
  bool refuses(const net::Msgr2Conn& c) const { return c.fence && map_ && c.fence->listed(*map_); }
  // By its map of epoch e a client holds back writes to the PG.
  bool pauses_writes(spg_t pgid, epoch_t e) const;
  size_t pg_count() const { return pgs_.size(); }

  // ---- services for PGs (on the reactor)
  CephContext* cct() const { return cct_; }
  rt::Reactor& reactor() { return reactor_; }
  int whoami() const { return cfg_.whoami; }
  Peers& peers() { return *peers_; }
  HbStamps& hb() { return sh_.hb; }
  WatchRegistry& watches() { return *watches_; }
  // The core running on this thread.
  static Osd& current();
  // Heartbeat peers for owner (a PG): kept by core 0.
  void set_hb_peers(uint64_t owner, std::set<int> peers);
  store::Store& store() { return *store_; }
  RoomLine& room_line() { return room_line_; }
  PiecesTurn& pieces_turn() { return pieces_turn_; }  // for store_pieces()
  // The room this core's store has for one PG's writes, for a repop's reply.
  // *behind_log: a PG log is written or waits, so it may be more soon.
  int32_t room_result(spg_t pgid, bool* behind_log = nullptr);
  // A PG log is written in this core's store, or waits for room there.
  bool log_needs_room() const { return store_->staged_left() > 0 || pg_commits_.short_of_room(); }
  // Or has just been: the store may look full because of it.
  bool log_here() const { return log_needs_room() || store_->log_settles(); }
  // The bytes that everything but those writes leaves free in this core's store: our
  // own clients' and what recovery and repair bring. With what PG logs take that are written
  // or wait. quick: or some more.
  uint64_t leave_free(bool quick = false);
  // With `more` bytes, and what the backfills that have a reservation will
  // bring, is this core's store past the map's backfillfull ratio?
  bool backfill_full(uint64_t more) const;
  void send_to_osd(int osd, ceph::ref_t<Message> m);
  // A replica's fan-out ack of a write to its client (any core). False if
  // the client has no connection to us.
  bool ack_client(const osd_reqid_t& reqid, eversion_t v);
  void send_to_mon(Message* m);  // takes the reference
  // Run evt on the PG later (after delay seconds); creates the PG if evt
  // carries create info. Waits for our map to reach the event's epoch.
  void queue_pg_event(spg_t pgid, PGPeeringEventRef evt, float delay = 0);
  bool has_pool(int64_t pool) const { return map_ && map_->have_pg_pool(pool); }  // in the newest map
  rt::Clock::duration removal_pause() const { return cfg_.removal_pause; }
  PgCommits pg_commits_;
  // Commit a PG's transaction; runs its on-commit callbacks when durable.
  // refused: called, instead of an abort, when the store does not take t for its
  // size (-E2BIG) or for want of space (-ENOSPC). It says so before it changes
  // anything. Only for a transaction that nothing else depends on.
  // need: what room_for_write() found it needs, if it was asked.
  // peering: a PG log that finds no space waits for it (LogWait).
  void queue_transaction(PG& pg, ObjectStore::Transaction&& t, std::function<void(int)> refused = {},
                         const store::Need* need = nullptr, bool peering = false,
                         std::shared_ptr<store::CommitTrack> track = nullptr);
  // The slowest ops of this core (op_history.h). Null while osd_enable_op_tracker is off.
  std::shared_ptr<OpHistory> tracker() const { return history_->options().enabled ? history_ : nullptr; }
  // When a message came, by our clock. (Its stamp is the real one's. If that was set back, what comes in the next
  // second looks old, as in ceph-osd.)
  OpEvents::Time received(utime_t stamp) const {
    if (stamp.is_zero()) return OpEvents::Time::max();  // (not from a connection: now)
    return OpEvents::Time(std::chrono::nanoseconds(int64_t(stamp.to_nsec()) - real_ahead_));
  }
  std::shared_ptr<ReplicaOp> track_replica(const MOSDRepOp& m);
  void want_pg_temp(pg_t pgid, const std::vector<int>& acting);
  void clear_want_pg_temp(pg_t pgid);
  void remove_pg(spg_t pgid);
  PG* find_pg(spg_t pgid) {
    auto it = pgs_.find(pgid);
    return it == pgs_.end() ? nullptr : it->second.get();
  }
  // The per-object op lock (client ops, recovery, backfill, snap trim).
  // Per-object ordering. One op at a time builds its transaction on an
  // object (lock). A pure write lets the next op in once its transaction is
  // in the store's index, and commits (on disk here and on the replicas)
  // in the background, counted in `committing`: writes to one object
  // pipeline. Anything that reads the object's data (reads, writes that
  // read or call a class, recovery, backfill, snap trim) also waits until
  // no write is committing (drained): what it reads is on disk everywhere.
  static constexpr int kPipelineDepth = 4;  // pipelined writes committing per object
  struct ObjLock {
    rt::Mutex m;
    int committing = 0;
    int wait_limit = 0;            // ...for committing <= wait_limit
    rt::Event* drained = nullptr;  // the lock holder waiting for room
    bool idle() const { return m.idle() && committing == 0; }
  };
  rt::Task<ObjLock*> lock_obj(const hobject_t& oid, bool drain);
  void unlock_obj(const hobject_t& oid, ObjLock* l);
  void commit_done(const hobject_t& oid, ObjLock* l);  // a pipelined write finished
  rt::Task<void> lock_object(const hobject_t& oid);  // lock_obj(oid, true)
  void unlock_object(const hobject_t& oid);
  // Run fn on the reactor after delay seconds (unless we stop).
  void after(float delay, std::function<void()> fn);
  // A missing object can be tried again: at once, if somebody waits for it.
  void recover_if_waited_for(spg_t pgid, const hobject_t& oid);
  // The object, which no OSD of the PG misses, is a whiteout without clones: a logged delete.
  // (If we stop before that, the next scrub or trim of the PG does it.)
  rt::Task<void> remove_whiteout(spg_t pgid, hobject_t oid);
  rt::Task<void> remove_whiteouts(spg_t pgid, std::vector<hobject_t> oids);  // one after another
  void pg_interval_change(spg_t pgid);
  // The PG's map has new blocklist entries: their watches go.
  void drop_blocklisted_watchers(const PG& pg);
  // Run the ops held for the PG, for one object of it that is recovered, or for
  // those of a chunk that is scrubbed.
  void pg_readable(spg_t pgid);
  void object_readable(spg_t pgid, const hobject_t& oid);
  // result: of a longer work, as the sum of a scrub: never left out for the messages before it.
  ClogSink& clog_sink(bool result = false) { return result ? sh_.clog_results : sh_.clog_sink; }
  uint64_t next_scrub_request() { return ++scrubs_asked_; }
  // To the operator who asked for it.
  void say_not_scrubbed(spg_t pgid, bool repair, const char* why);
  void chunk_scrubbed(spg_t pgid, const hobject_t& begin, const hobject_t& end);
  // The snapshots of the pool that all PGs had trimmed by our map's epoch: the monitors know
  // them. Null: they do not answer.
  rt::Task<std::shared_ptr<const PurgedSnaps::Set>> purged_snaps(int64_t pool);
  // Ask the monitors to raise our up_thru to want (MOSDAlive).
  void send_alive(epoch_t want);
  epoch_t trim_lower_bound() const { return trim_lower_bound_; }
  unsigned num_pgs() const { return std::max(1, sh_.total_pgs.load(std::memory_order_relaxed)); }
  PerfCounters& perf_osd() { return *sh_.perf_osd; }
  PerfCounters& perf_rs() { return *sh_.perf_rs; }

 private:
  friend struct OsdShared;
  friend struct OsdTest;
  Osd& core(unsigned i) { return *sh_.shards[i]; }
  Osd& core0() { return core(0); }
  // Maps. Core 0 receives, stores and hands out every map; each core
  // applies them to its PGs (apply_maps) in order.
  void handle_mon_message(ceph::ref_t<Message> m);
  // Core 0, a new session with the monitors: say again what they may not have got.
  void on_mon_session();
  rt::Task<void> process_maps();
  void ask_full(epoch_t e);
  [[noreturn]] void no_map_stored(epoch_t first, epoch_t last, int r);
  void hold_maps(ceph::ref_t<MOSDMap> m);
  // An op came with an older map (map_share.h); core 0 sends the maps after `since`.
  void share_maps(const std::shared_ptr<net::Msgr2Conn>& c, epoch_t sent);
  rt::Task<void> send_maps(std::shared_ptr<net::Msgr2Conn> c, epoch_t since);
  rt::Task<ceph::ref_t<MOSDMap>> maps_after(epoch_t since);
  rt::Task<int> store_full(ceph::ref_t<MOSDMap> m, epoch_t newest, ceph::bufferlist ours);
  // Core 0: there are maps up to e that we need. They are asked for until they are here.
  void need_maps(epoch_t e);
  void catch_up();
  struct UpState {
    bool up = false;
    epoch_t up_epoch = 0;
    epoch_t trim_lower_bound = 1;
  };
  void apply_maps(std::vector<OSDMapRef> maps, UpState st);
  void update_up(const OSDMap& m);
  void after_map_core0();
  // One of those in memory: see maps_.
  OSDMapRef get_map(epoch_t e) const;
  void note_epoch(const OSDMap& m);
  void let_maps_go();  // also each second
  // A PG made here starts with the map of the epoch that the message names, and goes through all
  // that follow. A notify or the monitors name their newest, a primary's log the one in which it
  // began to peer, long ago if another OSD did not answer. But it has asked us about the PG
  // before, and said since when the interval is: from there on it may ask.
  void may_ask(const MQuery& q);
  epoch_t oldest_asked_for();
  int primary_of(spg_t pgid) const;
  // If the primary itself hung, its question comes late, and the maps may have gone. It waits for our
  // answer to its log until a new interval: the operator hears of it, once for each.
  void say_not_made(spg_t pgid, const PGPeeringEvent& evt);
  void send_boot();
  rt::Task<void> purged_loop();     // core 0: while the monitors are asked for purged snapshots
  rt::Task<void> boot_loop();       // core 0: until we are up, and when we no longer are
  rt::Task<void> beacon_loop();
  rt::Task<void> pg_summary_loop();
  rt::Task<void> stats_loop();      // core 0: the OSD's
  void send_full_state(double used, bool room, nvosd::FullReport* report);
  // Whether this core's store has room for usual writes. If not, the OSD is full.
  bool has_usual_room() const;
  // Says once, and again when it has become much worse, that the PGs take a large part of the store.
  void say_room_lost();
  double room_end_said_ = 1;
  bool shares_said_ = false;  // that a PG log waits for more than the store holds
  Promises<spg_t> promises_;
  void say_full();  // the clients wait for the map to show it: OsdShared::was_full
  rt::Task<void> memory_loop();
  rt::Task<void> report_loop();     // every core: its CoreReport
  std::set<int64_t> unsplit_pools() const;
  rt::Task<void> purge_pool(int64_t pool);
  rt::Task<void> purge_pools_once_loaded(std::set<int64_t> pools);
  static bool pool_deleted(const OSDMap* m, int64_t pool);  // it says so (pool ids are never reused)
  bool pool_deleted(int64_t pool) const { return pool_deleted(map_.get(), pool); }

  // PGs.
  void load_pgs();
  void handle_pg_create(ceph::ref_t<MOSDPGCreate2> m);
  // op: its record, if it has waited for a map.
  void handle_repop(ceph::ref_t<MOSDRepOp> m, std::shared_ptr<ReplicaOp> op = nullptr);
  void handle_recovery_msg(ceph::ref_t<Message> m);
  // `ceph pg <id> ...`, `ceph tell <id> ...` (commands.h).
  void handle_command(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MCommand> m);
  void dump_ops_of_all(HistoryDump how, std::string format, std::function<void(int, const std::string&, ceph::bufferlist)> answer);
  void look_at_history_options();  // at the start, and every second
  using AnswerFn = std::function<void(int r, const std::string& text)>;
  rt::Task<void> run_pg_command(spg_t pgid, std::string mode, AnswerFn answer);
  // PGs shared with other kinds of OSD (mixed_pg.h): true if m, to or from
  // peer, is to be dropped (and says so in the cluster log).
  bool refuse_mixed(int peer, const Message& m);
  void report_mixed(pg_t pgid, int peer);
  void handle_pg_remove(spg_t pgid, int from, epoch_t e);
  void handle_peering_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  void run_pg_event(spg_t pgid, PGPeeringEventRef evt);
  PG* create_pg(const PGCreateInfo& ci);
  void send_pg_temp();
  // Run fn once our map reaches epoch e. op, conn: a client's op that fn runs.
  void wait_for_map(epoch_t e, std::function<void()> fn, ceph::ref_t<MOSDOp> op = nullptr,
                    std::shared_ptr<net::Msgr2Conn> conn = nullptr);
  // Any core: there is a map e, or will be; see to it that we get it.
  void want_map(epoch_t e);

  // Messages. handle_message runs on the connection's core and passes
  // the message to the core of its PG (or core 0), where
  // handle_local runs it.
  void handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  void handle_local(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  // Which core runs m: -1 for every core's part of it (MOSDPGRemove).
  int target_core(Message& m) const;
  void place_conn(int fd, const entity_addr_t& peer);
  bool from_peer_osd(const net::Msgr2Conn& c, const Message& m) const;
  // accepted, seq: null and 0 when the op comes, and what it got then each time
  // it is dispatched again, or waits.
  void dispatch_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op,
                   std::shared_ptr<AcceptedOp> accepted = nullptr, uint64_t seq = 0);
  // Answer an op that has not begun with an error.
  void refuse_op(net::Msgr2Conn& c, MOSDOp& op, int r, const char* why);
  // Are we the primary of the PG in our map? *spg: its shard here.
  bool is_primary_of(pg_t pgid, spg_t* spg) const;
  static bool serves(PG* pg);

  // Limits for clients (docs/DESIGN.md, "Limits").
  void update_client_limits();
  // The op has to wait, for the PG (oid null), for the object, or for a map
  // (else 0). True if it need not be held, as its client keeps it (backoff.h).
  bool back_off(const std::shared_ptr<net::Msgr2Conn>& c, const MOSDOp& op, const hobject_t* oid,
                epoch_t map = 0);
  void handle_backoff_ack(const std::shared_ptr<net::Msgr2Conn>& c, const MOSDBackoff& m);
  void send_unblock(const ClientBackoffs::Backoff& b);
  static bool can_keep_ops(const net::Msgr2Conn& c);
  bool tell_to_wait(std::shared_ptr<net::Msgr2Conn> c, spg_t pgid, hobject_t head, const hobject_t* oid,
                    epoch_t map);
  void hand_back_held();
  // oid: null for all of the PG.
  void release_backoffs(spg_t pgid, const hobject_t* oid);
  void release_all_backoffs();
  void release_backoffs_soon(spg_t pgid, const hobject_t* oid = nullptr);
  void client_closed(const std::shared_ptr<net::Msgr2Conn>& c);
  // Forget the held ops for which gone(conn, op) is true.
  template <typename F>
  void drop_held(F gone);

  // The flags of an object class's method (op_caps.h).
  int method_flags(const std::string& cls, const std::string& method, bool* allowed) const;
  rt::Task<void> execute(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op,
                         std::shared_ptr<AcceptedOp> accepted, uint64_t seq);
  // What do_ops leaves for submit_write: the object transaction, how it
  // changes the object, and the object's user version (for reads).
  struct WriteOut {
    bool writes = false;
    ObjectStore::Transaction t;
    PG::WriteInfo info;
    uint64_t user_version = 0;
    OSDMapRef map;              // the map ctx was made with
    std::unique_ptr<OpCtx> ctx; // the object view, and the message's watch effects
  };
  // Waits for what checkpoints free, and for the writes on their way to the
  // replicas. *need: for submit_write().
  // dropped: what becomes of it without room (PeerRoom::check()).
  enum class Room { kYes, kNoneHere, kNoPeer, kTooLarge };
  void log_no_room(PG* pg, const hobject_t& oid, uint64_t need, bool here, bool dropped);
  NowAndThen no_room_said_;
  rt::Task<Room> room_for_write(spg_t spg, epoch_t interval, hobject_t oid, ObjectStore::Transaction& t,
                                bool dropped, rt::Clock::time_point came, store::Need* need, LiveOp* record = nullptr);
  // pg: only until the first wait. may_write: by its ops and class methods (check_op_caps()).
  rt::Task<int> do_ops(PG& pg, MOSDOp& op, std::shared_ptr<net::Msgr2Conn> conn, bool may_write,
                       WriteOut* out);

  OsdShared& sh_;
  const unsigned shard_;
  CephContext* cct_;
  const OsdConfig& cfg_;
  rt::Reactor& reactor_;
  MonSession* mon_ = nullptr;  // sh_.mon
  std::unique_ptr<net::Msgr2Server> server_;
  std::unique_ptr<store::Store> store_;
  RoomLine room_line_;  // what waits for room in this core's store
  PiecesTurn pieces_turn_;
  std::unique_ptr<Peers> peers_;
  OSDMapRef map_;
  // Decoded, without a gap (but what the monitors lack): the newest osd_map_cache_size; those that
  // were the newest within maps_stay_ (what was sent to an OSD that hung names old ones); and those that a
  // PG that is to be made here may ask for. At most all that the store has, as until the PGs are loaded.
  std::map<epoch_t, OSDMapRef> maps_;
  // Longer than mon_osd_report_timeout (15 minutes): a primary that hung so long is down by then, and
  // a new interval has begun.
  rt::Clock::duration maps_stay_ = std::chrono::minutes(20);
  struct Asked {
    epoch_t from;
    int osd;  // the primary that asked
  };
  std::map<spg_t, Asked> may_ask_;  // PGs that are not here, by may_ask()
  std::map<spg_t, epoch_t> said_not_made_;  // the interval, by say_not_made()
  // For the last MapStore::kKept: what of a map is needed when it is no longer in memory.
  struct FullIn {
    bool all = false;             // the cluster's full flag
    std::vector<int64_t> pools;   // those with their own
    rt::Clock::time_point came;
    bool has(int64_t pool) const { return all || std::find(pools.begin(), pools.end(), pool) != pools.end(); }
  };
  std::map<epoch_t, FullIn> epochs_;
  bool pgs_loaded_ = false;
  void say_not_loaded();
  bool is_left_over(spg_t pgid, const store::OnodeRef& on, unsigned pg_num) const;
  // Core 0. With a PG that could not be loaded the maps stay as they are, in the store and for the PGs, as if the
  // OSD did not run: a later start asks the monitors for all that came since. Newer ones are only looked at, for
  // whether the PG's pool is deleted.
  bool holds_maps() const { return pgs_loaded_ && !sh_.not_loaded.loading() && !sh_.not_loaded.all_loaded(); }
  rt::Task<void> look_ahead(ceph::ref_t<MOSDMap> m);
  void ask_ahead();
  OSDMapRef ahead_;            // the newest that we have looked at
  epoch_t ahead_last_ = 0;     // the monitors have sent this one
  bool ahead_timer_ = false;
  epoch_t ahead_said_ = 0;     // the log has that what follows this one does not come
  void forget_not_loaded();  // those in our store whose pool is deleted by now
  std::deque<ceph::ref_t<MOSDMap>> map_queue_;
  PurgedSnaps purged_{[this](epoch_t after, epoch_t last) {  // core 0
    if (!mon_) return;
    auto m = new MMonGetPurgedSnaps(after, last);
    m->version = last;  // a monitor that is behind answers once it has that map
    mon_->send(m);
  }};
  bool purged_loop_ = false;
  bool map_busy_ = false;
  bool map_helping_ = false;      // the helper has a message of ours
  std::unique_ptr<MapStore> map_store_;  // core 0
  // The newest incrementals: after each map all clients ask for the same ones. Core 0.
  static constexpr size_t kNewestIncs = 40;  // as osd_map_message_max
  std::map<epoch_t, ceph::bufferlist> newest_incs_;
  MapBuilder builder_;            // core 0; used on the helper
  epoch_t want_full_ = 0;         // asked for: no incremental is used for it
  uint64_t full_asked_ = 0;
  // Maps that came while we wait for that one, for after it; past so many bytes
  // they are dropped, and asked for again.
  std::deque<ceph::ref_t<MOSDMap>> maps_held_;
  uint64_t maps_held_bytes_ = 0, maps_held_max_ = 32 << 20;
  epoch_t maps_needed_ = 0;       // see need_maps()
  bool maps_lost_ = false;        // the monitors sent maps after ours that we do not have
  bool maps_timer_ = false;
  int maps_tries_ = 0;            // without a new map
  std::optional<epoch_t> maps_asked_from_;  // the last time that they were to send again
  rt::Clock::duration map_retry_ = std::chrono::seconds(5);
  epoch_t their_full_ = 0;        // asked for, to be stored: see store_full()
  epoch_t refetch_from_ = 0, refetch_to_ = 0;  // see refetch_maps(); 0: nothing is damaged
  epoch_t refetched_to_ = 0;                   // what it asked for: before run() no more is taken
  rt::Clock::duration refetch_timeout_ = std::chrono::seconds(60);  // without a new map
  epoch_t trim_lower_bound_ = 1;
  BootState boot_;        // core 0
  BootRetry boot_retry_;  // core 0
  bool up_ = false;
  bool stopping_ = false;
  // A transaction of a PG on its way to the store.
  struct PgTxn;
  void txn_done(PgTxn& t, int r);
  LogWait log_wait(spg_t pgid, std::optional<LogNeed>* need);
  // No room for its log, for too long: stops the OSD.
  rt::Task<int> remove_from_full(spg_t pgid, store::Txn t);
  rt::Task<void> stop_short(spg_t pgid, std::optional<LogNeed> need);
  rt::Task<void> room_loop();  // while a note of that holds (short_note.h)
  bool short_ = false;         // it did when we started
  std::map<spg_t, LogNeed> had_room_;  // the logs that it was for, once there was room by it
  bool may_boot() const;       // core 0: the disk answers, there is room, and all PGs are loaded
  epoch_t up_epoch_ = 0;
  std::map<pg_t, rt::Clock::time_point> mixed_reported_;  // when last
  epoch_t last_pg_create_epoch_ = 0;
  epoch_t up_thru_wanted_ = 0;
  OsdStats stats_;
  std::unique_ptr<WatchRegistry> watches_;
  rt::Task<void> watch_sweep_loop();
  rt::Task<void> snap_trim_loop();
  rt::Task<void> scrub_sched_loop();
  void handle_scrub_request(spg_t pgid, epoch_t e, bool deep, bool repair);
  bool start_next_scrub(utime_t now);  // false: none waits, or one runs
  uint64_t scrubs_asked_ = 0;          // so far, for PGs of this core
  uint32_t requests_in_a_row_ = 0;     // that began since the last periodic one
  rt::Task<bool> trim_pg(spg_t pgid, const interval_set<snapid_t>& to_trim);
  // Of one object: its clones that only these snapshots need, and its head if that is a whiteout
  // with no clone left. 0, or -EAGAIN: not now, as go_on() is false or a scrub reads it; or as
  // PG::submit_write(). *damaged: nothing was changed, as its version cannot be read.
  rt::Task<int> trim_object(spg_t pgid, const hobject_t& head, const interval_set<snapid_t>& to_trim,
                            std::function<bool()> go_on, bool* damaged);
  std::map<spg_t, rt::Clock::time_point> trim_later_;  // held up by damaged objects, until then
  uint64_t trim_tid_ = 0;

  std::map<spg_t, std::unique_ptr<PG>> pgs_;
  // What came for a PG that is deleted(), until remove_pg() has erased it.
  std::map<spg_t, std::vector<PGPeeringEventRef>> after_removal_;
  struct MapWait {
    std::function<void()> fn;
    ceph::ref_t<MOSDOp> op;                // if it is a client's
    std::shared_ptr<net::Msgr2Conn> conn;  // the client's
  };
  ReplicaOps replica_ops_;  // (some are in waiting_for_map_: that goes first)
  std::multimap<epoch_t, MapWait> waiting_for_map_;
  const std::shared_ptr<OpHistory> history_ = std::make_shared<OpHistory>();
  int64_t real_ahead_ = 0;  // the real clock less ours, in ns
  AcceptedOps accepted_;
  std::map<pg_t, std::vector<int>> pg_temp_wanted_;
  bool pg_temp_dirty_ = false;

  // Client ops waiting for their PG to become active, or for an object; and
  // which run now.
  struct HeldOp {
    uint64_t seq;
    std::shared_ptr<net::Msgr2Conn> conn;
    ceph::ref_t<MOSDOp> op;
    std::shared_ptr<AcceptedOp> accepted;
  };
  uint64_t last_op_seq_ = 0;
  std::map<spg_t, HeldOps<hobject_t, HeldOp>> held_;
  void tell_held_of_map(const HeldOps<hobject_t, HeldOp>& held);
  // While apply_maps() goes through them: whom to tell at its end, and the newest map that each has.
  bool maps_come_ = false;
  std::map<std::shared_ptr<net::Msgr2Conn>, epoch_t> behind_;
  ClientBackoffs backoffs_;
  RecoveryLoops<std::pair<spg_t, hobject_t>> recovery_loops_;  // recover_held()
  RecoveryTurns recovery_turns_;
  std::set<spg_t> release_pgs_;  // to look at in the posted function
  std::set<std::pair<spg_t, hobject_t>> release_objects_;
  bool release_posted_ = false;
  template <typename Take>
  void run_held(spg_t pgid, Take take);
  // Writes dropped for want of room that are not back: later ones must not pass.
  std::map<spg_t, DroppedWrites<hobject_t, net::Msgr2Conn>> dropped_;  // none empty
  void drop_write(spg_t pgid, const hobject_t& oid, const std::shared_ptr<net::Msgr2Conn>& c, const MOSDOp& op);
  // False: it must be dropped. Under the object's lock.
  bool may_run_after_dropped(spg_t pgid, const hobject_t& oid, const std::shared_ptr<net::Msgr2Conn>& c,
                             const MOSDOp& op);
  // Recover an object that ops are held for, and run them.
  rt::Task<void> recover_held(spg_t pgid, hobject_t oid, uint64_t loop);
  bool waited_for(spg_t pgid, const hobject_t& oid) const;
  void recover_for_clients(spg_t pgid, const hobject_t& oid, bool first);
  // One op at a time per object, in arrival order.
  std::map<hobject_t, std::unique_ptr<ObjLock>> object_locks_;
};

}  // namespace nvosd::osd
