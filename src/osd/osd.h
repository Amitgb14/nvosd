// The OSD: keeps the OSDMap (and recent maps, on disk), boots into the
// cluster, sends beacons, runs its PGs (Ceph's PeeringState), and executes
// client ops against the store.
#pragma once

#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "common/perf_counters.h"
#include "messages/MOSDOp.h"
#include "msg/msg_types.h"
#include "net/msgr2.h"
#include "osd/OSDMap.h"
#include "osd/PGPeeringEvent.h"
#include "osd/mon_session.h"
#include "osd/peers.h"
#include "osd/pg.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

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
};

struct OsdStats {
  uint64_t ops = 0, writes = 0, reads = 0, errors = 0, misdirected = 0, waited_for_map = 0;
  uint64_t waited_for_pg = 0, dup_ops = 0, snaps_trimmed = 0, recovery_waits = 0;
};

class Osd {
 public:
  Osd(CephContext* cct, OsdConfig cfg, rt::Reactor& reactor);
  ~Osd();

  // On the reactor, first: mount the store (fails if another process has
  // it) and load our stored maps, before we say anything to the cluster.
  rt::Task<int> mount(std::string* err);
  // Blocking, before the reactor serves: monitor session, CRUSH location.
  // Returns 0 or -errno; *err explains.
  int start(std::string* err);
  // On the reactor: load PGs, boot, serve until stop().
  rt::Task<void> run(net::TcpListener& listener);
  // On the reactor: tell the monitor we go down, close the store.
  rt::Task<void> stop();

  bool is_up() const { return up_; }
  epoch_t epoch() const { return map_ ? map_->get_epoch() : 0; }
  const OsdStats& stats() const { return stats_; }
  size_t pg_count() const { return pgs_.size(); }

  // ---- services for PGs (on the reactor)
  CephContext* cct() const { return cct_; }
  rt::Reactor& reactor() { return reactor_; }
  int whoami() const { return cfg_.whoami; }
  Peers& peers() { return *peers_; }
  store::Store& store() { return *store_; }
  void send_to_osd(int osd, ceph::ref_t<Message> m);
  void send_to_mon(Message* m);  // takes the reference
  // Run evt on the PG later (after delay seconds); creates the PG if evt
  // carries create info. Waits for our map to reach the event's epoch.
  void queue_pg_event(spg_t pgid, PGPeeringEventRef evt, float delay = 0);
  // Commit a PG's transaction; runs its on-commit callbacks when durable.
  void queue_transaction(PG& pg, ObjectStore::Transaction&& t);
  void want_pg_temp(pg_t pgid, const std::vector<int>& acting);
  void clear_want_pg_temp(pg_t pgid);
  void remove_pg(spg_t pgid);
  PG* find_pg(spg_t pgid) {
    auto it = pgs_.find(pgid);
    return it == pgs_.end() ? nullptr : it->second.get();
  }
  // The per-object op lock (client ops, recovery, backfill, snap trim).
  rt::Task<void> lock_object(const hobject_t& oid);
  void unlock_object(const hobject_t& oid);
  // Run fn on the reactor after delay seconds (unless we stop).
  void after(float delay, std::function<void()> fn);
  void pg_interval_change(spg_t pgid);
  void pg_readable(spg_t pgid);
  // Ask the monitors to raise our up_thru to want (MOSDAlive).
  void send_alive(epoch_t want);
  epoch_t trim_lower_bound() const { return trim_lower_bound_; }
  unsigned num_pgs() const { return pgs_.size(); }
  PerfCounters& perf_osd() { return *perf_osd_; }
  PerfCounters& perf_rs() { return *perf_rs_; }

 private:
  // Maps.
  void handle_mon_message(ceph::ref_t<Message> m);
  rt::Task<void> process_maps();
  rt::Task<int> store_map(const OSDMap& m);
  void after_map();
  OSDMapRef get_map(epoch_t e) const;
  void send_boot();
  rt::Task<void> beacon_loop();
  rt::Task<void> pg_summary_loop();
  rt::Task<void> stats_loop();
  rt::Task<void> purge_pool(int64_t pool);

  // PGs.
  void load_pgs();
  void handle_pg_create(ceph::ref_t<MOSDPGCreate2> m);
  void handle_repop(ceph::ref_t<MOSDRepOp> m);
  void handle_recovery_msg(ceph::ref_t<Message> m);
  void handle_peering_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  void run_pg_event(spg_t pgid, PGPeeringEventRef evt);
  PG* create_pg(const PGCreateInfo& ci);
  void send_pg_temp();
  // Run fn once our map reaches epoch e.
  void wait_for_map(epoch_t e, std::function<void()> fn);

  // Client ops.
  void handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  bool from_peer_osd(const net::Msgr2Conn& c, const Message& m) const;
  void dispatch_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op);
  rt::Task<void> execute(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op);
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
  rt::Task<int> do_ops(PG& pg, MOSDOp& op, std::shared_ptr<net::Msgr2Conn> conn, WriteOut* out);

  CephContext* cct_;
  OsdConfig cfg_;
  rt::Reactor& reactor_;
  std::unique_ptr<MonSession> mon_;
  std::unique_ptr<net::Msgr2Server> server_;
  std::unique_ptr<store::Store> store_;
  std::unique_ptr<Peers> peers_;
  OSDMapRef map_;
  std::map<epoch_t, OSDMapRef> maps_;  // recent maps (also kept in the store)
  std::deque<ceph::ref_t<MOSDMap>> map_queue_;
  bool map_busy_ = false;
  epoch_t trim_lower_bound_ = 1;
  bool boot_sent_ = false;
  bool up_ = false;
  bool stopping_ = false;
  epoch_t up_epoch_ = 0;
  epoch_t last_pg_create_epoch_ = 0;
  epoch_t up_thru_wanted_ = 0;
  OsdStats stats_;
  std::unique_ptr<ClassHost> classes_;
  std::unique_ptr<WatchRegistry> watches_;
  rt::Task<void> watch_sweep_loop();
  rt::Task<void> snap_trim_loop();
  rt::Task<void> scrub_sched_loop();
  rt::Task<bool> trim_pg(spg_t pgid, const interval_set<snapid_t>& to_trim);
  uint64_t trim_tid_ = 0;

  std::map<spg_t, std::unique_ptr<PG>> pgs_;
  std::multimap<epoch_t, std::function<void()>> waiting_for_map_;
  std::map<pg_t, std::vector<int>> pg_temp_wanted_;
  bool pg_temp_dirty_ = false;
  PerfCounters* perf_osd_ = nullptr;
  PerfCounters* perf_rs_ = nullptr;

  // Client ops waiting for their PG to become active.
  std::map<spg_t, std::vector<std::pair<std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<MOSDOp>>>>
      waiting_for_pg_;
  // One op at a time per object, in arrival order.
  std::map<hobject_t, std::unique_ptr<rt::Mutex>> object_locks_;
};

}  // namespace nvosd::osd
