#include "osd/osd.h"

#include <array>
#include <charconv>
#include <iostream>
#include <limits>
#include <sstream>

#include "common/dout.h"
#include "common/errno.h"
#include "include/Context.h"
#include "include/rados/rados_types.h"
#include "include/stringify.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MMonGetOSDMap.h"
#include "messages/MOSDAlive.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDScrub2.h"
#include "messages/MLog.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDOpReply.h"
#include "net/fanout.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPGReadyToMerge.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGTemp.h"
#include "messages/MOSDPeeringOp.h"
#include "messages/MOSDPing.h"
#include "messages/MWatchNotify.h"
#include "osd/cache_hint.h"
#include "osd/cls_lock.h"
#include "osd/commands.h"
#include "osd/crush_update.h"
#include "version.h"
#include "osd/full_state.h"
#include "osd/log_name.h"
#include "osd/objclass.h"
#include "osd/op_caps.h"
#include "osd/op_ctx.h"
#include "osd/read_repair.h"
#include "osd/watch.h"
#include "osd/osd_perf_counters.h"
#include "osd/mixed_pg.h"
#include "osd/no_compression.h"
#include "osd/pg.h"
#include "osd/pg_num_notice.h"
#include "osd/purge.h"
#include "osd/push.h"
#include "osd/reply_size.h"
#include "osd/short_note.h"
#include "osd/store_waits.h"
#include "store/ceph_txn.h"
#include "store/staged.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "nvosd osd." << cfg_.whoami << " "

namespace nvosd::osd {

namespace {

// NVOSD_TRACE_OPS=1: one stderr line per client op event (debugging).
const bool trace_ops = getenv("NVOSD_TRACE_OPS") != nullptr;
#define OPTRACE(op, what) \
  do { if (trace_ops) std::cerr << "op " << (op)->get_reqid() << " " << (op)->get_spg() << " " \
                                << (op)->get_hobj().oid << " e" << (op)->get_map_epoch() << ": " \
                                << what << std::endl; } while (0)


bool is_pgmeta(const hobject_t& o) { return o.pool >= 0 && o.oid.name.empty(); }
}  // namespace

OsdStats& OsdStats::operator+=(const OsdStats& o) {
  ops += o.ops; writes += o.writes; reads += o.reads; errors += o.errors; not_found += o.not_found;
  misdirected += o.misdirected; waited_for_map += o.waited_for_map;
  waited_for_pg += o.waited_for_pg; dup_ops += o.dup_ops; fanout_replies += o.fanout_replies; fanout_acks += o.fanout_acks; pipelined += o.pipelined; unpipelined_writes += o.unpipelined_writes; last_unpipelined_flags |= o.last_unpipelined_flags; snaps_trimmed += o.snaps_trimmed;
  recovery_waits += o.recovery_waits; forwarded += o.forwarded; failsafe_drops += o.failsafe_drops; maps_shared += o.maps_shared;
  return *this;
}

OsdShared::OsdShared(CephContext* cct, OsdConfig c, unsigned n)
    : cct(cct), cfg(std::move(c)), nshards(n), client_budget(n), shards(n, nullptr), reports(n),
      cluster_log(cct->_conf->name, cfg.whoami, cfg.public_addrs), not_loaded(n), helper(cfg.cpus) {
  perf_osd = build_osd_logger(cct);
  perf_rs = build_recoverystate_perf(cct);
  // Ceph's class plugins: each from osd_class_dir, else the one built with us.
  ClsEnv env;
  env.list_watchers = [](const OpCtx& c, obj_list_watch_response_t* out) {
    Osd::current().watches().list(c.oid, out);  // the object's PG is on the calling core
  };
  classes = std::make_unique<ClassHost>(cct, std::vector<std::string>{cct->_conf->osd_class_dir, NVOSD_CLASS_DIR},
                                        std::move(env));
}

OsdShared::~OsdShared() {
  health.reset();
  if (mon) mon->shutdown();
  delete perf_osd;
  delete perf_rs;
}

void OsdShared::use_mon(std::unique_ptr<MonSession> m) {
  mon = std::move(m);
  mon->on_connect = [this] {
    cluster_log.new_session();
    post_clog();
  };
  mon->on_log_ack = [this](uint64_t seq) {
    cluster_log.acked(seq);
    post_clog();
  };
}

void OsdShared::mon_ready() {
  {
    std::lock_guard l(mon_lock);
    mon_up = mon.get();
  }
  clog_ready = true;
  post_clog();
}

int OsdShared::start_mon(rt::Reactor& core0, std::string* err) {
  use_mon(std::make_unique<MonSession>(cct, cfg.whoami, cfg.public_addrs, core0, [this](ceph::ref_t<Message> m) {
    shards[0]->handle_mon_message(std::move(m));
  }));
  mon->on_session = [this] {
    if (!shards.empty() && shards[0]) shards[0]->on_mon_session();
  };
  if (int r = mon->start(30, err); r < 0) return r;
  mon_ready();

  // As classic OSDs: to crush_location, unless osd_crush_update_on_start
  // is off (an OSD placed in a root of its own stays there).
  std::string json = crush_update_command(cct, cfg.whoami, cfg.crush_weight);
  if (json.empty()) return 0;
  ceph::bufferlist out;
  std::string outs;
  if (int r = mon->command(json, &out, &outs); r < 0) {
    *err = "osd crush create-or-move: " + cpp_strerror(r) + " " + outs;
    return r;
  }
  return 0;
}

void OsdShared::end_mon() {
  {
    std::lock_guard l(mon_lock);
    mon_up = nullptr;
  }
  // What the cores said while they stopped, and what was left out. The messenger drops what it has
  // not written yet, so it goes only once the monitors have it, or do not answer. (Twice, if there
  // was no room for the count.)
  const auto until = std::chrono::steady_clock::now() + kLastWords;
  bool had;
  do send_clog(true);
  while ((had = cluster_log.wait_acked(until)) && cluster_log.waits());
  if (!had) std::cerr << "no answer from the monitors to the last messages for the cluster log; they may have them\n";
  mon->shutdown();
}

HealthWatch::Env OsdShared::watch_alone(CephContext* cct, int whoami) {
  return HealthWatch::alone("osd." + std::to_string(whoami) + ": ", [cct] {
    return Health::Limits::seconds(cct->_conf.get_val<int64_t>("osd_op_thread_timeout"),
                                   cct->_conf.get_val<int64_t>("osd_op_thread_suicide_timeout"));
  });
}

void OsdShared::watch(std::vector<const rt::IoSign*> cores) {
  const std::string osd = "osd." + std::to_string(cfg.whoami) + ": ";
  auto env = watch_alone(cct, cfg.whoami);
  // The log last, and not waited for: it may be on the same disk.
  env.tell = [this, osd](const std::string& what, bool bad) {
    clog(bad ? CLOG_ERROR : CLOG_INFO, osd + what);
    say(osd + what, std::chrono::seconds(0));
  };
  env.end = [this, osd](const std::string& what) {
    const std::string why = osd + what + HealthWatch::kStopping;
    end_hung(
        [&] {
          // Whatever we think: a map that says something else may wait for the
          // disk. And now, not when we are gone: the kernel keeps the process,
          // and its connections, until the I/O under way is over.
          bool down = true;
          {
            std::lock_guard l(mon_lock);
            if (mon_up) down = mon_up->mark_down_now(epoch, std::chrono::seconds(2));
          }
          clog(CLOG_ERROR, why);
          if (!down) say(osd + "the monitors did not mark us down in time");
        },
        why);
  };
  health = std::make_unique<HealthWatch>(std::move(cores), std::move(env));
}

void OsdShared::clog(clog_type prio, const std::string& text) {
  cluster_log.add(prio, text, true, rt::Clock::now());
  std::lock_guard l(mon_lock);
  if (mon_up) send_clog(true);
}

void OsdShared::post_clog() {
  if (!clog_ready || !cluster_log.waits() || clog_posted.exchange(true)) return;
  mon->run([this] {
    clog_posted = false;
    send_clog(false);
  });
}

void OsdShared::send_clog(bool all) {
  std::lock_guard l(clog_send_lock);
  for (;;) {
    auto entries = cluster_log.take(rt::Clock::now(), all);
    if (entries.empty()) return;
    mon->send(new MLog(mon->fsid(), std::move(entries)));
  }
}

Osd::Osd(OsdShared& sh, unsigned shard, rt::Reactor& reactor)
    : sh_(sh), shard_(shard), cct_(sh.cct), cfg_(sh.cfg), reactor_(reactor), backoffs_(shard, sh.nshards) {
  watches_ = std::make_unique<WatchRegistry>(
      [this](double delay, std::function<void()> fn) { after(delay, std::move(fn)); });
}

Osd::~Osd() {
  sh_.total_pgs -= pgs_.size();
  pgs_.clear();
  peers_.reset();
}

rt::Task<int> Osd::mount(std::string* err) {
  store_ = co_await store::Store::open(cfg_.store_path, cfg_.store_opts, err, shard_);
  if (!store_) co_return -EIO;
  for (auto& note : store_->mount_notes())
    std::cerr << "store" + (sh_.nshards > 1 ? " shard " + std::to_string(shard_) : std::string()) + ": " + note + "\n" << std::flush;
  if (int r = co_await remove_recovery_temps(*store_); r != 0) {
    std::cerr << "objects half recovered when the OSD stopped: "
              << (r < 0 ? "cannot remove them: " + cpp_strerror(r) : std::to_string(r) + " removed") << std::endl;
    if (r < 0) {
      *err = "cannot remove half recovered objects: " + cpp_strerror(r);
      co_return r;
    }
  }
  if (int r = co_await store::recover_staged(*store_); r != 0) {
    std::cerr << "PG logs half written when the OSD stopped: "
              << (r < 0 ? "cannot put them right: " + cpp_strerror(r) : std::to_string(r)) << std::endl;
    if (r < 0) {
      *err = "cannot put PG logs right that were half written: " + cpp_strerror(r);
      co_return r;
    }
  }
  if (shard_ == 0) {
    map_store_ = std::make_unique<MapStore>(*store_);
    MapStore::Loaded l;
    if (int r = co_await map_store_->load(&l); r < 0) {
      *err = "cannot read the stored osdmaps: " + cpp_strerror(r);
      co_return r;
    }
    maps_ = std::move(l.maps);
    for (auto& [e, m] : maps_) note_epoch(*m);
    if (!maps_.empty()) map_ = maps_.rbegin()->second;
    if (l.damaged) {
      refetch_from_ = *l.damaged;
      refetch_to_ = l.newest;
      std::cerr << "osd." << cfg_.whoami << ": the stored osdmap of epoch " << refetch_from_ << " is damaged ("
                << l.why << ")" << std::endl;
    }
  }
  if (co_await noted_short(*store_)) {
    short_ = true;
    ++sh_.short_cores;
  }
  auto st = store_->stats();
  std::ostringstream line;  // one write: the cores mount at once
  line << "store" << (sh_.nshards > 1 ? " shard " + std::to_string(shard_) : std::string())
       << " mounted: " << st.objects << " objects, replayed " << st.replayed_records
       << " log records";
  if (st.replayed_unchecked) line << " (data of " << st.replayed_unchecked << " not read: it was safe before)";
  if (!maps_.empty()) line << ", maps " << maps_.begin()->first << ".." << maps_.rbegin()->first;
  line << "\n";
  std::cout << line.str() << std::flush;
  co_return 0;
}

void Osd::set_maps(const std::map<epoch_t, OSDMapRef>& maps) {
  maps_ = maps;
  for (auto& [e, m] : maps_) note_epoch(*m);
  map_ = maps_.empty() ? nullptr : maps_.rbegin()->second;
}

namespace {
thread_local Osd* t_core = nullptr;
}
Osd& Osd::current() { return *t_core; }

void Osd::start() {
  t_core = this;
  look_at_history_options();
  mon_ = sh_.mon.get();
  server_ = std::make_unique<net::Msgr2Server>(
      cct_, mon_->service_keys(), entity_name_t::OSD(cfg_.whoami), cfg_.public_addrs,
      [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
        handle_message(std::move(c), std::move(m));
      });
  server_->set_authorizer_fn([this](int peer_type) { return mon_->build_authorizer(peer_type); });
  server_->set_sessions(&sh_.sessions);
  server_->set_cut_one_in(cfg_.cut_one_in);
  sh_.client_budget.attach(shard_, [this] { hand_back_held(); });
  update_client_limits();
  peers_ = std::make_unique<Peers>(cct_, cfg_.whoami, *server_, reactor_, *mon_, sh_.hb);
  peers_->set_core(shard_, sh_.nshards);
  peers_->healthy = [this] { return sh_.healthy(); };
  // Repops to that OSD may be lost (it is of an older build, without sessions):
  // send them again (replicas recognise the ones they already have by version).
  peers_->on_reset = [this](int osd) {
    for (auto& [id, pg] : pgs_)
      if (pg->ps().is_primary()) pg->resend_repops(osd);
  };
}

// Every second: this core's share of osd_memory_target (what the rest of the
// OSD leaves of it), for its data cache and its store's index.
rt::Task<void> Osd::memory_loop() {
  uint64_t held = 0;
  while (!stopping_) {
    const auto st = store_->stats();
    const uint64_t target = cct_->_conf.get_val<Option::size_t>("osd_memory_target");
    const uint64_t least = cct_->_conf.get_val<Option::size_t>("osd_memory_cache_min");
    const auto s = sh_.memory.update(target, least, st.cache_bytes + st.index_memory, &held, sh_.nshards,
                                     cfg_.data_cache_fixed);
    store_->set_memory(s.data, s.index);
    update_client_limits();
    release_all_backoffs();  // (what lets them go is seen at once, usually)
    hand_back_held();        // (an op held for a scrub, say, when its PG stopped serving)
    co_await reactor_.sleep_for(std::chrono::seconds(1));
  }
}

void Osd::run(net::TcpListener* listener) {
  rt::spawn(memory_loop());
  rt::spawn(room_loop());
  load_pgs();
  pgs_loaded_ = true;
  let_maps_go();
  if (shard_ == 0) {
    mon_->subscribe_osdmap(map_ ? map_->get_epoch() + 1 : 0);  // a new map is answered with a boot
    rt::spawn(boot_loop());
    rt::spawn(beacon_loop());
    rt::spawn(stats_loop());
    rt::spawn(peers_->heartbeat_loop());
  }
  rt::spawn(report_loop());
  rt::spawn(pg_summary_loop());
  rt::spawn(watch_sweep_loop());
  rt::spawn(snap_trim_loop());
  rt::spawn(scrub_sched_loop());
  if (listener)
    rt::spawn(server_->serve(*listener, [this](int fd, const entity_addr_t& peer) {
      place_conn(fd, peer);
    }));
}

// A socket is served by the core its peer's port names (net::port_core):
// our peers' cores connect from a port that names the same core here
// (Peers::set_core); for clients, the port is as good a spread as any.
void Osd::place_conn(int fd, const entity_addr_t& peer) {
  unsigned c = net::port_core(peer.get_port(), sh_.nshards);
  if (c == shard_) {
    server_->adopt(fd, peer);
    return;
  }
  Osd* o = &core(c);
  o->post([o, fd, peer] { o->server_->adopt(fd, peer); });
}

rt::Task<void> Osd::mark_down() {
  if (!mon_) co_return;
  const auto timeout = std::chrono::duration_cast<rt::Clock::duration>(
      std::chrono::duration<double>(cct_->_conf->osd_mon_shutdown_timeout));
  bool done = co_await boot_.leave(reactor_, timeout, [this] {
    mon_->send(new MOSDMarkMeDown(mon_->fsid(), cfg_.whoami, cfg_.public_addrs,
                                  map_->get_epoch(), true /* answer */));
  });
  if (!done)
    std::cerr << "osd." << cfg_.whoami << ": the monitors did not mark us down in time" << std::endl;
}

rt::Task<void> Osd::stop() {
  if (stopping_) co_return;
  stopping_ = true;
  while (map_helping_) co_await reactor_.sleep_for(std::chrono::milliseconds(1));
  if (peers_) peers_->shutdown();
  for (auto& [id, pg] : pgs_) {
    pg->ps().shutdown();
    pg->wake_writes();  // those that wait for a replica's room: after() does it no more
  }
  after_removal_.clear();
  may_ask_.clear();
  said_not_made_.clear();
  if (store_) co_await store_->close();
}

void OsdShared::register_client(const std::shared_ptr<net::Msgr2Conn>& c) {
  std::lock_guard l(clients_lock);
  if (clients.size() > 1024)  // drop the closed ones now and then
    std::erase_if(clients, [](auto& kv) { return kv.second.expired(); });
  clients[c->peer_name().num()] = c;
}

std::shared_ptr<net::Msgr2Conn> OsdShared::client_conn(uint64_t global_id) {
  std::lock_guard l(clients_lock);
  auto it = clients.find(global_id);
  return it == clients.end() ? nullptr : it->second.lock();
}

bool Osd::ack_client(const osd_reqid_t& reqid, eversion_t v) {
  auto c = sh_.client_conn(reqid.name.num());
  if (!c || c->closed()) return false;
  // MOSDOpReply copies tid and flags from a request: a stand-in for the
  // client's (the replica has only its reqid).
  spg_t none;
  auto req = ceph::make_message<MOSDOp>(0, reqid.tid, hobject_t(), none, epoch(), net::kOpFanout, 0);
  auto m = ceph::make_message<MOSDOpReply>(req.get(), 0, epoch(), CEPH_OSD_FLAG_ONDISK, true);
  m->set_reply_versions(v, 0);
  ++stats_.fanout_acks;
  c->send(std::move(m));
  return true;
}

void Osd::send_to_osd(int osd, ceph::ref_t<Message> m) {
  if (!peers_ || refuse_mixed(osd, *m)) return;
  peers_->send(osd, std::move(m));
}

bool Osd::refuse_mixed(int peer, const Message& m) {
  if (!map_ || may_exchange(*map_, peer, m)) return false;
  spg_t pgid;
  pg_of(m, &pgid);
  report_mixed(pgid.pgid, peer);
  return true;
}

void Osd::report_mixed(pg_t pgid, int peer) {
  auto now = rt::Clock::now();
  auto [it, first] = mixed_reported_.try_emplace(pgid, now);
  if (!first && now - it->second < std::chrono::minutes(1)) return;
  it->second = now;
  std::ostringstream s;
  s << "pg " << pgid << " is shared by osd." << cfg_.whoami << " (nvosd) and osd." << peer
    << " (not nvosd), which is not supported: it waits, with its data untouched, until its "
    << "pool's CRUSH rule takes OSDs of one kind only (the kind that has the data)";
  std::cerr << s.str() << std::endl;
  sh_.cluster_log.add(CLOG_ERROR, s.str(), false, now);
}

void Osd::send_to_mon(Message* m) { mon_->send(m); }

void Osd::set_hb_peers(uint64_t owner, std::set<int> peers) {
  Osd* c0 = &core0();
  if (c0 == this) {
    if (peers_) peers_->set_hb_peers(owner, std::move(peers));
    return;
  }
  c0->post([c0, owner, peers = std::move(peers)]() mutable {
    if (c0->peers_) c0->peers_->set_hb_peers(owner, std::move(peers));
  });
}

// ------------------------------------------------------------------- maps

// As ceph-osd's ms_handle_connect(). (MonClient does it for subscriptions, and
// boot_loop(), ask_full() and catch_up() ask again by themselves.)
void Osd::on_mon_session() {
  if (stopping_ || !mon_ || !map_) return;
  pg_temp_dirty_ = true;
  send_pg_temp();
  if (up_ && map_->get_up_thru(cfg_.whoami) < up_thru_wanted_)
    mon_->send(new MOSDAlive(map_->get_epoch(), up_thru_wanted_));
  if (peers_) peers_->report_again();
}

void Osd::handle_mon_message(ceph::ref_t<Message> m) {
  if (stopping_ || !mon_) return;
  switch (m->get_type()) {
    case CEPH_MSG_OSD_MAP:
      map_queue_.push_back(ceph::ref_cast<MOSDMap>(m));
      if (!map_busy_) {
        map_busy_ = true;
        rt::spawn(process_maps());
      }
      break;
    case MSG_OSD_MARK_ME_DOWN:
      boot_.mark_down_answered();
      break;
    case MSG_MON_GET_PURGED_SNAPS_REPLY:
      purged_.answer(static_cast<const MMonGetPurgedSnapsReply&>(*m), rt::Clock::now());
      break;
    case MSG_OSD_PG_CREATE2:
      handle_pg_create(ceph::ref_cast<MOSDPGCreate2>(m));
      break;
    case MSG_OSD_SCRUB2: {  // ceph pg scrub / deep-scrub / repair, from the mgr
      auto s = ceph::ref_cast<MOSDScrub2>(m);
      for (auto& pgid : s->scrub_pgs) {
        Osd* o = &core(sh_.shard_of(pgid));
        o->post([o, pgid, e = s->epoch, deep = s->deep, repair = s->repair] {
          o->handle_scrub_request(pgid, e, deep, repair);
        });
      }
      break;
    }
  }
}

OSDMapRef Osd::get_map(epoch_t e) const {
  auto it = maps_.find(e);
  return it == maps_.end() ? nullptr : it->second;
}

void Osd::note_epoch(const OSDMap& m) {
  FullIn f{m.test_flag(CEPH_OSDMAP_FULL), {}, rt::Clock::now()};
  for (auto& [id, pool] : m.get_pools())
    if (pool.has_flag(pg_pool_t::FLAG_FULL)) f.pools.push_back(id);
  epochs_[m.get_epoch()] = std::move(f);
  while (epochs_.size() > MapStore::kKept) epochs_.erase(epochs_.begin());
}

int Osd::primary_of(spg_t pgid) const {
  int primary = -1;
  if (map_->have_pg_pool(pgid.pool())) map_->pg_to_acting_osds(pgid.pgid, nullptr, &primary);
  return primary;
}

void Osd::may_ask(const MQuery& q) {
  const spg_t pgid(q.pgid.pgid, q.query.to);
  if (!map_->is_up_acting_osd_shard(pgid, cfg_.whoami)) return;
  const epoch_t interval = q.query.history.same_interval_since;
  const epoch_t from = interval ? std::min(q.query.epoch_sent, interval) : q.query.epoch_sent;
  // (Gone already: what is still here is not kept for that.)
  if (from < maps_.begin()->first) may_ask_.erase(pgid);
  else may_ask_[pgid] = {from, q.from.osd};
}

epoch_t Osd::oldest_asked_for() {
  epoch_t e = map_->get_epoch();
  std::erase_if(may_ask_, [&](auto& a) {
    auto& [pgid, by] = a;
    if (find_pg(pgid) || !map_->is_up_acting_osd_shard(pgid, cfg_.whoami) || primary_of(pgid) != by.osd) return true;
    e = std::min(e, by.from);
    return false;
  });
  for (auto& [pgid, events] : after_removal_)
    for (auto& evt : events) {
      if (evt->create_info) e = std::min(e, evt->create_info->epoch);
      if (auto* q = dynamic_cast<const MQuery*>(evt->evt.get()))
        e = std::min(e, q->query.history.same_interval_since);
    }
  return e;
}

void Osd::let_maps_go() {
  const auto most = int64_t(MapStore::kKept);
  const size_t keep = pgs_loaded_ ? std::clamp<int64_t>(cct_->_conf.get_val<int64_t>("osd_map_cache_size"), 1, most) : most;
  if (maps_.size() <= keep) return;
  const epoch_t asked = oldest_asked_for();
  const auto now = rt::Clock::now();
  std::vector<OSDMapRef> old;
  while (maps_.size() > keep) {
    const epoch_t e = maps_.begin()->first;
    // Its age counts from when the next one came: until then it was the newest. (Not among the
    // epochs: older than all that we store.)
    if (epochs_.contains(e) &&
        (e >= asked || now - epochs_.at(std::next(maps_.begin())->first).came < maps_stay_))
      break;
    old.push_back(std::move(maps_.extract(maps_.begin()).mapped()));
  }
  // A large map takes milliseconds to free.
  if (!old.empty()) sh_.helper.post([old = std::move(old)] {});
}

void Osd::say_not_made(spg_t pgid, const PGPeeringEvent& evt) {
  auto* log = dynamic_cast<const MLogRec*>(evt.evt.get());
  if (!log || !evt.create_info || evt.create_info->epoch >= maps_.begin()->first ||
      !map_->is_up_acting_osd_shard(pgid, cfg_.whoami) || primary_of(pgid) != log->from.osd)
    return;
  std::erase_if(said_not_made_, [&](auto& a) {
    return find_pg(a.first) || !map_->is_up_acting_osd_shard(a.first, cfg_.whoami);
  });
  const epoch_t interval = evt.create_info->history.same_interval_since;
  if (auto [it, first] = said_not_made_.try_emplace(pgid, interval); !first && std::exchange(it->second, interval) == interval)
    return;
  OstreamTemp(CLOG_ERROR, &clog_sink())
      << "pg " << pgid.pgid << " cannot be made here: osd." << log->from.osd << ", its primary, wants it from epoch "
      << evt.create_info->epoch << ", and the oldest osdmap here is " << maps_.begin()->first
      << ". It hangs until it peers anew: ceph pg repeer " << pgid.pgid;
}

// Core 0. The helper makes the maps of a message, which are then persisted (in
// core 0's store) before any PG sees them: a PG's epoch on disk must never be
// newer than our stored maps. Then every core gets the new maps, in order (posts
// from one thread keep their order). One message after the other: what comes
// meanwhile waits in map_queue_.
rt::Task<void> Osd::process_maps() {
  while (!map_queue_.empty() && !stopping_) {
    auto m = std::move(map_queue_.front());
    map_queue_.pop_front();
    // (A core may still find a PG that it cannot load. Before run() maps come only for refetch_maps(): no more than it needs.)
    auto too_early = [this] { return pgs_loaded_ ? sh_.not_loaded.loading() : refetched_to_ && epoch() >= refetched_to_; };
    while (too_early() && !stopping_) co_await reactor_.sleep_for(std::chrono::milliseconds(5));
    if (stopping_) break;
    if (holds_maps()) {
      co_await look_ahead(std::move(m));
      continue;
    }
    const epoch_t last = m->get_last(), oldest = m->cluster_osdmap_trim_lower_bound;
    trim_lower_bound_ = std::max(trim_lower_bound_, oldest);
    maps_needed_ = std::max(maps_needed_, last);
    if (their_full_ && m->maps.contains(their_full_)) {
      if (int r = co_await store_full(m, 0, {}); r < 0 && !stopping_) no_map_stored(their_full_, their_full_, r);
      if (stopping_) break;
    }
    if (want_full_ && !m->maps.contains(want_full_) && (oldest <= want_full_ || m->maps.empty())) {
      hold_maps(m);
      if (oldest > want_full_) ask_full(oldest);  // the monitors no longer have it
      continue;
    }
    if (!map_ && m->maps.empty()) {
      maps_lost_ = true;
      continue;
    }
    // (Monitors that do not say what their oldest map is: what they send when asked from our epoch is all there is.)
    const epoch_t gone = oldest ? oldest : maps_asked_from_ == epoch() ? std::numeric_limits<epoch_t>::max() : 0;
    MapBuilder::Built b;
    map_helping_ = true;
    co_await sh_.helper.run([&, prev = map_, want = want_full_] {
      b = builder_.build(prev, m->maps, m->incremental_maps, want, gone);
    });
    map_helping_ = false;
    if (stopping_) break;
    for (auto& l : b.log) std::cerr << "osd." << cfg_.whoami << ": " << l << std::endl;
    if (!b.maps.empty()) {
      const epoch_t first = b.maps.front()->get_epoch(), newest = b.maps.back()->get_epoch();
      for (auto& i : b.items)
        if (!i.full) newest_incs_[i.epoch] = i.bytes;
      while (newest_incs_.size() > kNewestIncs) newest_incs_.erase(newest_incs_.begin());
      if (int r = co_await map_store_->put(std::move(b.items)); r < 0) {
        if (stopping_) break;
        no_map_stored(first, newest, r);
      }
      if (stopping_) break;
      if (want_full_ && newest >= want_full_) {
        want_full_ = 0;
        map_queue_.insert(map_queue_.begin(), maps_held_.begin(), maps_held_.end());
        maps_held_.clear();
        maps_held_bytes_ = 0;
      }
      update_up(*b.maps.back());
      UpState st{up_, up_epoch_, trim_lower_bound_};
      for (unsigned c = 1; c < sh_.nshards; ++c) {
        Osd* o = &core(c);
        o->post([o, fresh = b.maps, st] { o->apply_maps(fresh, st); });
      }
      apply_maps(b.maps, st);
      after_map_core0();
      mon_->got_osdmap(map_->get_epoch());
      if (map_store_->full_due())
        if (int r = co_await store_full(nullptr, newest, std::move(b.newest_full)); r < 0 && !stopping_)
          no_map_stored(newest, newest, r);
      if (stopping_) break;
    }
    if (b.need_full) {
      hold_maps(m);
      // (If it is the one we wait for that is damaged, ask_full() asks again in a while.)
      if (b.need_full != want_full_) ask_full(b.need_full);
    } else if (epoch() < last) {
      maps_lost_ = true;  // there is a gap before them
    }
  }
  map_busy_ = false;
  if (maps_lost_ || epoch() < maps_needed_) catch_up();
}

rt::Task<void> Osd::look_ahead(ceph::ref_t<MOSDMap> m) {
  // (What waits for a full map: all that is after ours comes again.)
  want_full_ = 0;
  maps_held_.clear();
  maps_held_bytes_ = 0;
  if (!ahead_) ahead_ = map_;
  OSDMapRef next;
  map_helping_ = true;
  co_await sh_.helper.run([&, prev = ahead_] { next = MapBuilder::follow(prev, m->maps, m->incremental_maps); });
  map_helping_ = false;
  if (stopping_) co_return;
  ahead_last_ = std::max(ahead_last_, m->get_last());
  if (next) {
    ahead_ = std::move(next);
    mon_->got_osdmap(ahead_->get_epoch());
    sh_.not_loaded.pools_gone([&](int64_t pool) { return pool_deleted(ahead_.get(), pool); });
  }
  if (!sh_.not_loaded.all_loaded()) {
    ask_ahead();
    co_return;
  }
  std::cerr << "osd." + std::to_string(cfg_.whoami) + ": by osdmap " + std::to_string(ahead_->get_epoch()) +
                   " the pools of all PGs that could not be loaded are deleted: goes on from osdmap " + std::to_string(epoch()) + "\n"
            << std::flush;
  // Every map from ours on, for the other PGs. process_maps() asks for them.
  maps_needed_ = std::max(maps_needed_, ahead_->get_epoch());
  maps_lost_ = true;
  maps_asked_from_.reset();
  ahead_ = nullptr;
}

// Something did not come, or could not be read: the newest full map is asked for, until we have what we know of. (For a
// look at the pools none in between is needed, and the one that cannot be read would be no better the next time.)
void Osd::ask_ahead() {
  auto behind = [this] { return !stopping_ && holds_maps() && (ahead_ ? ahead_->get_epoch() : 0) < ahead_last_; };
  if (ahead_timer_ || !behind()) return;
  ahead_timer_ = true;
  after(std::chrono::duration<float>(map_retry_).count(), [this, behind] {
    ahead_timer_ = false;
    if (!behind()) return;
    if (const epoch_t have = ahead_ ? ahead_->get_epoch() : 0; std::exchange(ahead_said_, have) != have)
      std::cerr << "osd." + std::to_string(cfg_.whoami) + ": osdmaps after " + std::to_string(have) +
                       " did not come, or cannot be read: asks for the newest full one\n" << std::flush;
    mon_->resubscribe_osdmap(0);
    ask_ahead();
  });
}

void Osd::share_maps(const std::shared_ptr<net::Msgr2Conn>& c, epoch_t sent) {
  if (!map_ || c->peer_entity().is_osd()) return;
  const auto since = maps_to_share(c->map_sent, sent, map_->get_epoch());
  if (!since) return;
  Osd* c0 = &core0();
  auto send = [c0, c, e = *since] {
    if (!c0->stopping_) rt::spawn(c0->send_maps(c, e));
  };
  if (c0 == this) send();
  else c0->post(send);
}
rt::Task<void> Osd::send_maps(std::shared_ptr<net::Msgr2Conn> c, epoch_t since) {
  auto m = co_await maps_after(since);
  if (!m || stopping_ || c->closed()) co_return;
  ++stats_.maps_shared;
  ldout(cct_, 10) << "maps " << m->get_first() << ".." << m->get_last() << " to " << c->peer_entity() << " at "
                  << c->peer_addr() << dendl;
  c->send(std::move(m));
}
// As OSDService::send_incremental_map() and build_incremental_map_msg(). If the client lacks
// more than a message takes, or than we have, it asks the monitors for the rest: it hears of
// newer maps by this one.
rt::Task<ceph::ref_t<MOSDMap>> Osd::maps_after(epoch_t since) {
  const epoch_t newest = map_->get_epoch(), oldest = trim_lower_bound_;
  auto m = ceph::make_message<MOSDMap>(map_->get_fsid(), map_->get_encoding_features());
  m->cluster_osdmap_trim_lower_bound = oldest;
  m->newest_map = newest;
  const auto& conf = cct_->_conf;
  since = std::max(since, newest - std::min<epoch_t>(newest, conf->osd_map_share_max_epochs));
  int64_t most = std::max<int64_t>(1, conf->osd_map_message_max), bytes = conf->osd_map_message_max_bytes;
  auto add = [&](epoch_t e, bool only_full) -> rt::Task<bool> {
    for (bool full : {false, true}) {
      if (only_full && !full) continue;
      ceph::bufferlist bl;
      if (auto i = newest_incs_.find(e); !full && i != newest_incs_.end()) bl = i->second;
      else if (co_await map_store_->get(full, e, &bl) < 0) continue;
      bytes -= bl.length();
      --most;
      (full ? m->maps : m->incremental_maps)[e] = std::move(bl);
      co_return true;
    }
    co_return false;
  };
  epoch_t e = since + 1;
  // (The monitors no longer have the next one: a client goes on from a full map.)
  if (e < oldest) e = oldest + (co_await add(oldest, true));
  for (; e <= newest && most > 0 && bytes > 0 && !stopping_; ++e)
    if (!co_await add(e, false)) break;
  if (stopping_) co_return nullptr;
  if (m->maps.empty() && m->incremental_maps.empty() && !co_await add(newest, false)) co_return nullptr;
  co_return m;
}

// As for a PG's commit: the store has failed. Going on would leave the OSD up on an old
// map, with no later one ever processed.
void Osd::no_map_stored(epoch_t first, epoch_t last, int r) {
  std::cerr << "osd." << cfg_.whoami << ": cannot store osdmaps " << first << ".." << last << ": " << cpp_strerror(r);
  if (r == -ENOSPC)
    std::cerr << " (the store of core 0 is full to the brim, " << map_store_->chain() << " maps since the last full one)";
  std::cerr << std::endl;
  ceph_abort_msg("cannot store osdmap");
}

// A full map is due. While maps are not compared with the monitors' CRC, ours may lack
// what we cannot decode, and later builds would start from it: then theirs is asked
// for, and stored when it comes (in m). Ours only if theirs does not come for long.
// Put off while a PG log needs this core's room: the log has 2 minutes for it, and then
// the OSD stops. The next map comes here again.
rt::Task<int> Osd::store_full(ceph::ref_t<MOSDMap> m, epoch_t newest, ceph::bufferlist ours) {
  if (m) {
    const epoch_t e = their_full_;
    bool good = false;
    map_helping_ = true;
    co_await sh_.helper.run([&] { good = MapBuilder::good(m->maps.at(e), e); });
    map_helping_ = false;
    if (stopping_ || !good || e > epoch() || !map_store_->full_due()) co_return 0;
    if (log_needs_room()) co_return 0;  // asked for again kAgain epochs after the last time
    co_return co_await map_store_->put_full(e, m->maps.at(e));
  }
  if (log_needs_room()) co_return 0;
  if (builder_.checking() || map_store_->chain() >= MapStore::kOverdue) {
    their_full_ = 0;
    co_return co_await map_store_->put_full(newest, std::move(ours));
  }
  if (!their_full_ || newest >= their_full_ + MapStore::kAgain) {  // (else it is asked for, or was put off)
    their_full_ = newest;
    auto* req = new MMonGetOSDMap;
    req->request_full(newest, newest);
    mon_->send(req);
  }
  co_return 0;
}

void Osd::hold_maps(ceph::ref_t<MOSDMap> m) {
  if (m->get_last() <= std::max(epoch(), want_full_)) return;
  uint64_t bytes = 0;
  for (auto* maps : {&m->maps, &m->incremental_maps})
    for (auto& [e, bl] : *maps) bytes += bl.length();
  if (maps_held_bytes_ + bytes > maps_held_max_) {
    maps_lost_ = true;
    return;
  }
  maps_held_bytes_ += bytes;
  maps_held_.push_back(std::move(m));
}

void Osd::need_maps(epoch_t e) {
  maps_needed_ = std::max(maps_needed_, e);
  if (!map_busy_) catch_up();
}

// Core 0, no message at hand. Everything that leaves us without a map we know of ends here:
// a message dropped, a gap, an op that waits for an epoch, a question to
// the monitors for their newest one.
void Osd::catch_up() {
  if (stopping_ || !mon_ || want_full_ || holds_maps()) return;  // (after that, process_maps() comes here)
  const epoch_t have = epoch();
  if (have && have >= maps_needed_) {
    maps_lost_ = false;
    return;
  }
  if (maps_lost_ && maps_asked_from_ != have) {
    maps_lost_ = false;
    maps_asked_from_ = have;
    mon_->resubscribe_osdmap(have);
  } else {
    mon_->subscribe_osdmap(have ? have + 1 : 0);  // (nothing, if they are on their way)
  }
  if (maps_timer_) return;
  // No new map by then: what was sent is lost.
  maps_timer_ = true;
  const auto wait = std::chrono::duration<float>(map_retry_).count() * float(1 << std::min(maps_tries_, 4));
  after(wait, [this, have] {
    maps_timer_ = false;
    if (epoch() != have) {
      maps_tries_ = 0;
    } else if (!map_busy_) {
      ++maps_tries_;
      maps_lost_ = true;
      maps_asked_from_.reset();
    }
    if (!map_busy_) catch_up();
  });
}

// Core 0. The full map of e from the monitors, again every few seconds until it is here:
// the request or the answer goes with a lost session.
void Osd::ask_full(epoch_t e) {
  want_full_ = e;
  auto* req = new MMonGetOSDMap;
  req->request_full(e, e);
  mon_->send(req);
  after(std::chrono::duration<float>(map_retry_).count(), [this, e, n = ++full_asked_] {
    if (want_full_ == e && n == full_asked_) ask_full(e);
  });
}

rt::Task<int> Osd::refetch_maps(std::string* err) {
  if (!refetch_to_) co_return 0;
  std::cerr << "osd." << cfg_.whoami << ": asking the monitors for osdmaps " << refetch_from_ << ".." << refetch_to_
            << std::endl;
  maps_needed_ = refetched_to_ = refetch_to_;
  maps_lost_ = true;
  if (map_) catch_up();
  else ask_full(refetch_from_);
  epoch_t had = 0;
  for (auto since = rt::Clock::now(); !map_ || map_->get_epoch() < refetch_to_;) {
    if (const epoch_t e = map_ ? map_->get_epoch() : 0; e != had) {
      had = e;
      since = rt::Clock::now();
    }
    if (rt::Clock::now() - since > refetch_timeout_) {
      *err = "the stored osdmap of epoch " + std::to_string(std::max(refetch_from_, had + 1)) +
             " is damaged, and the monitors did not send it";
      co_return -EIO;
    }
    co_await reactor_.sleep_for(std::chrono::milliseconds(10));
  }
  std::cerr << "osd." << cfg_.whoami << ": has osdmaps " << refetch_from_ << ".." << map_->get_epoch()
            << " from the monitors" << std::endl;
  refetch_to_ = 0;
  co_return 0;
}

namespace {
// Do clients hold back writes to the PG's pool, to send them all again later?
// (Objecter::target_should_be_paused(), _scan_requests().)
bool full_for_clients(const OSDMap& m, const spg_t& pgid) {
  const pg_pool_t* pool = m.get_pg_pool(pgid.pool());
  return m.test_flag(CEPH_OSDMAP_FULL) || (pool && pool->has_flag(pg_pool_t::FLAG_FULL));
}
}  // namespace

// Every core: new maps, oldest first; st is our state in the newest.
void Osd::apply_maps(std::vector<OSDMapRef> maps, UpState st) {
  if (stopping_) return;
  up_ = st.up;
  up_epoch_ = st.up_epoch;
  trim_lower_bound_ = st.trim_lower_bound;
  std::map<spg_t, PeeringCtx> ctxs;
  maps_come_ = true;
  const uint32_t quiet = map_ ? map_->get_flags() & kQuietFlags : 0;
  for (auto& next : maps) {
    const epoch_t prev = map_ ? map_->get_epoch() : 0;
    map_ = next;
    accepted_.on_map(*next, prev);
    maps_[next->get_epoch()] = next;
    note_epoch(*next);
    for (auto it = dropped_.begin(); it != dropped_.end();) {
      if (full_for_clients(*next, it->first)) it->second.full_in_map(next->get_epoch());
      it->second.remove_closed();
      it = it->second.empty() ? dropped_.erase(it) : std::next(it);
    }
    for (auto& [id, pg] : pgs_) pg->advance_map(next, ctxs[id]);
  }
  forget_not_loaded();
  // Once for all PGs: why nothing moves, or why it does again.
  if (const uint32_t f = map_->get_flags() & kQuietFlags; f != quiet && shard_ == 0)
    std::cerr << "osd." << cfg_.whoami << ": flags in map " << map_->get_epoch() << " that hold work back: "
              << (f ? OSDMap::get_flag_string(f) : "none") << std::endl;
  peers_->on_map(map_, up_ ? up_epoch_ : 0);
  for (auto& [id, pg] : pgs_) {
    auto& ctx = ctxs[id];
    pg->activate_map(ctx);
    pg->dispatch(ctx);
  }
  // Ops held for a PG that we do not have (remove_pg() keeps them, too), and that is
  // another OSD's now: no PG is here to drop them, as pg_interval_change() does.
  std::erase_if(held_, [&](auto& h) {
    spg_t spg;
    if (find_pg(h.first) || is_primary_of(h.first.pgid, &spg)) return false;
    tell_held_of_map(h.second);
    return true;
  });
  // Once for all these maps: in the loop above map_ was not the newest yet.
  maps_come_ = false;
  for (auto& [c, sent] : std::exchange(behind_, {})) share_maps(c, sent);
  // Whatever waited for these maps.
  epoch_t now = map_->get_epoch();
  std::vector<std::function<void()>> ready;
  for (auto it = waiting_for_map_.begin(); it != waiting_for_map_.end() && it->first <= now;) {
    ready.push_back(std::move(it->second.fn));
    it = waiting_for_map_.erase(it);
  }
  for (auto& fn : ready) fn();
  for (auto& pgid : backoffs_.pgs()) release_backoffs_soon(pgid);
  let_maps_go();
}

// Core 0: are we up in this map?
void Osd::update_up(const OSDMap& m) {
  epoch_t e = m.get_epoch();
  bool now_up = m.is_up(cfg_.whoami) && m.get_addrs(cfg_.whoami).legacy_equals(cfg_.public_addrs);
  const auto change = boot_.on_map(now_up);
  if (change == BootState::Change::kUp) {
    up_ = true;
    up_epoch_ = e;
    std::cout << "osd." << cfg_.whoami << " is up in epoch " << e << " at "
              << m.get_addrs(cfg_.whoami) << std::endl;
    mon_->subscribe_pg_creates(last_pg_create_epoch_);
  } else if (change == BootState::Change::kDown) {
    up_ = false;
    std::cout << "osd." << cfg_.whoami << " marked down in epoch " << e
              << (boot_.leaving() ? "" : sh_.may_boot() ? ", booting again" : ", booting again once the disk has answered for a while")
              << std::endl;
  }
}

// Core 0, after its PGs saw the new maps.
void Osd::after_map_core0() {
  if (refetch_to_) return;  // not started yet
  epoch_t e = map_->get_epoch();
  sh_.epoch = e;
  sh_.sessions.trim([this](int osd, const entity_addr_t& a) {
    return map_->is_up(osd) && map_->get_cluster_addrs(osd).contains(a);
  });
  if (boot_.should_boot() && may_boot()) send_boot();
  if (pg_temp_dirty_) send_pg_temp();
  // Not recorded yet: ask again (the monitors may have dropped it).
  if (up_ && map_->get_up_thru(cfg_.whoami) < up_thru_wanted_)
    mon_->send(new MOSDAlive(e, up_thru_wanted_));
}

void Osd::send_alive(epoch_t want) {
  if (shard_ != 0) {
    Osd* c0 = &core0();
    c0->post([c0, want] { c0->send_alive(want); });
    return;
  }
  if (want > up_thru_wanted_) up_thru_wanted_ = want;
  else return;
  if (up_ && map_->get_up_thru(cfg_.whoami) < up_thru_wanted_)
    mon_->send(new MOSDAlive(map_->get_epoch(), up_thru_wanted_));
}

void Osd::wait_for_map(epoch_t e, std::function<void()> fn, ceph::ref_t<MOSDOp> op,
                       std::shared_ptr<net::Msgr2Conn> conn) {
  waiting_for_map_.emplace(e, MapWait{std::move(fn), std::move(op), std::move(conn)});
  want_map(e);
}

// Core 0 asks the monitors, unless it has the map (on its way to us).
void Osd::want_map(epoch_t e) {
  Osd* c0 = &core0();
  auto ask = [c0, e] {
    if (c0->epoch() < e) c0->need_maps(e);
  };
  if (c0 == this) ask();
  else c0->post(ask);
}

void Osd::send_boot() {
  if (!map_->exists(cfg_.whoami)) {
    std::cerr << "osd." << cfg_.whoami << " does not exist in the osdmap"
              << " (create it with 'ceph osd new')" << std::endl;
    return;
  }
  OSDSuperblock sb;
  sb.cluster_fsid = mon_->fsid();
  sb.osd_fsid = cfg_.osd_fsid;
  sb.whoami = cfg_.whoami;
  if (!maps_.empty()) {
    // The store may have fewer than 200, if it had no room.
    const auto fulls = map_store_ ? map_store_->fulls() : std::vector<epoch_t>();
    sb.insert_osdmap_epochs(std::max(epochs_.begin()->first, fulls.empty() ? 0 : fulls.front()), maps_.rbegin()->first);
  }
  auto* boot = new MOSDBoot(sb, map_->get_epoch(), up_epoch_, cfg_.public_addrs,
                            cfg_.public_addrs, cfg_.public_addrs, CEPH_FEATURES_ALL);
  auto addrs = stringify(cfg_.public_addrs);
  boot->metadata = {
      {"osd_objectstore", "nvosd"},
      {"osd_data", cfg_.store_path},
      {"hostname", cfg_.hostname},
      {"front_addr", addrs},
      {"back_addr", addrs},
      {"hb_front_addr", addrs},
      {"hb_back_addr", addrs},
      {"ceph_version", std::string("nvosd ") + nvosd::version() + " (Ceph v21.2.0 libraries)"},
      {"nvosd_version", nvosd::version()},
      {"ceph_release", "umbrella"},
  };
  mon_->send(boot);
  boot_.boot_sent();
  boot_retry_.sent(rt::Clock::now());
}

// Core 0. Boots when no new map will tell us to (see boot_retry.h).
rt::Task<void> Osd::boot_loop() {
  auto state = [this] {
    return BootRetry::State{.up = up_, .leaving = boot_.leaving() || stopping_, .have = map_ ? map_->get_epoch() : 0,
                            .may_boot = map_ && map_->exists(cfg_.whoami) && !map_->is_noup(cfg_.whoami) && may_boot()};
  };
  while (!stopping_) {
    // While we wait to boot, nobody else may ask the disk for anything.
    if (!up_ && !sh_.may_boot()) co_await store_->probe();
    if (stopping_) break;
    if (boot_retry_.ask(state(), rt::Clock::now()))
      mon_->newest_osdmap([this, state](std::optional<uint64_t> newest) {
        switch (boot_retry_.answered(state(), newest)) {
          case BootRetry::Next::kNothing: break;
          case BootRetry::Next::kGetMaps: need_maps(newest.value_or(0)); break;
          case BootRetry::Next::kBoot: send_boot(); break;
        }
      });
    co_await reactor_.sleep_for(std::chrono::seconds(1));
  }
}

rt::Task<std::shared_ptr<const PurgedSnaps::Set>> Osd::purged_snaps(int64_t pool) {
  struct Answer {
    rt::Event came;
    std::shared_ptr<const PurgedSnaps::Set> snaps;
  };
  auto a = std::make_shared<Answer>();
  Osd* o = &core0();
  o->post([this, o, a, pool, upto = epoch()] {
    o->purged_.ask(pool, upto, rt::Clock::now(), [this, a](auto snaps) {
      post([a, snaps] {
        a->snaps = snaps;
        a->came.set();
      });
    });
    if (!std::exchange(o->purged_loop_, true)) rt::spawn(o->purged_loop());
  });
  co_await a->came.wait();
  co_return a->snaps;
}

rt::Task<void> Osd::purged_loop() {
  while (!stopping_ && purged_.waits()) {
    co_await reactor_.sleep_for(std::chrono::milliseconds(500));
    if (!stopping_) purged_.tick(rt::Clock::now());
  }
  purged_loop_ = false;
}

// Snapshot trimming: once a snapshot is in the pool's removed-snaps queue,
// each primary removes the clones that no remaining snapshot needs (a
// write to their head, replicated like a client write), then marks the
// snapshots purged in its PG info, which reaches the monitor through the
// PG stats and the replicas through pg info. As Ceph's snap trimmer,
// without its SnapMapper: we find clones by scanning the PG's objects.
rt::Task<void> Osd::snap_trim_loop() {
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(2));
    if (!up_ || stopping_ || !map_) continue;
    if (map_->get_removed_snaps_queue().empty()) continue;
    std::vector<spg_t> pgids;
    std::erase_if(trim_later_, [](auto& p) { return p.second <= rt::Clock::now(); });
    for (auto& [pgid, pg] : pgs_)
      if (!trim_later_.count(pgid)) pgids.push_back(pgid);
    for (auto pgid : pgids) {
      if (!may_trim(map_->get_flags())) break;
      PG* pg = find_pg(pgid);
      if (!pg || !pg->can_trim() || pg->scrubbing()) continue;
      // The newest queue for each PG: a snapshot that is out of it by then must not be marked
      // purged again. And nothing of the map over a wait: trim_pg() can take longer than we
      // keep it (#142).
      const auto& queue = map_->get_removed_snaps_queue();
      auto q = queue.find(pgid.pool());
      if (q == queue.end()) continue;
      interval_set<snapid_t> to_trim;
      for (auto i = q->second.begin(); i != q->second.end(); ++i)
        to_trim.insert(i.get_start(), i.get_len());
      interval_set<snapid_t> done;
      done.intersection_of(to_trim, pg->ps().get_info().purged_snaps);
      to_trim.subtract(done);
      if (to_trim.empty()) continue;
      bool ok = co_await trim_pg(pgid, to_trim);
      pg = find_pg(pgid);
      if (!ok || !pg) continue;
      pg->ps().adjust_purged_snaps([&](interval_set<snapid_t>& p) { p.union_of(to_trim); });
      pg->publish_stats_to_osd();
      ++stats_.snaps_trimmed;
    }
  }
}

rt::Task<bool> Osd::trim_pg(spg_t pgid, const interval_set<snapid_t>& to_trim) {
  PG* pg = find_pg(pgid);
  const pg_pool_t* pool = map_->get_pg_pool(pgid.pool());
  if (!pg || !pool) co_return false;
  hobject_t begin = pgid.pgid.get_hobj_start(), end = pg_objects_end(pgid.pgid, pool->get_pg_num());
  // Until the end, or a later pass begins with a new listing: an object that is missing
  // cannot be seen here, and says nothing about its clones (#143).
  const epoch_t interval = pg->ps().get_info().history.same_interval_since;
  auto go_on = [&] {
    PG* p = find_pg(pgid);
    return p && p->ps().get_info().history.same_interval_since == interval && p->can_trim();
  };
  // Heads with clones.
  std::vector<hobject_t> heads;
  for (hobject_t next = begin; next < end;) {
    auto batch = co_await store_->list(next, end, 1024, &next);
    for (auto& o : batch) {
      if (o.pool != int64_t(pgid.pool())) { next = end; break; }
      if (o.snap != CEPH_NOSNAP || is_pgmeta(o)) continue;
      co_await store_->warm(o);
      const store::OnodeRef on = store_->lookup(o);
      if (on && on->xattrs.count(kSnapsetAttr)) heads.push_back(o);
    }
  }
  size_t damaged = 0;
  for (auto& head : heads) {
    if (!may_trim(map_->get_flags())) co_return false;  // (the rest once it is unset)
    bool bad = false;
    const int r = co_await trim_object(pgid, head, to_trim, go_on, &bad);
    damaged += bad;
    if (r < 0) co_return false;
  }
  if (!go_on()) co_return false;
  if (damaged) {  // each pass looks at all objects: not again at once
    constexpr auto kLater = std::chrono::minutes(1);
    trim_later_[pgid] = rt::Clock::now() + kLater;
    std::cerr << "pg " << pgid << ": snapshots stay: " << damaged
              << " objects with a damaged version; trying again in a minute" << std::endl;
  }
  co_return damaged == 0;  // (the snapshots are marked purged with no wait after this)
}

rt::Task<int> Osd::trim_object(spg_t pgid, const hobject_t& head, const interval_set<snapid_t>& to_trim,
                               std::function<bool()> go_on, bool* damaged) {
  ObjLock* l = co_await lock_obj(head, true);
  co_await store_->warm(head);
  int r = 0;
  PG* pg = find_pg(pgid);
  if (!go_on() || pg->scrub_blocks(head)) {
    unlock_obj(head, l);
    co_return -EAGAIN;
  }
  pg->write_started(head);
  const store::OnodeRef on = store_->lookup(head);
  if (on) {
    SnapSet ss = load_snapset(on);
    const bool whiteout = is_whiteout(on);
    coll_t c(pgid);
    auto g = [&](snapid_t s) {
      hobject_t o = head;
      o.snap = s;
      return ghobject_t(o, ghobject_t::NO_GEN, pgid.shard);
    };
    ObjectStore::Transaction t;
    const int64_t clones = ss.clones.size(), bytes = clone_bytes(ss);
    std::vector<snapid_t> removed;
    const bool changed = trim_clones(ss, [&](snapid_t s) { return to_trim.contains(s); }, &removed);
    const bool nothing_left = whiteout && ss.clones.empty();  // (perhaps since before: remove_whiteout())
    for (auto cid : removed) t.remove(c, g(cid));
    PG::WriteInfo w = before_write(on);
    if ((changed || nothing_left) && w.damaged) {
      pg->report_damaged(head);
      *damaged = true;
    } else if (changed || nothing_left) {
      w.exists = w.existed;
      w.stored = whiteout && !ss.clones.empty();
      w.new_size = w.old_size;
      w.clones = int64_t(ss.clones.size()) - clones;
      w.clone_bytes = clone_bytes(ss) - bytes;
      if (nothing_left) {
        t.remove(c, g(CEPH_NOSNAP));
      } else {
        ceph::bufferlist bl;
        ss.encode(bl);
        t.setattr(c, g(CEPH_NOSNAP), kSnapsetAttr, bl);
      }
      utime_t mtime = ceph_clock_now();
      if (auto it = on->xattrs.find(kMtimeAttr); it != on->xattrs.end()) {
        auto p = it->second.cbegin();
        mtime.decode(p);
      }
      osd_reqid_t reqid(entity_name_t::OSD(cfg_.whoami), 0, ++trim_tid_ * sh_.nshards + shard_);
      eversion_t v;
      version_t uv;
      const store::Need need = store::need_at_most(t);  // (no clone)
      r = co_await pg->submit_write(head, reqid, mtime, std::move(t), w, &v, &uv, need);
    }
  }
  if (PG* p = find_pg(pgid)) p->write_finished(head);
  unlock_obj(head, l);
  co_return r;
}

rt::Task<void> Osd::remove_whiteout(spg_t pgid, hobject_t oid) {
  PG* pg = find_pg(pgid);
  if (!pg) co_return;
  const epoch_t interval = pg->ps().get_info().history.same_interval_since;
  auto go_on = [&] {
    PG* p = find_pg(pgid);
    return !stopping_ && p && p->ps().get_info().history.same_interval_since == interval && p->ps().is_primary() &&
           p->ps().is_active() && !p->is_missing_anywhere(oid);
  };
  const interval_set<snapid_t> none;
  for (bool damaged = false; co_await trim_object(pgid, oid, none, go_on, &damaged) == -EAGAIN && go_on();)
    co_await reactor_.sleep_for(std::chrono::seconds(1));
}

rt::Task<void> Osd::remove_whiteouts(spg_t pgid, std::vector<hobject_t> oids) {
  for (auto& oid : oids) co_await remove_whiteout(pgid, oid);
}

// The mgr takes the PG's primary from its map, which can be newer than ours.
void Osd::handle_scrub_request(spg_t pgid, epoch_t e, bool deep, bool repair) {
  if (stopping_) return;
  if (!map_ || e > map_->get_epoch()) {
    wait_for_map(e, [this, pgid, e, deep, repair] { handle_scrub_request(pgid, e, deep, repair); });
    return;
  }
  if (PG* pg = find_pg(pgid)) return pg->request_scrub(deep, repair);
  if (!map_->pg_exists(pgid.pgid)) return;  // (nothing to ask again)
  say_not_scrubbed(pgid, repair,
                   map_->get_pg_acting_primary(pgid.pgid) == cfg_.whoami ? "the PG is not on this OSD yet"
                                                                         : "another OSD is its primary");
}

// Scrubs: one at a time on this core, and at most one begins each second.
rt::Task<void> Osd::scrub_sched_loop() {
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(1));
    if (up_ && !stopping_) start_next_scrub(ceph_clock_now());
  }
}

bool Osd::start_next_scrub(utime_t now) {
  struct {
    PG* pg = nullptr;
    ScrubTurn turn;
  } request, periodic;
  for (auto& [id, pg] : pgs_) {
    if (pg->scrubbing()) return false;
    const auto t = pg->scrub_turn(now);
    if (!t) continue;
    auto& first = t->asked ? request : periodic;
    if (!first.pg || t->before(first.turn)) first = {pg.get(), *t};
  }
  // Requests that keep coming do not hold up the periodic ones for ever.
  const bool ask = request.pg && !(periodic.pg && requests_in_a_row_ >= kRequestsInARow);
  requests_in_a_row_ = ask ? std::min(requests_in_a_row_ + 1, kRequestsInARow) : periodic.pg ? 0 : requests_in_a_row_;
  const auto& next = ask ? request : periodic;
  if (next.pg) next.pg->start_scrub(next.turn, now);
  return next.pg != nullptr;
}

void Osd::say_not_scrubbed(spg_t pgid, bool repair, const char* why) {
  OstreamTemp(CLOG_ERROR, &clog_sink()) << "pg " << pgid << ": the " << (repair ? "repair" : "scrub")
                                            << " that was asked for is not done: " << why << "; ask for it again";
}

rt::Task<void> Osd::watch_sweep_loop() {
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(5));
    // (A client that was told to keep its ops keeps its pings, too.)
    watches_->sweep([this](const net::Msgr2Conn& c, const hobject_t& o) {
      if (backoffs_.empty() || !map_ || !map_->have_pg_pool(o.pool)) return false;
      const spg_t pg(map_->raw_pg_to_pg(pg_t(o.get_hash(), o.pool)));
      return backoffs_.keeps(&c, pg, o.get_head());
    });
  }
}

// Pools of which a PG here is_unsplit(): also a copy that stays although the PG is on other OSDs now,
// whose own copies were made with the new pg_num and tell nothing.
std::set<int64_t> Osd::unsplit_pools() const {
  std::set<int64_t> all;
  for (auto& [id, pg] : pgs_)
    if (map_->have_pg_pool(id.pool()) && is_unsplit(id.pgid, store_->collection_bits(coll_t(id)), map_->get_pg_num(id.pool())))
      all.insert(id.pool());
  return all;
}

// Every core, every second: its primary PGs' stats, last_epoch_clean and
// store space, for core 0 to send.
rt::Task<void> Osd::report_loop() {
  uint64_t seq = 0;
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(1));
    if (!stopping_) look_at_history_options();
    if (!stopping_ && map_) let_maps_go();
    if (!up_ || stopping_) continue;
    // Publishing changes PG info outside its fast part: the next write of
    // each PG then persists the whole info. Once per mgr report is enough.
    bool publish = ++seq % std::max<int64_t>(1, cct_->_conf.get_val<int64_t>("mgr_stats_period")) == 1;
    OsdShared::CoreReport r;
    r.unsplit = unsplit_pools();
    for (auto& [id, pg] : pgs_) {
      if (!pg->ps().is_primary()) continue;
      pg->check_resent();
      if (publish || !pg->stats()) pg->publish_stats_to_osd();
      if (auto s = pg->stats()) r.pg_stat[id.pgid] = *s;
      r.primary_pgs.push_back(id.pgid);
      epoch_t lec = pg->ps().get_info().history.last_epoch_clean;
      r.min_lec = r.primary_pgs.size() == 1 ? lec : std::min(r.min_lec, lec);
    }
    r.store = store_->stats();
    r.pgs = pgs_.size();
    say_room_lost();  // (PGs came)
    // (Not at once for a log that waits: it may wait only for shares to run out, and
    // the full flag stops the clients of all OSDs.)
    r.room = has_usual_room() && !pg_commits_.short_of_room(kLogMayWait);
    r.valid = true;
    std::lock_guard l(sh_.report_lock);
    sh_.reports[shard_] = std::move(r);
  }
}

// Core 0, every second: the OSD's PG and OSD stats, for the mgr.
rt::Task<void> Osd::stats_loop() {
  uint64_t seq = 0;
  double used = 0;
  bool room = true;
  uint64_t reread_told = 0;
  nvosd::FullReport full_report;
  CompressionNotice compression;
  PgNumNotice pg_num;
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(1));
    if (mon_ && !stopping_) sh_.post_clog();
    if (!up_ || stopping_) continue;
    ++seq;
    auto m = ceph::make_message<MPGStats>(mon_->fsid(), map_->get_epoch());
    auto& os = m->osd_stat;
    std::set<int64_t> pools, unsplit;
    {
      // Each core's PGs live in its own region of the device: the OSD is
      // as full as its fullest core. Report the space that way, so the
      // cluster's full ratios (nearfull, backfillfull, full) stop writes
      // before any core's region fills, not only the device as a whole.
      // (Full for new writes: a store's index takes space along with its
      // data, and more when it is written anew.)
      std::lock_guard l(sh_.report_lock);
      double free_frac = 1;
      uint64_t reread = 0;
      room = true;
      for (auto& r : sh_.reports) {
        if (!r.valid) continue;
        for (auto& [pgid, st] : r.pg_stat) m->pg_stat[pgid] = st;
        for (auto& pgid : r.primary_pgs) pools.insert(pgid.pool());
        unsplit.insert(r.unsplit.begin(), r.unsplit.end());
        os.statfs.total += r.store.data_bytes_total;
        os.statfs.data_stored += r.store.data_bytes_used;
        os.num_pgs += r.pgs;
        reread += r.store.reread_ok;
        free_frac = std::min(free_frac, 1 - r.store.fullness);
        room = room && r.room;
      }
      os.statfs.available = uint64_t(free_frac * os.statfs.total);
      os.statfs.allocated = os.statfs.total - os.statfs.available;
      used = 1 - free_frac;
      if (reread > reread_told) {  // a device to look at
        std::cerr << "osd." << cfg_.whoami << ": " << reread - reread_told
                  << " reads of the disk failed, and were good when repeated (" << reread
                  << " since the start)" << std::endl;
        reread_told = reread;
      }
    }
    send_full_state(used, room, &full_report);
    auto tell = [&](const char* check, PoolNotice::Say say) {
      for (auto& l : say.log) std::cerr << "osd." << cfg_.whoami << ": " << l << std::endl;
      for (auto& l : say.cluster_log) OstreamTemp(CLOG_WARN, &clog_sink()) << l;
      if (!say.health.empty()) os.os_alerts[cfg_.whoami][check] = std::move(say.health);
    };
    tell(kNoCompression, compression.look(*map_, cfg_.whoami, pools, own_compression(cct_)));
    tell(kPgNumChange, pg_num.look(*map_, cfg_.whoami, pools, unsplit));
    for (auto& pgid : merges_to_refuse(*map_, cfg_.whoami))
      mon_->send(new MOSDPGReadyToMerge(pgid, {}, {}, 0, 0, false, map_->get_epoch()));
    os.up_from = up_epoch_;
    os.seq = (uint64_t(up_epoch_) << 32) | seq;
    os.num_osds = 1;
    os.num_shards_repaired = sh_.reads_repaired;  // (many: OSD_TOO_MANY_REPAIRS)
    mon_->set_stats(std::move(m));
  }
}

// As ceph-osd: tell the monitors when the OSD (its fullest core) passes the
// map's nearfull / backfillfull / full ratios, or drops back below them. The
// map then carries it: health warnings, and the pools' full flags that stop
// clients' writes with an answer (without them, writes past the failsafe
// ratio are dropped and the clients only wait). See FullReport.
void Osd::send_full_state(double used, bool room, nvosd::FullReport* report) {
  report->must_show(sh_.was_full.exchange(0));
  if (!map_ || !map_->exists(cfg_.whoami)) return;
  const unsigned by_use = nvosd::full_state(used, map_->get_nearfull_ratio(), map_->get_backfillfull_ratio(),
                                            map_->get_full_ratio(), cct_->_conf->osd_failsafe_full_ratio);
  const unsigned before = report->sent();
  const auto send = report->next(by_use, room, nvosd::full_bits(map_->get_state(cfg_.whoami)), map_->get_epoch(),
                                 rt::Clock::now());
  if (report->sent() != before) {
    std::set<std::string> ss;
    OSDMap::calc_state_set(report->sent(), ss);
    ldout(cct_, 0) << "full state " << (ss.empty() ? std::string("none") : *ss.begin()) << ", "
            << int(used * 100 + 0.5) << "% used" << dendl;
  }
  if (send) mon_->send(new MOSDFull(map_->get_epoch(), *send));
}

// Every few seconds: a recovery that hangs gives up its turn. And, when it changed,
// how many of our primary PGs are in which state (and how many replica PGs we hold).
rt::Task<void> Osd::pg_summary_loop() {
  std::string last;
  uint64_t lat_ticks = 0;
  StoreWaits waits;
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(3));
    recovery_turns_.end_old();
    if (store_)
      if (auto w = waits.report(store_->stats(), std::chrono::steady_clock::now()); !w.empty())
        std::cerr << "osd." << cfg_.whoami << (sh_.nshards > 1 ? "/" + std::to_string(shard_) : std::string()) << ": "
                  << w << std::endl;
    std::map<std::string, int> states;
    int replicas = 0;
    for (auto& [id, pg] : pgs_) {
      if (pg->ps().is_primary()) ++states[pg_state_string(pg->ps().get_state())];
      else ++replicas;
    }
    std::string line;
    for (auto& [st, n] : states) line += " " + std::to_string(n) + " " + st;
    line += "; " + std::to_string(replicas) + " replica";
    size_t held = 0;
    for (auto& [id, ops] : held_) held += ops.size();
    if (held || !waiting_for_map_.empty())
      line += "; ops held: " + std::to_string(held) + " for PGs, " +
              std::to_string(waiting_for_map_.size()) + " for maps";
    if (!backoffs_.empty()) line += "; clients told to wait: " + std::to_string(backoffs_.size());
    if (line != last) {
      std::cout << "osd." << cfg_.whoami
                << (sh_.nshards > 1 ? "/" + std::to_string(shard_) : std::string()) << " e"
                << epoch() << " primary PGs:" << line << std::endl;
      last = line;
    }
    if (g_lat_enabled && (g_write_lat.total.count || g_write_lat.replica.count || g_read_lat.total.count) &&
        ++lat_ticks % 3 == 0) {
      auto line = [](const char* name, const LatHist& h) {
        if (!h.count) return;
        std::cerr << "  " << name << ": n=" << h.count << " avg=" << int(h.sum_us / h.count)
                  << " p50<" << int(h.pct(0.5)) << " p99<" << int(h.pct(0.99))
                  << " p99.9<" << int(h.pct(0.999)) << " us\n";
      };
      std::cerr << "osd." << cfg_.whoami << (sh_.nshards > 1 ? "/" + std::to_string(shard_) : std::string())
                << " timing at " << ceph_clock_now() << "\n";
      if (g_write_lat.total.count || g_write_lat.replica.count)
        std::cerr << "osd." << cfg_.whoami << " write latency (primary):\n";
      line("received->arrival (hop to the PG's core)", g_write_lat.hop);
      line("arrival->submit", g_write_lat.queue);
      line("submit->local commit", g_write_lat.local);
      line("submit->last replica", g_write_lat.replicas);
      line("arrival->reply", g_write_lat.total);
      line("replica: received->committed", g_write_lat.replica);
      line("primary: submit->repops sent", g_write_lat.sends);
      line("store commit (all PG txns)", g_write_lat.store);
      line("append_log", g_write_lat.append_log);
      line("translate", g_write_lat.translate);
      line("primary: repop sent->reply received", g_write_lat.rep_rtt);
      line("primary: reply received->handled", g_write_lat.rep_ack);
      line("replica: received->queued", g_write_lat.rep_pre);
      line("replica: committed->reply sent", g_write_lat.rep_post);
      line("replica: received->reply sent", g_write_lat.rep_total);
      line("replica: decode", g_write_lat.rep_decode);
      line("replica: update_stats", g_write_lat.rep_stats);
      line("replica: append_log", g_write_lat.rep_append);
      line("replica: queue_transaction", g_write_lat.rep_queue);
      line("store commit, sync part", g_write_lat.store_submit);
      {
        auto& ss = net::g_send_stats;
        auto avg = [](double s, uint64_t n) { return n ? s / n : 0.0; };
        std::cerr << "  msgr: sent " << ss.n << " encode " << avg(ss.encode_us, ss.n) << " frame "
                  << avg(ss.frame_us, ss.n) << " write " << avg(ss.write_us, ss.n) << " us/msg ("
                  << ss.writes << " writes); received " << ss.rx << " decode "
                  << avg(ss.decode_us, ss.rx) << " handle " << avg(ss.handle_us, ss.rx)
                  << " us/msg\n";
        ss = net::SendStats();
        auto& as = rt::g_aio_stats;
        std::cerr << "  aio: " << as.n << " I/Os in " << as.calls << " io_submit, "
                  << (as.calls ? as.submit_ns / 1000.0 / as.calls : 0) << " us per call; "
                  << as.slow << " over 20 us, " << (as.slow ? as.slow_ns / 1000.0 / as.slow : 0)
                  << " us each\n";
        as = rt::AioStats();
        auto& cp = store::g_commit_prof;
        auto per = [](uint64_t ns, uint64_t n) { return n ? double(ns) / n / 1000.0 : 0.0; };
        if (cp.n)
          std::cerr << "  commit cpu: ops " << cp.ops_ns / cp.n / 1000.0 << " record "
                    << cp.rec_ns / cp.n / 1000.0 << " apply " << cp.apply_ns / cp.n / 1000.0
                    << " us; applied->durable " << per(cp.durable_ns, cp.n) << " us; "
                    << cp.groups << " log writes, " << per(cp.group_write_ns, cp.groups) << " us each; "
                    << cp.flushes << " flushes, " << per(cp.flush_ns, cp.flushes) << " us each; data "
                    << cp.direct_bytes / 1048576 << " MiB as it came, " << cp.copied_bytes / 1048576 << " MiB copied\n";
        cp = store::CommitProf();
        if (g_read_lat.total.count) {
          std::cerr << "osd." << cfg_.whoami << " read latency:\n";
          line("received->arrival (hop to the PG's core)", g_read_lat.hop);
          line("arrival->reply", g_read_lat.total);
          line("store reads in it", g_read_lat.store);
        }
        g_read_lat = ReadLat();
        auto& rp = store::g_read_prof;
        if (rp.n)
          std::cerr << "  store read: " << rp.n << " reads, " << per(rp.total_ns, rp.n) << " us each; "
                    << rp.hits << " units from the cache, " << rp.misses << " from the disk, "
                    << per(rp.disk_ns, rp.n) << " us per read waiting for it; checksums "
                    << per(rp.check_ns, rp.n) << " us per read; " << rp.index_reads
                    << " waited for index pages (" << per(rp.index_ns, rp.index_reads) << " us each), "
                    << rp.unwritten_waits << " for data being written (" << per(rp.unwritten_ns, rp.unwritten_waits)
                    << " us each)\n";
        rp = store::ReadProf();
        auto st = store_->stats();
        std::cerr << "  store: " << st.checkpoints << " checkpoints, last " << st.last_ckpt_bytes / 1024
                  << " KiB in " << st.last_ckpt_us / 1000 << " ms; log " << st.log_used / 1048576
                  << " of " << st.log_size / 1048576 << " MiB; " << st.log_waits
                  << " commits waited for log space, " << st.log_wait_us / 1000 << " ms in all; "
                  << st.room_waits << " for free space, " << st.room_wait_us / 1000 << " ms\n";
        std::cerr << "  cache: " << st.cache_hits << " hits, " << st.cache_misses << " misses, "
                  << st.cache_bytes / 1048576 << " MiB held\n";
        std::cerr << "  index: " << st.index_bytes / 1048576 << " MiB on disk, "
                  << st.index_memory / 1048576 << " in memory (" << st.index_changes / 1048576
                  << " of it changes), " << st.index_misses << " pages read, " << st.memory_waits
                  << " commits waited for memory\n";
      }
      for (auto& w : g_slowest)
        std::cerr << "  slow: total " << int(w.total) << " sent " << int(w.sent) << " logged "
                  << int(w.logged) << " queued " << int(w.queued) << " local " << int(w.local)
                  << " replicas " << int(w.replicas) << "\n";
      g_slowest.clear();
      g_write_lat = WriteLat();
    }
    // Slow writes: which shards they wait for.
    for (auto& [id, pg] : pgs_) pg->report_slow_writes(std::chrono::seconds(5));
  }
}

// Core 0: beacons, with the oldest last_epoch_clean of our primary PGs
// (so the monitors can trim maps).
rt::Task<void> Osd::beacon_loop() {
  auto interval = cct_->_conf.get_val<int64_t>("osd_beacon_report_interval");
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(interval));
    if (up_ && map_ && !stopping_) {
      epoch_t min_lec = map_->get_epoch();
      std::vector<pg_t> pgs;
      {
        std::lock_guard l(sh_.report_lock);
        for (auto& r : sh_.reports) {
          if (!r.valid) continue;
          if (!r.primary_pgs.empty()) min_lec = std::min(min_lec, r.min_lec);
          pgs.insert(pgs.end(), r.primary_pgs.begin(), r.primary_pgs.end());
        }
      }
      auto* b = new MOSDBeacon(map_->get_epoch(), min_lec, ceph_clock_now(), interval);
      b->pgs = std::move(pgs);
      mon_->send(b);
    }
  }
}

// -------------------------------------------------------------------- PGs

bool Osd::pool_deleted(const OSDMap* m, int64_t pool) {
  return pool >= 0 && m && !m->have_pg_pool(pool) && pool <= int64_t(m->get_pool_max());
}

// Builds before #114 could write a PG's info once more after the last transaction of its removal: then its pgmeta
// object is there again, with its epoch and info and nothing else, and the PG has no objects. (biginfo is there too if
// snapshots that the PG had trimmed were purged in that moment. In a store that keeps collections
// that write was refused.) Anything more, or less, is a PG that is damaged.
bool Osd::is_left_over(spg_t pgid, const store::OnodeRef& on, unsigned pg_num) const {
  if (store_->keeps_collections()) return false;
  std::map<std::string, ceph::bufferlist> kv;
  store_->omap_scan(*on, "", true, [&](std::string_view k, std::string_view v) {
    kv[std::string(k)].append(v);
    return kv.size() <= 3;
  });
  const std::string epoch(epoch_key), small(info_key), big(biginfo_key);
  if (!kv.contains(epoch) || !kv.contains(small) || kv.size() != 2 + kv.count(big)) return false;
  pg_info_t info;
  try {
    auto p = kv[small].cbegin();
    decode(info, p);
    if (kv.contains(big)) {
      PastIntervals past;
      p = kv[big].cbegin();
      decode(past, p);
      decode(info.purged_snaps, p);
    }
  } catch (const ceph::buffer::error&) {
    return false;
  }
  if (info.pgid != pgid || !info.last_backfill.is_min()) return false;  // (a removal begins with that)
  // No object, clone, or piece of a recovery. They are next to each other, and the first two tell.
  const hobject_t start = pgid.pgid.get_hobj_start(), meta = pgid.make_pgmeta_oid().hobj;
  hobject_t temp = start;
  temp.pool = hobject_t::get_temp_pool(start.pool);
  const unsigned bits = pgid.get_split_bits(pg_num);
  for (const hobject_t& from : {start, temp}) {
    hobject_t next;
    for (auto& o : store_->list_range(from, hobject_t::get_max(), 2, &next))
      if (o != meta && o.pool == from.pool && pgid.pgid.contains(bits, o)) return false;
  }
  return true;
}

void Osd::load_pgs() {
  std::set<int64_t> deleted_pools;
  std::vector<hobject_t> metas;
  // (With its pool deleted nobody asks for it, and what it has is purged below.)
  auto not_loaded = [&](spg_t pgid, std::string why) {
    if (pool_deleted(pgid.pool())) return;
    std::cerr << "pg " + stringify(pgid) + ": cannot load: " + why + "\n" << std::flush;
    sh_.not_loaded.add(shard_, pgid, std::move(why));
  };
  hobject_t next;
  if (store_->keeps_collections()) {
    // Each PG is a collection, and a look at each pool's first object tells
    // which pools there are: a start does not read every object's name.
    for (auto& c : store_->list_collections()) {
      spg_t pgid;
      if (!c.is_pg(&pgid)) continue;
      hobject_t o = pgid.make_pgmeta_oid().hobj;
      if (store_->lookup(o)) metas.push_back(o);
      else not_loaded(pgid, "its collection has no pgmeta object");  // (they are made and removed together)
    }
    std::sort(metas.begin(), metas.end());
    for (hobject_t from;; ) {
      auto first = store_->list_range(from, hobject_t::get_max(), 1, &next);
      if (first.empty()) break;
      const int64_t pool = first[0].pool;
      if (pool_deleted(pool)) deleted_pools.insert(pool);
      from = hobject_t(object_t(), "", 0, 0, pool + 1, "");
    }
  } else for (hobject_t from; !from.is_max(); from = next) {
    auto batch = store_->list_range(from, hobject_t::get_max(), 10000, &next);
    for (auto& o : batch) {
      if (is_pgmeta(o)) metas.push_back(o);
      // Objects of a pool our map says was deleted (pool ids are never
      // reused), with or without their PG: left by a removal that did not
      // see them (a PG removed with a pg_num it never split to).
      if (pool_deleted(o.pool))
        deleted_pools.insert(o.pool);
    }
    if (batch.empty()) break;
  }
  for (auto& o : metas) {
    spg_t pgid(pg_t(o.get_hash(), o.pool));
    if (sh_.shard_of(pgid) != shard_) {
      not_loaded(pgid, "it is in the store of core " + std::to_string(shard_) + ", not of core " +
                           std::to_string(sh_.shard_of(pgid)));
      continue;
    }
    const store::OnodeRef on = store_->lookup(o);
    epoch_t pe = 0;
    if (ceph::bufferlist v; store_->omap_get(*on, epoch_key, &v)) {
      try {
        auto p = v.cbegin();
        decode(pe, p);
      } catch (const ceph::buffer::error& e) {
        not_loaded(pgid, std::string("corrupt epoch: ") + e.what());
        continue;
      }
    } else {
      not_loaded(pgid, "no epoch");
      continue;
    }
    OSDMapRef pmap = get_map(pe);
    bool gone = false;
    if (auto next = maps_.lower_bound(pe); !pmap && next != maps_.end()) {
      gone = true;
      pmap = next->second;
    }
    if (pmap && !pmap->have_pg_pool(pgid.pool()) && map_ && !map_->have_pg_pool(pgid.pool())) {
      // Its pool was deleted while the PG was being removed: finish that
      // without the PG (pool ids are never reused).
      deleted_pools.insert(pgid.pool());
      continue;
    }
    if (!pmap || !pmap->have_pg_pool(pgid.pool())) {
      not_loaded(pgid, "no osdmap for its epoch " + std::to_string(pe));
      continue;
    }
    auto pg = std::make_unique<PG>(*this, pgid, pmap);
    std::string err;
    if (int r = pg->load(&err); r < 0) {
      if (is_left_over(pgid, on, pmap->get_pg_num(pgid.pool())))
        std::cerr << "pg " + stringify(pgid) + ": only its info is there, of a removal by an older build: as if it were not\n" << std::flush;
      else
        not_loaded(pgid, err);
      continue;
    }
    // The monitors had trimmed what is between (then all PGs were clean, and it does not matter), or a build before
    // #241 dropped it while it ran without this PG. Which, their oldest map would tell: not asked yet (#250).
    if (gone && !pool_deleted(pgid.pool()))
      OstreamTemp(CLOG_WARN, &clog_sink())
          << "pg " << pgid.pgid << ": the osdmap of its epoch " << pe << " is gone here; using " << pmap->get_epoch()
          << ". Who had the PG in between is not known";
    PeeringCtx ctx;
    pg->handle_initialize(ctx);
    for (epoch_t e = pmap->get_epoch() + 1; map_ && e <= map_->get_epoch(); ++e)
      if (auto m = get_map(e)) pg->advance_map(m, ctx);
    pg->activate_map(ctx);
    auto* raw = pg.get();
    pgs_[pgid] = std::move(pg);
    ++sh_.total_pgs;
    raw->dispatch(ctx);
  }
  if (!pgs_.empty())
    std::cout << "loaded " << pgs_.size() << " PGs"
              << (sh_.nshards > 1 ? " on core " + std::to_string(shard_) : std::string())
              << std::endl;
  say_room_lost();
  // A loaded PG of a deleted pool deletes itself (PeeringState): leave
  // its pool to it; what it leaves, the next start sweeps.
  for (auto& [pgid, pg] : pgs_) deleted_pools.erase(pgid.pool());
  if (!deleted_pools.empty()) rt::spawn(purge_pools_once_loaded(std::move(deleted_pools)));
  if (sh_.not_loaded.loaded(shard_)) say_not_loaded();
}

// The last core, for all. In the cluster log, as nobody may look at ours. (What is said before there is a session is
// sent then.)
void Osd::say_not_loaded() {
  constexpr size_t kMost = 10;
  size_t n = 0;
  const auto all = sh_.not_loaded.all();
  if (!all.empty() && (sh_.short_cores > 0 || cfg_.boot_without_room))
    std::cerr << "osd." + std::to_string(cfg_.whoami) + " does not boot while it has a PG that it cannot load, whatever is said "
                 "of room for a PG log: not with --boot-without-room, nor out with noin\n" << std::flush;
  for (auto& [pgid, why] : all) {
    OstreamTemp o(CLOG_ERROR, &clog_sink());
    o << "osd." << cfg_.whoami << " stays down: pg " << pgid.pgid << " is in its store, but cannot be loaded: " << why;
    if (++n == kMost && all.size() > kMost) {
      o << "; and " << all.size() - kMost << " more, which are in the log of the OSD";
      break;
    }
  }
}

void Osd::forget_not_loaded() {
  std::set<int64_t> pools;
  for (auto& [pgid, why] : sh_.not_loaded.of(shard_)) {
    if (!pool_deleted(pgid.pool())) continue;
    std::cerr << "pg " + stringify(pgid) + ", which could not be loaded: its pool is deleted\n" << std::flush;
    pools.insert(pgid.pool());
    sh_.not_loaded.remove(shard_, pgid);
  }
  if (!pools.empty()) rt::spawn(purge_pools_once_loaded(std::move(pools)));
}

rt::Task<void> Osd::purge_pools_once_loaded(std::set<int64_t> pools) {
  // (A loaded PG of such a pool removes itself first, and only what is its own.)
  auto wait = [&] {
    return !sh_.not_loaded.all_loaded() ||
           std::any_of(pgs_.begin(), pgs_.end(), [&](auto& p) { return pools.contains(p.first.pool()); });
  };
  while (!stopping_ && wait()) co_await reactor_.sleep_for(std::chrono::milliseconds(100));
  if (stopping_) co_return;
  for (int64_t pool : pools) rt::spawn(purge_pool(pool));
}

// Remove every object of a deleted pool, a batch per commit.
rt::Task<void> Osd::purge_pool(int64_t pool) {
  hobject_t begin(object_t(), "", 0, 0, pool, "");
  hobject_t end(object_t(), "", 0, 0, pool + 1, "");
  const std::string what = "purging pool " + std::to_string(pool) + ": ";
  Purge how;
  how.most = std::clamp<uint32_t>(cct_->_conf->osd_target_transaction_size, 256, kMaxRemovals);
  how.stopping = [this] { return stopping_; };
  how.sleep = [this](std::chrono::milliseconds d) -> rt::Task<void> { co_await reactor_.sleep_for(d); };
  how.say = [what](const std::string& m) { std::cerr << what + m + "\n" << std::flush; };
  uint64_t removed = 0;
  const int r = co_await purge(*store_, begin, end, how, &removed);
  if (r < 0) {
    how.say(cpp_strerror(r));
    co_return;
  }
  if (stopping_) co_return;  // the next start goes on
  if (removed) co_await store_->checkpoint();  // releases their blocks
  std::cout << "purged deleted pool " << pool << ": " << removed << " objects" << std::endl;
}

void Osd::handle_pg_create(ceph::ref_t<MOSDPGCreate2> m) {
  for (auto& [pgid, when] : m->pgs) {
    auto q = m->pg_extra.find(pgid);
    if (q == m->pg_extra.end()) continue;
    auto& [history, pi] = q->second;
    if (!pi.empty() && m->epoch < pi.get_bounds().second) continue;
    last_pg_create_epoch_ = std::max(last_pg_create_epoch_, m->epoch);
    core(sh_.shard_of(pgid)).queue_pg_event(pgid, std::make_shared<PGPeeringEvent>(
                             m->epoch, m->epoch, NullEvt(), true,
                             new PGCreateInfo(pgid, m->epoch, history, pi, true)));
  }
}

rt::Task<Osd::ObjLock*> Osd::lock_obj(const hobject_t& oid, bool drain) {
  auto& lock = object_locks_[oid];
  if (!lock) lock = std::make_unique<ObjLock>();
  ObjLock* l = lock.get();  // stays: not idle while we wait or hold it
  co_await l->m.lock();
  // A reader waits for every write in flight; a pipelined write for room
  // (at most kPipelineDepth committing per object: a flood of writes to
  // one object does not all go to the store at once).
  const int limit = drain ? 0 : kPipelineDepth - 1;
  while (l->committing > limit) {
    rt::Event ev;
    l->drained = &ev;
    l->wait_limit = limit;
    co_await ev.wait();
  }
  co_return l;
}

void Osd::unlock_obj(const hobject_t& oid, ObjLock* l) {
  l->m.unlock();
  if (l->idle()) object_locks_.erase(oid);
}

void Osd::commit_done(const hobject_t& oid, ObjLock* l) {
  if (--l->committing <= l->wait_limit && l->drained) std::exchange(l->drained, nullptr)->set();
  if (l->idle()) object_locks_.erase(oid);
}

rt::Task<void> Osd::lock_object(const hobject_t& oid) { co_await lock_obj(oid, true); }

void Osd::unlock_object(const hobject_t& oid) {
  auto it = object_locks_.find(oid);
  if (it == object_locks_.end()) return;
  unlock_obj(oid, it->second.get());
}

void Osd::after(float delay, std::function<void()> fn) {
  rt::spawn_fn([this, delay, fn = std::move(fn)]() -> rt::Task<void> {
    co_await reactor_.sleep_for(std::chrono::microseconds(int64_t(delay * 1e6)));
    if (!stopping_) fn();
  });
}

void Osd::queue_pg_event(spg_t pgid, PGPeeringEventRef evt, float delay) {
  if (stopping_) return;
  if (delay > 0) {
    rt::spawn_fn([this, pgid, evt = std::move(evt), delay]() -> rt::Task<void> {
      co_await reactor_.sleep_for(std::chrono::microseconds(int64_t(delay * 1e6)));
      queue_pg_event(pgid, evt);
    });
    return;
  }
  reactor_.post([this, pgid, evt = std::move(evt)]() mutable { run_pg_event(pgid, std::move(evt)); });
}

void Osd::run_pg_event(spg_t pgid, PGPeeringEventRef evt) {
  if (stopping_) return;
  if (!map_ || evt->get_epoch_sent() > map_->get_epoch()) {
    wait_for_map(evt->get_epoch_sent(), [this, pgid, evt] { run_pg_event(pgid, evt); });
    return;
  }
  // It is not empty, and not to be made anew over what is there. (The OSD is not up, so this is to be rare.)
  if (sh_.not_loaded.has(pgid)) {
    ldout(cct_, 1) << "pg " << pgid << " could not be loaded; no answer to " << evt->get_desc() << dendl;
    return;
  }
  // Objects are not removed with a PG, either, while it is not known what is wrong with our store.
  if (!sh_.not_loaded.all_loaded() && dynamic_cast<const PeeringState::DeleteSome*>(evt->evt.get())) {
    after(1, [this, pgid, evt] { run_pg_event(pgid, evt); });
    return;
  }
  PG* pg = nullptr;
  if (auto it = pgs_.find(pgid); it != pgs_.end()) {
    pg = it->second.get();
    if (pg->deleted()) {  // until its last transaction is done: then as without the PG
      after_removal_[pgid].push_back(std::move(evt));
      return;
    }
  } else if (evt->create_info) {
    pg = create_pg(*evt->create_info);
    if (!pg) say_not_made(pgid, *evt);
  }
  if (!pg) {
    // A query for a PG we do not have: answer with an empty info, as
    // classic OSDs do, so the querying primary does not wait on us.
    if (auto* q = dynamic_cast<const MQuery*>(evt->evt.get())) {
      if (!map_->have_pg_pool(q->pgid.pool())) return;
      may_ask(*q);
      pg_info_t empty(spg_t(q->pgid.pgid, q->query.to));
      if (q->query.type == pg_query_t::LOG || q->query.type == pg_query_t::FULLLOG) {
        send_to_osd(q->from.osd, ceph::make_message<MOSDPGLog>(q->query.from, q->query.to,
                                                              map_->get_epoch(), empty,
                                                              q->query.epoch_sent));
      } else {
        pg_notify_t n{q->query.from, q->query.to, q->query.epoch_sent, map_->get_epoch(),
                      empty, PastIntervals(), PG_FEATURE_CLASSIC_ALL};
        send_to_osd(q->from.osd,
                    ceph::make_message<MOSDPGNotify2>(spg_t{q->pgid.pgid, q->query.from},
                                                      std::move(n)));
      }
    }
    ldout(cct_, 10) << "no pg " << pgid << " for " << evt->get_desc() << dendl;
    return;
  }
  PeeringCtx ctx;
  pg->do_peering_event(evt, ctx);
  pg->dispatch(ctx);
}

PG* Osd::create_pg(const PGCreateInfo& ci) {
  const spg_t& pgid = ci.pgid;
  OSDMapRef start = get_map(ci.epoch);
  if (!start) {
    ldout(cct_, 1) << "pg " << pgid << " create at epoch " << ci.epoch
                   << ": map not available" << dendl;
    return nullptr;
  }
  if (!map_->is_up_acting_osd_shard(pgid, cfg_.whoami) ||
      !start->is_up_acting_osd_shard(pgid, cfg_.whoami))
    return nullptr;
  const pg_pool_t* pool = map_->get_pg_pool(pgid.pool());
  if (!pool || !start->have_pg_pool(pgid.pool())) return nullptr;
  if (ci.by_mon && !pool->has_flag(pg_pool_t::FLAG_CREATING)) return nullptr;
  // A change in a map that we lack would be missing in its history. The monitors let a map go once all
  // PGs were clean after it: whoever wants a PG from before a gap no longer does, or asks again.
  epoch_t next = start->get_epoch();
  for (auto it = maps_.find(next); it != maps_.end(); ++it, ++next)
    if (it->first != next) {
      std::cerr << "osd." << cfg_.whoami << ": pg " << pgid << " is not made from epoch " << ci.epoch << ": osdmap "
                << next << " is not here" << std::endl;
      return nullptr;
    }
  if (maps_.size() > 1 && int64_t(epoch() - ci.epoch) >= cct_->_conf.get_val<int64_t>("osd_map_cache_size"))
    std::cerr << "osd." << cfg_.whoami << ": pg " << pgid << " is made from epoch " << ci.epoch << ", now "
              << epoch() << std::endl;

  auto pg = std::make_unique<PG>(*this, pgid, start);
  PeeringCtx ctx;
  pg->init_new(ci, ctx);
  pg->handle_initialize(ctx);
  pg->activate_map(ctx);
  for (auto it = maps_.upper_bound(start->get_epoch()); it != maps_.end(); ++it) pg->advance_map(it->second, ctx);
  pg->activate_map(ctx);
  auto* raw = pg.get();
  pgs_[pgid] = std::move(pg);
  ++sh_.total_pgs;
  raw->dispatch(ctx);
  ldout(cct_, 5) << "created pg " << pgid << dendl;
  return raw;
}

struct Osd::PgTxn {
  spg_t pgid;
  store::Txn txn;
  uint64_t bytes = 0;  // only a large one gets -E2BIG
  std::array<Context*, 2> contexts{};  // on_applied, on_commit; or null
  std::function<void(int)> refused;
};

// It is in the store, or was refused.
void Osd::txn_done(PgTxn& t, int r) {
  auto finished = [&] {
    if (auto it = pgs_.find(t.pgid); it != pgs_.end()) it->second->commit_finished();
  };
  if (r == -ESHUTDOWN && stopping_) {  // too late: nothing was changed, and nobody is told
    for (Context* c : t.contexts) delete c;
    return;
  }
  if (t.refused && (r == -E2BIG || r == -ENOSPC)) {
    for (Context* c : t.contexts) delete c;
    finished();
    t.refused(r);
    return;
  }
  if (r < 0) {
    std::cerr << "pg " << t.pgid << ": store commit failed: " << cpp_strerror(r);
    if (r == -E2BIG)
      std::cerr << ": a transaction of up to " << t.bytes << " bytes, of which one record of this store's log takes "
                << store_->max_record();
    std::cerr << std::endl;
    ceph_abort_msg("store commit failed");
  }
  for (Context* c : t.contexts)
    if (c) c->complete(0);
  finished();
}

LogWait Osd::log_wait(spg_t pgid, std::optional<LogNeed>* need) {
  LogWait w;
  w.limit = cfg_.log_wait;
  w.need = need;
  w.stopping = [this] { return stopping_; };
  w.removing = [this, pgid] {
    PG* pg = find_pg(pgid);
    return pg && pg->ps().is_deleting();
  };
  w.dropped = [this, pgid] {
    if (PG* pg = find_pg(pgid)) pg->log_dropped();
  };
  // Not leave_free(): that has one write from every PG in it, and clients fill a store up to
  // there. Only what primaries may send by a share they were told: in 4 s that is over.
  // And one write for each that heard one longer ago, however many: if the log does not fit
  // beside those, it is refused, they are told, and it goes in after that.
  w.leave = [this] { return promises_.may_come(rt::Clock::now()); };
  w.first = [this] {
    const auto now = rt::Clock::now();
    const uint64_t shares = promises_.may_come(now), size = store_->data_size();
    for (auto& [id, pg] : pgs_) pg->tell_room();
    // All, also what nobody could be told of: no log waits for that for ever.
    promises_.told_full(now);
    if (shares > size && !std::exchange(shares_said_, true))
      std::cerr << "osd." + std::to_string(cfg_.whoami) + ": the primaries of our PGs may still send " +
                       std::to_string(shares >> 20) + " MiB by what they were told, more than the store of " +
                       std::to_string(size >> 20) + " MiB: a PG log waits some seconds until they have heard that it is full. " +
                       "Fewer PGs or a larger store help\n" << std::flush;
  };
  w.say = [pgid](const std::string& what) { std::cerr << "pg " + stringify(pgid) + ": " + what + "\n" << std::flush; };
  return w;
}

// need: of the log. None: that is in, and removals that belong to it are left.
rt::Task<void> Osd::stop_short(spg_t pgid, std::optional<LogNeed> need) {
  std::cerr << "pg " + stringify(pgid) + (need ? ": still no room for its PG log" : ": still no room to remove what its PG log has as removed") +
                   ": this OSD stops, so that the PG's others go on without it" +
                   (need ? ". It does not boot again before there is room\n" : ". The next start goes on with that\n") << std::flush;
  int r = 0;
  if (auto it = had_room_.find(pgid); need && it != had_room_.end()) need->more_than(it->second);
  if (need) r = co_await note_short(*store_, pgid, *need);
  if (r < 0)
    std::cerr << "pg " + stringify(pgid) + ": cannot note that in the store: " + cpp_strerror(r) + "\n" << std::flush;
  // Or its peers take some 20 s to find out.
  auto down = std::make_shared<rt::Event>();
  Osd* c0 = &core0();
  c0->post([this, c0, down] {
    rt::spawn_fn([this, c0, down]() -> rt::Task<void> {
      co_await c0->mark_down();
      post([down] { down->set(); });
    });
  });
  co_await down->wait();
  if (stopping_) co_return;  // by hand
  if (cfg_.on_stop_short) {
    cfg_.on_stop_short();
    co_return;
  }
  ceph_abort_msg("no room for a PG log");
}

// A step of a PG's removal. No room, as others have filled the store since its size was
// chosen: half of it, down to one object, and that one later. The PG's next step finds
// what is left.
rt::Task<int> Osd::remove_from_full(spg_t pgid, store::Txn t) {
  for (bool said = false;;) {
    const int r = co_await store_->commit(t);
    if (r != -ENOSPC) co_return r;
    if (t.removals() > 1) {
      t.keep_half();
      continue;
    }
    if (!std::exchange(said, true))
      std::cerr << "pg " + stringify(pgid) + ": no room to remove even one object: tried again until there is\n" << std::flush;
    co_await reactor_.sleep_for(cfg_.removal_pause);
    if (stopping_) co_return -ESHUTDOWN;
  }
}

void Osd::queue_transaction(PG& pg, ObjectStore::Transaction&& t, std::function<void(int)> refused,
                            const store::Need* need, bool peering, std::shared_ptr<store::CommitTrack> track) {
  Context* on_applied_sync = t.get_on_applied_sync();
  auto job = std::make_shared<PgTxn>();
  job->pgid = pg.pgid();
  job->refused = std::move(refused);
  job->contexts = {t.get_on_applied(), t.get_on_commit()};
  // While it waits for a large one of its PG, others must not take its room.
  std::shared_ptr<void> expected;
  if (pg_commits_.waits(pg.pgid()) && !pg_commits_.log_runs(pg.pgid())) expected = store_->announce(need ? *need : store::need_at_most(t));
  store::Txn& txn = job->txn;
  std::string err;
  auto tr0 = ceph::mono_clock::now();
  int tr = store::from_ceph(t, &txn, &err);
  if (g_lat_enabled)
    g_write_lat.translate.add(
        std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - tr0).count());
  if (int r = tr; r < 0) {
    std::cerr << "pg " << pg.pgid() << ": " << err << std::endl;
    ceph_abort_msg("PG transaction not supported by the store");
  }
  if (need) txn.need = *need;
  txn.track = std::move(track);
  pg.commit_started();
  spg_t pgid = pg.pgid();
  auto ss0 = ceph::mono_clock::now();
  // Ceph's on_applied_sync: when readers see it (the store's index), which
  // lets a caller order the next transaction on the object after it.
  if (on_applied_sync) txn.on_applied = [c = on_applied_sync] { c->complete(0); };
  // Peering can write a whole PG log: too large for one record of the store's.
  // (A bound: large pushes come here too, and are then committed as any other.)
  const uint64_t bound = txn.record_bound();
  const bool large = bound > store_->max_record(), log = is_log(bound, peering);
  if (large) job->bytes = bound;
  const bool removal = txn.only_removes() && pg.ps().is_deleting();
  auto commit = [this, pgid, bound, large, log, removal, meta = pg.pgmeta_oid(), job]() -> rt::Task<void> {
    auto t0 = ceph::mono_clock::now();
    int r;
    if (large || log) {
      bool several = false;
      store::Staged how{meta, std::string(infover_key)};
      how.begins = [&, bytes = job->txn.record_bound()] {
        if (!std::exchange(several, true))
          std::cout << "pg " + stringify(pgid) + ": a PG log of up to " + std::to_string(bytes >> 20) +
                           " MiB, written in several transactions\n" << std::flush;
      };
      if (log) {
        std::optional<LogNeed> takes;
        r = co_await pg_commits_.commit_log(*store_, pgid, std::move(job->txn), how, log_wait(pgid, &takes));
        if (r == -ENOSPC) {
          co_await stop_short(pgid, takes);
          if (!stopping_) co_return;  // (only with on_stop_short)
          r = -ESHUTDOWN;
        }
      } else {
        r = co_await pg_commits_.commit_large(*store_, pgid, std::move(job->txn), how);
      }
      if (r == 0 && log && bound >= kLargeLog) had_room_.erase(pgid);  // it is in: a later one goes by its own size
      if (r == 0 && several) std::cout << "pg " + stringify(pgid) + ": the PG log in several transactions: done\n" << std::flush;
    } else if (removal) {
      r = co_await remove_from_full(pgid, std::move(job->txn));
    } else {
      r = co_await store_->commit(std::move(job->txn));
    }
    if (g_lat_enabled)
      g_write_lat.store.add(
          std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - t0).count());
    txn_done(*job, r);
  };
  std::function<PgCommits::Taken()> take;
  if (pg_commits_.waits(pgid))
    take = [this, job] { return PgCommits::Taken{std::move(job->txn), [this, job](int r) { txn_done(*job, r); }}; };
  pg_commits_.start(pgid, large || log, std::move(commit), std::move(expected), std::move(take));
  if (g_lat_enabled)
    g_write_lat.store_submit.add(
        std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - ss0).count());
}

// Until there is room for the PG logs that the OSD stopped for, or they need none.
rt::Task<void> Osd::room_loop() {
  std::string pgs, now;
  auto need = co_await noted_short(*store_, &pgs);
  const std::string me = std::to_string(cfg_.whoami);
  if (need && cfg_.boot_without_room)
    std::cerr << "osd." + me + " boots though its store has no room yet for the PG log of " + pgs +
                     ", as --boot-without-room says. Without room it stops again\n" << std::flush;
  else if (need)
    std::cerr << "osd." + me + " stays down: it stopped as its store had no room for the PG log of " + pgs +
                     ", and has none yet. It boots once there is, or if it is out and noin is set for it (ceph osd add-noin " +
                     me + "): then its PGs are removed; or, for one start, with --boot-without-room\n" << std::flush;
  while (!stopping_ && need && !need->fits(*store_)) {
    co_await reactor_.sleep_for(std::chrono::seconds(1));
    if (!stopping_) need = co_await noted_short(*store_, &now);
  }
  if (stopping_) co_return;
  if (need) had_room_ = std::move(need->logs);
  if (store_->lookup(short_note_oid()))
    if (int r = co_await forget_short(*store_); r < 0 && r != -ESHUTDOWN)
      std::cerr << "cannot remove the note that there was no room: " + cpp_strerror(r) + "\n" << std::flush;
  if (!std::exchange(short_, false)) co_return;
  --sh_.short_cores;
  std::cerr << (need ? "there is room again for the PG log of " + pgs : "the PG log of " + pgs + " needs no room any more") + "\n"
            << std::flush;
}

bool Osd::may_boot() const {
  if (!sh_.may_boot()) return false;  // the disk has not answered for long enough
  if (!sh_.not_loaded.all_loaded()) return false;
  const int me = cfg_.whoami;
  return map_ && osd::may_boot(sh_.short_cores > 0, cfg_.boot_without_room, map_->is_out(me), map_->get_state(me) & CEPH_OSD_AUTOOUT,
                               map_->is_noin(me));
}

void Osd::want_pg_temp(pg_t pgid, const std::vector<int>& acting) {
  if (shard_ != 0) {
    Osd* c0 = &core0();
    c0->post([c0, pgid, acting] { c0->want_pg_temp(pgid, acting); });
    return;
  }
  pg_temp_wanted_[pgid] = acting;
  pg_temp_dirty_ = true;
  reactor_.post([this] { send_pg_temp(); });
}

void Osd::clear_want_pg_temp(pg_t pgid) {
  if (shard_ != 0) {
    Osd* c0 = &core0();
    c0->post([c0, pgid] { c0->clear_want_pg_temp(pgid); });
    return;
  }
  pg_temp_wanted_.erase(pgid);
}

void Osd::send_pg_temp() {
  if (!pg_temp_dirty_ || !up_ || pg_temp_wanted_.empty()) return;
  auto* m = new MOSDPGTemp(map_->get_epoch());
  for (auto& [pgid, acting] : pg_temp_wanted_)
    m->pg_temp[pgid] = std::vector<int32_t>(acting.begin(), acting.end());
  mon_->send(m);
  pg_temp_dirty_ = false;
}

void Osd::remove_pg(spg_t pgid) {
  reactor_.post([this, pgid] {
    set_hb_peers((uint64_t(pgid.pool()) << 32) | pgid.ps(), {});
    if (pgs_.erase(pgid)) --sh_.total_pgs;
    // If we are its primary again by now, the clients' ops wait for the new PG.
    if (!map_ || !map_->have_pg_pool(pgid.pool()) || map_->get_pg_acting_primary(pgid.pgid) != cfg_.whoami)
      if (auto held = held_.extract(pgid)) tell_held_of_map(held.mapped());
    dropped_.erase(pgid);
    promises_.drop(pgid);
    std::cerr << "pg " + stringify(pgid) + ": our copy is removed\n";
    if (auto kept = after_removal_.extract(pgid))
      for (auto& evt : kept.mapped()) run_pg_event(pgid, std::move(evt));
    release_backoffs(pgid, nullptr);  // of those who may ask another OSD now
  });
}

namespace {
WatchRegistry::InPg objects_of(const PG& pg) {
  const pg_t pgid = pg.pgid().pgid;
  const unsigned bits = pgid.get_split_bits(pg.ps().get_pgpool().info.get_pg_num());
  return [pgid, bits](const hobject_t& o) { return pgid.contains(bits, o); };
}
}  // namespace

// A new interval. Still primary: the ops waiting on the PG stay queued
// until it is active again (clients resend only when the primary changes).
// No longer primary: they are dropped, and their clients resend.
// (A PG that create_pg() makes is not here yet, and goes through maps that we have had for a while:
// the newest counts for its ops. Those from before we were its primary are dropped when they are to run.)
void Osd::pg_interval_change(spg_t pgid) {
  promises_.drop(pgid);  // what is sent by it from now on is of the old interval, and not taken
  release_backoffs_soon(pgid);
  PG* pg = find_pg(pgid);
  spg_t ours;
  if (pg ? pg->ps().is_primary() : is_primary_of(pgid.pgid, &ours) && ours == pgid) {
    if (auto it = held_.find(pgid); it != held_.end()) it->second.interval_change();
    if (auto it = dropped_.find(pgid); pg && it != dropped_.end()) {
      it->second.keep(objects_of(*pg));
      if (it->second.empty()) dropped_.erase(it);
    }
    return;
  }
  if (auto it = held_.find(pgid); it != held_.end()) {
    tell_held_of_map(it->second);
    it->second.clear();
  }
  dropped_.erase(pgid);
  // The clients watch at the new primary. What is left here would hold up
  // notifies, should the PG come back to us.
  if (pg && WatchRegistry::moved_away(pg->ps().get_primary().osd, cfg_.whoami))
    watches_->discard(objects_of(*pg));
}

// These ops are dropped, as the PG is another OSD's now. Their clients send them there once they
// have this map. One that waits for its only op sends us nothing more, so dispatch_op() does not tell it.
void Osd::tell_held_of_map(const HeldOps<hobject_t, HeldOp>& held) {
  held.for_each([this](const HeldOp& h) {
    OPTRACE(h.op, "dropped: no longer primary");
    if (!maps_come_) return share_maps(h.conn, h.op->get_map_epoch());
    auto& sent = behind_[h.conn];
    sent = std::max(sent, h.op->get_map_epoch());
  });
}

void Osd::drop_blocklisted_watchers(const PG& pg) {
  watches_->drop_blocklisted(*pg.ps().get_osdmap(), objects_of(pg));
}

// The held ops stay where they are until the posted function runs them: one
// that comes before that has to line up behind them (held.h).
void Osd::pg_readable(spg_t pgid) {
  if (auto it = held_.find(pgid); it != held_.end() && !it->second.empty())
    reactor_.post([this, pgid] {
      run_held(pgid, [](HeldOps<hobject_t, HeldOp>& h) { return h.take_all(); });
      release_backoffs_soon(pgid);
    });
  else
    release_backoffs_soon(pgid);
}

void Osd::object_readable(spg_t pgid, const hobject_t& oid) {
  if (auto it = held_.find(pgid); it != held_.end() && it->second.any_for(oid))
    reactor_.post([this, pgid, oid] {
      run_held(pgid, [&oid](HeldOps<hobject_t, HeldOp>& h) { return h.take(oid); });
      release_backoffs_soon(pgid, &oid);
    });
  else
    release_backoffs_soon(pgid, &oid);
}

void Osd::chunk_scrubbed(spg_t pgid, const hobject_t& begin, const hobject_t& end) {
  auto it = held_.find(pgid);
  if (it == held_.end()) return;
  for (auto& o : it->second.any_in(begin, end)) object_readable(pgid, o);
}

template <typename Take>
void Osd::run_held(spg_t pgid, Take take) {
  auto it = held_.find(pgid);
  if (it == held_.end()) return;
  for (auto& h : take(it->second))
    dispatch_op(std::move(h.conn), std::move(h.op), std::move(h.accepted), h.seq);
}

// ---------------------------------------------------- limits for clients

void Osd::update_client_limits() {
  const uint64_t messages = cct_->_conf.get_val<uint64_t>("osd_client_message_cap");
  const uint64_t bytes = cct_->_conf.get_val<Option::size_t>("osd_client_message_size_cap");
  if (shard_ == 0) sh_.client_budget.set_caps(messages, bytes);
  net::ClientLimits l;
  l.budget = &sh_.client_budget;
  l.say_too_long = &sh_.say_too_long;
  l.say_peer_too_long = &sh_.say_peer_too_long;
  l.message = longest_message(WriteLimits(cct_->_conf).message, bytes);
  l.all_queued = bytes ? std::max<uint64_t>(1, bytes / sh_.nshards) : 0;
  server_->set_client_limits(l);
}

bool Osd::is_primary_of(pg_t pgid, spg_t* spg) const {
  return map_ && map_->have_pg_pool(pgid.pool()) && map_->get_primary_shard(pgid, spg) &&
         map_->get_pg_acting_primary(pgid) == cfg_.whoami;
}

bool Osd::serves(PG* pg) {
  return pg && pg->ps().is_active() && !pg->ps().state_test(PG_STATE_WAIT) &&
         !pg->ps().state_test(PG_STATE_LAGGY);
}

template <typename F>
void Osd::drop_held(F gone) {
  for (auto& [pgid, h] : held_)
    h.drop_if([&](const HeldOp& o) { return gone(o.conn.get(), *o.op); });
  std::erase_if(waiting_for_map_,
                [&](auto& w) { return w.second.op && gone(w.second.conn.get(), *w.second.op); });
}

bool Osd::can_keep_ops(const net::Msgr2Conn& c) {
  return c.limited() && !c.closed() && (c.features() & CEPH_FEATURE_RADOS_BACKOFF);
}

// Held ops keep their share of the budget. With half of it in use, or when
// somebody waits for it, and it is not known when this one can run, others could
// get nothing because of one PG: the client keeps the op, and all it has for that
// PG or object.
bool Osd::back_off(const std::shared_ptr<net::Msgr2Conn>& c, const MOSDOp& op,
                   const hobject_t* oid, epoch_t map) {
  return can_keep_ops(*c) && sh_.client_budget.tight() &&
         tell_to_wait(c, op.get_spg(), op.get_hobj().get_head(), oid, map);
}

// (By value: the op that head and oid are of can be one that is dropped here.)
bool Osd::tell_to_wait(std::shared_ptr<net::Msgr2Conn> c, spg_t pgid, hobject_t head,
                       const hobject_t* oid, epoch_t map) {
  const pg_pool_t* pool = map_ ? map_->get_pg_pool(pgid.pool()) : nullptr;
  if (!pool) return false;
  ClientBackoffs::Backoff n;
  n.conn = c;
  n.pg = pgid;
  n.map = map;
  const bool crowded = oid && backoffs_.crowded(c.get(), pgid);
  if (oid && !crowded) {
    n.begin = n.end = *oid;
  } else {
    n.begin = pgid.pgid.get_hobj_start();
    n.end = pgid.pgid.get_hobj_end(pool->get_pg_num());
  }
  if (!n.contains(pgid, head)) return false;  // the client would not keep it
  if (!n.one())
    for (auto& o : backoffs_.join(c.get(), pgid)) {
      send_unblock(o);
      if (crowded) n.objects.insert(o.begin);
    }
  if (crowded) n.objects.insert(*oid);  // it waits for this one, too
  const auto* added = backoffs_.add(std::move(n));
  if (!added) return false;
  const ClientBackoffs::Backoff b = *added;
  c->send(ceph::make_message<MOSDBackoff>(b.pg, epoch(), CEPH_OSD_BACKOFF_OP_BLOCK, b.id, b.begin, b.end));
  ldout(cct_, 5) << c->peer_entity() << " is to wait with its ops for " << pgid
                 << (b.one() ? " " + log_name(b.begin.oid.name) : std::string()) << dendl;
  auto keeps = [&](const net::Msgr2Conn* from, const MOSDOp& o) {
    return from == c.get() && b.contains(o.get_spg(), o.get_hobj().get_head());
  };
  accepted_.told_to_keep(c->fence.get(), [&](const MOSDOp& o) { return keeps(c.get(), o); });
  PG* pg = find_pg(pgid);
  auto note = [&](const MOSDOp& o) {
    if (pg) pg->write_dropped(o, c);
  };
  if (auto it = held_.find(pgid); it != held_.end())
    hand_back(it->second,
              [&](const HeldOp& o) {
                return keeps(o.conn.get(), *o.op) && (note(*o.op), true);
              },
              [&](const HeldOp& o) { refuse_op(*o.conn, *o.op, -EBLOCKLISTED, "blocklisted"); });
  // Those that wait for a map: none is fenced yet.
  drop_held([&](const net::Msgr2Conn* from, const MOSDOp& o) { return keeps(from, o) && (note(o), true); });
  return true;
}

// Somebody waits for the budget: what is held here for a PG, an object or a map
// must not keep it. (back_off() looks only when an op comes. But none can, as
// long as nobody is read from.) Not what is held for a scrub, which ends.
void Osd::hand_back_held() {
  if (stopping_ || !sh_.client_budget.waiting()) return;
  struct Of {
    std::shared_ptr<net::Msgr2Conn> conn;
    spg_t pg;
    hobject_t head;
    bool one;
    epoch_t map;
  };
  std::vector<Of> all;
  for (auto& [pgid, held] : held_) {
    PG* pg = find_pg(pgid);
    const bool ok = serves(pg);
    held.for_each([&](const HeldOp& h) {
      const hobject_t head = h.op->get_hobj().get_head();
      if (can_keep_ops(*h.conn) && (!ok || pg->is_missing_anywhere(head)))
        all.push_back({h.conn, h.op->get_spg(), head, ok, 0});
    });
  }
  for (auto& [e, w] : waiting_for_map_)
    if (w.op && can_keep_ops(*w.conn))
      all.push_back({w.conn, w.op->get_spg(), w.op->get_hobj().get_head(), false, e});
  for (auto& o : all)
    if (!o.conn->closed() && !backoffs_.blocks(o.conn.get(), o.pg, o.head))
      tell_to_wait(o.conn, o.pg, o.head, o.one ? &o.head : nullptr, o.map);
}

void Osd::refuse_op(net::Msgr2Conn& c, MOSDOp& op, int r, const char* why) {
  ++stats_.ops;
  ++stats_.errors;
  OPTRACE(&op, "refused: " << why);
  ldout(cct_, 10) << "refused " << op << " from " << c.peer_entity() << ": " << why << dendl;
  c.send(ceph::make_message<MOSDOpReply>(&op, r, epoch(), CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, true),
         net::answered(op));
}

void Osd::handle_backoff_ack(const std::shared_ptr<net::Msgr2Conn>& c, const MOSDBackoff& m) {
  if (m.op != CEPH_OSD_BACKOFF_OP_ACK_BLOCK) return;
  if (ClientBackoffs::Backoff b; backoffs_.ack(c.get(), m.id, &b)) send_unblock(b);
}

void Osd::send_unblock(const ClientBackoffs::Backoff& b) {
  b.conn->send(ceph::make_message<MOSDBackoff>(b.pg, epoch(), CEPH_OSD_BACKOFF_OP_UNBLOCK, b.id,
                                               b.begin, b.end));
}

// Tell the clients whose ops for the PG can run now, or are another OSD's: all
// of them, or those told to wait for oid.
void Osd::release_backoffs(spg_t pgid, const hobject_t* oid) {
  if (!backoffs_.any_in(pgid)) return;
  PgNow now;
  spg_t spg;
  now.ours = is_primary_of(pgid.pgid, &spg);
  PG* pg = now.ours ? find_pg(spg) : nullptr;
  now.serves = serves(pg);
  const auto h = held_.find(spg);
  now.waits = h != held_.end() && h->second.must_wait_for_pg(true);
  auto ready = [&](const ClientBackoffs::Backoff& b) {
    return backoffs_.may_go_on(
        b, epoch(), now, [pg](const hobject_t& o) { return pg->is_missing_anywhere(o); },
        [&](const hobject_t& o) { return h != held_.end() && h->second.any_for(o); });
  };
  for (auto& b : oid ? backoffs_.release(pgid, *oid, ready) : backoffs_.release(pgid, ready)) send_unblock(b);
  if (!now.serves) return;
  // Clients go on waiting for an object when the interval changes, or if it is
  // missing again. Nothing is held for it that would begin its recovery again.
  auto go_on = [&](const hobject_t& o) {
    if (pg->is_missing_anywhere(o)) recover_for_clients(pgid, o, false);
  };
  if (!oid)
    for (auto& o : backoffs_.waited_for(pgid)) go_on(o);
  else if (backoffs_.waits_for(pgid, *oid))
    go_on(*oid);
}

void Osd::release_all_backoffs() {
  for (auto& pgid : backoffs_.pgs()) release_backoffs(pgid, nullptr);
}

// Soon, and once for all that happens until then. (Held ops come first: call it
// when they have run.)
void Osd::release_backoffs_soon(spg_t pgid, const hobject_t* oid) {
  if (!backoffs_.any_in(pgid)) return;
  if (oid) release_objects_.emplace(pgid, *oid);
  else release_pgs_.insert(pgid);
  if (std::exchange(release_posted_, true)) return;
  reactor_.post([this] {
    release_posted_ = false;
    for (auto& pg : std::exchange(release_pgs_, {})) release_backoffs(pg, nullptr);
    for (auto& [pg, o] : std::exchange(release_objects_, {})) release_backoffs(pg, &o);
  });
}

// Nobody waits for the answers to its held ops: a client that connects again
// sends them again.
void Osd::client_closed(const std::shared_ptr<net::Msgr2Conn>& c) {
  drop_held([&c](const net::Msgr2Conn* from, const MOSDOp&) { return from == c.get(); });
  backoffs_.forget(c.get());
}

// Ops for the object are held here, or by clients that were told to wait for it.
bool Osd::waited_for(spg_t pgid, const hobject_t& oid) const {
  auto it = held_.find(pgid);
  return (it != held_.end() && it->second.any_for(oid)) || backoffs_.waits_for(pgid, oid);
}

// Somebody waits for this object, which a shard misses. first: nobody did before,
// so do not wait for a loop that is left and sleeps. (One that waits for its turn
// keeps it.)
void Osd::recover_for_clients(spg_t pgid, const hobject_t& oid, bool first) {
  PG* pg = find_pg(pgid);
  if (!pg) return;
  const epoch_t interval = pg->ps().get_info().history.same_interval_since;
  const auto key = std::make_pair(pgid, oid);
  if (recovery_loops_.any(key, interval) && !(first && recovery_loops_.sleeps(key))) return;
  rt::spawn(recover_held(pgid, oid, recovery_loops_.begin(key, interval)));
}

void Osd::recover_if_waited_for(spg_t pgid, const hobject_t& oid) {
  if (!stopping_ && waited_for(pgid, oid)) recover_for_clients(pgid, oid, true);
}

rt::Task<void> Osd::recover_held(spg_t pgid, hobject_t oid, uint64_t loop) {
  const auto key = std::make_pair(pgid, oid);
  PG* pg = find_pg(pgid);
  const epoch_t interval = pg->ps().get_info().history.same_interval_since;
  // After an interval change pg_readable() is called: held ops come back, and
  // release_backoffs() begins again for the clients that still wait.
  auto waits = [&] {
    pg = find_pg(pgid);
    return !stopping_ && pg && pg->ps().get_info().history.same_interval_since == interval &&
           recovery_loops_.runs(key, loop) && waited_for(pgid, oid);
  };
  auto missing = [&] { return pg->is_missing_anywhere(oid); };
  auto recover = [&]() -> rt::Task<void> { co_await pg->recover_object(oid); };
  auto sleep = [&](std::chrono::milliseconds d) -> rt::Task<void> {
    recovery_loops_.set_sleeps(key, loop, true);
    co_await reactor_.sleep_for(d);
    recovery_loops_.set_sleeps(key, loop, false);
  };
  const bool there = co_await recover_for_held(recovery_turns_, waits, missing, recover, sleep);
  recovery_loops_.end(key, loop);
  if (there) object_readable(pgid, oid);
}

// -------------------------------------------------------------------- ops

// The peer's authenticated name must be the OSD it says it is.
bool Osd::from_peer_osd(const net::Msgr2Conn& c, const Message& m) const {
  if (m.get_source().type() != CEPH_ENTITY_TYPE_OSD) return false;
  if (c.peer_entity().get_type() == 0) return true;  // a connection we made
  return c.peer_entity().get_type() == CEPH_ENTITY_TYPE_OSD &&
         c.peer_entity().get_id() == std::to_string(m.get_source().num());
}

int Osd::target_core(Message& m) const {
  if (sh_.nshards == 1) return 0;
  switch (m.get_type()) {
    case CEPH_MSG_OSD_OP:
      return sh_.shard_of(static_cast<MOSDOp&>(m).get_spg());
    case MSG_OSD_PING:
      return 0;
    case MSG_OSD_PG_NOTIFY2:
    case MSG_OSD_PG_QUERY2:
    case MSG_OSD_PG_INFO2:
    case MSG_OSD_PG_LOG:
    case MSG_OSD_PG_LEASE:
    case MSG_OSD_PG_LEASE_ACK:
    case MSG_OSD_PG_TRIM:
    case MSG_OSD_BACKFILL_RESERVE:
    case MSG_OSD_RECOVERY_RESERVE:
      return sh_.shard_of(static_cast<MOSDPeeringOp&>(m).get_spg());
    case MSG_OSD_REPOP:
      return sh_.shard_of(static_cast<MOSDRepOp&>(m).pgid);
    case MSG_OSD_REPOPREPLY:
      return sh_.shard_of(static_cast<MOSDRepOpReply&>(m).get_pg());
    case MSG_OSD_PG_PUSH:
    case MSG_OSD_PG_PULL:
    case MSG_OSD_PG_PUSH_REPLY:
    case MSG_OSD_PG_RECOVERY_DELETE:
    case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    case MSG_OSD_PG_SCAN:
    case MSG_OSD_PG_BACKFILL:
    case MSG_OSD_PG_BACKFILL_REMOVE:
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    case MSG_OSD_PG_UPDATE_LOG_MISSING:
    case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
      return sh_.shard_of(static_cast<MOSDFastDispatchOp&>(m).get_spg());
    case CEPH_MSG_OSD_BACKOFF:
      return sh_.shard_of(static_cast<MOSDBackoff&>(m).get_spg());
    case MSG_OSD_PG_REMOVE:
      return -1;
    default:
      return shard_;
  }
}

// On the connection's core: run m on its PG's core, at once if that is this
// one, else with post(). Messages for one PG from one sender keep their order,
// also when their session moves between cores: docs/DESIGN.md, "Connections
// between OSDs".
void Osd::handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  // A client's connection, once: findable for fan-out acks.
  if (!c->fanout_registered && m->get_source().is_client()) {
    c->fanout_registered = true;
    sh_.register_client(c);
  }
  // Before another core may run an op of its.
  if (!c->osd_caps && m->get_type() == CEPH_MSG_OSD_OP) {
    std::string err;
    c->osd_caps = parse_caps(c->peer_caps(), &err);
    if (!err.empty())
      ldout(cct_, 1) << c->peer_entity() << " at " << c->peer_addr()
                     << " may run no ops: " << err << dendl;
    c->fence = std::make_shared<ClientFence>(c->peer_ident_addrs(), [w = std::weak_ptr(c)] {
      if (auto c = w.lock()) c->close();
    });
    if (c->limited())
      c->set_on_close([this, w = std::weak_ptr(c)] {
        auto c = w.lock();
        if (!c || !rt::Reactor::current_or_null()) return;  // (at exit)
        for (Osd* o : sh_.shards) o->post([o, c] { o->client_closed(c); });
      });
  }
  // Its answer measures how long we take. Set here, on the connection's core.
  const bool ping = m->get_type() == MSG_OSD_PING, is_op = m->get_type() == CEPH_MSG_OSD_OP;
  if (ping && from_peer_osd(*c, *m)) c->write_at_once();
  int t = target_core(*m);
  if (t == int(shard_)) {
    handle_local(std::move(c), std::move(m));
    return;
  }
  if (t < 0) {  // MOSDPGRemove: each PG on its core
    if (!from_peer_osd(*c, *m)) return;
    auto r = ceph::ref_cast<MOSDPGRemove>(m);
    for (auto& pgid : r->pg_list) {
      Osd* o = &core(sh_.shard_of(pgid));
      auto remove = [o, pgid, from = int(m->get_source().num()), e = r->get_epoch()] {
        o->handle_pg_remove(pgid, from, e);
      };
      // (Posted to ourselves, it would come after the next message.)
      if (o == this) remove();
      else o->post_at_once(remove);  // a peer's: see below
    }
    return;
  }
  ++stats_.forwarded;
  Osd* o = &core(t);
  auto run = [o, c, m = std::move(m)]() mutable { o->handle_local(std::move(c), std::move(m)); };
  // A session's message is in o's queue before its lock goes (docs/DESIGN.md,
  // "Connections between OSDs"). A ping does not wait, nor does the only op that a
  // client has under way. Else a client's goes at the end of this round, with the
  // others to o.
  if (c->lossless() || ping || (is_op && c->one_op())) o->post_at_once(std::move(run));
  else o->post(std::move(run));
}

void Osd::handle_local(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  switch (m->get_type()) {
    case CEPH_MSG_OSD_OP:
      dispatch_op(std::move(c), ceph::ref_cast<MOSDOp>(m));
      return;
    case MSG_COMMAND:
      handle_command(std::move(c), ceph::ref_cast<MCommand>(m));
      return;
    case CEPH_MSG_OSD_BACKOFF:
      handle_backoff_ack(c, static_cast<MOSDBackoff&>(*m));
      return;
    case MSG_OSD_PING:
      if (from_peer_osd(*c, *m)) peers_->handle_ping(std::move(c), ceph::ref_cast<MOSDPing>(m));
      return;
    case MSG_OSD_PG_NOTIFY2:
    case MSG_OSD_PG_QUERY2:
    case MSG_OSD_PG_INFO2:
    case MSG_OSD_PG_LOG:
    case MSG_OSD_PG_LEASE:
    case MSG_OSD_PG_LEASE_ACK:
    case MSG_OSD_PG_TRIM:
    case MSG_OSD_BACKFILL_RESERVE:
    case MSG_OSD_RECOVERY_RESERVE:
      if (from_peer_osd(*c, *m)) handle_peering_op(std::move(c), std::move(m));
      return;
    case MSG_OSD_REPOP:
      if (from_peer_osd(*c, *m)) handle_repop(ceph::ref_cast<MOSDRepOp>(m));
      return;
    case MSG_OSD_REPOPREPLY:
      if (from_peer_osd(*c, *m)) {
        auto r = ceph::ref_cast<MOSDRepOpReply>(m);
        if (PG* pg = find_pg(r->get_pg())) pg->handle_repop_reply(std::move(r));
      }
      return;
    case MSG_OSD_PG_PUSH:
    case MSG_OSD_PG_PULL:
    case MSG_OSD_PG_PUSH_REPLY:
    case MSG_OSD_PG_RECOVERY_DELETE:
    case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    case MSG_OSD_PG_SCAN:
    case MSG_OSD_PG_BACKFILL:
    case MSG_OSD_PG_BACKFILL_REMOVE:
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    case MSG_OSD_PG_UPDATE_LOG_MISSING:
    case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
      if (from_peer_osd(*c, *m)) handle_recovery_msg(std::move(m));
      return;
    case MSG_OSD_PG_REMOVE:
      if (from_peer_osd(*c, *m)) {
        auto r = ceph::ref_cast<MOSDPGRemove>(m);
        for (auto& pgid : r->pg_list)
          handle_pg_remove(pgid, m->get_source().num(), r->get_epoch());
      }
      return;
    default:
      ldout(cct_, 1) << "unhandled message " << *m << " from " << m->get_source() << dendl;
  }
}

void Osd::handle_pg_remove(spg_t pgid, int from, epoch_t e) {
  if (stopping_) return;
  if (!map_ || e > map_->get_epoch()) {
    wait_for_map(e, [this, pgid, from, e] { handle_pg_remove(pgid, from, e); });
    return;
  }
  // Another kind of OSD cannot have taken over our data.
  if (PG* pg = find_pg(pgid); pg && !pg->ps().get_info().is_empty() && !is_nvosd(*map_, from)) {
    report_mixed(pgid.pgid, from);
    return;
  }
  run_pg_event(pgid, std::make_shared<PGPeeringEvent>(e, e, PeeringState::DeleteStart()));
}

// In message order with the peering messages from the same primary (an
// activation's log arrives before the writes that follow it).
void Osd::handle_repop(ceph::ref_t<MOSDRepOp> m, std::shared_ptr<ReplicaOp> op) {
  if (stopping_) return;
  if (!map_ || m->map_epoch > map_->get_epoch()) {
    if (!op) {
      m->finish_decode();  // (the record names the object)
      op = track_replica(*m);
    }
    if (op) op->mark(OpEvents::kWaitMap);
    wait_for_map(m->map_epoch, [this, m, op] { handle_repop(m, op); });
    return;
  }
  if (refuse_mixed(m->get_source().num(), *m)) return;
  if (PG* pg = find_pg(m->pgid)) pg->handle_repop(std::move(m), std::move(op));
}

void Osd::handle_recovery_msg(ceph::ref_t<Message> m) {
  if (stopping_) return;
  auto* fm = static_cast<MOSDFastDispatchOp*>(m.get());
  if (!map_ || fm->get_map_epoch() > map_->get_epoch()) {
    wait_for_map(fm->get_map_epoch(), [this, m] { handle_recovery_msg(m); });
    return;
  }
  if (refuse_mixed(m->get_source().num(), *m)) return;
  PG* pg = find_pg(fm->get_spg());
  if (!pg) return;
  switch (m->get_type()) {
    case MSG_OSD_PG_PUSH: pg->handle_push(ceph::ref_cast<MOSDPGPush>(m)); break;
    case MSG_OSD_PG_PULL: pg->handle_pull(ceph::ref_cast<MOSDPGPull>(m)); break;
    case MSG_OSD_PG_PUSH_REPLY: pg->handle_push_reply(ceph::ref_cast<MOSDPGPushReply>(m)); break;
    case MSG_OSD_PG_RECOVERY_DELETE:
      pg->handle_recovery_delete(ceph::ref_cast<MOSDPGRecoveryDelete>(m));
      break;
    case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
      pg->handle_recovery_delete_reply(ceph::ref_cast<MOSDPGRecoveryDeleteReply>(m));
      break;
    case MSG_OSD_PG_SCAN: pg->handle_scan(ceph::ref_cast<MOSDPGScan>(m)); break;
    case MSG_OSD_PG_BACKFILL: pg->handle_backfill(ceph::ref_cast<MOSDPGBackfill>(m)); break;
    case MSG_OSD_PG_BACKFILL_REMOVE:
      pg->handle_backfill_remove(ceph::ref_cast<MOSDPGBackfillRemove>(m));
      break;
    case MSG_OSD_REP_SCRUB: pg->handle_rep_scrub(ceph::ref_cast<MOSDRepScrub>(m)); break;
    case MSG_OSD_REP_SCRUBMAP:
      pg->handle_rep_scrub_map(ceph::ref_cast<MOSDRepScrubMap>(m));
      break;
    case MSG_OSD_PG_UPDATE_LOG_MISSING:
      pg->handle_update_log_missing(ceph::ref_cast<MOSDPGUpdateLogMissing>(m));
      break;
    case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
      pg->handle_update_log_missing_reply(ceph::ref_cast<MOSDPGUpdateLogMissingReply>(m));
      break;
  }
}

// As ceph-osd: OSD::handle_command() and asok_command().
void Osd::handle_command(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MCommand> m) {
  if (stopping_) return;
  auto answer = [c, tid = m->get_tid()](int r, const std::string& text, const ceph::bufferlist& data = {}) {
    auto a = ceph::make_message<MCommandReply>(r, text);
    a->set_tid(tid);
    a->set_data(data);
    c->send(std::move(a));
  };
  if (!parse_caps(c->peer_caps())->allow_all()) return answer(-EACCES, "");
  const Command cmd = parse_command(m->cmd);
  if (cmd.r < 0) return answer(cmd.r, cmd.text);
  if (cmd.name == "get_command_descriptions") return answer(0, "", command_descriptions());
  if (const auto how = dumps_ops(cmd.name)) return dump_ops_of_all(*how, cmd.format, answer);
  if (cmd.pgid.empty()) return answer(-EINVAL, "no pgid specified");
  pg_t pgid;
  if (!pgid.parse(cmd.pgid.c_str())) return answer(-EINVAL, "couldn't parse pgid '" + cmd.pgid + "'");
  spg_t spg;
  if (!map_ || !map_->have_pg_pool(pgid.pool()) || !map_->get_primary_shard(pgid, &spg))
    return answer(-ENOENT, "i don't have pgid " + stringify(pgid));
  std::cout << "command from " + stringify(c->peer_entity()) + ": pg " + stringify(pgid) + " " + cmd.name + " " +
                   cmd.mode + "\n"
            << std::flush;
  Osd* o = &core(sh_.shard_of(spg));
  o->post([o, spg, mode = cmd.mode, answer] { rt::spawn(o->run_pg_command(spg, mode, answer)); });
}

void Osd::look_at_history_options() {
  const auto& conf = cct_->_conf;
  // (Years are enough, and do not overflow.)
  const auto in_ns = [](double s) { return std::chrono::nanoseconds(int64_t(std::clamp(s, 0.0, 1e9) * 1e9)); };
  const auto now = rt::Clock::now();
  real_ahead_ = int64_t(ceph_clock_now().to_nsec()) - std::chrono::nanoseconds(now.time_since_epoch()).count();
  history_->set({.enabled = conf.get_val<bool>("osd_enable_op_tracker"),
                 .size = conf.get_val<uint64_t>("osd_op_history_size"),
                 .slow_size = conf.get_val<uint64_t>("osd_op_history_slow_op_size"),
                 .duration = in_ns(double(conf.get_val<uint64_t>("osd_op_history_duration"))),
                 .slow = in_ns(conf.get_val<double>("osd_op_history_slow_op_threshold"))},
                now);
}

std::shared_ptr<ReplicaOp> Osd::track_replica(const MOSDRepOp& m) {
  auto h = tracker();
  if (!h) return nullptr;
  auto op = std::make_shared<ReplicaOp>(m.reqid, m.pgid, m.poid, m.map_epoch);
  op->track(std::move(h), received(m.get_recv_stamp()), rt::Clock::now());
  replica_ops_.push_back(*op);
  return op;
}

// Each core has its own: they are put together by the last one that says what it has.
void Osd::dump_ops_of_all(HistoryDump how, std::string format,
                          std::function<void(int, const std::string&, ceph::bufferlist)> answer) {
  if (!tracker())
    return answer(-EINVAL, "op_tracker tracking is not enabled now, so no ops are tracked currently, even those get "
                           "stuck. Please enable \"osd_enable_op_tracker\", and the tracker will start to track new "
                           "ops received afterwards.", {});
  struct All {
    std::mutex lock;
    std::vector<KeptOpRef> ops;
    unsigned left;
  };
  auto all = std::make_shared<All>();
  all->left = sh_.nshards;
  for (unsigned i = 0; i < sh_.nshards; ++i) {
    Osd* o = &core(i);
    o->post([o, all, how, format, answer, opts = history_->options()] {
      const auto now = rt::Clock::now();
      std::vector<KeptOpRef> mine;
      if (how == HistoryDump::kInFlight) {
        o->accepted_.in_flight(&mine);
        for (auto& r : o->replica_ops_) {
          KeptOp k = r.kept();
          r.describe(&k);
          mine.push_back(std::make_shared<const KeptOp>(std::move(k)));
        }
      } else {
        mine = how == HistoryDump::kSlow ? o->history_->slow() : o->history_->kept(now);
      }
      {
        std::lock_guard l(all->lock);
        all->ops.insert(all->ops.end(), mine.begin(), mine.end());
        if (--all->left) return;
      }
      std::unique_ptr<ceph::Formatter> f(ceph::Formatter::create(format, "json-pretty", "json-pretty"));
      dump_ops(merge_ops(std::move(all->ops), how, opts), how, opts, now, ceph_clock_now(), f.get());
      ceph::bufferlist out;
      f->flush(out);
      answer(0, "", std::move(out));
    });
  }
}

rt::Task<void> Osd::run_pg_command(spg_t pgid, std::string mode, AnswerFn answer) {
  PG* pg = stopping_ ? nullptr : find_pg(pgid);
  if (!pg) {
    answer(-ENOENT, "i don't have pgid " + stringify(pgid.pgid));
    co_return;
  }
  CommandAnswer a{-EAGAIN, "not primary for pgid " + stringify(pgid.pgid)};
  if (pg->ps().is_primary()) a = co_await pg->mark_unfound_lost(std::move(mode));
  // The client sends it again at once, and again, until its map is the new one.
  if (a.first == -EAGAIN) co_await reactor_.sleep_for(std::chrono::milliseconds(200));
  answer(a.first, a.second);
}

void Osd::handle_peering_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  if (stopping_) return;
  auto* pm = static_cast<MOSDPeeringOp*>(m.get());
  if (!map_ || pm->get_map_epoch() > map_->get_epoch()) {
    wait_for_map(pm->get_map_epoch(), [this, c, m] { handle_peering_op(c, m); });
    return;
  }
  if (refuse_mixed(m->get_source().num(), *m)) return;
  PGPeeringEventRef evt(pm->get_event());
  run_pg_event(pm->get_spg(), std::move(evt));
}

void Osd::dispatch_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op,
                      std::shared_ptr<AcceptedOp> accepted, uint64_t seq) {
  if (stopping_ || c->closed() || c->fence->dropped()) return;
  // Here, before the op is held or run: an error must not leave a task.
  if (std::string err; !finish_op_decode(*op, &err)) {
    ldout(cct_, 1) << "closing " << c->peer_entity() << " at " << c->peer_addr()
                   << ": cannot decode an op: " << err << dendl;
    c->close();
    return;
  }
  auto refuse = [&](int r, const char* why) { refuse_op(*c, *op, r, why); };
  // A client that may do nothing is told so now: none of its ops are held.
  if (!c->osd_caps || c->osd_caps->grants.empty()) return refuse(-EPERM, "no caps");
  // Its data is not here, and no OSD takes it: not held, nor looked at any further.
  if (net::too_long(*op)) {
    if (sh_.say_too_long.due(rt::Clock::now()))
      lderr(cct_) << "refused an op of " << op->get_source() << " (" << c->peer_entity() << ") at " << c->peer_addr()
                  << " on " << log_name(op->get_oid().name) << ": " << op->get_data_len()
                  << " bytes of data are more than a message may have" << dendl;
    return refuse(-OSD_WRITETOOBIG, "too long");
  }
  share_maps(c, op->get_map_epoch());
  if (!accepted) {
    accepted = accepted_.add(c->fence, op->get_map_epoch(), op);
    if (auto h = tracker()) accepted->track(std::move(h), received(op->get_recv_stamp()), rt::Clock::now());
  }
  OPTRACE(op, "dispatch (our e" << epoch() << ")");
  net::charge_more(*op, expected_reply(op->ops));
  if (accepted->sent_again ||
      (!backoffs_.empty() && backoffs_.blocks(c.get(), op->get_spg(), op->get_hobj().get_head()))) {
    if (accepted->fenced) return refuse(-EBLOCKLISTED, "blocklisted");  // (see hand_back())
    OPTRACE(op, "dropped: the client was told to keep it");
    if (PG* p = find_pg(op->get_spg())) p->write_dropped(*op, c);
    // The PG may need that map to serve again, and nothing else may tell of it.
    if (op->get_map_epoch() > epoch()) want_map(op->get_map_epoch());
    return;
  }
  if (!map_ || op->get_map_epoch() > map_->get_epoch()) {
    ++stats_.waited_for_map;
    if (back_off(c, *op, nullptr, op->get_map_epoch())) {
      if (PG* p = find_pg(op->get_spg())) p->write_dropped(*op, c);
      want_map(op->get_map_epoch());  // the client goes on once we have it
      return;
    }
    // One that it sends again for a change that we do not know of: its entry is to be there then.
    if (op->get_retry_attempt() > 0)
      if (PG* p = find_pg(op->get_spg())) p->write_dropped(*op, c);
    accepted->mark(OpEvents::kWaitMap);
    wait_for_map(op->get_map_epoch(), [this, c, op, accepted] { dispatch_op(c, op, accepted); }, op, c);
    return;
  }
  // Are we the primary of this PG in our map? If not, drop the op: the
  // client resends when it gets the newer map (as classic OSDs do).
  spg_t spg;
  pg_t pgid = op->get_spg().pgid;
  if (!is_primary_of(pgid, &spg)) {
    ++stats_.misdirected;
    OPTRACE(op, "misdirected");
    return;
  }
  auto it = pgs_.find(spg);
  PG* pg = it == pgs_.end() ? nullptr : it->second.get();
  // Sent before the primary last changed: the client resends it.
  if (pg && op->get_map_epoch() < pg->ps().get_info().history.same_primary_since) {
    OPTRACE(op, "dropped: sent before same_primary_since "
                    << pg->ps().get_info().history.same_primary_since);
    return;
  }
  // Fenced off (fence.h): before it is held, and again when it gets to run.
  // While it waits after that, on_map() sees to it.
  if (accepted->fenced || accepted->client->listed(*map_)) return refuse(-EBLOCKLISTED, "blocklisted");
  if (!seq) seq = ++last_op_seq_;  // its place among the ops, for good
  auto held = held_.find(spg);
  if (const bool ok = serves(pg);
      !ok || (held != held_.end() && held->second.must_wait_for_pg(ok))) {
    if (back_off(c, *op, nullptr)) {
      if (pg) pg->write_dropped(*op, c);
      return;
    }
    ++stats_.waited_for_pg;
    OPTRACE(op, "held: pg " << (pg ? pg_state_string(pg->ps().get_state()) : "missing"));
    accepted->mark(OpEvents::kWaitPg);
    held_[spg].hold({seq, std::move(c), std::move(op), std::move(accepted)});
    return;
  }
  rt::spawn(execute(std::move(c), std::move(op), std::move(accepted), seq));
}

bool Osd::writes(const MOSDOp& op) const {
  return std::any_of(op.ops.begin(), op.ops.end(), [&](const OSDOp& o) {
    if (o.op.op != CEPH_OSD_OP_CALL) return ceph_osd_op_mode_modify(o.op.op) != 0;
    std::string cls, method;
    auto p = o.indata.cbegin();
    try {
      p.copy(o.op.cls.class_len, cls);
      p.copy(o.op.cls.method_len, method);
    } catch (const ceph::buffer::error&) {
      return false;
    }
    bool allowed = false;
    const int flags = method_flags(cls, method, &allowed);
    return flags < 0 || (flags & CLS_METHOD_WR);
  });
}
int Osd::method_flags(const std::string& cls, const std::string& method, bool* allowed) const {
  int r = sh_.classes->method_flags(cls, method, allowed);
  if (r == -EOPNOTSUPP && cls == "lock" && !sh_.classes->loaded(cls))
    r = cls_lock_method_flags(method);  // the built-in class: see do_ops
  return r;
}

rt::Task<void> Osd::execute(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op,
                            std::shared_ptr<AcceptedOp> accepted, uint64_t seq) {
  auto arrived = ceph::mono_clock::now();
  const auto came = rt::Clock::now();
  if (accepted->record) accepted->record->mark(OpEvents::kReached, came);
  // (The receive stamp is the real clock's, taken on the connection's core.)
  const double hop_us = g_lat_enabled ? double(ceph_clock_now() - op->get_recv_stamp()) * 1e6 : 0;
  spg_t spg = op->get_spg();
  PG* pg = find_pg(spg);
  if (!pg) {
    OPTRACE(op, "no pg at execute");
    co_return;
  }
  bool is_write = false;  // by the ops, not the message's flags
  bool answered = false;  // the connection was open when the answer went to it
  // The answer to a write is sent. If its client was told to keep it while it ran, and let go on before
  // this, it has sent it again and ignores the answer: its entry stays for the later copy, unless that
  // has found it. (Not let go on yet: the answer comes before the word that it may.)
  auto note_answered = [&](int r, bool by_us) {
    PG* now = find_pg(spg);
    if (!now) return;
    if (r >= 0 && accepted->sent_again && !accepted->later_found &&
        !backoffs_.blocks(c.get(), spg, op->get_hobj().get_head()))
      now->write_dropped(*op, c);
    else
      now->write_answered(*op, c, by_us);
  };
  auto reply = [&](int r, eversion_t v, version_t uv) {
    ++stats_.ops;
    if (r == -ENOENT) ++stats_.not_found;  // an answer, not a fault
    else if (r < 0) ++stats_.errors;
    auto m = ceph::make_message<MOSDOpReply>(op.get(), r, epoch(),
                                            CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, r < 0);
    m->set_reply_versions(v, uv);
    answered = answered || !c->closed();
    c->send(std::move(m), net::answered(*op));
    accepted->mark(OpEvents::kCommitSent);
    if (is_write) note_answered(r, true);
  };
  if (!op_in_pg(*map_, *op)) {
    ++stats_.misdirected;
    ldout(cct_, 1) << "dropped " << *op << " from " << c->peer_entity()
                   << ": the object is not in the PG" << dendl;
    co_return;
  }
  // May the client do this? Before anything it could learn from or change.
  if (int r = check_op_caps(c->osd_caps.get(), *map_, *op, c->peer_addr(),
                            [this](const std::string& cls, const std::string& method, bool* allowed) {
                              return method_flags(cls, method, allowed);
                            },
                            &is_write);
      r < 0) {
    accepted->write = is_write;
    ldout(cct_, 10) << "refused " << *op << " from " << c->peer_entity() << ": "
                    << cpp_strerror(r) << dendl;
    OPTRACE(op, "refused: " << r);
    reply(r, eversion_t(), 0);
    co_return;
  }
  accepted->write = is_write;
  // Ops address the head; a read at a snapshot is pointed at its clone
  // (or the head) once the object is locked. The snapdir (list-snaps) is
  // the head.
  const snapid_t asked_snap = op->get_snapid();
  snapid_t snap = asked_snap;
  if (snap != CEPH_NOSNAP) op->set_snapid(CEPH_NOSNAP);
  if (snap == CEPH_SNAPDIR) snap = CEPH_NOSNAP;
  hobject_t oid = op->get_hobj();
  // Failsafe full (as classic OSDs: osd_failsafe_full_ratio). The
  // cluster's full flag takes seconds to reach clients, and a fast writer
  // fills a core's region before that: see full_action().
  // Not beside a PG log that is written or waits, nor right after it: what that has written can be
  // what fills the store. room_for_write() keeps as much free, and knows how long to wait.
  const auto full = log_here() ? nvosd::FullAction::kRun
                               : nvosd::full_action(store_->fullness(), cct_->_conf->osd_failsafe_full_ratio, is_write,
                                                    nvosd::only_deletes(op->ops), op->get_flags());
  if (full == nvosd::FullAction::kDrop) {
    ++stats_.failsafe_drops;
    say_full();
    drop_write(spg, oid, c, *op);
    if (PG* now = find_pg(spg)) now->write_dropped(*op, c);  // (it can be in the log)
    OPTRACE(op, "dropped: store failsafe full");
    co_return;
  }
  // Answered the fan-out way (net/fanout.h): no usual reply. (A usual
  // reply, ACK | ONDISK, completes a fan-out request too.)
  bool fanout = false;

  // Names, and the data in all, before anything is done with them.
  if (int r = WriteLimits(cct_->_conf).check_message(oid, op->get_data_len(), is_write); r < 0) {
    ldout(cct_, 0) << "refused an op of " << op->get_source() << " on " << log_name(oid.oid.name)
                   << " with " << op->get_data_len() << " bytes of data: " << cpp_strerror(r) << dendl;
    reply(r, eversion_t(), 0);
    co_return;
  }

  // From begin() on, later ops on the object wait for this one if the
  // interval changes, until it ends or starts again (held.h).
  struct Began {
    Osd* osd;
    spg_t spg;
    HeldOps<hobject_t, HeldOp>::Running r;
    void end() {
      if (!r.leave()) return;  // nobody waits for it: the usual case
      auto it = osd->held_.find(spg);
      if (it != osd->held_.end() && it->second.end(r)) osd->object_readable(spg, r.object());
    }
    ~Began() { end(); }
  } began{this, spg, {seq, oid}};
  // The interval changed: from the start, in its old place.
  auto again = [&] {
    began.end();
    op->set_snapid(asked_snap);
    dispatch_op(std::move(c), std::move(op), std::move(accepted), seq);
  };

  // A resent write we already have in the PG log: answer from the log
  // (after it is on disk everywhere), never apply it twice.
  struct Logged {
    eversion_t v;
    version_t uv = 0;
    int rc = 0;
  };
  auto find_logged = [&op, is_write](PG* p) -> std::optional<Logged> {
    Logged d;
    std::vector<pg_log_op_return_item_t> rets;
    if (!is_write ||
        !p->ps().get_pg_log().get_log().get_request(op->get_reqid(), &d.v, &d.uv, &d.rc, &rets))
      return std::nullopt;
    return d;
  };
  auto answer_logged = [&](PG* p, Logged d) -> rt::Task<void> {
    ++stats_.dup_ops;
    if (op->get_retry_attempt() > 0) accepted_.found(*op);
    int r = co_await p->wait_for_write(d.v);
    OPTRACE(op, "dup of " << d.v << ": " << r);
    if (r == PG::kCancelled) {
      again();
      co_return;
    }
    reply(d.rc, d.v, d.uv);
    // Its watches, if it was cancelled before they took effect.
    if (const auto on = store_->lookup(oid); d.rc == 0 && !accepted->stopped() && on && !is_whiteout(on))
      watches_->apply_logged(*op, oid, cct_->_conf->osd_client_watch_timeout, c, answered);
  };
  // It may not start any more (fence.h).
  auto stop = [&](const char* when) {
    OPTRACE(op, (accepted->fenced ? "refused: blocklisted " : "dropped: a gap in the maps ") << when);
    if (accepted->fenced) reply(-EBLOCKLISTED, eversion_t(), 0);
  };
  const epoch_t interval = pg->ps().get_info().history.same_interval_since;
  auto& held = held_[spg];  // only until the first wait: the PG may go
  const auto logged = find_logged(pg);
  if (is_write) pg->write_looked_up(*op, c, logged ? &logged->v : nullptr);
  if (auto d = logged) {
    held.begin(began.r);
    co_await answer_logged(pg, *d);
    co_return;
  }
  if (full == nvosd::FullAction::kEnospc) {  // (one already applied was answered above)
    reply(-ENOSPC, eversion_t(), 0);
    co_return;
  }
  // An object some shard misses: recover it first (as Ceph does for a
  // degraded object), with the op held until that is done. Behind it, in
  // order, all that come for the object meanwhile. From here to the object's
  // lock nothing may wait: that is what keeps the order of those let go.
  const bool missing = pg->is_missing_anywhere(oid);
  // A write to the chunk being scrubbed waits for the end of the chunk.
  const bool in_scrub = pg->scrub_blocks(oid);
  const bool scrubbed = is_write && in_scrub;
  const bool passes = in_scrub && !missing &&
                      watches_->may_overtake(oid, op->get_source(), op->ops, op->get_flags());
  if (!passes && held.must_wait_for(oid, missing || scrubbed)) {
    if (missing || !scrubbed) ++stats_.recovery_waits;
    OPTRACE(op, "held: " << oid << (missing ? " is missing" : scrubbed ? " is being scrubbed"
                                                              : " has older ops waiting"));
    const bool first = missing && !waited_for(spg, oid);
    if (!missing || !back_off(c, *op, &oid)) {
      op->set_snapid(asked_snap);  // as it came: it runs from the start again
      accepted->mark(missing ? OpEvents::kWaitObject : scrubbed ? OpEvents::kWaitScrub : OpEvents::kWaitOlder);
      held.hold(oid, {seq, std::move(c), std::move(op), std::move(accepted)});
    }
    if (missing) recover_for_clients(spg, oid, first);
    co_return;
  }
  held.begin(began.r);
  // From this step on, scrub waits for the writes in its chunk.
  struct Inflight {
    PG* pg;
    std::shared_ptr<bool> alive;
    const hobject_t& oid;
    ~Inflight() {
      if (alive && *alive) pg->write_finished(oid);
    }
  } inflight{pg, is_write ? pg->alive() : nullptr, oid};
  if (is_write) pg->write_started(oid);

  // A pure write pipelines behind the writes still committing on the
  // object; anything that reads its data waits for them (see ObjLock), as
  // their data may not be on disk yet. Judged by the ops, not the message's
  // flags: librbd's object map updates (class calls that read, then write)
  // come with neither READ nor EXEC set, and read blocks still being written.
  const bool reads = std::any_of(op->ops.begin(), op->ops.end(),
                                 [](const OSDOp& o) { return o.op.op & CEPH_OSD_OP_MODE_RD; });
  const bool pipelined = is_write && !reads;
  if (pipelined) ++stats_.pipelined;
  else if (is_write) { ++stats_.unpipelined_writes; stats_.last_unpipelined_flags = op->get_flags(); }
  ObjLock* l = co_await lock_obj(oid, !pipelined);
  co_await store_->warm(oid);  // into memory, for the lookups from here on
  accepted->mark(OpEvents::kStarted);
  pg = find_pg(spg);
  if (!pg) {  // removed meanwhile: its client may lack the map that says so
    unlock_obj(oid, l);
    again();
    co_return;
  }
  // The PG changed while the op waited: from the start again, when it is
  // active. Until then its log may lack a write that another primary took
  // meanwhile, or hold one that peering rolls back, and its objects may be
  // older than what clients have seen.
  auto same_interval = [&](PG* p) {
    return p && p->ps().is_active() &&
           p->ps().get_info().history.same_interval_since == interval;
  };
  if (!same_interval(pg)) {
    unlock_obj(oid, l);
    again();
    co_return;
  }
  // Fenced off while it waited. (Also for a write that turns out to be in the
  // log already: as ceph-osd, which looks at the blocklist first.)
  if (accepted->stopped()) {
    unlock_obj(oid, l);
    stop("while it waited");
    co_return;
  }
  // Again: the first copy of a resent write may have been waiting (for a
  // recovery, a scrub or this lock) when we looked above, and has logged
  // its write since. No later copy can get past here before this one logs
  // its own: that happens under the lock.
  if (auto d = find_logged(pg)) {
    unlock_obj(oid, l);
    co_await answer_logged(pg, *d);
    co_return;
  }
  // The client was told to keep it while it waited, and sends it again, as all
  // behind it here: that copy runs. This one could be refused after the client
  // has sent the other, which would then run though the client heard that it failed.
  if (accepted->sent_again) {
    unlock_obj(oid, l);
    OPTRACE(op, "dropped: the client was told to keep it while it waited");
    co_return;
  }
  // Nor may it pass an older write of this client that was dropped (dropped.h).
  // One that the client would not send again gets an answer.
  const bool resent = nvosd::sent_again(op->get_flags());
  if ((is_write || resent) && !may_run_after_dropped(spg, oid, c, *op)) {
    unlock_obj(oid, l);
    if (resent) {
      ++stats_.failsafe_drops;
      OPTRACE(op, "dropped: after one without room");
    } else {
      reply(-ENOSPC, eversion_t(), 0);
    }
    co_return;
  }
  if (snap != CEPH_NOSNAP) {  // a read: check_op_caps refuses writes at a snapshot
    snapid_t target = CEPH_NOSNAP;
    const store::OnodeRef head = store_->lookup(oid);
    const int sr = resolve_snap(load_snapset(head), head && !is_whiteout(head), snap, &target);
    if (sr < 0) {
      unlock_obj(oid, l);
      reply(sr, eversion_t(), 0);
      co_return;
    }
    op->set_snapid(target);
    if (target != CEPH_NOSNAP) {
      co_await store_->warm(op->get_hobj());
      pg = find_pg(spg);
      if (!pg) {
        unlock_obj(oid, l);
        again();
        co_return;
      }
    }
  }
  WriteOut w;
  int r = 0;
  auto run = [&](bool* unreadable) -> rt::Task<int> {
    w = WriteOut();
    for (auto& o : op->ops) {  // (of the run before)
      o.outdata.clear();
      o.rval = 0;
    }
    const int res = co_await do_ops(*pg, *op, c, is_write, &w);
    *unreadable = w.ctx && w.ctx->read_error;
    co_return res;
  };
  auto repair = [&]() -> rt::Task<Repair> {
    OPTRACE(op, "cannot read " << op->get_hobj());
    pg = find_pg(spg);
    if (!same_interval(pg)) co_return Repair::kMoved;
    const Repair did = co_await pg->repair_unreadable(op->get_hobj(), is_write);
    pg = find_pg(spg);
    if (!same_interval(pg)) co_return Repair::kMoved;
    if (did == Repair::kDone) ++sh_.reads_repaired;
    co_return did;
  };
  if (!co_await run_repairing(run, repair, &r)) {
    unlock_obj(oid, l);
    again();
    co_return;
  }
  // Room for it, here and on the replicas, before the PG log has it: from then
  // on every one of them must commit it. No wait from there to submit_write.
  store::Need need;
  Room got = Room::kYes;
  if (r >= 0 && w.writes) {
    const bool dropped = no_room(false, false, cct_->_conf->osd_failsafe_full_ratio, op->get_flags()).action ==
                         nvosd::FullAction::kDrop;
    got = co_await room_for_write(spg, interval, oid, w.t, dropped, came, &need, accepted->record.get());
  }
  if (stopping_) {  // (its client sends it to the next primary)
    unlock_obj(oid, l);
    OPTRACE(op, "dropped: the OSD stops");
    co_return;
  }
  // The last time it waited before its write is in the log.
  if (accepted->stopped()) {
    unlock_obj(oid, l);
    stop("while it ran");
    co_return;
  }
  // Told to keep it only now: if it runs, the copy finds it in the log. But no
  // answer that it failed, as above, and no mark: all behind it are kept, too.
  if (accepted->sent_again && (r < 0 || got != Room::kYes)) {
    unlock_obj(oid, l);
    OPTRACE(op, "dropped: failed (" << r << "), and the client was told to keep it");
    co_return;
  }
  if (got != Room::kYes) {
    // (Not only its size, while a PG log waits: that keeps room from usual writes too.)
    const bool only_large = got == Room::kTooLarge || !store_->could_fit(need) ||
                            (got == Room::kNoneHere && need.size() > kPeerWrite && has_usual_room() &&
                             !pg_commits_.short_of_room());
    const NoRoom no = no_room(got == Room::kNoneHere, only_large, cct_->_conf->osd_failsafe_full_ratio,
                              op->get_flags());
    const bool drop = no.action == nvosd::FullAction::kDrop;
    log_no_room(find_pg(spg), oid, need.size(), got == Room::kNoneHere, drop);
    if (no.say_full) say_full();
    if (drop) {
      ++stats_.failsafe_drops;
      OPTRACE(op, "dropped: no room");
      drop_write(spg, oid, c, *op);
      unlock_obj(oid, l);
      co_return;
    }
    r = -ENOSPC;
  }
  eversion_t v(epoch(), w.user_version);
  version_t uv = w.user_version;
  if (r >= 0 && w.writes) {
    if (g_lat_enabled)
      g_write_lat.queue.add(std::chrono::duration<double, std::micro>(
                                ceph::mono_clock::now() - arrived).count());
    // do_ops may have waited on a read: what it read, and that the log did
    // not have this request, holds only for the interval it began in.
    pg = find_pg(spg);
    if (!same_interval(pg)) pg = nullptr;  // as cancelled: run it again
    // Fan-out: the client's map gives the acting set it expects acks from:
    // only in the current interval, and with no backfill or recovery
    // targets beyond it.
    PG::FanOut fo;
    bool early = false;
    if (pg && (op->get_flags() & net::kOpFanout) && pg->ps().is_clean() &&
        op->get_map_epoch() >= pg->ps().get_info().history.same_interval_since) {
      fo.on_local = [&] {
        fanout = true;
        auto m = ceph::make_message<MOSDOpReply>(op.get(), 0, epoch(), CEPH_OSD_FLAG_ACK, true);
        m->set_reply_versions(v, uv);
        ++stats_.fanout_replies;
        answered = !c->closed();
        c->send(std::move(m), net::answered(*op));
        accepted->mark(OpEvents::kCommitSent);
        early = true;
      };
    }
    // Pipelined: the next op on the object may start once this write is in
    // the store's index (released by the transaction's on_applied_sync, or
    // here if it never got that far); it stays counted until it commits.
    auto locked = std::make_shared<bool>(true);
    auto release = [this, oid, l, locked] {
      if (!std::exchange(*locked, false)) return;
      ++l->committing;
      unlock_obj(oid, l);
    };
    if (pipelined) w.t.register_on_applied_sync(new LambdaContext([release](int) { release(); }));
    int wr = pg ? co_await pg->submit_write(oid, op->get_reqid(), op->get_mtime(),
                                            std::move(w.t), w.info, &v, &uv, need,
                                            fo.on_local ? &fo : nullptr, accepted->record)
                : PG::kCancelled;
    if (pipelined) {
      release();  // no-op if the store already applied it
      commit_done(oid, l);
      l = nullptr;
    }
    // The client has (or will have) every replica's ack: the early reply
    // was all it needed from us.
    fanout = early && wr >= 0 && fo.replicas_acked;
    OPTRACE(op, "write " << v << ": " << wr);
    if (wr == PG::kCancelled) {
      // The interval changed under the write: run the op again in the new
      // one (it finds its log entry if the write survived peering).
      if (l) unlock_obj(oid, l);
      again();
      co_return;
    }
    if (wr < 0) r = wr;
  }
  if (l) unlock_obj(oid, l);
  if (!fanout) reply(r, v, uv);
  else ++stats_.ops;
  if (fanout) note_answered(r, false);
  if (r >= 0 && w.ctx) {  // watch effects, after the reply (as Ceph orders them)
    if (w.info.existed && !w.ctx->exists) watches_->object_removed(oid);
    // Fenced off while its write committed: its watches are gone already.
    if (!accepted->stopped()) watches_->apply(*w.ctx, op->get_source(), c, answered);
  }
  if (g_lat_enabled && w.ctx) {
    const double us = std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - arrived).count();
    if (w.writes) {
      g_write_lat.total.add(us);
      g_write_lat.hop.add(hop_us);
    } else {
      g_read_lat.total.add(us);
      g_read_lat.hop.add(hop_us);
      g_read_lat.store.add(w.ctx->store_read_us);
    }
  }
}

void Osd::drop_write(spg_t pgid, const hobject_t& oid, const std::shared_ptr<net::Msgr2Conn>& c, const MOSDOp& op) {
  // (Of a map older than the last MapStore::kKept we cannot tell, and take it for one without
  // the flag. If it had it, and the client gives this write up, its later ones wait for
  // the next flag. The other way they could pass this one.)
  const auto sent = epochs_.find(op.get_map_epoch());
  dropped_[pgid].drop(oid, c, op.get_tid(), op.get_map_epoch(), full_for_clients(*map_, pgid) ? epoch() : 0,
                      sent != epochs_.end() && sent->second.has(pgid.pool()));
}

bool Osd::may_run_after_dropped(spg_t pgid, const hobject_t& oid, const std::shared_ptr<net::Msgr2Conn>& c,
                                const MOSDOp& op) {
  auto it = dropped_.find(pgid);
  if (it == dropped_.end()) return true;  // nearly always
  const bool may = it->second.may_run(oid, c, op.get_tid(), op.get_map_epoch());
  auto held = held_.find(pgid);
  it->second.op_came(c, op.get_map_epoch(), [&](const hobject_t& o) {
    return object_locks_.count(o) || (held != held_.end() && !held->second.empty());
  });
  if (it->second.empty()) dropped_.erase(it);
  return may;
}

void Osd::say_full() {
  const epoch_t e = std::max<epoch_t>(1, epoch());
  for (epoch_t was = sh_.was_full; was < e && !sh_.was_full.compare_exchange_weak(was, e);) {}
}

int32_t Osd::room_result(spg_t pgid, bool* behind_log) {
  // A PG log waits: new shares would keep it out. What was promised before counts on.
  const bool waits = pg_commits_.short_of_room();
  const uint64_t share =
      waits ? 0 : room_share(*store_, nvosd::failsafe_ratio(cct_->_conf->osd_failsafe_full_ratio), pgs_.size());
  // (Not by what the share would be without it: what the log has written so far, also in a try
  // that was refused, makes the store look full until the next checkpoint.)
  if (behind_log) *behind_log = log_here();
  if (waits) promises_.told_full(pgid, rt::Clock::now());
  else promises_.told(pgid, share, rt::Clock::now());
  return room_to_result(share);
}

uint64_t Osd::leave_free(bool quick) {
  return osd::leave_free(*store_, nvosd::failsafe_ratio(cct_->_conf->osd_failsafe_full_ratio), pgs_.size(),
                         quick ? promises_.at_most() : promises_.sum(rt::Clock::now())) +
         pg_commits_.wanted();
}

// (The first as in PG::log_to_trim(); the last is what replicas say, and are asked for. A PG log
// that waits a little may wait only for shares to run out, as in report_loop().)
uint64_t Osd::log_share() const {
  if (pg_commits_.short_of_room(kLogMayWait)) return 0;
  return room_share(*store_, nvosd::failsafe_ratio(cct_->_conf->osd_failsafe_full_ratio), pgs_.size());
}
bool Osd::logs_may_grow() const { return store_->fullness() <= 0.8 && log_share() >= kPeerWrite; }
bool Osd::pauses_writes(spg_t pgid, epoch_t e) const {
  const OSDMapRef m = map_ && map_->get_epoch() == e ? map_ : get_map(e);
  return !m || m->test_flag(CEPH_OSDMAP_PAUSEWR) || full_for_clients(*m, pgid);
}

void Osd::say_room_lost() {
  const double failsafe = nvosd::failsafe_ratio(cct_->_conf->osd_failsafe_full_ratio);
  const double end = osd::room_end(failsafe, store_->data_size(), store_->slack(), pgs_.size());
  if (!osd::room_lost(end, failsafe) || (end > room_end_said_ - 0.1 && !(end <= 0 && room_end_said_ > 0))) return;
  room_end_said_ = end;
  std::ostringstream o;
  o << "osd." << cfg_.whoami << (sh_.nshards > 1 ? "/" + std::to_string(shard_) : std::string()) << ": " << pgs_.size()
    << " PGs are many for a store of " << (store_->data_size() >> 20) << " MiB: it is full at " << int(end * 100)
    << "%, the rest is kept for one write from each of them. "
    << (end <= 0 ? "It takes no data. " : "") << "Fewer PGs or a larger store help\n";
  std::cerr << o.str() << std::flush;
}

bool Osd::has_usual_room() const {
  return osd::has_usual_room(*store_, nvosd::failsafe_ratio(cct_->_conf->osd_failsafe_full_ratio), pgs_.size());
}

bool Osd::backfill_full(uint64_t more) const {
  for (auto& [id, pg] : pgs_) more += pg->backfill_to_come();
  const double used = store_->fullness() + double(more) / double(std::max<uint64_t>(1, store_->data_size()));
  const unsigned s = nvosd::full_state(used, map_->get_nearfull_ratio(), map_->get_backfillfull_ratio(),
                                       map_->get_full_ratio(), cct_->_conf->osd_failsafe_full_ratio);
  return s == CEPH_OSD_BACKFILLFULL || s == CEPH_OSD_FULL;
}

// Why a client's write does not go: what it needs, and what there is.
void Osd::log_no_room(PG* pg, const hobject_t& oid, uint64_t need, bool here, bool dropped) {
  const auto n = no_room_said_.next(rt::Clock::now());
  if (!n) return;
  const auto kib = [](uint64_t bytes) { return std::to_string((bytes + 1023) / 1024) + " KiB"; };
  std::ostringstream o;
  o << "osd." << whoami() << ": no room for a write to " << log_name(oid.oid.name) << " (pool " << oid.pool
    << "), which needs " << kib(need) << ": ";
  const auto least = pg && !here ? pg->least_room() : std::nullopt;
  if (least) o << "osd." << least->first.osd << " has room for " << kib(least->second) << " at once from pg " << pg->pgid();
  else if (here) o << "the store here is " << int(100 * store_->fullness()) << "% full, and "
                   << kib(leave_free()) << " of it are kept";
  else o << "a replica has none";
  o << (dropped ? ". It waits for the full flag" : ". Refused with ENOSPC");
  if (*n) o << " (" << *n << " more since the last such line)";
  std::cerr << o.str() << std::endl;
}

// (kYes also when the PG has changed: what follows looks at that.)
rt::Task<Osd::Room> Osd::room_for_write(spg_t spg, epoch_t interval, hobject_t oid, ObjectStore::Transaction& t,
                                        bool dropped, rt::Clock::time_point came, store::Need* need, LiveOp* record) {
  using Go = PeerRoom<pg_shard_t>::Go;
  uint64_t place = 0;  // in the line of writes that wait for replicas
  auto find = [&]() -> PG* {
    PG* pg = find_pg(spg);
    return pg && pg->ps().is_active() && pg->ps().get_info().history.same_interval_since == interval ? pg : nullptr;
  };
  PG* pg = find();
  if (!pg) co_return Room::kYes;
  *need = store::need_at_most(t);
  need->set_log(pg->log_to_trim());
  std::optional<rt::Clock::time_point> until;
  RoomLine::Place in_line(room_line_);
  auto own = [&] {
    LogsBeside logs{store_->staged_left() + pg_commits_.wanted()};
    if (const auto since = pg_commits_.waits_since()) logs.until = *since + kLogMayWait;
    if (!dropped) logs.give_up = came + kLogsWritten;
    return own_room(in_line, *store_, *need, [this] { return leave_free(); }, rt::Clock::now(), &until,
                    [&](std::chrono::milliseconds d) { return reactor_.sleep_for(d); }, kPromised, logs);
  };
  // Nearly always: plenty.
  auto room = [&] {
    return store_->has_room(beside(*need, leave_free(true))) &&
           (need->frees() || pg->peers_have_room(oid, need->size(), dropped, &place) == Go::kYes);
  };
  if (need->frees() ? room() : room_line_.passes(need->size(), room)) co_return Room::kYes;
  // (In another interval the line is a new one.)
  auto done = [&](Room r) {
    if (PG* p = find()) p->leave_line(place);
    return r;
  };
  if (record) record->mark(OpEvents::kWaitRoom);
  store::Txn txn;
  std::string err;
  if (store::from_ceph(t, &txn, &err) < 0) co_return done(Room::kYes);  // queue_transaction() says so
  for (;;) {
    *need = co_await store_->need(txn);  // (again after each wait: the tree changes)
    if (!(pg = find())) co_return done(Room::kYes);
    need->set_log(pg->log_to_trim());
    const Go go = need->frees() ? Go::kYes
                                : pg->peers_have_room(oid, need->size(), dropped, &place, rt::Clock::now() - came);
    if (go == Go::kBehindLog || go == Go::kWait) in_line.step_aside();  // for another OSD: it holds up nobody here
    if (go == Go::kBehindLog) {
      co_await reactor_.sleep_for(std::chrono::milliseconds(50));
      if (stopping_) co_return Room::kYes;  // execute() drops it
      continue;
    }
    if (go == Go::kNoRoom) co_return done(Room::kNoPeer);
    if (go == Go::kTooLarge) co_return done(Room::kTooLarge);
    if (go == Go::kWait) {
      if (stopping_) co_return Room::kYes;  // (nothing would wake it any more)
      co_await pg->wait_for_peers();
      if (stopping_) co_return Room::kYes;
      continue;
    }
    const int r = co_await own();
    if (r == 0 || !find()) co_return done(Room::kYes);
    if (r == -ENOSPC) co_return done(Room::kNoneHere);
    if (r != -EAGAIN) co_return done(Room::kYes);  // the commit will say it
  }
}

rt::Task<int> Osd::do_ops(PG& pg, MOSDOp& m, std::shared_ptr<net::Msgr2Conn> conn,
                          bool may_write, WriteOut* out) {
  out->map = map_;
  out->ctx = std::make_unique<OpCtx>(*store_, cct_, *out->map, pg.pgid(), m, conn, out->t, out->info);
  OpCtx& ctx = *out->ctx;
  ctx.may_write = may_write;
  ctx.pg_user_version = pg.ps().get_info().last_user_version;  // (now: the PG can go while an op waits)
  const hobject_t& oid = ctx.oid;
  const store::OnodeRef& on = ctx.on;
  bool& exists = ctx.exists;
  uint64_t& size = ctx.size;
  out->user_version = ctx.user_version;
  auto own_lock_addr = [&] {
    int refused = 0;  // over a limit: the lock stays as it is, and is not broken
    ClsObject co = cls_object_now(ctx, &refused);
    if (cls_lock_own_addr(co) && !refused)
      ldout(cct_, 1) << "lock of " << co.client << " on " << oid << ": address of an older build replaced by "
                     << co.client_addr << dendl;
  };

  // Valid if m writes: check_op_caps saw to it.
  const SnapContext snapc = write_snapc(out->map->get_pg_pool(m.get_pg().pool()), m);

  const uint64_t max_omap = cct_->_conf.get_val<uint64_t>("osd_max_omap_entries_per_request");

  int result = 0;
  for (auto& o : m.ops) {
    int r = 0;
    auto& x = o.op.extent;
    auto in = o.indata.cbegin();
    try {
      switch (o.op.op) {
        // ---- reads
        case CEPH_OSD_OP_READ:
        case CEPH_OSD_OP_SYNC_READ:
        case CEPH_OSD_OP_SPARSE_READ: {
          ++stats_.reads;
          if (!exists) { r = -ENOENT; break; }
          ceph::bufferlist d;
          if (on) {
            uint64_t len = x.length ? x.length : UINT64_MAX;
            const auto s0 = ceph::mono_clock::now();
            r = co_await store_->read(oid, x.offset, len, &d, keep_in_cache(o.op.flags));
            if (g_lat_enabled)
              ctx.store_read_us += std::chrono::duration<double, std::micro>(ceph::mono_clock::now() - s0).count();
            ctx.read_error |= r == -EIO;
            if (r < 0) break;
          }
          x.length = d.length();
          if (o.op.op == CEPH_OSD_OP_SPARSE_READ) {
            std::map<uint64_t, uint64_t> extents;
            if (d.length()) extents[x.offset] = d.length();
            ceph::encode(extents, o.outdata);
            ceph::encode(d, o.outdata);
          } else {
            o.outdata = std::move(d);
          }
          break;
        }
        case CEPH_OSD_OP_CMPEXT: {
          if (!exists) { r = -ENOENT; break; }
          ceph::bufferlist d;
          if (on && o.indata.length()) {
            r = co_await store_->read(oid, x.offset, o.indata.length(), &d, keep_in_cache(o.op.flags));
            ctx.read_error |= r == -EIO;
            if (r < 0) break;
          }
          std::string want = o.indata.to_str(), have = d.to_str();
          have.resize(want.size(), '\0');
          for (size_t i = 0; i < want.size(); ++i)
            if (want[i] != have[i]) { r = -MAX_ERRNO - int(i); break; }
          break;
        }
        case CEPH_OSD_OP_STAT: {
          if (!exists) { r = -ENOENT; break; }
          ceph::encode(size, o.outdata);
          ceph::encode(ctx.mtime(), o.outdata);
          break;
        }
        case CEPH_OSD_OP_ASSERT_VER: {
          uint64_t ver = o.op.assert_ver.ver;
          if (!ver) r = -EINVAL;
          else if (ver < ctx.user_version) r = -ERANGE;
          else if (ver > ctx.user_version) r = -EOVERFLOW;
          break;
        }
        case CEPH_OSD_OP_GETXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          r = ctx.read_attr(user_attr(name), &o.outdata);
          if (r < 0) break;
          o.op.xattr.value_len = o.outdata.length();  // the result stays 0, as Ceph
          break;
        }
        case CEPH_OSD_OP_GETXATTRS: {
          std::map<std::string, ceph::bufferlist> attrs;
          r = ctx.read_attrs(&attrs);
          if (r == 0) ceph::encode(attrs, o.outdata);
          break;
        }
        case CEPH_OSD_OP_CMPXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          ceph::bufferlist cur;  // (one that is not there compares as empty)
          r = ctx.read_attr(user_attr(name), &cur);
          if (r < 0 && r != -ENODATA) break;
          auto cmp = [&](const auto& a, const auto& b) -> int {
            switch (o.op.xattr.cmp_op) {
              case CEPH_OSD_CMPXATTR_OP_EQ: return a == b;
              case CEPH_OSD_CMPXATTR_OP_NE: return a != b;
              case CEPH_OSD_CMPXATTR_OP_GT: return a > b;
              case CEPH_OSD_CMPXATTR_OP_GTE: return a >= b;
              case CEPH_OSD_CMPXATTR_OP_LT: return a < b;
              case CEPH_OSD_CMPXATTR_OP_LTE: return a <= b;
              default: return -EINVAL;
            }
          };
          if (o.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_STRING) {
            std::string want;
            in.copy(o.op.xattr.value_len, want);
            r = cmp(want, cur.to_str());
          } else if (o.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_U64) {
            uint64_t want, have = 0;
            ceph::decode(want, in);
            if (cur.length()) {
              std::string c = cur.to_str();
              if (std::from_chars(c.data(), c.data() + c.size(), have).ec != std::errc()) {
                r = -EINVAL;
                break;
              }
            }
            r = cmp(want, have);
          } else {
            r = -EINVAL;
          }
          if (r == 0) r = -ECANCELED;  // comparison false
          break;
        }

        // ---- omap reads (the object as before the message)
        case CEPH_OSD_OP_OMAPGETKEYS: {
          std::string start_after;
          uint64_t max;
          ceph::decode(start_after, in);
          ceph::decode(max, in);
          if (!exists) { r = -ENOENT; break; }
          std::set<std::string> keys;
          bool more;
          co_await store_->read_index([&] {
            ctx.omap_range(start_after, "", std::min(max, max_omap), nullptr, &keys, &more);
          });
          ceph::encode(keys, o.outdata);
          ceph::encode(more, o.outdata);
          break;
        }
        case CEPH_OSD_OP_OMAPGETVALS: {
          std::string start_after, prefix;
          uint64_t max;
          ceph::decode(start_after, in);
          ceph::decode(max, in);
          ceph::decode(prefix, in);
          if (!exists) { r = -ENOENT; break; }
          std::map<std::string, ceph::bufferlist> vals;
          bool more;
          co_await store_->read_index([&] {
            ctx.omap_range(start_after, prefix, std::min(max, max_omap), &vals, nullptr, &more);
          });
          ceph::encode(vals, o.outdata);
          ceph::encode(more, o.outdata);
          break;
        }
        case CEPH_OSD_OP_OMAPGETHEADER:
          if (!exists) { r = -ENOENT; break; }
          o.outdata = ctx.omap_header();
          break;
        case CEPH_OSD_OP_OMAPGETVALSBYKEYS: {
          std::set<std::string> keys;
          ceph::decode(keys, in);
          if (!exists) { r = -ENOENT; break; }
          std::map<std::string, ceph::bufferlist> vals;
          co_await store_->read_index([&] {
            vals.clear();
            ceph::bufferlist v;
            for (auto& k : keys)
              if (ctx.omap_get(k, &v)) vals[k] = v;
          });
          ceph::encode(vals, o.outdata);
          break;
        }
        case CEPH_OSD_OP_OMAP_CMP: {
          std::map<std::string, std::pair<ceph::bufferlist, int>> asserts;
          ceph::decode(asserts, in);
          if (!exists) { r = -ENOENT; break; }
          std::map<std::string, ceph::bufferlist> values;
          co_await store_->read_index([&] {
            for (auto& [k, want] : asserts) ctx.omap_get(k, &values[k]);
          });
          for (auto& [k, want] : asserts) {
            const ceph::bufferlist& have = values[k];
            int c = have.contents_equal(want.first) ? 0 : (have < want.first ? -1 : 1);
            bool ok;
            switch (want.second) {
              case CEPH_OSD_CMPXATTR_OP_EQ: ok = c == 0; break;
              case CEPH_OSD_CMPXATTR_OP_LT: ok = c < 0; break;
              case CEPH_OSD_CMPXATTR_OP_GT: ok = c > 0; break;
              default: r = -EINVAL; ok = true;
            }
            if (r < 0) break;
            if (!ok) { r = -ECANCELED; break; }
          }
          break;
        }

        // ---- watch/notify (effects after the message succeeds)
        case CEPH_OSD_OP_LIST_WATCHERS: {
          if (!exists) { r = -ENOENT; break; }
          obj_list_watch_response_t resp;
          watches_->list(oid, &resp);
          resp.encode(o.outdata, m.get_connection()->get_features());
          break;
        }
        case CEPH_OSD_OP_LIST_SNAPS: {
          if (!on) { r = -ENOENT; break; }  // a whiteout head still lists its clones
          const SnapSet& ss = ctx.snapset;
          obj_list_snap_response_t resp;
          for (auto cid : ss.clones) {
            clone_info ci;
            ci.cloneid = cid;
            auto cs = ss.clone_snaps.find(cid);
            auto co = ss.clone_overlap.find(cid);
            auto csz = ss.clone_size.find(cid);
            if (cs == ss.clone_snaps.end() || co == ss.clone_overlap.end() ||
                csz == ss.clone_size.end()) {
              r = -EINVAL;
              break;
            }
            ci.snaps.assign(cs->second.rbegin(), cs->second.rend());  // ascending
            for (auto i = co->second.begin(); i != co->second.end(); ++i)
              ci.overlap.emplace_back(i.get_start(), i.get_len());
            ci.size = csz->second;
            resp.clones.push_back(std::move(ci));
          }
          if (r < 0) break;
          if (exists) {
            clone_info ci;
            ci.cloneid = CEPH_NOSNAP;
            ci.size = size;
            resp.clones.push_back(ci);
          }
          resp.seq = ss.seq;
          resp.encode(o.outdata);
          break;
        }
        case CEPH_OSD_OP_ROLLBACK:
          r = ctx.rollback(snapid_t(uint64_t(o.op.snap.snapid)));
          break;
        case CEPH_OSD_OP_WATCH: {
          if (!exists) { r = -ENOENT; break; }
          r = watches_->check(oid, m.get_source(), o.op);
          if (r < 0) break;
          if (auto wc = WatchRegistry::registers(o.op, cct_->_conf->osd_client_watch_timeout)) {
            ctx.watch_connects.push_back(*wc);
            // librbd registers its watch again after our restart, so also when
            // that brought a newer build. (WATCH is a write, for the caps too.)
            own_lock_addr();
          } else if (o.op.watch.op == CEPH_OSD_WATCH_OP_UNWATCH) {
            ctx.unwatches.push_back(o.op.watch.cookie);
          }  // PING: checked above, refreshed by apply
          break;
        }
        case CEPH_OSD_OP_NOTIFY: {
          NotifyReq n;
          try {
            uint32_t ver;
            ceph::decode(ver, in);
            ceph::decode(n.timeout, in);
            ceph::decode(n.payload, in);
          } catch (const ceph::buffer::error&) {
            n.timeout = 0;
          }
          if (!n.timeout) n.timeout = cct_->_conf->osd_default_notify_timeout;
          if (!watches_->room_for(n.payload.length())) {
            r = -EBUSY;
            break;
          }
          n.cookie = o.op.notify.cookie;
          // Unique in the OSD: each core numbers its own.
          n.notify_id = (uint64_t(epoch()) << 32) |
                        ((watches_->next_notify_id() * sh_.nshards + shard_) & 0xffffffff);
          ceph::encode(n.notify_id, o.outdata);
          ctx.notifies.push_back(std::move(n));
          break;
        }
        case CEPH_OSD_OP_NOTIFY_ACK: {
          NotifyAck a;
          try {
            uint64_t cookie;
            ceph::decode(a.notify_id, in);
            ceph::decode(cookie, in);
            a.watch_cookie = cookie;
            if (!in.end()) ceph::decode(a.reply, in);
          } catch (const ceph::buffer::error&) {
            a.notify_id = o.op.watch.cookie;  // old clients
            a.watch_cookie.reset();
          }
          ctx.notify_acks.push_back(std::move(a));
          break;
        }

        case CEPH_OSD_OP_PGNLS: {
          if (m.get_snapid() != CEPH_NOSNAP) { r = -EINVAL; break; }
          pg_t raw = m.get_pg();
          pg_t pgt = map_->raw_pg_to_pg(raw);
          const pg_pool_t* pool = map_->get_pg_pool(pgt.pool());
          if (!pool) { r = -ENOENT; break; }
          pg_nls_response_t resp;
          resp.handle.decode(in);
          hobject_t pg_start = pgt.get_hobj_start();
          hobject_t pg_end = pgt.get_hobj_end(pool->get_pg_num());
          hobject_t lower = resp.handle;
          if ((!lower.is_max() && lower >= pg_end) || (lower != hobject_t() && lower < pg_start)) {
            r = -EINVAL;
            break;
          }
          if (lower < pg_start) lower = pg_start;
          uint32_t max = std::min<uint64_t>(cct_->_conf->osd_max_pgls, o.op.pgls.count);
          const std::string& ns = oid.nspace;
          hobject_t next = lower;
          // Filter as we go; ask the store for more until max entries or done.
          while (resp.entries.size() < max && next < pg_end) {
            auto batch = co_await store_->list(next, pg_end, max - resp.entries.size(), &next);
            for (auto& c : batch) {
              if (c.pool != int64_t(pgt.pool())) {  // a pool's last PG ends at max
                next = pg_end;
                break;
              }
              if (c.snap != CEPH_NOSNAP || is_pgmeta(c)) continue;
              co_await store_->warm(c);
              if (is_whiteout(store_->lookup(c))) continue;
              if (ns != LIBRADOS_ALL_NSPACES && c.get_namespace() != ns) continue;
              librados::ListObjectImpl item;
              item.nspace = c.get_namespace();
              item.oid = c.oid.name;
              item.locator = c.get_key();
              resp.entries.push_back(std::move(item));
            }
          }
          if (next >= pg_end) {
            r = 1;  // end of this PG
            resp.handle = pg_end;
          } else {
            resp.handle = next;
          }
          resp.encode(o.outdata);
          break;
        }

        // ---- writes (one transaction for the whole message)
        case CEPH_OSD_OP_CREATE:
          r = ctx.create(o.op.flags & CEPH_OSD_OP_FLAG_EXCL);
          break;
        case CEPH_OSD_OP_WRITE: {
          if (o.indata.length() < x.length) { r = -EINVAL; break; }
          ceph::bufferlist d;
          in.copy(x.length, d);
          r = ctx.write(x.offset, std::move(d));
          break;
        }
        case CEPH_OSD_OP_WRITESAME: {
          auto& ws = o.op.writesame;
          if (!ws.length) break;  // nothing to do, as in Ceph
          if (!ws.data_length || ws.length % ws.data_length || o.indata.length() != ws.data_length) {
            r = -EINVAL;
            break;
          }
          r = ctx.write_same(ws.offset, ws.length, o.indata);
          break;
        }
        case CEPH_OSD_OP_APPEND: {
          if (o.indata.length() < x.length) { r = -EINVAL; break; }
          ceph::bufferlist d;
          in.copy(x.length, d);
          r = ctx.write(size, std::move(d));
          break;
        }
        case CEPH_OSD_OP_WRITEFULL:
          r = ctx.write_full(o.indata);
          break;
        case CEPH_OSD_OP_TRUNCATE:
          if (!exists) { r = -ENOENT; break; }
          r = ctx.truncate(x.offset);
          break;
        case CEPH_OSD_OP_ZERO:
          r = ctx.limits.check_extent(x.offset, x.length);
          if (r == 0) r = exists ? ctx.zero(x.offset, x.length) : -ENOENT;
          break;
        case CEPH_OSD_OP_DELETE:
          if (!exists) { r = -ENOENT; break; }
          ctx.remove();
          break;
        case CEPH_OSD_OP_SETXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          ceph::bufferlist v;
          in.copy(o.op.xattr.value_len, v);
          r = ctx.setattr(user_attr(name), std::move(v));
          break;
        }
        case CEPH_OSD_OP_RMXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          if (!exists) { r = -ENOENT; break; }
          ctx.rmattr(user_attr(name));
          break;
        }
        case CEPH_OSD_OP_SETALLOCHINT:
          break;  // no effect on this store
        case CEPH_OSD_OP_OMAPSETVALS: {
          std::map<std::string, ceph::bufferlist> kv;
          ceph::decode(kv, in);
          ctx.omap_set(kv);
          break;
        }
        case CEPH_OSD_OP_OMAPSETHEADER:
          ctx.omap_set_header(o.indata);
          break;
        case CEPH_OSD_OP_OMAPCLEAR:
          if (!exists) { r = -ENOENT; break; }
          ctx.omap_clear();
          break;
        case CEPH_OSD_OP_OMAPRMKEYS: {
          std::set<std::string> keys;
          ceph::decode(keys, in);
          if (!exists) { r = -ENOENT; break; }
          ctx.omap_rm(keys);
          break;
        }
        case CEPH_OSD_OP_OMAPRMKEYRANGE: {
          std::string first, last;
          ceph::decode(first, in);
          ceph::decode(last, in);
          if (!exists) { r = -ENOENT; break; }
          ctx.omap_rm_range(first, last);
          break;
        }

        case CEPH_OSD_OP_CALL: {
          std::string cls, method;
          in.copy(o.op.cls.class_len, cls);
          in.copy(o.op.cls.method_len, method);
          ceph::bufferlist cin;
          in.copy(o.op.cls.indata_len, cin);
          // Methods read the omap as they go, which blocks this core for what
          // is not in memory. Most objects they are for have little: get it.
          if (on)
            co_await store_->read_index([&] {
              int n = 0;
              store_->omap_scan(*on, "", false, [&](std::string_view, std::string_view) { return ++n < 64; });
            });
          bool unmarked_write = false;
          r = run_method(ctx, [&](bool* is_write) {
            int cr = sh_.classes->call(ctx, cls, method, cin, &o.outdata, is_write);
            if (cr != -EOPNOTSUPP || cls != "lock" || sh_.classes->loaded(cls)) return cr;
            // libcls_lock.so not found: the built-in lock class.
            int refused = 0;  // a lock too large, or with too long a name
            ClsObject co = cls_object(ctx, &refused);
            const int flags = cls_lock_method_flags(method);
            *is_write = flags > 0 && (flags & CLS_METHOD_WR);
            const int lr = cls_lock_call(method, cin, &o.outdata, co);
            return lr >= 0 && refused ? refused : lr;
          }, &unmarked_write);
          // The client's caps were checked for what the method says it does.
          // Nothing of the message is applied, FAILOK or not.
          if (unmarked_write) {
            ldout(cct_, 0) << "method " << cls << "." << method
                           << " tried to update an object but is not marked WR" << dendl;
            o.rval = -EIO;
            co_return -EIO;
          }
          if (r > 0) r = 0;  // a method's positive result is not an op result
          // It takes over the locker's address as it is stored.
          if (r == 0 && cls == "lock" && method == "set_cookie") own_lock_addr();
          if (r == 0 && cls == "lock" && method == "get_info")
            cls_lock_fix_addrs(&o.outdata, [&](const entity_name_t& who) { return watches_->address_of(oid, who); });
          break;
        }
        default:
          r = -EOPNOTSUPP;
      }
    } catch (const ceph::buffer::error&) {
      r = -EINVAL;
    }
    o.rval = r;
    if (r == -EOPNOTSUPP || r == -EINVAL)
      std::cerr << "op " << ceph_osd_op_name(o.op.op) << " on " << oid << " from "
                << m.get_source() << ": " << cpp_strerror(r) << std::endl;
    if (r < 0 && !(o.op.flags & CEPH_OSD_OP_FLAG_FAILOK)) co_return r;
    if (r >= 0) result = r;
    ++ctx.subops;  // (also a failed one that may fail)
  }

  ctx.finish_snaps(snapc);
  if (int r = ctx.check_object(); r < 0) {
    if (PG* p = find_pg(m.get_spg())) p->report_damaged(oid);  // (we may have waited)
    co_return r;
  }
  if (int r = ctx.check_record(); r < 0) {
    ldout(cct_, 0) << "refused a write of " << m.get_source() << " on " << oid
                   << ": its omap, xattrs and extents are more than an OSD's log takes at once ("
                   << kMaxClientRecord << " bytes)" << dendl;
    co_return r;
  }
  out->writes = ctx.writes;
  stats_.writes += ctx.data_writes;
  ctx.finish_info();
  co_return result;
}

}  // namespace nvosd::osd
