// Copies of PGs that go, in an Osd of its own (one core, no monitors): what comes
// for a PG while its removal ends, and whom a clean PG tells to remove a copy. And
// PG logs that find no room, as far as it takes an Osd (staged_test has the rest).
#include <gtest/gtest.h>
#include <poll.h>

#include <functional>
#include <future>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <thread>

#include "auth/KeyRing.h"
#include "client_end.h"
#include "auth/none/AuthNoneProtocol.h"
#include "cls/lock/cls_lock_ops.h"
#include "global/global_init.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDRepOpReply.h"
#include "net/fanout.h"
#include "osd/op_caps.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/purge.h"
#include "osd/short_note.h"
#include "rt/reactor.h"
#include "store/store.h"
#include "temp_file.h"

using namespace std::chrono_literals;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;
}

namespace nvosd::net {
struct Msgr2ConnTest {
  static int fd(Msgr2Conn& c) { return c.stream_.fd(); }
  static const std::shared_ptr<std::atomic<int>>& ops(Msgr2Conn& c) { return c.ops_; }
  static bool at_once(Msgr2Conn& c) { return c.at_once_; }
  // As a client's after its handshake: it can be told to wait.
  static void can_wait(Msgr2Conn& c) {
    c.limited_ = true;
    c.features_ = CEPH_FEATURES_ALL;
  }
  static void set_lossless(Msgr2Conn& c) { c.lossless_ = true; }
};
}  // namespace nvosd::net

namespace nvosd::osd {

struct OsdTest {
  static void apply(Osd& o, OSDMapRef m) { apply(o, std::vector<OSDMapRef>{std::move(m)}); }
  static void apply(Osd& o, std::vector<OSDMapRef> m) { o.apply_maps(std::move(m), {.up = true, .up_epoch = 1}); }
  static void event(Osd& o, spg_t pg, PGPeeringEventRef e) { o.run_pg_event(pg, std::move(e)); }
  static void remove(Osd& o, spg_t pg, int from, epoch_t e) { o.handle_pg_remove(pg, from, e); }
  static size_t ops_held(Osd& o, spg_t pg) {
    auto it = o.held_.find(pg);
    size_t n = 0;
    if (it != o.held_.end()) it->second.for_each([&](const Osd::HeldOp&) { ++n; });
    return n;
  }
  static void op(Osd& o, std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> m) {
    o.dispatch_op(std::move(c), std::move(m));
  }
  // The client was told to wait with the PG, and knows it.
  static bool told_to_wait(Osd& o, std::shared_ptr<net::Msgr2Conn> c, spg_t pg) {
    Osd::ClientBackoffs::Backoff b, now;
    b.conn = c;
    b.pg = pg;
    b.begin = pg.pgid.get_hobj_start();
    b.end = pg.pgid.get_hobj_end(o.map_->get_pg_num(pg.pool()));
    const auto* added = o.backoffs_.add(b);
    return added && !o.backoffs_.ack(c.get(), added->id, &now);
  }
  static net::ClientBudget& budget(Osd& o) { return o.sh_.client_budget; }
  static size_t clients_waiting(Osd& o) { return o.backoffs_.size(); }
  static void room_loop(Osd& o) { rt::spawn(o.room_loop()); }
  static void trim_loop(Osd& o) { rt::spawn(o.snap_trim_loop()); }
  static bool may_boot(Osd& o) { return o.may_boot(); }
  static bool is_short(Osd& o) { return o.sh_.short_cores > 0; }
  static bool log_waits(Osd& o) { return o.pg_commits_.short_of_room(); }
  static int32_t room_result(Osd& o, spg_t pg) { return o.room_result(pg); }
  static uint64_t leave_free(Osd& o) { return o.leave_free(); }
  // So many PGs' primaries have heard a share, and are not there to be told anything else.
  static void promise(Osd& o, int pgs) {
    for (int i = 0; i < pgs; ++i) o.promises_.told(spg_t(pg_t(100000 + i, 77)), 1, rt::Clock::now());
  }
  static uint64_t promised(Osd& o) { return o.promises_.may_come(rt::Clock::now(), 0); }
  // As a write (a usual one of 4 KiB) asks for room; returns once it has an answer: is there any?
  static rt::Task<bool> asks_for_room(Osd& o, spg_t pg, hobject_t oid, size_t size = 4096) {
    ObjectStore::Transaction t;
    ceph::bufferlist b;
    b.append(std::string(size, 'w'));
    t.write(coll_t(pg), ghobject_t(oid), 0, b.length(), b);
    store::Need need;
    const auto got = co_await o.room_for_write(pg, o.find_pg(pg)->ps().get_info().history.same_interval_since, oid, t, true,
                                               rt::Clock::now(), &need);
    co_return got == Osd::Room::kYes;
  }
  static rt::Task<int> remove_from_full(Osd& o, spg_t pg, store::Txn t) { return o.remove_from_full(pg, std::move(t)); }
  static uint64_t log_leaves(Osd& o) { return o.log_wait({}, nullptr).leave(); }
  static bool says_full(Osd& o) { return o.pg_commits_.short_of_room(kPromised + 3s); }
  static void load_pgs(Osd& o) { o.load_pgs(); }
  static NotLoaded& not_loaded(Osd& o) { return o.sh_.not_loaded; }
  static std::vector<std::string> cluster_log(Osd& o) {
    std::vector<std::string> v;
    for (auto& e : o.sh_.cluster_log.take(rt::Clock::now(), true)) v.push_back(e.msg);
    return v;
  }
  static std::set<int64_t> unsplit_pools(Osd& o) { return o.unsplit_pools(); }
  static uint64_t held_entries(Osd& o) { return o.sh_.held.all(); }
  static uint64_t may_hold(Osd& o, spg_t pg) { return o.find_pg(pg)->limit_.entries; }
  // Others were promised all the room (for some 4 s), or it is there again.
  static void room_is_promised(Osd& o, bool all) {
    o.promises_ = {};
    if (all) o.promises_.told(spg_t(pg_t(77, 77)), 1ull << 40, rt::Clock::now());
  }
  static void scrubs_all(PG& pg) {
    pg.scrub_range_done_ = std::make_shared<rt::Event>();
    pg.scrub_begin_ = hobject_t(), pg.scrub_end_ = hobject_t::get_max();
  }
  static void scrubbed(PG& pg) { pg.end_scrub_range(); }
  // The client is told to wait with an object. (Its connection forgets that by forget().)
  static bool told_to_wait_with(Osd& o, std::shared_ptr<net::Msgr2Conn> c, spg_t pg, hobject_t oid) {
    return o.tell_to_wait(std::move(c), pg, oid, &oid, 0);
  }
  // Nobody else may use the object until free_object().
  static void take_object(Osd& o, hobject_t oid) {
    rt::spawn_fn([&o, oid]() -> rt::Task<void> { co_await o.lock_object(oid); });
  }
  static void free_object(Osd& o, const hobject_t& oid) { o.unlock_object(oid); }
  static void forget(Osd& o, const net::Msgr2Conn* c) { o.backoffs_.forget(c); }
  static bool is_to_wait(Osd& o, const net::Msgr2Conn* c, spg_t pg, const hobject_t& oid) { return o.backoffs_.blocks(c, pg, oid); }
  static bool is_free(Osd& o, const hobject_t& oid) { return !o.object_locks_.count(oid); }
  static size_t held_for(Osd& o, spg_t pg) { return o.find_pg(pg)->resent_.waits_for().first; }
  // Another PG's log waits for room since then; {}: none does.
  static void log_has_waited(Osd& o, std::optional<rt::Clock::duration> d) {
    o.pg_commits_.refused_.clear();
    if (d) o.pg_commits_.refused_[spg_t(pg_t(77, 77))] = rt::Clock::now() - *d;
  }
  static size_t wait_for_map(Osd& o) { return o.waiting_for_map_.size(); }
  static size_t tries(Osd& o) { return o.recovery_turns_.tries(); }
  static size_t turns_waiting(Osd& o) { return o.recovery_turns_.waiting(); }
  static net::Msgr2Server& server(Osd& o) { return *o.server_; }
  static rt::Task<void> purge(Osd& o, int64_t pool) { return o.purge_pool(pool); }
  static rt::Task<int> store_full(Osd& o, epoch_t e, ceph::bufferlist b) { return o.store_full(nullptr, e, std::move(b)); }
  static void from_mon(Osd& o, ceph::ref_t<Message> m) { o.handle_mon_message(std::move(m)); }
  static bool recovers(const PG& pg, const hobject_t& oid) { return pg.recovering_.count(oid); }  // a try runs
  // What osd.`to` gets with the next write.
  static pg_stat_t sent_stats(PG& pg, int to) { return pg.make_repop(PG::Repop{}, pg_shard_t(to))->pg_stats; }
  // Its statistics are those of an older build, without clones and whiteouts.
  static void counts_as_before(PG& pg) {
    pg.ps_.update_stats([](pg_history_t&, pg_stat_t& s) {
      auto& n = s.stats.sum;
      n.num_objects -= n.num_object_clones + n.num_whiteouts;
      n.num_object_clones = n.num_whiteouts = 0;
      s.dirty_stats_invalid = false;
      return false;
    });
  }
  static std::set<pg_shard_t> late(const PG& pg, const hobject_t& oid) { return pg.late_sources(oid); }
  // As mark_unfound_lost delete, once it has found that the object is unfound.
  static void give_up(PG& pg, const hobject_t& oid, eversion_t at) {
    pg.submit_lost(lost_entries(false, {{oid, at}}, pg.ps_.get_info().last_update, pg.get_osdmap_epoch(), utime_t(),
                                [](const hobject_t&) { return eversion_t(); }));
  }
  static bool stores_our_maps(Osd& o) { return o.builder_.checking(); }
  static void dump(Osd& o, HistoryDump how, std::function<void(int, const std::string&, ceph::bufferlist)> f) {
    o.dump_ops_of_all(how, "json", std::move(f));
  }
  static void look_at_history_options(Osd& o) { o.look_at_history_options(); }
  static void repop(Osd& o, ceph::ref_t<MOSDRepOp> m) { o.handle_repop(std::move(m)); }
  static ceph_tid_t last_repop(const PG& pg) { return pg.last_tid_; }
  static void message(Osd& o, std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
    o.handle_message(std::move(c), std::move(m));
  }
};

namespace {

constexpr int kOsds = 3;

class RemovalTest : public ::testing::Test {
 protected:
  // f with the Osd osd.0; the others are up in the map, and nobody is there.
  // before: with its store, before it starts. then, at_last: with the next starts of the OSD.
  void run(std::function<rt::Task<void>()> f, std::function<rt::Task<void>(store::Store&)> before = {},
           std::function<rt::Task<void>()> then = {}, std::function<rt::Task<void>()> at_last = {}) {
    g_ctx->_conf.set_val_or_die("osd_crush_chooseleaf_type", "0");
    g_ctx->_conf.set_val_or_die("osd_pool_default_size", "1");
    g_ctx->_conf.set_val_or_die("osd_pool_default_min_size", "1");
    uuid_d fsid;
    fsid.generate_random();
    map = std::make_shared<OSDMap>();
    map->build_simple_with_pool(g_ctx.get(), 1, fsid, kOsds, 0, 0);
    pg = spg_t(pg_t(0, map->get_pools().begin()->first));
    change({}, 0, [&](OSDMap::Incremental& i) {
      for (int o = 0; o < kOsds; ++o) {
        up(i, o);
        i.new_weight[o] = CEPH_OSD_IN;
        i.new_xinfo[o].features = CEPH_FEATURES_ALL;
      }
    });
    OsdConfig cfg;
    cfg.whoami = 0;
    cfg.public_addrs = address(0);
    cfg.store_path = file.path();
    cfg.store_opts = {.durability = store::Durability::kLab, .log_size = log_size};
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      if (old_store) EXPECT_EQ(system(("xz -dc " NVOSD_TEST_DATA "/store-v1.img.xz > " + cfg.store_path).c_str()), 0);
      else EXPECT_EQ(co_await store::Store::mkfs(cfg.store_path, store_size, cfg.store_opts), 0);
      if (before) {
        std::string e;
        auto s = co_await store::Store::open(cfg.store_path, cfg.store_opts, &e);
        co_await before(*s);
        co_await s->close();
      }
      co_await serve(cfg, f);
      if (then) co_await serve(cfg, then);
      if (at_last) co_await serve(cfg, at_last);
      done = true;
      r.stop();
    });
    r.run();
    EXPECT_TRUE(done);
  }
  rt::Task<void> serve(OsdConfig cfg, std::function<rt::Task<void>()> f) {
    if (configure) configure(cfg);
    auto shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 1);
    if (to_mon) shared->mon = std::make_unique<SentToMon>(cfg, r, to_mon);
    else shared->mon = std::make_unique<MonSession>(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {});
    auto o = std::make_unique<Osd>(*shared, 0, r);
    shared->shards[0] = o.get();
    osd = o.get();
    std::string err;
    const int m = co_await osd->mount(&err);
    EXPECT_EQ(m, 0) << err;
    if (m == 0) {
      osd->start();
      OsdTest::not_loaded(*osd).loaded(0);  // (most tests have no PGs to load)
      OsdTest::apply(*osd, map);
      co_await f();
      co_await osd->stop();
      co_await r.sleep_for(150ms);  // (what waits for room looks every 50 ms)
    }
    // Its timers are still there (a try to connect to a peer sleeps for up to 1 s, and then
    // looks at its OSD): as in nvosd-osd, it goes once the reactor has stopped.
    gone.emplace_back(std::move(shared), std::move(o));
  }
  static entity_addrvec_t address(int o) {  // nobody listens there
    entity_addr_t a;
    a.parse(("v2:127.0.0.1:" + std::to_string(1 + o) + "/1").c_str());
    return entity_addrvec_t(a);
  }
  static void up(OSDMap::Incremental& i, int o) {
    i.new_up_client[o] = i.new_up_cluster[o] = address(o);
    i.new_hb_back_up[o] = i.new_hb_front_up[o] = address(o);
  }
  // The next map: the PG on these OSDs, and what f changes besides.
  void change(std::vector<int> on, int primary, std::function<void(OSDMap::Incremental&)> f = {}) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*map);
    OSDMap::Incremental i(map->get_epoch() + 1);
    i.fsid = map->get_fsid();
    for (int o = 0; o < kOsds; ++o)
      if (map->is_up(o)) i.new_up_thru[o] = i.epoch;  // as if it had asked for it
    if (!on.empty()) {
      i.new_pg_upmap[pg.pgid] = mempool::osdmap::vector<int32_t>(on.begin(), on.end());
      i.new_primary_temp[pg.pgid] = primary;
    }
    if (f) f(i);
    ASSERT_EQ(next->apply_incremental(i), 0);
    map = next;
  }
  void change_and_apply(std::vector<int> on, int primary, std::function<void(OSDMap::Incremental&)> f = {}) {
    change(std::move(on), primary, std::move(f));
    OsdTest::apply(*osd, map);
  }
  epoch_t now() const { return map->get_epoch(); }
  pg_history_t history(epoch_t since) const {
    pg_history_t h(since, utime_t());
    h.same_interval_since = h.same_up_since = h.same_primary_since = since;
    return h;
  }
  PGPeeringEventRef creates() {
    return std::make_shared<PGPeeringEvent>(now(), now(), NullEvt(), true,
                                            new PGCreateInfo(pg, now(), history(now()), PastIntervals(), false));
  }
  void create() { OsdTest::event(*osd, pg, creates()); }
  // osd.from has a copy of the PG, and says so.
  PGPeeringEventRef notify(int from, bool creates = false) {
    pg_info_t info(pg);
    info.history = history(now());
    info.last_update = info.last_complete = eversion_t(1, 1);
    info.history.last_epoch_started = info.last_epoch_started = 1;
    pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(),
                  PG_FEATURE_CLASSIC_ALL);
    return std::make_shared<PGPeeringEvent>(
        now(), now(), MNotifyRec(pg, pg_shard_t(from), n, CEPH_FEATURES_ALL), true,
        creates ? new PGCreateInfo(pg, now(), history(now()), PastIntervals(), false) : nullptr);
  }
  // It was asked, and has none.
  PGPeeringEventRef has_none(int from) {
    pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), pg_info_t(pg), PastIntervals(),
                  PG_FEATURE_CLASSIC_ALL);
    return std::make_shared<PGPeeringEvent>(now(), now(), MNotifyRec(pg, pg_shard_t(from), n, CEPH_FEATURES_ALL), true, nullptr);
  }
  PGPeeringEventRef query(int from) {
    return std::make_shared<PGPeeringEvent>(
        now(), now(),
        MQuery(pg, pg_shard_t(from),
               pg_query_t(pg_query_t::INFO, shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, history(now()), now()),
               now()));
  }
  rt::Task<bool> until(std::function<bool()> f, rt::Clock::duration limit = 5s) {
    const auto end = rt::Clock::now() + limit;
    while (!f() && rt::Clock::now() < end) co_await r.yield_idle(0ms);
    co_return f();
  }
  std::string state() {
    PG* p = osd->find_pg(pg);
    return p ? pg_state_string(p->ps().get_state()) + " " + p->ps().get_current_state() : "none";
  }
  bool clean() { return osd->find_pg(pg) && osd->find_pg(pg)->ps().is_clean(); }
  size_t sent_to(int o) { return osd->peers().held(o); }
  // osd.0 had the PG, clean; it is on osd.1 now, and osd.0's copy goes. Returns
  // when the last transaction of that is on its way.
  rt::Task<void> removal_ends() {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg) || osd->find_pg(pg)->deleted(); }));
    EXPECT_NE(osd->find_pg(pg), nullptr) << "gone at once: this tests nothing";
  }
  rt::Task<void> erased() {
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg) || !osd->find_pg(pg)->deleted(); }));
    co_await r.sleep_for(20ms);
  }

  std::shared_ptr<net::Msgr2Conn> client() {
    int fd[2];
    EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
    ends.emplace_back(fd[1]);  // (it stays connected)
    entity_addr_t a;
    a.parse("v2:10.1.2.3:1234/5");
    auto conn = std::make_shared<net::Msgr2Conn>(OsdTest::server(*osd), fd[0], a);
    conn->fence = std::make_shared<ClientFence>(entity_addrvec_t(a), [] {});
    AuthCapsInfo any;
    ceph::encode(std::string("allow *"), any.caps);
    conn->osd_caps = parse_caps(any);
    return conn;
  }
  ceph::ref_t<MOSDOp> client_op(int tid = 1) {
    return ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, pg.pool(), ""), pg, now(),
                                      0, 0);
  }
  // With its part of what clients may use. (The test's own count.)
  ceph::ref_t<MOSDOp> counted_op(int tid) {
    auto m = client_op(tid);
    auto share = budget.try_take(4096);
    EXPECT_TRUE(share);
    net::hold_share(*m, std::move(share));
    return m;
  }

  struct Fd {
    explicit Fd(int f) : fd(f) {}
    Fd(Fd&& o) noexcept : fd(std::exchange(o.fd, -1)) {}
    ~Fd() { if (fd >= 0) ::close(fd); }
    int fd;
  };
  std::vector<Fd> ends;
  net::ClientBudget budget{1};
  uint64_t log_size = 4 << 20, store_size = 64 << 20;
  bool old_store = false;  // of a build that did not keep collections
  std::function<void(OsdConfig&)> configure;
  // What the OSD sends to the monitors, if set. (Else it goes nowhere.)
  struct SentToMon : MonSession {
    SentToMon(const OsdConfig& cfg, rt::Reactor& r, std::function<void(ceph::ref_t<Message>)> f)
        : MonSession(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {}), f(std::move(f)) {}
    void send(Message* m) override { f(ceph::ref_t<Message>(m, false)); }
    std::function<void(ceph::ref_t<Message>)> f;
  };
  std::function<void(ceph::ref_t<Message>)> to_mon;
  TempFile file;
  rt::Reactor r;
  std::vector<std::pair<std::unique_ptr<OsdShared>, std::unique_ptr<Osd>>> gone;
  std::vector<std::unique_ptr<Osd>> more_cores;  // of those
  std::shared_ptr<OSDMap> map;
  spg_t pg;
  Osd* osd = nullptr;
};

// ---- when messages leave

// A write's copies are on their sockets before the primary's own commit begins: the
// replicas work while it does. osd.1 is a server that takes all and answers nothing.
TEST_F(RemovalTest, TheReplicasHaveAWriteBeforeWeCommitIt) {
  net::TcpListener listener(r, "127.0.0.1", 0);
  entity_addr_t a;
  a.parse(("v2:127.0.0.1:" + std::to_string(listener.port()) + "/7").c_str());
  KeyRing keys;
  std::shared_ptr<net::Msgr2Conn> theirs;
  int repops = 0;
  net::Msgr2Server replica(g_ctx.get(), &keys, entity_name_t::OSD(1), entity_addrvec_t(a),
                           [&](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
                             if (m->get_type() != MSG_OSD_PING) theirs = c;
                             repops += m->get_type() == MSG_OSD_REPOP;
                           });
  rt::spawn(replica.serve(listener));
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) {
      i.new_up_client[1] = i.new_up_cluster[1] = i.new_hb_back_up[1] = i.new_hb_front_up[1] = entity_addrvec_t(a);
    });
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    OsdTest::server(*osd).set_authorizer_fn([](int) -> AuthAuthorizer* {  // (there is no monitor to give one)
      auto auth = new AuthNoneAuthorizer;
      EntityName n;
      n.from_str("osd.0");
      auth->build_authorizer(n, 0);
      return auth;
    });
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) {
      pg_pool_t p = *map->get_pg_pool(pg.pool());
      p.size = 2;
      p.last_change = i.epoch;
      i.new_pools[pg.pool()] = p;
    });
    // osd.1 has nothing, then has made its copy.
    pg_info_t info(pg);
    info.history = history(now());
    pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL)));
    EXPECT_TRUE(co_await until([&] { return state().find("Started/Primary/Active") != std::string::npos; })) << state();
    co_await r.sleep_for(50ms);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MInfoRec(pg_shard_t(1), info, now())));
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(pg)->ps().is_active() && theirs; })) << state();
    if (!theirs || !osd->find_pg(pg)->ps().is_active()) co_return;
    co_await r.sleep_for(200ms);  // all that was on the way is read
    const int fd = net::Msgr2ConnTest::fd(*theirs);
    auto waiting = [fd](int ms) {
      pollfd p{fd, POLLIN, 0};
      return ::poll(&p, 1, ms) == 1;
    };
    EXPECT_FALSE(waiting(0));

    const hobject_t o(object_t("o"), "", CEPH_NOSNAP, 0, pg.pool(), "");
    bool began = false, there = false;
    ObjectStore::Transaction t;
    ceph::bufferlist data;
    data.append(std::string(4096, 'x'));
    t.write(coll_t(pg), ghobject_t(o), 0, data.length(), data);
    // In the store's commit, before anything that waits.
    t.register_on_applied_sync(new LambdaContext([&](int) {
      began = true;
      there = waiting(1000);
    }));
    PG::WriteInfo w;
    w.exists = true;
    w.new_size = w.bytes_written = data.length();
    store::Need need;
    need.blocks = 1;
    need.keys = 1;
    bool ended = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      eversion_t v;
      version_t uv = 0;
      co_await osd->find_pg(pg)->submit_write(o, osd_reqid_t(), utime_t(), std::move(t), w, &v, &uv, need);
      ended = true;
    });
    EXPECT_TRUE(co_await until([&] { return began && repops == 1; }));
    EXPECT_TRUE(there) << "the store committed the write before osd.1's copy was sent";
    EXPECT_FALSE(ended);  // osd.1 has not answered
    change_and_apply({0}, 0);
    EXPECT_TRUE(co_await until([&] { return ended; }));
    theirs.reset();
  });
}

// ---- which snapshots are gone (purged_snaps.h, #162)

// The first question is lost, the second is answered; then the monitors say nothing.
TEST_F(RemovalTest, TheMonitorsAreAskedForPurgedSnapshots) {
  PurgedSnaps::again = 100ms, PurgedSnaps::wait = 1s;
  int asked = 0;
  to_mon = [&](ceph::ref_t<Message> m) {
    if (m->get_type() != MSG_MON_GET_PURGED_SNAPS || ++asked != 2) return;
    auto q = ceph::ref_cast<MMonGetPurgedSnaps>(m);
    EXPECT_EQ(q->last, now());
    EXPECT_EQ(q->version, now());
    auto a = ceph::make_message<MMonGetPurgedSnapsReply>(q->start, q->last);
    a->purged_snaps[q->last][pg.pool()].insert(3);
    r.post([this, a] { OsdTest::from_mon(*osd, a); });
  };
  run([&]() -> rt::Task<void> {
    auto s = co_await osd->purged_snaps(pg.pool());
    EXPECT_TRUE(s && s->contains(3) && s->size() == 1);
    EXPECT_EQ(asked, 2);
    EXPECT_EQ(co_await osd->purged_snaps(pg.pool()), nullptr);
    EXPECT_GT(asked, 3);
    const int n = asked;
    co_await r.sleep_for(1200ms);
    EXPECT_EQ(asked, n);  // nobody waits any more
  });
  PurgedSnaps::again = PurgedSnaps::kAgain, PurgedSnaps::wait = PurgedSnaps::kWait;
}

// ---- a write that is sent again after an interval change (resent.h, #131)

class ResentTest : public RemovalTest {
 protected:
  static constexpr int kLog = 10;  // entries that the PG's log keeps
  ResentTest() {
    for (auto o : {"osd_min_pg_log_entries", "osd_max_pg_log_entries"}) set(o, std::to_string(kLog));
    // (Its dups reach back 3000 versions, less than a log of the usual length: no help.)
    set("osd_pg_log_dups_tracked", std::to_string(kLog));
    set("osd_pg_log_trim_min", "1");
  }
  using PgResent = Resent<net::Msgr2Conn, hobject_t>;
  ~ResentTest() override {
    PgResent::arrives = PgResent::kArrives;
    PgResent::idle = PgResent::kIdle;
    PgResent::soon = PgResent::kSoon;
    for (auto& [o, v] : were) g_ctx->_conf.set_val_or_die(o, v);
  }
  void set(const std::string& o, const std::string& v) {
    std::string was;
    g_ctx->_conf.get_val(o, &was);
    were.emplace(o, was);
    g_ctx->_conf.set_val_or_die(o, v);
  }
  // An append of one byte, as a client sends it with the map of epoch e, or of now.
  ceph::ref_t<MOSDOp> append(int tid, const char* name = "o", int who = 7, epoch_t e = 0,
                             int flags = CEPH_OSD_FLAG_WRITE, int attempt = 0) {
    auto m = ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t(name), "", CEPH_NOSNAP, 0, pg.pool(), ""), pg,
                                        e ? e : now(), flags | CEPH_OSD_FLAG_ONDISK, 0);
    m->set_retry_attempt(attempt);
    m->add_simple_op(CEPH_OSD_OP_APPEND, 0, 1);
    m->ops.back().indata.append('x');
    m->encode_payload(CEPH_FEATURES_ALL);
    auto got = ceph::make_message<MOSDOp>();  // as it comes
    got->set_header(m->get_header());
    got->set_payload(m->get_payload());
    got->set_data(m->get_data());
    got->decode_payload();
    got->set_src(entity_name_t::CLIENT(who));
    return got;
  }
  hobject_t object(const char* name = "o") {
    return hobject_t(object_t(name), "", CEPH_NOSNAP, 0, pg.pool(), "");
  }
  uint64_t size(const char* name = "o") {
    const auto on = osd->store().lookup(hobject_t(object_t(name), "", CEPH_NOSNAP, 0, pg.pool(), ""));
    return on ? on->size : 0;
  }
  // A write of this client has its entry, and is not committed.
  rt::Task<bool> logged(int who, int tid) {
    const uint64_t n = osd->stats().ops;
    const bool there = co_await until([&] {
      const auto& log = osd->find_pg(pg)->ps().get_pg_log().get_log().log;
      return !log.empty() && log.back().reqid == osd_reqid_t(entity_name_t::CLIENT(who), 0, tid);
    });
    co_return there && osd->stats().ops == n;
  }
  // Its client's later write, to another object, passes it; others write more than the log
  // holds; and then it comes again, as its client may go on.
  rt::Task<void> others_write_and_it_comes(std::shared_ptr<net::Msgr2Conn> c, std::shared_ptr<net::Msgr2Conn> d,
                                           int tid = 100) {
    co_await appends(c, 101, 101, "p");
    co_await appends(d, 1, 3 * kLog, "o", 8);
    OsdTest::forget(*osd, c.get());
    co_await appends(c, tid, tid);
    EXPECT_EQ(size(), 3u * kLog + 1);
  }
  size_t entries_on_disk() {
    auto on = osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()));
    size_t n = 0;
    if (on)
      for (auto& [k, v] : osd->store().omap_all(*on)) n += k[0] >= '0' && k[0] <= '9';
    return n;
  }
  size_t log_length() { return osd->find_pg(pg)->ps().get_pg_log().get_log().log.size(); }
  rt::Task<void> wait_active() {
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(pg) && osd->find_pg(pg)->ps().is_active(); })) << state();
    co_await r.sleep_for(20ms);
  }
  rt::Task<void> begin() {
    change_and_apply({0}, 0);
    create();
    co_await wait_active();
  }
  void resize(OSDMap::Incremental& i) {
    pg_pool_t p = *map->get_pg_pool(pg.pool());
    p.size = 3 - p.size;  // 1 or 2
    p.last_change = i.epoch;
    i.new_pools[pg.pool()] = p;
  }
  // The same OSD stays the primary.
  rt::Task<void> new_interval() {
    const epoch_t was = osd->find_pg(pg)->ps().get_info().history.same_interval_since;
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    co_await wait_active();
    EXPECT_GT(osd->find_pg(pg)->ps().get_info().history.same_interval_since, was);
  }
  // Appends of one client, one after the other.
  rt::Task<void> appends(std::shared_ptr<net::Msgr2Conn> c, int first, int last, const char* name = "o",
                         int who = 7, epoch_t e = 0) {
    for (int tid = first; tid <= last; ++tid) {
      const uint64_t n = osd->stats().ops;
      OsdTest::op(*osd, c, append(tid, name, who, e));
      const bool done = co_await until([&] { return osd->stats().ops > n; });
      EXPECT_TRUE(done) << tid;
      if (!done) co_return;
    }
  }
  // osd.1 says how much room it has.
  void replica_says(uint64_t room, bool behind_log = false, uint8_t fill = 0) {
    replica_answers(room_to_result(room), (behind_log ? net::kRepBehindLog : 0) | fill);
  }
  void replica_answers(int32_t result, uint8_t flags) {
    auto m = ceph::make_message<MOSDRepOpReply>();
    m->from = pg_shard_t(1);
    m->pgid = pg;
    m->map_epoch = now();
    m->result = result;
    m->ack_type = CEPH_OSD_FLAG_ONDISK | flags;
    m->encode_payload(CEPH_FEATURES_ALL);
    m->decode_payload();
    osd->find_pg(pg)->handle_repop_reply(m);
  }
  std::map<std::string, std::string> were;
};

// A write is applied, and its client does not hear of it. After the change it sends
// all again, in order: first more older ones than the log holds, then that one.
TEST_F(ResentTest, AfterMoreWritesThanTheLogHolds) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client();
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 1u);
    co_await new_interval();
    co_await appends(c, 1, 3 * kLog);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}

// Two changes: the second when half of them are done.
TEST_F(ResentTest, OverTwoChanges) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(c, 1, 2 * kLog);
    co_await new_interval();
    co_await appends(c, 1, 4 * kLog);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 4u * kLog + 1);
  });
}
// The OSD starts again in between, when half of them are done: what it holds is on its disk.
TEST_F(ResentTest, OverARestart) {
  run(
      [&]() -> rt::Task<void> {
        co_await begin();
        auto c = client();
        co_await appends(c, 100, 100);
        co_await new_interval();
        co_await appends(c, 1, 2 * kLog);
      },
      {},
      [&]() -> rt::Task<void> {
        OsdTest::load_pgs(*osd);
        change_and_apply({0}, 0);
        co_await wait_active();
        auto c = client();
        co_await appends(c, 1, 4 * kLog);
        co_await appends(c, 100, 100);
        EXPECT_EQ(size(), 4u * kLog + 1);
      });
}
// The writes before it are another client's. And once ours has sent a newer one than all
// that it had in the log, the log gets its usual length.
TEST_F(ResentTest, OtherClientsWrites) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    EXPECT_GE(log_length(), 3u * kLog);
    co_await appends(c, 99, 99);  // older: not all yet
    co_await appends(d, 100, 100, "o", 8);
    EXPECT_GE(log_length(), 3u * kLog);
    co_await appends(c, 101, 101);
    co_await r.sleep_for(2100ms);  // (the answer to 99 has arrived)
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 101, 101, "o", 8);
    EXPECT_LE(log_length(), kLog + 1u);
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    EXPECT_EQ(size(), 3u * kLog + 5);
  });
}
// The options: no more entries than that, and none; no time.
TEST_F(ResentTest, Limits) {
  for (auto [entries, wait] : {std::pair<uint64_t, rt::Clock::duration>{5, 2min}, {0, 2min}, {300000, 0s}}) {
    configure = [&](OsdConfig& cfg) { cfg.resent_entries = entries, cfg.resent_wait = wait; };
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client(), d = client();
      co_await appends(c, 100, 100);
      co_await new_interval();
      for (int i = 1; i <= 3 * kLog; ++i) {
        co_await appends(d, i, i, "o", 8);
        EXPECT_LE(log_length(), kLog + entries + 1);
        EXPECT_LE(OsdTest::held_entries(*osd), wait > 0s ? entries : 0);
      }
      // (The only entry of the one that is waited for went with the first that was too many.)
      EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
      EXPECT_LE(log_length(), kLog + 1u);
    });
  }
}
// The primary stays. A copy of a newer write, sent before the change, runs after it: its
// client has not sent all again by that.
TEST_F(ResentTest, ACopyFromBeforeTheChange) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    const epoch_t before = now();
    co_await new_interval();
    co_await appends(c, 101, 101, "o", 7, before);
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 101);
    EXPECT_EQ(size(), 3u * kLog + 2);
  });
}
// The same for a client that had nothing in the log before.
TEST_F(ResentTest, ACopyFromBeforeOfANewClient) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    const epoch_t before = now();
    co_await new_interval();
    co_await appends(c, 100, 100, "o", 7, before);
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// A write waits for a map when its client is told to wait with the object: it is dropped, and
// a later one, to another object, passes it.
TEST_F(ResentTest, DroppedWhileItWaitsForAMap) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    OsdTest::op(*osd, c, append(100, "o", 7, now() + 1));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 1u);
    const hobject_t o(object_t("o"), "", CEPH_NOSNAP, 0, pg.pool(), "");
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, o));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 0u);
    change_and_apply({}, 0);  // the same interval
    co_await appends(c, 101, 101, "p");
    co_await appends(d, 1, 3 * kLog, "o", 8);
    OsdTest::forget(*osd, c.get());
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// The same with a class call: librados sends all of them as reads (rados_exec()).
TEST_F(ResentTest, DroppedWithoutTheFlagForWrites) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(100, "o", 7, 0, CEPH_OSD_FLAG_READ));
    co_await appends(c, 101, 101, "p");
    co_await appends(d, 1, 3 * kLog, "o", 8);
    OsdTest::forget(*osd, c.get());
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// The write waits for its object when the connection is cut. It comes again over the next one and
// is dropped: it is in no log yet. Then the first copy runs.
TEST_F(ResentTest, DroppedWhileTheFirstCopyWaits) {
  for (int flag : {CEPH_OSD_FLAG_WRITE, CEPH_OSD_FLAG_READ})  // (class calls are sent as reads)
  run([&]() -> rt::Task<void> {
    co_await begin();
    co_await new_interval();
    auto c = client(), d = client();
    OsdTest::take_object(*osd, object());
    OsdTest::op(*osd, c, append(100));
    co_await r.sleep_for(5ms);
    EXPECT_EQ(size(), 0u);
    c->close();
    c = client();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(100, "o", 7, 0, flag, 1));
    OsdTest::free_object(*osd, object());
    EXPECT_TRUE(co_await until([&] { return size() == 1; }));
    co_await appends(c, 101, 101, "p");
    co_await appends(d, 1, 3 * kLog, "o", 8);
    OsdTest::forget(*osd, c.get());
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// The write itself makes us tell its client to wait: for a map, or for the PG.
TEST_F(ResentTest, DroppedAndToldToWaitByIt) {
  for (bool for_map : {true, false}) {
    configure = [](OsdConfig& cfg) { cfg.resent_wait = 300ms; };
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client(), d = client();
      net::Msgr2ConnTest::can_wait(*c);
      co_await appends(c, 100, 100);
      co_await new_interval();
      if (!for_map) change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
      auto& budget = OsdTest::budget(*osd);
      budget.set_caps(3, 1 << 20);
      std::vector<net::ClientBudget::Share> used;
      for (int i = 0; i < 2; ++i) used.push_back(budget.try_take(1));
      OsdTest::op(*osd, c, append(100, "o", 7, now() + for_map));
      EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u);
      used.clear();
      budget.set_caps(1000, 1 << 28);
      if (!for_map) co_await wait_active();
      // Longer than a client is waited for that may send it.
      for (int i = 0; i < 10; ++i) {
        co_await r.sleep_for(50ms);
        osd->find_pg(pg)->check_resent();
      }
      co_await appends(d, 1, 3 * kLog, "o", 8);
      OsdTest::forget(*osd, c.get());
      co_await appends(c, 100, 100);
      EXPECT_EQ(size(), 3u * kLog + 1) << for_map;
    });
    if (HasFailure()) break;
  }
}
// At the limit only the oldest entries go. One client has come, and is owed an answer; the
// entry of the other, which has not, is one of the newest.
TEST_F(ResentTest, TheLimitTakesTheOldest) {
  configure = [&](OsdConfig& cfg) { cfg.resent_entries = 5; };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client(), b = client();
    co_await appends(c, 100, 100);
    co_await appends(d, 1, kLog - 2, "o", 8);
    co_await appends(b, 50, 50, "o", 9);
    co_await new_interval();
    co_await appends(c, 100, 100);
    co_await appends(d, 100, 100 + kLog, "o", 8);  // over the limit, but not for the entry of b
    EXPECT_EQ(OsdTest::held_entries(*osd), 5u);
    const uint64_t n = size();
    co_await appends(b, 50, 50, "o", 9);
    EXPECT_EQ(size(), n);
  });
}
// When no write comes any more the log gets its usual length all the same, and only then
// others may hold as many. (check_resent() is report_loop()'s.)
TEST_F(ResentTest, TrimmedWithoutAWrite) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);  // found, and that was all
    const uint64_t n = log_length();
    EXPECT_GE(n, 3u * kLog);
    osd->find_pg(pg)->count_held_now();
    EXPECT_EQ(OsdTest::held_entries(*osd), n - kLog);
    co_await r.sleep_for(2100ms);  // (its answer has arrived)
    osd->find_pg(pg)->check_resent();
    co_await r.sleep_for(20ms);
    EXPECT_EQ(log_length(), size_t(kLog));
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    co_await appends(d, 200, 200, "o", 8);  // and it goes on
    EXPECT_EQ(size(), 3u * kLog + 2);
  });
}
// The count is given back when another OSD is the primary.
TEST_F(ResentTest, NotThePrimaryAnyMore) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    EXPECT_GT(OsdTest::held_entries(*osd), 0u);
    change_and_apply({1, 0}, 1);
    co_await r.sleep_for(20ms);
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
  });
}
// The OSD gets more PGs, so each log is to be shorter: what is too long by that is not held
// for anybody, and does not take what may be held.
TEST_F(ResentTest, TheUsualLengthFalls) {
  configure = [&](OsdConfig& cfg) { cfg.resent_entries = 2 * kLog; };
  run([&]() -> rt::Task<void> {
    for (auto o : {"osd_min_pg_log_entries", "osd_max_pg_log_entries"}) set(o, std::to_string(2 * kLog));
    co_await begin();
    auto c = client(), d = client();
    co_await appends(d, 1, 2 * kLog - 2, "o", 8);
    co_await appends(c, 100, 100);
    for (auto o : {"osd_min_pg_log_entries", "osd_max_pg_log_entries"}) set(o, std::to_string(kLog));
    co_await new_interval();
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    co_await appends(d, 100, 100 + 2 * kLog, "o", 8);
    const uint64_t n = size();
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), n);
  });
}
// At the limit those go that are held only as their second answer can be lost.
TEST_F(ResentTest, TheLimitAfterAllCame) {
  configure = [&](OsdConfig& cfg) { cfg.resent_entries = 5; };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(c, 100, 100);
    co_await appends(d, 1, 2 * kLog, "o", 8);
    EXPECT_LE(log_length(), kLog + 5u + 1);
    EXPECT_LE(OsdTest::held_entries(*osd), 5u);
    EXPECT_EQ(size(), 2u * kLog + 1);
    co_await r.sleep_for(2100ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    EXPECT_EQ(log_length(), size_t(kLog));
  });
}
// It waits for a client of which nothing comes as long as it is told to.
TEST_F(ResentTest, AClientThatDoesNotCome) {
  configure = [&](OsdConfig& cfg) { cfg.resent_wait = 1s; };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    EXPECT_GE(log_length(), 3u * kLog);
    osd->find_pg(pg)->check_resent();
    EXPECT_GE(OsdTest::held_entries(*osd), 2u * kLog);
    co_await r.sleep_for(1100ms);
    osd->find_pg(pg)->check_resent();  // (report_loop() does that, once the OSD is up)
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    co_await appends(d, 100, 100, "o", 8);
    EXPECT_LE(log_length(), kLog + 1u);
  });
}
// A log is no longer than usual where room is short: here, or on a replica.
TEST_F(ResentTest, NoRoomHere) {
  store_size = 24 << 20;
  run([&]() -> rt::Task<void> {
    co_await begin();
    EXPECT_FALSE(osd->logs_may_grow());
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    EXPECT_LE(log_length(), kLog + 1u);
  });
}
TEST_F(ResentTest, NoRoomOnAReplica) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    replica_says(1 << 30);
    co_await appends(d, 1, 2 * kLog, "o", 8);
    EXPECT_GE(log_length(), 2u * kLog);
    replica_says(1 << 20);
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 100, 101, "o", 8);
    EXPECT_LE(log_length(), kLog + 1u);
  });
}
// A shortage that ends before the writes come: nothing is given up by it.
TEST_F(ResentTest, NoRoomForAMoment) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    replica_says(1 << 20);
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 1, 2, "o", 8);
    replica_says(1 << 30);
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 3, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// A replica has none only because it writes a PG log, as all do after a change.
TEST_F(ResentTest, AReplicaWritesAPgLog) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    replica_says(0, true);
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}

// The client has the map of the change before the OSD, and sends its write again: it ignores the
// answer that is on its way. The copy waits here for that map while others write.
TEST_F(ResentTest, ACopyWaitsForTheMapOfTheChange) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    const epoch_t before = now();
    change({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    OsdTest::op(*osd, c, append(100, "o", 7, now(), CEPH_OSD_FLAG_WRITE, 1));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 1u);
    co_await appends(d, 1, 3 * kLog, "o", 8, before);
    OsdTest::apply(*osd, map);
    co_await wait_active();
    EXPECT_TRUE(co_await until([&] { return osd->stats().dup_ops > 0; }));
    EXPECT_EQ(size(), 3u * kLog + 1);
    // Once it is answered, and the other has written with the new map, nothing is held.
    co_await appends(d, 3 * kLog + 1, 3 * kLog + 1, "p", 8);
    co_await r.sleep_for(2100ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}
// It is two changes ahead, and has sent the write again for each. The answer to the first of these
// copies, which it ignores, does not end the wait for the second.
TEST_F(ResentTest, CopiesWaitForTheMapsOfTwoChanges) {
  PgResent::arrives = 0s;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    change({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    const auto first = map;
    OsdTest::op(*osd, c, append(100, "o", 7, now(), CEPH_OSD_FLAG_WRITE, 1));
    change({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    OsdTest::op(*osd, c, append(100, "o", 7, now(), CEPH_OSD_FLAG_WRITE, 2));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 2u);
    OsdTest::apply(*osd, first);
    co_await wait_active();
    EXPECT_TRUE(co_await until([&] { return osd->stats().dup_ops == 1; }));
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 1u);
    co_await appends(d, 1, 3 * kLog, "o", 8, first->get_epoch());
    OsdTest::apply(*osd, map);
    co_await wait_active();
    EXPECT_TRUE(co_await until([&] { return osd->stats().dup_ops == 2; }));
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// The first copy came while the PG peered: it waits for that, and has no entry when the log is held anew.
TEST_F(ResentTest, TheFirstCopyWaitsForThePG) {
  PgResent::arrives = 0s;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    const epoch_t first = now();
    OsdTest::op(*osd, c, append(100));
    change({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    OsdTest::op(*osd, c, append(100, "o", 7, now(), CEPH_OSD_FLAG_WRITE, 1));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 1u);
    EXPECT_EQ(size(), 0u);
    co_await wait_active();
    EXPECT_TRUE(co_await until([&] { return size() == 1; }));
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 1, 3 * kLog, "o", 8, first);
    OsdTest::apply(*osd, map);
    co_await wait_active();
    EXPECT_TRUE(co_await until([&] { return osd->stats().dup_ops == 1; }));
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// But one that was dropped, and of which there is no copy here, gets no entry: nothing is held for it.
TEST_F(ResentTest, DroppedAndNeverHere) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(99));
    co_await appends(d, 1, 3 * kLog, "p", 8);
    co_await appends(c, 100, 100, "q");  // (found)
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 1u);
    PgResent::idle = 0s;
    co_await new_interval();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}
// No change at all: the client is told to wait while its write runs, and may go on before the
// answer comes. So it sends it again, and ignores that answer. If the answer comes first it counts.
TEST_F(ResentTest, LetGoOnBeforeTheAnswer) {
  for (int i = 0; i < 4; ++i) {
    const bool answer_first = i & 1, fanout = i & 2;  // (fanout: the replicas answer, net/fanout.h)
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client(), d = client();
      OsdTest::op(*osd, c, append(100, "o", 7, 0, int(CEPH_OSD_FLAG_WRITE | (fanout ? net::kOpFanout : 0))));
      EXPECT_TRUE(co_await logged(7, 100));
      EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
      const uint64_t n = osd->stats().ops;
      if (!answer_first) OsdTest::forget(*osd, c.get());
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops > n; }));
      EXPECT_EQ(osd->stats().fanout_replies, fanout ? 1u : 0u);
      if (answer_first) OsdTest::forget(*osd, c.get());
      EXPECT_EQ(OsdTest::held_for(*osd, pg), answer_first ? 0u : 1u);
      co_await appends(d, 1, 3 * kLog, "o", 8);
      if (answer_first) co_return;
      OsdTest::op(*osd, c, append(100, "o", 7, 0, CEPH_OSD_FLAG_WRITE, 1));
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops > n + 1 + 3 * kLog; }));
      EXPECT_EQ(size(), 3u * kLog + 1);
      co_await r.sleep_for(2100ms);
      osd->find_pg(pg)->check_resent();
      EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
    });
    if (HasFailure()) {
      ADD_FAILURE() << "answer first: " << answer_first << ", fan-out: " << fanout;
      break;
    }
  }
}
// The same, and the later copies are here before the first is answered: they have found it, and
// nothing is held for the client.
TEST_F(ResentTest, LaterCopiesAreHereBeforeTheAnswer) {
  for (int copies = 1; copies <= 3 && !HasFailure(); ++copies) {
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client();
      OsdTest::op(*osd, c, append(100));
      EXPECT_TRUE(co_await logged(7, 100));
      const uint64_t n = osd->stats().ops;
      EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
      OsdTest::forget(*osd, c.get());
      for (int i = 1; i <= copies; ++i) OsdTest::op(*osd, c, append(100, "o", 7, 0, CEPH_OSD_FLAG_WRITE, i));
      EXPECT_EQ(osd->stats().ops, n);
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops == n + 1 + copies; }));
      EXPECT_EQ(size(), 1u);
      co_await r.sleep_for(2100ms);
      osd->find_pg(pg)->check_resent();
      EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u) << copies;
    });
  }
}
// Or the later copy is here, but waits for a map: it has not found the entry yet.
TEST_F(ResentTest, TheLaterCopyWaitsForAMap) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    const epoch_t before = now();
    OsdTest::op(*osd, c, append(100));
    EXPECT_TRUE(co_await logged(7, 100));
    const uint64_t n = osd->stats().ops;
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::forget(*osd, c.get());
    change({}, 0);  // the same interval
    OsdTest::op(*osd, c, append(100, "o", 7, now(), CEPH_OSD_FLAG_WRITE, 1));
    EXPECT_EQ(OsdTest::wait_for_map(*osd), 1u);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == n + 1; }));
    co_await r.sleep_for(2100ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 1u);
    co_await appends(d, 1, 3 * kLog, "p", 8, before);
    OsdTest::apply(*osd, map);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == n + 2 + 3 * kLog; }));
    EXPECT_EQ(size(), 1u);
    co_await r.sleep_for(2100ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}
// One test for each place in the OSD that tells the rule of something: without it the rule does
// not hold, and resent.h's own tests do not see that.

// It waits here for the PG, which peers, when its client is told to wait.
TEST_F(ResentTest, DroppedWhileItWaitsForThePg) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    OsdTest::op(*osd, c, append(100));
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 1u);
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
    co_await wait_active();
    co_await others_write_and_it_comes(c, d);
  });
}
// Ops that wait for a PG of ours, which peers, when it goes to another OSD, or its pool is deleted: nobody
// answers them here, and a client that waits for its only op sends nothing more. So it is sent the map.
class MovedPgTest : public ResentTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(PoolDeleted, MovedPgTest, ::testing::Bool());
TEST_P(MovedPgTest, ClientsOfHeldOpsGetTheMap) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client(), gone = client(), idle = client();
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    for (int i = 1; i <= 3; ++i) OsdTest::op(*osd, c, append(i));
    OsdTest::op(*osd, d, append(1, "p", 8));
    OsdTest::op(*osd, gone, append(1, "q", 9));
    gone->close();
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 5u);
    for (auto& x : {c, d, idle}) EXPECT_EQ(x->map_sent, 0u);
    if (GetParam()) change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
    else change_and_apply({1}, 1);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
    for (auto& x : {c, d}) EXPECT_EQ(x->map_sent, now());
    EXPECT_EQ(idle->map_sent, 0u);  // (it asked for nothing)
  });
}
// The PG is made from a map before the newest, and has a new interval on the way there. We are its
// primary all the time, so the clients do not send their ops again: they run.
TEST_F(ResentTest, HeldOpsOfAPgMadeFromAnOlderMap) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    auto c = client(), d = client();
    const auto makes_it = creates();
    OsdTest::op(*osd, c, append(1));
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    OsdTest::op(*osd, c, append(2));
    OsdTest::op(*osd, d, append(1, "p", 8));
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
    EXPECT_EQ(osd->find_pg(pg), nullptr);
    OsdTest::event(*osd, pg, makes_it);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 3; }))
        << state() << ", " << osd->stats().ops << " ran, held " << OsdTest::ops_held(*osd, pg);
    EXPECT_EQ(size(), 2u);
    EXPECT_EQ(size("p"), 1u);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
  });
}
// It was another OSD's on the way there: the op from before that does not run, and its client sends
// it again, with the map that it gets. One from after it runs.
TEST_F(ResentTest, HeldOpsOfAPgThatWentAndCameBackBeforeItWasMade) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    auto c = client(), d = client();
    const auto makes_it = creates();
    OsdTest::op(*osd, c, append(1));
    std::vector<OSDMapRef> both;
    change({1}, 1);
    both.push_back(map);
    change({0}, 0);
    both.push_back(map);
    OsdTest::apply(*osd, both);
    OsdTest::op(*osd, d, append(1, "p", 8));
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 2u);
    OsdTest::event(*osd, pg, makes_it);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 2u);
    OsdTest::event(*osd, pg, has_none(1));  // (it can have writes from the time when it was its)
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 1; })) << state();
    co_await r.sleep_for(5ms);
    EXPECT_EQ(osd->stats().ops, 1u);
    EXPECT_EQ(size(), 0u);
    EXPECT_EQ(size("p"), 1u);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
    EXPECT_EQ(c->map_sent, now());
  });
}
// An op waits for its object, behind one that hangs, while the PG moves and our copy is removed.
TEST_F(ResentTest, TheClientOfAnOpWhosePgIsGoneAsItWakesGetsTheMap) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client();
    OsdTest::take_object(*osd, object());
    OsdTest::op(*osd, c, append(1));
    co_await r.sleep_for(5ms);
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); }));
    EXPECT_EQ(c->map_sent, 0u);
    OsdTest::free_object(*osd, object());
    EXPECT_TRUE(co_await until([&] { return OsdTest::is_free(*osd, object()); }));
    EXPECT_EQ(c->map_sent, now());
    EXPECT_EQ(osd->stats().ops, 0u);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
  });
}
// Its client was told before: it had sent it already.
TEST_F(ResentTest, DroppedAsItsClientIsToWait) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(100));
    co_await others_write_and_it_comes(c, d);
  });
}
// The store is past the failsafe ratio when it comes again.
TEST_F(ResentTest, DroppedByAFullStore) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    set("osd_failsafe_full_ratio", "0.0001");
    const auto drops = osd->stats().failsafe_drops;
    OsdTest::op(*osd, c, append(100));
    co_await r.sleep_for(5ms);
    EXPECT_EQ(osd->stats().failsafe_drops, drops + 1);
    set("osd_failsafe_full_ratio", "0.97");
    co_await others_write_and_it_comes(c, d);
  });
}
// It runs when its client is told to wait with the object, and then comes a change: the client
// sends all others again, and this one once it may go on.
TEST_F(ResentTest, ToldToWaitWhileItRuns) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100, "p");
    co_await new_interval();
    OsdTest::op(*osd, c, append(99));
    EXPECT_TRUE(co_await logged(7, 99));
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    co_await wait_active();
    EXPECT_EQ(size(), 1u);
    co_await others_write_and_it_comes(c, d, 99);
  });
}
// Longer than a client is waited for that may send its writes.
TEST_F(ResentTest, KeptForLong) {
  configure = [](OsdConfig& cfg) { cfg.resent_wait = 200ms; };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(100));
    for (int i = 0; i < 10; ++i) {
      co_await r.sleep_for(40ms);
      osd->find_pg(pg)->check_resent();
    }
    co_await others_write_and_it_comes(c, d);
  });
}
// No longer once it is blocklisted: then it may write no more.
TEST_F(ResentTest, ABlocklistedClient) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::op(*osd, c, append(100));
    co_await appends(d, 1, 3 * kLog, "o", 8);
    osd->find_pg(pg)->check_resent();
    EXPECT_GE(OsdTest::held_entries(*osd), 2u * kLog);
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) {
      entity_addr_t a;
      a.parse("v2:10.1.2.3:1234/5");
      a.set_type(entity_addr_t::TYPE_LEGACY);  // (the test's map is of an old release)
      i.new_blocklist[a] = ceph_clock_now() + utime_t(3600, 0);
    });
    EXPECT_TRUE(osd->refuses(*c));
    osd->find_pg(pg)->check_resent();
    co_await r.sleep_for(20ms);
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
    EXPECT_EQ(log_length(), size_t(kLog));
  });
}
// The pool is full: the client holds back its writes, but a later one that may run all the same
// passes them.
TEST_F(ResentTest, PausedByAFullPool) {
  auto full = [&](bool on) {
    return [this, on](OSDMap::Incremental& i) {
      pg_pool_t p = i.new_pools.count(pg.pool()) ? i.new_pools[pg.pool()] : *map->get_pg_pool(pg.pool());
      on ? p.set_flag(pg_pool_t::FLAG_FULL) : p.unset_flag(pg_pool_t::FLAG_FULL);
      p.last_change = i.epoch;
      i.new_pools[pg.pool()] = p;
    };
  };
  configure = [](OsdConfig& cfg) { cfg.resent_wait = 200ms; };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i), full(true)(i); });
    co_await wait_active();
    OsdTest::op(*osd, c, append(101, "p", 7, 0, CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_FULL_TRY));
    EXPECT_TRUE(co_await until([&] { return size("p") == 1; }));
    for (int i = 0; i < 10; ++i) {
      co_await r.sleep_for(40ms);
      osd->find_pg(pg)->check_resent();
    }
    change_and_apply({}, 0, full(false));
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// A client whose last answer arrived long ago is not waited for. But one of its writes was
// under way at the change, and before it comes back those of others run that waited longer.
TEST_F(ResentTest, OneUnderWayOfAnIdleClient) {
  PgResent::idle = 0s;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 99, 99, "p");
    auto theirs = [](int i) { return "o" + std::to_string(i); };
    for (int i = 1; i <= 3 * kLog; ++i) {
      OsdTest::take_object(*osd, object(theirs(i).c_str()));
      OsdTest::op(*osd, d, append(i, theirs(i).c_str(), 8));
    }
    co_await r.sleep_for(5ms);
    OsdTest::op(*osd, c, append(100, "p"));
    EXPECT_TRUE(co_await logged(7, 100));
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
    for (int i = 1; i <= 3 * kLog; ++i) OsdTest::free_object(*osd, object(theirs(i).c_str()));
    co_await wait_active();
    for (int i = 1; i <= 3 * kLog; ++i) EXPECT_TRUE(co_await until([&] { return size(theirs(i).c_str()) == 1; })) << i;
    co_await appends(c, 100, 100, "p");
    EXPECT_EQ(size("p"), 2u);
  });
}
// The primary trims without a write, and tells its replicas: no entries, and tid 0.
TEST_F(ResentTest, AReplicaTrimsWithoutAWrite) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    change_and_apply({1, 0}, 1);
    co_await r.sleep_for(20ms);
    const uint64_t n = log_length();
    EXPECT_GE(n, 3u * kLog);
    const auto& log = osd->find_pg(pg)->ps().get_pg_log().get_log();
    auto at = log.log.begin();
    std::advance(at, n - kLog - 1);
    auto trims = [&](eversion_t to, int from = 1, epoch_t e = 0) {
      auto m = ceph::make_message<MOSDPGUpdateLogMissing>(mempool::osd_pglog::list<pg_log_entry_t>(), pg, shard_id_t::NO_SHARD,
                                                          e ? e : now(), e ? e : now(), 0, to, log.head);
      m->set_src(entity_name_t::OSD(from));
      osd->find_pg(pg)->handle_update_log_missing(m);
    };
    const eversion_t to = at->version;
    trims(to, 2);         // not the primary
    trims(to, 1, 1);      // of an interval before
    trims(eversion_t(now(), 10000));  // it does not have all of these
    trims(eversion_t());
    EXPECT_EQ(log_length(), n);
    trims(to);
    EXPECT_EQ(log_length(), size_t(kLog));
    trims(to);  // once more
    EXPECT_EQ(log_length(), size_t(kLog));
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == size_t(kLog); })) << entries_on_disk();
  });
}
// What a PG has held is given back when the PG goes with its pool.
TEST_F(ResentTest, ThePoolIsDeleted) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 3 * kLog, "o", 8);
    EXPECT_GT(OsdTest::held_entries(*osd), 0u);
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); })) << state();
    EXPECT_EQ(OsdTest::held_entries(*osd), 0u);
  });
}
// The replicas answer the client (net/fanout.h): that is an answer, too.
TEST_F(ResentTest, AnsweredByTheReplicas) {
  PgResent::arrives = 0s;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client();
    co_await appends(c, 100, 100, "p");
    co_await new_interval();
    co_await new_interval();  // one copy again: the PG is clean
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    const uint64_t n = osd->stats().fanout_replies;
    OsdTest::op(*osd, c, append(99, "o", 7, 0, int(CEPH_OSD_FLAG_WRITE | net::kOpFanout)));
    EXPECT_TRUE(co_await until([&] { return osd->stats().fanout_replies > n && size() == 1; }));
    co_await appends(c, 100, 100, "p");
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}
// What a replica says counts: how full it is, though it has much room by its size, and its share.
// An older build says neither, and our own store counts alone.
TEST_F(ResentTest, AFullerReplica) {
  struct Case {
    const char* what;
    int32_t result;
    uint8_t flags;
    bool sending, holds;
  };
  const int32_t much = room_to_result(1ull << 40), usual = room_to_result(kPeerWrite), less = room_to_result(kPeerWrite / 2);
  for (const auto& t : {Case{"below 70 %", much, 0, true, true}, Case{"the same, nobody sends", much, 0, false, true},
                        Case{"70 to 75 %", much, net::kRepFilling, true, true},
                        Case{"70 to 75 %, nobody sends", much, net::kRepFilling, false, false},
                        Case{"75 %", much, net::kRepFilled, true, false}, Case{"one write", usual, 0, true, true},
                        Case{"less than one", less, 0, true, false},
                        Case{"less than one, but for a PG log", less, net::kRepBehindLog, true, true},
                        Case{"an older build", 0, 0, true, true}}) {
    SCOPED_TRACE(t.what);
    PgResent::soon = t.sending ? PgResent::kSoon : 0s;
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client(), d = client();
      co_await appends(c, 100, 100);
      co_await new_interval();
      replica_answers(t.result, t.flags);
      osd->find_pg(pg)->check_resent();
      EXPECT_EQ(OsdTest::may_hold(*osd, pg) > 0, t.holds);
      co_await appends(d, 1, 3 * kLog, "o", 8);
      EXPECT_EQ(log_length() > kLog + 1u, t.holds);
      const uint64_t n = size();
      co_await appends(c, 100, 100);
      EXPECT_EQ(size(), n + (t.holds ? 0 : 1));
    });
  }
}
// Time alone takes nothing, however often it is looked at.
TEST_F(ResentTest, HeldWithoutWrites) {
  configure = [&](OsdConfig& cfg) { cfg.resent_entries = 20; };
  for (const int writes : {5, 19, 20}) {
    run([&]() -> rt::Task<void> {
      co_await begin();
      auto c = client(), d = client();
      co_await appends(c, 100, 100);
      co_await new_interval();
      co_await appends(d, 1, kLog - 1 + writes, "o", 8);
      const size_t n = log_length();
      EXPECT_EQ(n, size_t(kLog + writes));
      for (int i = 0; i < 10; ++i) {
        osd->find_pg(pg)->check_resent();
        co_await r.sleep_for(2ms);
      }
      EXPECT_EQ(log_length(), n) << writes;
      EXPECT_EQ(OsdTest::held_entries(*osd), uint64_t(writes));
    });
  }
}
// Nothing was held at the change, as the store was full; now there is room, and a client comes with
// a copy from before the change.
TEST_F(ResentTest, TheLimitIsNotAnOldOne) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    const epoch_t before = now();
    co_await new_interval();
    replica_says(1ull << 40, false, net::kRepFilled);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::may_hold(*osd, pg), 0u);
    replica_says(1ull << 40);
    osd->find_pg(pg)->check_resent();
    co_await appends(c, 100, 100, "o", 7, before);
    co_await appends(d, 1, 3 * kLog, "o", 8);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// The limit falls to nothing: the log gets shorter in small steps, with writes and without. And with
// room again it does not grow for a client whose entry is gone; nor for others until there is much more.
TEST_F(ResentTest, LetGoInSteps) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await appends(d, 1, 1000, "o", 8);
    EXPECT_GE(log_length(), 1000u);
    replica_says(1ull << 40, false, net::kRepFilled);
    size_t was = log_length();
    for (int i = 0; was > kLog; ++i) {
      if (i & 1) osd->find_pg(pg)->check_resent();
      else co_await appends(d, 2000 + i, 2000 + i, "o", 8);
      co_await r.sleep_for(5ms);
      const size_t is = log_length();
      EXPECT_LE(was, is + 200) << i;
      EXPECT_LT(i, 20);
      if (HasFailure()) co_return;
      was = is;
    }
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
    replica_says(1ull << 40);
    osd->find_pg(pg)->check_resent();
    co_await appends(d, 3000, 3000 + 3 * kLog, "o", 8);
    EXPECT_LE(log_length(), kLog + 1u);
  });
}
// The fill goes up and down around the limit: held once, let go once, and then not again, also in the
// next interval; until there is clearly more room.
TEST_F(ResentTest, AroundTheLimit) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    int tid = 1;
    auto more = [&]() -> rt::Task<void> {
      co_await appends(d, tid, tid + 2 * kLog, "o", 8);
      tid += 100;
    };
    co_await appends(c, 100, 100);
    co_await new_interval();
    co_await more();
    EXPECT_GT(log_length(), kLog + 1u);
    for (int i = 0; i < 3; ++i) {
      replica_says(8 << 20, false, i & 1 ? 0 : net::kRepFilled);
      osd->find_pg(pg)->check_resent();
      EXPECT_EQ(OsdTest::may_hold(*osd, pg), 0u) << i;
      co_await appends(c, 200 + i, 200 + i);
      co_await new_interval();
      EXPECT_EQ(OsdTest::may_hold(*osd, pg), 0u) << i;  // (it has said nothing yet)
      replica_says(8 << 20, false, i & 1 ? 0 : net::kRepFilled);
      osd->find_pg(pg)->check_resent();
      co_await more();
      EXPECT_LE(log_length(), kLog + 1u) << i;
    }
    replica_says(1ull << 40);
    osd->find_pg(pg)->check_resent();
    EXPECT_GT(OsdTest::may_hold(*osd, pg), 0u);
    co_await appends(c, 300, 300);
    co_await new_interval();
    co_await more();
    EXPECT_GT(log_length(), kLog + 1u);
  });
}
// A copy waits for room, not in the log yet, when its client goes on. The next one finds nothing, and
// waits for a scrub. Then the first gets its room and is answered: that is not the answer its client
// takes, so its entry has to stay until the other has found it.
TEST_F(ResentTest, TheLaterCopyHasNotFoundIt) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    const uint64_t n = osd->stats().ops;
    OsdTest::room_is_promised(*osd, true);
    OsdTest::op(*osd, c, append(100));
    co_await r.sleep_for(20ms);
    EXPECT_EQ(osd->stats().ops, n);
    EXPECT_FALSE(OsdTest::is_free(*osd, object()));
    EXPECT_TRUE(OsdTest::told_to_wait_with(*osd, c, pg, object()));
    OsdTest::forget(*osd, c.get());
    OsdTest::scrubs_all(*osd->find_pg(pg));
    OsdTest::op(*osd, c, append(100, "o", 7, 0, CEPH_OSD_FLAG_WRITE, 1));
    co_await r.sleep_for(20ms);
    OsdTest::room_is_promised(*osd, false);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == n + 1; }));
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 1u);
    OsdTest::scrubbed(*osd->find_pg(pg));
    // (Others' writes to another object: these do not wait.)
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == n + 2; }));
    EXPECT_EQ(size(), 1u);
    co_await r.sleep_for(2100ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}
// Whether an op writes is what its ops say, not the message's flags.
TEST_F(ResentTest, WhatWrites) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto call = [&](const char* cls, const char* method) {
      auto m = client_op();
      m->ops.resize(1);
      auto& o = m->ops[0];
      o.op.op = CEPH_OSD_OP_CALL;
      o.op.cls.class_len = strlen(cls);
      o.op.cls.method_len = strlen(method);
      o.indata.append(cls, strlen(cls));
      o.indata.append(method, strlen(method));
      return m;
    };
    EXPECT_TRUE(osd->writes(*call("lock", "lock")));
    EXPECT_FALSE(osd->writes(*call("lock", "get_info")));
    EXPECT_TRUE(osd->writes(*call("no_such", "method")));  // (as we cannot tell)
    auto cut = call("lock", "lock");
    cut->ops[0].indata.clear();
    EXPECT_FALSE(osd->writes(*cut));  // it is refused
    EXPECT_FALSE(osd->writes(*client_op()));
    auto read = client_op();
    read->ops.resize(1);
    read->ops[0].op.op = CEPH_OSD_OP_READ;
    EXPECT_FALSE(osd->writes(*read));
    read->ops.resize(2);
    read->ops[1].op.op = CEPH_OSD_OP_SETXATTR;
    EXPECT_TRUE(osd->writes(*read));
  });
}
// Another PG's log that waits a little for room does not shorten all logs; one that waits long does.
TEST_F(ResentTest, APgLogWaitsForRoom) {
  run([&]() -> rt::Task<void> {
    co_await begin();
    EXPECT_TRUE(osd->logs_may_grow());
    OsdTest::log_has_waited(*osd, kLogMayWait - 500ms);
    EXPECT_TRUE(osd->logs_may_grow());
    OsdTest::log_has_waited(*osd, kLogMayWait);
    EXPECT_FALSE(osd->logs_may_grow());
    OsdTest::log_has_waited(*osd, {});
    EXPECT_TRUE(osd->logs_may_grow());
  });
}
// The largest values: no limit, and nobody is given up.
TEST_F(ResentTest, TheLargestLimits) {
  configure = [](OsdConfig& cfg) { cfg.resent_entries = 4294967295, cfg.resent_wait = std::chrono::seconds(4294967295); };
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client(), d = client();
    co_await appends(c, 100, 100);
    co_await new_interval();
    for (int i = 0; i < 3; ++i) {
      co_await appends(d, 1 + i * kLog, (i + 1) * kLog, "o", 8);
      osd->find_pg(pg)->check_resent();
    }
    EXPECT_GE(log_length(), 3u * kLog);
    co_await appends(c, 100, 100);
    EXPECT_EQ(size(), 3u * kLog + 1);
  });
}
// A client that does not read its answers: the socket has not taken them all.
TEST_F(ResentTest, AnswersThatAreNotRead) {
  PgResent::arrives = 0s;
  run([&]() -> rt::Task<void> {
    co_await begin();
    auto c = client();
    const int end = ends.back().fd;
    net::Msgr2ConnTest::can_wait(*c);
    co_await appends(c, 100, 100);
    EXPECT_TRUE(c->all_sent());
    co_await new_interval();
    for (int i = 0; i < 40; ++i) {  // more than a socket takes
      auto m = ceph::make_message<MOSDOpReply>();
      ceph::bufferlist b;
      b.append(std::string(64 << 10, 'r'));
      m->set_data(b);
      c->send(m);
    }
    co_await appends(c, 100, 100);
    co_await r.sleep_for(20ms);
    osd->find_pg(pg)->check_resent();
    EXPECT_FALSE(c->all_sent());
    EXPECT_NE(OsdTest::held_for(*osd, pg), 0u);
    ClientEnd reads;
    EXPECT_TRUE(co_await until([&] { return reads.read(g_ctx.get(), end), c->all_sent(); }));
    osd->find_pg(pg)->check_resent();
    EXPECT_EQ(OsdTest::held_for(*osd, pg), 0u);
  });
}

// Clients as in the model of osd_resent_test, but with an OSD: so a place that does not tell the
// rule of something is seen. They append to a few objects, and in the end each byte is there once.
// There are changes with the same primary, of which clients learn later, or before the OSD;
// connections that are cut at a change; writes that wait for their object or for a map; and clients that are told to wait.
TEST_F(ResentTest, EachWriteOnceMatchModel) {
  PgResent::arrives = 0s;  // (what is sent is read before a connection is cut)
  struct Op {
    std::string object;
    int attempt = -1;  // of the last copy; -1: not sent yet
  };
  struct Client {
    int who;
    std::shared_ptr<net::Msgr2Conn> conn;
    int fd = -1;
    ClientEnd end;
    epoch_t map = 0, interval = 0;
    int next = 1;
    std::map<int, Op> open;
    std::set<std::string> kept, told;  // told: it has not read that yet
  };
  const char* first = getenv("MODEL_FIRST");  // (for more of them: that seed, and 39 more)
  const unsigned from = first ? atoi(first) : 0, seeds = from + 40;
  const bool cuts = !getenv("MODEL_NO_CUTS");
  for (unsigned seed = from; seed < seeds && !HasFailure(); ++seed) {
    std::mt19937 rng(seed);
    auto one_in = [&](int n) { return rng() % n == 0; };
    run([&]() -> rt::Task<void> {
      co_await begin();
      std::vector<Client> clients(3);
      std::map<std::string, uint64_t> written;
      std::string taken;
      epoch_t interval = now();
      auto connect = [&](Client& c) {
        c.conn = client();
        c.fd = ends.back().fd;
        net::Msgr2ConnTest::can_wait(*c.conn);  // (and knows of attempts)
        c.end = {};
        c.kept.clear(), c.told.clear();
      };
      auto send = [&](Client& c, int tid) {
        auto& o = c.open.at(tid);
        if (c.kept.contains(o.object)) return;
        OsdTest::op(*osd, c.conn, append(tid, o.object.c_str(), c.who, c.map, CEPH_OSD_FLAG_WRITE, ++o.attempt));
      };
      auto send_all = [&](Client& c, const std::string& object = {}) {
        std::vector<int> tids;
        for (auto& [tid, o] : c.open)
          if (object.empty() || o.object == object) tids.push_back(tid);
        for (int tid : tids) send(c, tid);
      };
      // What has come. (With a map, which the monitors send, it can be before it hears that it is to wait.)
      auto read = [&](Client& c, bool hears = true) {
        for (auto& m : c.end.read(g_ctx.get(), c.fd)) {
          if (m->get_type() != CEPH_MSG_OSD_OPREPLY) continue;
          auto a = ceph::ref_cast<MOSDOpReply>(m);
          const auto o = c.open.find(a->get_tid());
          if (o == c.open.end() || o->second.attempt != a->get_retry_attempt()) continue;
          EXPECT_EQ(a->get_result(), 0);
          c.open.erase(o);
        }
        if (hears) c.kept.merge(std::exchange(c.told, {}));
      };
      const char* names[] = {"o", "p", "q"};
      auto tells = [&](Client& c, const std::string& name) {
        if (c.kept.contains(name) || !OsdTest::told_to_wait_with(*osd, c.conn, pg, object(name.c_str()))) return;
        for (auto o : names)  // (with many it is the whole PG)
          if (OsdTest::is_to_wait(*osd, c.conn.get(), pg, object(o))) c.told.insert(o);
      };
      auto learns = [&](Client& c) {
        read(c, false);
        c.map = now();
        if (std::exchange(c.interval, interval) != interval) send_all(c);
      };
      // The OSD lets it go on: the client hears of that after the answers before it.
      auto goes_on = [&](Client& c) {
        read(c);
        const auto was = c.kept;
        for (auto& o : was)
          if (!OsdTest::is_to_wait(*osd, c.conn.get(), pg, object(o.c_str()))) {
            c.kept.erase(o);
            send_all(c, o);
          }
      };
      for (int i = 0; i < 3; ++i) clients[i].who = 7 + i, connect(clients[i]), learns(clients[i]);
      for (int step = 0; step < 400; ++step) {
        Client& c = clients[rng() % clients.size()];
        const std::string name = names[rng() % 3];
        switch (rng() % 40) {
          case 0: {
            if (one_in(2)) break;
            if (osd->epoch() < now()) OsdTest::apply(*osd, map);  // (each map, or it drops the clients)
            change({0}, 0, [&](OSDMap::Incremental& i) { resize(i); });
            interval = now();
            if (one_in(2)) {  // clients have the map before the OSD
              for (auto& x : clients)
                if (one_in(2)) learns(x);
              break;
            }
            OsdTest::apply(*osd, map);
            for (auto& x : clients) {
              if (!one_in(3) || !cuts) continue;
              read(x);  // (what arrived; later answers are lost)
              x.conn->close();
              connect(x);
              send_all(x);
              if (one_in(2)) learns(x);
            }
            for (auto& x : clients)  // (as after a change: objects are missing somewhere)
              if (one_in(2)) tells(x, names[rng() % 3]);
            break;
          }
          case 1: case 2: case 3:  // (soon: until all have the map the log is held for all)
            for (auto& x : clients)
              if (!one_in(3)) learns(x);
            break;
          case 4: case 5: case 6: case 7:
            tells(c, name);
            break;
          case 8:  // (an OSD lets a client go on only once that has heard that it is to wait)
            read(c);
            OsdTest::forget(*osd, c.conn.get());
            goes_on(c);
            break;
          case 9:
            goes_on(c);
            break;
          case 10: case 11:
            if (taken.empty()) {
              if (OsdTest::is_free(*osd, object(name.c_str()))) OsdTest::take_object(*osd, object((taken = name).c_str()));
            } else {
              OsdTest::free_object(*osd, object(std::exchange(taken, {}).c_str()));
            }
            break;
          case 12: case 13:  // it has a map of the same interval before the OSD
            if (c.interval == interval && osd->epoch() == now()) {
              change({}, 0);
              learns(c);
            }
            break;
          case 14: case 15:
            if (osd->epoch() < now()) OsdTest::apply(*osd, map);
            break;
          case 16: case 17: case 18:
            co_await r.sleep_for(std::chrono::milliseconds(rng() % 4));
            break;
          case 19: case 20:
            if (osd->find_pg(pg)->ps().is_active()) osd->find_pg(pg)->check_resent();
            break;
          default:
            for (int n = rng() % 6; n >= 0 && c.open.size() < 40; --n) {
              c.open[c.next].object = name;
              ++written[name];
              send(c, c.next++);
            }
        }
        co_await r.yield_idle(0ms);
        if (!one_in(3)) read(c, one_in(3));
      }
      if (!taken.empty()) OsdTest::free_object(*osd, object(taken.c_str()));
      if (osd->epoch() < now()) OsdTest::apply(*osd, map);
      co_await wait_active();
      for (auto& c : clients) {
        read(c);
        OsdTest::forget(*osd, c.conn.get());
        learns(c), goes_on(c);
      }
      const bool done = co_await until([&] {
        size_t n = 0;
        for (auto& c : clients) read(c), n += c.open.size();
        return n == 0;
      });
      EXPECT_TRUE(done) << "seed " << seed << ": not all have an answer";
      if (!done)
        for (auto& c : clients)
          for (auto& [tid, o] : c.open)
            std::cout << "client " << c.who << " tid " << tid << " " << o.object << " attempt " << o.attempt << " kept "
                      << c.kept.contains(o.object) << " held " << OsdTest::ops_held(*osd, pg) << " map "
                      << OsdTest::wait_for_map(*osd) << std::endl;
      for (auto& [o, n] : written) EXPECT_EQ(size(o.c_str()), n) << "seed " << seed << ", object " << o;
    });
  }
}

// A message for a PG of another core is in that core's queue at once if it came through a
// session (its lock goes then), and with the others of the round if it is a client's.
TEST_F(RemovalTest, SessionsMessagesGoToTheOtherCoreAtOnce) {
  run([&]() -> rt::Task<void> {
    std::promise<rt::Reactor*> made;
    std::promise<void> end;
    std::thread thread([&] {
      rt::Reactor other;  // does not run: it only counts what comes
      made.set_value(&other);
      end.get_future().wait();
    });
    rt::Reactor& other = *made.get_future().get();
    {
      OsdConfig cfg;
      cfg.public_addrs = address(0);
      OsdShared two(g_ctx.get(), cfg, 2);
      two.mon = std::make_unique<MonSession>(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {});
      Osd o0(two, 0, r), o1(two, 1, other), o1_here(two, 1, r), o0_there(two, 0, other);
      two.shards = {&o0, &o1};
      pg_t to(0, pg.pool());
      while (two.shard_of(to) != 1) to.set_ps(to.ps() + 1);
      spg_t spg(to);
      auto op = [&](int tid) {
        return ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, to.ps(), to.pool(), ""),
                                          spg, now(), 0, 0);
      };
      auto session = client(), theirs = client();
      net::Msgr2ConnTest::set_lossless(*session);
      session->fanout_registered = theirs->fanout_registered = true;
      const uint64_t before = other.posts();
      OsdTest::message(o0, theirs, op(1));
      OsdTest::message(o0, theirs, op(2));
      EXPECT_EQ(other.posts(), before);
      OsdTest::message(o0, session, op(3));
      EXPECT_EQ(other.posts(), before + 2);  // the client's two in one, as they came first
      OsdTest::message(o0, session, op(4));
      EXPECT_EQ(other.posts(), before + 3);
      OsdTest::message(o0, theirs, op(5));
      EXPECT_EQ(other.posts(), before + 3);
      co_await r.yield();
      EXPECT_EQ(other.posts(), before + 4);

      // A ping for core 0 goes at once, too, and its answer will; not what a client
      // calls a ping.
      two.shards = {&o0_there, &o1_here};
      auto ping = [&](entity_name_t from) {
        auto m = ceph::make_message<MOSDPing>(uuid_d(), now(), MOSDPing::PING, utime_t(), ceph::signedspan::zero(),
                                              ceph::signedspan::zero(), now(), 0);
        m->set_src(from);
        return m;
      };
      auto hb = client();
      OsdTest::message(o1_here, hb, ping(entity_name_t::CLIENT(7)));
      EXPECT_FALSE(net::Msgr2ConnTest::at_once(*hb));
      const uint64_t then = other.posts();
      OsdTest::message(o1_here, hb, ping(entity_name_t::OSD(1)));
      EXPECT_TRUE(net::Msgr2ConnTest::at_once(*hb));
      EXPECT_EQ(other.posts(), then + 1);
      EXPECT_FALSE(net::Msgr2ConnTest::at_once(*theirs));
    }
    end.set_value();
    thread.join();
  });
}

// The only op that a client has under way goes to its PG's core at once, behind what
// this core had batched for that one; with a second one it waits for the round's end.
TEST_F(RemovalTest, AClientsOnlyOpGoesToTheOtherCoreAtOnce) {
  run([&]() -> rt::Task<void> {
    std::promise<rt::Reactor*> made;
    std::promise<void> start;
    std::thread thread([&] {
      rt::Reactor other;
      other.keep_alive(true);
      made.set_value(&other);
      start.get_future().wait();
      other.run();
    });
    rt::Reactor& other = *made.get_future().get();
    std::string order;
    {
      OsdConfig cfg;
      cfg.public_addrs = address(0);
      OsdShared two(g_ctx.get(), cfg, 2);
      two.mon = std::make_unique<MonSession>(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {});
      Osd o0(two, 0, r), o1(two, 1, other);
      two.shards = {&o0, &o1};
      pg_t to(0, pg.pool());
      while (two.shard_of(to) != 1) to.set_ps(to.ps() + 1);
      spg_t spg(to);
      auto c = client();
      c->fanout_registered = true;
      auto op = [&](int tid) {
        auto m = ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, to.ps(), to.pool(), ""),
                                            spg, now(), 0, 0);
        net::hold_share(*m, budget.try_take(4096), std::make_shared<net::OpUnderWay>(net::Msgr2ConnTest::ops(*c)));
        return m;
      };
      auto seen = [&](char t) {  // what o1 has got by then: (it has no map)
        return [&, t] { order += t + std::to_string(o1.stats().waited_for_map); };
      };
      const uint64_t before = other.posts();
      other.post_batched(seen('a'));
      EXPECT_EQ(other.posts(), before);
      auto one = op(1);
      OsdTest::message(o0, c, one);
      EXPECT_EQ(other.posts(), before + 2);  // the batch, and the op
      other.post_batched(seen('b'));
      auto two_ops = op(2);
      OsdTest::message(o0, c, two_ops);
      EXPECT_EQ(other.posts(), before + 2);
      co_await r.yield();
      EXPECT_EQ(other.posts(), before + 3);
      std::atomic<bool> done{false};
      other.post(seen('c'));
      other.post([&] {
        done = true;
        other.stop();
      });
      start.set_value();
      EXPECT_TRUE(co_await until([&] { return done.load(); }));
      thread.join();
      // o1 has asked o0 for a map. That runs here, before what is posted now: o0 must be there.
      bool asked = false;
      r.post([&] { asked = true; });
      EXPECT_TRUE(co_await until([&] { return asked; }));
    }
    EXPECT_EQ(order, "a0b1c2");
  });
}

// An op counts as under way on its connection until its answer goes, also if its
// message stays; one that gets no answer, until its message is freed.
TEST_F(RemovalTest, AnOpIsUnderWayUntilItIsAnswered) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    auto c = client();
    auto& ops = *net::Msgr2ConnTest::ops(*c);
    auto op = [&](int tid) {
      auto m = client_op(tid);
      auto share = budget.try_take(4096);
      net::hold_share(*m, std::move(share), std::make_shared<net::OpUnderWay>(net::Msgr2ConnTest::ops(*c)));
      return m;
    };
    // The PG runs it.
    auto m = op(1), other = op(2);
    EXPECT_EQ(ops, 2);
    uint64_t w = c->writes();
    OsdTest::op(*osd, c, m);
    EXPECT_TRUE(co_await until([&] { return c->writes() == w + 1; }));
    EXPECT_EQ(ops, 1);
    // The only one now: written before anything else runs.
    w = c->writes();
    bool answered = false;
    for (int i = 0; i < 200 && !answered; ++i) {
      if (!i) OsdTest::op(*osd, c, other);
      answered = ops == 0;
      EXPECT_EQ(c->writes(), w + answered);
      if (!answered) co_await r.yield();
    }
    EXPECT_TRUE(answered);
    // Refused.
    auto none = client();
    none->osd_caps = nullptr;
    auto refused = client_op(3);
    net::hold_share(*refused, budget.try_take(4096),
                    std::make_shared<net::OpUnderWay>(net::Msgr2ConnTest::ops(*none)));
    OsdTest::op(*osd, none, refused);
    EXPECT_EQ(*net::Msgr2ConnTest::ops(*none), 0);
    EXPECT_EQ(none->writes(), 1u);
    // Dropped: this OSD is not the primary any more.
    change_and_apply({1}, 1);
    auto dropped = op(4);
    OsdTest::op(*osd, c, dropped);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(ops, 1);
    dropped = nullptr;
    EXPECT_EQ(ops, 0);
    // The connection may go before the message.
    auto last = op(5);
    c->close();
    c = nullptr;
    last = nullptr;
  });
}

// ---- what comes while the removal ends

// A primary that asks gets the answer that we have nothing, and does not wait.
TEST_F(RemovalTest, AQueryIsAnswered) {
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    const size_t before = sent_to(1);
    OsdTest::event(*osd, pg, query(1));
    EXPECT_EQ(sent_to(1), before);  // not yet: the copy is still there
    co_await erased();
    EXPECT_EQ(osd->find_pg(pg), nullptr);
    EXPECT_EQ(sent_to(1), before + 1);
  });
}

// The new map has us as the primary: another OSD's notify makes the PG again, and
// the client's op, which it sends once, waits for it and runs.
TEST_F(RemovalTest, ANotifyMakesThePgAgain) {
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    change_and_apply({0}, 0);
    OsdTest::op(*osd, client(), client_op());
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 1u);
    OsdTest::event(*osd, pg, notify(1, true));
    co_await erased();
    EXPECT_NE(osd->find_pg(pg), nullptr);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 1; }));  // it has run (it has no ops: -EINVAL)
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
  });
}

// Ops that are held then, and clients that were told to wait. They wait for the new
// PG: the ops keep their part of what clients may use until they have run, and the
// clients may go on when it is active.
TEST_F(RemovalTest, HeldOpsKeepTheirPart) {
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    change_and_apply({0}, 0);
    auto a = client(), b = client();
    for (int i = 1; i <= 3; ++i) OsdTest::op(*osd, a, counted_op(i));
    EXPECT_TRUE(OsdTest::told_to_wait(*osd, b, pg));
    EXPECT_EQ(budget.used(), (net::ClientBudget::Amount{3, 3 * 4096}));
    co_await erased();
    EXPECT_EQ(osd->find_pg(pg), nullptr);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
    EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u);
    EXPECT_EQ(budget.used(), (net::ClientBudget::Amount{3, 3 * 4096}));
    auto makes_it = notify(1, true);  // (we are the primary since the ops were sent)
    change_and_apply({0}, 0);  // (a map changes nothing for them)
    co_await r.sleep_for(5ms);
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
    EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u);
    OsdTest::event(*osd, pg, makes_it);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 3; }))
        << state() << ", " << osd->stats().ops << " ran, held " << OsdTest::ops_held(*osd, pg);
    EXPECT_TRUE(co_await until([&] { return OsdTest::clients_waiting(*osd) == 0; }));
    EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
    EXPECT_EQ(budget.used(), net::ClientBudget::Amount{});
  });
}

// The PG is another OSD's again before its copy is removed here, or after that and
// before it was made again. The clients send their ops there: none stays here, with
// its part, and nobody is left waiting.
TEST_F(RemovalTest, HeldOpsOfAPgThatWentAgain) {
  for (bool after : {false, true}) {
    SCOPED_TRACE(after);
    run([&]() -> rt::Task<void> {
      co_await removal_ends();
      change_and_apply({0}, 0);
      auto a = client(), b = client();
      for (int i = 1; i <= 3; ++i) OsdTest::op(*osd, a, counted_op(i));
      EXPECT_TRUE(OsdTest::told_to_wait(*osd, b, pg));
      if (after) co_await erased();
      EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
      change_and_apply({1}, 1);
      co_await erased();
      EXPECT_EQ(osd->find_pg(pg), nullptr);
      EXPECT_EQ(OsdTest::ops_held(*osd, pg), 0u);
      EXPECT_EQ(a->map_sent, now());  // (it may send nothing more, and hear of it by nothing else)
      EXPECT_EQ(OsdTest::clients_waiting(*osd), 0u);
      EXPECT_EQ(budget.used(), net::ClientBudget::Amount{});
      EXPECT_EQ(osd->stats().ops, 0u);
    });
  }
}

// So does the monitor's order to create it. What came after it finds it.
TEST_F(RemovalTest, ACreateAndWhatFollowsIt) {
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    change_and_apply({0}, 0);
    create();
    create();
    co_await erased();
    EXPECT_NE(osd->find_pg(pg), nullptr);
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  });
}

// Maps that come then change nothing on the disk: the copy is gone after them.
TEST_F(RemovalTest, MapsAfterTheEnd) {
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    for (int i = 0; i < 60; ++i) change_and_apply({1}, 1);
    co_await erased();
    EXPECT_EQ(osd->find_pg(pg), nullptr);
    hobject_t next;
    size_t left = 0;
    for (auto& o : osd->store().list_range(hobject_t(), hobject_t::get_max(), 100, &next)) left += o.pool == int64_t(pg.pool());
    EXPECT_EQ(left, 0u);
  });
}

// The OSD stops meanwhile: nothing runs any more, and nothing is left behind.
TEST_F(RemovalTest, TheOsdStops) {
  std::weak_ptr<PGPeeringEvent> kept;
  run([&]() -> rt::Task<void> {
    co_await removal_ends();
    const size_t before = sent_to(1);
    auto q = query(1);
    kept = q;
    OsdTest::event(*osd, pg, std::move(q));
    co_await osd->stop();
    co_await r.sleep_for(20ms);
    EXPECT_LE(sent_to(1), before);
    EXPECT_TRUE(kept.expired());
  });
}

// ---- a pool whose pg_num grew: nvosd did not split the PG, and it still has its children's objects

class GrownPoolTest : public RemovalTest {
 protected:
  // osd.0 has the PG with 200 objects, of which most are its children's since pg_num grew.
  rt::Task<void> grown() {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    const unsigned was = 1 << pg.pgid.get_split_bits(map->get_pg_num(pg.pool()));
    store::Txn t;
    for (int n = 0; n < 200; ++n)
      t.touch(ghobject_t(hobject_t(object_t("o" + std::to_string(n)), "", CEPH_NOSNAP, pg.ps() + n * 7919 * was, pg.pool(), "")));
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) {
      i.new_pools[pg.pool()] = *map->get_pg_pool(pg.pool());
      i.new_pools[pg.pool()].set_pg_num(was * 8);
      i.new_pools[pg.pool()].set_pgp_num(was * 8);
    });
    EXPECT_EQ(objects(), 200u);
  }
  void delete_pool() {
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
  }
  size_t objects() {  // of clients
    hobject_t next;
    size_t n = 0;
    for (auto& o : osd->store().list_range(hobject_t(), hobject_t::get_max(), 100000, &next))
      n += o.pool == int64_t(pg.pool()) && !o.oid.name.empty();
    return n;
  }
  bool has_collection() { return osd->store().collection_exists(coll_t(pg)); }
  // osd.1 has the PG now, and osd.0's copy stays, whole. It still tells that the pool grew.
  rt::Task<void> moves_away() {
    change_and_apply({1}, 1);
    co_await is_kept();
  }
  rt::Task<void> is_kept() {
    OsdTest::remove(*osd, pg, 1, now());
    co_await r.sleep_for(200ms);
    EXPECT_NE(state().find("Deleting"), std::string::npos) << state();
    EXPECT_EQ(objects(), 200u);
    EXPECT_TRUE(has_collection());
    EXPECT_EQ(OsdTest::unsplit_pools(*osd), std::set<int64_t>{int64_t(pg.pool())});
  }
  void starts_again() {  // as Osd::run() does
    EXPECT_EQ(objects(), 200u);
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(osd->find_pg(pg)) << "not loaded: this tests nothing";
  }
  rt::Task<void> is_gone() {
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg) && objects() == 0; })) << state() << " " << objects();
    EXPECT_FALSE(has_collection());
    EXPECT_EQ(OsdTest::unsplit_pools(*osd), std::set<int64_t>());
  }
};

TEST_F(GrownPoolTest, IsDeleted) {
  run([&]() -> rt::Task<void> {
    co_await grown();
    delete_pool();
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); })) << state();
    EXPECT_EQ(objects(), 0u);
    EXPECT_FALSE(has_collection());
  });
}

// The PG is another OSD's now, which got only what is still the PG's by the new pg_num. The rest is
// nowhere else: the copy stays whole, until the pool goes.
TEST_F(GrownPoolTest, ItsPgMovesAway) {
  configure = [](OsdConfig& c) { c.removal_pause = 10ms; };
  run([&]() -> rt::Task<void> {
    co_await grown();
    co_await moves_away();
    delete_pool();
    co_await is_gone();
  }, {}, [&]() -> rt::Task<void> {
    EXPECT_EQ(objects(), 0u);
    co_return;
  });
}

// The OSD with the copy that stays starts anew, is told again to remove it, and keeps it again. (It
// aborted at each start.)
TEST_F(GrownPoolTest, ItsPgMovesAwayAndTheOsdStartsAgain) {
  configure = [](OsdConfig& c) { c.removal_pause = 10ms; };
  run([&]() -> rt::Task<void> {
    co_await grown();
    co_await moves_away();
  }, {}, [&]() -> rt::Task<void> {
    starts_again();
    co_await is_kept();
    delete_pool();
    co_await is_gone();
  });
}

// The pool is deleted while that OSD is down.
TEST_F(GrownPoolTest, ItsPgMovesAwayAndThePoolGoesMeanwhile) {
  configure = [](OsdConfig& c) { c.removal_pause = 10ms; };
  run([&]() -> rt::Task<void> {
    co_await grown();
    co_await moves_away();
  }, {}, [&]() -> rt::Task<void> {
    starts_again();  // with the map it had
    delete_pool();
    co_await is_gone();
  });
}

// The OSD stops while it removes the PG of a grown pool that was deleted: the next start removes the rest.
TEST_F(GrownPoolTest, TheOsdStopsHalfWay) {
  size_t left = 0;
  run([&]() -> rt::Task<void> {
    co_await grown();
    delete_pool();
    EXPECT_TRUE(co_await until([&] { return objects() < 200; }));
  }, {}, [&]() -> rt::Task<void> {
    left = objects();  // (a step that was under way when it stopped may have come through)
    OsdTest::load_pgs(*osd);  // (whether it takes the PG or, as the pool is gone, only its objects)
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg) && objects() == 0; })) << state() << " " << objects();
    // (purge_pool() leaves the empty collection, as of any pool.)
  });
  EXPECT_GT(left, 0u) << "all gone at once: this tests nothing";
}

// Or the PG comes back meanwhile: it was being deleted, but no object is gone yet.
TEST_F(GrownPoolTest, ItsPgComesBack) {
  configure = [](OsdConfig& c) { c.removal_pause = 10ms; };
  run([&]() -> rt::Task<void> {
    co_await grown();
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    co_await r.sleep_for(50ms);
    EXPECT_NE(state().find("Deleting"), std::string::npos) << state();
    change_and_apply({0}, 0);
    co_await r.sleep_for(50ms);
    EXPECT_EQ(state().find("Delet"), std::string::npos) << state();
    EXPECT_EQ(objects(), 200u);
  });
}

// ---- a PG in the store that a start cannot load (#241)

enum class Damage { kInfo, kNoInfo, kOldInfo, kLog, kNoMap, kEpoch, kNoEpoch, kNoMeta };
class UnloadedPgTest : public RemovalTest {
 protected:
  static constexpr const char* kLogKey = "0000000001.00000000000000000001";
  hobject_t meta() const { return pg.make_pgmeta_oid().hobj; }
  std::map<std::string, std::string> kept() {  // all that is written with the PG
    std::map<std::string, std::string> all;
    if (const store::OnodeRef on = osd->store().lookup(meta()))
      osd->store().omap_scan(*on, "", true, [&](std::string_view k, std::string_view v) {
        all.emplace(k, v);
        return true;
      });
    return all;
  }
  rt::Task<void> write(std::string key, std::optional<std::string> value) {
    store::Txn t;
    if (value) {
      ceph::bufferlist b;
      b.append(*value);
      t.omap_setkeys(meta(), {{key, b}});
    } else {
      t.omap_rmkeys(meta(), std::vector<std::string>{key});
    }
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
  }
  // Returns all that was there, for put_right().
  rt::Task<std::map<std::string, std::string>> damage(Damage d) {
    const auto all = kept();
    if (d == Damage::kNoMeta) {
      store::Txn t;
      t.remove(ghobject_t(meta()));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      co_return all;
    }
    std::string key(d == Damage::kLog ? kLogKey : d == Damage::kOldInfo ? infover_key
                    : d == Damage::kNoMap || d == Damage::kEpoch || d == Damage::kNoEpoch ? epoch_key : info_key);
    EXPECT_EQ(all.contains(key), d != Damage::kLog) << key;
    std::string bad = "\xff\xff\xff";
    if (d == Damage::kOldInfo) bad = std::string(1, '\1');
    if (d == Damage::kNoMap) {
      ceph::bufferlist b;
      encode(epoch_t(now() + 1000), b);
      bad = b.to_str();
    }
    co_await write(key, d == Damage::kNoInfo || d == Damage::kNoEpoch ? std::nullopt : std::optional(bad));
    co_return all;
  }
  rt::Task<void> put_right(const std::map<std::string, std::string>& all) {
    store::Txn t;
    t.touch(ghobject_t(meta()));
    t.omap_rmkeys(meta(), std::vector<std::string>{kLogKey});
    for (auto& [k, v] : all) {
      ceph::bufferlist b;
      b.append(v);
      t.omap_setkeys(meta(), {{k, b}});
    }
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    EXPECT_TRUE(kept() == all);
  }
  // osd.1 asks for the info, the log and the full log.
  rt::Task<void> is_asked(bool answers) {
    for (int type : {pg_query_t::INFO, pg_query_t::LOG, pg_query_t::FULLLOG}) {
      const size_t before = sent_to(1);
      OsdTest::event(*osd, pg, asks(type));
      if (answers) EXPECT_TRUE(co_await until([&] { return sent_to(1) > before; }, 1s)) << type;
      else co_await r.sleep_for(20ms);
      if (!answers) EXPECT_EQ(sent_to(1), before) << "answered a query of type " << type;
    }
  }
  PGPeeringEventRef asks(int type) {
    const auto none = shard_id_t::NO_SHARD;
    const pg_query_t q = type == pg_query_t::LOG ? pg_query_t(type, none, none, eversion_t(), history(now()), now())
                                                 : pg_query_t(type, none, none, history(now()), now());
    return std::make_shared<PGPeeringEvent>(now(), now(), MQuery(pg, pg_shard_t(1), q, now()));
  }
  rt::Task<void> add_object(spg_t p, bool collection = false) {
    store::Txn t;
    if (collection) t.create_collection(coll_t(p), 0);
    t.touch(ghobject_t(hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, p.pool(), "")));
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
  }
  size_t objects(int64_t pool) {  // of clients
    hobject_t next;
    size_t n = 0;
    for (auto& o : osd->store().list_range(hobject_t(), hobject_t::get_max(), 100000, &next))
      n += o.pool == pool && !o.oid.name.empty();
    return n;
  }
  rt::Task<void> has_the_pg() {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
  }
};
// In a store of today, and in one that does not know which collections it has: there nothing but us keeps a new
// PG from being made over the old one.
class UnloadedTest : public UnloadedPgTest, public ::testing::WithParamInterface<std::tuple<Damage, bool>> {
 protected:
  UnloadedTest() { old_store = std::get<1>(GetParam()); }
  Damage how() const { return std::get<0>(GetParam()); }
};
std::vector<std::tuple<Damage, bool>> all_damage() {
  std::vector<std::tuple<Damage, bool>> v;
  for (Damage d : {Damage::kInfo, Damage::kNoInfo, Damage::kOldInfo, Damage::kLog, Damage::kNoMap, Damage::kEpoch, Damage::kNoEpoch, Damage::kNoMeta})
    for (bool old : {false, true})
      if (d != Damage::kNoMeta || !old) v.emplace_back(d, old);  // (there nothing is left that says that there was a PG)
  return v;
}
INSTANTIATE_TEST_SUITE_P(By, UnloadedTest, ::testing::ValuesIn(all_damage()));

// Nobody hears that it is empty: another copy, an older one, would be taken for the newest.
TEST_P(UnloadedTest, IsNotSaidToBeEmpty) {
  run([&]() -> rt::Task<void> { co_await has_the_pg(); }, {}, [&]() -> rt::Task<void> {
    co_await damage(how());
    EXPECT_EQ(osd->store().keeps_collections(), !old_store);
    OsdTest::load_pgs(*osd);
    EXPECT_FALSE(osd->find_pg(pg)) << "loaded: this tests nothing";
    co_await is_asked(false);
  });
}

// No new PG is made over what is there. Once the cause is gone, a start has the PG as it was.
TEST_P(UnloadedTest, IsNotMadeAnew) {
  run([&]() -> rt::Task<void> { co_await has_the_pg(); }, {}, [&]() -> rt::Task<void> {
    const auto was = co_await damage(how());
    const auto there = kept();
    OsdTest::load_pgs(*osd);
    EXPECT_FALSE(osd->find_pg(pg)) << "loaded: this tests nothing";
    create();
    co_await r.sleep_for(50ms);
    EXPECT_FALSE(osd->find_pg(pg)) << "made anew: " << state();
    EXPECT_TRUE(kept() == there) << "its info or log was written over";
    if (osd->find_pg(pg)) co_return;
    OsdTest::remove(*osd, pg, 1, now());  // nor removed by an order
    co_await r.sleep_for(20ms);
    EXPECT_TRUE(kept() == there);
    co_await put_right(was);
  }, [&]() -> rt::Task<void> {
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(osd->find_pg(pg));
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  });
}

// The OSD does not boot with it, and says why where others look, too.
TEST_P(UnloadedTest, KeepsTheOsdDown) {
  run([&]() -> rt::Task<void> { co_await has_the_pg(); }, {}, [&]() -> rt::Task<void> {
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    co_await damage(how());
    OsdTest::load_pgs(*osd);
    EXPECT_FALSE(OsdTest::may_boot(*osd));
    const auto said = OsdTest::cluster_log(*osd);
    EXPECT_EQ(said.size(), 1u);
    if (said.empty()) co_return;
    EXPECT_EQ(said[0].find("osd.0 stays down: pg " + stringify(pg.pgid) + " is in its store, but cannot be loaded: "), 0u) << said[0];
    const char* why = how() == Damage::kInfo ? "corrupt PG info" : how() == Damage::kNoInfo ? "incomplete PG info"
                      : how() == Damage::kOldInfo ? "too old" : how() == Damage::kLog ? "corrupt PG log"
                      : how() == Damage::kNoMap ? "no osdmap for its epoch" : how() == Damage::kEpoch ? "corrupt epoch"
                      : how() == Damage::kNoEpoch ? "no epoch" : "its collection has no pgmeta object";
    EXPECT_NE(said[0].find(why), std::string::npos) << said[0];
  });
}

// Its pool is deleted while the OSD is down: nobody asks for the PG any more. Its objects go, and the OSD boots.
TEST_P(UnloadedTest, NotIfItsPoolIsDeleted) {
  run([&]() -> rt::Task<void> {
    co_await has_the_pg();
    co_await add_object(pg);
    change({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
  }, {}, [&]() -> rt::Task<void> {
    co_await damage(how());
    EXPECT_GT(objects(pg.pool()), 0u);
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    EXPECT_TRUE(OsdTest::cluster_log(*osd).empty());
    co_await is_asked(false);  // (a PG of a deleted pool is answered by nobody)
    EXPECT_TRUE(co_await until([&] { return objects(pg.pool()) == 0 && !osd->store().lookup(meta()); }));
  });
}

// The PG's own map is gone, as an older build ran on without the PG: it is loaded with the oldest there is, and that is said.
TEST_F(UnloadedPgTest, ItsMapIsGone) {
  epoch_t its = 0;
  run([&]() -> rt::Task<void> {
    co_await has_the_pg();
    its = now();
    change({}, 0), change({}, 0);
  }, {}, [&]() -> rt::Task<void> {
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(osd->find_pg(pg));
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    const auto said = OsdTest::cluster_log(*osd);
    EXPECT_EQ(said.size(), 1u);
    if (!said.empty()) EXPECT_EQ(said[0].find("pg " + stringify(pg.pgid) + ": the osdmap of its epoch " + std::to_string(its) + " is gone here; using " +
                                              std::to_string(now())), 0u) << said[0];
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  }, [&]() -> rt::Task<void> {
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(OsdTest::cluster_log(*osd).empty());  // (it has the map now that the PG went on to)
    co_return;
  });
}

// With such a PG nothing else is removed: not the objects of a loaded PG whose pool is deleted. Until its own pool
// goes, too; then all of that is done, and the OSD boots.
TEST_F(UnloadedPgTest, NothingIsRemovedMeanwhile) {
  spg_t other;
  run([&]() -> rt::Task<void> {
    co_await has_the_pg();
    co_await add_object(pg);
    const int64_t pool = map->get_pool_max() + 1;
    other = spg_t(pg_t(0, pool));
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) {
      i.new_pool_max = pool;
      i.new_pools[pool] = *map->get_pg_pool(pg.pool());
      i.new_pools[pool].last_change = i.epoch;
      i.new_pool_names[pool] = "other";
      i.new_pg_upmap[other.pgid] = mempool::osdmap::vector<int32_t>{0};
    });
    OsdTest::event(*osd, other, std::make_shared<PGPeeringEvent>(now(), now(), NullEvt(), true,
                                                                 new PGCreateInfo(other, now(), history(now()), PastIntervals(), false)));
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(other) && osd->find_pg(other)->ps().is_clean(); }));
    co_await add_object(other);
    co_await r.sleep_for(20ms);
  }, {}, [&]() -> rt::Task<void> {
    co_await damage(Damage::kInfo);
    OsdTest::load_pgs(*osd);
    EXPECT_TRUE(osd->find_pg(other));
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(other.pool()); });
    co_await r.sleep_for(1500ms);
    EXPECT_EQ(objects(other.pool()), 1u);
    EXPECT_EQ(objects(pg.pool()), 1u);
    EXPECT_FALSE(OsdTest::may_boot(*osd));
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    EXPECT_TRUE(co_await until([&] { return objects(other.pool()) == 0 && objects(pg.pool()) == 0 && !osd->find_pg(other); }));
  });
}

// A deleted pool's leftovers stay as well, as long as another PG is not loaded.
TEST_F(UnloadedPgTest, NoPoolIsPurgedMeanwhile) {
  const int64_t gone = 5;
  run([&]() -> rt::Task<void> {
    co_await has_the_pg();
    co_await add_object(spg_t(pg_t(0, gone)), true);
    change({}, 0, [&](OSDMap::Incremental& i) { i.new_pool_max = gone; });  // it was there once
  }, {}, [&]() -> rt::Task<void> {
    co_await damage(Damage::kLog);
    OsdTest::load_pgs(*osd);
    co_await r.sleep_for(500ms);
    EXPECT_EQ(objects(gone), 1u);
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
    EXPECT_TRUE(co_await until([&] { return objects(gone) == 0; }));
  });
}

// With an OSD of two cores, which have the map and have yet to load their PGs.
class UnloadedCoresTest : public UnloadedPgTest {
 protected:
  void run_two(std::function<rt::Task<void>(OsdShared&, std::vector<std::unique_ptr<Osd>>&)> f) {
    run([&]() -> rt::Task<void> {
      OsdConfig cfg;
      cfg.whoami = 0;
      cfg.public_addrs = address(0);
      TempFile two;
      cfg.store_path = two.path();
      cfg.store_opts = {.durability = store::Durability::kLab, .log_size = log_size};
      EXPECT_EQ(co_await store::Store::mkfs(cfg.store_path, 2 * store_size, cfg.store_opts, 2), 0);
      auto shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 2);
      shared->mon = std::make_unique<MonSession>(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {});
      std::vector<std::unique_ptr<Osd>> cores;
      for (unsigned i : {0, 1}) shared->shards[i] = cores.emplace_back(std::make_unique<Osd>(*shared, i, r)).get();
      for (auto& c : cores) {
        std::string err;
        EXPECT_EQ(co_await c->mount(&err), 0) << err;
        c->start();
      }
      for (auto& c : cores) OsdTest::apply(*c, map);
      co_await f(*shared, cores);
      for (auto& c : cores) co_await c->stop();
      co_await r.sleep_for(150ms);
      more_cores.push_back(std::move(cores[1]));
      gone.emplace_back(std::move(shared), std::move(cores[0]));
    });
  }
};

// The PG is in the store of a core that is not the one asked for it: that one knows, too.
TEST_F(UnloadedCoresTest, InTheStoreOfAnotherCore) {
  run_two([&](OsdShared& both, std::vector<std::unique_ptr<Osd>>& cores) -> rt::Task<void> {
    OsdShared* shared = &both;
    const unsigned its = shared->shard_of(pg), found = 1 - its;
    store::Txn t;
    t.create_collection(coll_t(pg), 0);
    ceph::bufferlist b;
    encode(pg_info_t(pg), b);
    t.omap_setkeys(meta(), {{std::string(info_key), b}});
    EXPECT_EQ(co_await cores[found]->store().commit(std::move(t)), 0);
    // It does not boot before the last core has its PGs, either.
    EXPECT_FALSE(OsdTest::may_boot(*cores[0]));
    OsdTest::load_pgs(*cores[its]);
    EXPECT_FALSE(OsdTest::may_boot(*cores[0]));
    OsdTest::load_pgs(*cores[found]);
    EXPECT_FALSE(OsdTest::may_boot(*cores[0]));
    const auto said = OsdTest::cluster_log(*cores[0]);
    EXPECT_EQ(said.size(), 1u);
    if (!said.empty())
      EXPECT_NE(said[0].find("in the store of core " + std::to_string(found) + ", not of core " + std::to_string(its)),
                std::string::npos) << said[0];
    for (auto& c : cores) {
      OsdTest::event(*c, pg, asks(pg_query_t::INFO));
      OsdTest::event(*c, pg, creates());
    }
    co_await r.sleep_for(50ms);
    for (auto& c : cores) {
      EXPECT_EQ(c->peers().held(1), 0u);
      EXPECT_FALSE(c->find_pg(pg));
    }
    shared->not_loaded.remove(found, pg);  // (all are loaded, and none is missing)
    EXPECT_TRUE(OsdTest::may_boot(*cores[0]));
  });
}

// Many of them: some lines, and how many more there are.
TEST_F(UnloadedPgTest, ManyAreNotALineEach) {
  for (int n : {10, 11, 40}) {
    run([&]() -> rt::Task<void> {
      change_and_apply({0}, 0);
      store::Txn t;
      for (int i = 0; i < n; ++i) {
        const spg_t p(pg_t(i, pg.pool()));
        t.create_collection(coll_t(p), 6);
        ceph::bufferlist b;
        b.append("bad");
        t.omap_setkeys(p.make_pgmeta_oid().hobj, {{std::string(info_key), b}});
      }
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      OsdTest::load_pgs(*osd);
      const auto said = OsdTest::cluster_log(*osd);
      EXPECT_EQ(said.size(), 10u) << n;
      if (said.empty()) co_return;
      const std::string more = "; and " + std::to_string(n - 10) + " more";
      EXPECT_EQ(said.back().find(more) != std::string::npos, n > 10) << said.back();
    });
  }
}

// The lines are for the OSD, not for each core: the cluster log takes only so many at once.
TEST_F(UnloadedCoresTest, ManyOnSeveralCoresAreNotMoreLines) {
  run_two([&](OsdShared& shared, std::vector<std::unique_ptr<Osd>>& cores) -> rt::Task<void> {
    std::vector<int> n(2);
    for (unsigned c : {0, 1}) {
      store::Txn t;
      for (int i = 0; n[c] < 11; ++i) {
        const spg_t p(pg_t(i, pg.pool()));
        if (shared.shard_of(p) != c) continue;
        t.create_collection(coll_t(p), 6);
        ++n[c];
      }
      EXPECT_EQ(co_await cores[c]->store().commit(std::move(t)), 0);
    }
    OsdTest::load_pgs(*cores[1]);
    EXPECT_TRUE(OsdTest::cluster_log(*cores[0]).empty());
    OsdTest::load_pgs(*cores[0]);
    const auto said = OsdTest::cluster_log(*cores[0]);
    EXPECT_EQ(said.size(), 10u);
    if (!said.empty()) EXPECT_NE(said.back().find("; and 12 more"), std::string::npos) << said.back();
  });
}

// What a removal by an older build could leave: the info written once more after its end (#114). (Seen with #114's
// two lines in PG::advance_map() and activate_map() taken out, and 60 maps at the end of a removal: _epoch and _info, with
// last_backfill at its least, and nothing else.) It is no PG, and
// the OSD boots. Anything more, or less, is a damaged PG.
enum class Rest { kExact, kBiginfo, kBackfilled, kLogEntry, kInfover, kNoEpoch, kBadInfo, kBadBiginfo, kOtherPg, kObject, kClone, kTemp, kObjectBeside };
class LeftOverTest : public UnloadedPgTest, public ::testing::WithParamInterface<Rest> {
 protected:
  LeftOverTest() { old_store = true; }
  rt::Task<void> leaves(Rest how) {
    auto kv = kept();
    pg_info_t info;
    ceph::bufferlist b, entry;
    b.append(kv[std::string(info_key)]);
    auto p = b.cbegin();
    decode(info, p);
    if (how != Rest::kBackfilled) info.set_last_backfill(hobject_t());
    if (how == Rest::kOtherPg) info.pgid = spg_t(pg_t(1, pg.pool()));
    b.clear();
    encode(info, b);
    if (how == Rest::kBadInfo) b.clear(), b.append("bad");
    store::Txn t;
    t.remove(ghobject_t(meta()));
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    store::Txn n;
    n.omap_setkeys(meta(), {{std::string(info_key), b}});
    for (auto key : {epoch_key, biginfo_key, infover_key}) {
      if (key == infover_key && how != Rest::kInfover) continue;
      if (key == biginfo_key && how != Rest::kBiginfo && how != Rest::kBadBiginfo) continue;
      if (key == epoch_key && how == Rest::kNoEpoch) continue;
      ceph::bufferlist v;
      v.append(key == biginfo_key && how == Rest::kBadBiginfo ? "bad" : kv[std::string(key)]);
      n.omap_setkeys(meta(), {{std::string(key), v}});
    }
    if (how == Rest::kLogEntry) entry.append("x"), n.omap_setkeys(meta(), {{kLogKey, entry}});
    hobject_t o(object_t("o"), "", CEPH_NOSNAP, pg.ps(), pg.pool(), "");
    if (how == Rest::kClone) o.snap = 4;
    if (how == Rest::kTemp) o = o.make_temp_hobject("t");
    if (how == Rest::kObjectBeside) o.set_hash(pg.ps() + 1);
    if (how >= Rest::kObject) n.touch(ghobject_t(o));
    EXPECT_EQ(co_await osd->store().commit(std::move(n)), 0);
  }
};
INSTANTIATE_TEST_SUITE_P(Of, LeftOverTest,
                         ::testing::Values(Rest::kExact, Rest::kBiginfo, Rest::kBackfilled, Rest::kLogEntry, Rest::kInfover, Rest::kNoEpoch,
                                           Rest::kBadInfo, Rest::kBadBiginfo, Rest::kOtherPg, Rest::kObject, Rest::kClone, Rest::kTemp, Rest::kObjectBeside));
TEST_P(LeftOverTest, IsNoPgOnlyIfItIsExactlyThat) {
  const bool none = GetParam() == Rest::kExact || GetParam() == Rest::kBiginfo || GetParam() == Rest::kObjectBeside;  // (that is another PG's)
  run([&]() -> rt::Task<void> { co_await has_the_pg(); }, {}, [&]() -> rt::Task<void> {
    co_await leaves(GetParam());
    const auto there = kept();
    OsdTest::load_pgs(*osd);
    EXPECT_FALSE(osd->find_pg(pg));
    EXPECT_EQ(OsdTest::may_boot(*osd), none);
    EXPECT_EQ(OsdTest::cluster_log(*osd).size(), none ? 0u : 1u);
    co_await is_asked(none);
    EXPECT_TRUE(kept() == there);
    create();
    if (none) EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    else co_await r.sleep_for(50ms);
    EXPECT_EQ(osd->find_pg(pg) != nullptr, none);
  });
}

// A PG that is really not there: said to be empty, as before, also after it was removed.
TEST_F(UnloadedPgTest, OneThatIsNotThereIsEmpty) {
  run([&]() -> rt::Task<void> {
    OsdTest::load_pgs(*osd);
    co_await is_asked(true);
    co_await removal_ends();
    co_await erased();
    EXPECT_FALSE(osd->find_pg(pg));
    co_await is_asked(true);
    co_await has_the_pg();  // and it can be made again
    change_and_apply({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); }));
    co_await is_asked(false);  // its pool is deleted: no answer
  });
}

// ---- orders to remove a copy

// A second order while the first is carried out, at each step of that.
TEST_F(RemovalTest, OrderedTwice) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    change_and_apply({1}, 1);
    int orders = 0;
    // As long as it takes: it waits for the disk twice. (All that come after its last
    // transaction has begun are kept until that is done: not too many.)
    for (const auto end = rt::Clock::now() + 60s; osd->find_pg(pg) && rt::Clock::now() < end; ++orders) {
      OsdTest::remove(*osd, pg, 1, now());
      if (orders < 10000) co_await r.yield_idle(0ms);
      else co_await r.sleep_for(100us);
    }
    EXPECT_GT(orders, 2);
    EXPECT_EQ(osd->find_pg(pg), nullptr);
  });
}

// A stray is heard of before the PG is clean, and is down when it gets clean. It
// comes back in the next map, and gets its order then. Once: an older nvosd aborts
// on a second one. But again if it was down after that, as it may not have it.
TEST_F(RemovalTest, AStrayThatWasDownWhenThePgGotClean) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_FALSE(clean());
    OsdTest::event(*osd, pg, notify(1));
    OsdTest::event(*osd, pg, notify(2));
    change_and_apply({0}, 0, [](OSDMap::Incremental& i) { i.new_state[1] = CEPH_OSD_UP; });
    EXPECT_FALSE(clean());
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    EXPECT_EQ(sent_to(2), 1u);  // the one that was up
    EXPECT_EQ(sent_to(1), 0u);
    change_and_apply({0}, 0, [](OSDMap::Incremental& i) { up(i, 1); });
    EXPECT_EQ(sent_to(1), 0u);  // (it has not said that it has a copy)
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_EQ(sent_to(1), 1u);
    change_and_apply({0}, 0);
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_EQ(sent_to(1), 1u);
    OsdTest::event(*osd, pg, notify(2));
    EXPECT_EQ(sent_to(2), 1u);
    for (int o : {1, 2}) {
      change_and_apply({0}, 0, [o](OSDMap::Incremental& i) { i.new_state[o] = CEPH_OSD_UP; });
      change_and_apply({0}, 0, [o](OSDMap::Incremental& i) { up(i, o); });
      const size_t before = sent_to(o);  // (what waited went with the connection)
      OsdTest::event(*osd, pg, notify(o));
      EXPECT_EQ(sent_to(o), before + 1);
    }
  });
}

// An OSD that starts says what it has with the last map of its store, in which it
// can be down: an order would not reach it then. It gets it when it is up.
TEST_F(RemovalTest, AStrayThatSpeaksBeforeItIsUp) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    OsdTest::event(*osd, pg, notify(1));
    change_and_apply({0}, 0, [](OSDMap::Incremental& i) { i.new_state[1] = CEPH_OSD_UP; });
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_EQ(sent_to(1), 0u);
    change_and_apply({0}, 0, [](OSDMap::Incremental& i) { up(i, 1); });
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_EQ(sent_to(1), 1u);
  });
}

// The store is full to the brim, more than an OSD lets it get, with the PG's own
// objects: the order goes through all the same, and gives the space back. In
// batches as by default, of one, and as large as they can be; large objects, and
// thousands of small ones, each in another place of the index.
class RemovalFullTest : public RemovalTest, public ::testing::WithParamInterface<std::pair<int, int>> {};
INSTANTIATE_TEST_SUITE_P(BatchAndLargest, RemovalFullTest,
                         ::testing::Values(std::pair(1, 256 << 10), std::pair(30, 256 << 10), std::pair(1000, 256 << 10),
                                           std::pair(30, 4096), std::pair(1000, 4096)));
TEST_P(RemovalFullTest, GoesThrough) {
  g_ctx->_conf.set_val_or_die("osd_target_transaction_size", std::to_string(GetParam().first));
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    auto& s = osd->store();
    const unsigned pgs = 1 << pg.pgid.get_split_bits(map->get_pg_num(pg.pool()));
    int n = 0;
    // Data and omap, large ones first; then what still fits.
    for (int size : {256 << 10, 32 << 10, 4096, 100})
      for (; size <= GetParam().second; ++n) {
        const hobject_t o(object_t("o" + std::to_string(n)), "", CEPH_NOSNAP, pg.ps() + n * 7919 * pgs, pg.pool(), "");
        ceph::bufferlist v;
        v.append(std::string(size, 'v'));
        store::Txn t;
        if (n % 2) t.write(ghobject_t(o), 0, v);
        else t.omap_setkeys(ghobject_t(o), {{"k", v}});
        if (co_await s.commit(std::move(t)) != 0) break;
      }
    EXPECT_GT(s.fullness(), 0.97);
    store::Need w;
    w.blocks = 1;
    w.keys = 2;
    EXPECT_FALSE(s.has_room(w));
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); }));
    int left = 0;
    hobject_t next;
    for (auto& o : s.list_range(hobject_t(), hobject_t::get_max(), 100000, &next)) left += o.pool == int64_t(pg.pool());
    EXPECT_EQ(left, 0);
    co_await s.checkpoint();
    std::cout << n << " objects removed; " << s.fullness() << " full after" << std::endl;
    EXPECT_LT(s.fullness(), 0.3);
    EXPECT_EQ(co_await s.admit(w), 0);
  });
  g_ctx->_conf.set_val_or_die("osd_target_transaction_size", "30");
}

// A step of a removal that is larger than what there is room for, as others have filled the
// store since: it goes in with fewer objects, and nothing stops. The next step takes more.
TEST_F(RemovalTest, AStepThatFindsNoRoomIsHalved) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    auto& s = osd->store();
    auto name = [&](int i) { return ghobject_t(hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, uint32_t(i) * 7919 * 65537, 77, "")); };
    int n = 0;
    for (const int size : {4000, 100})
      for (;; ++n) {
        store::Txn t;
        ceph::bufferlist v;
        v.append(std::string(size, 'v'));
        t.omap_setkeys(name(n), {{"k", v}});
        if (co_await s.commit(std::move(t)) != 0) break;
      }
    for (int left = n; left > 0;) {
      store::Txn t;
      const int k = std::min(left, 1000);
      for (int i = left - k; i < left; ++i) t.remove(name(i));
      if (left == n) EXPECT_FALSE(s.commit_has_room(co_await s.need(t))) << "this tests nothing";
      EXPECT_EQ(co_await OsdTest::remove_from_full(*osd, pg, std::move(t)), 0);
      EXPECT_EQ(s.lookup(name(left - k)), nullptr);
      if (left == n) EXPECT_NE(s.lookup(name(left - 1)), nullptr) << "all at once";
      if (testing::Test::HasFailure()) co_return;
      int there = 0;  // what was left of the step
      for (int i = left - k; i < left; ++i)
        if (s.lookup(name(i))) ++there;
      EXPECT_LT(there, k);
      store::Txn rest;
      for (int i = left - k; i < left; ++i)
        if (s.lookup(name(i))) rest.remove(name(i));
      while (rest.removals() > 0) {
        EXPECT_EQ(co_await OsdTest::remove_from_full(*osd, pg, rest), 0);
        rest = store::Txn();
        for (int i = left - k; i < left; ++i)
          if (s.lookup(name(i))) rest.remove(name(i));
      }
      left -= k;
    }
    co_await s.checkpoint();
    EXPECT_LT(s.fullness(), 0.3);
    EXPECT_EQ(s.failure(), "");
  });
}

// What a write needs is looked up in the index only on a store that is nearly full.
TEST_F(RemovalTest, WithPlentyOfRoomNothingIsLookedUp) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    for (int i = 0; i < 100; ++i)
      co_await OsdTest::asks_for_room(*osd, pg, hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, pg.ps(), pg.pool(), ""));
    EXPECT_EQ(osd->store().stats().needs, 0u);
  });
}

// What is left of a deleted pool fills the store to the brim, as with a build that let it:
// it goes at the start, which nobody else could make room for. Another pool's objects stay.
class PurgeFullTest : public RemovalTest, public ::testing::WithParamInterface<std::pair<int, int>> {};
INSTANTIATE_TEST_SUITE_P(BatchAndLargest, PurgeFullTest,
                         ::testing::Values(std::pair(30, 256 << 10), std::pair(1000, 256 << 10), std::pair(30, 4096),
                                           std::pair(1000, 4096)));
TEST_P(PurgeFullTest, GoesThrough) {
  g_ctx->_conf.set_val_or_die("osd_target_transaction_size", std::to_string(GetParam().first));
  run([&]() -> rt::Task<void> {
    auto& s = osd->store();
    const int64_t gone_pool = 77;
    auto name = [](int n, int64_t pool) {
      return hobject_t(object_t("o" + std::to_string(n)), "", CEPH_NOSNAP, n * 7919 * 65537u, pool, "");
    };
    int n = 0, others = 0;
    for (; others < 20; ++others) {
      store::Txn t;
      t.touch(ghobject_t(name(others, others % 2 ? gone_pool - 1 : gone_pool + 1)));
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    }
    for (int size : {256 << 10, 32 << 10, 4096, 100})
      for (; size <= GetParam().second; ++n) {
        ceph::bufferlist v;
        v.append(std::string(size, 'v'));
        store::Txn t;
        if (n % 2) t.write(ghobject_t(name(n, gone_pool)), 0, v);
        else t.omap_setkeys(ghobject_t(name(n, gone_pool)), {{"k", v}});
        if (co_await s.commit(std::move(t)) != 0) break;
      }
    EXPECT_GT(s.fullness(), 0.97);
    co_await OsdTest::purge(*osd, gone_pool);
    int left = 0, kept = 0;
    hobject_t next;
    for (auto& o : s.list_range(hobject_t(), hobject_t::get_max(), 1000000, &next)) {
      left += o.pool == gone_pool;
      kept += o.pool == gone_pool - 1 || o.pool == gone_pool + 1;
    }
    EXPECT_EQ(left, 0) << "of " << n;
    EXPECT_EQ(kept, others);
    EXPECT_LT(s.fullness(), 0.3);
  });
  g_ctx->_conf.set_val_or_die("osd_target_transaction_size", "30");
}

// Commits find no room although it looked as if there were: fewer at once, down to one. If not
// even one goes, again later, until there is room; or the OSD stops, or the store fails.
struct RefusingStore {
  store::Store& s;
  std::function<int(size_t)> refuses;  // of so many objects: 0 or -errno
  std::vector<size_t> tried = {};
  size_t listed = 0;
  size_t removals_that_fit(size_t n) const { return s.removals_that_fit(n); }
  rt::Task<std::vector<hobject_t>> list(hobject_t b, hobject_t e, uint32_t max, hobject_t* next) {
    auto v = co_await s.list(b, e, max, next);
    listed = v.size();
    co_return v;
  }
  rt::Task<int> commit(store::Txn t) {
    tried.push_back(listed);
    if (int r = refuses(listed); r < 0) co_return r;
    co_return co_await s.commit(std::move(t));
  }
};
TEST_F(RemovalTest, APurgeWithoutRoom) {
  run([&]() -> rt::Task<void> {
    auto& s = osd->store();
    const hobject_t begin(object_t(), "", 0, 0, 77, ""), end(object_t(), "", 0, 0, 78, "");
    auto make = [&](int n) -> rt::Task<void> {
      store::Txn t;
      for (int i = 0; i < n; ++i)
        t.touch(ghobject_t(hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, i * 7919, 77, "")));
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    };
    int slept = 0, said = 0;
    bool stop = false;
    Purge how;
    how.most = 8;
    how.stopping = [&] { return stop; };
    how.sleep = [&](std::chrono::milliseconds d) -> rt::Task<void> {
      EXPECT_EQ(d, how.pause);
      ++slept;
      co_return;
    };
    how.say = [&](const std::string&) { ++said; };
    using Sizes = std::vector<size_t>;
    uint64_t removed = 0;
    {  // nothing to do
      RefusingStore none{s, [](size_t) { return -EIO; }};
      EXPECT_EQ(co_await purge(none, begin, end, how, &removed), 0);
      EXPECT_EQ(none.tried, Sizes());
    }
    {  // room for 3 at most, then for all: it takes more again
      co_await make(20);
      int n = 0;
      RefusingStore some{s, [&](size_t k) { return ++n < 5 && k > 3 ? -ENOSPC : 0; }};
      EXPECT_EQ(co_await purge(some, begin, end, how, &removed), 0);
      EXPECT_EQ(some.tried, (Sizes{8, 4, 2, 4, 2, 4, 8, 4}));
      EXPECT_EQ(removed, 20u);
      EXPECT_EQ(slept, 0);
      EXPECT_EQ(said, 0);
    }
    {  // not even for one, for a while: said once
      co_await make(3);
      removed = 0;
      RefusingStore late{s, [&](size_t) { return slept < 5 ? -ENOSPC : 0; }};
      EXPECT_EQ(co_await purge(late, begin, end, how, &removed), 0);
      EXPECT_EQ(removed, 3u);
      EXPECT_EQ(slept, 5);
      EXPECT_EQ(said, 1);
    }
    {  // the OSD stops meanwhile
      co_await make(3);
      removed = 0;
      how.sleep = [&](std::chrono::milliseconds) -> rt::Task<void> {
        stop = true;
        co_return;
      };
      RefusingStore never{s, [](size_t) { return -ENOSPC; }};
      EXPECT_EQ(co_await purge(never, begin, end, how, &removed), 0);
      EXPECT_EQ(never.tried, (Sizes{3, 1}));
      EXPECT_EQ(removed, 0u);
      stop = false;
    }
    {  // another error ends it
      RefusingStore broken{s, [](size_t) { return -EIO; }};
      EXPECT_EQ(co_await purge(broken, begin, end, how, &removed), -EIO);
      EXPECT_EQ(broken.tried, (Sizes{3}));
    }
  });
}

// With osd_debug_no_purge_strays nobody is told anything, however often it says
// that it has a copy. Without it, from the next time that the PG gets clean.
TEST_F(RemovalTest, NoOrderIfStraysAreToStay) {
  g_ctx->_conf.set_val_or_die("osd_debug_no_purge_strays", "true");
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    EXPECT_EQ(sent_to(1), 0u);
    for (int i = 0; i < 3; ++i) {
      change_and_apply({0}, 0);
      OsdTest::event(*osd, pg, notify(1));
      OsdTest::event(*osd, pg, notify(2));  // heard of when it is clean already
    }
    EXPECT_EQ(sent_to(1), 0u);
    EXPECT_EQ(sent_to(2), 0u);
  });
  g_ctx->_conf.set_val_or_die("osd_debug_no_purge_strays", "false");
}

// "I have no such PG" is an answer, not a copy.
TEST_F(RemovalTest, NoOrderForNothing) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    OsdTest::event(*osd, pg, notify(1));
    EXPECT_TRUE(co_await until([&] { return clean() && sent_to(1) == 1; }));
    pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), pg_info_t(pg), PastIntervals(),
                  PG_FEATURE_CLASSIC_ALL);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(
                                 now(), now(), MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL)));
    EXPECT_EQ(sent_to(1), 1u);
  });
}

// ---- PG logs without room

class LogRoomTest : public RemovalTest {
 protected:
  LogRoomTest() { g_ctx->_conf.set_val_or_die("osd_target_transaction_size", "1"); }  // slow removals
  ~LogRoomTest() { g_ctx->_conf.set_val_or_die("osd_target_transaction_size", "30"); }
  hobject_t mine(int n) {
    const unsigned pgs = 1 << pg.pgid.get_split_bits(map->get_pg_num(pg.pool()));
    return hobject_t(object_t("o" + std::to_string(n)), "", CEPH_NOSNAP, pg.ps() + n * 7919 * pgs, pg.pool(), "");
  }
  // The PG's objects take all there is.
  rt::Task<int> fill() {
    int n = 0;
    for (int size : {1 << 20, 256 << 10, 32 << 10, 4096})
      for (;; ++n) {
        ceph::bufferlist v;
        v.append(std::string(size, 'v'));
        store::Txn t;
        t.write(ghobject_t(mine(n)), 0, v);
        if (co_await osd->store().commit(std::move(t)) != 0) break;
      }
    co_return n;
  }
  static hobject_t logged(epoch_t e, int i, spg_t pg) {
    const std::string name = std::to_string(e) + "_" + std::to_string(i) + "_";
    return hobject_t(object_t(name + std::string(2048 - name.size(), 'n')), "", CEPH_NOSNAP, pg.ps(), pg.pool(), "");
  }
  // osd.1, the primary, starts our backfill from nothing: with its log.
  void log_from_primary(int entries) { log_from_primary(entries, pg); }
  void log_from_primary(int entries, spg_t pg) {
    pg_info_t info(pg);
    info.history = history(now());
    info.history.last_epoch_started = info.last_epoch_started = 1;
    info.last_update = info.last_complete = eversion_t(now(), entries);
    info.set_last_backfill(hobject_t());
    auto m = ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), info, now());
    for (int i = 1; i <= entries; ++i) {
      const hobject_t o = logged(now(), i, pg);
      m->log.log.push_back(pg_log_entry_t(pg_log_entry_t::MODIFY, o, eversion_t(now(), i), eversion_t(), i,
                                          osd_reqid_t(entity_name_t::CLIENT(1), 0, i), utime_t(), 0));
    }
    m->log.head = info.last_update;
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(
                                 now(), now(), MLogRec(pg_shard_t(1), m.get()), true,
                                 new PGCreateInfo(pg, now(), history(now()), PastIntervals(), false)));
  }
  size_t entries_on_disk() {
    auto on = osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()));
    size_t n = 0;
    if (on)
      for (auto& [k, v] : osd->store().omap_all(*on)) n += k[0] >= '0' && k[0] <= '9';
    return n;
  }
  ceph::bufferlist on_disk(std::string_view key) {
    ceph::bufferlist b;
    if (auto on = osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()))) osd->store().omap_get(*on, std::string(key), &b);
    return b;
  }
  epoch_t epoch_on_disk() {
    epoch_t e = 0;
    const auto b = on_disk(epoch_key);
    if (b.length()) {
      auto p = b.cbegin();
      decode(e, p);
    }
    return e;
  }
  pg_info_t info_on_disk() {
    pg_info_t i;
    const auto b = on_disk(info_key);
    if (b.length()) {
      auto p = b.cbegin();
      decode(i, p);
    }
    return i;
  }
  size_t entries_in_memory() { return osd->find_pg(pg)->ps().get_pg_log().get_log().log.size(); }
  bool removing() { return osd->find_pg(pg) && osd->find_pg(pg)->ps().is_deleting(); }
};

// The log waits, the PG is to be removed: the log on the disk goes. Then the PG is
// ours again before it is gone, and goes on with the log that it has in memory. So
// all of it must be on the disk again.
TEST_F(LogRoomTest, ANewIntervalEndsTheRemoval) {
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    EXPECT_GT(co_await fill(), 40);
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_EQ(entries_on_disk(), 50u);
    EXPECT_EQ(entries_in_memory(), 1000u);
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 0; })) << state();
    EXPECT_TRUE(removing()) << state();
    EXPECT_TRUE(co_await until([&] { return !OsdTest::log_waits(*osd); }));
    // (Some way on: the log takes room.)
    EXPECT_TRUE(co_await until([&] { return osd->store().fullness() < 0.7; })) << osd->store().fullness();
    EXPECT_TRUE(removing()) << state() << ": this tests nothing";
    change_and_apply({1, 0}, 1);
    EXPECT_FALSE(removing()) << state();
    EXPECT_EQ(entries_in_memory(), 1000u);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 1000; })) << entries_on_disk() << " " << state();
  });
}

// #166: a log waits, and then there is room for it. A full osdmap that is due just then is put
// off: the log has 2 minutes, the map can go in at any time.
TEST_F(LogRoomTest, AFullMapLeavesALogItsRoom) {
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    const int n = co_await fill();
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_TRUE(OsdTest::stores_our_maps(*osd));
    // Room comes, 1 MiB at a time, and each time a map is due that is larger than that.
    ceph::bufferlist map;
    map.append(std::string(3 << 20, 'm'));
    int stored = 0, waited = 0;
    epoch_t e = 1000;
    for (int i = 0; i < n && entries_on_disk() != 1000; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      co_await osd->store().checkpoint();
      if (OsdTest::log_waits(*osd)) {
        ++waited;
        const int r = co_await OsdTest::store_full(*osd, ++e, map);
        EXPECT_GE(r, 0);
        stored += r;
      }
      co_await r.sleep_for(120ms);
    }
    EXPECT_GT(waited, 1) << "this tests nothing";
    EXPECT_EQ(stored, 0) << "maps took the room that the log waits for";
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 1000; }, 20s)) << entries_on_disk() << " " << state();
    EXPECT_TRUE(co_await until([&] { return !OsdTest::log_waits(*osd); }));
    // The next time it goes in.
    for (int i = 0; i < n; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
    co_await osd->store().checkpoint();
    EXPECT_EQ(co_await OsdTest::store_full(*osd, ++e, map), 1);
  });
}

// A new interval ends the removal, and the PG is not on this OSD in that one either. Its log
// is of no use here: it is not written, does not wait for room, and does not stop the OSD.
// Once the PG is ours again, all of it is there.
TEST_F(LogRoomTest, AnIntervalWithoutUsWritesNoLog) {
  int stops = 0;
  configure = [&](OsdConfig& c) {
    c.log_wait = 700ms;
    c.on_stop_short = [&] { ++stops; };
  };
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    const int n = co_await fill();
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 0; })) << state();
    EXPECT_TRUE(removing()) << state() << ": this tests nothing";
    for (int primary : {2, 1, 2}) {  // (before there is room for it)
      change_and_apply({primary}, primary);
      EXPECT_FALSE(removing()) << state();
      co_await r.sleep_for(400ms);
      EXPECT_FALSE(OsdTest::log_waits(*osd)) << state();
      EXPECT_EQ(entries_on_disk(), 0u);
      EXPECT_EQ(info_on_disk().log_tail, info_on_disk().last_update);
      EXPECT_EQ(info_on_disk().last_backfill, hobject_t());
    }
    EXPECT_EQ(stops, 0) << "for a log that nobody needs";
    for (int i = 0; i < n; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
    change_and_apply({1, 0}, 1);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 1000; })) << entries_on_disk() << " " << state();
    EXPECT_LT(info_on_disk().log_tail, info_on_disk().last_update);
    EXPECT_EQ(stops, 0);
  });
}

// The usual end: nothing of the PG is left, neither of a log that one record takes, nor
// of a larger one. (The log in memory is still there when the PG's object goes.)
class DroppedLogTest : public LogRoomTest, public ::testing::WithParamInterface<int> {};
INSTANTIATE_TEST_SUITE_P(StoreLogMiB, DroppedLogTest, ::testing::Values(4, 16));
TEST_P(DroppedLogTest, TheRemovalRunsToItsEnd) {
  log_size = uint64_t(GetParam()) << 20;
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    EXPECT_GT(co_await fill(), 20);
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); })) << state();
    EXPECT_FALSE(osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()))) << "there again: " << entries_on_disk() << " entries";
  });
}

// Many maps come while the copy goes, so its info is written again. It must not say
// that the disk has a log which is not there: after a crash the PG would be taken
// for one that knows what it misses.
TEST_F(LogRoomTest, TheInfoDuringTheRemovalHasNoLog) {
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    EXPECT_GT(co_await fill(), 40);
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 0; })) << state();
    const epoch_t before = epoch_on_disk();
    for (int i = 0; i < 60; ++i) change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return epoch_on_disk() > before; })) << "the info was not written: this tests nothing";
    EXPECT_TRUE(removing()) << state() << ": this tests nothing";
    const pg_info_t i = info_on_disk();
    EXPECT_EQ(i.last_update.version, 1000u);
    EXPECT_EQ(i.log_tail, i.last_update);
    EXPECT_EQ(i.last_backfill, hobject_t());
    EXPECT_EQ(entries_on_disk(), 0u);
  });
}

// Clients have filled the store as far as they may, and shares are out. A log that fits in what
// they leave free waits for the shares to run out, not for its 2 minutes, and the OSD does
// not say that it is full. Clients go on after it.
TEST_F(LogRoomTest, OnAStoreThatClientsHaveFilled) {
  constexpr int log_entries = 1400;
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    const spg_t other(pg_t(1, pg.pool()));  // whose primary has the shares
    change_and_apply({1, 0}, 1, [&](OSDMap::Incremental& i) {
      i.new_pg_upmap[other.pgid] = {2, 0};
      i.new_primary_temp[other.pgid] = 2;
    });
    log_from_primary(5, other);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50 && osd->find_pg(other); })) << state();
    int32_t got = 0;
    for (int n = 0;; ++n) {
      store::Txn t;
      ceph::bufferlist v;
      v.append(std::string(1 << 20, 'v'));
      t.write(ghobject_t(mine(n)), 0, v);
      store::Need need = co_await osd->store().need(t);
      got = std::max(got, OsdTest::room_result(*osd, other));  // (the last share is what it goes by)
      if (co_await osd->store().admit(beside(need, OsdTest::leave_free(*osd))) != 0) break;
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
    EXPECT_GT(got, 1);
    if (!OsdTest::promised(*osd)) ADD_FAILURE() << "this tests nothing";
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    const auto t0 = rt::Clock::now();
    log_from_primary(log_entries);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state() << " " << entries_on_disk();
    EXPECT_EQ(OsdTest::room_result(*osd, other), 1) << "a new share, which keeps the log out";
    EXPECT_GT(OsdTest::promised(*osd), 0u) << "forgot what may be on its way";
    bool full = false;
    while (OsdTest::log_waits(*osd) && rt::Clock::now() - t0 < 20s) {
      full |= OsdTest::says_full(*osd);
      co_await r.sleep_for(10ms);
    }
    std::cerr << "the log was in after " << std::chrono::duration<double>(rt::Clock::now() - t0).count() << " s\n";
    EXPECT_LT(rt::Clock::now() - t0, 8s);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == size_t(log_entries); })) << entries_on_disk();
    EXPECT_FALSE(full);
  });
}

// A log waits: the primaries of the core's other PGs hear at once that it is full, also one that
// has written nothing for long and would send a write by an old share. Once, not for each log. And
// (kBackfill) that of a PG whose backfill target we are: up, not acting, and it sends its writes here.
class TellsTest : public LogRoomTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(Backfill, TellsTest, ::testing::Bool());
TEST_P(TellsTest, ALogThatWaitsTellsThePrimaries) {
  const bool backfill = GetParam();
  run([&]() -> rt::Task<void> {
    // (The pool has three PGs: the last is our own, or the one that is backfilled.)
    const spg_t other(pg_t(1, pg.pool())), third(pg_t(2, pg.pool()));
    change_and_apply({1, 0}, 1, [&](OSDMap::Incremental& i) {
      i.new_pg_upmap[other.pgid] = {2, 0};
      i.new_primary_temp[other.pgid] = 2;
      i.new_pg_upmap[third.pgid] = {0, 2};
      i.new_primary_temp[third.pgid] = backfill ? 2 : 0;
      if (backfill) i.new_pg_temp[third.pgid] = mempool::osdmap::vector<int32_t>{2};
    });
    log_from_primary(5, other);
    if (backfill) {
      log_from_primary(5, third);
      const bool there = co_await until([&] { return osd->find_pg(third) != nullptr; });
      EXPECT_TRUE(there);
      if (!there) co_return;
      const auto& ps = osd->find_pg(third)->ps();
      EXPECT_TRUE(ps.is_up(pg_shard_t(0)) && !ps.is_acting(pg_shard_t(0))) << "this tests nothing";
    }
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50 && osd->find_pg(other); })) << state();
    EXPECT_GT(OsdTest::room_result(*osd, other), 1);
    co_await fill();
    co_await r.sleep_for(50ms);
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    co_await r.sleep_for(50ms);
    const size_t before = sent_to(2);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_TRUE(co_await until([&] { return sent_to(2) >= before + 1 + backfill; })) << "it would send its write";
    co_await r.sleep_for(300ms);  // (tried again meanwhile)
    EXPECT_EQ(sent_to(2), before + 1 + backfill);
    EXPECT_EQ(OsdTest::room_result(*osd, other), 1);
  });
}

// What a primary is told, and that a PG log is why it is so little: while one is written, and while
// one waits. Not without one, also if there is no room.
// More PGs than the store has room for a write from each: what their primaries may still send is more
// than all of it, and nobody can tell them that it is full. The log goes in all the same, after some
// seconds, and the OSD says why, once.
TEST_F(LogRoomTest, SharesOfMoreThanTheStore) {
  store_size = 256 << 20;
  ::testing::internal::CaptureStderr();
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    for (int entries : {500, 700}) {
      OsdTest::promise(*osd, 300);
      co_await r.sleep_for(5500ms);
      EXPECT_EQ(OsdTest::log_leaves(*osd), 300 * kPeerWrite) << "forgot them";
      change_and_apply({1}, 1);
      change_and_apply({1, 0}, 1);
      const auto t0 = rt::Clock::now();
      log_from_primary(entries);
      EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
      EXPECT_TRUE(co_await until([&] { return entries_on_disk() == size_t(entries); }, 20s)) << entries_on_disk();
      EXPECT_LT(rt::Clock::now() - t0, 10s);
      EXPECT_FALSE(OsdTest::log_waits(*osd));
    }
  });
  const std::string said = ::testing::internal::GetCapturedStderr(), what = "more than the store of";
  const auto at = said.find(what);
  EXPECT_NE(at, std::string::npos) << said;
  EXPECT_EQ(said.find(what, at + 1), std::string::npos) << "once is enough";
}

TEST_F(LogRoomTest, SaysThatALogTakesTheRoom) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    struct Told {
      uint64_t room = 0;
      bool log = false;
    };
    auto told = [&] {
      auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(1), pg, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(),
                                             now(), 0, eversion_t());
      auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(0), 0, now(), now(), CEPH_OSD_FLAG_ONDISK);
      osd->find_pg(pg)->set_room(*m);
      EXPECT_TRUE(m->ack_type & CEPH_OSD_FLAG_ONDISK);
      Told t;
      EXPECT_TRUE(room_from_result(m->result, &t.room));
      t.log = m->ack_type & net::kRepBehindLog;
      return t;
    };
    co_await r.sleep_for(10ms);  // (the end of a log counts for a moment, also with room)
    const Told usual = told();
    EXPECT_GT(usual.room, kPeerWrite);
    EXPECT_FALSE(usual.log);
    {
      store::Store::StagedLeft log(osd->store());
      log.set(40 << 20);
      EXPECT_LT(told().room, usual.room);
      EXPECT_GT(told().room, 0u);
      EXPECT_TRUE(told().log);
      log.set(250 << 20);
      EXPECT_EQ(told().room, 0u);
      EXPECT_TRUE(told().log);
    }
    co_await r.sleep_for(10ms);
    EXPECT_FALSE(told().log);
    const int n = co_await fill();
    EXPECT_EQ(told().room, 0u);
    EXPECT_FALSE(told().log) << "full, and not for a log";
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    // Room again, but the log waits for more.
    for (int i = 0; i < n && told().room < 1 << 20; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
    EXPECT_GT(told().room, 0u);
    co_await r.sleep_for(50ms);
    EXPECT_FALSE(told().log);
    log_from_primary(14000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_EQ(told().room, 0u);
    EXPECT_TRUE(told().log);
  });
}

// A log goes in on a store that is some 95 % full, and until the next checkpoint the store looks
// full. A write that gets an answer (FULL_FORCE) comes right then, and another one has waited
// for the log at a primary whose replica we are: neither gets ENOSPC. That has an end by itself.
// (One transaction: a log that takes several goes in only with more room than that, or waits.)
TEST_F(LogRoomTest, AfterALogNoWriteIsRefused) {
  constexpr int entries = 1500, removed = 11;
  store_size = 256 << 20;
  log_size = 64 << 20;
  run([&]() -> rt::Task<void> {
    spg_t other(pg_t(1, pg.pool()));
    change_and_apply({1, 0}, 1, [&](OSDMap::Incremental& i) {
      i.new_pg_upmap[other.pgid] = {0};
      i.new_primary_temp[other.pgid] = 0;
    });
    OsdTest::event(*osd, other, std::make_shared<PGPeeringEvent>(
                                    now(), now(), NullEvt(), true,
                                    new PGCreateInfo(other, now(), history(now()), PastIntervals(), false)));
    log_from_primary(entries);
    EXPECT_TRUE(co_await until([&] {
      return entries_on_disk() == size_t(entries) && osd->find_pg(other) && osd->find_pg(other)->ps().is_active();
    }));
    const int n = co_await fill();
    for (int i = 0; i < std::min(n, removed); ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
    co_await osd->store().checkpoint();
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    co_await r.sleep_for(50ms);
    co_await osd->store().checkpoint();
    const double before = osd->store().fullness();
    // What the primary hears, each time it asks.
    PeerRoom<int> at_primary;
    auto hears = [&] {
      auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(1), pg, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(),
                                             now(), 0, eversion_t());
      auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(0), 0, now(), now(), CEPH_OSD_FLAG_ONDISK);
      osd->find_pg(pg)->set_room(*m);
      const auto t = rt::Clock::now();
      at_primary.told(1, m->result, t, m->ack_type & net::kRepBehindLog);
      return at_primary.check(1, 8192, false, false, t, 1s);
    };
    auto newest = [&] {  // the new log is in: its names have this epoch
      auto on = osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()));
      ceph::bufferlist b;
      return on && osd->store().omap_get(*on, eversion_t(now(), entries).get_key_name(), &b);
    };
    log_from_primary(entries);
    bool waited = false;
    for (const auto t0 = rt::Clock::now(); !newest() && !waited && rt::Clock::now() - t0 < 10s;) {
      waited = OsdTest::log_waits(*osd);
      co_await r.sleep_for(200us);
    }
    const double after = osd->store().fullness();
    std::cerr << removed << " removed: " << before << " full, then " << after << (waited ? ", the log waits" : "") << "\n";
    EXPECT_FALSE(waited);
    EXPECT_LT(before, 0.97);
    EXPECT_GE(after, 0.97) << "this tests nothing";
    auto conn = client();
    auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("w"), "", CEPH_NOSNAP, 1, pg.pool(), ""), other, now(),
                                        CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_FULL_FORCE, 0);
    m->ops.resize(1);
    m->ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
    m->ops[0].op.extent.length = 4096;
    m->ops[0].indata.append(std::string(4096, 'w'));
    OsdTest::op(*osd, conn, std::move(m));
    using Go = PeerRoom<int>::Go;
    Go go = hears();
    const auto t0 = rt::Clock::now();
    while (go == Go::kBehindLog && rt::Clock::now() - t0 < 10s) {
      co_await r.sleep_for(1ms);
      go = hears();
    }
    EXPECT_EQ(go, Go::kYes) << "refused for the log";
    EXPECT_LT(rt::Clock::now() - t0, 3s);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 1; }, 5s));
    EXPECT_TRUE(osd->store().lookup(ghobject_t(hobject_t(object_t("w"), "", CEPH_NOSNAP, 1, pg.pool(), "")))) << "refused";
    EXPECT_TRUE(co_await until([&] { return !osd->store().log_settles(); }, 3s)) << "for ever";
    conn.reset();
  });
}

// A log leaves room for the one write that each idle primary may still send. (staged_test has
// what comes of it.) Until that hears "full", or its interval is over.
TEST_F(LogRoomTest, ALogLeavesRoomForIdlePrimaries) {
  run([&]() -> rt::Task<void> {
    const spg_t other(pg_t(1, pg.pool()));
    auto on = [&](std::vector<int> osds) {
      return [&, osds](OSDMap::Incremental& i) {
        i.new_pg_upmap[other.pgid] = mempool::osdmap::vector<int32_t>(osds.begin(), osds.end());
        i.new_primary_temp[other.pgid] = osds[0];
      };
    };
    change_and_apply({1, 0}, 1, on({2, 0}));
    log_from_primary(5, other);
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(other); }));
    EXPECT_EQ(OsdTest::log_leaves(*osd), 0u);
    EXPECT_GT(OsdTest::room_result(*osd, other), 1);
    co_await r.sleep_for(5500ms);
    EXPECT_EQ(OsdTest::promised(*osd), 0u);
    EXPECT_EQ(OsdTest::log_leaves(*osd), kPeerWrite);
    change_and_apply({1, 0}, 1);  // (another map, the same interval)
    EXPECT_EQ(OsdTest::log_leaves(*osd), kPeerWrite);
    change_and_apply({1, 0}, 1, on({1, 0}));
    EXPECT_EQ(OsdTest::log_leaves(*osd), 0u);
  });
}

// Recovery for clients that wait takes turns (held.h), and PG logs wait for room. We are the
// primary, and osd.1 has objects that we miss. It never answers, so tries to recover them hang.
class TurnsTest : public LogRoomTest {
 protected:
  // (Else osd.1 would be the primary: it has more than 100 objects that we miss.)
  void SetUp() override { g_ctx->_conf.set_val_or_die("osd_force_auth_primary_missing_objects", "100000"); }
  void TearDown() override { g_ctx->_conf.rm_val("osd_force_auth_primary_missing_objects"); }
  void both_ours(spg_t other) {
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) {
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->size = p->min_size = 2;  // (else we would be left out: "async recovery")
      p->last_change = i.epoch;
      i.new_pg_upmap[other.pgid] = {0, 1};
      i.new_primary_temp[other.pgid] = 0;
    });
  }
  // osd.1 has a log of so many entries, and we get it. When we have it on the disk, the PG is active.
  rt::Task<void> peer(spg_t pg, int entries) {
    pg_info_t info(pg);
    info.history = history(now());
    info.history.last_epoch_started = info.last_epoch_started = now() - 1;
    const epoch_t e = at[pg] = now();
    info.last_update = info.last_complete = eversion_t(e, entries);
    const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(
                                 now(), now(), MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL), true,
                                 new PGCreateInfo(pg, now(), history(now()), PastIntervals(), false)));
    auto in = [this, pg] { return std::string(osd->find_pg(pg) ? osd->find_pg(pg)->ps().get_current_state() : ""); };
    EXPECT_TRUE(co_await until([&] { return in().ends_with("GetLog"); })) << in();
    auto m = ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), info, now());
    for (int i = 1; i <= entries; ++i)
      m->log.log.push_back(pg_log_entry_t(pg_log_entry_t::MODIFY, logged(e, i, pg), eversion_t(e, i), eversion_t(), i,
                                          osd_reqid_t(entity_name_t::CLIENT(1), 0, i), utime_t(), 0));
    m->log.head = info.last_update;
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MLogRec(pg_shard_t(1), m.get())));
    EXPECT_TRUE(co_await until([&] { return in().find("/Active") != std::string::npos; })) << in();
    // osd.1 has it on its disk.
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MInfoRec(pg_shard_t(1), info, now())));
  }
  bool active(spg_t pg) { return osd->find_pg(pg) && osd->find_pg(pg)->ps().is_active(); }
  void ask(spg_t pg, int from, int to) {
    if (!conn) conn = client();
    for (int i = from; i <= to; ++i) {
      auto m = ceph::make_message<MOSDOp>(0, ++tid, logged(at[pg], i, pg), pg, now(), CEPH_OSD_FLAG_READ, 0);
      m->ops.resize(1);
      m->ops[0].op.op = CEPH_OSD_OP_STAT;
      OsdTest::op(*osd, conn, std::move(m));
    }
  }
  rt::Task<void> unfill(int n) {
    for (int i = 0; i < n; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    }
  }
  std::map<spg_t, epoch_t> at;
  std::shared_ptr<net::Msgr2Conn> conn;
  int tid = 0;
};

// A new interval brings a log that finds no room. The tries of the one before give back their
// turns, none begins in a PG whose log waits, and they begin again once it is in.
TEST_F(TurnsTest, NoneInThePgWhoseLogWaits) {
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 60);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    ask(pg, 1, 50);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 8; })) << OsdTest::tries(*osd);
    EXPECT_GT(OsdTest::turns_waiting(*osd), 30u);

    const int n = co_await fill();
    change_and_apply({1}, 1);
    change_and_apply({0, 1}, 0);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0; })) << OsdTest::tries(*osd) << " hang on";
    co_await peer(pg, 1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    ask(pg, 100, 140);
    for (int i = 0; i < 50 && !OsdTest::tries(*osd) && !active(pg); ++i) co_await r.sleep_for(10ms);
    EXPECT_FALSE(active(pg)) << state();
    EXPECT_EQ(OsdTest::tries(*osd), 0u) << "a turn, in a PG that is not active";
    EXPECT_TRUE(OsdTest::log_waits(*osd));

    co_await unfill(n);  // (tried again 5 s after it was refused)
    EXPECT_TRUE(co_await until([&] { return !OsdTest::log_waits(*osd) && active(pg); }, 15s)) << state();
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 8; })) << OsdTest::tries(*osd);
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0 && OsdTest::turns_waiting(*osd) == 0; }));
    conn.reset();
  });
}

// osd.1 lost objects that its log has, and osd.2, which came back too late, is asked. It has none
// either, and goes down as it answers: the answer and the map are there before the try goes on. It
// is asked again when it is back, as its copy may be good then (#163).
TEST_F(TurnsTest, AnOsdThatWasDownAsItAnsweredIsAskedAgain) {
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 3);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    auto o = [&](int i) { return logged(at[pg], i, pg); };
    auto comes = [&] {  // osd.2: a backfill of it had only begun
      pg_info_t info(pg);
      info.history = history(now());
      info.last_update = eversion_t(1, 1);
      info.set_last_backfill(hobject_t());
      const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
      OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MNotifyRec(pg, pg_shard_t(2), n, CEPH_FEATURES_ALL)));
    };
    auto has_none = [&](int from, int i) {
      PG* p = osd->find_pg(pg);
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = pg_shard_t(from);
      m->pgid = pg;
      m->map_epoch = now();
      m->min_epoch = p->ps().get_last_peering_reset();
      PushOp none;
      none.soid = o(i);
      none.attrset[kAbsentAttr].append("1");
      m->pushes.push_back(none);
      p->handle_push(m);
    };
    auto down = [&] { change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) { i.new_state[2] = CEPH_OSD_UP; }); };
    auto back = [&] { change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) { up(i, 2); }); };
    const std::set<pg_shard_t> two{pg_shard_t(2)};
    comes();
    enum { kStays, kAnswerFirst, kMapFirst };
    for (int how : {kStays, kAnswerFirst, kMapFirst}) {
      const int i = 1 + how;
      ask(pg, i, i);
      EXPECT_TRUE(co_await until([&] { return OsdTest::recovers(*osd->find_pg(pg), o(i)); }));
      has_none(1, i);
      EXPECT_TRUE(co_await until([&] { return OsdTest::late(*osd->find_pg(pg), o(i)) == two; })) << how;
      co_await r.sleep_for(20ms);  // (it is asked)
      if (how == kMapFirst) down();
      has_none(2, i);
      if (how == kAnswerFirst) down();
      EXPECT_TRUE(co_await until([&] { return !OsdTest::recovers(*osd->find_pg(pg), o(i)); })) << how;
      if (how != kStays) back(), comes();
      co_await r.sleep_for(20ms);
      EXPECT_EQ(OsdTest::late(*osd->find_pg(pg), o(i)), how == kStays ? std::set<pg_shard_t>() : two) << how;
    }
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0; }));
    conn.reset();
  });
}

// osd.1's copy comes when the object is given up already, at a newer version: it is not stored, nor
// does the object count as recovered (#163). One that comes in time is.
TEST_F(TurnsTest, ACopyOfAVersionThatIsGivenUpIsNotStored) {
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 2);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    ask(pg, 1, 2);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 2; })) << OsdTest::tries(*osd);
    PG* p = osd->find_pg(pg);
    if (!p || !active(pg)) co_return;
    auto missing = [&](int i) { return p->ps().get_pg_log().get_missing().is_missing(logged(at[pg], i, pg)); };
    auto there = [&](int i) { return osd->store().lookup(ghobject_t(logged(at[pg], i, pg))) != nullptr; };
    auto answer = [&](int i) {
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = pg_shard_t(1);
      m->pgid = pg;
      m->map_epoch = now();
      m->min_epoch = p->ps().get_last_peering_reset();
      PushOp o;
      o.soid = logged(at[pg], i, pg);
      o.version = eversion_t(at[pg], i);
      o.data.append(std::string(4096, 'c'));
      o.data_included.insert(0, 4096);
      o.attrset[kMtimeAttr] = encode_mtime(utime_t(), o.version);
      m->pushes.push_back(o);
      p->handle_push(m);
    };
    EXPECT_TRUE(missing(1) && missing(2));
    OsdTest::give_up(*p, logged(at[pg], 1, pg), eversion_t(at[pg], 1));
    answer(1);
    answer(2);
    EXPECT_TRUE(co_await until([&] { return there(2) && !missing(2); }));
    co_await r.sleep_for(100ms);
    EXPECT_FALSE(there(1));
    // Nobody misses it any more, so the try has ended. (What osd.1 said it misses has no deletes
    // here, else it would be asked for one.)
    EXPECT_FALSE(missing(1));
    EXPECT_FALSE(OsdTest::recovers(*p, logged(at[pg], 1, pg)));
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0; }));
    conn.reset();
  });
}

// ---- objects that go back to an older copy, while the monitors are asked which of its snapshots
// are gone (#162)

// osd.0 has objects with clones; then osd.1 comes with a log in which each was written again, and
// given up: it goes back to what osd.0 has. The monitors answer when the test says so.
class RevertTest : public TurnsTest {
 protected:
  static constexpr snapid_t kGone = 3, kKept = 4;
  RevertTest() {
    PurgedSnaps::again = 100ms, PurgedSnaps::wait = 300ms;
    to_mon = [this](ceph::ref_t<Message> m) {
      if (m->get_type() == MSG_MON_GET_PURGED_SNAPS) asked.push_back(ceph::ref_cast<MMonGetPurgedSnaps>(m));
    };
  }
  ~RevertTest() override { PurgedSnaps::again = PurgedSnaps::kAgain, PurgedSnaps::wait = PurgedSnaps::kWait; }

  hobject_t named(const std::string& name, snapid_t s = CEPH_NOSNAP) {
    return hobject_t(object_t(name), "", s, pg.ps(), pg.pool(), "");
  }
  // Alone, and the pool had snapshots.
  rt::Task<void> alone() {
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) {
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->snap_seq = kKept;
      p->last_change = i.epoch;
    });
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  }
  // An object with a clone for each of these snapshots.
  rt::Task<void> put(std::string name, std::vector<snapid_t> snaps, bool whiteout = false) {
    const coll_t c(pg);
    ObjectStore::Transaction t;
    ceph::bufferlist data;
    data.append(std::string(4096, 'x'));
    SnapSet ss;
    ss.seq = kKept;
    for (auto s : snaps) {
      ss.clones.push_back(s);
      ss.clone_snaps[s] = {s};
      ss.clone_size[s] = data.length();
      ss.clone_overlap[s];
      t.write(c, ghobject_t(named(name, s)), 0, data.length(), data);
      auto v = encode_mtime(utime_t(), eversion_t(1, 1));
      t.setattr(c, ghobject_t(named(name, s)), kMtimeAttr, v);
    }
    const ghobject_t head(named(name));
    if (whiteout) {
      ceph::bufferlist one;
      one.append("1");
      t.touch(c, head);
      t.setattr(c, head, kWhiteoutAttr, one);
    } else {
      t.write(c, head, 0, data.length(), data);
    }
    ceph::bufferlist bl;
    ss.encode(bl);
    t.setattr(c, head, kSnapsetAttr, bl);
    co_await osd->store().warm(named(name));
    const auto on = osd->store().lookup(head);
    PG::WriteInfo w = before_write(on);
    w.exists = !whiteout;
    w.stored = whiteout;
    w.new_size = w.exists ? data.length() : 0;
    w.clones = int64_t(snaps.size()) - (on ? int64_t(snapset_of(on->xattrs).clones.size()) : 0);
    const store::Need need = store::need_at_most(t);
    eversion_t v;
    version_t uv = 0;
    EXPECT_EQ(co_await osd->find_pg(pg)->submit_write(named(name), osd_reqid_t(), utime_t(), std::move(t), w, &v, &uv, need), 0);
    were[name] = v;
  }
  // osd.1 comes. news: objects that only it has.
  rt::Task<void> given_up(std::vector<std::string> news = {}) {
    PG* p = osd->find_pg(pg);
    theirs = p->ps().get_info();
    entries.assign(p->ps().get_pg_log().get_log().log.begin(), p->ps().get_pg_log().get_log().log.end());
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) {
      auto* q = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      q->size = q->min_size = 2;
      q->last_change = i.epoch;
      i.new_removed_snaps[pg.pool()].insert(kGone);  // (a PG that is not clean trims nothing)
    });
    auto next = [&] { return eversion_t(now(), theirs.last_update.version + 1); };
    auto add = [&](auto op, const std::string& name, eversion_t prior) -> pg_log_entry_t& {
      theirs.last_update = next();
      return entries.emplace_back(op, named(name), theirs.last_update, prior, theirs.last_update.version, osd_reqid_t(), utime_t(), 0);
    };
    for (auto& [name, v] : were) {
      add(pg_log_entry_t::MODIFY, name, v);
      auto& e = add(pg_log_entry_t::LOST_REVERT, name, theirs.last_update);
      e.reverting_to = v;
      e.mark_unrollbackable();
    }
    for (auto& name : news) at[name] = add(pg_log_entry_t::MODIFY, name, eversion_t()).version;
    theirs.last_complete = theirs.last_update;
    co_await peers();
    for (auto& [name, v] : were) EXPECT_TRUE(missing(name)) << name;
  }
  rt::Task<void> peers() {
    theirs.history = history(now());
    theirs.history.last_epoch_started = theirs.last_epoch_started = now() - 1;
    const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), theirs, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL)));
    auto in = [this] { return std::string(osd->find_pg(pg)->ps().get_current_state()); };
    EXPECT_TRUE(co_await until([&] { return in().ends_with("GetLog") || in().find("/Active") != std::string::npos; })) << in();
    if (in().ends_with("GetLog")) {
      auto m = ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), theirs, now());
      for (auto& e : entries) m->log.log.push_back(e);
      m->log.head = theirs.last_update;
      OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MLogRec(pg_shard_t(1), m.get())));
    }
    EXPECT_TRUE(co_await until([&] { return in().find("/Active") != std::string::npos; })) << in();
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MInfoRec(pg_shard_t(1), theirs, now())));
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
  }
  // recovery_loop() runs: osd.1 has reserved it.
  rt::Task<void> recovery() {
    EXPECT_TRUE(co_await until([&] { return state().ends_with("WaitRemoteRecoveryReserved"); })) << state();
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), RemoteRecoveryReserved()));
    EXPECT_TRUE(co_await until([&] { return state().ends_with("/Recovering"); })) << state();
  }
  void clients_wait_for(const std::string& name) {
    if (!conn) conn = client();
    auto m = ceph::make_message<MOSDOp>(0, ++tid, named(name), pg, now(), CEPH_OSD_FLAG_READ, 0);
    m->ops.resize(1);
    m->ops[0].op.op = CEPH_OSD_OP_STAT;
    OsdTest::op(*osd, conn, std::move(m));
  }
  // The monitors: these are purged. To the last question.
  void answer(std::vector<snapid_t> purged) {
    EXPECT_FALSE(asked.empty());
    if (asked.empty()) return;
    auto q = asked.back();
    auto a = ceph::make_message<MMonGetPurgedSnapsReply>(q->start, q->last);
    auto& s = a->purged_snaps[q->last][pg.pool()];
    for (auto i : purged) s.insert(i);
    asked.clear();
    OsdTest::from_mon(*osd, a);
  }
  // The map prunes a snapshot that all PGs have trimmed.
  void pruned(snapid_t s) {
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) { i.new_purged_snaps[pg.pool()].insert(s); });
  }
  // osd.1's answer to a pull, as of this version and with these clones.
  void pushed(const std::string& name, eversion_t v, std::vector<snapid_t> snaps = {}) {
    PG* p = osd->find_pg(pg);
    auto m = ceph::make_message<MOSDPGPush>();
    m->from = pg_shard_t(1);
    m->pgid = pg;
    m->map_epoch = now();
    m->min_epoch = p->ps().get_last_peering_reset();
    SnapSet ss;
    ss.seq = kKept;
    snaps.push_back(CEPH_NOSNAP);
    for (auto s : snaps) {
      PushOp o;
      o.soid = named(name, s);
      o.version = v;
      o.data.append(std::string(4096, 'c'));
      o.data_included.insert(0, 4096);
      o.attrset[kMtimeAttr] = encode_mtime(utime_t(), v);
      if (s == CEPH_NOSNAP) {
        ceph::bufferlist bl;
        ss.encode(bl);
        o.attrset[kSnapsetAttr] = bl;
      } else {
        ss.clones.push_back(s);
        ss.clone_snaps[s] = {s};
        ss.clone_size[s] = 4096;
        ss.clone_overlap[s];
      }
      m->pushes.push_back(o);
    }
    p->handle_push(m);
  }
  bool missing(const std::string& name) {
    return osd->find_pg(pg)->ps().get_pg_log().get_missing().is_missing(named(name));
  }
  bool there(const std::string& name, snapid_t s = CEPH_NOSNAP) {
    return osd->store().lookup(ghobject_t(named(name, s))) != nullptr;
  }
  bool tried(const std::string& name) { return OsdTest::recovers(*osd->find_pg(pg), named(name)); }
  // The snapshots of its clones, by its SnapSet and by the clones that are stored.
  std::string clones(const std::string& name) {
    std::string s;
    for (auto c : load_snapset(osd->store().lookup(ghobject_t(named(name)))).clones) s += std::to_string(c.val) + " ";
    for (auto c : {kGone, kKept})
      if (there(name, c)) s += "@" + std::to_string(c.val) + " ";
    return s;
  }
  rt::Task<void> end() {
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0; })) << OsdTest::tries(*osd);
    conn.reset();
  }
  static constexpr const char *kBoth = "3 4 @3 @4 ", *kOne = "4 @4 ";
  std::vector<ceph::ref_t<MMonGetPurgedSnaps>> asked;
  std::map<std::string, eversion_t> were, at;
  pg_info_t theirs;
  std::vector<pg_log_entry_t> entries;
};

// While the monitors say nothing, also for longer than a question lasts, clients that wait for more
// objects than there are turns hold nothing up: another object is recovered. The answer starts the
// tries again, whatever their pause.
TEST_F(RevertTest, NoTurnIsTakenWhileTheMonitorsAreSilent) {
  run([&]() -> rt::Task<void> {
    constexpr int kMany = RecoveryTurns::kMost + 8;
    co_await alone();
    for (int i = 0; i < kMany; ++i) co_await put("r" + std::to_string(i), {kGone, kKept});
    co_await given_up({"new"});
    for (int i = 0; i < kMany; ++i) clients_wait_for("r" + std::to_string(i));
    // (Tries after 0.1, 0.3, 0.7, 1.5 and 3.1 s; the next would be after 6.3 s.)
    co_await r.sleep_for(3500ms);
    EXPECT_EQ(OsdTest::tries(*osd), 0u);
    EXPECT_EQ(OsdTest::turns_waiting(*osd), 0u);
    for (int i = 0; i < kMany; ++i) {
      EXPECT_TRUE(missing("r" + std::to_string(i))) << i;
      EXPECT_EQ(clones("r" + std::to_string(i)), kBoth) << i;
    }
    clients_wait_for("new");
    EXPECT_TRUE(co_await until([&] { return tried("new"); }, 1s));
    pushed("new", at["new"]);
    EXPECT_TRUE(co_await until([&] { return !missing("new") && there("new"); }, 1s));

    answer({kGone});
    EXPECT_TRUE(co_await until([&] {
      for (int i = 0; i < kMany; ++i)
        if (missing("r" + std::to_string(i))) return false;
      return true;
    }, 1500ms));
    for (int i = 0; i < kMany; ++i) EXPECT_EQ(clones("r" + std::to_string(i)), kOne) << i;
    co_await end();
  });
}

// The same in the PG's recovery, with no clients: of the reverted objects one is ours, and one is
// osd.1's, which is not even asked for before the monitors answer. The pause of 30 s is over then.
TEST_F(RevertTest, RecoveryGoesOnWithTheOthers) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    for (auto name : {"far", "own"}) co_await put(name, {kGone, kKept});
    store::Txn t;
    for (snapid_t s : {snapid_t(CEPH_NOSNAP), kGone, kKept}) t.remove(ghobject_t(named("far", s)));
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    co_await given_up({"new"});
    co_await recovery();
    EXPECT_TRUE(co_await until([&] { return tried("new"); }));
    pushed("new", at["new"]);
    EXPECT_TRUE(co_await until([&] { return !missing("new"); }));
    co_await r.sleep_for(700ms);
    EXPECT_TRUE(missing("own") && missing("far"));
    EXPECT_FALSE(tried("own") || tried("far"));
    EXPECT_EQ(clones("own"), kBoth);

    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return !missing("own") && tried("far"); }, 2s));
    EXPECT_EQ(clones("own"), kOne);
    pushed("far", were["far"], {kGone, kKept});
    EXPECT_TRUE(co_await until([&] { return !missing("far"); }, 2s));
    EXPECT_EQ(clones("far"), kOne);
    co_await end();
  });
}

// All PGs have trimmed the snapshot, and the map does not list it any more, while the monitors are
// asked: an answer from before that does not have it, and they are asked again.
TEST_F(RevertTest, TheMapHasMoreWhileTheyAreAsked) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("own", {kGone, kKept});
    co_await given_up();
    clients_wait_for("own");
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    const auto before = asked;
    pruned(kGone);
    asked = before;
    answer({});
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    EXPECT_EQ(asked.empty() ? 0 : asked.back()->last, now());
    EXPECT_TRUE(missing("own"));
    EXPECT_EQ(clones("own"), kBoth);
    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return !missing("own"); }));
    EXPECT_EQ(clones("own"), kOne);
    co_await end();
  });
}

// The same between the answer and osd.1's copy: that is not stored, and they are asked again.
TEST_F(RevertTest, TheMapHasMoreWhileACopyIsOnItsWay) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("far", {});
    co_await given_up();
    store::Txn t;
    t.remove(ghobject_t(named("far")));
    EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    clients_wait_for("far");
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    answer({});
    EXPECT_TRUE(co_await until([&] { return tried("far"); }));
    pruned(kGone);
    asked.clear();
    pushed("far", were["far"], {kGone, kKept});
    EXPECT_TRUE(co_await until([&] { return !asked.empty() && !tried("far"); }));
    EXPECT_TRUE(missing("far"));
    EXPECT_FALSE(there("far") || there("far", kGone));
    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return tried("far"); }));
    pushed("far", were["far"], {kGone, kKept});
    EXPECT_TRUE(co_await until([&] { return !missing("far"); }));
    EXPECT_EQ(clones("far"), kOne);
    co_await end();
  });
}

// A new interval while the monitors are asked: nothing of the old one hangs on, and the object is
// recovered in the new one. Then the PG goes while they are asked, and they answer.
TEST_F(RevertTest, ANewIntervalWhileTheyAreAsked) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    for (auto name : {"a", "b"}) co_await put(name, {kGone, kKept});
    co_await given_up();
    clients_wait_for("a");
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    change_and_apply({1}, 1);
    change_and_apply({0, 1}, 0);
    EXPECT_EQ(OsdTest::tries(*osd), 0u);
    EXPECT_FALSE(tried("a"));
    co_await peers();
    clients_wait_for("a");
    asked.clear();
    EXPECT_TRUE(co_await until([&] { return !asked.empty() && asked.back()->last == now(); }));
    EXPECT_TRUE(missing("a"));
    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return !missing("a"); }, 1s));
    EXPECT_EQ(clones("a"), kOne);
    EXPECT_EQ(clones("b"), kBoth);

    pruned(kGone);  // (what they said is not enough any more)
    clients_wait_for("b");
    asked.clear();
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    change_and_apply({1}, 1);
    OsdTest::remove(*osd, pg, 1, now());
    EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); }));  // (erased() is for a removal that ends)
    answer({kGone});
    co_await r.sleep_for(100ms);
    EXPECT_FALSE(there("b"));
    conn.reset();
  });
}

// A deleted object goes back to its whiteout. If all of its clones go, so does that, by an entry in
// the log, once no OSD misses it.
TEST_F(RevertTest, AWhiteoutWithNoCloneLeftGoes) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("goes", {kGone}, true);
    co_await put("stays", {kGone, kKept}, true);
    co_await given_up();
    for (auto name : {"goes", "stays"}) clients_wait_for(name);
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return !missing("goes") && !missing("stays"); }));
    EXPECT_TRUE(co_await until([&] { return !there("goes"); }, 1s));
    const auto& last = osd->find_pg(pg)->ps().get_pg_log().get_log().log.back();
    EXPECT_TRUE(last.is_delete() && last.soid == named("goes")) << last;
    EXPECT_TRUE(there("stays"));
    EXPECT_EQ(clones("stays"), kOne);
    co_await end();
  });
}

// The primary went between the two: the next trim of the PG finds such a whiteout.
TEST_F(RevertTest, AWhiteoutThatWasLeftGoesWithTheNextTrim) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("left", {}, true);
    co_await put("stays", {kKept}, true);
    co_await put("usual", {});
    EXPECT_TRUE(there("left"));
    OsdTest::trim_loop(*osd);  // (every 2 s)
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) { i.new_removed_snaps[pg.pool()].insert(kGone); });
    EXPECT_TRUE(co_await until([&] { return !there("left"); }, 5s));
    EXPECT_TRUE(there("stays") && there("usual"));
    EXPECT_EQ(clones("stays"), kOne);
  });
}

// Nor need another snapshot be removed: a scrub finds it, too. Not one that has a clone again by the
// time that its turn comes.
TEST_F(RevertTest, AWhiteoutThatWasLeftGoesAfterAScrub) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("a-left", {}, true);
    co_await put("b-again", {}, true);
    co_await put("z-left", {}, true);
    co_await put("stays", {kKept}, true);
    co_await put("usual", {});
    for (auto name : {"damaged", "says nothing"}) {  // (nobody knows of their clones)
      co_await put(name, {kKept}, true);
      const coll_t c(pg);
      ObjectStore::Transaction t;
      ceph::bufferlist bad;
      bad.append("bad");
      if (name == std::string("damaged")) t.setattr(c, ghobject_t(named(name)), kSnapsetAttr, bad);
      else t.rmattr(c, ghobject_t(named(name)), kSnapsetAttr);
      osd->queue_transaction(*osd->find_pg(pg), std::move(t));
    }
    OsdTest::take_object(*osd, named("b-again"));
    PG* p = osd->find_pg(pg);
    p->start_scrub(ScrubTurn{}, ceph_clock_now());
    EXPECT_TRUE(co_await until([&] { return !there("a-left"); }));
    EXPECT_TRUE(there("b-again") && there("z-left"));
    const auto& last = p->ps().get_pg_log().get_log().log.back();
    EXPECT_TRUE(last.is_delete() && last.soid == named("a-left")) << last;
    co_await put("b-again", {kKept}, true);
    OsdTest::free_object(*osd, named("b-again"));
    EXPECT_TRUE(co_await until([&] { return !there("z-left"); }));
    EXPECT_TRUE(there("b-again") && there("stays") && there("usual"));
    EXPECT_EQ(clones("b-again"), kOne);
    EXPECT_TRUE(there("damaged") && there("says nothing"));
    EXPECT_EQ(p->ps().get_info().stats.stats.sum.num_whiteouts, 4);
  });
}

// Our own copy has no clones: it goes back while the monitors are silent, whatever others wait for.
TEST_F(RevertTest, OursWithoutClonesNeedsNoAnswer) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("plain", {});
    co_await put("own", {kGone, kKept});
    co_await given_up();
    clients_wait_for("plain");
    EXPECT_TRUE(co_await until([&] { return !missing("plain"); }));
    EXPECT_TRUE(asked.empty());
    EXPECT_TRUE(there("plain"));
    clients_wait_for("own");
    EXPECT_TRUE(co_await until([&] { return !asked.empty(); }));
    EXPECT_TRUE(missing("own"));
    answer({kGone});
    EXPECT_TRUE(co_await until([&] { return !missing("own"); }));
    EXPECT_EQ(clones("own"), kOne);
    co_await end();
  });
}

// A pool that never had a snapshot: the monitors are not needed.
TEST_F(RevertTest, WithoutSnapshotsNobodyIsAsked) {
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await put("o", {});
    co_await given_up();
    clients_wait_for("o");
    EXPECT_TRUE(co_await until([&] { return !missing("o"); }));
    EXPECT_TRUE(asked.empty());
    co_await end();
  });
}

// ---- the counts of misplaced and degraded objects while a PG is copied (#164)

// osd.0 has the PG and copies it to others, which the test plays.
class CopyTest : public RevertTest {
 protected:
  PG& ours() { return *osd->find_pg(pg); }
  // The objects of our store that the statistics count, by name. (Also those that are deleted: 0.)
  std::map<std::string, int> has;
  rt::Task<void> filled(int n) {
    co_await alone();
    for (int i = 0; i < n; ++i) {
      char name[8];
      snprintf(name, sizeof name, "o%03d", i);
      const bool clone = i % 10 == 9, whiteout = i % 20 == 19;
      co_await put(name, clone ? std::vector<snapid_t>{kKept} : std::vector<snapid_t>{}, whiteout);
      has[name] = 1 + clone;
    }
  }
  int64_t all() const {
    int64_t n = 0;
    for (auto& [name, c] : has) n += c;
    return n;
  }
  int64_t after(const hobject_t& last) {
    int64_t n = 0;
    for (auto& [name, c] : has) n += named(name) > last ? c : 0;
    return n;
  }
  std::vector<std::string> names() const {
    std::vector<std::string> v;
    for (auto& [name, c] : has) v.push_back(name);
    return v;
  }
  hobject_t last(int o) { return ours().ps().get_peer_info(pg_shard_t(o)).last_backfill; }
  // As the mgr hears it. now: also what was not published yet.
  int64_t misplaced(bool now = false) {
    if (now) ours().publish_stats_to_osd();
    return ours().stats()->stats.sum.num_objects_misplaced;
  }
  int64_t degraded() { return ours().stats()->stats.sum.num_objects_degraded; }

  void happens(auto what) { OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), what)); }
  // The PG is to be on these OSDs; we go on as its primary until they have it. had: what they say.
  rt::Task<void> moves(std::vector<int> to, std::map<int, pg_info_t> had = {}, int flags = 0) {
    change_and_apply(to, 0, [&](OSDMap::Incremental& i) {
      if (flags) i.new_flags = map->get_flags() | flags;
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->size = to.size();
      p->min_size = 1;
      p->last_change = i.epoch;
      i.new_pg_temp[pg.pgid] = mempool::osdmap::vector<int32_t>{0};
    });
    std::erase(to, 0);
    auto in = [this] { return std::string(ours().ps().get_current_state()); };
    for (int o : to) {
      const auto it = had.find(o);
      pg_info_t info(pg);
      info.set_last_backfill(hobject_t());  // (nothing yet; else it would be brought up by our log, which has all)
      if (it != had.end()) info = it->second;
      const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
      happens(MNotifyRec(pg, pg_shard_t(o), n, CEPH_FEATURES_ALL));
    }
    EXPECT_TRUE(co_await until([&] { return in().find("/Active") != std::string::npos; })) << in();
    for (int o : to) happens(MInfoRec(pg_shard_t(o), ours().ps().get_peer_info(pg_shard_t(o)), now()));
    co_await reserved(to.size());
  }
  rt::Task<void> reserved(size_t targets) {
    EXPECT_TRUE(co_await until([&] { return state().ends_with("WaitRemoteBackfillReserved"); })) << state();
    for (size_t i = 0; i < targets; ++i) happens(RemoteBackfillReserved());
    EXPECT_TRUE(co_await until([&] { return state().ends_with("/Backfilling"); })) << state();
  }
  rt::Task<void> stays_here() {
    change_and_apply({0}, 0, [&](OSDMap::Incremental& i) {
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->size = 1;
      p->last_change = i.epoch;
      i.new_pg_temp[pg.pgid] = {};
    });
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  }
  std::vector<std::string> written;  // by write(), perhaps not on the disk yet
  std::map<hobject_t, eversion_t> theirs_already;  // what a target says that it has, to each question
  // osd.o answers all that it is asked for these objects (nobody waits for the most of it), until done().
  rt::Task<bool> answers(int o, std::vector<std::string> of, std::function<bool()> done, std::set<std::string> refuses = {}) {
    // (The OSD holds an object's lock until a write is on the disk, and a push waits for that.)
    for (auto& name : std::exchange(written, {})) {
      ceph::bufferlist bl;
      co_await osd->store().read(ghobject_t(named(name)), 0, 4096, &bl);
    }
    co_return co_await until([&] {
      if (done()) return true;
      std::vector<hobject_t> begins{pg.pgid.get_hobj_start()};
      for (auto& [name, c] : has) begins.push_back(list_after(named(name)));
      for (auto& b : begins) {
        auto m = ceph::make_message<MOSDPGScan>(MOSDPGScan::OP_SCAN_DIGEST, pg_shard_t(o), now(), now(), pg, b, hobject_t::get_max());
        ceph::encode(theirs_already, m->get_data());
        ours().handle_scan(m);
      }
      for (auto& name : of) {
        auto m = ceph::make_message<MOSDPGPushReply>();
        m->from = pg_shard_t(o);
        m->pgid = pg;
        m->map_epoch = now();
        m->min_epoch = ours().ps().get_last_peering_reset();
        PushReplyOp op;
        op.soid = named(name);
        m->replies.push_back(op);
        op.soid = hobject_t::get_max();
        if (refuses.count(name)) m->replies.push_back(op);  // (as refusal(), kTooLarge)
        ours().handle_push_reply(m);
      }
      auto end = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_FINISH_ACK, now(), now(), pg);
      end->query_epoch = now();
      end->set_src(entity_name_t::OSD(o));
      ours().handle_backfill(end);
      return false;
    }, 20s);
  }
  rt::Task<bool> next_batch(int o) {
    const hobject_t before = last(o);
    co_return co_await answers(o, names(), [&] { return last(o) != before; });
  }
  // A client's write, or delete. (Its end, which needs all OSDs, nobody waits for.)
  void write(const std::string& name, bool there = true) {
    const ghobject_t head(named(name));
    const coll_t c(pg);
    const auto on = osd->store().lookup(head);
    PG::WriteInfo w = before_write(on);
    ObjectStore::Transaction t;
    w.exists = there;
    if (there) {
      ceph::bufferlist data, bl;
      data.append(std::string(4096, 'w'));
      t.write(c, head, 0, data.length(), data);
      SnapSet().encode(bl);
      t.setattr(c, head, kSnapsetAttr, bl);
      w.new_size = data.length();
    } else {
      t.remove(c, head);
    }
    has[name] = there;
    written.push_back(name);
    rt::spawn_fn([this, w, h = head.hobj, t = std::move(t)]() mutable -> rt::Task<void> {
      const store::Need need = store::need_at_most(t);
      eversion_t v;
      version_t uv = 0;
      co_await ours().submit_write(h, osd_reqid_t(), utime_t(), std::move(t), w, &v, &uv, need);
    });
  }
};

// The count falls with what is copied, whatever clients do meanwhile; and when the backfill is stopped,
// it is again what is left after last_backfill, where it goes on.
TEST_F(CopyTest, MisplacedFallsWhileClientsWrite) {
  run([&]() -> rt::Task<void> {
    co_await filled(150);
    co_await moves({1});
    EXPECT_EQ(misplaced(), all());
    EXPECT_EQ(degraded(), 0);
    EXPECT_TRUE(co_await next_batch(1));
    EXPECT_FALSE(last(1).is_max());
    EXPECT_EQ(misplaced(), after(last(1)));  // (published by itself)
    EXPECT_LT(misplaced(), all() - 30);

    // Before and after last_backfill: written, made, deleted.
    write("o005"), write("o005a"), write("o001", false);
    write("o140"), write("o140a"), write("o141", false), write("o142", false);
    EXPECT_EQ(misplaced(true), after(last(1)));

    // The next eight are there. One is deleted then, one made among them, and one deleted that is still
    // to be sent.
    std::vector<std::string> next;
    for (auto& [name, c] : has)
      if (named(name) > last(1) && c) next.push_back(name);
    const std::vector<std::string> eight(next.begin(), next.begin() + 8);
    int64_t there = 0;
    for (auto& name : eight) there += has[name];
    const int64_t before = after(last(1));
    EXPECT_TRUE(co_await answers(1, eight, [&] { return misplaced() == before - there; })) << misplaced() << " of " << before;
    // (Not o059, which is deleted already and has a clone.)
    EXPECT_TRUE(eight[0] == "o058" && next[18] == "o076") << eight[0] << " " << next[18];
    write(eight[0], false), write(eight[2] + "a"), write(next[18], false);
    EXPECT_EQ(misplaced(true), before - there - 1);

    // What it is told that it has is through last_backfill. The bytes are ours.
    const auto sent = OsdTest::sent_stats(ours(), 1).stats.sum, mine = ours().ps().get_info().stats.stats.sum;
    EXPECT_EQ(sent.num_objects, all() - after(last(1)));
    EXPECT_GT(sent.num_object_clones, 0);
    EXPECT_GT(sent.num_whiteouts, 0);
    EXPECT_EQ(sent.num_bytes, mine.num_bytes);
    EXPECT_EQ(mine.num_objects, all());

    happens(RemoteReservationRevoked());
    EXPECT_EQ(misplaced(true), after(last(1)));
    co_await reserved(1);
    int64_t was = misplaced();
    for (int batches = 0; !last(1).is_max() && batches < 9; ++batches) {
      EXPECT_TRUE(co_await next_batch(1)) << state();
      EXPECT_EQ(misplaced(), after(last(1)));
      EXPECT_LT(misplaced(), was);
      was = misplaced();
    }
    EXPECT_EQ(misplaced(), 0);
    EXPECT_TRUE(co_await answers(1, {}, [&] { return !state().ends_with("/Backfilling"); })) << state();
    // The mgr's rate is made from these.
    EXPECT_GE(ours().stats()->stats.sum.num_objects_recovered, all());
    EXPECT_GT(ours().stats()->stats.sum.num_bytes_recovered, 100 * 4096);
    co_await stays_here();
  });
}

// Stopped half way by a new interval. The target says what it has, by what it was told: it goes on
// from there. Then one that has nothing any more: from the start.
TEST_F(CopyTest, MisplacedAfterANewInterval) {
  run([&]() -> rt::Task<void> {
    co_await filled(150);
    co_await moves({1});
    EXPECT_TRUE(co_await next_batch(1));
    const int64_t left = after(last(1));
    pg_info_t theirs = ours().ps().get_info();
    theirs.set_last_backfill(last(1));
    theirs.stats = OsdTest::sent_stats(ours(), 1);
    EXPECT_GT(left, 0);
    EXPECT_LT(left, all());
    co_await stays_here();
    co_await moves({1}, {{1, theirs}});
    EXPECT_EQ(last(1), theirs.last_backfill);
    EXPECT_EQ(misplaced(), left);
    EXPECT_TRUE(co_await next_batch(1));
    EXPECT_EQ(misplaced(), after(last(1)));
    EXPECT_LT(misplaced(), left);
    co_await stays_here();
    co_await moves({1});
    EXPECT_EQ(misplaced(), all());
    co_await stays_here();
  });
}

// One after the other: what the first has does not count for the second. (With one copy more than there
// was: of each object one is misplaced and one is degraded.)
TEST_F(CopyTest, TwoTargets) {
  run([&]() -> rt::Task<void> {
    co_await filled(80);
    co_await moves({1, 2});
    auto left = [&] { return misplaced() + degraded(); };
    EXPECT_EQ(left(), 2 * all());
    EXPECT_TRUE(co_await next_batch(1));
    EXPECT_EQ(left(), after(last(1)) + all());
    write("o000a");
    ours().publish_stats_to_osd();
    EXPECT_EQ(left(), after(last(1)) + all());
    EXPECT_TRUE(co_await next_batch(1));
    EXPECT_TRUE(last(1).is_max());
    EXPECT_EQ(left(), all());
    int looks = 0;
    EXPECT_TRUE(co_await answers(1, {}, [&] { return ++looks > 3; }));  // (its end)
    EXPECT_TRUE(co_await next_batch(2));
    EXPECT_EQ(left(), after(last(2)));
    // A write that both get: each with what it has.
    write("o000c");
    auto told = [&](int o) -> int64_t {
      const auto m = osd->peers().last_held(o);
      EXPECT_TRUE(m && m->get_type() == MSG_OSD_REPOP);
      return m && m->get_type() == MSG_OSD_REPOP ? ceph::ref_cast<MOSDRepOp>(m)->pg_stats.stats.sum.num_objects : -1;
    };
    EXPECT_GT(after(last(2)), 0);
    EXPECT_EQ(told(1), all());
    EXPECT_EQ(told(2), all() - after(last(2)));
    EXPECT_TRUE(co_await next_batch(2));
    EXPECT_TRUE(last(2).is_max());
    EXPECT_EQ(left(), 0);
    co_await stays_here();
  });
}

// One that the target cannot store is left, and only that. The target may not say that it has any,
// as it would go on after it. all: with clones and whiteouts, or as an older build counted.
class OneIsLeft : public CopyTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(All, OneIsLeft, ::testing::Bool());
TEST_P(OneIsLeft, OfAllThatAreCopied) {
  run([&]() -> rt::Task<void> {
    co_await filled(150);
    if (!GetParam()) {
      OsdTest::counts_as_before(ours());
      for (auto& [name, c] : has) c = name.ends_with("19") || name.ends_with("39") || name.ends_with("59") ||
                                              name.ends_with("79") || name.ends_with("99") ? 0 : 1;
    }
    co_await moves({1});
    EXPECT_EQ(misplaced(), all());
    EXPECT_TRUE(co_await answers(1, names(), [&] { return misplaced() <= 1; }, {"o003"})) << misplaced() << " " << state();
    co_await r.sleep_for(50ms);
    EXPECT_EQ(misplaced(true), 1);
    EXPECT_TRUE(last(1).is_min()) << last(1);
    EXPECT_EQ(OsdTest::sent_stats(ours(), 1).stats.sum.num_objects, 0);
    co_await stays_here();
  });
}

// A client makes an object just after we listed ours, and the target has an old one: it gets the write,
// and then all of the object. That is one object. Or none, if it cannot store that.
TEST_F(CopyTest, MadeWhileTheTargetIsAsked) {
  run([&]() -> rt::Task<void> {
    co_await filled(20);
    for (const bool stored : {true, false}) {
      const std::string made = stored ? "o000b" : "o000d";
      co_await moves({1});
      co_await r.sleep_for(50ms);  // (listed, and the target is asked)
      write(made);
      EXPECT_EQ(misplaced(true), all() - 1);
      theirs_already = {{named(made), eversion_t(0, 1)}};
      std::set<std::string> refuses{"o003"};
      if (!stored) refuses.insert(made);
      const int64_t left = refuses.size();
      EXPECT_TRUE(co_await answers(1, names(), [&] { return misplaced() <= left; }, refuses)) << misplaced() << " " << state();
      co_await r.sleep_for(50ms);
      EXPECT_EQ(misplaced(true), left) << made;
      co_await stays_here();
    }
  });
}

// norebalance does not hold the backfill of a degraded PG: not at its end either, when no object is
// missing any more, but the target has not been told so.
TEST_F(CopyTest, DegradedGoesOnToItsEnd) {
  run([&]() -> rt::Task<void> {
    co_await filled(58);  // (one batch, with the clones and the PG's own object)
    for (const bool stopped : {false, true}) {
      for (auto name : {"p1", "p2"}) co_await put(name, {}), has[name] = 1;
      co_await moves({0, 1}, {}, CEPH_OSDMAP_NOREBALANCE);
      EXPECT_EQ(degraded(), all());
      EXPECT_EQ(misplaced(), 0);
      co_await r.sleep_for(50ms);
      write("p1", false), write("p2", false);
      EXPECT_TRUE(co_await next_batch(1));
      EXPECT_FALSE(last(1).is_max());
      EXPECT_EQ(degraded(), 0);
      EXPECT_FALSE(ours().ps().is_degraded()) << "this tests nothing";
      if (stopped) {  // and it begins again there
        happens(RemoteReservationRevoked());
        co_await reserved(1);
      }
      EXPECT_TRUE(co_await next_batch(1)) << state();
      EXPECT_TRUE(last(1).is_max());
      EXPECT_EQ(degraded(), 0);
      co_await stays_here();
    }
  });
}

// The same where the PG becomes degraded only while the target waits: it was empty, and clients write.
TEST_F(CopyTest, DegradedOnlyAfterItBegan) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    co_await put("a", {});
    write("a", false);
    co_await answers(1, {}, [] { return true; });  // (it is on the disk)
    co_await moves({0, 1}, {}, CEPH_OSDMAP_NOREBALANCE);
    EXPECT_TRUE(co_await until([&] { return ours().held_back(); })) << state();
    EXPECT_EQ(degraded(), 0);
    for (int i = 100; i < 163; ++i) write("o" + std::to_string(i));  // (one batch, with the PG's own object)
    write("p1"), write("p2");
    ours().publish_stats_to_osd();  // (as every few seconds)
    EXPECT_TRUE(co_await until([&] { return !ours().held_back(); })) << state();
    EXPECT_EQ(degraded(), 65);
    co_await r.sleep_for(50ms);  // (listed)
    write("p1", false), write("p2", false);
    EXPECT_TRUE(co_await next_batch(1)) << state();
    EXPECT_FALSE(last(1).is_max());
    EXPECT_EQ(degraded(), 0);
    EXPECT_FALSE(ours().ps().is_degraded()) << "this tests nothing";
    EXPECT_TRUE(co_await next_batch(1)) << state();
    EXPECT_TRUE(last(1).is_max());
    co_await stays_here();
  });
}

// That it was degraded holds for one interval: the same target is held in the next one, where its
// objects are only misplaced.
TEST_F(CopyTest, HeldAgainInTheNextInterval) {
  run([&]() -> rt::Task<void> {
    co_await filled(20);
    co_await moves({0, 1}, {}, CEPH_OSDMAP_NOREBALANCE);
    EXPECT_EQ(degraded(), all());
    EXPECT_TRUE(co_await next_batch(1)) << state();
    EXPECT_TRUE(last(1).is_max());
    co_await stays_here();
    co_await moves({1}, {}, CEPH_OSDMAP_NOREBALANCE);
    EXPECT_EQ(degraded(), 0);
    EXPECT_EQ(misplaced(), all());
    EXPECT_TRUE(co_await until([&] { return ours().held_back(); })) << state();
    int looks = 0;
    EXPECT_TRUE(co_await answers(1, names(), [&] { return ++looks > 20; }));
    EXPECT_TRUE(last(1).is_min());
    EXPECT_EQ(misplaced(), all());
    change_and_apply({1}, 0, [&](OSDMap::Incremental& i) { i.new_flags = map->get_flags() & ~CEPH_OSDMAP_NOREBALANCE; });
    EXPECT_TRUE(co_await next_batch(1)) << state();
    EXPECT_TRUE(last(1).is_max());
    EXPECT_EQ(misplaced(), 0);
    co_await stays_here();
  });
}

// But the next target may be there only for a better place: norebalance holds that one.
TEST_F(CopyTest, TheNextTargetIsHeld) {
  run([&]() -> rt::Task<void> {
    co_await filled(40);
    co_await moves({1, 2}, {}, CEPH_OSDMAP_NOREBALANCE);
    EXPECT_EQ(degraded(), all());
    EXPECT_TRUE(co_await next_batch(1));
    EXPECT_TRUE(last(1).is_max());
    EXPECT_TRUE(co_await answers(1, {}, [&] { return ours().held_back(); })) << state();
    EXPECT_EQ(degraded(), 0);
    EXPECT_EQ(misplaced(), all());
    int looks = 0;
    EXPECT_TRUE(co_await answers(2, names(), [&] { return ++looks > 20; }));
    EXPECT_TRUE(last(2).is_min());
    EXPECT_EQ(misplaced(), all());
    change_and_apply({1, 2}, 0, [&](OSDMap::Incremental& i) { i.new_flags = map->get_flags() & ~CEPH_OSDMAP_NOREBALANCE; });
    EXPECT_TRUE(co_await next_batch(2)) << state();
    EXPECT_TRUE(last(2).is_max());
    EXPECT_EQ(misplaced(), 0);
    co_await stays_here();
  });
}

// A replica that was away gets what it missed, by the log.
TEST_F(CopyTest, DegradedFallsWhileAReplicaRecovers) {
  run([&]() -> rt::Task<void> {
    co_await filled(30);
    theirs = ours().ps().get_info();
    entries.assign(ours().ps().get_pg_log().get_log().log.begin(), ours().ps().get_pg_log().get_log().log.end());
    std::vector<std::string> missed;
    for (int i = 0; i < 25; ++i) missed.push_back((i < 5 ? "n" : "o0") + std::to_string(i < 5 ? i : i + 5));
    for (auto& name : missed)
      if (!name.ends_with("9")) write(name);  // (those have clones)
    std::erase_if(missed, [](auto& name) { return name.ends_with("9"); });
    co_await answers(1, {}, [] { return true; });  // (they are on the disk)
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) {
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->size = 2;
      p->min_size = 1;
      p->last_change = i.epoch;
    });
    auto in = [this] { return std::string(ours().ps().get_current_state()); };
    const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), theirs, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
    happens(MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL));
    EXPECT_TRUE(co_await until([&] { return in().ends_with("GetMissing"); })) << in();
    auto m = ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), theirs, now());
    for (auto& e : entries) m->log.log.push_back(e);
    m->log.head = theirs.last_update;
    happens(MLogRec(pg_shard_t(1), m.get()));
    EXPECT_TRUE(co_await until([&] { return in().find("/Active") != std::string::npos; })) << in();
    happens(MInfoRec(pg_shard_t(1), ours().ps().get_info(), now()));
    co_await recovery();
    EXPECT_EQ(degraded(), missed.size());
    std::set<int64_t> seen;
    EXPECT_TRUE(co_await answers(1, missed, [&] { return seen.insert(degraded()), degraded() == 0; })) << degraded();
    EXPECT_GE(seen.size(), 3u) << "it fell at once";
    EXPECT_EQ(misplaced(), 0);
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return !ours().ps().is_primary(); }));
  });
}

// Recovery of what we miss ourselves: no other OSD's answer has the count published.
TEST_F(CopyTest, DegradedFallsWhileWeRecover) {
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 30);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    co_await recovery();
    EXPECT_EQ(degraded(), 30);
    std::set<int64_t> seen;
    EXPECT_TRUE(co_await until([&] {
      seen.insert(degraded());
      for (int i = 1; i <= 30; ++i) {
        auto m = ceph::make_message<MOSDPGPush>();
        m->from = pg_shard_t(1);
        m->pgid = pg;
        m->map_epoch = now();
        m->min_epoch = ours().ps().get_last_peering_reset();
        PushOp o;
        o.soid = logged(TurnsTest::at[pg], i, pg);
        o.version = eversion_t(TurnsTest::at[pg], i);
        o.data.append(std::string(4096, 'c'));
        o.data_included.insert(0, 4096);
        o.attrset[kMtimeAttr] = encode_mtime(utime_t(), o.version);
        m->pushes.push_back(o);
        ours().handle_push(m);
      }
      return degraded() == 0;
    }));
    EXPECT_GE(seen.size(), 3u) << "it fell at once";
    change_and_apply({1}, 1);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0; }));
  });
}

// We are the primary, and osd.1 says that a PG log makes its room small, or nothing. No write gets
// ENOSPC for that: not a large one, nor one whose client gets an answer (the MDS's, with
// FULL_FORCE, and exec(), which is sent as a read). They go once there is room. Without a log
// they are refused at once, and with one after some time.
enum class Sent { kLarge, kForced, kExec, kUsual };
class BehindLogTest : public TurnsTest, public ::testing::WithParamInterface<Sent> {
 protected:
  // osd.1 says how much room it has.
  void tell(uint64_t room, bool log) {
    auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(0), pg, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(),
                                           now(), 0, eversion_t());
    auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(1), 0, now(), now(),
                                                CEPH_OSD_FLAG_ONDISK | (log ? net::kRepBehindLog : 0));
    m->result = room_to_result(room);
    osd->find_pg(pg)->handle_repop_reply(m);
  }
  hobject_t object(const std::string& name) { return hobject_t(object_t(name), "", CEPH_NOSNAP, pg.ps(), pg.pool(), ""); }
  void send(const std::string& name) {
    if (!conn) conn = client();
    const unsigned flags = GetParam() == Sent::kLarge || GetParam() == Sent::kUsual ? CEPH_OSD_FLAG_WRITE
                           : GetParam() == Sent::kForced ? CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_FULL_FORCE
                                                         : CEPH_OSD_FLAG_READ;
    auto m = ceph::make_message<MOSDOp>(0, ++tid, object(name), pg, now(), flags, 0);
    m->ops.resize(1);
    if (GetParam() == Sent::kExec) {
      cls_lock_lock_op lock;
      lock.name = "l";
      lock.type = ClsLockType::EXCLUSIVE;
      m->ops[0].op.op = CEPH_OSD_OP_CALL;
      m->ops[0].op.cls.class_len = m->ops[0].op.cls.method_len = 4;
      m->ops[0].indata.append("locklock");
      encode(lock, m->ops[0].indata);
      m->ops[0].op.cls.indata_len = m->ops[0].indata.length() - 8;
    } else {
      const uint64_t size = GetParam() == Sent::kLarge ? 6 << 20 : 4096;
      m->ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
      m->ops[0].op.extent.length = size;
      m->ops[0].indata.append(std::string(size, 'w'));
    }
    OsdTest::op(*osd, conn, std::move(m));
  }
  bool went(const std::string& name) { return osd->store().lookup(ghobject_t(object(name))) != nullptr; }
  // What osd.1 says while the log is there: a large write would go but for its size.
  uint64_t little() const { return GetParam() == Sent::kLarge ? 1 << 20 : 0; }
};
INSTANTIATE_TEST_SUITE_P(Write, BehindLogTest, ::testing::Values(Sent::kLarge, Sent::kForced, Sent::kExec));
class BehindLogStopTest : public BehindLogTest {};
INSTANTIATE_TEST_SUITE_P(Write, BehindLogStopTest,
                         ::testing::Values(Sent::kLarge, Sent::kForced, Sent::kExec, Sent::kUsual));
TEST_P(BehindLogTest, WaitsAndGoes) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    // Without a log: refused, at once.
    tell(little(), false);
    send("refused");
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == 1; }, 1s));
    EXPECT_FALSE(went("refused"));

    tell(little(), true);
    send("waits");
    for (int i = 0; i < 6; ++i) {  // (longer than an answer counts: it asks again)
      co_await r.sleep_for(500ms);
      tell(little(), true);
    }
    EXPECT_EQ(osd->stats().ops, 1u) << "refused for a log";
    EXPECT_FALSE(went("waits"));
    if (GetParam() == Sent::kLarge) {  // the PG's small ones pass it
      auto m = ceph::make_message<MOSDOp>(0, ++tid, object("small"), pg, now(), CEPH_OSD_FLAG_WRITE, 0);
      m->ops.resize(1);
      m->ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
      m->ops[0].op.extent.length = 4096;
      m->ops[0].indata.append(std::string(4096, 's'));
      OsdTest::op(*osd, conn, std::move(m));
      EXPECT_TRUE(co_await until([&] { return went("small"); }, 1s));
      co_return;  // (it is never acked, and a large one goes alone)
    }
    tell(64 << 20, false);
    EXPECT_TRUE(co_await until([&] { return went("waits"); }, 1s));
    EXPECT_EQ(osd->stats().failsafe_drops, 0u);
  });
  conn.reset();
}
TEST_P(BehindLogTest, LargeGoesInTheEnd) {
  if (GetParam() != Sent::kLarge) GTEST_SKIP();
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    tell(1 << 20, true);
    send("waits");
    co_await r.sleep_for(1s);
    EXPECT_FALSE(went("waits"));
    tell(64 << 20, false);
    EXPECT_TRUE(co_await until([&] { return went("waits"); }, 1s));
    EXPECT_EQ(osd->stats().ops + osd->stats().failsafe_drops, 0u);  // (osd.1 has not answered)
  });
  conn.reset();
}
// The OSD stops: so does what waits, or it would go on with an OSD that is no more.
TEST_P(BehindLogStopTest, TheOsdStops) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    tell(little(), true);
    send("waits");
    co_await r.sleep_for(200ms);
    EXPECT_GT(conn.use_count(), 1) << "this tests nothing";
    co_await osd->stop();
    co_await r.sleep_for(100ms);
    EXPECT_EQ(conn.use_count(), 1);
    EXPECT_EQ(osd->stats().ops, 0u);
  });
  conn.reset();
}
// Two large writes of two PGs wait for room in our own store. The older one has to ask its replica again
// after 2 s, and keeps its place meanwhile: it gets the room first.
TEST_F(TurnsTest, ALargeWriteKeepsItsPlace) {
  store_size = 256 << 20;
  std::vector<std::string> order;
  run([&]() -> rt::Task<void> {
    const spg_t other(pg_t(1, pg.pool()));
    both_ours(other);
    co_await peer(pg, 5);
    co_await peer(other, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg) && active(other); })) << state();
    const int n = co_await fill();
    auto tell = [&](spg_t p) {
      auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(0), p, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(), now(), 0, eversion_t());
      auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(1), 0, now(), now(), CEPH_OSD_FLAG_ONDISK);
      m->result = room_to_result(64 << 20);
      osd->find_pg(p)->handle_repop_reply(m);
    };
    int waiting = 0;
    auto ask = [&](std::string name, spg_t p) {
      ++waiting;
      rt::spawn_fn([&, name, p]() -> rt::Task<void> {
        const hobject_t o(object_t(name), "", CEPH_NOSNAP, p.ps(), p.pool(), "");
        const bool yes = co_await OsdTest::asks_for_room(*osd, p, o, 8 << 20);
        order.push_back(name + (yes ? "" : " refused"));
        --waiting;
      });
    };
    tell(pg);
    tell(other);
    ask("first", pg);
    co_await r.sleep_for(100ms);
    ask("second", other);
    for (int i = 0; i < 24; ++i) {  // the second one's replica says it all the time
      co_await r.sleep_for(100ms);
      tell(other);
      if (i == 21) tell(pg);
    }
    EXPECT_EQ(waiting, 2) << "this tests nothing";
    for (int i = 0; i < n && waiting; ++i) {
      store::Txn t;
      t.remove(ghobject_t(mine(i)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      co_await r.sleep_for(5ms);
    }
    EXPECT_TRUE(co_await until([&] { return waiting == 0; }));
  });
  EXPECT_EQ(order, (std::vector<std::string>{"first", "second"}));
}
// A usual write that was a step earlier at stop(): it comes to its wait for the replica only then,
// and nobody wakes it any more.
TEST_F(TurnsTest, TheOsdStopsBeforeAWriteWaits) {
  store_size = 256 << 20;
  bool done = false;
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(0), pg, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(),
                                           now(), 0, eversion_t());
    auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(1), 0, now(), now(), CEPH_OSD_FLAG_ONDISK);
    m->result = room_to_result(0);
    osd->find_pg(pg)->handle_repop_reply(m);
    co_await osd->stop();
    EXPECT_TRUE(osd->find_pg(pg) && active(pg)) << "this tests nothing";
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await OsdTest::asks_for_room(*osd, pg, hobject_t(object_t("late"), "", CEPH_NOSNAP, pg.ps(), pg.pool(), ""));
      done = true;
    });
    co_await r.sleep_for(100ms);
    EXPECT_TRUE(done);
  });
}
// The log is on our own core, and what it has written so far brings the store past the failsafe
// ratio. Neither ENOSPC nor the full flag for that, before the write has waited.
TEST_P(BehindLogTest, OwnStorePastTheFailsafe) {
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    const int n = co_await fill();
    EXPECT_GE(osd->store().fullness(), 0.97) << "this tests nothing";
    auto answers = [&] { return osd->stats().ops + osd->stats().failsafe_drops; };
    send("refused");
    EXPECT_TRUE(co_await until([&] { return answers() == 1; }, 1s)) << "full, without a log: at once";
    {
      store::Store::StagedLeft log(osd->store());
      log.set(10 << 20);
      send("waits");
      co_await r.sleep_for(1s);
      EXPECT_EQ(answers(), 1u);
      EXPECT_FALSE(went("waits"));
      for (int i = 0; i < std::min(n, 100); ++i) {
        store::Txn t;
        t.remove(ghobject_t(mine(i)));
        EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      }
    }
    EXPECT_TRUE(co_await until([&] { return went("waits"); }, 3s));
    EXPECT_FALSE(went("refused"));
  });
  conn.reset();
}
// The log waits, and does not get in: the map has osd.1 as full. ENOSPC then, not for ever.
TEST_P(BehindLogTest, NotForEver) {
  if (GetParam() == Sent::kLarge) GTEST_SKIP() << "that one waits for the full flag";
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    change({}, 0, [&](OSDMap::Incremental& i) { i.new_state[1] = CEPH_OSD_FULL; });
    OsdTest::apply(*osd, map);
    const auto t0 = rt::Clock::now();
    tell(0, true);
    send("waits");
    while (osd->stats().ops == 0 && rt::Clock::now() - t0 < 15s) {
      co_await r.sleep_for(250ms);
      tell(0, true);
    }
    const double took = std::chrono::duration<double>(rt::Clock::now() - t0).count();
    EXPECT_GT(took, 6.5);
    EXPECT_LT(took, 9);
    EXPECT_FALSE(went("waits"));
  });
  conn.reset();
}

// Another PG of the core has all the turns, and its tries hang. The log neither waits for them
// nor ends them.
TEST_F(TurnsTest, ThoseOfAnotherPgAndTheLog) {
  run([&]() -> rt::Task<void> {
    const spg_t other(pg_t(1, pg.pool()));
    both_ours(other);
    co_await peer(other, 60);
    EXPECT_TRUE(co_await until([&] { return active(other); }));
    ask(other, 1, 50);
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 8; })) << OsdTest::tries(*osd);
    const int n = co_await fill();
    co_await peer(pg, 1000);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_GE(OsdTest::tries(*osd), 8u);
    EXPECT_TRUE(active(other));
    co_await unfill(n);  // (tried again 5 s after it was refused)
    EXPECT_TRUE(co_await until([&] { return !OsdTest::log_waits(*osd) && active(pg); }, 15s)) << state();
    EXPECT_GE(OsdTest::tries(*osd), 8u);
    EXPECT_GT(OsdTest::turns_waiting(*osd), 0u);
    change_and_apply({1}, 1, [&](OSDMap::Incremental& i) {
      i.new_pg_upmap[other.pgid] = {1};
      i.new_primary_temp[other.pgid] = 1;
    });
    EXPECT_TRUE(co_await until([&] { return OsdTest::tries(*osd) == 0 && OsdTest::turns_waiting(*osd) == 0; }));
    conn.reset();
  });
}

// A client's write to another PG of the core, while a log waits that needs more than the write
// would leave. There is room for the write alone. It waits; it goes once there is room for both;
// if that does not come, it is dropped until the full flag has come and gone, after 7 s. Also a
// large one: that is not told ENOSPC, as if its size were at fault. FULL_TRY is, as it asked.
// Several at once, two of them to one object: all go, in their order.
enum class Ends { kIn, kNever, kNeverLarge, kNeverFullTry, kOsdStops };
class WriteBesideLogTest : public LogRoomTest, public ::testing::WithParamInterface<Ends> {};
INSTANTIATE_TEST_SUITE_P(TheLogIsIn, WriteBesideLogTest,
                         ::testing::Values(Ends::kIn, Ends::kNever, Ends::kNeverLarge, Ends::kNeverFullTry, Ends::kOsdStops));
TEST_P(WriteBesideLogTest, WaitsSoLong) {
  const Ends ends = GetParam();
  constexpr int kEntries = 14000;  // with 7000 the log goes in, too
  const uint64_t size = ends == Ends::kNeverLarge ? 6 << 20 : 1 << 20;
  store_size = 256 << 20;
  run([&]() -> rt::Task<void> {
    spg_t other(pg_t(1, pg.pool()));
    change_and_apply({1, 0}, 1, [&](OSDMap::Incremental& i) {
      i.new_pg_upmap[other.pgid] = {0};
      i.new_primary_temp[other.pgid] = 0;
    });
    OsdTest::event(*osd, other, std::make_shared<PGPeeringEvent>(
                                    now(), now(), NullEvt(), true,
                                    new PGCreateInfo(other, now(), history(now()), PastIntervals(), false)));
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(other) && osd->find_pg(other)->ps().is_active(); }));
    const int n = co_await fill();
    int freed = 0;
    auto free_one = [&]() -> rt::Task<void> {
      store::Txn t;
      t.remove(ghobject_t(mine(freed++)));
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    };
    store::Need need;
    need.blocks = size / 4096;
    need.keys = 8;
    const uint64_t usual = OsdTest::leave_free(*osd);
    // (By admit(): what is removed is free only after a checkpoint, which that makes.)
    auto room_beside = [&](uint64_t bytes) -> rt::Task<bool> {
      const int got = co_await osd->store().admit(beside(need, bytes));
      co_return got == 0;
    };
    for (bool room = false; freed < n && !room;) {
      co_await free_one();
      room = co_await room_beside(usual + (10 << 20));
    }
    co_await r.sleep_for(50ms);

    log_from_primary(kEntries);
    EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    EXPECT_GT(OsdTest::leave_free(*osd), usual + 3 * kEntries * 2048);
    EXPECT_TRUE(co_await room_beside(usual)) << "full without the log: this tests nothing";
    const auto t0 = rt::Clock::now();
    auto conn = client();
    const unsigned writes = ends == Ends::kIn ? 6 : 1;
    for (unsigned i = 1; i <= writes; ++i) {  // the last one to the object of the first, and shorter
      const uint64_t bytes = i > 1 && i == writes ? 4096 : size;
      auto m = ceph::make_message<MOSDOp>(0, i, hobject_t(object_t(i == 1 || i == writes ? "w" : "w" + std::to_string(i)), "", CEPH_NOSNAP, 1, pg.pool(), ""),
                                          other, now(),
                                          CEPH_OSD_FLAG_WRITE | (ends == Ends::kNeverFullTry ? CEPH_OSD_FLAG_FULL_TRY : 0), 0);
      m->ops.resize(1);
      m->ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
      m->ops[0].op.extent.length = bytes;
      m->ops[0].indata.append(std::string(bytes, 'w'));
      OsdTest::op(*osd, conn, std::move(m));
    }
    co_await r.sleep_for(1s);
    EXPECT_EQ(osd->stats().ops, 0u) << "took the log's room";
    EXPECT_EQ(osd->stats().failsafe_drops, 0u);
    EXPECT_TRUE(OsdTest::log_waits(*osd));
    if (ends == Ends::kIn) {
      while (freed < n) co_await free_one();
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops == writes; }, 15s)) << osd->stats().ops;
      EXPECT_TRUE(co_await until([&] { return !OsdTest::log_waits(*osd); }, 15s));
      EXPECT_EQ(osd->stats().failsafe_drops, 0u);
      const auto on = osd->store().lookup(ghobject_t(hobject_t(object_t("w"), "", CEPH_NOSNAP, 1, pg.pool(), "")));
      EXPECT_TRUE(on);
      if (on) { EXPECT_EQ(on->size, 4096u); }
    } else if (ends != Ends::kOsdStops) {
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops + osd->stats().failsafe_drops; }, 15s));
      const double took = std::chrono::duration<double>(rt::Clock::now() - t0).count();
      EXPECT_GT(took, 6);
      EXPECT_LT(took, 9);
      EXPECT_EQ(osd->stats().failsafe_drops, ends == Ends::kNeverFullTry ? 0u : 1u);
      EXPECT_FALSE(osd->store().lookup(ghobject_t(hobject_t(object_t("w"), "", CEPH_NOSNAP, 1, pg.pool(), ""))));
      EXPECT_TRUE(OsdTest::log_waits(*osd));
    }
    conn.reset();
  });
}

// Behind a log that waits comes the one of the next interval. Deletes of other PGs go on.
TEST_F(LogRoomTest, DeletesGoOnWhileLogsWait) {
  run([&]() -> rt::Task<void> {
    change_and_apply({1, 0}, 1);
    log_from_primary(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    co_await fill();
    for (int i = 0; i < 2; ++i) {
      change_and_apply({1}, 1);
      change_and_apply({1, 0}, 1);
      log_from_primary(1000);
      EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
    }
    store::Txn d;
    d.remove(ghobject_t(mine(0)));
    const store::Need n = co_await osd->store().need(d);
    int got = 1;
    rt::spawn_fn([&]() -> rt::Task<void> { got = co_await osd->store().admit(n); });
    EXPECT_TRUE(co_await until([&] { return got != 1; })) << "waits for the room that it makes";
    EXPECT_EQ(got, 0);
  });
}

// No room to the end: the OSD says so in its store and stops. The next start does not
// boot; if the operator asks for it, it does, and the note stays: until the log is in.
// As a replica, and as the primary: there a client's op waits, and gets no answer.
class StopsShortTest : public TurnsTest, public ::testing::WithParamInterface<std::tuple<bool, bool>> {};
INSTANTIATE_TEST_SUITE_P(BootWithoutRoomAsPrimary, StopsShortTest, ::testing::Combine(::testing::Bool(), ::testing::Bool()));
TEST_P(StopsShortTest, AndTheNextStart) {
  const auto [boot_without_room, primary] = GetParam();
  g_ctx->_conf.set_val_or_die("osd_mon_shutdown_timeout", "0.2");
  int stops = 0, n = 0, starts = 0;
  configure = [&](OsdConfig& c) {
    c.log_wait = 700ms;
    c.on_stop_short = [&] { ++stops; };
    c.boot_without_room = starts++ > 0 && boot_without_room;
  };
  run([&]() -> rt::Task<void> {
    auto log = [&](int entries) -> rt::Task<void> {
      if (primary) {
        co_await peer(pg, entries);
      } else {
        log_from_primary(entries);
      }
    };
    if (primary) both_ours(spg_t(pg_t(1, pg.pool())));
    else change_and_apply({1, 0}, 1);
    co_await log(50);
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    if (primary) EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    n = co_await fill();
    change_and_apply({1}, 1);
    if (primary) change_and_apply({0, 1}, 0);
    else change_and_apply({1, 0}, 1);
    co_await log(1000);
    if (primary) {
      EXPECT_TRUE(co_await until([&] { return OsdTest::log_waits(*osd); })) << state();
      ask(pg, 2001, 2003);  // (not in the log: one that we miss would wait for its recovery anyway)
      EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
    }
    EXPECT_TRUE(co_await until([&] { return stops == 1; })) << state();
    EXPECT_EQ(entries_on_disk(), 50u);
    if (primary) {
      EXPECT_FALSE(active(pg)) << state();
      EXPECT_EQ(OsdTest::ops_held(*osd, pg), 3u);
      EXPECT_EQ(osd->stats().ops, 0u) << "answered";
    }
    EXPECT_TRUE(co_await noted_short(osd->store()));
    EXPECT_FALSE(OsdTest::is_short(*osd)) << "that is for the next start";
    conn.reset();
  }, {}, [&]() -> rt::Task<void> {
    EXPECT_TRUE(OsdTest::is_short(*osd));
    EXPECT_EQ(OsdTest::may_boot(*osd), boot_without_room);
    OsdTest::room_loop(*osd);
    co_await r.sleep_for(1200ms);
    EXPECT_TRUE(OsdTest::is_short(*osd));
    EXPECT_TRUE(co_await noted_short(osd->store()));
    if (boot_without_room) {  // the PG's log changes, though there is no room by the note: it is in
      auto on = osd->store().lookup(ghobject_t(pg.make_pgmeta_oid()));
      pg_info_t i = info_on_disk();
      i.last_update.version += 1;
      ceph::bufferlist b;
      encode(i, b);
      store::Txn t;
      t.omap_setkeys(ghobject_t(pg.make_pgmeta_oid()), {{std::string(info_key), b}});
      EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
    } else {
      for (int k = 0; k < n; ++k) {
        store::Txn t;
        t.remove(ghobject_t(mine(k)));
        EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      }
    }
    EXPECT_TRUE(co_await until([&] { return !OsdTest::is_short(*osd); }));
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    EXPECT_FALSE(osd->store().lookup(short_note_oid()));
  });
  EXPECT_EQ(stops, 1);
}

// An OSD that stopped for want of room does not boot, until there is some: by itself (what
// others left goes), as its pool is deleted, or as its PG is removed. kInSeveral: by itself, for a
// log that needs more than the store has in one transaction, but goes in in several (#213).
enum { kItself, kPool, kPg, kInSeveral };
class NotedShortTest : public LogRoomTest, public ::testing::WithParamInterface<int> {};
INSTANTIATE_TEST_SUITE_P(RoomBy, NotedShortTest, ::testing::Values(kItself, kPool, kPg, kInSeveral));
TEST_P(NotedShortTest, BootsOnceThereIsRoom) {
  const int by = GetParam();
  store::Need need;
  need.keys = 100;
  need.bytes = 10 << 20;
  run([&]() -> rt::Task<void> {
    EXPECT_TRUE(OsdTest::is_short(*osd));
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    co_await r.sleep_for(20ms);
    const int n = co_await fill();
    OsdTest::room_loop(*osd);
    co_await r.sleep_for(1200ms);  // (it looks every second)
    EXPECT_FALSE(OsdTest::may_boot(*osd));
    EXPECT_TRUE(co_await noted_short(osd->store()));
    // Out, with noin: it may, and has no room yet.
    change_and_apply({1}, 1, [](OSDMap::Incremental& i) {
      i.new_weight[0] = CEPH_OSD_OUT;
      i.new_state[0] = CEPH_OSD_NOIN;
    });
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    change_and_apply({0}, 0, [](OSDMap::Incremental& i) {
      i.new_weight[0] = CEPH_OSD_IN;
      i.new_state[0] = CEPH_OSD_NOIN;
    });
    EXPECT_FALSE(OsdTest::may_boot(*osd));
    if (by == kItself || by == kInSeveral) {
      for (int i = 0; i < n; ++i) {
        store::Txn t;
        t.remove(ghobject_t(mine(i)));
        EXPECT_EQ(co_await osd->store().commit(std::move(t)), 0);
      }
    } else if (by == kPool) {
      change({}, 0, [&](OSDMap::Incremental& i) { i.old_pools.insert(pg.pool()); });
      OsdTest::apply(*osd, map);
    } else {
      change_and_apply({1}, 1);
      OsdTest::remove(*osd, pg, 1, now());
    }
    EXPECT_TRUE(co_await until([&] { return !OsdTest::is_short(*osd); })) << osd->store().fullness();
    EXPECT_TRUE(OsdTest::may_boot(*osd));
    EXPECT_FALSE(co_await noted_short(osd->store()));
    if (by == kPool || by == kPg) EXPECT_TRUE(co_await until([&] { return !osd->find_pg(pg); })) << state();
  }, [&](store::Store& s) -> rt::Task<void> {
    // Of a PG that stays, or (kPg, kPool) of the one that goes.
    const spg_t noted = by == kItself || by == kInSeveral ? spg_t(pg_t(1, 77)) : pg;
    ceph::bufferlist b;
    encode(pg_info_t(noted), b);
    store::Txn t;
    t.omap_setkeys(ghobject_t(noted.make_pgmeta_oid()), {{std::string(info_key), b}});
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    if (by == kInSeveral) {
      need.bytes = 2 * s.data_size();
      EXPECT_EQ(co_await note_short(s, noted, {need, 10 << 20, {}}), 0);
    } else {
      EXPECT_EQ(co_await note_short(s, noted, need), 0);
    }
  });
}

// The OSD booted, as there was room by the note, and the log is refused all the same: the next note
// asks for more than that one. But not if the log went in, and it is a later one that has no room.
class ShortAgainTest : public LogRoomTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(OneWentIn, ShortAgainTest, ::testing::Bool());
TEST_P(ShortAgainTest, AsksForMore) {
  g_ctx->_conf.set_val_or_die("osd_mon_shutdown_timeout", "0.2");
  store_size = 256 << 20;
  int stops = 0;
  configure = [&](OsdConfig& c) {
    c.log_wait = 700ms;
    c.on_stop_short = [&] { ++stops; };
  };
  const uint64_t was = 20 << 20;  // (more than the log has)
  run([&]() -> rt::Task<void> {
    EXPECT_TRUE(OsdTest::is_short(*osd));
    OsdTest::room_loop(*osd);
    EXPECT_TRUE(co_await until([&] { return !OsdTest::is_short(*osd); }));
    change_and_apply({1, 0}, 1);
    log_from_primary(50);  // (a small one going in says nothing)
    EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 50; })) << state();
    if (GetParam()) {
      change_and_apply({1}, 1);
      change_and_apply({1, 0}, 1);
      log_from_primary(1100);
      EXPECT_TRUE(co_await until([&] { return entries_on_disk() == 1100; })) << entries_on_disk() << " " << state();
    }
    co_await fill();
    change_and_apply({1}, 1);
    change_and_apply({1, 0}, 1);
    log_from_primary(1000);
    EXPECT_TRUE(co_await until([&] { return stops == 1; })) << state();
    const auto noted = co_await noted_short(osd->store());
    EXPECT_TRUE(noted);
    if (!noted) co_return;
    EXPECT_EQ(noted->logs.count(pg), 1u);
    if (!noted->logs.count(pg)) co_return;
    const LogNeed& now = noted->logs.at(pg);
    EXPECT_GE(now.bytes_in_several, 1u << 20) << "this tests nothing";
    if (GetParam()) EXPECT_LT(now.bytes_in_several, was);
    else EXPECT_GT(now.bytes_in_several, was);
  }, [&](store::Store& s) -> rt::Task<void> {
    ceph::bufferlist b;
    encode(pg_info_t(pg), b);
    store::Txn t;
    t.omap_setkeys(ghobject_t(pg.make_pgmeta_oid()), {{std::string(info_key), b}});
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    store::Need need;
    need.keys = 100;
    need.bytes = was;
    EXPECT_EQ(co_await note_short(s, pg, {need, was, {}}), 0);
  });
  EXPECT_EQ(stops, 1);
}

// ---- the records of writes (op_history.h, #104), as `ceph tell osd.N dump_historic_ops` and the like show them

class RecordsTest : public TurnsTest {
 protected:
  using Texts = std::vector<std::string>;
  struct Shown {
    std::string what;     // its description
    Texts events, store;  // the OSD's, and those that begin with "store: ", without that
    std::map<std::string, std::pair<int, double>> tags;  // how often, and for how long
  };
  RecordsTest() {
    g_ctx->_conf.set_val_or_die("osd_op_history_size", "1000");  // fast ones too: the usual 20 are the slowest
    configure = [this](OsdConfig& cfg) { cfg.store_opts.hold_ckpt = [this] { return hold; }; };
  }
  ~RecordsTest() {
    g_ctx->_conf.rm_val("osd_enable_op_tracker");
    g_ctx->_conf.rm_val("osd_op_history_size");
  }
  static std::string text_at(const std::string& s, size_t at) { return s.substr(at, s.find('"', at) - at); }
  // Calls f with where each text begins that follows `key`.
  static void each(const std::string& s, const std::string& key, std::function<void(size_t)> f) {
    for (size_t at = 0; (at = s.find(key, at)) != s.npos;) f(at += key.size());
  }
  static double number(const std::string& s, const std::string& key, size_t from) {
    const size_t at = s.find(key, from);
    return at == s.npos ? -1 : std::stod(s.substr(at + key.size(), 30));
  }
  // Those of this client request; its number is in the description.
  rt::Task<std::vector<Shown>> dump(HistoryDump how, int tid) {
    int rc = 1;
    std::string all;
    OsdTest::dump(*osd, how, [&](int r, const std::string&, ceph::bufferlist b) { rc = r, all = b.to_str(); });
    EXPECT_TRUE(co_await until([&] { return rc != 1; }));
    std::vector<size_t> begins;
    each(all, "\"description\":\"", [&](size_t at) { begins.push_back(at); });
    begins.push_back(all.size());
    std::vector<Shown> out;
    for (size_t i = 0; i + 1 < begins.size(); ++i) {
      const std::string one = all.substr(begins[i], begins[i + 1] - begins[i]);
      Shown x;
      x.what = text_at(one, 0);
      if (x.what.find("(client.7.0:" + std::to_string(tid) + " ") == x.what.npos) continue;
      each(one, "\"event\":\"", [&](size_t at) {
        const std::string e = text_at(one, at);
        e.starts_with("store: ") ? x.store.push_back(e.substr(7)) : x.events.push_back(e);
      });
      each(one, "\"tag\":\"", [&](size_t at) {
        x.tags[text_at(one, at)] = {int(number(one, "\"count\":", at)), number(one, "\"duration\":", at)};
      });
      out.push_back(std::move(x));
    }
    co_return out;
  }
  // The only one of this request: in the history once it has ended, or in flight.
  rt::Task<Shown> past(int tid) {
    std::vector<Shown> v;
    for (int i = 0; i < 1000 && v.empty(); ++i) {
      v = co_await dump(HistoryDump::kArrived, tid);
      if (v.empty()) co_await r.sleep_for(5ms);
    }
    EXPECT_EQ(v.size(), 1u) << tid;
    const auto still = co_await dump(HistoryDump::kInFlight, tid);
    EXPECT_TRUE(still.empty()) << tid;
    if (v.empty()) co_return Shown{};
    co_return v[0];
  }
  // In flight, once that is its last event, and the last of the store's if given.
  rt::Task<Shown> in_flight(int tid, std::string last, std::string of_store = "") {
    std::vector<Shown> v;
    bool there = false;
    for (const auto end = rt::Clock::now() + 5s; !there && rt::Clock::now() < end;) {
      v = co_await dump(HistoryDump::kInFlight, tid);
      there = v.size() == 1 && !v[0].events.empty() && v[0].events.back() == last &&
              (of_store.empty() || (!v[0].store.empty() && v[0].store.back() == of_store));
      if (!there) co_await r.sleep_for(1ms);
    }
    EXPECT_TRUE(there) << tid << " never came to: " << last << " " << of_store;
    if (v.empty()) co_return Shown{};
    co_return v[0];
  }
  // It has ended, and is not in the history.
  rt::Task<void> not_kept(int tid) {
    bool gone = false;
    for (const auto end = rt::Clock::now() + 5s; !gone && rt::Clock::now() < end;) {
      const auto v = co_await dump(HistoryDump::kInFlight, tid);
      gone = v.empty();
      if (!gone) co_await r.sleep_for(1ms);
    }
    EXPECT_TRUE(gone) << tid;
    const auto v = co_await dump(HistoryDump::kArrived, tid);
    EXPECT_TRUE(v.empty()) << tid;
  }

  hobject_t object(const std::string& name) { return hobject_t(object_t(name), "", CEPH_NOSNAP, pg.ps(), pg.pool(), ""); }
  void send(int tid, const std::string& name, int what, std::function<void(OSDOp&)> f = {}, int flags = CEPH_OSD_FLAG_WRITE) {
    send(tid, object(name), what, std::move(f), flags);
  }
  void send(int tid, const hobject_t& oid, int what, std::function<void(OSDOp&)> f = {}, int flags = CEPH_OSD_FLAG_WRITE) {
    if (!conn) conn = client();
    auto m = ceph::make_message<MOSDOp>(0, tid, oid, pg, now(), flags, 0);
    m->set_src(entity_name_t::CLIENT(7));
    m->set_recv_stamp(ceph_clock_now());
    m->ops.resize(1);
    m->ops[0].op.op = what;
    if (f) f(m->ops[0]);
    OsdTest::op(*osd, conn, std::move(m));
  }
  void write(int tid, const std::string& name, int flags = 0) {
    send(tid, name, CEPH_OSD_OP_WRITEFULL, [](OSDOp& o) {
      o.op.extent.length = 4096;
      o.indata.append(std::string(4096, 'w'));
    }, CEPH_OSD_FLAG_WRITE | flags);
  }
  // One copy, on a store of our own.
  rt::Task<void> alone() {
    change_and_apply({0}, 0);
    create();
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
  }
  // We are the primary, and osd.1 has the other copy.
  rt::Task<void> two() {
    both_ours(spg_t(pg_t(1, pg.pool())));
    co_await peer(pg, 5);
    EXPECT_TRUE(co_await until([&] { return active(pg); })) << state();
    answer(0, 64 << 20, false);
  }
  // As two(), and nothing is missing anywhere: only a clean PG lets the replicas answer clients.
  rt::Task<void> two_clean() {
    co_await alone();
    change_and_apply({0, 1}, 0, [&](OSDMap::Incremental& i) {
      auto* p = i.get_new_pool(pg.pool(), map->get_pg_pool(pg.pool()));
      p->size = 2;
      p->last_change = i.epoch;
    });
    pg_info_t info(pg);
    info.history = history(now());
    const pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), info, PastIntervals(), PG_FEATURE_CLASSIC_ALL);
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL)));
    EXPECT_TRUE(co_await until([&] { return state().find("Started/Primary/Active") != std::string::npos; })) << state();
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), MInfoRec(pg_shard_t(1), info, now())));
    EXPECT_TRUE(co_await until([&] { return clean(); })) << state();
    answer(0, 64 << 20, false);
  }
  // osd.1 has that write (0: none), and says how much room it has.
  // client_too: it has answered the client as well (fan-out).
  void answer(ceph_tid_t repop, uint64_t room, bool behind_log, bool client_too = false) {
    auto q = ceph::make_message<MOSDRepOp>(osd_reqid_t(), pg_shard_t(0), pg, hobject_t(), CEPH_OSD_FLAG_ONDISK, now(),
                                           now(), repop, eversion_t());
    auto m = ceph::make_message<MOSDRepOpReply>(q.get(), pg_shard_t(1), 0, now(), now(),
                                                CEPH_OSD_FLAG_ONDISK | (behind_log ? net::kRepBehindLog : 0) |
                                                    (client_too ? net::kRepAckClient : 0));
    m->result = room_to_result(room);
    osd->find_pg(pg)->handle_repop_reply(m);
  }
  // osd.1 is the primary, with the map of epoch e, and sends us a write.
  void repop(int tid, const std::string& name, epoch_t e) {
    const eversion_t v(e, osd->find_pg(pg)->ps().get_info().last_update.version + 1);
    const osd_reqid_t reqid(entity_name_t::CLIENT(7), 0, tid);
    auto m = ceph::make_message<MOSDRepOp>(reqid, pg_shard_t(1), pg, object(name), CEPH_OSD_FLAG_ONDISK, e, e, tid, v);
    ObjectStore::Transaction t;
    ceph::bufferlist data, p, d;
    data.append(std::string(4096, 'r'));
    t.write(coll_t(pg), ghobject_t(object(name)), 0, data.length(), data);
    t.encode(p, d, CEPH_FEATURES_ALL);
    if (d.length()) m->set_txn_payload(p), m->set_data(d);
    else m->set_data(p);
    ceph::encode(std::vector<pg_log_entry_t>{pg_log_entry_t(pg_log_entry_t::MODIFY, object(name), v, eversion_t(), v.version,
                                                            reqid, utime_t(), 0)}, m->logbl);
    m->encode_payload(CEPH_FEATURES_ALL);
    auto got = ceph::make_message<MOSDRepOp>();  // as it comes: the object is not read yet
    got->set_header(m->get_header());
    got->set_payload(m->get_payload());
    got->set_middle(m->get_middle());
    got->set_data(m->get_data());
    got->decode_payload();
    got->set_src(entity_name_t::OSD(1));
    got->set_recv_stamp(ceph_clock_now());
    OsdTest::repop(*osd, std::move(got));
  }
  void tracker(bool on) {
    g_ctx->_conf.set_val_or_die("osd_enable_op_tracker", on ? "true" : "false");
    OsdTest::look_at_history_options(*osd);
  }
  bool there(const std::string& name) { return osd->store().lookup(ghobject_t(object(name))) != nullptr; }

  const Texts stored{"commit began", "applied", "written", "durable"};
  bool hold = false;  // checkpoints stand still
};

TEST_F(RecordsTest, AWriteOfOneCopy) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    write(1, "o");
    const Shown w = co_await past(1);
    EXPECT_EQ(w.events, (Texts{"initiated", "reached_pg", "started", "op_commit", "commit_sent"}));
    EXPECT_EQ(w.store, stored);
    EXPECT_TRUE(w.tags.empty()) << w.tags.begin()->first;
    EXPECT_TRUE(w.what.starts_with("osd_op(client.7.0:1 ")) << w.what;
    EXPECT_NE(w.what.find("writefull 0~4096"), w.what.npos) << w.what;
    EXPECT_TRUE(there("o"));
    // Refused: it is answered, and never got to the store.
    send(2, "none", CEPH_OSD_OP_DELETE);
    const Shown d = co_await past(2);
    EXPECT_EQ(d.events, (Texts{"initiated", "reached_pg", "started", "commit_sent"}));
    EXPECT_TRUE(d.store.empty());
    // A read is not in the history.
    const uint64_t n = osd->stats().ops;
    send(3, "o", CEPH_OSD_OP_STAT, {}, CEPH_OSD_FLAG_READ);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops > n; }));
    co_await not_kept(3);
    conn.reset();
  });
}

// The replicas answer the client (net/fanout.h): our word to it is its answer from us.
TEST_F(RecordsTest, AnsweredByTheReplicas) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    write(1, "o", int(net::kOpFanout));
    const Shown w = co_await past(1);
    EXPECT_EQ(osd->stats().fanout_replies, 1u);
    EXPECT_EQ(w.events, (Texts{"initiated", "reached_pg", "started", "op_commit", "commit_sent"}));
    EXPECT_EQ(w.store, stored);
    conn.reset();
  });
}

// With another copy, whose answer comes after ours: that is the end, and the op was answered all the same.
TEST_F(RecordsTest, AnsweredByTheReplicasOfTwoCopies) {
  run([&]() -> rt::Task<void> {
    co_await two_clean();
    write(1, "o", int(net::kOpFanout));
    const Shown meanwhile = co_await in_flight(1, "commit_sent", "durable");
    EXPECT_EQ(osd->stats().fanout_replies, 1u);
    EXPECT_EQ(meanwhile.events, (Texts{"initiated", "reached_pg", "started", "sub_op_sent", "op_commit", "commit_sent"}));
    answer(OsdTest::last_repop(*osd->find_pg(pg)), 64 << 20, false, true);
    const Shown w = co_await past(1);
    EXPECT_EQ(w.events, (Texts{"initiated", "reached_pg", "started", "sub_op_sent", "op_commit", "commit_sent",
                               "sub_op_commit_rec from osd.1"}));
    EXPECT_EQ(w.store, stored);
    // osd.1 could not answer the client: we do, a second time.
    write(2, "o", int(net::kOpFanout));
    co_await in_flight(2, "commit_sent", "durable");
    answer(OsdTest::last_repop(*osd->find_pg(pg)), 64 << 20, false);
    const Shown again = co_await past(2);
    EXPECT_EQ(osd->stats().fanout_replies, 2u);
    EXPECT_EQ(again.events, (Texts{"initiated", "reached_pg", "started", "sub_op_sent", "op_commit", "commit_sent",
                                   "sub_op_commit_rec from osd.1", "commit_sent"}));
    change_and_apply({1}, 1);
    conn.reset();
  });
}

// No checkpoint gets on, and the log is full: the write that waits says so while it waits, and later for how long.
TEST_F(RecordsTest, AFullLog) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    hold = true;
    int tid = 0;
    bool waits = false;
    while (!waits && tid < 200) {
      const uint64_t n = osd->stats().ops;
      ++tid;
      send(tid, "o" + std::to_string(tid), CEPH_OSD_OP_OMAPSETVALS, [](OSDOp& o) {
        ceph::bufferlist v;
        v.append(std::string(100000, 'v'));
        encode(std::map<std::string, ceph::bufferlist>{{"k", v}}, o.indata);
      });
      EXPECT_TRUE(co_await until([&] { return osd->stats().ops > n || osd->store().stats().waiting; })) << tid;
      waits = osd->store().stats().waiting;
    }
    EXPECT_TRUE(waits) << "the log is never full: this tests nothing";
    const Shown meanwhile = co_await in_flight(tid, "started", "waiting, log_wait");
    co_await r.sleep_for(50ms);  // (so long it waits at least: below)
    EXPECT_EQ(meanwhile.events, (Texts{"initiated", "reached_pg", "started"}));
    EXPECT_EQ(meanwhile.store, (Texts{"commit began", "waiting, log_wait"}));
    hold = false;
    const Shown w = co_await past(tid), before = co_await past(tid - 1);
    EXPECT_EQ(w.events, (Texts{"initiated", "reached_pg", "started", "op_commit", "commit_sent"}));
    EXPECT_EQ(std::count(w.store.begin(), w.store.end(), "waiting, log_wait"), 1);
    EXPECT_TRUE(!w.store.empty() && w.store.back() == "durable") << w.store.size();
    EXPECT_TRUE(w.tags.count("log_wait"));
    if (w.tags.count("log_wait")) {
      EXPECT_GE(w.tags.at("log_wait").first, 1);
      EXPECT_GE(w.tags.at("log_wait").second, 0.05);
      EXPECT_LT(w.tags.at("log_wait").second, 60);
    }
    EXPECT_FALSE(before.tags.count("log_wait"));
    EXPECT_EQ(before.store, stored);
    conn.reset();
  });
}

// Two copies: when it went to osd.1, and when osd.1 had it, which comes last here.
TEST_F(RecordsTest, AWriteOfTwoCopies) {
  run([&]() -> rt::Task<void> {
    co_await two();
    write(1, "o");
    const Shown meanwhile = co_await in_flight(1, "op_commit", "durable");
    EXPECT_EQ(meanwhile.events, (Texts{"initiated", "reached_pg", "started", "sub_op_sent", "op_commit"}));
    EXPECT_EQ(meanwhile.store, stored);
    answer(OsdTest::last_repop(*osd->find_pg(pg)), 64 << 20, false);
    const Shown w = co_await past(1);
    EXPECT_EQ(w.events, (Texts{"initiated", "reached_pg", "started", "sub_op_sent", "op_commit",
                               "sub_op_commit_rec from osd.1", "commit_sent"}));
    conn.reset();
  });
}

// What can hold up an op before it runs, but for a map and its PG (osd_maps_test).
TEST_F(RecordsTest, WhatTheyWaitFor) {
  run([&]() -> rt::Task<void> {
    co_await two();
    answer(0, 0, true);  // osd.1 writes a PG log, and has no room meanwhile
    write(1, "o");
    const Shown room = co_await in_flight(1, "waiting for room");
    EXPECT_EQ(room.events, (Texts{"initiated", "reached_pg", "started", "waiting for room"}));
    answer(0, 64 << 20, false);
    co_await in_flight(1, "op_commit");
    answer(OsdTest::last_repop(*osd->find_pg(pg)), 64 << 20, false);
    const Shown went = co_await past(1);
    EXPECT_EQ(went.events, (Texts{"initiated", "reached_pg", "started", "waiting for room", "sub_op_sent", "op_commit",
                                  "sub_op_commit_rec from osd.1", "commit_sent"}));

    OsdTest::scrubs_all(*osd->find_pg(pg));
    write(2, "o");
    send(3, "o", CEPH_OSD_OP_STAT, {}, CEPH_OSD_FLAG_READ);
    send(4, logged(at[pg], 1, pg), CEPH_OSD_OP_STAT, {}, CEPH_OSD_FLAG_READ);  // osd.1 has it, we do not
    const Shown scrub = co_await in_flight(2, "waiting for scrub");
    const Shown older = co_await in_flight(3, "waiting for older ops on the object");
    const Shown missing = co_await in_flight(4, "waiting for missing object");
    EXPECT_EQ(scrub.events, (Texts{"initiated", "reached_pg", "waiting for scrub"}));
    EXPECT_EQ(older.events, (Texts{"initiated", "reached_pg", "waiting for older ops on the object"}));
    EXPECT_EQ(missing.events, (Texts{"initiated", "reached_pg", "waiting for missing object"}));
    OsdTest::scrubbed(*osd->find_pg(pg));
    // One record, though it began twice.
    co_await in_flight(2, "op_commit");
    answer(OsdTest::last_repop(*osd->find_pg(pg)), 64 << 20, false);
    const Shown again = co_await past(2);
    EXPECT_EQ(again.events, (Texts{"initiated", "reached_pg", "waiting for scrub", "reached_pg", "started", "sub_op_sent",
                                   "op_commit", "sub_op_commit_rec from osd.1", "commit_sent"}));
    change_and_apply({1}, 1);
    conn.reset();
  });
}

TEST_F(RecordsTest, OnAReplica) {
  run([&]() -> rt::Task<void> {
    co_await alone();
    change_and_apply({1, 0}, 1);
    EXPECT_TRUE(co_await until([&] {
      const PG* p = osd->find_pg(pg);
      return p && p->ps().get_osdmap_epoch() == now() && !p->ps().is_primary();
    })) << state();
    repop(1, "o", now());
    const Shown w = co_await past(1);
    EXPECT_TRUE(w.what.starts_with("osd_repop(client.7.0:1 ")) << w.what;
    EXPECT_EQ(w.events, (Texts{"initiated", "started", "op_commit", "commit_sent"}));
    EXPECT_EQ(w.store, stored);
    EXPECT_TRUE(there("o"));

    // osd.1 has a newer map than we.
    repop(2, "later", now() + 1);
    const Shown waits = co_await in_flight(2, "waiting for a newer map");
    EXPECT_EQ(waits.events, (Texts{"initiated", "waiting for a newer map"}));
    EXPECT_NE(waits.what.find("later"), waits.what.npos) << waits.what;
    change_and_apply({1, 0}, 1);
    const Shown came = co_await past(2);
    EXPECT_EQ(came.events, (Texts{"initiated", "waiting for a newer map", "started", "op_commit", "commit_sent"}));
    EXPECT_EQ(came.store, stored);
    EXPECT_TRUE(there("later"));

    // Off: nothing is recorded, and all goes as before.
    tracker(false);
    repop(3, "unseen", now() + 1);
    change_and_apply({1, 0}, 1);
    EXPECT_TRUE(co_await until([&] { return there("unseen"); }));
    tracker(true);
    co_await not_kept(3);

    // In the map that comes osd.1 is not the primary any more: dropped.
    repop(4, "dropped", now() + 1);
    change_and_apply({2, 0}, 2);
    const Shown dropped = co_await past(4);
    EXPECT_EQ(dropped.events, (Texts{"initiated", "waiting for a newer map", "done"}));
    EXPECT_FALSE(there("dropped"));
  });
}

}  // namespace
}  // namespace nvosd::osd

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"auth_cluster_required", "none"}, {"auth_service_required", "none"}, {"auth_client_required", "none"},
      {"mon_host", "127.0.0.1:1"}, {"log_file", ""}, {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
