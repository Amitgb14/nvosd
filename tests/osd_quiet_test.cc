// The cluster flags (osd/map_flags.h) in an Osd of its own (one core, no monitors): scrub and
// snapshot trimming, and recovery and backfill to an OSD that only this test plays. And what
// a client says about its use of the data (osd/cache_hint.h), and class calls in one message.
#include <gtest/gtest.h>
#include <malloc.h>

#include <algorithm>
#include <functional>
#include <map>
#include <memory>
#include <random>

#include "cls/log/cls_log_ops.h"
#include "cls/version/cls_version_ops.h"
#include "global/global_init.h"
#include "messages/MLog.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDScrub2.h"
#include "osd/op_caps.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/push.h"
#include "rt/reactor.h"
#include "store/store.h"
#include "client_end.h"
#include "temp_file.h"

using namespace std::chrono_literals;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;
}

namespace nvosd::net {
struct Msgr2ConnTest {
  static void features(Msgr2Conn& c) { c.features_ = CEPH_FEATURES_ALL; }  // as after a handshake
};
}  // namespace nvosd::net

namespace nvosd::osd {

struct OsdTest {
  static void pusher(Osd& o, std::unique_ptr<oob::Pusher> p) { o.sh_.pusher = std::move(p); }
  static void apply(Osd& o, OSDMapRef m) { o.apply_maps({std::move(m)}, {.up = true, .up_epoch = 1}); }
  static void event(Osd& o, spg_t pg, PGPeeringEventRef e) { o.run_pg_event(pg, std::move(e)); }
  static void op(Osd& o, std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> m) {
    o.dispatch_op(std::move(c), std::move(m));
  }
  static net::Msgr2Server& server(Osd& o) { return *o.server_; }
  static uint64_t reads_repaired(Osd& o) { return o.sh_.reads_repaired; }
  static void send_clog(Osd& o) { o.sh_.send_clog(true); }  // (each second, by itself)
  static void new_session(Osd& o) { o.sh_.mon->on_connect(); }
  static bool scrub(Osd& o, utime_t now) { return o.start_next_scrub(now); }
  static void remove(Osd& o, spg_t pg, int from, epoch_t e) { o.handle_pg_remove(pg, from, e); }
  static void stats(Osd& o) { rt::spawn(o.stats_loop()); }
  static void from_mgr(Osd& o, spg_t pg, epoch_t e, bool deep, bool repair) {
    std::vector<spg_t> pgs{pg};
    o.handle_mon_message(ceph::make_message<MOSDScrub2>(uuid_d(), e, pgs, repair, deep));
  }
  // The PG goes while a message's op waits: what do_ops() says, and the PG's version it took.
  static rt::Task<std::pair<int, uint64_t>> ops_while_removed(Osd& o, spg_t pg, std::shared_ptr<net::Msgr2Conn> c,
                                                              ceph::ref_t<MOSDOp> m) {
    Osd::WriteOut w;
    int r = 1;
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      r = co_await o.do_ops(*o.find_pg(pg), *m, c, true, &w);
      done = true;
    });
    EXPECT_FALSE(done) << "it did not wait";
    EXPECT_EQ(o.pgs_.erase(pg), 1u);
    --o.sh_.total_pgs;
    while (!done) co_await o.reactor_.sleep_for(std::chrono::microseconds(100));
    co_return std::pair(r, w.ctx->pg_user_version);
  }
  static void trim(Osd& o) { rt::spawn(o.snap_trim_loop()); }
};

namespace {

constexpr int kOsds = 3;

// The monitors, as far as the cluster log goes: they get it, and nobody else is there.
struct LogMon : MonSession {
  using MonSession::MonSession;
  uuid_d fsid() const override { return there ? cluster() : uuid_d(); }
  static uuid_d cluster() {
    uuid_d u;
    u.parse("11111111-2222-3333-4444-555555555555");
    return u;
  }
  void send(Message* m) override {
    ceph::ref_t<Message> ref(m, false);
    if (m->get_type() != MSG_LOG) return;
    std::lock_guard l(lock);
    if (ceph::ref_cast<MLog>(ref)->fsid != cluster()) {  // the monitors drop it, and say nothing
      ++dropped;
      return;
    }
    for (auto& e : ceph::ref_cast<MLog>(ref)->entries) entries.push_back(e);
    if (!answers) return;
    late.emplace_back([this, last = entries.back().seq] {
      std::this_thread::sleep_for(100ms);
      ++answered;
      on_log_ack(last);
    });
  }
  int count(const std::string& what, clog_type prio) const {
    std::lock_guard l(lock);
    return std::count_if(entries.begin(), entries.end(), [&](auto& e) {
      return e.prio == prio && e.msg.find(what) != std::string::npos;
    });
  }
  mutable std::mutex lock;  // (it comes on the session's thread)
  std::vector<LogEntry> entries;
  std::atomic<bool> there = true;  // the monitors' map
  std::atomic<int> dropped = 0;
  std::atomic<bool> answers = false;  // 0.1 s later
  std::atomic<int> answered = 0;
  std::vector<std::jthread> late;
};

// A connection to a monitor, as the messenger shows it to a dispatcher.
struct MonCon : Connection {
  MonCon() : Connection(g_ctx.get(), nullptr) { set_peer_type(CEPH_ENTITY_TYPE_MON); }
  bool is_connected() override { return true; }
  int send_msg(MessageRef&&) override { return 0; }
  void shutdown() override {}
  void send_keepalive() override {}
  void mark_down() override {}
  void mark_disposable() override {}
  entity_addr_t get_peer_socket_addr() const override { return {}; }
};

class QuietTest : public ::testing::Test {
 protected:
  // f with the Osd osd.0; the others are up in the map, and nobody is there.
  void run(int copies, std::function<rt::Task<void>()> f) {
    g_ctx->_conf.set_val_or_die("osd_crush_chooseleaf_type", "0");
    g_ctx->_conf.set_val_or_die("osd_pool_default_size", std::to_string(copies));
    g_ctx->_conf.set_val_or_die("osd_pool_default_min_size", "1");
    uuid_d fsid;
    fsid.generate_random();
    map = std::make_shared<OSDMap>();
    map->build_simple_with_pool(g_ctx.get(), 1, fsid, kOsds, 0, 0);
    pg = spg_t(pg_t(0, map->get_pools().begin()->first));
    change([&](OSDMap::Incremental& i) {
      for (int o = 0; o < kOsds; ++o) {
        i.new_up_client[o] = i.new_up_cluster[o] = address(o);
        i.new_hb_back_up[o] = i.new_hb_front_up[o] = address(o);
        i.new_weight[o] = CEPH_OSD_IN;
        i.new_xinfo[o].features = CEPH_FEATURES_ALL;
      }
    });
    OsdConfig cfg;
    cfg.whoami = 0;
    cfg.public_addrs = address(0);
    cfg.store_path = file.path();
    cfg.store_opts = {.durability = store::Durability::kLab, .log_size = 4 << 20};
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await store::Store::mkfs(cfg.store_path, 64 << 20, cfg.store_opts), 0);
      auto shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 1);
      auto monitors = std::make_unique<LogMon>(g_ctx.get(), 0, cfg.public_addrs, r,
                                                [](ceph::ref_t<Message>) {});
      mon = monitors.get();
      shared->use_mon(std::move(monitors));
      shared->mon_ready();
      auto o = std::make_unique<Osd>(*shared, 0, r);
      shared->shards[0] = o.get();
      osd = o.get();
      std::string err;
      const int m = co_await osd->mount(&err);
      EXPECT_EQ(m, 0) << err;
      if (m == 0) {
        osd->start();
        OsdTest::apply(*osd, map);
        co_await create();
        co_await f();
        on({0});  // (what waits for osd.1 ends)
        co_await r.sleep_for(5ms);
        co_await osd->stop();
        co_await r.sleep_for(50ms);
      }
      // Its timers are still there (a connect that failed tries again): as in nvosd-osd, it goes
      // once the reactor has stopped.
      gone.emplace_back(std::move(shared), std::move(o));
      done = true;
      r.stop();
    });
    r.run();
    EXPECT_TRUE(done);
  }
  rt::Task<void> create() {
    on({0});
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(
                                 now(), now(), NullEvt(), true,
                                 new PGCreateInfo(pg, now(), history(), PastIntervals(), false)));
    EXPECT_TRUE(co_await until([&] { return the_pg() && the_pg()->ps().is_active(); })) << state();
  }
  static entity_addrvec_t address(int o) {  // nobody listens there
    entity_addr_t a;
    a.parse(("v2:127.0.0.1:" + std::to_string(1 + o) + "/1").c_str());
    return entity_addrvec_t(a);
  }
  void change(std::function<void(OSDMap::Incremental&)> f) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*map);
    OSDMap::Incremental i(map->get_epoch() + 1);
    i.fsid = map->get_fsid();
    for (int o = 0; o < kOsds; ++o)
      if (map->is_up(o)) i.new_up_thru[o] = i.epoch;  // as if it had asked for it
    f(i);
    ASSERT_EQ(next->apply_incremental(i), 0);
    map = next;
    if (osd) OsdTest::apply(*osd, map);
  }
  void on(std::vector<int> osds, std::vector<int> temp = {}) {
    change([&](OSDMap::Incremental& i) {
      i.new_pg_upmap[pg.pgid] = mempool::osdmap::vector<int32_t>(osds.begin(), osds.end());
      i.new_primary_temp[pg.pgid] = 0;
      if (!temp.empty()) i.new_pg_temp[pg.pgid] = mempool::osdmap::vector<int32_t>(temp.begin(), temp.end());
    });
  }
  void flags(uint32_t f) {
    change([&](OSDMap::Incremental& i) { i.new_flags = f; });
  }
  void pool_flags(uint64_t f) {
    change([&](OSDMap::Incremental& i) {
      auto& p = i.new_pools[pg.pool()] = *map->get_pg_pool(pg.pool());
      p.flags = (p.flags & ~uint64_t(pg_pool_t::FLAG_NOSCRUB | pg_pool_t::FLAG_NODEEP_SCRUB)) | f;
    });
  }
  epoch_t now() const { return map->get_epoch(); }
  pg_history_t history() const {
    pg_history_t h(now(), utime_t());
    h.same_interval_since = h.same_up_since = h.same_primary_since = now();
    h.last_scrub_stamp = h.last_deep_scrub_stamp = ceph_clock_now();  // (none is due by itself)
    return h;
  }
  PG* the_pg() { return osd->find_pg(pg); }
  rt::Task<bool> until(std::function<bool()> f, rt::Clock::duration in = 3s) {
    const auto end = rt::Clock::now() + in;
    while (!f() && rt::Clock::now() < end) co_await r.sleep_for(100us);
    co_return f();
  }
  std::string state() {
    return the_pg() ? pg_state_string(the_pg()->ps().get_state()) + " " + the_pg()->ps().get_current_state() : "none";
  }
  size_t sent() { return osd->peers().held(1); }

  // ---- a client
  // The i-th object of the PG.
  hobject_t name(int i) {
    const pg_pool_t* pool = map->get_pg_pool(pg.pool());
    for (; int(names.size()) <= i; ++tried) {
      const std::string n = "o" + std::to_string(tried);
      const uint32_t hash = pool->hash_key(n, "");
      if (pool->raw_pg_to_pg(pg_t(hash, pg.pool())) == pg.pgid)
        names.emplace_back(object_t(n), "", CEPH_NOSNAP, hash, pg.pool(), "");
    }
    return names[i];
  }
  rt::Task<void> write(int i, std::vector<snapid_t> snaps = {}) {
    const auto before = osd->stats();
    send_write(i, std::move(snaps));
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops > before.ops; })) << state();
    EXPECT_EQ(osd->stats().errors, before.errors);
  }
  void connect() {
    if (!conn) {
      int fd[2];
      EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
      peer_end = fd[1];
      entity_addr_t a;
      a.parse("v2:10.1.2.3:1234/5");
      conn = std::make_shared<net::Msgr2Conn>(OsdTest::server(*osd), fd[0], a);
      conn->fence = std::make_shared<ClientFence>(entity_addrvec_t(a), [] {});
      AuthCapsInfo any;
      ceph::encode(std::string("allow *"), any.caps);
      conn->osd_caps = parse_caps(any);
    }
  }
  // An op of code, on bytes of the object at off, with flags of its own.
  static OSDOp extent(int code, uint64_t off, uint64_t len, uint32_t flags, const std::string& in = "") {
    OSDOp o;
    o.op.op = code;
    o.op.flags = flags;
    o.op.extent.offset = off;
    o.op.extent.length = len;
    o.indata.append(in);
    o.op.payload_len = in.size();
    return o;
  }
  // One message with these ops on object i, until it is answered.
  // (The message comes back: its ops have their results.)
  rt::Task<ceph::ref_t<MOSDOp>> ask(int i, std::vector<OSDOp> ops, bool writes = false, std::vector<snapid_t> snaps = {}) {
    connect();
    const auto before = osd->stats();
    auto m = ceph::make_message<MOSDOp>(0, ++tid, name(i), pg, now(),
                                        writes ? CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_ONDISK : CEPH_OSD_FLAG_READ,
                                        CEPH_FEATURES_ALL);
    m->set_src(entity_name_t::CLIENT(1));
    m->set_mtime(ceph::real_clock::now());
    m->ops = std::move(ops);
    if (!snaps.empty()) {
      m->set_snap_seq(snaps.front());
      m->set_snaps(snaps);
    }
    OsdTest::op(*osd, conn, m);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops > before.ops; })) << state();
    EXPECT_EQ(osd->stats().errors, before.errors);
    co_return m;
  }
  void send_write(int i, std::vector<snapid_t> snaps = {}) {
    connect();
    auto m = ceph::make_message<MOSDOp>(0, ++tid, name(i), pg, now(), CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_ONDISK,
                                        CEPH_FEATURES_ALL);
    m->set_src(entity_name_t::CLIENT(1));
    ceph::bufferlist b;
    b.append(std::string(100, 'a' + tid % 26));
    auto data = b;
    m->write(0, b.length(), data);
    m->ops.back().indata = b;  // (as it is once decoded)
    m->set_mtime(ceph::real_clock::now());
    if (!snaps.empty()) {
      m->set_snap_seq(snaps.front());
      m->set_snaps(snaps);
    }
    OsdTest::op(*osd, conn, m);
  }
  size_t clones() {  // of all PGs
    hobject_t next;
    size_t n = 0;
    for (auto& o : osd->store().list_range(hobject_t(), hobject_t::get_max(), 10000, &next))
      n += o.pool == int64_t(pg.pool()) && !o.oid.name.empty() && o.snap != CEPH_NOSNAP;
    return n;
  }
  rt::Task<bool> scrub_ends() { return until([&] { return !the_pg()->scrubbing(); }); }
  utime_t scrubbed() { return the_pg()->ps().get_info().history.last_scrub_stamp; }
  utime_t deep_scrubbed() { return the_pg()->ps().get_info().history.last_deep_scrub_stamp; }

  // ---- osd.1, which has nothing of the PG
  template <typename E> void say(E e) {
    OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(now(), now(), e));
  }
  void says_what_it_has(bool backfill) {
    pg_info_t i(pg);
    i.history = the_pg()->ps().get_info().history;
    if (backfill) i.set_last_backfill(hobject_t());
    pg_notify_t n(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, now(), now(), i, PastIntervals(),
                  PG_FEATURE_CLASSIC_ALL);
    say(MNotifyRec(pg, pg_shard_t(1), n, CEPH_FEATURES_ALL));
  }
  // backfill: it needs one. Else what it misses is in the log. moved: the PG is to be there
  // and not here, where it is until then.
  rt::Task<void> joins(bool backfill, bool moved = false) {
    if (moved) on({1}, {0});
    else on({0, 1});
    bool temp = moved;
    const char* end = backfill ? "/Backfilling" : "/Recovering";
    for (int i = 0; i < 2000 && state().find(end) == std::string::npos; ++i) {
      const std::string s = state();
      auto in = [&](const char* w) { return s.find(w) != std::string::npos; };
      if (in("GetInfo")) {
        says_what_it_has(backfill);
      } else if (in("WaitActingChange") && !std::exchange(temp, true)) {
        on({0, 1}, {0});
      } else if (in("/Activating")) {
        auto x = the_pg()->ps().get_info();
        say(MInfoRec(pg_shard_t(1), x, now(), std::nullopt, std::nullopt));
      } else if (in("WaitRemoteRecoveryReserved")) {
        at_start = sent();
        say(RemoteRecoveryReserved());
      } else if (in("WaitRemoteBackfillReserved")) {
        at_start = sent();
        say(RemoteBackfillReserved());
      }
      co_await r.sleep_for(1ms);
    }
    EXPECT_NE(state().find(end), std::string::npos) << state();
  }

  // osd.1 answers whatever it was asked: it has nothing, and stores all it gets.
  void answers(int objects) {
    const pg_shard_t me(1);
    const hobject_t begin = pg.pgid.get_hobj_start();
    std::vector<hobject_t> from{begin};
    for (int i = 0; i < objects; ++i) {
      auto m = ceph::make_message<MOSDPGPushReply>();
      m->from = me;
      m->pgid = pg;
      m->map_epoch = m->min_epoch = now();
      PushReplyOp op;
      op.soid = name(i);
      m->replies.push_back(op);
      the_pg()->handle_push_reply(m);
      from.push_back(list_after(name(i)));
    }
    for (auto& b : from) {
      auto m = ceph::make_message<MOSDPGScan>(MOSDPGScan::OP_SCAN_DIGEST, me, now(), now(), pg, b, hobject_t::get_max());
      ceph::bufferlist none;
      ceph::encode(std::map<hobject_t, eversion_t>(), none);
      m->set_data(none);
      the_pg()->handle_scan(m);
    }
  }

  TempFile file;
  rt::Reactor r;
  std::shared_ptr<OSDMap> map;
  spg_t pg;
  Osd* osd = nullptr;
  std::vector<std::pair<std::unique_ptr<OsdShared>, std::unique_ptr<Osd>>> gone;
  std::shared_ptr<net::Msgr2Conn> conn;
  LogMon* mon = nullptr;
  size_t at_start = 0;  // sent() when recovery or backfill could begin
  int peer_end = -1, tid = 0, tried = 0;
  std::vector<hobject_t> names;
};

// ---- scrub

// Which periodic scrubs begin under which flags, of the cluster and of the pool. All are due.
TEST_F(QuietTest, PeriodicScrubs) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 3; ++i) co_await write(i);
    for (bool pool : {false, true}) {
      auto set = [&](bool shallow, bool deep) {
        if (pool) pool_flags((shallow ? pg_pool_t::FLAG_NOSCRUB : 0) | (deep ? pg_pool_t::FLAG_NODEEP_SCRUB : 0));
        else flags((shallow ? CEPH_OSDMAP_NOSCRUB : 0) | (deep ? CEPH_OSDMAP_NODEEP_SCRUB : 0));
      };
      const utime_t later = ceph_clock_now() + utime_t(100 * 86400, 0);  // (all are due then)
      set(true, true);
      EXPECT_FALSE(OsdTest::scrub(*osd, later));
      EXPECT_TRUE(co_await scrub_ends());
      set(false, true);
      const utime_t deep = deep_scrubbed();
      utime_t before = scrubbed();
      EXPECT_TRUE(OsdTest::scrub(*osd, later));  // the shallow one that is due, too
      EXPECT_TRUE(co_await scrub_ends());
      EXPECT_GT(scrubbed(), before);
      EXPECT_EQ(deep_scrubbed(), deep);
      set(true, false);
      EXPECT_TRUE(OsdTest::scrub(*osd, later));  // noscrub is not for deep ones
      EXPECT_TRUE(co_await scrub_ends());
      EXPECT_GT(deep_scrubbed(), deep);
      set(false, false);
      EXPECT_TRUE(OsdTest::scrub(*osd, later));
      EXPECT_TRUE(co_await scrub_ends());
    }
  });
}

// The flag comes while one runs: a periodic one is given up and does not count, one that was
// asked for goes on; so does one of the kind that the flag is not for.
TEST_F(QuietTest, ScrubGivenUp) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 300; ++i) co_await write(i);  // (a chunk is 64)
    const uint32_t both = CEPH_OSDMAP_NOSCRUB | CEPH_OSDMAP_NODEEP_SCRUB;
    const utime_t later = ceph_clock_now() + utime_t(100 * 86400, 0);
    utime_t before = scrubbed();
    EXPECT_TRUE(OsdTest::scrub(*osd, later));
    flags(CEPH_OSDMAP_NODEEP_SCRUB);
    EXPECT_TRUE(co_await scrub_ends());
    EXPECT_EQ(scrubbed(), before);
    EXPECT_EQ(state().find("scrubbing"), std::string::npos) << state();
    co_await write(1);  // no chunk is left blocked
    flags(0);
    EXPECT_TRUE(OsdTest::scrub(*osd, later));
    flags(CEPH_OSDMAP_NOSCRUB);  // (it is a deep one)
    EXPECT_TRUE(co_await scrub_ends());
    EXPECT_GT(scrubbed(), before);
    before = scrubbed();
    flags(both);
    the_pg()->request_scrub(false, false);
    EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
    flags(both);
    EXPECT_TRUE(co_await scrub_ends());
    EXPECT_GT(scrubbed(), before);
  });
}

// ---- the cluster log

// A deep scrub finds an object that cannot be read: the monitors hear of the object and of the sum.
TEST_F(QuietTest, DamageIsInTheClusterLog) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 3; ++i) co_await write(i);
    osd->store().inject_data_error(name(1), store::Store::ReadFault::kError);
    OsdTest::stats(*osd);
    the_pg()->request_scrub(true, false);
    EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
    const std::string id = stringify(pg);
    EXPECT_TRUE(co_await until([&] { return mon->count("deep-scrub 1 errors", CLOG_ERROR) > 0; }, 10s));
    EXPECT_EQ(mon->count(id + " shard osd.0 " + stringify(name(1)), CLOG_ERROR), 1);
    EXPECT_EQ(mon->count(id + " deep-scrub 1 errors", CLOG_ERROR), 1);
    EXPECT_EQ(mon->count(stringify(name(0)), CLOG_ERROR), 0);
  });
}

// Counts that are wrong are put right by a scrub, without an alarm. With an object that cannot be
// read they may come from it: the cluster log hears of them, and only a repair changes them.
TEST_F(QuietTest, WrongCountsAndDamage) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 3; ++i) co_await write(i);
    co_await write(0, {1});  // (a clone)
    OsdTest::stats(*osd);
    auto sum = [&] { return the_pg()->ps().get_info().stats.stats.sum; };
    auto counts = [](const object_stat_sum_t& s) {
      return std::vector<int64_t>{s.num_objects, s.num_object_clones, s.num_whiteouts, s.num_bytes};
    };
    const std::vector<int64_t> right{4, 1, 0, 400};
    EXPECT_EQ(counts(sum()), right);
    EXPECT_TRUE(counts_clones(the_pg()->ps().get_info().stats));  // since the first write, with no scrub
    object_stat_sum_t d;
    d.num_objects = 5;
    d.num_object_clones = 2;
    d.num_whiteouts = 1;
    d.num_bytes = 1000;
    const std::vector<int64_t> wrong{9, 3, 1, 1400};
    auto scrub = [&](bool deep, bool repair) -> rt::Task<void> {
      const utime_t before = scrubbed();
      the_pg()->request_scrub(deep, repair);
      EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
      EXPECT_TRUE(co_await scrub_ends());
      EXPECT_GT(scrubbed(), before);
    };
    auto inconsistent = [&] { return state().find("inconsistent") != std::string::npos; };
    auto told = [&](const char* what, int n) { return until([&, what, n] { return mon->count(what, CLOG_ERROR) >= n; }); };
    // Nothing is damaged.
    for (bool deep : {false, true}) {
      the_pg()->ps().apply_op_stats(name(0), d);
      EXPECT_EQ(counts(sum()), wrong);
      co_await scrub(deep, false);
      EXPECT_EQ(counts(sum()), right) << deep;
      EXPECT_FALSE(inconsistent()) << state();
    }
    // Damaged, and counted right.
    osd->store().inject_data_error(name(1), store::Store::ReadFault::kError);
    co_await scrub(true, false);
    EXPECT_EQ(counts(sum()), right);
    EXPECT_TRUE(inconsistent()) << state();
    EXPECT_TRUE(co_await told("deep-scrub 1 errors", 1));
    EXPECT_EQ(mon->count("stat mismatch", CLOG_ERROR), 0);  // (nor before)
    // Both.
    the_pg()->ps().apply_op_stats(name(0), d);
    co_await scrub(true, false);
    EXPECT_EQ(counts(sum()), wrong);
    EXPECT_TRUE(inconsistent()) << state();
    EXPECT_TRUE(co_await told("deep-scrub 1 errors", 2));
    EXPECT_EQ(mon->count("stat mismatch, got 4/9 objects, 1/3 clones, 0/1 whiteouts, 400/1400 bytes: a repair corrects it",
                         CLOG_ERROR), 1);
    // The repair: the counts are right, the object (there is no other copy) stays as it is.
    co_await scrub(true, true);
    EXPECT_EQ(counts(sum()), right);
    EXPECT_TRUE(inconsistent()) << state();
    EXPECT_TRUE(co_await told("stat mismatch", 2));
    EXPECT_EQ(mon->count("400/1400 bytes: corrected", CLOG_ERROR), 1);
    // Of an older build, which counted no clones: the first scrub counts them, damage or not.
    d = object_stat_sum_t();
    d.num_objects = d.num_object_clones = -1;
    the_pg()->ps().apply_op_stats(name(0), d);
    the_pg()->ps().update_stats([](pg_history_t&, pg_stat_t& s) {
      s.dirty_stats_invalid = false;
      return false;
    });
    const auto heads = counts(sum());
    EXPECT_EQ(heads, (std::vector<int64_t>{3, 0, 0, 400}));
    co_await write(2, {2, 1});  // (a clone more, which waits for the scrub, too)
    EXPECT_EQ(counts(sum()), heads);
    co_await scrub(true, false);
    EXPECT_EQ(counts(sum()), (std::vector<int64_t>{5, 2, 0, 500}));
    EXPECT_TRUE(counts_clones(the_pg()->ps().get_info().stats));
    EXPECT_TRUE(co_await told("deep-scrub 1 errors", 4));
    EXPECT_EQ(mon->count("stat mismatch", CLOG_ERROR), 2);
  });
}

// Clones made while a scrub runs, of an object that it has counted already: it counts them, too.
TEST_F(QuietTest, ClonesMadeDuringAScrub) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 300; ++i) co_await write(i);  // (a chunk is 64)
    int first = 0;
    for (int i = 1; i < 300; ++i) if (name(i) < name(first)) first = i;
    std::vector<snapid_t> snaps;
    the_pg()->request_scrub(true, false);
    EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
    while (the_pg()->scrubbing() && snaps.size() < 200) {
      snaps.insert(snaps.begin(), snaps.size() + 1);
      co_await write(first, snaps);  // (it waits while its chunk is scrubbed)
    }
    EXPECT_TRUE(co_await scrub_ends());
    const int64_t made = snaps.size();
    EXPECT_GT(made, 2);
    const auto& sum = the_pg()->ps().get_info().stats.stats.sum;
    EXPECT_EQ(int64_t(clones()), made);
    EXPECT_EQ(sum.num_object_clones, made);
    EXPECT_EQ(sum.num_objects, 300 + made);
    EXPECT_EQ(sum.num_bytes, 100 * (300 + made));
  });
}

// What each PG says goes there with its priority; what was not acked goes again in a new session.
TEST_F(QuietTest, ThePgsMessages) {
  run(1, [&]() -> rt::Task<void> {
    OsdTest::stats(*osd);
    the_pg()->get_clog_error() << "an error " << 1;
    the_pg()->get_clog_info() << "an info";
    the_pg()->get_clog_debug() << "a small one";
    EXPECT_EQ(mon->count("an error 1", CLOG_ERROR), 0);  // the core does not send it itself
    EXPECT_TRUE(co_await until([&] { return mon->count("an error 1", CLOG_ERROR) == 1; }));
    EXPECT_EQ(mon->count("an info", CLOG_INFO), 1);
    EXPECT_EQ(mon->count("a small one", CLOG_DEBUG), 1);
    OsdTest::new_session(*osd);
    EXPECT_TRUE(co_await until([&] { return mon->count("an error 1", CLOG_ERROR) == 2; }));
  });
}

// Core 0 hangs, and there is a new session: what the last one lost is sent again.
TEST_F(QuietTest, SentAgainWhileCore0Hangs) {
  run(1, [&]() -> rt::Task<void> {
    OsdTest::stats(*osd);
    the_pg()->get_clog_error() << "damage";
    EXPECT_TRUE(co_await until([&] { return mon->count("damage", CLOG_ERROR) == 1; }));
    ceph::ref_t<Connection> con(new MonCon, false);
    mon->ms_handle_connect(con.get());
    for (int i = 0; i < 300 && mon->count("damage", CLOG_ERROR) < 2; ++i) std::this_thread::sleep_for(10ms);
    EXPECT_EQ(mon->count("damage", CLOG_ERROR), 2);
  });
}

// Said before there is a session, as of a slow disk while the store is mounted. MonClient connects,
// and has no map of the monitors yet: the message goes once it has, with the cluster's fsid.
TEST(EarlyTest, SaidBeforeTheFirstSession) {
  rt::Reactor r;
  OsdConfig cfg;
  cfg.whoami = 0;
  OsdShared shared(g_ctx.get(), cfg, 1);
  shared.clog(CLOG_ERROR, "a slow disk");
  entity_addr_t a;
  a.parse("v2:127.0.0.1:1/1");
  auto m = std::make_unique<LogMon>(g_ctx.get(), 0, entity_addrvec_t(a), r, [](ceph::ref_t<Message>) {});
  LogMon* mon = m.get();
  mon->there = false;
  shared.use_mon(std::move(m));
  mon->on_connect();
  shared.clog(CLOG_ERROR, "and another");
  std::this_thread::sleep_for(200ms);
  EXPECT_EQ(mon->dropped.load(), 0);
  mon->there = true;
  shared.mon_ready();
  for (int i = 0; i < 300 && mon->count("and another", CLOG_ERROR) < 1; ++i) std::this_thread::sleep_for(10ms);
  EXPECT_EQ(mon->count("a slow disk", CLOG_ERROR), 1);
  EXPECT_EQ(mon->count("and another", CLOG_ERROR), 1);
  EXPECT_EQ(mon->dropped.load(), 0);
}

// The OSD stops: it waits until the monitors have what was said last, and what was left out.
TEST_F(QuietTest, LastWords) {
  run(1, [&]() -> rt::Task<void> { co_return; });
  auto& shared = *gone.back().first;
  auto say = [&](int n) {
    for (int i = 0; i < n; ++i) shared.cluster_log.add(CLOG_ERROR, "damage " + std::to_string(i), false, rt::Clock::now());
  };
  say(100);
  shared.send_clog(true);
  shared.cluster_log.acked(~0ull);
  say(50);
  shared.send_clog(true);  // with a count
  say(70);
  mon->answers = true;
  shared.end_mon();
  EXPECT_GE(mon->answered.load(), 1);
  EXPECT_FALSE(shared.cluster_log.waits());
  EXPECT_EQ(mon->count("70 more messages were left out", CLOG_WARN), 1);
}
// They do not answer: it does not wait for long.
TEST_F(QuietTest, LastWordsToNobody) {
  run(1, [&]() -> rt::Task<void> { co_return; });
  auto& shared = *gone.back().first;
  const auto t0 = std::chrono::steady_clock::now();
  shared.cluster_log.add(CLOG_ERROR, "damage", false, rt::Clock::now());
  shared.end_mon();
  const auto took = std::chrono::steady_clock::now() - t0;
  EXPECT_GE(took, OsdShared::kLastWords);
  EXPECT_LT(took, OsdShared::kLastWords + 5s);
  EXPECT_EQ(mon->count("damage", CLOG_ERROR), 1);
}

// ---- which PG is scrubbed next

// Six more PGs on osd.0 alone, clean; none is due by itself.
class ScrubTurnsTest : public QuietTest {
 protected:
  static constexpr int kPgs = 6;
  void with_pgs(std::function<rt::Task<void>()> f) {
    run(1, [&, f]() -> rt::Task<void> {
      const int64_t old = pg.pool(), pool = old + 1;
      change([&](OSDMap::Incremental& i) {
        pg_pool_t p = *map->get_pg_pool(old);
        i.new_pools[old] = p;  // (its PG keeps out of this)
        i.new_pools[old].flags |= pg_pool_t::FLAG_NOSCRUB | pg_pool_t::FLAG_NODEEP_SCRUB;
        p.set_pg_num(kPgs);
        p.set_pgp_num(kPgs);
        i.new_pool_max = pool;
        i.new_pools[pool] = p;
        i.new_pool_names[pool] = "turns";
      });
      for (int i = 0; i < kPgs; ++i) {
        pg = spg_t(pg_t(i, pool));
        co_await create();
        EXPECT_TRUE(co_await until([&] { return the_pg()->ps().is_clean(); })) << state();
      }
      told.clear();
      hold(true);
      co_await f();
      hold(false);
    });
  }
  // A write to each PG that does not end: a scrub that begins waits for it, and can be seen.
  // (With all in memory it would be over at once.)
  hobject_t held(int i) { return hobject_t(object_t("held"), "", CEPH_NOSNAP, i, pg.pool(), ""); }
  void hold(bool on) {
    for (int i = 0; i < kPgs; ++i) {
      if (!at(i)) continue;
      if (on) at(i)->write_started(held(i));
      else at(i)->write_finished(held(i));
    }
  }
  // The PG gets a new interval, twice, and no other OSD is asked: so do all of these PGs.
  rt::Task<void> interval_changes(int i) {
    pg = spg_t(pg_t(i, pg.pool()));
    for (int min_size : {2, 1})
      change([&](OSDMap::Incremental& inc) {
        auto& p = inc.new_pools[pg.pool()] = *map->get_pg_pool(pg.pool());
        p.min_size = min_size;
      });
    EXPECT_TRUE(co_await until([&] { return !the_pg()->scrubbing() && the_pg()->ps().is_clean(); })) << state();
  }
  // How often the cluster log was told so, since the last time.
  int refused(const std::string& what = "ask for it again") {
    OsdTest::send_clog(*osd);
    const int n = mon->count(what, CLOG_ERROR);
    return n - std::exchange(told[what], n);
  }
  std::map<std::string, int> told;
  PG* at(int i) { return osd->find_pg(spg_t(pg_t(i, pg.pool()))); }
  // Its last scrubs were so many days ago.
  void ago(int i, double shallow, double deep = 0) {
    const utime_t now = ceph_clock_now();
    at(i)->ps().update_stats([&](pg_history_t& h, pg_stat_t&) {
      h.last_scrub_stamp = now;
      h.last_scrub_stamp -= shallow * 86400;
      h.last_deep_scrub_stamp = now;
      h.last_deep_scrub_stamp -= deep * 86400;
      return false;
    });
  }
  // Starts the next one: "PG", with "d" for a deep one and "r" for a repair, or "" if none began.
  std::string begin() {
    if (!OsdTest::scrub(*osd, ceph_clock_now())) return "";
    std::string s;
    for (int i = 0; i < kPgs; ++i) {
      if (!at(i)->scrubbing()) continue;
      const uint64_t st = at(i)->ps().get_state();
      s += std::to_string(i) + (st & PG_STATE_REPAIR ? "r" : st & PG_STATE_DEEP_SCRUB ? "d" : "");
    }
    return s;
  }
  rt::Task<bool> ends() {
    hold(false);
    const bool all = co_await until([&] {
      for (int i = 0; i < kPgs; ++i)
        if (at(i)->scrubbing()) return false;
      return true;
    });
    hold(true);
    co_return all;
  }
  // The next n, each to its end.
  rt::Task<std::string> next(int n) {
    std::string all;
    for (int i = 0; i < n; ++i) {
      all += (i ? " " : "") + begin();
      EXPECT_TRUE(co_await ends());
    }
    co_return all;
  }
};

TEST_F(ScrubTurnsTest, NoneIsDue) {
  with_pgs([&]() -> rt::Task<void> {
    EXPECT_EQ(begin(), "");
    co_return;
  });
}

// All are due, as after a long noscrub. What is asked for does not wait for them.
TEST_F(ScrubTurnsTest, RequestsComeFirst) {
  with_pgs([&]() -> rt::Task<void> {
    for (int i = 0; i < kPgs; ++i) ago(i, 30 - i);
    at(5)->request_scrub(false, false);
    at(3)->request_scrub(true, false);
    at(4)->request_scrub(true, true);
    at(2)->request_scrub(true, true);
    EXPECT_EQ(co_await next(7), "4r 2r 5 3d 0 1 ");
  });
}

// Asked for again: it keeps its place, and the most that was asked for is done, once.
TEST_F(ScrubTurnsTest, AskedAgain) {
  with_pgs([&]() -> rt::Task<void> {
    at(5)->request_scrub(false, false);
    at(1)->request_scrub(false, false);
    at(5)->request_scrub(true, false);
    at(5)->request_scrub(false, false);
    EXPECT_EQ(co_await next(3), "5d 1 ");
    at(1)->request_scrub(false, false);
    at(2)->request_scrub(false, false);
    at(2)->request_scrub(true, true);
    EXPECT_EQ(co_await next(3), "2r 1 ");
    // While one of the same PG runs: another one after it.
    at(4)->request_scrub(false, false);
    EXPECT_EQ(begin(), "4");
    at(4)->request_scrub(false, false);
    EXPECT_EQ(begin(), "");
    EXPECT_TRUE(co_await ends());
    EXPECT_EQ(co_await next(2), "4 ");
  });
}

// A request whose PG is not clean waits, and holds nobody up; then it is the next.
TEST_F(ScrubTurnsTest, ARequestThatCannotStart) {
  with_pgs([&]() -> rt::Task<void> {
    for (int i = 1; i < 4; ++i) ago(i, 30 - i);
    at(0)->request_scrub(true, true);
    at(5)->request_scrub(false, false);
    at(0)->ps().state_clear(PG_STATE_CLEAN);
    EXPECT_EQ(co_await next(2), "5 1");
    at(0)->ps().state_set(PG_STATE_CLEAN);
    EXPECT_EQ(co_await next(3), "0r 2 3");
  });
}

TEST_F(ScrubTurnsTest, LongestDueFirst) {
  with_pgs([&]() -> rt::Task<void> {
    // (A day for a shallow one, a week for a deep one.)
    ago(0, 2);
    ago(1, 5);
    ago(2, 0, 10);   // deep, due for 3 days
    ago(3, 0.5, 6);  // not due
    ago(4, 3, 8);    // deep for one day, shallow for two: one deep scrub is for both
    ago(5, 5.5);
    EXPECT_EQ(co_await next(6), "5 1 2d 4d 0 ");
  });
}

// What a flag holds back gives no PG an earlier turn.
TEST_F(ScrubTurnsTest, LongestDueUnderAFlag) {
  with_pgs([&]() -> rt::Task<void> {
    ago(0, 2, 100);
    ago(1, 3);
    ago(2, 50, 8);
    flags(CEPH_OSDMAP_NODEEP_SCRUB);
    EXPECT_EQ(co_await next(4), "2 1 0 ");
    ago(2, 50, 8);
    flags(CEPH_OSDMAP_NOSCRUB);
    EXPECT_EQ(co_await next(3), "0d 2d ");
  });
}

// More are due than there is time for: here all of them always are.
TEST_F(ScrubTurnsTest, AllGetTheirTurn) {
  with_pgs([&]() -> rt::Task<void> {
    const std::string was = std::to_string(g_ctx->_conf.get_val<double>("osd_scrub_min_interval"));
    g_ctx->_conf.set_val_or_die("osd_scrub_min_interval", "0");
    g_ctx->_conf.apply_changes(nullptr);
    for (int i = 0; i < kPgs; ++i) ago(i, 1 + 0.1 * i);
    EXPECT_EQ(co_await next(13), "5 4 3 2 1 0 5 4 3 2 1 0 5");
    g_ctx->_conf.set_val_or_die("osd_scrub_min_interval", was);
    g_ctx->_conf.apply_changes(nullptr);
  });
}

// One that is given up is still due since long ago, and yet it had its turn.
TEST_F(ScrubTurnsTest, GivenUpIsNotNextAgain) {
  with_pgs([&]() -> rt::Task<void> {
    pg = spg_t(pg_t(0, pg.pool()));
    names.clear();
    for (int i = 0; i < 130; ++i) co_await write(i);  // (a chunk is 64, and the flag is looked at before each)
    ago(0, 100);
    ago(1, 3);
    ago(2, 2);
    EXPECT_EQ(begin(), "0");
    flags(CEPH_OSDMAP_NOSCRUB);
    EXPECT_TRUE(co_await ends());
    EXPECT_EQ(begin(), "");
    flags(0);
    EXPECT_EQ(co_await next(4), "1 2 0 ");
  });
}

// The PG's interval changes while one runs that was asked for: it begins anew with all that was
// asked for, also meanwhile, and behind the others of its kind. A periodic one is only still due.
TEST_F(ScrubTurnsTest, RequestsOutliveTheInterval) {
  with_pgs([&]() -> rt::Task<void> {
    at(2)->request_scrub(true, true);
    EXPECT_EQ(begin(), "2r");
    at(1)->request_scrub(true, true);
    at(3)->request_scrub(false, false);
    co_await interval_changes(2);
    EXPECT_EQ(co_await next(2), "1r 2r");
    EXPECT_EQ(begin(), "3");
    at(4)->request_scrub(true, false);
    at(3)->request_scrub(true, false);
    co_await interval_changes(3);
    EXPECT_EQ(co_await next(3), "4d 3d ");
    ago(5, 3);
    EXPECT_EQ(begin(), "5");
    flags(CEPH_OSDMAP_NOSCRUB);
    co_await interval_changes(5);
    EXPECT_EQ(begin(), "");
    flags(0);
    EXPECT_EQ(co_await next(2), "5 ");
  });
}

// It changes each time: it ends after three tries, and says so. Asked again, there are three more.
TEST_F(ScrubTurnsTest, ThreeTries) {
  with_pgs([&]() -> rt::Task<void> {
    for (bool repair : {true, false}) {
      at(2)->request_scrub(repair, repair);
      at(4)->request_scrub(repair, repair);
      std::string all;
      for (int i = 0; i < 8; ++i) {
        const std::string one = begin();
        all += one + " ";
        if (one[0] == '2') co_await interval_changes(2);
        else EXPECT_TRUE(co_await ends());
      }
      EXPECT_EQ(all, repair ? "2r 4r 2r 2r     " : "2 4 2 2     ");
      EXPECT_EQ(refused(), 1);
    }
    at(2)->request_scrub(false, false);
    for (int i = 0; i < 2; ++i) {
      EXPECT_EQ(begin(), "2");
      co_await interval_changes(2);
    }
    EXPECT_EQ(begin(), "2");
    at(2)->request_scrub(false, false);  // while the last try runs
    for (int i = 0; i < 2; ++i) {
      co_await interval_changes(2);
      EXPECT_EQ(begin(), "2");
    }
    EXPECT_TRUE(co_await ends());  // done, so the next one has all its tries
    at(2)->request_scrub(false, false);
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(begin(), "2");
      co_await interval_changes(2);
    }
    EXPECT_EQ(begin(), "");
  });
}

// Another OSD is the primary: what was asked for here is dropped, also what runs, and does not
// run when this one is the primary again. Nor is a request taken that comes to the wrong OSD.
TEST_F(ScrubTurnsTest, AnotherPrimary) {
  with_pgs([&]() -> rt::Task<void> {
    const int64_t pool = pg.pool();
    auto primary = [&](int i, int o) {
      change([&](OSDMap::Incremental& inc) {
        inc.new_pg_upmap[pg_t(i, pool)] = mempool::osdmap::vector<int32_t>({o});
        inc.new_primary_temp[pg_t(i, pool)] = o;
      });
    };
    for (bool runs : {false, true}) {
      const int i = runs ? 3 : 2;
      at(i)->request_scrub(true, true);
      if (runs) EXPECT_EQ(begin(), "3r");
      primary(i, 1);
      EXPECT_FALSE(at(i)->ps().is_primary());
      if (!runs) at(i)->request_scrub(true, false);
      primary(i, 0);  // (it can be so before the scrub sees that it was not)
      EXPECT_TRUE(at(i)->ps().is_primary());
      EXPECT_TRUE(co_await until([&] { return !at(i)->scrubbing(); }));
      EXPECT_EQ(refused(), runs ? 1 : 2);
      // (It would ask osd.1 what it wrote, and nobody is there.)
      at(i)->ps().state_set(PG_STATE_ACTIVE | PG_STATE_CLEAN);
      EXPECT_FALSE(at(i)->scrub_turn(ceph_clock_now()));
      at(i)->ps().state_clear(PG_STATE_ACTIVE | PG_STATE_CLEAN);
    }
    // Asked again as soon as it is back, before the old scrub has seen that it is over.
    at(4)->request_scrub(true, true);
    EXPECT_EQ(begin(), "4r");
    primary(4, 1);
    primary(4, 0);
    EXPECT_TRUE(at(4)->scrubbing());
    at(4)->request_scrub(true, false);
    EXPECT_TRUE(co_await until([&] { return !at(4)->scrubbing(); }));
    at(4)->ps().state_set(PG_STATE_ACTIVE | PG_STATE_CLEAN);
    const auto t = at(4)->scrub_turn(ceph_clock_now());
    EXPECT_TRUE(t && t->asked && t->deep && !t->repair);
    at(4)->ps().state_clear(PG_STATE_ACTIVE | PG_STATE_CLEAN);
    EXPECT_EQ(begin(), "");
    co_return;
  });
}

// The mgr has a newer map than we do: what it asks for waits for that map. Then it is taken, or
// refused, once, if another OSD is the primary there, too.
TEST_F(ScrubTurnsTest, ARequestBeforeItsMap) {
  with_pgs([&]() -> rt::Task<void> {
    const int64_t pool = pg.pool();
    auto primary = [&](int i, int o) {
      change([&](OSDMap::Incremental& inc) {
        inc.new_pg_upmap[pg_t(i, pool)] = mempool::osdmap::vector<int32_t>({o});
        inc.new_primary_temp[pg_t(i, pool)] = o;
      });
    };
    auto ask = [&](int i, int ahead) { OsdTest::from_mgr(*osd, spg_t(pg_t(i, pool)), now() + ahead, true, true); };
    ask(1, 0);  // the map we have
    ask(2, 1);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(co_await next(2), "1r ");
    flags(0);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(co_await next(2), "2r ");
    EXPECT_EQ(refused(), 0);
    // Another OSD is the primary, and two maps later this one is.
    primary(3, 1);
    primary(4, 1);
    ask(3, 2);
    ask(4, 2);
    ask(9, 1);  // no such PG
    flags(0);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 0);
    primary(3, 0);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 1);
    EXPECT_EQ(refused("pg " + stringify(pg_t(4, pool)) + ": the repair that was asked for is not done"), 1);
    // (It would ask osd.1 what it wrote, and nobody is there.)
    at(3)->ps().state_set(PG_STATE_ACTIVE | PG_STATE_CLEAN);
    const auto t = at(3)->scrub_turn(ceph_clock_now());
    EXPECT_TRUE(t && t->asked && t->repair);
    at(3)->ps().state_clear(PG_STATE_ACTIVE | PG_STATE_CLEAN);
    flags(0);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 0);
    ask(4, 0);  // refused at once
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 1);
    // A pool that is made by then: its PG here comes later, by a message of its own, and another
    // one is on osd.1 alone. Nothing of either is here.
    auto ask_new = [&](int i, int ahead) { OsdTest::from_mgr(*osd, spg_t(pg_t(i, pool + 1)), now() + ahead, true, false); };
    ask_new(0, 1);
    ask_new(1, 1);
    ask_new(kPgs, 1);  // no such PG
    ask(kPgs, 0);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 0);
    change([&](OSDMap::Incremental& i) {
      i.new_pool_max = pool + 1;
      i.new_pools[pool + 1] = *map->get_pg_pool(pool);
      i.new_pool_names[pool + 1] = "new";
      for (int p : {0, 1}) {
        i.new_pg_upmap[pg_t(p, pool + 1)] = mempool::osdmap::vector<int32_t>({p});
        i.new_primary_temp[pg_t(p, pool + 1)] = p;
      }
    });
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused("the scrub that was asked for is not done: the PG is not on this OSD yet; ask for it again"), 1);
    EXPECT_EQ(refused("the scrub that was asked for is not done: another OSD is its primary; ask for it again"), 1);
    EXPECT_EQ(refused(), 2);
    // For thousands of PGs: some are named, and the others counted.
    for (int i = 0; i < 3000; ++i) ask_new(1, 0);
    co_await r.sleep_for(5ms);
    const int named = refused();
    EXPECT_GE(named, 90);
    EXPECT_LE(named, 105);
    OsdTest::send_clog(*osd);
    EXPECT_GE(mon->count("more messages were left out", CLOG_WARN), 1);
    // Deleted by the time the map is there: there is nobody to ask again.
    co_await r.sleep_for(200ms);  // (there is room for one message again)
    ask_new(0, 1);
    change([&](OSDMap::Incremental& i) { i.old_pools.insert(pool + 1); });
    co_await r.sleep_for(5ms);
    EXPECT_EQ(refused(), 0);
  });
}

// The pool is deleted, or the PG is on another OSD and its copy here goes: a request that waits
// or runs goes with it, and holds up no other PG.
TEST_F(ScrubTurnsTest, ThePgGoes) {
  for (bool pool : {false, true})
    for (bool runs : {false, true})
      with_pgs([&]() -> rt::Task<void> {
        const spg_t gone(pg_t(2, pg.pool()));
        at(2)->request_scrub(true, true);
        if (runs) EXPECT_EQ(begin(), "2r");
        if (pool) {
          pg = spg_t(pg_t(0, map->get_pools().begin()->first));  // (what run() ends with)
          change([&](OSDMap::Incremental& i) { i.old_pools.insert(gone.pool()); });
        } else {
          change([&](OSDMap::Incremental& i) {
            i.new_pg_upmap[gone.pgid] = mempool::osdmap::vector<int32_t>({1});
            i.new_primary_temp[gone.pgid] = 1;
          });
          OsdTest::remove(*osd, gone, 1, now());
        }
        EXPECT_TRUE(co_await until([&] { return !osd->find_pg(gone); })) << pool << runs;
        co_await r.sleep_for(5ms);  // (the scrub looks each ms)
        // (There is nobody to ask again when the pool is gone. While one runs, the PG can go before
        // the scrub looks.)
        if (pool || !runs) EXPECT_EQ(refused(), pool ? 0 : 1);
        if (!pool) {
          at(4)->request_scrub(false, false);
          EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
          EXPECT_TRUE(at(4)->scrubbing());
          at(4)->write_finished(held(4));
          EXPECT_TRUE(co_await until([&] { return !at(4)->scrubbing(); }));
        }
        EXPECT_FALSE(OsdTest::scrub(*osd, ceph_clock_now()));
      });
}

// One PG is asked for each time one has ended: the periodic ones go on, one after each eight.
TEST_F(ScrubTurnsTest, RequestsWithoutEnd) {
  with_pgs([&]() -> rt::Task<void> {
    for (int i = 0; i < kPgs; ++i) ago(i, 30 - i);
    std::string all;
    for (int i = 0; i < 28; ++i) {
      at(3)->request_scrub(false, false);
      all += begin();
      EXPECT_TRUE(co_await ends());
    }
    EXPECT_EQ(all, "3333333303333333313333333323");
    // None is due: there is nothing to let through, and a request waits for nobody.
    for (int i = 0; i < kPgs; ++i) ago(i, 0);
    all.clear();
    for (int i = 0; i < 12; ++i) {
      at(3)->request_scrub(false, false);
      all += begin();
      EXPECT_TRUE(co_await ends());
    }
    EXPECT_EQ(all, "333333333333");
    ago(5, 3);
    at(3)->request_scrub(false, false);
    EXPECT_EQ(co_await next(3), "5 3 ");
  });
}

// A clock that was a year ahead was put right. The scrub puts the stamp right, too.
TEST_F(ScrubTurnsTest, AStampInTheFuture) {
  with_pgs([&]() -> rt::Task<void> {
    ago(1, 5);
    ago(2, -365);
    ago(3, 0, -365);
    ago(4, 3);
    EXPECT_EQ(co_await next(5), "2 3d 1 4 ");
  });
}

// The rule alone, with times of its own.
TEST(ScrubTurn, Periodic) {
  const utime_t now(1'000'000, 0);
  auto turn = [&](double deep_age, double age, double tried_age = 900'000) {
    auto at = [&](double a) { return utime_t(uint32_t(1'000'000 - a), 0); };
    return periodic_turn(0, 0, {at(deep_age), 700}, {at(age), 100}, at(tried_age), now);
  };
  EXPECT_FALSE(turn(700, 100));  // at the interval: not yet
  EXPECT_EQ(turn(700, 101)->late, 1);
  EXPECT_FALSE(turn(700, 101)->deep);
  EXPECT_EQ(turn(702, 101)->late, 2);
  EXPECT_TRUE(turn(702, 101)->deep);
  EXPECT_EQ(turn(710, 300, 5)->late, 5);
  // The clock was set back since: that stamp says nothing, and is put right first.
  EXPECT_EQ(turn(710, 300, -5)->late, 200);
  EXPECT_EQ(turn(0, -50)->late, 900'000);  // (since the last try)
  EXPECT_FALSE(turn(0, -50)->deep);
  EXPECT_EQ(turn(-50, 0)->late, 900'000);
  EXPECT_TRUE(turn(-50, 0)->deep);
  EXPECT_EQ(turn(0, -50, 5)->late, 5);  // but it had its turn, and was given up
}

// Any PG that is due begins before each of the others began twice, also if scrubs are given up.
TEST(ScrubTurn, NobodyWaitsForever) {
  std::mt19937 rng(150);
  for (int round = 0; round < 200; ++round) {
    struct P { utime_t deep, shallow, tried; int passed = 0; };
    const int n = 1 + rng() % 40;
    const double interval = rng() % 60, deep_interval = interval * (1 + rng() % 7);
    std::vector<P> pgs(n);
    utime_t now(1'000'000, 0);
    // (Some stamps are of a clock that was ahead, by more than this takes.)
    auto stamp = [&] { return utime_t(rng() % 4 ? 1'000'000 - rng() % 1000 : 1'001'000 + rng() % 1000, 0); };
    for (auto& p : pgs) p.deep = stamp(), p.shallow = stamp(), p.tried = rng() % 4 ? utime_t() : stamp();
    for (int step = 0; step < 500; ++step, now += 1.0) {
      std::optional<ScrubTurn> best;
      int who = -1;
      std::vector<int> due;
      for (int i = 0; i < n; ++i) {
        auto& p = pgs[i];
        const auto t = periodic_turn(0, 0, {p.deep, deep_interval}, {p.shallow, interval}, p.tried, now);
        if (!t) continue;
        due.push_back(i);
        if (!best || t->before(*best)) best = t, who = i;
      }
      if (!best) continue;
      for (int i : due) ASSERT_LE(pgs[i].passed += i != who, n) << "PG " << i << " of " << n << ", round " << round;
      auto& p = pgs[who];
      p.passed = 0;
      p.tried = now;
      if (rng() % 4 == 0) continue;  // given up
      p.tried = utime_t();
      p.shallow = now;
      if (best->deep) p.deep = now;
    }
  }
}

// ---- snapshots

TEST_F(QuietTest, SnapshotsAreKept) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 5; ++i) co_await write(i);
    for (int i = 0; i < 5; ++i) co_await write(i, {1});
    EXPECT_EQ(clones(), 5u);
    change([&](OSDMap::Incremental& i) {
      i.new_flags = CEPH_OSDMAP_NOSNAPTRIM;
      i.new_removed_snaps[pg.pool()].insert(1, 1);
    });
    OsdTest::trim(*osd);
    co_await r.sleep_for(2500ms);  // (it looks every 2 s)
    EXPECT_EQ(clones(), 5u);
    EXPECT_FALSE(the_pg()->ps().get_info().purged_snaps.contains(1));
    flags(0);
    EXPECT_TRUE(co_await until([&] { return clones() == 0; }));
    EXPECT_TRUE(co_await until([&] { return the_pg()->ps().get_info().purged_snaps.contains(1); }));
    // In the middle of it: some may be gone, but it is not taken for done.
    for (int i = 0; i < 200; ++i) co_await write(i);
    for (int i = 0; i < 200; ++i) co_await write(i, {2});
    const size_t all = clones();
    EXPECT_EQ(all, 200u);
    change([&](OSDMap::Incremental& i) { i.new_removed_snaps[pg.pool()].insert(2, 1); });
    EXPECT_TRUE(co_await until([&] { return clones() < all; }));
    flags(CEPH_OSDMAP_NOSNAPTRIM);
    co_await r.sleep_for(5ms);
    const size_t held = clones();
    EXPECT_GT(held, 0u);
    co_await r.sleep_for(2500ms);
    EXPECT_EQ(clones(), held);
    EXPECT_FALSE(the_pg()->ps().get_info().purged_snaps.contains(2));
    flags(0);
    EXPECT_TRUE(co_await until([&] { return the_pg()->ps().get_info().purged_snaps.contains(2); }));
    EXPECT_EQ(clones(), 0u);
  });
}

// Nor is a snapshot taken for purged when the PG has no clone of it.
TEST_F(QuietTest, NothingToTrim) {
  run(1, [&]() -> rt::Task<void> {
    co_await write(1);
    change([&](OSDMap::Incremental& i) {
      i.new_flags = CEPH_OSDMAP_NOSNAPTRIM;
      i.new_removed_snaps[pg.pool()].insert(1, 1);
    });
    auto purged = [&] { return the_pg()->ps().get_info().purged_snaps.contains(1); };
    OsdTest::trim(*osd);
    co_await r.sleep_for(2500ms);
    EXPECT_FALSE(purged());
    flags(0);
    EXPECT_TRUE(co_await until(purged));
  });
}

// #142: a pass over the PGs waits (here for an object's lock) while more maps come than the
// OSD keeps. The second PG was looked up in the map with which the pass began, and that was gone.
// Nor may the pass keep it: core 0 would have to free a large map, which takes milliseconds.
TEST_F(QuietTest, MapsDuringATrimPass) {
  run(1, [&]() -> rt::Task<void> {
    const spg_t first = pg, second(pg_t(1, pg.pool()));
    std::vector<hobject_t> locked;
    for (auto& p : {first, second}) {
      if (p != first) {
        pg = p;
        names.clear();
        tried = 0;
        co_await create();
      }
      for (int i = 0; i < 3; ++i) co_await write(i);
      for (int i = 0; i < 3; ++i) co_await write(i, {1});
      locked.push_back(*std::max_element(names.begin(), names.end()));  // the pass gets there last
    }
    EXPECT_EQ(clones(), 6u);
    for (auto& o : locked) co_await osd->lock_object(o);
    change([&](OSDMap::Incremental& i) { i.new_removed_snaps[pg.pool()].insert(1, 1); });
    const epoch_t began = now();
    std::weak_ptr<OSDMap> pass = map;
    OsdTest::trim(*osd);
    EXPECT_TRUE(co_await until([&] { return clones() == 4; }));  // it waits for the lock now
    for (int i = 0; i < 250; ++i) {
      change([](OSDMap::Incremental&) {});
      if (i % 10 == 0) co_await r.sleep_for(100us);
    }
    EXPECT_EQ(osd->maps().count(began), 0u);  // (the OSD keeps 200)
    EXPECT_TRUE(pass.expired());
    for (auto& o : locked) osd->unlock_object(o);
    auto purged = [&](spg_t p) { return osd->find_pg(p)->ps().get_info().purged_snaps.contains(1); };
    EXPECT_TRUE(co_await until([&] { return purged(first) && purged(second); }));
    EXPECT_EQ(clones(), 0u);
  });
}

// #143: an object of which our copy is gone while a pass waits. (Its clone is still there, but
// without the head nobody sees it.) The pass must not take it for one without clones.
class TrimMissingTest : public QuietTest {
 protected:
  // f while a pass waits for the second of four objects.
  rt::Task<void> in_a_pass(std::function<rt::Task<void>()> f) {
    for (int i = 0; i < 4; ++i) co_await write(i);
    for (int i = 0; i < 4; ++i) co_await write(i, {1});
    std::sort(names.begin(), names.end());
    co_await osd->lock_object(names[1]);
    change([&](OSDMap::Incremental& i) { i.new_removed_snaps[pg.pool()].insert(1, 1); });
    OsdTest::trim(*osd);
    EXPECT_TRUE(co_await until([&] { return clones() == 3; }));
    co_await r.sleep_for(20ms);  // (until that write has returned: a new interval would cancel it)
    co_await f();
    osd->unlock_object(names[1]);
  }
  rt::Task<void> new_interval() {
    const epoch_t before = the_pg()->ps().get_info().history.same_interval_since;
    on({0, 1});
    on({0});
    says_what_it_has(true);
    EXPECT_TRUE(co_await until([&] { return the_pg()->ps().is_active() && the_pg()->ps().is_clean(); })) << state();
    EXPECT_GT(the_pg()->ps().get_info().history.same_interval_since, before);
  }
  ghobject_t at(const hobject_t& o) { return ghobject_t(o, ghobject_t::NO_GEN, pg.shard); }
  void lose(const hobject_t& o) {
    const auto on = osd->store().lookup(o);
    EXPECT_TRUE(on);
    if (!on) return;
    for (auto& [k, v] : on->xattrs) attrs[std::string(k)] = v;
    need = the_pg()->ps().get_info().last_update;
    the_pg()->ps().force_object_missing(pg_shard_t(0), o, need);
    ObjectStore::Transaction t;
    t.remove(coll_t(pg), at(o));
    osd->queue_transaction(*the_pg(), std::move(t));
  }
  void find_again(const hobject_t& o) {  // as recovery does
    ObjectStore::Transaction t;
    t.touch(coll_t(pg), at(o));
    for (auto& [k, v] : attrs) t.setattr(coll_t(pg), at(o), k, v);
    the_pg()->ps().recover_got(o, need, false, t);
    the_pg()->ps().object_recovered(o, object_stat_sum_t());
    osd->queue_transaction(*the_pg(), std::move(t));
  }
  bool purged() { return the_pg()->ps().get_info().purged_snaps.contains(1); }

  std::map<std::string, ceph::bufferlist> attrs;
  eversion_t need;
};

// The interval alone: the pass ends, as its listing is of before, and the next one does all.
TEST_F(TrimMissingTest, AnIntervalChangeAlone) {
  run(1, [&]() -> rt::Task<void> {
    co_await in_a_pass([&] { return new_interval(); });
    co_await r.sleep_for(50ms);
    EXPECT_EQ(clones(), 3u);
    EXPECT_FALSE(purged());
    EXPECT_TRUE(co_await until([&] { return purged(); }));
    EXPECT_EQ(clones(), 0u);
  });
}

TEST_F(TrimMissingTest, AfterAnIntervalChange) {
  run(1, [&]() -> rt::Task<void> {
    co_await in_a_pass([&]() -> rt::Task<void> {
      co_await new_interval();
      lose(names[3]);
    });
    co_await r.sleep_for(50ms);
    EXPECT_EQ(clones(), 3u);  // the pass has ended, also for those that are there
    EXPECT_FALSE(purged());
    co_await r.sleep_for(2500ms);  // and no other begins
    EXPECT_EQ(clones(), 3u);
    EXPECT_FALSE(purged());
    find_again(names[3]);
    EXPECT_TRUE(co_await until([&] { return purged(); }));
    EXPECT_EQ(clones(), 0u);
  });
}

TEST_F(TrimMissingTest, InTheSameInterval) {
  run(1, [&]() -> rt::Task<void> {
    co_await in_a_pass([&]() -> rt::Task<void> {
      lose(names[3]);
      co_return;
    });
    co_await r.sleep_for(2500ms);
    EXPECT_EQ(clones(), 3u);
    EXPECT_FALSE(purged());
    find_again(names[3]);
    EXPECT_TRUE(co_await until([&] { return purged(); }));
    EXPECT_EQ(clones(), 0u);
  });
}

// The queue is the newest map's for each PG: a snapshot that the monitors have pruned while the
// pass was at the PG before is not marked purged again, as no later map would take it out.
TEST_F(QuietTest, PrunedDuringATrimPass) {
  run(1, [&]() -> rt::Task<void> {
    const spg_t first = pg, second(pg_t(1, pg.pool()));
    for (int i = 0; i < 2; ++i) co_await write(i);
    for (int i = 0; i < 2; ++i) co_await write(i, {1});
    std::sort(names.begin(), names.end());
    const hobject_t last = names[1];
    pg = second;
    names.clear();
    tried = 0;
    co_await create();
    co_await osd->lock_object(last);
    change([&](OSDMap::Incremental& i) { i.new_removed_snaps[pg.pool()].insert(1, 1); });
    auto purged = [&](spg_t p) { return osd->find_pg(p)->ps().get_info().purged_snaps.contains(1); };
    osd->find_pg(second)->ps().adjust_purged_snaps([](interval_set<snapid_t>& s) { s.insert(1, 1); });
    OsdTest::trim(*osd);
    EXPECT_TRUE(co_await until([&] { return clones() == 1; }));  // at the first PG
    change([&](OSDMap::Incremental& i) { i.new_purged_snaps[pg.pool()].insert(1, 1); });
    EXPECT_FALSE(purged(second));
    osd->unlock_object(last);
    EXPECT_TRUE(co_await until([&] { return purged(first); }));
    co_await r.sleep_for(20ms);
    EXPECT_FALSE(purged(second));
  });
}

// ---- recovery and backfill

// osd.1 joins under the flag: nothing is sent to it once it could begin, whatever maps come; the
// PG keeps its place. A flag that is not for it holds nothing. Unset, it begins.
struct Case { bool backfill; uint32_t flag; bool waits; };
class QuietPeerTest : public QuietTest, public ::testing::WithParamInterface<Case> {};
INSTANTIATE_TEST_SUITE_P(Flags, QuietPeerTest, ::testing::Values(
    Case{false, CEPH_OSDMAP_NORECOVER, true}, Case{false, CEPH_OSDMAP_NOBACKFILL | CEPH_OSDMAP_NOREBALANCE, false},
    Case{true, CEPH_OSDMAP_NOBACKFILL, true}, Case{true, CEPH_OSDMAP_NORECOVER, true},
    Case{true, CEPH_OSDMAP_NOREBALANCE, false}));  // (acting has one OSD of two: degraded)
TEST_P(QuietPeerTest, Waits) {
  const Case c = GetParam();
  run(2, [&]() -> rt::Task<void> {
    for (int i = 0; i < 20; ++i) co_await write(i);
    flags(c.flag);
    co_await joins(c.backfill);
    const std::string at = state();
    const size_t before = at_start;
    co_await r.sleep_for(50ms);
    if (c.waits) {
      EXPECT_EQ(sent(), before);
      for (int i = 0; i < 3; ++i) flags(c.flag | (i % 2 ? CEPH_OSDMAP_NOOUT : 0));
      co_await r.sleep_for(20ms);
      EXPECT_EQ(sent(), before);
      EXPECT_EQ(state(), at);
      flags(0);
    }
    EXPECT_TRUE(co_await until([&] { return sent() > before; }, 1s)) << state();
  });
}

// The flag comes in the middle of it: what is on its way ends, and no other group of objects
// begins, also not the rest of a batch. Unset, all is done, with no restart. And an interval
// change while it is held: it ends, and leaves nothing.
TEST_P(QuietPeerTest, InTheMiddle) {
  const Case c = GetParam();
  if (!c.waits) return;
  const int objects = 40;  // (groups of 8, a batch is 64)
  run(2, [&]() -> rt::Task<void> {
    for (int i = 0; i < objects; ++i) co_await write(i);
    co_await joins(c.backfill);
    if (c.backfill) {
      EXPECT_TRUE(co_await until([&] { return sent() == at_start + 1; })) << sent() - at_start;  // the scan
      answers(0);
    }
    const size_t first = at_start + c.backfill + 8;
    EXPECT_TRUE(co_await until([&] { return sent() >= first; })) << sent() - at_start;
    EXPECT_EQ(sent(), first);
    flags(c.flag);
    for (int i = 0; i < 5; ++i) {
      answers(objects);
      co_await r.sleep_for(2ms);
    }
    EXPECT_EQ(sent(), first);
    flags(0);
    EXPECT_TRUE(co_await until([&] { return sent() == first + 8; })) << sent() - first;
    flags(c.flag);
    answers(objects);
    co_await r.sleep_for(2ms);
    EXPECT_EQ(sent(), first + 8);
    flags(0);
    const char* at = c.backfill ? "/Backfilling" : "/Recovering";
    EXPECT_TRUE(co_await until([&] {
      answers(objects);
      return state().find(at) == std::string::npos || sent() >= first + objects - 8 + 1;
    })) << state();
    EXPECT_GE(sent(), at_start + objects + c.backfill);
    if (!c.backfill) EXPECT_NE(state().find("/Clean"), std::string::npos) << state();
  });
}
TEST_P(QuietPeerTest, IntervalChange) {
  const Case c = GetParam();
  if (!c.waits) return;
  run(2, [&]() -> rt::Task<void> {
    for (int i = 0; i < 20; ++i) co_await write(i);
    flags(c.flag);
    co_await joins(c.backfill);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(sent(), at_start);
    EXPECT_TRUE(the_pg()->held_back());
    on({0});
    EXPECT_FALSE(the_pg()->held_back());  // at once, not with the next map in which it is active
    says_what_it_has(true);  // (all but nothing: it is not asked for)
    // All that osd.1 is sent is the query of the new interval: no push and no scan, neither at the change
    // nor when the flag goes. (The query waits until the writes before are committed, and the PG can be
    // active by then: we answer it before it is sent. Once the PG is clean it is on its way.)
    EXPECT_TRUE(co_await until([&] { return state().find("Active/Clean") != std::string::npos; })) << state();
    EXPECT_EQ(sent(), at_start + 1);
    flags(0);
    co_await r.sleep_for(20ms);
    EXPECT_EQ(sent(), at_start + 1);
    co_await write(1);
  });
}

// norebalance holds the backfill of a PG that is only in the wrong place.
TEST_F(QuietTest, MisplacedWaits) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 20; ++i) co_await write(i);
    flags(CEPH_OSDMAP_NOREBALANCE);
    co_await joins(true, true);
    co_await r.sleep_for(20ms);
    EXPECT_FALSE(the_pg()->ps().is_degraded()) << state();
    EXPECT_TRUE(the_pg()->held_back());
    EXPECT_EQ(sent(), at_start);
    flags(0);
    EXPECT_TRUE(co_await until([&] { return sent() > at_start; })) << state();
  });
}

// It becomes degraded while it is held, by a client's write, and no map comes.
TEST_F(QuietTest, DegradedWithNoNewMap) {
  run(2, [&]() -> rt::Task<void> {
    flags(CEPH_OSDMAP_NOREBALANCE);
    co_await joins(true);
    co_await r.sleep_for(5ms);
    EXPECT_FALSE(the_pg()->ps().is_degraded()) << state();  // (it has no objects)
    EXPECT_TRUE(the_pg()->held_back());
    EXPECT_EQ(sent(), at_start);
    send_write(1);  // (osd.1 does not answer)
    EXPECT_TRUE(co_await until([&] { return sent() == at_start + 1; }));
    the_pg()->publish_stats_to_osd();  // as every few seconds
    EXPECT_TRUE(the_pg()->ps().is_degraded()) << state();
    EXPECT_TRUE(co_await until([&] { return sent() > at_start + 1; }));  // the scan
    EXPECT_FALSE(the_pg()->held_back());
  });
}

// Under norecover, an op for an object that osd.1 misses still has it recovered.
TEST_F(QuietTest, WhatAClientWaitsForIsRecovered) {
  run(2, [&]() -> rt::Task<void> {
    for (int i = 0; i < 20; ++i) co_await write(i);
    flags(CEPH_OSDMAP_NORECOVER);
    co_await joins(false);
    co_await r.sleep_for(20ms);
    const size_t before = at_start;
    EXPECT_EQ(sent(), before);
    rt::spawn_fn([this]() -> rt::Task<void> {
      auto pgp = the_pg();
      if (pgp) co_await pgp->recover_object(name(3));  // as recover_held() does
    });
    EXPECT_TRUE(co_await until([&] { return sent() > before; }, 1s));
    co_await r.sleep_for(20ms);
    EXPECT_EQ(sent(), before + 1);  // that one alone
  });
}

// The hints of a client's read go with each op, and reach the data cache.
TEST_F(QuietTest, ReadsThatAreNotToBeCached) {
  run(1, [&]() -> rt::Task<void> {
    constexpr uint64_t kPart = 64 << 10;
    constexpr uint32_t dont = CEPH_OSD_OP_FLAG_FADVISE_DONTNEED, once = CEPH_OSD_OP_FLAG_FADVISE_NOCACHE,
                       will = CEPH_OSD_OP_FLAG_FADVISE_WILLNEED, seq = CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
    auto cached = [&] { return osd->store().stats().cache_bytes; };
    int i = 0;
    auto fresh = [&]() -> rt::Task<void> {  // two parts, on the disk apart, and not in the cache
      ++i;
      for (int p : {0, 1})
        co_await ask(i, {extent(CEPH_OSD_OP_WRITE, p * kPart, kPart, 0, std::string(kPart, 'a' + p))}, true);
    };
    const uint64_t empty = cached();
    for (int code : {CEPH_OSD_OP_READ, CEPH_OSD_OP_SYNC_READ, CEPH_OSD_OP_SPARSE_READ})
      for (uint32_t f : {dont, once, dont | once | seq}) {
        co_await fresh();
        co_await ask(i, {extent(code, 0, kPart, f)});
        EXPECT_EQ(cached(), empty) << code << " " << f;
      }
    uint64_t was = empty;
    for (int code : {CEPH_OSD_OP_READ, CEPH_OSD_OP_SYNC_READ, CEPH_OSD_OP_SPARSE_READ})
      for (uint32_t f : {uint32_t(0), seq, dont | will}) {
        co_await fresh();
        co_await ask(i, {extent(code, 0, kPart, f)});
        EXPECT_EQ(cached(), was += kPart) << code << " " << f;
      }
    // Two reads in one message, one of them with the hint.
    co_await fresh();
    co_await ask(i, {extent(CEPH_OSD_OP_READ, 0, kPart, dont), extent(CEPH_OSD_OP_READ, kPart, 4096, 0)});
    EXPECT_EQ(cached(), was += 4096);
    co_await ask(i, {extent(CEPH_OSD_OP_READ, 0, kPart, 0)});
    EXPECT_EQ(cached(), was += kPart);
    // A comparison reads as well.
    const std::string same(4096, 'a');
    co_await fresh();
    co_await ask(i, {extent(CEPH_OSD_OP_CMPEXT, 0, same.size(), dont, same)});
    EXPECT_EQ(cached(), was);
    co_await ask(i, {extent(CEPH_OSD_OP_CMPEXT, 0, same.size(), 0, same)});
    EXPECT_GT(cached(), was);
  });
}

// Several class calls in one message: cls_log makes the keys of its entries of the number of
// the op, which goes on from call to call as in ceph-osd, also past one that fails and may.
TEST_F(QuietTest, ClassCallsInOneMessage) {
  run(1, [&]() -> rt::Task<void> {
    auto call = [](const std::string& cls, const std::string& method, ceph::bufferlist in, uint32_t flags = 0) {
      OSDOp o;
      o.op.op = CEPH_OSD_OP_CALL;
      o.op.flags = flags;
      o.op.cls.class_len = cls.size();
      o.op.cls.method_len = method.size();
      o.op.cls.indata_len = in.length();
      o.indata.append(cls + method);
      o.indata.append(in);
      o.op.payload_len = o.indata.length();
      return o;
    };
    ceph::bufferlist two, junk;
    cls::log::ops::add_op op;
    for (int i = 0; i < 2; ++i)
      op.entries.emplace_back(ceph::real_time(std::chrono::seconds(1000)), "s", "n", ceph::bufferlist());
    encode(op, two);
    junk.append("junk");
    for (int i = 0; i < 5; ++i) co_await write(i);  // the PG's version, not the object's
    const std::string v = std::to_string(the_pg()->ps().get_info().last_user_version) + ".";
    EXPECT_NE(v, "0.");
    const int log = 9;
    std::vector<OSDOp> ops{extent(CEPH_OSD_OP_CREATE, 0, 0, 0), call("log", "add", two),
                           call("log", "add", junk, CEPH_OSD_OP_FLAG_FAILOK), call("log", "add", two)};
    co_await ask(log, std::move(ops), true);
    std::set<std::string> ids;
    co_await osd->store().read_index([&] {
      ids.clear();
      if (const auto on = osd->store().lookup(name(log)))
        osd->store().omap_scan(*on, "", false, [&](std::string_view k, std::string_view) {
          ids.insert(std::string(k.substr(k.rfind('_') + 1)));
          return true;
        });
    });
    // The create is 0; the first call reads the header (1), writes two entries (2, 3) and the
    // header (4), and is one itself (5); the failed one (6); the header again (7), and the entries.
    EXPECT_EQ(ids, (std::set<std::string>{v + "2", v + "3", v + "8", v + "9"}));
  });
}

// A client's xattr ops read what was before the message, as with ceph-osd. The gateway gives
// up an upload so: it deletes the object, and then checks its version, in one message.
TEST_F(QuietTest, XattrsAsBeforeTheMessage) {
  run(1, [&]() -> rt::Task<void> {
    auto attr = [](int code, const std::string& name, const std::string& value, uint32_t flags = 0) {
      OSDOp o;
      o.op.op = code;
      o.op.flags = flags;
      o.op.xattr.name_len = name.size();
      o.op.xattr.value_len = value.size();
      o.op.xattr.cmp_op = CEPH_OSD_CMPXATTR_OP_EQ;
      o.op.xattr.cmp_mode = CEPH_OSD_CMPXATTR_MODE_STRING;
      o.indata.append(name + value);
      o.op.payload_len = o.indata.length();
      return o;
    };
    // (A refused one counts as an error of the message, which ask() expects none of.)
    constexpr uint32_t may = CEPH_OSD_OP_FLAG_FAILOK;
    const auto write = extent(CEPH_OSD_OP_WRITE, 0, 3, 0, "new");
    auto size = [&](int i) {
      const auto on = osd->store().lookup(name(i));
      return on ? int64_t(on->size) : -1;
    };
    co_await ask(0, {attr(CEPH_OSD_OP_SETXATTR, "v", "1"), attr(CEPH_OSD_OP_GETXATTR, "v", "", may)}, true);
    EXPECT_EQ(size(0), 0);
    co_await ask(0, {attr(CEPH_OSD_OP_SETXATTR, "v", "2"), attr(CEPH_OSD_OP_CMPXATTR, "v", "1"),
                     attr(CEPH_OSD_OP_GETXATTR, "v", ""), attr(CEPH_OSD_OP_GETXATTRS, "", ""), write}, true);
    EXPECT_EQ(size(0), 3);
    co_await ask(0, {attr(CEPH_OSD_OP_CMPXATTR, "v", "2"), attr(CEPH_OSD_OP_CMPXATTR, "none", "")});
    co_await ask(0, {extent(CEPH_OSD_OP_DELETE, 0, 0, 0), attr(CEPH_OSD_OP_CMPXATTR, "v", "2"),
                     attr(CEPH_OSD_OP_GETXATTR, "v", ""), attr(CEPH_OSD_OP_GETXATTRS, "", "")}, true);
    EXPECT_EQ(size(0), -1);

    // An object that is deleted, with a clone: an object without xattrs for a message that
    // writes, and none for one that reads.
    const std::vector<snapid_t> snaps{1};
    auto results = [](const ceph::ref_t<MOSDOp>& m) {
      std::vector<int> r;
      for (auto& o : m->ops) r.push_back(o.rval);
      return r;
    };
    auto whiteout = [&](int i) -> rt::Task<void> {
      co_await ask(i, {attr(CEPH_OSD_OP_SETXATTR, "a", "1"), write}, true);
      co_await ask(i, {extent(CEPH_OSD_OP_DELETE, 0, 0, 0)}, true, snaps);
    };
    const std::vector<OSDOp> asked{attr(CEPH_OSD_OP_CMPXATTR, "a", "", may), attr(CEPH_OSD_OP_GETXATTR, "a", "", may),
                                   attr(CEPH_OSD_OP_GETXATTRS, "", "", may)};
    int i = 0;
    for (const auto& first : {write, extent(CEPH_OSD_OP_CREATE, 0, 0, 0), attr(CEPH_OSD_OP_SETXATTR, "a", "2"),
                              extent(CEPH_OSD_OP_WRITEFULL, 0, 3, 0, "all")}) {
      co_await whiteout(++i);
      auto m = co_await ask(i, asked);
      EXPECT_EQ(results(m), (std::vector<int>{-ENOENT, -ENOENT, -ENOENT}));
      auto ops = asked;
      ops.insert(ops.begin(), first);
      m = co_await ask(i, ops, true, snaps);
      EXPECT_EQ(results(m), (std::vector<int>{0, 1, -ENODATA, 0})) << i;
      EXPECT_GE(size(i), 0);
    }

    // New data for all of the object, and a clone's in its place: still what was before.
    ++i;
    co_await ask(i, {attr(CEPH_OSD_OP_SETXATTR, "a", "1"), write}, true);
    co_await ask(i, {attr(CEPH_OSD_OP_SETXATTR, "a", "2")}, true, snaps);
    OSDOp back;
    back.op.op = CEPH_OSD_OP_ROLLBACK;
    back.op.snap.snapid = 1;
    co_await ask(i, {extent(CEPH_OSD_OP_WRITEFULL, 0, 3, 0, "all"), attr(CEPH_OSD_OP_CMPXATTR, "a", "2"), back,
                     attr(CEPH_OSD_OP_CMPXATTR, "a", "2")}, true, snaps);
    co_await ask(i, {attr(CEPH_OSD_OP_CMPXATTR, "a", "1")});
  });
}

// A message whose op waits for the disk goes on when its PG is removed meanwhile. (Its caller
// drops it then.) Nothing of the PG may be used after the wait.
TEST_F(QuietTest, ClassCallWhosePgIsRemoved) {
  run(1, [&]() -> rt::Task<void> {
    for (int i = 0; i < 5; ++i) co_await write(i);
    co_await ask(9, {extent(CEPH_OSD_OP_WRITE, 0, 65536, 0, std::string(65536, 'd'))}, true);
    const uint64_t version = the_pg()->ps().get_info().last_user_version;
    EXPECT_GE(version, 6u);
    auto m = ceph::make_message<MOSDOp>(0, ++tid, name(9), pg, now(), CEPH_OSD_FLAG_WRITE, CEPH_FEATURES_ALL);
    m->set_src(entity_name_t::CLIENT(1));
    OSDOp call;
    const std::string what = "versioninc";
    ceph::bufferlist in;
    encode(cls_version_inc_op(), in);
    call.op.op = CEPH_OSD_OP_CALL;
    call.op.cls.class_len = 7;
    call.op.cls.method_len = 3;
    call.op.cls.indata_len = in.length();
    call.indata.append(what);
    call.indata.append(in);
    m->ops = {extent(CEPH_OSD_OP_READ, 0, 65536, 0), call};
    mallopt(M_PERTURB, 0xa5);  // what is freed is overwritten: a use of it shows
    const auto [r, seen] = co_await OsdTest::ops_while_removed(*osd, pg, conn, m);
    mallopt(M_PERTURB, 0);
    EXPECT_EQ(r, 0);
    EXPECT_EQ(m->ops[1].rval, 0);
    EXPECT_EQ(seen, version);
    EXPECT_EQ(the_pg(), nullptr);
  });
}

// ---- Reads into the client's memory (osd/oob_push.h). The transfers themselves: osd_oob_test.
struct FakePusher : oob::Pusher {
  enum Way { kLands, kRefused, kNotStarted, kFails, kIncomplete, kWaits };
  void stop() override {}
  oob::PushStats stats() const override { return {}; }
  std::string describe() const override { return "fake"; }
  bool can(const oob::Delivery& d, uint64_t len) const override { return d.token == "good" && len >= oob::kLeast; }
  bool submit(Job j) override {
    ++asked;
    start_in = j.start_by - Clock::now();
    land_in = j.land_by - Clock::now();
    if (way == kRefused) return false;
    waiting = std::move(j);
    if (way != kWaits) answer(way);
    return true;
  }
  void answer(Way w) {
    const Job j = std::move(waiting);
    if (w == kLands || w == kIncomplete) mem = j.data->to_str();
    const uint32_t crc = j.d->flags & oob::Delivery::kCrc32c ? oob::crc32c(*j.data) : 0;
    if (w == kLands) j.done({0, true, true, crc});
    if (w == kIncomplete) j.done({0, true, false, crc});
    if (w == kFails) j.done({-ETIMEDOUT, true, false});
    if (w == kNotStarted) j.done({-ETIMEDOUT, false, false});
  }
  Way way = kLands;
  int asked = 0;
  Clock::duration start_in{}, land_in{};
  std::string mem;
  Job waiting{};
};

class PushedReads : public QuietTest {
 protected:
  static constexpr uint64_t kLen = 2 << 20;
  void with(std::function<rt::Task<void>()> f, bool push = true, int copies = 1) {
    run(copies, [&, f, push]() -> rt::Task<void> {
      connect();
      net::Msgr2ConnTest::features(*conn);
      if (push) {
        auto p = std::make_unique<FakePusher>();
        fake = p.get();
        OsdTest::pusher(*osd, std::move(p));
      }
      co_await fill('a');
      co_await f();
    });
  }
  rt::Task<void> fill(char c) {
    whole.clear();
    for (uint64_t at = 0; at < kLen; at += 512 << 10) {
      const std::string part(512 << 10, char(c + at / (512 << 10)));
      co_await ask(0, {extent(CEPH_OSD_OP_WRITE, at, part.size(), 0, part)}, true);
      whole += part;
    }
    replies();
  }
  struct Read {
    std::vector<OSDOp> ops = {extent(CEPH_OSD_OP_READ, 0, kLen, 0)};
    std::vector<oob::Delivery> to = {good()};
    int object = 0, attempt = 0;
    double age = 0;  // since it came, in seconds
  };
  static oob::Delivery good(uint32_t flags = 0) {
    oob::Delivery d;
    d.token = "good";
    d.flags = flags;
    return d;
  }
  void send(Read q) {
    auto m = ceph::make_message<MOSDOp>(0, ++tid, name(q.object), pg, now(), CEPH_OSD_FLAG_READ, CEPH_FEATURES_ALL);
    m->ops = q.ops;
    m->set_retry_attempt(q.attempt);
    oob::encode_with(*m, CEPH_FEATURES_ALL, q.to);
    auto n = ceph::make_message<MOSDOp>();  // as it comes
    n->set_header(m->get_header());
    ceph::bufferlist front = m->get_payload();
    n->set_payload(front);
    n->set_tid(tid);
    n->set_src(entity_name_t::CLIENT(1));
    utime_t at = ceph_clock_now();
    at.set_from_double(double(at) - q.age);
    n->set_recv_stamp(at);
    n->decode_payload();
    OsdTest::op(*osd, conn, n);
  }
  struct Reply {
    int r = 1;
    std::vector<std::string> data;
    std::vector<oob::Result> res;
  };
  std::map<ceph_tid_t, Reply> replies() {
    for (auto& m : end.read(g_ctx.get(), peer_end)) {
      if (m->get_type() != CEPH_MSG_OSD_OPREPLY) continue;
      auto p = ceph::ref_cast<MOSDOpReply>(m);
      Reply x{p->get_result(), {}, oob::results_of(*p)};
      std::vector<OSDOp> ops;
      p->claim_ops(ops);
      for (auto& o : ops) x.data.push_back(o.outdata.to_str());
      came[p->get_tid()] = std::move(x);
    }
    return came;
  }
  rt::Task<Reply> reply(ceph_tid_t t) {
    EXPECT_TRUE(co_await until([&] { return replies().contains(t); }));
    co_return came[t];
  }
  rt::Task<Reply> get(Read q) {
    send(std::move(q));
    co_return co_await reply(tid);
  }
  // The data came in the reply, all of it, and what the reply says of the transfer.
  void in_the_reply(const Reply& x, uint32_t flags) {
    EXPECT_EQ(x.r, 0);
    EXPECT_EQ(x.data.size(), 1u);
    EXPECT_TRUE(x.data.at(0) == whole);
    EXPECT_EQ(x.res.size(), 1u);
    if (x.res.size() != 1) return;
    EXPECT_EQ(x.res[0].flags, flags);
    EXPECT_EQ(x.res[0].bytes, 0u);
  }
  // It is there, and not in the reply too.
  void landed(const Reply& x, const std::string& data) {
    EXPECT_EQ(x.r, 0);
    EXPECT_EQ(x.data, std::vector<std::string>{""});
    EXPECT_TRUE(fake->mem == data);
    EXPECT_EQ(x.res.size(), 1u);
    if (x.res.size() == 1) EXPECT_EQ(x.res[0].flags, kLanded);
  }
  // A read whose transfer goes on until the test ends it.
  rt::Task<int> under_way() {
    fake->way = FakePusher::kWaits;
    const int before = fake->asked;
    send({});
    EXPECT_TRUE(co_await until([&] { return fake->asked == before + 1; }));
    co_return tid;
  }
  bool in(const char* what) { return state().find(what) != std::string::npos; }
  static constexpr uint32_t kDeclined = oob::Result::kDeclined, kLanded = oob::Result::kLanded;
  FakePusher* fake = nullptr;
  std::string whole;
  ClientEnd end;
  std::map<ceph_tid_t, Reply> came;
};

TEST_F(PushedReads, Lands) {
  with([&]() -> rt::Task<void> {
    for (uint32_t crc : {0u, oob::Delivery::kCrc32c}) {
      Read q;
      q.to = {good(crc)};
      const auto x = co_await get(q);
      EXPECT_EQ(x.r, 0);
      EXPECT_EQ(x.data, std::vector<std::string>{""});
      EXPECT_TRUE(fake->mem == whole);
      EXPECT_EQ(x.res.size(), 1u);
      if (x.res.size() != 1) co_return;
      EXPECT_EQ(x.res[0].bytes, kLen);
      EXPECT_EQ(x.res[0].flags, kLanded | (crc ? oob::Result::kCrc32c : 0));
      ceph::bufferlist b;
      b.append(whole);
      EXPECT_EQ(x.res[0].crc32c, crc ? oob::crc32c(b) : 0);
    }
    EXPECT_GT(fake->start_in, 4s);
    EXPECT_LE(fake->start_in, 5s);
    EXPECT_LE(fake->land_in, 8s);
  });
}

// Whatever becomes of the transfer, the client has its data, and knows if more may come.
TEST_F(PushedReads, FallsBack) {
  with([&]() -> rt::Task<void> {
    for (auto [way, flags] : {std::pair{FakePusher::kRefused, kDeclined}, {FakePusher::kNotStarted, kDeclined},
                              {FakePusher::kFails, 0u}, {FakePusher::kIncomplete, 0u}}) {
      fake->way = way;
      in_the_reply(co_await get({}), flags);
    }
    EXPECT_EQ(fake->asked, 4);
  });
}

// None of these is even tried.
TEST_F(PushedReads, NotTried) {
  with([&]() -> rt::Task<void> {
    Read other, again, late;
    other.to[0].token = "other";
    again.attempt = 1;
    late.age = 6;
    for (auto& q : {other, again, late}) in_the_reply(co_await get(q), kDeclined);
    // A short one: fewer bytes than asked for, at the object's end.
    Read end;
    end.ops = {extent(CEPH_OSD_OP_READ, kLen - 4096, kLen, 0)};
    auto x = co_await get(end);
    EXPECT_EQ(x.data.at(0), whole.substr(kLen - 4096));
    EXPECT_EQ(x.res.at(0).flags, kDeclined);
    // Two in one message.
    Read two;
    two.ops.push_back(two.ops[0]);
    two.to.push_back(good());
    x = co_await get(two);
    EXPECT_TRUE(x.data.at(0) == whole && x.data.at(1) == whole);
    EXPECT_EQ(x.res.size(), 2u);
    EXPECT_EQ(x.res.at(1).flags, kDeclined);
    // No such object.
    Read none;
    none.object = 5;
    x = co_await get(none);
    EXPECT_EQ(x.r, -ENOENT);
    EXPECT_EQ(x.res.at(0).flags, kDeclined);
    // Not asked for, or not understood: nothing is said of it.
    Read plain, odd;
    plain.to.clear();
    odd.to.push_back(good());
    for (auto& q : {plain, odd}) {
      x = co_await get(q);
      EXPECT_TRUE(x.data.at(0) == whole);
      EXPECT_TRUE(x.res.empty());
    }
    EXPECT_EQ(fake->asked, 0);
    // Sent again, but the client knows that the first is over.
    again.to = {good(oob::Delivery::kPriorSettled)};
    x = co_await get(again);
    EXPECT_EQ(x.res.at(0).flags, kLanded);
  });
}

TEST_F(PushedReads, SwitchedOff) {
  with([&]() -> rt::Task<void> {
    const auto x = co_await get({});
    EXPECT_TRUE(x.data.at(0) == whole);
    EXPECT_TRUE(x.res.empty());
  }, false);
}

// The time that it waited here counts.
TEST_F(PushedReads, WaitedBefore) {
  with([&]() -> rt::Task<void> {
    Read q;
    q.age = 3;
    EXPECT_EQ((co_await get(q)).res.at(0).flags, kLanded);
    EXPECT_LE(fake->start_in, 2s);
    EXPECT_LE(fake->land_in, 5s);
    q.age = -100;  // the clock was set back
    EXPECT_EQ((co_await get(q)).res.at(0).flags, kLanded);
    EXPECT_LE(fake->start_in, 5s);
  });
}

// While one is under way: a write to the object does not wait for it, nor changes what it takes.
TEST_F(PushedReads, WriteMeanwhile) {
  with([&]() -> rt::Task<void> {
    fake->way = FakePusher::kWaits;
    send({});
    const auto t = tid;
    EXPECT_TRUE(co_await until([&] { return fake->asked == 1; }));
    const std::string before = whole;
    co_await fill('p');
    EXPECT_FALSE(whole == before);
    EXPECT_FALSE(replies().contains(t));
    fake->answer(FakePusher::kLands);
    EXPECT_EQ((co_await reply(t)).res.at(0).flags, kLanded);
    EXPECT_TRUE(fake->mem == before);
  });
}

// The PG moves meanwhile: the answer says what became of it all the same.
TEST_F(PushedReads, MovesMeanwhile) {
  with([&]() -> rt::Task<void> {
    fake->way = FakePusher::kWaits;
    send({});
    EXPECT_TRUE(co_await until([&] { return fake->asked == 1; }));
    if (fake->asked != 1) co_return;
    on({0, 1});  // (nobody is there: it stays in peering)
    co_await r.sleep_for(5ms);
    EXPECT_FALSE(the_pg()->ps().is_active());
    fake->answer(FakePusher::kLands);
    EXPECT_EQ((co_await reply(tid)).res.at(0).flags, kLanded);
  });
}

// The client goes meanwhile: nobody to answer, and nothing breaks.
TEST_F(PushedReads, ClientGoesMeanwhile) {
  with([&]() -> rt::Task<void> {
    fake->way = FakePusher::kWaits;
    send({});
    EXPECT_TRUE(co_await until([&] { return fake->asked == 1; }));
    if (fake->asked != 1) co_return;
    conn->close();
    co_await r.sleep_for(5ms);
    const auto before = osd->stats().ops;
    fake->answer(FakePusher::kFails);
    EXPECT_TRUE(co_await until([&] { return osd->stats().ops == before + 1; }));
  });
}

// osd.1 misses the object: the read waits until it has it, and its data goes into the client's memory
// then. That wait counts: one that has too little time left gets the data in the reply.
TEST_F(PushedReads, WaitsForRecovery) {
  with([&]() -> rt::Task<void> {
    flags(CEPH_OSDMAP_NORECOVER);  // (only what clients wait for)
    co_await joins(false);
    EXPECT_TRUE(the_pg()->is_missing_anywhere(name(0)));
    const size_t before = sent();
    send({});
    const auto t = tid;
    Read old;
    old.age = 4.9;
    send(old);
    EXPECT_TRUE(co_await until([&] { return sent() > before; }));
    co_await r.sleep_for(200ms);
    EXPECT_EQ(fake->asked, 0);
    EXPECT_FALSE(replies().contains(t) || replies().contains(t + 1));
    answers(1);
    landed(co_await reply(t), whole);
    EXPECT_LE(fake->start_in, 4800ms);
    in_the_reply(co_await reply(t + 1), kDeclined);
    EXPECT_EQ(fake->asked, 1);
    EXPECT_FALSE(the_pg()->is_missing_anywhere(name(0)));
  }, true, 2);
}

// osd.1 joins while a transfer is under way: the object is recovered, and written, all the same. And
// what lands is what was read.
TEST_F(PushedReads, RecoveryMeanwhile) {
  with([&]() -> rt::Task<void> {
    const auto t = co_await under_way();
    const std::string before = whole;
    co_await joins(false);
    EXPECT_TRUE(co_await until([&] { return sent() > at_start; }));
    answers(1);
    EXPECT_TRUE(co_await until([&] { return in("/Clean"); })) << state();
    const size_t clean = sent();
    send_write(0);
    EXPECT_TRUE(co_await until([&] { return sent() > clean; })) << "the write waits for the transfer";
    EXPECT_FALSE(replies().contains(t));
    fake->answer(FakePusher::kLands);
    landed(co_await reply(t), before);
  }, true, 2);
}

// Reads during a backfill: before the object is sent to osd.1, on its way there (then it waits, as any
// op on it), and once osd.1 has it. A transfer does not hold the backfill up.
TEST_F(PushedReads, Backfill) {
  with([&]() -> rt::Task<void> {
    co_await joins(true);
    EXPECT_TRUE(co_await until([&] { return sent() == at_start + 1; })) << sent() - at_start;  // the scan
    landed(co_await get({}), whole);
    const auto t = co_await under_way();
    answers(0);
    EXPECT_TRUE(co_await until([&] { return sent() == at_start + 2; })) << sent() - at_start;  // the object
    fake->answer(FakePusher::kLands);
    landed(co_await reply(t), whole);
    const int asked = fake->asked;
    send({});
    co_await r.sleep_for(20ms);
    EXPECT_EQ(fake->asked, asked);
    answers(1);
    EXPECT_TRUE(co_await until([&] { return fake->asked == asked + 1; }));
    EXPECT_TRUE(co_await until([&] { return sent() > at_start + 2; }));  // the backfill goes on
    EXPECT_FALSE(replies().contains(tid));
    fake->answer(FakePusher::kLands);
    landed(co_await reply(tid), whole);
    fake->way = FakePusher::kLands;
    landed(co_await get({}), whole);
  }, true, 2);
}

// Reads of what is being scrubbed go into the client's memory as ever, and a transfer does not hold the
// scrub up.
TEST_F(PushedReads, Scrub) {
  with([&]() -> rt::Task<void> {
    co_await write(1);
    for (bool deep : {false, true}) {
      const utime_t before = scrubbed();
      // A write that has begun: the scrub holds the chunk, with both objects, and waits for it.
      co_await osd->lock_object(name(1));
      send_write(1);
      the_pg()->request_scrub(deep, false);
      EXPECT_TRUE(OsdTest::scrub(*osd, ceph_clock_now()));
      EXPECT_TRUE(co_await until([&] { return the_pg()->scrub_blocks(name(0)); }));
      fake->way = FakePusher::kLands;
      landed(co_await get({}), whole);
      const auto t = co_await under_way();
      EXPECT_TRUE(the_pg()->scrubbing() && the_pg()->scrub_blocks(name(0)));
      osd->unlock_object(name(1));
      EXPECT_TRUE(co_await scrub_ends());
      EXPECT_GT(scrubbed(), before);
      EXPECT_FALSE(in("inconsistent")) << state();
      EXPECT_FALSE(replies().contains(t));
      fake->answer(FakePusher::kLands);
      landed(co_await reply(t), whole);
    }
  });
}

// Our copy is damaged: the client gets osd.1's, never ours. With no other there is an error, and nothing is
// written into its memory.
TEST_F(PushedReads, DamagedCopy) {
  with([&]() -> rt::Task<void> {
    co_await joins(false);
    EXPECT_TRUE(co_await until([&] { return sent() > at_start; }));
    answers(1);
    EXPECT_TRUE(co_await until([&] { return in("/Clean"); })) << state();
    int err = 0;
    PushOp theirs = co_await read_push(osd->store(), name(0), the_pg()->ps().get_info().last_update, &err);
    EXPECT_EQ(err, 0);
    for (auto fault : {store::Store::ReadFault::kError, store::Store::ReadFault::kBadData}) {
      // (Other bytes than ours, to tell them apart.)
      const std::string data(kLen, fault == store::Store::ReadFault::kError ? 'y' : 'z');
      theirs.data.clear();
      theirs.data.append(data);
      const uint64_t repaired = OsdTest::reads_repaired(*osd);
      const int asked = fake->asked;
      const size_t before = sent();
      osd->store().inject_data_error(name(0), fault);
      send({});
      EXPECT_TRUE(co_await until([&] { return sent() > before; }));  // the pull
      EXPECT_EQ(fake->asked, asked);
      auto m = ceph::make_message<MOSDPGPush>();
      m->from = pg_shard_t(1);
      m->pgid = pg;
      m->map_epoch = now();
      m->min_epoch = the_pg()->ps().get_last_peering_reset();
      m->pushes.push_back(theirs);
      osd->store().inject_data_error(name(0), fault, 0);  // (it is written again, elsewhere)
      the_pg()->handle_push(m);
      landed(co_await reply(tid), data);
      EXPECT_EQ(fake->asked, asked + 1);
      EXPECT_EQ(OsdTest::reads_repaired(*osd), repaired + 1);
    }
  }, true, 2);
}
TEST_F(PushedReads, DamagedOnlyCopy) {
  with([&]() -> rt::Task<void> {
    osd->store().inject_data_error(name(0), store::Store::ReadFault::kError);
    const auto x = co_await get({});
    EXPECT_EQ(x.r, -EIO);
    EXPECT_EQ(x.data, std::vector<std::string>{""});
    EXPECT_EQ(x.res.size(), 1u);
    if (x.res.size() == 1) EXPECT_EQ(x.res[0].flags, kDeclined);
    EXPECT_EQ(fake->asked, 0);
  });
}

}  // namespace
}  // namespace nvosd::osd

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"mon_host", "127.0.0.1:1"}, {"log_file", ""}, {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
