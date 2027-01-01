// The OSD's maps: made from what the monitors send (MapBuilder), stored and read
// again (MapStore), on the helper thread, and in an Osd without monitors.
#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <functional>
#include <future>
#include <map>
#include <memory>
#include <random>
#include <set>

#include "client_end.h"
#include "global/global_init.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/PaxosServiceMessage.h"
#include "messages/MMonGetOSDMap.h"
#include "messages/MOSDAlive.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGTemp.h"
#include "mon/MonSub.h"
#include "osd/helper.h"
#include "osd/map_builder.h"
#include "osd/op_caps.h"
#include "osd/map_store.h"
#include "osd/osd.h"
#include "rt/reactor.h"
#include "store/store.h"
#include "temp_file.h"

using namespace std::chrono_literals;

namespace {
boost::intrusive_ptr<CephContext> g_ctx;
}

namespace nvosd::net {
struct Msgr2ConnTest {
  // A client's connection, as after its handshake.
  static void client(Msgr2Conn& c) {
    c.limited_ = true;
    c.features_ = CEPH_FEATURES_ALL;
  }
  static void rights(Msgr2Conn& c, const std::string& caps) {
    c.peer_caps_ = AuthCapsInfo();
    ceph::encode(caps, c.peer_caps_.caps);
  }
};
}  // namespace nvosd::net

namespace nvosd::osd {

struct OsdTest {
  static void message(Osd& o, ceph::ref_t<MOSDMap> m) { o.handle_mon_message(std::move(m)); }
  static epoch_t want_full(Osd& o) { return o.want_full_; }
  static uint64_t full_asked(Osd& o) { return o.full_asked_; }
  static bool busy(Osd& o) { return o.map_busy_; }
  static bool helping(Osd& o) { return o.map_helping_; }
  static void wait_for(Osd& o, epoch_t e, std::function<void()> fn) { o.wait_for_map(e, std::move(fn)); }
  static void up(Osd& o) { o.up_ = true; }
  static net::Msgr2Server& server(Osd& o) { return *o.server_; }
  static void op(Osd& o, std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> m) { o.dispatch_op(std::move(c), std::move(m)); }
  static size_t clients_waiting(Osd& o) { return o.backoffs_.size(); }
  static void command(Osd& o, std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MCommand> m) { o.handle_command(std::move(c), std::move(m)); }
  static void look_at_options(Osd& o) { o.look_at_history_options(); }
  static size_t waiting_for_map(Osd& o) { return o.waiting_for_map_.size(); }
  // The client has heard of all that it was told (one core: ids from 0).
  static void acked(Osd& o, const std::shared_ptr<net::Msgr2Conn>& c) {
    for (uint64_t id = 0; id < 100; ++id)
      if (Osd::ClientBackoffs::Backoff b; o.backoffs_.ack(c.get(), id, &b)) o.send_unblock(b);
  }
  static void new_session(Osd& o) { o.on_mon_session(); }
  static uint64_t maps_shared(Osd& o) { return o.stats_.maps_shared; }
  static size_t ops_held(Osd& o, spg_t pg) {
    auto it = o.held_.find(pg);
    return it == o.held_.end() ? 0 : it->second.size();
  }
  static void forget_newest(Osd& o) { o.newest_incs_.clear(); }
  static MapBuilder& builder(Osd& o) { return o.builder_; }
  static void refetch_timeout(Osd& o, rt::Clock::duration d) { o.refetch_timeout_ = d; }
  static store::Store& store(Osd& o) { return *o.store_; }
  static MapStore& maps(Osd& o) { return *o.map_store_; }
  static void event(Osd& o, spg_t pg, PGPeeringEventRef e) { o.queue_pg_event(pg, std::move(e)); }
  static void pgs_loaded(Osd& o) {  // as run()
    o.pgs_loaded_ = true;
    o.let_maps_go();
  }
  static size_t decoded(Osd& o) { return o.maps_.size(); }
  static epoch_t oldest_decoded(Osd& o) { return o.maps_.begin()->first; }
  static void stay(Osd& o, rt::Clock::duration d) { o.maps_stay_ = d; }
  static void reports(Osd& o) { rt::spawn(o.report_loop()); }
  static size_t may_ask(Osd& o) { return o.may_ask_.size(); }
  static rt::Clock::duration stay(Osd& o) { return o.maps_stay_; }
  // The PG was here, and its removal has not ended: what comes meanwhile waits.
  static void after_removal(Osd& o, spg_t pg, PGPeeringEventRef e) { o.after_removal_[pg].push_back(std::move(e)); }
  static void removed(Osd& o, spg_t pg) {
    if (auto kept = o.after_removal_.extract(pg))
      for (auto& e : kept.mapped()) o.queue_pg_event(pg, std::move(e));
  }
  // Was the pool full for clients in that epoch? None: it is not known (any more).
  static std::optional<bool> was_full(Osd& o, epoch_t e, int64_t pool) {
    auto it = o.epochs_.find(e);
    return it == o.epochs_.end() ? std::nullopt : std::optional(it->second.has(pool));
  }
  // A client's write of `sent` is dropped: may its next one, sent with the map after that, run?
  static bool next_may_run(Osd& o, spg_t pg, epoch_t sent) {
    int there = 0;  // (the connection is only compared)
    std::shared_ptr<net::Msgr2Conn> c(std::make_shared<int>(), reinterpret_cast<net::Msgr2Conn*>(&there));
    const hobject_t oid(object_t("o"), "", CEPH_NOSNAP, pg.ps(), pg.pool(), "");
    auto op = [&](int tid, epoch_t e) { return ceph::make_message<MOSDOp>(0, tid, oid, pg, e, 0, 0); };
    o.drop_write(pg, oid, c, *op(5, sent));
    const bool may = o.dropped_.at(pg).may_run(oid, c, 6, sent + 1);
    o.dropped_.erase(pg);
    return may;
  }
  static bool paused(Osd& o, spg_t pg, epoch_t e) { return o.pauses_writes(pg, e); }
  static void boot(Osd& o) { o.send_boot(); }
  static NotLoaded& not_loaded(Osd& o) { return o.sh_.not_loaded; }
  static bool may_boot(Osd& o) { return o.may_boot(); }
  static epoch_t ahead(Osd& o) { return o.ahead_ ? o.ahead_->get_epoch() : 0; }
  template <class O>
  static void retry(O& o, rt::Clock::duration d, uint64_t held = 0) {
    if constexpr (requires { o.map_retry_; }) o.map_retry_ = d;
    if constexpr (requires { o.maps_held_max_; }) if (held) o.maps_held_max_ = held;
  }
};

namespace {

constexpr uint64_t kFeatures = CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED;
hobject_t own(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 0, -1, ""); }
std::string key(epoch_t e) {
  char b[16];
  snprintf(b, sizeof b, "%010u", e);
  return b;
}
std::string str(const ceph::bufferlist& bl) { return bl.to_str(); }

// The monitors: every epoch as an incremental and as a full map.
struct Mon {
  explicit Mon(int osds = 20, unsigned seed = 1, int pg_bits = 0) : rng(seed), n(osds) {
    uuid_d f;
    f.generate_random();
    now = std::make_shared<OSDMap>();
    now->build_simple_with_pool(g_ctx.get(), 1, f, osds, pg_bits, pg_bits);
    now->encode(fulls[1], kFeatures);
  }
  epoch_t newest() const { return now->get_epoch(); }
  // more: added to the change. bytes: about so much more in the incremental.
  void step(size_t bytes = 0, std::function<void(OSDMap::Incremental&)> more = {}) {
    OSDMap::Incremental i(newest() + 1);
    i.fsid = now->get_fsid();
    const int o = rng() % n;
    if (now->is_up(o)) {
      i.new_state[o] = CEPH_OSD_UP;
    } else {
      entity_addr_t a;
      a.parse(("v2:10.0." + std::to_string(o / 250) + "." + std::to_string(o % 250 + 1) + ":6800/" + std::to_string(i.epoch)).c_str());
      i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(a);
      i.new_weight[o] = CEPH_OSD_IN;
    }
    if (rng() % 3 == 0) i.new_up_thru[rng() % n] = i.epoch;
    // (Kept in the map until the next such step.)
    if (bytes) {
      std::string junk(bytes, 0);
      for (auto& c : junk) c = 'a' + rng() % 26;
      i.new_erasure_code_profiles["p"] = {{"junk", junk}};
    }
    if (more) more(i);
    add(i, kFeatures);
  }
  void add(OSDMap::Incremental& i, uint64_t map_features, uint64_t inc_features = kFeatures) {
    auto next = std::make_shared<OSDMap>();
    next->deepish_copy_from(*now);
    ASSERT_EQ(next->apply_incremental(i), 0);
    next->encode(fulls[i.epoch], map_features);
    i.full_crc = next->get_crc();
    i.encode(incs[i.epoch], inc_features);
    now = next;
  }
  void steps(int k) {
    while (k--) step();
  }
  // What a build makes of the map's bytes: for a comparison.
  std::string truth(epoch_t e) {
    OSDMap m;
    ceph::bufferlist copy = fulls.at(e);
    m.decode(copy);
    return again(m);
  }
  static std::string again(const OSDMap& m) {
    ceph::bufferlist bl;
    m.encode(bl, kFeatures);
    return bl.to_str();
  }
  MapBuilder::Maps some(const MapBuilder::Maps& from, epoch_t a, epoch_t b) const {
    return a > b ? MapBuilder::Maps{} : MapBuilder::Maps{from.lower_bound(a), from.upper_bound(b)};
  }
  std::vector<MapStore::Item> items(epoch_t a, epoch_t b) const {
    std::vector<MapStore::Item> v;
    for (epoch_t e = a; e <= b; ++e) v.push_back({e, false, incs.at(e)});
    return v;
  }
  ceph::ref_t<MOSDMap> message(epoch_t full_a, epoch_t full_b, epoch_t inc_a, epoch_t inc_b, epoch_t oldest = 1) const {
    auto m = ceph::make_message<MOSDMap>(now->get_fsid(), kFeatures);
    m->maps = some(fulls, full_a, full_b);
    m->incremental_maps = some(incs, inc_a, inc_b);
    m->cluster_osdmap_trim_lower_bound = oldest;
    m->newest_map = newest();
    return m;
  }

  std::mt19937 rng;
  int n;
  std::shared_ptr<OSDMap> now;
  MapBuilder::Maps fulls, incs;
};

class MapsTest : public ::testing::Test {
 protected:
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
  uint64_t size = 64 << 20;
  TempFile file;
  rt::Reactor r;

  void run(std::function<rt::Task<void>()> f) {
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
      co_await f();
      done = true;
    });
    r.run();
    EXPECT_TRUE(done);
  }
  rt::Task<std::unique_ptr<store::Store>> open(std::string path = "") {
    std::string err;
    auto s = co_await store::Store::open(path.empty() ? file.path() : path, opts, &err);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  // What a start finds is right: every map as the monitors have it, the newest,
  // and enough of them.
  rt::Task<MapStore::Loaded> check(store::Store& s, Mon& mon, epoch_t newest, epoch_t oldest) {
    MapStore ms(s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_FALSE(l.damaged) << *l.damaged << " " << l.why;
    EXPECT_EQ(l.newest, newest);
    if (newest) {
      EXPECT_EQ(l.maps.empty() ? 0 : l.maps.rbegin()->first, newest);
      EXPECT_LE(l.maps.empty() ? ~0u : l.maps.begin()->first, oldest);
    }
    for (auto& [e, m] : l.maps) {
      EXPECT_EQ(m->get_epoch(), e);
      if (Mon::again(*m) != mon.truth(e)) ADD_FAILURE() << "epoch " << e << " is another map";
    }
    co_return l;
  }
  // As older builds kept them.
  static void put_old(store::Txn& t, Mon& mon, epoch_t e) {
    ceph::bufferlist bl = mon.fulls.at(e);
    t.touch(own("nvosd_osdmaps"));
    t.omap_setkeys(own("nvosd_osdmaps"), {{key(e), std::move(bl)}});
  }
  // Their Osd::mount(): the epochs, or none if it refuses.
  static std::optional<std::set<epoch_t>> old_build_starts(store::Store& s) {
    std::set<epoch_t> v;
    auto on = s.lookup(own("nvosd_osdmaps"));
    if (!on) return v;
    try {
      for (auto& [k, bl] : s.omap_all(*on)) {
        OSDMap m;
        ceph::bufferlist copy = bl;
        m.decode(copy);
        v.insert(m.get_epoch());
      }
    } catch (const ceph::buffer::error&) {
      return {};
    }
    return v;
  }
  // Nothing free but what is kept back.
  rt::Task<void> fill(store::Store& s, bool brim) {
    int n = 0;
    for (size_t size : {size_t(512) << 10, size_t(64) << 10, size_t(4) << 10})
      for (;; ++n) {
        store::Txn t;
        ceph::bufferlist b;
        b.append(std::string(size, 'f'));
        t.write(hobject_t(object_t("fill" + std::to_string(n)), "", CEPH_NOSNAP, n, 1, ""), 0, std::move(b));
        if (co_await s.commit(std::move(t)) != 0) break;
      }
    if (brim)
      for (size_t size : {size_t(100000), size_t(3000)})
        for (;; ++n) {
          store::Txn t;
          ceph::bufferlist b;
          b.append(std::string(size, 'f'));
          t.omap_setkeys(hobject_t(object_t("fill" + std::to_string(n)), "", CEPH_NOSNAP, n, 1, ""), {{"k", b}});
          if (co_await s.commit(std::move(t)) != 0) break;
        }
    co_await s.checkpoint();
  }
  void copy_to(const std::string& to) {
    int a = ::open(file.path().c_str(), O_RDONLY), b = ::open(to.c_str(), O_RDWR);
    ASSERT_GE(a, 0);
    ASSERT_GE(b, 0);
    ASSERT_EQ(ftruncate(b, 0), 0);
    ASSERT_EQ(ftruncate(b, size), 0);
    std::vector<char> buf(1 << 20), zero(1 << 20, 0);
    for (uint64_t at = 0; at < size; at += buf.size()) {
      ASSERT_EQ(pread(a, buf.data(), buf.size(), at), ssize_t(buf.size()));
      if (buf != zero) ASSERT_EQ(pwrite(b, buf.data(), buf.size(), at), ssize_t(buf.size()));
    }
    ::close(a);
    ::close(b);
  }
};

// ---------------------------------------------------------------- MapStore

TEST_F(MapsTest, Empty) {
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_TRUE(l.maps.empty());
    EXPECT_FALSE(l.damaged);
    EXPECT_EQ(co_await ms.put({}), 0);
    EXPECT_FALSE(ms.full_due());
    EXPECT_EQ(old_build_starts(*s), std::set<epoch_t>{});  // nothing was changed
    co_await s->close();
  });
}

// Messages of any size, gaps, full maps in between and from the OSD itself, small
// and large ones, with crashes and clean stops: a start always finds the maps of the last
// put(), the same as the monitors', as far back as promised.
TEST_F(MapsTest, StoredMatchesTheMonitors) {
  size = 128 << 20;
  run([&]() -> rt::Task<void> {
    for (unsigned seed = 1; seed <= 3; ++seed) {
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
      Mon mon(20, seed);
      auto& rng = mon.rng;
      auto s = co_await open();
      auto ms = std::make_unique<MapStore>(*s);
      MapStore::Loaded l;
      EXPECT_EQ(co_await ms->load(&l), 0);
      EXPECT_EQ(co_await ms->put({{1, true, mon.fulls[1]}}), 0);
      epoch_t had = 1, since = 1;  // since: the last gap
      size_t puts_off = 0;
      while (had < 900) {
        const int k = rng() % 4 ? 1 + rng() % 5 : 40;
        for (int i = 0; i < k; ++i) mon.step(rng() % 40 == 0 ? rng() % 400000 : 0);
        std::vector<MapStore::Item> items;
        epoch_t from = had + 1;
        if (rng() % 60 == 0) {  // the monitors trimmed
          from = since = mon.newest();
          items.push_back({from, true, mon.fulls[from]});
        } else {
          items = mon.items(from, mon.newest());
          if (rng() % 20 == 0) items[rng() % items.size()] = {from, true, mon.fulls[from]};
          std::map<epoch_t, MapStore::Item> once;
          for (auto& i : items) once[i.epoch] = i;
          for (epoch_t e = from; e <= mon.newest(); ++e)
            if (!once.contains(e)) once[e] = {e, false, mon.incs[e]};
          items.clear();
          for (auto& [e, i] : once) items.push_back(i);
        }
        EXPECT_EQ(co_await ms->put(std::move(items)), 0);
        had = mon.newest();
        if (ms->full_due()) {
          const int p = co_await ms->put_full(had, mon.fulls[had]);
          EXPECT_GE(p, 0);
          puts_off += p == 0;
        }
        EXPECT_LE(ms->incrementals().size() + ms->fulls().size(), 200u + 2 * MapStore::kDue + 80);
        if (rng() % 8 == 0) {
          if (rng() % 2) co_await s->close();
          s = nullptr;
          s = co_await open();
          const epoch_t oldest = std::max(since, had >= 200 ? had - 199 : 1);
          co_await check(*s, mon, had, oldest);
          ms = std::make_unique<MapStore>(*s);
          l = {};
          EXPECT_EQ(co_await ms->load(&l), 0);
        }
        if (HasFailure()) co_return;
      }
      EXPECT_EQ(puts_off, 0u);
      co_await s->close();
      s = nullptr;
      s = co_await open();
      const auto f = co_await s->fsck(true, false, true);
      EXPECT_EQ(f.errors - f.orphans, 0u);
      co_await s->close();
    }
  });
}

// What is kept: 200 epochs, and from the full map that the oldest needs.
TEST_F(MapsTest, Trim) {
  run([&]() -> rt::Task<void> {
    Mon mon(200);  // (a full map is then larger than 50 incrementals)
    mon.steps(320);
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    for (epoch_t e = 2; e <= 320; ++e) {
      EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0);
      if (ms.full_due()) EXPECT_EQ(co_await ms.put_full(e, mon.fulls[e]), 1);
      const auto f = ms.fulls();
      EXPECT_EQ(f.back(), e < 51 ? 1 : (e - 1) / 50 * 50 + 1);
      // Of the full ones at 1, 51, 101...: the newest that is 199 or more behind.
      EXPECT_EQ(f.front(), e < 250 ? 1 : (e - 200) / 50 * 50 + 1) << e;
      EXPECT_EQ(ms.incrementals().front(), f.front() + 1);
      if (e >= 198 && e <= 202 || e >= 248 && e <= 252) co_await check(*s, mon, e, e >= 200 ? e - 199 : 1);
    }
    // The data of those that went is free.
    size_t objects = 0;
    hobject_t next;
    for (auto& o : s->list_range(hobject_t(), hobject_t::get_max(), 1000, &next)) objects += o.oid.name.starts_with("nvosd_osdmap.");
    EXPECT_EQ(objects, ms.fulls().size());
    co_await s->close();
  });
}

// Maps larger than a log record (1 MiB here), an incremental and a full one: no
// refusal. (With maps as omap values that stopped the OSD: #99.)
TEST_F(MapsTest, LargerThanARecord) {
  size = 256 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon;
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    const size_t at = s->max_record();
    EXPECT_LE(at, 1u << 20);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    // Around the limits: in the entry, a record, several of them.
    for (size_t b : {at / 8 - 5000, at / 8 - 100, at / 8, at / 8 + 5000, at - 5000, at, at + 5000, 3 * at}) {
      mon.step(b);
      const epoch_t e = mon.newest();
      EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0) << b;
      EXPECT_EQ(co_await ms.put_full(e, mon.fulls[e]), 1) << b;
      co_await check(*s, mon, e, 1);
    }
    // All in one message, small ones between.
    const epoch_t had = mon.newest();
    for (int i = 0; i < 40; ++i) mon.step(i % 7 == 3 ? at + i : i % 5 ? 0 : at / 9);
    EXPECT_EQ(co_await ms.put(mon.items(had + 1, mon.newest())), 0);
    co_await check(*s, mon, mon.newest(), 1);
    co_await s->close();
  });
}

// A store without room. Incrementals go in to the brim, however many a message has;
// a full map is put off, in the end written in pieces. Not one message size may
// miss that: OSDs that were down together get the same ones.
TEST_F(MapsTest, FullStore) {
  size = 256 << 20;
  run([&]() -> rt::Task<void> {
    for (const int n : {1, 7, 10, 40}) {
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
      Mon mon(200);
      auto s = co_await open();
      MapStore ms(*s);
      MapStore::Loaded l;
      EXPECT_EQ(co_await ms.load(&l), 0);
      EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
      mon.steps(5);  // (so that no chain is a multiple of 10)
      EXPECT_EQ(co_await ms.put(mon.items(2, 6)), 0);
      co_await fill(*s, true);
      size_t put_off = 0, stored = 0;
      unsigned longest = 0;
      while (mon.newest() < 1300) {
        const epoch_t from = mon.newest() + 1;
        mon.steps(n);
        const epoch_t e = mon.newest();
        const int p = co_await ms.put(mon.items(from, e));
        EXPECT_EQ(p, 0) << e << ", messages of " << n;
        longest = std::max(longest, ms.chain());
        if (ms.full_due()) {
          const int f = co_await ms.put_full(e, mon.fulls[e]);
          EXPECT_GE(f, 0);
          put_off += f == 0;
          stored += f == 1;
        }
        if (HasFailure()) co_return;
      }
      std::cout << "messages of " << n << ": put off " << put_off << ", stored " << stored << ", longest chain " << longest << "\n";
      EXPECT_GE(put_off, 5u);
      EXPECT_GE(stored, 3u);
      EXPECT_LE(longest, MapStore::kOverdue + 100);
      const epoch_t e = mon.newest();
      s = nullptr;  // crash
      s = co_await open();
      co_await check(*s, mon, e, e - MapStore::kKeptNoRoom + 1);
      co_await s->close();
    }
  });
}

// Pieces of a full map that does not fit are not left in the last of the room, and those that
// would only just fit are not written: with the tries the OSD gets as far as without.
TEST_F(MapsTest, PiecesThatDoNotFit) {
  size = 128 << 20;
  run([&]() -> rt::Task<void> {
    for (const int osds : {100, 175, 250, 325, 400, 475, 550, 700, 850, 1000}) {
      epoch_t ends[2];
      for (const bool tries : {false, true}) {
        EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
        Mon mon(osds);
        auto s = co_await open();
        MapStore ms(*s);
        MapStore::Loaded l;
        EXPECT_EQ(co_await ms.load(&l), 0);
        EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
        co_await fill(*s, true);
        int p = 0;
        size_t left = 0;
        while (p == 0 && mon.newest() < 700) {
          mon.step();
          const epoch_t e = mon.newest();
          p = co_await ms.put(mon.items(e, e));
          // (What could not go at once goes with the next commit.)
          if (tries && p == 0 && ms.fulls().back() == 1)
            if (auto on = s->lookup(own("nvosd_osdmap_parts"))) left = std::max(left, s->omap_all(*on).size());
          if (p == 0 && tries && ms.full_due()) EXPECT_GE(co_await ms.put_full(e, mon.fulls[e]), 0);
        }
        ends[tries] = mon.newest();
        EXPECT_EQ(left, 0u);
        co_await s->close();
      }
      std::cout << osds << " OSDs: ends at " << ends[0] << " without tries, " << ends[1] << " with\n";
      EXPECT_GE(ends[1] + 5, ends[0]) << osds;
    }
  });
}

// A large incremental that does not go in: nothing of it stays, small ones still go in.
TEST_F(MapsTest, NothingLeftOfALargeOneThatFailed) {
  size = 128 << 20;
  run([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
    Mon mon;
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    co_await fill(*s, true);
    ceph::bufferlist large;
    large.append(std::string(8 << 20, 'x'));
    EXPECT_EQ(co_await ms.put({{2, false, large}}), -ENOSPC);
    if (auto on = s->lookup(own("nvosd_osdmap_parts"))) EXPECT_EQ(s->omap_all(*on).size(), 0u);
    mon.steps(3);
    EXPECT_EQ(co_await ms.put(mon.items(2, 4)), 0);
    co_await check(*s, mon, 4, 1);
    co_await s->close();
  });
}

// A store so small that what is kept back is not enough for the chain either: put()
// says so, and all that it had stored is there.
TEST_F(MapsTest, NothingLeft) {
  size = 40 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon(200);
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    co_await fill(*s, true);
    int p = 0;
    while (p == 0 && mon.newest() < 700) {
      mon.step();
      const epoch_t e = mon.newest();
      p = co_await ms.put(mon.items(e, e));
      if (p == 0 && ms.full_due()) EXPECT_GE(co_await ms.put_full(e, mon.fulls[e]), 0);
    }
    EXPECT_EQ(p, -ENOSPC);
    const epoch_t had = mon.newest() - 1;
    std::cout << "ends at epoch " << had << "\n";
    s = nullptr;
    s = co_await open();
    co_await check(*s, mon, had, had >= 200 ? had - 199 : 1);
    // With room again it goes on.
    hobject_t next;
    for (auto& o : s->list_range(hobject_t(), hobject_t::get_max(), 10, &next))
      if (o.pool == 1) {
        store::Txn t;
        t.remove(o);
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    co_await s->checkpoint();
    MapStore again(*s);
    l = {};
    EXPECT_EQ(co_await again.load(&l), 0);
    EXPECT_EQ(co_await again.put(mon.items(had + 1, had + 1)), 0);
    co_await check(*s, mon, had + 1, had >= 199 ? had - 198 : 1);
    co_await s->close();
  });
}

// A chain may be of any length: the OSD goes on, starts, and once there is room again (or
// nobody had stored a full map) it is short again.
TEST_F(MapsTest, LongChain) {
  run([&]() -> rt::Task<void> {
    Mon mon(3);
    mon.steps(1500);
    auto s = co_await open();
    auto ms = std::make_unique<MapStore>(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms->load(&l), 0);
    EXPECT_EQ(co_await ms->put({{1, true, mon.fulls[1]}}), 0);
    for (epoch_t e = 2; e <= 1241; e += 40) EXPECT_EQ(co_await ms->put(mon.items(e, e + 39)), 0) << e;
    EXPECT_EQ(ms->chain(), 1240u);
    co_await s->close();
    s = co_await open();
    co_await check(*s, mon, 1241, 1042);
    ms = std::make_unique<MapStore>(*s);
    l = {};
    EXPECT_EQ(co_await ms->load(&l), 0);
    EXPECT_TRUE(ms->full_due());
    EXPECT_EQ(co_await ms->put(mon.items(1242, 1281)), 0);
    EXPECT_EQ(co_await ms->put_full(1281, mon.fulls[1281]), 1);
    EXPECT_EQ(ms->chain(), 0u);
    co_await check(*s, mon, 1281, 1082);
    co_await s->close();
  });
}

// A crash at any moment of a put() of large maps, also in pieces: what was stored
// before is there, and the chain is whole up to some epoch.
TEST_F(MapsTest, CrashWhileStoring) {
  for (bool full_store : {false, true}) {
    size = full_store ? 128 << 20 : 24 << 20;
    run([&]() -> rt::Task<void> {
      Mon mon;
      auto s = co_await open();
      MapStore ms(*s);
      MapStore::Loaded l;
      EXPECT_EQ(co_await ms.load(&l), 0);
      EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
      if (full_store) co_await fill(*s, false);
      for (int i = 0; i < 6; ++i) mon.step(i == 2 ? 300000 : i == 4 ? 200000 : 0);
      std::set<epoch_t> seen;
      int crashes = 0, rc = 1;
      rt::spawn_fn([&]() -> rt::Task<void> {
        rc = co_await ms.put(mon.items(2, 7));
        if (rc == 0) rc = std::min(0, co_await ms.put_full(7, mon.fulls[7]));
      });
      TempFile c;
      auto start_on = [&]() -> rt::Task<void> {
        auto s2 = co_await open(c.path());
        MapStore m2(*s2);
        MapStore::Loaded l2;
        EXPECT_EQ(co_await m2.load(&l2), 0);
        EXPECT_FALSE(l2.damaged) << l2.why;
        EXPECT_GE(l2.newest, 1u);
        seen.insert(l2.newest);
        co_await check(*s2, mon, l2.newest, 1);
        // And on from there.
        if (l2.newest < 7) EXPECT_EQ(co_await m2.put(mon.items(l2.newest + 1, 7)), 0);
        co_await check(*s2, mon, 7, 1);
        co_await s2->close();
      };
      while (rc == 1 && !HasFailure()) {
        ++crashes;
        copy_to(c.path());
        std::thread([&] {  // (ours stands still meanwhile)
          rt::Reactor other;
          rt::spawn_fn([&]() -> rt::Task<void> { co_await start_on(); });
          other.run();
        }).join();
        co_await r.sleep_for(20us);
      }
      EXPECT_EQ(rc, 0);
      std::cout << crashes << " crashes, at " << seen.size() << " different epochs\n";
      EXPECT_GE(seen.size(), 3u);
      co_await s->close();
    });
  }
}

// Damaged on the disk: the epoch is named, those before are there, and once the
// monitors have sent the rest again all is as it was. In every form.
TEST_F(MapsTest, Damaged) {
  size = 128 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon(200);
    for (int i = 0; i < 119; ++i) mon.step(i == 30 ? 200000 : i == 32 ? 100 : 0);
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    for (epoch_t e = 2; e <= 120; ++e) {
      EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0);
      if (ms.full_due()) EXPECT_EQ(co_await ms.put_full(e, mon.fulls[e]), 1);
    }
    const auto dir = own("nvosd_osdmap_dir");
    auto entry = [&](std::string k) { return s->omap_all(*s->lookup(dir)).at(k); };
    auto damage = [&](std::string k) -> rt::Task<void> {
      auto v = entry(k).to_str();
      if (v.size() > 100) v[v.size() / 2] ^= 1;  // in the map
      else v[v.size() / 2] ^= 0x55;
      ceph::bufferlist b;
      b.append(v);
      store::Txn t;
      t.omap_setkeys(dir, {{k, b}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    };
    auto refetched = [&](epoch_t at) -> rt::Task<void> {
      MapStore m(*s);
      MapStore::Loaded d;
      EXPECT_EQ(co_await m.load(&d), 0);
      EXPECT_EQ(d.damaged, at) << d.why;
      EXPECT_FALSE(d.why.empty());
      EXPECT_EQ(d.newest, 120u);
      EXPECT_EQ(d.maps.empty() ? 0 : d.maps.rbegin()->first, at == 1 ? 0 : at - 1);
      if (at == 1) EXPECT_EQ(co_await m.put({{1, true, mon.fulls[1]}}), 0);
      else EXPECT_EQ(co_await m.put(mon.items(at, std::min(120u, at + 39))), 0);
      co_await check(*s, mon, 120, 1);  // (what comes after is still good)
    };
    co_await damage("f" + key(32));  // (the large incremental made one due; harmless by itself)
    co_await check(*s, mon, 120, 1);
    for (epoch_t e : {2, 20, 32, 60, 119, 120}) {
      co_await damage("i" + key(e));
      co_await refetched(e);
    }
    co_await damage("f" + key(1));
    co_await refetched(1);
    // An entry that is nonsense, and one of nothing.
    for (std::string v : {"", "x", "\xff\xff\xff\xff\xff\xff\xff\xff"}) {
      ceph::bufferlist b;
      b.append(v);
      store::Txn t;
      t.omap_setkeys(dir, {{"i" + key(70), b}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await refetched(70);
    }
    // A large one's data.
    store::Txn t;
    ceph::bufferlist b;
    b.append("damage");
    t.write(own("nvosd_osdmap.i" + key(32)), 100000, b);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await refetched(32);
    // Gone, though the ones around it are there.
    store::Txn t2;
    t2.omap_rmkeys(dir, {"i" + key(40)});
    EXPECT_EQ(co_await s->commit(std::move(t2)), 0);
    co_await refetched(40);
    // An incremental at a full map that is good: no harm.
    const epoch_t f = ms.fulls().back();
    co_await damage("i" + key(f));
    co_await check(*s, mon, 120, 1);
    co_await s->close();
  });
}

// ------------------------------------------------------- upgrade and way back

TEST_F(MapsTest, UpgradeAndBack) {
  size = 256 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(500);
    auto s = co_await open();
    for (epoch_t e = 51; e <= 250; ++e) {
      store::Txn t;
      put_old(t, mon, e);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    std::set<epoch_t> expect;
    for (epoch_t e = 51; e <= 250; ++e) expect.insert(e);
    {
      MapStore ms(*s);
      co_await check(*s, mon, 250, 51);
      // Nothing new stored yet: an older build still starts, and there is no way to go.
      EXPECT_EQ(old_build_starts(*s), expect);
      size_t n = 1;
      std::string err;
      EXPECT_EQ(co_await MapStore::to_old_form(*s, &n, &err), 0) << err;
      EXPECT_EQ(n, 0u);
      MapStore::Loaded l;
      EXPECT_EQ(co_await ms.load(&l), 0);
      EXPECT_EQ(co_await ms.put(mon.items(251, 251)), 0);
    }
    EXPECT_FALSE(old_build_starts(*s));
    s = nullptr;  // crash
    s = co_await open();
    EXPECT_FALSE(old_build_starts(*s));
    co_await check(*s, mon, 251, 52);
    // And on, until no map of the old form is left.
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    for (epoch_t e = 252; e <= 500; ++e) {
      EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0);
      if (ms.full_due()) EXPECT_EQ(co_await ms.put_full(e, mon.fulls[e]), 1);
      if (e == 260 || e == 449 || e == 500) co_await check(*s, mon, e, e - 199);
    }
    EXPECT_EQ(s->omap_all(*s->lookup(own("nvosd_osdmaps"))).size(), 1u);  // the marker
    EXPECT_FALSE(old_build_starts(*s));

    // The way back.
    size_t n = 0;
    std::string err;
    EXPECT_EQ(co_await MapStore::to_old_form(*s, &n, &err), 0) << err;
    EXPECT_EQ(n, 200u);
    s = nullptr;
    s = co_await open();
    expect.clear();
    for (epoch_t e = 301; e <= 500; ++e) expect.insert(e);
    EXPECT_EQ(old_build_starts(*s), expect);
    hobject_t next;
    for (auto& o : s->list_range(hobject_t(), hobject_t::get_max(), 1000, &next)) EXPECT_EQ(o.oid.name, "nvosd_osdmaps");
    // The older build stores one, then up again.
    mon.steps(2);
    store::Txn t;
    put_old(t, mon, 501);
    t.omap_rmkeyrange(own("nvosd_osdmaps"), key(0), key(302));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_await check(*s, mon, 501, 302);
    MapStore up(*s);
    l = {};
    EXPECT_EQ(co_await up.load(&l), 0);
    EXPECT_EQ(co_await up.put(mon.items(502, 502)), 0);
    EXPECT_FALSE(old_build_starts(*s));
    co_await check(*s, mon, 502, 303);
    co_await s->close();
  });
}

// A new OSD's store, which never had maps of the old form, is refused too.
TEST_F(MapsTest, NewStoreIsRefusedByOlderBuilds) {
  run([&]() -> rt::Task<void> {
    Mon mon;
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    EXPECT_FALSE(old_build_starts(*s));
    co_await s->close();
  });
}

// A crash at any moment of the way back leaves a store that exactly one of the two
// starts on.
TEST_F(MapsTest, CrashOnTheWayBack) {
  size = 32 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon(60);
    mon.steps(259);
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    for (epoch_t e = 2; e <= 260; ++e) {
      EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0);
      if (ms.full_due()) EXPECT_EQ(co_await ms.put_full(e, mon.fulls[e]), 1);
    }
    std::vector<std::unique_ptr<TempFile>> copies;
    size_t n = 0;
    int rc = 1;
    std::string err;
    rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await MapStore::to_old_form(*s, &n, &err); });
    auto snap = [&] {
      copies.push_back(std::make_unique<TempFile>());
      copy_to(copies.back()->path());
    };
    while (rc == 1) {
      if (copies.size() < 80) snap();
      co_await r.sleep_for(20us);
    }
    EXPECT_EQ(rc, 0) << err;
    EXPECT_EQ(n, 200u);
    snap();
    int before = 0, after = 0;
    for (auto& c : copies) {
      auto s2 = co_await open(c->path());
      if (auto v = old_build_starts(*s2)) {
        ++after;
        EXPECT_EQ(v->size(), 200u);
        EXPECT_EQ(*v->rbegin(), 260u);
        EXPECT_FALSE(s2->lookup(own("nvosd_osdmap_dir")));
      } else {
        ++before;
      }
      co_await check(*s2, mon, 260, 61);  // (this build starts on both)
      EXPECT_FALSE(s2->lookup(own("nvosd_osdmaps_back")));
      co_await s2->close();
      if (HasFailure()) co_return;
    }
    std::cout << before << " crashes before, " << after << " after\n";
    EXPECT_GE(before, 5);
    EXPECT_GE(after, 1);
    co_await s->close();
  });
}

TEST_F(MapsTest, NoRoomForTheWayBack) {
  size = 40 << 20;
  run([&]() -> rt::Task<void> {
    Mon mon(100);
    mon.steps(220);
    auto s = co_await open();
    MapStore ms(*s);
    MapStore::Loaded l;
    EXPECT_EQ(co_await ms.load(&l), 0);
    EXPECT_EQ(co_await ms.put({{1, true, mon.fulls[1]}}), 0);
    for (epoch_t e = 2; e <= mon.newest(); ++e) EXPECT_EQ(co_await ms.put(mon.items(e, e)), 0);
    co_await fill(*s, false);
    size_t n = 0;
    std::string err;
    EXPECT_EQ(co_await MapStore::to_old_form(*s, &n, &err), -ENOSPC);
    EXPECT_NE(err.find("no room"), std::string::npos) << err;
    EXPECT_EQ(n, 0u);
    EXPECT_FALSE(old_build_starts(*s));
    EXPECT_FALSE(s->lookup(own("nvosd_osdmaps_back")));
    co_await check(*s, mon, mon.newest(), mon.newest() - 199);
    co_await s->close();
  });
}

// -------------------------------------------------------------- MapBuilder

StoredMapRef decoded(const ceph::bufferlist& bl) {
  auto m = std::make_shared<OSDMap>();
  ceph::bufferlist copy = bl;
  m->decode(copy);
  return m;
}

TEST(MapBuilderTest, Messages) {
  Mon mon;
  mon.steps(60);
  MapBuilder b;
  EXPECT_TRUE(b.build(nullptr, {}, {}).maps.empty());
  EXPECT_TRUE(b.build(nullptr, {}, mon.some(mon.incs, 2, 5)).maps.empty());
  // The first: the newest full map, and what follows.
  auto x = b.build(nullptr, mon.some(mon.fulls, 3, 4), mon.some(mon.incs, 5, 44));
  ASSERT_EQ(x.maps.size(), 41u);
  EXPECT_EQ(x.items.size(), 41u);
  EXPECT_TRUE(x.items[0].full);
  EXPECT_FALSE(x.items[1].full);
  for (auto& m : x.maps) EXPECT_EQ(Mon::again(*m), mon.truth(m->get_epoch()));
  EXPECT_EQ(str(x.newest_full), str(mon.fulls[44]));
  auto prev = x.maps.back();
  // Nothing new, some of it new, a hole without a full map, and one with it.
  EXPECT_TRUE(b.build(prev, {}, mon.some(mon.incs, 30, 44)).maps.empty());
  EXPECT_EQ(b.build(prev, {}, mon.some(mon.incs, 30, 46)).maps.size(), 2u);
  EXPECT_TRUE(b.build(prev, {}, mon.some(mon.incs, 46, 50)).maps.empty());
  // (Only if the monitors' oldest is not before it: else what is between is still to come.)
  for (epoch_t oldest : {0, 1, 44, 45, 46, 49}) {
    x = b.build(prev, mon.some(mon.fulls, 50, 50), mon.some(mon.incs, 51, 55), 0, oldest);
    EXPECT_TRUE(x.maps.empty() && x.items.empty() && !x.need_full && x.log.empty()) << oldest;
  }
  x = b.build(prev, mon.some(mon.fulls, 45, 45), {});  // (no gap)
  EXPECT_EQ(x.maps.size(), 1u);
  x = b.build(prev, mon.some(mon.fulls, 50, 50), mon.some(mon.incs, 51, 55), 0, 51);
  EXPECT_EQ(x.maps.size(), 6u);
  x = b.build(prev, mon.some(mon.fulls, 50, 50), mon.some(mon.incs, 51, 55), 0, 50);
  ASSERT_EQ(x.maps.size(), 6u);
  EXPECT_EQ(x.maps[0]->get_epoch(), 50u);
  EXPECT_EQ(x.log.size(), 1u);
  EXPECT_TRUE(b.checking());
}

TEST(MapBuilderTest, OurMapIsWrong) {
  Mon mon;
  mon.steps(20);
  MapBuilder b;
  auto prev = decoded(mon.fulls[5]);
  int at = 0;
  b.spoil = [&](OSDMap& m) { if (++at == 3) m.set_flag(CEPH_OSDMAP_NOOUT); };
  auto x = b.build(prev, {}, mon.some(mon.incs, 6, 15));
  EXPECT_EQ(x.maps.size(), 2u);
  EXPECT_EQ(x.need_full, 8u);
  EXPECT_EQ(x.log.size(), 1u);
  prev = x.maps.back();
  // Its incremental would do now, but the full map is what we wait for.
  EXPECT_TRUE(b.build(prev, {}, mon.some(mon.incs, 8, 15), 8).maps.empty());
  x = b.build(prev, mon.some(mon.fulls, 8, 8), mon.some(mon.incs, 8, 15), 8);
  EXPECT_EQ(x.maps.size(), 8u);
  EXPECT_TRUE(x.items[0].full);
  EXPECT_EQ(x.need_full, 0u);
  EXPECT_TRUE(b.checking());
  for (auto& m : x.maps) EXPECT_EQ(Mon::again(*m), mon.truth(m->get_epoch()));
}

// Monitors of another release: their full maps have a CRC we do not get. One full
// map is asked for, not one each time; it is said once; and it ends by itself.
TEST(MapBuilderTest, MonitorsEncodeOtherwise) {
  Mon mon;
  mon.steps(5);
  const uint64_t other = kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_REEF);
  const uint64_t says = kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_TENTACLE);  // (not what they do)
  auto foreign = [&](int k) {
    while (k--) {
      OSDMap::Incremental i(mon.newest() + 1);
      i.fsid = mon.now->get_fsid();
      i.new_up_thru[1] = i.epoch;
      mon.add(i, other, says);
    }
  };
  for (int round = 0; round < 2; ++round) {
    MapBuilder b;
    StoredMapRef prev = decoded(mon.fulls[mon.newest()]);
    const epoch_t from = mon.newest() + 1;
    foreign(50);
    int asked = 0;
    size_t said = 0;
    for (epoch_t e = from, only = 0; e <= mon.newest();) {
      auto x = b.build(prev, only ? mon.some(mon.fulls, only, only) : MapBuilder::Maps{},
                       mon.some(mon.incs, e, e + 9), only);
      said += x.log.size();
      only = x.need_full;
      asked += only != 0;
      if (!x.maps.empty()) prev = x.maps.back();
      ASSERT_LE(asked, 1);
      e = prev->get_epoch() + 1;
    }
    EXPECT_EQ(asked, 1);
    EXPECT_EQ(said, 2u);  // asking, and that it is off
    EXPECT_FALSE(b.checking());
    // A damaged incremental is not used all the same.
    foreign(1);
    MapBuilder::Maps bad = mon.some(mon.incs, mon.newest(), mon.newest());
    std::string v = bad.begin()->second.to_str();
    v[v.size() / 2] ^= 4;
    bad.begin()->second.clear();
    bad.begin()->second.append(v);
    auto x = b.build(prev, {}, bad);
    EXPECT_TRUE(x.maps.empty());
    EXPECT_EQ(x.need_full, mon.newest());
    x = b.build(prev, mon.some(mon.fulls, mon.newest(), mon.newest()), {}, mon.newest());
    ASSERT_EQ(x.maps.size(), 1u);
    prev = x.maps[0];
    // They encode as we do again. Our map may lack something that theirs has.
    const bool lacks = round == 1;
    if (lacks) {
      auto other_map = std::make_shared<OSDMap>();
      other_map->deepish_copy_from(*prev);
      other_map->set_flag(CEPH_OSDMAP_NOOUT);
      prev = other_map;
    }
    const epoch_t first = mon.newest() + 1;
    mon.steps(3);
    x = b.build(prev, {}, mon.some(mon.incs, first, first + 2));
    if (lacks) {
      EXPECT_EQ(x.need_full, first);
      x = b.build(prev, mon.some(mon.fulls, first, first), mon.some(mon.incs, first, first + 2), first);
    }
    EXPECT_EQ(x.maps.size(), 3u);
    EXPECT_EQ(x.need_full, 0u);
    EXPECT_EQ(x.log.size(), 1u);
    EXPECT_TRUE(b.checking());
  }
}

TEST(MapBuilderTest, DamagedMessages) {
  Mon mon;
  mon.steps(10);
  MapBuilder b;
  auto prev = decoded(mon.fulls[3]);
  for (bool full : {false, true})
    for (int how = 0; how < 4; ++how) {
      auto bad = mon.some(full ? mon.fulls : mon.incs, 5, 5);
      std::string v = bad[5].to_str();
      if (how == 0) v[v.size() / 2] ^= 1;
      if (how == 1) v.resize(v.size() / 2);
      if (how == 2) v.clear();
      if (how == 3) v = (full ? mon.fulls : mon.incs)[6].to_str();  // another epoch's
      bad[5].clear();
      bad[5].append(v);
      auto incs = mon.some(mon.incs, 4, 10);
      incs.erase(5);
      if (!full) incs[5] = bad[5];
      auto x = b.build(prev, full ? bad : MapBuilder::Maps{}, incs);
      EXPECT_EQ(x.maps.size(), 1u) << full << how;
      EXPECT_EQ(x.need_full, 5u);
    }
  Mon stranger;
  stranger.steps(10);
  EXPECT_EQ(b.build(prev, {}, stranger.some(stranger.incs, 4, 4)).need_full, 4u);
}

// ------------------------------------------------------------------ Helper

TEST(HelperTest, InOrderAndBackOnTheReactor) {
  Helper h;
  rt::Reactor r;
  std::vector<int> ran;
  int back = 0;
  rt::WaitGroup wg;
  rt::spawn_fn([&]() -> rt::Task<void> {
    const auto me = std::this_thread::get_id();
    for (int i = 0; i < 200; ++i) {
      wg.add();
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        std::thread::id where;
        co_await h.run([&, i] {
          where = std::this_thread::get_id();
          ran.push_back(i);
        });
        EXPECT_NE(where, me);
        EXPECT_EQ(std::this_thread::get_id(), me);
        ++back;
        wg.done();
      });
    }
    co_await wg.wait();
    r.stop();
  });
  r.keep_alive(true);
  r.run();
  EXPECT_EQ(back, 200);
  for (int i = 0; i < 200; ++i) EXPECT_EQ(ran.at(i), i);
  // What is queued when it ends still runs.
  std::atomic<int> n{0};
  {
    Helper h2({0, 1, -5, 100000});
    for (int i = 0; i < 50; ++i) h2.post([&] { ++n; });
  }
  EXPECT_EQ(n, 50);
}

// --------------------------------------------------------------------- Osd

// Without monitors to subscribe with. (An OSD that is up in the map wants to know of new PGs.)
struct NoMon : MonSession {
  using MonSession::MonSession;
  void subscribe_pg_creates(epoch_t) override {}
  void send(Message* m) override {
    if (m->get_type() != MSG_OSD_BOOT) return MonSession::send(m);
    boots.push_back(static_cast<MOSDBoot*>(m)->sb);
    m->put();
  }
  std::vector<OSDSuperblock> boots;
};

class OsdMapsTest : public MapsTest {
 protected:
  OsdConfig config() {
    OsdConfig cfg;
    cfg.whoami = 0;
    entity_addr_t a;
    a.parse("v2:127.0.0.1:1/1");
    cfg.public_addrs = entity_addrvec_t(a);
    cfg.store_path = file.path();
    cfg.store_opts = opts;
    return cfg;
  }
  std::unique_ptr<OsdShared> shared;
  std::unique_ptr<Osd> osd;
  rt::Task<int> start(std::string* err) {
    auto cfg = config();
    shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 1);
    shared->mon = std::make_unique<NoMon>(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {});
    osd = std::make_unique<Osd>(*shared, 0, r);
    shared->shards[0] = osd.get();
    const int m = co_await osd->mount(err);
    if (m == 0) osd->start();
    shared->not_loaded.loaded(0);  // (no PGs to load)
    co_return m;
  }
  rt::Task<void> stop() {
    co_await osd->stop();
    co_await r.sleep_for(20ms);
    // Its timers are still there: as in nvosd-osd, it goes once the reactor has stopped.
    gone.emplace_back(std::move(shared), std::move(osd));
  }
  std::vector<std::pair<std::unique_ptr<OsdShared>, std::unique_ptr<Osd>>> gone;
  std::vector<std::unique_ptr<Osd>> others;  // (more cores of those; they go first)
  rt::Task<bool> until(std::function<bool()> f) {
    const auto end = rt::Clock::now() + 10s;
    while (!f() && rt::Clock::now() < end) co_await r.sleep_for(1ms);
    co_return f();
  }
  void go(std::function<rt::Task<void>()> f) {
    r.keep_alive(true);
    run([&]() -> rt::Task<void> {
      co_await f();
      r.stop();
    });
  }
};

// The helper is behind: messages of 40 wait, the reactor goes on, and who waits for
// an epoch gets it, in order.
TEST_F(OsdMapsTest, HelperFallsBehind) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(170);
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    std::atomic<bool> hold{true};
    shared->helper.post([&] { while (hold) std::this_thread::sleep_for(1ms); });
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    for (epoch_t e = 41; e < 171; e += 40) OsdTest::message(*osd, mon.message(0, 0, e, e + 39));
    std::vector<epoch_t> got;
    for (epoch_t e : {171, 100, 41, 1})
      OsdTest::wait_for(*osd, e, [&, e] {
        EXPECT_GE(osd->epoch(), e);
        got.push_back(e);
      });
    const auto loops = r.loops();
    co_await r.sleep_for(50ms);
    EXPECT_GT(r.loops(), loops);
    EXPECT_EQ(osd->epoch(), 0u);
    EXPECT_TRUE(got.empty());
    hold = false;
    EXPECT_TRUE(co_await until([&] { return !OsdTest::busy(*osd) && osd->epoch() == 171; })) << osd->epoch();
    EXPECT_EQ(got, (std::vector<epoch_t>{1, 41, 100, 171}));
    co_await stop();
    auto s = co_await open();
    co_await check(*s, mon, 171, 1);
    co_await s->close();
  });
}

// A stop while the helper works, and with more messages waiting.
TEST_F(OsdMapsTest, StopWhileTheHelperWorks) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(120);
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 40 && !OsdTest::busy(*osd); }));
    std::atomic<bool> hold{true};
    shared->helper.post([&] { while (hold) std::this_thread::sleep_for(1ms); });
    OsdTest::message(*osd, mon.message(0, 0, 41, 80));
    OsdTest::message(*osd, mon.message(0, 0, 81, 120));
    EXPECT_TRUE(OsdTest::helping(*osd));
    std::thread let_go([&] {
      std::this_thread::sleep_for(100ms);
      hold = false;
    });
    co_await osd->stop();
    EXPECT_FALSE(OsdTest::helping(*osd));  // (else it would come back to an Osd that is gone)
    let_go.join();
    co_await stop();
    auto s = co_await open();
    co_await check(*s, mon, 40, 1);  // none of them stored, or shown
    co_await s->close();
  });
}

// A map that is not the monitors': one request, others are not used meanwhile, and on.
TEST_F(OsdMapsTest, AsksForTheFullMapOnce) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(60);
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    int at = 0;
    OsdTest::builder(*osd).spoil = [&](OSDMap& m) { if (++at == 10) m.set_flag(CEPH_OSDMAP_NOOUT); };
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    EXPECT_TRUE(co_await until([&] { return OsdTest::want_full(*osd) == 11; }));
    EXPECT_EQ(osd->epoch(), 10u);
    for (int i = 0; i < 3; ++i) OsdTest::message(*osd, mon.message(0, 0, 11, 50));
    EXPECT_TRUE(co_await until([&] { return !OsdTest::busy(*osd); }));
    EXPECT_EQ(osd->epoch(), 10u);
    EXPECT_EQ(OsdTest::full_asked(*osd), 1u);
    OsdTest::message(*osd, mon.message(11, 11, 0, 0));
    OsdTest::message(*osd, mon.message(0, 0, 12, 61));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 61; }));
    EXPECT_EQ(OsdTest::want_full(*osd), 0u);
    EXPECT_EQ(OsdTest::full_asked(*osd), 1u);
    co_await stop();
    auto s = co_await open();
    co_await check(*s, mon, 61, 1);
    co_await s->close();
  });
}

// The full map we ask for is trimmed by then: on from the oldest there is.
TEST_F(OsdMapsTest, TheFullMapIsTrimmed) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(60);
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    int at = 0;
    OsdTest::builder(*osd).spoil = [&](OSDMap& m) { if (++at == 10) m.set_flag(CEPH_OSDMAP_NOOUT); };
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    EXPECT_TRUE(co_await until([&] { return OsdTest::want_full(*osd) == 11; }));
    OsdTest::message(*osd, mon.message(0, 0, 0, 0, 30));  // the answer: no such map, 30 is the first
    EXPECT_TRUE(co_await until([&] { return OsdTest::want_full(*osd) == 30; }));
    OsdTest::message(*osd, mon.message(30, 30, 0, 0, 30));
    // And from there with what came while it waited.
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 40; }));
    co_await stop();
    auto s = co_await open();
    co_await check(*s, mon, 40, 30);
    co_await s->close();
  });
}

ceph::bufferlist damaged_bytes(const ceph::bufferlist& bl) {
  std::string v = bl.to_str();
  v[v.size() / 2] ^= 1;
  ceph::bufferlist out;
  out.append(v);
  return out;
}

// The monitors as an OSD's session sees them: MonSub is what MonClient keeps of our
// subscription, and osd_epoch and next are Monitor::handle_subscribe()'s and
// OSDMonitor::check_osdmap_sub()'s, send_incremental()'s. What they sent once they do not
// send again by themselves.
struct SimMon : MonSession {
  SimMon(Mon& m, const OsdConfig& cfg, rt::Reactor& r)
      : MonSession(g_ctx.get(), 0, cfg.public_addrs, r, [](ceph::ref_t<Message>) {}), mon(m), r(r) {}
  void subscribe_osdmap(epoch_t from) override {
    if (sub.want("osdmap", from, 0)) renew();
  }
  void resubscribe_osdmap(epoch_t have) override {
    ++forced;
    sub.unwant("osdmap");
    sub.want("osdmap", have, 0);
    renew();
  }
  void got_osdmap(epoch_t e) override { sub.got("osdmap", e); }
  void newest_osdmap(std::function<void(std::optional<uint64_t>)> fn) override {
    r.post([fn, e = mon.newest()] { fn(e); });
  }
  void send(Message* m) override {
    ceph::ref_t<Message> ref(m, false);
    if (m->get_type() == MSG_OSD_PGTEMP) ++pg_temps;
    if (m->get_type() == MSG_OSD_ALIVE) ++alives;
    if (m->get_type() != CEPH_MSG_MON_GET_OSDMAP) return;
    auto q = ceph::ref_cast<MMonGetOSDMap>(ref);
    fulls_asked.push_back(q->get_full_first());
    // As preprocess_get_osdmap().
    auto x = mon.message(std::max(first, q->get_full_first()), q->get_full_last(), 0, 0, first);
    if (garble) garble(x->maps);
    deliver(x, full_takes);
  }
  void renew() {
    const epoch_t start = sub.get_start("osdmap");
    sub.renewed();
    ++subscribed;
    next = start;
    if (osd_epoch > start) osd_epoch = 0;
    check();
  }
  // A new session: what was on its way is lost.
  void reset() {
    ++session;
    osd_epoch = 0;
    next = 0;
    if (sub.reload()) renew();
  }
  void check() {
    if (!subscribed || next > mon.newest()) return;
    if (next == 0) deliver(mon.message(mon.newest(), mon.newest(), 0, 0, first));
    else send_incremental(next);
    next = mon.newest() + 1;
  }
  void send_incremental(epoch_t from) {
    if (from <= osd_epoch) from = osd_epoch + 1;
    if (from < first) {
      deliver(mon.message(first, first, 0, 0, first));
      osd_epoch = first;
      from = first + 1;
    }
    while (from <= mon.newest()) {
      const epoch_t last = std::min(from + message_max - 1, mon.newest());
      deliver(mon.message(0, 0, from, last, first));
      osd_epoch = last;
      from = last + 1;
    }
  }
  void step(int k = 1) {
    mon.steps(k);
    check();
  }
  void deliver(ceph::ref_t<MOSDMap> m, rt::Clock::duration takes = 1ms) {
    if (lose && lose--) return;
    if (!says_oldest) m->cluster_osdmap_trim_lower_bound = 0;
    rt::spawn_fn([this, m, takes, s = session]() -> rt::Task<void> {
      co_await r.sleep_for(takes);
      if (s == session && osd) OsdTest::message(*osd, m);
    });
  }
  Mon& mon;
  rt::Reactor& r;
  Osd* osd = nullptr;
  MonSub sub;
  epoch_t osd_epoch = 0, next = 0, first = 1, message_max = 40;
  int pg_temps = 0, alives = 0;
  int lose = 0;  // so many of the next messages
  bool says_oldest = true;
  int subscribed = 0, forced = 0, session = 0;
  rt::Clock::duration full_takes = 1ms;
  std::vector<epoch_t> fulls_asked;
  std::function<void(std::map<epoch_t, ceph::bufferlist>&)> garble;
};

class MonitoredTest : public OsdMapsTest {
 protected:
  SimMon* sim = nullptr;
  bool runs = false;  // the test calls Osd::run()
  rt::Task<int> start_with(Mon& mon, std::string* err) {
    auto cfg = config();
    shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 1);
    auto s = std::make_unique<SimMon>(mon, cfg, r);
    sim = s.get();
    shared->mon = std::move(s);
    osd = std::make_unique<Osd>(*shared, 0, r);
    shared->shards[0] = osd.get();
    OsdTest::retry(*osd, 100ms);
    const int m = co_await osd->mount(err);
    if (m == 0) osd->start();
    if (!runs) shared->not_loaded.loaded(0);  // (no PGs to load)
    sim->osd = osd.get();
    co_return m;
  }
  // A client that may do everything, and that can be told to wait.
  std::shared_ptr<net::Msgr2Conn> client() {
    int fd[2];
    EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
    ends.emplace_back(new int(fd[1]), [](int* f) { ::close(*f); delete f; });  // (it stays connected)
    entity_addr_t a;
    a.parse("v2:10.1.2.3:1234/5");
    auto c = std::make_shared<net::Msgr2Conn>(OsdTest::server(*osd), fd[0], a);
    net::Msgr2ConnTest::client(*c);
    c->fence = std::make_shared<ClientFence>(entity_addrvec_t(a), [] {});
    AuthCapsInfo any;
    ceph::encode(std::string("allow *"), any.caps);
    c->osd_caps = parse_caps(any);
    return c;
  }
  std::vector<std::shared_ptr<int>> ends;
  // As Osd::run().
  void subscribe() { sim->subscribe_osdmap(osd->epoch() ? osd->epoch() + 1 : 0); }
  rt::Task<void> end() {
    sim->osd = nullptr;
    co_await stop();
  }
  rt::Task<bool> reaches(epoch_t e, rt::Clock::duration in = 3s) {
    const auto until = rt::Clock::now() + in;
    while (osd->epoch() < e && rt::Clock::now() < until) co_await r.sleep_for(1ms);
    co_return osd->epoch() >= e;
  }
};

// Our map is wrong at an epoch: what came with it, or after it, while the full map was on
// its way, is not lost. (k more maps meanwhile; the change was in a message of n.)
TEST_F(MonitoredTest, NothingIsLostWhileAFullMapIsAwaited) {
  go([&]() -> rt::Task<void> {
    for (int n : {1, 2, 40, 100})
      for (int k : {0, 1, 2, 50})
        for (uint64_t held : {uint64_t(0), uint64_t(1)}) {  // (as it is; nothing kept)
          EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
          Mon mon;
          mon.steps(9);
          std::string err;
          EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
          OsdTest::retry(*osd, 20s, held);  // (no timer does it)
          subscribe();
          EXPECT_TRUE(co_await reaches(10));
          int at = 0;
          OsdTest::builder(*osd).spoil = [&](OSDMap& m) { if (++at == 1) m.set_flag(CEPH_OSDMAP_NOOUT); };
          sim->full_takes = 10ms;
          sim->step(n);
          EXPECT_TRUE(co_await until([&] { return !sim->fulls_asked.empty(); }));
          for (int i = 0; i < k; ++i) sim->step();
          bool ran = false;
          OsdTest::wait_for(*osd, mon.newest(), [&] { ran = true; });
          EXPECT_TRUE(co_await reaches(mon.newest())) << n << " " << k << " " << held << ": at " << osd->epoch() << " of " << mon.newest();
          EXPECT_TRUE(ran || osd->epoch() < mon.newest());
          EXPECT_EQ(sim->fulls_asked, std::vector<epoch_t>{11});
          // What was held is not sent twice.
          if (!held) EXPECT_EQ(sim->forced, 0) << n << " " << k;
          else if (n + k > 1) EXPECT_EQ(sim->forced, 1) << n << " " << k;
          sim->step();
          EXPECT_TRUE(co_await reaches(mon.newest())) << n << " " << k;
          co_await end();
          if (HasFailure()) co_return;
        }
  });
}

// Maps, wrong ones, lost sessions, trimmed monitors, in any order: it always gets to the newest.
TEST_F(MonitoredTest, AlwaysGetsToTheNewest) {
  size = 256 << 20;
  go([&]() -> rt::Task<void> {
    for (unsigned seed = 1; seed <= 12; ++seed) {
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
      Mon mon(20, seed);
      std::mt19937 rng(seed);
      std::string err;
      EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
      OsdTest::retry(*osd, 50ms, seed % 2 ? 20000 : 0);
      sim->message_max = seed % 3 ? 40 : 3;
      OsdTest::builder(*osd).spoil = [&](OSDMap& m) { if (rng() % 30 == 0) m.set_flag(CEPH_OSDMAP_NOOUT); };
      subscribe();
      for (int i = 0; i < 60; ++i) {
        sim->step(rng() % 4 ? rng() % 4 : rng() % 60);
        sim->full_takes = std::chrono::milliseconds(rng() % 10);
        if (rng() % 8 == 0) sim->reset();
        if (rng() % 15 == 0 && mon.newest() > 40) sim->first = std::max<epoch_t>(sim->first, mon.newest() - rng() % 40);
        co_await r.sleep_for(std::chrono::milliseconds(rng() % 8));
      }
      sim->step();
      EXPECT_TRUE(co_await reaches(mon.newest(), 5s)) << "seed " << seed << ": at " << osd->epoch() << " of " << mon.newest();
      EXPECT_LE(sim->forced, 200);
      co_await end();
      auto s = co_await open();
      MapStore ms(*s);
      MapStore::Loaded l;
      EXPECT_EQ(co_await ms.load(&l), 0);
      EXPECT_FALSE(l.damaged) << l.why;
      for (auto& [e, m] : l.maps) EXPECT_EQ(Mon::again(*m), mon.truth(e)) << e;
      co_await s->close();
      if (HasFailure()) co_return;
    }
  });
}

// A stored map is damaged, an incremental or the full map all others need: the first
// start gets them.
TEST_F(MonitoredTest, DamagedMapsAreFetchedAtTheFirstStart) {
  go([&]() -> rt::Task<void> {
    Mon mon(100);
    mon.steps(99);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    sim->subscribe_osdmap(1);
    EXPECT_TRUE(co_await reaches(100));
    std::vector<std::string> keys{"i" + key(70), "i" + key(100), "f" + key(1), "f" + key(1)};
    for (size_t i = 0; i < keys.size(); ++i) {
      store::Txn t;
      ceph::bufferlist b;
      b.append("nonsense");
      t.omap_setkeys(own("nvosd_osdmap_dir"), {{keys[i], b}});
      EXPECT_EQ(co_await OsdTest::store(*osd).commit(std::move(t)), 0);
      co_await end();
      EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
      if (i == 3) sim->first = 30;  // and trimmed
      OsdTest::refetch_timeout(*osd, 2s);
      EXPECT_EQ(co_await osd->refetch_maps(&err), 0) << keys[i] << ": " << err;
      EXPECT_EQ(osd->epoch(), mon.newest());
      sim->step(3);
      osd->run(nullptr);
      EXPECT_TRUE(co_await reaches(mon.newest())) << keys[i];
      if (HasFailure()) co_return;
    }
    co_await end();
  });
}

// The newest full map comes while we are far behind, as a late answer. All maps that the monitors still have are stored
// and seen all the same; what they no longer have is left out, and is not asked for for ever. oldest: their first map. We
// are at 20, so 21 is the next. said: the messages have it (older monitors do not).
TEST_F(MonitoredTest, AnEarlyFullMapLeavesNothingOut) {
  go([&]() -> rt::Task<void> {
    for (bool said : {true, false})
      for (epoch_t oldest : {1, 20, 21, 22, 40, 60}) {
        SCOPED_TRACE(std::to_string(oldest) + (said ? "" : ", not said"));
        EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
        Mon mon;
        std::string err;
        EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
        sim->says_oldest = said;
        subscribe();
        EXPECT_TRUE(co_await reaches(1));
        sim->step(19);
        EXPECT_TRUE(co_await reaches(20));
        mon.steps(40);
        sim->first = oldest;
        const int before = sim->forced;
        for (int i = 0; i < 2; ++i) OsdTest::message(*osd, mon.message(60, 60, 0, 0, said ? oldest : 0));
        EXPECT_TRUE(co_await reaches(60)) << osd->epoch();
        const auto incs = OsdTest::maps(*osd).incrementals(), fulls = OsdTest::maps(*osd).fulls();
        for (epoch_t e = 21; e <= 60; ++e)
          EXPECT_EQ(std::binary_search(incs.begin(), incs.end(), e) || std::binary_search(fulls.begin(), fulls.end(), e), e >= oldest) << e;
        co_await r.sleep_for(500ms);  // (five times what it waits before it asks again)
        EXPECT_LE(sim->forced - before, 2);
        sim->step(3);  // and on, as always
        EXPECT_TRUE(co_await reaches(63));
        co_await end();
        if (HasFailure()) co_return;
      }
  });
}

// A full map that this build cannot read, each time: asked for now and then, not with every
// answer. Once it is good, on.
TEST_F(MonitoredTest, AnUnreadableFullMapIsNoStorm) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(9);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    int at = 0;
    OsdTest::builder(*osd).spoil = [&](OSDMap& m) { if (++at == 1) m.set_flag(CEPH_OSDMAP_NOOUT); };
    sim->garble = [](auto& maps) {
      for (auto& [e, bl] : maps) bl = damaged_bytes(bl);
    };
    OsdTest::retry(*osd, 200ms);
    sim->step(5);
    co_await r.sleep_for(1s);
    EXPECT_GE(sim->fulls_asked.size(), 2u);
    EXPECT_LE(sim->fulls_asked.size(), 7u);
    EXPECT_EQ(osd->epoch(), 10u);
    sim->garble = {};
    EXPECT_TRUE(co_await reaches(mon.newest()));
    co_await end();
  });
}

// Monitors of a newer release: the full map that is stored now and then is theirs, byte for
// byte, not what this build makes of it; one request for each, also if one is lost.
TEST_F(MonitoredTest, StoresTheMonitorsFullMapWhileTheCheckIsOff) {
  go([&]() -> rt::Task<void> {
    Mon mon(200);
    mon.steps(9);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    auto foreign = [&](int k) {
      while (k--) {
        OSDMap::Incremental i(mon.newest() + 1);
        i.fsid = mon.now->get_fsid();
        i.new_up_thru[1] = i.epoch;
        mon.add(i, kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_REEF), kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_TENTACLE));
      }
      sim->check();
    };
    foreign(1);
    EXPECT_TRUE(co_await reaches(11));
    EXPECT_FALSE(OsdTest::builder(*osd).checking());
    EXPECT_EQ(sim->fulls_asked.size(), 1u);
    int lost = 0;
    sim->garble = [&](auto& maps) {
      if (++lost == 1) maps.clear();
      if (lost != 2) return;
      for (auto& [e, bl] : maps) bl = damaged_bytes(bl);
    };
    for (int i = 0; i < 80; ++i) {
      foreign(1);
      EXPECT_TRUE(co_await reaches(mon.newest()));
    }
    co_await r.sleep_for(30ms);
    EXPECT_EQ(sim->fulls_asked.size(), 4u);  // the one for the CRC, the lost, the damaged and the good one
    const auto fulls = OsdTest::maps(*osd).fulls();
    EXPECT_EQ(fulls.size(), 3u);
    const epoch_t f = fulls.back();
    EXPECT_EQ(f, sim->fulls_asked.back());
    ceph::bufferlist stored;
    EXPECT_GE(co_await OsdTest::store(*osd).read(own("nvosd_osdmap.f" + key(f)), 0, UINT64_MAX, &stored), 0);
    EXPECT_TRUE(str(stored) == str(mon.fulls[f]));
    EXPECT_NE(Mon::again(*decoded(mon.fulls[f])), str(mon.fulls[f]));  // (else this tests nothing)
    // Theirs never comes: ours, before the chain is long.
    sim->garble = [](auto& maps) { maps.clear(); };
    foreign(300);
    EXPECT_TRUE(co_await reaches(mon.newest()));
    foreign(1);
    EXPECT_TRUE(co_await reaches(mon.newest()));
    co_await r.sleep_for(30ms);
    EXPECT_LT(OsdTest::maps(*osd).chain(), MapStore::kOverdue);
    EXPECT_GT(OsdTest::maps(*osd).fulls().back(), f);
    co_await end();
  });
}

// While a PG log takes or needs core 0's room no full map is stored, nor asked for, and the
// incrementals go on. The first map after that brings it: ours, or the question for the monitors' own.
class FullMapBesideALog : public MonitoredTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(Theirs, FullMapBesideALog, ::testing::Bool());
TEST_P(FullMapBesideALog, IsPutOff) {
  const bool theirs = GetParam();
  go([&]() -> rt::Task<void> {
    Mon mon(200);
    mon.steps(9);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    // A map whose CRC we cannot make turns the check off: then theirs are asked for.
    auto more = [&](int k) -> rt::Task<void> {
      for (; k > 0; --k) {
        if (theirs) {
          OSDMap::Incremental i(mon.newest() + 1);
          i.fsid = mon.now->get_fsid();
          i.new_up_thru[1] = i.epoch;
          mon.add(i, kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_REEF), kFeatures & ~uint64_t(CEPH_FEATURE_SERVER_TENTACLE));
          sim->check();
        } else {
          sim->step();
        }
        EXPECT_TRUE(co_await reaches(mon.newest()));
      }
      co_await r.sleep_for(30ms);
    };
    co_await more(1);
    EXPECT_EQ(OsdTest::builder(*osd).checking(), !theirs);
    auto& maps = OsdTest::maps(*osd);
    const auto asked = sim->fulls_asked.size();
    const auto fulls = maps.fulls();
    {
      store::Store::StagedLeft log(OsdTest::store(*osd));
      log.set(1 << 20);
      co_await more(MapStore::kDue + 2 * MapStore::kAgain);
      EXPECT_TRUE(maps.full_due());
      EXPECT_EQ(maps.fulls(), fulls);
      EXPECT_EQ(sim->fulls_asked.size(), asked);
    }
    if (theirs) {
      // The log comes when theirs is on its way, or while the helper looks at it: then it is
      // asked for again, but not with each map: kAgain epochs after the last time.
      for (bool helping : {false, true}) {
        store::Store::StagedLeft log(OsdTest::store(*osd));
        std::promise<void> go_on;
        if (helping) sim->garble = [&](auto&) { shared->helper.post([&] { go_on.get_future().wait(); }); };
        else sim->garble = [&](auto&) { log.set(1 << 20); };
        const auto before = sim->fulls_asked.size();
        if (helping) co_await more(sim->fulls_asked.back() + MapStore::kAgain - 1 - mon.newest());
        EXPECT_EQ(sim->fulls_asked.size(), before);
        co_await more(1);
        EXPECT_EQ(sim->fulls_asked.size(), before + 1);
        if (helping) {
          EXPECT_TRUE(OsdTest::helping(*osd));
          log.set(1 << 20);
          go_on.set_value();
          EXPECT_TRUE(co_await until([&] { return !OsdTest::busy(*osd); }));
        }
        EXPECT_EQ(maps.fulls(), fulls);
        EXPECT_TRUE(maps.full_due());
        sim->garble = {};
      }
      co_await more(sim->fulls_asked.back() + MapStore::kAgain - 1 - mon.newest());
      EXPECT_EQ(maps.fulls(), fulls);
    }
    co_await more(1);
    EXPECT_GT(maps.fulls().size(), fulls.size());
    EXPECT_FALSE(maps.full_due());
    co_await end();
    auto s = co_await open();
    co_await check(*s, mon, mon.newest(), 11);
    co_await s->close();
  });
}

// 1,000 OSDs, 32,000 PGs: what a map costs core 0 is a small part of the work it takes.
// In CPU time of its thread, so other programs do not count.
TEST_F(MonitoredTest, CoreZeroDoesNotStall) {
  size = 2ull << 30;
  opts.log_size = 256 << 20;
  go([&]() -> rt::Task<void> {
    Mon mon(1000, 1, 5);
    mon.step(0, [&](OSDMap::Incremental& i) {
      const auto& [pool, info] = *mon.now->get_pools().begin();
      for (unsigned p = 0; p < info.get_pg_num(); p += 5)
        i.new_pg_upmap_items[pg_t(p, pool)] = mempool::osdmap::vector<std::pair<int, int>>{{int(p % 1000), int(p % 999)}};
      for (int o = 0; o < 1000; ++o) {
        entity_addr_t a;
        a.parse(("v2:10.1." + std::to_string(o / 250) + "." + std::to_string(o % 250 + 1) + ":6800/1").c_str());
        i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(a);
      }
      i.new_state.clear();
    });
    auto cpu = [] {
      timespec t;
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
      return t.tv_sec * 1e3 + t.tv_nsec / 1e6;
    };
    // What core 0 did itself for each map, before there was a helper.
    std::vector<double> work;
    for (int i = 0; i < 9; ++i) {
      const double t = cpu();
      OSDMap m;
      m.deepish_copy_from(*mon.now);
      ceph::bufferlist bl;
      m.encode(bl, kFeatures);
      work.push_back(cpu() - t);
    }
    std::sort(work.begin(), work.end());
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    OsdTest::message(*osd, mon.message(2, 2, 0, 0));
    EXPECT_TRUE(co_await reaches(2));
    std::vector<ceph::ref_t<MOSDMap>> messages;
    for (int i = 0; i < 120; ++i) {
      mon.step();
      messages.push_back(mon.message(0, 0, mon.newest(), mon.newest()));
    }
    std::vector<double> pauses;
    double worst = 0, last = cpu();
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      while (!done) {
        co_await r.yield_idle(0ms);
        const double now = cpu();
        worst = std::max(worst, now - last);
        last = now;
      }
    });
    for (auto& m : messages) {
      worst = 0;
      const epoch_t e = m->get_last();
      OsdTest::message(*osd, m);
      EXPECT_TRUE(co_await reaches(e));
      co_await r.sleep_for(2ms);
      pauses.push_back(worst);
    }
    done = true;
    co_await r.sleep_for(2ms);
    std::sort(pauses.begin(), pauses.end());
    std::cout << "full map " << mon.fulls[mon.newest()].length() / 1024 << " KiB; copy and encode " << work[4]
              << " ms; core 0's pause, median " << pauses[60] << " ms, longest " << pauses.back() << " ms\n";
    EXPECT_LT(pauses[60], work[4] / 4);
    EXPECT_LT(pauses.back(), work[4]);
    EXPECT_GE(OsdTest::maps(*osd).fulls().size(), 3u);
    co_await end();
    auto s = co_await open();
    co_await check(*s, mon, mon.newest(), 2);
    co_await s->close();
  });
}

// Maps are sent and never arrive, once or several times, and nothing follows them: an op that
// waits for the epoch is enough, and it asks no more once it has them.
TEST_F(MonitoredTest, LostOnTheWay) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(9);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    OsdTest::retry(*osd, 20ms);
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    for (int times : {1, 3}) {
      sim->lose = times;
      sim->step(5);
      bool ran = false;
      OsdTest::wait_for(*osd, mon.newest(), [&] { ran = true; });
      EXPECT_TRUE(co_await reaches(mon.newest())) << times;
      co_await r.sleep_for(5ms);
      EXPECT_TRUE(ran);
      EXPECT_EQ(sim->lose, 0);
    }
    const int n = sim->forced;
    EXPECT_GE(n, 2);
    co_await r.sleep_for(300ms);
    EXPECT_EQ(sim->forced, n);
    co_await end();
  });
}

// #13 and lost maps: the budget is tight, and a client's op needs a map that never arrived.
// Nobody but this op knows of the map. The client is told to keep the op (at once, or when
// somebody waits for the budget and the op is held already), and is let go once
// the map is here; also if it comes with those held for a full map.
TEST_F(MonitoredTest, AClientToldToWaitForALostMapIsLetGo) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(9);
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    OsdTest::retry(*osd, 20ms);
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    auto c = client();
    auto& budget = shared->client_budget;
    spg_t pg(pg_t(0, mon.now->get_pools().begin()->first));
    auto op = [&](int tid) {
      return ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, pg.pgid.ps(), pg.pool(), ""), pg,
                                        mon.newest(), 0, 0);
    };
    enum { kAtOnce, kHandedBack, kFullMap };
    int tid = 0;
    for (int how : {kAtOnce, kHandedBack, kFullMap}) {
      budget.set_caps(3, 1 << 20);
      int at = 0;
      if (how == kFullMap) {
        OsdTest::builder(*osd).spoil = [&at](OSDMap& m) { if (++at == 1) m.set_flag(CEPH_OSDMAP_NOOUT); };
        sim->full_takes = 10ms;
        sim->step();
        EXPECT_TRUE(co_await until([&] { return OsdTest::want_full(*osd) != 0; }));
      }
      sim->lose = 1;
      sim->step(2);
      const epoch_t before = osd->epoch();
      // One of another OSD: once we have the map, its client asks there. (Ours do not exist here.)
      const auto& [pool, info] = *mon.now->get_pools().begin();
      for (unsigned p = 0; p < info.get_pg_num(); ++p)
        if (mon.now->get_pg_acting_primary(pg_t(p, pool)) != 0) { pg = spg_t(pg_t(p, pool)); break; }
      EXPECT_NE(mon.now->get_pg_acting_primary(pg.pgid), 0);
      std::vector<net::ClientBudget::Share> used;
      if (how == kHandedBack) {
        OsdTest::op(*osd, c, op(++tid));
        EXPECT_EQ(OsdTest::waiting_for_map(*osd), 1u);
      }
      for (int i = 0; i < 2; ++i) used.push_back(budget.try_take(1));
      EXPECT_TRUE(budget.tight());
      OsdTest::op(*osd, c, op(++tid));
      EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u) << how;
      EXPECT_EQ(OsdTest::waiting_for_map(*osd), 0u) << how;
      EXPECT_EQ(osd->epoch(), before);
      OsdTest::acked(*osd, c);
      EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u) << how;
      EXPECT_TRUE(co_await reaches(mon.newest())) << how;
      EXPECT_TRUE(co_await until([&] { return OsdTest::clients_waiting(*osd) == 0; })) << how;
      if (HasFailure()) break;
    }
    c->close();
    co_await r.sleep_for(5ms);
    co_await end();
  });
}

// It was told to wait for a PG that does not serve, and an op it sent before it heard of that
// needs a map that never arrived: the op is dropped, but we ask for the map (the PG may need it to
// serve).
TEST_F(MonitoredTest, ADroppedOpShowsALostMap) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(8);
    mon.step(0, [](OSDMap::Incremental& i) {
      entity_addr_t a;
      a.parse("v2:10.9.0.1:6800/1");
      i.new_state.clear();
      i.new_weight[0] = CEPH_OSD_IN;
      i.new_up_client[0] = i.new_up_cluster[0] = i.new_hb_back_up[0] = i.new_hb_front_up[0] = entity_addrvec_t(a);
    });
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    OsdTest::retry(*osd, 20ms);
    subscribe();
    EXPECT_TRUE(co_await reaches(10));
    // Ours, and not here.
    const auto& [pool, info] = *mon.now->get_pools().begin();
    spg_t pg;
    for (unsigned p = 0; p < info.get_pg_num(); ++p)
      if (mon.now->get_pg_acting_primary(pg_t(p, pool)) == 0) pg = spg_t(pg_t(p, pool));
    EXPECT_EQ(mon.now->get_pg_acting_primary(pg.pgid), 0);
    auto op = [&](int tid) {
      return ceph::make_message<MOSDOp>(0, tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, pg.pgid.ps(), pool, ""), pg,
                                        mon.newest(), 0, 0);
    };
    auto c = client();
    shared->client_budget.set_caps(3, 1 << 20);
    std::vector<net::ClientBudget::Share> used;
    for (int i = 0; i < 2; ++i) used.push_back(shared->client_budget.try_take(1));
    OsdTest::op(*osd, c, op(1));
    EXPECT_EQ(OsdTest::clients_waiting(*osd), 1u);
    co_await r.sleep_for(50ms);
    const int forced = sim->forced;
    OsdTest::op(*osd, c, op(2));  // of our epoch: nothing to ask for
    co_await r.sleep_for(50ms);
    EXPECT_EQ(sim->forced, forced);
    sim->lose = 1;
    sim->step();
    EXPECT_FALSE(co_await reaches(mon.newest(), 50ms));
    OsdTest::op(*osd, c, op(3));
    EXPECT_EQ(OsdTest::waiting_for_map(*osd), 0u);
    EXPECT_TRUE(co_await reaches(mon.newest(), 1s));
    c->close();
    co_await r.sleep_for(5ms);
    co_await end();
  });
}

// A client's op has an older map: the client gets those it lacks, once.
class SharedMapsTest : public MonitoredTest {
 protected:
  struct Client {
    std::shared_ptr<net::Msgr2Conn> conn;
    int fd;
    ClientEnd end;
  };
  Client connect() {
    auto c = client();
    return {c, *ends.back(), {}};
  }
  // (MOSDMap encodes full maps once more, with the features that the map asks for.)
  std::string as_sent(epoch_t e) {
    OSDMap m, n;
    ceph::bufferlist b = mon.fulls.at(e), c;
    m.decode(b);
    m.encode(c, m.get_encoding_features() | CEPH_FEATURE_RESERVED);
    n.decode(c);
    return Mon::again(n);
  }
  // An op with the map of epoch e. Returns what maps come: "i6 i7", or "f9 i10".
  rt::Task<std::string> sends(Client& c, epoch_t e, rt::Clock::duration for_ = 50ms) {
    spg_t pg(pg_t(0, mon.now->get_pools().begin()->first));
    OsdTest::op(*osd, c.conn, ceph::make_message<MOSDOp>(0, ++tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, pg.pool(), ""),
                                                        pg, e, 0, 0));
    co_return co_await gets(c, for_);
  }
  rt::Task<std::string> gets(Client& c, rt::Clock::duration for_ = 50ms) {
    std::string s;
    std::vector<ceph::ref_t<Message>> all;
    for (const auto until = rt::Clock::now() + for_; rt::Clock::now() < until; co_await r.sleep_for(1ms))
      for (auto& m : c.end.read(g_ctx.get(), c.fd)) all.push_back(std::move(m));
    for (auto& m : all) {
      if (m->get_type() != CEPH_MSG_OSD_MAP) continue;
      auto maps = ceph::ref_cast<MOSDMap>(m);
      EXPECT_EQ(maps->fsid, mon.now->get_fsid());
      EXPECT_EQ(maps->newest_map, osd->epoch());
      for (epoch_t e = maps->get_first(); e <= maps->get_last(); ++e) {
        if (auto i = maps->maps.find(e); i != maps->maps.end()) {
          s += (s.empty() ? "f" : " f") + std::to_string(e);
          OSDMap m;
          m.decode(i->second);
          EXPECT_TRUE(Mon::again(m) == as_sent(e)) << e;
        }
        if (auto i = maps->incremental_maps.find(e); i != maps->incremental_maps.end()) {
          s += (s.empty() ? "i" : " i") + std::to_string(e);
          EXPECT_TRUE(str(i->second) == str(mon.incs.at(e))) << e;
        }
      }
    }
    co_return s;
  }
  // The OSD has all maps up to the 12th; f, and then the OSD ends.
  void with(std::function<rt::Task<void>()> f, epoch_t n = 12) {
    go([&]() -> rt::Task<void> {
      if (mon.newest() < n) mon.steps(1);
      std::string err;
      EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
      subscribe();
      EXPECT_TRUE(co_await reaches(mon.newest()));
      while (mon.newest() < n) {
        const epoch_t e = std::min<epoch_t>(n, mon.newest() + 40);
        sim->step(e - mon.newest());
        EXPECT_TRUE(co_await reaches(e));
      }
      co_await f();
      co_await r.sleep_for(5ms);
      co_await end();
    });
  }
  void set(const char* o, const char* v) {
    std::string was;
    g_ctx->_conf.get_val(o, &was);
    were.emplace(o, was);
    g_ctx->_conf.set_val_or_die(o, v);
  }
  ~SharedMapsTest() override {
    for (auto& [o, v] : were) g_ctx->_conf.set_val_or_die(o, v);
  }
  std::map<std::string, std::string> were;
  Mon mon;
  int tid = 0;
};
// Its data is not there (net::too_long()): answered at once, whatever else would keep an op waiting or drop it.
TEST_F(SharedMapsTest, TooLongOpIsRefused) {
  with([&]() -> rt::Task<void> {
    auto c = connect();
    const auto pool = mon.now->get_pools().begin()->first;
    auto ask = [&](bool too_long, bool write, epoch_t e) -> rt::Task<std::vector<int>> {
      spg_t pg(pg_t(0, pool));
      auto m = ceph::make_message<MOSDOp>(0, ++tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, pool, ""), pg, e, 0, 0);
      ceph::bufferlist bl;
      bl.append("data");
      if (write) m->write(0, bl.length(), bl);
      else m->read(0, 4);
      net::hold_share(*m, shared->client_budget.try_take(1), nullptr, too_long);
      OsdTest::op(*osd, c.conn, std::move(m));
      std::vector<int> answers;
      for (const auto until = rt::Clock::now() + 50ms; rt::Clock::now() < until; co_await r.sleep_for(1ms))
        for (auto& a : c.end.read(g_ctx.get(), c.fd))
          if (a->get_type() == CEPH_MSG_OSD_OPREPLY) {
            EXPECT_EQ(a->get_tid(), ceph_tid_t(tid));
            answers.push_back(static_cast<MOSDOpReply&>(*a).get_result());
          }
      co_return answers;
    };
    const std::vector<int> refused{-EMSGSIZE}, none;
    for (epoch_t e : {epoch_t(1), osd->epoch(), osd->epoch() + 1})
      for (bool write : {true, false}) EXPECT_EQ(co_await ask(true, write, e), refused) << e << write;
    EXPECT_EQ(OsdTest::waiting_for_map(*osd), 0u);
    EXPECT_EQ(co_await ask(false, true, osd->epoch() + 1), none);  // any other waits for the map
    EXPECT_EQ(OsdTest::waiting_for_map(*osd), 1u);
    EXPECT_EQ(co_await ask(true, true, osd->epoch()), refused);    // and does not hold it up
    // Who may do nothing hears that.
    c.conn->osd_caps = parse_caps(AuthCapsInfo());
    EXPECT_EQ(co_await ask(true, true, osd->epoch()), std::vector<int>{-EPERM});
  });
}

// ---- `ceph tell osd.N dump_historic_ops` and the like (osd/op_history.h)
class DumpOpsTest : public SharedMapsTest {
 protected:
  rt::Task<std::pair<int, std::string>> tell(Client& c, std::string what) {
    auto m = ceph::make_message<MCommand>();
    m->cmd = {"{\"prefix\":\"" + what + "\",\"format\":\"json\"}"};
    m->set_tid(++tid);
    OsdTest::command(*osd, c.conn, std::move(m));
    for (const auto until = rt::Clock::now() + 5s; rt::Clock::now() < until; co_await r.sleep_for(1ms))
      for (auto& a : c.end.read(g_ctx.get(), c.fd))
        if (a->get_type() == MSG_COMMAND_REPLY && a->get_tid() == ceph_tid_t(tid)) {
          auto& reply = static_cast<MCommandReply&>(*a);
          co_return std::pair(int(reply.r), reply.r < 0 ? reply.rs : reply.get_data().to_str());
        }
    co_return std::pair(1, std::string("no answer"));
  }
  static size_t count(const std::string& s, const std::string& what) {
    size_t n = 0;
    for (size_t at = 0; (at = s.find(what, at)) != std::string::npos; at += what.size()) ++n;
    return n;
  }
  Client administrator() {
    auto c = connect();
    net::Msgr2ConnTest::rights(*c.conn, "allow *");
    return c;
  }
  // One that we are the primary of, or not.
  spg_t pg_of(bool ours) {
    const auto& [pool, info] = *mon.now->get_pools().begin();
    for (unsigned p = 0; p < info.get_pg_num(); ++p)
      if ((mon.now->get_pg_acting_primary(pg_t(p, pool)) == 0) == ours) return spg_t(pg_t(p, pool));
    ADD_FAILURE() << "there is none, ours: " << ours;
    return spg_t(pg_t(0, pool));
  }
  // The next map, in which nothing changes.
  rt::Task<void> next_map() {
    sim->mon.step(0, [](OSDMap::Incremental& i) {
      i.new_state.clear(), i.new_weight.clear(), i.new_up_thru.clear();
      i.new_up_client.clear(), i.new_up_cluster.clear(), i.new_hb_back_up.clear(), i.new_hb_front_up.clear();
    });
    sim->check();
    EXPECT_TRUE(co_await reaches(mon.newest()));
  }
  static size_t ops(const std::string& s) { return count(s, "\"description\""); }
  void op(Osd& core, Client& c, spg_t pg, epoch_t e, int id, bool write = true) {
    auto m = ceph::make_message<MOSDOp>(0, id, hobject_t(object_t("o"), "", CEPH_NOSNAP, pg.pgid.ps(), pg.pool(), ""), pg, e,
                                        write ? CEPH_OSD_FLAG_WRITE : CEPH_OSD_FLAG_READ, 0);
    OsdTest::op(core, c.conn, std::move(m));
  }
};

TEST_F(DumpOpsTest, OpsThatWaitAndThenEnd) {
  with([&]() -> rt::Task<void> {
    auto c = connect(), d = connect(), admin = administrator();
    const spg_t pg = pg_of(false), mine = pg_of(true);
    auto [none, empty] = co_await tell(admin, "dump_ops_in_flight");
    EXPECT_EQ(none, 0) << empty;
    EXPECT_EQ(ops(empty), 0u);
    EXPECT_NE(empty.find("\"num_ops\":0"), std::string::npos) << empty;
    // The same request twice, over two connections, and a read: all wait for the next map.
    op(*osd, c, pg, 13, 501);
    co_await r.sleep_for(20ms);
    op(*osd, d, pg, 13, 501);
    op(*osd, d, pg, 13, 502, false);
    op(*osd, d, mine, 13, 503);
    EXPECT_EQ(OsdTest::waiting_for_map(*osd), 4u);
    const auto waiting = (co_await tell(admin, "dump_ops_in_flight")).second;
    EXPECT_EQ(ops(waiting), 4u) << waiting;
    EXPECT_EQ(count(waiting, "\"flag_point\":\"waiting for a newer map\""), 4u) << waiting;
    EXPECT_EQ(count(waiting, ":501 "), 2u) << waiting;
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_ops")).second), 0u);
    co_await next_map();
    EXPECT_TRUE(co_await until([&] { return OsdTest::waiting_for_map(*osd) == 0; }));
    // Those for another OSD's PG end there. The one for ours, which we have not made yet, waits on.
    EXPECT_EQ(OsdTest::ops_held(*osd, mine), 1u);
    const auto flight = (co_await tell(admin, "dump_ops_in_flight")).second;
    EXPECT_EQ(ops(flight), 1u) << flight;
    EXPECT_NE(flight.find(":503 "), std::string::npos) << flight;
    EXPECT_NE(flight.find("\"event\":\"waiting for a newer map\""), std::string::npos) << flight;
    EXPECT_NE(flight.find("\"flag_point\":\"waiting for the PG\""), std::string::npos) << flight;
    const auto past = (co_await tell(admin, "dump_historic_ops")).second;
    EXPECT_EQ(ops(past), 2u) << past;  // each on its own, and not the read
    EXPECT_EQ(count(past, "\"event\":\"initiated\""), 2u) << past;
    EXPECT_EQ(count(past, "\"event\":\"waiting for a newer map\""), 2u) << past;
    EXPECT_EQ(count(past, "\"flag_point\":\"done\""), 2u) << past;
    const auto slowest = (co_await tell(admin, "dump_historic_ops_by_duration")).second;
    EXPECT_EQ(ops(slowest), 2u);
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_slow_ops")).second), 0u);
  });
}

TEST_F(DumpOpsTest, OptionsAndRights) {
  with([&]() -> rt::Task<void> {
    auto c = connect(), admin = administrator();
    const spg_t pg = pg_of(false);
    set("osd_op_history_slow_op_threshold", "0");
    set("osd_op_history_size", "0");
    OsdTest::look_at_options(*osd);
    op(*osd, c, pg, 12, 601);  // ends at once: not ours
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_ops")).second), 0u);
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_slow_ops")).second), 1u);
    set("osd_op_history_duration", "9223372036854775807");
    set("osd_op_history_size", "9223372036854775807");
    OsdTest::look_at_options(*osd);
    op(*osd, c, pg, 12, 602);
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_ops")).second), 1u);
    // Off, and an op that waits meanwhile; then on again.
    set("osd_enable_op_tracker", "false");
    OsdTest::look_at_options(*osd);
    op(*osd, c, pg, 12, 603);
    op(*osd, c, pg, 13, 604);
    for (auto what : {"dump_historic_ops", "dump_historic_ops_by_duration", "dump_historic_slow_ops", "dump_ops_in_flight"}) {
      auto [rc, text] = co_await tell(admin, what);
      EXPECT_EQ(rc, -EINVAL) << what;
      EXPECT_NE(text.find("osd_enable_op_tracker"), std::string::npos) << text;
    }
    set("osd_enable_op_tracker", "true");
    OsdTest::look_at_options(*osd);
    EXPECT_EQ(ops((co_await tell(admin, "dump_ops_in_flight")).second), 0u);
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_ops")).second), 0u);
    co_await next_map();
    EXPECT_TRUE(co_await until([&] { return OsdTest::waiting_for_map(*osd) == 0; }));
    EXPECT_EQ(ops((co_await tell(admin, "dump_historic_ops")).second), 0u);
    net::Msgr2ConnTest::rights(*admin.conn, "allow rw");
    EXPECT_EQ((co_await tell(admin, "dump_historic_ops")).first, -EACCES);
  });
}

TEST_F(DumpOpsTest, OfAllCores) {
  go([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts, 2), 0);
    auto cfg = config();
    shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 2);
    auto s = std::make_unique<SimMon>(mon, cfg, r);
    sim = s.get();
    shared->mon = std::move(s);
    osd = std::make_unique<Osd>(*shared, 0, r);
    auto second = std::make_unique<Osd>(*shared, 1, r);
    shared->shards[0] = osd.get(), shared->shards[1] = second.get();
    for (Osd* o : {second.get(), osd.get()}) {
      std::string err;
      EXPECT_EQ(co_await o->mount(&err), 0) << err;
      o->start();
    }
    sim->osd = osd.get();
    subscribe();
    EXPECT_TRUE(co_await reaches(mon.newest()));
    EXPECT_TRUE(co_await until([&] { return second->epoch() == mon.newest(); }));
    auto c = connect(), admin = administrator();
    const spg_t pg = pg_of(false);
    op(*second, c, pg, mon.newest() + 1, 701);
    op(*osd, c, pg, mon.newest() + 1, 702);
    const auto waiting = (co_await tell(admin, "dump_ops_in_flight")).second;
    EXPECT_EQ(ops(waiting), 2u) << waiting;
    EXPECT_LT(waiting.find(":701 "), waiting.find(":702 ")) << waiting;  // by age, whichever core has it
    // Core 1 stops while it is asked: there is an answer, or none, and nothing breaks.
    rt::spawn_fn([&]() -> rt::Task<void> { co_await tell(admin, "dump_historic_ops"); });
    sim->osd = nullptr;
    co_await second->stop();
    others.push_back(std::move(second));
    co_await stop();
  });
}

TEST_F(SharedMapsTest, OnceForEachConnectionAndEpoch) {
  with([&]() -> rt::Task<void> {
    auto c = connect(), d = connect();
    EXPECT_EQ(co_await sends(c, 12), "");
    EXPECT_EQ(co_await sends(c, 9), "i10 i11 i12");
    EXPECT_EQ(co_await sends(c, 9), "");
    EXPECT_EQ(co_await sends(c, 13), "");  // newer than ours
    EXPECT_EQ(co_await sends(d, 11), "i12");
    sim->step(2);
    EXPECT_TRUE(co_await reaches(14));
    EXPECT_EQ(co_await gets(c), "i14");  // (its op with the 13th waited for that)
    EXPECT_EQ(co_await sends(c, 9), "");
    EXPECT_EQ(co_await sends(d, 13), "i14");
    auto again = connect();
    EXPECT_EQ(co_await sends(again, 9), "i10 i11 i12 i13 i14");
    EXPECT_EQ(OsdTest::maps_shared(*osd), 5u);
    // Many at once, and one whose connection goes meanwhile.
    auto e = connect(), f = connect();
    for (int i = 0; i < 20; ++i) rt::spawn_fn([&]() -> rt::Task<void> { co_await sends(e, 13, 0ms); });
    rt::spawn_fn([&]() -> rt::Task<void> { co_await sends(f, 9, 0ms); });
    f.conn->close();
    co_await r.sleep_for(50ms);
    EXPECT_LE(OsdTest::maps_shared(*osd), 7u);
  });
}
// Ops wait here for a PG that we have not made yet, and then it is another OSD's: their clients
// get that map, though they send nothing more.
TEST_F(SharedMapsTest, WhoseOpWaitsForAPgThatMoves) {
  with([&]() -> rt::Task<void> {
    auto we_are = [&](bool up) -> rt::Task<bool> {
      sim->mon.step(0, [&](OSDMap::Incremental& i) {
        entity_addr_t a;
        a.parse("v2:10.9.0.1:6800/1");
        i.new_state.clear();
        i.new_up_client.clear(), i.new_up_cluster.clear(), i.new_hb_back_up.clear(), i.new_hb_front_up.clear();
        i.new_weight[0] = CEPH_OSD_IN;
        if (up) i.new_up_client[0] = i.new_up_cluster[0] = i.new_hb_back_up[0] = i.new_hb_front_up[0] = entity_addrvec_t(a);
        else i.new_state[0] = CEPH_OSD_UP;
      });
      sim->check();
      co_return co_await reaches(mon.newest());
    };
    if (mon.now->is_up(0)) EXPECT_TRUE(co_await we_are(false));
    EXPECT_TRUE(co_await we_are(true));
    const auto& [pool, info] = *mon.now->get_pools().begin();
    spg_t pg;
    for (unsigned p = 0; p < info.get_pg_num(); ++p)
      if (mon.now->get_pg_acting_primary(pg_t(p, pool)) == 0) pg = spg_t(pg_t(p, pool));
    EXPECT_EQ(mon.now->get_pg_acting_primary(pg.pgid), 0);
    auto waits = [&](Client& c) {
      OsdTest::op(*osd, c.conn, ceph::make_message<MOSDOp>(0, ++tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, pg.pgid.ps(), pool, ""),
                                                           pg, osd->epoch(), 0, 0));
    };
    auto c = connect(), d = connect(), gone = connect(), idle = connect();
    for (int i = 0; i < 3; ++i) waits(c);
    waits(d);
    waits(gone);
    gone.conn->close();
    EXPECT_EQ(co_await gets(c), "");
    // Still ours: they wait on, and need no map for that.
    sim->mon.step(0, [](OSDMap::Incremental& i) {
      i.new_state.clear();
      i.new_up_client.clear(), i.new_up_cluster.clear(), i.new_hb_back_up.clear(), i.new_hb_front_up.clear();
    });
    sim->check();
    EXPECT_TRUE(co_await reaches(mon.newest()));
    EXPECT_EQ(mon.now->get_pg_acting_primary(pg.pgid), 0);
    EXPECT_EQ(co_await gets(c), "");
    const uint64_t before = OsdTest::maps_shared(*osd);
    EXPECT_TRUE(co_await we_are(false));
    EXPECT_NE(mon.now->get_pg_acting_primary(pg.pgid), 0);
    const std::string both = "i" + std::to_string(mon.newest() - 1) + " i" + std::to_string(mon.newest());
    EXPECT_EQ(co_await gets(c), both);  // (once for its three ops)
    EXPECT_EQ(co_await gets(d), both);
    EXPECT_EQ(co_await gets(idle), "");
    EXPECT_EQ(OsdTest::maps_shared(*osd), before + 2);
  });
}
// Maps come together, and PGs with ops of a client move in different ones: it is sent all of them,
// once. On core 0, and on another, which asks core 0 to send them. (Both on one thread here.)
TEST_F(SharedMapsTest, OnceWhenPgsMoveInSeveralMapsOfOneMessage) {
  go([&]() -> rt::Task<void> {
    for (unsigned at : {0u, 1u}) {
      SCOPED_TRACE(at);
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts, 2), 0);
      mon = Mon();
      auto cfg = config();
      shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 2);
      auto s = std::make_unique<SimMon>(mon, cfg, r);
      sim = s.get();
      shared->mon = std::move(s);
      osd = std::make_unique<Osd>(*shared, 0, r);
      auto second = std::make_unique<Osd>(*shared, 1, r);
      shared->shards[0] = osd.get(), shared->shards[1] = second.get();
      for (Osd* o : {second.get(), osd.get()}) {
        std::string err;
        EXPECT_EQ(co_await o->mount(&err), 0) << err;
        o->start();
      }
      for (unsigned c : {0, 1}) shared->not_loaded.loaded(c);
      sim->osd = osd.get();
      Osd& core = at ? *second : *osd;
      std::vector<spg_t> pgs;
      const int64_t pool = mon.now->get_pools().begin()->first;
      const unsigned pg_num = mon.now->get_pools().begin()->second.get_pg_num();
      for (unsigned p = 0; p < pg_num && pgs.size() < 3; ++p)
        if (shared->shard_of(pg_t(p, pool)) == at) pgs.emplace_back(pg_t(p, pool));
      EXPECT_EQ(pgs.size(), 3u);
      // The next map, with only this change: PGs move to an OSD.
      auto next = [&](std::vector<spg_t> move, int to, bool boot = false) {
        mon.step(0, [&](OSDMap::Incremental& i) {
          i.new_state.clear(), i.new_weight.clear(), i.new_up_thru.clear();
          i.new_up_client.clear(), i.new_up_cluster.clear(), i.new_hb_back_up.clear(), i.new_hb_front_up.clear();
          for (int o : {0, 1}) {
            entity_addr_t a;
            a.parse(("v2:127.0.0.1:" + std::to_string(2 + o) + "/1").c_str());  // (not ours: it would ask the monitors for more)
            if (!boot) {
              i.new_up_thru[o] = i.epoch;
              continue;
            }
            i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(a);
            i.new_weight[o] = CEPH_OSD_IN;
            i.new_xinfo[o].features = CEPH_FEATURES_ALL;
          }
          for (auto& pg : move) {
            i.new_pg_upmap[pg.pgid] = mempool::osdmap::vector<int32_t>{to};
            i.new_primary_temp[pg.pgid] = to;
          }
        });
      };
      next({}, 0, true);
      next(pgs, 0);
      subscribe();
      const epoch_t e = mon.newest();
      EXPECT_TRUE(co_await reaches(e));
      EXPECT_TRUE(co_await until([&] { return core.epoch() == e; }));
      for (auto& pg : pgs) {
        pg_history_t h(e, utime_t());
        h.same_interval_since = h.same_up_since = h.same_primary_since = e;
        OsdTest::event(core, pg, std::make_shared<PGPeeringEvent>(e, e, NullEvt(), true, new PGCreateInfo(pg, e, h, PastIntervals(), false)));
      }
      EXPECT_TRUE(co_await until([&] { return core.find_pg(pgs[0]) && core.find_pg(pgs[1]) && core.find_pg(pgs[2]); }));
      auto waits = [&](Client& c, spg_t pg) {  // (one copy of three: the PG does not serve)
        OsdTest::op(core, c.conn, ceph::make_message<MOSDOp>(0, ++tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, pg.pgid.ps(), pg.pool(), ""),
                                                             pg, e, 0, 0));
      };
      auto c = connect(), d = connect(), idle = connect();
      for (auto& pg : pgs) waits(c, pg);
      waits(d, pgs[1]);
      for (int i : {0, 1, 2}) EXPECT_EQ(OsdTest::ops_held(core, pgs[i]), i == 1 ? 2u : 1u);
      EXPECT_EQ(co_await gets(c), "");
      const uint64_t before = OsdTest::maps_shared(*osd);
      next({}, 0);
      for (auto& pg : pgs) next({pg}, 1);
      sim->check();
      EXPECT_TRUE(co_await reaches(e + 4));
      std::string all;
      for (epoch_t x = e + 1; x <= e + 4; ++x) all += (all.empty() ? "i" : " i") + std::to_string(x);
      EXPECT_EQ(co_await gets(c), all);
      EXPECT_EQ(co_await gets(d), all);
      EXPECT_EQ(co_await gets(idle), "");
      EXPECT_EQ(OsdTest::maps_shared(*osd), before + 2);
      for (auto& pg : pgs) EXPECT_EQ(OsdTest::ops_held(core, pg), 0u);
      // Nor once more with a later op that is as old.
      OsdTest::op(core, c.conn, ceph::make_message<MOSDOp>(0, ++tid, hobject_t(object_t("o"), "", CEPH_NOSNAP, pgs[0].pgid.ps(), pool, ""),
                                                           pgs[0], e, 0, 0));
      EXPECT_EQ(co_await gets(c), "");
      sim->osd = nullptr;
      co_await second->stop();
      others.push_back(std::move(second));
      co_await stop();
    }
  });
}
// What it lacks is only on disk: small ones, large ones, and in pieces.
TEST_F(SharedMapsTest, FromTheStore) {
  mon.steps(3);
  mon.step(100 << 10);
  mon.step(2 << 20);
  with([&]() -> rt::Task<void> {
    // (The first that it got was a full map, the 7th.)
    OsdTest::forget_newest(*osd);
    auto c = connect(), d = connect(), e = connect();
    EXPECT_EQ(co_await sends(c, 7), "i8 i9 i10 i11 i12");
    EXPECT_EQ(co_await sends(d, 6, 200ms), "f7 i8 i9 i10 i11 i12");
    // Nothing of the next one: it is told that there are newer ones, and asks the monitors.
    EXPECT_EQ(co_await sends(e, 3), "i12");
    sim->mon.step(100 << 10);
    sim->mon.step(2 << 20);
    sim->check();
    EXPECT_TRUE(co_await reaches(14));
    OsdTest::forget_newest(*osd);
    auto f = connect();
    EXPECT_EQ(co_await sends(f, 12, 200ms), "i13 i14");
  });
}
TEST_F(SharedMapsTest, Limits) {
  with([&]() -> rt::Task<void> {
    set("osd_map_message_max", "3");
    auto a = connect(), b = connect(), c = connect(), d = connect(), e = connect();
    EXPECT_EQ(co_await sends(a, 4), "i5 i6 i7");
    set("osd_map_message_max", "40");
    set("osd_map_message_max_bytes", "1");
    EXPECT_EQ(co_await sends(b, 4), "i5");
    set("osd_map_message_max_bytes", "10485760");
    set("osd_map_share_max_epochs", "2");
    EXPECT_EQ(co_await sends(c, 4), "i11 i12");
    // The largest, and nothing: then only that there is a newer one.
    set("osd_map_share_max_epochs", "2147483647");
    EXPECT_EQ(co_await sends(d, 4), "i5 i6 i7 i8 i9 i10 i11 i12");
    set("osd_map_share_max_epochs", "0");
    set("osd_map_message_max", "0");
    EXPECT_EQ(co_await sends(e, 4), "i12");
  });
}
// The monitors have trimmed what it lacks, or part of it.
TEST_F(SharedMapsTest, Trimmed) {
  with([&]() -> rt::Task<void> {
    sim->first = 10;
    sim->step();
    EXPECT_TRUE(co_await reaches(13));
    auto c = connect(), d = connect();
    EXPECT_EQ(co_await sends(c, 9), "i10 i11 i12 i13");
    // It would go on from the full map of the 10th, which we do not have: it asks for it.
    EXPECT_EQ(co_await sends(d, 4), "i10 i11 i12 i13");
  });
}
// More than a message takes: the newest ones, and the rest is the monitors'.
TEST_F(SharedMapsTest, FarBehind) {
  with([&]() -> rt::Task<void> {
    auto c = connect();
    const std::string got = co_await sends(c, 4, 200ms);
    EXPECT_EQ(got.substr(0, 4), "i261");
    EXPECT_TRUE(got.ends_with(" i300")) << got;
  }, 300);
}
// What the monitors did not get, for the session ended: said again in the next one, without
// waiting for a map. Not what is no longer wanted.
TEST_F(MonitoredTest, SaidAgainInANewSession) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.step(0, [](OSDMap::Incremental& i) {
      entity_addr_t a;
      a.parse("v2:10.9.0.1:6800/1");
      i.new_state.clear();
      i.new_up_client[0] = i.new_up_cluster[0] = i.new_hb_back_up[0] = i.new_hb_front_up[0] = entity_addrvec_t(a);
    });
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    OsdTest::new_session(*osd);  // (no map yet)
    subscribe();
    EXPECT_TRUE(co_await reaches(2));
    OsdTest::new_session(*osd);
    EXPECT_EQ(sim->pg_temps + sim->alives, 0);
    const pg_t pg(1, mon.now->get_pools().begin()->first);
    osd->want_pg_temp(pg, {0, 1, 2});
    osd->send_alive(2);
    co_await r.sleep_for(5ms);
    EXPECT_EQ(sim->pg_temps + sim->alives, 0);  // not up
    OsdTest::up(*osd);
    OsdTest::new_session(*osd);
    EXPECT_EQ(sim->pg_temps, 1);
    EXPECT_EQ(sim->alives, 1);
    OsdTest::new_session(*osd);
    EXPECT_EQ(sim->pg_temps, 2);
    EXPECT_EQ(sim->alives, 2);
    osd->clear_want_pg_temp(pg);
    OsdTest::new_session(*osd);
    EXPECT_EQ(sim->pg_temps, 2);
    EXPECT_EQ(sim->alives, 3);
    co_await end();
    OsdTest::new_session(*gone.back().second);
    EXPECT_EQ(sim->alives, 3);
  });
}

// A stored map is damaged: nothing starts before the monitors sent it again.
TEST_F(OsdMapsTest, StartsWithADamagedMap) {
  go([&]() -> rt::Task<void> {
    Mon mon;
    mon.steps(99);
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    OsdTest::message(*osd, mon.message(1, 1, 2, 100));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 100; }));
    EXPECT_EQ(co_await osd->refetch_maps(&err), 0);  // nothing to do
    for (std::string k : {"i" + key(70), "f" + key(1)}) {
      store::Txn t;
      ceph::bufferlist b;
      b.append("nonsense");
      t.omap_setkeys(own("nvosd_osdmap_dir"), {{k, b}});
      EXPECT_EQ(co_await OsdTest::store(*osd).commit(std::move(t)), 0);
      co_await stop();
      err.clear();
      EXPECT_EQ(co_await start(&err), 0) << err;
      const bool first = k[0] == 'f';
      EXPECT_EQ(osd->epoch(), first ? 0u : 69u);
      // The monitors do not answer: it says which.
      OsdTest::refetch_timeout(*osd, 50ms);
      EXPECT_EQ(co_await osd->refetch_maps(&err), -EIO);
      EXPECT_NE(err.find(first ? "epoch 1 " : "epoch 70 "), std::string::npos) << err;
      OsdTest::refetch_timeout(*osd, 5s);
      int rc = 1;
      rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await osd->refetch_maps(&err); });
      co_await r.sleep_for(5ms);
      if (first) {
        EXPECT_EQ(OsdTest::want_full(*osd), 1u);
        OsdTest::message(*osd, mon.message(1, 1, 0, 0));
        OsdTest::message(*osd, mon.message(0, 0, 2, 41));
      } else {
        OsdTest::message(*osd, mon.message(0, 0, 70, 90));
      }
      co_await r.sleep_for(50ms);
      EXPECT_EQ(rc, 1);
      OsdTest::message(*osd, mon.message(0, 0, first ? 42 : 91, 100));
      EXPECT_TRUE(co_await until([&] { return rc != 1; }));
      EXPECT_EQ(rc, 0) << err;
      EXPECT_EQ(osd->epoch(), 100u);
    }
    co_await stop();
    auto s = co_await open();
    co_await check(*s, mon, 100, 1);
    co_await s->close();
  });
}

// ------------------------------------------- old maps, no longer in memory

// An OSD with few decoded maps, and PGs that are made here with an old epoch (on a cluster: that
// in which their primary began to peer). Two OSDs in
// the map, all PGs on osd.0; the pool's size changes now and then, for new intervals.
class OldMapsTest : public OsdMapsTest {
 protected:
  void SetUp() override {
    size = 256 << 20;
    set("osd_crush_chooseleaf_type", "0");
    set("osd_pool_default_size", "1");
    set("osd_pool_default_min_size", "1");
  }
  void TearDown() override {
    for (auto& [k, v] : before) g_ctx->_conf.set_val_or_die(k, v);
  }
  void set(const std::string& k, const std::string& v) {
    std::string old;
    ASSERT_EQ(g_ctx->_conf.get_val(k, &old), 0);
    before.try_emplace(k, old);
    g_ctx->_conf.set_val_or_die(k, v);
  }
  std::map<std::string, std::string> before;

  static void plain(Mon& mon, int k = 1, std::function<void(OSDMap::Incremental&)> more = {}) {
    while (k--)
      mon.step(0, [&](OSDMap::Incremental& i) {
        i.new_state.clear();
        i.new_up_client.clear();
        i.new_up_cluster.clear();
        i.new_hb_back_up.clear();
        i.new_hb_front_up.clear();
        i.new_weight.clear();
        i.new_up_thru.clear();
        const int64_t pool = mon.now->get_pools().begin()->first;
        if (i.epoch == 2) {
          for (int o = 0; o < 2; ++o) {
            entity_addr_t a;
            a.parse(("v2:127.0.0.1:" + std::to_string(1 + o) + "/1").c_str());
            i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(a);
            i.new_weight[o] = CEPH_OSD_IN;
            i.new_xinfo[o].features = CEPH_FEATURES_ALL;
          }
          for (unsigned p = 0; p < mon.now->get_pg_num(pool); ++p)
            i.new_pg_upmap[pg_t(p, pool)] = mempool::osdmap::vector<int32_t>{0};
        }
        if (i.epoch % 30 == 0) {
          auto* n = i.get_new_pool(pool, mon.now->get_pg_pool(pool));
          n->size = n->size == 1 ? 2 : 1;
        }
        i.new_up_thru[0] = i.epoch;
        if (more) more(i);
      });
  }
  spg_t pg(Mon& mon, unsigned n) { return spg_t(pg_t(n, mon.now->get_pools().begin()->first)); }
  // The OSD has all of mon's maps, and its PGs are loaded.
  rt::Task<void> start_with(Mon& mon, int decoded) {
    set("osd_map_cache_size", std::to_string(decoded));
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    OsdTest::message(*osd, mon.message(1, 1, 2, std::min(40u, mon.newest())));
    co_await gets(mon, 41);
    OsdTest::stay(*osd, 0s);
    OsdTest::pgs_loaded(*osd);
  }
  rt::Task<void> gets(Mon& mon, epoch_t from) {
    for (epoch_t e = from; e <= mon.newest(); e += 40) OsdTest::message(*osd, mon.message(0, 0, e, std::min(e + 39, mon.newest())));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == mon.newest() && !OsdTest::busy(*osd); })) << osd->epoch();
  }
  PGPeeringEventRef creates(spg_t pg, epoch_t e) {
    pg_history_t h(e, utime_t());
    h.same_interval_since = h.same_up_since = h.same_primary_since = e;
    return std::make_shared<PGPeeringEvent>(osd->epoch(), osd->epoch(), NullEvt(), true,
                                            new PGCreateInfo(pg, e, h, PastIntervals(), false));
  }
  // Its primary asks about it, in the interval that began in `since`.
  PGPeeringEventRef asks(spg_t pg, epoch_t since, int primary = 0) {
    pg_history_t h;
    h.same_interval_since = since;
    const epoch_t e = osd->epoch();
    return std::make_shared<PGPeeringEvent>(
        e, e, MQuery(pg, pg_shard_t(primary), pg_query_t(pg_query_t::INFO, shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, h, e), e));
  }
  // osd.`from` has it made from epoch e, in the interval that began in `since`.
  PGPeeringEventRef log(spg_t pg, epoch_t e, epoch_t since, int from = 1) {
    pg_info_t info(pg);
    info.history = pg_history_t(1, utime_t());
    info.history.same_interval_since = info.history.same_up_since = info.history.same_primary_since = since;
    auto m = ceph::make_message<MOSDPGLog>(shard_id_t::NO_SHARD, shard_id_t::NO_SHARD, osd->epoch(), info, e);
    m->set_src(entity_name_t::OSD(from));
    return PGPeeringEventRef(m->get_event());
  }
  // As plain(): every PG on both OSDs, with osd.1 as its primary, always in one interval.
  static void on_both(Mon& mon, int k, std::function<void(OSDMap::Incremental&)> more = {}) {
    plain(mon, k, [&, more](OSDMap::Incremental& i) {
      const int64_t pool = mon.now->get_pools().begin()->first;
      if (i.epoch == 2) {
        i.get_new_pool(pool, mon.now->get_pg_pool(pool))->size = 2;
        for (unsigned p = 0; p < mon.now->get_pg_num(pool); ++p)
          i.new_pg_upmap[pg_t(p, pool)] = mempool::osdmap::vector<int32_t>{1, 0};
      }
      i.new_up_thru[1] = i.epoch;
      if (i.epoch % 30 == 0) i.get_new_pool(pool, mon.now->get_pg_pool(pool))->size = 2;
      if (more) more(i);
    });
  }
  std::vector<std::string> not_made() {
    std::vector<std::string> v;
    for (auto& e : shared->cluster_log.take(rt::Clock::now(), true))
      if (e.msg.find("cannot be made here") != std::string::npos) v.push_back(e.msg);
    return v;
  }
  rt::Task<void> event(spg_t pg, PGPeeringEventRef e) {
    OsdTest::event(*osd, pg, std::move(e));
    co_await r.sleep_for(2ms);
    // (Its history also says when it was active.)
    if (PG* p = osd->find_pg(pg))
      EXPECT_TRUE(co_await until([&] { return p->ps().get_info().history.last_epoch_started != 0; }));
  }
  std::string look(spg_t pg) {
    PG* p = osd->find_pg(pg);
    if (!p) return "none";
    std::ostringstream o;
    o << p->ps().get_osdmap_epoch() << " " << p->ps().get_info().history << " " << p->ps().get_past_intervals();
    return o.str();
  }
  rt::Task<void> damage(epoch_t e, ceph::bufferlist* was, bool back = false) {
    const auto dir = own("nvosd_osdmap_dir");
    auto& s = OsdTest::store(*osd);
    ceph::bufferlist b;
    b.append("nonsense");
    if (back) b = *was;
    else *was = s.omap_all(*s.lookup(dir)).at("i" + key(e));
    store::Txn t;
    t.omap_setkeys(dir, {{"i" + key(e), b}});
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  }
};

// A primary asked about PGs that are not here, and wants them made long after: the maps from there
// on stay, and the PGs are the same as in an OSD with all maps in memory. What nobody asked for goes.
TEST_F(OldMapsTest, KeptForAPgThatMayAsk) {
  go([&]() -> rt::Task<void> {
    std::vector<std::string> want;
    Mon mon(2, 1, 2);
    plain(mon, 119);
    const epoch_t first = mon.newest();
    plain(mon, 110, [&](OSDMap::Incremental& i) {
      if (i.epoch == 200) i.new_pg_upmap[pg(mon, 3).pgid] = mempool::osdmap::vector<int32_t>{1};
    });
    for (int decoded : {200, 10, 1}) {
      set("osd_map_cache_size", std::to_string(decoded));
      std::string err;
      EXPECT_EQ(co_await start(&err), 0) << err;
      OsdTest::stay(*osd, 0s);
      OsdTest::message(*osd, mon.message(1, 1, 2, 40));
      for (epoch_t e : {41, 81}) OsdTest::message(*osd, mon.message(0, 0, e, e + 39));
      EXPECT_TRUE(co_await until([&] { return osd->epoch() == first && !OsdTest::busy(*osd); }));
      OsdTest::event(*osd, pg(mon, 0), asks(pg(mon, 0), 111));
      OsdTest::event(*osd, pg(mon, 1), asks(pg(mon, 1), 115));
      OsdTest::event(*osd, pg(mon, 2), asks(pg(mon, 2), 120));
      OsdTest::event(*osd, pg(mon, 3), asks(pg(mon, 3), 60));  // another OSD's from 200 on
      co_await r.sleep_for(5ms);
      OsdTest::pgs_loaded(*osd);
      if (decoded < 200) EXPECT_EQ(OsdTest::oldest_decoded(*osd), 60u);
      co_await gets(mon, 121);
      if (decoded < 200) EXPECT_EQ(OsdTest::oldest_decoded(*osd), 111u);
      co_await event(pg(mon, 0), creates(pg(mon, 0), 111));
      co_await event(pg(mon, 1), creates(pg(mon, 1), 118));
      co_await event(pg(mon, 2), creates(pg(mon, 2), 120));
      co_await event(pg(mon, 3), creates(pg(mon, 3), 60));
      std::vector<std::string> got;
      for (int i : {0, 1, 2, 3}) got.push_back(look(pg(mon, i)));
      if (decoded == 200) want = got;
      EXPECT_EQ(got, want);
      EXPECT_NE(got[0], "none");
      EXPECT_NE(got[0], got[2]);
      EXPECT_EQ(got[3], "none");
      OsdTest::pgs_loaded(*osd);  // (as each second)
      EXPECT_EQ(OsdTest::decoded(*osd), size_t(decoded));
      EXPECT_EQ(OsdTest::may_ask(*osd), decoded == 200 ? 3u : 0u);  // (looked at when a map could go)
      co_await stop();
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
    }
  });
}

// Nobody has asked: such a PG is not made, but for one from the oldest map that is there. Nor is
// anything kept for a PG that is not ours, or one of a pool that is gone.
TEST_F(OldMapsTest, NotKeptForOthers) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 119, [&](OSDMap::Incremental& i) {
      if (i.epoch == 100) i.new_pg_upmap[pg(mon, 0).pgid] = mempool::osdmap::vector<int32_t>{1};
    });
    co_await start_with(mon, 10);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 111u);
    co_await event(pg(mon, 1), creates(pg(mon, 1), 110));
    co_await event(pg(mon, 2), creates(pg(mon, 2), 111));
    EXPECT_EQ(look(pg(mon, 1)), "none");
    EXPECT_NE(look(pg(mon, 2)), "none");
    co_await event(pg(mon, 0), asks(pg(mon, 0), 111));
    const spg_t gone(pg_t(0, 99));
    co_await event(gone, asks(gone, 111));
    EXPECT_EQ(OsdTest::may_ask(*osd), 0u);
    co_await event(pg(mon, 3), asks(pg(mon, 3), 110));  // gone already
    EXPECT_EQ(OsdTest::may_ask(*osd), 0u);
    co_await event(pg(mon, 3), asks(pg(mon, 3), 0));  // a history that says nothing: from now on
    EXPECT_EQ(OsdTest::may_ask(*osd), 1u);
    plain(mon, 200);
    co_await gets(mon, 121);
    EXPECT_EQ(OsdTest::decoded(*osd), 200u);  // no more than that for anybody
    // Its pool goes.
    const int64_t pool = mon.now->get_pools().begin()->first;
    mon.step(0, [&](OSDMap::Incremental& i) {
      i.new_state.clear();
      i.old_pools.insert(pool);
    });
    co_await gets(mon, mon.newest());
    EXPECT_EQ(OsdTest::may_ask(*osd), 0u);
    EXPECT_EQ(OsdTest::decoded(*osd), 10u);
    co_await stop();
  });
}

// An OSD that hung gets many maps at once, and then what was sent to it meanwhile: the maps
// stay a while, also the one that was the newest until then. With no new map after that they go
// all the same.
TEST_F(OldMapsTest, StayAWhile) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 119);
    co_await start_with(mon, 10);
    EXPECT_EQ(OsdTest::stay(*osd), 0s);
    OsdTest::stay(*osd, 1500ms);
    co_await r.sleep_for(1600ms);
    plain(mon, 100);
    co_await gets(mon, 121);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 120u);
    co_await event(pg(mon, 0), creates(pg(mon, 0), 120));
    co_await event(pg(mon, 1), creates(pg(mon, 1), 121));
    EXPECT_NE(look(pg(mon, 0)), "none");
    EXPECT_NE(look(pg(mon, 1)), "none");
    OsdTest::reports(*osd);
    EXPECT_TRUE(co_await until([&] { return OsdTest::decoded(*osd) == 10; }));
    co_await stop();
    co_await r.sleep_for(1100ms);  // (the loop ends)
  });
}

// A client's write is looked at with the map that it was sent with: did that one pause writes, by the
// flag or a full pool (#131)? When it is no longer in memory the answer is yes, so that the PG log is
// held for that client rather than trimmed.
TEST_F(OldMapsTest, AMapThatIsGonePausesWrites) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    const int64_t pool = mon.now->get_pools().begin()->first;
    plain(mon, 119, [&](OSDMap::Incremental& i) {
      i.new_flags = i.epoch == 113 ? CEPH_OSDMAP_PAUSEWR : 0;
      if (i.epoch == 115 || i.epoch == 116) {
        auto* p = i.get_new_pool(pool, mon.now->get_pg_pool(pool));
        if (i.epoch == 115) p->set_flag(pg_pool_t::FLAG_FULL);
        else p->unset_flag(pg_pool_t::FLAG_FULL);
      }
    });
    EXPECT_EQ(mon.newest(), 120u);
    for (int decoded : {200, 10, 1}) {
      co_await start_with(mon, decoded);
      const epoch_t oldest = OsdTest::oldest_decoded(*osd);
      EXPECT_EQ(oldest, decoded == 200 ? 1u : 121u - decoded);
      for (epoch_t e = 100; e <= 120; ++e)
        EXPECT_EQ(OsdTest::paused(*osd, pg(mon, 0), e), e < oldest || e == 113 || e == 115) << e << ", " << decoded;
      EXPECT_TRUE(OsdTest::paused(*osd, pg(mon, 0), 0));
      EXPECT_TRUE(OsdTest::paused(*osd, pg(mon, 0), 121));  // not here yet
      co_await stop();
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
    }
  });
}

// The primary itself hung, and asks when the maps of its interval may have gone. By the time they
// have, it is not to be there any more; if it is, the operator hears which PG hangs, and what
// helps. Once for each PG and interval, and not of a log that is not its primary's.
TEST_F(OldMapsTest, ALatePrimary) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    on_both(mon, 179);
    set("osd_map_cache_size", "50");
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    EXPECT_GT(OsdTest::stay(*osd), std::chrono::seconds(g_ctx->_conf.get_val<int64_t>("mon_osd_report_timeout")));
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    co_await gets(mon, 41);
    OsdTest::pgs_loaded(*osd);
    const auto a = pg(mon, 0), b = pg(mon, 1), c = pg(mon, 2);
    auto comes = [&](PGPeeringEventRef e, spg_t to) -> rt::Task<void> {
      OsdTest::event(*osd, to, std::move(e));
      co_await r.sleep_for(2ms);
    };
    co_await comes(asks(c, 101, 1), c);
    co_await comes(log(c, 101, 101), c);
    EXPECT_NE(look(c), "none");
    EXPECT_EQ(not_made().size(), 0u);

    OsdTest::stay(*osd, 0s);
    OsdTest::pgs_loaded(*osd);
    co_await comes(asks(a, 101, 1), a);
    co_await comes(log(a, 101, 101), a);
    EXPECT_EQ(look(a), "none");
    EXPECT_EQ(OsdTest::may_ask(*osd), 0u);
    EXPECT_EQ(OsdTest::decoded(*osd), 50u);
    const auto said = not_made();
    EXPECT_EQ(said.size(), 1u);
    std::ostringstream id;
    id << a.pgid;
    if (!said.empty()) {
      EXPECT_NE(said[0].find("pg " + id.str() + " cannot"), std::string::npos) << said[0];
      EXPECT_NE(said[0].find("osd.1, its primary, wants it from epoch 101, and the oldest osdmap here is 131"), std::string::npos) << said[0];
      EXPECT_TRUE(said[0].ends_with("ceph pg repeer " + id.str())) << said[0];
    }
    co_await comes(log(a, 101, 101), a);     // the same
    co_await comes(log(b, 101, 101, 0), b);  // not its primary
    co_await comes(creates(b, 101), b);      // no log
    EXPECT_EQ(not_made().size(), 0u);
    co_await comes(log(a, 120, 120), a);  // another interval
    co_await comes(log(b, 130, 101), b);  // another PG, and the last epoch that is not here
    EXPECT_EQ(not_made().size(), 2u);
    // They peer anew.
    co_await comes(asks(a, 180, 1), a);
    co_await comes(log(a, 180, 180), a);
    co_await comes(log(b, 131, 131), b);
    EXPECT_NE(look(a), "none");
    EXPECT_NE(look(b), "none");
    EXPECT_EQ(not_made().size(), 0u);
    co_await stop();
  });
}

// The primary that asked is down, and no other asks: nothing is kept for it any more.
TEST_F(OldMapsTest, ThePrimaryThatAskedIsGone) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    on_both(mon, 119);
    co_await start_with(mon, 10);
    co_await event(pg(mon, 0), asks(pg(mon, 0), 115, 1));
    on_both(mon, 5);
    co_await gets(mon, 121);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 115u);
    on_both(mon, 1, [](OSDMap::Incremental& i) { i.new_state[1] = CEPH_OSD_UP; });
    on_both(mon, 100);
    co_await gets(mon, 126);
    EXPECT_FALSE(mon.now->is_up(1));
    EXPECT_EQ(OsdTest::may_ask(*osd), 0u);
    EXPECT_EQ(OsdTest::decoded(*osd), 10u);
    co_await stop();
  });
}

// What waits for the end of a PG's removal, and is to make it anew.
TEST_F(OldMapsTest, KeptWhileARemovalRuns) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 119);
    co_await start_with(mon, 10);
    OsdTest::after_removal(*osd, pg(mon, 0), creates(pg(mon, 0), 113));
    plain(mon, 60);
    co_await gets(mon, 121);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 113u);
    OsdTest::removed(*osd, pg(mon, 0));
    co_await r.sleep_for(5ms);
    EXPECT_NE(look(pg(mon, 0)), "none");
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 171u);
    OsdTest::after_removal(*osd, pg(mon, 1), asks(pg(mon, 1), 172));
    plain(mon, 60);
    co_await gets(mon, 181);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 172u);
    OsdTest::removed(*osd, pg(mon, 1));
    co_await r.sleep_for(5ms);
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 172u);  // asked by now
    co_await event(pg(mon, 1), creates(pg(mon, 1), 172));
    EXPECT_NE(look(pg(mon, 1)), "none");
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::decoded(*osd), 10u);
    co_await stop();
  });
}

// No space: the store has let all but some 80 epochs go. PGs that may still ask are made, one from
// before that and one from after it, as their maps are in memory; the monitors hear of those that the
// store has.
TEST_F(OldMapsTest, FullStore) {
  size = 256 << 20;
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 159);
    co_await start_with(mon, 10);
    co_await event(pg(mon, 0), asks(pg(mon, 0), 155));
    co_await event(pg(mon, 1), asks(pg(mon, 1), 155));
    plain(mon, 70);
    co_await gets(mon, 161);
    co_await fill(OsdTest::store(*osd), true);
    while (OsdTest::maps(*osd).fulls().front() <= 155 && mon.newest() < 340) {
      mon.step(30000, [&](OSDMap::Incremental& i) {
        i.new_state.clear();
        i.new_up_client.clear();
        i.new_up_cluster.clear();
        i.new_hb_back_up.clear();
        i.new_hb_front_up.clear();
        i.new_weight.clear();
        i.new_up_thru.clear();
      });
      co_await gets(mon, mon.newest());
    }
    const epoch_t stored = OsdTest::maps(*osd).fulls().front();
    EXPECT_GT(stored, 155u);  // (else this tests nothing)
    // (Without room they get no further than that.)
    OsdTest::event(*osd, pg(mon, 0), creates(pg(mon, 0), 155));
    OsdTest::event(*osd, pg(mon, 1), creates(pg(mon, 1), osd->epoch() - 15));
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(pg(mon, 0)) && osd->find_pg(pg(mon, 1)); }));
    auto& boots = static_cast<NoMon&>(*shared->mon).boots;
    boots.clear();
    OsdTest::boot(*osd);
    EXPECT_EQ(boots.size(), 1u);
    for (auto& sb : boots) {
      EXPECT_EQ(sb.get_oldest_map(), stored);
      EXPECT_EQ(sb.get_newest_map(), osd->epoch());
    }
    co_await stop();
  });
}

// A stored map is damaged, and a PG is to be made from before it: that is too old here. It does not
// keep the PG from being made in a later interval.
TEST_F(OldMapsTest, ADamagedStoredMap) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 229);
    co_await start_with(mon, 10);
    ceph::bufferlist was;
    co_await damage(50, &was);
    co_await event(pg(mon, 0), creates(pg(mon, 0), 45));
    EXPECT_EQ(look(pg(mon, 0)), "none");
    plain(mon, 12);  // (a new interval in 240)
    co_await gets(mon, 231);
    co_await event(pg(mon, 0), creates(pg(mon, 0), 240));
    EXPECT_NE(look(pg(mon, 0)), "none");
    co_await stop();
  });
}

// So many new maps while a PG is to be made that the epoch it names is no longer among the 200. In
// 65 another OSD had it: it knows, or is not made.
TEST_F(OldMapsTest, ManyMapsWhileAPgIsMade) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 269, [&](OSDMap::Incremental& i) {
      if (i.epoch == 65) i.new_pg_upmap[pg(mon, 0).pgid] = mempool::osdmap::vector<int32_t>{1};
      if (i.epoch == 66) i.new_pg_upmap[pg(mon, 0).pgid] = mempool::osdmap::vector<int32_t>{0};
    });
    set("osd_map_cache_size", "170");
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    for (epoch_t e = 41; e < 230; e += 40) OsdTest::message(*osd, mon.message(0, 0, e, std::min<epoch_t>(e + 39, 230)));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 230 && !OsdTest::busy(*osd); }));
    OsdTest::stay(*osd, 0s);
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 61u);
    std::atomic<bool> hold{true};
    OsdTest::message(*osd, mon.message(0, 0, 231, 270));
    shared->helper.post([&] { while (hold) std::this_thread::sleep_for(1ms); });
    OsdTest::event(*osd, pg(mon, 0), creates(pg(mon, 0), 60));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 270; }));
    hold = false;
    co_await r.sleep_for(300ms);
    const auto got = look(pg(mon, 0));
    EXPECT_TRUE(got == "none" || got.find("all_participants={0, 1}") != std::string::npos) << got;
    co_await stop();
  });
}

// A PG is never made over a hole in the maps: what changed in it would be missing in its history
// (here: another OSD had the PG for one epoch). Neither where the monitors no longer had some, nor
// when so many came that the asked for one is no longer among the 200.
TEST_F(OldMapsTest, NotMadeOverAHole) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 269, [&](OSDMap::Incremental& i) {
      if (i.epoch == 65) i.new_pg_upmap[pg(mon, 0).pgid] = mempool::osdmap::vector<int32_t>{1};
      if (i.epoch == 66) i.new_pg_upmap[pg(mon, 0).pgid] = mempool::osdmap::vector<int32_t>{0};
    });
    set("osd_map_cache_size", "170");
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    OsdTest::message(*osd, mon.message(1, 1, 2, 40));
    for (epoch_t e = 41; e < 230; e += 40) OsdTest::message(*osd, mon.message(0, 0, e, std::min<epoch_t>(e + 39, 230)));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 230 && !OsdTest::busy(*osd); }));
    OsdTest::stay(*osd, 0s);
    co_await event(pg(mon, 1), asks(pg(mon, 1), 60));
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 60u);
    OsdTest::event(*osd, pg(mon, 0), creates(pg(mon, 0), 60));  // (it waits for osd.1)
    EXPECT_TRUE(co_await until([&] { return osd->find_pg(pg(mon, 0)); }));
    EXPECT_NE(look(pg(mon, 0)).find("all_participants={0, 1}"), std::string::npos) << look(pg(mon, 0));
    co_await gets(mon, 231);
    EXPECT_EQ(OsdTest::oldest_decoded(*osd), 71u);
    co_await event(pg(mon, 1), creates(pg(mon, 1), 60));
    EXPECT_EQ(look(pg(mon, 1)), "none");
    // The monitors have none before 300.
    plain(mon, 40);
    OsdTest::message(*osd, mon.message(300, 300, 301, 310, 300));
    EXPECT_TRUE(co_await until([&] { return osd->epoch() == 310 && !OsdTest::busy(*osd); }));
    ::testing::internal::CaptureStderr();
    co_await event(pg(mon, 2), creates(pg(mon, 2), 265));
    co_await event(pg(mon, 3), creates(pg(mon, 3), 300));
    const std::string said = ::testing::internal::GetCapturedStderr();
    EXPECT_EQ(look(pg(mon, 2)), "none");
    EXPECT_NE(said.find("osdmap 271 is not here"), std::string::npos) << said;
    EXPECT_NE(look(pg(mon, 3)), "none");
    co_await stop();
  });
}

// The option: at least one, at most what is stored; a change takes effect with the next map.
TEST_F(OldMapsTest, HowManyAreDecoded) {
  EXPECT_LT(g_ctx->_conf.set_val("osd_map_cache_size", "many"), 0);
  std::string byDefault;
  g_ctx->_conf.get_val("osd_map_cache_size", &byDefault);
  EXPECT_EQ(byDefault, "50");
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    plain(mon, 249);
    co_await start_with(mon, 50);
    EXPECT_EQ(OsdTest::decoded(*osd), 50u);
    // (More than there are: they are not read for that, new ones are kept.)
    const std::vector<std::pair<std::string, size_t>> all{{"0", 1}, {"-5", 1}, {"1", 1}, {"3", 2}, {"1000000", 3}, {"2", 2}};
    for (auto& [v, n] : all) {
      set("osd_map_cache_size", v);
      plain(mon);
      co_await gets(mon, mon.newest());
      EXPECT_EQ(OsdTest::decoded(*osd), n) << v;
    }
    set("osd_map_cache_size", "1000000");
    const epoch_t next = mon.newest() + 1;
    plain(mon, 260);
    co_await gets(mon, next);
    EXPECT_EQ(OsdTest::decoded(*osd), 200u);
    co_await stop();
  });
}

// Whether a pool was full in an epoch is known for all that are stored, in memory or not,
// also after a start; before the PGs are loaded all maps are there.
TEST_F(OldMapsTest, FullPoolsOfOldEpochs) {
  go([&]() -> rt::Task<void> {
    Mon mon(2, 1, 2);
    std::map<epoch_t, int> flags;  // 1: the pool's, 2: the cluster's
    while (mon.newest() < 230)
      plain(mon, 1, [&](OSDMap::Incremental& i) {
        const int64_t pool = mon.now->get_pools().begin()->first;
        const int f = flags[i.epoch] = (i.epoch / 5) % 4;
        auto* n = i.get_new_pool(pool, mon.now->get_pg_pool(pool));
        if (f & 1) n->set_flag(pg_pool_t::FLAG_FULL);
        else n->unset_flag(pg_pool_t::FLAG_FULL);
        i.new_flags = f & 2 ? CEPH_OSDMAP_FULL : 0;
      });
    const int64_t pool = mon.now->get_pools().begin()->first;
    auto look = [&] {
      EXPECT_FALSE(OsdTest::was_full(*osd, 30, pool));
      EXPECT_FALSE(OsdTest::was_full(*osd, 231, pool));
      for (epoch_t e = 31; e <= 230; ++e) {
        EXPECT_EQ(OsdTest::was_full(*osd, e, pool), std::optional(flags[e] != 0)) << e;
        EXPECT_EQ(OsdTest::was_full(*osd, e, pool + 1), std::optional((flags[e] & 2) != 0)) << e;
        // (Sent while the pool was full: it comes again with the next map.)
        if (e < 229) EXPECT_EQ(OsdTest::next_may_run(*osd, pg(mon, 0), e), flags[e] != 0) << e;
      }
      EXPECT_FALSE(OsdTest::next_may_run(*osd, pg(mon, 0), 20)) << "it is not known: as if not full";
      // The monitors hear of all that are stored.
      auto& boots = static_cast<NoMon&>(*shared->mon).boots;
      boots.clear();
      OsdTest::boot(*osd);
      EXPECT_EQ(boots.size(), 1u);
      for (auto& sb : boots) {
        EXPECT_EQ(sb.get_oldest_map(), 31u);
        EXPECT_EQ(sb.get_newest_map(), 230u);
      }
    };
    co_await start_with(mon, 1);
    OsdTest::pgs_loaded(*osd);
    look();
    co_await stop();
    std::string err;
    EXPECT_EQ(co_await start(&err), 0) << err;
    EXPECT_EQ(OsdTest::decoded(*osd), 200u);
    look();
    OsdTest::stay(*osd, 0s);
    OsdTest::pgs_loaded(*osd);
    EXPECT_EQ(OsdTest::decoded(*osd), 1u);
    look();
    co_await stop();
  });
}

}  // namespace

// ---- a PG that a start cannot load (#241): the OSD stays down, and its maps stay as they are

class HeldMapsTest : public SharedMapsTest {
 protected:
  HeldMapsTest() { runs = true; }
  spg_t bad, good;
  // The next map, with only this: PGs on one OSD each, and what f adds. osd.0 and osd.1 may have served in it.
  void next(std::vector<std::pair<spg_t, int>> on = {}, std::function<void(OSDMap::Incremental&)> f = {}) {
    mon.step(0, [&](OSDMap::Incremental& i) {
      i.new_state.clear(), i.new_weight.clear(), i.new_up_thru.clear();
      i.new_up_client.clear(), i.new_up_cluster.clear(), i.new_hb_back_up.clear(), i.new_hb_front_up.clear();
      for (int o : {0, 1})
        if (mon.now->is_up(o)) i.new_up_thru[o] = i.epoch;
      for (auto& [pg, to] : on) {
        i.new_pg_upmap[pg.pgid] = mempool::osdmap::vector<int32_t>{to};
        i.new_primary_temp[pg.pgid] = to;
      }
      if (f) f(i);
    });
  }
  static void up(OSDMap::Incremental& i, int o) {
    entity_addr_t a;
    a.parse(("v2:127.0.0.1:" + std::to_string(2 + o) + "/1").c_str());  // (not ours: we are up in no map)
    i.new_up_client[o] = i.new_up_cluster[o] = i.new_hb_back_up[o] = i.new_hb_front_up[o] = entity_addrvec_t(a);
    i.new_weight[o] = CEPH_OSD_IN;
    i.new_xinfo[o].features = CEPH_FEATURES_ALL;
  }
  rt::Task<void> starts() {
    std::string err;
    EXPECT_EQ(co_await start_with(mon, &err), 0) << err;
    osd->run(nullptr);
  }
  bool clean(spg_t pg) { return osd->find_pg(pg) && osd->find_pg(pg)->ps().is_clean(); }
  static hobject_t meta(spg_t pg) { return pg.make_pgmeta_oid().hobj; }
  rt::Task<void> info(spg_t pg, ceph::bufferlist v) {
    store::Txn t;
    t.omap_setkeys(meta(pg), {{std::string(info_key), std::move(v)}});
    EXPECT_EQ(co_await OsdTest::store(*osd).commit(std::move(t)), 0);
  }
  ceph::bufferlist info(spg_t pg) {
    ceph::bufferlist v;
    const auto on = OsdTest::store(*osd).lookup(meta(pg));
    EXPECT_TRUE(on && OsdTest::store(*osd).omap_get(*on, info_key, &v));
    return v;
  }
  epoch_t stored() {  // the newest
    epoch_t e = 0;
    for (auto& v : {OsdTest::maps(*osd).incrementals(), OsdTest::maps(*osd).fulls()})
      if (!v.empty()) e = std::max(e, v.back());
    return e;
  }
  // Two PGs in two pools, clean, on osd.0. Then the info of one is damaged, and the OSD stops. Returns what it was.
  rt::Task<ceph::bufferlist> two_pgs() {
    const int64_t pool = mon.now->get_pools().begin()->first;
    bad = spg_t(pg_t(0, pool)), good = spg_t(pg_t(0, pool + 1));
    next({}, [&](OSDMap::Incremental& i) {
      for (int o : {0, 1}) up(i, o);
      pg_pool_t p = *mon.now->get_pg_pool(pool);
      p.size = p.min_size = 1;
      p.last_change = i.epoch;
      i.new_pools[pool] = i.new_pools[pool + 1] = p;
      i.new_pool_names[pool + 1] = "other";
      i.new_pool_max = pool + 1;
    });
    next({{bad, 0}, {good, 0}});
    co_await starts();
    EXPECT_TRUE(co_await reaches(mon.newest()));
    const epoch_t e = mon.newest();
    for (spg_t pg : {bad, good}) {
      pg_history_t h(e, utime_t());
      h.same_interval_since = h.same_up_since = h.same_primary_since = e;
      OsdTest::event(*osd, pg, std::make_shared<PGPeeringEvent>(e, e, NullEvt(), true, new PGCreateInfo(pg, e, h, PastIntervals(), false)));
    }
    EXPECT_TRUE(co_await until([&] { return clean(bad) && clean(good); }));
    co_await r.sleep_for(50ms);
    auto was = info(bad);
    ceph::bufferlist b;
    b.append("bad");
    co_await info(bad, b);
    co_await end();
    co_return was;
  }
};

// While the OSD is down osd.1 alone has the PG, and may have taken writes. Then it dies, and several hundred maps come.
// Once the PG is put right the OSD must know that: the PG waits for osd.1. In one start that runs all the time, and in
// several; the monitors' messages get lost, and their sessions.
TEST_F(HeldMapsTest, NoIntervalIsMissingOnceThePgIsPutRight) {
  go([&]() -> rt::Task<void> {
    for (int starts_ : {1, 3}) {
      SCOPED_TRACE(starts_);
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
      mon = Mon();
      const auto was = co_await two_pgs();
      const epoch_t had = mon.newest();
      epoch_t from = 0, to = 0;
      for (int k = 0; k < starts_; ++k) {
        co_await starts();
        EXPECT_TRUE(co_await until([&] { return !OsdTest::not_loaded(*osd).loading(); }));
        EXPECT_TRUE(osd->find_pg(good));
        EXPECT_FALSE(osd->find_pg(bad));
        if (k == 0) {
          next({{bad, 1}});
          from = mon.newest();
          for (int i = 0; i < 5; ++i) next();
          to = mon.newest();
          next({{bad, 0}}, [](OSDMap::Incremental& i) { i.new_state[1] = CEPH_OSD_UP; });
          sim->check();
        }
        for (int i = 0; i < 300; ++i) {
          next();
          if (i % 50 == 20) sim->lose = 1;
          if (i % 50 == 40) sim->reset();
          if (i % 7 == 0) sim->check(), co_await r.sleep_for(1ms);
        }
        sim->check();
        EXPECT_TRUE(co_await until([&] { return OsdTest::ahead(*osd) == mon.newest(); })) << OsdTest::ahead(*osd) << " of " << mon.newest();
        EXPECT_EQ(osd->epoch(), had);
        EXPECT_EQ(stored(), had);
        EXPECT_EQ(osd->find_pg(good)->get_osdmap_epoch(), had);
        EXPECT_FALSE(OsdTest::may_boot(*osd));
        EXPECT_TRUE(shared->not_loaded.has(bad));
        if (k == starts_ - 1) co_await info(bad, was);
        co_await end();
      }
      co_await starts();
      EXPECT_TRUE(co_await reaches(mon.newest(), 10s));
      EXPECT_TRUE(OsdTest::may_boot(*osd));
      EXPECT_TRUE(co_await until([&] { return clean(good); }));
      PG* pg = osd->find_pg(bad);
      EXPECT_TRUE(pg);
      if (!pg) co_return;
      std::set<std::pair<epoch_t, epoch_t>> others;
      pg->ps().get_past_intervals().iterate_mayberw_back_to(0, [&](epoch_t a, const std::set<pg_shard_t>& acting) {
        if (acting.contains(pg_shard_t(1))) others.emplace(a, acting.size());
      });
      EXPECT_EQ(others, (std::set<std::pair<epoch_t, epoch_t>>{{from, 1}})) << from << ".." << to;
      EXPECT_TRUE(co_await until([&] { return pg->ps().get_state() & PG_STATE_DOWN; }))
          << pg_state_string(pg->ps().get_state()) << " " << pg->ps().get_current_state();
      co_await end();
      if (HasFailure()) co_return;
    }
  });
}

// Its pool is deleted meanwhile: the OSD goes on by itself, through every map since, for the PG that it has. Also if
// one of the incrementals before that cannot be read, however often it is sent; and if the newest full map, which is
// asked for then, comes twice: the second one is no reason to leave out what is before it.
TEST_F(HeldMapsTest, GoesOnOnceThePoolIsDeleted) {
  go([&]() -> rt::Task<void> {
   for (auto [unreadable, twice] : {std::pair(false, false), {true, false}, {false, true}}) {
    SCOPED_TRACE(std::to_string(unreadable) + std::to_string(twice));
    EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts), 0);
    mon = Mon();
    co_await two_pgs();
    const epoch_t had = mon.newest(), one = unreadable ? had + 30 : 0;
    co_await starts();
    for (int i = 0; i < 90; ++i) next();
    if (one) mon.incs.at(one) = damaged_bytes(mon.incs.at(one));
    next({}, [&](OSDMap::Incremental& i) { i.old_pools.insert(bad.pool()); });
    const epoch_t deleted = mon.newest();
    for (int i = 0; i < 10; ++i) next();
    sim->lose = 1;
    if (twice) for (int i = 0; i < 2; ++i) OsdTest::message(*osd, mon.message(mon.newest(), mon.newest(), 0, 0));
    else sim->check();
    EXPECT_TRUE(co_await reaches(mon.newest(), 10s)) << osd->epoch();
    EXPECT_TRUE(co_await until([&] { return !shared->not_loaded.has(bad) && OsdTest::may_boot(*osd); }));
    EXPECT_EQ(OsdTest::ahead(*osd), 0u);
    EXPECT_EQ(osd->find_pg(good)->get_osdmap_epoch(), mon.newest());
    EXPECT_TRUE(co_await until([&] { return !OsdTest::store(*osd).lookup(meta(bad)); }));
    const auto incs = OsdTest::maps(*osd).incrementals(), fulls = OsdTest::maps(*osd).fulls();
    for (epoch_t e = had + 1; e <= mon.newest(); ++e) {
      const auto& in = e == one ? fulls : incs;
      EXPECT_TRUE(std::binary_search(in.begin(), in.end(), e)) << e;
    }
    EXPECT_GT(mon.newest(), deleted);
    next();
    sim->check();
    EXPECT_TRUE(co_await reaches(mon.newest()));
    co_await end();
    if (HasFailure()) co_return;
   }
  });
}

// Maps come to core 0 before another core has found such a PG: none is stored, or shown, until all have loaded theirs.
// If the newest stored map is damaged, it is fetched before any core looks at its PGs: with its message, but no more.
TEST_F(HeldMapsTest, NoMapIsTakenBeforeAllCoresHaveTheirPgs) {
  go([&]() -> rt::Task<void> {
    for (auto [damaged, torn] : {std::pair(true, false), {false, false}, {true, true}, {false, true}}) {
      SCOPED_TRACE(std::to_string(damaged) + (torn ? " and a damaged map" : ""));
      EXPECT_EQ(co_await store::Store::mkfs(file.path(), size, opts, 2), 0);
      mon = Mon();
      mon.steps(20);
      auto cfg = config();
      std::unique_ptr<Osd> second;
      auto mounts = [&]() -> rt::Task<void> {
        shared = std::make_unique<OsdShared>(g_ctx.get(), cfg, 2);
        auto s = std::make_unique<SimMon>(mon, cfg, r);
        sim = s.get();
        shared->mon = std::move(s);
        osd = std::make_unique<Osd>(*shared, 0, r), second = std::make_unique<Osd>(*shared, 1, r);
        shared->shards[0] = osd.get(), shared->shards[1] = second.get();
        for (Osd* o : {osd.get(), second.get()}) {
          std::string err;
          EXPECT_EQ(co_await o->mount(&err), 0) << err;
          if (o != osd.get()) o->set_maps(osd->maps());
          o->start();
        }
        sim->osd = osd.get();
      };
      auto ends_ = [&]() -> rt::Task<void> {
        co_await second->stop();
        co_await r.sleep_for(20ms);
        others.push_back(std::move(second));
        co_await end();
      };
      co_await mounts();
      osd->run(nullptr), second->run(nullptr);
      EXPECT_TRUE(co_await reaches(mon.newest()));
      sim->step(5);  // (the first is stored in full, these as incrementals)
      EXPECT_TRUE(co_await reaches(mon.newest()));
      if (damaged) {
        pg_t p(0, mon.now->get_pools().begin()->first);
        while (shared->shard_of(p) != 1) p.set_ps(p.ps() + 1);
        store::Txn t;
        t.create_collection(coll_t(spg_t(p)), 0);
        EXPECT_EQ(co_await OsdTest::store(*second).commit(std::move(t)), 0);
      }
      epoch_t had = mon.newest();
      if (torn) {
        store::Txn t;
        ceph::bufferlist b;
        b.append("nonsense");
        t.omap_setkeys(own("nvosd_osdmap_dir"), {{"i" + key(had), b}});
        EXPECT_EQ(co_await OsdTest::store(*osd).commit(std::move(t)), 0);
      }
      co_await ends_();
      co_await mounts();
      if (torn) {
        EXPECT_EQ(osd->epoch(), had - 1);
        mon.steps(400);
        std::string err;
        EXPECT_EQ(co_await osd->refetch_maps(&err), 0) << err;
        co_await r.sleep_for(100ms);
        EXPECT_GE(osd->epoch(), had);
        EXPECT_LT(osd->epoch(), had + sim->message_max);
        had = osd->epoch();
      }
      osd->run(nullptr);
      sim->step(10);
      co_await r.sleep_for(100ms);
      EXPECT_EQ(osd->epoch(), had);
      EXPECT_FALSE(OsdTest::may_boot(*osd));
      second->run(nullptr);
      if (damaged) {
        EXPECT_TRUE(co_await until([&] { return OsdTest::ahead(*osd) == mon.newest(); }));
        EXPECT_EQ(osd->epoch(), had);
      } else {
        EXPECT_TRUE(co_await reaches(mon.newest()));
      }
      EXPECT_EQ(OsdTest::may_boot(*osd), !damaged);
      co_await ends_();
      if (HasFailure()) co_return;
    }
  });
}

// What is only looked at: as build() makes it, over gaps too; from nothing; and not at all if it cannot be read.
TEST(MapBuilder, FollowsWhatItIsSent) {
  Mon mon;
  mon.steps(30);
  auto at = [&](epoch_t e) {
    auto m = std::make_shared<OSDMap>();
    ceph::bufferlist b = mon.fulls.at(e);
    m->decode(b);
    return m;
  };
  auto gets = [&](StoredMapRef prev, const MapBuilder::Maps& fulls, const MapBuilder::Maps& incs) -> epoch_t {
    const auto m = MapBuilder::follow(prev, fulls, incs);
    if (m) EXPECT_EQ(Mon::again(*m), mon.truth(m->get_epoch()));
    return m ? m->get_epoch() : 0;
  };
  const auto ten = at(10);
  const std::string was = Mon::again(*ten);
  EXPECT_EQ(gets(ten, {}, mon.some(mon.incs, 11, 31)), 31u);
  EXPECT_EQ(gets(ten, {}, mon.some(mon.incs, 5, 12)), 12u);  // some again
  EXPECT_EQ(gets(ten, {}, mon.some(mon.incs, 5, 10)), 0u);
  EXPECT_EQ(gets(ten, {}, mon.some(mon.incs, 12, 31)), 0u);  // one is missing
  EXPECT_EQ(gets(ten, mon.some(mon.fulls, 20, 20), mon.some(mon.incs, 21, 31)), 31u);  // trimmed
  EXPECT_EQ(gets(ten, mon.some(mon.fulls, 20, 20), mon.some(mon.incs, 12, 31)), 0u);
  EXPECT_EQ(gets(ten, mon.some(mon.fulls, 5, 5), {}), 0u);
  EXPECT_EQ(gets(nullptr, mon.some(mon.fulls, 31, 31), {}), 31u);
  EXPECT_EQ(gets(nullptr, {}, mon.some(mon.incs, 2, 31)), 0u);
  EXPECT_EQ(gets(ten, {}, {}), 0u);
  auto bad = mon.some(mon.incs, 11, 31);
  bad[15] = damaged_bytes(bad[15]);
  EXPECT_LT(gets(ten, {}, bad), 15u);
  EXPECT_EQ(Mon::again(*ten), was);
}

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
