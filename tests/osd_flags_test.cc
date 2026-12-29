// What the cluster flags allow (osd/map_flags.h), what a client says about the use of data
// (osd/cache_hint.h), and the gate at which recovery and
// backfill wait. All of them in an Osd of its own: osd_quiet_test.cc.
#include <gtest/gtest.h>

#include <set>
#include <vector>

#include "osd/backfill.h"
#include "osd/cache_hint.h"
#include "osd/map_flags.h"
#include "osd/pull.h"
#include "rt/reactor.h"

using namespace nvosd;
using namespace nvosd::osd;
using namespace std::chrono_literals;

namespace {

constexpr uint32_t kAll[] = {CEPH_OSDMAP_NORECOVER, CEPH_OSDMAP_NOBACKFILL,   CEPH_OSDMAP_NOREBALANCE,
                             CEPH_OSDMAP_NOSCRUB,   CEPH_OSDMAP_NODEEP_SCRUB, CEPH_OSDMAP_NOSNAPTRIM,
                             CEPH_OSDMAP_NOOUT};

// Every set of an op's flags: as BlueStore::_do_read(), with bluestore_default_buffered_read.
TEST(CacheHint, EveryCombination) {
  for (uint32_t f = 0; f < 0x200; ++f) {
    const bool will = f & CEPH_OSD_OP_FLAG_FADVISE_WILLNEED, dont = f & CEPH_OSD_OP_FLAG_FADVISE_DONTNEED,
               once = f & CEPH_OSD_OP_FLAG_FADVISE_NOCACHE;
    EXPECT_EQ(keep_in_cache(f), will || (!dont && !once)) << f;
  }
  EXPECT_TRUE(keep_in_cache(0));
  EXPECT_TRUE(keep_in_cache(CEPH_OSD_OP_FLAG_FADVISE_RANDOM | CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL));
  EXPECT_FALSE(keep_in_cache(CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL | CEPH_OSD_OP_FLAG_FADVISE_DONTNEED));
  EXPECT_FALSE(keep_in_cache(CEPH_OSD_OP_FLAG_FADVISE_NOCACHE));
}

// Every set of flags, of the map and of the pool.
TEST(MapFlags, EveryCombination) {
  for (unsigned bits = 0; bits < 1u << std::size(kAll); ++bits) {
    uint32_t map = 0;
    for (size_t i = 0; i < std::size(kAll); ++i)
      if (bits >> i & 1) map |= kAll[i];
    auto set = [&](uint32_t f) { return (map & f) != 0; };
    SCOPED_TRACE(map);
    EXPECT_EQ(may_recover(map), !set(CEPH_OSDMAP_NORECOVER));
    EXPECT_EQ(may_trim(map), !set(CEPH_OSDMAP_NOSNAPTRIM));
    const bool any = !set(CEPH_OSDMAP_NORECOVER) && !set(CEPH_OSDMAP_NOBACKFILL);  // norecover: both, as in Ceph
    EXPECT_EQ(may_backfill(map, true), any);
    EXPECT_EQ(may_backfill(map, false), any && !set(CEPH_OSDMAP_NOREBALANCE));
    for (uint64_t pool : {uint64_t(0), uint64_t(pg_pool_t::FLAG_NOSCRUB), uint64_t(pg_pool_t::FLAG_NODEEP_SCRUB),
                          uint64_t(pg_pool_t::FLAG_NOSCRUB | pg_pool_t::FLAG_NODEEP_SCRUB)}) {
      const bool shallow = !set(CEPH_OSDMAP_NOSCRUB) && !(pool & pg_pool_t::FLAG_NOSCRUB);
      const bool deep = !set(CEPH_OSDMAP_NODEEP_SCRUB) && !(pool & pg_pool_t::FLAG_NODEEP_SCRUB);
      EXPECT_EQ(may_scrub(map, pool, false), shallow);
      EXPECT_EQ(may_scrub(map, pool, true), deep);  // (noscrub is for shallow ones alone)
      for (bool deep_due : {false, true})
        for (bool shallow_due : {false, true}) {
          // A deep one that may not run does not keep a shallow one from it.
          std::optional<bool> want;
          if (deep_due && deep) want = true;
          else if (shallow_due && shallow) want = false;
          EXPECT_EQ(scrub_to_start(map, pool, deep_due, shallow_due), want) << deep_due << shallow_due;
        }
    }
  }
}

// ---- the gate

struct Quiet {
  uint32_t flags = 0;
  bool live = true;
  Gate gate;
  void map(uint32_t f) {
    flags = f;
    gate.look_again();
  }
};

void run(std::function<rt::Task<void>(rt::Reactor&)> f) {
  rt::Reactor r(rt::ReactorOptions{});
  bool done = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await f(r);
    done = true;
  });
  r.run();
  EXPECT_TRUE(done);
}

// norecover in the middle of a recovery: the group on its way ends, no other begins, whatever
// maps come; unset, it goes on where it was, and each object is recovered once.
TEST(Gate, RecoveryHeldInTheMiddle) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    Quiet q;
    std::set<int> missing;
    for (int i = 0; i < 20; ++i) missing.insert(i);
    int recovered = 0;
    bool finished = false;
    auto live = [&] { return q.live; };
    rt::spawn_fn([&]() -> rt::Task<void> {
      finished = co_await recover_in_rounds(
          [&] { return std::vector<int>(missing.begin(), missing.end()); },
          [&](const std::vector<int>& v) -> rt::Task<size_t> {
            size_t n = 0;
            for (int i : v) {
              if (!co_await q.gate.pass([&] { return may_recover(q.flags); }, live)) break;
              co_await r.sleep_for(1ms);
              n += missing.erase(i);
              ++recovered;
            }
            co_return n;
          },
          [&]() -> rt::Task<void> { co_await r.sleep_for(1ms); }, live);
    });
    while (recovered < 5) co_await r.sleep_for(100us);
    q.map(CEPH_OSDMAP_NORECOVER);
    co_await r.sleep_for(5ms);
    const int held = recovered;
    EXPECT_LE(held, 6);
    for (int i = 0; i < 5; ++i) {
      q.map(CEPH_OSDMAP_NORECOVER | (i % 2 ? CEPH_OSDMAP_NOOUT : 0));
      co_await r.sleep_for(1ms);
    }
    EXPECT_EQ(recovered, held);
    EXPECT_FALSE(finished);
    q.map(0);
    q.map(CEPH_OSDMAP_NORECOVER);  // unset and set before it runs: the newest counts
    co_await r.sleep_for(5ms);
    EXPECT_EQ(recovered, held);
    q.map(0);
    while (!finished && recovered < 30) co_await r.sleep_for(1ms);
    EXPECT_TRUE(finished);
    EXPECT_EQ(recovered, 20);
  });
}

// An interval change, or the end of the PG, while it is held: it stops, and nobody touches the gate.
TEST(Gate, ThePgGoesWhileItIsHeld) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    auto q = std::make_unique<Quiet>();
    q->flags = CEPH_OSDMAP_NORECOVER;
    auto live = std::make_shared<bool>(true);
    int stopped = 0;
    for (int i = 0; i < 2; ++i)
      rt::spawn_fn([&, live]() -> rt::Task<void> {
        Quiet* g = q.get();
        if (!co_await g->gate.pass([g] { return may_recover(g->flags); }, [live] { return *live; })) ++stopped;
      });
    co_await r.sleep_for(2ms);
    EXPECT_EQ(stopped, 0);
    EXPECT_TRUE(q->gate.waited_at());
    *live = false;
    q->gate.look_again();
    q.reset();
    co_await r.sleep_for(2ms);
    EXPECT_EQ(stopped, 2);
  });
}

// norebalance: a PG that becomes degraded while it is held goes on.
TEST(Gate, DegradedMeanwhile) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    Quiet q;
    q.flags = CEPH_OSDMAP_NOREBALANCE;
    bool degraded = false, passed = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      passed = co_await q.gate.pass([&] { return may_backfill(q.flags, degraded); }, [] { return true; });
    });
    co_await r.sleep_for(1ms);
    EXPECT_FALSE(passed);
    degraded = true;
    q.map(CEPH_OSDMAP_NOREBALANCE);
    co_await r.sleep_for(1ms);
    EXPECT_TRUE(passed);
  });
}

}  // namespace
