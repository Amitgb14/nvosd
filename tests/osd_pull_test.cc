// Which OSD a missing object is pulled from (osd/pull.h), with Ceph's own
// record of who has it.
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/MissingLoc.h"
#include "osd/pull.h"
#include "rt/reactor.h"

using namespace nvosd;
using namespace nvosd::osd;

namespace {

const pg_shard_t P(0), A(1), B(2), C(3);  // the primary, which misses it, and others

struct Readable : IsPGReadablePredicate {
  bool operator()(const std::set<pg_shard_t>& have) const override { return have.count(P); }
};
struct Recoverable : IsPGRecoverablePredicate {
  bool operator()(const std::set<pg_shard_t>& have) const override { return !have.empty(); }
};

// A PG whose primary misses one object. drop() does what
// PeeringState::force_object_missing does.
struct Pg : MissingLoc::MappingInfo, DoutPrefixProvider {
  explicit Pg(std::set<pg_shard_t> others) : acting(others) {
    acting.insert(P);
    info.last_update = need;
    info.last_backfill = hobject_t::get_max();
    missing.add(oid, need, eversion_t(), false);
    for (auto& s : others) {
      peer_info[s] = info;
      peer_missing[s];
    }
    loc.set_backend_predicates(new Readable, new Recoverable);
    rebuild();
  }
  void rebuild() { loc.rebuild(oid, P, acting, info, missing, peer_missing, peer_info); }
  void drop(pg_shard_t s) {
    peer_missing[s].add(oid, need, eversion_t(), false);
    rebuild();
  }

  const std::set<pg_shard_t>& get_upset() const override { return acting; }
  bool is_ec_pg() const override { return false; }
  int get_pg_size() const override { return acting.size(); }
  std::ostream& gen_prefix(std::ostream& o) const override { return o; }
  CephContext* get_cct() const override { return cct.get(); }
  unsigned get_subsys() const override { return ceph_subsys_osd; }

  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  const hobject_t oid{object_t("a"), "", CEPH_NOSNAP, 7, 1, ""};
  const eversion_t need{5, 9};
  std::set<pg_shard_t> acting;
  pg_info_t info;
  pg_missing_t missing;
  std::map<pg_shard_t, pg_missing_t> peer_missing;
  std::map<pg_shard_t, pg_info_t> peer_info;
  MissingLoc loc{spg_t(pg_t(1, 1)), this, this, cct.get()};
};

struct Outcome {
  PullResult result;
  std::vector<pg_shard_t> asked;
};

// Pull with answer(shard) for each question, which first lets others run.
template <typename Answer>
Outcome pull(Pg& pg, Answer answer) {
  Outcome out{PullResult::kCancelled, {}};
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    out.result = co_await pull_from_any(
        P, [&] { return pg.loc.get_locations(pg.oid); },
        [&](pg_shard_t s) -> rt::Task<PullResult> {
          out.asked.push_back(s);
          co_await r.sleep_for(std::chrono::milliseconds(1));
          co_return answer(s);
        },
        [&](pg_shard_t s) { pg.drop(s); });
  });
  r.run();
  return out;
}
using Shards = std::vector<pg_shard_t>;

TEST(Pull, FirstSourceHasIt) {
  Pg pg({A, B});
  auto o = pull(pg, [](pg_shard_t) { return PullResult::kGot; });
  EXPECT_EQ(o.result, PullResult::kGot);
  EXPECT_EQ(o.asked, Shards({A}));
  EXPECT_FALSE(pg.peer_missing[A].is_missing(pg.oid));
}

// The source lacks the object: it is dropped, the next is asked.
TEST(Pull, SourceLacksTheObject) {
  Pg pg({A, B, C});
  auto o = pull(pg, [&](pg_shard_t s) {
    EXPECT_FALSE(pg.loc.is_unfound(pg.oid));  // somebody is left to ask
    return s == C ? PullResult::kGot : PullResult::kNoCopy;
  });
  EXPECT_EQ(o.result, PullResult::kGot);
  EXPECT_EQ(o.asked, Shards({A, B, C}));
  EXPECT_FALSE(pg.loc.is_unfound(pg.oid));
  EXPECT_EQ(pg.loc.get_locations(pg.oid), std::set<pg_shard_t>({C}));
  // They get a copy later.
  EXPECT_TRUE(pg.peer_missing[A].is_missing(pg.oid));
  EXPECT_TRUE(pg.peer_missing[B].is_missing(pg.oid));
  // Asked again (this copy was lost on the way, say): not those two.
  EXPECT_EQ(pull(pg, [](pg_shard_t) { return PullResult::kGot; }).asked, Shards({C}));
}

TEST(Pull, UnfoundOnlyWhenNobodyIsLeft) {
  Pg pg({A, B});
  auto o = pull(pg, [&](pg_shard_t) {
    EXPECT_FALSE(pg.loc.is_unfound(pg.oid));
    return PullResult::kNoCopy;
  });
  EXPECT_EQ(o.result, PullResult::kNoCopy);
  EXPECT_EQ(o.asked, Shards({A, B}));
  EXPECT_TRUE(pg.loc.is_unfound(pg.oid));
  EXPECT_EQ(pg.loc.num_unfound(), 1u);
  // Nobody to ask now.
  EXPECT_TRUE(pull(pg, [](pg_shard_t) { return PullResult::kGot; }).asked.empty());
}

TEST(Pull, OnlySourceLacksIt) {
  Pg pg({A});
  EXPECT_EQ(pull(pg, [](pg_shard_t) { return PullResult::kNoCopy; }).result, PullResult::kNoCopy);
  EXPECT_TRUE(pg.loc.is_unfound(pg.oid));
}

// The interval changed during a question: no source is dropped for it.
TEST(Pull, CancelledDropsNobody) {
  Pg pg({A, B});
  auto o = pull(pg, [](pg_shard_t) { return PullResult::kCancelled; });
  EXPECT_EQ(o.result, PullResult::kCancelled);
  EXPECT_EQ(o.asked, Shards({A}));
  EXPECT_EQ(pg.loc.get_locations(pg.oid), std::set<pg_shard_t>({A, B}));
}

// An OSD that has the object is found while the last one we know is asked.
TEST(Pull, SourceFoundMeanwhile) {
  Pg pg({A});
  auto o = pull(pg, [&](pg_shard_t s) {
    if (s == C) return PullResult::kGot;
    pg.peer_info[C] = pg.info;
    pg.peer_missing[C];
    pg.loc.add_location(pg.oid, C);
    return PullResult::kNoCopy;
  });
  EXPECT_EQ(o.result, PullResult::kGot);
  EXPECT_EQ(o.asked, Shards({A, C}));
}

// And one goes away before it is asked.
TEST(Pull, SourceGoneMeanwhile) {
  Pg pg({A, B});
  auto o = pull(pg, [&](pg_shard_t) {
    pg.peer_missing.erase(B);  // (the acting set stays: else a new interval)
    return PullResult::kNoCopy;
  });
  EXPECT_EQ(o.result, PullResult::kNoCopy);
  EXPECT_EQ(o.asked, Shards({A}));
}

// Never ourselves, and nobody twice, whatever the sources say.
TEST(Pull, EndsWithSourcesThatStay) {
  rt::Reactor r(rt::ReactorOptions{});
  int asked = 0, dropped = 0;
  rt::spawn_fn([&]() -> rt::Task<void> {
    auto res = co_await pull_from_any(
        P, [] { return std::set<pg_shard_t>{P, A, B}; },
        [&](pg_shard_t s) -> rt::Task<PullResult> {
          EXPECT_NE(s, P);
          ++asked;
          co_return PullResult::kNoCopy;
        },
        [&](pg_shard_t) { ++dropped; });
    EXPECT_EQ(res, PullResult::kNoCopy);
  });
  r.run();
  EXPECT_EQ(asked, 2);
  EXPECT_EQ(dropped, 2);
}

}  // namespace
