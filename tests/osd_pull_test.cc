// Which OSD a missing object is pulled from, and when again (osd/pull.h), with
// Ceph's own record of who has it.
#include <gtest/gtest.h>

#include <functional>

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

// A source that cannot read its copy: the next one is asked, and it stays a
// source.
TEST(Pull, ReadErrorThenAnotherSource) {
  Pg pg({A, B});
  auto o = pull(pg, [](pg_shard_t s) { return s == A ? PullResult::kReadError : PullResult::kGot; });
  EXPECT_EQ(o.result, PullResult::kGot);
  EXPECT_EQ(o.asked, Shards({A, B}));
  EXPECT_FALSE(pg.peer_missing[A].is_missing(pg.oid));
}

// One lacks the object, one cannot read it, in either order: not unfound.
TEST(Pull, ReadErrorAndNoCopy) {
  for (pg_shard_t bad : {A, B}) {
    Pg pg({A, B});
    auto o = pull(pg, [&](pg_shard_t s) {
      return s == bad ? PullResult::kReadError : PullResult::kNoCopy;
    });
    EXPECT_EQ(o.result, PullResult::kReadError);
    EXPECT_EQ(o.asked, Shards({A, B}));
    EXPECT_FALSE(pg.loc.is_unfound(pg.oid));
    EXPECT_EQ(pg.loc.get_locations(pg.oid), std::set<pg_shard_t>({bad}));
  }
}

// Recovery of the PG's object as PG::recovery_loop does it. answer(shard, n):
// to the n-th question of all.
struct Recovery {
  bool finished = false;
  int asked = 0, pauses = 0;
};
template <typename Answer>
Recovery recover(Pg& pg, Answer answer, std::function<bool()> live = [] { return true; },
                 std::function<void()> paused = [] {}) {
  Recovery out;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    out.finished = co_await recover_in_rounds(
        [&] {
          std::vector<hobject_t> v;
          if (pg.missing.is_missing(pg.oid) && !pg.loc.is_unfound(pg.oid)) v.push_back(pg.oid);
          return v;
        },
        [&](const std::vector<hobject_t>& v) -> rt::Task<size_t> {
          EXPECT_EQ(v.size(), 1u);
          auto res = co_await pull_from_any(
              P, [&] { return pg.loc.get_locations(pg.oid); },
              [&](pg_shard_t s) -> rt::Task<PullResult> { co_return answer(s, ++out.asked); },
              [&](pg_shard_t s) { pg.drop(s); });
          if (res != PullResult::kGot) co_return 0;
          pg.missing.got(pg.oid, pg.need);
          co_return 1;
        },
        [&]() -> rt::Task<void> {
          ++out.pauses;
          paused();
          co_await r.sleep_for(std::chrono::milliseconds(1));
        },
        live);
  });
  r.run();
  return out;
}

// The only source fails once and then answers: asked again after a pause.
TEST(Recover, ReadErrorThatPasses) {
  Pg pg({A});
  auto o = recover(pg, [](pg_shard_t, int n) {
    return n == 1 ? PullResult::kReadError : PullResult::kGot;
  });
  EXPECT_TRUE(o.finished);
  EXPECT_EQ(o.asked, 2);
  EXPECT_EQ(o.pauses, 1);
  EXPECT_FALSE(pg.missing.is_missing(pg.oid));
}

// The one that lacks the object is not asked again, the other is.
TEST(Recover, OnlyTheReadErrorIsAskedAgain) {
  Pg pg({A, B});
  std::vector<pg_shard_t> asked;
  auto o = recover(pg, [&](pg_shard_t s, int n) {
    asked.push_back(s);
    return s == A ? PullResult::kNoCopy : n < 4 ? PullResult::kReadError : PullResult::kGot;
  });
  EXPECT_TRUE(o.finished);
  EXPECT_EQ(asked, Shards({A, B, B, B}));
  EXPECT_EQ(o.pauses, 2);
}

// Unfound: ends at once, with the object still missing.
TEST(Recover, UnfoundEndsWithoutAPause) {
  Pg pg({A, B});
  auto o = recover(pg, [](pg_shard_t, int) { return PullResult::kNoCopy; });
  EXPECT_TRUE(o.finished);
  EXPECT_EQ(o.asked, 2);
  EXPECT_EQ(o.pauses, 0);
  EXPECT_TRUE(pg.missing.is_missing(pg.oid));
  EXPECT_TRUE(pg.loc.is_unfound(pg.oid));
  // Another OSD turns out to have it: recovery, started again, asks that one.
  pg.peer_info[C] = pg.info;
  pg.peer_missing[C];
  pg.loc.add_location(pg.oid, C);
  EXPECT_EQ(recover(pg, [](pg_shard_t s, int) {
              EXPECT_EQ(s, C);
              return PullResult::kGot;
            }).asked, 1);
  EXPECT_FALSE(pg.missing.is_missing(pg.oid));
}

TEST(Recover, NothingToDo) {
  Pg pg({A});
  pg.missing.got(pg.oid, pg.need);
  auto o = recover(pg, [](pg_shard_t, int) { return PullResult::kGot; });
  EXPECT_TRUE(o.finished);
  EXPECT_EQ(o.asked, 0);
}

// The interval changes, or the PG goes: during a question, and in a pause.
TEST(Recover, StopsWhenThePgChanges) {
  for (bool in_pause : {false, true}) {
    Pg pg({A});
    bool live = true;
    auto o = recover(
        pg,
        [&](pg_shard_t, int) {
          live = in_pause;
          return PullResult::kReadError;
        },
        [&] { return live; }, [&] { live = false; });
    EXPECT_FALSE(o.finished);
    EXPECT_EQ(o.asked, 1);
    EXPECT_EQ(o.pauses, in_pause ? 1 : 0);
  }
}

// A read error is logged once, and again after the copy was good.
TEST(ReadErrors, OncePerErrorOfACopy) {
  const hobject_t head{object_t("a"), "", CEPH_NOSNAP, 7, 1, ""};
  hobject_t clone = head, other = head;
  clone.snap = 4;
  other.oid.name = "b";
  ReadErrors e;
  for (auto& o : {head, clone, other})
    for (int osd : {0, 1}) {
      EXPECT_TRUE(e.is_new(o, osd));
      EXPECT_FALSE(e.is_new(o, osd));
    }
  e.repaired(head, 1);  // that copy only
  e.repaired(head, 5);
  EXPECT_FALSE(e.is_new(head, 0));
  EXPECT_FALSE(e.is_new(clone, 1));
  EXPECT_TRUE(e.is_new(head, 1));
  e.recovered(head);  // clones too, on every OSD; no other object
  EXPECT_FALSE(e.is_new(other, 0));
  for (auto& o : {head, clone})
    for (int osd : {0, 1}) EXPECT_TRUE(e.is_new(o, osd));
  e.clear();
  EXPECT_TRUE(e.is_new(other, 0));
}

}  // namespace
