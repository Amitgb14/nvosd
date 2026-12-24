// Which OSD a missing object is pulled from, and when again (osd/pull.h), with
// Ceph's own record of who has it. And the order of a backfill.
#include <gtest/gtest.h>

#include <algorithm>
#include <functional>
#include <random>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/MissingLoc.h"
#include "osd/backfill.h"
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

// We cannot store it: nobody else is asked for the same, and all stay sources.
TEST(Pull, NotStored) {
  Pg pg({A, B});
  auto o = pull(pg, [](pg_shard_t) { return PullResult::kNotStored; });
  EXPECT_EQ(o.result, PullResult::kNotStored);
  EXPECT_EQ(o.asked, Shards({A}));
  EXPECT_EQ(pg.loc.get_locations(pg.oid), std::set<pg_shard_t>({A, B}));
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

// One object among many that a replica cannot store: the others are recovered,
// that one is tried once more and then only after pauses.
TEST(Recover, OneThatCannotBeStored) {
  for (bool interval_change : {false, true}) {
    std::set<int> missing;
    for (int i = 0; i < 50; ++i) missing.insert(i);
    int tries = 0, pauses = 0;
    bool live = true, finished = false;
    rt::Reactor r(rt::ReactorOptions{});
    rt::spawn_fn([&]() -> rt::Task<void> {
      finished = co_await recover_in_rounds(
          [&] { return std::vector<int>(missing.begin(), missing.end()); },
          [&](const std::vector<int>& v) -> rt::Task<size_t> {
            size_t got = 0;
            for (int i : v) {
              if (i == 7 && ++tries < 5) continue;  // (the client made it smaller)
              got += missing.erase(i);
            }
            co_return got;
          },
          [&]() -> rt::Task<void> {
            EXPECT_EQ(missing, std::set<int>{7});
            if (++pauses == 2 && interval_change) live = false;
            co_await r.sleep_for(std::chrono::milliseconds(1));
          },
          [&] { return live; });
    });
    r.run();
    EXPECT_EQ(finished, !interval_change);
    EXPECT_EQ(tries, interval_change ? 3 : 5);
    EXPECT_EQ(pauses, interval_change ? 2 : 3);
    EXPECT_EQ(missing.size(), interval_change ? 1u : 0u);
  }
}

// ---- the order of a backfill (osd/backfill.h)

// Objects 0..n-1 in batches of 10, onto a target that does not take `bad`.
struct Backfill {
  explicit Backfill(int n) : n(n) {}
  int n;
  std::set<int> bad;
  std::set<int> stored;
  int at = 0, complete = 0;  // listed, and what the target was told it has
  int pauses = 0, pushes = 0, stop_at_push = -1;
  bool live = true, listing_fails = false, is_due = false;
  size_t max_behind = kMaxBehind, most_behind = 0, behind = 0;
  std::function<void()> paused = [] {};
  std::function<void(int)> on_push = [](int) {};

  bool run() {
    bool finished = false;
    rt::Reactor r(rt::ReactorOptions{});
    rt::spawn_fn([&]() -> rt::Task<void> {
      finished = co_await backfill_in_batches<int>(
          [&]() -> rt::Task<std::optional<BackfillBatch<int>>> {
            if (listing_fails && at) co_return std::nullopt;
            BackfillBatch<int> b;
            for (int end = std::min(n, at + 10); at < end; ++at) b.items.push_back(at);
            b.last = at == n;
            co_return b;
          },
          [&](std::vector<int> v) -> rt::Task<std::vector<int>> {
            std::vector<int> failed;
            for (int i : v) {
              if (++pushes == stop_at_push) live = false;
              on_push(i);
              co_await r.sleep_for(std::chrono::microseconds(1));
              if (!live || bad.count(i)) failed.push_back(i);
              else stored.insert(i);
            }
            most_behind = std::max(most_behind, failed.size());
            co_return failed;
          },
          [&] {
            for (int i = 0; i < at; ++i) EXPECT_TRUE(stored.count(i)) << i;
            complete = at;
          },
          [&] { return is_due; },
          [&](size_t n) -> rt::Task<void> {
            ++pauses;
            behind = n;
            paused();
            co_await r.sleep_for(std::chrono::microseconds(1));
          },
          [&] { return live; }, max_behind);
    });
    r.run();
    if (finished) {
      EXPECT_EQ(int(stored.size()), n);
    }
    return finished;
  }
};

TEST(BackfillOrder, Sizes) {
  for (int n : {0, 1, 9, 10, 11, 100}) {
    Backfill b(n);
    EXPECT_TRUE(b.run());
    EXPECT_EQ(b.pushes, n);
    EXPECT_EQ(b.pauses, 0);
    EXPECT_EQ(b.complete, n ? (n - 1) / 10 * 10 : 0);
  }
}

// In the first batch, and in the last: all the others are there before the
// first pause, and the target is told of nothing past the one it lacks.
TEST(BackfillOrder, OneThatCannotBeStored) {
  for (int bad : {13, 99}) {
    Backfill b(100);
    b.bad = {bad};
    b.paused = [&] {
      EXPECT_EQ(b.stored.size(), 99u);
      EXPECT_EQ(b.behind, 1u);  // also when it is from an earlier batch
      EXPECT_EQ(b.complete, bad / 10 * 10);
      EXPECT_EQ(b.pushes, 99 + b.pauses);  // no busy loop
      if (b.pauses == 3) b.bad.clear();
    };
    EXPECT_TRUE(b.run());
    EXPECT_EQ(b.pauses, 3);
  }
}

// It passes while there is more to do: no pause, and the rest is told of.
TEST(BackfillOrder, TriedAgainBetweenBatches) {
  Backfill b(100);
  b.bad = {3};
  b.is_due = true;
  b.on_push = [&](int i) {
    if (i == 35) b.bad.clear();
  };
  EXPECT_TRUE(b.run());
  EXPECT_EQ(b.pauses, 0);
  EXPECT_EQ(b.pushes, 103);  // after batches 2, 3 and 4
  EXPECT_EQ(b.complete, 90);
}

TEST(BackfillOrder, IntervalChange) {
  for (int at : {1, 5, 10, 11, 57, 100, 101, 102}) {  // the last two: tried again
    Backfill b(100);
    b.bad = {13};
    b.stop_at_push = at;
    EXPECT_FALSE(b.run()) << at;
    EXPECT_EQ(b.pushes >= at, true);
    EXPECT_LE(b.complete, 10);
  }
  Backfill p(100);  // in a pause
  p.bad = {13};
  p.paused = [&] { p.live = false; };
  EXPECT_FALSE(p.run());
  EXPECT_EQ(p.pushes, 100);
  Backfill l(100);  // no answer to a listing
  l.listing_fails = true;
  EXPECT_FALSE(l.run());
}

// A target (or a disk of ours) where nothing works: the list does not grow.
TEST(BackfillOrder, ManyThatCannotBeStored) {
  Backfill b(1000);
  for (int i = 0; i < 1000; ++i) b.bad.insert(i);
  b.max_behind = 25;
  b.paused = [&] {
    if (b.pauses == 4) b.bad.clear();
  };
  EXPECT_TRUE(b.run());
  EXPECT_LE(b.most_behind, 30u);
}

// ---- which writes a target gets, with the names a PG has: heads with clones

// Backfills objects with the given numbers of clones, `batch` listed at a time.
// The heads in `no` are refused at first. At every step each head is looked at:
// the target must get the writes to all that it has or was told it has, and to
// none of those that it lacks.
struct Clones {
  std::vector<int> clones;
  size_t batch;
  std::set<int> no;
  int ended_on_a_clone = 0;

  static hobject_t head(int i) { return {object_t("o"), "", CEPH_NOSNAP, uint32_t(i) << 8, 7, ""}; }

  rt::Task<void> run() {
    std::vector<hobject_t> ours{hobject_t(object_t(), "", CEPH_NOSNAP, 0, 7, "")};  // the PG's own
    for (size_t i = 0; i < clones.size(); ++i) {
      hobject_t o = head(i);
      for (int c = 1; c <= clones[i]; ++c) {
        o.snap = c;
        ours.push_back(o);
      }
      ours.push_back(head(i));
    }
    std::sort(ours.begin(), ours.end());
    std::set<hobject_t> refuse;
    for (int i : no) refuse.insert(head(i));

    BackfillReach reach;
    hobject_t told, done;  // last_backfill
    size_t at = 0;
    std::set<hobject_t> has;
    std::map<hobject_t, int> pushed;
    auto look = [&] {
      for (size_t i = 0; i < clones.size(); ++i) {
        const hobject_t h = head(i);
        const bool gets = reach.gets_writes(h, told);
        if (h <= told) {
          ASSERT_TRUE(has.count(h)) << h;
        }
        ASSERT_EQ(gets, has.count(h) > 0) << h << " told " << told << " batch " << batch;
      }
    };
    const bool finished = co_await backfill_in_batches<hobject_t>(
        [&]() -> rt::Task<std::optional<BackfillBatch<hobject_t>>> {
          std::vector<hobject_t> raw;
          while (raw.size() < batch && at < ours.size()) raw.push_back(ours[at++]);
          BackfillBatch<hobject_t> b;
          b.last = at == ours.size();
          if (!b.last && raw.back().snap != CEPH_NOSNAP) ++ended_on_a_clone;
          b.items = reach.listed(raw, done, b.last);
          if (!b.last) done = head_of(raw.back());
          look();
          co_return b;
        },
        [&](std::vector<hobject_t> v) -> rt::Task<std::vector<hobject_t>> {
          std::vector<hobject_t> failed;
          for (auto& h : v) {
            if (refuse.count(h)) {
              reach.sent(h);
              reach.refused(h);
              failed.push_back(h);
            } else {
              reach.sent(h);
              has.insert(h);
              ++pushed[h];
            }
            look();
          }
          co_return failed;
        },
        [&] {
          told = done;
          look();
        },
        [] { return false; },
        [&](size_t) -> rt::Task<void> {
          refuse.clear();
          co_return;
        },
        [] { return true; });
    EXPECT_TRUE(finished);
    EXPECT_EQ(pushed.size(), clones.size());
    for (auto& [h, n] : pushed) EXPECT_EQ(n, 1) << h;  // no head twice
    // A new object anywhere is sent by its writes now.
    EXPECT_TRUE(reach.gets_writes(head(clones.size() + 5), told));
  }
};

void in_a_reactor(std::function<rt::Task<void>()> f) {
  rt::Reactor r(rt::ReactorOptions{});
  bool done = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await f();
    done = true;
  });
  r.run();
  ASSERT_TRUE(done);
}

TEST(BackfillWrites, ListingsThatEndOnAClone) {
  in_a_reactor([]() -> rt::Task<void> {
    for (const std::vector<int>& clones : std::vector<std::vector<int>>{
             {0}, {1}, {100}, {0, 0, 0}, {1, 1, 1, 1}, {0, 100, 0}, {3, 0, 1, 7, 2}, {64, 64}, {63, 1, 63}})
      for (size_t batch : {1, 2, 3, 5, 63, 64, 65, 1000})
        for (int refused = -1; refused < int(clones.size()); ++refused) {
          Clones c{clones, batch, {}};
          if (refused >= 0) c.no = {refused};
          co_await c.run();
          if (::testing::Test::HasFailure()) co_return;
          if (batch == 1) {
            EXPECT_GE(c.ended_on_a_clone, *std::max_element(clones.begin(), clones.end()));
          }
        }
  });
}

TEST(BackfillWrites, AnyShape) {
  in_a_reactor([]() -> rt::Task<void> {
    std::mt19937 rng(11);
    int on_a_clone = 0;
    for (int round = 0; round < 500; ++round) {
      Clones c{{}, 1 + rng() % 20, {}};
      for (int n = 1 + rng() % 12; n > 0; --n) c.clones.push_back(rng() % 3 ? rng() % 4 : rng() % 40);
      for (size_t i = 0; i < c.clones.size(); ++i)
        if (rng() % 4 == 0) c.no.insert(i);
      co_await c.run();
      if (::testing::Test::HasFailure()) co_return;
      on_a_clone += c.ended_on_a_clone;
    }
    EXPECT_GT(on_a_clone, 500);
  });
}

// What the target was told it has counts first, whatever is in the way.
TEST(BackfillWrites, WhatItWasToldItHas) {
  BackfillReach r;
  std::vector<hobject_t> v{Clones::head(1), Clones::head(2), Clones::head(3)};
  std::sort(v.begin(), v.end());
  const auto a = v[0], b = v[1], c = v[2];
  EXPECT_FALSE(r.gets_writes(a, hobject_t()));  // nothing listed yet
  EXPECT_TRUE(r.gets_writes(a, a));             // from an earlier interval
  EXPECT_FALSE(r.gets_writes(b, a));
  EXPECT_EQ(r.listed({a, b}, hobject_t(), false).size(), 2u);
  EXPECT_FALSE(r.gets_writes(a, hobject_t()));
  EXPECT_TRUE(r.gets_writes(a, a));
  EXPECT_FALSE(r.gets_writes(c, a));  // not listed yet
  EXPECT_TRUE(r.listed({}, b, true).empty());
  EXPECT_TRUE(r.gets_writes(c, a));  // a new one
  EXPECT_FALSE(r.gets_writes(b, a));
}

// ---- after a refusal

TEST(Refusals, WaitLongerEachTime) {
  Refusals r;
  const auto a = Clones::head(1), b = Clones::head(2);
  auto now = Refusals::Clock::now();
  using std::chrono::seconds;
  EXPECT_FALSE(r.wait(a, 1, now));
  for (int s : {30, 60, 120, 240, 480, 480, 480}) {
    r.refused(a, 1, now, false);
    EXPECT_TRUE(r.wait(a, 1, now));
    EXPECT_TRUE(r.wait(a, 1, now + seconds(s) - std::chrono::milliseconds(1)));
    EXPECT_FALSE(r.wait(a, 1, now + seconds(s)));
    now += seconds(s);
  }
  r.refused(a, 1, now, false);
  r.refused(a, 2, now, false);
  r.refused(b, 1, now, false);
  EXPECT_FALSE(r.wait(b, 2, now));  // each OSD, each object by itself
  r.changed(a);                     // a write: at once, and from the start
  EXPECT_FALSE(r.wait(a, 1, now));
  EXPECT_FALSE(r.wait(a, 2, now));
  EXPECT_TRUE(r.wait(b, 1, now));
  r.refused(a, 1, now, false);
  EXPECT_FALSE(r.wait(a, 1, now + seconds(30)));
  // For want of room: the same wait each time, also after longer ones.
  r.refused(a, 1, now, false);
  r.refused(a, 1, now, false);
  for (int i = 0; i < 3; ++i) {
    r.refused(a, 1, now, true);
    EXPECT_TRUE(r.wait(a, 1, now + seconds(29)));
    EXPECT_FALSE(r.wait(a, 1, now + seconds(30)));
  }
  r.clear();  // a new interval
  EXPECT_FALSE(r.wait(b, 1, now));
  r.changed(a);
}

// "toofull" is shown as long as an object is left behind for want of room, and
// for no other reason.
TEST(Refusals, SayIfRoomIsMissing) {
  Refusals r;
  const auto a = Clones::head(1), b = Clones::head(2);
  const auto now = Refusals::Clock::now();
  EXPECT_FALSE(r.no_room());
  r.refused(a, 1, now, false);
  r.refused(b, 1, now, true);  // it changed
  EXPECT_FALSE(r.no_room());
  r.refused(a, 1, now, true, true);
  r.refused(b, 2, now, true, true);
  EXPECT_TRUE(r.no_room());
  r.stored(a, 2);  // another OSD's
  r.stored(a, 1);
  EXPECT_TRUE(r.no_room());
  r.refused(b, 2, now, false);  // room now, but too large
  EXPECT_FALSE(r.no_room());
  r.refused(b, 2, now, true, true);
  r.changed(b);  // written, or deleted
  EXPECT_FALSE(r.no_room());
  EXPECT_FALSE(r.wait(b, 2, now));
  r.refused(b, 2, now, true, true);
  r.clear();
  EXPECT_FALSE(r.no_room());
}

// A backfill of 40 GiB is reserved. The stats that come with a client's write
// are the primary's: they do not say that the 40 GiB are here.
TEST(BackfillBytes, AreOurOwnUntilItIsDone) {
  constexpr int64_t kGiB = 1 << 30;
  pg_stat_t mine, primary;
  mine.stats.sum.num_bytes = 2 * kGiB;
  primary.stats.sum.num_bytes = 40 * kGiB;
  primary.stats.sum.num_objects = 7;
  EXPECT_EQ(bytes_to_come(40 * kGiB, mine), uint64_t(38 * kGiB));
  take_stats(&mine, primary, true);
  EXPECT_EQ(mine.stats.sum.num_objects, 7);
  EXPECT_EQ(bytes_to_come(40 * kGiB, mine), uint64_t(38 * kGiB));
  add_bytes(&mine, 8 * kGiB);   // pushes
  take_stats(&mine, primary, true);
  add_bytes(&mine, -3 * kGiB);  // the primary did not have these, or smaller ones
  EXPECT_EQ(bytes_to_come(40 * kGiB, mine), uint64_t(33 * kGiB));
  add_bytes(&mine, -100 * kGiB);
  EXPECT_EQ(mine.stats.sum.num_bytes, 0);  // never less
  EXPECT_EQ(bytes_to_come(40 * kGiB, mine), uint64_t(40 * kGiB));
  add_bytes(&mine, 41 * kGiB);  // it was written to meanwhile
  EXPECT_EQ(bytes_to_come(40 * kGiB, mine), 0u);
  EXPECT_EQ(bytes_to_come(0, mine), 0u);
  mine.stats.sum.num_bytes = -5;  // (from an older build)
  EXPECT_EQ(bytes_to_come(kGiB, mine), uint64_t(kGiB));
  take_stats(&mine, primary, false);  // done: the primary's are right
  EXPECT_EQ(mine.stats.sum.num_bytes, 40 * kGiB);
}
// What clients write to a target meanwhile is there, and not still to come.
TEST(BackfillBytes, ClientsWrites) {
  constexpr int64_t kGiB = 1 << 30;
  pg_stat_t mine, primary;
  mine.stats.sum.num_bytes = 2 * kGiB;
  int64_t& all = primary.stats.sum.num_bytes;
  all = 40 * kGiB;
  WrittenBytes w;
  auto repop = [&](bool here) {
    const int64_t bytes = w.next(primary, here);
    take_stats(&mine, primary, true);
    add_bytes(&mine, bytes);
    return mine.stats.sum.num_bytes / kGiB;
  };
  EXPECT_EQ(repop(true), 2);   // the first of an interval: nothing to go by
  all += 3 * kGiB;
  EXPECT_EQ(repop(true), 5);
  all += 7 * kGiB;             // an object that we have not yet
  EXPECT_EQ(repop(false), 5);
  EXPECT_EQ(repop(true), 5);   // (and it is not counted with the next one)
  all -= 1 * kGiB;             // a delete
  EXPECT_EQ(repop(true), 4);
  w.clear();                   // another primary, with other numbers
  all = 10 * kGiB;
  EXPECT_EQ(repop(true), 4);
}

}  // namespace
