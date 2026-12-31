// Unfound objects (osd/unfound.h, osd/commands.h), with Ceph's own PGLog and
// MissingLoc: mark_unfound_lost, and which OSDs may still have a copy.
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/MissingLoc.h"
#include "osd/commands.h"
#include "osd/log_handler.h"
#include "osd/pg_stats.h"
#include "osd/purged_snaps.h"
#include "osd/unfound.h"
#include "rt/reactor.h"

using namespace nvosd;
using namespace nvosd::osd;

namespace {

const pg_shard_t P(0), A(1), B(2), C(3);  // the primary, and others
hobject_t obj(const std::string& n, uint32_t hash = 1) {
  return hobject_t(object_t(n), "", CEPH_NOSNAP, hash, 1, "");
}
eversion_t at(epoch_t e, version_t v) { return eversion_t(e, v); }

struct Readable : IsPGReadablePredicate {
  bool operator()(const std::set<pg_shard_t>& have) const override { return have.count(P); }
};
struct Recoverable : IsPGRecoverablePredicate {
  bool operator()(const std::set<pg_shard_t>& have) const override { return !have.empty(); }
};

// The primary's view of a PG, where `oids` are missing at `need` everywhere; the
// OSDs have older versions, or nothing. submit() does as
// PeeringState::merge_new_log_entries().
struct Pg : MissingLoc::MappingInfo, DoutPrefixProvider {
  Pg() {
    info.last_update = head;
    info.last_backfill = hobject_t::get_max();
    log.log.head = head;
    log.log.tail = tail;
    mine.may_include_deletes = true;
    for (auto s : {A, B}) {
      peer_info[s] = info;
      peers[s].may_include_deletes = true;
    }
    loc.set_backend_predicates(new Readable, new Recoverable);
  }
  void lose(const hobject_t& o, eversion_t p, eversion_t a, eversion_t b) {
    mine.add(o, need, p, false);
    peers[A].add(o, need, a, false);
    peers[B].add(o, need, b, false);
    rebuild(o);
  }
  void rebuild(const hobject_t& o) { loc.rebuild(o, P, acting, info, mine, peers, peer_info); }
  eversion_t newest(const hobject_t& o) const { return newest_available(o, P, mine, acting, peers); }
  LogEntries give_up(bool revert, const std::vector<hobject_t>& oids) {
    std::vector<std::pair<hobject_t, eversion_t>> l;
    for (auto& o : oids) l.emplace_back(o, mine.get_items().at(o).need);
    auto e = lost_entries(revert, l, info.last_update, 9, utime_t(77, 0), [&](auto& o) { return newest(o); });
    submit(e);
    return e;
  }
  void submit(const LogEntries& e) {
    pg_pool_t pool;
    PGLog::append_log_entries_update_missing(info.last_backfill, e, true, &log.log, mine, nullptr, pool, P.shard, this);
    info.last_update = log.log.head;
    for (auto& [s, m] : peers) {
      PGLog::append_log_entries_update_missing(peer_info[s].last_backfill, e, true, nullptr, m, nullptr, pool, s.shard,
                                               this);
      peer_info[s].last_update = info.last_update;
    }
    for (auto& x : e) rebuild(x.soid);
  }
  std::optional<eversion_t> goes_back(const hobject_t& o) const {
    return reverts_to(log.log, o, mine.get_items().at(o).need);
  }
  const std::set<pg_shard_t>& get_upset() const override { return acting; }
  bool is_ec_pg() const override { return false; }
  int get_pg_size() const override { return acting.size(); }
  std::ostream& gen_prefix(std::ostream& o) const override { return o; }
  CephContext* get_cct() const override { return cct.get(); }
  unsigned get_subsys() const override { return ceph_subsys_osd; }

  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  const eversion_t tail = at(5, 10), need = at(6, 30), head = at(8, 40);
  std::set<pg_shard_t> acting{P, A, B};
  pg_info_t info;
  struct { PGLog::IndexedLog log; } log;
  pg_missing_tracker_t mine;
  std::map<pg_shard_t, pg_missing_t> peers;
  std::map<pg_shard_t, pg_info_t> peer_info;
  MissingLoc loc{spg_t(pg_t(1, 1)), this, this, cct.get()};
};

PushOp copy(eversion_t v, bool old_form = false) {
  PushOp p;
  auto& m = p.attrset[kMtimeAttr];
  if (old_form) encode(utime_t(5, 0), m);
  else m = encode_mtime(utime_t(5, 0), v);
  encode(uint64_t(v.version), p.attrset[store::kVersionAttr]);
  return p;
}

// ---- the checks

MarkState lost(uint64_t n = 3) { return {true, true, "active", n, true}; }

TEST(MarkUnfound, ChecksInCephsOrder) {
  MarkState bad;  // all wrong at once
  EXPECT_EQ(refuse_mark("mark", bad)->first, -EINVAL);
  EXPECT_EQ(refuse_mark("", bad)->second, "mode must be 'revert' or 'delete'; mark not yet implemented");
  EXPECT_EQ(*refuse_mark("revert", bad), CommandAnswer(-EROFS, "not primary"));
  EXPECT_FALSE(refuse_mark("revert", lost()));
  EXPECT_FALSE(refuse_mark("delete", lost()));
}
TEST(MarkUnfound, NothingUnfoundIsNoError) {
  auto s = lost(0);
  s.all_asked = false;
  EXPECT_EQ(*refuse_mark("delete", s), CommandAnswer(0, "pg has no unfound objects"));
}
TEST(MarkUnfound, NotWhileThePgPeers) {
  auto s = lost(0);
  s.active = false, s.state = "peering";
  EXPECT_EQ(*refuse_mark("delete", s), CommandAnswer(-EBUSY, "pg is peering, not active: try again"));
}
TEST(MarkUnfound, NotWhileAnOsdIsLeftToAsk) {
  auto s = lost(2);
  s.all_asked = false;
  auto a = refuse_mark("revert", s);
  EXPECT_EQ(a->first, -EINVAL);
  EXPECT_EQ(a->second, "pg has 2 unfound objects but we haven't probed all sources, not marking lost");
}

// ---- the log entries, and what they make of the missing sets

TEST(MarkUnfound, RevertTakesTheNewestCopy) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, at(5, 11), at(6, 20), at(4, 9));
  ASSERT_TRUE(pg.loc.is_unfound(o));
  auto e = pg.give_up(true, {o});
  ASSERT_EQ(e.size(), 1u);
  EXPECT_TRUE(e.front().is_lost_revert());
  EXPECT_EQ(e.front().version, at(9, 41));
  EXPECT_EQ(e.front().prior_version, pg.need);
  EXPECT_EQ(e.front().reverting_to, at(6, 20));
  EXPECT_EQ(pg.goes_back(o), at(6, 20));
  EXPECT_EQ(pg.mine.get_items().at(o).have, at(5, 11));
  const auto from = revert_sources(o, at(6, 20), pg.peers);
  EXPECT_EQ(from, std::set<pg_shard_t>({A}));
  EXPECT_TRUE(pg.loc.is_unfound(o));  // until it is told
  for (auto s : from) pg.loc.add_location(o, s);
  EXPECT_FALSE(pg.loc.is_unfound(o));
}
TEST(MarkUnfound, RevertToOurOwn) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, at(6, 20), at(6, 20), at(4, 9));
  pg.give_up(true, {o});
  EXPECT_EQ(older_copy(pg.mine, o), *pg.goes_back(o));
  EXPECT_EQ(revert_sources(o, at(6, 20), pg.peers), std::set<pg_shard_t>({A}));
}
// Made by the write that is lost: there is nothing to go back to, in either mode.
TEST(MarkUnfound, RevertOfANewObjectDeletesIt) {
  Pg pg;
  const auto n = obj("new"), o = obj("old");
  pg.lose(n, {}, {}, {});
  pg.lose(o, at(5, 11), {}, {});
  auto e = pg.give_up(true, {n, o});
  EXPECT_TRUE(e.front().is_lost_delete());
  EXPECT_TRUE(e.back().is_lost_revert());
  EXPECT_EQ(e.back().version, at(9, 42));
  EXPECT_TRUE(pg.mine.get_items().at(n).is_delete());
  EXPECT_TRUE(pg.peers[A].get_items().at(n).is_delete());
  EXPECT_FALSE(pg.loc.is_unfound(n));
  EXPECT_FALSE(pg.goes_back(n));
  EXPECT_FALSE(pg.mine.get_items().at(o).is_delete());
}
TEST(MarkUnfound, DeleteThoughOlderCopiesAreThere) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, at(5, 11), at(6, 20), at(4, 9));
  auto e = pg.give_up(false, {o});
  EXPECT_TRUE(e.front().is_lost_delete());
  EXPECT_FALSE(pg.loc.is_unfound(o));
  for (auto* m : {&pg.peers[A], &pg.peers[B]}) EXPECT_TRUE(m->get_items().at(o).is_delete());
}
// The copy that it was to go back to is not there: the next command takes the next.
TEST(MarkUnfound, AgainWhenTheOlderCopyIsGone) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, at(5, 11), at(6, 20), {});
  pg.give_up(true, {o});
  const auto need = pg.mine.get_items().at(o).need;
  pg.peers[A].add(o, need, eversion_t(), false);  // force_object_missing()
  pg.rebuild(o);
  EXPECT_TRUE(revert_sources(o, at(6, 20), pg.peers).empty());
  EXPECT_TRUE(pg.loc.is_unfound(o));
  auto e = pg.give_up(true, {o});
  EXPECT_EQ(e.front().reverting_to, at(5, 11));
  EXPECT_EQ(e.front().prior_version, need);
  EXPECT_EQ(pg.goes_back(o), at(5, 11));
}
TEST(MarkUnfound, NothingAndMany) {
  Pg pg;
  EXPECT_TRUE(lost_entries(true, {}, pg.head, 9, utime_t(), [](auto&) { return eversion_t(); }).empty());
  std::vector<std::pair<hobject_t, eversion_t>> l;
  for (unsigned i = 0; i < kLostAtOnce; ++i) l.emplace_back(obj(std::to_string(i)), pg.need);
  auto e = lost_entries(true, l, pg.head, 9, utime_t(), [](auto&) { return at(5, 11); });
  version_t v = pg.head.version;
  for (auto& x : e) EXPECT_EQ(x.version, at(9, ++v));
  EXPECT_EQ(v, pg.head.version + kLostAtOnce);
}
// A restart, or another primary: all is worked out from the log and the missing set.
TEST(MarkUnfound, GoesOnFromTheLogAlone) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, at(5, 11), at(6, 20), {});
  auto sent = pg.give_up(true, {o});
  ceph::bufferlist bl;
  encode(sent.front(), bl);
  pg_log_entry_t e;
  auto p = bl.cbegin();
  decode(e, p);
  PGLog::IndexedLog log;
  log.head = pg.head;
  log.add(e);
  EXPECT_EQ(reverts_to(log, o, e.version), at(6, 20));
  EXPECT_FALSE(reverts_to(log, o, at(9, 50)));       // missing at another version
  EXPECT_FALSE(reverts_to(log, obj("b"), e.version));
  EXPECT_FALSE(reverts_to(PGLog::IndexedLog(), o, e.version));  // trimmed
  // Written again since.
  log.add(pg_log_entry_t(pg_log_entry_t::MODIFY, o, at(9, 60), e.version, 1, osd_reqid_t(), utime_t(), 0));
  EXPECT_FALSE(reverts_to(log, o, at(9, 60)));
}
// An OSD whose disk lost the objects, and whose log says that it has them: nothing is
// missing there before. It gets one after the other, and does not count as complete
// before the last. (PeeringState::recover_got() asserts this.)
TEST(MarkUnfound, ReplicaThatDidNotKnow) {
  for (bool revert : {true, false}) {
    boost::intrusive_ptr<CephContext> cct(new CephContext(CEPH_ENTITY_TYPE_OSD), false);
    LogHandler handler([](const hobject_t&) {});
    PGLog log(cct.get());
    const_cast<pg_missing_tracker_t&>(log.get_missing()).may_include_deletes = true;
    pg_info_t info;
    info.last_backfill = hobject_t::get_max();
    pg_pool_t pool;
    std::vector<std::pair<hobject_t, eversion_t>> l;
    for (version_t v = 1; v <= 3; ++v) {
      const auto o = obj(std::to_string(v));
      log.add(pg_log_entry_t(pg_log_entry_t::MODIFY, o, at(6, v), eversion_t(), v, osd_reqid_t(), utime_t(), 0));
      l.emplace_back(o, at(6, v));
    }
    info.last_update = info.last_complete = at(6, 3);
    log.reset_complete_to(nullptr, false);
    log.reset_recovery_pointers();
    auto e = lost_entries(revert, l, info.last_update, 9, utime_t(), [](auto&) { return at(5, 1); });
    log.append_new_log_entries(info.last_backfill, e, &info, &handler, pool, P.shard, false);
    info.last_update = log.get_head();
    point_at_missing(log);
    log.roll_forward_to(info.last_update, &info, &handler);
    size_t left = e.size();
    for (auto& x : e) {
      log.recover_got(x.soid, x.version, info);
      const bool end = log.get_log().complete_to == log.get_log().log.end();
      EXPECT_EQ(end, --left == 0) << revert << " " << left;
      EXPECT_EQ(info.last_complete == info.last_update, left == 0) << revert << " " << left;
    }
  }
}
// The log entry is trimmed before the object is recovered.
TEST(MarkUnfound, RevertOutlivesItsLogEntry) {
  Pg pg;
  const auto a = obj("a"), b = obj("b");
  pg.lose(a, at(6, 20), {}, {});
  pg.lose(b, {}, {}, {});
  Reverts r;
  r.add(pg.give_up(true, {a, b}));
  const auto need = pg.mine.get_items().at(a).need;
  const PGLog::IndexedLog trimmed;
  EXPECT_EQ(r.to(trimmed, a, need), at(6, 20));
  EXPECT_EQ(r.to(pg.log.log, a, need), at(6, 20));
  EXPECT_FALSE(r.to(trimmed, a, at(9, 99)));
  EXPECT_FALSE(r.to(trimmed, b, pg.mine.get_items().at(b).need));  // it was deleted
  r.add(pg.give_up(false, {a}));  // the next command
  EXPECT_FALSE(r.to(trimmed, a, need));
  r.add(a, need, at(5, 11));
  r.recovered(a);
  EXPECT_FALSE(r.to(trimmed, a, need));
}
// An OSD outside the PG has the older copy, and goes down.
TEST(MarkUnfound, RevertSourceThatWentDown) {
  Pg pg;
  const auto o = obj("a");
  pg.lose(o, {}, at(6, 20), {});
  Reverts r;
  r.add(pg.give_up(true, {o}));
  pg.loc.add_location(o, C);
  auto down = [](int osd) { return osd == C.osd; };
  r.drop_sources(pg.loc, [](int) { return false; });
  EXPECT_FALSE(pg.loc.is_unfound(o));
  pg.loc.add_location(o, A);
  r.drop_sources(pg.loc, down);
  EXPECT_EQ(pg.loc.get_locations(o), std::set<pg_shard_t>({A}));
  pg.loc.remove_location(o, A);
  pg.loc.add_location(o, C);
  r.drop_sources(pg.loc, down);
  EXPECT_TRUE(pg.loc.is_unfound(o));
}
// All batches of a command, on a reactor. commit() ends well; `over`: with that of batch
// `at`, a new interval begins before the command goes on: nothing is unfound then.
struct GiveUp {
  std::optional<size_t> answer;
  std::vector<size_t> batches;
  size_t done = 0;
};
// `source`: while batch `at` waits, an OSD comes up that is to be asked for the last object.
GiveUp give_up(size_t n, size_t over = 0, bool cancelled = false, size_t source = 0) {
  GiveUp g;
  std::map<hobject_t, eversion_t> lost;
  for (size_t i = 0; i < n; ++i) lost[obj(std::to_string(i))] = at(6, i + 1);
  bool live = true;
  std::optional<hobject_t> to_ask;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    auto unfound = [&] { return std::vector<std::pair<hobject_t, eversion_t>>(lost.begin(), lost.end()); };
    auto commit = [&](const auto& batch) -> rt::Task<bool> {
      g.batches.push_back(batch.size());
      for (auto& [o, need] : batch) {
        EXPECT_EQ(need, lost.at(o));
        EXPECT_FALSE(to_ask && o == *to_ask);
        lost.erase(o);
      }
      // Others are given up anew meanwhile, at another version.
      for (auto& [o, need] : lost) need = at(9, need.version + 1000 * g.batches.size());
      co_await r.sleep_for(std::chrono::milliseconds(1));
      if (g.batches.size() == source) to_ask = lost.empty() ? obj("0") : lost.rbegin()->first;
      if (g.batches.size() == over) live = false, lost.clear();
      co_return !(cancelled && !live);
    };
    auto asked = [&](const auto& batch) {
      return std::none_of(batch.begin(), batch.end(), [&](auto& o) { return to_ask && o.first == *to_ask; });
    };
    g.answer = co_await give_up_all(unfound, asked, commit, [&] { return live; }, [&](const auto& b) {
      EXPECT_TRUE(live);
      g.done += b.size();
    });
  });
  r.run();
  return g;
}
TEST(MarkUnfound, AllBatches) {
  EXPECT_EQ(give_up(0).answer, 0u);
  EXPECT_TRUE(give_up(0).batches.empty());
  EXPECT_EQ(give_up(1).batches, std::vector<size_t>({1}));
  EXPECT_EQ(give_up(kLostAtOnce).batches, std::vector<size_t>({kLostAtOnce}));
  auto g = give_up(2 * kLostAtOnce + 1);
  EXPECT_EQ(g.answer, 2 * kLostAtOnce + 1);
  EXPECT_EQ(g.done, 2 * kLostAtOnce + 1);
  EXPECT_EQ(g.batches, std::vector<size_t>({kLostAtOnce, kLostAtOnce, 1}));
}
// It says that all is done only if it is: not after a new interval, though its batch was
// on every OSD, and not if that was the last.
TEST(MarkUnfound, NewIntervalBetweenBatches) {
  for (bool cancelled : {false, true}) {
    for (size_t over : {1, 2}) {
      auto g = give_up(kLostAtOnce + 1, over, cancelled);
      EXPECT_FALSE(g.answer) << over;
      EXPECT_EQ(g.batches.size(), over);
      EXPECT_EQ(g.done, over == 1 ? 0 : kLostAtOnce);
    }
  }
}
// An OSD comes up between two batches, and an object is on its way from there: it is not
// given up, and the command does not say that all is done.
TEST(MarkUnfound, SourceBetweenBatches) {
  auto g = give_up(2 * kLostAtOnce, 0, false, 1);
  EXPECT_FALSE(g.answer);
  EXPECT_EQ(g.batches, std::vector<size_t>({kLostAtOnce}));
  EXPECT_EQ(g.done, kLostAtOnce);
  g = give_up(2 * kLostAtOnce + 1, 0, false, 1);  // for one of a later batch: stops there
  EXPECT_FALSE(g.answer);
  EXPECT_EQ(g.batches.size(), 2u);
  g = give_up(kLostAtOnce, 0, false, 1);  // too late: all are given up
  EXPECT_EQ(g.answer, kLostAtOnce);
}
// Two batches, of which one is on its way.
TEST(MarkUnfound, NothingIsRevertedBeforeAllHaveTheEntry) {
  std::vector<std::pair<hobject_t, eversion_t>> l{{obj("a"), at(6, 1)}, {obj("b"), at(6, 2)}, {obj("c"), at(6, 3)}};
  auto e = lost_entries(true, l, at(8, 40), 9, utime_t(), [](auto&) { return at(5, 1); });
  EXPECT_FALSE(gives_up(e, at(8, 40)));
  for (version_t v = 41; v <= 43; ++v) EXPECT_TRUE(gives_up(e, at(9, v))) << v;
  EXPECT_FALSE(gives_up(e, at(9, 44)));
  EXPECT_FALSE(gives_up({}, at(9, 41)));  // only the question
}
// A backfill target misses only what backfill has passed.
TEST(MarkUnfound, BackfillTargetGetsItLater) {
  Pg pg;
  const auto o = obj("a", 0x80);
  pg.lose(o, at(5, 11), at(5, 11), at(5, 11));
  pg.peers[B] = pg_missing_t();
  pg.peer_info[B].last_backfill = hobject_t();
  pg.give_up(true, {o});
  EXPECT_FALSE(pg.peers[B].is_missing(o));
  EXPECT_TRUE(pg.peers[A].is_missing(o));
}

// ---- whose copy is taken

TEST(LateOsd, AskedForWhatBackfillHasNotReached) {
  std::map<pg_shard_t, pg_info_t> peers;
  auto put = [&](pg_shard_t s, hobject_t reached, eversion_t v = at(8, 40)) {
    auto& i = peers[s];
    i.pgid = spg_t(pg_t(1, 1));
    i.history.epoch_created = 1;
    i.last_update = v;
    i.last_backfill = reached;
  };
  std::vector<hobject_t> o{obj("a", 1), obj("b", 2), obj("c", 3)};
  std::sort(o.begin(), o.end());
  put(P, hobject_t());
  put(A, hobject_t::get_max());  // its log tells all
  put(B, hobject_t());           // begins anew
  put(C, o[1]);                  // in the middle
  EXPECT_EQ(not_backfilled(o[0], P, peers), std::set<pg_shard_t>({B}));
  EXPECT_EQ(not_backfilled(o[1], P, peers), std::set<pg_shard_t>({B, C}));  // (it gets its writes)
  EXPECT_EQ(not_backfilled(o[2], P, peers), std::set<pg_shard_t>({B, C}));
  put(B, hobject_t(), eversion_t());  // a new OSD: empty
  EXPECT_EQ(not_backfilled(o[0], P, peers), std::set<pg_shard_t>());
  peers[C].history.epoch_created = 0;  // does not know the PG
  EXPECT_EQ(not_backfilled(o[2], P, peers), std::set<pg_shard_t>());
}
// It is asked once; and again when it was down. Only its number is known then.
TEST(LateOsd, AskedAgainAfterItWasDown) {
  const auto o = obj("a"), p = obj("b");
  const std::set<pg_shard_t> all{A, B};
  LateAsked l;
  EXPECT_EQ(l.left(o, all), all);
  l.asking(o, A), l.asking(o, B), l.asking(p, B);
  EXPECT_EQ(l.left(o, all), all);  // no answer yet
  l.asked(o, A), l.asked(o, B), l.asked(p, B);
  EXPECT_TRUE(l.left(o, all).empty());
  EXPECT_EQ(l.left(p, all), std::set<pg_shard_t>({A}));
  l.forget([](int) { return false; });
  EXPECT_TRUE(l.left(o, all).empty());
  l.forget([](int osd) { return osd == A.osd; });
  EXPECT_EQ(l.left(o, all), std::set<pg_shard_t>({A}));
  l.recovered(o);  // and lost again
  EXPECT_EQ(l.left(o, all), all);
  l.clear();
  EXPECT_EQ(l.left(p, all), all);
}
// Its answer and the map in which it is down come in one round, in either order (#163).
TEST(LateOsd, DownJustAsItAnswers) {
  const auto o = obj("a"), p = obj("b");
  const std::set<pg_shard_t> all{A, B};
  const auto a_down = [](int osd) { return osd == A.osd; };
  LateAsked l;
  for (bool map_first : {true, false}) {
    l.asking(o, A), l.asking(o, B), l.asking(p, A);
    if (map_first) l.forget(a_down);
    l.asked(o, A), l.asked(o, B);
    if (!map_first) l.forget(a_down);
    EXPECT_EQ(l.left(o, all), std::set<pg_shard_t>{A}) << map_first;
    l.asked(p, A);  // the question from before
    EXPECT_EQ(l.left(p, all), all) << map_first;
    l.asking(o, A), l.asked(o, A);  // it is back, and has no copy
    EXPECT_TRUE(l.left(o, all).empty()) << map_first;
    l.recovered(o), l.recovered(p);
  }
  // Nor does an answer from before the object was recovered, or of another interval.
  l.asking(o, A), l.recovered(o), l.asked(o, A);
  l.asking(o, B), l.clear(), l.asked(o, B);
  EXPECT_EQ(l.left(o, all), all);
}
TEST(LateOsd, OnlyTheRightVersionIsTaken) {
  const auto want = at(6, 30);
  EXPECT_TRUE(is_copy_at(copy(want), want, Known::kNo));
  EXPECT_FALSE(is_copy_at(copy(at(6, 29)), want, Known::kNo));
  EXPECT_FALSE(is_copy_at(copy(at(7, 30)), want, Known::kNo));  // never acked, of another interval
  EXPECT_FALSE(is_copy_at(copy(at(6, 29)), want, Known::kYes));
  // Written last before #113: only when the missing set says so.
  EXPECT_FALSE(is_copy_at(copy(want, true), want, Known::kNo));
  EXPECT_TRUE(is_copy_at(copy(want, true), want, Known::kYes));
  EXPECT_FALSE(is_copy_at(PushOp(), want, Known::kYes));  // damaged
  auto p = copy(want);
  p.attrset[kMtimeAttr].append("x");
  EXPECT_FALSE(is_copy_at(p, want, Known::kYes));
}
TEST(LateOsd, RevertedCopySaysItsNewVersionAndKeepsItsTime) {
  for (bool old_form : {false, true}) {
    auto p = copy(at(5, 11), old_form);
    const auto user = p.attrset[store::kVersionAttr];
    p.attrset[kMtimeAttr] = reverted(p.attrset[kMtimeAttr], at(9, 41));
    EXPECT_TRUE(is_copy_at(p, at(9, 41), Known::kNo));
    EXPECT_TRUE(p.attrset[store::kVersionAttr].contents_equal(user));
    utime_t t;
    auto i = p.attrset[kMtimeAttr].cbegin();
    decode(t, i);
    EXPECT_EQ(t, utime_t(5, 0));
  }
}
TEST(LateOsd, LineHasBothBounds) {
  std::map<pg_shard_t, pg_info_t> peers;
  auto put = [&](pg_shard_t s, eversion_t tail, eversion_t head) {
    auto& i = peers[s];
    i.pgid = spg_t(pg_t(1, 1));
    i.history.epoch_created = 1;
    i.log_tail = tail, i.last_update = head;
  };
  put(A, at(3, 1), at(5, 9));    // one too few
  put(B, at(3, 1), at(5, 10));   // reaches our tail
  put(C, {}, {});                // empty
  auto l = late_osds(peers, at(5, 10), at(8, 40));
  ASSERT_EQ(l.size(), 1u);
  const auto text = l.at(A).text(1, 7);
  for (auto s : {"osd.1 ", "5'9", "3'1", "5'10", "8'40", "7 objects"}) EXPECT_NE(text.find(s), std::string::npos) << s;
  EXPECT_TRUE(late_osds(peers, eversion_t(), at(8, 40)).empty());  // never trimmed
}

// ---- the stats after it

object_stat_sum_t change(int64_t objects, int64_t clones, int64_t whiteouts, int64_t bytes) {
  object_stat_sum_t d;
  d.num_objects = objects;
  d.num_object_clones = clones;
  d.num_whiteouts = whiteouts;
  d.num_bytes = bytes;
  return d;
}
SnapSet clones(std::vector<std::pair<uint64_t, uint64_t>> size_and_shared) {
  SnapSet ss;
  for (auto [size, shared] : size_and_shared) {
    const snapid_t id = ss.clones.empty() ? snapid_t(1) : snapid_t(ss.clones.back() + 1);
    ss.clones.push_back(id);
    ss.clone_size[id] = size;
    ss.clone_snaps[id] = {id};
    if (shared) ss.clone_overlap[id].insert(0, shared);
  }
  return ss;
}

TEST(ObjectCount, AllThatIsStoredAndWritesMeanwhile) {
  ObjectCount n;
  std::vector<hobject_t> o{obj("a", 1), obj("b", 2), obj("c", 3)};
  std::sort(o.begin(), o.end());
  auto clone = o[0];
  clone.snap = 4;
  n.written(o[0], change(1, 1, 1, 5));  // nothing is counted yet: it will be
  n.add(clone, 50, false, SnapSet());   // its bytes come with the head
  n.add(o[0], 100, false, clones({{50, 20}}));
  n.add(o[1], 0, true, clones({{7, 0}}));  // a whiteout
  n.to = o[2];
  EXPECT_TRUE(n.matches(change(3, 1, 1, 137))) << n.text({});
  n.written(o[1], change(1, 1, -1, 10));
  n.written(o[2], change(1, 1, 1, 1000));
  n.written(o[0], change(-1, 0, 1, -100));
  EXPECT_TRUE(n.matches(change(3, 2, 1, 47))) << n.text({});
}

TEST(ObjectCount, EachNumberMattersAndIsCorrected) {
  ObjectCount n;
  n.sum = change(4, 2, 1, 100);
  for (auto had : {change(3, 2, 1, 100), change(4, 0, 1, 100), change(4, 2, 0, 100), change(4, 2, 1, 99)}) {
    had.num_wr = 7;
    had.num_omap_keys = 5;
    EXPECT_FALSE(n.matches(had));
    n.correct(&had);
    EXPECT_TRUE(n.matches(had));
    EXPECT_EQ(had.num_wr, 7);
    EXPECT_EQ(had.num_omap_keys, 5);  // (a scrub that is not deep does not know)
  }
  EXPECT_EQ(n.text(change(3, 0, 0, 90)),
            "stat mismatch, got 4/3 objects, 2/0 clones, 1/0 whiteouts, 100/90 bytes");
}

TEST(ObjectCount, OmapOfADeepScrub) {
  ObjectCount n;
  n.add_omap(0, 0);
  n.add_omap(3, 0);  // empty values
  n.add_omap(2, 9);
  object_stat_sum_t s = change(1, 0, 0, 1);
  s.num_omap_keys = 1000;
  EXPECT_TRUE((n.set_omap(&s), s.num_objects == 1));
  EXPECT_EQ(s.num_objects_omap, 2);
  EXPECT_EQ(s.num_omap_keys, 5);
  EXPECT_EQ(s.num_omap_bytes, 9);
}

TEST(CloneBytes, WhatIsNotShared) {
  EXPECT_EQ(clone_bytes(SnapSet()), 0);
  EXPECT_EQ(clone_bytes(clones({{0, 0}})), 0);
  EXPECT_EQ(clone_bytes(clones({{10, 10}})), 0);
  EXPECT_EQ(clone_bytes(clones({{10, 4}, {20, 0}})), 26);
  auto damaged = clones({{10, 4}, {20, 30}, {5, 1}});  // more shared than there is
  damaged.clone_size.erase(3);
  EXPECT_EQ(clone_bytes(damaged), 6);
}

TEST(TrimClones, OnlyThoseNobodyNeeds) {
  auto gone = [](std::set<snapid_t> s) { return [s](snapid_t x) { return s.count(x) > 0; }; };
  std::vector<snapid_t> removed;
  SnapSet none;
  EXPECT_FALSE(trim_clones(none, gone({1}), &removed));
  auto ss = clones({{10, 8}, {10, 5}, {10, 10}});
  ss.clone_snaps[2] = {2, 7};
  EXPECT_FALSE(trim_clones(ss, gone({9}), &removed));
  EXPECT_TRUE(trim_clones(ss, gone({7}), &removed));  // another snapshot needs it
  EXPECT_TRUE(removed.empty());
  EXPECT_TRUE(trim_clones(ss, gone({2, 7}), &removed));
  EXPECT_EQ(removed, std::vector<snapid_t>{2});
  EXPECT_EQ(ss.clones, (std::vector<snapid_t>{1, 3}));
  EXPECT_EQ(ss.clone_overlap[1].size(), 5);  // what both shared
  EXPECT_EQ(clone_bytes(ss), 5);
  removed.clear();
  EXPECT_TRUE(trim_clones(ss, gone({1, 3}), &removed));
  EXPECT_EQ(removed, (std::vector<snapid_t>{1, 3}));
  EXPECT_TRUE(ss.clones.empty() && ss.clone_size.empty() && ss.clone_overlap.empty() && ss.clone_snaps.empty());
}

// ---- an older copy that is taken back loses the clones whose snapshots are gone (#162)

// The monitors: what they purged in which epoch, and Ceph's preprocess_get_purged_snaps().
struct PurgedTest : ::testing::Test {
  using Set = PurgedSnaps::Set;
  using Time = PurgedSnaps::Time;
  using Reply = ceph::ref_t<MMonGetPurgedSnapsReply>;
  void purge(epoch_t e, int64_t pool, snapid_t from, snapid_t n = 1) { purged[e][pool].insert(from, n); }
  Reply reply(epoch_t start, epoch_t last) const {
    epoch_t epoch = last;
    auto m = ceph::make_message<MMonGetPurgedSnapsReply>(start, 0);
    for (auto i = purged.upper_bound(start); i != purged.end(); ++i) {
      epoch = i->first;
      if (epoch > last) break;
      m->purged_snaps[epoch] = i->second;
    }
    m->last = epoch;
    return m;
  }
  void ask(int64_t pool, epoch_t upto) {
    p.ask(pool, upto, now, [this](auto s) { got.push_back(s); });
  }
  void answer_all() {
    for (size_t n = 0; !sent.empty() && n < 1000; ++n) {
      auto [a, l] = sent.front();
      sent.erase(sent.begin());
      p.answer(*reply(a, l), now);
    }
    EXPECT_FALSE(p.waits());
  }
  std::map<epoch_t, mempool::osdmap::map<int64_t, snap_interval_set_t>> purged;
  std::vector<std::pair<epoch_t, epoch_t>> sent;
  std::vector<std::shared_ptr<const Set>> got;
  Time now{std::chrono::hours(1)};
  PurgedSnaps p{[this](epoch_t a, epoch_t l) { sent.emplace_back(a, l); }};
};

TEST_F(PurgedTest, OfAPoolUpToTheEpoch) {
  purge(1, 1, 1);
  purge(5, 1, 3, 4);
  purge(5, 2, 50);
  purge(9, 1, 2);
  purge(10, 1, 20);  // the last epoch that is asked for
  purge(11, 1, 30);  // after it
  ask(1, 10);
  EXPECT_TRUE(p.waits());
  answer_all();
  ASSERT_EQ(got.size(), 1);
  for (snapid_t s : {1, 2, 3, 6, 20}) EXPECT_TRUE(got[0]->contains(s)) << s;
  for (snapid_t s : {7, 30, 50}) EXPECT_FALSE(got[0]->contains(s)) << s;
}

TEST_F(PurgedTest, NothingPurged) {
  for (epoch_t e : {1, 2, 100}) ask(1, e);
  answer_all();
  ASSERT_EQ(got.size(), 3);
  for (auto& s : got) EXPECT_TRUE(s && s->empty());
}

// Around the size of a question; and the same snapshot twice, as after a repair by hand.
TEST_F(PurgedTest, ManyEpochs) {
  constexpr epoch_t k = PurgedSnaps::kEpochs;
  snapid_t s = 1;
  for (epoch_t e : {k - 1, k, k + 1, 2 * k, 2 * k + 1, 5 * k}) purge(e, 1, s), s = s + 2;
  purge(5 * k - 1, 1, 1, 2);
  for (epoch_t upto : {k - 1, k, k + 1, 2 * k, 2 * k + 1, 5 * k}) {
    ask(1, upto);
    for (auto [a, l] : sent) EXPECT_LE(l - a, k);
    answer_all();
    Set want;
    for (auto& [e, pools] : purged)
      if (e <= upto)
        for (auto i = pools.at(1).begin(); i != pools.at(1).end(); ++i) {
          Set one;
          one.insert(i.get_start(), i.get_len());
          want.union_of(one);
        }
    EXPECT_EQ(*got.back(), want) << upto;
  }
}

// Those that ask meanwhile may want later epochs: they are asked for after it.
TEST_F(PurgedTest, SeveralPGsAtOnce) {
  purge(5, 1, 3);
  purge(20, 2, 4);
  ask(1, 10);
  ask(2, 30);
  ask(1, 30);
  EXPECT_EQ(sent.size(), 1);
  answer_all();
  ASSERT_EQ(got.size(), 3);
  EXPECT_TRUE(got[0]->contains(3) && got[1]->contains(4) && got[2]->contains(3));
}

TEST_F(PurgedTest, AQuestionOrItsAnswerIsLost) {
  purge(5, 1, 3);
  ask(1, 10);
  p.tick(now += PurgedSnaps::kAgain - std::chrono::milliseconds(1));
  EXPECT_EQ(sent.size(), 1);
  p.tick(now += std::chrono::milliseconds(1));
  EXPECT_EQ(sent.size(), 2);
  answer_all();  // both are answered after all
  ASSERT_EQ(got.size(), 1);
  EXPECT_TRUE(got[0]->contains(3));
  p.tick(now += std::chrono::hours(1));  // idle
  EXPECT_TRUE(sent.empty());
}

TEST_F(PurgedTest, NoAnswerAtAll) {
  purge(5, 1, 3);
  ask(1, 10);
  ask(1, 11);
  const auto end = now + PurgedSnaps::kWait;
  while (now < end) p.tick(now += std::chrono::milliseconds(500));
  ASSERT_EQ(got.size(), 1);
  EXPECT_EQ(got[0], nullptr);
  sent.erase(sent.begin(), sent.end() - 1);
  answer_all();  // the next one is
  ASSERT_EQ(got.size(), 2);
  EXPECT_TRUE(got[1] && got[1]->contains(3));
}

// The answer to an earlier question for fewer epochs names the next epoch that has some, and
// does not have them.
TEST_F(PurgedTest, ALateAnswerHidesNothing) {
  purge(15, 1, 3);
  ask(1, 10);
  auto late = reply(0, 10);
  answer_all();
  ask(1, 20);
  p.answer(*late, now);
  answer_all();
  ASSERT_EQ(got.size(), 2);
  EXPECT_FALSE(got[0]->contains(3));
  EXPECT_TRUE(got[1]->contains(3));
  p.answer(*late, now);  // nobody asks
  EXPECT_EQ(got.size(), 2);
}

TEST_F(PurgedTest, AnswersThatMakeNoSense) {
  ask(1, 10);
  p.answer(*ceph::make_message<MMonGetPurgedSnapsReply>(0, 0), now);
  p.answer(*ceph::make_message<MMonGetPurgedSnapsReply>(4, 10), now);
  EXPECT_TRUE(p.waits() && got.empty());
  answer_all();
}

TEST(IsGone, WhatNothingTrimsAnyMore) {
  PurgedSnaps::Set purged, trimmed;
  snap_interval_set_t queue;
  purged.insert(1);
  for (snapid_t s : {2, 3}) queue.insert(s);
  for (snapid_t s : {2, 4}) trimmed.insert(s);
  EXPECT_TRUE(is_gone(1, purged, &queue, trimmed));
  EXPECT_TRUE(is_gone(1, purged, static_cast<snap_interval_set_t*>(nullptr), trimmed));
  EXPECT_TRUE(is_gone(2, purged, &queue, trimmed));   // other PGs still have to
  EXPECT_FALSE(is_gone(3, purged, &queue, trimmed));  // it is to be trimmed here, too
  EXPECT_FALSE(is_gone(4, purged, &queue, trimmed));
  EXPECT_FALSE(is_gone(5, purged, &queue, trimmed));
}

TEST(DropClones, OfAnObjectAsPushes) {
  auto pushes = [](const SnapSet* ss) {
    std::vector<PushOp> v;
    for (auto c : ss ? ss->clones : std::vector<snapid_t>()) {
      v.emplace_back().soid = obj("o");
      v.back().soid.snap = c;
    }
    v.emplace_back().soid = obj("o");
    if (ss) ss->encode(v.back().attrset[kSnapsetAttr]);
    return v;
  };
  auto gone = [](std::set<snapid_t> s) { return [s](snapid_t x) { return s.count(x) > 0; }; };
  auto left = [](const std::vector<PushOp>& v) {
    std::vector<snapid_t> s;
    for (auto& p : v) s.push_back(p.soid.snap);
    return s;
  };
  std::vector<snapid_t> removed;
  auto none = pushes(nullptr);
  EXPECT_FALSE(drop_clones(none, gone({1}), &removed));
  EXPECT_FALSE(none.back().attrset.count(kSnapsetAttr));
  auto ss = clones({{10, 8}, {10, 5}, {10, 10}});
  ss.clone_snaps[2] = {2, 7};
  auto v = pushes(&ss);
  EXPECT_FALSE(drop_clones(v, gone({9}), &removed));
  EXPECT_EQ(v.size(), 4);
  EXPECT_TRUE(drop_clones(v, gone({1, 2}), &removed));  // 2 is there for 7 still
  EXPECT_EQ(removed, std::vector<snapid_t>{1});
  EXPECT_EQ(left(v), (std::vector<snapid_t>{2, 3, CEPH_NOSNAP}));
  auto now = snapset_in(v.back());
  EXPECT_EQ(now.clones, (std::vector<snapid_t>{2, 3}));
  EXPECT_EQ(now.clone_snaps[2], std::vector<snapid_t>{7});
  removed.clear();
  EXPECT_TRUE(drop_clones(v, gone({3, 7}), &removed));
  EXPECT_EQ(left(v), std::vector<snapid_t>{CEPH_NOSNAP});
  EXPECT_TRUE(snapset_in(v.back()).clones.empty());
}

// Which scrub corrects, and which tells the cluster log: every combination.
TEST(Judge, AllCombinations) {
  int alarms = 0, left = 0;
  for (int bits = 0; bits < 32; ++bits) {
    const bool invalid = bits & 1, clones = bits & 2, differs = bits & 4, damaged = bits & 8, repair = bits & 16;
    ObjectCount n;
    n.sum = change(4, 2, 1, 100);
    pg_stat_t had;
    had.stats.sum = differs ? change(4, 2, 1, 99) : n.sum;
    had.stats_invalid = invalid;
    if (clones) set_counts_clones(&had);
    const Verdict v = judge(n, had, damaged ? 2 : 0, repair);
    // Only numbers that were right once, and now may be wrong because of what is damaged.
    const bool suspect = differs && !invalid && clones && damaged;
    EXPECT_EQ(v.correct, !suspect || repair) << bits;
    EXPECT_EQ(v.alarm, suspect) << bits;
    EXPECT_EQ(v.text, !differs || invalid ? "" :
              std::string("stat mismatch, got 4/4 objects, 2/2 clones, 1/1 whiteouts, 100/99 bytes") +
                  (suspect && !repair ? ": a repair corrects it" : ": corrected")) << bits;
    alarms += v.alarm;
    left += !v.correct;
  }
  EXPECT_EQ(alarms, 2);
  EXPECT_EQ(left, 1);
}

// The mark goes with the statistics to the replicas and to the disk, and older builds have none.
TEST(CountsClones, IsKeptAndNotThereAtFirst) {
  pg_stat_t s;
  EXPECT_FALSE(counts_clones(s));
  set_counts_clones(&s);
  ceph::bufferlist b;
  encode(s, b);
  pg_stat_t t;
  auto p = b.cbegin();
  decode(t, p);
  EXPECT_TRUE(counts_clones(t));
  EXPECT_FALSE(t.stats_invalid);
}

// Statistics without the clones, though the mark says so (an older build was primary meanwhile): 5
// heads that clients see, and no word of the rest.
TEST(NeverCounted, NothingGoesThatWasNotThere) {
  const auto old = change(5, 0, 0, 500);
  auto after = [](object_stat_sum_t have, object_stat_sum_t d) {
    have.add(never_counted(d, have));
    return have;
  };
  ObjectCount n;
  auto is = [&](object_stat_sum_t want, object_stat_sum_t got) { return n.sum = want, n.matches(got); };
  EXPECT_TRUE(is(old, after(old, change(-2, -2, 0, -80))));       // two clones trimmed
  EXPECT_TRUE(is(old, after(old, change(-1, 0, -1, 0))));         // a whiteout
  EXPECT_TRUE(is(old, after(old, change(-2, -1, -1, -80))));      // the last clone, and its whiteout
  EXPECT_TRUE(is(change(6, 0, 0, 520), after(old, change(0, 0, -1, 20))));  // written again
  EXPECT_TRUE(is(change(6, 1, 0, 510), after(old, change(1, 1, 0, 10))));   // a new clone counts
  EXPECT_TRUE(is(change(5, 0, 1, 400), after(old, change(0, 0, 1, -100)))); // deleted, with a clone
  EXPECT_TRUE(is(change(5, 0, 0, 510), after(change(6, 1, 0, 510), change(-2, -2, 0, -80))));  // one of two
  EXPECT_TRUE(is(change(5, 0, 0, 0), after(old, change(0, 0, 0, -900))));
  const auto now = change(9, 3, 1, 700);  // all counted: as it is
  EXPECT_TRUE(is(change(6, 1, 0, 600), after(now, change(-3, -2, -1, -100))));
}

// ---- commands

Command cmd(const std::string& s) { return parse_command({s}); }

TEST(Commands, BothForms) {
  for (std::string mode : {"revert", "delete"}) {
    for (auto& s : {R"({"prefix":"pg","pgid":"1.7","cmd":"mark_unfound_lost","mulcmd":")" + mode + "\"}",
                    R"({"prefix":"mark_unfound_lost","pgid":"1.7","mulcmd":")" + mode + R"(","format":"json"})"}) {
      auto c = cmd(s);
      EXPECT_EQ(c.r, 0) << c.text;
      EXPECT_EQ(c.name, "mark_unfound_lost");
      EXPECT_EQ(c.pgid, "1.7");
      EXPECT_EQ(c.mode, mode);
    }
  }
  auto c = cmd(R"({"prefix":"mark_unfound_lost","mulcmd":"revert"})");
  EXPECT_EQ(c.r, 0);
  EXPECT_EQ(c.pgid, "");  // "no pgid specified"
  EXPECT_EQ(cmd(R"({"prefix":"get_command_descriptions"})").name, "get_command_descriptions");
}
TEST(Commands, NonsenseIsRefused) {
  for (auto s : {"", "{", "[]", "7", "{}", R"({"prefix":""})", R"({"prefix":7})", R"({"prefix":"scrub"})",
                 R"({"prefix":["pg"]})", R"({"prefix":{"a":1}})", R"({"prefix":"pg"})",
                 R"({"prefix":"pg","pgid":"1.7","cmd":"query","mulcmd":"revert"})",
                 R"({"prefix":"pg","pgid":"1.7","cmd":"mark_unfound_lost"})",
                 R"({"prefix":"mark_unfound_lost","pgid":"1.7","mulcmd":"mark"})",
                 R"({"prefix":"mark_unfound_lost","pgid":7,"mulcmd":"revert"})"}) {
    auto c = cmd(s);
    EXPECT_EQ(c.r, -EINVAL) << s;
    EXPECT_FALSE(c.text.empty()) << s;
  }
  EXPECT_EQ(parse_command({}).r, -EINVAL);
}
TEST(Commands, OpsAreDumped) {
  const std::vector<std::pair<std::string, HistoryDump>> all = {{"dump_historic_ops", HistoryDump::kArrived},
                                                                {"dump_historic_ops_by_duration", HistoryDump::kDuration},
                                                                {"dump_historic_slow_ops", HistoryDump::kSlow},
                                                                {"dump_ops_in_flight", HistoryDump::kInFlight}};
  for (auto& [name, how] : all) {
    const Command c = cmd("{\"prefix\":\"" + name + "\",\"format\":\"json\"}");
    EXPECT_EQ(c.r, 0) << c.text;
    EXPECT_EQ(c.name, name);
    EXPECT_EQ(c.format, "json");
    EXPECT_TRUE(c.pgid.empty());
    ASSERT_TRUE(dumps_ops(c.name)) << name;
    EXPECT_EQ(*dumps_ops(c.name), how);
    EXPECT_TRUE(cmd("{\"prefix\":\"" + name + "\"}").format.empty());
    EXPECT_NE(command_descriptions().to_str().find("\"" + name + "\""), std::string::npos);
  }
  for (auto n : {"mark_unfound_lost", "get_command_descriptions", "", "dump_historic", "dump_historic_ops "}) EXPECT_FALSE(dumps_ops(n)) << n;
}
TEST(Commands, Descriptions) {
  const std::string s = command_descriptions().to_str();
  for (auto t : {"cmd000", "cmd002", "mark_unfound_lost", "revert|delete", "\"pg\""}) EXPECT_NE(s.find(t), std::string::npos) << t << s;
}

}  // namespace
