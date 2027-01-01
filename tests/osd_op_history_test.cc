// The history of slow ops (osd/op_history.h): what it keeps, and what the commands show, next to Ceph's own OpTracker.
#include <gtest/gtest.h>

#include <functional>
#include <random>
#include <sstream>
#include <thread>

#include "common/TrackedOp.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "osd/op_history.h"

using namespace std::chrono_literals;
using nvosd::osd::HistoryDump;
using nvosd::osd::HistoryOptions;
using nvosd::osd::KeptOp;
using nvosd::osd::KeptOpRef;
using nvosd::osd::OpEvents;
using History = nvosd::osd::OpHistory;
using nvosd::store::CommitTrack;

namespace {

const OpEvents::Time T0{100h};

KeptOp op(OpEvents::Time from, std::chrono::nanoseconds took, uint64_t tid = 1) {
  KeptOp o;
  o.reqid = osd_reqid_t(entity_name_t::CLIENT(41), 0, tid);
  o.oid = hobject_t(object_t("x"), "", CEPH_NOSNAP, 1, 1, "");
  o.events.begin(from, from);
  o.events.mark(OpEvents::kCommitSent, from + took);
  return o;
}
// As the OSD does it.
bool offer(History& h, KeptOp o) {
  const auto now = o.events.last().at;
  const bool w = h.wants(o.took(), now);
  if (w) h.insert(std::move(o), now);
  return w;
}
std::vector<uint64_t> tids(const std::vector<KeptOpRef>& v) {
  std::vector<uint64_t> r;
  for (auto& o : v) r.push_back(o->reqid.tid);
  return r;
}
using Tids = std::vector<uint64_t>;

std::string json(const std::function<void(ceph::Formatter*)>& f) {
  std::unique_ptr<ceph::Formatter> j(ceph::Formatter::create("json"));
  f(j.get());
  std::ostringstream s;
  j->flush(s);
  return s.str();
}
std::string dump(const std::vector<KeptOpRef>& ops, HistoryDump how, const HistoryOptions& o = {}, OpEvents::Time now = T0 + 1h) {
  return json([&](ceph::Formatter* f) { nvosd::osd::dump_ops(ops, how, o, now, utime_t(2000000000, 0), f); });
}
std::set<std::string> keys(JSONObj* o) {
  std::set<std::string> r;
  for (auto i = o->find_first(); !i.end(); ++i) r.insert((*i)->get_name());
  return r;
}
JSONObj* first(JSONObj* o) {
  auto i = o->find_first();
  return i.end() ? nullptr : *i;
}

TEST(OpHistory, KeepsTheSlowest) {
  for (const int n : {0, 1, 19, 20, 21, 100}) {
    History h;
    for (int i = 1; i <= n; ++i) offer(h, op(T0 + i * 1ms, ((i * 37) % 101) * 1us, uint64_t((i * 37) % 101)));
    auto kept = merge_ops(h.kept(T0 + 1s), HistoryDump::kDuration, {});
    ASSERT_EQ(kept.size(), size_t(std::min(n, 20))) << n;
    Tids all;
    for (int i = 1; i <= n; ++i) all.push_back(uint64_t((i * 37) % 101));
    std::sort(all.rbegin(), all.rend());
    all.resize(kept.size());
    EXPECT_EQ(tids(kept), all) << n;
  }
}

TEST(OpHistory, EqualTimes) {
  History h;
  h.set({.size = 3}, T0);
  for (int i = 0; i < 3; ++i) EXPECT_TRUE(offer(h, op(T0 + i * 1ms, 5us, uint64_t(i))));
  EXPECT_FALSE(offer(h, op(T0 + 9ms, 5us, 9)));  // not better: no copy
  EXPECT_TRUE(offer(h, op(T0 + 9ms, 6us, 10)));
  EXPECT_EQ(h.kept(T0 + 1s).size(), 3u);
}

// The slowest goes when it is too old, and the next need not be slower than it.
TEST(OpHistory, OldOnesGo) {
  History h;
  h.set({.size = 2, .duration = 10s}, T0);
  EXPECT_TRUE(offer(h, op(T0, 900ms, 1)));
  EXPECT_TRUE(offer(h, op(T0 + 5s, 800ms, 2)));
  EXPECT_FALSE(offer(h, op(T0 + 9s, 1ms, 3)));
  EXPECT_FALSE(offer(h, op(T0 + 9999ms, 1ms, 4)));  // ends at 10 s: just in time
  EXPECT_TRUE(offer(h, op(T0 + 10s, 1ms, 5)));
  EXPECT_EQ(tids(h.kept(T0 + 11s)), (Tids{2, 5}));
  EXPECT_EQ(tids(h.kept(T0 + 15s)), (Tids{2, 5}));
  EXPECT_EQ(tids(h.kept(T0 + 15s + 1ns)), (Tids{5}));
  EXPECT_TRUE(h.kept(T0 + 1h).empty());  // nothing came for a long time
  EXPECT_TRUE(offer(h, op(T0 + 2h, 0ns, 6)));
}

// These stay however old they are, as in Ceph; and also if none of the others are kept.
TEST(OpHistory, SlowOnes) {
  for (const size_t size : {0, 20}) {
    History h;
    h.set({.size = size, .slow_size = 2, .duration = 10s, .slow = 1s}, T0);
    EXPECT_EQ(offer(h, op(T0, 1s - 1ns, 1)), size > 0);
    for (uint64_t i = 2; i <= 4; ++i) EXPECT_TRUE(offer(h, op(T0 + i * 1s, 1s, i)));
    EXPECT_EQ(tids(h.slow()), (Tids{3, 4}));
    EXPECT_TRUE(h.kept(T0 + 1h).empty());
    EXPECT_EQ(tids(h.slow()), (Tids{3, 4}));
  }
}

TEST(OpHistory, OptionsChangeWhileItRuns) {
  History h;
  for (uint64_t i = 1; i <= 20; ++i) offer(h, op(T0 + i * 1ms, i * 1us, i));
  h.set({.size = 3}, T0 + 1s);
  EXPECT_EQ(tids(h.kept(T0 + 1s)), (Tids{18, 19, 20}));
  h.set({.size = 0, .slow_size = 0}, T0 + 1s);
  EXPECT_TRUE(h.kept(T0 + 1s).empty());
  EXPECT_FALSE(offer(h, op(T0 + 1s, 1h, 1)));
  h.set({.size = SIZE_MAX, .slow_size = SIZE_MAX, .duration = 0s}, T0 + 1s);
  EXPECT_TRUE(offer(h, op(T0 + 1s, 0ns, 2)));
  EXPECT_EQ(h.kept(T0 + 1s).size(), 1u);
  EXPECT_EQ(h.kept(T0 + 1s + 1ns).size(), 0u);
  h.set({}, T0 + 2s);
  offer(h, op(T0 + 2s, 11s, 3));
  EXPECT_EQ(h.slow().size(), 1u);
  h.set({.enabled = false}, T0 + 20s);
  EXPECT_TRUE(h.kept(T0 + 20s).empty());
  EXPECT_TRUE(h.slow().empty());
  EXPECT_FALSE(h.wants(1h, T0 + 20s));
  h.insert(op(T0 + 20s, 1h), T0 + 20s);
  EXPECT_TRUE(h.kept(T0 + 20s).empty());
}

// Sent again after a new interval: the same request id, two ops, each with its own events and waits.
TEST(OpHistory, SameRequestIdTwice) {
  History h;
  KeptOp a = op(T0, 5ms, 7), b = op(T0 + 1s, 3ms, 7);
  a.store.emplace();
  a.store->waits[CommitTrack::kLog] = {T0 + 1ms, 2000000, 1};
  b.events.mark(OpEvents::kSubOpCommit, T0 + 1s + 4ms, 5);
  EXPECT_TRUE(offer(h, a));
  EXPECT_TRUE(offer(h, b));
  auto kept = h.kept(T0 + 2s);
  ASSERT_EQ(kept.size(), 2u);
  EXPECT_EQ(kept[0]->reqid, kept[1]->reqid);
  EXPECT_TRUE(kept[0]->store);
  EXPECT_FALSE(kept[1]->store);
  EXPECT_EQ(kept[0]->events.n, 2u);
  EXPECT_EQ(kept[1]->events.n, 3u);
  EXPECT_EQ(kept[0]->took(), 5ms);
  EXPECT_EQ(kept[1]->took(), 4ms);
  // The same start, too, and the same time: they are still two.
  History same;
  EXPECT_TRUE(offer(same, a));
  EXPECT_TRUE(offer(same, a));
  EXPECT_EQ(same.kept(T0 + 2s).size(), 2u);
}

// What the cores kept, put together, is what one history of all would have.
TEST(OpHistory, CoresTogetherMatchModel) {
  for (const uint32_t seed : {1, 2, 3, 4}) {
    std::mt19937 rng(seed);
    HistoryOptions o{.size = 5, .slow_size = 3, .duration = 2s, .slow = 90us};
    std::vector<History> cores(4);
    for (auto& c : cores) c.set(o, T0);
    std::vector<KeptOp> all;
    OpEvents::Time now = T0;
    for (uint64_t i = 1; i <= 3000; ++i) {
      now += std::chrono::microseconds(rng() % 5000);
      // (No two take the same time.)
      KeptOp k = op(now, std::chrono::nanoseconds((rng() % 100) * 1000 + i % 1000), i);
      now = k.events.last().at;
      all.push_back(k);
      offer(cores[rng() % 4], std::move(k));
      if (i % 50) continue;
      std::vector<KeptOpRef> kept, slow;
      for (auto& c : cores) {
        for (auto& p : c.kept(now)) kept.push_back(p);
        for (auto& p : c.slow()) slow.push_back(p);
      }
      std::vector<const KeptOp*> m, s;
      for (auto& p : all) {
        if (now - p.events.from() <= o.duration) m.push_back(&p);
        if (p.took() >= o.slow) s.push_back(&p);
      }
      std::sort(m.begin(), m.end(), [](auto* a, auto* b) { return a->took() > b->took(); });
      m.resize(std::min<size_t>(m.size(), 5));
      Tids want, want_slow;
      for (auto* p : m) want.push_back(p->reqid.tid);
      for (size_t j = s.size() - std::min<size_t>(s.size(), 3); j < s.size(); ++j) want_slow.push_back(s[j]->reqid.tid);
      // One that was too fast once is gone, also when slower ones have grown too old since. So the slowest of
      // all are there up to the first such, and every one that is there is one of the last 2 s.
      const Tids got = tids(merge_ops(kept, HistoryDump::kDuration, o));
      ASSERT_FALSE(got.empty());
      EXPECT_EQ(got[0], want[0]) << i;
      for (uint64_t t : got) EXPECT_LE(now - all[t - 1].events.from(), o.duration);
      EXPECT_EQ(tids(merge_ops(slow, HistoryDump::kSlow, o)), want_slow) << i;
      Tids by_time = tids(merge_ops(kept, HistoryDump::kArrived, o));
      EXPECT_TRUE(std::is_sorted(by_time.begin(), by_time.end()));
      EXPECT_EQ(std::set(by_time.begin(), by_time.end()), std::set(got.begin(), got.end()));
    }
  }
}

TEST(OpEvents, OrderAndRoom) {
  OpEvents e;
  e.mark(OpEvents::kReached, T0);  // did not begin: the tracker is off
  EXPECT_FALSE(e.on());
  e.begin(T0 + 1ms, T0);  // received later than now, by the other clock
  EXPECT_EQ(e.from(), T0);
  e.mark(OpEvents::kReached, T0 + 5ms);
  e.mark(OpEvents::kStarted, T0 + 4ms);  // never back
  EXPECT_EQ(e.last().at, T0 + 5ms);
  for (int i = 0; i < 100; ++i) e.mark(OpEvents::kWaitPg, T0 + 10ms + i * 1ms);
  e.mark(OpEvents::kCommitSent, T0 + 1s);
  EXPECT_EQ(e.n, OpEvents::kMost);
  EXPECT_EQ(e.last().what, OpEvents::kCommitSent);
  EXPECT_EQ(e.last().at, T0 + 1s);
  EXPECT_EQ(e.events[1].what, OpEvents::kReached);
  EXPECT_EQ(e.n + e.more, 104u);
  auto o = std::make_shared<KeptOp>(op(T0, 1ms));
  o->events = e;
  EXPECT_NE(dump({o}, HistoryDump::kArrived).find("(84 events left out)"), std::string::npos);
  e.begin(T0 + 2s, T0 + 2s);  // anew
  EXPECT_EQ(e.n + e.more, 1u);
}

TEST(OpHistory, Output) {
  KeptOp o = op(T0, 1ms, 7);
  o.pgid = spg_t(pg_t(3, 1));
  o.epoch = 12;
  std::vector<OSDOp> ops(10);
  for (auto& p : ops) p.op.op = CEPH_OSD_OP_WRITE, p.op.extent.offset = 4096, p.op.extent.length = 512;
  ops[1].op.op = CEPH_OSD_OP_DELETE;
  o.set_parts(ops);
  EXPECT_EQ(o.parts.size(), 8u);
  EXPECT_EQ(o.more_parts, 2u);
  o.events.mark(OpEvents::kSubOpCommit, T0 + 2ms, 5);
  o.store.emplace();
  o.store->began = T0 + 100us;
  o.store->waits[CommitTrack::kLog] = {T0 + 200us, 1500000, 1};
  o.store->split = 1;
  o.store->pieces = 3;
  o.store->clones = o.store->beside_ckpt = true;
  JSONParser p;
  const std::string s = dump({std::make_shared<KeptOp>(o)}, HistoryDump::kArrived);
  ASSERT_TRUE(p.parse(s.c_str(), int(s.size()))) << s;
  JSONObj* got = first(p.find_obj("ops"));
  ASSERT_TRUE(got);
  const std::string desc = got->find_obj("description")->get_data();
  EXPECT_EQ(desc.find("osd_op(client.41.0:7 1.3 "), 0u) << desc;
  EXPECT_NE(desc.find("[write 4096~512,delete,write 4096~512"), std::string::npos) << desc;
  EXPECT_NE(desc.find(",... 2 more] e12)"), std::string::npos) << desc;
  EXPECT_NE(s.find("sub_op_commit_rec from osd.5"), std::string::npos);
  // In order, the store's among the others.
  size_t at = 0;
  for (const char* e : {"\"initiated\"", "store: commit began", "store: waiting, log_wait", "commit_sent", "from osd.5"}) {
    const size_t next = s.find(e, s.find("\"events\"") + at);
    ASSERT_NE(next, std::string::npos) << e << " in " << s;
    at = next - s.find("\"events\"");
  }
  std::map<std::string, std::string> tags;
  auto* t = got->find_obj("type_data")->find_obj("tags");
  for (auto i = t->find_first(); !i.end(); ++i) tags[(*i)->find_obj("tag")->get_data()] = (*i)->find_obj("count")->get_data();
  EXPECT_EQ(tags, (std::map<std::string, std::string>{{"log_wait", "1"}, {"split", "1"}, {"clone", "1"}, {"ckpt_running", "1"}}));
  // A replica's has no client.
  o.replica = true;
  const std::string r = dump({std::make_shared<KeptOp>(o)}, HistoryDump::kArrived);
  EXPECT_NE(r.find("osd_repop(client.41.0:7 1.3 "), std::string::npos) << r;
  EXPECT_EQ(r.find("client_info"), std::string::npos);
}

using nvosd::osd::LiveOp;
using nvosd::osd::ReplicaOp;
std::shared_ptr<ReplicaOp> live(std::shared_ptr<History> h, uint64_t tid = 1) {
  auto o = std::make_shared<ReplicaOp>(osd_reqid_t(entity_name_t::CLIENT(41), 0, tid), spg_t(), hobject_t(), 3);
  const auto now = OpEvents::Clock::now();
  if (h) o->track(std::move(h), now - 1ms, now);
  return o;
}

TEST(LiveOp, IsKeptOnceWhenItEnds) {
  auto h = std::make_shared<History>();
  auto kept = [&] { return h->kept(OpEvents::Clock::now()); };
  {
    auto o = live(h);
    auto also = o;  // who else holds it does not matter
    o->mark(OpEvents::kCommitSent);
    o.reset();
    EXPECT_TRUE(kept().empty());
  }
  ASSERT_EQ(kept().size(), 1u);
  EXPECT_EQ(kept()[0]->events.last().what, OpEvents::kCommitSent);
  EXPECT_GE(kept()[0]->took(), 1ms);
  EXPECT_FALSE(kept()[0]->store);
  live(h, 2).reset();  // no answer was sent
  ASSERT_EQ(kept().size(), 2u);
  EXPECT_EQ(kept()[1]->events.last().what, OpEvents::kDone);
  // Fan-out: what comes after our answer is the last, also if there is no room left for the answer itself.
  for (const int replicas : {1, 30}) {
    auto o = live(h, 2 + replicas);
    o->mark(OpEvents::kCommitSent);
    for (int i = 0; i < replicas; ++i) o->mark(OpEvents::kSubOpCommit, OpEvents::Clock::now(), i);
    o.reset();
    const auto all = kept();
    EXPECT_EQ(all.size(), replicas == 1 ? 3u : 4u);
    EXPECT_TRUE(std::any_of(all.begin(), all.end(), [&](auto& k) {
      return k->events.last().what == OpEvents::kSubOpCommit && k->events.last().arg == replicas - 1;
    })) << replicas;
  }
}

TEST(LiveOp, NotTracked) {
  auto h = std::make_shared<History>();
  auto o = live(nullptr);
  o->mark(OpEvents::kReached);
  EXPECT_EQ(LiveOp::commit_track(o), nullptr);
  EXPECT_EQ(LiveOp::commit_track(nullptr), nullptr);
  o.reset();
  // Switched off while it is under way: not kept.
  auto p = live(h);
  h->set({.enabled = false}, OpEvents::Clock::now());
  p.reset();
  h->set({}, OpEvents::Clock::now());
  EXPECT_TRUE(h->kept(OpEvents::Clock::now()).empty());
  // The OSD has gone before the op.
  auto last = live(h);
  h.reset();
  last.reset();
}

// The interval changed while its commit ran, and it starts again: that commit goes on writing into its own record.
TEST(LiveOp, EachTryHasARecordOfItsOwn) {
  auto h = std::make_shared<History>();
  auto o = live(h);
  auto first = LiveOp::commit_track(o);
  ASSERT_TRUE(first);
  first->began = T0;
  EXPECT_EQ(o->kept().store->began, T0);
  auto second = LiveOp::commit_track(o), third = LiveOp::commit_track(o);
  EXPECT_NE(first, second);
  EXPECT_NE(second, third);
  third->began = T0 + 2s;
  first->applied = first->durable = T0 + 3s;
  second->durable = T0 + 4s;
  o->mark(OpEvents::kCommitSent);
  second.reset();
  third.reset();
  o.reset();
  EXPECT_TRUE(h->kept(OpEvents::Clock::now()).empty()) << "the first commit still runs";
  first->written = T0 + 5s;
  first.reset();
  auto kept = h->kept(OpEvents::Clock::now());
  ASSERT_EQ(kept.size(), 1u);
  ASSERT_TRUE(kept[0]->store);
  EXPECT_EQ(kept[0]->store->began, T0 + 2s);
  EXPECT_EQ(kept[0]->store->durable, CommitTrack::Time{});
}

// The op has ended; the store and the PG still have its record.
TEST(LiveOp, WhatComesAfterTheEndGoesNowhere) {
  auto h = std::make_shared<History>();
  auto o = std::make_shared<LiveOp>();
  o->track(h, OpEvents::Clock::now(), OpEvents::Clock::now());
  auto commit = LiveOp::commit_track(o);
  commit->began = T0;
  int described = 0;
  auto describe = [&](nvosd::osd::KeptOp* k) { ++described, k->epoch = 7; };
  o->finish(true, describe);
  commit->durable = T0 + 1s;
  o->mark(OpEvents::kSubOpCommit);
  o->mark(OpEvents::kSubOpCommit, OpEvents::Clock::now(), 3);
  o->finish(true, describe);
  EXPECT_FALSE(o->tracked());
  EXPECT_EQ(LiveOp::commit_track(o), nullptr);
  EXPECT_EQ(described, 1);
  auto kept = h->kept(OpEvents::Clock::now());
  ASSERT_EQ(kept.size(), 1u);
  EXPECT_EQ(kept[0]->epoch, 7u);
  EXPECT_EQ(kept[0]->events.last().what, OpEvents::kDone);
  EXPECT_EQ(kept[0]->store->durable, CommitTrack::Time{});
}

struct Came {  // what the tracker asks a message for
  utime_t now = ceph_clock_now();
  const utime_t& get_recv_stamp() const { return now; }
  const utime_t& get_throttle_stamp() const { return now; }
  const utime_t& get_recv_complete_stamp() const { return now; }
  const utime_t& get_dispatch_stamp() const { return now; }
};
struct CephsOp : TrackedOp {
  using Ref = boost::intrusive_ptr<CephsOp>;
  CephsOp(const Came* m, OpTracker* t) : TrackedOp(t, m->now) {}
  void _dump_op_descriptor(std::ostream& s) const override { s << "x"; }
  void _dump(ceph::Formatter* f) const override { f->dump_string("flag_point", state_string()); }
};

// The same fields as Ceph's own tracker prints. (What is in type_data ceph-osd adds itself: osd/OpRequest.cc.)
TEST(OpHistory, FieldsAsInCeph) {
  boost::intrusive_ptr<CephContext> cct(new CephContext(CEPH_ENTITY_TYPE_OSD), false);
  OpTracker tracker(cct.get(), true, 1);
  tracker.set_history_size_and_duration(20, 600);
  tracker.set_history_slow_op_size_and_threshold(20, 0);
  const Came came;
  auto live = tracker.create_request<CephsOp>(&came);
  auto ended = tracker.create_request<CephsOp>(&came);
  ended->mark_event("done");
  ended.reset();
  const auto ours = std::vector<KeptOpRef>{std::make_shared<KeptOp>(op(T0, 1ms))};
  using Dump = std::function<void(ceph::Formatter*)>;
  const std::vector<std::pair<HistoryDump, Dump>> kinds = {
      {HistoryDump::kArrived, [&](ceph::Formatter* f) { tracker.dump_historic_ops(f, false); }},
      {HistoryDump::kDuration, [&](ceph::Formatter* f) { tracker.dump_historic_ops(f, true); }},
      {HistoryDump::kSlow, [&](ceph::Formatter* f) { tracker.dump_historic_slow_ops(f); }},
      {HistoryDump::kInFlight, [&](ceph::Formatter* f) { tracker.dump_ops_in_flight(f); }}};
  for (auto& [how, theirs] : kinds) {
    SCOPED_TRACE(int(how));
    const char* list = how == HistoryDump::kSlow ? "Ops" : "ops";
    JSONParser a, b;
    const std::string mine = dump(ours, how);
    ASSERT_TRUE(b.parse(mine.c_str(), int(mine.size()))) << mine;
    JSONObj* one = nullptr;
    for (int i = 0; i < 500 && !one; ++i) {  // (a thread of the tracker's puts it into the history)
      std::this_thread::sleep_for(10ms);
      const std::string s = json(theirs);
      ASSERT_TRUE(a.parse(s.c_str(), int(s.size()))) << s;
      ASSERT_TRUE(a.find_obj(list)) << s;
      one = first(a.find_obj(list));
    }
    ASSERT_TRUE(one);
    EXPECT_EQ(keys(&a), keys(&b));
    ASSERT_TRUE(b.find_obj(list));
    JSONObj* my = first(b.find_obj(list));
    ASSERT_TRUE(my);
    EXPECT_EQ(keys(one), keys(my));
    EXPECT_EQ(keys(my->find_obj("type_data")), (std::set<std::string>{"flag_point", "client_info", "events", "tags"}));
    EXPECT_EQ(keys(first(my->find_obj("type_data")->find_obj("events"))), (std::set<std::string>{"event", "time", "duration"}));
    const std::string none = dump({}, how);
    JSONParser c;
    ASSERT_TRUE(c.parse(none.c_str(), int(none.size()))) << none;
    EXPECT_EQ(keys(&c), keys(&b));
  }
  live.reset();
  tracker.on_shutdown();
}

}  // namespace
