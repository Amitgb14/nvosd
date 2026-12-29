// Which entries of a PG log stay for writes that clients may send again (resent.h).
#include <gtest/gtest.h>

#include <algorithm>
#include <deque>
#include <list>
#include <optional>
#include <random>
#include <string>

#include "osd/resent.h"

using namespace std::chrono_literals;

namespace nvosd::osd {
namespace {

struct Conn {
  explicit Conn(uint64_t n = 1) : no(n) {}
  uint64_t no;
  bool open = true, sent = true;
  bool closed() const { return !open; }
  bool all_sent() const { return sent; }
  uint64_t number() const { return no; }
};
using R = Resent<Conn, std::string>;

struct Entry {
  eversion_t version;
  osd_reqid_t reqid;
};
eversion_t at(version_t v) { return eversion_t(5, v); }
osd_reqid_t req(int client, ceph_tid_t tid) { return osd_reqid_t(entity_name_t::CLIENT(client), 0, tid); }
const eversion_t kNone = eversion_t::max();

struct ResentUnit : ::testing::Test {
  R r;
  R::Time now{1h};
  // Of clients 1, 2 and so on.
  std::map<int, std::shared_ptr<Conn>> conns;
  uint32_t epoch = 10;  // of this interval, and of the clients' maps
  std::list<Entry> log;
  std::shared_ptr<Conn> conn(int client) {
    auto& c = conns[client];
    if (!c) c = std::make_shared<Conn>();
    return c;
  }
  void cut(int client) {
    conn(client)->open = false;
    conns[client] = std::make_shared<Conn>(conns[client]->no + 1);
  }
  void add(version_t v, osd_reqid_t q) { log.push_back({at(v), q}); }
  void begin() { r.begin(log, ++epoch, now, 120s); }
  std::optional<eversion_t> entry(osd_reqid_t q) {
    for (auto& e : log)
      if (e.reqid == q) return e.version;
    return {};
  }
  // It is looked up, and not answered yet.
  void comes(int client, ceph_tid_t tid, bool all = true) { comes_with(epoch, client, tid, all); }
  // (Copies of this interval are attempt 1, unless they say more; older ones 0.)
  void comes_with(uint32_t e, int client, ceph_tid_t tid, bool all = true, int attempt = 1) {
    const auto v = entry(req(client, tid));
    r.looked_up(req(client, tid), v ? *v : log.empty() ? eversion_t() : log.back().version, "o", e, e == epoch ? attempt : 0, conn(client), now,
                [=] { return all; });
  }
  void answer(int client, ceph_tid_t tid, int attempt = 1) {
    r.answered(req(client, tid), attempt, conn(client), now);
  }
  void drop(int client, ceph_tid_t tid, const char* o = "o", int attempt = 1) {
    r.dropped(req(client, tid), entry(req(client, tid)), o, attempt, conn(client), now);
  }
  std::set<std::string> kept;  // objects with which clients are to wait
  std::set<int> refused;
  void later(R::Duration d, bool paused = false) {
    now += d;
    r.tick(now, paused, [&](auto&, const std::string& o, ceph_tid_t) { return kept.count(o) > 0; },
           [&](const std::shared_ptr<Conn>& c) {
             return std::any_of(refused.begin(), refused.end(), [&](int i) { return conns[i] == c; });
           });
  }
};

TEST_F(ResentUnit, NobodyIsWaitedFor) {
  begin();
  EXPECT_EQ(r.hold_from(), kNone);
  // Snapshots that are trimmed, objects that are given up.
  add(1, osd_reqid_t(entity_name_t::OSD(3), 0, 1));
  add(2, osd_reqid_t());
  begin();
  EXPECT_FALSE(r.holds());
}
TEST_F(ResentUnit, UntilTheLastOfAClientComes) {
  add(1, req(1, 10)), add(2, req(2, 5)), add(3, req(1, 12)), add(4, req(2, 4));
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 3), answer(1, 3);
  comes(1, 11), answer(1, 11);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(3, 1000);  // who is that?
  comes(1, 13);
  later(2s);  // (until the answers to those two have arrived)
  EXPECT_EQ(r.hold_from(), at(2));
  comes(2, 6);
  EXPECT_EQ(r.hold_from(), kNone);
}
// Several copies on the way: only the one that was sent last counts, whatever comes when.
TEST_F(ResentUnit, AnOlderCopyComesAfterANewerOne) {
  for (bool change : {false, true}) {
    log.clear();
    add(1, req(1, 10));
    begin();
    drop(1, 10, "o", 3);  // (it waits for a map)
    if (change) begin();
    comes_with(epoch, 1, 10, true, 2), answer(1, 10, 2);
    later(3s);
    EXPECT_EQ(r.hold_from(), at(1));
    drop(1, 10, "o", 1);
    comes_with(epoch, 1, 10, true, 3);
    drop(1, 10, "o", 2);  // (nor does an older one that is dropped now)
    answer(1, 10, 3);
    later(3s);
    EXPECT_FALSE(r.holds());
  }
}
// Dropped, and not in the log at the next change: kept if a copy is here that may get an entry then.
TEST_F(ResentUnit, DroppedWithoutAnEntryAtAChange) {
  for (bool copy : {false, true}) {
    for (bool others : {false, true}) {  // (what the log has then)
      SCOPED_TRACE(testing::Message() << copy << others);
      log.clear(), r.clear();
      add(1, req(1, 10));
      begin();
      comes(1, 12), answer(1, 12);
      if (copy) r.dropped(req(1, 11), at(1), "o", 1, conn(1), now);
      else drop(1, 11);
      log.clear();
      if (others) add(5, req(2, 1)), add(6, req(2, 2));
      begin();
      comes(2, 3);
      EXPECT_EQ(r.hold_from(), !copy ? kNone : others ? at(6) : eversion_t());
      if (!copy) continue;
      add(7, req(1, 11));
      comes_with(epoch, 1, 11, true, 0), answer(1, 11, 0);  // the first copy
      later(3s);
      EXPECT_TRUE(r.holds());
      begin();  // (once more, with the entry)
      EXPECT_EQ(r.hold_from(), others ? at(5) : at(7));
      comes(2, 4);
      comes(1, 11), answer(1, 11);
      later(3s);
      EXPECT_FALSE(r.holds());
    }
  }
}
// The time for the second answer begins when it is sent, not when the write is looked up.
TEST_F(ResentUnit, TheAnswerTakesLong) {
  add(1, req(1, 10));
  begin();
  comes(1, 10), comes(1, 11);
  later(5s);  // a replica is slow
  EXPECT_EQ(r.hold_from(), at(1));
  answer(1, 10);
  later(1s);
  EXPECT_EQ(r.hold_from(), at(1));
  later(1s);
  EXPECT_FALSE(r.holds());
  begin();  // the next interval, with the entry still there
  EXPECT_EQ(r.hold_from(), at(1));
}
TEST_F(ResentUnit, TheAnswerIsLost) {
  add(1, req(1, 10));
  begin();
  comes(1, 10), answer(1, 10);
  later(1s);
  cut(1);
  later(60s);  // until it is back
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 9), answer(1, 9);
  later(3s);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 10), answer(1, 10);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// It is back before we looked at the old connection, of which something still comes.
TEST_F(ResentUnit, TheAnswerIsLostAndTheClientIsBackAtOnce) {
  add(1, req(1, 10)), add(2, req(1, 20));
  begin();
  comes(1, 10), comes(1, 20), answer(1, 10), answer(1, 20);
  const auto old = conn(1);
  cut(1);
  old->open = true;  // we have not noticed
  comes(1, 10), answer(1, 10);
  r.looked_up(req(1, 20), at(2), "o", epoch, 1, old, now, [] { return true; });
  r.answered(req(1, 20), 1, old, now);
  later(3s);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 20), answer(1, 20);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// It does not read: the answer is still in our queue.
TEST_F(ResentUnit, TheAnswerIsStillHere) {
  add(1, req(1, 10));
  begin();
  conn(1)->sent = false;
  comes(1, 10), answer(1, 10);
  later(60s);
  EXPECT_TRUE(r.holds());
  conn(1)->sent = true;
  later(1s);
  EXPECT_FALSE(r.holds());
}
TEST_F(ResentUnit, OfWhichNothingComes) {
  add(1, req(1, 10)), add(2, req(2, 10));
  begin();
  later(119s);
  comes(2, 1), answer(2, 1);  // it is still sending
  EXPECT_EQ(r.hold_from(), at(1));
  later(1s);
  EXPECT_EQ(r.hold_from(), at(2));
  later(118s);
  EXPECT_TRUE(r.holds());
  later(1s);
  EXPECT_FALSE(r.holds());
}
// The primary stays, and copies that were sent with the map before still run.
TEST_F(ResentUnit, CopiesFromBefore) {
  add(1, req(1, 50));
  begin();
  comes_with(epoch - 1, 1, 51);  // applied now
  add(2, req(1, 51));
  later(3s);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 50), answer(1, 50);
  later(3s);
  EXPECT_EQ(r.hold_from(), at(1));  // 51 is to come again
  comes(1, 51);
  answer(1, 51, 0);  // to the old copy: the client ignores it
  later(3s);
  EXPECT_TRUE(r.holds());
  answer(1, 51);
  later(2s);
  EXPECT_FALSE(r.holds());
  // Of a client that had nothing in the log.
  comes_with(epoch - 1, 2, 7);
  add(3, req(2, 7));
  EXPECT_LE(r.hold_from(), at(3));
  EXPECT_GE(r.hold_from(), at(2));
  comes(2, 8);
  EXPECT_FALSE(r.holds());
}
// A client that never gets the new map: that it writes on does not hold all entries for ever.
TEST_F(ResentUnit, AClientThatKeepsItsOldMap) {
  add(1, req(1, 1));
  begin();
  int held = 0;
  for (int i = 2; i <= 3600; ++i) {
    comes_with(epoch - 1, 1, i);
    answer(1, i, 0);
    add(i, req(1, i));
    later(1s);
    held += r.hold_from() == at(1);
  }
  EXPECT_EQ(held, 119);
  comes(1, 1);  // it has got it after all
  comes(1, 3601);
  answer(1, 1);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// While writes are paused (a flag, a full pool) it holds back some, and later ones that
// are no usual writes pass them.
TEST_F(ResentUnit, WritesArePaused) {
  add(1, req(1, 10));
  begin();
  comes(1, 20, false);
  EXPECT_TRUE(r.holds());
  for (int i = 0; i < 10; ++i) later(60s, true);
  EXPECT_TRUE(r.holds());
  later(119s);
  EXPECT_TRUE(r.holds());
  comes(1, 21);
  EXPECT_FALSE(r.holds());
}
// Dropped (its client waits for an object, a store is full), and passed by a later one.
TEST_F(ResentUnit, DroppedAndPassed) {
  add(1, req(1, 10)), add(2, req(2, 1));
  begin();
  comes(2, 2);
  drop(1, 10);
  kept.insert("o");
  comes(1, 11);
  EXPECT_EQ(r.hold_from(), at(1));
  for (int i = 0; i < 10; ++i) later(100s);  // told to wait: it comes however late
  EXPECT_EQ(r.hold_from(), at(1));
  begin();  // over an interval change, too
  comes(2, 2);
  comes(1, 12);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 10), answer(1, 10);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// It may go on, and the write does not come: the client gave it up.
TEST_F(ResentUnit, DroppedAndGivenUp) {
  add(1, req(1, 10));
  begin();
  drop(1, 10);
  kept.insert("o");
  comes(1, 11);
  later(1000s);
  kept.clear();
  later(119s);
  comes(1, 12);  // (its other writes do not make that longer)
  EXPECT_TRUE(r.holds());
  later(1s);
  EXPECT_FALSE(r.holds());
}
TEST_F(ResentUnit, Blocklisted) {
  add(1, req(1, 10)), add(2, req(2, 10));
  begin();
  drop(1, 10), drop(2, 10);
  kept.insert("o");
  refused.insert(1);
  later(1s);
  EXPECT_EQ(r.hold_from(), at(2));
}
TEST_F(ResentUnit, DroppedAndItsConnectionIsCut) {
  add(1, req(1, 10));
  begin();
  drop(1, 10);
  comes(1, 11);
  cut(1);
  later(1s);  // from now on it is waited for as after a change
  comes(1, 9), answer(1, 9);
  later(119s);
  EXPECT_TRUE(r.holds());
  later(1s);
  EXPECT_FALSE(r.holds());
}
// Two are dropped, and the connection is cut: it is not done with the first.
TEST_F(ResentUnit, TwoDroppedAndTheConnectionIsCut) {
  begin();
  add(1, req(1, 10)), add(2, req(1, 20));  // of this interval
  drop(1, 10), drop(1, 20);
  cut(1);
  later(1s);
  comes(1, 10), answer(1, 10);
  later(3s);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 20), answer(1, 20);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// One without an entry, while a copy from before the change waits to run.
TEST_F(ResentUnit, DroppedWhileACopyRuns) {
  add(1, req(2, 1));
  begin();
  comes(2, 2);
  drop(1, 10);  // nothing to keep
  EXPECT_FALSE(r.holds());
  comes_with(epoch - 1, 1, 10);
  drop(1, 10);
  comes(1, 11);
  later(3s);
  EXPECT_TRUE(r.holds());
}
// Told to wait while it runs, and let go on, the client sends it once more: it ignores the answer
// to the copy before.
TEST_F(ResentUnit, TheAnswerToAnOlderCopy) {
  add(1, req(1, 10));
  begin();
  comes(1, 10);
  comes_with(epoch, 1, 10, true, 2);
  comes(1, 11);
  answer(1, 10);
  later(5s);
  EXPECT_TRUE(r.holds());
  answer(1, 10, 2);
  later(2s);
  EXPECT_FALSE(r.holds());
}
// The same primary, and a client whose answers arrived long ago.
TEST_F(ResentUnit, IdleAtTheChange) {
  for (int i = 1; i <= 4; ++i) add(i, req(i, 10));
  for (int i = 1; i <= 3; ++i) answer(i, 10);
  now += 29s;
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
  now += 1s;
  r.answered(req(2, 11), 1, conn(2), now, false);  // the replicas have answered one
  begin();
  EXPECT_EQ(r.hold_from(), at(2));
  comes(2, 11);
  EXPECT_EQ(r.hold_from(), at(4));  // of which we know nothing
  conn(1)->sent = false;  // it does not read
  cut(3);                 // perhaps the answer was still on the way
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
  conn(1)->sent = true;
  begin();
  comes(2, 11);
  EXPECT_EQ(r.hold_from(), at(3));
  r.clear();  // another primary was there
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
}
TEST_F(ResentUnit, EntriesToTrim) {
  for (int i = 1; i <= 5; ++i) add(i, req(1, i));
  EXPECT_EQ(entries_to_trim(log, kNone, 3, 0), 3u);
  EXPECT_EQ(entries_to_trim(log, at(1), 3, 0), 0u);
  EXPECT_EQ(entries_to_trim(log, at(3), 3, 0), 2u);
  EXPECT_EQ(entries_to_trim(log, at(5), 3, 0), 3u);
  EXPECT_EQ(entries_to_trim(log, at(9), 9, 0), 5u);
  EXPECT_EQ(entries_to_trim(std::list<Entry>(), at(9), 9, 0), 0u);
  // Too many: only as many as that.
  EXPECT_EQ(entries_to_trim(log, at(1), 3, 1), 1u);
  EXPECT_EQ(entries_to_trim(log, at(3), 3, 1), 2u);
  EXPECT_EQ(entries_to_trim(log, at(1), 3, 9), 3u);
}
TEST(HeldCount, UntilItIsTrimmed) {
  HeldCount h;
  h.begin(10, 10);
  h.count(35, 10);
  EXPECT_EQ(h.held(), 25u);
  h.begin(35, 10);  // the next interval: still ours
  EXPECT_EQ(h.held(), 25u);
  h.count(12, 10);
  EXPECT_EQ(h.held(), 2u);
  h.count(5, 10);
  EXPECT_EQ(h.held(), 0u);
  h.end();
  h.count(100, 10);
  EXPECT_EQ(h.held(), 0u);
}
// The usual length falls when the OSD gets more PGs.
TEST(HeldCount, NotWhatTheLogHadBefore) {
  HeldCount h;
  h.begin(5000, 5000);
  h.begin(5000, 3333);
  EXPECT_EQ(h.held(), 0u);
  h.count(5100, 3333);
  EXPECT_EQ(h.held(), 100u);
  h.count(4000, 3333);  // trimmed
  EXPECT_EQ(h.held(), 0u);
  h.count(4100, 3333);
  EXPECT_EQ(h.held(), 100u);
  HeldCount other;  // held by the primary before
  other.begin(40000, 5000);
  EXPECT_EQ(other.held(), 30000u);
}

// ---- a model

// Clients that write to a PG, and an OSD that applies what it does not find in its log.
// What is sent takes time: copies from before a change are still in the pipe when the OSD
// is in the next interval, answers are on their way when the connection is cut or the map
// comes. Objects are recovered, and clients told to keep writes to them. The log holds few
// entries, and with a limit it lets the oldest go, whoever's they are.
//
// No write is applied twice, unless its entry went for the limit, or it is the case that
// is not solved: applied and answered in one interval, trimmed, and only then is the
// answer lost.
struct Model {
  using Time = R::Time;
  static constexpr size_t kUsual = 4;
  static constexpr int kObjects = 3;
  struct Op {
    ceph_tid_t tid;
    uint32_t epoch;
    int attempt;
  };
  struct Answer {
    Time due;  // committed; then sent
    Op op;
    bool sent = false;
  };
  struct Client {
    std::shared_ptr<Conn> conn = std::make_shared<Conn>();
    uint32_t epoch = 1;
    std::optional<Time> map_comes;
    ceph_tid_t last = 0;
    std::map<ceph_tid_t, int> unanswered;  // by attempts
    std::set<int> waits_with;              // objects, as the client knows
    std::deque<Op> pipe;
    std::deque<Answer> answers;
  };
  struct Logged : Entry {
    int who;
    // Known from before the change, or by a copy from before it, or dropped: then it is
    // not the case that is not solved.
    bool comes_again = false;
  };

  Model(unsigned seed, uint64_t limit) : rng(seed), limit(limit), clients(3) { r.begin(log, since, now, 120s); }
  bool chance(int percent) { return int(rng() % 100) < percent; }
  auto ms(int most) { return std::chrono::milliseconds(rng() % most); }
  static int object(ceph_tid_t tid) { return tid % kObjects; }
  std::list<Logged>::iterator find(int who, ceph_tid_t tid) {
    return std::find_if(log.begin(), log.end(), [&](auto& e) { return e.who == who && e.reqid.tid == tid; });
  }

  void send(Client& c, ceph_tid_t tid) {
    int& n = c.unanswered[tid];
    if (c.waits_with.count(object(tid))) return;  // kept
    c.pipe.push_back({tid, c.epoch, ++n});
  }
  void send_all(Client& c) {
    for (auto& [tid, n] : std::map<ceph_tid_t, int>(c.unanswered)) send(c, tid);
  }

  void interval() {
    ++epoch;
    since = epoch;
    if (chance(30)) {  // another primary was there meanwhile
      r.clear();
      primary_since = epoch;
      // Then it tells its clients that they may go on, as they do with the other one.
      while (!waits.empty()) {
        const auto [i, o] = *waits.begin();
        recovered(i, o);
      }
    }
    for (size_t i = 0; i < clients.size(); ++i) {
      Client& c = clients[i];
      // What was not committed runs again, from the start; or it is dropped.
      std::deque<Op> again;
      std::erase_if(c.answers, [&](const Answer& a) {
        if (!a.sent) again.push_back(a.op);
        return !a.sent;
      });
      c.pipe.insert(c.pipe.begin(), again.begin(), again.end());
      if (!c.map_comes) c.map_comes = now + ms(8000);
    }
    for (auto& e : log) e.comes_again = true;
    r.begin(log, since, now, 120s);
  }
  void cut(Client& c) {
    c.conn->open = false;
    c.conn = std::make_shared<Conn>(c.conn->no + 1);
    c.pipe.clear();
    c.answers.clear();
    c.waits_with.clear();
    const int who = &c - clients.data();
    std::erase_if(waits, [&](auto& w) { return w.first == who; });
    send_all(c);
  }
  void recovered(int who, int o) {
    waits.erase({who, o});
    Client& c = clients[who];
    c.waits_with.erase(o);
    for (auto& [tid, n] : std::map<ceph_tid_t, int>(c.unanswered))
      if (object(tid) == o) send(c, tid);
  }

  void trim() {
    const uint64_t n = log.size();
    if (n <= kUsual) return;
    const uint64_t over = n > kUsual + limit ? n - kUsual - limit : 0;
    const uint64_t held = entries_to_trim(log, r.hold_from(), n - kUsual, 0);
    const uint64_t go = entries_to_trim(log, r.hold_from(), n - kUsual, over);
    for (uint64_t i = 0; i < go; ++i) {
      const auto& e = log.front();
      const bool forced = i >= held;
      const bool needed = e.comes_again && clients[e.who].unanswered.count(e.reqid.tid);
      ASSERT_TRUE(forced || !needed) << e.reqid << " is trimmed, and may come again";
      if (needed || clients[e.who].unanswered.count(e.reqid.tid)) excused.insert({e.who, e.reqid.tid});
      log.pop_front();
    }
    if (go > held) ASSERT_GE(log.size(), kUsual + limit) << "more was trimmed than the limit asks for";
  }

  void run_one(int who) {
    Client& c = clients[who];
    if (c.pipe.empty()) return;
    const Op op = c.pipe.front();
    c.pipe.pop_front();
    const osd_reqid_t q = req(who, op.tid);
    const auto e = find(who, op.tid);
    const std::string o = std::to_string(object(op.tid));
    const bool told = waits.count({who, object(op.tid)});
    if (!told && op.epoch < primary_since) return;
    if (told || chance(4)) {
      if (!told) {
        waits.insert({who, object(op.tid)});
        c.waits_with.insert(object(op.tid));
      }
      if (e != log.end()) e->comes_again = true;
      r.dropped(q, e != log.end() ? std::optional(e->version) : std::nullopt, o, op.attempt, c.conn, now);
      return;
    }
    r.looked_up(q, e != log.end() ? e->version : log.empty() ? eversion_t() : log.back().version, o, op.epoch, op.attempt,
                c.conn, now, [] { return true; });
    if (e == log.end()) {
      const int times = ++applied[{who, op.tid}];
      ASSERT_TRUE(times == 1 || excused.count({who, op.tid})) << q << " is applied again";
      log.push_back({{at(++version), q}, who, op.epoch < since});
      trim();
    } else if (op.epoch < since) {
      e->comes_again = true;
    }
    c.answers.push_back({now + (chance(80) ? ms(50) : ms(6000)), op});
  }

  void step() {
    now += ms(300);
    const int who = rng() % clients.size();
    Client& c = clients[who];
    if (chance(1)) interval();
    if (::testing::Test::HasFatalFailure()) return;
    if (chance(2)) cut(c);
    if (chance(5) && !waits.empty()) {
      auto w = waits.begin();
      std::advance(w, rng() % waits.size());
      const auto [i, o] = *w;
      recovered(i, o);
    }
    for (auto& k : clients) {
      if (k.map_comes && now >= *k.map_comes) {
        k.map_comes.reset();
        k.epoch = epoch;
        send_all(k);
      }
      // Commits, in order; what is sent arrives within a second.
      while (!k.answers.empty() && k.answers.front().due <= now) {
        Answer& a = k.answers.front();
        const int i = &k - clients.data();
        if (!a.sent) {
          a.sent = true;
          a.due = now + ms(1000);
          r.answered(req(i, a.op.tid), a.op.attempt, k.conn, now);
          continue;
        }
        const auto u = k.unanswered.find(a.op.tid);
        if (u != k.unanswered.end() && u->second == a.op.attempt) k.unanswered.erase(u);
        k.answers.pop_front();
      }
    }
    if (c.unanswered.size() < 12 && chance(60)) send(c, ++c.last);
    for (int i = 0; i < 2 && !::testing::Test::HasFatalFailure(); ++i) run_one(rng() % clients.size());
    r.tick(now, false,
           [&](const std::shared_ptr<Conn>& conn, const std::string& o, ceph_tid_t) {
             for (size_t i = 0; i < clients.size(); ++i)
               if (clients[i].conn == conn) return waits.count({int(i), std::stoi(o)}) > 0;
             return false;
           },
           [](auto&) { return false; });
  }

  std::mt19937 rng;
  const uint64_t limit;
  std::vector<Client> clients;
  std::list<Logged> log;
  std::map<std::pair<int, ceph_tid_t>, int> applied;
  std::set<std::pair<int, ceph_tid_t>> excused;
  std::set<std::pair<int, int>> waits;  // which client was told to wait with which object
  R r;
  Time now{1h};
  version_t version = 0;
  uint32_t epoch = 1, since = 1, primary_since = 1;
};

void run_model(uint64_t limit) {
  for (unsigned seed = 0; seed < 1000; ++seed) {
    Model m(seed, limit);
    for (int step = 0; step < 1500; ++step) {
      m.step();
      ASSERT_FALSE(::testing::Test::HasFatalFailure()) << "seed " << seed << " step " << step;
    }
  }
}
TEST(ResentModel, NothingTwice) { run_model(1 << 20); }
TEST(ResentModel, NothingTwiceUpToTheLimit) { run_model(8); }

}  // namespace
}  // namespace nvosd::osd
