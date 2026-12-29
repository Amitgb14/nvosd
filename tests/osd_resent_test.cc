// Which entries of a PG log stay for writes that clients may send again (resent.h).
#include <gtest/gtest.h>

#include <deque>
#include <list>
#include <random>

#include "osd/resent.h"

using namespace std::chrono_literals;

namespace nvosd::osd {
namespace {

struct Conn {
  bool open = true;
  bool closed() const { return !open; }
};
using R = Resent<Conn>;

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
  std::shared_ptr<Conn> a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
  std::list<Entry> log;
  void add(version_t v, osd_reqid_t q) { log.push_back({at(v), q}); }
  void begin() { r.begin(log, now, 120s); }
  void comes(int client, ceph_tid_t tid, bool there = false, bool all = true) {
    r.looked_up(req(client, tid), there, now, [=] { return all; });
  }
  void later(R::Duration d, bool paused = false) { now += d, r.tick(now, paused); }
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
  comes(1, 3), comes(1, 11);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(3, 1000);  // who is that?
  comes(1, 13);
  EXPECT_EQ(r.hold_from(), at(2));
  comes(2, 6);
  EXPECT_EQ(r.hold_from(), kNone);
}
// Found: the answer to it can be lost as well.
TEST_F(ResentUnit, TheSecondAnswerIsLost) {
  add(1, req(1, 10));
  begin();
  comes(1, 10, true);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 11);
  later(1s);
  EXPECT_EQ(r.hold_from(), at(1));
  later(1s);
  EXPECT_FALSE(r.holds());
  begin();  // the next interval, with the entry still there
  EXPECT_EQ(r.hold_from(), at(1));
}
TEST_F(ResentUnit, OfWhichNothingComes) {
  add(1, req(1, 10)), add(2, req(2, 10));
  begin();
  later(119s);
  comes(2, 1);  // it is still sending
  EXPECT_EQ(r.hold_from(), at(1));
  later(1s);
  EXPECT_EQ(r.hold_from(), at(2));
  later(118s);
  EXPECT_TRUE(r.holds());
  later(1s);
  EXPECT_FALSE(r.holds());
}
// While writes are paused (a flag, a full pool) it holds back some, and later ones that
// are no usual writes pass them.
TEST_F(ResentUnit, WritesArePaused) {
  add(1, req(1, 10));
  begin();
  comes(1, 20, false, false);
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
  r.dropped(req(1, 10), at(1), a, now);
  comes(1, 11);
  EXPECT_EQ(r.hold_from(), at(1));
  later(1000s);  // told to wait, and connected: it comes however late
  EXPECT_EQ(r.hold_from(), at(1));
  begin();  // over an interval change, too
  comes(2, 2);
  comes(1, 12);
  EXPECT_EQ(r.hold_from(), at(1));
  comes(1, 10, true);
  later(30s);
  EXPECT_FALSE(r.holds());
}
TEST_F(ResentUnit, DroppedAndItsConnectionIsCut) {
  add(1, req(1, 10));
  begin();
  r.dropped(req(1, 10), at(1), a, now);
  comes(1, 11);
  a->open = false;
  later(1s);  // from now on it is waited for as after a change
  comes(1, 9);
  later(119s);
  EXPECT_TRUE(r.holds());
  later(1s);
  EXPECT_FALSE(r.holds());
}
// Applied in this interval, sent again on a new connection, and dropped.
TEST_F(ResentUnit, DroppedOneOfThisInterval) {
  begin();
  r.dropped(req(1, 10), at(7), a, now);
  EXPECT_EQ(r.hold_from(), at(7));
  r.dropped(req(1, 9), at(4), a, now);
  EXPECT_EQ(r.hold_from(), at(4));
  comes(1, 9, true), comes(1, 10, true);
  later(30s);
  EXPECT_FALSE(r.holds());
  // Its entry is not in the log of the next one.
  r.dropped(req(1, 9), at(4), a, now);
  begin();
  EXPECT_FALSE(r.holds());
}
// The same primary, and a client whose answers arrived long ago.
TEST_F(ResentUnit, IdleAtTheChange) {
  add(1, req(1, 10)), add(2, req(2, 10)), add(3, req(3, 10)), add(4, req(4, 10));
  r.answered(req(1, 10), a, now);
  r.answered(req(2, 10), a, now);
  r.answered(req(3, 10), b, now);
  now += 29s;
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
  now += 1s;
  r.unanswered(req(2, 11));  // one is under way
  begin();
  EXPECT_EQ(r.hold_from(), at(2));
  comes(2, 10);
  EXPECT_EQ(r.hold_from(), at(4));  // of which we know nothing
  b->open = false;  // perhaps the answer was still on the way
  begin();
  comes(2, 10);
  EXPECT_EQ(r.hold_from(), at(3));
  r.clear();  // another primary was there
  begin();
  EXPECT_EQ(r.hold_from(), at(1));
}
TEST_F(ResentUnit, GivenUpUntilTheNextInterval) {
  add(1, req(1, 10));
  begin();
  r.give_up();
  EXPECT_FALSE(r.holds());
  r.dropped(req(1, 10), at(1), a, now);
  EXPECT_FALSE(r.holds());
  begin();
  EXPECT_TRUE(r.holds());
}
// Too many are held: those of clients that have sent all again go first.
TEST_F(ResentUnit, AnsweredOnesGoFirst) {
  add(1, req(1, 10)), add(2, req(2, 10)), add(3, req(3, 10));
  begin();
  comes(1, 10, true);
  comes(3, 10, true);
  r.dropped(req(3, 10), at(3), a, now);
  EXPECT_EQ(r.waits_for(), std::pair(size_t(3), size_t(1)));
  r.let_answered_go();
  EXPECT_EQ(r.hold_from(), at(2));
  comes(2, 11);
  EXPECT_EQ(r.hold_from(), at(3));  // told to wait again
}
TEST_F(ResentUnit, EntriesBefore) {
  for (int i = 1; i <= 5; ++i) add(i, req(1, i));
  EXPECT_EQ(entries_before(log, kNone, 3), 3u);
  EXPECT_EQ(entries_before(log, at(1), 3), 0u);
  EXPECT_EQ(entries_before(log, at(3), 3), 2u);
  EXPECT_EQ(entries_before(log, at(5), 3), 3u);
  EXPECT_EQ(entries_before(log, at(9), 9), 5u);
  EXPECT_EQ(entries_before(std::list<Entry>(), at(9), 9), 0u);
}

// Clients that write, wait with some, lose answers and connections; the log keeps four
// entries. Whatever comes, no write is applied twice.
TEST(ResentModel, NothingTwice) {
  for (unsigned seed = 0; seed < 300; ++seed) {
    std::mt19937 rng(seed);
    auto chance = [&](int percent) { return int(rng() % 100) < percent; };
    struct Client {
      std::shared_ptr<Conn> conn = std::make_shared<Conn>();
      ceph_tid_t last = 0;
      std::set<ceph_tid_t> unanswered;   // it sends these again
      std::deque<ceph_tid_t> to_send;    // in order
      std::set<ceph_tid_t> waits;        // told to keep them
    };
    std::vector<Client> clients(3);
    std::list<Entry> log;
    std::map<std::pair<int, ceph_tid_t>, int> applied;
    R r;
    R::Time now{1h};
    version_t v = 0;
    auto interval = [&] {
      if (chance(30)) r.clear();
      r.begin(log, now, 120s);
      for (auto& c : clients) {
        c.to_send.assign(c.unanswered.begin(), c.unanswered.end());
        c.waits.clear();
      }
    };
    for (int step = 0; step < 1500; ++step) {
      const int who = rng() % clients.size();
      Client& c = clients[who];
      if (chance(2)) {
        interval();
      } else if (chance(2)) {
        // A new connection.
        c.conn->open = false;
        c.conn = std::make_shared<Conn>();
        interval();  // (without one, what is applied and not answered is known as long as before)
      } else if (chance(5)) {
        for (auto t : c.waits) c.to_send.push_front(t);
        std::sort(c.to_send.begin(), c.to_send.end());
        c.waits.clear();
      } else {
        if (c.to_send.empty()) {
          if (c.unanswered.size() > 12) continue;
          c.unanswered.insert(++c.last);
          c.to_send.push_back(c.last);
        }
        const ceph_tid_t tid = c.to_send.front();
        c.to_send.pop_front();
        const osd_reqid_t q = req(who, tid);
        const auto in_log = std::find_if(log.begin(), log.end(), [&](auto& e) { return e.reqid == q; });
        if (chance(10)) {
          c.waits.insert(tid);
          if (in_log != log.end()) r.dropped(q, in_log->version, c.conn, now);
          continue;
        }
        r.looked_up(q, in_log != log.end(), now, [] { return true; });
        if (in_log == log.end()) {
          const int times = ++applied[{who, tid}];
          ASSERT_EQ(times, 1) << "seed " << seed << " step " << step << " client " << who << " tid " << tid;
          log.push_back({at(++v), q});
          const uint64_t n = log.size() > 4 ? entries_before(log, r.hold_from(), log.size() - 4) : 0;
          for (uint64_t i = 0; i < n; ++i) {
            // (An answer that is lost, and only later is there a change: it is known as
            // long as the log is, and is not looked at here.)
            const auto& e = log.front();
            if (clients[e.reqid.name.num()].unanswered.count(e.reqid.tid)) {
              clients[e.reqid.name.num()].unanswered.erase(e.reqid.tid);
              auto& s = clients[e.reqid.name.num()].to_send;
              ASSERT_EQ(std::count(s.begin(), s.end(), e.reqid.tid), 0)
                  << "seed " << seed << " step " << step << ": " << e.reqid << " is trimmed, and comes again";
              ASSERT_EQ(clients[e.reqid.name.num()].waits.count(e.reqid.tid), 0u)
                  << "seed " << seed << " step " << step << ": " << e.reqid << " is trimmed, and its client keeps it";
            }
            log.pop_front();
          }
        }
        if (chance(60)) {
          c.unanswered.erase(tid);
          r.answered(q, c.conn, now);
        }
      }
      now += std::chrono::milliseconds(rng() % 400);
      r.tick(now, false);
    }
  }
}

}  // namespace
}  // namespace nvosd::osd
