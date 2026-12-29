// The order of a client's writes to an object when some are dropped for want of
// room (osd/dropped.h, #98).
#include <gtest/gtest.h>

#include <algorithm>
#include <deque>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "osd/backoff.h"
#include "osd/dropped.h"

namespace {

struct Conn {};
using Conns = std::shared_ptr<Conn>;
using Dropped = nvosd::osd::DroppedWrites<std::string, Conn>;
const auto idle = [](const std::string&) { return false; };

// The case of the review: 1 MiB without room, then 4 KiB with room.
TEST(Dropped, ALaterWriteDoesNotPass) {
  Dropped d;
  const auto a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
  EXPECT_TRUE(d.may_run("o", a, 1, 10));
  d.drop("o", a, 5, 10, 0, false);
  EXPECT_FALSE(d.may_run("o", a, 6, 10));
  EXPECT_FALSE(d.may_run("o", a, 7, 11));  // (a newer map, without the flag)
  EXPECT_TRUE(d.may_run("o", a, 4, 10));   // an older one that waited
  EXPECT_FALSE(d.may_run("o", a, 6, 10));
  // Others do not wait for it.
  EXPECT_TRUE(d.may_run("o", b, 6, 10));
  EXPECT_TRUE(d.may_run("p", a, 6, 10));
  // The flag comes and goes. The first copy of 6 still waits for the lock.
  d.full_in_map(12);
  d.full_in_map(13);
  EXPECT_FALSE(d.may_run("o", a, 6, 11));
  EXPECT_TRUE(d.may_run("o", a, 5, 14));
  EXPECT_TRUE(d.empty());
  EXPECT_TRUE(d.may_run("o", a, 6, 14));
}

TEST(Dropped, Marked) {
  Dropped d;
  const auto a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
  EXPECT_FALSE(d.marked("o", a, 5));
  d.drop("o", a, 5, 10, 0, false);
  EXPECT_TRUE(d.marked("o", a, 5));
  EXPECT_FALSE(d.marked("o", a, 6));
  EXPECT_FALSE(d.marked("o", b, 5));
  EXPECT_FALSE(d.marked("p", a, 5));
  EXPECT_TRUE(d.may_run("o", a, 5, 12));  // it is back
  EXPECT_FALSE(d.marked("o", a, 5));
}
TEST(Dropped, AgainAndAgain) {
  Dropped d;
  const auto a = std::make_shared<Conn>();
  d.drop("o", a, 5, 10, 0, false);
  d.drop("o", a, 6, 10, 0, false);  // (past the failsafe ratio, before the lock)
  EXPECT_EQ(d.size(), 2u);
  d.full_in_map(12);
  // It is back, and there is no room still: it waits for the next flag.
  EXPECT_TRUE(d.may_run("o", a, 5, 13));
  d.drop("o", a, 5, 13, 0, false);
  EXPECT_FALSE(d.may_run("o", a, 6, 13));
  d.full_in_map(15);
  // Dropped again before it had the lock.
  d.drop("o", a, 5, 16, 0, false);
  EXPECT_FALSE(d.may_run("o", a, 6, 16));
  // An older one is dropped after a younger one: that is first now.
  d.drop("o", a, 4, 16, 0, false);
  EXPECT_FALSE(d.may_run("o", a, 5, 16));
  d.full_in_map(17);
  EXPECT_TRUE(d.may_run("o", a, 4, 18));
  EXPECT_TRUE(d.may_run("o", a, 5, 18));
  EXPECT_TRUE(d.may_run("o", a, 6, 18));
  EXPECT_TRUE(d.empty());
}

// 6 is dropped as it comes, and 5 comes back: 7, which waited for the lock
// meanwhile, must wait for 6 too.
TEST(Dropped, EachHasItsMark) {
  Dropped d;
  const auto a = std::make_shared<Conn>();
  d.drop("o", a, 5, 10, 0, false);
  d.full_in_map(11);
  d.drop("o", a, 6, 12, 0, false);
  EXPECT_TRUE(d.may_run("o", a, 5, 12));
  EXPECT_FALSE(d.may_run("o", a, 7, 12));
  EXPECT_TRUE(d.may_run("o", a, 6, 14));
  EXPECT_TRUE(d.may_run("o", a, 7, 12));
  EXPECT_TRUE(d.empty());
}

// The map had the flag already, but not the client's.
TEST(Dropped, FlagInOurMap) {
  Dropped d;
  const auto a = std::make_shared<Conn>();
  d.drop("o", a, 5, 10, 11, false);
  EXPECT_FALSE(d.may_run("o", a, 6, 10));
  EXPECT_TRUE(d.may_run("o", a, 6, 12));  // 5 was given up
  EXPECT_TRUE(d.empty());
}

// The client's map had it as well: it was told to wait, and may go on (#13). The
// flag is there, so perhaps no other comes: the next map counts, whatever is in it.
TEST(Dropped, FlagInTheClientsMap) {
  Dropped d;
  const auto a = std::make_shared<Conn>();
  for (uint32_t ours : {11, 0}) {  // (0: it is gone from ours)
    d.drop("o", a, 7, 11, ours, true);
    EXPECT_FALSE(d.may_run("o", a, 8, 11));  // sent together with it
    EXPECT_TRUE(d.may_run("o", a, 8, 12));   // 7 was given up
    EXPECT_TRUE(d.empty());
  }
  // Dropped before, and dropped again with the flag.
  d.drop("o", a, 7, 10, 0, false);
  d.drop("o", a, 7, 11, 11, true);
  EXPECT_FALSE(d.may_run("o", a, 8, 11));
  EXPECT_TRUE(d.may_run("o", a, 8, 12));
  d.drop("o", a, 7, 10, 11, false);
  d.drop("o", a, 7, 11, 11, true);
  EXPECT_FALSE(d.may_run("o", a, 8, 11));
  EXPECT_TRUE(d.may_run("o", a, 7, 12));  // it is back
  EXPECT_TRUE(d.empty());
}

// What the client gave up, or a client that went, leaves nothing behind.
TEST(Dropped, NothingIsLeft) {
  Dropped d;
  auto a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
  for (int i = 0; i < 100; ++i) {
    d.drop("o" + std::to_string(i), a, i, 10, 0, false);
    d.drop("o" + std::to_string(i), b, i, 10, 0, false);
  }
  EXPECT_EQ(d.size(), 200u);
  d.op_came(a, 99, idle);  // no flag yet: they are to come
  EXPECT_EQ(d.size(), 200u);
  d.full_in_map(12);
  d.op_came(a, 11, idle);
  EXPECT_EQ(d.size(), 200u);
  d.op_came(a, 13, [](const std::string& o) { return o == "o7"; });  // copies wait there
  EXPECT_EQ(d.size(), 101u);
  EXPECT_FALSE(d.may_run("o7", a, 8, 10));
  d.keep([](const std::string& o) { return o == "o7" || o == "o8"; });  // a split
  EXPECT_EQ(d.size(), 3u);
  b.reset();
  d.remove_closed();
  EXPECT_EQ(d.size(), 1u);
  a.reset();
  d.remove_closed();
  EXPECT_TRUE(d.empty());
}

// An OSD's PG and its clients, as Osd::execute and Objecter have it: a client
// sees the maps one by one and late; in one with the flag, or after it, it takes
// all writes that have no answer and sends them again, in their first order,
// once the flag is gone. (FULL_TRY ones it goes on sending meanwhile: those pass by
// its own doing.) Connections break, writes are given up. In the end each
// write is there once, in order, or was refused, or given up; nothing hangs.
//
// backoffs: clients are also told to wait with an object, or with the PG
// (osd/backoff.h, #13), and what they send again then is dropped until they know.
// When they may go on they send all they have for it, in order: also writes that
// the full flag holds back, which come with a map that has it.
struct Pg {
  using Waits = nvosd::osd::Backoffs<Conn, int, std::string>;
  struct Op {
    int client;
    uint64_t tid;
    std::string oid;
    uint32_t epoch;
    int size;
    bool resent;  // else FULL_TRY
    Conns conn;
    bool ahead = false;  // FULL_TRY, sent while the client itself held others back
    uint64_t ack = 0;    // no op: the client knows that it is to wait
    bool kept = false;   // the client was told to keep it, and sends it again
    bool started = false;
  };
  struct Client {
    uint32_t epoch = 1;
    uint64_t tid = 0;
    Conns conn = std::make_shared<Conn>();
    std::map<uint64_t, Op> open;   // no answer yet
    std::set<uint64_t> unsent;     // of those: paused
    std::deque<Op> wire;           // on their way to the OSD
    std::deque<std::pair<bool, Waits::Backoff>> told;  // on their way back: wait, or go on
    std::map<uint64_t, Waits::Backoff> waits;
    std::map<std::string, std::vector<uint64_t>> applied;
  };
  std::mt19937 rng;
  std::vector<Client> clients{3};
  std::vector<bool> flag{false, false};  // by epoch
  std::map<std::string, std::deque<Op>> locks;
  std::set<std::pair<int, uint64_t>> logged, refused, failed;
  Dropped dropped;
  const bool with_backoffs;
  Waits backoffs{0, 1, 2};
  std::set<std::string> missing;
  bool serves = true;
  uint32_t osd_epoch = 1, must_show = 0;  // (FullReport: a flag from this epoch on)
  int room = 50, drops = 0, behind = 0, kept = 0, kept_late = 0, in_flag = 0;

  explicit Pg(int seed, bool waits) : rng(seed), with_backoffs(waits) {}
  unsigned roll(unsigned n) { return rng() % n; }
  void send(Client& c, Op op) {
    for (auto& [id, b] : c.waits)
      if (b.contains(0, op.oid)) return;
    op.epoch = c.epoch;
    op.conn = c.conn;
    op.ahead = !op.resent && flag[c.epoch];
    c.wire.push_back(op);
  }
  void new_op(int i) {
    auto& c = clients[i];
    Op op{i, ++c.tid, "o" + std::to_string(roll(3)), 0, roll(3) ? 1 : 20, roll(8) != 0, nullptr};
    c.open[op.tid] = op;
    if (op.resent && flag[c.epoch]) c.unsent.insert(op.tid);
    else send(c, op);
  }
  void next_map(Client& c) {
    if (c.epoch + 1 >= flag.size()) return;
    const bool was = flag[c.epoch];
    const bool is = flag[++c.epoch];
    for (auto& [tid, op] : c.open)
      if (op.resent && (was || is)) c.unsent.insert(tid);
    if (!is) resend(c);
  }
  void resend(Client& c) {
    for (auto tid : c.unsent)
      if (auto it = c.open.find(tid); it != c.open.end()) send(c, it->second);
    c.unsent.clear();
  }
  void reset(Client& c) {
    backoffs.forget(c.conn.get());
    c.conn = std::make_shared<Conn>();
    c.wire.clear();
    c.told.clear();
    c.waits.clear();
    for (auto& [tid, op] : c.open)
      if (!op.resent || !flag[c.epoch]) c.unsent.insert(tid);
    if (!flag[c.epoch]) resend(c);
    else
      for (auto& [tid, op] : c.open)
        if (!op.resent) send(c, op), c.unsent.erase(tid);
  }
  void drop(const Op& op) {
    ++drops;
    must_show = osd_epoch;
    if (flag[op.epoch]) ++in_flag;
    dropped.drop(op.oid, op.conn, op.tid, op.epoch, flag[osd_epoch] ? osd_epoch : 0, flag[op.epoch]);
  }
  // Osd::tell_to_wait
  void tell_to_wait(Client& c, const Op& op, bool all) {
    all = all || backoffs.crowded(op.conn.get(), 0);
    Waits::Backoff b;
    b.conn = op.conn;
    b.pg = 0;
    b.begin = all ? "" : op.oid;
    b.end = all ? "~" : op.oid;
    if (all)
      for (auto& o : backoffs.join(op.conn.get(), 0)) c.told.push_back({false, o});
    const auto* n = backoffs.add(b);
    if (!n) return;
    c.told.push_back({true, *n});
    for (auto& [o, q] : locks)
      for (auto& w : q) w.kept = w.kept || (w.conn == op.conn && n->contains(0, o));
  }
  void go_on() {
    auto ready = [&](const Waits::Backoff& b) { return serves && (!b.one() || !missing.count(b.begin)); };
    for (auto& b : backoffs.release(ready))
      for (auto& c : clients)
        if (c.conn == b.conn) c.told.push_back({false, b});
  }
  // Objecter::handle_osd_backoff
  void hear(Client& c) {
    if (c.told.empty()) return;
    auto [wait, b] = c.told.front();
    c.told.pop_front();
    if (wait) {
      c.waits[b.id] = b;
      Op ack{};
      ack.epoch = 1;
      ack.conn = c.conn;
      ack.ack = b.id + 1;
      c.wire.push_back(ack);
    } else if (c.waits.erase(b.id)) {
      for (auto& [tid, op] : c.open)
        if (b.contains(0, op.oid)) send(c, op);
    }
  }
  void arrive(Client& c) {
    if (c.wire.empty() || c.wire.front().epoch > osd_epoch) return;
    Op op = c.wire.front();
    c.wire.pop_front();
    if (op.ack) {
      if (Waits::Backoff b; backoffs.ack(op.conn.get(), op.ack - 1, &b)) c.told.push_back({false, b});
      return;
    }
    if (backoffs.blocks(op.conn.get(), 0, op.oid)) return void(++kept);
    if (!serves) return tell_to_wait(c, op, true);
    if (room <= 0 && op.resent) return drop(op);  // the failsafe ratio
    if (missing.count(op.oid) && !logged.count({op.client, op.tid})) return tell_to_wait(c, op, false);
    locks[op.oid].push_back(op);
  }
  // (Not over a connection that broke: the client sends it again.)
  void answer(const Op& op) {
    auto& c = clients[op.client];
    if (op.conn == c.conn) c.open.erase(op.tid);
  }
  void refuse(const Op& op) {
    (op.conn != clients[op.client].conn ? refused : failed).insert({op.client, op.tid});
    answer(op);
  }
  // In two steps: between them it reads, or asks for room.
  void run(std::deque<Op>& q) {
    if (q.empty()) return;
    Op& op = q.front();
    if (!op.started && starts(op)) {
      op.started = true;
      return;
    }
    if (op.started) finish(op);
    q.pop_front();
  }
  bool starts(const Op& op) {
    if (logged.count({op.client, op.tid})) return answer(op), false;
    if (op.kept) return false;
    const bool may = dropped.may_run(op.oid, op.conn, op.tid, op.epoch);
    dropped.op_came(op.conn, op.epoch, [&](const std::string& o) { return !locks[o].empty(); });
    if (may) return true;
    ++behind;
    if (!op.resent) refuse(op);
    return false;
  }
  void finish(const Op& op) {
    if (op.size > room) {
      if (op.kept) ++kept_late;
      else if (op.resent) drop(op);
      else refuse(op);
      return;
    }
    room -= op.size;
    logged.insert({op.client, op.tid});
    auto& a = clients[op.client].applied[op.oid];
    // (One refused, and sent again as it did not hear of it, comes when it comes.)
    const bool late = refused.count({op.client, op.tid});
    EXPECT_TRUE(late || a.empty() || a.back() < op.tid) << op.oid << " of client " << op.client << ": " << a.back()
                                                << " before " << op.tid;
    EXPECT_FALSE(failed.count({op.client, op.tid})) << op.tid << " runs, though its client was told that it failed";
    if (!op.ahead && !late) a.push_back(op.tid);
    answer(op);
  }
  void osd_map() {
    if (osd_epoch + 1 >= flag.size()) return;
    if (flag[++osd_epoch]) dropped.full_in_map(osd_epoch);
    dropped.remove_closed();
  }
  void monitor() {
    // It is said until a map from then on has shown it.
    const bool on = must_show && std::find(flag.begin() + must_show, flag.end(), true) == flag.end();
    must_show = 0;
    // (It stays for a while: what counts here is sent while it is there.)
    if (on || (flag.back() && (!with_backoffs || roll(10) == 0))) flag.push_back(on);
  }
  void step(bool quiet) {
    auto& c = clients[roll(clients.size())];
    if (with_backoffs) {
      hear(clients[roll(clients.size())]);
      if (!quiet && roll(60) == 0) {
        if (roll(3) == 0) serves = false;
        else missing.insert("o" + std::to_string(roll(3)));
      }
      if (quiet || roll(20) == 0) {
        serves = true;
        missing.clear();
        go_on();
      }
    }
    switch (roll(quiet ? 12 : 16)) {
      case 0: case 1: case 2: arrive(c); break;
      case 3: case 4: case 5: run(locks["o" + std::to_string(roll(3))]); break;
      case 6: next_map(c); break;
      case 7: osd_map(); break;
      case 8: monitor(); break;
      case 9: if (roll(4) == 0) room += 25; break;  // something is deleted
      case 12: if (roll(10) == 0) reset(c); break;
      case 13:  // given up (a time limit)
        if (!c.open.empty() && roll(5) == 0) {
          auto it = c.open.begin();
          c.unsent.erase(it->first);
          c.open.erase(it);
        }
        break;
      case 14: case 15: new_op(&c - &clients[0]); break;
    }
  }
};
void order_matches(bool with_backoffs) {
  int drops = 0, behind = 0, kept = 0, kept_late = 0, in_flag = 0;
  for (int seed = 0; seed < 3000 && !::testing::Test::HasFailure(); ++seed) {
    SCOPED_TRACE(seed);
    Pg pg(seed, with_backoffs);
    // Half of them end when a write was dropped that came with the flag in its
    // client's map, and with the clients giving up all they have (a time limit).
    for (int i = 0, was = 0; i < 1500 && (seed % 2 == 0 || i < 500 || pg.in_flag == was); ++i) {
      was = pg.in_flag;
      pg.step(false);
    }
    if (seed % 2)
      for (auto& c : pg.clients) c.open.clear(), c.unsent.clear();
    // Room for all, and no more writes: every one is answered.
    pg.room = 1 << 20;
    for (int i = 0; i < 20000; ++i) pg.step(true);
    for (auto& c : pg.clients) EXPECT_TRUE(c.open.empty()) << c.open.size() << " hang";
    // More writes of each client: none waits for one that nobody sends again.
    for (size_t i = 0; i < pg.clients.size(); ++i)
      for (int n = 0; n < 8; ++n) pg.new_op(i);
    for (int i = 0; i < 4000; ++i) pg.step(true);
    for (auto& c : pg.clients) EXPECT_TRUE(c.open.empty()) << c.open.size() << " of the last hang";
    // And nothing is left once each has sent one with no other on its way.
    for (size_t i = 0; i < pg.clients.size(); ++i) {
      pg.new_op(i);
      for (int n = 0; n < 1000; ++n) pg.step(true);
    }
    pg.dropped.remove_closed();  // (as with each map)
    EXPECT_EQ(pg.dropped.size(), 0u);
    EXPECT_TRUE(pg.backoffs.empty());
    drops += pg.drops;
    behind += pg.behind;
    kept += pg.kept;
    kept_late += pg.kept_late;
    in_flag += pg.in_flag;
  }
  EXPECT_GT(drops, 10000);
  EXPECT_GT(behind, 1000);
  EXPECT_EQ(with_backoffs, kept > 1000);
  EXPECT_EQ(with_backoffs, kept_late > 100);
  EXPECT_EQ(with_backoffs, in_flag > 100);
}
TEST(Dropped, OrderMatchesTheClients) { order_matches(false); }
TEST(Dropped, OrderMatchesWhenToldToWaitToo) { order_matches(true); }

}  // namespace
