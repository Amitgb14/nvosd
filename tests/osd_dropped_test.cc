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
  d.drop("o", a, 5, 10, 0);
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

TEST(Dropped, AgainAndAgain) {
  Dropped d;
  const auto a = std::make_shared<Conn>();
  d.drop("o", a, 5, 10, 0);
  d.drop("o", a, 6, 10, 0);  // (past the failsafe ratio, before the lock)
  EXPECT_EQ(d.size(), 2u);
  d.full_in_map(12);
  // It is back, and there is no room still: it waits for the next flag.
  EXPECT_TRUE(d.may_run("o", a, 5, 13));
  d.drop("o", a, 5, 13, 0);
  EXPECT_FALSE(d.may_run("o", a, 6, 13));
  d.full_in_map(15);
  // Dropped again before it had the lock.
  d.drop("o", a, 5, 16, 0);
  EXPECT_FALSE(d.may_run("o", a, 6, 16));
  // An older one is dropped after a younger one: that is first now.
  d.drop("o", a, 4, 16, 0);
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
  d.drop("o", a, 5, 10, 0);
  d.full_in_map(11);
  d.drop("o", a, 6, 12, 0);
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
  d.drop("o", a, 5, 10, 11);
  EXPECT_FALSE(d.may_run("o", a, 6, 10));
  EXPECT_TRUE(d.may_run("o", a, 6, 12));  // 5 was given up
  EXPECT_TRUE(d.empty());
  // The client's had it as well: one that is yet to come counts.
  d.drop("o", a, 7, 11, 11);
  EXPECT_FALSE(d.may_run("o", a, 8, 11));
  d.full_in_map(12);
  EXPECT_FALSE(d.may_run("o", a, 8, 11));
  EXPECT_TRUE(d.may_run("o", a, 8, 12));
}

// What the client gave up, or a client that went, leaves nothing behind.
TEST(Dropped, NothingIsLeft) {
  Dropped d;
  auto a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
  for (int i = 0; i < 100; ++i) {
    d.drop("o" + std::to_string(i), a, i, 10, 0);
    d.drop("o" + std::to_string(i), b, i, 10, 0);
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
struct Pg {
  struct Op {
    int client;
    uint64_t tid;
    std::string oid;
    uint32_t epoch;
    int size;
    bool resent;  // else FULL_TRY
    Conns conn;
    bool ahead = false;  // FULL_TRY, sent while the client itself held others back
  };
  struct Client {
    uint32_t epoch = 1;
    uint64_t tid = 0;
    Conns conn = std::make_shared<Conn>();
    std::map<uint64_t, Op> open;   // no answer yet
    std::set<uint64_t> unsent;     // of those: paused
    std::deque<Op> wire;           // on their way to the OSD
    std::map<std::string, std::vector<uint64_t>> applied;
  };
  std::mt19937 rng;
  std::vector<Client> clients{3};
  std::vector<bool> flag{false, false};  // by epoch
  std::map<std::string, std::deque<Op>> locks;
  std::set<std::pair<int, uint64_t>> logged, refused;
  Dropped dropped;
  uint32_t osd_epoch = 1;
  int room = 50, drops = 0, behind = 0;
  bool must_show = false;

  explicit Pg(int seed) : rng(seed) {}
  unsigned roll(unsigned n) { return rng() % n; }
  void send(Client& c, Op op) {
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
    c.conn = std::make_shared<Conn>();
    c.wire.clear();
    for (auto& [tid, op] : c.open)
      if (!op.resent || !flag[c.epoch]) c.unsent.insert(tid);
    if (!flag[c.epoch]) resend(c);
    else
      for (auto& [tid, op] : c.open)
        if (!op.resent) send(c, op), c.unsent.erase(tid);
  }
  void drop(const Op& op) {
    ++drops;
    must_show = true;
    dropped.drop(op.oid, op.conn, op.tid, op.epoch, flag[osd_epoch] ? osd_epoch : 0);
  }
  void arrive(Client& c) {
    if (c.wire.empty() || c.wire.front().epoch > osd_epoch) return;
    Op op = c.wire.front();
    c.wire.pop_front();
    if (room <= 0 && op.resent) return drop(op);  // the failsafe ratio
    locks[op.oid].push_back(op);
  }
  // (Not over a connection that broke: the client sends it again.)
  void answer(const Op& op) {
    auto& c = clients[op.client];
    if (op.conn == c.conn) c.open.erase(op.tid);
  }
  void refuse(const Op& op) {
    if (op.conn != clients[op.client].conn) refused.insert({op.client, op.tid});
    answer(op);
  }
  void run(std::deque<Op>& q) {
    if (q.empty()) return;
    Op op = q.front();
    if (logged.count({op.client, op.tid})) answer(op);
    else if (!dropped.may_run(op.oid, op.conn, op.tid, op.epoch)) {
      ++behind;
      if (!op.resent) refuse(op);
    } else if (op.size > room) {
      if (op.resent) drop(op);
      else refuse(op);
    } else {
      room -= op.size;
      logged.insert({op.client, op.tid});
      auto& a = clients[op.client].applied[op.oid];
      // (One refused, and sent again as it did not hear of it, comes when it comes.)
      const bool late = refused.count({op.client, op.tid});
      EXPECT_TRUE(late || a.empty() || a.back() < op.tid) << op.oid << " of client " << op.client << ": " << a.back()
                                                  << " before " << op.tid;
      if (!op.ahead && !late) a.push_back(op.tid);
      answer(op);
    }
    q.pop_front();
    dropped.op_came(op.conn, op.epoch, [&](const std::string& o) { return !locks[o].empty(); });
  }
  void osd_map() {
    if (osd_epoch + 1 >= flag.size()) return;
    if (flag[++osd_epoch]) dropped.full_in_map(osd_epoch);
    dropped.remove_closed();
  }
  void monitor() {
    const bool on = must_show;
    must_show = false;
    if (on || flag.back()) flag.push_back(on);
  }
  void step(bool quiet) {
    auto& c = clients[roll(clients.size())];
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
TEST(Dropped, OrderMatchesTheClients) {
  int drops = 0, behind = 0;
  for (int seed = 0; seed < 3000 && !HasFailure(); ++seed) {
    SCOPED_TRACE(seed);
    Pg pg(seed);
    for (int i = 0; i < 1500; ++i) pg.step(false);
    // Room for all, and no more writes: every one is answered.
    pg.room = 1 << 20;
    for (int i = 0; i < 20000; ++i) pg.step(true);
    for (auto& c : pg.clients) EXPECT_TRUE(c.open.empty()) << c.open.size() << " hang";
    // One more write of each client, and nothing is left.
    for (size_t i = 0; i < pg.clients.size(); ++i) pg.new_op(i);
    for (int i = 0; i < 2000; ++i) pg.step(true);
    pg.dropped.remove_closed();  // (as with each map)
    EXPECT_EQ(pg.dropped.size(), 0u);
    drops += pg.drops;
    behind += pg.behind;
  }
  EXPECT_GT(drops, 10000);
  EXPECT_GT(behind, 1000);
}

}  // namespace
