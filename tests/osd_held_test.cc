// The order of client ops that wait for their PG or for an object
// (osd/held.h): each at the steps of osd.cc and recovery.cc at which a later
// op could get ahead.
#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <random>
#include <set>
#include <string>

#include "osd/held.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "rt/task.h"

using namespace nvosd;
using namespace nvosd::osd;
using namespace std::chrono_literals;

namespace {

struct Conn {
  bool closed = false;
};
struct Op {
  int id;
  std::string oid;
  bool read = false;
  std::shared_ptr<Conn> conn = std::make_shared<Conn>();
};
using Ids = std::vector<int>;

// One PG, with what Osd::dispatch_op, execute, recover_held, run_held and
// PG::do_recover_object do to it, in the same steps.
struct Pg {
  explicit Pg(rt::Reactor& r) : r(r) {}

  // ---- as osd.cc
  void dispatch(Op op) {
    if (op.conn->closed) {
      dropped.push_back(op.id);
      return;
    }
    if (held.must_wait_for_pg(serves)) {
      held.hold(std::move(op));
      return;
    }
    rt::spawn(execute(std::move(op)));
  }
  rt::Task<void> execute(Op op) {
    const std::string oid = op.oid;
    if (held.must_wait_for(oid, missing.count(oid))) {
      if (held.hold(oid, std::move(op))) rt::spawn(recover_held(oid));
      co_return;
    }
    co_await locks[oid].lock();
    ran[oid].push_back(op.id);
    if (op.read) co_await r.sleep_for(10us);  // (else it is applied at once)
    locks[oid].unlock();
  }
  rt::Task<void> recover_held(std::string oid) {
    ++recoveries;
    co_await recover(oid);
    if (!missing.count(oid)) object_readable(oid);
  }
  void object_readable(std::string oid) {
    r.post([this, oid] {
      for (auto& op : held.take(oid)) dispatch(std::move(op));
    });
  }
  void pg_readable() {
    r.post([this] {
      for (auto& op : held.take_all()) dispatch(std::move(op));
    });
  }

  // ---- as recovery.cc. The object is missing nowhere before the commit.
  rt::Task<void> recover(std::string oid) {
    const int began = interval;
    if (!missing.count(oid) || unfound.count(oid)) co_return;
    co_await locks[oid].lock();
    co_await r.sleep_for(pull);
    if (began == interval && missing.erase(oid)) {
      at("commit");
      co_await r.sleep_for(commit);
      if (began == interval) {
        object_readable(oid);
        at("released");
      }
    }
    locks[oid].unlock();
    at("unlocked");
  }

  void new_interval(bool primary) {
    ++interval;
    serves = false;
    if (!primary) held = {};
  }
  void activate() {
    serves = true;
    pg_readable();
    at("active");
  }

  void at(const std::string& step) {
    if (auto it = when.find(step); it != when.end()) std::exchange(it->second, [] {})();
  }

  rt::Reactor& r;
  HeldOps<std::string, Op> held;
  bool serves = true;
  int interval = 1;
  std::set<std::string> missing, unfound;
  std::chrono::microseconds pull = 100us, commit = 100us;
  std::map<std::string, rt::Mutex> locks;
  std::map<std::string, Ids> ran;  // by object
  Ids dropped;
  int recoveries = 0;  // begun for a held op
  std::map<std::string, std::function<void()>> when;  // at a step, once
};

void run(std::function<rt::Task<void>(rt::Reactor&, Pg&)> test) {
  rt::Reactor r(rt::ReactorOptions{});
  Pg pg(r);
  rt::spawn_fn([&]() -> rt::Task<void> { co_await test(r, pg); });
  r.run();
  EXPECT_TRUE(pg.held.empty());
  EXPECT_EQ(pg.held.size(), 0u);
}

TEST(Held, NothingWaits) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.object_readable("a");  // nothing is held
    pg.pg_readable();
    pg.dispatch({1, "a"});
    EXPECT_EQ(pg.ran["a"], Ids({1}));  // at once
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.recoveries, 0);
  });
}

TEST(Held, OneOpOnAMissingObject) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = {"a"};
    pg.dispatch({1, "a"});
    EXPECT_EQ(pg.held.size(), 1u);
    pg.dispatch({2, "b"});  // another object does not wait
    EXPECT_EQ(pg.ran["b"], Ids({2}));
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1}));
    EXPECT_EQ(pg.recoveries, 1);
  });
}

// An unfound object that recovery gets later: an op at each step on the way.
void later_op_at(const std::string& step) {
  SCOPED_TRACE(step);
  run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = pg.unfound = {"a"};
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids());
    bool sent = false;
    pg.when[step] = [&] { sent = true; pg.dispatch({3, "a"}); };
    pg.unfound.clear();
    co_await pg.recover("a");  // as recovery_loop
    co_await r.sleep_for(1ms);
    EXPECT_TRUE(sent);
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
  });
}
// It is missing nowhere, and recovery holds its lock.
TEST(Held, LaterOpDuringTheCommit) { later_op_at("commit"); }
// Between the release and the function it posts.
TEST(Held, LaterOpBeforeTheHeldOnesRun) { later_op_at("released"); }
TEST(Held, LaterOpWhenTheLockIsFree) { later_op_at("unlocked"); }

// The same for an op that has the object recovered itself, and for one that
// comes while it does.
TEST(Held, OpThatRecoversTheObject) {
  for (std::string step : {"commit", "released", "unlocked"}) {
    SCOPED_TRACE(step);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      pg.missing = {"a"};
      pg.when[step] = [&] { pg.dispatch({3, "a"}); };
      pg.dispatch({1, "a"});
      co_await r.sleep_for(10us);
      pg.dispatch({2, "a"});  // during the pull
      co_await r.sleep_for(1ms);
      EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
      EXPECT_EQ(pg.recoveries, 1);
    });
  }
}

// Another object is recovered while this one is still missing.
TEST(Held, AnotherObjectIsReleased) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = {"a", "b"};
    pg.unfound = {"a"};
    pg.when["released"] = [&] { pg.dispatch({3, "a"}); };
    pg.dispatch({1, "a"});
    pg.dispatch({2, "b"});
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["b"], Ids({2}));
    EXPECT_EQ(pg.held.size(), 2u);
    EXPECT_EQ(pg.recoveries, 2);  // not again for those left
    pg.dispatch({4, "a"});
    pg.unfound.clear();
    co_await pg.recover("a");
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 3, 4}));
  });
}

// Missing again (another shard) before the held ops run: they stay in order.
TEST(Held, MissingAgainAtTheRelease) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = {"a"};
    pg.when["released"] = [&] { pg.missing = {"a"}; pg.dispatch({3, "a"}); };
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    co_await r.sleep_for(2ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
    EXPECT_EQ(pg.recoveries, 2);
  });
}

TEST(Held, ManyOnOneObjectReadsAmongWrites) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    constexpr int kOps = 20000;
    pg.missing = {"a"};
    pg.commit = 2ms;
    Ids all;
    for (int i = 0; i < kOps; ++i) {
      if (i == kOps / 2) co_await r.sleep_for(1ms);  // half of them during the commit
      pg.dispatch({i, "a", i % 3 == 0});
      all.push_back(i);
    }
    EXPECT_EQ(pg.held.size(), size_t(kOps));
    while (pg.ran["a"].size() < all.size()) co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], all);  // each once, in order
    EXPECT_EQ(pg.recoveries, 1);
  });
}

// Still the primary: ops held for the object, then for the PG, then one that
// comes when the PG is active but the held ones did not run yet.
TEST(Held, IntervalChangeStillPrimary) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = pg.unfound = {"a"};
    pg.dispatch({1, "a"});
    pg.new_interval(true);
    pg.dispatch({2, "a"});
    pg.dispatch({3, "b"});
    pg.object_readable("a");  // late, from before: must not run it now
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.held.size(), 3u);
    pg.unfound.clear();
    pg.when["active"] = [&] { pg.dispatch({4, "a"}); pg.dispatch({5, "b"}); };
    pg.activate();
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 4}));
    EXPECT_EQ(pg.ran["b"], Ids({3, 5}));
  });
}

// The interval changes during the pull or the commit that an op waits for,
// and the new one is active before that ends (or not): nobody else would let
// the op go.
TEST(Held, IntervalChangeDuringRecovery) {
  for (auto wait : {50us, 150us})
    for (auto peering : {10us, 1000us}) {
      SCOPED_TRACE(std::to_string(wait.count()) + " " + std::to_string(peering.count()));
      run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
        pg.missing = {"a"};
        pg.dispatch({1, "a"});
        co_await r.sleep_for(wait);
        pg.new_interval(true);
        pg.dispatch({2, "a"});
        co_await r.sleep_for(peering);
        pg.activate();
        co_await r.sleep_for(2ms);
        EXPECT_EQ(pg.ran["a"], Ids({1, 2}));
      });
    }
}

// Not the primary any more: the clients send them again, to the new one.
TEST(Held, IntervalChangeNoLongerPrimary) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = {"a"};
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    pg.object_readable("a");  // posted, then the list goes
    pg.new_interval(false);
    EXPECT_TRUE(pg.held.empty());
    co_await r.sleep_for(1ms);
    pg.missing.clear();
    pg.activate();  // it comes back
    pg.dispatch({1, "a"});
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1}));
  });
}

// A connection closes while its ops are held: they go, the others stay. The
// client sends its ops again on a new connection.
TEST(Held, ConnectionClosed) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    auto one = std::make_shared<Conn>(), two = std::make_shared<Conn>();
    pg.missing = pg.unfound = {"a"};
    pg.dispatch({1, "a", false, one});
    pg.dispatch({2, "a", false, two});
    pg.dispatch({3, "a", true, one});
    one->closed = true;
    pg.dispatch({1, "a", false, two});
    pg.dispatch({3, "a", true, two});
    pg.unfound.clear();
    co_await pg.recover("a");
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({2, 1, 3}));
    EXPECT_EQ(pg.dropped, Ids({1, 3}));
  });
}

// All of them closed, also the one that had the recovery begun: a later op
// does not wait for ever.
TEST(Held, EveryConnectionClosed) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    auto one = std::make_shared<Conn>();
    pg.missing = {"a"};
    pg.dispatch({1, "a", false, one});
    one->closed = true;
    co_await r.sleep_for(10us);
    pg.dispatch({2, "a"});
    co_await r.sleep_for(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({2}));
  });
}

TEST(Held, ForEachSeesAll) {
  HeldOps<std::string, int> h;
  EXPECT_TRUE(h.hold("a", 1));
  EXPECT_FALSE(h.hold("a", 2));
  EXPECT_TRUE(h.hold("b", 3));
  h.hold(4);
  int sum = 0;
  h.for_each([&](int i) { sum += i; });
  EXPECT_EQ(sum, 10);
  EXPECT_EQ(h.size(), 4u);
  EXPECT_TRUE(h.take("a").empty());  // 4 waits for the PG, and may be on b
  EXPECT_EQ(h.take_all(), Ids({1, 2, 3, 4}));
  EXPECT_TRUE(h.empty());
  EXPECT_TRUE(h.take_all().empty());
  EXPECT_TRUE(h.hold("a", 5));  // the first again
}

// Anything in any order: the ops on each object run once each, as they came.
TEST(HeldModel, RandomSteps) {
  for (unsigned seed = 0; seed < 40; ++seed) {
    SCOPED_TRACE(seed);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      std::mt19937 rng(seed);
      const std::vector<std::string> names{"a", "b", "c"};
      std::map<std::string, Ids> sent;
      auto send = [&](const std::string& o) {
        sent[o].push_back(sent[o].size());
        pg.dispatch({sent[o].back(), o, rng() % 3 == 0});
      };
      for (int step = 0; step < 1000; ++step) {
        const auto o = names[rng() % names.size()];
        for (auto s : {"commit", "released", "unlocked", "active"})
          if (rng() % 2) pg.when[s] = [&, o] { send(o); };
        switch (rng() % 12) {
          case 0: pg.missing.insert(o); break;
          case 1: pg.missing.insert(o); pg.unfound.insert(o); break;
          case 2:
          case 3: pg.unfound.erase(o); rt::spawn(pg.recover(o)); break;
          case 4: pg.serves = false; break;  // laggy
          case 5: if (!pg.serves) pg.activate(); break;
          case 6: co_await r.sleep_for(std::chrono::microseconds(rng() % 300)); break;
          case 7: pg.new_interval(true); break;
          default: send(o);
        }
      }
      pg.when.clear();
      pg.unfound.clear();
      pg.activate();
      for (auto& o : names) co_await pg.recover(o);
      co_await r.sleep_for(5ms);
      for (auto& o : names) EXPECT_EQ(pg.ran[o], sent[o]) << o;
    });
  }
}

}  // namespace
