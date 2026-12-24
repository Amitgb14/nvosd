// The order of client ops that wait for their PG or for an object
// (osd/held.h): each at the steps of osd.cc and recovery.cc at which a later
// op could get ahead.
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <type_traits>

#include "osd/backoff.h"
#include "osd/held.h"
#include "osd/read_repair.h"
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
  uint64_t seq = 0;  // (as Osd::dispatch_op gives it)
  int epoch = 0;     // the interval it was sent in
  bool ack = false;  // a read that may overtake (WatchRegistry::may_overtake)
  std::shared_ptr<bool> sent_again = nullptr;  // (AcceptedOp's)
  int attempt = 0;                             // how often its client has sent it
};
Op an_ack(int id, std::string oid) {
  Op op{id, std::move(oid), true};
  op.ack = true;
  return op;
}
using Held = HeldOps<std::string, Op>;
using Ids = std::vector<int>;
using TestBackoffs = Backoffs<Conn, int, std::string>;

// One PG, with what Osd::dispatch_op, execute, recover_held, run_held and
// PG::do_recover_object, scrub_loop and repair_unreadable do to it, in the same
// steps.
struct Pg {
  explicit Pg(rt::Reactor& r) : r(r) {}

  // Time as the model has it: it goes on when nothing else is left to do. A
  // busy machine changes nothing, and a seed gives the same run each time.
  rt::Task<void> sleep(std::chrono::microseconds d) {
    auto due = std::make_shared<rt::Event>();
    timers.emplace(now + d, due);
    co_await due->wait();
  }
  rt::Task<void> clock(const bool& finished) {
    for (;;) {
      // (Several times: a posted function may post another.)
      for (int i = 0; i < 4; ++i) co_await r.yield_idle(1h);
      if (timers.empty()) {
        EXPECT_TRUE(finished) << "the test waits for something that never comes";
        co_return;
      }
      auto next = timers.begin();
      now = next->first;
      next->second->set();
      timers.erase(next);
    }
  }
  // At most 20 s: a timer is always left then, and the clock would go on.
  rt::Task<void> until(std::function<bool()> done) {
    for (int i = 0; i < 1000 && !done(); ++i) co_await sleep(20ms);
    EXPECT_TRUE(done()) << "an op never ran";
  }
  std::chrono::microseconds now{0};
  std::multimap<std::chrono::microseconds, std::shared_ptr<rt::Event>> timers;

  // ---- as osd.cc
  void dispatch(Op op) {
    if (op.conn->closed || (op.epoch && op.epoch < primary_since)) {
      dropped.push_back(op.id);
      return;
    }
    if (!op.sent_again) {
      op.sent_again = std::make_shared<bool>(false);
      std::erase_if(accepted, [](auto& a) { return a.sent_again.expired(); });
      accepted.push_back({op.conn, op.oid, op.sent_again});
    }
    if (*op.sent_again || backoffs.blocks(op.conn.get(), 0, op.oid)) return;
    if (!op.seq) op.seq = ++last_seq;
    if (!op.epoch) op.epoch = interval;
    if (held.must_wait_for_pg(active && !laggy)) {
      if (back_off(op, nullptr)) return;
      held.hold(std::move(op));
      return;
    }
    rt::spawn(execute(std::move(op)));
  }
  void answer(const Op& op) {
    answered.push_back(op.id);
    if (on_answer) on_answer(op);
  }
  // As Osd::back_off, tell_to_wait, hand_back_held, release_backoffs and
  // client_closed. Without tight, no client is told to wait.
  bool back_off(const Op& op, const std::string* oid) {
    return tight && tight() && tell_to_wait(op.conn, oid);
  }
  bool tell_to_wait(std::shared_ptr<Conn> conn, const std::string* oid) {
    TestBackoffs::Backoff n;
    n.conn = conn;
    n.pg = 0;
    const bool crowded = oid && backoffs.crowded(conn.get(), 0), one = oid && !crowded;
    crowds += crowded;
    n.begin = one ? *oid : "";
    n.end = one ? *oid : "~";
    if (!one)
      for (auto& o : backoffs.join(conn.get(), 0)) {
        tell(o, false);
        ++joined;
        if (crowded) n.objects.insert(o.begin);
      }
    if (crowded) n.objects.insert(*oid);
    const auto* added = backoffs.add(n);
    if (!added) return false;
    const auto b = *added;
    for (auto& a : accepted)
      if (auto s = a.sent_again.lock(); s && a.conn == conn && b.contains(0, a.oid)) *s = true;
    held.drop_if([&](const Op& o) { return o.conn == conn && b.contains(0, o.oid); });
    tell(b, true);
    return true;
  }
  void hand_back_held() {
    std::vector<Op> all;
    held.for_each([&](const Op& o) {
      if (!active || laggy || missing.count(o.oid)) all.push_back(o);
    });
    for (auto& o : all)
      if (!o.conn->closed && !backoffs.blocks(o.conn.get(), 0, o.oid))
        tell_to_wait(o.conn, active && !laggy ? &o.oid : nullptr);
  }
  void release_backoffs(const std::string* oid = nullptr) {
    const PgNow now{true, active && !laggy, held.must_wait_for_pg(true)};
    auto ready = [&](const TestBackoffs::Backoff& b) {
      return backoffs.may_go_on(b, 0, now, [this](auto& o) { return missing.count(o) > 0; },
                                [this](auto& o) { return held.any_for(o); });
    };
    for (auto& b : oid ? backoffs.release(0, *oid, ready) : backoffs.release(0, ready)) tell(b, false);
    if (!now.serves) return;
    auto go_on = [&](const std::string& o) {
      if (missing.count(o)) recover_for_clients(o, false);
    };
    if (!oid)
      for (auto& o : backoffs.waited_for(0)) go_on(o);
    else if (backoffs.waits_for(0, *oid))
      go_on(*oid);
  }
  void release_soon(const std::string* oid = nullptr) {
    if (!backoffs.any_in(0)) return;
    if (oid) release_objects.insert(*oid);
    else release_pg = true;
    if (std::exchange(release_posted, true)) return;
    r.post([this] {
      release_posted = false;
      if (std::exchange(release_pg, false)) release_backoffs();
      for (auto& o : std::exchange(release_objects, {})) release_backoffs(&o);
    });
  }
  struct Accepted {
    std::shared_ptr<Conn> conn;
    std::string oid;
    std::weak_ptr<bool> sent_again;
  };
  std::vector<Accepted> accepted;
  RecoveryLoops<std::string> loops;
  RecoveryTurns turns;
  std::set<std::string> release_objects;
  bool release_pg = false, release_posted = false;
  int crowds = 0, joined = 0;
  void client_closed(const Conn* c) {
    held.drop_if([c](const Op& o) { return o.conn.get() == c; });
    backoffs.forget(c);
  }
  TestBackoffs backoffs{1, 2, 2};  // (at most two objects for a client)
  std::function<bool()> tight;
  std::function<void(const TestBackoffs::Backoff&, bool block)> tell;
  std::function<void(const Op&)> on_answer;

  struct Began {
    Pg* pg;
    Held::Running r;
    void begin() { pg->held.begin(r); }
    void end() {
      if (r.leave() && pg->held.end(r)) pg->object_readable(r.object());
    }
    ~Began() { end(); }
  };
  bool logged(const Op& op) const {
    auto it = ran.find(op.oid);
    return !op.read && it != ran.end() &&
           std::find(it->second.begin(), it->second.end(), op.id) != it->second.end();
  }
  // An op that has the object's lock may wait for the disk.
  rt::Task<void> read_disk() {
    if (const auto d = disk ? disk() : 0us; d != 0us) co_await sleep(d);
  }
  // A write in the log: on every replica, or cancelled.
  rt::Task<bool> replicated(int id) {
    auto it = in_flight.find(id);
    if (it == in_flight.end()) co_return true;
    auto w = it->second;
    co_await w->done.wait();
    co_return !w->cancelled;
  }
  rt::Task<void> execute(Op op) {
    const std::string oid = op.oid;
    Began began{this, {op.seq, oid}};
    auto again = [&] {
      began.end();
      dispatch(std::move(op));
    };
    auto answer_logged = [&]() -> rt::Task<void> {
      if (co_await replicated(op.id)) answer(op);
      else again();
    };
    const int began_in = interval;
    if (logged(op)) {
      began.begin();
      co_await answer_logged();
      co_return;
    }
    const bool miss = missing.count(oid);
    const bool passes = op.ack && !miss && scrub_blocks(oid);
    if (!passes && held.must_wait_for(oid, miss || (!op.read && scrub_blocks(oid)))) {
      const bool first = miss && !waited_for(oid);
      if (!miss || !back_off(op, &oid)) held.hold(oid, std::move(op));
      if (miss) recover_for_clients(oid, first);
      co_return;
    }
    began.begin();
    struct Counted {
      Pg* pg;
      std::multiset<std::string>::iterator it;
      ~Counted() { if (it != pg->writes.end()) pg->writes.erase(it); }
    } counted{this, op.read ? writes.end() : writes.insert(oid)};
    auto& lock = locks[oid];
    co_await lock.lock();
    while (op.read) {  // (lock_obj, drain) no write is committing
      auto w = std::find_if(in_flight.begin(), in_flight.end(),
                            [&](auto& i) { return i.second->oid == oid; });
      if (w == in_flight.end()) break;
      auto keep = w->second;
      co_await keep->done.wait();
    }
    co_await read_disk();  // (warm)
    if (!active || began_in != interval) {
      lock.unlock();
      again();
      co_return;
    }
    if (logged(op)) {
      lock.unlock();
      co_await answer_logged();
      co_return;
    }
    if (*op.sent_again) {
      lock.unlock();
      co_return;
    }
    int res = 0;
    auto do_ops = [&](bool* unreadable) -> rt::Task<int> {
      co_await read_disk();
      *unreadable = damaged.count(oid);
      co_return 0;
    };
    auto repair = [&]() -> rt::Task<Repair> {
      while (op.read && repair_must_wait(oid)) {
        co_await std::shared_ptr<rt::Event>(range_done)->wait();
        if (began_in != interval) co_return Repair::kMoved;
      }
      auto w = op.read ? writes.insert(oid) : writes.end();
      co_await sleep(pull);
      if (w != writes.end()) writes.erase(w);
      if (!active || began_in != interval) co_return Repair::kMoved;
      if (hopeless.count(oid)) co_return Repair::kNoCopy;
      damaged.erase(oid);
      ++changes[oid];
      co_return Repair::kDone;
    };
    if (!co_await run_repairing(do_ops, repair, &res)) {
      lock.unlock();
      again();
      co_return;
    }
    if (!op.read && (!active || began_in != interval)) {
      lock.unlock();
      again();
      co_return;
    }
    ran[oid].push_back(op.id);
    if (!op.read) ++changes[oid];
    bool ok = true;
    if (op.read) {
      co_await sleep(10us);
    } else if (replicas != 0us) {
      auto w = in_flight[op.id] = std::make_shared<Write>(oid);
      if (pipelined) lock.unlock();
      rt::spawn_fn([this, id = op.id, w]() -> rt::Task<void> {
        co_await sleep(replicas);
        if (!w->cancelled) in_flight.erase(id);
        w->done.set();
      });
      co_await w->done.wait();
      ok = !w->cancelled;
      if (pipelined) {
        if (ok) answer(op);
        else again();
        co_return;
      }
    }
    lock.unlock();
    if (ok) answer(op);
    else again();
  }
  bool waited_for(const std::string& oid) const { return held.any_for(oid) || backoffs.waits_for(0, oid); }
  void recover_for_clients(const std::string& oid, bool first) {
    if (loops.any(oid, interval) && !(first && loops.sleeps(oid))) return;
    rt::spawn(recover_held(oid, loops.begin(oid, interval)));
  }
  rt::Task<void> recover_held(std::string oid, uint64_t loop) {
    ++recoveries;
    const int began = interval;
    auto waits = [&] { return !stopping && began == interval && loops.runs(oid, loop) && waited_for(oid); };
    auto is_missing = [&] { return missing.count(oid) > 0; };
    auto once = [&]() -> rt::Task<void> { ++tries; co_await recover(oid); };
    auto pause = [&](std::chrono::microseconds d) -> rt::Task<void> {
      loops.set_sleeps(oid, loop, true);
      co_await sleep(d);
      loops.set_sleeps(oid, loop, false);
    };
    const bool there = co_await recover_for_held(turns, waits, is_missing, once, pause);
    loops.end(oid, loop);
    if (there) object_readable(oid);
  }
  void object_readable(std::string oid) {
    if (held.any_for(oid))
      r.post([this, oid] {
        for (auto& op : held.take(oid)) dispatch(std::move(op));
        release_soon(&oid);
      });
    else
      release_soon(&oid);
  }
  void pg_readable() {
    r.post([this] {
      for (auto& op : held.take_all()) dispatch(std::move(op));
      release_soon();
    });
  }

  // ---- as recovery.cc. The object is missing nowhere before the commit.
  rt::Task<void> recover(std::string oid) {
    const int began = interval;
    if (!missing.count(oid) || unfound.count(oid)) co_return;
    co_await locks[oid].lock();
    if (!missing.count(oid)) {  // another try got it
      locks[oid].unlock();
      co_return;
    }
    const int gen = rec_gen;
    most_pulls = std::max(most_pulls, ++pulls);
    pulled.push_back(oid);
    if (dead.count(oid)) co_await std::shared_ptr<rt::Event>(source_down)->wait();
    else co_await sleep(pull);
    --pulls;
    if (gen == rec_gen && began == interval && missing.erase(oid)) {
      at("commit");
      co_await sleep(commit);
      if (began == interval) {
        object_readable(oid);
        at("released");
      }
    }
    locks[oid].unlock();
    at("unlocked");
  }

  // ---- as scrub.cc: one chunk, [from, to). Nothing in it changes while it is read.
  bool scrub_blocks(const std::string& o) const { return range_done && begin <= o && o < end; }
  bool repair_must_wait(const std::string& o) const {
    return scrub_blocks(o) && !(draining && writes.count(o));
  }
  rt::Task<void> scrub(std::string from, std::string to, std::chrono::microseconds t) {
    const int began = interval;
    begin = from, end = to;
    range_done = std::make_shared<rt::Event>();
    draining = true;
    auto busy = [&] {
      auto it = writes.lower_bound(from);
      return it != writes.end() && *it < to;
    };
    for (int i = 0; i < 200000 && began == interval && busy(); ++i) co_await sleep(poll);
    if (began == interval) {
      EXPECT_FALSE(busy()) << "a write that scrub waits for never ends";
      draining = false;
      const auto before = changes;
      co_await sleep(t);
      if (began == interval)
        for (auto& [o, n] : changes)
          if (from <= o && o < to) {
            auto was = before.find(o);
            EXPECT_EQ(n, was == before.end() ? 0 : was->second) << o << " changed under the scrub";
          }
      ++scrubbed;
    }
    std::exchange(range_done, nullptr)->set();
    for (auto& o : held.any_in(from, to)) object_readable(o);
    at("scrubbed");
  }

  // As Osd::apply_maps: writes in flight are cancelled, which they find out
  // later; then, in the same step, what waited for the map is dispatched.
  // keep: how many of those writes peering leaves in the log.
  void new_interval(bool primary, size_t keep = 0) {
    ++interval;
    active = false;
    for (auto& [id, w] : in_flight) {
      w->cancelled = true;
      w->done.set();
      if (keep) --keep;
      else std::erase(ran[w->oid], id);
    }
    in_flight.clear();
    if (primary) {
      held.interval_change();
    } else {
      held.clear();
      primary_since = interval + 1;
    }
    at("map");
  }
  void activate() {
    active = true;
    laggy = false;
    pg_readable();
    at("active");
  }

  void at(const std::string& step) {
    if (auto it = when.find(step); it != when.end()) std::exchange(it->second, [] {})();
  }

  rt::Reactor& r;
  Held held;
  uint64_t last_seq = 0;
  int primary_since = 0;
  bool active = true, laggy = false, stopping = false;
  int interval = 1;
  std::set<std::string> missing, unfound;
  std::set<std::string> dead;  // their source does not answer, until it is marked down
  std::shared_ptr<rt::Event> source_down = std::make_shared<rt::Event>();
  int pulls = 0, most_pulls = 0;
  std::vector<std::string> pulled;
  std::chrono::microseconds pull = 100us, commit = 100us;
  std::map<std::string, rt::Mutex> locks;
  struct Write {
    explicit Write(std::string o) : oid(std::move(o)) {}
    std::string oid;
    bool cancelled = false;
    rt::Event done;
  };
  std::map<int, std::shared_ptr<Write>> in_flight;
  std::chrono::microseconds replicas = 0us;  // a write waits so long for them
  bool pipelined = false;  // the next op may start before that
  std::function<std::chrono::microseconds()> disk;  // how long each read of it takes
  std::map<std::string, Ids> ran;  // by object: the log (and the reads)
  Ids answered;
  Ids dropped;
  int recoveries = 0;  // begun for a held op
  int tries = 0;
  int rec_gen = 0;     // PG::cancel_recovery() adds one
  std::map<std::string, std::function<void()>> when;  // at a step, once
  std::multiset<std::string> writes;    // that have begun: scrub waits for them
  std::set<std::string> damaged;        // our copy cannot be read
  std::set<std::string> hopeless;       // nor another's
  std::chrono::microseconds poll = 20us;  // how often scrub looks for these writes
  std::map<std::string, int> changes;   // of the object, by writes and repairs
  std::shared_ptr<rt::Event> range_done;
  std::string begin, end;
  bool draining = false;
  int scrubbed = 0;
};

void run(std::function<rt::Task<void>(rt::Reactor&, Pg&)> test) {
  rt::Reactor r(rt::ReactorOptions{});
  Pg pg(r);
  bool finished = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await test(r, pg);
    finished = true;
  });
  rt::spawn(pg.clock(finished));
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
    co_await pg.sleep(1ms);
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
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1}));
    EXPECT_EQ(pg.recoveries, 1);
  });
}

// An OSD of the PG is full: recovery is deferred, and what was being recovered is
// cancelled. No loop comes back to the object; the op that waits for it does.
TEST(Held, RecoveryIsDeferred) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = {"a"};
    pg.dispatch({1, "a", true});
    pg.dispatch({2, "a"});  // (a delete, that makes room)
    co_await pg.sleep(50us);
    ++pg.rec_gen;
    co_await pg.sleep(60s);
    EXPECT_EQ(pg.answered, Ids({1, 2}));
    EXPECT_EQ(pg.recoveries, 1);
    EXPECT_EQ(pg.tries, 2);
  });
}
// No copy to be had for an hour: not a try every moment, and then it is there.
TEST(Held, TriedAgainWithAPause) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = pg.unfound = {"a"};
    pg.dispatch({1, "a"});
    co_await pg.sleep(3600s);
    EXPECT_LT(pg.tries, 400);
    EXPECT_GT(pg.tries, 300);
    pg.unfound.clear();
    co_await pg.sleep(11s);
    EXPECT_EQ(pg.answered, Ids({1}));
    const int tries = pg.tries;
    co_await pg.sleep(60s);
    EXPECT_EQ(pg.tries, tries);  // over
    // A new interval ends it too: the op comes back by itself.
    pg.missing = pg.unfound = {"b"};
    pg.dispatch({2, "b"});
    co_await pg.sleep(1s);
    pg.new_interval(false);
    const int before = pg.tries;
    co_await pg.sleep(60s);
    EXPECT_EQ(pg.tries, before);
  });
}

// ---- the same for a client that was told to wait: nothing is held for it here

// A client that hears at once, and knows that it is to wait.
struct Waiting {
  explicit Waiting(Pg& p) : pg(p) {
    pg.tight = [this] { return is_tight; };
    pg.tell = [this](const TestBackoffs::Backoff& b, bool block) {
      ++(block ? told : go);
      if (!block) return;
      pg.r.post([this, id = b.id, conn = b.conn] {
        if (TestBackoffs::Backoff out; pg.backoffs.ack(conn.get(), id, &out)) pg.tell(out, false);
      });
    };
  }
  Op op(int id, std::string oid, std::shared_ptr<Conn> c) {
    Op o{id, std::move(oid)};
    o.conn = std::move(c);
    return o;
  }
  Pg& pg;
  bool is_tight = true;
  int told = 0, go = 0;
  const std::shared_ptr<Conn> a = std::make_shared<Conn>(), b = std::make_shared<Conn>();
};

TEST(Waited, RecoveredForAClientThatWaits) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    EXPECT_EQ(pg.held.size(), 0u);
    co_await pg.sleep(1ms);
    EXPECT_EQ(w.told, 1);
    EXPECT_EQ(w.go, 1);
    EXPECT_TRUE(pg.missing.empty());
    EXPECT_EQ(pg.recoveries, 1);
    EXPECT_TRUE(pg.loops.empty());
  });
}

// An OSD of the PG is full in the map: recovery stops, with the try that is under way
// (PG::stop_recovery_if_full()), and does not come back.
TEST(Waited, RecoveryIsDeferred) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    co_await pg.sleep(50us);
    ++pg.rec_gen;
    co_await pg.sleep(50ms);
    EXPECT_EQ(w.go, 0);
    co_await pg.sleep(60ms);
    EXPECT_EQ(w.go, 1);
    EXPECT_TRUE(pg.missing.empty());
    EXPECT_EQ(pg.recoveries, 1);
    EXPECT_EQ(pg.tries, 2);
  });
}

// The op was held, and is handed back while its loop sleeps between two tries.
TEST(Waited, HandedBackDuringThePause) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    w.is_tight = false;
    pg.missing = pg.unfound = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    co_await pg.sleep(50ms);
    EXPECT_EQ(pg.held.size(), 1u);
    EXPECT_EQ(pg.tries, 1);
    pg.hand_back_held();
    EXPECT_EQ(pg.held.size(), 0u);
    EXPECT_EQ(w.told, 1);
    pg.unfound.clear();
    co_await pg.sleep(60ms);
    EXPECT_EQ(w.go, 1);
    EXPECT_EQ(pg.tries, 2);
    EXPECT_EQ(pg.recoveries, 1);
  });
}

// Two clients, and one loop, until the last of them is gone. One that comes while it
// still sleeps does not wait for that.
TEST(Waited, OneLoopForAllClients) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = pg.unfound = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    pg.dispatch(w.op(2, "a", w.b));
    w.is_tight = false;
    pg.dispatch(w.op(3, "a", std::make_shared<Conn>()));  // held
    co_await pg.sleep(20s);
    EXPECT_EQ(w.told, 2);
    EXPECT_EQ(pg.recoveries, 1);
    EXPECT_LT(pg.tries, 10);
    pg.held.clear();
    pg.client_closed(w.a.get());
    int tries = pg.tries;
    co_await pg.sleep(11s);
    EXPECT_GT(pg.tries, tries);  // for the other one
    pg.client_closed(w.b.get());
    tries = pg.tries;
    w.is_tight = true;
    pg.dispatch(w.op(4, "a", std::make_shared<Conn>()));
    EXPECT_EQ(pg.recoveries, 2);
    EXPECT_EQ(pg.tries, tries + 1);
    pg.unfound.clear();
    co_await pg.sleep(110ms);  // (its pause is short again)
    EXPECT_EQ(w.go, 1);
    EXPECT_EQ(pg.tries, tries + 2);
    co_await pg.sleep(30s);
    EXPECT_EQ(pg.tries, tries + 2);
    EXPECT_TRUE(pg.loops.empty());
  });
}

TEST(Waited, EndsWithTheLastClient) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = pg.unfound = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    co_await pg.sleep(1s);
    pg.client_closed(w.a.get());
    const int tries = pg.tries;
    co_await pg.sleep(60s);
    EXPECT_EQ(pg.tries, tries);
    EXPECT_TRUE(pg.loops.empty());
  });
}

// The interval changes, and we stay the primary: the client goes on waiting, as the
// object is still missing. Its recovery begins again with the PG.
TEST(Waited, IntervalChange) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = pg.unfound = {"a"};
    pg.dispatch(w.op(1, "a", w.a));
    co_await pg.sleep(1s);
    pg.new_interval(true);
    int tries = pg.tries;
    co_await pg.sleep(20s);
    EXPECT_EQ(pg.tries, tries);  // it ended
    pg.unfound.clear();
    pg.activate();
    co_await pg.sleep(1ms);
    EXPECT_EQ(w.told, 1);
    EXPECT_EQ(w.go, 1);
    EXPECT_EQ(pg.tries, tries + 1);
    EXPECT_EQ(pg.recoveries, 2);
  });
}

// So many objects that the client waits with the whole PG: each of them is recovered,
// also the one that was too many.
TEST(Waited, WithTheWholePg) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    Waiting w(pg);
    pg.missing = pg.unfound = {"a", "b", "c"};
    for (auto& o : {"a", "b", "c"}) pg.dispatch(w.op(1, o, w.a));
    EXPECT_EQ(pg.crowds, 1);
    EXPECT_EQ(pg.backoffs.size(), 1u);
    EXPECT_EQ(pg.backoffs.waited_for(0), (std::vector<std::string>{"a", "b", "c"}));
    co_await pg.sleep(50ms);
    pg.unfound.clear();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.missing.size(), 3u);
    co_await pg.sleep(110ms);
    EXPECT_TRUE(pg.missing.empty());
    EXPECT_TRUE(pg.backoffs.empty());
    EXPECT_EQ(pg.recoveries, 3);
  });
}

// ---- many objects are waited for at once: their recovery takes turns

std::string nth(int i) { return "o" + std::to_string(10000 + i); }
constexpr int kTurns = RecoveryTurns::kAtOnce;
// Ops 1 to n of as many clients, each for an object that is missing. Held here, or their clients wait.
void many(Pg& pg, int n, const std::function<Op(int, std::string)>& op) {
  for (int i = 1; i <= n; ++i) {
    Op o = op(i, nth(i));
    pg.missing.insert(o.oid);
    pg.dispatch(std::move(o));
  }
}
Op plain(int id, std::string oid) { return {id, std::move(oid)}; }

TEST(Turns, SomeAtATimeInOrder) {
  for (const int n : {1, kTurns - 1, kTurns, kTurns + 1, 1000})
    for (const bool told : {false, true}) {
      SCOPED_TRACE(std::to_string(n) + (told ? " told to wait" : " held"));
      run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
        Waiting w(pg);
        w.is_tight = told;
        Ids ids;
        std::vector<std::string> names;
        for (int i = 1; i <= n; ++i) ids.push_back(i), names.push_back(nth(i));
        many(pg, n, plain);
        EXPECT_EQ(pg.pulls, std::min(n, kTurns));
        co_await pg.sleep(200us * (n / kTurns + 1) + 1ms);
        EXPECT_TRUE(pg.missing.empty());
        EXPECT_EQ(pg.most_pulls, std::min(n, kTurns));
        EXPECT_EQ(pg.pulled, names);
        EXPECT_EQ(pg.recoveries, n);  // one loop for each
        EXPECT_EQ(pg.answered, told ? Ids() : ids);
        EXPECT_EQ(w.told, told ? n : 0);
        EXPECT_EQ(w.go, w.told);
        EXPECT_TRUE(pg.held.empty());
        EXPECT_TRUE(pg.backoffs.empty());
        EXPECT_TRUE(pg.loops.empty());
        EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);
      });
    }
}

// Most of them cannot be had now, the first ones too: the others do not wait for that,
// nor for the pauses between the tries.
TEST(Turns, UnfoundOnesDoNotHoldUpOthers) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    for (int i = 1; i <= 1000; ++i)
      if (i <= 500 || i % 2) pg.unfound.insert(nth(i));
    many(pg, 1000, plain);
    co_await pg.sleep(200us * (250 / kTurns + 1) + 1ms);
    EXPECT_EQ(pg.answered.size(), 250u);
    EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);  // (all sleep)
    pg.unfound.clear();
    co_await pg.sleep(200ms);
    EXPECT_EQ(pg.answered.size(), 1000u);
    EXPECT_EQ(pg.most_pulls, kTurns);
  });
}

// The source of some has died, and is not marked down yet: their tries hang.
TEST(Turns, TriesThatHangGiveUpTheirTurn) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    for (int i = 1; i <= kTurns + 3; ++i) pg.dead.insert(nth(i));
    many(pg, 100, plain);
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.pulls, kTurns);
    pg.turns.end_old();  // (not at the first call: these may have begun just now)
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.pulls, kTurns);
    EXPECT_TRUE(pg.answered.empty());
    pg.turns.end_old();
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.answered.size(), size_t(100 - kTurns - 3));
    EXPECT_EQ(pg.pulls, kTurns + 3);
    EXPECT_EQ(pg.turns.size(), 3u);
    // They end after all: a turn that was over is not given back again.
    pg.dead.clear();
    pg.source_down->set();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.answered.size(), 100u);
    EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);
    pg.most_pulls = 0;
    many(pg, 100, [](int id, std::string o) { return plain(1000 + id, "p" + o); });
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.answered.size(), 200u);
    EXPECT_EQ(pg.most_pulls, kTurns);
  });
}

// All of them hang, for a long time: those that lost their turn count, too.
TEST(Turns, NotMoreThanTheLimitHang) {
  constexpr int kMost = RecoveryTurns::kMost;
  for (const bool marked_down : {false, true}) {
    SCOPED_TRACE(marked_down ? "the source is marked down" : "one answers after the other");
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      for (int i = 1; i <= 1000; ++i) pg.dead.insert(nth(i));
      many(pg, 1000, plain);
      std::vector<int> under_way;
      for (int i = 0; i < 300; ++i) {
        co_await pg.sleep(3s);
        pg.turns.end_old();
        co_await pg.sleep(1us);
        if (i < 9) under_way.push_back(pg.pulls);
      }
      EXPECT_EQ(under_way, (std::vector<int>{8, 16, 16, 24, 24, 32, 32, 32, 32}));
      EXPECT_EQ(pg.most_pulls, kMost);
      EXPECT_EQ(pg.turns.tries(), size_t(kMost));
      EXPECT_EQ(pg.turns.size(), 0u);
      EXPECT_EQ(pg.turns.waiting(), size_t(1000 - kMost));
      if (marked_down) pg.new_interval(true);
      pg.dead.clear();
      std::exchange(pg.source_down, std::make_shared<rt::Event>())->set();
      if (marked_down) pg.activate();
      co_await pg.sleep(1s);
      EXPECT_EQ(pg.answered.size(), 1000u);
      EXPECT_EQ(pg.most_pulls, kMost);
      EXPECT_EQ(pg.turns.tries() + pg.turns.size() + pg.turns.waiting(), 0u);
    });
  }
}
// Tries that begin, end in any order, also long after they lost their turn, and
// end_old() at any time, against a model that says who is under way after each step.
TEST(Turns, RandomStepsMatchModel) {
  constexpr size_t kMost = RecoveryTurns::kMost;
  size_t most = 0, ends_late = 0, waited = 0;
  rt::Reactor r(rt::ReactorOptions{});
  auto one = [&](unsigned seed) -> rt::Task<void> {
    SCOPED_TRACE("seed " + std::to_string(seed));
    RecoveryTurns turns;
    std::set<int> running;  // as the tries themselves say
    std::map<int, rt::Event> ends;
    auto a_try = [&](int id) -> rt::Task<void> {
      const auto turn = co_await turns.take();
      EXPECT_TRUE(running.insert(id).second);
      co_await ends[id].wait();
      running.erase(id);
    };
    struct Model {
      enum Turn { kNew, kOld, kLost };
      std::map<int, Turn> under_way;
      std::deque<int> waiting;
      size_t turns() const {
        return std::count_if(under_way.begin(), under_way.end(), [](auto& t) { return t.second != kLost; });
      }
      bool free() const { return turns() < size_t(kTurns) && under_way.size() < kMost; }
      void next() {
        for (; !waiting.empty() && free(); waiting.pop_front()) under_way[waiting.front()] = kNew;
      }
    } model;
    std::mt19937 rng(seed);
    auto settle = [&]() -> rt::Task<void> {
      for (int i = 0; i < 4; ++i) co_await r.yield_idle(1h);
    };
    auto check = [&] {
      EXPECT_EQ(turns.tries(), model.under_way.size());
      EXPECT_EQ(turns.size(), model.turns());
      EXPECT_EQ(turns.waiting(), model.waiting.size());
      EXPECT_LE(turns.tries(), kMost);
      EXPECT_TRUE(turns.waiting() == 0 || turns.size() == size_t(kTurns) || turns.tries() == kMost);
    };
    auto check_who = [&] {
      std::set<int> who;
      for (auto& [id, t] : model.under_way) who.insert(id);
      EXPECT_EQ(running, who);
    };
    auto end_one = [&](int id) {
      ends_late += model.under_way[id] == Model::kLost;
      model.under_way.erase(id);
      model.next();
      ends[id].set();
    };
    // How often each kind of step comes changes with the seed, and half way.
    int last = 0;
    for (int half = 0; half < 2; ++half) {
      const unsigned start = 1 + rng() % 10, end = 1 + rng() % 10, old = rng() % 4;
      for (int step = 0; step < 600 && !::testing::Test::HasFailure(); ++step) {
        const unsigned dice = rng() % (start + end + old);
        if (dice < start) {
          const int id = ++last;
          model.waiting.push_back(id);
          model.next();
          waited += !model.waiting.empty();
          rt::spawn(a_try(id));
          check();
        } else if (dice < start + end) {
          // (Any that runs; those that have been woken do so first.)
          co_await settle();
          // Several in one step, now and then.
          for (int n = rng() % 4 ? 1 : 5; n > 0 && !running.empty(); --n) {
            const int id = *std::next(running.begin(), rng() % running.size());
            if (!model.under_way.count(id) || ends[id].is_set()) continue;
            end_one(id);
          }
          co_await settle();
          check();
        } else {
          for (auto it = model.under_way.begin(); it != model.under_way.end(); ++it)
            if (it->second != Model::kLost) it->second = it->second == Model::kNew ? Model::kOld : Model::kLost;
          model.next();
          turns.end_old();
          check();
        }
        most = std::max(most, turns.tries());
        if (rng() % 2) {
          co_await settle();
          check();
          check_who();
        }
      }
    }
    while (!model.under_way.empty() && !::testing::Test::HasFailure()) {
      co_await settle();
      check();
      check_who();
      end_one(model.under_way.begin()->first);
    }
    co_await settle();
    check();
    EXPECT_TRUE(running.empty());
    EXPECT_EQ(turns.tries() + turns.size() + turns.waiting(), 0u);
  };
  rt::spawn_fn([&]() -> rt::Task<void> {
    for (unsigned seed = 0; seed < 300 && !::testing::Test::HasFailure(); ++seed) co_await one(seed);
  });
  r.run();
  // It came to all of that.
  EXPECT_EQ(most, kMost);
  EXPECT_GT(ends_late, 1000u);
  EXPECT_GT(waited, 1000u);
}

// A replica that stays up, and takes 20 s for each object.
TEST(Turns, ASlowReplica) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.pull = 20s;
    many(pg, 1000, plain);
    int least = 1000;
    for (int i = 0; i < 100; ++i) {
      co_await pg.sleep(3s);
      pg.turns.end_old();
      co_await pg.sleep(1us);
      if (i > 10) least = std::min(least, pg.pulls);
    }
    EXPECT_LE(pg.most_pulls, int(RecoveryTurns::kMost));
    EXPECT_GE(least, kTurns);  // and it goes on
    EXPECT_GT(pg.answered.size(), size_t(300 / 20 * kTurns / 2));
    pg.pull = 100us;
    co_await pg.sleep(30s);
    EXPECT_EQ(pg.answered.size(), 1000u);
    EXPECT_EQ(pg.turns.tries() + pg.turns.waiting(), 0u);
  });
}

// The only client that waits for an object connects again, while the object waits for
// its turn, or is tried: it keeps its place.
TEST(Turns, AClientThatConnectsAgainKeepsItsPlace) {
  for (const int nth_one : {kTurns + 1, kTurns}) {
    SCOPED_TRACE(nth_one);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      Waiting w(pg);
      w.is_tight = false;
      many(pg, 200, [&](int id, std::string o) {
        return id == nth_one ? w.op(id, o, w.a) : plain(id, o);
      });
      co_await pg.sleep(50us);
      pg.client_closed(w.a.get());
      pg.dispatch(w.op(1000, nth(nth_one), w.b));
      EXPECT_EQ(pg.recoveries, 200);  // the same loop
      co_await pg.sleep(1s);
      EXPECT_EQ(pg.pulled.size(), 200u);
      EXPECT_EQ(pg.pulled[nth_one - 1], nth(nth_one));
      EXPECT_EQ(pg.answered.size(), 200u);
      EXPECT_EQ(pg.answered[nth_one - 1], 1000);
    });
  }
}

// The interval changes while most of them wait for their turn. Those of the old one do
// nothing with it.
TEST(Turns, IntervalChange) {
  for (const bool primary : {true, false})
    for (const bool told : {false, true}) {
      SCOPED_TRACE(std::string(primary ? "primary" : "not primary") + (told ? ", told to wait" : ", held"));
      run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
        Waiting w(pg);
        w.is_tight = told;
        std::vector<std::shared_ptr<Conn>> clients;
        many(pg, 1000, [&](int id, std::string o) {
          return w.op(id, o, clients.emplace_back(std::make_shared<Conn>()));
        });
        co_await pg.sleep(1050us);
        const size_t before = pg.pulled.size(), answered = pg.answered.size();
        EXPECT_GT(before, size_t(kTurns));
        EXPECT_LT(before, 100u);
        pg.new_interval(primary);
        if (!primary)
          for (auto& c : clients) pg.client_closed(c.get());  // (they send them to the new one)
        co_await pg.sleep(1ms);
        EXPECT_EQ(pg.pulled.size(), before);
        EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);
        EXPECT_TRUE(pg.loops.empty());
        pg.activate();
        co_await pg.sleep(1s);
        EXPECT_EQ(pg.most_pulls, kTurns);
        EXPECT_TRUE(pg.held.empty());
        EXPECT_TRUE(pg.backoffs.empty());
        if (primary) EXPECT_TRUE(pg.missing.empty());
        else EXPECT_EQ(pg.pulled.size(), before);
        EXPECT_EQ(pg.answered.size(), primary && !told ? 1000u : answered);
      });
    }
}
// It is active again before the old ones had their turn.
TEST(Turns, ActiveAgainAtOnce) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    many(pg, 1000, plain);
    co_await pg.sleep(50us);
    pg.new_interval(true);
    pg.activate();
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.answered.size(), 1000u);
    EXPECT_EQ(pg.most_pulls, kTurns);
    EXPECT_EQ(pg.pulled.size(), 1000u + kTurns);
    EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);
  });
}

// The clients go, or the OSD stops, while most wait for their turn: no more tries.
TEST(Turns, NobodyWaitsAnyMore) {
  for (const bool stops : {false, true}) {
    SCOPED_TRACE(stops ? "the OSD stops" : "the client is gone");
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      Waiting w(pg);
      w.is_tight = false;
      many(pg, 1000, [&](int id, std::string o) { return w.op(id, o, w.a); });
      co_await pg.sleep(50us);
      if (stops) pg.stopping = true;
      else pg.client_closed(w.a.get());
      co_await pg.sleep(60s);
      EXPECT_EQ(pg.pulled.size(), size_t(kTurns));
      EXPECT_EQ(pg.turns.size() + pg.turns.waiting(), 0u);
      EXPECT_TRUE(pg.loops.empty());
      pg.held.clear();
    });
  }
}

// The PG's own recovery gets some meanwhile: no try for those.
TEST(Turns, RecoveredWhileItWaits) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    many(pg, 100, plain);
    for (int i = 100; i > 50; --i) co_await pg.recover(nth(i));
    co_await pg.sleep(1s);
    EXPECT_EQ(pg.answered.size(), 100u);
    EXPECT_EQ(pg.pulled.size(), 100u);
    EXPECT_LE(pg.most_pulls, kTurns + 1);
  });
}

// An unfound object that recovery gets later: an op at each step on the way.
void later_op_at(const std::string& step) {
  SCOPED_TRACE(step);
  run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    pg.missing = pg.unfound = {"a"};
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids());
    bool sent = false;
    pg.when[step] = [&] { sent = true; pg.dispatch({3, "a"}); };
    pg.unfound.clear();
    co_await pg.recover("a");  // as recovery_loop
    co_await pg.sleep(1ms);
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
      co_await pg.sleep(10us);
      pg.dispatch({2, "a"});  // during the pull
      co_await pg.sleep(1ms);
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
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["b"], Ids({2}));
    EXPECT_EQ(pg.held.size(), 2u);
    EXPECT_EQ(pg.recoveries, 2);  // not again for those left
    pg.dispatch({4, "a"});
    pg.unfound.clear();
    co_await pg.recover("a");
    co_await pg.sleep(1ms);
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
    co_await pg.sleep(2ms);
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
      if (i == kOps / 2) co_await pg.sleep(1ms);  // half of them during the commit
      pg.dispatch({i, "a", i % 3 == 0});
      all.push_back(i);
    }
    EXPECT_EQ(pg.held.size(), size_t(kOps));
    co_await pg.until([&] { return pg.ran["a"].size() == all.size(); });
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
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.held.size(), 3u);
    pg.unfound.clear();
    pg.when["active"] = [&] { pg.dispatch({4, "a"}); pg.dispatch({5, "b"}); };
    pg.activate();
    co_await pg.sleep(1ms);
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
        co_await pg.sleep(wait);
        pg.new_interval(true);
        pg.dispatch({2, "a"});
        co_await pg.sleep(peering);
        pg.activate();
        co_await pg.sleep(2ms);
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
    co_await pg.sleep(1ms);
    pg.missing.clear();
    pg.new_interval(true);
    pg.activate();  // it comes back
    pg.dispatch({1, "a"});
    co_await pg.sleep(1ms);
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
    co_await pg.sleep(1ms);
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
    co_await pg.sleep(10us);
    pg.dispatch({2, "a"});
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({2}));
  });
}

TEST(Held, ForEachSeesAll) {
  struct N { uint64_t seq; };
  HeldOps<std::string, N> h;
  auto seqs = [](std::vector<N> v) { Ids i; for (auto& n : v) i.push_back(n.seq); return i; };
  EXPECT_TRUE(h.hold("a", {2}));
  EXPECT_FALSE(h.hold("a", {1}));
  EXPECT_TRUE(h.hold("b", {4}));
  h.hold({3});
  int sum = 0;
  h.for_each([&](const N& n) { sum += n.seq; });
  EXPECT_EQ(sum, 10);
  EXPECT_EQ(h.size(), 4u);
  EXPECT_TRUE(h.take("a").empty());  // 3 waits for the PG, and may be on b
  EXPECT_EQ(seqs(h.take_all()), Ids({1, 2, 3, 4}));
  EXPECT_TRUE(h.empty());
  EXPECT_TRUE(h.take_all().empty());
  EXPECT_TRUE(h.hold("a", {5}));  // the first again
}

// ---- cancelled by an interval change (#91)

// The ticket's case: 0 waits for a replica that died, 1 and 2 for the lock, 3
// for the map.
TEST(Cancelled, LaterOpInTheStepOfTheNewMap) {
  for (size_t keep : {0, 1})  // whether 0 survives peering
    for (bool pipelined : {false, true}) {
      SCOPED_TRACE(std::to_string(keep) + (pipelined ? " pipelined" : ""));
      run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
        pg.replicas = 100ms;
        pg.pipelined = pipelined;
        for (int i = 0; i < 3; ++i) pg.dispatch({i, "a"});
        co_await pg.sleep(1ms);
        pg.when["map"] = [&] { pg.dispatch({3, "a"}); };
        pg.replicas = 0us;
        pg.new_interval(true, keep);
        co_await pg.sleep(1ms);
        pg.activate();
        co_await pg.sleep(1ms);
        EXPECT_EQ(pg.ran["a"], Ids({0, 1, 2, 3}));
        auto a = pg.answered;
        std::sort(a.begin(), a.end());
        EXPECT_EQ(a, Ids({0, 1, 2, 3}));  // each once
      });
    }
}

// Many, reads among them, on two objects; new ones all the time while they
// come back one by one.
TEST(Cancelled, ManyComeBackAmongNewOnes) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    constexpr int kOps = 3000;
    pg.replicas = 1s;
    Ids all, other;
    auto send = [&] {
      const int i = all.size();
      all.push_back(i);
      pg.dispatch({i, "a", i % 3 == 1});
      other.push_back(i + 2 * kOps);
      pg.dispatch({i + 2 * kOps, "b", i % 3 == 1});
    };
    for (int i = 0; i < kOps; ++i) send();
    co_await pg.sleep(1ms);
    pg.replicas = 0us;
    pg.when["map"] = pg.when["active"] = send;
    pg.new_interval(true);
    for (int i = 0; i < 50; ++i) {
      if (i == 3) pg.activate();
      send();
      co_await r.yield();
    }
    co_await pg.until([&] { return pg.answered.size() == all.size() + other.size(); });
    EXPECT_EQ(pg.ran["a"], all);
    EXPECT_EQ(pg.ran["b"], other);
  });
}

// Recovery holds the lock beyond peering: the new interval is active, and
// takes ops, before 1 and 2 get it.
TEST(Cancelled, ActiveBeforeTheyGetTheLock) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    co_await pg.locks["a"].lock();
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a", true});
    pg.new_interval(true);
    pg.dispatch({3, "a"});
    pg.activate();
    co_await pg.sleep(1ms);
    pg.dispatch({4, "a", true});
    pg.dispatch({5, "a"});
    pg.dispatch({6, "b"});
    EXPECT_EQ(pg.ran["b"], Ids({6}));  // no reason to wait
    pg.object_readable("a");           // nor to let the later ones go
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.held.size(), 3u);
    pg.locks["a"].unlock();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3, 4, 5}));
  });
}

// One is back while another still waits for the lock, whose owner reads from
// the disk: the later op waits for both.
TEST(Cancelled, TheyComeBackAtDifferentTimes) {
  run([](rt::Reactor&, Pg& pg) -> rt::Task<void> {
    pg.replicas = 100ms;
    pg.pipelined = true;
    pg.dispatch({1, "a"});  // in flight: the lock is free again
    co_await pg.sleep(1ms);
    co_await pg.locks["a"].lock();
    pg.dispatch({2, "a"});
    pg.replicas = 0us;
    pg.new_interval(true);
    EXPECT_TRUE(pg.held.empty());  // two to wait for, but nobody waits
    EXPECT_FALSE(pg.held.any_for("a"));
    pg.dispatch({3, "a"});
    pg.activate();
    co_await pg.sleep(1ms);  // 1 is back, 2 is not
    EXPECT_EQ(pg.held.size(), 2u);  // 1 and 3
    EXPECT_TRUE(pg.held.any_for("a"));
    EXPECT_FALSE(pg.held.any_for("b"));
    EXPECT_FALSE(pg.held.empty());
    EXPECT_EQ(pg.ran["a"], Ids());
    pg.locks["a"].unlock();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
    EXPECT_EQ(pg.answered, Ids({1, 2, 3}));
  });
}

// As ActiveBeforeTheyGetTheLock, with the object missing in the new interval.
TEST(Cancelled, ObjectMissingInTheNewInterval) {
  for (bool unfound : {false, true})
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      co_await pg.locks["a"].lock();
      pg.dispatch({1, "a"});
      pg.dispatch({2, "a"});
      pg.new_interval(true);
      pg.missing = {"a"};
      if (unfound) pg.unfound = {"a"};
      pg.dispatch({3, "a"});
      pg.activate();
      co_await pg.sleep(1ms);
      pg.locks["a"].unlock();
      co_await pg.sleep(1ms);
      if (unfound) {
        EXPECT_EQ(pg.held.size(), 3u);
        pg.unfound.clear();
        co_await pg.recover("a");
        co_await pg.sleep(1ms);
      }
      EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
    });
}

TEST(Cancelled, TwoIntervalChanges) {
  for (bool active_between : {false, true})
    for (bool lock_between : {false, true}) {
      SCOPED_TRACE(std::to_string(active_between) + std::to_string(lock_between));
      run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
        co_await pg.locks["a"].lock();
        pg.dispatch({1, "a"});
        pg.dispatch({2, "a"});
        pg.when["map"] = [&] { pg.dispatch({3, "a"}); };
        pg.new_interval(true);
        if (active_between) pg.activate();
        pg.replicas = 10ms;  // cancelled again while they wait for replicas
        if (lock_between) pg.locks["a"].unlock();
        co_await pg.sleep(1ms);
        pg.dispatch({4, "a"});
        pg.when["map"] = [&] { pg.dispatch({5, "a"}); };
        pg.new_interval(true);
        pg.replicas = 0us;
        pg.activate();
        if (!lock_between) {
          co_await pg.sleep(1ms);
          pg.locks["a"].unlock();
        }
        co_await pg.sleep(1ms);
        EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3, 4, 5}));
      });
    }
}

// Not the primary any more, then again: the client has sent them again, and
// nobody waits for the old ones, which are dropped.
TEST(Cancelled, NoLongerPrimary) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    co_await pg.locks["a"].lock();
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    pg.new_interval(false);
    pg.new_interval(true);
    pg.activate();
    co_await pg.sleep(1ms);
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    pg.dispatch({3, "a"});
    EXPECT_EQ(pg.held.size(), 0u);
    pg.locks["a"].unlock();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.dropped, Ids({1, 2}));
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
  });
}

// Their connection closes: they do not come back, later ones do not wait for
// ever, and what the client sends again runs in its new place.
TEST(Cancelled, ConnectionClosed) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    auto one = std::make_shared<Conn>();
    co_await pg.locks["a"].lock();
    pg.dispatch({1, "a", false, one});
    pg.dispatch({2, "a"});
    pg.dispatch({3, "a", false, one});
    pg.new_interval(true);
    pg.dispatch({4, "a"});
    pg.activate();
    co_await pg.sleep(1ms);
    one->closed = true;
    pg.dispatch({1, "a"});
    pg.dispatch({3, "a"});
    pg.locks["a"].unlock();
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.dropped, Ids({1, 3}));
    EXPECT_EQ(pg.ran["a"], Ids({2, 4, 1, 3}));
  });
}

// Sent again (1 again, on a new connection) while the first copy waits for its
// replicas; then the interval changes. Peering keeps the write or not.
TEST(Cancelled, AnsweredFromTheLog) {
  for (size_t keep : {0, 1}) {
    SCOPED_TRACE(keep);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      auto one = std::make_shared<Conn>();
      pg.replicas = 10ms;
      pg.dispatch({1, "a", false, one});
      co_await pg.sleep(1ms);
      one->closed = true;
      pg.dispatch({1, "a"});  // waits for the first one's replicas
      pg.when["map"] = [&] { pg.dispatch({2, "a"}); };
      pg.replicas = 0us;
      pg.new_interval(true, keep);
      pg.activate();  // before either has found out
      co_await pg.sleep(1ms);
      EXPECT_EQ(pg.ran["a"], Ids({1, 2}));  // once
      EXPECT_EQ(pg.answered, Ids({1, 2}));
      EXPECT_EQ(pg.dropped, Ids({1}));
    });
  }
}

// An op ends after its PG's lists are gone, and others are there.
TEST(Cancelled, EndsAfterTheListsAreGone) {
  const std::string a = "a";
  auto h = std::make_unique<Held>();
  Held::Running one(1, a), two(2, a);
  h->begin(one);
  h->begin(two);
  h->interval_change();
  h = std::make_unique<Held>();
  EXPECT_FALSE(h->end(one));
  h->hold("a", Op{3, "a", false, nullptr, 3});
  EXPECT_FALSE(h->end(two));
  EXPECT_FALSE(h->end(two));
  EXPECT_EQ(h->take("a").size(), 1u);
  Held::Running three(3, a);
  h->begin(three);
  h.reset();  // while it runs
  EXPECT_FALSE(three.is_linked());
}

// Writes wait for the end of the chunk, and reads that came after them on the
// same object; other reads do not. More come in the step in which it ends.
TEST(Scrub, LaterOpsAtTheEndOfTheChunk) {
  run([](rt::Reactor&, Pg& pg) -> rt::Task<void> {
    rt::spawn(pg.scrub("a", "c", 1ms));
    pg.dispatch({10, "a", true});
    EXPECT_EQ(pg.ran["a"], Ids({10}));
    co_await pg.sleep(20us);
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a"});
    pg.dispatch({3, "a", true});
    pg.dispatch({4, "b", true});
    pg.dispatch({5, "c"});  // not in the chunk
    pg.when["scrubbed"] = [&] {
      pg.dispatch({6, "a"});
      pg.dispatch({7, "a", true});
    };
    co_await pg.sleep(500us);
    EXPECT_EQ(pg.held.size(), 3u);
    EXPECT_EQ(pg.ran["b"], Ids({4}));
    EXPECT_EQ(pg.ran["c"], Ids({5}));
    co_await pg.sleep(1ms);
    pg.dispatch({8, "a"});
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["a"], Ids({10, 1, 2, 3, 6, 7, 8}));
    EXPECT_EQ(pg.scrubbed, 1);
  });
}

// Those that have begun go on, and scrub waits for them: it reads the object
// as they leave it. Pipelined, 1 is in flight; 2 and 3 want the lock.
TEST(Scrub, BegunBeforeTheChunk) {
  for (bool pipelined : {false, true})
    run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
      pg.replicas = 1ms;
      pg.pipelined = pipelined;
      pg.dispatch({1, "a"});
      co_await pg.sleep(10us);
      co_await pg.locks["b"].lock();
      pg.dispatch({2, "b"});
      pg.dispatch({3, "b"});
      rt::spawn(pg.scrub("a", "c", 1ms));
      pg.dispatch({4, "a"});
      pg.dispatch({5, "b"});
      co_await pg.sleep(5ms);
      EXPECT_EQ(pg.ran["a"], Ids({1}));
      EXPECT_EQ(pg.scrubbed, 0);
      pg.locks["b"].unlock();
      co_await pg.sleep(10ms);
      EXPECT_EQ(pg.ran["a"], Ids({1, 4}));
      EXPECT_EQ(pg.ran["b"], Ids({2, 3, 5}));
      EXPECT_EQ(pg.scrubbed, 1);
    });
}

// A read that repairs our copy has the lock. If scrub waits for a write behind
// it, the repair must not wait for scrub; once scrub reads, it must.
TEST(Scrub, ReadRepairBeforeAWrite) {
  for (bool begun : {false, true})
    run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
      pg.damaged = {"a"};
      pg.disk = [] { return 100us; };
      if (!begun) {
        rt::spawn(pg.scrub("a", "b", 1ms));
        co_await pg.sleep(20us);
      }
      pg.dispatch({1, "a", true});
      pg.dispatch({2, "a"});
      if (begun) rt::spawn(pg.scrub("a", "b", 1ms));
      pg.dispatch({3, "a"});
      co_await pg.until([&] { return pg.answered.size() == 3; });
      EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
      EXPECT_TRUE(pg.damaged.empty());
      EXPECT_EQ(pg.scrubbed, 1);
    });
}

// Objects without a good copy, read again after each error: the chunk starts all
// the same, and a write to another object in it waits for the chunk only.
TEST(Scrub, BadObjectsReadAgainAndAgain) {
  for (int bad : {1, 4, 8, 32})
    for (unsigned seed = 0; seed < 5; ++seed) {
      SCOPED_TRACE(std::to_string(bad) + " bad, seed " + std::to_string(seed));
      run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
        std::mt19937 rng(seed);
        pg.poll = 1ms;  // as scrub_loop
        pg.pull = 300us;
        pg.disk = [&] { return std::chrono::microseconds(30 + rng() % 40); };
        bool stop = false;
        int id = 1000, reading = bad;
        for (int i = 0; i < bad; ++i) {
          const std::string o = "a" + std::to_string(i);
          pg.damaged.insert(o);
          pg.hopeless.insert(o);
          rt::spawn_fn([&, o]() -> rt::Task<void> {
            while (!stop) {
              const int me = id++;
              pg.dispatch({me, o, true});
              while (std::find(pg.answered.rbegin(), pg.answered.rend(), me) == pg.answered.rend())
                co_await pg.sleep(10us);
            }
            --reading;
          });
        }
        co_await pg.sleep(5ms);
        for (int i = 1; i <= 20 && !testing::Test::HasFailure(); ++i) {
          rt::spawn(pg.scrub("a", "b", 1ms));
          co_await pg.sleep(10us);
          pg.dispatch({i, "az"});
          EXPECT_EQ(pg.ran["az"].size(), size_t(i - 1));  // held
          co_await pg.sleep(4ms);  // the repairs that had begun, a poll, the chunk
          EXPECT_EQ(pg.ran["az"].size(), size_t(i));
          co_await pg.until([&] { return !pg.range_done; });
        }
        stop = true;
        co_await pg.until([&] { return !reading; });
        EXPECT_EQ(pg.damaged.size(), size_t(bad));
      });
    }
}

// Notify acks and pings go ahead of ops held for a scrub, not of those held for
// a missing object or for the PG; an interval change in between loses none.
TEST(Scrub, AcksGoAhead) {
  run([](rt::Reactor&, Pg& pg) -> rt::Task<void> {
    pg.dispatch({1, "a"});
    rt::spawn(pg.scrub("a", "b", 1ms));
    co_await pg.sleep(100us);
    pg.dispatch({2, "a"});
    pg.dispatch({3, "a", true});
    pg.dispatch(an_ack(4, "a"));
    co_await pg.sleep(100us);
    EXPECT_EQ(pg.ran["a"], Ids({1, 4}));
    // Between the end of the chunk and the held ones' turn: with the others.
    pg.when["scrubbed"] = [&] { pg.dispatch(an_ack(5, "a")); };
    co_await pg.sleep(2ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 4, 2, 3, 5}));

    rt::spawn(pg.scrub("a", "b", 1ms));
    pg.missing = {"a"};
    pg.dispatch({6, "a"});
    pg.dispatch(an_ack(7, "a"));
    EXPECT_EQ(pg.held.size(), 2u);
    co_await pg.sleep(5ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 4, 2, 3, 5, 7, 6}));  // recovered, and 6 waits for the scrub still

    co_await pg.locks["a"].lock();
    rt::spawn(pg.scrub("a", "b", 1ms));
    pg.dispatch({8, "a"});
    pg.dispatch(an_ack(9, "a"));  // begins, and waits for the lock
    EXPECT_EQ(pg.held.size(), 1u);
    pg.new_interval(true);
    pg.dispatch(an_ack(10, "a"));
    pg.activate();
    pg.locks["a"].unlock();
    co_await pg.sleep(5ms);
    EXPECT_EQ(pg.ran["a"], Ids({1, 4, 2, 3, 5, 7, 6, 9, 10, 8}));
    EXPECT_EQ(pg.answered.size(), 10u);
  });
}

// The next chunk begins in the same step, and then the same chunk again and
// again: a write waits for its own chunk, not for the whole scrub.
TEST(Scrub, ChunksWithoutABreak) {
  run([](rt::Reactor&, Pg& pg) -> rt::Task<void> {
    rt::spawn(pg.scrub("a", "b", 1ms));
    pg.dispatch({1, "a"});
    pg.dispatch({2, "a", true});
    pg.when["scrubbed"] = [&] { rt::spawn(pg.scrub("b", "c", 10s)); };
    co_await pg.sleep(2ms);
    pg.dispatch({3, "a"});
    pg.dispatch({4, "b"});
    EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
    EXPECT_EQ(pg.ran["b"], Ids());
    co_await pg.sleep(11s);
    EXPECT_EQ(pg.ran["b"], Ids({4}));
    Ids sent{1, 2, 3};
    for (int i = 5; i < 100; ++i) {
      rt::spawn(pg.scrub("a", "b", 1ms));
      co_await pg.sleep(100us);
      sent.push_back(i);
      pg.dispatch({i, "a"});
      co_await pg.sleep(1ms);  // (the end, then a commit of the PG's stats)
      EXPECT_EQ(pg.ran["a"], sent);
    }
  });
}

// The scrub ends late after an interval change: the new interval is active.
TEST(Scrub, IntervalChange) {
  for (bool primary : {true, false})
    for (bool draining : {false, true}) {
      SCOPED_TRACE(std::to_string(primary) + std::to_string(draining));
      run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
        co_await pg.locks["a"].lock();
        if (draining) pg.dispatch({1, "a"});
        rt::spawn(pg.scrub("a", "b", 1ms));
        if (!draining) {
          co_await pg.sleep(20us);
          pg.dispatch({1, "a"});
        }
        pg.dispatch({2, "a"});
        pg.when["map"] = [&] { pg.dispatch({3, "a"}); };
        pg.new_interval(primary);
        if (!primary) pg.new_interval(true);
        pg.activate();
        pg.dispatch({4, "a"});
        pg.locks["a"].unlock();
        co_await pg.sleep(5ms);
        pg.dispatch({5, "a"});
        co_await pg.sleep(1ms);
        // Not primary for a while: the clients send 1 to 3 again.
        EXPECT_EQ(pg.ran["a"], primary ? Ids({1, 2, 3, 4, 5}) : Ids({4, 5}));
        EXPECT_EQ(pg.scrubbed, draining ? 0 : 1);
      });
    }
}

// The chunk ends while the PG may not serve, or the object is missing.
TEST(Scrub, OtherWaitsAtTheEndOfTheChunk) {
  for (bool laggy : {false, true})
    run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
      rt::spawn(pg.scrub("a", "b", 1ms));
      pg.dispatch({1, "a"});
      if (laggy) pg.laggy = true;
      else pg.missing = pg.unfound = {"a"};
      pg.dispatch({2, "a"});
      co_await pg.sleep(2ms);
      pg.dispatch({3, "a"});
      EXPECT_EQ(pg.ran["a"], Ids());
      pg.unfound.clear();
      if (laggy) pg.activate();
      else co_await pg.recover("a");
      co_await pg.sleep(1ms);
      EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3}));
    });
}

// The interval changes during a read's repair (or a write's): it starts again
// before the later ones.
TEST(Scrub, IntervalChangeDuringARepair) {
  for (bool read : {true, false})
    for (bool scrub : {false, true})
      run([&](rt::Reactor&, Pg& pg) -> rt::Task<void> {
        pg.damaged = {"a"};
        pg.dispatch({1, "a", read});
        pg.dispatch({2, "a"});
        if (scrub) rt::spawn(pg.scrub("a", "b", 1ms));
        co_await pg.sleep(20us);
        pg.dispatch({3, "a"});
        pg.new_interval(true);
        pg.dispatch({4, "a"});
        pg.activate();
        co_await pg.until([&] { return pg.answered.size() == 4; });
        EXPECT_EQ(pg.ran["a"], Ids({1, 2, 3, 4}));
      });
}

TEST(Scrub, AnyIn) {
  Held h;
  EXPECT_TRUE(h.any_in("a", "z").empty());
  for (auto o : {"a", "b", "c"}) h.hold(o, Op{1, o, false, nullptr, 1});
  const std::string d = "d";
  Held::Running r(9, d);
  h.begin(r);
  h.interval_change();  // d is waited for, but none is held for it
  using Names = std::vector<std::string>;
  EXPECT_EQ(h.any_in("a", "z"), Names({"a", "b", "c"}));
  EXPECT_EQ(h.any_in("a", "c"), Names({"a", "b"}));
  EXPECT_EQ(h.any_in("aa", "b"), Names());
  EXPECT_EQ(h.any_in("b", "b"), Names());
}

// Anything in any order: the ops on each object run once each, as they came.
TEST(HeldModel, RandomSteps) {
  int scrubbed = 0;
  for (unsigned seed = 0; seed < 40; ++seed) {
    SCOPED_TRACE(seed);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      std::mt19937 rng(seed);
      pg.replicas = std::chrono::microseconds(seed % 4 * 40);
      pg.pipelined = seed % 8 >= 4;
      if (seed % 3)  // else never
        pg.disk = [&] { return std::chrono::microseconds(rng() % 4 ? 0 : rng() % 200); };
      // Else most objects are missing most of the time, and few ops run when
      // the interval changes.
      const bool healthy = seed / 8 % 2;
      const std::vector<std::string> names{"a", "b", "c"};
      std::map<std::string, Ids> sent;
      auto send = [&](const std::string& o) {
        sent[o].push_back(3 * sent[o].size() + (o[0] - 'a'));
        pg.dispatch({sent[o].back(), o, rng() % 3 == 0});
      };
      for (int step = 0; step < 5000; ++step) {
        const auto o = names[rng() % names.size()];
        for (auto s : {"commit", "released", "unlocked", "active", "map", "scrubbed"})
          if (rng() % 2) pg.when[s] = [&, o] { send(o); };
        auto what = rng() % 14;
        if (healthy && (what < 2 || what == 4)) what = 8;
        switch (what) {
          case 0: pg.missing.insert(o); break;
          case 1: pg.missing.insert(o); pg.unfound.insert(o); break;
          case 2:
          case 3: pg.unfound.erase(o); rt::spawn(pg.recover(o)); break;
          case 4: pg.laggy = true; break;
          case 5: if (!pg.active || pg.laggy) pg.activate(); break;
          case 6: co_await pg.sleep(std::chrono::microseconds(rng() % 300)); break;
          case 7: pg.new_interval(true, rng() % 4); break;
          case 12: pg.damaged.insert(o); break;
          case 13:
            if (!pg.range_done)
              rt::spawn(pg.scrub(o, rng() % 2 ? "z" : o + "a", std::chrono::microseconds(rng() % 200)));
            break;
          default: send(o);
        }
      }
      pg.when.clear();
      pg.unfound.clear();
      pg.activate();
      for (auto& o : names) co_await pg.recover(o);
      size_t n = 0;
      for (auto& o : names) n += sent[o].size();
      co_await pg.until([&] { return pg.answered.size() >= n; });
      EXPECT_EQ(pg.answered.size(), n);  // each once
      for (auto& o : names) {
        const auto [a, b] = std::mismatch(pg.ran[o].begin(), pg.ran[o].end(), sent[o].begin(), sent[o].end());
        EXPECT_TRUE(pg.ran[o] == sent[o]) << o << ": differ at " << a - pg.ran[o].begin() << " of "
                                          << sent[o].size() << ", " << pg.ran[o].size() << " ran";
      }
      scrubbed += pg.scrubbed;
    });
  }
  EXPECT_GT(scrubbed, 1000);
}

// ------------------------------------------------------------- backoff.h

TestBackoffs::Backoff backoff(std::shared_ptr<Conn> c, int pg, std::string begin, std::string end = "",
                             uint32_t map = 0, std::set<std::string> objects = {}) {
  TestBackoffs::Backoff b;
  b.conn = std::move(c);
  b.pg = pg;
  b.end = end.empty() ? begin : end;
  b.begin = std::move(begin);
  b.map = map;
  b.objects = std::move(objects);
  return b;
}

TEST(Backoff, OnlyThatClientPgAndRange) {
  TestBackoffs b(1, 4);
  auto x = std::make_shared<Conn>(), y = std::make_shared<Conn>();
  EXPECT_FALSE(b.blocks(x.get(), 0, "m"));
  EXPECT_EQ(b.add(backoff(x, 0, "m"))->id, 1u);
  EXPECT_EQ(b.add(backoff(x, 1, "c", "f"))->id, 5u);
  EXPECT_TRUE(b.blocks(x.get(), 0, "m"));
  for (auto o : {"l", "n", "", "mm"}) EXPECT_FALSE(b.blocks(x.get(), 0, o)) << o;
  EXPECT_FALSE(b.blocks(y.get(), 0, "m"));
  EXPECT_FALSE(b.blocks(x.get(), 1, "m"));
  for (auto o : {"c", "d", "eee"}) EXPECT_TRUE(b.blocks(x.get(), 1, o)) << o;
  for (auto o : {"b", "f", "g"}) EXPECT_FALSE(b.blocks(x.get(), 1, o)) << o;
  EXPECT_FALSE(b.add(backoff(x, 0, "m")));  // it has that one
  EXPECT_FALSE(b.add(backoff(x, 1, "c", "z")));
  EXPECT_TRUE(b.add(backoff(y, 0, "m")));
  EXPECT_TRUE(b.any_in(0));
  EXPECT_FALSE(b.any_in(2));
  b.forget(y.get());
  EXPECT_EQ(b.size(), 2u);
  b.forget(x.get());
  EXPECT_TRUE(b.empty());
  EXPECT_FALSE(b.any_in(0));
}

// A client has one list of ids for its connection, whichever core they are from.
// (With the same id twice, Ceph's client never sends what the second one held.)
TEST(Backoff, IdsOfAllCoresDiffer) {
  std::set<uint64_t> ids;
  auto x = std::make_shared<Conn>();
  for (unsigned core = 0; core < 3; ++core) {
    TestBackoffs b(core, 3);
    for (int pg = 0; pg < 10; ++pg) EXPECT_TRUE(ids.insert(b.add(backoff(x, pg, "", "~"))->id).second);
  }
  // As the OSD makes them: without a core, there are none.
  EXPECT_FALSE(std::is_default_constructible_v<TestBackoffs>);
}

// It goes on only once it has acknowledged, in whichever order that and the end
// come; until then what comes is dropped.
TEST(Backoff, NotBeforeTheAck) {
  auto x = std::make_shared<Conn>(), y = std::make_shared<Conn>();
  TestBackoffs::Backoff out;
  auto yes = [](auto&) { return true; };
  auto no = [](auto&) { return false; };
  for (std::string end : {"", "z"}) {
    TestBackoffs b(0, 1);
    uint64_t id = b.add(backoff(x, 0, "m", end))->id;
    EXPECT_TRUE(b.release(yes).empty());
    EXPECT_TRUE(b.blocks(x.get(), 0, "m"));
    EXPECT_FALSE(b.ack(y.get(), id, &out));  // another client's
    EXPECT_FALSE(b.ack(x.get(), id + 1, &out));
    EXPECT_TRUE(b.release(no).empty());  // over once is over
    EXPECT_TRUE(b.ack(x.get(), id, &out));
    EXPECT_EQ(out.id, id);
    EXPECT_FALSE(b.blocks(x.get(), 0, "m"));
    EXPECT_FALSE(b.ack(x.get(), id, &out));  // twice

    id = b.add(backoff(x, 0, "m", end))->id;
    EXPECT_FALSE(b.ack(x.get(), id, &out));
    EXPECT_TRUE(b.release(no).empty());
    EXPECT_TRUE(b.blocks(x.get(), 0, "m"));
    EXPECT_EQ(b.release(yes).size(), 1u);
    EXPECT_TRUE(b.empty());
    EXPECT_TRUE(b.release(yes).empty());
  }
}

// Which are looked at: for one object, for one PG.
TEST(Backoff, ReleaseOnlyWhatChanged) {
  TestBackoffs b(0, 1);
  auto x = std::make_shared<Conn>(), y = std::make_shared<Conn>();
  TestBackoffs::Backoff out;
  for (auto& c : {x, y})
    for (int pg : {0, 1})
      for (auto o : {"a", "b"}) b.ack(c.get(), b.add(backoff(c, pg, o))->id, &out);
  int looked = 0;
  auto yes = [&](auto&) { return ++looked > 0; };
  EXPECT_EQ(b.release(0, "a", yes).size(), 2u);
  EXPECT_EQ(looked, 2);
  EXPECT_TRUE(b.release(0, "a", yes).empty());
  EXPECT_TRUE(b.release(7, yes).empty());
  EXPECT_EQ(b.release(1, yes).size(), 4u);
  EXPECT_EQ(looked, 6);
  EXPECT_EQ(b.size(), 2u);
}

// What clients can make us keep is limited, whether they acknowledge or not.
// Then there is one for the PG, and none for its objects.
TEST(Backoff, OneForAllAboveANumber) {
  for (int acks : {0, 2, 4}) {
    TestBackoffs b(0, 1, 4);
    auto x = std::make_shared<Conn>(), y = std::make_shared<Conn>();
    TestBackoffs::Backoff out;
    const std::set<std::string> objects{"a", "b", "c", "d"};
    std::set<uint64_t> ids;
    for (auto& o : objects) {
      EXPECT_FALSE(b.crowded(x.get(), 0));
      const auto id = b.add(backoff(x, 0, o))->id;
      if (int(ids.size()) < acks) b.ack(x.get(), id, &out);
      ids.insert(id);
    }
    const auto others = b.add(backoff(y, 0, "a"))->id;
    const auto elsewhere = b.add(backoff(x, 1, "a"))->id;
    b.ack(x.get(), elsewhere, &out);
    EXPECT_TRUE(b.crowded(x.get(), 0));
    EXPECT_FALSE(b.crowded(x.get(), 1));
    EXPECT_FALSE(b.crowded(y.get(), 0));
    EXPECT_FALSE(b.add(backoff(x, 0, "", "~")));  // not both
    b.release(0, "a", [](auto&) { return true; });  // (over; told at once if it was acknowledged)
    const auto ended = b.join(x.get(), 0);
    EXPECT_EQ(ended.size(), acks ? 3u : 4u);
    for (auto& e : ended) {
      EXPECT_TRUE(ids.count(e.id));
      EXPECT_FALSE(b.ack(x.get(), e.id, &out));  // its ack, if it comes now, is for nothing
    }
    EXPECT_TRUE(b.join(x.get(), 0).empty());
    EXPECT_FALSE(b.crowded(x.get(), 0));
    const auto all = b.add(backoff(x, 0, "", "~", 0, objects))->id;
    EXPECT_FALSE(b.add(backoff(x, 0, "a")));  // not both, and not twice
    EXPECT_FALSE(b.add(backoff(x, 0, "", "~")));
    for (auto o : {"a", "e"}) EXPECT_TRUE(b.blocks(x.get(), 0, o));
    EXPECT_FALSE(b.keeps(x.get(), 0, "e"));  // it does not know yet
    b.ack(x.get(), all, &out);
    EXPECT_TRUE(b.keeps(x.get(), 0, "e"));
    EXPECT_FALSE(b.keeps(y.get(), 0, "e"));
    EXPECT_TRUE(b.keeps(x.get(), 1, "a"));
    EXPECT_FALSE(b.keeps(x.get(), 1, "b"));
    // It goes on when half of the objects are there.
    std::set<std::string> missing = objects;
    auto there = [&](std::string o) {
      missing.erase(o);
      auto go = b.release(0, o, [&](auto& f) {
        return b.may_go_on(f, 0, {true, true, false}, [&](auto& m) { return missing.count(m) > 0; },
                           [](auto&) { return false; });
      });
      std::set<uint64_t> told;
      for (auto& f : go) told.insert(f.id);
      return told;
    };
    EXPECT_EQ(there("c"), std::set<uint64_t>{});
    EXPECT_EQ(there("e"), std::set<uint64_t>{});  // nobody waits for it
    EXPECT_EQ(there("d"), std::set<uint64_t>{all});
    EXPECT_FALSE(b.blocks(x.get(), 0, "e"));
    EXPECT_FALSE(b.keeps(x.get(), 0, "e"));
    EXPECT_TRUE(b.add(backoff(x, 0, "a")));  // still missing
    EXPECT_EQ(b.size(), 3u);
    b.forget(x.get());
    EXPECT_EQ(b.size(), 1u);
    EXPECT_TRUE(b.ack(y.get(), others, &out));  // it was over before the ack
    EXPECT_TRUE(b.empty());
  }
  // The connection ends while the whole PG waits.
  TestBackoffs b(0, 1, 4);
  auto x = std::make_shared<Conn>();
  b.add(backoff(x, 0, "", "~", 0, {"a", "b"}));
  b.forget(x.get());
  EXPECT_TRUE(b.release(0, "a", [](auto&) { return true; }).empty());
  EXPECT_FALSE(b.any_in(0));
}

// When it goes on: also when the PG is not ours any more, or gone.
// Who waits for an object: not one that has only to acknowledge before it goes on, or
// that waits with the whole PG for something else.
TEST(Backoff, WaitedFor) {
  TestBackoffs b(0, 1, 2);
  using Names = std::vector<std::string>;
  auto a = std::make_shared<Conn>(), c = std::make_shared<Conn>();
  EXPECT_FALSE(b.waits_for(0, "x"));
  EXPECT_EQ(b.waited_for(0), Names{});
  b.add(backoff(a, 0, "x"));
  b.add(backoff(c, 0, "x"));
  EXPECT_TRUE(b.waits_for(0, "x"));
  EXPECT_FALSE(b.waits_for(0, "y"));
  EXPECT_FALSE(b.waits_for(1, "x"));
  EXPECT_EQ(b.waited_for(0), Names{"x"});
  b.forget(a.get());
  EXPECT_TRUE(b.waits_for(0, "x"));
  EXPECT_TRUE(b.release(0, [](auto&) { return true; }).empty());  // (not acknowledged)
  EXPECT_EQ(b.size(), 1u);
  EXPECT_FALSE(b.waits_for(0, "x"));
  EXPECT_EQ(b.waited_for(0), Names{});
  b.add(backoff(a, 0, "", "~"));  // the PG is not active, say
  EXPECT_FALSE(b.waits_for(0, "y"));
  b.forget(a.get());
  auto all = backoff(a, 0, "", "~");
  all.objects = {"x", "y"};
  b.add(all);
  EXPECT_EQ(b.waited_for(0), (Names{"x", "y"}));
  b.release(0, [](auto&) { return true; });
  EXPECT_EQ(b.waited_for(0), Names{});
}

TEST(Backoff, WhenItGoesOn) {
  TestBackoffs b(0, 1, 4);
  auto x = std::make_shared<Conn>();
  std::set<std::string> missing;
  bool held = false;
  auto go = [&](const TestBackoffs::Backoff& f, PgNow pg, uint32_t epoch = 5) {
    return b.may_go_on(f, epoch, pg, [&](auto& o) { return missing.count(o) > 0; }, [&](auto&) { return held; });
  };
  const auto whole = backoff(x, 0, "a", "z"), one = backoff(x, 0, "m"), map = backoff(x, 0, "a", "z", 7),
             crowd = backoff(x, 0, "a", "z", 0, {"m", "n", "o", "p"});
  const PgNow serves{true, true, false}, not_ours{}, inactive{true, false, false}, waits{true, true, true};
  for (auto& f : {whole, one, crowd}) {
    EXPECT_TRUE(go(f, serves));
    EXPECT_TRUE(go(f, not_ours));  // moved, or its pool was deleted
    EXPECT_FALSE(go(f, inactive));
  }
  EXPECT_FALSE(go(whole, waits));  // the held ops are older
  EXPECT_FALSE(go(map, serves, 6));
  EXPECT_FALSE(go(map, not_ours, 6));  // it may be ours in that map
  EXPECT_TRUE(go(map, serves, 7));
  EXPECT_TRUE(go(map, not_ours, 8));
  EXPECT_FALSE(go(map, inactive, 8));
  missing = {"m", "n"};
  EXPECT_TRUE(go(crowd, serves));
  EXPECT_FALSE(go(one, serves));
  EXPECT_TRUE(go(one, not_ours));
  EXPECT_TRUE(go(whole, serves));
  missing = {"m", "n", "p"};
  EXPECT_FALSE(go(crowd, serves));
  EXPECT_TRUE(go(crowd, not_ours));
  missing.clear();
  held = true;
  EXPECT_FALSE(go(one, serves));
}

TEST(Held, DropIf) {
  Held h;
  Op a{1, "a"}, b{2, "a"}, c{3, "b"};
  a.seq = 1, b.seq = 2, c.seq = 3;
  auto x = a.conn;
  b.conn = c.conn = x;
  Op other{4, "a"};
  other.seq = 4;
  h.hold(a);
  h.hold("a", b);
  h.hold("b", c);
  h.hold("a", other);
  EXPECT_EQ(h.drop_if([&](const Op& o) { return o.conn == x; }), 3u);
  EXPECT_EQ(h.size(), 1u);
  EXPECT_FALSE(h.must_wait_for_pg(true));
  EXPECT_FALSE(h.must_wait_for("b", false));  // nothing left of it
  EXPECT_TRUE(h.must_wait_for("a", false));
  // One that began in an earlier interval still holds up later ones.
  Op d{5, "c"};
  d.seq = 5;
  const std::string oid = "c";
  Held::Running run(5, oid);
  h.begin(run);
  h.interval_change();
  Op e{6, "c"};
  e.seq = 6;
  h.hold("c", e);
  EXPECT_EQ(h.drop_if([](const Op&) { return true; }), 2u);
  EXPECT_TRUE(h.must_wait_for("c", false));
  EXPECT_FALSE(h.end(run));
  EXPECT_FALSE(h.must_wait_for("c", false));
}

// Clients as Ceph's are: they keep their ops until those are answered, keep
// back what they are told to, and send all of it again, in order, when they may
// go on or have connected again. Messages take time, both ways. Each write runs
// once, those of one client on one object in their order, and none is forgotten.
// (Ceph's Objecter: _send_op and handle_osd_backoff.)
struct CephBackoffs {
  struct B {
    uint64_t id;
    std::string begin, end;
  };
  std::map<std::string, B> by_begin;
  std::map<uint64_t, B*> by_id;
  // It looks at one only: the last that begins before o, or else the next.
  bool block(const std::string& o) const {
    auto q = by_begin.lower_bound(o);
    if (q != by_begin.begin()) {
      --q;
      if (o >= q->second.end) ++q;
    }
    return q != by_begin.end() && (o == q->second.begin || (o > q->second.begin && o < q->second.end));
  }
  void add(uint64_t id, const std::string& begin, const std::string& end) {
    B& b = by_begin[begin];
    by_id.insert({id, &b});  // (one with that id stays)
    b = {id, begin, end};
  }
  bool remove(uint64_t id) {  // false: it knows none, and sends nothing
    auto p = by_id.find(id);
    if (p == by_id.end()) return false;
    by_begin.erase(std::string(p->second->begin));
    by_id.erase(p);
    return true;
  }
};

// One that runs when its client is told to wait, and only later finds that the
// interval changed: by then the client may go on. It does not start again here, as
// an older one was dropped, and comes only now.
TEST(HeldModel, NotAgainAfterABackoff) {
  run([](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
    auto conn = std::make_shared<Conn>();
    std::vector<std::chrono::microseconds> disk{500us, 10us};
    pg.disk = [&] {
      auto d = disk.empty() ? 0us : disk.back();
      if (!disk.empty()) disk.pop_back();
      return d;
    };
    std::vector<std::pair<uint64_t, bool>> told;
    pg.tell = [&](const TestBackoffs::Backoff& b, bool block) { told.push_back({b.id, block}); };
    Op one{1, "b"}, two{2, "b"}, other{3, "c"};
    one.conn = two.conn = other.conn = conn;
    pg.dispatch(one);
    pg.dispatch(two);
    pg.new_interval(true);
    co_await pg.sleep(20us);  // the first is held now, the second reads
    EXPECT_EQ(pg.held.size(), 1u);
    pg.tight = [] { return true; };
    pg.dispatch(other);
    EXPECT_EQ(pg.held.size(), 0u);
    EXPECT_EQ(told.size(), 1u);
    TestBackoffs::Backoff out;
    EXPECT_FALSE(pg.backoffs.ack(conn.get(), told.at(0).first, &out));
    pg.activate();
    co_await pg.sleep(100us);
    EXPECT_EQ(told.size(), 2u);
    EXPECT_TRUE(pg.backoffs.empty());
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["b"], Ids{});
    for (auto& op : {one, two, other}) pg.dispatch(op);
    co_await pg.sleep(1ms);
    EXPECT_EQ(pg.ran["b"], Ids({1, 2}));
    EXPECT_EQ(pg.ran["c"], Ids({3}));
  });
}

// 300 seeds, in parts that can run at the same time.
constexpr unsigned kSeeds = 50;
struct HeldModelSeeds : ::testing::TestWithParam<unsigned> {};
INSTANTIATE_TEST_SUITE_P(From, HeldModelSeeds, ::testing::Range(0u, 6 * kSeeds, kSeeds));

TEST_P(HeldModelSeeds, BackoffRandomSteps) {
  int told = 0, reconnected = 0, crowds = 0, joined = 0;
  for (unsigned seed = GetParam(); seed < GetParam() + kSeeds; ++seed) {
    SCOPED_TRACE(seed);
    run([&](rt::Reactor& r, Pg& pg) -> rt::Task<void> {
      std::mt19937 rng(seed);
      // (Backoffs orders by address. So that a seed gives the same run each time,
      // and all orders come up: from the seed, and not from the heap.)
      std::vector<std::shared_ptr<Conn>> conns(400);
      for (auto& c : conns) c = std::make_shared<Conn>();
      std::sort(conns.begin(), conns.end());
      std::shuffle(conns.begin(), conns.end(), rng);
      auto new_conn = [&] {
        auto c = std::move(conns.back());
        conns.pop_back();
        return c;
      };
      struct Client {
        std::shared_ptr<Conn> conn;
        std::map<int, Op> pending;
        CephBackoffs backoffs;
        std::chrono::microseconds to_osd{0}, from_osd{0};  // when the last message arrives
        std::map<std::string, Ids> writes;
      };
      std::vector<Client> clients(3);
      for (auto& c : clients) c.conn = new_conn();
      pg.replicas = std::chrono::microseconds(seed % 4 * 40);
      pg.pipelined = seed % 8 >= 4;
      if (seed % 3) pg.disk = [&] { return std::chrono::microseconds(rng() % 4 ? 0 : rng() % 200); };
      // One message after another, each way.
      auto deliver = [&](std::chrono::microseconds& last, std::shared_ptr<Conn> conn, std::function<void()> fn) {
        last = std::max(last, pg.now) + std::chrono::microseconds(1 + rng() % 60);
        rt::spawn_fn([&pg, d = last - pg.now, conn, fn]() -> rt::Task<void> {
          co_await pg.sleep(d);
          if (!conn->closed) fn();
        });
      };
      auto send = [&](Client& c, Op& op) {
        if (c.backoffs.block(op.oid)) return;
        ++op.attempt;
        Op o = op;
        o.conn = c.conn;
        deliver(c.to_osd, c.conn, [&pg, o] { pg.dispatch(o); });
      };
      auto client_of = [&](const Conn* conn) {
        return std::find_if(clients.begin(), clients.end(), [&](auto& c) { return c.conn.get() == conn; });
      };
      pg.tight = [&] { return rng() % 3 == 0; };
      pg.tell = [&](const TestBackoffs::Backoff& b, bool block) {
        auto c = client_of(b.conn.get());
        if (c == clients.end()) return;
        told += block;
        deliver(c->from_osd, c->conn, [&, c, id = b.id, begin = b.begin, end = b.end, block] {
          if (block) {
            c->backoffs.add(id, begin, end);
            deliver(c->to_osd, c->conn, [&pg, conn = c->conn, id, &pg_tell = pg.tell] {
              if (TestBackoffs::Backoff out; pg.backoffs.ack(conn.get(), id, &out)) pg_tell(out, false);
            });
            return;
          }
          EXPECT_TRUE(c->backoffs.remove(id));
          for (auto& [i, op] : c->pending)
            if (op.oid == begin || (begin < op.oid && op.oid < end)) send(*c, op);
        });
      };
      pg.on_answer = [&](const Op& op) {
        auto c = client_of(op.conn.get());
        if (c == clients.end()) return;
        // (An answer to an attempt that is not the last is ignored, as by the Objecter.)
        deliver(c->from_osd, c->conn, [c, id = op.id, attempt = op.attempt] {
          if (auto p = c->pending.find(id); p != c->pending.end() && p->second.attempt == attempt) c->pending.erase(p);
        });
      };
      const std::vector<std::string> names{"a", "b", "c"};
      int last_id = 0;
      auto ask = [&] {
        Client& c = clients[rng() % clients.size()];
        Op op{++last_id, names[rng() % names.size()], rng() % 3 == 0};
        if (!op.read) c.writes[op.oid].push_back(op.id);
        send(c, c.pending.emplace(op.id, op).first->second);
      };
      for (int step = 0; step < 3000; ++step) {
        const auto o = names[rng() % names.size()];
        switch (rng() % 14) {
          case 0: pg.missing.insert(o); break;
          case 1: pg.missing.insert(o); pg.unfound.insert(o); break;
          case 2:
          case 3: pg.unfound.erase(o); rt::spawn(pg.recover(o)); break;
          case 4: pg.laggy = true; break;
          case 5: if (!pg.active || pg.laggy) pg.activate(); break;
          case 6: co_await pg.sleep(std::chrono::microseconds(rng() % 300)); break;
          case 7: pg.new_interval(true, rng() % 4); break;
          case 8:
            if (rng() % 10 == 0) {
              Client& c = clients[rng() % clients.size()];
              c.conn->closed = true;
              pg.client_closed(c.conn.get());
              c.conn = new_conn();
              c.backoffs = {};
              ++reconnected;
              for (auto& [i, op] : c.pending) send(c, op);
            }
            break;
          case 9: pg.release_backoffs(); break;
          case 10: if (rng() % 4 == 0) pg.hand_back_held(); break;
          default: ask();
        }
      }
      pg.unfound.clear();
      pg.activate();
      if (seed % 2)  // else only what somebody waits for, for them
        for (auto& o : names) co_await pg.recover(o);
      co_await pg.until([&] {
        pg.release_backoffs();  // (as every second)
        return std::all_of(clients.begin(), clients.end(), [](auto& c) { return c.pending.empty(); });
      });
      crowds += pg.crowds;
      joined += pg.joined;
      EXPECT_TRUE(pg.backoffs.empty());
      EXPECT_TRUE(pg.held.empty());
      for (auto& c : clients)
        for (auto& [o, ids] : c.writes) {
          Ids ran;
          for (int id : pg.ran[o])
            if (std::binary_search(ids.begin(), ids.end(), id)) ran.push_back(id);
          EXPECT_TRUE(ran == ids) << o << ": " << ran.size() << " ran of " << ids.size();
        }
    });
  }
  EXPECT_GT(told, 1000);
  EXPECT_GT(crowds, 100);
  EXPECT_GT(joined, crowds * 3);  // and for a PG that stops serving
  EXPECT_GT(reconnected, 100);
}

}  // namespace
