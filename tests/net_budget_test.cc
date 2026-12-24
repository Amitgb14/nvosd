// What the messages of clients may take (src/net/client_budget.h).
#include <gtest/gtest.h>

#include <atomic>
#include <deque>
#include <memory>
#include <random>
#include <thread>
#include <vector>

#include "net/client_budget.h"
#include "rt/task.h"

using namespace nvosd;
using namespace std::chrono_literals;
using net::ClientBudget;
using Share = ClientBudget::Share;
using Amount = ClientBudget::Amount;

namespace {
// Takes bytes, waiting if it has to, and keeps the share.
struct Taker {
  ClientBudget::Waiter w;
  Share share;
  bool done = false;
};
rt::Task<void> take(ClientBudget& b, Taker& t, uint64_t bytes, std::vector<int>* order = nullptr,
                    int id = 0) {
  t.share = b.try_take(bytes);
  if (!t.share) t.share = co_await b.wait(t.w, bytes);
  t.done = true;
  if (order) order->push_back(id);
}

class BudgetTest : public ::testing::Test {
 protected:
  template <typename F>
  void run(F f) {
    rt::spawn_fn([&]() -> rt::Task<void> {
      b.attach(0);
      co_await f();
      r.stop();
    });
    r.run();
    b.stop();
  }
  rt::Task<void> settle() { co_await r.sleep_for(5ms); }
  rt::Reactor r;
  ClientBudget b{1};
};

TEST_F(BudgetTest, NoCapsButCounted) {
  run([&]() -> rt::Task<void> {
    std::vector<Share> all;
    for (int i = 0; i < 10000; ++i) all.push_back(b.try_take(1 << 20));
    for (auto& s : all) EXPECT_TRUE(s);
    EXPECT_GE(b.used().messages, 10000);
    EXPECT_GE(b.used().bytes, int64_t(10000) << 20);
    all.clear();
    // What is left is stock: little.
    EXPECT_LE(b.used().messages, 128);
    EXPECT_LE(b.used().bytes, 8 << 20);
    EXPECT_GE(b.used().messages, 0);
    // A cap that comes now counts those already here.
    for (int i = 0; i < 10; ++i) all.push_back(b.try_take(100));
    b.set_caps(5, 0);
    EXPECT_FALSE(b.try_take(100));
    all.resize(4);
    EXPECT_TRUE(b.try_take(100));
    co_return;
  });
}

TEST_F(BudgetTest, ExactlyTheCap) {
  run([&]() -> rt::Task<void> {
    for (uint64_t cap : {1, 2, 15, 16, 17, 256}) {
      b.set_caps(cap, 0);
      std::vector<Share> all;
      for (uint64_t i = 0; i < cap; ++i) all.push_back(b.try_take(0));
      for (auto& s : all) EXPECT_TRUE(s) << cap;
      EXPECT_FALSE(b.try_take(0)) << cap;
      all.pop_back();
      EXPECT_TRUE(b.try_take(0)) << cap;
    }
    for (uint64_t cap : {uint64_t(1), uint64_t(4096), uint64_t(500) << 20}) {
      b.set_caps(0, cap);
      const uint64_t half = std::max<uint64_t>(1, cap / 2);  // (one alone counts for no more)
      auto first = cap > 1 ? b.try_take(half) : Share();
      if (auto s = b.try_take(cap > 1 ? cap - half - 1 : 0)) {
        EXPECT_TRUE(b.try_take(0));
        EXPECT_TRUE(b.try_take(1));  // (one byte, given back at once)
        if (cap > 1) { EXPECT_FALSE(b.try_take(2)); }
      } else {
        ADD_FAILURE() << cap;
      }
      auto s = b.try_take(half);
      EXPECT_TRUE(s);
      EXPECT_TRUE(b.try_take(0));
      EXPECT_FALSE(b.try_take(1));
    }
    co_return;
  });
}

// One message counts for half of the cap at most, with what is added later.
TEST_F(BudgetTest, LargerThanHalfTheCap) {
  run([&]() -> rt::Task<void> {
    b.set_caps(0, 1000);
    auto small = b.try_take(500);
    auto big = b.try_take(5000);
    EXPECT_TRUE(small);
    EXPECT_TRUE(big);
    EXPECT_EQ(big.bytes(), 500);
    big.grow(1000);
    EXPECT_EQ(big.bytes(), 500);
    EXPECT_FALSE(b.try_take(501));
    EXPECT_FALSE(b.try_take(1));
    small.reset();
    small = b.try_take(400);
    small.grow(50);
    EXPECT_EQ(small.bytes(), 450);
    small.grow(uint64_t(1) << 60);
    EXPECT_EQ(small.bytes(), 500);
    big.reset();
    EXPECT_TRUE(b.try_take(uint64_t(1) << 40));
    small.reset();
    b.set_caps(0, 1);
    big = b.try_take(5000);
    EXPECT_EQ(big.bytes(), 1);
    EXPECT_FALSE(b.try_take(1));
    big.reset();
    b.set_caps(0, 0);  // no cap: all of it counts
    big = b.try_take(5000);
    big.grow(1000);
    EXPECT_EQ(big.bytes(), 6000);
    co_return;
  });
}

// What is held for a PG that does not come back, just under half of the cap; a
// message between what is left and the cap; and one behind it.
TEST_F(BudgetTest, NoMessageWaitsForWhatIsHeldBelowHalf) {
  run([&]() -> rt::Task<void> {
    b.set_caps(0, 500);
    std::vector<Share> held;
    for (int i = 0; i < 60; ++i) held.push_back(b.try_take(4));
    Taker large, small;
    rt::spawn(take(b, large, 300));
    co_await settle();
    EXPECT_TRUE(large.done);
    large.share.reset();
    rt::spawn(take(b, small, 1));
    co_await settle();
    EXPECT_TRUE(small.done);
  });
}

// Whoever holds shares is told when somebody waits, on each core, and can let go.
TEST_F(BudgetTest, ToldWhenSomebodyWaits) {
  run([&]() -> rt::Task<void> {
    std::vector<Share> held;
    int told = 0;
    b.attach(0, [&] {
      ++told;
      EXPECT_TRUE(b.tight());
      held.clear();
    });
    b.set_caps(100, 0);
    for (int i = 0; i < 50; ++i) held.push_back(b.try_take(1));
    b.set_caps(20, 0);  // lowered below what is held: no message comes any more
    co_await settle();
    EXPECT_EQ(told, 0);
    EXPECT_TRUE(b.tight());
    Taker t;
    rt::spawn(take(b, t, 1));
    EXPECT_FALSE(t.done);
    co_await settle();
    EXPECT_TRUE(t.done);
    EXPECT_EQ(told, 1);
    EXPECT_FALSE(b.tight());
    b.attach(0);
  });
}

TEST_F(BudgetTest, FirstComeFirstServed) {
  run([&]() -> rt::Task<void> {
    b.set_caps(0, 1000);
    std::vector<int> order;
    Taker first, second, third, s1, s2;
    co_await take(b, first, 300);
    co_await take(b, second, 300);
    co_await take(b, third, 300, &order, 1);
    rt::spawn(take(b, s1, 500, &order, 2));
    rt::spawn(take(b, s2, 1, &order, 3));
    EXPECT_EQ(b.waiting(), 2u);
    third.share.reset();
    co_await settle();
    // 600 in use: 500 does not fit, and 1 would, but it came later.
    EXPECT_FALSE(s1.done);
    EXPECT_FALSE(s2.done);
    EXPECT_FALSE(b.try_take(1));
    first.share.reset();
    co_await settle();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3}));
    EXPECT_EQ(b.waiting(), 0u);
  });
}

TEST_F(BudgetTest, CancelTheOneInFront) {
  run([&]() -> rt::Task<void> {
    b.set_caps(0, 1000);
    Taker held, held2, a, c;
    co_await take(b, held, 300);
    co_await take(b, held2, 300);
    EXPECT_FALSE(a.w.cancel());  // does not wait
    rt::spawn(take(b, a, 900));
    rt::spawn(take(b, c, 300));
    co_await settle();  // (the stocks have come back: that does not serve c later)
    EXPECT_TRUE(a.w.cancel());
    EXPECT_FALSE(a.w.cancel());
    co_await settle();
    EXPECT_TRUE(a.done);
    EXPECT_FALSE(a.share);
    EXPECT_TRUE(c.done);  // it only waited for a
    EXPECT_TRUE(c.share);
    EXPECT_FALSE(a.w.cancel());  // over
    // Cancelled when it has been served, but has not run yet: it has the share.
    rt::spawn(take(b, a, 1000));
    held.share.reset();
    held2.share.reset();
    c.share.reset();
    EXPECT_FALSE(a.w.cancel());
    co_await settle();
    EXPECT_TRUE(a.share);
    a.share.reset();
    EXPECT_TRUE(b.try_take(1000));
  });
}

TEST_F(BudgetTest, CapsChangeForThoseThatWait) {
  run([&]() -> rt::Task<void> {
    b.set_caps(2, 1000);
    Taker t[5];
    for (auto& x : t) rt::spawn(take(b, x, 400));
    co_await settle();
    EXPECT_EQ(b.waiting(), 3u);
    b.set_caps(3, 1000);  // bytes do not fit
    co_await settle();
    EXPECT_EQ(b.waiting(), 3u);
    b.set_caps(3, 1200);
    co_await settle();
    EXPECT_EQ(b.waiting(), 2u);
    b.set_caps(1, 1);  // lower than the use: nobody loses what they have
    t[0].share.reset();
    t[1].share.reset();
    co_await settle();
    EXPECT_EQ(b.waiting(), 2u);
    b.set_caps(0, 0);
    co_await settle();
    EXPECT_EQ(b.waiting(), 0u);
    b.set_caps(UINT64_MAX, UINT64_MAX);  // no overflow
    EXPECT_TRUE(b.try_take(1 << 30));
  });
}

// Messages that nobody freed before the reactor stopped, freed by a thread that
// is no core; and somebody still waits.
TEST_F(BudgetTest, SharesAfterTheStop) {
  std::vector<Share> all;
  static Taker never;  // (its coroutine never ends)
  run([&]() -> rt::Task<void> {
    b.set_caps(2, 0);
    all.push_back(b.try_take(10));
    all.push_back(b.try_take(10));
    rt::spawn(take(b, never, 10));
    co_return;
  });
  std::thread([&] { all.clear(); }).join();
  EXPECT_EQ(b.used(), Amount());
  EXPECT_FALSE(never.done);
}

// A core with nothing to do has a stock, and another one needs it.
TEST(Budget, StockOfAnIdleCore) {
  ClientBudget b(2);
  b.set_caps(16, 0);
  std::atomic<rt::Reactor*> idle{nullptr};
  std::thread other([&] {
    rt::Reactor r;
    r.keep_alive(true);
    b.attach(1);
    EXPECT_TRUE(b.try_take(1));  // and back: into its stock
    idle = &r;
    r.run();
  });
  while (!idle) std::this_thread::yield();
  EXPECT_GT(b.used().messages, 0);
  rt::Reactor r;
  Taker t[16];
  rt::spawn_fn([&]() -> rt::Task<void> {
    b.attach(0);
    for (auto& x : t) rt::spawn(take(b, x, 1));
    for (int i = 0; i < 1000 && !t[15].done; ++i) co_await r.sleep_for(1ms);
    r.stop();
  });
  r.run();
  for (auto& x : t) EXPECT_TRUE(x.share);
  b.stop();
  (*idle).post([&] { (*idle).stop(); });
  other.join();
}

// Several cores: shares are taken on one and freed on another, waits are
// cancelled, and the caps change. The use, counted here, never is over the cap,
// nobody waits for ever, and nothing is lost.
TEST(Budget, ManyCores) {
  constexpr unsigned kCores = 4, kTakers = 8;
  constexpr int kEach = 3000;
  ClientBudget b(kCores);
  for (auto [cap_m, cap_b] : {std::pair<uint64_t, uint64_t>{1, 0}, {5, 0}, {40, 1000}, {0, 300}, {256, 100000}}) {
    b.set_caps(cap_m, cap_b);
    std::atomic<int64_t> messages{0}, bytes{0};
    std::atomic<int> takers{kCores * kTakers}, cancelled{0}, served{0};
    std::vector<std::unique_ptr<rt::Reactor>> r(kCores);
    std::atomic<unsigned> ready{0};
    std::atomic<bool> over{false};
    std::vector<std::thread> threads;
    auto freed = [&](int64_t n) {
      bytes -= n;
      --messages;
    };
    auto taker = [&](unsigned core, unsigned seed) -> rt::Task<void> {
      std::minstd_rand rng(seed + 1);
      for (int i = 0; i < kEach; ++i) {
        const bool big = cap_b && rng() % 50 == 0;
        const int64_t n = big ? cap_b * 3 : rng() % (cap_b ? cap_b / 4 : 1000);
        auto s = b.try_take(n);
        if (!s) {
          ClientBudget::Waiter w;
          bool stop = rng() % 8 == 0, over_now = false;
          if (stop)
            rt::spawn([](rt::Reactor& r, ClientBudget::Waiter& w, bool& over_now) -> rt::Task<void> {
              co_await r.yield();
              if (!over_now) w.cancel();
              over_now = true;
            }(*r[core], w, over_now));
          s = co_await b.wait(w, n);
          const bool ran = std::exchange(over_now, true);
          // (The canceller looks at over_now, so it must have run.)
          if (stop && !ran) co_await r[core]->sleep_for(1ms);
          if (!s) {
            ++cancelled;
            continue;
          }
        }
        ++served;
        const int64_t counts = big ? cap_b / 2 : n;
        const int64_t m = ++messages, by = bytes += counts;
        if ((cap_m && m > int64_t(cap_m)) || (cap_b && by > int64_t(cap_b))) over = true;
        if (rng() % 4 == 0) co_await r[core]->yield();
        auto held = std::make_shared<Share>(std::move(s));
        auto& to = *r[rng() % kCores];
        to.post([held = std::move(held), &freed, counts]() mutable {
          freed(counts);  // before it: the next one may be in at once
          held.reset();
        });
      }
      if (--takers == 0)
        for (auto& x : r) x->post([x = x.get()] { x->stop(); });
    };
    for (unsigned c = 0; c < kCores; ++c)
      threads.emplace_back([&, c] {
        r[c] = std::make_unique<rt::Reactor>();
        r[c]->keep_alive(true);
        b.attach(c);
        ++ready;
        while (ready < kCores) std::this_thread::yield();
        for (unsigned t = 0; t < kTakers; ++t) rt::spawn(taker(c, c * 100 + t));
        r[c]->run();
      });
    for (auto& t : threads) t.join();
    b.stop();
    r.clear();  // frees what was still posted
    EXPECT_FALSE(over) << cap_m << " " << cap_b;
    EXPECT_EQ(served + cancelled, int(kCores * kTakers) * kEach);
    EXPECT_EQ(b.waiting(), 0u);
    // Only stocks are left.
    EXPECT_GE(b.used().messages, 0);
    if (cap_m) { EXPECT_LE(b.used().messages, std::max<int64_t>(cap_m, 1)); }
    if (cap_b) { EXPECT_LE(b.used().bytes, int64_t(cap_b)); }
  }
}
}  // namespace
