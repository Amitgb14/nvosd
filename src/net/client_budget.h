// What the messages of clients may take in one OSD, all cores together: so many
// messages, and so many bytes. A connection takes a message's share before it
// reads the message into memory, and waits if there is none: then it does not
// read, its socket fills, and the client waits. The share goes back when the
// message is freed, wherever that happens. No OSD in here, so that it can be
// tested by itself.
//
// Several cores without a counter that all of them write for every message:
// each core has a stock, which only its own thread touches, and gets from the
// common count (under a lock) and returns to it a batch at a time. What is in
// stock counts as used. So when somebody has to wait, every core returns its
// stock. None keeps any while somebody waits, or while more is in use than the
// cap (an answer that was charged for, or a cap that was lowered).
//
// (With so many cores that a batch would be less than one message, 33 with the
// usual cap of 256, there are no stocks: each message takes the lock twice.)
//
// Those that wait are served in the order they came. Otherwise small messages
// would pass a large one for ever. One message counts for half of the cap at
// most, however large it is: so there is always room for it once half is free.
// And when somebody has to wait, the owner of each core is told (attach()), to
// let go of what it holds without need.
#pragma once

#include <algorithm>
#include <atomic>
#include <coroutine>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "rt/reactor.h"

namespace nvosd::net {

// For a line in the log that a client can cause again and again: one in so long, whichever cores ask.
class OnceIn {
 public:
  explicit OnceIn(rt::Clock::duration every) : every_(every.count()) {}
  // Whether it is to be said now; then not again before the time is over.
  bool due(rt::Clock::time_point now) {
    const int64_t t = now.time_since_epoch().count();
    int64_t next = next_.load(std::memory_order_relaxed);
    return t >= next && next_.compare_exchange_strong(next, t + every_, std::memory_order_relaxed);
  }

 private:
  const int64_t every_;
  std::atomic<int64_t> next_{INT64_MIN};
};

class ClientBudget {
 public:
  struct Amount {
    int64_t messages = 0, bytes = 0;
    Amount& operator+=(Amount o) { messages += o.messages; bytes += o.bytes; return *this; }
    Amount& operator-=(Amount o) { messages -= o.messages; bytes -= o.bytes; return *this; }
    friend Amount operator+(Amount a, Amount b) { return a += b; }
    friend Amount operator-(Amount a, Amount b) { return a -= b; }
    bool operator==(const Amount&) const = default;
  };

  // One message's part. Given back when it goes, on any thread. It must not
  // outlive the budget.
  class Share {
   public:
    Share() = default;
    Share(Share&& o) noexcept : b_(std::exchange(o.b_, nullptr)), n_(o.n_) {}
    Share& operator=(Share&& o) noexcept {
      if (this != &o) {
        reset();
        b_ = std::exchange(o.b_, nullptr);
        n_ = o.n_;
      }
      return *this;
    }
    ~Share() { reset(); }
    void reset() {
      if (auto* b = std::exchange(b_, nullptr)) b->give_back(n_);
    }
    // The message needs more than its own size (for the answer, say). Not
    // refused, so the use can get over the cap: then the next ones wait. (Both
    // together count for half of the cap at most.)
    void grow(uint64_t bytes) {
      if (!b_) return;
      const int64_t room = b_->most_bytes_.load(std::memory_order_relaxed) - n_.bytes;
      const Amount more{0, std::min(int64_t(std::min(bytes, kMost)), std::max<int64_t>(0, room))};
      if (!more.bytes) return;
      b_->add(more);
      n_ += more;
    }
    explicit operator bool() const { return b_ != nullptr; }
    int64_t bytes() const { return b_ ? n_.bytes : 0; }

   private:
    friend class ClientBudget;
    Share(ClientBudget* b, Amount n) : b_(b), n_(n) {}
    ClientBudget* b_ = nullptr;
    Amount n_;
  };

  explicit ClientBudget(unsigned cores) : cores_(std::max(1u, cores)), core_(cores_) {}
  ClientBudget(const ClientBudget&) = delete;
  ClientBudget& operator=(const ClientBudget&) = delete;

  // The calling thread runs core i, on its reactor. A thread that is no core
  // may give back, but not take. The reactors must be there until stop().
  // wanted: called on this thread soon after somebody has begun to wait.
  void attach(unsigned i, std::function<void()> wanted = nullptr) {
    core_[i].wanted = std::move(wanted);
    core_[i].reactor.store(&rt::Reactor::current(), std::memory_order_release);
    mine_ = {this, &core_[i]};
  }
  ~ClientBudget() {
    if (mine_.b == this) mine_ = {nullptr, nullptr};
  }
  // The reactors have stopped, and will be gone soon: whoever still waits is
  // never served. Shares may still come back, until the budget itself goes.
  void stop() {
    std::lock_guard l(lock_);
    for (Waiter* w : waiting_) w->queued_ = false;
    waiting_.clear();
  }

  // 0: no limit (what is in use is still counted). At any time, any thread.
  void set_caps(uint64_t messages, uint64_t bytes) {
    const Amount cap{int64_t(std::min(messages, kMost)), int64_t(std::min(bytes, kMost))};
    std::vector<Waiter*> go;
    bool lower;
    {
      std::lock_guard l(lock_);
      if (cap == cap_) return;
      cap_ = cap;
      most_bytes_.store(cap.bytes ? std::max<int64_t>(1, cap.bytes / 2) : int64_t(kMost), std::memory_order_relaxed);
      batch_messages_.store(part(cap.messages, kMostMessages), std::memory_order_relaxed);
      batch_bytes_.store(part(cap.bytes, kMostBytes), std::memory_order_relaxed);
      grant(go);
      lower = over(used_);
    }
    wake(go);
    if (lower) flush_all();  // stocks may be large for the new caps
  }
  Amount caps() const {
    std::lock_guard l(lock_);
    return cap_;
  }

  // The share of a message, if it is there now. Else wait().
  Share try_take(uint64_t bytes) {
    const Amount n = amount(bytes);
    Core* c = mine();
    if (c && !no_stocks_.load(std::memory_order_relaxed) && covers(c->stock, n)) {
      c->stock -= n;
      return Share(this, n);
    }
    std::lock_guard l(lock_);
    if (!waiting_.empty()) return {};
    return take_locked(c, n) ? Share(this, n) : Share();
  }

  // One that waits. cancel() ends the wait at once, without a share.
  class Waiter {
   public:
    Waiter() = default;
    Waiter(const Waiter&) = delete;
    Waiter& operator=(const Waiter&) = delete;
    bool waits() const { return b_ != nullptr; }  // on its own thread
    // On the thread that waits. True if it did wait (and is to run soon).
    bool cancel() {
      if (!b_) return false;
      {
        std::lock_guard l(b_->lock_);
        if (!queued_) return false;  // served: about to run
        b_->waiting_.erase(at_);
        queued_ = false;
      }
      r_->schedule(h_);
      std::vector<Waiter*> go;
      {
        std::lock_guard l(b_->lock_);  // it may have been the one in front
        b_->grant(go);
      }
      b_->wake(go);
      return true;
    }

   private:
    friend class ClientBudget;
    ClientBudget* b_ = nullptr;
    rt::Reactor* r_ = nullptr;
    uint64_t bytes_ = 0;
    Amount n_;  // once granted
    std::coroutine_handle<> h_;
    std::list<Waiter*>::iterator at_;
    bool queued_ = false, granted_ = false;
  };

  // co_await wait(w, bytes): the share, or none if cancelled. w lives until then.
  auto wait(Waiter& w, uint64_t bytes) {
    struct A {
      ClientBudget& b;
      Waiter& w;
      bool await_ready() const noexcept { return false; }
      bool await_suspend(std::coroutine_handle<> h) {
        w.h_ = h;
        std::vector<Waiter*> go;
        bool first;
        {
          std::lock_guard l(b.lock_);
          // (Its own stock is of no use to it, but may be to those before it.)
          if (Core* c = b.mine()) b.used_ -= std::exchange(c->stock, {});
          first = b.waiting_.empty();
          w.at_ = b.waiting_.insert(b.waiting_.end(), &w);
          w.queued_ = true;
          b.grant(go);
          first = first && !b.waiting_.empty();
        }
        const bool now = std::erase(go, &w);
        b.wake(go);
        // (If it is served from here on, that is by a post to this thread.)
        if (first) b.flush_all();
        return !now;
      }
      Share await_resume() const {
        w.b_ = nullptr;
        return w.granted_ ? Share(&b, w.n_) : Share();
      }
    };
    w.b_ = this;
    w.r_ = &rt::Reactor::current();
    w.bytes_ = bytes;
    w.granted_ = false;
    return A{*this, w};
  }

  // Taken from the common count: in use, and in stock.
  Amount used() const {
    std::lock_guard l(lock_);
    return used_;
  }
  size_t waiting() const {
    std::lock_guard l(lock_);
    return waiting_.size();
  }
  // Somebody waits, or more than half of a cap is in use: nobody should hold a
  // share for long.
  bool tight() const {
    std::lock_guard l(lock_);
    return !waiting_.empty() || (cap_.messages && used_.messages > cap_.messages / 2) ||
           (cap_.bytes && used_.bytes > cap_.bytes / 2);
  }

 private:
  static constexpr uint64_t kMost = uint64_t(1) << 48;

  // Each on a cache line of its own: its thread writes it for every message.
  struct alignas(64) Core {
    Amount stock;  // its own thread only
    std::atomic<rt::Reactor*> reactor{nullptr};
    std::atomic<bool> flushing{false};
    std::function<void()> wanted;  // its own thread only
  };
  struct Mine {
    const ClientBudget* b;
    Core* c;
  };
  static inline thread_local Mine mine_{nullptr, nullptr};
  Core* mine() const { return mine_.b == this ? mine_.c : nullptr; }

  static bool covers(Amount have, Amount n) {
    return have.messages >= n.messages && have.bytes >= n.bytes;
  }
  // Stocks (at most two batches each) hold a quarter of the cap at most.
  int64_t part(int64_t cap, int64_t most) const {
    return cap == 0 ? most : std::clamp<int64_t>(cap / (8 * int64_t(cores_)), 0, most);
  }
  // What a message counts for.
  Amount amount(uint64_t bytes) const {
    return {1, std::min(int64_t(std::min(bytes, kMost)), most_bytes_.load(std::memory_order_relaxed))};
  }
  static bool fits(int64_t used, int64_t n, int64_t cap) { return cap == 0 || used + n <= cap; }
  bool fits(Amount n) const {
    return fits(used_.messages, n.messages, cap_.messages) && fits(used_.bytes, n.bytes, cap_.bytes);
  }
  bool over(Amount n) const {
    return (cap_.messages && n.messages > cap_.messages) || (cap_.bytes && n.bytes > cap_.bytes);
  }

  // From the stock and the common count; if there is room, with a batch for the
  // next ones.
  bool take_locked(Core* c, Amount n) {
    Amount stock;
    if (c) used_ -= stock = std::exchange(c->stock, {});
    if (fits(n)) {
      used_ += n;
      if (const Amount more = batch(); c && !over(used_ + more)) {
        used_ += more;
        c->stock = more;
      }
      look();
      return true;
    }
    look();
    return false;  // (without its stock: it would only be in the way of the one that waits)
  }

  void add(Amount n) {
    Core* c = mine();
    if (c && !no_stocks_.load(std::memory_order_relaxed) && covers(c->stock, n)) {
      c->stock -= n;
      return;
    }
    std::lock_guard l(lock_);
    used_ += n;
    look();
  }

  void give_back(Amount n) {
    Core* c = mine();
    std::vector<Waiter*> go;
    if (c && !no_stocks_.load(std::memory_order_relaxed)) {
      c->stock += n;
      const Amount some = batch();
      if (covers(some + some, c->stock)) return;
      std::lock_guard l(lock_);
      const Amount keep{std::min(c->stock.messages, some.messages),
                        std::min(c->stock.bytes, some.bytes)};
      used_ -= c->stock - keep;
      c->stock = keep;
      if (over(used_)) used_ -= std::exchange(c->stock, {});
      grant(go);
    } else {
      std::lock_guard l(lock_);
      used_ -= n;
      if (c) used_ -= std::exchange(c->stock, {});
      grant(go);
    }
    wake(go);
  }

  // Serve those in front that fit now. With the lock; wake() them without it.
  void grant(std::vector<Waiter*>& go) {
    while (!waiting_.empty()) {
      Waiter* w = waiting_.front();
      const Amount n = amount(w->bytes_);  // (by the cap as it is now)
      if (!fits(n)) break;
      waiting_.pop_front();
      used_ += w->n_ = n;
      w->queued_ = false;
      w->granted_ = true;
      go.push_back(w);
    }
    look();
  }
  // After every change of used_, waiting_ or the caps.
  void look() {
    const bool no = !waiting_.empty() || over(used_);
    if (no != no_stocks_.load(std::memory_order_relaxed)) no_stocks_.store(no, std::memory_order_relaxed);
  }
  // (w may be gone as soon as its thread runs it: only the copies are used.)
  static void wake(const std::vector<Waiter*>& go) {
    for (Waiter* w : go) w->r_->post([h = w->h_] { h.resume(); });
  }

  // Every core returns its stock, on its own thread. What it gets back after
  // that goes to the common count, as it sees no_stocks_ then.
  void flush_all() {
    for (auto& c : core_) {
      auto* r = c.reactor.load(std::memory_order_acquire);
      if (!r || c.flushing.exchange(true, std::memory_order_acq_rel)) continue;
      r->post([this, &c] {
        c.flushing.exchange(false, std::memory_order_acq_rel);
        std::vector<Waiter*> go;
        bool wait;
        {
          std::lock_guard l(lock_);
          if (mine() == &c) used_ -= std::exchange(c.stock, {});
          grant(go);
          wait = !waiting_.empty();
        }
        wake(go);
        if (wait && mine() == &c && c.wanted) c.wanted();
      });
    }
  }

  Amount batch() const {
    return {batch_messages_.load(std::memory_order_relaxed), batch_bytes_.load(std::memory_order_relaxed)};
  }

  const unsigned cores_;
  std::vector<Core> core_;
  std::atomic<bool> no_stocks_{false};  // somebody waits, or the use is over a cap
  static constexpr int64_t kMostMessages = 64, kMostBytes = 4 << 20;
  std::atomic<int64_t> batch_messages_{kMostMessages}, batch_bytes_{kMostBytes};
  std::atomic<int64_t> most_bytes_{int64_t(kMost)};  // for one message

  mutable std::mutex lock_;
  Amount cap_;
  Amount used_;
  std::list<Waiter*> waiting_;
};

}  // namespace nvosd::net
