// Coroutine synchronisation on one reactor (single-threaded, no atomics).
#pragma once

#include <coroutine>
#include <cstdint>
#include <deque>
#include <map>
#include <vector>

#include "rt/reactor.h"

namespace nvosd::rt {

// Wait until a counter drops to zero (fan-out, then join).
class WaitGroup {
 public:
  void add(int n = 1) { count_ += n; }
  void done() {
    if (--count_ == 0 && waiter_) Reactor::current().schedule(std::exchange(waiter_, {}));
  }
  auto wait() {
    struct A {
      WaitGroup& g;
      bool await_ready() const noexcept { return g.count_ == 0; }
      void await_suspend(std::coroutine_handle<> h) noexcept { g.waiter_ = h; }
      void await_resume() const noexcept {}
    };
    return A{*this};
  }

 private:
  int count_ = 0;
  std::coroutine_handle<> waiter_;
};

// A one-shot event: wait() resumes when set() has been called (any number
// of waiters).
class Event {
 public:
  void set() {
    set_ = true;
    for (auto h : waiters_) Reactor::current().schedule(h);
    waiters_.clear();
  }
  // The same in a destructor that can also run once the reactors have stopped,
  // on another thread: nothing runs any more then, and nobody is woken.
  void set_if_on_reactor() {
    if (Reactor::current_or_null()) set();
  }
  bool is_set() const { return set_; }
  auto wait() {
    struct A {
      Event& e;
      bool await_ready() const noexcept { return e.set_; }
      void await_suspend(std::coroutine_handle<> h) { e.waiters_.push_back(h); }
      void await_resume() const noexcept {}
    };
    return A{*this};
  }

 private:
  bool set_ = false;
  std::vector<std::coroutine_handle<>> waiters_;
};

// FIFO mutex. lock() is awaitable; unlock() hands over to the next waiter.
class Mutex {
 public:
  auto lock() {
    struct A {
      Mutex& m;
      bool await_ready() noexcept {
        if (!m.locked_) { m.locked_ = true; return true; }
        return false;
      }
      void await_suspend(std::coroutine_handle<> h) { m.waiters_.push_back(h); }
      void await_resume() noexcept {}
    };
    return A{*this};
  }
  void unlock() {
    if (waiters_.empty()) {
      locked_ = false;
    } else {
      auto h = waiters_.front();
      waiters_.pop_front();
      Reactor::current().schedule(h);  // stays locked, ownership passes
    }
  }
  bool locked() const { return locked_; }
  bool idle() const { return !locked_ && waiters_.empty(); }

 private:
  bool locked_ = false;
  std::deque<std::coroutine_handle<>> waiters_;
};

// Wait until a monotonically increasing value reaches a target.
class Watermark {
 public:
  uint64_t value() const { return value_; }
  void advance(uint64_t v) {
    if (v <= value_) return;
    value_ = v;
    while (!waiters_.empty() && waiters_.begin()->first <= value_) {
      for (auto h : waiters_.begin()->second) Reactor::current().schedule(h);
      waiters_.erase(waiters_.begin());
    }
  }
  auto wait_for(uint64_t target) {
    struct A {
      Watermark& w;
      uint64_t t;
      bool await_ready() const noexcept { return w.value_ >= t; }
      void await_suspend(std::coroutine_handle<> h) { w.waiters_[t].push_back(h); }
      void await_resume() const noexcept {}
    };
    return A{*this, target};
  }

 private:
  uint64_t value_ = 0;
  std::map<uint64_t, std::vector<std::coroutine_handle<>>> waiters_;
};

}  // namespace nvosd::rt
