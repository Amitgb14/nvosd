// A thread for work that would stall a core's reactor: one job after the other.
#pragma once

#include <pthread.h>
#include <sched.h>

#include <condition_variable>
#include <coroutine>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

#include "rt/reactor.h"

namespace nvosd::osd {

class Helper {
 public:
  // Not on the CPUs of the reactors, if there are others.
  explicit Helper(const std::vector<int>& cores_cpus = {}) {
    cpu_set_t all, set;
    const bool known = sched_getaffinity(0, sizeof all, &all) == 0;
    set = all;
    for (int c : cores_cpus)
      if (known && c >= 0 && c < CPU_SETSIZE) CPU_CLR(c, &set);
    thread_ = std::thread([this, known, set] {
      pthread_setname_np(pthread_self(), "nvosd-maps");
      if (known && CPU_COUNT(&set)) sched_setaffinity(0, sizeof set, &set);
      loop();
    });
  }
  // Runs what is queued first. No reactor that waits for a job may be gone.
  ~Helper() {
    {
      std::lock_guard l(m_);
      end_ = true;
    }
    cv_.notify_one();
    thread_.join();
  }
  Helper(const Helper&) = delete;

  void post(std::function<void()> fn) {
    {
      std::lock_guard l(m_);
      jobs_.push_back(std::move(fn));
    }
    cv_.notify_one();
  }
  // co_await run(fn), on a reactor: resumes there when fn has run here. fn must
  // not throw.
  auto run(std::function<void()> fn) {
    struct A {
      Helper& h;
      std::function<void()> fn;
      bool await_ready() const noexcept { return false; }
      void await_suspend(std::coroutine_handle<> c) {
        // (this may be gone as soon as the job has posted.)
        h.post([f = std::move(fn), c, r = &rt::Reactor::current()]() mutable {
          f();
          f = {};
          r->post([c] { c.resume(); });
        });
      }
      void await_resume() const noexcept {}
    };
    return A{*this, std::move(fn)};
  }

 private:
  void loop() {
    std::unique_lock l(m_);
    for (;;) {
      cv_.wait(l, [&] { return end_ || !jobs_.empty(); });
      if (jobs_.empty()) return;
      auto fn = std::move(jobs_.front());
      jobs_.pop_front();
      l.unlock();
      fn();
      fn = {};
      l.lock();
    }
  }
  std::mutex m_;
  std::condition_variable cv_;
  std::deque<std::function<void()>> jobs_;
  bool end_ = false;
  std::thread thread_;
};

}  // namespace nvosd::osd
