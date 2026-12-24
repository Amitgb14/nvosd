// The order of a PG's transactions, when one of them takes several records of
// the store's log (store/staged.h).
#pragma once

#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <utility>

#include "osd/osd_types.h"
#include "rt/task.h"
#include "store/staged.h"

namespace nvosd::osd {

// The most objects that one transaction removes, whatever
// osd_target_transaction_size says: with the longest names some 4 MiB of log.
inline constexpr uint32_t kMaxRemovals = 1000;
// How many of `most` to remove at once. Each takes some room in the store's index
// before it frees any: a full store may take only a few, and an OSD whose commit
// finds no room stops.
template <typename Store>
uint32_t removals_at_once(const Store& s, uint32_t most) {
  for (; most > 1; most /= 2) {
    store::Need n;
    n.removes = n.drops = true;
    n.keys = most;
    n.set_log(0);  // the PG's info can go with it
    if (s.has_room(n)) break;
  }
  return most;
}

// The store commits in the order it is called, so usually a transaction just
// starts. While a large one of the PG runs, those after it wait, or they would
// be in the store before it. Other PGs do not wait.
class PgCommits {
 public:
  // commit: a coroutine function. A large one must call commit_large(), or large_done().
  // expected: Store::announce() of it, if waits(pg). It is let go right before the commit.
  template <typename F>
  void start(const spg_t& pg, bool large, F commit, std::shared_ptr<void> expected = nullptr) {
    auto it = running_.find(pg);
    if (it == running_.end()) {
      if (large) running_[pg];
      rt::spawn_fn(std::move(commit));
      return;
    }
    auto f = std::make_shared<F>(std::move(commit));
    it->second.push_back({large, [f, e = std::move(expected)]() mutable {
      e.reset();
      rt::spawn_fn(std::move(*f));
    }});
  }
  void large_done(const spg_t& pg) {
    auto it = running_.find(pg);
    while (!it->second.empty()) {
      auto next = std::move(it->second.front());
      it->second.pop_front();
      if (next.large) {  // the rest wait for this one
        next.go();
        return;
      }
      next.go();
    }
    running_.erase(it);
  }
  // What a large one does. Its hold ends once the change is in the store's index:
  // the PG's next ones come after it from then on, and need not wait for the disk.
  rt::Task<int> commit_large(store::Store& s, spg_t pg, store::Txn txn, store::Staged how) {
    bool done = false;
    txn.on_applied = [&, then = std::move(txn.on_applied)] {
      if (then) then();
      done = true;
      large_done(pg);
    };
    const int r = co_await store::commit_staged(s, std::move(txn), std::move(how));
    if (!done) large_done(pg);  // refused
    co_return r;
  }
  bool waits(const spg_t& pg) const { return running_.count(pg) > 0; }

 private:
  struct Waiting {
    bool large;
    std::function<void()> go;
  };
  std::map<spg_t, std::deque<Waiting>> running_;  // PGs with a large one running: those after it
};

}  // namespace nvosd::osd
