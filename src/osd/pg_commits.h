// The order of a PG's transactions, when one of them takes several records of
// the store's log (store/staged.h).
#pragma once

#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <utility>

#include "osd/PGLog.h"
#include "osd/osd_types.h"
#include "rt/task.h"
#include "store/staged.h"

namespace nvosd::osd {

// The most objects that one transaction removes, whatever
// osd_target_transaction_size says: with the longest names some 4 MiB of log.
inline constexpr uint32_t kMaxRemovals = 1000;

// The room for a second copy of a PG's log, if that does not fit in one record of
// `max_record` bytes: commit_staged() then writes it beside the old one. 0 if it
// fits, and that is written as any other. The pages of a new omap are half full in
// the worst case, and the next checkpoint wants as much again as it writes.
inline uint64_t room_for_log(const PGLog& pglog, uint64_t max_record) {
  constexpr uint64_t kEntry = 420, kDup = 250;  // without the name
  const auto& log = pglog.get_log();
  const auto& missing = pglog.get_missing().get_items();
  uint64_t bytes = (log.log.size() + missing.size()) * kEntry + log.dups.size() * kDup;
  // (Nearly always: too short, whatever the names.)
  if (bytes + (log.log.size() + missing.size()) * 2 * 2048 <= max_record) return 0;
  for (auto& e : log.log) bytes += e.soid.oid.name.size() + e.soid.get_key().size();
  for (auto& [o, item] : missing) bytes += 2 * o.oid.name.size() + o.get_key().size();
  return bytes <= max_record ? 0 : 3 * bytes;
}

// What to keep free of a store of `size` bytes, for the largest of these (one is
// written at a time): at most half of it.
inline uint64_t kept_for_logs(const std::map<spg_t, uint64_t>& rooms, uint64_t size) {
  uint64_t most = 0;
  for (auto& [pg, room] : rooms) most = std::max(most, room);
  return std::min(most, size / 2);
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
