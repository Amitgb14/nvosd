// The order of a backfill: batch after batch, and again what the target could
// not take; which writes the target gets meanwhile; and when to push again what
// an OSD refused (recovery.cc). Apart from the PG so that it can be tested by
// itself.
#pragma once

#include <algorithm>
#include <chrono>
#include <climits>
#include <cstddef>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <utility>
#include <vector>

#include "common/hobject.h"
#include "osd/osd_types.h"
#include "rt/task.h"

namespace nvosd::osd {

inline hobject_t head_of(const hobject_t& o) {
  hobject_t h = o;
  h.snap = CEPH_NOSNAP;
  return h;
}

// How far the backfill of one target is: which objects it gets writes for.
class BackfillReach {
 public:
  // We listed `raw`, our objects after `done` (a head) in order, clones before
  // their head; last: there are no more. The heads to push, each with all its
  // clones. Not `done` again, when the last listing stopped among its clones:
  // it went with that one, and the target may count it as there already.
  // Call it with no wait after the listing: from here on, an object made in
  // this range is sent to the target by its writes.
  std::vector<hobject_t> listed(const std::vector<hobject_t>& raw, const hobject_t& done,
                                bool last) {
    std::vector<hobject_t> heads;
    for (auto& o : raw) {
      if (o.oid.name.empty()) continue;  // the PG's own
      const hobject_t h = head_of(o);
      if (h != done && (heads.empty() || heads.back() != h)) heads.push_back(h);
    }
    pending_.insert(heads.begin(), heads.end());
    // (Through the last one's head, which is pushed with it.)
    started_ = last || raw.empty() ? hobject_t::get_max() : head_of(raw.back());
    return heads;
  }
  // The head is sent now (or its removal): the next write follows it.
  void sent(const hobject_t& head) { pending_.erase(head); }
  // The target could not store it.
  void refused(const hobject_t& head) { pending_.insert(head); }

  // Whether the target gets a write to head o, else only its log entry (a clone
  // of an object that is not there would stop it). last_backfill: what it was
  // told that it has. It must get all writes to that.
  bool gets_writes(const hobject_t& o, const hobject_t& last_backfill) const {
    return o <= last_backfill || (o <= started_ && !pending_.count(head_of(o)));
  }

 private:
  hobject_t started_;            // listed up to here
  std::set<hobject_t> pending_;  // heads up to there that the target does not have
};

// Objects that an OSD refused. A refusal for now (it has no room) may pass at any
// time. That a value is too large for its log does not pass by itself, and each
// try sends the object again: wait longer after each.
class Refusals {
 public:
  using Clock = ceph::mono_clock;
  static constexpr auto kFirst = std::chrono::seconds(30), kMost = std::chrono::seconds(480);

  void refused(const hobject_t& o, int osd, Clock::time_point now, bool for_now) {
    auto [it, first] = waits_.try_emplace({o, osd});
    Wait& w = it->second;
    w.length = first || for_now ? kFirst : std::min(2 * w.length, kMost);
    w.until = now + w.length;
  }
  bool wait(const hobject_t& o, int osd, Clock::time_point now) const {
    auto it = waits_.find({o, osd});
    return it != waits_.end() && now < it->second.until;
  }
  // It changed: it may fit now.
  void changed(const hobject_t& o) {
    if (waits_.empty()) return;
    auto it = waits_.lower_bound({o, INT_MIN});
    while (it != waits_.end() && it->first.first == o) it = waits_.erase(it);
  }
  void clear() { waits_.clear(); }

 private:
  struct Wait {
    std::chrono::seconds length{};
    Clock::time_point until;
  };
  std::map<std::pair<hobject_t, int>, Wait> waits_;
};

template <typename Item>
struct BackfillBatch {
  std::vector<Item> items;
  bool last = false;
};

// With so many objects left behind, no more batches: they are in memory.
inline constexpr size_t kMaxBehind = 1024;

// An object that cannot be read here, or stored there, does not hold up the
// others: it is left behind, and tried again now and then. Until none is, the
// target must not be taken for complete, not even up to the last batch.
//   next()      Task<optional<BackfillBatch<Item>>>: the next batch; none: stop
//   push(v)     Task<vector<Item>>: put them on the target; those that failed
//   progress()  the target has everything through the last batch
//   due()       between two batches: whether to try those left behind now
//   pause(n)    Task<void>: before these n are tried when nothing else is to do
//   live()      false: the PG changed, stop and touch nothing
// True when the target has everything, false if stopped.
template <typename Item, typename Next, typename Push, typename Progress, typename Due,
          typename Pause, typename Live>
rt::Task<bool> backfill_in_batches(Next next, Push push, Progress progress, Due due, Pause pause,
                                   Live live, size_t max_behind = kMaxBehind) {
  std::vector<Item> behind;
  for (bool last = false; !last;) {
    std::optional<BackfillBatch<Item>> batch = co_await next();
    if (!batch || !live()) co_return false;
    last = batch->last;
    std::vector<Item> failed = co_await push(std::move(batch->items));
    if (!live()) co_return false;
    if (!behind.empty() && due()) {
      behind = co_await push(std::exchange(behind, {}));
      if (!live()) co_return false;
    }
    behind.insert(behind.end(), std::make_move_iterator(failed.begin()),
                  std::make_move_iterator(failed.end()));
    while (!behind.empty() && (last || behind.size() >= max_behind)) {
      co_await pause(behind.size());
      if (!live()) co_return false;
      behind = co_await push(std::exchange(behind, {}));
      if (!live()) co_return false;
    }
    if (behind.empty() && !last) progress();
  }
  co_return true;
}

}  // namespace nvosd::osd
