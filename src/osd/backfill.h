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

// Where to list on after `done`, a head: the next object from here on. Not at the
// first one of the last listing's rest: a client can make one before that
// meanwhile, and the target got a log entry only.
inline hobject_t list_after(const hobject_t& done) {
  hobject_t next = done;
  if (next.is_head()) next.snap = CEPH_SNAPDIR;  // (sorts next to it; no object of ours has it)
  return next;
}

// How far the backfill of one target is: which objects it gets writes for.
class BackfillReach {
 public:
  // We listed `raw`, our objects after `done` (a head) in order, clones before
  // their head; last: there are no more. The heads to push, each with all its
  // clones. Not `done` again, when the last listing stopped among its clones:
  // it went with that one, and the target may count it as there already.
  // Call it with no wait after the listing: from here on, an object made in
  // this range is sent to the target by its writes. writing: the heads of the
  // writes under way. Such an object may not be in the listing yet, and the
  // target got a log entry only: it is pushed, too.
  std::vector<hobject_t> listed(const std::vector<hobject_t>& raw, const hobject_t& done,
                                bool last, const std::vector<hobject_t>& writing = {}) {
    std::vector<hobject_t> heads;
    for (auto& o : raw) {
      if (o.oid.name.empty()) continue;  // the PG's own
      const hobject_t h = head_of(o);
      if (h != done && (heads.empty() || heads.back() != h)) heads.push_back(h);
    }
    // (Through the last one's head, which is pushed with it.)
    const hobject_t before = started_;
    started_ = last || raw.empty() ? hobject_t::get_max() : head_of(raw.back());
    const std::set<hobject_t> in_list(heads.begin(), heads.end());
    for (auto& h : std::set<hobject_t>(writing.begin(), writing.end()))
      if (h > done && h > before && h <= started_ && !in_list.count(h)) heads.push_back(h);
    pending_.insert(heads.begin(), heads.end());
    return heads;
  }
  // The head is sent now (or its removal): the next write follows it. False: the target
  // has it, by the writes that made it after the listing.
  bool sent(const hobject_t& head) { return pending_.erase(head) > 0; }
  // The target could not store it.
  void refused(const hobject_t& head) { pending_.insert(head); }

  // Whether the target gets a write to head o, else only its log entry (a clone
  // of an object that is not there would stop it). last_backfill: what it was
  // told that it has. It must get all writes to that.
  bool gets_writes(const hobject_t& o, const hobject_t& last_backfill) const {
    return o <= last_backfill || (o <= started_ && !pending_.count(head_of(o)));
  }

  // Of what the target's statistics count, the objects after last_backfill: they are there,
  // but it begins again before them if it is stopped.
  object_stat_sum_t ahead;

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

  void refused(const hobject_t& o, int osd, Clock::time_point now, bool for_now, bool no_room = false) {
    auto [it, first] = waits_.try_emplace({o, osd});
    Wait& w = it->second;
    w.no_room = no_room;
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
  void stored(const hobject_t& o, int osd) { waits_.erase({o, osd}); }
  void clear() { waits_.clear(); }
  // Whether an object is not where it should be for want of room.
  bool no_room() const {
    return std::any_of(waits_.begin(), waits_.end(), [](auto& w) { return w.second.no_room; });
  }

 private:
  struct Wait {
    std::chrono::seconds length{};
    Clock::time_point until;
    bool no_room = false;
  };
  std::map<std::pair<hobject_t, int>, Wait> waits_;
};

// An object of ours (by its head: its clones go with it), and what the target
// had of it when we listed its objects.
struct BackfillItem {
  hobject_t head;
  std::vector<std::pair<hobject_t, eversion_t>> theirs;
};

// Which of `theirs` are not among the objects pushed: clones that we do not have
// (any more). The target's own SnapSet may not list them, if a client's write has
// replaced it: they are removed before the push.
inline std::vector<std::pair<hobject_t, eversion_t>> only_theirs(
    const std::vector<std::pair<hobject_t, eversion_t>>& theirs,
    const std::vector<hobject_t>& pushed) {
  std::vector<std::pair<hobject_t, eversion_t>> gone;
  for (auto& x : theirs)
    if (std::find(pushed.begin(), pushed.end(), x.first) == pushed.end()) gone.push_back(x);
  return gone;
}

// What the target has of objects that are not in our listing: remove there what
// we do not have. A client can make such an object again at any time, and its
// writes go to the target: so we look with the object's lock held, when all
// writes sent before can be seen, and send the removal with no wait after it.
// The objects that are there by then are returned, to be pushed: their writes
// went to what the target had of the old ones.
//   lock(h)    Task<void>: the object's lock, once no write to it is under way
//   unlock(h)
//   look(v)    Task<vector<bool>>: which of these objects we have
//   remove(v)  sends the removal of these, by one message; does not wait
//   live()     false: the PG changed, stop and touch nothing
// at_once: as many are locked together, for one message. (Nobody else holds one
// of these locks while waiting for another. Nor through a scrub: it waits for
// writes that have begun, which can wait for a lock here, and a read that repairs
// its copy waits for the scrub with its object's lock. But a scrub starts on a
// clean PG only, and that has no backfill before the next interval, which ends
// the scrub.)
template <typename Lock, typename Unlock, typename Look, typename Remove, typename Live>
rt::Task<std::vector<BackfillItem>> remove_unlisted(std::vector<BackfillItem> items,
                                                    Lock lock, Unlock unlock, Look look,
                                                    Remove remove, Live live,
                                                    size_t at_once = 64) {
  std::vector<BackfillItem> there;
  for (size_t begin = 0; begin < items.size() && live(); begin += at_once) {
    const size_t end = std::min(items.size(), begin + at_once);
    size_t locked = begin;
    while (locked < end && live()) co_await lock(items[locked++].head);
    if (live()) {
      std::vector<hobject_t> asked;
      for (size_t i = begin; i < end; ++i) {
        asked.push_back(items[i].head);
        for (auto& [o, v] : items[i].theirs) asked.push_back(o);
      }
      const std::vector<bool> have = co_await look(asked);
      if (live()) {
        std::vector<std::pair<hobject_t, eversion_t>> gone;
        size_t at = 0;
        for (size_t i = begin; i < end; ++i) {
          const bool head = have[at++];
          for (auto& t : items[i].theirs)
            if (!have[at++]) gone.push_back(t);
          if (head) there.push_back(items[i]);
        }
        if (!gone.empty()) remove(std::move(gone));
      }
    }
    for (size_t i = begin; i < locked; ++i) unlock(items[i].head);
  }
  co_return there;
}

// The bytes a backfill target has, in its own stats (num_bytes): until it has
// everything, the primary's are not true for it. `mine` becomes `theirs`, which
// came with a write.
inline void take_stats(pg_stat_t* mine, const pg_stat_t& theirs, bool backfilling) {
  const int64_t bytes = mine->stats.sum.num_bytes;
  *mine = theirs;
  if (backfilling) mine->stats.sum.num_bytes = bytes;
}
// What the writes that came with the primary's stats changed in our bytes. (The
// primary's own number goes by every write, also of objects that a backfill has not
// brought yet.)
class WrittenBytes {
 public:
  // here: the object is one that we have, so the write was done here.
  int64_t next(const pg_stat_t& theirs, bool here) {
    const int64_t now = theirs.stats.sum.num_bytes, was = std::exchange(last_, now).value_or(now);
    return here ? now - was : 0;
  }
  void clear() { last_.reset(); }

 private:
  std::optional<int64_t> last_;  // in this interval
};
// Objects came (or went, less than 0).
inline void add_bytes(pg_stat_t* mine, int64_t bytes) {
  int64_t& n = mine->stats.sum.num_bytes;
  n = std::max<int64_t>(0, n + bytes);
}
// What is still to come of the `reserved` bytes that the primary has.
inline uint64_t bytes_to_come(uint64_t reserved, const pg_stat_t& mine) {
  return reserved - std::min<uint64_t>(reserved, std::max<int64_t>(0, mine.stats.sum.num_bytes));
}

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
