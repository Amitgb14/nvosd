// The order of a PG's transactions, when one of them takes several records of
// the store's log (store/staged.h); and what becomes of a PG log that a full
// store has no room for.
#pragma once

#include <algorithm>
#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "osd/osd_types.h"
#include "osd/PGLog.h"
#include "rt/reactor.h"
#include "rt/task.h"
#include "store/staged.h"

namespace nvosd::osd {

// The most objects that one transaction removes, whatever
// osd_target_transaction_size says: with the longest names some 4 MiB of log.
inline constexpr uint32_t kMaxRemovals = 1000;
// A PG log from here on may find no room where the PG's next transaction does, also
// if one record takes it: the next ones wait for it.
inline constexpr uint64_t kLargeLog = 1 << 20;
// A smaller one waits, too: many PGs write theirs at once when an OSD comes back. But it may
// take half of the store's slack first, and all of it with its last try: the other half is for
// what others have logged. What is below this is no log, or one of a few entries: a hundred of
// these take some 2 MiB. (A bound is never less than kRecordBase.)
inline constexpr uint64_t kSmallLog = store::Txn::kRecordBase + (16 << 10);
// bound: Txn::record_bound(). peering: it is from there, not a write or a push.
inline bool is_log(uint64_t bound, bool peering) { return peering && bound >= kSmallLog; }

// What a PG log takes that goes in several transactions (commit_staged()), in bytes: what it adds in
// the end, and so much more until it is in. Of many that is needed once, as they take turns.
struct LogTakes {
  uint64_t adds = 0, peak = 0;
  LogTakes() = default;
  // bytes: Txn::record_bound() of the log. What is there and stays is written again.
  LogTakes(uint64_t bytes, const store::OldKeys& old) {
    const uint64_t all = bytes + old.stay;
    adds = store::kOmapKeeps * (all - std::min(all, old.all));
    peak = store::kOmapTakes * all - adds;
  }
};

// What a PG log needs that found no room: in one transaction, and in several.
struct LogNeed : store::Need {
  uint64_t bytes_in_several = 0;  // its Txn::record_bound(). 0: it goes in one, or not at all
  store::OldKeys old;
  // It was refused with a good part of it (Try::more) less than so many bytes free. So with less it
  // is refused again, whatever the reckoning says.
  uint64_t retry_from = 0;
  LogNeed(store::Need whole = {}, uint64_t several = 0, store::OldKeys o = {}, uint64_t retry = 0)
      : store::Need(whole), bytes_in_several(several), old(o), retry_from(retry) {}
};

// What is free in a store, about: also what it keeps back.
inline uint64_t free_room(const store::Store& s) {
  const store::StoreStats st = s.stats();
  return st.data_bytes_total - std::min(st.data_bytes_total, st.data_bytes_used + st.index_bytes);
}

// How long a PG log waits for room. Its PG serves nobody meanwhile, on no OSD: a
// PG is active once all its OSDs have the log. So the wait has an end, and then
// the OSD stops: the others go on without it.
struct LogWait {
  rt::Clock::duration limit = std::chrono::minutes(2);  // from the PG's first refusal
  // Tried again when there is more room, or that long after the last time. Each
  // try can write as much as the log has.
  rt::Clock::duration every = std::chrono::minutes(1), pause = std::chrono::seconds(5);
  rt::Clock::duration poll = std::chrono::milliseconds(100);
  std::function<bool()> stopping = {};  // the OSD
  std::function<bool()> removing = {};  // the PG: it needs its log no more
  // Its log on the disk went (the one in memory did not).
  std::function<void()> dropped = {};
  std::function<void(const std::string&)> say = {};
  // Bytes that it leaves free besides the store's slack: for writes of other PGs that their
  // primaries may have logged by now. It is tried again once that is less.
  std::function<uint64_t()> leave = {};
  // The first of the store's PG logs that has to wait: nobody else may count on room now.
  std::function<void()> first = {};
  // Set when it gives up: what the log takes. Not if that is in, and only removals
  // that belong to it found no space.
  std::optional<LogNeed>* need = nullptr;
};

// The PG's info, once the disk has nothing of its log: as if all were trimmed.
inline void info_without_log(const std::string& key, ceph::bufferlist& v) {
  if (key != info_key) return;
  pg_info_t info;
  auto p = v.cbegin();
  decode(info, p);
  info.log_tail = info.last_update;
  v.clear();
  encode(info, v);
}
// The keys of the log, its dups and the missing set (PGLog).
inline const std::vector<std::pair<std::string, std::string>> kLogKeys = {
    {"0", ":"}, {"dup_", "dup`"}, {"missing/", "missing0"}};

// The store commits in the order it is called, so usually a transaction just
// starts. While a large one of the PG runs, those after it wait, or they would
// be in the store before it. Other PGs do not wait.
class PgCommits {
 public:
  // A transaction that waits here, given to the one it waits for: done(r) once
  // that is committed, or not.
  struct Taken {
    store::Txn txn;
    std::function<void(int)> done;
  };
  // commit: a coroutine function. A large one must call commit_large(), commit_log() or large_done().
  // expected: Store::announce() of it, if waits(pg). It is let go right before the commit; at
  // once behind a PG log that may wait (log_runs()).
  // take: called instead of commit, see Taken.
  template <typename F>
  void start(const spg_t& pg, bool large, F commit, std::shared_ptr<void> expected = nullptr,
             std::function<Taken()> take = {}) {
    auto it = running_.find(pg);
    if (it == running_.end()) {
      if (large) running_[pg];
      rt::spawn_fn(std::move(commit));
      return;
    }
    if (log_runs(pg)) expected.reset();
    auto f = std::make_shared<F>(std::move(commit));
    it->second.push_back({large, [f] { rt::spawn_fn(std::move(*f)); }, std::move(take), std::move(expected)});
  }
  void large_done(const spg_t& pg) {
    auto it = running_.find(pg);
    while (!it->second.empty()) {
      auto next = std::move(it->second.front());
      it->second.pop_front();
      next.expected.reset();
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
    const int r = co_await commit_once(s, pg, std::move(txn), std::move(how), &done);
    if (!done) large_done(pg);  // refused
    co_return r;
  }

  // The same for a PG log, which waits for room as LogWait says. Nothing in memory has
  // to go back for that: to all others it is a commit that takes long.
  // - It is in: 0.
  // - No room by the limit: -ENOSPC. The PG's next ones stay where they are: they must
  //   not be on the disk without this one. The OSD has to stop.
  // - The OSD stops meanwhile: -ESHUTDOWN, for the next ones too.
  // - The PG is to be removed: that makes the room. So all of its transactions go in at
  //   once, without the log.
  rt::Task<int> commit_log(store::Store& s, spg_t pg, store::Txn txn, store::Staged how, LogWait w) {
    std::vector<std::function<void(int)>> others;
    const ghobject_t meta = how.meta;
    const uint64_t bytes = txn.record_bound();
    how.small = bytes < kLargeLog;
    how.counts = [this, pg] { wants_.erase(pg); };  // (from there on in Store::staged_left())
    logs_.insert(pg);
    for (auto& n : running_.at(pg)) n.expected.reset();
    bool switched = false, dropped = false;
    std::optional<store::OldKeys> old_keys;  // once a try has read them
    how.old_keys = &old_keys;
    std::optional<rt::Clock::time_point> since;  // it waits
    // The most that was free at a try: at the next one, what this one has written can still be there.
    // Less what it left free for others, as that is over by the next start.
    uint64_t refused_with = 0;
    int r;
    for (;;) {
      // Before the try: what a half made log gives back is no new room.
      Try t{rt::Clock::now(), room(s), std::max(std::min<uint64_t>(1 << 20, bytes), bytes / 8)};
      // (What it gave last is what refused the log: a share can be told during the try.)
      if (!dropped) how.leave = [&] { return t.left = w.leave ? w.leave() : 0; };
      if (how.small) how.into_slack = [&] { return t.last ? s.slack() : s.slack() / 2; };
      t.last = refused_.count(pg) && t.at >= refused_[pg] + w.limit;
      how.again = [&]() -> rt::Task<bool> {  // (removals after the switch: the log is in)
        switched = true;
        first_refusal(pg, bytes, s, w, &since);
        const Then then = co_await wait(s, pg, w, t, false);
        t = {rt::Clock::now(), room(s), 1, 0, rt::Clock::now() >= refused_[pg] + w.limit};
        co_return then == Then::kAgain;
      };
      bool done = false;
      r = co_await commit_once(s, pg, txn, how, &done, true);
      if (r == 0) {
        if (since && w.say) w.say("the PG log found its room after " + seconds(rt::Clock::now() - *since));
        break;
      }
      if (r != -ENOSPC || done) {
        if (!done) logs_.erase(pg), wants_.erase(pg);
        if (r == -ESHUTDOWN) stop(pg);
        else if (!done) large_done(pg);
        break;
      }
      first_refusal(pg, bytes, s, w, &since);
      refused_with = std::max(refused_with, t.room - std::min(t.room, t.left));
      if (!switched && !dropped) wants_[pg] = Wants(bytes, old_keys.value_or(store::OldKeys()), how.small);
      const Then then = co_await wait(s, pg, w, t, !switched);
      if (then == Then::kStop) {
        r = -ESHUTDOWN;
        stop(pg);
        break;
      }
      if (then == Then::kGiveUp) {
        const store::Need need = co_await s.need(txn);
        if (w.need && !switched) {
          *w.need = LogNeed(need, how.small ? 0 : bytes, old_keys.value_or(store::OldKeys()), refused_with + t.more);
        }
        co_return r;  // (and those joined with it stay, too)
      }
      if (then == Then::kDrop) {
        std::vector<store::Txn> all;
        all.push_back(std::move(txn));
        auto& q = running_.at(pg);
        while (!q.empty() && q.front().take) {
          Taken n = q.front().take();
          q.pop_front();
          all.push_back(std::move(n.txn));
          others.push_back(std::move(n.done));
        }
        txn = store::join_without(std::move(all), meta, kLogKeys, info_without_log);
        how.leave = {};  // it makes the room
        wants_.erase(pg);
        how.small = false;
        old_keys.reset();  // (another transaction)
        dropped = true;
        if (w.dropped) w.dropped();
        if (w.say) w.say("the PG is removed: its log is not written");
      }
    }
    for (auto& f : others) f(r);
    co_return r;
  }

  bool waits(const spg_t& pg) const { return running_.count(pg) > 0; }
  // A PG log waits for room, for so long at least.
  bool short_of_room(rt::Clock::duration since = {}) const {
    const auto now = rt::Clock::now();
    return std::any_of(refused_.begin(), refused_.end(), [&](auto& r) { return now - r.second >= since; });
  }
  // Since when the one waits that has waited longest.
  std::optional<rt::Clock::time_point> waits_since() const {
    std::optional<rt::Clock::time_point> t;
    for (auto& [pg, at] : refused_) t = t ? std::min(*t, at) : at;
    return t;
  }
  // The bytes, about, that those which wait will take. Others leave them free, or the room that
  // deletes make would go to clients and recovery, and the log would never have enough.
  // What each adds in the end, and once what the largest takes meanwhile: they go in one by one.
  uint64_t wanted() const {
    uint64_t n = 0, peak = 0;
    for (auto& [pg, w] : wants_) {
      n += w.adds;
      peak = std::max(peak, w.peak);
    }
    return n + peak;
  }
  // One of this PG is on its way. What comes behind it must not be announced to the store: the
  // log would have to leave room for it, and once that waits it would hold up the deletes that
  // make the room (Store::admit()).
  bool log_runs(const spg_t& pg) const { return logs_.count(pg) > 0; }
  // It waits for room.
  bool refused(const spg_t& pg) const { return refused_.count(pg) > 0; }

 private:
  struct Waiting {
    bool large;
    std::function<void()> go;
    std::function<Taken()> take;
    std::shared_ptr<void> expected;
  };
  struct Try {
    rt::Clock::time_point at;
    uint64_t room, more;  // free then; tried again with so much more
    uint64_t left = 0;    // LogWait::leave(), the last time that the try asked
    bool last = false;    // it was at the limit
  };
  enum class Then { kAgain, kGiveUp, kStop, kDrop };

  static uint64_t room(const store::Store& s) { return free_room(s); }
  static std::string seconds(rt::Clock::duration d) {
    return std::to_string(std::chrono::duration_cast<std::chrono::seconds>(d).count()) + " s";
  }
  static std::string mib(uint64_t bytes) { return std::to_string(bytes >> 20) + " MiB"; }

  rt::Task<int> commit_once(store::Store& s, spg_t pg, store::Txn txn, store::Staged how, bool* done, bool log = false) {
    txn.on_applied = [this, &s, pg, done, log, then = std::move(txn.on_applied)] {
      if (then) then();
      *done = true;
      if (log) s.log_wrote();  // (also in one transaction)
      logs_.erase(pg);
      wants_.erase(pg);
      refused_.erase(pg);  // (first: the next one may be a log too, with a clock of its own)
      large_done(pg);
    };
    co_return co_await store::commit_staged(s, std::move(txn), std::move(how));
  }

  void first_refusal(const spg_t& pg, uint64_t bytes, const store::Store& s, const LogWait& w,
                     std::optional<rt::Clock::time_point>* since) {
    const bool first = refused_.empty();
    refused_.try_emplace(pg, rt::Clock::now());
    if (first && w.first) w.first();
    if (!*since && w.say)
      w.say("no room for a PG log of up to " + (bytes < kLargeLog ? std::to_string(bytes >> 10) + " KiB" : mib(bytes)) + " (" + mib(room(s)) + " free). The PG waits for it, at most " +
            seconds(w.limit) + ", then the OSD stops");
    if (!*since) *since = refused_.at(pg);
  }

  // After a refusal, until there is something to do.
  rt::Task<Then> wait(store::Store& s, spg_t pg, const LogWait& w, Try t, bool may_drop) {
    const auto end = refused_.at(pg) + w.limit;
    for (;;) {
      if (w.stopping && w.stopping()) co_return Then::kStop;
      // (Once done, there is only more to drop if more of the PG came.)
      if (may_drop && w.removing && w.removing() && !running_.at(pg).empty() && running_.at(pg).front().take)
        co_return Then::kDrop;
      if (t.last) co_return Then::kGiveUp;
      const auto now = rt::Clock::now();
      if (now >= end || now >= t.at + w.every) co_return Then::kAgain;
      if (now >= t.at + w.pause) {
        const uint64_t left = t.left && w.leave ? w.leave() : 0;
        if (room(s) + t.left >= t.room + left + t.more || (t.left && !left)) co_return Then::kAgain;
      }
      co_await rt::Reactor::current().sleep_for(w.poll);
    }
  }

  // Nothing of the PG is committed any more.
  void stop(const spg_t& pg) {
    wants_.erase(pg);
    auto q = std::exchange(running_.at(pg), {});
    for (auto& n : q)
      if (n.take) n.take().done(-ESHUTDOWN);
  }

  std::map<spg_t, std::deque<Waiting>> running_;  // PGs with a large one running: those after it
  std::set<spg_t> logs_;  // PGs with a log running, see log_runs()
  struct Wants : LogTakes {
    Wants() = default;
    Wants(uint64_t bytes, const store::OldKeys& old, bool small) : LogTakes(bytes, old) {
      // (Small ones have no turns: they go in one, and many at once.)
      if (small) adds += std::exchange(peak, 0);
    }
  };
  std::map<spg_t, Wants> wants_;  // of those: what they will take, but not while one is written
  friend struct OsdTest;
  std::map<spg_t, rt::Clock::time_point> refused_;  // PGs whose log waits for room: since when
};

}  // namespace nvosd::osd
