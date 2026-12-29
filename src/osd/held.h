// The client ops of one PG that cannot run yet, and which op has to join them
// (osd.cc), apart from the OSD so that it can be tested by itself.
#pragma once

#include <algorithm>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <map>
#include <set>
#include <utility>
#include <vector>

#include <boost/intrusive/list.hpp>

#include "rt/reactor.h"
#include "rt/task.h"

namespace nvosd::osd {

// Ops wait for the PG (it is not active, or must not serve reads now), or for
// one object (a shard misses it: recovery first; or it is being scrubbed, and
// the op writes). They only wait here, before they begin: one that runs never
// lets the object's lock go to wait for something. They run in the order they
// came, per object: an op is held whenever older ones on its object are, also
// when what those waited for is over and they are only about to run.
// (The exception: notify acks and pings pass those that wait for a scrub, see
// WatchRegistry::may_overtake().)
//
// So a list is emptied only in the step that runs its ops, not before: take
// it and dispatch each op, with no wait in between. Until then new ones join.
//
// An op that runs when the interval changes starts again, but it finds out
// late: when it gets the object's lock, say. Later ops can be held by then, or
// the PG be active again. So each op keeps the number it got when it came
// (op.seq, which only grows) and takes its place by that; and later ops on its
// object are held until every one that began in an earlier interval has ended
// or come back.
template <typename Object, typename Op>
class HeldOps {
 public:
  // An op that runs: from the step in which it need not wait any more until
  // it ends or is dispatched again. object must outlive it.
  class Running : public boost::intrusive::list_base_hook<
                      boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
   public:
    Running(uint64_t seq, const Object& object) : seq_(seq), object_(object) {}
    const Object& object() const { return object_; }
    // It ends, or is dispatched again. True if later ops may wait for it: then
    // tell the list, by end().
    bool leave() {
      if (is_linked()) unlink();
      return awaited_;
    }

   private:
    friend class HeldOps;
    const uint64_t seq_;
    const Object& object_;
    bool awaited_ = false;  // by later ops: it began in an earlier interval
  };
  void begin(Running& r) { running_.push_back(r); }
  // True if ops held for the object waited for this one only: take them.
  bool end(Running& r) {
    if (!r.leave()) return false;
    r.awaited_ = false;
    auto it = objects_.find(r.object_);
    if (it == objects_.end() || !it->second.cancelled.erase(r.seq_)) return false;
    if (!it->second.cancelled.empty()) return false;
    if (!it->second.held.empty()) return true;
    objects_.erase(it);
    return false;
  }

  // A new interval, and we are the primary still.
  void interval_change() {
    for (auto& r : running_) {
      r.awaited_ = true;
      objects_[r.object_].cancelled.insert(r.seq_);
    }
    running_.clear();
  }
  // We are not: the clients send everything again, to the new primary, and
  // what runs here is dropped when it finds out.
  void clear() {
    pg_.clear();
    objects_.clear();
    running_.clear();
  }

  // An op came. serves: the PG is active and may serve reads.
  bool must_wait_for_pg(bool serves) const { return !serves || !pg_.empty(); }
  void hold(Op op) {
    const uint64_t seq = op.seq;
    pg_.emplace(seq, std::move(op));
  }

  // One that need not wait for the PG. blocked: some shard misses the object,
  // or a scrub reads it and the op writes.
  bool must_wait_for(const Object& o, bool blocked) const { return blocked || objects_.count(o); }
  // True for the first one.
  bool hold(const Object& o, Op op) {
    auto& held = objects_[o].held;
    const uint64_t seq = op.seq;
    held.emplace(seq, std::move(op));
    return held.size() == 1;
  }

  // The ops held for o, to run now: it is recovered or scrubbed, or end() said so. None
  // while others wait for the PG, as these can be older (all are taken
  // together then), or while a cancelled one has yet to come back.
  std::vector<Op> take(const Object& o) {
    auto it = objects_.find(o);
    if (!pg_.empty() || it == objects_.end() || !it->second.cancelled.empty()) return {};
    auto ops = std::move(it->second.held);
    objects_.erase(it);
    return in_order(std::move(ops));
  }
  // The PG serves (again): everything, to run now. Those that must wait for
  // their object come back.
  std::vector<Op> take_all() {
    auto ops = std::move(pg_);
    pg_.clear();
    for (auto it = objects_.begin(); it != objects_.end();) {
      ops.merge(it->second.held);
      it = it->second.cancelled.empty() ? objects_.erase(it) : std::next(it);
    }
    return in_order(std::move(ops));
  }

  // Drop the held ops for which gone(op) is true: their client is gone, or
  // sends them again. (Not those that run.)
  template <typename F>
  size_t drop_if(F gone) {
    auto drop = [&gone](Ops& ops) { return std::erase_if(ops, [&](auto& o) { return gone(o.second); }); };
    size_t n = drop(pg_);
    for (auto it = objects_.begin(); it != objects_.end();) {
      n += drop(it->second.held);
      it = it->second.held.empty() && it->second.cancelled.empty() ? objects_.erase(it) : std::next(it);
    }
    return n;
  }

  size_t size() const {  // held
    size_t n = pg_.size();
    for (auto& [o, w] : objects_) n += w.held.size();
    return n;
  }
  bool empty() const {
    return pg_.empty() && std::all_of(objects_.begin(), objects_.end(),
                                      [](auto& o) { return o.second.held.empty(); });
  }
  bool any_for(const Object& o) const {  // held for the object
    auto it = objects_.find(o);
    return it != objects_.end() && !it->second.held.empty();
  }
  std::vector<Object> any_in(const Object& begin, const Object& end) const {  // not end
    std::vector<Object> v;
    for (auto it = objects_.lower_bound(begin); it != objects_.end() && it->first < end; ++it)
      if (!it->second.held.empty()) v.push_back(it->first);
    return v;
  }
  template <typename F>
  void for_each(F f) const {
    for (auto& [o, w] : objects_)
      for (auto& [seq, op] : w.held) f(op);
    for (auto& [seq, op] : pg_) f(op);
  }

 private:
  using Ops = std::map<uint64_t, Op>;  // by seq
  struct Waiting {
    Ops held;
    std::set<uint64_t> cancelled;  // began in an earlier interval, not back yet
  };
  static std::vector<Op> in_order(Ops ops) {
    std::vector<Op> v;
    v.reserve(ops.size());
    for (auto& [seq, op] : ops) v.push_back(std::move(op));
    return v;
  }

  Ops pg_;
  std::map<Object, Waiting> objects_;  // none with both empty
  boost::intrusive::list<Running, boost::intrusive::constant_time_size<false>> running_;
};

// Which objects have a loop that recovers them for those who wait (below), one for
// each. A loop goes on while it runs(), and somebody waits.
template <typename Key>
class RecoveryLoops {
 public:
  // A new one: one that is there ends when it wakes, or has its turn.
  uint64_t begin(const Key& k, uint32_t interval) {
    loops_[k] = {++last_, interval};
    return last_;
  }
  bool any(const Key& k, uint32_t interval) const {
    auto it = loops_.find(k);
    return it != loops_.end() && it->second.interval == interval;
  }
  bool runs(const Key& k, uint64_t id) const {
    auto it = loops_.find(k);
    return it != loops_.end() && it->second.id == id;
  }
  // It sleeps between two tries, or goes on.
  void set_sleeps(const Key& k, uint64_t id, bool sleeps) {
    if (runs(k, id)) loops_[k].sleeps = sleeps;
  }
  bool sleeps(const Key& k) const {
    auto it = loops_.find(k);
    return it != loops_.end() && it->second.sleeps;
  }
  void end(const Key& k, uint64_t id) {
    if (runs(k, id)) loops_.erase(k);
  }
  bool empty() const { return loops_.empty(); }

 private:
  struct Loop {
    uint64_t id;
    uint32_t interval;
    bool sleeps = false;
  };
  std::map<Key, Loop> loops_;
  uint64_t last_ = 0;
};

// Those loops take turns, some on each core at a time: each try can have a whole
// object in memory, and many are waited for when a PG becomes active after an outage.
// In the order they came. A turn is for one try, and is over before the pause that
// follows.
//
// A try can also hang: the OSD it asks, or sends the object to, has died and is not
// marked down for some time, or is very slow. The others do not wait for that:
// end_old(). But those that hang can have their object in memory, too. So there is a
// limit for all together. At that limit nothing begins until one of them ends: by the
// answer, or without one when the interval changes, as when the OSD is marked down.
// (An OSD whose disk hangs and that still answers pings is not: docs/DESIGN.md.)
class RecoveryTurns {
 public:
  static constexpr size_t kAtOnce = 8;
  static constexpr size_t kMost = 32;  // with those that lost their turn
  RecoveryTurns() = default;
  RecoveryTurns(const RecoveryTurns&) = delete;
  RecoveryTurns& operator=(const RecoveryTurns&) = delete;

  class Turn {
   public:
    Turn(RecoveryTurns& all, uint64_t id) : all_(all), id_(id) {}
    Turn(const Turn&) = delete;
    Turn& operator=(const Turn&) = delete;
    ~Turn() { all_.end(id_); }

   private:
    RecoveryTurns& all_;
    const uint64_t id_;
  };
  // co_await it for a Turn. What was true before need not be true any more.
  auto take() {
    struct A {
      RecoveryTurns& all;
      uint64_t id = 0;
      bool await_ready() {
        if (!all.free()) return false;
        id = all.begin();
        return true;
      }
      void await_suspend(std::coroutine_handle<> h) { all.waiting_.push_back({h, &id}); }
      Turn await_resume() { return Turn(all, id); }
    };
    return A{*this};
  }
  // Call it every few seconds: turns that were there at the last call are over. (Their
  // tries go on.)
  void end_old() {
    std::erase_if(turns_, [](auto& t) { return std::exchange(t.second, true); });
    next();
  }
  size_t size() const { return turns_.size(); }
  size_t tries() const { return tries_; }  // with those that lost their turn
  size_t waiting() const { return waiting_.size(); }

 private:
  bool free() const { return turns_.size() < kAtOnce && tries_ < kMost; }
  uint64_t begin() {
    ++tries_;
    turns_.emplace(++last_, false);
    return last_;
  }
  void end(uint64_t id) {
    --tries_;
    turns_.erase(id);
    next();
  }
  void next() {
    while (!waiting_.empty() && free()) {
      auto [h, id] = waiting_.front();
      waiting_.pop_front();
      *id = begin();
      rt::Reactor::current().schedule(h);
    }
  }

  size_t tries_ = 0;
  std::map<uint64_t, bool> turns_;  // true: was there at the last end_old()
  std::deque<std::pair<std::coroutine_handle<>, uint64_t*>> waiting_;
  uint64_t last_ = 0;
};

// Recovers a missing object that ops wait for, until it is there: a try can
// be cancelled, or fail for now, with nobody else to come back to it, as when
// recovery waits because an OSD of the PG is full. True: run them.
//   waits()    some wait still, in the interval the loop began in: held here, or
//              by a client that was told to keep them (backoff.h)
//   missing()  after it, with no wait between
//   recover()  Task<void>: one try. Nothing, if the object is there meanwhile.
//   sleep(d)   awaitable
template <typename Waits, typename Missing, typename Recover, typename Sleep>
rt::Task<bool> recover_for_held(RecoveryTurns& turns, Waits waits, Missing missing, Recover recover, Sleep sleep) {
  using namespace std::chrono_literals;
  for (std::chrono::milliseconds pause = 100ms; waits(); pause = std::min<std::chrono::milliseconds>(2 * pause, 10s)) {
    if (!missing()) co_return true;
    {
      const auto turn = co_await turns.take();
      if (!waits()) co_return false;
      co_await recover();
    }
    if (!waits()) co_return false;
    if (!missing()) co_return true;
    co_await sleep(pause);
  }
  co_return false;
}

}  // namespace nvosd::osd
