// The slowest ops of the last minutes and what they waited for (#104), as ceph-osd's OpTracker: `ceph tell
// osd.N dump_historic_ops` and the like. One for each core, used on that core only.
//
// An op that is under way has its OpEvents, without an allocation. When it ends, wants() says by a comparison or
// two whether it is among the slowest; only then it is copied (KeptOp), without its message and data.
#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/Formatter.h"
#include "common/hobject.h"
#include "include/utime.h"
#include "msg/msg_types.h"
#include "osd/osd_types.h"
#include "store/commit_track.h"

namespace nvosd::osd {

struct OpEvents {
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;
  enum What : uint8_t {  // names: event_name()
    kInitiated, kWaitMap, kWaitPg, kWaitObject, kWaitScrub, kWaitOlder, kReached, kStarted, kWaitRoom,
    kSubOpSent, kCommit, kSubOpCommit, kCommitSent, kDone, kWhats
  };
  struct Event {
    Time at{};
    What what = kInitiated;
    int32_t arg = -1;  // kSubOpCommit: the OSD
  };
  static constexpr size_t kMost = 20;

  // received: may be ahead of this core's clock by a little, as it is worked out from the real one.
  void begin(Time received, Time now) {
    n = 0;
    more = 0;
    add({std::min(received, now), kInitiated, -1});
  }
  bool on() const { return n > 0; }
  // Nothing if it did not begin. An op that starts over and over has the first ones, and the last.
  void mark(What w, Time at, int32_t arg = -1) {
    if (!on()) return;
    at = std::max(at, events[n - 1].at);
    if (n == kMost) {
      ++more;
      --n;
    }
    add({at, w, arg});
  }
  Time from() const { return events[0].at; }
  const Event& last() const { return events[n - 1]; }

  std::array<Event, kMost> events;
  uint8_t n = 0;
  uint32_t more = 0;  // left out before the last

 private:
  void add(Event e) { events[n++] = e; }
};

inline std::string event_name(const OpEvents::Event& e) {
  static constexpr const char* names[OpEvents::kWhats] = {
      "initiated", "waiting for a newer map", "waiting for the PG", "waiting for missing object", "waiting for scrub",
      "waiting for older ops on the object", "reached_pg", "started", "waiting for room", "sub_op_sent", "op_commit",
      "sub_op_commit_rec", "commit_sent", "done"};
  std::string s = names[e.what];
  if (e.what == OpEvents::kSubOpCommit && e.arg >= 0) s += " from osd." + std::to_string(e.arg);
  return s;
}

struct KeptOp {
  struct Part {
    uint16_t op = 0;
    uint64_t off = 0, len = 0;
  };
  static constexpr size_t kParts = 8;
  bool replica = false;  // a write that a primary sent us; else a client's op
  osd_reqid_t reqid;     // the same on the primary and its replicas
  entity_addr_t addr;    // the client's
  spg_t pgid;
  hobject_t oid;
  epoch_t epoch = 0;  // the sender's map
  std::vector<Part> parts;  // the first kParts
  uint32_t more_parts = 0;
  OpEvents events;
  std::optional<store::CommitTrack> store;

  OpEvents::Clock::duration took() const { return events.last().at - events.from(); }
  template <typename Ops>
  void set_parts(const Ops& ops) {
    for (auto& o : ops) {
      if (parts.size() == kParts) {
        more_parts = uint32_t(ops.size() - kParts);
        break;
      }
      const bool ext = ceph_osd_op_type_data(o.op.op) && ceph_osd_op_uses_extent(o.op.op);
      parts.push_back({o.op.op, ext ? uint64_t(o.op.extent.offset) : 0, ext ? uint64_t(o.op.extent.length) : 0});
    }
  }
};
using KeptOpRef = std::shared_ptr<const KeptOp>;

struct HistoryOptions {  // Ceph's osd_op_history_*, and osd_enable_op_tracker
  bool enabled = true;
  size_t size = 20, slow_size = 20;
  std::chrono::nanoseconds duration = std::chrono::seconds(600), slow = std::chrono::seconds(10);
};

class OpHistory {
 public:
  using Time = OpEvents::Time;
  using Duration = OpEvents::Clock::duration;
  void set(const HistoryOptions& o, Time now) {
    o_ = o;
    if (!o_.enabled) {
      by_time_.clear();
      arrived_.clear();
      slow_.clear();
    }
    clean(now);
  }
  const HistoryOptions& options() const { return o_; }

  // Whether insert() would keep an op that took so long. (One as fast as the fastest kept is not better.)
  bool wants(Duration took, Time now) {
    if (!o_.enabled) return false;
    if (took >= o_.slow && o_.slow_size) return true;
    if (!o_.size) return false;
    if (by_time_.size() < o_.size || took > (*by_time_.begin())->took()) return true;
    if (now - (*arrived_.begin())->events.from() <= o_.duration) return false;
    clean(now);
    return by_time_.size() < o_.size || took > (*by_time_.begin())->took();
  }
  void insert(KeptOp op, Time now) {
    if (!o_.enabled || !op.events.on()) return;
    auto p = std::make_shared<const KeptOp>(std::move(op));
    by_time_.insert(p);
    arrived_.insert(p);
    if (p->took() >= o_.slow) slow_.insert(std::move(p));
    clean(now);
  }
  // For the core that puts all together: the ops are never changed.
  std::vector<KeptOpRef> kept(Time now) {
    clean(now);
    return {arrived_.begin(), arrived_.end()};
  }
  std::vector<KeptOpRef> slow() const { return {slow_.begin(), slow_.end()}; }

 private:
  struct Faster {
    bool operator()(const KeptOpRef& a, const KeptOpRef& b) const {
      return std::pair(a->took(), a.get()) < std::pair(b->took(), b.get());
    }
  };
  struct Older {
    bool operator()(const KeptOpRef& a, const KeptOpRef& b) const {
      return std::pair(a->events.from(), a.get()) < std::pair(b->events.from(), b.get());
    }
  };
  // OpHistory::cleanup() of Ceph.
  void clean(Time now) {
    while (!arrived_.empty() && now - (*arrived_.begin())->events.from() > o_.duration) {
      by_time_.erase(*arrived_.begin());
      arrived_.erase(arrived_.begin());
    }
    while (by_time_.size() > o_.size) {
      arrived_.erase(*by_time_.begin());
      by_time_.erase(by_time_.begin());
    }
    while (slow_.size() > o_.slow_size) slow_.erase(slow_.begin());
  }
  HistoryOptions o_;
  std::set<KeptOpRef, Faster> by_time_;
  std::set<KeptOpRef, Older> arrived_, slow_;
};

enum class HistoryDump { kArrived, kDuration, kSlow, kInFlight };

// What several cores kept, as one history would have it: each has its own slowest, so those of all are among them.
inline std::vector<KeptOpRef> merge_ops(std::vector<KeptOpRef> all, HistoryDump how, const HistoryOptions& o) {
  auto slower = [](const KeptOpRef& a, const KeptOpRef& b) { return a->took() > b->took(); };
  auto older = [](const KeptOpRef& a, const KeptOpRef& b) { return a->events.from() < b->events.from(); };
  if (how == HistoryDump::kArrived || how == HistoryDump::kDuration) {
    std::stable_sort(all.begin(), all.end(), slower);
    if (all.size() > o.size) all.resize(o.size);
  }
  if (how != HistoryDump::kDuration) std::stable_sort(all.begin(), all.end(), older);
  if (how == HistoryDump::kSlow && all.size() > o.slow_size) all.erase(all.begin(), all.end() - ptrdiff_t(o.slow_size));
  return all;
}

// As TrackedOp::dump() and OpRequest::_dump(), and "tags": what it waited for in the store.
// real - now: from this clock to the real one.
void dump_op(const KeptOp& op, OpEvents::Time now, utime_t real, bool in_flight, ceph::Formatter* f);
void dump_ops(const std::vector<KeptOpRef>& ops, HistoryDump how, const HistoryOptions& o, OpEvents::Time now,
              utime_t real, ceph::Formatter* f);

}  // namespace nvosd::osd
