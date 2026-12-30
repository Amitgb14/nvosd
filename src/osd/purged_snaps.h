// Which snapshots of a pool are gone for good. The OSD map lists a removed snapshot only until
// all PGs have trimmed it; after that only the monitors know of it (as Ceph's OSDs we ask them
// with MMonGetPurgedSnaps). It matters for an older copy of an object that is taken back: a
// snapshot it has a clone for can be gone since, and no trimming comes for it any more (#162).
#pragma once

#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <utility>
#include <vector>

#include "messages/MMonGetPurgedSnapsReply.h"
#include "osd/osd_types.h"
#include "osd/op_ctx.h"
#include "osd/pg_stats.h"

namespace nvosd::osd {

// The questions to the monitors, of all PGs of the OSD, one at a time. On core 0.
class PurgedSnaps {
 public:
  using Time = std::chrono::steady_clock::time_point;
  using Set = interval_set<snapid_t>;
  // Null: the monitors did not answer in time.
  using Done = std::function<void(std::shared_ptr<const Set>)>;
  // To ask for what was purged after the first epoch, up to the last.
  using Send = std::function<void(epoch_t after, epoch_t last)>;
  // So many epochs in a question: the answer has all pools, and no limit.
  static constexpr epoch_t kEpochs = 10000;
  static constexpr std::chrono::milliseconds kAgain{3000};  // a question or its answer can be lost
  static constexpr std::chrono::milliseconds kWait{20000};  // with no answer
  // (Tests wait less.)
  static inline std::chrono::milliseconds again = kAgain, wait = kWait;

  explicit PurgedSnaps(Send send) : send_(std::move(send)) {}

  // All of the pool's that were purged up to this epoch, to done.
  void ask(int64_t pool, epoch_t upto, Time now, Done done) {
    next_.push_back({pool, upto, std::move(done)});
    if (now_.empty()) begin(now);
  }

  void answer(const MMonGetPurgedSnapsReply& m, Time now) {
    if (now_.empty() || m.start != at_) return;  // (one to a question that was sent twice)
    for (auto& [epoch, pools] : m.purged_snaps)
      for (auto& [pool, snaps] : pools)
        if (auto it = found_.find(pool); it != found_.end())
          for (auto i = snaps.begin(); i != snaps.end(); ++i) add(it->second, i.get_start(), i.get_len());
    // `last` is the newest epoch in it, or what was asked for with nothing after that; or an
    // epoch past what was asked for, which is not in it. We may have asked for less then (an
    // answer to an earlier question that comes late): that epoch is asked for again.
    epoch_t last = std::min<epoch_t>(m.last, asked_);
    if (last <= at_) return;  // nonsense: asked again in a while
    if (!m.purged_snaps.count(last) && last - 1 > at_) --last;
    at_ = last;
    heard_ = now;
    if (at_ < upto_) return send(now);
    end(false, now);
  }

  // Now and then.
  void tick(Time now) {
    if (now_.empty()) return;
    if (now - heard_ >= wait) end(true, now);
    else if (now - sent_ >= again) send(now);
  }

  bool waits() const { return !now_.empty(); }

 private:
  struct Ask {
    int64_t pool;
    epoch_t upto;
    Done done;
  };
  static void add(Set& s, snapid_t from, snapid_t n) {
    Set one;
    one.insert(from, n);
    s.union_of(one);
  }
  void begin(Time now) {
    now_ = std::exchange(next_, {});
    found_.clear();
    at_ = upto_ = 0;
    if (now_.empty()) return;
    for (auto& a : now_) found_[a.pool], upto_ = std::max(upto_, a.upto);
    heard_ = now;
    send(now);
  }
  void send(Time now) {
    sent_ = now;
    asked_ = upto_ - at_ > kEpochs ? at_ + kEpochs : upto_;
    send_(at_, asked_);
  }
  void end(bool failed, Time now) {
    std::map<int64_t, std::shared_ptr<const Set>> all;
    if (!failed)
      for (auto& [pool, s] : found_) all[pool] = std::make_shared<const Set>(std::move(s));
    auto asks = std::exchange(now_, {});
    begin(now);
    for (auto& a : asks) a.done(failed ? nullptr : all.at(a.pool));
  }

  Send send_;
  std::vector<Ask> now_, next_;  // those the questions are for, and those after them
  std::map<int64_t, Set> found_;
  epoch_t at_ = 0, asked_ = 0, upto_ = 0;
  Time sent_{}, heard_{};
};

// Whether nothing trims a clone for this snapshot any more: `purged`, all PGs have trimmed it,
// and the map does not list it; or it is still in the map's queue, for others, and this PG has
// `trimmed` it. (The others in the queue are trimmed as usual, once the PG is clean.)
template <typename Queue, typename Trimmed>
bool is_gone(snapid_t s, const PurgedSnaps::Set& purged, const Queue* queue, const Trimmed& trimmed) {
  return purged.contains(s) || (queue && queue->contains(s) && trimmed.contains(s));
}

inline SnapSet snapset_in(const PushOp& head) {
  SnapSet ss;
  if (auto it = head.attrset.find(kSnapsetAttr); it != head.attrset.end()) {
    auto p = it->second.cbegin();
    ss.decode(p);
  }
  return ss;
}

// Of an object as pushes (its clones, then itself): takes out the clones that only snapshots
// need of which gone() is true. They are in *removed. False: nothing changed.
template <typename Gone>
bool drop_clones(std::vector<PushOp>& pushes, Gone gone, std::vector<snapid_t>* removed) {
  SnapSet ss = snapset_in(pushes.back());
  if (!trim_clones(ss, gone, removed)) return false;
  ceph::bufferlist bl;
  ss.encode(bl);
  pushes.back().attrset[kSnapsetAttr] = std::move(bl);
  std::erase_if(pushes, [&](const PushOp& p) {
    return p.soid.is_snap() && std::find(removed->begin(), removed->end(), p.soid.snap) != removed->end();
  });
  return true;
}

}  // namespace nvosd::osd
