// The replies a PG's recovery, backfill and scrub wait for (recovery.cc,
// scrub.cc), apart from the PG so that the matching can be tested by itself.
//
// A request is registered before it is sent. Only a reply to a request that
// is still registered is taken: one that comes after the wait was cancelled
// (the PG's OSDs changed, say) is dropped, and is not mistaken for the answer
// to the next request about the same object.
#pragma once

#include <compare>
#include <map>
#include <memory>
#include <utility>

#include "common/hobject.h"
#include "msg/Message.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::osd {

enum class ReplyKind { kPull, kPush, kDelete, kScan, kBackfillAck, kScrubMap };

// What a reply says about its request: who answers, about which object.
struct ReplyKey {
  ReplyKind kind;
  int osd;
  hobject_t oid;
  auto operator<=>(const ReplyKey&) const = default;
};

class PendingReplies {
  struct Wait {
    PendingReplies* owner;  // null: no longer registered
    ReplyKey key;
    epoch_t epoch;
    ceph_tid_t tid;
    rt::Event done;
    ceph::ref_t<Message> reply;
  };

 public:
  // A registered request; destroying it withdraws it. May outlive the
  // PendingReplies (a coroutine may still hold it when its PG goes).
  class Request {
   public:
    Request(Request&& o) noexcept : w_(std::move(o.w_)) {}
    Request& operator=(Request&&) = delete;
    ~Request() {
      if (w_ && w_->owner) w_->owner->waits_.erase(w_->key);
    }
    // Its reply, once; null: cancelled.
    rt::Task<ceph::ref_t<Message>> reply() { return wait(w_); }

   private:
    friend class PendingReplies;
    explicit Request(std::shared_ptr<Wait> w) : w_(std::move(w)) {}
    static rt::Task<ceph::ref_t<Message>> wait(std::shared_ptr<Wait> w) {
      co_await w->done.wait();
      co_return std::move(w->reply);
    }
    std::shared_ptr<Wait> w_;
  };

  PendingReplies() = default;
  PendingReplies(const PendingReplies&) = delete;
  PendingReplies& operator=(const PendingReplies&) = delete;
  ~PendingReplies() { cancel_all(); }

  // Call it before sending the request. epoch: the one the request carries
  // and its reply repeats (min_epoch, or query_epoch). tid: for a reply that
  // repeats no epoch and does not name what was asked (a scrub map), the id
  // set on the request's message, else 0. An earlier request with the same
  // key is cancelled.
  [[nodiscard]] Request request(ReplyKey key, epoch_t epoch, ceph_tid_t tid = 0) {
    auto w = std::make_shared<Wait>(this, key, epoch, tid);
    auto& slot = waits_[std::move(key)];
    if (slot) end(*slot);
    slot = w;
    return Request(std::move(w));
  }

  // A reply came. False: nobody waits for it (it is late, or a duplicate),
  // drop it.
  // An epoch newer than the request's is fine: builds that do not repeat the
  // request's epoch in a backfill's last reply, or its tid in a scrub map
  // (tid 0), send their own map's, which is never older than the request's.
  bool deliver(const ReplyKey& key, epoch_t epoch, ceph_tid_t tid, ceph::ref_t<Message> m) {
    auto it = waits_.find(key);
    if (it == waits_.end()) return false;
    Wait& w = *it->second;
    if (epoch < w.epoch || (tid && w.tid && tid != w.tid)) return false;
    w.reply = std::move(m);
    end(w);
    waits_.erase(it);
    return true;
  }

  // Every wait ends without a reply.
  void cancel_all() {
    for (auto& [k, w] : std::exchange(waits_, {})) end(*w);
  }

  size_t size() const { return waits_.size(); }

 private:
  static void end(Wait& w) {
    w.owner = nullptr;
    w.done.set();
  }
  std::map<ReplyKey, std::shared_ptr<Wait>> waits_;
};

// A replica takes a push only from the interval it is in (since: when that
// began). min_epoch: when the sender's interval began or, in the answer to a
// pull, the puller's. An OSD that pulled as the primary and is a replica by
// the time the answer comes, from what is now its primary, must not take it
// for a push: the object may have changed since.
inline bool push_is_current(epoch_t min_epoch, epoch_t since) { return min_epoch >= since; }

}  // namespace nvosd::osd
