// The replies a PG's recovery, backfill and scrub wait for (recovery.cc,
// scrub.cc), apart from the PG so that the matching can be tested by itself.
//
// A request is registered before it is sent. Only a reply to a request that
// is still registered is taken: one that comes after the wait was cancelled
// (the PG's OSDs changed, say) is dropped, and is not mistaken for the answer
// to the next request about the same object.
#pragma once

#include <compare>
#include <optional>
#include <map>
#include <memory>
#include <utility>

#include "common/hobject.h"
#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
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

// ---- What each reply repeats of its request.

struct ReplyTag {
  ReplyKey key;
  epoch_t epoch;       // the request's (see PendingReplies::request)
  ceph_tid_t tid = 0;  // the request's, for a scrub map
};

// (A push that answers a pull. Null: it names no object.)
inline std::optional<ReplyTag> tag_of(const MOSDPGPush& m) {
  if (m.pushes.empty()) return std::nullopt;
  return ReplyTag{{ReplyKind::kPull, m.from.osd, m.pushes.back().soid}, m.min_epoch};
}
// (See refusal() for what comes after the object.)
inline bool push_refused(const MOSDPGPushReply& m) {
  return m.replies.size() >= 2 && m.replies.back().soid.is_max();
}
// Why: for its size, which no later try changes by itself; or for now, as the
// object changed meanwhile, or for want of room.
enum class Refusal { kTooLarge, kNotNow, kNoRoom };
inline Refusal why_refused(const MOSDPGPushReply& m) {
  return m.replies.size() > 3 ? Refusal::kNoRoom : m.replies.size() == 3 ? Refusal::kNotNow : Refusal::kTooLarge;
}
inline std::optional<ReplyTag> tag_of(const MOSDPGPushReply& m) {
  if (m.replies.empty()) return std::nullopt;
  const auto& r = push_refused(m) ? m.replies.front() : m.replies.back();
  return ReplyTag{{ReplyKind::kPush, m.from.osd, r.soid}, m.min_epoch};
}
inline std::optional<ReplyTag> tag_of(const MOSDPGRecoveryDeleteReply& m) {
  if (m.objects.empty()) return std::nullopt;
  return ReplyTag{{ReplyKind::kDelete, m.from.osd, m.objects.front().first}, m.min_epoch};
}
inline std::optional<ReplyTag> tag_of(const MOSDPGScan& m) {
  return ReplyTag{{ReplyKind::kScan, m.from.osd, m.begin}, m.query_epoch};
}
inline std::optional<ReplyTag> tag_of(const MOSDPGBackfill& m) {
  return ReplyTag{{ReplyKind::kBackfillAck, int(m.get_source().num()), hobject_t::get_max()},
                  m.query_epoch};
}
inline std::optional<ReplyTag> tag_of(const MOSDRepScrubMap& m) {
  return ReplyTag{{ReplyKind::kScrubMap, m.from.osd, hobject_t()}, m.map_epoch, m.get_tid()};
}

// ---- The replies, with what they repeat. me: the shard that answers; now:
// its map's epoch, which may be later than the request's.

inline ceph::ref_t<MOSDPGPush> answer(const MOSDPGPull& q, pg_shard_t me, epoch_t now) {
  auto r = ceph::make_message<MOSDPGPush>();
  r->from = me;
  r->pgid = spg_t(q.pgid.pgid, q.from.shard);
  r->map_epoch = now;
  r->min_epoch = q.min_epoch;
  return r;
}
inline ceph::ref_t<MOSDPGPushReply> answer(const MOSDPGPush& q, pg_shard_t me, epoch_t now) {
  auto r = ceph::make_message<MOSDPGPushReply>();
  r->from = me;
  r->pgid = spg_t(q.pgid.pgid, q.from.shard);
  r->map_epoch = now;
  r->min_epoch = q.min_epoch;
  PushReplyOp op;
  op.soid = q.pushes.back().soid;
  r->replies.push_back(op);
  return r;
}
// The answer to a push that we cannot store, so that the primary does not wait
// for one for ever. After the object it names one that does not exist: once if a
// value is too large for the log, twice if a later try may do, and three times if
// there is no room now.
// Builds that do not know this look at the last one only, for which nobody
// waits: they never take it for "stored".
inline ceph::ref_t<MOSDPGPushReply> refusal(const MOSDPGPush& q, pg_shard_t me, epoch_t now,
                                            Refusal why) {
  auto r = answer(q, me, now);
  PushReplyOp none;
  none.soid = hobject_t::get_max();
  r->replies.insert(r->replies.end(), 1 + int(why), none);
  return r;
}
inline ceph::ref_t<MOSDPGRecoveryDeleteReply> answer(const MOSDPGRecoveryDelete& q, pg_shard_t me,
                                                     epoch_t now) {
  auto r = ceph::make_message<MOSDPGRecoveryDeleteReply>();
  r->from = me;
  r->pgid = spg_t(q.pgid.pgid, q.from.shard);
  r->map_epoch = now;
  r->min_epoch = q.min_epoch;
  r->objects = q.objects;
  return r;
}
inline ceph::ref_t<MOSDPGScan> answer(const MOSDPGScan& q, pg_shard_t me, epoch_t now) {
  return ceph::make_message<MOSDPGScan>(MOSDPGScan::OP_SCAN_DIGEST, me, now, q.query_epoch,
                                        spg_t(q.pgid.pgid, q.from.shard), q.begin, q.end);
}
// (These two requests do not name the shard they come from: the primary's.)
inline ceph::ref_t<MOSDPGBackfill> answer(const MOSDPGBackfill& q, pg_shard_t primary,
                                          epoch_t now) {
  auto r = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_FINISH_ACK, now, now,
                                              spg_t(q.pgid.pgid, primary.shard));
  r->query_epoch = q.query_epoch;  // (Ceph's constructor ignores the one it is given)
  return r;
}
inline ceph::ref_t<MOSDRepScrubMap> answer(const MOSDRepScrub& q, pg_shard_t primary,
                                           pg_shard_t me, epoch_t now) {
  auto r = ceph::make_message<MOSDRepScrubMap>(spg_t(q.pgid.pgid, primary.shard), now, me);
  r->set_tid(q.get_tid());  // the map itself does not say which chunk it is of
  return r;
}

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
  bool deliver(const ReplyTag& tag, ceph::ref_t<Message> m) {
    const auto& [key, epoch, tid] = tag;
    auto it = waits_.find(key);
    if (it == waits_.end()) return false;
    Wait& w = *it->second;
    if (epoch < w.epoch || (tid && w.tid && tid != w.tid)) return false;
    w.reply = std::move(m);
    end(w);
    waits_.erase(it);
    return true;
  }

  // The waits for pulls from OSDs that went down end without a reply: that need
  // not change the PG's interval, and nothing else would end them.
  template <typename Down>
  void cancel_pulls(Down down) {
    std::vector<std::shared_ptr<Wait>> ended;
    std::erase_if(waits_, [&](auto& e) {
      if (e.first.kind != ReplyKind::kPull || !down(e.first.osd)) return false;
      ended.push_back(e.second);
      return true;
    });
    for (auto& w : ended) end(*w);
  }

  // Every wait ends without a reply.
  void cancel_all() {
    for (auto& [k, w] : std::exchange(waits_, {})) end(*w);
  }

  size_t size() const { return waits_.size(); }

 private:
  static void end(Wait& w) {
    w.owner = nullptr;
    w.done.set_if_on_reactor();  // (also called by the destructor)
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
