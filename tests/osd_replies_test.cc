// Which reply answers which request (osd/replies.h).
#include <gtest/gtest.h>

#include <optional>
#include <random>

#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGPushReply.h"
#include "osd/replies.h"
#include "rt/reactor.h"

using namespace nvosd;
using namespace nvosd::osd;

namespace {

hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 7, 1, ""); }
ceph::ref_t<Message> msg() { return ceph::make_message<MOSDPGPushReply>(); }
ReplyKey pull(const std::string& o, int osd = 1) { return {ReplyKind::kPull, osd, obj(o)}; }
const ReplyKey kMap{ReplyKind::kScrubMap, 1, hobject_t()};

// How a request ended.
struct Result {
  bool done = false;
  ceph::ref_t<Message> reply;
};

template <typename F>
void run(F&& f) {
  rt::Reactor r(rt::ReactorOptions{});
  bool done = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await f(r);
    done = true;
  });
  r.run();
  ASSERT_TRUE(done);
}
// Let the coroutines that can go on do so.
rt::Task<void> settle(rt::Reactor& r) { co_await r.sleep_for(std::chrono::milliseconds(1)); }

void wait_in_background(PendingReplies::Request req, Result& out) {
  rt::spawn_fn([req = std::make_shared<PendingReplies::Request>(std::move(req)),
                &out]() -> rt::Task<void> {
    out.reply = co_await req->reply();
    out.done = true;
  });
}

TEST(Replies, AnswersTheRequestThatWaits) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    PendingReplies p;
    Result a, b;
    wait_in_background(p.request(pull("a"), 10), a);
    wait_in_background(p.request(pull("b"), 10), b);
    auto m = msg();
    EXPECT_TRUE(p.deliver(pull("b"), 10, 0, m));
    co_await settle(r);
    EXPECT_FALSE(a.done);
    EXPECT_TRUE(b.done);
    EXPECT_EQ(b.reply, m);
    EXPECT_EQ(p.size(), 1u);
    p.cancel_all();
    co_await settle(r);
  });
}

// Scrub asks every replica, then waits for them one by one.
TEST(Replies, ReplyBeforeAnybodyWaitsIsKeptForTheRequest) {
  run([](rt::Reactor&) -> rt::Task<void> {
    PendingReplies p;
    auto req = p.request(pull("a"), 10);
    auto m = msg();
    EXPECT_TRUE(p.deliver(pull("a"), 10, 0, m));
    EXPECT_EQ(co_await req.reply(), m);
    EXPECT_EQ(p.size(), 0u);
  });
}

TEST(Replies, ReplyToNobodyIsDroppedNotKept) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    PendingReplies p;
    EXPECT_FALSE(p.deliver(pull("a"), 10, 0, msg()));
    Result a;
    wait_in_background(p.request(pull("a"), 10), a);
    co_await settle(r);
    EXPECT_FALSE(a.done);
    EXPECT_FALSE(p.deliver(pull("a", 2), 10, 0, msg()));  // another OSD
    EXPECT_FALSE(p.deliver(pull("b"), 10, 0, msg()));     // another object
    EXPECT_FALSE(p.deliver({ReplyKind::kPush, 1, obj("a")}, 10, 0, msg()));
    co_await settle(r);
    EXPECT_FALSE(a.done);
    p.cancel_all();
    co_await settle(r);
  });
}

// The interval changes while a pull is on its way, and its answer comes late:
// before the next pull of the object, or after it.
TEST(Replies, LateReplyAfterAnIntervalChange) {
  for (bool asked_again_first : {false, true})
    run([&](rt::Reactor& r) -> rt::Task<void> {
      PendingReplies p;
      Result before, after;
      wait_in_background(p.request(pull("a"), 10), before);
      p.cancel_all();
      co_await settle(r);
      EXPECT_TRUE(before.done);
      EXPECT_FALSE(before.reply);
      if (!asked_again_first) {
        EXPECT_FALSE(p.deliver(pull("a"), 10, 0, msg()));
      }
      wait_in_background(p.request(pull("a"), 11), after);
      if (asked_again_first) {
        EXPECT_FALSE(p.deliver(pull("a"), 10, 0, msg()));
      }
      co_await settle(r);
      EXPECT_FALSE(after.done);
      auto good = msg();
      EXPECT_TRUE(p.deliver(pull("a"), 11, 0, good));
      co_await settle(r);
      EXPECT_EQ(after.reply, good);
      EXPECT_FALSE(p.deliver(pull("a"), 11, 0, msg()));  // a duplicate
      EXPECT_EQ(p.size(), 0u);
    });
}

// A scrub map repeats no epoch of its request: only the tid tells a map of an
// earlier chunk, or of an earlier interval (its epoch is the replica's own,
// which may be the new one already).
TEST(Replies, ScrubMapOfAnotherChunk) {
  run([](rt::Reactor&) -> rt::Task<void> {
    PendingReplies p;
    const ceph_tid_t old_chunk = ceph_tid_t(10) << 32 | 1, chunk = ceph_tid_t(11) << 32 | 1;
    auto req = p.request(kMap, 11, chunk);
    EXPECT_FALSE(p.deliver(kMap, 11, old_chunk, msg()));
    EXPECT_FALSE(p.deliver(kMap, 12, chunk + 1, msg()));
    EXPECT_FALSE(p.deliver(kMap, 10, chunk, msg()));
    auto good = msg();
    EXPECT_TRUE(p.deliver(kMap, 12, chunk, good));
    EXPECT_EQ(co_await req.reply(), good);
  });
}

// Replicas of older builds repeat no tid: their epoch must do.
TEST(Replies, ScrubMapFromAnOlderBuild) {
  run([](rt::Reactor&) -> rt::Task<void> {
    PendingReplies p;
    auto req = p.request(kMap, 11, 5);
    EXPECT_FALSE(p.deliver(kMap, 10, 0, msg()));
    EXPECT_TRUE(p.deliver(kMap, 11, 0, msg()));
    EXPECT_TRUE(co_await req.reply());
  });
}

// The last reply of a backfill: a replica of an older build puts its own
// epoch where we now repeat the request's.
TEST(Replies, BackfillAckEpochs) {
  const ReplyKey ack{ReplyKind::kBackfillAck, 1, hobject_t::get_max()};
  // Ceph's constructor drops the query epoch, so it must be set by hand.
  auto m = ceph::make_message<MOSDPGBackfill>(MOSDPGBackfill::OP_BACKFILL_FINISH_ACK, 12, 10,
                                              spg_t(pg_t(1, 1)));
  EXPECT_EQ(m->query_epoch, 12u);
  m->query_epoch = 10;
  m->encode_payload(CEPH_FEATURES_ALL);
  auto got = ceph::make_message<MOSDPGBackfill>();
  got->set_payload(m->get_payload());
  got->decode_payload();
  EXPECT_EQ(got->query_epoch, 10u);
  EXPECT_EQ(got->map_epoch, 12u);
  run([&](rt::Reactor&) -> rt::Task<void> {
    PendingReplies p;
    auto req = p.request(ack, 11);
    EXPECT_FALSE(p.deliver(ack, got->query_epoch, 0, got));  // an earlier backfill's
    EXPECT_TRUE(p.deliver(ack, 12, 0, got));                 // an older build's
    EXPECT_TRUE(co_await req.reply());
  });
}

TEST(Replies, SecondRequestWithTheKeyCancelsTheFirst) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    PendingReplies p;
    Result a;
    wait_in_background(p.request(pull("a"), 10), a);
    auto second = p.request(pull("a"), 10);
    co_await settle(r);  // the first one goes: it must not take the second with it
    EXPECT_TRUE(a.done);
    EXPECT_FALSE(a.reply);
    EXPECT_EQ(p.size(), 1u);
    EXPECT_TRUE(p.deliver(pull("a"), 10, 0, msg()));
    EXPECT_TRUE(co_await second.reply());
  });
}

TEST(Replies, WithdrawnRequestLeavesNothing) {
  run([](rt::Reactor&) -> rt::Task<void> {
    PendingReplies p;
    {
      auto req = p.request(pull("a"), 10);
      auto moved = std::move(req);
      EXPECT_EQ(p.size(), 1u);
    }
    EXPECT_EQ(p.size(), 0u);
    EXPECT_FALSE(p.deliver(pull("a"), 10, 0, msg()));
    co_return;
  });
}

// The PG goes (the OSD closes, or the PG is removed) while requests wait, and
// while one is held that nobody waits for yet.
TEST(Replies, RequestsOutliveTheirPg) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    auto p = std::make_unique<PendingReplies>();
    std::vector<Result> res(100);
    for (int i = 0; i < 100; ++i)
      wait_in_background(p->request(pull("o" + std::to_string(i)), 10), res[i]);
    auto held = p->request(pull("held"), 10);
    p.reset();
    co_await settle(r);
    for (auto& x : res) EXPECT_TRUE(x.done && !x.reply);
    EXPECT_FALSE(co_await held.reply());
  });
}

TEST(Replies, PushFromAnEarlierInterval) {
  EXPECT_FALSE(push_is_current(10, 11));  // the answer to a pull of before
  EXPECT_TRUE(push_is_current(11, 11));
  EXPECT_TRUE(push_is_current(12, 11));  // the primary started again meanwhile
}

// Random requests, replies (some to earlier requests), withdrawals and
// interval changes: each request gets its own reply or none.
TEST(Replies, RandomMatchModel) {
  run([](rt::Reactor& r) -> rt::Task<void> {
    std::mt19937 rng(1);
    PendingReplies p;
    struct Sent {
      ReplyKey key;
      epoch_t epoch;
      ceph_tid_t tid;
      std::optional<PendingReplies::Request> req;
      bool open = true;
    };
    std::vector<std::unique_ptr<Sent>> sent;
    epoch_t epoch = 1;
    ceph_tid_t n = 0;
    int taken = 0, dropped = 0;
    auto close_key = [&](const ReplyKey& k) {
      for (auto& s : sent)
        if (s->open && s->key == k) s->open = false;
    };
    for (int i = 0; i < 20000; ++i) {
      const int what = rng() % 100;
      if (what < 45) {
        const bool scrub = rng() % 2;
        ReplyKey k = scrub ? kMap : pull(std::string(1, char('a' + rng() % 4)), rng() % 2);
        if (scrub) k.osd = rng() % 2;
        // Within an interval a pull is not sent again before its end.
        bool busy = false;
        for (auto& s : sent) busy |= s->key == k && s->epoch == epoch && !scrub;
        if (busy) continue;
        close_key(k);
        const ceph_tid_t tid = scrub ? ceph_tid_t(epoch) << 32 | ++n : 0;
        auto s = std::make_unique<Sent>(k, epoch, tid);
        s->req.emplace(p.request(k, epoch, tid));
        sent.push_back(std::move(s));
      } else if (what < 90 && !sent.empty()) {
        auto& s = *sent[sent.size() - 1 - rng() % std::min<size_t>(sent.size(), 12)];
        auto m = msg();
        // A scrub map comes with the replica's own epoch: any since.
        const epoch_t e = s.tid ? s.epoch + rng() % (epoch - s.epoch + 1) : s.epoch;
        const bool want = s.open;
        EXPECT_EQ(p.deliver(s.key, e, s.tid, m), want);
        if (want) {
          EXPECT_EQ(co_await s.req->reply(), m);
          s.open = false;
        }
        ++(want ? taken : dropped);
      } else if (what < 95 && !sent.empty()) {
        auto& s = *sent[rng() % sent.size()];
        s.req.reset();
        s.open = false;
      } else if (what >= 95) {
        ++epoch;
        p.cancel_all();
        for (auto& s : sent) s->open = false;
      }
      size_t open = 0;
      for (auto& s : sent) open += s->open;
      EXPECT_EQ(p.size(), open);
      if (sent.size() > 200) sent.erase(sent.begin(), sent.begin() + 100);
    }
    EXPECT_GT(taken, 1000);
    EXPECT_GT(dropped, 1000);
    co_await settle(r);
  });
}

}  // namespace
