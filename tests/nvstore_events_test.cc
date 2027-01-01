// The store's part of an op in ceph-osd's own op tracker (nvstore/op_events.h, #104): with a real tracker and a
// real store, but not in ceph-osd: NvStore itself is built in a Ceph tree of its own.
#include <gtest/gtest.h>

#include <functional>
#include <sstream>
#include <thread>

#include "common/JSONFormatter.h"
#include "common/ceph_context.h"
#include "nvstore/op_events.h"
#include "rt/reactor.h"
#include "store/store.h"
#include "temp_file.h"

using namespace std::chrono_literals;
using namespace nvosd;
using store::CommitTrack;
using store::Store;
using store::Txn;
using Texts = std::vector<std::string>;

namespace {

struct Came {  // stands for Ceph's message
  utime_t now = ceph_clock_now();
  utime_t get_recv_stamp() const { return now; }
  utime_t get_throttle_stamp() const { return now; }
  utime_t get_recv_complete_stamp() const { return now; }
  utime_t get_dispatch_stamp() const { return now; }
  bool is_continuous() const { return false; }
};
struct Op : TrackedOp {
  using Ref = boost::intrusive_ptr<Op>;
  Op(const Came* m, OpTracker* t) : TrackedOp(t, m->now) {}
  void _dump_op_descriptor(std::ostream& s) const override { s << "a write"; }
  void _dump(ceph::Formatter* f) const override {
    for (auto& t : ours()) f->dump_string("event", t);
  }
  Texts ours() const {
    std::lock_guard l(lock);
    Texts out;
    for (auto& e : events)
      if (e.str.starts_with("nvstore: ")) out.push_back(e.str.substr(9));
    return out;
  }
  int refs() const { return nref; }
  // ceph-osd shows how long after the one in front of it each was, by a subtraction that knows no sign.
  void in_order() const {
    std::lock_guard l(lock);
    for (size_t i = 1; i < events.size(); ++i) EXPECT_GE(events[i].stamp, events[i - 1].stamp) << events[i].str;
  }
};

class NvStoreEvents : public ::testing::Test {
 protected:
  void SetUp() override {
    tracker.set_history_size_and_duration(20, 600);
    op = tracker.create_request<Op>(&came);
  }
  void TearDown() override {
    op.reset();
    tracker.on_shutdown();
  }
  std::string dump(std::function<bool(ceph::Formatter*)> f) {
    ceph::JSONFormatter j;
    f(&j);
    std::ostringstream s;
    j.flush(s);
    return s.str();
  }
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  OpTracker tracker{cct.get(), true, 1};
  Came came;
  Op::Ref op;
};

TEST_F(NvStoreEvents, NoOp) {  // of recovery, peering, ...
  TrackedCommit t{*cct, TrackedOpRef()};
  EXPECT_EQ(t.track(), nullptr);
  t.applied();
  t.durable();
  t.failed();
}

TEST_F(NvStoreEvents, WhatItWaitedForIsSaidOnce) {
  TrackedCommit t{*cct, TrackedOpRef(op)};
  EXPECT_EQ(op->ours(), (Texts{"queued"}));
  auto& w = t.track()->waits;
  w[CommitTrack::kLog] = {CommitTrack::Clock::now(), 12345678, 2};
  w[CommitTrack::kIndex] = {CommitTrack::Clock::now(), 1000, 1};
  t.track()->pieces = 3;
  t.applied();
  w[CommitTrack::kLog].ns += 1500000;
  w[CommitTrack::kLog].n = 3;
  t.durable();
  t.durable();  // nothing more
  t.failed();
  EXPECT_EQ(op->ours(), (Texts{"queued", "index_miss, 0.001 ms in 1 wait", "log_wait, 12.346 ms in 2 waits",
                               "no long free run, writes went in 3 pieces", "applied", "log_wait, 1.500 ms in 1 wait",
                               "durable"}));
}

TEST_F(NvStoreEvents, OfTheLongestWaits) {
  TrackedCommit t{*cct, TrackedOpRef(op)};
  for (auto& w : t.track()->waits) w = {CommitTrack::Clock::now(), ~uint64_t(0), ~uint32_t(0)};
  t.failed();
  const Texts all = op->ours();
  ASSERT_EQ(all.size(), 2u + CommitTrack::kCauses);
  for (int c = 0; c < CommitTrack::kCauses; ++c) EXPECT_TRUE(all[1 + c].ends_with(" in 4294967295 waits")) << all[1 + c];
  EXPECT_EQ(all.back(), "failed");
}

// ceph-osd's own command shows them, and the store does not hold the op once it is durable.
TEST_F(NvStoreEvents, OfARealCommit) {
  TempFile file;
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
  rt::Reactor r(rt::ReactorOptions{});
  bool done = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    EXPECT_EQ(co_await Store::mkfs(file.path(), 64 << 20, opts), 0);
    std::string err;
    auto s = co_await Store::open(file.path(), opts, &err);
    EXPECT_TRUE(s) << err;
    if (!s) co_return;
    const ghobject_t o(hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, 1, "")), copy(hobject_t(object_t("o"), "", 1, 0, 1, ""));
    for (const bool fits : {true, false}) {
      if (!op) op = tracker.create_request<Op>(&came);
      TrackedCommit t{*cct, TrackedOpRef(op)};
      Txn txn;
      ceph::bufferlist b;
      b.append_zero(fits ? 4096 : 128 << 20);
      txn.write(o, 0, b);
      txn.clone(o, copy);
      txn.track = t.track();
      txn.on_applied = [&] { t.applied(); };
      const int rc = co_await s->commit(std::move(txn));
      EXPECT_EQ(rc == 0, fits) << rc;
      rc == 0 ? t.durable() : t.failed();
      const Texts all = op->ours();
      EXPECT_EQ(all.front(), "queued");
      EXPECT_EQ(all.back(), fits ? "durable" : "failed");
      EXPECT_EQ(std::count(all.begin(), all.end(), "applied"), fits ? 1 : 0);
      EXPECT_EQ(std::count(all.begin(), all.end(), "clone"), fits ? 1 : 0);
      EXPECT_EQ(std::count_if(all.begin(), all.end(), [](auto& e) { return e.starts_with("written, "); }), fits ? 1 : 0);
      op->in_order();
      op.reset();
      const std::string now = dump([&](auto* f) { return tracker.dump_ops_in_flight(f); });
      EXPECT_NE(now.find("\"num_ops\":0"), std::string::npos) << now;
    }
    co_await s->close();
    done = true;
  });
  r.run();
  EXPECT_TRUE(done);
  std::string past;
  for (int i = 0; i < 500 && past.find("nvstore: failed") == past.npos && past.find("\"failed\"") == past.npos; ++i) {
    std::this_thread::sleep_for(10ms);  // (a thread of the tracker's puts them into the history)
    past = dump([&](auto* f) { return tracker.dump_historic_ops(f, false); });
  }
  EXPECT_NE(past.find("\"durable\""), std::string::npos) << past;
  EXPECT_NE(past.find("\"failed\""), std::string::npos) << past;
}

// ceph-osd makes its ops then, too, and gives them to the store.
TEST_F(NvStoreEvents, TrackerOff) {
  op.reset();
  cct->_conf.set_val_or_die("osd_enable_op_tracker", "false");
  tracker.set_tracking(false);  // (as ceph-osd does when it hears of the option)
  op = tracker.create_request<Op>(&came);
  TrackedCommit t{*cct, TrackedOpRef(op)};
  EXPECT_EQ(t.track(), nullptr);
  EXPECT_EQ(op->refs(), 1);  // not held
  t.applied();
  t.durable();
  EXPECT_TRUE(op->ours().empty());
  // On again: the next one is recorded.
  cct->_conf.set_val_or_die("osd_enable_op_tracker", "true");
  tracker.set_tracking(true);
  op = tracker.create_request<Op>(&came);
  TrackedCommit next{*cct, TrackedOpRef(op)};
  EXPECT_NE(next.track(), nullptr);
  // Off while it is under way: it ends as it began.
  cct->_conf.set_val_or_die("osd_enable_op_tracker", "false");
  next.applied();
  next.durable();
  EXPECT_EQ(op->ours(), (Texts{"queued", "applied", "durable"}));
}

TEST_F(NvStoreEvents, TagsAndWhenItWasWritten) {
  TrackedCommit t{*cct, TrackedOpRef(op)};
  t.applied();
  t.track()->clones = t.track()->beside_ckpt = true;  // (known only after that)
  t.track()->written = CommitTrack::Clock::now();
  std::this_thread::sleep_for(20ms);
  op->mark_event("sub_op_commit_rec");  // ceph-osd: a replica was faster than our flush
  std::this_thread::sleep_for(20ms);
  t.durable();
  const Texts all = op->ours();
  ASSERT_EQ(all.size(), 6u);
  double ms = 0;
  char end = 0;
  EXPECT_EQ(sscanf(all[2].c_str(), "written, %lf ms before durabl%c", &ms, &end), 2) << all[2];
  EXPECT_EQ(end, 'e');
  EXPECT_GE(ms, 40);
  EXPECT_LT(ms, 5000);
  EXPECT_EQ(all, (Texts{"queued", "applied", all[2], "clone", "ckpt_running", "durable"}));
  op->in_order();
}

}  // namespace
