// What a commit waited for, in its record (store/commit_track.h) and in the store's counts (#104).
#include <gtest/gtest.h>
#include <signal.h>
#include <sys/resource.h>
#include <unistd.h>

#include <random>

#include "rt/io_faults.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

namespace nvosd {
namespace {

using namespace std::chrono_literals;
using store::CommitTrack;
using store::Store;
using store::StoreOptions;
using store::Txn;

hobject_t obj(const std::string& name) {
  hobject_t o(object_t(name), "", CEPH_NOSNAP, 0, 1, "");
  o.set_hash(ceph_str_hash_rjenkins(name.data(), name.size()));
  return o;
}
ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}

class CommitTrackTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-track-XXXXXX";
    const int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    close(fd);
    path = p;
    opts.idle_ckpt_ms = 0;
    opts.hold_ckpt = [this] { return hold; };
  }
  void TearDown() override {
    rt::g_io_faults.clear();
    unlink(path.c_str());
  }
  template <typename F>
  void run(F&& f) {
    rt::Reactor r;
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await f();
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }
  rt::Task<std::unique_ptr<Store>> make(uint64_t mib) {
    EXPECT_EQ(co_await Store::mkfs(path, mib << 20, opts), 0);
    co_return co_await open();
  }
  rt::Task<std::unique_ptr<Store>> open() {
    std::string err;
    auto s = co_await Store::open(path, opts, &err);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  struct Done {
    int rc = 1;  // 1: it still waits
    std::shared_ptr<CommitTrack> t = std::make_shared<CommitTrack>();
  };
  static rt::Task<Done> commit(Store& s, Txn txn) {
    Done d;
    txn.track = d.t;
    d.rc = co_await s.commit(std::move(txn));
    co_return d;
  }
  // Goes on by itself: *d has the result, and the record from the start.
  static void start(Store& s, Txn txn, Done* d, rt::WaitGroup* wg) {
    txn.track = d->t;
    wg->add();
    rt::spawn_fn([&s, d, wg, txn = std::make_shared<Txn>(std::move(txn))]() -> rt::Task<void> {
      d->rc = co_await s.commit(std::move(*txn));
      wg->done();
    });
  }
  static Txn write(const std::string& name, uint64_t bytes, uint64_t off = 0) {
    Txn t;
    t.write(obj(name), off, bl(std::string(bytes, 'w')));
    return t;
  }
  static Txn omap(const std::string& name, uint64_t bytes) {
    Txn t;
    t.omap_setkeys(obj(name), {{"k", bl(std::string(bytes, 'o'))}});
    return t;
  }
  static rt::Task<void> pause(std::chrono::milliseconds ms) { co_await rt::Reactor::current().sleep_for(ms); }
  static rt::Task<bool> until(std::function<bool()> ok) {
    for (int i = 0; i < 5000 && !ok(); ++i) co_await rt::Reactor::current().sleep_for(1ms);
    co_return ok();
  }
  // Only these causes. After a checkpoint the pages that it wrote may have to be read: that is no fault then.
  enum After { kNothing, kCheckpoint };
  static void expect_causes(const CommitTrack& t, std::set<CommitTrack::Cause> want, After after = kNothing) {
    for (int c = 0; c < CommitTrack::kCauses; ++c) {
      const auto cause = CommitTrack::Cause(c);
      const auto& w = t.waits[c];
      if (cause != CommitTrack::kIndex || after == kNothing) {
        EXPECT_EQ(t.waited(cause), want.count(cause) > 0) << CommitTrack::name(cause) << ": " << w.n;
      }
      EXPECT_EQ(w.from == CommitTrack::Time{}, w.n == 0) << CommitTrack::name(cause);
    }
  }
  static void expect_order(const CommitTrack& t) {
    EXPECT_NE(t.began, CommitTrack::Time{});
    EXPECT_LE(t.began, t.applied);
    EXPECT_LE(t.applied, t.written);
    EXPECT_LE(t.written, t.durable);
  }
  // Commits until one waits, which is in the result.
  rt::Task<Done*> until_one_waits(Store& s, std::vector<std::unique_ptr<Done>>* all, rt::WaitGroup* wg,
                                  std::function<Txn(int)> next) {
    for (int i = 0; i < 3000; ++i) {
      all->push_back(std::make_unique<Done>());
      Done* d = all->back().get();
      start(s, next(i), d, wg);
      for (int k = 0; k < 200 && d->rc == 1 && !s.stats().waiting; ++k) co_await rt::Reactor::current().sleep_for(50us);
      if (s.stats().waiting) co_return d;
      EXPECT_TRUE(d->rc == 0 || d->rc == 1) << d->rc;
    }
    ADD_FAILURE() << "none had to wait";
    co_return nullptr;
  }

  std::string path;
  bool hold = false;  // a checkpoint that has begun does not go on
  StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
};

TEST_F(CommitTrackTest, NothingToWaitFor) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(64);
    for (const uint64_t bytes : {0, 1, 4095, 4096, 4097, 1 << 20}) {
      const Done d = co_await commit(*s, write("a", bytes));
      EXPECT_EQ(d.rc, 0);
      expect_causes(*d.t, {});
      expect_order(*d.t);
      EXPECT_EQ(d.t->split + d.t->pieces, 0u);
      EXPECT_FALSE(d.t->clones);
      EXPECT_FALSE(d.t->beside_ckpt);
    }
    EXPECT_EQ(co_await s->commit(write("b", 4096)), 0);  // nobody asks
    const auto st = s->stats();
    EXPECT_EQ(st.commits, 7u);
    EXPECT_EQ(st.commits_beside_ckpt + st.clone_commits + st.turn_waits + st.index_waits + st.log_waits + st.memory_waits + st.room_waits, 0u);
    EXPECT_EQ(st.turn_wait_us + st.index_wait_us + st.log_wait_us + st.memory_wait_us + st.room_wait_us, 0u);
    co_await s->close();
  });
}

// The log is full, and a checkpoint does not go on. The next one waits for its turn only.
TEST_F(CommitTrackTest, LogWait) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    hold = true;
    std::vector<std::unique_ptr<Done>> all;
    rt::WaitGroup wg;
    Done behind;
    Done* d = co_await until_one_waits(*s, &all, &wg, [](int) { return omap("o", 100000); });
    if (!d) co_return;
    start(*s, write("behind", 4096), &behind, &wg);
    co_await pause(30ms);
    // It can be seen while it waits: since when, and that it is not over.
    expect_causes(*d->t, {CommitTrack::kLog});
    EXPECT_EQ(d->t->waits[CommitTrack::kLog].ns, 0u);
    EXPECT_EQ(d->t->applied, CommitTrack::Time{});
    EXPECT_EQ(s->stats().log_wait_us, 0u);
    hold = false;
    co_await wg.wait();
    EXPECT_EQ(d->rc, 0);
    EXPECT_EQ(behind.rc, 0);
    expect_causes(*d->t, {CommitTrack::kLog}, kCheckpoint);
    expect_causes(*behind.t, {CommitTrack::kTurn}, kCheckpoint);
    expect_order(*d->t);
    expect_order(*behind.t);
    EXPECT_GE(d->t->waits[CommitTrack::kLog].ns, 30000000u);
    EXPECT_GE(behind.t->waits[CommitTrack::kTurn].ns, 29000000u);
    EXPECT_LE(behind.t->waits[CommitTrack::kTurn].ns, uint64_t((behind.t->durable - behind.t->began) / 1ns));
    const auto st = s->stats();
    EXPECT_EQ(st.log_waits, 1u);
    EXPECT_EQ(st.log_wait_us, d->t->waits[CommitTrack::kLog].ns / 1000);
    EXPECT_EQ(st.memory_waits + st.memory_wait_us, 0u);
    EXPECT_EQ(st.turn_waits, 1u);
    EXPECT_EQ(st.turn_wait_us, behind.t->waits[CommitTrack::kTurn].ns / 1000);
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, MemoryWait) {
  opts.log_size = 64 << 20;
  opts.index_memory = 4 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256);
    hold = true;
    std::vector<std::unique_ptr<Done>> all;
    rt::WaitGroup wg;
    Done* d = co_await until_one_waits(*s, &all, &wg, [](int i) { return omap("o" + std::to_string(i), 50000); });
    if (!d) co_return;
    co_await pause(20ms);
    hold = false;
    co_await wg.wait();
    EXPECT_EQ(d->rc, 0);
    EXPECT_TRUE(d->t->waited(CommitTrack::kMemory));
    EXPECT_FALSE(d->t->waited(CommitTrack::kLog));
    EXPECT_GE(d->t->waits[CommitTrack::kMemory].ns, 20000000u);
    const auto st = s->stats();
    EXPECT_GE(st.memory_waits, 1u);
    EXPECT_EQ(st.log_waits, 0u);
    EXPECT_GE(st.memory_wait_us, 20000u);
    EXPECT_EQ(st.log_wait_us, st.memory_wait_us);  // it has both
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, SpaceWaitAndRefused) {
  opts.log_size = 64 << 20;
  opts.ckpt_at = 0.95;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    EXPECT_EQ((co_await commit(*s, write("a", 30 << 20))).rc, 0);
    co_await s->checkpoint();
    // More than the store has: refused at once, it did not wait and got nowhere.
    const Done much = co_await commit(*s, write("much", 200 << 20));
    EXPECT_EQ(much.rc, -ENOSPC);
    expect_causes(*much.t, {}, kCheckpoint);
    EXPECT_NE(much.t->began, CommitTrack::Time{});
    EXPECT_EQ(much.t->applied, CommitTrack::Time{});
    EXPECT_EQ(much.t->durable, CommitTrack::Time{});
    const uint64_t commits = s->stats().commits;
    Txn t;
    t.remove(obj("a"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);  // free after the next checkpoint
    EXPECT_EQ(s->stats().commits, commits + 1);
    hold = true;
    Done first, second;
    rt::WaitGroup wg;
    start(*s, write("b", 45 << 20), &first, &wg);
    start(*s, write("c", 1 << 20), &second, &wg);
    co_await pause(30ms);
    EXPECT_TRUE(first.t->waited(CommitTrack::kSpace));
    EXPECT_EQ(first.t->waits[CommitTrack::kSpace].ns, 0u);
    hold = false;
    co_await wg.wait();
    EXPECT_EQ(first.rc, 0);
    EXPECT_EQ(second.rc, 0);
    EXPECT_GE(first.t->waits[CommitTrack::kSpace].ns, 29000000u);
    EXPECT_TRUE(second.t->waited(CommitTrack::kTurn));
    EXPECT_FALSE(second.t->waited(CommitTrack::kSpace));
    EXPECT_EQ(s->stats().room_waits, 1u);
    EXPECT_EQ(s->stats().space_waits, 1u);
    EXPECT_EQ(s->stats().space_wait_us, first.t->waits[CommitTrack::kSpace].ns / 1000);
    EXPECT_EQ(s->stats().room_wait_us, first.t->waits[CommitTrack::kSpace].ns / 1000);
    co_await s->close();
    const Done late = co_await commit(*s, write("late", 1));
    EXPECT_EQ(late.rc, -ESHUTDOWN);
    EXPECT_EQ(late.t->began, CommitTrack::Time{});
  });
}

// The room is waited for before the commit: that is counted, but not as a commit's.
TEST_F(CommitTrackTest, AdmitWaitsFirst) {
  opts.log_size = 64 << 20;
  opts.ckpt_at = 0.95;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    EXPECT_EQ(co_await s->commit(write("a", 30 << 20)), 0);
    co_await s->checkpoint();
    Txn t;
    t.remove(obj("a"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    hold = true;
    store::Need need;
    need.blocks = (45 << 20) / 4096;
    need.keys = 1;
    int rc = 1;
    rt::WaitGroup wg;
    wg.add();
    rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await s->admit(need); wg.done(); });
    co_await pause(20ms);
    hold = false;
    co_await wg.wait();
    EXPECT_EQ(rc, 0);
    const Done d = co_await commit(*s, write("b", 45 << 20));
    EXPECT_EQ(d.rc, 0);
    expect_causes(*d.t, {}, kCheckpoint);
    const auto st = s->stats();
    EXPECT_EQ(st.room_waits, 1u);
    EXPECT_GE(st.room_wait_us, 19000u);
    EXPECT_EQ(st.space_waits + st.space_wait_us, 0u);
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, TooLarge) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(64);
    Txn t = omap("a", s->max_record());
    t.write(obj("b"), 0, bl(std::string(8192, 'b')));
    const Done d = co_await commit(*s, std::move(t));
    EXPECT_EQ(d.rc, -E2BIG);
    expect_causes(*d.t, {});
    EXPECT_NE(d.t->began, CommitTrack::Time{});
    EXPECT_EQ(d.t->applied, CommitTrack::Time{});
    EXPECT_EQ(d.t->commits, 0u);
    EXPECT_EQ(s->stats().commits, 0u);
    co_await s->close();
  });
}

// The store closes, or goes away, while one waits for the log and another behind it.
TEST_F(CommitTrackTest, StoreEndsWhileTheyWait) {
  for (const bool close : {true, false}) {
    SCOPED_TRACE(close);
    hold = false;
    run([&]() -> rt::Task<void> {
      auto s = co_await make(128);
      hold = true;
      std::vector<std::unique_ptr<Done>> all;
      rt::WaitGroup wg;
      Done behind;
      Done* d = co_await until_one_waits(*s, &all, &wg, [](int) { return omap("o", 100000); });
      if (!d) co_return;
      start(*s, write("behind", 4096), &behind, &wg);
      co_await pause(10ms);
      if (close) {
        wg.add();
        rt::spawn_fn([&]() -> rt::Task<void> { co_await s->close(); wg.done(); });
        co_await pause(10ms);
        EXPECT_EQ(d->rc, 1);
        hold = false;
      } else {
        s.reset();
      }
      co_await wg.wait();
      EXPECT_EQ(d->rc, close ? 0 : -EIO);
      EXPECT_EQ(behind.rc, close ? 0 : -EIO);
      EXPECT_GE(d->t->waits[CommitTrack::kLog].ns, 9000000u);
      EXPECT_GE(behind.t->waits[CommitTrack::kTurn].ns, 9000000u);
      for (auto* x : {d->t.get(), behind.t.get()}) {
        if (close) {
          expect_order(*x);
          EXPECT_NE(x->durable, CommitTrack::Time{});
        } else {
          EXPECT_EQ(x->applied, CommitTrack::Time{});
          EXPECT_EQ(x->durable, CommitTrack::Time{});
        }
      }
    });
  }
}

// One that waits for space and is refused after it: the wait is there, all the same.
TEST_F(CommitTrackTest, RefusedAfterAWait) {
  opts.log_size = 64 << 20;
  opts.ckpt_at = 0.95;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    EXPECT_EQ(co_await s->commit(write("a", 10 << 20)), 0);
    co_await s->checkpoint();
    Txn t;
    t.remove(obj("a"));
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    hold = true;
    Done d;
    rt::WaitGroup wg;
    start(*s, write("b", 200 << 20), &d, &wg);
    co_await pause(10ms);
    hold = false;
    co_await wg.wait();
    EXPECT_EQ(d.rc, -ENOSPC);
    EXPECT_GE(d.t->waits[CommitTrack::kSpace].ns, 9000000u);
    EXPECT_EQ(d.t->applied, CommitTrack::Time{});
    EXPECT_EQ(s->stats().room_wait_us, d.t->waits[CommitTrack::kSpace].ns / 1000);
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, Split) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(64);
    const uint64_t blocks = s->stats().data_bytes_total / 4096;
    for (uint64_t i = 0; i < blocks;) {
      Txn t;
      for (int k = 0, n = i < blocks * 3 / 4 ? 256 : 8; k < n && i < blocks; ++k, ++i)
        t.write(obj("f" + std::to_string(i)), 0, bl(std::string(4096, 'x')));
      if (co_await s->commit(std::move(t)) < 0) break;  // full
    }
    for (uint64_t i = 0; i < blocks; i += 32) {
      Txn t;
      for (uint64_t k = i; k < std::min(blocks, i + 32); k += 2) t.remove(obj("f" + std::to_string(k)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->checkpoint();
    const uint64_t before = s->stats().split_writes;
    const Done one = co_await commit(*s, write("big", 1 << 20));
    EXPECT_EQ(one.rc, 0);
    EXPECT_EQ(one.t->split, 1u);
    auto extents = [&](const char* o) { return s->lookup(obj(o))->extents.size(); };
    EXPECT_GE(extents("big"), 2u);
    EXPECT_EQ(one.t->pieces, extents("big"));
    Txn t = write("big2", 512 << 10);
    t.write(obj("small"), 0, bl(std::string(4096, 's')));  // fits
    t.write(obj("big3"), 0, bl(std::string(512 << 10, 'b')));
    const Done two = co_await commit(*s, std::move(t));
    EXPECT_EQ(two.rc, 0);
    EXPECT_EQ(two.t->split, 2u);
    EXPECT_EQ(extents("small"), 1u);
    EXPECT_EQ(two.t->pieces, extents("big2") + extents("big3"));
    EXPECT_EQ(s->stats().split_writes - before, 3u);
    co_await s->close();
  });
}

// The index is on the disk only: the first look at an object reads it.
TEST_F(CommitTrackTest, IndexMiss) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    for (int i = 0; i < 3000; ++i) {
      Txn t;
      t.setattr(obj("o" + std::to_string(i)), "a", bl(std::string(500, 'a')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    rt::g_io_faults.set(rt::IoKind::kRead, {.what = rt::IoFaults::Fault::kDelay, .times = 1, .delay = 20ms});
    const Done cold = co_await commit(*s, write("o7", 4096));
    rt::g_io_faults.clear();
    EXPECT_EQ(cold.rc, 0);
    expect_causes(*cold.t, {CommitTrack::kIndex});
    EXPECT_GE(cold.t->waits[CommitTrack::kIndex].ns, 19000000u);
    const auto st = s->stats();
    EXPECT_EQ(st.index_waits, cold.t->waits[CommitTrack::kIndex].n);
    EXPECT_GE(st.index_wait_us, 19000u);
    expect_causes(*(co_await commit(*s, write("o7", 4096))).t, {});  // in memory now
    EXPECT_EQ(s->stats().index_waits, st.index_waits);
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, ClonesAndACheckpointBeside) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128);
    EXPECT_EQ(co_await s->commit(write("a", 8192)), 0);
    Txn c;
    c.clone(obj("a"), obj("b"));
    const Done clone = co_await commit(*s, std::move(c));
    EXPECT_EQ(clone.rc, 0);
    EXPECT_TRUE(clone.t->clones);
    EXPECT_FALSE(clone.t->beside_ckpt);
    hold = true;
    rt::WaitGroup ck;
    ck.add();
    rt::spawn_fn([&]() -> rt::Task<void> { co_await s->checkpoint(); ck.done(); });
    co_await pause(10ms);
    const Done beside = co_await commit(*s, write("c", 4096));
    EXPECT_EQ(beside.rc, 0);
    EXPECT_TRUE(beside.t->beside_ckpt);
    EXPECT_FALSE(beside.t->clones);
    expect_causes(*beside.t, {});
    hold = false;
    co_await ck.wait();
    EXPECT_FALSE((co_await commit(*s, write("c", 4096))).t->beside_ckpt);
    EXPECT_EQ(s->stats().clone_commits, 1u);
    EXPECT_EQ(s->stats().commits_beside_ckpt, 1u);
    Txn none;
    none.clone(obj("nothing"), obj("d"));
    const Done refused = co_await commit(*s, std::move(none));
    EXPECT_EQ(refused.rc, -ENOENT);
    EXPECT_EQ(refused.t->applied, CommitTrack::Time{});
    EXPECT_EQ(s->stats().clone_commits, 1u);
    co_await s->close();
  });
}

// The disk is slow: that is not one of the waits, and is seen from applied to written.
TEST_F(CommitTrackTest, SlowDisk) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(64);
    rt::g_io_faults.set(rt::IoKind::kWrite, {.what = rt::IoFaults::Fault::kDelay, .delay = 20ms});
    Done d[3];
    rt::WaitGroup wg;
    for (auto& x : d) start(*s, write("a", 4096), &x, &wg);  // one log record
    co_await wg.wait();
    rt::g_io_faults.clear();
    for (auto& x : d) {
      EXPECT_EQ(x.rc, 0);
      expect_order(*x.t);
      EXPECT_GE(x.t->written - x.t->applied, 19ms);
      EXPECT_EQ(x.t->written, d[0].t->written);
    }
    co_await s->close();
  });
}

TEST_F(CommitTrackTest, FailedWrite) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(64);
    Done d;
    {
      rlimit old;
      const auto sig = signal(SIGXFSZ, SIG_IGN);
      getrlimit(RLIMIT_FSIZE, &old);
      const rlimit none{0, old.rlim_max};
      setrlimit(RLIMIT_FSIZE, &none);
      d = co_await commit(*s, write("a", 4096));
      setrlimit(RLIMIT_FSIZE, &old);
      signal(SIGXFSZ, sig);
    }
    EXPECT_EQ(d.rc, -EIO);
    EXPECT_NE(d.t->applied, CommitTrack::Time{});
    EXPECT_EQ(d.t->written, CommitTrack::Time{});
    EXPECT_EQ(d.t->durable, CommitTrack::Time{});
    const Done after = co_await commit(*s, write("b", 1));
    EXPECT_EQ(after.rc, -EIO);
    EXPECT_EQ(after.t->applied, CommitTrack::Time{});
    co_await s->close();
  });
}

// All kinds of commits at once, on a store that is short of everything: the counts are the sums of the records.
TEST_F(CommitTrackTest, CountsAreTheSumOfTheRecords) {
  for (const uint32_t seed : {1, 2, 3}) {
    SCOPED_TRACE(seed);
    opts.index_memory = 2 << 20;
    run([&]() -> rt::Task<void> {
      auto s = co_await make(96);
      std::mt19937 rng(seed);
      std::vector<std::unique_ptr<Done>> all;
      rt::WaitGroup wg;
      int running = 0;
      for (int i = 0; i < 3000; ++i) {
        const std::string name = "o" + std::to_string(rng() % 400), other = "o" + std::to_string(rng() % 400);
        Txn t;
        switch (rng() % 8) {
          case 0: t = omap(name, 1 + rng() % 60000); break;
          case 1: t.touch(obj(name)); t.clone(obj(name), obj(other + "c")); break;
          case 2: t.remove(obj(name)); break;
          case 3: t = write(name, 1 + rng() % (1 << 20)); break;
          default: t = write(name, 4096, 4096 * (rng() % 64)); break;
        }
        all.push_back(std::make_unique<Done>());
        Done* d = all.back().get();
        t.track = d->t;
        wg.add();
        ++running;
        rt::spawn_fn([&, d, t = std::make_shared<Txn>(std::move(t))]() -> rt::Task<void> {
          d->rc = co_await s->commit(std::move(*t));
          --running;
          wg.done();
        });
        if (rng() % 20 == 0) {  // as the OSD does before a large write
          wg.add();
          rt::spawn_fn([&]() -> rt::Task<void> {
            store::Need n;
            n.blocks = 1024;
            n.keys = 1;
            const int rc = co_await s->admit(n);
            EXPECT_TRUE(rc == 0 || rc == -ENOSPC) << rc;
            wg.done();
          });
        }
        if (rng() % 200 == 0) rt::spawn_fn([&]() -> rt::Task<void> { wg.add(); co_await s->checkpoint(); wg.done(); });
        while (running >= 32) co_await rt::Reactor::current().sleep_for(20us);
      }
      co_await wg.wait();
      const auto st = s->stats();
      uint64_t applied = 0, beside = 0, clones = 0, split = 0, n[CommitTrack::kCauses] = {}, us[CommitTrack::kCauses] = {};
      for (auto& d : all) {
        const CommitTrack& t = *d->t;
        EXPECT_TRUE(d->rc == 0 || d->rc == -ENOSPC) << d->rc;
        EXPECT_EQ(d->rc == 0, t.applied != CommitTrack::Time{});
        if (d->rc == 0) expect_order(t);
        applied += d->rc == 0;
        beside += t.beside_ckpt;
        clones += t.clones;
        split += t.split;
        EXPECT_GE(t.pieces, 2 * t.split);
        for (int c = 0; c < CommitTrack::kCauses; ++c) {
          n[c] += t.waits[c].n;
          us[c] += t.waits[c].ns / 1000;
        }
      }
      EXPECT_EQ(st.commits, applied);
      EXPECT_EQ(st.commits_beside_ckpt, beside);
      EXPECT_EQ(st.clone_commits, clones);
      EXPECT_EQ(st.split_writes, split);
      const uint64_t counts[] = {st.turn_waits, st.index_waits, st.space_waits, st.log_waits, st.memory_waits};
      const uint64_t times[] = {st.turn_wait_us, st.index_wait_us, st.space_wait_us, st.log_wait_us - st.memory_wait_us, st.memory_wait_us};
      for (int c = 0; c < CommitTrack::kCauses; ++c) {
        const char* what = CommitTrack::name(CommitTrack::Cause(c));
        EXPECT_EQ(counts[c], n[c]) << what;
        EXPECT_LE(times[c], us[c]) << what;  // (each wait is rounded down there)
        EXPECT_GE(times[c] + n[c], us[c]) << what;
        std::cerr << what << " " << n[c] << ", " << us[c] / 1000 << " ms; ";
      }
      std::cerr << applied << " applied, " << beside << " beside a checkpoint, " << split << " split\n";
      EXPECT_GT(st.room_waits, st.space_waits) << "admit() never waited";
      EXPECT_GT(beside, 0u);
      EXPECT_LT(beside, applied);
      EXPECT_GT(n[CommitTrack::kTurn], 0u);
      EXPECT_GT(n[CommitTrack::kLog] + n[CommitTrack::kMemory], 0u);
      auto r = co_await s->fsck(true);
      EXPECT_EQ(r.errors, r.orphans);
      co_await s->close();
    });
  }
}

}  // namespace
}  // namespace nvosd
