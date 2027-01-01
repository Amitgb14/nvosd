// Transactions too large for one record of the store's log (store/staged.h),
// as peering makes them of a PG's log; and the order of a PG's transactions
// while one runs (osd/pg_commits.h).
#include <gtest/gtest.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>
#include <numeric>
#include <random>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/PGLog.h"
#include "osd/peer_room.h"
#include "osd/pg_commits.h"
#include "osd/room_line.h"
#include "osd/short_note.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"
#include "store/staged.h"
#include "temp_file.h"

using namespace nvosd;
using store::Staged;
using store::Store;
using store::Txn;
using Omap = std::map<std::string, std::string>;

namespace {

const spg_t kPg(pg_t(3, 1));
const ghobject_t kMeta = kPg.make_pgmeta_oid();
const coll_t kColl(kPg);
const std::string kGuard(infover_key);

ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
  return b;
}
hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 3, 1, ""); }
std::string long_name(int i, size_t len = 2048) {
  std::string n = std::to_string(i) + "_";
  return n + std::string(len - n.size(), 'n');
}

class StagedTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_FALSE(path.empty());
  }
  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      co_await f();
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }
  rt::Task<std::unique_ptr<Store>> open() {
    std::string err;
    auto s = co_await Store::open(path, opts, &err);
    EXPECT_TRUE(s) << err;
    co_return s;
  }
  rt::Task<std::unique_ptr<Store>> make(uint64_t size) {
    EXPECT_EQ(co_await Store::mkfs(path, size, opts), 0);
    auto s = co_await open();
    Txn t;
    t.create_collection(kColl, 2);
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    co_return s;
  }
  static Omap omap(Store& s, const ghobject_t& o) {
    Omap out;
    if (auto on = s.lookup(o))
      for (auto& [k, v] : s.omap_all(*on)) out[k] = v.to_str();
    return out;
  }
  // Objects outside the PG: what commit_staged() must not leave.
  static int leftovers(Store& s) {
    hobject_t next;
    return int(s.list_range(hobject_t(object_t(), "", 0, 0, INT64_MIN, ""),
                            hobject_t(object_t(), "", 0, 0, 0, ""), 100, &next).size());
  }
  static rt::Task<void> sound(Store& s) {
    auto r = co_await s.fsck(true);
    EXPECT_EQ(r.errors, 0u);
    for (auto& p : r.problems) ADD_FAILURE() << p;
  }

  // What peering writes when it rewrites a PG's log: as PG::prepare_write.
  Txn log_txn(int entries, int dups, int missing, const std::string& info, int first = 1,
              const ghobject_t& meta = kMeta, size_t names = 2048) {
    PGLog::IndexedLog log;
    pg_missing_tracker_t miss;
    for (int i = first; i < first + entries; ++i) {
      const hobject_t o = obj(long_name(i, names));
      log.add(pg_log_entry_t(pg_log_entry_t::MODIFY, o, eversion_t(5, i), eversion_t(4, i), i,
                             osd_reqid_t(entity_name_t::CLIENT(1), 0, i), utime_t(), 0));
      if (i - first < missing) miss.add(o, eversion_t(5, i), eversion_t(4, i), false);
    }
    for (int i = 0; i < dups; ++i)
      log.dups.push_back(pg_log_dup_t(eversion_t(3, i + 1), i, osd_reqid_t(entity_name_t::CLIENT(2), 0, i), 0));
    ObjectStore::Transaction t;
    std::map<std::string, ceph::bufferlist> km;
    bool deletes = false;
    const NoDoutPrefix dpp(cct.get(), ceph_subsys_osd);
    PGLog::write_log_and_missing(t, &km, log, kColl, meta, miss, false, &deletes, &dpp);
    km[std::string(info_key)] = bl(info);
    km[kGuard] = bl("v" + info);
    t.omap_setkeys(kColl, meta, km);
    Txn out;
    std::string err;
    EXPECT_EQ(store::from_ceph(t, &out, &err), 0) << err;
    return out;
  }
  static Staged staged() { return {kMeta, kGuard}; }

  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  TempFile file;
  const std::string path = file.path();
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20};
};

// The bug: the most entries, dups and the longest names of the default options,
// all missing, on the smallest log. In one transaction the store refuses it,
// which stopped the OSD, at each start again.
TEST_F(StagedTest, WholePgLogOnTheSmallestLog) {
  opts.log_size = 64 << 20;
  Omap want;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(512 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
    const Omap old = omap(*s, kMeta);
    EXPECT_EQ(co_await s->commit(log_txn(10000, 3000, 10000, "new", 1000)), -E2BIG);
    EXPECT_TRUE(omap(*s, kMeta) == old);
    Txn t = log_txn(10000, 3000, 10000, "new", 1000);
    EXPECT_TRUE(store::too_large(*s, t));
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), staged()), 0);
    want = omap(*s, kMeta);
    EXPECT_EQ(want.size(), 10000u + 3000 + 10000 + 5 + 2);  // (the old missing set is not touched)
    EXPECT_EQ(want.at(std::string(info_key)), "new");
    EXPECT_EQ(leftovers(*s), 0);
  });  // no close: a crash
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await store::recover_staged(*s), 0);
    EXPECT_TRUE(omap(*s, kMeta) == want);
    co_await sound(*s);
    co_await s->close();
  });
}

// A crash after each of its transactions: the log is the old one or the new
// one, with the info and the objects that belong to it, never a mixture. Seen
// without recover_staged(), as an older build sees it, a log whose divergent
// objects are not all gone is not taken for complete.
// (Removals, and the store's MiB: when space is short they always come after the
// switch, and all goes in smaller steps.)
class StagedCrashTest : public StagedTest, public ::testing::WithParamInterface<std::pair<int, uint64_t>> {};
TEST_P(StagedCrashTest, AtEachStep) {
  const auto [removals, mib] = GetParam();
  const bool tight = mib < 200;
  const TempFile old;
  Omap before, after;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(mib << 20);
    EXPECT_EQ(co_await s->commit(log_txn(200, 50, 20, "old")), 0);
    for (int i = 0; i < removals;) {
      Txn t;
      for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    Txn w;
    w.write(obj("w"), 0, bl("old"));
    EXPECT_EQ(co_await s->commit(std::move(w)), 0);
    before = omap(*s, kMeta);
    co_await s->close();
  });
  std::filesystem::copy_file(path, old.path(), std::filesystem::copy_options::overwrite_existing);
  auto change = [&] {
    Txn t = log_txn(1500, 300, 300, "new", 100);
    for (int i = 0; i < removals; ++i) t.remove(obj("d" + long_name(i)));
    t.write(obj("w"), 0, bl("new"));  // a write whose log entry it is
    return t;
  };
  int steps = 0, switched = 0, listed = 0;
  for (bool ended = false; !ended; ++steps) {
    std::filesystem::copy_file(old.path(), path, std::filesystem::copy_options::overwrite_existing);
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      int left = steps;
      Staged how = staged();
      how.after_commit = [&] { return left-- > 0; };
      const int r = co_await store::commit_staged(*s, change(), how);
      ended = r == 0;
      EXPECT_TRUE(r == 0 || r == -ECANCELED) << r;
    });  // a crash
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      auto objects = [&] {
        int n = 0;
        for (int i = 0; i < removals; ++i) n += s->lookup(obj("d" + long_name(i))) != nullptr;
        return n;
      };
      Omap raw = omap(*s, kMeta);
      EXPECT_TRUE(steps > 0 || raw == before);
      const bool fresh = raw.at(std::string(info_key)) == "new";
      ceph::bufferlist w;
      EXPECT_EQ(co_await s->read(obj("w"), 0, 3, &w), 0);
      EXPECT_EQ(w.to_str(), fresh ? "new" : "old") << steps;
      if (!fresh) {
        EXPECT_TRUE(raw == before) << steps;
        EXPECT_EQ(objects(), removals);
        EXPECT_EQ(switched, 0) << "the old log after the new one";
      } else if (!raw.count(kGuard)) {
        ++listed;
      } else {
        EXPECT_EQ(objects(), 0) << steps;
      }
      switched += fresh;
      EXPECT_GE(co_await store::recover_staged(*s), 0);
      const Omap now = omap(*s, kMeta);
      if (fresh) {
        if (after.empty()) after = now;
        EXPECT_TRUE(now == after) << steps;
        EXPECT_EQ(now.at(kGuard), "vnew");
        EXPECT_EQ(objects(), 0) << steps;
      } else {
        EXPECT_TRUE(now == before) << steps;
        EXPECT_EQ(objects(), removals);
        // And then it can be done.
        EXPECT_EQ(co_await store::commit_staged(*s, change(), staged()), 0);
        EXPECT_EQ(omap(*s, kMeta).at(std::string(info_key)), "new");
      }
      EXPECT_EQ(leftovers(*s), 0);
      EXPECT_EQ(co_await store::recover_staged(*s), 0);
      co_await sound(*s);
      co_await s->close();
    });
    if (HasFailure()) return;
  }
  EXPECT_GT(steps, 5);
  EXPECT_GT(switched, 0);
  EXPECT_LT(switched, steps);
  if (removals > 1000) EXPECT_GT(listed, 1);  // crashes while it was worked off
  else if (removals && tight) EXPECT_GT(listed, 0);  // however few there are
  else EXPECT_EQ(listed, 0);
}
// None, with the switch, too many for it.
INSTANTIATE_TEST_SUITE_P(Removals, StagedCrashTest, ::testing::Values(std::pair(0, 256), std::pair(3, 256), std::pair(1200, 256),
                                           std::pair(0, 32), std::pair(3, 32), std::pair(1200, 48)));

// A crash while the list of removals is worked off, and again while that is finished.
TEST_F(StagedTest, CrashWhileRecovering) {
  const int removals = 2000;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(20, 5, 2, "old")), 0);
    Txn t = log_txn(1500, 0, 0, "new", 100);
    for (int i = 0; i < removals; ++i) t.remove(obj("d" + long_name(i)));
    Staged how = staged();
    how.after_commit = [&] { return omap(*s, kMeta).at(std::string(info_key)) != "new"; };  // right at the switch
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), -ECANCELED);
    EXPECT_EQ(omap(*s, kMeta).count(kGuard), 0u);
  });
  // The start ends with the process, in the middle: kill it a little later each time.
  for (int us = 0; us < 20000; us += 2000) {
    pid_t p = fork();
    if (p == 0) {
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        rt::spawn_fn([&]() -> rt::Task<void> { co_await store::recover_staged(*s); });
        co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(us));
        kill(getpid(), SIGKILL);
      });
      _exit(1);
    }
    int st = 0;
    waitpid(p, &st, 0);
    EXPECT_TRUE(WIFSIGNALED(st));
  }
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_GE(co_await store::recover_staged(*s), 0);
    EXPECT_EQ(omap(*s, kMeta).at(kGuard), "vnew");
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// Killed at any moment, not only between its transactions.
TEST_F(StagedTest, KilledAtAnyTime) {
  Omap logs[2];
  auto change = [&](int n) { return log_txn(1200 + n, 100, 100, std::to_string(n), 1); };
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int n : {1, 0}) {
      EXPECT_EQ(co_await store::commit_staged(*s, change(n), staged()), 0);
      logs[n] = omap(*s, kMeta);
    }
    co_await s->close();
  });
  EXPECT_FALSE(logs[0] == logs[1]);
  std::mt19937 rng(99);
  int seen[2] = {0, 0};
  for (int round = 0; round < 25 && !HasFailure(); ++round) {
    // By its progress, not the time, which a busy host needs more of: some
    // moment after one of the first two logs' transactions.
    int commits = 1 + int(rng() % 16);
    const int us = int(rng() % 3000);
    pid_t p = fork();
    if (p == 0) {
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        co_await store::recover_staged(*s);
        rt::Event reached;
        Staged how = staged();
        how.after_commit = [&] {
          if (--commits == 0) reached.set();
          return true;
        };
        rt::spawn_fn([&]() -> rt::Task<void> {
          for (int n = 1;; n ^= 1) co_await store::commit_staged(*s, change(n), how);
        });
        co_await reached.wait();
        co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(us));
        kill(getpid(), SIGKILL);
      });
      _exit(1);
    }
    int st = 0;
    waitpid(p, &st, 0);
    EXPECT_TRUE(WIFSIGNALED(st));
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_GE(co_await store::recover_staged(*s), 0);
      const Omap now = omap(*s, kMeta);
      const int n = now == logs[1];
      EXPECT_TRUE(now == logs[n]) << "round " << round << ": " << now.size() << " keys";
      ++seen[n];
      EXPECT_EQ(leftovers(*s), 0);
      co_await sound(*s);
      co_await s->close();
    });
  }
  EXPECT_GT(seen[0], 0);
  EXPECT_GT(seen[1], 0);
}

// Any changes to an omap end as they do in one transaction.
TEST_F(StagedTest, RandomChangesMatchOneTransaction) {
  opts.log_size = 32 << 20;
  std::mt19937 rng(7);
  const ghobject_t twin(obj("twin"));
  Staged how = staged();
  how.try_whole = false;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(512 << 20);
    auto key = [&] { return "k" + std::to_string(rng() % 400); };
    for (int round = 0; round < 150; ++round) {
      Txn a, b;
      auto both = [&](auto&& f) { f(a, kMeta); f(b, twin); };
      if (round % 20 == 0) both([&](Txn& t, const ghobject_t& o) { t.setattr(o, "x", bl("y")); });
      for (int n = 1 + int(rng() % 6); n > 0; --n) {
        const uint32_t what = rng() % 12;
        if (what < 6) {
          std::map<std::string, ceph::bufferlist> kv;
          for (int i = int(rng() % 60); i >= 0; --i) kv[key()] = bl(std::string(rng() % 20000, char('a' + rng() % 26)));
          both([&](Txn& t, const ghobject_t& o) { t.omap_setkeys(o, kv); });
        } else if (what < 8) {
          std::vector<std::string> ks;
          for (int i = int(rng() % 40); i >= 0; --i) ks.push_back(key());
          both([&](Txn& t, const ghobject_t& o) { t.omap_rmkeys(o, ks); });
        } else if (what < 10) {
          const std::string x = key(), y = key();  // (also the wrong way round)
          both([&](Txn& t, const ghobject_t& o) { t.omap_rmkeyrange(o, x, y); });
        } else if (what == 10) {
          both([&](Txn& t, const ghobject_t& o) { t.omap_setheader(o, bl("h" + std::to_string(round))); });
        } else if (rng() % 4 == 0) {
          both([&](Txn& t, const ghobject_t& o) { t.omap_clear(o); });
        } else {
          both([&](Txn& t, const ghobject_t& o) { t.touch(o); });
        }
      }
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(a), how), 0);
      EXPECT_EQ(co_await s->commit(std::move(b)), 0);
      EXPECT_TRUE(omap(*s, kMeta) == omap(*s, twin)) << round;
      EXPECT_TRUE(s->lookup(kMeta)->omap_header.contents_equal(s->lookup(twin)->omap_header)) << round;
      EXPECT_EQ(s->lookup(kMeta)->xattrs.count("x"), 1u);
      if (HasFailure()) co_return;
    }
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// What cannot be done is refused, with nothing changed and nothing left.
TEST_F(StagedTest, RefusedLeavesAllAsItWas) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
    const Omap old = omap(*s, kMeta);
    const std::string big(s->max_record(), 'x');
    for (int what = 0; what < 5; ++what) {
      Txn t = log_txn(1500, 0, 0, "new");
      if (what == 0) t.omap_setkeys(obj("other"), {{"k", bl(big)}});  // not meta's
      if (what == 1) t.omap_setkeys(kMeta, {{"k", bl(big)}});         // one value
      if (what == 2) t.write(kMeta, 0, bl("data"));
      if (what == 3) t.clone(kMeta, ghobject_t(obj("other")));
      if (what == 4) {
        t = Txn();  // nothing of meta's
        t.omap_setkeys(obj("other"), {{"k", bl(big)}});
      }
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), staged()), -E2BIG) << what;
      EXPECT_TRUE(omap(*s, kMeta) == old) << what;
      EXPECT_FALSE(s->lookup(obj("other"))) << what;
      EXPECT_EQ(leftovers(*s), 0) << what;
    }
    co_await sound(*s);
    co_await s->close();
  });
}

// What the store takes in one record is committed, though the bound says that it
// may be too large: a push of an object with a long name (a write counts as if
// all its blocks were apart). Refused, that stopped the OSD.
TEST_F(StagedTest, WhatOneRecordTakesIsNotRefused) {
  opts.log_size = 64 << 20;
  struct Row { int name, mib; bool over; };
  const std::vector<Row> rows = {{2048, 28, false}, {2048, 32, true}, {2048, 90, true}, {700, 90, true}, {300, 128, false}};
  auto name = [](const Row& w) { return obj(std::to_string(w.mib) + std::string(w.name - 3, 'n')); };
  std::string data(128 << 20, 'd');
  for (size_t i = 0; i < data.size(); i += 4096) memcpy(&data[i], &i, sizeof i);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(512 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(20, 5, 2, "old")), 0);
    for (auto& w : rows) {
      const std::string info = std::to_string(w.name) + "/" + std::to_string(w.mib);
      Txn t;
      t.write(name(w), 0, bl(data.substr(0, size_t(w.mib) << 20)));
      t.omap_setkeys(kMeta, {{std::string(info_key), bl(info)}, {"entry", bl(std::string(3000, 'e'))}});
      int applied = 0;
      t.on_applied = [&] { ++applied; };
      EXPECT_EQ(store::too_large(*s, t), w.over) << info;
      Staged how = staged();
      how.begins = [&] { ADD_FAILURE() << info << ": in several"; };
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0) << info;
      EXPECT_EQ(applied, 1) << info;
      EXPECT_EQ(omap(*s, kMeta).at(std::string(info_key)), info);
    }
  });  // a crash
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await store::recover_staged(*s), 0);
    for (auto& w : rows) {
      ceph::bufferlist b;
      EXPECT_EQ(co_await s->read(name(w), 0, uint64_t(w.mib) << 20, &b), 0);
      EXPECT_TRUE(b.to_str() == std::string_view(data).substr(0, size_t(w.mib) << 20)) << w.mib;
    }
    co_await sound(*s);
    co_await s->close();
  });
}

// A crash at the switch, then an older build, which does not know the list, then
// this one. It made the PG again (0: with its guard; and objects of the list
// were written since), or the PG went (1: also with such an object, of a PG
// that came after it), or it only looked (2: the list still counts).
class StagedOlderTest : public StagedTest, public ::testing::WithParamInterface<int> {
 protected:
  static constexpr int removals = 1200;
  const int what = GetParam();
  static hobject_t listed(int i) { return obj("d" + long_name(i)); }
  // The store after the crash and the older build, and meta's omap there.
  Omap older() {
    run([&]() -> rt::Task<void> {
      auto s = co_await make(128 << 20);
      for (int i = 0; i < removals;) {
        Txn t;
        for (int k = 0; k < 100 && i < removals; ++k) t.write(listed(i++), 0, bl("divergent"));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      Txn t = log_txn(1500, 0, 0, "new");
      for (int i = 0; i < removals; ++i) t.remove(listed(i));
      Staged how = staged();
      how.after_commit = [&] { return omap(*s, kMeta).count(std::string(info_key)) == 0; };  // the switch
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), -ECANCELED);
    });
    Omap left;
    run([&]() -> rt::Task<void> {  // the older build
      auto s = co_await open();
      EXPECT_EQ(omap(*s, kMeta).count(kGuard), 0u);
      Txn t;
      if (what == 0) t.omap_setkeys(kMeta, {{std::string(info_key), bl("again")}, {kGuard, bl("vagain")}});
      if (what == 1) t.remove(kMeta);
      if (what < 2) t.write(listed(7), 0, bl("acked"));
      else t.touch(obj("w"));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      left = omap(*s, kMeta);
    });
    return left;
  }
  rt::Task<void> right(Store& s_, const Omap& left) {
    Store* s = &s_;
    int n = 0;
    for (int i = 0; i < removals; ++i) n += s->lookup(listed(i)) != nullptr;
    EXPECT_EQ(n, what < 2 ? removals : 0);
    if (what < 2) {
      ceph::bufferlist b;
      EXPECT_EQ(co_await s->read(listed(7), 0, 5, &b), 0);
      EXPECT_EQ(b.to_str(), "acked");
      EXPECT_TRUE(omap(*s, kMeta) == left);
    } else {
      EXPECT_EQ(omap(*s, kMeta).at(kGuard), "vnew");
    }
    EXPECT_EQ(s->lookup(kMeta) != nullptr, what != 1);  // (not made again)
    EXPECT_EQ(leftovers(*s), 0);
  }
};
TEST_P(StagedOlderTest, ListOfAnotherTime) {
  const Omap left = older();
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await store::recover_staged(*s), 1);
    co_await right(*s, left);
    EXPECT_EQ(co_await store::recover_staged(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}
// Killed as it decides about the list, or acts on that: the next start is right.
TEST_P(StagedOlderTest, KilledAsItDecides) {
  const Omap left = older();
  const TempFile old;
  std::filesystem::copy_file(path, old.path(), std::filesystem::copy_options::overwrite_existing);
  for (int round = 0; round < 12 && !HasFailure(); ++round) {
    std::filesystem::copy_file(old.path(), path, std::filesystem::copy_options::overwrite_existing);
    pid_t p = fork();
    if (p == 0) {
      run([&]() -> rt::Task<void> {
        auto s = co_await open();
        rt::spawn_fn([&]() -> rt::Task<void> { co_await store::recover_staged(*s); });
        co_await rt::Reactor::current().sleep_for(std::chrono::microseconds(round * round * 20));
        kill(getpid(), SIGKILL);
      });
      _exit(1);
    }
    int st = 0;
    waitpid(p, &st, 0);
    EXPECT_TRUE(WIFSIGNALED(st));
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_GE(co_await store::recover_staged(*s), 0) << round;
      co_await right(*s, left);
      co_await sound(*s);
      co_await s->close();
    });
  }
}
INSTANTIATE_TEST_SUITE_P(MadeAgainGoneSame, StagedOlderTest, ::testing::Values(0, 1, 2));

// No room for a second log beside the first: the old one stays.
TEST_F(StagedTest, NoSpace) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(48 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(200, 10, 5, "old")), 0);
    const Omap old = omap(*s, kMeta);
    int r = 0;
    for (int i = 0; r == 0; ++i) {
      Txn t;
      t.write(obj("fill" + std::to_string(i)), 0, bl(std::string(64 << 10, 'f')));
      r = co_await s->commit(std::move(t));
    }
    EXPECT_EQ(r, -ENOSPC);
    EXPECT_EQ(co_await store::commit_staged(*s, log_txn(8000, 0, 0, "new"), staged()), -ENOSPC);
    EXPECT_TRUE(omap(*s, kMeta) == old);
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// Txn::track: one record for all the commits of a transaction, and for all tries.
namespace {
using store::CommitTrack;
constexpr CommitTrack::Time kNever{};
// Nothing else ran in the store between the two.
void counts_are(const store::StoreStats& a, const store::StoreStats& b, const CommitTrack& t) {
  EXPECT_EQ(b.commits - a.commits, t.commits);
  const uint64_t n[] = {b.turn_waits - a.turn_waits, b.index_waits - a.index_waits, b.space_waits - a.space_waits,
                        b.log_waits - a.log_waits, b.memory_waits - a.memory_waits};
  for (int c = 0; c < CommitTrack::kCauses; ++c) {
    EXPECT_EQ(n[c], t.waits[c].n) << CommitTrack::name(CommitTrack::Cause(c));
    if (t.waits[c].n) {
      EXPECT_LE(t.began, t.waits[c].from) << CommitTrack::name(CommitTrack::Cause(c));
    }
  }
}
}  // namespace

TEST_F(StagedTest, OneRecordForAllSteps) {
  // Removals with the switch; so many that they come after it, in several commits.
  for (const int removals : {0, 3, 1200}) {
    SCOPED_TRACE(removals);
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      EXPECT_EQ(co_await s->commit(log_txn(200, 50, 20, "old")), 0);
      for (int i = 0; i < removals;) {
        Txn t;
        for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      Txn t = log_txn(1500, 300, 300, "new", 100);
      for (int i = 0; i < removals; ++i) t.remove(obj("d" + long_name(i)));
      auto track = std::make_shared<CommitTrack>();
      t.track = track;
      CommitTrack::Time applied{};
      t.on_applied = [&] { applied = CommitTrack::Clock::now(); };
      int steps = 0;
      Staged how = staged();
      how.after_commit = [&] {
        ++steps;
        // Only the last one has times, the one that all of it is in effect with.
        EXPECT_EQ(track->applied != kNever, applied != kNever);
        EXPECT_EQ(track->durable != kNever, applied != kNever);
        EXPECT_EQ(track->commits, uint32_t(steps));
        return true;
      };
      const auto before = s->stats();
      const auto t0 = CommitTrack::Clock::now();
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0);
      EXPECT_GT(steps, 4);
      counts_are(before, s->stats(), *track);
      EXPECT_LE(t0, track->began);
      EXPECT_LE(track->began, applied);
      EXPECT_LE(applied, track->applied);
      EXPECT_LE(track->applied, track->written);
      EXPECT_LE(track->written, track->durable);
      EXPECT_FALSE(track->clones);  // the store's own rename is none of the caller's
      co_await sound(*s);
      co_await s->close();
    });
  }
}

// Refused for want of space, and tried again when it has its turn: then there is room.
TEST_F(StagedTest, OneRecordForAllTries) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(48 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(20, 5, 2, "old")), 0);
    int n = 0;
    for (const size_t kib : {1024, 64, 4})
      for (int r = 0; r == 0; ++n) {
        Txn t;
        t.write(obj("fill" + std::to_string(n)), 0, bl(std::string(kib << 10, 'f')));
        r = co_await s->commit(std::move(t));
        EXPECT_TRUE(r == 0 || r == -ENOSPC) << r;
      }
    Txn t = log_txn(200, 0, 0, "new");
    EXPECT_FALSE(store::too_large(*s, t));
    EXPECT_EQ(co_await s->commit(t), -ENOSPC);
    auto track = std::make_shared<CommitTrack>();
    t.track = track;
    co_await s->staged_turn().lock();
    const auto before = s->stats();
    int r = 1;
    rt::Event ended;
    rt::spawn_fn([&]() -> rt::Task<void> {
      r = co_await store::commit_staged(*s, std::move(t), staged());
      ended.set();
    });
    for (int i = 0; i < 1000 && !track->waited(CommitTrack::kTurn); ++i)
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_TRUE(track->waited(CommitTrack::kTurn));
    const auto began = track->began;
    EXPECT_NE(began, kNever);
    EXPECT_EQ(track->commits, 0u);
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    Txn d;
    for (int i = 0; i < 20; ++i) d.remove(obj("fill" + std::to_string(i)));
    EXPECT_EQ(co_await s->commit(std::move(d)), 0);
    co_await s->checkpoint();
    s->staged_turn().unlock();
    co_await ended.wait();
    EXPECT_EQ(r, 0);
    EXPECT_EQ(track->began, began);
    EXPECT_EQ(track->commits, 1u);
    EXPECT_GE(track->waits[CommitTrack::kTurn].ns, 20000000u);
    EXPECT_GE(track->applied - track->began, std::chrono::milliseconds(20));
    EXPECT_NE(track->durable, kNever);
    auto after = s->stats();
    --after.commits;  // that made the room
    counts_are(before, after, *track);
    co_await sound(*s);
    co_await s->close();
  });
}

// Refused for good, after steps that are undone: no times, but what it waited for and did is there.
TEST_F(StagedTest, RecordOfARefusedOne) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(48 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(200, 10, 5, "old")), 0);
    for (int i = 0, r = 0; r == 0; ++i) {
      Txn t;
      t.write(obj("fill" + std::to_string(i)), 0, bl(std::string(64 << 10, 'f')));
      r = co_await s->commit(std::move(t));
    }
    Txn t = log_txn(8000, 0, 0, "new");
    auto track = std::make_shared<CommitTrack>();
    t.track = track;
    const auto before = s->stats();
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), staged()), -ENOSPC);
    counts_are(before, s->stats(), *track);
    EXPECT_NE(track->began, kNever);
    EXPECT_EQ(track->applied, kNever);
    EXPECT_EQ(track->written, kNever);
    EXPECT_EQ(track->durable, kNever);
    co_await s->close();
  });
}

// The switch is done, and the removals wait for room: that is a wait for space.
TEST_F(StagedTest, RecordOfRemovalsThatWaitForRoom) {
  for (const bool goes_on : {true, false}) {
    SCOPED_TRACE(goes_on);
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      Txn t = log_txn(1500, 0, 0, "new");
      for (int i = 0; i < 1200;) {
        Txn d;
        for (int k = 0; k < 100; ++k) d.touch(obj("d" + long_name(i))), t.remove(obj("d" + long_name(i++)));
        EXPECT_EQ(co_await s->commit(std::move(d)), 0);
      }
      auto track = std::make_shared<CommitTrack>();
      t.track = track;
      bool room = false;
      uint64_t waiting = 0;
      Staged how = staged();
      how.refuse_removal = [&] { return !room; };
      how.again = [&]() -> rt::Task<bool> {
        waiting = s->stats().waiting;
        EXPECT_EQ(track->waits[CommitTrack::kSpace].n, 1u);
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(50));
        room = goes_on;
        co_return goes_on;
      };
      const auto before = s->stats();
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), goes_on ? 0 : -ENOSPC);
      const auto after = s->stats();
      counts_are(before, after, *track);
      EXPECT_EQ(waiting, before.waiting + 1);
      EXPECT_EQ(after.waiting, before.waiting);
      EXPECT_EQ(track->waits[CommitTrack::kSpace].n, 1u);
      EXPECT_GE(track->waits[CommitTrack::kSpace].ns, 50000000u);
      EXPECT_GE(after.space_wait_us - before.space_wait_us, 50000u);
      EXPECT_EQ(after.room_waits - before.room_waits, 1u);
      EXPECT_EQ(track->durable != kNever, goes_on);
      co_await s->close();
    });
  }
}

// What it reads of the index itself, before and between its commits.
TEST_F(StagedTest, RecordOfIndexReads) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await store::commit_staged(*s, log_txn(1500, 300, 300, "old"), staged()), 0);
    co_await s->close();
  });
  for (const bool by_need : {false, true}) {
    SCOPED_TRACE(by_need);
    run([&]() -> rt::Task<void> {
      auto s = co_await open();  // with nothing of it in memory
      Txn t;
      t.omap_setkeys(kMeta, {{"v", bl("x")}});
      auto track = std::make_shared<CommitTrack>();
      t.track = track;
      uint32_t reads = 0;
      Staged how = staged();
      how.try_whole = by_need;
      if (by_need) how.leave = [&]() -> uint64_t { return reads = std::max(reads, track->waits[CommitTrack::kIndex].n), 0; };
      else how.begins = [&] { reads = track->waits[CommitTrack::kIndex].n; };
      const auto before = s->stats();
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0);
      EXPECT_GT(reads, 0u) << "before its first commit";
      EXPECT_GT(track->waits[CommitTrack::kIndex].ns, 0u);
      counts_are(before, s->stats(), *track);
      EXPECT_EQ(omap(*s, kMeta)["v"], "x");
      co_await s->close();
    });
  }
}

// Joined in one: each record has an answer, and what it waited for is counted once.
TEST_F(StagedTest, RecordsOfJoinedOnes) {
  for (const bool closed : {false, true}) {
    SCOPED_TRACE(closed);
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      std::vector<Txn> all(4);
      std::vector<std::shared_ptr<CommitTrack>> tracks;
      for (int i = 0; i < 4; ++i) {
        all[i].omap_setkeys(kMeta, {{"k" + std::to_string(i), bl("v")}});
        if (i) tracks.push_back(all[i].track = std::make_shared<CommitTrack>());  // the first has none
      }
      all[2].clone(obj("a"), obj("b"));
      Txn a;
      a.touch(obj("a"));
      EXPECT_EQ(co_await s->commit(std::move(a)), 0);
      const auto began = tracks[0]->began = CommitTrack::Clock::now();  // tried before
      Txn t = store::join_without(std::move(all), kMeta, {});
      const auto before = s->stats();
      if (closed) co_await s->close();
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), staged()), closed ? -ESHUTDOWN : 0);
      EXPECT_EQ(tracks[0]->began, began);
      if (!closed) counts_are(before, s->stats(), *tracks[0]);
      for (auto& r : tracks) {
        EXPECT_NE(r->began, kNever);
        EXPECT_EQ(r->applied != kNever, !closed);
        EXPECT_EQ(r->applied, tracks[0]->applied);
        EXPECT_EQ(r->written, tracks[0]->written);
        EXPECT_EQ(r->durable, tracks[0]->durable);
        if (r != tracks[0]) {
          EXPECT_EQ(r->commits, 0u);
        }
      }
      if (!closed) {
        EXPECT_NE(tracks[0]->durable, kNever);
        EXPECT_TRUE(tracks[1]->clones);
        EXPECT_FALSE(tracks[2]->clones);
        co_await s->close();
      }
    });
  }
}

// A small store with a large PG log, as when an OSD comes back that missed many writes:
// clients and recovery go on beside it, and nobody says that it is full. (Room kept for
// a second copy of the log did both, and recovery, which makes it shorter, stopped.)
TEST_F(StagedTest, ALargeLogStopsNobody) {
  opts.log_size = 64 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await store::commit_staged(*s, log_txn(7000, 3000, 5000, "log"), staged()), 0);
    for (int i = 0; i < 15; ++i) {
      Txn t;
      t.write(obj("data" + std::to_string(i)), 0, bl(std::string(4 << 20, 'd')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (size_t pgs : {1, 8}) {
      EXPECT_TRUE(osd::has_usual_room(*s, 0.97, pgs)) << s->fullness();
      auto leave = [&] { return osd::leave_free(*s, 0.97, pgs, 0); };
      for (int size : {4 << 10, 4 << 20}) {  // a client's write, and a push
        Txn t;
        t.write(obj("more" + std::to_string(size)), 0, bl(std::string(size, 'm')));
        std::optional<rt::Clock::time_point> until;
        // (-EAGAIN: it waited, as for a checkpoint under way, and is to look again. All who
        // call it do. For want of room it would be -ENOSPC in the end, after kPromised.)
        int r = -EAGAIN, looks = 0;
        for (; r == -EAGAIN && looks < 200; ++looks)
          r = co_await osd::own_room(*s, co_await s->need(t), leave, rt::Clock::now(), &until,
                                     [](auto d) { return rt::Reactor::current().sleep_for(d); });
        EXPECT_EQ(r, 0) << size << " bytes, " << pgs << " PGs, " << s->fullness() << ", looked " << looks << " times";
      }
    }
    co_await s->close();
  });
}

// Recovery fills the store while large PG logs are written, as when an OSD comes back:
// it leaves them the room they still need, waits, and goes on when they are done. (The
// log had room when it began, and an OSD stopped 3 s later: 44 MiB had come in.)
class StagedBesideTest : public StagedTest, public ::testing::WithParamInterface<std::pair<int, int>> {};
TEST_P(StagedBesideTest, RecoveryLeavesTheRoom) {
  // Many in line, too, that have no log yet, so all they write stays; < 0: small ones first, and
  // the last is as large as all of them. None may find that others took its room meanwhile.
  const int logs = std::abs(GetParam().first), entries = GetParam().second;
  auto size = [&](int p) { return GetParam().first > 0 ? entries : p == logs - 1 ? 2 * entries : entries / 2; };
  opts.log_size = logs > 2 ? 4 << 20 : 64 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    auto meta = [](int p) { return spg_t(pg_t(3 + 4 * p, 1)).make_pgmeta_oid(); };
    int running = logs, pushed = 0, after = 0, refused = 0;
    std::vector<int> r(logs, 1);
    uint64_t most = 0;
    rt::WaitGroup wg;
    for (int p = 0; p < logs; ++p) {
      wg.add();
      rt::spawn_fn([&, p]() -> rt::Task<void> {
        Staged how{meta(p), kGuard};
        how.after_commit = [&] {
          most = std::max(most, s->staged_left());
          return true;
        };
        r[p] = co_await store::commit_staged(*s, log_txn(size(p), 0, size(p), "log", 1, meta(p)), how);
        --running;
        wg.done();
      });
    }
    // Clients' data is a part of what comes; it stops by itself when there is no more room.
    wg.add();
    rt::spawn_fn([&]() -> rt::Task<void> {
      auto leave = [&] { return osd::leave_free(*s, 0.97, 5, 0); };
      for (int i = 0; !refused && i < 100; ++i) {
        Txn t;
        t.write(obj("push" + std::to_string(i)), 0, bl(std::string(4 << 20, 'p')));
        const store::Need need = co_await s->need(t);
        std::optional<rt::Clock::time_point> until;
        int got;
        while ((got = co_await osd::own_room(*s, need, leave, rt::Clock::now(), &until,
                                             [](auto d) { return rt::Reactor::current().sleep_for(d); },
                                             std::chrono::milliseconds(500))) == -EAGAIN) {}
        if (got == -ENOSPC) {
          EXPECT_EQ(running, 0) << "refused for a log";
          ++refused;
          break;
        }
        EXPECT_EQ(got, 0);
        const int c = co_await s->commit(std::move(t));
        EXPECT_EQ(c, 0);
        if (c) break;
        ++(running ? pushed : after);
      }
      wg.done();
    });
    co_await wg.wait();
    EXPECT_EQ(r, std::vector<int>(logs, 0)) << pushed << " pushes beside, " << after << " after";
    EXPECT_GT(after, 0);
    EXPECT_GT(most, uint64_t(entries) * 4096);
    EXPECT_EQ(s->staged_left(), 0u);
    co_await sound(*s);
    co_await s->close();
  });
}
INSTANTIATE_TEST_SUITE_P(LogsEntries, StagedBesideTest,
                         ::testing::Values(std::pair{1, 7000}, std::pair{2, 3500}, std::pair{6, 1100}, std::pair{-5, 1500}));

// The logs of scripts/pg-log-check.sh's step `small`: just below 1 MiB, so in one transaction.
TEST_F(StagedTest, TheLogsOfTheSmallStep) {
  const uint64_t bytes = log_txn(140, 0, 140, "log").record_bound();
  EXPECT_LT(bytes, osd::kLargeLog);
  EXPECT_GT(bytes, 800u << 10);
  EXPECT_GT(log_txn(440, 0, 440, "log").record_bound(), 2 * osd::kLargeLog);
  std::cerr << (bytes >> 10) << " KiB\n";
}

// Many logs in line, each in the place of one as large: an OSD comes back. Only one is written at
// a time, so little is kept free, and clients go on.
// fresh: there is no log yet, so what each adds stays, and all of that must be kept.
class LogsInLineTest : public StagedTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(Fresh, LogsInLineTest, ::testing::Bool());
TEST_P(LogsInLineTest, DoNotCountInFull) {
  const bool fresh = GetParam();
  run([&]() -> rt::Task<void> {
    constexpr int kLogs = 8, kEntries = 1000;
    auto s = co_await make(256 << 20);
    auto meta = [](int p) { return spg_t(pg_t(3 + 4 * p, 1)).make_pgmeta_oid(); };
    std::vector<uint64_t> one(kLogs);
    for (int p = 0; p < kLogs; ++p) {
      Txn t = log_txn(kEntries, 0, 0, "old", 1, meta(p));
      one[p] = store::kOmapTakes * t.record_bound();
      if (!fresh) { EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), Staged{meta(p), kGuard}), 0); }
    }
    uint64_t most = 0, in_line = 0;
    int left = kLogs, steps = 0, counted = 0;
    // All stand in line, behind us, until each has read what it replaces: up to then it counts in
    // full, and on a busy machine the first could be written before that.
    co_await s->staged_turn().lock();
    for (int p = 0; p < kLogs; ++p)
      rt::spawn_fn([&, p]() -> rt::Task<void> {
        Staged how{meta(p), kGuard};
        how.try_whole = false;
        how.counts = [&] { ++counted; };
        how.after_commit = [&] {
          most = std::max(most, s->staged_left());
          if (left == kLogs - 1 && !steps++) in_line = s->staged_left();
          return true;
        };
        EXPECT_EQ(co_await store::commit_staged(*s, log_txn(kEntries, 0, 0, "new", 1, meta(p)), how), 0);
        --left;
      });
    // Fresh, each adds 2/3 of its own, and the largest takes 1/3 besides: 17/3 of one, and 18/3
    // while one of them counts in full. Else 1, and 2.
    const uint64_t settled = fresh ? one[0] * 35 / 6 : one[0] * 3 / 2;
    const auto give_up = rt::Clock::now() + std::chrono::seconds(30);
    uint64_t least = UINT64_MAX;
    while ((counted < kLogs || s->staged_left() > settled) && rt::Clock::now() < give_up) {
      if (counted == kLogs) least = std::min(least, s->staged_left());
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(counted, kLogs);
    EXPECT_LE(s->staged_left(), settled) << "in line they count in full";
    EXPECT_GE(least, s->staged_left()) << "less was kept before they had read it";
    EXPECT_EQ(left, kLogs);
    s->staged_turn().unlock();
    while (left) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    // One is written, and counts in full; six are in line. Two thirds of a new log stay.
    if (fresh) {
      EXPECT_GT(in_line, 5 * one[0]) << "what they add is not kept";
      EXPECT_LT(in_line, 6 * one[0]) << "all in full";
    } else {
      EXPECT_LT(most, 3 * one[0]) << kLogs << " logs, each " << one[0];
      EXPECT_GT(in_line, one[0] * 3 / 2) << "the next one's room is not kept";
    }
    EXPECT_EQ(s->staged_left(), 0u);
    co_await s->close();
  });
}

// What a log still takes is left free, and is no part of what the primaries are told
// they may send. But the store is as full as it is, and does not call itself full.
TEST_F(StagedTest, ALogBeingWrittenIsNotFull) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const uint64_t leave = osd::leave_free(*s, 0.97, 4, 0), share = osd::room_share(*s, 0.97, 4);
    const double fullness = s->fullness();
    EXPECT_EQ(share, osd::room_share(fullness, 0.97, s->data_size(), s->slack(), 4));
    {
      Store::StagedLeft a(*s), b(*s);
      a.set(100 << 20);
      b.set(30 << 20);
      b.set(20 << 20);
      EXPECT_EQ(osd::leave_free(*s, 0.97, 4, 0), leave + (120 << 20));
      EXPECT_NEAR(double(osd::room_share(*s, 0.97, 4)), double(share) - double(120 << 20) / 16, 16);
      EXPECT_EQ(s->fullness(), fullness);
      EXPECT_TRUE(osd::has_usual_room(*s, 0.97, 4));
      a.set(uint64_t(1) << 40);  // more than there is
      EXPECT_EQ(osd::room_share(*s, 0.97, 4), 0u);
      EXPECT_TRUE(osd::has_usual_room(*s, 0.97, 4));
    }
    EXPECT_EQ(osd::leave_free(*s, 0.97, 4, 0), leave);
    EXPECT_EQ(osd::room_share(*s, 0.97, 4), share);
    co_await s->close();
  });
}

// What the change does not touch is written anew as well, so it counts; what it removes does not.
TEST_F(StagedTest, WhatStaysCountsToo) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    auto keys = [](int from, int to) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int i = from; i < to; ++i) kv["k" + std::to_string(10000 + i)] = bl(std::string(2000, 'x'));
      return kv;
    };
    for (int i = 0; i < 6000; i += 200) {  // 12 MB, in steps that are no large ones
      Txn t;
      t.omap_setkeys(kMeta, keys(i, i + 200));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (bool clear : {false, true}) {
      Txn t;
      if (clear) t.omap_clear(kMeta);
      t.omap_setkeys(kMeta, keys(5000, 7000));  // 1000 of them are there: 5000 stay
      uint64_t first = 0;
      Staged how = staged();
      how.after_commit = [&] {
        if (!first) first = s->staged_left();
        return true;
      };
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0);
      EXPECT_GT(first, 3u * (clear ? 2000 : 7000) * 2000);
      EXPECT_LT(first, 3u * (clear ? 2000 : 7000) * 2200);
      EXPECT_EQ(s->staged_left(), 0u);
    }
    co_await s->close();
  });
}

// The same from the moment it counts: before the old keys are read, and in line for its turn.
TEST_F(StagedTest, WhatStaysCountsBeforeItIsRead) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    auto keys = [](int from, int to) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int i = from; i < to; ++i) kv["k" + std::to_string(10000 + i)] = bl(std::string(2000, 'x'));
      return kv;
    };
    for (int i = 0; i < 6000; i += 200) {
      Txn t;
      t.omap_setkeys(kMeta, keys(i, i + 200));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    for (bool line : {false, true}) {
      if (line) co_await s->staged_turn().lock();
      uint64_t least = UINT64_MAX;
      bool begun = false;
      int r = 1;
      Staged how = staged();
      how.counts = [&] { least = UINT64_MAX - 1; };
      how.after_commit = [&] {
        begun = true;
        return true;
      };
      rt::spawn_fn([&]() -> rt::Task<void> {
        Txn t;
        t.omap_setkeys(kMeta, keys(5000, 7000));  // 5000 at least stay
        r = co_await store::commit_staged(*s, std::move(t), how);
      });
      for (int i = 0; i < 100 || !line; ++i) {
        if (begun || r != 1) break;
        if (least != UINT64_MAX) least = std::min(least, s->staged_left() + s->staged_unknown());
        co_await rt::Reactor::current().yield_idle(std::chrono::milliseconds(0));
      }
      EXPECT_GT(least, 3u * 7000 * 2000) << (line ? "in line" : "at once");
      if (line) {
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(50));
        EXPECT_GT(s->staged_left(), 3u * 7000 * 2000);
        EXPECT_LT(s->staged_left(), 3u * 7000 * 2200) << "it has read them by now";
        s->staged_turn().unlock();
      }
      while (r == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      EXPECT_EQ(r, 0);
      EXPECT_EQ(s->staged_left(), 0u);
    }
    co_await s->close();
  });
}

// What one try has read is told, and the next has it from the start: it does not count for the
// whole store again. (Looked at from inside: with the index in memory nobody else has a turn then.)
TEST_F(StagedTest, TheNextTryKnowsWhatStays) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int i = 0; i < 6000; i += 200) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 200; ++k) kv["k" + std::to_string(10000 + k)] = bl(std::string(2000, 'x'));
      Txn t;
      t.omap_setkeys(kMeta, std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    std::optional<store::OldKeys> old_keys;
    for (bool again : {false, true}) {
      uint64_t first = 0;
      Staged how = staged();
      how.old_keys = &old_keys;
      how.counts = [&] { first = s->staged_left(); };
      how.after_commit = [&] { return again; };  // the first try is given up
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 5000; k < 7000; ++k) kv["k" + std::to_string(10000 + k)] = bl(std::string(2000, 'y'));
      Txn t;
      t.omap_setkeys(kMeta, std::move(kv));
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), again ? 0 : -ECANCELED);
      EXPECT_TRUE(old_keys.has_value());
      const store::OldKeys o = old_keys.value_or(store::OldKeys());
      EXPECT_GE(o.all, 6000u * 2000);
      EXPECT_GE(o.stay, 5000u * 2000);
      EXPECT_LT(o.stay, 5000u * 2200);
      if (again) {
        EXPECT_GT(first, 3u * 7000 * 2000);
        EXPECT_LT(first, 3u * 8000 * 2200) << "it knows them";
      } else {
        EXPECT_LT(first, 3u * 2000 * 2200) << "nobody knows yet";
      }
      EXPECT_EQ(s->staged_left(), 0u);
    }
    co_await s->close();
  });
}

// A PG log whose old keys are on the disk only: it has to read them to know how much it writes.
class ColdLogTest : public StagedTest {
 protected:
  static std::map<std::string, ceph::bufferlist> keys(int from, int to) {
    std::map<std::string, ceph::bufferlist> kv;
    for (int i = from; i < to; ++i) kv["k" + std::to_string(100000 + i)] = bl(std::string(2000, 'x'));
    return kv;
  }
  static Txn log(int from, int to) {
    Txn t;
    t.omap_setkeys(kMeta, keys(from, to));
    return t;
  }
  // 6000 keys of 2000 bytes, and nothing of the index in memory.
  rt::Task<std::unique_ptr<Store>> make_cold(uint64_t size) {
    auto s = co_await make(size);
    for (int i = 0; i < 6000; i += 200) EXPECT_EQ(co_await s->commit(log(i, i + 200)), 0);
    co_await s->close();
    s.reset();
    s = co_await open();
    co_return s;
  }
  static rt::Task<void> tick() { co_await rt::Reactor::current().yield_idle(std::chrono::milliseconds(0)); }
};

// With much room in the store a client's write does not wait for that, no checkpoint starts for it,
// and primaries still hear a share.
TEST_F(ColdLogTest, AWriteGoesInMeanwhile) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make_cold(1 << 30);
    const auto leave = [&] { return osd::leave_free(*s, 0.97, 4, 0); };
    const uint64_t left_before = leave(), checkpoints = s->stats().checkpoints;
    int r = 1;
    rt::spawn_fn([&]() -> rt::Task<void> {
      Txn t = log(5000, 9000);
      r = co_await store::commit_staged(*s, std::move(t), staged());
    });
    while (r == 1 && !s->staged_unknown()) co_await tick();
    EXPECT_EQ(r, 1) << "this tests nothing";
    EXPECT_GT(leave(), left_before + 3u * 9000 * 2000) << "less than it can be";
    // (What it writes itself is off the share, what is not known yet is not.)
    const double itself = double(s->staged_left()) / double(s->data_size());
    EXPECT_EQ(osd::room_share(*s, 0.97, 4), osd::room_share(s->fullness() + itself, 0.97, s->data_size(), s->slack(), 4));
    EXPECT_GT(osd::room_share(*s, 0.97, 4), osd::kPeerWrite);
    int slept = 0;
    std::optional<rt::Clock::time_point> until;
    osd::RoomLine line;
    {
      osd::RoomLine::Place place(line);
      Txn t;
      t.write(obj("w"), 0, bl(std::string(4096, 'w')));
      const store::Need need = co_await s->need(t);
      const auto sleep = [&](auto d) {
        ++slept;
        return rt::Reactor::current().sleep_for(d);
      };
      const int got = co_await osd::own_room(place, *s, need, leave, rt::Clock::now(), &until, sleep);
      EXPECT_EQ(got, 0);
      EXPECT_TRUE(s->staged_unknown()) << "this tests nothing";
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_EQ(slept, 0);
    EXPECT_EQ(s->stats().checkpoints, checkpoints);
    while (r == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(r, 0);
    EXPECT_EQ(s->staged_unknown(), 0u);
    EXPECT_EQ(s->staged_left(), 0u);
    co_await s->close();
  });
}

// One that does not fit beside all that the old keys can be waits until they are read, not for a
// checkpoint, and none of that counts as its time.
TEST_F(ColdLogTest, AWriteThatMayNotFitLooksAgain) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make_cold(256 << 20);
    const auto leave = [&] { return osd::leave_free(*s, 0.97, 4, 0); };
    Store::StagedLeft log(*s);
    Txn t;
    const uint64_t most = [&] {
      log.unknown(true);
      const uint64_t n = s->staged_unknown();
      log.unknown(false);
      return n;
    }();
    EXPECT_GT(most, 3u * 6000 * 2000);
    // So large that it fits, but not beside that.
    store::Need need;
    while (need.blocks += 256, s->has_room(osd::beside(need, leave()))) {}
    need.blocks -= 512;
    EXPECT_TRUE(s->has_room(osd::beside(need, leave())));
    log.unknown(true);
    EXPECT_FALSE(s->has_room(osd::beside(need, leave())));
    const uint64_t checkpoints = s->stats().checkpoints;
    osd::RoomLine line;
    osd::RoomLine::Place place(line);
    const auto t0 = rt::Clock::now();
    std::optional<rt::Clock::time_point> until;
    rt::Clock::duration slept{};
    int looks = 0, got = -EAGAIN;
    while (got == -EAGAIN && looks < 1000) {
      if (++looks == 600) log.unknown(false);  // 6 s by its clock: longer than it would wait for room
      got = co_await osd::own_room(place, *s, need, leave, t0 + slept, &until, [&](auto d) {
        slept += d;
        return rt::Reactor::current().sleep_for(std::chrono::milliseconds(0));
      });
    }
    EXPECT_EQ(got, 0);
    EXPECT_EQ(looks, 600);
    EXPECT_EQ(s->stats().checkpoints, checkpoints);
    co_await s->close();
  });
}

// The log before it ends while it reads: it may go in one now, though it has not waited for its turn.
TEST_F(ColdLogTest, TheOneBeforeEndsMeanwhile) {
  opts.log_size = 64 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make_cold(256 << 20);
    co_await s->staged_turn().lock();
    int r = 1, asked = 0, steps = 0;
    Staged how = staged();
    how.leave = [&] { return ++asked == 1 ? uint64_t(1) << 40 : 0; };  // no room for the first try
    how.after_commit = [&] {
      ++steps;
      return true;
    };
    rt::spawn_fn([&]() -> rt::Task<void> {
      Txn t = log(5000, 7000);
      r = co_await store::commit_staged(*s, std::move(t), how);
    });
    while (r == 1 && !s->staged_unknown()) co_await tick();
    EXPECT_EQ(r, 1) << "this tests nothing";
    s->staged_turn().unlock();
    while (r == 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(r, 0);
    EXPECT_EQ(steps, 0) << "it went in several";
    co_await s->close();
  });
}

// What it writes itself counts from the first try on, in one, which can wait for room.
TEST_F(ColdLogTest, ItsOwnBytesCountFromTheStart) {
  opts.log_size = 64 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make_cold(256 << 20);
    for (const bool small : {false, true}) {
      uint64_t first = 0;
      Staged how = staged();
      how.small = small;
      how.leave = [&] {
        if (!first) first = s->staged_left() + 1;
        return 0;
      };
      EXPECT_EQ(co_await store::commit_staged(*s, log(5000, 7000), how), 0);
      if (small) EXPECT_EQ(first, 1u);
      else EXPECT_GT(first, 3u * 2000 * 2000);
      EXPECT_EQ(s->staged_left(), 0u);
    }
    co_await s->close();
  });
}

// Several logs read at once, and two writes stand in line that do not fit beside all that the old
// keys can be: that counts until the last log has read, it is no less than what they then have to
// write, and neither write is refused.
TEST_F(ColdLogTest, SeveralReadAtOnce) {
  run([&]() -> rt::Task<void> {
    constexpr int kLogs = 3;
    auto s = co_await make(1 << 30);
    std::vector<ghobject_t> metas;
    for (int l = 0; l < kLogs; ++l) {
      metas.emplace_back(spg_t(pg_t(20 + l, 1)).make_pgmeta_oid());
      for (int i = 0; i < 6000; i += 200) {
        Txn t;
        t.omap_setkeys(metas[l], keys(i, i + 200));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    }
    co_await s->close();
    s.reset();
    s = co_await open();
    std::vector<int> res(kLogs, 1);
    std::vector<std::optional<store::OldKeys>> old(kLogs);
    int began = 0;
    for (int l = 0; l < kLogs; ++l)
      rt::spawn_fn([&, l]() -> rt::Task<void> {
        Staged how = staged();
        how.meta = metas[l];
        how.try_whole = false;
        how.old_keys = &old[l];
        how.counts = [&] { ++began; };
        Txn t;
        t.omap_setkeys(metas[l], keys(5000, 5600));
        res[l] = co_await store::commit_staged(*s, std::move(t), how);
      });
    const auto reading = [&] { return std::count(old.begin(), old.end(), std::nullopt); };
    while (reading() == kLogs && (began < kLogs || !s->staged_unknown())) co_await tick();
    EXPECT_EQ(reading(), kLogs) << "this tests nothing";
    const uint64_t most = s->staged_unknown();
    const auto leave = [&] { return osd::leave_free(*s, 0.97, 4, 0); };
    store::Need need;
    while (need.blocks += 256, s->has_room(osd::beside(need, leave()))) {}
    need.blocks += most / 8 / 4096;
    osd::RoomLine line;
    std::vector<int> got(2, 1);
    int looked = 0;
    for (int w = 0; w < 2; ++w)
      rt::spawn_fn([&, w]() -> rt::Task<void> {
        osd::RoomLine::Place place(line);
        std::optional<rt::Clock::time_point> until;
        int rc = -EAGAIN;
        while (rc == -EAGAIN) {
          rc = co_await osd::own_room(place, *s, need, leave, rt::Clock::now(), &until, [&](auto d) {
            ++looked;
            return rt::Reactor::current().sleep_for(d);
          });
        }
        got[w] = rc;
      });
    while (reading()) {
      EXPECT_GT(s->staged_unknown(), 0u) << reading() << " still read";
      co_await tick();
    }
    EXPECT_EQ(s->staged_unknown(), 0u);
    EXPECT_GT(looked, 0) << "this tests nothing";
    uint64_t stay = 0;
    for (auto& o : old) stay += o->stay;
    EXPECT_GT(stay, kLogs * 5400u * 2000);
    EXPECT_GE(most, store::kOmapTakes * stay);
    while (std::count(res.begin(), res.end(), 1) || std::count(got.begin(), got.end(), 1))
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(res, std::vector<int>(kLogs, 0));
    EXPECT_EQ(got, std::vector<int>(2, 0));
    EXPECT_EQ(s->staged_left(), 0u);
    co_await s->close();
  });
}

// Until a checkpoint has taken in what a log wrote, the store says so: whether the log went in,
// was refused or was given up, and also if a checkpoint runs already as it ends. No commit comes
// after it, so the store has to see to the end by itself.
enum class LogEnds { kIn, kRefused, kGivenUp, kBesideCheckpoint, kStoreCloses };
class SettlesTest : public StagedTest, public ::testing::WithParamInterface<LogEnds> {};
INSTANTIATE_TEST_SUITE_P(Log, SettlesTest,
                         ::testing::Values(LogEnds::kIn, LogEnds::kRefused, LogEnds::kGivenUp, LogEnds::kBesideCheckpoint,
                                           LogEnds::kStoreCloses));
TEST_P(SettlesTest, UntilTheCheckpoint) {
  opts.idle_ckpt_ms = 0;  // (nor does that one help)
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_FALSE(s->log_settles());
    const double up_to = GetParam() == LogEnds::kRefused ? 0.93 : 0.6;
    for (int i = 0; s->fullness() < up_to; ++i) {
      Txn t;
      t.write(obj("fill" + std::to_string(i)), 0, bl(std::string(1 << 20, 'f')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_FALSE(s->log_settles()) << "for data that is no log";
    Staged how = staged();
    how.try_whole = false;
    int steps = 0;
    bool checkpoint = false;
    how.after_commit = [&] {
      EXPECT_FALSE(s->log_settles()) << "(it still counts itself)";
      if (++steps == 3 && GetParam() == LogEnds::kBesideCheckpoint)
        rt::spawn_fn([&]() -> rt::Task<void> {
          co_await s->checkpoint();
          checkpoint = true;
        });
      return GetParam() != LogEnds::kGivenUp || steps < 4;
    };
    const int r = co_await store::commit_staged(*s, log_txn(3000, 0, 3000, "log"), how);
    EXPECT_EQ(r, GetParam() == LogEnds::kRefused ? -ENOSPC : GetParam() == LogEnds::kGivenUp ? -ECANCELED : 0);
    EXPECT_GT(steps, 2);
    EXPECT_TRUE(s->log_settles());
    const double after = s->fullness();
    if (GetParam() != LogEnds::kStoreCloses) {
      const auto t0 = rt::Clock::now();
      while (s->log_settles() && rt::Clock::now() - t0 < std::chrono::seconds(5))
        co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
      EXPECT_FALSE(s->log_settles()) << "for ever";
      // (Far from full it can be a little more than before: the new pages are half empty.)
      EXPECT_LT(s->fullness(), after + 0.02);
      const double settled = s->fullness();
      co_await s->checkpoint();
      EXPECT_NEAR(s->fullness(), settled, 0.002) << "it was not all taken in";
      if (GetParam() == LogEnds::kBesideCheckpoint) { EXPECT_TRUE(checkpoint); }
    }
    co_await s->close();
  });
}
TEST_F(StagedTest, NothingSettlesOnAStoreWithRoom) {
  opts.log_size = 64 << 20;  // (it does not fill that, which would need a checkpoint)
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const uint64_t before = s->stats().checkpoints;
    EXPECT_EQ(co_await store::commit_staged(*s, log_txn(1000, 0, 1000, "log"), staged()), 0);
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(s->log_settles());
    EXPECT_EQ(s->stats().checkpoints, before) << "each PG log would cost one";
    co_await s->close();
  });
}

// The PG's log is written again for the next interval, and then the PG goes, all while
// the first is still written: each gives back what it counted, once. So does one for
// which there is no room, and one that is no log.
TEST_F(StagedTest, WhatIsLeftIsGivenBackOnce) {
  opts.log_size = 64 << 20;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    osd::PgCommits c;
    std::vector<int> r;
    std::vector<uint64_t> left;
    auto log = [&](int entries) {
      c.start(kPg, true, [&, t = log_txn(entries, 0, entries, "log")]() mutable -> rt::Task<void> {
        Staged how = staged();
        how.after_commit = [&] {
          left.push_back(s->staged_left());
          return true;
        };
        const int got = co_await c.commit_large(*s, kPg, std::move(t), how);
        r.push_back(got);
      });
    };
    log(3500);
    log(4000);
    c.start(kPg, false, [&]() -> rt::Task<void> {
      Txn t;
      t.remove(kMeta);
      const int got = co_await s->commit(std::move(t));
      r.push_back(got);
    });
    while (r.size() < 3) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(r, (std::vector<int>{0, 0, 0}));
    EXPECT_FALSE(left.empty());
    for (uint64_t l : left) EXPECT_LT(l, 256u << 20);  // (never below 0)
    EXPECT_FALSE(s->lookup(kMeta));
    EXPECT_EQ(s->staged_left(), 0u);
    // Full: refused, as before.
    for (int i = 0;; ++i) {
      Txn t;
      t.write(obj("fill" + std::to_string(i)), 0, bl(std::string(4 << 20, 'f')));
      if (co_await s->commit(std::move(t)) != 0) break;
    }
    EXPECT_EQ(co_await store::commit_staged(*s, log_txn(7000, 0, 7000, "log"), staged()), -ENOSPC);
    EXPECT_EQ(s->staged_left(), 0u);
    Txn large;
    large.write(obj("large"), 0, bl(std::string(20 << 20, 'l')));
    EXPECT_LT(co_await store::commit_staged(*s, std::move(large), staged()), 0);
    EXPECT_EQ(s->staged_left(), 0u);
    co_await s->close();
  });
}

// While one PG's large log is written, the PG's writes wait. Others, that fill the
// store meanwhile, must leave the room for them.
TEST_F(StagedTest, OthersLeaveRoomForThoseThatWait) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    osd::PgCommits c;
    const spg_t a(pg_t(1, 1)), b(pg_t(2, 1));
    int refused = 0, done = 0, n = 0;
    auto queue = [&](const spg_t& pg, Txn t, store::Need need) {
      std::shared_ptr<void> e;
      if (c.waits(pg)) e = s->announce(need);
      t.need = need;
      c.start(pg, false, [&, t = std::move(t)]() mutable -> rt::Task<void> {
        (co_await s->commit(std::move(t)) == 0 ? done : refused)++;
      }, std::move(e));
    };
    auto write = [&] {
      Txn t;
      t.write(obj("w" + std::to_string(n++)), 0, bl(std::string(4 << 20, 'w')));
      return t;
    };
    // How much a clone takes is not known without the index: it does not count, or
    // nobody would be let in, not even a delete.
    {
      ObjectStore::Transaction t;
      t.clone(kColl, ghobject_t(obj("w")), ghobject_t(obj("clone")));
      auto e = s->announce(store::need_at_most(t));
      EXPECT_FALSE(e);
      Txn w = write(), rm;
      rm.remove(obj("none"));
      EXPECT_TRUE(s->has_room(co_await s->need(w)));
      EXPECT_TRUE(s->has_room(co_await s->need(rm)));
    }
    c.start(a, true, []() -> rt::Task<void> { co_return; });  // runs until large_done()
    int waiting = 0, others = 0;
    for (; waiting < 20; ++waiting) {
      Txn t = write();
      const store::Need need = co_await s->need(t);
      EXPECT_EQ(co_await s->admit(need), 0);
      queue(a, std::move(t), need);
    }
    EXPECT_EQ(done, 0);
    for (;; ++others) {
      Txn t = write();
      const store::Need need = co_await s->need(t);
      if (co_await s->admit(need) != 0) break;
      t.need = need;
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_GT(others, 10);
    c.large_done(a);
    while (done + refused < waiting) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(refused, 0) << "of " << waiting;
    // They count no more than once: what they leave is as before.
    EXPECT_FALSE(c.waits(a));
    co_await s->close();
  });
}

// Half the store is free, and the store keeps room for a checkpoint by how many
// entries a commit changes: the removals must not be one commit, though one record
// takes them, nor the log's steps large. (It stopped an OSD, 51% and 78% full.)
// Nor may several PGs refuse each other, that each have a second copy at once.
class StagedTightTest : public StagedTest, public ::testing::WithParamInterface<std::pair<int, int>> {};
TEST_P(StagedTightTest, DivergentObjects) {
  const auto [pgs, n] = GetParam();
  opts.log_size = 64 << 20;  // as an OSD's of 2 GiB on 8 cores
  auto meta = [](int p) { return spg_t(pg_t(3 + 4 * p, 1)).make_pgmeta_oid(); };
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int i = 0; i < pgs * n; i += 16) {  // (n / 16 of them for each PG)
      const int end = std::min(i + 16, (i / n + 1) * n);
      Txn t = log_txn(end - i, 0, 0, "old", 1 + i, meta(i / n));
      for (int k = i; k < end; ++k) t.setattr(obj(long_name(1 + k)), "_", bl(std::string(2300, 'o')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      i = end - 16;
    }
    rt::WaitGroup wg;
    int running = 0;
    for (int p = 0; p < pgs; ++p) {
      wg.add();
      rt::spawn_fn([&, p]() -> rt::Task<void> {
        Txn t = log_txn(n, 0, n, "new", 20000 + p * n, meta(p));  // beside the entries there are
        for (int i = 1; i <= n; ++i) t.remove(obj(long_name(p * n + i)));
        Staged how{meta(p), kGuard};
        bool mine = false;
        how.begins = [&] {
          mine = true;
          EXPECT_EQ(++running, 1);
        };
        EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0) << p;
        running -= mine;
        wg.done();
      });
    }
    co_await wg.wait();
    for (int p = 0; p < pgs; ++p) {
      const Omap now = omap(*s, meta(p));
      EXPECT_EQ(now.count(std::string(info_key)) ? now.at(std::string(info_key)) : "", "new") << p;
      EXPECT_EQ(now.count(kGuard) ? now.at(kGuard) : "", "vnew") << p;
    }
    int left = 0;
    for (int i = 1; i <= pgs * n; ++i) left += s->lookup(obj(long_name(i))) != nullptr;
    EXPECT_EQ(left, 0);
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}
INSTANTIATE_TEST_SUITE_P(Objects, StagedTightTest,
                         ::testing::Values(std::pair(1, 5000), std::pair(1, 7600), std::pair(2, 5000), std::pair(4, 2500)));

// The turn is given back whichever way one ends, and those that wait get theirs:
// refused, stopped, done; then with the store closed, or failed, meanwhile.
class StagedTurnTest : public StagedTest, public ::testing::WithParamInterface<int> {};
TEST_P(StagedTurnTest, GivenBack) {
  const int how_ends = GetParam();  // 0: nothing happens, 1: the store closes, 2: a write fails
  auto meta = [](int p) { return spg_t(pg_t(3 + 4 * p, 1)).make_pgmeta_oid(); };
  rlimit before;
  getrlimit(RLIMIT_FSIZE, &before);
  signal(SIGXFSZ, SIG_IGN);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    rt::WaitGroup wg;
    rt::Event closed;
    std::vector<int> r(5, 1);
    for (int p = 0; p < 5; ++p) {
      wg.add();
      rt::spawn_fn([&, p]() -> rt::Task<void> {
        Txn t;
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = 0; k < 1500; ++k) kv[std::to_string(k)] = bl(std::string(2000, 'x'));
        if (p == 1) kv["large"] = bl(std::string(3 << 20, 'l'));  // no record takes it
        t.omap_setkeys(meta(p), std::move(kv));
        Staged how{meta(p), kGuard};
        int left = 3;
        how.after_commit = [&, p] {
          if (--left) return true;
          if (p == 2) return false;
          if (p == 0 && how_ends == 1)
            rt::spawn_fn([&]() -> rt::Task<void> {
              co_await s->close();
              closed.set();
            });
          if (p == 0 && how_ends == 2) {
            const rlimit none{0, before.rlim_max};
            setrlimit(RLIMIT_FSIZE, &none);
          }
          return true;
        };
        r[p] = co_await store::commit_staged(*s, std::move(t), how);
        wg.done();
      });
    }
    co_await wg.wait();
    setrlimit(RLIMIT_FSIZE, &before);
    EXPECT_TRUE(s->staged_turn().idle());
    EXPECT_EQ(s->staged_left(), 0u);
    const std::vector<int> want = how_ends == 0   ? std::vector<int>{0, -E2BIG, -ECANCELED, 0, 0}
                                  : how_ends == 1 ? std::vector<int>(5, -ESHUTDOWN)
                                                  : std::vector<int>(5, -EIO);
    EXPECT_EQ(r, want);
    if (how_ends == 1) co_await closed.wait();
  });
  setrlimit(RLIMIT_FSIZE, &before);
}
INSTANTIATE_TEST_SUITE_P(DoneClosedFailed, StagedTurnTest, ::testing::Values(0, 1, 2));

// The store fills up, by others, while a list of removals is still to be worked
// off: that must go on, or the OSD would not start again.
TEST_F(StagedTest, FullBeforeTheRemovals) {
  const int removals = 2000;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(128 << 20);
    for (int i = 0; i < removals;) {
      Txn t;
      for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    Txn t = log_txn(1500, 0, 0, "new");
    for (int i = 0; i < removals; ++i) t.remove(obj("d" + long_name(i)));
    Staged how = staged();
    how.after_commit = [&] { return omap(*s, kMeta).count(std::string(info_key)) == 0; };  // the switch
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), -ECANCELED);
    for (uint64_t size : {64 << 10, 4 << 10, 0}) {  // to the brim: also small ones without data
      int r = 0;
      for (int i = 0; r == 0 && i < 100000; ++i) {
        Txn f;
        const ghobject_t o(obj("fill" + std::to_string(size) + "_" + std::to_string(i)));
        if (size) f.write(o, 0, bl(std::string(size, 'f')));
        else f.omap_setkeys(o, {{"k", bl(std::string(8000, 'k'))}});
        r = co_await s->commit(std::move(f));
      }
      EXPECT_EQ(r, -ENOSPC) << size;
    }
  });  // a crash
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await store::recover_staged(*s), 1);
    EXPECT_EQ(omap(*s, kMeta).at(kGuard), "vnew");
    for (int i = 0; i < removals; ++i) EXPECT_FALSE(s->lookup(obj("d" + long_name(i)))) << i;
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// At the limit one record does, and one byte more is too large for it.
TEST_F(StagedTest, AroundTheLimit) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int more : {-1, 0, 1}) {
      auto txn = [&](uint64_t n) {
        Txn t;
        t.omap_setkeys(kMeta, {{kGuard, bl("v")}, {"k", bl(std::string(n, 'v'))}});
        return t;
      };
      const uint64_t n = s->max_record() - txn(0).record_bound() + more;
      EXPECT_EQ(store::too_large(*s, txn(n)), more > 0);
      if (more <= 0) {  // (it is a bound: one a little larger may fit)
        EXPECT_EQ(co_await s->commit(txn(n)), 0);
      }
    }
    // Two values that only fit apart.
    Txn t;
    t.omap_setkeys(kMeta, {{"a", bl(std::string(700 << 10, 'a'))}, {"b", bl(std::string(700 << 10, 'b'))}});
    EXPECT_TRUE(store::too_large(*s, t));
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), staged()), 0);
    EXPECT_EQ(omap(*s, kMeta).size(), 4u);
    co_await s->close();
  });
}

// Several PGs at once, with others' commits in between, little memory for the
// index and a small log: all are there after a crash. A PG that is new too.
TEST_F(StagedTest, SeveralAtOnce) {
  opts.index_memory = 16 << 20;
  std::map<int, Omap> want;
  auto meta = [](int i) { return spg_t(pg_t(3 + 4 * i, 1)).make_pgmeta_oid(); };
  const int n = 6;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(512 << 20);
    rt::WaitGroup wg;
    bool stop = false;
    rt::Event ended;
    int others = 0;
    for (int i = 0; i < n; ++i) {
      wg.add();
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = 0; k < 1500; ++k)
          want[i][std::to_string(k)] = std::string(2000, char('a' + i)), kv[std::to_string(k)] = bl(want[i][std::to_string(k)]);
        Txn t;
        t.omap_setkeys(meta(i), std::move(kv));
        EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), {meta(i), kGuard}), 0);
        wg.done();
      });
    }
    rt::spawn_fn([&]() -> rt::Task<void> {
      while (!stop) {
        Txn t;
        t.write(obj("w"), 0, bl(std::to_string(++others)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      ended.set();
    });
    co_await wg.wait();
    stop = true;
    co_await ended.wait();
    EXPECT_GT(others, 3);
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_EQ(co_await store::recover_staged(*s), 0);
    for (int i = 0; i < n; ++i) EXPECT_TRUE(omap(*s, meta(i)) == want[i]) << i;
    co_await s->close();
  });
}

// Called when commits of the same objects are still under way: it finds what they leave.
TEST_F(StagedTest, AfterCommitsThatStillRun) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    int done = 0;  // (more than the log takes: some wait for a checkpoint)
    for (int i = 0; i < 400; ++i)
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        Txn t;
        // The PG is new: its first commits wait behind the others.
        t.omap_setkeys(i < 350 ? ghobject_t(obj("other")) : kMeta, {{"early" + std::to_string(i), bl(std::string(20000, 'e'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        ++done;
      });
    bool applied = false;
    Txn t = log_txn(1500, 0, 0, "new");
    t.on_applied = [&] { applied = true; };
    Staged how = staged();
    how.try_whole = false;  // (that would wait for the others, too)
    EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), 0);
    EXPECT_TRUE(applied);
    EXPECT_GT(s->stats().log_waits, 0u);
    EXPECT_EQ(done, 400);
    const Omap now = omap(*s, kMeta);
    for (int i = 350; i < 400; ++i) EXPECT_EQ(now.count("early" + std::to_string(i)), 1u) << i;
    co_await s->close();
  });
}

// Closed in the middle: refused, and the next start has the old one.
TEST_F(StagedTest, StoreClosesMeanwhile) {
  for (const int after : {1, 2, 3}) {
    SCOPED_TRACE(after);
    Omap old;
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
      old = omap(*s, kMeta);
      int left = after, second = 1;
      rt::Event closed, ended;
      auto track = std::make_shared<CommitTrack>(), behind = std::make_shared<CommitTrack>();
      Staged how = staged();
      how.after_commit = [&] {
        if (--left == 0)
          rt::spawn_fn([&]() -> rt::Task<void> {
            co_await s->close();
            closed.set();
          });
        return true;
      };
      how.begins = [&] {  // another in line
        rt::spawn_fn([&]() -> rt::Task<void> {
          Txn t = log_txn(1500, 0, 0, "second");
          t.track = behind;
          second = co_await store::commit_staged(*s, std::move(t), staged());
          ended.set();
        });
      };
      Txn t = log_txn(1500, 0, 0, "new");
      t.track = track;
      EXPECT_EQ(co_await store::commit_staged(*s, std::move(t), how), -ESHUTDOWN);
      co_await ended.wait();
      co_await closed.wait();
      EXPECT_EQ(second, -ESHUTDOWN);
      EXPECT_EQ(track->commits, uint32_t(after));
      EXPECT_EQ(behind->commits, 0u);
      EXPECT_EQ(behind->waits[CommitTrack::kTurn].n, 1u);
      for (auto& r : {track, behind}) {
        EXPECT_NE(r->began, kNever);
        EXPECT_EQ(r->applied, kNever);
        EXPECT_EQ(r->written, kNever);
        EXPECT_EQ(r->durable, kNever);
      }
      EXPECT_FALSE(s->staged_turn().locked());
    });
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_GT(co_await store::recover_staged(*s), 0);
      EXPECT_TRUE(omap(*s, kMeta) == old);
      EXPECT_EQ(leftovers(*s), 0);
      co_await s->close();
    });
  }
}

// With a real store: a PG's transactions, some of them large (in one record, in
// several, with a list of removals), are applied and acked in the order they
// came; and those after a large one start once it is applied, before it is acked.
TEST_F(StagedTest, AppliedInThePgsOrder) {
  const int n = 12, removals = 1200;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int i = 0; i < removals;) {
      Txn t;
      for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    osd::PgCommits c;
    rt::WaitGroup wg;
    std::vector<int> started, applied, acked;
    int at_once = 0;  // the next one started right after a large one was applied
    for (int i = 0; i < n; ++i) {
      Txn t;
      const bool large = i % 3 == 1;
      if (large) t = log_txn(i == 1 ? 100 : 1500, 0, 0, "new", 1 + 2000 * i);
      if (i == 7)
        for (int k = 0; k < removals; ++k) t.remove(obj("d" + long_name(k)));
      t.omap_setkeys(kMeta, {{"v", bl(std::to_string(i))}});
      t.on_applied = [&, i, large] {
        applied.push_back(i);
        EXPECT_EQ(omap(*s, kMeta)["v"], std::to_string(i));
        if (large)
          rt::Reactor::current().post([&, i] {  // (what it wrote is not on the disk yet)
            at_once += started.back() > i && std::find(acked.begin(), acked.end(), i) == acked.end();
          });
      };
      wg.add();
      c.start(kPg, large, [&, i, large, t = std::move(t)]() mutable -> rt::Task<void> {
        started.push_back(i);
        const int r = large ? co_await c.commit_large(*s, kPg, std::move(t), staged()) : co_await s->commit(std::move(t));
        EXPECT_EQ(r, 0) << i;
        acked.push_back(i);
        wg.done();
      });
    }
    co_await wg.wait();
    std::vector<int> all(n);
    std::iota(all.begin(), all.end(), 0);
    EXPECT_EQ(started, all);
    EXPECT_EQ(applied, all);
    EXPECT_EQ(acked, all);
    EXPECT_EQ(at_once, 4) << "waited for the ack of a large one";
    EXPECT_FALSE(c.waits(kPg));
    EXPECT_FALSE(s->lookup(obj("d" + long_name(0))));
    co_await sound(*s);
    co_await s->close();
  });
}

// The PG's order, whatever is large; other PGs do not wait.
TEST(PgCommits, LaterOnesWaitForALargeOne) {
  rt::Reactor r(rt::ReactorOptions{});
  std::string order;
  rt::spawn_fn([&]() -> rt::Task<void> {
    osd::PgCommits c;
    const spg_t a(pg_t(1, 1)), b(pg_t(2, 1));
    std::map<char, rt::Event> go;
    auto add = [&](const spg_t& pg, char name, bool large) {
      c.start(pg, large, [&, pg, name, large]() -> rt::Task<void> {
        order += name;  // the store's order: when commit() is called
        if (!large) co_return;
        co_await go[name].wait();
        c.large_done(pg);
      });
    };
    add(a, '1', false);
    add(a, 'L', true);
    add(a, '2', false);
    add(b, 'x', false);
    add(a, '3', false);
    add(a, 'M', true);
    add(a, '4', false);
    EXPECT_EQ(order, "1Lx");
    EXPECT_TRUE(c.waits(a));
    EXPECT_FALSE(c.waits(b));
    go['L'].set();
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(order, "1Lx23M");
    add(a, '5', false);
    go['M'].set();
    co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(order, "1Lx23M45");
    EXPECT_FALSE(c.waits(a));
    add(a, '6', false);
    EXPECT_EQ(order, "1Lx23M456");
  });
  r.run();
  EXPECT_EQ(order.size(), 9u);
}

// A PG log on a store that has no room for it (LogWait).
class LogWaitTest : public StagedTest {
 protected:
  using ms = std::chrono::milliseconds;
  const spg_t other{pg_t(7, 1)};

  static uint64_t room(const Store& s) {
    const auto st = s.stats();
    return st.data_bytes_total - st.data_bytes_used - st.index_bytes;
  }
  static hobject_t fill_name(int i) { return hobject_t(object_t("fill" + std::to_string(i)), "", CEPH_NOSNAP, 9, 9, ""); }
  // Until less than `left` is free. How many objects of 1 MiB.
  static rt::Task<int> fill(Store& s, uint64_t left) {
    Txn c;
    c.create_collection(coll_t(spg_t(pg_t(9, 9))), 4);
    co_await s.commit(std::move(c));  // (or it is there)
    int n = 0;
    for (; room(s) > left; ++n) {
      Txn t;
      t.write(fill_name(n), 0, bl(std::string(1 << 20, 'f')));
      const int r = co_await s.commit(std::move(t));
      if (r < 0) {
        EXPECT_EQ(r, -ENOSPC);
        break;
      }
    }
    co_return n;
  }
  // As clients do, who ask admit() first: until only the slack is left, also once the index has
  // given back what it no longer uses. How many objects; the first ones are of 1 MiB.
  static rt::Task<int> fill_as_clients(Store& s) {
    Txn c;
    c.create_collection(coll_t(spg_t(pg_t(9, 9))), 4);
    EXPECT_EQ(co_await s.commit(std::move(c)), 0);
    int n = 0;
    for (const uint64_t size : {1 << 20, 64 << 10})
      for (int idle = 0; idle < 3;) {
        Txn w;
        w.write(fill_name(n), 0, bl(std::string(size, 'f')));
        if (co_await s.admit(co_await s.need(w)) != 0) {
          ++idle;
          co_await pass(ms(20));
          continue;
        }
        EXPECT_EQ(co_await s.commit(std::move(w)), 0);
        idle = 0;
        ++n;
      }
    co_return n;
  }
  static rt::Task<void> unfill(Store& s, int from, int to) {
    for (; from < to; ++from) {
      Txn t;
      t.remove(fill_name(from));
      EXPECT_EQ(co_await s.commit(std::move(t)), 0);
    }
  }
  // The same all at once: where it must be done by some time, also on a busy machine.
  static rt::Task<void> unfill_at_once(Store& s, int n) {
    Txn t;
    for (int i = 0; i < n; ++i) t.remove(fill_name(i));
    EXPECT_EQ(co_await s.commit(std::move(t)), 0);
  }
  static rt::Task<void> pass(rt::Clock::duration d) { co_await rt::Reactor::current().sleep_for(d); }

  static std::string info_of(version_t head) {
    pg_info_t i(kPg);
    i.last_update = eversion_t(5, head);
    ceph::bufferlist b;
    encode(i, b);
    return b.to_str();
  }

  static Txn info_txn(const spg_t& pg, version_t head) {
    Txn t;
    t.omap_setkeys(ghobject_t(pg.make_pgmeta_oid()), {{std::string(info_key), bl(info_of(head))}});
    return t;
  }

  // A PG's transactions as the OSD starts them.
  struct Result {
    int r = 1;
    double after = 0;  // s
  };
  void start(osd::PgCommits& c, Store& s, const spg_t& pg, char name, Txn t, bool log, Result* res, Staged how = {},
             std::shared_ptr<void> expected = nullptr) {
    how.meta = pg.make_pgmeta_oid();
    how.guard = kGuard;
    auto txn = std::make_shared<Txn>(std::move(t));
    txn->on_applied = [this, name] { applied += name; };
    const auto t0 = rt::Clock::now();
    ++running;
    auto done = [this, res, t0](int r) {
      EXPECT_EQ(res->r, 1) << "told twice";
      *res = {r, std::chrono::duration<double>(rt::Clock::now() - t0).count()};
      --running;
    };
    c.start(pg, log, [&c, &s, this, pg, txn, log, done, how]() -> rt::Task<void> {
      int r;  // (GCC 14 runs both sides of a ?: with co_await in them)
      if (log) r = co_await c.commit_log(s, pg, std::move(*txn), how, wait);
      else r = co_await s.commit(std::move(*txn));
      done(r);
    }, std::move(expected), [txn, done] { return osd::PgCommits::Taken{std::move(*txn), done}; });
  }
  // At most 20 s: what never comes is a failure, not a test that hangs.
  template <typename F>
  static rt::Task<void> until(F cond, int line = __builtin_LINE()) {
    const auto end = rt::Clock::now() + std::chrono::seconds(20);
    while (!cond()) {
      if (rt::Clock::now() > end) {
        ADD_FAILURE() << "never came: line " << line;
        fflush(stdout);
        _exit(1);  // (what still runs has pointers to all this)
      }
      co_await pass(ms(1));
    }
  }
  // Until then, or so long.
  template <typename F>
  static rt::Task<void> at_most(rt::Clock::duration d, F cond) {
    for (const auto end = rt::Clock::now() + d; !cond() && rt::Clock::now() < end;) co_await pass(ms(1));
  }
  rt::Task<void> all_done() { co_await until([&] { return !running; }); }
  static Txn mark(const std::string& v, const ghobject_t& meta = kMeta) {
    Txn t;
    t.omap_setkeys(meta, {{"v", bl(v)}});
    return t;
  }

  osd::LogWait wait{.limit = ms(1500), .every = ms(300), .pause = ms(20), .poll = ms(2),
                    .stopping = [this] { return stopping; }, .removing = [this] { return removing; },
                    .dropped = [this] { ++dropped; }, .say = [this](const std::string& l) { said.push_back(l); },
                    .need = &need};
  std::optional<osd::LogNeed> need;
  std::string applied;
  std::vector<std::string> said;
  int running = 0, dropped = 0;
  bool stopping = false, removing = false;
};

// Also a log that one record takes: what comes after it must not be there before it.
// It is seen, or found by the try now and then: far from the limit.
TEST_F(LogWaitTest, GoesInWhenThereIsRoom) {
  wait.limit = std::chrono::minutes(2);
  for (uint64_t log_mib : {4, 32}) {
    const bool seen = log_mib == 4;
    wait.every = seen ? rt::Clock::duration(std::chrono::minutes(1)) : ms(100);
    wait.pause = seen ? rt::Clock::duration(ms(20)) : std::chrono::minutes(1);
    opts.log_size = log_mib << 20;
    applied.clear();
    said.clear();
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
      const Omap old = omap(*s, kMeta);
      const int n = co_await fill(*s, 5 << 20);
      Txn log = log_txn(1000, 0, 0, "new", 1000);
      EXPECT_EQ(store::too_large(*s, log), log_mib == 4);
      osd::PgCommits c;
      Result a, b, x;
      start(c, *s, kPg, 'a', std::move(log), true, &a);
      start(c, *s, kPg, 'b', mark("after"), false, &b);
      start(c, *s, other, 'x', mark("x", other.make_pgmeta_oid()), false, &x);
      co_await pass(ms(200));
      EXPECT_EQ(applied, "x") << "another PG goes on, this one's next waits";
      EXPECT_TRUE(c.short_of_room());
      EXPECT_TRUE(omap(*s, kMeta) == old);
      EXPECT_EQ(a.r, 1);
      co_await unfill(*s, 0, n);
      co_await all_done();
      EXPECT_EQ(a.r, 0);
      EXPECT_EQ(b.r, 0);
      EXPECT_EQ(applied, "xab");
      EXPECT_FALSE(c.short_of_room());
      EXPECT_FALSE(c.waits(kPg));
      EXPECT_EQ(omap(*s, kMeta)["v"], "after");
      EXPECT_EQ(omap(*s, kMeta)[std::string(info_key)], "new");
      EXPECT_EQ(said.size(), 2u);
      EXPECT_EQ(leftovers(*s), 0);
      co_await sound(*s);
      co_await s->close();
    });
  }
}

// Nothing but the last try, at the limit, sees the room.
TEST_F(LogWaitTest, RoomJustBeforeAndJustAfterTheLimit) {
  wait.every = wait.pause = std::chrono::minutes(10);
  for (const bool before : {true, false}) {
    applied.clear();
    wait.limit = ms(3000);
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
      const Omap old = omap(*s, kMeta);
      const int n = co_await fill(*s, 5 << 20);
      osd::PgCommits c;
      Result a, b;
      start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "new", 1000), true, &a);
      start(c, *s, kPg, 'b', mark("after"), false, &b);
      if (before) {
        // (Time enough for the deletes on a busy machine. That it went in no earlier than at the
        // limit is seen by a.after below, however long they take.)
        co_await pass(wait.limit - ms(1500));
        co_await unfill_at_once(*s, n);
        co_await all_done();
        EXPECT_EQ(a.r, 0);
        EXPECT_EQ(applied, "ab");
      } else {
        co_await until([&] { return a.r != 1; });
        co_await unfill(*s, 0, n);
        co_await pass(ms(100));
        EXPECT_EQ(a.r, -ENOSPC);
        EXPECT_EQ(b.r, 1) << "on the disk without the one before it";
        EXPECT_EQ(applied, "");
        EXPECT_TRUE(omap(*s, kMeta) == old);
        EXPECT_TRUE(need);
        if (need) EXPECT_GT(need->size(), 2u * 1000 * 2048);
      }
      const double limit = std::chrono::duration<double>(wait.limit).count();
      EXPECT_GE(a.after, limit);
      EXPECT_LT(a.after, 2 * limit) << "not at the limit";
      EXPECT_EQ(leftovers(*s), 0);
    });  // a crash
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_GE(co_await store::recover_staged(*s), 0);
      EXPECT_EQ(omap(*s, kMeta)[std::string(info_key)], before ? "new" : "old");
      EXPECT_EQ(omap(*s, kMeta).count("v"), before ? 1u : 0u);
      co_await sound(*s);
      co_await s->close();
    });
  }
}

// Deletes make room bit by bit while a log waits, and recovery takes what it may. It leaves
// that to the log, or this would never get enough; then it goes on.
TEST_F(LogWaitTest, RecoveryLeavesTheRoomThatDeletesMake) {
  wait.limit = std::chrono::seconds(10);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const int n = co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a;
    Txn log = log_txn(3000, 0, 0, "new", 1000);
    const uint64_t takes = store::kOmapTakes * log.record_bound();
    EXPECT_EQ(c.wanted(), 0u);
    EXPECT_FALSE(c.waits_since());
    start(c, *s, kPg, 'a', std::move(log), true, &a);
    co_await until([&] { return a.r != 1 || c.refused(kPg); });
    EXPECT_EQ(c.wanted(), takes);
    EXPECT_TRUE(c.waits_since());
    bool stop = false;
    int beside = 0, after = 0;
    ++running;
    rt::spawn_fn([&]() -> rt::Task<void> {
      auto leave = [&] { return osd::leave_free(*s, 0.97, 1, 0) + c.wanted(); };
      for (int i = 0; !stop; ++i) {
        Txn t;
        t.write(obj("push" + std::to_string(i)), 0, bl(std::string(1 << 20, 'p')));
        const store::Need need = co_await s->need(t);
        std::optional<rt::Clock::time_point> end;
        int got = -EAGAIN;
        while (got == -EAGAIN && !stop)
          got = co_await osd::own_room(*s, need, leave, rt::Clock::now(), &end,
                                       [](auto d) { return rt::Reactor::current().sleep_for(d / 10); }, ms(100));
        if (got) continue;
        if (co_await s->commit(std::move(t)) != 0) {
          ADD_FAILURE() << "a push that was let in found no room";
          break;
        }
        ++(a.r == 1 ? beside : after);
      }
      --running;
    });
    for (int i = 0; i < n; ++i) {
      co_await unfill(*s, i, i + 1);
      co_await pass(ms(10));
    }
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(a.r, 0) << beside << " pushes beside it";
    EXPECT_EQ(c.wanted(), 0u);
    EXPECT_FALSE(c.waits_since());
    for (int i = 0; i < 1000 && !after; ++i) co_await pass(ms(2));
    stop = true;
    co_await all_done();
    EXPECT_GT(after, 0) << "recovery does not go on";
    std::cerr << beside << " pushes beside the log, " << after << " after\n";
    co_await sound(*s);
    co_await s->close();
  });
}

// A log that waits, with old keys that stay: others leave room for these as well, at each moment
// from its first refusal until it is in, also while it is tried again.
TEST_F(LogWaitTest, WhatStaysIsLeftFreeToo) {
  wait.every = ms(300);
  wait.limit = std::chrono::seconds(20);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (int i = 0; i < 6000; i += 200) {  // 12 MB that no log changes
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = i; k < i + 200; ++k) kv["zz" + std::to_string(10000 + k)] = bl(std::string(2000, 'x'));
      Txn t;
      t.omap_setkeys(ghobject_t(kPg.make_pgmeta_oid()), std::move(kv));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    const int n = co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a;
    Txn log = log_txn(3000, 0, 0, "new", 1000);
    const uint64_t takes = store::kOmapTakes * (log.record_bound() + 6000 * 2000);
    start(c, *s, kPg, 'a', std::move(log), true, &a);
    co_await until([&] { return a.r != 1 || c.refused(kPg); });
    EXPECT_EQ(a.r, 1) << "this tests nothing";
    uint64_t least = UINT64_MAX, least_waiting = UINT64_MAX, most = 0;
    const auto end = rt::Clock::now() + std::chrono::seconds(1);
    int tries = 0;
    bool was = true;
    while (rt::Clock::now() < end) {
      least = std::min(least, s->staged_left() + c.wanted());
      most = std::max(most, s->staged_left() + c.wanted());
      if (c.wanted()) least_waiting = std::min(least_waiting, c.wanted());
      tries += was && !c.wanted();
      was = c.wanted() > 0;
      co_await rt::Reactor::current().yield_idle(ms(0));
    }
    EXPECT_GT(tries, 0) << "this tests nothing";
    EXPECT_GE(least_waiting, takes) << "while it waits";
    EXPECT_GE(least, takes) << "while it is tried";
    EXPECT_LT(most, takes * 5 / 4) << "it knows them from the first try";
    co_await unfill(*s, 0, n);
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(a.r, 0);
    EXPECT_EQ(c.wanted(), 0u);
    EXPECT_EQ(s->staged_left(), 0u);
    co_await s->close();
  });
}

// Several that wait, each with old keys: what each adds counts, and once what the largest takes
// meanwhile. The old keys are there already, they add nothing.
TEST_F(LogWaitTest, SeveralThatWaitCountTheirOldKeysOnce) {
  wait.every = wait.limit = std::chrono::minutes(2);
  // By their own clocks they may never be tried at the same time. Less to leave free for the
  // primaries: all are tried again at once.
  uint64_t share = 200 << 20;
  wait.leave = [&] { return share; };
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    constexpr int kLogs = 4;
    auto meta = [](int i) { return spg_t(pg_t(20 + i, 1)); };
    for (int l = 0; l < kLogs; ++l)
      for (int i = 0; i < 2000; i += 200) {  // 4 MB each that the log leaves
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = i; k < i + 200; ++k) kv["zz" + std::to_string(10000 + k)] = bl(std::string(2000, 'x'));
        Txn t;
        t.omap_setkeys(ghobject_t(meta(l).make_pgmeta_oid()), std::move(kv));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    std::vector<Result> res(kLogs);
    uint64_t bytes = 0;
    for (int l = 0; l < kLogs; ++l) {
      Txn t = log_txn(1000, 0, 0, "new", 1000, ghobject_t(meta(l).make_pgmeta_oid()));
      bytes = t.record_bound();
      start(c, *s, meta(l), char('a' + l), std::move(t), true, &res[l]);
    }
    co_await until([&] {
      for (int l = 0; l < kLogs; ++l)
        if (!c.refused(meta(l))) return false;
      return true;
    });
    const uint64_t old = 2000 * 2000;
    EXPECT_GE(c.wanted(), kLogs * 2 * bytes + bytes + 3 * old);
    EXPECT_LT(c.wanted(), kLogs * 2 * bytes + bytes + 3 * old * 11 / 10);
    // They are tried again, all at the same time: what they take meanwhile still does not count for
    // each, but once at each place: those that wait, those in line, and the one that has the turn.
    const uint64_t peak = bytes + 3 * old * 11 / 10;
    uint64_t in_tries = 0, all = 0;
    const auto look = [&] {
      in_tries = std::max(in_tries, s->staged_left());
      all = std::max(all, s->staged_left() + c.wanted());
    };
    for (int round = 0; round < 10; ++round) {
      co_await until([&] {
        look();
        return s->staged_left() == 0;
      });
      co_await pass(2 * wait.pause);
      share -= 4 << 20;
      const auto end = rt::Clock::now() + ms(200);
      while (rt::Clock::now() < end) {
        look();
        co_await rt::Reactor::current().yield_idle(ms(0));
      }
    }
    EXPECT_GE(in_tries, 2 * 2 * bytes + bytes + 3 * old) << "two at once, or this tests nothing";
    EXPECT_LE(all, kLogs * 2 * bytes + 3 * peak);
    stopping = true;
    co_await all_done();
    EXPECT_EQ(c.wanted(), 0u);
    stopping = false;
    co_await s->close();
  });
  wait.leave = {};
}

// What waiting logs count is given back whichever way each ends, and once.
TEST_F(LogWaitTest, WhatTheyWantIsGivenBack) {
  enum { kIn, kRemoved, kStopped, kGaveUp };
  for (const int how : {kIn, kRemoved, kStopped, kGaveUp}) {
    SCOPED_TRACE(how);
    removing = stopping = false;
    wait.limit = how == kGaveUp ? ms(300) : ms(60000);
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      const int n = co_await fill(*s, 5 << 20);
      osd::PgCommits c;
      Result a, b, d;
      Txn la = log_txn(3000, 0, 0, info_of(3999), 1000), lb = log_txn(2000, 0, 0, info_of(2999), 1000, other.make_pgmeta_oid());
      const uint64_t wa = store::kOmapTakes * la.record_bound(), wb = store::kOmapTakes * lb.record_bound();
      start(c, *s, kPg, 'a', std::move(la), true, &a);
      start(c, *s, other, 'b', std::move(lb), true, &b);
      co_await until([&] { return c.refused(kPg) && c.refused(other); });
      const uint64_t both = (wa + wb) / 3 * 2 + std::max(wa, wb) / 3;  // (one second copy at a time)
      EXPECT_EQ(c.wanted(), both);
      if (how == kIn) co_await unfill(*s, 0, n);
      if (how == kRemoved) {
        Txn t;
        t.remove(kMeta);
        start(c, *s, kPg, 'd', std::move(t), false, &d);
        removing = true;  // (of `other` nothing more came: it waits on)
        co_await until([&] { return d.r != 1; });
        EXPECT_EQ(c.wanted(), wb);
        removing = false;
        stopping = true;
      }
      if (how == kStopped) stopping = true;
      co_await all_done();
      EXPECT_EQ(a.r, how == kIn || how == kRemoved ? 0 : how == kStopped ? -ESHUTDOWN : -ENOSPC);
      // (It gave up: the OSD stops, and until then nobody is to take the room.)
      EXPECT_EQ(c.wanted(), how == kGaveUp ? both : 0u);
      co_await s->close();
    });
  }
  removing = stopping = false;
}

// The PG's next log, of a new interval, comes behind it: no new clock. Only once
// one went in, the next one has the whole time.
TEST_F(LogWaitTest, ANewIntervalDoesNotExtendTheWait) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    int n = co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a, b;
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "1", 1000), true, &a);
    co_await pass(ms(700));
    start(c, *s, kPg, 'b', log_txn(1000, 0, 0, "2", 3000), true, &b);
    co_await unfill(*s, 0, n);
    co_await until([&] { return b.r != 1; });
    EXPECT_EQ(a.r, 0);
    EXPECT_EQ(b.r, 0);
    n = co_await fill(*s, 5 << 20);
    const auto t0 = rt::Clock::now();
    a = b = {};
    Result more[5];
    start(c, *s, kPg, 'c', log_txn(1000, 0, 0, "3", 5000), true, &a);
    for (int i = 0; i < 5; ++i) {
      co_await pass(ms(200));
      start(c, *s, kPg, 'd', log_txn(1000, 0, 0, "4", 7000), true, &more[i]);
    }
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(a.r, -ENOSPC);
    EXPECT_GE(a.after, 1.5) << "had not the whole time";
    EXPECT_LT(rt::Clock::now() - t0, ms(3000));
    for (auto& m : more) EXPECT_EQ(m.r, 1);
    EXPECT_EQ(applied, "ab");
  });
}

TEST_F(LogWaitTest, StoppedByHand) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
    co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a, b, d;
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "new", 1000), true, &a);
    start(c, *s, kPg, 'b', mark("after"), false, &b);
    start(c, *s, kPg, 'd', log_txn(1000, 0, 0, "newer", 1000), true, &d);
    co_await pass(ms(150));
    stopping = true;
    co_await s->close();
    co_await all_done();
    for (auto* x : {&a, &b, &d}) EXPECT_EQ(x->r, -ESHUTDOWN);
    EXPECT_LT(a.after, 1.2);
    EXPECT_EQ(applied, "");
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_GE(co_await store::recover_staged(*s), 0);
    EXPECT_EQ(omap(*s, kMeta)[std::string(info_key)], "old");
    EXPECT_EQ(leftovers(*s), 0);
    EXPECT_FALSE(co_await osd::noted_short(*s)) << "that is for one that gave up";
    co_await sound(*s);
    co_await s->close();
  });
}

// Each has its own clock, and the turn is free between tries.
TEST_F(LogWaitTest, OfTwoPGsOneGetsItsRoom) {
  wait.limit = ms(3000);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    Txn made;
    made.create_collection(coll_t(other), 2);
    EXPECT_EQ(co_await s->commit(std::move(made)), 0);
    const int n = co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a, b;
    start(c, *s, kPg, 'a', log_txn(12000, 0, 0, "large", 1000), true, &a);
    co_await pass(ms(300));
    start(c, *s, other, 'b', log_txn(1000, 0, 0, "small", 1, other.make_pgmeta_oid()), true, &b);
    co_await pass(ms(200));
    EXPECT_EQ(a.r, 1);
    EXPECT_EQ(b.r, 1);
    co_await unfill(*s, 0, std::min(n, 15));
    co_await until([&] { return a.r != 1 && b.r != 1; });
    EXPECT_EQ(b.r, 0);
    EXPECT_EQ(a.r, -ENOSPC);
    EXPECT_EQ(applied, "b");
    EXPECT_TRUE(c.short_of_room()) << "the other one still";
    EXPECT_FALSE(s->lookup(kMeta));
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
  });
}

// The PG's removal makes the room that its log waits for. It is behind the log.
TEST_F(LogWaitTest, TheRemovalOfThePgGoesInWithoutTheLog) {
  auto info = [](version_t head, version_t tail, const hobject_t& last_backfill) {
    pg_info_t i(kPg);
    i.last_update = eversion_t(5, head);
    i.log_tail = eversion_t(1, tail);
    i.set_last_backfill(last_backfill);
    ceph::bufferlist b;
    encode(i, b);
    return b.to_str();
  };
  const std::string ikey(info_key);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
    Txn d;
    d.touch(obj("divergent"));
    EXPECT_EQ(co_await s->commit(std::move(d)), 0);
    const Omap old = omap(*s, kMeta);
    co_await fill(*s, 3 << 20);
    osd::PgCommits c;
    Result a, b, e, x;
    Txn log = log_txn(1500, 20, 300, info(2499, 2, hobject_t::get_max()), 1000);
    Txn next = log_txn(1500, 0, 100, info(5499, 3, hobject_t::get_max()), 4000), del;
    log.remove(obj("divergent"));
    log.omap_setkeys(kMeta, {{"_biginfo", bl("big")}});
    std::vector<std::shared_ptr<CommitTrack>> tracks;
    for (Txn* t : {&log, &next, &del}) tracks.push_back(t->track = std::make_shared<CommitTrack>());
    del.omap_setkeys(kMeta, {{ikey, bl(info(5499, 3, hobject_t()))}});
    start(c, *s, kPg, 'a', std::move(log), true, &a);
    start(c, *s, kPg, 'b', std::move(next), true, &b);
    co_await pass(ms(150));
    EXPECT_TRUE(omap(*s, kMeta) == old);
    removing = true;
    start(c, *s, kPg, 'e', std::move(del), false, &e);
    co_await all_done();
    for (auto* r : {&a, &b, &e}) EXPECT_EQ(r->r, 0);
    for (auto& t : tracks) {  // those that had waited here too
      EXPECT_NE(t->began, kNever);
      EXPECT_NE(t->durable, kNever);
      EXPECT_EQ(t->applied, tracks[0]->applied);
    }
    EXPECT_LT(a.after, 1.4) << "waited to the limit";
    EXPECT_EQ(applied, "abe");
    EXPECT_EQ(dropped, 1);
    EXPECT_FALSE(c.waits(kPg));
    EXPECT_FALSE(c.short_of_room());
    start(c, *s, kPg, 'x', mark("later"), false, &x);  // (a batch of the removal)
    co_await all_done();
    EXPECT_EQ(x.r, 0);
    EXPECT_EQ(s->stats().ckpt_over, 0u);
  });  // a crash: all of it is there, or nothing
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    EXPECT_GE(co_await store::recover_staged(*s), 0);
    Omap now = omap(*s, kMeta);
    for (auto& [k, v] : now) EXPECT_TRUE(k[0] == '_' || k == "v" || k.starts_with("may_") || k.starts_with("can_") ||
                                         k.starts_with("rollback")) << k;
    EXPECT_EQ(now["_biginfo"], "big");
    EXPECT_FALSE(s->lookup(obj("divergent")));
    pg_info_t i;
    ceph::bufferlist b = bl(now[ikey]);
    auto p = b.cbegin();
    decode(i, p);
    EXPECT_EQ(i.last_update, eversion_t(5, 5499));
    EXPECT_EQ(i.log_tail, i.last_update) << "a log with a hole";
    EXPECT_EQ(i.last_backfill, hobject_t()) << "taken for complete";
    co_await sound(*s);
    co_await s->close();
  });
}

// Only for want of space: all else is as before, at once.
TEST_F(LogWaitTest, OtherErrorsDoNotWait) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    osd::PgCommits c;
    Result a, b;
    Txn t = log_txn(1500, 0, 0, "new");
    t.omap_setkeys(kMeta, {{"k", bl(std::string(s->max_record(), 'x'))}});
    start(c, *s, kPg, 'a', std::move(t), true, &a);
    co_await all_done();
    EXPECT_EQ(a.r, -E2BIG);
    EXPECT_FALSE(c.short_of_room());
    EXPECT_TRUE(said.empty());
    co_await s->close();
    start(c, *s, kPg, 'b', log_txn(1500, 0, 0, "new"), true, &b);
    co_await all_done();
    EXPECT_EQ(b.r, -ESHUTDOWN);
  });
}

// The switch is done, the log is in, and an object to remove finds no space. Only
// the removals are tried again, and the PG's next transaction waits for them.
TEST_F(LogWaitTest, ALeftoverRemovalIsTriedAgain) {
  const int removals = 1200;
  enum { kGoes, kLimit, kStop, kRemoved };
  for (const int what : {kGoes, kLimit, kStop, kRemoved}) {
    SCOPED_TRACE(what);
    applied.clear();
    said.clear();
    stopping = removing = false;
    dropped = running = 0;
    need.reset();
    if (what != kLimit) wait.limit = std::chrono::minutes(2);
    else wait.limit = ms(1500);
    int switches = 0, refusals = 0;
    run([&]() -> rt::Task<void> {
      auto s = co_await make(256 << 20);
      EXPECT_EQ(co_await s->commit(log_txn(100, 10, 5, "old")), 0);
      for (int i = 0; i < removals;) {
        Txn t;
        for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      Txn log = log_txn(1500, 0, 0, "new", 3000);
      for (int k = 0; k < removals; ++k) log.remove(obj("d" + long_name(k)));
      osd::PgCommits c;
      Result a, b;
      Staged how = staged();
      how.begins = [&] { ++switches; };
      bool refuses = true;
      how.refuse_removal = [&] { refusals += refuses; return refuses; };
      start(c, *s, kPg, 'a', std::move(log), true, &a, how);
      start(c, *s, kPg, 'b', mark("after"), false, &b);
      co_await until([&] { return !said.empty(); });
      EXPECT_EQ(omap(*s, kMeta)[std::string(info_key)], "new") << "the switch is done";
      EXPECT_FALSE(omap(*s, kMeta).contains(kGuard)) << "taken for complete";
      EXPECT_TRUE(s->lookup(obj("d" + long_name(removals - 1))));
      EXPECT_EQ(applied, "");
      if (what == kGoes) refuses = false;
      if (what == kStop) stopping = true;
      if (what == kRemoved) {  // it is in already: nothing to leave out
        removing = true;
        co_await pass(ms(100));
        refuses = false;
      }
      co_await until([&] { return a.r != 1; });
      EXPECT_EQ(switches, 1) << "from the start again";
      EXPECT_GT(refusals, 5) << "not down to one object";
      EXPECT_EQ(dropped, 0);
      EXPECT_FALSE(need) << "the log is in: the next start needs no room for it";
      EXPECT_EQ(a.r, what == kLimit ? -ENOSPC : what == kStop ? -ESHUTDOWN : 0);
      if (what == kGoes || what == kRemoved) {
        co_await all_done();
        EXPECT_EQ(applied, "ab");
        EXPECT_FALSE(c.short_of_room());
        EXPECT_FALSE(s->lookup(obj("d" + long_name(0))));
      } else {
        EXPECT_EQ(b.r, what == kLimit ? 1 : -ESHUTDOWN);
        EXPECT_EQ(applied, "");
      }
    });  // a crash
    run([&]() -> rt::Task<void> {
      auto s = co_await open();
      EXPECT_GE(co_await store::recover_staged(*s), 0);
      Omap now = omap(*s, kMeta);
      EXPECT_EQ(now[std::string(info_key)], "new");
      EXPECT_EQ(now[kGuard], "vnew");
      for (int k = 0; k < removals; k += 100) EXPECT_FALSE(s->lookup(obj("d" + long_name(k))));
      EXPECT_EQ(leftovers(*s), 0);
      co_await sound(*s);
      co_await s->close();
    });
  }
}

// From kSmallLog on the PG's next one waits, and so can the log. What is smaller finds
// the room that the store keeps for it.
// Also a log that one record takes: what comes after it must not be there before it.
TEST_F(LogWaitTest, JustBelowAtAndAboveALog) {
  opts.log_size = 32 << 20;  // (one record takes all of these)
  auto sized = [&](uint64_t bound) {
    Txn t = log_txn(3, 0, 0, "new", 1000);
    const uint64_t empty = [&] { Txn e = t; e.omap_setkeys(kMeta, {{"0pad", bl("")}}); return e.record_bound(); }();
    EXPECT_LT(empty, bound);
    t.omap_setkeys(kMeta, {{"0pad", bl(std::string(bound - empty, 'p'))}});
    EXPECT_EQ(t.record_bound(), bound);
    return t;
  };
  for (const int more : {-1, 0, 1}) {
    SCOPED_TRACE(more);
    applied.clear();
    run([&]() -> rt::Task<void> {
      auto s = co_await make(192 << 20);  // (an OSD has more than 128 MiB for a core)
      Txn t = sized(osd::kSmallLog + more);
      const bool large = osd::is_log(t.record_bound(), true);
      EXPECT_EQ(large, more >= 0);
      EXPECT_FALSE(osd::is_log(t.record_bound(), false)) << "a client's write waits for nothing";
      EXPECT_FALSE(store::too_large(*s, t));
      osd::PgCommits c;
      Result a, b;
      if (!large) {
        for (int i = 0;; ++i) {  // as clients: admit() first
          Txn w;
          w.write(fill_name(i), 0, bl(std::string(64 << 10, 'f')));
          if (co_await s->admit(co_await s->need(w)) != 0) break;
          EXPECT_EQ(co_await s->commit(std::move(w)), 0);
        }
        start(c, *s, kPg, 'a', std::move(t), large, &a);
        EXPECT_FALSE(c.waits(kPg));
        start(c, *s, kPg, 'b', mark("after"), false, &b);
        co_await all_done();
      } else {
        const int n = co_await fill(*s, 0);
        for (int i = 0;; ++i) {  // the last bit
          Txn w;
          w.write(fill_name(100000 + i), 0, bl(std::string(4096, 'f')));
          if (co_await s->commit(std::move(w)) != 0) break;
        }
        start(c, *s, kPg, 'a', std::move(t), large, &a);
        start(c, *s, kPg, 'b', mark("after"), false, &b);
        co_await pass(ms(100));
        EXPECT_TRUE(c.waits(kPg));
        EXPECT_EQ(applied, "") << "the next one is there before the log";
        EXPECT_TRUE(c.short_of_room());
        co_await unfill(*s, 0, n);
        co_await all_done();
      }
      EXPECT_EQ(a.r, 0);
      EXPECT_EQ(b.r, 0);
      EXPECT_EQ(applied, "ab");
    });
  }
}

// A log below kLargeLog may take half of the slack, one from there on none: the difference is
// one byte. With its last try the smaller one takes all there is, as nobody else uses it then.
TEST_F(LogWaitTest, HowMuchOfTheSlackALogTakes) {
  opts.log_size = 32 << 20;
  wait.limit = ms(400);
  for (const int more : {-1, 0, 1})
    for (const bool half : {false, true}) run([&]() -> rt::Task<void> {  // others have taken half of it
      SCOPED_TRACE(std::to_string(more) + ", " + std::to_string(half));
      auto s = co_await make(512 << 20);
      Txn t = log_txn(300, 0, 0, "new", 1000);
      const uint64_t empty = [&] { Txn e = t; e.omap_setkeys(kMeta, {{"0pad", bl("")}}); return e.record_bound(); }();
      EXPECT_LT(empty, osd::kLargeLog - 1);
      t.omap_setkeys(kMeta, {{"0pad", bl(std::string(osd::kLargeLog + more - empty, 'p'))}});
      EXPECT_EQ(t.record_bound(), osd::kLargeLog + more);
      EXPECT_TRUE(osd::is_log(t.record_bound(), true));
      const int n = co_await fill_as_clients(*s);
      for (int i = n;; ++i) {  // until it would have to take from the slack, or from the second half
        store::Need need = co_await s->need(t);
        if (half) need.into_slack = s->slack() / 2 / 4096;
        if (co_await s->admit(need) != 0) break;
        Txn w;
        w.write(fill_name(i), 0, bl(std::string(64 << 10, 'w')));
        EXPECT_EQ(co_await s->commit(std::move(w)), 0);
      }
      osd::PgCommits c;
      Result a;
      start(c, *s, kPg, 'a', std::move(t), true, &a);
      co_await until([&] { return a.r != 1; });
      EXPECT_EQ(a.r, more < 0 ? 0 : -ENOSPC);
      if (more < 0 && !half) {
        EXPECT_LT(a.after, 0.3);
      } else {
        EXPECT_GE(a.after, 0.4) << "took what is for others";
      }
    });
}

// Many PGs write logs just below 1 MiB at once, on a store that clients have filled, beside one that is
// far too large. Half of what is left goes to what others have logged. The logs wait, and go in as room
// comes: each when there is some for it, whatever the others need.
class SmallLogsTest : public LogWaitTest, public ::testing::WithParamInterface<std::tuple<int, int, int>> {};
INSTANTIATE_TEST_SUITE_P(MiBEntriesPgs, SmallLogsTest,
                         ::testing::Values(std::tuple{256, 420, 40}, std::tuple{512, 420, 100}, std::tuple{256, 100, 100}));
TEST_P(SmallLogsTest, WaitForRoom) {
  const auto [mib, entries, pgs] = GetParam();
  const int kPgs = pgs;
  opts.log_size = 32 << 20;
  wait.limit = std::chrono::minutes(2);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(uint64_t(mib) << 20);
    auto pg = [](int i) { return spg_t(pg_t(i, 20)); };
    for (int i = 0; i < kPgs; ++i) {
      Txn t;
      t.create_collection(coll_t(pg(i)), 7);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    const int filled = co_await fill_as_clients(*s);
    const uint64_t slack = s->slack();
    osd::PgCommits c;
    std::vector<Result> r(kPgs);
    Result big;
    start(c, *s, kPg, 'L', log_txn(6000, 0, 0, "big"), true, &big);
    for (int i = 0; i < kPgs; ++i) {
      Txn t = log_txn(entries, 0, 0, "1", 1, ghobject_t(pg(i).make_pgmeta_oid()));
      EXPECT_LT(t.record_bound(), osd::kLargeLog);
      EXPECT_GT(t.record_bound(), entries * 2000u);
      const bool log = osd::is_log(t.record_bound(), true);
      start(c, *s, pg(i), 's', std::move(t), log, &r[i]);
    }
    auto in = [&] { return std::count_if(r.begin(), r.end(), [](auto& x) { return x.r == 0; }); };
    auto lost = [&] { return std::count_if(r.begin(), r.end(), [](auto& x) { return x.r < 0; }); };
    co_await until([&] {
      for (int i = 0; i < kPgs; ++i)
        if (r[i].r == 1 && !c.refused(pg(i))) return false;
      return true;
    });
    const int at_once = in();
    EXPECT_EQ(lost(), 0) << "the OSD would stop; " << at_once << " went in";
    EXPECT_GT(at_once, 0) << "what is left is not used at all";
    EXPECT_LT(at_once, kPgs) << "this tests nothing";
    int refused = 0;
    for (uint64_t n = 0; n < slack / 4 >> 20; ++n) {  // others' writes, which nobody can refuse
      Txn w;
      w.write(fill_name(1000000 + n), 0, bl(std::string(1 << 20, 'w')));
      if (co_await s->commit(std::move(w)) != 0) ++refused;
    }
    EXPECT_EQ(refused, 0);
    std::cerr << mib << " MiB, slack " << (slack >> 10) << " KiB: " << at_once << " logs at once, others lost " << refused << "\n";
    // Some room: some more, but not the large one.
    co_await unfill(*s, 0, 6);
    co_await until([&] { return in() > at_once || lost(); });
    EXPECT_EQ(big.r, 1);
    co_await unfill(*s, 6, std::min(filled, 2 * kPgs + 70));
    co_await until([&] { return in() + lost() == kPgs && big.r != 1; });
    EXPECT_EQ(in(), kPgs);
    EXPECT_EQ(big.r, 0);
    co_await all_done();
    EXPECT_FALSE(c.short_of_room());
    co_await sound(*s);
    co_await s->close();
  });
}

// The removal takes the log's place, and finds no room either: it has all of the log's
// divergent objects. At the limit nobody is told anything, as without a removal.
TEST_F(LogWaitTest, ARemovalThatFindsNoRoomEither) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const int removals = 1500;
    for (int i = 0; i < removals;) {
      Txn t;
      for (int k = 0; k < 100 && i < removals; ++k) t.touch(obj("d" + long_name(i++)));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await fill(*s, 0);
    for (int i = 0;; ++i) {
      Txn w;
      w.write(fill_name(100000 + i), 0, bl(std::string(4096, 'f')));
      if (co_await s->commit(std::move(w)) != 0) break;
    }
    osd::PgCommits c;
    Result a, b;
    Txn log = log_txn(1500, 0, 0, info_of(4499), 3000), del;
    for (int k = 0; k < removals; ++k) log.remove(obj("d" + long_name(k)));
    del.omap_setkeys(kMeta, {{std::string(info_key), bl(info_of(4499))}});
    start(c, *s, kPg, 'a', std::move(log), true, &a);
    co_await pass(ms(700));
    EXPECT_EQ(a.r, 1);
    removing = true;
    start(c, *s, kPg, 'b', std::move(del), false, &b);
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(dropped, 1) << "this tests nothing";
    EXPECT_EQ(a.r, -ENOSPC) << "this tests nothing";
    EXPECT_EQ(b.r, 1) << "told before the OSD can say why it stops";
    EXPECT_EQ(applied, "");
  });
}

// What waits behind the log is announced to the store only until the log is refused:
// a delete would wait for it, and make no room.
TEST_F(LogWaitTest, WhatIsBehindItDoesNotHoldUpDeletes) {
  wait.limit = std::chrono::minutes(2);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a, b;
    Txn next = log_txn(1500, 0, 0, "2", 3000);
    const store::Need n = co_await s->need(next);
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "1", 1000), true, &a);
    EXPECT_TRUE(c.waits(kPg));
    EXPECT_FALSE(c.refused(kPg)) << "this tests nothing";
    start(c, *s, kPg, 'b', std::move(next), true, &b, {}, s->announce(n));
    co_await until([&] { return c.refused(kPg); });
    Txn d;
    d.remove(fill_name(0));
    const store::Need frees = co_await s->need(d);
    EXPECT_TRUE(frees.frees());
    int r = 1;
    rt::spawn_fn([&]() -> rt::Task<void> { r = co_await s->admit(frees); });
    co_await until([&] { return r != 1; });
    EXPECT_EQ(r, 0);
    stopping = true;
    co_await all_done();
  });
}

// A log that fits is not refused for what comes behind it, whichever was there first.
TEST_F(LogWaitTest, WhatIsBehindItIsNotInItsWay) {
  wait.limit = ms(500);
  wait.every = std::chrono::minutes(1);
  for (const bool before : {false, true}) run([&]() -> rt::Task<void> {
    SCOPED_TRACE(before);
    said.clear();
    auto s = co_await make(256 << 20);
    co_await fill(*s, 40 << 20);
    osd::PgCommits c;
    Result w, a, b;
    Txn log = log_txn(1000, 0, 0, "1", 1000), next = log_txn(6000, 0, 0, "2", 3000);
    const store::Need n = co_await s->need(next);
    EXPECT_TRUE(s->has_room(co_await s->need(log)));
    if (before) {  // a large one, not a log, that both wait for
      ++running;
      c.start(kPg, true, [&]() -> rt::Task<void> {
        co_await pass(ms(20));
        c.large_done(kPg);
        --running;
      });
    }
    start(c, *s, kPg, 'a', std::move(log), true, &a);
    start(c, *s, kPg, 'b', std::move(next), true, &b, {}, s->announce(n));
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(a.r, 0);
    EXPECT_LT(a.after, 0.4) << "refused at first";
    stopping = true;
    co_await all_done();
    stopping = false;
  });
}

// Writes that other OSDs have in their logs already must go in, also while a large log is
// written: nobody can refuse them any more, and the OSD stops if there is no space.
// The log in several transactions, or in one.
class BesideLogTest : public LogWaitTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(InOne, BesideLogTest, ::testing::Bool());
TEST_P(BesideLogTest, WhatOthersHaveLoggedGoesIn) {
  const bool one = GetParam();
  if (one) opts.log_size = 64 << 20;
  wait.every = wait.pause = std::chrono::minutes(10);
  wait.limit = ms(300);
  int in = 0, refused_logs = 0, lost = 0;
  for (int left = 6; left <= 40; left += 1 + !one) run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    co_await fill(*s, uint64_t(left) << 20);
    Txn w;
    w.write(fill_name(100000), 0, bl(std::string(1 << 20, 'w')));
    if (!s->has_room(co_await s->need(w))) co_return;  // (its primary was told that it is full)
    osd::PgCommits c;
    Result a;
    int steps = 0, written = 1;
    auto write = [&] {
      ++running;
      rt::spawn_fn([&]() -> rt::Task<void> {
        Txn t;
        t.write(fill_name(100000 + written++), 0, bl(std::string(1 << 20, 'w')));
        if (co_await s->commit(std::move(t)) != 0) ++lost;
        --running;
      });
    };
    Staged how;
    how.after_commit = [&] {
      if (++steps == 8 || steps == 16) write();
      return true;
    };
    how.try_whole = one;
    Txn log = log_txn(3000, 0, 0, "1", 1000);
    EXPECT_LE(log.record_bound(), one ? s->max_record() : UINT64_MAX);
    start(c, *s, kPg, 'a', std::move(log), true, &a, how);
    if (one) {
      co_await until([&] { return a.r != 1 || c.refused(kPg); });
      write();
    }
    co_await all_done();
    if (one && a.r == 0) EXPECT_EQ(steps, 0);
    if (a.r == 0) ++in;
    else ++refused_logs;
    std::cerr << left << " MiB free: log " << a.r << ", steps " << steps << ", lost so far " << lost << "\n";
  });
  EXPECT_EQ(lost, 0);
  EXPECT_GT(in, 0);
  EXPECT_GT(refused_logs, 0) << "this tests nothing";
}

// The same with all the writes that this OSD has promised to take: far more than the slack. They
// come late in the log, when it was refused, or when it is in. Once the promises
// are over, a log that fits without them goes in.
class PromisedTest : public LogWaitTest, public ::testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(InOne, PromisedTest, ::testing::Bool());
TEST_P(PromisedTest, GoesInBesideALog) {
  const bool one = GetParam();
  constexpr int kPgs = 4;
  if (one) opts.log_size = 128 << 20;
  wait.every = std::chrono::minutes(10);  // (only the promises' end has it tried again)
  wait.limit = std::chrono::minutes(2);
  int at_once = 0, later = 0, never = 0, lost = 0, sent = 0;
  const std::vector<int> sizes = one ? std::vector<int>{4000, 10000, 11500, 12000, 12400, 12800, 13200}
                                     : std::vector<int>{3000, 8000, 11000, 12800, 13600, 18000};
  for (const int entries : sizes) {
    int steps = 0, all = 0;
    for (const bool dry : {true, false}) run([&]() -> rt::Task<void> {  // dry: how many steps it has
      said.clear();
      auto s = co_await make(one ? 384 << 20 : 256 << 20);
      co_await fill(*s, 60 << 20);
      osd::Promises<int> promises;
      rt::Clock::duration skew{};
      const uint64_t share = osd::room_share(s->fullness(), 0.97, s->data_size(), s->slack(), kPgs);
      if (!dry)
        for (int pg = 0; pg < kPgs; ++pg) promises.told(pg, share, rt::Clock::now());
      wait.leave = [&] { return promises.may_come(rt::Clock::now() + skew, 0); };
      bool came = dry;
      auto writes = [&] {
        if (std::exchange(came, true)) return;
        for (int n = 0; n < kPgs * int(share >> 20); ++n) {
          ++running, ++sent;
          rt::spawn_fn([&, n]() -> rt::Task<void> {
            Txn t;
            t.write(fill_name(100000 + n), 0, bl(std::string(1 << 20, 'w')));
            if (co_await s->commit(std::move(t)) != 0) ++lost;
            --running;
          });
        }
      };
      osd::PgCommits c;
      Result a;
      Staged how;
      steps = 0;
      how.after_commit = [&] {
        if (++steps == all - 2) writes();
        return true;
      };
      how.try_whole = one;
      if (dry) wait.limit = ms(0);
      else wait.limit = std::chrono::minutes(2);
      start(c, *s, kPg, 'a', log_txn(entries, 0, 0, "1", 1000), true, &a, how);
      co_await until([&] { return a.r != 1 || c.refused(kPg); });
      if (dry) {
        co_await all_done();
        all = steps;
        co_return;
      }
      const bool waited = a.r == 1;
      writes();
      co_await until([&] { return running == int(a.r == 1); });
      if (a.r == 1) {
        skew = osd::kPromised;  // they are over
        // Does it fit now, beside what came? Then it goes in; else it waits on.
        for (int i = 0; i < 1500 && a.r == 1; ++i) co_await pass(ms(1));
      }
      if (a.r == 0) ++(waited ? later : at_once);
      else ++never;
      std::cerr << entries << " entries: " << (a.r == 0 ? waited ? "in, later" : "in" : "waits") << ", lost " << lost
                << " of " << sent << "\n";
      stopping = true;
      co_await all_done();
      stopping = false;
      EXPECT_EQ(s->stats().ckpt_over, 0u);
    });
  }
  EXPECT_EQ(lost, 0);
  EXPECT_GT(sent, 10);
  EXPECT_GT(at_once, 0);
  EXPECT_GT(later, 0) << "waits on though the promises are over";
  EXPECT_GT(never, 0) << "this tests nothing";
  wait.leave = {};
}

// Primaries heard a share long ago and have written nothing since: each may still send one write.
// A log that fits leaves them the room, or they hear "full" first; then it goes in.
TEST_F(LogWaitTest, IdlePrimariesWritesGoInBesideALog) {
  constexpr int kPgs = 8;
  wait.every = std::chrono::minutes(10);
  wait.limit = std::chrono::minutes(2);
  int at_once = 0, later = 0, lost = 0;
  for (int left = 12; left <= 100; left += 8) run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    co_await fill(*s, uint64_t(left) << 20);
    osd::Promises<int> promises;
    rt::Clock::duration skew{};
    auto now = [&] { return rt::Clock::now() + skew; };
    for (int pg = 0; pg < kPgs; ++pg) promises.told(pg, 1 << 20, now());
    skew = std::chrono::minutes(5);
    bool told = false;
    wait.leave = [&] { return promises.may_come(now()); };
    wait.first = [&] {
      told = true;
      for (int pg = 0; pg < kPgs; ++pg) promises.told_full(pg, now());
    };
    osd::PgCommits c;
    Result a;
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "1", 1000), true, &a);
    co_await until([&] { return a.r != 1 || c.refused(kPg); });
    // They send it now, unless they have heard; or it was on its way as they did.
    for (int n = 0; n < kPgs; ++n) {
      ++running;
      rt::spawn_fn([&, n]() -> rt::Task<void> {
        Txn t;
        t.write(fill_name(100000 + n), 0, bl(std::string(4 << 20, 'w')));
        const store::Need need = co_await s->need(t);
        // (With too little for these alone their primaries were told so before.)
        if (left >= 60 && co_await s->commit(std::move(t)) != 0) ++lost;
        --running;
      });
    }
    co_await until([&] { return running == int(a.r == 1); });
    if (a.r == 0) ++at_once;
    else {
      EXPECT_TRUE(told);
      skew += std::chrono::seconds(5);
      for (int i = 0; i < 1500 && a.r == 1; ++i) co_await pass(ms(1));
      if (a.r == 0) ++later;
    }
    std::cerr << left << " MiB free: " << (told ? "told, " : "") << (a.r == 0 ? "in" : "waits") << ", lost " << lost << "\n";
    stopping = true;
    co_await all_done();
    stopping = false;
    co_await s->close();
  });
  EXPECT_EQ(lost, 0);
  EXPECT_GT(at_once, 0);
  EXPECT_GT(later, 0) << "this tests nothing";
  wait.leave = {};
  wait.first = {};
}

// Many primaries that heard a share long ago on 1 GiB, and then nothing for 5 minutes: 100 may still
// send 450 MiB, 300 more than the store has. A PG log goes in all the same, at once or once
// they have heard "full" and some seconds are over. All that send their write as the log is in, or waits, find the room for it.
struct IdleCase {
  int pgs, left, entries;  // MiB free
  bool send;
};
void PrintTo(const IdleCase& c, std::ostream* o) { *o << c.pgs << " PGs, " << c.left << " MiB free, " << c.entries << " entries"; }
class IdleLogTest : public LogWaitTest, public ::testing::WithParamInterface<IdleCase> {};
INSTANTIATE_TEST_SUITE_P(Idle, IdleLogTest,
                         ::testing::Values(IdleCase{100, 200, 1000, false}, IdleCase{100, 440, 1000, true}, IdleCase{100, 500, 1000, true},
                                           IdleCase{100, 700, 1000, true}, IdleCase{100, 500, 10000, true}, IdleCase{100, 700, 10000, true},
                                           IdleCase{100, 440, 10000, true}, IdleCase{100, 420, 10000, true},
                                           IdleCase{300, 600, 1000, false}, IdleCase{300, 600, 10000, false}),
                         [](auto& i) {
                           return std::to_string(i.param.pgs) + "PGs" + std::to_string(i.param.left) + "MiB" +
                                  std::to_string(i.param.entries) + (i.param.send ? "send" : "");
                         });
TEST_P(IdleLogTest, GoesIn) {
  const auto c = GetParam();
  wait.every = std::chrono::minutes(10);
  wait.limit = std::chrono::minutes(2);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(1 << 30);
    co_await fill(*s, uint64_t(c.left) << 20);
    osd::Promises<int> promises;
    rt::Clock::duration skew{};
    auto now = [&] { return rt::Clock::now() + skew; };
    for (int pg = 0; pg < c.pgs; ++pg) promises.told(pg, 1 << 20, now());
    skew = std::chrono::minutes(5);
    EXPECT_EQ(promises.may_come(now()), c.pgs * osd::kPeerWrite) << "silence does not end them";
    bool told = false;
    wait.leave = [&] { return promises.may_come(now()); };
    wait.first = [&] {
      told = true;
      promises.told_full(now());
    };
    osd::PgCommits commits;
    Result a;
    start(commits, *s, kPg, 'a', log_txn(c.entries, 0, 0, "1", 1000), true, &a);
    co_await until([&] { return a.r != 1 || commits.refused(kPg); });
    const bool waited = a.r == 1;
    EXPECT_EQ(waited, told);
    int lost = 0;
    if (c.send) {
      for (int n = 0; n < c.pgs; ++n) {
        ++running;
        rt::spawn_fn([&, n]() -> rt::Task<void> {
          Txn t;
          t.write(fill_name(100000 + n), 0, bl(std::string(4 << 20, 'w')));
          if (co_await s->commit(std::move(t)) != 0) ++lost;
          --running;
        });
      }
      co_await until([&] { return running == int(a.r == 1); });
    }
    EXPECT_EQ(lost, 0);
    if (waited) {
      for (int i = 0; i < 50; ++i) co_await pass(ms(1));
      EXPECT_EQ(a.r, 1) << "it did not wait for them";
      skew += std::chrono::seconds(5);
      EXPECT_EQ(promises.may_come(now()), 0u);
      // Without their writes there is room now: it only has to be written, which takes long on a busy
      // machine. With them it may be that it has to wait on.
      co_await at_most(std::chrono::seconds(c.send ? 1 : 15), [&] { return a.r != 1; });
      if (a.r == 1) {  // their writes took the room: deletes make it
        EXPECT_TRUE(c.send);
        for (int n = 0; n < c.pgs; ++n) {
          Txn t;
          t.remove(fill_name(100000 + n));
          EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        }
        for (int i = 0; i < 10000 && a.r == 1; ++i) co_await pass(ms(1));
      }
    }
    EXPECT_EQ(a.r, 0);
    std::cerr << c.pgs << " PGs, " << c.left << " MiB free, " << c.entries << " entries: " << (waited ? "waited" : "at once") << ", lost " << lost << "\n";
    stopping = true;
    co_await all_done();
    stopping = false;
    co_await s->close();
  });
  wait.leave = {};
  wait.first = {};
}

// A share that is told while the log is written, and refuses it, is waited for like one from
// before: until it is over.
TEST_F(LogWaitTest, AShareToldDuringTheTry) {
  wait.every = std::chrono::minutes(10);
  wait.limit = std::chrono::minutes(2);
  for (const bool during : {false, true}) run([&]() -> rt::Task<void> {
    SCOPED_TRACE(during);
    auto s = co_await make(256 << 20);
    co_await fill(*s, 60 << 20);
    bool told = !during, over = false;  // (not by the clock: it must not be over before the log is refused)
    wait.leave = [&] { return told && !over ? 40 << 20 : 0; };
    osd::PgCommits c;
    Result a;
    int steps = 0;
    Staged how;
    how.after_commit = [&] {
      if (++steps == 3) told = true;
      return true;
    };
    start(c, *s, kPg, 'a', log_txn(8000, 0, 0, "1", 1000), true, &a, how);
    co_await until([&] { return a.r != 1 || c.refused(kPg); });
    EXPECT_EQ(a.r, 1) << "this tests nothing";
    co_await pass(ms(100));
    EXPECT_EQ(a.r, 1) << "went in though the share is not over";
    over = true;
    co_await at_most(std::chrono::seconds(15), [&] { return a.r != 1; });
    EXPECT_EQ(a.r, 0) << "waits on though the share is over";
    stopping = true;
    co_await all_done();
    stopping = false;
  });
  wait.leave = {};
}

// What takes the place of the log of a PG that is removed makes the room: it may take
// what the log has to leave.
TEST_F(LogWaitTest, ARemovalNeedNotLeaveTheSlack) {
  wait.limit = std::chrono::minutes(2);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    osd::PgCommits c;
    Result a, b;
    co_await fill(*s, 4 << 20);
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, info_of(1000), 1), true, &a);
    co_await until([&] { return c.refused(kPg); });
    Txn t;
    t.omap_setkeys(kMeta, {{"_biginfo", bl(std::string(64 << 10, 'i'))}});
    EXPECT_FALSE(s->has_room(co_await s->need(t))) << "this tests nothing";
    start(c, *s, kPg, 'b', std::move(t), false, &b);
    removing = true;
    co_await until([&] { return a.r != 1 && b.r != 1; });
    EXPECT_EQ(a.r, 0);
    EXPECT_EQ(b.r, 0);
    EXPECT_EQ(dropped, 1);
    EXPECT_EQ(omap(*s, kMeta)["_biginfo"].size(), 64u << 10);
  });
}

// One log goes in with its last try, and the PG's next one is refused: it has a clock of
// its own. And the first one's end does not hide that the next one waits.
TEST_F(LogWaitTest, TheNextLogHasItsOwnClock) {
  wait.every = wait.pause = std::chrono::minutes(10);
  wait.limit = ms(3000);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const int n = co_await fill(*s, 5 << 20);
    osd::PgCommits c;
    Result a, b;
    const auto t0 = rt::Clock::now();
    start(c, *s, kPg, 'a', log_txn(1000, 0, 0, "1", 1000), true, &a);
    start(c, *s, kPg, 'b', log_txn(12000, 0, 0, "2", 3000), true, &b);
    co_await pass(wait.limit - ms(1500));  // (time enough for the deletes on a busy machine)
    EXPECT_EQ(a.r, 1);
    co_await unfill(*s, 0, std::min(n, 15));
    co_await until([&] { return a.r != 1; });
    EXPECT_EQ(a.r, 0);
    co_await until([&] { return b.r != 1 || c.refused(kPg); });  // (its first try takes a while)
    co_await pass(ms(700));
    EXPECT_EQ(b.r, 1) << "gave up with the clock of the one before";
    EXPECT_TRUE(c.short_of_room());
    co_await until([&] { return b.r != 1; });
    EXPECT_EQ(b.r, -ENOSPC);
    // The first one went in with its last try, at its limit, and the clock of this one began after
    // that: two whole waits, one after the other. (Not by a.after: that is once the first one is on
    // the disk, some time later.)
    EXPECT_GE(rt::Clock::now() - t0, 2 * wait.limit);
  });
}

// The next start knows of it, for as long as it is so.
TEST_F(LogWaitTest, TheNoteHoldsUntilThereIsRoom) {
  int n = 0;
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_FALSE(co_await osd::noted_short(*s));
    n = co_await fill(*s, 0);  // to the brim
    const store::Need log = co_await s->need(log_txn(1500, 0, 0, "new"));
    EXPECT_EQ(co_await osd::note_short(*s, kPg, log), -ENOENT) << "the store does not have it";
    EXPECT_FALSE(co_await osd::noted_short(*s));
    for (auto& pg : {kPg, other}) {
      EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
      EXPECT_EQ(co_await osd::note_short(*s, pg, log), 0);
    }
  });  // the stop
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    std::string pgs;
    const auto need = co_await osd::noted_short(*s, &pgs);
    EXPECT_TRUE(need);
    if (!need) co_return;
    EXPECT_EQ(pgs, stringify(kPg) + ", " + stringify(other));
    EXPECT_GT(need->size(), 2u * 2 * 1500 * 2048) << "not of both";
    EXPECT_FALSE(s->has_room(*need));
    // One is removed, and an older build writes the other one's log: they do not count.
    Txn gone;
    gone.remove(other.make_pgmeta_oid());
    EXPECT_EQ(co_await s->commit(std::move(gone)), 0);
    const auto one = co_await osd::noted_short(*s, &pgs);
    EXPECT_TRUE(one);
    if (one) EXPECT_EQ(one->size(), need->size() / 2);
    EXPECT_EQ(pgs, stringify(kPg));
    EXPECT_EQ(co_await s->commit(info_txn(kPg, 11)), 0);
    EXPECT_FALSE(co_await osd::noted_short(*s));
    EXPECT_EQ(co_await s->commit(info_txn(kPg, 10)), 0);
    EXPECT_TRUE(co_await osd::noted_short(*s));
    co_await unfill(*s, 0, n);
    for (int i = 0; i < 1000 && !s->has_room(*need); ++i) co_await pass(ms(5));
    EXPECT_TRUE(s->has_room(*need));
    EXPECT_EQ(co_await osd::forget_short(*s), 0);
    EXPECT_FALSE(co_await osd::noted_short(*s));
    EXPECT_EQ(leftovers(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// The next start boots once the logs fit in the way they are written, not only once they would in
// one transaction: with long names that asks for six times the log, here for more than the store
// has (#213). And then they do go in, also beside each other, while checkpoints run, and with old
// keys that are copied: or the OSD would boot, stop after 2 minutes, and boot again, without end.
struct FitsCase {
  const char* name;
  int logs, entries;
  int old_pairs;  // of 2000 bytes, that the log does not change
  bool checkpoints;
  // Else, with entries = 0: as many as make a log of so many KiB. One step of it can be most of the
  // log, or all, and asks for the same as the log does in one transaction.
  uint64_t log_kib = 0;
  uint64_t store_mib = 256;
  bool tight = true;  // small steps, see StagedCommit::run() (false: there must be none)
  size_t names = 2048;
  bool same_keys = false;  // the old log has the same keys: all of them are written again
};
class NoteFitsTest : public LogWaitTest, public ::testing::WithParamInterface<FitsCase> {};
INSTANTIATE_TEST_SUITE_P(Logs, NoteFitsTest,
                         ::testing::Values(FitsCase{"One", 1, 5000, 0, false}, FitsCase{"OneAndCheckpoints", 1, 5000, 0, true},
                                           FitsCase{"TwoAndCheckpoints", 2, 3500, 0, true},
                                           FitsCase{"OldKeysThatStay", 1, 4000, 10000, true},
                                           FitsCase{"TwoWithOldKeys", 2, 2000, 5000, true},
                                           FitsCase{"Of1MiB", 1, 0, 0, false, 1024}, FitsCase{"Of1536KiB", 1, 0, 0, false, 1536},
                                           FitsCase{"Of2MiB", 1, 0, 0, false, 2048}, FitsCase{"Of3MiB", 1, 0, 0, false, 3072},
                                           FitsCase{"Of5MiB", 1, 0, 0, false, 5120},
                                           FitsCase{"Of1MiBNotTight", 1, 0, 0, false, 1024, 1024, false},
                                           FitsCase{"Of1536KiBNotTight", 1, 0, 0, false, 1536, 1024, false},
                                           FitsCase{"Of2MiBNotTight", 1, 0, 0, false, 2048, 1024, false},
                                           FitsCase{"Of3MiBNotTight", 1, 0, 0, false, 3072, 1024, false},
                                           FitsCase{"Of4MiBNotTight", 1, 0, 0, false, 4096, 1024, false},
                                           FitsCase{"Of7MiB", 1, 0, 0, false, 7168},
                                           FitsCase{"TwoOf2MiBNotTight", 2, 0, 0, false, 2048, 1024, false},
                                           FitsCase{"TwoOf2MiB", 2, 0, 0, true, 2048},
                                           // No record of the store's log takes it. In one transaction it
                                           // would need less than in several, with the old keys.
                                           FitsCase{"NotInOneRecord", 1, 20000, 10000, true, 0, 256, true, 60},
                                           FitsCase{"OldLogOfTheSameKeys", 1, 3500, 0, true, 0, 256, true, 2048, true}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(NoteFitsTest, AndThenTheyGoIn) {
  const FitsCase k = GetParam();
  std::vector<spg_t> pgs{kPg, other};
  pgs.resize(k.logs);
  int entries = k.entries;
  if (!entries) {
    entries = 100;
    for (uint64_t is; (is = log_txn(entries, 0, entries, "new", 1000, kMeta, k.names).record_bound()) < k.log_kib << 10;)
      entries = std::max(entries + 1, int(uint64_t(entries) * (k.log_kib << 10) / is));
  }
  auto log_of = [&](const spg_t& pg) { return log_txn(entries, 0, entries, "new", 1000, pg.make_pgmeta_oid(), k.names); };
  int n = 0;
  wait.limit = ms(300);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(k.store_mib << 20);
    for (auto& pg : pgs) {
      if (k.same_keys) {
        const ghobject_t meta = pg.make_pgmeta_oid();
        EXPECT_EQ(co_await store::commit_staged(*s, log_txn(entries, 0, entries, info_of(10), 1000, meta), Staged{meta, kGuard}), 0);
      }
      EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
      for (int i = 0; i < k.old_pairs; i += 200) {
        std::map<std::string, ceph::bufferlist> kv;
        for (int j = i; j < i + 200; ++j) kv["zz" + std::to_string(100000 + j)] = bl(std::string(2000, 'x'));
        Txn t;
        t.omap_setkeys(ghobject_t(pg.make_pgmeta_oid()), std::move(kv));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
    }
    n = co_await fill(*s, 8 << 20);
    for (auto& pg : pgs) {
      osd::PgCommits c;
      Result a;
      need.reset();
      start(c, *s, pg, 'a', log_of(pg), true, &a);
      co_await until([&] { return a.r != 1; });
      EXPECT_EQ(a.r, -ENOSPC) << "this tests nothing";
      EXPECT_TRUE(need);
      if (!need) co_return;
      EXPECT_GE(need->bytes_in_several, osd::kLargeLog);
      EXPECT_GE(need->old.stay, uint64_t(k.old_pairs) * 2000);
      EXPECT_GE(need->old.all, need->old.stay);
      EXPECT_EQ(co_await osd::note_short(*s, pg, *need), 0);
    }
    co_await s->close();
  });
  run([&]() -> rt::Task<void> {
    auto s = co_await open();
    auto noted = co_await osd::noted_short(*s);
    EXPECT_TRUE(noted);
    if (!noted) co_return;
    if (k.same_keys) {
      EXPECT_GT(noted->keys, 1000u) << "this tests nothing";
      EXPECT_LE(noted->step.keys, 8u) << "a step does not change the old leaves";
    }
    EXPECT_FALSE(noted->fits(*s));
    int gone = 0;
    while (!noted->fits(*s) && gone < n) {
      co_await unfill(*s, gone, gone + 1);
      ++gone;
      if (gone % 8 == 0) co_await s->checkpoint();
    }
    co_await s->checkpoint();
    EXPECT_TRUE(noted->fits(*s)) << "stays down on a store with " << (room(*s) >> 20) << " MiB free";
    if (k.entries && k.names < 100) EXPECT_GT(noted->largest_log, s->max_record()) << "this tests nothing";
    else if (k.entries) EXPECT_FALSE(s->has_room(*noted)) << "this tests nothing: they fit in one";
    if (!noted->fits(*s)) co_return;
    // As little as that lets it boot with.
    for (; gone > 0; --gone) {
      Txn t;
      t.write(fill_name(gone - 1), 0, bl(std::string(1 << 20, 'f')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (noted->fits(*s)) continue;
      co_await unfill(*s, gone - 1, gone);
      co_await s->checkpoint();
      break;
    }
    for (int small = 10000; noted->fits(*s); ++small) {
      Txn t;
      t.write(fill_name(small), 0, bl(std::string(64 << 10, 'f')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (noted->fits(*s)) continue;
      co_await unfill(*s, small, small + 1);
      co_await s->checkpoint();
      break;
    }
    EXPECT_TRUE(noted->fits(*s));
    if (!k.tight) {
      const auto st = s->stats();
      const uint64_t more = store::kOmapTakes * log_of(kPg).record_bound(), used = st.data_bytes_used + st.index_bytes;
      EXPECT_LE(used + more + 2 * (st.index_bytes + more), st.data_bytes_total) << "this tests something else";
    }
    wait.limit = std::chrono::seconds(4);
    osd::PgCommits c;
    std::vector<Result> res(pgs.size());
    for (size_t i = 0; i < pgs.size(); ++i) start(c, *s, pgs[i], char('a' + i), log_of(pgs[i]), true, &res[i]);
    bool ended = !k.checkpoints;
    int checkpoints = 0;
    if (k.checkpoints) rt::spawn_fn([&]() -> rt::Task<void> {
      for (int i = 0; running; ++i) {
        Txn t;
        t.omap_setkeys(ghobject_t(fill_name(n)), {{"c" + std::to_string(i % 500), bl(std::string(300, 'c'))}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        co_await s->checkpoint();
        ++checkpoints;
        co_await pass(ms(1));
      }
      ended = true;
    });
    co_await all_done();
    co_await until([&] { return ended; });
    for (auto& r : res) EXPECT_EQ(r.r, 0) << "it would boot, and stop again";
    if (k.checkpoints) EXPECT_GT(checkpoints, k.entries ? 3 : 0);  // (small logs are soon in)
    EXPECT_EQ(co_await osd::forget_short(*s), 0);
    co_await sound(*s);
    co_await s->close();
  });
}

// What the logs of a note need together: small ones as before, each in one transaction; of large ones
// what each adds, and once what the largest takes meanwhile. And notes of builds that did not
// say how a log goes in: by its size, a byte below and at that of a large one.
TEST_F(LogWaitTest, WhatNotedLogsNeedInSeveral) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    const spg_t third(pg_t(9, 1));
    for (auto& pg : {kPg, other, third}) EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
    store::Need whole;
    whole.keys = 5;
    whole.pairs = 100;
    whole.bytes = 4 << 20;
    const uint64_t small = Txn::kRecordBase + whole.bytes - 40 * whole.pairs;  // (Need has 48 for each pair, the record 8)
    // One that goes in one, or not at all.
    EXPECT_EQ(co_await osd::note_short(*s, kPg, whole), 0);
    auto got = co_await osd::noted_short(*s);
    EXPECT_TRUE(got);
    if (!got) co_return;
    EXPECT_EQ(got->in_several.blocks, (3 * small + 4095) / 4096);
    EXPECT_EQ(got->step.bytes, whole.bytes);
    EXPECT_EQ(got->step.pairs, whole.pairs);
    EXPECT_EQ(got->largest_log, 0u);
    // And two large ones.
    constexpr uint64_t kMiB = 1 << 20;
    EXPECT_EQ(co_await osd::note_short(*s, other, {whole, 10 * kMiB, {.all = 6 * kMiB, .stay = 2 * kMiB}}), 0);
    EXPECT_EQ(co_await osd::note_short(*s, third, {whole, 5 * kMiB, {.all = 50 * kMiB, .stay = 0}}), 0);
    got = co_await osd::noted_short(*s);
    EXPECT_TRUE(got);
    if (!got) co_return;
    EXPECT_EQ(got->bytes, 3 * whole.bytes);
    EXPECT_EQ(got->largest_log, 10 * kMiB);
    // They add 2 * (12 - 6) and nothing; the peaks are 36 - 12 and 15.
    EXPECT_EQ(got->in_several.blocks, (3 * small + 36 * kMiB + 4095) / 4096);
    // Before the last step of 2 MiB: 2 * (12 - 2), or 2 * (5 - 2), and what the others add.
    EXPECT_EQ(got->step.blocks, (3 * small + 20 * kMiB + 4095) / 4096);

    // Of an older build.
    const auto log = osd::stored_log(*s, kPg);
    EXPECT_TRUE(log);
    if (!log) co_return;
    for (const bool all : {false, true}) {  // with all that main 5d0d2af wrote, or before #167
      const uint64_t least = osd::kLargeLog - Txn::kRecordBase + (all ? 40 * 1000 : 0);
      for (const uint64_t bytes : {least - 1, least}) {
        ceph::bufferlist b;
        encode(log->first, b);
        encode(log->second, b);
        encode(uint64_t(0), b);
        encode(uint64_t(5), b);
        encode(bytes, b);
        if (all) for (int i = 0; i < 8; ++i) encode(uint64_t(i ? 0 : 1000), b);  // (first the pairs)
        Txn t;
        t.omap_rmkeys(osd::short_note_oid(), {stringify(other), stringify(third)});
        t.omap_setkeys(osd::short_note_oid(), {{stringify(kPg), std::move(b)}});
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
        got = co_await osd::noted_short(*s);
        EXPECT_TRUE(got);
        if (!got) co_return;
        EXPECT_EQ(got->bytes, bytes);
        EXPECT_EQ(got->largest_log, bytes < least ? 0 : osd::kLargeLog);
        EXPECT_EQ(got->in_several.blocks, 3 * osd::kLargeLog / 4096);
      }
    }
    co_await s->close();
  });
}

// Two logs begin at once with room for one. The one that has to wait is noted with what it needs, not
// with the room that the other one took: once there is so much again, the OSD boots, and it goes in.
TEST_F(LogWaitTest, TheNoteOfALogBehindAnother) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (auto& pg : {kPg, other}) EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
    auto log_of = [&](const spg_t& pg) { return log_txn(7200, 0, 7200, "new", 1000, pg.make_pgmeta_oid()); };
    const uint64_t bytes = log_of(kPg).record_bound();
    const int n = co_await fill(*s, 15 * bytes / 4);  // (what both had free as they began never comes back)
    Result a, b;
    {
      osd::PgCommits c;
      wait.limit = ms(1500);
      start(c, *s, kPg, 'a', log_of(kPg), true, &a);
      start(c, *s, other, 'b', log_of(other), true, &b);
      co_await until([&] { return b.r != 1; });
      EXPECT_EQ(a.r, 0) << "this tests something else";
      EXPECT_EQ(b.r, -ENOSPC) << "this tests nothing";
      EXPECT_TRUE(need);
      if (!need) co_return;
      EXPECT_EQ(co_await osd::note_short(*s, other, *need), 0);
    }
    EXPECT_GE(co_await store::recover_staged(*s), 0);  // (as the next start does)
    const auto noted = co_await osd::noted_short(*s);
    EXPECT_TRUE(noted);
    if (!noted) co_return;
    EXPECT_FALSE(noted->fits(*s));
    for (int gone = 0; gone < n && !(s->has_room(noted->in_several) && s->has_room(noted->step)); ++gone) {
      co_await unfill(*s, gone, gone + 1);
      if (gone % 4 == 3) co_await s->checkpoint();
    }
    co_await s->checkpoint();
    EXPECT_TRUE(s->has_room(noted->in_several) && s->has_room(noted->step)) << "this tests nothing: " << (room(*s) >> 20);
    EXPECT_TRUE(noted->fits(*s)) << "stays down with " << (room(*s) >> 20) << " MiB free, for a log of " << (bytes >> 20);
    osd::PgCommits c;
    b = {};
    start(c, *s, other, 'b', log_of(other), true, &b);
    co_await all_done();
    EXPECT_EQ(b.r, 0);
    co_await s->close();
  });
}

// Many logs just below 1 MiB with long names: each is a transaction of its own, so the bounds for
// one are not all needed at once. Together they are more than the store has.
TEST_F(LogWaitTest, ManySmallNotedLogsGoIn) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    int entries = 100;
    while (log_txn(entries + 1, 0, entries + 1, "new", 1000).record_bound() < osd::kLargeLog) ++entries;
    std::vector<spg_t> pgs;
    for (int i = 0; i < 40; ++i) pgs.push_back(spg_t(pg_t(1 + 4 * i, 1)));
    auto log_of = [&](const spg_t& pg) { return log_txn(entries, 0, entries, "new", 1000, pg.make_pgmeta_oid()); };
    for (auto& pg : pgs) {
      EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
      EXPECT_EQ(co_await osd::note_short(*s, pg, co_await s->need(log_of(pg))), 0);
    }
    const auto noted = co_await osd::noted_short(*s);
    EXPECT_TRUE(noted);
    if (!noted) co_return;
    EXPECT_FALSE(s->has_room(*noted)) << "this tests nothing";
    EXPECT_TRUE(noted->fits(*s)) << "stays down with an empty store";
    int n = 0;
    for (; noted->fits(*s); ++n) {
      Txn t;
      t.write(fill_name(n), 0, bl(std::string(1 << 20, 'f')));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    co_await unfill(*s, n - 1, n);
    co_await s->checkpoint();
    EXPECT_TRUE(noted->fits(*s));
    wait.limit = std::chrono::seconds(8);
    osd::PgCommits c;
    std::vector<Result> res(pgs.size());
    for (size_t i = 0; i < pgs.size(); ++i) start(c, *s, pgs[i], 'a', log_of(pgs[i]), true, &res[i]);
    co_await all_done();
    for (auto& r : res) EXPECT_EQ(r.r, 0) << "it would boot, and stop again";
    co_await s->close();
  });
}

// Should the reckoning be too low all the same, the OSD does not boot and stop without end: each time
// that it booted by the note and the log was refused, the next one asks for more of all of it.
TEST_F(LogWaitTest, WhatWasRefusedNeedsMoreRoom) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(info_txn(kPg, 10)), 0);
    for (const bool large : {false, true}) {
      store::Need whole;
      whole.keys = 5;
      whole.bytes = 900 << 10;
      const osd::LogNeed first(whole, large ? 2 << 20 : 0);
      osd::LogNeed now = first;
      int boots = 0;
      std::optional<osd::NotedNeed> noted;
      for (; boots < 100; ++boots) {
        EXPECT_EQ(co_await osd::note_short(*s, kPg, now), 0);
        noted = co_await osd::noted_short(*s);
        EXPECT_TRUE(noted);
        if (!noted) co_return;
        EXPECT_EQ(noted->logs.size(), 1u);
        if (!noted->fits(*s)) break;
        now = first;  // (the log is the same)
        now.more_than(noted->logs.at(kPg));
      }
      EXPECT_GT(boots, 1);
      EXPECT_LT(boots, 60) << "an eighth more each time: from 1 MiB to all of the store";
      // A smaller log than was noted needs no less; a larger one goes by its own size.
      osd::LogNeed larger(whole, large ? 1 << 30 : 0);
      larger.bytes = 1 << 30;
      larger.more_than(noted->logs.at(kPg));
      EXPECT_EQ(larger.bytes, (uint64_t(1) << 30) / 8 * 9 + 4096);
      EXPECT_EQ(larger.bytes_in_several, large ? larger.bytes : 0);
    }
    co_await s->close();
  });
}

// A log just below 1 MiB goes in one, or not at all: the note says so.
TEST_F(LogWaitTest, TheNoteOfASmallLog) {
  wait.limit = ms(200);
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    EXPECT_EQ(co_await s->commit(info_txn(kPg, 10)), 0);
    int n = co_await fill(*s, 0);
    for (int turn = 0; turn < 4; ++turn) {  // also what checkpoints give back
      for (int r = 0; r == 0; ++n) {
        Txn t;
        t.write(fill_name(n), 0, bl(std::string(16 << 10, 'f')));
        r = co_await s->commit(std::move(t));
      }
      co_await s->checkpoint();
    }
    for (const bool large : {false, true}) {
      int entries = 200;
      while (log_txn(entries + 1, 0, 0, "new", 1000).record_bound() < osd::kLargeLog) ++entries;
      Txn t = log_txn(entries + large, 0, 0, "new", 1000);
      const uint64_t bound = t.record_bound();
      osd::PgCommits c;
      Result a;
      need.reset();
      start(c, *s, kPg, 'a', std::move(t), true, &a);
      co_await until([&] { return a.r != 1; });
      EXPECT_EQ(a.r, -ENOSPC) << "this tests nothing";
      EXPECT_TRUE(need);
      if (need) EXPECT_EQ(need->bytes_in_several, large ? bound : 0);
    }
    co_await s->close();
  });
}

// All of the need comes back, also the large pairs; and a note of a build that did not
// write those (before #167) still counts, with what it has.
TEST_F(LogWaitTest, TheNoteKeepsTheWholeNeed) {
  run([&]() -> rt::Task<void> {
    auto s = co_await make(256 << 20);
    for (auto& pg : {kPg, other}) EXPECT_EQ(co_await s->commit(info_txn(pg, 10)), 0);
    store::Need need;
    need.blocks = 1;
    need.keys = 20;
    need.bytes = 300;
    need.pairs = 4000;
    need.large = 50000;
    need.held = 600000;
    need.counts = 7;
    need.largest = 8000;
    need.longest = 5009;
    need.longs = 30;
    need.long_bytes = 90000;
    EXPECT_EQ(co_await osd::note_short(*s, kPg, need), 0);
    auto got = co_await osd::noted_short(*s);
    EXPECT_TRUE(got);
    if (!got) co_return;
    EXPECT_EQ(got->blocks, 1u);
    EXPECT_EQ(got->keys, 20u);
    EXPECT_EQ(got->bytes, 300u);
    EXPECT_EQ(got->pairs, 4000u);
    EXPECT_EQ(got->large, 50000u);
    EXPECT_EQ(got->held, 600000u);
    EXPECT_EQ(got->counts, 7u);
    EXPECT_EQ(got->largest, 8000u);
    EXPECT_EQ(got->longest, 5009u);
    EXPECT_EQ(got->longs, 30u);
    EXPECT_EQ(got->long_bytes, 90000u);

    const auto log = osd::stored_log(*s, other);
    EXPECT_TRUE(log);
    if (!log) co_return;
    ceph::bufferlist old;
    encode(log->first, old);
    encode(log->second, old);
    encode(need.blocks, old);
    encode(need.keys, old);
    encode(need.bytes, old);
    Txn t;
    t.omap_setkeys(osd::short_note_oid(), {{stringify(other), std::move(old)}});
    EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    std::string pgs;
    got = co_await osd::noted_short(*s, &pgs);
    EXPECT_TRUE(got);
    if (!got) co_return;
    EXPECT_EQ(pgs, stringify(kPg) + ", " + stringify(other));
    EXPECT_EQ(got->keys, 40u);
    EXPECT_EQ(got->bytes, 600u);
    EXPECT_EQ(got->pairs, 4000u) << "of the newer one only";
    EXPECT_EQ(got->large, 50000u);
    EXPECT_EQ(got->longest, 5009u);
    EXPECT_EQ(got->longs, 30u);
    EXPECT_EQ(got->long_bytes, 90000u);
    co_await s->close();
  });
}

TEST(ShortNote, WhenTheOsdMayBoot) {
  for (int i = 0; i < 16; ++i) EXPECT_TRUE(osd::may_boot(false, i & 8, i & 1, i & 2, i & 4));
  for (int i = 0; i < 8; ++i) EXPECT_TRUE(osd::may_boot(true, true, i & 1, i & 2, i & 4)) << "asked for";
  EXPECT_FALSE(osd::may_boot(true, false, false, false, false));
  EXPECT_FALSE(osd::may_boot(true, false, false, false, true)) << "in: PGs would give it their logs";
  EXPECT_FALSE(osd::may_boot(true, false, true, true, false)) << "the boot marks it in again";
  EXPECT_TRUE(osd::may_boot(true, false, true, true, true));
  EXPECT_TRUE(osd::may_boot(true, false, true, false, false)) << "out by hand";
}

}  // namespace
