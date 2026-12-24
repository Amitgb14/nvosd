// The prior version in PG log entries (osd/prior_version.h), by what Ceph's PGLog
// makes of them: an OSD with writes that no other has merges the others' log.
#include <gtest/gtest.h>

#include <functional>
#include <map>
#include <random>
#include <set>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/PGLog.h"
#include "osd/prior_version.h"

using namespace nvosd;

namespace {

const spg_t kPg(pg_t(0, 1));
hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 3, 1, ""); }

// One OSD's PG: its log, and which objects it has, at which version.
struct Copy {
  std::list<pg_log_entry_t> entries;
  eversion_t tail, head;
  std::map<hobject_t, eversion_t> objects;
  bool old_build = false;  // writes entries as builds before this did

  PGLog::IndexedLog log() const {
    auto e = entries;
    return PGLog::IndexedLog(head, tail, head, head, std::move(e), std::list<pg_log_dup_t>());
  }
  pg_log_entry_t write(const std::string& name, epoch_t epoch, bool remove = false) {
    const hobject_t o = obj(name);
    const eversion_t v(epoch, head.version + 1);
    const eversion_t prior = old_build ? head : osd::prior_version(log(), o, objects.contains(o));
    entries.emplace_back(remove ? pg_log_entry_t::DELETE : pg_log_entry_t::MODIFY, o, v, prior, v.version,
                         osd_reqid_t(entity_name_t::CLIENT(1), 0, v.version), utime_t(), 0);
    if (remove) objects.erase(o);
    else objects[o] = v;
    head = v;
    return entries.back();
  }
  void remove(const std::string& name, epoch_t epoch) { write(name, epoch, true); }
  void trim(size_t leave) {
    while (entries.size() > leave) {
      tail = entries.front().version;
      entries.pop_front();
    }
  }
  eversion_t prior() const { return entries.back().prior_version; }
};

struct Removes : PGLog::LogEntryHandler {
  std::set<hobject_t> gone;
  void rollback(const pg_log_entry_t&) override { ADD_FAILURE() << "rollback"; }
  void rollforward(const pg_log_entry_t&) override {}
  void trim(const pg_log_entry_t&) override {}
  void trim_after_remove(const pg_log_entry_t&) override {}
  void remove(const hobject_t& o) override { gone.insert(o); }
  void try_stash(const hobject_t&, version_t) override {}
  void partial_write(pg_info_t*, eversion_t, const pg_log_entry_t&) override {}
};

class PriorVersion : public ::testing::Test {
 protected:
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  const NoDoutPrefix dpp{cct.get(), ceph_subsys_osd};
  const pg_shard_t kAuth{1, shard_id_t::NO_SHARD}, kBack{2, shard_id_t::NO_SHARD};

  static pg_info_t info(const Copy& c) {
    pg_info_t i(kPg);
    i.last_update = i.last_complete = c.head;
    i.log_tail = c.tail;
    i.last_backfill = hobject_t::get_max();
    return i;
  }
  static pg_log_t plain(const Copy& c) { return c.log(); }

  // `back` returns with its log: it merges auth's, and auth looks at its. What
  // either finds missing on `back` can be recovered from auth, and once it is,
  // both have the same.
  void merge(Copy back, const Copy& auth, bool correct = false) {
    Copy theirs = auth;
    if (correct) {
      osd::correct_prior_versions(back.entries, back.tail);
      osd::correct_prior_versions(theirs.entries, theirs.tail);
    }
    {  // auth is the primary
      pg_info_t oinfo = info(back);
      pg_missing_t missing;
      missing.may_include_deletes = true;
      PGLog log(cct.get());
      load(log, theirs);
      log.proc_replica_log(oinfo, plain(back), missing, kBack, kAuth, false);
      // (As PeeringState::activate(): then what we did since.)
      for (auto& e : theirs.entries)
        if (e.version > oinfo.last_update) missing.add_next_event(e, pg_pool_t(), shard_id_t::NO_SHARD);
      for (auto& [o, item] : missing.get_items()) {
        EXPECT_LE(item.need, auth.head) << o << " as the primary sees it";
        if (!item.is_delete()) {
          EXPECT_TRUE(auth.objects.contains(o)) << o << " as the primary sees it";
        }
      }
    }
    pg_info_t oinfo = info(theirs), mine = info(back);
    Removes h;
    PGLog log(cct.get());
    load(log, back);
    pg_pool_t pool;
    bool dirty = false, big = false;
    log.merge_log(oinfo, plain(theirs), kAuth, mine, pool, kBack, &h, dirty, big, false);
    EXPECT_EQ(mine.last_update, auth.head);
    auto has = back.objects;
    for (auto& o : h.gone) has.erase(o);
    for (auto& [o, item] : log.get_missing().get_items()) {
      if (item.is_delete()) {
        EXPECT_FALSE(auth.objects.contains(o)) << o;
        has.erase(o);
        continue;
      }
      const auto it = auth.objects.find(o);
      if (it == auth.objects.end()) {
        ADD_FAILURE() << o << " is looked for at " << item.need << ", and there is none";
        continue;
      }
      EXPECT_TRUE(item.need == it->second || (it->second <= auth.tail && item.need <= auth.tail))
          << o << " needs " << item.need << ", is at " << it->second;
      has[o] = it->second;
    }
    EXPECT_EQ(has, auth.objects);
  }

 private:
  struct Access : PGLog {
    static IndexedLog& log_of(PGLog& p) { return p.*(&Access::log); }
    static pg_missing_tracker_t& missing_of(PGLog& p) { return p.*(&Access::missing); }
  };
  static void load(PGLog& p, const Copy& c) {
    Access::log_of(p) = c.log();
    Access::missing_of(p).may_include_deletes = true;
  }
};

// Common to both: a, b, c exist; d was deleted.
Copy common(bool old_build = false) {
  Copy c;
  c.old_build = old_build;
  for (auto n : {"a", "b", "c", "d"}) c.write(n, 1);
  c.remove("d", 1);
  return c;
}

TEST_F(PriorVersion, IsTheObjects) {
  Copy c;
  c.write("a", 1);
  EXPECT_EQ(c.prior(), eversion_t()) << "the first of all";
  c.write("b", 1);
  EXPECT_EQ(c.prior(), eversion_t()) << "a new object";
  c.write("a", 1);
  EXPECT_EQ(c.prior(), eversion_t(1, 1));
  c.write("a", 2);  // several in flight: each has the one before, not the last committed
  EXPECT_EQ(c.prior(), eversion_t(1, 3));
  c.remove("a", 2);
  EXPECT_EQ(c.prior(), eversion_t(2, 4));
  c.write("a", 2);
  EXPECT_EQ(c.prior(), eversion_t()) << "made again";
  c.trim(1);
  c.write("b", 2);
  EXPECT_EQ(c.prior(), c.tail) << "its entry is trimmed";
  c.write("n", 2);
  EXPECT_EQ(c.prior(), eversion_t());
  c.trim(0);
  c.write("a", 2);
  EXPECT_EQ(c.prior(), c.tail) << "an empty log";
  Copy odd;  // an object, and a log that never had it: not taken for new
  odd.objects[obj("x")] = eversion_t(1, 1);
  odd.write("x", 1);
  EXPECT_NE(odd.prior(), eversion_t());
}

struct Case {
  const char* name;
  std::function<void(Copy&)> alone;   // what only the OSD that comes back has
  std::function<void(Copy&)> others;  // what they did meanwhile
};
void PrintTo(const Case& c, std::ostream* out) { *out << c.name; }
void nothing(Copy&) {}
void goes_on(Copy& c) { c.write("other", 3); }
const Case kCases[] = {
    {"Created", [](Copy& c) { c.write("n", 2); }, goes_on},
    {"CreatedLastOfAll", [](Copy& c) { c.write("n", 2); }, nothing},
    {"CreatedWrittenTwice", [](Copy& c) { for (int i = 0; i < 3; ++i) c.write("n", 2); }, goes_on},
    {"CreatedDeleted", [](Copy& c) { c.write("n", 2), c.remove("n", 2); }, goes_on},
    {"CreatedByBoth", [](Copy& c) { c.write("n", 2); }, [](Copy& c) { c.write("n", 3); }},
    {"CreatedDeletedByOthers", [](Copy& c) { c.write("n", 2); }, [](Copy& c) { c.write("n", 3), c.remove("n", 3); }},
    {"Written", [](Copy& c) { c.write("a", 2); }, goes_on},
    {"WrittenTwice", [](Copy& c) { c.write("a", 2), c.write("a", 2); }, goes_on},
    {"WrittenTwiceOthersBetween", [](Copy& c) { c.write("a", 2), c.write("b", 2), c.write("a", 2); }, goes_on},
    {"WrittenByBoth", [](Copy& c) { c.write("a", 2), c.write("a", 2); }, [](Copy& c) { c.write("a", 3); }},
    {"WrittenDeletedByOthers", [](Copy& c) { c.write("a", 2); }, [](Copy& c) { c.remove("a", 3); }},
    {"Deleted", [](Copy& c) { c.remove("a", 2); }, goes_on},
    {"DeletedByBoth", [](Copy& c) { c.remove("a", 2); }, [](Copy& c) { c.remove("a", 3); }},
    {"DeletedMadeAgain", [](Copy& c) { c.remove("a", 2), c.write("a", 2), c.write("a", 2); }, goes_on},
    {"MadeAgainAfterACommonDelete", [](Copy& c) { c.write("d", 2), c.write("d", 2); }, goes_on},
    {"All", [](Copy& c) { for (auto n : {"a", "n", "b", "n", "a", "d", "c"}) c.write(n, 2); c.remove("b", 2); },
     [](Copy& c) { c.write("b", 3), c.write("m", 3), c.remove("c", 3); }},
};
class Divergent : public PriorVersion, public ::testing::WithParamInterface<Case> {};

TEST_P(Divergent, LeavesNothingBehind) {
  Copy back = common(), auth = common();
  GetParam().alone(back);
  GetParam().others(auth);
  merge(back, auth);
}
TEST_P(Divergent, WithATrimmedLog) {
  Copy back = common(), auth;
  back.trim(1);
  auth = back;
  GetParam().alone(back);
  GetParam().others(auth);
  merge(back, auth);
}
// Logs of a build before this, read or received by this one. Nothing was trimmed:
// all of it can be told.
TEST_P(Divergent, WrittenByAnOlderBuild) {
  Copy back = common(true), auth = common(true);
  GetParam().alone(back);
  GetParam().others(auth);
  merge(back, auth, true);
}
INSTANTIATE_TEST_SUITE_P(Logs, Divergent, ::testing::ValuesIn(kCases),
                         [](const auto& i) { return std::string(i.param.name); });

TEST_F(PriorVersion, RandomLogs) {
  std::mt19937 rng(113);
  auto some = [&](Copy& c, epoch_t e, int n) {
    for (int i = 0; i < n; ++i) {
      const std::string o = "o" + std::to_string(rng() % 12);
      const bool there = c.objects.contains(obj(o));
      c.write(o, e, there && rng() % 3 == 0);
    }
  };
  for (int round = 0; round < 3000 && !HasFailure(); ++round) {
    Copy back;
    back.old_build = round % 3 == 2;  // (never trimmed: what cannot be told is below)
    some(back, 1, rng() % 30);
    if (!back.old_build && rng() % 2) back.trim(rng() % 10);
    Copy auth = back;
    if (back.head == eversion_t()) continue;
    some(back, 2, 1 + rng() % 20);
    some(auth, 3, rng() % 20);
    SCOPED_TRACE(round);
    merge(back, auth, back.old_build);
  }
}

TEST_F(PriorVersion, CorrectsOldLogs) {
  Copy old = common(true);
  old.write("a", 1);
  old.write("n", 1);
  old.write("n", 1);
  Copy right = common();
  right.write("a", 1);
  right.write("n", 1);
  right.write("n", 1);
  auto priors = [](const Copy& c) {
    std::vector<eversion_t> v;
    for (auto& e : c.entries) v.push_back(e.prior_version);
    return v;
  };
  EXPECT_NE(priors(old), priors(right));
  EXPECT_EQ(osd::correct_prior_versions(old.entries, old.tail), 5u);
  EXPECT_EQ(priors(old), priors(right));
  EXPECT_EQ(osd::correct_prior_versions(old.entries, old.tail), 0u) << "again";
  EXPECT_EQ(osd::correct_prior_versions(right.entries, right.tail), 0u) << "a right one";
  std::list<pg_log_entry_t> none;
  EXPECT_EQ(osd::correct_prior_versions(none, eversion_t(1, 5)), 0u);
}

// A peer sends only what we lack, and entries of refused ops may be among them.
TEST_F(PriorVersion, PartsOfLogsAndErrors) {
  Copy c = common();
  c.write("a", 1);
  c.write("a", 1);
  for (size_t cut = 0; cut <= c.entries.size(); ++cut) {
    Copy part = c;
    part.trim(cut);
    EXPECT_EQ(osd::correct_prior_versions(part.entries, part.tail), 0u) << cut;
  }
  Copy old = common(true);
  pg_log_entry_t error(pg_log_entry_t::ERROR, obj("b"), eversion_t(1, 6), old.head, 6, osd_reqid_t(), utime_t(), -ENOENT);
  old.entries.push_back(error);
  old.head = error.version;
  old.write("b", 1);
  osd::correct_prior_versions(old.entries, old.tail);
  EXPECT_EQ(old.prior(), eversion_t(1, 2)) << "not the refused op's";
  EXPECT_EQ(std::prev(old.entries.end(), 2)->prior_version, eversion_t(1, 5)) << "left alone";
  EXPECT_FALSE(osd::correct_prior_version(error, common().log(), [] { return true; }));
}

// What cannot be told of an old log that was trimmed: whether an object was new.
// It is asked for (and nobody has it), rather than given up; no OSD stops.
TEST_F(PriorVersion, OldAndTrimmed) {
  Copy back = common(true);
  back.trim(2);
  back.write("a", 1);
  back.write("n", 1);
  back.write("n", 1);
  osd::correct_prior_versions(back.entries, back.tail);
  std::map<std::string, std::vector<eversion_t>> prior;
  for (auto& e : back.entries) prior[e.soid.oid.name].push_back(e.prior_version);
  EXPECT_EQ(prior["a"], std::vector{back.tail});
  EXPECT_EQ(prior["n"], (std::vector{back.tail, eversion_t(1, 7)}));
}

// A write from a primary of an older build, while a cluster is upgraded.
TEST_F(PriorVersion, FromAnOlderPrimary) {
  Copy replica = common();
  auto entry = [&](const std::string& n, eversion_t prior) {
    return pg_log_entry_t(pg_log_entry_t::MODIFY, obj(n), eversion_t(2, 6), prior, 6, osd_reqid_t(), utime_t(), 0);
  };
  int asked = 0;
  auto fix = [&](pg_log_entry_t e, bool stored) {
    osd::correct_prior_version(e, replica.log(), [&] { return ++asked, stored; });
    return e.prior_version;
  };
  EXPECT_EQ(fix(entry("n", replica.head), false), eversion_t());
  EXPECT_EQ(fix(entry("a", replica.head), true), eversion_t(1, 1));
  EXPECT_EQ(fix(entry("d", replica.head), false), eversion_t()) << "deleted by the entry before";
  EXPECT_EQ(asked, 3);
  // Right ones stay, and cost no look at the store.
  EXPECT_EQ(fix(entry("n", eversion_t()), false), eversion_t());
  EXPECT_EQ(fix(entry("a", eversion_t(1, 1)), true), eversion_t(1, 1));
  replica.write("b", 1);
  EXPECT_EQ(fix(entry("b", replica.head), true), replica.head);
  EXPECT_EQ(asked, 3);
  replica.trim(0);
  EXPECT_EQ(fix(entry("a", replica.head), true), replica.head) << "an empty log";
}

}  // namespace
