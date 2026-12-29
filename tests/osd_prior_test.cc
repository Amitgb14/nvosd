// The prior version in PG log entries (osd/prior_version.h), by what Ceph's PGLog
// makes of them: an OSD with writes that no other has merges the others' log, and
// the primary works out what it misses. Both have to come to the same.
#include <gtest/gtest.h>

#include <functional>
#include <map>
#include <random>
#include <set>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd/MissingLoc.h"
#include "osd/PGLog.h"
#include "osd/log_handler.h"
#include "osd/prior_version.h"

using namespace nvosd;
using osd::correct_creations;
using osd::last_common;
using osd::link_divergent;

namespace {

const spg_t kPg(pg_t(0, 1));
hobject_t obj(const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 3, 1, ""); }

// An object in the store: at which version, and the attribute that may say so.
struct Object {
  eversion_t at;
  ceph::bufferlist mtime;
  bool operator==(const Object& o) const { return at == o.at && mtime.contents_equal(o.mtime); }
};
std::ostream& operator<<(std::ostream& out, const Object& o) {
  return out << o.at << (o.mtime.length() == osd::kMtimeSize ? " (older form)" : "");
}

// One OSD's PG: its log, and its objects.
struct Copy {
  std::list<pg_log_entry_t> entries;
  eversion_t tail, head;
  std::map<hobject_t, Object> objects;  // clones, too; a whiteout is one
  std::map<hobject_t, SnapSet> snapsets;
  bool old_priors = false;  // of divergent entries, written by an older build
  bool old_build = false;  // writes as builds before #113 did
  bool used_old = false;
  std::set<hobject_t> stood_in;  // of the older form, not in the log: got its tail

  PGLog::IndexedLog log() const {
    auto e = entries;
    return PGLog::IndexedLog(head, tail, head, head, std::move(e), std::list<pg_log_dup_t>());
  }
  // As submit_write() does.
  pg_log_entry_t write(const std::string& name, epoch_t epoch, bool remove = false) {
    const hobject_t o = obj(name);
    const eversion_t v(epoch, head.version + 1);
    eversion_t prior;
    if (old_build) prior = head;
    else if (auto it = objects.find(o); it != objects.end())
    {
      const auto own = osd::stored_version(&it->second.mtime, it->second.at.version).value();
      prior = osd::prior_version(log(), o, own);
      // Never lower than what is there (a stale OSD would count as a source).
      EXPECT_GE(prior, it->second.at) << o;
      if (prior != it->second.at) stood_in.insert(o);
    }
    used_old |= old_build;
    entries.emplace_back(remove ? pg_log_entry_t::DELETE : pg_log_entry_t::MODIFY, o, v, prior, v.version,
                         osd_reqid_t(entity_name_t::CLIENT(1), 0, v.version), utime_t(), 0);
    if (remove) {
      drop(o);
    } else {
      objects[o] = {v, osd::encode_mtime(utime_t(v.version, 0), v)};
      if (old_build) objects[o].mtime.splice(osd::kMtimeSize, osd::kMtimeAndVersionSize - osd::kMtimeSize);
    }
    head = v;
    return entries.back();
  }
  void remove(const std::string& name, epoch_t epoch) { write(name, epoch, true); }
  // The first write after a snapshot: one entry, the head's.
  void clone(const std::string& name, epoch_t epoch, snapid_t snap) {
    const hobject_t o = obj(name);
    objects[clone_of(o, snap)] = objects.at(o);
    snapsets[o].clones.push_back(snap);
    write(name, epoch);
  }
  static hobject_t clone_of(hobject_t o, snapid_t snap) {
    o.snap = snap;
    return o;
  }
  // The head and the clones that it lists.
  void drop(const hobject_t& o) {
    if (auto it = snapsets.find(o); it != snapsets.end())
      for (auto s : it->second.clones) objects.erase(clone_of(o, s));
    snapsets.erase(o);
    objects.erase(o);
  }
  // Recovery, as PG::apply_pushes(): clones that our head does not list stay.
  void copy(const hobject_t& o, const Copy& from) {
    drop(o);
    objects[o] = from.objects.at(o);
    if (auto it = from.snapsets.find(o); it != from.snapsets.end()) {
      snapsets[o] = it->second;
      for (auto s : it->second.clones) objects[clone_of(o, s)] = from.objects.at(clone_of(o, s));
    }
  }
  // As a replica: the primary's last write, as sent.
  void take(const Copy& primary) {
    const auto& e = primary.entries.back();
    entries.push_back(e);
    head = e.version;
    used_old |= primary.old_build;
    stood_in = primary.stood_in;
    if (primary.objects.contains(e.soid)) copy(e.soid, primary);
    else drop(e.soid);
  }
  void trim(size_t leave) {
    while (entries.size() > leave) {
      tail = entries.front().version;
      entries.pop_front();
    }
  }
  void restart() { correct_creations(entries, tail); }
  eversion_t prior() const { return entries.back().prior_version; }
};

std::vector<eversion_t> priors(const std::list<pg_log_entry_t>& l) {
  std::vector<eversion_t> v;
  for (auto& e : l) v.push_back(e.prior_version);
  return v;
}

// The rule, and that it leaves alone what it has to.
size_t link(std::list<pg_log_entry_t>& log, eversion_t common) {
  auto before = log;
  const size_t n = link_divergent(log, common);
  std::set<hobject_t> seen;
  size_t changed = 0;
  for (auto a = before.begin(), b = log.begin(); a != before.end(); ++a, ++b) {
    if (a->prior_version == b->prior_version) {
      if (a->version > common && !a->is_error()) seen.insert(a->soid);
      continue;
    }
    ++changed;
    EXPECT_GT(a->version, common) << *a << ": an entry that both have";
    EXPECT_TRUE(seen.contains(a->soid)) << *a << ": the object's first divergent entry";
  }
  EXPECT_EQ(changed, n);
  EXPECT_EQ(link_divergent(log, common), 0u) << "again";
  return n;
}

using Needs = std::map<hobject_t, pg_missing_item>;
std::map<hobject_t, eversion_t> versions(const Needs& n) {
  std::map<hobject_t, eversion_t> v;
  for (auto& [o, i] : n) v[o] = i.need;
  return v;
}

struct Builds {
  bool back_old = false, auth_old = false;  // builds before #113: no rule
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

  // What auth, the primary, finds missing on `back`, once back has its log.
  Needs as_primary(const Copy& back, const Copy& auth, Builds builds = {}) {
    Copy sent = back;
    if (!builds.auth_old) {
      const size_t n = link(sent.entries, last_common(sent.log(), auth.log()));
      if (!back.used_old) {
        EXPECT_EQ(n, 0u) << "right entries";
      }
    }
    pg_info_t oinfo = info(back);
    pg_missing_t missing;
    missing.may_include_deletes = true;
    PGLog log(cct.get());
    load(log, auth);
    log.proc_replica_log(oinfo, sent.log(), missing, kBack, kAuth, false);
    // (As PeeringState::activate(): then what we did since.)
    for (auto& e : auth.entries)
      if (e.version > oinfo.last_update) missing.add_next_event(e, pg_pool_t(), shard_id_t::NO_SHARD);
    return missing.get_items();
  }

  // `back` returns, merges auth's log, and gets what it misses. Then both have
  // the same objects, but for those that nobody can tell to be new (lost).
  void merge(Copy back, const Copy& auth, Builds builds = {}, std::set<hobject_t> lost = {}) {
    const Needs seen = as_primary(back, auth, builds);
    if (!builds.back_old) link(back.entries, last_common(back.log(), auth.log()));
    pg_info_t oinfo = info(auth), mine = info(back);
    ceph::os::Transaction t;
    osd::LogHandler h([&](const hobject_t& o) {
      const auto it = back.snapsets.find(o);
      osd::remove_with_clones(t, coll_t(kPg), kPg.shard, o, it == back.snapsets.end() ? SnapSet() : it->second);
    });
    PGLog log(cct.get());
    load(log, back);
    pg_pool_t pool;
    bool dirty = false, big = false;
    log.merge_log(oinfo, auth.log(), kAuth, mine, pool, kBack, &h, dirty, big, false);
    EXPECT_EQ(mine.last_update, auth.head);
    Copy has = back;
    for (auto i = t.begin(); i.have_op();) {
      auto* op = i.decode_op();
      ASSERT_EQ(op->op, ceph::os::Transaction::OP_REMOVE);
      const hobject_t o = i.get_oid(op->oid).hobj;
      has.objects.erase(o);
      if (o.is_head()) has.snapsets.erase(o);
    }
    const Needs needs = log.get_missing().get_items();
    // Else the primary takes for recovered what is not (review of #121, 2).
    EXPECT_EQ(versions(needs), versions(seen)) << "it, and what the primary makes of its log";
    for (auto& [o, item] : needs) {
      if (item.is_delete()) {
        EXPECT_FALSE(auth.objects.contains(o)) << o;
        has.drop(o);
        continue;
      }
      const auto it = auth.objects.find(o);
      if (it == auth.objects.end()) {
        EXPECT_TRUE(lost.contains(o)) << o << " is looked for at " << item.need << ", and there is none";
        continue;
      }
      if (!back.used_old && !auth.used_old) {
        EXPECT_EQ(item.need, it->second.at) << o;
      } else if (!has.old_priors) {
        EXPECT_GE(item.need, it->second.at) << o;
      }
      EXPECT_LE(item.need, auth.head) << o;
      has.copy(o, auth);
    }
    EXPECT_EQ(has.objects, auth.objects);
  }

  // Two return: the primary stops if they need different versions of an object
  // (MissingLoc::add_active_missing()). How many of them.
  int differ(const Copy& x, const Copy& y, const Copy& auth, const std::set<hobject_t>& except = {}) {
    const Needs a = as_primary(x, auth), b = as_primary(y, auth);
    int n = 0;
    for (auto& [o, item] : a)
      if (auto it = b.find(o); it != b.end() && !except.contains(o)) n += item.need != it->second.need;
    return n;
  }
  void agree(const Copy& x, const Copy& y, const Copy& auth, const std::set<hobject_t>& except = {}) {
    EXPECT_EQ(differ(x, y, auth, except), 0);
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

// ---- the attribute

TEST(Attribute, LengthDecides) {
  const auto full = osd::encode_mtime(utime_t(7, 8), eversion_t(3, 9));
  ASSERT_EQ(full.length(), osd::kMtimeAndVersionSize);
  EXPECT_EQ(osd::stored_version(&full, 5), eversion_t(3, 9));
  // An older build reads the mtime, and no further.
  utime_t t;
  auto p = full.cbegin();
  decode(t, p);
  EXPECT_EQ(t, utime_t(7, 8));
  EXPECT_EQ(p.get_off(), osd::kMtimeSize);
  EXPECT_EQ(osd::stored_version(nullptr, 5), std::nullopt) << "no attribute";
  for (unsigned n = 0; n <= 28; ++n) {
    ceph::bufferlist b = full;
    b.append_zero(8);
    ceph::bufferlist cut;
    cut.substr_of(b, 0, n);
    const auto v = osd::stored_version(&cut, 5);
    if (n == osd::kMtimeSize) EXPECT_EQ(v, eversion_t(0, 5));
    else if (n == osd::kMtimeAndVersionSize) EXPECT_EQ(v, eversion_t(3, 9));
    else EXPECT_EQ(v, std::nullopt) << n;
  }
  // What would say that there was no object, or that there is no version.
  for (auto bad : {eversion_t(), eversion_t(0, 9)}) {
    const auto b = osd::encode_mtime(utime_t(7, 8), bad);
    EXPECT_EQ(osd::stored_version(&b, 5), std::nullopt) << bad;
  }
  ceph::bufferlist old;
  old.substr_of(full, 0, osd::kMtimeSize);
  EXPECT_EQ(osd::stored_version(&old, 0), std::nullopt);
}

// ---- one log

// Common to all: a, b, c exist, s has a clone; d was deleted.
Copy common(bool old_build = false) {
  Copy c;
  c.old_build = old_build;
  c.write("s", 1);
  c.clone("s", 1, 6);
  for (auto n : {"a", "b", "c", "d"}) c.write(n, 1);  // 1'3 to 1'6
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
  c.clone("a", 2, 9);
  EXPECT_EQ(c.prior(), eversion_t(2, 4));
  c.remove("a", 2);
  EXPECT_EQ(c.prior(), eversion_t(2, 5));
  c.write("a", 2);
  EXPECT_EQ(c.prior(), eversion_t()) << "made again";
  c.trim(0);
  c.write("b", 2);
  EXPECT_EQ(c.prior(), eversion_t(1, 2)) << "its entry is trimmed";
}

// Builds in turn: the older one takes the version away with its write, so there
// never is a wrong one.
TEST_F(PriorVersion, NewOldNew) {
  Copy c;
  c.write("a", 1);
  c.write("b", 1);
  c.old_build = true;
  EXPECT_EQ(c.write("a", 1).prior_version, eversion_t(1, 2)) << "the PG's";
  EXPECT_EQ(c.objects.at(obj("a")).mtime.length(), osd::kMtimeSize);
  c.old_build = false;
  EXPECT_EQ(c.write("a", 2).prior_version, eversion_t(1, 3)) << "by the log";
  EXPECT_EQ(c.write("a", 2).prior_version, eversion_t(2, 4));
  EXPECT_EQ(c.write("b", 2).prior_version, eversion_t(1, 2)) << "not touched meanwhile";
  c.old_build = true;
  c.write("a", 2);  // 2'7
  c.write("a", 2);
  c.write("b", 2);
  c.old_build = false;
  c.trim(1);
  EXPECT_EQ(c.tail, eversion_t(2, 8));
  EXPECT_EQ(c.write("a", 2).prior_version, eversion_t(2, 8)) << "trimmed: the tail";
  c.old_build = true;
  c.write("a", 2);
  c.write("x", 2);
  c.old_build = false;
  c.trim(0);
  EXPECT_EQ(c.write("a", 2).prior_version, c.tail) << "an empty log";
  EXPECT_EQ(osd::prior_version(PGLog::IndexedLog(), obj("a"), eversion_t(0, 7)), eversion_t(0, 7))
      << "a log without a tail that does not know the object: not taken for new";
}

TEST_F(PriorVersion, CreationsInOldLogs) {
  Copy old = common(true);
  old.write("a", 1);
  Copy c = old;
  EXPECT_EQ(correct_creations(c.entries, c.tail), 4u) << "s has 0 already";
  const auto was = priors(old.entries), is = priors(c.entries);
  const std::vector<eversion_t> want{{}, was[1], {}, {}, {}, {}, was[6], was[7]};
  EXPECT_EQ(is, want) << "first entries only";
  EXPECT_EQ(correct_creations(c.entries, c.tail), 0u) << "again";
  Copy right = common();
  EXPECT_EQ(correct_creations(right.entries, right.tail), 0u);
  for (size_t n : {7, 1, 0}) {  // trimmed: nobody can tell
    Copy part = old;
    part.trim(n);
    EXPECT_EQ(correct_creations(part.entries, part.tail), 0u) << n;
  }
}

TEST_F(PriorVersion, LinksOnlyWhatDiverges) {
  Copy old = common(true);
  for (int i = 0; i < 3; ++i) old.write("a", 2);  // 2'8 to 2'10
  const auto was = priors(old.entries);
  auto linked = [&](eversion_t common) {
    auto e = old.entries;
    link(e, common);
    return priors(e);
  };
  EXPECT_EQ(linked(old.head), was) << "nothing diverges";
  EXPECT_EQ(linked(eversion_t(2, 9)), was) << "one entry";
  EXPECT_EQ(linked(eversion_t(9, 99)), was) << "the other is ahead";
  // (An older build's are right by themselves if they follow each other.)
  Copy mixed = common(true);
  for (auto n : {"a", "b", "a", "b"}) mixed.write(n, 2);  // 2'8 to 2'11
  mixed.remove("a", 2);
  mixed.write("a", 2);
  link(mixed.entries, eversion_t(1, 7));
  const auto is = priors(mixed.entries);
  EXPECT_EQ(is[7], eversion_t(1, 7)) << "a's first: as sent";
  EXPECT_EQ(is[8], eversion_t(2, 8)) << "b's first: as sent";
  EXPECT_EQ(is[9], eversion_t(2, 8));
  EXPECT_EQ(is[10], eversion_t(2, 9));
  EXPECT_EQ(is[11], eversion_t(2, 10));
  EXPECT_EQ(is[12], eversion_t()) << "made again";
  std::list<pg_log_entry_t> none;
  EXPECT_EQ(link(none, eversion_t()), 0u);
}

TEST_F(PriorVersion, RefusedOpsAreNotCounted) {
  Copy c = common(true);
  c.write("b", 2);
  pg_log_entry_t error(pg_log_entry_t::ERROR, obj("b"), eversion_t(2, 9), eversion_t(2, 8), 9, osd_reqid_t(), utime_t(), -ENOENT);
  c.entries.push_back(error);
  c.head = error.version;
  c.write("a", 2);
  c.write("b", 2);
  Copy auth = common(true);
  auth.write("other", 3);
  link(c.entries, eversion_t(1, 7));
  EXPECT_EQ(c.prior(), eversion_t(2, 8)) << "not the refused op's";
  EXPECT_EQ(std::prev(c.entries.end(), 3)->prior_version, eversion_t(2, 8)) << "left alone";
  merge(c, auth);
}

TEST_F(PriorVersion, LastCommon) {
  auto log = [](std::vector<eversion_t> v, eversion_t tail, eversion_t head) {
    Copy c;
    c.tail = tail;
    for (auto e : v) c.entries.emplace_back(pg_log_entry_t::MODIFY, obj("a"), e, eversion_t(), 1, osd_reqid_t(), utime_t(), 0);
    c.head = head;
    return c.log();
  };
  const eversion_t a(1, 1), b(1, 2), c(2, 3), d(3, 3), e(3, 4);
  EXPECT_EQ(last_common(log({a, b, c}, {}, c), log({a, b, d, e}, {}, e)), b);
  EXPECT_EQ(last_common(log({a, b, c}, {}, c), log({a, b}, {}, b)), b) << "it only has more";
  EXPECT_EQ(last_common(log({a, b}, {}, b), log({a, b, d}, {}, d)), b) << "it only has less";
  EXPECT_EQ(last_common(log({c}, b, c), log({d}, b, d)), b) << "the tails";
  EXPECT_EQ(last_common(log({b, c}, a, c), log({}, b, b)), b) << "an empty one";
  EXPECT_EQ(last_common(log({}, {}, {}), log({a}, {}, a)), eversion_t());
}

// ---- merges

struct Case {
  const char* name;
  std::function<void(Copy&)> alone;   // what only the OSD that comes back has
  std::function<void(Copy&)> others;  // what they did meanwhile
  std::set<std::string> made = {};    // which of alone's objects are new
};
void PrintTo(const Case& c, std::ostream* out) { *out << c.name; }
void nothing(Copy&) {}
void goes_on(Copy& c) { c.write("other", 3); }
const Case kCases[] = {
    {"Created", [](Copy& c) { c.write("n", 2); }, goes_on, {"n"}},
    {"CreatedLastOfAll", [](Copy& c) { c.write("n", 2); }, nothing, {"n"}},
    {"CreatedWrittenTwice", [](Copy& c) { for (int i = 0; i < 3; ++i) c.write("n", 2); }, goes_on, {"n"}},
    {"CreatedDeleted", [](Copy& c) { c.write("n", 2), c.remove("n", 2); }, goes_on, {"n"}},
    {"CreatedByBoth", [](Copy& c) { c.write("n", 2); }, [](Copy& c) { c.write("n", 3); }},
    {"CreatedDeletedByOthers", [](Copy& c) { c.write("n", 2); }, [](Copy& c) { c.write("n", 3), c.remove("n", 3); }},
    {"Written", [](Copy& c) { c.write("a", 2); }, goes_on},
    {"SeveralWritten", [](Copy& c) { c.write("a", 2), c.write("b", 2), c.write("c", 2); }, goes_on},
    {"WrittenTwice", [](Copy& c) { c.write("a", 2), c.write("a", 2); }, goes_on},
    {"WrittenTwiceOthersBetween", [](Copy& c) { c.write("a", 2), c.write("b", 2), c.write("a", 2); }, goes_on},
    {"WrittenByBoth", [](Copy& c) { c.write("a", 2), c.write("a", 2); }, [](Copy& c) { c.write("a", 3); }},
    {"WrittenDeletedByOthers", [](Copy& c) { c.write("a", 2); }, [](Copy& c) { c.remove("a", 3); }},
    {"Deleted", [](Copy& c) { c.remove("a", 2); }, goes_on},
    {"DeletedByBoth", [](Copy& c) { c.remove("a", 2); }, [](Copy& c) { c.remove("a", 3); }},
    {"DeletedMadeAgain", [](Copy& c) { c.remove("a", 2), c.write("a", 2), c.write("a", 2); }, goes_on},
    {"MadeAgainAfterACommonDelete", [](Copy& c) { c.write("d", 2), c.write("d", 2); }, goes_on, {"d"}},
    {"NewCloned", [](Copy& c) { c.write("n", 2), c.clone("n", 2, 7), c.write("n", 2), c.clone("n", 2, 8); }, goes_on, {"n"}},
    {"OldCloned", [](Copy& c) { c.clone("a", 2, 7), c.clone("a", 2, 8); }, goes_on},
    {"ClonedBefore", [](Copy& c) { c.write("s", 2), c.clone("s", 2, 8); }, goes_on},  // s has clone 6
    {"ClonedByBoth", [](Copy& c) { c.clone("s", 2, 7); }, [](Copy& c) { c.clone("s", 3, 8), c.clone("a", 3, 8); }},
    {"ClonedDeletedByOthers", [](Copy& c) { c.clone("a", 2, 7); }, [](Copy& c) { c.remove("a", 3); }},
    {"All", [](Copy& c) { for (auto n : {"a", "n", "b", "n", "a", "d", "c"}) c.write(n, 2); c.remove("b", 2); },
     [](Copy& c) { c.write("b", 3), c.write("m", 3), c.remove("c", 3); }, {"n", "d"}},
};
class Divergent : public PriorVersion, public ::testing::WithParamInterface<Case> {
 protected:
  std::set<hobject_t> made() const {
    std::set<hobject_t> s;
    for (auto& n : GetParam().made) s.insert(obj(n));
    return s;
  }
};

TEST_P(Divergent, LeavesNothingBehind) {
  Copy back = common(), auth = back;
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
// Objects of the older form, first written since by this build.
TEST_P(Divergent, OnObjectsOfAnOlderBuild) {
  for (size_t leave : {100, 1, 0}) {
    SCOPED_TRACE(leave);
    Copy back = common(true), auth;
    back.trim(leave);
    back.old_build = false;
    auth = back;
    GetParam().alone(back);
    GetParam().others(auth);
    merge(back, auth);
  }
}
// The older build's logs. Never trimmed, all of it can be told. (An object made
// again after a delete that both have cannot: its delete is its entry before.)
TEST_P(Divergent, WrittenByAnOlderBuild) {
  Copy back = common(true), auth = back;
  GetParam().alone(back);
  auth.old_build = false;
  GetParam().others(auth);
  back.restart();
  auth.restart();
  auto lost = made();
  lost.erase(obj("n"));
  if (auth.head > back.head) merge(back, auth, {}, lost);
}
// Trimmed, a new object is looked for, as before #113. No OSD stops.
TEST_P(Divergent, WrittenByAnOlderBuildAndTrimmed) {
  Copy back = common(true), auth;
  back.trim(1);
  auth = back;
  GetParam().alone(back);
  auth.old_build = false;
  GetParam().others(auth);
  back.restart();
  if (auth.head > back.head) merge(back, auth, {}, made());
}
INSTANTIATE_TEST_SUITE_P(Logs, Divergent, ::testing::ValuesIn(kCases),
                         [](const auto& i) { return std::string(i.param.name); });

// Review of #121, 1: X's log goes further back than Y's, both come back with
// the same write.
TEST_F(PriorVersion, TwoReturnWithDifferentTails) {
  for (bool old_objects : {false, true})
    for (bool old_write : {false, true})
      for (bool restarted : {false, true})
        for (size_t tail_of_y : {4, 1, 0}) {
          SCOPED_TRACE(testing::Message() << old_objects << old_write << restarted << tail_of_y);
          Copy x = common(old_objects), y = x, auth = x;
          y.trim(tail_of_y);
          y.old_build = old_write;  // the primary
          for (auto n : {"a", "b", "a", "new", "new"}) y.write(n, 2), x.take(y);
          y.clone("c", 2, 7), x.take(y);
          y.remove("b", 2), x.take(y);
          auth.old_build = false;
          auth.write("other", 3);
          if (restarted) x.restart(), y.restart();
          agree(x, y, auth);
          // Of a trimmed older log one cannot tell what is new.
          const std::set<hobject_t> lost =
              old_write ? std::set{obj("new")} : std::set<hobject_t>();
          merge(x, auth, {}, lost);
          merge(y, auth, {}, lost);
        }
}

// Review of #121, 2: an OSD of the older build returns to primaries of this one.
TEST_F(PriorVersion, OldReturnsToNew) {
  Copy x = common(true), auth = x;
  for (auto n : {"a", "b", "c"}) x.write(n, 2);
  auth.old_build = false;
  auth.restart();
  auth.write("other", 3);
  merge(x, auth, {.back_old = true});  // (it compares the needs)
}
// One written twice stops the older OSD, as before, but not the primary.
TEST_F(PriorVersion, OldReturnsToNewWrittenTwice) {
  Copy x = common(true), auth = x;
  for (auto n : {"a", "b", "a"}) x.write(n, 2);
  auth.old_build = false;
  auth.write("other", 3);
  EXPECT_EQ(as_primary(x, auth).size(), 3u) << "a, b, other";
  EXPECT_DEATH(merge(x, auth, {.back_old = true}), "prior_version == last");
  merge(x, auth);  // it runs this build then
}
// The other direction: what this build wrote suits an older primary; what the
// older one wrote is sent as it is.
TEST_F(PriorVersion, NewReturnsToOld) {
  Copy x = common(true), auth = x;
  x.old_build = false;
  for (auto n : {"b", "n", "a", "n", "a"}) x.write(n, 2);
  auth.write("other", 3);
  // (a and b are of the older form: linked by the entry before, or first.)
  merge(x, auth, {.auth_old = true});
  Copy y = common(true);
  for (auto n : {"a", "b", "a"}) y.write(n, 2);
  EXPECT_DEATH(as_primary(y, auth, {.auth_old = true}), "prior_version == last");
}

// Review of #121, 3: X was not restarted, and its log has an entry of o that the
// primary's, which wrote o again, has not. Then neither write is there any more.
TEST_F(PriorVersion, ALongerLogOfItsOwn) {
  for (bool old_object : {false, true}) {
    SCOPED_TRACE(old_object);
    Copy x = common(), auth = x;
    x.old_build = old_object;
    x.write("a", 2);
    x.write("b", 2);
    Copy y = x;  // the primary then
    y.trim(1);
    y.old_build = false;
    y.write("a", 3), x.take(y);
    y.write("a", 3), x.take(y);
    if (!old_object) {
      EXPECT_EQ(std::prev(x.entries.end(), 2)->prior_version, eversion_t(2, 8));
    }
    auth.write("other", 4);
    merge(x, auth);
  }
}

// Not solved (docs/DESIGN.md): the older build's prior version may be a write that
// only the lost OSD had. The others have not got that far, so the object is
// unfound, until they have written something and the PG peers again.
TEST_F(PriorVersion, OldPriorThatNobodyElseHas) {
  Copy x = common(true), auth = x;
  x.write("b", 2);
  x.write("a", 2);  // names b's write
  auth.old_build = false;
  const Needs needs = as_primary(x, auth);
  EXPECT_EQ(needs.at(obj("a")).need, eversion_t(2, 8));
  EXPECT_LT(auth.head, needs.at(obj("a")).need);
  auth.write("other", 3);
  EXPECT_GT(auth.head, needs.at(obj("a")).need);
  merge(x, auth);
}

// Review 2 of #121, 2: X was down when an older build wrote a, and misses it at
// the version of that write. Y, of this build, writes a alone. Both return.
TEST_F(PriorVersion, OneBehindAndOneDivergent) {
  for (size_t leave : {100, 1}) {  // of Y's log: with a's entry
    SCOPED_TRACE(leave);
    Copy x = common(true), auth = x;
    auth.write("a", 1);
    Copy y = auth;
    y.trim(leave);
    y.old_build = auth.old_build = false;
    y.write("a", 2);
    y.write("a", 2);
    EXPECT_EQ(std::prev(y.entries.end(), 2)->prior_version, eversion_t(1, 8));
    auth.write("other", 3);
    agree(x, y, auth);
    merge(x, auth);
    merge(y, auth);
  }
  // Not solved (docs/DESIGN.md): a's entry is trimmed at Y, and not at the others.
  Copy x = common(true), auth = x;
  auth.write("a", 1);
  auth.write("b", 1);
  Copy y = auth;
  y.trim(0);
  y.old_build = auth.old_build = false;
  y.write("a", 2);
  auth.write("other", 3);
  EXPECT_EQ(differ(x, y, auth), 1);
  EXPECT_EQ(differ(x, y, auth, y.stood_in), 0) << "by the tail only";
}

// Not solved, for entries of the older build only, as it was: X and Y were each
// a lone primary, one after the other, and wrote the same object.
TEST_F(PriorVersion, TwoBranches) {
  for (bool old : {false, true}) {
    Copy x = common(true), y = x, auth = x;
    auth.old_build = false;
    x.old_build = y.old_build = old;
    x.write("b", 2), x.write("a", 2);
    y.write("c", 3), y.write("a", 3);
    auth.write("other", 4);
    EXPECT_EQ(differ(x, y, auth), old ? 1 : 0);
  }
}

// Review 2 of #121, 1: a stray that is behind must not become a source of an
// object it only has as it was before.
TEST_F(PriorVersion, AStaleOsdIsNoSource) {
  struct Mapping : MissingLoc::MappingInfo {
    std::set<pg_shard_t> up;
    const std::set<pg_shard_t>& get_upset() const override { return up; }
    bool is_ec_pg() const override { return false; }
    int get_pg_size() const override { return 3; }
  } mapping;
  for (bool trimmed : {false, true}) {
    SCOPED_TRACE(trimmed);
    Copy stale = common(true), auth = stale;  // has a as of 1'3, and got to 1'7
    auth.write("a", 1);
    Copy x = auth;
    x.old_build = auth.old_build = false;
    if (trimmed) x.trim(0);
    x.write("a", 2);
    auth.write("other", 3);
    const Needs needs = as_primary(x, auth);
    ASSERT_TRUE(needs.contains(obj("a")));
    NoDoutPrefix out(cct.get(), ceph_subsys_osd);
    MissingLoc loc(kPg, &mapping, &out, cct.get());
    loc.add_missing(obj("a"), needs.at(obj("a")).need, eversion_t());
    // (The missing set of a stray is what it says itself: it knows of nothing.)
    EXPECT_FALSE(loc.add_source_info(kBack, info(stale), pg_missing_t(), nullptr));
    EXPECT_TRUE(loc.add_source_info(kAuth, info(auth), pg_missing_t(), nullptr));
  }
}

// Any history, by both builds in turn, with a second OSD whose log is shorter,
// and one that missed the end of what the others have.
TEST_F(PriorVersion, RandomLogs) {
  std::mt19937 rng(113);
  auto some = [&](Copy& c, epoch_t e, int n, bool old, Copy* replica = nullptr) {
    for (int i = 0; i < n; ++i) {
      c.old_build = old && rng() % 2;
      const std::string o = "o" + std::to_string(rng() % 12);
      const bool there = c.objects.contains(obj(o));
      if (there && rng() % 5 == 0) c.clone(o, e, c.head.version + 100);
      else c.write(o, e, there && rng() % 3 == 0);
      if (replica) replica->take(c);
    }
    c.old_build = false;
  };
  int divergent = 0, behind_too = 0;
  for (int round = 0; round < 4000 && !HasFailure(); ++round) {
    SCOPED_TRACE(round);
    const bool old_before = round % 4 == 1 || round % 4 == 3, old_alone = round % 4 >= 2;
    Copy x;
    some(x, 1, 1 + rng() % 30, old_before);
    Copy behind = x;
    some(x, 1, rng() % 10, old_before);
    if (rng() % 2) x.trim(rng() % 10);
    if (behind.head < x.tail) behind = x;  // (it would be backfilled)
    Copy auth = x, y = x;
    y.trim(rng() % 10);
    some(y, 2, 1 + rng() % 20, old_alone, &x);
    some(auth, 3, 1 + rng() % 20, false);
    if (rng() % 2) x.restart();
    if (rng() % 2) y.restart();
    std::set<hobject_t> lost;
    if (old_alone)
      for (auto& e : x.entries) lost.insert(e.soid);
    x.old_priors = y.old_priors = old_alone;
    agree(x, y, auth);
    merge(x, auth, {}, lost);
    merge(y, auth, {}, lost);
    // (An older build's divergent entries name any write, and a tail is not the
    // object's version: docs/DESIGN.md, "Not solved".)
    if (!old_alone) {
      agree(behind, y, auth, y.stood_in);
      behind_too += behind.head < x.head && y.stood_in.empty();
    }
    merge(behind, auth);
    ++divergent;
  }
  EXPECT_EQ(divergent, 4000);
  EXPECT_GT(behind_too, 500);
}

}  // namespace
