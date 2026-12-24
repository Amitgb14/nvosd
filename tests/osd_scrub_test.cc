#include <gtest/gtest.h>

#include <iterator>
#include <set>
#include <vector>

#include "osd/scrub_compare.h"

using namespace nvosd::osd;

namespace {

const pg_shard_t P(0), R1(1), R2(2);  // the primary and two replicas

Signature copy(uint32_t digest) {
  Signature s;
  s.exists = s.deep = true;
  s.size = 4096;
  s.digest = digest;
  s.attrs[kMtimeAttr] = encode_mtime(utime_t(1, 0), eversion_t(1, 1));
  return s;
}
Signature bad() {  // failed its checksums: no digest
  Signature s = copy(0);
  s.read_error = true;
  return s;
}

TEST(Scrub, MajorityThenPrimaryIsAuthoritative) {
  EXPECT_EQ(authoritative({{P, copy(1)}, {R1, copy(1)}, {R2, copy(1)}}, P), P);
  auto a = authoritative({{P, copy(9)}, {R1, copy(1)}, {R2, copy(1)}}, P);
  EXPECT_TRUE(a == R1 || a == R2);
  EXPECT_EQ(authoritative({{P, copy(1)}, {R1, copy(2)}}, P), P);
  EXPECT_EQ(authoritative({{R1, copy(1)}, {R2, copy(2)}, {P, Signature{}}}, P), R1);
}

// Two bad copies look alike: they must not outvote the good one, or repair
// would write the damage over it.
TEST(Scrub, BadCopiesNeverOutvoteAGoodOne) {
  EXPECT_EQ(authoritative({{P, bad()}, {R1, bad()}, {R2, copy(1)}}, P), R2);
  EXPECT_EQ(authoritative({{P, copy(1)}, {R1, bad()}, {R2, bad()}}, P), P);
  EXPECT_EQ(authoritative({{P, Signature{}}, {R1, Signature{}}, {R2, copy(1)}}, P), R2);
}

// Nor may one whose version cannot be read: it would take no write any more, and
// after a repair with it no copy would.
TEST(Scrub, ADamagedVersionIsNoAuthority) {
  auto damaged = [](unsigned n) {
    Signature s = copy(1);
    s.attrs[kMtimeAttr].clear();
    s.attrs[kMtimeAttr].append_zero(n);
    return s;
  };
  Signature none = copy(1);
  none.attrs.clear();
  for (auto& d : {damaged(0), damaged(7), damaged(9), damaged(20), none}) {
    EXPECT_TRUE(d.damaged());
    EXPECT_EQ(authoritative({{P, d}, {R1, copy(1)}}, P), R1) << "two copies, ours damaged";
    EXPECT_EQ(authoritative({{P, copy(1)}, {R1, d}}, P), P);
    EXPECT_EQ(authoritative({{P, d}, {R1, d}, {R2, copy(1)}}, P), R2);
    EXPECT_EQ(authoritative({{P, d}, {R1, d}}, P), std::nullopt) << "reported, and left alone";
    EXPECT_NE(diff(d, copy(1)).find("@mtime is damaged"), std::string::npos);
    EXPECT_NE(diff(d, d).find("@mtime is damaged"), std::string::npos);
  }
  Signature old = copy(1);  // the older form is none
  old.attrs[kMtimeAttr].splice(kMtimeSize, kMtimeAndVersionSize - kMtimeSize);
  EXPECT_FALSE(old.damaged());
  EXPECT_EQ(authoritative({{P, old}, {R1, old}}, P), P);
  EXPECT_FALSE(Signature{}.damaged());
}

TEST(Scrub, RepairSaysWhatIsLeft) {
  EXPECT_EQ(repair_result(0, 0), ", 0 fixed");
  EXPECT_EQ(repair_result(2, 0), ", 2 fixed");
  EXPECT_EQ(repair_result(1, 1), ", 1 fixed, 1 left for another repair: repair again");
}

TEST(Scrub, NoGoodCopyNoAuthority) {
  EXPECT_EQ(authoritative({{P, bad()}, {R1, bad()}, {R2, bad()}}, P), std::nullopt);
  EXPECT_EQ(authoritative({{P, bad()}, {R1, Signature{}}}, P), std::nullopt);
}

TEST(Scrub, ReadErrorDiffersFromEveryGoodCopy) {
  EXPECT_FALSE(bad() == copy(0));  // even one whose digest is 0
  EXPECT_NE(diff(bad(), copy(1)).find("read error"), std::string::npos);
  EXPECT_NE(diff(bad(), Signature{}).find("read error"), std::string::npos);
  EXPECT_EQ(diff(bad(), copy(1)).find("digest"), std::string::npos);
}

// A repair may keep the rest of a copy only if all of it is right.
TEST(Scrub, OnlyDataBad) {
  auto make = [](bool error, std::string version, uint32_t omap) {
    Signature s = error ? bad() : copy(1);
    s.deep = true;
    s.attrs["@version"].append(version);
    s.omap_digest = omap;
    return s;
  };
  const Signature auth = make(false, "7", 5);
  EXPECT_TRUE(only_data_bad(make(true, "7", 5), auth));
  EXPECT_FALSE(only_data_bad(make(false, "7", 5), auth));  // nothing is bad
  EXPECT_FALSE(only_data_bad(make(true, "6", 5), auth));
  EXPECT_FALSE(only_data_bad(make(true, "7", 6), auth));
  EXPECT_FALSE(only_data_bad(Signature{}, auth));
  EXPECT_FALSE(only_data_bad(make(true, "7", 5), Signature{}));
  Signature other = make(true, "7", 5);
  ++other.size;
  EXPECT_FALSE(only_data_bad(other, auth));
  other = make(true, "7", 5);
  other.attrs["_k"].append("v");
  EXPECT_FALSE(only_data_bad(other, auth));
  other = make(true, "7", 5);
  other.deep = false;  // a shallow scrub has not looked at the omap
  EXPECT_FALSE(only_data_bad(other, auth));
}

// The replica's scrub map carries the error to the primary.
TEST(Scrub, ReadErrorTravelsInTheScrubMap) {
  hobject_t o(object_t("a"), "", CEPH_NOSNAP, 1, 1, "");
  ScrubMap m, got;
  m.objects[o].size = 4096;
  m.objects[o].read_error = true;
  ceph::bufferlist bl;
  m.encode(bl);
  auto p = bl.cbegin();
  got.decode(p);
  EXPECT_TRUE(sig_of(got, o, true).read_error);
}

// ---- the ends of the chunks

hobject_t name(int o, snapid_t snap = CEPH_NOSNAP) {
  char n[8];
  snprintf(n, sizeof n, "o%04d", o);
  return hobject_t(object_t(n), "", snap, 7, 1, "");  // one hash: in the order of their names
}
const hobject_t kPgBegin(object_t(), "", 0, 0, 1, ""), kPgEnd(object_t(), "", 0, 0, 2, "");  // the pool's only PG

// The chunks of a PG whose objects have so many clones each, as scrub_loop makes
// them. Each covers whole objects, and together they cover each once.
std::vector<size_t> chunks(const std::vector<int>& clones) {
  std::set<hobject_t> names;
  for (size_t o = 0; o < clones.size(); ++o) {
    names.insert(name(o));
    for (int c = 1; c <= clones[o]; ++c) names.insert(name(o, c));
  }
  std::vector<size_t> sizes;
  size_t seen = 0;
  for (hobject_t start = kPgBegin; start < kPgEnd;) {
    // Store::list(start, pg_end, 64, &next)
    auto b = names.lower_bound(start), it = b;
    for (int n = 0; n < 64 && it != names.end(); ++n) ++it;
    const hobject_t end = chunk_end(b == names.end() ? start : *b, it == names.end() ? kPgEnd : *it, kPgEnd);
    EXPECT_TRUE(start < end && !(kPgEnd < end));
    if (!(start < end)) break;
    auto e = names.lower_bound(end);
    sizes.push_back(std::distance(b, e));
    seen += sizes.back();
    if (e != names.end() && e != names.begin()) {
      EXPECT_NE(std::prev(e)->get_head(), e->get_head());
    }
    for (size_t o = 0; o < clones.size(); ++o) {  // a clone made meanwhile: where its head is
      auto in = [&](const hobject_t& h) { return !(h < start) && h < end; };
      EXPECT_EQ(in(name(o)), in(name(o, 1)));
      EXPECT_EQ(in(name(o)), in(name(o, 1000000)));
    }
    start = end;
  }
  EXPECT_EQ(seen, names.size());
  return sizes;
}
using Sizes = std::vector<size_t>;

TEST(ScrubChunk, NoClones) {
  EXPECT_EQ(chunks({}), Sizes({0}));
  EXPECT_EQ(chunks({0}), Sizes({1}));
  EXPECT_EQ(chunks(std::vector<int>(63)), Sizes({63}));
  EXPECT_EQ(chunks(std::vector<int>(64)), Sizes({64}));
  EXPECT_EQ(chunks(std::vector<int>(65)), Sizes({64, 1}));
  EXPECT_EQ(chunks(std::vector<int>(128)), Sizes({64, 64}));
}
TEST(ScrubChunk, TheLimitIsAmongAnObjectsClones) {
  std::vector<int> v(63);  // 63 names, then an object of 2, 3, ...
  for (int c : {1, 2, 62, 63}) {
    v.resize(63);
    v.push_back(c);
    EXPECT_EQ(chunks(v), Sizes({63, size_t(c) + 1})) << c;
  }
  EXPECT_EQ(chunks({61, 1, 0}), Sizes({64, 1}));  // it ends with the head, as it is
}
TEST(ScrubChunk, OneObjectWithMoreClonesThanAChunk) {
  EXPECT_EQ(chunks({62}), Sizes({63}));
  EXPECT_EQ(chunks({63}), Sizes({64}));
  // The last object of the PG: an empty chunk follows.
  EXPECT_EQ(chunks({64}), Sizes({65, 0}));
  EXPECT_EQ(chunks({1000}), Sizes({1001, 0}));
  EXPECT_EQ(chunks({0, 1000, 0}), Sizes({1, 1001, 1}));
  EXPECT_EQ(chunks({64, 64, 64}), Sizes({65, 65, 65, 0}));
}

}  // namespace
