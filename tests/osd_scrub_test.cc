#include <gtest/gtest.h>

#include "osd/scrub_compare.h"

using namespace nvosd::osd;

namespace {

const pg_shard_t P(0), R1(1), R2(2);  // the primary and two replicas

Signature copy(uint32_t digest) {
  Signature s;
  s.exists = s.deep = true;
  s.size = 4096;
  s.digest = digest;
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

}  // namespace
