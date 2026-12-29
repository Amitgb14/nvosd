// bench/key-length: the keys and values that its client makes.
#include <gtest/gtest.h>

#include <algorithm>
#include <set>

#include "../bench/key-length/keys.h"

using namespace keylen;

TEST(KeyLength, LengthsAndNoTwoAlike) {
  for (unsigned len : {16u, 17u, 31u, 32u, 128u, 512u, 1000u})
    for (bool common : {false, true}) {
      std::set<std::string> all;
      for (uint64_t i = 0; i < 5000; ++i) {
        const std::string k = key(i, len, common);
        EXPECT_EQ(k.size(), len);
        EXPECT_EQ(k, key(i, len, common));
        all.insert(k);
      }
      EXPECT_EQ(all.size(), 5000u) << len << common;
    }
}

TEST(KeyLength, WhereTheyDiffer) {
  std::set<char> first, last;
  for (uint64_t i = 0; i < 1000; ++i) {
    const std::string c = key(i, 128, true), d = key(i, 128, false);
    EXPECT_EQ(c.substr(0, 112), std::string(112, 'k'));
    first.insert(d.front());
    last.insert(d.back());
    EXPECT_EQ(std::count(d.begin(), d.end(), 'k'), 0);
  }
  EXPECT_EQ(first.size(), 16u);
  EXPECT_EQ(last.size(), 16u);
  EXPECT_EQ(key(5, 16, true), key(5, 16, false));  // nothing in common is left at 16
}

TEST(KeyLength, ValuesSayWhose) {
  for (unsigned size : {16u, 100u, 4096u, 1u << 20}) {
    EXPECT_EQ(value(3, size).size(), size);
    EXPECT_EQ(value(3, size).substr(0, 16), key(3, 16, false));
    EXPECT_NE(value(3, size).substr(0, 16), value(4, size).substr(0, 16));
  }
}
