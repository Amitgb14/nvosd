// nvosd's version string: the release number from CMakeLists.txt's
// project(), and the commit it was built from.
#include <regex>
#include <string>

#include <gtest/gtest.h>

#include "version.h"

TEST(Version, NumberIsTheProjectVersion) {
  EXPECT_STREQ(nvosd::version_number(), NVOSD_TEST_PROJECT_VERSION);
}

TEST(Version, StringNamesTheNumberAndTheCommit) {
  std::string v = nvosd::version();
  // "0.1.0 (1a43bd2b29)", "0.1.0 (1a43bd2b29-dirty)", or "0.1.0 (unknown)"
  // when built outside a git checkout (from a source tarball).
  std::regex re(R"(^(\d+\.\d+\.\d+) \(([0-9a-f]{10,}(-dirty)?|unknown)\)$)");
  std::smatch m;
  ASSERT_TRUE(std::regex_match(v, m, re)) << v;
  EXPECT_EQ(m[1], nvosd::version_number());
}
