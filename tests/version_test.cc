// nvosd's version string: the release number from CMakeLists.txt's
// project(), its pre-release label ("beta"; none for a final release), and
// the commit it was built from.
#include <regex>
#include <string>

#include <gtest/gtest.h>

#include "version.h"

TEST(Version, NumberIsTheProjectVersionAndItsLabel) {
  std::string want = NVOSD_TEST_PROJECT_VERSION;
  if (*NVOSD_TEST_PRERELEASE) want += std::string("-") + NVOSD_TEST_PRERELEASE;
  EXPECT_EQ(nvosd::version_number(), want);
}

TEST(Version, StringNamesTheNumberAndTheCommit) {
  std::string v = nvosd::version();
  // "0.0.1-beta (1a43bd2b29)", "0.0.1-beta (1a43bd2b29-dirty)", "1.0.0 (...)",
  // or "0.0.1-beta (unknown)" when built outside a git checkout.
  std::regex re(R"(^(\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?) \(([0-9a-f]{10,}(-dirty)?|unknown)\)$)");
  std::smatch m;
  ASSERT_TRUE(std::regex_match(v, m, re)) << v;
  EXPECT_EQ(m[1], nvosd::version_number());
}
