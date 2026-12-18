// The CRUSH update an OSD sends when it starts: as ceph-osd builds it, so
// that crush_location and osd_crush_update_on_start keep an OSD where it
// was put (an OSD in a root of its own must not move itself to "default").
#include <gtest/gtest.h>

#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/hostname.h"
#include "crush/CrushLocation.h"
#include "include/msgr.h"
#include "osd/crush_update.h"

namespace {

class CrushUpdateTest : public ::testing::Test {
 protected:
  void SetUp() override {
    CephInitParameters ip(CEPH_ENTITY_TYPE_OSD);
    cct = common_preinit(ip, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  }
  void TearDown() override { cct->put(); }
  // As global_init does at start, after the config is read.
  void set(const std::string& k, const std::string& v) {
    ASSERT_EQ(cct->_conf.set_val(k, v), 0) << k;
    cct->_conf.apply_changes(nullptr);
    ASSERT_EQ(cct->crush_location.update_from_conf(), 0);
  }
  CephContext* cct = nullptr;
};

TEST_F(CrushUpdateTest, DefaultIsThisHostUnderRootDefault) {
  set("crush_location", "");
  EXPECT_EQ(nvosd::crush_update_command(cct, 7, 0.01),
            R"({"prefix": "osd crush create-or-move", "id": 7, "weight": 0.0100, "args": ["host=)" +
                ceph_get_short_hostname() + R"(", "root=default"]})");
}

TEST_F(CrushUpdateTest, CrushLocationIsHonoured) {
  set("crush_location", "root=nvosd host=h1-nvosd");
  EXPECT_EQ(nvosd::crush_update_command(cct, 12, 1.5),
            R"({"prefix": "osd crush create-or-move", "id": 12, "weight": 1.5000, )"
            R"("args": ["host=h1-nvosd", "root=nvosd"]})");
}

TEST_F(CrushUpdateTest, UpdateOnStartOffSendsNothing) {
  set("crush_location", "root=nvosd host=h1-nvosd");
  set("osd_crush_update_on_start", "false");
  EXPECT_EQ(nvosd::crush_update_command(cct, 12, 1.5), "");
}

TEST_F(CrushUpdateTest, InitialWeightOverridesTheStoreSize) {
  set("crush_location", "root=nvosd host=h1-nvosd");
  set("osd_crush_initial_weight", "0");  // as ceph-osd: join without data
  EXPECT_EQ(nvosd::crush_update_command(cct, 3, 2.0),
            R"({"prefix": "osd crush create-or-move", "id": 3, "weight": 0.0000, )"
            R"("args": ["host=h1-nvosd", "root=nvosd"]})");
}

}  // namespace
