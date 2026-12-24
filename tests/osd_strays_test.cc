// When a PG's copies on OSDs that no longer serve it may go (src/osd/strays.h).
#include <gtest/gtest.h>

#include <functional>
#include <memory>

#include "osd/strays.h"

namespace {

// What strays.h asks of a PeeringState.
struct FakeState {
  struct Info {
    struct {
      unsigned same_interval_since = 10;
    } history;
  } info;
  bool primary = true, clean = true, deleting = false;
  int purged = 0;
  const Info& get_info() const { return info; }
  bool is_primary() const { return primary; }
  bool is_clean() const { return clean; }
  bool is_deleting() const { return deleting; }
  void purge_strays() { ++purged; }
};

struct Strays : ::testing::Test {
  std::unique_ptr<FakeState> pg = std::make_unique<FakeState>();
  std::function<void(int)> clean() {
    return nvosd::osd::purge_strays_once_clean(*pg, [this] { return pg.get(); });
  }
};

TEST_F(Strays, GoOnceTheCommitIsDone) {
  auto committed = clean();
  EXPECT_EQ(pg->purged, 0);  // not before
  committed(0);
  EXPECT_EQ(pg->purged, 1);
}

TEST_F(Strays, StayIfTheCommitFailed) {
  clean()(-28);
  EXPECT_EQ(pg->purged, 0);
}

// The PG was removed meanwhile, with its pool for example.
TEST_F(Strays, ThePgIsGone) {
  auto committed = clean();
  pg.reset();
  committed(0);
}

TEST_F(Strays, ThePgIsBeingRemoved) {
  auto committed = clean();
  pg->deleting = true;
  committed(0);
  EXPECT_EQ(pg->purged, 0);
}

// It was removed, and is back with what another OSD has.
TEST_F(Strays, AnotherPgOfThatName) {
  auto committed = clean();
  pg = std::make_unique<FakeState>();
  pg->info.history.same_interval_since = 12;
  committed(0);
  EXPECT_EQ(pg->purged, 0);
}

TEST_F(Strays, ANewIntervalThatIsNotCleanYet) {
  auto committed = clean();
  pg->info.history.same_interval_since = 11;
  pg->clean = false;
  committed(0);
  EXPECT_EQ(pg->purged, 0);
}

// Clean again before the first commit is done: only the commit of that counts.
TEST_F(Strays, ANewIntervalThatIsClean) {
  auto first = clean();
  pg->info.history.same_interval_since = 11;
  auto second = clean();
  first(0);
  EXPECT_EQ(pg->purged, 0);
  second(0);
  EXPECT_EQ(pg->purged, 1);
}

TEST_F(Strays, NoLongerPrimary) {
  auto committed = clean();
  pg->primary = false;
  committed(0);
  EXPECT_EQ(pg->purged, 0);
}

// The same interval, but an object was found damaged.
TEST_F(Strays, NoLongerClean) {
  auto committed = clean();
  pg->clean = false;
  committed(0);
  EXPECT_EQ(pg->purged, 0);
}

}  // namespace
