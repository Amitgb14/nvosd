// What a primary knows of the room in its replicas' stores (#98).
#include <gtest/gtest.h>

#include <deque>
#include <random>
#include <vector>

#include "osd/peer_room.h"

using nvosd::osd::PeerRoom;
using nvosd::osd::room_from_result;
using nvosd::osd::room_share;
using nvosd::osd::room_to_result;

namespace {

using Room = PeerRoom<int>;
using Go = Room::Go;
using Map = Room::Map;
constexpr uint64_t kMiB = 1 << 20;
const Room::Time t0{std::chrono::hours(1)};
const auto fresh = Room::kFresh;

TEST(PeerRoom, ResultCarriesTheRoom) {
  uint64_t b = 7;
  EXPECT_FALSE(room_from_result(0, &b));  // ceph-osd, an older build
  EXPECT_FALSE(room_from_result(-28, &b));
  EXPECT_EQ(b, 7u);
  EXPECT_EQ(room_to_result(0), 1);
  for (uint64_t v : {uint64_t(0), uint64_t(1), uint64_t(65535), uint64_t(65536), 5 * kMiB, uint64_t(1) << 46,
                     uint64_t(1) << 47, UINT64_MAX}) {
    const int32_t r = room_to_result(v);
    EXPECT_GT(r, 0);
    ASSERT_TRUE(room_from_result(r, &b));
    EXPECT_LE(b, std::max<uint64_t>(v, 1));  // never more than there is
    EXPECT_EQ(b == 0, v == 0);
    if (v < uint64_t(1) << 46) EXPECT_GE(b + 65536, v);
  }
}

TEST(PeerRoom, Share) {
  EXPECT_EQ(room_share(0.97, 0.97, 1000, 4), 0u);
  EXPECT_EQ(room_share(1.0, 0.97, 1000, 4), 0u);
  EXPECT_NEAR(double(room_share(0.47, 0.97, 16000, 4)), 500, 1);
  EXPECT_NEAR(double(room_share(0.47, 0.97, 4000, 0)), 500, 1);  // the last PG just went
  EXPECT_NEAR(double(room_share(0.5, 5, 4000, 1)), 500, 1);      // a ratio past the store's end
  EXPECT_EQ(room_share(0.5, 0, 1000, 1), 0u);
}

TEST(PeerRoom, UnknownPeersAreAsked) {
  Room r;
  // Nothing heard, and the map says nothing: as before.
  r.sent(1, 100 * kMiB);
  EXPECT_EQ(r.check(1, 100 * kMiB, Map::kFine, t0), Go::kYes);
  // Nearly full by the map: one at a time until it answers.
  EXPECT_EQ(r.check(1, 1, Map::kNearfull, t0), Go::kWait);
  EXPECT_EQ(r.check(2, 100 * kMiB, Map::kNearfull, t0), Go::kYes);
  // Full by the map: a small one may ask.
  EXPECT_EQ(r.check(2, Room::kSmall, Map::kFull, t0), Go::kYes);
  EXPECT_EQ(r.check(2, Room::kSmall + 1, Map::kFull, t0), Go::kFull);
  // One that says nothing (ceph-osd) looks after itself.
  r.told(1, 0, t0);
  for (auto m : {Map::kFine, Map::kNearfull, Map::kFull})
    EXPECT_EQ(r.check(1, 100 * kMiB, m, t0 + fresh * 9), Go::kYes);
}

TEST(PeerRoom, WritesStayWithinTheRoom) {
  Room r;
  r.told(1, room_to_result(10 * kMiB), t0);
  EXPECT_EQ(r.check(1, 4 * kMiB, Map::kFine, t0), Go::kYes);
  r.sent(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 6 * kMiB, Map::kFine, t0), Go::kYes);
  EXPECT_EQ(r.check(1, 6 * kMiB + 1, Map::kFine, t0), Go::kWait);
  r.acked(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 30 * kMiB, Map::kFine, t0), Go::kYes);  // larger than all: alone
  r.sent(1, 30 * kMiB);
  EXPECT_EQ(r.check(1, 0, Map::kFine, t0), Go::kWait);
  // Acks too many, or of a peer we know nothing of, do no harm.
  r.acked(1, 30 * kMiB);
  r.acked(1, 30 * kMiB);
  r.acked(7, 1);
  EXPECT_EQ(r.check(1, 10 * kMiB, Map::kFine, t0), Go::kYes);
}

TEST(PeerRoom, FullUntilItIsOld) {
  Room r;
  r.told(1, room_to_result(0), t0);
  EXPECT_EQ(r.check(1, 1, Map::kFine, t0), Go::kFull);
  EXPECT_EQ(r.check(1, 1, Map::kFine, t0 + fresh), Go::kFull);
  const auto later = t0 + fresh + std::chrono::milliseconds(1);
  // Then one asks again: also if the map never said that it is full.
  EXPECT_EQ(r.check(1, 4 * kMiB, Map::kFine, later), Go::kYes);
  r.sent(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 1, Map::kFine, later), Go::kWait);
  EXPECT_EQ(r.check(1, 4 * kMiB, Map::kFull, later), Go::kFull);
  r.told(1, room_to_result(kMiB), later);
  r.acked(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, kMiB, Map::kFull, later), Go::kYes);
  // Room that was there long ago counts only while the map says so too.
  EXPECT_EQ(r.check(1, 50 * kMiB, Map::kFine, later + fresh * 9), Go::kYes);
  r.sent(1, 1);
  EXPECT_EQ(r.check(1, 1, Map::kNearfull, later + fresh * 9), Go::kWait);
  r.clear();  // another interval
  EXPECT_EQ(r.check(1, 1, Map::kNearfull, later), Go::kYes);
}

// Many PGs, of other primaries, fill one replica: what is on its way to it when
// it is full is little.
TEST(PeerRoom, ManyPrimariesDoNotOverrunAReplica) {
  for (int seed = 0; seed < 50; ++seed) {
    std::mt19937 rng(seed);
    const int pgs = 1 + rng() % 40;
    const uint64_t size = 2048 * kMiB, op = seed % 2 ? 4 * kMiB : 64 << 10;
    uint64_t used = 0;
    std::vector<Room> primaries(pgs);
    std::deque<int> wire;  // writes on their way, by primary
    bool full = false;
    for (int step = 0; step < 400000 && !full; ++step) {
      const auto now = t0 + std::chrono::microseconds(step);
      const int p = rng() % pgs;
      const double f = double(used) / double(size);
      const Map map = Map::kFine;  // (the map is late)
      if (rng() % 3 && wire.size() < 2000) {
        if (primaries[p].check(0, op, map, now) == Go::kYes) {
          primaries[p].sent(0, op);
          wire.push_back(p);
        }
      } else if (!wire.empty()) {
        const int q = wire.front();
        wire.pop_front();
        used += op;
        primaries[q].acked(0, op);
        primaries[q].told(0, room_to_result(room_share(double(used) / double(size), 0.97, size, pgs)), now);
      }
      full = f >= 0.97;
    }
    if (!full) continue;  // (small writes: not that far in this many steps)
    // Each has one more on its way at most, besides what the shares allow.
    EXPECT_LE(used + wire.size() * op, uint64_t(0.97 * double(size)) + (pgs + 2) * op) << "seed " << seed;
  }
}

}  // namespace
