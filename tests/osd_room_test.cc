// What a primary knows of the room in its replicas' stores (#98).
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "osd/peer_room.h"
#include "osd/room_line.h"
#include "osd/push.h"
#include "store/ceph_txn.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

using nvosd::osd::kPeerWrite;
using nvosd::osd::PeerRoom;
using nvosd::osd::room_from_result;
using nvosd::osd::room_share;
using nvosd::osd::room_to_result;

namespace {

using Room = PeerRoom<int>;
using Go = Room::Go;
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
  constexpr uint64_t kTiB = 1ull << 40;
  EXPECT_EQ(room_share(0.97, 0.97, kTiB, 0, 4), 0u);
  EXPECT_EQ(room_share(1.0, 0.97, kTiB, 0, 4), 0u);
  EXPECT_NEAR(double(room_share(0.47, 0.97, kTiB, 0, 4)), double(kTiB) / 32, 1e3);
  EXPECT_NEAR(double(room_share(0.47, 0.97, kTiB, 0, 0)), double(kTiB) / 8, 1e3);  // the last PG just went
  EXPECT_EQ(room_share(0.5, 0, kTiB, 0, 1), 0u);
  // A ratio past the store's end: that is where it ends, less a write.
  EXPECT_GT(room_share(0.9, 5, kTiB, 0, 1), 0u);
  EXPECT_EQ(room_share(1, 5, kTiB, 0, 1), 0u);
  // Full early enough for a write from every PG, less what the store has for
  // them past the ratio.
  EXPECT_GT(room_share(0.9, 0.97, 1024 * kMiB, 24 * kMiB, 8), 0u);
  EXPECT_EQ(room_share(0.9, 0.97, 1024 * kMiB, 24 * kMiB, 40), 0u);
  // However early that is: with too many PGs there is none on an empty store.
  EXPECT_GT(room_share(0.5, 0.97, 1024 * kMiB, 24 * kMiB, 100), 0u);
  EXPECT_EQ(room_share(0.6, 0.97, 1024 * kMiB, 24 * kMiB, 100), 0u);
  EXPECT_EQ(room_share(0, 0.97, 64 * kMiB, 0, 1000), 0u);
}

// From what fill a write that needs 8, 16 or 32 MiB does not go to a replica any
// more: the table in DESIGN, "Full OSDs". (0: not to an empty one.)
TEST(PeerRoom, WhereLargeWritesEnd) {
  constexpr uint64_t kGiB = 1024 * kMiB, slack = 24 * kMiB;
  struct { uint64_t gib; int pgs; double from[3]; } rows[] = {
      {1, 16, {0.45, 0, 0}},       {1, 50, {0, 0, 0}},          {10, 50, {0.81, 0.66, 0.35}},
      {10, 100, {0.65, 0.33, 0}},  {100, 50, {0.95, 0.94, 0.91}}, {100, 100, {0.94, 0.91, 0.84}},
      {100, 200, {0.91, 0.84, 0.72}}, {1000, 100, {0.97, 0.96, 0.96}}, {1000, 200, {0.96, 0.96, 0.94}}};
  for (auto& w : rows)
    for (int i = 0; i < 3; ++i) {
      SCOPED_TRACE(std::to_string(w.gib) + " GiB, " + std::to_string(w.pgs) + " PGs, " + std::to_string(8 << i) + " MiB");
      auto goes = [&](double full) { return room_share(full, 0.97, w.gib * kGiB, slack, w.pgs) >= (8 * kMiB << i); };
      if (w.from[i] == 0) EXPECT_FALSE(goes(0));
      else EXPECT_TRUE(goes(w.from[i] - 0.01) && !goes(w.from[i] + 0.01));
    }
}

TEST(PeerRoom, NothingKnownAskFirst) {
  Room r;
  for (const bool full : {false, true})
    for (const bool dropped : {false, true}) EXPECT_EQ(r.check(1, 1, full, dropped, t0), Go::kWait);
  EXPECT_TRUE(r.idle());
  EXPECT_TRUE(r.ask(1, 1, false, t0));
  EXPECT_FALSE(r.ask(1, 1, false, t0));
  EXPECT_TRUE(r.ask(2, 1, true, t0));  // (another peer)
  // One that says nothing (ceph-osd, an older build) looks after itself.
  r.told(1, 0, t0);
  r.sent(1, 1);
  EXPECT_FALSE(r.idle());
  for (const bool full : {false, true}) EXPECT_EQ(r.check(1, 100 * kMiB, full, true, t0 + fresh * 9), Go::kYes);
  r.acked(1, 1);
  EXPECT_TRUE(r.idle());
  EXPECT_FALSE(r.ask(1, 1, true, t0 + fresh * 9));
}

TEST(PeerRoom, WritesStayWithinTheRoom) {
  Room r;
  r.told(1, room_to_result(10 * kMiB), t0);
  EXPECT_EQ(r.check(1, 4 * kMiB, false, true, t0), Go::kYes);
  r.sent(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 6 * kMiB, false, true, t0), Go::kYes);
  EXPECT_EQ(r.check(1, 6 * kMiB, true, true, t0), Go::kYes);  // (what it said is newer than the map)
  EXPECT_EQ(r.check(1, 6 * kMiB + 1, false, true, t0), Go::kWait);
  // It is old: only one at a time, whatever it was.
  EXPECT_EQ(r.check(1, 1, false, true, t0 + fresh), Go::kYes);
  EXPECT_EQ(r.check(1, 1, false, true, t0 + fresh * 2), Go::kWait);
  r.acked(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 1, false, true, t0 + fresh * 2), Go::kYes);
  EXPECT_EQ(r.check(1, 10 * kMiB, false, true, t0), Go::kYes);  // all of it, alone
  r.sent(1, 10 * kMiB);
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kWait);
  // Acks too many, or of a peer we know nothing of, do no harm.
  r.acked(1, 10 * kMiB);
  r.acked(1, 10 * kMiB);
  r.acked(7, 1);
  EXPECT_EQ(r.check(1, 10 * kMiB, false, true, t0), Go::kYes);
  r.sent(1, 1);
  r.clear();  // another interval: nothing is known
  EXPECT_TRUE(r.idle());
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kWait);
}

TEST(PeerRoom, FullWaitsForTheMapThenClientsDo) {
  Room r;
  r.told(1, room_to_result(0), t0);
  // The map does not say it yet: a client that is told to go away now might
  // never hear when to come back.
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kWait);
  // One that gets an answer (FULL_TRY) has it at once, but only if it is full.
  EXPECT_EQ(r.check(1, 1, false, false, t0), Go::kNoRoom);
  r.told(2, room_to_result(4 * kMiB), t0);
  EXPECT_EQ(r.check(2, 4 * kMiB, false, false, t0), Go::kYes);
}

// To one that said "full" nothing goes, of any size, whatever the map says and
// however long ago it was: only the answer to a question changes that.
TEST(PeerRoom, NothingGoesToAFullOne) {
  using std::chrono::milliseconds;
  for (const uint64_t size : {uint64_t(0), uint64_t(1), uint64_t(4096), kMiB / 4, 4 * kMiB}) {
    for (const bool dropped : {false, true}) {
      Room r;
      r.told(1, room_to_result(0), t0);
      EXPECT_EQ(r.check(1, size, true, dropped, t0), Go::kNoRoom) << size;
      EXPECT_EQ(r.check(1, size, true, dropped, t0 + fresh), Go::kNoRoom) << size;
      EXPECT_FALSE(r.ask(1, 1, true, t0 + fresh));
      for (const bool full : {false, true})
        for (const auto later : {milliseconds(2001), milliseconds(200000)})
          EXPECT_EQ(r.check(1, size, full, dropped, t0 + later), Go::kWait) << size;  // for the answer
      const auto now = t0 + fresh * 2;
      EXPECT_TRUE(r.ask(1, 1, true, now));
      EXPECT_FALSE(r.ask(1, 1, true, now + milliseconds(999)));
      EXPECT_TRUE(r.ask(1, 1, true, now + Room::kAskAgain));  // it was lost
      r.told(1, room_to_result(0), now + Room::kAskAgain);
      EXPECT_EQ(r.check(1, size, true, dropped, now + Room::kAskAgain), Go::kNoRoom) << size;
      r.told(1, room_to_result(8 * kMiB), now + Room::kAskAgain);
      EXPECT_EQ(r.check(1, size, true, dropped, now + Room::kAskAgain), Go::kYes) << size;
    }
  }
}

TEST(PeerRoom, WhoIsAsked) {
  Room r;
  // Room, long ago: with the map full it is asked, else the next write does it.
  r.told(1, room_to_result(8 * kMiB), t0);
  EXPECT_FALSE(r.ask(1, 1, true, t0));
  EXPECT_FALSE(r.ask(1, 1, false, t0 + fresh * 2));
  EXPECT_EQ(r.check(1, 1, false, true, t0 + fresh * 2), Go::kYes);
  EXPECT_EQ(r.check(1, 1, true, true, t0 + fresh * 2), Go::kWait);
  EXPECT_TRUE(r.ask(1, 1, true, t0 + fresh * 2));
  r.clear();
  EXPECT_TRUE(r.ask(1, 1, false, t0 + fresh * 2));  // a new interval
}

// One larger than the room waits until nothing is in flight. Small ones that
// come all the time do not pass it.
TEST(PeerRoom, ALargeWriteGetsItsTurn) {
  Room r;
  r.told(1, room_to_result(2 * kMiB), t0);
  std::vector<uint64_t> flight;
  uint64_t large = 0, small = 0;  // places
  auto go = [&](uint64_t size, uint64_t* place) {  // as PG::peers_have_room()
    auto g = r.check(1, size, false, true, t0);
    if (!r.first_in_line(*place)) g = Go::kWait;
    if (g == Go::kWait && !*place) *place = r.stand_in_line();
    if (g != Go::kYes) return false;
    r.leave_line(*place);
    *place = 0;
    r.sent(1, size);
    flight.push_back(size);
    return true;
  };
  EXPECT_TRUE(go(4096, &small));
  EXPECT_FALSE(go(4 * kMiB, &large));
  bool sent = false;
  for (int i = 0; i < 100 && !sent; ++i) {
    go(4096, &small);  // one more comes, and then an ack
    r.acked(1, flight.front());
    flight.erase(flight.begin());
    r.told(1, room_to_result(2 * kMiB), t0);
    sent = go(4 * kMiB, &large);
  }
  EXPECT_TRUE(sent);
  r.acked(1, 4 * kMiB);
  EXPECT_TRUE(go(4096, &small));  // which waited behind it
  EXPECT_TRUE(r.first_in_line(0));
  // A place given up, or of another interval, holds nobody up.
  const auto p = r.stand_in_line(), q = r.stand_in_line();
  EXPECT_FALSE(r.first_in_line(0));
  EXPECT_FALSE(r.first_in_line(q));
  r.leave_line(p);
  EXPECT_TRUE(r.first_in_line(q));
  r.clear();
  EXPECT_TRUE(r.first_in_line(0));
  EXPECT_NE(r.stand_in_line(), q);
}

// One that needs more than the peer said it takes, and more than every PG may send
// at once, does not go: not alone either, and not by what was said long ago.
TEST(PeerRoom, ALargeWriteDoesNotGo) {
  for (const bool full : {false, true})
    for (const bool dropped : {false, true}) {
      Room r;
      auto check = [&](uint64_t s, auto now) { return r.check(1, s, full, dropped, now); };
      r.told(1, room_to_result(2 * kMiB), t0);
      EXPECT_EQ(check(kPeerWrite, t0), Go::kYes);
      EXPECT_EQ(check(kPeerWrite + 1, t0), Go::kTooLarge);
      EXPECT_EQ(check(32 * kMiB, t0), Go::kTooLarge);
      EXPECT_FALSE(r.ask(1, 32 * kMiB, full, t0));
      // Old: there may be more room by now, or less. It is asked first.
      const auto t = t0 + fresh * 2;
      EXPECT_EQ(check(32 * kMiB, t), Go::kWait);
      EXPECT_TRUE(r.ask(1, 32 * kMiB, full, t));
      EXPECT_FALSE(r.ask(1, 32 * kMiB, full, t));
      r.told(1, room_to_result(32 * kMiB), t);
      EXPECT_EQ(check(32 * kMiB, t), Go::kYes);
      EXPECT_EQ(check(32 * kMiB + 1, t), Go::kTooLarge);
      r.sent(1, 1);
      EXPECT_EQ(check(32 * kMiB, t), Go::kWait);  // when that one is done
      r.acked(1, 1);
      EXPECT_EQ(check(32 * kMiB, t + fresh * 2), Go::kWait);  // not by the old answer
      r.told(1, room_to_result(0), t);
      EXPECT_NE(check(32 * kMiB, t), Go::kYes);
    }
}

// The replica says that a PG log makes its share small, or nothing. That refuses nothing for its
// size. One whose client gets an answer waits, too, but not for ever: until the log has waited so
// long that the map has the OSD as full, or 30 s for logs that are written.
TEST(PeerRoom, BehindALog) {
  using namespace std::chrono_literals;
  for (const bool full : {false, true}) {
    Room r;
    auto check = [&](uint64_t size, bool dropped, auto waited) { return r.check(1, size, full, dropped, t0, waited); };
    r.told(1, room_to_result(2 * kMiB), t0, true);
    EXPECT_EQ(check(kPeerWrite, false, 0s), Go::kYes);
    for (const auto waited : {0s, 6s, 1000s}) EXPECT_EQ(check(kPeerWrite + 1, true, waited), Go::kBehindLog);
    const auto limit = full ? std::chrono::seconds(7) : std::chrono::seconds(30);
    EXPECT_EQ(check(kPeerWrite + 1, false, limit - 1ms), Go::kBehindLog);
    EXPECT_EQ(check(kPeerWrite + 1, false, limit), Go::kTooLarge);
    r.told(1, room_to_result(0), t0, true);
    EXPECT_EQ(check(1, false, 0ms), Go::kBehindLog);
    EXPECT_EQ(check(1, false, limit - 1ms), Go::kBehindLog);
    EXPECT_EQ(check(1, false, limit), Go::kNoRoom);
    EXPECT_EQ(check(1, true, 0s), full ? Go::kNoRoom : Go::kWait);  // the flag tells that client
    // Full, or too small, without any log: at once, as ever.
    r.told(1, room_to_result(0), t0);
    EXPECT_EQ(check(1, false, 0s), Go::kNoRoom);
    r.told(1, room_to_result(2 * kMiB), t0);
    for (const bool dropped : {false, true}) EXPECT_EQ(check(kPeerWrite + 1, dropped, 0s), Go::kTooLarge);
  }
}

TEST(PeerRoom, AnyShort) {
  Room r;
  EXPECT_FALSE(r.any_short());
  r.told(1, 0, t0);  // an older build: says nothing
  r.told(2, room_to_result(kPeerWrite), t0);
  EXPECT_FALSE(r.any_short());
  r.told(3, room_to_result(kPeerWrite / 2), t0);
  EXPECT_TRUE(r.any_short());
  r.told(3, room_to_result(0), t0, true);  // it writes a PG log
  EXPECT_FALSE(r.any_short());
  r.told(3, room_to_result(0), t0);
  EXPECT_TRUE(r.any_short());
}

// What may be held in the log goes by these.
TEST(PeerRoom, LeastBesideLogsAndFullest) {
  Room r;
  EXPECT_EQ(r.least_beside_logs(), UINT64_MAX);
  EXPECT_EQ(r.fullest(), 0);
  r.told(1, 0, t0);  // an older build: says nothing
  EXPECT_EQ(r.least_beside_logs(), UINT64_MAX);
  r.told(2, room_to_result(30 * kMiB), t0, false, 0.70);
  r.told(3, room_to_result(0), t0, true, 0.75);  // it writes a PG log
  EXPECT_EQ(r.least_beside_logs(), 30 * kMiB);
  EXPECT_EQ(r.fullest(), 0.75);
  r.told(3, room_to_result(15 * kMiB), t0);
  EXPECT_EQ(r.least_beside_logs(), 15 * kMiB);
  EXPECT_EQ(r.fullest(), 0.70);
  r.clear();
  EXPECT_EQ(r.fullest(), 0);
}

// For the log: who has the least room.
TEST(PeerRoom, Least) {
  PeerRoom<int> p;
  const PeerRoom<int>::Time t0{};
  EXPECT_FALSE(p.least());
  p.told(1, 0, t0);  // an older build: says nothing
  EXPECT_FALSE(p.least());
  p.told(2, nvosd::osd::room_to_result(30 * kMiB), t0);
  p.told(3, nvosd::osd::room_to_result(15 * kMiB), t0);
  EXPECT_EQ(p.least(), std::pair(3, 15 * kMiB));
  p.told(2, nvosd::osd::room_to_result(0), t0);
  EXPECT_EQ(p.least(), std::pair(2, uint64_t(0)));
  p.clear();
  EXPECT_FALSE(p.least());
}

TEST(NowAndThen, Counts) {
  nvosd::osd::NowAndThen n;
  const std::chrono::steady_clock::time_point t0{};  // (the clock's start is a time like any other)
  const auto every = n.kEvery;
  EXPECT_EQ(n.next(t0), 0u);
  EXPECT_FALSE(n.next(t0));
  EXPECT_FALSE(n.next(t0 + every - std::chrono::nanoseconds(1)));
  EXPECT_EQ(n.next(t0 + every), 2u);
  EXPECT_FALSE(n.next(t0 + every));
  EXPECT_EQ(n.next(t0 + 100 * every), 1u);
  EXPECT_EQ(n.next(t0 + 101 * every), 0u);
}

// What becomes of a write without room, and who says that it is full.
TEST(PeerRoom, NoRoom) {
  using nvosd::FullAction;
  using nvosd::osd::no_room;
  constexpr unsigned w = CEPH_OSD_FLAG_WRITE, tr = CEPH_OSD_FLAG_FULL_TRY, force = CEPH_OSD_FLAG_FULL_FORCE;
  for (const float failsafe : {0.97f, 97.0f, 1.0f}) {
    auto is = [&](bool here, bool large, unsigned flags, FullAction a, bool say) {
      const auto n = no_room(here, large, failsafe, flags);
      EXPECT_EQ(n.action, a);
      EXPECT_EQ(n.say_full, say);
    };
    is(true, false, w, FullAction::kDrop, true);    // the client waits for the flags: they must come
    is(false, false, w, FullAction::kDrop, false);  // the replica says so of itself
    for (const unsigned f : {w | tr, w | force, 0u}) is(true, false, f, FullAction::kEnospc, false);
    // Only its size: it would wait for ever, and the others with it.
    is(true, true, w, FullAction::kEnospc, false);
    is(false, true, w, FullAction::kEnospc, false);
  }
}

// Many PGs, of other primaries, fill a replica's store: with what each knows,
// or nothing (after a pause, in a new interval), and answers and the OSD map
// that come late. The replica commits all it gets at once: none is refused,
// though its own clients write too. Then deletes make room, and all goes on.
struct ReplicaCase {
  const char* name;
  int pgs;
  uint64_t size;
  int kind;  // 0: data, 1: large omap values, 2: many omap keys, 3: all, and clones,
             // 4: some keys all over a large omap, which need far more than their bytes
  uint64_t bytes = 0;    // of data in each write (0: 4 MiB)
  bool dropped = true;   // else FULL_TRY, FULL_FORCE: the map's flag does not stop the client
};
void PrintTo(const ReplicaCase& c, std::ostream* o) { *o << c.name; }
class ReplicaTest : public ::testing::TestWithParam<ReplicaCase> {};
INSTANTIATE_TEST_SUITE_P(Room, ReplicaTest,
                         ::testing::Values(ReplicaCase{"one", 1, 256 * kMiB, 3}, ReplicaCase{"data", 40, 1024 * kMiB, 0},
                                           ReplicaCase{"omap", 40, 1024 * kMiB, 1}, ReplicaCase{"keys", 4, 192 * kMiB, 2},
                                           ReplicaCase{"mix", 16, 768 * kMiB, 3},
                                           ReplicaCase{"spread", 4, 512 * kMiB, 4, 0, false},
                                           ReplicaCase{"spreadPlain", 4, 512 * kMiB, 4, 0, true},
                                           // Writes that go on when it is full, as the MDS's.
                                           ReplicaCase{"small", 1, 256 * kMiB, 0, 4096, false},
                                           ReplicaCase{"middle", 4, 256 * kMiB, 0, 64 << 10, false},
                                           ReplicaCase{"middlePlain", 4, 256 * kMiB, 0, 64 << 10, true},
                                           ReplicaCase{"upTo256K", 4, 256 * kMiB, 0, 248 << 10, false}),
                         [](auto& i) { return std::string(i.param.name); });
TEST_P(ReplicaTest, TakesAllItsPrimariesSend) {
  const ReplicaCase c = GetParam();
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  using std::chrono::microseconds;
  const std::string path = "/var/tmp/nvosd-room-" + std::to_string(getpid()) + c.name;
  auto obj = [](const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 0, 1, ""); };
  auto bl = [](size_t n, char ch) {
    ceph::bufferlist b;
    b.append(std::string(n, ch));
    return b;
  };
  std::mt19937 rng(c.pgs + c.kind);
  auto main = [&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 32 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, c.size, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) {
      ADD_FAILURE() << err;
      co_return;
    }
    auto& r = rt::Reactor::current();
    auto now = t0;                // the primaries' clock: with pauses
    bool full = false;            // in the map
    std::vector<std::string> have, busy;
    int next = 0, sent = 0, own = 0, held = 0, refused = 0, asked = 0;
    constexpr int kSent = 20;  // the primaries', at least, in each round
    double fullest = 0;
    bool stop = false;
    int too_large = 0;
    auto make = [&](store::Txn* t) {
      const std::string n = "o" + std::to_string(next++);
      const int kind = c.kind == 3 ? int(rng() % 4) : c.kind;
      if (kind == 0) t->write(obj(n), 0, bl(c.bytes ? c.bytes : 4 * kMiB, 'd'));
      if (kind == 1) t->omap_setkeys(obj(n), {{"k", bl(2 * kMiB - 100, 'v')}});
      if (kind == 2) {
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = 0; k < 10000; ++k) kv["k" + std::to_string(k)] = bl(100, 'v');
        t->omap_setkeys(obj(n), kv);
      }
      if (kind == 4) {
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = int(100 + rng() % 4000); k > 0; --k) kv["k" + std::to_string(rng() % 400000)] = bl(100, 'w');
        t->omap_setkeys(obj("big"), kv);
        return std::string("big");
      }
      if (kind == 3 && have.empty()) t->touch(obj(n));
      else if (kind == 3) t->clone(obj(have[rng() % have.size()]), obj(n));
      return n;
    };
    auto commit = [&](store::Txn t, std::string n) -> rt::Task<void> {
      const int rc = co_await s->commit(std::move(t));
      EXPECT_EQ(rc, 0) << n << " at " << s->fullness();
      if (n != "big") have.push_back(n);
      fullest = std::max(fullest, s->fullness());
    };
    auto map = [&](bool f) {
      rt::spawn_fn([&, f]() -> rt::Task<void> {
        co_await r.sleep_for(microseconds(3000));
        full = f;
      });
    };
    auto answer = [&](Room* room) -> rt::Task<void> {
      ++asked;
      if (rng() % 10 == 0) co_return;  // lost
      co_await r.sleep_for(microseconds(rng() % 2000));
      room->told(0, room_to_result(room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs)), now);
      // The map says full on and off, by what else the OSD tells.
      if (rng() % 4 == 0) map(rng() % 2);
    };
    auto pg = [&](Room* room) -> rt::Task<void> {
      rt::WaitGroup wg;
      for (int i = 0; !stop && !::testing::Test::HasFailure(); ++i) {
        const int dice = int(rng() % 100);
        if (dice < 3) now += fresh * 2;  // a pause: what was said is old
        if (dice > 90) co_await r.sleep_for(microseconds(rng() % 5000));
        if (dice == 50 && room->idle()) room->clear();
        store::Txn t;
        const std::string n = make(&t);
        const store::Need need = co_await s->need(t);  // (the primary's store has the same)
        Go go = Go::kWait;
        while (!stop && (go = room->check(0, need.size(), full, c.dropped, now)) != Go::kYes) {
          ++(go == Go::kWait ? held : refused);
          if (room->ask(0, need.size(), full, now)) rt::spawn_fn([&, room]() -> rt::Task<void> { return answer(room); });
          // (While all is full it is full for long: some hours in all.)
          now += c.bytes ? microseconds(100000) : microseconds(500);
          co_await r.sleep_for(microseconds(c.bytes ? 50 : 200));
          if (go == Go::kTooLarge) ++too_large;
          if (go == Go::kTooLarge || (go == Go::kNoRoom && !c.dropped)) break;  // the client is told so, and sends another
        }
        if (stop) break;
        if (go != Go::kYes) continue;
        ++sent;
        room->sent(0, need.size());
        wg.add();
        rt::spawn_fn([&, room, n, size = need.size(), t = std::move(t)]() mutable -> rt::Task<void> {
          co_await r.sleep_for(microseconds(rng() % 2000));
          co_await commit(std::move(t), n);
          const uint64_t left = room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs);
          if ((left == 0) != full) map(left == 0);
          co_await r.sleep_for(microseconds(rng() % 2000));
          room->acked(0, size);
          room->told(0, room_to_result(left), now);
          wg.done();
        });
        co_await r.sleep_for(microseconds(rng() % 300));
      }
      co_await wg.wait();
    };
    auto client = [&]() -> rt::Task<void> {  // of the PGs this store's OSD is the primary of
      while (!stop && !::testing::Test::HasFailure()) {
        store::Txn t;
        const std::string n = make(&t);
        const store::Need need = co_await s->need(t);
        // (Until the primaries had their turn it must not fill the store alone.)
        const bool turn = sent > kSent || own < kSent;
        if (turn && s->fullness() < 0.97 && co_await s->admit(need) == 0 && s->has_room(need)) {
          t.need = need;
          ++own;
          co_await commit(std::move(t), n);
        }
        co_await r.sleep_for(microseconds(3000));
      }
    };
    for (int round = 0; round < 2; ++round) {
      std::vector<Room> rooms(c.pgs);
      rt::WaitGroup wg;
      stop = false;
      sent = own = held = refused = asked = 0;
      if (c.kind == 4) {
        for (int k = 0; k < 400000 && round == 0;) {
          std::map<std::string, ceph::bufferlist> kv;
          for (int e = k + 20000; k < e; ++k) kv["k" + std::to_string(k)] = bl(100, 'v');
          store::Txn t;
          t.omap_setkeys(obj("big"), kv);
          co_await commit(std::move(t), "big");
        }
      }
      while ((c.bytes || c.kind == 4) && s->fullness() < 0.9) {  // (small ones take long)
        store::Txn t;
        const std::string n = "f" + std::to_string(next++);
        t.write(obj(n), 0, bl(4 * kMiB, 'f'));
        co_await commit(std::move(t), n);
      }
      wg.add(c.pgs + 1);
      for (auto& room : rooms)
        rt::spawn_fn([&]() -> rt::Task<void> { co_await pg(&room); wg.done(); });
      rt::spawn_fn([&]() -> rt::Task<void> { co_await client(); wg.done(); });
      const int enough = c.bytes ? 10000 : c.kind == 4 ? 400 : 200;
      auto done = [&] {
        return sent > kSent && s->fullness() > 0.75 && held + refused > enough * c.pgs && (c.kind != 4 || (sent > 40 && too_large > 40));
      };
      // Until all of that has happened, however busy the machine is.
      const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(60);
      while (!done() && !::testing::Test::HasFailure() && std::chrono::steady_clock::now() < end) {
        co_await r.sleep_for(std::chrono::milliseconds(20));
        fullest = std::max(fullest, s->fullness());
      }
      stop = true;
      co_await wg.wait();
      std::cout << c.name << ": " << sent << " sent, " << own << " of its own, " << held << " times held, " << refused << " refused, " << asked << " questions, " << fullest
                << " full at most, " << too_large << " too large" << std::endl;
      if (c.kind == 4) EXPECT_GT(too_large, 0);
      EXPECT_GT(sent, kSent);
      EXPECT_GT(held + refused, 0);
      EXPECT_GT(fullest, 0.75);
      EXPECT_EQ(s->stats().ckpt_over, 0u);
      if (::testing::Test::HasFailure()) co_return;
      for (auto& n : have) {
        store::Txn t;
        t.remove(obj(n));
        EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "a delete at " << s->fullness();
      }
      have.clear();
      for (int i = 0; i < 4; ++i) co_await s->checkpoint();
      EXPECT_LT(s->fullness(), c.kind == 4 ? 0.5 : 0.2);
      EXPECT_GT(room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs), 0u);
      full = false;
    }
    co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
}

// What a checkpoint gives back is no want of room: an OSD whose omap changes all
// the time must not say that it is full for it.
TEST(RoomTest, ACheckpointThatIsDueIsNotFull) {
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  constexpr int kPgs = 8;
  const std::string path = "/var/tmp/nvosd-room-due-" + std::to_string(getpid());
  auto obj = [](const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 0, 1, ""); };
  int due = 0, early = 0;
  auto main = [&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 32 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 512 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    std::mt19937 rng(1);
    store::Need usual;
    usual.blocks = kPeerWrite / 4096;
    for (int i = 0; s->fullness() < 0.85 && i < 4000 && !::testing::Test::HasFailure(); ++i) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 0; k < 500; ++k) kv[std::to_string(rng())].append(std::string(1000, 'v'));
      store::Txn t;
      t.omap_setkeys(obj("o" + std::to_string(rng() % 100)), kv);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      if (s->has_room(usual)) continue;
      // Not now. After the checkpoints that are to come?
      const bool full = !nvosd::osd::has_usual_room(*s, 0.97, kPgs);
      if (co_await s->admit(usual) != 0) continue;
      ++due;
      early += full;
    }
    std::cout << due << " times a checkpoint was due, up to " << s->fullness() << std::endl;
    co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
  EXPECT_GT(due, 0);
  EXPECT_EQ(early, 0);
}

TEST(Promises, OneForEachPgAndNotForLong) {
  nvosd::osd::Promises<int> p;
  const auto keep = p.kKeep;
  EXPECT_EQ(p.sum(t0), 0u);
  p.drop(1);
  p.told(1, 10, t0);
  p.told(2, 5, t0 + keep / 2);
  EXPECT_EQ(p.sum(t0 + keep / 2), 15u);
  p.told(1, 7, t0 + keep / 2);  // less than before
  EXPECT_EQ(p.sum(t0 + keep), 12u);
  p.told(2, 0, t0 + keep);
  EXPECT_EQ(p.at_most(), 7u);
  p.told(2, 9, t0 + keep);
  EXPECT_EQ(p.at_most(), 16u);
  EXPECT_EQ(p.sum(t0 + keep + keep / 2), 9u);
  using nvosd::osd::kPeerWrite;
  p.told(3, 0, t0 + keep);  // "full": it sends nothing
  p.told(4, 3 * kPeerWrite, t0 + keep);
  EXPECT_EQ(p.may_come(t0 + keep, 0), 4 * kPeerWrite);  // (9 bytes are a share: one write)
  EXPECT_EQ(p.may_come(t0 + 2 * keep, 0), 0u);
  // A smaller one does not take back what went by the larger one, for as long as that counts.
  const auto t1 = t0 + 10 * keep;
  p.told(5, 3 * kPeerWrite, t1);
  for (int i = 1; i <= 4; ++i) p.told(5, i % 2, t1 + i * keep / 4 - std::chrono::milliseconds(1));
  EXPECT_EQ(p.may_come(t1 + keep, 0), 3 * kPeerWrite);
  for (int i = 5; i <= 12; ++i) p.told(5, 0, t1 + i * keep / 4);
  EXPECT_EQ(p.may_come(t1 + 3 * keep, 0), 0u) << "for ever, as long as it writes";
  EXPECT_EQ(p.sum(t1 + 4 * keep), 0u);
  p.told(2, 9, t0 + keep);
  p.drop(2);
  EXPECT_EQ(p.sum(t0 + keep), 0u);
  EXPECT_EQ(p.at_most(), 0u);
}

// A primary that is told "full" asks again and again. The large share it had before counts for its
// 4 s, or little more: a PG log that waits for it is in before the OSD says that it is full (7 s).
TEST(Promises, AnOldShareEndsAlsoIfThePrimaryAsksOn) {
  using namespace std::chrono_literals;
  using nvosd::osd::kPeerWrite;
  for (const auto every : {10ms, 500ms, 1000ms, 2000ms, 3999ms})
    for (const auto begin : {0ms, 1ms, 999ms, 1500ms, 3999ms}) {
      nvosd::osd::Promises<int> p;
      for (auto t = 0ms; t < begin; t += 100ms) p.told(1, 1, t0 + t);  // (a window may have begun before)
      p.told(1, 9 * kPeerWrite, t0 + begin);
      auto ends = 0ms;
      auto asked = 0ms, first = 0ms;  // when it was told "full"
      for (auto t = 1ms; t < 20s && ends == 0ms; t += 1ms) {
        if (t - asked >= every) p.told(1, 0, t0 + begin + (asked = t)), first = first == 0ms ? t : first;
        if (p.may_come(t0 + begin + t, 0) == 0) ends = t;
      }
      EXPECT_GE(ends, p.kKeep) << every.count() << " " << begin.count();
      EXPECT_LE(ends, first + p.kKeep + 1s) << every.count() << " " << begin.count();
    }
  // The largest that still counts, not the last one: 9, then 5, then 2, a second apart.
  nvosd::osd::Promises<int> p;
  for (int i = 0; i < 3; ++i) p.told(1, (i == 0 ? 9 : i == 1 ? 5 : 2) * kPeerWrite, t0 + i * 1000ms);
  EXPECT_EQ(p.may_come(t0 + 3999ms, 0), 9 * kPeerWrite);
  p.told(1, 0, t0 + 4500ms);
  EXPECT_GE(p.may_come(t0 + 4999ms, 0), 5 * kPeerWrite);
  // Told "full" after 4.5 s: until then it could send one usual write by the last share.
  EXPECT_EQ(p.may_come(t0 + 8499ms, 0), kPeerWrite);
  EXPECT_EQ(p.may_come(t0 + 8500ms, 0), 0u);
}

// A primary that heard a share and wrote nothing since may send one write by it, however long ago
// that was: it counts until some seconds after it is told "full". Not after another interval.
TEST(Promises, AnIdleOneMaySendOneWrite) {
  using namespace std::chrono_literals;
  using nvosd::osd::kPeerWrite;
  constexpr uint64_t all = UINT64_MAX;
  nvosd::osd::Promises<int> p;
  p.told(1, 9 * kPeerWrite, t0);
  p.told(2, 1, t0);
  p.told(3, 0, t0);
  p.told(4, 1, t0);
  p.told_full(5, t0);  // one that never heard a share
  EXPECT_EQ(p.may_come(t0 + 1s, all), 11 * kPeerWrite);
  for (const auto t : {6s, 60s, 100000s}) {
    EXPECT_EQ(p.sum(t0 + t), 0u) << "own clients leave it free besides, for each PG";
    EXPECT_EQ(p.may_come(t0 + t, all), 3 * kPeerWrite);
    EXPECT_EQ(p.may_come(t0 + t, 2 * kPeerWrite), 2 * kPeerWrite);
    EXPECT_EQ(p.may_come(t0 + t, 0), 0u);
  }
  const auto t1 = t0 + 200000s;
  p.told_full(1, t1);  // a write of before that can be on its way
  p.told(2, 0, t1);
  p.drop(4);
  EXPECT_EQ(p.may_come(t1, 0), 2 * kPeerWrite);
  EXPECT_EQ(p.may_come(t1 + 3999ms, 0), 2 * kPeerWrite);
  p.told_full(1, t1 + 4s);  // again: it goes by "full" already
  EXPECT_EQ(p.may_come(t1 + 5s, all), 0u);
  p.told(1, 1, t1 + 6s);
  EXPECT_EQ(p.may_come(t1 + 60s, all), kPeerWrite);
}

// Where a store ends, by its size and PGs: a write from every PG has its room behind that.
TEST(PeerRoom, End) {
  using nvosd::osd::room_end, nvosd::osd::room_lost;
  constexpr uint64_t kGiB = 1024 * kMiB;
  for (uint64_t size : {uint64_t(0), uint64_t(1), 64 * kMiB, kGiB, 10 * kGiB, 100 * kGiB, 500 * kGiB})
    for (size_t pgs : {0, 1, 30, 100, 200, 228, 1000, 100000})
      for (double failsafe : {0.0, 0.5, 0.97, 1.0, 5.0}) {
        const uint64_t slack = size / 43;
        const double end = room_end(failsafe, size, slack, pgs);
        EXPECT_GE(end, 0);
        EXPECT_LE(end, std::min(failsafe, 1.0));
        EXPECT_LE(end, room_end(failsafe, size, slack, pgs / 2) + 1e-9);
        if (end > 0) {
          EXPECT_GE((1 - end) * double(size) + double(slack) + 1, double(std::max<size_t>(1, pgs) * kPeerWrite)) << size << " " << pgs;
        }
      }
  EXPECT_NEAR(room_end(0.97, kGiB, 24 * kMiB, 100), 0.58, 0.01);
  EXPECT_NEAR(room_end(0.97, kGiB, 24 * kMiB, 200), 0.14, 0.01);
  EXPECT_EQ(room_end(0.97, kGiB, 24 * kMiB, 240), 0);
  EXPECT_EQ(room_end(0.97, 100 * kGiB, 24 * kMiB, 200), 0.97);
  EXPECT_FALSE(room_lost(room_end(0.97, kGiB, 24 * kMiB, 30), 0.97));
  EXPECT_TRUE(room_lost(room_end(0.97, kGiB, 24 * kMiB, 100), 0.97));
  EXPECT_FALSE(room_lost(0.97, 5));
}

// What puts a pushed object of 4 MiB in place.
ceph::os::Transaction push(const std::string& name, nvosd::store::Store& s) {
  PushOp p;
  p.soid = hobject_t(object_t(name), "", CEPH_NOSNAP, 0, 1, "");
  p.data.append(std::string(4 * kMiB, 'p'));
  p.data_included.insert(0, p.data.length());
  p.recovery_info.soid = p.soid;
  p.recovery_info.size = p.data.length();
  p.after_progress.data_complete = p.after_progress.omap_complete = true;
  std::vector<ceph::os::Transaction> before;
  std::vector<hobject_t> temps;
  ceph::os::Transaction last;
  EXPECT_TRUE(nvosd::osd::place_pushes({&p}, coll_t(), shard_id_t::NO_SHARD, 16 * kMiB, s.max_record(), &before, &temps, &last));
  EXPECT_TRUE(before.empty());
  return last;
}

// An older build filled the store past the end that it has now, with 100 PGs. Data waits,
// pushes too, so recovery pauses. Deletes go on, and so do peering and what primaries
// have logged. Once enough is deleted the same push goes in.
TEST(AboveTheEnd, PushesWaitUntilSomethingIsDeleted) {
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  constexpr int kPgs = 100;
  const std::string path = "/var/tmp/nvosd-room-above-" + std::to_string(getpid());
  auto main = [&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 128 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 1024 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    auto& r = rt::Reactor::current();
    auto name = [](int n) { return hobject_t(object_t("o" + std::to_string(n)), "", CEPH_NOSNAP, 0, 1, ""); };
    auto write = [&](int n, uint64_t bytes) {
      ceph::bufferlist b;
      b.append(std::string(bytes, 'd'));
      store::Txn t;
      t.write(name(n), 0, b);
      return t;
    };
    int n = 0;
    while (s->fullness() < 0.75) EXPECT_EQ(co_await s->commit(write(n++, 4 * kMiB)), 0);
    const auto leave = [&] { return nvosd::osd::leave_free(*s, 0.97, kPgs, 0); };
    auto usual = [&] { return nvosd::osd::has_usual_room(*s, 0.97, kPgs); };
    auto pushed = [&]() -> rt::Task<int> {
      ceph::os::Transaction last = push("pushed", *s);
      int rc = co_await nvosd::osd::room_for_push(*s, last, leave, [] { return true; }, std::chrono::milliseconds(200));
      if (rc) co_return rc;
      store::Txn t;
      EXPECT_EQ(store::from_ceph(last, &t, nullptr), 0);
      co_return co_await s->commit(std::move(t));
    };
    EXPECT_FALSE(usual());
    EXPECT_EQ(co_await pushed(), -ENOSPC);
    // One logged write from half the PGs, and what peering writes: nobody asks for room there.
    for (int i = 0; i < kPgs / 2; ++i) EXPECT_EQ(co_await s->commit(write(100000 + i, 64 << 10)), 0);
    store::Txn info;
    info.omap_setkeys(name(200000), {{"info", ceph::bufferlist()}});
    EXPECT_EQ(co_await s->commit(std::move(info)), 0);
    int deleted = 0;
    for (; !usual() && deleted < n; ++deleted) {
      store::Txn t;
      t.remove(name(deleted));
      const store::Need need = co_await s->need(t);
      EXPECT_TRUE(need.frees());
      std::optional<Room::Time> until;
      EXPECT_EQ(co_await nvosd::osd::own_room(*s, need, leave, rt::Clock::now(), &until, [&](auto d) { return r.sleep_for(d); }), 0);
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_TRUE(usual());
    EXPECT_GT(deleted, 10);
    EXPECT_LT(deleted, n);
    int rc = -ENOSPC;
    for (int i = 0; i < 20 && rc == -ENOSPC; ++i) rc = co_await pushed();  // (as recovery does, again and again)
    EXPECT_EQ(rc, 0);
    co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
}

// A replica has told its PGs their shares. Its own clients then write as fast as
// they are let in, and just before the shares are 2 s old all PGs send at once what
// they may. Every commit must do, also with 180 PGs on this 1 GiB (of which some 900 MiB are for data), and with 200, where
// it is above its end from the start and all shares are 0: writes sent before that was so still come. Then the promises run out: the
// own clients go on. The same with what recovery brings in place of own clients.
struct PromiseCase {
  int pgs;
  double from;  // how full it is at the start
  bool come = true;  // the others' writes do; or the promises just run out
  bool pushes = false;
  bool large = false;  // the index has a page of 2.5 MiB: the store keeps twice as much for removals
};
void PrintTo(const PromiseCase& c, std::ostream* o) { *o << c.pgs << " PGs from " << c.from; }
class PromiseTest : public ::testing::TestWithParam<PromiseCase> {};
INSTANTIATE_TEST_SUITE_P(Room, PromiseTest,
                         ::testing::Values(PromiseCase{1, 0.3}, PromiseCase{8, 0.3}, PromiseCase{50, 0.3},
                                           PromiseCase{1, 0.7}, PromiseCase{8, 0.7}, PromiseCase{50, 0.7}, PromiseCase{1, 0.3, false},
                                           PromiseCase{8, 0.3, false}, PromiseCase{50, 0.3, false}, PromiseCase{100, 0.3, false},
                                           PromiseCase{1, 0.7, true, true}, PromiseCase{8, 0.7, true, true},
                                           PromiseCase{40, 0.7, true, true}, PromiseCase{50, 0.7, true, true},
                                           PromiseCase{8, 0.3, false, true}, PromiseCase{50, 0.3, false, true},
                                           PromiseCase{100, 0.3}, PromiseCase{100, 0.3, true, true}, PromiseCase{180, 0.02},
                                           PromiseCase{180, 0.02, true, true}, PromiseCase{200, 0.01},
                                           PromiseCase{200, 0.01, true, true},
                                           PromiseCase{1, 0.7, true, false, true}, PromiseCase{50, 0.7, true, false, true},
                                           PromiseCase{100, 0.3, true, true, true}, PromiseCase{180, 0.02, true, false, true},
                                           PromiseCase{200, 0.01, true, true, true}),
                         [](auto& i) { return std::to_string(i.param.pgs) + "from" + std::to_string(int(i.param.from * 100)) + (i.param.come ? "" : "idle") + (i.param.pushes ? "pushes" : "") + (i.param.large ? "large" : ""); });
TEST_P(PromiseTest, OwnClientsLeaveTheRoom) {
  const auto c = GetParam();
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  const std::string path = "/var/tmp/nvosd-room-own-" + std::to_string(getpid());
  auto write = [n = 0](uint64_t bytes) mutable {
    ceph::bufferlist b;
    b.append(std::string(bytes, 'd'));
    store::Txn t;
    t.write(hobject_t(object_t("o" + std::to_string(n++)), "", CEPH_NOSNAP, 0, 1, ""), 0, b);
    return t;
  };
  auto main = [&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 128 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 1024 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    auto& r = rt::Reactor::current();
    if (c.large) {
      ceph::bufferlist b;
      b.append(std::string(5 * kMiB / 2, 'l'));
      store::Txn t;
      t.omap_setkeys(hobject_t(object_t("large"), "", CEPH_NOSNAP, 0, 1, ""), {{"k", b}});
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      co_await s->checkpoint();
    }
    while (s->fullness() < c.from) EXPECT_EQ(co_await s->commit(write(4 * kMiB)), 0);

    auto now = t0;
    nvosd::osd::Promises<int> promises;
    std::vector<Room> primaries(c.pgs);
    const uint64_t share = room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs);
    for (int p = 0; p < c.pgs; ++p) {
      promises.told(p, share, now);
      primaries[p].told(0, room_to_result(share), now);
    }
    bool stop = false;
    int own = 0, committing = 0;
    rt::WaitGroup clients, sent;
    auto leave = [&] { return nvosd::osd::leave_free(*s, 0.97, c.pgs, promises.sum(now)); };
    const int kClients = c.pushes ? 0 : 32, kPushes = c.pushes ? 8 : 0;
    clients.add(kClients + kPushes);
    std::vector<int> looks(kClients + kPushes);  // of each, for room
    for (int k = 0; k < kPushes; ++k)
      rt::spawn_fn([&, k]() -> rt::Task<void> {
        for (int n = 0; !stop;) {
          // As PG::apply_pushes() does.
          ceph::os::Transaction last = push("p" + std::to_string(k) + "." + std::to_string(n), *s);
          const int rc = co_await nvosd::osd::room_for_push(*s, last, leave, [] { return true; }, std::chrono::milliseconds(0));
          ++looks[k];
          if (rc == 0) {
            store::Txn t;
            EXPECT_EQ(store::from_ceph(last, &t, nullptr), 0);
            ++committing;
            EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "a push";
            --committing;
            ++own;
            ++n;
          } else {
            EXPECT_EQ(rc, -ENOSPC);
            co_await r.sleep_for(std::chrono::milliseconds(5));
          }
        }
        clients.done();
      });
    for (int k = 0; k < kClients; ++k)
      rt::spawn_fn([&, k]() -> rt::Task<void> {
        std::optional<Room::Time> until;
        while (!stop) {
          store::Txn t = write(4 * kMiB);
          const store::Need need = co_await s->need(t);
          const int rc = co_await nvosd::osd::own_room(*s, need, leave, now, &until,
                                                       [&](auto) { return r.sleep_for(std::chrono::milliseconds(1)); });
          ++looks[k];
          if (rc == -EAGAIN) continue;
          until.reset();
          if (rc == 0) {
            t.need = need;
            ++committing;
            EXPECT_EQ(co_await s->commit(std::move(t)), 0) << "one of its own";
            --committing;
            ++own;
          } else {
            EXPECT_EQ(rc, -ENOSPC);
            co_await r.sleep_for(std::chrono::milliseconds(5));
          }
        }
        clients.done();
      });
    // Until no more go in: each has looked again, twice (the first may have begun before), and none
    // is on its way. (Not by the time alone: on a busy disk the first ones can take longer than any
    // wait here.) The minute is without any that goes in.
    auto settled = [&]() -> rt::Task<void> {
      auto end = rt::Clock::now() + std::chrono::seconds(60);
      for (bool more = true; more;) {
        const int went = own;
        const auto looked = looks;
        co_await r.sleep_for(std::chrono::milliseconds(200));
        more = own != went || committing;
        for (size_t k = 0; k < looks.size(); ++k) more |= looks[k] - looked[k] < 2;
        if (own != went) end = rt::Clock::now() + std::chrono::seconds(60);
        if (more && rt::Clock::now() > end) {
          ADD_FAILURE() << "they neither go in nor stop";
          co_return;
        }
      }
    };
    co_await settled();
    const double stopped = s->fullness();
    const int before = own;
    now += fresh - std::chrono::milliseconds(1);
    int writes = 0, failed = 0;
    for (auto& p : primaries) {
      // The largest it may send. (All fit the log: 80 MiB.)
      uint64_t mib = c.come ? 80 : 0;
      auto may = [&] { return p.check(0, (mib * 256 + 32) * 4096, false, true, now) == Go::kYes; };
      while (mib > 4 && !may()) --mib;
      if (!mib) continue;
      EXPECT_EQ(may(), share > 0);
      ++writes;
      sent.add();
      rt::spawn_fn([&, t = write(mib * kMiB)]() mutable -> rt::Task<void> {
        failed += co_await s->commit(std::move(t)) != 0;
        sent.done();
      });
    }
    co_await sent.wait();
    EXPECT_EQ(writes, c.come ? c.pgs : 0);
    EXPECT_EQ(failed, 0) << "of " << writes;
    if (!failed) {
      now += promises.kKeep;
      co_await settled();
    }
    if (!c.come) EXPECT_GT(own, before) << "they do not go on";
    std::cout << c.pgs << " PGs, " << share / kMiB << " MiB each: " << (c.pushes ? "pushes" : "own clients") << " stop at " << stopped << " (" << before
              << " writes), " << writes << " come, " << failed << " fail; then " << own - before << " more, to "
              << s->fullness() << std::endl;
    stop = true;
    co_await clients.wait();
    EXPECT_TRUE(::testing::Test::HasFailure() || promises.sum(now) == 0);
    for (int i = 0; i < 5 && !failed; ++i) {  // and what the store keeps for removals is there
      store::Txn t;
      t.remove(hobject_t(object_t("o" + std::to_string(i)), "", CEPH_NOSNAP, 0, 1, ""));
      EXPECT_EQ(co_await s->commit(std::move(t)), 0);
    }
    EXPECT_EQ(s->stats().need_over, 0u);
    EXPECT_EQ(s->stats().ckpt_over, 0u);
    if (!failed) co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
}

// Clients that write the same keys again and again on a rather full store, and other
// primaries whose small writes get new shares all the time. Nothing grows: what the
// next checkpoint frees is enough. No write is refused while the OSD has room for usual
// ones, nor a push beside them, which replaces an old copy: all wait in one line.
struct OwnRoomCase : PromiseCase {
  int clients = 16;
};
class OwnRoomTest : public ::testing::TestWithParam<OwnRoomCase> {};
// (72%: with 50 PGs this store ends, for usual writes, at some 72.8%. It starts with room for two
// of them at least, however much the store keeps for itself: with less, a push of 4 MiB does not
// always fit beside what the clients' writes take until the next checkpoint.)
INSTANTIATE_TEST_SUITE_P(Room, OwnRoomTest,
                         ::testing::Values(OwnRoomCase{{50, 0.72}}, OwnRoomCase{{8, 0.93}}, OwnRoomCase{{50, 0.72, true, true}},
                                           OwnRoomCase{{8, 0.93, true, true}}, OwnRoomCase{{50, 0.72}, 32}, OwnRoomCase{{8, 0.93}, 32}),
                         [](auto& i) {
                           return std::to_string(i.param.pgs) + "from" + std::to_string(int(i.param.from * 100)) +
                                  (i.param.pushes ? "pushes" : "") + "by" + std::to_string(i.param.clients);
                         });
TEST_P(OwnRoomTest, ACheckpointThatIsDueIsWaitedFor) {
  const auto c = GetParam();
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  const std::string path = "/var/tmp/nvosd-room-due-" + std::to_string(getpid());
  auto obj = [](const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 0, 1, ""); };
  auto data = [&](const std::string& n, uint64_t bytes) {
    ceph::bufferlist b;
    b.append(std::string(bytes, 'd'));
    store::Txn t;
    t.write(obj(n), 0, b);
    return t;
  };
  int done = 0, refused = 0, early = 0, stored = 0, no_push = 0;
  std::chrono::duration<double> longest{0};
  auto main = [&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 256 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 1024 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    auto& r = rt::Reactor::current();
    auto keys = [&](int o) {
      std::map<std::string, ceph::bufferlist> kv;
      for (int k = 0; k < 500; ++k) kv["k" + std::to_string(k)].append(std::string(1000, 'v'));
      store::Txn t;
      t.omap_setkeys(obj("omap" + std::to_string(o)), kv);
      return t;
    };
    for (int o = 0; o < 40; ++o) EXPECT_EQ(co_await s->commit(keys(o)), 0);
    auto left = [&] {
      return (nvosd::osd::room_end(0.97, s->data_size(), s->slack(), c.pgs) - s->fullness()) * double(s->data_size());
    };
    const double two = 2 * double(nvosd::osd::kPeerWrite);
    for (int n = 0; s->fullness() < c.from && left() > two + 4.5 * kMiB; ++n)
      EXPECT_EQ(co_await s->commit(data("f" + std::to_string(n), 4 * kMiB)), 0);
    for (int n = 0; s->fullness() < c.from && left() > two + 0.5 * kMiB; ++n)
      EXPECT_EQ(co_await s->commit(data("g" + std::to_string(n), 256 << 10)), 0);
    EXPECT_GE(left(), two);

    nvosd::osd::Promises<int> promises;
    auto leave = [&] { return nvosd::osd::leave_free(*s, 0.97, c.pgs, promises.sum(rt::Clock::now())); };
    const auto end = rt::Clock::now() + std::chrono::seconds(6);
    rt::WaitGroup all;
    const int kClients = c.clients;
    nvosd::osd::RoomLine line;
    all.add(kClients + 1 + c.pushes);
    if (c.pushes)
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (rt::Clock::now() < end) {
          ceph::os::Transaction last = push("f0", *s);
          const int rc = co_await nvosd::osd::room_for_push(*s, last, leave, [] { return true; }, nvosd::osd::kPromised, &line);
          if (rc == 0) {
            store::Txn t;
            EXPECT_EQ(store::from_ceph(last, &t, nullptr), 0);
            EXPECT_EQ(co_await s->commit(std::move(t)), 0);
            ++stored;
          } else {
            EXPECT_EQ(rc, -ENOSPC);
            no_push += nvosd::osd::has_usual_room(*s, 0.97, c.pgs);
          }
          co_await r.sleep_for(std::chrono::milliseconds(20));
        }
        all.done();
      });
    rt::spawn_fn([&]() -> rt::Task<void> {
      for (int n = 0; rt::Clock::now() < end; ++n) {
        EXPECT_EQ(co_await s->commit(data("other" + std::to_string(n % 100), 4096)), 0);
        promises.told(n % c.pgs, room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs), rt::Clock::now());
        co_await r.sleep_for(std::chrono::milliseconds(5));
      }
      all.done();
    });
    for (int k = 0; k < kClients; ++k)
      rt::spawn_fn([&, k]() -> rt::Task<void> {
        for (int n = k; rt::Clock::now() < end; n += kClients) {
          store::Txn t = keys(n % 40);
          const auto began = rt::Clock::now();
          std::optional<rt::Clock::time_point> until;
          nvosd::osd::RoomLine::Place place(line);
          for (int rc = -EAGAIN; rc == -EAGAIN;) {
            t.need = co_await s->need(t);
            rc = co_await nvosd::osd::own_room(place, *s, *t.need, leave, rt::Clock::now(), &until,
                                               [&](auto d) { return r.sleep_for(d); });
            if (rc == 0) {
              EXPECT_EQ(co_await s->commit(std::move(t)), 0);
              ++done;
            } else if (rc != -EAGAIN) {
              EXPECT_EQ(rc, -ENOSPC);
              ++refused;
              early += nvosd::osd::has_usual_room(*s, 0.97, c.pgs);
              co_await r.sleep_for(std::chrono::milliseconds(20));
            }
          }
          longest = std::max<std::chrono::duration<double>>(longest, rt::Clock::now() - began);
        }
        all.done();
      });
    co_await all.wait();
    std::cout << c.pgs << " PGs, " << s->fullness() << " full: " << done << " done, " << refused << " refused, " << early
              << " of them with room; the longest took " << longest.count() << " s; pushes: " << stored << " stored, " << no_push << " refused" << std::endl;
    co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
  EXPECT_GT(done, 100);
  EXPECT_EQ(early, 0);
  if (c.pushes) {
    EXPECT_GT(stored, 0);
    EXPECT_EQ(no_push, 0);
  }
}

// ---- the line of those that wait for room in their own store

// A store that is a number of free blocks, and a clock that runs with the sleeps.
struct LineTest : ::testing::Test {
  struct Store {
    uint64_t free = 0;
    int admits = 0;
    bool slow = false;  // a try takes a while, and at its end there may be room
    bool closes = false;
    std::function<void()> made = [] {};
    uint64_t staged_left() const { return 0; }
    uint64_t staged_unknown() const { return 0; }
    bool has_room(const nvosd::store::Need& n) const { return n.blocks <= free; }
    nvosd::rt::Task<int> admit(nvosd::store::Need n) {
      ++admits;
      if (slow) co_await nvosd::rt::Reactor::current().sleep_for(std::chrono::milliseconds(5));
      if (closes) co_return -ESHUTDOWN;
      made();
      co_return has_room(n) ? 0 : -ENOSPC;
    }
  } s;
  nvosd::rt::Reactor r;
  nvosd::osd::RoomLine line;
  Room::Time now = t0;
  std::vector<std::string> in, refused;
  int running = 0;
  std::map<std::string, bool> drop;  // it gives up
  std::map<std::string, bool> aside;  // it waits for a replica
  std::map<std::string, Room::Time> may_wait;  // those in line: until then, or longer if the line moves
  // Those whose time is over, but whose last try has found room: they get it with the next look, unless
  // a smaller one was faster. So many looks of this kind, one after the other.
  std::map<std::string, int> late;
  std::map<std::string, Room::Time> looked;  // those that run: the time of their last look

  void write(std::string name, uint64_t blocks, bool removes = false, bool front = false) {
    ++running;
    nvosd::rt::spawn_fn([this, name, blocks, removes, front]() -> nvosd::rt::Task<void> {
      nvosd::store::Need n;
      n.blocks = blocks;
      n.removes = n.drops = removes;
      std::optional<Room::Time> until;
      nvosd::osd::RoomLine::Place place(line);
      int rc = -EAGAIN;
      while (rc == -EAGAIN && !drop[name]) {
        const auto at = now;
        looked.try_emplace(name);
        if (const auto i = aside.find(name); i != aside.end() && i->second) {
          place.step_aside();
          may_wait.erase(name);
          looked[name] = at;
          co_await r.sleep_for(std::chrono::milliseconds(1));
          continue;
        }
        rc = co_await nvosd::osd::own_room(place, s, n, [] { return uint64_t(0); }, now, &until,
                                           [this](auto) { return r.sleep_for(std::chrono::milliseconds(1)); },
                                           nvosd::osd::kPromised, {}, front);
        looked[name] = at;
        may_wait.erase(name);
        if (rc == -EAGAIN && at >= *until) {
          ++late[name];
        } else {
          late.erase(name);
          may_wait[name] = until.value_or(at);
        }
        // Store::need() reads the index before the next look: others run meanwhile.
        if (rc == -EAGAIN) co_await r.sleep_for(std::chrono::milliseconds(2));
      }
      if (rc == 0) {
        s.free -= blocks;
        in.push_back(name);
      } else if (rc == -ENOSPC) {
        refused.push_back(name);
      }
      looked.erase(name);
      may_wait.erase(name);
      late.erase(name);
      --running;
    });
  }
  // So long, in steps of 50 ms: the next begins when all that are here now have looked in this one.
  nvosd::rt::Task<void> pass(std::chrono::milliseconds d) {
    for (; d.count() > 0; d -= std::chrono::milliseconds(50)) {
      now += std::chrono::milliseconds(50);
      std::vector<std::string> here;
      for (auto& [name, at] : looked) here.push_back(name);
      auto all_looked = [&] {
        return std::all_of(here.begin(), here.end(), [&](auto& n) {
          const auto i = looked.find(n);
          return i == looked.end() || i->second >= now;
        });
      };
      const auto give_up = nvosd::rt::Clock::now() + std::chrono::seconds(5);
      while (!all_looked() && nvosd::rt::Clock::now() < give_up) co_await r.sleep_for(std::chrono::milliseconds(1));
      EXPECT_TRUE(all_looked()) << "somebody sleeps on";
      if (!all_looked()) std::abort();
      co_await r.sleep_for(std::chrono::milliseconds(1));
    }
  }
  void run(std::function<nvosd::rt::Task<void>()> f) {
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      co_await f();
      while (running) co_await pass(std::chrono::milliseconds(50));
      EXPECT_EQ(line.waiting(), 0u);
    });
    r.run();
  }
  using Names = std::vector<std::string>;
};

// As they came, whatever their size, if there is room for one after the other. No one
// is refused while the line moves, though the last waits for much longer than 4 s.
TEST_F(LineTest, InTheOrderTheyCame) {
  run([&]() -> nvosd::rt::Task<void> {
    Names all;
    for (int i = 0; i < 8; ++i) {
      write(all.emplace_back(std::to_string(i)), 10);
      co_await pass(std::chrono::milliseconds(50));
    }
    for (int i = 0; i < 8; ++i) {
      co_await pass(std::chrono::milliseconds(3000));
      s.free += 10;
      if (i == 0) write(all.emplace_back("late"), 10);  // it sees that room, but is not first
    }
    s.free += 10;
    co_await pass(std::chrono::milliseconds(200));
    EXPECT_EQ(in, all);
    EXPECT_EQ(refused, Names());
  });
}

// Small ones go past a large one while there is room for them, also during its tries. But then
// they take no more than it needs: though they come all the time, and there is never more
// free than the large one takes, it gets in.
TEST_F(LineTest, SmallOnesGoPastButNotForEver) {
  run([&]() -> nvosd::rt::Task<void> {
    s.free = 5;
    write("large", 10);
    co_await pass(std::chrono::milliseconds(100));
    write("small", 1);
    write("same", 10);
    co_await pass(std::chrono::milliseconds(100));
    EXPECT_EQ(in, Names{"small"});
    s.slow = true;
    s.made = [&] { s.free = 10; };  // so much at the end of each try
    bool stop = false;
    int passed = 0;
    for (int i = 0; i < 20; ++i) {
      ++running;
      nvosd::rt::spawn_fn([&, i]() -> nvosd::rt::Task<void> {
        for (int k = 0; !stop; ++k) {
          write("s" + std::to_string(i) + "." + std::to_string(k), 1);
          co_await r.sleep_for(std::chrono::milliseconds(1));
        }
        --running;
      });
    }
    for (int i = 0; i < 100 && !std::count(in.begin(), in.end(), "large"); ++i) co_await pass(std::chrono::milliseconds(50));
    stop = true;
    passed = int(in.size()) - 1;
    EXPECT_EQ(std::count(in.begin(), in.end(), "large"), 1) << passed << " went past";
    EXPECT_GE(passed, 3) << "this tests nothing";
    s.made = [] {};
    s.free = 1000000;
    co_await pass(std::chrono::milliseconds(300));
    EXPECT_EQ(refused, Names());
  });
}

// Full for good: all are refused 4 s after they came, not one 4 s after the other.
TEST_F(LineTest, AllAreRefusedInTime) {
  run([&]() -> nvosd::rt::Task<void> {
    for (int i = 0; i < 40; ++i) write(std::to_string(i), 10);
    co_await pass(std::chrono::milliseconds(3900));
    EXPECT_EQ(refused, Names());
    write("late", 10);
    co_await pass(std::chrono::milliseconds(400));
    EXPECT_EQ(refused.size(), 40u);
    co_await pass(std::chrono::milliseconds(3000));
    EXPECT_EQ(refused.size(), 40u) << "that one has its own 4 s";
    co_await pass(std::chrono::milliseconds(1000));
    EXPECT_EQ(refused.size(), 41u);
    EXPECT_EQ(in, Names());
  });
}

// One that gives up, in the middle, at the front, and in its try: the others go on. A delete
// waits for nobody. The next piece of a large object comes before all others.
TEST_F(LineTest, WhoLeavesAndWhoPasses) {
  run([&]() -> nvosd::rt::Task<void> {
    s.slow = true;
    for (auto n : {"a", "b", "c", "d"}) {
      write(n, 10);
      co_await pass(std::chrono::milliseconds(50));
    }
    write("delete", 0, true);
    co_await pass(std::chrono::milliseconds(50));
    EXPECT_EQ(in, Names{"delete"});
    drop["b"] = drop["a"] = true;
    co_await pass(std::chrono::milliseconds(200));
    EXPECT_EQ(line.waiting(), 2u);
    write("piece", 10, false, true);
    co_await pass(std::chrono::milliseconds(50));
    s.free = 10;
    co_await pass(std::chrono::milliseconds(200));
    EXPECT_EQ(in, (Names{"delete", "piece"}));
    s.free = 20;
    co_await pass(std::chrono::milliseconds(300));
    EXPECT_EQ(in, (Names{"delete", "piece", "c", "d"}));
    EXPECT_EQ(refused, Names());
  });
}

// The next piece of a large object comes to the front while the first has its try, or before that one's
// next look: both get in, and nobody sleeps on. (Both slept, and with them all that came later.)
TEST_F(LineTest, APieceDuringTheTry) {
  for (int at : {0, 2, 4, 6, 8}) {  // ms: a try takes 5, and the next look comes 2 later
    in.clear();
    s = {};
    drop.clear();
    run([&]() -> nvosd::rt::Task<void> {
      s.slow = true;
      s.made = [&] { s.free = 1000; };
      write("old", 10);
      if (at) co_await r.sleep_for(std::chrono::milliseconds(at));
      write("piece", 10, false, true);
      write("later", 10);
      for (int i = 0; i < 1000 && running; ++i) co_await r.sleep_for(std::chrono::milliseconds(1));
      EXPECT_EQ(in.size(), 3u) << at << " ms";
      EXPECT_EQ(running, 0) << "somebody sleeps for ever";
      if (running) std::abort();
    });
  }
}

// Anything at any time. After each step: the first does not sleep, or nobody would wake the line, and
// nobody is still there when his time is over. In the end there is room, or the store closes: none is left.
TEST_F(LineTest, RandomSteps) {
  const char* more = std::getenv("NVOSD_LINE_SEEDS");  // FROM:TO
  int from = 0, to = 24;
  if (more) std::sscanf(more, "%d:%d", &from, &to);
  size_t got = 0, no = 0, tries = 0;
  for (int seed = from; seed < to && !HasFailure(); ++seed) {
    SCOPED_TRACE("seed " + std::to_string(seed));
    std::mt19937 rng(seed);
    auto any = [&](int n) { return int(rng() % n); };
    in.clear(), refused.clear(), drop.clear(), aside.clear();
    s = {};
    s.slow = any(4) != 0;
    int most = seed % 3 ? 15 + any(30) : 0;  // free after a try, at most
    s.made = [&] {
      if (most) s.free = std::max<uint64_t>(s.free, any(most));
    };
    auto check = [&](const std::string& step) -> nvosd::rt::Task<void> {
      const auto give_up = nvosd::rt::Clock::now() + std::chrono::seconds(2);
      while (line.first_sleeps() && nvosd::rt::Clock::now() < give_up) co_await r.sleep_for(std::chrono::milliseconds(1));
      EXPECT_FALSE(line.first_sleeps()) << "after " << step;
      for (auto& [name, until] : may_wait)
        EXPECT_LE(now, std::max(until, line.moved() + nvosd::osd::kPromised) + std::chrono::milliseconds(100))
            << name << " waits beyond its time, after " << step;
      for (auto& [name, looks] : late) EXPECT_LE(looks, 5) << name << " is still there after its last try, after " << step;
      if (HasFailure()) std::cerr << "seed " << seed << " fails after " << step << std::endl, std::abort();
    };
    run([&]() -> nvosd::rt::Task<void> {
      std::vector<std::string> names;
      for (int step = 0; step < 70; ++step) {
        std::string what;
        const int k = any(100);
        if (k < 40) {
          const std::string name = "w" + std::to_string(step);
          const int kind = any(10);
          // (Those at the front are small, or whoever has the try would go past them.)
          const int size = 1 + any(kind > 0 && kind < 5 ? 8 : 20);
          if (kind > 0 && kind < 5) co_await r.sleep_for(std::chrono::milliseconds(any(8)));  // to any point of a try
          write(name, kind == 0 ? 0 : size, kind == 0, kind > 0 && kind < 5);
          names.push_back(name);
          what = name + (kind == 0 ? " frees" : kind < 5 ? " at the front" : "") + " of " + std::to_string(size);
        } else if (k < 48 && !names.empty()) {
          drop[what = names[any(names.size())]] = true;
          what += " gives up";
        } else if (k < 60 && !names.empty()) {
          bool& a = aside[what = names[any(names.size())]];
          a = !a;
          what += a ? " steps aside" : " comes back";
        } else if (k < 70) {
          s.free += any(12);
          what = "some room";
        } else if (k < 78) {
          most = seed % 3 && any(3) ? 15 + any(30) : 0;
          what = "tries make up to " + std::to_string(most);
        } else if (k < 90) {
          co_await pass(std::chrono::milliseconds(50 * (1 + any(24))));
          what = "time";
        } else {
          co_await r.sleep_for(std::chrono::milliseconds(any(8)));  // to any point of a try
          what = "a moment";
        }
        co_await check(what);
      }
      for (auto& [name, a] : aside) a = false;
      if (seed % 3 == 0) {
        s.closes = true;
        s.free = 0;
      } else {
        s.free = 1000000;
      }
      const auto end = nvosd::rt::Clock::now() + std::chrono::seconds(5);
      while (running && nvosd::rt::Clock::now() < end) co_await r.sleep_for(std::chrono::milliseconds(1));
      EXPECT_EQ(running, 0) << "still there";
      if (running) std::abort();
    });
    got += in.size(), no += refused.size(), tries += s.admits;
  }
  std::cout << got << " got room, " << no << " refused, " << tries << " tries" << std::endl;
  if (more) return;
  EXPECT_GT(got, 50u);
  EXPECT_GT(no, 0u);
}

// It waited for a replica for longer than 4 s, and comes back to a line that moves: it is not
// refused for that.
TEST_F(LineTest, BackInALineThatMoves) {
  run([&]() -> nvosd::rt::Task<void> {
    nvosd::store::Need n;
    n.blocks = 10;
    std::optional<Room::Time> until;
    nvosd::osd::RoomLine::Place place(line);
    auto look = [&] {
      return nvosd::osd::own_room(place, s, n, [] { return uint64_t(0); }, now, &until,
                                  [this](auto) { return r.sleep_for(std::chrono::milliseconds(1)); });
    };
    EXPECT_EQ(co_await look(), -EAGAIN);
    place.step_aside();
    co_await pass(std::chrono::milliseconds(4500));
    write("other", 10);
    co_await pass(std::chrono::milliseconds(200));
    s.free = 10;
    co_await pass(std::chrono::milliseconds(200));
    EXPECT_EQ(in, Names{"other"});
    co_await pass(std::chrono::milliseconds(300));
    EXPECT_EQ(co_await look(), -EAGAIN) << "refused though the line has just moved";
    place.step_aside();
    co_await pass(std::chrono::milliseconds(5000));
    EXPECT_EQ(co_await look(), -ENOSPC) << "and it has not for long";
  });
}

// Pushes that pass a larger write in its try take no more than that one needs, all together.
TEST(LineRoom, PushesThatPassAreCounted) {
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  const std::string path = "/var/tmp/nvosd-room-pass-" + std::to_string(getpid());
  rt::Reactor r;
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 16 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 256 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    nvosd::osd::RoomLine line;
    nvosd::osd::RoomLine::Place first(line);
    first.join(4 * kMiB);
    EXPECT_TRUE(line.try_first(first));
    ceph::os::Transaction t;
    ceph::bufferlist b;
    b.append(std::string(64 << 10, 'p'));
    t.write(coll_t(), ghobject_t(hobject_t(object_t("small"), "", CEPH_NOSNAP, 0, 1, "")), 0, b.length(), b);
    const uint64_t size = store::need_at_most(t).size();
    uint64_t passed = 0;
    while (passed < 1000 * size && nvosd::osd::room_now(*s, t, 0, &line)) passed += size;
    EXPECT_GT(passed, 2 * kMiB);
    EXPECT_LE(passed, 4 * kMiB);
    co_await s->close();
  });
  r.run();
  std::remove(path.c_str());
}

// One that steps aside for a replica comes back to where it stood; one that leaves, to the end.
TEST_F(LineTest, StepsAsideAndKeepsItsPlace) {
  run([&]() -> nvosd::rt::Task<void> {
    nvosd::osd::RoomLine::Place a(line), b(line), c(line), piece(line), d(line);
    a.join(10), b.join(10), c.join(10);
    a.step_aside();
    EXPECT_TRUE(b.first());
    piece.join(10, true);
    a.join(10);
    EXPECT_TRUE(piece.first());
    d.join(10);
    piece.leave();
    EXPECT_TRUE(a.first());
    a.step_aside();
    a.step_aside();
    b.leave();
    EXPECT_TRUE(c.first());
    b.join(10);  // at the end, by now
    a.join(10);
    EXPECT_TRUE(a.first());
    a.leave();
    EXPECT_TRUE(c.first());
    c.leave();
    EXPECT_TRUE(d.first());
    d.leave();
    EXPECT_TRUE(b.first());
    b.step_aside();
    EXPECT_EQ(line.waiting(), 0u);
    piece.join(10, true);  // into an empty line: before the one that stands aside, too
    b.join(10);
    EXPECT_TRUE(piece.first());
    co_return;
  });
}

// Small writes beside large ones on a store near its end, with the line and without: the line
// must not hold up the small ones for much longer.
TEST(LineBench, SmallBesideLarge) {
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  struct Got {
    double p50, p99, most;
    int n, large, refused, large_refused;
  };
  auto measure = [](bool in_line) {
    const std::string path = "/var/tmp/nvosd-room-line-" + std::to_string(getpid());
    std::vector<double> ms;
    Got g{};
    auto main = [&]() -> rt::Task<void> {
      store::StoreOptions opts;
      opts.log_size = 128 * kMiB;
      std::string err;
      EXPECT_EQ(co_await store::Store::mkfs(path, 1024 * kMiB, opts), 0);
      auto s = co_await store::Store::open(path, opts, &err);
      auto& r = rt::Reactor::current();
      auto data = [](const std::string& n, uint64_t bytes) {
        ceph::bufferlist b;
        b.append(std::string(bytes, 'd'));
        store::Txn t;
        t.write(hobject_t(object_t(n), "", CEPH_NOSNAP, std::hash<std::string>()(n), 1, ""), 0, b);
        return t;
      };
      // Up to where a few more large writes have room, but not one from each client. Each replaces
      // one there is, so a checkpoint makes the room for the next ones.
      constexpr int kPgs = 8;
      nvosd::osd::Promises<int> promises;
      auto leave = [&] { return nvosd::osd::leave_free(*s, 0.97, kPgs, promises.sum(rt::Clock::now())); };
      int n = 0;
      for (;; ++n) {
        store::Txn t = data("l" + std::to_string(n), 4 * kMiB);
        if (co_await s->admit(nvosd::osd::beside(co_await s->need(t), leave() + 24 * kMiB)) != 0) break;
        EXPECT_EQ(co_await s->commit(std::move(t)), 0);
      }
      for (int i = 0; i < 1000; ++i) EXPECT_EQ(co_await s->commit(data("s" + std::to_string(i), 4096)), 0);
      nvosd::osd::RoomLine line;
      const auto end = rt::Clock::now() + std::chrono::seconds(4);
      auto one = [&](store::Txn t) -> rt::Task<int> {
        std::optional<rt::Clock::time_point> until;
        nvosd::osd::RoomLine::Place place(line);
        auto sleep = [&](auto d) { return r.sleep_for(d); };
        for (int rc = -EAGAIN;;) {
          t.need = co_await s->need(t);
          if (in_line) rc = co_await nvosd::osd::own_room(place, *s, *t.need, leave, rt::Clock::now(), &until, sleep);
          else rc = co_await nvosd::osd::own_room(*s, *t.need, leave, rt::Clock::now(), &until, sleep);
          if (rc == -EAGAIN) continue;
          if (rc == 0) rc = co_await s->commit(std::move(t));
          co_return rc;
        }
      };
      rt::WaitGroup all;
      constexpr int kSmall = 16, kLarge = 6;
      all.add(kSmall + kLarge);
      for (int k = 0; k < kSmall; ++k)
        rt::spawn_fn([&, k]() -> rt::Task<void> {
          for (int i = k; rt::Clock::now() < end; i += kSmall) {
            const auto began = rt::Clock::now();
            if (co_await one(data("s" + std::to_string(i % 1000), 4096)) != 0) ++g.refused;
            ms.push_back(std::chrono::duration<double, std::milli>(rt::Clock::now() - began).count());
            co_await r.sleep_for(std::chrono::milliseconds(1));
          }
          all.done();
        });
      for (int k = 0; k < kLarge; ++k)
        rt::spawn_fn([&, k]() -> rt::Task<void> {
          for (int i = k; rt::Clock::now() < end; i += kLarge) {
            if (co_await one(data("l" + std::to_string(i % n), 4 * kMiB)) == 0) ++g.large;
            else ++g.large_refused;
          }
          all.done();
        });
      co_await all.wait();
      co_await s->close();
    };
    rt::Reactor r;
    rt::spawn_fn(main);
    r.run();
    std::remove(path.c_str());
    std::sort(ms.begin(), ms.end());
    g.n = int(ms.size());
    if (g.n) g.p50 = ms[ms.size() / 2], g.p99 = ms[ms.size() * 99 / 100], g.most = ms.back();
    std::cout << (in_line ? "in line:  " : "no line:  ") << g.n << " small writes, p50 " << g.p50 << " p99 " << g.p99 << " most "
              << g.most << " ms, " << g.refused << " refused; " << g.large << " large, " << g.large_refused << " refused" << std::endl;
    return g;
  };
  const Got before = measure(false), after = measure(true);
  EXPECT_GT(before.n, 100);
  EXPECT_GT(before.large, 20);
  EXPECT_GE(after.large * 2, before.large);
  EXPECT_LE(after.p99, 2 * before.p99 + 50);
  EXPECT_EQ(after.refused, 0);
  EXPECT_LE(after.large_refused, before.large_refused);
}

// The first try finds no room, not even beside the promises. A checkpoint is due by
// the next one: it is waited for, and the write goes in.
TEST(OwnRoom, ACheckpointThatIsDueIsNoWantOfRoom) {
  struct Store {
    int asked = 0;
    bool room = false;
    uint64_t staged_left() const { return 0; }
    uint64_t staged_unknown() const { return 0; }
    bool has_room(const nvosd::store::Need&) const { return room; }
    nvosd::rt::Task<int> admit(nvosd::store::Need) {
      room = ++asked == 3;
      co_return room ? 0 : -ENOSPC;
    }
  } s;
  std::vector<int> got;
  std::optional<Room::Time> until;
  nvosd::rt::Reactor r;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    auto sleep = [&](auto) { return r.sleep_for(std::chrono::microseconds(1)); };
    while (got.empty() || (got.back() == -EAGAIN && got.size() < 9))
      got.push_back(co_await nvosd::osd::own_room(s, nvosd::store::Need(), [] { return uint64_t(1); }, t0, &until, sleep));
  });
  r.run();
  EXPECT_EQ(got, (std::vector<int>{-EAGAIN, -EAGAIN, -EAGAIN, 0}));
}

// On a store that is full and stays so the wait ends.
TEST(OwnRoom, FullIsRefusedInTheEnd) {
  struct Store {
    int asked = 0;
    uint64_t staged_left() const { return 0; }
    uint64_t staged_unknown() const { return 0; }
    bool has_room(const nvosd::store::Need&) const { return false; }
    nvosd::rt::Task<int> admit(nvosd::store::Need) { ++asked; co_return -ENOSPC; }
  } s;
  auto now = t0;
  std::optional<Room::Time> until;
  int tries = 1, got = 0;
  nvosd::rt::Reactor r;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    auto sleep = [&](auto d) { now += d; return r.sleep_for(d / 1000); };
    while ((got = co_await nvosd::osd::own_room(s, nvosd::store::Need(), [] { return uint64_t(1); }, now, &until, sleep)) == -EAGAIN)
      ++tries;
  });
  r.run();
  EXPECT_EQ(got, -ENOSPC);
  EXPECT_EQ(s.asked, tries);  // each time: what it frees counts
  EXPECT_EQ(now, t0 + nvosd::osd::kPromised);
}

// While only a PG log that is being written is in the way, the wait does not run out,
// however long that takes: then there is room. If the store is full besides, or once
// the log has taken it all, it is refused after its 4 s, counted from then.
TEST(OwnRoom, ALogThatIsWrittenIsWaitedFor) {
  for (uint64_t free : {100, 0}) {  // blocks when the log is done
    struct Store {
      uint64_t free = 100, log = 0;
      uint64_t staged_left() const { return log * 4096; }
      uint64_t staged_unknown() const { return 0; }
      bool has_room(const nvosd::store::Need& n) const { return n.blocks <= free; }
      nvosd::rt::Task<int> admit(nvosd::store::Need n) { co_return has_room(n) ? 0 : -ENOSPC; }
    } s;
    s.log = 200;
    auto now = t0;
    const auto done = t0 + std::chrono::seconds(60);
    std::optional<Room::Time> until;
    nvosd::store::Need need;
    need.blocks = 10;
    int got = 0;
    nvosd::rt::Reactor r;
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      auto sleep = [&](auto d) {
        now += d;
        if (now >= done) s.log = 0, s.free = free;
        return r.sleep_for(d / 1000);
      };
      auto leave = [&] { return s.staged_left() + 5 * 4096; };
      while ((got = co_await nvosd::osd::own_room(s, need, leave, now, &until, sleep)) == -EAGAIN) {}
    });
    r.run();
    EXPECT_EQ(got, free ? 0 : -ENOSPC);
    EXPECT_EQ(now, free ? done : done + nvosd::osd::kPromised);
  }
}
TEST(OwnRoom, FullBesidesTheLogIsRefused) {
  struct Store {
    uint64_t staged_left() const { return 1 << 20; }
    uint64_t staged_unknown() const { return 0; }
    bool has_room(const nvosd::store::Need&) const { return false; }
    nvosd::rt::Task<int> admit(nvosd::store::Need) { co_return -ENOSPC; }
  } s;
  auto now = t0;
  std::optional<Room::Time> until;
  int got = 0;
  nvosd::rt::Reactor r;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    auto sleep = [&](auto d) { now += d; return r.sleep_for(d / 1000); };
    auto leave = [&] { return s.staged_left(); };
    while ((got = co_await nvosd::osd::own_room(s, nvosd::store::Need(), leave, now, &until, sleep)) == -EAGAIN) {}
  });
  r.run();
  EXPECT_EQ(got, -ENOSPC);
  EXPECT_EQ(now, t0 + nvosd::osd::kPromised);
}

// A PG log waits for room, and only that is in a write's way. The log may wait only for shares to
// run out, so the write is not refused before the OSD says that it is full, but after 7 s in all,
// whatever comes after that log. If the store is full besides, it is refused after 4 s.
TEST(OwnRoom, BesideALogThatWaits) {
  using std::chrono::milliseconds;
  struct Case {
    const char* what;
    int log_since;      // ms before the write
    int in;             // the log is in then
    int next = -1;      // and every so often there is another one, that has just begun to wait
    uint64_t free = 100;  // blocks: the log's 90 are of these
    int want, after;
  };
  for (const Case& c : {Case{.what = "refused with the write", .log_since = 0, .in = 60000, .want = -ENOSPC, .after = 7000},
                        Case{.what = "2 s before it", .log_since = 2000, .in = 60000, .want = -ENOSPC, .after = 5000},
                        Case{.what = "just before 3 s", .log_since = 2950, .in = 60000, .want = -ENOSPC, .after = 4050},
                        Case{.what = "3 s", .log_since = 3000, .in = 60000, .want = -ENOSPC, .after = 4000},
                        Case{.what = "long ago", .log_since = 60000, .in = 60000, .want = -ENOSPC, .after = 4000},
                        Case{.what = "in soon", .log_since = 0, .in = 1000, .want = 0, .after = 1000},
                        Case{.what = "in just in time", .log_since = 0, .in = 6950, .want = 0, .after = 6950},
                        Case{.what = "one after the other", .log_since = 0, .in = 60000, .next = 1000, .want = -ENOSPC, .after = 7000},
                        Case{.what = "full besides", .log_since = 0, .in = 60000, .free = 5, .want = -ENOSPC, .after = 4000},
                        Case{.what = "full besides, then not", .log_since = 0, .in = 2000, .free = 5, .want = -ENOSPC, .after = 4000}}) {
    SCOPED_TRACE(c.what);
    struct Store {
      uint64_t free;
      uint64_t staged_left() const { return 0; }
      uint64_t staged_unknown() const { return 0; }
      bool has_room(const nvosd::store::Need& n) const { return n.blocks <= free; }
      nvosd::rt::Task<int> admit(nvosd::store::Need n) { co_return has_room(n) ? 0 : -ENOSPC; }
    } s{c.free};
    auto now = t0;
    std::optional<Room::Time> until;
    nvosd::store::Need need;
    need.blocks = 20;
    int got = 0;
    nvosd::rt::Reactor r;
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      auto sleep = [&](auto d) { now += d; return r.sleep_for(d / 1000); };
      auto log = [&] { return now < t0 + milliseconds(c.in) ? uint64_t(90 * 4096) : 0; };
      do {
        nvosd::osd::LogsBeside logs{log()};
        if (log()) {
          auto since = t0 - milliseconds(c.log_since);
          if (c.next > 0) since = t0 + (now - t0) / milliseconds(c.next) * milliseconds(c.next);
          logs.until = since + nvosd::osd::kLogMayWait;
        }
        got = co_await nvosd::osd::own_room(s, need, log, now, &until, sleep, nvosd::osd::kPromised, logs);
      } while (got == -EAGAIN);
    });
    r.run();
    EXPECT_EQ(got, c.want);
    EXPECT_EQ(std::chrono::duration_cast<milliseconds>(now - t0).count(), c.after);
  }
}

// Room for the write and the log is there once the store has made a checkpoint: it is asked for
// that, whether the log is written or waits. (Asked only for the write's room it would say yes.)
TEST(OwnRoom, BesideALogACheckpointIsMade) {
  for (const bool waits : {false, true}) {
    struct Store {
      uint64_t free = 50, after = 200;
      int checkpoints = 0;
      uint64_t staged_left() const { return 100 * 4096; }
      uint64_t staged_unknown() const { return 0; }
      bool has_room(const nvosd::store::Need& n) const { return n.blocks <= free; }
      nvosd::rt::Task<int> admit(nvosd::store::Need n) {
        if (!has_room(n)) ++checkpoints, free = after;
        co_return has_room(n) ? 0 : -ENOSPC;
      }
    } s;
    nvosd::store::Need need;
    need.blocks = 10;
    auto now = t0;
    std::optional<Room::Time> until;
    int got = 0;
    nvosd::rt::Reactor r;
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      auto sleep = [&](auto d) { now += d; return r.sleep_for(d / 1000); };
      nvosd::osd::LogsBeside logs{s.staged_left()};
      if (waits) logs.until = t0 + nvosd::osd::kLogMayWait;
      else logs.give_up = t0 + nvosd::osd::kLogsWritten;
      do got = co_await nvosd::osd::own_room(s, need, [&] { return s.staged_left(); }, now, &until, sleep,
                                             nvosd::osd::kPromised, logs);
      while (got == -EAGAIN);
    });
    r.run();
    EXPECT_EQ(got, 0) << waits;
    EXPECT_EQ(s.checkpoints, 1);
    EXPECT_EQ(now, t0);
  }
}

// One that gets ENOSPC waits 30 s for logs that are written, and no longer.
TEST(OwnRoom, BesideLogsThatAreWrittenForLong) {
  struct Store {
    uint64_t staged_left() const { return 100 * 4096; }
    uint64_t staged_unknown() const { return 0; }
    bool has_room(const nvosd::store::Need& n) const { return n.blocks <= 50; }
    nvosd::rt::Task<int> admit(nvosd::store::Need n) { co_return has_room(n) ? 0 : -ENOSPC; }
  } s;
  auto now = t0;
  std::optional<Room::Time> until;
  int got = 0;
  nvosd::rt::Reactor r;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    auto sleep = [&](auto d) { now += d; return r.sleep_for(d / 1000); };
    nvosd::osd::LogsBeside logs{s.staged_left()};
    logs.give_up = t0 + nvosd::osd::kLogsWritten;
    do got = co_await nvosd::osd::own_room(s, nvosd::store::Need(), [&] { return s.staged_left(); }, now, &until, sleep,
                                           nvosd::osd::kPromised, logs);
    while (got == -EAGAIN);
  });
  r.run();
  EXPECT_EQ(got, -ENOSPC);
  EXPECT_EQ(now, t0 + std::chrono::seconds(30));
}

// The store fails or closes meanwhile: the write hears that at once.
TEST(OwnRoom, BesideALogTheStoreFails) {
  for (const int err : {-EIO, -ESHUTDOWN})
    for (const bool waits : {false, true}) {
      struct Store {
        int err, asked = 0;
        uint64_t staged_left() const { return 0; }
        uint64_t staged_unknown() const { return 0; }
        bool has_room(const nvosd::store::Need&) const { return false; }
        nvosd::rt::Task<int> admit(nvosd::store::Need) { co_return ++asked < 3 ? 0 : err; }
      } s{err};
      std::optional<Room::Time> until;
      int got = 0;
      nvosd::rt::Reactor r;
      nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
        nvosd::osd::LogsBeside logs{1 << 20};
        if (waits) logs.until = t0 + nvosd::osd::kLogMayWait;
        do got = co_await nvosd::osd::own_room(s, nvosd::store::Need(), [] { return uint64_t(1 << 20); }, t0, &until,
                                               [&](auto) { return r.sleep_for(std::chrono::microseconds(10)); },
                                               nvosd::osd::kPromised, logs);
        while (got == -EAGAIN);
      });
      r.run();
      EXPECT_EQ(got, err);
      EXPECT_EQ(s.asked, 3);
    }
}

// A push that waits for room stops when it is not wanted any more: not after 4 s.
TEST(OwnRoom, APushThatIsNotWantedStopsWaiting) {
  namespace store = nvosd::store;
  const std::string path = "/var/tmp/nvosd-room-stop-" + std::to_string(getpid());
  int got = 0, asked = 0;
  nvosd::rt::Reactor r;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    store::StoreOptions opts;
    opts.log_size = 32 * kMiB;
    std::string err;
    EXPECT_EQ(co_await store::Store::mkfs(path, 128 * kMiB, opts), 0);
    auto s = co_await store::Store::open(path, opts, &err);
    ceph::os::Transaction last = push("p", *s);
    const auto began = nvosd::rt::Clock::now();
    got = co_await nvosd::osd::room_for_push(*s, last, [] { return 128 * kMiB; }, [&] { return ++asked < 5; });
    EXPECT_LT(nvosd::rt::Clock::now() - began, std::chrono::seconds(2));
    co_await s->close();
  });
  r.run();
  std::remove(path.c_str());
  EXPECT_EQ(got, -ERESTART);
  EXPECT_EQ(asked, 5);
}

}  // namespace
