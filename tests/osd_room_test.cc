// What a primary knows of the room in its replicas' stores (#98).
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdio>
#include <iostream>
#include <random>
#include <vector>

#include "osd/peer_room.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

using nvosd::osd::kPeerWrite;
using nvosd::osd::Large;
using nvosd::osd::LargeWrites;
using nvosd::osd::PeerRoom;
using nvosd::osd::room_from_result;
using nvosd::osd::room_left;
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
  // But never before four fifths of the ratio.
  EXPECT_GT(room_share(0.77, 0.97, 64 * kMiB, 0, 1000), 0u);
  EXPECT_EQ(room_share(0.78, 0.97, 64 * kMiB, 0, 1000), 0u);
}

TEST(PeerRoom, NothingKnownAskFirst) {
  Room r;
  for (const bool full : {false, true})
    for (const bool dropped : {false, true}) EXPECT_EQ(r.check(1, 1, full, dropped, t0), Go::kWait);
  EXPECT_TRUE(r.idle());
  EXPECT_TRUE(r.ask(1, 1, true, false, t0));
  EXPECT_FALSE(r.ask(1, 1, true, false, t0));
  EXPECT_TRUE(r.ask(2, 1, true, true, t0));  // (another peer)
  // One that says nothing (ceph-osd, an older build) looks after itself.
  r.told(1, 0, t0);
  r.sent(1, 1);
  EXPECT_FALSE(r.idle());
  for (const bool full : {false, true}) EXPECT_EQ(r.check(1, 100 * kMiB, full, true, t0 + fresh * 9), Go::kYes);
  r.acked(1, 1);
  EXPECT_TRUE(r.idle());
  EXPECT_FALSE(r.ask(1, 1, true, true, t0 + fresh * 9));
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
  EXPECT_EQ(r.check(1, 30 * kMiB, false, true, t0), Go::kWait);  // larger than all: it is asked for
  EXPECT_TRUE(r.ask(1, 30 * kMiB, true, false, t0));
  r.told_large(1, Large::kYes, 30 * kMiB, t0);
  EXPECT_EQ(r.check(1, 30 * kMiB, false, true, t0), Go::kYes);  // alone
  r.sent(1, 30 * kMiB);
  EXPECT_EQ(r.check(1, 0, false, true, t0), Go::kWait);
  // Acks too many, or of a peer we know nothing of, do no harm.
  r.acked(1, 30 * kMiB);
  r.acked(1, 30 * kMiB);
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
      EXPECT_FALSE(r.ask(1, 1, true, true, t0 + fresh));
      for (const bool full : {false, true})
        for (const auto later : {milliseconds(2001), milliseconds(200000)})
          EXPECT_EQ(r.check(1, size, full, dropped, t0 + later), Go::kWait) << size;  // for the answer
      const auto now = t0 + fresh * 2;
      EXPECT_TRUE(r.ask(1, 1, true, true, now));
      EXPECT_FALSE(r.ask(1, 1, true, true, now + milliseconds(999)));
      EXPECT_TRUE(r.ask(1, 1, true, true, now + Room::kAskAgain));  // it was lost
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
  EXPECT_FALSE(r.ask(1, 1, true, true, t0));
  EXPECT_FALSE(r.ask(1, 1, true, false, t0 + fresh * 2));
  EXPECT_EQ(r.check(1, 1, false, true, t0 + fresh * 2), Go::kYes);
  EXPECT_EQ(r.check(1, 1, true, true, t0 + fresh * 2), Go::kWait);
  EXPECT_TRUE(r.ask(1, 1, true, true, t0 + fresh * 2));
  r.clear();
  EXPECT_TRUE(r.ask(1, 1, true, false, t0 + fresh * 2));  // a new interval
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

// One that needs more than the peer said it takes goes only when that said yes to it.
TEST(PeerRoom, ALargeWriteIsAskedFor) {
  const uint64_t size = 32 * kMiB;
  for (const bool full : {false, true})
    for (const bool dropped : {false, true}) {
      Room r;
      r.told(1, room_to_result(2 * kMiB), t0);
      auto check = [&](uint64_t s, auto now) { return r.check(1, s, full, dropped, now); };
      // Up to what every PG may send at once: no question.
      EXPECT_EQ(check(kPeerWrite, t0), Go::kYes);
      EXPECT_EQ(check(kPeerWrite + 1, t0), Go::kWait);
      EXPECT_EQ(check(size, t0), Go::kWait);
      EXPECT_FALSE(r.ask(1, size, false, full, t0));  // not the first in the line
      r.sent(1, 1);
      EXPECT_FALSE(r.ask(1, size, true, full, t0));   // it goes alone
      r.acked(1, 1);
      EXPECT_TRUE(r.ask(1, size, true, full, t0));
      EXPECT_FALSE(r.ask(1, size, true, full, t0 + std::chrono::milliseconds(999)));
      EXPECT_TRUE(r.ask(1, size, true, full, t0 + Room::kAskAgain));  // lost
      // Others have it: again in a while.
      r.told_large(1, Large::kLater, size, t0 + Room::kAskAgain);
      EXPECT_EQ(check(size, t0 + Room::kAskAgain), Go::kWait);
      EXPECT_FALSE(r.ask(1, size, true, full, t0 + Room::kAskAgain));
      const auto t = t0 + 2 * Room::kAskAgain;
      EXPECT_TRUE(r.ask(1, size, true, full, t));
      r.told(1, room_to_result(2 * kMiB), t);
      r.told_large(1, Large::kNever, size, t);
      EXPECT_EQ(check(size, t), Go::kTooLarge);
      EXPECT_EQ(check(size + 1, t), Go::kTooLarge);
      EXPECT_EQ(check(size - 1, t), Go::kWait);   // that one may have room
      EXPECT_EQ(check(kPeerWrite, t), Go::kYes);  // the usual ones go on
      EXPECT_TRUE(r.ask(1, size - 1, true, full, t));
      r.told_large(1, Large::kYes, size - 1, t);
      EXPECT_EQ(check(size, t), Go::kWait);       // not for more than was asked
      EXPECT_EQ(check(size - 1, t + fresh), Go::kYes);
      EXPECT_NE(check(size - 1, t + fresh * 2), Go::kYes);  // the replica may have given it away
      r.sent(1, size - 1);
      r.acked(1, size - 1);
      EXPECT_EQ(check(size - 1, t), Go::kWait);   // it was for one
      // Full meanwhile: that is what counts.
      r.told_large(1, Large::kYes, size, t);
      r.told(1, room_to_result(0), t);
      EXPECT_NE(check(size, t), Go::kYes);
    }
}
TEST(PeerRoom, TheReplicaKeepsRoomForLargeWrites) {
  LargeWrites<int> l;
  const uint64_t left = 100 * kMiB;
  EXPECT_EQ(l.ask(1, 50 * kMiB + 1, left, t0), Large::kNever);
  EXPECT_EQ(l.ask(1, 1, 0, t0), Large::kNever);
  EXPECT_EQ(l.ask(1, 30 * kMiB, left, t0), Large::kYes);
  EXPECT_EQ(l.ask(1, 30 * kMiB, left, t0), Large::kYes);  // asked again: the same one
  EXPECT_EQ(l.ask(2, 21 * kMiB, left, t0), Large::kLater);
  EXPECT_EQ(l.ask(2, 20 * kMiB, left, t0), Large::kYes);
  l.came(1);
  l.came(7);
  EXPECT_EQ(l.ask(3, 30 * kMiB, left, t0), Large::kYes);
  EXPECT_EQ(l.size(), 2u);
  // Writes that never came (the primary is gone) hold nobody up for long.
  EXPECT_EQ(l.ask(4, 50 * kMiB, left, t0 + l.kKeep / 2), Large::kLater);
  EXPECT_EQ(l.ask(4, 50 * kMiB, left, t0 + l.kKeep), Large::kYes);
  EXPECT_EQ(l.size(), 1u);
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
    int next = 0, sent = 0, held = 0, refused = 0, asked = 0;
    double fullest = 0;
    bool stop = false;
    LargeWrites<Room*> large;     // the replica's
    int asked_large = 0, too_large = 0;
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
    auto answer = [&](Room* room, uint64_t size) -> rt::Task<void> {
      ++asked;
      if (rng() % 10 == 0) co_return;  // lost
      co_await r.sleep_for(microseconds(rng() % 2000));
      room->told(0, room_to_result(room_share(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs)), now);
      if (size > kPeerWrite) {
        ++asked_large;
        const uint64_t left = room_left(s->fullness(), 0.97, s->data_size(), s->slack(), c.pgs);
        const Large l = large.ask(room, size, left, now);
        co_await r.sleep_for(microseconds(rng() % 2000));
        room->told_large(0, l, size, now);
      }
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
          if (room->ask(0, need.size(), true, full, now))
            rt::spawn_fn([&, room, size = need.size()]() -> rt::Task<void> { return answer(room, size); });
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
          large.came(room);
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
        if (s->fullness() < 0.97 && co_await s->admit(need) == 0 && s->has_room(need)) {
          t.need = need;
          co_await commit(std::move(t), n);
        }
        co_await r.sleep_for(microseconds(3000));
      }
    };
    for (int round = 0; round < 2; ++round) {
      std::vector<Room> rooms(c.pgs);
      rt::WaitGroup wg;
      stop = false;
      sent = held = refused = asked = 0;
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
        return s->fullness() > 0.75 && held + refused > enough * c.pgs && (c.kind != 4 || (sent > 40 && too_large > 40));
      };
      for (int i = 0; i < 400 && !done(); ++i) {
        co_await r.sleep_for(std::chrono::milliseconds(20));
        fullest = std::max(fullest, s->fullness());
      }
      stop = true;
      co_await wg.wait();
      std::cout << c.name << ": " << sent << " sent, " << held << " times held, " << refused << " refused, " << asked << " questions, " << fullest
                << " full at most, " << asked_large << " for large ones, " << too_large << " too large" << std::endl;
      if (c.kind == 4) EXPECT_GT(asked_large, 0);
      if (c.kind == 4) EXPECT_GT(too_large, 0);
      EXPECT_GT(sent, 20);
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
// the time must not say that it is full for it, nor that a large write never fits.
TEST(RoomTest, ACheckpointThatIsDueIsNotFull) {
  namespace store = nvosd::store;
  namespace rt = nvosd::rt;
  constexpr int kPgs = 8;
  const std::string path = "/var/tmp/nvosd-room-due-" + std::to_string(getpid());
  auto obj = [](const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, 0, 1, ""); };
  int due = 0, early = 0, never = 0;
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
      const Large l = co_await nvosd::osd::room_for_large(*s, kPeerWrite + 4096, [&](uint64_t) { return Large::kYes; });
      if (co_await s->admit(usual) != 0) continue;
      ++due;
      early += full;
      never += l == Large::kNever;
    }
    std::cout << due << " times a checkpoint was due, up to " << s->fullness() << std::endl;
    store::Need all;
    all.blocks = 512 * kMiB / 4096;
    EXPECT_EQ(co_await nvosd::osd::room_for_large(*s, all.size(), [&](uint64_t) { return Large::kYes; }), Large::kNever);
    co_await s->close();
  };
  rt::Reactor r;
  rt::spawn_fn(main);
  r.run();
  std::remove(path.c_str());
  EXPECT_GT(due, 0);
  EXPECT_EQ(early, 0);
  EXPECT_EQ(never, 0);
}

}  // namespace
