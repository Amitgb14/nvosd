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
  // But never before four fifths of the ratio.
  EXPECT_GT(room_share(0.77, 0.97, 64 * kMiB, 0, 1000), 0u);
  EXPECT_EQ(room_share(0.78, 0.97, 64 * kMiB, 0, 1000), 0u);
}

TEST(PeerRoom, NothingKnownOneAtATime) {
  Room r;
  for (const bool full : {false, true}) {
    EXPECT_EQ(r.check(1, Room::kSmall, full, true, t0), Go::kYes);
    EXPECT_EQ(r.check(1, 100 * kMiB, full, true, t0), full ? Go::kNoRoom : Go::kYes);
  }
  r.sent(1, 1);
  EXPECT_FALSE(r.idle());
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kWait);
  EXPECT_EQ(r.check(2, 1, false, true, t0), Go::kYes);  // (another peer)
  // One that says nothing (ceph-osd) looks after itself.
  r.told(1, 0, t0);
  for (const bool full : {false, true}) EXPECT_EQ(r.check(1, 100 * kMiB, full, true, t0 + fresh * 9), Go::kYes);
  r.acked(1, 1);
  EXPECT_TRUE(r.idle());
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
  EXPECT_EQ(r.check(1, 30 * kMiB, false, true, t0), Go::kYes);  // larger than all: alone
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
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kYes);
}

TEST(PeerRoom, FullWaitsForTheMapThenClientsDo) {
  Room r;
  r.told(1, room_to_result(0), t0);
  // The map does not say it yet: a client that is told to go away now might
  // never hear when to come back.
  EXPECT_EQ(r.check(1, 1, false, true, t0), Go::kWait);
  EXPECT_EQ(r.check(1, 1, false, true, t0 + Room::kFull), Go::kWait);
  // One that gets an answer (FULL_TRY) has it at once, but only if it is full.
  EXPECT_EQ(r.check(1, 1, false, false, t0), Go::kNoRoom);
  EXPECT_EQ(r.check(2, 4 * kMiB, false, false, t0), Go::kYes);
  EXPECT_EQ(r.check(1, 4 * kMiB, true, true, t0), Go::kNoRoom);
  EXPECT_EQ(r.check(1, Room::kSmall, true, true, t0), Go::kYes);  // asks
  // The map never says it: one asks again, in the end.
  const auto later = t0 + Room::kFull + std::chrono::milliseconds(1);
  EXPECT_EQ(r.check(1, 4 * kMiB, false, true, later), Go::kYes);
  r.sent(1, 4 * kMiB);
  EXPECT_EQ(r.check(1, 1, false, true, later), Go::kWait);
  r.told(1, room_to_result(8 * kMiB), later);
  EXPECT_EQ(r.check(1, 4 * kMiB, true, true, later), Go::kYes);
}

// What becomes of a write without room, and who says that it is full.
TEST(PeerRoom, NoRoom) {
  using nvosd::FullAction;
  using nvosd::osd::no_room;
  constexpr unsigned w = CEPH_OSD_FLAG_WRITE, tr = CEPH_OSD_FLAG_FULL_TRY, force = CEPH_OSD_FLAG_FULL_FORCE;
  for (const float failsafe : {0.97f, 97.0f, 1.0f}) {
    auto is = [&](bool here, bool fit, unsigned flags, FullAction a, bool say) {
      const auto n = no_room(here, fit, failsafe, flags);
      EXPECT_EQ(n.action, a);
      EXPECT_EQ(n.say_full, say);
    };
    is(true, true, w, FullAction::kDrop, true);    // the client waits for the flags: they must come
    is(false, true, w, FullAction::kDrop, false);  // the replica says so of itself
    for (const unsigned f : {w | tr, w | force, 0u}) is(true, true, f, FullAction::kEnospc, false);
    is(true, false, w, FullAction::kEnospc, false);  // it would wait for ever
    is(false, false, w, FullAction::kEnospc, false);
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
  int kind;  // 0: data, 1: large omap values, 2: many omap keys, 3: all, and clones
};
void PrintTo(const ReplicaCase& c, std::ostream* o) { *o << c.name; }
class ReplicaTest : public ::testing::TestWithParam<ReplicaCase> {};
INSTANTIATE_TEST_SUITE_P(Room, ReplicaTest,
                         ::testing::Values(ReplicaCase{"one", 1, 256 * kMiB, 3}, ReplicaCase{"data", 40, 1024 * kMiB, 0},
                                           ReplicaCase{"omap", 40, 1024 * kMiB, 1}, ReplicaCase{"keys", 4, 192 * kMiB, 2},
                                           ReplicaCase{"mix", 16, 768 * kMiB, 3}),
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
    int next = 0, sent = 0, held = 0, refused = 0;
    double fullest = 0;
    bool stop = false;
    auto make = [&](store::Txn* t) {
      const std::string n = "o" + std::to_string(next++);
      const int kind = c.kind == 3 ? int(rng() % 4) : c.kind;
      if (kind == 0) t->write(obj(n), 0, bl(4 * kMiB, 'd'));
      if (kind == 1) t->omap_setkeys(obj(n), {{"k", bl(2 * kMiB - 100, 'v')}});
      if (kind == 2) {
        std::map<std::string, ceph::bufferlist> kv;
        for (int k = 0; k < 10000; ++k) kv["k" + std::to_string(k)] = bl(100, 'v');
        t->omap_setkeys(obj(n), kv);
      }
      if (kind == 3 && have.empty()) t->touch(obj(n));
      else if (kind == 3) t->clone(obj(have[rng() % have.size()]), obj(n));
      return n;
    };
    auto commit = [&](store::Txn t, std::string n) -> rt::Task<void> {
      const int rc = co_await s->commit(std::move(t));
      EXPECT_EQ(rc, 0) << n << " at " << s->fullness();
      have.push_back(n);
      fullest = std::max(fullest, s->fullness());
    };
    auto map = [&](bool f) {
      rt::spawn_fn([&, f]() -> rt::Task<void> {
        co_await r.sleep_for(microseconds(3000));
        full = f;
      });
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
        for (Go go; !stop && (go = room->check(0, need.size(), full, true, now)) != Go::kYes;) {
          ++(go == Go::kWait ? held : refused);
          now += microseconds(500);
          co_await r.sleep_for(microseconds(200));
        }
        if (stop) break;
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
      sent = held = refused = 0;
      wg.add(c.pgs + 1);
      for (auto& room : rooms)
        rt::spawn_fn([&]() -> rt::Task<void> { co_await pg(&room); wg.done(); });
      rt::spawn_fn([&]() -> rt::Task<void> { co_await client(); wg.done(); });
      for (int i = 0; i < 400 && !(s->fullness() > 0.75 && held + refused > 200 * c.pgs); ++i) {
        co_await r.sleep_for(std::chrono::milliseconds(20));
        fullest = std::max(fullest, s->fullness());
      }
      stop = true;
      co_await wg.wait();
      std::cout << c.name << ": " << sent << " sent, " << held << " times held, " << refused << " refused, " << fullest
                << " full at most" << std::endl;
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
      EXPECT_LT(s->fullness(), 0.2);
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

}  // namespace
