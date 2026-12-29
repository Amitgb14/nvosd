// A backfill while clients write, delete and make objects again
// (osd/backfill.h), as a model: the primary's objects, the target's, and
// messages between them, which arrive in the order they were sent. What is the
// PG's own (recovery.cc) is written here again, around the same functions.
#include <gtest/gtest.h>

#include <functional>
#include <random>

#include "osd/backfill.h"
#include "osd/map_flags.h"
#include "rt/reactor.h"
#include "rt/sync.h"

using namespace nvosd;
using namespace nvosd::osd;

namespace {

using Data = std::map<int, int>;  // an object: offset -> what was written there
using Side = std::map<hobject_t, Data>;
enum { kStored, kRefused, kUnreadable };
constexpr int kWhiteout = -1;  // a deleted head that has clones

hobject_t head(int i) { return {object_t("o"), "", CEPH_NOSNAP, uint32_t(i) << 8, 7, ""}; }
hobject_t clone_of(hobject_t h, int snap) {
  h.snap = snap;
  return h;
}
bool has_clones(const Side& s, const hobject_t& h) {
  auto it = s.lower_bound(clone_of(h, 0));
  return it != s.end() && it->first < h && head_of(it->first) == h;
}

struct Model {
  explicit Model(rt::Reactor& r) : r(r) {}
  rt::Reactor& r;
  Side ours, target;
  BackfillReach reach;
  hobject_t told;  // last_backfill
  std::map<hobject_t, rt::Mutex> locks;
  std::multiset<hobject_t> writing;
  size_t batch = 4, at_once = 64;
  std::function<int()> outcome = [] { return kStored; };  // of a push
  int refused = 0, unread = 0;
  size_t max_behind = kMaxBehind;
  bool live = true, may = true;  // may: no flag holds the backfill back
  Gate gate;
  int serial = 0, removals = 0, removed = 0;
  std::function<rt::Task<void>()> wait = []() -> rt::Task<void> { co_return; };
  std::function<void()> looking = [] {};  // in the middle of a look

  auto pause(int us) { return r.sleep_for(std::chrono::microseconds(us)); }

  // A client's op. `ops` looks at ours, with the lock held, and says what
  // changes; the target gets the same changes by message, whatever it has. They
  // can be seen in ours only some time after they were sent.
  using Change = std::function<void(Side&)>;
  rt::Task<void> op(hobject_t h, std::function<Change()> ops) {
    co_await locks[h].lock();
    const Change change = ops();
    writing.insert(h);
    if (reach.gets_writes(h, told)) change(target);
    co_await wait();
    change(ours);
    locks[h].unlock();
    writing.erase(writing.find(h));  // (the acks come later than that)
  }
  rt::Task<void> write(hobject_t h, int at, int snap = 0) {
    const int v = ++serial;
    return op(h, [=, this]() -> Change {
      const bool clone = snap && ours.count(h) && !ours[h].count(kWhiteout);
      return [=](Side& s) {
        if (clone) {
          EXPECT_TRUE(s.count(h)) << "a clone of what is not there stops the target: " << h;
          s[clone_of(h, snap)] = s[h];
        }
        s[h].erase(kWhiteout);
        s[h][at] = v;
      };
    });
  }
  rt::Task<void> remove(hobject_t h) {
    return op(h, [=, this]() -> Change {
      if (has_clones(ours, h)) return [=](Side& s) { s[h] = {{kWhiteout, 0}}; };
      return [=](Side& s) { s.erase(h); };
    });
  }
  rt::Task<void> trim(hobject_t h) {  // its oldest clone
    return op(h, [=, this]() -> Change {
      if (!has_clones(ours, h)) return [](Side&) {};
      const hobject_t c = ours.lower_bound(clone_of(h, 0))->first;
      const bool last = std::next(ours.find(c))->first == h && ours[h].count(kWhiteout);
      return [=](Side& s) {
        s.erase(c);
        if (last) s.erase(h);
      };
    });
  }

  rt::Task<std::vector<bool>> look(const std::vector<hobject_t>& v) {
    looking();
    std::vector<bool> have;
    for (auto& o : v) have.push_back(ours.count(o));
    co_return have;
  }
  void send_removal(const std::vector<std::pair<hobject_t, eversion_t>>& gone) {
    ++removals;
    removed += gone.size();
    for (auto& [o, v] : gone) target.erase(o);
  }
  rt::Task<std::vector<BackfillItem>> remove_others(std::vector<BackfillItem> items) {
    co_return co_await remove_unlisted(
        std::move(items),
        [this](const hobject_t& h) -> rt::Task<void> { co_await locks[h].lock(); },
        [this](const hobject_t& h) { locks[h].unlock(); },
        [this](const std::vector<hobject_t>& v) { return look(v); },
        [this](std::vector<std::pair<hobject_t, eversion_t>> v) { send_removal(v); },
        [this] { return live; }, at_once);
  }

  rt::Task<bool> backfill() {
    hobject_t done = told, from = told.is_min() ? hobject_t() : list_after(told);
    co_return co_await backfill_in_batches<BackfillItem>(
        [&]() -> rt::Task<std::optional<BackfillBatch<BackfillItem>>> {
          if (!co_await gate.pass([&] { return may; }, [&] { return live; })) co_return std::nullopt;
          std::vector<hobject_t> raw;
          auto it = ours.lower_bound(from);
          for (; it != ours.end() && raw.size() < batch; ++it) raw.push_back(it->first);
          BackfillBatch<BackfillItem> b;
          b.last = it == ours.end();
          const hobject_t next = b.last ? hobject_t::get_max() : list_after(head_of(raw.back()));
          std::map<hobject_t, BackfillItem> items, unlisted;
          for (auto& h : reach.listed(raw, done, b.last, {writing.begin(), writing.end()}))
            items[h].head = h;
          co_await wait();  // the scan's way there,
          for (auto t = target.lower_bound(from); t != target.end() && t->first < next; ++t) {
            const hobject_t h = head_of(t->first);
            auto& i = items.count(h) ? items[h] : unlisted[h];
            i.head = h;
            i.theirs.push_back({t->first, {}});
          }
          co_await wait();  // and back
          std::vector<BackfillItem> others;
          for (auto& [h, i] : unlisted) others.push_back(i);
          for (auto& i : co_await remove_others(std::move(others))) items[i.head] = i;
          if (!live) co_return std::nullopt;
          for (auto& [h, i] : items) b.items.push_back(i);
          if (!b.last) {
            done = head_of(raw.back());
            from = next;
          }
          co_return b;
        },
        [&](std::vector<BackfillItem> v) -> rt::Task<std::vector<BackfillItem>> {
          std::vector<BackfillItem> failed;
          for (auto& i : v) {
            if (!co_await gate.pass([&] { return may; }, [&] { return live; })) break;
            co_await locks[i.head].lock();
            if (live && !co_await push(i)) failed.push_back(i);
            locks[i.head].unlock();
          }
          co_return failed;
        },
        [&] { told = done; }, [&] { return serial % 2 == 0; },
        [&](size_t) -> rt::Task<void> { co_await pause(50); }, [&] { return live; }, max_behind);
  }
  // As the PG's: what is pushed replaces the same object there, and no other.
  rt::Task<bool> push(const BackfillItem& i) {
    const int how = outcome();
    if (how == kUnreadable) {
      ++unread;
      co_return false;
    }
    reach.sent(i.head);
    if (!ours.count(i.head)) {
      auto gone = i.theirs;
      if (gone.empty() || gone.back().first != i.head) gone.push_back({i.head, {}});
      send_removal(gone);
      co_return true;
    }
    Side pushed(ours.lower_bound(clone_of(i.head, 0)), ours.upper_bound(i.head));
    std::vector<hobject_t> sent;
    for (auto& [o, d] : pushed) sent.push_back(o);
    if (auto gone = only_theirs(i.theirs, sent); !gone.empty()) send_removal(gone);
    if (how == kStored)
      for (auto& [o, d] : pushed) target[o] = d;
    co_await wait();
    if (how == kRefused) {
      ++refused;
      reach.refused(i.head);
    }
    co_return how == kStored;
  }
};

void run(std::function<rt::Task<void>(Model&)> f) {
  rt::Reactor r(rt::ReactorOptions{});
  bool done = false;
  rt::spawn_fn([&]() -> rt::Task<void> {
    Model m(r);
    co_await f(m);
    done = true;
  });
  r.run();
  ASSERT_TRUE(done);
}

std::vector<BackfillItem> items_of(const Side& s) {
  std::map<hobject_t, BackfillItem> m;
  for (auto& [o, d] : s) {
    m[head_of(o)].head = head_of(o);
    m[head_of(o)].theirs.push_back({o, {}});
  }
  std::vector<BackfillItem> v;
  for (auto& [h, i] : m) v.push_back(i);
  return v;
}

// #100: objects that we do not have, and a client makes one of them again while
// we look: the first, one in the middle, the last; also when its write was sent
// before the look and cannot be seen in it.
TEST(RemoveUnlisted, MadeAgainMeanwhile) {
  for (int n : {1, 2, 64, 65, 200})
    for (int which : {0, n / 2, n - 1})
      for (bool sent_before : {false, true})
        for (int clones : {0, 2})
          run([&](Model& m) -> rt::Task<void> {
            m.reach.listed({}, hobject_t(), true);  // all writes go to the target
            for (int i = 0; i < n; ++i) {
              m.target[head(i)] = {{1, 100}, {2, 200}};
              for (int c = 1; c <= clones; ++c) m.target[clone_of(head(i), c)] = {{1, 1}};
            }
            m.wait = [&]() -> rt::Task<void> { co_await m.pause(50); };
            rt::WaitGroup g;
            g.add();
            bool begun = false;
            auto client = [&] {
              if (std::exchange(begun, true)) return;
              rt::spawn_fn([&]() -> rt::Task<void> {
                co_await m.write(head(which), 1);
                g.done();
              });
            };
            if (sent_before) client();
            else m.looking = client;
            auto there = co_await m.remove_others(items_of(m.target));
            co_await g.wait();
            for (auto& i : there) {  // (their push)
              EXPECT_EQ(i.head, head(which));
              for (auto& [o, v] : i.theirs) m.target.erase(o);
              m.target[i.head] = m.ours[i.head];
            }
            EXPECT_EQ(m.ours.size(), 1u);
            EXPECT_TRUE(m.target == m.ours)
                << n << " " << which << " " << sent_before << " " << clones;
            EXPECT_LE(m.removals, (n + 63) / 64);
          });
}

TEST(RemoveUnlisted, NothingAndClones) {
  run([](Model& m) -> rt::Task<void> {
    EXPECT_TRUE((co_await m.remove_others({})).empty());
    EXPECT_EQ(m.removals, 0);
    // We have it, but not one of its clones: that goes, and it is pushed.
    m.ours[head(1)] = m.target[head(1)] = {{1, 1}};
    m.ours[clone_of(head(1), 5)] = m.target[clone_of(head(1), 5)] = {{1, 2}};
    m.target[clone_of(head(1), 4)] = {{1, 3}};
    EXPECT_EQ((co_await m.remove_others(items_of(m.target))).size(), 1u);
    EXPECT_TRUE(m.target == m.ours);
    EXPECT_EQ(m.removed, 1);
    EXPECT_EQ((co_await m.remove_others(items_of(m.target))).size(), 1u);
    EXPECT_EQ(m.removals, 1);
  });
}

// The interval changes while we wait for any of the locks, or look: nothing is
// sent, and no lock stays.
TEST(RemoveUnlisted, IntervalChange) {
  for (int busy = 0; busy <= 5; ++busy)  // 5: in the look
    run([&](Model& m) -> rt::Task<void> {
      for (int i = 0; i < 5; ++i) m.target[head(i)] = {{1, 1}};
      const Side before = m.target;
      if (busy < 5) co_await m.locks[head(busy)].lock();
      else m.looking = [&] { m.live = false; };
      rt::spawn_fn([&]() -> rt::Task<void> {
        co_await m.pause(100);
        m.live = false;
        if (busy < 5) m.locks[head(busy)].unlock();
      });
      EXPECT_TRUE((co_await m.remove_others(items_of(m.target))).empty());
      co_await m.pause(200);
      EXPECT_EQ(m.removals, 0);
      EXPECT_TRUE(m.target == before);
      for (auto& [h, l] : m.locks) EXPECT_TRUE(l.idle()) << h;
    });
}

// Made before the listing, not to be seen in it, and the target got a log entry
// only: in the batch if it is in its range.
TEST(BackfillReach, WritesUnderWay) {
  std::vector<hobject_t> o;
  for (int i = 0; i < 6; ++i) o.push_back(head(i));
  std::sort(o.begin(), o.end());
  BackfillReach r;
  EXPECT_EQ(r.listed({o[2], o[4]}, hobject_t(), false, {o[5], o[3], o[4], o[3], o[1]}),
            (std::vector<hobject_t>{o[2], o[4], o[1], o[3]}));
  EXPECT_FALSE(r.gets_writes(o[3], hobject_t()));  // until it is pushed
  r.sent(o[3]);
  EXPECT_TRUE(r.gets_writes(o[3], hobject_t()));
  // Those of the range before got their writes; the last is new to this one.
  EXPECT_EQ(r.listed({}, o[4], true, {o[3], o[4], o[5]}), std::vector<hobject_t>{o[5]});
}

// The next listing begins right after the last head: nothing fits between.
TEST(BackfillReach, ListAfter) {
  for (const hobject_t& h : {head(1), hobject_t(object_t("a"), "key", CEPH_NOSNAP, 5, 7, "ns")}) {
    EXPECT_LT(h, list_after(h));
    EXPECT_LT(clone_of(h, 7), list_after(h));
    hobject_t next(object_t(h.oid.name + std::string(1, 0)), h.get_key(), 0, h.get_hash(), h.pool,
                   h.nspace);
    if (h.get_key().empty()) {
      EXPECT_LT(list_after(h), next);
    }
    EXPECT_EQ(list_after(clone_of(h, 7)), clone_of(h, 7));  // told by an older build: from there
  }
}

TEST(BackfillPush, OnlyTheirs) {
  const hobject_t h = head(1);
  const eversion_t v(3, 4);
  const std::vector<std::pair<hobject_t, eversion_t>> theirs{
      {clone_of(h, 1), v}, {clone_of(h, 2), v}, {clone_of(h, 3), v}, {h, v}};
  EXPECT_TRUE(only_theirs({}, {}).empty());
  EXPECT_TRUE(only_theirs({}, {h}).empty());
  EXPECT_TRUE(only_theirs(theirs, {clone_of(h, 1), clone_of(h, 2), clone_of(h, 3), h}).empty());
  EXPECT_EQ(only_theirs(theirs, {}), theirs);
  EXPECT_EQ(only_theirs(theirs, {clone_of(h, 2), clone_of(h, 7), h}),
            (std::vector<std::pair<hobject_t, eversion_t>>{theirs[0], theirs[2]}));
}

// Any ops of clients during a backfill, onto a target that has old objects,
// some of them deleted meanwhile: it ends with what we have. In a part of the
// runs the target has all up to some object already (an earlier backfill was cut
// off), or a flag holds the backfill back now and then, or pushes are refused or ours cannot be read, until a later try. (Not
// while snapshots are trimmed: the OSD does not start that on a PG that is not
// clean.)
TEST(Backfill, ClientsMatchModel) {
  int removed = 0, refused = 0, unread = 0, later = 0, held = 0;
  auto one = [&](rt::Reactor& r, int seed) -> rt::Task<void> {
    Model m(r);
    std::mt19937 rnd(seed);
    const int objects = 1 + rnd() % 24;
    m.batch = 1 + rnd() % 7;
    m.at_once = 1 + rnd() % 6;
    for (int i = 0; i < objects; ++i)
      for (Side* s : {&m.ours, &m.target}) {
        if (rnd() % 3 == 0) continue;
        for (int c = 1; c <= int(rnd() % 3); ++c)
          (*s)[clone_of(head(i), c)] = {{0, int(rnd() % 50)}};
        (*s)[head(i)] = {{int(rnd() % 4), 1000 + int(rnd() % 50)}};
      }
    if (rnd() % 3 == 0) {
      m.told = head(rnd() % objects);
      m.target.erase(m.target.begin(), m.target.upper_bound(m.told));
      m.target.insert(m.ours.begin(), m.ours.upper_bound(m.told));
      ++later;
    }
    const bool fails = rnd() % 2;
    m.max_behind = 1 + rnd() % 8;
    if (fails) m.outcome = [&] { return rnd() % 5 ? kStored : rnd() % 2 ? kRefused : kUnreadable; };
    m.wait = [&]() -> rt::Task<void> {
      if (int us = rnd() % 4 * 20) co_await m.pause(us);
    };
    rt::WaitGroup g;
    int snap = 10;
    bool stop = false;
    for (int c = 0; c < 6; ++c) {
      g.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!stop) {
          const hobject_t h = head(rnd() % objects);
          switch (rnd() % 6) {
            case 0: case 1: co_await m.remove(h); break;
            case 2: co_await m.write(h, rnd() % 4, ++snap); break;
            case 3:
              if (fails) co_await m.write(h, rnd() % 4);
              else co_await m.trim(h);
              break;
            default: co_await m.write(h, rnd() % 4);
          }
          co_await m.pause(rnd() % 60);
        }
        g.done();
      });
    }
    if (rnd() % 2) {
      g.add();
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (!stop) {
          m.may = !m.may;
          m.gate.look_again();
          co_await m.pause(m.may ? rnd() % 200 : 300 + rnd() % 700);  // (many writes meanwhile)
          held += !m.may && m.gate.waited_at();
        }
        g.done();
      });
    }
    EXPECT_TRUE(co_await m.backfill());
    m.told = hobject_t::get_max();
    stop = true;
    co_await g.wait();
    EXPECT_TRUE(m.target == m.ours) << "seed " << seed;
    removed += m.removed;
    refused += m.refused;
    unread += m.unread;
  };
  for (int seed = 0; seed < 1200 && !::testing::Test::HasFailure(); seed += 60) {
    rt::Reactor r(rt::ReactorOptions{});
    int ended = 0;
    for (int i = 0; i < 60; ++i)  // side by side, as they mostly sleep
      rt::spawn_fn([&, i]() -> rt::Task<void> {
        co_await one(r, seed + i);
        ++ended;
      });
    r.run();
    EXPECT_EQ(ended, 60);
  }
  EXPECT_GT(removed, 1000);
  EXPECT_GT(held, 500);
  EXPECT_GT(refused, 100);
  EXPECT_GT(unread, 100);
  EXPECT_GT(later, 100);
}

}  // namespace
