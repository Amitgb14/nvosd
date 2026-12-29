// bench/cache-sim: the ways to choose what a cache drops, and the traces.
#include <gtest/gtest.h>

#include <map>
#include <set>

#include "../bench/cache-sim/trace.h"

using namespace cachesim;

namespace {

// Reads the keys of `s` (letters; a small letter: its blocks are freed), all of
// size 1; the hits as a string of + and -.
std::string play(const std::string& way, uint64_t limit, const std::string& s, uint32_t size = 1) {
  std::vector<uint32_t> sizes(26, size);
  Trace t;
  t.size = sizes;
  for (char c : s) t.add(c >= 'a' ? kDelete : kRead, uint32_t(c >= 'a' ? c - 'a' : c - 'A'));
  const auto next = next_reads(t);
  PerCore c(way, limit * size, 1, sizes);
  std::string r;
  for (size_t i = 0; i < t.ev.size(); ++i) {
    if (op_of(t.ev[i]) == kDelete) c.drop(key_of(t.ev[i]));
    else r += c.read(key_of(t.ev[i]), next[i] == kNil ? kNever : next[i]) > .5 ? '+' : '-';
  }
  return r;
}

// Worked out by hand, room for 8 entries (fewer would hold none: an entry over an eighth is not kept).
TEST(CacheSim, ByHand) {
  // LRU: A is used again and stays, B goes for I.
  EXPECT_EQ(play("lru", 8, "ABCDEFGHAIAB"), "--------+-+-");
  // A pass over new ones takes all from LRU, but not from the others.
  const std::string twice = "ABABIJKLMNOPQRSTAB";
  EXPECT_EQ(play("lru", 8, twice).substr(16), "--");
  EXPECT_EQ(play("arc", 8, twice).substr(16), "++");
  EXPECT_EQ(play("s3fifo", 8, "AAABBBIJKLMNOPQRSTAB").substr(18), "++");
  EXPECT_EQ(play("tinylfu", 8, twice).substr(16), "++");
  EXPECT_EQ(play("best", 8, twice).substr(16), "++");
  // 2Q: a hit in the queue does not keep A; having come back once gone from it does.
  EXPECT_EQ(play("2q", 8, "AAIJKLMNOPA"), "-+---------");
  EXPECT_EQ(play("2q", 8, "AIJKLMNOPAQRSTUVWXA").substr(18), "+");
  // The best does not take what does not come again.
  EXPECT_EQ(play("best", 8, "ABCDEFGHIJABCDEFGH"), "----------++++++++");
}

// Each rule of each way, by hand. The room is small, so that a queue of a tenth or a hundredth has one entry or none.
// Written in parts: what fills the cache, then the reads that show the rule.
std::string ends(const std::string& way, uint64_t limit, const std::string& before, const std::string& shown) {
  return play(way, limit, before + shown).substr(before.size());
}

TEST(CacheSim, RulesOf2Q) {
  // `in` may have 4 of 8, and 4 are remembered. A came back and is hot, then I to L do: `in` is down to
  // its 4 (M to P), so hot gives A, not `in` M.
  EXPECT_EQ(ends("2q", 8, "AIJKLMNOP", "AIJKLMA"), "-----+-");
  // The hot ones go by last use: with A read again it is I that goes.
  EXPECT_EQ(ends("2q", 8, "AIJKLMNOP", "AIJKALAI"), "----+-+-");
  // Four are remembered: A is one of them after four that left, and not after five. Only then a pass takes it.
  EXPECT_EQ(ends("2q", 8, "AIJKLMNOPQRS", "ABCDEFGHTA"), "---------+");
  EXPECT_EQ(ends("2q", 8, "AIJKLMNOPQRST", "ABCDEFGHUA"), "----------");
}

TEST(CacheSim, RulesOfArc) {
  // A is in t2, B to I went through t1 (7), and B is remembered in b1. Read again it goes to t2: a pass leaves it.
  EXPECT_EQ(ends("arc", 8, "AABCDEFGHI", "BJKLMNOPQRSB"), "-----------+");
  // Each of B to E found in b1 gives t1 one more (p = 4). At E t1 has 4 (F to I), so t2 gives A, and F stays.
  // A is found in b2: p goes down to 3, t1 has 3, and as A comes from b2 it is t1 that gives (G). B stays.
  EXPECT_EQ(ends("arc", 8, "AABCDEFGHI", "BCDEFABG"), "----+-+-");
  // From b2 it goes to t2: a pass leaves A.
  EXPECT_EQ(ends("arc", 8, "AABCDEFGHI", "BCDEFAJKLMNOPQRSA"), "----+-----------+");
  // t1 and b1 have at most 8 together: B is forgotten once two more came, and goes through t1 again.
  EXPECT_EQ(ends("arc", 8, "AABCDEFGHIJK", "BLMNOPQRSB"), "----------");
  // A step is as large as b2 is beside b1: at F b1 has F and b2 has A and B, so p goes from 4 to 6. t1 may
  // have 6 then (G to L), and at M it is t2 that gives. With steps of 1 G would go.
  EXPECT_EQ(ends("arc", 8, "AABCDEFGHI", "BCDEJKFLMG"), "---------+");
  // All four have at most 16: after 16 that were read twice A is remembered in b2 (and goes to t2, where R leaves
  // it), after 17 it is not (and goes to t1, which gives it for R).
  std::string twice;
  for (char k = 'A'; k <= 'P'; ++k) twice += std::string(2, k);
  EXPECT_EQ(ends("arc", 8, twice, "ARA"), "--+");
  EXPECT_EQ(ends("arc", 8, twice + "QQ", "ARA"), "---");
}

TEST(CacheSim, RulesOfS3Fifo) {
  // Small: 1 of 10, remembered: 9. A left small unread and is remembered: it goes to main, and a pass leaves it.
  EXPECT_EQ(ends("s3fifo", 10, "ABCDEFGHIJK", "ALMNOPQRSTUVA"), "------------+");
  // Read once more in small is not enough for main, read twice more is.
  EXPECT_EQ(ends("s3fifo", 10, "AABCDEFGHIJ", "KA"), "--");
  EXPECT_EQ(ends("s3fifo", 10, "AAABCDEFGHIJ", "KA"), "-+");
  // A to J came back and fill main. K comes back: A was read there and has another round, B was not and goes.
  // It is not remembered then: it is new again, and goes before C to J.
  const std::string full = "ABCDEFGHIJKABCDEFGHIJ";
  EXPECT_EQ(ends("s3fifo", 10, full, "AKAB"), "+-+-");
  EXPECT_EQ(ends("s3fifo", 10, full, "AKBLB"), "+----");
  // Nine are remembered: A is after nine that left (it and eight more), and not after ten.
  EXPECT_EQ(ends("s3fifo", 10, "ABCDEFGHIJKLMNOPQRS", "ATUVWXYZBCDEA"), "------------+");
  EXPECT_EQ(ends("s3fifo", 10, "ABCDEFGHIJKLMNOPQRST", "AUVWXYZBCDEFA"), "-------------");
}

// One more round in main for each read there, three at most.
TEST(CacheSim, RoundsOfS3Fifo) {
  // How many reads of others A outlives in a full main, after so many reads of its own.
  const std::vector<uint32_t> size(1000, 1);
  auto outlives = [&size](int own) {
    for (uint32_t others = 0;; ++others) {
      PerCore c("s3fifo", 10, 1, size);
      for (uint32_t k = 0; k < 11; ++k) c.read(k, kNever);
      for (uint32_t k = 0; k < 10; ++k) c.read(k, kNever);  // main: 0 (A) to 9
      for (int i = 0; i < own; ++i) c.read(0, kNever);
      // New ones in pairs, u v u v: both come back, and each takes one place in main.
      for (uint32_t i = 0; i < others; ++i) c.read(20 + i / 4 * 2 + i % 2, kNever);
      if (c.read(0, kNever) == 0) return others;
      if (others > 400) return others;
    }
  };
  EXPECT_EQ(outlives(0), 1u);
  EXPECT_LT(outlives(0), outlives(1));
  EXPECT_LT(outlives(1), outlives(2));
  EXPECT_LT(outlives(2), outlives(3));
  EXPECT_EQ(outlives(3), outlives(4));
  EXPECT_EQ(outlives(3), outlives(20));
}

TEST(CacheSim, RulesOfTinyLfu) {
  // Read as often as the oldest is not enough to get in (I once, A once); read more often is, and B goes for I,
  // as A was read since.
  EXPECT_EQ(ends("tinylfu", 8, "ABCDEFGH", "IAIBI"), "-+--+");
  // Of those in main, what was hit goes last: I and J take the places of B and C, not of A.
  EXPECT_EQ(ends("tinylfu", 8, "ABCDEFGHA", "IIJJAIJ"), "----+++");
  // All counts are halved after 160 reads. B to H were read 4 times each: 2 then, and the third read of I lets it in.
  const std::string all = "ABCDEFGHABCDEFGHABCDEFGHABCDEFGH";
  EXPECT_EQ(ends("tinylfu", 8, all + std::string(160 - all.size(), 'A'), "IIII"), "---+");
  EXPECT_EQ(ends("tinylfu", 8, all + std::string(100 - all.size(), 'A'), "IIIIII"), "-----+");
  // Counts end at 15: after 20 reads of each of A to H, halved once, they are 7, and the eighth read of I lets it in.
  std::string often;
  for (int i = 0; i < 20; ++i) often += "ABCDEFGH";
  EXPECT_EQ(ends("tinylfu", 8, often, "IIIIIIIII"), "--------+");
  // What was hit goes after all that was not, also if that came later: I to O (read twice) take the places of B
  // to H, and P (three times) that of I, not of A.
  EXPECT_EQ(ends("tinylfu", 8, "ABCDEFGHAIIJJKKLLMMNNOOPPP", "A"), "+");
  // But only four fifths are for those: with A to E hit, A is back among the others. F, G and H go first, then A.
  EXPECT_EQ(ends("tinylfu", 8, "ABCDEFGHABCDEIIJJKKLLL", "BA"), "+-");
}

// The window has 2 of 200: what comes is there for the next read, though all in main was read more often.
// In it, what was read last goes last.
TEST(CacheSim, WindowOfTinyLfu) {
  std::vector<uint32_t> size(12, 1);
  std::fill(size.begin(), size.begin() + 9, 22);  // main: 9 of 22
  PerCore c("tinylfu", 200, 1, size);
  for (int i = 0; i < 5; ++i)
    for (uint32_t k = 0; k < 9; ++k) EXPECT_EQ(c.read(k, kNever), i > 0);
  EXPECT_EQ(c.read(9, kNever), 0);
  EXPECT_EQ(c.read(10, kNever), 0);
  EXPECT_EQ(c.read(9, kNever), 1);
  EXPECT_EQ(c.read(11, kNever), 0);  // 10 goes
  EXPECT_EQ(c.read(9, kNever), 1);
  EXPECT_EQ(c.read(10, kNever), 0);
}

TEST(CacheSim, FreedGoes) {
  for (auto& w : ways()) {
    EXPECT_EQ(play(w, 8, "AAaA").substr(2), "-") << w;
    EXPECT_EQ(play(w, 8, "aAaaA"), "--") << w;  // twice, and one that is not there
  }
  // Nor is it remembered: A had left the queue, was freed, and is new again.
  EXPECT_EQ(play("2q", 8, "AIJKLMNOPaAQRSTUVWXA").substr(18), "-");
}

TEST(CacheSim, Limits) {
  for (auto& w : ways()) {
    const std::vector<uint32_t> size{100, 101, 0, 1};
    for (uint64_t limit : {0, 7, 8, 799, 800, 807, 808}) {
      PerCore c(w, limit, 1, size);
      for (uint32_t k : {0, 1, 3}) {
        EXPECT_EQ(c.read(k, 1), 0) << w;
        EXPECT_EQ(c.read(k, 2), size[k] <= limit / 8 ? 1 : 0) << w << " " << limit << " " << size[k];
        EXPECT_TRUE(c.within(limit));
        c.drop(k);
      }
      EXPECT_EQ(c.read(2, 3), 0);  // of size 0
      EXPECT_EQ(c.read(2, 4), 0);
    }
    // Each core has its part of the limit: what fits in all does not in a quarter.
    PerCore four(w, 800, 4, size), one(w, 800, 1, size);
    four.read(0, 1), one.read(0, 1);
    EXPECT_EQ(four.read(0, 2), 0) << w;
    EXPECT_EQ(one.read(0, 2), 1) << w;
  }
  EXPECT_THROW(PerCore("fifo", 1, 1, {}), std::string);
}

Trace random_trace(Dice& d, uint32_t keys, size_t n, uint32_t largest) {
  Trace t;
  for (uint32_t i = 0; i < keys; ++i) t.size.push_back(1 + uint32_t(d.below(largest)));
  for (size_t i = 0; i < n; ++i) {
    const uint64_t what = d.below(20);
    t.add(what == 0 ? kDelete : what == 1 ? kWrite : what < 4 ? kOther : kRead, uint32_t(d.below(1 + d.below(keys))));
  }
  return t;
}

// Whatever comes: within the limit, no hit on what was never read or was freed
// since, LRU as a plain model of it, and none better than the best.
TEST(CacheSim, MatchModel) {
  for (uint64_t seed = 1; seed <= 60; ++seed) {
    Dice d(seed);
    const Trace t = random_trace(d, 60, 4000, seed % 2 ? 1 : 40);
    const uint64_t limit = 8 + d.below(900);
    const auto next = next_reads(t);
    std::map<std::string, Result> r;
    for (auto& w : ways()) {
      PerCore c(w, limit, 1, t.size);
      std::vector<uint32_t> lru;  // oldest first
      std::set<uint32_t> may;
      for (size_t i = 0; i < t.ev.size(); ++i) {
        const uint32_t k = key_of(t.ev[i]);
        auto it = std::find(lru.begin(), lru.end(), k);
        const bool there = it != lru.end();
        if (there) lru.erase(it);
        if (op_of(t.ev[i]) == kWrite || op_of(t.ev[i]) == kDelete) {
          c.drop(k);
          may.erase(k);
          continue;
        }
        const double hit = c.read(k, next[i] == kNil ? kNever : next[i]);
        ASSERT_TRUE(c.within(limit)) << w << " " << seed << " " << i;
        ASSERT_LE(hit, may.count(k)) << w << " " << seed << " " << i;
        may.insert(k);
        if (t.size[k] <= limit / 8) lru.push_back(k);
        auto held = [&] {
          uint64_t n = 0;
          for (uint32_t x : lru) n += t.size[x];
          return n;
        };
        while (held() > limit) lru.erase(lru.begin());
        if (w == "lru") {
          ASSERT_EQ(hit, there) << seed << " " << i;
        }
      }
      r[w] = run(t, next, w, limit, 1);
      EXPECT_LE(r[w].hit_bytes, double(r[w].bytes));
    }
    for (auto& w : ways()) EXPECT_LE(r[w].hit_bytes, r["best"].hit_bytes + 1e-6) << w << " " << seed;
  }
}

// The most hits of all that could be done, by trying everything: after each
// read any set of entries of size 1 that fits.
TEST(CacheSim, BestIsBest) {
  for (uint64_t seed = 1; seed <= 200; ++seed) {
    Dice d(seed);
    const uint32_t keys = 12;
    const Trace t = random_trace(d, keys, 60, 1);
    const uint64_t limit = 8 + d.below(3);
    std::map<uint32_t, int> best{{0, 0}};  // what is held -> hits
    for (uint32_t e : t.ev) {
      const uint32_t bit = 1u << key_of(e);
      std::map<uint32_t, int> now;
      auto put = [&](uint32_t held, int hits) {
        auto [it, fresh] = now.try_emplace(held, hits);
        if (!fresh) it->second = std::max(it->second, hits);
      };
      for (auto [held, hits] : best) {
        if (op_of(e) == kWrite || op_of(e) == kDelete) {
          put(held & ~bit, hits);
          continue;
        }
        if (op_of(e) == kRead) hits += (held & bit) != 0;
        put(held, hits);
        if (held & bit) continue;
        if (uint64_t(__builtin_popcount(held)) < limit) put(held | bit, hits);
        else
          for (uint32_t k = 0; k < keys; ++k)
            if (held >> k & 1) put((held & ~(1u << k)) | bit, hits);
      }
      best = now;
    }
    int most = 0;
    for (auto [held, hits] : best) most = std::max(most, hits);
    EXPECT_EQ(run(t, next_reads(t), "best", limit, 1).hits, most) << seed;
  }
}

std::string ops(const Trace& t) {
  std::string s;
  for (uint32_t e : t.ev) s += std::string(1, "rowd"[op_of(e)]) + std::to_string(key_of(e)) + " ";
  return s;
}

TEST(CacheSim, RequestsToReads) {
  Requests q;
  EXPECT_EQ(ops(kv(q, 1, 0, 0)), "");  // none
  q.add(0, {});
  q.add(0, {0, 1});
  q.add(1, {0, 1, 2});
  q.add(2, {3});
  q.add(0, {0, 1, 2});
  const Trace all = kv(q, 5, 0, 0);
  EXPECT_EQ(ops(all), "w0 w1 r0 r1 w2 w3 r0 r1 r2 ");
  EXPECT_EQ(all.data, 20u);
  // Room for 3 of 4: 0 goes for 3. It is written again (1 goes for it, then 2 for 1, 3 for 2), and
  // nothing past it is read: without the start of a prompt the rest is of no use.
  EXPECT_EQ(ops(kv(q, 5, .75, 0)), "w0 w1 r0 r1 w2 w3 d0 w0 d1 w1 d2 w2 d3 ");
  // Memory at the clients for all: the store sees no read. For one: as good as none here.
  EXPECT_EQ(ops(kv(q, 5, 0, 1)), "w0 w1 w2 w3 ");
  EXPECT_EQ(ops(kv(q, 5, 0, .25)), ops(all));
  // No room at all: all is deleted at once.
  EXPECT_EQ(ops(kv(q, 5, .01, 0)).find('r'), std::string::npos);
  // Mixed sizes: an object has one size, that of the first session that wrote it.
  const Trace mixed = kv(q, 0, 0, 0);
  EXPECT_EQ(mixed.size[0], mixed.size[1]);
  EXPECT_EQ(mixed.size[0], size_for(0, 0));
}

TEST(CacheSim, Scans) {
  Requests q;
  q.add(0, {0, 1, 2});
  for (int i = 0; i < 40; ++i) q.add(0, {0});
  const Trace t = kv(q, 100 << 20, 0, 0);
  auto others = [](const Trace& x) {
    std::map<uint32_t, int> n;
    for (uint32_t e : x.ev)
      if (op_of(e) == kOther) ++n[key_of(e)];
    return n;
  };
  EXPECT_EQ(others(with(t, Scan::kNone)).size(), 0u);
  EXPECT_EQ(others(with(t, Scan::kCopy)), (std::map<uint32_t, int>{{0, 1}, {1, 1}, {2, 1}}));
  const auto same = others(with(t, Scan::kSameModel)), fresh = others(with(t, Scan::kNewModels));
  EXPECT_EQ(same.size(), 7u);  // a tenth of 300 MiB in 4 MiB
  for (auto [k, n] : same) EXPECT_TRUE(k >= 3 && n == 8);
  EXPECT_EQ(fresh.size(), 56u);
  for (auto [k, n] : fresh) EXPECT_TRUE(k >= 3 && n == 1);
  // The reads of the clients are as before, and are counted apart.
  const Trace m = with(t, Scan::kNewModels);
  const Result a = run(t, {}, "lru", 1ull << 40, 1), b = run(m, {}, "lru", 1ull << 40, 1);
  EXPECT_EQ(a.reads, b.reads);
  EXPECT_EQ(a.hits, b.hits);
  EXPECT_EQ(b.other_bytes, 56ull * (4 << 20));
  EXPECT_EQ(with(Trace{}, Scan::kCopy).ev.size(), 0u);
}

TEST(CacheSim, NextReads) {
  Trace t;
  t.size = {1, 1};
  for (auto [op, k] : {std::pair{kRead, 0u}, {kOther, 0u}, {kRead, 0u}, {kWrite, 0u}, {kRead, 0u}, {kRead, 1u}}) t.add(op, k);
  EXPECT_EQ(next_reads(t), (std::vector<uint32_t>{kNil, 2, kNil, 4, kNil, kNil}));
}

TEST(CacheSim, MadeUp) {
  const Requests q = prompts(1600, 7), same = prompts(1600, 7), other = prompts(1600, 8);
  EXPECT_EQ(q.objects, same.objects);
  EXPECT_NE(q.objects, other.objects);
  std::map<uint32_t, int> n;
  for (uint32_t k : q.objects) ++n[k];
  for (uint32_t k = 320; k < 1600; ++k) EXPECT_EQ(n[k], 2) << k;  // its own part: written, and read once
  EXPECT_GT(n[0], n[319]);
  EXPECT_GT(prompts(1, 1).r.size(), 0u);
  // Where all is as likely, each way has the part it can hold.
  const Trace r = objects(5000, 100000, 1, 0, 3);
  for (auto& w : ways()) {
    if (w == "best") continue;
    EXPECT_NEAR(run(r, {}, w, 1000, 1).by_bytes(), 20, 1) << w;
  }
}

}  // namespace
