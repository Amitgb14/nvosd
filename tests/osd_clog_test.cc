// The OSD's messages for the cluster log (osd/cluster_log.h): what is kept, sent, sent again and
// left out.
#include <gtest/gtest.h>

#include <random>
#include <set>
#include <thread>
#include <vector>

#include "osd/cluster_log.h"

using namespace std::chrono_literals;
using namespace nvosd::osd;

namespace {

class ClogTest : public ::testing::Test {
 protected:
  static EntityName name() {
    EntityName n;
    n.set_type(CEPH_ENTITY_TYPE_OSD);
    n.set_id("7");
    return n;
  }
  void say(int n, clog_type p = CLOG_ERROR, bool result = false) {
    for (int i = 0; i < n; ++i) log.add(p, "m" + std::to_string(said++), result, now);
  }
  // The texts of the next message to the monitors.
  std::vector<std::string> sent() {
    std::vector<std::string> v;
    for (auto& e : log.take(now)) {
      v.push_back(e.msg);
      last = e.seq;
    }
    return v;
  }
  ClusterLog log{name(), 7, {}};
  ClusterLog::Time now{1000s};
  int said = 0;
  uint64_t last = 0;
};
using Texts = std::vector<std::string>;

TEST_F(ClogTest, NothingToSay) {
  EXPECT_EQ(sent(), Texts());
  log.acked(5);
  log.new_session();
  EXPECT_EQ(sent(), Texts());
}

TEST_F(ClogTest, AnEntry) {
  log.add(CLOG_INFO, "hello", false, now);
  const auto e = log.take(now);
  ASSERT_EQ(e.size(), 1u);
  EXPECT_EQ(e[0].prio, CLOG_INFO);
  EXPECT_EQ(e[0].msg, "hello");
  EXPECT_EQ(e[0].channel, CLOG_CHANNEL_CLUSTER);
  EXPECT_EQ(e[0].rank, entity_name_t::OSD(7));
  EXPECT_EQ(e[0].name.to_str(), "osd.7");
  EXPECT_EQ(e[0].seq, 1u);
  EXPECT_NE(e[0].stamp, utime_t());
}

// Once in a session; all that is not acked again in the next one, with the same keys, by which
// the monitors know what they have.
TEST_F(ClogTest, SentAgainUntilAcked) {
  say(3);
  auto first = log.take(now);
  EXPECT_EQ(first.size(), 3u);
  EXPECT_EQ(sent(), Texts());
  say(1);
  EXPECT_EQ(sent(), Texts({"m3"}));
  log.acked(first[1].seq);
  log.new_session();
  const auto again = log.take(now);
  ASSERT_EQ(again.size(), 2u);
  EXPECT_EQ(again[0].seq, first[2].seq);
  EXPECT_EQ(again[0].stamp, first[2].stamp);
  EXPECT_EQ(again[1].msg, "m3");
  log.acked(first[0].seq);  // an old one
  log.acked(again[1].seq);
  log.new_session();
  EXPECT_EQ(sent(), Texts());
  // Acked in a new session before it was sent there again (an answer that was on its way).
  say(2);
  EXPECT_EQ(sent().size(), 2u);
  log.new_session();
  log.acked(last - 1);
  EXPECT_EQ(sent(), Texts({"m5"}));
}

// Thousands of damaged objects: some are named, the others counted, and the sum is there.
TEST_F(ClogTest, TooMany) {
  say(5000);
  log.add(CLOG_ERROR, "1.0 deep-scrub 5000 errors", true, now);
  auto s = sent();
  ASSERT_EQ(s.size(), 102u);
  EXPECT_EQ(s[99], "m99");
  EXPECT_EQ(s[100], "1.0 deep-scrub 5000 errors");
  EXPECT_EQ(s[101], "osd.7: 4900 more messages were left out here; warnings and errors are in this OSD's own log");
  // Ten each second, and the count every ten seconds.
  int named = 0, counts = 0;
  for (int i = 0; i < 30; ++i) {
    now += 1s;
    say(1000);
    for (auto& t : sent()) (t.find("left out") != std::string::npos ? counts : named)++;
    log.acked(~0ull);
  }
  EXPECT_EQ(named, 300);
  EXPECT_EQ(counts, 3);
  now += 1h;  // no more than at once
  say(1000);
  EXPECT_EQ(sent().size(), 101u);
}

// Many small messages do not take the place of an error, nor of its count.
TEST_F(ClogTest, ErrorsHaveTheirOwnPart) {
  say(300, CLOG_DEBUG);
  say(50, CLOG_INFO);
  say(2, CLOG_ERROR);
  say(1, CLOG_WARN);
  auto s = sent();
  ASSERT_EQ(s.size(), 104u);
  EXPECT_EQ(s[100], "m350");
  EXPECT_EQ(s[102], "m352");
}

// No monitors for hours: what is kept has a bound, and small ones have a smaller one.
TEST_F(ClogTest, NoMonitors) {
  for (int i = 0; i < 10000; ++i) {
    now += 1s;
    say(1, CLOG_DEBUG);
    if (i >= 5000) say(1, CLOG_ERROR, i % 2);
  }
  size_t all = 0, minor = 0, counted = 0;
  for (;;) {
    const auto e = log.take(now);
    if (e.empty()) break;
    EXPECT_LE(e.size(), ClusterLog::kInOneMessage);
    all += e.size();
    for (auto& x : e) {
      minor += x.prio == CLOG_DEBUG;
      if (x.msg.find("left out") != std::string::npos) counted += std::stoul(x.msg.substr(7));
    }
  }
  EXPECT_EQ(all, ClusterLog::kKept + 1);
  EXPECT_EQ(minor, ClusterLog::kKeptMinor);
  EXPECT_EQ(counted + all - 1, 15000u);
  log.acked(~0ull);
  say(1);
  EXPECT_EQ(sent().size(), 1u);  // there is room again
}

// The clock of the reactor goes on, but messages of two cores can come with theirs swapped.
TEST_F(ClogTest, TimeOfAnotherCore) {
  say(100);
  now -= 5s;
  say(1);
  now += 5s;
  say(1);
  EXPECT_EQ(sent().size(), 101u);  // and the count
}

// Against a monitor that keeps what it gets, by key, over lost messages, answers and sessions.
TEST_F(ClogTest, MatchModel) {
  std::mt19937 rng(176);
  for (int round = 0; round < 50; ++round) {
    ClusterLog l(name(), 7, {});
    std::vector<uint64_t> got;
    std::set<uint64_t> had;
    uint64_t added = 0, answer = 0;
    auto deliver = [&](bool lost) {
      for (;;) {
        const auto e = l.take(now);
        if (e.empty()) return;
        if (lost) continue;
        for (auto& x : e) {
          if (x.msg.find("left out") != std::string::npos) ADD_FAILURE() << x.msg;
          if (had.insert(x.seq).second) got.push_back(x.seq);
          answer = x.seq;
        }
      }
    };
    bool lost = false;
    for (int step = 0; step < 300; ++step) {
      now += 1s;
      switch (rng() % 8) {
        case 0: lost = !lost; if (!lost) l.new_session(); break;
        case 1: case 2: if (!lost) l.acked(answer); break;
        case 3: case 4: deliver(lost); break;
        default: l.add(CLOG_ERROR, "x", false, now), ++added;
      }
    }
    l.new_session();
    deliver(false);
    EXPECT_EQ(got.size(), added);
    EXPECT_TRUE(std::is_sorted(got.begin(), got.end()));
  }
}

TEST_F(ClogTest, ManyThreads) {
  std::atomic<bool> stop = false;
  std::set<uint64_t> got;
  std::thread sender([&] {
    for (bool last = false; !last;) {
      last = stop;
      for (;;) {
        const auto e = log.take(now);
        if (e.empty()) break;
        for (auto& x : e) EXPECT_TRUE(got.insert(x.seq).second);
        log.acked(e.back().seq);
      }
    }
  });
  std::vector<std::thread> cores;
  for (int c = 0; c < 8; ++c)
    cores.emplace_back([&] {
      for (int i = 0; i < 2000; ++i) log.add(CLOG_ERROR, "x", true, now);
    });
  for (auto& t : cores) t.join();
  stop = true;
  sender.join();
  EXPECT_GE(got.size(), ClusterLog::kKept);
}

}  // namespace
