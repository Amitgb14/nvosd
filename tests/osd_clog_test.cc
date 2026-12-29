// The OSD's messages for the cluster log (osd/cluster_log.h): what is kept, sent, sent again and
// left out.
#include <gtest/gtest.h>

#include <map>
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
  // All that waits, with an answer to each.
  std::vector<std::string> drained() {
    std::vector<std::string> v;
    for (;;) {
      const auto t = sent();
      if (t.empty()) return v;
      v.insert(v.end(), t.begin(), t.end());
      log.acked(last);
    }
  }
  static size_t left_out(const std::string& t) { return t.find("left out") == std::string::npos ? 0 : std::stoul(t.substr(7)); }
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
  auto again = log.take(now);
  for (auto& e : log.take(now)) again.push_back(e);
  ASSERT_EQ(again.size(), 2u);
  EXPECT_EQ(again[0].seq, first[2].seq);
  EXPECT_EQ(again[0].stamp, first[2].stamp);
  EXPECT_EQ(again[1].msg, "m3");
  log.acked(first[0].seq);  // an old one
  log.acked(again[0].seq);  // (they ended two messages in the last session, and do so again)
  log.acked(again[1].seq);
  log.new_session();
  EXPECT_EQ(sent(), Texts());
}

// MonClient keeps what it gets while it looks for a monitor, and sends that first in the next
// session: its answer says nothing of the messages before it, which were lost with the last one.
TEST_F(ClogTest, DeliveredFirstInTheNextSession) {
  say(5);
  EXPECT_EQ(sent().size(), 5u);  // lost
  say(1);
  EXPECT_EQ(sent(), Texts({"m5"}));  // waits in MonClient
  log.new_session();
  log.acked(last);
  EXPECT_EQ(sent(), Texts({"m0", "m1", "m2", "m3", "m4"}));
  log.acked(last);
  log.new_session();
  EXPECT_EQ(sent(), Texts());
}
// The same, but all was sent again before that answer came: it is still not one for them.
TEST_F(ClogTest, AnswerToTheEarlierOne) {
  say(5);
  sent();
  say(1);
  sent();
  const uint64_t early = last;
  log.new_session();
  Texts again;
  for (Texts t; !(t = sent()).empty();) again.insert(again.end(), t.begin(), t.end());
  EXPECT_EQ(again, Texts({"m0", "m1", "m2", "m3", "m4", "m5"}));
  log.acked(early);
  log.new_session();  // before the monitors had the others
  EXPECT_EQ(sent(), Texts({"m0", "m1", "m2", "m3", "m4"}));
}
// And a second answer to it, in the session after that: MonClient had the copy that was sent again,
// and the monitors had forgotten the first.
TEST_F(ClogTest, TwoAnswersToTheEarlierOne) {
  auto both = [&] {
    EXPECT_EQ(sent().size(), 50u);
    now += 10s;
    EXPECT_EQ(sent().size(), 50u);
    now += 10s;
  };
  say(100);
  both();
  const uint64_t end = last;
  log.new_session();
  both();
  log.acked(end);
  log.new_session();
  EXPECT_EQ(sent().size(), 50u);  // the first half
  log.acked(end);
  log.new_session();
  EXPECT_EQ(sent().size(), 50u);  // still not answered
  log.acked(last);
  EXPECT_FALSE(log.waits());
  log.new_session();
  EXPECT_EQ(sent(), Texts());
}
// An answer to what was sent in this session is one for all that was sent in it before.
TEST_F(ClogTest, AnswersThatDoNotCome) {
  say(3);
  sent();
  say(2);
  sent();
  log.acked(last);
  log.new_session();
  EXPECT_EQ(sent(), Texts());
}

// Thousands of damaged objects: some are named, the others counted, and the sum is there.
TEST_F(ClogTest, TooMany) {
  say(5000);
  log.add(CLOG_ERROR, "1.0 deep-scrub 5000 errors", true, now);
  auto s = drained();
  ASSERT_EQ(s.size(), 102u);
  EXPECT_EQ(s[99], "m99");
  EXPECT_EQ(s[100], "1.0 deep-scrub 5000 errors");
  EXPECT_EQ(s[101], "osd.7: 4900 more messages were left out here; warnings and errors are in this OSD's own log");
  // Ten each second, and the count every ten seconds.
  int named = 0, counts = 0;
  for (int i = 0; i < 30; ++i) {
    now += 1s;
    say(1000);
    for (auto& t : drained()) (left_out(t) ? counts : named)++;
  }
  EXPECT_EQ(named, 300);
  EXPECT_EQ(counts, 3);
  now += 1h;  // no more than at once
  say(1000);
  EXPECT_EQ(drained().size(), 101u);
}

// Many small messages do not take the place of an error, nor of its count.
TEST_F(ClogTest, ErrorsHaveTheirOwnPart) {
  say(300, CLOG_DEBUG);
  say(50, CLOG_INFO);
  say(2, CLOG_ERROR);
  say(1, CLOG_WARN);
  auto s = drained();
  ASSERT_EQ(s.size(), 104u);
  EXPECT_EQ(s[100], "m350");
  EXPECT_EQ(s[102], "m352");
}

// No monitors for hours: what is kept has a bound, with the counts too, and small ones have a
// smaller one. The outcome of a longer work finds room when the others do not.
TEST_F(ClogTest, NoMonitors) {
  for (int i = 0; i < 20000; ++i) {
    now += 1s;
    say(1, CLOG_DEBUG);
    if (i >= 5000) say(1);
    sent();  // to nobody
  }
  for (int i = 0; i < 50; ++i) say(1, i % 2 ? CLOG_ERROR : CLOG_INFO, true);
  log.new_session();
  size_t all = 0, minor = 0, counted = 0, results = 0;
  for (;;) {
    const auto e = log.take(now);
    if (e.empty()) break;
    for (auto& x : e) {
      if (const size_t n = left_out(x.msg)) {
        counted += n;
        continue;
      }
      ++all;
      minor += x.prio == CLOG_DEBUG;
      results += std::stoul(x.msg.substr(1)) >= 35000;
    }
    log.acked(e.back().seq);
    now += 1s;
  }
  EXPECT_LE(all, 1000u);
  EXPECT_GE(all, 900u);
  EXPECT_EQ(minor, ClusterLog::kKeptMinor);
  EXPECT_EQ(results, 50u);
  now += 1min;
  for (auto& t : drained()) counted += left_out(t);
  EXPECT_EQ(counted + all, 35050u);
  say(1);
  EXPECT_EQ(sent().size(), 1u);  // there is room again
}

// More results than there is room for: the bound holds, with the count.
TEST_F(ClogTest, NoMonitorsAndManyResults) {
  for (int i = 0; i < 3000; ++i) {
    now += 1min;
    say(1, CLOG_ERROR, true);
    sent();
  }
  log.new_session();
  size_t all = 0;
  for (;;) {
    const auto e = log.take(now);  // the clock stands still: no other count comes meanwhile
    if (e.empty()) break;
    all += e.size();
    log.acked(e.back().seq);
  }
  EXPECT_LE(all, 1001u);
}

// The clock of the reactor goes on, but messages of two cores can come with theirs swapped.
TEST_F(ClogTest, TimeOfAnotherCore) {
  say(100);
  now -= 5s;
  say(1);
  now += 5s;
  say(1);
  EXPECT_EQ(drained().size(), 101u);  // and the count
}

// The monitors as Ceph's LogMonitor, and the way there as Ceph's MonClient. They remember the last
// 50 keys, and answer with the last of a message if anything in it was new to them, else not at all.
struct Monitors {
  using Batch = std::deque<LogEntry>;
  bool connected = false, told = false;  // told: that there is a session (ms_handle_connect)
  std::deque<Batch> hunting, wire;       // what waits for a session, and what is on its way
  std::deque<uint64_t> answers;
  std::deque<uint64_t> recent;
  std::map<uint64_t, int> logged;

  void send(Batch b) { (connected ? wire : hunting).push_back(std::move(b)); }
  void lose() {
    wire.clear();
    answers.clear();
    connected = told = false;
  }
  void connect() {
    connected = true;
    wire = std::exchange(hunting, {});
  }
  void handle() {
    if (wire.empty()) return;
    bool any = false;
    for (auto& e : wire.front()) {
      if (std::count(recent.begin(), recent.end(), e.seq)) continue;
      any = true;
      ++logged[e.seq];
      recent.push_back(e.seq);
      if (recent.size() > 50) recent.pop_front();
    }
    if (any) answers.push_back(wire.front().back().seq);
    wire.pop_front();
  }
  void answer(ClusterLog& l) {
    if (!told || answers.empty()) return;
    l.acked(answers.front());
    answers.pop_front();
  }
};

// Over lost messages, answers and sessions: each is in the cluster log.
TEST_F(ClogTest, MatchModel) {
  std::mt19937 rng(176);
  size_t again = 0, all = 0;
  for (int round = 0; round < 300; ++round) {
    ClusterLog l(name(), 7, {});
    Monitors m;
    uint64_t added = 0;
    auto tick = [&] {
      for (;;) {
        auto e = l.take(now);
        if (e.empty()) return;
        for (auto& x : e) EXPECT_EQ(x.msg, "x");
        m.send(std::move(e));
      }
    };
    auto event = [&] {
      if (m.connected && !m.told) l.new_session(), m.told = true;
    };
    for (int step = 0; step < 400; ++step) {
      now += 300ms;
      switch (rng() % 16) {
        case 0: if (m.connected) m.lose(); break;
        case 1: case 2: if (!m.connected) m.connect(); break;
        case 3: if (!m.connected && rng() % 4 == 0) m.hunting.clear(); break;  // tries another monitor
        case 4: case 5: event(); break;
        case 6: case 7: case 8: m.handle(); break;
        case 9: case 10: m.answer(l); break;
        case 11: case 12: case 13: tick(); break;
        default: l.add(CLOG_ERROR, "x", false, now), ++added;
      }
    }
    if (!m.connected) m.connect();
    event();
    for (int i = 0; i < 100; ++i) {
      now += 1s;
      tick();
      while (!m.wire.empty()) m.handle();
      while (!m.answers.empty()) m.answer(l);
    }
    EXPECT_EQ(m.logged.size(), added) << "round " << round;
    all += added;
    for (auto& [seq, n] : m.logged) again += n > 1;
  }
  EXPECT_LT(again, all / 50);  // (a session is lost every five seconds here)
}

// A session ends with the answer to many: they are sent again, and are not in the cluster log twice.
TEST_F(ClogTest, NotTwice) {
  Monitors m;
  m.connected = m.told = true;
  auto tick = [&] {
    for (;;) {
      auto e = log.take(now);
      if (e.empty()) return;
      m.send(std::move(e));
    }
  };
  say(100);
  tick();
  while (!m.wire.empty()) m.handle();
  m.lose();
  m.connect();
  m.told = true;
  log.new_session();
  for (int i = 0; i < 20; ++i) {
    now += 1s;
    tick();
    while (!m.wire.empty()) m.handle();
    while (!m.answers.empty()) m.answer(log);
  }
  EXPECT_EQ(m.logged.size(), 100u);
  for (auto& [seq, n] : m.logged) EXPECT_EQ(n, 1) << seq;
}

// At the end: all at once, with the count although there was one just now, and it waits for the answer.
TEST_F(ClogTest, TheEnd) {
  say(300);
  EXPECT_EQ(drained().size(), 101u);
  EXPECT_TRUE(log.wait_acked(std::chrono::steady_clock::now()));
  say(400, CLOG_DEBUG);
  EXPECT_TRUE(log.waits());
  auto e = log.take(now, true);
  ASSERT_EQ(e.size(), 101u);
  EXPECT_EQ(left_out(e.back().msg), 300u);
  EXPECT_FALSE(log.waits());
  EXPECT_FALSE(log.wait_acked(std::chrono::steady_clock::now() + 20ms));
  std::thread answer([&] {
    std::this_thread::sleep_for(20ms);
    log.acked(e.back().seq);
  });
  EXPECT_TRUE(log.wait_acked(std::chrono::steady_clock::now() + 60s));
  answer.join();
}

// No answer: no more than 50 go out at once, and some more after a while.
TEST_F(ClogTest, NoAnswers) {
  say(100);
  EXPECT_EQ(sent().size(), 50u);
  EXPECT_EQ(sent().size(), 0u);
  now += 1s;
  EXPECT_EQ(sent().size(), 0u);
  now += 10s;
  EXPECT_EQ(sent().size(), 50u);
  EXPECT_EQ(sent().size(), 0u);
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
