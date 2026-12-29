// What the OSD says in the cluster log (`ceph -w`, `ceph log last`). A core only leaves its
// message here; the monitor session's thread sends them (OsdShared::post_clog()). They are kept
// until the monitors have them: also from before there is a session, and over a lost one.
//
// Bounds, as damage can be in thousands of objects: how many are taken, at once and each second,
// and how many are kept. What is left out is counted, and the count is sent. Messages below a
// warning have a part of their own, so that they never take the place of an error.
#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/Clock.h"
#include "common/LogEntry.h"
#include "common/ostream_temp.h"
#include "rt/reactor.h"

namespace nvosd::osd {

class ClusterLog {
 public:
  using Time = rt::Clock::time_point;
  static constexpr double kAtOnce = 100, kEachSecond = 10;  // of each part
  static constexpr size_t kKept = 1000;                     // in all, the count too
  static constexpr size_t kKeptMinor = 200;                 // of these below a warning
  static constexpr size_t kForResults = 100;                // of these for results alone
  static constexpr size_t kUnacked = 50;                    // mon_log_max_summary
  static constexpr auto kAckWait = std::chrono::seconds(5);
  static constexpr size_t kInOneMessage = 500;
  static constexpr auto kCountEach = std::chrono::seconds(10);

  ClusterLog(EntityName name, int whoami, entity_addrvec_t addrs)
      : name_(std::move(name)), rank_(entity_name_t::OSD(whoami)), addrs_(std::move(addrs)) {}

  // On any thread. result: the outcome of a longer work, as the sum of a scrub. It is taken also
  // when the messages about each object were too many, and has room of its own in what is kept.
  void add(clog_type prio, std::string text, bool result, Time now) {
    std::lock_guard l(lock_);
    const bool minor = prio < CLOG_SEC;
    const bool room = result ? kept_.size() < kKept
                             : kept_.size() < kKept - kForResults && !(minor && kept_minor_ >= kKeptMinor);
    if (!room || !(result || part_[minor].take(now))) {
      ++left_out_;
      return;
    }
    push(prio, std::move(text));
  }
  // Those that were not sent in this session, for one message; empty: none now. No more than
  // kUnacked are on their way at once, but some more when no answer comes. all: at once, whatever
  // is on its way, and the count also if there was one just now.
  std::deque<LogEntry> take(Time now, bool all = false) {
    std::lock_guard l(lock_);
    if (left_out_ && kept_.size() < kKept && (all || (!count_ && (!counted_ || now - *counted_ >= kCountEach)))) {
      push(CLOG_WARN, "osd." + std::to_string(rank_.num()) + ": " + std::to_string(left_out_) +
                          " more messages were left out here; warnings and errors are in this OSD's own log");
      left_out_ = 0;
      counted_ = now;
      count_ = seq_;
    }
    size_t n = std::min(kept_.size() - sent_, kInOneMessage);
    if (!all) {
      if (sent_ >= kUnacked && now - taken_ < kAckWait) return {};
      n = std::min(n, sent_ < kUnacked ? kUnacked - sent_ : kUnacked);
    }
    if (!n) return {};
    const auto from = kept_.begin() + sent_;
    // It ends where an earlier one did: then an answer means the same messages, for whichever it is.
    if (const auto e = earlier_.lower_bound(from->seq); e != earlier_.end())
      n = std::min<size_t>(n, std::upper_bound(from, kept_.end(), e->first,
                                               [](uint64_t seq, const LogEntry& x) { return seq < x.seq; }) - from);
    std::deque<LogEntry> batch(from, from + n);
    sent_ += n;
    taken_ = now;
    batches_.emplace_back(batch.front().seq, batch.back().seq);
    return batch;
  }
  // Whether take() has something to give, now or once there are answers.
  bool waits() {
    std::lock_guard l(lock_);
    return kept_.size() > sent_ || left_out_;
  }
  // The monitors have the message that ended with this one. In this session all that was sent
  // before it came to them before it, too. But if a message from before the session ended there, the
  // answer may be to that one: MonClient keeps what it gets while it looks for a monitor.
  void acked(uint64_t seq) {
    {
      std::lock_guard l(lock_);
      if (auto e = earlier_.find(seq); e != earlier_.end()) {
        // There can be more answers to it, also in later sessions: neither it nor what was sent
        // again of it is forgotten.
        drop(e->second, seq, kept_.size());
      } else {
        drop(0, seq, sent_);
        std::erase_if(batches_, [&](auto& b) { return b.second <= seq; });
      }
      while (!earlier_.empty() && (kept_.empty() || earlier_.begin()->first < kept_.front().seq))
        earlier_.erase(earlier_.begin());
    }
    acked_.notify_all();
  }
  // Until the monitors have all that was sent; false: not by then.
  bool wait_acked(std::chrono::steady_clock::time_point until) {
    std::unique_lock l(lock_);
    return acked_.wait_until(l, until, [this] { return !sent_; });
  }
  // What was sent in the last one may be lost. (The monitors know it again if it was not, but only
  // the last 50 of the whole cluster: hence kUnacked. And they do not answer to what they know, so
  // it stays here until a later message is answered.) Before any answer of the new one.
  void new_session() {
    std::lock_guard l(lock_);
    for (auto& [first, last] : batches_) {
      auto& f = earlier_[last];
      f = std::max(f, first);
    }
    batches_.clear();
    sent_ = 0;
  }

 private:
  struct Part {
    double left = kAtOnce;
    Time since{};
    bool take(Time now) {
      if (now > since) left = std::min(kAtOnce, left + std::chrono::duration<double>(now - since).count() * kEachSecond);
      since = std::max(since, now);
      if (left < 1) return false;
      left -= 1;
      return true;
    }
  };
  // Those with first <= seq <= last among the first n that are kept.
  void drop(uint64_t first, uint64_t last, size_t n) {
    size_t at = 0, gone = 0;
    std::erase_if(kept_, [&](const LogEntry& e) {
      const size_t i = at++;
      if (i >= n || e.seq < first || e.seq > last) return false;
      kept_minor_ -= e.prio < CLOG_SEC;
      gone += i < sent_;
      if (e.seq == count_) count_ = 0;
      return true;
    });
    sent_ -= gone;
  }
  void push(clog_type prio, std::string text) {
    LogEntry e;
    e.name = name_;
    e.rank = rank_;
    e.addrs = addrs_;
    e.stamp = ceph_clock_now();
    e.seq = ++seq_;
    e.prio = prio;
    e.msg = std::move(text);
    e.channel = CLOG_CHANNEL_CLUSTER;
    kept_minor_ += prio < CLOG_SEC;
    kept_.push_back(std::move(e));
  }

  const EntityName name_;
  const entity_name_t rank_;
  const entity_addrvec_t addrs_;
  std::mutex lock_;  // held for a moment only, never while something is sent
  std::deque<LogEntry> kept_;
  size_t sent_ = 0;  // so many of them, from the first, in this session
  Time taken_{};     // the last ones
  std::vector<std::pair<uint64_t, uint64_t>> batches_;  // without an answer in this session: first, last
  std::map<uint64_t, uint64_t> earlier_;                // from before it: last, first
  std::condition_variable acked_;
  size_t kept_minor_ = 0;
  uint64_t seq_ = 0, left_out_ = 0;
  std::optional<Time> counted_;
  uint64_t count_ = 0;  // the last count, while it is kept: no other one then
  Part part_[2];
};

// For the get_clog_*() of a PG: to the cluster log, and warnings and errors to our own log.
struct ClogSink : OstreamTemp::OstreamTempSink {
  ClogSink(ClusterLog& log, bool result) : log(log), result(result) {}
  void do_log(clog_type prio, std::stringstream& ss) override {
    std::string text = ss.str();
    if (prio >= CLOG_WARN) std::cerr << "cluster log: " + text + "\n";
    log.add(prio, std::move(text), result, rt::Clock::now());
  }
  ClusterLog& log;
  const bool result;  // see ClusterLog::add()
};

}  // namespace nvosd::osd
