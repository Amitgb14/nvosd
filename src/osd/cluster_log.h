// What the OSD says in the cluster log (`ceph -w`, `ceph log last`). A core only leaves its
// message here; core 0 sends them once a second (OsdShared::send_clog()). They are kept until the
// monitors have them: also from before there is a session, and over a lost one.
//
// Bounds, as damage can be in thousands of objects: how many are taken, at once and each second,
// and how many are kept. What is left out is counted, and the count is sent. Messages below a
// warning have a part of their own, so that they never take the place of an error.
#pragma once

#include <algorithm>
#include <cstdint>
#include <deque>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>

#include "common/Clock.h"
#include "common/LogEntry.h"
#include "common/ostream_temp.h"
#include "rt/reactor.h"

namespace nvosd::osd {

class ClusterLog {
 public:
  using Time = rt::Clock::time_point;
  static constexpr double kAtOnce = 100, kEachSecond = 10;  // of each part
  static constexpr size_t kKept = 1000, kKeptMinor = 200;   // in all; of these below a warning
  static constexpr size_t kInOneMessage = 500;
  static constexpr auto kCountEach = std::chrono::seconds(10);

  ClusterLog(EntityName name, int whoami, entity_addrvec_t addrs)
      : name_(std::move(name)), rank_(entity_name_t::OSD(whoami)), addrs_(std::move(addrs)) {}

  // On any thread. result: the outcome of a longer work, as the sum of a scrub; it is taken also
  // when the messages about each object were too many.
  void add(clog_type prio, std::string text, bool result, Time now) {
    std::lock_guard l(lock_);
    const bool minor = prio < CLOG_SEC;
    if (kept_.size() >= kKept || (minor && kept_minor_ >= kKeptMinor) || !(part_[minor].take(now) || result)) {
      ++left_out_;
      return;
    }
    push(prio, std::move(text));
  }
  // Those that were not sent in this session, for one message; empty: none.
  std::deque<LogEntry> take(Time now) {
    std::lock_guard l(lock_);
    if (left_out_ && (!counted_ || now - *counted_ >= kCountEach)) {
      push(CLOG_WARN, "osd." + std::to_string(rank_.num()) + ": " + std::to_string(left_out_) +
                          " more messages were left out here; warnings and errors are in this OSD's own log");
      left_out_ = 0;
      counted_ = now;
    }
    const size_t n = std::min(kept_.size() - sent_, kInOneMessage);
    const auto from = kept_.begin() + sent_;
    sent_ += n;
    return {from, from + n};
  }
  // The monitors have all up to this one.
  void acked(uint64_t seq) {
    std::lock_guard l(lock_);
    while (!kept_.empty() && kept_.front().seq <= seq) {
      kept_minor_ -= kept_.front().prio < CLOG_SEC;
      kept_.pop_front();
      if (sent_) --sent_;
    }
  }
  // What was sent in the last one may be lost. (The monitors know those that they have.)
  void new_session() {
    std::lock_guard l(lock_);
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
  size_t kept_minor_ = 0;
  uint64_t seq_ = 0, left_out_ = 0;
  std::optional<Time> counted_;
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
