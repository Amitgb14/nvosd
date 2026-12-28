// Whether the OSD's disk still answers, and its cores still run (#144). As
// ceph-osd with its op threads: after osd_op_thread_timeout the OSD answers no
// heartbeats, so the others report it, and does not boot; after
// osd_op_thread_suicide_timeout it ends. Unlike there, each I/O counts, also
// writes and flushes, which no thread waits for.
//
// A device is slow, not hung, as long as it answers: the age of an I/O says little,
// a full queue of large ones takes long. It hangs if for its oldest I/O
//   - nothing at all was answered for the time: silence, or
//   - one that was sent that much later was answered: it was overtaken, so this
//     one is lost. A flush may take long while writes go on: 4 times as much.
// A call that waits for the disk counts as an I/O: the same two. A lost I/O meets one
// of them, whether others follow it or not.
//
// A healthy OSD must never end itself. So an I/O counts as without an answer only up
// to the time when its core is known to have looked for answers: at that time the disk
// had really given none. What is not known (a busy core, a late look) counts for the disk.
#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "rt/io_sign.h"

namespace nvosd::osd {

// The rule, without a clock or threads of its own. Times in ns.
class HungRule {
 public:
  // A core's IoSign, as read at one moment.
  struct Core {
    struct Io {
      int64_t sent = 0;  // 0: none under way
      rt::IoKind kind = rt::IoKind::kRead;
      uint64_t off = 0, len = 0;
    };
    Io io, flush;
    int64_t last_answer = 0, newest_answered = 0;
    int64_t blocked = 0;
    rt::IoKind blocked_kind = rt::IoKind::kSubmit;
    uint64_t loops = 0;
    bool asleep = false;
    static Core read(const rt::IoSign& s);
  };
  struct Hung {
    enum Why { kSilence, kOvertaken, kBlocked, kCore } why;
    unsigned core;
    Core::Io io;  // not for kCore
    int64_t age;
    std::string text() const;
  };

  // Looks at the cores, `now`. Of times before a gap between two looks longer than
  // late_after nothing is known: we may have been stopped, and answers wait.
  // cores_too: a core that stands still counts as well, from when that begins.
  void look(int64_t now, std::vector<Core> cores, int64_t late_after, bool cores_too);
  // Does something hang, for `limit` or longer? A flush that was overtaken may
  // take flush_limit.
  std::optional<Hung> hung(int64_t limit, int64_t flush_limit) const;
  // When the last sent of all I/O that was answered was sent.
  int64_t newest_answered() const;

 private:
  int64_t now_ = 0, since_ = 0;  // since_: nothing older counts
  bool cores_too_ = false;
  std::vector<Core> cores_;
  struct Seen {
    int64_t moved;  // when it was last seen to run, or to wait for the disk
    // It has looked for answers at `taken` or later. A pass of its loop does that at
    // its end, so two must begin after a time to be sure: `loops` is what it had at
    // `mark`.
    int64_t taken, mark;
    uint64_t loops;
  };
  std::vector<Seen> seen_;
};

// What follows from it.
class Health {
 public:
  enum class Change { kNone, kUnhealthy, kHealthy, kEnd };
  struct Limits {
    int64_t unhealthy = 0, end = 0;  // ns; 0: off
    // As Ceph's options say it, in seconds. Below 0: off.
    static Limits seconds(int64_t t, int64_t suicide) {
      constexpr int64_t kMax = 1'000'000'000;  // (30 years; no overflow in ns, nor of 4 times it)
      auto ns = [=](int64_t s) { return std::clamp<int64_t>(s, 0, kMax) * 1'000'000'000; };
      return {ns(t), ns(suicide)};
    }
    bool off() const { return !unhealthy && !end; }
    int64_t flush() const {  // unhealthy, for a flush that was overtaken
      return end ? std::max(unhealthy, std::min(4 * unhealthy, end)) : 4 * unhealthy;
    }
    // How often to look: a fifth of the shorter one, at most each second.
    int64_t every() const {
      int64_t n = 5'000'000'000;
      if (unhealthy) n = std::min(n, unhealthy);
      if (end) n = std::min(n, end);
      return n / 5;
    }
    int64_t late() const {
      const int64_t least = !end || (unhealthy && unhealthy < end) ? unhealthy : end;
      return std::max(2 * every() + every() / 2, least / 3);
    }
  };

  Change look(int64_t now, std::vector<HungRule::Core> cores, const Limits& l, bool cores_too);
  bool healthy() const { return healthy_; }
  // Once unhealthy, only after the device has answered for as long again: one
  // that hangs now and then must not take the OSD up and down all the time. That
  // takes an answer to an I/O sent when that time was over: no hang seen is not
  // enough, it may have just begun. So something has to ask the disk (Osd::boot_loop).
  // A longer time that is set meanwhile does not make this one longer.
  bool may_boot() const { return may_boot_; }
  uint64_t times() const { return times_; }  // unhealthy, since the start
  const HungRule::Hung& why() const { return why_; }  // the last one
  int64_t lasted() const { return lasted_; }  // the last time, once healthy again

 private:
  HungRule rule_;
  bool healthy_ = true, may_boot_ = true, ended_ = false;
  uint64_t times_ = 0;
  int64_t since_ = 0, lasted_ = 0, good_since_ = 0;
  int64_t wait_ = 0;  // Limits::unhealthy when it became that
  HungRule::Hung why_{};
};

// The thread that looks.
class HealthWatch {
 public:
  struct Env {
    std::function<Health::Limits()> limits;  // asked before each look
    std::function<void(const std::string&, bool bad)> tell;  // must not wait: no looks meanwhile
    std::function<void(const std::string&)> end;  // of the process
  };
  // Of an OSD that has nobody else to tell than its log (`fd`), and ends by itself.
  static Env alone(const std::string& who, std::function<Health::Limits()> limits, int fd = 2);
  static constexpr const char* kStopping = ": stopping, after osd_op_thread_suicide_timeout";

  // The signs live longer than this.
  HealthWatch(std::vector<const rt::IoSign*> cores, Env env);
  ~HealthWatch() { stop(); }
  HealthWatch(const HealthWatch&) = delete;

  // Do cores that stand still count? Not while the OSD starts or stops: opening a
  // store may keep one busy for as long as it takes. I/O always counts.
  void cores_count(bool on) { cores_count_ = on; }
  // For any thread.
  bool healthy() const { return healthy_.load(std::memory_order_relaxed); }
  bool may_boot() const { return may_boot_.load(std::memory_order_relaxed); }
  uint64_t times() const { return times_.load(std::memory_order_relaxed); }
  void stop();

 private:
  void run();

  const std::vector<const rt::IoSign*> cores_;
  const Env env_;
  std::atomic<bool> cores_count_{false}, healthy_{true}, may_boot_{true};
  std::atomic<uint64_t> times_{0};
  std::mutex lock_;
  std::condition_variable wake_;
  bool stopping_ = false;
  std::thread thread_;
};

// Writes a line to `fd` (the log) from a thread of its own, and waits for that `max` at
// most: the log may be on the disk that hangs, or a pipe that nobody empties. False: not
// written yet. Lines that come while one is stuck follow it, in order.
bool say(const std::string& line, std::chrono::milliseconds max = std::chrono::seconds(1), int fd = 2);

// The end of an OSD that hangs. First what others wait for (mark_down, bounded by
// itself), then the reason, then an abort as others of Ceph, with its report. Whatever
// any of them does, the process ends after `max`.
[[noreturn]] void end_hung(const std::function<void()>& mark_down, const std::string& why,
                           std::chrono::milliseconds max = std::chrono::seconds(10), int fd = 2);

}  // namespace nvosd::osd
