// For tests: a device that does not answer, or answers late. For all reactors of
// the process, set and changed from any thread.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

#include "rt/io_sign.h"

namespace nvosd::rt {

class IoFaults {
 public:
  struct Fault {
    enum What : uint8_t {
      kHold,        // the disk never gets it
      kHoldAnswer,  // it is done, but nobody is told
      kDelay,       // the answer comes `delay` late
    } what = kHold;
    int64_t times = -1;  // for so many I/Os; -1: all
    std::chrono::milliseconds delay{0};
    uint64_t gen = 0;
  };

  void set(IoKind k, Fault f) {
    std::lock_guard l(lock_);
    f.gen = ++gen_[int(k)];
    faults_[int(k)] = f;
    any_ = true;
  }
  // Those held go on.
  void clear() {
    std::lock_guard l(lock_);
    for (int k = 0; k < kKinds; ++k) {
      faults_[k].reset();
      ++gen_[k];
    }
    any_ = false;
  }
  std::optional<Fault> take(IoKind k) {
    if (!any_.load(std::memory_order_relaxed)) return std::nullopt;
    std::lock_guard l(lock_);
    auto& f = faults_[int(k)];
    if (!f || f->times == 0) return std::nullopt;
    if (f->times > 0) --f->times;
    ++taken_;
    return f;
  }
  bool over(IoKind k, uint64_t gen) const {
    std::lock_guard l(lock_);
    return gen_[int(k)] != gen;
  }
  uint64_t taken() const {
    std::lock_guard l(lock_);
    return taken_;
  }
  // Lines of "read|write|flush|submit|all hold|hold-answer|delay=MS [TIMES]", instead of
  // what was set; none: no faults. submit: the call that hands over I/O; not in all. False, and nothing is changed: not understood.
  bool parse(const std::string& text);

 private:
  static constexpr int kKinds = 4;  // IoKind
  mutable std::mutex lock_;
  std::atomic<bool> any_{false};
  std::optional<Fault> faults_[kKinds];
  uint64_t gen_[kKinds] = {}, taken_ = 0;
};
inline IoFaults g_io_faults;

}  // namespace nvosd::rt
