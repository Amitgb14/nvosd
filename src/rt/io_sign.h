// What a reactor shows of its I/O and of itself, for a thread that watches it
// (osd/health.h): the core cannot do that, it may be stuck in the kernel. Written
// by the reactor's thread only, relaxed: values that belong together may be from
// two moments. Who reads `loops` and `asleep` first (acquire) sees the rest as of then
// or later.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace nvosd::rt {

enum class IoKind : uint8_t { kRead, kWrite, kFlush, kSubmit };
inline const char* name(IoKind k) {
  switch (k) {
    case IoKind::kRead: return "read";
    case IoKind::kWrite: return "write";
    case IoKind::kFlush: return "flush";
    case IoKind::kSubmit: return "submission of I/O";
  }
  return "?";
}

// Times are of the steady clock, in ns; 0: none.
struct IoSign {
  static int64_t ns(std::chrono::steady_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
  }
  // The oldest I/O that has no answer yet.
  struct Oldest {
    std::atomic<int64_t> sent{0};  // (not before the kernel had it)
    std::atomic<uint64_t> off{0}, len{0};
    std::atomic<IoKind> kind{IoKind::kRead};
  };
  Oldest io, flush;  // reads and writes; flushes
  std::atomic<int64_t> last_answer{0};    // when an I/O was answered last
  // Of those answered, the last to be sent: when that began (not after the kernel had it).
  std::atomic<int64_t> newest_answered{0};
  // In a call that waits for the disk, since then.
  std::atomic<int64_t> blocked{0};
  std::atomic<IoKind> blocked_kind{IoKind::kSubmit};
  std::atomic<uint64_t> loops{0};  // passes of run() begun; each ends with a look for answers
  std::atomic<bool> asleep{true};  // waits for events, or is not in run()
};

}  // namespace nvosd::rt
