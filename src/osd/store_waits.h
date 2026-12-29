// What to say in the OSD's log about commits that waited for their store.
#pragma once
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>

#include "store/store.h"

namespace nvosd {

// A line when the commits waited for 100 ms and more in all since the last one,
// at most once a minute. Less than that is kept for a later line.
class StoreWaits {
 public:
  using Time = std::chrono::steady_clock::time_point;
  std::string report(const store::StoreStats& s, Time now) {
    const uint64_t room = s.room_wait_us - room_us_, log = s.log_wait_us - log_us_;
    if (room + log < 100000 || (said_ && now - at_ < std::chrono::minutes(1))) return {};
    char b[240];
    std::snprintf(b, sizeof b,
                  "commits waited for the store: %llu for free space, %llu ms; %llu for the log or the memory of the "
                  "index, %llu ms (%.0f%% full, last checkpoint %llu ms)",
                  (unsigned long long)(s.room_waits - room_n_), (unsigned long long)(room / 1000),
                  (unsigned long long)(s.log_waits + s.memory_waits - log_n_), (unsigned long long)(log / 1000),
                  s.fullness * 100, (unsigned long long)(s.last_ckpt_us / 1000));
    room_us_ = s.room_wait_us;
    log_us_ = s.log_wait_us;
    room_n_ = s.room_waits;
    log_n_ = s.log_waits + s.memory_waits;
    at_ = now;
    said_ = true;
    return b;
  }

 private:
  uint64_t room_us_ = 0, log_us_ = 0, room_n_ = 0, log_n_ = 0;
  Time at_{};
  bool said_ = false;
};

}  // namespace nvosd
