// When an OSD that is not up asks the monitors to mark it up (again). Apart
// from the OSD so that it can be tested by itself. Core 0.
//
// A new map that does not have us up is answered with a boot (osd.cc), but
// there may be no new map: when all OSDs died at once, nobody was left to
// report them, and the newest map, which we have, still has us up at our old
// address. A boot may also be lost with a monitor, or ignored (noup). So
// while we are not up we ask the monitors, now and then, for their newest
// epoch, and boot if we have that map, as ceph-osd does when it starts.
#pragma once

#include <chrono>
#include <cstdint>
#include <optional>

#include "rt/reactor.h"

namespace nvosd::osd {

class BootRetry {
 public:
  static constexpr std::chrono::seconds kEvery{5};

  struct State {
    bool up = false;       // the map has us up, where we are now
    bool leaving = false;  // shutting down: the map must not have us up again
    uint32_t have = 0;     // our newest map; 0: none
    bool may_boot = true;  // that map knows us, and does not say noup
  };
  enum class Next { kNothing, kGetMaps, kBoot };

  // Whether to ask for the newest epoch now. One question at a time: it is
  // answered, or fails with the monitor session, but that may take long.
  bool ask(const State& s, rt::Clock::time_point now) {
    if (s.up || s.leaving || asking_ || (last_ && now - *last_ < kEvery)) return false;
    asking_ = true;
    last_ = now;
    return true;
  }
  // The answer: the monitors' newest epoch, or none if the question failed.
  Next answered(const State& s, std::optional<uint64_t> newest) {
    asking_ = false;
    if (!newest || s.up || s.leaving) return Next::kNothing;
    if (s.have < *newest || !s.have) return Next::kGetMaps;
    return s.may_boot ? Next::kBoot : Next::kNothing;
  }
  // A boot was sent, for whatever reason: give it time.
  void sent(rt::Clock::time_point now) { last_ = now; }

 private:
  bool asking_ = false;
  std::optional<rt::Clock::time_point> last_;  // question or boot
};

}  // namespace nvosd::osd
