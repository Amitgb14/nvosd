// Which PG of a core is scrubbed next: what somebody asked for, repairs first, then the
// periodic scrub that is due for longest.
#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>

#include "include/utime.h"
#include "osd/map_flags.h"

namespace nvosd::osd {

// One kind of periodic scrub of a PG.
struct ScrubDue {
  utime_t last;
  double interval;
  bool due(utime_t now) const { return double(now - last) > interval; }
  // For how many seconds. A stamp in the future (a clock was set back) is due, too, as
  // utime_t wraps around, and a scrub puts it right; but it says nothing about how long.
  double late(utime_t now) const { return last > now ? 0 : double(now - last) - interval; }
};

struct ScrubTurn {
  bool deep = false, repair = false;
  uint64_t asked = 0;  // the request's number, in the order they came; 0: a periodic one
  double late = 0;     // a periodic one: for how many seconds it has waited

  bool before(const ScrubTurn& o) const {
    if (repair != o.repair) return repair;  // (only requests are repairs)
    if (!asked != !o.asked) return asked;
    return asked ? asked < o.asked : late > o.late;
  }
};

// The periodic scrub that a PG waits for, if any. tried: when one began that was given up, or
// zero. It is still due since long ago, but waits from then on: else it would be next each time.
inline std::optional<ScrubTurn> periodic_turn(uint32_t map, uint64_t pool, ScrubDue deep, ScrubDue shallow,
                                              utime_t tried, utime_t now) {
  const bool d = deep.due(now), s = shallow.due(now);
  const auto kind = scrub_to_start(map, pool, d, s);
  if (!kind) return std::nullopt;
  double late = 0;
  if (d && may_scrub(map, pool, true)) late = std::max(late, deep.late(now));
  if (s && may_scrub(map, pool, false)) late = std::max(late, shallow.late(now));
  return ScrubTurn{.deep = *kind, .late = std::min(late, ScrubDue{tried, 0}.late(now))};
}

}  // namespace nvosd::osd
