// Which OSD to pull a missing object from (recovery.cc), apart from the PG
// so that it can be tested by itself.
#pragma once

#include <set>

#include "osd/osd_types.h"
#include "rt/task.h"

namespace nvosd::osd {

enum class PullResult {
  kGot,
  kNoCopy,     // asked: that OSD does not have the object, or cannot read it;
               // pull_from_any: no OSD is left to ask
  kCancelled,  // the PG changed: stop, and touch nothing
};

// Ask the OSDs that should have an object, one after another, until one
// sends it.
//   sources()  a set of pg_shard_t, looked at again before each question:
//              it may change while we wait
//   ask(s)     Task<PullResult>: pull from s
//   drop(s)    s has no copy: sources() must not name it from now on, so that
//              the object is unfound once nobody is left
template <typename Sources, typename Ask, typename Drop>
rt::Task<PullResult> pull_from_any(pg_shard_t self, Sources sources, Ask ask, Drop drop) {
  std::set<pg_shard_t> asked;  // never one twice, whatever sources() says
  for (;;) {
    pg_shard_t from;
    bool found = false;
    for (const pg_shard_t& s : sources()) {
      if (s == self || asked.count(s)) continue;
      from = s;
      found = true;
      break;
    }
    if (!found) co_return PullResult::kNoCopy;
    asked.insert(from);
    const PullResult r = co_await ask(from);
    if (r != PullResult::kNoCopy) co_return r;
    drop(from);
  }
}

}  // namespace nvosd::osd
