// Which OSD to pull a missing object from, and when to try again
// (recovery.cc), apart from the PG so that it can be tested by itself.
#pragma once

#include <climits>
#include <set>
#include <utility>

#include "osd/osd_types.h"
#include "rt/task.h"

namespace nvosd::osd {

enum class PullResult {
  kGot,
  kNoCopy,     // asked: that OSD does not have the object; pull_from_any: no OSD
               // that should have it is left
  kNotStored,  // it sent the object, but we cannot store it: no use to ask others
  kReadError,  // that OSD has it but could not read it (now); pull_from_any:
               // so it was with every OSD that has it
  kCancelled,  // the PG changed: stop, and touch nothing
};

// Ask the OSDs that should have an object, one after another, until one
// sends it.
//   sources()  a set of pg_shard_t, looked at again before each question:
//              it may change while we wait
//   ask(s)     Task<PullResult>: pull from s
//   drop(s)    s has no copy: sources() must not name it from now on, so that
//              the object is unfound once nobody is left
// One that could not read its copy (kReadError) is not dropped: the error may pass. It is
// worth asking again, later. (Ceph drops it too. We do for the older copy of an object
// that is given up: else it would never be unfound again.)
template <typename Sources, typename Ask, typename Drop>
rt::Task<PullResult> pull_from_any(pg_shard_t self, Sources sources, Ask ask, Drop drop) {
  std::set<pg_shard_t> asked;  // never one twice, whatever sources() says
  bool read_error = false;
  for (;;) {
    pg_shard_t from;
    bool found = false;
    for (const pg_shard_t& s : sources()) {
      if (s == self || asked.count(s)) continue;
      from = s;
      found = true;
      break;
    }
    if (!found) co_return read_error ? PullResult::kReadError : PullResult::kNoCopy;
    asked.insert(from);
    const PullResult r = co_await ask(from);
    if (r == PullResult::kReadError) {
      read_error = true;
      continue;
    }
    if (r != PullResult::kNoCopy) co_return r;
    drop(from);
  }
}

// Which objects could not be read, on which OSD: to log each once, as recovery
// comes back to it every 30 s, and again only if it was good meanwhile.
class ReadErrors {
 public:
  bool is_new(const hobject_t& o, int osd) { return seen_.emplace(o, osd).second; }
  void repaired(const hobject_t& o, int osd) { seen_.erase({o, osd}); }
  // An object with its clones, on every OSD.
  void recovered(const hobject_t& head) {
    hobject_t first = head, last = head;
    first.snap = 0;
    last.snap = CEPH_NOSNAP;
    seen_.erase(seen_.lower_bound({first, INT_MIN}), seen_.upper_bound({last, INT_MAX}));
  }
  void clear() { seen_.clear(); }

 private:
  std::set<std::pair<hobject_t, int>> seen_;
};

// Recover objects, round after round, until none is left that could be.
//   todo()    those missing somewhere, without the unfound ones
//   round(v)  Task<size_t>: try each of v; how many were recovered
//   pause()   Task<void>: before a round when the last one got nowhere
//   live()    false: the PG changed, stop and touch nothing
// False if stopped.
template <typename Todo, typename Round, typename Pause, typename Live>
rt::Task<bool> recover_in_rounds(Todo todo, Round round, Pause pause, Live live) {
  for (;;) {
    const auto objects = todo();
    if (objects.empty()) co_return true;
    const size_t recovered = co_await round(objects);
    if (!live()) co_return false;
    if (recovered || todo().empty()) continue;  // (the rest turned out unfound)
    co_await pause();
    if (!live()) co_return false;
  }
}

}  // namespace nvosd::osd
