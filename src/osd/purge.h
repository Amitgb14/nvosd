// What is left of a deleted pool goes, also from a store that is full to the brim.
#pragma once

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

#include "common/hobject.h"
#include "osd/pg_commits.h"
#include "rt/task.h"
#include "store/store.h"

namespace nvosd::osd {

struct Purge {
  uint32_t most = kMaxRemovals;  // objects in one commit
  // Not even one could be removed: tried again after that.
  std::chrono::milliseconds pause = std::chrono::seconds(5);
  std::function<bool()> stopping;
  std::function<rt::Task<void>(std::chrono::milliseconds)> sleep;
  std::function<void(const std::string&)> say = [](const std::string&) {};
};

// Removes all objects from `begin` to before `end`, as many at once as there is room for:
// a removal takes some room in the store's index before it frees any. 0, or -errno; stopped: 0.
template <typename Store>
rt::Task<int> purge(Store& s, hobject_t begin, hobject_t end, Purge how, uint64_t* removed) {
  uint32_t limit = how.most;  // less after a commit that found no room all the same
  bool said = false;
  while (!how.stopping()) {
    const uint32_t batch = std::min(limit, removals_at_once(s, how.most));
    hobject_t next;
    const auto objs = co_await s.list(begin, end, batch, &next);
    if (objs.empty()) break;
    store::Txn t;
    for (auto& o : objs) t.remove(o);
    const int r = co_await s.commit(std::move(t));
    if (r == 0) {
      *removed += objs.size();
      limit = std::min<uint64_t>(how.most, uint64_t(limit) * 2);
      continue;
    }
    if (how.stopping()) break;
    if (r != -ENOSPC) co_return r;
    if (objs.size() > 1) {
      limit = objs.size() / 2;
      continue;
    }
    if (!said) how.say("no room to remove even one object: tried again until there is");
    said = true;
    limit = 1;
    co_await how.sleep(how.pause);
  }
  co_return 0;
}

}  // namespace nvosd::osd
