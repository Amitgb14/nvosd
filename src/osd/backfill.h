// The order of a backfill: batch after batch, and again what the target could
// not take (recovery.cc), apart from the PG so that it can be tested by itself.
#pragma once

#include <cstddef>
#include <iterator>
#include <optional>
#include <utility>
#include <vector>

#include "rt/task.h"

namespace nvosd::osd {

template <typename Item>
struct BackfillBatch {
  std::vector<Item> items;
  bool last = false;
};

// With so many objects left behind, no more batches: they are in memory.
inline constexpr size_t kMaxBehind = 1024;

// An object that cannot be read here, or stored there, does not hold up the
// others: it is left behind, and tried again now and then. Until none is, the
// target must not be taken for complete, not even up to the last batch.
//   next()      Task<optional<BackfillBatch<Item>>>: the next batch; none: stop
//   push(v)     Task<vector<Item>>: put them on the target; those that failed
//   progress()  the target has everything through the last batch
//   due()       between two batches: whether to try those left behind now
//   pause()     Task<void>: before they are tried when nothing else is to do
//   live()      false: the PG changed, stop and touch nothing
// True when the target has everything, false if stopped.
template <typename Item, typename Next, typename Push, typename Progress, typename Due,
          typename Pause, typename Live>
rt::Task<bool> backfill_in_batches(Next next, Push push, Progress progress, Due due, Pause pause,
                                   Live live, size_t max_behind = kMaxBehind) {
  std::vector<Item> behind;
  for (bool last = false; !last;) {
    std::optional<BackfillBatch<Item>> batch = co_await next();
    if (!batch || !live()) co_return false;
    last = batch->last;
    std::vector<Item> failed = co_await push(std::move(batch->items));
    if (!live()) co_return false;
    if (!behind.empty() && due()) {
      behind = co_await push(std::exchange(behind, {}));
      if (!live()) co_return false;
    }
    behind.insert(behind.end(), std::make_move_iterator(failed.begin()),
                  std::make_move_iterator(failed.end()));
    while (!behind.empty() && (last || behind.size() >= max_behind)) {
      co_await pause();
      if (!live()) co_return false;
      behind = co_await push(std::exchange(behind, {}));
      if (!live()) co_return false;
    }
    if (behind.empty() && !last) progress();
  }
  co_return true;
}

}  // namespace nvosd::osd
