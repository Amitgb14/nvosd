// A client's ops on an object whose copy here cannot be read (osd.cc), apart
// from the OSD so that it can be tested by itself.
#pragma once

#include <errno.h>

#include <utility>

#include "rt/task.h"

namespace nvosd::osd {

enum class Repair {
  kDone,    // our copy was written again from another OSD's
  kNoCopy,  // no other OSD has one, or it cannot be written: the error stands
  kMoved,   // the PG changed meanwhile, or the repair was cancelled: run the ops again
};

// Tries to bring back a copy. That it did not is no answer if it was cancelled:
// when a backfill or recovery is suspended, in the same interval too, all that
// waits for other OSDs is.
//   live()     Not cancelled since the start
//   restore()  Task<bool>: another OSD's copy is here
template <typename Live, typename Restore>
rt::Task<Repair> restore_or_again(Live live, Restore restore) {
  const bool done = co_await restore();
  if (!live()) co_return Repair::kMoved;
  co_return done ? Repair::kDone : Repair::kNoCopy;
}

// Runs a message's ops; when they come upon data that cannot be read, repairs
// the object and runs them again from the start: what they did before that is
// dropped, as a class method may have gone on without the data. Once is
// enough: data that cannot be read right after it was written stays an error,
// and no client waits for ever. If the data cannot be read to the end, the
// result is -EIO whatever the ops made of it, and with that nothing they wrote
// counts.
//   run(bool* unreadable)  Task<int>: the result
//   repair()               Task<Repair>
// False: the PG moved, *result says nothing.
template <typename Run, typename RepairFn>
rt::Task<bool> run_repairing(Run run, RepairFn repair, int* result) {
  bool unreadable = false;
  *result = co_await run(&unreadable);
  if (!unreadable) co_return true;
  const Repair r = co_await repair();
  if (r == Repair::kMoved) co_return false;
  if (r == Repair::kDone) {
    unreadable = false;
    *result = co_await run(&unreadable);
  }
  if (unreadable) *result = -EIO;
  co_return true;
}

}  // namespace nvosd::osd
