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
  kCancelled,  // in the same interval: run the ops again, before any that wait
  kMoved,   // the PG is in another interval, or gone: they come back with the others
};

// Tries to bring back a copy. That it did not is no answer if it was cancelled:
// when a backfill or recovery is suspended, in the same interval too, all that
// waits for other OSDs is.
//   live()     Not cancelled since the start
//   restore()  Task<bool>: another OSD's copy is here
template <typename Live, typename Restore>
rt::Task<Repair> restore_or_again(Live live, Restore restore) {
  const bool done = co_await restore();
  if (!live()) co_return Repair::kCancelled;
  co_return done ? Repair::kDone : Repair::kNoCopy;
}

// Runs a message's ops; when they come upon data that cannot be read, repairs
// the object and runs them again from the start: what they did before that is
// dropped, as a class method may have gone on without the data. Once is
// enough: data that cannot be read right after it was written stays an error,
// and no client waits for ever. If the data cannot be read to the end, the
// result is -EIO whatever the ops made of it, and with that nothing they wrote
// counts. After a cancelled repair all starts over, here: the caller keeps the
// object's lock, so the ops stay before those that came later.
//   run(bool* unreadable)  Task<int>: the result
//   repair()               Task<Repair>
// False: the PG moved, *result says nothing.
template <typename Run, typename RepairFn>
rt::Task<bool> run_repairing(Run run, RepairFn repair, int* result) {
  bool unreadable;
  Repair r;
  do {
    unreadable = false;
    *result = co_await run(&unreadable);
    if (!unreadable) co_return true;
    r = co_await repair();
  } while (r == Repair::kCancelled);
  if (r == Repair::kMoved) co_return false;
  if (r == Repair::kDone) {
    unreadable = false;
    *result = co_await run(&unreadable);
  }
  if (unreadable) *result = -EIO;
  co_return true;
}

}  // namespace nvosd::osd
