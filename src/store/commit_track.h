// What one transaction went through, and what it waited for (#104). For whoever asks for it (Txn::track). The
// store counts the same waits for all commits (StoreStats), at the same place: its counts are the sums of the records.
//
// It is for one transaction, however often it is tried and in however many commits it goes in (commit_staged()):
// `began` is the first try's, the waits and pieces are those of all, and the times after that are the last commit's.
#pragma once

#include <array>
#include <chrono>
#include <cstdint>

namespace nvosd::store {

struct CommitTrack {
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;  // Time(): it did not get there
  enum Cause : uint8_t {
    kTurn,    // for the commits before it: they go into the index in order; or for another in several commits
    kIndex,   // for pages of the index from the disk
    kSpace,   // for free space, which a checkpoint gives back
    kLog,     // for space in the log, or for a checkpoint to move the last inline data out of it
    kMemory,  // for a checkpoint to save changes, which took too much memory
    kCauses
  };
  // As the admin commands show them.
  static constexpr const char* name(Cause c) {
    constexpr const char* names[kCauses] = {"turn_wait", "index_miss", "space_wait", "log_wait", "memory_wait"};
    return names[c];
  }
  struct Wait {
    Time from{};      // when it first began
    uint64_t ns = 0;  // in all; of one that is not over nothing is in it yet
    uint32_t n = 0;   // how often: 0, there was none
  };
  // One can be within another: a commit that waits for the log may need free space or index
  // pages then. That time is in both.
  std::array<Wait, kCauses> waits;
  Time began{};
  Time applied{};  // it is in the index: later commits and reads see it
  Time written{};  // its log record, and the data that goes with that, are written
  Time durable{};  // it is acked: after a flush, if the store does these, and not before earlier ones
  uint32_t commits = 0;  // that went into the index for it: more than 1, it was too large for one
  uint32_t split = 0;    // writes that went in pieces, as no free run was long enough
  uint32_t pieces = 0;   // and how many these were
  bool clones = false;       // it clones or renames objects
  bool beside_ckpt = false;  // a checkpoint was running when it was applied

  bool waited(Cause c) const { return waits[c].n > 0; }
};

}  // namespace nvosd::store
