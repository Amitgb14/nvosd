// The store's part of an op, as events in ceph-osd's own op tracker (#104): `ceph tell osd.N dump_historic_ops`
// and the like show them between ceph-osd's. ceph-osd gives the op to queue_transactions().
//
//   nvstore: queued       ceph-osd's thread hands it to the store's; after it, what it waited for, if anything:
//   nvstore: log_wait, 12.345 ms in 2 waits      (or another of CommitTrack::name())
//   nvstore: applied      reads see it
//   nvstore: durable      before ceph-osd hears of it
#pragma once

#include <array>
#include <cstdio>
#include <memory>
#include <string>

#include "common/TrackedOp.h"
#include "store/commit_track.h"

namespace nvosd {

// Used by one thread at a time: first the caller's, then the store's.
class TrackedCommit {
 public:
  using Track = store::CommitTrack;
  explicit TrackedCommit(TrackedOpRef op) : op_(std::move(op)) {
    if (!op_) return;
    track_ = std::make_shared<Track>();
    op_->mark_event("nvstore: queued");
  }
  // For Txn::track. Null without an op.
  const std::shared_ptr<Track>& track() const { return track_; }
  void applied() {
    if (!op_) return;
    waits();
    if (track_->pieces) op_->mark_event("nvstore: no long free run, writes went in " + std::to_string(track_->pieces) + " pieces");
    op_->mark_event("nvstore: applied");
  }
  // It has ended: the op is let go.
  void durable() { end("nvstore: durable"); }
  void failed() { end("nvstore: failed"); }

 private:
  void end(const char* how) {
    if (!op_) return;
    waits();
    op_->mark_event(how);
    op_.reset();
  }
  // Those that have not been said yet.
  void waits() {
    for (int c = 0; c < Track::kCauses; ++c) {
      const Track::Wait& w = track_->waits[c];
      if (w.n == said_[c].n) continue;
      char text[96];
      snprintf(text, sizeof text, "nvstore: %s, %.3f ms in %u wait%s", Track::name(Track::Cause(c)),
               double(w.ns - said_[c].ns) / 1e6, w.n - said_[c].n, w.n - said_[c].n == 1 ? "" : "s");
      op_->mark_event(text);
      said_[c] = w;
    }
  }

  TrackedOpRef op_;
  std::shared_ptr<Track> track_;
  std::array<Track::Wait, Track::kCauses> said_{};
};

}  // namespace nvosd
