// The store's part of an op, as events in ceph-osd's own op tracker (#104): `ceph tell osd.N dump_historic_ops`
// and the like show them between ceph-osd's. ceph-osd gives the op to queue_transactions().
//
//   nvstore: queued       ceph-osd's thread hands it to the store's; after it, what it waited for, if anything:
//   nvstore: log_wait, 12.345 ms in 2 waits      (or another of CommitTrack::name())
//   nvstore: applied      reads see it
//   nvstore: written, 1.234 ms before durable      its log record and data were on the disk, but maybe not flushed
//   nvstore: clone        it clones or renames objects
//   nvstore: ckpt_running a checkpoint ran when it was applied
//   nvstore: durable      before ceph-osd hears of it
//
// All but `queued` are said when they are over: of an op that hangs in the store, dump_ops_in_flight shows no wait.
// Nothing is done with osd_enable_op_tracker off: ceph-osd gives an op then, too.
#pragma once

#include <array>
#include <chrono>
#include <cstdio>
#include <memory>
#include <string>
#include <utility>

#include "common/TrackedOp.h"
#include "common/ceph_context.h"
#include "store/commit_track.h"

namespace nvosd {

// Used by one thread at a time: first the caller's, then the store's.
class TrackedCommit {
 public:
  using Track = store::CommitTrack;
  TrackedCommit(const CephContext& cct, TrackedOpRef op) {
    if (!op || !cct._conf->osd_enable_op_tracker) return;  // (a plain value: no lookup)
    op_ = std::move(op);
    track_ = std::make_shared<Track>();
    op_->mark_event("nvstore: queued");
  }
  // For Txn::track. Null if nothing is recorded.
  const std::shared_ptr<Track>& track() const { return track_; }
  void applied() {
    if (!op_) return;
    waits();
    if (track_->pieces) op_->mark_event("nvstore: no long free run, writes went in " + std::to_string(track_->pieces) + " pieces");
    op_->mark_event("nvstore: applied");
  }
  // It has ended: the op is let go.
  void durable() {
    if (!op_) return;
    // With the time of now: ceph-osd may have said something since, and it takes an event for later than those before it.
    if (track_->written != Track::Time{}) {
      char text[64];
      snprintf(text, sizeof text, "nvstore: written, %.3f ms before durable",
               std::chrono::duration<double, std::milli>(Track::Clock::now() - track_->written).count());
      op_->mark_event(text);
    }
    // (The store knows these only after it has said that it is applied.)
    if (track_->clones) op_->mark_event("nvstore: clone");
    if (track_->beside_ckpt) op_->mark_event("nvstore: ckpt_running");
    end("nvstore: durable");
  }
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
