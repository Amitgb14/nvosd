// The room for a client's write in the stores of its PG, before the PG log has
// it. From then on every one of them must take it: a replica commits what its
// primary has logged at once, from what its store keeps back for that
// (Store::slack()), and nobody waits for room with a write in the log.
//
// So a primary sends no more than a replica has room for. The replica says in
// every MOSDRepOpReply how much more it takes from this PG: a share of its room
// up to the failsafe ratio. It goes in `result`, which ceph-osd and older builds
// send as 0 and do not look at (they are not asked for room: a ceph-osd that is
// full stops itself). A PG whose primary knows nothing, or nothing new, has one
// write on its way at most; the replica says that it is full early enough for
// one more from every PG.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>

#include "osd/full_state.h"

namespace nvosd::osd {

// Room in bytes as MOSDRepOpReply's `result`: 0 is "says nothing", 1 "full".
inline int32_t room_to_result(uint64_t bytes) {
  if (bytes == 0) return 1;
  return int32_t(2 + std::min<uint64_t>(bytes >> 16, std::numeric_limits<int32_t>::max() - 2));
}
// The bytes (rounded down); false if it says nothing (an error either).
inline bool room_from_result(int32_t result, uint64_t* bytes) {
  if (result <= 0) return false;
  *bytes = result == 1 ? 0 : std::max<uint64_t>(uint64_t(result - 2) << 16, 1);
  return true;
}
// A write that comes from every PG at once must still fit, up to this size:
// RBD's, CephFS's and RGW's objects are written in pieces no larger.
inline constexpr uint64_t kPeerWrite = 4 << 20;
// The share of one of `pgs` PGs, of a store of `size` bytes that is `fullness`
// full and takes `slack` more in commits that nobody can refuse. All shares are
// a quarter of what is left: a PG goes by what it heard last, when there was
// more, and the others have used theirs since.
inline uint64_t room_share(double fullness, double failsafe, uint64_t size, uint64_t slack, size_t pgs) {
  double end = std::min(failsafe, 1.0);
  pgs = std::max<size_t>(1, pgs);
  const double most = double(pgs * kPeerWrite), kept = (1 - end) * double(size) + double(slack);
  // (Not much earlier on a small store with very many PGs: it would hold nothing.)
  if (most > kept) end -= std::min((most - kept) / double(size), end / 5);
  const double left = (end - fullness) * double(size);
  return left <= 0 ? 0 : uint64_t(left) / (4 * pgs);
}

// A write there is no room for: dropped if the client sends it again when the
// full flags change, as past the failsafe ratio (full_state.h). The OSD whose
// store it is tells the monitors that it is full, also if its store is far from
// it and only this write needs more: they set the flags, and clear them again.
struct NoRoom {
  FullAction action;
  bool say_full;  // this OSD is to report itself full
};
// here: our own store has none, else a replica's. could_fit: it would have some
// if it were empty.
inline NoRoom no_room(bool here, bool could_fit, float failsafe, unsigned op_flags) {
  const auto a = could_fit ? full_action(1, failsafe, true, false, op_flags) : FullAction::kEnospc;
  return {a, here && a == FullAction::kDrop};
}

template <typename Peer>
class PeerRoom {
 public:
  using Time = std::chrono::steady_clock::time_point;
  // What a peer said counts for so long; then others may have filled its store,
  // or, if it was full, made room.
  static constexpr auto kFresh = std::chrono::seconds(2), kFull = std::chrono::seconds(10);
  // A write this small may go to a peer that is full in the OSD map, to hear how
  // it is now.
  static constexpr uint64_t kSmall = 256 << 10;

  enum class Go {
    kYes,
    kWait,    // a little, or for an answer to one of those in flight
    kNoRoom,
  };

  void sent(const Peer& p, uint64_t size) {
    auto& s = peers_[p];
    s.inflight += size;
    ++s.n;
  }
  void acked(const Peer& p, uint64_t size) {
    auto it = peers_.find(p);
    if (it == peers_.end() || it->second.n == 0) return;
    it->second.inflight -= std::min(it->second.inflight, size);
    --it->second.n;
  }
  void told(const Peer& p, int32_t result, Time now) {
    auto& s = peers_[p];
    s.heard = true;
    s.says = room_from_result(result, &s.room);
    s.at = now;
  }
  // The interval is over: nothing is in flight, and all may be different.
  void clear() { peers_.clear(); }

  // May a write of `size` bytes go to p? full: in the OSD map. dropped: without
  // room the client gets no answer. That has to wait until the map says so too:
  // from it the client hears when to send the write again.
  Go check(const Peer& p, uint64_t size, bool full, bool dropped, Time now) const {
    auto it = peers_.find(p);
    static const State none;
    const State& s = it == peers_.end() ? none : it->second;
    if (s.heard && !s.says) return Go::kYes;
    const bool known = s.heard && now - s.at <= (s.room ? kFresh : kFull);
    if (full && (!known || !s.room) && size > kSmall) return Go::kNoRoom;
    if (known && !s.room && !full) return dropped ? Go::kWait : Go::kNoRoom;
    return s.n == 0 || (known && s.inflight + size <= s.room) ? Go::kYes : Go::kWait;
  }
  bool idle() const {
    return std::all_of(peers_.begin(), peers_.end(), [](auto& p) { return p.second.n == 0; });
  }

 private:
  struct State {
    bool heard = false, says = false;
    uint64_t room = 0;
    Time at{};
    uint64_t inflight = 0;  // bytes of the writes it has not acked
    unsigned n = 0;         // how many
  };
  std::map<Peer, State> peers_;
};

}  // namespace nvosd::osd
