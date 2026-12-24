// The room for a client's write in the stores of its PG, before the PG log has
// it. From then on every one of them must take it: a replica commits what its
// primary has logged at once, from what its store keeps back for that
// (Store::slack()), and nobody waits for room with a write in the log.
//
// So a primary sends no more than a replica has room for. The replica says in
// every MOSDRepOpReply how much more it takes from this PG: a share of its room
// up to the failsafe ratio. It goes in `result`, which ceph-osd and older builds
// send as 0 and do not look at (what goes to them has no limit). A PG whose
// primary heard nothing new has one write on its way at most; the replica says
// that it is full early enough for one more from every PG.
//
// One that said "full" gets no write at all until it says otherwise, however
// small the write and however long ago that was; nor does one that has not said
// a thing in this interval. Each would be committed from the reserve, and in the
// end that is gone too. The primary asks it, with a message that writes nothing.
//
// A write that needs more than its PG's share, and more than kPeerWrite, does not
// go at all: it could be more than the replica has.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <set>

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
// A write that comes from every PG at once must still fit, up to this size, by
// what it needs: RBD's, CephFS's and RGW's objects are written in pieces of 4 MiB
// at most.
inline constexpr uint64_t kPeerWrite = (4 << 20) + (512 << 10);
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

// Whether a store has room for a write from every PG. If not, the OSD is full.
// Not by Store::has_room(): that is for now, and there may be much more after the
// next checkpoint.
template <typename Store>
bool has_usual_room(const Store& s, double failsafe, size_t pgs) {
  return room_share(s.fullness(), failsafe, s.data_size(), s.slack(), pgs) > 0;
}

// A write there is no room for: dropped if the client sends it again when the
// full flags change, as past the failsafe ratio (full_state.h). The OSD whose
// store it is tells the monitors that it is full: they set the flags, and clear
// them again. But if only the size of this one is in the way, it gets ENOSPC: the
// flags would hold up all the others, for a write that comes back to the same.
struct NoRoom {
  FullAction action;
  bool say_full;  // this OSD is to report itself full
};
// here: our own store has none, else a replica's. only_large: a usual write has
// room there, or this one would not fit an empty store.
inline NoRoom no_room(bool here, bool only_large, float failsafe, unsigned op_flags) {
  const auto a = !only_large ? full_action(1, failsafe, true, false, op_flags) : FullAction::kEnospc;
  return {a, here && a == FullAction::kDrop};
}

template <typename Peer>
class PeerRoom {
 public:
  using Time = std::chrono::steady_clock::time_point;
  // What a peer said counts for so long; then others may have filled its store,
  // or made room there.
  static constexpr auto kFresh = std::chrono::seconds(2);
  // A question, or its answer, can be lost: ask again.
  static constexpr auto kAskAgain = std::chrono::seconds(1);

  enum class Go {
    kYes,
    kWait,    // a little, or for an answer
    kNoRoom,
    kTooLarge,  // there is room, but not for this one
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
  void clear() {
    peers_.clear();
    line_.clear();
  }

  // May a write of `size` bytes go to p? full: in the OSD map. dropped: without
  // room the client gets no answer. That has to wait until the map says so too:
  // from it the client hears when to send the write again.
  Go check(const Peer& p, uint64_t size, bool full, bool dropped, Time now) const {
    auto it = peers_.find(p);
    static const State none;
    const State& s = it == peers_.end() ? none : it->second;
    if (s.heard && !s.says) return Go::kYes;
    if (unsure(s, size, full, now)) return Go::kWait;
    if (!s.room) return full || !dropped ? Go::kNoRoom : Go::kWait;
    if (size > std::max(s.room, kPeerWrite)) return Go::kTooLarge;
    return s.n == 0 || (fresh(s, now) && s.inflight + size <= s.room) ? Go::kYes : Go::kWait;
  }
  // After a kWait for a write of `size`: is p to be asked now how much room it
  // has? (Then do.)
  bool ask(const Peer& p, uint64_t size, bool full, Time now) {
    auto& s = peers_[p];
    if (!unsure(s, size, full, now)) return false;
    if (s.asked && now - s.asked_at < kAskAgain) return false;
    s.asked = true;
    s.asked_at = now;
    return true;
  }

  // Writes that wait stand in line, so that a large one, which may have to wait
  // until nothing is in flight, is not passed by small ones for ever. A place is
  // for one interval; 0 is none.
  uint64_t stand_in_line() {
    line_.insert(++last_place_);
    return last_place_;
  }
  void leave_line(uint64_t place) { line_.erase(place); }
  bool first_in_line(uint64_t place) const { return line_.empty() || *line_.begin() == place; }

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
    bool asked = false;
    Time asked_at{};
  };
  static bool fresh(const State& s, Time now) { return s.heard && now - s.at <= kFresh; }
  // It has said nothing yet; or it said "full", or the map does, or the write is a
  // large one, and that is old.
  static bool unsure(const State& s, uint64_t size, bool full, Time now) {
    return !s.heard || (s.says && (full || !s.room || size > kPeerWrite) && !fresh(s, now));
  }
  std::map<Peer, State> peers_;
  std::set<uint64_t> line_;
  uint64_t last_place_ = 0;
};

}  // namespace nvosd::osd
