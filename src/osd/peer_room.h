// What a PG's primary knows of the room in its peers' stores, so that it sends
// no write that a replica cannot commit: the replica's log has the write by
// then, and nobody can take it back.
//
// A replica says in every MOSDRepOpReply how much more it takes from this PG:
// its room up to the failsafe ratio, shared among the PGs it is a replica of.
// It goes in `result`, which ceph-osd and older builds send as 0 and do not
// look at (they are not asked for room: a ceph-osd that is full stops itself).
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>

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
// The share of one PG, of a store of `size` bytes that is `fullness` full. All
// shares are a quarter of what is left: a PG goes by what it heard last, when
// there was more, and the others have used theirs since.
inline uint64_t room_share(double fullness, double failsafe, uint64_t size, size_t pgs) {
  const double left = std::min(failsafe, 1.0) - fullness;
  return left <= 0 ? 0 : uint64_t(left * double(size)) / (4 * std::max<size_t>(1, pgs));
}

template <typename Peer>
class PeerRoom {
 public:
  using Time = std::chrono::steady_clock::time_point;
  // What a peer said counts for so long; then others may have filled its store.
  static constexpr auto kFresh = std::chrono::seconds(2);
  // A write this small may go to a peer that was full, to hear how it is now.
  static constexpr uint64_t kSmall = 64 << 10;

  enum class Go {
    kYes,
    kWait,  // for an answer to one of those in flight
    kFull,
  };
  // The peer's state in the OSD map.
  enum class Map { kFine, kNearfull, kFull };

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

  // May a write of `size` bytes go to p?
  Go check(const Peer& p, uint64_t size, Map map, Time now) const {
    auto it = peers_.find(p);
    static const State none;
    const State& s = it == peers_.end() ? none : it->second;
    if (s.heard && !s.says) return Go::kYes;
    if (!s.heard || now - s.at > kFresh) {
      if (map == Map::kFine && (!s.heard || s.room > 0)) return Go::kYes;
      // One at a time, until we know.
      if (map == Map::kFull && size > kSmall) return Go::kFull;
      return s.n == 0 ? Go::kYes : Go::kWait;
    }
    if (s.room == 0) return Go::kFull;
    // (One goes if it is larger than the share: what the shares leave out is
    // for that.)
    return s.n == 0 || s.inflight + size <= s.room ? Go::kYes : Go::kWait;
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
