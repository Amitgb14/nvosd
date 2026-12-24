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
// One write that needs more than its PG's share, and more than kPeerWrite, is
// asked for by itself: the replica keeps the room for it (LargeWrites), or says
// that it has none.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <set>

#include "osd/full_state.h"
#include "rt/task.h"
#include "store/store.h"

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
// What a store of `size` bytes, with `pgs` PGs, that is `fullness` full and takes
// `slack` more in commits that nobody can refuse, has for writes.
inline uint64_t room_left(double fullness, double failsafe, uint64_t size, uint64_t slack, size_t pgs) {
  double end = std::min(failsafe, 1.0);
  pgs = std::max<size_t>(1, pgs);
  const double most = double(pgs * kPeerWrite), kept = (1 - end) * double(size) + double(slack);
  // (Not much earlier on a small store with very many PGs: it would hold nothing.)
  if (most > kept) end -= std::min((most - kept) / double(size), end / 5);
  const double left = (end - fullness) * double(size);
  return left <= 0 ? 0 : uint64_t(left);
}
// The share of one PG. All are a quarter of what is left: a PG goes by what it
// heard last, when there was more, and the others have used theirs since.
inline uint64_t room_share(double fullness, double failsafe, uint64_t size, uint64_t slack, size_t pgs) {
  return room_left(fullness, failsafe, size, slack, pgs) / (4 * std::max<size_t>(1, pgs));
}

// Whether a store has room for a write from every PG. If not, the OSD is full.
// Not by Store::has_room(): that is for now, and there may be much more after the
// next checkpoint.
template <typename Store>
bool has_usual_room(const Store& s, double failsafe, size_t pgs) {
  return room_share(s.fullness(), failsafe, s.data_size(), s.slack(), pgs) > 0;
}

// What a replica says of one large write.
enum class Large : uint32_t {
  kNone = 0,
  kYes,    // the room is kept for it, for a while
  kLater,  // others have it now
  kNever,  // there is not so much
};
// As a replica: the large writes of its PGs that are to come. They get half of
// what is left at most.
template <typename Pg>
class LargeWrites {
 public:
  using Time = std::chrono::steady_clock::time_point;
  // Longer than the primary goes by the answer (PeerRoom::kFresh), with the way
  // here and back.
  static constexpr auto kKeep = std::chrono::seconds(10);

  Large ask(const Pg& pg, uint64_t size, uint64_t left, Time now) {
    std::erase_if(kept_, [&](auto& k) { return k.first == pg || now >= k.second.until; });
    if (size > left / 2) return Large::kNever;
    uint64_t others = 0;
    for (auto& [p, k] : kept_) others += k.size;
    if (others > left / 2 - size) return Large::kLater;
    kept_[pg] = {size, now + kKeep};
    return Large::kYes;
  }
  // A write of the PG is in the store: this one, as it goes alone.
  void came(const Pg& pg) { kept_.erase(pg); }
  size_t size() const { return kept_.size(); }

 private:
  struct Kept {
    uint64_t size;
    Time until;
  };
  std::map<Pg, Kept> kept_;
};

// The answer to a primary that asks for `size` bytes: what ask(size) says, once the
// store has them. (It may wait for checkpoints.)
template <typename Store, typename Ask>
rt::Task<Large> room_for_large(Store& s, uint64_t size, Ask ask) {
  store::Need n;
  n.blocks = size / 4096;
  if (co_await s.admit(n) < 0) co_return Large::kNever;
  co_return ask(size);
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
    s.large = Large::kNone;  // (it was this one's, or this one took of it)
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
  // The answer to ask(), for one large write.
  void told_large(const Peer& p, Large l, uint64_t size, Time now) {
    auto& s = peers_[p];
    s.large = l;
    s.large_size = size;
    s.large_at = now;
    if (l != Large::kLater) s.asked = false;  // the next question need not wait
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
    if (unsure(s, full, now)) return Go::kWait;
    if (!s.room) return full || !dropped ? Go::kNoRoom : Go::kWait;
    if (large(s, size)) {
      const Large l = large_answer(s, size, now);
      if (l == Large::kNever) return Go::kTooLarge;
      return s.n == 0 && l == Large::kYes ? Go::kYes : Go::kWait;
    }
    return s.n == 0 || (fresh(s, now) && s.inflight + size <= s.room) ? Go::kYes : Go::kWait;
  }
  // After a kWait: is p to be asked now how much room it has, and for this write
  // if it is large? (Then do.) first: in the line, see below.
  bool ask(const Peer& p, uint64_t size, bool first, bool full, Time now) {
    auto& s = peers_[p];
    const bool for_large = s.heard && s.says && first && s.n == 0 && large(s, size) &&
                           (large_answer(s, size, now) == Large::kNone || s.large == Large::kLater);
    if (!unsure(s, full, now) && !for_large) return false;
    if (for_large && !s.asked_large) s.asked = false;  // (not what the last question was about)
    s.asked_large = for_large;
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
    bool asked = false, asked_large = false;
    Time asked_at{};
    Large large = Large::kNone;  // the last answer for a large write, and its size
    uint64_t large_size = 0;
    Time large_at{};
  };
  // More than the peer has said it takes.
  static bool large(const State& s, uint64_t size) { return size > std::max(s.room, kPeerWrite); }
  static Large large_answer(const State& s, uint64_t size, Time now) {
    if (now - s.large_at > kFresh) return Large::kNone;
    if (s.large == Large::kNever ? size < s.large_size : size > s.large_size) return Large::kNone;
    return s.large;
  }
  static bool fresh(const State& s, Time now) { return s.heard && now - s.at <= kFresh; }
  // It has said nothing yet; or it said "full", or the map does, and that is old.
  static bool unsure(const State& s, bool full, Time now) {
    return !s.heard || (s.says && (full || !s.room) && !fresh(s, now));
  }
  std::map<Peer, State> peers_;
  std::set<uint64_t> line_;
  uint64_t last_place_ = 0;
};

}  // namespace nvosd::osd
