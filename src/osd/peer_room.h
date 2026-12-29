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
// The store's own primaries go by its room itself (own_room()), and so does what
// recovery brings: they leave free what the shares promise (leave_free()).
//
// A write that needs more than its PG's share, and more than kPeerWrite, does not
// go at all: it could be more than the replica has.
//
// A PG log that the replica writes, or that waits there, makes the share small or
// nothing for a while, and the reply says so (net::kRepBehindLog). That refuses no
// write: a large one waits, and so does one whose client would get ENOSPC, but that
// one not for ever.
#pragma once

#include <errno.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <utility>

#include "osd/full_state.h"
#include "rt/task.h"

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
// How full a store of `size` bytes with `pgs` PGs may get, by Store::fullness():
// past it there is no more than one write from every PG, less the `slack` that
// it has for commits that nobody can refuse. 0: a small store with so many PGs that they
// need all of it (some 230 for each GiB). It takes no data then, but deletes, peering and
// what a primary has logged.
inline double room_end(double failsafe, uint64_t size, uint64_t slack, size_t pgs) {
  double end = std::min(failsafe, 1.0);
  const double most = double(std::max<size_t>(1, pgs) * kPeerWrite), kept = (1 - end) * double(size) + double(slack);
  if (most > kept) end -= (most - kept) / double(std::max<uint64_t>(1, size));
  return std::max(end, 0.0);
}
// Do its PGs take more than a fifth of the store? Then the OSD says so.
inline bool room_lost(double end, double failsafe) { return end < 0.8 * std::min(failsafe, 1.0); }
// The share of one PG. All shares are a quarter of what is left: a PG goes by
// what it heard last, when there was more, and the others have used theirs since.
inline uint64_t room_share(double fullness, double failsafe, uint64_t size, uint64_t slack, size_t pgs) {
  const double left = (room_end(failsafe, size, slack, pgs) - fullness) * double(size);
  return left <= 0 ? 0 : uint64_t(left) / (4 * std::max<size_t>(1, pgs));
}

// Of a store as it is. What a PG log that is being written still takes is not to be had.
template <typename Store>
uint64_t room_share(const Store& s, double failsafe, size_t pgs) {
  const double log = double(s.staged_left()) / double(std::max<uint64_t>(1, s.data_size()));
  return room_share(s.fullness() + log, failsafe, s.data_size(), s.slack(), pgs);
}

// Whether a store has room for usual writes. If not, the OSD is full. Not by
// Store::has_room(): that is for now, and there may be much more after the next
// checkpoint.
template <typename Store>
bool has_usual_room(const Store& s, double failsafe, size_t pgs) {
  return (room_end(failsafe, s.data_size(), s.slack(), pgs) - s.fullness()) * double(s.data_size()) >= double(kPeerWrite);
}

// The shares that a core has told the primaries of its PGs, the last one of each.
// They are promises: its own clients' writes and recovery leave the room for them.
// The primary goes by one for 2 s (PeerRoom::kFresh). The rest is for the way there
// and for the writes that are sent by then.
inline constexpr auto kPromised = std::chrono::seconds(4);
// A PG log that waits for room may wait only for those to run out. Once it has waited for so
// long, there is none: the OSD says that it is full.
inline constexpr auto kLogMayWait = kPromised + std::chrono::seconds(3);
// A log that is being written is soon done, but others can be in line behind it. A write that gets
// ENOSPC for want of room (FULL_TRY, the MDS's, exec()) waits for them no longer than this.
inline constexpr auto kLogsWritten = std::chrono::seconds(30);
template <typename Pg>
class Promises {
 public:
  using Time = std::chrono::steady_clock::time_point;
  static constexpr auto kKeep = kPromised;

  void told(const Pg& pg, uint64_t bytes, Time now) {
    auto& t = told_[pg];
    sum_ += bytes - t.bytes;
    t.bytes = bytes;
    t.at = now;
    t.count(bytes, now);
  }
  // It is told that there is no room now, for a PG log that waits. What it was promised before
  // counts on.
  void told_full(const Pg& pg, Time now) {
    if (auto it = told_.find(pg); it != told_.end()) it->second.count(0, now);
  }
  // The same for all of them.
  void told_full(Time now) {
    for (auto& [pg, t] : told_) t.count(0, now);
  }
  void drop(const Pg& pg) {
    if (auto it = told_.find(pg); it != told_.end()) {
      sum_ -= it->second.bytes;
      told_.erase(it);
    }
  }
  uint64_t at_most() const { return sum_; }  // with those that are over
  uint64_t sum(Time now) {
    std::erase_if(told_, [&](auto& t) {
      if (now - t.second.at < kKeep) return false;
      sum_ -= std::exchange(t.second.bytes, 0);
      if (now - t.second.heard < kKeep) return false;
      t.second.most.fill(0);
      return !t.second.may_send;  // (one write, however long ago that was)
    });
    return sum_;
  }
  // What may be on its way by those that count still: with any share at all a primary may
  // send one usual write (PeerRoom::check()). By the largest of the last 4 s (5 at most):
  // writes sent by that can still be on their way when a smaller one is told.
  // And one that heard a share long ago and has written nothing since may still send that one
  // write, until it is told "full". idle_most: so much for all of these at most. (Only for
  // tests: with less a log could take the room of writes that come yet.)
  uint64_t may_come(Time now, uint64_t idle_most = std::numeric_limits<uint64_t>::max()) {
    sum(now);
    uint64_t n = 0, idle = 0;
    for (auto& [pg, t] : told_) {
      t.pass(now);
      if (const uint64_t most = t.largest()) n += std::max(most, kPeerWrite);
      else if (t.may_send) idle += kPeerWrite;
    }
    return n + std::min(idle, idle_most);
  }

 private:
  struct Told {
    uint64_t bytes = 0;
    Time at{}, heard{};  // when it was told a share, or that and "full"
    // The largest of each second, up to `second`.
    std::array<uint64_t, kKeep / std::chrono::seconds(1) + 1> most{};
    uint64_t second = 0;
    bool may_send = false;  // the last one was a share, not "full"
    uint64_t largest() const { return *std::max_element(most.begin(), most.end()); }
    void count(uint64_t bytes, Time now) {
      pass(heard = now);
      auto& m = most[second % most.size()];
      m = std::max({m, bytes, uint64_t(may_send)});  // (until it hears this it goes by the last one)
      may_send = bytes > 0;
    }
    void pass(Time now) {
      const uint64_t to = std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
      if (to <= second) return;
      if (to - second >= most.size()) most.fill(0);
      else for (uint64_t i = second; i < to;) most[++i % most.size()] = 0;
      second = to;
    }
  };
  std::map<Pg, Told> told_;
  uint64_t sum_ = 0;
};

// What all others leave free in a store for the writes that its PGs' primaries
// send: one usual write from every PG, and what they were promised. And for a large PG
// log, while one is written (store/staged.h): its commit cannot be refused either. As long as
// the log does not know yet how much that is, all that it can be. (The shares go without that,
// see room_share(). They are promises, and the log leaves them free.)
template <typename Store>
uint64_t leave_free(const Store& s, double failsafe, size_t pgs, uint64_t promised) {
  return uint64_t((1 - room_end(failsafe, s.data_size(), s.slack(), pgs)) * double(s.data_size())) + promised +
         s.staged_left() + s.staged_unknown();
}
// The need of a write that leaves so many bytes free.
template <typename Need>
Need beside(Need n, uint64_t bytes) {
  if (!n.frees()) n.blocks += (bytes + 4095) / 4096;
  return n;
}

// The PG logs of a store that are written or wait for room (pg_commits.h).
struct LogsBeside {
  uint64_t bytes = 0;  // what they will take; a part of what is left free
  // One waits: until then it may be only for promises. None: all are being written.
  std::optional<std::chrono::steady_clock::time_point> until = {};
  // Refused then, if all are being written. None: it waits until they are done.
  std::optional<std::chrono::steady_clock::time_point> give_up = {};
};

// Room in our own store for a client's write or a push, which leaves leave() bytes free. 0;
// -EAGAIN: it has waited, look again; -ENOSPC. The store makes what room it can at
// each try (a checkpoint that is due is no want of room). Promises run out, so it
// waits for those as well, but not longer than one counts (*until): new ones come
// all the time. A PG log that is being written ends soon: while only that is in the way,
// none of the time counts. If one waits, and only logs are in the way, it is not refused before
// logs.until, but after kLogMayWait in all: until then it would be a full flag for nothing.
template <typename Store, typename Need, typename Leave, typename Sleep>
rt::Task<int> own_room(Store& s, const Need& need, Leave leave, std::chrono::steady_clock::time_point now,
                       std::optional<std::chrono::steady_clock::time_point>* until, Sleep sleep,
                       std::chrono::milliseconds wait = kPromised, std::optional<LogsBeside> logs = {}) {
  if (!logs) logs = LogsBeside{s.staged_left()};
  const uint64_t free = leave(), log = std::min(free, logs->bytes);
  if (s.has_room(beside(need, free))) co_return 0;
  // A log reads yet how much it has to write. That is no want of room: no checkpoint is started
  // for it, and the time does not count, about. (That is for the first in line, who alone comes here.)
  if (s.staged_unknown() && !need.frees()) {
    if (logs->give_up && now >= *logs->give_up) co_return -ENOSPC;
    constexpr auto kLook = std::chrono::milliseconds(10);
    if (*until) **until += kLook;
    co_await sleep(kLook);
    co_return -EAGAIN;
  }
  // (With what the logs take: there can be room for all after a checkpoint, and this makes it.)
  const int r = co_await s.admit(beside(need, free));
  if (r != -ENOSPC) co_return r == 0 ? -EAGAIN : r;
  const bool only_logs = log && s.has_room(beside(need, free - log));
  if (only_logs && !logs->until) {
    if (logs->give_up && now >= *logs->give_up) co_return -ENOSPC;
    until->reset();
    co_await sleep(std::chrono::milliseconds(50));
    co_return -EAGAIN;
  }
  if (!*until) *until = now + wait;
  auto end = **until;
  if (only_logs) end = std::max(end, std::min(*logs->until, **until - wait + kLogMayWait));
  if (now >= end) co_return -ENOSPC;
  co_await sleep(std::chrono::milliseconds(50));
  co_return -EAGAIN;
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
    kBehindLog,  // one of these two, but only because of a PG log there: wait a little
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
  // behind_log: net::kRepBehindLog.
  // full: its store is so full at least (0: not so full that it matters, or an older build).
  void told(const Peer& p, int32_t result, Time now, bool behind_log = false, double full = 0) {
    auto& s = peers_[p];
    s.heard = true;
    s.says = room_from_result(result, &s.room);
    s.behind_log = behind_log;
    s.full = full;
    s.at = now;
  }
  // The interval is over: nothing is in flight, and all may be different.
  void clear() {
    peers_.clear();
    line_.clear();
  }

  // May a write of `size` bytes go to p? full: in the OSD map. dropped: without
  // room the client gets no answer. That has to wait until the map says so too:
  // from it the client hears when to send the write again. waited: so long ago
  // it came to the OSD.
  Go check(const Peer& p, uint64_t size, bool full, bool dropped, Time now, Time::duration waited = {}) const {
    auto it = peers_.find(p);
    static const State none;
    const State& s = it == peers_.end() ? none : it->second;
    if (s.heard && !s.says) return Go::kYes;
    if (unsure(s, size, full, now)) return Go::kWait;
    // One that waits is over, or in the map as full, after kLogMayWait.
    const bool log = s.behind_log && (dropped || waited < (full ? Time::duration(kLogMayWait) : kLogsWritten));
    if (!s.room && dropped) return full ? Go::kNoRoom : Go::kWait;
    if (!s.room) return log ? Go::kBehindLog : Go::kNoRoom;
    if (size > std::max(s.room, kPeerWrite)) return log ? Go::kBehindLog : Go::kTooLarge;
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

  // The peer that said it has the least room, and how much; none if none said.
  std::optional<std::pair<Peer, uint64_t>> least() const {
    std::optional<std::pair<Peer, uint64_t>> r;
    for (auto& [p, s] : peers_)
      if (s.heard && s.says && (!r || s.room < r->second)) r = {p, s.room};
    return r;
  }

// The fill that the fullest has at least, as far as it matters for HoldRoom.
  double fullest() const {
    double r = 0;
    for (auto& [p, s] : peers_) r = std::max(r, s.full);
    return r;
  }
    // The least that one has, or max: of those that say it, and are not only behind a PG log.
  uint64_t least_beside_logs() const {
    uint64_t r = UINT64_MAX;
    for (auto& [p, s] : peers_)
      if (s.heard && s.says && !s.behind_log) r = std::min(r, s.room);
    return r;
  }
  bool heard(const Peer& p) const {
    const auto it = peers_.find(p);
    return it != peers_.end() && it->second.heard;
  }
  // One has no room for a usual write, and not only until a PG log there is written.
  bool any_short() const {
    return std::any_of(peers_.begin(), peers_.end(), [](auto& p) {
      const State& s = p.second;
      return s.heard && s.says && !s.behind_log && s.room < kPeerWrite;
    });
  }

  bool idle() const {
    return std::all_of(peers_.begin(), peers_.end(), [](auto& p) { return p.second.n == 0; });
  }

 private:
  struct State {
    bool heard = false, says = false, behind_log = false;
    uint64_t room = 0;
    double full = 0;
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

// For a line of the log that may be due thousands of times a second.
class NowAndThen {
 public:
  static constexpr auto kEvery = std::chrono::seconds(30);
  // Due now? Then how many were left out since the last one.
  std::optional<uint64_t> next(std::chrono::steady_clock::time_point now) {
    if (last_ && now - *last_ < kEvery) {
      ++left_out_;
      return std::nullopt;
    }
    last_ = now;
    return std::exchange(left_out_, 0);
  }

 private:
  std::optional<std::chrono::steady_clock::time_point> last_;
  uint64_t left_out_ = 0;
};

}  // namespace nvosd::osd
