// The writes of one core that wait for room in its own store stand in one line, in the order
// they came: clients' and what recovery and repair bring, large and small.
//
// Only the first makes the store try, with a checkpoint. A write that needs less than the first
// goes past if there is room for it now. During the first one's tries all of those together take
// no more than it needs itself, so they cannot keep it out for ever; between two tries, when
// there is no room for it, they may take what there is.
// What only frees space is never in line.
//
// The others sleep until the line changes. The first never does: it tries, or sleeps between two
// tries, or has just been woken, and wakes them after each try. If another comes before it while
// it tries, that one is the first and has the tries from then on. So a write must not be held up by
// anything else while it stands in line: one that waits for a replica steps aside.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <list>
#include <memory>
#include <optional>
#include <utility>

#include "osd/peer_room.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::osd {

class RoomLine {
 public:
  using Time = std::chrono::steady_clock::time_point;

  // A write's place. It has none before join(), and leaves with its end.
  class Place {
   public:
    explicit Place(RoomLine& l) : line_(l) {}
    ~Place() { leave(); }
    Place(const Place&) = delete;
    Place& operator=(const Place&) = delete;
    // front: before all others, for the next piece of what has its first pieces in the store.
    // After step_aside(): where it stood.
    void join(uint64_t size, bool front = false) {
      size_ = size;  // (the tree changes, and with it what a write needs)
      if (joined_) return;
      auto& l = line_.line_;
      if (!number_) number_ = front && !l.empty() ? std::min(l.front()->number_, line_.first_) - 1 : ++line_.last_;
      if (number_ < line_.first_) line_.first_ = number_;
      l.insert(std::find_if(l.begin(), l.end(), [&](Place* p) { return p->number_ > number_; }), this);
      joined_ = true;
      if (first()) line_.trying_ = nullptr;  // (whoever had the tries sees that it is not the first)
    }
    // It waits for something else, and holds up nobody here meanwhile. It keeps its number.
    void step_aside() {
      if (line_.trying_ == this) line_.trying_ = nullptr;
      if (!std::exchange(joined_, false)) return;
      line_.line_.remove(this);
      line_.wake(false);
    }
    void leave() {
      step_aside();
      number_ = 0;
      passed_ = 0;
    }
    bool joined() const { return joined_; }
    bool first() const { return joined_ && line_.line_.front() == this; }
    RoomLine& line() const { return line_; }
    // Until the line changes.
    rt::Task<void> changed() {
      wake_ = std::make_shared<rt::Event>();
      const auto w = wake_;
      co_await w->wait();
    }

   private:
    friend class RoomLine;
    RoomLine& line_;
    uint64_t size_ = 0;
    int64_t number_ = 0;    // the lower the earlier it came; 0: none
    uint64_t passed_ = 0;   // so much went past it during its tries
    std::shared_ptr<rt::Event> wake_;  // it sleeps
    bool joined_ = false;
  };

  // May a write of this size take room that is there now?
  bool lets_pass(uint64_t size, const Place* who = nullptr) const {
    if (line_.empty() || line_.front() == who) return true;
    const Place& first = *line_.front();
    return size < first.size_ && (!trying_ || first.passed_ + size <= first.size_);
  }
  // It may, and room() says that there is some: then it takes it, and counts as gone past the first.
  template <typename Room>
  bool passes(uint64_t size, Room room, const Place* who = nullptr) {
    if (!lets_pass(size, who) || !room()) return false;
    if (trying_ && line_.front() != who) line_.front()->passed_ += size;
    return true;
  }
  size_t waiting() const { return line_.size(); }
  // For tests: never true once all that can run have run.
  bool first_sleeps() const { return !line_.empty() && line_.front()->wake_; }

  // The first begins its try; and ends it.
  bool try_first(const Place& p) {
    if (!p.first()) return false;
    trying_ = &p;
    return true;
  }
  void tried(const Place& p) {
    if (trying_ != &p) return;
    trying_ = nullptr;
    wake(true);  // (all: some may have waited for long enough)
  }
  // When a first one last got its room.
  void moved(Time now) { moved_ = now; }
  Time moved() const { return moved_; }

 private:
  // The first, and those that may go past it; or all.
  void wake(bool all) {
    if (line_.empty() || !rt::Reactor::current_or_null()) return;
    for (Place* p : line_)
      if (all || p == line_.front() || p->size_ < line_.front()->size_)
        if (auto w = std::exchange(p->wake_, nullptr)) w->set();
  }
  std::list<Place*> line_;         // by number_
  const Place* trying_ = nullptr;  // the first, while it has its try, or has just been let in
  int64_t last_ = 0, first_ = 0;   // the highest and the lowest number given
  Time moved_{};
};

// own_room() (peer_room.h) for a write in line. The time that it waits begins again when the
// first gets room: nobody is refused while the line moves, and all are once it has not
// moved for that long.
template <typename Store, typename Need, typename Leave, typename Sleep>
rt::Task<int> own_room(RoomLine::Place& place, Store& s, const Need& need, Leave leave, RoomLine::Time now,
                       std::optional<RoomLine::Time>* until, Sleep sleep, std::chrono::milliseconds wait = kPromised,
                       std::optional<LogsBeside> logs = {}, bool front = false) {
  RoomLine& line = place.line();
  if (need.frees()) {
    place.leave();
    co_return co_await own_room(s, need, leave, now, until, sleep, wait, logs);
  }
  if (line.passes(need.size(), [&] { return s.has_room(beside(need, leave())); }, &place)) {
    if (place.first()) line.moved(now);
    place.leave();
    co_return 0;
  }
  if (!*until) *until = now + wait;
  else *until = std::max(**until, line.moved() + wait);  // (also if it stood aside meanwhile)
  place.join(need.size(), front);
  if (!line.try_first(place)) {
    if (now >= **until) co_return co_await own_room(s, need, leave, now, until, sleep, wait, logs);  // its last
    co_await place.changed();
    co_return -EAGAIN;
  }
  // Until it sleeps. If it has not, it is let in with its next look: nobody comes between.
  auto then_sleep = [&line, &place, &sleep](std::chrono::milliseconds d) -> rt::Task<void> {
    line.tried(place);
    co_await sleep(d);
  };
  const int r = co_await own_room(s, need, leave, now, until, then_sleep, wait, logs);
  if (r == 0) line.moved(now);
  if (r != -EAGAIN) place.leave();
  co_return r;
}

}  // namespace nvosd::osd
