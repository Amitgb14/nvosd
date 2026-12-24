// Copies of a PG on OSDs that no longer serve it (strays): when they may go.
#pragma once

#include <set>
#include <utility>

namespace nvosd::osd {

// A PG has become clean, in the interval that ps is in. This gives what to call
// with the result of the commit of the transaction in which it did: the copies
// that the primary knows of on other OSDs then go. (PeeringState does that by
// itself only for a copy that it hears of when the PG is clean already.)
//
// Commits take time. By then the PG can be gone, or not be clean any more, or
// be in another interval, where one of these OSDs can serve it again: nothing
// goes then. If the PG gets clean again, that has a commit of its own.
//
// It returns whether they were told to. (Not in premerge: purge_strays() does
// nothing then.)
// find(): the PG's PeeringState at that time; null if the PG is gone.
template <class PS, class Find>
auto purge_strays_once_clean(const PS& ps, Find find) {
  return [interval = ps.get_info().history.same_interval_since, find = std::move(find)](int r) {
    if (r < 0) return false;
    PS* now = find();
    if (!now || now->is_deleting() || !now->is_primary() || !now->is_clean() || now->is_premerge() ||
        now->get_info().history.same_interval_since != interval)
      return false;
    now->purge_strays();
    return true;
  };
}

// Which OSDs a primary has told to remove their copy of the PG, in the interval.
// purge_strays() counts a stray as told also if that is down, and then tells it
// nothing; PeeringState listens to none that counts as told. So one that comes
// back without having been down in a map since keeps its copy, unless we tell it.
//
// Not more than once while it is up: an nvosd of before this aborts on a second
// order that comes while it carries out the first.
class StrayOrders {
 public:
  void new_interval() {
    told_.clear();
    purged_ = false;
  }
  void purged() { purged_ = true; }  // purge_strays() was called
  void told(int osd) { told_.insert(osd); }
  // It may have been down before it got the order.
  template <class IsUp>
  void on_map(IsUp is_up) {
    std::erase_if(told_, [&](int osd) { return !is_up(osd); });
  }
  // The OSD of `from` says that it has a copy, and PeeringState has dealt with that.
  template <class PS, class Shard>
  bool owed(const PS& ps, const Shard& from) const {
    return purged_ && ps.is_primary() && ps.is_clean() && !ps.is_up(from) && !ps.is_acting(from) &&
           !told_.contains(from.osd);
  }

 private:
  std::set<int> told_;
  bool purged_ = false;
};

}  // namespace nvosd::osd
