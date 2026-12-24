// Copies of a PG on OSDs that no longer serve it (strays): when they may go.
#pragma once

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
// find(): the PG's PeeringState at that time; null if the PG is gone.
template <class PS, class Find>
auto purge_strays_once_clean(const PS& ps, Find find) {
  return [interval = ps.get_info().history.same_interval_since, find = std::move(find)](int r) {
    if (r < 0) return;
    PS* now = find();
    if (!now || now->is_deleting() || !now->is_primary() || !now->is_clean() ||
        now->get_info().history.same_interval_since != interval)
      return;
    now->purge_strays();
  };
}

}  // namespace nvosd::osd
