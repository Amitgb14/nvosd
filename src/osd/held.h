// The client ops of one PG that cannot run yet, and which op has to join them
// (osd.cc), apart from the OSD so that it can be tested by itself.
#pragma once

#include <cstddef>
#include <iterator>
#include <map>
#include <utility>
#include <vector>

namespace nvosd::osd {

// Ops wait for the PG (it is not active, or must not serve reads now), or for
// one object (a shard misses it: recovery first). They run in the order they
// came, per object: an op is held whenever older ones on its object are, also
// when what those waited for is over and they are only about to run.
//
// So a list is emptied only in the step that runs its ops, not before: take
// it and dispatch each op, with no wait in between. Until then new ones join.
//
// The ops of an object came before those that wait for the PG: while any of
// these are there, no op gets as far as its object.
template <typename Object, typename Op>
class HeldOps {
 public:
  // An op came. serves: the PG is active and may serve reads.
  bool must_wait_for_pg(bool serves) const { return !serves || !pg_.empty(); }
  void hold(Op op) { pg_.push_back(std::move(op)); }

  // One that need not wait for the PG. missing: some shard misses the object.
  bool must_wait_for(const Object& o, bool missing) const { return missing || objects_.count(o); }
  // True for the first one: recover the object now. Nobody else has to.
  bool hold(const Object& o, Op op) {
    auto& ops = objects_[o];
    ops.push_back(std::move(op));
    return ops.size() == 1;
  }

  // o is missing nowhere: its ops, to run now. None while others wait for the
  // PG: these would get ahead. All are taken together then.
  std::vector<Op> take(const Object& o) {
    std::vector<Op> ops;
    if (!pg_.empty()) return ops;
    if (auto it = objects_.find(o); it != objects_.end()) {
      ops = std::move(it->second);
      objects_.erase(it);
    }
    return ops;
  }
  // The PG serves (again): everything, to run now. Ops on objects that are
  // still missing come back, in the same order.
  std::vector<Op> take_all() {
    std::vector<Op> ops;
    for (auto& [o, v] : objects_)
      ops.insert(ops.end(), std::make_move_iterator(v.begin()), std::make_move_iterator(v.end()));
    ops.insert(ops.end(), std::make_move_iterator(pg_.begin()), std::make_move_iterator(pg_.end()));
    objects_.clear();
    pg_.clear();
    return ops;
  }

  bool empty() const { return pg_.empty() && objects_.empty(); }
  size_t size() const {
    size_t n = pg_.size();
    for (auto& [o, v] : objects_) n += v.size();
    return n;
  }
  template <typename F>
  void for_each(F f) const {
    for (auto& [o, v] : objects_)
      for (auto& op : v) f(op);
    for (auto& op : pg_) f(op);
  }

 private:
  std::vector<Op> pg_;
  std::map<Object, std::vector<Op>> objects_;
};

}  // namespace nvosd::osd
