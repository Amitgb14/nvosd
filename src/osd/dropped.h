// The writes of one PG that were dropped for want of room, and which later ones
// must be dropped after them (osd.cc), apart from the OSD so that it can be
// tested by itself.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <utility>
#include <vector>

namespace nvosd::osd {

// A client sends a dropped write again when it has seen the pool's full flag
// (or the cluster's) come and go: with all others it has no answer to, in their
// first order. Until then a later write of its to the object must not run,
// though there is room for it: it may be smaller, or something was deleted. It
// would be on the disk before the older one, which then undoes it.
//
// So a dropped write leaves a mark, for its object and its client's connection:
// later ones of that connection are dropped too. (tid: the client's number of
// the op, which grows.) Each has its own: some are dropped as they come, before
// others that came earlier had the object's lock. The mark goes
//  - when the write itself is back, or a later one the client sent after it saw
//    the flag: the dropped one came before it, or the client gave it up. This is
//    looked at under the object's lock, in the order the ops came: copies sent
//    before the drop can still wait for that lock;
//  - with the connection: over a new one the client sends everything again;
//  - when we are no longer the PG's primary: the same.
template <typename Object, typename Conn>
class DroppedWrites {
 public:
  using Epoch = uint32_t;

  // A write was dropped. epoch: of the client's map when it sent it. full: our
  // map's epoch if that has the flag, else 0. sent_in_full: the client's map had
  // it. (It sends such writes when it may go on after a backoff (backoff.h).) Then
  // it sends this one again with its next map, and maybe no other flag comes.
  void drop(const Object& o, const std::shared_ptr<Conn>& c, uint64_t tid, Epoch epoch, Epoch full,
            bool sent_in_full) {
    if (sent_in_full) full = epoch + 1;
    else if (full <= epoch) full = 0;  // it has yet to see one
    auto& marks = objects_[o];
    auto m = std::find_if(marks.begin(), marks.end(), [&](auto& m) { return m.tid == tid && m.conn.lock() == c; });
    if (m == marks.end()) marks.push_back({c, tid, full});
    else if (m->full <= epoch) m->full = full;  // it was back
  }

  // Under the object's lock: may this op run? If not, drop it as well.
  bool may_run(const Object& o, const std::shared_ptr<Conn>& c, uint64_t tid, Epoch epoch) {
    auto it = objects_.find(o);
    if (it == objects_.end()) return true;
    auto& marks = it->second;
    auto over = [&](const Mark& m) { return m.tid == tid || (m.full && epoch >= m.full); };
    for (auto& m : marks)
      if (m.tid < tid && !over(m) && m.conn.lock() == c) return false;
    std::erase_if(marks, [&](const Mark& m) { return m.tid <= tid && over(m) && m.conn.lock() == c; });
    if (marks.empty()) objects_.erase(it);
    return true;
  }

  // The mark of this write is still there: it is to come.
  bool marked(const Object& o, const std::shared_ptr<Conn>& c, uint64_t tid) const {
    const auto it = objects_.find(o);
    return it != objects_.end() && std::any_of(it->second.begin(), it->second.end(), [&](const Mark& m) {
             return m.tid == tid && m.conn.lock() == c;
           });
  }

  // Our map has the flag, in this epoch.
  void full_in_map(Epoch e) {
    for (auto& [o, marks] : objects_)
      for (auto& m : marks)
        if (!m.full) m.full = e;
  }

  // An op came that its client sent in `epoch`: the marks of writes it gave up
  // go, on whatever object. busy(o): ops on o wait or run.
  template <typename Busy>
  void op_came(const std::shared_ptr<Conn>& c, Epoch epoch, Busy busy) {
    remove_if([&](const Object& o, const Mark& m) {
      return m.full && epoch >= m.full && m.conn.lock() == c && !busy(o);
    });
  }
  // Those whose connection is gone, with every op that came over it.
  void remove_closed() {
    remove_if([](const Object&, const Mark& m) { return m.conn.expired(); });
  }
  // The PG was split: only what is still in it.
  template <typename InPg>
  void keep(InPg in_pg) {
    remove_if([&](const Object& o, const Mark&) { return !in_pg(o); });
  }

  bool empty() const { return objects_.empty(); }
  size_t size() const {
    size_t n = 0;
    for (auto& [o, marks] : objects_) n += marks.size();
    return n;
  }

 private:
  struct Mark {
    std::weak_ptr<Conn> conn;
    uint64_t tid;
    // A map that the client has only once it saw the flag after this write, or with
    // it: what it sends then comes after this one, if that comes at all. 0: none yet.
    Epoch full;
  };
  template <typename F>
  void remove_if(F gone) {
    for (auto it = objects_.begin(); it != objects_.end();) {
      std::erase_if(it->second, [&](const Mark& m) { return gone(it->first, m); });
      it = it->second.empty() ? objects_.erase(it) : std::next(it);
    }
  }
  std::map<Object, std::vector<Mark>> objects_;  // none without a mark
};

}  // namespace nvosd::osd
