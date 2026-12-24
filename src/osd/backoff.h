// Which clients have been told to keep their ops for a PG, or for one object of
// it, until we say so (Ceph's MOSDBackoff): instead of holding those ops here,
// when what is held takes much of what clients may use. Apart from the OSD
// (osd.cc) so that it can be tested by itself.
//
// A client keeps its ops until they are answered. So when it is told to back
// off, all of its ops that are held here are dropped, and those that still come
// (sent before it knew). When we tell it to go on, it sends all of them again,
// in their order. We do that only after it has acknowledged the backoff: ops
// from before that would otherwise come between those sent again.
//
// A client has a limited number of them for objects of one PG. Then it is told to
// wait with the whole PG, until half of those objects are there. (Each takes
// memory here, and a missing object costs a client one small message.)
#pragma once

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <utility>
#include <vector>

namespace nvosd::osd {

// A client keeps those of the held ops (held.h) for which keeps(op) is true:
// drop them. But one that is fenced (fence.h) is refused, by refuse(op): when it
// came again nobody would know, if the blocklist entry is gone by then.
template <typename Held, typename Keeps, typename Refuse>
void hand_back(Held& held, Keeps keeps, Refuse refuse) {
  held.drop_if([&](const auto& op) {
    if (!keeps(op)) return false;
    if (op.accepted->fenced) refuse(op);
    return true;
  });
}

// How the PG of a backoff is now.
struct PgNow {
  bool ours = false;    // we are its primary, by our map
  bool serves = false;  // active, and may serve reads
  bool waits = false;   // ops held for the PG are yet to run: those come first
};

template <typename Conn, typename Pg, typename Object>
class Backoffs {
 public:
  struct Backoff {
    uint64_t id = 0;
    std::shared_ptr<Conn> conn;
    Pg pg;
    Object begin, end;     // from begin up to, not including, end; the same: one object
    uint32_t map = 0;      // the ops wait for this map, too
    bool crowded = false;  // the whole PG, for the number of its objects
    bool acked = false, over = false;

    bool one() const { return begin == end; }
    bool contains(const Pg& p, const Object& o) const {  // the client's rule
      return p == pg && (o == begin || (begin < o && o < end));
    }
  };

  // Those of one core. A client's connection can have some from several, and
  // knows them by their ids alone: so no two cores give the same one.
  // most: for objects of one PG, for each client.
  Backoffs(unsigned core, unsigned cores, size_t most = 64) : next_(core), step_(cores), most_(most) {}

  bool empty() const { return ids_.empty(); }
  size_t size() const { return ids_.size(); }
  bool any_in(const Pg& pg) const { return pgs_.count(pg); }

  // The client was told to keep this op: drop it.
  bool blocks(const Conn* c, const Pg& pg, const Object& o) const {
    auto p = pgs_.find(pg);
    if (p == pgs_.end()) return false;
    if (auto w = p->second.whole.find(c); w != p->second.whole.end() && w->second.contains(pg, o)) return true;
    auto of = p->second.objects.find(o);
    return of != p->second.objects.end() && of->second.count(c);
  }
  // It has as many as it may for objects of this PG: use one for all of it.
  bool crowded(const Conn* c, const Pg& pg) const {
    auto p = pgs_.find(pg);
    if (p == pgs_.end()) return false;
    auto n = p->second.count.find(c);
    return n != p->second.count.end() && n->second.all >= most_;
  }
  // b (id, acked and over are set here) is to be sent to the client: valid
  // until the next change. Null if it has one like that.
  const Backoff* add(Backoff b) {
    b.id = next_;
    b.acked = b.over = false;
    const Conn* c = b.conn.get();
    const At at{c, b.pg, b.begin, b.one()};
    auto& p = pgs_[b.pg];
    auto& of = at.one ? p.objects[b.begin] : p.whole;
    auto [it, is_new] = of.emplace(c, std::move(b));
    if (!is_new) return nullptr;
    if (at.one) {
      auto& n = p.count[c];
      ++n.all;
      ++n.open;
    }
    ids_.emplace(next_, at);
    next_ += step_;
    return &it->second;
  }
  // The client has it. True if it may go on already: *b is what to tell it.
  bool ack(const Conn* c, uint64_t id, Backoff* b) {
    auto it = ids_.find(id);
    if (it == ids_.end() || it->second.conn != c) return false;  // (an id of another client: ignored)
    Backoff& mine = find(it->second);
    mine.acked = true;
    if (!mine.over) return false;
    *b = take(it);
    return true;
  }

  // Those for which ready(b, open) says that ops can run: the ones to tell now.
  // The others are told as soon as they acknowledge. open: how many the client
  // has for objects of the PG that are not over. Of all PGs, of one, or for one
  // object that is there now.
  template <typename F>
  std::vector<Backoff> release(F ready) {
    std::vector<Backoff> go;
    for (auto& pg : pgs()) release_in(pg, ready, go);
    return go;
  }
  template <typename F>
  std::vector<Backoff> release(const Pg& pg, F ready) {
    std::vector<Backoff> go;
    release_in(pg, ready, go);
    return go;
  }
  template <typename F>
  std::vector<Backoff> release(const Pg& pg, const Object& o, F ready) {
    std::vector<Backoff> go;
    auto p = pgs_.find(pg);
    if (p == pgs_.end()) return go;
    auto of = p->second.objects.find(o);
    if (of == p->second.objects.end()) return go;
    std::vector<uint64_t> look, whole;
    for (auto& [c, b] : of->second) {
      look.push_back(b.id);
      if (auto w = p->second.whole.find(c); w != p->second.whole.end() && w->second.crowded)
        whole.push_back(w->second.id);
    }
    for (auto* ids : {&look, &whole})
      for (uint64_t id : *ids) settle(id, ready, go);
    return go;
  }
  std::vector<Pg> pgs() const {
    std::vector<Pg> v;
    for (auto& [pg, p] : pgs_) v.push_back(pg);
    return v;
  }
  // The rule for ready. epoch: our map's. missing(o): a shard misses it.
  // held(o): ops for it are held here, and come first.
  template <typename Missing, typename Held>
  bool may_go_on(const Backoff& b, size_t open, uint32_t epoch, PgNow pg, Missing missing, Held held) const {
    if (b.map && epoch < b.map) return false;
    if (!pg.ours) return true;  // the client sends them to another OSD, or fails them
    if (!pg.serves) return false;
    if (b.one()) return !missing(b.begin) && !held(b.begin);
    return !pg.waits && (!b.crowded || open <= most_ / 2);
  }

  // The connection is closed: the client has forgotten its backoffs, too.
  void forget(const Conn* c) {
    for (auto it = ids_.begin(); it != ids_.end();) {
      auto next = std::next(it);
      if (it->second.conn == c) take(it);
      it = next;
    }
  }

 private:
  struct At {
    const Conn* conn;
    Pg pg;
    Object begin;
    bool one;
  };
  struct Count {
    size_t all = 0, open = 0;  // for objects; open: not over
  };
  using ByConn = std::map<const Conn*, Backoff>;
  struct OfPg {
    ByConn whole;
    std::map<Object, ByConn> objects;
    std::map<const Conn*, Count> count;
  };
  using Ids = std::map<uint64_t, At>;

  Backoff& find(const At& at) {
    auto& p = pgs_.at(at.pg);
    return at.one ? p.objects.at(at.begin).at(at.conn) : p.whole.at(at.conn);
  }
  Backoff take(typename Ids::iterator it) {
    const At at = std::move(it->second);
    ids_.erase(it);
    auto p = pgs_.find(at.pg);
    Backoff b;
    if (at.one) {
      auto of = p->second.objects.find(at.begin);
      auto mine = of->second.find(at.conn);
      b = std::move(mine->second);
      of->second.erase(mine);
      if (of->second.empty()) p->second.objects.erase(of);
      auto n = p->second.count.find(at.conn);
      n->second.open -= !b.over;
      if (!--n->second.all) p->second.count.erase(n);
    } else {
      auto mine = p->second.whole.find(at.conn);
      b = std::move(mine->second);
      p->second.whole.erase(mine);
    }
    if (p->second.whole.empty() && p->second.objects.empty()) pgs_.erase(p);
    return b;
  }
  template <typename F>
  void settle(uint64_t id, F& ready, std::vector<Backoff>& go) {
    auto it = ids_.find(id);
    Backoff& b = find(it->second);
    auto& count = pgs_.at(b.pg).count;
    auto n = count.find(b.conn.get());
    if (!b.over && ready(std::as_const(b), n == count.end() ? 0 : n->second.open)) {
      b.over = true;
      if (b.one()) --n->second.open;
    }
    if (b.over && b.acked) go.push_back(take(it));
  }
  // The objects first: a whole PG can wait for them.
  template <typename F>
  void release_in(const Pg& pg, F& ready, std::vector<Backoff>& go) {
    auto p = pgs_.find(pg);
    if (p == pgs_.end()) return;
    std::vector<uint64_t> look;
    for (auto& [o, of] : p->second.objects)
      for (auto& [c, b] : of) look.push_back(b.id);
    for (auto& [c, b] : p->second.whole) look.push_back(b.id);
    for (uint64_t id : look) settle(id, ready, go);
  }

  uint64_t next_;
  const uint64_t step_;
  const size_t most_;
  std::map<Pg, OfPg> pgs_;
  Ids ids_;
};

}  // namespace nvosd::osd
