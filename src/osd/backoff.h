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
#pragma once

#include <cstdint>
#include <list>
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

template <typename Conn, typename Pg, typename Object>
class Backoffs {
 public:
  struct Backoff {
    uint64_t id = 0;
    std::shared_ptr<Conn> conn;
    Pg pg;
    Object begin, end;  // from begin up to, not including, end; the same: one object
    uint32_t map = 0;   // the ops wait for this map, too
    bool acked = false, over = false;

    bool one() const { return begin == end; }
    bool contains(const Pg& p, const Object& o) const {  // the client's rule
      return p == pg && (o == begin || (begin < o && o < end));
    }
  };

  // ids: first, first + step...: a client's connection can have some from
  // several cores.
  explicit Backoffs(uint64_t first = 0, uint64_t step = 1) : next_(first), step_(step) {}

  bool empty() const { return all_.empty(); }
  size_t size() const { return all_.size(); }

  // The client was told to keep this op: drop it.
  bool blocks(const Conn* c, const Pg& pg, const Object& o) const {
    for (auto& b : all_)
      if (b.conn.get() == c && b.contains(pg, o)) return true;
    return false;
  }
  // To be sent to the client; valid until the next change.
  const Backoff& add(std::shared_ptr<Conn> c, Pg pg, Object begin, Object end, uint32_t map) {
    all_.push_back({next_, std::move(c), std::move(pg), std::move(begin), std::move(end), map});
    next_ += step_;
    return all_.back();
  }
  void cancel_last() { all_.pop_back(); }  // the one just added: it was not sent
  // The client has it. True if it may go on already: *b is what to tell it.
  bool ack(const Conn* c, uint64_t id, Backoff* b) {
    for (auto it = all_.begin(); it != all_.end(); ++it) {
      if (it->id != id || it->conn.get() != c) continue;  // (an id of another client: ignored)
      it->acked = true;
      if (!it->over) return false;
      *b = std::move(*it);
      all_.erase(it);
      return true;
    }
    return false;
  }
  // Those for which ready(b) says that ops can run: the ones to tell now. The
  // others are told as soon as they acknowledge.
  template <typename F>
  std::vector<Backoff> release(F ready) {
    std::vector<Backoff> go;
    for (auto it = all_.begin(); it != all_.end();) {
      if (!it->over && ready(*it)) it->over = true;
      if (it->over && it->acked) {
        go.push_back(std::move(*it));
        it = all_.erase(it);
      } else {
        ++it;
      }
    }
    return go;
  }
  // The connection is closed: the client has forgotten its backoffs, too.
  void forget(const Conn* c) {
    all_.remove_if([c](const Backoff& b) { return b.conn.get() == c; });
  }

 private:
  uint64_t next_;
  const uint64_t step_;
  std::list<Backoff> all_;
};

}  // namespace nvosd::osd
