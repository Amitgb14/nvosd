#include "osd/push.h"
#include "osd/peer_room.h"
#include "rt/reactor.h"

#include "common/ceph_crypto.h"
#include "include/encoding.h"
#include "store/ceph_txn.h"

namespace nvosd::osd {

bool is_at_version(const PushOp& p, uint64_t version) {
  auto it = p.attrset.find(store::kVersionAttr);
  if (it == p.attrset.end()) return false;
  try {
    uint64_t v;
    auto q = it->second.cbegin();
    ceph::decode(v, q);
    return v == version;
  } catch (const ceph::buffer::error&) {
    return false;
  }
}

void replace_data(const PushOp& p, const coll_t& c, const ghobject_t& o, ceph::os::Transaction& t) {
  t.truncate(c, o, 0);
  uint64_t pos = 0;
  for (auto i = p.data_included.begin(); i != p.data_included.end(); ++i) {
    ceph::bufferlist bl;
    bl.substr_of(p.data, pos, i.get_len());
    pos += i.get_len();
    t.write(c, o, i.get_start(), i.get_len(), bl);
  }
  t.truncate(c, o, p.recovery_info.size);
}

rt::Task<PushOp> read_push(store::Store& store, hobject_t oid, eversion_t v, int* err) {
  *err = 0;
  PushOp p;
  p.soid = oid;
  p.version = v;
  p.recovery_info.soid = oid;
  p.recovery_info.version = v;
  p.before_progress.first = true;
  p.after_progress.data_complete = p.after_progress.omap_complete = true;
  store::OnodeRef on;
  co_await store.read_index([&] {
    p.omap_entries.clear();
    on = store.lookup(oid);
    if (on) p.omap_entries = store.omap_all(*on);
  });
  if (!on) {
    p.attrset[kAbsentAttr];
    co_return p;
  }
  const uint64_t size = on->size;
  p.recovery_info.size = size;
  for (auto& [k, val] : on->xattrs) p.attrset[k] = val;
  ceph::bufferlist ver;
  ceph::encode(uint64_t(on->version), ver);
  p.attrset[store::kVersionAttr] = std::move(ver);
  p.omap_header = on->omap_header;
  interval_set<uint64_t> ranges;
  for (auto& [off, e] : on->extents)
    if (off < size) ranges.union_insert(off, std::min<uint64_t>(e.len, size - off));
  // `on` may change across the read below: everything is copied above.
  if (!ranges.empty()) {
    ceph::bufferlist all;
    int r = co_await store.read_verify(oid, &all);
    if (r == 0 && all.length() != size) r = -EIO;
    if (r < 0) {
      p = PushOp();
      p.soid = oid;
      p.attrset[kAbsentAttr];
      bool there = false;  // else removed while we read it
      co_await store.read_index([&] { there = store.lookup(oid) != nullptr; });
      if (there) {
        p.attrset[kReadErrorAttr];
        *err = r;
      }
      co_return p;
    }
    for (auto i = ranges.begin(); i != ranges.end(); ++i) {
      ceph::bufferlist bl;
      bl.substr_of(all, i.get_start(), i.get_len());
      p.data.claim_append(bl);
    }
  }
  p.data_included = std::move(ranges);
  co_return p;
}

hobject_t recovery_temp(const hobject_t& oid, uint64_t serial) {
  ceph::bufferlist name;
  name.append(oid.to_str() + " " + std::to_string(serial));
  return oid.make_temp_hobject(ceph::crypto::digest<ceph::crypto::SHA1>(name).to_str());
}

namespace {

using T = ceph::os::Transaction;
using store::Txn;

// One object's writes, cut into transactions.
class Pieces {
 public:
  Pieces(const coll_t& c, const ghobject_t& o, uint64_t piece, uint64_t max, std::vector<T>* out)
      : c_(c), o_(o), op_(Txn::op_bytes(o)), piece_(piece), max_(max), out_(out) {}

  bool write(const PushOp& p) {
    next(2 * op_);
    cur_.remove(c_, o_);
    cur_.touch(c_, o_);
    // The most blocks for which there is surely room.
    const uint64_t room = piece_ - std::min(piece_, Txn::kRecordBase + op_);
    const uint64_t blocks = std::clamp<uint64_t>(room / (op_ + 4), 2, 1025) - 1;
    uint64_t pos = 0;
    for (auto i = p.data_included.begin(); i != p.data_included.end(); ++i)
      for (uint64_t done = 0; done < i.get_len();) {
        const uint64_t n = std::min(i.get_len() - done, blocks * 4096);
        if (!next(op_ + Txn::write_bytes(o_, n))) return false;
        ceph::bufferlist bl;
        bl.substr_of(p.data, pos, n);
        cur_.write(c_, o_, i.get_start() + done, n, bl);
        pos += n;
        done += n;
      }
    next(op_);
    cur_.truncate(c_, o_, p.recovery_info.size);
    for (auto& [k, v] : p.attrset) {
      if (!next(op_ + k.size() + v.length())) return false;
      ceph::bufferlist bl = v;
      cur_.setattr(c_, o_, k, bl);
    }
    if (p.omap_header.length()) {
      if (!next(op_ + p.omap_header.length())) return false;
      cur_.omap_setheader(c_, o_, p.omap_header);
    }
    for (auto& [k, v] : p.omap_entries) {
      const uint64_t n = Txn::kPairBytes + k.size() + v.length();
      if (keys_.empty() || used_ + n > piece_) {  // an op for the keys to come
        keys_done();
        if (!next(op_ + n)) return false;
      } else {
        used_ += n;
      }
      keys_.emplace_hint(keys_.end(), k, v);
    }
    keys_done();
    done();
    return true;
  }

 private:
  // Room for n bytes more, in this transaction or in a new one.
  bool next(uint64_t n) {
    if (used_ + n > piece_) done();
    used_ += n;
    return used_ <= max_;
  }
  void keys_done() {
    if (!keys_.empty()) cur_.omap_setkeys(c_, o_, keys_);
    keys_.clear();
  }
  void done() {
    if (!cur_.empty()) out_->push_back(std::move(cur_));
    cur_ = T();
    used_ = Txn::kRecordBase;
  }

  const coll_t& c_;
  const ghobject_t o_;
  const uint64_t op_, piece_, max_;
  std::vector<T>* out_;
  T cur_;
  uint64_t used_ = Txn::kRecordBase;
  std::map<std::string, ceph::bufferlist> keys_;
};

}  // namespace

bool place_pushes(const std::vector<const PushOp*>& pushes, const coll_t& c, shard_id_t shard,
                  uint64_t piece, uint64_t max, std::vector<T>* before,
                  std::vector<hobject_t>* temps, T* t) {
  auto g = [&](const hobject_t& o) { return ghobject_t(o, ghobject_t::NO_GEN, shard); };
  // All in one, the usual case (with no limit to a piece there is just one).
  std::vector<T> parts;
  for (auto* p : pushes)
    if (!Pieces(c, g(p->soid), UINT64_MAX, UINT64_MAX, &parts).write(*p)) return false;
  T all;
  for (auto& x : parts) all.append(x);
  if (store::fits_in_record(all, piece)) {
    t->append(all);
    return true;
  }
  parts.clear();
  thread_local uint64_t serial = 0;
  std::vector<hobject_t> names;
  for (auto* p : pushes) {
    names.push_back(recovery_temp(p->soid, ++serial));
    if (!Pieces(c, g(names.back()), piece, max, &parts).write(*p)) return false;
  }
  for (auto& x : parts) before->push_back(std::move(x));
  for (size_t i = 0; i < pushes.size(); ++i) {
    t->remove(c, g(pushes[i]->soid));
    t->collection_move_rename(c, g(names[i]), c, g(pushes[i]->soid));
  }
  *temps = std::move(names);
  return true;
}

rt::Task<int> remove_pieces(store::Store& store, std::vector<hobject_t> temps) {
  Txn t;
  for (auto& o : temps) t.remove(o);
  co_return co_await store.commit(std::move(t));
}

bool room_now(const store::Store& store, T& t, uint64_t leave, const RoomLine* line) {
  store::Need n = store::need_at_most(t);
  n.removes = false;  // (what it replaces: it is no delete, for which there is always room)
  return (!line || line->lets_pass(n.size())) && store.has_room(beside(n, leave));
}

rt::Task<int> room_for_push(store::Store& store, T& t, Leave leave, std::function<bool()> live,
                            std::chrono::milliseconds wait, RoomLine* line, bool front) {
  if (room_now(store, t, leave(), line)) {
    if (line) line->passes(store::need_at_most(t).size());
    co_return 0;
  }
  Txn txn;
  if (int r = store::from_ceph(t, &txn, nullptr); r < 0) co_return r;
  std::optional<rt::Clock::time_point> until;
  RoomLine alone;
  RoomLine::Place place(line ? *line : alone);
  for (;;) {
    store::Need need = co_await store.need(txn);
    need.set_log(0);
    need.removes = false;
    const int r = co_await own_room(place, store, need, leave, rt::Clock::now(), &until,
                                    [](auto d) { return rt::Reactor::current().sleep_for(d); }, wait, {}, front);
    if (r < 0 && r != -EAGAIN) co_return r;
    if (!live()) co_return -ERESTART;
    if (r == 0) co_return 0;
  }
}

int64_t bytes_added(const store::Store& store, const std::vector<PushOp>& pushes) {
  int64_t n = 0;
  for (auto& p : pushes) {
    if (is_absent(p)) continue;
    n += p.data.length();
    if (const auto on = store.lookup(p.soid)) n -= on->size;
  }
  return n;
}

rt::Task<std::chrono::milliseconds> wait_for_turn(PiecesTurn& turn, std::chrono::milliseconds wait) {
  const auto until = rt::Clock::now() + wait;
  co_await turn.mutex.lock();
  if (!turn.refused) co_return wait;
  co_return std::max(std::chrono::milliseconds(0),
                     std::chrono::duration_cast<std::chrono::milliseconds>(until - rt::Clock::now()));
}

rt::Task<int> store_pieces(store::Store& store, std::vector<T> before,
                           std::vector<hobject_t> temps, Leave leave, std::function<bool()> live,
                           std::chrono::milliseconds wait, RoomLine* line) {
  int r = 0;
  bool first = true;
  for (auto& b : before) {
    Txn t;
    r = co_await room_for_push(store, b, leave, live, wait, line, !std::exchange(first, false));
    if (r == 0) r = store::from_ceph(b, &t, nullptr);
    b = T();  // (its data is in t now)
    if (r == 0) r = co_await store.commit(std::move(t));
    if (r == 0 && !live()) r = -ERESTART;
    if (r < 0) break;
  }
  if (r == 0 || r == -ESHUTDOWN) co_return r;
  const int removed = co_await remove_pieces(store, temps);
  // (There is always room to remove something, see Store::Impl::have_room. If not,
  // the caller must not take it for a push without room.)
  co_return removed == -ENOSPC ? -EIO : removed < 0 ? removed : r;
}

std::vector<std::optional<uint64_t>> stored_versions(const store::Store& store,
                                                     const std::vector<const PushOp*>& pushes) {
  std::vector<std::optional<uint64_t>> v;
  for (auto* p : pushes) {
    auto& version = v.emplace_back();
    if (auto on = store.lookup(p->soid)) version = on->version;
  }
  return v;
}

rt::Task<int> remove_recovery_temps(store::Store& store) {
  // Temp pools come before all others: pool n's is -2 - n.
  hobject_t next = hobject_t(object_t(), "", 0, 0, INT64_MIN, "");
  const hobject_t end(object_t(), "", 0, 0, -1, "");
  int removed = 0;
  while (next < end) {
    auto objs = co_await store.list(next, end, 256, &next);
    if (objs.empty()) break;
    store::Txn t;
    for (auto& o : objs) t.remove(o);
    if (int r = co_await store.commit(std::move(t)); r < 0) co_return r;
    removed += int(objs.size());
  }
  co_return removed;
}

}  // namespace nvosd::osd
