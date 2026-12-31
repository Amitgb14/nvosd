// One client message's view of its object, shared by the op loop
// (Osd::do_ops) and object-class methods (objclass.cc).
//
// Like Ceph (replicated pools): existence and size reflect the message's
// earlier ops; what clients and class methods read of data, omap and xattrs
// is the object as it was before the message. Every change goes into one Ceph transaction (what the replicas
// get) and is applied to the local store from it.
#pragma once

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "messages/MOSDOp.h"
#include "net/msgr2.h"
#include "os/Transaction.h"
#include "include/interval_set.h"
#include "osd/cls_lock.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osd/pg.h"
#include "osd/pg_stats.h"
#include "osd/prior_version.h"
#include "osd/write_limits.h"
#include "store/ceph_txn.h"
#include "store/store.h"

namespace nvosd::osd {

// User xattrs are stored with Ceph's "_" prefix.
inline std::string user_attr(const std::string& name) { return "_" + name; }

// Snapshots: the head object holds the object's SnapSet (Ceph's type);
// each clone is the object at hobject snap = clone id. A head deleted
// while clones remain stays as a whiteout (no data, not visible) that
// keeps the SnapSet.
inline constexpr const char* kSnapsetAttr = "@snapset";
inline constexpr const char* kWhiteoutAttr = "@whiteout";

inline SnapSet load_snapset(const store::OnodeRef& on) {
  SnapSet ss;
  if (on)
    if (auto it = on->xattrs.find(kSnapsetAttr); it != on->xattrs.end()) {
      auto p = it->second.cbegin();
      ss.decode(p);
    }
  return ss;
}
// Of a copy that a scrub looks at: none if it cannot be read.
template <typename Attrs>
SnapSet snapset_of(const Attrs& attrs) {
  SnapSet ss;
  if (auto it = attrs.find(kSnapsetAttr); it != attrs.end()) try {
      auto p = it->second.cbegin();
      ss.decode(p);
    } catch (const ceph::buffer::error&) {
      return SnapSet();
    }
  return ss;
}
// Whether its SnapSet can be read, and has no clones. (Damaged: nobody knows.)
template <typename Attrs>
bool says_no_clones(const Attrs& attrs) {
  const auto it = attrs.find(kSnapsetAttr);
  if (it == attrs.end()) return false;
  try {
    SnapSet ss;
    auto p = it->second.cbegin();
    ss.decode(p);
    return ss.clones.empty();
  } catch (const ceph::buffer::error&) {
    return false;
  }
}
// A whiteout that is there for nothing.
template <typename Attrs>
bool is_empty_whiteout(const Attrs& attrs) {
  return attrs.count(kWhiteoutAttr) && says_no_clones(attrs);
}
inline bool is_whiteout(const store::OnodeRef& on) {
  return on && on->xattrs.count(kWhiteoutAttr);
}
// What a write is to know of the object as it is (null: none).
inline PG::WriteInfo before_write(const store::OnodeRef& on) {
  PG::WriteInfo w;
  if (!on) return w;
  w.whiteout = is_whiteout(on);
  w.existed = !w.whiteout;
  w.old_size = w.existed ? on->size : 0;
  w.old_user_version = on->version;
  const auto it = on->xattrs.find(kMtimeAttr);
  const auto v = stored_version(it == on->xattrs.end() ? nullptr : &it->second, on->version);
  w.damaged = !v;
  if (v) w.old_version = *v;
  return w;
}
// The object at snapshot s: *out = CEPH_NOSNAP for the head, else the
// clone id; -ENOENT if the object did not exist at s. As Ceph's
// find_object_context.
inline int resolve_snap(const SnapSet& ss, bool head_exists, snapid_t s, snapid_t* out) {
  if (s == CEPH_NOSNAP || s > ss.seq) {
    if (!head_exists) return -ENOENT;
    *out = CEPH_NOSNAP;
    return 0;
  }
  auto it = std::lower_bound(ss.clones.begin(), ss.clones.end(), s);
  if (it == ss.clones.end()) return -ENOENT;
  auto cs = ss.clone_snaps.find(*it);
  if (cs == ss.clone_snaps.end() || std::find(cs->second.begin(), cs->second.end(), s) == cs->second.end())
    return -ENOENT;
  *out = *it;
  return 0;
}

struct WatchConnect {
  uint64_t cookie = 0;
  uint32_t timeout = 0;
  bool will_ping = false;
};
struct NotifyReq {
  uint64_t cookie = 0;  // the notifier's
  uint64_t notify_id = 0;
  uint32_t timeout = 0;
  ceph::bufferlist payload;
};
struct NotifyAck {
  uint64_t notify_id = 0;
  std::optional<uint64_t> watch_cookie;
  ceph::bufferlist reply;
};

class OpCtx {
 public:
  OpCtx(store::Store& store, CephContext* cct, const OSDMap& map, spg_t pgid, MOSDOp& m,
        std::shared_ptr<net::Msgr2Conn> conn, ObjectStore::Transaction& t, PG::WriteInfo& wi)
      : store(store), cct(cct), map(map), m(m), conn(std::move(conn)), oid(m.get_hobj()),
        on(store.lookup(oid)), t_(t), c_(pgid),
        g_(oid, ghobject_t::NO_GEN, pgid.shard), wi(wi) {
    snapset = load_snapset(on);
    whiteout_ = is_whiteout(on);
    exists = on != nullptr && !whiteout_;
    size = exists ? on->size : 0;
    user_version = on ? on->version : 0;
    wi = before_write(on);
  }

  store::Store& store;
  CephContext* cct;
  const OSDMap& map;
  MOSDOp& m;
  std::shared_ptr<net::Msgr2Conn> conn;
  const hobject_t oid;
  const store::OnodeRef on;  // before the message
  const WriteLimits limits{cct->_conf};

  bool may_write = true;  // by its ops and class methods, whether they do or not
  bool exists = false;
  uint64_t size = 0;
  SnapSet snapset;  // the head's (changes go in at finish_snaps)
  uint64_t user_version = 0;
  bool writes = false;
  uint64_t data_writes = 0;  // write ops, for stats
  bool read_error = false;   // some of the object's data could not be read
  double store_read_us = 0;  // in the store's read() (with g_lat_enabled)

  // Effects that take place once the message has succeeded.
  std::vector<WatchConnect> watch_connects;
  std::vector<uint64_t> unwatches;  // cookies
  std::vector<NotifyReq> notifies;
  std::vector<NotifyAck> notify_acks;

  // ---- what class methods ask for, as ceph-osd has it
  // The ops of the message done so far, and with them those that class methods made: every
  // cls_cxx_* call that did not fail is one. Classes make keys of it (cls_log, the
  // gateway's bucket index), so two calls that change the object must not see the same number.
  int subops = 0;
  // The user version of the PG's last write when the message began. (Others in the PG since
  // then do not matter: keys are the object's own, whose next write gets a version above it.)
  uint64_t pg_user_version = 0;
  uint64_t current_version() const { return std::max(pg_user_version, user_version); }
  // The object before the message, with what nvosd knows of it: its name, size, versions,
  // time, and whether it is there. An object that is not has size and versions 0 (one of
  // which only clones are left keeps its versions). Not in it: watchers, digests, the
  // last request and the truncate sequence.
  const object_info_t& object_info() {
    if (info_) return *info_;
    object_info_t& oi = info_.emplace(oid);
    if (!on) return oi;
    oi.user_version = on->version;
    oi.version = wi.old_version;
    if (!wi.damaged) {
      auto p = on->xattrs.find(kMtimeAttr)->second.cbegin();
      oi.mtime.decode(p);
    }
    if (is_whiteout(on)) {
      oi.set_flag(object_info_t::FLAG_WHITEOUT);
    } else {
      oi.size = on->size;
      if (on->has_omap) oi.set_flag(object_info_t::FLAG_OMAP);
    }
    return oi;
  }

  // ---- metadata
  // An xattr as a client's op or a class method reads it: as it was before the message,
  // whatever that did since, a delete too. The S3 gateway deletes an upload's object and
  // then checks its version (an xattr) in one message. -ENOENT: there was no object;
  // -ENODATA: no such xattr. Of a deleted object with clones the head is still there, a
  // whiteout without xattrs: a message that may write finds that, one that only reads finds
  // no object.
  bool no_attrs() const { return !on || (is_whiteout(on) && !may_write); }
  int read_attr(const std::string& n, ceph::bufferlist* out) const {  // store name
    if (no_attrs()) return -ENOENT;
    auto it = on->xattrs.find(n);
    if (it == on->xattrs.end()) return -ENODATA;
    *out = it->second;
    return 0;
  }
  int read_attrs(std::map<std::string, ceph::bufferlist>* out) const {  // the clients' names
    out->clear();
    if (no_attrs()) return -ENOENT;
    for (auto& [k, v] : on->xattrs)
      if (k.size() > 1 && k[0] == '_') out->emplace(k.substr(1), v);
    return 0;
  }
  // As they are by now, for nvosd itself.
  std::optional<ceph::bufferlist> getattr(const std::string& n) const {  // store name
    if (auto it = attr_changes_.find(n); it != attr_changes_.end()) return it->second;
    if (attrs_cleared_ || !on) return std::nullopt;
    auto it = on->xattrs.find(n);
    if (it == on->xattrs.end()) return std::nullopt;
    return it->second;
  }
  std::map<std::string, ceph::bufferlist> user_attrs() const {
    std::map<std::string, ceph::bufferlist> out;
    if (on && !attrs_cleared_)
      for (auto& [k, v] : on->xattrs)
        if (k.size() > 1 && k[0] == '_') out[k.substr(1)] = v;
    for (auto& [k, v] : attr_changes_) {
      if (k.size() < 2 || k[0] != '_') continue;
      if (v) out[k.substr(1)] = *v;
      else out.erase(k.substr(1));
    }
    return out;
  }
  utime_t mtime() const {
    utime_t t;
    if (auto v = getattr(kMtimeAttr)) {
      auto p = v->cbegin();
      t.decode(p);
    }
    return t;
  }

  // ---- changes (those that return a result refuse what is over a limit, with
  // nothing changed; for class methods too)
  void touch() {
    if (!exists) t_.touch(c_, g_);
    if (whiteout_) {
      t_.rmattr(c_, g_, kWhiteoutAttr);
      whiteout_ = false;
    }
    exists = writes = true;
  }
  int create(bool excl) {
    if (exists && excl) return -EEXIST;
    touch();
    return 0;
  }
  int setattr(const std::string& n, ceph::bufferlist v) {  // a user_attr()
    if (int r = limits.check_attr(n.size() - 1, v.length()); r < 0) return r;
    touch();
    t_.setattr(c_, g_, n, v);
    attr_changes_[n] = std::move(v);
    return 0;
  }
  void rmattr(const std::string& n) {
    t_.rmattr(c_, g_, n);
    attr_changes_[n] = std::nullopt;
    writes = true;
  }
  void remove() {
    modified(0, std::max(size, wi.old_size));
    t_.remove(c_, g_);
    whiteout_ = false;
    exists = false;
    size = 0;
    attrs_cleared_ = omap_cleared_ = true;
    attr_changes_.clear();
    writes = true;
    // Its attribute went with the head. If a later op of the message creates
    // the object again, the new head must know the clones.
    snapset_dirty_ = true;
  }
  int write(uint64_t off, ceph::bufferlist d) {
    uint64_t len = d.length();
    if (int r = limits.check_extent(off, len); r < 0) return r;
    touch();
    if (len) {
      t_.write(c_, g_, off, len, d);
      modified(off, len);
    }
    size = std::max<uint64_t>(size, off + len);
    exists = writes = true;
    wi.bytes_written += len;
    ++data_writes;
    return 0;
  }
  // len bytes, data over and over (len: a multiple of its length).
  int write_same(uint64_t off, uint64_t len, const ceph::bufferlist& data) {
    if (int r = limits.check_extent(off, len); r < 0) return r;
    if (limits.message && len > limits.message) return -OSD_WRITETOOBIG;
    if (int r = limits.check_made(len, made_); r < 0) return r;
    made_ += len;
    // In one buffer: a list of `data` over and over takes far more than len.
    ceph::bufferptr p = ceph::buffer::create_page_aligned(len);
    // Once, then what is there again and again: a unit can be one byte.
    uint64_t done = std::min<uint64_t>(len, data.length());
    data.begin().copy(done, p.c_str());
    for (uint64_t n; done < len; done += n) {
      n = std::min(done, len - done);
      memcpy(p.c_str() + done, p.c_str(), n);
    }
    ceph::bufferlist d;
    d.append(std::move(p));
    return write(off, std::move(d));
  }
  int write_full(ceph::bufferlist d) {
    if (int r = limits.check_extent(0, d.length()); r < 0) return r;
    if (exists) {
      t_.truncate(c_, g_, 0);
      modified(0, size);
    }
    size = 0;
    return write(0, std::move(d));
  }
  int truncate(uint64_t s) {
    if (int r = limits.check_extent(s, 0); r < 0) return r;
    if (s < size) modified(s, size - s);
    t_.truncate(c_, g_, s);
    size = s;
    writes = true;
    return 0;
  }
  int zero(uint64_t off, uint64_t len) {
    if (int r = limits.check_extent(off, len); r < 0) return r;
    if (off >= size) return 0;
    len = std::min(len, size - off);
    if (int r = limits.check_made(len, made_); r < 0) return r;
    made_ += len;
    ceph::bufferlist z;
    z.append_zero(len);
    wi.bytes_written += z.length();
    modified(off, z.length());
    t_.write(c_, g_, off, z.length(), z);
    writes = true;
    return 0;
  }

  // ---- data reads (state before the message)
  int read_now(uint64_t off, uint64_t len, ceph::bufferlist* out) {
    if (!exists) return -ENOENT;
    if (!on) return 0;
    uint64_t end = std::min(size, on->size);
    if (off >= end) return 0;
    const int r = store.read_now(oid, off, std::min(len, end - off), out);
    read_error |= r == -EIO;
    return r;
  }

  // ---- omap (reads: state before the message)
  // They block for index pages that are not in memory: in a coroutine, run
  // them under store.read_index() (they start afresh each time).
  bool omap_get(const std::string& key, ceph::bufferlist* value) const {
    value->clear();
    return on && !omap_cleared_ && store.omap_get(*on, key, value);
  }
  ceph::bufferlist omap_header() const {
    return (on && !omap_cleared_) ? on->omap_header : ceph::bufferlist();
  }
  // Keys after start_after (with the prefix, if any), at most max.
  void omap_range(const std::string& start_after, const std::string& prefix, uint64_t max,
                  std::map<std::string, ceph::bufferlist>* vals, std::set<std::string>* keys,
                  bool* more) const {
    uint64_t n = 0;
    *more = false;
    if (vals) vals->clear();
    if (keys) keys->clear();
    if (!on || omap_cleared_) return;
    const bool at_prefix = !prefix.empty() && prefix > start_after;
    // (Nothing comes before the empty key: start there with no start_after.)
    store.omap_scan(*on, at_prefix ? prefix : start_after, !at_prefix,
                    [&](std::string_view k, std::string_view v) {
                      if (!k.starts_with(prefix)) return false;
                      if (n == max) {
                        *more = true;
                        return false;
                      }
                      if (vals) vals->try_emplace(vals->end(), std::string(k))->second.append(v);
                      if (keys) keys->emplace_hint(keys->end(), k);
                      ++n;
                      return true;
                    });
  }
  void omap_set(const std::map<std::string, ceph::bufferlist>& kv) {
    touch();
    t_.omap_setkeys(c_, g_, kv);
  }
  void omap_rm(const std::set<std::string>& keys) {
    t_.omap_rmkeys(c_, g_, keys);
    writes = true;
  }
  void omap_rm_range(const std::string& first, const std::string& last) {
    t_.omap_rmkeyrange(c_, g_, first, last);
    writes = true;
  }
  void omap_clear() {
    t_.omap_clear(c_, g_);
    writes = true;
  }
  void omap_set_header(const ceph::bufferlist& h) {
    touch();
    t_.omap_setheader(c_, g_, h);
  }

  // Rollback to snapshot s (CEPH_OSD_OP_ROLLBACK).
  int rollback(snapid_t s) {
    snapid_t target;
    int r = resolve_snap(snapset, wi.existed && !is_whiteout(on), s, &target);
    if (r == -ENOENT) {  // the object did not exist at s
      if (exists) remove();
      return 0;
    }
    if (target == CEPH_NOSNAP) return 0;  // the head has not changed since s
    hobject_t coid = oid;
    coid.snap = target;
    // The newest clone still shares with the head what has not changed since the target:
    // what each clone from there on shares with the next. As Ceph's _do_rollback_to.
    interval_set<uint64_t> same;
    if (size) same.insert(0, size);
    for (auto cid : snapset.clones) {
      if (cid < target) continue;
      interval_set<uint64_t> both;
      if (const auto ov = snapset.clone_overlap.find(cid); ov != snapset.clone_overlap.end())
        both.intersection_of(same, ov->second);
      same = std::move(both);
    }
    interval_set<uint64_t> changed;
    if (size) changed.insert(0, size);
    changed.subtract(same);
    modified_.union_of(changed);
    touch();
    t_.clone(c_, ghobject_t(coid, ghobject_t::NO_GEN, g_.shard_id), g_);
    size = snapset.clone_size[target];
    attrs_cleared_ = true;  // the clone's attrs now (not tracked here)
    attr_changes_.clear();
    snapset_dirty_ = true;  // the clone's copy of the SnapSet is stale
    return 0;
  }

  // After the ops of a write message: clone the head first if a snapshot
  // was taken since it was last written (the clone goes at the start of
  // the transaction: it is the object before this message), and keep the
  // head's SnapSet. As Ceph's make_writeable and finish_ctx.
  void finish_snaps(const SnapContext& snapc) {
    if (!writes) return;
    const int64_t clones = snapset.clones.size(), bytes = clone_bytes(snapset);
    bool head_existed = wi.existed && !is_whiteout(on);
    if (head_existed && !snapc.snaps.empty() && snapc.snaps[0] > snapset.seq) {
      std::vector<snapid_t> snaps;  // newest first, as in the snap context
      for (auto s : snapc.snaps) {
        if (s <= snapset.seq) break;
        snaps.push_back(s);
      }
      snapid_t cid = snapc.seq;
      hobject_t coid = oid;
      coid.snap = cid;
      ObjectStore::Transaction t;
      t.clone(c_, g_, ghobject_t(coid, ghobject_t::NO_GEN, g_.shard_id));
      t.append(t_);
      t_ = std::move(t);
      snapset.clones.push_back(cid);
      snapset.clone_snaps[cid] = snaps;
      snapset.clone_size[cid] = wi.old_size;
      interval_set<uint64_t> ov;
      if (wi.old_size) ov.insert(0, wi.old_size);
      snapset.clone_overlap[cid] = ov;
      snapset_dirty_ = true;
    }
    if (snapc.seq > snapset.seq) {
      snapset.seq = snapc.seq;
      snapset_dirty_ = true;
    }
    if (!snapset.clones.empty() && !modified_.empty()) {
      auto& ov = snapset.clone_overlap[snapset.clones.back()];
      interval_set<uint64_t> m;
      m.intersection_of(modified_, ov);
      if (!m.empty()) {
        ov.subtract(m);
        snapset_dirty_ = true;
      }
    }
    wi.clones = int64_t(snapset.clones.size()) - clones;
    wi.clone_bytes = clone_bytes(snapset) - bytes;
    if (!exists && !snapset.clones.empty()) {
      // Deleted, but its clones remain: a whiteout head keeps the SnapSet.
      t_.touch(c_, g_);
      ceph::bufferlist one;
      one.append("1");
      t_.setattr(c_, g_, kWhiteoutAttr, one);
      snapset_dirty_ = true;
    }
    if (snapset_dirty_ && (exists || !snapset.clones.empty())) {
      ceph::bufferlist bl;
      snapset.encode(bl);
      t_.setattr(c_, g_, kSnapsetAttr, bl);
    }
  }

  // After finish_snaps: what became of the object.
  void finish_info() {
    wi.exists = exists;
    wi.stored = !exists && !snapset.clones.empty();
    wi.new_size = size;
  }

  // The object's own version cannot be read: a log entry must not guess it.
  int check_object() { return writes && wi.damaged ? -EIO : 0; }

  // After finish_snaps, for all that the ops, class methods and snapshots made
  // of it: can every OSD commit it? The last moment to say no: next, the PG log
  // and the replicas get it (see write_limits.h).
  int check_record() {
    return writes && !store::fits_in_record(t_, kMaxClientRecord) ? -OSD_WRITETOOBIG : 0;
  }

  PG::WriteInfo& wi;

 private:
  void modified(uint64_t off, uint64_t len) {
    if (!len) return;
    interval_set<uint64_t> r;
    r.insert(off, len);
    modified_.union_of(r);
  }
  bool whiteout_ = false;
  bool snapset_dirty_ = false;
  interval_set<uint64_t> modified_;
  std::optional<object_info_t> info_;
  uint64_t made_ = 0;  // data written that the client did not send
  ObjectStore::Transaction& t_;
  coll_t c_;
  ghobject_t g_;
  bool attrs_cleared_ = false;
  bool omap_cleared_ = false;
  std::map<std::string, std::optional<ceph::bufferlist>> attr_changes_;  // store names
};

// The object for the built-in lock class, which reads as libcls_lock.so does (read_attr()).
// ctx must outlive it, and refused, which gets the error if an attribute is over a limit
// (nothing is changed then).
inline ClsObject cls_object(OpCtx& ctx, int* refused = nullptr) {
  ClsObject co;
  co.exists = !ctx.no_attrs();
  co.client = ctx.m.get_source();
  co.client_addr = ctx.conn ? ctx.conn->peer_ident_addr() : entity_addr_t();
  co.getxattr = [&ctx](const std::string& n) -> std::optional<ceph::bufferlist> {
    ceph::bufferlist v;
    if (ctx.read_attr(user_attr(n), &v) < 0) return std::nullopt;
    return v;
  };
  co.setxattr = [&ctx, refused](const std::string& n, ceph::bufferlist v) {
    if (int e = ctx.setattr(user_attr(n), std::move(v)); e < 0 && refused) *refused = e;
  };
  co.rmxattr = [&ctx](const std::string& n) { ctx.rmattr(user_attr(n)); };
  co.xattr_names = [&ctx] {
    std::map<std::string, ceph::bufferlist> attrs;
    ctx.read_attrs(&attrs);
    std::vector<std::string> names;
    for (auto& [k, v] : attrs) names.push_back(k);
    return names;
  };
  co.remove = [&ctx] { if (ctx.exists) ctx.remove(); };
  return co;
}
// The same as the message has made it so far, for cls_lock_own_addr(): the lock whose cookie
// was just set has to be there.
inline ClsObject cls_object_now(OpCtx& ctx, int* refused = nullptr) {
  ClsObject co = cls_object(ctx, refused);
  co.exists = ctx.exists;
  co.getxattr = [&ctx](const std::string& n) { return ctx.getattr(user_attr(n)); };
  co.xattr_names = [&ctx] {
    std::vector<std::string> names;
    for (auto& [k, v] : ctx.user_attrs()) names.push_back(k);
    return names;
  };
  return co;
}

// Runs a class method on ctx: call(&marked_wr) returns its result, and says
// first whether the method is marked as writing. *unmarked_write: it changed
// the object though it is not. That, and ctx.writes for the message's earlier
// ops, hold also when the method throws on data it cannot decode (-EINVAL).
template <typename F>
int run_method(OpCtx& ctx, F&& call, bool* unmarked_write) {
  const bool wrote = std::exchange(ctx.writes, false);
  bool marked_wr = false;
  int r;
  try {
    r = call(&marked_wr);
  } catch (const ceph::buffer::error&) {
    r = -EINVAL;
  }
  *unmarked_write = ctx.writes && !marked_wr;
  ctx.writes |= wrote;
  return r;
}

}  // namespace nvosd::osd
