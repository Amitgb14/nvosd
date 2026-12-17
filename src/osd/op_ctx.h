// One client message's view of its object, shared by the op loop
// (Osd::do_ops) and object-class methods (objclass.cc).
//
// Like Ceph: metadata (existence, size, xattrs) reflects the message's
// earlier ops; data and omap reads see the object as it was before the
// message. Every change goes into one Ceph transaction (what the replicas
// get) and is applied to the local store from it.
#pragma once

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "messages/MOSDOp.h"
#include "net/msgr2.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"
#include "osd/pg.h"
#include "store/store.h"

namespace nvosd::osd {

// User xattrs are stored with Ceph's "_" prefix.
inline std::string user_attr(const std::string& name) { return "_" + name; }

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
  OpCtx(store::Store& store, CephContext* cct, const OSDMap& map, PG& pg, MOSDOp& m,
        std::shared_ptr<net::Msgr2Conn> conn, ObjectStore::Transaction& t, PG::WriteInfo& wi)
      : store(store), cct(cct), map(map), m(m), conn(std::move(conn)), oid(m.get_hobj()),
        on(store.lookup(oid)), t_(t), c_(pg.pgid()),
        g_(oid, ghobject_t::NO_GEN, pg.pgid().shard), wi(wi) {
    exists = on != nullptr;
    size = on ? on->size : 0;
    user_version = on ? on->version : 0;
    wi.existed = exists;
    wi.old_size = size;
    wi.old_user_version = user_version;
  }

  store::Store& store;
  CephContext* cct;
  const OSDMap& map;
  MOSDOp& m;
  std::shared_ptr<net::Msgr2Conn> conn;
  const hobject_t oid;
  const store::Onode* on;  // before the message

  bool exists = false;
  uint64_t size = 0;
  uint64_t user_version = 0;
  bool writes = false;
  uint64_t data_writes = 0;  // write ops, for stats

  // Effects that take place once the message has succeeded.
  std::vector<WatchConnect> watch_connects;
  std::vector<uint64_t> unwatches;  // cookies
  std::vector<NotifyReq> notifies;
  std::vector<NotifyAck> notify_acks;

  // ---- metadata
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

  // ---- changes
  void touch() {
    if (!exists) t_.touch(c_, g_);
    exists = writes = true;
  }
  int create(bool excl) {
    if (exists && excl) return -EEXIST;
    touch();
    return 0;
  }
  void setattr(const std::string& n, ceph::bufferlist v) {
    touch();
    t_.setattr(c_, g_, n, v);
    attr_changes_[n] = std::move(v);
  }
  void rmattr(const std::string& n) {
    t_.rmattr(c_, g_, n);
    attr_changes_[n] = std::nullopt;
    writes = true;
  }
  void remove() {
    t_.remove(c_, g_);
    exists = false;
    size = 0;
    attrs_cleared_ = omap_cleared_ = true;
    attr_changes_.clear();
    writes = true;
  }
  void write(uint64_t off, ceph::bufferlist d) {
    uint64_t len = d.length();
    if (len) {
      if (!exists) t_.touch(c_, g_);
      t_.write(c_, g_, off, len, d);
    } else {
      touch();
    }
    size = std::max<uint64_t>(size, off + len);
    exists = writes = true;
    wi.bytes_written += len;
    ++data_writes;
  }
  void write_full(ceph::bufferlist d) {
    if (exists) t_.truncate(c_, g_, 0);
    size = 0;
    write(0, std::move(d));
  }
  void truncate(uint64_t s) {
    t_.truncate(c_, g_, s);
    size = s;
    writes = true;
  }
  void zero(uint64_t off, uint64_t len) {
    if (off >= size) return;
    ceph::bufferlist z;
    z.append_zero(std::min<uint64_t>(len, size - off));
    wi.bytes_written += z.length();
    t_.write(c_, g_, off, z.length(), z);
    writes = true;
  }

  // ---- data reads (state before the message)
  int read_now(uint64_t off, uint64_t len, ceph::bufferlist* out) {
    if (!exists) return -ENOENT;
    if (!on) return 0;
    uint64_t end = std::min(size, on->size);
    if (off >= end) return 0;
    return store.read_now(oid, off, std::min(len, end - off), out);
  }

  // ---- omap (reads: state before the message)
  const std::map<std::string, ceph::bufferlist, std::less<>>* omap() const {
    static const std::map<std::string, ceph::bufferlist, std::less<>> empty;
    return (on && !omap_cleared_) ? &on->omap : &empty;
  }
  ceph::bufferlist omap_header() const {
    return (on && !omap_cleared_) ? on->omap_header : ceph::bufferlist();
  }
  // Keys after start_after (with the prefix, if any), at most max.
  void omap_range(const std::string& start_after, const std::string& prefix, uint64_t max,
                  std::map<std::string, ceph::bufferlist>* vals, std::set<std::string>* keys,
                  bool* more) const {
    const auto& om = *omap();
    auto it = om.upper_bound(start_after);
    if (!prefix.empty() && prefix > start_after) it = om.lower_bound(prefix);
    uint64_t n = 0;
    *more = false;
    for (; it != om.end(); ++it) {
      if (!prefix.empty() && it->first.compare(0, prefix.size(), prefix) != 0) break;
      if (n == max) {
        *more = true;
        break;
      }
      if (vals) vals->emplace(it->first, it->second);
      if (keys) keys->insert(it->first);
      ++n;
    }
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

  PG::WriteInfo& wi;

 private:
  ObjectStore::Transaction& t_;
  coll_t c_;
  ghobject_t g_;
  bool attrs_cleared_ = false;
  bool omap_cleared_ = false;
  std::map<std::string, std::optional<ceph::bufferlist>> attr_changes_;  // store names
};

}  // namespace nvosd::osd
