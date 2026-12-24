#include "osd/watch.h"

#include "messages/MWatchNotify.h"

namespace nvosd::osd {

int WatchRegistry::check(const hobject_t& oid, const entity_name_t& who,
                         const ceph_osd_op& op) const {
  auto ow = watches_.find(oid);
  const Watcher* w = nullptr;
  if (ow != watches_.end())
    if (auto it = ow->second.find({op.watch.cookie, who}); it != ow->second.end()) w = &it->second;
  switch (op.watch.op) {
    case CEPH_OSD_WATCH_OP_RECONNECT:
      return w ? 0 : -ENOTCONN;
    case CEPH_OSD_WATCH_OP_PING:
      if (!w) return -ENOTCONN;
      if (!w->connected()) return -ETIMEDOUT;  // client must reconnect
      return 0;
    default:
      return 0;
  }
}

bool WatchRegistry::may_overtake(const hobject_t& oid, const entity_name_t& who,
                                 const std::vector<OSDOp>& ops, uint32_t flags) const {
  if (ops.empty() || (flags & CEPH_OSD_FLAG_RWORDERED)) return false;
  for (auto& o : ops) {
    if (o.op.op == CEPH_OSD_OP_NOTIFY_ACK) continue;
    if (o.op.op != CEPH_OSD_OP_WATCH || o.op.watch.op != CEPH_OSD_WATCH_OP_PING ||
        check(oid, who, o.op) != 0)
      return false;
  }
  return true;
}

void WatchRegistry::apply(const OpCtx& ctx, const entity_name_t& who,
                          std::shared_ptr<net::Msgr2Conn> conn, bool answered) {
  for (auto cookie : ctx.unwatches) unwatch(ctx.oid, who, cookie, conn.get());
  for (auto& wc : ctx.watch_connects) connect(ctx.oid, who, wc, conn, answered);
  // A ping (or any watch op) refreshes the watch.
  for (auto& o : ctx.m.ops)
    if (o.op.op == CEPH_OSD_OP_WATCH) seen(ctx.oid, who, o.op.watch.cookie, *conn, answered);
  for (auto& nr : ctx.notifies) notify(ctx.oid, who, nr, ctx.user_version, conn);
  for (auto& a : ctx.notify_acks) ack(ctx.oid, who, a);
}

std::optional<WatchConnect> WatchRegistry::registers(const ceph_osd_op& op, uint32_t default_timeout) {
  const uint32_t timeout = op.watch.timeout ? op.watch.timeout : default_timeout;
  switch (op.watch.op) {
    case CEPH_OSD_WATCH_OP_WATCH:
    case CEPH_OSD_WATCH_OP_RECONNECT:
      return WatchConnect{op.watch.cookie, timeout, true};
    case CEPH_OSD_WATCH_OP_LEGACY_WATCH:
      return WatchConnect{op.watch.cookie, timeout, false};
    default:
      return std::nullopt;
  }
}

void WatchRegistry::apply_logged(const MOSDOp& m, const hobject_t& oid, uint32_t default_timeout,
                                 std::shared_ptr<net::Msgr2Conn> conn, bool answered) {
  for (auto& o : m.ops) {
    if (o.op.op != CEPH_OSD_OP_WATCH) continue;
    if (auto wc = registers(o.op, default_timeout)) connect(oid, m.get_source(), *wc, conn, answered);
    if (o.op.watch.op == CEPH_OSD_WATCH_OP_UNWATCH) unwatch(oid, m.get_source(), o.op.watch.cookie, conn.get());
  }
}

void WatchRegistry::unwatch(const hobject_t& oid, const entity_name_t& who, uint64_t cookie,
                            const net::Msgr2Conn* conn) {
  auto ow = watches_.find(oid);
  if (ow == watches_.end()) return;
  auto it = ow->second.find({cookie, who});
  if (it == ow->second.end() || (conn && conn->number() < it->second.conn_number)) return;
  ow->second.erase(it);
  if (ow->second.empty()) watches_.erase(ow);
  watcher_gone(oid, {cookie, who});
}

void WatchRegistry::connect(const hobject_t& oid, const entity_name_t& who, const WatchConnect& wc,
                            std::shared_ptr<net::Msgr2Conn> conn, bool answered) {
  const Key k{wc.cookie, who};
  if (!conn || (conn->closed() && !answered)) return;
  if (auto ow = watches_.find(oid); ow != watches_.end())
    if (auto it = ow->second.find(k); it != ow->second.end() && conn->number() < it->second.conn_number) return;
  Watcher& w = watches_[oid][k];
  const bool same = w.connected() && w.conn.lock() == conn;
  w.conn = conn;
  w.conn_number = conn->number();
  w.timeout = wc.timeout;
  w.addrs = conn->peer_ident_addrs();
  w.last_seen = Clock::now();
  w.will_ping = wc.will_ping;
  w.closed_seen = false;
  if (same || !w.connected()) return;
  // A new connection: what was sent on the old one may be lost, and nothing
  // was sent while there was none. A watcher may see a notify twice.
  for (auto& [id, n] : notifies_)
    if (n->oid == oid && n->pending.count(k)) send_notify(*conn, k, *n);
}

void WatchRegistry::send_notify(net::Msgr2Conn& conn, const Key& k, const Notify& n) {
  conn.send(ceph::make_message<MWatchNotify>(k.first, n.version, n.notify_id,
                                             CEPH_WATCH_EVENT_NOTIFY, n.payload, n.notifier_gid));
}

void WatchRegistry::seen(const hobject_t& oid, const entity_name_t& who, uint64_t cookie,
                         const net::Msgr2Conn& conn, bool answered) {
  if (conn.closed() && !answered) return;
  if (auto ow = watches_.find(oid); ow != watches_.end())
    if (auto it = ow->second.find({cookie, who}); it != ow->second.end() && conn.number() >= it->second.conn_number)
      it->second.last_seen = Clock::now();
}

// Not a part of the message's buffer, which would all stay with it.
ceph::bufferlist WatchRegistry::copy_of(const ceph::bufferlist& bl) {
  ceph::bufferlist copy;
  if (bl.length()) {
    copy.append(bl);
    copy.rebuild();
  }
  return copy;
}

void WatchRegistry::notify(const hobject_t& oid, const entity_name_t& who, const NotifyReq& nr,
                           uint64_t version, std::shared_ptr<net::Msgr2Conn> conn) {
  auto n = std::make_shared<Notify>();
  n->notifier = conn;
  n->cookie = nr.cookie;
  n->notify_id = nr.notify_id;
  n->version = version;
  n->notifier_gid = who.num();
  n->oid = oid;
  n->payload = copy_of(nr.payload);
  notify_bytes_ += n->bytes = n->payload.length();
  notifies_[n->notify_id] = n;
  if (auto ow = watches_.find(oid); ow != watches_.end()) {
    for (auto& [k, w] : ow->second) {
      if (w.will_ping && w.stale(Clock::now())) {
        // Not waited for (sweep() drops it soon). Its client may still
        // think all is well: its next ping tells it to reconnect.
        w.conn.reset();
        continue;
      }
      // Disconnected ones too: they get it when they reconnect, or are
      // reported as missed when the notify times out.
      n->pending.insert(k);
      if (auto wc = w.conn.lock(); wc && !wc->closed()) send_notify(*wc, k, *n);
    }
  }
  if (n->pending.empty()) {
    complete(*n, false);
    return;
  }
  std::weak_ptr<Notify> wn = n;
  after_(nr.timeout, [this, wn] {
    if (auto n = wn.lock(); n && !n->done) complete(*n, true);
  });
}

void WatchRegistry::ack(const hobject_t& oid, const entity_name_t& who, const NotifyAck& a) {
  auto it = notifies_.find(a.notify_id);
  // Only through the object it is about: that is what the caps were checked for.
  if (it == notifies_.end() || it->second->oid != oid) return;
  auto keep = it->second;  // complete() erases it from notifies_
  Notify& n = *keep;
  for (auto p = n.pending.begin(); p != n.pending.end();) {
    if (p->second != who || (a.watch_cookie && *a.watch_cookie != p->first)) {
      ++p;
      continue;
    }
    if (notify_bytes_ + a.reply.length() > kMostBytes) return;
    auto& reply = n.replies[{who.num(), p->first}] = copy_of(a.reply);
    n.bytes += reply.length();
    notify_bytes_ += reply.length();
    p = n.pending.erase(p);
  }
  if (n.pending.empty()) complete(n, false);
}

void WatchRegistry::complete(Notify& n, bool timed_out) {
  if (n.done) return;
  n.done = true;
  ceph::bufferlist bl;
  ceph::encode(n.replies, bl);
  std::vector<std::pair<uint64_t, uint64_t>> missed;
  for (auto& k : n.pending) missed.emplace_back(k.second.num(), k.first);
  ceph::encode(missed, bl);
  if (auto c = n.notifier.lock(); c && !c->closed()) {
    auto reply = ceph::make_message<MWatchNotify>(n.cookie, n.version, n.notify_id,
                                                  CEPH_WATCH_EVENT_NOTIFY_COMPLETE,
                                                  ceph::bufferlist(), n.notifier_gid);
    reply->set_data(bl);
    if (timed_out) reply->return_code = -ETIMEDOUT;
    c->send(std::move(reply));
  }
  notify_bytes_ -= n.bytes;
  uint64_t id = n.notify_id;
  notifies_.erase(id);  // may free n
}

void WatchRegistry::watcher_gone(const hobject_t& oid, const Key& k) {
  std::vector<std::shared_ptr<Notify>> done;
  for (auto& [id, n] : notifies_)
    if (n->oid == oid && n->pending.erase(k) && n->pending.empty()) done.push_back(n);
  for (auto& n : done) complete(*n, false);
}

void WatchRegistry::list(const hobject_t& oid, obj_list_watch_response_t* out) const {
  auto ow = watches_.find(oid);
  if (ow == watches_.end()) return;
  for (auto& [k, w] : ow->second) {
    watch_item_t wi(k.second, k.first, w.timeout, w.addr());
    out->entries.push_back(wi);
  }
}

std::optional<entity_addr_t> WatchRegistry::address_of(const hobject_t& oid,
                                                       const entity_name_t& who) const {
  auto ow = watches_.find(oid);
  if (ow == watches_.end()) return std::nullopt;
  for (auto& [k, w] : ow->second)
    if (k.second == who) return w.addr();
  return std::nullopt;
}

void WatchRegistry::sweep(const ToldToWait& told_to_wait) {
  auto now = Clock::now();
  std::vector<std::pair<hobject_t, Key>> gone;
  for (auto& [oid, ws] : watches_)
    for (auto& [k, w] : ws) {
      // One that never pings was last heard of when it registered: its time
      // to reconnect starts when its connection closes (now, at the latest).
      if (!w.will_ping && !w.connected() && !std::exchange(w.closed_seen, true)) w.last_seen = now;
      if (told_to_wait && w.will_ping)
        if (auto c = w.conn.lock(); c && !c->closed() && told_to_wait(*c, oid)) w.last_seen = now;
      if (w.stale(now) && (!w.connected() || w.will_ping)) gone.emplace_back(oid, k);
    }
  for (auto& [oid, k] : gone) {
    auto ow = watches_.find(oid);
    ow->second.erase(k);
    if (ow->second.empty()) watches_.erase(ow);
    watcher_gone(oid, k);
  }
}

void WatchRegistry::object_removed(const hobject_t& oid) {
  auto ow = watches_.find(oid);
  if (ow == watches_.end()) return;
  std::vector<Key> keys;
  for (auto& [k, w] : ow->second) {
    keys.push_back(k);
    if (auto c = w.conn.lock(); c && !c->closed()) {
      auto m = ceph::make_message<MWatchNotify>(k.first, 0, 0, CEPH_WATCH_EVENT_DISCONNECT,
                                                ceph::bufferlist());
      m->return_code = -ENOENT;
      c->send(std::move(m));
    }
  }
  watches_.erase(ow);
  for (auto& k : keys) watcher_gone(oid, k);
}

void WatchRegistry::drop_blocklisted(const OSDMap& map, const InPg& in_pg) {
  std::vector<std::pair<hobject_t, Key>> gone;
  for (auto& [oid, ws] : watches_) {
    if (!in_pg(oid)) continue;
    for (auto& [k, w] : ws) {
      if (!map.is_blocklisted(w.addrs)) continue;
      gone.emplace_back(oid, k);
      if (auto c = w.conn.lock(); c && !c->closed())
        c->send(ceph::make_message<MWatchNotify>(k.first, 0, 0, CEPH_WATCH_EVENT_DISCONNECT,
                                                 ceph::bufferlist()));
    }
  }
  for (auto& [oid, k] : gone) unwatch(oid, k.second, k.first);
}

void WatchRegistry::discard(const InPg& in_pg) {
  std::erase_if(watches_, [&](auto& kv) { return in_pg(kv.first); });
  std::erase_if(notifies_, [&](auto& kv) {  // and its timer's
    if (!in_pg(kv.second->oid)) return false;
    notify_bytes_ -= kv.second->bytes;
    return true;
  });
}

}  // namespace nvosd::osd
