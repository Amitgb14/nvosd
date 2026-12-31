#include "client/client.h"

#include <thread>

#include "common/Cond.h"
#include "common/errno.h"
#include "include/rados.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MPing.h"
#include "msg/async/AsyncMessenger.h"
#include "net/fanout.h"

#define dout_subsys ceph_subsys_objecter
#define dout_prefix *_dout << "nvosd-client "

namespace nvosd::client {

Client::Client(CephContext* cct, rt::Reactor& reactor)
    : Dispatcher(cct),
      cct_(cct),
      reactor_(reactor),
      poolctx_(1),
      msgr_(Messenger::create_client_messenger(cct, "nvosd-client")),
      monc_(cct, poolctx_) {}

Client::~Client() { shutdown(); }

int Client::init(std::string* err) {
  if (int r = monc_.build_initial_monmap(); r < 0) {
    *err = "cannot build monmap: " + cpp_strerror(r);
    return r;
  }
  monc_.set_messenger(msgr_.get());
  msgr_->add_dispatcher_tail(this);
  msgr_->start();
  started_ = true;
  monc_.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
  if (int r = monc_.init(); r < 0) {
    *err = "monclient init: " + cpp_strerror(r);
    return r;
  }
  return 0;
}

int Client::start(double timeout, std::string* err) {
  if (int r = init(err); r < 0) return r;
  if (int r = monc_.authenticate(timeout); r < 0) {
    *err = "authentication with the monitors failed: " + cpp_strerror(r);
    return r;
  }
  // Our msgr2 connections to the OSDs: we accept none, so no service keys.
  // They give the address that our monitor session has learned, as librados'
  // connections do: by it we can be blocklisted.
  srv_ = std::make_unique<net::Msgr2Server>(
      cct_, nullptr, entity_name_t::CLIENT(monc_.get_global_id()), msgr_->get_myaddrs(),
      [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
        handle_reply(std::move(c), std::move(m));
      });
  srv_->set_authorizer_fn([this](int peer_type) { return monc_.build_authorizer(peer_type); });
  return refresh_map(err);
}

// The latest full map, by monitor command (blocking; Ceph's threads).
int Client::refresh_map(std::string* err) {
  ceph::bufferlist out;
  std::string outs;
  C_SaferCond done;
  monc_.start_mon_command({R"({"prefix": "osd getmap"})"}, {}, &out, &outs, &done);
  if (int r = done.wait(); r < 0) {
    *err = "osd getmap: " + cpp_strerror(r) + " " + outs;
    return r;
  }
  auto nm = std::make_shared<OSDMap>();
  try {
    nm->decode(out);
  } catch (const ceph::buffer::error& e) {
    *err = std::string("osd getmap: ") + e.what();
    return -EINVAL;
  }
  reactor_.post([this, nm = std::move(nm)]() mutable {
    if (!map_ || nm->get_epoch() > map_->get_epoch()) map_ = std::move(nm);
    have_map_.set();
  });
  return 0;
}

void Client::shutdown() {
  if (!started_) return;
  started_ = false;
  // This ends a map refresh waiting for the monitors (its command fails), so
  // the thread can be joined. It uses monc_, the reactor and, for that
  // failure, poolctx_: all still there.
  monc_.shutdown();
  if (refresh_.joinable()) refresh_.join();
  msgr_->shutdown();
  msgr_->wait();
  poolctx_.stop();
}

bool Client::ms_dispatch(Message* m) {
  ldout(cct_, 10) << "from mon: " << *m << dendl;
  if (m->get_type() != CEPH_MSG_OSD_MAP) return false;
  auto ref = ceph::ref_t<MOSDMap>(static_cast<MOSDMap*>(m), false);
  reactor_.post([this, ref = std::move(ref)]() mutable { handle_map(std::move(ref)); });
  return true;
}

// Full maps replace ours; incrementals apply in order; after a gap, ask
// for the maps from our epoch on.
void Client::handle_map(ceph::ref_t<MOSDMap> m) {
  for (epoch_t e = m->get_first(); e && e <= m->get_last(); ++e) {
    epoch_t cur = map_ ? map_->get_epoch() : 0;
    if (e <= cur) continue;
    auto nm = std::make_shared<OSDMap>();
    if (auto f = m->maps.find(e); f != m->maps.end()) {
      nm->decode(f->second);
    } else if (auto i = m->incremental_maps.find(e); i != m->incremental_maps.end() && map_ &&
                                                     e == cur + 1) {
      nm->deepish_copy_from(*map_);
      OSDMap::Incremental inc;
      auto p = i->second.cbegin();
      inc.decode(p);
      nm->apply_incremental(inc);
    } else {
      monc_.sub_want("osdmap", cur + 1, 0);
      monc_.renew_subs();
      return;
    }
    map_ = std::move(nm);
  }
  if (!map_) return;
  ldout(cct_, 5) << "osdmap e" << map_->get_epoch() << dendl;
  monc_.sub_got("osdmap", map_->get_epoch());
  have_map_.set();
}

rt::Task<void> Client::wait_for_map() {
  co_await have_map_.wait();
  if (!resend_running_) {
    resend_running_ = true;
    rt::spawn(resend_loop());
  }
}

int64_t Client::pool_id(const std::string& name) const { return map_->lookup_pg_pool_name(name); }

rt::Task<void> Client::connect(int osd) {
  auto& oc = osds_[osd];
  auto ev = std::make_shared<rt::Event>();
  oc.connecting = ev;
  std::shared_ptr<net::Msgr2Conn> c;
  try {
    c = co_await srv_->connect(map_->get_addrs(osd).msgr2_addr(), CEPH_ENTITY_TYPE_OSD);
    c->start_reading();
    // Say who we are: the OSD files the connection under our global id,
    // where its replicas find it for fan-out acks.
    c->send(ceph::make_message<MPing>());
    ldout(cct_, 5) << "connected to osd." << osd << dendl;
  } catch (const std::exception& e) {
    ldout(cct_, 1) << "connect to osd." << osd << " failed: " << e.what() << dendl;
    c = nullptr;
  }
  auto& oc2 = osds_[osd];
  oc2.conn = c;
  oc2.blocked.clear();  // (the OSD has forgotten them, too)
  oc2.connecting = nullptr;
  ev->set();
}

rt::Task<std::shared_ptr<net::Msgr2Conn>> Client::conn(int osd) {
  for (int i = 0; i < 2; ++i) {
    auto& oc = osds_[osd];
    if (oc.conn && !oc.conn->closed()) co_return oc.conn;
    if (auto ev = oc.connecting) {
      co_await ev->wait();
      continue;
    }
    co_await connect(osd);
  }
  auto& oc = osds_[osd];
  co_return oc.conn && !oc.conn->closed() ? oc.conn : nullptr;
}

rt::Task<void> Client::connect_all() {
  co_await wait_for_map();
  for (int o = 0; o < map_->get_max_osd(); ++o)
    if (map_->is_up(o)) co_await conn(o);
}

hobject_t Client::object_of(const Pending& p, spg_t* pg) const {
  object_t oid(p.oid);
  pg_t raw;
  map_->object_locator_to_pg(oid, object_locator_t(p.pool), raw);
  *pg = spg_t(map_->raw_pg_to_pg(raw));
  return hobject_t(oid, "", CEPH_NOSNAP, raw.ps(), p.pool, "");
}

void Client::send_op(ceph_tid_t tid, Pending& p) {
  spg_t spg;
  const hobject_t h = object_of(p, &spg);
  std::vector<int> acting;
  int primary = -1;
  map_->pg_to_acting_osds(spg.pgid, &acting, &primary);
  p.epoch = map_->get_epoch();
  p.primary = primary;
  // Not now: handle_backoff() sends it when the OSD says so.
  if (primary >= 0 && osds_[primary].blocks(spg, h)) {
    p.sent = ceph::mono_clock::now();
    return;
  }
  p.replicas.clear();
  p.acked.clear();
  p.early.reset();
  for (int o : acting)
    if (o != primary && o >= 0) p.replicas.insert(o);
  p.sent = ceph::mono_clock::now();
  ++p.attempts;
  if (primary < 0) return;  // no primary now: the resend loop retries
  int flags = p.read ? int(CEPH_OSD_FLAG_READ) : CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_ONDISK | (p.fanout ? int(net::kOpFanout) : 0);
  auto m = ceph::make_message<MOSDOp>(0, tid, h, spg, p.epoch, flags, CEPH_FEATURES_SUPPORTED_DEFAULT);
  m->set_retry_attempt(p.attempts - 1);  // the primary's replies repeat it
  OSDOp op;
  op.op.op = p.read ? CEPH_OSD_OP_READ : CEPH_OSD_OP_WRITE;
  op.op.extent.offset = p.off;
  op.op.extent.length = p.read ? p.len : p.bl.length();
  op.indata = p.bl;
  m->ops.push_back(std::move(op));
  m->set_mtime(ceph_clock_now());
  // Only the first time: the data of a later one comes in the reply, as we cannot know then that
  // the first is over.
  std::vector<oob::Delivery> into;
  if (p.into && p.attempts == 1) into.push_back(*p.into);
  auto send = [into = std::move(into)](net::Msgr2Conn& c, ceph::ref_t<MOSDOp> m) {
    if (!into.empty()) oob::encode_with(*m, c.features(), into);
    c.send(std::move(m));
  };
  auto& oc = osds_[primary];
  if (oc.conn && !oc.conn->closed()) {
    send(*oc.conn, std::move(m));
    return;
  }
  rt::spawn_fn([this, primary, m = std::move(m), send = std::move(send)]() mutable -> rt::Task<void> {
    if (auto c = co_await conn(primary)) send(*c, std::move(m));
  });
}

rt::Task<int> Client::write(int64_t pool, const std::string& oid, uint64_t off,
                            ceph::bufferlist bl, bool fanout) {
  auto p = std::make_shared<Pending>();
  p->pool = pool;
  p->oid = oid;
  p->off = off;
  p->bl = std::move(bl);
  p->fanout = fanout;
  ceph_tid_t tid = ++last_tid_;
  pending_[tid] = p;
  ++stats_.writes;
  send_op(tid, *p);
  co_await p->done.wait();
  co_return p->result;
}

rt::Task<ReadReply> Client::read(int64_t pool, const std::string& oid, uint64_t off, uint64_t len,
                                 std::optional<oob::Delivery> into) {
  auto p = std::make_shared<Pending>();
  p->pool = pool;
  p->oid = oid;
  p->off = off;
  p->read = true;
  p->fanout = false;
  p->len = len;
  p->into = std::move(into);
  const ceph_tid_t tid = ++last_tid_;
  pending_[tid] = p;
  ++stats_.reads;
  send_op(tid, *p);
  co_await p->done.wait();
  co_return std::move(p->got);
}

void Client::finish_read(Pending& p, MOSDOpReply& m) {
  auto& g = p.got;
  std::vector<OSDOp> ops;
  m.claim_ops(ops);
  const auto res = oob::results_of(m);
  // No word of it: the OSD does not know what we asked for, and has not done it.
  const uint32_t said = res.size() == 1 ? res[0].flags : oob::Result::kDeclined;
  g.settled = !p.into || (m.get_retry_attempt() == 0 && (said & (oob::Result::kLanded | oob::Result::kDeclined)));
  if (m.get_result() < 0) {
    g.r = m.get_result();
    return;
  }
  if (said & oob::Result::kLanded) {
    g.landed = true;
    g.r = res[0].bytes;
    g.crc32c = res[0].crc32c;
    ++stats_.landed;
  } else if (!ops.empty()) {
    g.data = std::move(ops[0].outdata);
    g.r = g.data.length();
  }
}

void Client::finish(ceph_tid_t tid, int r) {
  auto it = pending_.find(tid);
  if (it == pending_.end()) return;
  auto p = it->second;
  pending_.erase(it);
  p->result = r;
  if (r < 0) ++stats_.errors;
  p->done.set();
}

// The OSD drops our ops for a PG or object until it says otherwise, and tells
// us so only once we have acknowledged that. We send none there until then, and
// after that all of them, in order: a new one must not pass one that was dropped.
void Client::handle_backoff(net::Msgr2Conn& c, const MOSDBackoff& b) {
  const int osd = c.peer_name().num();
  auto& oc = osds_[osd];
  if (oc.conn.get() != &c) return;  // an old connection: it is over with it
  if (b.op == CEPH_OSD_BACKOFF_OP_BLOCK) {
    oc.blocked[b.id] = {b.pgid, b.begin, b.end};
    c.send(ceph::make_message<MOSDBackoff>(b.pgid, b.map_epoch, CEPH_OSD_BACKOFF_OP_ACK_BLOCK, b.id,
                                           b.begin, b.end));
  } else if (b.op == CEPH_OSD_BACKOFF_OP_UNBLOCK) {
    auto it = oc.blocked.find(b.id);
    if (it == oc.blocked.end()) return;
    const auto was = std::move(it->second);
    oc.blocked.erase(it);
    for (auto& [tid, p] : pending_) {  // (send_op() sees to other backoffs)
      spg_t pg;
      const hobject_t o = object_of(*p, &pg);
      if (p->primary == osd && was.contains(pg, o)) send_op(tid, *p);
    }
  }
}

void Client::handle_reply(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  if (m->get_type() == CEPH_MSG_OSD_BACKOFF) {
    handle_backoff(*c, static_cast<MOSDBackoff&>(*m));
    return;
  }
  if (m->get_type() != CEPH_MSG_OSD_OPREPLY) return;
  auto r = ceph::ref_cast<MOSDOpReply>(m);
  auto it = pending_.find(r->get_tid());
  if (it == pending_.end()) return;  // done already (a late ack)
  Pending& p = *it->second;
  int from = c->peer_name().num();
  uint32_t flags = r->get_flags();
  const bool ack = flags & CEPH_OSD_FLAG_ACK, ondisk = flags & CEPH_OSD_FLAG_ONDISK;
  // The usual reply: on every OSD's disk. (ONDISK alone is a replica's own
  // ack, maybe from before it became the primary.)
  if (from == p.primary && ack && ondisk) {
    if (r->get_result() == -EAGAIN) return;  // the resend loop retries
    if (p.read) finish_read(p, *r);
    else ++stats_.usual;
    finish(r->get_tid(), r->get_result());
    return;
  }
  if (!(flags & net::kOpFanout)) return;
  // The primary's reply to the latest attempt names the write (its log
  // version); a replica's ack counts when it is for that same write. One left
  // from an earlier attempt or interval has another version: that write may
  // have been rolled back since.
  const eversion_t v = r->get_replay_version();
  if (from == p.primary && ack) {  // on the primary's disk; replicas ack us
    if (r->get_retry_attempt() != p.attempts - 1) return;
    p.early = v;
  } else if (p.replicas.count(from) && ondisk && !ack) {
    p.acked.emplace(from, v);  // may come before the primary's
  }
  if (!p.early) return;
  for (int o : p.replicas)
    if (!p.acked.count({o, *p.early})) return;
  ++stats_.fanout;
  finish(r->get_tid(), 0);
}

// Ops unanswered for a while (a lost reply or ack, a new primary, a map we
// had not seen) are sent again: the primary answers a resent write it has
// from its log.
rt::Task<void> Client::resend_loop() {
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::milliseconds(200));
    auto now = ceph::mono_clock::now();
    bool stale = false;
    for (auto& [tid, p] : pending_) stale |= now - p->sent > std::chrono::seconds(2);
    if (!stale) continue;
    // Maybe the map moved on: fetch it (on a helper thread) first.
    rt::Event got;
    refresh_ = std::thread([this, &got] {
      std::string err;
      if (refresh_map(&err) < 0) ldout(cct_, 1) << err << dendl;
      reactor_.post([&got] { got.set(); });
    });
    co_await got.wait();
    refresh_.join();  // done, or about to be. (Never resumed: shutdown() joins it.)
    now = ceph::mono_clock::now();
    for (auto& [tid, p] : pending_)
      if (now - p->sent > std::chrono::seconds(2)) {
        ++stats_.resends;
        send_op(tid, *p);
      }
  }
}

void Client::stop() { stopping_ = true; }

}  // namespace nvosd::client
