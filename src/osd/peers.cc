#include "osd/peers.h"

#include <iostream>

#include "common/dout.h"
#include "messages/MOSDFailure.h"
#include "osd/mixed_pg.h"
#include "osd/mon_session.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "nvosd osd." << whoami_ << " peers "

namespace nvosd::osd {

Peers::Peers(CephContext* cct, int whoami, net::Msgr2Server& srv, rt::Reactor& r,
             MonSession& mon, HbStamps& hb)
    : cct_(cct), whoami_(whoami), srv_(srv), r_(r), mon_(mon), hb_(hb) {}

Peers::~Peers() { shutdown(); }

void Peers::shutdown() {
  stopping_ = true;
  for (auto& [osd, p] : peers_)
    for (auto& c : p.ch) drop(c);
}

Peers::Peer& Peers::peer(int osd) {
  auto& p = peers_[osd];
  if (!p.hb_stamps) p.hb_stamps = hb_.get(osd);
  return p;
}

void Peers::drop(Chan& c) {
  c.connecting = false;
  c.failures = 0;
  if (auto out = std::exchange(c.out, nullptr)) {
    out->on_lost = nullptr;  // (a handshake may still have it)
    out->renew();
  }
  if (c.conn) {
    c.conn->set_on_close(nullptr);
    c.conn->close();
    c.conn.reset();
  }
}

entity_addr_t Peers::addr_of(int osd, Channel ch) const {
  return (ch == kCluster ? map_->get_cluster_addrs(osd) : map_->get_hb_back_addrs(osd))
      .msgr2_addr();
}

void Peers::send(int osd, ceph::ref_t<Message> m, Channel chn) {
  if (stopping_ || !map_ || !map_->is_up(osd) || osd == whoami_) return;
  auto& c = peer(osd).ch[chn];
  if (!c.out) {
    // (ceph-osd has sessions of another kind, that go both ways.)
    c.out = std::make_shared<net::OutSession>(core_, chn == kCluster && is_nvosd(*map_, osd));
    c.addr = addr_of(osd, chn);
    c.out->on_lost = [this, osd] {
      if (on_reset && !stopping_) on_reset(osd);
    };
  }
  c.out->send(std::move(m));
  if (!c.conn && !c.connecting && c.out->held()) {
    c.connecting = true;
    rt::spawn(connect(osd, chn, c.out));
  }
}

namespace {
// At once after the first failure, then less and less often.
std::chrono::milliseconds retry_after(unsigned failures) {
  if (failures <= 1) return std::chrono::milliseconds(0);
  return std::chrono::milliseconds(std::min(1000u, 100u << std::min(failures - 2, 4u)));
}
}  // namespace

// Until connected, or nothing waits to be sent, or the channel is dropped.
rt::Task<void> Peers::connect(int osd, Channel chn, std::shared_ptr<net::OutSession> out) {
  // The channel, if it is still the one we connect: the peer may have been
  // dropped meanwhile, and may be back with a channel of its own.
  auto chan = [&]() -> Chan* {
    auto it = peers_.find(osd);
    if (stopping_ || it == peers_.end() || it->second.ch[chn].out != out) return nullptr;
    return &it->second.ch[chn];
  };
  for (;;) {
    Chan* ch = chan();
    if (!ch) co_return;
    if (auto d = retry_after(ch->failures); d.count()) {
      co_await r_.sleep_for(d);
      if (!(ch = chan())) co_return;
    }
    if (!out->held()) {
      ch->connecting = false;
      co_return;
    }
    const entity_addr_t addr = ch->addr;
    ch->progress = out->progress();
    std::shared_ptr<net::Msgr2Conn> c;
    std::string error;
    try {
      c = co_await srv_.connect(addr, CEPH_ENTITY_TYPE_OSD, cores_, core_, out);
    } catch (const std::exception& e) {
      error = e.what();
    }
    if (!(ch = chan())) {
      if (c) c->close();
      co_return;
    }
    if (c && !c->closed() && c->peer_name().num() == osd) {
      ++stats_.connects;
      ch->connecting = false;
      ch->conn = c;
      c->set_on_close([this, osd, chn, raw = c.get()] { on_close(osd, chn, raw); });
      c->start_reading();
      out->attach(c);
      co_return;
    }
    ++stats_.connect_failures;
    ++ch->failures;
    ldout(cct_, 1) << "connect to osd." << osd << " at " << addr << " failed: "
                   << (c ? "wrong peer " + stringify(c->peer_name()) : error) << dendl;
    if (c) c->close();
  }
}

void Peers::on_close(int osd, Channel chn, net::Msgr2Conn* c) {
  auto it = peers_.find(osd);
  if (it == peers_.end() || it->second.ch[chn].conn.get() != c) return;
  auto& ch = it->second.ch[chn];
  const auto conn = std::exchange(ch.conn, nullptr);
  ++stats_.resets;
  ldout(cct_, 1) << "connection to osd." << osd << " reset, " << ch.out->held()
                 << " messages to send again" << dendl;
  if (stopping_) return;
  if (!conn->lossless()) {
    ch.failures = 0;
    if (on_reset && chn == kCluster) on_reset(osd);
    return;
  }
  ch.failures = ch.out->progress() != ch.progress ? 0 : ch.failures + 1;
  if (ch.out->held() && !ch.connecting) {
    ch.connecting = true;
    rt::spawn(connect(osd, chn, ch.out));
  }
}

void Peers::on_map(std::shared_ptr<const OSDMap> map, epoch_t up_epoch) {
  map_ = std::move(map);
  // We were marked down and are up again: every PG has a new interval, and what
  // waits for our peers is from before it. They may have forgotten our
  // sessions, too.
  const bool again = up_epoch != up_epoch_;
  up_epoch_ = up_epoch;
  for (auto it = peers_.begin(); it != peers_.end();) {
    int osd = it->first;
    auto& p = it->second;
    bool up = map_->is_up(osd);
    if (!up) {
      for (auto& c : p.ch) drop(c);
      it = peers_.erase(it);
      continue;
    }
    bool moved = false;
    for (int i = 0; i < 2; ++i) {
      auto& c = p.ch[i];
      if (c.out && addr_of(osd, Channel(i)) != c.addr) {
        drop(c);
        moved = true;
      }
    }
    if (again) drop(p.ch[kCluster]);
    if (moved) {
      p.first_tx = p.last_rx = {};
      p.reported = false;
    }
    ++it;
  }
}

void Peers::set_hb_peers(uint64_t owner, std::set<int> peers) {
  if (peers.empty()) hb_by_owner_.erase(owner);
  else hb_by_owner_[owner] = std::move(peers);
}

std::set<int> Peers::hb_targets() const {
  std::set<int> t;
  if (!map_) return t;
  for (auto& [owner, s] : hb_by_owner_)
    for (int o : s)
      if (o != whoami_ && map_->is_up(o)) t.insert(o);
  // Like Ceph: at least osd_heartbeat_min_peers peers, from the up OSDs.
  size_t min_peers = cct_->_conf->osd_heartbeat_min_peers;
  for (int o = 0; o < map_->get_max_osd() && t.size() < min_peers; ++o)
    if (o != whoami_ && map_->is_up(o)) t.insert(o);
  return t;
}

rt::Task<void> Peers::heartbeat_loop() {
  last_round_ = rt::Clock::now();
  while (!stopping_) {
    co_await r_.sleep_for(std::chrono::seconds(cct_->_conf->osd_heartbeat_interval));
    if (stopping_) break;
    if (!map_ || !up_epoch_) continue;
    heartbeat_round(rt::Clock::now());
  }
}

void Peers::heartbeat_round(rt::Clock::time_point now) {
  auto mnow_ = mnow();
  const std::set<int> targets = hb_targets();
  // An OSD we stopped pinging (its PGs moved away from us) sends no more
  // replies: its silence says nothing. Forget its times, so that it is not
  // reported now, nor when it becomes a peer again, and take back a report
  // that no reply of its could cancel any more.
  for (auto& [osd, p] : peers_) {
    if (targets.count(osd)) continue;
    if (p.reported && map_->is_up(osd)) send_alive(osd);
    p.first_tx = p.last_rx = {};
    p.reported = false;
  }
  for (int osd : targets) {
    auto& p = peer(osd);
    if (p.first_tx == rt::Clock::time_point{}) {
      p.first_tx = now;
      p.last_rx = {};  // a late reply to a ping from before we stopped
    }
    std::optional<ceph::signedspan> delta_ub;
    p.hb_stamps->sent_ping(&delta_ub);
    send(osd,
         ceph::make_message<MOSDPing>(mon_.fsid(), map_->get_epoch(), MOSDPing::PING,
                                      ceph_clock_now(), mnow_, mnow_, up_epoch_, 0, delta_ub),
         kHeartbeat);
  }
  // If the rounds themselves were stalled (we were paused or overloaded), the
  // missing replies are ours: skip one round rather than report peers.
  auto gap = now - last_round_;
  last_round_ = now;
  if (gap < std::chrono::seconds(2 * cct_->_conf->osd_heartbeat_interval + 1)) check_failures(now);
}

// Take back our failure report of osd.
void Peers::send_alive(int osd) {
  mon_.send(new MOSDFailure(mon_.fsid(), osd, map_->get_addrs(osd), 0, map_->get_epoch(),
                            MOSDFailure::FLAG_ALIVE));
}

void Peers::report_again() {
  for (auto& [osd, p] : peers_) p.again = p.reported;
}

void Peers::check_failures(rt::Clock::time_point now) {
  auto grace = std::chrono::seconds(cct_->_conf->osd_heartbeat_grace);
  for (auto& [osd, p] : peers_) {
    if (p.first_tx == rt::Clock::time_point{} || !map_->is_up(osd)) continue;
    auto since = p.last_rx == rt::Clock::time_point{} ? p.first_tx : p.last_rx;
    if (now - since <= grace || (p.reported && !p.again)) continue;
    int failed_for = std::chrono::duration_cast<std::chrono::seconds>(now - since).count();
    std::cerr << "osd." << whoami_ << ": no heartbeat reply from osd." << osd << " for "
              << failed_for << "s, reporting it to the monitor" << std::endl;
    mon_.send(new MOSDFailure(mon_.fsid(), osd, map_->get_addrs(osd), failed_for,
                              map_->get_epoch()));
    p.reported = true;
    p.again = false;
    ++stats_.failures_reported;
  }
}

void Peers::handle_ping(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDPing> m,
                        rt::Clock::time_point now) {
  if (stopping_ || !map_) return;
  int from = m->get_source().num();
  if (m->fsid != mon_.fsid()) return;
  auto& p = peer(from);
  if (m->op == MOSDPing::PING) {
    ceph::signedspan sender_delta_ub{};
    p.hb_stamps->got_ping(m->up_from, mnow(), m->mono_send_stamp, m->delta_ub,
                          &sender_delta_ub);
    if (healthy && !healthy()) {
      ++stats_.pings_unanswered;
      return;
    }
    c->send(ceph::make_message<MOSDPing>(mon_.fsid(), map_->get_epoch(), MOSDPing::PING_REPLY,
                                         m->ping_stamp, m->mono_ping_stamp, mnow(), up_epoch_,
                                         0, sender_delta_ub));
  } else if (m->op == MOSDPing::PING_REPLY) {
    p.hb_stamps->got_ping_reply(mnow(), m->mono_send_stamp, m->delta_ub);
    p.last_rx = now;
    if (p.reported && map_->is_up(from)) {
      send_alive(from);
      std::cerr << "osd." << whoami_ << ": osd." << from << " replies again" << std::endl;
    }
    p.reported = false;
  }
}

}  // namespace nvosd::osd
