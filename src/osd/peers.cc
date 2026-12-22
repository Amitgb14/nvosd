#include "osd/peers.h"

#include <iostream>

#include "common/dout.h"
#include "messages/MOSDFailure.h"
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
  ++c.gen;
  c.connecting = false;
  c.queue.clear();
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
  if (c.conn && !c.conn->closed()) {
    c.conn->send(std::move(m));
    return;
  }
  c.queue.push_back(std::move(m));
  if (!c.connecting) {
    c.connecting = true;
    rt::spawn(connect(osd, chn, c.gen));
  }
}

rt::Task<void> Peers::connect(int osd, Channel chn, uint64_t gen) {
  entity_addr_t addr = addr_of(osd, chn);
  std::shared_ptr<net::Msgr2Conn> c;
  std::string error;
  try {
    c = co_await srv_.connect(addr, CEPH_ENTITY_TYPE_OSD, cores_, core_);
  } catch (const std::exception& e) {
    error = e.what();
  }
  auto it = peers_.find(osd);
  if (stopping_ || it == peers_.end() || it->second.ch[chn].gen != gen) {
    if (c) c->close();
    co_return;
  }
  if (!c || c->peer_name().num() != osd) {
    ++stats_.connect_failures;
    ldout(cct_, 1) << "connect to osd." << osd << " at " << addr << " failed: "
                   << (c ? "wrong peer " + stringify(c->peer_name()) : error) << dendl;
    if (c) c->close();
    // Retry while the peer is up and something waits to be sent.
    co_await r_.sleep_for(std::chrono::seconds(1));
    it = peers_.find(osd);
    if (stopping_ || it == peers_.end() || it->second.ch[chn].gen != gen) co_return;
    if (!it->second.ch[chn].queue.empty() && map_->is_up(osd)) {
      rt::spawn(connect(osd, chn, gen));
    } else {
      it->second.ch[chn].connecting = false;
    }
    co_return;
  }
  ++stats_.connects;
  auto& ch = it->second.ch[chn];
  ch.connecting = false;
  ch.conn = c;
  ch.addr = addr;
  net::Msgr2Conn* raw = c.get();
  c->set_on_close([this, osd, chn, raw] {
    auto it = peers_.find(osd);
    if (it == peers_.end() || it->second.ch[chn].conn.get() != raw) return;
    it->second.ch[chn].conn.reset();
    ++stats_.resets;
    ldout(cct_, 1) << "connection to osd." << osd << " reset" << dendl;
    if (on_reset && !stopping_ && chn == kCluster) on_reset(osd);
  });
  c->start_reading();
  while (!ch.queue.empty()) {
    c->send(std::move(ch.queue.front()));
    ch.queue.pop_front();
  }
}

void Peers::on_map(std::shared_ptr<const OSDMap> map, epoch_t up_epoch) {
  map_ = std::move(map);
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
      if (c.conn && addr_of(osd, Channel(i)) != c.addr) {
        drop(c);
        moved = true;
      }
    }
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

void Peers::check_failures(rt::Clock::time_point now) {
  auto grace = std::chrono::seconds(cct_->_conf->osd_heartbeat_grace);
  for (auto& [osd, p] : peers_) {
    if (p.first_tx == rt::Clock::time_point{} || !map_->is_up(osd)) continue;
    auto since = p.last_rx == rt::Clock::time_point{} ? p.first_tx : p.last_rx;
    if (now - since <= grace || p.reported) continue;
    int failed_for = std::chrono::duration_cast<std::chrono::seconds>(now - since).count();
    std::cerr << "osd." << whoami_ << ": no heartbeat reply from osd." << osd << " for "
              << failed_for << "s, reporting it to the monitor" << std::endl;
    mon_.send(new MOSDFailure(mon_.fsid(), osd, map_->get_addrs(osd), failed_for,
                              map_->get_epoch()));
    p.reported = true;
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
