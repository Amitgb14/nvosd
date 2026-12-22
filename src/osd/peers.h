// Connections to peer OSDs, heartbeats and failure reports.
//
// Each OSD sends requests (peering messages, replica ops, pings) on the
// connection it opened to the peer, and replies on the connection the
// request came in on (as Ceph does). Connections are lossy: when one fails,
// queued messages are lost, and on_reset tells the OSD so it can resend
// what must be resent (replica ops) on a new connection.
//
// Heartbeats follow Ceph's: MOSDPing PING / PING_REPLY every
// osd_heartbeat_interval to every heartbeat peer; no reply for
// osd_heartbeat_grace means MOSDFailure to the monitor (cancelled with
// FLAG_ALIVE if replies resume). The stamps feed PeeringState's read leases.
#pragma once

#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>

#include "common/ceph_time.h"
#include "messages/MOSDPing.h"
#include "net/msgr2.h"
#include "osd/OSDMap.h"
#include "osd/PeeringState.h"
#include "rt/reactor.h"

namespace nvosd::osd {

class MonSession;

// Heartbeat stamps per peer OSD (PeeringState's read leases), shared by
// the cores of one OSD: core 0's heartbeats write them, the PGs of every
// core read them. Thread-safe.
class HbStamps {
 public:
  HeartbeatStampsRef get(int osd) {
    std::lock_guard l(lock_);
    auto& s = stamps_[osd];
    if (!s) s = ceph::make_ref<HeartbeatStamps>(osd);
    return s;
  }
  ceph::signedspan mnow() const { return ceph::mono_clock::now() - startup_; }

 private:
  std::mutex lock_;
  std::map<int, HeartbeatStampsRef> stamps_;
  const ceph::mono_time startup_ = ceph::mono_clock::now();
};

// One per OSD core: each core has its own connections to the peers. Only
// core 0's heartbeats.
class Peers {
 public:
  Peers(CephContext* cct, int whoami, net::Msgr2Server& srv, rt::Reactor& r, MonSession& mon,
        HbStamps& hb);
  ~Peers();

  // Each peer has two channels, as in Ceph: cluster (peering, replica ops)
  // to its cluster address, heartbeat to its hb_back address. For our OSDs
  // they are the same address, but classic OSDs listen apart.
  enum Channel { kCluster = 0, kHeartbeat = 1 };

  // Send to a peer OSD on our connection to it (connects if needed; the
  // message waits in a queue meanwhile). Dropped if the peer is down in
  // our map.
  void send(int osd, ceph::ref_t<Message> m, Channel ch = kCluster);
  // We are core `core` of `cores`: connect from ports that make the peer
  // serve our connections on its core of the same number.
  void set_core(unsigned core, unsigned cores) { core_ = core; cores_ = cores; }

  // A new map: drop connections to peers that went down or moved.
  void on_map(std::shared_ptr<const OSDMap> map, epoch_t up_epoch);
  // Peers to heartbeat (from the PGs); every up OSD is added while the
  // set is smaller than osd_heartbeat_min_peers, as Ceph does.
  void set_hb_peers(uint64_t owner, std::set<int> peers);
  void handle_ping(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDPing> m,
                   rt::Clock::time_point now = rt::Clock::now());
  // One round every osd_heartbeat_interval.
  rt::Task<void> heartbeat_loop();
  // A round: ping the peers to heartbeat, and report the ones that have not
  // answered for osd_heartbeat_grace.
  void heartbeat_round(rt::Clock::time_point now);
  void shutdown();

  ceph::signedspan mnow() const { return hb_.mnow(); }

  // A connection to osd closed; messages queued on it may be lost.
  std::function<void(int osd)> on_reset;

  struct Stats {
    uint64_t connects = 0, connect_failures = 0, resets = 0, failures_reported = 0;
  };
  const Stats& stats() const { return stats_; }

 private:
  struct Chan {
    std::shared_ptr<net::Msgr2Conn> conn;
    entity_addr_t addr;  // what conn is connected to
    bool connecting = false;
    uint64_t gen = 0;  // bumped when the connection is dropped
    std::deque<ceph::ref_t<Message>> queue;
  };
  struct Peer {
    Chan ch[2];
    // Heartbeat state. first_tx: when we began to ping it, unset while it is
    // not a peer to heartbeat.
    rt::Clock::time_point first_tx{}, last_rx{};
    bool reported = false;
    HeartbeatStampsRef hb_stamps;
  };
  Peer& peer(int osd);
  void drop(Chan& c);
  entity_addr_t addr_of(int osd, Channel ch) const;
  rt::Task<void> connect(int osd, Channel ch, uint64_t gen);
  std::set<int> hb_targets() const;
  void check_failures(rt::Clock::time_point now);
  void send_alive(int osd);

  CephContext* cct_;
  int whoami_;
  net::Msgr2Server& srv_;
  rt::Reactor& r_;
  MonSession& mon_;
  HbStamps& hb_;
  std::shared_ptr<const OSDMap> map_;
  epoch_t up_epoch_ = 0;
  std::map<int, Peer> peers_;
  std::map<uint64_t, std::set<int>> hb_by_owner_;  // owner (a PG) -> peers
  rt::Clock::time_point last_round_ = rt::Clock::now();
  bool stopping_ = false;
  unsigned core_ = 0, cores_ = 1;
  Stats stats_;
};

}  // namespace nvosd::osd
