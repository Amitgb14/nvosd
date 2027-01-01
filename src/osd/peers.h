// Connections to peer OSDs, heartbeats and failure reports.
//
// Each OSD sends everything for a peer on the connection it opened to it,
// replies too; only the reply to a ping goes back on the connection the ping
// came in on. What PGs send each other travels in a session (net/session.h): a
// connection that fails is made again and loses nothing, for as long as our map
// has the peer up at the same address. When it is down or has moved, what was
// held for it is dropped: the PGs we share have a new interval then.
//
// Lossy are the connections for heartbeats (as Ceph's: a late ping is worth
// nothing), and those to a peer of an older build, which knows no sessions:
// when one of those fails, on_reset tells the OSD, which sends replica ops
// again.
//
// Heartbeats follow Ceph's: MOSDPing PING / PING_REPLY every
// osd_heartbeat_interval to every heartbeat peer; no reply for
// osd_heartbeat_grace means MOSDFailure to the monitor (cancelled with
// FLAG_ALIVE if replies resume). The stamps feed PeeringState's read leases.
#pragma once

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
  // message waits meanwhile). Dropped if the peer is down in our map.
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
  // The monitors may not have got our failure reports: again with the next round,
  // for those that are still silent.
  void report_again();
  void shutdown();

  ceph::signedspan mnow() const { return hb_.mnow(); }

  // Are we fit to be up? If not, pings get no answer, as ceph-osd does: the
  // others report us. Ours go on, so that we do not report them. Unset: yes.
  std::function<bool()> healthy;
  // Messages sent to osd may be lost: a lossy connection closed, or the peer
  // does not know our session any more.
  std::function<void(int osd)> on_reset;

  struct Stats {
    uint64_t connects = 0, connect_failures = 0, resets = 0, failures_reported = 0, pings_unanswered = 0;
  };
  const Stats& stats() const { return stats_; }
  // Messages kept for osd, which it may not have.
  size_t held(int osd, Channel ch = kCluster) const {
    auto it = peers_.find(osd);
    return it == peers_.end() || !it->second.ch[ch].out ? 0 : it->second.ch[ch].out->held();
  }
  ceph::ref_t<Message> last_held(int osd) const {  // (for tests)
    auto it = peers_.find(osd);
    return it == peers_.end() || !it->second.ch[kCluster].out ? nullptr : it->second.ch[kCluster].out->last_held();
  }

 private:
  struct Chan {
    std::shared_ptr<net::OutSession> out;  // since the first message
    std::shared_ptr<net::Msgr2Conn> conn;
    entity_addr_t addr;  // the peer's, that out is for
    bool connecting = false;
    unsigned failures = 0;  // to connect, or connections that brought nothing over
    uint64_t progress = 0;  // of out, before conn was made (the handshake tells of some)
  };
  struct Peer {
    Chan ch[2];
    // Heartbeat state. first_tx: when we began to ping it, unset while it is
    // not a peer to heartbeat.
    rt::Clock::time_point first_tx{}, last_rx{};
    bool reported = false;
    bool again = false;  // reported in a session with the monitors that has ended
    HeartbeatStampsRef hb_stamps;
  };
  Peer& peer(int osd);
  void drop(Chan& c);
  void on_close(int osd, Channel ch, net::Msgr2Conn* c);
  entity_addr_t addr_of(int osd, Channel ch) const;
  rt::Task<void> connect(int osd, Channel ch, std::shared_ptr<net::OutSession> out);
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
