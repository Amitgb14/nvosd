// The OSD (M1: one core, size-1 pools). Keeps the OSDMap, boots into the
// cluster, sends beacons, and executes client ops against the store.
#pragma once

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "messages/MOSDOp.h"
#include "msg/msg_types.h"
#include "net/msgr2.h"
#include "osd/OSDMap.h"
#include "osd/mon_session.h"
#include "osd/peers.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/store.h"

namespace nvosd::osd {

struct OsdConfig {
  int whoami = -1;
  uuid_d osd_fsid;
  entity_addrvec_t public_addrs;
  double crush_weight = 0.01;  // TiB, as Ceph counts it
  std::string hostname;
  std::string store_path;
  store::StoreOptions store_opts;
};

struct OsdStats {
  uint64_t ops = 0, writes = 0, reads = 0, errors = 0, misdirected = 0, waited_for_map = 0;
};

class Osd {
 public:
  Osd(CephContext* cct, OsdConfig cfg, rt::Reactor& reactor);
  ~Osd();

  // On the reactor, first: mount the store (fails if another process has
  // it), before we say anything to the cluster.
  rt::Task<int> mount(std::string* err);
  // Blocking, before the reactor serves: monitor session, CRUSH location.
  // Returns 0 or -errno; *err explains.
  int start(std::string* err);
  // On the reactor: boot, serve until stop().
  rt::Task<void> run(net::TcpListener& listener);
  // On the reactor: tell the monitor we go down, close the store.
  rt::Task<void> stop();

  bool is_up() const { return up_; }
  const Peers* peers() const { return peers_.get(); }
  epoch_t epoch() const { return map_ ? map_->get_epoch() : 0; }
  const OsdStats& stats() const { return stats_; }

 private:
  void handle_osdmap(ceph::ref_t<MOSDMap> m);
  void send_boot();
  rt::Task<void> beacon_loop();
  void handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  bool from_peer_osd(const net::Msgr2Conn& c, const Message& m) const;
  void dispatch_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op);
  rt::Task<void> execute(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op);
  rt::Task<int> do_ops(MOSDOp& op, uint64_t* user_version);

  CephContext* cct_;
  OsdConfig cfg_;
  rt::Reactor& reactor_;
  std::unique_ptr<MonSession> mon_;
  std::unique_ptr<net::Msgr2Server> server_;
  std::unique_ptr<store::Store> store_;
  std::shared_ptr<const OSDMap> map_;
  std::unique_ptr<Peers> peers_;
  bool boot_sent_ = false;
  bool up_ = false;
  bool stopping_ = false;
  epoch_t up_epoch_ = 0;
  OsdStats stats_;
  entity_addr_t client_addr_;  // of the op being executed (for cls_lock)

  // Ops from clients with a newer map than ours wait for that map.
  std::vector<std::pair<std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<MOSDOp>>> waiting_for_map_;
  // One op at a time per object, in arrival order.
  std::map<hobject_t, std::unique_ptr<rt::Mutex>> object_locks_;
};

}  // namespace nvosd::osd
