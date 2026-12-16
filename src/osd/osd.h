// The OSD on core 0: keeps the OSDMap, boots into the cluster, sends
// beacons, and serves client connections. M1 step "boot": client ops are
// answered with -EOPNOTSUPP until the store exists.
#pragma once

#include <memory>
#include <string>

#include "msg/msg_types.h"
#include "net/msgr2.h"
#include "osd/OSDMap.h"
#include "osd/mon_session.h"
#include "rt/reactor.h"

namespace nvosd::osd {

struct OsdConfig {
  int whoami = -1;
  uuid_d osd_fsid;
  entity_addrvec_t public_addrs;
  double crush_weight = 0.01;  // TiB, as Ceph counts it
  std::string hostname;
};

class Osd {
 public:
  Osd(CephContext* cct, OsdConfig cfg, rt::Reactor& reactor);
  ~Osd();

  // Blocking startup before the reactor runs: monitor session, CRUSH
  // location. Returns 0 or -errno; *err explains.
  int start(std::string* err);
  // Coroutines on the reactor.
  rt::Task<void> serve(net::TcpListener& listener);
  void shutdown();

  bool is_up() const { return up_; }
  epoch_t epoch() const { return map_ ? map_->get_epoch() : 0; }

 private:
  void handle_osdmap(ceph::ref_t<MOSDMap> m);
  void send_boot();
  rt::Task<void> beacon_loop();
  void handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);

  CephContext* cct_;
  OsdConfig cfg_;
  rt::Reactor& reactor_;
  std::unique_ptr<MonSession> mon_;
  std::unique_ptr<net::Msgr2Server> server_;
  std::unique_ptr<OSDMap> map_;
  bool boot_sent_ = false;
  bool up_ = false;
  epoch_t up_epoch_ = 0;
};

}  // namespace nvosd::osd
