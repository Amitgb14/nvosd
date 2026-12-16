#include "osd/osd.h"

#include <iostream>

#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "nvosd osd." << cfg_.whoami << " "

namespace nvosd::osd {

Osd::Osd(CephContext* cct, OsdConfig cfg, rt::Reactor& reactor)
    : cct_(cct), cfg_(std::move(cfg)), reactor_(reactor) {}

Osd::~Osd() { shutdown(); }

int Osd::start(std::string* err) {
  mon_ = std::make_unique<MonSession>(
      cct_, cfg_.whoami, cfg_.public_addrs, reactor_,
      [this](ceph::ref_t<MOSDMap> m) { handle_osdmap(std::move(m)); });
  if (int r = mon_->start(30, err); r < 0) return r;

  // Same as classic OSDs with osd_crush_update_on_start.
  std::string json = R"({"prefix": "osd crush create-or-move", "id": )" +
                     std::to_string(cfg_.whoami) + R"(, "weight": )" +
                     std::to_string(cfg_.crush_weight) + R"(, "args": ["host=)" +
                     cfg_.hostname + R"(", "root=default"]})";
  ceph::bufferlist out;
  std::string outs;
  if (int r = mon_->command(json, &out, &outs); r < 0) {
    *err = "osd crush create-or-move: " + cpp_strerror(r) + " " + outs;
    return r;
  }

  server_ = std::make_unique<net::Msgr2Server>(
      cct_, mon_->service_keys(), entity_name_t::OSD(cfg_.whoami), cfg_.public_addrs,
      [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
        handle_message(std::move(c), std::move(m));
      });
  mon_->subscribe_osdmap(0);  // latest full map, then incrementals
  return 0;
}

void Osd::shutdown() {
  if (mon_) mon_->shutdown();
}

rt::Task<void> Osd::serve(net::TcpListener& listener) {
  rt::spawn(beacon_loop());
  co_await server_->serve(listener);
}

void Osd::handle_osdmap(ceph::ref_t<MOSDMap> m) {
  epoch_t first = m->get_first(), last = m->get_last();
  if (!map_) {
    // Start from the newest full map in the message.
    if (m->maps.empty()) {
      mon_->subscribe_osdmap(0);
      return;
    }
    auto it = m->maps.rbegin();
    map_ = std::make_unique<OSDMap>();
    map_->decode(it->second);
  }
  for (epoch_t e = map_->get_epoch() + 1; e <= last && e >= first; ++e) {
    if (auto inc = m->incremental_maps.find(e); inc != m->incremental_maps.end()) {
      OSDMap::Incremental i;
      auto p = inc->second.cbegin();
      i.decode(p);
      map_->apply_incremental(i);
    } else if (auto full = m->maps.find(e); full != m->maps.end()) {
      map_->decode(full->second);
    } else {
      break;
    }
  }
  epoch_t e = map_->get_epoch();
  mon_->got_osdmap(e);
  if (e < last) {  // gap: ask again from what we have
    mon_->subscribe_osdmap(e + 1);
    return;
  }
  ldout(cct_, 10) << "osdmap epoch " << e << dendl;

  bool now_up = map_->is_up(cfg_.whoami) &&
                map_->get_addrs(cfg_.whoami).legacy_equals(cfg_.public_addrs);
  if (now_up && !up_) {
    up_ = true;
    up_epoch_ = e;
    std::cout << "osd." << cfg_.whoami << " is up in epoch " << e << " at "
              << map_->get_addrs(cfg_.whoami) << std::endl;
  } else if (!now_up && up_) {
    up_ = false;
    boot_sent_ = false;
    std::cout << "osd." << cfg_.whoami << " marked down in epoch " << e
              << ", booting again" << std::endl;
  }
  if (!up_ && !boot_sent_) send_boot();
}

void Osd::send_boot() {
  if (!map_->exists(cfg_.whoami)) {
    std::cerr << "osd." << cfg_.whoami << " does not exist in the osdmap"
              << " (create it with 'ceph osd new')" << std::endl;
    return;
  }
  OSDSuperblock sb;
  sb.cluster_fsid = mon_->fsid();
  sb.osd_fsid = cfg_.osd_fsid;
  sb.whoami = cfg_.whoami;
  // One msgr2 endpoint for clients, peers and heartbeats in M1.
  auto* boot = new MOSDBoot(sb, map_->get_epoch(), up_epoch_, cfg_.public_addrs,
                            cfg_.public_addrs, cfg_.public_addrs, CEPH_FEATURES_ALL);
  auto addrs = stringify(cfg_.public_addrs);
  boot->metadata = {
      {"osd_objectstore", "nvosd"},
      {"osd_data", ""},
      {"hostname", cfg_.hostname},
      {"front_addr", addrs},
      {"back_addr", addrs},
      {"hb_front_addr", addrs},
      {"hb_back_addr", addrs},
      {"ceph_version", "nvosd 0.1 (Ceph v21.2.0 libraries)"},
      {"ceph_release", "umbrella"},
  };
  mon_->send(boot);
  boot_sent_ = true;
  ldout(cct_, 1) << "sent boot at epoch " << map_->get_epoch() << dendl;
}

rt::Task<void> Osd::beacon_loop() {
  auto interval = cct_->_conf.get_val<int64_t>("osd_beacon_report_interval");
  for (;;) {
    co_await reactor_.sleep_for(std::chrono::seconds(interval));
    if (up_ && map_) {
      mon_->send(new MOSDBeacon(map_->get_epoch(), map_->get_epoch(),
                                ceph_clock_now(), interval));
    }
  }
}

void Osd::handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  if (m->get_type() != CEPH_MSG_OSD_OP) return;
  auto op = ceph::ref_cast<MOSDOp>(m);
  op->finish_decode();
  // No store yet (next M1 step).
  auto reply = ceph::make_message<MOSDOpReply>(op.get(), -EOPNOTSUPP, epoch(),
                                              CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
                                              true);
  c->send(std::move(reply));
}

}  // namespace nvosd::osd
