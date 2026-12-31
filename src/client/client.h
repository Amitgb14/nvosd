// A small RADOS client on our reactor: monitor session (Ceph's MonClient,
// in its own threads), the OSD map, and msgr2 connections to the OSDs.
// It writes objects, with client fan-out (net/fanout.h) when asked: our
// OSDs' replicas then ack the client directly. And it reads them, into its own
// memory if it lends some (osd/oob_window.h). For benchmarks and tests: one reactor.
#pragma once

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>

#include "common/async/context_pool.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"
#include "net/msgr2.h"
#include "osd/OSDMap.h"
#include "osd/oob_wire.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "rt/task.h"

namespace nvosd::client {

struct ClientStats {
  uint64_t writes = 0, fanout = 0, usual = 0, resends = 0, errors = 0;
  uint64_t reads = 0, landed = 0;  // of them, those whose data is in our memory
};
struct ReadReply {
  int r = 0;              // bytes, or -errno
  ceph::bufferlist data;  // empty if they are in our memory
  bool landed = false;    // they are there
  uint32_t crc32c = 0;    // of what landed
  // False: something may still come there, until oob::kLease + kDrain after it was sent. Not to be
  // used for anything else before that.
  bool settled = true;
};

class Client : public Dispatcher {
 public:
  Client(CephContext* cct, rt::Reactor& reactor);
  ~Client() override;

  // Blocking, before the reactor runs: authenticate, subscribe to maps.
  int start(double timeout, std::string* err);
  void shutdown();  // after the reactor stopped; no thread of ours is left

  // On the reactor.
  rt::Task<void> wait_for_map();
  int64_t pool_id(const std::string& name) const;
  // Connect to every up OSD (fan-out acks come on these connections).
  rt::Task<void> connect_all();
  // Write bl at off in the object; 0 or -errno.
  rt::Task<int> write(int64_t pool, const std::string& oid, uint64_t off, ceph::bufferlist bl,
                      bool fanout);
  // into: where the data is to go, if the OSD can. It may be in the reply all the same.
  rt::Task<ReadReply> read(int64_t pool, const std::string& oid, uint64_t off, uint64_t len,
                           std::optional<oob::Delivery> into = {});
  void stop();  // ends the resend loop
  const ClientStats& stats() const { return stats_; }
  // Ours, as the OSDs and the blocklist know us.
  const entity_addrvec_t& addrs() const { return srv_->myaddrs(); }

  // Dispatcher (Ceph's threads): maps.
  bool ms_dispatch(Message* m) override;
  bool ms_handle_reset(Connection*) override { return false; }
  void ms_handle_remote_reset(Connection*) override {}
  bool ms_handle_refused(Connection*) override { return false; }

 protected:
  virtual int refresh_map(std::string* err);  // virtual for tests

 private:
  friend struct ClientTester;  // tests/client_test.cc: runs without a monitor

  struct Pending {
    int64_t pool;
    std::string oid;
    uint64_t off;
    ceph::bufferlist bl;
    bool fanout;
    bool read = false;
    uint64_t len = 0;  // of a read
    std::optional<oob::Delivery> into;
    ReadReply got;
    epoch_t epoch = 0;   // sent at
    int primary = -1;
    std::set<int> replicas;  // fan-out acks expected (acting set at epoch)
    std::set<std::pair<int, eversion_t>> acked;  // by whom, which write
    std::optional<eversion_t> early;  // the write in the primary's fan-out reply
    int result = 0;
    int attempts = 0;
    ceph::mono_time sent;
    rt::Event done;
  };
  struct OsdConn {
    std::shared_ptr<net::Msgr2Conn> conn;
    std::shared_ptr<rt::Event> connecting;  // set when the attempt ends
    // What the OSD told us to keep, on this connection, by its id (osd/backoff.h).
    struct Blocked {
      spg_t pg;
      hobject_t begin, end;
      bool contains(const spg_t& p, const hobject_t& o) const {
        return p == pg && (o == begin || (begin < o && o < end));
      }
    };
    std::map<uint64_t, Blocked> blocked;
    bool blocks(const spg_t& p, const hobject_t& o) const {
      return conn && !conn->closed() &&
             std::any_of(blocked.begin(), blocked.end(), [&](auto& b) { return b.second.contains(p, o); });
    }
  };

  int init(std::string* err);  // start()'s first part: needs no monitor
  void handle_map(ceph::ref_t<MOSDMap> m);
  void handle_backoff(net::Msgr2Conn& c, const MOSDBackoff& b);
  void handle_reply(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m);
  void send_op(ceph_tid_t tid, Pending& p);
  hobject_t object_of(const Pending& p, spg_t* pg) const;  // by our map
  rt::Task<std::shared_ptr<net::Msgr2Conn>> conn(int osd);
  rt::Task<void> connect(int osd);
  rt::Task<void> resend_loop();
  void finish(ceph_tid_t tid, int r);
  void finish_read(Pending& p, MOSDOpReply& m);

  CephContext* cct_;
  rt::Reactor& reactor_;
  ceph::async::io_context_pool poolctx_;
  std::unique_ptr<Messenger> msgr_;
  MonClient monc_;
  bool started_ = false;
  std::unique_ptr<net::Msgr2Server> srv_;
  std::shared_ptr<const OSDMap> map_;
  rt::Event have_map_;
  std::map<int, OsdConn> osds_;
  std::map<ceph_tid_t, std::shared_ptr<Pending>> pending_;
  ceph_tid_t last_tid_ = 0;
  bool stopping_ = false;
  bool resend_running_ = false;
  std::thread refresh_;  // resend_loop()'s refresh_map()
  ClientStats stats_;
};

}  // namespace nvosd::client
