// The OSD's monitor session: Ceph's MonClient and AsyncMessenger, in their
// own threads (core 0's helpers, never on the I/O path). Maps and other
// monitor messages are handed to the reactor with Reactor::post().
#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "common/async/context_pool.h"
#include "messages/MOSDMap.h"
#include "messages/MPGStats.h"
#include "mgr/MgrClient.h"
#include "mon/MonClient.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"
#include "rt/reactor.h"

namespace nvosd::osd {

class MonSession : public Dispatcher {
 public:
  // Gets, on the reactor, the monitor's messages for the OSD: maps and PG
  // creates.
  using MsgHandler = std::function<void(ceph::ref_t<Message>)>;

  // public_addrs: the address our msgr2 server listens on. The monitor
  // records the address this session announces as the OSD's public address,
  // so the session announces public_addrs instead of its own socket.
  MonSession(CephContext* cct, int whoami, entity_addrvec_t public_addrs,
             rt::Reactor& reactor, MsgHandler on_msg);
  ~MonSession() override;

  // Blocking, before the reactor runs: connect, authenticate, fetch the
  // rotating service keys. Returns 0 or -errno; *err explains.
  int start(double timeout, std::string* err);
  void shutdown();

  // Blocking monitor command (startup only). Returns 0 or -errno.
  int command(const std::string& json, ceph::bufferlist* out, std::string* outs);

  // Thread-safe.
  void subscribe_osdmap(epoch_t from);
  void got_osdmap(epoch_t e);
  // The monitors' newest epoch, to fn on the reactor; none if the session was
  // lost before they answered.
  void newest_osdmap(std::function<void(std::optional<uint64_t>)> fn);
  void subscribe_pg_creates(epoch_t from);
  void send(Message* m);  // takes the reference
  // Asks to be marked down, and waits for the answer, on any thread and without
  // the reactor's help: it may be stuck. False: none in time.
  bool mark_down_now(epoch_t e, std::chrono::milliseconds timeout);

  // PG and OSD stats for the mgr: the reactor publishes a snapshot, the
  // MgrClient (on Ceph's threads) reports the latest one.
  void set_stats(ceph::ref_t<MPGStats> snapshot);

  const KeyStore* service_keys() const;
  // A cephx authorizer for connecting to a peer of this type (thread-safe).
  AuthAuthorizer* build_authorizer(int peer_type) const { return monc_.build_authorizer(peer_type); }
  uuid_d fsid() const { return monc_.get_fsid(); }
  uint64_t global_id() const { return monc_.get_global_id(); }

  // Dispatcher
  bool ms_dispatch(Message* m) override;
  bool ms_handle_reset(Connection*) override { return false; }
  void ms_handle_remote_reset(Connection*) override {}
  bool ms_handle_refused(Connection*) override { return false; }

 private:
  CephContext* cct_;
  rt::Reactor& reactor_;
  MsgHandler on_msg_;
  ceph::async::io_context_pool poolctx_;
  std::unique_ptr<Messenger> msgr_;
  MonClient monc_;
  MgrClient mgrc_;
  std::mutex stats_lock_;
  ceph::ref_t<MPGStats> stats_;
  std::mutex down_lock_;
  std::condition_variable down_cv_;
  bool down_answered_ = false;
  int whoami_;
  entity_addrvec_t public_addrs_;
  bool started_ = false;
};

}  // namespace nvosd::osd
