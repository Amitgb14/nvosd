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

  // Thread-safe. (Virtual: tests have monitors of their own.)
  // The maps from `from` on (0: the newest), now and as they come. Nothing is
  // sent if the subscription is there already: the monitors do not send again
  // what they sent.
  virtual void subscribe_osdmap(epoch_t from);
  // Also what they think we have: everything after `have`, the newest map that we
  // do have (0: none). They forget what they sent only for a subscription from
  // before that, so it is from `have`, which may come again.
  virtual void resubscribe_osdmap(epoch_t have);
  virtual void got_osdmap(epoch_t e);
  // The monitors' newest epoch, to fn on the reactor; none if the session was
  // lost before they answered.
  virtual void newest_osdmap(std::function<void(std::optional<uint64_t>)> fn);
  virtual void subscribe_pg_creates(epoch_t from);
  virtual void send(Message* m);  // takes the reference
  // Asks to be marked down, and waits for the answer, on any thread and without
  // the reactor's help: it may be stuck. False: none in time.
  bool mark_down_now(epoch_t e, std::chrono::milliseconds timeout);

  // Runs fn on a thread of ours that is no core. Not after shutdown().
  void run(std::function<void()> fn);

  // On the reactor, with each new session: what was sent in the last one may be
  // lost. Set before start().
  std::function<void()> on_session;
  // The same on a thread of the messenger, before anything comes from the new one.
  std::function<void()> on_connect;

  // On a thread of the messenger: the monitors have our messages for the cluster log up to this
  // one. Set before start().
  std::function<void(uint64_t seq)> on_log_ack;

  // PG and OSD stats for the mgr: the reactor publishes a snapshot, the
  // MgrClient (on Ceph's threads) reports the latest one.
  void set_stats(ceph::ref_t<MPGStats> snapshot);

  const KeyStore* service_keys() const;
  // A cephx authorizer for connecting to a peer of this type (thread-safe).
  AuthAuthorizer* build_authorizer(int peer_type) const { return monc_.build_authorizer(peer_type); }
  // Once start() is over: before, MonClient may not have the monitors' map, and says zeros. (Virtual: tests.)
  virtual uuid_d fsid() const { return fsid_; }
  uint64_t global_id() const { return monc_.get_global_id(); }

  // Dispatcher
  bool ms_dispatch(Message* m) override;
  void ms_handle_connect(Connection* c) override;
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
  uuid_d fsid_;
};

}  // namespace nvosd::osd
