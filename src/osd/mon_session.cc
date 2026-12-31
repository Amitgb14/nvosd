#include "osd/mon_session.h"

#include <boost/asio/post.hpp>

#include "auth/RotatingKeyRing.h"
#include "common/Cond.h"
#include "common/errno.h"
#include "messages/MLogAck.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDPGCreate2.h"
#include "msg/async/AsyncMessenger.h"

namespace nvosd::osd {

namespace {
// An AsyncMessenger that announces a fixed address (our reactor's listener)
// without binding it. learned_addr() keeps addresses that are not blank.
class AnnouncingMessenger : public AsyncMessenger {
 public:
  AnnouncingMessenger(CephContext* cct, entity_name_t name, uint64_t nonce,
                      const entity_addrvec_t& addrs)
      : AsyncMessenger(cct, name, "async+posix", "nvosd-mon", nonce) {
    set_myaddrs(addrs);
  }
};
}  // namespace

MonSession::MonSession(CephContext* cct, int whoami, entity_addrvec_t public_addrs,
                       rt::Reactor& reactor, MsgHandler on_msg)
    : Dispatcher(cct),
      cct_(cct),
      reactor_(reactor),
      on_msg_(std::move(on_msg)),
      poolctx_(1),
      msgr_(new AnnouncingMessenger(cct, entity_name_t::OSD(whoami),
                                    public_addrs.front().get_nonce(), public_addrs)),
      monc_(cct, poolctx_),
      mgrc_(cct, msgr_.get(), &monc_.monmap),
      whoami_(whoami),
      public_addrs_(public_addrs) {}

MonSession::~MonSession() { shutdown(); }

int MonSession::start(double timeout, std::string* err) {
  if (int r = monc_.build_initial_monmap(); r < 0) {
    *err = "cannot build monmap: " + cpp_strerror(r);
    return r;
  }
  msgr_->set_default_policy(Messenger::Policy::lossy_client(0));
  monc_.set_messenger(msgr_.get());
  msgr_->add_dispatcher_tail(&mgrc_);
  msgr_->start();
  started_ = true;
  monc_.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  if (int r = monc_.init(); r < 0) {
    *err = "monclient init: " + cpp_strerror(r);
    return r;
  }
  // Before MonClient, which keeps the answers to log messages for itself. (Nothing is connected yet.)
  msgr_->add_dispatcher_head(this, Dispatcher::PRIORITY_HIGH);
  if (int r = monc_.authenticate(timeout); r < 0) {
    *err = "authentication with the monitors failed: " + cpp_strerror(r);
    return r;
  }
  if (int r = monc_.wait_auth_rotating(timeout); r < 0) {
    *err = "no rotating service keys from the monitors: " + cpp_strerror(r);
    return r;
  }
  fsid_ = monc_.get_fsid();
  mgrc_.set_pgstats_cb([this]() -> MPGStats* {
    std::lock_guard l(stats_lock_);
    auto* m = new MPGStats(fsid_, stats_ ? stats_->epoch : 0);
    if (stats_) {
      m->osd_stat = stats_->osd_stat;
      m->pg_stat = stats_->pg_stat;
    }
    return m;
  });
  mgrc_.init();
  monc_.sub_want("mgrmap", 0, 0);
  monc_.renew_subs();
  return 0;
}

void MonSession::shutdown() {
  if (!started_) return poolctx_.stop();
  started_ = false;
  mgrc_.shutdown();
  monc_.shutdown();
  msgr_->shutdown();
  msgr_->wait();
  poolctx_.stop();
}

int MonSession::command(const std::string& json, ceph::bufferlist* out, std::string* outs) {
  C_SaferCond done;
  monc_.start_mon_command({json}, {}, out, outs, &done);
  return done.wait();
}

void MonSession::subscribe_osdmap(epoch_t from) {
  if (!started_) return;  // (tests: no monitors)
  if (monc_.sub_want("osdmap", from, 0)) monc_.renew_subs();
}

void MonSession::resubscribe_osdmap(epoch_t have) {
  if (!started_) return;
  monc_.sub_unwant("osdmap");
  monc_.sub_want("osdmap", have, 0);
  monc_.renew_subs();
}

void MonSession::got_osdmap(epoch_t e) { monc_.sub_got("osdmap", e); }

void MonSession::newest_osdmap(std::function<void(std::optional<uint64_t>)> fn) {
  monc_.get_version("osdmap", [this, fn = std::move(fn)](boost::system::error_code ec, version_t newest,
                                                        version_t) {
    reactor_.post([fn, e = ec ? std::nullopt : std::optional<uint64_t>(newest)] { fn(e); });
  });
}

void MonSession::subscribe_pg_creates(epoch_t from) {
  if (monc_.sub_want("osd_pg_creates", from, 0)) monc_.renew_subs();
}

void MonSession::run(std::function<void()> fn) { boost::asio::post(poolctx_.get_io_context(), std::move(fn)); }

void MonSession::send(Message* m) { monc_.send_mon_message(m); }

bool MonSession::mark_down_now(epoch_t e, std::chrono::milliseconds timeout) {
  std::unique_lock l(down_lock_);
  down_answered_ = false;
  send(new MOSDMarkMeDown(fsid(), whoami_, public_addrs_, e, true /* answer */));
  return down_cv_.wait_for(l, timeout, [this] { return down_answered_; });
}

void MonSession::set_stats(ceph::ref_t<MPGStats> snapshot) {
  std::lock_guard l(stats_lock_);
  stats_ = std::move(snapshot);
}

const KeyStore* MonSession::service_keys() const { return monc_.rotating_secrets.get(); }

void MonSession::ms_handle_connect(Connection* c) {
  if (c->get_peer_type() != CEPH_ENTITY_TYPE_MON) return;
  if (on_connect) on_connect();
  if (on_session) reactor_.post([this] { on_session(); });
}

bool MonSession::ms_dispatch(Message* m) {
  switch (m->get_type()) {
    case MSG_LOGACK:
      if (on_log_ack) on_log_ack(static_cast<MLogAck*>(m)->last);
      return false;  // (MonClient lets go of it)
    case CEPH_MSG_OSD_MAP:
    case MSG_OSD_PG_CREATE2:
    case MSG_OSD_SCRUB2:
    case MSG_MON_GET_PURGED_SNAPS_REPLY:
    case MSG_OSD_MARK_ME_DOWN:  // the answer to ours
      break;
    default:
      return false;
  }
  if (m->get_type() == MSG_OSD_MARK_ME_DOWN) {
    std::lock_guard l(down_lock_);
    down_answered_ = true;
    down_cv_.notify_all();
  }
  auto ref = ceph::ref_t<Message>(m, false);
  reactor_.post([this, ref = std::move(ref)]() mutable { on_msg_(std::move(ref)); });
  return true;
}

}  // namespace nvosd::osd
