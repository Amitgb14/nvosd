#include "osd/mon_session.h"

#include "auth/RotatingKeyRing.h"
#include "common/Cond.h"
#include "common/errno.h"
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
                       rt::Reactor& reactor, MapHandler on_map)
    : Dispatcher(cct),
      cct_(cct),
      reactor_(reactor),
      on_map_(std::move(on_map)),
      poolctx_(1),
      msgr_(new AnnouncingMessenger(cct, entity_name_t::OSD(whoami),
                                    public_addrs.front().get_nonce(), public_addrs)),
      monc_(cct, poolctx_) {}

MonSession::~MonSession() { shutdown(); }

int MonSession::start(double timeout, std::string* err) {
  if (int r = monc_.build_initial_monmap(); r < 0) {
    *err = "cannot build monmap: " + cpp_strerror(r);
    return r;
  }
  msgr_->set_default_policy(Messenger::Policy::lossy_client(0));
  monc_.set_messenger(msgr_.get());
  msgr_->add_dispatcher_tail(this);
  msgr_->start();
  started_ = true;
  monc_.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  if (int r = monc_.init(); r < 0) {
    *err = "monclient init: " + cpp_strerror(r);
    return r;
  }
  if (int r = monc_.authenticate(timeout); r < 0) {
    *err = "authentication with the monitors failed: " + cpp_strerror(r);
    return r;
  }
  if (int r = monc_.wait_auth_rotating(timeout); r < 0) {
    *err = "no rotating service keys from the monitors: " + cpp_strerror(r);
    return r;
  }
  return 0;
}

void MonSession::shutdown() {
  if (!started_) return;
  started_ = false;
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
  if (monc_.sub_want("osdmap", from, 0)) monc_.renew_subs();
}

void MonSession::got_osdmap(epoch_t e) { monc_.sub_got("osdmap", e); }

void MonSession::send(Message* m) { monc_.send_mon_message(m); }

const KeyStore* MonSession::service_keys() const { return monc_.rotating_secrets.get(); }

bool MonSession::ms_dispatch(Message* m) {
  if (m->get_type() != CEPH_MSG_OSD_MAP) return false;
  auto map = ceph::ref_t<MOSDMap>(static_cast<MOSDMap*>(m), false);
  reactor_.post([this, map = std::move(map)]() mutable { on_map_(std::move(map)); });
  return true;
}

}  // namespace nvosd::osd
