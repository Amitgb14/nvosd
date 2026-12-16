// nvosd-msgr-server: our msgr2 server on the reactor, answering every
// MOSDOp with success (no storage). Runs as an OSD identity, so it gets the
// rotating OSD service keys and verifies real cephx authorizers.
//
// Usage: nvosd-msgr-server -n osd.ID [-c conf -k keyring] [--addr IP] [--port N] [--poll]
//                          [--empty-keys]  (test: refuse every client)
#include <iostream>
#include <string>

#include "auth/RotatingKeyRing.h"
#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "net/msgr2.h"
#include "rt/reactor.h"

namespace rt = nvosd::rt;
namespace nnet = nvosd::net;

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_OSD,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  std::string addr = "127.0.0.1";
  int port = 0;
  bool poll = false, empty_keys = false;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--addr", (char*)nullptr)) addr = val;
    else if (ceph_argparse_witharg(args, i, &val, "--port", (char*)nullptr)) port = std::stoi(val);
    else if (ceph_argparse_flag(args, i, "--poll", (char*)nullptr)) poll = true;
    // Test only: verify with no service keys, so every client must be refused.
    else if (ceph_argparse_flag(args, i, "--empty-keys", (char*)nullptr)) empty_keys = true;
    else { std::cerr << "unknown argument " << *i << "\n"; return 2; }
  }
  common_init_finish(cct.get());

  // Monitor session (Ceph's MonClient, its own threads): auth + rotating keys.
  ceph::async::io_context_pool poolctx(1);
  MonClient monc(cct.get(), poolctx);
  if (int r = monc.build_initial_monmap(); r < 0) { std::cerr << "monmap: " << cpp_strerror(r) << "\n"; return 1; }
  std::unique_ptr<Messenger> mmsgr(Messenger::create_client_messenger(cct.get(), "nvosd-mon"));
  mmsgr->set_default_policy(Messenger::Policy::lossy_client(0));
  monc.set_messenger(mmsgr.get());
  mmsgr->start();
  monc.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  if (int r = monc.init(); r < 0) { std::cerr << "monc init: " << cpp_strerror(r) << "\n"; return 1; }
  if (int r = monc.authenticate(30); r < 0) { std::cerr << "auth: " << cpp_strerror(r) << "\n"; return 1; }
  if (int r = monc.wait_auth_rotating(30); r < 0) { std::cerr << "rotating keys: " << cpp_strerror(r) << "\n"; return 1; }

  KeyRing no_keys;
  rt::Reactor reactor(rt::ReactorOptions{.poll = poll});
  nnet::TcpListener listener(reactor, addr, port);
  entity_addr_t me;
  me.parse(("v2:" + addr + ":" + std::to_string(listener.port())).c_str());

  nnet::Msgr2Server srv(
      cct.get(), empty_keys ? static_cast<const KeyStore*>(&no_keys) : monc.rotating_secrets.get(), entity_name_t::OSD(cct->_conf->name.get_id().empty() ? 0 : std::stoi(cct->_conf->name.get_id())),
      entity_addrvec_t(me),
      [&](std::shared_ptr<nnet::Msgr2Conn> c, ceph::ref_t<Message> m) {
        if (m->get_type() != CEPH_MSG_OSD_OP) return;
        auto op = ceph::ref_cast<MOSDOp>(m);
        op->finish_decode();
        auto reply = ceph::make_message<MOSDOpReply>(
            op.get(), 0, op->get_map_epoch(),
            CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, true);
        c->send(std::move(reply));

      });
  std::cout << "listening on " << me << std::endl;
  rt::spawn(srv.serve(listener));
  reactor.run();
  return 0;
}
