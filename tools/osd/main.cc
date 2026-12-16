// nvosd-osd: the OSD daemon.
//
// Usage: nvosd-osd --osd-data DIR -c ceph.conf [--addr IP] [--port N] [--poll]
//   DIR holds 'fsid' (the OSD's uuid, from 'ceph osd new') and 'keyring';
//   the OSD id is the directory's name (scripts/test-cluster.sh create-osd).
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <string>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "net/tcp.h"
#include "osd/osd.h"

namespace fs = std::filesystem;

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  std::string data, addr = "127.0.0.1";
  int port = 0;
  bool poll = false;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--osd-data", (char*)nullptr)) data = val;
    else if (ceph_argparse_witharg(args, i, &val, "--addr", (char*)nullptr)) addr = val;
    else if (ceph_argparse_witharg(args, i, &val, "--port", (char*)nullptr)) port = std::stoi(val);
    else if (ceph_argparse_flag(args, i, "--poll", (char*)nullptr)) poll = true;
    else ++i;  // ceph options, handled by global_init
  }
  if (data.empty()) {
    std::cerr << "usage: nvosd-osd --osd-data DIR -c ceph.conf [--addr IP] [--port N] [--poll]\n";
    return 2;
  }
  int id;
  try {
    id = std::stoi(fs::path(data).filename().string());
  } catch (...) {
    std::cerr << "the --osd-data directory must be named after the OSD id\n";
    return 2;
  }
  std::string fsid_str;
  std::ifstream(fs::path(data) / "fsid") >> fsid_str;
  nvosd::osd::OsdConfig cfg;
  cfg.whoami = id;
  if (!cfg.osd_fsid.parse(fsid_str.c_str())) {
    std::cerr << "cannot read the OSD uuid from " << data << "/fsid\n";
    return 2;
  }
  std::string name = "osd." + std::to_string(id);
  std::string keyring = (fs::path(data) / "keyring").string();
  args.push_back("-n");
  args.push_back(name.c_str());
  args.push_back("-k");
  args.push_back(keyring.c_str());
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(cct.get());

  nvosd::rt::Reactor reactor(nvosd::rt::ReactorOptions{.poll = poll});
  reactor.keep_alive(true);
  nvosd::net::TcpListener listener(reactor, addr, port);
  entity_addr_t a;
  a.parse(("v2:" + addr + ":" + std::to_string(listener.port())).c_str());
  a.set_nonce(std::random_device{}() & 0x7fffffff);
  cfg.public_addrs = entity_addrvec_t(a);
  char host[256] = "localhost";
  gethostname(host, sizeof host);
  cfg.hostname = host;

  nvosd::osd::Osd osd(cct.get(), cfg, reactor);
  std::string err;
  if (int r = osd.start(&err); r < 0) {
    std::cerr << "nvosd-osd: " << err << "\n";
    return 1;
  }
  std::cout << name << " listening on " << cfg.public_addrs << std::endl;
  nvosd::rt::spawn(osd.serve(listener));
  reactor.run();
  return 0;
}
