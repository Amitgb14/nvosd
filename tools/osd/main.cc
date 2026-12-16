// nvosd-osd: the OSD daemon.
//
// Usage: nvosd-osd --osd-data DIR -c ceph.conf [--addr IP] [--port N] [--poll]
//                  [--durability lab|plp|flush] [--mkfs [--size GiB]]
//   DIR holds 'fsid' (the OSD's uuid, from 'ceph osd new') and 'keyring';
//   the OSD id is the directory's name (scripts/test-cluster.sh create-osd).
//   The store is DIR/block (an image file, or a symlink to a block device).
//   --mkfs formats it and exits.
#include <signal.h>
#include <unistd.h>

#include <thread>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <map>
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
  bool poll = false, mkfs = false;
  std::string durability = "lab";
  uint64_t size_gib = 4;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--osd-data", (char*)nullptr)) data = val;
    else if (ceph_argparse_witharg(args, i, &val, "--addr", (char*)nullptr)) addr = val;
    else if (ceph_argparse_witharg(args, i, &val, "--port", (char*)nullptr)) port = std::stoi(val);
    else if (ceph_argparse_flag(args, i, "--poll", (char*)nullptr)) poll = true;
    else if (ceph_argparse_flag(args, i, "--mkfs", (char*)nullptr)) mkfs = true;
    else if (ceph_argparse_witharg(args, i, &val, "--size", (char*)nullptr)) size_gib = std::stoull(val);
    else if (ceph_argparse_witharg(args, i, &val, "--durability", (char*)nullptr)) durability = val;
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
  cfg.store_path = (fs::path(data) / "block").string();
  if (durability == "lab") cfg.store_opts.durability = nvosd::store::Durability::kLab;
  else if (durability == "plp") cfg.store_opts.durability = nvosd::store::Durability::kPlp;
  else if (durability == "flush") cfg.store_opts.durability = nvosd::store::Durability::kFlush;
  else {
    std::cerr << "--durability must be lab, plp or flush\n";
    return 2;
  }

  if (mkfs) {
    nvosd::rt::Reactor reactor;
    int r = -1;
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      r = co_await nvosd::store::Store::mkfs(cfg.store_path, size_gib << 30, cfg.store_opts);
    });
    reactor.run();
    if (r < 0) {
      std::cerr << "mkfs " << cfg.store_path << ": " << strerror(-r) << "\n";
      return 1;
    }
    std::cout << "formatted " << cfg.store_path << " (" << size_gib << " GiB)\n";
    return 0;
  }

  // SIGINT/SIGTERM: blocked in every thread, taken by a waiter thread that
  // asks the reactor for a clean stop (mark down, checkpoint).
  sigset_t sigs;
  sigemptyset(&sigs);
  sigaddset(&sigs, SIGINT);
  sigaddset(&sigs, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &sigs, nullptr);

  std::string name = "osd." + std::to_string(id);
  std::string keyring = (fs::path(data) / "keyring").string();
  args.push_back("-n");
  args.push_back(name.c_str());
  args.push_back("-k");
  args.push_back(keyring.c_str());
  // nvosd defaults (an explicit setting still wins):
  // - PG logs trimmed 10 entries at a time, not 100: a trim is on the write
  //   path, and 100 at once put ~200 us on 1% of writes (the p99).
  std::map<std::string, std::string> defaults = {
      {"osd_pg_log_trim_min", "10"},
  };
  auto cct = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_DAEMON,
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
  int mrc = 0;
  nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
    mrc = co_await osd.mount(&err);
    reactor.stop();
  });
  reactor.run();
  if (mrc < 0) {
    std::cerr << "nvosd-osd: cannot mount the store: " << err << "\n";
    return 1;
  }
  if (int r = osd.start(&err); r < 0) {
    std::cerr << "nvosd-osd: " << err << "\n";
    return 1;
  }
  std::cout << name << " listening on " << cfg.public_addrs << ", store "
            << cfg.store_path << " (" << durability << ")" << std::endl;
  int rc = 0;
  nvosd::rt::spawn(osd.run(listener));
  std::thread([&] {
    int sig;
    sigwait(&sigs, &sig);
    reactor.post([&] {
      nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
        std::cout << "stopping" << std::endl;
        co_await osd.stop();
        reactor.stop();
      });
    });
  }).detach();
  reactor.run();
  auto& st = osd.stats();
  std::cout << "ops " << st.ops << " (writes " << st.writes << ", reads " << st.reads
            << ", errors " << st.errors << ", misdirected " << st.misdirected << ")" << std::endl;
  return rc < 0 ? 1 : 0;
}
