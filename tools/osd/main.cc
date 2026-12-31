// nvosd-osd: the OSD daemon.
//
// Usage: nvosd-osd --osd-data DIR -c ceph.conf [--addr IP] [--port N]
//                  [--poll-idle-us N | --poll | --no-poll] [--cpus LIST] [--durability lab|plp|flush]
//        nvosd-osd --osd-data DIR --mkfs [--size GiB] [--cores N]
//   DIR holds 'fsid' (the OSD's uuid, from 'ceph osd new') and 'keyring';
//   the OSD id is the directory's name (scripts/test-cluster.sh create-osd).
//   The store is DIR/block (an image file, or a symlink to a block device).
//   --mkfs formats it for N cores (one store region per core) and exits.
//   The OSD then runs one reactor thread per core; --cpus (e.g. 2,3 or
//   2-5) pins core i's thread to the i-th CPU listed. Give each polling
//   core a physical core of its own: a busy-polling thread on the other
//   hyperthread slows it ~30% (QD1 write 131 -> 162 us in a test). Across
//   OSDs on one host that is the deployer's job; within one OSD it warns.
//   --resent-wait-s N, --resent-log-entries N: after an interval change a PG keeps the log
//                entries of writes that clients may send again: for so long if nothing
//                comes of a client (120), so many in all PGs beyond the usual (40000).
//                0, either: none (osd/resent.h).
//   --poll-idle-us N: sleep after N us without work (default 2000). A core
//   that sleeps between two requests must be woken for the second, and wait
//   for whatever has its CPU by then: most of the slowest requests at low
//   load. --poll, or N = 0: never sleep. --no-poll: sleep whenever there is no work.
//   --inject-socket-failures N, for tests: cut a connection to or from another
//   OSD one in N times that it is read or written. Default 0: never. (Ceph's
//   own option ms_inject_socket_failures cuts the one to the monitors.)
//   --inject-hung-io FILE, for tests: the disk does not answer what the lines of
//   FILE say, as long as they are there (looked at 10 times a second):
//   "read|write|flush|submit|all hold|hold-answer|delay=MS [TIMES]", see
//   rt/io_faults.h.
//   Ceph's osd_op_thread_timeout and osd_op_thread_suicide_timeout say when a disk
//   that does not answer counts as hung (osd/health.h).
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <unistd.h>

#include <charconv>
#include <condition_variable>
#include <future>
#include <mutex>
#include <thread>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <map>
#include <string>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "net/tcp.h"
#include "osd/osd.h"
#include "osd/write_limits.h"

namespace fs = std::filesystem;

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  std::string data, addr = "127.0.0.1";
  int port = 0;
  bool poll = true, mkfs = false, boot_without_room = false;
  unsigned poll_idle_us = 2000;  // 0: never sleeps
  std::string durability = "lab", cpus_arg;
  uint64_t size_gib = 4;
  uint32_t cut_one_in = 0;
  std::string hung_io;
  std::string rdma, rdma_addr;  // libfabric's provider, and our address there; empty: none
  uint32_t resent_wait_s = 120, resent_entries = 40000;
  long cache_mb = -1;  // data cache per OSD core; -1: by osd_memory_target
  unsigned mkfs_cores = 1;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--osd-data", (char*)nullptr)) data = val;
    else if (ceph_argparse_witharg(args, i, &val, "--addr", (char*)nullptr)) addr = val;
    else if (ceph_argparse_witharg(args, i, &val, "--port", (char*)nullptr)) port = std::stoi(val);
    else if (ceph_argparse_flag(args, i, "--poll", (char*)nullptr)) {
      poll = true;
      poll_idle_us = 0;
    }
    else if (ceph_argparse_flag(args, i, "--no-poll", (char*)nullptr)) poll = false;
    else if (ceph_argparse_witharg(args, i, &val, "--poll-idle-us", (char*)nullptr)) {
      // (stoul would take "-1", and a cast could make a large one 0: never.)
      auto [end, ec] = std::from_chars(val.data(), val.data() + val.size(), poll_idle_us);
      if (ec != std::errc() || end != val.data() + val.size()) {
        std::cerr << "--poll-idle-us must be a number of microseconds, at most 4294967295\n";
        return 2;
      }
      poll = true;
    }
    else if (ceph_argparse_witharg(args, i, &val, "--inject-socket-failures", (char*)nullptr)) {
      auto [end, ec] = std::from_chars(val.data(), val.data() + val.size(), cut_one_in);
      if (ec != std::errc() || end != val.data() + val.size()) {
        std::cerr << "--inject-socket-failures must be a number, at most 4294967295 (0: none)\n";
        return 2;
      }
    }
    else if (ceph_argparse_witharg(args, i, &val, "--resent-wait-s", (char*)nullptr)) {
      auto [end, ec] = std::from_chars(val.data(), val.data() + val.size(), resent_wait_s);
      if (ec != std::errc() || end != val.data() + val.size()) {
        std::cerr << "--resent-wait-s must be a number of seconds, at most 4294967295 (0: none)\n";
        return 2;
      }
    }
    else if (ceph_argparse_witharg(args, i, &val, "--resent-log-entries", (char*)nullptr)) {
      auto [end, ec] = std::from_chars(val.data(), val.data() + val.size(), resent_entries);
      if (ec != std::errc() || end != val.data() + val.size()) {
        std::cerr << "--resent-log-entries must be a number, at most 4294967295 (0: none)\n";
        return 2;
      }
    }
    else if (ceph_argparse_witharg(args, i, &val, "--inject-hung-io", (char*)nullptr)) hung_io = val;
    else if (ceph_argparse_witharg(args, i, &val, "--rdma", (char*)nullptr)) {
      if (val.empty()) {
        std::cerr << "--rdma must be the name of a libfabric provider, such as tcp or verbs\n";
        return 2;
      }
      rdma = val;
    }
    else if (ceph_argparse_witharg(args, i, &val, "--rdma-addr", (char*)nullptr)) {
      if (val.empty()) {
        std::cerr << "--rdma-addr must be an address of this host\n";
        return 2;
      }
      rdma_addr = val;
    }
    else if (ceph_argparse_flag(args, i, "--mkfs", (char*)nullptr)) mkfs = true;
    else if (ceph_argparse_flag(args, i, "--boot-without-room", (char*)nullptr)) boot_without_room = true;
    else if (ceph_argparse_witharg(args, i, &val, "--size", (char*)nullptr)) size_gib = std::stoull(val);
    else if (ceph_argparse_witharg(args, i, &val, "--durability", (char*)nullptr)) durability = val;
    else if (ceph_argparse_witharg(args, i, &val, "--cores", (char*)nullptr)) mkfs_cores = std::stoul(val);
    else if (ceph_argparse_witharg(args, i, &val, "--cpus", (char*)nullptr)) cpus_arg = val;
    else if (ceph_argparse_witharg(args, i, &val, "--cache-mb", (char*)nullptr)) cache_mb = std::stol(val);
    else ++i;  // ceph options, handled by global_init
  }
  if (data.empty()) {
    std::cerr << "usage: nvosd-osd --osd-data DIR -c ceph.conf [--addr IP] [--port N] [--poll-idle-us N | --poll | --no-poll] [--boot-without-room] [--rdma PROVIDER [--rdma-addr IP]]\n";
    return 2;
  }
  if (!rdma_addr.empty() && rdma.empty()) {
    std::cerr << "--rdma-addr says nothing without --rdma\n";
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
  cfg.cut_one_in = cut_one_in;
  cfg.resent_wait = std::chrono::seconds(resent_wait_s);
  cfg.resent_entries = resent_entries;
  cfg.boot_without_room = boot_without_room;
  cfg.store_path = (fs::path(data) / "block").string();
  if (cache_mb >= 0) cfg.data_cache_fixed = int64_t(cfg.store_opts.cache_bytes = uint64_t(cache_mb) << 20);
  if (durability == "lab") cfg.store_opts.durability = nvosd::store::Durability::kLab;
  else if (durability == "plp") cfg.store_opts.durability = nvosd::store::Durability::kPlp;
  else if (durability == "flush") cfg.store_opts.durability = nvosd::store::Durability::kFlush;
  else {
    std::cerr << "--durability must be lab, plp or flush\n";
    return 2;
  }

  // A client's write must fit in the log of every OSD that gets it.
  cfg.store_opts.min_log = nvosd::osd::kMinLog;

  if (mkfs) {
    nvosd::rt::Reactor reactor;
    int r = -1;
    nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
      r = co_await nvosd::store::Store::mkfs(cfg.store_path, size_gib << 30, cfg.store_opts,
                                             mkfs_cores);
    });
    reactor.run();
    if (r < 0) {
      std::cerr << "mkfs " << cfg.store_path << ": " << strerror(-r);
      if (r == -ENOSPC) std::cerr << " (each core needs more than " << (2 * nvosd::osd::kMinLog >> 20) << " MiB)";
      std::cerr << "\n";
      return 1;
    }
    std::cout << "formatted " << cfg.store_path << " (" << size_gib << " GiB, " << mkfs_cores
              << (mkfs_cores == 1 ? " core" : " cores") << ")\n";
    return 0;
  }
  // SIGINT/SIGTERM: blocked in every thread (the cores' threads inherit
  // the mask), taken by the main thread with sigwait.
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

  std::jthread faults;
  if (!hung_io.empty()) {
    auto look = [hung_io, had = std::string()]() mutable {
      std::ifstream f(hung_io);
      std::string text{std::istreambuf_iterator<char>(f), {}};
      if (text == had) return;
      const bool ok = nvosd::rt::g_io_faults.parse(text);
      nvosd::osd::say("injected: " + (ok ? text.empty() ? "nothing" : text : "not understood: " + text));
      had = std::move(text);
    };
    look();  // what is there now holds from the first I/O
    faults = std::jthread([look](std::stop_token stop) mutable {
      while (!stop.stop_requested()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        look();
      }
    });
  }

  unsigned ncores = 1;
  {
    // How many cores the store has: the first thing we ask of the disk. An OSD that
    // ended because its disk hangs is started again, and hangs right here.
    nvosd::rt::Reactor reactor;
    nvosd::osd::HealthWatch watch({&reactor.sign()}, nvosd::osd::OsdShared::watch_alone(cct.get(), id));
    std::string err;
    if (nvosd::store::Store::shards(cfg.store_path, &ncores, &err) < 0) {
      std::cerr << "nvosd-osd: " << err << "\n";
      return 1;
    }
  }
  std::vector<int> cpus;
  if (!cpus_arg.empty()) {
    // "2,3,6-9"
    std::stringstream ss(cpus_arg);
    for (std::string part; std::getline(ss, part, ',');) {
      auto dash = part.find('-');
      int a = std::stoi(part.substr(0, dash));
      int b = dash == std::string::npos ? a : std::stoi(part.substr(dash + 1));
      for (int c = a; c <= b; ++c) cpus.push_back(c);
    }
    if (cpus.size() < ncores) {
      std::cerr << "nvosd-osd: --cpus lists " << cpus.size() << " CPUs for " << ncores
                << " cores (the store was formatted for " << ncores << ")\n";
      return 2;
    }
    // Hyperthread siblings among this OSD's own CPUs.
    std::map<int, int> phys;  // core id -> first CPU on it
    for (size_t i = 0; i < ncores; ++i) {
      std::ifstream f("/sys/devices/system/cpu/cpu" + std::to_string(cpus[i]) + "/topology/core_id");
      std::ifstream pk("/sys/devices/system/cpu/cpu" + std::to_string(cpus[i]) +
                       "/topology/physical_package_id");
      int core = -1, pkg = 0;
      if (!(f >> core)) continue;
      pk >> pkg;
      auto [it, fresh] = phys.try_emplace(pkg * 1'000'000 + core, cpus[i]);
      if (!fresh)
        std::cerr << "nvosd-osd: warning: CPUs " << it->second << " and " << cpus[i]
                  << " are hyperthreads of one core; two polling reactors there slow each other\n";
    }
  }

  // One reactor thread per core. Work is handed to a core with on_core
  // (which waits for it); after startup the cores run on their own.
  struct Core {
    std::thread thread;
    std::unique_ptr<nvosd::rt::Reactor> reactor;  // made on its thread
  };
  std::vector<Core> cores(ncores);
  {
    std::mutex m;
    std::condition_variable cv;
    unsigned ready = 0;
    for (unsigned i = 0; i < ncores; ++i) {
      cores[i].thread = std::thread([&, i] {
        if (!cpus.empty()) {
          cpu_set_t set;
          CPU_ZERO(&set);
          CPU_SET(cpus[i], &set);
          pthread_setaffinity_np(pthread_self(), sizeof set, &set);
        }
        std::string tname = "nvosd-core" + std::to_string(i);
        pthread_setname_np(pthread_self(), tname.c_str());
        auto r = std::make_unique<nvosd::rt::Reactor>(nvosd::rt::ReactorOptions{.poll = poll, .poll_idle_us = poll_idle_us});
        r->keep_alive(true);
        auto* raw = r.get();
        {
          std::lock_guard l(m);
          cores[i].reactor = std::move(r);
          ++ready;
        }
        cv.notify_all();
        raw->run();
      });
    }
    std::unique_lock l(m);
    cv.wait(l, [&] { return ready == ncores; });
  }
  // Run fn (a coroutine) on core i; returns when it finished.
  auto on_core = [&](unsigned i, std::function<nvosd::rt::Task<void>()> fn) {
    std::promise<void> done;
    cores[i].reactor->post([&] {
      nvosd::rt::spawn_fn([&]() -> nvosd::rt::Task<void> {
        co_await fn();
        done.set_value();
      });
    });
    done.get_future().wait();
  };
  // ... on every core at once.
  auto on_all = [&](std::function<nvosd::rt::Task<void>(unsigned)> fn) {
    std::vector<std::promise<void>> done(ncores);
    for (unsigned i = 0; i < ncores; ++i)
      cores[i].reactor->post([&, i] {
        nvosd::rt::spawn_fn([&, i]() -> nvosd::rt::Task<void> {
          co_await fn(i);
          done[i].set_value();
        });
      });
    for (auto& d : done) d.get_future().wait();
  };

  std::unique_ptr<nvosd::net::TcpListener> listener;
  on_core(0, [&]() -> nvosd::rt::Task<void> {
    listener = std::make_unique<nvosd::net::TcpListener>(*cores[0].reactor, addr, port);
    co_return;
  });
  entity_addr_t a;
  a.parse(("v2:" + addr + ":" + std::to_string(listener->port())).c_str());
  a.set_nonce(std::random_device{}() & 0x7fffffff);
  cfg.public_addrs = entity_addrvec_t(a);
  char host[256] = "localhost";
  gethostname(host, sizeof host);
  cfg.hostname = host;

  cfg.cpus = cpus;
  nvosd::osd::OsdShared shared(cct.get(), cfg, ncores);
  {
    std::vector<const nvosd::rt::IoSign*> signs;
    for (auto& c : cores) signs.push_back(&c.reactor->sign());
    shared.watch(std::move(signs));
  }
  std::vector<std::unique_ptr<nvosd::osd::Osd>> osds(ncores);
  std::vector<int> mrc(ncores, 0);
  std::vector<std::string> merr(ncores);
  on_all([&](unsigned i) -> nvosd::rt::Task<void> {
    osds[i] = std::make_unique<nvosd::osd::Osd>(shared, i, *cores[i].reactor);
    shared.shards[i] = osds[i].get();
    mrc[i] = co_await osds[i]->mount(&merr[i]);
  });
  auto shutdown_cores = [&] {
    for (auto& c : cores) {
      auto* r = c.reactor.get();
      r->post([r] { r->stop(); });
      c.thread.join();
    }
  };
  for (unsigned i = 0; i < ncores; ++i) {
    if (mrc[i] < 0) {
      std::cerr << "nvosd-osd: cannot mount the store"
                << (ncores > 1 ? " (core " + std::to_string(i) + ")" : std::string()) << ": "
                << merr[i] << "\n";
      shutdown_cores();
      _exit(1);  // the other cores' stores: the OS releases them
    }
  }
  // Every core starts from core 0's stored maps.
  on_all([&](unsigned i) -> nvosd::rt::Task<void> {
    if (i) osds[i]->set_maps(osds[0]->maps());
    co_return;
  });
  std::string err;
  if (!rdma.empty()) {
    shared.pusher = nvosd::oob::Pusher::open(
        {.provider = rdma, .node = rdma_addr.empty() ? addr : rdma_addr, .not_cpus = cpus}, &err);
    if (!shared.pusher) {
      std::cerr << "nvosd-osd: --rdma: " << err << "\n";
      shutdown_cores();
      _exit(1);
    }
    std::cout << name << " writes large reads into the memory of clients that ask for it (a prototype): "
              << shared.pusher->describe() << std::endl;
  }
  if (int r = shared.start_mon(*cores[0].reactor, &err); r < 0) {
    std::cerr << "nvosd-osd: " << err << "\n";
    shutdown_cores();
    _exit(1);
  }
  on_all([&](unsigned i) -> nvosd::rt::Task<void> {
    osds[i]->start();
    co_return;
  });
  int fetched = 0;
  on_core(0, [&]() -> nvosd::rt::Task<void> { fetched = co_await osds[0]->refetch_maps(&err); });
  if (fetched < 0) {
    std::cerr << "nvosd-osd: " << err << "\n";
    shutdown_cores();
    _exit(1);
  }
  std::cout << name << " listening on " << cfg.public_addrs << ", store " << cfg.store_path
            << " (" << durability << "), " << ncores << (ncores == 1 ? " core" : " cores")
            << std::endl;
  on_all([&](unsigned i) -> nvosd::rt::Task<void> {
    osds[i]->run(i == 0 ? listener.get() : nullptr);
    co_return;
  });
  shared.health->cores_count(true);

  // SIGINT/SIGTERM (blocked in every thread): a clean stop (mark down,
  // checkpoint every store).
  int sig;
  sigwait(&sigs, &sig);
  std::cout << "stopping" << std::endl;
  shared.health->cores_count(false);
  on_core(0, [&]() -> nvosd::rt::Task<void> { co_await osds[0]->mark_down(); });
  if (shared.pusher) shared.pusher->stop();  // while the cores still run: ops wait for it
  on_all([&](unsigned i) -> nvosd::rt::Task<void> { co_await osds[i]->stop(); });
  shared.health->stop();
  shared.end_mon();
  shutdown_cores();
  shared.client_budget.stop();
  nvosd::osd::OsdStats st;
  for (auto& o : osds) st += o->stats();
  std::cout << "ops " << st.ops << " (writes " << st.writes << ", reads " << st.reads
            << ", not found " << st.not_found << ", errors " << st.errors << ", misdirected " << st.misdirected << ")";
  if (ncores > 1) std::cout << "; " << st.forwarded << " messages passed between cores";
  if (st.failsafe_drops) std::cout << "; " << st.failsafe_drops << " writes dropped (failsafe full)";
  std::cout << "; writes pipelined " << st.pipelined << ", not " << st.unpipelined_writes << " (flags 0x"
            << std::hex << st.last_unpipelined_flags << std::dec << ")";
  if (st.fanout_replies || st.fanout_acks)
    std::cout << "; fan-out: " << st.fanout_replies << " early replies, " << st.fanout_acks
              << " replica acks";
  if (shared.pusher) {
    const auto p = shared.pusher->stats();
    std::cout << "; reads into clients' memory: " << p.pushed << " (" << p.bytes << " bytes), failed " << p.failed
              << ", refused " << p.refused << ", too late " << p.expired;
  }
  std::cout << std::endl;
  // The reactors are stopped: what remains is freed without running.
  osds.clear();
  listener.reset();
  cores.clear();
  return 0;
}
