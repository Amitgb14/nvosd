// nvosd-bench: write latency with and without client fan-out.
//
//   nvosd-bench -c ceph.conf -n client.admin --keyring K --pool P
//               [--qd 1] [--seconds 10] [--rounds 3] [--objects 64] [--bs 4096]
//               [--mode both|usual|fanout] [--warm 2] [--fill]
//
// Random bs-aligned writes over `objects` 4 MiB objects; with --mode both,
// rounds alternate usual and fan-out runs (so drift hits both alike). Before
// the first: --fill writes every object whole, and --warm seconds of writes do
// not count. The objects (nvb_N) stay. Exits with 1 if a write failed.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <random>
#include <vector>

#include "client/client.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"

using namespace nvosd;

namespace {
struct Result {
  std::vector<double> lat;  // us
  double secs = 0;
};

void print(const char* mode, Result& r) {
  auto& v = r.lat;
  if (v.empty()) {
    std::printf("%-7s no ops\n", mode);
    return;
  }
  std::sort(v.begin(), v.end());
  double sum = 0;
  for (double x : v) sum += x;
  auto pct = [&](double q) { return v[std::min(v.size() - 1, size_t(q * v.size()))]; };
  std::printf("%-7s ops=%zu iops=%.0f avg=%.1fus p50=%.1fus p99=%.1fus p99.9=%.1fus max=%.0fus\n",
              mode, v.size(), v.size() / r.secs, sum / v.size(), pct(0.5), pct(0.99), pct(0.999),
              v.back());
  std::fflush(stdout);
}
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  std::string pool = "nv3", mode = "both";
  unsigned qd = 1, rounds = 3, objects = 64, bs = 4096;
  double seconds = 10, warm = 2;
  bool fill = false;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--pool", (char*)nullptr)) pool = val;
    else if (ceph_argparse_witharg(args, i, &val, "--mode", (char*)nullptr)) mode = val;
    else if (ceph_argparse_witharg(args, i, &val, "--qd", (char*)nullptr)) qd = std::stoul(val);
    else if (ceph_argparse_witharg(args, i, &val, "--rounds", (char*)nullptr)) rounds = std::stoul(val);
    else if (ceph_argparse_witharg(args, i, &val, "--objects", (char*)nullptr)) objects = std::stoul(val);
    else if (ceph_argparse_witharg(args, i, &val, "--bs", (char*)nullptr)) bs = std::stoul(val);
    else if (ceph_argparse_witharg(args, i, &val, "--seconds", (char*)nullptr)) seconds = std::stod(val);
    else if (ceph_argparse_witharg(args, i, &val, "--warm", (char*)nullptr)) warm = std::stod(val);
    else if (ceph_argparse_flag(args, i, "--fill", (char*)nullptr)) fill = true;
    else ++i;
  }
  if (mode != "both" && mode != "usual" && mode != "fanout") {
    std::cerr << "--mode must be both, usual or fanout\n";
    return 2;
  }
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(cct.get());

  rt::Reactor reactor;
  client::Client cl(cct.get(), reactor);
  std::string err;
  if (cl.start(10, &err) < 0) {
    std::cerr << "nvosd-bench: " << err << "\n";
    return 1;
  }
  std::cout << "client address: " << cl.addrs() << std::endl;
  int rc = 0;
  rt::spawn_fn([&]() -> rt::Task<void> {
    co_await cl.connect_all();
    int64_t pid = cl.pool_id(pool);
    if (pid < 0) {
      std::cerr << "no pool " << pool << "\n";
      rc = 1;
      cl.stop();
      reactor.stop();
      co_return;
    }
    ceph::bufferlist data;
    data.append(std::string(bs, 'x'));
    const uint64_t obj_size = 4 << 20;
    auto run = [&](bool fanout, double secs) -> rt::Task<Result> {
      Result r;
      auto t0 = std::chrono::steady_clock::now();
      auto end = t0 + std::chrono::duration<double>(secs);
      rt::WaitGroup wg;
      wg.add(qd);
      for (unsigned w = 0; w < qd; ++w)
        rt::spawn_fn([&, w]() -> rt::Task<void> {
          std::mt19937_64 rng(w * 7919 + fanout);
          while (std::chrono::steady_clock::now() < end) {
            std::string oid = "nvb_" + std::to_string(rng() % objects);
            uint64_t off = (rng() % (obj_size / bs)) * bs;
            auto s = std::chrono::steady_clock::now();
            int r2 = co_await cl.write(pid, oid, off, data, fanout);
            if (r2 < 0) {
              std::cerr << "write " << oid << ": " << r2 << "\n";
              rc = 1;
              break;
            }
            r.lat.push_back(std::chrono::duration<double, std::micro>(
                                std::chrono::steady_clock::now() - s).count());
          }
          wg.done();
        });
      co_await wg.wait();
      r.secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
      co_return r;
    };
    if (fill) {
      ceph::bufferlist whole;
      whole.append(std::string(obj_size, 'x'));
      for (unsigned i = 0; i < objects && !rc; ++i) {
        std::string oid = "nvb_" + std::to_string(i);
        if (int r = co_await cl.write(pid, oid, 0, whole, false); r < 0) {
          std::cerr << "write " << oid << ": " << r << "\n";
          rc = 1;
        }
      }
    }
    co_await run(mode == "fanout", warm);  // objects exist, connections up
    for (unsigned i = 0; i < rounds; ++i) {
      if (mode != "fanout") {
        auto r = co_await run(false, seconds);
        print("usual", r);
      }
      if (mode != "usual") {
        auto r = co_await run(true, seconds);
        print("fanout", r);
      }
    }
    auto& st = cl.stats();
    std::printf("client: %lu writes, %lu completed by fan-out, %lu by the usual reply, %lu resends, "
                "%lu errors\n",
                st.writes, st.fanout, st.usual, st.resends, st.errors);
    cl.stop();
    reactor.stop();
  });
  reactor.run();
  cl.shutdown();
  return rc;
}
