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
//
//   nvosd-bench ... --read [--rdma PROVIDER --rdma-addr IP] [--mode both|usual|rdma] [--verify]
//
// Reads instead, after --fill or of an earlier run's: usual ones, whose data comes in the reply
// and is copied to where it belongs, and those that the OSD writes there (--rdma, and --bs of 1 MiB
// at least; osd/oob_push.h). --verify compares each one. Exits with 1 if one failed or differs.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <random>
#include <vector>

#include "client/client.h"
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "osd/oob_push.h"
#include "osd/oob_window.h"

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
// What a filled object has at off: known without having it.
std::string content(unsigned object, uint64_t off, uint64_t len) {
  std::string s(len, 0);
  auto word = [&](uint64_t i) { return (i + 1) * 0x9e3779b97f4a7c15ull ^ (uint64_t(object) << 32 | object); };
  for (uint64_t i = 0; i < len; ++i) s[i] = char(word((off + i) / 8) >> ((off + i) % 8 * 8));
  return s;
}
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  std::string pool = "nv3", mode = "both";
  unsigned qd = 1, rounds = 3, objects = 64, bs = 4096;
  double seconds = 10, warm = 2;
  bool fill = false, read = false, verify = false;
  std::string rdma, rdma_addr;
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
    else if (ceph_argparse_flag(args, i, "--read", (char*)nullptr)) read = true;
    else if (ceph_argparse_flag(args, i, "--verify", (char*)nullptr)) verify = true;
    else if (ceph_argparse_witharg(args, i, &val, "--rdma", (char*)nullptr)) rdma = val;
    else if (ceph_argparse_witharg(args, i, &val, "--rdma-addr", (char*)nullptr)) rdma_addr = val;
    else ++i;
  }
  const std::string ours = read ? "rdma" : "fanout";
  if (mode != "both" && mode != "usual" && mode != ours) {
    std::cerr << "--mode must be both, usual or " << ours << "\n";
    return 2;
  }
  const uint64_t obj_size = 4 << 20;
  if (!bs || bs > obj_size || !objects || !qd) {
    std::cerr << "--bs must be from 1 to " << obj_size << ", --objects and --qd at least 1\n";
    return 2;
  }
  if (read && mode != "usual" && rdma.empty()) {
    std::cerr << "--read needs --rdma PROVIDER, or --mode usual\n";
    return 2;
  }
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(cct.get());

  // Where reads go: bs bytes for each at once.
  std::vector<char> own;
  std::unique_ptr<oob::Window> window;
  std::vector<std::string> tokens(qd);
  std::string err;
  if (read && mode != "usual") {
    window = oob::Window::open(rdma, rdma_addr, size_t(qd) * bs, &err);
    for (unsigned w = 0; window && w < qd; ++w)
      if ((tokens[w] = window->token(size_t(w) * bs, bs)).empty()) err = "cannot lend memory", window.reset();
    if (!window) {
      std::cerr << "nvosd-bench: " << err << "\n";
      return 1;
    }
  } else if (read) {
    own.resize(size_t(qd) * bs);
  }
  char* const mem = window ? window->data() : own.data();
  rt::Reactor reactor;
  client::Client cl(cct.get(), reactor);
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
            if (read) {
              char* const to = mem + size_t(w) * bs;
              std::optional<oob::Delivery> into;
              if (fanout) {
                into.emplace();
                into->token = tokens[w];
              }
              auto got = co_await cl.read(pid, oid, off, bs, std::move(into));
              if (got.landed) window->sync();
              else if (got.r > 0) got.data.begin().copy(got.r, to);  // (an application wants it there)
              if (got.r == int(bs))
                r.lat.push_back(std::chrono::duration<double, std::micro>(
                                    std::chrono::steady_clock::now() - s).count());
              if (got.r != int(bs) || (verify && content(std::stoul(oid.substr(4)), off, bs) != std::string_view(to, bs))) {
                std::cerr << "read " << oid << " at " << off << ": "
                          << (got.r == int(bs) ? "wrong data" : std::to_string(got.r)) << "\n";
                rc = 1;
                break;
              }
              // Something may still come there.
              if (!got.settled) co_await reactor.sleep_for(oob::kLease + oob::kDrain + std::chrono::seconds(1));
              continue;
            }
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
      for (unsigned i = 0; i < objects && !rc; ++i) {
        ceph::bufferlist whole;
        whole.append(content(i, 0, obj_size));
        std::string oid = "nvb_" + std::to_string(i);
        if (int r = co_await cl.write(pid, oid, 0, whole, false); r < 0) {
          std::cerr << "write " << oid << ": " << r << "\n";
          rc = 1;
        }
      }
    }
    co_await run(mode == ours, warm);  // objects exist, connections up
    for (unsigned i = 0; i < rounds; ++i) {
      if (mode != ours) {
        auto r = co_await run(false, seconds);
        print("usual", r);
      }
      if (mode != "usual") {
        auto r = co_await run(true, seconds);
        print(ours.c_str(), r);
      }
    }
    auto& st = cl.stats();
    std::printf("client: %lu writes, %lu completed by fan-out, %lu by the usual reply, %lu resends, "
                "%lu errors\n",
                st.writes, st.fanout, st.usual, st.resends, st.errors);
    if (read) std::printf("client: %lu reads, %lu written into its memory\n", st.reads, st.landed);
    cl.stop();
    reactor.stop();
  });
  reactor.run();
  cl.shutdown();
  return rc;
}
