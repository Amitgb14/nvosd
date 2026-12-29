// The client of bench/key-length (prepare.sh builds it, with the librados of Ceph's image).
//   client CONF KEYRING POOL obj|omap KEYLEN common|differ VALUE ENTRIES CLIENTS STAGE...
// obj: each entry is an object with that name and a value of VALUE bytes. omap: each is a pair in one
// of 64 objects. CLIENTS: so many librados clients, each with its own connection and threads.
// Stages, one after the other; DEPTH requests at once, each from a thread of its own:
//   fill:DEPTH        writes every entry once
//   all:DEPTH         reads every entry once
//   cold:DEPTH:SECS   reads entries once, in an order of their own; each cold stage of a call has as many of them,
//                     and no two have the same. It ends early when it has read all of its own.
//   read:DEPTH:SECS   reads any
//   write:DEPTH:SECS  writes any again, whole
// Prints a line of JSON for each. A failed request, or a read of anything but the entry's value, ends it with 1.
#include <rados/librados.hpp>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <memory>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

#include "keys.h"

using Clock = std::chrono::steady_clock;

namespace {
double cpu() {
  rusage u;
  getrusage(RUSAGE_SELF, &u);
  return u.ru_utime.tv_sec + u.ru_stime.tv_sec + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) / 1e6;
}
[[noreturn]] void die(const std::string& why) {
  std::cerr << "client: " << why << std::endl;
  _exit(1);  // (threads run)
}
uint64_t num(const std::string& s) {
  size_t end = 0;
  uint64_t n = 0;
  try { n = std::stoull(s, &end); } catch (...) {}
  if (s.empty() || end != s.size() || s[0] == '-') die("not a number: '" + s + "'");
  return n;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 11) die("client CONF KEYRING POOL obj|omap KEYLEN common|differ VALUE ENTRIES CLIENTS STAGE...");
  const std::string kind = argv[4], shape = argv[6];
  const unsigned klen = num(argv[5]), vsize = num(argv[7]), nclients = num(argv[9]);
  const uint64_t entries = num(argv[8]);
  if ((kind != "obj" && kind != "omap") || (shape != "common" && shape != "differ")) die("obj or omap, common or differ");
  if (klen < keylen::kId || klen > 1000 || vsize < keylen::kId || !entries || !nclients)
    die("keys of 16 to 1000 bytes, values of 16 at least, one entry and one client at least");
  const bool omap = kind == "omap", common = shape == "common";

  std::vector<std::unique_ptr<librados::Rados>> clients(nclients);
  std::vector<librados::IoCtx> io(nclients);
  for (unsigned c = 0; c < nclients; ++c) {
    clients[c] = std::make_unique<librados::Rados>();
    if (clients[c]->init("admin") < 0 || clients[c]->conf_read_file(argv[1]) < 0 ||
        clients[c]->conf_set("keyring", argv[2]) < 0 || clients[c]->connect() < 0)
      die("cannot connect");
    if (int r = clients[c]->ioctx_create(argv[3], io[c]); r < 0) die("pool: " + std::to_string(r));
    uint64_t size;
    time_t t;
    if (int r = io[c].stat("connects", &size, &t); r != -ENOENT) die("first request: " + std::to_string(r));
  }

  auto holder = [](uint64_t i) { return "omap" + std::to_string(i % 64); };
  auto put = [&](librados::IoCtx& at, uint64_t i) {
    const std::string k = keylen::key(i, klen, common);
    librados::bufferlist bl;
    bl.append(keylen::value(i, vsize));
    if (!omap) return at.write_full(k, bl);
    librados::ObjectWriteOperation op;
    op.omap_set({{k, bl}});
    return at.operate(holder(i), &op);
  };
  auto get = [&](librados::IoCtx& at, uint64_t i) {
    const std::string k = keylen::key(i, klen, common);
    librados::bufferlist bl;
    int r;
    if (omap) {
      std::map<std::string, librados::bufferlist> got;
      int rv = 0;
      librados::ObjectReadOperation op;
      op.omap_get_vals_by_keys({k}, &got, &rv);
      librados::bufferlist none;
      r = at.operate(holder(i), &op, &none);
      if (r >= 0) r = rv;
      if (r >= 0 && got.count(k)) bl = got[k];
    } else {
      r = at.read(k, bl, vsize + 1, 0);
    }
    if (r < 0) return r;
    std::string id;
    keylen::hex(keylen::mix(i), &id);
    return bl.length() == vsize && !std::memcmp(bl.c_str(), id.data(), id.size()) ? 0 : -EILSEQ;
  };

  std::vector<uint64_t> order;  // of the cold stages
  std::atomic<uint64_t> cold{0};
  const uint64_t colds = std::count_if(argv + 10, argv + argc, [](const char* s) { return !std::strncmp(s, "cold:", 5); });
  if (colds > entries) die("fewer entries than cold stages");
  uint64_t cold_end = 0;
  for (int a = 10; a < argc; ++a) {
    std::stringstream ss(argv[a]);
    std::string what, d, s;
    std::getline(ss, what, ':');
    std::getline(ss, d, ':');
    std::getline(ss, s);
    const bool once = what == "fill" || what == "all", timed = what == "cold" || what == "read" || what == "write";
    if (!once && !timed) die("no such stage: " + what);
    const unsigned depth = num(d);
    if (!depth || depth > 1024) die("a depth of 1 to 1024");
    double secs = 0;
    if (timed) try { secs = std::stod(s); } catch (...) {}
    if (timed && !(secs > 0)) die("a stage with a time: " + std::string(argv[a]));
    if (what == "cold" && order.empty()) {
      order.resize(entries);
      for (uint64_t i = 0; i < entries; ++i) order[i] = i;
      std::shuffle(order.begin(), order.end(), std::mt19937_64(7));
    }
    if (what == "cold") cold = cold_end, cold_end += entries / colds;
    std::atomic<uint64_t> next{0};
    std::vector<std::vector<float>> lat(depth);
    std::vector<std::thread> threads;
    const double cpu0 = cpu();
    const auto t0 = Clock::now(), end = t0 + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(secs));
    for (unsigned t = 0; t < depth; ++t)
      threads.emplace_back([&, t] {
        std::mt19937_64 rng(a * 1000 + t);
        auto& at = io[t % nclients];
        const bool writes = what == "fill" || what == "write";
        for (;;) {
          uint64_t i;
          const auto from = Clock::now();
          if (timed && from >= end) break;
          if (once) {
            if ((i = next++) >= entries) break;
          } else if (what == "cold") {
            if ((i = cold++) >= cold_end) break;
            i = order[i];
          } else {
            i = rng() % entries;
          }
          if (int r = writes ? put(at, i) : get(at, i); r < 0) die(what + " of entry " + std::to_string(i) + ": " + std::to_string(r));
          lat[t].push_back(std::chrono::duration<float, std::micro>(Clock::now() - from).count());
        }
      });
    for (auto& t : threads) t.join();
    const double took = std::chrono::duration<double>(Clock::now() - t0).count(), used = cpu() - cpu0;
    std::vector<float> all;
    for (auto& l : lat) all.insert(all.end(), l.begin(), l.end());
    if (all.empty()) die(what + ": nothing was done");
    std::sort(all.begin(), all.end());
    auto pct = [&](double q) { return all[std::min(all.size() - 1, size_t(q * all.size()))]; };
    std::printf("{\"stage\": \"%s\", \"depth\": %u, \"ops\": %zu, \"secs\": %.3f, \"iops\": %.0f, \"p50\": %.1f, \"p99\": %.1f, \"client_cpu\": %.2f}\n",
                what.c_str(), depth, all.size(), took, all.size() / took, pct(0.5), pct(0.99), used / took);
    std::fflush(stdout);
  }
  io.clear();
}
