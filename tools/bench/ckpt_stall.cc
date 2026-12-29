// nvosd-ckpt-stall: how long commits take while the store checkpoints, and what
// they wait for. No cluster: a store of its own in a file, which is made anew
// and removed at the end.
//
//   nvosd-ckpt-stall FILE [--objects 300000] [--qd 16] [--size-gb 5]
//                    [--log-mb 1024] [--index-mb 1500] [--busy-us 0]
//                    [--max-ms 0] [--object-kb 4] [--omap 0]
//                    [--full 0] [--overwrites 0]
//
// It writes new objects of 4 KiB as an OSD does: with two attributes, a PG log
// entry and the PG's info, in 32 PGs. --object-kb: larger ones. --omap 1: what is
// written goes into omap keys of 512 bytes, not into data.
// --full: the new objects end when so many percent of the store are in use, by
// data and index. (Not by Store::fullness(), which counts what the store keeps
// for checkpoints, too: builds that keep more or less could not be compared.)
// --overwrites: after them so many writes of 4 KiB, at random places of the
// objects there are, with a line and percentiles of their own. --index-mb is the index's memory (an OSD of
// one core with an osd_memory_target of 4 GiB gives some 1500). --busy-us: other
// work of the reactor for each commit. A small --size-gb makes space short.
// Every 20000 commits a line; then the percentiles, and each stall of over
// 20 ms. Exits with 1 if a commit took longer than --max-ms (0: no limit), with 2
// if one failed or was refused, as when the store is full.
#include <unistd.h>

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <iostream>
#include <random>
#include <vector>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "os/Transaction.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/ceph_txn.h"
#include "store/store.h"

using namespace nvosd;
using Clk = std::chrono::steady_clock;

namespace {
double ms(Clk::duration d) { return std::chrono::duration<double, std::milli>(d).count(); }
ceph::bufferlist blob(size_t n) {
  ceph::bufferlist b;
  b.append(ceph::buffer::create_page_aligned(n));
  return b;
}
constexpr unsigned kPgs = 32;
constexpr uint64_t kStep = 20000, kLogEntries = 3000;
spg_t pg_of(unsigned i) { return spg_t(pg_t(i, 1)); }
ghobject_t meta_of(unsigned pg) { return ghobject_t(hobject_t(object_t(), "", CEPH_NOSNAP, pg, 1, "")); }

struct Options {
  uint64_t objects = 300000, qd = 16, size_gb = 5, log_mb = 1024, index_mb = 1500, busy_us = 0, max_ms = 0;
  uint64_t object_kb = 4, omap = 0, full = 0, overwrites = 0;
};

rt::Task<int> run(std::string file, Options o) {
  auto& r = rt::Reactor::current();
  store::StoreOptions so{.durability = store::Durability::kLab, .log_size = o.log_mb << 20, .index_memory = o.index_mb << 20};
  if (int rc = co_await store::Store::mkfs(file, o.size_gb << 30, so); rc < 0) {
    std::cerr << "mkfs: " << rc << "\n";
    co_return 2;
  }
  std::string err;
  auto st = co_await store::Store::open(file, so, &err);
  if (!st) {
    std::cerr << err << "\n";
    co_return 2;
  }
  auto commit = [&](ceph::os::Transaction& t) -> rt::Task<int> {
    store::Txn x;
    store::from_ceph(t, &x, nullptr);
    co_return co_await st->commit(std::move(x));
  };
  int bad = 0;
  for (unsigned i = 0; i < kPgs && !bad; ++i) {
    ceph::os::Transaction t;
    t.create_collection(coll_t(pg_of(i)), 5);
    t.touch(coll_t(pg_of(i)), meta_of(i));
    bad = co_await commit(t);
  }

  auto data = blob(4096), whole = blob(o.object_kb << 10), oi = blob(250), ss = blob(35), entry = blob(180), info = blob(900);
  const uint64_t blocks = o.object_kb / 4;
  std::mt19937_64 rng(1);
  uint64_t made = 0;  // objects
  double longest = 0, still = 0;
  bool running = true;
  rt::WaitGroup beat;
  beat.add();
  rt::spawn_fn([&]() -> rt::Task<void> {  // how long the reactor does not come round
    while (running) {
      const auto a = Clk::now();
      co_await r.sleep_for(std::chrono::microseconds(500));
      still = std::max(still, ms(Clk::now() - a) - 0.5);
    }
    beat.done();
  });
  auto oid = [](uint64_t i) {
    char name[80];
    std::snprintf(name, sizeof name, "benchmark_data_host.example_3691541_object%" PRIu64, i);
    return ghobject_t(hobject_t(object_t(name), "", CEPH_NOSNAP, uint32_t(i * 2654435761u), 1, ""));
  };
  std::vector<std::pair<uint64_t, uint64_t>> logs(kPgs);  // first and next entry of each PG's log
  // The write of object i, all of it (new) or 4 KiB of it.
  auto put = [&](ceph::os::Transaction& t, uint64_t i, bool fresh) {
    const ghobject_t g = oid(i);
    const unsigned pg = g.hobj.get_hash() % kPgs;
    const coll_t c(pg_of(pg));
    const uint64_t at = fresh ? 0 : rng() % blocks, n = fresh ? blocks : 1;
    if (o.omap) {
      if (fresh) t.touch(c, g);
      ceph::bufferlist v;
      v.append(std::string(512, 'v'));
      std::map<std::string, ceph::bufferlist> kv;
      for (uint64_t k = at * 8; k < (at + n) * 8; ++k) {
        char key[24];
        std::snprintf(key, sizeof key, "k%08" PRIu64, k);
        kv[key] = v;
      }
      t.omap_setkeys(c, g, kv);
    } else {
      t.write(c, g, at * 4096, n * 4096, fresh ? whole : data);
    }
    t.setattr(c, g, "_", oi);
    if (fresh) t.setattr(c, g, "snapset", ss);
    auto& [first, next] = logs[pg];
    char key[40];
    std::snprintf(key, sizeof key, "0000000123.%020" PRIu64, next++);
    std::map<std::string, ceph::bufferlist> kv{{key, entry}, {"_info", info}};
    t.omap_setkeys(c, meta_of(pg), kv);
    if (next - first > kLogEntries) {
      std::snprintf(key, sizeof key, "0000000123.%020" PRIu64, first++);
      t.omap_rmkeys(c, meta_of(pg), std::set<std::string>{key});
    }
  };
  auto in_use = [&] {
    const auto s = st->stats();
    return 100 * double(s.data_bytes_used + s.index_bytes) / double(s.data_bytes_total);
  };

  // `count` writes, or fewer once `full` percent are in use (0: never).
  auto phase = [&](const char* what, uint64_t count, bool fresh, double full) -> rt::Task<void> {
    std::vector<double> lat;
    lat.reserve(count);
    std::vector<std::pair<double, double>> slow;  // when it began, how long
    uint64_t next = 0, lines = 0;
    double worst = 0;
    still = 0;
    const auto t0 = Clk::now();
    auto last = t0;
    const auto at_first = st->stats();
    auto before = at_first;
    rt::WaitGroup wg;
    wg.add(o.qd);
    for (uint64_t w = 0; w < o.qd; ++w)
      rt::spawn_fn([&]() -> rt::Task<void> {
        while (next < count && !bad && !(full > 0 && in_use() >= full)) {
          ++next;
          ceph::os::Transaction t;
          const uint64_t i = fresh ? made++ : rng() % made;
          put(t, i, fresh);
          const auto a = Clk::now();
          if (int rc = co_await commit(t); rc < 0) {
            if (!bad) std::cerr << what << ": commit " << lat.size() << ": " << rc << "\n";
            bad = rc;
            break;
          }
          const double l = ms(Clk::now() - a);
          lat.push_back(l);
          worst = std::max(worst, l);
          if (l > 20) slow.emplace_back(ms(a - t0), l);
          if (o.busy_us) {
            const auto end = Clk::now() + std::chrono::microseconds(o.busy_us);
            while (Clk::now() < end) {
            }
            co_await r.yield();
          }
          if (lat.size() / kStep <= lines) continue;
          lines = lat.size() / kStep;
          const auto s = st->stats();
          const auto now = Clk::now();
          std::printf("%5" PRIu64 "k %6.0f/s, longest %6.1f ms, reactor away %4.1f ms | %" PRIu64
                      " checkpoints, last %" PRIu64 " MiB in %" PRIu64 " ms | waited for room %" PRIu64 " (%" PRIu64
                      " ms), log or memory %" PRIu64 " (%" PRIu64
                      " ms) | in use %.0f%%, full %.2f, log %.2f, changes %" PRIu64 " MiB\n",
                      lat.size() / 1000, double(kStep) / ms(now - last) * 1000, worst, still, s.checkpoints,
                      s.last_ckpt_bytes >> 20, s.last_ckpt_us / 1000, s.room_waits - before.room_waits,
                      (s.room_wait_us - before.room_wait_us) / 1000,
                      s.log_waits + s.memory_waits - before.log_waits - before.memory_waits,
                      (s.log_wait_us - before.log_wait_us) / 1000, in_use(), s.fullness,
                      double(s.log_used) / double(s.log_size), s.index_changes >> 20);
          std::fflush(stdout);
          last = now;
          before = s;
          worst = still = 0;
        }
        wg.done();
      });
    co_await wg.wait();
    if (lat.empty()) co_return;
    const double secs = ms(Clk::now() - t0) / 1000;
    const auto s = st->stats();
    std::sort(lat.begin(), lat.end());
    longest = std::max(longest, lat.back());
    auto pct = [&](double q) { return lat[std::min(lat.size() - 1, size_t(q * double(lat.size())))]; };
    std::printf("%s: %zu commits, %.0f/s: p50 %.3f p99 %.3f p99.9 %.3f p99.99 %.2f longest %.1f ms | %" PRIu64
                " checkpoints, waited for room %" PRIu64 " ms, log or memory %" PRIu64 " ms | in use %.0f%%, full %.2f\n",
                what, lat.size(), double(lat.size()) / secs, pct(0.5), pct(0.99), pct(0.999), pct(0.9999), lat.back(),
                s.checkpoints - at_first.checkpoints, (s.room_wait_us - at_first.room_wait_us) / 1000,
                (s.log_wait_us - at_first.log_wait_us) / 1000, in_use(), s.fullness);
    std::sort(slow.begin(), slow.end());
    for (size_t i = 0; i < slow.size();) {  // those that began within 50 ms of the one before
      size_t j = i;
      double most = 0;
      do most = std::max(most, slow[j++].second);
      while (j < slow.size() && slow[j].first <= slow[j - 1].first + 50);
      std::printf("  stall at %.0f ms: %zu commits, longest %.1f ms\n", slow[i].first, j - i, most);
      i = j;
    }
    std::fflush(stdout);
  };
  if (!bad) co_await phase("new objects", o.objects, true, double(o.full));
  if (!bad && o.full && in_use() < double(o.full))
    std::printf("only %.0f%% in use: --objects ended before --full\n", in_use());
  if (!bad && o.overwrites) co_await phase("overwrites", o.overwrites, false, 0);
  running = false;
  co_await beat.wait();
  co_await st->close();
  if (bad) co_return 2;
  if (o.max_ms && longest > double(o.max_ms)) {
    std::printf("longer than %" PRIu64 " ms\n", o.max_ms);
    co_return 1;
  }
  co_return 0;
}
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  Options o;
  std::string file;
  const std::pair<const char*, uint64_t*> numbers[] = {
      {"--objects", &o.objects}, {"--qd", &o.qd},           {"--size-gb", &o.size_gb}, {"--log-mb", &o.log_mb},
      {"--index-mb", &o.index_mb}, {"--busy-us", &o.busy_us}, {"--max-ms", &o.max_ms},
      {"--object-kb", &o.object_kb}, {"--omap", &o.omap}, {"--full", &o.full}, {"--overwrites", &o.overwrites}};
  auto usage = [&](const std::string& why) {
    std::cerr << "nvosd-ckpt-stall: " << why << "\nusage: nvosd-ckpt-stall FILE";
    for (auto& [name, v] : numbers) std::cerr << " [" << name << " " << *v << "]";
    std::cerr << "\n";
    return 2;
  };
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    bool known = false;
    for (auto& [name, v] : numbers) {
      if (!ceph_argparse_witharg(args, i, &val, name, (char*)nullptr)) continue;
      if (val.empty() || val.size() > 9 || val.find_first_not_of("0123456789") != std::string::npos)
        return usage(std::string(name) + " must be a number: '" + val + "'");
      *v = std::stoull(val);
      known = true;
      break;
    }
    if (known) continue;
    if (!file.empty() || (*i)[0] == '-') return usage("what is '" + std::string(*i) + "'?");
    file = *i;
    i = args.erase(i);
  }
  if (file.empty()) return usage("which file?");
  if (!o.objects || !o.qd || !o.size_gb || !o.log_mb || !o.index_mb) return usage("only --busy-us, --max-ms, --omap, --full and --overwrites can be 0");
  if (!o.object_kb || o.object_kb % 4 || o.object_kb > 4096) return usage("--object-kb: 4 to 4096, in steps of 4");
  if (o.omap > 1 || o.full > 100) return usage("--omap is 0 or 1, --full at most 100");
  if (o.omap && o.object_kb > 512) return usage("--omap 1: --object-kb at most 512 (an object is one transaction)");
  if (::access(file.c_str(), F_OK) == 0) return usage(file + " is there already");
  std::vector<const char*> none;
  auto cct = global_init(nullptr, none, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  int rc = 2;
  rt::Reactor reactor;
  rt::spawn_fn([&]() -> rt::Task<void> { rc = co_await run(file, o); });
  reactor.run();
  ::unlink(file.c_str());
  return rc;
}
