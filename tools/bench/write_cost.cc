// nvosd-write-cost: how much of a write's CPU time in the store goes to the copy
// into an aligned buffer and to the checksums (#105), and what other ways to do
// the two would take. No cluster: a store of its own in a file, which is made anew
// and removed at the end.
//
//   nvosd-write-cost FILE [--seconds 3] [--qd 8] [--size-gb 4]
//
// CPU time is of the one thread, so other work on the machine shows only in what
// it does to the caches and the clock. "in cache": the data was just read, as the
// messenger does when it checks a frame's crc. "not in cache": it was not.
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <deque>
#include <iostream>
#include <vector>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "include/crc32c.h"
#include "os/Transaction.h"
#include "rt/aligned.h"
#include "rt/reactor.h"
#include "rt/sync.h"
#include "store/ceph_txn.h"
#include "store/store.h"

using namespace nvosd;

namespace {
constexpr size_t kBlock = 4096;
const size_t kSizes[] = {4 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20};

double cpu_us() {
  timespec t;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
  return double(t.tv_sec) * 1e6 + double(t.tv_nsec) / 1e3;
}
// Pages the kernel gave this thread, zeroed, at their first use.
double faults() {
  rusage u;
  getrusage(RUSAGE_THREAD, &u);
  return double(u.ru_minflt);
}
template <typename X>
void keep(X&& x) {
  asm volatile("" : : "g"(&x) : "memory");
}
const unsigned char* u(const char* p) { return reinterpret_cast<const unsigned char*>(p); }

// As checksum() in store.cc: each block's crc32c goes on from the one before.
uint32_t csums(const char* p, size_t n, std::vector<uint32_t>& v) {
  uint32_t c = uint32_t(-1);
  for (size_t k = 0; k < n / kBlock; ++k) v[k] = c = ceph_crc32c(c, u(p) + k * kBlock, kBlock);
  return c;
}

struct Alone {
  double copy, sums, both, one_pass, reused, check, faults;
};

// The two steps alone, for one size. Each is the median of many batches.
Alone alone(size_t size, bool in_cache) {
  const size_t pool_bytes = 256 << 20, n = pool_bytes / size;  // far larger than the last level cache
  static rt::AlignedBuf pool;
  if (!pool.size()) {
    pool = rt::AlignedBuf(pool_bytes, rt::AlignedBuf::Uninit{});
    for (size_t i = 0; i < pool_bytes / 8; ++i) reinterpret_cast<uint64_t*>(pool.data())[i] = i * 0x9e3779b97f4a7c15ull;
  }
  const size_t batch = std::max<size_t>(1, (64 << 10) / size);
  const int rounds = int(std::clamp<size_t>((768 << 20) / (size * batch), 100, 4000));
  size_t at = 0;
  auto measure = [&](auto&& f) {
    std::vector<double> v;
    std::deque<rt::AlignedBuf> held;  // the buffers of the writes in flight
    for (int r = 0; r < rounds; ++r) {
      const size_t first = at;
      at = (at + batch) % (n - n % batch);
      if (in_cache)
        for (size_t i = 0; i < batch; ++i) keep(ceph_crc32c(-1, u(pool.data()) + (first + i) * size, size));
      const double a = cpu_us();
      for (size_t i = 0; i < batch; ++i) {
        f(pool.data() + (first + i) * size, held);
        if (held.size() > 8) held.pop_front();
      }
      v.push_back((cpu_us() - a) / double(batch));
    }
    std::nth_element(v.begin(), v.begin() + v.size() / 2, v.end());
    return v[v.size() / 2];
  };
  Alone r;
  r.copy = measure([&](const char* p, auto& held) {
    rt::AlignedBuf b(size, rt::AlignedBuf::Uninit{});
    std::memcpy(b.data(), p, size);
    keep(b);
    held.push_back(std::move(b));
  });
  r.sums = measure([&](const char* p, auto&) {
    std::vector<uint32_t> v(size / kBlock);
    keep(csums(p, size, v));
  });
  r.both = measure([&](const char* p, auto& held) {  // as the store does it
    rt::AlignedBuf b(size, rt::AlignedBuf::Uninit{});
    std::memcpy(b.data(), p, size);
    std::vector<uint32_t> v(size / kBlock);
    keep(csums(b.data(), size, v));
    held.push_back(std::move(b));
  });
  r.faults = faults();
  measure([&](const char* p, auto& held) {
    rt::AlignedBuf b(size, rt::AlignedBuf::Uninit{});
    std::memcpy(b.data(), p, size);
    held.push_back(std::move(b));
  });
  r.faults = (faults() - r.faults) / double(rounds * batch);
  {
    std::vector<rt::AlignedBuf> bufs;  // as many as there are writes in flight, used in turn
    for (int i = 0; i < 9; ++i) bufs.emplace_back(size);
    size_t turn = 0;
    r.reused = measure([&](const char* p, auto&) {
      auto& b = bufs[turn++ % bufs.size()];
      std::memcpy(b.data(), p, size);
      std::vector<uint32_t> v(size / kBlock);
      keep(csums(b.data(), size, v));
    });
  }
  r.one_pass = measure([&](const char* p, auto& held) {  // block by block
    rt::AlignedBuf b(size, rt::AlignedBuf::Uninit{});
    std::vector<uint32_t> v(size / kBlock);
    uint32_t c = uint32_t(-1);
    for (size_t k = 0; k < size / kBlock; ++k) {
      std::memcpy(b.data() + k * kBlock, p + k * kBlock, kBlock);
      v[k] = c = ceph_crc32c(c, u(b.data()) + k * kBlock, kBlock);
    }
    keep(c);
    held.push_back(std::move(b));
  });
  r.check = measure([&](const char* p, auto&) { keep(ceph_crc32c(-1, u(p), unsigned(size))); });  // the messenger's
  return r;
}

rt::Task<int> commits(std::string file, uint64_t seconds, uint64_t qd, uint64_t size_gb, store::Durability d) {
  auto& r = rt::Reactor::current();
  store::StoreOptions so{.durability = d};
  int bad = co_await store::Store::mkfs(file, size_gb << 30, so);
  std::string err;
  auto st = bad < 0 ? nullptr : co_await store::Store::open(file, so, &err);
  if (!st) {
    std::cerr << "store: " << bad << " " << err << "\n";
    co_return 2;
  }
  const spg_t pg(pg_t(0, 1));
  const coll_t c(pg);
  {
    ceph::os::Transaction t;
    t.create_collection(c, 5);
    store::Txn x;
    store::from_ceph(t, &x, nullptr);
    if (int rc = co_await st->commit(std::move(x)); rc < 0) co_return 2;
  }
  for (size_t size : kSizes) {
    // Buffers of 8 MiB in all, so the data is in the cache as after the messenger.
    std::vector<ceph::bufferlist> data(std::max<size_t>(2, (8 << 20) / size));
    for (size_t i = 0; i < data.size(); ++i) {
      ceph::bufferptr p(ceph::buffer::create_page_aligned(size));
      std::memset(p.c_str(), int(i + 1), size);
      data[i].append(std::move(p));
    }
    const uint64_t objects = std::min<uint64_t>(1024, (512 << 20) / size);
    uint64_t done = 0, next = 0;
    double cpu0 = 0, cpu1 = 0, faults0 = 0, faults1 = 0;
    store::CommitProf p0, p1;
    // A first part that does not count makes the objects and warms up.
    for (bool counts : {false, true}) {
      const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(counts ? seconds : 1);
      const uint64_t least = counts ? 0 : next + objects;
      done = 0;
      p0 = store::g_commit_prof;
      cpu0 = cpu_us();
      faults0 = faults();
      rt::WaitGroup wg;
      wg.add(qd);
      for (uint64_t w = 0; w < qd; ++w)
        rt::spawn_fn([&]() -> rt::Task<void> {
          while (!bad && (next < least || std::chrono::steady_clock::now() < end)) {
            const uint64_t i = next++;
            const uint64_t k = i % objects;
            const ghobject_t g(hobject_t(object_t("o" + std::to_string(size) + "." + std::to_string(k)), "", CEPH_NOSNAP,
                                         uint32_t(k * 2654435761u) << 5 >> 5, 1, ""));
            ceph::os::Transaction t;
            t.write(c, g, 0, size, data[i % data.size()]);
            store::Txn x;
            store::from_ceph(t, &x, nullptr);
            if (int rc = co_await st->commit(std::move(x)); rc < 0) bad = rc;
            ++done;
          }
          wg.done();
        });
      co_await wg.wait();
      cpu1 = cpu_us();
      faults1 = faults();
      p1 = store::g_commit_prof;
    }
    if (bad) {
      std::cerr << "commit: " << bad << "\n";
      break;
    }
    const double cn = double(p1.n - p0.n);
    std::printf("%7zu KiB %9" PRIu64 " commits %9.1f us CPU each | allocate, copy and checksum %8.1f us (%2.0f %%) | "
                "record %5.1f, index %5.1f | %6.1f page faults\n",
                size >> 10, done, (cpu1 - cpu0) / double(done), double(p1.ops_ns - p0.ops_ns) / cn / 1e3,
                double(p1.ops_ns - p0.ops_ns) / cn / 10 / ((cpu1 - cpu0) / double(done)),
                double(p1.rec_ns - p0.rec_ns) / cn / 1e3, double(p1.apply_ns - p0.apply_ns) / cn / 1e3,
                (faults1 - faults0) / double(done));
    std::fflush(stdout);
    // Room for the next size.
    for (uint64_t k = 0; k < objects && !bad; ++k) {
      ceph::os::Transaction t;
      t.remove(c, ghobject_t(hobject_t(object_t("o" + std::to_string(size) + "." + std::to_string(k)), "", CEPH_NOSNAP,
                                       uint32_t(k * 2654435761u) << 5 >> 5, 1, "")));
      store::Txn x;
      store::from_ceph(t, &x, nullptr);
      bad = std::min(0, co_await st->commit(std::move(x)));
    }
    co_await r.sleep_for(std::chrono::milliseconds(1500));  // an idle store takes the space back
  }
  co_await st->close();
  co_return bad ? 2 : 0;
}
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  uint64_t seconds = 3, qd = 8, size_gb = 4;
  std::string file;
  const std::pair<const char*, uint64_t*> numbers[] = {{"--seconds", &seconds}, {"--qd", &qd}, {"--size-gb", &size_gb}};
  auto usage = [&](const std::string& why) {
    std::cerr << "nvosd-write-cost: " << why << "\nusage: nvosd-write-cost FILE [--seconds N] [--qd N] [--size-gb N]\n";
    return 2;
  };
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    bool known = false;
    for (auto& [name, v] : numbers) {
      if (!ceph_argparse_witharg(args, i, &val, name, (char*)nullptr)) continue;
      if (val.empty() || val.size() > 4 || val.find_first_not_of("0123456789") != std::string::npos || std::stoull(val) == 0)
        return usage(std::string(name) + " must be a number from 1 to 9999: '" + val + "'");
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
  if (::access(file.c_str(), F_OK) == 0) return usage(file + " is there already");
  std::vector<const char*> none;
  auto cct = global_init(nullptr, none, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG);
  for (bool in_cache : {true, false}) {
    std::printf("The steps alone, data %s, us of CPU:\n%11s %8s %8s %13s %9s %15s %14s %12s\n", in_cache ? "in cache" : "not in cache",
                "", "copy", "sums", "both, as now", "one pass", "buffers reused", "messenger crc", "page faults");
    for (size_t size : kSizes) {
      const Alone a = alone(size, in_cache);
      std::printf("%7zu KiB %8.2f %8.2f %13.2f %9.2f %15.2f %14.2f %12.1f\n", size >> 10, a.copy, a.sums, a.both, a.one_pass,
                  a.reused, a.check, a.faults);
    }
    std::fflush(stdout);
  }
  int rc = 0;
  for (auto d : {store::Durability::kLab, store::Durability::kFlush}) {
    std::printf("Whole commits, %s, %" PRIu64 " at a time:\n", d == store::Durability::kLab ? "no flushes" : "with flushes", qd);
    rt::Reactor reactor;
    rt::spawn_fn([&]() -> rt::Task<void> { rc = std::max(rc, co_await commits(file, seconds, qd, size_gb, d)); });
    reactor.run();
    ::unlink(file.c_str());
  }
  return rc;
}
