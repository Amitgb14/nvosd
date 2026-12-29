// Would another way than LRU to choose what a data cache drops give more hits?
// (#184, bench/results/cache-sim.md)
//
//   sim TRACE [-s BYTES|mixed] [-p POOL] [-m HOST] [-x copy|model|models] [-c CORES] [-j JOBS] [-w WAYS] [-l LIMITS] [-W]
//
// TRACE: a file of prep.py, or prompts:OBJECTS:SEED, or objects:N:READS:ZIPF:SEED.
// LIMITS: percent of the data, or bytes with a B at the end.
// Prints for each limit and way: hits by reads and by bytes (percent), and of the scan's bytes.
#include <unistd.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <thread>

#include "trace.h"

using namespace cachesim;

static std::vector<std::string> split(const std::string& s, char by) {
  std::vector<std::string> v;
  std::istringstream in(s);
  for (std::string x; std::getline(in, x, by);) v.push_back(x);
  return v;
}
static double number(const std::string& s, double least, double most) {
  char* end;
  const double v = std::strtod(s.c_str(), &end);
  if (s.empty() || *end || !(v >= least && v <= most)) throw "not a number that fits here: '" + s + "'";
  return v;
}

int main(int argc, char** argv) try {
  uint32_t bytes = 1 << 20;
  double pool = 0, host = 0;
  Scan scan = Scan::kNone;
  unsigned cores = 4, jobs = 4;
  bool keep_writes = false;
  auto which = ways();
  auto limits = split("1,5,10,25,50", ',');
  for (int o; (o = getopt(argc, argv, "s:p:m:x:c:j:w:l:W")) != -1;) {
    const std::string a = optarg ? optarg : "";
    if (o == 's') bytes = a == "mixed" ? 0 : uint32_t(number(a, 1, 1 << 30));
    else if (o == 'p') pool = number(a, 0, 1);
    else if (o == 'm') host = number(a, 0, 1);
    else if (o == 'x') {
      if (a != "copy" && a != "model" && a != "models") throw "no such scan: " + a;
      scan = a == "copy" ? Scan::kCopy : a == "model" ? Scan::kSameModel : Scan::kNewModels;
    } else if (o == 'c') cores = unsigned(number(a, 1, 1024));
    else if (o == 'j') jobs = unsigned(number(a, 1, 6));
    else if (o == 'w') which = split(a, ',');
    else if (o == 'l') limits = split(a, ',');
    else if (o == 'W') keep_writes = true;
    else return 2;
  }
  if (optind + 1 != argc) throw std::string("one trace, please (see the top of sim.cc)");
  const auto name = split(argv[optind], ':');
  Trace t;
  if (name.size() == 3 && name[0] == "prompts")
    t = kv(prompts(uint32_t(number(name[1], 1, 1 << 28)), uint64_t(number(name[2], 0, 1e9))), bytes, pool, host);
  else if (name.size() == 5 && name[0] == "objects")
    t = objects(uint32_t(number(name[1], 1, 1 << 28)), uint64_t(number(name[2], 0, 4e9)), bytes ? bytes : 1 << 20,
                number(name[3], 0, 5), uint64_t(number(name[4], 0, 1e9)));
  else
    t = kv(load(argv[optind]), bytes, pool, host);
  t = with(t, scan);
  if (t.ev.size() >= kNil) throw std::string("the trace is too long");
  std::vector<uint32_t> next;
  if (std::find(which.begin(), which.end(), "best") != which.end()) next = next_reads(t);
  struct Job {
    uint64_t limit;
    std::string way;
    Result r;
  };
  std::vector<Job> all;
  for (auto& l : limits) {
    const bool abs = !l.empty() && l.back() == 'B';
    const double v = number(abs ? l.substr(0, l.size() - 1) : l, 0, abs ? 1e15 : 100);
    for (auto& w : which) {
      PerCore(w, 0, 1, {});  // (is there such a way?)
      all.push_back({uint64_t(abs ? v : v / 100 * double(t.data)), w, {}});
    }
  }
  std::atomic<size_t> at{0};
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < jobs; ++i)
    threads.emplace_back([&] {
      for (size_t j; (j = at++) < all.size();) all[j].r = run(t, next, all[j].way, all[j].limit, cores, keep_writes);
    });
  for (auto& x : threads) x.join();
  std::printf("# data %.2f GiB, %zu objects, %lu reads of %.2f GiB, scan %.2f GiB\n", double(t.data) / 0x1p30, t.size.size(),
              all.empty() ? 0ul : (unsigned long)all[0].r.reads, all.empty() ? 0 : double(all[0].r.bytes) / 0x1p30,
              all.empty() ? 0 : double(all[0].r.other_bytes) / 0x1p30);
  for (size_t i = 0; i < all.size(); ++i)
    std::printf("%s %s %.2f %.2f %.2f\n", limits[i / which.size()].c_str(), all[i].way.c_str(), all[i].r.by_reads(),
                all[i].r.by_bytes(), all[i].r.other_bytes ? 100 * all[i].r.other_hits / double(all[i].r.other_bytes) : 0);
  return 0;
} catch (const std::string& e) {
  std::fprintf(stderr, "sim: %s\n", e.c_str());
  return 1;
}
