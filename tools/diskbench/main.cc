// nvosd-diskbench: the latency floor of our disk path. Durable 4K writes at
// queue depth 1 through the reactor, on a device or an image file.
//
// Usage: nvosd-diskbench FILE [--size GiB] [--count N] [--bs BYTES]
//                             [--mode dsync|fdatasync|none] [--poll]
//   dsync:     O_DIRECT|O_DSYNC, each write durable on completion (default)
//   fdatasync: O_DIRECT write, then fdatasync
//   none:      O_DIRECT only (not durable on drives with a volatile cache)
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "rt/aligned.h"
#include "rt/reactor.h"

using namespace nvosd::rt;

int main(int argc, char** argv) {
  if (argc < 2) {
    std::fprintf(stderr, "usage: nvosd-diskbench FILE [--size GiB] [--count N] "
                         "[--bs BYTES] [--mode dsync|fdatasync|none] [--poll]\n");
    return 2;
  }
  std::string path = argv[1], mode = "dsync";
  uint64_t size_gib = 1, count = 20000, bs = 4096;
  bool poll = false;
  for (int i = 2; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&] { return i + 1 < argc ? std::string(argv[++i]) : std::string(); };
    if (a == "--size") size_gib = std::stoull(next());
    else if (a == "--count") count = std::stoull(next());
    else if (a == "--bs") bs = std::stoull(next());
    else if (a == "--mode") mode = next();
    else if (a == "--poll") poll = true;
    else { std::fprintf(stderr, "unknown option %s\n", a.c_str()); return 2; }
  }
  int flags = O_RDWR | O_CREAT | O_DIRECT | (mode == "dsync" ? O_DSYNC : 0);
  int fd = open(path.c_str(), flags, 0600);
  if (fd < 0) { std::perror(path.c_str()); return 1; }
  uint64_t size = size_gib << 30;
  // Allocate the whole file first, so the benchmark measures overwrites, not
  // file growth (as on a block device).
  if (posix_fallocate(fd, 0, size) != 0) { std::perror("fallocate"); return 1; }

  Reactor r(ReactorOptions{.poll = poll});
  AlignedBuf buf(bs);
  std::mt19937_64 rng(42);
  for (size_t i = 0; i < bs; ++i) buf.data()[i] = char(rng());
  std::vector<double> lat;
  lat.reserve(count);
  long err = 0;

  spawn_fn([&]() -> Task<void> {
    auto& re = Reactor::current();
    uint64_t blocks = size / bs;
    for (uint64_t i = 0; i < count + 100; ++i) {  // first 100 are warm-up
      uint64_t off = (rng() % blocks) * bs;
      auto t0 = Clock::now();
      long res = co_await re.pwrite(fd, buf.data(), bs, off);
      if (res == long(bs) && mode == "fdatasync") res = co_await re.fdatasync(fd) == 0 ? long(bs) : -EIO;
      auto t1 = Clock::now();
      if (res != long(bs)) { err = res; co_return; }
      if (i >= 100) lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
  });
  r.run();
  close(fd);
  if (err) { std::fprintf(stderr, "write failed: %s\n", std::strerror(-err)); return 1; }

  std::sort(lat.begin(), lat.end());
  auto pct = [&](double p) { return lat[std::min(lat.size() - 1, size_t(p * lat.size()))]; };
  double sum = 0;
  for (double v : lat) sum += v;
  std::printf("%s bs=%lu mode=%s poll=%d n=%zu  avg=%.1fus p50=%.1f p99=%.1f p99.9=%.1f max=%.1f  iops=%.0f\n",
              path.c_str(), (unsigned long)bs, mode.c_str(), poll, lat.size(), sum / lat.size(),
              pct(0.50), pct(0.99), pct(0.999), lat.back(), lat.size() / (sum / 1e6));
  return 0;
}
