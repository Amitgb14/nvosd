// What a large read costs by where its buffer's memory comes from (#174). Reads a file with O_DIRECT through one libaio
// context on one thread, as a core of the OSD does, and keeps every buffer, as a data cache that is not full does.
//   buffers FILE MODE [depth=8] [size=4] [total=1024]     size of a read and all that is read, in MiB; the file is only read
// MODE:
//   reused  the same few buffers again and again: a cache that is full, the best there can be
//   grow    new memory, a buffer at a time at the end of what there is, as a heap grows; huge pages as the host has them
//   small   new memory in pages of 4 KiB only
//   huge    new memory at multiples of 2 MiB, huge pages asked for (MADV_HUGEPAGE)
//   ready   as huge, and another thread has the kernel fill in the pages up to AHEAD buffers before they are used
// small less huge is what the page faults cost, huge less reused what the zeroing does. One line of JSON. Exit code: 1 if
// something failed, 2 for wrong options.
#include <fcntl.h>
#include <libaio.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23
#endif

namespace {
using Clock = std::chrono::steady_clock;
constexpr uint64_t kMiB = 1 << 20, kHuge = 2 * kMiB;
constexpr uint64_t kAhead = 16;

[[noreturn]] void fail(const char* what, int err) {
  std::fprintf(stderr, "%s: %s\n", what, std::strerror(err));
  std::exit(1);
}
[[noreturn]] void usage(const std::string& why) {
  std::fprintf(stderr, "%s\nbuffers FILE reused|grow|small|huge|ready [depth=8] [size=4] [total=1024]\n", why.c_str());
  std::exit(2);
}
double seconds(Clock::duration d) { return std::chrono::duration<double>(d).count(); }

struct Cost {
  uint64_t faults;
  double user, system;
};
Cost cost(int who) {
  rusage u{};
  getrusage(who, &u);
  auto s = [](const timeval& t) { return double(t.tv_sec) + double(t.tv_usec) / 1e6; };
  return {uint64_t(u.ru_minflt), s(u.ru_utime), s(u.ru_stime)};
}
// This process's memory in huge pages, in KiB; -1: not known.
long huge_kib() {
  FILE* f = std::fopen("/proc/self/smaps_rollup", "re");
  if (!f) return -1;
  char line[256];
  long kib = -1;
  while (std::fgets(line, sizeof line, f))
    if (std::sscanf(line, "AnonHugePages: %ld", &kib) == 1) break;
  std::fclose(f);
  return kib;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) usage("a file and a mode are needed");
  const std::string mode = argv[2];
  if (mode != "reused" && mode != "grow" && mode != "small" && mode != "huge" && mode != "ready") usage("no mode " + mode);
  uint64_t depth = 8, size = 4, total = 1024;
  for (int i = 3; i < argc; ++i) {
    const std::string a = argv[i];
    const auto eq = a.find('=');
    const std::string v = eq == std::string::npos ? "" : a.substr(eq + 1);
    if (v.empty() || v.size() > 6 || v.find_first_not_of("0123456789") != std::string::npos) usage("not a number: " + a);
    const uint64_t n = std::stoull(v);
    if (a.starts_with("depth=") && n >= 1 && n <= 256) depth = n;
    else if (a.starts_with("size=") && n >= 1 && n <= 16) size = n;
    else if (a.starts_with("total=") && n >= 1 && n <= 16384) total = n;
    else usage("not an option, or out of its range: " + a);
  }
  if (total < size || total % size) usage("total is not a multiple of size");
  size *= kMiB;
  const uint64_t n = total * kMiB / size;
  depth = std::min(depth, n);

  struct stat st{};
  if (::stat(argv[1], &st) < 0) fail(argv[1], errno);
  if (!S_ISREG(st.st_mode)) usage("not a regular file");
  if (uint64_t(st.st_size) < n * size) usage("the file is smaller than total");
  const int fd = ::open(argv[1], O_RDONLY | O_DIRECT | O_CLOEXEC);
  if (fd < 0) fail(argv[1], errno);

  // Room for all, at a multiple of 2 MiB. For grow it is made usable a buffer at a time, 4 KiB off that multiple.
  const bool reused = mode == "reused", grow = mode == "grow", ready = mode == "ready";
  const uint64_t slots = reused ? depth : n, room = slots * size + 2 * kHuge;
  void* m = ::mmap(nullptr, room, grow ? PROT_NONE : PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (m == MAP_FAILED) fail("mmap", errno);
  char* base = reinterpret_cast<char*>((reinterpret_cast<uintptr_t>(m) + kHuge - 1) / kHuge * kHuge) + (grow ? 4096 : 0);
  if (mode == "small" && ::madvise(base, slots * size, MADV_NOHUGEPAGE) < 0) fail("MADV_NOHUGEPAGE", errno);
  if ((mode == "huge" || ready) && ::madvise(base, slots * size, MADV_HUGEPAGE) < 0) fail("MADV_HUGEPAGE", errno);
  if (reused) std::memset(base, 1, slots * size);

  io_context_t ctx{};
  if (int rc = io_setup(int(depth), &ctx); rc < 0) fail("io_setup", -rc);
  std::vector<iocb> cbs(depth);
  std::vector<uint64_t> idle;
  for (uint64_t i = 0; i < depth; ++i) idle.push_back(i);
  std::vector<io_event> events(depth);

  // The thread that gets pages ready: buffers [0, filled) are.
  std::atomic<uint64_t> next{0}, filled{0};
  std::atomic<bool> stop{false};
  std::atomic<int> fill_error{0};
  std::atomic<double> fill_cpu{0};
  const long huge0 = huge_kib();
  std::thread filler;
  if (ready) {
    filler = std::thread([&] {
      for (uint64_t i = 0; i < n && !stop; ++i) {
        i = std::max(i, next.load());  // (those the reader has taken are its own)
        while (i >= next + kAhead && !stop) std::this_thread::sleep_for(std::chrono::microseconds(20));
        if (i >= n || stop) break;
        if (::madvise(base + i * size, size, MADV_POPULATE_WRITE) < 0) {
          fill_error = errno;
          break;
        }
        filled = i + 1;
      }
      const Cost c = cost(RUSAGE_THREAD);
      fill_cpu = c.user + c.system;
    });
    while (filled < std::min(kAhead, n) && !fill_error) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  const Cost c0 = cost(RUSAGE_THREAD);
  const auto t0 = Clock::now();
  Clock::duration in_submit{};
  uint64_t sent = 0, done = 0, late = 0;
  int err = 0;
  while (done < sent || (sent < n && !err)) {
    while (!err && sent < n && !idle.empty()) {
      const uint64_t s = idle.back();
      char* p = base + (reused ? s : sent) * size;
      if (grow && ::mprotect(p - (sent ? 0 : 4096), size + (sent ? 0 : 4096), PROT_READ | PROT_WRITE) < 0) {
        err = errno;
        break;
      }
      if (ready) {
        late += filled <= sent;
        next = sent + 1;
      }
      io_prep_pread(&cbs[s], fd, p, size, (long long)(sent * size));
      cbs[s].data = reinterpret_cast<void*>(s);
      iocb* cb = &cbs[s];
      const auto a = Clock::now();
      const int rc = io_submit(ctx, 1, &cb);
      in_submit += Clock::now() - a;
      if (rc != 1) {
        err = rc < 0 ? -rc : EAGAIN;
        break;
      }
      idle.pop_back();
      ++sent;
    }
    if (done == sent) break;
    const int got = io_getevents(ctx, 1, long(depth), events.data(), nullptr);
    if (got == -EINTR) continue;
    if (got < 0) fail("io_getevents", -got);
    for (int i = 0; i < got; ++i) {
      const long res = long(events[i].res);
      if (res != long(size)) err = res < 0 ? int(-res) : EIO;
      idle.push_back(reinterpret_cast<uint64_t>(events[i].data));
      ++done;
    }
  }
  const double t = seconds(Clock::now() - t0);
  const Cost c1 = cost(RUSAGE_THREAD);
  stop = true;
  if (filler.joinable()) filler.join();
  if (!err) err = fill_error;
  if (err) fail("a read or its memory", err);
  const long huge1 = huge_kib();
  io_destroy(ctx);

  const double gb = double(n * size) / 1e9;
  std::printf(
      "{\"mode\": \"%s\", \"depth\": %lu, \"mib\": %lu, \"GB\": %.3f, \"GBps\": %.3f, \"submit_us\": %.1f, "
      "\"faults_per_GB\": %.0f, \"cpu_s_per_GB\": %.4f, \"filler_cpu_s_per_GB\": %.4f, \"late\": %lu, \"huge_mib\": %ld}\n",
      mode.c_str(), (unsigned long)depth, (unsigned long)(size / kMiB), gb, gb / t, seconds(in_submit) * 1e6 / double(n),
      double(c1.faults - c0.faults) / gb, (c1.user + c1.system - c0.user - c0.system) / gb, fill_cpu.load() / gb,
      (unsigned long)late, huge0 < 0 || huge1 < 0 ? -1 : (huge1 - huge0) / 1024);
  return 0;
}
