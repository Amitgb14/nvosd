// Memory by a target, as BlueStore's osd_memory_target: the data caches and
// the indexes of a process's stores get what the rest of it leaves.
#pragma once

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>

// tcmalloc's, when the program has it: gives free pages back to the system.
extern "C" void MallocExtension_ReleaseFreeMemory() __attribute__((weak));

namespace nvosd::store {

class MemoryTarget {
 public:
  struct Share {
    uint64_t data = 0, index = 0;
  };
  static constexpr uint64_t kMinIndex = 32ull << 20;  // per store

  // One store's part: of what is left of `target` by the memory the process
  // has (`rss`) less what the stores hold of it now (`held`), and no less
  // than `least` in all. Two fifths for the index, the rest for data; or
  // data_fixed for data, if not negative.
  static Share share(uint64_t target, uint64_t least, uint64_t rss, uint64_t held, unsigned stores,
                     int64_t data_fixed) {
    const uint64_t other = rss - std::min(rss, held);
    const uint64_t each = std::max(target - std::min(target, other), least) / std::max(stores, 1u);
    Share s;
    if (data_fixed >= 0) {
      s.data = uint64_t(data_fixed);
      s.index = std::max(each - std::min(each, s.data), kMinIndex);
    } else {
      s.index = std::max(each / 5 * 2, kMinIndex);
      s.data = each - std::min(each, s.index);
    }
    return s;
  }

  // For one store, about once a second, on its thread: it holds `now` bytes
  // (it held *before at the last call); its share from now on.
  Share update(uint64_t target, uint64_t least, uint64_t now, uint64_t* before, unsigned stores,
               int64_t data_fixed) {
    held_ += now - *before;
    *before = now;
    uint64_t mem = rss();
    if (mem > target && MallocExtension_ReleaseFreeMemory) {
      MallocExtension_ReleaseFreeMemory();
      mem = rss();
    }
    return share(target, least, mem, held_, stores, data_fixed);
  }

  static uint64_t rss() {
    unsigned long size = 0, resident = 0;
    if (FILE* f = std::fopen("/proc/self/statm", "re")) {
      if (std::fscanf(f, "%lu %lu", &size, &resident) != 2) resident = 0;
      std::fclose(f);
    }
    return uint64_t(resident) * uint64_t(::sysconf(_SC_PAGESIZE));
  }

 private:
  std::atomic<uint64_t> held_{0};  // by all the stores
};

}  // namespace nvosd::store
