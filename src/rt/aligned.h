// Page-aligned buffers for O_DIRECT I/O.
#pragma once

#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <new>

namespace nvosd::rt {

class AlignedBuf {
 public:
  static constexpr size_t kAlign = 4096;
  AlignedBuf() = default;
  explicit AlignedBuf(size_t size) : AlignedBuf(size, Uninit{}) { std::memset(p_, 0, size_); }
  // Not zeroed: for a buffer the caller fills (and pads) itself.
  struct Uninit {};
  AlignedBuf(size_t size, Uninit) : size_(size) {
    if (posix_memalign(&p_, kAlign, size ? size : kAlign) != 0) throw std::bad_alloc();
  }
  AlignedBuf(AlignedBuf&& o) noexcept : p_(o.p_), size_(o.size_) { o.p_ = nullptr; o.size_ = 0; }
  AlignedBuf& operator=(AlignedBuf&& o) noexcept {
    if (this != &o) { std::free(p_); p_ = o.p_; size_ = o.size_; o.p_ = nullptr; o.size_ = 0; }
    return *this;
  }
  AlignedBuf(const AlignedBuf&) = delete;
  AlignedBuf& operator=(const AlignedBuf&) = delete;
  ~AlignedBuf() { std::free(p_); }

  char* data() { return static_cast<char*>(p_); }
  const char* data() const { return static_cast<const char*>(p_); }
  size_t size() const { return size_; }

 private:
  void* p_ = nullptr;
  size_t size_ = 0;
};

inline constexpr size_t align_up(size_t n, size_t a = AlignedBuf::kAlign) {
  return (n + a - 1) & ~(a - 1);
}

}  // namespace nvosd::rt
