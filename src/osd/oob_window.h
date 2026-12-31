// The client's side of oob_push.h: memory that OSDs may write into, for our own client
// (benchmarks, tests). Needs -DNVOSD_RDMA=ON, too.
#pragma once

#include <memory>
#include <string>

namespace nvosd::oob {

class Window {
 public:
  static std::unique_ptr<Window> open(const std::string& provider, const std::string& node, size_t size, std::string* err);
  virtual ~Window() = default;  // nothing is written there any more
  virtual char* data() = 0;
  virtual size_t size() const = 0;
  // For Delivery::token: whoever has it may write to these bytes. Empty: it cannot be lent.
  virtual std::string token(size_t off, size_t len) = 0;
  // Before the bytes are read that an OSD says are there.
  virtual void sync() = 0;
  // No token of before works from now on.
  virtual void revoke() = 0;
};

}  // namespace nvosd::oob
