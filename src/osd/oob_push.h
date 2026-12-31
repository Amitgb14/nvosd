// Writes the data of large reads into the clients' memory (oob_wire.h), with libfabric through the
// library that Ceph's draft uses for it (third_party/ofi-rma). Its calls wait until the data is
// there, so they run on threads of our own and never on a core's reactor.
//
// Built with -DNVOSD_RDMA=ON; without that open() says so. (What includes this needs no libfabric.)
#pragma once

#include <chrono>
#include <coroutine>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "osd/oob_wire.h"
#include "rt/reactor.h"

namespace nvosd::oob {

// Smaller reads go into the reply: the transfer costs more than it saves.
constexpr uint64_t kLeast = 1 << 20;
// The draft's defaults (a pool can have others there): how long after a request came a transfer may
// begin, and how much later it is over, or cut off. A client that gave up waits as long before it
// uses its memory for something else.
constexpr std::chrono::milliseconds kLease{5000}, kDrain{3000};

struct PushOptions {
  std::string provider = {};             // libfabric's name: tcp, verbs;ofi_rxm, ...
  std::string node = {};                 // our address there; empty: the provider chooses
  unsigned threads = 4;                  // transfers at once
  unsigned most_waiting = 64;            // more are refused
  uint64_t largest = 16 << 20;           // each thread has a buffer of this size
  std::vector<int> not_cpus = {};        // of the cores
};

struct PushStats {
  uint64_t pushed = 0, bytes = 0, failed = 0, refused = 0, expired = 0;
};

class Pusher {
 public:
  using Clock = rt::Clock;
  struct Pushed {
    int r = 0;             // 0: all of it is there; else -errno, and it goes into the reply
    bool started = false;  // some of it may be there, or still come (until land_by)
    bool complete = false; // with r = 0: nothing of it comes later
    uint32_t crc32c = 0;   // with r = 0, if the descriptor asks for it
  };

  static std::unique_ptr<Pusher> open(const PushOptions& o, std::string* err);
  virtual ~Pusher() = default;
  // Transfers that wait are refused, those that run are waited for (kLease + kDrain at most). The
  // reactors that wait for one still run. Then: no more.
  virtual void stop() = 0;
  virtual PushStats stats() const = 0;
  virtual std::string describe() const = 0;

  // May this go out of band? Looks at nothing but the descriptor and the length.
  virtual bool can(const Delivery& d, uint64_t len) const = 0;

  // On a reactor: co_await push(...). data stays as it is until then. Nothing begins after start_by.
  auto push(const Delivery& d, const ceph::bufferlist& data, Clock::time_point start_by, Clock::time_point land_by) {
    struct A {
      Pusher& p;
      const Delivery& d;
      const ceph::bufferlist& data;
      Clock::time_point start_by, land_by;
      Pushed out;
      bool await_ready() const noexcept { return false; }
      bool await_suspend(std::coroutine_handle<> h) {
        // (This may be gone as soon as it is submitted.)
        const bool taken = p.submit({&d, &data, start_by, land_by, [this, h, r = &rt::Reactor::current()](Pushed x) {
                                       r->post([this, h, x] {
                                         out = x;
                                         h.resume();
                                       });
                                     }});
        if (!taken) out = {-EBUSY, false, false};
        return taken;
      }
      Pushed await_resume() const noexcept { return out; }
    };
    return A{*this, d, data, start_by, land_by, {}};
  }

 protected:
  struct Job {
    const Delivery* d;
    const ceph::bufferlist* data;
    Clock::time_point start_by, land_by;
    std::function<void(Pushed)> done;  // on any thread, once
  };
  virtual bool submit(Job j) = 0;  // false: not taken, and done is not called
};

}  // namespace nvosd::oob
