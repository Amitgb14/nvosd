#include "osd/oob_push.h"

#ifdef NVOSD_RDMA

#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <mutex>
#include <thread>

#include "ofi_rma/ofi_rma.h"

namespace nvosd::oob {
namespace {

class OfiPusher : public Pusher {
 public:
  explicit OfiPusher(const PushOptions& o) : o_(o) {}
  int open(std::string* err) {
    ofi_rma_config c;
    ofi_rma_config_init(&c);
    c.provider = o_.provider.c_str();
    if (!o_.node.empty()) c.node = o_.node.c_str();
    c.stage_size = o_.largest;
    c.stage_count = o_.threads;
    char why[512] = "";
    if (const int r = ofi_rma_ep_open(&c, &ep_, why, sizeof why); r < 0) {
      *err = "cannot open libfabric's provider " + o_.provider + ": " + (*why ? why : strerror(-r));
      return r;
    }
    cpu_set_t all;
    const bool known = sched_getaffinity(0, sizeof all, &all) == 0;
    for (int cpu : o_.not_cpus)
      if (known && cpu >= 0 && cpu < CPU_SETSIZE) CPU_CLR(cpu, &all);
    for (unsigned i = 0; i < o_.threads; ++i)
      threads_.emplace_back([this, known, all] {
        pthread_setname_np(pthread_self(), "nvosd-rdma");
        if (known && CPU_COUNT(&all)) sched_setaffinity(0, sizeof all, &all);
        loop();
      });
    return 0;
  }
  ~OfiPusher() override {
    stop();
    ofi_rma_ep_close(ep_);
  }

  void stop() override {
    std::deque<Job> left;
    {
      std::lock_guard l(m_);
      end_ = true;
      left.swap(jobs_);
      stats_.refused += left.size();
    }
    cv_.notify_all();
    for (auto& j : left) j.done({-ESHUTDOWN, false, false});
    for (auto& t : threads_)
      if (t.joinable()) t.join();
  }

  PushStats stats() const override {
    std::lock_guard l(m_);
    return stats_;
  }
  std::string describe() const override {
    char buf[512] = "";
    ofi_rma_ep_describe(ep_, buf, sizeof buf);
    return std::string(ofi_rma_ep_provider(ep_)) + ", wire " + ofi_rma_ep_wire(ep_) + ", " + buf;
  }

  bool can(const Delivery& d, uint64_t len) const override {
    ofi_rma_token t;
    if (len < kLeast || len > o_.largest || (d.flags & ~Delivery::kKnown)) return false;
    if (ofi_rma_token_parse(d.token.data(), d.token.size(), &t) < 0) return false;
    // (Of another wire or with a key of a kind that the library does not know: it says so itself,
    // but only once a thread has it.)
    return !t.auth_len && std::string_view(t.wire) == ofi_rma_ep_wire(ep_) && d.base <= t.size &&
           len <= t.size - d.base && !ofi_rma_ep_unsafe(ep_);
  }

 protected:
  bool submit(Job j) override {
    {
      std::lock_guard l(m_);
      if (end_ || jobs_.size() >= o_.most_waiting) {
        ++stats_.refused;
        return false;
      }
      jobs_.push_back(std::move(j));
    }
    cv_.notify_one();
    return true;
  }

 private:
  void loop() {
    std::unique_lock l(m_);
    for (;;) {
      cv_.wait(l, [&] { return end_ || !jobs_.empty(); });
      if (jobs_.empty()) return;
      const Job j = std::move(jobs_.front());
      jobs_.pop_front();
      const bool late = Clock::now() >= j.start_by;
      l.unlock();
      const uint64_t len = j.data->length();  // (gone once it is done)
      const Pushed p = late ? Pushed{-ETIMEDOUT, false, false} : write(j);
      l.lock();
      if (late) ++stats_.expired;
      else if (p.r < 0) ++stats_.failed;
      else ++stats_.pushed, stats_.bytes += len;
      l.unlock();
      j.done(p);
      l.lock();
    }
  }

  Pushed write(const Job& j) {
    ofi_rma_token t;
    if (const int r = ofi_rma_token_parse(j.d->token.data(), j.d->token.size(), &t); r < 0) return {r, false, false};
    std::vector<iovec> iov;
    for (auto& b : j.data->buffers()) iov.push_back({const_cast<char*>(b.c_str()), b.length()});
    const ofi_rma_range all{0, j.data->length(), j.d->base};
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(j.land_by - Clock::now()).count();
    bool posted = false;
    const int r = ofi_rma_write(ep_, &t, iov.data(), iov.size(), &all, 1, std::max<int64_t>(left, 0), &posted);
    return {r, posted, r == 0 && ofi_rma_ep_delivery_complete(ep_),
            r == 0 && (j.d->flags & Delivery::kCrc32c) ? crc32c(*j.data) : 0};
  }

  const PushOptions o_;
  ofi_rma_ep* ep_ = nullptr;
  mutable std::mutex m_;
  std::condition_variable cv_;
  std::deque<Job> jobs_;
  PushStats stats_;
  bool end_ = false;
  std::vector<std::thread> threads_;
};

}  // namespace

std::unique_ptr<Pusher> Pusher::open(const PushOptions& o, std::string* err) {
  auto p = std::make_unique<OfiPusher>(o);
  if (p->open(err) < 0) return nullptr;
  return p;
}

}  // namespace nvosd::oob

#else

namespace nvosd::oob {
std::unique_ptr<Pusher> Pusher::open(const PushOptions&, std::string* err) {
  *err = "this nvosd-osd is built without RDMA (cmake -DNVOSD_RDMA=ON, with libfabric-devel)";
  return nullptr;
}
}  // namespace nvosd::oob

#endif
