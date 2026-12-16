// nvosd-msgr-client: Ceph's own messenger (AsyncMessenger) as a client.
// Connects straight to an OSD address (no OSDMap needed), sends 4K write
// MOSDOps at queue depth 1 and reports the round-trip latency.
//
// Usage: nvosd-msgr-client [-c conf -k keyring] --addr v2:IP:PORT [--count N] [--bs B]
#include <algorithm>
#include <condition_variable>
#include <cstdio>
#include <iostream>
#include <mutex>
#include <string>
#include <vector>

#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"

namespace {
struct Waiter : Dispatcher {
  std::mutex m;
  std::condition_variable cv;
  uint64_t replies = 0;
  int last_result = 0;
  explicit Waiter(CephContext* cct) : Dispatcher(cct) {}
  bool ms_dispatch(Message* msg) override {
    if (msg->get_type() != CEPH_MSG_OSD_OPREPLY) return false;
    auto* r = static_cast<MOSDOpReply*>(msg);
    {
      std::lock_guard l(m);
      last_result = r->get_result();
      ++replies;
    }
    cv.notify_one();
    msg->put();
    return true;
  }
  bool ms_can_fast_dispatch_any() const override { return true; }
  bool ms_can_fast_dispatch(const Message* msg) const override {
    return msg->get_type() == CEPH_MSG_OSD_OPREPLY;
  }
  void ms_fast_dispatch(Message* msg) override { ms_dispatch(msg); }
  bool ms_handle_reset(Connection*) override { return false; }
  void ms_handle_remote_reset(Connection*) override {}
  bool ms_handle_refused(Connection*) override { return false; }
};
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  std::string addr;
  int count = 10000, bs = 4096;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--addr", (char*)nullptr)) addr = val;
    else if (ceph_argparse_witharg(args, i, &val, "--count", (char*)nullptr)) count = std::stoi(val);
    else if (ceph_argparse_witharg(args, i, &val, "--bs", (char*)nullptr)) bs = std::stoi(val);
    else { std::cerr << "unknown argument " << *i << "\n"; return 2; }
  }
  entity_addr_t target;
  if (addr.empty() || !target.parse(addr.c_str())) { std::cerr << "need --addr v2:IP:PORT\n"; return 2; }
  common_init_finish(cct.get());

  ceph::async::io_context_pool poolctx(1);
  MonClient monc(cct.get(), poolctx);
  if (int r = monc.build_initial_monmap(); r < 0) { std::cerr << "monmap: " << cpp_strerror(r) << "\n"; return 1; }
  std::unique_ptr<Messenger> msgr(Messenger::create_client_messenger(cct.get(), "nvosd-client"));
  msgr->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));
  Waiter waiter(cct.get());
  monc.set_messenger(msgr.get());
  msgr->add_dispatcher_tail(&waiter);
  msgr->start();
  monc.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
  if (int r = monc.init(); r < 0) { std::cerr << "monc init: " << cpp_strerror(r) << "\n"; return 1; }
  if (int r = monc.authenticate(30); r < 0) { std::cerr << "auth: " << cpp_strerror(r) << "\n"; return 1; }
  msgr->set_myname(entity_name_t::CLIENT(monc.get_global_id()));

  auto con = msgr->connect_to_osd(entity_addrvec_t(target));
  ceph::bufferlist data;
  data.append(std::string(bs, 'x'));
  std::vector<double> lat;
  lat.reserve(count);
  hobject_t ho(object_t("nvosd-msgr-test"), "", CEPH_NOSNAP, 0, 1, "");
  spg_t pgid(pg_t(0, 1));
  for (int i = 0; i < count + 100; ++i) {
    auto op = ceph::make_message<MOSDOp>(0, i + 1, ho, pgid, 1,
                                         CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_ONDISK,
                                         CEPH_FEATURES_ALL);
    ceph::bufferlist bl = data;
    op->write(0, bs, bl);
    auto t0 = ceph::mono_clock::now();
    {
      std::unique_lock l(waiter.m);
      uint64_t want = waiter.replies + 1;
      con->send_message2(op);
      if (!waiter.cv.wait_for(l, std::chrono::seconds(10), [&] { return waiter.replies >= want; })) {
        std::cerr << "timeout waiting for reply " << i << "\n";
        return 1;
      }
    }
    auto t1 = ceph::mono_clock::now();
    if (i >= 100) lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
  }
  std::sort(lat.begin(), lat.end());
  double sum = 0;
  for (double v : lat) sum += v;
  auto pct = [&](double p) { return lat[std::min(lat.size() - 1, size_t(p * lat.size()))]; };
  std::printf("%d x %dB ops via %s  result=%d  avg=%.1fus p50=%.1f p99=%.1f p99.9=%.1f max=%.1f\n",
              count, bs, addr.c_str(), waiter.last_result, sum / lat.size(), pct(0.5),
              pct(0.99), pct(0.999), lat.back());
  msgr->shutdown();
  msgr->wait();
  monc.shutdown();
  poolctx.stop();
  return 0;
}
