// nvosd-op-cost: CPU time of what the OSD does for a plain 4 KiB write besides the
// I/O: the checks of the write limits (#97, #110), and for scale the translation of
// the transaction and the whole of an op's OpCtx. No cluster; run it on a free core.
//
//   nvosd-op-cost            (thread CPU time in ns: the best and the median of 60
//                             times 4000 calls)
//   nvosd-op-cost --check    (each once, no numbers: does it run? In ctest)
//
// It also compiles in a tree from before the limits, without their checks.
#include <time.h>
#include <unistd.h>
#include <algorithm>
#include <cstring>
#include <iostream>
#include "global/global_context.h"
#include "global/global_init.h"
#include "osd/op_ctx.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"
#if __has_include("osd/write_limits.h")
#define NVOSD_WRITE_LIMITS
#include "osd/backfill.h"
#include "osd/full_state.h"
#include "osd/write_limits.h"
#endif
#if __has_include("osd/op_history.h")
#define NVOSD_OP_HISTORY
#include "osd/fence.h"
#include "osd/op_history.h"
#endif
using namespace nvosd;
using namespace nvosd::osd;
using T = ceph::os::Transaction;
static double cpu() { timespec t; clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t); return t.tv_sec * 1e9 + t.tv_nsec; }
static bool check_only = false;
template <typename F> void measure(const char* what, F f) {
  if (check_only) {
    f();
    printf("%s: ran\n", what);
    return;
  }
  std::vector<double> v;
  for (int r = 0; r < 60; ++r) {
    const int n = 4000;
    double a = cpu();
    for (int i = 0; i < n; ++i) f();
    v.push_back((cpu() - a) / n);
  }
  std::sort(v.begin(), v.end());
  printf("%-46s best %7.1f ns  median %7.1f ns\n", what, v[0], v[30]);
}
template <typename X> void keep(X&& x) { asm volatile("" : : "g"(&x) : "memory"); }
ceph::bufferlist blob(size_t n) { ceph::bufferlist b; b.append(ceph::buffer::create_page_aligned(n)); return b; }
int main(int argc, char** argv) {
  check_only = argc > 1 && !strcmp(argv[1], "--check");
  std::vector<const char*> args;
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  spg_t pg(pg_t(0, 1)); coll_t c(pg);
  hobject_t o(object_t("rbd_data.1234567890ab.0000000000000123"), "", CEPH_NOSNAP, 0x1234, 1, "");
  ghobject_t g(o, ghobject_t::NO_GEN, pg.shard), meta(hobject_t(object_t(), "", CEPH_NOSNAP, 0, 1, ""));
  auto data = blob(4096), attr = blob(35), oi = blob(250), entry = blob(180), info = blob(900);
  auto client = [&](T& t) { t.write(c, g, 8192, 4096, data); };
  auto full = [&](T& t) {
    client(t);
    t.setattr(c, g, "_mtime", attr); t.setattr(c, g, "@version", attr); t.setattr(c, g, "_", oi);
    std::map<std::string, ceph::bufferlist> kv{{"0000000123.00000000000000004567", entry}, {"_info", info}};
    t.omap_setkeys(c, meta, kv);
  };
#ifdef NVOSD_WRITE_LIMITS
  WriteLimits l(cct->_conf);
  measure("WriteLimits(conf)", [&] { WriteLimits x(cct->_conf); keep(x); });
  measure("check_message, with its WriteLimits", [&] { int r = WriteLimits(cct->_conf).check_message(o, 4096, true); keep(r); });
  T a, b; client(a); full(b);
  measure("fits_in_record (check_record), client's write", [&] { bool r = store::fits_in_record(a, kMaxClientRecord); keep(r); });
  measure("fits_in_record, with log entry, object_info", [&] { bool r = store::fits_in_record(b, kMaxClientRecord); keep(r); });
  Refusals none; none.clear();
  measure("Refusals::changed, none refused", [&] { none.changed(o); keep(none); });
  std::vector<OSDOp> ops(2); ops[0].op.op = CEPH_OSD_OP_SETALLOCHINT; ops[1].op.op = CEPH_OSD_OP_WRITE;
  measure("only_deletes", [&] { keep(ops); bool r = nvosd::only_deletes(ops); keep(r); });
  uint64_t n1 = 3000; measure("log_trim", [&] { keep(n1); auto r = log_trim(n1, 3000, 100, 10000); keep(r); });
  store::Txn x, y; store::from_ceph(a, &x, nullptr); store::from_ceph(b, &y, nullptr);
  measure("record_bound, client's write", [&] { auto r = x.record_bound(); keep(r); });
  measure("record_bound, with log entry, object_info", [&] { auto r = y.record_bound(); keep(r); });
#endif
  measure("from_ceph, for scale (each OSD does it)", [&] { T t; full(t); store::Txn z; store::from_ceph(t, &z, nullptr); keep(z); });
#ifdef NVOSD_OP_HISTORY
  // The records of a write of three copies (#104), made, held and let go as the OSD does it: with their allocations, and
  // the clock read as often. The store's times are in them, its own work for these is not.
  using Clock = OpEvents::Clock;
  auto commits = [](const std::shared_ptr<LiveOp>& op) {
    const auto t = LiveOp::commit_track(op);
    if (t) t->began = Clock::now(), t->applied = Clock::now(), t->written = Clock::now(), t->durable = Clock::now();
  };
  auto write = ceph::make_message<MOSDOp>(0, 1, o, pg, 1, CEPH_OSD_FLAG_WRITE, 0);
  write->add_simple_op(CEPH_OSD_OP_WRITE, 8192, 4096);
  const auto fence = std::make_shared<ClientFence>(entity_addrvec_t());
  auto primary = [&](const std::shared_ptr<nvosd::osd::OpHistory>& h) {
    const auto came = Clock::now();  // (execute() and submit_write() read it in any case)
    AcceptedOp x(fence, 1, write);
    if (h) x.track(h, came, Clock::now());
    if (x.record) x.record->mark(OpEvents::kReached, came);
    x.mark(OpEvents::kStarted);
    if (x.record) x.record->mark(OpEvents::kSubOpSent, came);
    commits(x.record);
    for (auto e : {OpEvents::kCommit, OpEvents::kSubOpCommit, OpEvents::kSubOpCommit, OpEvents::kCommitSent}) x.mark(e);
    keep(x);
  };
  auto replica = [&](const std::shared_ptr<nvosd::osd::OpHistory>& h) {
    if (!h) return;
    auto x = std::make_shared<ReplicaOp>(osd_reqid_t(entity_name_t::CLIENT(4), 0, 1), pg, o, 1);
    const auto now = Clock::now();
    x->track(h, now, now);
    x->mark(OpEvents::kStarted);
    commits(x);
    x->mark(OpEvents::kCommit);
    x->mark(OpEvents::kCommitSent);
    keep(x);
  };
  auto none_kept = std::make_shared<nvosd::osd::OpHistory>(), all_kept = std::make_shared<nvosd::osd::OpHistory>();
  none_kept->set({.size = 0, .slow_size = 0}, Clock::now());
  all_kept->set({.slow = std::chrono::nanoseconds(0)}, Clock::now());  // all are slow: each is kept, and one goes for it
  measure("record of a write, not kept", [&] { primary(none_kept); });
  measure("record of a write, kept", [&] { primary(all_kept); });
  measure("record of a write, tracker off", [&] { primary(nullptr); });
  measure("record on a replica, not kept", [&] { replica(none_kept); });
  measure("record on a replica, kept", [&] { replica(all_kept); });
  if (none_kept->kept(Clock::now()).size() || all_kept->slow().empty()) return std::cerr << "these were not kept as said\n", 1;
#endif
  // The whole of what do_ops does with a write, on a store.
  char p[] = "/var/tmp/nvosd-op-cost-XXXXXX"; close(mkstemp(p));
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 64 << 20};
    std::cerr << "mkfs " << co_await store::Store::mkfs(p, 512 << 20, opts) << std::endl;
    std::string err; auto st = co_await store::Store::open(p, opts, &err);
    if (!st) { std::cerr << err << std::endl; co_return; }
    auto map = std::make_shared<OSDMap>();
    auto m = ceph::make_message<MOSDOp>(0, 1, o, pg, 1, CEPH_OSD_FLAG_WRITE, 0);
    SnapContext sc;
    measure("OpCtx: make, write 4 KiB, finish, check", [&] {
      T t; PG::WriteInfo wi;
      OpCtx x(*st, cct.get(), *map, pg, *m, nullptr, t, wi);
      x.write(8192, data);
      x.finish_snaps(sc);
#ifdef NVOSD_WRITE_LIMITS
      int rc = x.check_record(); keep(rc);
#endif
      keep(t);
    });
    co_await st->close();
  });
  r.run(); unlink(p);
}
