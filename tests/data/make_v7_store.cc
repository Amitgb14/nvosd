// Makes tests/data/store-v7.img.xz: a store in format 7 (checkpoint
// NVOCKPT7: an allocation has one count of the pieces using it, and all of
// it stays in use until the last is gone), for StoreTest.OpensAStoreOfFormat7.
//
// Built once against nvosd d117cc9:
//   c++ <store_test's flags> make_v7_store.cc <store_test's libraries>
//   ./a.out store-v7.img && xz -9 store-v7.img
//
// In the checkpoint, 'a' written at once each time:
//   "a"  16 blocks, then block 3 and 8 overwritten ('x')
//   "s"  16 blocks, cloned to "t", then block 5 of "s" overwritten ('s')
//   "g"  16 blocks, cloned to "h", block 5 of "g" overwritten, "h" removed:
//        nothing uses block 5 of the first allocation
//   "u"  16 blocks, cut to 2
// Then only in log records: "a" cloned to "c", block 12 of "a" overwritten
// ('y'), bytes 100 to 199 of "t" overwritten ('z'), "u" written again whole.
// The store is left without a close, so opening it replays them.
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

static ghobject_t obj(const std::string& name) {
  return ghobject_t(hobject_t(object_t(name), "", CEPH_NOSNAP, 0x10, 1, ""));
}
static ceph::bufferlist fill(size_t bytes, char c) {
  ceph::bufferlist b;
  b.append(std::string(bytes, c));
  return b;
}

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  std::string path = argv[1];
  int rc = 1;
  constexpr uint64_t kB = 4096;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab,
                             .log_size = 4 << 20, .idle_ckpt_ms = 0};
    if (co_await store::Store::mkfs(path, 64 << 20, opts) != 0) co_return;
    std::string err;
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) co_return;
    bool ok = true;
    auto commit = [&](store::Txn t) -> rt::Task<void> {
      if (co_await s->commit(std::move(t)) != 0) ok = false;
    };
    store::Txn t1;
    t1.create_collection(coll_t(spg_t(pg_t(0, 1))), 0);
    for (auto n : {"a", "s", "g", "u"}) t1.write(obj(n), 0, fill(16 * kB, 'a'));
    co_await commit(std::move(t1));
    store::Txn t2;
    t2.write(obj("a"), 3 * kB, fill(kB, 'x'));
    t2.write(obj("a"), 8 * kB, fill(kB, 'x'));
    t2.clone(obj("s"), obj("t"));
    t2.write(obj("s"), 5 * kB, fill(kB, 's'));
    t2.clone(obj("g"), obj("h"));
    t2.write(obj("g"), 5 * kB, fill(kB, 's'));
    t2.truncate(obj("u"), 2 * kB);
    co_await commit(std::move(t2));
    store::Txn t3;
    t3.remove(obj("h"));
    co_await commit(std::move(t3));
    co_await s->checkpoint();
    store::Txn t4;
    t4.clone(obj("a"), obj("c"));
    t4.write(obj("a"), 12 * kB, fill(kB, 'y'));
    co_await commit(std::move(t4));
    store::Txn t5;
    t5.write(obj("t"), 100, fill(100, 'z'));
    t5.write(obj("u"), 0, fill(16 * kB, 'u'));
    co_await commit(std::move(t5));
    if (ok) rc = 0;  // no close: the last records stay to be replayed
  });
  r.run();
  return rc;
}
