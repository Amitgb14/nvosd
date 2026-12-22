// Makes tests/data/store-v5.img.xz: a store in format 5 (checkpoint
// NVOCKPT5: every piece of an allocation is stored with the csums of all of
// the allocation's blocks), for StoreTest.OpensAStoreOfFormat5.
//
// Built once against nvosd 9294795 (branch nvosd/nvstore-shared-reads):
//   c++ <store_test's flags> make_v5_store.cc <store_test's libraries>
//   ./a.out store-v5.img && xz -9 store-v5.img
//
// In the checkpoint: "a", 16 blocks written at once ('a'), then blocks 3 and
// 8 overwritten ('x'), so three pieces share the first allocation. Then only
// in log records: "a" cloned to "c", and block 12 of "a" overwritten ('y').
// The store is left without a close, so opening it replays them.
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

static ghobject_t obj(const std::string& name, uint32_t hash) {
  return ghobject_t(hobject_t(object_t(name), "", CEPH_NOSNAP, hash, 1, ""));
}
static ceph::bufferlist fill(size_t blocks, char c) {
  ceph::bufferlist b;
  b.append(std::string(blocks * 4096, c));
  return b;
}

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  std::string path = argv[1];
  int rc = 1;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab,
                             .log_size = 4 << 20, .ckpt_slot_size = 4 << 20};
    if (co_await store::Store::mkfs(path, 64 << 20, opts) != 0) co_return;
    std::string err;
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) co_return;
    const ghobject_t a = obj("a", 0x10);
    store::Txn t1;
    t1.create_collection(coll_t(spg_t(pg_t(0, 1))), 0);
    t1.write(a, 0, fill(16, 'a'));
    if (co_await s->commit(std::move(t1)) != 0) co_return;
    store::Txn t2;
    t2.write(a, 3 * 4096, fill(1, 'x'));
    t2.write(a, 8 * 4096, fill(1, 'x'));
    if (co_await s->commit(std::move(t2)) != 0) co_return;
    co_await s->checkpoint();
    store::Txn t3;
    t3.clone(a, obj("c", 0x10));
    t3.write(a, 12 * 4096, fill(1, 'y'));
    if (co_await s->commit(std::move(t3)) != 0) co_return;
    rc = 0;  // no close: the last record stays to be replayed
  });
  r.run();
  return rc;
}
