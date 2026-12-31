// Makes tests/data/store-v6.img.xz: a store in format 6 (checkpoint NVOCKPT6: a piece of an
// allocation is stored with the csums of its own blocks only), the last before the index was a
// tree, for StoreFormatTest and StoreCopiesTest.
//
// Built once against nvosd 47fd4c7, the last build that wrote it:
//   c++ <store_test's flags> make_v6_store.cc <store_test's libraries>
//   ./a.out store-v6.img && xz -9 store-v6.img
//
// What is in it is as in make_v5_store.cc, with its log still to replay.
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
