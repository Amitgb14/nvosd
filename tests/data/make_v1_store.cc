// Makes tests/data/store-v1.img.xz: a store in the format before
// ghobject_t keys and collections (records keyed by hobject_t,
// checkpoint format 3), for StoreTest.OpensAStoreOfTheOldFormat.
//
// Built once against nvosd main 1a43bd2, the last commit with that format,
// not by the build (later stores cannot write the old format):
//   c++ <store_test's flags> make_v1_store.cc <store_test's libraries>
//   ./a.out store-v1.img && xz -9 store-v1.img
//
// Contents: "a" (data, an attr, version 4, omap keys and header), its
// clone "a" at snap 3, and "b" (20000 bytes), in the checkpoint; then,
// only in log records after it: "c", a new omap key on "a", "b" removed.
// The store is left without a close, so opening it replays those records.
#include <cstdio>
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

static hobject_t obj(const std::string& name, snapid_t snap = CEPH_NOSNAP) {
  return hobject_t(object_t(name), "", snap, std::hash<std::string>{}(name) & 0xffffffff, 1, "");
}
static ceph::bufferlist bl(const std::string& s) {
  ceph::bufferlist b;
  b.append(s);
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
    store::Txn t1;
    t1.write(obj("a"), 0, bl("old format a"));
    t1.setattr(obj("a"), "_", bl("attr a"));
    t1.set_version(obj("a"), 4);
    t1.omap_setkeys(obj("a"), {{"k1", bl("v1")}, {"k2", bl("v2")}});
    t1.omap_setheader(obj("a"), bl("hdr"));
    t1.write(obj("b"), 0, bl(std::string(20000, 'b')));
    if (co_await s->commit(std::move(t1)) != 0) co_return;
    store::Txn t2;
    t2.clone(obj("a"), obj("a", 3));
    t2.write(obj("a"), 0, bl("OLD"));
    if (co_await s->commit(std::move(t2)) != 0) co_return;
    co_await s->checkpoint();
    store::Txn t3;
    t3.write(obj("c"), 0, bl("after the checkpoint"));
    t3.omap_setkeys(obj("a"), {{"k3", bl("v3")}});
    t3.remove(obj("b"));
    if (co_await s->commit(std::move(t3)) != 0) co_return;
    rc = 0;  // no close: the last records stay to be replayed
  });
  r.run();
  return rc;
}
