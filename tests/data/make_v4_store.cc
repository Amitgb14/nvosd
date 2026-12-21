// Makes tests/data/store-v4.img.xz: a store in format 4 (ghobject_t names,
// collections; checkpoint NVOCKPT4, records flagged kRecGhobj), for
// StoreTest.OpensAStoreOfFormat4, so that a later format change that
// cannot read it fails a test.
//
// Built once against nvosd 86cb715 (branch nvosd/nvstore-design):
//   c++ <store_test's flags> make_v4_store.cc <store_test's libraries>
//   ./a.out store-v4.img && xz -9 store-v4.img
//
// In the checkpoint: collections meta (bits 0), 1.0 (bits 1) and 1.0s2
// (an EC shard, bits 1); in 1.0 "a" (data, attr, version 7, omap and
// header) and "b" (20000 bytes); in 1.0s2 "s" (shard 2, generation 5).
// Then only in log records: "a" clone-ranged into "part", "b" renamed to
// "b2" and 1.0 split into 1.0 and 1.1 (bits 2), "s" generation 5 renamed
// to generation 6, a new omap key on "a", collection 1.0s2's bits set to
// 2. The store is left without a close, so opening it replays them.
#include <cstdio>
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

static ghobject_t obj(const std::string& name, uint32_t hash) {
  return ghobject_t(hobject_t(object_t(name), "", CEPH_NOSNAP, hash, 1, ""));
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
    const coll_t c0(spg_t(pg_t(0, 1))), c1(spg_t(pg_t(1, 1))), ec(spg_t(pg_t(0, 1), shard_id_t(2)));
    const ghobject_t a = obj("a", 0x10), b = obj("b", 0x21);  // b: ps 1 of 4
    const ghobject_t sh(hobject_t(object_t("s"), "", CEPH_NOSNAP, 0x30, 1, ""), 5, shard_id_t(2));
    store::Txn t1;
    t1.create_collection(coll_t::meta(), 0);
    t1.create_collection(c0, 1);
    t1.create_collection(ec, 1);
    t1.write(a, 0, bl("format 4 a"));
    t1.setattr(a, "_", bl("attr a"));
    t1.set_version(a, 7);
    t1.omap_setkeys(a, {{"k1", bl("v1")}});
    t1.omap_setheader(a, bl("hdr"));
    t1.write(b, 0, bl(std::string(20000, 'b')));
    t1.write(sh, 0, bl("shard 2 gen 5"));
    if (co_await s->commit(std::move(t1)) != 0) co_return;
    co_await s->checkpoint();
    store::Txn t2;
    t2.clone_range(a, obj("part", 0x10), 2, 6, 0);
    t2.rename(b, obj("b2", 0x21));
    t2.create_collection(c1, 2);
    t2.split_collection(c0, 2, c1);
    t2.rename(sh, ghobject_t(sh.hobj, 6, shard_id_t(2)));
    t2.omap_setkeys(a, {{"k2", bl("v2")}});
    t2.set_collection_bits(ec, 2);
    if (co_await s->commit(std::move(t2)) != 0) co_return;
    rc = 0;  // no close: the last record stays to be replayed
  });
  r.run();
  return rc;
}
