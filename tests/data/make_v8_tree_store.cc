// Makes tests/data/store-v8-tree.img.xz: a store in format 8 with a tree, from before the
// header had the numbers of the index (Index::Root::known), for StoreCopiesTest.
//
// Built once against nvosd e8b4e0d:
//   c++ <store_test's flags> make_v8_tree_store.cc <store_test's libraries>
//   ./a.out store-v8-tree.img && xz -9 *.img
//
// Object "o" has 60 omap pairs with keys of 2509 bytes that begin alike in twos and
// values of 1600, all in the tree: closed after its checkpoint.
#include <cstdio>
#include <map>
#include <memory>
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  const std::string path = argv[1];
  int rc = 1;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20, .idle_ckpt_ms = 0};
    if (co_await store::Store::mkfs(path, 40 << 20, opts) != 0) co_return;
    std::string err;
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) co_return;
    std::map<std::string, ceph::bufferlist> kv;
    for (int i = 0; i < 60; ++i) {
      char head[16];
      std::snprintf(head, sizeof head, "k%06d", i / 2);
      kv[head + std::string(2501, char('a' + i / 2 % 26)) + char('0' + i % 2)].append(std::string(1600, 'v'));
    }
    store::Txn t;  // (as store_test's obj("o"))
    t.omap_setkeys(hobject_t(object_t("o"), "", CEPH_NOSNAP, std::hash<std::string>{}("o") & 0xffffffff, 1, ""), std::move(kv));
    if (co_await s->commit(std::move(t)) != 0) co_return;
    co_await s->checkpoint();
    co_await s->close();
    rc = 0;
  });
  r.run();
  return rc;
}
