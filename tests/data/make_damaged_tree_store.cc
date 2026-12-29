// Makes tests/data/store-damaged-tree.img.xz: a store whose index a build from before #182 has
// damaged, for StoreTest.RepairLeavesTheHeadersOfADamagedTree.
//
// Built twice, as make_v8_tree_store.cc: against this build, and against nvosd 7da825a (main
// before #182).
//   ./new make store-damaged-tree.img && ./old change store-damaged-tree.img && xz -9 *.img
//
// make: object "o" with 40 omap pairs, keys of 9000 bytes that begin alike in twos. change: one small
// pair of another object, and a checkpoint. That loses nearly all of "o".
#include <cstdio>
#include <map>
#include <memory>
#include <string>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  const bool make = std::string(argv[1]) == "make";
  const std::string path = argv[2];
  int rc = 1;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20, .idle_ckpt_ms = 0};
    if (make && co_await store::Store::mkfs(path, 200 << 20, opts) != 0) co_return;
    std::string err;
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) co_return;
    auto obj = [](const std::string& n) { return hobject_t(object_t(n), "", CEPH_NOSNAP, std::hash<std::string>{}(n) & 0xffffffff, 1, ""); };
    for (int i = 0; i < (make ? 40 : 1); ++i) {
      std::map<std::string, ceph::bufferlist> kv;
      char head[16];
      std::snprintf(head, sizeof head, "%06d", i / 2);
      kv[make ? head + std::string(9000, 'a') + std::to_string(i % 2) : "small"].append("v");
      store::Txn t;
      t.omap_setkeys(obj(make ? "o" : "other"), std::move(kv));
      if (co_await s->commit(std::move(t)) != 0) co_return;
    }
    co_await s->checkpoint();
    co_await s->close();
    rc = 0;
  });
  r.run();
  return rc;
}
