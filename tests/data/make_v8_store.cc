// Makes tests/data/store-v8.img.xz and store-v8-shards.img.xz: stores in
// format 8 from before the superblock and the shard table had copies, for
// StoreCopiesTest.
//
// Built once against nvosd 4413e73:
//   c++ <store_test's flags> make_v8_store.cc <store_test's libraries>
//   ./a.out store-v8.img 1 && ./a.out store-v8-shards.img 2 && xz -9 *.img
//
// Each shard has an object "o" with "shard N" in it, written after the last
// checkpoint: the store is left without a close, so opening it replays that.
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  const std::string path = argv[1];
  const unsigned shards = std::stoi(argv[2]);
  int rc = 1;
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab,
                             .log_size = 4 << 20, .idle_ckpt_ms = 0};
    if (co_await store::Store::mkfs(path, 40 << 20, opts, shards) != 0) co_return;
    std::vector<std::unique_ptr<store::Store>> stores;
    for (unsigned i = 0; i < shards; ++i) {
      std::string err;
      stores.push_back(co_await store::Store::open(path, opts, &err, i));
      if (!stores.back()) co_return;
      ceph::bufferlist b;
      b.append("shard " + std::to_string(i));
      store::Txn t;  // (as store_test's obj("o"))
      t.write(hobject_t(object_t("o"), "", CEPH_NOSNAP, std::hash<std::string>{}("o") & 0xffffffff, 1, ""), 0,
              std::move(b));
      if (co_await stores.back()->commit(std::move(t)) != 0) co_return;
    }
    rc = 0;
  });
  r.run();
  return rc;
}
