// Makes tests/data/store-v9.img.xz: a store in format 9 (checkpoint NVOCKPT9, a list of one
// part; records with kRecSafe) with a log still to replay, for StoreFormatTest.
//
// Built once against the build that brought format 9 (#167, step 2):
//   c++ <store_test's flags> make_v9_store.cc <store_test's libraries>
//   ./a.out store-v9.img && xz -9 *.img
//
// In the checkpoint: "a" of 9000 bytes 'a' and an omap pair, "gone", and "c", a clone of "a". In
// the log, a commit each: "b" of 9000 bytes 'b', "gone" removed, 'x' at 4096 of "a" for 4096
// bytes, "last" of 5 bytes. Not closed.
#include <memory>
#include <string>

#include <unistd.h>

#include "rt/reactor.h"
#include "store/store.h"

using namespace nvosd;

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  const std::string path = argv[1];
  rt::Reactor r(rt::ReactorOptions{});
  rt::spawn_fn([&]() -> rt::Task<void> {
    store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 4 << 20, .idle_ckpt_ms = 0};
    if (co_await store::Store::mkfs(path, 40 << 20, opts) != 0) _exit(1);
    std::string err;
    auto s = co_await store::Store::open(path, opts, &err);
    if (!s) _exit(1);
    auto o = [](const std::string& n) {  // (as store_format_test's obj())
      return hobject_t(object_t(n), "", CEPH_NOSNAP, std::hash<std::string>{}(n) & 0xffffffff, 1, "");
    };
    auto bl = [](const std::string& v) {
      ceph::bufferlist b;
      b.append(v);
      return b;
    };
    auto commit = [&](store::Txn t) -> rt::Task<void> {
      if (co_await s->commit(std::move(t)) != 0) _exit(1);
    };
    store::Txn t;
    t.write(o("a"), 0, bl(std::string(9000, 'a')));
    t.omap_setkeys(o("a"), {{"k", bl("v")}});
    t.write(o("gone"), 0, bl("gone"));
    co_await commit(std::move(t));
    store::Txn c;
    c.clone(o("a"), o("c"));
    co_await commit(std::move(c));
    co_await s->checkpoint();
    store::Txn b, g, x, l;
    b.write(o("b"), 0, bl(std::string(9000, 'b')));
    g.remove(o("gone"));
    x.write(o("a"), 4096, bl(std::string(4096, 'x')));
    l.write(o("last"), 0, bl("last\n"));
    co_await commit(std::move(b));
    co_await commit(std::move(g));
    co_await commit(std::move(x));
    co_await commit(std::move(l));
    _exit(0);  // no close
  });
  r.run();
  return 1;
}
