// The object classes that nvosd-osd loads, those of the S3 gateway too (cmake/classes.cmake),
// and what they ask of the OSD beyond the object's data: the object's info, the PG's
// version, and the number of the op. On a real store.
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>

#include "cls/lock/cls_lock_ops.h"
#include "cls/log/cls_log_ops.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "objclass/objclass.h"
#include "osd/cls_lock.h"
#include "osd/objclass.h"
#include "osd/op_ctx.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"

using namespace nvosd;
using namespace nvosd::osd;
using store::Store;
using store::Txn;

namespace {

boost::intrusive_ptr<CephContext> g_ctx;
constexpr uint64_t kMiB = 1 << 20;

ceph::bufferlist data(uint64_t n, char c = 'd') {
  ceph::bufferlist b;
  b.append(std::string(n, c));
  return b;
}

std::set<std::string> class_names() {
  std::istringstream s(NVOSD_CLASSES);
  std::set<std::string> all;
  for (std::string c; s >> c;) all.insert(c);
  return all;
}

TEST(Classes, EachLoadsWithAllItsSymbols) {
  const auto all = class_names();
  for (auto c : {"rbd", "lock", "rgw", "rgw_gc", "user", "version", "refcount", "log", "timeindex", "queue", "2pc_queue",
                 "fifo"})  // (otp needs liboath)
    EXPECT_TRUE(all.contains(c)) << c;
  // A method of each that its users call.
  const std::map<std::string, std::string> method{
      {"rbd", "create"}, {"lock", "lock"}, {"rgw", "bucket_init_index"}, {"rgw_gc", "rgw_gc_queue_init"},
      {"user", "set_buckets_info"}, {"version", "inc"}, {"refcount", "get"}, {"log", "add"}, {"timeindex", "add"},
      {"queue", "queue_init"}, {"2pc_queue", "2pc_queue_init"}, {"fifo", "create_meta"}, {"otp", "otp_set"}};
  ClassHost host(g_ctx.get(), NVOSD_CLASS_DIR, {});
  for (auto& c : all) {
    bool allowed = false;
    ASSERT_TRUE(method.contains(c)) << "say here which method " << c << " has";
    const int f = host.method_flags(c, method.at(c), &allowed);  // loads it, looking up every symbol
    EXPECT_TRUE(host.loaded(c)) << c;
    EXPECT_GT(f, 0) << c << "." << method.at(c);
    EXPECT_TRUE(f > 0 && (f & CLS_METHOD_WR)) << c;
    EXPECT_TRUE(allowed) << c;
  }
  bool allowed = false;
  EXPECT_EQ(host.method_flags("log", "no_such_method", &allowed), -EOPNOTSUPP);
}

// Each class from the first directory where it loads: one that has only some of them, or one
// that does not load, does not hide ours.
TEST(Classes, EachFromTheFirstDirectoryThatHasIt) {
  namespace fs = std::filesystem;
  char d[] = "/var/tmp/nvosd-classdir-XXXXXX";
  ASSERT_TRUE(mkdtemp(d));
  const std::string dir = d, ours = NVOSD_CLASS_DIR, none = dir + "/none";
  fs::create_symlink(ours + "/libcls_lock.so", dir + "/libcls_lock.so");
  // (Under another name, to see which one was taken: it has the methods of version.)
  fs::create_symlink(ours + "/libcls_version.so", dir + "/libcls_refcount.so");
  std::ofstream(dir + "/libcls_log.so") << "not a library";
  auto loads = [&](std::vector<std::string> dirs, const std::string& c, const std::string& method) {
    ClassHost h(g_ctx.get(), dirs, {});
    bool allowed;
    const int f = h.method_flags(c, method, &allowed);
    EXPECT_EQ(h.loaded(c), f != -EOPNOTSUPP || method == "none") << c;
    return f > 0;
  };
  for (const std::string& first : {dir, none, std::string()}) {
    EXPECT_TRUE(loads({first, ours}, "lock", "lock"));
    EXPECT_TRUE(loads({first, ours}, "log", "add"));  // the first one's does not load
    EXPECT_TRUE(loads({first, ours}, "rgw", "bucket_init_index"));
  }
  EXPECT_TRUE(loads({dir, ours}, "refcount", "inc"));  // the first one's
  EXPECT_TRUE(loads({ours, dir}, "refcount", "get"));
  EXPECT_FALSE(loads({dir}, "log", "add"));
  EXPECT_FALSE(loads({dir, none}, "rgw", "bucket_init_index"));
  EXPECT_FALSE(loads({}, "lock", "lock"));
  fs::remove_all(dir);
}

class ClassesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-classes-XXXXXX";
    int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    close(fd);
    path = p;
  }
  void TearDown() override { unlink(path.c_str()); }

  template <typename F>
  void run(F&& f) {
    rt::Reactor r(rt::ReactorOptions{});
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      EXPECT_EQ(co_await Store::mkfs(path, 128 * kMiB, opts), 0);
      std::string err;
      st = co_await Store::open(path, opts, &err);
      EXPECT_TRUE(st) << err;
      if (st) {
        co_await f();
        co_await st->close();
      }
      st.reset();
      done = true;
    });
    r.run();
    ASSERT_TRUE(done);
  }

  struct Msg {  // whose ops the test runs by itself
    ceph::ref_t<MOSDOp> m;
    ObjectStore::Transaction t;
    PG::WriteInfo wi;
    std::unique_ptr<OpCtx> ctx;
    OpCtx* operator->() { return ctx.get(); }
    cls_method_context_t h() { return ctx.get(); }
    int num() { return cls_current_subop_num(h()); }
    std::string sub() {
      std::string s;
      cls_cxx_subop_version(h(), &s);
      return s;
    }
  };
  std::unique_ptr<Msg> msg(const std::string& name = "o") {
    auto x = std::make_unique<Msg>();
    x->m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t(name), "", CEPH_NOSNAP, 0, 1, ""), pg, 1,
                                      CEPH_OSD_FLAG_WRITE, 0);
    x->ctx = std::make_unique<OpCtx>(*st, g_ctx.get(), map, pg, *x->m, nullptr, x->t, x->wi);
    return x;
  }
  // Commits it as version v of the object, with the PG's user version uv.
  rt::Task<void> commit(Msg& x, eversion_t v, version_t uv, SnapContext snapc = {}) {
    x->finish_snaps(snapc);
    if (x->exists || !x->snapset.clones.empty())
      set_version(x.t, coll_t(pg), ghobject_t(x->oid, ghobject_t::NO_GEN, pg.shard), utime_t(uv, 5), v, uv);
    Txn t;
    EXPECT_EQ(store::from_ceph(x.t, &t, nullptr), 0);
    EXPECT_EQ(co_await st->commit(std::move(t)), 0);
  }

  // log.add with n entries of the same time.
  static ceph::bufferlist entries(int n) {
    cls::log::ops::add_op op;
    for (int i = 0; i < n; ++i)
      op.entries.emplace_back(ceph::real_time(std::chrono::seconds(1000)), "s", std::to_string(i), data(3));
    ceph::bufferlist in;
    encode(op, in);
    return in;
  }
  std::set<std::string> names_in(Msg& x) {  // of the log entries
    std::map<std::string, ceph::bufferlist> vals;
    bool more;
    x->omap_range("", "", UINT64_MAX, &vals, nullptr, &more);
    std::set<std::string> out;
    for (auto& [k, v] : vals) {
      cls::log::entry e;
      auto p = v.cbegin();
      decode(e, p);
      EXPECT_EQ(e.id, k);
      EXPECT_TRUE(out.insert(e.name).second) << e.name;
    }
    return out;
  }

  spg_t pg{pg_t(0, 1)};
  OSDMap map;
  std::string path;
  std::unique_ptr<Store> st;
  store::StoreOptions opts{.durability = store::Durability::kLab, .log_size = 16 * kMiB};
};

// cls_log makes an entry's key of its time and the number of the op. Entries of the same
// time in one call must not take each other's place.
TEST_F(ClassesTest, LogEntriesOfOneTime) {
  ClassHost host(g_ctx.get(), NVOSD_CLASS_DIR, {});
  run([&]() -> rt::Task<void> {
    for (int n : {0, 1, 2, 200}) {
      const std::string o = "log" + std::to_string(n);
      auto x = msg(o);
      ceph::bufferlist in = entries(n), out;
      bool wr = false;
      EXPECT_EQ(host.call(*x->ctx, "log", "add", in, &out, &wr), 0);
      EXPECT_TRUE(wr);
      EXPECT_EQ(x->num(), n + 2);  // reads the header, writes the entries and the header
      co_await commit(*x, eversion_t(1, 1), 1);
      auto y = msg(o);
      EXPECT_EQ(names_in(*y).size(), size_t(n));
    }
    // One message after the other, all at the same time.
    for (int i = 1; i <= 3; ++i) {
      auto x = msg("more");
      ceph::bufferlist in, out;
      cls::log::ops::add_op op;
      for (int k : {0, 1})
        op.entries.emplace_back(ceph::real_time(std::chrono::seconds(1000)), "s", std::to_string(10 * i + k), data(3));
      encode(op, in);
      bool wr = false;
      EXPECT_EQ(host.call(*x->ctx, "log", "add", in, &out, &wr), 0);
      co_await commit(*x, eversion_t(1, i), i);
    }
    auto y = msg("more");
    EXPECT_EQ(names_in(*y).size(), 6u);
  });
}

// As in ceph-osd each call of a method that does not fail is an op, and one that fails none.
TEST_F(ClassesTest, WhatCountsAsAnOp) {
  run([&]() -> rt::Task<void> {
    {
      auto x = msg();
      EXPECT_EQ((*x)->write(0, data(10)), 0);
      (*x)->omap_set({{"a", data(1)}, {"b", data(2)}});
      EXPECT_EQ((*x)->setattr(user_attr("x"), data(4)), 0);
      EXPECT_EQ(x->num(), 0);
      co_await commit(*x, eversion_t(3, 7), 9);
    }
    auto x = msg();
    const auto h = x->h();
    int want = 0;
    ceph::bufferlist b;
    auto in = data(5);
    std::map<std::string, ceph::bufferlist> vals;
    std::set<std::string> keys;
    bool more;
    uint64_t size;
    time_t time;
    ceph::real_time mtime;
    auto is = [&](int more_ops, const char* what) { EXPECT_EQ(x->num(), want += more_ops) << what; };
    is(0, "nothing");
    EXPECT_EQ(cls_cxx_stat(h, &size, &time), 0); is(1, "stat");
    EXPECT_EQ(cls_cxx_stat2(h, &size, &mtime), 0); is(1, "stat2");
    EXPECT_EQ(cls_cxx_read(h, 0, 0, &b), 10); is(1, "read");
    EXPECT_EQ(cls_cxx_read2(h, 100, 5, &b, 0), 0); is(1, "read2 past the end");
    char* p;
    int len;
    EXPECT_EQ(cls_read(h, 0, 4, &p, &len), 4); is(1, "cls_read");
    free(p);
    EXPECT_EQ(cls_cxx_getxattr(h, "x", &b), 4); is(1, "getxattr");
    EXPECT_EQ(cls_getxattr(h, "x", &p, &len), 4); is(1, "cls_getxattr");
    free(p);
    EXPECT_EQ(cls_cxx_getxattr(h, "none", &b), -ENODATA); is(0, "getxattr of none");
    EXPECT_EQ(cls_cxx_getxattrs(h, &vals), 0); is(1, "getxattrs");
    EXPECT_EQ(cls_cxx_setxattr(h, "y", &in), 0); is(1, "setxattr");
    EXPECT_EQ(cls_setxattr(h, "z", "v", 1), 0); is(1, "cls_setxattr");
    EXPECT_LT(cls_cxx_setxattr(h, std::string(1000, 'n').c_str(), &in), 0); is(0, "setxattr with too long a name");
    EXPECT_EQ(cls_cxx_map_get_all_vals(h, &vals, &more), 2); is(1, "get_all_vals");
    EXPECT_EQ(cls_cxx_map_get_keys(h, "", 10, &keys, &more), 2); is(1, "get_keys");
    EXPECT_EQ(cls_cxx_map_get_vals(h, "z", "", 10, &vals, &more), 0); is(1, "get_vals of none");
    EXPECT_EQ(cls_cxx_map_get_val(h, "a", &b), 0); is(1, "get_val");
    EXPECT_EQ(cls_cxx_map_get_val(h, "c", &b), -ENOENT); is(1, "get_val of none");
    EXPECT_EQ(cls_cxx_map_get_vals_by_keys(h, {"a", "c"}, &vals), 0); is(1, "get_vals_by_keys");
    EXPECT_EQ(cls_cxx_map_read_header(h, &b), 0); is(1, "read_header");
    EXPECT_EQ(cls_cxx_map_set_val(h, "d", &in), 0); is(1, "set_val");
    EXPECT_EQ(cls_cxx_map_set_vals(h, &vals), 0); is(1, "set_vals");
    EXPECT_EQ(cls_cxx_map_write_header(h, &in), 0); is(1, "write_header");
    EXPECT_EQ(cls_cxx_map_remove_key(h, "a"), 0); is(1, "remove_key");
    EXPECT_EQ(cls_cxx_map_remove_range(h, "a", "c"), 0); is(1, "remove_range");
    EXPECT_EQ(cls_cxx_map_clear(h), 0); is(1, "map_clear");
    EXPECT_EQ(cls_cxx_create(h, false), 0); is(1, "create");
    EXPECT_EQ(cls_cxx_create(h, true), -EEXIST); is(0, "create of what is there");
    EXPECT_EQ(cls_cxx_write(h, 0, 5, &in), 0); is(1, "write");
    EXPECT_EQ(cls_cxx_write(h, 0, 6, &in), -EINVAL); is(0, "write of more than there is");
    EXPECT_EQ(cls_cxx_write(h, 1 << 30, 5, &in), -EFBIG); is(0, "write past the largest object");
    EXPECT_EQ(cls_cxx_write_zero(h, 0, 2), 0); is(1, "write_zero");
    EXPECT_EQ(cls_cxx_truncate(h, 3), 0); is(1, "truncate");
    EXPECT_EQ(cls_cxx_write_full(h, &in), 0); is(1, "write_full");
    EXPECT_EQ(cls_cxx_replace(h, 0, 5, &in), 0); is(2, "replace: a truncate and a write");
    EXPECT_EQ(cls_cxx_remove(h), 0); is(1, "remove");
    EXPECT_EQ(cls_cxx_remove(h), -ENOENT); is(0, "remove of none");
    // What only asks is no op.
    cls_get_object_info(h);
    EXPECT_EQ(cls_current_version(h), 9u);
    EXPECT_EQ(x->sub(), "9." + std::to_string(want));
    cls_cxx_subop_version(h, nullptr);
    is(0, "questions");
    auto y = msg();  // the next message counts from 0
    EXPECT_EQ(y->sub(), "9.0");
  });
}

// An xattr reads as it was before the message, as in ceph-osd: after a change, a delete, and
// a delete and a new object.
TEST_F(ClassesTest, XattrsAsBeforeTheMessage) {
  run([&]() -> rt::Task<void> {
    ceph::bufferlist b;
    std::map<std::string, ceph::bufferlist> all;
    auto old = data(3, 'o'), fresh = data(4, 'n');
    {
      auto x = msg();
      EXPECT_EQ(cls_cxx_getxattr(x->h(), "a", &b), -ENOENT);
      EXPECT_EQ(cls_cxx_getxattrs(x->h(), &all), -ENOENT);
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "a", &old), 0);
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "b", &old), 0);
      EXPECT_EQ(cls_cxx_getxattr(x->h(), "a", &b), -ENOENT);  // the object is new
      EXPECT_EQ(cls_cxx_getxattrs(x->h(), &all), -ENOENT);
      co_await commit(*x, eversion_t(1, 1), 1);
    }
    auto as_before = [&](Msg& x) {
      EXPECT_EQ(cls_cxx_getxattr(x.h(), "a", &b), 3);
      EXPECT_TRUE(b.contents_equal(old));
      EXPECT_EQ(cls_cxx_getxattr(x.h(), "c", &b), -ENODATA);
      EXPECT_EQ(cls_cxx_getxattrs(x.h(), &all), 0);
      EXPECT_EQ(all.size(), 2u);  // (and nothing of nvosd's own)
      EXPECT_TRUE(all["a"].contents_equal(old) && all["b"].contents_equal(old));
    };
    {
      auto x = msg();
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "a", &fresh), 0);
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "c", &fresh), 0);
      (*x)->rmattr(user_attr("b"));
      as_before(*x);
      EXPECT_EQ(cls_cxx_remove(x->h()), 0);
      as_before(*x);
      EXPECT_EQ(cls_cxx_create(x->h(), true), 0);
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "c", &fresh), 0);
      as_before(*x);
      co_await commit(*x, eversion_t(1, 2), 2);
    }
    {  // The changes were made all the same. And then only a clone stays.
      auto x = msg();
      EXPECT_EQ(cls_cxx_getxattr(x->h(), "a", &b), -ENODATA);
      EXPECT_EQ(cls_cxx_getxattrs(x->h(), &all), 0);
      EXPECT_TRUE(all.size() == 1 && all["c"].contents_equal(fresh));
      EXPECT_EQ(cls_cxx_remove(x->h()), 0);
      co_await commit(*x, eversion_t(1, 3), 3, SnapContext(3, {snapid_t(3)}));
    }
    // The whiteout is an object without xattrs for a message that may write, and none for one
    // that only reads.
    for (bool may_write : {true, false}) {
      auto x = msg();
      (*x)->may_write = may_write;
      for (int after : {0, 1}) {
        EXPECT_EQ(cls_cxx_getxattr(x->h(), "c", &b), may_write ? -ENODATA : -ENOENT);
        all["left"] = old;
        EXPECT_EQ(cls_cxx_getxattrs(x->h(), &all), may_write ? 0 : -ENOENT);
        EXPECT_TRUE(all.empty());
        if (!may_write) break;
        if (!after) EXPECT_EQ(cls_cxx_setxattr(x->h(), "c", &fresh), 0);  // it is made again
      }
    }
    // New data for all of the object, and a clone's in its place.
    {
      auto x = msg("p");
      EXPECT_EQ(cls_cxx_setxattr(x->h(), "a", &old), 0);
      co_await commit(*x, eversion_t(1, 4), 4);
      auto y = msg("p");
      EXPECT_EQ(cls_cxx_setxattr(y->h(), "a", &fresh), 0);
      co_await commit(*y, eversion_t(1, 5), 5, SnapContext(5, {snapid_t(5)}));
      auto z = msg("p");
      EXPECT_EQ(cls_cxx_write_full(z->h(), &old), 0);
      EXPECT_EQ(cls_cxx_getxattr(z->h(), "a", &b), 4);
      EXPECT_EQ((*z)->rollback(5), 0);
      EXPECT_EQ(cls_cxx_getxattr(z->h(), "a", &b), 4);
      EXPECT_TRUE(b.contents_equal(fresh));
      EXPECT_EQ(cls_cxx_getxattrs(z->h(), &all), 0);
      EXPECT_TRUE(all.size() == 1 && all["a"].contents_equal(fresh));
      co_await commit(*z, eversion_t(1, 6), 6, SnapContext(5, {snapid_t(5)}));
      EXPECT_EQ(cls_cxx_getxattr(msg("p")->h(), "a", &b), 3);  // the clone's by now
    }
  });
}

// The built-in lock class, for want of libcls_lock.so, answers as that does: a lock that the
// message has just taken is not there yet.
TEST_F(ClassesTest, BothLockClassesReadAlike) {
  ClassHost host(g_ctx.get(), NVOSD_CLASS_DIR, {});
  run([&]() -> rt::Task<void> {
    auto call = [&](bool plugin, Msg& x, const std::string& method, auto op) {
      ceph::bufferlist in, out;
      encode(op, in);
      bool wr;
      if (plugin) return host.call(*x.ctx, "lock", method, in, &out, &wr);
      ClsObject co = cls_object(*x.ctx);
      return cls_lock_call(method, in, &out, co);
    };
    cls_lock_lock_op lock;
    lock.name = "l";
    lock.type = ClsLockType::EXCLUSIVE;
    lock.cookie = "c";
    cls_lock_unlock_op unlock;
    unlock.name = "l";
    unlock.cookie = "c";
    cls_lock_get_info_op info;
    info.name = "l";
    version_t v = 0;
    for (const std::string how : {"new", "there", "whiteout"}) {
      std::vector<std::vector<int>> all;
      for (bool plugin : {true, false}) {
        const std::string o = how + (plugin ? "1" : "2");
        if (how != "new") {
          auto x = msg(o);
          EXPECT_EQ((*x)->create(true), 0);
          ++v;
          co_await commit(*x, eversion_t(1, v), v);
        }
        if (how == "whiteout") {
          auto x = msg(o);
          (*x)->remove();
          ++v;
          co_await commit(*x, eversion_t(1, v), v, SnapContext(3, {snapid_t(3)}));
        }
        std::vector<int> got;
        {
          auto x = msg(o);
          (*x)->may_write = false;
          got.push_back(call(plugin, *x, "get_info", info));
        }
        auto x = msg(o);
        got.push_back(call(plugin, *x, "get_info", info));
        got.push_back(call(plugin, *x, "lock", lock));
        got.push_back(call(plugin, *x, "get_info", info));
        got.push_back(call(plugin, *x, "unlock", unlock));
        ++v;
        co_await commit(*x, eversion_t(1, v), v);
        auto y = msg(o);
        got.push_back(call(plugin, *y, "unlock", unlock));  // now it is there
        got.push_back(call(plugin, *y, "unlock", unlock));  // and still
        all.push_back(got);
      }
      EXPECT_EQ(all[0], all[1]) << how;
      EXPECT_EQ(all[0][4], -ENOENT) << how;
      EXPECT_EQ(all[0][5], 0) << how;
    }
  });
}

// The PG's version, as in ceph-osd, and never below the object's: keys made of it must grow,
// also after those that older builds made of the object's.
TEST_F(ClassesTest, TheVersion) {
  run([&]() -> rt::Task<void> {
    {
      auto x = msg();
      EXPECT_EQ(cls_current_version(x->h()), 0u);
      (*x)->pg_user_version = 41;
      EXPECT_EQ(x->sub(), "41.0");  // a new object's too
      EXPECT_EQ((*x)->create(true), 0);
      co_await commit(*x, eversion_t(2, 42), 42);
    }
    auto x = msg();
    EXPECT_EQ(cls_current_version(x->h()), 42u);
    for (uint64_t v : {uint64_t(41), uint64_t(42), uint64_t(43), uint64_t(1) << 60}) {
      (*x)->pg_user_version = v;
      EXPECT_EQ(cls_current_version(x->h()), std::max<uint64_t>(v, 42));
      EXPECT_EQ(x->sub(), std::to_string(std::max<uint64_t>(v, 42)) + ".0");
    }
    EXPECT_EQ((*x)->user_version, 42u);  // (what the client is told)
  });
}

// cls_get_object_info(): the object before the message.
TEST_F(ClassesTest, ObjectInfo) {
  run([&]() -> rt::Task<void> {
    {
      auto x = msg();
      const object_info_t& oi = cls_get_object_info(x->h());
      EXPECT_EQ(oi.soid, (*x)->oid);
      EXPECT_EQ(oi.soid.oid.name, "o");
      EXPECT_EQ(oi.size, 0u);
      EXPECT_EQ(oi.version, eversion_t());
      EXPECT_EQ(oi.user_version, 0u);
      EXPECT_FALSE(oi.is_whiteout());
      EXPECT_EQ((*x)->write(0, data(100)), 0);
      EXPECT_EQ(cls_get_object_info(x->h()).size, 0u);  // still
      co_await commit(*x, eversion_t(4, 11), 12);
    }
    auto is = [&](const object_info_t& oi, uint64_t size, eversion_t v, version_t uv, bool omap, bool whiteout) {
      EXPECT_EQ(oi.soid.oid.name, "o");
      EXPECT_EQ(oi.size, size);
      EXPECT_EQ(oi.version, v);
      EXPECT_EQ(oi.user_version, uv);
      EXPECT_EQ(oi.mtime, utime_t(uv, 5));
      EXPECT_EQ(oi.test_flag(object_info_t::FLAG_OMAP), omap);
      EXPECT_EQ(oi.is_whiteout(), whiteout);
    };
    {
      auto x = msg();
      is(cls_get_object_info(x->h()), 100, eversion_t(4, 11), 12, false, false);
      EXPECT_EQ((*x)->write(100, data(50)), 0);
      (*x)->omap_set({{"k", data(1)}});
      is(cls_get_object_info(x->h()), 100, eversion_t(4, 11), 12, false, false);
      co_await commit(*x, eversion_t(4, 13), 14);
    }
    {  // Asked only once it is deleted. A clone stays: the head is a whiteout from now on.
      auto x = msg();
      (*x)->remove();
      is(cls_get_object_info(x->h()), 150, eversion_t(4, 13), 14, true, false);
      co_await commit(*x, eversion_t(5, 15), 16, SnapContext(3, {snapid_t(3)}));
    }
    auto x = msg();
    EXPECT_FALSE((*x)->exists);
    is(cls_get_object_info(x->h()), 0, eversion_t(5, 15), 16, false, true);
  });
}

// An object whose version attribute is damaged: no exception, and no time or version.
TEST_F(ClassesTest, ObjectInfoOfADamagedObject) {
  run([&]() -> rt::Task<void> {
    for (int n : {0, 5, 13, 20, 30}) {
      const std::string o = "d" + std::to_string(n);
      auto x = msg(o);
      EXPECT_EQ((*x)->write(0, data(8)), 0);
      ceph::bufferlist junk;
      junk.append_zero(n);
      x->t.setattr(coll_t(pg), ghobject_t((*x)->oid, ghobject_t::NO_GEN, pg.shard), kMtimeAttr, junk);
      Txn t;
      EXPECT_EQ(store::from_ceph(x->t, &t, nullptr), 0);
      EXPECT_EQ(co_await st->commit(std::move(t)), 0);
      auto y = msg(o);
      EXPECT_TRUE(y->wi.damaged) << n;
      const auto& oi = cls_get_object_info(y->h());
      EXPECT_EQ(oi.size, 8u);
      EXPECT_EQ(oi.version, eversion_t());
      EXPECT_EQ(oi.mtime, utime_t());
    }
  });
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  std::vector<const char*> args;
  std::map<std::string, std::string> defaults{
      {"mon_host", "127.0.0.1:1"}, {"log_file", ""}, {"admin_socket", ""}};
  g_ctx = global_init(&defaults, args, CEPH_ENTITY_TYPE_OSD, CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE | CINIT_FLAG_NO_MON_CONFIG |
                          CINIT_FLAG_NO_DAEMON_ACTIONS);
  common_init_finish(g_ctx.get());
  return RUN_ALL_TESTS();
}
