// Client capabilities against ops (src/osd/op_caps.h), what the class host
// says of class methods, and what a message may do besides its caps.
#include <gtest/gtest.h>

#include <sys/socket.h>
#include <unistd.h>

#include <random>
#include <thread>

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "include/rados/objclass.h"
#include "cls/lock/cls_lock_ops.h"
#include "cls/lock/cls_lock_types.h"
#include "osd/cls_lock.h"
#include "osd/objclass.h"
#include "osd/op_caps.h"
#include "osd/op_ctx.h"
#include "osd/watch.h"
#include "rt/reactor.h"
#include "store/ceph_txn.h"
#include "store/store.h"

using namespace nvosd::osd;

namespace nvosd::net {
struct Msgr2ConnTest {  // a client's side of the handshake
  static void set_ident(Msgr2Conn& c, entity_addrvec_t a) { c.peer_ident_addrs_ = std::move(a); }
};
}  // namespace nvosd::net

namespace {
boost::intrusive_ptr<CephContext> g_ctx;

// As the monitor puts them in a ticket.
AuthCapsInfo ticket(const std::string& s) {
  AuthCapsInfo i;
  ceph::encode(s, i.caps);
  return i;
}
std::shared_ptr<const OSDCap> caps(const std::string& s) { return parse_caps(ticket(s)); }

entity_addr_t addr(const std::string& ip) {
  entity_addr_t a;
  a.parse(("v2:" + ip + ":1234/5").c_str());
  return a;
}

OSDOp op(int code) {
  OSDOp o;
  o.op.op = code;
  return o;
}
OSDOp watch(int what) {
  OSDOp o = op(CEPH_OSD_OP_WATCH);
  o.op.watch.op = what;
  return o;
}
OSDOp call(const std::string& cls, const std::string& method) {
  OSDOp o = op(CEPH_OSD_OP_CALL);
  o.op.cls.class_len = cls.size();
  o.op.cls.method_len = method.size();
  o.indata.append(cls);
  o.indata.append(method);
  return o;
}

// rbd and lock as the plugins register them; "odd" is not in
// osd_class_default_list, "banned" not in osd_class_load_list.
int flags_of(const std::string& cls, const std::string& method, bool* allowed) {
  *allowed = cls != "odd";
  if (cls == "banned") return -EPERM;
  if (method == "get" || method == "metadata_list") return CLS_METHOD_RD;
  if (method == "put") return CLS_METHOD_WR;
  if (method == "set" || method == "child_attach") return CLS_METHOD_RD | CLS_METHOD_WR;
  return -EOPNOTSUPP;
}

const std::vector<OSDOp> kRead{op(CEPH_OSD_OP_READ)}, kWrite{op(CEPH_OSD_OP_WRITE)},
    kList{op(CEPH_OSD_OP_PGNLS)};

class CapsTest : public ::testing::Test {
 protected:
  CapsTest() {
    uuid_d fsid;
    fsid.generate_random();
    map.build_simple_with_pool(g_ctx.get(), 1, fsid, 1, 3, 3);
    OSDMap::Incremental i(map.get_epoch() + 1);
    i.fsid = fsid;
    const pg_pool_t base = map.get_pools().begin()->second;
    a = map.get_pool_max() + 1;
    b = a + 1;
    i.new_pool_max = b;
    pg_pool_t p = base;
    p.application_metadata = {{"rbd", {{"data", "vms"}}}};
    i.new_pools[a] = p;
    i.new_pool_names[a] = "a";
    p.application_metadata = {{"rgw", {}}};
    i.new_pools[b] = p;
    i.new_pool_names[b] = "b";
    EXPECT_EQ(map.apply_incremental(i), 0);
  }
  struct Obj {
    std::string name = "obj", ns, key;
  };
  int check(const OSDCap* c, int64_t pool, const Obj& o, std::vector<OSDOp> ops, uint32_t flags = 0,
            const std::string& from = "10.1.2.3", snapid_t snap = CEPH_NOSNAP) {
    hobject_t h(object_t(o.name), o.key, snap, 0, pool, o.ns);
    spg_t pg(pg_t(0, pool));
    auto m = ceph::make_message<MOSDOp>(0, 1, h, pg, map.get_epoch(), flags, 0);
    m->ops = std::move(ops);
    return check_op_caps(c, map, *m, addr(from), flags_of);
  }
  int check(const std::string& c, int64_t pool, const Obj& o, std::vector<OSDOp> ops) {
    return check(caps(c).get(), pool, o, std::move(ops));
  }
  OSDMap map;
  int64_t a, b;
};

// ---- caps that are missing or broken

TEST_F(CapsTest, NothingWithoutCaps) {
  EXPECT_EQ(check(nullptr, a, {}, kRead), -EPERM);
  std::string err;
  auto none = parse_caps(AuthCapsInfo(), &err);
  ASSERT_TRUE(none);
  EXPECT_NE(err, "");
  EXPECT_EQ(check(none.get(), a, {}, kRead), -EPERM);
  EXPECT_EQ(check(none.get(), a, {}, kWrite), -EPERM);
}

TEST_F(CapsTest, CapsThatDoNotParseAllowNothing) {
  for (std::string s : {"", " ", "allow", "alow *", "allow rwx pool", "allow * trailing-junk",
                        "allow *, nonsense", "allow rw pool a; allow q", "*", "profile"}) {
    std::string err;
    auto c = parse_caps(ticket(s), &err);
    EXPECT_NE(err, "") << s;
    EXPECT_TRUE(c->grants.empty()) << s;
    for (auto& ops : {kRead, kWrite, kList}) EXPECT_EQ(check(c.get(), a, {}, ops), -EPERM) << s;
  }
  // Parses, but Ceph knows no such profile: it grants nothing.
  EXPECT_EQ(check("profile nosuch", a, {}, kRead), -EPERM);
}

TEST_F(CapsTest, CapsThatDoNotDecodeAllowNothing) {
  AuthCapsInfo whole = ticket("allow *");
  for (unsigned n = 1; n < whole.caps.length(); ++n) {
    AuthCapsInfo cut;
    cut.caps.substr_of(whole.caps, 0, n);
    std::string err;
    EXPECT_EQ(check(parse_caps(cut, &err).get(), a, {}, kRead), -EPERM) << n;
    EXPECT_NE(err, "") << n;
  }
  AuthCapsInfo longer = ticket("allow *");
  longer.caps.append('x');
  EXPECT_EQ(check(parse_caps(longer).get(), a, {}, kRead), -EPERM);
}

// OSD, mgr and admin keys have "allow *"; auth "none" gives allow_all.
TEST_F(CapsTest, AllowAll) {
  AuthCapsInfo none;
  none.allow_all = true;
  std::string err = "unset";
  auto c1 = parse_caps(none, &err);
  EXPECT_EQ(err, "");
  auto c2 = parse_caps(ticket("allow *"), &err);
  EXPECT_EQ(err, "");
  for (auto& c : {c1, c2})
    for (auto pool : {a, b})
      for (auto& ops : std::vector<std::vector<OSDOp>>{
               kRead, kWrite, kList, {call("rbd", "set")}, {call("odd", "set")},
               {op(CEPH_OSD_OP_DELETE)}, {watch(CEPH_OSD_WATCH_OP_WATCH)}, {op(CEPH_OSD_OP_NOTIFY)}})
        EXPECT_EQ(check(c.get(), pool, {"x", "ns", "key"}, ops), 0);
}

// ---- where

TEST_F(CapsTest, ReadOnly) {
  EXPECT_EQ(check("allow r", a, {}, kRead), 0);
  EXPECT_EQ(check("allow r", a, {}, kList), 0);
  EXPECT_EQ(check("allow r", a, {}, {op(CEPH_OSD_OP_STAT), op(CEPH_OSD_OP_GETXATTR)}), 0);
  EXPECT_EQ(check("allow r", a, {}, kWrite), -EPERM);
  EXPECT_EQ(check("allow r", a, {}, {op(CEPH_OSD_OP_DELETE)}), -EPERM);
  EXPECT_EQ(check("allow r", a, {}, {call("rbd", "get")}), -EPERM);
  // One write among reads, wherever it stands.
  EXPECT_EQ(check("allow r", a, {}, {op(CEPH_OSD_OP_READ), op(CEPH_OSD_OP_SETXATTR)}), -EPERM);
  EXPECT_EQ(check("allow r", a, {}, {op(CEPH_OSD_OP_SETXATTR), op(CEPH_OSD_OP_READ)}), -EPERM);
}

TEST_F(CapsTest, WriteOnly) {
  EXPECT_EQ(check("allow w", a, {}, kWrite), 0);
  EXPECT_EQ(check("allow w", a, {}, kRead), -EPERM);
  EXPECT_EQ(check("allow w", a, {}, {op(CEPH_OSD_OP_CMPXATTR), op(CEPH_OSD_OP_WRITE)}), -EPERM);
}

// The client sets the message's flags: they must not count.
TEST_F(CapsTest, MessageFlagsDoNotCount) {
  auto r = caps("allow r");
  EXPECT_EQ(check(r.get(), a, {}, kWrite, 0), -EPERM);
  EXPECT_EQ(check(r.get(), a, {}, kWrite, CEPH_OSD_FLAG_READ), -EPERM);
  EXPECT_EQ(check(r.get(), a, {}, kRead, CEPH_OSD_FLAG_WRITE), 0);
}

TEST_F(CapsTest, OtherPool) {
  EXPECT_EQ(check("allow rwx pool a", a, {}, kWrite), 0);
  for (auto& ops : {kRead, kWrite, kList}) EXPECT_EQ(check("allow rwx pool a", b, {}, ops), -EPERM);
  // Several grants: each for itself.
  const std::string two = "allow r pool a, allow rw pool b";
  EXPECT_EQ(check(two, a, {}, kRead), 0);
  EXPECT_EQ(check(two, a, {}, kWrite), -EPERM);
  EXPECT_EQ(check(two, b, {}, kWrite), 0);
  EXPECT_EQ(check("allow *", b + 1, {}, kRead), -EPERM);  // no such pool
}

TEST_F(CapsTest, Namespace) {
  const std::string c = "allow rw pool a namespace n1";
  EXPECT_EQ(check(c, a, {"o", "n1"}, kWrite), 0);
  EXPECT_EQ(check(c, a, {"o", "n2"}, kWrite), -EPERM);
  EXPECT_EQ(check(c, a, {"o", "n11"}, kWrite), -EPERM);
  EXPECT_EQ(check(c, a, {"o", ""}, kRead), -EPERM);
  EXPECT_EQ(check(c, b, {"o", "n1"}, kRead), -EPERM);
  EXPECT_EQ(check("allow rw pool a namespace n*", a, {"o", "n11"}, kWrite), 0);
  EXPECT_EQ(check("allow rw pool a namespace \"\"", a, {"o", ""}, kWrite), 0);
  EXPECT_EQ(check("allow rw pool a namespace \"\"", a, {"o", "n1"}, kWrite), -EPERM);
}

TEST_F(CapsTest, ObjectPrefix) {
  const std::string c = "allow rw pool a object_prefix img.";
  EXPECT_EQ(check(c, a, {"img.1"}, kWrite), 0);
  EXPECT_EQ(check(c, a, {"img."}, kWrite), 0);
  EXPECT_EQ(check(c, a, {"img"}, kWrite), -EPERM);
  EXPECT_EQ(check(c, a, {"ximg.1"}, kWrite), -EPERM);
  // With a locator key, the key counts and not the name.
  EXPECT_EQ(check(c, a, {"other", "", "img.1"}, kWrite), 0);
  EXPECT_EQ(check(c, a, {"img.1", "", "other"}, kWrite), -EPERM);
}

TEST_F(CapsTest, Listing) {
  const Obj all{"", LIBRADOS_ALL_NSPACES};
  EXPECT_EQ(check("allow r pool a", a, {""}, kList), 0);
  EXPECT_EQ(check("allow r pool a", a, all, kList), 0);
  EXPECT_EQ(check("allow w pool a", a, {""}, kList), -EPERM);
  // In one namespace: that one, not all of them.
  EXPECT_EQ(check("allow r pool a namespace n1", a, {"", "n1"}, kList), 0);
  EXPECT_EQ(check("allow r pool a namespace n1", a, {"", "n2"}, kList), -EPERM);
  EXPECT_EQ(check("allow r pool a namespace n1", a, {""}, kList), -EPERM);
  EXPECT_EQ(check("allow r pool a namespace n1", a, all, kList), -EPERM);
  // A prefix never covers a listing, whatever name or key comes with it.
  const std::string prefix = "allow r pool a object_prefix img.";
  EXPECT_EQ(check(prefix, a, {""}, kList), -EPERM);
  EXPECT_EQ(check(prefix, a, {"img.1"}, kList), -EPERM);
  EXPECT_EQ(check(prefix, a, {"", "", "img.1"}, kList), -EPERM);
  EXPECT_EQ(check(prefix, a, {"img.1"}, {op(CEPH_OSD_OP_READ), op(CEPH_OSD_OP_PGNLS)}), -EPERM);
}

TEST_F(CapsTest, ApplicationTag) {
  EXPECT_EQ(check("allow rw tag rbd *=*", a, {}, kWrite), 0);
  EXPECT_EQ(check("allow rw tag rbd *=*", b, {}, kWrite), -EPERM);
  EXPECT_EQ(check("allow rw tag rbd data=vms", a, {}, kWrite), 0);
  EXPECT_EQ(check("allow rw tag rbd data=other", a, {}, kWrite), -EPERM);
  EXPECT_EQ(check("allow rw tag rbd meta=vms", a, {}, kWrite), -EPERM);
  // The pool's tags as they are in the map now.
  OSDMap::Incremental i(map.get_epoch() + 1);
  i.fsid = map.get_fsid();
  i.new_pools[a] = *map.get_pg_pool(a);
  i.new_pools[a].application_metadata.clear();
  ASSERT_EQ(map.apply_incremental(i), 0);
  EXPECT_EQ(check("allow rw tag rbd *=*", a, {}, kWrite), -EPERM);
}

TEST_F(CapsTest, Network) {
  auto c = caps("allow rw network 10.1.0.0/16");
  EXPECT_EQ(check(c.get(), a, {}, kWrite, 0, "10.1.2.3"), 0);
  EXPECT_EQ(check(c.get(), a, {}, kWrite, 0, "10.2.2.3"), -EPERM);
  EXPECT_EQ(check(caps("allow rw network 10.1.0.0/99").get(), a, {}, kWrite), -EPERM);
}

// ---- watch and notify

TEST_F(CapsTest, WatchNotify) {
  for (int w : {CEPH_OSD_WATCH_OP_WATCH, CEPH_OSD_WATCH_OP_LEGACY_WATCH,
                CEPH_OSD_WATCH_OP_RECONNECT, CEPH_OSD_WATCH_OP_UNWATCH}) {
    EXPECT_EQ(check("allow rw", a, {}, {watch(w)}), 0) << w;
    EXPECT_EQ(check("allow r", a, {}, {watch(w)}), -EPERM) << w;
    EXPECT_EQ(check("allow w", a, {}, {watch(w)}), -EPERM) << w;
  }
  for (auto& o : {watch(CEPH_OSD_WATCH_OP_PING), op(CEPH_OSD_OP_NOTIFY), op(CEPH_OSD_OP_NOTIFY_ACK),
                  op(CEPH_OSD_OP_LIST_WATCHERS)}) {
    EXPECT_EQ(check("allow r", a, {}, {o}), 0) << o;
    EXPECT_EQ(check("allow w", a, {}, {o}), -EPERM) << o;
    EXPECT_EQ(check("allow r pool b", a, {}, {o}), -EPERM) << o;
  }
}

// ---- classes

TEST_F(CapsTest, ClassMethods) {
  struct { std::string cap; int get, put, set; } t[] = {
      {"allow r", -EPERM, -EPERM, -EPERM},
      {"allow rw", -EPERM, -EPERM, -EPERM},
      {"allow x", 0, 0, 0},
      {"allow class-read", 0, -EPERM, -EPERM},
      {"allow class-write", -EPERM, 0, -EPERM},
      {"allow class rbd", 0, 0, 0},
      {"allow class rbd get", 0, -EPERM, -EPERM},
      {"allow class lock", -EPERM, -EPERM, -EPERM},
      {"allow x pool b", -EPERM, -EPERM, -EPERM},
  };
  for (auto& [c, get, put, set] : t) {
    EXPECT_EQ(check(c, a, {}, {call("rbd", "get")}), get) << c;
    EXPECT_EQ(check(c, a, {}, {call("rbd", "put")}), put) << c;
    EXPECT_EQ(check(c, a, {}, {call("rbd", "set")}), set) << c;
  }
  // Every call, and the plain ops beside them.
  EXPECT_EQ(check("allow class-read", a, {}, {call("rbd", "get"), call("rbd", "set")}), -EPERM);
  EXPECT_EQ(check("allow class rbd", a, {}, {call("rbd", "get"), call("lock", "get")}), -EPERM);
  EXPECT_EQ(check("allow class rbd, allow class lock", a, {},
                  {call("rbd", "get"), call("lock", "get")}), 0);
  EXPECT_EQ(check("allow x", a, {}, {call("rbd", "get"), op(CEPH_OSD_OP_READ)}), -EPERM);
  EXPECT_EQ(check("allow rx", a, {}, {call("rbd", "get"), op(CEPH_OSD_OP_READ)}), 0);
  // Not in osd_class_default_list: "x" does not cover it, its name does.
  EXPECT_EQ(check("allow rwx", a, {}, {call("odd", "get")}), -EPERM);
  EXPECT_EQ(check("allow class odd", a, {}, {call("odd", "get")}), 0);
}

TEST_F(CapsTest, CallsThatCannotRun) {
  EXPECT_EQ(check("allow *", a, {}, {call("rbd", "nosuch")}), -EOPNOTSUPP);
  EXPECT_EQ(check("allow *", a, {}, {call("banned", "get")}), -EPERM);
  auto cut = call("rbd", "get");
  cut.op.cls.method_len = 200;  // past the end of the input
  EXPECT_EQ(check("allow *", a, {}, {cut}), -EINVAL);
  EXPECT_EQ(check("allow *", a, {}, {}), -EINVAL);  // no ops
}

// ---- profile rbd

TEST_F(CapsTest, ProfileRbd) {
  const std::string c = "profile rbd pool a";
  for (auto& ops : std::vector<std::vector<OSDOp>>{kRead, kWrite, kList, {call("rbd", "set")},
                                                   {call("lock", "set")},
                                                   {watch(CEPH_OSD_WATCH_OP_WATCH)}})
    EXPECT_EQ(check(c, a, {"rbd_header.1"}, ops), 0);
  // In other pools, only what finding parents and children needs.
  for (auto& ops : std::vector<std::vector<OSDOp>>{kRead, kWrite, kList, {call("rbd", "get")}})
    EXPECT_EQ(check(c, b, {"rbd_header.1"}, ops), -EPERM);
  EXPECT_EQ(check(c, b, {"rbd_info"}, kRead), 0);
  EXPECT_EQ(check(c, b, {"rbd_info"}, kWrite), -EPERM);
  EXPECT_EQ(check(c, b, {"rbd_children"}, {call("rbd", "get")}), 0);
  EXPECT_EQ(check(c, b, {"rbd_children"}, {call("rbd", "set")}), -EPERM);
  // "rbd_info" as a locator key must not open the listing of another pool.
  EXPECT_EQ(check(c, b, {"", "", "rbd_info"}, kList), -EPERM);
  EXPECT_EQ(check("profile rbd pool a namespace n", a, {"rbd_header.1", "m"}, kRead), -EPERM);
}

TEST_F(CapsTest, ProfileRbdReadOnly) {
  const std::string c = "profile rbd-read-only pool a";
  EXPECT_EQ(check(c, a, {"rbd_data.1"}, kRead), 0);
  EXPECT_EQ(check(c, a, {"rbd_data.1"}, kWrite), -EPERM);
  EXPECT_EQ(check(c, a, {"rbd_header.1"}, {call("rbd", "get")}), 0);
  EXPECT_EQ(check(c, a, {"rbd_header.1"}, {call("rbd", "set")}), -EPERM);
  EXPECT_EQ(check(c, a, {"rbd_header.1"}, {call("rbd", "child_attach")}), 0);
  EXPECT_EQ(check(c, a, {"rbd_data.1"}, {call("rbd", "child_attach")}), -EPERM);
  EXPECT_EQ(check(c, b, {"rbd_data.1"}, kRead), -EPERM);
}

// ---- what no caps allow

// The object with no name is the PG's own: its info and log.
TEST_F(CapsTest, EmptyName) {
  const std::vector<std::vector<OSDOp>> all{
      kRead, kWrite, {op(CEPH_OSD_OP_OMAPGETVALS)}, {op(CEPH_OSD_OP_OMAPCLEAR)},
      {op(CEPH_OSD_OP_DELETE)}, {call("rbd", "get")}, {watch(CEPH_OSD_WATCH_OP_WATCH)}};
  for (auto& ops : all) {
    EXPECT_EQ(check("allow *", a, {""}, ops), -EINVAL);
    EXPECT_EQ(check("allow *", a, {"", "ns"}, ops), -EINVAL);
    EXPECT_EQ(check("allow *", a, {"", "", "key"}, ops), -EINVAL);
    EXPECT_EQ(check("allow rwx pool b", a, {""}, ops), -EPERM);  // first of all
  }
  // Nor beside a listing, which comes without a name.
  EXPECT_EQ(check("allow *", a, {""}, kList), 0);
  for (auto& ops : all) {
    auto list_first = ops, list_last = ops;
    list_first.insert(list_first.begin(), op(CEPH_OSD_OP_PGNLS));
    list_last.push_back(op(CEPH_OSD_OP_PGNLS));
    EXPECT_EQ(check("allow *", a, {""}, list_first), -EINVAL);
    EXPECT_EQ(check("allow *", a, {""}, list_last), -EINVAL);
  }
}

// Whatever the message's flags say.
TEST_F(CapsTest, WriteAtSnapshot) {
  auto c = caps("allow *");
  for (snapid_t snap : {snapid_t(1), snapid_t(CEPH_SNAPDIR)})
    for (uint32_t flags : {0u, unsigned(CEPH_OSD_FLAG_WRITE)}) {
      EXPECT_EQ(check(c.get(), a, {}, kWrite, flags, "10.1.2.3", snap), -EINVAL);
      EXPECT_EQ(check(c.get(), a, {}, {call("rbd", "set")}, flags, "10.1.2.3", snap), -EINVAL);
      EXPECT_EQ(check(c.get(), a, {}, kRead, flags, "10.1.2.3", snap), 0);
      EXPECT_EQ(check(c.get(), a, {}, {call("rbd", "get")}, flags, "10.1.2.3", snap), 0);
    }
}

// Whatever the message's flags say: a write with seq 5 and snaps {100} put
// the head over clone 5.
TEST_F(CapsTest, SnapContext) {
  OSDMap::Incremental i(map.get_epoch() + 1);
  i.fsid = map.get_fsid();
  pg_pool_t p = *map.get_pg_pool(a);
  p.add_snap("s", utime_t());
  const int64_t snapped = i.new_pool_max = map.get_pool_max() + 1;
  i.new_pools[snapped] = p;
  i.new_pool_names[snapped] = "snapped";
  ASSERT_EQ(map.apply_incremental(i), 0);
  auto c = caps("allow *");
  auto with = [&](int64_t pool, std::vector<OSDOp> ops, uint32_t flags, snapid_t seq,
                  std::vector<snapid_t> snaps) {
    spg_t pg(pg_t(0, pool));
    auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, pool, ""), pg,
                                        map.get_epoch(), flags, 0);
    m->ops = std::move(ops);
    m->set_snap_seq(seq);
    m->set_snaps(snaps);
    return check_op_caps(c.get(), map, *m, addr("10.1.2.3"), flags_of);
  };
  using Snaps = std::vector<snapid_t>;
  const std::vector<std::pair<snapid_t, Snaps>> bad{
      {5, {100}}, {5, {6}}, {0, {1}}, {5, {4, 4}}, {5, {3, 4}}, {5, {4, 0, 0}},
      {CEPH_MAXSNAP + 1, {}}, {CEPH_NOSNAP, {5}}};
  const std::vector<std::pair<snapid_t, Snaps>> good{
      {0, {}}, {5, {}}, {5, {5}}, {5, {4}}, {5, {5, 4, 1}}, {CEPH_MAXSNAP, {CEPH_MAXSNAP}}};
  const std::vector<std::vector<OSDOp>> writes{
      kWrite, {op(CEPH_OSD_OP_WRITEFULL)}, {op(CEPH_OSD_OP_DELETE)}, {op(CEPH_OSD_OP_ROLLBACK)},
      {call("rbd", "set")}, {call("rbd", "put")}, {op(CEPH_OSD_OP_READ), op(CEPH_OSD_OP_WRITE)}};
  for (uint32_t flags : {0u, unsigned(CEPH_OSD_FLAG_READ), unsigned(CEPH_OSD_FLAG_WRITE)}) {
    for (auto& ops : writes) {
      for (auto& [seq, snaps] : bad) {
        EXPECT_EQ(with(a, ops, flags, seq, snaps), -EINVAL) << flags << " " << seq << " " << snaps;
        EXPECT_EQ(with(snapped, ops, flags, seq, snaps), 0);  // the pool's own is used
      }
      for (auto& [seq, snaps] : good)
        EXPECT_EQ(with(a, ops, flags, seq, snaps), 0) << flags << " " << seq << " " << snaps;
    }
    for (auto& ops : {kRead, {call("rbd", "get")}, {watch(CEPH_OSD_WATCH_OP_PING)}})
      EXPECT_EQ(with(a, ops, flags, 5, {100}), 0);  // nothing to clone
  }
  spg_t pg(pg_t(0, a));
  auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, a, ""), pg,
                                      map.get_epoch(), 0, 0);
  m->set_snap_seq(5);
  m->set_snaps(Snaps{100});
  EXPECT_EQ(write_snapc(map.get_pg_pool(snapped), *m).seq, map.get_pg_pool(snapped)->get_snap_seq());
  EXPECT_EQ(write_snapc(map.get_pg_pool(a), *m).seq, snapid_t(5));
  EXPECT_FALSE(write_snapc(nullptr, *m).is_valid());
}

// Duplicates, scrub and a full store go by this answer.
TEST_F(CapsTest, WritesByTheOps) {
  auto writes = [&](std::vector<OSDOp> ops, uint32_t flags, const char* cap = "allow *") {
    spg_t pg(pg_t(0, a));
    auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("o"), "", CEPH_NOSNAP, 0, a, ""), pg,
                                        map.get_epoch(), flags, 0);
    m->ops = std::move(ops);
    bool w = true;
    const int r = check_op_caps(caps(cap).get(), map, *m, addr("10.1.2.3"), flags_of, &w);
    return r < 0 ? r : int(w);
  };
  for (uint32_t flags : {0u, unsigned(CEPH_OSD_FLAG_READ), unsigned(CEPH_OSD_FLAG_WRITE)}) {
    for (auto& ops : std::vector<std::vector<OSDOp>>{
             kWrite, {op(CEPH_OSD_OP_DELETE)}, {op(CEPH_OSD_OP_OMAPSETVALS)}, {call("rbd", "set")},
             {call("rbd", "put")}, {call("rbd", "get"), call("rbd", "put")},
             {op(CEPH_OSD_OP_READ), op(CEPH_OSD_OP_WRITE)}, {watch(CEPH_OSD_WATCH_OP_WATCH)}})
      EXPECT_EQ(writes(ops, flags), 1);
    for (auto& ops : std::vector<std::vector<OSDOp>>{
             kRead, kList, {call("rbd", "get")}, {op(CEPH_OSD_OP_NOTIFY)},
             {watch(CEPH_OSD_WATCH_OP_PING)}})
      EXPECT_EQ(writes(ops, flags), 0);
    EXPECT_EQ(writes(kWrite, flags, "allow r"), -EPERM);
  }
}

TEST_F(CapsTest, ObjectNotInThePg) {
  auto in = [&](uint32_t ps, uint32_t hash, int64_t pool, snapid_t snap = CEPH_NOSNAP) {
    spg_t pg(pg_t(ps, pool));
    auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("o"), "", snap, hash, pool, ""), pg,
                                        map.get_epoch(), 0, 0);
    return op_in_pg(map, *m);
  };
  const uint32_t pgs = map.get_pg_pool(a)->get_pg_num();
  ASSERT_EQ(pgs, 8u);
  EXPECT_TRUE(in(3, 3, a));
  EXPECT_TRUE(in(3, 3 + pgs, a));
  EXPECT_TRUE(in(3, 0xffffff03, a));
  EXPECT_TRUE(in(3, 3, a, 5));
  EXPECT_FALSE(in(3, 2, a));
  EXPECT_FALSE(in(3, 3 + pgs - 1, a));
  EXPECT_FALSE(in(0, 0xffffffff, a));
  EXPECT_FALSE(in(3, 3, b + 1));  // no such pool
  EXPECT_FALSE(in(3, 3, -1));     // the store's own
}

// ---- messages cut off

// As from the network: only the first part is decoded when it arrives.
TEST_F(CapsTest, CutOffOp) {
  spg_t pg(pg_t(3, a));
  auto m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t("obj"), "", CEPH_NOSNAP, 3, a, "ns"), pg,
                                      map.get_epoch(), 0, CEPH_FEATURES_ALL);
  m->ops = {op(CEPH_OSD_OP_WRITE), call("rbd", "get")};
  m->ops[0].indata.append("data");
  m->encode(CEPH_FEATURES_ALL, 0);
  const auto front = m->get_payload(), data = m->get_data();
  int whole = 0, cut = 0;
  auto arrive = [&](unsigned front_len, unsigned data_len) {
    ceph::bufferlist f, d, none;
    f.substr_of(front, 0, front_len);
    d.substr_of(data, 0, data_len);
    auto h = m->get_header();
    h.front_len = front_len;
    h.data_len = data_len;
    ceph_msg_footer foot{};
    ceph::ref_t<Message> got(decode_message(g_ctx.get(), 0, h, foot, f, none, d, nullptr), false);
    if (!got) return;  // the messenger closes the connection
    std::string err;
    const bool ok = finish_op_decode(static_cast<MOSDOp&>(*got), &err);
    EXPECT_EQ(ok, front_len == front.length() && data_len == data.length()) << front_len << " " << data_len;
    EXPECT_EQ(err.empty(), ok);
    ++(ok ? whole : cut);
    if (ok) EXPECT_TRUE(finish_op_decode(static_cast<MOSDOp&>(*got), &err));  // again: held, then run
  };
  for (unsigned n = 0; n <= front.length(); ++n) arrive(n, data.length());
  for (unsigned n = 0; n < data.length(); ++n) arrive(front.length(), n);
  EXPECT_EQ(whole, 1);
  EXPECT_GT(cut, 50);
}

// ---- what each op needs: at least what Ceph's own OpInfo says

TEST_F(CapsTest, EveryOpAsCeph) {
  int n = 0;
  auto one = [&](const OSDOp& o) {
    OpNeeds ours;
    ASSERT_EQ(op_needs({o}, flags_of, &ours), 0) << o;
    OpInfo ceph;
    if (ceph.set_from_op({o}, pg_t(0, a), map) == 0 &&
        (ceph.need_read_cap() || ceph.need_write_cap())) {
      EXPECT_EQ(ours.read, ceph.need_read_cap()) << o;
      EXPECT_EQ(ours.write, ceph.need_write_cap()) << o;
      EXPECT_EQ(ours.pg_op, ceph.includes_pg_op()) << o;
    } else {
      EXPECT_TRUE(ours.write) << o;  // Ceph asks for nothing, or refuses it
    }
    ++n;
  };
#define ONE(name, code, str) \
  if (CEPH_OSD_OP_##name != CEPH_OSD_OP_CALL) one(op(CEPH_OSD_OP_##name));
  __CEPH_FORALL_OSD_OPS(ONE)
#undef ONE
  for (int w : {CEPH_OSD_WATCH_OP_WATCH, CEPH_OSD_WATCH_OP_RECONNECT, CEPH_OSD_WATCH_OP_UNWATCH,
                CEPH_OSD_WATCH_OP_PING})
    one(watch(w));
  one(op(0));       // no such op
  one(op(0xffff));  // nor this
  EXPECT_GT(n, 50);
}

// ---- one connection's caps, read by many cores

TEST_F(CapsTest, ManyCores) {
  auto c = caps("profile rbd pool a, allow r pool b");
  std::vector<std::thread> t;
  std::atomic<int> bad{0};
  for (int k = 0; k < 4; ++k)
    t.emplace_back([&] {
      for (int i = 0; i < 2000; ++i)
        bad += check(c.get(), a, {}, {call("rbd", "set")}) != 0 || check(c.get(), b, {}, kRead) != 0 ||
               check(c.get(), b, {}, kWrite) != -EPERM;
    });
  for (auto& x : t) x.join();
  EXPECT_EQ(bad, 0);
}

// ---- the class host

// Plugins stay loaded, and register themselves only once: one host for all.
TEST(ClassHostTest, MethodFlags) {
  g_ctx->_conf.set_val_or_die("osd_class_load_list", "rbd lock nosuch");
  g_ctx->_conf.set_val_or_die("osd_class_default_list", "rbd");
  ClassHost h(g_ctx.get(), NVOSD_CLASS_DIR, {});
  bool allowed = false;
  EXPECT_EQ(h.method_flags("rbd", "get_id", &allowed), CLS_METHOD_RD);
  EXPECT_TRUE(allowed);
  EXPECT_EQ(h.method_flags("rbd", "set_id", &allowed) & (CLS_METHOD_RD | CLS_METHOD_WR),
            CLS_METHOD_RD | CLS_METHOD_WR);
  EXPECT_EQ(h.method_flags("rbd", "nosuch", &allowed), -EOPNOTSUPP);
  EXPECT_EQ(h.method_flags("rbd", "", &allowed), -EOPNOTSUPP);
  EXPECT_EQ(h.method_flags("nosuch", "x", &allowed), -EOPNOTSUPP);
  EXPECT_EQ(h.method_flags("version", "read", &allowed), -EPERM);  // not in the load list
  EXPECT_EQ(h.method_flags("", "", &allowed), -EPERM);
  // The built-in lock class claims what the plugin does.
  for (std::string m : {"lock", "unlock", "break_lock", "get_info", "list_locks", "assert_locked"}) {
    int f = h.method_flags("lock", m, &allowed);
    EXPECT_FALSE(allowed);  // not in the default list
    ASSERT_GT(f, 0) << m;
    EXPECT_EQ(cls_lock_method_flags(m), f & (CLS_METHOD_RD | CLS_METHOD_WR)) << m;
  }
  EXPECT_EQ(cls_lock_method_flags("nosuch"), -EOPNOTSUPP);
}

TEST(ClassHostTest, Lists) {
  auto with = [](const char* load, const char* dflt, bool* allowed) {
    g_ctx->_conf.set_val_or_die("osd_class_load_list", load);
    g_ctx->_conf.set_val_or_die("osd_class_default_list", dflt);
    ClassHost h(g_ctx.get(), "/nonexistent", {});  // -EOPNOTSUPP: it tried to load
    return h.method_flags("rbd", "get_id", allowed);
  };
  bool allowed = false;
  EXPECT_EQ(with("*", "*", &allowed), -EOPNOTSUPP);
  EXPECT_TRUE(allowed);
  EXPECT_EQ(with("lock  rbd", "lock", &allowed), -EOPNOTSUPP);
  EXPECT_FALSE(allowed);
  EXPECT_EQ(with("", "rbd", &allowed), -EPERM);
  EXPECT_EQ(with("rbdx lock", "", &allowed), -EPERM);
  EXPECT_FALSE(allowed);
}

// ---- a message's view of its object

using namespace nvosd;
using namespace rados::cls::lock;

class OpTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char p[] = "/var/tmp/nvosd-caps-XXXXXX";
    int fd = mkstemp(p);
    ASSERT_GE(fd, 0);
    ::close(fd);
    path = p;
  }
  void TearDown() override { ::unlink(path.c_str()); }
  // Run f with an empty store.
  template <typename F>
  void run(F f) {
    rt::Reactor r;
    reactor = &r;
    bool done = false;
    rt::spawn_fn([&]() -> rt::Task<void> {
      store::StoreOptions o{.durability = store::Durability::kLab, .log_size = 4 << 20};
      EXPECT_EQ(co_await store::Store::mkfs(path, 64 << 20, o), 0);
      std::string err;
      st = co_await store::Store::open(path, o, &err);
      EXPECT_TRUE(st) << err;
      if (st) {
        co_await f();
        co_await st->close();
        st.reset();
      }
      done = true;
    });
    r.run();
    EXPECT_TRUE(done);
  }
  struct Msg {
    ceph::ref_t<MOSDOp> m;
    ObjectStore::Transaction t;
    PG::WriteInfo wi;
    std::unique_ptr<OpCtx> ctx;
  };
  std::unique_ptr<Msg> msg(const std::string& name, int64_t pool = 1,
                           std::shared_ptr<net::Msgr2Conn> conn = nullptr) {
    auto x = std::make_unique<Msg>();
    spg_t pg(pg_t(0, pool));
    x->m = ceph::make_message<MOSDOp>(0, 1, hobject_t(object_t(name), "", CEPH_NOSNAP, 0, pool, ""), pg,
                                      1, 0, 0);
    x->ctx = std::make_unique<OpCtx>(*st, g_ctx.get(), map, x->m->get_spg(), *x->m, conn, x->t, x->wi);
    return x;
  }
  rt::Task<void> commit(ObjectStore::Transaction t) {
    store::Txn txn;
    std::string err;
    EXPECT_EQ(store::from_ceph(t, &txn, &err), 0) << err;
    EXPECT_EQ(co_await st->commit(std::move(txn)), 0);
  }
  rt::Task<void> make_pg() {
    ObjectStore::Transaction t;
    t.create_collection(coll_t(spg_t(pg_t(0, 1))), 0);
    co_await commit(std::move(t));
  }
  // One write message: f changes the object. snaps: newest first.
  rt::Task<void> apply(std::string name, std::vector<snapid_t> snaps, std::function<void(OpCtx&)> f) {
    auto x = msg(name);
    f(*x->ctx);
    x->ctx->finish_snaps(SnapContext(snaps.empty() ? snapid_t(0) : snaps[0], snaps));
    co_await commit(std::move(x->t));
  }
  // What a client reads: at a snapshot or the head, found as execute() does.
  rt::Task<std::string> read(std::string name, snapid_t snap = CEPH_NOSNAP) {
    hobject_t o(object_t(name), "", CEPH_NOSNAP, 0, 1, "");
    const store::OnodeRef head = st->lookup(o);
    const bool exists = head && !is_whiteout(head);
    if (snap == CEPH_NOSNAP) {
      if (!exists) co_return "(none)";
    } else {
      snapid_t target;
      if (resolve_snap(load_snapset(head), exists, snap, &target) < 0) co_return "(none)";
      o.snap = target;
    }
    ceph::bufferlist d;
    const int r = co_await st->read(o, 0, 100, &d);
    co_return r < 0 ? "error " + std::to_string(r) : d.to_str();
  }
  static ceph::bufferlist data(const std::string& s) {
    ceph::bufferlist b;
    b.append(s);
    return b;
  }
  std::string path;
  OSDMap map;
  rt::Reactor* reactor = nullptr;
  std::unique_ptr<store::Store> st;
};

// As cls_rbd's trash_list on a value that is no trash entry: the message's
// earlier write was forgotten, and answered as done.
TEST_F(OpTest, MethodThatThrows) {
  run([&]() -> rt::Task<void> {
    auto throws = [](bool* wr) -> int {
      *wr = false;
      std::string s;
      ceph::bufferlist none;
      auto p = none.cbegin();
      ceph::decode(s, p);
      return 0;
    };
    bool unmarked = true;
    auto x = msg("a");
    x->ctx->write(0, data("x"));
    EXPECT_EQ(run_method(*x->ctx, throws, &unmarked), -EINVAL);
    EXPECT_TRUE(x->ctx->writes);
    EXPECT_FALSE(unmarked);
    // Nothing written before: nothing after.
    auto y = msg("a");
    EXPECT_EQ(run_method(*y->ctx, throws, &unmarked), -EINVAL);
    EXPECT_FALSE(y->ctx->writes);
    EXPECT_FALSE(unmarked);
    // It wrote, then threw: that shows.
    auto z = msg("a");
    EXPECT_EQ(run_method(*z->ctx, [&](bool* wr) {
      z->ctx->write(0, data("x"));
      return throws(wr);
    }, &unmarked), -EINVAL);
    EXPECT_TRUE(unmarked);
    co_return;
  });
}

TEST_F(OpTest, MethodThatWrites) {
  run([&]() -> rt::Task<void> {
    for (bool before : {false, true})
      for (bool writes : {false, true})
        for (bool marked : {false, true}) {
          auto x = msg("a");
          if (before) x->ctx->write(0, data("x"));
          bool unmarked = false;
          EXPECT_EQ(run_method(*x->ctx, [&](bool* wr) {
            *wr = marked;
            if (writes) x->ctx->setattr("_k", data("v"));
            return 7;
          }, &unmarked), 7);
          EXPECT_EQ(unmarked, writes && !marked);
          EXPECT_EQ(x->ctx->writes, before || writes);
        }
    co_return;
  });
}

// A delete and a create in one message: the new head had no SnapSet. A read at
// the snapshot gave the head's data, and the next write replaced the clone.
TEST_F(OpTest, RecreateKeepsClones) {
  run([&]() -> rt::Task<void> {
    co_await make_pg();
    auto full = [](std::string s) { return [s](OpCtx& c) { c.write_full(data(s)); }; };
    const std::vector<std::pair<std::string, std::function<void(OpCtx&)>>> ways{
        {"ops", [](OpCtx& c) { c.remove(); c.write_full(data("again")); }},
        {"method", [](OpCtx& c) {  // of a class
           bool unmarked = true;
           EXPECT_EQ(run_method(c, [&](bool* wr) {
             *wr = true;
             c.remove();
             c.write_full(data("again"));
             return 0;
           }, &unmarked), 0);
           EXPECT_FALSE(unmarked);
         }},
        {"twice", [](OpCtx& c) { c.remove(); c.create(false); c.remove(); c.write_full(data("again")); }}};
    for (auto& [n, recreate] : ways) {
      co_await apply(n, {}, full("snapped"));
      co_await apply(n, {5}, full("newhead"));  // shares nothing with the clone
      EXPECT_EQ(co_await read(n, 5), "snapped") << n;
      co_await apply(n, {5}, recreate);
      EXPECT_EQ(co_await read(n), "again") << n;
      EXPECT_EQ(co_await read(n, 5), "snapped") << n;
      co_await apply(n, {5}, full("later"));
      EXPECT_EQ(co_await read(n), "later") << n;
      EXPECT_EQ(co_await read(n, 5), "snapped") << n;
    }
    // Deleted before, with a clone left: created, deleted and written.
    co_await apply("gone", {}, full("snapped"));
    co_await apply("gone", {5}, [](OpCtx& c) { c.remove(); });
    co_await apply("gone", {5}, [](OpCtx& c) { c.create(false); c.remove(); c.write_full(data("again")); });
    EXPECT_EQ(co_await read("gone"), "again");
    EXPECT_EQ(co_await read("gone", 5), "snapped");
    co_await apply("gone", {5}, full("later"));
    EXPECT_EQ(co_await read("gone", 5), "snapped");
  });
}

TEST_F(OpTest, RecreateKeepsSeveralClones) {
  run([&]() -> rt::Task<void> {
    co_await make_pg();
    auto full = [](std::string s) { return [s](OpCtx& c) { c.write_full(data(s)); }; };
    co_await apply("a", {}, full("one"));
    co_await apply("a", {5}, full("two"));
    co_await apply("a", {9, 5}, full("six"));
    co_await apply("a", {9, 5}, [](OpCtx& c) { c.remove(); c.write_full(data("again")); });
    for (auto next : {"later", "last"}) {
      EXPECT_EQ(co_await read("a", 5), "one");
      EXPECT_EQ(co_await read("a", 9), "two");
      co_await apply("a", {9, 5}, full(next));
    }
    // With a snapshot taken just before: the head is cloned first.
    co_await apply("a", {12, 9, 5}, [](OpCtx& c) { c.remove(); c.write_full(data("new")); });
    EXPECT_EQ(co_await read("a", 5), "one");
    EXPECT_EQ(co_await read("a", 9), "two");
    EXPECT_EQ(co_await read("a", 12), "last");
    EXPECT_EQ(co_await read("a"), "new");
  });
}

// What stays of a deleted object: a whiteout if it has clones, else nothing.
TEST_F(OpTest, DeleteWithAndWithoutClones) {
  run([&]() -> rt::Task<void> {
    co_await make_pg();
    auto full = [](std::string s) { return [s](OpCtx& c) { c.write_full(data(s)); }; };
    auto head = [&](const char* n) { return st->lookup(hobject_t(object_t(n), "", CEPH_NOSNAP, 0, 1, "")); };
    const std::vector<std::function<void(OpCtx&)>> ways{
        [](OpCtx& c) { c.remove(); },
        [](OpCtx& c) { c.remove(); c.write_full(data("x")); c.remove(); }};
    for (auto& del : ways) {
      co_await apply("clones", {}, full("snapped"));
      co_await apply("clones", {5}, full("newhead"));
      co_await apply("clones", {5}, del);
      EXPECT_EQ(co_await read("clones"), "(none)");
      EXPECT_EQ(co_await read("clones", 5), "snapped");
      EXPECT_TRUE(head("clones") && is_whiteout(head("clones")));
      co_await apply("clones", {5}, full("later"));
      EXPECT_EQ(co_await read("clones"), "later");
      EXPECT_EQ(co_await read("clones", 5), "snapped");
      ObjectStore::Transaction t;  // afresh
      for (snapid_t s : {snapid_t(5), snapid_t(CEPH_NOSNAP)})
        t.remove(coll_t(spg_t(pg_t(0, 1))), ghobject_t(hobject_t(object_t("clones"), "", s, 0, 1, "")));
      co_await commit(std::move(t));

      co_await apply("none", {}, full("data"));
      co_await apply("none", {}, del);
      EXPECT_FALSE(head("none"));
      co_await apply("none", {5}, full("data"));  // newer than the snapshot
      co_await apply("none", {5}, del);
      EXPECT_FALSE(head("none"));
    }
    co_await apply("never", {5}, [](OpCtx& c) { c.create(false); c.remove(); });
    EXPECT_FALSE(head("never"));
    // Created again without clones: nothing at the snapshot but the head.
    co_await apply("none", {}, full("data"));
    co_await apply("none", {}, [](OpCtx& c) { c.remove(); c.write_full(data("again")); });
    EXPECT_EQ(co_await read("none"), "again");
    EXPECT_TRUE(load_snapset(head("none")).clones.empty());
  });
}

// num_bytes after a rollback, in numbers: a clone counts what changed since, not all of it. And
// the overlaps that clients read (rbd export-diff) say so, too.
TEST_F(OpTest, BytesAfterARollback) {
  run([&]() -> rt::Task<void> {
    co_await make_pg();
    int64_t bytes = 0;
    int n = 0;
    std::string name;
    auto fresh = [&] { name = "r" + std::to_string(++n); bytes = 0; };
    auto op = [&](std::vector<snapid_t> snaps, std::function<void(OpCtx&)> f) -> rt::Task<int64_t> {
      auto x = msg(name);
      f(*x->ctx);
      x->ctx->finish_snaps(SnapContext(snaps.empty() ? snapid_t(0) : snaps[0], snaps));
      x->ctx->finish_info();
      bytes += x->wi.stats().num_bytes;
      co_await commit(std::move(x->t));
      co_return bytes;
    };
    auto write = [](uint64_t off, uint64_t len) {
      return [=](OpCtx& c) { c.write(off, data(std::string(len, 'a' + off % 26))); };
    };
    auto back = [](snapid_t s) { return [s](OpCtx& c) { EXPECT_EQ(c.rollback(s), 0); }; };
    // To the newest clone.
    fresh();
    EXPECT_EQ(co_await op({}, write(0, 100000)), 100000);
    EXPECT_EQ(co_await op({5}, write(1, 10)), 100010);
    EXPECT_EQ(co_await op({5}, back(5)), 100010);
    EXPECT_EQ(co_await op({5}, back(5)), 100010);  // again
    EXPECT_EQ(co_await op({5}, write(3, 2)), 100010);
    EXPECT_EQ(co_await op({5}, write(500, 7)), 100017);
    // To an older one: both what changed before and after the newer clone.
    fresh();
    co_await op({}, write(0, 100000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 100010);
    EXPECT_EQ(co_await op({9, 5}, write(50000, 20)), 100030);
    EXPECT_EQ(co_await op({9, 5}, back(5)), 100040);
    // With one in between: what changed only between those two is not shared either.
    fresh();
    co_await op({}, write(0, 100000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 100010);
    EXPECT_EQ(co_await op({9, 5}, write(50000, 20)), 100030);
    EXPECT_EQ(co_await op({12, 9, 5}, write(70000, 40)), 100070);
    EXPECT_EQ(co_await op({12, 9, 5}, back(5)), 100100);
    // The same with a snapshot just before, so that the clone in between is the newest until then.
    fresh();
    co_await op({}, write(0, 100000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 100010);
    EXPECT_EQ(co_await op({9, 5}, write(50000, 20)), 100030);
    EXPECT_EQ(co_await op({12, 9, 5}, back(5)), 100060);
    // With a snapshot just before: the head is cloned first.
    fresh();
    co_await op({}, write(0, 100000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 100010);
    EXPECT_EQ(co_await op({9, 5}, back(5)), 100020);
    // To a smaller one, and with a snapshot just before.
    fresh();
    co_await op({}, write(0, 1000));
    EXPECT_EQ(co_await op({5}, write(1000, 2000)), 3000);
    EXPECT_EQ(co_await op({5}, back(5)), 1000);
    EXPECT_EQ(co_await op({5}, write(1000, 2000)), 3000);
    EXPECT_EQ(co_await op({9, 5}, back(5)), 3000);
    // To a larger one: as Ceph, what comes back does not count as shared.
    fresh();
    co_await op({}, write(0, 3000));
    EXPECT_EQ(co_await op({5}, [](OpCtx& c) { c.truncate(1000); }), 3000);
    EXPECT_EQ(co_await op({5}, back(5)), 5000);
    // Of a whiteout; to a snapshot at which it was not there; of an empty object.
    fresh();
    co_await op({}, write(0, 1000));
    EXPECT_EQ(co_await op({5}, [](OpCtx& c) { c.remove(); }), 1000);
    EXPECT_EQ(co_await op({5}, back(5)), 2000);
    fresh();
    EXPECT_EQ(co_await op({5}, write(0, 1000)), 1000);
    EXPECT_EQ(co_await op({5}, back(3)), 0);
    fresh();
    co_await op({}, [](OpCtx& c) { c.create(false); });
    EXPECT_EQ(co_await op({5}, write(0, 10)), 10);
    EXPECT_EQ(co_await op({5}, back(5)), 0);
    // The head has not changed since.
    fresh();
    co_await op({}, write(0, 1000));
    EXPECT_EQ(co_await op({5}, back(5)), 1000);
    // After a write in the same message.
    fresh();
    co_await op({}, write(0, 1000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 1010);
    EXPECT_EQ(co_await op({5}, [&](OpCtx& c) { write(500, 5)(c); back(5)(c); }), 1015);
    // A SnapSet without the clone's overlap: nothing is shared.
    fresh();
    co_await op({}, write(0, 1000));
    EXPECT_EQ(co_await op({5}, write(1, 10)), 1010);
    {
      auto x = msg(name);
      x->ctx->snapset.clone_overlap.erase(5);
      EXPECT_EQ(x->ctx->rollback(5), 0);
      x->ctx->finish_snaps(SnapContext(5, {5}));
      EXPECT_EQ(clone_bytes(x->ctx->snapset), 1000);
    }
  });
}

// Snapshots made and trimmed after an upgrade, with no scrub yet: their bytes do not pile up.
TEST(WriteInfo, RotationWithoutTheMark) {
  object_stat_sum_t old, all;
  old.num_objects = all.num_objects = 1;
  old.num_bytes = all.num_bytes = 1000;
  for (int i = 0; i < 24; ++i)
    for (int more : {1, -1}) {  // a clone, and its trim
      PG::WriteInfo w;
      w.existed = w.exists = true;
      w.old_size = w.new_size = 1000;
      w.clones = more;
      w.clone_bytes = more * 100;
      old.add(never_counted(w.stats(false), old));
      all.add(never_counted(w.stats(), all));
      EXPECT_EQ(old.num_bytes, 1000);
      EXPECT_EQ(old.num_objects, 1);
      EXPECT_EQ(old.num_object_clones, 0);
      EXPECT_EQ(all.num_bytes, more > 0 ? 1100 : 1000);
      EXPECT_EQ(all.num_objects, more > 0 ? 2 : 1);
    }
}

// What Ceph counts of one object, byte by byte and apart from our SnapSet: PrimaryLogPG's
// modified_ranges (write_update_size_and_usage, _delete_oid, _do_rollback_to), make_writeable, trim_object.
struct CephObject {
  struct Clone {
    snapid_t id;
    std::vector<bool> shared;  // each byte, with the next newer one or the head
    std::set<snapid_t> snaps;
  };
  std::vector<Clone> clones;
  size_t size = 0, before = 0;  // the head's
  std::vector<bool> modified;

  void begin() { before = size; modified.assign(20000, false); }
  void mark(size_t off, size_t len) { std::fill_n(modified.begin() + off, len, true); }
  void write(size_t off, size_t len) {
    mark(off, len);
    size = std::max(size, off + len);
  }
  void truncate(size_t s) {
    if (s < size) mark(s, size - s);
    size = s;
  }
  void write_full(size_t len) { mark(0, size); size = 0; write(0, len); }
  void rollback(snapid_t to) {
    std::vector<bool> same(size, true);
    for (auto& c : clones)
      for (size_t i = 0; c.id >= to && i < size; ++i) same[i] = same[i] && i < c.shared.size() && c.shared[i];
    for (size_t i = 0; i < size; ++i) if (!same[i]) modified[i] = true;
    size = std::find_if(clones.begin(), clones.end(), [&](auto& c) { return c.id == to; })->shared.size();
  }
  void end(bool existed, snapid_t seq, const std::vector<snapid_t>& snaps, snapid_t seen) {
    std::set<snapid_t> newer;
    for (auto s : snaps) if (s > seen) newer.insert(s);
    if (existed && !newer.empty()) clones.push_back({seq, std::vector<bool>(before, true), newer});
    if (clones.empty()) return;
    auto& s = clones.back().shared;
    for (size_t i = 0; i < s.size(); ++i) if (modified[i]) s[i] = false;
  }
  void trim(snapid_t gone) {
    for (size_t i = 0; i < clones.size();) {
      auto& c = clones[i];
      if (!c.snaps.erase(gone) || !c.snaps.empty()) { ++i; continue; }
      if (i)
        for (size_t k = 0; k < clones[i - 1].shared.size(); ++k)
          if (k >= c.shared.size() || !c.shared[k]) clones[i - 1].shared[k] = false;
      clones.erase(clones.begin() + i);
    }
  }
  int64_t bytes() const {
    int64_t n = size;
    for (auto& c : clones) n += std::count(c.shared.begin(), c.shared.end(), false);
    return n;
  }
  bool same_overlaps(const SnapSet& ss) const {
    if (ss.clones.size() != clones.size()) return false;
    for (auto& c : clones) {
      const auto ov = ss.clone_overlap.find(c.id);
      if (ov == ss.clone_overlap.end()) return false;
      std::vector<bool> theirs(c.shared.size(), false);
      for (auto i = ov->second.begin(); i != ov->second.end(); ++i) {
        if (i.get_start() + i.get_len() > theirs.size()) return false;
        std::fill_n(theirs.begin() + i.get_start(), i.get_len(), true);
      }
      if (theirs != c.shared) return false;
    }
    return true;
  }
};

// The PG's statistics against what the store has, and Ceph's rule for the bytes: random writes, deletes, rollbacks,
// snapshots and trims, while a scrub counts, too.
TEST_F(OpTest, StatsMatchModel) {
  run([&]() -> rt::Task<void> {
    co_await make_pg();
    const coll_t coll(spg_t(pg_t(0, 1)));
    auto name = [](int i) { return "o" + std::to_string(i); };
    auto head = [&](int i) { return hobject_t(object_t(name(i)), "", CEPH_NOSNAP, 0, 1, ""); };
    constexpr int kObjects = 6;
    auto count = [&](ObjectCount& n, int i) {
      const auto on = st->lookup(head(i));
      if (!on) return;
      const SnapSet ss = load_snapset(on);
      for (snapid_t s = 1; s < 400; ++s) {  // those that are there, not those it lists
        auto c = head(i);
        c.snap = s;
        if (const auto clone = st->lookup(c)) n.add(c, clone->size, false, SnapSet());
      }
      n.add(head(i), on->size, is_whiteout(on), ss);
    };
    std::mt19937 rng(146);
    auto rnd = [&](uint32_t n) { return uint32_t(rng() % n); };
    // What an overlap calls shared (rbd export-diff leaves it out) is the same data in the store.
    int64_t compared = 0;
    auto truly_shared = [&](int i) -> rt::Task<bool> {
      const auto on = st->lookup(head(i));
      const SnapSet ss = load_snapset(on);
      auto stored = [&](snapid_t s) -> rt::Task<std::string> {
        auto o = head(i);
        o.snap = s;
        ceph::bufferlist b;
        EXPECT_GE(co_await st->read(o, 0, 20000, &b), 0);
        co_return b.to_str();
      };
      if (ss.clones.empty()) co_return true;
      std::string clone = co_await stored(ss.clones[0]);
      for (size_t k = 0; k < ss.clones.size(); ++k) {
        const std::string next = co_await stored(k + 1 < ss.clones.size() ? ss.clones[k + 1] : snapid_t(CEPH_NOSNAP));
        const auto& ov = ss.clone_overlap.at(ss.clones[k]);
        for (auto r = ov.begin(); r != ov.end(); ++r) {
          const size_t off = r.get_start(), len = r.get_len();
          if (off + len > std::min(clone.size(), next.size()) || clone.compare(off, len, next, off, len) != 0)
            co_return false;
          compared += len;
        }
        clone = next;
      }
      co_return true;
    };
    int written = 0;
    auto some = [&](size_t len) {  // different with each write, and at each place
      std::string s(len, 0);
      ++written;
      for (size_t k = 0; k < len; ++k) s[k] = char(1 + (written * 31 + k * k / 7) % 251);
      return data(s);
    };
    std::vector<CephObject> model(kObjects);
    int rollbacks = 0, far = 0, after_one = 0;  // far: past two clones and more
    object_stat_sum_t stats, old;  // old: without the mark, so of heads only
    ObjectCount scrub;
    int scrubbed = 0, clones_seen = 0, whiteouts_seen = 0, scrubs = 0;
    std::vector<snapid_t> snaps;  // newest first
    snapid_t last = 0;
    for (int step = 0; step < 3000; ++step) {
      const int i = rnd(kObjects);
      object_stat_sum_t d;
      if (const uint32_t what = rnd(20); what == 0 && last < 390) {
        snaps.insert(snaps.begin(), ++last);
      } else if (what == 1 && snaps.size() > rnd(8)) {  // trimmed, on every object: some 4 stay
        const auto at = snaps.begin() + rnd(snaps.size());
        const snapid_t gone = *at;
        snaps.erase(at);
        for (int k = 0; k < kObjects; ++k) {
          const auto on = st->lookup(head(k));
          SnapSet ss = load_snapset(on);
          std::vector<snapid_t> removed;
          const int64_t n = ss.clones.size(), bytes = clone_bytes(ss);
          model[k].trim(gone);
          if (!on || !trim_clones(ss, [&](snapid_t s) { return s == gone; }, &removed)) continue;
          ObjectStore::Transaction t;
          for (auto s : removed) {
            auto c = head(k);
            c.snap = s;
            t.remove(coll, ghobject_t(c));
          }
          PG::WriteInfo w = before_write(on);
          w.exists = w.existed;
          w.new_size = w.old_size;
          w.stored = w.whiteout && !ss.clones.empty();
          w.clones = int64_t(ss.clones.size()) - n;
          w.clone_bytes = clone_bytes(ss) - bytes;
          if (w.whiteout && !w.stored) {
            t.remove(coll, ghobject_t(head(k)));
          } else {
            ceph::bufferlist bl;
            ss.encode(bl);
            t.setattr(coll, ghobject_t(head(k)), kSnapsetAttr, bl);
          }
          co_await commit(std::move(t));
          stats.add(w.stats());
          old.add(never_counted(w.stats(false), old));
          scrub.written(head(k), w.stats());
        }
      } else {
        auto x = msg(name(i));
        OpCtx& c = *x->ctx;
        CephObject& m = model[i];
        m.begin();
        const bool existed = c.exists;
        const snapid_t seen = c.snapset.seq;
        bool rolled = false;
        for (int ops = 1 + rnd(4); ops > 0; --ops) {
          after_one += rolled;
          const uint32_t at = rnd(9000), len = rnd(5000);
          switch (rnd(7)) {
            case 0: c.remove(); m.truncate(0); break;
            case 1: c.write_full(some(at)); m.write_full(at); break;
            case 2: if (c.exists) { c.truncate(at); m.truncate(at); } break;
            case 3:
              if (!snaps.empty()) {
                const snapid_t s = snaps[rnd(snaps.size())];
                snapid_t to;
                if (resolve_snap(c.snapset, existed, s, &to) < 0) m.truncate(0);
                else if (to != CEPH_NOSNAP) {
                  far += m.clones.size() > 2 && m.clones[m.clones.size() - 3].id >= to;
                  m.rollback(to);
                  ++rollbacks;
                  rolled = true;
                }
                c.rollback(s);
              }
              break;
            case 4: c.create(false); break;
            default: c.write(at, some(len)); m.write(at, len);
          }
        }
        if (!c.writes) continue;
        m.end(existed, last, snaps, seen);
        c.finish_snaps(SnapContext(last, snaps));
        c.finish_info();
        d = x->wi.stats();
        co_await commit(std::move(x->t));
        stats.add(d);
        old.add(never_counted(x->wi.stats(false), old));
        scrub.written(head(i), d);
      }
      ObjectCount all;
      for (int k = 0; k < kObjects; ++k) count(all, k);
      EXPECT_TRUE(all.matches(stats)) << "step " << step << ": " << all.text(stats);
      int64_t bytes = 0, heads = 0;
      for (int k = 0; k < kObjects; ++k) {
        bytes += model[k].bytes();
        heads += model[k].size;
        EXPECT_TRUE(model[k].same_overlaps(load_snapset(st->lookup(head(k))))) << "step " << step << ", " << name(k);
        EXPECT_TRUE(co_await truly_shared(k)) << "step " << step << ", " << name(k);
      }
      EXPECT_EQ(stats.num_bytes, bytes) << "step " << step;
      if (!all.matches(stats) || HasFailure()) co_return;
      clones_seen += stats.num_object_clones > 0;
      whiteouts_seen += stats.num_whiteouts > 0;
      const int64_t visible = stats.num_objects - stats.num_object_clones - stats.num_whiteouts;
      // What clients see, to the byte: nothing grows, and nothing goes missing.
      EXPECT_EQ(old.num_objects, visible) << "step " << step;
      EXPECT_EQ(old.num_bytes, heads) << "step " << step;
      EXPECT_TRUE(old.num_object_clones == 0 && old.num_whiteouts == 0) << "step " << step;
      if (rnd(4) == 0) {  // the scrub's next chunk
        count(scrub, scrubbed++);
        scrub.to = head(scrubbed - 1).get_max_object_boundary();
        if (scrubbed == kObjects) {
          EXPECT_TRUE(scrub.matches(stats)) << "step " << step << ": " << scrub.text(stats);
          scrub = ObjectCount();
          scrubbed = 0;
          ++scrubs;
        }
      }
    }
    EXPECT_GT(clones_seen, 1000);
    EXPECT_GT(whiteouts_seen, 100);
    EXPECT_GT(scrubs, 50);
    EXPECT_GT(rollbacks, 100);
    EXPECT_GT(far, 20);
    EXPECT_GT(after_one, 100);
    EXPECT_GT(compared, 10000000);
  });
}

// A damaged SnapSet in one copy must not end the scrub.
TEST(SnapsetOf, NoneOrDamaged) {
  std::map<std::string, ceph::bufferlist> attrs;
  EXPECT_TRUE(snapset_of(attrs).clones.empty());
  SnapSet ss;
  ss.clones = {3};
  ss.clone_size[3] = 10;
  ss.clone_snaps[3] = {3};
  ss.clone_overlap[3];
  ss.encode(attrs[kSnapsetAttr]);
  EXPECT_EQ(clone_bytes(snapset_of(attrs)), 10);
  ceph::bufferlist part;
  part.substr_of(attrs[kSnapsetAttr], 0, attrs[kSnapsetAttr].length() - 3);
  attrs[kSnapsetAttr] = part;
  EXPECT_TRUE(snapset_of(attrs).clones.empty());
}

// An ack for a notify, sent to another object (in a pool the client may
// read, say), completed it with any reply.
TEST_F(OpTest, NotifyAckThroughAnotherObject) {
  run([&]() -> rt::Task<void> {
    net::Msgr2Server srv(g_ctx.get(), nullptr, entity_name_t::OSD(0), entity_addrvec_t(),
                         [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
    // A connection, and the other end of its socket.
    auto conn = [&](int* peer) {
      int fd[2];
      EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
      *peer = fd[1];
      return std::make_shared<net::Msgr2Conn>(srv, fd[0], addr("10.1.2.3"));
    };
    auto got = [](int fd) {  // bytes that arrived
      char b[65536];
      return std::max<ssize_t>(0, ::recv(fd, b, sizeof b, 0));
    };
    int watcher_fd, notifier_fd;
    auto watcher = conn(&watcher_fd), notifier = conn(&notifier_fd);
    const auto w = entity_name_t::CLIENT(1), n = entity_name_t::CLIENT(2);
    WatchRegistry reg([](double, std::function<void()>) {});  // no notify times out

    auto watch_msg = msg("a");
    watch_msg->ctx->watch_connects.push_back({11, 30, true});
    reg.apply(*watch_msg->ctx, w, watcher, true);
    auto notify_msg = msg("a");
    notify_msg->ctx->notifies.push_back({77, 5, 30, data("hello")});
    reg.apply(*notify_msg->ctx, n, notifier, true);
    co_await rt::Reactor::current().yield();  // what this round sent is on the sockets
    EXPECT_GT(got(watcher_fd), 0);
    EXPECT_EQ(got(notifier_fd), 0);

    auto ack = [&](const std::string& name, int64_t pool, std::optional<uint64_t> cookie) {
      auto x = msg(name, pool);
      x->ctx->notify_acks.push_back({5, cookie, data("forged")});
      reg.apply(*x->ctx, w, watcher, true);
    };
    auto done = [&] { return got(notifier_fd) > 0; };  // the notify is complete
    ack("b", 1, 11);
    co_await rt::Reactor::current().yield();
    EXPECT_FALSE(done());
    ack("b", 1, std::nullopt);
    co_await rt::Reactor::current().yield();
    EXPECT_FALSE(done());
    ack("a", 2, 11);  // the same name in another pool
    co_await rt::Reactor::current().yield();
    EXPECT_FALSE(done());
    ack("a", 1, 11);
    co_await rt::Reactor::current().yield();
    EXPECT_TRUE(done());
    ::close(watcher_fd);
    ::close(notifier_fd);
  });
}

// What a message with a watch op does to the timeout of the watch that is there,
// when it takes effect late: nothing, if a newer connection has the watch, or if
// its own had closed before it was answered. Each case has an object of its own.
TEST_F(OpTest, LateMessagesAndTheWatchsTimeout) {
  run([&]() -> rt::Task<void> {
    net::Msgr2Server srv(g_ctx.get(), nullptr, entity_name_t::OSD(0), entity_addrvec_t(),
                         [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
    auto conn = [&] {
      int fd[2];
      EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
      ::close(fd[1]);
      return std::make_shared<net::Msgr2Conn>(srv, fd[0], addr("10.1.2.3"));
    };
    const entity_name_t me = entity_name_t::CLIENT(5);
    WatchRegistry reg([](double, std::function<void()>) {});
    enum { kOlder, kSame, kNewer };
    const int watch_op = CEPH_OSD_WATCH_OP_WATCH, ping = CEPH_OSD_WATCH_OP_PING;
    struct Case {
      std::string name;
      int on;               // the message's connection, compared with the watch's
      bool closed, answered;  // that one: when the message takes effect, and before
      int op;
      size_t left;  // watches, once the first timeout is over
      std::shared_ptr<net::Msgr2Conn> c = nullptr;
    } cases[] = {
        {"older, open", kOlder, false, true, watch_op, 0},
        {"older, closed", kOlder, true, false, watch_op, 0},
        {"older, closed after the answer", kOlder, true, true, watch_op, 0},
        {"older, ping", kOlder, false, true, ping, 0},
        {"newer, closed", kNewer, true, false, watch_op, 0},
        {"same, closed", kSame, true, false, watch_op, 0},
        {"same, closed, ping", kSame, true, false, ping, 0},
        // The client knows that it has the watch: it is there for its timeout.
        {"newer, closed after the answer", kNewer, true, true, watch_op, 1},
        {"newer, open", kNewer, false, true, watch_op, 1},
        {"same, open, ping", kSame, false, true, ping, 1},
        {"same, closed after the answer, ping", kSame, true, true, ping, 1},
    };
    auto obj = [](const Case& x) { return hobject_t(object_t(x.name), "", CEPH_NOSNAP, 0, 1, ""); };
    std::vector<std::shared_ptr<net::Msgr2Conn>> keep;
    for (auto& x : cases) {
      auto before = conn(), has = conn(), after = conn();
      reg.connect(obj(x), me, {11, 1, true}, has);
      x.c = x.on == kOlder ? before : x.on == kSame ? has : after;
      keep.insert(keep.end(), {before, has, after});
    }
    co_await reactor->sleep_for(std::chrono::milliseconds(700));
    for (auto& x : cases) {
      auto m = msg(x.name, 1, x.c);
      m->m->ops.push_back(watch(x.op));
      m->m->ops[0].op.watch.cookie = 11;
      if (x.op == watch_op) m->ctx->watch_connects.push_back({11, 1, true});
      if (x.closed) x.c->close();
      reg.apply(*m->ctx, me, x.c, x.answered);
    }
    co_await reactor->sleep_for(std::chrono::milliseconds(600));
    reg.sweep();
    for (auto& x : cases) {
      obj_list_watch_response_t l;
      reg.list(obj(x), &l);
      EXPECT_EQ(l.entries.size(), x.left) << x.name;
    }
    // One that closed after the answer can come back.
    ceph_osd_op back{};
    back.watch.cookie = 11;
    back.watch.op = CEPH_OSD_WATCH_OP_RECONNECT;
    EXPECT_EQ(reg.check(obj(cases[7]), me, back), 0);
    back.watch.op = ping;
    EXPECT_EQ(reg.check(obj(cases[7]), me, back), -ETIMEDOUT);
    // It had no watch before, and one that is in the log.
    for (bool answered : {false, true}) {
      auto c = conn();
      auto m = msg("new" + std::to_string(answered), 1, c);
      m->m->ops.push_back(watch(watch_op));
      m->ctx->watch_connects.push_back({11, 1, true});
      c->close();
      reg.apply(*m->ctx, me, c, answered);
      EXPECT_EQ(reg.address_of(m->ctx->oid, me).has_value(), answered);
      auto l = msg("logged" + std::to_string(answered), 1, c);
      l->m->get_header().src = me;
      l->m->ops.push_back(watch(watch_op));
      reg.apply_logged(*l->m, l->ctx->oid, 30, c, answered);
      EXPECT_EQ(reg.address_of(l->ctx->oid, me).has_value(), answered);
    }
  });
}

// Locks stored by older builds, with the client's socket address: 10.1.2.3:4000N/0.
TEST_F(OpTest, LocksOfAnOlderBuild) {
  run([&]() -> rt::Task<void> {
    net::Msgr2Server srv(g_ctx.get(), nullptr, entity_name_t::OSD(0), entity_addrvec_t(),
                         [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
    auto conn = [&](const char* own_addr) {
      int fd[2];
      EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
      ::close(fd[1]);
      auto c = std::make_shared<net::Msgr2Conn>(srv, fd[0], addr("10.1.2.3"));
      entity_addr_t own;
      if (*own_addr) own.parse(own_addr);
      net::Msgr2ConnTest::set_ident(*c, entity_addrvec_t(own));
      return c;
    };
    ClassHost h(g_ctx.get(), NVOSD_CLASS_DIR, {});
    entity_name_t me = entity_name_t::CLIENT(5), other = entity_name_t::CLIENT(6), third = entity_name_t::CLIENT(7);
    auto locker = [](const char* a, const char* d) {
      entity_addr_t x;
      x.parse(a);
      x.set_type(entity_addr_t::TYPE_LEGACY);
      return locker_info_t(utime_t(7000000000, 0), x, d);
    };
    // A shared lock with four lockers, two of them one client's, and a lock
    // with one; and an attribute that is no lock.
    auto store_old = [&](std::string name) -> rt::Task<void> {
      lock_info_t l;
      l.lock_type = ClsLockType::SHARED;
      l.tag = "t";
      l.lockers[locker_id_t(me, "c")] = locker("10.1.2.3:40001/0", "d1");
      l.lockers[locker_id_t(me, "c2")] = locker("10.1.2.3:40002/0", "d2");
      l.lockers[locker_id_t(other, "c")] = locker("10.1.2.4:40003/0", "d3");
      l.lockers[locker_id_t(third, "c")] = locker("10.1.2.5:0/99", "d4");  // since the upgrade
      lock_info_t one = l;
      one.lock_type = ClsLockType::EXCLUSIVE;
      one.lockers = {{locker_id_t(me, "x"), locker("[2001:db8::1]:40001/0", "d5")}};
      co_await apply(name, {}, [&](OpCtx& ctx) {
        ceph::bufferlist b, b1;
        encode(l, b, CEPH_FEATURES_ALL);
        encode(one, b1, CEPH_FEATURES_ALL);
        ctx.setattr(user_attr("lock.l"), b);
        ctx.setattr(user_attr("lock.one"), b1);
        ctx.setattr(user_attr("lock.no"), data("xx"));
        ctx.setattr(user_attr("l"), b);
      });
    };
    auto call = [&](Msg& x, const std::string& method, const auto& op, ceph::bufferlist* out) {
      ceph::bufferlist in;
      encode(op, in);
      bool wr;
      return h.call(*x.ctx, "lock", method, in, out, &wr);
    };
    auto from = [&](std::string name, entity_name_t who, const char* own) {
      auto x = msg(name, 1, *own == '-' ? nullptr : conn(own));
      x->m->get_header().src = who;
      return x;
    };
    // What get_info shows, as do_ops answers it; watcher: its client's own address.
    using Shown = std::map<std::string, std::string>;
    auto info = [&](std::string name, const char* lock, std::map<entity_name_t, const char*> watchers = {}) {
      auto x = from(name, third, "v2:10.1.2.5:0/99");
      cls_lock_get_info_op op;
      op.name = lock;
      ceph::bufferlist out;
      EXPECT_EQ(call(*x, "get_info", op, &out), 0);
      cls_lock_fix_addrs(&out, [&](const entity_name_t& who) -> std::optional<entity_addr_t> {
        auto it = watchers.find(who);
        if (it == watchers.end()) return std::nullopt;
        entity_addr_t a;
        a.parse(it->second);
        return a;
      });
      cls_lock_get_info_reply r;
      auto p = out.cbegin();
      decode(r, p);
      EXPECT_EQ(r.tag, "t");
      Shown s;
      for (auto& [id, l] : r.lockers) {
        EXPECT_EQ(l.addr.get_type(), unsigned(entity_addr_t::TYPE_LEGACY));
        EXPECT_EQ(l.expiration, utime_t(7000000000, 0));
        // (is_blank_ip() is what librbd's GetLockerRequest asks: EBUSY then.)
        s[l.description] = l.addr.is_blank_ip() ? "blank" : l.addr.get_legacy_str();
      }
      return s;
    };
    const Shown untouched{{"d1", "blank"}, {"d2", "blank"}, {"d3", "blank"}, {"d4", "10.1.2.5:0/99"}};
    const Shown mine{{"d1", "10.1.2.3:0/77"}, {"d2", "10.1.2.3:0/77"}, {"d3", "blank"}, {"d4", "10.1.2.5:0/99"}};
    co_await make_pg();

    // Nobody watches. Then each owner does, or one, without a change to the lock.
    co_await store_old("a");
    EXPECT_EQ(info("a", "l"), untouched);
    EXPECT_EQ(info("a", "one"), (Shown{{"d5", "blank"}}));
    EXPECT_EQ(info("a", "l", {{me, "v2:10.1.2.3:0/77"}}), mine);
    EXPECT_EQ(info("a", "l"), untouched);

    // A watch of one client is registered: its lockers are rewritten, in the
    // message's transaction, and stay right when the watch is gone (it times
    // out, or the primary restarts: watches are in memory only).
    {
      auto x = from("a", me, "v2:10.1.2.3:0/77");
      ClsObject co = cls_object_now(*x->ctx);
      EXPECT_TRUE(cls_lock_own_addr(co));
      EXPECT_TRUE(x->ctx->writes);
      EXPECT_EQ(info("a", "l"), untouched);  // not before it is committed
      x->ctx->finish_snaps(SnapContext());
      co_await commit(std::move(x->t));
    }
    EXPECT_EQ(info("a", "l"), mine);
    EXPECT_EQ(info("a", "one"), (Shown{{"d5", "10.1.2.3:0/77"}}));
    {  // no lock, though it looks like one
      auto x = from("a", me, "v2:10.1.2.3:0/77");
      EXPECT_EQ(x->ctx->getattr(user_attr("lock.no"))->to_str(), "xx");
      lock_info_t l;
      auto bl = *x->ctx->getattr(user_attr("l"));
      auto p = bl.cbegin();
      decode(l, p);
      EXPECT_EQ(l.lockers.begin()->second.addr.get_port(), 40001);
      // Again: nothing left to do, so the watch writes nothing.
      ClsObject co = cls_object_now(*x->ctx);
      EXPECT_FALSE(cls_lock_own_addr(co));
      EXPECT_FALSE(x->ctx->writes);
    }
    {  // The second owner comes later.
      auto x = from("a", other, "v2:10.1.2.4:0/88");
      ClsObject co = cls_object_now(*x->ctx);
      EXPECT_TRUE(cls_lock_own_addr(co));
      co_await commit(std::move(x->t));
    }
    auto both = mine;
    both["d3"] = "10.1.2.4:0/88";
    EXPECT_EQ(info("a", "l"), both);

    // set_cookie keeps the stored address: it is rewritten in the same message.
    co_await store_old("b");
    {
      auto x = from("b", me, "v2:10.1.2.3:0/77");
      cls_lock_set_cookie_op op;
      op.name = "l";
      op.type = ClsLockType::SHARED;
      op.cookie = "c";
      op.new_cookie = "new";
      op.tag = "t";
      ceph::bufferlist out;
      EXPECT_EQ(call(*x, "set_cookie", op, &out), 0);
      ClsObject co = cls_object_now(*x->ctx);
      EXPECT_TRUE(cls_lock_own_addr(co));
      auto bl = *x->ctx->getattr(user_attr("lock.l"));
      lock_info_t l;
      auto p = bl.cbegin();
      decode(l, p);
      EXPECT_TRUE(l.lockers.count(locker_id_t(me, "new")) && !l.lockers.count(locker_id_t(me, "c")));
      co_await commit(std::move(x->t));
    }
    EXPECT_EQ(info("b", "l"), mine);

    // An attribute that may not be written (over a limit set since): the lock
    // stays, still without an address, and the message goes on.
    co_await store_old("c");
    {
      g_ctx->_conf.set_val_or_die("osd_max_attr_size", "10");
      auto x = from("c", me, "v2:10.1.2.3:0/77");
      int refused = 0;
      ClsObject co = cls_object_now(*x->ctx, &refused);
      cls_lock_own_addr(co);
      EXPECT_LT(refused, 0);
      EXPECT_FALSE(x->ctx->writes);
      g_ctx->_conf.set_val_or_die("osd_max_attr_size", "0");
      EXPECT_EQ(info("c", "l"), untouched);
    }

    // Clients that cannot say an address, and an object that is not there.
    for (const char* own : {"-", "", "v2:10.1.2.3:50000/0"}) {
      auto x = from("c", me, own);
      ClsObject co = cls_object_now(*x->ctx);
      EXPECT_FALSE(cls_lock_own_addr(co)) << own;
      EXPECT_FALSE(x->ctx->writes);
    }
    auto x = from("none", me, "v2:10.1.2.3:0/77");
    ClsObject co = cls_object_now(*x->ctx);
    EXPECT_FALSE(cls_lock_own_addr(co));
    EXPECT_FALSE(x->ctx->exists || x->ctx->writes);
    co_return;
  });
}

// A lock has its owner's own address, also when it renews it on another
// connection. Locks of older builds have the socket's.
TEST_F(OpTest, LockHasTheClientsOwnAddress) {
  run([&]() -> rt::Task<void> {
    net::Msgr2Server srv(g_ctx.get(), nullptr, entity_name_t::OSD(0), entity_addrvec_t(),
                         [](std::shared_ptr<net::Msgr2Conn>, ceph::ref_t<Message>) {});
    auto conn = [&](int port) {
      int fd[2];
      EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fd), 0);
      ::close(fd[1]);
      auto socket = addr("10.1.2.3");
      socket.set_port(port);
      auto c = std::make_shared<net::Msgr2Conn>(srv, fd[0], socket);
      entity_addr_t own;
      own.parse("v2:10.1.2.3:0/77");
      net::Msgr2ConnTest::set_ident(*c, entity_addrvec_t(own));
      return c;
    };
    const auto me = entity_name_t::CLIENT(5);
    ClassHost h(g_ctx.get(), NVOSD_CLASS_DIR, {});
    // The plugin's lock class, and the built-in one, as do_ops calls them.
    auto call = [&](bool plugin, Msg& x, const std::string& method, ceph::bufferlist in, ceph::bufferlist* out) {
      x.m->get_header().src = me;
      bool wr;
      if (plugin) return h.call(*x.ctx, "lock", method, in, out, &wr);
      ClsObject co;
      co.exists = x.ctx->exists;
      co.client = me;
      co.client_addr = x.ctx->conn->peer_ident_addr();
      co.getxattr = [&](const std::string& n) { return x.ctx->getattr(user_attr(n)); };
      co.setxattr = [&](const std::string& n, ceph::bufferlist v) { x.ctx->setattr(user_attr(n), std::move(v)); };
      return cls_lock_call(method, in, out, co);
    };
    auto shown = [](ceph::bufferlist out) {
      cls_lock_get_info_reply r;
      auto p = out.cbegin();
      decode(r, p);
      EXPECT_EQ(r.lockers.size(), 1u);
      return r.lockers.empty() ? "" : r.lockers.begin()->second.addr.get_legacy_str();
    };
    co_await make_pg();
    for (bool plugin : {true, false}) {
      const std::string name = plugin ? "plugin" : "built-in";
      for (int port : {40001, 40002}) {
        auto x = msg(name, 1, conn(port));
        cls_lock_lock_op op;
        op.name = "l";
        op.type = ClsLockType::EXCLUSIVE;
        op.cookie = "c";
        op.flags = LOCK_FLAG_MAY_RENEW;
        ceph::bufferlist in, out;
        encode(op, in);
        EXPECT_EQ(call(plugin, *x, "lock", in, &out), 0) << name;
        x->ctx->finish_snaps(SnapContext());
        co_await commit(std::move(x->t));
        auto y = msg(name, 1, conn(port));
        cls_lock_get_info_op info;
        info.name = "l";
        ceph::bufferlist in2, out2;
        encode(info, in2);
        EXPECT_EQ(call(plugin, *y, "get_info", in2, &out2), 0) << name;
        EXPECT_EQ(shown(out2), "10.1.2.3:0/77") << name;
      }
    }
    // get_info's reply for a locker with this address, if its client watches
    // the object at 10.1.2.3:0/77, or does not.
    auto fixed = [&](const char* stored, bool watches) {
      cls_lock_get_info_reply r;
      entity_addr_t a;
      a.parse(stored);
      a.set_type(entity_addr_t::TYPE_LEGACY);
      r.lockers[locker_id_t(const_cast<entity_name_t&>(me), "c")] = locker_info_t(utime_t(), a, "d");
      r.lock_type = ClsLockType::EXCLUSIVE;
      r.tag = "t";
      ceph::bufferlist out;
      encode(r, out, CEPH_FEATURES_ALL);
      cls_lock_fix_addrs(&out, [&](const entity_name_t& who) -> std::optional<entity_addr_t> {
        EXPECT_EQ(who, me);
        if (!watches) return std::nullopt;
        entity_addr_t own;
        own.parse("v2:10.1.2.3:0/77");
        return own;
      });
      cls_lock_get_info_reply after;
      auto p = out.cbegin();
      decode(after, p);
      EXPECT_EQ(after.tag, "t");
      EXPECT_EQ(after.lock_type, ClsLockType::EXCLUSIVE);
      EXPECT_EQ(after.lockers.begin()->first.cookie, "c");
      EXPECT_EQ(after.lockers.begin()->second.description, "d");
      EXPECT_EQ(after.lockers.begin()->second.addr.get_type(), unsigned(entity_addr_t::TYPE_LEGACY));
      return shown(out);
    };
    EXPECT_EQ(fixed("10.1.2.3:40001/0", true), "10.1.2.3:0/77");
    EXPECT_EQ(fixed("10.1.2.3:40001/0", false), entity_addr_t().get_legacy_str());  // blank
    EXPECT_EQ(fixed("10.9.9.9:0/5", true), "10.9.9.9:0/5");  // as Ceph stores it: stays
    EXPECT_EQ(fixed("10.9.9.9:6800/5", true), "10.9.9.9:6800/5");
    ceph::bufferlist none, junk = data("xx");
    auto nobody = [](const entity_name_t&) { return std::optional<entity_addr_t>(); };
    cls_lock_fix_addrs(&none, nobody);
    cls_lock_fix_addrs(&junk, nobody);
    EXPECT_EQ(none.length(), 0u);
    EXPECT_EQ(junk.to_str(), "xx");
    co_return;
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
