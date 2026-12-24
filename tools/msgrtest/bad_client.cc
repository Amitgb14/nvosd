// nvosd-bad-client: sends an OSD what no Ceph client would, and checks that
// it is refused and that the OSD goes on. For scripts/caps-check.sh and
// scripts/fence-check.sh.
//
// Usage: nvosd-bad-client [-c conf -k keyring -n client.NAME] --pool POOL [--test NAME]
//   --test  one of: ack pgmeta cut gid clone resend (default: all, with a key that
//           has rwx on POOL), held (with a key without osd caps),
//           fence (blocklists addresses in 127.0.0.8/29 for a moment), pass
//           (what goes past a write held for a scrub: prints "ready", waits
//           for a line until the PG's scrub holds writes, and prints "go" when
//           the scrub may go on), late (watches whose write commits only after
//           the client has watched again on a new connection: prints "ready",
//           waits for a line until a replica is stalled, and prints "go" when
//           it may go on)
// Prints a line per check; exit status 1 if one failed.
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <string>
#include <vector>

#include "common/Cond.h"
#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
#include "mon/MonClient.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"

using namespace std::chrono_literals;

namespace {
struct Inbox : Dispatcher {
  std::mutex m;
  std::condition_variable cv;
  std::vector<ceph::ref_t<Message>> got;
  explicit Inbox(CephContext* cct) : Dispatcher(cct) {}
  bool ms_dispatch(Message* msg) override {
    if (msg->get_type() != CEPH_MSG_OSD_OPREPLY && msg->get_type() != CEPH_MSG_WATCH_NOTIFY) return false;
    {
      std::lock_guard l(m);
      got.emplace_back(msg, false);
    }
    cv.notify_all();
    return true;
  }
  bool ms_handle_reset(Connection*) override { return false; }
  void ms_handle_remote_reset(Connection*) override {}
  bool ms_handle_refused(Connection*) override { return false; }
  // The first message f takes, now or within the time.
  template <typename F>
  ceph::ref_t<Message> wait(F f, std::chrono::milliseconds limit) {
    std::unique_lock l(m);
    ceph::ref_t<Message> r;
    cv.wait_for(l, limit, [&] {
      for (auto& x : got)
        if (f(*x)) r = x;
      return bool(r);
    });
    return r;
  }
};

OSDOp op(int code) {
  OSDOp o;
  o.op.op = code;
  return o;
}

struct BadClient {
  CephContext* cct;
  MonClient& monc;
  Messenger& msgr;
  Inbox& in;
  OSDMap map;
  int64_t pool = -1;
  int osd = -1;  // whose PGs we use
  ceph_tid_t tid = 0;
  bool failed = false;

  BadClient(CephContext* c, MonClient& mc, Messenger& ms, Inbox& i) : cct(c), monc(mc), msgr(ms), in(i) {}

  void result(bool ok, const std::string& what) {
    std::cout << (ok ? "ok   " : "FAIL ") << what << std::endl;
    failed |= !ok;
  }
  hobject_t object(const std::string& name) {
    pg_t pg;
    map.object_locator_to_pg(object_t(name), object_locator_t(pool), pg);
    return hobject_t(object_t(name), "", CEPH_NOSNAP, pg.ps(), pool, "");
  }
  pg_t pg_of(uint32_t hash) { return map.raw_pg_to_pg(pg_t(hash, pool)); }
  // A name in a PG of our OSD; in one PG for all prefixes, and so on one core.
  std::string name(const std::string& prefix) {
    for (int i = 0;; ++i) {
      std::string n = prefix + std::to_string(i);
      if (pg_of(object(n).get_hash()) == pg_of(0)) return n;
    }
  }
  ceph::ref_t<MOSDOp> msg(const hobject_t& o, pg_t pg, std::vector<OSDOp> ops, epoch_t e = 0,
                           int flags = 0) {
    spg_t s(pg);
    auto m = ceph::make_message<MOSDOp>(0, ++tid, o, s, e ? e : map.get_epoch(), flags,
                                        CEPH_FEATURES_ALL);
    m->ops = std::move(ops);
    return m;
  }
  ConnectionRef con(Messenger& ms) { return ms.connect_to_osd(map.get_addrs(osd)); }
  // Its result, or 1 if no answer came.
  int ask(ceph::ref_t<MOSDOp> m, std::chrono::milliseconds limit = 5s) {
    con(msgr)->send_message2(m);
    return answer(m->get_tid(), limit);
  }
  int answer(ceph_tid_t t, std::chrono::milliseconds limit) {
    auto r = in.wait([&](Message& x) { return x.get_type() == CEPH_MSG_OSD_OPREPLY && x.get_tid() == t; }, limit);
    return r ? static_cast<MOSDOpReply&>(*r).get_result() : 1;
  }
  // What a read gives, or its error.
  std::string read(ceph::ref_t<MOSDOp> m) {
    const ceph_tid_t t = m->get_tid();
    if (int r = ask(m); r < 0 || r == 1) return "error " + std::to_string(r);
    auto rep = in.wait([&](Message& x) { return x.get_type() == CEPH_MSG_OSD_OPREPLY && x.get_tid() == t; }, 0ms);
    std::vector<OSDOp> ops;
    static_cast<MOSDOpReply&>(*rep).claim_ops(ops);
    return ops.empty() ? "no data" : ops[0].outdata.to_str();
  }
  int on(const std::string& n, std::vector<OSDOp> ops) {
    auto o = object(n);
    return ask(msg(o, pg_of(o.get_hash()), std::move(ops)));
  }
  // Before a messenger of our own goes: what it received holds its connections,
  // which must go before it does.
  void forget() {
    std::lock_guard l(in.m);
    in.got.clear();
  }
  bool serves() { return on(name("bad"), {op(CEPH_OSD_OP_CREATE)}) == 0; }

  // A notify answered through another object.
  void test_ack() {
    const std::string a = name("bada"), b = name("badb");
    result(on(a, {op(CEPH_OSD_OP_CREATE)}) == 0 && on(b, {op(CEPH_OSD_OP_CREATE)}) == 0, "ack: setup");
    auto w = op(CEPH_OSD_OP_WATCH);
    w.op.watch.op = CEPH_OSD_WATCH_OP_WATCH;
    w.op.watch.cookie = 11;
    auto n = op(CEPH_OSD_OP_NOTIFY);
    n.op.notify.cookie = 77;
    ceph::encode(uint32_t(1), n.indata);
    ceph::encode(uint32_t(10), n.indata);
    ceph::encode(ceph::bufferlist(), n.indata);
    if (on(a, {w}) != 0 || on(a, {n}) != 0) return result(false, "ack: watch and notify");
    auto event = [&](int code, std::chrono::milliseconds limit) {
      return in.wait([&](Message& x) {
        return x.get_type() == CEPH_MSG_WATCH_NOTIFY && static_cast<MWatchNotify&>(x).opcode == code;
      }, limit);
    };
    auto e = event(CEPH_WATCH_EVENT_NOTIFY, 5s);
    if (!e) return result(false, "ack: no notify came");
    auto k = op(CEPH_OSD_OP_NOTIFY_ACK);
    ceph::encode(static_cast<MWatchNotify&>(*e).notify_id, k.indata);
    ceph::encode(uint64_t(11), k.indata);
    ceph::encode(ceph::bufferlist(), k.indata);
    on(b, {k});
    result(!event(CEPH_WATCH_EVENT_NOTIFY_COMPLETE, 1s), "ack: not through another object");
    on(a, {k});
    result(bool(event(CEPH_WATCH_EVENT_NOTIFY_COMPLETE, 5s)), "ack: through its own object");
  }

  // Writes with a snap context that is not valid, with and without the
  // message's WRITE flag: they put the head over a clone.
  void test_clone() {
    const std::string n = name("badclone");
    auto send = [&](OSDOp x, snapid_t seq, std::vector<snapid_t> snaps, int flags) {
      auto o = object(n);
      auto m = msg(o, pg_of(o.get_hash()), {std::move(x)}, 0, flags);
      m->set_snap_seq(seq);
      m->set_snaps(snaps);
      return ask(m);
    };
    auto full = [](const std::string& s) {
      auto x = op(CEPH_OSD_OP_WRITEFULL);
      x.op.extent.length = s.size();
      x.indata.append(s);
      return x;
    };
    auto clone = [&] {  // what snapshot 5 has
      auto o = object(n);
      o.snap = 5;
      auto x = op(CEPH_OSD_OP_READ);
      x.op.extent.length = 100;
      return read(msg(o, pg_of(o.get_hash()), {x}));
    };
    on(n, {op(CEPH_OSD_OP_DELETE)});
    // The head is left empty: set_id wants it so.
    if (send(full("snapped"), 0, {}, CEPH_OSD_FLAG_WRITE) != 0 ||
        send(full(""), 5, {5}, CEPH_OSD_FLAG_WRITE) != 0 || clone() != "snapped")
      return result(false, "clone: setup");
    auto call = op(CEPH_OSD_OP_CALL);
    call.op.cls.class_len = 3;
    call.op.cls.method_len = 6;
    call.indata.append("rbdset_id");
    ceph::encode(std::string("abc"), call.indata);
    call.op.cls.indata_len = call.indata.length() - 9;
    for (int flags : {0, int(CEPH_OSD_FLAG_WRITE)}) {
      const std::string how = flags ? ", with the WRITE flag" : ", without the WRITE flag";
      int r = send(call, 5, {100}, flags);
      result(r == -EINVAL && clone() == "snapped", "clone: not overwritten by a class method" + how);
      r = send(full("newhead"), 5, {100}, flags);
      result(r == -EINVAL && clone() == "snapped", "clone: not overwritten by a write" + how);
    }
    result(send(call, 5, {5}, 0) == 0 && clone() == "snapped", "clone: a class method with a valid context works");
  }

  // One write sent twice, as after a lost reply: applied once.
  void test_resend() {
    for (int flags : {0, int(CEPH_OSD_FLAG_WRITE)}) {
      const std::string n = name("badtwice");
      on(n, {op(CEPH_OSD_OP_DELETE)});
      auto o = object(n);
      const ceph_tid_t t = ++tid;
      auto once = [&] {
        auto x = op(CEPH_OSD_OP_APPEND);
        x.op.extent.length = 4;
        x.indata.append("data");
        auto m = msg(o, pg_of(o.get_hash()), {x}, 0, flags);
        m->set_tid(t);
        const int r = ask(m);
        std::lock_guard l(in.m);
        in.got.clear();
        return r;
      };
      const bool ok = once() == 0 && once() == 0;
      auto x = op(CEPH_OSD_OP_READ);
      x.op.extent.length = 100;
      result(ok && read(msg(o, pg_of(o.get_hash()), {x})) == "data",
             std::string("resend: applied once, with") + (flags ? "" : "out") + " the WRITE flag");
    }
  }

  // The PG's own object, and objects of other PGs.
  void test_pgmeta() {
    const pg_t pg = pg_of(object(name("bad")).get_hash());
    const hobject_t meta(object_t(), "", CEPH_NOSNAP, pg.ps(), pool, "");
    auto keys = op(CEPH_OSD_OP_OMAPGETKEYS);
    ceph::encode(std::string(), keys.indata);
    ceph::encode(uint64_t(10), keys.indata);
    result(ask(msg(meta, pg, {keys})) == -EINVAL, "pgmeta: read of the PG log refused");
    auto list = op(CEPH_OSD_OP_PGNLS);
    list.op.pgls.count = 1;
    hobject_t().encode(list.indata);
    result(ask(msg(meta, pg, {list, keys})) == -EINVAL, "pgmeta: refused beside a listing");
    result(ask(msg(meta, pg, {list})) >= 0, "pgmeta: a listing works");
    auto o = object(name("bad"));
    o.set_hash(o.get_hash() + 1);
    result(ask(msg(o, pg, {op(CEPH_OSD_OP_CREATE)}), 1s) == 1, "pgmeta: op dropped, object not in the PG");
  }

  // A message cut off at any place.
  void test_cut() {
    auto o = object(name("bad"));
    auto whole = [&] {
      auto w = op(CEPH_OSD_OP_WRITEFULL);
      w.indata.append("data");
      w.op.extent.length = 4;
      auto m = msg(o, pg_of(o.get_hash()), {w});
      m->encode(CEPH_FEATURES_ALL, 0);
      return m;
    };
    const unsigned len = whole()->get_payload().length();
    int answered = 0;
    for (unsigned n = 1; n < len; ++n) {
      auto m = whole();
      ceph::bufferlist cut;
      cut.substr_of(m->get_payload(), 0, n);
      m->set_payload(cut);
      auto c = con(msgr);
      c->send_message2(m);
      answered += answer(m->get_tid(), 20ms) != 1;
      c->mark_down();
    }
    result(answered == 0 && serves(), "cut: " + std::to_string(len - 1) + " cut-off ops, and it still serves");
  }

  // A connection that claims to be another client than its ticket's.
  void test_gid() {
    auto as = [&](entity_name_t who) {
      std::unique_ptr<Messenger> ms(Messenger::create(cct, "async+posix", who, "bad", 0));
      ms->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));
      ms->set_auth_client(&monc);
      ms->add_dispatcher_tail(&in);
      ms->start();
      auto o = object(name("bad"));
      auto m = msg(o, pg_of(o.get_hash()), {op(CEPH_OSD_OP_CREATE)});
      con(*ms)->send_message2(m);
      const int r = answer(m->get_tid(), 1s);
      ms->shutdown();
      ms->wait();
      forget();
      return r;
    };
    const uint64_t gid = monc.get_global_id();
    result(as(entity_name_t::CLIENT(gid)) == 0, "gid: our own is taken");
    result(as(entity_name_t::CLIENT(gid + 1)) == 1, "gid: another client's is refused");
    result(as(entity_name_t::MGR(gid)) == 1, "gid: a client is not a manager");
  }

  // A client that gives this address as its own.
  std::unique_ptr<Messenger> at(const std::string& address, bool lies = false, bool ask = true) {
    entity_addr_t a;
    a.parse(address.c_str());
    std::unique_ptr<Messenger> ms(Messenger::create(
        cct, "async+posix", entity_name_t::CLIENT(monc.get_global_id()), "bad", a.get_nonce()));
    ms->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));
    ms->set_auth_client(&monc);
    ms->add_dispatcher_tail(&in);
    a.set_type(entity_addr_t::TYPE_ANY);
    cct->_conf.set_val_or_die("ms_bind_before_connect", "true");  // its socket is there too
    ms->client_bind(a);
    ms->start();
    if (!ask) return ms;
    auto o = object(name("bad"));
    if (lies) cct->_conf.set_val_or_die("ms_bind_before_connect", "false");
    auto m = msg(o, pg_of(o.get_hash()), {op(CEPH_OSD_OP_CREATE)});
    con(*ms)->send_message2(m);
    result(answer(m->get_tid(), 5s) == 0, "fence: a client at " + address + (lies ? ", it says" : ""));
    return ms;
  }
  int command(const std::string& cmd, ceph::bufferlist* out) {
    std::string outs;
    C_SaferCond done;
    monc.start_mon_command({cmd}, {}, out, &outs, &done);
    return done.wait();
  }
  // Adds an entry to the blocklist or removes it, and gets the map with that.
  bool entry(const char* what, const std::string& a, bool range = false) {
    ceph::bufferlist out, m;
    const int r = command(std::string(R"({"prefix": "osd blocklist", "blocklistop": ")") + what + R"(", "addr": ")" + a +
                          (range ? R"(", "range": "range"})" : R"("})"), &out);
    if (r < 0 || command(R"({"prefix": "osd getmap"})", &m) < 0) {
      result(false, "fence: osd blocklist " + a);
      return false;
    }
    map.decode(m);
    return true;
  }
  // Which clients an entry of the blocklist hits.
  void test_fence() {
    std::map<std::string, std::unique_ptr<Messenger>> c;
    for (std::string a : {"127.0.0.9:0/77", "127.0.0.9:0/78", "127.0.0.12:0/77"}) c[a] = at(a);
    c["liar"] = at("127.0.0.14:0/5", true);
    auto refused = [&] {
      std::string s;
      for (auto& [a, ms] : c) {
        auto o = object(name("bad"));
        auto send = [&](const hobject_t& h, OSDOp x) {
          auto m = msg(h, pg_of(o.get_hash()), {x});
          con(*ms)->send_message2(m);
          return answer(m->get_tid(), 5s);
        };
        auto list = op(CEPH_OSD_OP_PGNLS);
        list.op.pgls.count = 1;
        hobject_t().encode(list.indata);
        const int r = send(o, op(CEPH_OSD_OP_CREATE));
        const int l = send(hobject_t(object_t(), "", CEPH_NOSNAP, pg_of(o.get_hash()).ps(), pool, ""), list);
        if (r != 0) s += (s.empty() ? "" : " ") + a + (r == -EBLOCKLISTED ? "" : "?" + std::to_string(r));
        if (r == 0 ? l < 0 : l != r) s += "?listing " + std::to_string(l);
      }
      return s.empty() ? "nobody" : s;
    };
    struct { std::string a; bool range; std::string want; } cases[] = {
        {"127.0.0.9:0/77", false, "127.0.0.9:0/77"},
        {"127.0.0.9", false, "127.0.0.9:0/77 127.0.0.9:0/78"},
        {"127.0.0.8/30", true, "127.0.0.9:0/77 127.0.0.9:0/78"},
        {"127.0.0.8/29", true, "127.0.0.12:0/77 127.0.0.9:0/77 127.0.0.9:0/78 liar"},
        {"127.0.0.9/32", true, "127.0.0.9:0/77 127.0.0.9:0/78"},
        {"127.0.0.12:0/78", false, "nobody"},
        {"127.0.0.14:0/5", false, "liar"}};  // by what it says, as ceph-osd
    for (auto& x : cases) {
      entry("add", x.a, x.range);
      const auto got = refused();
      entry("rm", x.a, x.range);
      const auto after = refused();
      result(got == x.want && after == "nobody", "fence: " + x.a + " refuses " + got + ", when removed " + after);
    }
    for (auto& [a, ms] : c) {
      ms->shutdown();
      ms->wait();
    }
    forget();
  }

  // Pings and acks go past the writes that a scrub holds up: not those of a
  // blocklisted client.
  void test_pass() {
    const std::string a = "127.0.0.9:0/79";
    auto ms = at(a);
    auto o = object(name("bad"));
    auto send = [&](OSDOp x) {
      auto m = msg(o, pg_of(o.get_hash()), {std::move(x)});
      con(*ms)->send_message2(m);
      return m->get_tid();
    };
    auto w = op(CEPH_OSD_OP_WATCH);
    w.op.watch.op = CEPH_OSD_WATCH_OP_WATCH;
    w.op.watch.cookie = 12;
    result(answer(send(w), 5s) == 0, "pass: setup");
    std::cout << "ready" << std::endl;
    std::string line;
    std::getline(std::cin, line);
    auto x = op(CEPH_OSD_OP_APPEND);
    x.op.extent.length = 4;
    x.indata.append("late");
    const ceph_tid_t held = send(x);
    auto ping = w, ack = op(CEPH_OSD_OP_NOTIFY_ACK);
    ping.op.watch.op = CEPH_OSD_WATCH_OP_PING;
    ceph::encode(uint64_t(1), ack.indata);  // of no notify
    ceph::encode(uint64_t(12), ack.indata);
    ceph::encode(ceph::bufferlist(), ack.indata);
    int p = answer(send(ping), 2s), k = answer(send(ack), 2s);
    result(p == 0 && k == 0 && answer(held, 0ms) == 1,
           "pass: a ping (" + std::to_string(p) + ") and an ack (" + std::to_string(k) + ") go past a held write");
    if (!entry("add", a)) return;
    p = answer(send(ping), 2s), k = answer(send(ack), 2s);
    result(p == -EBLOCKLISTED && k == -EBLOCKLISTED && answer(held, 0ms) == 1,
           "pass: listed, the ping (" + std::to_string(p) + ") and the ack (" + std::to_string(k) +
               ") are refused while the write is held");
    std::cout << "go" << std::endl;
    const int r = answer(held, 20s);
    result(r == -EBLOCKLISTED, "pass: and so is the write when it gets to run (" + std::to_string(r) + ")");
    entry("rm", a);
    ms->shutdown();
    ms->wait();
    forget();
  }

  // A client watches, in a message that also writes, and its connection breaks
  // before that has committed. It watches again on a new one, with the same
  // cookie, and that is the watch it has from then on. Twice: the OSD sees the
  // old connection close, or it does not.
  void test_late() {
    struct Client {
      const char *what, *address;
      bool closes;
      std::unique_ptr<Messenger> first = nullptr, second = nullptr;
      hobject_t o = {};
      ceph_tid_t late = 0;
    } clients[] = {{"closed", "127.0.0.9:0/81", true}, {"open", "127.0.0.9:0/82", false}};
    auto send = [&](Messenger& ms, const hobject_t& o, std::vector<OSDOp> ops) {
      auto m = msg(o, pg_of(o.get_hash()), std::move(ops));
      con(ms)->send_message2(m);
      return m->get_tid();
    };
    auto w = op(CEPH_OSD_OP_WATCH);
    w.op.watch.op = CEPH_OSD_WATCH_OP_WATCH;
    auto x = op(CEPH_OSD_OP_APPEND);
    x.op.extent.length = 4;
    x.indata.append("late");
    uint64_t cookie = 20;
    for (auto& c : clients) {
      c.first = at(c.address);
      c.o = object(name(std::string("badlate") + c.what));
      result(on(c.o.oid.name, {op(CEPH_OSD_OP_CREATE)}) == 0, "late: setup");
    }
    std::cout << "ready" << std::endl;
    std::string line;
    std::getline(std::cin, line);
    for (auto& c : clients) {
      w.op.watch.cookie = ++cookie;
      c.late = send(*c.first, c.o, {w, x});
      int r = answer(c.late, 1s);
      if (c.closes) con(*c.first)->mark_down();
      std::this_thread::sleep_for(200ms);  // the OSD sees it
      c.second = at(c.address, false, false);
      const int r2 = answer(send(*c.second, c.o, {w}), 3s);
      result(r == 1 && r2 == 0, std::string("late: ") + c.what + ": it watches on a new connection (" + std::to_string(r2) +
                                    ") while the write of its first WATCH waits");
    }
    std::cout << "go" << std::endl;
    cookie = 20;
    for (auto& c : clients) {
      ++cookie;
      if (!c.closes) result(answer(c.late, 20s) == 0, "late: open: the first WATCH is done");
      auto n = op(CEPH_OSD_OP_NOTIFY);
      n.op.notify.cookie = 78;
      ceph::encode(uint32_t(1), n.indata);
      ceph::encode(uint32_t(5), n.indata);
      ceph::encode(ceph::bufferlist(), n.indata);
      std::this_thread::sleep_for(500ms);
      const int r = answer(send(msgr, c.o, {n}), 20s);  // (behind the write: it reads)
      auto e = in.wait([&](Message& m) {
        return m.get_type() == CEPH_MSG_WATCH_NOTIFY && static_cast<MWatchNotify&>(m).opcode == CEPH_WATCH_EVENT_NOTIFY &&
               static_cast<MWatchNotify&>(m).cookie == cookie;
      }, 3s);
      result(r == 0 && e && e->get_connection() == con(*c.second),
             std::string("late: ") + c.what + ": a notify comes on the " +
                 (!e ? "none" : e->get_connection() == con(*c.second) ? "new" : "old") + " connection");
      auto ping = w;
      ping.op.watch.op = CEPH_OSD_WATCH_OP_PING;
      ping.op.watch.cookie = cookie;
      const int p = answer(send(*c.second, c.o, {ping}), 5s);
      result(p == 0, std::string("late: ") + c.what + ": and its ping is answered (" + std::to_string(p) + ")");
      ping.op.watch.op = CEPH_OSD_WATCH_OP_UNWATCH;
      send(*c.second, c.o, {ping});
    }
    for (auto& c : clients)
      for (auto* ms : {c.first.get(), c.second.get()}) {
        ms->shutdown();
        ms->wait();
      }
    forget();
  }

  // An op for a map that will never come must not wait here.
  void test_held() {
    auto o = object(name("bad"));
    result(ask(msg(o, pg_of(o.get_hash()), {op(CEPH_OSD_OP_READ)}, 0xffffffff), 2s) == -EPERM,
           "held: refused at once without osd caps");
  }
};
}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  std::string pool, test;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--pool", (char*)nullptr)) pool = val;
    else if (ceph_argparse_witharg(args, i, &val, "--test", (char*)nullptr)) test = val;
    else { std::cerr << "unknown argument " << *i << "\n"; return 2; }
  }
  common_init_finish(cct.get());
  ceph::async::io_context_pool poolctx(1);
  MonClient monc(cct.get(), poolctx);
  if (int r = monc.build_initial_monmap(); r < 0) { std::cerr << "monmap: " << cpp_strerror(r) << "\n"; return 2; }
  std::unique_ptr<Messenger> msgr(Messenger::create_client_messenger(cct.get(), "nvosd-bad-client"));
  msgr->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));
  Inbox in(cct.get());
  monc.set_messenger(msgr.get());
  msgr->add_dispatcher_tail(&in);
  msgr->start();
  monc.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
  int r = monc.init();
  if (r >= 0) r = monc.authenticate(30);
  if (r < 0) { std::cerr << "monitors: " << cpp_strerror(r) << "\n"; return 2; }
  msgr->set_myname(entity_name_t::CLIENT(monc.get_global_id()));

  BadClient b(cct.get(), monc, *msgr, in);
  ceph::bufferlist bl;
  std::string outs;
  C_SaferCond done;
  monc.start_mon_command({R"({"prefix": "osd getmap"})"}, {}, &bl, &outs, &done);
  if (r = done.wait(); r < 0) { std::cerr << "osd getmap: " << cpp_strerror(r) << " " << outs << "\n"; return 2; }
  b.map.decode(bl);
  b.pool = b.map.lookup_pg_pool_name(pool);
  if (b.pool < 0) { std::cerr << "no pool " << pool << "\n"; return 2; }
  b.osd = b.map.get_pg_acting_primary(b.pg_of(0));

  const bool all = test.empty();
  if (all || test == "ack") b.test_ack();
  if (all || test == "pgmeta") b.test_pgmeta();
  if (all || test == "cut") b.test_cut();
  if (all || test == "gid") b.test_gid();
  if (all || test == "clone") b.test_clone();
  if (all || test == "resend") b.test_resend();
  if (test == "held") b.test_held();
  if (test == "fence") b.test_fence();
  if (test == "pass") b.test_pass();
  if (test == "late") b.test_late();

  msgr->shutdown();
  msgr->wait();
  monc.shutdown();
  poolctx.stop();
  return b.failed;
}
