#include "osd/osd.h"

#include <iostream>

#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDPing.h"
#include "osd/cls_lock.h"
#include "include/rados/rados_types.h"

#include <charconv>

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "nvosd osd." << cfg_.whoami << " "

namespace nvosd::osd {

namespace {
// User xattrs are stored with Ceph's "_" prefix; "_" alone is reserved for
// Ceph's object info, which we keep as "@mtime" etc. in our own names.
constexpr const char* kMtimeAttr = "@mtime";
std::string user_attr(const std::string& name) { return "_" + name; }

}  // namespace

Osd::Osd(CephContext* cct, OsdConfig cfg, rt::Reactor& reactor)
    : cct_(cct), cfg_(std::move(cfg)), reactor_(reactor) {}

Osd::~Osd() {
  if (mon_) mon_->shutdown();
}

int Osd::start(std::string* err) {
  mon_ = std::make_unique<MonSession>(
      cct_, cfg_.whoami, cfg_.public_addrs, reactor_,
      [this](ceph::ref_t<MOSDMap> m) { handle_osdmap(std::move(m)); });
  if (int r = mon_->start(30, err); r < 0) return r;

  // Same as classic OSDs with osd_crush_update_on_start.
  std::string json = R"({"prefix": "osd crush create-or-move", "id": )" +
                     std::to_string(cfg_.whoami) + R"(, "weight": )" +
                     std::to_string(cfg_.crush_weight) + R"(, "args": ["host=)" +
                     cfg_.hostname + R"(", "root=default"]})";
  ceph::bufferlist out;
  std::string outs;
  if (int r = mon_->command(json, &out, &outs); r < 0) {
    *err = "osd crush create-or-move: " + cpp_strerror(r) + " " + outs;
    return r;
  }
  server_ = std::make_unique<net::Msgr2Server>(
      cct_, mon_->service_keys(), entity_name_t::OSD(cfg_.whoami), cfg_.public_addrs,
      [this](std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
        handle_message(std::move(c), std::move(m));
      });
  server_->set_authorizer_fn([this](int peer_type) { return mon_->build_authorizer(peer_type); });
  peers_ = std::make_unique<Peers>(cct_, cfg_.whoami, *server_, reactor_, *mon_);
  return 0;
}

rt::Task<int> Osd::mount(std::string* err) {
  store_ = co_await store::Store::open(cfg_.store_path, cfg_.store_opts, err);
  if (!store_) co_return -EIO;
  auto st = store_->stats();
  std::cout << "store mounted: " << st.objects << " objects, replayed "
            << st.replayed_records << " log records" << std::endl;
  co_return 0;
}

rt::Task<void> Osd::run(net::TcpListener& listener) {
  mon_->subscribe_osdmap(0);  // boot follows the first map
  rt::spawn(beacon_loop());
  rt::spawn(peers_->heartbeat_loop());
  co_await server_->serve(listener);
}

rt::Task<void> Osd::stop() {
  if (stopping_) co_return;
  stopping_ = true;
  if (up_ && map_ && mon_) {
    mon_->send(new MOSDMarkMeDown(mon_->fsid(), cfg_.whoami, cfg_.public_addrs,
                                  map_->get_epoch(), false));
    co_await reactor_.sleep_for(std::chrono::milliseconds(500));
  }
  if (peers_) peers_->shutdown();
  if (store_) co_await store_->close();
  if (mon_) mon_->shutdown();
}

// ------------------------------------------------------------------- maps

void Osd::handle_osdmap(ceph::ref_t<MOSDMap> m) {
  if (stopping_) return;
  epoch_t first = m->get_first(), last = m->get_last();
  if (!map_) {
    if (m->maps.empty()) {
      mon_->subscribe_osdmap(0);
      return;
    }
    auto first_map = std::make_shared<OSDMap>();
    first_map->decode(m->maps.rbegin()->second);
    map_ = std::move(first_map);
  }
  for (epoch_t e = map_->get_epoch() + 1; e <= last && e >= first; ++e) {
    auto next = std::make_shared<OSDMap>();
    if (auto inc = m->incremental_maps.find(e); inc != m->incremental_maps.end()) {
      OSDMap::Incremental i;
      auto p = inc->second.cbegin();
      i.decode(p);
      next->deepish_copy_from(*map_);
      next->apply_incremental(i);
    } else if (auto full = m->maps.find(e); full != m->maps.end()) {
      next->decode(full->second);
    } else {
      break;
    }
    map_ = std::move(next);
  }
  epoch_t e = map_->get_epoch();
  mon_->got_osdmap(e);
  if (e < last) {
    mon_->subscribe_osdmap(e + 1);
    return;
  }
  bool now_up = map_->is_up(cfg_.whoami) &&
                map_->get_addrs(cfg_.whoami).legacy_equals(cfg_.public_addrs);
  if (now_up && !up_) {
    up_ = true;
    up_epoch_ = e;
    std::cout << "osd." << cfg_.whoami << " is up in epoch " << e << " at "
              << map_->get_addrs(cfg_.whoami) << std::endl;
  } else if (!now_up && up_) {
    up_ = false;
    boot_sent_ = false;
    std::cout << "osd." << cfg_.whoami << " marked down in epoch " << e
              << ", booting again" << std::endl;
  }
  if (!up_ && !boot_sent_) send_boot();
  peers_->on_map(map_, up_ ? up_epoch_ : 0);

  // Ops that waited for this map.
  auto waiting = std::move(waiting_for_map_);
  waiting_for_map_.clear();
  for (auto& [c, op] : waiting) dispatch_op(std::move(c), std::move(op));
}

void Osd::send_boot() {
  if (!map_->exists(cfg_.whoami)) {
    std::cerr << "osd." << cfg_.whoami << " does not exist in the osdmap"
              << " (create it with 'ceph osd new')" << std::endl;
    return;
  }
  OSDSuperblock sb;
  sb.cluster_fsid = mon_->fsid();
  sb.osd_fsid = cfg_.osd_fsid;
  sb.whoami = cfg_.whoami;
  auto* boot = new MOSDBoot(sb, map_->get_epoch(), up_epoch_, cfg_.public_addrs,
                            cfg_.public_addrs, cfg_.public_addrs, CEPH_FEATURES_ALL);
  auto addrs = stringify(cfg_.public_addrs);
  boot->metadata = {
      {"osd_objectstore", "nvosd"},
      {"osd_data", cfg_.store_path},
      {"hostname", cfg_.hostname},
      {"front_addr", addrs},
      {"back_addr", addrs},
      {"hb_front_addr", addrs},
      {"hb_back_addr", addrs},
      {"ceph_version", "nvosd 0.1 (Ceph v21.2.0 libraries)"},
      {"ceph_release", "umbrella"},
  };
  mon_->send(boot);
  boot_sent_ = true;
}

rt::Task<void> Osd::beacon_loop() {
  auto interval = cct_->_conf.get_val<int64_t>("osd_beacon_report_interval");
  while (!stopping_) {
    co_await reactor_.sleep_for(std::chrono::seconds(interval));
    if (up_ && map_ && !stopping_)
      mon_->send(new MOSDBeacon(map_->get_epoch(), map_->get_epoch(), ceph_clock_now(), interval));
  }
}

// -------------------------------------------------------------------- ops

// The peer's authenticated name must be the OSD it says it is.
bool Osd::from_peer_osd(const net::Msgr2Conn& c, const Message& m) const {
  if (m.get_source().type() != CEPH_ENTITY_TYPE_OSD) return false;
  if (c.peer_entity().get_type() == 0) return true;  // a connection we made
  return c.peer_entity().get_type() == CEPH_ENTITY_TYPE_OSD &&
         c.peer_entity().get_id() == std::to_string(m.get_source().num());
}

void Osd::handle_message(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<Message> m) {
  switch (m->get_type()) {
    case CEPH_MSG_OSD_OP:
      dispatch_op(std::move(c), ceph::ref_cast<MOSDOp>(m));
      return;
    case MSG_OSD_PING:
      if (from_peer_osd(*c, *m)) peers_->handle_ping(std::move(c), ceph::ref_cast<MOSDPing>(m));
      return;
    default:
      ldout(cct_, 1) << "unhandled message " << *m << " from " << m->get_source() << dendl;
  }
}

void Osd::dispatch_op(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op) {
  if (stopping_ || c->closed()) return;
  if (!map_ || op->get_map_epoch() > map_->get_epoch()) {
    ++stats_.waited_for_map;
    waiting_for_map_.emplace_back(std::move(c), std::move(op));
    if (map_) mon_->subscribe_osdmap(map_->get_epoch() + 1);
    return;
  }
  // Are we the primary of this PG in our map? If not, drop the op: the
  // client resends when it gets the newer map (as classic OSDs do).
  spg_t primary;
  pg_t pgid = op->get_spg().pgid;
  if (!map_->have_pg_pool(pgid.pool()) || !map_->get_primary_shard(pgid, &primary) ||
      map_->get_pg_acting_primary(pgid) != cfg_.whoami) {
    ++stats_.misdirected;
    return;
  }
  rt::spawn(execute(std::move(c), std::move(op)));
}

rt::Task<void> Osd::execute(std::shared_ptr<net::Msgr2Conn> c, ceph::ref_t<MOSDOp> op) {
  op->finish_decode();
  hobject_t oid = op->get_hobj();
  auto& lock = object_locks_[oid];
  if (!lock) lock = std::make_unique<rt::Mutex>();
  rt::Mutex* l = lock.get();
  co_await l->lock();
  uint64_t uv = 0;
  client_addr_ = c->peer_addr();
  int r = co_await do_ops(*op, &uv);
  l->unlock();
  if (l->idle()) object_locks_.erase(oid);

  ++stats_.ops;
  if (r < 0) ++stats_.errors;
  auto reply = ceph::make_message<MOSDOpReply>(op.get(), r, epoch(),
                                              CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
                                              r < 0);
  reply->set_reply_versions(eversion_t(epoch(), uv), uv);
  c->send(std::move(reply));
}

rt::Task<int> Osd::do_ops(MOSDOp& m, uint64_t* user_version) {
  const hobject_t& oid = m.get_hobj();
  const store::Onode* on = store_->lookup(oid);

  // The object as the ops of this message see it: reads see earlier writes
  // of the same message for metadata (existence, size, xattrs); data reads
  // see the state before the message.
  bool exists = on != nullptr;
  uint64_t size = on ? on->size : 0;
  *user_version = on ? on->version : 0;
  bool attrs_cleared = false;  // deleted in this message
  std::map<std::string, std::optional<ceph::bufferlist>> attr_changes;  // store names
  auto getattr = [&](const std::string& n) -> std::optional<ceph::bufferlist> {
    if (auto it = attr_changes.find(n); it != attr_changes.end()) return it->second;
    if (attrs_cleared || !on) return std::nullopt;
    auto it = on->xattrs.find(n);
    if (it == on->xattrs.end()) return std::nullopt;
    return it->second;
  };
  auto user_attrs = [&]() {
    std::map<std::string, ceph::bufferlist> out;
    if (on && !attrs_cleared)
      for (auto& [k, v] : on->xattrs)
        if (k.size() > 1 && k[0] == '_') out[k.substr(1)] = v;
    for (auto& [k, v] : attr_changes) {
      if (k.size() < 2 || k[0] != '_') continue;
      if (v) out[k.substr(1)] = *v;
      else out.erase(k.substr(1));
    }
    return out;
  };

  bool writes = false;
  store::Txn txn;
  auto setattr = [&](const std::string& n, ceph::bufferlist v) {
    if (!exists) txn.touch(oid);
    exists = writes = true;
    txn.setattr(oid, n, v);
    attr_changes[n] = std::move(v);
  };
  auto rmattr = [&](const std::string& n) {
    txn.rmattr(oid, n);
    attr_changes[n] = std::nullopt;
    writes = true;
  };
  auto remove = [&] {
    txn.remove(oid);
    exists = false;
    size = 0;
    attrs_cleared = true;
    attr_changes.clear();
    writes = true;
  };
  auto write = [&](uint64_t off, ceph::bufferlist d) {
    uint64_t len = d.length();
    if (len) txn.write(oid, off, std::move(d));
    else if (!exists) txn.touch(oid);
    size = std::max<uint64_t>(size, off + len);
    exists = writes = true;
    ++stats_.writes;
  };

  int result = 0;
  for (auto& o : m.ops) {
    int r = 0;
    auto& x = o.op.extent;
    auto in = o.indata.cbegin();
    try {
      switch (o.op.op) {
        // ---- reads
        case CEPH_OSD_OP_READ:
        case CEPH_OSD_OP_SYNC_READ: {
          ++stats_.reads;
          if (!exists) { r = -ENOENT; break; }
          if (!on) break;  // created in this message: empty
          uint64_t len = x.length ? x.length : UINT64_MAX;
          r = co_await store_->read(oid, x.offset, len, &o.outdata);
          if (r == 0) x.length = o.outdata.length();
          break;
        }
        case CEPH_OSD_OP_STAT: {
          if (!exists) { r = -ENOENT; break; }
          utime_t mtime;
          if (auto v = getattr(kMtimeAttr)) {
            auto p = v->cbegin();
            mtime.decode(p);
          }
          ceph::encode(size, o.outdata);
          ceph::encode(mtime, o.outdata);
          break;
        }
        case CEPH_OSD_OP_GETXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          if (!exists) { r = -ENOENT; break; }
          auto v = getattr(user_attr(name));
          if (!v) { r = -ENODATA; break; }
          o.outdata = std::move(*v);
          r = o.outdata.length();
          break;
        }
        case CEPH_OSD_OP_GETXATTRS: {
          if (!exists) { r = -ENOENT; break; }
          ceph::encode(user_attrs(), o.outdata);
          break;
        }
        case CEPH_OSD_OP_CMPXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          if (!exists) { r = -ENOENT; break; }
          ceph::bufferlist cur = getattr(user_attr(name)).value_or(ceph::bufferlist());
          auto cmp = [&](const auto& a, const auto& b) -> int {
            switch (o.op.xattr.cmp_op) {
              case CEPH_OSD_CMPXATTR_OP_EQ: return a == b;
              case CEPH_OSD_CMPXATTR_OP_NE: return a != b;
              case CEPH_OSD_CMPXATTR_OP_GT: return a > b;
              case CEPH_OSD_CMPXATTR_OP_GTE: return a >= b;
              case CEPH_OSD_CMPXATTR_OP_LT: return a < b;
              case CEPH_OSD_CMPXATTR_OP_LTE: return a <= b;
              default: return -EINVAL;
            }
          };
          if (o.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_STRING) {
            std::string want;
            in.copy(o.op.xattr.value_len, want);
            r = cmp(want, cur.to_str());
          } else if (o.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_U64) {
            uint64_t want, have = 0;
            ceph::decode(want, in);
            if (cur.length()) {
              std::string c = cur.to_str();
              if (std::from_chars(c.data(), c.data() + c.size(), have).ec != std::errc()) {
                r = -EINVAL;
                break;
              }
            }
            r = cmp(want, have);
          } else {
            r = -EINVAL;
          }
          if (r == 0) r = -ECANCELED;  // comparison false
          break;
        }
        case CEPH_OSD_OP_PGNLS: {
          if (m.get_snapid() != CEPH_NOSNAP) { r = -EINVAL; break; }
          pg_t raw = m.get_pg();
          pg_t pg = map_->raw_pg_to_pg(raw);
          const pg_pool_t* pool = map_->get_pg_pool(pg.pool());
          if (!pool) { r = -ENOENT; break; }
          pg_nls_response_t resp;
          resp.handle.decode(in);
          hobject_t pg_start = pg.get_hobj_start();
          hobject_t pg_end = pg.get_hobj_end(pool->get_pg_num());
          hobject_t lower = resp.handle;
          if ((!lower.is_max() && lower >= pg_end) || (lower != hobject_t() && lower < pg_start)) {
            r = -EINVAL;
            break;
          }
          if (lower < pg_start) lower = pg_start;
          uint32_t max = std::min<uint64_t>(cct_->_conf->osd_max_pgls, o.op.pgls.count);
          const std::string& ns = oid.nspace;
          hobject_t next = lower;
          // Filter as we go; ask the store for more until max entries or done.
          while (resp.entries.size() < max && next < pg_end) {
            auto batch = store_->list_range(next, pg_end, max - resp.entries.size(), &next);
            for (auto& c : batch) {
              if (c.pool != int64_t(pg.pool())) {  // a pool's last PG ends at max
                next = pg_end;
                break;
              }
              if (c.snap != CEPH_NOSNAP) continue;
              if (ns != LIBRADOS_ALL_NSPACES && c.get_namespace() != ns) continue;
              librados::ListObjectImpl item;
              item.nspace = c.get_namespace();
              item.oid = c.oid.name;
              item.locator = c.get_key();
              resp.entries.push_back(std::move(item));
            }
          }
          if (next >= pg_end) {
            r = 1;  // end of this PG
            resp.handle = pg_end;
          } else {
            resp.handle = next;
          }
          resp.encode(o.outdata);
          break;
        }

        // ---- writes (one transaction for the whole message)
        case CEPH_OSD_OP_CREATE:
          if (exists && (o.op.flags & CEPH_OSD_OP_FLAG_EXCL)) { r = -EEXIST; break; }
          if (!exists) txn.touch(oid);
          exists = writes = true;
          break;
        case CEPH_OSD_OP_WRITE: {
          if (o.indata.length() < x.length) { r = -EINVAL; break; }
          ceph::bufferlist d;
          in.copy(x.length, d);
          write(x.offset, std::move(d));
          break;
        }
        case CEPH_OSD_OP_APPEND: {
          if (o.indata.length() < x.length) { r = -EINVAL; break; }
          ceph::bufferlist d;
          in.copy(x.length, d);
          write(size, std::move(d));
          break;
        }
        case CEPH_OSD_OP_WRITEFULL:
          if (exists) txn.truncate(oid, 0);
          size = 0;
          write(0, o.indata);
          break;
        case CEPH_OSD_OP_TRUNCATE:
          if (!exists) { r = -ENOENT; break; }
          txn.truncate(oid, x.offset);
          size = x.offset;
          writes = true;
          break;
        case CEPH_OSD_OP_ZERO: {
          if (!exists) { r = -ENOENT; break; }
          if (x.offset >= size) break;
          ceph::bufferlist z;
          z.append_zero(std::min<uint64_t>(x.length, size - x.offset));
          txn.write(oid, x.offset, std::move(z));
          writes = true;
          break;
        }
        case CEPH_OSD_OP_DELETE:
          if (!exists) { r = -ENOENT; break; }
          remove();
          break;
        case CEPH_OSD_OP_SETXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          ceph::bufferlist v;
          in.copy(o.op.xattr.value_len, v);
          setattr(user_attr(name), std::move(v));
          break;
        }
        case CEPH_OSD_OP_RMXATTR: {
          std::string name;
          in.copy(o.op.xattr.name_len, name);
          if (!exists) { r = -ENOENT; break; }
          rmattr(user_attr(name));
          break;
        }
        case CEPH_OSD_OP_SETALLOCHINT:
          break;  // no effect on this store
        case CEPH_OSD_OP_CALL: {
          std::string cls, method;
          in.copy(o.op.cls.class_len, cls);
          in.copy(o.op.cls.method_len, method);
          ceph::bufferlist cin;
          in.copy(o.op.cls.indata_len, cin);
          if (cls != "lock") { r = -EOPNOTSUPP; break; }
          ClsObject co;
          co.exists = exists;
          co.client = m.get_source();
          co.client_addr = client_addr_;
          co.getxattr = [&](const std::string& n) { return getattr(user_attr(n)); };
          co.setxattr = [&](const std::string& n, ceph::bufferlist v) { setattr(user_attr(n), std::move(v)); };
          co.rmxattr = [&](const std::string& n) { rmattr(user_attr(n)); };
          co.xattr_names = [&] {
            std::vector<std::string> names;
            for (auto& [k, v] : user_attrs()) names.push_back(k);
            return names;
          };
          co.remove = [&] { if (exists) remove(); };
          r = cls_lock_call(method, cin, &o.outdata, co);
          break;
        }
        default:
          r = -EOPNOTSUPP;
      }
    } catch (const ceph::buffer::error&) {
      r = -EINVAL;
    }
    o.rval = r;
    if (r == -EOPNOTSUPP || r == -EINVAL)
      std::cerr << "op " << ceph_osd_op_name(o.op.op) << " on " << oid << " from "
                << m.get_source() << ": " << cpp_strerror(r) << std::endl;
    if (r < 0 && !(o.op.flags & CEPH_OSD_OP_FLAG_FAILOK)) co_return r;
    if (r >= 0) result = r;
  }

  if (writes) {
    if (exists) {
      ceph::bufferlist mt;
      ceph::encode(m.get_mtime(), mt);
      txn.setattr(oid, kMtimeAttr, std::move(mt));
      txn.set_version(oid, ++*user_version);
    }
    int r = co_await store_->commit(std::move(txn));
    if (r < 0) co_return r;
  }
  co_return result;
}

}  // namespace nvosd::osd
