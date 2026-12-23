#include "osd/op_caps.h"

#include <algorithm>
#include <sstream>

#include "include/rados/objclass.h"

namespace nvosd::osd {

std::shared_ptr<const OSDCap> parse_caps(const AuthCapsInfo& info, std::string* err) {
  auto caps = std::make_shared<OSDCap>();
  if (err) err->clear();
  if (info.allow_all) {  // auth "none"; never in a cephx ticket
    caps->set_allow_all();
    return caps;
  }
  std::ostringstream why;
  if (!info.caps.length()) {
    why << "no osd caps";
  } else {
    try {
      std::string s;
      auto p = info.caps.cbegin();
      ceph::decode(s, p);
      if (!p.end())
        why << "trailing bytes after the caps";
      else
        caps->parse(s, &why);  // leaves no grants if it fails
    } catch (const ceph::buffer::error& e) {
      why << "cannot decode the caps: " << e.what();
    }
  }
  if (err) *err = why.str();
  return caps;
}

int op_needs(const std::vector<OSDOp>& ops, const MethodFlagsFn& method_flags, OpNeeds* needs) {
  if (ops.empty()) return -EINVAL;
  for (const auto& o : ops) {
    const int op = o.op.op;
    const bool ping = op == CEPH_OSD_OP_WATCH && o.op.watch.op == CEPH_OSD_WATCH_OP_PING;
    if (ceph_osd_op_mode_modify(op) && !ping) needs->write = true;
    if (ceph_osd_op_mode_read(op)) needs->read = true;
    if (op == CEPH_OSD_OP_WATCH) needs->read = true;  // it depends on the watches there are
    if (ceph_osd_op_type_pg(op)) needs->pg_op = true;
    if (op == CEPH_OSD_OP_CALL) {
      std::string cls, method;
      try {
        auto p = o.indata.cbegin();
        p.copy(o.op.cls.class_len, cls);
        p.copy(o.op.cls.method_len, method);
      } catch (const ceph::buffer::error&) {
        return -EINVAL;
      }
      bool allowed = false;
      const int flags = method_flags(cls, method, &allowed);
      if (flags < 0) return flags;
      needs->classes.emplace_back(std::move(cls), std::move(method), flags & CLS_METHOD_RD,
                                  flags & CLS_METHOD_WR, allowed);
    } else if (!ceph_osd_op_mode_modify(op) && !ceph_osd_op_mode_read(op)) {
      needs->write = true;  // cache tier ops and codes we do not know: ask for the most
    }
  }
  return 0;
}

int check_op_caps(const OSDCap* caps, const OSDMap& map, const MOSDOp& m,
                  const entity_addr_t& addr, const MethodFlagsFn& method_flags, bool* may_write) {
  if (may_write) *may_write = false;
  OpNeeds needs;
  if (int r = op_needs(m.ops, method_flags, &needs); r < 0) return r;
  const pg_pool_t* pool = map.get_pg_pool(m.get_pg().pool());
  if (!caps || !pool) return -EPERM;
  const hobject_t& o = m.get_hobj();
  // An object with a locator key goes by the key (as in Ceph). A listing is
  // about every object: only a grant without an object prefix covers it.
  // (ceph-osd takes the key here too, so any key with the granted prefix
  // would list the whole pool.)
  static const std::string every;
  const std::string& name = needs.pg_op ? every : o.get_key().empty() ? o.oid.name : o.get_key();
  if (!caps->is_capable(map.get_pool_name(m.get_pg().pool()), o.nspace,
                        pool->application_metadata, name, needs.read, needs.write,
                        needs.classes, addr))
    return -EPERM;
  if (needs.pg_op) {
    // Nothing beside them: such a message may come without a name.
    for (const auto& op : m.ops)
      if (!ceph_osd_op_type_pg(op.op.op)) return -EINVAL;
    return 0;
  }
  if (o.oid.name.empty()) return -EINVAL;
  const bool writes = needs.write || std::any_of(needs.classes.begin(), needs.classes.end(),
                                                 [](const auto& c) { return c.write; });
  if (writes && m.get_snapid() != CEPH_NOSNAP) return -EINVAL;
  // Its head would be cloned to seq, over an older clone if snaps are newer.
  if (writes && !write_snapc(pool, m).is_valid()) return -EINVAL;
  if (may_write) *may_write = writes;
  return 0;
}

SnapContext write_snapc(const pg_pool_t* pool, const MOSDOp& m) {
  if (pool && pool->is_pool_snaps_mode()) return pool->get_snap_context();
  return SnapContext(m.get_snap_seq(), m.get_snaps());
}

bool finish_op_decode(MOSDOp& m, std::string* err) {
  try {
    m.finish_decode();
    return true;
  } catch (const std::exception& e) {  // buffer::error, or bad_alloc for a wild length
    *err = e.what();
    return false;
  }
}

bool op_in_pg(const OSDMap& map, const MOSDOp& m) {
  const pg_t pg = m.get_pg();
  const pg_pool_t* pool = map.get_pg_pool(pg.pool());
  return pool && pg.contains(pg.get_split_bits(pool->get_pg_num()), m.get_hobj().get_head());
}

}  // namespace nvosd::osd
