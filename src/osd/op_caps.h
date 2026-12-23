// Whether a client may run an op: its cephx capabilities (Ceph's OSDCap)
// against what the op needs, as ceph-osd does (PrimaryLogPG::do_op,
// OpInfo::set_from_op, PG::op_has_sufficient_caps).
//
// What is missing or not understood allows nothing.
#pragma once

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "auth/Auth.h"
#include "messages/MOSDOp.h"
#include "osd/OSDCap.h"
#include "osd/OSDMap.h"

namespace nvosd::osd {

// The caps in a peer's ticket. Never null: caps that are absent or do not
// parse give an OSDCap without grants, which allows nothing.
std::shared_ptr<const OSDCap> parse_caps(const AuthCapsInfo& info, std::string* err = nullptr);

// The flags (CLS_METHOD_*) of an object class's method, or -errno. *allowed:
// an "x" cap covers the class (osd_class_default_list); else only a grant
// that names it does.
using MethodFlagsFn =
    std::function<int(const std::string& cls, const std::string& method, bool* allowed)>;

struct OpNeeds {
  bool read = false, write = false;
  bool pg_op = false;  // about the PG (listing), not one object
  std::vector<OpInfo::ClassInfo> classes;
};

// What the ops of one message need, by their codes, not by the flags the
// client set on the message. 0 or -errno (no such class or method, a class
// that must not be loaded, no ops).
int op_needs(const std::vector<OSDOp>& ops, const MethodFlagsFn& method_flags, OpNeeds* needs);

// 0: caps (null: none) allow m, which must be fully decoded, sent from addr.
// -EPERM: they do not. Another -errno: m is refused whatever the caps, also
// because it would reach what is not the client's: the PG's own object (the
// one with an empty name), or a clone, by writing at a snapshot or with a snap
// context that is not valid.
// *writes (if 0 is returned): m may change its object, by what its ops do.
// Go by this, not by CEPH_OSD_FLAG_WRITE: a client may leave that out, and
// librados does for a class method called with exec().
int check_op_caps(const OSDCap* caps, const OSDMap& map, const MOSDOp& m,
                  const entity_addr_t& addr, const MethodFlagsFn& method_flags,
                  bool* writes = nullptr);

// The snap context m's writes are done with: a pool with pool snapshots has its
// own, whatever the client sent; else the client's.
SnapContext write_snapc(const pg_pool_t* pool, const MOSDOp& m);

// Decodes what decode_message left of m (finish_decode). False if m is cut
// off or nonsense: *err says why, and its connection is to be closed.
bool finish_op_decode(MOSDOp& m, std::string* err);

// Is m's object in the PG m is sent to? If not, m is dropped, as ceph-osd
// does: name and hash both come from the client, or its map is old (the PG
// has split since) and it sends m again.
bool op_in_pg(const OSDMap& map, const MOSDOp& m);

}  // namespace nvosd::osd
