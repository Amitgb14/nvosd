// PGs shared with other kinds of OSD (ceph-osd: BlueStore and others), which
// nvosd refuses. Our objects carry no object info ("_") or Ceph snapset, so
// a ceph-osd that recovers one from us aborts, and one that replicates our
// writes keeps objects it cannot use.
//
// While a PG's up or acting set has both kinds, we exchange nothing about it
// with the others, and it cannot finish peering. If it moved from one kind to the
// other as a whole, only questions and the answer "I have nothing" pass: they
// let a PG go on after its CRUSH rule was put right, but its data stays
// where it is until then.
#pragma once

#include <vector>

#include "messages/MOSDFastDispatchOp.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPeeringOp.h"
#include "osd/OSDMap.h"

namespace nvosd::osd {

// ceph-osd listens for clients and for its peers on separate messengers, so
// never on one address; an nvosd has a single address, and always had.
inline bool is_nvosd(const OSDMap& m, int osd) {
  return m.exists(osd) && m.get_addrs(osd) == m.get_cluster_addrs(osd);
}

// Whether the PG's up and acting OSDs are not all nvosd, or all others.
inline bool is_mixed(const OSDMap& m, pg_t pgid) {
  if (!m.have_pg_pool(pgid.pool())) return false;
  std::vector<int> up, acting;
  m.pg_to_up_acting_osds(pgid, up, acting);
  bool ours = false, others = false;
  for (auto* set : {&up, &acting})
    for (int o : *set)
      if (o != CRUSH_ITEM_NONE) (is_nvosd(m, o) ? ours : others) = true;
  return ours && others;
}

// The PG that a message between OSDs is about; false if about none (pings),
// or several (MOSDPGRemove).
inline bool pg_of(const Message& m, spg_t* pgid) {
  switch (m.get_type()) {
    case MSG_OSD_PG_NOTIFY2:
    case MSG_OSD_PG_QUERY2:
    case MSG_OSD_PG_INFO2:
    case MSG_OSD_PG_LOG:
    case MSG_OSD_PG_LEASE:
    case MSG_OSD_PG_LEASE_ACK:
    case MSG_OSD_PG_TRIM:
    case MSG_OSD_BACKFILL_RESERVE:
    case MSG_OSD_RECOVERY_RESERVE:
      *pgid = static_cast<const MOSDPeeringOp&>(m).get_spg();
      return true;
    case MSG_OSD_REPOP:
    case MSG_OSD_REPOPREPLY:
    case MSG_OSD_PG_PUSH:
    case MSG_OSD_PG_PULL:
    case MSG_OSD_PG_PUSH_REPLY:
    case MSG_OSD_PG_RECOVERY_DELETE:
    case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    case MSG_OSD_PG_SCAN:
    case MSG_OSD_PG_BACKFILL:
    case MSG_OSD_PG_BACKFILL_REMOVE:
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    case MSG_OSD_PG_UPDATE_LOG_MISSING:
    case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
      *pgid = static_cast<const MOSDFastDispatchOp&>(m).get_spg();
      return true;
    default:
      return false;
  }
}

// Whether we may send m to peer, or act on m from it.
inline bool may_exchange(const OSDMap& map, int peer, const Message& m) {
  if (is_nvosd(map, peer) || !map.exists(peer)) return true;
  spg_t pgid;
  if (!pg_of(m, &pgid)) return true;
  if (is_mixed(map, pgid.pgid)) return false;
  switch (m.get_type()) {
    case MSG_OSD_PG_QUERY2: return true;
    case MSG_OSD_PG_NOTIFY2: return static_cast<const MOSDPGNotify2&>(m).notify.info.is_empty();
    case MSG_OSD_PG_LOG: return static_cast<const MOSDPGLog&>(m).info.is_empty();
    default: return false;
  }
}

}  // namespace nvosd::osd
