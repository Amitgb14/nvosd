// An OSD that stopped as its store had no room for a PG log (LogWait) leaves a
// note in the store. While it holds, the next start does not boot: up, the OSD would
// keep the PG out of service until it stops again, each time, and each boot has
// the monitors wait anew before they mark the OSD out. Down, it is marked out in
// time, and the cluster makes the copies elsewhere.
#pragma once

#include <string>

#include "osd/osd_types.h"
#include "rt/task.h"
#include "store/store.h"

namespace nvosd::osd {

// In no PG: older builds do not look at it.
inline hobject_t short_note_oid() { return hobject_t(object_t("nvosd_short_of_room"), "", CEPH_NOSNAP, 0, -1, ""); }

// The PG's log takes so much.
inline rt::Task<int> note_short(store::Store& s, spg_t pg, store::Need need) {
  ceph::bufferlist b;
  encode(need.blocks, b);
  encode(need.keys, b);
  encode(need.bytes, b);
  store::Txn t;
  t.omap_setkeys(short_note_oid(), {{stringify(pg), std::move(b)}});
  co_return co_await s.commit(std::move(t));
}

// What the note says, of all PGs together: none, if there is no note. pgs: their names.
inline rt::Task<std::optional<store::Need>> noted_short(store::Store& s, std::string* pgs = nullptr) {
  std::optional<store::Need> all;
  co_await s.read_index([&] {
    all.reset();
    if (pgs) pgs->clear();
    const store::OnodeRef on = s.lookup(short_note_oid());
    if (!on) return;
    all.emplace();
    for (auto& [pg, b] : s.omap_all(*on)) {
      if (pgs) *pgs += (pgs->empty() ? "" : ", ") + pg;
      store::Need n;
      try {
        auto p = b.cbegin();
        decode(n.blocks, p);
        decode(n.keys, p);
        decode(n.bytes, p);
      } catch (const ceph::buffer::error&) {
        continue;  // (not one we know: does not keep the OSD down)
      }
      all->blocks += n.blocks;
      all->keys += n.keys;
      all->bytes += n.bytes;
    }
  });
  co_return all;
}

inline rt::Task<int> forget_short(store::Store& s) {
  store::Txn t;
  t.remove(short_note_oid());
  co_return co_await s.commit(std::move(t));
}

// May the OSD boot? is_short: a note holds. Out, and not to be marked in by the
// boot: no PG gives it a log then, and it can remove those it has.
inline bool may_boot(bool is_short, bool out, bool auto_out, bool noin) {
  return !is_short || (out && (noin || !auto_out));
}

}  // namespace nvosd::osd
