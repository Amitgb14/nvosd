#include "osd/push.h"

#include "include/encoding.h"
#include "store/ceph_txn.h"

namespace nvosd::osd {

bool is_at_version(const PushOp& p, uint64_t version) {
  auto it = p.attrset.find(store::kVersionAttr);
  if (it == p.attrset.end()) return false;
  try {
    uint64_t v;
    auto q = it->second.cbegin();
    ceph::decode(v, q);
    return v == version;
  } catch (const ceph::buffer::error&) {
    return false;
  }
}

void replace_data(const PushOp& p, const coll_t& c, const ghobject_t& o, ceph::os::Transaction& t) {
  t.truncate(c, o, 0);
  uint64_t pos = 0;
  for (auto i = p.data_included.begin(); i != p.data_included.end(); ++i) {
    ceph::bufferlist bl;
    bl.substr_of(p.data, pos, i.get_len());
    pos += i.get_len();
    t.write(c, o, i.get_start(), i.get_len(), bl);
  }
  t.truncate(c, o, p.recovery_info.size);
}

rt::Task<PushOp> read_push(store::Store& store, hobject_t oid, eversion_t v, int* err) {
  *err = 0;
  PushOp p;
  p.soid = oid;
  p.version = v;
  p.recovery_info.soid = oid;
  p.recovery_info.version = v;
  p.before_progress.first = true;
  p.after_progress.data_complete = p.after_progress.omap_complete = true;
  store::OnodeRef on;
  co_await store.read_index([&] {
    p.omap_entries.clear();
    on = store.lookup(oid);
    if (on) p.omap_entries = store.omap_all(*on);
  });
  if (!on) {
    p.attrset[kAbsentAttr];
    co_return p;
  }
  const uint64_t size = on->size;
  p.recovery_info.size = size;
  for (auto& [k, val] : on->xattrs) p.attrset[k] = val;
  ceph::bufferlist ver;
  ceph::encode(uint64_t(on->version), ver);
  p.attrset[store::kVersionAttr] = std::move(ver);
  p.omap_header = on->omap_header;
  interval_set<uint64_t> ranges;
  for (auto& [off, e] : on->extents)
    if (off < size) ranges.union_insert(off, std::min<uint64_t>(e.len, size - off));
  // `on` may change across the read below: everything is copied above.
  if (!ranges.empty()) {
    ceph::bufferlist all;
    int r = co_await store.read_verify(oid, &all);
    if (r == 0 && all.length() != size) r = -EIO;
    if (r < 0) {
      p = PushOp();
      p.soid = oid;
      p.attrset[kAbsentAttr];
      bool there = false;  // else removed while we read it
      co_await store.read_index([&] { there = store.lookup(oid) != nullptr; });
      if (there) {
        p.attrset[kReadErrorAttr];
        *err = r;
      }
      co_return p;
    }
    for (auto i = ranges.begin(); i != ranges.end(); ++i) {
      ceph::bufferlist bl;
      bl.substr_of(all, i.get_start(), i.get_len());
      p.data.claim_append(bl);
    }
  }
  p.data_included = std::move(ranges);
  co_return p;
}

}  // namespace nvosd::osd
