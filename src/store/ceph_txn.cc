#include "store/ceph_txn.h"
#include "store/index.h"

namespace nvosd::store {

int from_ceph(ceph::os::Transaction& t, Txn* out, std::string* err) {
  using T = ceph::os::Transaction;
  auto i = t.begin();
  while (i.have_op()) {
    T::Op* op = i.decode_op();
    switch (op->op) {
      case T::OP_NOP:
        break;
      case T::OP_MKCOLL:
        out->create_collection(i.get_cid(op->cid), op->split_bits);
        break;
      case T::OP_RMCOLL:
        out->remove_collection(i.get_cid(op->cid));
        break;
      case T::OP_COLL_SET_BITS:
        out->set_collection_bits(i.get_cid(op->cid), op->split_bits);
        break;
      case T::OP_SPLIT_COLLECTION2:
        out->split_collection(i.get_cid(op->cid), op->split_bits, i.get_cid(op->dest_cid));
        break;
      case T::OP_MERGE_COLLECTION:
        out->merge_collection(i.get_cid(op->cid), i.get_cid(op->dest_cid), op->split_bits);
        break;
      case T::OP_CLONERANGE2:
        out->clone_range(i.get_oid(op->oid), i.get_oid(op->dest_oid), op->off, op->len, op->dest_off);
        break;
      // Objects are not stored per collection: a move between collections
      // is a rename (BlueStore, too, takes only moves within one).
      case T::OP_COLL_MOVE_RENAME:
      case T::OP_TRY_RENAME:
        out->rename(i.get_oid(op->oid), i.get_oid(op->dest_oid));
        break;
      case T::OP_COLL_HINT: {
        ceph::bufferlist hint;  // carries data: consume it
        i.decode_bl(hint);
        break;
      }
      case T::OP_SETALLOCHINT:
        break;
      case T::OP_CREATE:
      case T::OP_TOUCH:
        out->touch(i.get_oid(op->oid));
        break;
      case T::OP_WRITE: {
        ceph::bufferlist bl;
        i.decode_bl(bl);
        out->write(i.get_oid(op->oid), op->off, std::move(bl));
        break;
      }
      case T::OP_ZERO: {
        ceph::bufferlist z;
        z.append_zero(op->len);
        out->write(i.get_oid(op->oid), op->off, std::move(z));
        break;
      }
      case T::OP_TRUNCATE:
        out->truncate(i.get_oid(op->oid), op->off);
        break;
      case T::OP_REMOVE:
        out->remove(i.get_oid(op->oid));
        break;
      case T::OP_CLONE:
        out->clone(i.get_oid(op->oid), i.get_oid(op->dest_oid));
        break;
      case T::OP_SETATTR: {
        std::string name = i.decode_string();
        ceph::bufferlist bl;
        i.decode_bl(bl);
        const ghobject_t& o = i.get_oid(op->oid);
        if (name == kVersionAttr) {
          uint64_t v;
          auto p = bl.cbegin();
          ceph::decode(v, p);
          out->set_version(o, v);
        } else {
          out->setattr(o, std::move(name), std::move(bl));
        }
        break;
      }
      case T::OP_SETATTRS: {
        std::map<std::string, ceph::bufferlist> aset;
        i.decode_attrset(aset);
        const ghobject_t& o = i.get_oid(op->oid);
        for (auto& [k, v] : aset) {
          if (k == kVersionAttr) {
            uint64_t ver;
            auto p = v.cbegin();
            ceph::decode(ver, p);
            out->set_version(o, ver);
          } else {
            out->setattr(o, k, std::move(v));
          }
        }
        break;
      }
      case T::OP_RMATTR:
        out->rmattr(i.get_oid(op->oid), i.decode_string());
        break;
      case T::OP_RMATTRS:
        out->rmattrs(i.get_oid(op->oid));
        break;
      case T::OP_OMAP_CLEAR:
        out->omap_clear(i.get_oid(op->oid));
        break;
      case T::OP_OMAP_SETKEYS: {
        std::map<std::string, ceph::bufferlist> kv;
        i.decode_attrset(kv);
        out->omap_setkeys(i.get_oid(op->oid), std::move(kv));
        break;
      }
      case T::OP_OMAP_RMKEYS: {
        std::set<std::string> keys;
        i.decode_keyset(keys);
        out->omap_rmkeys(i.get_oid(op->oid), {keys.begin(), keys.end()});
        break;
      }
      case T::OP_OMAP_RMKEYRANGE: {
        std::string first = i.decode_string();
        std::string last = i.decode_string();
        out->omap_rmkeyrange(i.get_oid(op->oid), std::move(first), std::move(last));
        break;
      }
      case T::OP_OMAP_SETHEADER: {
        ceph::bufferlist bl;
        i.decode_bl(bl);
        out->omap_setheader(i.get_oid(op->oid), std::move(bl));
        break;
      }
      default:
        if (err) *err = "unsupported transaction op " + std::to_string(op->op);
        return -EOPNOTSUPP;
    }
  }
  return 0;
}

bool fits_in_record(ceph::os::Transaction& t, uint64_t max) {
  using T = ceph::os::Transaction;
  // Too high, from what the transaction says of itself: as if each op were on
  // the object with the longest name, and part of the written data in the log.
  uint64_t longest = Txn::op_bytes(ghobject_t());
  for (auto& [o, n] : t.get_object_index()) longest = std::max(longest, Txn::op_bytes(o));
  uint64_t bound = Txn::kRecordBase + t.get_encoded_bytes() + 2 * longest * t.get_num_ops();
  bool known = true;
  for (auto i = t.begin(); i.have_op() && known && bound <= max;) {
    const T::Op* op = i.decode_op();
    if (op->op == T::OP_WRITE || op->op == T::OP_ZERO)
      bound += (op->len / 4096 + 1) * (longest + 4);
    known = op->op != T::OP_SETATTRS;  // an entry for each attr
  }
  if (known && bound <= max) return true;
  Txn txn;
  return from_ceph(t, &txn, nullptr) == 0 && txn.record_bound() <= max;
}

Need need_at_most(ceph::os::Transaction& t) {
  using T = ceph::os::Transaction;
  Need n;
  uint64_t data = 0;
  bool omap = false, attrs = false;
  for (auto i = t.begin(); i.have_op();) {
    const T::Op* op = i.decode_op();
    ++n.keys;
    switch (op->op) {
      case T::OP_WRITE: case T::OP_ZERO:
        n.blocks += op->len / 4096 + 2;
        if (op->op == T::OP_WRITE) data += op->len;
        break;
      case T::OP_CLONE: case T::OP_CLONERANGE2:
        n.clones = n.creates = true;
        n.blocks = UINT64_MAX / 8192;
        return n;
      case T::OP_REMOVE:
        n.removes = n.drops = true;
        break;
      case T::OP_TOUCH: case T::OP_CREATE:
        n.creates = true;
        break;
      case T::OP_SETATTR: case T::OP_SETATTRS:
        attrs = true;
        break;
      case T::OP_OMAP_SETHEADER:
        n.puts_omap = true;
        break;
      case T::OP_OMAP_RMKEYS: case T::OP_OMAP_RMKEYRANGE:
        n.removes = omap = true;
        break;
      case T::OP_OMAP_SETKEYS:
        n.puts_omap = omap = true;
        break;
      default:
        break;
    }
  }
  const uint64_t all = t.get_num_bytes(), rest = all - std::min(all, data);
  n.large = n.keys + rest / 4000;
  n.largest = n.longest = n.long_bytes = rest;  // (it may all be one key)
  n.longs = rest / Index::kShortKey + 1;
  if (omap) n.keys += rest / 8;  // each key has two lengths in it, at least
  n.bytes = rest + data / 1024;  // (with the checksums)
  if (attrs || n.puts_omap) n.puts = std::max<uint64_t>(1, rest);
  return n;
}

}  // namespace nvosd::store
