#include "store/staged.h"

#include <algorithm>
#include <set>

#include "include/encoding.h"

namespace nvosd::store {

namespace {

// Beside the OSD's maps, in no PG's collection: an older build, or the removal
// of the PG, does not trip over one that a crash left.
constexpr const char* kPrefix = "nvosd_staged_";
hobject_t staged_name(const char* what, const ghobject_t& meta) {
  return hobject_t(object_t(std::string(kPrefix) + what + "_" + std::to_string(meta.hobj.pool) + "." +
                            std::to_string(meta.hobj.get_hash()) + "." + std::to_string(int(meta.shard_id))),
                   "", CEPH_NOSNAP, 0, -1, "");
}
ghobject_t new_meta(const ghobject_t& meta) { return ghobject_t(staged_name("new", meta)); }
ghobject_t new_list(const ghobject_t& meta) { return ghobject_t(staged_name("list", meta)); }
// The list, once it counts.
ghobject_t live_list(const ghobject_t& meta) { return ghobject_t(staged_name("remove", meta)); }

// The list's keys.
constexpr const char* kMetaKey = "meta";        // whose it is
constexpr const char* kGuardName = "guard";     // meta's guard: the key
constexpr const char* kGuardValue = "guarded";  // and its value
constexpr const char* kObject = "o";            // and a number: an object to remove
std::string object_key(size_t n) {
  char b[24];
  snprintf(b, sizeof b, "%s%016zx", kObject, n);
  return b;
}

// kStagedStep when there is not much space. The store keeps room for a checkpoint after
// each commit, by the number of entries it changes: up to twice the index.
constexpr uint64_t kSmallStep = 512 << 10;

uint64_t pair_bytes(std::string_view k, uint64_t v) { return Txn::kPairBytes + k.size() + v; }

}  // namespace

// (A friend of Txn: it takes transactions apart.)
class StagedCommit {
 public:
  StagedCommit(Store& s, Staged how)
      : s_(s), how_(std::move(how)), step_(std::min(kStagedStep, s.max_record())), left_(s) {}

  static bool changes(const Txn::Op& op, const ghobject_t& o) {
    return !Txn::is_coll_op(op.kind) && (op.oid == o || op.oid2 == o);
  }

  static bool clones(const Txn& txn) {
    return std::any_of(txn.ops_.begin(), txn.ops_.end(), [](auto& op) {
      return op.kind == Txn::kClone || op.kind == Txn::kCloneRange || op.kind == Txn::kRename;
    });
  }

  rt::Task<int> run(Txn txn) {
    const ghobject_t &meta = how_.meta, fresh = new_meta(meta), list = new_list(meta);
    track_ = std::exchange(txn.track, nullptr);
    if (track_ && track_->began == CommitTrack::Time{}) track_->began = CommitTrack::Clock::now();
    joined_ = std::exchange(txn.joined, {});
    for (auto& t : joined_)
      if (t->began == CommitTrack::Time{}) t->began = CommitTrack::Clock::now();
    clones_ = clones(txn);
    // A PG log counts from here on: others leave free what it has to write. (Not a small one: that
    // goes in one, or not at all.) What the last try has read is known.
    const uint64_t bytes = txn.record_bound();
    const bool changes_meta = std::any_of(txn.ops_.begin(), txn.ops_.end(), [&](auto& op) { return changes(op, meta); });
    const bool known = how_.old_keys && *how_.old_keys;
    // Those that others may try at the same time count together as in line below.
    const auto beside_others = [&](const OldKeys& old) {
      const uint64_t all = bytes + old.stay, adds = kOmapKeeps * (all - std::min(all, old.all));
      left_.set(adds, kOmapTakes * all - adds);
    };
    if (changes_meta && !how_.small) {
      if (known) beside_others(**how_.old_keys);
      else to_write(bytes);
      if (how_.counts) how_.counts();
    }
    // Only the store knows how large the record is, and it says so before it
    // changes anything. (No space for all at once: in steps there may be.)
    int whole = -E2BIG;
    if (how_.try_whole) whole = co_await commit_new(txn, true);
    if (whole != -E2BIG && whole != -ENOSPC) co_return whole;
    if (whole == -ENOSPC && how_.small) co_return whole;
    if (!changes_meta) co_return whole;  // (a large push, say)
    // One at a time, to the end of the removals: each has its second copy until
    // its switch, and many at once would refuse each other for want of space, at
    // each start of the OSD again. Whoever has the turn waits only for the store.
    // (In line for its turn it counts not in full: only one is written at a time. But
    // what those before it add must not take what it needs then, so that counts for the largest.)
    // The old keys that stay are written again. How much that is only the disk knows. It says so
    // until it is read (Store::staged_unknown()): with many keys that takes a while.
    bool waited = s_.staged_turn().locked();
    left_.unknown(!known);
    const OldKeys old = co_await bytes_of(txn.ops_);
    left_.unknown(false);
    if (how_.old_keys) *how_.old_keys = old;
    const uint64_t all = bytes + old.stay;
    waited |= s_.staged_turn().locked();  // (the one before it may have ended meanwhile)
    if (waited) beside_others(old);
    co_await s_.take_staged_turn(track_.get());
    const Turn turn(s_.staged_turn());
    to_write(all);
    if (waited && whole == -ENOSPC) {  // those before may have made room
      whole = co_await commit_new(txn, true);
      if (whole != -E2BIG && whole != -ENOSPC) co_return whole;
    }
    // The new meta and the list, in pages half full, take some three times txn.
    const StoreStats st = s_.stats();
    const uint64_t more = kOmapTakes * bytes, used = st.data_bytes_used + st.index_bytes;
    tight_ = used + more + 2 * (st.index_bytes + more) > st.data_bytes_total;
    if (tight_) step_ = std::min(step_, kSmallStep);
    if (!split(txn)) co_return whole;
    if (how_.begins) how_.begins();
    // First what may be there from before; and once this is committed, so is
    // all that was called before it: meta is as txn is to find it.
    {
      Txn t;
      t.remove(fresh);
      t.remove(list);
      t.touch(fresh);
      if (int r = co_await commit(std::move(t), false); r < 0) co_return r;
    }
    int r = co_await build(fresh);
    if (r == 0 && !removals_.empty()) r = co_await build_list(list);
    if (r == 0) {
      Txn t = std::move(rest_);
      t.remove(meta);
      t.rename(fresh, meta);
      if (removals_.empty()) {
        t.on_applied = std::move(on_applied_);
      } else {
        t.omap_rmkeys(meta, {how_.guard});
        t.rename(list, live_list(meta));
      }
      r = co_await commit(std::move(t), removals_.empty());
    }
    if (r < 0) {
      if (r != -ECANCELED) {
        Txn t;
        t.remove(fresh);
        t.remove(list);
        co_await submit(std::move(t), false);  // (if not: the next start does)
      }
      co_return r;
    }
    to_write(0);
    if (!removals_.empty()) co_return co_await work_off(live_list(meta));
    co_return 0;
  }

  static Txn join(std::vector<Txn> txns, const ghobject_t& meta,
                  const std::vector<std::pair<std::string, std::string>>& ranges,
                  const std::function<void(const std::string&, ceph::bufferlist&)>& edit);

  // Removes the objects on the list, then the list, and gives meta its guard back.
  rt::Task<int> work_off(ghobject_t list) {
    size_t most = SIZE_MAX;  // objects at a time
    for (;;) {
      ghobject_t meta;
      ceph::bufferlist guard;
      std::string guard_name;
      std::vector<std::pair<std::string, ghobject_t>> objects;
      bool more = false, whole = false;
      int bad = 0;
      co_await read([&] {
        objects.clear();
        guard.clear();
        more = whole = false;
        bad = 0;
        const OnodeRef on = s_.lookup(list);
        ceph::bufferlist m, n;
        if (!on || !s_.omap_get(*on, kMetaKey, &m)) return;
        try {
          auto p = m.cbegin();
          decode(meta, p);
          if (s_.omap_get(*on, kGuardName, &n)) {
            guard_name = n.to_str();
            whole = s_.omap_get(*on, kGuardValue, &guard);
          }
          // Is it still the PG that this is about? See recover_staged().
          const OnodeRef mo = s_.lookup(meta);
          ceph::bufferlist now;
          if (!mo || s_.omap_get(*mo, guard_name, &now)) {
            whole = false;
            return;
          }
          uint64_t bytes = Txn::kRecordBase;
          s_.omap_scan(*on, kObject, false, [&](std::string_view k, std::string_view v) {
            ceph::bufferlist b;
            b.append(v);
            ghobject_t o;
            auto q = b.cbegin();
            decode(o, q);
            bytes += Txn::op_bytes(o) + pair_bytes(k, 0);
            if (!objects.empty() && (bytes > step_ / 2 || objects.size() >= most)) {
              more = true;
              return false;
            }
            objects.emplace_back(std::string(k), std::move(o));
            return true;
          });
        } catch (const ceph::buffer::error&) {
          bad = -EIO;
        }
      });
      if (bad) co_return bad;
      Txn t;
      std::vector<std::string> done;
      for (auto& [k, o] : objects) {
        t.remove(o);
        done.push_back(k);
      }
      if (more) {
        t.omap_rmkeys(list, std::move(done));
      } else {
        t.remove(list);
        if (whole) t.omap_setkeys(meta, {{guard_name, guard}});
        t.on_applied = on_applied_;
      }
      int r = -ENOSPC;
      if (!how_.refuse_removal || !how_.refuse_removal()) r = co_await commit(std::move(t), !more);
      // Others can have filled the store since the list was made. It takes
      // removals then too, but not many at once.
      if (r == -ENOSPC && objects.size() > 1) {
        most = objects.size() / 2;
        continue;
      }
      if (r == -ENOSPC && how_.again) {
        const bool again = co_await s_.space_for_commit(how_.again, track_.get());
        if (again) continue;
      }
      if (r < 0) co_return r;
      if (!more) co_return 0;
    }
  }

 private:
  struct Turn {  // given back whichever way run() ends
    explicit Turn(rt::Mutex& m) : m(m) {}
    ~Turn() { m.unlock(); }
    Turn(const Turn&) = delete;
    rt::Mutex& m;
  };

  // last: the one with which all of txn is in effect.
  rt::Task<int> submit(Txn t, bool last) {
    t.track = track_;
    t.step = !last;
    const int r = co_await s_.commit(std::move(t));
    if (last && track_ && track_->applied != CommitTrack::Time{}) track_->clones = clones_;  // not our own renames
    if (last && track_)
      for (auto& j : joined_) {
        j->applied = track_->applied;
        j->written = track_->written;
        j->durable = track_->durable;
        j->beside_ckpt = track_->beside_ckpt;
      }
    co_return r;
  }
  // The index, for a commit: it counts as its wait.
  rt::Task<void> read(std::function<void()> fn) { return s_.read_for_commit(std::move(fn), track_.get()); }
  // What adds the new omap: all of txn at once, or a step of the second copy.
  rt::Task<int> commit_new(Txn t, bool whole = false) {
    if (how_.leave) {
      const Need n = co_await s_.need(t, true, track_.get());
      // (What only frees need not ask, and must not: it would wait for all that is announced.)
      if (!n.frees()) {
        Need all = n;
        all.blocks += (how_.leave() + 4095) / 4096;
        if (how_.into_slack) all.into_slack = how_.into_slack() / 4096;
        if (int r = co_await s_.admit(all, true, track_.get()); r < 0) co_return r;
      }
      t.need = n;
    }
    co_return co_await submit(std::move(t), whole);
  }
  rt::Task<int> commit_step(Txn t) {
    int r = co_await commit_new(std::move(t));
    if (r == 0 && how_.after_commit && !how_.after_commit()) r = -ECANCELED;
    co_return r;
  }
  rt::Task<int> commit(Txn t, bool last) {
    int r = co_await submit(std::move(t), last);
    if (r == 0 && how_.after_commit && !how_.after_commit()) r = -ECANCELED;
    co_return r;
  }

  // txn into the changes to meta, the removals to do later (only if they must),
  // and the rest, which goes with the switch. False: that is too large.
  bool split(Txn& txn) {
    on_applied_ = std::move(txn.on_applied);
    std::map<ghobject_t, int> uses;
    bool empties = false;  // a collection that is removed must be empty by then
    for (auto& op : txn.ops_) {
      if (Txn::is_coll_op(op.kind)) {
        empties |= op.kind == Txn::kRmColl || op.kind == Txn::kMergeColl;
        continue;
      }
      ++uses[op.oid];
      if (op.kind == Txn::kClone || op.kind == Txn::kCloneRange || op.kind == Txn::kRename) ++uses[op.oid2];
    }
    for (auto& op : txn.ops_) {
      if (!changes(op, how_.meta)) {
        rest_.ops_.push_back(std::move(op));
        continue;
      }
      switch (op.kind) {
        case Txn::kTouch: case Txn::kOmapSet: case Txn::kOmapRm: case Txn::kOmapRmRange: case Txn::kOmapClear:
        case Txn::kOmapHeader: case Txn::kSetAttr: case Txn::kRmAttr: case Txn::kRmAttrs: case Txn::kVersion:
          meta_.push_back(std::move(op));
          break;
        default:
          return false;  // not what this is for
      }
    }
    if (meta_.empty()) return false;
    Txn names;  // what the switch adds
    names.remove(how_.meta);
    names.rename(new_meta(how_.meta), how_.meta);
    names.omap_rmkeys(how_.meta, {how_.guard});
    names.rename(new_list(how_.meta), live_list(how_.meta));
    const uint64_t most = s_.max_record() - std::min(names.record_bound() - Txn::kRecordBase, s_.max_record());
    const bool fits = rest_.record_bound() <= most;
    if (fits && (!tight_ || empties)) return true;
    if (empties) return false;
    std::vector<Txn::Op> stay;
    for (auto& op : rest_.ops_) {
      // Only an object that nothing else in txn is about can go later.
      if (op.kind == Txn::kRemove && uses[op.oid] == 1) removals_.push_back(op.oid);
      else stay.push_back(std::move(op));
    }
    rest_.ops_ = std::move(stay);
    return rest_.record_bound() <= most;
  }

  // Transactions that set keys of `o`, of step_ each.
  struct Pairs {
    StagedCommit& c;
    ghobject_t o;
    std::map<std::string, ceph::bufferlist> kv = {};
    uint64_t bytes = 0;

    uint64_t base() const { return Txn::kRecordBase + Txn::op_bytes(o) + Txn::op_bytes(ghobject_t()); }
    bool full(std::string_view k, uint64_t v) const {
      return !kv.empty() && base() + bytes + pair_bytes(k, v) > c.step_;
    }
    rt::Task<int> flush() {
      if (kv.empty()) co_return 0;
      Txn t;
      t.omap_setkeys(o, std::exchange(kv, {}));
      const uint64_t n = std::exchange(bytes, 0);
      const int r = co_await c.commit_step(std::move(t));
      if (r == 0) c.to_write(c.to_write_ - std::min(c.to_write_, n));
      co_return r;
    }
    rt::Task<int> add(std::string k, ceph::bufferlist v) {
      if (full(k, v.length()))
        if (int r = co_await flush(); r < 0) co_return r;
      bytes += pair_bytes(k, v.length());
      kv[std::move(k)] = std::move(v);
      co_return 0;
    }
  };

  void to_write(uint64_t bytes) {
    to_write_ = bytes;
    left_.set(kOmapTakes * bytes);
  }

  // Which keys of meta stay as they are.
  struct Stays {
    std::set<std::string, std::less<>> changed;
    std::vector<std::pair<std::string, std::string>> gone;  // ranges
    bool cleared = false;

    Stays(const std::vector<Txn::Op>& ops, const ghobject_t& meta) {
      for (auto& op : ops) {
        if (!changes(op, meta)) continue;
        if (op.kind == Txn::kOmapSet || op.kind == Txn::kOmapRm)
          for (auto& [k, v] : op.kv) changed.insert(k);
        if (op.kind == Txn::kOmapRmRange) gone.emplace_back(op.name, op.name2);
        cleared |= op.kind == Txn::kOmapClear;
      }
    }
    bool operator()(std::string_view k) const {
      return !cleared && !changed.contains(k) &&
             std::none_of(gone.begin(), gone.end(), [&](auto& g) { return k >= g.first && k < g.second; });
    }
  };
  // Of meta, for `ops`.
  rt::Task<OldKeys> bytes_of(const std::vector<Txn::Op>& ops) {
    const Stays stays(ops, how_.meta);
    OldKeys bytes;
    std::string at;
    for (bool first = true, more = true; more; first = false) {
      OldKeys here;
      std::string last;
      co_await read([&] {
        more = false;
        here = {};
        uint64_t seen = 0;
        const OnodeRef on = s_.lookup(how_.meta);
        if (!on) return;
        s_.omap_scan(*on, at, !first, [&](std::string_view k, std::string_view v) {
          if (++seen > kScan) {
            more = true;
            return false;
          }
          last = k;
          here.all += pair_bytes(k, v.size());
          if (stays(k)) here.stay += pair_bytes(k, v.size());
          return true;
        });
      });
      bytes.all += here.all;
      bytes.stay += here.stay;
      at = std::move(last);
    }
    co_return bytes;
  }

  // `fresh`: meta as txn leaves it. First what it has and txn does not change.
  rt::Task<int> build(ghobject_t fresh) {
    const Stays kept(meta_, how_.meta);
    bool there = false;
    Txn attrs;
    uint64_t size = 0;
    co_await read([&] {
      attrs = Txn();
      const OnodeRef on = s_.lookup(how_.meta);
      there = on != nullptr;
      if (!on) return;
      size = on->size;
      for (auto& [k, v] : on->xattrs) attrs.setattr(fresh, k, v);
      if (on->omap_header.length()) attrs.omap_setheader(fresh, on->omap_header);
      attrs.set_version(fresh, on->version);
    });
    if (size) co_return -E2BIG;  // it has data: not what this is for
    if (there)
      if (int r = co_await commit_step(std::move(attrs)); r < 0) co_return r;
    std::string at;
    for (bool first = true, more = there && !kept.cleared; more; first = false) {
      Pairs p{*this, fresh};
      std::string last;
      co_await read([&] {
        p.kv.clear();
        p.bytes = 0;
        more = false;
        uint64_t seen = 0;
        const OnodeRef on = s_.lookup(how_.meta);
        s_.omap_scan(*on, at, !first, [&](std::string_view k, std::string_view v) {
          if (++seen > kScan || p.full(k, v.size())) {
            more = true;
            return false;
          }
          last = k;
          if (!kept(k)) return true;
          ceph::bufferlist b;
          b.append(v);
          p.bytes += pair_bytes(k, v.size());
          p.kv.emplace(std::string(k), std::move(b));
          return true;
        });
      });
      at = std::move(last);
      if (int r = co_await p.flush(); r < 0) co_return r;
    }
    // Then its changes, in their order.
    for (auto& op : meta_) {
      if (op.kind == Txn::kOmapSet) {
        Pairs p{*this, fresh};
        for (auto& [k, v] : op.kv)
          if (int r = co_await p.add(k, std::move(v)); r < 0) co_return r;
        if (int r = co_await p.flush(); r < 0) co_return r;
        continue;
      }
      if (op.kind == Txn::kTouch) continue;
      op.oid = fresh;
      if (op.kind == Txn::kOmapRm) {  // (keys of any number)
        while (!op.kv.empty()) {
          std::vector<std::string> keys;
          uint64_t bytes = Txn::kRecordBase + Txn::op_bytes(fresh);
          while (!op.kv.empty() && (keys.empty() || bytes + pair_bytes(op.kv.begin()->first, 0) <= step_)) {
            bytes += pair_bytes(op.kv.begin()->first, 0);
            keys.push_back(op.kv.begin()->first);
            op.kv.erase(op.kv.begin());
          }
          Txn t;
          t.omap_rmkeys(fresh, std::move(keys));
          if (int r = co_await commit_step(std::move(t)); r < 0) co_return r;
        }
        continue;
      }
      Txn t;
      t.ops_.push_back(std::move(op));
      if (int r = co_await commit_step(std::move(t)); r < 0) co_return r;
    }
    co_return 0;
  }

  // The list, from fresh's guard and removals_.
  rt::Task<int> build_list(ghobject_t list) {
    ceph::bufferlist guard;
    bool have = false;
    co_await read([&] {
      guard.clear();
      have = s_.omap_get(*s_.lookup(new_meta(how_.meta)), how_.guard, &guard);
    });
    Pairs p{*this, list};
    ceph::bufferlist m, n;
    encode(how_.meta, m);
    n.append(how_.guard);
    if (int r = co_await p.add(kMetaKey, m); r < 0) co_return r;
    if (int r = co_await p.add(kGuardName, n); r < 0) co_return r;
    if (have)
      if (int r = co_await p.add(kGuardValue, guard); r < 0) co_return r;
    for (size_t i = 0; i < removals_.size(); ++i) {
      ceph::bufferlist b;
      encode(removals_[i], b);
      if (int r = co_await p.add(object_key(i), std::move(b)); r < 0) co_return r;
    }
    co_return co_await p.flush();
  }

  static constexpr uint64_t kScan = 4096;  // keys looked at without a pause
  Store& s_;
  Staged how_;
  uint64_t step_;
  Store::StagedLeft left_;
  uint64_t to_write_ = 0;
  bool tight_ = false;  // not much space: small transactions, and removals later
  std::vector<Txn::Op> meta_;
  std::vector<ghobject_t> removals_;
  Txn rest_;
  std::function<void()> on_applied_;
  std::shared_ptr<CommitTrack> track_;
  std::vector<std::shared_ptr<CommitTrack>> joined_;
  bool clones_ = false;  // txn does
};

Txn StagedCommit::join(std::vector<Txn> txns, const ghobject_t& meta,
                       const std::vector<std::pair<std::string, std::string>>& ranges,
                       const std::function<void(const std::string&, ceph::bufferlist&)>& edit) {
  Txn out;
  for (auto& [first, last] : ranges) out.omap_rmkeyrange(meta, first, last);
  std::vector<std::function<void()>> applied;
  for (auto& t : txns) {
    // The first record is that of the whole, the others get its times.
    if (t.track) {
      t.track->clones = clones(t);
      if (out.track) out.joined.push_back(std::move(t.track));
      else out.track = std::move(t.track);
    }
    for (auto& j : t.joined) out.joined.push_back(std::move(j));
    if (t.on_applied) applied.push_back(std::move(t.on_applied));
    for (auto& op : t.ops_) {
      if (op.kind == Txn::kOmapSet && op.oid == meta) {
        std::erase_if(op.kv, [&](auto& kv) {
          return std::any_of(ranges.begin(), ranges.end(),
                             [&](auto& g) { return kv.first >= g.first && kv.first < g.second; });
        });
        if (edit)
          for (auto& [k, v] : op.kv) edit(k, v);
      }
      out.ops_.push_back(std::move(op));
    }
  }
  if (!applied.empty())
    out.on_applied = [applied = std::move(applied)] {
      for (auto& f : applied) f();
    };
  return out;
}

Txn join_without(std::vector<Txn> txns, const ghobject_t& meta,
                 const std::vector<std::pair<std::string, std::string>>& ranges,
                 const std::function<void(const std::string&, ceph::bufferlist&)>& edit) {
  return StagedCommit::join(std::move(txns), meta, ranges, edit);
}

bool too_large(const Store& s, const Txn& txn) { return txn.record_bound() > s.max_record(); }

rt::Task<int> commit_staged(Store& s, Txn txn, Staged how) {
  StagedCommit c(s, std::move(how));
  co_return co_await c.run(std::move(txn));
}

rt::Task<int> recover_staged(Store& s) {
  const hobject_t end(object_t(), "", 0, 0, 0, "");
  std::vector<hobject_t> found;
  for (hobject_t next(object_t(), "", 0, 0, -1, ""); next < end;)
    for (auto& o : co_await s.list(next, end, 256, &next))
      if (o.oid.name.starts_with(kPrefix)) found.push_back(o);
  const std::string live = std::string(kPrefix) + "remove_";
  for (auto& o : found) {
    int r;
    if (o.oid.name.starts_with(live)) {
      StagedCommit c(s, {});
      r = co_await c.work_off(ghobject_t(o));
    } else {
      Txn t;
      t.remove(o);
      r = co_await s.commit(std::move(t));
    }
    if (r < 0) co_return r;
  }
  co_return int(found.size());
}

}  // namespace nvosd::store
