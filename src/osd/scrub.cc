// Scrub: the primary compares every object's copies across the acting set,
// chunk by chunk, as Ceph's scrubber does (with its MOSDRepScrub and
// MOSDRepScrubMap messages and ScrubMap):
// - shallow: which objects exist, sizes, versions, xattrs;
// - deep: also a crc32c of each copy's data and of its omap.
// Writes to the chunk being compared wait (and the ones in flight finish
// first), so every copy is compared at the same version. A copy that
// differs from the majority (ties: the primary's) is an error; repair
// replaces it with an authoritative copy, through the recovery pushes.
#include <algorithm>
#include <iostream>

#include "include/Context.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/pg.h"
#include "store/ceph_txn.h"
#include "store/store.h"

namespace nvosd::osd {

namespace {
constexpr uint32_t kScrubChunk = 64;

bool is_pgmeta_obj(const hobject_t& o) { return o.pool >= 0 && o.oid.name.empty(); }

// What must match across copies.
struct Signature {
  bool exists = false;
  uint64_t size = 0;
  std::map<std::string, ceph::bufferlist, std::less<>> attrs;
  bool deep = false;
  uint32_t digest = 0, omap_digest = 0;
  bool operator==(const Signature& o) const {
    if (exists != o.exists) return false;
    if (!exists) return true;
    if (size != o.size || attrs.size() != o.attrs.size()) return false;
    for (auto& [k, v] : attrs) {
      auto it = o.attrs.find(k);
      if (it == o.attrs.end() || !it->second.contents_equal(v)) return false;
    }
    return !deep || (digest == o.digest && omap_digest == o.omap_digest);
  }
};

Signature sig_of(const ScrubMap& m, const hobject_t& o, bool deep) {
  Signature s;
  auto it = m.objects.find(o);
  if (it == m.objects.end()) return s;
  s.exists = true;
  s.size = it->second.size;
  s.attrs = it->second.attrs;
  s.deep = deep;
  s.digest = it->second.digest;
  s.omap_digest = it->second.omap_digest;
  return s;
}

// What differs, for the cluster log.
std::string diff(const Signature& a, const Signature& auth) {
  if (!a.exists) return "missing";
  if (!auth.exists) return "should not exist";
  std::string out;
  if (a.size != auth.size) out += "size " + std::to_string(a.size) + " != " + std::to_string(auth.size) + "; ";
  for (auto& [k, v] : auth.attrs) {
    auto it = a.attrs.find(k);
    if (it == a.attrs.end()) out += "attr " + k + " missing; ";
    else if (!it->second.contents_equal(v)) out += "attr " + k + " differs; ";
  }
  for (auto& [k, v] : a.attrs)
    if (!auth.attrs.count(k)) out += "extra attr " + k + "; ";
  if (a.deep && a.digest != auth.digest) out += "data digest differs; ";
  if (a.deep && a.omap_digest != auth.omap_digest) out += "omap digest differs; ";
  return out;
}
}  // namespace

// ------------------------------------------------------------ requests

void PG::request_scrub(bool deep, bool repair) {
  scrub_queued_ = true;
  scrub_deep_queued_ = scrub_deep_queued_ || deep || repair;
  scrub_repair_queued_ = scrub_repair_queued_ || repair;
}

bool PG::maybe_start_scrub(utime_t now) {
  if (scrub_active_ || !ps_.is_primary() || !ps_.is_active() || !ps_.is_clean()) return false;
  const auto& h = ps_.get_info().history;
  auto* cct = osd_.cct();
  bool deep = false, repair = false;
  if (scrub_queued_) {
    deep = scrub_deep_queued_;
    repair = scrub_repair_queued_;
  } else if (double(now - h.last_deep_scrub_stamp) > cct->_conf->osd_deep_scrub_interval) {
    deep = true;
  } else if (double(now - h.last_scrub_stamp) <= cct->_conf->osd_scrub_min_interval) {
    return false;
  }
  scrub_queued_ = scrub_deep_queued_ = scrub_repair_queued_ = false;
  scrub_active_ = true;
  rt::spawn(scrub_loop(deep, repair));
  return true;
}

bool PG::scrub_blocks(const hobject_t& oid) const {
  return scrub_range_done_ && scrub_begin_ <= oid && oid < scrub_end_;
}

rt::Task<void> PG::wait_scrub_range() {
  if (auto ev = scrub_range_done_) co_await ev->wait();
}

void PG::write_started(const hobject_t& oid) { writes_inflight_.insert(oid); }
void PG::write_finished(const hobject_t& oid) {
  if (auto it = writes_inflight_.find(oid); it != writes_inflight_.end()) writes_inflight_.erase(it);
}

// ------------------------------------------------------------ maps

rt::Task<ScrubMap> PG::build_scrub_map(hobject_t start, hobject_t end, bool deep) {
  Osd* osd = &osd_;
  store::Store& store = osd->store();
  auto alive = alive_;
  ScrubMap map;
  std::vector<hobject_t> objs;
  for (hobject_t next = start; next < end;)
    for (auto& o : store.list_range(next, end, 1024, &next))
      if (!is_pgmeta_obj(o)) objs.push_back(o);
  for (auto& o : objs) {
    const store::Onode* on = store.lookup(o);
    if (!on) continue;
    ScrubMap::object so;
    so.size = on->size;
    for (auto& [k, v] : on->xattrs) so.attrs[k] = v;
    ceph::bufferlist ver;
    ceph::encode(uint64_t(on->version), ver);
    so.attrs[store::kVersionAttr] = std::move(ver);
    if (deep) {
      uint32_t oc = on->omap_header.crc32c(-1);
      for (auto& [k, v] : on->omap) {
        oc = ceph_crc32c(oc, (const unsigned char*)k.data(), k.size());
        oc = v.crc32c(oc);
      }
      so.omap_digest = oc;
      so.omap_digest_present = true;
      uint64_t size = on->size;
      ceph::bufferlist data;
      int r = size ? co_await store.read(o, 0, size, &data) : 0;
      if (!*alive) co_return map;
      if (r < 0 || data.length() != size) {
        so.read_error = true;
      } else {
        so.digest = data.crc32c(-1);
        so.digest_present = true;
      }
    }
    map.objects[o] = std::move(so);
  }
  co_return map;
}

void PG::handle_rep_scrub(ceph::ref_t<MOSDRepScrub> m) {
  if (deleted_ || m->map_epoch < ps_.get_info().history.same_interval_since) return;
  int primary = m->get_source().num();
  if (ps_.get_primary().osd != primary) return;
  auto alive = alive_;
  rt::spawn_fn([this, alive, m, primary]() -> rt::Task<void> {
    ScrubMap map = co_await build_scrub_map(m->start, m->end, m->deep);
    if (!*alive) co_return;
    auto r = ceph::make_message<MOSDRepScrubMap>(spg_t(pgid_.pgid, ps_.get_primary().shard),
                                                 get_osdmap_epoch(), whoami_);
    map.encode(r->get_data());
    osd_.send_to_osd(primary, r);
  });
}

void PG::handle_rep_scrub_map(ceph::ref_t<MOSDRepScrubMap> m) {
  deliver({kScrubMap, m->from.osd, hobject_t()}, m);
}

// ------------------------------------------------------------ the scrub

rt::Task<void> PG::scrub_loop(bool deep, bool repair) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  Osd* osd = &osd_;
  store::Store& store = osd->store();
  utime_t t0 = ceph_clock_now();
  uint64_t state = PG_STATE_SCRUBBING | (deep ? PG_STATE_DEEP_SCRUB : 0) |
                   (repair ? PG_STATE_REPAIR : 0);
  ps_.state_set(state);
  publish_stats_to_osd();
  auto finish = [&](bool done) {
    scrub_active_ = false;
    if (auto ev = std::exchange(scrub_range_done_, nullptr)) ev->set();
    ps_.state_clear(PG_STATE_SCRUBBING | PG_STATE_DEEP_SCRUB | PG_STATE_REPAIR);
    if (!done) publish_stats_to_osd();
  };

  const pg_pool_t& pool = ps_.get_pgpool().info;
  const hobject_t pg_begin = pgid_.pgid.get_hobj_start();
  const hobject_t pg_end = pg_objects_end(pgid_.pgid, pool.get_pg_num());
  std::vector<pg_shard_t> shards(ps_.get_acting_recovery_backfill().begin(),
                                 ps_.get_acting_recovery_backfill().end());
  uint64_t shallow_errors = 0, deep_errors = 0, fixed = 0, objects = 0;
  for (hobject_t start = pg_begin; start < pg_end;) {
    hobject_t end;
    store.list_range(start, pg_end, kScrubChunk, &end);
    // Block writes to [start, end), then wait for those in flight.
    scrub_begin_ = start;
    scrub_end_ = end;
    scrub_range_done_ = std::make_shared<rt::Event>();
    for (;;) {
      auto it = writes_inflight_.lower_bound(start);
      if (it == writes_inflight_.end() || !(*it < end)) break;
      co_await osd->reactor().sleep_for(std::chrono::milliseconds(1));
      if (!live()) break;
    }
    if (!live()) {
      if (*alive) finish(false);
      co_return;
    }
    // Every copy's map of the chunk.
    for (auto& s : shards)
      if (s != whoami_)
        osd->send_to_osd(s.osd, ceph::make_message<MOSDRepScrub>(
                                    spg_t(pgid_.pgid, s.shard), ps_.get_info().last_update,
                                    get_osdmap_epoch(), ps_.get_last_peering_reset(), start, end,
                                    deep, false, 0, false));
    std::map<pg_shard_t, ScrubMap> maps;
    maps[whoami_] = co_await build_scrub_map(start, end, deep);
    for (auto& s : shards) {
      if (s == whoami_ || !live()) continue;
      auto reply = co_await await_reply({kScrubMap, s.osd, hobject_t()});
      if (!live() || !reply) break;
      try {
        auto p = reply->get_data().cbegin();  // the map travels as the data (as Ceph)
        maps[s].decode(p);
      } catch (const ceph::buffer::error&) {
        maps[s] = ScrubMap();
      }
    }
    if (!live()) {
      if (*alive) finish(false);
      co_return;
    }
    // Compare.
    std::set<hobject_t> all;
    for (auto& [s, m] : maps)
      for (auto& [o, so] : m.objects) all.insert(o);
    for (auto& o : all) {
      ++objects;
      std::map<pg_shard_t, Signature> sigs;
      for (auto& [s, m] : maps) sigs[s] = sig_of(m, o, deep);
      // The authoritative copy: the largest group of equal copies that
      // exist (ties: the primary's group).
      pg_shard_t auth = whoami_;
      size_t best = 0;
      for (auto& [s, sig] : sigs) {
        if (!sig.exists) continue;
        size_t n = std::count_if(sigs.begin(), sigs.end(), [&](auto& x) { return x.second == sig; });
        if (n > best || (n == best && s == whoami_)) {
          best = n;
          auth = s;
        }
      }
      for (auto& [s, sig] : sigs) {
        if (sig == sigs[auth]) continue;
        bool deep_only = sig.exists && sigs[auth].exists && sig.size == sigs[auth].size &&
                         Signature{sig.exists, sig.size, sig.attrs} ==
                             Signature{sigs[auth].exists, sigs[auth].size, sigs[auth].attrs};
        (deep_only ? deep_errors : shallow_errors)++;
        std::cerr << "pg " << pgid_ << " scrub: " << o << " on osd." << s.osd << ": "
                  << diff(sig, sigs[auth]) << "(authoritative: osd." << auth.osd << ")"
                  << std::endl;
        get_clog_error() << pgid_ << " shard osd." << s.osd << " " << o << " : "
                         << diff(sig, sigs[auth]);
        if (repair && co_await repair_copy(o, auth, s) == 0) ++fixed;
        if (!live()) {
          if (*alive) finish(false);
          co_return;
        }
      }
    }
    // Let the chunk's writes go.
    if (auto ev = std::exchange(scrub_range_done_, nullptr)) ev->set();
    start = end;
  }

  uint64_t errors = shallow_errors + deep_errors;
  uint64_t left = errors - std::min(errors, fixed);
  utime_t now = ceph_clock_now();
  ObjectStore::Transaction t;
  ps_.update_stats(
      [&](pg_history_t& h, pg_stat_t& st) {
        h.last_scrub = ps_.get_info().last_update;
        h.last_scrub_stamp = now;
        st.last_scrub = h.last_scrub;
        st.last_scrub_stamp = now;
        if (deep) {
          h.last_deep_scrub = h.last_scrub;
          h.last_deep_scrub_stamp = now;
          st.last_deep_scrub = h.last_scrub;
          st.last_deep_scrub_stamp = now;
        }
        if (left == 0) {
          h.last_clean_scrub_stamp = now;
          st.last_clean_scrub_stamp = now;
        }
        st.last_scrub_duration = std::max<double>(1, double(now - t0));
        auto& sum = st.stats.sum;
        sum.num_shallow_scrub_errors = repair ? 0 : shallow_errors;
        sum.num_deep_scrub_errors = repair ? 0 : deep_errors;
        if (repair && left) sum.num_shallow_scrub_errors = left;
        sum.num_scrub_errors = sum.num_shallow_scrub_errors + sum.num_deep_scrub_errors;
        return true;
      },
      &t);
  if (left) ps_.state_set(PG_STATE_INCONSISTENT);
  else ps_.state_clear(PG_STATE_INCONSISTENT);
  finish(true);
  co_await commit(std::move(t));
  if (!*alive) co_return;
  publish_stats_to_osd();
  std::cerr << "pg " << pgid_ << (deep ? " deep-scrub" : " scrub") << (repair ? " (repair)" : "")
            << ": " << objects << " objects, " << errors << " errors"
            << (repair ? ", " + std::to_string(fixed) + " fixed" : "") << std::endl;
  if (errors)
    get_clog_error() << pgid_ << (deep ? " deep-scrub " : " scrub ") << errors << " errors"
                     << (repair ? ", " + std::to_string(fixed) + " fixed" : "");
}

// Replace bad's copy of o with auth's: 0 when done.
rt::Task<int> PG::repair_copy(const hobject_t& o, pg_shard_t auth, pg_shard_t bad) {
  auto alive = alive_;
  uint64_t gen = rec_gen_;
  auto live = [&] { return *alive && gen == rec_gen_; };
  Osd* osd = &osd_;
  eversion_t v = ps_.get_info().last_update;
  if (bad == whoami_) {
    // Ours is bad: pull the object from auth.
    auto m = ceph::make_message<MOSDPGPull>();
    m->from = whoami_;
    m->pgid = spg_t(pgid_.pgid, auth.shard);
    m->map_epoch = get_osdmap_epoch();
    m->min_epoch = ps_.get_last_peering_reset();
    PullOp po;
    po.soid = o;
    po.recovery_info.soid = o;
    po.recovery_info.version = v;
    m->set_pulls({po});
    osd->send_to_osd(auth.osd, m);
    auto reply = co_await await_reply({kPull, auth.osd, o});
    if (!live() || !reply) co_return -EAGAIN;
    ObjectStore::Transaction t;
    bool absent = false;
    auto& pushes = static_cast<MOSDPGPush*>(reply.get())->pushes;
    // Only the object itself (a pulled head comes with its clones).
    std::vector<PushOp> mine;
    for (auto& p : pushes)
      if (p.soid == o) mine.push_back(p);
    apply_pushes(mine, t, &absent);
    if (absent) co_return -ENOENT;
    co_await commit(std::move(t));
    co_return live() ? 0 : -EAGAIN;
  }
  if (auth != whoami_) co_return -EOPNOTSUPP;  // fix ours first (the next repair)
  std::vector<PushOp> pushes;
  pushes.push_back(co_await build_push(o, v));
  if (!live()) co_return -EAGAIN;
  if (unreadable(pushes)) co_return -EIO;  // ours is the bad one: keep theirs
  if (pushes.back().attrset.count("@absent")) {
    // auth (we) does not have it: remove the copy.
    auto rm = ceph::make_message<MOSDPGBackfillRemove>(spg_t(pgid_.pgid, bad.shard),
                                                       get_osdmap_epoch());
    rm->ls.emplace_back(o, v);
    osd->send_to_osd(bad.osd, rm);
    co_return 0;
  }
  auto m = ceph::make_message<MOSDPGPush>();
  m->from = whoami_;
  m->pgid = spg_t(pgid_.pgid, bad.shard);
  m->map_epoch = get_osdmap_epoch();
  m->min_epoch = ps_.get_last_peering_reset();
  m->pushes = std::move(pushes);
  m->compute_cost(osd->cct());
  osd->send_to_osd(bad.osd, m);
  auto reply = co_await await_reply({kPush, bad.osd, o});
  co_return live() && reply ? 0 : -EAGAIN;
}

}  // namespace nvosd::osd
