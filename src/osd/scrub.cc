// Scrub: the primary compares every object's copies across the acting set,
// chunk by chunk, as Ceph's scrubber does (with its MOSDRepScrub and
// MOSDRepScrubMap messages and ScrubMap):
// - shallow: which objects exist, sizes, versions, xattrs;
// - deep: also a crc32c of each copy's data and of its omap. The data is
//   read from the disk and checked against its stored checksums.
// Writes to the chunk being compared wait (and the ones in flight finish
// first), so every copy is compared at the same version. A copy that
// differs from the majority (ties: the primary's) is an error; repair
// replaces it with an authoritative copy, through the recovery pushes. A
// copy that fails its checksums is an error too, whatever the others hold,
// and is never authoritative.
#include <algorithm>
#include <iostream>

#include "common/errno.h"
#include "include/Context.h"
#include "osd/op_ctx.h"
#include "osd/osd.h"
#include "osd/pg.h"
#include "osd/push.h"
#include "osd/scrub_compare.h"
#include "store/ceph_txn.h"
#include "store/store.h"

namespace nvosd::osd {

namespace {
constexpr uint32_t kScrubChunk = 64;  // names; more only for one object's clones

bool is_pgmeta_obj(const hobject_t& o) { return o.pool >= 0 && o.oid.name.empty(); }
}  // namespace

// ------------------------------------------------------------ requests

void PG::request_scrub(bool deep, bool repair) {
  if (!ps_.is_primary()) return drop_scrub_request(repair, "another OSD is its primary");
  scrub_tries_ = 0;
  if (!scrub_asked_) scrub_asked_ = osd_.next_scrub_request();  // (asked again: it keeps its place)
  scrub_deep_asked_ = scrub_deep_asked_ || deep || repair;
  scrub_repair_asked_ = scrub_repair_asked_ || repair;
}

void PG::drop_scrub_request(bool repair, const char* why) {
  forget_scrub_request();
  osd_.say_not_scrubbed(pgid_, repair, why);
}

void PG::scrub_stopped(const ScrubTurn& t) {
  if (!ps_.get_osdmap()->have_pg_pool(pgid_.pool())) return forget_scrub_request();
  if (scrub_moved_ || !ps_.is_primary())
    return osd_.say_not_scrubbed(pgid_, t.repair, "another OSD became its primary");  // (one that came since stays)
  if (++scrub_tries_ >= kScrubTries)
    return drop_scrub_request(t.repair, "the PG changed each time it ran");
  // Behind the others of its kind: they get their turn, however often this happens.
  if (!scrub_asked_) scrub_asked_ = osd_.next_scrub_request();
  scrub_deep_asked_ = scrub_deep_asked_ || t.deep;
  scrub_repair_asked_ = scrub_repair_asked_ || t.repair;
  std::cerr << "pg " + stringify(pgid_) + ": the " + (t.repair ? "repair" : "scrub") +
                   " that was asked for begins again once the PG is clean, as the PG changed (try " +
                   std::to_string(scrub_tries_ + 1) + " of " + std::to_string(kScrubTries) + ")\n";
}

bool PG::may_scrub_now(bool deep) const {
  return may_scrub(ps_.get_osdmap()->get_flags(), ps_.get_pgpool().info.get_flags(), deep);
}

std::optional<ScrubTurn> PG::scrub_turn(utime_t now) const {
  if (scrub_active_ || !ps_.is_primary() || !ps_.is_active() || !ps_.is_clean()) return std::nullopt;
  if (scrub_asked_)  // (then the flags do not matter)
    return ScrubTurn{.deep = scrub_deep_asked_, .repair = scrub_repair_asked_, .asked = scrub_asked_};
  const auto& h = ps_.get_info().history;
  const auto& conf = osd_.cct()->_conf;
  return periodic_turn(ps_.get_osdmap()->get_flags(), ps_.get_pgpool().info.get_flags(),
                       {h.last_deep_scrub_stamp, conf->osd_deep_scrub_interval},
                       {h.last_scrub_stamp, conf->osd_scrub_min_interval}, scrub_tried_, now);
}

void PG::start_scrub(const ScrubTurn& t, utime_t now) {
  forget_scrub_request();
  scrub_tried_ = now;
  scrub_active_ = true;
  scrub_moved_ = false;
  rt::spawn(scrub_loop(t));
}

bool PG::scrub_blocks(const hobject_t& oid) const {
  return scrub_range_done_ && scrub_begin_ <= oid && oid < scrub_end_;
}

rt::Task<void> PG::wait_scrub_range() {
  if (auto ev = scrub_range_done_) co_await ev->wait();
}

void PG::end_scrub_range() {
  auto ev = std::exchange(scrub_range_done_, nullptr);
  if (!ev) return;
  ev->set();
  osd_.chunk_scrubbed(pgid_, scrub_begin_, scrub_end_);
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
  for (hobject_t next = start; next < end;) {
    auto batch = co_await store.list(next, end, 1024, &next);
    for (auto& o : batch)
      if (!is_pgmeta_obj(o)) objs.push_back(o);
  }
  for (auto& o : objs) {
    co_await store.warm(o);
    if (!*alive) co_return map;
    const store::OnodeRef on = store.lookup(o);
    if (!on) continue;
    ScrubMap::object so;
    so.size = on->size;
    for (auto& [k, v] : on->xattrs) so.attrs[k] = v;
    ceph::bufferlist ver;
    ceph::encode(uint64_t(on->version), ver);
    so.attrs[store::kVersionAttr] = std::move(ver);
    if (deep) {
      const uint64_t size = on->size;
      // A part of the omap at a time: it can be larger than memory. (Writes
      // to the chunk wait, so it stays as it is meanwhile.)
      uint32_t oc = on->omap_header.crc32c(-1);
      uint64_t keys = 0, value_bytes = 0;  // (the values only, as Ceph)
      std::string at;
      for (bool first = true, more = true; more; first = false) {
        uint32_t c = oc;
        uint64_t nk = 0, nb = 0;
        std::string last;
        co_await store.read_index([&] {
          c = oc;
          nk = nb = 0;
          more = false;
          uint32_t n = 0;
          store.omap_scan(*on, at, !first, [&](std::string_view k, std::string_view v) {
            if (n++ == 1024) {
              more = true;
              return false;
            }
            c = ceph_crc32c(c, (const unsigned char*)k.data(), k.size());
            c = ceph_crc32c(c, (const unsigned char*)v.data(), v.size());
            ++nk;
            nb += v.size();
            last = k;
            return true;
          });
        });
        if (!*alive) co_return map;
        oc = c;
        keys += nk;
        value_bytes += nb;
        at = std::move(last);
      }
      so.object_omap_keys = keys;
      so.object_omap_bytes = value_bytes;
      so.omap_digest = oc;
      so.omap_digest_present = true;
      ceph::bufferlist data;
      // From the disk and checked, not read(): its buffers carry the stored
      // crc, which would hide what the disk returned.
      int r = size ? co_await store.read_verify(o, &data) : 0;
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
    auto r = answer(*m, ps_.get_primary(), whoami_, get_osdmap_epoch());
    map.encode(r->get_data());
    osd_.send_to_osd(primary, r);
  });
}


// ------------------------------------------------------------ the scrub

rt::Task<void> PG::scrub_loop(ScrubTurn turn) {
  const auto [deep, repair, asked, late] = turn;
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
    scrub_counts_.reset();
    end_scrub_range();
    ps_.state_clear(PG_STATE_SCRUBBING | PG_STATE_DEEP_SCRUB | PG_STATE_REPAIR);
    if (done) scrub_tried_ = utime_t();
    else publish_stats_to_osd();
    if (!asked) return;
    if (done) scrub_tries_ = 0;
    else scrub_stopped(turn);
  };

  const pg_pool_t& pool = ps_.get_pgpool().info;
  const hobject_t pg_begin = pgid_.pgid.get_hobj_start();
  const hobject_t pg_end = pg_objects_end(pgid_.pgid, pool.get_pg_num());
  std::vector<pg_shard_t> shards(ps_.get_acting_recovery_backfill().begin(),
                                 ps_.get_acting_recovery_backfill().end());
  uint64_t shallow_errors = 0, deep_errors = 0, fixed = 0, later = 0, objects = 0;
  // As Ceph's scrub: older builds counted no clones, and nobody knows how large the
  // objects were that mark_unfound_lost gave up.
  scrub_counts_.emplace();
  std::vector<hobject_t> nothing_left;  // whiteouts without clones: a revert that was cut off left them
  for (hobject_t start = pg_begin; start < pg_end;) {
    // Given up, not paused, as in ceph-osd: it is still due, and begins anew later.
    if (!asked && !may_scrub_now(deep)) {
      std::cerr << "pg " << pgid_ << (deep ? " deep-scrub" : " scrub") << " given up: "
                << (deep ? "nodeep-scrub" : "noscrub") << " is set" << std::endl;
      finish(false);
      co_return;
    }
    hobject_t end;
    const auto names = co_await store.list(start, pg_end, kScrubChunk, &end);
    if (!live()) {
      if (*alive) finish(false);
      co_return;
    }
    end = chunk_end(names.empty() ? start : names.front(), end, pg_end);
    // Hold new writes to [start, end), and wait for those that have begun.
    scrub_begin_ = start;
    scrub_end_ = end;
    scrub_range_done_ = std::make_shared<rt::Event>();
    scrub_draining_ = true;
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
    scrub_draining_ = false;
    // Every copy's map of the chunk.
    std::map<pg_shard_t, PendingReplies::Request> requests;
    for (auto& s : shards) {
      if (s == whoami_) continue;
      auto m = ceph::make_message<MOSDRepScrub>(
          spg_t(pgid_.pgid, s.shard), ps_.get_info().last_update, get_osdmap_epoch(),
          ps_.get_last_peering_reset(), start, end, deep, false, 0, false);
      // Different from any of before, also after this OSD started again.
      m->set_tid(ceph_tid_t(m->min_epoch) << 32 | ++scrub_requests_);
      requests.emplace(s, replies_.request({ReplyKind::kScrubMap, s.osd, hobject_t()}, m->min_epoch,
                                          m->get_tid()));
      osd->send_to_osd(s.osd, m);
    }
    std::map<pg_shard_t, ScrubMap> maps;
    maps[whoami_] = co_await build_scrub_map(start, end, deep);
    for (auto& s : shards) {
      if (s == whoami_) continue;
      if (!live()) break;
      auto reply = co_await requests.at(s).reply();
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
    scrub_counts_->to = end;
    for (auto& o : all) {
      ++objects;
      std::map<pg_shard_t, Signature> sigs;
      for (auto& [s, m] : maps) sigs[s] = sig_of(m, o, deep);
      const std::optional<pg_shard_t> good = authoritative(sigs, whoami_);
      const pg_shard_t auth = good.value_or(whoami_);
      // (Not ours: we may be the one that lost it.)
      if (auto it = maps[auth].objects.find(o); it != maps[auth].objects.end()) {
        const auto& so = it->second;
        scrub_counts_->add(o, so.size, so.attrs.count(kWhiteoutAttr), snapset_of(so.attrs));
        if (deep) scrub_counts_->add_omap(so.object_omap_keys, so.object_omap_bytes);
      }
      if (good && o.is_head() && is_empty_whiteout(maps[auth].objects[o].attrs) &&
          std::all_of(sigs.begin(), sigs.end(), [&](auto& x) { return x.second == sigs[auth]; }))
        nothing_left.push_back(o);
      for (auto& [s, sig] : sigs) {
        if (good && sig == sigs[auth]) continue;
        bool deep_only = sig.read_error ||
                         (sig.exists && sigs[auth].exists && sig.size == sigs[auth].size &&
                          Signature{sig.exists, sig.size, sig.attrs} ==
                              Signature{sigs[auth].exists, sigs[auth].size, sigs[auth].attrs});
        (deep_only ? deep_errors : shallow_errors)++;
        std::cerr << "pg " << pgid_ << " scrub: " << o << " on osd." << s.osd << ": "
                  << diff(sig, sigs[auth])
                  << (good ? "(authoritative: osd." + std::to_string(auth.osd) + ")"
                           : std::string("(no good copy)"))
                  << std::endl;
        get_clog_error() << pgid_ << " shard osd." << s.osd << " " << o << " : "
                         << diff(sig, sigs[auth]);
        std::optional<uint64_t> version;
        if (repair && good && s == whoami_ && only_data_bad(sig, sigs[auth])) {
          co_await osd->store().warm(o);
          if (!live()) {
            if (*alive) finish(false);
            co_return;
          }
          if (const auto on = osd->store().lookup(o)) version = on->version;
        }
        if (repair && good) {
          const int r = co_await repair_copy(o, auth, s, version);
          fixed += r == 0;
          later += r == -EOPNOTSUPP;
        }
        if (!live()) {
          if (*alive) finish(false);
          co_return;
        }
      }
    }
    // Let the chunk's writes go. Only after its last repair: that one takes no
    // object locks, and apply_pushes(), which can wait while it stores a large
    // object in pieces, relies on nobody writing to it.
    end_scrub_range();
    start = end;
  }

  uint64_t errors = shallow_errors + deep_errors;
  uint64_t left = errors - std::min(errors, fixed);
  utime_t now = ceph_clock_now();
  ObjectStore::Transaction t;
  const Verdict v = judge(*scrub_counts_, ps_.get_info().stats, errors, repair);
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
        if (v.correct) {
          scrub_counts_->correct(&sum);
          st.stats_invalid = false;
          set_counts_clones(&st);
        }
        if (deep) scrub_counts_->set_omap(&sum);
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
  if (!nothing_left.empty()) rt::spawn(osd->remove_whiteouts(pgid_, std::move(nothing_left)));
  publish_stats_to_osd();
  std::cerr << "pg " << pgid_ << (deep ? " deep-scrub" : " scrub") << (repair ? " (repair)" : "")
            << ": " << objects << " objects, " << errors << " errors"
            << (repair ? repair_result(fixed, later) : "") << std::endl;
  if (!v.text.empty()) std::cerr << "pg " << pgid_ << " scrub: " << v.text << std::endl;
  if (v.alarm) OstreamTemp(CLOG_ERROR, &osd_.clog_sink(true)) << pgid_ << " scrub : " << v.text;
  if (errors)
    OstreamTemp(CLOG_ERROR, &osd_.clog_sink(true)) << pgid_ << (deep ? " deep-scrub " : " scrub ") << errors << " errors"
                     << (repair ? repair_result(fixed, later) : "");
}

// Replace bad's copy of o with auth's: 0 when done.
rt::Task<int> PG::repair_copy(const hobject_t& o, pg_shard_t auth, pg_shard_t bad,
                              std::optional<uint64_t> version) {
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
    auto req = replies_.request({ReplyKind::kPull, auth.osd, o}, m->min_epoch);
    osd->send_to_osd(auth.osd, m);
    auto reply = co_await req.reply();
    if (!live() || !reply) co_return -EAGAIN;
    ObjectStore::Transaction t;
    bool absent = false;
    std::vector<hobject_t> pieces;
    auto& pushes = static_cast<MOSDPGPush*>(reply.get())->pushes;
    // Only the object itself (a pulled head comes with its clones).
    std::vector<PushOp> mine;
    for (auto& p : pushes)
      if (p.soid == o) mine.push_back(p);
    if (version && !mine.empty() && !is_absent(mine.back())) {
      replace_data(mine.back(), coll_t(pgid_), ghobject_t(o, ghobject_t::NO_GEN, pgid_.shard), t);
      const int r = co_await room_for_push(osd->store(), t, [osd] { return osd->leave_free(); }, live, kPromised, &osd->room_line());
      if (r == -ENOSPC) co_return r;
      if (r < 0 || !live()) co_return -EAGAIN;
    } else {
      const Stored s = co_await apply_pushes(mine, t, &absent, &pieces);
      if (s == Stored::kCancelled) co_return -EAGAIN;
      // (Nor would it take another's.)
      if (s != Stored::kYes) co_return s == Stored::kNoRoom ? -ENOSPC : s == Stored::kNotNow ? -ERESTART : -E2BIG;
    }
    if (absent || mine.empty()) co_return -ENOENT;
    if (version && !is_at_version(mine.back(), *version)) {
      std::cerr << "pg " << pgid_ << ": osd." << auth.osd << " has another version of " << o
                << ": not taken" << std::endl;
      co_return -ESTALE;
    }
    // (Refused, it leaves the pieces: a removal of the PG waits until they are gone.)
    if (!pieces.empty()) ++placing_;
    const int r = co_await try_commit(std::move(t));
    if (!pieces.empty()) {
      if (r < 0) co_await remove_pieces(osd->store(), pieces);
      if (*alive) --placing_;
    }
    if (!live()) co_return -EAGAIN;
    if (r < 0)
      std::cerr << "pg " << pgid_ << ": cannot write " << o << " again: " << cpp_strerror(r) << std::endl;
    else read_errors_.repaired(o, bad.osd);
    co_return r;
  }
  if (auth != whoami_) co_return -EOPNOTSUPP;  // fix ours first (the next repair)
  std::vector<PushOp> pushes;
  pushes.push_back(co_await build_push(o, v));
  if (!live()) co_return -EAGAIN;
  if (unreadable(pushes)) co_return -EIO;  // ours is the bad one: keep theirs
  if (is_absent(pushes.back())) {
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
  auto req = replies_.request({ReplyKind::kPush, bad.osd, o}, m->min_epoch);
  osd->send_to_osd(bad.osd, m);
  auto reply = co_await req.reply();
  if (!live() || !reply) co_return -EAGAIN;
  if (!push_stored(o, bad, *reply)) co_return -EFBIG;
  read_errors_.repaired(o, bad.osd);
  co_return 0;
}

}  // namespace nvosd::osd
