// An OSD that stopped as its store had no room for a PG log (LogWait) leaves a
// note in the store. While it holds, the next start does not boot: up, the OSD would
// keep the PG out of service until it stops again, each time, and each boot has
// the monitors wait anew before they mark the OSD out. Down, it is marked out in
// time, and the cluster makes the copies elsewhere.
//
// Only what is still so counts: not a PG that is not in the store any more, nor one
// whose log has changed since (an older build, which does not know the note, wrote it).
#pragma once

#include <map>
#include <string>

#include "osd/osd_types.h"
#include "osd/pg_commits.h"
#include "rt/task.h"
#include "store/store.h"

namespace nvosd::osd {

// In no PG: older builds do not look at it.
inline hobject_t short_note_oid() { return hobject_t(object_t("nvosd_short_of_room"), "", CEPH_NOSNAP, 0, -1, ""); }

// The PG's log as the store has it: from, to. None: the store does not have the PG.
inline std::optional<std::pair<eversion_t, eversion_t>> stored_log(store::Store& s, const spg_t& pg) {
  const store::OnodeRef on = s.lookup(ghobject_t(pg.make_pgmeta_oid()));
  if (!on) return std::nullopt;
  pg_info_t info;
  ceph::bufferlist b, f;
  try {
    if (s.omap_get(*on, std::string(info_key), &b)) {
      auto p = b.cbegin();
      decode(info, p);
    }
    if (s.omap_get(*on, std::string(fastinfo_key), &f)) {
      pg_fast_info_t fast;
      auto p = f.cbegin();
      decode(fast, p);
      fast.try_apply_to(&info);
    }
  } catch (const ceph::buffer::error&) {
  }
  return std::pair(info.log_tail, info.last_update);
}

// The PG's log takes so much.
inline rt::Task<int> note_short(store::Store& s, spg_t pg, LogNeed need) {
  std::optional<std::pair<eversion_t, eversion_t>> log;
  co_await s.read_index([&] { log = stored_log(s, pg); });
  if (!log) co_return -ENOENT;
  ceph::bufferlist b;
  encode(log->first, b);
  encode(log->second, b);
  encode(need.blocks, b);
  encode(need.keys, b);
  encode(need.bytes, b);
  encode(need.pairs, b);  // (from here on: builds before #167 do not look at it, and did not write it)
  encode(need.large, b);
  encode(need.held, b);
  encode(need.counts, b);
  encode(need.largest, b);
  encode(need.longest, b);  // (from here on: since #182)
  encode(need.longs, b);
  encode(need.long_bytes, b);
  encode(need.bytes_in_several, b);  // (from here on: since #213)
  encode(need.old.all, b);
  encode(need.old.stay, b);
  store::Txn t;
  t.omap_setkeys(short_note_oid(), {{stringify(pg), std::move(b)}});
  co_return co_await s.commit(std::move(t));
}

// What the logs of all noted PGs need: in one transaction, all together; or one after the other,
// and the large ones in several.
// - The first is a bound that can be more than the store has, also for logs that would go in:
//   with long names (Need::longs) it is six times the log.
// - The second is what they take, with the checkpoints meanwhile (kOmapTakes). That is not all: each
//   transaction is let in by a bound of that kind, too. So there must be room for the largest one
//   besides what is there by then. Of a log of 1 to some 4 MiB with long names that is more.
struct NotedNeed : store::Need {
  store::Need in_several, step;
  uint64_t largest_log = 0;  // of those that go in several, Txn::record_bound()
  std::map<spg_t, LogNeed> logs;  // each
  // The logs are tried in both ways, so either will do. What has_room() keeps back is free besides.
  bool fits(const store::Store& s) const {
    if (largest_log <= s.max_record() && s.has_room(*this)) return true;  // (else no log record takes it)
    return s.has_room(in_several) && s.has_room(step);
  }
};

inline void add_need(store::Need* all, const store::Need& n) {
  all->blocks += n.blocks;
  all->keys += n.keys;
  all->bytes += n.bytes;
  all->pairs += n.pairs;
  all->large += n.large;
  all->held += n.held;
  all->counts += n.counts;
  all->largest = std::max(all->largest, n.largest);
  all->longest = std::max(all->longest, n.longest);
  all->longs += n.longs;
  all->long_bytes += n.long_bytes;
}

inline void max_need(store::Need* most, const store::Need& n) {
  for (auto f : {&store::Need::keys, &store::Need::bytes, &store::Need::pairs, &store::Need::large, &store::Need::held,
                 &store::Need::counts, &store::Need::largest, &store::Need::longest, &store::Need::longs, &store::Need::long_bytes})
    most->*f = std::max(most->*f, n.*f);
}
// Txn::record_bound() of a log, about, by its need: that has more for each pair (Store::need()).
inline uint64_t log_bytes(const store::Need& n) {
  constexpr uint64_t kPairMore = 48 - store::Txn::kPairBytes;
  return store::Txn::kRecordBase + n.bytes - std::min(n.bytes, kPairMore * n.pairs);
}
// The most that one of the transactions needs in which a log goes in. `bytes`: how large that one is.
// Its pairs can be shorter than those of the log are on average: entries of the missing set, a name
// and little else. So twice as many, and any of its bytes in long keys.
inline store::Need step_need(const LogNeed& n, uint64_t* bytes) {
  const uint64_t all = n.bytes_in_several + n.old.stay;
  *bytes = std::min(all, std::max(store::kStagedStep, n.largest));
  const auto part = [&](uint64_t x) {
    return *bytes >= n.bytes_in_several ? x : std::min(x, uint64_t(2.0 * double(x) * double(*bytes) / double(n.bytes_in_several)) + 1);
  };
  store::Need s = n;
  // (`keys` are the leaves of the old omap that the log changes. This goes into a new one, in the
  // order of its keys: into the last leaf, and those that come after it.)
  s.keys = std::min<uint64_t>(n.keys, 8);
  s.pairs = part(n.pairs);
  s.large = part(n.large);
  s.longs = part(n.longs);
  // (The old keys that stay are of the PG's objects, too: taken for as long.)
  s.long_bytes = std::min(n.long_bytes + (n.longs ? n.old.stay : 0), *bytes);
  s.bytes = std::min(n.bytes + n.old.stay, *bytes + 48 * s.pairs);
  return s;
}

// What the note asks for, of all PGs together: none, if nothing. pgs: their names.
inline rt::Task<std::optional<NotedNeed>> noted_short(store::Store& s, std::string* pgs = nullptr) {
  std::optional<NotedNeed> all;
  co_await s.read_index([&] {
    all.reset();
    if (pgs) pgs->clear();
    const store::OnodeRef on = s.lookup(short_note_oid());
    if (!on) return;
    LogTakes takes;
    bool after_others = false;
    uint64_t small = 0, before = 0;  // of the small logs; there before the largest step of a large one, besides `adds`
    for (auto& [pg, b] : s.omap_all(*on)) {
      LogNeed n;
      spg_t id;
      try {
        std::pair<eversion_t, eversion_t> log;
        auto p = b.cbegin();
        decode(log.first, p);
        decode(log.second, p);
        if (!id.parse(pg) || stored_log(s, id) != log) continue;
        decode(n.blocks, p);
        decode(n.keys, p);
        decode(n.bytes, p);
        if (!p.end()) {
          decode(n.pairs, p);
          decode(n.large, p);
          decode(n.held, p);
          decode(n.counts, p);
          decode(n.largest, p);
        }
        if (!p.end()) {
          decode(n.longest, p);
          decode(n.longs, p);
          decode(n.long_bytes, p);
        }
        if (!p.end()) {
          decode(n.bytes_in_several, p);
          decode(n.old.all, p);
          decode(n.old.stay, p);
        } else if (log_bytes(n) >= kLargeLog) {
          // An older build did not say what old keys stay. If they are many the OSD can boot too
          // early, once: it stops again, and notes them.
          n.bytes_in_several = log_bytes(n);
        }
      } catch (const ceph::buffer::error&) {
        continue;  // (not one we know: does not keep the OSD down)
      }
      after_others |= all.has_value();
      if (!all) all.emplace();
      if (pgs) *pgs += (pgs->empty() ? "" : ", ") + pg;
      all->logs.emplace(id, n);
      add_need(&*all, n);
      if (n.bytes_in_several) {
        const LogTakes t(n.bytes_in_several, n.old);
        takes.adds += t.adds;
        takes.peak = std::max(takes.peak, t.peak);
        uint64_t bytes;
        max_need(&all->step, step_need(n, &bytes));
        const uint64_t there = store::kOmapKeeps * (n.bytes_in_several + n.old.stay - bytes);
        after_others |= there > 0;
        before = std::max(before, there - std::min(there, t.adds));
        all->largest_log = std::max(all->largest_log, n.bytes_in_several);
      } else {
        small += store::kOmapTakes * log_bytes(n);
        max_need(&all->step, n);
      }
    }
    if (!all) return;
    // Once there are long keys in the index, the bound has those of a transaction twice
    // (Index::second()): and there are, from the logs or the steps before it.
    if (after_others) {
      all->step.longs *= 2;
      all->step.long_bytes *= 2;
    }
    all->in_several.blocks = (small + takes.adds + takes.peak + 4095) / 4096;
    all->step.blocks = (small + takes.adds + before + 4095) / 4096;
  });
  co_return all;
}

inline rt::Task<int> forget_short(store::Store& s) {
  store::Txn t;
  t.remove(short_note_oid());
  co_return co_await s.commit(std::move(t));
}

// May the OSD boot? is_short: a note holds. asked: by the operator, for this start. Out, and not to be marked in by the
// boot: no PG gives it a log then, and it can remove those it has.
inline bool may_boot(bool is_short, bool asked, bool out, bool auto_out, bool noin) {
  return !is_short || asked || (out && (noin || !auto_out));
}

}  // namespace nvosd::osd
