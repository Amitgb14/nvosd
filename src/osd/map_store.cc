#include "osd/map_store.h"

#include <algorithm>
#include <set>

#include "common/errno.h"
#include "osd/helper.h"

namespace nvosd::osd {

namespace {
hobject_t own(const std::string& name) { return hobject_t(object_t(name), "", CEPH_NOSNAP, 0, -1, ""); }
const hobject_t kDir = own("nvosd_osdmap_dir"), kPartsOid = own("nvosd_osdmap_parts"),
                kOldOid = own("nvosd_osdmaps"), kStaging = own("nvosd_osdmaps_back");
constexpr const char* kFormat = "format";  // after all epochs

std::string digits(epoch_t e) {
  char b[16];
  snprintf(b, sizeof b, "%010u", e);
  return b;
}
std::string key(bool full, epoch_t e) { return (full ? "f" : "i") + digits(e); }
hobject_t data_oid(bool full, epoch_t e) { return own("nvosd_osdmap." + key(full, e)); }
std::string part_key(const std::string& k, uint32_t n) { return k + "." + digits(n); }

// "encoding 255, readable from 255 on", as Ceph's encodings begin.
ceph::bufferlist marker() {
  ceph::bufferlist bl;
  bl.append("\xff\xff\0\0\0\0", 6);
  bl.append("the OSD's maps are in nvosd_osdmap_dir, written by a newer nvosd-osd "
            "(nvosd-store PATH maps-to-old-form)");
  return bl;
}

rt::Task<std::map<std::string, ceph::bufferlist>> omap(store::Store& s, hobject_t o) {
  std::map<std::string, ceph::bufferlist> kv;
  co_await s.read_index([&] {
    kv.clear();
    if (auto on = s.lookup(o)) kv = s.omap_all(*on);
  });
  co_return kv;
}
}  // namespace

uint64_t MapStore::inline_max() const { return std::min<uint64_t>(64 << 10, store_.max_record() / 8); }

std::vector<epoch_t> MapStore::fulls() const {
  std::vector<epoch_t> v;
  for (auto& [e, en] : fulls_) v.push_back(e);
  return v;
}
std::vector<epoch_t> MapStore::incrementals() const {
  std::vector<epoch_t> v;
  for (auto& [e, en] : incs_) v.push_back(e);
  return v;
}

std::pair<unsigned, uint64_t> MapStore::since_full() const {
  std::pair<unsigned, uint64_t> r{0, 0};
  for (auto it = incs_.upper_bound(fulls_.empty() ? 0 : fulls_.rbegin()->first); it != incs_.end(); ++it) {
    ++r.first;
    r.second += it->second.len;
  }
  return r;
}

bool MapStore::full_due() const {
  const auto [n, bytes] = since_full();
  return n >= kDue || (n && !fulls_.empty() && bytes > fulls_.rbegin()->second.len);
}

void MapStore::erase(store::Txn& t, bool full, epoch_t e, const Entry& en) const {
  const std::string k = key(full, e);
  if (en.form == kOld) {
    t.omap_rmkeys(kOldOid, {digits(e)});
    return;
  }
  t.omap_rmkeys(kDir, {k});
  if (en.form == kData) t.remove(data_oid(full, e));
  if (en.form == kParts) t.omap_rmkeyrange(kPartsOid, k + ".", k + "/");
}

void MapStore::set_entry(store::Txn& t, bool full, epoch_t e, const Entry& en, const ceph::bufferlist* bytes) const {
  using ceph::encode;
  ceph::bufferlist v;
  ENCODE_START(1, 1, v);
  encode(uint8_t(en.form), v);
  encode(en.len, v);
  encode(en.crc, v);
  if (en.form == kInline) encode(*bytes, v);
  ENCODE_FINISH(v);
  t.omap_setkeys(kDir, {{key(full, e), std::move(v)}});
}

epoch_t MapStore::trim(store::Txn& t, epoch_t newest, epoch_t kept) const {
  // Also with nothing to remove: a commit that removes something may use the last
  // of the room (as each map of the older builds came with a removal).
  t.omap_rmkeyrange(kPartsOid, "", "0");
  if (newest < kept) return 0;
  auto it = fulls_.upper_bound(newest - kept + 1);
  if (it == fulls_.begin()) return 0;
  const epoch_t base = std::prev(it)->first;
  // Ranges: the store counts room for each key that is removed by itself, and
  // would have none for a few hundred.
  t.omap_rmkeyrange(kDir, key(true, 0), key(true, base));
  t.omap_rmkeyrange(kDir, key(false, 0), key(false, base + 1));
  t.omap_rmkeyrange(kOldOid, digits(0), digits(base));
  for (bool full : {true, false}) {
    t.omap_rmkeyrange(kPartsOid, key(full, 0), key(full, base + !full));
    const Entries& m = full ? fulls_ : incs_;
    for (auto i = m.begin(); i != m.end() && i->first < base + !full; ++i)
      if (i->second.form == kData) t.remove(data_oid(full, i->first));
  }
  return base;
}

void MapStore::dropped(epoch_t base) {
  fulls_.erase(fulls_.begin(), fulls_.lower_bound(base));
  incs_.erase(incs_.begin(), incs_.upper_bound(base));
}

// With what every commit of ours has: the removals, and the marker. Without room,
// once more with fewer maps kept.
rt::Task<int> MapStore::commit(store::Txn t, epoch_t newest) {
  auto full = [&](store::Txn& x, epoch_t kept) {
    x.touch(kDir);
    x.touch(kPartsOid);
    x.touch(kOldOid);
    if (!marked_) x.omap_setkeys(kOldOid, {{kFormat, marker()}});
    if (!stray_.empty()) x.omap_rmkeyrange(kPartsOid, stray_ + ".", stray_ + "/");
    return trim(x, newest, kept);
  };
  store::Txn first = t;
  epoch_t base = full(first, kKept);
  int r = co_await store_.commit(std::move(first));
  if (r == -ENOSPC) {
    if (r = co_await make_room(newest); r < 0) co_return r;
    base = full(t, kKept);
    r = co_await store_.commit(std::move(t));
  }
  if (r < 0) co_return r;
  marked_ = true;
  stray_.clear();
  dropped(base);
  co_return 0;
}

rt::Task<int> MapStore::make_room(epoch_t newest) {
  store::Txn t;
  const epoch_t base = trim(t, newest, kKeptNoRoom);
  if (!base || (fulls_.begin()->first >= base && (incs_.empty() || incs_.begin()->first > base))) co_return -ENOSPC;
  if (int r = co_await store_.commit(std::move(t)); r < 0) co_return r;
  dropped(base);
  co_return 0;
}

// One that has a commit of its own (its pieces: several, the entry in the last).
// 1: stored, 0: put off, else -errno.
rt::Task<int> MapStore::put_large(bool full, epoch_t e, ceph::bufferlist bytes, NoRoom how) {
  const std::string k = key(full, e);
  Entry en{kData, bytes.length(), bytes.crc32c(-1)};
  auto& entries = of(full);
  auto replace = [&](store::Txn& t) {
    if (auto it = entries.find(e); it != entries.end()) erase(t, full, e, it->second);
  };
  store::Txn t;
  replace(t);
  t.write(data_oid(full, e), 0, bytes);
  set_entry(t, full, e, en, nullptr);
  int r = -ENOSPC;
  if (t.record_bound() + (64 << 10) <= store_.max_record() && store_.has_room(co_await store_.need(t)))
    r = co_await commit(std::move(t), e);
  if (r == -ENOSPC && (how == NoRoom::kPutOff || (how == NoRoom::kPiecesIfRoom && !leaves_room(bytes.length()))))
    co_return 0;
  if (r == -ENOSPC) {
    en.form = kParts;
    if (stray_ == k) stray_.clear();  // (the first piece removes them)
    const uint32_t piece = inline_max();
    // What is there of it under this name, half written or being replaced, goes
    // with the first piece; its entry too, so no crash leaves one with
    // other pieces.
    bool first = true;
    uint32_t n = 0;
    for (uint32_t at = 0; at < bytes.length(); at += piece, ++n) {
      store::Txn p;
      if (first) {
        replace(p);
        p.omap_rmkeyrange(kPartsOid, k + ".", k + "/");
      }
      ceph::bufferlist b;
      b.substr_of(bytes, at, std::min(piece, bytes.length() - at));
      p.omap_setkeys(kPartsOid, {{part_key(k, n), std::move(b)}});
      if (r = co_await commit(std::move(p), e ? e - 1 : 0); r < 0) break;
      if (first) entries.erase(e);
      first = false;
    }
    if (r == 0 && how == NoRoom::kPiecesIfRoom) {
      // Once more: the PGs of this core commit between the first look and here, and the
      // room may be theirs by now. And now it shows what the pieces really take.
      co_await store_.checkpoint();
      if (!leaves_room(0)) r = -ENOSPC;
    }
    if (r == 0) {
      store::Txn last;
      set_entry(last, full, e, en, nullptr);
      r = co_await commit(std::move(last), e);
    }
    if (r == -ENOSPC && !first) {
      // What is there of it takes the room of the next maps. If it cannot go now, it
      // goes with the next commit.
      stray_ = k;
      store::Txn none;
      co_await commit(std::move(none), e ? e - 1 : 0);
    }
  }
  if (r < 0) co_return r;
  entries[e] = en;
  co_return 1;
}

// In one commit; if there is no room for that, in halves, down to single ones.
rt::Task<int> MapStore::put_small(const std::vector<const Item*>& items, size_t from, size_t to) {
  store::Txn t;
  std::vector<Entry> entries;
  for (size_t n = from; n < to; ++n) {
    const Item& i = *items[n];
    if (auto it = of(i.full).find(i.epoch); it != of(i.full).end()) erase(t, i.full, i.epoch, it->second);
    entries.push_back({kInline, i.bytes.length(), i.bytes.crc32c(-1)});
    set_entry(t, i.full, i.epoch, entries.back(), &i.bytes);
  }
  int r = co_await commit(std::move(t), items[to - 1]->epoch);
  if (r == 0)
    for (size_t n = from; n < to; ++n) of(items[n]->full)[items[n]->epoch] = entries[n - from];
  if (r == -ENOSPC && to - from > 1) {
    const size_t mid = from + (to - from) / 2;
    r = co_await put_small(items, from, mid);
    if (r == 0) r = co_await put_small(items, mid, to);
  }
  co_return r;
}

rt::Task<int> MapStore::put(std::vector<Item> items) {
  const Storing storing(storing_);
  std::vector<const Item*> small;
  uint64_t bytes = 0;
  auto flush = [&]() -> rt::Task<int> {
    const int r = small.empty() ? 0 : co_await put_small(small, 0, small.size());
    small.clear();
    bytes = 0;
    co_return r;
  };
  for (auto& i : items) {
    const bool large = i.bytes.length() > inline_max();
    const uint64_t more = i.bytes.length() + 1024;  // (with its entry, and the removal of an old one)
    if (large || bytes + more > store_.max_record() / 2)
      if (int r = co_await flush(); r < 0) co_return r;
    if (large) {
      if (int r = co_await put_large(i.full, i.epoch, i.bytes, NoRoom::kPieces); r < 0) co_return r;
      continue;
    }
    small.push_back(&i);
    bytes += more;
  }
  co_return co_await flush();
}

// For pieces of so many bytes still to be written, and then for the incrementals until the
// full map is old enough to be the first: only then something goes. (The store takes
// every commit for twice its bytes, in pages half full. In the end they are packed:
// here the pieces are what their bytes are, since put_large() looks once more when they are
// written, and the incrementals twice theirs.)
bool MapStore::leaves_room(uint64_t len) const {
  const auto [n, bytes] = since_full();
  store::Need need;
  need.removes = true;
  need.keys = 4;
  need.bytes = (len + kKeptNoRoom * (n ? bytes / n + 64 : 1024) * 2) / 2;
  return store_.commit_has_room(need);
}

rt::Task<int> MapStore::put_full(epoch_t e, ceph::bufferlist bytes) {
  const Storing storing(storing_);
  const unsigned n = since_full().first;
  // In pieces it costs its size in the log and the index: not with every map.
  // (Not at certain lengths: a message may have more maps than one.)
  const bool overdue = n >= kOverdue && (n < tried_ || n >= tried_ + kAgain);
  if (overdue) tried_ = n;
  const int r = co_await put_large(true, e, std::move(bytes), overdue ? NoRoom::kPiecesIfRoom : NoRoom::kPutOff);
  if (r == -ENOSPC) co_return 0;  // the incrementals are there: go on
  if (r == 1) {
    tried_ = 0;
    // Now there may be more to remove; if that fails, the next map does it.
    store::Txn t;
    if (int c = co_await commit(std::move(t), e); c < 0 && c != -ENOSPC) co_return c;
  }
  co_return r;
}

rt::Task<int> MapStore::read(bool full, epoch_t e, ceph::bufferlist* out) {
  const Entry en = of(full).at(e);
  const std::string k = key(full, e);
  out->clear();
  if (en.form == kOld || en.form == kInline) {
    const bool old = en.form == kOld;
    const std::string name = old ? digits(e) : k;
    if (auto it = small_.find(name); it != small_.end()) {
      *out = it->second;
    } else {  // (load() is over)
      ceph::bufferlist v;
      bool there = false;
      co_await store_.read_index([&] {
        v.clear();
        auto on = store_.lookup(old ? kOldOid : kDir);
        there = on && store_.omap_get(*on, name, &v);
      });
      if (!there) co_return -ENOENT;
      if (old) {
        *out = std::move(v);
      } else {
        try {
          decode_entry(v, out);
        } catch (const ceph::buffer::error&) {
          co_return -EIO;
        }
      }
    }
    if (old) co_return 0;  // (it has a CRC of its own)
  } else if (en.form == kData) {
    if (int r = co_await store_.read(data_oid(full, e), 0, en.len, out); r < 0) co_return r;
  } else {
    co_await store_.read_index([&] {
      out->clear();
      if (auto on = store_.lookup(kPartsOid))
        store_.omap_scan(*on, k + ".", false, [&](std::string_view pk, std::string_view v) {
          if (pk.substr(0, k.size()) != k) return false;
          out->append(v.data(), v.size());
          return true;
        });
    });
  }
  co_return out->length() == en.len && out->crc32c(-1) == en.crc ? 0 : -EIO;
}

MapStore::Entry MapStore::decode_entry(const ceph::bufferlist& v, ceph::bufferlist* map) {
  using ceph::decode;
  Entry en;
  auto p = v.cbegin();
  DECODE_START(1, p);
  uint8_t form;
  decode(form, p);
  decode(en.len, p);
  decode(en.crc, p);
  if (form < kInline || form > kParts) throw ceph::buffer::malformed_input("unknown form");
  en.form = Form(form);
  if (en.form == kInline) decode(*map, p);
  DECODE_FINISH(p);
  return en;
}

std::shared_ptr<OSDMap> MapStore::make(const OSDMap* prev, epoch_t e, bool full, ceph::bufferlist bytes,
                                       std::string* why) {
  try {
    auto m = std::make_shared<OSDMap>();
    if (full) {
      m->decode(bytes);
    } else {
      OSDMap::Incremental i;
      auto p = bytes.cbegin();
      i.decode(p);
      if (i.epoch != e) throw ceph::buffer::malformed_input("it is of another epoch");
      m->deepish_copy_from(*prev);
      if (m->apply_incremental(i) < 0) throw ceph::buffer::malformed_input("it is of another cluster");
    }
    if (m->get_epoch() == e) return m;
    *why = " is of another epoch";
  } catch (const ceph::buffer::error& x) {
    *why = std::string(": ") + x.what();
  }
  return nullptr;
}

rt::Task<int> MapStore::read_old(epoch_t from, epoch_t to, Helper& helper, std::map<epoch_t, StoredMapRef>* out,
                                 std::string* why) {
  for (int tries = 1;; ++tries) {
    const uint64_t before = storing_;
    const int r = co_await read_once(from, to, helper, out, why);
    // What a commit removes or replaces is gone before our entries say so: that is no damage.
    if (r != -EIO || (storing_ == before && !(before & 1)) || tries == 10) co_return r;
    while (storing_ & 1) co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(1));
  }
}

rt::Task<int> MapStore::read_once(epoch_t from, epoch_t to, Helper& helper, std::map<epoch_t, StoredMapRef>* out,
                                  std::string* why) {
  struct Read {
    epoch_t e;
    bool full;
    int r;
    ceph::bufferlist bytes;
  };
  out->clear();
  why->clear();
  if (!incs_.contains(from) && !fulls_.contains(from)) co_return -ENOENT;
  std::vector<epoch_t> starts;  // the full map before `from`; if that one is damaged, one before it
  for (auto& [f, en] : fulls_)
    if (f <= from) starts.push_back(f);
  int r = -ENOENT;
  for (auto start = starts.rbegin(); start != starts.rend(); ++start) {
    std::set<std::pair<epoch_t, bool>> want{{*start, true}};  // the incremental of an epoch first
    for (bool full : {false, true})
      for (auto it = of(full).upper_bound(*start); it != of(full).end() && it->first < to; ++it)
        want.emplace(it->first, full);
    std::vector<Read> all;
    for (auto [e, full] : want) {
      // (New maps are stored meanwhile, and the oldest removed.)
      if (!of(full).contains(e)) co_return -ENOENT;
      Read x{e, full, 0, {}};
      x.r = co_await read(full, e, &x.bytes);
      if (x.r < 0 && !of(full).contains(e)) co_return -ENOENT;
      all.push_back(std::move(x));
    }
    r = 0;
    const bool last = std::next(start) == starts.rend();  // none before it to try
    bool started = false;
    co_await helper.run([&] {
      out->clear();
      why->clear();
      std::shared_ptr<OSDMap> prev;
      for (size_t n = 0; n < all.size();) {
        const epoch_t e = all[n].e;
        std::shared_ptr<OSDMap> m;
        std::string bad;
        for (; n < all.size() && all[n].e == e; ++n) {
          auto& x = all[n];
          if (m || (!x.full && (!prev || prev->get_epoch() != e - 1))) continue;
          std::string w;
          if (x.r == 0) m = make(prev.get(), e, x.full, std::move(x.bytes), &w);
          else w = ": " + cpp_strerror(x.r);
          if (!m) bad += (bad.empty() ? "" : "; ") + std::string(x.full ? "the full map" : "the incremental") + w;
        }
        if (m) {
          started = true;
          if (e >= from) out->emplace(e, m);
        } else {
          // What comes before the damage is of no use without it.
          out->clear();
          if (r == 0) *why = "epoch " + std::to_string(e) + ": " + (bad.empty() ? "the map before it is missing" : bad);
          r = -EIO;
          if (!started && !last) return;
        }
        prev = std::move(m);
      }
    });
    if (started) break;
  }
  co_return r;
}

rt::Task<int> MapStore::load(Loaded* out) {
  fulls_.clear();
  incs_.clear();
  auto old = co_await omap(store_, kOldOid);
  marked_ = old.erase(kFormat) > 0;
  small_ = co_await omap(store_, kDir);
  std::set<epoch_t> bad_f, bad_i;  // (their entries cannot be read)
  for (auto& [k, v] : small_) {
    const bool full = k[0] == 'f';
    const epoch_t e = strtoul(k.c_str() + 1, nullptr, 10);
    Entry en;
    try {
      ceph::bufferlist b;
      en = decode_entry(v, &b);
      v = std::move(b);
    } catch (const ceph::buffer::error&) {
      (full ? bad_f : bad_i).insert(e);
      en.form = kData;  // (if it was in pieces, they go below)
    }
    of(full)[e] = en;
  }
  for (auto& [k, v] : old) {
    const epoch_t e = strtoul(k.c_str(), nullptr, 10);
    small_[k] = v;
    fulls_.try_emplace(e, Entry{kOld, v.length(), 0});
  }
  bool staged = false;
  co_await store_.read_index([&] { staged = bool(store_.lookup(kStaging)); });
  if (staged) {
    store::Txn t;  // a way back that was not finished
    t.remove(kStaging);
    if (int r = co_await store_.commit(std::move(t)); r < 0) co_return r;
  }
  // Pieces without an entry.
  std::set<std::string> lost;
  co_await store_.read_index([&] {
    lost.clear();
    if (auto on = store_.lookup(kPartsOid))
      store_.omap_scan(*on, "", false, [&](std::string_view pk, std::string_view) {
        const std::string k(pk.substr(0, pk.find('.')));
        const auto& m = of(k[0] == 'f');
        auto it = m.find(strtoul(k.c_str() + 1, nullptr, 10));
        if (it == m.end() || it->second.form != kParts) lost.insert(k);
        return true;
      });
  });
  if (!lost.empty()) {
    store::Txn t;
    for (auto& k : lost) t.omap_rmkeyrange(kPartsOid, k + ".", k + "/");
    if (int r = co_await store_.commit(std::move(t)); r < 0) co_return r;
  }

  if (fulls_.empty() && incs_.empty()) co_return 0;
  out->newest = std::max(fulls_.empty() ? 0 : fulls_.rbegin()->first, incs_.empty() ? 0 : incs_.rbegin()->first);
  const epoch_t from = out->newest >= kKept ? out->newest - kKept + 1 : 1;

  std::shared_ptr<OSDMap> prev;
  // The map of e, from what is stored of it; *why if it is damaged.
  auto make = [&](epoch_t e, std::string* why) -> rt::Task<std::shared_ptr<OSDMap>> {
    for (bool full : {false, true}) {
      if (!of(full).contains(e) || (!full && (!prev || prev->get_epoch() != e - 1))) continue;
      std::string what = full ? "the full map" : "the incremental";
      ceph::bufferlist bl;
      const int r = (full ? bad_f : bad_i).contains(e) ? -EIO : co_await read(full, e, &bl);
      if (r == 0) {
        std::string w;
        if (auto m = MapStore::make(prev.get(), e, full, std::move(bl), &w)) co_return m;
        what += w;
      } else {
        what += ": " + cpp_strerror(r);
      }
      *why += (why->empty() ? "" : "; ") + what;
    }
    co_return nullptr;
  };

  // Where to begin: the newest full map that is old enough, else (it is
  // damaged) one before it.
  std::string why;
  epoch_t e = 0;
  std::vector<epoch_t> starts;
  for (auto& [f, en] : fulls_)
    if (f <= from || starts.empty()) starts.push_back(f);
  for (auto s = starts.rbegin(); s != starts.rend() && !prev; ++s) {
    e = *s;
    prev = co_await make(e, &why);
  }
  if (!prev) {
    out->damaged = std::max(from, starts.empty() ? incs_.begin()->first : starts.back());
    out->why = starts.empty() ? "no full map" : why;
    small_.clear();
    co_return 0;
  }
  for (;;) {
    if (e >= from) out->maps[e] = prev;
    if (e >= out->newest) break;
    ++e;
    if (!incs_.contains(e) && !fulls_.contains(e)) {
      // The monitors did not have these when we asked: on from the next full map.
      // It came as one, so it has no incremental; else e was here, and a crash came
      // while it was being replaced.
      auto f = fulls_.lower_bound(e);
      auto i = incs_.lower_bound(e);
      if (f == fulls_.end() || (i != incs_.end() && i->first <= f->first)) {
        out->damaged = e;
        out->why = "it is missing";
        break;
      }
      e = f->first;
    }
    why.clear();
    auto m = co_await make(e, &why);
    if (!m) {
      out->damaged = e;
      out->why = why.empty() ? "the map before it is missing" : why;
      break;
    }
    prev = std::move(m);
  }
  small_.clear();
  co_return 0;
}

rt::Task<int> MapStore::to_old_form(store::Store& s, size_t* n, std::string* err) {
  *n = 0;
  MapStore ms(s);
  Loaded l;
  if (int r = co_await ms.load(&l); r < 0) {
    *err = "cannot read the maps: " + cpp_strerror(r);
    co_return r;
  }
  if (!ms.marked_) co_return 0;
  if (l.damaged) {
    *err = "the osdmap of epoch " + std::to_string(*l.damaged) + " is damaged (" + l.why +
           "): start the OSD once with this version, it gets it from the monitors";
    co_return -EIO;
  }
  // First all of them beside what is there, then the exchange in one commit.
  std::map<std::string, ceph::bufferlist> kv;
  store::Need need;
  need.keys = 2 * l.maps.size();
  for (auto& [e, m] : l.maps) {
    auto& bl = kv[digits(e)];
    m->encode(bl, CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED);
    need.bytes += bl.length();
    store::Txn t;
    t.omap_setkeys(kStaging, {{digits(e), bl}});
    if (t.record_bound() > s.max_record()) {
      *err = "the osdmap of epoch " + std::to_string(e) + " (" + std::to_string(bl.length()) +
             " bytes) is too large for the log of an older version";
      co_return -E2BIG;
    }
  }
  int r = s.has_room(need) ? 0 : -ENOSPC;
  for (auto it = kv.begin(); it != kv.end() && r == 0;) {
    store::Txn t;
    t.touch(kStaging);
    do {
      t.omap_setkeys(kStaging, {{it->first, it->second}});
      ++it;
    } while (it != kv.end() && t.record_bound() + it->second.length() < s.max_record() / 2);
    r = co_await s.commit(std::move(t));
  }
  if (r == 0) {
    store::Txn t;
    t.remove(kOldOid);
    t.touch(kStaging);
    t.rename(ghobject_t(kStaging), ghobject_t(kOldOid));
    for (bool full : {false, true})
      for (auto& [e, en] : ms.of(full))
        if (en.form == kData) t.remove(data_oid(full, e));
    t.remove(kPartsOid);
    t.remove(kDir);
    r = co_await s.commit(std::move(t));
  }
  if (r < 0) {
    store::Txn t;
    t.remove(kStaging);
    co_await s.commit(std::move(t));
    *err = r == -ENOSPC ? "no room: " + std::to_string(kv.size()) + " full maps need " +
                              std::to_string(need.bytes >> 20) + " MiB in core 0's store. Nothing was changed"
                        : cpp_strerror(r) + ". The maps are as they were";
    co_return r;
  }
  *n = kv.size();
  co_return 0;
}

}  // namespace nvosd::osd
