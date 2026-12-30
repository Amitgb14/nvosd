#include "store/btree.h"

#include <algorithm>
#include <cstring>

namespace nvosd::store {

void put_varint(std::string& s, uint64_t v) {
  while (v >= 0x80) {
    s.push_back(char(v | 0x80));
    v >>= 7;
  }
  s.push_back(char(v));
}
bool get_varint(const char*& p, const char* end, uint64_t* v) {
  uint64_t r = 0;
  for (unsigned shift = 0; p < end && shift < 64; shift += 7) {
    uint8_t b = uint8_t(*p++);
    r |= uint64_t(b & 0x7f) << shift;
    if (!(b & 0x80)) {
      *v = r;
      return true;
    }
  }
  return false;
}
static unsigned varint_size(uint64_t v) {
  unsigned n = 1;
  while (v >= 0x80) {
    v >>= 7;
    ++n;
  }
  return n;
}
void put_be64(std::string& s, uint64_t v) {
  for (int i = 56; i >= 0; i -= 8) s.push_back(char(v >> i));
}
uint64_t get_be64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v = v << 8 | uint8_t(p[i]);
  return v;
}

// ------------------------------------------------------------------ keys

// A string inside a key: ends with 00 01, a zero byte in it is 00 ff. So a
// string sorts before the longer ones it starts, whatever follows it.
static void put_string(std::string& s, std::string_view v) {
  for (char c : v) {
    s.push_back(c);
    if (c == '\0') s.push_back('\xff');
  }
  s.push_back('\0');
  s.push_back('\1');
}
static bool get_string(const char*& p, const char* end, std::string* v) {
  v->clear();
  while (p < end) {
    char c = *p++;
    if (c != '\0') {
      v->push_back(c);
      continue;
    }
    if (p == end) return false;
    char d = *p++;
    if (d == '\1') return true;
    if (d != '\xff') return false;
    v->push_back('\0');
  }
  return false;
}

std::string object_key(const ghobject_t& o) {
  const hobject_t& h = o.hobj;
  std::string k;
  k.reserve(48 + h.oid.name.size() + h.nspace.size() + h.get_key().size());
  k.push_back(kObjectSpace);
  k.push_back(o.max ? 1 : 0);
  k.push_back(char(uint8_t(o.shard_id.id) ^ 0x80));
  k.push_back(h.is_max() ? 1 : 0);
  put_be64(k, uint64_t(h.pool) ^ (1ull << 63));
  const uint32_t hash = h.is_max() ? 0 : h.get_bitwise_key_u32();
  for (int i = 24; i >= 0; i -= 8) k.push_back(char(hash >> i));
  put_string(k, h.nspace);
  // The effective key (the locator key, or the name), then the name: whether
  // it sorts before, as or after that key, and itself unless they are equal.
  const std::string& eff = h.get_effective_key();
  put_string(k, eff);
  int c = h.oid.name.compare(eff);
  k.push_back(c < 0 ? '<' : c == 0 ? '=' : '>');
  if (c != 0) put_string(k, h.oid.name);
  put_be64(k, uint64_t(h.snap));
  put_be64(k, o.generation);
  return k;
}

size_t object_key_size(const ghobject_t& o) {
  const hobject_t& h = o.hobj;
  auto of = [](const std::string& s) {  // (memchr: hardly any name has a zero byte)
    const bool zero = !s.empty() && std::memchr(s.data(), 0, s.size());
    return s.size() + (zero ? size_t(std::count(s.begin(), s.end(), '\0')) : 0) + 2;
  };
  const std::string& eff = h.get_effective_key();
  return 16 + of(h.nspace) + of(eff) + 1 + (h.oid.name != eff ? of(h.oid.name) : 0) + 16;
}

bool parse_object_key(std::string_view k, ghobject_t* o) {
  const char *p = k.data(), *end = p + k.size();
  if (end - p < 16 || *p != kObjectSpace) return false;
  const bool max = p[1], hmax = p[3];
  const int8_t shard = int8_t(uint8_t(p[2]) ^ 0x80);
  p += 4;
  const int64_t pool = int64_t(get_be64(p) ^ (1ull << 63));
  p += 8;
  uint32_t hash = 0;
  for (int i = 0; i < 4; ++i) hash = hash << 8 | uint8_t(*p++);
  std::string nspace, eff, name;
  if (!get_string(p, end, &nspace) || !get_string(p, end, &eff) || p == end) return false;
  const char order = *p++;
  if (order == '=') name = eff;
  else if (!get_string(p, end, &name)) return false;
  if (end - p != 16) return false;
  if (hmax) {
    *o = ghobject_t(hobject_t::get_max());
  } else {
    *o = ghobject_t(hobject_t(object_t(name), order == '=' ? std::string() : eff, get_be64(p),
                              hobject_t::_reverse_bits(hash), pool, nspace));
  }
  o->max = max;
  o->shard_id = shard_id_t(shard);
  o->generation = get_be64(p + 8);
  return true;
}

std::string omap_key(uint64_t nid, std::string_view key) {
  std::string k;
  k.reserve(9 + key.size());
  k.push_back(kOmapSpace);
  put_be64(k, nid);
  k.append(key);
  return k;
}
std::string ref_key(uint64_t group) {
  std::string k(1, kRefSpace);
  put_be64(k, group);
  return k;
}
std::string extent_key(uint64_t nid, uint64_t segment) {
  std::string k(1, kExtentSpace);
  put_be64(k, nid);
  put_be64(k, segment);
  return k;
}

// ------------------------------------------------------------------ pages

void PageRef::encode(std::string& s) const {
  put_varint(s, id);
  put_varint(s, len);
  s.append(reinterpret_cast<const char*>(&crc), 4);
  put_varint(s, runs.size());
  for (auto& [b, n] : runs) {
    put_varint(s, b);
    put_varint(s, n);
  }
}
bool PageRef::decode(const char*& p, const char* end) {
  uint64_t v, n;
  if (!get_varint(p, end, &id) || !get_varint(p, end, &v) || end - p < 4) return false;
  len = uint32_t(v);
  std::memcpy(&crc, p, 4);
  p += 4;
  if (!get_varint(p, end, &n) || n > uint64_t(end - p)) return false;
  runs.clear();
  for (uint64_t i = 0; i < n; ++i) {
    uint64_t b, c;
    if (!get_varint(p, end, &b) || !get_varint(p, end, &c)) return false;
    runs.emplace_back(b, uint32_t(c));
  }
  return id != 0 && uint64_t(blocks()) * kPageBlock >= len;
}

// Layout: magic u32, id u64, level u8, 3 zero bytes, entries u32, prefix
// length u32; the prefix; each entry's offset, u32; the entries: key length
// (less the prefix) and value length as varints, key, value.
constexpr uint32_t kPageMagic = 0x3147504e;  // "NPG1"

static size_t common_prefix(std::string_view a, std::string_view b) {
  size_t n = std::min(a.size(), b.size()), i = 0;
  while (i < n && a[i] == b[i]) ++i;
  return i;
}

uint64_t Page::entry_size(const Entry& e) {
  return 4 + varint_size(e.first.size()) + varint_size(e.second.size()) + e.first.size() + e.second.size();
}

std::string Page::build(uint64_t id, uint8_t level, const Entry* e, uint32_t n) {
  const uint32_t cp = n ? uint32_t(common_prefix(e[0].first, e[n - 1].first)) : 0;
  uint64_t total = kHeader + cp;
  for (uint32_t i = 0; i < n; ++i)
    total += 4 + varint_size(e[i].first.size() - cp) + varint_size(e[i].second.size()) +
             e[i].first.size() - cp + e[i].second.size();
  std::string b;
  b.reserve(total);
  b.append(reinterpret_cast<const char*>(&kPageMagic), 4);
  b.append(reinterpret_cast<const char*>(&id), 8);
  b.push_back(char(level));
  b.append(3, '\0');
  b.append(reinterpret_cast<const char*>(&n), 4);
  b.append(reinterpret_cast<const char*>(&cp), 4);
  if (n) b.append(e[0].first, 0, cp);
  const size_t table = b.size();
  b.append(size_t(n) * 4, '\0');
  for (uint32_t i = 0; i < n; ++i) {
    const uint32_t at = uint32_t(b.size());
    std::memcpy(b.data() + table + size_t(i) * 4, &at, 4);
    put_varint(b, e[i].first.size() - cp);
    put_varint(b, e[i].second.size());
    b.append(e[i].first, cp);
    b.append(e[i].second);
  }
  return b;
}

PagePtr Page::parse(std::string bytes, uint64_t id) {
  auto p = std::make_shared<Page>();
  p->bytes_ = std::move(bytes);
  const std::string& b = p->bytes_;
  if (b.size() < kHeader) return nullptr;
  uint32_t magic, cp;
  std::memcpy(&magic, b.data(), 4);
  std::memcpy(&p->id_, b.data() + 4, 8);
  p->level_ = uint8_t(b[12]);
  std::memcpy(&p->n_, b.data() + 16, 4);
  std::memcpy(&cp, b.data() + 20, 4);
  if (magic != kPageMagic || p->id_ != id) return nullptr;
  if (kHeader + uint64_t(cp) + uint64_t(p->n_) * 4 > b.size()) return nullptr;
  p->prefix_ = std::string_view(b).substr(kHeader, cp);
  p->offsets_ = b.data() + kHeader + cp;
  for (uint32_t i = 0; i < p->n_; ++i) {  // every entry inside the page
    uint32_t at;
    std::memcpy(&at, p->offsets_ + size_t(i) * 4, 4);
    if (at > b.size()) return nullptr;
    const char *q = b.data() + at, *end = b.data() + b.size();
    uint64_t kl, vl;
    if (!get_varint(q, end, &kl) || !get_varint(q, end, &vl) || kl > uint64_t(end - q) ||
        vl > uint64_t(end - q) - kl)
      return nullptr;
  }
  return p;
}

std::pair<std::string_view, std::string_view> Page::entry(uint32_t i) const {
  uint32_t at;
  std::memcpy(&at, offsets_ + size_t(i) * 4, 4);
  const char *q = bytes_.data() + at, *end = bytes_.data() + bytes_.size();
  uint64_t kl = 0, vl = 0;
  get_varint(q, end, &kl);
  get_varint(q, end, &vl);
  return {std::string_view(q, kl), std::string_view(q + kl, vl)};
}

uint64_t Page::whole_size() const {
  uint64_t n = 0;
  for (uint32_t i = 0; i < n_; ++i) {
    const uint64_t k = key_size(i), v = value(i).size();
    n += 4 + varint_size(k) + varint_size(v) + k + v;
  }
  return n;
}

std::string Page::key(uint32_t i) const {
  std::string k(prefix_);
  k.append(entry(i).first);
  return k;
}

PageRef Page::child(uint32_t i) const {
  auto v = value(i);
  const char* p = v.data();
  PageRef r;
  if (!r.decode(p, p + v.size())) r = PageRef();
  return r;
}

uint32_t Page::lower_bound(std::string_view k) const {
  const int c = k.substr(0, prefix_.size()).compare(prefix_);
  if (c < 0) return 0;  // k sorts before every key here (or is a part of the prefix)
  if (c > 0) return n_;
  k.remove_prefix(prefix_.size());
  uint32_t lo = 0, hi = n_;
  while (lo < hi) {
    uint32_t mid = (lo + hi) / 2;
    if (entry(mid).first < k) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

uint32_t Page::child_for(std::string_view k) const {
  uint32_t i = lower_bound(k);
  if (i < n_ && k.size() == prefix_.size() + entry(i).first.size() && k.substr(0, prefix_.size()) == prefix_ &&
      k.substr(prefix_.size()) == entry(i).first)
    return i;
  return i ? i - 1 : 0;
}

// ------------------------------------------------------------------ cache

void PageCache::set_limit(uint64_t bytes) {
  auto l = lock();
  limit_ = bytes;
  trim();
}
PagePtr PageCache::get(uint64_t id) {
  auto l = lock();
  auto it = pages_.find(id);
  if (it == pages_.end()) {
    ++misses_;
    return nullptr;
  }
  ++hits_;
  lru_.splice(lru_.end(), lru_, it->second.lru);
  return it->second.page;
}
bool PageCache::has(uint64_t id) const {
  auto l = lock();
  return pages_.count(id) > 0;
}
void PageCache::put(PagePtr p) {
  auto l = lock();
  auto [it, fresh] = pages_.try_emplace(p->id());
  if (!fresh) return;
  lru_.push_back(p->id());
  bytes_ += p->memory();
  it->second = {std::move(p), std::prev(lru_.end())};
  trim();
}
void PageCache::erase(uint64_t id) {
  auto l = lock();
  auto it = pages_.find(id);
  if (it == pages_.end()) return;
  bytes_ -= it->second.page->memory();
  lru_.erase(it->second.lru);
  pages_.erase(it);
}
void PageCache::trim() {
  while (bytes_ > limit_ && lru_.size() > 1) {  // the newest stays
    auto it = pages_.find(lru_.front());
    bytes_ -= it->second.page->memory();
    pages_.erase(it);
    lru_.pop_front();
  }
}
uint64_t PageCache::bytes() const {
  auto l = lock();
  return bytes_;
}
uint64_t PageCache::hits() const {
  auto l = lock();
  return hits_;
}
uint64_t PageCache::misses() const {
  auto l = lock();
  return misses_;
}

// ----------------------------------------------------------------- cursor

void TreeCursor::seek(std::string_view key) {
  path_.clear();
  if (!root_) return;
  PagePtr p = f_.fetch(root_);
  while (p->level() > 0) {
    uint32_t i = p->child_for(key);
    path_.push_back({p, i});
    p = f_.fetch(p->child(i));
  }
  uint32_t i = p->lower_bound(key);
  path_.push_back({std::move(p), i});
  settle();
}
void TreeCursor::next() {
  ++path_.back().i;
  settle();
}
void TreeCursor::settle() {
  while (!path_.empty()) {
    auto& s = path_.back();
    if (s.i >= s.page->size()) {
      path_.pop_back();
      if (!path_.empty()) ++path_.back().i;
      continue;
    }
    if (s.page->level() == 0) {
      key_ = s.page->key(s.i);
      return;
    }
    PagePtr c = f_.fetch(s.page->child(s.i), s.page.get(), s.i);
    path_.push_back({std::move(c), 0});
  }
}

}  // namespace nvosd::store
