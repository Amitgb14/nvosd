#include "store/index.h"

#include <algorithm>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <iostream>

#include "include/crc32c.h"
#include "rt/aligned.h"
#include "store/extent.h"

namespace nvosd::store {

thread_local int NoWait::depth = 0;

namespace {

// An object's extents are entries of their own, one per segment of this many
// bytes that has any (by where they start), so that a small write to a large
// object rewrites one of them; unless all are this small: then they are in
// the object's entry.
constexpr unsigned kSegmentShift = Index::kSegmentShift;
constexpr uint64_t kInlineExtents = Index::kInlineExtents;

// What things take in memory, about: map nodes, small heap blocks.
constexpr uint64_t kExtentMemory = 112;
constexpr uint64_t kAttrMemory = 240;
constexpr uint64_t kOmapMemory = 144;
constexpr uint64_t kObjectMemory = 640;
constexpr uint64_t kRefMemory = 96;
constexpr uint64_t kSegmentMemory = 48;

uint64_t segment_of(uint64_t off) { return off >> kSegmentShift; }

// An extent's size in the tree, about.
uint64_t encoded_size(const Extent& e) { return 18 + 4 * uint64_t(csum_range(e).n); }
uint64_t memory_of(const Extent& e) {
  // (Pieces of one allocation share its csums: each counts its own part.)
  return kExtentMemory + (e.csums ? 64 + 4 * uint64_t(csum_range(e).n) : 0);
}
// Of an extent, and of an object's: what they take in memory only. (At least: no
// extent of a segment takes 8 bytes more than encoded_size().)
uint64_t extra_of(const Extent& e) { return memory_of(e) - encoded_size(e) - 8; }
uint64_t extents_extra(const Onode& on) { return on.extent_memory - on.extent_bytes - 8 * on.extents.size(); }

bool big_pair(const std::string& k, const std::optional<std::string>& v) {
  return v && Index::large_pair(k.size(), v->size());
}

// The index cannot be read: nothing true can be said about any object, and an
// object taken for missing would be made anew. As BlueStore does when RocksDB
// fails.
[[noreturn]] void fatal(const std::string& what) {
  std::cerr << "nvosd store: the index is damaged: " << what << std::endl;
  std::abort();
}

void put_extents(std::string& s, const std::map<uint64_t, Extent>& all, uint64_t lo, uint64_t hi) {
  auto b = all.lower_bound(lo), e = hi == UINT64_MAX ? all.end() : all.lower_bound(hi);
  put_varint(s, uint64_t(std::distance(b, e)));
  for (; b != e; ++b) {
    const Extent& x = b->second;
    put_varint(s, b->first - lo);
    put_varint(s, x.alloc / kPageBlock);
    put_varint(s, x.alloc_blocks);
    put_varint(s, x.skip);
    put_varint(s, x.len);
    auto [first, n] = csum_range(x);
    s.push_back(char((x.shared ? 1 : 0) | (n ? 2 : 0)));
    s.append(reinterpret_cast<const char*>(&x.crc), 4);
    if (n) s.append(reinterpret_cast<const char*>(x.csums->data() + first), size_t(n) * 4);
  }
}
bool get_extents(const char*& p, const char* end, uint64_t base, std::map<uint64_t, Extent>* out,
                 CsumShare* share) {
  uint64_t n;
  if (!get_varint(p, end, &n)) return false;
  while (n--) {
    uint64_t off, alloc, blocks, skip, len;
    if (!get_varint(p, end, &off) || !get_varint(p, end, &alloc) || !get_varint(p, end, &blocks) ||
        !get_varint(p, end, &skip) || !get_varint(p, end, &len) || end - p < 5)
      return false;
    Extent e;
    e.alloc = alloc * kPageBlock;
    e.alloc_blocks = uint32_t(blocks);
    e.skip = uint32_t(skip);
    e.len = uint32_t(len);
    const uint8_t flags = uint8_t(*p++);
    std::memcpy(&e.crc, p, 4);
    p += 4;
    e.shared = flags & 1;
    if (blocks == 0 || len == 0 || skip + len > blocks * kPageBlock) return false;
    if (flags & 2) {
      auto v = csum_room(e, share);
      e.csums = v;
      auto [first, k] = csum_range(e);
      if (uint64_t(end - p) < uint64_t(k) * 4) return false;
      std::memcpy(v->data() + first, p, size_t(k) * 4);
      p += size_t(k) * 4;
    }
    out->emplace_hint(out->end(), base + off, std::move(e));
  }
  return true;
}

// A value kept in the index: its own exact-size buffer when it shares a
// much larger one (a received message, a whole record), so it does not
// pin that buffer for as long as the key lives.
void own(ceph::bufferlist& v) {
  if (v.length() == 0) return;
  if (v.get_num_buffers() == 1 && v.front().raw_length() <= v.length() + 64) return;
  v.rebuild();
}

}  // namespace

// ------------------------------------------------------------ onode cache

void Index::OnodeCache::set_limit(uint64_t bytes) {
  auto l = lock();
  limit_ = bytes;
  trim();
}
std::shared_ptr<Onode> Index::OnodeCache::get(const ghobject_t& o) {
  auto l = lock();
  auto& m = map_of(o);
  auto it = m.find(o);
  if (it == m.end()) return nullptr;
  lru_.splice(lru_.end(), lru_, it->second.lru);
  return it->second.on;
}
void Index::OnodeCache::put(const ghobject_t& o, std::shared_ptr<Onode> on) {
  auto l = lock();
  auto [it, fresh] = map_of(o).try_emplace(o);
  if (fresh) {
    lru_.push_back(&it->first);
    it->second.lru = std::prev(lru_.end());
  } else {
    bytes_ -= it->second.bytes;
    lru_.splice(lru_.end(), lru_, it->second.lru);
  }
  it->second.bytes = on->memory;
  it->second.on = std::move(on);
  bytes_ += it->second.bytes;
  trim();
}
void Index::OnodeCache::erase(const ghobject_t& o) {
  auto l = lock();
  auto& m = map_of(o);
  if (auto it = m.find(o); it != m.end()) drop(m, it);
}
void Index::OnodeCache::drop(Map& m, Map::iterator it) {
  bytes_ -= it->second.bytes;
  lru_.erase(it->second.lru);
  m.erase(it);
}
void Index::OnodeCache::trim() {
  while (bytes_ > limit_ && lru_.size() > 1) {  // the newest stays
    auto& m = map_of(*lru_.front());
    drop(m, m.find(*lru_.front()));
  }
}
uint64_t Index::OnodeCache::bytes() const {
  auto l = lock();
  return bytes_;
}

// ----------------------------------------------------------------- memory

void Index::set_shared(bool shared) {
  shared_ = shared;
  pages_.set_shared(shared);
  onodes_.set_shared(shared);
}
void Index::set_limit(uint64_t bytes) {
  limit_ = bytes;
  balanced_at_ = UINT64_MAX;
  changed();
}
// The caches get what the layers leave, and an eighth each at least.
void Index::changed() {
  const uint64_t used = layer_bytes();
  if (balanced_at_ != UINT64_MAX && std::max(used, balanced_at_) - std::min(used, balanced_at_) < limit_ / 32)
    return;
  balanced_at_ = used;
  const uint64_t each = std::max(limit_ / 8, (limit_ - std::min(limit_, used)) / 2);
  pages_.set_limit(each);
  onodes_.set_limit(each);
}
uint64_t Index::base_memory(const ghobject_t& o, const Onode& on) {
  uint64_t n = kObjectMemory + 2 * (o.hobj.oid.name.size() + o.hobj.nspace.size()) + on.omap_header.length();
  n += on.extent_memory;
  for (auto& [k, v] : on.xattrs) n += kAttrMemory + k.size() + v.length();
  return n;
}
void Index::grow(Onode& on, int64_t bytes) {
  on.memory += bytes;
  live_.bytes += bytes;
  count_big(on);
  changed();
}
void Index::count_pairs(const OmapChanges& ch, OmapIt b, OmapIt e, bool in) {
  bool last = b != ch.kv.begin() && big_pair(std::prev(b)->first, std::prev(b)->second);
  uint64_t big = 0, blocks = 0, bytes = 0, runs = 0;
  for (; b != e; ++b) {
    const bool now = big_pair(b->first, b->second);
    if (now) {
      const uint64_t n = kPairBytes + b->first.size() + b->second->size();
      if (in) live_.largest = std::max(live_.largest, n);
      ++big;
      bytes += n;
      blocks += (Page::kHeader + n + kPageBlock - 1) / kPageBlock;
      runs += !last;
    }
    last = now;
  }
  runs += e != ch.kv.end() && !last && big_pair(e->first, e->second);
  auto count = [in](uint64_t* to, uint64_t n) { *to += in ? n : -n; };
  count(&live_.big_pairs, big);
  count(&live_.big_blocks, blocks);
  count(&live_.big_bytes, bytes);
  count(&live_.runs, runs);
}
// How many of the object's entries that change may take more than a block: its own,
// and as many of its segments as its extents could fill.
void Index::count_big(Onode& on) {
  const uint64_t extents = on.extent_bytes + 8 * on.extents.size();
  const uint64_t own = on.memory - on.extent_memory + (on.segmented ? 0 : extents);
  const uint32_t n = (own > kBigEntry) + uint32_t(std::min<uint64_t>(on.dirty_segments.size(), extents / (Index::kBigEntry - kSegmentMemory)));
  live_.largest = std::max(live_.largest, own);
  live_.big += n;
  live_.big -= std::min<uint64_t>(live_.big, std::exchange(on.big, n));
}

// ---------------------------------------- the room for a checkpoint's pages
//
// blocks_for() says how many blocks a merge writes at most, for the changes of one
// layer. Why that is enough, case by case. (A block is 4096 bytes, a page of small
// entries one block with 4072 for them. An entry of more has a page of its own.)
//
// 1. Small pages next to each other. The merge fills a page before it begins the next,
//    so two neighbours have more than one page's bytes together: b bytes in a row make
//    at most b / 2036 + 1 pages. That is `bytes / kHalfPage` for what is new.
// 2. A leaf that changes was one page. One entry that comes to it makes two of it at
//    most (besides its own bytes): `2 * leaves`. Each further entry that comes to the
//    same leaf can part it once more: `shared`. But not more pages come of it than of
//    its bytes, 2 + 1, and one for each large entry between them: `leaves + apart`.
//    That is so for keys that are alike in a leaf, too, though a page is far larger if one of
//    another kind comes into it (#200): part of what was in a page is never larger, for it has
//    as much in common at least. So the pages there were, and one more for each entry, would do
//    for what is in a row of such leaves; and Builder::fit(), which takes as many entries as go
//    into a page, one after the other, never makes more than would do. Of the leaves beside
//    them, which do not change, one is written at most: if it is one page with what is left
//    (then it is none more, however many are joined so), or if that is less than a quarter,
//    and all that there is in the row: then they are two.
// 3. Large entries. An omap pair takes the blocks of its page: `blocks`, exactly. Of
//    objects and their extents we know the sum of the bytes only: they count with
//    their bytes, for 4073 or more are two halves, and for two blocks no more than 8168.
//    The small ones between two large ones are a page of their own, if only one byte:
//    `apart`. There are not more of those than large ones, and for pairs not more than
//    runs of them in the layer, and small ones that the tree has in the leaves that
//    change (kMostInLeaf in each). So a PG's log, large ones in a row, costs nothing more.
//    A large one that the tree has stays where it is: its page is kept (merge_leaf).
// 4. All of the tree. Its leaves can not be written more than once, with the bytes
//    they have: 2 * its blocks by case 1, however many entries change, and what is new
//    by 1 and 3. So the lower one of both counts. In an empty tree that is nothing: all
//    is in what is new. (Root::again: leaves that a merge has parted have no more bytes
//    than before, so it is less than 2 * the blocks.)
// 5. Pages above the leaves. Each leaf that changes has at most three, and there are
//    Root::above in all; each is written as two at most. For the new leaves: a reference
//    has a key as short as parts two leaves, and is taken for 64 bytes at most: 32 in
//    half a page. After a mount `above` is a guess, with 128 bytes.
//    Keys that begin alike for hundreds of bytes, but not with the rest of their page, make
//    longer ones (#182). With those it holds because of this:
//    a. A page above the leaves has two children at least (Merger::Builder::least()). So there
//       are fewer than leaves, and at most log2(leaves) levels, whatever the keys. A page of
//       more than a block has three at most: it is as large as its longest three references.
//    b. References of half a page at most, n of them put into a page of one block: that makes
//       n + 1 pages at most. For each page but the last ends where the next reference does not
//       fit, so it is more than half full, and it and the next are more than one page's bytes:
//       n + 2 pages would have more than 1 + n / 2 blocks. So of n new references at one level
//       come n at the next, no more, and a leaf that is parted writes two pages at each level:
//       `2 * levels * leaves`, as for short keys. (Also if a page that is left with one child
//       goes to the one beside it: that is one reference more there, and its own page is gone.)
//    c. If the changes are dense, all pages above (A) are written, and those new ones. At the
//       lowest level these are n at most, and as many as their bytes fill by case 1. At each
//       further level they are half of the children by a, so in all levels 2 * n + A at most.
//       With the A that are written again: 2 * A, and `long_above()` for the n.
//    d. A reference of more than half a page can part one page in three: what is before it, it
//       with one more, and what is after it. So two come at the next level, but there they are
//       next to each other, and are two again: three pages for each. The one more, and what
//       is after it, may be large and old: that is with all_above, or `larger`. Of the new
//       references each is once in a level at most: `levels` times their blocks, or, if the
//       changes are dense, as many as there are at each level by c (long_above()).
//    e. A reference to a new leaf is one byte longer at most than what its neighbours have in
//       common, so than either of them. It counts for the one after it if that came with the
//       layer: each new key once, with `long_bytes` in all. Else for the one before it: then
//       the one after it was in the tree, and is as long: so that is once more for each, but
//       no longer than Root::longest (or than those of the merge before). If the keys in the
//       tree are not known, it is `long_bytes` once more (second()).
//    f. Or both were in the tree (or will be, once the layers are in it), in the leaf that is
//       parted now. They were in one page, so the reference has half a page at most (`old`),
//       and there are no more such leaves than long keys in the tree (Root::long_keys).
//       Root::longest says if there are so long ones. If that is not known, it is taken for
//       half a page: by b that is nothing for changes that are scattered.
//    g. A page above may be larger than a block. Those of the paths to the changes count with
//       what they have beyond it: as much as the largest page each, or as the longest three
//       references that the merge before puts there, and all of them no more than all in the
//       tree has (Root::wide).
//    h. The levels are three, or as many as the tree has and the merge before can add: one,
//       or with long keys, in it or in the tree, as many as its leaves could have.
//    Root::above and Root::wide are what the tree has, by the header, or counted at the mount
//    (Index::measure()).
// 6. A merge under way, and a layer that waits for the next: both must have their room,
//    so it is the sum, always. The first frees what it replaces only at its end, and that
//    is not counted on. The second meets a tree that has grown by what the first put in
//    (`before`): in case 4 that can be written again, in halves as well; there are more
//    pages above; and its changes may be in leaves that the first one parted (`split`).
// 7. Transactions that are not in the index yet: Need says what they add, with the same
//    rules, so it is not less than what they make of the sums above once they are in.
//    That holds for the tree it was reckoned over: a commit that had to wait reckons again,
//    if a checkpoint has made another one meanwhile. (One leaf may be thousands then.)
//    What an object has already counts from its first change in a layer on, all of it
//    (Need::held). Stats: need_over, kept_over and ckpt_over say if 7, 6 or 1 to 5 fail.
// 8. The counts of who shares blocks, one entry for kRefGroup of them: as leaves
//    (count_span()), each written as two, with those above. All of them together are never
//    more than count_blocks_, wherever in the store the shared blocks are: that is what they
//    have if every block is shared, and no two neighbours by the same number.
// 9. A transaction that only removes objects goes in as long as the store works at all: for
//    those alone the store keeps Store::Impl::own() free. That holds, because:
//    - One object always fits into it, whatever it is. Its own leaf and those at the ends of
//      its omap and of its extents are 5: 2 * 5 + 2 * 3 * 5 + 16 = 56 blocks, 1 for the
//      bytes reckoned with them, and all counts. That is with keys up to kShortKey and three
//      levels. With longer ones, more levels or larger pages above it is more, by case 5, so
//      the store asks for these 5 leaves here (Store::Impl::one_object()): it grows with what
//      is in the tree, and with what a commit brings, which must leave that much free itself.
//      (What lies between the ends is not written, and read only to count long keys.) So none has to go in steps. A batch may not fit: the store says how many
//      do, by the most that commit() can reckon (Store::removals_that_fit()).
//    - All others leave it free. So it is there, once what is in the layers is on the disk.
//    - And it is there again after the removal's checkpoint, which gives back what it replaced.
//      The tree has no more pages then than before: a leaf that only loses entries is one
//      page again, and so are two that are written as one.
//    - But for the counts. An extent that goes takes 22 bytes with it, and may part a run of
//      equal counts in three, which are 6 more: the tree has less bytes, but a full leaf of
//      counts becomes two. If the shared blocks are all over the store, that can be so for
//      each of these leaves, though for each only once: its halves have room then. They are
//      half of count_blocks_ at most as long as they are full. So what is there after any
//      number of removals is less by that half, and own() has it on top: 3/2 count_blocks_.
//    - A page of 2 MiB or more in the tree can make those above larger (`wide`). That goes for
//      all of these sums, and for own() as a whole.
//    A client's delete comes with a log entry, so it is not one of these. Its room is
//    Store::Impl::slack(), which admit() keeps from all that remove nothing: twice what 40
//    entries take, on top of own().
uint64_t Index::blocks_for(const Change& c, const Change* before) const {
  if (c.leaves == 0 && c.counts == 0) return 0;
  static_assert(Page::kTarget == kPageBlock);
  const uint64_t fresh = c.fresh();
  const uint64_t longest = std::max(std::max(root_.longest, live_.longest), std::max(frozen_ ? frozen_->longest : 0, c.longest));
  // (d. A reference has some 30 bytes besides its key.)
  const uint64_t pages = longest > kHalfPage ? 3 : 2;
  const uint64_t past_old = std::min(past_short(longest), kHalfPage);
  const uint64_t parted = std::min(2 * c.leaves + std::min(c.shared, c.leaves + c.apart), root_.again + (before ? 2 * before->grown() : 0));
  // (Of keys up to kLongKey any number may be in the tree. Of longer ones there are so many.)
  const uint64_t leaves = root_.again + (before ? 2 * before->grown() : 0), usual = std::min(past_old, kLongKey - kShortKey);
  const uint64_t olds = !root_.keys_known ? parted : std::min(parted, root_.long_keys + (before ? before->longs : 0));
  // (A page above can be larger: a large page in many runs has a long reference.)
  const uint64_t all_above = root_.above + (before ? before->leaves_out() / 32 + 4 + before->refs : 0) + 4, wide = 1 + root_.largest / 512;
  // (h. With long keys in either of them, a few new leaves can give more levels than one.)
  const bool long_keys = before && std::max(root_.longest, before->longest) > kLongKey;
  const uint64_t more_levels = long_keys ? uint64_t(std::bit_width(before->leaves_out())) : before ? 1 : 0;
  const uint64_t levels = std::max<uint64_t>(3, root_.levels + more_levels);
  const uint64_t counted = (c.counts + 4) / 5;
  const uint64_t most_wide = std::max<uint64_t>(root_.largest, long_keys ? 3 * std::max(root_.longest, before->longest) / kPageBlock + 2 : 1);
  const uint64_t larger = std::min(root_.wide + (before ? before->refs : 0), levels * (c.leaves + counted) * (most_wide - 1));
  // (With one level more: the tree can get a new root.)
  const uint64_t large = c.longest > kHalfPage ? (levels + 1) * (c.long_bytes + second(c).second) / kPageBlock : 0;
  const uint64_t scattered = pages * (levels * c.leaves + larger) + large;
  const uint64_t some_leaves = 2 * c.leaves + std::min(c.shared, c.leaves + c.apart), all = leaves + c.apart;
  // (`old` is only in what dense changes write. A commit's few are not: most of them need not reckon it.)
  uint64_t old = 0;
  if (scattered > pages * all_above || some_leaves + scattered * wide > all) {
    old = long_above(parted, parted, usual, parted * usual, leaves);
    if (past_old > usual) old += long_above(parted, olds, past_old, olds * past_old, leaves);
  }
  const uint64_t above = std::min(scattered, pages * all_above + old) * wide;
  const uint64_t counts = std::min(2 * counted + pages * std::min(levels * counted, all_above) * wide, count_blocks_ * wide);
  const uint64_t some = some_leaves + above;
  // (All of the leaves once more, and what is above them: `all` has the pages above as well.)
  return std::min(some, all + old) + fresh + (fresh + c.apart) / 32 + c.refs + counts + 16;
}
// The blocks that so many new references take in all levels above the leaves, on top of a 32nd
// of a page for each, by case 5 c. `longs` of them are longer than kShortKey, by `past` bytes at
// most, and by `most` all together; the tree has so many leaves already. Never less for more of any of them: what a commit needs is
// reckoned with somewhat more than what comes (Store::need()).
uint64_t Index::long_above(uint64_t refs, uint64_t longs, uint64_t past, uint64_t most, uint64_t leaves) {
  if (refs == 0 || longs == 0 || past == 0 || most == 0) return 0;
  const uint64_t parts = past + kShortKey > kHalfPage ? 2 : 1;  // pages more that one can make
  uint64_t blocks = 0;
  for (uint64_t n = refs;; leaves /= 2) {  // (leaves: at each level, how many are there below it)
    const uint64_t l = std::min(n, longs), b = std::min(l * past, most);
    // They fill pages by half at least, or are in one each, with one of what is after them.
    // And all have two children (a).
    const uint64_t pages = std::min(std::min(parts * n, std::min(parts * b / kHalfPage, 2 * l) + 1), (n + leaves) / 2 + 1);
    const uint64_t others = 2 * kShortKey * n / kHalfPage;  // (at the lowest level that 32nd)
    blocks += pages + (n == refs ? n / 4096 : others) + (parts > 1 ? b / Page::kTarget : 0);
    if (n == 1) break;
    n = std::min((n + 1) / 2, pages + others);
  }
  return blocks;
}
// What of new keys can be in a reference a second time, by case 5 e: how many, and their bytes.
std::pair<uint64_t, uint64_t> Index::second(const Change& c) const {
  if (!root_.page && !frozen_) return {0, 0};
  uint64_t old = past_short(std::max(root_.longest, frozen_ ? frozen_->longest : 0));
  if (!root_.keys_known) old = UINT32_MAX;
  return {old ? c.longs : 0, std::min(c.long_bytes, c.longs * std::min(old, past_short(c.longest)))};
}
uint64_t Index::blocks_for(uint64_t keys, uint64_t bytes, uint64_t longest) const {
  Change c;
  c.longest = longest;
  c.leaves = keys;
  c.bytes = bytes;
  return blocks_for(c, nullptr);
}
// Of a layer, with `more` to come. again: as Root::again. The tree has `split` more
// leaves than when the layer's changes looked theirs up.
Index::Change Index::change_of(const Layer& l, uint64_t again, uint64_t split, const Need& more) const {
  constexpr uint64_t kMostInLeaf = kPageBlock / 4;  // entries: with a key of 2 bytes, and no value
  Change c;
  // (The keys of `more` that go into one leaf now may find it parted.)
  c.leaves = l.keys - l.walked + more.keys + std::min(l.walked + more.pairs, l.leaves.size() + l.moved + split);
  c.shared = l.keys + more.keys + more.pairs - c.leaves;
  const uint64_t bytes = l.tree_bytes();
  c.bytes = bytes - std::min(bytes, l.big_bytes + l.ref_bytes) + more.bytes + more.held;
  c.counts = l.ref_span + more.counts;
  c.blocks = l.big_blocks;
  c.longest = std::max(l.longest, more.longest);
  c.long_bytes = l.long_bytes + more.long_bytes;
  c.apart = l.big + more.large +
            std::min(l.big_pairs, l.runs + more.pairs + kMostInLeaf * std::min(c.leaves, again));
  c.longs = l.longs + more.longs;
  const auto [again_longs, again_bytes] = second(c);
  c.refs = long_above(c.fresh() + c.apart, c.longs + again_longs, past_short(c.longest), c.long_bytes + again_bytes, again);
  return c;
}
uint64_t Index::blocks_needed(const Need& more) const {
  if (!frozen_) return blocks_for(change_of(live_, root_.again, 0, more), nullptr);
  const Change& f = frozen_change_;
  return merge_most_ + blocks_for(change_of(live_, root_.again + 2 * f.grown(), f.leaves_out(), more), &f);
}
uint64_t Index::largest() const {
  const uint64_t coming = std::max(live_.largest, frozen_ ? frozen_->largest : 0);
  return std::max<uint64_t>(root_.largest, coming / kPageBlock + 1);
}
uint64_t Index::blocks_needed() const { return blocks_needed(Need{}); }
uint64_t Index::unheld(const ghobject_t& o, const Onode* on) const {
  // (One that this layer has removed comes with all it has, as if it were new.)
  if (auto it = live_.objects.find(o); it != live_.objects.end() && it->second.on) return 0;
  if (!on) return base_memory(o, {});
  return on->memory - std::min(on->memory, extents_extra(*on));
}
// Less what an omap entry takes in memory only: in a page it has some 20 bytes
// besides its key and value. And an object is in the layer with all its extents, in
// memory: with 1024 of a block each that is ten times what they are in the tree.
// (Only the segments that changed go there, but many small writes change them all.)
// Of a range that goes, nothing is written: its ends can be keys of any length.
uint64_t Index::Layer::tree_bytes() const {
  return bytes - std::min(bytes, pairs * (kOmapMemory - kPairBytes) + extents_extra + hole_bytes);
}

uint64_t Index::LeafWalk::leaf(std::string_view k) {
  const std::string key = omap_key(nid_, k);
  if (known_ && (last_ || (!end_.empty() && key < end_))) return id_;
  known_ = true;
  if (!ix_.root_.page) {
    last_ = true;
    return id_ = 0;
  }
  PageRef r = ix_.root_.page;
  uint8_t level = 1;  // of the page r is in
  end_.clear();
  last_ = true;       // (of the whole tree)
  // The root may be the only leaf.
  PagePtr p = ix_.fetch(r, nullptr, 0);
  if (p->level() == 0) return id_ = r.id;
  do {
    level = p->level();
    const uint32_t i = p->child_for(key);
    if (i + 1 < p->size()) {
      end_ = p->key(i + 1);
      last_ = false;
    }
    r = p->child(i);
    if (level > 1) p = ix_.fetch(r, nullptr, 0);
  } while (level > 1);
  return id_ = r.id;
}

// ------------------------------------------------------------------ pages

PagePtr Index::checked(const PageRef& r, const char* blocks) {
  if (ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(blocks), r.len) != r.crc) return nullptr;
  return Page::parse(std::string(blocks, r.len), r.id);
}

PagePtr Index::read_page_now(const PageRef& r, int* rc) const {
  rt::AlignedBuf b(uint64_t(r.blocks()) * kPageBlock, rt::AlignedBuf::Uninit{});
  for (uint32_t tries = 0;; ++tries) {
    PagePtr p;
    if ((*rc = io_.read_now(r, b.data())) == 0) p = checked(r, b.data());
    if (p && tries) reread_ok_.fetch_add(1, std::memory_order_relaxed);
    if (p || tries >= read_retries_) return p;
  }
}
rt::Task<PagePtr> Index::read_page(PageRef r, int* rc) {
  rt::AlignedBuf b(uint64_t(r.blocks()) * kPageBlock, rt::AlignedBuf::Uninit{});
  for (uint32_t tries = 0;; ++tries) {
    PagePtr p;
    if ((*rc = co_await io_.read(r, b.data())) == 0) p = checked(r, b.data());
    if (p && tries) reread_ok_.fetch_add(1, std::memory_order_relaxed);
    if (p || tries >= read_retries_ || io_.closed()) co_return p;
  }
}

PagePtr Index::fetch(const PageRef& r, const Page* parent, uint32_t i) const {
  if (!r) fatal("a bad page reference");
  if (auto p = pages_.get(r.id)) return p;
  if (NoWait::active()) {
    PagesMissing m;
    m.pages.push_back(r);
    constexpr uint32_t kAhead = 8;
    if (parent && parent->level() == 1)
      for (uint32_t j = i + 1; j < parent->size() && j <= i + kAhead; ++j)
        if (PageRef a = parent->child(j); a && !pages_.has(a.id)) m.pages.push_back(std::move(a));
    throw m;
  }
  int rc = 0;
  ++blocking_reads_;
  PagePtr p = read_page_now(r, &rc);
  if (!p) fatal("page " + std::to_string(r.id) + (rc < 0 ? ": read error " + std::to_string(rc) : ": bad checksum"));
  pages_.put(p);
  return p;
}
void Index::load_now(const std::vector<PageRef>& pages) const {
  for (auto& r : pages) {
    if (pages_.has(r.id)) continue;
    int rc = 0;
    if (auto p = read_page_now(r, &rc)) pages_.put(std::move(p));
  }
}
rt::Task<PagePtr> Index::load(PageRef r) {
  if (!r) fatal("a bad page reference");
  if (auto p = pages_.get(r.id)) co_return p;
  int rc = 0;
  PagePtr p = co_await read_page(r, &rc);
  // Left running when its store closed (or, in a test, went away): there is
  // no answer to give, so it goes no further.
  if (!p && io_.closed()) co_await std::suspend_always{};
  if (!p) fatal("page " + std::to_string(r.id) + (rc < 0 ? ": read error " + std::to_string(rc) : ": bad checksum"));
  co_return p;
}
rt::Task<void> Index::load_all(std::vector<PageRef> pages) {
  auto one = [](Index* ix, PageRef r, rt::WaitGroup* wg) -> rt::Task<void> {
    PagePtr p = co_await ix->load(std::move(r));
    ix->pages_.put(std::move(p));
    wg->done();
  };
  if (pages.size() == 1) {
    PagePtr p = co_await load(std::move(pages[0]));
    pages_.put(std::move(p));
    co_return;
  }
  rt::WaitGroup wg;
  wg.add(int(pages.size()));
  for (auto& r : pages) rt::spawn(one(this, std::move(r), &wg));
  co_await wg.wait();
}

void Index::load(const Root& root, uint64_t next_nid, uint64_t objects) {
  root_ = root;
  if (!root.page) root_.forget_all();
  root_.again = 2 * root.blocks;
  next_nid_ = next_nid;
  live_.first_nid = next_nid;
  objects_ = objects;
}

rt::Task<int> Index::check_root() {
  if (!root_.page) co_return 0;
  int rc = 0;
  PagePtr p = co_await read_page(root_.page, &rc);
  if (!p) co_return rc < 0 ? rc : -EIO;
  root_.levels = p->level();
  pages_.put(std::move(p));
  if (!root_.known) co_await measure();
  co_return 0;
}
// The header does not say what is above the leaves: an older build has written it. Reads those
// pages, some 50 times fewer than leaves, many at a time. The keys in the leaves stay unknown:
// for them the longest is taken that two can have in one page.
rt::Task<void> Index::measure() {
  uint64_t above = 0, wide = 0, longest = 0;
  bool all = true;
  std::vector<PageRef> level{root_.page}, next;
  for (uint64_t l = root_.levels; l > 0; --l, level = std::exchange(next, {})) {
    for (size_t at = 0; at < level.size(); at += kMeasured) {
      const size_t n = std::min(kMeasured, level.size() - at);
      std::vector<PagePtr> pages(n);
      rt::WaitGroup wg;
      wg.add(int(n));
      auto one = [](Index* ix, PageRef r, PagePtr* to, rt::WaitGroup* wg) -> rt::Task<void> {
        int rc = 0;
        *to = co_await ix->read_page(r, &rc);
        wg->done();
      };
      for (size_t i = 0; i < n; ++i) rt::spawn(one(this, level[at + i], &pages[i], &wg));
      co_await wg.wait();
      for (size_t i = 0; i < n; ++i) {
        above += level[at + i].blocks();
        wide += level[at + i].blocks() - 1;
        const PagePtr& p = pages[i];
        // (Not readable: who needs it gets an error, as ever. The store opens.)
        if (!p || p->level() != l) {
          all = false;
          continue;
        }
        for (uint32_t k = 0; k < p->size(); ++k) {
          longest = std::max<uint64_t>(longest, p->key_size(k));
          if (l > 1) {
            next.push_back(p->child(k));
            if (!next.back()) next.pop_back(), all = false;
          }
        }
      }
    }
  }
  root_.known = all;
  root_.keys_known = false;
  root_.above = all ? above : std::max(above, root_.blocks / 16 + 1);
  root_.wide = wide;
  root_.longest = std::max(longest, kHalfPage);
}

// ---------------------------------------------------------------- lookups

bool Index::tree_get(std::string_view key, PagePtr* page, std::string_view* value) const {
  if (!root_.page) return false;
  PagePtr p = fetch(root_.page, nullptr, 0);
  while (p->level() > 0) p = fetch(p->child(p->child_for(key)), nullptr, 0);
  const uint32_t i = p->lower_bound(key);
  if (i >= p->size() || p->key(i) != key) return false;
  *value = p->value(i);
  *page = std::move(p);
  return true;
}

std::string Index::encode_onode(const Onode& on) {
  std::string s;
  s.push_back(char((on.segmented ? 1 : 0) | (on.has_omap ? 2 : 0)));
  put_varint(s, on.nid);
  put_varint(s, on.size);
  put_varint(s, on.version);
  auto put_value = [&](const ceph::bufferlist& v) {
    put_varint(s, v.length());
    for (const auto& b : v.buffers()) s.append(b.c_str(), b.length());
  };
  put_varint(s, on.xattrs.size());
  for (auto& [k, v] : on.xattrs) {
    put_varint(s, k.size());
    s.append(k);
    put_value(v);
  }
  put_value(on.omap_header);
  if (!on.segmented) put_extents(s, on.extents, 0, UINT64_MAX);
  return s;
}
std::string Index::encode_segment(const Onode& on, uint64_t segment) {
  std::string s;
  const uint64_t lo = segment << kSegmentShift;
  const uint64_t hi = segment == segment_of(UINT64_MAX) ? UINT64_MAX : lo + (1ull << kSegmentShift);
  auto first = on.extents.lower_bound(lo);
  if (first == on.extents.end() || first->first >= hi) return s;  // none: no entry
  put_extents(s, on.extents, lo, hi);
  return s;
}

std::shared_ptr<Onode> Index::decode_onode(const ghobject_t& o, std::string_view v) const {
  auto bad = [&]() { fatal("an object's entry does not decode"); };
  auto on = std::make_shared<Onode>();
  const char *p = v.data(), *end = p + v.size();
  if (p == end) bad();
  const uint8_t flags = uint8_t(*p++);
  on->segmented = flags & 1;
  on->has_omap = flags & 2;
  uint64_t n;
  auto get_bytes = [&](std::string_view* out) {
    uint64_t len;
    if (!get_varint(p, end, &len) || len > uint64_t(end - p)) bad();
    *out = std::string_view(p, len);
    p += len;
  };
  auto to_list = [](std::string_view b) {
    ceph::bufferlist l;
    if (!b.empty()) l.append(ceph::buffer::copy(b.data(), b.size()));
    return l;
  };
  if (!get_varint(p, end, &on->nid) || !get_varint(p, end, &on->size) || !get_varint(p, end, &on->version) ||
      !get_varint(p, end, &n))
    bad();
  while (n--) {
    std::string_view k, val;
    get_bytes(&k);
    get_bytes(&val);
    on->xattrs.emplace_hint(on->xattrs.end(), std::string(k), to_list(val));
  }
  std::string_view h;
  get_bytes(&h);
  on->omap_header = to_list(h);
  CsumShare share;
  if (!on->segmented) {
    if (!get_extents(p, end, 0, &on->extents, &share)) bad();
  } else {
    const std::string first = extent_key(on->nid, 0);
    TreeCursor c(*this, root_.page);
    for (c.seek(first); c.valid() && c.key().size() == 17 && c.key().compare(0, 9, first, 0, 9) == 0; c.next()) {
      auto sv = c.value();
      const char *q = sv.data(), *qe = q + sv.size();
      if (!get_extents(q, qe, get_be64(c.key().data() + 9) << kSegmentShift, &on->extents, &share)) bad();
    }
  }
  for (auto& [off, e] : on->extents) {
    on->extent_bytes += encoded_size(e);
    on->extent_memory += memory_of(e);
  }
  on->memory = base_memory(o, *on);
  return on;
}

std::shared_ptr<Onode> Index::find_clean(const ghobject_t& o) const {
  if (auto on = onodes_.get(o)) return on;
  PagePtr page;
  std::string_view v;
  if (!tree_get(object_key(o), &page, &v)) return nullptr;
  auto on = decode_onode(o, v);
  onodes_.put(o, on);
  return on;
}

OnodeRef Index::find(const ghobject_t& o) const {
  if (auto it = live_.objects.find(o); it != live_.objects.end()) return it->second.on;
  if (frozen_)
    if (auto it = frozen_->objects.find(o); it != frozen_->objects.end()) return it->second.on;
  return find_clean(o);
}

void Index::scan(const ghobject_t& from, const std::function<bool(const ghobject_t&)>& fn) const {
  using It = std::map<ghobject_t, ObjectEntry>::const_iterator;
  It it[2], end[2];
  int layers = 0;
  for (const Layer* l : {&live_, static_cast<const Layer*>(frozen_.get())})
    if (l) {
      it[layers] = l->objects.lower_bound(from);
      end[layers++] = l->objects.end();
    }
  TreeCursor c(*this, root_.page);
  c.seek(object_key(from));
  ghobject_t at;  // the tree's
  bool tree = false;
  auto parse = [&] {
    tree = c.valid() && c.key()[0] == kObjectSpace;
    if (tree && !parse_object_key(c.key(), &at)) fatal("a bad object name");
  };
  parse();
  for (;;) {
    // The lowest name; the uppermost of those that have it says what it is.
    int who = -1;
    const ghobject_t* low = nullptr;
    for (int i = 0; i < layers; ++i)
      if (it[i] != end[i] && (!low || it[i]->first < *low)) {
        low = &it[i]->first;
        who = i;
      }
    if (tree && (!low || at < *low)) {
      low = &at;
      who = 2;
    }
    if (!low) return;
    if (who == 2 || it[who]->second.on)
      if (!fn(*low)) return;
    const ghobject_t name = *low;
    for (int i = 0; i < layers; ++i)
      if (it[i] != end[i] && it[i]->first == name) ++it[i];
    if (tree && at == name) {
      c.next();
      parse();
    }
  }
}

// ------------------------------------------------------------------- omap

const std::string* Index::OmapChanges::hole(std::string_view k) const {
  auto h = holes.upper_bound(k);
  if (h == holes.begin()) return nullptr;
  --h;
  return k < h->second ? &h->second : nullptr;
}

bool Index::omap_get(const Onode& on, std::string_view key, std::string* value) const {
  if (!on.has_omap) return false;
  for (const Layer* l : {&live_, static_cast<const Layer*>(frozen_.get())}) {
    if (!l) continue;
    auto o = l->omap.find(on.nid);
    if (o == l->omap.end()) continue;
    if (auto it = o->second.kv.find(key); it != o->second.kv.end()) {
      if (it->second) *value = *it->second;
      return it->second.has_value();
    }
    if (o->second.cleared || o->second.hole(key)) return false;
  }
  PagePtr page;
  std::string_view v;
  if (!tree_get(omap_key(on.nid, key), &page, &v)) return false;
  value->assign(v);
  return true;
}

void Index::omap_scan(const Onode& on, std::string_view from, bool after,
                      const std::function<bool(std::string_view, std::string_view)>& fn) const {
  if (!on.has_omap) return;
  using Kv = decltype(OmapChanges::kv);
  const OmapChanges* ch[2];
  Kv::const_iterator it[2];
  int layers = 0;
  bool tree = true;
  for (const Layer* l : {&live_, static_cast<const Layer*>(frozen_.get())}) {
    if (!l) continue;
    auto o = l->omap.find(on.nid);
    if (o == l->omap.end()) continue;
    ch[layers] = &o->second;
    it[layers++] = after ? o->second.kv.upper_bound(from) : o->second.kv.lower_bound(from);
    if (o->second.cleared) {
      tree = false;
      break;
    }
  }
  const std::string prefix = omap_key(on.nid, "");
  TreeCursor c(*this, root_.page);
  std::string_view tk;
  auto check = [&] {
    tree = c.valid() && c.key().size() >= prefix.size() && c.key().compare(0, prefix.size(), prefix) == 0;
    if (tree) tk = std::string_view(c.key()).substr(prefix.size());
  };
  if (tree) {
    c.seek(omap_key(on.nid, from));
    check();
    if (tree && after && tk == from) {
      c.next();
      check();
    }
  }
  for (;;) {
    int who = -1;
    std::string_view low;
    for (int i = 0; i < layers; ++i)
      if (it[i] != ch[i]->kv.end() && (who < 0 || std::string_view(it[i]->first) < low)) {
        low = it[i]->first;
        who = i;
      }
    if (tree && (who < 0 || tk < low)) {
      low = tk;
      who = 2;
    }
    if (who < 0) return;
    const std::string* hole = nullptr;  // removed by a layer above
    for (int i = 0; i < std::min(who, layers) && !hole; ++i) hole = ch[i]->hole(low);
    if (hole) {
      if (who == 2) {
        c.seek(omap_key(on.nid, *hole));
        check();
      } else {
        it[who] = ch[who]->kv.lower_bound(*hole);
      }
      continue;
    }
    if (who == 2) {
      if (!fn(low, c.value())) return;
    } else if (it[who]->second) {
      if (!fn(low, *it[who]->second)) return;
    }
    // Past this key, wherever it is. (`low` points into one of them.)
    bool same[2] = {false, false};
    for (int i = 0; i < layers; ++i) same[i] = it[i] != ch[i]->kv.end() && std::string_view(it[i]->first) == low;
    const bool same_tree = tree && tk == low;
    for (int i = 0; i < layers; ++i)
      if (same[i]) ++it[i];
    if (same_tree) {
      c.next();
      check();
    }
  }
}

// ---------------------------------------------------------------- changes

Onode* Index::mutate(const ghobject_t& o, bool create) {
  if (last_ != live_.objects.end() && last_->first == o) return last_->second.on.get();
  auto it = live_.objects.find(o);
  if (it != live_.objects.end() && it->second.on) {
    last_ = it;
    return it->second.on.get();
  }
  std::shared_ptr<Onode> on;
  bool fresh = false;
  if (it == live_.objects.end()) {
    // From below, to be changed here: the frozen layer's is copied (it is
    // being written), one from the cache is taken.
    bool below = false;
    if (frozen_)
      if (auto f = frozen_->objects.find(o); f != frozen_->objects.end()) {
        below = true;
        if (f->second.on) on = std::make_shared<Onode>(*f->second.on);
        // (Removed there: gone from the tree by the time this layer goes in.)
        fresh = !on;
      }
    if (!below) {
      on = find_clean(o);
      if (on) onodes_.erase(o);
      fresh = !on;
    }
    if (on) on->dirty_segments.clear();  // what the last checkpoint wrote
  }
  if (on) on->big = 0;  // (of another layer)
  if (!on) {
    if (!create) return nullptr;
    on = std::make_shared<Onode>();
    on->nid = next_nid_++;
    on->memory = base_memory(o, *on);
    ++objects_;
  }
  if (it == live_.objects.end()) {
    it = live_.objects.try_emplace(o).first;
    it->second.fresh = fresh;
    ++live_.keys;
    count_key(object_key_size(o));
  }
  live_.bytes += on->memory;
  live_.extents_extra += extents_extra(*on);
  count_big(*on);
  it->second.on = std::move(on);
  last_ = it;
  changed();
  return it->second.on.get();
}

void Index::remove(const ghobject_t& o) {
  Onode* on = mutate(o, false);
  if (!on) return;
  omap_clear(*on);
  if (auto it = live_.omap.find(on->nid); it != live_.omap.end() && !it->second.below) live_.omap.erase(it);
  if (on->nid < live_.first_nid && on->segmented) {
    live_.extents[on->nid] = nullptr;
    live_.keys += 2;  // the leaves at the range's ends
  } else {
    live_.extents.erase(on->nid);
  }
  live_.bytes -= std::min(live_.bytes, on->memory);
  live_.extents_extra -= std::min(live_.extents_extra, extents_extra(*on));
  live_.big -= std::min<uint64_t>(live_.big, on->big);
  // Its segments that changed go with the range, unread: they cost nothing by themselves.
  live_.keys -= std::min<uint64_t>(live_.keys, on->dirty_segments.size());
  live_.bytes -= std::min<uint64_t>(live_.bytes, kSegmentMemory * on->dirty_segments.size());
  auto it = std::exchange(last_, live_.objects.end());
  if (it->second.fresh) live_.objects.erase(it);
  else it->second.on = nullptr;
  --objects_;
  changed();
}

void Index::rename(const ghobject_t& from, const ghobject_t& to) {
  if (from == to || !mutate(from, false)) return;
  auto f = std::exchange(last_, live_.objects.end());
  std::shared_ptr<Onode> on = std::move(f->second.on);
  if (f->second.fresh) live_.objects.erase(f);
  else f->second.on = nullptr;
  auto [t, added] = live_.objects.try_emplace(to);
  if (added) {
    t->second.fresh = true;  // it does not exist, and not because this layer removed it
    ++live_.keys;
    count_key(object_key_size(to));
  }
  t->second.on = std::move(on);
  last_ = t;
}

void Index::dirty_segment(Onode& on, uint64_t off) {
  if (on.segmented) {
    if (on.dirty_segments.insert(segment_of(off)).second) {
      live_.extents[on.nid] = &on;
      live_.bytes += kSegmentMemory;
      ++live_.keys;
      count_big(on);
    }
    return;
  }
  if (on.extent_bytes <= kInlineExtents) return;
  on.segmented = true;
  for (auto& [o, e] : on.extents) dirty_segment(on, o);
  dirty_segment(on, off);
}
void Index::put_extent(Onode& on, uint64_t off, Extent e) {
  const uint64_t mem = memory_of(e);
  on.extent_bytes += encoded_size(e);
  on.extent_memory += mem;
  live_.extents_extra += extra_of(e);
  on.extents.insert_or_assign(off, std::move(e));
  grow(on, int64_t(mem));  // (first: count_big() needs `memory` in step with `extent_memory`)
  dirty_segment(on, off);
}
std::map<uint64_t, Extent>::iterator Index::erase_extent(Onode& on, std::map<uint64_t, Extent>::iterator it) {
  const uint64_t mem = memory_of(it->second);
  on.extent_bytes -= encoded_size(it->second);
  on.extent_memory -= mem;
  live_.extents_extra -= std::min(live_.extents_extra, extra_of(it->second));
  const uint64_t off = it->first;
  it = on.extents.erase(it);
  grow(on, -int64_t(mem));
  dirty_segment(on, off);
  return it;
}
void Index::extent_changed(Onode& on, uint64_t off) { dirty_segment(on, off); }

void Index::set_attr(Onode& on, const std::string& name, ceph::bufferlist v) {
  own(v);
  auto [it, added] = on.xattrs.try_emplace(name);
  int64_t d = int64_t(v.length()) - (added ? 0 : int64_t(it->second.length()));
  if (added) d += int64_t(kAttrMemory + name.size());
  it->second = std::move(v);
  grow(on, d);
}
void Index::rm_attr(Onode& on, std::string_view name) {
  auto it = on.xattrs.find(name);
  if (it == on.xattrs.end()) return;
  const int64_t d = int64_t(kAttrMemory + it->first.size() + it->second.length());
  on.xattrs.erase(it);
  grow(on, -d);
}
void Index::clear_attrs(Onode& on) {
  int64_t d = 0;
  for (auto& [k, v] : on.xattrs) d += int64_t(kAttrMemory + k.size() + v.length());
  on.xattrs.clear();
  grow(on, -d);
}
void Index::set_omap_header(Onode& on, ceph::bufferlist h) {
  own(h);
  const int64_t d = int64_t(h.length()) - int64_t(on.omap_header.length());
  on.omap_header = std::move(h);
  grow(on, d);
}

Index::OmapChanges& Index::omap_changes(Onode& on) {
  auto [it, added] = live_.omap.try_emplace(on.nid);
  if (added) {
    // No key below: an object of this layer, or one that had none so far.
    it->second.below = on.nid < live_.first_nid && on.has_omap;
    it->second.cleared = !it->second.below;
    live_.bytes += kOmapMemory;
  }
  return it->second;
}
void Index::omap_set(Onode& on, const std::string& key, std::string value, LeafWalk* leaves) {
  auto& ch = omap_changes(on);
  on.has_omap = true;
  auto it = ch.kv.lower_bound(key);
  const bool added = it == ch.kv.end() || it->first != key;
  count_pairs(ch, it, added ? it : std::next(it), false);
  if (added) {
    it = ch.kv.emplace_hint(it, key, std::nullopt);
    live_.bytes += kOmapMemory + key.size();
    ++live_.pairs;
    ++live_.keys;
    count_key(kOmapKey + key.size());
    if (leaves) {
      ++live_.walked;
      live_.leaves.insert(leaves->leaf(key));
    }
  } else if (it->second) {
    live_.bytes -= std::min<uint64_t>(live_.bytes, it->second->size());
  }
  live_.bytes += value.size();
  it->second = std::move(value);
  count_pairs(ch, it, std::next(it), true);
  changed();
}
void Index::omap_rm(Onode& on, const std::string& key, LeafWalk* leaves) {
  if (!on.has_omap) return;
  auto& ch = omap_changes(on);
  auto it = ch.kv.find(key);
  if (it != ch.kv.end() && it->second) {
    live_.bytes -= std::min<uint64_t>(live_.bytes, it->second->size());
    count_pairs(ch, it, std::next(it), false);
    it->second.reset();
    count_pairs(ch, it, std::next(it), true);
  }
  if (ch.cleared || ch.hole(key)) {
    if (it == ch.kv.end()) return;
    live_.bytes -= std::min<uint64_t>(live_.bytes, kOmapMemory + key.size());
    --live_.pairs;
    count_pairs(ch, it, std::next(it), false);
    it = ch.kv.erase(it);
    count_pairs(ch, it, it, true);
    return;
  }
  if (it == ch.kv.end()) {
    const auto next = ch.kv.lower_bound(key);
    count_pairs(ch, next, next, false);
    it = ch.kv.emplace_hint(next, key, std::nullopt);
    count_pairs(ch, it, std::next(it), true);
    live_.bytes += kOmapMemory + key.size();
    ++live_.pairs;
    ++live_.keys;
    if (leaves) {
      ++live_.walked;
      live_.leaves.insert(leaves->leaf(key));
    }
    changed();
  }
}
void Index::omap_rm_range(Onode& on, const std::string& first, const std::string& last) {
  // first > last is an empty range, as in RocksDB. Clients can send one.
  if (first >= last || !on.has_omap) return;
  auto& ch = omap_changes(on);
  auto b = ch.kv.lower_bound(first), e = ch.kv.lower_bound(last);
  for (auto it = b; it != e; ++it, --live_.pairs)
    live_.bytes -= std::min<uint64_t>(live_.bytes, kOmapMemory + it->first.size() + (it->second ? it->second->size() : 0));
  count_pairs(ch, b, e, false);
  ch.kv.erase(b, e);
  count_pairs(ch, e, e, true);
  if (ch.cleared) return;
  // One hole with those it meets.
  std::string lo = first, hi = last;
  auto h = ch.holes.upper_bound(lo);
  if (h != ch.holes.begin() && std::prev(h)->second >= lo) --h;
  while (h != ch.holes.end() && h->first <= hi) {
    lo = std::min(lo, h->first);
    hi = std::max(hi, h->second);
    h = ch.holes.erase(h);
  }
  live_.bytes += kOmapMemory + lo.size() + hi.size();
  live_.hole_bytes += kOmapMemory + lo.size() + hi.size();
  live_.keys += 2;  // the leaves at its ends
  ch.holes.emplace(std::move(lo), std::move(hi));
  changed();
}
void Index::omap_clear(Onode& on) {
  if (!on.has_omap) return;
  auto& ch = omap_changes(on);
  for (auto& [k, v] : ch.kv)
    live_.bytes -= std::min<uint64_t>(live_.bytes, kOmapMemory + k.size() + (v ? v->size() : 0));
  count_pairs(ch, ch.kv.begin(), ch.kv.end(), false);
  live_.pairs -= ch.kv.size();
  ch.kv.clear();
  ch.holes.clear();
  ch.cleared = true;
  live_.keys += 2;
}

std::string Index::refs_below(uint64_t group) const {
  if (frozen_)
    if (auto it = frozen_->refs.find(group); it != frozen_->refs.end()) return it->second.v;
  PagePtr page;
  std::string_view v;
  if (!tree_get(ref_key(group), &page, &v)) return {};
  return std::string(v);
}
// An entry's value: runs of blocks with the same count, as (blocks, count),
// from the group's first block to the last with one.
Index::Refs Index::refs(uint64_t group) const {
  Refs out{};
  auto it = live_.refs.find(group);
  const std::string v = it != live_.refs.end() ? it->second.v : refs_below(group);
  const char *p = v.data(), *end = p + v.size();
  for (uint64_t at = 0; p < end;) {
    uint64_t blocks, n;
    if (!get_varint(p, end, &blocks) || !get_varint(p, end, &n) || blocks == 0 || blocks > kRefGroup - at)
      fatal("bad reference counts");
    std::fill_n(out.begin() + at, blocks, uint32_t(n));
    at += blocks;
  }
  return out;
}
// What a group adds to the live layer's count_span().
uint64_t Index::span_of(std::map<uint64_t, RefEntry>::iterator it) const {
  const bool first = it == live_.refs.begin(), last = std::next(it) == live_.refs.end();
  const uint64_t to = last ? 0 : std::min(kApart, std::next(it)->first - it->first);
  if (first) return last ? kApart : to;
  const uint64_t from = std::min(kApart, it->first - std::prev(it)->first);
  return from + to - (last ? 0 : std::min(kApart, std::next(it)->first - std::prev(it)->first));
}
void Index::set_refs(uint64_t group, const Refs& n) {
  std::string v;
  uint32_t last = kRefGroup;
  while (last > 0 && n[last - 1] == 0) --last;
  for (uint32_t i = 0; i < last;) {
    uint32_t j = i + 1;
    while (j < last && n[j] == n[i]) ++j;
    put_varint(v, j - i);
    put_varint(v, n[i]);
    i = j;
  }
  auto it = live_.refs.find(group);
  if (it == live_.refs.end()) {
    const bool below = !refs_below(group).empty();
    if (v.empty() && !below) return;
    it = live_.refs.emplace(group, RefEntry{{}, !below}).first;
    live_.bytes += kRefMemory;
    live_.ref_bytes += kRefMemory;
    live_.ref_span += span_of(it);
  }
  live_.bytes -= std::min<uint64_t>(live_.bytes, it->second.v.size());
  live_.bytes += v.size();
  live_.ref_bytes += v.size() - it->second.v.size();
  it->second.v = std::move(v);
  if (it->second.v.empty() && it->second.fresh) {
    live_.ref_span -= span_of(it);
    live_.refs.erase(it);
    live_.bytes -= std::min(live_.bytes, kRefMemory);
    live_.ref_bytes -= kRefMemory;
  }
  changed();
}
void Index::drop_refs7() {
  live_.drop_refs7 = true;
  live_.keys += 2;  // the leaves at the range's ends
}

// ------------------------------------------------------------- checkpoint

void Index::freeze() {
  frozen_ = std::make_unique<Layer>(std::move(live_));
  live_ = Layer();
  live_.first_nid = next_nid_;
  merge_done_ = merge_blocks_ = 0;
  frozen_change_ = change_of(*frozen_, root_.again, 0, {});
  merge_most_ = blocks_for(frozen_change_, nullptr);
  last_ = live_.objects.end();
  merged_ = root_;
  merged_.longest = std::max(root_.longest, frozen_->longest);  // (before the header is written)
  obsolete_.clear();
  obsolete_blocks_ = 0;
  changed();
}

// The changes of a layer as tree entries, in key order: to put, to remove,
// and ranges to remove. A range comes before the entries in it, which are put
// after it is emptied; ranges do not overlap.
class ChangeStream {
 public:
  struct Change {
    enum Kind { kPut, kRemove, kRange } kind = kPut;
    std::string key, value;  // kRange: the range's first key, and its end
  };
  // keys_only: no values, and nothing else is done: to look ahead.
  explicit ChangeStream(Index& ix, bool keys_only = false) : ix_(ix), l_(*ix.frozen_), keys_only_(keys_only) {
    om_ = l_.omap.begin();
    enter_omap();
    ob_ = l_.objects.begin();
    rf_ = l_.refs.begin();
    refs7_ = l_.drop_refs7;
    ex_ = l_.extents.begin();
    enter_extents();
    make();
  }
  const Change* peek() const { return have_ ? &c_ : nullptr; }
  Change& front() { return c_; }
  void pop() { make(); }

 private:
  void enter_omap() {
    if (om_ == l_.omap.end()) return;
    kv_ = om_->second.kv.begin();
    hole_ = om_->second.holes.begin();
    whole_ = om_->second.cleared && om_->second.below;
  }
  void enter_extents() {
    if (ex_ != l_.extents.end() && ex_->second) sg_ = ex_->second->dirty_segments.begin();
  }
  void make() {
    have_ = true;
    while (om_ != l_.omap.end()) {
      const uint64_t nid = om_->first;
      auto& ch = om_->second;
      if (std::exchange(whole_, false)) {
        c_ = {Change::kRange, omap_key(nid, ""), omap_key(nid + 1, "")};
        return;
      }
      if (hole_ != ch.holes.end() && (kv_ == ch.kv.end() || hole_->first <= kv_->first)) {
        c_ = {Change::kRange, omap_key(nid, hole_->first), omap_key(nid, hole_->second)};
        ++hole_;
        return;
      }
      if (kv_ != ch.kv.end()) {
        c_.key = omap_key(nid, kv_->first);
        c_.kind = kv_->second ? Change::kPut : Change::kRemove;
        c_.value = kv_->second && !keys_only_ ? *kv_->second : std::string();
        ++kv_;
        return;
      }
      ++om_;
      enter_omap();
    }
    if (ob_ != l_.objects.end()) {
      c_.key = object_key(ob_->first);
      if (keys_only_) {
        c_.kind = Change::kPut;
        c_.value.clear();
      } else if (ob_->second.on) {
        c_.kind = Change::kPut;
        c_.value = Index::encode_onode(*ob_->second.on);
        // It outlives the layer, as a clean one. (Until the switch, lookups
        // find the layer's own first.)
        ix_.onodes_.put(ob_->first, ob_->second.on);
      } else {
        c_.kind = Change::kRemove;
        c_.value.clear();
        ix_.onodes_.erase(ob_->first);
      }
      ++ob_;
      return;
    }
    if (std::exchange(refs7_, false)) {
      c_ = {Change::kRange, std::string(1, kRefSpace7), std::string(1, kRefSpace7End)};
      return;
    }
    if (rf_ != l_.refs.end()) {
      c_.key = ref_key(rf_->first);
      c_.kind = rf_->second.v.empty() ? Change::kRemove : Change::kPut;
      c_.value = keys_only_ ? std::string() : rf_->second.v;
      ++rf_;
      return;
    }
    while (ex_ != l_.extents.end()) {
      auto [nid, on] = *ex_;
      if (on && sg_ != on->dirty_segments.end()) {
        c_.key = extent_key(nid, *sg_);
        c_.value = keys_only_ ? std::string() : Index::encode_segment(*on, *sg_);
        c_.kind = c_.value.empty() ? Change::kRemove : Change::kPut;
        ++sg_;
        return;
      }
      ++ex_;
      enter_extents();
      if (!on) {
        c_ = {Change::kRange, extent_key(nid, 0), extent_key(nid + 1, 0)};
        return;
      }
    }
    have_ = false;
  }

  Index& ix_;
  const Index::Layer& l_;
  const bool keys_only_;
  Change c_;
  bool have_ = false, whole_ = false, refs7_ = false;
  std::map<uint64_t, Index::OmapChanges>::const_iterator om_;
  decltype(Index::OmapChanges::kv)::const_iterator kv_;
  decltype(Index::OmapChanges::holes)::const_iterator hole_;
  std::map<ghobject_t, Index::ObjectEntry>::const_iterator ob_;
  std::map<uint64_t, Index::RefEntry>::const_iterator rf_;
  std::map<uint64_t, Onode*>::const_iterator ex_;
  std::set<uint64_t>::const_iterator sg_;
};

// Writes the tree of root_ with the frozen layer's changes in it: the pages
// that change, and those above them, anew; the rest stay part of it.
class Merger {
 public:
  explicit Merger(Index& ix) : ix_(ix), io_(ix.io_), ch_(ix), next_(ix, true) {}

  rt::Task<int> run() {
    const int rc = co_await merge();
    // Not needed after all, or an error: the reads use the index.
    for (auto& [id, a] : ahead_) co_await a->done.wait();
    co_return rc;
  }

 private:
  rt::Task<int> merge() {
    if (!ch_.peek()) co_return 0;
    std::vector<Child> top;
    std::optional<Orphan> lone;  // all that is left of the tree
    uint8_t level = 0;
    if (ix_.root_.page) {
      PagePtr root = co_await ix_.load(ix_.root_.page);
      level = root->level();
      Builder b(*this, level);
      b.begin("");
      if (int r = co_await rewrite(ix_.root_.page, "", nullptr, &b, &lone); r < 0) co_return r;
      b.end(&top);
    } else {
      Builder b(*this, 0);
      b.begin("");
      if (int r = co_await merge_leaf(nullptr, nullptr, &b); r < 0) co_return r;
      b.end(&top);
    }
    if (lone) {
      top.push_back(std::move(lone->page));
      level = lone->level;
    }
    while (top.size() > 1) {
      // (A page has its level in a byte. With two children in each page it never comes to this.)
      if (level >= ix_.most_levels_) co_return -EOVERFLOW;
      Builder b(*this, ++level);
      b.begin("");
      for (auto& c : top) add_child(b, c);
      top.clear();
      b.end(&top);
    }
    if (!ok_) co_return -ENOSPC;
    PageRef root;
    if (!top.empty()) root = std::move(top[0].ref);
    if (int r = co_await io_.pause(true); r < 0) co_return r;
    while (root && level > 0) {  // a root with one child: the child is the root
      PagePtr p = co_await ix_.load(root);
      if (p->size() != 1) break;
      PageRef c = p->child(0);
      drop(root, level, p.get());
      root = std::move(c);
      --level;
    }
    ix_.merged_.page = std::move(root);
    ix_.merged_.levels = level;
    Index::Root& now = ix_.merged_;
    if (!now.page) now.forget_all();  // whatever there was, all is known again
    if (now.keys_known && now.long_keys == 0) now.longest = std::min(now.longest, Index::kLongKey);
    co_return 0;
  }

  struct Child {
    std::string first;  // no key in the page is lower, and none that is higher is in the one before
    PageRef ref;
  };
  using Entry = Page::Entry;
  // A page whose parent has no other child any more. The parent is not written: this goes to
  // the page next to it, or up, until there is one.
  struct Orphan {
    Child page;
    uint8_t level;  // of the page itself
  };

  // Packs entries, added in key order, into pages of one level.
  struct Builder {
    Builder(Merger& m, uint8_t level) : m(m), level(level) {}
    Merger& m;
    uint8_t level;
    std::vector<Entry> e;
    uint64_t bytes = 0;  // their size, keys whole
    std::string first;   // the next page's lower bound
    bool open = false;
    bool cache = false;  // its pages go in the cache: they replace some that were
    std::vector<Child> pages;
    std::string kept;  // the entry of the last page, if that is one of the old tree

    // Pages from here on hold keys from lo.
    void begin(const std::string& lo) {
      if (std::exchange(open, true)) return;
      first = lo;
      cache = level > 0;
    }
    void add(std::string k, std::string v) {
      if (e.empty() && !kept.empty()) {
        first = parting(kept, k);
        kept.clear();
      }
      e.emplace_back(std::move(k), std::move(v));
      bytes += Page::entry_size(e.back());
      // Entries that share a long prefix take less: see what fits. If all do
      // (one large entry too), wait for the next one: cut() takes the first
      // key of the next page from it.
      if (bytes > 6 * Page::kTarget || size(uint32_t(e.size())) > 2 * Page::kTarget)
        if (const uint32_t n = fit(); n + least() <= e.size()) cut(n);
    }
    // A leaf of the old tree that holds one entry, k, becomes a page of this
    // one as it is.
    void keep(const std::string& k, PageRef r) {
      if (!e.empty()) {
        const std::string lo = parting(e.back().first, k);
        flush();
        first = lo;
      } else if (!kept.empty()) {
        first = parting(kept, k);
      }
      pages.push_back({first, std::move(r)});
      kept = k;
    }
    // The shortest key that parts a from z, which is higher.
    static std::string parting(const std::string& a, const std::string& z) {
      size_t i = 0;
      while (i < a.size() && a[i] == z[i]) ++i;
      return z.substr(0, i + 1);
    }
    // The size of a page of the first n.
    uint64_t size(uint32_t n) const {
      if (n == 0) return Page::kHeader;
      uint64_t b = bytes;
      if (n < e.size()) {
        b = 0;
        for (uint32_t i = 0; i < n; ++i) b += Page::entry_size(e[i]);
      }
      return Page::kHeader + b - (n - 1) * shared(n);
    }
    uint64_t shared(uint32_t n) const {
      return alike(e[0].first, e[n - 1].first);
    }
    static uint64_t alike(const std::string& a, const std::string& z) {
      uint64_t i = 0;
      while (i < a.size() && i < z.size() && a[i] == z[i]) ++i;
      return i;
    }
    // The size of a page of all of them and those of p, which come after them.
    uint64_t with(const Page& p) const {
      const uint64_t n = e.size() + p.size();
      return Page::kHeader + bytes + p.whole_size() - (n - 1) * alike(e[0].first, p.key(p.size() - 1));
    }
    // A page above the leaves has two children at least, and is larger than a block then if
    // their keys are long. So a tree of n leaves has at most log2(n) levels above them, and
    // fewer than n pages in all of these, whatever the keys and the order they come in (#182).
    // Entries that come after a cut are never fewer: cut() leaves so many, or none. If there
    // is one only in all, see lone().
    uint32_t least() const { return level ? 2 : 1; }
    bool lone() const { return level > 0 && e.size() == 1 && pages.empty(); }
    Entry pop() {
      Entry last = std::move(e.back());
      bytes -= Page::entry_size(last);
      e.pop_back();
      return last;
    }
    // How many of the first entries fill a page.
    uint32_t fit() const {
      uint64_t b = 0;
      uint32_t n = 0;
      while (n < e.size()) {
        b += Page::entry_size(e[n]);
        if (n >= least() && Page::kHeader + b - n * shared(n + 1) > Page::kTarget) break;
        ++n;
      }
      return n;
    }
    void cut(uint32_t n) {
      Child c;
      c.first = first;
      if (n < e.size()) {
        // The shortest key that parts this page from the next. (Above the
        // leaves the whole one: the last child here has keys past its own.)
        first = level ? e[n].first : parting(e[n - 1].first, e[n].first);
      }
      c.ref = m.write(level, e.data(), n, cache);
      for (uint32_t i = 0; i < n; ++i) bytes -= Page::entry_size(e[i]);
      e.erase(e.begin(), e.begin() + n);
      pages.push_back(std::move(c));
    }
    // All to pages. Two pages' worth is halved, so that both have room.
    void flush() {
      while (!e.empty()) {
        uint32_t n = fit();
        if (n < e.size()) {
          uint64_t rest = 0, half = 0;
          for (uint32_t i = n; i < e.size(); ++i) rest += Page::entry_size(e[i]);
          if (rest < bytes / 2) {
            uint32_t h = 0;
            while (h < n && half < bytes / 2) half += Page::entry_size(e[h++]);
            h = std::max(std::min(least(), n), h);
            // (Not if the second half is more than a page then: its keys have less in common.)
            if (Page::kHeader + bytes - half - (e.size() - h - 1) * alike(e[h].first, e.back().first) <= Page::kTarget) n = h;
          }
          // Not one left over: the page before gives one, or if it has only two, takes it.
          if (e.size() - n < least()) n = n > least() ? n - 1 : uint32_t(e.size());
        }
        cut(n);
      }
    }
    // No more for now: they go to *out.
    void end(std::vector<Child>* out) {
      flush();
      for (auto& p : pages) out->push_back(std::move(p));
      pages.clear();
      kept.clear();
      open = false;
    }
  };

  PageRef write(uint8_t level, const Entry* e, uint32_t n, bool cache) {
    PageRef r;
    r.id = ix_.merged_.next_page++;
    std::string bytes = Page::build(r.id, level, e, n);
    r.len = uint32_t(bytes.size());
    r.crc = ceph_crc32c(-1, reinterpret_cast<const unsigned char*>(bytes.data()), r.len);
    if (!ok_ || !io_.allocate_page((r.len + kPageBlock - 1) / kPageBlock, &r)) {
      ok_ = false;
      return r;
    }
    ix_.merged_.blocks += r.blocks();
    if (level > 0) ix_.merged_.above += r.blocks(), ix_.merged_.wide += r.blocks() - 1;
    for (uint32_t i = 0; i < n; ++i) ix_.merged_.long_keys += e[i].first.size() > Index::kLongKey;
    ix_.merge_blocks_ += r.blocks();
    ix_.merged_.largest = std::max(ix_.merged_.largest, r.blocks());
    io_.write_page(r, bytes);
    if (cache) ix_.pages_.put(Page::parse(std::move(bytes), r.id));
    return r;
  }
  // p: the page, if it was read.
  void drop(const PageRef& r, uint8_t level, const Page* p) {
    ix_.merged_.blocks -= r.blocks();
    if (p && ix_.merged_.long_keys)
      for (uint32_t i = 0; i < p->size(); ++i)
        if (p->key_size(i) > Index::kLongKey) ix_.merged_.long_keys -= std::min<uint64_t>(ix_.merged_.long_keys, 1);
    if (level > 0) {
      ix_.merged_.above -= std::min<uint64_t>(ix_.merged_.above, r.blocks());
      ix_.merged_.wide -= std::min<uint64_t>(ix_.merged_.wide, r.blocks() - 1);
    }
    ix_.obsolete_blocks_ += r.blocks();
    ix_.obsolete_.push_back(r);
  }
  static void add_child(Builder& b, Child& c) {
    std::string v;
    c.ref.encode(v);
    b.add(std::move(c.first), std::move(v));
  }

  // Ranges that start at or before lo are taken from the stream: their
  // entries go.
  void enter(const std::string& lo) {
    while (auto* c = ch_.peek()) {
      if (c->kind != ChangeStream::Change::kRange || c->key > lo) break;
      take_range();
    }
  }
  void take_range() {
    from_ = std::move(ch_.front().key);
    to_ = std::move(ch_.front().value);
    ch_.pop();
  }
  bool removed(std::string_view k) const { return from_ <= k && k < to_; }
  // Does anything change in [lo, hi) (hi null: no end)?
  bool touches(const std::string& lo, const std::string* hi) const {
    const auto* c = ch_.peek();
    return (c && (!hi || c->key < *hi)) || (to_ > lo && (!hi || from_ < *hi));
  }
  // Does all of it go, and nothing come?
  bool all_removed(const std::string& lo, const std::string* hi) const {
    const auto* c = ch_.peek();
    return hi && from_ <= lo && *hi <= to_ && !(c && c->key < *hi);
  }

  // Loads pages the merge comes to soon, many at a time: one after the other
  // they would take most of its time.
  struct Ahead {
    PagePtr page;
    rt::Event done;
  };
  static constexpr size_t kAhead = 128;
  static rt::Task<void> load_ahead(Index* ix, PageRef r, std::shared_ptr<Ahead> a) {
    a->page = co_await ix->load(std::move(r));
    a->done.set();
  }
  // The leaves under p, from its child *looked on, that have changes in them.
  // (Ranges count by their first key only: what they cover mostly goes
  // unread. For leaves alone: next_ passes the changes once, and the pages
  // above them are few, and mostly in memory.)
  void look_ahead(const Page& p, const std::string* hi, uint32_t at, uint32_t* looked) {
    for (*looked = std::max(*looked, at); *looked < p.size() && ahead_.size() < kAhead; ++*looked) {
      const uint32_t i = *looked;
      if (i > 0) {
        const std::string lo = p.key(i);
        while (next_.peek() && next_.peek()->key < lo) next_.pop();
      }
      const auto* c = next_.peek();
      if (!c) {
        *looked = p.size();
        return;
      }
      if (i + 1 < p.size() ? c->key >= p.key(i + 1) : hi && c->key >= *hi) continue;
      PageRef r = p.child(i);
      if (!r || ahead_.count(r.id) || ix_.pages_.has(r.id)) continue;
      auto a = std::make_shared<Ahead>();
      ahead_.emplace(r.id, a);
      rt::spawn(load_ahead(&ix_, std::move(r), std::move(a)));
    }
  }
  // Past the last child of p, the children of the page after p, if that is in
  // memory. `up` is the page above p, and p its child i.
  void look_past(const Page& up, const std::string* hi, uint32_t i) {
    if (i + 1 >= up.size() || ahead_.size() >= kAhead) return;
    const PageRef r = up.child(i + 1);
    if (!r || !ix_.pages_.has(r.id)) return;
    PagePtr p = ix_.pages_.get(r.id);
    if (!p) return;
    if (std::exchange(past_, r.id) != r.id) past_looked_ = 0;
    std::string end;
    if (i + 2 < up.size()) {
      end = up.key(i + 2);
      hi = &end;
    }
    // Changes that belong before it are not there to be found again.
    const std::string lo = up.key(i + 1);
    while (next_.peek() && next_.peek()->key < lo) next_.pop();
    look_ahead(*p, hi, 0, &past_looked_);
  }
  rt::Task<PagePtr> load(PageRef r) {
    if (auto it = ahead_.find(r.id); it != ahead_.end()) {
      auto a = it->second;
      const bool wait = !a->done.is_set();
      co_await a->done.wait();
      ahead_.erase(r.id);
      if (wait) io_.resumed();
      co_return std::move(a->page);
    }
    if (auto p = ix_.pages_.get(r.id)) co_return p;
    PagePtr p = co_await ix_.load(std::move(r));
    io_.resumed();
    co_return p;
  }

  // The entries of page r, which holds [lo, hi), with the changes in that
  // range, into b. r is then no part of the new tree.
  // (`up`, up_hi: the page above, where it ends; r is its child `at`. p: the page, if it is read.)
  // lost: if set, a page that comes before all in r, some levels below: it goes in as well.
  // Set at the end: nothing is left of r but that, and it is not in b.
  rt::Task<int> rewrite(PageRef r, std::string lo, const std::string* hi, Builder* b, std::optional<Orphan>* lost,
                        const Page* up = nullptr, const std::string* up_hi = nullptr, uint32_t at = 0, PagePtr p = {}) {
    if (b->level == 0 && !b->cache) b->cache = ix_.pages_.has(r.id);
    if (!p) p = co_await load(r);
    if (p->level() != b->level) fatal("page " + std::to_string(r.id) + " is of another level");
    if (p->level() == 0) {
      bool kept = false;
      if (int rc = co_await merge_leaf(p.get(), hi, b, &r, &kept); rc < 0) co_return rc;
      if (kept) {
        if (!ok_) co_return -ENOSPC;
        if (io_.due()) co_return co_await io_.pause();
        co_return 0;
      }
    } else {
      Builder kids(*this, p->level() - 1);
      std::vector<Child> out;
      uint32_t looked = past_ == r.id ? past_looked_ : 0;
      for (uint32_t i = 0; i < p->size(); ++i) {
        if (p->level() == 1) {
          look_ahead(*p, hi, i, &looked);
          if (up && looked == p->size()) look_past(*up, up_hi, at);
        }
        std::string clo = i ? p->key(i) : lo;
        std::string next;
        const std::string* chi = hi;
        if (i + 1 < p->size()) {
          next = p->key(i + 1);
          chi = &next;
        }
        PageRef c = p->child(i);
        PagePtr read;  // c, if it is in memory already
        enter(clo);
        if (!touches(clo, chi)) {
          // It stays, unless what is left of the pages before it fits into it: then they
          // become one. Or is little: then they become two, if nothing else came before it.
          // (With the size that they have together: keys that are alike in each of them, and
          // not in both, take far more then. Else all of it is left over from the cut, and
          // goes on to the next, and so on: blocks_for(), case 2.)
          // Always if they have one child only.
          bool stays = false;
          if (!*lost && !kids.lone()) {
            const uint64_t left = kids.e.empty() ? 0 : kids.size(uint32_t(kids.e.size()));
            const bool little = left < Page::kTarget / 4 && kids.pages.empty() && c.len <= Page::kTarget;
            stays = left == 0 || c.len > 2 * Page::kTarget || (!little && left + c.len > Page::kTarget);
            if (!stays) {
              read = co_await load(c);
              stays = kids.with(*read) > (little ? 2 : 1) * Page::kTarget;
            }
          }
          if (stays) {
            kids.end(&out);
            out.push_back({std::move(clo), std::move(c)});
            continue;
          }
        } else if (all_removed(clo, chi)) {
          if (int rc = co_await drop_tree(std::move(c), p->level() - 1); rc < 0) co_return rc;
          continue;
        }
        kids.begin(*lost ? (*lost)->page.first : clo);
        if (*lost && (*lost)->level + 1 == kids.level) {
          add_child(kids, (*lost)->page);
          lost->reset();
        }
        if (int rc = co_await rewrite(std::move(c), std::move(clo), chi, &kids, lost, p.get(), hi, i, std::move(read)); rc < 0) co_return rc;
      }
      if (int rc = co_await finish(&kids, &out, lost); rc < 0) co_return rc;
      for (auto& c : out) add_child(*b, c);
    }
    drop(r, p->level(), p.get());
    if (!ok_) co_return -ENOSPC;
    // (Not `co_return due() ? co_await pause() : 0`: gcc 14 pauses either way.)
    if (io_.due()) co_return co_await io_.pause();
    co_return 0;
  }

  // The end of a page whose children are kids' pages, after those in *out. If a page is left
  // alone (*lost, or the only one in kids), it goes to the one before it, or stays in *lost
  // if there is none.
  rt::Task<int> finish(Builder* kids, std::vector<Child>* out, std::optional<Orphan>* lost) {
    if (*lost && !kids->e.empty()) {
      if ((*lost)->level + 1 == kids->level) {
        add_child(*kids, (*lost)->page);
      } else {
        std::vector<Child> with;
        if (int rc = co_await append(child_of(kids->pop()), kids->level - 1, std::move(**lost), &with); rc < 0) co_return rc;
        for (auto& c : with) add_child(*kids, c);
      }
      lost->reset();
    }
    if (kids->lone()) {
      *lost = Orphan{child_of(kids->pop()), uint8_t(kids->level - 1)};
    } else {
      kids->end(out);
    }
    if (*lost && !out->empty()) {
      Child last = std::move(out->back());
      out->pop_back();
      Orphan o = std::move(**lost);
      lost->reset();
      if (int rc = co_await append(std::move(last), kids->level, std::move(o), out); rc < 0) co_return rc;
    }
    co_return 0;
  }
  static Child child_of(Entry e) {
    Child c;
    const char* q = e.second.data();
    if (!c.ref.decode(q, q + e.second.size())) fatal("a bad page reference");
    c.first = std::move(e.first);
    return c;
  }
  // Page `to` of a level above that of `o`, with o as the last below it: in one or two pages.
  rt::Task<int> append(Child to, uint8_t level, Orphan o, std::vector<Child>* out) {
    PagePtr p = ix_.pages_.get(to.ref.id);
    if (!p) {
      if (!ok_) co_return -ENOSPC;
      if (int rc = co_await io_.pause(true); rc < 0) co_return rc;  // it may have been written just now
      p = co_await ix_.load(to.ref);
    }
    Builder all(*this, level);
    all.begin(to.first);
    const uint32_t n = p->size();
    for (uint32_t i = 0; i < n; ++i) {
      Child c{i ? p->key(i) : to.first, p->child(i)};
      if (!c.ref) fatal("a bad page reference");
      if (i + 1 < n || o.level + 1 == level) {
        add_child(all, c);
        continue;
      }
      std::vector<Child> with;
      if (int rc = co_await append(std::move(c), level - 1, std::move(o), &with); rc < 0) co_return rc;
      for (auto& w : with) add_child(all, w);
    }
    if (o.level + 1 == level) add_child(all, o.page);
    drop(to.ref, level, p.get());
    all.end(out);
    co_return ok_ ? 0 : -ENOSPC;
  }

  // A leaf's entries (null: none) and the changes below hi. A leaf of more than
  // a block has one entry; when that does not change, the leaf (ref) stays and
  // *kept is set: a small change next to a large value does not write the value
  // again, and needs no room for it.
  rt::Task<int> merge_leaf(const Page* p, const std::string* hi, Builder* b, const PageRef* ref = nullptr,
                           bool* kept = nullptr) {
    using Change = ChangeStream::Change;
    uint32_t i = 0, n = p ? p->size() : 0, steps = 0;
    std::string key;
    if (i < n) key = p->key(i);
    for (;;) {
      const Change* c = ch_.peek();
      if (c && hi && c->key >= *hi) c = nullptr;
      if (i < n && (!c || key < c->key)) {
        if (!removed(key)) {
          if (ref && n == 1 && ref->blocks() > 1) {
            b->keep(key, *ref);
            *kept = true;
          } else {
            b->add(std::move(key), std::string(p->value(i)));
          }
        }
        if (++i < n) key = p->key(i);
        continue;
      }
      if (!c) break;
      if (c->kind == Change::kRange) {
        take_range();
        continue;
      }
      if (i < n && key == c->key && ++i < n) key = p->key(i);
      if (c->kind == Change::kPut) b->add(std::move(ch_.front().key), std::move(ch_.front().value));
      ch_.pop();
      ++ix_.merge_done_;
      if (++steps % 16 == 0 && io_.due()) {
        if (!ok_) co_return -ENOSPC;
        if (int rc = co_await io_.pause(); rc < 0) co_return rc;
      }
    }
    co_return 0;
  }

  // The page and all below it are no part of the new tree.
  rt::Task<int> drop_tree(PageRef r, uint8_t level) {
    PagePtr p;
    if (level > 0) {
      p = co_await ix_.load(r);
      for (uint32_t i = 0; i < p->size(); ++i) {
        if (level == 1) {
          PageRef c = p->child(i);
          if (!c) fatal("a bad page reference");
          const PagePtr leaf = co_await for_long_keys(c);
          drop(c, 0, leaf.get());
        } else if (int rc = co_await drop_tree(p->child(i), level - 1); rc < 0) {
          co_return rc;
        }
      }
    }
    if (level == 0) p = co_await for_long_keys(r);
    drop(r, level, p.get());
    if (io_.due()) co_return co_await io_.pause();
    co_return 0;
  }
  // A leaf that goes unread, with a range: read, but only while the tree has long keys, to see
  // if they go with it, and not too many. (Else long_keys stays too high: that costs room only.)
  rt::Task<PagePtr> for_long_keys(PageRef r) {
    PagePtr p;
    if (ix_.merged_.keys_known && ix_.merged_.long_keys && looked_for_ < kMostLookedFor) {
      ++looked_for_;
      p = co_await ix_.load(std::move(r));
    }
    co_return p;
  }
  static constexpr uint32_t kMostLookedFor = 1024;
  uint32_t looked_for_ = 0;

  Index& ix_;
  Index::Io& io_;
  ChangeStream ch_;
  ChangeStream next_;  // keys only, ahead of ch_
  std::unordered_map<uint64_t, std::shared_ptr<Ahead>> ahead_;
  uint64_t past_ = 0;         // the page look_past() looked at last
  uint32_t past_looked_ = 0;  // ... and how far
  std::string from_, to_;  // the range being removed
  bool ok_ = true;         // there was space for every page
};

rt::Task<int> Index::merge() {
  Merger m(*this);
  co_return co_await m.run();
}

std::vector<PageRef> Index::switch_to_merged() {
  const uint64_t before = blocks_needed() + obsolete_blocks_;
  if (live_.walked) live_.moved += frozen_change_.leaves_out();  // (else it has looked up none)
  if (merge_blocks_ > merge_most_) merge_over_ = std::max(merge_over_, merge_blocks_ - merge_most_);
  merged_.again = std::min(2 * merged_.blocks, root_.again + 2 * frozen_change_.grown());
  root_ = merged_;
  for (auto& r : obsolete_) pages_.erase(r.id);
  obsolete_blocks_ = 0;
  retired_ = std::move(frozen_);
  if (const uint64_t now = blocks_needed() + merge_blocks_; now > before) kept_over_ = std::max(kept_over_, now - before);
  changed();
  return std::exchange(obsolete_, {});
}
rt::Task<void> Index::free_retired() {
  auto l = std::move(retired_);
  if (!l) co_return;
  // A little at a time: large layers take milliseconds to free.
  auto free_some = [&](auto& m) -> rt::Task<void> {
    while (!m.empty()) {
      for (int i = 0; i < 64 && !m.empty(); ++i) m.erase(m.begin());
      if (io_.due()) co_await io_.pause();
    }
  };
  co_await free_some(l->objects);
  for (auto& [nid, ch] : l->omap) co_await free_some(ch.kv);
  co_await free_some(l->omap);
  co_await free_some(l->refs);
}

void Index::set_numbers(const Numbers& n) {
  root_.above = n.above;
  root_.wide = n.wide;
  root_.longest = n.longest;
  root_.long_keys = n.long_keys;
  root_.known = root_.keys_known = true;
  changed();
}
rt::Task<void> Index::check_pages(std::function<void(const PageRef&)> mark,
                                  std::function<void(std::string)> problem, uint64_t* lone, std::optional<Numbers>* counted) {
  uint64_t blocks = 0, above = 0, wide = 0, longest = 0, long_keys = 0;
  std::vector<std::pair<PageRef, int>> todo;  // and the level it must be of (-1: any)
  if (root_.page) todo.emplace_back(root_.page, -1);
  std::string last;
  bool all = true;  // read
  while (!todo.empty()) {
    auto [r, level] = std::move(todo.back());
    todo.pop_back();
    mark(r);
    blocks += r.blocks();
    int rc = 0;
    PagePtr p = co_await read_page(r, &rc);
    const std::string name = "index page " + std::to_string(r.id);
    if (!p) {
      problem(name + (rc < 0 ? ": read error " + std::to_string(rc) : ": bad checksum"));
      all = false;
      continue;
    }
    if (level >= 0 && p->level() != level) problem(name + ": wrong level");
    for (uint32_t i = 0; i < p->size(); ++i) {
      longest = std::max<uint64_t>(longest, p->key_size(i));
      long_keys += p->key_size(i) > kLongKey;
    }
    if (p->level() == 0) {
      for (uint32_t i = 0; i < p->size(); ++i) {
        std::string k = p->key(i);
        if (k <= last) problem(name + ": keys out of order");
        last = std::move(k);
      }
    } else {
      above += r.blocks();
      wide += r.blocks() - 1;
      if (lone) *lone += p->size() < 2;
      for (uint32_t i = p->size(); i-- > 0;) {
        PageRef c = p->child(i);
        if (c) todo.emplace_back(std::move(c), p->level() - 1);
        else problem(name + ": a bad page reference"), all = false;
      }
    }
  }
  if (blocks != root_.blocks)
    problem("the index has " + std::to_string(blocks) + " blocks, not " + std::to_string(root_.blocks));
  uint64_t wrong = 0;
  auto differs = [&](const char* what, uint64_t is, uint64_t said) {
    ++wrong;
    problem("the index has " + std::string(what) + ": " + std::to_string(is) + ", and not " + std::to_string(said));
  };
  if (root_.known && above != root_.above) differs("blocks above the leaves", above, root_.above);
  if (root_.known && wide != root_.wide) differs("blocks of larger pages above the leaves", wide, root_.wide);
  // (These may be less: of keys that are gone.)
  if (longest > std::max(root_.longest, kLongKey) && (root_.keys_known || longest <= kHalfPage)) differs("a key of bytes", longest, root_.longest);
  if (root_.keys_known && long_keys > root_.long_keys) differs("long keys", long_keys, root_.long_keys);
  if (counted && all) *counted = {above, wide, longest, long_keys, wrong};
}

}  // namespace nvosd::store
