// The store's index: objects, their extents and omap, and reference counts of
// shared allocations.
//
// It is a B+tree on the disk (btree.h) as of the last checkpoint, and above
// it, in memory, what changed since: a layer. A checkpoint freezes the layer
// (from then on changes go to a new one), merges it into the tree in the
// background, and switches to the new tree. A lookup asks the live layer, the
// frozen one if there is one, then the tree. So a checkpoint is the index at
// one moment, it writes only the pages on the way to what changed, and
// commits go on meanwhile.
//
// Memory: the layers, and caches of tree pages and of decoded objects, which
// get what the layers leave of set_limit().
//
// Threads: one thread, the store's, changes the index. Others may read it
// (const calls) while they keep that thread from changing it.
#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rt/sync.h"
#include "rt/task.h"
#include "store/btree.h"
#include "store/store.h"

namespace nvosd::store {

// What Index::fetch() throws inside a NoWait scope: pages not in memory. Load
// them, then do the whole thing again.
struct PagesMissing {
  std::vector<PageRef> pages;
};
class NoWait {
 public:
  NoWait() { ++depth; }
  ~NoWait() { --depth; }
  NoWait(const NoWait&) = delete;
  static bool active() { return depth > 0; }

 private:
  static thread_local int depth;
};

class Index : public PageFetcher {
 public:
  // The device and its free space, as the store gives them to the index.
  class Io {
   public:
    virtual ~Io() = default;
    // Reads a page's blocks. read_now blocks, and may run on any thread.
    // 0 or -errno.
    virtual int read_now(const PageRef& r, char* aligned) const = 0;
    virtual rt::Task<int> read(PageRef r, char* aligned) = 0;
    virtual bool closed() const = 0;  // the store is: its disk may be another's
    // Blocks for a new page of the tree being written. False: no space.
    virtual bool allocate_page(uint32_t blocks, PageRef* r) = 0;
    virtual void write_page(const PageRef& r, const std::string& bytes) = 0;  // sent by pause()
    // True when it is time to call pause(), which writes what is waiting and
    // lets others run.
    virtual bool due() = 0;
    virtual void resumed() = 0;  // after a wait: others had the core, a new slice begins
    // `all`: nothing is left waiting when it returns.
    virtual rt::Task<int> pause(bool all = false) = 0;
  };

  struct Root {  // what a checkpoint header keeps of the tree
    PageRef page;
    uint64_t blocks = 0;  // of all its pages
    uint64_t next_page = 1;
    uint32_t largest = 1;  // blocks of the largest page there was
    // The blocks of its pages above the leaves, and what of them is beyond a block for each
    // page. A header of an older build does not have them: then they are counted at the mount,
    // see measure(). (known: false if not all could be read. Then they are a guess.)
    uint64_t above = 0, wide = 0;
    bool known = false;
    // No key in its pages is longer, but of those of up to kLongKey bytes; and how many longer
    // than that it has at most. keys_known: not of a tree that an older build has written, until
    // it is empty once. Then `longest` is what is certain: see blocks_for(), case 5 f.
    uint64_t longest = 0, long_keys = 0;
    bool keys_known = false;
    void forget_all() {  // an empty tree
      above = wide = longest = long_keys = levels = 0;
      known = keys_known = true;
    }
    // Not in the header: how many blocks all its pages would take at most, written again,
    // and the levels above the leaves.
    uint64_t again = 0, levels = 0;
  };

  // What Root has of the tree besides, as counted in all of its pages (check_pages(): only if
  // all could be read), and how many of these are wrong in Root.
  struct Numbers {
    uint64_t above = 0, wide = 0, longest = 0, long_keys = 0, wrong = 0;
  };
  void set_numbers(const Numbers& n);  // while no checkpoint runs

  explicit Index(Io& io) : io_(io) {}
  void set_shared(bool shared);
  void set_limit(uint64_t bytes);
  // The store's size. (An entry for kRefGroup blocks has 400 bytes at most: 128 runs of one
  // block, and a count of up to 16383. In pages half full, and 1/32 for those above.)
  void set_blocks(uint64_t n) { count_blocks_ = n / 630 + 7; }
  void set_most_levels(uint32_t n) { most_levels_ = std::min<uint32_t>(n, UINT8_MAX); }
  // The most blocks of a page that there is, or that the changes will make.
  uint64_t largest() const;
  const Root& now() const { return root_; }
  void set_read_retries(uint32_t n) { read_retries_ = n; }
  uint64_t reread_ok() const { return reread_ok_.load(std::memory_order_relaxed); }
  uint64_t limit() const { return limit_; }

  // ---- reading
  OnodeRef find(const ghobject_t& o) const;
  bool omap_get(const Onode& on, std::string_view key, std::string* value) const;
  // In key order from `from` (after it if `after`), until fn returns false.
  void omap_scan(const Onode& on, std::string_view from, bool after,
                 const std::function<bool(std::string_view, std::string_view)>& fn) const;
  // Objects from `from`, in order, until fn returns false.
  void scan(const ghobject_t& from, const std::function<bool(const ghobject_t&)>& fn) const;
  // How many pieces use each block of a group, where more than one does (else
  // 0). Blocks count from the store's first byte.
  static constexpr uint32_t kRefGroup = 128;
  static constexpr unsigned kSegmentShift = 18;     // the extents of 256 KiB of an object are one entry,
  static constexpr uint64_t kInlineExtents = 512;   // once they take more than this
  static constexpr uint64_t kOmapKey = 9;           // what a pair's key has in the tree besides
  static constexpr uint64_t kLongKey = 256;         // Root::long_keys are longer
  static constexpr uint64_t kShortKey = 32;         // of a key above the leaves, blocks_for() has so much in it
  static uint64_t past_short(uint64_t key) { return key - std::min(key, kShortKey); }
  static constexpr uint64_t kPairBytes = 40;        // of an omap pair, besides key and value
  static constexpr uint64_t kBigEntry = Page::kTarget - Page::kHeader;  // one of more has a page of its own
  using Refs = std::array<uint32_t, kRefGroup>;
  // How many leaves the counts of some groups are in, at most, in fifths of a leaf. They
  // are next to each other in the tree, in the order of the groups: two that are d groups
  // apart have less than d leaves / 5 between them (400 bytes each, and two leaves have more
  // than 4072), and each stretch has two at its ends. More groups never make it less, and
  // the sum for two sets is enough for both together.
  static constexpr uint64_t kApart = 10;
  static uint64_t count_span(std::vector<uint64_t> groups) {
    std::sort(groups.begin(), groups.end());
    uint64_t n = groups.empty() ? 0 : kApart;
    for (size_t i = 1; i < groups.size(); ++i) n += std::min(kApart, groups[i] - groups[i - 1]);
    return n;
  }
  Refs refs(uint64_t group) const;
  uint64_t objects() const { return objects_; }

  // Runs fn, which only reads the index, with no wait for the disk. False,
  // and what is missing in *pages: load them and try again.
  template <typename F>
  static bool try_read(F& fn, std::vector<PageRef>* pages) {
    NoWait nw;
    try {
      fn();
      return true;
    } catch (PagesMissing& m) {
      *pages = std::move(m.pages);
      return false;
    }
  }
  // Runs fn, which only reads the index and starts afresh each time, once
  // all it needs is in memory; the store's thread does not block. (After
  // many tries, fn waits for the disk itself: a cache too small for it.)
  template <typename F>
  rt::Task<void> read(F fn) {
    std::vector<PageRef> pages;
    for (int i = 0; i < kTries; ++i) {
      if (try_read(fn, &pages)) co_return;
      co_await load_all(std::move(pages));
      pages.clear();
    }
    fn();
  }
  static constexpr int kTries = 256;
  // Pages into the cache, by blocking reads, on any thread and without
  // keeping the index still: a page that has gone meanwhile is left out.
  void load_now(const std::vector<PageRef>& pages) const;

  PagePtr fetch(const PageRef& r, const Page* parent, uint32_t i) const override;

  // ---- changes (the store's thread)
  // The object to change; made if absent and `create`, else null.
  Onode* mutate(const ghobject_t& o, bool create);
  void remove(const ghobject_t& o);  // its extents already gone
  void rename(const ghobject_t& from, const ghobject_t& to);  // `to` must not exist
  void put_extent(Onode& on, uint64_t off, Extent e);
  std::map<uint64_t, Extent>::iterator erase_extent(Onode& on, std::map<uint64_t, Extent>::iterator it);
  void extent_changed(Onode& on, uint64_t off);
  void set_attr(Onode& on, const std::string& name, ceph::bufferlist v);
  void rm_attr(Onode& on, std::string_view name);
  void clear_attrs(Onode& on);
  void set_omap_header(Onode& on, ceph::bufferlist h);
  // The leaf of the tree that a key is in, or would go into: for keys in
  // ascending order. Reads the pages above the leaves only.
  class LeafWalk {
   public:
    LeafWalk(const Index& ix, uint64_t nid) : ix_(ix), nid_(nid) {}
    uint64_t leaf(std::string_view key);
   private:
    const Index& ix_;
    uint64_t nid_, id_ = 0;
    bool known_ = false, last_ = false;  // last_: all keys from here on are in it
    std::string end_;                    // else those below end_, if there is one
  };
  // How many leaves the keys of kv (a map by key) are in, for the object `on`
  // (null: a new one).
  template <typename Kv>
  uint64_t leaves_of(const Onode* on, const Kv& kv) const {
    if (!on) return 1;
    LeafWalk w(*this, on->nid);
    uint64_t n = 0, last = 0;
    for (auto& [k, v] : kv)
      if (const uint64_t l = w.leaf(k); n == 0 || l != last) ++n, last = l;
    return n;
  }
  // leaves: count the change by its leaf, not as one of its own.
  void omap_set(Onode& on, const std::string& key, std::string value, LeafWalk* leaves = nullptr);
  void omap_rm(Onode& on, const std::string& key, LeafWalk* leaves = nullptr);
  void omap_rm_range(Onode& on, const std::string& first, const std::string& last);
  void omap_clear(Onode& on);  // the keys; not the header
  void set_refs(uint64_t group, const Refs& n);
  void drop_refs7();  // a tree of format 7: its counts go

  // ---- checkpoints
  void freeze();
  bool frozen() const { return frozen_ != nullptr; }
  bool dirty() const { return live_.keys > 0; }
  // How much of the frozen layer merge() has gone through, 0..1.
  double merge_part() const {
    return frozen_ ? std::min(1.0, double(merge_done_) / double(std::max<uint64_t>(frozen_->keys, 1))) : 1.0;
  }
  // Merges the frozen layer into a new tree. 0 or -errno.
  rt::Task<int> merge();
  // The tree merge() made; the pages of the old one that are not in it.
  const Root& merged() const { return merged_; }
  const std::vector<PageRef>& obsolete() const { return obsolete_; }
  std::vector<PageRef> switch_to_merged();  // it is the tree from now on; returns obsolete()
  rt::Task<void> free_retired();  // the memory of the layer that went in
  uint64_t next_nid() const { return next_nid_; }
  void load(const Root& root, uint64_t next_nid, uint64_t objects);
  const Root& root() const { return root_; }
  // At a mount: is the root there? 0 or -errno. And what the header does not say of the tree.
  rt::Task<int> check_root();

  uint64_t live_bytes() const { return live_.bytes; }
  uint64_t frozen_bytes() const { return frozen_ ? frozen_->bytes : 0; }
  uint64_t layer_bytes() const { return live_.bytes + (frozen_ ? frozen_->bytes : 0); }
  // What the changes that are not in the tree yet will take there, about. (Those
  // of a checkpoint under way are partly in it. In memory an omap entry takes
  // much more: small values several times as much.)
  uint64_t bytes_to_tree() const {
    return live_.tree_bytes() + (frozen_ ? uint64_t(double(frozen_->tree_bytes()) * (1 - merge_part())) : 0);
  }
  uint64_t cache_bytes() const { return pages_.bytes() + onodes_.bytes(); }
  uint64_t page_misses() const { return pages_.misses(); }
  uint64_t blocking_reads() const { return blocking_reads_; }  // the thread that asked stood still
  // The most blocks the pages of the checkpoints to come can take, for the
  // changes there are and `keys` more, of `bytes` in all. (keys: those that go
  // into the same leaf count as one. See LeafWalk.)
  uint64_t blocks_needed(const Need& more) const;
  uint64_t blocks_needed() const;
  // The same with no changes but those: as after a checkpoint.
  uint64_t blocks_for(uint64_t keys, uint64_t bytes, uint64_t longest = 0) const;  // of a few small entries; with keys so long
  // Of so many new references above the leaves, see blocks_for(), case 5 c.
  static uint64_t long_above(uint64_t refs, uint64_t longs, uint64_t past, uint64_t most, uint64_t leaves = 0);
  // What counts for the live layer once the object (null: a new one) changes there, too:
  // 0 if it has already.
  uint64_t unheld(const ghobject_t& o, const Onode* on) const;
  static bool large_pair(uint64_t key, uint64_t value) { return key + value + kPairBytes > kBigEntry; }
  // By how many blocks more was needed once a merge was done than before it, with what
  // it took and freed, at most: 0, or what is kept is wrong.
  uint64_t kept_over() const { return kept_over_; }
  // By how many blocks a merge was past what blocks_for() said, at most: 0,
  // or a store may one day find no space for a checkpoint.
  uint64_t merge_over() const { return merge_over_; }
  // Blocks of obsolete(): they are free once the checkpoint is done.
  uint64_t obsolete_blocks() const { return obsolete_blocks_; }

  // Every page of the tree: its blocks to `mark`; what is wrong to `problem`.
  rt::Task<void> check_pages(std::function<void(const PageRef&)> mark,
                             std::function<void(std::string)> problem, uint64_t* lone = nullptr, std::optional<Numbers>* counted = nullptr);

 private:
  friend class Merger;
  friend class ChangeStream;
  friend class OmapWalk;

  struct ObjectEntry {
    std::shared_ptr<Onode> on;  // null: removed
    bool fresh = false;         // no layer below, nor the tree, has the object
  };
  struct OmapChanges {
    bool below = true;     // there may be keys in the layer below or the tree
    bool cleared = false;  // none of those is left
    std::map<std::string, std::optional<std::string>, std::less<>> kv;  // no value: removed
    std::map<std::string, std::string, std::less<>> holes;  // removed ranges [first, last), apart
    // The end of the hole k is in, or null.
    const std::string* hole(std::string_view k) const;
  };
  struct RefEntry {
    std::string v;       // as in the tree; empty: no block is shared
    bool fresh = false;  // the layer below and the tree have no entry
  };
  struct Layer {
    std::map<ghobject_t, ObjectEntry> objects;
    std::map<uint64_t, OmapChanges> omap;  // by nid
    std::map<uint64_t, RefEntry> refs;     // by group
    bool drop_refs7 = false;
    // Objects whose extent entries change, by nid; null: they all go.
    std::map<uint64_t, Onode*> extents;
    uint64_t first_nid = 1;                // ids from here on are of this layer
    uint64_t bytes = 0;                    // about what it takes in memory
    uint64_t keys = 0;                     // tree entries it changes, about
    // Of those, omap keys whose leaf was looked up (LeafWalk), and the leaves:
    // many keys share one. `moved`: the leaves that the checkpoints since may
    // have made of them.
    uint64_t walked = 0, moved = 0;
    std::unordered_set<uint64_t> leaves;
    uint64_t pairs = 0;                    // omap entries in it
    uint64_t extents_extra = 0;            // what its objects' extents take in memory and not in the tree
    // Entries that may take more than a block, about: of objects and extents. And omap
    // pairs that do, the blocks and bytes of those, and how many of them have none
    // before them that is large, too.
    uint64_t big = 0, big_pairs = 0, big_blocks = 0, big_bytes = 0, runs = 0;
    uint64_t ref_span = 0;                 // count_span() of refs
    uint64_t ref_bytes = 0;                // of `bytes`, what the counts of shared blocks are
    uint64_t largest = 0;                  // bytes of the largest pair or object put into it
    // The length of the longest key put into it, how many are longer than kShortKey, and what
    // all of them have past that. (Also those that are gone from it again.)
    uint64_t longest = 0, longs = 0, long_bytes = 0;
    uint64_t hole_bytes = 0;               // of `bytes`, what ranges of omap keys to remove take
    // What goes into the tree, about.
    uint64_t tree_bytes() const;
  };
  // What changes in the tree, for blocks_for(): see there.
  struct Change {
    uint64_t leaves = 0;  // that change, at most (an entry that shares none counts as one)
    uint64_t shared = 0;  // entries besides one for each of those
    uint64_t bytes = 0;   // of what goes in, but for `blocks`
    uint64_t blocks = 0;  // of omap pairs that have pages of their own
    uint64_t apart = 0;   // pages of small entries that large ones may part
    uint64_t counts = 0;  // where the entries are that count who shares blocks: count_span()
    uint64_t longest = 0, longs = 0, long_bytes = 0;  // of the keys that go in, as in Layer
    uint64_t refs = 0;    // blocks that long keys take above the leaves, for those that are new
    uint64_t fresh() const { return blocks + (bytes + kHalfPage - 1) / kHalfPage; }
    uint64_t grown() const { return fresh() + apart + (fresh() + apart) / 32 + refs; }
    uint64_t leaves_out() const { return 2 * leaves + std::min(shared, leaves + apart) + fresh() + apart + 1; }
  };
  static constexpr uint64_t kHalfPage = kBigEntry / 2;
  uint32_t most_levels_ = UINT8_MAX;
  static constexpr size_t kMeasured = 128;  // pages at a time
  rt::Task<void> measure();
  void count_key(uint64_t size) {  // one more in live_
    live_.longest = std::max(live_.longest, size);
    live_.longs += past_short(size) > 0;
    live_.long_bytes += past_short(size);
  }
  // Pages that the counts of shared blocks take at most, all of them, with those above.
  uint64_t count_blocks_ = UINT64_MAX / 4;
  Change change_of(const Layer& l, uint64_t again, uint64_t split, const Need& more) const;
  std::pair<uint64_t, uint64_t> second(const Change& c) const;
  uint64_t blocks_for(const Change& c, const Change* before) const;
  void count_big(Onode& on);
  uint64_t span_of(std::map<uint64_t, RefEntry>::iterator it) const;
  // Counts the pairs from b to e, and the one at e as the next, in the live layer or out of it.
  using OmapIt = std::map<std::string, std::optional<std::string>, std::less<>>::const_iterator;
  void count_pairs(const OmapChanges& ch, OmapIt b, OmapIt e, bool in);
  // Decoded objects no layer has, least recently used first out.
  class OnodeCache {
   public:
    void set_shared(bool s) { shared_ = s; }
    void set_limit(uint64_t bytes);
    std::shared_ptr<Onode> get(const ghobject_t& o);
    void put(const ghobject_t& o, std::shared_ptr<Onode> on);
    void erase(const ghobject_t& o);
    uint64_t bytes() const;

   private:
    std::unique_lock<std::mutex> lock() const {
      return shared_ ? std::unique_lock(m_) : std::unique_lock<std::mutex>();
    }
    struct Slot {
      std::shared_ptr<Onode> on;
      uint64_t bytes = 0;
      std::list<const ghobject_t*>::iterator lru;
    };
    // Many small tables: one for all moves every entry when it grows, and with
    // a hundred thousand of them the core stood still for up to 16 ms, as a
    // checkpoint puts all it saves in here (#116).
    using Map = std::unordered_map<ghobject_t, Slot>;
    Map& map_of(const ghobject_t& o) { return onodes_[(o.hobj.get_hash() * 2654435761u) >> 24]; }
    void drop(Map& m, Map::iterator it);
    void trim();
    bool shared_ = false;
    mutable std::mutex m_;
    uint64_t limit_ = 0, bytes_ = 0;
    std::array<Map, 256> onodes_;
    std::list<const ghobject_t*> lru_;  // of them all
  };

  mutable std::atomic<uint64_t> blocking_reads_ = 0;
  uint64_t merge_done_ = 0;  // changes merge() has gone through
  uint64_t merge_blocks_ = 0, merge_most_ = 0, merge_over_ = 0;  // written, said at freeze()
  uint64_t kept_over_ = 0;
  Change frozen_change_;  // of the frozen layer
  static PagePtr checked(const PageRef& r, const char* blocks);
  // Page r from the disk; one that cannot be read, or is not what was written,
  // is read again a few times. Null, and why in *rc (0: a bad checksum).
  PagePtr read_page_now(const PageRef& r, int* rc) const;
  rt::Task<PagePtr> read_page(PageRef r, int* rc);
  rt::Task<PagePtr> load(PageRef r);
  rt::Task<void> load_all(std::vector<PageRef> pages);
  std::shared_ptr<Onode> find_clean(const ghobject_t& o) const;
  bool tree_get(std::string_view key, PagePtr* page, std::string_view* value) const;
  std::shared_ptr<Onode> decode_onode(const ghobject_t& o, std::string_view v) const;
  static std::string encode_onode(const Onode& on);
  static std::string encode_segment(const Onode& on, uint64_t segment);
  static uint64_t base_memory(const ghobject_t& o, const Onode& on);
  void grow(Onode& on, int64_t bytes);
  void dirty_segment(Onode& on, uint64_t off);
  OmapChanges& omap_changes(Onode& on);
  // The entry below the live layer: empty if there is none.
  std::string refs_below(uint64_t group) const;
  void changed();  // after a change: the caches' share follows the layers

  Io& io_;
  bool shared_ = false;
  uint32_t read_retries_ = 3;
  mutable std::atomic<uint64_t> reread_ok_{0};  // pages that were good when read again
  uint64_t limit_ = 256ull << 20, balanced_at_ = 0;
  Root root_, merged_;
  std::vector<PageRef> obsolete_;
  uint64_t obsolete_blocks_ = 0;
  Layer live_;
  std::unique_ptr<Layer> frozen_, retired_;
  uint64_t next_nid_ = 1, objects_ = 0;
  // mutate()'s last object: a transaction's ops mostly hit one in a row.
  std::map<ghobject_t, ObjectEntry>::iterator last_ = live_.objects.end();
  mutable PageCache pages_;
  mutable OnodeCache onodes_;
};

}  // namespace nvosd::store
