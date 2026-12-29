// The pages of the store's on-disk index: a copy-on-write B+tree.
//
// A page is written once, to fresh blocks, and never changes; a parent
// names its children by where they are, what their crc32c is, and an id no
// other page ever has. So the cache is keyed by that id and never stale, and
// a tree is the page its root names: the tree of the last checkpoint stays
// whole while the next one is written.
//
// Keys and values are byte strings, compared as memcmp does. A page is 4 KiB,
// or more when one entry alone is larger. Keys share the page's common prefix,
// stored once.
#pragma once

#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/hobject.h"

namespace nvosd::store {

inline constexpr uint64_t kPageBlock = 4096;

// ---- byte strings: numbers (varint: small ones short; be64: in key order)
void put_varint(std::string& s, uint64_t v);
bool get_varint(const char*& p, const char* end, uint64_t* v);
void put_be64(std::string& s, uint64_t v);
uint64_t get_be64(const char* p);

// ---- keys. The first byte says what the entry is.
//   'M' nid key      omap value of object nid
//   'O' name         object (Index::encode_onode)
//   'S' group        how many pieces use each block of a group, when more than one
//   'X' nid segment  the object's extents that start in that segment
inline constexpr char kOmapSpace = 'M', kObjectSpace = 'O', kRefSpace = 'S', kExtentSpace = 'X';
// In ghobject_t's order: a < b exactly when object_key(a) < object_key(b).
std::string object_key(const ghobject_t& o);
size_t object_key_size(const ghobject_t& o);  // of object_key(), without making it
bool parse_object_key(std::string_view k, ghobject_t* o);
std::string omap_key(uint64_t nid, std::string_view key);  // also: the first key of nid's omap
std::string ref_key(uint64_t group);
// Format 7 had one count for an allocation, in keys from the first to the second.
inline constexpr char kRefSpace7 = 'R', kRefSpace7End = 'S';
std::string extent_key(uint64_t nid, uint64_t segment);

struct PageRef {
  uint64_t id = 0;  // 0: no page
  uint32_t len = 0, crc = 0;
  std::vector<std::pair<uint64_t, uint32_t>> runs;  // where: data-region block, blocks

  explicit operator bool() const { return id != 0; }
  uint32_t blocks() const {
    uint32_t n = 0;
    for (auto& r : runs) n += r.second;
    return n;
  }
  void encode(std::string& s) const;
  bool decode(const char*& p, const char* end);
};

class Page {
 public:
  using Entry = std::pair<std::string, std::string>;
  static constexpr uint32_t kHeader = 24;
  static constexpr uint32_t kTarget = kPageBlock;  // size a page is filled to

  // The bytes of a page holding e[0, n).
  static std::string build(uint64_t id, uint8_t level, const Entry* e, uint32_t n);
  // What an entry takes in a page, its key whole.
  static uint64_t entry_size(const Entry& e);
  // Null if these are not the bytes of page `id`.
  static std::shared_ptr<const Page> parse(std::string bytes, uint64_t id);

  uint64_t id() const { return id_; }
  uint8_t level() const { return level_; }  // 0: leaf
  uint32_t size() const { return n_; }
  uint64_t memory() const { return bytes_.capacity() + sizeof(Page) + 96; }
  std::string key(uint32_t i) const;
  size_t key_size(uint32_t i) const { return prefix_.size() + entry(i).first.size(); }
  std::string_view value(uint32_t i) const { return entry(i).second; }
  uint64_t whole_size() const;  // entry_size() of all
  PageRef child(uint32_t i) const;
  // The first entry whose key is not less than k (size() if none).
  uint32_t lower_bound(std::string_view k) const;
  // The child that holds k.
  uint32_t child_for(std::string_view k) const;

 private:
  std::pair<std::string_view, std::string_view> entry(uint32_t i) const;  // key less the prefix, value
  std::string bytes_;
  uint64_t id_ = 0;
  uint8_t level_ = 0;
  uint32_t n_ = 0;
  std::string_view prefix_;
  const char* offsets_ = nullptr;
};
using PagePtr = std::shared_ptr<const Page>;

// Recently used pages, by id. With shared(true), any thread may call it.
class PageCache {
 public:
  void set_shared(bool s) { shared_ = s; }
  void set_limit(uint64_t bytes);
  PagePtr get(uint64_t id);
  bool has(uint64_t id) const;
  void put(PagePtr p);
  void erase(uint64_t id);
  uint64_t bytes() const;
  uint64_t hits() const;
  uint64_t misses() const;

 private:
  std::unique_lock<std::mutex> lock() const {
    return shared_ ? std::unique_lock(m_) : std::unique_lock<std::mutex>();
  }
  void trim();
  struct Slot {
    PagePtr page;
    std::list<uint64_t>::iterator lru;
  };
  bool shared_ = false;
  mutable std::mutex m_;
  uint64_t limit_ = 0, bytes_ = 0, hits_ = 0, misses_ = 0;
  std::unordered_map<uint64_t, Slot> pages_;
  std::list<uint64_t> lru_;  // oldest first
};

// Where a tree's pages come from: the cache or the disk.
class PageFetcher {
 public:
  virtual ~PageFetcher() = default;
  // With `parent`, the page is its child i, and the caller will want the
  // children after it next.
  virtual PagePtr fetch(const PageRef& r, const Page* parent = nullptr, uint32_t i = 0) const = 0;
};

// Walks a tree's entries in key order.
class TreeCursor {
 public:
  TreeCursor(const PageFetcher& f, const PageRef& root) : f_(f), root_(root) {}
  void seek(std::string_view key);  // to the first entry not less than key
  void next();
  bool valid() const { return !path_.empty(); }
  const std::string& key() const { return key_; }
  std::string_view value() const { return path_.back().page->value(path_.back().i); }

 private:
  struct Step {
    PagePtr page;
    uint32_t i;
  };
  void settle();  // from path_ to a leaf entry, going right past empty ends
  const PageFetcher& f_;
  PageRef root_;
  std::vector<Step> path_;
  std::string key_;
};

}  // namespace nvosd::store
