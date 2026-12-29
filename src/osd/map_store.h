// The OSD's stored maps, in core 0's store: the incrementals as the monitors
// sent them, and a full map now and then to start from.
#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "osd/OSDMap.h"
#include "rt/task.h"
#include "store/store.h"

namespace nvosd::osd {

class Helper;
using StoredMapRef = std::shared_ptr<const OSDMap>;

// In pool -1:
//   nvosd_osdmap_dir     omap: "i<epoch>" an incremental, "f<epoch>" a full map. The
//                        value is an Entry, with the map itself if it is small.
//   nvosd_osdmap.<key>   a large one, as data: only its extents are in the log and
//                        the index.
//   nvosd_osdmap_parts   omap: a large one in pieces, "<key>.<n>", when the store has
//                        no room for data. Like all omap here it may use the last of
//                        the room (Store::Impl::have_room()).
//   nvosd_osdmaps        what older builds use: omap, one full map per epoch. Those
//                        found at an upgrade are read and age out. The first map in
//                        the new form adds the key "format", which no build
//                        can decode as a map: an older one, which decodes all values
//                        here when it starts, refuses the store and changes nothing.
class MapStore {
 public:
  // Epochs to go back to. PeeringState persists a PG's epoch at least every
  // osd_pg_epoch_persisted_max_stale (40) epochs; well beyond that.
  static constexpr epoch_t kKept = 200;
  static constexpr epoch_t kKeptNoRoom = 80;   // when not even an incremental fits
  // Incrementals since the last full map: at so many (or when they are larger than
  // it) the next one is due; if there is no room it is put off. From kOverdue on it
  // goes in pieces into the last of the room, if they leave enough for the
  // incrementals until it lets older ones go; tried again once there are kAgain
  // more. The chain has no limit of its own: OSDs have chains of about the same
  // length, and would all stop at it.
  static constexpr unsigned kDue = 50, kOverdue = 250, kAgain = 10;

  explicit MapStore(store::Store& s) : store_(s) {}

  struct Loaded {
    std::map<epoch_t, StoredMapRef> maps;  // the newest kKept, without what is damaged and after it
    epoch_t newest = 0;                    // stored, also if it could not be read
    // The first that is damaged: the monitors have to be asked from there on.
    std::optional<epoch_t> damaged;
    std::string why;
  };
  // Before anything else. Also removes what a crash left of pieces.
  rt::Task<int> load(Loaded* out);

  // Any time after load(): the maps of [from, to) once more, decoded on the helper. If one
  // is damaged or cannot be read: -EIO, *why says which, and *out has those after it, as
  // far as the next full map allows. -ENOENT: they are not stored (any more).
  rt::Task<int> read_old(epoch_t from, epoch_t to, Helper& helper, std::map<epoch_t, StoredMapRef>* out,
                         std::string* why);

  struct Item {
    epoch_t epoch = 0;
    bool full = false;
    ceph::bufferlist bytes;
  };
  // Stores the next epochs, oldest first: in one commit, or, if that is too much
  // for a log record or for the room, in several, each of which leaves a whole
  // chain. -ENOSPC: not even one fits. What is
  // there of an epoch is replaced. Removes what is no longer needed.
  rt::Task<int> put(std::vector<Item> items);
  // Is a full map due? Then put_full() with that of the newest epoch, whose
  // incremental is stored, or of one shortly before. 1: stored, 0: put off, else -errno.
  bool full_due() const;
  rt::Task<int> put_full(epoch_t e, ceph::bufferlist bytes);

  unsigned chain() const { return since_full().first; }  // incrementals after the newest full map
  std::vector<epoch_t> fulls() const;
  std::vector<epoch_t> incrementals() const;

  // The way back, for nvosd-store, offline: the newest kKept maps in the form of
  // older builds, and nothing of the new one. A crash leaves the one or the other.
  // *n: how many; 0: the store has the old form already.
  static rt::Task<int> to_old_form(store::Store& s, size_t* n, std::string* err);

 private:
  enum Form : uint8_t { kInline = 1, kData, kParts, kOld };
  struct Entry {
    Form form = kInline;
    uint32_t len = 0, crc = 0;
  };
  using Entries = std::map<epoch_t, Entry>;
  Entries& of(bool full) { return full ? fulls_ : incs_; }
  uint64_t inline_max() const;
  std::pair<unsigned, uint64_t> since_full() const;
  void erase(store::Txn& t, bool full, epoch_t e, const Entry& en) const;
  void set_entry(store::Txn& t, bool full, epoch_t e, const Entry& en, const ceph::bufferlist* bytes) const;
  // Adds the removal of what is older than the full map the oldest of `kept`
  // epochs before `newest` needs; dropped(), once that is committed.
  epoch_t trim(store::Txn& t, epoch_t newest, epoch_t kept) const;
  void dropped(epoch_t base);
  rt::Task<int> commit(store::Txn t, epoch_t newest);
  rt::Task<int> make_room(epoch_t newest);
  // No room for data: in pieces; put off; or in pieces if that leaves room.
  enum class NoRoom { kPieces, kPutOff, kPiecesIfRoom };
  rt::Task<int> put_large(bool full, epoch_t e, ceph::bufferlist bytes, NoRoom how);
  rt::Task<int> put_small(const std::vector<const Item*>& items, size_t from, size_t to);
  bool leaves_room(uint64_t len) const;
  rt::Task<int> read(bool full, epoch_t e, ceph::bufferlist* out);
  rt::Task<int> read_once(epoch_t from, epoch_t to, Helper& helper, std::map<epoch_t, StoredMapRef>* out,
                          std::string* why);
  // An entry's value; *map: what is in it of the map. Throws if it cannot be read.
  static Entry decode_entry(const ceph::bufferlist& v, ceph::bufferlist* map);
  // The map of e from its bytes: a full map, or an incremental to prev. Null: *why says it.
  static std::shared_ptr<OSDMap> make(const OSDMap* prev, epoch_t e, bool full, ceph::bufferlist bytes,
                                      std::string* why);

  store::Store& store_;
  Entries fulls_, incs_;
  std::map<std::string, ceph::bufferlist> small_;  // the values, while load() runs
  // Odd while something is stored: see read_old().
  struct Storing {
    explicit Storing(uint64_t& n) : n(n) { ++n; }
    ~Storing() { ++n; }
    Storing(const Storing&) = delete;
    uint64_t& n;
  };
  uint64_t storing_ = 0;
  unsigned tried_ = 0;   // the chain at the last try in pieces
  std::string stray_;    // the key of pieces to be removed: they did not all fit
  bool marked_ = false;                            // the older builds' object has the key "format"
};

}  // namespace nvosd::osd
