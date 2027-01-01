// Makes the OSD's maps from what the monitors send: decodes, applies, checks.
// Runs on the helper thread (helper.h), one message at a time.
#pragma once

#include <functional>
#include <map>
#include <string>
#include <vector>

#include "osd/map_store.h"

namespace nvosd::osd {

class MapBuilder {
 public:
  struct Built {
    std::vector<StoredMapRef> maps;     // the next epochs, oldest first
    std::vector<MapStore::Item> items;  // what to store, one for each
    ceph::bufferlist newest_full;       // the last of them, encoded
    // The full map of this epoch is needed: the one we made is not the one the
    // monitors have, or what they sent is damaged. Nothing from it on is in maps.
    epoch_t need_full = 0;
    std::vector<std::string> log;
  };
  using Maps = std::map<epoch_t, ceph::bufferlist>;

  // The epochs after prev (null: we have none) that fulls and incs have. If prev's
  // next is not there but a later full map is: on from that, if the monitors no longer have
  // what is between, as oldest, their oldest map, says. Else the full map is only early, and is not taken.
  // only_full: a full map we wait for; no incremental is used for that epoch.
  Built build(StoredMapRef prev, const Maps& fulls, const Maps& incs, epoch_t only_full = 0, epoch_t oldest = 0);

  // As ceph-osd: an incremental has the CRC of the full map that it makes, as the
  // monitors encode it. If ours differs, either our map is wrong, or this build
  // cannot encode what the monitors do (they are of a newer release). The
  // monitors' full map tells: if we encode that one with another CRC than its
  // own, it is the second. Then maps are used in spite of the difference, until one
  // fits again, or the monitors encode with other features (our map may lack what
  // we could not read, and never fit by itself): then one full map tells again. That never holds for a map or an incremental that is damaged: each has
  // a CRC of its own, which decoding checks.
  bool checking() const { return checking_; }
  // The newest map that can be made from prev with these; null: none. Only to look at: it is not compared
  // with the monitors' CRC, and nothing is to be stored.
  static StoredMapRef follow(StoredMapRef prev, const Maps& fulls, const Maps& incs);
  // Is this a good full map of that epoch?
  static bool good(const ceph::bufferlist& full, epoch_t e);

  std::function<void(OSDMap&)> spoil;  // tests: a wrong map in memory

 private:
  bool checking_ = true;
  // A full map was asked for because of a CRC: with these features the monitors
  // encoded it.
  epoch_t suspect_ = 0;
  uint64_t suspect_features_ = 0;
  uint32_t suspect_crc_ = 0;
  uint64_t off_features_ = 0;  // !checking_: with these
};

}  // namespace nvosd::osd
