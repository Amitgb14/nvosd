#include "osd/map_builder.h"

namespace nvosd::osd {

bool MapBuilder::good(const ceph::bufferlist& full, epoch_t e) {
  try {
    OSDMap m;
    ceph::bufferlist bl = full;
    m.decode(bl);
    return m.get_epoch() == e;
  } catch (const ceph::buffer::error&) {
    return false;
  }
}

StoredMapRef MapBuilder::follow(StoredMapRef prev, const Maps& fulls, const Maps& incs) {
  if (!prev && fulls.empty()) return nullptr;
  std::shared_ptr<OSDMap> m;
  try {
    for (epoch_t e = prev ? prev->get_epoch() + 1 : fulls.rbegin()->first;; ++e) {
      if (const auto inc = incs.find(e); inc != incs.end() && (m || prev)) {
        OSDMap::Incremental i;
        auto p = inc->second.cbegin();
        i.decode(p);
        if (i.epoch != e) break;
        if (!m) {
          m = std::make_shared<OSDMap>();
          m->deepish_copy_from(*prev);
        }
        if (m->apply_incremental(i) < 0) return nullptr;
        continue;
      }
      const auto full = fulls.lower_bound(e);  // (a later one only if the monitors trimmed what is before it)
      if (full == fulls.end() || incs.lower_bound(e) != incs.lower_bound(full->first)) break;
      auto next = std::make_shared<OSDMap>();
      ceph::bufferlist bl = full->second;
      next->decode(bl);
      if (next->get_epoch() != full->first) break;
      m = std::move(next);
      e = full->first;
    }
  } catch (const ceph::buffer::error&) {
    return nullptr;  // (it may have been applied in part; asked for again)
  }
  return m;
}

MapBuilder::Built MapBuilder::build(StoredMapRef prev, const Maps& fulls, const Maps& incs, epoch_t only_full, epoch_t oldest) {
  Built out;
  if (!prev && fulls.empty()) return out;
  epoch_t e = prev ? prev->get_epoch() + 1 : fulls.rbegin()->first;
  for (;; ++e) {
    const auto inc = e == only_full ? incs.end() : incs.find(e);
    auto full = fulls.find(e);
    if (full == fulls.end() && (inc == incs.end() || !prev)) {
      full = fulls.lower_bound(e);
      // (Not past an incremental that would do: only when they were trimmed.)
      if (full == fulls.end() || incs.lower_bound(e) != incs.lower_bound(full->first)) break;
      if (prev && full->first > oldest) break;  // (a late answer, say: the PGs must see those between)
      out.log.push_back("osdmap gap " + std::to_string(e) + ".." + std::to_string(full->first - 1) +
                        " (trimmed by the monitors)");
      e = full->first;
    }
    auto next = std::make_shared<OSDMap>();
    ceph::bufferlist encoded;
    try {
      if (full != fulls.end()) {
        next->decode(const_cast<ceph::bufferlist&>(full->second));
        if (next->get_epoch() != e) throw ceph::buffer::malformed_input("it is of another epoch");
        encoded = full->second;
        if (e == suspect_) {
          ceph::bufferlist again;
          const uint32_t crc = next->get_crc();
          OSDMap copy;
          copy.deepish_copy_from(*next);
          copy.encode(again, suspect_features_ | CEPH_FEATURE_RESERVED);
          if (copy.get_crc() != suspect_crc_ && copy.get_crc() != crc) {
            if (checking_)
              out.log.push_back("cannot encode osdmap " + std::to_string(e) +
                                " as the monitors do (are they of a newer release?): maps are not compared "
                                "with the monitors' CRC until one fits again");
            checking_ = false;
            off_features_ = suspect_features_;
          } else {
            checking_ = true;
            out.log.push_back("our osdmap " + std::to_string(e) + " was wrong; replaced by the monitors'");
          }
        }
        out.items.push_back({e, true, full->second});
      } else {
        OSDMap::Incremental i;
        auto p = inc->second.cbegin();
        i.decode(p);
        if (i.epoch != e) throw ceph::buffer::malformed_input("it is of another epoch");
        next->deepish_copy_from(*prev);
        if (spoil) spoil(*next);
        if (next->apply_incremental(i) < 0) throw ceph::buffer::malformed_input("it is of another cluster");
        next->encode(encoded, i.encode_features | CEPH_FEATURE_RESERVED);
        const bool fits = !i.have_crc || next->get_crc() == i.full_crc;
        if (!fits && (checking_ || i.encode_features != off_features_)) {
          out.log.push_back("osdmap " + std::to_string(e) + " as we made it has not the CRC the monitors sent: "
                            "asking for the full map");
          suspect_ = e;
          suspect_features_ = i.encode_features;
          suspect_crc_ = i.full_crc;
          out.need_full = e;
          return out;
        }
        if (fits && i.have_crc && !checking_) {
          checking_ = true;
          out.log.push_back("osdmap " + std::to_string(e) + " has the monitors' CRC again: maps are compared with it");
        }
        out.items.push_back({e, false, inc->second});
      }
    } catch (const ceph::buffer::error& x) {
      out.log.push_back("osdmap " + std::to_string(e) + " from the monitors is damaged (" + x.what() +
                        "): asking for the full map");
      out.need_full = e;
      return out;
    }
    suspect_ = 0;
    out.newest_full = std::move(encoded);
    out.maps.push_back(next);
    prev = std::move(next);
  }
  return out;
}

}  // namespace nvosd::osd
