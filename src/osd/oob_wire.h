// A read whose data goes straight into the client's memory (RDMA, or anything that libfabric
// has), and not into the reply: what the client's MOSDOp and our MOSDOpReply say about it.
//
// As in Ceph's draft ceph/ceph#73164 (0e0be3200c2, src/common/rdma_token.h), which is not merged
// and can change: so nothing here runs unless nvosd-osd is told to (--rdma). Both parts follow
// the last field that messages of today have, under the same version, so whoever does not know
// them does not read them. The descriptor is advice: a reply with the data in it is always right.
#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"

namespace nvosd::oob {

constexpr size_t kMaxToken = 640;  // RDMA_TOKEN_MAX_LEN

// Per op: where in the client's memory its data goes. No token: into the reply.
struct Delivery {
  static constexpr uint32_t kCrc64 = 1, kPriorSettled = 2, kPull = 4, kCrc32c = 8;
  static constexpr uint32_t kKnown = kCrc64 | kPriorSettled | kCrc32c;  // of a read
  std::string token;
  uint64_t base = 0;  // offset in the window
  uint32_t flags = 0;
  void encode(ceph::bufferlist& bl) const;
  void decode(ceph::bufferlist::const_iterator& p);
};

// Per op: what became of it.
struct Result {
  static constexpr uint32_t kCrc64 = 1, kCombinable = 2, kRanges = 4;
  static constexpr uint32_t kDeclined = 8;  // nothing of it was sent: the window is as it was
  static constexpr uint32_t kLanded = 16;   // all of it is there, and nothing comes after the reply
  static constexpr uint32_t kResent = 32;   // (set by a client library, never sent)
  static constexpr uint32_t kCrc32c = 64;
  struct Range {
    uint64_t off = 0, len = 0, crc64 = 0;
    uint32_t crc32c = 0;
    void encode(ceph::bufferlist& bl) const;
    void decode(ceph::bufferlist::const_iterator& p);
  };
  uint64_t bytes = 0;  // in the window, and so not in the reply
  uint64_t crc64 = 0;
  uint32_t flags = 0;
  std::vector<Range> ranges;
  uint32_t crc32c = 0;  // as S3 has it (crc32c() below)
  void encode(ceph::bufferlist& bl) const;
  void decode(ceph::bufferlist::const_iterator& p);
};
WRITE_CLASS_ENCODER(Delivery)
WRITE_CLASS_ENCODER(Result::Range)
WRITE_CLASS_ENCODER(Result)

// One for each op of a decoded message; none if it has none, or if they cannot be read: then its
// data goes into the reply. Never throws.
std::vector<Delivery> deliveries_of(const MOSDOp& m);
std::vector<Result> results_of(const MOSDOpReply& m);

// Encodes m for a connection with these features, with these behind it. After that m must not
// change. (Message::encode() leaves alone what is encoded.)
void encode_with(MOSDOp& m, uint64_t features, const std::vector<Delivery>& d);
void encode_with(MOSDOpReply& m, uint64_t features, const std::vector<Result>& r);

// The usual crc32c, inverted before and after, as S3 and the draft have it. (Ceph's is not.)
uint32_t crc32c(const ceph::bufferlist& bl);

}  // namespace nvosd::oob
