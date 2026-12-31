#include "osd/oob_wire.h"

#include "common/tracer.h"
#include "common/zipkin_trace.h"

namespace nvosd::oob {

using ceph::decode;
using ceph::encode;

void Delivery::encode(ceph::bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  encode(token, bl);
  encode(base, bl);
  encode(flags, bl);
  ENCODE_FINISH(bl);
}
void Delivery::decode(ceph::bufferlist::const_iterator& p) {
  DECODE_START(1, p);
  decode(token, p);
  decode(base, p);
  decode(flags, p);
  DECODE_FINISH(p);
}
void Result::Range::encode(ceph::bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  encode(off, bl);
  encode(len, bl);
  encode(crc64, bl);
  encode(crc32c, bl);
  ENCODE_FINISH(bl);
}
void Result::Range::decode(ceph::bufferlist::const_iterator& p) {
  DECODE_START(1, p);
  decode(off, p);
  decode(len, p);
  decode(crc64, p);
  decode(crc32c, p);
  DECODE_FINISH(p);
}
void Result::encode(ceph::bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  encode(bytes, bl);
  encode(crc64, bl);
  encode(flags, bl);
  encode(ranges, bl);
  encode(crc32c, bl);
  ENCODE_FINISH(bl);
}
void Result::decode(ceph::bufferlist::const_iterator& p) {
  DECODE_START(1, p);
  decode(bytes, p);
  decode(crc64, p);
  decode(flags, p);
  decode(ranges, p);
  decode(crc32c, p);
  DECODE_FINISH(p);
}

namespace {
// A list with one entry for each of n ops. Its count is looked at before there is memory for it.
template <typename T>
std::vector<T> one_for_each(ceph::bufferlist::const_iterator& p, size_t n) {
  if (p.end()) return {};
  uint32_t count = 0;
  decode(count, p);
  if (count != n) return {};
  std::vector<T> v(n);
  for (auto& x : v) decode(x, p);
  return v;
}
template <typename T>
void skip(ceph::bufferlist::const_iterator& p) {
  T t;
  decode(t, p);
}
}  // namespace

// MOSDOp does not say where its last field ended, so this reads it once more, as
// MOSDOp::decode_payload() and finish_decode() do for version 9.
std::vector<Delivery> deliveries_of(const MOSDOp& m) {
  if (m.get_header().version != 9) return {};
  try {
    auto p = m.get_payload().cbegin();
    skip<spg_t>(p);
    skip<uint32_t>(p);  // hash
    skip<epoch_t>(p);
    skip<uint32_t>(p);  // flags
    skip<osd_reqid_t>(p);
    skip<blkin_trace_info>(p);
    {
      jspan_context trace{false, false};
      tracing::decode(trace, p);
    }
    skip<uint32_t>(p);  // client_inc
    skip<utime_t>(p);
    skip<object_locator_t>(p);
    skip<object_t>(p);
    uint16_t ops = 0;
    decode(ops, p);
    if (ops != m.ops.size()) return {};
    p += ops * sizeof(ceph_osd_op);
    skip<snapid_t>(p);
    skip<snapid_t>(p);
    uint32_t snaps = 0;
    decode(snaps, p);
    p += uint64_t(snaps) * sizeof(uint64_t);
    skip<int32_t>(p);   // retry_attempt
    skip<uint64_t>(p);  // features
    auto v = one_for_each<Delivery>(p, ops);
    for (auto& d : v)
      if (d.token.size() > kMaxToken) return {};
    return v;
  } catch (const std::exception&) {  // buffer::error, or bad_alloc for a wild length
    return {};
  }
}

// As MOSDOpReply::decode_payload() for version 8.
std::vector<Result> results_of(const MOSDOpReply& m) {
  if (m.get_header().version != 8) return {};
  try {
    auto p = m.get_payload().cbegin();
    skip<object_t>(p);
    skip<pg_t>(p);
    skip<uint64_t>(p);  // flags
    skip<errorcode32_t>(p);
    skip<eversion_t>(p);
    skip<epoch_t>(p);
    uint32_t ops = 0;
    decode(ops, p);
    p += uint64_t(ops) * sizeof(ceph_osd_op);
    skip<int32_t>(p);  // retry_attempt
    p += uint64_t(ops) * sizeof(int32_t);
    skip<eversion_t>(p);
    skip<version_t>(p);
    bool redirect = false;
    decode(redirect, p);
    if (redirect) skip<request_redirect_t>(p);
    skip<blkin_trace_info>(p);
    return one_for_each<Result>(p, ops);
  } catch (const std::exception&) {
    return {};
  }
}

namespace {
template <typename M, typename T>
void encode_behind(M& m, uint64_t features, const std::vector<T>& v, int newest) {
  m.encode_payload(features);
  if (m.get_header().version == newest) encode(v, m.get_payload());  // (older peers get an older one)
}
}  // namespace
void encode_with(MOSDOp& m, uint64_t features, const std::vector<Delivery>& d) { encode_behind(m, features, d, 9); }
void encode_with(MOSDOpReply& m, uint64_t features, const std::vector<Result>& r) { encode_behind(m, features, r, 8); }

uint32_t crc32c(const ceph::bufferlist& bl) { return ~bl.crc32c(~0u); }

}  // namespace nvosd::oob
