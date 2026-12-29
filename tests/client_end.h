// The other end of a client's connection in a test: what the OSD has sent it. (Without a
// handshake: frames as msgr 2.0 has them, with CRCs, which are not checked here.)
#pragma once

#include <gtest/gtest.h>
#include <unistd.h>

#include <cstring>
#include <string>
#include <vector>

#include "msg/Message.h"
#include "msg/async/frames_v2.h"

namespace nvosd {

class ClientEnd {
 public:
  // All that has come on fd since the last call.
  std::vector<ceph::ref_t<Message>> read(CephContext* cct, int fd) {
    namespace v2 = ceph::msgr::v2;
    char b[65536];
    for (ssize_t n; (n = ::read(fd, b, sizeof b)) > 0;) buf_.append(b, n);
    std::vector<ceph::ref_t<Message>> got;
    for (size_t at = 0; buf_.size() >= sizeof(v2::preamble_block_t);) {
      v2::preamble_block_t p;
      memcpy(&p, buf_.data(), sizeof p);
      at = sizeof p;
      ceph::bufferlist seg[v2::MAX_NUM_SEGMENTS];
      size_t len = sizeof(v2::epilogue_crc_rev0_block_t);
      for (int i = 0; i < p.num_segments; ++i) len += p.segments[i].length;
      if (buf_.size() < at + len) break;
      for (int i = 0; i < p.num_segments; ++i) {
        seg[i].append(buf_.data() + at, p.segments[i].length);
        at += p.segments[i].length;
      }
      buf_.erase(0, at + sizeof(v2::epilogue_crc_rev0_block_t));
      if (p.tag != uint8_t(v2::Tag::MESSAGE)) continue;
      ceph_msg_header2 h2;
      EXPECT_EQ(seg[0].length(), sizeof h2);
      seg[0].begin().copy(sizeof h2, reinterpret_cast<char*>(&h2));
      ceph_msg_header h{h2.seq, h2.tid, h2.type, h2.priority, h2.version, ceph_le32(seg[1].length()),
                        ceph_le32(seg[2].length()), ceph_le32(seg[3].length()), h2.data_off,
                        entity_name_t::OSD(0), h2.compat_version, h2.reserved, ceph_le32(0)};
      ceph_msg_footer f{};
      Message* m = decode_message(cct, 0, h, f, seg[1], seg[2], seg[3], nullptr);
      EXPECT_NE(m, nullptr) << "type " << h.type;
      if (m) got.emplace_back(m, false);
    }
    return got;
  }

 private:
  std::string buf_;
};

}  // namespace nvosd
