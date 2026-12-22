// Stands in for src/osd/mon_session.h in osd_heartbeat_test: records what the
// OSD sends to the monitors.
#pragma once

#include <vector>

#include "include/uuid.h"
#include "msg/Message.h"

namespace nvosd::osd {

class MonSession {
 public:
  uuid_d fsid() const { return id; }
  void send(Message* m) { sent.emplace_back(m, false); }

  uuid_d id;
  std::vector<ceph::ref_t<Message>> sent;
};

}  // namespace nvosd::osd
