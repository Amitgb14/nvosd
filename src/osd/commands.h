// Commands to an OSD (`ceph pg <id> ...`, `ceph tell <id> ...`: MCommand), with
// Ceph's own parser. ceph-osd has them in its admin socket; we offer only what we
// can do, and need no socket for it.
#pragma once

#include <string>
#include <vector>

#include "common/cmdparse.h"
#include "include/buffer.h"

namespace nvosd::osd {

struct Command {
  int r = 0;            // else -errno: `text` is the answer
  std::string text;
  std::string name;     // "mark_unfound_lost", or "get_command_descriptions"
  std::string pgid;     // as the client wrote it
  std::string mode;     // of mark_unfound_lost
};
// Never throws, whatever a client sends.
Command parse_command(const std::vector<std::string>& cmd);

// What the ceph tool asks for first, to check what the user typed.
ceph::bufferlist command_descriptions();

}  // namespace nvosd::osd
