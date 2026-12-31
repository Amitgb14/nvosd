// Commands to an OSD (`ceph pg <id> ...`, `ceph tell <id> ...`: MCommand), with
// Ceph's own parser. ceph-osd has them in its admin socket; we offer only what we
// can do, and need no socket for it.
#pragma once

#include <optional>
#include <string>
#include <vector>

#include "common/cmdparse.h"
#include "include/buffer.h"
#include "osd/op_history.h"

namespace nvosd::osd {

struct Command {
  int r = 0;            // else -errno: `text` is the answer
  std::string text;
  std::string name;     // "mark_unfound_lost", "get_command_descriptions", "dump_historic_ops", ...
  std::string format;   // that the client wants, or empty
  std::string pgid;     // as the client wrote it
  std::string mode;     // of mark_unfound_lost
};
// How the ops are to be shown, if it is one of the commands for that: Ceph's dump_historic_ops,
// dump_historic_ops_by_duration, dump_historic_slow_ops and dump_ops_in_flight. (Without their filters.)
std::optional<HistoryDump> dumps_ops(const std::string& name);
// Never throws, whatever a client sends.
Command parse_command(const std::vector<std::string>& cmd);

// What the ceph tool asks for first, to check what the user typed.
ceph::bufferlist command_descriptions();

}  // namespace nvosd::osd
