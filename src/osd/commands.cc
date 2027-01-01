#include "osd/commands.h"

#include <cerrno>
#include <cstdio>
#include <memory>
#include <sstream>

#include "common/Formatter.h"
#include "include/ceph_features.h"

namespace nvosd::osd {

namespace {
struct Desc {
  const char* desc;
  const char* help;
};
// Ceph's (OSD::final_init): the older form, `ceph pg <id> <command>`, and the
// newer, `ceph tell <id> <command>`.
constexpr Desc kCommands[] = {
    {"get_command_descriptions", "list available commands"},
    {"pg name=pgid,type=CephPgid name=cmd,type=CephChoices,strings=mark_unfound_lost "
     "name=mulcmd,type=CephChoices,strings=revert|delete",
     ""},
    {"mark_unfound_lost name=pgid,type=CephPgid,req=false name=mulcmd,type=CephChoices,strings=revert|delete",
     "mark all unfound objects in this pg as lost, either removing or reverting to a prior version if one is "
     "available"},
    {"dump_historic_ops", "show recent ops"},
    {"dump_historic_ops_by_duration", "show slowest recent ops, sorted by duration"},
    {"dump_historic_slow_ops", "show slowest recent ops"},
    {"dump_ops_in_flight", "show the ops currently in flight"},
};
}  // namespace

std::optional<HistoryDump> dumps_ops(const std::string& name) {
  if (name == "dump_historic_ops") return HistoryDump::kArrived;
  if (name == "dump_historic_ops_by_duration") return HistoryDump::kDuration;
  if (name == "dump_historic_slow_ops") return HistoryDump::kSlow;
  if (name == "dump_ops_in_flight") return HistoryDump::kInFlight;
  return std::nullopt;
}

Command parse_command(const std::vector<std::string>& cmd) {
  using ceph::common::cmd_getval;
  Command c;
  auto refuse = [&](std::string why) {
    c.r = -EINVAL;
    c.text = std::move(why);
    return c;
  };
  cmdmap_t map;
  std::ostringstream err;
  try {
    if (!ceph::common::cmdmap_from_json(cmd, &map, err)) return refuse("invalid json");
    std::string prefix;
    if (!cmd_getval(map, "prefix", prefix)) return refuse("invalid json, missing format and/or prefix");
    bool known = false, valid = false;
    for (auto& d : kCommands) {
      if (ceph::common::cmddesc_get_prefix(d.desc) != prefix) continue;
      known = true;
      valid = valid || ceph::common::validate_cmd(d.desc, map, err);
    }
    if (!known) return refuse("unknown command prefix " + prefix);
    if (!valid) return refuse("invalid command json");
    if (prefix == "pg") cmd_getval(map, "cmd", prefix);
    cmd_getval(map, "pgid", c.pgid);
    cmd_getval(map, "format", c.format);
    cmd_getval(map, "mulcmd", c.mode);
    c.name = prefix;
  } catch (const std::exception& e) {
    return refuse(e.what());
  }
  return c;
}

ceph::bufferlist command_descriptions() {
  std::unique_ptr<ceph::Formatter> f(ceph::Formatter::create("json"));
  f->open_object_section("command_descriptions");
  int n = 0;
  for (auto& d : kCommands) {
    char name[16];
    std::snprintf(name, sizeof name, "cmd%03d", n++);
    ceph::common::dump_cmd_and_help_to_json(f.get(), CEPH_FEATURES_ALL, name, d.desc, d.help);
  }
  f->close_section();
  ceph::bufferlist out;
  f->flush(out);
  return out;
}

}  // namespace nvosd::osd
