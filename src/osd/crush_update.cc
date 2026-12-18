#include "osd/crush_update.h"

#include <cstdio>

#include "common/ceph_context.h"
#include "crush/CrushLocation.h"
#include "include/stringify.h"

namespace nvosd {

std::string crush_update_command(CephContext* cct, int id, double weight) {
  if (!cct->_conf->osd_crush_update_on_start) return "";
  if (cct->_conf->osd_crush_initial_weight >= 0) weight = cct->_conf->osd_crush_initial_weight;
  char w[32];
  std::snprintf(w, sizeof w, "%.4lf", weight);
  return R"({"prefix": "osd crush create-or-move", "id": )" + std::to_string(id) +
         R"(, "weight": )" + w + R"(, "args": [)" + stringify(cct->crush_location) + "]}";
}

}  // namespace nvosd
