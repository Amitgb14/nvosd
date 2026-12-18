// The CRUSH update an OSD asks the monitors for when it starts.
#pragma once

#include <string>

#include "include/common_fwd.h"

namespace nvosd {

// The `osd crush create-or-move` command, as ceph-osd builds it
// (OSD::update_crush_location): the OSD at its crush_location (by default
// host=<short hostname> root=default; global_init reads it), with
// osd_crush_initial_weight, or `weight` (TiB) when that is unset. Empty
// when osd_crush_update_on_start is off: the OSD stays where it was put.
std::string crush_update_command(CephContext* cct, int id, double weight);

}  // namespace nvosd
