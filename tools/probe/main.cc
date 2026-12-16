// nvosd-probe: M0. Connects to the monitors (msgr2 + cephx) with Ceph's own
// MonClient, fetches the current OSDMap and maps objects to PGs and OSDs with
// Ceph's own CRUSH code. Output matches `ceph osd map <pool> <obj> -f json`.
//
// Usage: nvosd-probe [ceph options: -c conf -k keyring -n name] --pool P OBJ...
//        nvosd-probe [ceph options] --pool P --random N   (N random names)
//        nvosd-probe ... --pool P --dump-pgs     (every PG: pgid up acting)
//        nvosd-probe --osdmap FILE ...           (use a map file, no cluster)
//          with --mark-up-in / --mark-out N: change the map in memory first,
//          same as osdmaptool (for comparing with its --test-map-pgs-dump)

#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/JSONFormatter.h"
#include "common/Cond.h"
#include "include/common_fwd.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"

namespace {

[[noreturn]] void die(const std::string& what) {
  std::cerr << "nvosd-probe: " << what << std::endl;
  std::exit(1);
}

void usage() {
  std::cerr << "usage: nvosd-probe [-c conf] [-k keyring] [-n name]"
               " [--osdmap FILE] --pool POOL (OBJ... | --random N | --dump-pgs)\n";
  std::exit(2);
}

void dump_mapping(const OSDMap& m, int64_t pool_id, const std::string& pool,
                  const std::string& name, ceph::Formatter* f) {
  object_t oid(name);
  object_locator_t loc(pool_id);
  pg_t raw = m.object_locator_to_pg(oid, loc);
  pg_t pg = m.raw_pg_to_pg(raw);
  std::vector<int> up, acting;
  int up_primary = -1, acting_primary = -1;
  m.pg_to_up_acting_osds(pg, &up, &up_primary, &acting, &acting_primary);

  f->open_object_section("osd_map");
  f->dump_unsigned("epoch", m.get_epoch());
  f->dump_string("pool", pool);
  f->dump_int("pool_id", pool_id);
  f->dump_string("objname", name);
  f->dump_stream("raw_pgid") << raw;
  f->dump_stream("pgid") << pg;
  f->open_array_section("up");
  for (int o : up) f->dump_int("osd", o);
  f->close_section();
  f->dump_int("up_primary", up_primary);
  f->open_array_section("acting");
  for (int o : acting) f->dump_int("osd", o);
  f->close_section();
  f->dump_int("acting_primary", acting_primary);
  f->close_section();
  f->flush(std::cout);
  std::cout << "\n";
}

// Same format as `osdmaptool --test-map-pgs-dump`: "pgid\t[acting]\tprimary".
void dump_pgs(const OSDMap& m, int64_t pool_id) {
  const pg_pool_t* p = m.get_pg_pool(pool_id);
  for (unsigned ps = 0; ps < p->get_pg_num(); ++ps) {
    pg_t pg(ps, pool_id);
    std::vector<int> up, acting;
    int up_primary = -1, acting_primary = -1;
    m.pg_to_up_acting_osds(pg, &up, &up_primary, &acting, &acting_primary);
    std::cout << pg << "\t" << acting << "\t" << acting_primary << "\n";
  }
}

// Fetch the full current OSDMap from the monitors (msgr2 + cephx).
ceph::bufferlist fetch_osdmap(CephContext* cct) {
  ceph::async::io_context_pool poolctx(1);
  MonClient monc(cct, poolctx);
  if (int r = monc.build_initial_monmap(); r < 0)
    die("cannot build monmap: " + cpp_strerror(r));

  std::unique_ptr<Messenger> msgr(
      Messenger::create_client_messenger(cct, "nvosd-probe"));
  msgr->set_default_policy(Messenger::Policy::lossy_client(0));
  monc.set_messenger(msgr.get());
  msgr->add_dispatcher_head(&monc);
  msgr->start();

  monc.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
  if (int r = monc.init(); r < 0) die("monclient init: " + cpp_strerror(r));
  if (int r = monc.authenticate(30); r < 0)
    die("authentication failed: " + cpp_strerror(r));
  msgr->set_myname(entity_name_t::CLIENT(monc.get_global_id()));

  ceph::bufferlist outbl;
  std::string outs;
  C_SaferCond done;
  monc.start_mon_command({R"({"prefix": "osd getmap"})"}, {}, &outbl, &outs,
                         &done);
  int r = done.wait();
  monc.shutdown();
  msgr->shutdown();
  msgr->wait();
  poolctx.stop();
  if (r < 0) die("osd getmap: " + cpp_strerror(r) + " " + outs);
  return outbl;
}

}  // namespace

int main(int argc, const char** argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);

  std::string pool, mapfile;
  int random_n = 0;
  bool dump = false, mark_up_in = false;
  std::vector<int> mark_out;
  std::vector<std::string> names;
  for (auto i = args.begin(); i != args.end();) {
    std::string val;
    if (ceph_argparse_witharg(args, i, &val, "--pool", (char*)nullptr)) {
      pool = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--random", (char*)nullptr)) {
      random_n = std::stoi(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--osdmap", (char*)nullptr)) {
      mapfile = val;
    } else if (ceph_argparse_flag(args, i, "--mark-up-in", (char*)nullptr)) {
      mark_up_in = true;
    } else if (ceph_argparse_witharg(args, i, &val, "--mark-out", (char*)nullptr)) {
      mark_out.push_back(std::stoi(val));
    } else if (ceph_argparse_flag(args, i, "--dump-pgs", (char*)nullptr)) {
      dump = true;
    } else if (ceph_argparse_flag(args, i, "-h", "--help", (char*)nullptr)) {
      usage();
    } else {
      names.emplace_back(*i);
      ++i;
    }
  }
  if (pool.empty() || (names.empty() && random_n <= 0 && !dump)) usage();

  common_init_finish(cct.get());

  ceph::bufferlist bl;
  if (mapfile.empty()) {
    bl = fetch_osdmap(cct.get());
  } else if (std::string err; bl.read_file(mapfile.c_str(), &err) < 0) {
    die("cannot read " + mapfile + ": " + err);
  }

  OSDMap m;
  try {
    m.decode(bl);
  } catch (const ceph::buffer::error& e) {
    die(std::string("cannot decode osdmap: ") + e.what());
  }
  // Same in-memory changes as osdmaptool's --mark-up-in and --mark-out.
  if (mark_up_in) {
    for (int i = 0; i < m.get_max_osd(); ++i) {
      m.set_state(i, m.get_state(i) | CEPH_OSD_UP);
      m.set_weight(i, CEPH_OSD_IN);
      if (m.crush->get_item_weight(i) == 0)
        m.crush->adjust_item_weightf(cct.get(), i, 1.0);
    }
  }
  for (int id : mark_out) {
    if (id < 0 || id >= m.get_max_osd()) die("no osd." + std::to_string(id));
    m.set_state(id, m.get_state(id) | CEPH_OSD_UP);
    m.set_weight(id, CEPH_OSD_OUT);
  }
  int64_t pool_id = m.lookup_pg_pool_name(pool);
  if (pool_id < 0) die("no pool named " + pool);

  if (dump) {
    dump_pgs(m, pool_id);
    return 0;
  }
  if (random_n > 0) {
    std::mt19937_64 rng(std::random_device{}());
    for (int i = 0; i < random_n; ++i)
      names.push_back("probe-" + std::to_string(rng()));
  }
  ceph::JSONFormatter f(false);
  for (const auto& n : names) dump_mapping(m, pool_id, pool, n, &f);
  return 0;
}
