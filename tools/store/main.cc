// nvosd-store: look at and change an nvosd store offline (the OSD stopped),
// as ceph-objectstore-tool does for BlueStore. For tests: corrupt a copy so
// scrub has something to find.
//   nvosd-store PATH list [POOL]                 objects (pool, name, snap, size, version;
//                                                "<pgmeta>": a PG, with its id)
//   nvosd-store PATH fsck [deep] [repair]        check the store; deep: its data too;
//                                                repair: write damaged copies of the
//                                                superblock and shard table again.
//                                                Exits with 1 if errors are left.
//                                                (Objects in no collection are named,
//                                                but are no error: an OSD's maps are)
//   nvosd-store PATH stats                       a line for each shard: objects, and
//                                                the bytes of its data and its index
//                                                (it opens the store: see below)
//   nvosd-store PATH restore [SAVE]              for a device that a mount refuses for
//                                                doubt. Only if nothing else has used
//                                                it since! Writes the first block again
//                                                from a copy, whatever is in it (zeros,
//                                                unreadable, unknown data; not a format
//                                                we know, or another nvosd store); if
//                                                that is good, clears blocks written
//                                                where a store leaves the first MiB
//                                                empty. Data that is replaced is saved
//                                                in the new file SAVE; without SAVE only
//                                                zeros and unreadable blocks are
//                                                replaced. To undo: dd if=SAVE of=PATH
//                                                bs=4096 conv=notrunc,sparse
//   nvosd-store PATH corrupt POOL NAME [SNAP]    overwrite the first 16 bytes
//                                                (a write: its checksum matches)
//   nvosd-store PATH rot POOL NAME [SNAP]        change 16 bytes on the disk under
//                                                the store: the checksum does not match
//   nvosd-store PATH where POOL NAME [SNAP|head [OFFSET]]
//                                                the place on the device of the
//                                                object's byte at OFFSET (default: 0),
//                                                to damage it by hand (ask before the
//                                                OSD starts; the place stays the same
//                                                until the object is written again)
//   nvosd-store PATH setversion POOL NAME VERSION
//                                                its user version, as if this copy
//                                                had missed a write
//   nvosd-store PATH rm POOL NAME [SNAP]         remove the object (this copy)
//   nvosd-store PATH setattr POOL NAME KEY VAL   set a user xattr (this copy), or
//                                                one of the OSD's, which begin with @
//   nvosd-store PATH setomap POOL NAME KEY VAL   set an omap value (this copy)
//   nvosd-store PATH maps-to-old-form            the way back to an nvosd-osd from
//                                                before the maps were stored as
//                                                incrementals (it refuses the store with
//                                                "corrupt stored osdmap ... cannot
//                                                decode v=255"). All or nothing; refused
//                                                without room. A newer nvosd-osd
//                                                starts on the result too, and changes it
//                                                again with the first map it gets.
//                                                Then to-format-8, which that build
//                                                needs as well: in this order
//   nvosd-store PATH to-format-8                 the way back to a build from before
//                                                format 9 (it refuses the store with
//                                                "no valid checkpoint", which here does
//                                                not mean damage: do not format it).
//                                                For all cores' stores; if it stops
//                                                between, run it again. The last command
//                                                (after maps-to-old-form, if that is
//                                                needed): then start the older build, and
//                                                nothing of this one
// All but restore open the store, and that writes to it: its log is replayed, and a
// store of an older format is converted for good, so that an older build refuses it.
// SNAP: a clone id (default: the head). A store formatted for several OSD
// cores has one store per core: list shows them all, the others change the
// core's store that holds the object.
#include <fcntl.h>
#include <unistd.h>

#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "osd/map_store.h"
#include "rt/reactor.h"
#include "rt/task.h"
#include "store/store.h"

using namespace nvosd;

namespace {

int usage() {
  std::cerr << "usage: nvosd-store PATH list [POOL]\n"
               "       nvosd-store PATH restore [SAVE]\n"
               "       nvosd-store PATH fsck [deep] [repair]\n"
               "       nvosd-store PATH stats\n"
               "       nvosd-store PATH maps-to-old-form\n"
               "       nvosd-store PATH to-format-8    (for an older build; after maps-to-old-form, as the last)\n"
               "       nvosd-store PATH corrupt|rot|rm POOL NAME [SNAP]\n"
               "       nvosd-store PATH where POOL NAME [SNAP|head [OFFSET]]\n"
               "       nvosd-store PATH setversion POOL NAME VERSION\n"
               "       nvosd-store PATH setattr|setomap POOL NAME KEY VAL\n"
               "All but restore open the store: that replays its log, and converts an older format for good.\n";
  return 2;
}

std::vector<hobject_t> all_objects(store::Store& s) {
  std::vector<hobject_t> out;
  hobject_t next = hobject_t();
  const hobject_t end = hobject_t::get_max();
  while (next < end) {
    auto v = s.list_range(next, end, 4096, &next);
    out.insert(out.end(), v.begin(), v.end());
  }
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) return usage();
  std::vector<std::string> a(argv + 1, argv + argc);
  const std::string path = a[0], cmd = a[1];
  bool deep = false, repair = false;
  if (cmd == "fsck")  // (before the store is opened, which writes to it)
    for (size_t i = 2; i < a.size(); ++i) {
      if (a[i] == "deep") deep = true;
      else if (a[i] == "repair") repair = true;
      else return usage();
    }
  if ((cmd == "stats" || cmd == "to-format-8") && a.size() != 2) return usage();
  if (cmd == "restore") {
    if (a.size() > 3 || (a.size() == 3 && a[2].empty())) return usage();
    std::vector<std::string> done;
    std::string err;
    const int r = store::Store::restore_first(path, a.size() == 3 ? a[2] : "", &done, &err);
    for (auto& d : done) std::cout << d << "\n";
    if (r < 0) std::cerr << "restore: " << err << "\n";
    else if (done.empty()) std::cout << "nothing to restore\n";
    return r < 0 ? 1 : 0;
  }
  int rc = 0;
  rt::Reactor reactor;
  rt::spawn_fn([&]() -> rt::Task<void> {
    std::string err;
    store::StoreOptions opts;
    opts.durability = store::Durability::kFlush;
    unsigned n = 1;
    if (store::Store::shards(path, &n, &err) < 0) {
      std::cerr << err << "\n";
      rc = 1;
      co_return;
    }
    std::vector<std::unique_ptr<store::Store>> stores;
    for (unsigned i = 0; i < n; ++i) {
      auto s = co_await store::Store::open(path, opts, &err, i);
      if (!s) {
        std::cerr << "open " << path << ": " << err << "\n";
        rc = 1;
        for (auto& o : stores) co_await o->close();
        co_return;
      }
      for (auto& note : s->mount_notes()) std::cerr << "shard " << i << ": " << note << "\n";
      stores.push_back(std::move(s));
    }
    auto close_all = [&]() -> rt::Task<void> {
      for (auto& o : stores) co_await o->close();
    };
    if (cmd == "list") {
      for (auto& s : stores) {
        for (auto& o : all_objects(*s)) {
          if (a.size() > 2 && o.pool != std::stoll(a[2])) continue;
          const store::OnodeRef on = s->lookup(o);
          std::cout << o.pool << " " << (o.oid.name.empty() ? "<pgmeta>" : o.oid.name) << " "
                    << (o.snap == CEPH_NOSNAP ? std::string("head") : std::to_string(uint64_t(o.snap)))
                    << " size " << on->size << " v " << on->version;
          if (o.oid.name.empty()) std::cout << " pg " << o.pool << "." << std::hex << o.get_hash() << std::dec;
          std::cout << "\n";
        }
      }
      co_await close_all();
      co_return;
    }
    if (cmd == "stats") {
      for (size_t i = 0; i < stores.size(); ++i) {
        const auto st = stores[i]->stats();
        std::cout << "shard " << i << ": objects " << st.objects << " data " << st.data_bytes_used << " of "
                  << st.data_bytes_total << " index " << st.index_bytes << "\n";
      }
      co_await close_all();
      co_return;
    }
    if (cmd == "fsck") {
      for (size_t i = 0; i < stores.size(); ++i) {
        const auto r = co_await stores[i]->fsck(deep, repair, true);
        for (auto& p : r.problems) std::cout << "shard " << i << ": " << p << "\n";
        std::cout << "shard " << i << ": " << r.objects << " objects, " << r.copies
                  << (r.copies == 1 ? " superblock (an older store: no copies), " : " superblocks, ") << r.errors - r.orphans
                  << " errors, " << r.repaired << " repaired; " << r.orphans << " objects in no collection\n";
        if (r.errors - r.orphans > r.repaired) rc = 1;
      }
      co_await close_all();
      co_return;
    }
    if (cmd == "to-format-8") {
      for (size_t i = 0; i < stores.size() && rc == 0; ++i)
        if (co_await stores[i]->to_format_8() < 0) {
          std::cerr << cmd << ": shard " << i << ": " << stores[i]->failure() << "; run it again\n";
          rc = 1;
        }
      if (rc == 0)
        std::cout << "the store has format 8 now, for the older build. (Any command of this one but restore, or an "
                     "OSD of this build, converts it to format 9 again.)\n";
      co_await close_all();
      co_return;
    }
    if (cmd == "maps-to-old-form" && a.size() == 2) {
      size_t maps = 0;
      if (co_await osd::MapStore::to_old_form(*stores[0], &maps, &err) < 0) {
        std::cerr << cmd << ": " << err << "\n";
        rc = 1;
      } else if (maps == 0) {
        std::cout << "the maps have the old form already; now to-format-8, then the older build\n";
      } else {
        std::cout << maps << " maps written in the old form; now to-format-8, then the older build\n";
      }
      co_await close_all();
      co_return;
    }
    if (a.size() < 4) {
      rc = usage();
      co_await close_all();
      co_return;
    }
    int64_t pool = std::stoll(a[2]);
    const std::string& name = a[3];
    snapid_t snap = CEPH_NOSNAP;
    if ((cmd == "corrupt" || cmd == "rot" || cmd == "rm" || cmd == "where") && a.size() > 4 && a[4] != "head")
      snap = std::stoull(a[4]);
    std::optional<hobject_t> target;
    store::Store* s = nullptr;
    for (auto& st : stores)
      for (auto& o : all_objects(*st))
        if (o.pool == pool && o.oid.name == name && o.snap == snap) {
          target = o;
          s = st.get();
        }
    if (!target) {
      std::cerr << "no object " << pool << "/" << name << "\n";
      rc = 1;
      co_await close_all();
      co_return;
    }
    if (cmd == "rot") {
      const store::OnodeRef on = s->lookup(*target);
      const auto& ext = on->extents;
      int64_t at = ext.empty() ? -1 : s->disk_offset(*target, ext.begin()->first);
      co_await close_all();  // checkpoints: the damage is not in a record to be replayed
      int fd = at < 0 ? -1 : ::open(path.c_str(), O_RDWR | O_CLOEXEC);
      if (fd < 0 || ::pwrite(fd, "nvosd-bit-rot!!!", 16, at) != 16 || ::fsync(fd) < 0) {
        std::cerr << "rot: " << (at < 0 ? "the object has no data" : strerror(errno)) << "\n";
        rc = 1;
      } else {
        std::cout << "rot " << pool << "/" << name << ": 16 bytes at " << at << "\n";
      }
      if (fd >= 0) ::close(fd);
      co_return;
    }
    if (cmd == "where") {
      const int64_t at = s->disk_offset(*target, a.size() > 5 ? std::stoull(a[5]) : 0);
      if (at < 0) {
        std::cerr << "where: the object has no data there\n";
        rc = 1;
      } else {
        std::cout << at << "\n";
      }
      co_await close_all();
      co_return;
    }
    store::Txn t;
    if (cmd == "corrupt") {
      ceph::bufferlist bl;
      bl.append("nvosd-corrupted!", 16);
      t.write(*target, 0, std::move(bl));
    } else if (cmd == "rm") {
      t.remove(*target);
    } else if (cmd == "setattr" && a.size() == 6) {
      ceph::bufferlist bl;
      bl.append(a[5]);
      t.setattr(*target, a[4].starts_with("@") ? a[4] : "_" + a[4], std::move(bl));
    } else if (cmd == "setomap" && a.size() == 6) {
      ceph::bufferlist bl;
      bl.append(a[5]);
      t.omap_setkeys(*target, {{a[4], std::move(bl)}});
    } else if (cmd == "setversion" && a.size() == 5) {
      t.set_version(*target, std::stoull(a[4]));
    } else {
      rc = usage();
      co_await close_all();
      co_return;
    }
    int r = co_await s->commit(std::move(t));
    if (r < 0) {
      std::cerr << cmd << ": " << strerror(-r) << "\n";
      rc = 1;
    } else {
      std::cout << cmd << " " << pool << "/" << name << ": done\n";
    }
    co_await close_all();
  });
  reactor.run();
  return rc;
}
