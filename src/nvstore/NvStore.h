// nvstore: nvosd's store as a Ceph ObjectStore backend (docs/NVSTORE.md).
//
// Built inside Ceph's tree (ceph-patches/), not by nvosd's own CMake: Ceph
// selects it with `osd objectstore = nvstore`.
//
// The device is formatted as N shards (nvstore_shards), each a store owned
// by one reactor thread, as in nvosd-osd. A collection lives on one shard,
// chosen when it is created and inherited by split children. Ceph's
// threads hand each call to the collection's shard and wait for it
// (writes until the transaction is applied, reads until they are done);
// durability callbacks come back on the collection's commit queue, or on
// a finisher.
#pragma once

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/Finisher.h"
#include "os/ObjectStore.h"

namespace nvosd::store {
class Store;
}
namespace nvosd::rt {
class Reactor;
}

class NvStore : public ObjectStore {
 public:
  NvStore(CephContext* cct, const std::string& path);
  ~NvStore() override;

  std::string get_type() override { return "nvstore"; }
  bool test_mount_in_use() override;
  int mount() override;
  int umount() override;
  // For ceph-objectstore-tool's reading commands: mounted as usual (the
  // log replays, and umount checkpoints), but transactions get -EROFS.
  int mount_readonly() override;
  int umount_readonly() override;
  int fsck(bool deep) override;
  int repair(bool deep) override;
  int mkfs() override;
  int mkjournal() override { return 0; }
  bool needs_journal() override { return false; }
  bool wants_journal() override { return false; }
  bool allows_journal() override { return false; }
  bool is_rotational() override { return false; }
  bool is_journal_rotational() override { return false; }
  std::string get_default_device_class() override { return "ssd"; }
  uint64_t get_min_alloc_size() const override { return 4096; }
  int get_devices(std::set<std::string>* ls) override;
  // The data cache holds clean data only: nothing to write back. (The
  // OSD's start-up bench calls this.)
  int flush_cache(std::ostream* os = nullptr) override { return 0; }
  void collect_metadata(std::map<std::string, std::string>* pm) override;

  int validate_hobject_key(const hobject_t& obj) const override { return 0; }
  unsigned get_max_attr_name_length() override { return 256; }
  int statfs(struct store_statfs_t* buf, osd_alert_list_t* alerts = nullptr) override;
  int pool_statfs(uint64_t pool_id, struct store_statfs_t* buf, bool* per_pool_omap) override;
  objectstore_perf_stat_t get_cur_stats() override { return {}; }
  void refresh_perf_counters() override {}
  const PerfCounters* get_perf_counters() const override { return nullptr; }
  void get_db_statistics(ceph::Formatter* f) override;

  CollectionHandle open_collection(const coll_t& cid) override;
  CollectionHandle create_new_collection(const coll_t& cid) override;
  void set_collection_commit_queue(const coll_t& cid, ContextQueue* commit_queue) override;
  bool exists(CollectionHandle& c, const ghobject_t& oid) override;
  int set_collection_opts(CollectionHandle& c, const pool_opts_t& opts) override { return 0; }
  int stat(CollectionHandle& c, const ghobject_t& oid, struct stat* st,
           bool allow_eio = false) override;
  int read(CollectionHandle& c, const ghobject_t& oid, uint64_t offset, size_t len,
           ceph::buffer::list& bl, uint32_t op_flags = 0) override;
  int fiemap(CollectionHandle& c, const ghobject_t& oid, uint64_t offset, size_t len,
             ceph::buffer::list& bl) override;
  int fiemap(CollectionHandle& c, const ghobject_t& oid, uint64_t offset, size_t len,
             std::map<uint64_t, uint64_t>& destmap) override;
  int dump_onode(CollectionHandle& c, const ghobject_t& oid, const std::string& section_name,
                 ceph::Formatter* f) override;
  int getattr(CollectionHandle& c, const ghobject_t& oid, const char* name,
              ceph::buffer::ptr& value) override;
  int getattrs(CollectionHandle& c, const ghobject_t& oid,
               std::map<std::string, ceph::buffer::ptr, std::less<>>& aset) override;

  int list_collections(std::vector<coll_t>& ls) override;
  bool collection_exists(const coll_t& c) override;
  int collection_empty(CollectionHandle& c, bool* empty) override;
  int collection_bits(CollectionHandle& c) override;
  int collection_list(CollectionHandle& c, const ghobject_t& start, const ghobject_t& end,
                      int max, std::vector<ghobject_t>* ls, ghobject_t* next) override;

  int omap_get(CollectionHandle& c, const ghobject_t& oid, ceph::buffer::list* header,
               std::map<std::string, ceph::buffer::list>* out) override;
  int omap_get_header(CollectionHandle& c, const ghobject_t& oid, ceph::buffer::list* header,
                      bool allow_eio = false) override;
  int omap_get_values(CollectionHandle& c, const ghobject_t& oid,
                      const std::set<std::string>& keys,
                      std::map<std::string, ceph::buffer::list>* out) override;
  int omap_check_keys(CollectionHandle& c, const ghobject_t& oid,
                      const std::set<std::string>& keys, std::set<std::string>* out) override;
  int omap_iterate(CollectionHandle& c, const ghobject_t& oid, omap_iter_seek_t start_from,
                   std::function<omap_iter_ret_t(std::string_view, std::string_view)> visitor)
      override;

  int queue_transactions(CollectionHandle& ch, std::vector<Transaction>& tls,
                         TrackedOpRef op = TrackedOpRef(),
                         ThreadPool::TPHandle* handle = nullptr) override;

  void inject_data_error(const ghobject_t& oid) override;
  void inject_mdata_error(const ghobject_t& oid) override;

  void set_fsid(uuid_d u) override { fsid_ = u; }
  uuid_d get_fsid() override { return fsid_; }
  uint64_t estimate_objects_overhead(uint64_t num_objects) override { return num_objects * 512; }

  struct Shard;
  struct Collection;

 private:
  std::string block_path() const { return path + "/block"; }
  int check(bool deep, bool repair);
  int start_shards(unsigned n);
  bool read_only_ = false;
  void stop_shards();
  // Moves a collection, with its objects, to another shard (a transaction
  // names collections on two shards: a PG merge, mostly). Crash-safe with
  // finish_move() at mount.
  int move_collection(const coll_t& cid, Shard* from, Shard* to);
  int finish_move();
  // Before a transaction on `target`: collections it creates go there,
  // collections it names that are elsewhere move there.
  void place_collections(Shard* target, std::vector<Transaction>& tls);
  Shard* shard_of(const coll_t& cid);
  Collection* coll(CollectionHandle& c);

  uuid_d fsid_;
  bool mounted_ = false;
  std::vector<std::unique_ptr<Shard>> shards_;
  Finisher finisher_;
  // Collections Ceph has a handle for: those that exist, and those a
  // transaction is about to create.
  std::shared_mutex coll_lock_;
  std::mutex move_lock_;  // collection moves between shards, one at a time
  void memory_loop();
  std::thread memory_thread_;
  std::mutex memory_lock_;
  std::condition_variable memory_wake_;
  bool memory_stop_ = false;  // under memory_lock_
  std::map<coll_t, ceph::ref_t<Collection>> colls_;
};
