// nvstore: nvosd's store as a Ceph ObjectStore backend. See NvStore.h and
// docs/NVSTORE.md.
#include "nvstore/NvStore.h"
#include "nvstore/op_events.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <climits>
#include <future>
#include <set>
#include <sstream>

#include "common/Formatter.h"
#include "common/JSONFormatter.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "rt/reactor.h"
#include "rt/task.h"
#include "store/ceph_txn.h"
#include "store/memory_target.h"
#include "store/store.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << "nvstore(" << path << ") "

using nvosd::store::Store;
using nvosd::store::StoreOptions;
using nvosd::store::Txn;
namespace rt = nvosd::rt;

// One store shard and the thread that owns it.
struct NvStore::Shard {
  unsigned id = 0;
  std::thread thread;
  rt::Reactor* reactor = nullptr;  // lives on `thread`
  std::unique_ptr<Store> store;
};

struct NvStore::Collection : public ObjectStore::CollectionImpl {
  // Changes only while Ceph sends nothing else to the collection (before
  // its creation, or for a merge).
  std::atomic<Shard*> shard;
  ContextQueue* commit_queue = nullptr;
  // Transactions queued and committed on this collection, by number:
  // flush_commit() callbacks wait for the number queued when they came.
  std::mutex lock;
  uint64_t queued = 0, committed = 0;
  std::multimap<uint64_t, Context*> commit_waiters;

  Collection(CephContext* cct, const coll_t& cid, Shard* s) : CollectionImpl(cct, cid), shard(s) {}
  void flush() override {}  // queue_transactions returns once applied
  bool flush_commit(Context* c) override {
    std::lock_guard l(lock);
    if (committed >= queued) return true;
    commit_waiters.emplace(queued, c);
    return false;
  }
};

namespace {

StoreOptions store_options(CephContext* cct) {
  StoreOptions o;
  auto d = cct->_conf.get_val<std::string>("nvstore_durability");
  o.durability = d == "plp" ? nvosd::store::Durability::kPlp
                 : d == "lab" ? nvosd::store::Durability::kLab
                              : nvosd::store::Durability::kFlush;
  // 0: by osd_memory_target (memory_loop), from the first second on.
  if (uint64_t c = cct->_conf.get_val<Option::size_t>("nvstore_cache_size")) o.cache_bytes = c;
  o.verify_reads = cct->_conf.get_val<bool>("nvstore_verify_reads");
  o.log_size = cct->_conf.get_val<Option::size_t>("nvstore_log_size");  // 0: an eighth of the device
  o.shared_index = true;  // metadata reads run on Ceph's threads (in_index)
  return o;
}

// Runs fn, a coroutine, on a reactor of its own in a thread of its own
// (mkfs, before any shard runs).
template <typename F>
int run_alone(F fn) {
  int r = -EIO;
  std::thread t([&] {
    rt::Reactor reactor;
    rt::spawn_fn([&]() -> rt::Task<void> { r = co_await fn(); });
    reactor.run();
  });
  t.join();
  return r;
}

}  // namespace

// fn() runs on the shard's thread; returns what it returns. fn may be a
// coroutine (returning rt::Task<T>) or a plain function.
template <typename T>
struct is_task : std::false_type {};
template <typename T>
struct is_task<rt::Task<T>> : std::true_type {
  using inner = T;
};

template <typename F>
static auto call_on(NvStore::Shard& s, F&& fn) {
  using R = std::invoke_result_t<F&>;
  if constexpr (is_task<R>::value) {
    using T = typename is_task<R>::inner;
    std::promise<T> p;
    auto f = p.get_future();
    s.reactor->post([&] {
      rt::spawn_fn([&]() -> rt::Task<void> { p.set_value(co_await fn()); });
    });
    return f.get();
  } else {
    std::promise<R> p;
    auto f = p.get_future();
    s.reactor->post([&] { p.set_value(fn()); });
    return f.get();
  }
}

// fn() runs on the calling thread under the shard's shared index lock: for
// reads of the index only (attrs, omap, sizes, collections), which would
// otherwise cost two thread handoffs each. The shard's thread takes the
// lock only while it applies a commit, so a reader waits for at most one.
// Pages of the index that are not in memory are read between runs of fn,
// without the lock: fn may run several times, so it starts afresh each time.
template <typename F>
static auto in_index(NvStore::Shard& s, F&& fn) {
  std::invoke_result_t<F&> r{};
  s.store->with_index([&] { r = fn(); });
  return r;
}

NvStore::NvStore(CephContext* cct, const std::string& path)
    : ObjectStore(cct, path), finisher_(cct, "nvstore", "nvs_fin") {}

NvStore::~NvStore() {
  if (mounted_) umount();
}

int NvStore::mkfs() {
  dout(1) << __func__ << dendl;
  std::string v;
  if (int r = read_meta("type", &v); r == 0 && v != "nvstore") {
    derr << __func__ << " " << path << " holds a " << v << " store" << dendl;
    return -EEXIST;
  }
  int r = read_meta("fsid", &v);
  if (r == -ENOENT) {
    if (fsid_.is_zero()) fsid_.generate_random();
    if ((r = write_meta("fsid", stringify(fsid_))) < 0) return r;
  } else if (r < 0) {
    return r;
  } else if (!fsid_.parse(v.c_str())) {
    return -EINVAL;
  }
  uint64_t size = cct->_conf.get_val<Option::size_t>("nvstore_block_size");
  unsigned shards = std::max<uint64_t>(1, cct->_conf.get_val<uint64_t>("nvstore_shards"));
  if (shards > 1 && !cct->_conf.get_val<bool>("nvstore_experimental_shards")) {
    // Ceph's OSD puts other collections' changes in a PG's transactions
    // (SnapMapper's object is in the meta collection), so a transaction
    // can need two shards at once, which the store cannot commit together.
    derr << __func__ << " nvstore_shards > 1 is experimental: transactions that use the meta "
         << "collection and a PG on another shard (snapshots) stop the OSD. Run more OSDs per "
         << "device instead, or set nvstore_experimental_shards to test it" << dendl;
    return -EINVAL;
  }
  auto opts = store_options(cct);
  std::string bp = block_path();
  r = run_alone([&]() -> rt::Task<int> { co_return co_await Store::mkfs(bp, size, opts, shards); });
  if (r < 0) {
    derr << __func__ << " formatting " << bp << ": " << cpp_strerror(r) << dendl;
    return r;
  }
  if ((r = write_meta("type", "nvstore")) < 0) return r;
  return write_meta("mkfs_done", "yes");
}

bool NvStore::test_mount_in_use() {
  int fd = ::open(block_path().c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return false;
  struct flock fl{};
  fl.l_type = F_WRLCK;
  fl.l_whence = SEEK_SET;
  fl.l_start = 0;
  fl.l_len = 0;
  bool busy = ::fcntl(fd, F_OFD_GETLK, &fl) == 0 && fl.l_type != F_UNLCK;
  ::close(fd);
  return busy;
}

int NvStore::start_shards(unsigned n) {
  auto opts = store_options(cct);
  std::string bp = block_path();
  for (unsigned i = 0; i < n; ++i) {
    auto s = std::make_unique<Shard>();
    s->id = i;
    std::promise<std::string> started;  // "" or why the shard did not open
    auto ready = started.get_future();
    Shard* sp = s.get();
    s->thread = std::thread([this, sp, bp, opts, &started] {
      ceph_pthread_setname(("nvs_shard" + std::to_string(sp->id)).c_str());
      rt::Reactor reactor;
      reactor.keep_alive(true);
      sp->reactor = &reactor;
      rt::spawn_fn([&]() -> rt::Task<void> {
        std::string err;
        sp->store = co_await Store::open(bp, opts, &err, sp->id);
        if (!sp->store) {
          started.set_value(err.empty() ? "cannot open" : err);
          reactor.stop();
          reactor.keep_alive(false);
        } else {
          for (auto& note : sp->store->mount_notes()) derr << "start_shards shard " << sp->id << ": " << note << dendl;
          started.set_value("");
        }
      });
      reactor.run();
      sp->reactor = nullptr;
    });
    std::string err = ready.get();
    shards_.push_back(std::move(s));
    if (!err.empty()) {
      derr << __func__ << " shard " << i << ": " << err << dendl;
      stop_shards();
      return -EIO;
    }
  }
  return 0;
}

// Every second: each shard's share of osd_memory_target (what the rest of the
// OSD leaves of it), for its data cache and its index.
void NvStore::memory_loop() {
  nvosd::store::MemoryTarget memory;
  uint64_t held = 0;
  std::unique_lock l(memory_lock_);
  do {
    l.unlock();
    uint64_t now = 0;
    for (auto& s : shards_) {
      auto st = call_on(*s, [&] { return s->store->stats(); });
      now += st.cache_bytes + st.index_memory;
    }
    const uint64_t fixed = cct->_conf.get_val<Option::size_t>("nvstore_cache_size");
    const auto share = memory.update(cct->_conf.get_val<Option::size_t>("osd_memory_target"),
                                     cct->_conf.get_val<Option::size_t>("osd_memory_cache_min"), now,
                                     &held, shards_.size(), fixed ? int64_t(fixed) : -1);
    for (auto& s : shards_)
      call_on(*s, [&] {
        s->store->set_memory(share.data, share.index);
        return 0;
      });
    l.lock();
  } while (!memory_wake_.wait_for(l, std::chrono::seconds(1), [this] { return memory_stop_; }));
}

void NvStore::stop_shards() {
  if (memory_thread_.joinable()) {
    {
      std::lock_guard l(memory_lock_);
      memory_stop_ = true;
    }
    memory_wake_.notify_all();
    memory_thread_.join();
  }
  for (auto& s : shards_) {
    if (s->reactor && s->store) {
      call_on(*s, [&]() -> rt::Task<int> {
        co_await s->store->close();
        co_return 0;
      });
      s->store.reset();
      rt::Reactor* r = s->reactor;
      r->post([r] {
        r->keep_alive(false);
        r->stop();
      });
    }
    if (s->thread.joinable()) s->thread.join();
  }
  shards_.clear();
}

int NvStore::mount_readonly() {
  read_only_ = true;
  int r = mount();
  if (r < 0) read_only_ = false;
  return r;
}
int NvStore::umount_readonly() {
  int r = umount();
  read_only_ = false;
  return r;
}

int NvStore::mount() {
  dout(1) << __func__ << dendl;
  std::string v;
  int r = read_meta("type", &v);
  if (r < 0 || v != "nvstore") {
    derr << __func__ << " no nvstore at " << path << dendl;
    return r < 0 ? r : -EINVAL;
  }
  if ((r = read_meta("fsid", &v)) < 0) return r;
  if (!fsid_.parse(v.c_str())) return -EINVAL;
  unsigned n = 0;
  std::string err;
  if ((r = Store::shards(block_path(), &n, &err)) < 0) {
    derr << __func__ << " " << err << dendl;
    return r;
  }
  if ((r = start_shards(n)) < 0) return r;
  // Collections are found where they are.
  std::unique_lock l(coll_lock_);
  for (auto& s : shards_) {
    auto ls = call_on(*s, [&] { return s->store->list_collections(); });
    for (auto& c : ls) colls_[c] = ceph::make_ref<Collection>(cct, c, s.get());
  }
  l.unlock();
  if ((r = finish_move()) < 0) {
    stop_shards();
    return r;
  }
  finisher_.start();
  memory_stop_ = false;
  memory_thread_ = std::thread([this] {
    ceph_pthread_setname("nvs_memory");
    memory_loop();
  });
  mounted_ = true;
  return 0;
}

int NvStore::umount() {
  dout(1) << __func__ << dendl;
  if (!mounted_) return 0;
  finisher_.wait_for_empty();
  stop_shards();
  finisher_.stop();
  std::unique_lock l(coll_lock_);
  colls_.clear();
  mounted_ = false;
  return 0;
}

// Ceph runs these on an unmounted store (BlueStore mounts for them) and
// takes the number of errors left.
int NvStore::check(bool deep, bool repair) {
  bool was_mounted = mounted_;
  if (!was_mounted)
    if (int r = mount(); r < 0) return r;
  int64_t errors = 0;
  for (auto& s : shards_) {
    auto rep = call_on(*s, [&]() -> rt::Task<Store::FsckReport> {
      co_return co_await s->store->fsck(deep, repair);
    });
    dout(1) << __func__ << " shard " << s->id << ": " << rep.objects << " objects, " << rep.blocks
            << " data blocks, " << rep.bytes_read << " bytes read, " << rep.errors << " errors"
            << (repair ? ", " + stringify(rep.repaired) + " repaired" : std::string()) << dendl;
    for (auto& p : rep.problems) derr << __func__ << " shard " << s->id << ": " << p << dendl;
    errors += rep.errors - rep.repaired;
  }
  if (!was_mounted) umount();
  return int(std::min<int64_t>(errors, INT_MAX));
}
int NvStore::fsck(bool deep) { return check(deep, false); }
int NvStore::repair(bool deep) { return check(deep, true); }

int NvStore::get_devices(std::set<std::string>* ls) { return 0; }

void NvStore::collect_metadata(std::map<std::string, std::string>* pm) {
  (*pm)["nvstore_shards"] = stringify(shards_.size());
}

int NvStore::statfs(struct store_statfs_t* buf, osd_alert_list_t* alerts) {
  if (alerts) alerts->clear();
  buf->reset();
  // The fullest shard decides: a shard cannot use another's free space,
  // so the OSD is as full as its fullest shard (docs/NVSTORE.md), counting
  // its data and its index.
  double fullest = 0;
  uint64_t total = 0, used = 0;
  for (auto& s : shards_) {
    auto st = call_on(*s, [&] { return s->store->stats(); });
    total += st.data_bytes_total;
    used += st.data_bytes_used;
    fullest = std::max(fullest, st.used_ratio());
  }
  buf->total = total;
  buf->available = total - std::min<uint64_t>(total, uint64_t(fullest * total));
  buf->internally_reserved = 0;
  buf->allocated = used;
  buf->data_stored = used;
  return 0;
}

int NvStore::pool_statfs(uint64_t pool_id, struct store_statfs_t* buf, bool* per_pool_omap) {
  return -ENOTSUP;
}

// The OSD's admin command dump_objectstore_kv_stats. (Ceph calls no
// dump_perf_counters.)
void NvStore::get_db_statistics(ceph::Formatter* f) {
  f->open_object_section("nvstore");
  for (auto& s : shards_) {
    auto st = call_on(*s, [&] { return s->store->stats(); });
    f->open_object_section(("shard" + stringify(s->id)).c_str());
    f->dump_unsigned("objects", st.objects);
    f->dump_unsigned("data_bytes_used", st.data_bytes_used);
    f->dump_unsigned("index_bytes", st.index_bytes);
    f->dump_unsigned("index_memory", st.index_memory);
    f->dump_unsigned("index_changes", st.index_changes);
    f->dump_unsigned("index_misses", st.index_misses);
    f->dump_unsigned("memory_waits", st.memory_waits);
    f->dump_unsigned("cache_bytes", st.cache_bytes);
    f->dump_unsigned("cache_hits", st.cache_hits);
    f->dump_unsigned("cache_misses", st.cache_misses);
    f->dump_unsigned("log_used", st.log_used);
    f->dump_unsigned("checkpoints", st.checkpoints);
    f->close_section();
  }
  f->close_section();
}

// Collections

NvStore::Shard* NvStore::shard_of(const coll_t& cid) {
  // A new collection's shard: the meta collection on the first; a PG by
  // its pool and the low bits of its placement seed, so that PGs that
  // split from or merge into each other mostly share a shard (a split
  // child always takes its parent's: see queue_transactions).
  unsigned n = shards_.size();
  if (n == 1) return shards_[0].get();
  spg_t pg;
  if (!cid.is_pg(&pg)) return shards_[0].get();
  unsigned mask = 1;
  while (mask < n) mask <<= 1;
  uint64_t h = uint64_t(pg.pool()) * 0x9e3779b1u + (pg.ps() & (mask - 1));
  return shards_[h % n].get();
}

NvStore::Collection* NvStore::coll(CollectionHandle& c) { return static_cast<Collection*>(c.get()); }

ObjectStore::CollectionHandle NvStore::open_collection(const coll_t& cid) {
  std::shared_lock l(coll_lock_);
  auto it = colls_.find(cid);
  if (it == colls_.end()) return {};
  // A handle made by create_new_collection, for a collection that its
  // transaction has not created (yet): not there.
  Shard* sh = it->second->shard;
  if (!call_on(*sh, [&] { return sh->store->collection_exists(cid); })) return {};
  return it->second;
}

ObjectStore::CollectionHandle NvStore::create_new_collection(const coll_t& cid) {
  std::unique_lock l(coll_lock_);
  auto& c = colls_[cid];
  if (!c) c = ceph::make_ref<Collection>(cct, cid, shard_of(cid));
  return c;
}

void NvStore::set_collection_commit_queue(const coll_t& cid, ContextQueue* q) {
  std::shared_lock l(coll_lock_);
  if (auto it = colls_.find(cid); it != colls_.end()) it->second->commit_queue = q;
}

int NvStore::list_collections(std::vector<coll_t>& ls) {
  ls.clear();
  for (auto& s : shards_) {
    auto v = call_on(*s, [&] { return s->store->list_collections(); });
    ls.insert(ls.end(), v.begin(), v.end());
  }
  std::sort(ls.begin(), ls.end());
  return 0;
}

bool NvStore::collection_exists(const coll_t& c) {
  std::shared_lock l(coll_lock_);
  auto it = colls_.find(c);
  if (it == colls_.end()) return false;
  Shard& s = *it->second->shard;
  return in_index(s, [&] { return s.store->collection_exists(c); });
}

int NvStore::collection_empty(CollectionHandle& ch, bool* empty) {
  std::vector<ghobject_t> ls;
  ghobject_t next;
  int r = collection_list(ch, ghobject_t(), ghobject_t::get_max(), 1, &ls, &next);
  if (r < 0) return r;
  *empty = ls.empty();
  return 0;
}

int NvStore::collection_bits(CollectionHandle& ch) {
  Collection* c = coll(ch);
  Shard& s = *c->shard;
  return in_index(s, [&] { return s.store->collection_bits(c->cid); });
}

int NvStore::collection_list(CollectionHandle& ch, const ghobject_t& start, const ghobject_t& end,
                             int max, std::vector<ghobject_t>* ls, ghobject_t* next) {
  Collection* c = coll(ch);
  Shard& s = *c->shard;
  ghobject_t n;
  std::vector<ghobject_t> found;  // what *ls holds already counts to max
  int r = in_index(s, [&] {
    found = *ls;
    return s.store->collection_list(c->cid, start, end, max < 0 ? 0 : max, &found, &n);
  });
  *ls = std::move(found);
  if (next) *next = n;
  return r;
}

// Objects

// The OSD's admin commands injectdataerr and injectmdataerr: reads of the
// object's data, or of its size and attrs, fail until it is removed. As in
// BlueStore, only with bluestore_debug_inject_read_err set. (They do not say
// which collection the object is in: every shard is told.)
void NvStore::inject_data_error(const ghobject_t& oid) {
  if (!cct->_conf->bluestore_debug_inject_read_err) return;
  for (auto& s : shards_)
    call_on(*s, [&] {
      s->store->inject_data_error(oid, nvosd::store::Store::ReadFault::kError);
      return 0;
    });
}
void NvStore::inject_mdata_error(const ghobject_t& oid) {
  if (!cct->_conf->bluestore_debug_inject_read_err) return;
  for (auto& s : shards_)
    call_on(*s, [&] {
      s->store->inject_mdata_error(oid);
      return 0;
    });
}

bool NvStore::exists(CollectionHandle& ch, const ghobject_t& oid) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] { return s.store->lookup(oid) != nullptr; });
}

int NvStore::stat(CollectionHandle& ch, const ghobject_t& oid, struct stat* st, bool allow_eio) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] {
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (s.store->has_mdata_error(oid)) return -EIO;
    memset(st, 0, sizeof(*st));
    st->st_size = on->size;
    st->st_blksize = 4096;
    uint64_t bytes = 0;
    for (auto& [off, e] : on->extents) bytes += e.len;
    st->st_blocks = (bytes + 4095) / 4096 * 8;
    st->st_nlink = 1;
    return 0;
  });
}

int NvStore::read(CollectionHandle& ch, const ghobject_t& oid, uint64_t offset, size_t len,
                  ceph::buffer::list& bl, uint32_t op_flags) {
  Shard& s = *coll(ch)->shard;
  bl.clear();
  // Data all in the cache: read here, with no handoff; else on the shard.
  int cached = in_index(s, [&] {
    bl.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (offset >= on->size) return 0;
    uint64_t n = len == 0 ? on->size - offset : std::min<uint64_t>(len, on->size - offset);
    return s.store->read_cached(oid, offset, n, &bl) ? int(bl.length()) : -EAGAIN;
  });
  if (cached != -EAGAIN) return cached;
  return call_on(s, [&]() -> rt::Task<int> {
    co_await s.store->warm(oid);
    auto on = s.store->lookup(oid);
    if (!on) co_return -ENOENT;
    if (offset >= on->size) co_return 0;
    uint64_t n = len == 0 ? on->size - offset : std::min<uint64_t>(len, on->size - offset);
    int r = co_await s.store->read(oid, offset, n, &bl);
    co_return r < 0 ? r : int(bl.length());
  });
}

int NvStore::fiemap(CollectionHandle& ch, const ghobject_t& oid, uint64_t offset, size_t len,
                    std::map<uint64_t, uint64_t>& destmap) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] {
    destmap.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (offset >= on->size) return 0;
    uint64_t end = len == 0 ? on->size : std::min<uint64_t>(on->size, offset + len);
    for (auto& [o, e] : on->extents) {
      uint64_t a = std::max(o, offset), b = std::min(o + e.len, end);
      if (a >= b) continue;
      if (!destmap.empty()) {
        auto& [lo, l] = *destmap.rbegin();
        if (lo + l == a) {
          l += b - a;
          continue;
        }
      }
      destmap[a] = b - a;
    }
    return 0;
  });
}

int NvStore::fiemap(CollectionHandle& ch, const ghobject_t& oid, uint64_t offset, size_t len,
                    ceph::buffer::list& bl) {
  std::map<uint64_t, uint64_t> m;
  int r = fiemap(ch, oid, offset, len, m);
  if (r >= 0) encode(m, bl);
  return r;
}

int NvStore::dump_onode(CollectionHandle& ch, const ghobject_t& oid,
                        const std::string& section_name, ceph::Formatter* f) {
  Shard& s = *coll(ch)->shard;
  struct {
    uint64_t size = 0, extents = 0, attrs = 0;
  } d;
  int r = in_index(s, [&] {
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    d = {on->size, on->extents.size(), on->xattrs.size()};
    return 0;
  });
  if (r < 0) return r;
  uint64_t keys = 0;
  r = omap_iterate(ch, oid, omap_iter_seek_t::min_lower_bound(),
                   [&](std::string_view, std::string_view) {
                     ++keys;
                     return omap_iter_ret_t::NEXT;
                   });
  if (r < 0) return r;
  f->open_object_section(section_name.c_str());
  f->dump_object("oid", oid);
  f->dump_unsigned("size", d.size);
  f->dump_unsigned("extents", d.extents);
  f->dump_unsigned("attrs", d.attrs);
  f->dump_unsigned("omap_keys", keys);
  f->close_section();
  return 0;
}

int NvStore::getattr(CollectionHandle& ch, const ghobject_t& oid, const char* name,
                     ceph::buffer::ptr& value) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] {
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (s.store->has_mdata_error(oid)) return -EIO;
    auto it = on->xattrs.find(std::string_view(name));
    if (it == on->xattrs.end()) return -ENODATA;
    ceph::bufferlist b = it->second;  // a copy: c_str() may rebuild it
    value = ceph::buffer::copy(b.c_str(), b.length());
    return 0;
  });
}

int NvStore::getattrs(CollectionHandle& ch, const ghobject_t& oid,
                      std::map<std::string, ceph::buffer::ptr, std::less<>>& aset) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] {
    aset.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (s.store->has_mdata_error(oid)) return -EIO;
    for (auto& [k, v] : on->xattrs) {
      ceph::bufferlist b = v;  // a copy: c_str() may rebuild it
      aset[k] = ceph::buffer::copy(b.c_str(), b.length());
    }
    return 0;
  });
}

// Omap: values are copied out under the index lock.

static ceph::bufferlist copy_of(const ceph::bufferlist& b) {
  ceph::bufferlist out;
  if (b.length()) {
    ceph::bufferlist t = b;
    out.append(t.c_str(), t.length());
  }
  return out;
}

int NvStore::omap_get(CollectionHandle& ch, const ghobject_t& oid, ceph::buffer::list* header,
                      std::map<std::string, ceph::buffer::list>* out) {
  Shard& s = *coll(ch)->shard;
  std::map<std::string, ceph::bufferlist> all;
  int r = in_index(s, [&] {
    all.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    if (header) *header = copy_of(on->omap_header);
    all = s.store->omap_all(*on);
    return 0;
  });
  for (auto& [k, v] : all) (*out)[k] = std::move(v);
  return r;
}

int NvStore::omap_get_header(CollectionHandle& ch, const ghobject_t& oid,
                             ceph::buffer::list* header, bool allow_eio) {
  Shard& s = *coll(ch)->shard;
  return in_index(s, [&] {
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    *header = copy_of(on->omap_header);
    return 0;
  });
}

int NvStore::omap_get_values(CollectionHandle& ch, const ghobject_t& oid,
                             const std::set<std::string>& keys,
                             std::map<std::string, ceph::buffer::list>* out) {
  Shard& s = *coll(ch)->shard;
  std::map<std::string, ceph::bufferlist> found;
  int r = in_index(s, [&] {
    found.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    ceph::bufferlist v;
    for (auto& k : keys) {
      v.clear();
      if (s.store->omap_get(*on, k, &v)) found[k] = v;
    }
    return 0;
  });
  for (auto& [k, v] : found) (*out)[k] = std::move(v);
  return r;
}

int NvStore::omap_check_keys(CollectionHandle& ch, const ghobject_t& oid,
                             const std::set<std::string>& keys, std::set<std::string>* out) {
  Shard& s = *coll(ch)->shard;
  std::set<std::string> found;
  int r = in_index(s, [&] {
    found.clear();
    auto on = s.store->lookup(oid);
    if (!on) return -ENOENT;
    ceph::bufferlist v;
    for (auto& k : keys)
      if (s.store->omap_get(*on, k, &v)) found.insert(k);
    return 0;
  });
  out->insert(found.begin(), found.end());
  return r;
}

int NvStore::omap_iterate(CollectionHandle& ch, const ghobject_t& oid, omap_iter_seek_t start_from,
                          std::function<omap_iter_ret_t(std::string_view, std::string_view)> visitor) {
  // Copied in batches; the visitor runs without the index lock (it may call
  // back into the store).
  Shard& s = *coll(ch)->shard;
  std::string from = start_from.seek_position;
  bool upper = start_from.seek_type == omap_iter_seek_t::UPPER_BOUND;
  constexpr size_t kBatch = 256, kBatchBytes = 256 << 10;
  while (true) {
    std::vector<std::pair<std::string, std::string>> batch;
    int r = in_index(s, [&] {
      batch.clear();
      auto on = s.store->lookup(oid);
      if (!on) return -ENOENT;
      size_t bytes = 0;
      s.store->omap_scan(*on, from, upper, [&](std::string_view k, std::string_view v) {
        batch.emplace_back(k, v);
        bytes += k.size() + v.size();
        return batch.size() < kBatch && bytes < kBatchBytes;
      });
      return 0;
    });
    if (r < 0) return r;
    if (batch.empty()) return 0;
    for (auto& [k, v] : batch)
      if (visitor(k, v) == omap_iter_ret_t::STOP) return 0;
    from = std::move(batch.back().first);
    upper = true;
  }
}

// Shards

void NvStore::place_collections(Shard* target, std::vector<Transaction>& tls) {
  std::set<coll_t> created, named;
  for (auto& t : tls)
    for (auto i = t.begin(); i.have_op();) {
      auto* o = i.decode_op();
      if (o->op == Transaction::OP_NOP) continue;
      named.insert(i.get_cid(o->cid));
      if (o->op == Transaction::OP_MKCOLL) created.insert(i.get_cid(o->cid));
      if (o->op == Transaction::OP_SPLIT_COLLECTION2 || o->op == Transaction::OP_MERGE_COLLECTION ||
          o->op == Transaction::OP_COLL_MOVE_RENAME)
        named.insert(i.get_cid(o->dest_cid));
    }
  std::lock_guard ml(move_lock_);  // one move at a time; others see its result
  for (auto& cid : named) {
    std::unique_lock l(coll_lock_);
    auto& c = colls_[cid];
    if (!c) c = ceph::make_ref<Collection>(cct, cid, target);
    Shard* at = c->shard;
    if (at == target) continue;
    if (created.count(cid) &&
        !call_on(*at, [&] { return at->store->collection_exists(cid); })) {
      c->shard = target;  // a new collection: no objects to move
      continue;
    }
    if (cid.is_meta()) {
      // The meta collection is shared by all PGs: it cannot follow them.
      derr << __func__ << " a transaction on shard " << target->id
           << " uses the meta collection, on shard " << at->id << dendl;
      ceph_abort_msg("nvstore: a transaction spans shards (meta collection); use nvstore_shards = 1");
    }
    l.unlock();
    if (int r = move_collection(cid, at, target); r < 0) {
      derr << __func__ << " moving " << cid << " from shard " << at->id << " to " << target->id
           << ": " << cpp_strerror(r) << dendl;
      ceph_abort_msg("nvstore: cannot move a collection between shards");
    }
  }
}

// The objects of a collection, as Ceph lists them.
static std::vector<ghobject_t> list_all(NvStore::Shard& s, const coll_t& cid) {
  std::vector<ghobject_t> all;
  ghobject_t start, next;
  while (true) {
    std::vector<ghobject_t> ls;
    int r = in_index(s, [&] {
      ls.clear();
      return s.store->collection_list(cid, start, ghobject_t::get_max(), 4096, &ls, &next);
    });
    if (r < 0) break;
    all.insert(all.end(), ls.begin(), ls.end());
    if (next.is_max()) break;
    start = next;
  }
  return all;
}

int NvStore::move_collection(const coll_t& cid, Shard* from, Shard* to) {
  dout(1) << __func__ << " " << cid << " shard " << from->id << " -> " << to->id << dendl;
  // The note says what to finish after a crash: the copy on `to` is one
  // transaction, so if the collection is there, the copy is whole.
  if (int r = write_meta("nvstore_move", stringify(cid) + " " + stringify(from->id) + " " +
                                             stringify(to->id));
      r < 0)
    return r;
  int bits = call_on(*from, [&] { return from->store->collection_bits(cid); });
  if (bits < 0) return bits;
  auto objs = list_all(*from, cid);
  Txn copy;
  copy.create_collection(cid, bits);
  for (auto& o : objs) {
    // The object's state, copied on its shard's thread.
    struct State {
      uint64_t size = 0, version = 0;
      std::vector<std::pair<uint64_t, uint64_t>> ranges;
      std::map<std::string, ceph::bufferlist> xattrs, omap;
      ceph::bufferlist header;
    };
    State st = in_index(*from, [&] {
      State x;
      auto on = from->store->lookup(o);
      if (!on) return x;
      x.size = on->size;
      x.version = on->version;
      for (auto& [off, e] : on->extents) x.ranges.emplace_back(off, e.len);
      for (auto& [k, v] : on->xattrs) x.xattrs[k] = copy_of(v);
      x.omap = from->store->omap_all(*on);
      x.header = copy_of(on->omap_header);
      return x;
    });
    copy.touch(o);
    for (auto& [off, len] : st.ranges) {
      ceph::bufferlist bl;
      int r = call_on(*from, [&]() -> rt::Task<int> { co_return co_await from->store->read(o, off, len, &bl); });
      if (r < 0) return r;
      copy.write(o, off, std::move(bl));
    }
    copy.truncate(o, st.size);
    if (st.version) copy.set_version(o, st.version);
    for (auto& [k, v] : st.xattrs) copy.setattr(o, k, v);
    if (!st.omap.empty()) copy.omap_setkeys(o, std::move(st.omap));
    if (st.header.length()) copy.omap_setheader(o, std::move(st.header));
  }
  int r = call_on(*to, [&]() -> rt::Task<int> { co_return co_await to->store->commit(std::move(copy)); });
  if (r < 0) return r;
  {
    std::unique_lock l(coll_lock_);
    colls_[cid]->shard = to;
  }
  Txn drop;
  for (auto& o : objs) drop.remove(o);
  drop.remove_collection(cid);
  r = call_on(*from, [&]() -> rt::Task<int> { co_return co_await from->store->commit(std::move(drop)); });
  if (r < 0) return r;
  return ::unlinkat(AT_FDCWD, (path + "/nvstore_move").c_str(), 0) < 0 ? -errno : 0;
}

int NvStore::finish_move() {
  std::string v;
  if (read_meta("nvstore_move", &v) < 0) return 0;
  std::istringstream is(v);
  std::string c;
  unsigned from = 0, to = 0;
  is >> c >> from >> to;
  coll_t cid;
  if (!cid.parse(c) || from >= shards_.size() || to >= shards_.size()) {
    derr << __func__ << " bad nvstore_move note: " << v << dendl;
    return -EINVAL;
  }
  Shard* f = shards_[from].get();
  Shard* t = shards_[to].get();
  bool copied = call_on(*t, [&] { return t->store->collection_exists(cid); });
  bool left = call_on(*f, [&] { return f->store->collection_exists(cid); });
  dout(1) << __func__ << " " << cid << " copied " << copied << " left " << left << dendl;
  if (copied && left) {  // finish: the copy is whole, drop the original
    auto objs = list_all(*f, cid);
    Txn drop;
    for (auto& o : objs) drop.remove(o);
    drop.remove_collection(cid);
    int r = call_on(*f, [&]() -> rt::Task<int> { co_return co_await f->store->commit(std::move(drop)); });
    if (r < 0) return r;
    std::unique_lock l(coll_lock_);
    colls_[cid] = ceph::make_ref<Collection>(cct, cid, t);
  }
  return ::unlinkat(AT_FDCWD, (path + "/nvstore_move").c_str(), 0) < 0 ? -errno : 0;
}

// Transactions

int NvStore::queue_transactions(CollectionHandle& ch, std::vector<Transaction>& tls,
                                 TrackedOpRef op, ThreadPool::TPHandle* handle) {
  if (read_only_) return -EROFS;
  Collection* c = coll(ch);
  Shard& s = *c->shard;
  auto txn = std::make_shared<Txn>();
  if (shards_.size() > 1) place_collections(&s, tls);
  for (auto& t : tls) {
    std::string err;
    if (int r = nvosd::store::from_ceph(t, txn.get(), &err); r < 0) {
      derr << __func__ << " " << err << dendl;
      ceph_abort_msg("nvstore: unsupported transaction");
    }
  }
  Context *on_apply = nullptr, *on_commit = nullptr, *on_apply_sync = nullptr;
  Transaction::collect_contexts(tls, &on_apply, &on_commit, &on_apply_sync);

  uint64_t seq;
  {
    std::lock_guard l(c->lock);
    seq = ++c->queued;
  }
  // The caller waits until the transaction is in the index (what Ceph
  // calls applied: reads see it), not until it is durable.
  struct Wait {
    std::mutex m;
    std::condition_variable cv;
    bool done = false;
    int r = 0;
  };
  auto w = std::make_shared<Wait>();
  auto signal = [w](int r) {
    std::lock_guard l(w->m);
    w->done = true;
    w->r = r;
    w->cv.notify_all();
  };
  txn->on_applied = [signal] { signal(0); };
  auto tracked = std::make_shared<nvosd::TrackedCommit>(*cct, std::move(op));
  txn->track = tracked->track();
  ceph::ref_t<Collection> cref(c);
  s.reactor->post([this, &s, txn = std::move(txn), cref, seq, on_commit, signal, tracked]() mutable {
    rt::spawn_fn([this, &s, txn = std::move(txn), cref, seq, on_commit, signal,
                  tracked]() mutable -> rt::Task<void> {
      bool applied_before = false;
      auto applied = std::move(txn->on_applied);
      txn->on_applied = [&] {
        applied_before = true;
        tracked->applied();  // (first: the caller goes on then)
        applied();
      };
      int r = co_await s.store->commit(std::move(*txn));
      if (r < 0) {
        tracked->failed();
        if (!applied_before) {
          signal(r);  // the caller aborts or throws
          co_return;
        }
        derr << "nvstore: commit failed after it was applied: " << cpp_strerror(r) << dendl;
        ceph_abort_msg("nvstore: I/O error");
      }
      tracked->durable();
      std::multimap<uint64_t, Context*> ready;
      {
        std::lock_guard l(cref->lock);
        cref->committed = seq;
        auto end = cref->commit_waiters.upper_bound(seq);
        ready.insert(cref->commit_waiters.begin(), end);
        cref->commit_waiters.erase(cref->commit_waiters.begin(), end);
      }
      if (on_commit) {
        if (cref->commit_queue) {
          std::list<Context*> ls{on_commit};
          cref->commit_queue->queue(ls);
        } else {
          finisher_.queue(on_commit);
        }
      }
      for (auto& [n, ctx] : ready) finisher_.queue(ctx);
    });
  });
  std::unique_lock l(w->m);
  w->cv.wait(l, [&] { return w->done; });
  if (w->r < 0) {
    derr << __func__ << " transaction failed: " << cpp_strerror(w->r) << dendl;
    for (auto& t : tls) {
      JSONFormatter f(true);
      f.open_object_section("transaction");
      t.dump(&f);
      f.close_section();
      std::ostringstream os;
      f.flush(os);
      derr << os.str() << dendl;
    }
    {
      std::lock_guard cl(c->lock);
      c->committed = std::max(c->committed, seq);
    }
    delete on_apply;
    delete on_apply_sync;
    delete on_commit;
    if (cct->_conf.get_val<bool>("objectstore_debug_throw_on_failed_txc")) throw w->r;
    ceph_abort_msg("nvstore: transaction failed");
  }
  if (on_apply_sync) on_apply_sync->complete(0);
  if (on_apply) finisher_.queue(on_apply);
  return 0;
}

// Ceph's ObjectStore::create() calls this for "nvstore".
std::unique_ptr<ObjectStore> nvstore_create(CephContext* cct, const std::string& path) {
  return std::make_unique<NvStore>(cct, path);
}
