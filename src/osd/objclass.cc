// The object-class host and the cls_* API that Ceph's class plugins call.
// Semantics follow Ceph's src/osd/objclass.cc and src/objclass/class_api.cc
// (LGPL), on our OpCtx instead of PrimaryLogPG's op context.
#include "osd/objclass.h"

#include <dlfcn.h>
#include <sys/random.h>
#include <unistd.h>

#include <cstdarg>
#include <cstring>
#include <iostream>
#include <sstream>

#include "common/armor.h"
#include "common/debug.h"
#include "objclass/objclass.h"
#include "osd/op_ctx.h"
#include "osd/osd_types.h"

#define dout_subsys ceph_subsys_objclass
#undef dout_prefix
#define dout_prefix *_dout << "nvosd cls: "

namespace nvosd::osd {

ClassHost* g_class_host = nullptr;

namespace {
std::set<std::string> class_list(const std::string& conf) {
  std::istringstream ss(conf);
  std::set<std::string> l;
  for (std::string w; ss >> w;) l.insert(w);
  return l;
}
bool in_list(const std::set<std::string>& l, const std::string& name) {
  return l.contains(name) || l.contains("*");
}
}  // namespace

ClassHost::ClassHost(CephContext* cct, std::vector<std::string> dirs, ClsEnv env)
    : env(std::move(env)), cct(cct), dirs_(std::move(dirs)) {
  g_class_host = this;
}

ClassHost::~ClassHost() {
  // Plugins stay loaded until exit (their static state may be in use).
  if (g_class_host == this) g_class_host = nullptr;
}

ClassHost::Class* ClassHost::load(const std::string& name) {
  if (auto it = classes_.find(name); it != classes_.end()) return it->second.get();
  for (char ch : name) {  // a class name is a file name: no paths
    if (!isalnum(static_cast<unsigned char>(ch)) && ch != '_') {
      classes_[name] = nullptr;
      return nullptr;
    }
  }
  std::string why, broken;
  for (auto& dir : dirs_) {
    const std::string path = dir + "/libcls_" + name + ".so";
    if (Class* c = load_from(name, path, &why)) {
      if (!broken.empty()) lderr(cct) << "class " << name << " is taken from " << path << ", not from" << broken << ": " << why << dendl;
      return c;
    }
    if (::access(path.c_str(), F_OK) == 0) broken += " " + path;
  }
  lderr(cct) << "cannot load class " << name << ": " << why << dendl;
  classes_[name] = nullptr;
  return nullptr;
}

// Null: not that one. *why gets the reason.
ClassHost::Class* ClassHost::load_from(const std::string& name, const std::string& path, std::string* why) {
  auto no = [&](const std::string& what) {
    if (!why->empty()) *why += "; ";
    *why += what;
    return nullptr;
  };
  void* h = dlopen(path.c_str(), RTLD_NOW);
  if (!h) return no(dlerror());
  auto init = reinterpret_cast<void (*)()>(dlsym(h, "__cls_init"));
  if (!init) {
    dlclose(h);
    return no(path + " has no __cls_init");
  }
  auto cls = std::make_unique<Class>();
  cls->name = name;
  cls->handle = h;
  registering = cls.get();
  init();  // calls cls_register and cls_register_cxx_method
  registering = nullptr;
  ldout(cct, 1) << "loaded class " << name << " (" << cls->methods.size() << " methods)" << dendl;
  return (classes_[name] = std::move(cls)).get();
}

int ClassHost::method_flags(const std::string& cls, const std::string& method, bool* allowed) {
  Class* c;
  {
    std::lock_guard l(lock_);
    if (!lists_read_) {
      load_list_ = class_list(cct->_conf->osd_class_load_list);
      default_list_ = class_list(cct->_conf->osd_class_default_list);
      lists_read_ = true;
    }
    *allowed = in_list(default_list_, cls);
    if (!in_list(load_list_, cls)) return -EPERM;
    c = load(cls);
  }
  if (!c) return -EOPNOTSUPP;
  auto it = c->methods.find(method);
  return it == c->methods.end() || !it->second.cxx ? -EOPNOTSUPP : it->second.flags;
}

int ClassHost::call(OpCtx& ctx, const std::string& cls, const std::string& method,
                    ceph::bufferlist& in, ceph::bufferlist* out, bool* is_write) {
  Class* c;
  {
    std::lock_guard l(lock_);
    c = load(cls);
  }
  if (!c) return -EOPNOTSUPP;
  auto it = c->methods.find(method);
  if (it == c->methods.end() || !it->second.cxx) return -EOPNOTSUPP;
  *is_write = it->second.flags & CLS_METHOD_WR;
  return it->second.cxx(&ctx, &in, out);
}

}  // namespace nvosd::osd

using nvosd::osd::g_class_host;
using nvosd::osd::OpCtx;

namespace {
OpCtx& ctx_of(cls_method_context_t h) { return *static_cast<OpCtx*>(h); }
// In ceph-osd each of the calls below is an op of its own, and counts if it did not fail
// (cls_current_subop_num()). r: its result.
int counted(OpCtx& c, int r) {
  if (r >= 0) ++c.subops;
  return r;
}
}  // namespace

// ---- registration
void* cls_alloc(size_t size) { return malloc(size); }
void cls_free(void* p) { free(p); }

int cls_register(const char* name, cls_handle_t* handle) {
  if (!g_class_host || !g_class_host->registering) return 0;
  g_class_host->registering->name = name;
  *handle = g_class_host->registering;
  return 1;
}
int cls_unregister(cls_handle_t) { return 1; }

int cls_register_method(cls_handle_t, const char*, int, cls_method_call_t, cls_method_handle_t*) {
  return 0;  // C-style methods: no class we load uses them
}

int detail::cls_register_cxx_method_impl(cls_handle_t hclass, const char* method, int flags,
                                         cls_method_cxx_call_t class_call,
                                         cls_method_handle_t* handle) {
  auto* cls = static_cast<nvosd::osd::ClassHost::Class*>(hclass);
  auto& m = cls->methods[method];
  m.name = method;
  m.flags = flags;
  m.cxx = class_call;
  if (handle) *handle = &m;
  return 1;
}
int cls_unregister_method(cls_method_handle_t) { return 1; }

int cls_register_cxx_filter(cls_handle_t, const std::string&, cls_cxx_filter_factory_t,
                            cls_filter_handle_t* handle) {
  if (handle) *handle = nullptr;
  return 1;  // PGLS filters: not supported, accepted so classes load
}
void cls_unregister_filter(cls_filter_handle_t) {}

int cls_log(int level, const char* format, ...) {
  if (!g_class_host) return 0;
  CephContext* cct = g_class_host->cct;
  if (!cct->_conf->subsys.should_gather(ceph_subsys_objclass, level)) return 0;
  char buf[8192];
  va_list ap;
  va_start(ap, format);
  int n = vsnprintf(buf, sizeof buf, format, ap);
  va_end(ap);
  ldout(cct, ceph::dout::need_dynamic(level)) << buf << dendl;
  return n;
}

// ---- the object
int cls_get_request_origin(cls_method_context_t h, entity_inst_t* origin) {
  OpCtx& c = ctx_of(h);
  origin->name = c.m.get_source();
  origin->addr = c.conn ? c.conn->peer_ident_addr() : entity_addr_t();
  return 0;
}

int cls_cxx_create(cls_method_context_t h, bool exclusive) {
  OpCtx& c = ctx_of(h);
  return counted(c, c.create(exclusive));
}

int cls_cxx_remove(cls_method_context_t h) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  c.remove();
  return counted(c, 0);
}

int cls_cxx_stat2(cls_method_context_t h, uint64_t* size, ceph::real_time* mtime) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  if (size) *size = c.size;
  if (mtime) *mtime = c.mtime().to_real_time();
  return counted(c, 0);
}

int cls_cxx_stat(cls_method_context_t h, uint64_t* size, time_t* mtime) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  if (size) *size = c.size;
  if (mtime) *mtime = c.mtime().sec();
  return counted(c, 0);
}

int cls_cxx_read2(cls_method_context_t h, int ofs, int len, ceph::bufferlist* outbl, uint32_t) {
  OpCtx& c = ctx_of(h);
  outbl->clear();
  int r = c.read_now(ofs, len ? uint64_t(len) : UINT64_MAX, outbl);
  return counted(c, r < 0 ? r : int(outbl->length()));
}
int cls_cxx_read(cls_method_context_t h, int ofs, int len, ceph::bufferlist* outbl) {
  return cls_cxx_read2(h, ofs, len, outbl, 0);
}

int cls_read(cls_method_context_t h, int ofs, int len, char** outdata, int* outdatalen) {
  ceph::bufferlist bl;
  int r = cls_cxx_read(h, ofs, len, &bl);
  if (r < 0) return r;
  *outdata = static_cast<char*>(malloc(bl.length()));
  bl.begin().copy(bl.length(), *outdata);
  *outdatalen = bl.length();
  return r;
}

int cls_cxx_write2(cls_method_context_t h, int ofs, int len, ceph::bufferlist* inbl, uint32_t) {
  if (inbl->length() < unsigned(len)) return -EINVAL;
  ceph::bufferlist d;
  d.substr_of(*inbl, 0, len);
  OpCtx& c = ctx_of(h);
  return counted(c, c.write(ofs, std::move(d)));
}
int cls_cxx_write(cls_method_context_t h, int ofs, int len, ceph::bufferlist* inbl) {
  return cls_cxx_write2(h, ofs, len, inbl, 0);
}

int cls_cxx_write_full(cls_method_context_t h, ceph::bufferlist* inbl) {
  OpCtx& c = ctx_of(h);
  return counted(c, c.write_full(*inbl));
}

int cls_cxx_replace(cls_method_context_t h, int ofs, int len, ceph::bufferlist* inbl) {
  OpCtx& c = ctx_of(h);
  c.touch();
  counted(c, c.truncate(0));
  return cls_cxx_write(h, ofs, len, inbl);
}

int cls_cxx_truncate(cls_method_context_t h, int ofs) {
  OpCtx& c = ctx_of(h);
  c.touch();
  return counted(c, c.truncate(ofs));
}

int cls_cxx_write_zero(cls_method_context_t h, int ofs, int len) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  return counted(c, c.zero(ofs, len));
}

int cls_cxx_getxattr(cls_method_context_t h, const char* name, ceph::bufferlist* outbl) {
  OpCtx& c = ctx_of(h);
  if (int r = c.read_attr(nvosd::osd::user_attr(name), outbl); r < 0) return r;
  return counted(c, outbl->length());
}

int cls_getxattr(cls_method_context_t h, const char* name, char** outdata, int* outdatalen) {
  ceph::bufferlist bl;
  int r = cls_cxx_getxattr(h, name, &bl);
  if (r < 0) return r;
  *outdata = static_cast<char*>(malloc(bl.length()));
  bl.begin().copy(bl.length(), *outdata);
  *outdatalen = bl.length();
  return r;
}

int cls_cxx_getxattrs(cls_method_context_t h, std::map<std::string, ceph::bufferlist>* attrset) {
  OpCtx& c = ctx_of(h);
  return counted(c, c.read_attrs(attrset));
}

int cls_cxx_setxattr(cls_method_context_t h, const char* name, ceph::bufferlist* inbl) {
  OpCtx& c = ctx_of(h);
  return counted(c, c.setattr(nvosd::osd::user_attr(name), *inbl));
}

int cls_setxattr(cls_method_context_t h, const char* name, const char* value, int val_len) {
  ceph::bufferlist bl;
  bl.append(value, val_len);
  return cls_cxx_setxattr(h, name, &bl);
}

int cls_cxx_snap_revert(cls_method_context_t, snapid_t) { return -EOPNOTSUPP; }

// ---- omap
int cls_cxx_map_get_all_vals(cls_method_context_t h, std::map<std::string, ceph::bufferlist>* vals,
                             bool* more) {
  OpCtx& c = ctx_of(h);
  bool m;
  c.omap_range("", "", UINT64_MAX, vals, nullptr, &m);
  if (more) *more = m;
  return counted(c, vals->size());
}

int cls_cxx_map_get_keys(cls_method_context_t h, const std::string& start_obj,
                         uint64_t max_to_get, std::set<std::string>* keys, bool* more) {
  OpCtx& c = ctx_of(h);
  keys->clear();
  c.omap_range(start_obj, "", max_to_get, nullptr, keys, more);
  return counted(c, keys->size());
}

int cls_cxx_map_get_vals(cls_method_context_t h, const std::string& start_obj,
                         const std::string& filter_prefix, uint64_t max_to_get,
                         std::map<std::string, ceph::bufferlist>* vals, bool* more) {
  OpCtx& c = ctx_of(h);
  vals->clear();
  c.omap_range(start_obj, filter_prefix, max_to_get, vals, nullptr, more);
  return counted(c, vals->size());
}

int cls_cxx_map_read_header(cls_method_context_t h, ceph::bufferlist* outbl) {
  OpCtx& c = ctx_of(h);
  *outbl = c.omap_header();
  return counted(c, 0);
}

int cls_cxx_map_get_val(cls_method_context_t h, const std::string& key, ceph::bufferlist* outbl) {
  OpCtx& c = ctx_of(h);
  ceph::bufferlist v;
  counted(c, 0);  // (in ceph-osd the op does not fail without the key)
  if (!c.omap_get(key, &v)) return -ENOENT;
  *outbl = std::move(v);
  return 0;
}

int cls_cxx_map_get_vals_by_keys(cls_method_context_t h, const std::set<std::string>& keys,
                                 std::map<std::string, ceph::bufferlist>* map) {
  OpCtx& c = ctx_of(h);
  ceph::bufferlist v;
  for (auto& k : keys)
    if (c.omap_get(k, &v)) (*map)[k] = v;
  return counted(c, 0);
}

int cls_cxx_map_set_val(cls_method_context_t h, const std::string& key, ceph::bufferlist* inbl) {
  OpCtx& c = ctx_of(h);
  c.omap_set({{key, *inbl}});
  return counted(c, 0);
}

int cls_cxx_map_set_vals(cls_method_context_t h,
                         const std::map<std::string, ceph::bufferlist>* map) {
  OpCtx& c = ctx_of(h);
  c.omap_set(*map);
  return counted(c, 0);
}

int cls_cxx_map_clear(cls_method_context_t h) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  c.omap_clear();
  return counted(c, 0);
}

int cls_cxx_map_write_header(cls_method_context_t h, ceph::bufferlist* inbl) {
  OpCtx& c = ctx_of(h);
  c.omap_set_header(*inbl);
  return counted(c, 0);
}

int cls_cxx_map_remove_range(cls_method_context_t h, const std::string& key_begin,
                             const std::string& key_end) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  c.omap_rm_range(key_begin, key_end);
  return counted(c, 0);
}

int cls_cxx_map_remove_key(cls_method_context_t h, const std::string& key) {
  OpCtx& c = ctx_of(h);
  if (!c.exists) return -ENOENT;
  c.omap_rm({key});
  return counted(c, 0);
}

int cls_cxx_map_update(cls_method_context_t, ceph::bufferlist*) { return -EOPNOTSUPP; }

// ---- context
int cls_cxx_list_watchers(cls_method_context_t h, obj_list_watch_response_t* watchers) {
  if (!g_class_host || !g_class_host->env.list_watchers) return -EOPNOTSUPP;
  OpCtx& c = ctx_of(h);
  g_class_host->env.list_watchers(c, watchers);
  return counted(c, 0);
}

uint64_t cls_current_version(cls_method_context_t h) { return ctx_of(h).current_version(); }
int cls_current_subop_num(cls_method_context_t h) { return ctx_of(h).subops; }
void cls_cxx_subop_version(cls_method_context_t h, std::string* s) {
  if (s) *s = std::to_string(cls_current_version(h)) + "." + std::to_string(cls_current_subop_num(h));
}
const object_info_t& cls_get_object_info(cls_method_context_t h) { return ctx_of(h).object_info(); }
uint64_t cls_get_features(cls_method_context_t h) { return ctx_of(h).map.get_up_osd_features(); }
uint64_t cls_get_client_features(cls_method_context_t h) {
  OpCtx& c = ctx_of(h);
  return c.m.get_connection() ? c.m.get_connection()->get_features() : 0;
}
ceph_release_t cls_get_required_osd_release(cls_method_context_t h) {
  return ctx_of(h).map.require_osd_release;
}
ceph_release_t cls_get_min_compatible_client(cls_method_context_t h) {
  return ctx_of(h).map.get_require_min_compat_client();
}
const ConfigProxy& cls_get_config(cls_method_context_t h) { return ctx_of(h).cct->_conf; }

int cls_get_snapset_seq(cls_method_context_t h, uint64_t* snap_seq) {
  OpCtx& c = ctx_of(h);
  if (!c.exists && c.snapset.clones.empty()) return -ENOENT;
  *snap_seq = c.snapset.seq;
  return 0;
}

uint64_t cls_get_osd_min_alloc_size(cls_method_context_t) { return 4096; }
uint64_t cls_get_pool_stripe_width(cls_method_context_t) { return 0; }

int cls_call(cls_method_context_t, const char*, const char*, char*, int, char**, int*) {
  return -EOPNOTSUPP;
}

int cls_gen_random_bytes(char* buf, int size) {
  for (int got = 0; got < size;) {
    ssize_t k = getrandom(buf + got, size - got, 0);
    if (k < 0) {
      if (errno == EINTR) continue;
      return -errno;
    }
    got += k;
  }
  return 0;
}

int cls_gen_rand_base64(char* dest, int size) {
  std::vector<char> buf(size), tmp(size + 4);
  if (cls_gen_random_bytes(buf.data(), size) < 0) return -1;
  int ret = ceph_armor(tmp.data(), tmp.data() + tmp.size(), buf.data(),
                       buf.data() + ((size - 1) * 3 + 4 - 1) / 4);
  if (ret < 0) return -1;
  tmp[ret] = '\0';
  memcpy(dest, tmp.data(), size);
  dest[size - 1] = '\0';
  return 0;
}
