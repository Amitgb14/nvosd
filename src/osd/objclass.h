// The object-class host: loads Ceph's own class plugins (libcls_rbd.so,
// libcls_lock.so, ...) and runs their methods against an OpCtx. The
// cls_cxx_* functions they call are defined in objclass.cc and exported
// from the nvosd-osd binary, as ceph-osd does.
#pragma once

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/rados/objclass.h"

class obj_list_watch_response_t;

namespace nvosd::osd {

class OpCtx;

// What the host asks of the OSD for a method (beyond the object itself).
struct ClsEnv {
  std::function<void(const OpCtx&, obj_list_watch_response_t*)> list_watchers;
};

class ClassHost {
 public:
  // dirs: where a class is looked for, one after the other, until one loads.
  ClassHost(CephContext* cct, std::vector<std::string> dirs, ClsEnv env);
  ClassHost(CephContext* cct, const char* dir, ClsEnv env)
      : ClassHost(cct, std::vector<std::string>{dir}, std::move(env)) {}
  ~ClassHost();

  // Runs cls.method on ctx. -EOPNOTSUPP: no such class (or it does not
  // load); -EOPNOTSUPP also for no such method, as Ceph answers.
  // *is_write is set from the method's flags.
  bool loaded(const std::string& cls) const {
    std::lock_guard l(lock_);
    auto it = classes_.find(cls);
    return it != classes_.end() && it->second;
  }
  // The method's flags (CLS_METHOD_*) without running it; -EOPNOTSUPP as
  // call(); -EPERM: osd_class_load_list does not have the class. *allowed:
  // osd_class_default_list has it.
  int method_flags(const std::string& cls, const std::string& method, bool* allowed);
  int call(OpCtx& ctx, const std::string& cls, const std::string& method,
           ceph::bufferlist& in, ceph::bufferlist* out, bool* is_write);

  struct Method {
    std::string name;
    int flags = 0;
    cls_method_cxx_call_t cxx = nullptr;
  };
  struct Class {
    std::string name;
    void* handle = nullptr;
    std::map<std::string, Method> methods;
  };
  // During a plugin's __cls_init.
  Class* registering = nullptr;
  ClsEnv env;
  CephContext* cct;

 private:
  Class* load(const std::string& name);
  Class* load_from(const std::string& name, const std::string& path, std::string* why);
  std::vector<std::string> dirs_;
  // Every core calls methods: loading (and the map) under a lock; a
  // loaded class never changes.
  mutable std::mutex lock_;
  std::map<std::string, std::unique_ptr<Class>> classes_;  // null: failed to load
  // osd_class_load_list and osd_class_default_list, at the first call (the
  // monitors' configuration has arrived by then); a change needs a restart.
  bool lists_read_ = false;
  std::set<std::string> load_list_, default_list_;
};

// The one host of this process (the cls_* C API has no context argument
// for registration).
extern ClassHost* g_class_host;

}  // namespace nvosd::osd
