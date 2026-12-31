"""LMCache L2 adapter that keeps KV chunks in a RADOS pool (nvosd or
BlueStore OSDs): one object per chunk, named by LMCache's storage key, or,
with "part_bytes" in adapter_params, one object per part of that size (names
end in .0, .1, ...), read and written in parallel.

LMCache (0.5.9) has no RADOS backend, but loads adapters from Python modules:

  lmcache server --l2-adapter '{"type": "plugin", "module_path": "rados_l2",
    "class_name": "RadosL2Adapter", "adapter_params":
      {"pool": "kvnv3", "conf": ".../ceph.conf", "keyring": ".../keyring"}}'

with this directory on PYTHONPATH and librados.so.2 on LD_LIBRARY_PATH. It
calls librados' C interface directly: chunks go between LMCache's buffers and
librados without a copy in Python, and the GIL is free during I/O. Enough for
the benchmark in LLMCACHE.md, not a production adapter (no eviction listing,
no retry policy of its own).
"""
import ctypes
import os
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

from lmcache.lmcache_native import Bitmap
from lmcache.v1.common.logging import init_logger
from lmcache.v1.distributed.api import MemoryResidency, MemorySegment, MemoryTags
from lmcache.v1.distributed.internal_api import L2StoreResult
from lmcache.v1.distributed.key_codec import encode_storage_key
from lmcache.v1.distributed.l2_adapters.base import L2AdapterInterface
from lmcache.v1.platform import create_event_notifier

logger = init_logger(__name__)
ENOENT = 2


class Librados:
    """The few librados calls the adapter needs. Thread-safe, as librados is."""

    def __init__(self, conf, keyring, pool):
        self.lib = ctypes.CDLL("librados.so.2")
        for f in ("rados_write_full", "rados_read"):
            getattr(self.lib, f).restype = ctypes.c_int
        self.cluster, self.io = ctypes.c_void_p(), ctypes.c_void_p()
        self._ok(self.lib.rados_create(ctypes.byref(self.cluster), b"admin"), "create")
        self._ok(self.lib.rados_conf_read_file(self.cluster, conf.encode()), conf)
        self._ok(self.lib.rados_conf_set(self.cluster, b"keyring", keyring.encode()), "keyring")
        self._ok(self.lib.rados_connect(self.cluster), "connect")
        self._ok(self.lib.rados_ioctx_create(self.cluster, pool.encode(), ctypes.byref(self.io)), pool)

    @staticmethod
    def _ok(r, what):
        if r < 0:
            raise OSError(-r, f"{what}: {os.strerror(-r)}")
        return r

    def write_full(self, name, ptr, size):
        self._ok(self.lib.rados_write_full(self.io, name.encode(), ctypes.c_void_p(ptr),
                                           ctypes.c_size_t(size)), name)

    def read(self, name, ptr, size):
        return self._ok(self.lib.rados_read(self.io, name.encode(), ctypes.c_void_p(ptr),
                                            ctypes.c_size_t(size), ctypes.c_uint64(0)), name)

    def size(self, name):
        """The object's size, or None if there is none."""
        size, mtime = ctypes.c_uint64(), ctypes.c_long()
        r = self.lib.rados_stat(self.io, name.encode(), ctypes.byref(size), ctypes.byref(mtime))
        return None if r == -ENOENT else (self._ok(r, name), size.value)[1]

    def remove(self, name):
        self._ok(self.lib.rados_remove(self.io, name.encode()), name)

    def close(self):
        self.lib.rados_ioctx_destroy(self.io)
        self.lib.rados_shutdown(self.cluster)


class RadosL2Adapter(L2AdapterInterface):
    """Every key of a task is its own request on a thread pool; the last one
    to finish posts the task's result and its event."""

    def __init__(self, params, l1_memory_desc=None):
        super().__init__()
        self.rados = Librados(params["conf"], params["keyring"], params["pool"])
        self.pool = ThreadPoolExecutor(int(params.get("threads", 32)), "rados-l2")
        self.part = int(params.get("part_bytes", 0))
        self.lock = threading.Lock()
        self.next_id = 0
        self.sizes, self.locks = {}, defaultdict(int)
        self.done = {"store": {}, "lookup": {}, "load": {}}
        self.efd = {k: create_event_notifier() for k in self.done}

    def get_store_event_fd(self):
        return self.efd["store"].fileno()

    def get_lookup_and_lock_event_fd(self):
        return self.efd["lookup"].fileno()

    def get_load_event_fd(self):
        return self.efd["load"].fileno()

    def _parts(self, key, size):
        """[(object name, offset, length)] of a chunk."""
        name = encode_storage_key(key)
        if not self.part:
            return [(name, 0, size)]
        return [(f"{name}.{i}", off, min(self.part, size - off))
                for i, off in enumerate(range(0, size, self.part))]

    def _submit_parts(self, kind, keys, objects, io, finish):
        """io(name, ptr, length) -> ok for every part of every chunk;
        a chunk is ok when all its parts are."""
        units = [(i, name, objects[i].data_ptr + off, n) for i, k in enumerate(keys)
                 for name, off, n in self._parts(k, objects[i].get_size())]

        def merge(oks):
            whole = [True] * len(keys)
            for (i, *_), ok in zip(units, oks):
                whole[i] = whole[i] and ok
            return finish(whole)

        return self._submit(kind, len(units), lambda u: io(*units[u][1:]), merge)

    def _submit(self, kind, n, one, finish):
        """Runs one(i) for each of n keys, then finish([ok...]) -> result."""
        with self.lock:
            task, self.next_id = self.next_id, self.next_id + 1
        oks, left = [False] * n, [n]

        def complete():
            result = finish(oks)
            with self.lock:
                self.done[kind][task] = result
            self.efd[kind].notify()

        def run(i):
            try:
                oks[i] = one(i)
            except Exception as e:
                logger.warning("rados %s failed: %s", kind, e)
            with self.lock:
                left[0] -= 1
                last = left[0] == 0
            if last:
                complete()

        if n == 0:
            complete()
        for i in range(n):
            self.pool.submit(run, i)
        return task

    @staticmethod
    def _bitmap(oks):
        bm = Bitmap(len(oks))
        for i, ok in enumerate(oks):
            if ok:
                bm.set(i)
        return bm

    def submit_store_task(self, keys, objects):
        keys, objects = list(keys), list(objects)

        def io(name, ptr, n):
            self.rados.write_full(name, ptr, n)
            return True

        def finish(oks):
            new = []
            with self.lock:
                for k, o, ok in zip(keys, objects, oks):
                    if ok and k not in self.sizes:
                        new.append((k, o.get_size()))
                        self.sizes[k] = o.get_size()
            if new:
                self._notify_keys_stored([k for k, _ in new], [s for _, s in new])
            return L2StoreResult(all(oks), sum(o.get_size() for o in objects))

        return self._submit_parts("store", keys, objects, io, finish)

    def pop_completed_store_tasks(self):
        with self.lock:
            out, self.done["store"] = self.done["store"], {}
        return out

    def submit_lookup_and_lock_task(self, keys, group_layout_descs):
        keys = list(keys)
        # The first part stands for the chunk (its size is not known here); a
        # chunk with other parts missing is found out by the load.
        first = ".0" if self.part else ""

        def finish(oks):
            with self.lock:
                for k, ok in zip(keys, oks):
                    if ok:
                        self.locks[k] += 1
            return self._bitmap(oks)

        return self._submit("lookup", len(keys),
                            lambda i: self.rados.size(encode_storage_key(keys[i]) + first) is not None, finish)

    def query_lookup_and_lock_result(self, task_id):
        with self.lock:
            return self.done["lookup"].pop(task_id, None)

    def submit_unlock(self, keys):
        with self.lock:
            for k in keys:
                if self.locks.get(k, 0) <= 1:
                    self.locks.pop(k, None)
                else:
                    self.locks[k] -= 1

    def submit_load_task(self, keys, objects):
        keys, objects = list(keys), list(objects)

        def io(name, ptr, n):  # anything but the whole chunk is a miss
            return self.rados.read(name, ptr, n) == n

        def finish(oks):
            hit = [k for k, ok in zip(keys, oks) if ok]
            if hit:
                self._notify_keys_accessed(hit)
            return self._bitmap(oks)

        return self._submit_parts("load", keys, objects, io, finish)

    def query_load_result(self, task_id):
        with self.lock:
            return self.done["load"].pop(task_id, None)

    def delete(self, keys):
        gone, sizes = [], []
        for k in keys:
            with self.lock:
                if self.locks.get(k, 0) or k not in self.sizes:
                    continue
                size = self.sizes.pop(k)
            for name, _, _ in self._parts(k, size):
                try:
                    self.rados.remove(name)
                except OSError as e:
                    logger.warning("rados remove failed: %s", e)
            gone.append(k)
            sizes.append(size)
        if gone:
            self._notify_keys_deleted(gone, sizes)

    def get_memory_tags(self):
        return MemoryTags(MemorySegment.STORAGE, MemoryResidency.REMOTE)

    def report_status(self):
        return {"is_healthy": True, "type": "RadosL2Adapter", "objects": len(self.sizes)}

    def close(self):
        self.pool.shutdown(wait=True)
        for e in self.efd.values():
            e.close()
        self.rados.close()
