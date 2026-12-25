#!/usr/bin/env python3
"""Test of the LMCache RADOS adapter against an in-memory librados stand-in.
Run with the Python that has lmcache (skipped otherwise)."""
import ctypes
import os
import select
import sys
import types
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["LMCACHE_TRACK_USAGE"] = "false"
try:
    from lmcache.v1.distributed.api import ObjectKey
except ImportError:
    raise unittest.SkipTest("lmcache is not installed")
import rados_l2  # noqa: E402


class FakeRados:
    def __init__(self, *_):
        self.objs = {}

    def write_full(self, name, ptr, size):
        self.objs[name] = ctypes.string_at(ptr, size)

    def read(self, name, ptr, size):
        data = self.objs[name][:size] if name in self.objs else None
        if data is None:
            raise OSError(2, name)
        ctypes.memmove(ptr, data, len(data))
        return len(data)

    def size(self, name):
        return len(self.objs[name]) if name in self.objs else None

    def remove(self, name):
        if self.objs.pop(name, None) is None:
            raise OSError(2, name)  # as librados: ENOENT

    def close(self):
        pass


def mem(data):
    buf = ctypes.create_string_buffer(data, len(data))
    return types.SimpleNamespace(data_ptr=ctypes.addressof(buf), get_size=lambda: len(data), buf=buf)


class Adapter(unittest.TestCase):
    def setUp(self):
        self.real, rados_l2.Librados = rados_l2.Librados, FakeRados
        self.a = rados_l2.RadosL2Adapter({"pool": "p", "conf": "c", "keyring": "k"})
        self.keys = [ObjectKey(chunk_hash=bytes([i]) * 32, model_name="org/m", kv_rank=0) for i in range(3)]

    def tearDown(self):
        self.a.close()
        rados_l2.Librados = self.real

    def wait(self, fd):
        self.assertTrue(select.select([fd], [], [], 5)[0], "no completion event")
        os.read(fd, 8)

    def bits(self, bm):
        return [bm.test(i) for i in range(3)]

    def test_store_lookup_load_delete(self):
        a, data = self.a, [bytes([65 + i]) * 1000 for i in range(2)]
        t = a.submit_store_task(self.keys[:2], [mem(d) for d in data])
        self.wait(a.get_store_event_fd())
        res = a.pop_completed_store_tasks()[t]
        self.assertTrue(res.is_successful())
        self.assertEqual(res.bytes_transferred(), 2000)

        t = a.submit_lookup_and_lock_task(self.keys, {})
        self.wait(a.get_lookup_and_lock_event_fd())
        self.assertEqual(self.bits(a.query_lookup_and_lock_result(t)), [True, True, False])
        self.assertIsNone(a.query_lookup_and_lock_result(t))

        out = [mem(b"\0" * 1000) for _ in range(3)]
        t = a.submit_load_task(self.keys, out)
        self.wait(a.get_load_event_fd())
        self.assertEqual(self.bits(a.query_load_result(t)), [True, True, False])
        self.assertEqual([o.buf.raw for o in out[:2]], data)

        a.delete(self.keys)  # locked by the lookup: kept
        self.assertEqual(a.get_usage().total_bytes_used, 2000)
        a.submit_unlock(self.keys[:2])
        a.delete(self.keys)
        self.assertEqual(a.get_usage().total_bytes_used, 0)

    def test_chunks_split_into_parts(self):
        a = self.a
        a.part = 400
        data = bytes(range(250)) * 4
        a.submit_store_task(self.keys[:1], [mem(data)])
        self.wait(a.get_store_event_fd())
        self.assertEqual(sorted(len(v) for v in a.rados.objs.values()), [200, 400, 400])
        out = mem(b"\0" * 1000)
        t = a.submit_load_task(self.keys[:1], [out])
        self.wait(a.get_load_event_fd())
        self.assertTrue(a.query_load_result(t).test(0))
        self.assertEqual(out.buf.raw, data)
        a.rados.remove(sorted(a.rados.objs)[1])  # a part is gone: the chunk is a miss
        t = a.submit_load_task(self.keys[:1], [out])
        self.wait(a.get_load_event_fd())
        self.assertFalse(a.query_load_result(t).test(0))
        a.delete(self.keys[:1])
        self.assertEqual(a.rados.objs, {})

    def test_wrong_size_is_a_miss(self):
        a = self.a
        a.submit_store_task(self.keys[:1], [mem(b"short")])
        self.wait(a.get_store_event_fd())
        t = a.submit_load_task(self.keys[:1], [mem(b"\0" * 1000)])
        self.wait(a.get_load_event_fd())
        self.assertFalse(a.query_load_result(t).test(0))


if __name__ == "__main__":
    unittest.main()
