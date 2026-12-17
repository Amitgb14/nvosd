#!/usr/bin/env python3
"""Tests of the KV-cache benchmark client: python3 bench/kvcache/test_kvbench.py"""
import datetime
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kvbench  # noqa: E402


class Pure(unittest.TestCase):
    def test_sigv4_aws_example(self):
        # "GET Object" example of the AWS Signature V4 documentation.
        auth = kvbench.sigv4(
            "GET", "/test.txt", "examplebucket.s3.amazonaws.com",
            {"range": "bytes=0-9"},
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc))["Authorization"]
        self.assertTrue(auth.endswith(
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), auth)

    def test_percentile_nearest_rank(self):
        v = list(range(1, 101))
        self.assertEqual(kvbench.pct(v, 50), 50)
        self.assertEqual(kvbench.pct(v, 99), 99)
        self.assertEqual(kvbench.pct([7], 99), 7)

    def test_kv_geometry(self):
        # Llama-3.1-8B: 32 layers, 8 KV heads of 128, fp16.
        self.assertEqual(kvbench.kv_bytes_per_token(32, 8, 128), 128 << 10)

    def test_keys_chain_on_the_prefix(self):
        a, b = kvbench.keys("t", 0, 130), kvbench.keys("u", 0, 130)
        self.assertEqual(len(set(a) | set(b)), 260)
        self.assertEqual(kvbench.keys("t", 64, 10), a[64:74])


class EndToEnd(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.be = "file:" + self.dir.name

    def tearDown(self):
        self.dir.cleanup()

    def run_phase(self, phase, *args):
        return kvbench.main([phase, "--backend", self.be, "--size", "65536",
                             "--count", "32", "--clients", "4", *args], out=None)

    def test_put_get_prefix_del(self):
        self.assertEqual(self.run_phase("put")["ops"], 32)
        self.assertEqual(len(os.listdir(self.dir.name)), 32)
        r = self.run_phase("get", "--verify")
        self.assertEqual((r["ops"], r["bytes"], r["errors"]), (32, 32 * 65536, 0))
        r = self.run_phase("prefix", "--clients", "1", "--chunks", "16", "--inflight", "8")
        self.assertEqual((r["ops"], r["bytes"]), (2, 32 * 65536))
        self.run_phase("del")
        self.assertEqual(os.listdir(self.dir.name), [])

    def test_corruption_is_an_error(self):
        self.run_phase("put")
        f = os.path.join(self.dir.name, sorted(os.listdir(self.dir.name))[0])
        with open(f, "r+b") as h:
            h.seek(5000)
            h.write(b"damaged")
        with self.assertRaises(RuntimeError):
            self.run_phase("get", "--verify")


if __name__ == "__main__":
    unittest.main()
