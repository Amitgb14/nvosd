#!/usr/bin/env python3
"""Tests of the end-to-end driver's pure parts: python3 bench/kvcache/test_ttft.py"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ttft  # noqa: E402


class AskAll(unittest.TestCase):
    def test_a_named_pool_on_another_cluster(self):
        """LABEL=rados:POOL reads POOL through KV_CEPH_CONF's cluster, and
        make_room empties only that pool, with KV_RADOS."""
        with tempfile.TemporaryDirectory() as d:
            log = os.path.join(d, "calls")
            rados = os.path.join(d, "rados")
            with open(rados, "w") as f:
                f.write(f'#!/bin/sh\necho "$@" >> {log}\n')
            os.chmod(rados, 0o755)
            env = {"KV_CEPH_CONF": "/x/ceph.conf", "KV_CEPH_KEYRING": "/x/keyring", "KV_RADOS": rados}
            with unittest.mock.patch.dict(os.environ, env), unittest.mock.patch.object(ttft.time, "sleep"):
                a = ttft.adapter("nvstore-1=rados:kvns1+split")
                self.assertEqual(a["adapter_params"], {"pool": "kvns1", "part_bytes": 1 << 20,
                                                       "conf": "/x/ceph.conf", "keyring": "/x/keyring"})
                self.assertEqual(ttft.adapter("nvstore-1=rados:kvns1")["adapter_params"]["part_bytes"], 0)
                ttft.make_room("nvstore-1=rados:kvns1")
            with open(log) as f:
                self.assertEqual(f.read().split(), ["-c", "/x/ceph.conf", "purge", "kvns1",
                                                    "--yes-i-really-really-mean-it"])
            self.assertEqual(ttft.label("nvstore-1=rados:kvns1+split"), "nvstore-1+split")
            self.assertEqual(ttft.label("nvosd-3"), "nvosd-3")

    def test_requests_overlap_and_keep_their_order(self):
        inside, most, lock = [0], [0], threading.Lock()

        def fake(tokens):
            with lock:
                inside[0] += 1
                most[0] = max(most[0], inside[0])
            time.sleep(0.05)
            with lock:
                inside[0] -= 1
            return tokens[0] / 1000, tokens[0], str(tokens[0])

        got = ttft.ask_all([[i] for i in range(6)], ask=fake)
        self.assertEqual([g[1] for g in got], list(range(6)))
        self.assertEqual(most[0], 6)

    def test_a_failed_request_fails_the_batch(self):
        def fake(tokens):
            if tokens[0] == 2:
                raise SystemExit("vLLM: HTTP 500, no token")
            return 0.1, 0, ""

        with self.assertRaises(SystemExit):
            ttft.ask_all([[i] for i in range(4)], ask=fake)


class Cluster(unittest.TestCase):
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    def cluster(self, **env):
        full = {k: v for k, v in os.environ.items() if k != "NVOSD_ROOT"}
        return subprocess.run([sys.executable, "-c", "import run; print(run.CLUSTER)"], check=True, text=True,
                              capture_output=True, cwd=os.path.dirname(os.path.abspath(__file__)),
                              env=dict(full, **env)).stdout.strip()

    def test_default_is_the_checkout_the_script_is_in(self):
        self.assertEqual(self.cluster(), self.ROOT)
        self.assertEqual(self.cluster(NVOSD_ROOT=""), self.ROOT)

    def test_nvosd_root_names_another(self):
        self.assertEqual(self.cluster(NVOSD_ROOT="/some/where"), "/some/where")


class Report(unittest.TestCase):
    def test_concurrency_levels_are_separate_rows(self):
        rows = [
            # one at a time, as written before concurrency existed: no "conc"
            dict(name="nvosd-1", tokens=4096, prompt=0, miss_ms=300, hit_ms=[80, 70, 90]),
            dict(name="nvosd-1", tokens=4096, conc=4, prompt=0, miss_ms=[500, 510, 520, 530],
                 hit_ms=[200, 210, 220, 230, 100, 110, 120, 130]),
        ]
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
            f.write("".join(json.dumps(r) + "\n" for r in rows))
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                ttft.report(f.name)
        finally:
            os.unlink(f.name)
        lines = [ln for ln in out.getvalue().splitlines() if ln.startswith("| 4096")]
        self.assertEqual(lines, [
            "| 4096 | 1 | nvosd-1 | 300 | 80 | 80 | 1 / 1 / 2 |",
            # first hits: the first batch of hits (4 requests); repeats: the rest
            "| 4096 | 4 | nvosd-1 | 515 | 215 | 115 | 4 / 4 / 4 |",
        ])


if __name__ == "__main__":
    unittest.main()
