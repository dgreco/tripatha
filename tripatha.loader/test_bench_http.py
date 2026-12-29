# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Regression checks for the HTTP benchmark. No live endpoint is required."""

import io
import runpy
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

bench = runpy.run_path(str(Path(__file__).with_name("bench-http.py")))


class HttpBenchTest(unittest.TestCase):
    def test_signature_preserves_columns_and_duplicates_but_ignores_order(self):
        signature = bench["signature"]
        expected = signature(b"?x\na\nb\na\n")
        self.assertEqual(expected, signature(b"?x\r\nb\r\na\r\na\r\n"))
        self.assertNotEqual(expected, signature(b"?x\na\nb\nb\n"))
        self.assertNotEqual(expected, signature(b"?y\na\nb\na\n"))
        self.assertEqual(0, signature(b"?x\n")["rows"])

    def test_nearest_rank(self):
        values = list(reversed(range(1, 21)))
        self.assertEqual([10, 19, 20], [bench["percentile"](values, p) for p in (50, 95, 99)])

    def test_trace_requires_closed_scans_and_lossless_completion(self):
        def check(events):
            response = io.BytesIO(events)
            response.status = 200
            bench["check_trace"](response)

        start = b'event:scan\ndata:{"id":2}\n\n'
        close = b'event:scan-end\ndata:{"id":2}\n\n'
        end = b'event:end\ndata:{"status":"ok","dropped":0}\n\n'
        check((start + close + end).replace(b"\n", b"\r\n"))
        for bad in (start + end, start + close, end.replace(b"0", b"1"), end.replace(b"ok", b"timeout")):
            with self.subTest(events=bad), self.assertRaises(ValueError):
                check(bad)

    def test_trial_cycles_through_queries_and_excludes_warmup(self):
        endpoint = Mock()
        endpoint.measure.side_effect = lambda *args: (b"?x\na\n", time.perf_counter(), time.perf_counter())
        args = SimpleNamespace(verify_results=False, warmup=2, trace=False, requests=5, rate=0)
        ref = {"a": {"rows": 1}, "b": {"rows": 1}}
        samples, duration = bench["trial"](endpoint, {"a": b"x", "b": b"y"}, ref, 2, args)
        self.assertEqual(["a", "b", "a", "b", "a"], [row[1] for row in samples])
        self.assertEqual(7, endpoint.measure.call_count)
        self.assertGreater(duration, 0)

    def test_verify_results_detects_changed_bindings_with_the_same_count(self):
        ref = {"a": bench["signature"](b"?x\na\nb\n")}
        for warmup in (0, 1):
            with self.subTest(warmup=warmup):
                endpoint = Mock()
                endpoint.measure.return_value = (b"?x\na\na\n", 0, 0)
                args = SimpleNamespace(verify_results=True, warmup=warmup, trace=False, requests=1, rate=0)
                with self.assertRaisesRegex(ValueError, "Result signature changed for a"):
                    bench["trial"](endpoint, {"a": b"x"}, ref, 1, args)

    def test_warmup_failure_releases_other_clients_and_closes_connections(self):
        endpoint = Mock()
        clients = [Mock(), Mock()]
        endpoint.connect.side_effect = clients
        endpoint.measure.return_value = (b"?x\n", 0, 0)
        args = SimpleNamespace(verify_results=False, warmup=1, trace=False, requests=2, rate=0)
        with self.assertRaisesRegex(ValueError, "during warm-up"):
            bench["trial"](endpoint, {"a": b"x"}, {"a": {"rows": 1}}, 2, args)
        for client in clients:
            client.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
