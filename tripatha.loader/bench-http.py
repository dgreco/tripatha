#!/usr/bin/env python3
#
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
"""Measure a running Tripatha endpoint with the SELECT templates from JoinBench."""

import argparse
import csv
import hashlib
import http.client
import json
import math
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
from urllib.parse import urlsplit


def signature(tsv):
    columns, *rows = tsv.splitlines()
    # Ignore row order but retain duplicate bindings.
    return dict(columns=columns.decode(), rows=len(rows),
                sha256=hashlib.sha256(b"\n".join(sorted(rows))).hexdigest())


def check_trace(response):
    if response.status != 200:
        raise ValueError(f"Trace HTTP {response.status}")
    scans = set()
    end = None
    for block in response.read().replace(b"\r\n", b"\n").split(b"\n\n"):
        lines = block.splitlines()
        event = next((line[6:].strip() for line in lines if line.startswith(b"event:")), None)
        if event not in (b"scan", b"scan-end", b"end"):
            continue
        data = json.loads(b"\n".join(line[5:] for line in lines if line.startswith(b"data:")))
        if event == b"scan":
            scans.add(data["id"])
        elif event == b"scan-end":
            scans.remove(data["id"])
        else:
            end = data
    if not end or end.get("status") != "ok" or end.get("dropped") != 0 or scans:
        raise ValueError(f"Incomplete trace: {end}, {len(scans)} unclosed scans")


class Endpoint:
    def __init__(self, url, timeout=90):
        self.url = url
        self.path = url.path.rstrip("/")
        self.timeout = timeout

    def connect(self):
        cls = http.client.HTTPSConnection if self.url.scheme == "https" else http.client.HTTPConnection
        return cls(self.url.hostname, self.url.port, timeout=self.timeout)

    def query(self, client, text, trace_id=None):
        path = self.path if not trace_id else self.path + "?trace=" + trace_id
        client.request("POST", path, text, {"Content-Type": "application/sparql-query",
                                            "Accept": "text/tab-separated-values"})
        with client.getresponse() as response:
            if response.status != 200 or response.headers.get_content_type() != "text/tab-separated-values":
                raise ValueError(f"Unexpected query response: {response.status} {response.reason}")
            data = bytearray()
            lines = 0
            while lines < 2:
                chunk = response.read1(8192)
                if not chunk:
                    break
                lines += chunk.count(b"\n")
                data.extend(chunk)
            first = time.perf_counter()
            data.extend(response.read())
            return data, first, time.perf_counter()

    def measure(self, client, text, trace):
        if not trace:
            return self.query(client, text)
        trace_id = uuid.uuid4().hex
        with closing(self.connect()) as stream:
            stream.request("GET", self.path + "/trace/" + trace_id, headers={"Accept": "text/event-stream"})
            result = self.query(client, text, trace_id)
            with stream.getresponse() as response:
                check_trace(response)
            return result


def percentile(values, p):
    return round(sorted(values)[math.ceil(len(values) * p / 100) - 1], 3)


def trial(endpoint, queries, reference, clients, args):
    names = list(queries)
    t0 = None

    def start():
        nonlocal t0
        t0 = time.perf_counter()

    ready = threading.Barrier(clients, action=start, timeout=max(120, getattr(args, "timeout", 90) * 2))
    work = iter(range(args.requests))
    lock = threading.Lock()

    def verify(name, data, phase=""):
        if args.verify_results:
            if signature(data) != reference[name]:
                raise ValueError(f"Result signature changed for {name}{phase}")
        elif data.count(b"\n") != reference[name]["rows"] + 1:
            raise ValueError(f"Row count changed for {name}{phase}")

    def worker(index, client):
        samples = []
        try:
            for i in range(index, args.warmup, clients):
                name = names[i % len(names)]
                data, _, _ = endpoint.measure(client, queries[name], args.trace)
                verify(name, data, " during warm-up")
        except Exception:
            ready.abort()
            raise
        ready.wait()
        while True:
            with lock:
                i = next(work, None)
            if i is None:
                return samples
            name = names[i % len(names)]
            # Include queueing time when requests arrive faster than the workers can send.
            due = t0 + i / args.rate if args.rate else time.perf_counter()
            delay = due - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            data, first, done = endpoint.measure(client, queries[name], args.trace)
            verify(name, data)
            samples.append((i, name, len(data), (first - due) * 1000, (done - due) * 1000))

    # Establish the keep-alive connections before starting the workers. This measures
    # query concurrency without a simultaneous burst of TCP handshakes at each level.
    with ExitStack() as stack:
        connections = [stack.enter_context(closing(endpoint.connect())) for _ in range(clients)]
        for connection in connections:
            connection.connect()
        with ThreadPoolExecutor(max_workers=clients) as pool:
            tasks = [pool.submit(worker, i, client) for i, client in enumerate(connections)]
            try:
                samples = [sample for task in tasks for sample in task.result()]
            except threading.BrokenBarrierError:
                for task in tasks:
                    if not isinstance(task.exception(), threading.BrokenBarrierError):
                        task.result()
                raise
            duration = time.perf_counter() - t0
    return sorted(samples), duration


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True, help="http(s)://host:port/sparql")
    parser.add_argument("--queries", required=True, type=Path, help="Directory of NAME.rq files")
    parser.add_argument("--mix", default="lookup,star-optional,prefix,star-in")
    parser.add_argument("--clients", default="1,4,8,16,32,64")
    parser.add_argument("--requests", type=int, default=384, help="Timed requests per level")
    parser.add_argument("--warmup", type=int, default=128, help="Untimed requests per level")
    parser.add_argument("--rate", type=float, default=0, help="Requests/s, zero for closed loop")
    parser.add_argument("--timeout", type=float, default=90, help="Per-request HTTP socket timeout in seconds")
    parser.add_argument("--trace", action="store_true", help="Subscribe to and validate every trace")
    parser.add_argument("--verify-results", action="store_true",
                        help="Check columns and the full multiset of rows on every response, including warm-up")
    parser.add_argument("--against", type=Path, help="Compare result signatures with a previous output directory")
    parser.add_argument("--out", type=Path, required=True, help="New directory for results")
    args = parser.parse_args()
    try:
        levels = [int(n) for n in args.clients.split(",")]
    except ValueError:
        parser.error("--clients must be a comma-separated list of integers")
    names = [name.strip() for name in args.mix.split(",")]
    if not all(names) or len(set(names)) != len(names):
        parser.error("--mix must list distinct, nonempty query names")
    url = urlsplit(args.endpoint)
    if not url.hostname or url.scheme not in ("http", "https") or not url.path or url.query or url.fragment:
        parser.error("Provide an endpoint URL including the SPARQL path, without query or fragment")
    if min(levels) < 1 or args.requests < max(levels) or args.warmup < 0 or not math.isfinite(args.rate) or args.rate < 0 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("Require 1 <= clients <= requests, warmup >= 0, rate >= 0 and timeout > 0")
    queries = {n: (args.queries / (n + ".rq")).read_bytes() for n in names}
    endpoint = Endpoint(url, timeout=args.timeout)
    with closing(endpoint.connect()) as client:
        reference = {n: signature(endpoint.query(client, q)[0]) for n, q in queries.items()}
    if args.against and reference != json.loads((args.against / "reference.json").read_text()):
        raise ValueError("Result signatures differ from the reference run")
    args.out.mkdir(parents=True)
    (args.out / "reference.json").write_text(json.dumps(reference, indent=2) + "\n")
    with (args.out / "summary.csv").open("w", newline="") as summary, \
            (args.out / "latencies.csv").open("w", newline="") as details:
        report, raw = csv.writer(summary), csv.writer(details)
        report.writerow(["clients", "trace", "requests", "rate", "seconds", "qps",
                         "first50", "first95", "first99", "wall50", "wall95", "wall99"])
        raw.writerow(["clients", "sequence", "query", "bytes", "first_ms", "wall_ms"])
        for clients in levels:
            samples, duration = trial(endpoint, queries, reference, clients, args)
            timings = [percentile([s[col] for s in samples], p) for col in (3, 4) for p in (50, 95, 99)]
            qps = len(samples) / duration
            report.writerow([clients, args.trace, len(samples), args.rate, round(duration, 5), round(qps, 2), *timings])
            raw.writerows((clients, *sample) for sample in samples)
            print(f"{clients} clients: {qps:.1f} requests/s, p95 {timings[4]} ms", flush=True)


if __name__ == "__main__":
    main()
