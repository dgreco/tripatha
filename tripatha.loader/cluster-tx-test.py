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
"""Check Tripatha's transactions on a real cluster while servers are killed and frozen.

Several Tripatha endpoints share one store. Clients update it through all of them, and faults
are injected while commits are running. Every result is checked:

  counters  Each update adds 1 to a counter and records its own id in the same graph. The counter
            must always equal the number of ids: at the end, fewer means a lost update and more
            means one that ran twice. Every confirmed update must be there, every refused one must not.
  ledgers   Each update replaces two graphs with rows that carry one generation number. A reader
            must never see two generations, a missing row or an older generation than the last
            confirmed one. After a commit with an unknown outcome, and after a wrong read, nothing
            more is written there until the stored rows were checked: the next commit would replace
            what recovery lost.

It then times DROP GRAPH with transactions on, and the cost of consistent reads.

Start three endpoints on this machine and also kill tablet servers (the password comes from
TRIPATHA_ACCUMULO_PASSWORD, which the endpoints read themselves):

  python3 tripatha.loader/cluster-tx-test.py --servers 3 --kill-tservers --kube-context k3s \\
    --launch "java -Xmx2g -jar tripatha.sparql/target/tripatha.sparql-<version>.jar
              --tripatha.accumulo.zookeepers=HOST:PORT --tripatha.accumulo.instance=accumulo
              --tripatha.accumulo.user=root"

Add --smoke for a run of about two minutes. Or test endpoints that already run, on other machines:

  python3 tripatha.loader/cluster-tx-test.py --url http://a:8080 --url http://b:8080 \\
    --fault-cmd "ssh a systemctl kill -s KILL tripatha"

--launch uses its own tables (--table-prefix, txtest_ by default). With --url, the test writes only
to graphs under urn:tripatha:cluster-tx-test: and removes them at the end.
--kill-tservers interrupts every user of that Accumulo cluster. Do not use it on a production one.

Exit code: 0 passed, 1 a guarantee was broken, 2 the run proved too little or could not finish.
"""

import argparse
import http.client
import json
import os
import random
import shlex
import signal
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote, urlsplit

ROOT = "urn:tripatha:cluster-tx-test:"
XSD_INT = "http://www.w3.org/2001/XMLSchema#integer"
OK, REFUSED, UNKNOWN = "ok", "refused", "unknown"
# What a check is called while the load runs (a wrong read) and after recovery (wrong data).
HALF = "half-applied commit visible", "half-applied commit left in the store"
STALE = "confirmed update not visible", "confirmed update missing"


class Stop(Exception):
    """The test cannot continue: a setup problem, not a broken guarantee."""


def log(text):
    print(f"[{time.strftime('%H:%M:%S')}] {text}", flush=True)


def percentile(values, p):
    ordered = sorted(values)
    return ordered[max(0, -(-len(ordered) * p // 100) - 1)]


class Endpoint:
    """One Tripatha endpoint. Every request has its own connection, so a failure to connect means
    that nothing was sent, and any later failure means that the outcome is unknown."""

    def __init__(self, url, key=None, timeout=180):
        parts = urlsplit(url)
        self.url, self.host, self.port = url.rstrip("/"), parts.hostname, parts.port
        self.https, self.base, self.timeout = parts.scheme == "https", parts.path.rstrip("/"), timeout
        self.headers = {"Authorization": "Bearer " + key} if key else {}

    def request(self, method, path, body=None, headers=None, timeout=None):
        """(status, headers, body); status 0 = not sent, -1 = sent, no complete answer."""
        cls = http.client.HTTPSConnection if self.https else http.client.HTTPConnection
        conn = cls(self.host, self.port, timeout=timeout or self.timeout)
        try:
            try:
                conn.connect()
            except OSError as e:
                return 0, {}, str(e).encode()
            try:
                conn.request(method, self.base + path, body, {**self.headers, **(headers or {})})
                r = conn.getresponse()
                return r.status, r.headers, r.read()
            except (OSError, http.client.HTTPException) as e:
                return -1, {}, repr(e).encode()
        finally:
            conn.close()

    def update(self, text, timeout=None):
        """(outcome, detail). A refused update must leave no trace; an unknown one may."""
        status, headers, body = self.request("POST", "/sparql", text.encode(),
                                             {"Content-Type": "application/sparql-update"}, timeout)
        detail = f"HTTP {status}: {body[:300].decode(errors='replace').strip()}"
        if status in (200, 204):
            return OK, detail
        if status in (0, 409) or (status == 503 and headers.get("Retry-After")):
            return REFUSED, detail
        if 400 <= status < 500:
            raise Stop(f"{self.url} rejected an update: {detail}")
        return UNKNOWN, detail

    def select(self, text, timeout=None):
        """(rows, None) or (None, reason). Values are strings, integers become int."""
        # A comment that differs each time keeps an endpoint's own result cache out of the test.
        text += f"\n# {uuid.uuid4()}"
        status, _, body = self.request("POST", "/sparql", text.encode(), {
            "Content-Type": "application/sparql-query", "Accept": "application/sparql-results+json"}, timeout)
        if status != 200:
            detail = f"HTTP {status}: {body[:300].decode(errors='replace').strip()}"
            if 400 <= status < 500 and status != 409:
                raise Stop(f"{self.url} rejected a query: {detail}")
            return None, detail
        try:
            found = json.loads(body)["results"]["bindings"]
        except ValueError:  # cut short by a fault
            return None, "incomplete answer"
        return [{k: int(v["value"]) if v.get("datatype", "").startswith(XSD_INT[:-7]) and
                 v["value"].lstrip("-").isdigit() else v["value"] for k, v in row.items()} for row in found], None

    def tx_status(self, timeout=10):
        status, headers, body = self.request("GET", "/admin/tx/status", timeout=timeout)
        if status in (401, 403, 404):
            raise Stop(f"{self.url}/admin/tx/status answered HTTP {status}: it needs an admin key "
                       "(TRIPATHA_API_KEY) and Tripatha 1.2 or later")
        if status != 200:
            return None
        try:
            return {**json.loads(body), "date": headers.get("Date")}
        except ValueError:
            return None


class LocalServer:
    """An endpoint this script starts, kills, freezes and restarts."""

    def __init__(self, command, port, extra, out, key, timeout):
        self.command = command + [f"--server.port={port}"] + extra
        self.endpoint = Endpoint(f"http://127.0.0.1:{port}", key, timeout)
        self.log = out / f"server-{port}.log"
        self.process, self.frozen = None, False

    def start(self):
        with open(self.log, "ab") as f:
            self.process = subprocess.Popen(self.command, stdin=subprocess.DEVNULL, stdout=f, stderr=f,
                                            start_new_session=True)

    def wait_ready(self, seconds):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if self.process.poll() is not None:
                raise Stop(f"The endpoint stopped with code {self.process.returncode}. See {self.log}")
            if self.endpoint.tx_status(3):
                return
            time.sleep(0.5)
        raise Stop(f"The endpoint was not ready after {seconds} s. See {self.log}")

    def signal(self, sig):
        try:
            os.killpg(self.process.pid, sig)
        except ProcessLookupError:
            pass

    def kill(self):
        if self.process and self.process.poll() is None:
            self.signal(signal.SIGKILL)
            self.process.wait()

    def freeze(self, seconds, stop):
        self.frozen = True
        self.signal(signal.SIGSTOP)
        stop.wait(seconds)
        self.signal(signal.SIGCONT)
        self.frozen = False

    def close(self):
        if self.process:
            if self.frozen:
                self.signal(signal.SIGCONT)
            self.kill()


class TabletServers:
    def __init__(self, context, namespace, name):
        self.base = ["kubectl"] + (["--context", context] if context else []) + ["-n", namespace]
        self.name = name
        self.replicas = self.json("get", "statefulset", name)["spec"]["replicas"]
        for i in range(self.replicas):
            if not self.state(i)[1]:
                raise Stop(f"Pod {name}-{i} is not ready. Repair the cluster before the test")

    def json(self, *args):
        try:
            r = subprocess.run(self.base + list(args) + ["-o", "json"], capture_output=True, text=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise Stop(f"kubectl failed: {e}") from e
        if r.returncode:
            if "NotFound" in r.stderr:
                return None
            raise Stop(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
        return json.loads(r.stdout)

    def state(self, i):
        pod = self.json("get", "pod", f"{self.name}-{i}")
        if not pod:
            return None, False
        ready = any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))
        return pod["metadata"]["uid"], ready and "deletionTimestamp" not in pod["metadata"]

    def kill(self, i):
        """Deletes one pod with a grace of 1 s and waits for its replacement: never two at once."""
        old = self.state(i)[0]
        r = subprocess.run(self.base + ["delete", "pod", f"{self.name}-{i}", "--grace-period=1", "--wait=false"],
                           capture_output=True, text=True, timeout=60)
        if r.returncode:
            raise Stop(f"Could not delete {self.name}-{i}: {r.stderr.strip()}")
        end = time.monotonic() + 600
        while time.monotonic() < end:
            uid, ready = self.state(i)
            if ready and uid != old:
                return
            time.sleep(2)
        raise Stop(f"{self.name}-{i} did not come back within 600 s. Check the cluster")


class Check:
    """What was asked, what was answered and every broken guarantee."""

    def __init__(self):
        self.lock = threading.Lock()
        self.count, self.kinds, self.broken, self.samples = Counter(), Counter(), [], {}

    def add(self, name, n=1):
        with self.lock:
            self.count[name] += n

    def sample(self, name, detail):
        with self.lock:
            self.count[name] += 1
            kept = self.samples.setdefault(name, [])
            if len(kept) < 5 and detail not in kept:
                kept.append(detail)

    def fail(self, kind, detail):
        with self.lock:
            self.kinds[kind] += 1
            first = self.kinds[kind] <= 3
            if self.kinds[kind] <= 50:
                self.broken.append({"kind": kind, "at": time.strftime("%H:%M:%S"), "detail": detail})
        if first:
            log(f"BROKEN: {kind}: {detail}")


class CounterGraph:
    def __init__(self, run, i):
        self.graph, self.node = f"{ROOT}{run}:counter:{i}", f"{ROOT}counter"
        self.lock = threading.Lock()
        self.ops = {}  # id -> outcome
        self.confirmed = 0

    def create(self):
        return f"INSERT DATA {{ GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> 0 }} }}"

    def step(self, endpoint, worker, check):
        op = f"{ROOT}op:{uuid.uuid4()}"
        with self.lock:
            self.ops[op] = UNKNOWN
        outcome, detail = endpoint.update(
            f"DELETE {{ GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> ?old }} }}\n"
            f"INSERT {{ GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> ?new . <{op}> <{ROOT}by> \"{worker}\" }} }}\n"
            f"WHERE {{ GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> ?old }} BIND(?old + 1 AS ?new) }}")
        with self.lock:
            self.ops[op] = outcome
            self.confirmed += outcome == OK
        check.sample(f"counter updates {outcome}", detail) if outcome != OK else check.add("counter updates ok")

    def read(self, endpoint, check, every_graph):
        with self.lock:
            confirmed = self.confirmed
        where = (f"GRAPH ?g {{ <{self.node}> <{ROOT}value> ?n OPTIONAL {{ ?op <{ROOT}by> ?w }} }} "
                 f"FILTER(?g = <{self.graph}>)" if every_graph else
                 f"GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> ?n OPTIONAL {{ ?op <{ROOT}by> ?w }} }}")
        rows, why = endpoint.select(f"SELECT ?n (COUNT(?op) AS ?m) WHERE {{ {where} }} GROUP BY ?n")
        if rows is None:
            return check.sample("reads refused or failed", why)
        check.add("reads checked")
        self.judge(rows, confirmed, endpoint, check)

    def judge(self, rows, confirmed, endpoint, check, stored=False):
        """stored: nothing is running any more, so a wrong answer means wrong data, not only a wrong read."""
        where = f"{self.graph} through {endpoint.url}"
        if len(rows) != 1 or "n" not in rows[0]:
            return check.fail(HALF[stored], f"{len(rows)} counter values in {where}: {rows[:4]}")
        n, m = rows[0]["n"], rows[0]["m"]
        if n != m and not stored:
            check.fail(HALF[stored], f"counter {n}, but {m} updates recorded in {where}")
        elif n < m:
            check.fail("lost update", f"counter {n}, but {m} updates recorded in {where}")
        elif n > m:
            check.fail("update applied twice", f"counter {n}, but only {m} updates recorded in {where}")
        if m < confirmed:
            check.fail(STALE[stored], f"{m} updates visible, {confirmed} confirmed before the read in {where}")

    def verify(self, endpoint, check, workers):
        found = set()
        for w in range(workers):
            for row in final(endpoint, f"SELECT ?op WHERE {{ GRAPH <{self.graph}> {{ ?op <{ROOT}by> \"{w}\" }} }}"):
                found.add(row["op"])
        rows = final(endpoint, f"SELECT ?n WHERE {{ GRAPH <{self.graph}> {{ <{self.node}> <{ROOT}value> ?n }} }}")
        self.judge([{**r, "m": len(found)} for r in rows], self.confirmed, endpoint, check, stored=True)
        for op, outcome in self.ops.items():
            if outcome == OK and op not in found:
                check.fail("confirmed update missing", f"{op} in {self.graph} through {endpoint.url}")
            if outcome == REFUSED and op in found:
                check.fail("refused update applied", f"{op} in {self.graph} through {endpoint.url}")
        applied = sum(1 for op, outcome in self.ops.items() if outcome == UNKNOWN and op in found)
        return applied


class Ledger:
    """Two graphs that each commit replaces. One writer, so generations only grow."""

    def __init__(self, run, i, rows):
        self.a, self.b = f"{ROOT}{run}:ledger:{i}:a", f"{ROOT}{run}:ledger:{i}:b"
        self.predicate, self.rows = f"{ROOT}{run}:generation:{i}", rows
        self.lock = threading.Lock()
        self.outcomes, self.confirmed, self.times = {}, 0, []
        self.suspect = False  # to be inspected before the next commit

    def text(self, generation):
        def graph(name):
            return f"GRAPH <{name}> {{ " + " ".join(
                f"<{ROOT}row:{r}> <{self.predicate}> {generation} ." for r in range(self.rows)) + " }"
        return f"CLEAR SILENT GRAPH <{self.a}> ;\nCLEAR SILENT GRAPH <{self.b}> ;\nINSERT DATA {{ {graph(self.a)} {graph(self.b)} }}"

    def step(self, endpoint, check):
        generation = len(self.outcomes) + 1
        with self.lock:
            self.outcomes[generation] = UNKNOWN
        began = time.monotonic()
        outcome, detail = endpoint.update(self.text(generation))
        with self.lock:
            self.outcomes[generation] = outcome
            self.suspect |= outcome == UNKNOWN
            if outcome == OK:
                self.confirmed = generation
                self.times.append(time.monotonic() - began)
        check.sample(f"ledger updates {outcome}", detail) if outcome != OK else check.add("ledger updates ok")
        return outcome

    def query(self, every_graph):
        row = f"?s <{self.predicate}> ?v"
        where = (f"GRAPH ?g {{ {row} }}" if every_graph else
                 f"{{ GRAPH <{self.a}> {{ {row} }} }} UNION {{ GRAPH <{self.b}> {{ {row} }} }}")
        return f"SELECT (COUNT(*) AS ?n) (MIN(?v) AS ?lo) (MAX(?v) AS ?hi) WHERE {{ {where} }}"

    def read(self, endpoint, check, every_graph):
        with self.lock:
            confirmed = self.confirmed
        rows, why = endpoint.select(self.query(every_graph))
        if rows is None:
            return check.sample("reads refused or failed", why)
        check.add("reads checked")
        self.judge(rows, confirmed, endpoint, check)

    def wrong(self, rows, confirmed, endpoint):
        """Which guarantee the answer breaks, as (names, detail), or None."""
        row = rows[0] if rows else {}
        n, lo, hi = row.get("n", 0), row.get("lo"), row.get("hi")
        seen = f"{n} of {2 * self.rows} rows, generations {lo} to {hi}, in {self.a} and b through {endpoint.url}"
        if n != 2 * self.rows or lo != hi:
            return HALF, seen
        if lo < confirmed:
            return STALE, f"generation {confirmed} was confirmed before the read; saw {seen}"
        return None

    def inspect(self, endpoints, check, stop, seconds):
        """Checks the stored rows while nothing writes them. Wrong answers count once they last {seconds}."""
        self.suspect = False
        began, first_wrong, tries = time.monotonic(), None, 0
        while not stop.is_set():  # at the end of the run, verify() does the same
            endpoint = endpoints[tries % len(endpoints)]
            tries += 1
            rows, why = endpoint.select(self.query(tries % 2 == 0))
            now = time.monotonic()
            if rows is not None:
                problem = self.wrong(rows, self.confirmed, endpoint)
                if not problem:
                    return check.add("ledger checks before the next commit")
                first_wrong = first_wrong or now
                if now - first_wrong >= seconds:
                    names, seen = problem
                    check.add("ledger checks before the next commit")
                    return check.fail(names[1], f"still so {now - first_wrong:.0f} s later, with nothing writing there: {seen}")
            elif now - began > seconds + 180:
                return check.sample("ledger checks without an answer", why)
            stop.wait(0.5)

    def judge(self, rows, confirmed, endpoint, check, stored=False):
        problem = self.wrong(rows, confirmed, endpoint)
        if problem:
            self.suspect = True
            check.fail(problem[0][stored], problem[1])
            if problem[0] is HALF:
                return
        lo = rows[0]["lo"]
        seen = f"generation {lo} in {self.a} and b through {endpoint.url}"
        with self.lock:
            refused = self.outcomes.get(lo) == REFUSED
        if refused:
            check.fail("refused update applied", seen)

    def verify(self, endpoint, check):
        rows = final(endpoint, self.query(False))
        self.judge(rows, self.confirmed, endpoint, check, stored=True)
        return rows


def final(endpoint, text):
    """A query that must succeed, now that nothing else runs."""
    why = None
    for _ in range(12):
        rows, why = endpoint.select(text)
        if rows is not None:
            return rows
        time.sleep(5)
    raise Stop(f"{endpoint.url} still cannot answer: {why}")


class Workload:
    def __init__(self, options, run, endpoints, check):
        self.options, self.endpoints, self.check = options, endpoints, check
        self.counters = [CounterGraph(run, i) for i in range(options.counters)]
        self.ledgers = [Ledger(run, i, options.ledger_rows) for i in range(options.ledgers)]
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.in_flight = {}  # ledger number -> (endpoint number, start)
        self.fatal = None

    def create(self):
        for text, what in [(c.create(), c.graph) for c in self.counters]:
            outcome, detail = self.endpoints[0].update(text)
            if outcome != OK:
                raise Stop(f"Could not create {what}: {detail}")
        for ledger in self.ledgers:
            if ledger.step(self.endpoints[0], self.check) != OK:
                raise Stop(f"Could not create {ledger.a}: {self.check.samples}")

    def guard(self, body, *args):
        try:
            while not self.stop.is_set():
                body(*args)
        except Exception as e:  # a worker must never stop without the run noticing
            self.fatal = self.fatal or e
            self.stop.set()

    def count(self, worker, rng):
        rng.choice(self.counters).step(rng.choice(self.endpoints), worker, self.check)
        self.stop.wait(rng.uniform(0, 0.2))

    def ledger(self, number, rng):
        if self.ledgers[number].suspect:
            self.ledgers[number].inspect(self.endpoints, self.check, self.stop, self.options.lease)
            if self.stop.is_set():
                return  # leave the rows as they are for the final check
        i = rng.randrange(len(self.endpoints))
        with self.lock:
            self.in_flight[number] = (i, time.monotonic())
        try:
            self.ledgers[number].step(self.endpoints[i], self.check)
        finally:
            with self.lock:
                del self.in_flight[number]
        self.stop.wait(rng.uniform(0, 0.5))

    def read(self, rng):
        rng.choice(self.counters + self.ledgers).read(rng.choice(self.endpoints), self.check, rng.random() < 0.3)
        self.stop.wait(rng.uniform(0, 0.05))

    def start(self):
        jobs = [(self.count, w, random.Random(f"{self.options.seed}c{w}")) for w in range(self.options.writers)]
        jobs += [(self.ledger, n, random.Random(f"{self.options.seed}l{n}")) for n in range(len(self.ledgers))]
        jobs += [(self.read, random.Random(f"{self.options.seed}r{r}")) for r in range(self.options.readers)]
        self.threads = [threading.Thread(target=self.guard, args=job, daemon=True) for job in jobs]
        for t in self.threads:
            t.start()

    def finish(self):
        self.stop.set()
        for t in self.threads:
            t.join()
        if self.fatal:
            raise self.fatal

    def wait_mid_commit(self, rng, seconds=30):
        """Waits for a random moment inside a ledger commit. Returns the endpoint it runs on, or None."""
        end = time.monotonic() + seconds
        last = {}
        while time.monotonic() < end and not self.stop.is_set():
            with self.lock:
                running = dict(self.in_flight)
            for number, (i, began) in running.items():
                if last.get(number) == began:
                    continue
                last[number] = began
                times = self.ledgers[number].times[-50:]
                self.stop.wait(max(0.0, began + rng.uniform(0.05, 0.9) * (statistics.median(times) if times else 0.5)
                                   - time.monotonic()))
                with self.lock:
                    if self.in_flight.get(number) == (i, began):
                        return i
            time.sleep(0.002)
        return None


class Faults:
    def __init__(self, options, workload, servers, tablets):
        self.options, self.workload, self.servers, self.tablets = options, workload, servers, tablets
        self.rng = random.Random(f"{options.seed}faults")
        self.history, self.fatal = [], None
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.kinds = (["kill endpoint", "freeze endpoint"] if servers else []) + \
                     (["kill tablet server"] if tablets else []) + \
                     [f"command: {c}" for c in options.fault_cmd]

    def run(self):
        order = []
        try:
            # The first one comes early, so that a short run has every kind.
            while self.kinds and not self.workload.stop.wait(
                    self.rng.uniform(0.6, 1.4) * self.options.fault_every if self.history else 5):
                if not order:
                    order = self.rng.sample(self.kinds, len(self.kinds))
                self.inject(order.pop())
        except Exception as e:
            self.fatal = e
            self.workload.stop.set()

    def inject(self, kind):
        stop = self.workload.stop
        i = self.workload.wait_mid_commit(self.rng)
        if stop.is_set():
            return
        entry = {"kind": kind, "at": time.strftime("%H:%M:%S"), "during_commit": i is not None}
        self.history.append(entry)
        began = time.monotonic()
        if kind == "kill endpoint":
            server = self.servers[self.rng.randrange(len(self.servers)) if i is None else i]
            server.kill()
            entry["target"] = server.endpoint.url
            log(f"Killed {server.endpoint.url}" + (" during a commit" if i is not None else ""))
            stop.wait(2)
            server.start()
            server.wait_ready(self.options.start_timeout)
        elif kind == "freeze endpoint":
            server = self.servers[self.rng.randrange(len(self.servers)) if i is None else i]
            entry["target"] = server.endpoint.url
            seconds = self.options.lease * 1.5
            log(f"Freezing {server.endpoint.url} for {seconds:.0f} s, longer than its lock"
                + (", during a commit" if i is not None else ""))
            server.freeze(seconds, stop)
        elif kind == "kill tablet server":
            pod = self.rng.randrange(self.tablets.replicas)
            entry["target"] = f"{self.tablets.name}-{pod}"
            log(f"Killing pod {entry['target']}" + (" during a commit" if i is not None else ""))
            self.tablets.kill(pod)
        else:
            command = kind.split(": ", 1)[1]
            log(f"Running: {command}")
            # The person running the test wrote this command.
            entry["exit"] = subprocess.run(command, shell=True, timeout=600).returncode
        entry["seconds"] = round(time.monotonic() - began, 1)


def preflight(options, endpoints, run):
    dates = []
    for e in endpoints:
        s = e.tx_status()
        if not s:
            raise Stop(f"{e.url} does not answer")
        if not s["enabled"] or not s["journal"] or s["locking"] == "none":
            raise Stop(f"{e.url} must run with tripatha.tx.enabled=true, journal=true and locking=graph or subject; it has {s}")
        if s["date"]:
            dates.append(parsedate_to_datetime(s["date"]).timestamp() - time.time())
        if s["snapshots"]:
            log(f"Note: {e.url} uses a store with snapshots (RocksDB), so this run says nothing about a cluster")
    if dates and max(dates) - min(dates) > 3:
        log(f"Warning: the endpoints' clocks differ by about {max(dates) - min(dates):.0f} s. "
            "Locks expire by the clock: keep them within a small part of tripatha.tx.lock-lease")
    graph = f"{ROOT}{run}:probe"
    outcome, detail = endpoints[0].update(f"INSERT DATA {{ GRAPH <{graph}> {{ <{graph}> <{ROOT}value> 1 }} }}")
    if outcome != OK:
        raise Stop(f"{endpoints[0].url} cannot write: {detail}")
    for e in endpoints:
        if not final(e, f"SELECT ?o WHERE {{ GRAPH <{graph}> {{ ?s ?p ?o }} }}"):
            raise Stop(f"{e.url} does not see what {endpoints[0].url} wrote: all must use one store and table prefix")


def settle(options, endpoints, check):
    """Waits until crashed commits are recovered."""
    limit = options.lease + options.recovery + 120
    end = time.monotonic() + limit
    clear = 0
    while time.monotonic() < end:
        states = [e.tx_status() for e in endpoints]
        clear = clear + 1 if all(s and s["pending"] == 0 for s in states) else 0
        if clear == 3:
            return
        time.sleep(2)
    check.fail("crashed commit never recovered", f"still pending {limit:.0f} s after the last fault: "
               + json.dumps([s and s["entries"][:3] for s in states]))


def verify(workload, endpoints, check, workers):
    applied = 0
    for e in endpoints:
        applied = sum(c.verify(e, check, workers) for c in workload.counters)
        for ledger in workload.ledgers:
            ledger.verify(e, check)
    unknown = sum(o == UNKNOWN for c in workload.counters for o in c.ops.values())
    return unknown, applied


def load(endpoint, graph, first, count):
    body = "".join(f"<{ROOT}item:{i}> <{ROOT}payload> \"{i}\" .\n" for i in range(first, first + count)).encode()
    status, _, answer = endpoint.request("POST", "/sparql/data?graph=" + quote(graph, safe=""), body,
                                         {"Content-Type": "application/n-triples"}, 1800)
    if status not in (200, 201, 204):
        raise Stop(f"Loading {graph} failed: HTTP {status}: {answer[:300].decode(errors='replace')}")


def load_graph(endpoint, graph, total):
    began = time.monotonic()
    for first in range(0, total, 100_000):
        load(endpoint, graph, first, min(100_000, total - first))
    return time.monotonic() - began


def time_drop(options, run, endpoints, check):
    """DROP GRAPH as one transaction, while other endpoints read that graph and another one."""
    writer, reader = endpoints[0], endpoints[-1]
    graph, other, filler = f"{ROOT}{run}:drop", f"{ROOT}{run}:other", f"{ROOT}filler"
    if options.store_triples:
        done = f"{filler} {options.store_triples}"
        if not final(reader, f"SELECT ?s WHERE {{ GRAPH <{ROOT}filler-done> {{ ?s <{ROOT}value> \"{done}\" }} }}"):
            log(f"Loading {options.store_triples:,} other triples; later runs reuse them")
            load_graph(writer, filler, options.store_triples)
            writer.update(f"INSERT DATA {{ GRAPH <{ROOT}filler-done> {{ <{filler}> <{ROOT}value> \"{done}\" }} }}")
    log(f"Loading the {options.drop_triples:,}-triple graph to drop")
    loaded = load_graph(writer, graph, options.drop_triples)
    load(writer, other, 0, 1)
    picks = [i * (options.drop_triples - 1) // 19 for i in range(20)] if options.drop_triples >= 20 else [0]
    values = " ".join(f"<{ROOT}item:{i}>" for i in sorted(set(picks)))
    wanted = len(set(picks))
    probe = f"SELECT (COUNT(*) AS ?n) WHERE {{ VALUES ?s {{ {values} }} GRAPH <{graph}> {{ ?s <{ROOT}payload> ?o }} }}"
    if final(reader, probe)[0]["n"] != wanted:
        raise Stop("The loaded graph is not complete")
    done, seen, others = threading.Event(), Counter(), []

    def watch():
        while not done.is_set():
            rows, _ = reader.select(probe)
            if rows is None:
                seen["refused"] += 1
            elif rows[0]["n"] in (0, wanted):
                seen["whole" if rows[0]["n"] else "gone"] += 1
            else:
                check.fail(HALF[False], f"{rows[0]['n']} of {wanted} sampled triples during DROP GRAPH")

    def watch_other():
        while not done.is_set():
            began = time.monotonic()
            rows, why = reader.select(f"SELECT ?o WHERE {{ GRAPH <{other}> {{ ?s ?p ?o }} }}")
            if rows is None:
                seen["other graph refused"] += 1
            else:
                others.append((time.monotonic() - began) * 1000)
            done.wait(0.05)

    threads = [threading.Thread(target=t, daemon=True) for t in (watch, watch_other)]
    for t in threads:
        t.start()
    log("Dropping it")
    began = time.monotonic()
    outcome, detail = writer.update(f"DROP GRAPH <{graph}>", 7200)
    seconds = time.monotonic() - began
    done.set()
    for t in threads:
        t.join()
    if outcome != OK:
        raise Stop(f"DROP GRAPH did not succeed after {seconds:.1f} s: {detail}")
    if final(reader, probe)[0]["n"]:
        check.fail("confirmed update missing", "triples left after a confirmed DROP GRAPH")
    return {"triples": options.drop_triples, "other_triples": options.store_triples, "load_seconds": round(loaded, 1),
            "drop_seconds": round(seconds, 1), "reads_of_that_graph": dict(seen),
            "other_graph_reads": len(others), "other_graph_ms_p50": round(percentile(others, 50), 1) if others else None,
            "other_graph_ms_max": round(max(others), 1) if others else None}


def time_reads(options, workload, on, off):
    """The same small queries with and without consistent reads, one after the other."""
    c = workload.counters[0]
    queries = {"one triple, named graph": f"SELECT ?n WHERE {{ GRAPH <{c.graph}> {{ <{c.node}> <{ROOT}value> ?n }} }}",
               "one subject, every graph": f"SELECT ?n WHERE {{ GRAPH ?g {{ <{c.node}> <{ROOT}value> ?n }} }}"}
    result = {}
    for name, text in queries.items():
        took = {"on": [], "off": []}
        for i in range(options.latency_requests + 20):
            for label, endpoint in (("on", on), ("off", off)):
                if endpoint:
                    began = time.monotonic()
                    rows, why = endpoint.select(text)
                    if rows is None:
                        raise Stop(f"A query failed while timing: {why}")
                    if i >= 20:  # warm-up
                        took[label].append((time.monotonic() - began) * 1000)
        result[name] = {label: {"p50_ms": round(percentile(v, 50), 2), "p95_ms": round(percentile(v, 95), 2)}
                        for label, v in took.items() if v}
    return result


def clean(endpoints, run, workload):
    graphs = [c.graph for c in workload.counters] + [g for x in workload.ledgers for g in (x.a, x.b)]
    for g in graphs + [f"{ROOT}{run}:{n}" for n in ("probe", "other", "drop")]:
        outcome, detail = endpoints[0].update(f"DROP SILENT GRAPH <{g}>", 7200)
        if outcome != OK:
            log(f"Could not remove {g}: {detail}")


def verdict(options, check, faults, unknown):
    """(exit code, reasons)"""
    if check.broken:
        return 1, [f"{kind}: {n}" for kind, n in check.kinds.items()]
    reasons = []
    if not check.count["counter updates ok"] or not check.count["ledger updates ok"] or not check.count["reads checked"]:
        reasons.append("too few updates or reads succeeded")
    missing = [k for k in faults.kinds if not any(h["kind"] == k for h in faults.history)]
    if missing:
        reasons.append("never injected: " + ", ".join(missing) + " (use a longer --duration)")
    if not faults.kinds:
        reasons.append("no faults were injected (use --launch, --kill-tservers or --fault-cmd)")
    elif not any(h["during_commit"] for h in faults.history):
        reasons.append("no fault hit a running commit (use more --ledger-rows)")
    return (2 if reasons else 0), reasons


def parse(argv):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--launch", metavar="COMMAND", help="command that starts one endpoint; ports and transaction settings are added")
    where.add_argument("--url", action="append", help="a running endpoint, without /sparql; give each one")
    p.add_argument("--servers", type=int, default=3, help="endpoints to launch (default 3)")
    p.add_argument("--port", type=int, default=18080, help="first port to use (default 18080)")
    p.add_argument("--table-prefix", default="txtest_", help="tables for launched endpoints (default txtest_)")
    p.add_argument("--duration", type=float, default=900, help="seconds of load with faults (default 900)")
    p.add_argument("--fault-every", type=float, default=45, help="average seconds between faults (default 45)")
    p.add_argument("--kill-tservers", action="store_true", help="also delete Accumulo tablet server pods, one at a time")
    p.add_argument("--kube-context")
    p.add_argument("--namespace", default="accumulo")
    p.add_argument("--statefulset", default="accumulo-tserver")
    p.add_argument("--fault-cmd", action="append", default=[], help="shell command to run as a fault; may be repeated")
    p.add_argument("--writers", type=int, default=8, help="clients that update counters (default 8)")
    p.add_argument("--readers", type=int, default=6)
    p.add_argument("--counters", type=int, default=6, help="counter graphs (default 6)")
    p.add_argument("--ledgers", type=int, default=2, help="pairs of graphs that are replaced (default 2)")
    p.add_argument("--ledger-rows", type=int, default=2000, help="rows in each ledger graph (default 2000)")
    p.add_argument("--lease", type=float, default=10, help="tripatha.tx.lock-lease in seconds (default 10; with --url, give the real one)")
    p.add_argument("--recovery", type=float, default=15, help="tripatha.tx.recovery-interval in seconds (default 15)")
    p.add_argument("--drop-triples", type=int, default=1_000_000, help="size of the graph to drop; 0 skips it")
    p.add_argument("--store-triples", type=int, default=0, help="other triples to load first; 9000000 matches the 10M store of ARCH.md 20.8")
    p.add_argument("--latency-requests", type=int, default=300, help="timed queries of each kind; 0 skips them")
    p.add_argument("--start-timeout", type=float, default=180)
    p.add_argument("--timeout", type=float, default=180, help="client timeout in seconds (default 180)")
    p.add_argument("--seed", default="1", help="same seed = same choices, though not the same timing")
    p.add_argument("--smoke", action="store_true", help="short run: 90 s of load, small graphs")
    p.add_argument("--keep", action="store_true", help="leave the test graphs in the store")
    p.add_argument("--out", type=Path, help="directory for logs and report.json (default cluster-tx-reports/RUN: not under target/, which mvn clean deletes)")
    o = p.parse_args(argv)
    if o.smoke:
        o.duration, o.fault_every, o.ledger_rows, o.drop_triples = min(o.duration, 90), 12, min(o.ledger_rows, 500), min(o.drop_triples, 20_000)
        o.latency_requests = min(o.latency_requests, 50)
    if 2 * o.ledger_rows + 2 > 99_000:
        p.error("--ledger-rows is too large for one transaction (tripatha.tx.max-buffer)")
    if min(o.servers, o.writers, o.readers, o.counters, o.ledgers, o.ledger_rows) < 1:
        p.error("servers, writers, readers, counters, ledgers and ledger rows must be at least 1")
    return o


def main(argv=None):
    options = parse(argv)
    run = time.strftime("%m%d%H%M%S-") + uuid.uuid4().hex[:6]
    out = options.out or Path("cluster-tx-reports") / run
    out.mkdir(parents=True, exist_ok=True)
    key, check = os.environ.get("TRIPATHA_API_KEY"), Check()
    report = {"run": run, "options": {k: str(v) if isinstance(v, Path) else v for k, v in vars(options).items() if k != "launch"}}
    servers, plain, code = [], None, 2
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(2))
    try:
        tablets = TabletServers(options.kube_context, options.namespace, options.statefulset) if options.kill_tservers else None
        if options.launch:
            command = shlex.split(options.launch)
            settings = [f"--tripatha.table-prefix={options.table_prefix}", "--tripatha.tx.enabled=true",
                        f"--tripatha.tx.lock-lease={options.lease:g}s", f"--tripatha.tx.recovery-interval={options.recovery:g}s"]
            servers = [LocalServer(command, options.port + i, settings, out, key, options.timeout) for i in range(options.servers)]
            log(f"Starting {len(servers)} endpoint(s) on tables {options.table_prefix}*; logs in {out}")
            for s in servers:  # one at a time: the first creates the tables
                s.start()
                s.wait_ready(options.start_timeout)
        endpoints = [s.endpoint for s in servers] or [Endpoint(u, key, options.timeout) for u in options.url]
        preflight(options, endpoints, run)

        workload = Workload(options, run, endpoints, check)
        workload.create()
        faults = Faults(options, workload, servers, tablets)
        log(f"Running {options.duration:.0f} s of load. Faults: {', '.join(faults.kinds) or 'none'}")
        workload.start()
        faults.thread.start()
        end = time.monotonic() + options.duration
        while not workload.stop.wait(min(30, max(0.1, end - time.monotonic()))) and time.monotonic() < end:
            n = check.count
            log(f"{n['counter updates ok'] + n['ledger updates ok']:,} updates, {n['reads checked']:,} reads checked, "
                f"{len(faults.history)} faults, {sum(check.kinds.values())} broken guarantees")
        workload.stop.set()
        faults.thread.join()  # brings back whatever the last fault stopped
        workload.finish()
        if faults.fatal:
            raise faults.fatal

        log("Load stopped. Waiting for recovery, then checking every update")
        settle(options, endpoints, check)
        unknown, applied = verify(workload, endpoints, check, options.writers)
        commits = [t for x in workload.ledgers for t in x.times]
        report.update(faults=faults.history, counts=dict(check.count), samples=check.samples, unknown_counter_updates=unknown,
                      unknown_counter_updates_applied=applied,
                      ledger_commit_seconds={"p50": round(percentile(commits, 50), 3), "max": round(max(commits), 3)} if commits else None)
        code, reasons = verdict(options, check, faults, unknown)
        report["result"], report["reasons"] = ("passed", "broken", "inconclusive")[code], reasons
        if options.drop_triples:
            report["drop"] = time_drop(options, run, endpoints, check)
        if options.latency_requests:
            if servers and tablets_like(endpoints[0]):
                plain = LocalServer(command, options.port + len(servers), settings + ["--tripatha.tx.consistent-reads=false"],
                                    out, key, options.timeout)
                plain.start()
                plain.wait_ready(options.start_timeout)
            report["reads"] = time_reads(options, workload, endpoints[0], plain and plain.endpoint)
        code, reasons = verdict(options, check, faults, unknown)  # the drop is checked too
        report["result"], report["reasons"] = ("passed", "broken", "inconclusive")[code], reasons
        if not options.keep:
            log("Removing the test graphs")
            clean(endpoints, run, workload)
    except Stop as e:
        code = 1 if check.broken else 2
        report.update(result="broken" if check.broken else "stopped", reasons=[str(e)])
    except KeyboardInterrupt:
        code = 1 if check.broken else 2
        report.update(result="broken" if check.broken else "stopped", reasons=["interrupted"])
    finally:
        for s in servers + ([plain] if plain else []):
            s.close()
        report["broken"] = check.broken
        report["only_reads_were_wrong"] = "counts" in report and bool(check.kinds) and set(check.kinds) <= {HALF[0], STALE[0]}
        report["broken_counts"] = dict(check.kinds)
        (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    show(report, out)
    return code


def tablets_like(endpoint):
    """Whether consistent reads apply: only a store without snapshots uses them."""
    s = endpoint.tx_status()
    return bool(s) and not s["snapshots"]


def show(report, out):
    print()
    print({"passed": "PASSED: no guarantee was broken.", "broken": "BROKEN: at least one guarantee failed.",
           "inconclusive": "INCONCLUSIVE: nothing was broken, but the run proved too little.",
           "stopped": "STOPPED: the test could not finish."}[report["result"]])
    for reason in report["reasons"]:
        print(f"  - {reason}")
    if report["only_reads_were_wrong"]:
        print("  Only reads during the load were wrong. Every check of the stored data passed.")
    if "counts" in report:
        c = report["counts"]
        for kind in ("counter", "ledger"):
            print(f"  {kind} updates: {c.get(kind + ' updates ok', 0):,} confirmed, {c.get(kind + ' updates refused', 0):,} refused, "
                  f"{c.get(kind + ' updates unknown', 0):,} with an unknown outcome")
        print(f"  unknown counter updates that were applied: {report['unknown_counter_updates_applied']} of {report['unknown_counter_updates']}, none twice"
              if not report["broken"] else "  see report.json for each broken guarantee")
        print(f"  reads: {c.get('reads checked', 0):,} checked, {c.get('reads refused or failed', 0):,} refused or failed")
        print(f"  faults: {len(report['faults'])}, {sum(f['during_commit'] for f in report['faults'])} during a commit "
              f"({', '.join(f'{n} x {k}' for k, n in Counter(f['kind'] for f in report['faults']).items())})")
        print(f"  ledgers checked again before the next commit, after an unknown outcome or a wrong read: "
              f"{c.get('ledger checks before the next commit', 0):,}")
        if report["ledger_commit_seconds"]:
            print(f"  replacing two graphs took {report['ledger_commit_seconds']['p50']} s (median), {report['ledger_commit_seconds']['max']} s at most")
    if "drop" in report:
        d = report["drop"]
        print(f"  DROP GRAPH of {d['triples']:,} triples, next to {d['other_triples']:,} others: {d['drop_seconds']} s; "
              f"another graph answered in {d['other_graph_ms_p50']} ms (median), {d['other_graph_ms_max']} ms at most")
    for name, r in report.get("reads", {}).items():
        print(f"  {name}: " + ", ".join(f"{v['p50_ms']} ms median / {v['p95_ms']} ms p95 with consistent reads {k}" for k, v in r.items()))
    print(f"  Details: {out / 'report.json'}")


if __name__ == "__main__":
    sys.exit(main())
