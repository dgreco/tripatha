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
"""Checks that cluster-tx-test.py passes a correct store and catches a broken one. Needs no Tripatha.

The endpoints are stand-ins (this file, started with --serve) that share an SQLite database and
answer only the requests the test sends. Each --bug breaks one guarantee. Takes about 2 minutes.
"""

import json
import random
import re
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

INT = "http://www.w3.org/2001/XMLSchema#integer"


def serve(port, path, bug):
    def connect():
        db = sqlite3.connect(path, timeout=60, isolation_level=None)
        db.execute("PRAGMA journal_mode=WAL")
        return db

    connect().execute("CREATE TABLE IF NOT EXISTS t(g, s, p, o)")
    hit = lambda: random.random() < 0.05

    def update(db, text):
        begin, commit = (lambda: db.execute("BEGIN IMMEDIATE")), (lambda: db.execute("COMMIT"))
        if text.startswith("DELETE"):
            graph, node, value = re.search(r"GRAPH <(.*?)> \{ <(.*?)> <(.*?)>", text).groups()
            op, by, worker = re.search(r"\?new \. <(.*?)> <(.*?)> \"(.*?)\"", text).groups()
            read = "SELECT o FROM t WHERE g=? AND s=? AND p=?"
            late = bug == "lost" and hit()
            if late:  # reads before it holds the lock
                old = db.execute(read, (graph, node, value)).fetchone()[0]
                time.sleep(0.05)
            begin()
            if not late:
                old = db.execute(read, (graph, node, value)).fetchone()[0]
            db.execute("UPDATE t SET o=? WHERE g=? AND s=? AND p=?", (old + (2 if bug == "twice" and hit() else 1), graph, node, value))
            db.execute("INSERT INTO t VALUES(?,?,?,?)", (graph, op, by, worker))
            commit()
            return 409 if bug == "refused" and hit() else 204
        graphs = re.findall(r"(?:CLEAR|DROP)(?: SILENT)? GRAPH <(.*?)>", text)
        data = text[text.index("INSERT DATA"):] if "INSERT DATA" in text else ""
        rows = [(g, s, p, int(o) if o.isdigit() else o.strip('"')) for g, body in re.findall(r"GRAPH <(.*?)> \{(.*?)\}", data)
                for s, p, o in re.findall(r"<(.*?)> <(.*?)> (\"[^\"]*\"|\d+)", body)]
        begin()
        replaced = db.executemany("DELETE FROM t WHERE g=?", [(g,) for g in graphs]).rowcount > 0
        if bug == "recovery" and replaced and rows and random.random() < 0.3:  # recovered without its rows
            commit()
            return 503
        if graphs and rows:
            if bug == "torn":
                Path(f"{path}.torn").write_text(f"{rows[0][2]}\t{time.time() + 0.05}\n")
            time.sleep(0.05)  # long enough to be hit by a fault
        db.executemany("INSERT INTO t VALUES(?,?,?,?)", rows)
        commit()
        return 204

    def query(db, text):
        graph = (re.search(r"GRAPH <(.*?)>", text) or re.search(r"\?g = <(.*?)>", text) or [None, None])[1]
        if "MIN(?v)" in text:
            predicate = re.search(r"\?s <(.*?)>", text)[1]
            if bug == "torn":
                try:
                    p_torn, until = Path(f"{path}.torn").read_text().strip().split("\t")
                    if p_torn == predicate and time.time() < float(until):
                        return [{"n": 0}]
                except (OSError, ValueError):
                    pass
            n, lo, hi = db.execute("SELECT COUNT(*), MIN(o), MAX(o) FROM t WHERE p=?", (predicate,)).fetchone()
            return [{"n": n, "lo": lo, "hi": hi} if n else {"n": 0}]
        if "COUNT(?op)" in text:
            node, value, by = re.search(r"<(\S*?)> <(\S*?)> \?n OPTIONAL \{ \?op <(.*?)>", text).groups()
            return [{"n": n, "m": m} for n, m in db.execute(
                "SELECT o, (SELECT COUNT(*) FROM t WHERE g=?1 AND p=?2) FROM t WHERE g=?1 AND s=?3 AND p=?4", (graph, by, node, value))]
        if "VALUES" in text:
            wanted = re.findall(r"<(.*?)>", re.search(r"VALUES \?s \{(.*?)\}", text)[1])
            return [{"n": db.execute(f"SELECT COUNT(*) FROM t WHERE g=? AND s IN ({','.join('?' * len(wanted))})", [graph] + wanted).fetchone()[0]}]
        name = re.search(r"SELECT \?(\w+)", text)[1]
        s, p, o = re.search(r"\{ (\S+) (\S+) (\S+) \}", text).groups()
        sql, args = "SELECT s, p, o FROM t WHERE 1", []
        for column, term in (("g", f"<{graph}>" if graph else "?g"), ("s", s), ("p", p), ("o", o)):
            if not term.startswith("?"):
                sql += f" AND {column}=?"
                args.append(term.strip('<>"'))
        return [{name: row[(s, p, o).index("?" + name)]} for row in db.execute(sql, args)]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def answer(self, status, value=None):
            body = json.dumps(value).encode() if value is not None else b""
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self.answer(200, {"enabled": True, "journal": True, "locking": "graph", "snapshots": False, "pending": 0, "expired": 0, "entries": []})

        def do_POST(self):
            text = self.rfile.read(int(self.headers["Content-Length"])).decode()
            db = connect()
            try:
                if self.path.startswith("/sparql/data"):
                    graph = parse_qs(urlsplit(self.path).query)["graph"][0]
                    db.execute("BEGIN IMMEDIATE")
                    db.executemany("INSERT INTO t VALUES(?,?,?,?)", ((graph, *m) for m in re.findall(r'<(.*?)> <(.*?)> "(.*?)"', text)))
                    db.execute("COMMIT")
                    self.answer(200, {})
                elif self.headers["Content-Type"] == "application/sparql-update":
                    self.answer(update(db, text))
                else:
                    if bug == "stale" and hit():  # an answer that was right when the query arrived a moment ago
                        db.execute("BEGIN")
                        db.execute("SELECT COUNT(*) FROM t").fetchone()
                        rows = Handler.old.get(text.split("\n#")[0]) or query(db, text)
                        db.execute("COMMIT")
                    else:
                        rows = query(db, text)
                        Handler.old.setdefault(text.split("\n#")[0], rows)
                    self.answer(200, {"results": {"bindings": [
                        {k: {"type": "literal", "value": str(v), **({"datatype": INT} if isinstance(v, int) else {})} for k, v in row.items()} for row in rows]}})
            finally:
                db.close()

    Handler.old = {}
    ThreadingHTTPServer.request_queue_size = 64
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


class ClusterTxTest(unittest.TestCase):
    port = 19100

    def check(self, bug, *more):
        ClusterTxTest.port += 10
        with tempfile.TemporaryDirectory() as d:
            command = shlex.join([sys.executable, __file__, "--serve", f"{d}/store", bug])
            r = subprocess.run([sys.executable, str(Path(__file__).with_name("cluster-tx-test.py")), "--launch", command, "--servers", "3",
                                "--port", str(self.port), "--duration", "12", "--fault-every", "3", "--lease", "1", "--recovery", "1",
                                "--ledger-rows", "50", "--drop-triples", "2000", "--latency-requests", "5", "--out", f"{d}/out", *more],
                               capture_output=True, text=True, timeout=300)
            return r.returncode, json.loads(Path(f"{d}/out/report.json").read_text()), r.stdout + r.stderr

    def test_correct_store_passes_while_endpoints_are_killed_and_frozen(self):
        code, report, text = self.check("none")
        self.assertEqual((0, "passed"), (code, report["result"]), text)
        self.assertEqual({"kill endpoint", "freeze endpoint"}, {f["kind"] for f in report["faults"]})
        self.assertEqual(2000, report["drop"]["triples"])

    def test_each_broken_guarantee_is_reported(self):
        for bug, kind in (("torn", "half-applied commit visible"), ("lost", "lost update"), ("twice", "update applied twice"),
                          ("refused", "refused update applied"), ("stale", "confirmed update not visible"),
                          ("recovery", "half-applied commit left in the store")):
            with self.subTest(bug):
                code, report, text = self.check(bug)
                self.assertEqual(1, code, text)
                self.assertIn(kind, report["broken_counts"])
                if bug != "stale":  # its last answers are wrong too, as wrong data would look
                    self.assertEqual(bug == "torn", report["only_reads_were_wrong"], text)

    def test_a_run_too_short_for_any_fault_is_not_a_pass(self):
        code, report, text = self.check("none", "--duration", "2")
        self.assertEqual((2, "inconclusive"), (code, report["result"]), text)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--serve"]:
        serve(int(next(a for a in sys.argv if a.startswith("--server.port=")).split("=")[1]), sys.argv[2], sys.argv[3])
    else:
        unittest.main()
