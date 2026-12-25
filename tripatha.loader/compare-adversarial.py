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
#
"""Adversarial SPARQL 1.1 complex query benchmark across 5 single-instance engines on WatDiv SF1000.

Exercises query shapes absent from WatDiv's BGP-only templates:
  A01  Sequence + inverse property path (/ and ^)
  A02  Recursive property path (+) from a bounded seed
  A03  Cyclic 3-way triangle join (friendOf / likes / subscribes)
  A04  4-branch OPTIONAL + COALESCE + BIND
  A05  FILTER NOT EXISTS anti-join
  A06  MINUS anti-join
  A07  High-cardinality GROUP BY + COUNT(DISTINCT) + HAVING + ORDER BY LIMIT
  A08  Nested SELECT DISTINCT subquery + UNION + FILTER EXISTS
  A09  Numeric range FILTER + ORDER BY DESC LIMIT
  A10  Multi-pattern star COUNT(DISTINCT) aggregation
"""

import argparse
import http.client
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time
import urllib.parse

QUERIES = [
    (
        "A01-path-seq-inv",
        """SELECT DISTINCT ?u2 WHERE {
  <http://db.uwaterloo.ca/~galuc/wsdbm/Website4636> ^<http://db.uwaterloo.ca/~galuc/wsdbm/subscribes>/<http://db.uwaterloo.ca/~galuc/wsdbm/likes>/^<http://db.uwaterloo.ca/~galuc/wsdbm/likes> ?u2 .
  ?u2 <http://schema.org/nationality> <http://db.uwaterloo.ca/~galuc/wsdbm/Country13> .
}""",
    ),
    (
        "A02-path-plus",
        """SELECT DISTINCT ?x WHERE {
  <http://db.uwaterloo.ca/~galuc/wsdbm/Website4636> (^<http://db.uwaterloo.ca/~galuc/wsdbm/subscribes>)+ ?u .
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/likes>/<http://db.uwaterloo.ca/~galuc/wsdbm/hasGenre>/<http://ogp.me/ns#tag> ?x .
}""",
    ),
    (
        "A03-cyclic-triangle",
        """SELECT ?u ?p ?r WHERE {
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/likes> ?p .
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/subscribes> <http://db.uwaterloo.ca/~galuc/wsdbm/Website4636> .
  ?p <http://purl.org/stuff/rev#hasReview> ?r .
  ?r <http://purl.org/stuff/rev#reviewer> ?u .
}""",
    ),
    (
        "A04-deep-optional",
        """SELECT ?p (COALESCE(?cap, ?desc, "none") AS ?label) ?tr ?kw ?hp WHERE {
  ?p <http://ogp.me/ns#tag> <http://db.uwaterloo.ca/~galuc/wsdbm/Topic102> .
  OPTIONAL { ?p <http://schema.org/caption> ?cap }
  OPTIONAL { ?p <http://schema.org/description> ?desc }
  OPTIONAL { ?p <http://schema.org/trailer> ?tr }
  OPTIONAL { ?p <http://schema.org/keywords> ?kw }
  OPTIONAL { ?p <http://xmlns.com/foaf/homepage> ?hp }
}""",
    ),
    (
        "A05-not-exists",
        """SELECT ?u ?p WHERE {
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/likes> <http://db.uwaterloo.ca/~galuc/wsdbm/Product0> .
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/makesPurchase> ?p .
  FILTER NOT EXISTS {
    ?r <http://purl.org/stuff/rev#reviewer> ?u .
    <http://db.uwaterloo.ca/~galuc/wsdbm/Product0> <http://purl.org/stuff/rev#hasReview> ?r .
  }
}""",
    ),
    (
        "A06-minus",
        """SELECT ?o ?p WHERE {
  ?o <http://schema.org/eligibleRegion> <http://db.uwaterloo.ca/~galuc/wsdbm/Country5> .
  ?o <http://purl.org/goodrelations/includes> ?p .
  ?p <http://ogp.me/ns#tag> <http://db.uwaterloo.ca/~galuc/wsdbm/Topic102> .
  MINUS {
    ?p <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://db.uwaterloo.ca/~galuc/wsdbm/ProductCategory2> .
  }
}""",
    ),
    (
        "A07-groupby-having",
        """SELECT ?ret (COUNT(?o) AS ?offers) (COUNT(DISTINCT ?p) AS ?prods) WHERE {
  ?o <http://schema.org/eligibleRegion> <http://db.uwaterloo.ca/~galuc/wsdbm/Country5> .
  ?ret <http://purl.org/goodrelations/offers> ?o .
  ?o <http://purl.org/goodrelations/includes> ?p .
}
GROUP BY ?ret
HAVING (COUNT(?o) > 10)
ORDER BY DESC(?offers) ?ret
LIMIT 20""",
    ),
    (
        "A08-subquery-union",
        """SELECT ?u ?nat WHERE {
  {
    SELECT DISTINCT ?u WHERE {
      { ?u <http://db.uwaterloo.ca/~galuc/wsdbm/subscribes> <http://db.uwaterloo.ca/~galuc/wsdbm/Website4636> }
      UNION
      { ?u <http://db.uwaterloo.ca/~galuc/wsdbm/likes> <http://db.uwaterloo.ca/~galuc/wsdbm/Product0> .
        ?u <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://db.uwaterloo.ca/~galuc/wsdbm/Role2> }
    }
  }
  ?u <http://schema.org/nationality> ?nat .
  FILTER EXISTS { ?u <http://db.uwaterloo.ca/~galuc/wsdbm/makesPurchase> ?pur }
}""",
    ),
    (
        "A09-range-sort",
        """SELECT ?o ?price WHERE {
  ?o <http://schema.org/eligibleRegion> <http://db.uwaterloo.ca/~galuc/wsdbm/Country5> .
  ?o <http://purl.org/goodrelations/price> ?price .
  FILTER(?price >= 50 && ?price <= 500)
}
ORDER BY DESC(?price) ?o
LIMIT 50""",
    ),
    (
        "A10-count-distinct",
        """SELECT (COUNT(DISTINCT ?u) AS ?users) (COUNT(?p) AS ?likes) WHERE {
  ?u <http://schema.org/nationality> <http://db.uwaterloo.ca/~galuc/wsdbm/Country13> .
  ?u <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://db.uwaterloo.ca/~galuc/wsdbm/Role2> .
  ?u <http://db.uwaterloo.ca/~galuc/wsdbm/likes> ?p .
}""",
    ),
]


def clone_store(src: str, dst: str) -> None:
    if os.path.exists(dst):
        shutil.rmtree(dst)
    if platform.system() == "Darwin":
        subprocess.run(["cp", "-cR", src, dst], check=True)
    else:
        subprocess.run(["cp", "-R", "--reflink=auto", src, dst], check=True)


def run_query(host: str, port: int, path: str, query: str, timeout: float):
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    t0 = time.perf_counter()
    try:
        conn.request(
            "POST",
            path,
            body=query.encode("utf-8"),
            headers={
                "Content-Type": "application/sparql-query",
                "Accept": "text/tab-separated-values, */*;q=0.1",
            },
        )
        resp = conn.getresponse()
        body = resp.read()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status != 200:
            return None, dt_ms, f"HTTP {resp.status}: {body[:100].decode('utf-8', 'replace').strip()}"
        rows = max(0, len(body.splitlines()) - 1)
        return rows, dt_ms, None
    except Exception as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return None, dt_ms, str(e)
    finally:
        conn.close()


def wait_ready(port: int, path: str, proc, log_path: str) -> None:
    deadline = time.monotonic() + 120.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Engine exited with code {proc.returncode}; see {log_path}")
        rows, _, err = run_query("127.0.0.1", port, path, "SELECT ?x WHERE { BIND(1 AS ?x) }", 5.0)
        if err is None and rows == 1:
            return
        time.sleep(0.5)
    raise RuntimeError(f"Engine not ready in 120s; see {log_path}")


def find_bin(candidates: list[str]) -> str | None:
    for c in candidates:
        if c and os.path.isfile(c) and os.access(c, os.X_OK):
            return c
        w = shutil.which(c) if c else None
        if w:
            return w
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description="5-engine adversarial SPARQL 1.1 comparison")
    ap.add_argument("--dir", default="tripatha.loader/target/compare/watdiv-sf1000")
    ap.add_argument("--engines", default="tripatha,qlever,oxigraph,fuseki,virtuoso")
    ap.add_argument("--warmup", type=int, default=2)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--timeout", type=int, default=60)
    args = ap.parse_args()

    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    base_dir = os.path.abspath(args.dir)
    log_dir = os.path.join(base_dir, "adversarial-logs")
    os.makedirs(log_dir, exist_ok=True)
    clone_dir = os.path.join(base_dir, "tripatha-adv-clone")

    java_bin = os.path.join(os.environ["JAVA_HOME"], "bin", "java") if os.environ.get("JAVA_HOME") else "java"
    tripatha_bin = os.path.abspath("tripatha.standalone/target/tripatha")
    qserver = find_bin([os.path.join(os.environ.get("QLEVER_BIN", ""), "qlever-server"), "qlever-server"])
    oxigraph = find_bin([
        os.environ.get("OXIGRAPH", ""),
        os.path.expanduser("~/.m2/repository/.cache/tripatha-compare/oxigraph_v0.5.14_aarch64_apple"),
    ])
    fjar = next(
        (p for p in [
            os.environ.get("FUSEKI_JAR", ""),
            "/opt/homebrew/opt/fuseki/libexec/fuseki-server.jar",
            "/usr/local/opt/fuseki/libexec/fuseki-server.jar",
        ] if p and os.path.isfile(p)),
        None,
    )
    vbin = find_bin(["/opt/homebrew/opt/virtuoso/bin/virtuoso-t", "virtuoso-t"])
    visql = find_bin(["/opt/homebrew/opt/virtuoso/bin/isql", "isql-vt", "isql-v", "isql"])

    # results[engine][qname] = (rows, p50_ms, err)
    results: dict[str, dict[str, tuple[int | None, float | None, str | None]]] = {}

    for eng in engines:
        print(f"\n=== Measuring {eng} ===", flush=True)
        log_path = os.path.join(log_dir, f"{eng}.log")
        log_f = open(log_path, "wb")
        proc = None
        port = 7150
        path = "/sparql"
        try:
            if eng == "tripatha":
                clone_store(os.path.join(base_dir, "tripatha"), clone_dir)
                port, path = 7151, "/sparql"
                proc = subprocess.Popen(
                    [
                        tripatha_bin, "-Xmx6g", "-Xms6g",
                        "--server.address=127.0.0.1", f"--server.port={port}",
                        "--logging.level.root=warn",
                        "--tripatha.backend=rocksdb", f"--tripatha.rocksdb.path={clone_dir}",
                        "--tripatha.table-prefix=watdiv_", "--tripatha.entity-index=true",
                        f"--tripatha.sparql.query-timeout={args.timeout}s",
                        f"--tripatha.sparql.max-query-timeout={args.timeout}s",
                    ],
                    stdout=log_f, stderr=subprocess.STDOUT,
                )
            elif eng == "qlever":
                port, path = 7152, "/"
                proc = subprocess.Popen(
                    [qserver, "-i", "index", "-p", str(port), "-m", "6G", "-s", f"{args.timeout}s", "-c", "0B", "-k", "0"],
                    cwd=os.path.join(base_dir, "qlever"),
                    stdout=log_f, stderr=subprocess.STDOUT,
                )
            elif eng == "oxigraph":
                port, path = 7153, "/query"
                proc = subprocess.Popen(
                    [
                        oxigraph, "serve-read-only",
                        "--location", os.path.join(base_dir, "oxigraph", "store"),
                        "--bind", f"127.0.0.1:{port}",
                        "--union-default-graph",
                        "--timeout-s", str(args.timeout),
                    ],
                    stdout=log_f, stderr=subprocess.STDOUT,
                )
            elif eng == "fuseki":
                port, path = 7154, "/ds/query"
                env = dict(os.environ, FUSEKI_BASE=os.path.join(base_dir, "fuseki", "run"))
                proc = subprocess.Popen(
                    [
                        java_bin, "-Xmx6g", "-Xms6g", "-jar", fjar,
                        "--tdb2", f"--loc={os.path.join(base_dir, 'fuseki', 'store')}",
                        "--port", str(port), "--localhost", f"--timeout={args.timeout * 1000}", "/ds",
                    ],
                    env=env, stdout=log_f, stderr=subprocess.STDOUT,
                )
            elif eng == "virtuoso":
                port = 7155
                sql_port = 17155
                path = "/sparql?default-graph-uri=" + urllib.parse.quote("http://tripatha.org/bench/default", safe="")
                vdir = os.path.join(base_dir, "virtuoso")
                ini = os.path.join(vdir, "virtuoso-adv.ini")
                with open(ini, "w", encoding="utf-8") as f:
                    f.write(f"""[Database]
DatabaseFile = {vdir}/virtuoso.db
ErrorLogFile = {vdir}/virtuoso.log
LockFile = {vdir}/virtuoso.lck
TransactionFile = {vdir}/virtuoso.trx
xa_persistent_file = {vdir}/virtuoso.pxa
MaxCheckpointRemap = 20000
Striping = 0
TempStorage = TempDatabase

[TempDatabase]
DatabaseFile = {vdir}/virtuoso-temp.db
TransactionFile = {vdir}/virtuoso-temp.trx
MaxCheckpointRemap = 20000
Striping = 0

[Parameters]
ServerPort = 127.0.0.1:{sql_port}
LiteMode = 0
DisableUnixSocket = 1
DisableTcpSocket = 0
ServerThreads = 32
CheckpointInterval = 60
O_DIRECT = 0
NumberOfBuffers = 510000
MaxDirtyBuffers = 384000
DirsAllowed = ., {vdir}, {base_dir}

[HTTPServer]
ServerPort = 127.0.0.1:{port}
ServerRoot = {vdir}
ServerThreads = 32
MaxKeepAlives = 10
Charset = UTF-8

[URIQA]
DynamicLocal = 0
DefaultHost = 127.0.0.1:{port}

[SPARQL]
ResultSetMaxRows = 10000000
MaxQueryExecutionTime = {args.timeout}
DefaultGraph = http://tripatha.org/bench/default
""")
                proc = subprocess.Popen(
                    [vbin, "+configfile", ini, "+foreground"],
                    stdout=log_f, stderr=subprocess.STDOUT,
                )
            else:
                raise ValueError(f"Unknown engine {eng}")

            wait_ready(port, path, proc, log_path)
            results[eng] = {}

            for qname, qtext in QUERIES:
                # Warmup
                failed = None
                rows_ref = None
                for _ in range(args.warmup):
                    rows, _, err = run_query("127.0.0.1", port, path, qtext, args.timeout + 10)
                    if err:
                        failed = err
                        break
                    rows_ref = rows
                if failed:
                    results[eng][qname] = (None, None, failed)
                    print(f"  {qname:22s} FAILED ({failed})", flush=True)
                    continue
                times = []
                for _ in range(args.runs):
                    rows, dt_ms, err = run_query("127.0.0.1", port, path, qtext, args.timeout + 10)
                    if err:
                        failed = err
                        break
                    rows_ref = rows
                    times.append(dt_ms)
                if failed:
                    results[eng][qname] = (None, None, failed)
                    print(f"  {qname:22s} FAILED ({failed})", flush=True)
                else:
                    p50 = statistics.median(times)
                    results[eng][qname] = (rows_ref, p50, None)
                    print(f"  {qname:22s} {rows_ref:8d} rows | p50 {p50:8.1f} ms", flush=True)
        finally:
            if proc and proc.poll() is None:
                if eng == "virtuoso" and visql:
                    subprocess.run([visql, "127.0.0.1:17155", "dba", "dba", "exec=shutdown();"],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                else:
                    proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
            log_f.close()
            if eng == "tripatha" and os.path.exists(clone_dir):
                shutil.rmtree(clone_dir)

    # Print markdown summary table
    print("\n## Adversarial SPARQL 1.1 Summary (WatDiv SF1000, 109.1M statements, p50 ms)\n")
    hdr = "| Query | Rows | " + " | ".join(engines) + " |"
    sep = "|---|---:|" + "|".join(["---:" for _ in engines]) + "|"
    print(hdr)
    print(sep)
    comp_times = {e: [] for e in engines}
    for qname, _ in QUERIES:
        row_set = set()
        cells = []
        all_ok = True
        for e in engines:
            r, p50, err = results[e][qname]
            if err is not None:
                cells.append("ERR")
                all_ok = False
            else:
                row_set.add(r)
                cells.append(f"{p50:.1f}")
        if all_ok and len(row_set) == 1:
            row_str = str(next(iter(row_set)))
            for e in engines:
                comp_times[e].append(results[e][qname][1])
        else:
            row_str = "mismatch/err"
        print(f"| {qname} | {row_str} | " + " | ".join(cells) + " |")

    n_comp = len(comp_times[engines[0]])
    if n_comp > 0:
        print(f"\nGeometric mean over {n_comp}/{len(QUERIES)} comparable queries:")
        tri_gm = math.exp(sum(math.log(max(0.05, x)) for x in comp_times[engines[0]]) / n_comp)
        for e in engines:
            gm = math.exp(sum(math.log(max(0.05, x)) for x in comp_times[e]) / n_comp)
            ratio = gm / tri_gm
            print(f"- {e}: {gm:.1f} ms ({ratio:.2f}x {engines[0]})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
