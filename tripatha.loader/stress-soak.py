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
"""Single-instance reliability & chaos soak test for Tripatha standalone (RocksDB).

Runs two phases against a disposable APFS/reflink clone of an existing RocksDB store:
  Phase A (Mixed HTAP + Chaos Soak):
    - Concurrent readers verifying HTTP 200 and exact row-count parity
    - Concurrent live writers (POST /sparql/data N-Triples batches + SPARQL UPDATE / DROP GRAPH)
    - Concurrent timeout storm (heavy queries with timeout=1s) and abrupt client disconnects
    - Continuous RSS sampling to detect native/JNI or heap leaks
  Phase B (SIGKILL Crash-Recovery Loop):
    - Repeatedly kills the server with kill -9 mid-ingest while readers are active
    - Restarts on the same RocksDB directory and verifies WAL recovery, baseline query parity,
      and continued read/write health.
"""

import argparse
import glob
import http.client
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse


def clone_store(src: str, dst: str) -> None:
    if os.path.exists(dst):
        shutil.rmtree(dst)
    if platform.system() == "Darwin":
        subprocess.run(["cp", "-cR", src, dst], check=True)
    else:
        subprocess.run(["cp", "-R", "--reflink=auto", src, dst], check=True)


def rss_mb(pid: int) -> float:
    try:
        out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
        return int(out) / 1024.0 if out else 0.0
    except Exception:
        return 0.0


def open_fds(pid: int) -> int:
    try:
        if platform.system() == "Linux":
            return len(os.listdir(f"/proc/{pid}/fd"))
        out = subprocess.check_output(["lsof", "-n", "-P", "-p", str(pid)], text=True, stderr=subprocess.DEVNULL)
        return max(0, len(out.splitlines()) - 1)
    except Exception:
        return -1


def start_server(binary: str, store_dir: str, prefix: str, port: int, heap: str, log_path: str):
    log_f = open(log_path, "ab")
    cmd = [
        binary,
        f"-Xmx{heap}",
        f"-Xms{heap}",
        "--server.address=127.0.0.1",
        f"--server.port={port}",
        "--server.tomcat.max-keep-alive-requests=10000",
        "--logging.level.root=warn",
        "--tripatha.backend=rocksdb",
        f"--tripatha.rocksdb.path={store_dir}",
        f"--tripatha.table-prefix={prefix}",
        "--tripatha.entity-index=true",
        "--tripatha.sparql.query-timeout=30s",
        "--tripatha.sparql.max-query-timeout=60s",
    ]
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            log_f.close()
            raise RuntimeError(f"Server exited prematurely with code {proc.returncode}; see {log_path}")
        try:
            status, body = sparql_query(port, "SELECT ?x WHERE { BIND(1 AS ?x) }", timeout=5.0)
            if status == 200 and b"1" in body:
                return proc, log_f
        except Exception:
            pass
        time.sleep(0.3)
    proc.kill()
    log_f.close()
    raise RuntimeError(f"Server failed to become ready within 90s; see {log_path}")


def stop_server(proc, log_f, hard: bool = False) -> None:
    if proc and proc.poll() is None:
        if hard:
            proc.kill()
        else:
            proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    if log_f and not log_f.closed:
        log_f.close()


def sparql_query(port: int, query: str, timeout: float = 30.0, server_timeout: int | None = None, conn=None):
    path = "/sparql"
    if server_timeout is not None:
        path += f"?timeout={server_timeout}"
    own = conn is None
    if own:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(
            "POST",
            path,
            body=query.encode("utf-8"),
            headers={
                "Content-Type": "application/sparql-query",
                "Accept": "text/tab-separated-values",
                "Connection": "keep-alive" if not own else "close",
            },
        )
        resp = conn.getresponse()
        body = resp.read()
        return resp.status, body
    finally:
        if own:
            conn.close()


def sparql_update(port: int, update: str, timeout: float = 30.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(
            "POST",
            "/sparql",
            body=update.encode("utf-8"),
            headers={"Content-Type": "application/sparql-update"},
        )
        resp = conn.getresponse()
        body = resp.read()
        return resp.status, body
    finally:
        conn.close()


def post_ntriples(port: int, ntriples: bytes, graph: str | None = None, timeout: float = 60.0):
    path = "/sparql/data"
    if graph:
        path += "?" + urllib.parse.urlencode({"graph": graph})
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(
            "POST",
            path,
            body=ntriples,
            headers={"Content-Type": "application/n-triples"},
        )
        resp = conn.getresponse()
        body = resp.read()
        return resp.status, body
    finally:
        conn.close()


def count_tsv_rows(body: bytes) -> int:
    lines = body.splitlines()
    return max(0, len(lines) - 1)


def make_nt_batch(batch_id: int, count: int) -> bytes:
    lines = []
    base = f"http://tripatha.org/soak/b{batch_id}"
    for i in range(count):
        lines.append(
            f"<{base}/s{i}> <http://tripatha.org/soak/p> \"val-{batch_id}-{i}\" ."
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def main() -> int:
    ap = argparse.ArgumentParser(description="Tripatha single-instance mixed R/W + chaos soak test")
    ap.add_argument("--binary", default="tripatha.standalone/target/tripatha")
    ap.add_argument("--store", required=True, help="Source RocksDB store directory (cloned, never modified)")
    ap.add_argument("--queries", required=True, help="Directory of .rq query files")
    ap.add_argument("--table-prefix", default="watdiv_")
    ap.add_argument("--port", type=int, default=7191)
    ap.add_argument("--heap", default="6g")
    ap.add_argument("--readers", type=int, default=16)
    ap.add_argument("--writers", type=int, default=2)
    ap.add_argument("--duration-sec", type=int, default=60)
    ap.add_argument("--batch-triples", type=int, default=5000)
    ap.add_argument("--crash-cycles", type=int, default=3)
    ap.add_argument("--work-dir", default="tripatha.loader/target/compare/soak-work")
    args = ap.parse_args()

    os.makedirs(args.work_dir, exist_ok=True)
    clone_dir = os.path.join(args.work_dir, "store-clone")
    log_path = os.path.join(args.work_dir, "server.log")

    # Select fast/medium baseline queries for readers and heavy queries for timeout/disconnect chaos
    all_q = sorted(glob.glob(os.path.join(args.queries, "*.rq")))
    reader_prefixes = ("L1-", "L3-", "S1-", "S5-", "S7-", "F2-", "F5-")
    heavy_prefixes = ("C2-", "C3-")
    reader_queries = []
    heavy_queries = []
    for p in all_q:
        name = os.path.basename(p)
        text = open(p, "r", encoding="utf-8").read()
        if name.startswith(reader_prefixes):
            reader_queries.append((name, text))
        elif name.startswith(heavy_prefixes):
            heavy_queries.append((name, text))
    if not reader_queries:
        raise RuntimeError(f"No reader queries matched in {args.queries}")
    print(f"Loaded {len(reader_queries)} reader queries and {len(heavy_queries)} heavy chaos queries.")

    print(f"Cloning store {args.store} -> {clone_dir} ...")
    clone_store(args.store, clone_dir)
    if os.path.exists(log_path):
        os.remove(log_path)

    proc, log_f = start_server(args.binary, clone_dir, args.table_prefix, args.port, args.heap, log_path)
    try:
        # Collect exact baseline row counts before writers start
        baseline = {}
        for name, q in reader_queries:
            st, body = sparql_query(args.port, q)
            if st != 200:
                raise RuntimeError(f"Baseline query {name} failed with HTTP {st}: {body[:200]}")
            baseline[name] = count_tsv_rows(body)
        print(f"Baseline verified for {len(baseline)} reader queries. Initial RSS: {rss_mb(proc.pid):.1f} MB")

        # ---- Phase A: Mixed R/W + Timeout-Storm + Abrupt Disconnects ----
        print(f"\n=== Phase A: Mixed R/W + Chaos Soak ({args.duration_sec}s, {args.readers}R / {args.writers}W / 2Chaos) ===")
        stop_evt = threading.Event()
        lock = threading.Lock()

        read_latencies = []
        read_ok = 0
        read_errors = []

        write_batches_ok = 0
        write_triples_live = 0
        write_errors = []
        live_graphs = []
        dropped_graphs = 0

        chaos_timeouts = 0
        chaos_disconnects = 0
        chaos_unexpected = []

        rss_samples = []

        def reader_worker(tid: int):
            nonlocal read_ok
            idx = tid
            conn = http.client.HTTPConnection("127.0.0.1", args.port, timeout=30.0)
            try:
                while not stop_evt.is_set():
                    name, q = reader_queries[idx % len(reader_queries)]
                    idx += 1
                    t0 = time.monotonic()
                    try:
                        st, body = sparql_query(args.port, q, timeout=30.0, conn=conn)
                        dt_ms = (time.monotonic() - t0) * 1000.0
                        if st != 200:
                            with lock:
                                read_errors.append(f"{name}: HTTP {st}")
                        else:
                            rows = count_tsv_rows(body)
                            if rows != baseline[name]:
                                with lock:
                                    read_errors.append(f"{name}: row mismatch {rows} != {baseline[name]}")
                            else:
                                with lock:
                                    read_ok += 1
                                    read_latencies.append(dt_ms)
                    except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                        conn.close()
                        conn = http.client.HTTPConnection("127.0.0.1", args.port, timeout=30.0)
                    except Exception as e:
                        conn.close()
                        conn = http.client.HTTPConnection("127.0.0.1", args.port, timeout=30.0)
                        with lock:
                            read_errors.append(f"{name}: {e}")
            finally:
                conn.close()

        def writer_worker(wid: int):
            nonlocal write_batches_ok, write_triples_live, dropped_graphs
            seq = 0
            while not stop_evt.is_set():
                seq += 1
                batch_id = wid * 100000 + seq
                graph = f"http://tripatha.org/soak/g{batch_id}"
                payload = make_nt_batch(batch_id, args.batch_triples)
                try:
                    st, body = post_ntriples(args.port, payload, graph=graph, timeout=60.0)
                    if st not in (200, 201, 204):
                        with lock:
                            write_errors.append(f"POST batch {batch_id}: HTTP {st} {body[:120]}")
                        continue
                    with lock:
                        write_batches_ok += 1
                        write_triples_live += args.batch_triples
                        live_graphs.append((graph, args.batch_triples))
                    # Every 4th batch, exercise SPARQL INSERT DATA + DROP GRAPH on an older soak graph
                    if seq % 4 == 0:
                        ins = f"INSERT DATA {{ GRAPH <{graph}> {{ <http://tripatha.org/soak/u{batch_id}> <http://tripatha.org/soak/p> \"u\" . }} }}"
                        st2, body2 = sparql_update(args.port, ins, timeout=30.0)
                        if st2 not in (200, 204):
                            with lock:
                                write_errors.append(f"INSERT {batch_id}: HTTP {st2} {body2[:120]}")
                        else:
                            with lock:
                                write_triples_live += 1
                                # update graph count
                                for gi, (gname, gcnt) in enumerate(live_graphs):
                                    if gname == graph:
                                        live_graphs[gi] = (gname, gcnt + 1)
                                        break
                        # Delete the oldest soak graph via indexed DELETE WHERE (avoids O4 full-table DROP GRAPH scan at 110M)
                        drop_target = None
                        with lock:
                            if len(live_graphs) > 2:
                                drop_target = live_graphs.pop(0)
                        if drop_target:
                            dg, dcnt = drop_target
                            del_u = f"DELETE WHERE {{ GRAPH <{dg}> {{ ?s <http://tripatha.org/soak/p> ?o }} }}"
                            st3, body3 = sparql_update(args.port, del_u, timeout=60.0)
                            if st3 not in (200, 204):
                                with lock:
                                    write_errors.append(f"DELETE {dg}: HTTP {st3} {body3[:120]}")
                                    live_graphs.append((dg, dcnt))
                            else:
                                with lock:
                                    write_triples_live -= dcnt
                                    dropped_graphs += 1
                except Exception as e:
                    with lock:
                        write_errors.append(f"writer {wid} seq {seq}: {e}")

        def timeout_chaos_worker():
            nonlocal chaos_timeouts
            idx = 0
            while not stop_evt.is_set() and heavy_queries:
                name, q = heavy_queries[idx % len(heavy_queries)]
                idx += 1
                try:
                    st, _ = sparql_query(args.port, q, timeout=10.0, server_timeout=1)
                    if st in (200, 408, 503, 504):
                        with lock:
                            chaos_timeouts += 1
                    else:
                        with lock:
                            chaos_unexpected.append(f"timeout {name}: HTTP {st}")
                except Exception:
                    with lock:
                        chaos_timeouts += 1
                time.sleep(0.2)

        def disconnect_chaos_worker():
            nonlocal chaos_disconnects
            c3 = [q for n, q in heavy_queries if n.startswith("C3-")]
            if not c3:
                return
            q_bytes = c3[0].encode("utf-8")
            while not stop_evt.is_set():
                try:
                    s = socket.create_connection(("127.0.0.1", args.port), timeout=5.0)
                    req = (
                        f"POST /sparql HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{args.port}\r\n"
                        f"Content-Type: application/sparql-query\r\n"
                        f"Accept: text/tab-separated-values\r\n"
                        f"Content-Length: {len(q_bytes)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii") + q_bytes
                    s.sendall(req)
                    # Read only the first chunk then abruptly RST/close mid-stream
                    s.recv(4096)
                    s.close()
                    with lock:
                        chaos_disconnects += 1
                except Exception:
                    with lock:
                        chaos_disconnects += 1
                time.sleep(0.5)

        threads = []
        for i in range(args.readers):
            threads.append(threading.Thread(target=reader_worker, args=(i,), daemon=True))
        for i in range(args.writers):
            threads.append(threading.Thread(target=writer_worker, args=(i,), daemon=True))
        threads.append(threading.Thread(target=timeout_chaos_worker, daemon=True))
        threads.append(threading.Thread(target=disconnect_chaos_worker, daemon=True))

        t_start = time.monotonic()
        fd_samples = [open_fds(proc.pid)]
        for t in threads:
            t.start()

        while time.monotonic() - t_start < args.duration_sec:
            if proc.poll() is not None:
                stop_evt.set()
                raise RuntimeError(f"Server CRASHED during Phase A with exit code {proc.returncode}!")
            rss_samples.append(rss_mb(proc.pid))
            fd_samples.append(open_fds(proc.pid))
            time.sleep(2.0)

        stop_evt.set()
        for t in threads:
            t.join(timeout=30.0)
        time.sleep(1.0)
        fd_end = open_fds(proc.pid)
        valid_fds = [f for f in fd_samples if f >= 0]
        fd_leaked = (valid_fds and fd_end >= 0 and (fd_end - valid_fds[0]) > 256)

        elapsed = time.monotonic() - t_start
        qps = read_ok / elapsed if elapsed > 0 else 0.0
        print(f"Phase A done in {elapsed:.1f}s:")
        print(f"  Readers:  {read_ok} ok ({qps:.1f} req/s) | p50 {percentile(read_latencies, 50):.1f} ms | "
              f"p95 {percentile(read_latencies, 95):.1f} ms | p99 {percentile(read_latencies, 99):.1f} ms | errors {len(read_errors)}")
        print(f"  Writers:  {write_batches_ok} batches ingested, {dropped_graphs} graphs dropped, "
              f"expected live soak triples={write_triples_live} | errors {len(write_errors)}")
        print(f"  Chaos:    {chaos_timeouts} timeout-storm calls, {chaos_disconnects} mid-stream disconnects | unexpected {len(chaos_unexpected)}")
        print(f"  RSS (MB): start={rss_samples[0]:.0f} peak={max(rss_samples):.0f} end={rss_samples[-1]:.0f}")
        if valid_fds:
            print(f"  Open FDs: start={valid_fds[0]} peak={max(valid_fds)} end={fd_end} -> {'LEAK!' if fd_leaked else 'OK'}")
        if read_errors:
            print("  Sample read errors:", read_errors[:5])
        if write_errors:
            print("  Sample write errors:", write_errors[:5])
        if chaos_unexpected:
            print("  Sample chaos unexpected:", chaos_unexpected[:5])

        # Verify exact surviving soak triple count
        st, body = sparql_query(args.port, "SELECT (COUNT(*) AS ?c) WHERE { GRAPH ?g { ?s <http://tripatha.org/soak/p> ?o } }")
        if st != 200:
            raise RuntimeError(f"Post-soak count failed: HTTP {st}")
        actual_soak = int(body.splitlines()[1].decode().strip().strip('"').split("^^")[0])
        print(f"  Post-soak count check: actual={actual_soak} expected={write_triples_live} -> "
              f"{'EXACT MATCH' if actual_soak == write_triples_live else 'MISMATCH!'}")

        # Verify all baseline queries still match after heavy mixed R/W + chaos
        post_mismatches = 0
        for name, q in reader_queries:
            st, body = sparql_query(args.port, q)
            if st != 200 or count_tsv_rows(body) != baseline[name]:
                post_mismatches += 1
        print(f"  Post-soak baseline parity: {len(reader_queries) - post_mismatches}/{len(reader_queries)} exact")

        # ---- Phase B: SIGKILL Crash-Recovery Loop ----
        print(f"\n=== Phase B: SIGKILL Crash-Recovery Loop ({args.crash_cycles} cycles) ===")
        for cycle in range(1, args.crash_cycles + 1):
            # Fire a 25,000-triple POST in background and SIGKILL the server mid-flight
            crash_payload = make_nt_batch(900000 + cycle, 25000)
            crash_graph = f"http://tripatha.org/soak/crash{cycle}"
            def bg_write():
                try:
                    post_ntriples(args.port, crash_payload, graph=crash_graph, timeout=30.0)
                except Exception:
                    pass

            def bg_read():
                while not r_stop.is_set():
                    try:
                        sparql_query(args.port, reader_queries[0][1], timeout=5.0)
                    except Exception:
                        break

            w_thread = threading.Thread(target=bg_write, daemon=True)
            r_stop = threading.Event()
            r_thread = threading.Thread(target=bg_read, daemon=True)
            w_thread.start()
            r_thread.start()
            time.sleep(0.15)  # let ingest & reads enter RocksDB WAL/memtable
            t_kill = time.monotonic()
            stop_server(proc, log_f, hard=True)
            r_stop.set()
            w_thread.join(timeout=5.0)
            r_thread.join(timeout=5.0)

            # Restart on the exact same RocksDB directory
            proc, log_f = start_server(args.binary, clone_dir, args.table_prefix, args.port, args.heap, log_path)
            t_recover = time.monotonic() - t_kill

            # Check baseline parity + post-crash write/read health
            mismatches = 0
            for name, q in reader_queries[:10]:
                st, body = sparql_query(args.port, q)
                if st != 200 or count_tsv_rows(body) != baseline[name]:
                    mismatches += 1
            verify_graph = f"http://tripatha.org/soak/aftercrash{cycle}"
            st_w, _ = post_ntriples(args.port, make_nt_batch(950000 + cycle, 100), graph=verify_graph)
            st_c, body_c = sparql_query(
                args.port,
                f"SELECT (COUNT(*) AS ?c) WHERE {{ GRAPH <{verify_graph}> {{ ?s <http://tripatha.org/soak/p> ?o }} }}",
            )
            cnt_after = int(body_c.splitlines()[1].decode().strip().strip('"').split("^^")[0]) if st_c == 200 else -1
            print(
                f"  Cycle {cycle}: SIGKILL -> recovered in {t_recover:.2f}s | "
                f"baseline {10 - mismatches}/10 exact | post-crash ingest 100 triples -> HTTP {st_w}, count={cnt_after}"
            )
            if mismatches > 0 or st_w not in (200, 201, 204) or cnt_after != 100:
                raise RuntimeError(f"Crash-recovery cycle {cycle} failed verification!")

        failed = bool(read_errors or write_errors or chaos_unexpected or actual_soak != write_triples_live or post_mismatches or fd_leaked)
        print(f"\nSOAK RESULT: {'PASS' if not failed else 'FAIL'}")
        return 0 if not failed else 1
    finally:
        stop_server(proc, log_f, hard=False)
        if os.path.exists(clone_dir):
            shutil.rmtree(clone_dir)


if __name__ == "__main__":
    sys.exit(main())
