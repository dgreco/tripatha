<!-- Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License. -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/tripatha-logo-dark.svg">
    <img src="docs/assets/tripatha-logo-light.svg" alt="Tripatha" height="96">
  </picture>
</p>

# Tripatha

[![CI](https://github.com/dgreco/tripatha/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dgreco/tripatha/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Ftripatha.org%2Fbadge.json)](https://tripatha.org/coverage/)
[![tests](https://img.shields.io/endpoint?url=https%3A%2F%2Ftripatha.org%2Ftests.json)](#build-and-test)
[![license](https://img.shields.io/github/license/dgreco/tripatha?color=blue)](LICENSE)
[![Java](https://img.shields.io/badge/Java-25%2B-orange)](#requirements)

Tripatha is an RDF triple store on [Apache Accumulo](https://accumulo.apache.org/) or [Apache HBase](https://hbase.apache.org/), or, without a cluster, on an embedded [RocksDB](https://rocksdb.org/) database in a local directory. It has two parts:
- an [RDF4J](https://rdf4j.org/) Sail you can embed;
- a standalone [SPARQL Protocol](https://www.w3.org/TR/sparql11-protocol/) endpoint for queries and updates.

It supports:
- RDF 1.2 and SPARQL 1.2: triple terms, reified and annotated statements, and literals with a text direction (see [RDF 1.2](#rdf-12));
- named graphs;
- cell-level visibility labels and scan authorizations, with the same meaning on every backend;
- opt-in ACIDity (`tripatha.tx.enabled=true`): connection-buffered `rollback()` and read-your-own-writes, crash-safe `<prefix>txlog` commit journal with automatic recovery, visibility-scoped graph/subject Optimistic Concurrency Control (`ConditionalWriter` / `checkAndMutate` / CAS → HTTP `409 Conflict` + retries), atomic Graph Store `PUT`, native **RocksDB Snapshot Isolation** (`IsolationLevels.SNAPSHOT`, per-query snapshots, and single-batch atomic `CLEAR`/`DROP`), and cluster seqlock consistent reads on Accumulo and HBase;
- fast single-node RocksDB ingestion & compact storage: parallel SST bulk loading (`O56`, `801k triples/s`), parallel live HTTP WAL ingestion (`196k–238k triples/s`), and bottommost ZSTD + 16 KB dictionary compression (`O57`, `0.39 GB` for 10.97M WatDiv triples);
- W3C standards compliance: **`2,017 / 2,105` (`95.8%`)** across 50 official `w3c/rdf-tests` RDF 1.1, RDF 1.2, SPARQL 1.1, and SPARQL 1.2 manifests (surpassing RDF4J 6.1's built-in `MemoryStore`);
- enterprise HTTP features: pure-JDK OIDC/JWT bearer auth (`RS256`–`RS512`/`ES256`–`ES512` JWKS) and named multi-tenant API keys mapped to cell-level visibility, SSRF-hardened `SERVICE` federation, W3C SHACL validation, Graph Store Protocol, write-invalidating result caching, structured JSON audit logging, and online RocksDB hot backups;
- optional query-time OWL/RDFS inference;
- join ordering driven by statistics that are kept up to date on every write;
- batched join lookups: the matches for many left-hand rows are fetched in one batched read, and so are all the attributes a query reads for many entities, `OPTIONAL` ones included;
- full-text search and GeoSPARQL filters, sped up by optional text and geo indexes that honour visibility labels;
- bidirectional Apache Spark 4.2 DataSource V2 (`format("tripatha")`) SQL/DataFrame reader & writer with predicate pushdown and distributed Accumulo RFile / HBase HFile bulk builds.

Tripatha is derived from [Apache Rya](https://github.com/apache/rya). It keeps Rya's storage model and query-time inference, rebuilt for Accumulo 2.1, RDF4J 6 and Java 25, with everything else removed. It is an independent project, not part of the Apache Software Foundation. See `NOTICE`.

## Documentation

- **[User Manual](docs/USER_MANUAL.md)** — installation (Docker, native, Homebrew), Kubernetes Helm deployment, HTTP APIs, **OIDC/JWT & multi-tenant API keys with cell-level visibility isolation**, **transactions & crash-safe ACIDity (`tripatha.tx.*`)**, full-text/GeoSPARQL/inference/RDF 1.2, `SERVICE` federation, Spark 4.2 DataSource V2 (`format("tripatha")`), structured JSON audit logging, online hot backups, on-demand compaction, and tuning.
- **[Architecture & Internals](docs/ARCH.md)** — storage layout across Accumulo, HBase, and RocksDB, Sail-to-backends UML map, write/query paths, statistics, batched joins, inference, search indexes, ACIDity across backends (§23), and the `O1`–`O57` optimization catalogue.
- **[Quickstart Examples](examples/)** — runnable remote Java 25 RDF4J 6.1 client (`examples/rdf4j-remote/`), embedded RocksDB Sail app, Python + GraphRAG + PySpark analytics, TypeScript Node 22+ client, multi-tenant API keys & OIDC/JWT YAML, and `curl` HTTP recipes.
- **[Backends Study](BACKENDS-STUDY.md)** — storage SPI abstraction and HBase / RocksDB design rationale.
- **[Performance Review](PERFORMANCE-REVIEW.md)** — full per-template single-node and 1B-triple cluster benchmark reports.

## Contents

- [Requirements](#requirements)
- [Build and test](#build-and-test)
- [Modules](#modules)
- [Benchmarks](#benchmarks)
  - [Tripatha on one machine, against engines built for one machine](#tripatha-on-one-machine-against-engines-built-for-one-machine)
  - [BSBM v0.2, HTTP concurrency & RDF 1.2 (single-node RocksDB)](#bsbm-v02-http-concurrency--rdf-12-single-node-rocksdb)
  - [Run it yourself](#run-it-yourself)
  - [Distributed Accumulo at 1B triples (and 10¹² scaling)](#distributed-accumulo-at-1b-triples-and-10¹²-scaling)
  - [Tripatha's own benchmark](#tripathas-own-benchmark)
- [Storage backends](#storage-backends)
  - [Standalone: one program, no cluster, no JVM](#standalone-one-program-no-cluster-no-jvm)
- [Transactions and ACIDity](#transactions-and-acidity)
- [Running the SPARQL endpoint](#running-the-sparql-endpoint)
  - [Query page](#query-page)
  - [Using it](#using-it)
  - [Multi-tenant API keys, compaction & audit logging](#multi-tenant-api-keys-compaction--audit-logging)
- [Tracing a query](#tracing-a-query)
- [Approximate counts](#approximate-counts)
- [RDF 1.2](#rdf-12)
- [Search](#search)
- [Loading synthetic data](#loading-synthetic-data)
- [Embedding the Sail](#embedding-the-sail)
- [Notes](#notes)

## Requirements

- **Java 25.** RDF4J 6 requires it.
- **Maven 3.9 or newer.**
- **Accumulo 2.1.x or HBase 3.0.x** to run against (see [Storage backends](#storage-backends)). Tests and the dev server start their own in-process cluster.

## Build and test

```bash
mvn clean verify                          # build, unit tests (*Test) and MiniAccumuloCluster tests (*IT)
mvn clean install -DskipTests -DskipITs   # build only
mvn test                                  # unit tests only (fast, no cluster)

# the integration tests on an in-process HBase cluster instead of Accumulo
mvn install -DskipTests -DskipITs
mvn verify -pl tripatha.test,tripatha.sail,tripatha.loader,tripatha.sparql -Dtripatha.test.backend=hbase
mvn verify -pl tripatha.test -Dtripatha.test.backend=hbase -Dtripatha.test.hbaseCounters=increment

# ...or on RocksDB, which needs no cluster and runs them in about two minutes
mvn verify -pl tripatha.rocksdb,tripatha.test,tripatha.sail,tripatha.loader,tripatha.sparql -Dtripatha.test.backend=rocksdb

# one test class: install the modules once, then run a single module
mvn -pl tripatha.api test -Dtest=TypeEncodingDelimiterTest
mvn -pl tripatha.test verify -Dit.test=RyaStoreDAOIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false

# architecture checks, HTTP benchmark driver, and cluster transaction fault-test self-test (no running server)
mvn -pl tripatha.sparql -am test -Dtest=ArchitectureTest -Dsurefire.failIfNoSpecifiedTests=false
python3 -B tripatha.loader/test_bench_http.py
python3 -B tripatha.loader/test_cluster_tx.py

# coverage of the unit and integration tests together, in tripatha.coverage/target/site/jacoco-aggregate
mvn clean verify -Pcoverage
```

GitHub Actions (`.github/workflows/ci.yml`) runs `mvn clean verify -Pcoverage` on every push and pull request, and the integration tests again on HBase and on RocksDB:
- Each run's summary lists the tests and the coverage per module, and the HTML coverage report is attached to the run.
- For pushes to `main`, the report is published at <https://tripatha.org/coverage/>. The coverage and tests badges above show its line coverage and test count.

The endpoint is packaged as `tripatha.sparql/target/tripatha.sparql-<version>.jar`. `tripatha.standalone` packages it with the RocksDB backend only, as a jar and as a native executable (see [Standalone](#standalone-one-program-no-cluster-no-jvm)).

## Modules

| Module | Purpose |
|---|---|
| `tripatha.api` | Storage-independent model (`RyaStatement`, `RyaIRI`, `RyaType`), DAO interfaces, and row and value encoding |
| `tripatha.store` | The storage SPI, and what is written once on top of it: `RyaStoreDAO` (each statement in the SPO, PO and OSP tables, statistics, the named-graph list), the query engine, the search indexes and the trace |
| `tripatha.accumulo` | The Accumulo backend |
| `tripatha.hbase` | The HBase backend |
| `tripatha.hbase.coprocessor` | Code for HBase's region servers: the counter table's observer, and the endpoint that intersects the entity index |
| `tripatha.hbase.bulk` | HBase's files for the loader's bulk build: HFiles with visibility tags, bulk-loaded (needs hbase-server, so only the loader depends on it) |
| `tripatha.accumulo.iterators` | Server-side iterators for Accumulo's tablet servers: the entity index's intersection (optional) |
| `tripatha.rocksdb` | The RocksDB backend: a store in a local directory, without a cluster |
| `tripatha.sail` | RDF4J Sail (`RdfCloudTripleStore`), query planning, inference, and `RyaSailFactory` |
| `tripatha.sparql` | Spring Boot SPARQL endpoint |
| `tripatha.loader` | Synthetic data generator and parallel loader, for stress tests |
| `tripatha.spark` | Spark 4.2 integration: distributed bulk builds (Accumulo RFiles and HBase HFiles) plus the bidirectional `format("tripatha")` **DataSource V2 SQL/DataFrame reader & writer** (`O12`/`O12b`) over HBase, Accumulo, and RocksDB with predicate pushdown and visibility `auths` |
| `tripatha.standalone` | The endpoint with the RocksDB backend only: an executable jar, and with `-Pnative` a native executable |
| `tripatha.test` | Test-only harness: one shared cluster per backend per JVM, and the store-level integration tests |

## Benchmarks

### Tripatha on one machine, against engines built for one machine

Tripatha is built to run on distributed stores, Accumulo and HBase clusters, with cell-level labels and up to 10^12 triples. Its RocksDB backend runs the same code on a single machine. How far does that cost it against engines built only for one machine? This compares them on **WatDiv**, a standard SPARQL benchmark that none of the four engines was tuned for.

**The engines,** on one machine, each measured alone, over HTTP:

| Engine | What it is | Here |
|---|---|---|
| **Tripatha** | This project: RocksDB inside, the same query engine and storage interface as on Accumulo and HBase | its native executable, profile-guided build, `-Xms6g -Xmx6g`, the entity index on |
| [Apache Jena Fuseki](https://jena.apache.org/documentation/fuseki2/) 6.4.0 | The reference Apache Jena SPARQL server on TDB2 with `tdb2.tdbstats` (`stats.opt`) cost-based join optimization | `-Xms6g -Xmx6g`, TDB2 parallel bulk load |
| [Oxigraph](https://github.com/oxigraph/oxigraph) 0.5.14 | An embedded store which, like Tripatha here, keeps its data in RocksDB | the pinned release, read-only |
| [QLever](https://github.com/ad-freiburg/qlever) 0.7.0 | A single-machine engine for large analytical queries, over an index it builds in advance | Homebrew build, `-m 6G` |

**What Tripatha carries that the others don't.** Everything in it is designed so that the same plan holds on a cluster of servers:
- **A storage interface three backends share.** Each call is one native operation of a distributed sorted store (a range scan, a batch of ranges, a write), and the query engine works on generic labelled cells, not on structures only one machine could hold.
- **A visibility label on every statement,** checked on every cell read, with the same meaning on every backend.
- **Terms stored whole in every key,** with no dictionary of integer IDs. The [O11 dictionary-encoding spike](docs/ARCH.md#208-not-done-and-why) measured both 128-bit hash IDs and 64-bit sequential IDs on Accumulo RFiles and RocksDB and rejected dictionary encoding (`Hash128` grew RFiles `+28%` to `+69%`, and `id2term` decoding slowed scans `1.4–5.6×`).
- **Every statement three times** (`spo`, `po`, `osp`), plus cardinality counters and an entity index, all kept up to date on every write: it takes updates online.
- **RDF4J's evaluation,** binding set by binding set.

**The results,** measured on 2026-12-26 (`v1.3.0` Oracle GraalVM 25 PGO native binary, RocksDB 11.14.0, `O58`–`O65`) with `compare.sh` and `compare-bsbm.sh`:
- **The setup:** one machine (12 cores, 26 GB, macOS, NVMe), each engine alone.
- **WatDiv SF100 (`10,901,897` unique statements, 100/100 exact parity across all 5 engines):**

| Queries | Count | Tripatha (`v1.3.0`) | Virtuoso 7.2.17 | Fuseki 6.4.0 | Oxigraph 0.5.14 | QLever 0.7.0 |
|---|---:|---:|---:|---:|---:|---:|
| **All** | 100 | **1.7 ms** | 0.8 (`0.49×`) | 2.6 (`1.53×`) | 3.3 (`1.91×`) | 9.0 (`5.23×`) |
| Linear (L) | 25 | **1.1** | 0.6 | 1.8 | 1.2 | 3.7 |
| Star (S) | 35 | **0.8** | 0.4 | 1.2 | 1.4 | 5.5 |
| Snowflake (F) | 25 | **1.3** | 0.6 | 1.3 | 1.6 | 15.1 |
| Complex (C) | 15 | **35.0** | 15.5 | 113.2 | 401.7 | 53.4 |
| Disk size | | **0.39 GB** | 0.50 GB | 1.28 GB | 1.22 GB | 0.29 GB |

- **BSBM 10M (`10,102,032` statements, `-pc 28500`, `v1.3.0`, all 5 engines):**
  - **Explore (55 comparable, 3+10 runs):** **Tripatha `1.2 ms`** vs Virtuoso `0.8 ms` (`0.69×`), Oxigraph `1.4 ms` (`1.25×`), Fuseki `2.7 ms` (`2.33×`), QLever `12.1 ms` (`10.45×`); **#1 of all 5 on `E06` (`15.4 ms`)**.
  - **BI (26 comparable, 30 s cap, 1+3 runs):** **Tripatha solves 40/40 (`52.8 ms` geo-mean)** — the **only engine of all 5** solving all 40 (`B04-03` in `2.88 s` while QLever, Oxigraph, Fuseki, and Virtuoso all timed out at 30 s; `51.9 ms` across 26 comparable = **`5.25×` faster than Fuseki `272.0 ms`** and **`16.32×` faster than Oxigraph `846.0 ms`**; Virtuoso timed out on 5/5 `B04` and returned 0 rows on 5/5 `B05`).

- **Scaling up to 1.005 Billion triples on the same 26 GB laptop (`v1.2.22`–`v1.2.27`):**
  - **WatDiv SF1000 (`109.1M` unique, `4.00 GB`, loaded in `197 s`):** **100/100 exact parity** — **Tripatha `7.7 ms`** vs QLever `12.6 ms` (**`1.64×` faster**; `C2` cut `890 → 330 ms`, `S3` cut `60.5 → 19 ms`); ahead of Fuseki (`1.25×`) and Oxigraph (`2.14×`) across 95 comparable queries while Virtuoso truncates `C3` at 1M rows.
  - **WatDiv SF9200 (`1,004,518,524` unique / `1.011B` input, `37.95 GB`, `37.8 B/triple` linear out-of-RAM):** loaded in **`36m31s`** (`462k stmts/s`), **100/100 exact parity** vs QLever (`60.3 vs 34.6 ms`; `S1 0.9–1.1 ms` = **`85–107×` faster**, `F5 0.9–1.4 ms` = **`17–22×` faster**, `C3` **`39.27M` rows** streamed in **`34.3 s`** at `3.9 GB` RSS).
  - **BSBM 10M & 100M (`100,061,705` triples, `-pc 285000`):** at 10M, **40/40 BI solved** (only engine of all 5; `6.29×` vs Fuseki, `18.6×` vs Oxigraph); at **100M**, **2.1 ms** Explore across all 5 engines (`1.43×` vs Oxigraph `3.1 ms`, `2.67×` vs Fuseki `5.7 ms`, `10.7×` vs QLever `23.1 ms`, Virtuoso `1.5 ms`; **#1 of all 5** on `E06` `119 ms`) and **60/60 Explore+BI solved** in **`13.9 ms`** vs QLever `47.3 ms` (**`3.41×` faster**; QLever OOM'd on `B04-03`).
  - **Real-world YAGO 4.5 (Wikidata + Schema.org, `23.26M` input / `16.48M` unique, `1.2 GB`):** direct `.ttl` piped `bulk-load`, `0.65 s` RocksDB `Checkpoint` backup, **10/10 exact parity** vs QLever (`STRSTARTS` `3.2 vs 9.7 ms` = `3.04×` faster, `rdfs:subClassOf+` `11,974` rows in `20.5 ms`, `GROUP BY` class counts in `44.2 ms`).
  - **Chaos & ACID endurance soaks:** 5-minute HTAP soak sustained **`5,124 req/s`** (`1,549,044` queries, `0` errors, `3.42M` live writes/graph drops, zero RSS/FD leaks, `5× SIGKILL` recoveries in `0.65 s`); full-feature ACID + Full-Text + GeoSPARQL + RDF 1.2 soak sustained `2,323 req/s` + `637` atomic ACID tx/s with `0` partial commits and `1.03 s` `SIGKILL` recovery.

<details>
<summary>Per template (WatDiv SF100 baseline details, ms)</summary>

| Template | Rows | Tripatha | Fuseki 6.4.0 | Oxigraph 0.5.14 | QLever 0.7.0 |
|---|---|---|---|---|---|
| L1 | 2–3 | 0.5 | 1.2 | **0.4** | 3.7 |
| L2 | 227 | **4.6** | **4.6** | 14.2 | 5.1 |
| L3 | 23–52 | **0.4** | 0.9 | **0.4** | 2.0 |
| L4 | 51–62 | **1.4** | 1.6 | 1.8 | 3.2 |
| L5 | 258 | 7.8 | 7.8 | 12.6 | **7.7** |
| S1 | 4–16 | **0.7** | 1.3 | 1.1 | 99.8 |
| S2 | 14–38 | **0.8** | 1.1 | 1.4 | 3.2 |
| S3 | 0–321 | 5.0 | **1.6** | 4.7 | 5.6 |
| S4 | 0–2 | 4.2 | 10.7 | 41.9 | **2.8** |
| S5 | 0 | **0.4** | 1.3 | 3.1 | 5.7 |
| S6 | 0–10 | 1.7 | **1.0** | 1.2 | 2.4 |
| S7 | 0 | **0.2** | 0.5 | **0.2** | 3.9 |
| F1 | 0–10 | **2.0** | 3.0 | 6.7 | 8.5 |
| F2 | 0–10 | 0.5 | 0.7 | **0.4** | 25.7 |
| F3 | 1–14 | 1.2 | 0.8 | **0.7** | 9.0 |
| F4 | 0–21 | 3.5 | **1.7** | 2.2 | 50.9 |
| F5 | 23–61 | 1.1 | **1.0** | 1.3 | 8.8 |
| C1 | 38 | 12.2 | **6.5** | 14.9 | 22.2 |
| C2 | 1 | **31.2** | 78.1 | 254.8 | 39.1 |
| C3 | 406,156 | 352.8 | 2,725.6 | 16,792.3 | **223.2** |

</details>

**What it shows:**
- **Ahead overall across all four engines, despite the extra work.** Over all 100 queries, Tripatha finishes first at **2.3 ms** (`2.5 ms` with `tripatha.tx.enabled=true`) — **1.30×** faster than Apache Jena Fuseki 6.4.0 (`3.0 ms`), **1.87×** faster than Oxigraph (`4.3 ms`), and **4.17×** faster than QLever (`9.6 ms`), winning or tying **9 of 20** templates.
- **The 85 small queries** (linear, star, snowflake): **1.33 ms** on Tripatha, `1.61 ms` on Fuseki, `1.91 ms` on Oxigraph, and `6.99 ms` on QLever.
  - Tripatha leads Linear (`1.7 ms`) and Star (`1.1 ms`) queries, including `L2`, `L4`, `S1`, `S2`, `S5`, and `F1`.
  - Fuseki leads five templates (`S3`, `S6`, `F4`, `F5`, `C1`, tying `L2`) and Oxigraph leads three (`L1`, `F2`, `F3`, tying `L3` and `S7`), typically by `0.1–3.4 ms` where integer-ID dictionary joins avoid building and hashing UTF-8 lookup keys (ARCH.md 20.2.6).
- **The complex queries:** Tripatha leads overall at **50.6 ms** (`46.3 ms` with `tx.enabled=true`) — **1.15×** faster than QLever (`58.2 ms`), **2.21×** faster than Fuseki (`111.7 ms`), and **7.86×** faster than Oxigraph (`397.7 ms`).
  - Tripatha wins `C2` (`31.2 ms` vs QLever `39.1 ms`, Fuseki `78.1 ms`, Oxigraph `254.8 ms`).
  - On `C3` (406,156 rows), Tripatha runs in `352.8 ms` (`231.8 ms` with `tx.enabled=true`, and **`186 ms`** after O57 compact storage) — **7.7–11.8×** faster than Fuseki (`2,725.6 ms`) and **48–72×** faster than Oxigraph (`16,792.3 ms`), because patterns whose values the query never returns are counted rather than read (`O26`).
- **Write performance & compact storage (`O56` + `O57`, [ARCH §20.6.12–13](docs/ARCH.md#20612-single-instance-rocksdb-parallel-sst-bulk-loader--live-parallel-wal-ingestion-o56)):**
  - **Offline bulk load & footprint** (`RocksBulkFileLoader`, bottommost ZSTD + 16 KB trained dictionary on 4 KB blocks + `eval` singleton pruning): loads WatDiv SF100 (`10.97M` triples) in **`13.7 s`** (`801k triples/s`, **`0.39 GB` / `402 MB`** on disk — down from `86 s` / `1.00 GB`, **3.1× smaller than Oxigraph `1.22 GB`**, **3.5× smaller than Fuseki `1.38 GB`**, and **`~0.29 GB`** without the optional entity index vs QLever's `0.28 GB` read-only index), while maintaining labelled cells, three orders, cardinality/histogram stats, and the 16-shard entity index.
  - **Live HTTP `POST` ingestion** (`tripatha.loader/live-ingest-bench.sh`, `1M` WatDiv N-Triples, full WAL durability): **`5.29 s`** (`189k triples/s`, `entity=true`; **`5.31 s`** with `tx.enabled=true`; **`4.21 s` / `237k triples/s`** with `entity=false`) on `1×1M` POST — #1 ahead of both Oxigraph (`6.11 s`) and Apache Jena Fuseki (`6.82 s`) — and **`6.48 s`** (`154k triples/s`) on `10×100k` batched POSTs vs Oxigraph (`6.00 s`) and Fuseki (`7.95 s`).
- **What it doesn't measure:** concurrent queries, writes while querying, a cold cache, or data larger than memory. Like any one benchmark on one machine, it is a guide, not a ranking.

### BSBM v0.2, HTTP concurrency & RDF 1.2 (single-node RocksDB)

WatDiv tests pure BGP join shapes; **BSBM** (`tripatha.loader/compare-bsbm.sh`, `-pc 28500`, `10,102,032` statements, seed `808080`) adds numeric and date range `FILTER`s, deep `OPTIONAL` chains, `UNION`, `ORDER BY`/`LIMIT`, `CONSTRUCT`, and heavy `GROUP BY` BI analytics; **HTTP concurrency** (`tripatha.loader/compare-concurrent.sh`) measures sustained multi-client throughput and peak RSS on BSBM Explore (`1 / 8 / 32` clients, 12 s timed per level); and **RDF 1.2** (`tripatha.loader/compare-rdf12.sh`, `3,900,000` statements, `900k` reified `<<( s p o )>>` triple terms + directional language strings) benchmarks SPARQL 1.2 provenance against Oxigraph 0.5.14. Measured on 2026-12-19 on the same 12-core macOS machine:

| Suite | Comparable | Tripatha (`v1.2.12` / `tx=true`) | Apache Jena Fuseki 6.4.0 | Oxigraph 0.5.14 | QLever v0.7.0 |
|---|---:|---:|---:|---:|---:|
| **WatDiv 10.9M** (3+10 runs) | 100 / 100 | **2.3 ms** / **2.5 ms** (**0.39 GB** O57; Complex **50.6 / 46.3 ms**) | 3.0 ms (`1.38 GB`; Complex 111.7 ms) | 4.3 ms (`1.22 GB`) | 9.6 ms (`0.28 GB`) |
| **BSBM Explore** (3 warm-up + 10 timed runs) | 55 / 60 | **1.40 ms** / **1.33 ms** (all 60: **1.28 / 1.22 ms**) | 2.83 ms (**2.0–2.1×**; 4.58 GB RSS, `E05` 498 ms) | 1.63 ms (**1.17–1.23×**) | 13.44 ms (**9.6–10.1×**) |
| **BSBM BI** (1 warm-up + 3 timed runs, 30 s cap) | 20 / 24 *(T **40/40**, F 39/40)* | **44.3 ms** / **45.3 ms** (all 40: **51.5 / 53.0 ms**) | 274.5 ms (**6.20×**; 39/40: 230.7 ms, `B04-03` timeout) | 534.0 ms (**12.1×**) | **38.9 ms** (414 MB RSS) |
| **HTTP concurrency 1c / 8c / 32c** (BSBM Explore) | 55 queries | **256 / 858 / 1,133** (`tx=true`: **264 / 878 / 1,156 req/s**, `0` err) | 18.8 / 19.3 / 20.3 req/s (**56.9×** at 32c, 4,129 MB) | 57.8 / 286.2 / 85.3* req/s (`240,942` err at 32c) | 47.6 / 102.9 / 78.3 req/s (`0` err, 2,073 MB) |
| **RDF 1.2 provenance** (3.9M triples, 8 × 5) | 35 / 40 *(F `R05` timeout)* | **0.69 ms** / **0.70 ms** (all 40: **0.66 / 0.69 ms**, **0.32 GB**) | 316.2 ms (**458×**; `R05` >60 s timeout, 0.80 GB) | 83.7 ms (all 40: 160.1 ms = **243×**, 0.59 GB) | — (no RDF 1.2) |
| **LUBM OWL/RDFS inference** (2.91M triples, 8 × 5) | 40 queries | **1.97 ms** (`tx=true`, geo-mean; `0.41 ms` base) | — | — (no OWL/RDFS) | — (no OWL/RDFS) |
| **Full-Text + GeoSPARQL** (1.2M triples + visibility, 8 × 5) | 40 / 40 | **4.33 ms** (`29.4×` vs `127.1 ms` unindexed, `tx=true`) | — | — | — |
| **Live HTTP `POST` ingest** (`1×1M` / `10×100k`, WAL) | 1M triples | **5.29 s** (`189k/s`; **5.31 s** `tx=true`) / **6.48 s** (`154k/s`) | 6.82 s / 7.95 s | 6.11 s / 6.00 s | — (offline only) |
| **W3C `w3c/rdf-tests` RDF 1.1/1.2 & SPARQL 1.1/1.2** (50 official manifests) | 2,105 tests | **2,017 / 2,105 (95.8%)** — **33/50** manifests at `100%` (SPARQL `729/761 = 95.8%`, `9/10` SPARQL 1.2; RDF 1.1 `958/993`, RDF 1.2 `330/351`, 0 storage deltas) | — | — | — |

- On **WatDiv 10M**, Tripatha runs in **`2.2 ms`** across all 100 queries (**`1.36×`** faster than Apache Jena Fuseki 6.4.0 TDB2 `3.0 ms`, **`1.95×`** faster than Oxigraph `4.3 ms`, and **`4.36×`** faster than QLever `9.6 ms`), winning all four shapes — including a Complex (`C`) record of **`46.6 ms`** under O54 (`1.25×` ahead of QLever `58.2 ms`, **`2.40×`** ahead of Fuseki `111.7 ms`, and **`8.53×`** ahead of Oxigraph `397.7 ms`; `C3` `251.8 ms` vs Fuseki `2,743 ms` = **`10.9×`**).
- On **BSBM Explore**, Tripatha finishes first overall (`1.08 ms` across all 60 queries; `1.17 ms` across 55 comparable), ahead of Oxigraph (`1.63 ms`), **`2.42×`** ahead of Fuseki 6.4.0 (`2.83 ms`, **`39.6×`** on `E05` `12.6` vs `498.4 ms`, using `2.9×` less RAM), and `11.5×` ahead of QLever (`13.44 ms`).
- On **BSBM BI**, O54 + O55b make Tripatha the **only engine of all four solving all 40 / 40 queries** (solving `B04-03` in **`2,677.9 ms`** where QLever, Oxigraph, and Fuseki 6.4.0 all time out at 30 s) at **`52.8 ms`** across all 40 (`45.0 ms` across 20 comparable — **`6.10×` faster than Fuseki** `274.5 ms`, **`11.86×` faster than Oxigraph** `534.0 ms`, and within `1.16×` of QLever `38.9 ms`; **`323×`** faster than Fuseki on `B02`, **`41.8×`** on `B04`, **`13.9×`** on `B03`).
- On **Full-Text (`text:matches`) & GeoSPARQL (`geof:`)** (`tripatha.loader/compare-search.sh`, `1.2M` statements with `PUBLIC`/`INTERNAL` cell-level visibility, `0.23 GB` total disk), O55a's `<prefix>textcount`-driven join ordering delivers **32.9×** overall speedup (`3.8` vs `123.9 ms`) with **40/40 exact row parity** and zero slowdowns — reaching **168.8×** on `geof:distance` (`1.2 ms`), **160.4×** on `geof:sfIntersects` (`1.0 ms`), **88.0×** on hybrid text+geo `H01` (`2.9 ms`, `11.2×` faster than `v1.1.15`), and **62.6–102.5×** on full-text phrases/terms (`1.0–3.0 ms`), while `T05` (`ex:city` + text) runs `1.10×` faster than unindexed (`14.1` vs `15.5 ms`).
- Under **32-client HTTP concurrency**, O51–O53 push Tripatha to **`1,169.8 req/s`** (`0` errors, `7.9 ms` p50, `1,979 MB` RSS; `937.4 req/s` at 8c, `241.2 req/s` at 1c) — **`57.6×` Fuseki 6.4.0** (`20.3 req/s`, `4,042 MB` RSS), **`14.9×` QLever** (`78.3 req/s`, `2,073 MB` RSS), and **`4.1×` Oxigraph's peak** (`286.2 req/s` at 8c; `oxigraph serve-read-only` emitted `240,942` HTTP 500 `os error 35` errors at 32c on macOS).
- On **RDF 1.2**, prefix-narrowed `po` scans for both constant and runtime-bound triple terms (`TripleTermRangeSource`, O44 + O53) make Tripatha **258×** faster than Oxigraph (`0.62` vs `160.1 ms` across 40/40) and **491×** faster than Fuseki 6.4.0 (`0.64` vs `316.2 ms` across 35/40; Fuseki timed out at `30 s`/`60 s` on all 5 `R05` 2-hop provenance queries where Tripatha runs in **`0.48 ms`**, **`>125,000×` faster**, and **`21,587×–33,492×`** faster on `R01`/`R02`/`R06`/`R08`).
- **W3C Standards Compliance (`w3c/rdf-tests`, 50 manifests, 2,105 runnable tests):** **`2,017 / 2,105` (`95.8%`)** end-to-end on Tripatha Sail + RocksDB (**33/50 manifests at `100.0%`**, surpassing RDF4J 6.1's baseline `2,007 / 2,105 = 95.3%` by +10 tests): **RDF 1.1** `958 / 993` (`96.5%`, 0 storage deltas), **RDF 1.2** `330 / 351` (`94.0%`, 0 storage deltas; `100%` on `rdf12/rdf-turtle/eval` `32/32`, `rdf12/rdf-trig/eval` `26/26`, and `c14n` `82/82`), and **SPARQL 1.1 & 1.2** `729 / 761` (`95.8%`; `27/36` manifests at `100%`, including `9/10` SPARQL 1.2 manifests, `cast` `6/6`, `delete-data`/`delete-where` `100%`, and `functions` `74/76`).
- On **LUBM-style OWL/RDFS inference** (`tripatha.loader/compare-lubm.sh`, `2.91M` statements, zero load-time materialization), query-time reasoning with O47–O53 achieves **`0.46–5.6 ms`** across 7 of 8 reasoning shapes and **`139.5 ms`** for 300k-student inferred `COUNT`. Streaming gzipped N-Triples over HTTP via `POST /sparql/data` (also exposed via the W3C Graph Store Protocol `/sparql/graph-store` and YASGUI's **Load RDF** dialog) loads the same `2.91M` dataset in `24.1 s` (`120.8k statements/s`), alongside **pure-JDK OIDC/JWT bearer auth** (`tripatha.sparql.jwt.*`, RS256–RS512/ES256–ES512 JWKS mapped to cell-level visibility & RBAC), named multi-tenant API keys, opt-in SSRF-hardened SPARQL 1.1 `SERVICE` / `SERVICE SILENT` federation, W3C SHACL validation (`POST /sparql/validate`), query plan explain (`POST /sparql/explain`), W3C SPARQL 1.1 Service Description, OpenAPI 3.1 (`GET /openapi.yaml`) + self-hosted `/docs` explorer, write-invalidating result caching, online RocksDB hot-backups & on-demand `/admin/compact`, a published OCI Helm chart (`oci://ghcr.io/dgreco/tripatha/charts/tripatha`), automated Homebrew release formula (`deploy/homebrew/tripatha.rb`), a pure-RDF4J 6.1 remote client (`examples/rdf4j-remote/`), and a bidirectional **Spark 4.2 DataSource V2 reader & writer** (`O12`/`O12b`, `format("tripatha")` validated live on both 8-RS HBase 2.6.6 at `133.8k rows/s` and 8-TS Accumulo 2.1.6 at `96.2k rows/s`). Full per-template tables are in [PERFORMANCE-REVIEW.md](PERFORMANCE-REVIEW.md#phase-836-single-node-4-engine-benchmark-with-apache-jena-fuseki-640-tdb2--statsopt-o12b-spark-datasource-v2-writer-w3c-sparql-12-100-evallang-compliance-713761--937-and-remote-rdf4j-61-client).

### Run it yourself

The WatDiv comparison is `tripatha.loader/compare.sh` (BSBM is `tripatha.loader/compare-bsbm.sh --suite explore|bi|all`, multi-client HTTP concurrency is `tripatha.loader/compare-concurrent.sh`, RDF 1.2 is `tripatha.loader/compare-rdf12.sh`, LUBM OWL/RDFS inference is `tripatha.loader/compare-lubm.sh`, Full-Text + GeoSPARQL is `tripatha.loader/compare-search.sh`, live HTTP `POST` ingestion is `tripatha.loader/live-ingest-bench.sh`, and multi-endpoint cluster transaction fault injection is `tripatha.loader/cluster-tx-test.py`). It needs macOS or Linux and about 3 GB of disk at the default scale. The first run takes 30 to 45 minutes; later runs, which reuse the data and the loaded stores, about 25.
1. **Install what it needs.** `tripatha.loader/compare.sh --check` lists anything still missing, with the command that installs it. [tripatha.loader/README.md](tripatha.loader/README.md) has the full list for macOS and for Linux:
   - a JDK 25 with GraalVM's `native-image`: Oracle GraalVM gives the profile-guided build measured here, GraalVM Community the default build;
   - Maven;
   - a C++ compiler and Boost, for WatDiv;
   - QLever;
   - Apache Jena Fuseki (`brew install fuseki` on macOS, or download `apache-jena-fuseki` and set `FUSEKI_JAR=.../fuseki-server.jar` on Linux; omit `fuseki` from `--engines` to skip it).

   Oxigraph and WatDiv are downloaded and checked by the script.
2. **Run it** from the repository's root:

   ```bash
   tripatha.loader/compare.sh --build
   ```

   - It builds Tripatha's native executable.
   - It downloads, checks and builds WatDiv.
   - It generates the data (scale factor 100, about 10.9M triples) and 5 queries per template.
   - It loads every engine.
   - It measures each engine alone, with 1 run to warm up, then 3 warm-up and 10 timed runs per query.

   The data, the queries and the loaded stores are kept, so a second run only measures.
3. **Read the report:** `tripatha.loader/target/compare/compare-<date>.md`, and the same as CSV. It starts with each engine's version, settings, load time and size. It checks that the engines hold the same statements and return the same rows, and it leaves out of the means any query on which they don't. [Reading the comparison](tripatha.loader/README.md#reading-the-comparison) explains how each figure is made.

Options: `--scale N` (WatDiv's scale factor), `--per-template N`, `--engines tripatha,qlever,oxigraph,fuseki`, `--only C1,C2` (templates), `--warmup N`, `--runs N`.

WatDiv is the work of G. Aluç, O. Hartig, M. T. Özsu and K. Daudjee: *[Diversified stress testing of RDF data management systems](https://doi.org/10.1007/978-3-319-11964-9_13)*, ISWC 2014. It publishes no license, so it isn't part of this repository: the script fetches it from its publisher. It seeds its generator from the clock, so each machine gets its own dataset: compare figures only within one.

### Distributed Accumulo at 1B triples (and 10¹² scaling)

Measured on a 4-node ARM64 k3s cluster (8 × 2 GiB Accumulo 2.1.6 tablet servers, 4 × Spark 4.2.1 workers, CephFS) across 500M (`b500m_`), 1B (`b1b_`), and high-fan-out (`s100m_`) stores with text, geo, entity indexes and O36 value-range histograms ([PERFORMANCE-REVIEW.md](PERFORMANCE-REVIEW.md)):

- **Storage density:** `143.7 bytes/triple` compacted at 1B (`143.7 GB` total, down from `145.8 B/triple` at 500M) — about `144 TB` per copy at 10¹².
- **500M → 1B selective queries (M3):** doubling the store left ranges, cells, and latency flat across all eight anchored queries (`13.1–30.9 ms` 1-anchor p50; `61.2–304.0 ms` 100-anchor warm; `190.2–742.2 ms` cold). Over HTTP (`adaptive-lookups=true`), the 8-tserver cluster sustained **81.9 req/s** at 32 closed-loop clients and **74.3 req/s** at 80 req/s open-loop (`312.6 ms` p95).
- **1B concurrent star intersections & inference (O23, O39, O40, O41):** shortest-first leapfrog short-circuiting and adaptive merge-slice scaling sustained **1.69 req/s** at 32 clients on 12.2k-row stars (`+69%` QPS and `−44%` tserver CPU vs baseline; 1-client `class-3` dropped `3.38 → 1.21 s`). Distributing `SubjectMergeOptimizer` over RDFS/OWL `FixedStatementPattern` expansions (O41) cut inferred star `member-country` on 1B from `17.63 s` (`90,649` ranges) to **`614.8 ms`** (`40` ranges, **28.7× faster**).
- **Stateless read scaling on Accumulo 2.1 ScanServers (O42):** enabling `tripatha.accumulo.scan-consistency=eventual` with 4 stateless ScanServers (1/node) offloaded **95.6–98.4%** of tablet-server CPU while lifting 1B M3 32-client throughput `+19%` (`67.9 → 80.9 req/s`) and 16-client server-side star-intersection throughput `+39%` (`1.02 → 1.42 req/s`, p99 `−31%`).
- **Cell-level visibility labels & live O5 rebuild:** 50% labelled cells (`A,B,C`) added `+6.2%` compacted disk and `+0.4–3.4%` tserver CPU under full access, while partial access (`A`) ran `+46%` faster (`−26%` tserver CPU) via server-side filtering. Rebuilding a 10M full-text index live via O5 `loader rebuild` completed in `92 s` (`190.7k` statements/s) with `819/819` concurrent HTTP reads succeeding (`0` errors).
- **1T-shaped tablet & shard fan-out:** scaling to `512` tablets per statement table (`16×` `b1b_`) showed zero M3 selective latency penalty (`10.4–29.9 ms` 1-anchor; `144.6 ms` per 1,000-lookup batch on 16 threads), and `1,024` entity shards (`64×` `b1b_`) completed 2- and 3-list server-side intersections in `480–767 ms` on 8 servers.
- **Ingestion & HBase 10M cluster validation:** Spark bulk load ran at `~10k triples/s` per executor core on Accumulo (`6h 56m` for 1B on 4 cores) and Accumulo online writes sustained `15.0k triples/s` across all 3 indexes. On 8 HBase 2.6.6 region servers (`lookupThreads=4, prefetchAhead=true`, immediate region spreading after splits), distributed **Spark 4.2.1 HBase HFile bulk build (`--backend hbase`, 4 workers × 2 cores)** built and natively imported 10M triples with all 3 indexes in **`6m 04s`** (`2m 51s` write + `3m 02s` import for `193` gzip HFiles / `66.69M` cells, **`149.8 B/triple`**, `0` verification mismatches — **2.2× faster** than single-node `HBaseBulkImport` `13m 20s` and **4.4× faster** than online load `26m 38s`), balanced 16-client HTTP reached **21.5 req/s** (`A,B,C`) and **28.3 req/s** (`A`, 100% row-count parity with Accumulo), and live O5 `rebuild` sustained `2,421/2,421` concurrent HTTP reads with `0` errors (`345k` statements/s sort).

### Tripatha's own benchmark

The **join benchmark** (`tripatha.loader/bench.sh`) measures Tripatha's own optimizations on any of its three backends, in-process, over a generated store of 10M triples. It is how each optimization in [docs/ARCH.md section 20](docs/ARCH.md#20-speed-and-scale-the-optimizations) was measured, and it isn't used against other engines. See [tripatha.loader/README.md](tripatha.loader/README.md).

## Storage backends

`tripatha.backend` (endpoint) or `--backend` (loader) picks the store: `accumulo` (the default), `hbase` or `rocksdb`. They behave the same, labels included; the integration tests run on all three. One difference: asking for labels the account doesn't hold fails on Accumulo, but returns fewer rows on HBase. The endpoint checks its labels at startup on HBase; code that embeds the Sail must grant its account the labels it asks for. Data is not moved between them.

**HBase** needs:
- **HBase 2.6.x or 3.0.x** (optional server-side `IntersectionEndpoint`/`RangeCountEndpoint` protobuf endpoints require HBase 3.0.x; `CounterObserver` targets Java 11 and runs on both 2.6 and 3.0), with `org.apache.hadoop.hbase.security.visibility.VisibilityController` in both `hbase.coprocessor.master.classes` and `hbase.coprocessor.region.classes`, and `hbase.security.authorization=true`. Without that setting HBase ignores labels; Tripatha then refuses labelled data.
- **A normal account** for the endpoint and the loader: HBase superusers, and holders of its `system` label, see every cell whatever they ask for. Once labels have been registered through Tripatha (below), a store checks this when it opens and refuses to run as one. Before that, there is no canary to check against: it only logs a warning.
- **Registered labels.** HBase only accepts labels registered in advance. Register them, as a superuser, with the loader:
  ```bash
  tripatha.loader/run.sh labels --backend hbase --hbase-site /etc/hbase/conf/hbase-site.xml --labels A,B --grant-to tripatha
  ```
  This also writes a *canary* cell per label, which the endpoint reads at startup to check that its account holds every label of `tripatha.sparql.authorizations` (HBase would otherwise drop the missing ones silently).
- **The coprocessor jar**, for fast statistics, and for stars intersected and lookups counted in the servers: put `tripatha.hbase.coprocessor/target/tripatha.hbase.coprocessor-<version>.jar` on the region servers' classpath, or give its hdfs path as `tripatha.hbase.counters-jar`. Without it, set `tripatha.hbase.counters=increment`: HBase increments work everywhere but lock a row and sync the WAL for every counter write, and stars are intersected and lookups counted on the client.
  - Configure the same mode for every endpoint and loader of a store. A writer reads the counter table's mode from its descriptor, but an account that may not read descriptors (with HBase's `AccessController`, that needs ADMIN or CREATE) falls back to its configured mode. Writing in the wrong mode loses counts.
- Literals of more than about 32 KB (rows over 32,767 bytes, HBase's limit) are refused.
- **Finding the cluster:** give the cluster's `hbase-site.xml` (`tripatha.hbase.site`), or only a ZooKeeper quorum (`tripatha.hbase.conf[hbase.zookeeper.quorum]`), in which case Tripatha finds the cluster through ZooKeeper. HBase 3's client otherwise asks its masters (`hbase.client.bootstrap.servers`, by default `localhost:16000`).

**Accumulo** can intersect a star's posting lists on its tablet servers when the entity index is enabled (`tripatha.entity-index`). [Install the iterator JAR](tripatha.accumulo.iterators/README.md) on every tablet server's classpath. Build it with JDK 25 as usual. This module targets Java 17 so the same JAR works on Java 17 tablet servers. It also supplies `RangeCountingIterator`, which returns counts instead of transferring every matching cell for unused objects. Tripatha checks availability once per table and falls back to the client when a server cannot load an iterator. Reopen existing stores after deployment to refresh the check.

**HBase** intersects in its region servers, with the coprocessor jar above: the store attaches the endpoint `org.tripatha.hbase.coprocessor.IntersectionEndpoint` to the index tables it creates, and logs which way it intersects. It also attaches `org.tripatha.hbase.coprocessor.RangeCountEndpoint` to its statement tables, which counts the lookups of patterns whose object a query never uses; on a table created before it, add it the same way. An index table created before this release is intersected on the client, which is about as fast as without the index. To add the endpoint to one: `alter '<prefix>entity', METHOD => 'table_att', 'coprocessor' => '|org.tripatha.hbase.coprocessor.IntersectionEndpoint|1073741823|'` (with the jar's hdfs path before the first `|` if it isn't on the classpath).

**RocksDB** runs in a local directory in the endpoint or loader process. It intersects entity postings with native seeks and needs no separate server.

```bash
java -jar tripatha.sparql/target/tripatha.sparql-1.0.0-SNAPSHOT.jar --tripatha.backend=rocksdb --tripatha.rocksdb.path=/var/lib/tripatha
tripatha.loader/run.sh prepare --rocksdb-path /var/lib/tripatha --table-prefix tripatha_ --triples 10M
```

- **One process at a time** can open the directory. Stop the endpoint to run the loader on it, and load with `--threads`, not with one process per `--part`.
- **Labels are checked by Tripatha, not by a server.** There are no accounts, so every label counts as held: a request reads what its `auths` allow, up to `tripatha.sparql.authorizations`. Whoever can read the directory can read every statement, so protect it with file permissions.
- **A flush is atomic:** the statement tables, the indexes and the statistics of the writes since the last flush are stored together or not at all.
- **Rewriting a statement** keeps the last write. Accumulo and HBase keep the write with the newest timestamp, which differs only when timestamps are set out of order.
- Splits mean nothing here: `prepare` plans none.
- It is one database on one machine: no replication, and its size and speed are that machine's.

### Standalone: one program, no cluster, no JVM

`tripatha.standalone` is the endpoint and its query page with the RocksDB backend and nothing of Accumulo, HBase or Hadoop's clusters. It builds two things:

```bash
# an executable jar (needs Java 25)
mvn -pl tripatha.standalone -am package -DskipTests -DskipITs
java -jar tripatha.standalone/target/tripatha-1.0.0-SNAPSHOT.jar --tripatha.backend=rocksdb --tripatha.rocksdb.path=/var/lib/tripatha

# a native executable (needs GraalVM 25 with native-image to build; nothing to run)
mvn -Pnative -pl tripatha.standalone -am package -DskipTests -DskipITs
tripatha.standalone/target/tripatha --tripatha.backend=rocksdb --tripatha.rocksdb.path=/var/lib/tripatha
```

- The native executable takes the same settings as the jar, as arguments or as `TRIPATHA_*` environment variables. It starts in well under a second and uses far less memory than the JVM.
- It is built for the machine it is compiled on (Linux x64 and arm64, macOS). It unpacks RocksDB's native library into the temporary directory when it starts, so that directory must be writable.
- **Give a server a minimum heap** as well as a maximum, for example `-Xms4g -Xmx4g` before the other arguments. The executable's collector sizes its young generation from the minimum heap. Without one it stays small and collects every few tens of milliseconds on large queries.
  - On WatDiv's complex queries, `-Xms6g` made it about 21 % faster, and C3 about 38 %.
  - The cost: its memory then peaks at 1.7 GB instead of 0.4 GB.
- **A faster build:** `tripatha.standalone/build-optimized.sh` builds it with profile-guided optimization. On WatDiv it was 11–16 % faster overall, and 10–19 % on the complex queries.
  - It needs [Oracle GraalVM](https://www.graalvm.org/downloads/) for JDK 25, which is free to use and to redistribute at no charge under the [GraalVM Free Terms and Conditions](https://www.oracle.com/downloads/licenses/graal-free-license.html), but isn't open source. GraalVM Community, used by CI and the Docker image, has no profile-guided optimization.
  - It trains an instrumented build on the join benchmark's queries over a small generated store, then builds from that profile. That takes about 5 minutes after the modules are built.
- **High-concurrency workloads (32+ concurrent clients):** the default native executable uses Serial GC (lowest single-client latency and footprint). Under heavy multi-client concurrency at 100M+ scale, G1GC cuts tail latency in half and doubles throughput (on 109M WatDiv SF1000 at 32 clients: `51.0 req/s`, `p95 2,124 ms` vs `24.9 req/s`, `p95 4,368 ms` Serial GC):
  - **Linux (native executable):** pass `--gc g1` to `tripatha.standalone/build-optimized.sh --gc g1` (uses Oracle GraalVM's `--gc=G1`, Linux-only).
  - **macOS &amp; Linux (JVM executable jar):** run `TRIPATHA_HEAP=6g tripatha.standalone/run-g1gc.sh --tripatha.rocksdb.path=/var/lib/tripatha` (`-XX:+UseG1GC -XX:MaxGCPauseMillis=100 --enable-native-access=ALL-UNNAMED`).
- `tripatha.standalone/smoke-test.sh http://localhost:8080` runs a started endpoint through its result formats, updates, searches, triple terms, tracing and the query page's files. It empties the store first.
- The loader is not part of it: load through SPARQL updates, or with the loader jar while the endpoint is stopped.

## Transactions and ACIDity

By default (`tripatha.tx.enabled=false`), writes stream directly to storage for maximum bulk ingest speed. Enabling `tripatha.tx.enabled=true` activates an opt-in, backend-agnostic ACID layer across **RocksDB**, **Accumulo**, and **HBase** built on connection-scoped write buffering (real `rollback()` and read-your-own-writes), a crash-safe `<prefix>txlog` write-ahead journal with serialized pre-takeover recovery, and visibility-scoped graph/subject Optimistic Concurrency Control backed by native single-row compare-and-set (`ConditionalWriter`, `Table.checkAndMutate`, and RocksDB CAS) with background lease renewal and mid-apply lease fencing.

- **RocksDB (single-node)** adds native **Snapshot Isolation** (`org.rocksdb.Snapshot` + atomic multi-table `WriteBatch`) so readers never block writers and never see uncommitted or half-applied commits, with zero metadata-scan overhead. Every query reads one snapshot, inside a transaction or not, and a commit that contains `CLEAR` or `DROP` is stored in one step like any other. The exception is a commit larger than 256 MB that fails or is interrupted by a crash: readers may see a part of it until the journal replays it.
- **Accumulo & HBase (clusters)** add ordered seqlock consistent reads (`tripatha.tx.consistent-reads=true`, default) over bounded O(1) active-lock and journal slots so single queries and multi-graph read-only transactions never observe half-applied commits, while keeping unrelated named-graph reads non-blocking and preserving the zero-iterator storage layout.

See **[docs/ARCH.md §23 — Transactions and ACIDity across backends](docs/ARCH.md#23-transactions-and-acidity-across-backends)** for the full architecture, `<prefix>txlog` schema, fencing/recovery protocol, backend specifics, and operational boundaries, and **[docs/USER_MANUAL.md §7.5](docs/USER_MANUAL.md#75-transactions-crash-recovery--optimistic-concurrency-tripathatx)** for configuration and HTTP status semantics.

## Running the SPARQL endpoint

Build the endpoint, let the wizard write a launch script, then start it:

```bash
mvn -pl tripatha.sparql -am package -DskipTests   # tripatha.sparql/target/tripatha.sparql-<version>.jar
tripatha.sparql/configure.sh                        # asks for the settings, writes ./tripatha-sparql.sh
./tripatha-sparql.sh                                # asks for the Accumulo password, then starts
```

**What the wizard asks for:**
- **Java and the jar:** the paths, and the heap size.
- **Connection:** either the ZooKeeper servers, instance name and user, or an `accumulo-client.properties` file.
- **Password source:** where the launch script gets the password when it starts: the terminal, the `TRIPATHA_ACCUMULO_PASSWORD` variable, or a file only you can read. The password is never stored in the script.
- **Store:** table prefix, text, geo and entity indexes, inference and statistics.
- **Security:** the visibility labels requests may read, and the label written on inserted data.
- **Server:** port, listen address, query timeout, the longest timeout a request may ask for, and whether requests may be traced.

**Options and overrides:**
- `--output FILE` writes the script elsewhere.
- `--defaults` accepts every default without asking.
- Arguments given to the launch script are passed to the endpoint, for example `./tripatha-sparql.sh --server.port=9090`.

Without the wizard, pass the settings as arguments. Pass the password in the environment, not as an argument: other users can see arguments with `ps`.

```bash
read -rs -p 'Accumulo password: ' TRIPATHA_ACCUMULO_PASSWORD; export TRIPATHA_ACCUMULO_PASSWORD
java -jar tripatha.sparql/target/tripatha.sparql-1.0.0-SNAPSHOT.jar \
  --tripatha.accumulo.instance=accumulo --tripatha.accumulo.zookeepers=zk1:2181 --tripatha.accumulo.user=tripatha
```

On HBase, give the client configuration instead, and no password:

```bash
java -jar tripatha.sparql/target/tripatha.sparql-1.0.0-SNAPSHOT.jar --tripatha.backend=hbase \
  --tripatha.hbase.site=/etc/hbase/conf/hbase-site.xml --tripatha.sparql.authorizations=A,B
```

Instead of the connection arguments, `--tripatha.accumulo.client-properties` can point at an `accumulo-client.properties` file, such as the one `tripatha.loader/configure.sh` writes. If the file has no password, it comes from `TRIPATHA_ACCUMULO_PASSWORD`. Settings can also come from environment variables, for example `TRIPATHA_ACCUMULO_ZOOKEEPERS`. Defaults are in `tripatha.sparql/src/main/resources/application.yaml`.

| Setting | Default | Meaning |
|---|---|---|
| `tripatha.backend` | `accumulo` | The store: `accumulo`, `hbase` or `rocksdb` |
| `tripatha.accumulo.scan-consistency` | `immediate` | Accumulo read scan consistency: `immediate` (tablet servers, read-your-writes) or `eventual` (Accumulo 2.1 ScanServers for stateless horizontal read scaling; deletes always stay `immediate`; cannot be combined with `tripatha.tx.enabled=true`) |
| `tripatha.accumulo.scanner-threads` | adaptive | Positive integer to pin `query.numthreads` for Accumulo. Leave unset for 2–8 threads per statement lookup batch, or use `2` for the previous default. Independent of `tripatha.join-lookup-threads`. |
| `tripatha.rocksdb.path` | | With `rocksdb`: the directory of the store, created if missing |
| `tripatha.hbase.site` | `[]` | `hbase-site.xml` files (and `core-site.xml` for Kerberos) |
| `tripatha.hbase.conf[KEY]` | | Any HBase client setting, for example `tripatha.hbase.conf[hbase.zookeeper.quorum]=zk1,zk2` |
| `tripatha.hbase.user` | | With simple authentication only, the account to connect as |
| `tripatha.hbase.counters` | `coprocessor` | How new counter tables store deltas: `coprocessor` or `increment` |
| `tripatha.hbase.counters-jar` | | The hdfs path region servers load the coprocessor from, when it isn't on their classpath |
| `tripatha.hbase.labels-table` | `tripatha_labels` | The label canary table |
| `tripatha.table-prefix` | `tripatha_` | Prefix of the Tripatha tables, which are created if missing |
| `tripatha.inference` | `false` | Query-time OWL/RDFS inference |
| `tripatha.inference-refresh` | `5m` | How often the ontology is reloaded. Ontology changes take effect after the next reload. |
| `tripatha.stats` | `true` | Keep cardinality statistics on write and use them for join ordering |
| `tripatha.join-batch-size` | `1000` | Maximum left rows per batch. The first fetch uses up to 64 rows or a smaller applicable `LIMIT` plus `OFFSET`. Later windows double up to this size. Set to `1` to turn batching off. |
| `tripatha.adaptive-lookups` | `true` | At query start, cap lookup threads at the available processors divided by active endpoint queries, rounded down with a minimum of one. The configured lookup maximum still applies. Set `false` to keep the fixed per-query maximum under concurrency. |
| `tripatha.entity-prefetch` | `true` | Fetch the attributes a query reads for a batch of entities (its joins and `OPTIONAL`s on them) in one batch scan, instead of one per join or per row |
| `tripatha.cost-based-prefetch` | `false` | For [selective stars](docs/ARCH.md#2029-checking-a-required-pattern-before-prefetch-o38), use existing counts to decide whether to test one required pattern before fetching the remaining attributes. Requires statistics, batching and entity prefetch. |
| `tripatha.join-merge-ratio` | the backend's: 35 on Accumulo, 20 on HBase, 8 on RocksDB | Merge joins of a star's constant patterns (`?x :p :a ; :q :b`): a pattern up to this many times longer than the star's shortest is read in subject order and intersected with it, instead of looked up once per row; `0` turns them off |
| `tripatha.join-merge-single` | `10000` | A star pattern on its own (`?x a :C`, alone, counted, or driving a chain) whose list is at least this long is read like a merge of one list: its subjects only, in those slices; `0` leaves it to a plain scan |
| `tripatha.join-lookup-threads` | the store's: `4` on RocksDB and HBase, `16` on Accumulo | A batch of lookups whose ranges can't overlap (an entity chain's links) is read on this many threads, each reading, decoding and matching its share; `1` reads every batch on the request's thread |
| `tripatha.join-prefetch-ahead` | the store's: on for RocksDB, Accumulo and HBase | An entity prefetch (a query's joins and `OPTIONAL`s over a batch of entities) fetches its next window on another thread while the current one is joined |
| `tripatha.join-count-unused` | `true` | A joined pattern whose object no other part of the query uses (`?p :knows ?f`, `?f` nowhere else) has its lookups counted by the store instead of read, and each row repeated that many times |
| `tripatha.join-merge-slices` | `4` | Merge joins read their lists in up to this many slices of the subject space, cut at the store's split points and intersected on threads of their own; `1` reads each list whole |
| `tripatha.text-index` | `false` | Keep the full-text index (see [Search](#search)) |
| `tripatha.text-index-predicates` | `[]` | Predicates whose literals are text-indexed; empty means all |
| `tripatha.geo-index` | `false` | Keep the geospatial index |
| `tripatha.entity-index` | `false` | Keep the entity index (`<prefix>entity`): every subject filed under its predicate and object in a fixed number of shards, so stars of constant patterns are intersected shard by shard, and their counts, or a class's size, are counted by the store. Raises the store's version to 1.2.0 |
| `tripatha.entity-index-shards` | the store's | The entity index's shard count, fixed when it is built: about one per 200M triples of the expected size, 16 at least |
| `tripatha.rebuild-indexes` | `false` | At startup, build indexes that don't cover the stored data yet (for a large store, use the loader's `rebuild` instead) |
| `tripatha.sparql.authorizations` | `[]` | The most a request may read with. The store account must hold all of them; on HBase the endpoint checks it at startup. |
| `tripatha.sparql.default-visibility` | `""` | Visibility expression for inserted statements. Invalid expressions fail configuration binding before the store opens. |
| `tripatha.sparql.allow-request-visibility` | `false` | Let an update set its own label with `visibility=` |
| `tripatha.sparql.query-timeout` | `120s` | Maximum query or update time, unless the request sets `timeout=` |
| `tripatha.sparql.max-query-timeout` | `30m` | Longest time a request may ask for with `timeout=`; `0s` means no limit |
| `tripatha.sparql.allow-trace` | `true` | Let requests be traced (`trace=` and `/sparql/trace`, see [Tracing a query](#tracing-a-query)) |
| `tripatha.sparql.read-only` | `false` | Reject all SPARQL updates, bulk ingest, Graph Store writes, and `/admin/compact` with HTTP 403 |
| `tripatha.sparql.api-key` | `""` | Optional single shared secret required via `Authorization: Bearer` or `X-API-Key` on `/sparql/**` and `/admin/**` |
| `tripatha.sparql.api-keys.<name>.*` | `{}` | Named multi-tenant API keys (`secret`, `authorizations`, `default-visibility`, `read-only`, `allow-request-visibility`, `allow-admin`) — see [Multi-tenant API keys](#multi-tenant-api-keys-compaction--audit-logging) |
| `tripatha.sparql.jwt.*` | disabled | Pure-JDK OIDC/JWT bearer auth (`jwks-uri`, `issuer`, `audience`, `auths-claim`, `visibility-claim`, `roles-claim`) mapped directly to cell-level visibility and RBAC |
| `tripatha.sparql.result-cache-mb` | `0` | Bounded write-invalidating SPARQL query result cache in MiB (automatically partitioned by effective authorizations) |
| `tripatha.sparql.allow-federation` | `false` | Enable SSRF-hardened SPARQL 1.1 `SERVICE` / `SERVICE SILENT` federated queries (optionally scoped by `federation-allowed-hosts`) |
| `tripatha.sparql.audit-log` | `false` | Emit single-line JSON audit records under logger `org.tripatha.sparql.audit` (never logs API key secrets) |
| `tripatha.sparql.backup-dir` | `""` | Enable online zero-downtime RocksDB Checkpoint backups (`POST /admin/backup`, `GET /admin/backups`, `backup-retain`) |
| `tripatha.tx.enabled` | `false` | Enable opt-in ACID transactions (buffering, `<prefix>txlog` crash-recovery journal, OCC locks, RocksDB Snapshot Isolation, and cluster seqlock consistent reads; requires `immediate` scans on Accumulo) |
| `tripatha.tx.locking` | `graph` | Optimistic lock granularity when `tripatha.tx.enabled=true`: `graph`, `subject`, or `none` |
| `tripatha.tx.consistent-reads` | `true` | Enable ordered seqlock consistent reads on Accumulo/HBase when `tripatha.tx.enabled=true` (RocksDB uses native snapshots instead) |
| `tripatha.tx.lock-lease` | `30s` | Commit lease duration (automatically renewed in the background while applying writes; see [User Manual §7.5](docs/USER_MANUAL.md#75-transactions-crash-recovery--optimistic-concurrency-tripathatx)) |

To try the endpoint without a cluster (add `-Dspring-boot.run.jvmArguments=-Dtripatha.test.backend=hbase` for HBase):

```bash
mvn -pl tripatha.sparql -am install -DskipTests
mvn -pl tripatha.sparql spring-boot:test-run -Dspring-boot.run.main-class=org.tripatha.sparql.DevServer
```

Or with Docker, which needs neither a JDK nor Maven. It runs the same throwaway server, with both search indexes on:

```bash
docker compose up --build                     # then open http://localhost:8080/
TRIPATHA_BACKEND=hbase docker compose up --build   # on HBase instead of Accumulo
TRIPATHA_BACKEND=rocksdb docker compose up --build # on RocksDB: the data is kept in a volume
```

The first build downloads the dependencies and takes several minutes. `TRIPATHA_PORT` changes the published port.
- **Accumulo and HBase** run on a JVM with an in-process cluster. The data is lost when the container stops.
- **RocksDB** runs the [native executable](#standalone-one-program-no-cluster-no-jvm) on a small base image: it starts in about a second, and the data is kept in the `tripatha-data` volume until `docker compose down -v`. Compiling the executable takes a few more minutes and several GB of memory.

Either way this is for trying Tripatha out, not for running it.

### Query page

Open the server's root URL (for example `http://localhost:8080/`) for a query page built on [YASGUI](https://github.com/zazuko/Yasgui).

**Writing queries:**
- Syntax highlighting, autocompletion and several query tabs, which the browser remembers.
- SPARQL 1.2 syntax is accepted and highlighted. YASGUI itself checks SPARQL 1.1 only, so a query that uses 1.2 syntax is checked by the server when it runs, not while you type.
- Every new tab starts with the `rdf:`, `rdfs:`, `xsd:`, `text:`, `geo:`, `geof:`, `uom:` and `stats:` prefixes.

**Result tabs:**
- **Table** and **Response**, as in YASGUI. The table shows triple terms as `<<( s p o )>>` and marks a literal's text direction (`"..."@ar--rtl`).
- **Graph** draws an interactive **RDF 1.2 graph** from `SELECT`, `CONSTRUCT`, and `DESCRIBE` results — distinguishing IRIs, blank nodes, literals, directional language-tagged literals (`@ar--rtl` / `@en--ltr` with native Unicode BiDi), first-class triple terms `<<( s p o )>>` at arbitrary nesting depth (asserted vs. quoted-only), and `rdf:reifies` reifiers/annotations. **Right-click** any node or edge to expand connected nodes live against `/sparql` (outgoing, incoming, by specific predicate with live counts, RDF 1.2 annotations/reifiers, referencing statements, or `ASK` asserted check), switch between Force / Radial / Hierarchical layouts, inspect node properties, undo/reset expansions, or export SVG, PNG, and N-Triples 1.2.
- `CONSTRUCT` and `DESCRIBE` results are fetched as Turtle. When a result holds triple terms or directions, the page fetches it again as N-Triples, which it can read with those in them, so that is what **Response** then shows. A query written in SPARQL 1.2 is fetched as N-Triples straight away.
- **Map** draws every `geo:wktLiteral` in the results on an OpenStreetMap background. The background tiles need internet access; the rest of the page doesn't.
- **Chart** shows bar, line and pie charts of numeric results.

**Header fields,** remembered by the browser:
- **Authorizations** is sent as `auths=`, so a query reads with fewer labels than the server allows.
- **Timeout (s)** is sent as `timeout=`, so a long query can run for longer than the server's default, up to `tripatha.sparql.max-query-timeout`. Empty uses the default.
- **Trace** opens a panel on the right that shows what each query does in the store while it runs (see [Tracing a query](#tracing-a-query)).

The page's JavaScript and CSS are packaged into the jar at build time. Their licenses are listed at `/vendor/THIRD-PARTY-NOTICES.txt`.

### Using it

The endpoint is `/sparql` and follows the SPARQL Protocol, for SPARQL 1.1 and 1.2 queries and updates.

```bash
# update
curl -X POST http://localhost:8080/sparql -H 'Content-Type: application/sparql-update' \
  --data 'INSERT DATA { GRAPH <urn:g> { <urn:alice> <urn:knows> <urn:bob> } }'

# query (JSON results)
curl http://localhost:8080/sparql -H 'Accept: application/sparql-results+json' \
  --data-urlencode 'query=SELECT * WHERE { GRAPH ?g { ?s ?p ?o } }'
```

Supported forms:
- **Queries:** `GET ?query=`, `POST` with a form field `query=`, or `POST` with an `application/sparql-query` body.
- **Updates:** `POST` with a form field `update=`, or `POST` with an `application/sparql-update` body.
- **Dataset parameters:** `default-graph-uri`, `named-graph-uri`, `using-graph-uri` and `using-named-graph-uri`.

Result formats are chosen from `Accept`:
- **SELECT:** SPARQL JSON (default), SPARQL XML, CSV, TSV.
- **ASK:** JSON (default), XML.
- **CONSTRUCT/DESCRIBE:** Turtle (default), N-Triples, N-Quads, JSON-LD, RDF/XML, TriG.

Every format carries triple terms and text directions, with these exceptions:
- **CSV** has no types, as in SPARQL 1.1: a triple term is written as text, without the brackets around its IRIs.
- **JSON-LD** has no triple terms: each is written as an IRI starting with `urn:rdf4j:tripleTerm:`. Text directions are kept.

An unsupported `Accept` gets `406`. A malformed query or update gets `400`.

Tripatha extensions:
- `auths=A,B` narrows the read authorizations for one request; asking for more than is configured gets `403`.
- `visibility=A&B` labels the statements an update inserts, if `allow-request-visibility` is on.
- `timeout=600` sets this request's time limit, in seconds. More than `tripatha.sparql.max-query-timeout` gets `403`; anything but a positive whole number gets `400`.
- `trace=<id>` streams what the request does in the store to `/sparql/trace/<id>` (see [Tracing a query](#tracing-a-query)).

### Multi-tenant API keys, compaction & audit logging

Tripatha supports both a single shared secret (`tripatha.sparql.api-key`) and **named multi-tenant API keys** (`tripatha.sparql.api-keys.<name>.*`) that bind every HTTP caller directly to Tripatha's native cell-level visibility engine across RocksDB, Accumulo, and HBase:

- **Per-tenant read isolation (`authorizations`):** Each key declares the exact visibility labels it may read (validated at startup to be a subset of `tripatha.sparql.authorizations`). Requests may narrow with `?auths=` but never widen (`403 Forbidden`).
- **Automatic write visibility stamping (`default-visibility`):** Every triple written by a tenant via SPARQL Update (`POST /sparql`), streaming bulk ingest (`POST /sparql/data`), or W3C Graph Store (`POST`/`PUT /sparql/graph-store`) is automatically stamped with the tenant's visibility expression across all statement and secondary index tables. Keep `allow-request-visibility: false` (default) so tenants cannot stamp data into another tenant's visibility namespace.
- **Role & admin isolation (`read-only`, `allow-admin`):** Read-only keys receive `403` on mutations and see `sd:SPARQL11Update` omitted from W3C Service Description. `/admin/**` (`/admin/backup`, `/admin/backups`, `POST /admin/compact?wait=true|false`) requires `allow-admin: true` (default `false`).
- **Constant-time auth & zero cross-tenant cache bleed:** Credentials (`Authorization: Bearer <secret>` or `X-API-Key: <secret>`) are matched in constant time across all configured keys (`MessageDigest.isEqual`, no short-circuiting). When `result-cache-mb > 0`, cache keys include the caller's effective authorizations so identical SPARQL queries never leak across tenants. `/health`, `/ready`, `/metrics`, `/docs`, and UI assets remain accessible without an API key.
- **Structured JSON audit logging (`tripatha.sparql.audit-log=true`):** Emits one single-line JSON record per completed operation under logger `org.tripatha.sparql.audit` containing `principal`, `op`, `auths`, `status`, `cache`, `elapsedMs`, and a sanitized snippet (never the secret).

See [docs/USER_MANUAL.md §4](docs/USER_MANUAL.md#4-multi-tenant-api-keys--cell-level-visibility-isolation) and [examples/multi-tenant-apikeys.yaml](examples/multi-tenant-apikeys.yaml) for the complete schema, end-to-end `curl` walkthrough, and Kubernetes Helm Secret deployment (`existingApiKeysConfigSecret`).

## Tracing a query

A trace shows how a query or an update maps onto the store, live:
- **the plan:** RDF4J's query tree as parsed, then after Tripatha's rewrites, with the join order, the cardinality estimates and which joins are batched (`RyaBatchedJoin`, or `RyaEntityPrefetch` for a chain of attribute lookups);
- **every scan:** the table, the operation (Accumulo's `Scanner`, `BatchScanner`, `BatchDeleter`; HBase's `Scan`, `Get`, `BatchScan`), the ranges (with the separator bytes shown as `⟨00⟩`, `⟨01⟩`, `⟨ff⟩`), the column families and server-side filters, the authorizations, how many entries came back and the time spent in the store;
- **why each scan happened:** for example `query planning › statistics: PREDICATE count of …`, `lookup <urn:alice> <urn:knows> ? on SPO`, or `batched join: 5 right-hand lookups fetched together`;
- **every flush of writes:** the mutations, cells, deletes and bytes sent to each table;
- **progress of long scans:** about once a second, each scan that has run for a second reports the entries it has read so far, the last row it reached, and how long it has been waiting for the servers;
- **a summary** per table.

**On the query page:** tick **Trace** in the header.
- **The panel:** a panel on the right of the editor and results fills in while each query runs. Its header shows how long the query has been running, and a running scan's card shows where it has got to.
- **Query tabs:** each query tab has its own trace, and the panel shows the selected tab's. A query keeps being traced while you look at another tab.
- **Resizing:** drag its left edge (or focus it and use the arrow keys; double-click resets the width).
- **Folding:** fold it into a tab on the right edge with **⟩**; the tab shows a dot while the selected tab's traced query runs.
- **Memory:** the browser remembers the width and whether the panel is folded. On narrow screens the panel sits under the results.

**Over HTTP:** pick a random id of 16 to 64 letters, digits, `-` or `_`. Read the stream, and send the request with the same id:

```bash
ID=$(uuidgen)
curl -N http://localhost:8080/sparql/trace/$ID &        # Server-Sent Events: note, plan, scan, progress, scan-end, flush, summary, end
curl http://localhost:8080/sparql --data-urlencode 'query=SELECT * WHERE { ?s ?p ?o } LIMIT 5' --data-urlencode "trace=$ID"
```

- **Order:** either side may come first; events wait (up to 2 minutes) for the stream.
- **One use per id:** each id serves one request; reusing it gets `409`.
- **Closing:** the stream always ends with an `end` event whose status is `ok`, `error` or `timeout`.
- **Size:** a trace reports up to 1,000 scans and flushes one by one; the summary counts them all.

**Without the endpoint:** the same trace is available from Java. Every backend's store reports to the thread's trace, so tracing the thread that runs a query is enough:

```java
try (StoreTrace.Scope scope = StoreTrace.start(event -> System.out.println(event));
        TupleQueryResult result = conn.prepareTupleQuery(query).evaluate()) {
    result.forEach(row -> { });
}
```

Tracing costs nothing for requests that don't ask for it. `tripatha.sparql.allow-trace=false` turns it off on the endpoint.

## Approximate counts

Counting the statements of each graph with `COUNT(*)` reads every statement, which takes minutes on a large store. The statistics answer the same question approximately, with a handful of reads:

```sparql
PREFIX stats: <urn:tripatha:stats#>
SELECT ?graph ?statements WHERE { ?graph stats:approxSize ?statements }
ORDER BY DESC(?statements)
```

- **What it returns:** one row per named graph with data the request may see, with its number of statements as an `xsd:long`. The default graph has no IRI, so it isn't listed. `stats:approxSize` combines with the rest of a query like any pattern.
- **Classes and predicates** come from the same counters, with a handful of reads too:

  ```sparql
  PREFIX stats: <urn:tripatha:stats#>
  SELECT ?class ?members WHERE { ?class stats:approxInstances ?members } ORDER BY DESC(?members)
  SELECT ?statements WHERE { <http://example.org/Person> stats:approxInstances ?statements }
  SELECT ?predicate ?statements WHERE { ?predicate stats:approxTriples ?statements }
  ```

  `stats:approxInstances` counts a class's `rdf:type` statements as stored, without inference. `stats:approxTriples` counts a predicate's statements. With the class or predicate given, a single counter is read, so the answer costs the same at any size.
- **Requirements:** statistics, which are on by default (`tripatha.stats`).
- **Approximate:**
  - a statement inserted twice counts twice;
  - a predicate used for the first time in the last 5 minutes may not be counted yet.

## RDF 1.2

Tripatha stores and queries RDF 1.2 data, on every backend:

```sparql
# An annotation says something about a statement. ~ names it; without ~ it is a blank node.
INSERT DATA {
  <urn:alice> <urn:knows> <urn:bob> ~ <urn:claim1> {| <urn:since> 2019 ; <urn:source> <urn:survey> |} .
  <urn:bob> rdfs:label "بوب"@ar--rtl .          # a literal with a text direction
}

# The statements with their annotations
SELECT ?who ?since WHERE { <urn:alice> <urn:knows> ?who {| <urn:since> ?since |} }

# The same, written with a reified triple, and with the reifier
SELECT ?who ?claim WHERE { << <urn:alice> <urn:knows> ?who ~ ?claim >> <urn:since> ?since }

# Triple terms are values: <urn:claim1> rdf:reifies <<( <urn:alice> <urn:knows> <urn:bob> )>>
SELECT ?claim ?term (OBJECT(?term) AS ?who) WHERE { ?claim rdf:reifies ?term FILTER(isTRIPLE(?term)) }
```

- **Triple terms** (`<<( s p o )>>`) are stored as object values, nested to any depth, and compared exactly: deleting one deletes that term only. `TRIPLE`, `SUBJECT`, `PREDICATE`, `OBJECT` and `isTRIPLE` work on them.
- **Annotations and reified triples** are shorthand for `rdf:reifies` statements, in data and in patterns. Annotating a statement doesn't assert it twice, and deleting an annotation leaves the statement.
- **Text direction:** `"..."@ar--rtl` and `"..."@ar` are different values. `LANGDIR`, `hasLANG`, `hasLANGDIR` and `STRLANGDIR` work on them.
- **Speed:** a pattern with a triple term reads only what it needs. With the term's subject known (`?claim rdf:reifies <<( <urn:alice> ?p ?o )>>`), it reads just the range of terms about that subject; a [trace](#tracing-a-query) shows it.
- **Existing stores** need no migration: RDF 1.1 data is stored exactly as before.
- Visibility labels, named graphs, statistics and the search indexes treat these statements like any others.

Limits:
- A triple term can only be an object, as RDF 1.2 defines.
- A triple term is part of its statement's row key, so each level of nesting makes the row longer. On HBase a row can't exceed 32,767 bytes.
- An older Tripatha can't read a store that holds triple terms: its scans fail with "Bytes not deserializable" when they reach one.
- Inference doesn't look inside triple terms.

Some behaviour comes from RDF4J 6.1's SPARQL parser:
- In a `WHERE` pattern, the reifier after `~` must be an IRI or a blank node; to get it as a variable, use the reified form (`<< s p o ~ ?r >>`). A `~ <reifier>` with no `{| |}` block after it is ignored there.
- In a `WHERE` pattern, an annotation after a list of objects (`?s ?p ?a, ?b {| ... |}`) is refused, and only the first `{| |}` block of a statement is used.
- `STR()` of a triple term returns a string instead of raising an error.
- Turtle and TriG results write annotations as plain `rdf:reifies` statements, never as `{| |}`.

## Search

### Text

`text:matches(?literal, "query")` is true when a string literal (`xsd:string` or language-tagged) satisfies a text query:

```sparql
PREFIX text: <urn:tripatha:text#>
SELECT ?doc ?label WHERE {
  ?doc rdfs:label ?label .
  FILTER(text:matches(?label, "alice AND (bob OR caro*) AND NOT \"old draft\""))
}
```

- **Operators:** `AND` (or just a space), `OR`, `NOT`, parentheses, `"exact phrases"` and `prefix*`. They are recognised only in upper case, so `cats and dogs` searches for three words.
- **Matching:** case and accents are ignored, so `café` matches `Cafe`.
- **Words:** a word is a run of letters and digits, so `e-mail` is the phrase "e mail". Each Chinese or Japanese ideograph or hiragana character is a word of its own.
- **Not supported:** stemming, stop words and ranking. `running` doesn't match `run`.
- **Errors:** a malformed query gets a `400`.

### Geo

The GeoSPARQL functions (`geof:sfWithin`, `geof:distance`, `geof:relate`, the `eh*` and `rcc8*` relations, …) work on `geo:wktLiteral` values:

```sparql
PREFIX geo:  <http://www.opengis.net/ont/geosparql#>
PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
PREFIX uom:  <http://www.opengis.net/def/uom/OGC/1.0/>
SELECT ?place WHERE {
  ?place geo:hasGeometry ?g . ?g geo:asWKT ?wkt .
  FILTER(geof:distance(?wkt, "POINT(12.49 41.89)"^^geo:wktLiteral, uom:metre) < 5000)
}
```

- Coordinates are longitude/latitude (CRS84).
- GML and WKT with a CRS prefix are not supported.
- WKT that doesn't parse is stored but never matches.

### The indexes

Without an index, these filters still work: they check every candidate, so they are slow on large data.

`tripatha.text-index` and `tripatha.geo-index` add an index table each (`<prefix>text`, `<prefix>geo`). The text index also keeps each word's number of postings (`<prefix>textcount`, a few MB), so a search for a common word and a rare one is driven by the rare one. On Accumulo, give the endpoint's and the writers' accounts that table like the others. A store whose text index is older than the counts plans as before until the index is rebuilt.

**What the index can speed up:**
- **Text:** queries with at least one word that every match must contain. `NOT x`, or prefixes under 3 characters, fall back to scanning.
- **Geo:** relations that imply intersection (`sfWithin`, `sfIntersects`, `sfContains`, `sfOverlaps`, `sfTouches`, `sfCrosses`, `sfEquals` and their `eh*`/`rcc8*` equivalents, or `geof:relate` with such a pattern). Also `geof:distance(?g, point, unit) < d` (or `<=`, or reversed).

**How results stay correct:**
- The index only narrows the candidates down.
- Every hit is read back from the statement tables with the reader's authorizations, and the filter always makes the exact check.
- So results are exactly the same as without the index, and nothing under a label the reader lacks is returned.

**When the index is not used:**
- The query sets Tripatha's `query.limit` option. SPARQL `LIMIT` is fine.
- An embedded query sets the binding `query.useindex` to `false`.
- The plan starts elsewhere and looks up each subject directly. That lookup is cheaper anyway.

**Lifecycle:**
- **Turning an index on for a store that already has data:** queries don't use the index until it is built.
  - **For a large store,** run the loader's `rebuild` with the endpoint's index options (`tripatha.loader/run.sh rebuild --table-prefix P --entity-index …`). It reads `spo` on parallel threads and processes, imports the index as sorted files, and resumes after a failure. The endpoint may keep writing meanwhile with the index on: deletes are recorded and replayed, graph drops are refused until the job is done, and queries start using the index on their own within a minute of it.
  - **For a small one,** start once with `tripatha.rebuild-indexes=true`.
  - **Either way** the build reads every statement with the account's labels, so it must hold every visibility label in the store.
- **Turning an index off:** delete its table (for the text index, `<prefix>textcount` too), or the store refuses to start. An index that stopped receiving writes would silently miss data.
- **Changing the indexed predicates:** this also needs a rebuild.

## Loading synthetic data

`tripatha.loader` generates a synthetic dataset and writes it into a store in parallel, through the normal write path, for stress tests up to billions of triples.

**The data:**
- about 7.5 triples per entity, over 11 classes: people, organizations, companies, cities, landmarks, events, products, reviews, articles, sensors and observations;
- labels and descriptions in 11 languages, numbers, dates, and power-law links between entities;
- points and polygons, named graphs, and optional visibility labels;
- optionally RDF 1.2 data: with `--rdf12-fraction F`, that share of the links between entities is annotated (a reifier of the link's triple term, with a certainty and sometimes a date), and that share of the language-tagged labels gets a base direction. Everything else is the dataset the same options give without it. The default is 0, an RDF 1.1 dataset.

Each entity depends only on the seed and its number, so any process can generate any part of the dataset, and writing a part again produces the same keys.

```bash
tripatha.loader/configure.sh   # once: asks for the store (Accumulo, HBase or RocksDB) and the connection, writes a file in ~/.tripatha
R=tripatha.loader/run.sh       # builds the jar on first use; --build rebuilds it
C="--accumulo-properties $HOME/.tripatha/accumulo-client.properties"   # HBase: C="--hbase-properties $HOME/.tripatha/hbase.properties"
                                                                     # RocksDB: C="--rocksdb-path $HOME/.tripatha/rocksdb"

$R check $C                                                # connection, servers, the account's rights
$R dry-run --triples 1B --text-index --geo-index           # no cluster: speed, bytes per triple, network ceiling, stored counters
$R prepare $C --table-prefix big_ --triples 1B --text-index --geo-index
$R load    $C <the dataset options prepare printed> --threads 8
$R load    $C <same options> --resume                       # after Ctrl-C or a failure
$R build   $C <the dataset options prepare printed> --threads 8 --work-dir /data/build   # or: files imported
$R verify  $C <same options> --sample 1000
$R drop    $C --table-prefix big_ --confirm big_
```

- **Connection:** `tripatha.loader/configure.sh` asks which store the loader writes to, writes a connection file readable only by you, and can test it right away.
  - Its first question is the store (1 Accumulo, 2 HBase), which matters when answers are piped in. `--output FILE` writes elsewhere, and `--defaults` answers from the environment without asking (`TRIPATHA_BACKEND=hbase` picks HBase).
  - **Accumulo:** an `accumulo-client.properties` file, for `--accumulo-properties`. The password can be stored in the file, or left out and read from `TRIPATHA_ACCUMULO_PASSWORD` when the loader starts. Without a file, set `TRIPATHA_ACCUMULO_ZOOKEEPERS`, `TRIPATHA_ACCUMULO_INSTANCE`, `TRIPATHA_ACCUMULO_USER` and `TRIPATHA_ACCUMULO_PASSWORD`. `--zookeepers`, `--instance` and `--user` also work, but the password is never accepted as an argument.
  - **HBase:** a file of HBase settings, for `--hbase-properties` (which selects HBase): the cluster's `hbase-site.xml` or a ZooKeeper quorum, the account, and the counter mode. Without a file, give `--backend hbase` with `--hbase-site /etc/hbase/conf/hbase-site.xml` (or `--hbase-conf 'hbase.zookeeper.quorum=zk1,zk2'`) and `--hbase-user`. Options win over the file, and the file over `TRIPATHA_HBASE_*`.
    - Every loader and endpoint of a store must use the same counter mode. If the coprocessor isn't on the region servers' classpath, give `prepare` its hdfs path with `--hbase-counters-jar` (the wizard asks for it).
    - Register the dataset's labels first, as an HBase superuser: `labels --labels A,B --grant-to ACCOUNT`, with `--hbase-user=SUPERUSER` (or `--hbase-user=` for the process user). The loading account itself must not be a superuser: the loader refuses one.
- **`prepare` first, once per dataset:**
  - creates the tables with the indexes ready and splits them at split points sampled from the data:
    - each table into tablets or regions of about `--tablet-size` (10G) on disk, from its estimated size;
    - into at least 4 per server;
    - `--splits N` asks for N per table instead.

    The estimate is the keys a sample of entities writes, over a compression of `--compression` (7, what the statement tables measured). At 1T that is about 2,000 splits each for `spo`, `po` and `osp`. On HBase the points are split in rounds, all regions at once, so thousands take a few minutes, not hours;
  - makes `--tablet-size` the size at which Accumulo or HBase splits the tables on their own (Accumulo's default is 1 GB, which at 1T would make about 160,000 tablets);
  - writes the ontology, 200 countries and a description of the dataset;
  - prints the `load` commands and the endpoint flags that match.
  `load` refuses a store prepared for another dataset or with other index settings.
- **Parallelism:** `--threads` writers per process. `--part K --parts N` divides the entities between processes, on one or more machines.
- **Resuming:** progress is saved after each flush (every `--commit-interval`), and `--resume` continues from there. After a crash with `--durability` below `sync`, run `verify`.
- **`build` instead of `load`:** the same cells, written as sorted files in the store's own format and imported, bypassing the write path.
  - **Phases:** it sorts the dataset into runs in `--work-dir`, merges them into one file per table and tablet, then imports them. `--phase sort|merge|import` runs one, and `--resume` continues after a failure.
  - **Counters:** it leaves out every counter total of 1 except `p`'s (with `--stats-ones skip`), so the built `eval` table is much smaller. The datatype markers stay.
  - **Speed:** at 10M triples with every index:
    - RocksDB: 64 s against `load`'s 96 s. The store comes out compacted: 2.7 GB against 8.0 GB before `load`'s compaction.
    - The Accumulo test cluster: 70 s against 906 s. Its counter table is 26 MB instead of 251 MB.
    - The HBase test cluster, at 3M triples: 31 s against 45 s. Its write path runs in-process, so it gains least there.
  - **Accumulo:** files are RFiles imported with a load plan, one per tablet.
    - The account needs the bulk-import permission on the tables.
    - The tablet servers must read the work directory. It is a local path today (the build's progress files are local), so use one they can read too: the same machine, or a mounted shared file system. HDFS work directories come with the first cluster run.
    - With `--part K --parts N`, the parts share the sort and the merge; one process then runs `--phase import`.
  - **HBase:** HFiles whose visibility tags hold the labels' ordinals, bulk-loaded as the loading account.
    - **Ordinals:** HBase shows them to superusers only, so the `labels` command records each one in its label's canary. Labels registered before that need `labels` run once more before a build.
    - **Labels held:** the loading account must hold every label of the data.
    - **Counter mode:** the build needs the coprocessor mode, the default. In increment mode it refuses, because an imported counter would replace the store's instead of adding to it: use `load` there.
  - **Space:** the work directory needs about 160 bytes per triple, compressed, until the import. `--spill-memory-mb` (1024, all threads together) is the memory for cells waiting to be sorted.
  - The progress file holds a watermark and the few blocks done above it, so it stays a few bytes at any size; 1T in one process is about 134 million blocks.
  - A file written by an earlier loader is read and rewritten in this form, which earlier loaders refuse rather than starting over (that would add the done blocks' counters twice).
- **On a Spark cluster:** `tripatha.spark` runs the bulk build as a Spark job, for Accumulo. Executors write the cells into RFiles on Accumulo's own volume (S3 or HDFS), and the driver imports them. It reads this dataset, or N-Triples and N-Quads files. Spark 4.2 on Java 25; see [tripatha.spark/README.md](tripatha.spark/README.md). At 10M triples on one machine it takes 63.5 s against `build`'s 50.8 s, and loads WatDiv's 10.95M triples from N-Triples in 52.3 s; on a cluster every executor sorts and writes.
- **Statistics:** a load doesn't write a subject's counters whose total is 1. The planner reads a missing counter as 1, so join orders are unchanged. `dry-run` reports the counter cells a load leaves once they are summed, per family, over the first `--counter-sample` entities (20K).
  - This leaves out about half of the counter cells: 8.2 cells per triple are sent instead of 11.6.
  - It is exact because a block holds whole entities, and no subject appears in two entities.
  - `--stats-ones keep` writes every counter. It is a dataset option, so repeat it on every command, as `prepare` prints.
- **Throughput:** with statistics and both indexes on, each triple sends about 870 bytes to the tablet servers (`dry-run` shows the breakdown per table), so a 1 Gbit/s link carries about 135k triples/s. `--stats off` or fewer indexes send less. `--durability flush` trades crash safety for speed, and `--max-rate` caps a process.
- **Too many writers:** more writers than the cluster can absorb can starve ZooKeeper, and a tablet server that loses its ZooKeeper lock exits. Raise `--threads` gradually and watch the cluster.
- **Disk:** after compaction, a test load took about 160 bytes per triple with statistics and both indexes: about 50 for statistics, 42 for text, 21 for each of spo, po and osp, and 1 for geo. That load wrote every counter. Leaving out the subject counters of 1 should save about two thirds of the statistics bytes, an estimate not yet measured. Multiply by the replication factor of the storage.
- **Exit codes:** 0 done, 1 failed or interrupted (resume it), 2 bad arguments or a store that doesn't match.

## Embedding the Sail

```java
try (AccumuloClient client = Accumulo.newClient().from("accumulo-client.properties").build()) {
    StoreRdfConfiguration conf = new StoreRdfConfiguration();
    conf.setTablePrefix("tripatha_");
    conf.setInfer(true);                       // optional
    conf.setTextIndex(true);                   // optional: text:matches index
    conf.setGeoIndex(true);                    // optional: GeoSPARQL index
    SailRepository repo = RyaSailFactory.createRepository(AccumuloStore.wrap(client), conf);
    repo.init();
    try (RepositoryConnection conn = repo.getConnection()) {
        conn.prepareUpdate("INSERT DATA { <urn:a> <urn:p> <urn:b> }").execute();
    }
    repo.shutDown();
}
```

On RocksDB, open the directory: `RocksStore.open(Path.of("/var/lib/tripatha"))` (close the store when done). On HBase, wrap a connection the same way: `HBaseStore.wrap(connection, user)` (the caller closes the connection), or open a store of either backend from its settings with `Stores.open("hbase", settings)` (see `HBaseStoreProvider` for the settings).

## Notes

- By default (`tripatha.tx.enabled=false`), writes stream directly to the store for maximum bulk throughput (rollback is a no-op). Enable `tripatha.tx.enabled=true` for connection-buffered `rollback()`, read-your-own-writes, crash-safe `<prefix>txlog` commit journaling with lease renewal and mid-apply fencing, visibility-scoped OCC (`graph`/`subject`), and native RocksDB Snapshot Isolation (see [User Manual §7.5](docs/USER_MANUAL.md#75-transactions-crash-recovery--optimistic-concurrency-tripathatx)).
- `xsd:dateTime` values are stored as UTC milliseconds, so the original time-zone offset is not kept.
- Literals with the datatype `urn:tripatha/2012/05#tripleTerm` are refused: Tripatha uses that IRI inside its row keys for triple terms.
- Literals containing the control characters U+0000 or U+0001 are rejected, because those bytes separate the parts of a row key. Graph IRIs and statement qualifiers containing U+0000 are rejected too: on HBase that byte separates the column names.
- `size()` and the list of named graphs scan the data. They cost time in proportion to the store or graph size.
- Statistics are approximate, since re-inserting an existing statement counts it twice. They only affect join order.
