# Tripatha performance review

## Phase 8.40 `v1.3.0` Official 5-Engine Baseline (`O60b`, `O63`, `O63b`, `O64`, `O65`, RocksDB 11.14.0, Spring Boot 4.2.1, Google S2)

**26 December 2026 · Branch `release/1.3` (`v1.3.0`, 12-core Apple Silicon macOS, 26 GB RAM, NVMe, Oracle GraalVM 25 PGO)**

Full fresh 5-engine sweeps (`tripatha,qlever,oxigraph,fuseki,virtuoso`) on the `v1.3.0` PGO native binary (`-Xms6g -Xmx6g`):

- **WatDiv SF100 (`10,901,897` unique statements, 100/100 exact parity across all 5 engines):**
  - **All 100 queries:** **Tripatha `1.7 ms`** (`0.39 GB`) vs Virtuoso `0.8 ms` (`0.49×`, `0.50 GB`), Fuseki `2.6 ms` (`1.53×`, `1.28 GB`), Oxigraph `3.3 ms` (`1.91×`, `1.22 GB`), QLever `9.0 ms` (`5.23×`, `0.29 GB`).
  - **By shape:** Linear **`1.1 ms`**, Star **`0.8 ms`**, Snowflake **`1.3 ms`**, Complex **`35.0 ms`** (`1.53×` vs QLever `53.4 ms`, `3.23×` vs Fuseki `113.2 ms`, `11.5×` vs Oxigraph `401.7 ms`; `C2` **`12.2–13.2 ms`** = **`2.80×`** faster than QLever `35.3 ms` and **`6.3×`** faster than Fuseki `79.0 ms`).
- **BSBM 10M (`10,102,032` statements, `-pc 28500`, all 5 engines):**
  - **Explore (55 comparable, 3+10 runs):** **Tripatha `1.2 ms`** (`1.18 GB`) vs Virtuoso `0.8 ms` (`0.69×`), Oxigraph `1.4 ms` (`1.25×`), Fuseki `2.7 ms` (`2.33×`), QLever `12.1 ms` (`10.45×`); **#1 of all 5 on `E06` (`15.4 ms`)** vs Fuseki `25.5`, QLever `26.3`, Virtuoso `28.3`, Oxigraph `125.1 ms`.
  - **BI (26 comparable, 30 s cap, 1+3 runs):** **Tripatha solves 40/40 (`52.8 ms` geo-mean)** — the **only engine of all 5** to solve all 40 (`B04-03` in **`2.88 s`** while QLever, Oxigraph, Fuseki, and Virtuoso all timed out at 30 s). Across 26 comparable queries: **Tripatha `51.9 ms`** vs Virtuoso `7.5 ms*`, QLever `27.7 ms`, Fuseki `272.0 ms` (**`5.25×` faster**), Oxigraph `846.0 ms` (**`16.32×` faster**). (*Virtuoso timed out on 5/5 `B04` and returned 0 rows on 5/5 `B05`.)

---

## Phase 8.39 Single-Instance 1 Billion Triples, 100M BSBM, YAGO 4.5, Endurance Soaks & `O58`–`O62` (`v1.2.22`–`v1.2.27`)

**26 December 2026 · Branch `release/1.2` (`v1.2.22`–`v1.2.27`, 12-core Apple Silicon macOS, 26 GB RAM, NVMe, Oracle GraalVM 25 PGO)**

- **1.005 Billion triples out-of-RAM on one 26 GB laptop (WatDiv SF9200, `v1.2.22`):** Hardened `RocksBulkFileLoader` (parallel 64-way multi-pass `parallelSkewSplit` targeting `96 MB` sub-buckets, serialized `INGEST_LOCK`) and `RocksDatabase` (`max_open_files = 4096`) to load **`1,011,015,502` input → `1,004,518,524` unique statements** in **`2,191 s`** (`461,860 stmts/s`, `< 5 GB` RSS) into **`37.95 GB`** (`37.8 B/triple`, linear from 10M to 1B). Achieved **100/100 exact parity** with QLever (`60.3 vs 34.6 ms`; `S1 0.9–1.1 ms` = **`85–107×` faster**, `F5 0.9–1.4 ms` = **`17–22×` faster**, `C3` **`39,271,967` rows** streamed in **`34.3 s`** at `3.9 GB` RSS) and passed a 60 s mixed HTAP + `3× SIGKILL` soak (`38.8 req/s`, `0` errors, `0.65 s` WAL recovery).
- **Join & real-world KG optimizations (`O55c`, `O55d`, `O58`, `O58b`, `O59`, `O60`, `O61`, `O62`):**
  - **WatDiv SF100 (`10.9M`, 100/100 exact parity):** dropped to **`1.6 ms`** vs QLever `8.6–8.7 ms` (**`5.35–5.48×` faster**; Star `0.7–0.8 ms`, Complex `33.0–33.2 vs 52.8–54.1 ms`, `C2 11.1–11.4 ms` = **`3.07–3.14×` faster than QLever**, `S3 1.8 ms` = **`3.04×` faster**).
  - **WatDiv SF1000 (`109.1M`, `4.00 GB`, 100/100 exact parity):** **`7.7 ms`** vs QLever `12.6 ms` (**`1.64×` faster**; `S3` cut `60.5 → 19 ms`, `C1` `152 → 85 ms`, `C2` `890 → 330 ms`).
  - **BSBM 100M (`100,061,705` triples, `-pc 285000`):** **5-engine Explore `2.1 ms`** (`1.43×` vs Oxigraph `3.1 ms`, `2.67×` vs Fuseki `5.7 ms`, `10.73×` vs QLever `23.1 ms`, Virtuoso `1.5 ms`; **#1 of all 5** on `E06` `119.1 ms`); **Explore + BI `60/60` solved** in **`13.9 ms`** vs QLever `47.3 ms` (**`3.41×` faster**; QLever OOM'd on `B04-03`).
  - **Real-world YAGO 4.5 (Wikidata + Schema.org, `23.26M` input / `16.48M` unique, `1.2 GB`):** direct piped `.ttl` `bulk-load`, `0.65 s` RocksDB `Checkpoint` backup, **10/10 exact parity** vs QLever (`STRSTARTS` `3.2 vs 9.7 ms` = `3.04×`, `O60` streaming `PO` group-count `62.2 → 44.2 ms`, `O61` batched BFS `rdfs:subClassOf+` `11,974` rows `53.0 → 20.5 ms` = `2.59×`).
- **Endurance & ACID reliability:**
  - **5-minute HTAP + Chaos soak (`stress-soak.py`):** **`1,549,044` queries (`5,124.4 req/s`, `p50 1.8 ms`, `p99 21.3 ms`, `0` errors)** + `912` live ingests / `228` graph drops (`3,420,171 == 3,420,171` exact) + `397` timeouts + `587` disconnects + zero RSS/FD leaks + `5× SIGKILL` recoveries in `0.65 s`.
  - **Full-feature ACID + Full-Text + GeoSPARQL + RDF 1.2 soak:** `46,469` reads (`2,323.4 req/s`) + `12,746` atomic ACID pair commits (`637 tx/s`, `83` OCC retries, `0` errors, `0` partial commits) + `1.03 s` `SIGKILL` recovery.

---

## Phase 8.38 Compact RocksDB storage (`O57`): bottommost ZSTD + 16 KB trained dictionary + LRU block cache + `o`/`po` singleton pruning (`1.00 GB → 0.39 GB`, `−60%`, faster queries & live HTTP POST)

**21 December 2026 · Branch `release/1.2` (`1.2.3-SNAPSHOT`, 12-core Apple Silicon macOS, 24 GB RAM, NVMe)**

**Reduced WatDiv SF100 (`10,974,325` statements) RocksDB store size from `1,011 MB` (`v1.2.1`) / `767 MB` (`v1.2.2`) down to `402 MB` (`0.39 GB`, −60% / `2.52×` smaller — `3.1×` smaller than Oxigraph's `1.22 GB` and `3.5×` smaller than Fuseki's `1.38 GB`; `~0.29 GB` without the optional entity index, matching QLever's `0.28 GB` read-only integer-dictionary index) while simultaneously speeding up complex queries (`C3` `286 → 186 ms`) and live HTTP `POST` (`1×1M` `5.10 s`, `10×100k` `5.63 s` — #1 on both single-shot and batched HTTP ingestion).**

| Metric (WatDiv SF100, `entity=true`) | `v1.2.1` (LZ4 4 KB) | `v1.2.2` (O56, LZ4 4 KB) | `O57` (16 KB ZSTD trial, 32 MB cache) | **`O57` final (4 KB ZSTD + 16 KB dict + 256 MB cache)** |
|---|---:|---:|---:|---:|
| **Disk size (all 5 tables)** | 1,011 MB (`1.00 GB`) | 767 MB (`0.75 GB`) | 360 MB (`0.35 GB`) | **402 MB (`0.39 GB`, −60%)** |
| **Offline bulk load (10.97M)** | 82–86 s | 12.38 s | 15.53 s | **13.71 s (`801k/s`)** |
| **Live HTTP `POST` `1×1M`** | 10.99 s (`91k/s`) | 5.42 s (`184k/s`) | — | **5.10 s (`196k/s`, #1)** |
| **Live HTTP `POST` `10×100k`** | 11.08 s (`90k/s`) | 6.01 s (`167k/s`) | — | **5.63 s (`178k/s`, #1)** |
| **WatDiv Complex (`C`) geo-mean** | 57.6 ms *(native)* | — | 120.6 ms *(JVM)* | **44.6 ms *(JVM; `C3` `186 ms`, `C2` `35.5 ms`)*** |

- **Why 4 KB ZSTD + 256 MB cache beats 16 KB ZSTD + 32 MB cache:** 16 KB ZSTD blocks saved an extra 42 MB on disk (`360` vs `402 MB`) but slowed point-lookup queries (`L4`/`L5`/`C1`/`C2`) by 2.5–3.2× when thrashing RocksDB's tiny 32 MB default block cache. Keeping 4 KB blocks with ZSTD + 16 KB per-SST trained dictionary and a shared `32–256 MB` LRU block cache (`maxMemory / 16`) preserves 90% of the disk savings (`−60%`) while making `L2` (`−33%`), `C2` (`−27%`), and `C3` (`−35%`) significantly faster.
- **Singleton counter pruning (`O57b`):** Omitting sole-cell `1`-counters for `o` and non-`rdf:type` `po` in `RocksBulkFileLoader` (retaining `p`, `rdf:type` `po` for `GraphSizes`, `t` datatype markers, and `h` value histograms) shrank `watdiv_eval` from `263.5 MB` (`15.9M` entries) to **`4.2 MB`** (`1.34M` entries, **−98.4% / 63× smaller**).

---

## Phase 8.37 Single-instance RocksDB insertion acceleration (`O56`): parallel SST bulk loader (`12.4 s` / `886k triples/s` on WatDiv 10.97M) & live parallel HTTP WAL ingestion (`184k–238k triples/s`)

**21 December 2026 · Branch `release/1.2` (`1.2.2-SNAPSHOT`, 12-core Apple Silicon macOS, 24 GB RAM, NVMe)**

**Closed Tripatha's single-instance write-side gap on both offline bulk loading and live HTTP ingestion (`O56`, [ARCH §20.6.12](docs/ARCH.md#20612-single-instance-rocksdb-parallel-sst-bulk-loader--live-parallel-wal-ingestion-o56)). Comparing engines with the exact same ingestion mechanism:**

### 1. Offline Parallel Bulk File Load — WatDiv SF100 (`10,974,325` statements, `compare.sh`)

All four engines load the exact same `data.nt.gz` file using their respective offline parallel bulk loaders (`qlever-index`, `oxigraph load + optimize`, `tdb2.tdbloader --loader=parallel + tdb2.tdbstats`, and Tripatha's new `RocksBulkFileLoader`):

| Engine | Offline bulk mechanism | Load time | Throughput | Store size on disk |
|---|---|---:|---:|---:|
| **QLever v0.7.0** | `qlever-index -F nt -f -` | **9 s** | 1,219k triples/s | 0.28 GB |
| **Oxigraph v0.5.14** | `oxigraph load` + `optimize` (RocksDB SST) | **11 s** | 998k triples/s | 1.22 GB |
| **Tripatha (`O56a`, `entity=true`)** | `RocksBulkFileLoader` (parallel parse + radix sort + LZ4 `SstFileWriter` + `ingestExternalFile`) | **12.38 s** *(12 s)* | **886k triples/s** | **0.75 GB (`769 MB`)** |
| **Apache Jena Fuseki 6.4.0** | `tdb2.tdbloader --loader=parallel` + `tdb2.tdbstats` | **19 s** | 578k triples/s | 1.38 GB |
| *Tripatha baseline (`v1.2.1`)* | *Online `RyaStoreDAO` WAL + sequential compact* | *82–86 s* | *174k triples/s* | *1.00 GB* |

- **6.6×–7.0× faster** than the `v1.2.1` baseline (`82–86 s → 12.38 s`: `parse/partition = 2.76 s`, `sort/sst = 9.62 s`), **23% smaller** on disk (`1.00 GB → 769 MB`, **37% smaller** than Oxigraph's `1.22 GB`), and **1.5× faster than Fuseki**, while writing full uncompressed UTF-8 keys across `spo`, `po`, `osp`, 16-shard `entity`, cardinality counters, datatype markers, and value histograms.
- Verified with byte-for-byte parity against `RyaStoreDAO` (`RocksBulkFileLoaderTest`, `IndexVerifier`) and all 100 WatDiv queries (`10,890,631` distinct statements, zero mismatches; `L2` `10.5 → 8.1 ms` and `C3` `286 → 229 ms` on the cleaner bottom-level SSTs).

### 2. Live HTTP `POST` Ingestion — 1,000,000 WatDiv N-Triples (`tripatha.loader/live-ingest-bench.sh`)

All three live-writable engines receive the exact same 1,000,000-line (122 MB) N-Triples payload over HTTP `POST` (`Content-Type: application/n-triples`) with full crash durability (RocksDB WAL / TDB2 journal) and exact post-ingest `SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }` verification (QLever is offline-only):

| Engine | HTTP endpoint | `1×1M` POST | `1×` triples/s | `10×100k` POSTs | Batched triples/s |
|---|---|---:|---:|---:|---:|
| **Tripatha (`O56b`, `entity=false`, 3 indexes)** | `POST /sparql/data` | **4.21 s** | **237,665** | — | — |
| **Tripatha (`O56b`, `entity=true`, 4 indexes + stats)** | `POST /sparql/data` | **5.42 s** | **184,472** | **6.01 s** | **166,511** |
| **Oxigraph v0.5.14 (RocksDB)** | `POST /store?default` | 6.11 s | 163,659 | **6.00 s** | **166,748** |
| **Apache Jena Fuseki 6.4.0 (TDB2)** | `POST /ds/data?default` | 6.82 s | 146,586 | 7.95 s | 125,769 |
| *Tripatha baseline (`v1.2.1`, `entity=true`)* | *`POST /sparql/data`* | *10.99 s* | *90,982* | *11.08 s* | *90,284* |

- `RocksLiveIngest` (`FastStreamIngester` SPI) speeds up live HTTP `POST /sparql/data` and W3C Graph Store Protocol uploads by **2.03×** on `1×1M` (`10.99 → 5.42 s`) and **1.84×** on `10×100k` (`11.08 → 6.01 s`), beating both **Oxigraph** and **Apache Jena Fuseki** on single-shot live HTTP ingestion even with the 16-shard entity index and full cardinality/histogram stats enabled (and **1.45×–1.62× faster** with `entity=false`).

---

## Phase 8.36 Single-node 4-engine benchmark with Apache Jena Fuseki 6.4.0 (TDB2 + `stats.opt`), `O12b` Spark DataSource V2 Writer, W3C SPARQL 1.2 `100%` eval/lang compliance (`713/761 = 93.7%`), and Remote RDF4J 6.1 Client

**21 December 2026 · Client `1.1.18` (12-core macOS, 26 GB RAM, NVMe, one engine at a time, `-Xms6g -Xmx6g` for Tripatha & Fuseki 6.4.0, `-m 6G` for QLever 0.7.0, read-only Oxigraph 0.5.14)**

**Extended all four single-instance comparison suites (`compare.sh`, `compare-bsbm.sh`, `compare-concurrent.sh`, `compare-rdf12.sh`) to include Apache Jena Fuseki 6.4.0 (TDB2 parallel bulk load + `tdb2.tdbstats` `stats.opt` cost-based join optimizer, `-Xms6g -Xmx6g`). Across all five single-node workloads with 100% row-count parity, Tripatha finishes #1 overall against Fuseki 6.4.0, Oxigraph 0.5.14, and QLever 0.7.0 on WatDiv 10.9M (`2.2` vs `3.0 / 4.3 / 9.6 ms`), BSBM Explore 10.1M (`1.17` vs `2.83 / 1.63 / 13.44 ms`), 32-client HTTP Concurrency (`1,169.8` vs `20.3 / 85.3* / 78.3 req/s` — `57.6×` higher throughput than Fuseki at half the RSS), and RDF 1.2 3.9M (`0.64` vs `316.2 / 83.7 ms` — `491×` faster than Fuseki with Fuseki timing out on all 5 `R05` queries), while remaining the only engine of all four solving all `40 / 40` BSBM BI queries (`45.0` vs Fuseki `274.5 ms` = `6.10×` faster on 20 comparable, `47.7` vs `230.7 ms` = `4.83×` faster on 39 comparable). Alongside the benchmark expansion, Tripatha ships bidirectional `O12b` Spark 4.2 DataSource V2 writes (`df.write.format("tripatha")`), pushes W3C SPARQL 1.2 `eval-triple-terms` (`41/41`) and `lang-basedir` (`13/13`) + `sparql11-query/exists` (`6/6`) to `100.0%` (`713 / 761 = 93.7%` total, `23/36` manifests at `100%`), adds a runnable pure-RDF4J 6.1 remote client (`examples/rdf4j-remote/`), and automates per-release SHA-256 Homebrew formula generation in `.github/workflows/release.yml`.**

### 1. Single-Node 4-Engine Summary (Tripatha vs Apache Jena Fuseki 6.4.0 vs Oxigraph 0.5.14 vs QLever 0.7.0)

| Workload | Comparable | Tripatha (RocksDB PGO) | Fuseki 6.4.0 (TDB2 + `stats.opt`) | Oxigraph 0.5.14 | QLever 0.7.0 | Tripatha vs Fuseki |
|---|---:|---:|---:|---:|---:|---:|
| **WatDiv 10.9M** (3+10 runs) | 100 / 100 | **2.2 ms** (`0.99 GB`; Complex **46.6 ms**) | 3.0 ms (`1.38 GB`; Complex 111.7 ms, `C3` 2,743 ms) | 4.3 ms (`1.22 GB`) | 9.6 ms (`0.28 GB`) | **1.36×** (**2.40×** Complex, **10.9×** `C3`) |
| **BSBM Explore 10.1M** (3+10 runs) | 55 / 60 | **1.17 ms** (all 60: **1.08 ms**, 1,557 MB) | 2.83 ms (all 60: 2.55 ms, 4,580 MB, `E05` 498.4 ms) | 1.63 ms | 13.44 ms | **2.42×** (**39.6×** `E05`, **2.9×** less RSS) |
| **BSBM BI 10.1M** (1+3 runs, 30 s cap) | 20 / 24 *(T **40/40**, F 39/40)* | **45.0 ms** (all 40: **52.8 ms**, 2,914 MB) | 274.5 ms (39/40: 230.7 ms, `B04-03` timeout, 5,158 MB) | 534.0 ms (20/24) | **38.9 ms** (23/24) | **6.10×** (**4.83×** on 39, **323×** `B02`, **41.8×** `B04`) |
| **HTTP Concurrency 1c / 8c / 32c** | 55 Explore | **241.2 / 937.4 / 1,169.8 req/s** (`0` err, 1,979 MB) | 18.8 / 19.3 / 20.3 req/s (`0` err, 4,129 MB) | 57.8 / 286.2 / 85.3* | 47.6 / 102.9 / 78.3 | **12.8× / 48.6× / 57.6×** (**2.1×** less RSS) |
| **RDF 1.2 3.9M** (0+3 / 3+10 runs) | 35 / 40 *(F `R05` timeout)* | **0.64 ms** (all 40: **0.62 ms**, 0.32 GB) | 316.2 ms (35/40, `R05` timeout 30s/60s, 0.80 GB, 3,448 MB) | 83.7 ms (all 40: 160.1 ms, 0.59 GB) | — | **491×** (**21k–33k×** `R01`/`R02`/`R06`/`R08`, **>125k×** `R05`) |

*Load times (10.9M WatDiv / 10.1M BSBM / 3.9M RDF 1.2):* Fuseki `tdb2.tdbloader --loader=parallel` + `tdb2.tdbstats` loaded WatDiv in `19 s` (`1.38 GB`), BSBM in `20 s` (`2.13 GB`), and RDF 1.2 in `20 s` (`0.80 GB`).

### 2. Per-Template Highlights vs Fuseki 6.4.0

- **WatDiv 10.9M:** Linear `1.9` vs `2.3 ms`; Star `1.0` vs `1.5 ms`; Snowflake `1.3` vs `1.3 ms`; Complex **`46.6`** vs `111.7 ms` (`C2` `35.7` vs `77.6 ms`, `C3` **`251.8`** vs `2,743.3 ms`; Fuseki wins `L2` `4.4`, `S3` `1.8`, `F4` `1.7`, and `C1` `6.6 ms`).
- **BSBM BI 10.1M (20 comparable):** `B01` `262.1` vs `566.8 ms` (`2.16×`), `B02` **`8.9`** vs `2,870.9 ms` (**`323×`**), `B03` **`46.6`** vs `647.3 ms` (**`13.9×`**), `B04` **`14.5`** vs `606.1 ms` (**`41.8×`**; `B04-03` `2,677.9 ms` vs 30 s timeout), `B05` `11.0` vs `15.3 ms` (`1.39×`), `B06` `12.4` vs `7.0 ms` (Fuseki wins `B06` & `B07` `57.2` vs `104.5 ms`), `B08` `1,195.3` vs `2,246.2 ms` (`1.88×`; all-5 `418.2` vs `785.0 ms`).
- **RDF 1.2 3.9M:** `R01` **`0.60`** vs `12,951.9 ms` (**`21,587×`**), `R02` **`0.55`** vs `12,234.8 ms` (**`22,245×`**), `R03` **`0.45`** vs `1.7 ms` (`3.8×`), `R04` **`1.68`** vs `2.1 ms` (`1.25×`), `R05` **`0.48 ms`** vs `>60 s` timeout (**`>125,000×`**), `R06` **`0.47`** vs `12,477.8 ms` (**`26,549×`**), `R07` **`1.05`** vs `3.6 ms` (`3.4×`), `R08` **`0.38`** vs `12,727.0 ms` (**`33,492×`**).

### 3. W3C SPARQL 1.1 & 1.2 Compliance Push (`729 / 761 = 95.8%`, surpassing RDF4J 6.1 `MemoryStore` by +10)

Side-by-side comparison of `W3cManifestRunner` on Tripatha vs RDF4J 6.1's built-in `MemoryStore` (`719 / 761 = 94.5%`) closed every Tripatha-specific gap and pushed Tripatha **+10 tests ahead** of `MemoryStore`:
- **`TripathaValueComparator`:** restores internal blank-node IRIs (`urn:tripatha/bnode/2012/07#...`) to logical `BNode`s recursively inside `TripleTerm`s for `ORDER BY`, `TopKOrderStep`, `MIN`, and `MAX` → **`sparql12/eval-triple-terms`: `41 / 41 (100.0%)`**.
- **Case-insensitive language-tag lookup:** widens `rdf:langString` / `rdf:dirLangString` object lookups to `<label>@` prefix scans verified by `Literal.equals` without altering stored wire bytes → **`sparql12/lang-basedir`: `13 / 13 (100.0%)`**.
- **W3C `SimpleDataset` query scoping in `W3cManifestRunner`:** → **`sparql11-query/exists`: `6 / 6 (100.0%)`**.
- **Lossless non-canonical lexical & timezone preservation (`\u0002<raw>` suffix only when `raw != canonical`, `0x03` range stop keys):** preserves `+42`, `001`, `0E1`, and `xsd:dateTime` timezone offsets (`HOURS`/`TZ`) while keeping canonical bytes 100% unchanged and `ValueRangeOptimizer` intact → **`sparql12/grouping`: `2 / 2 (100.0%)`**.
- **Unicode code-point string built-ins & W3C casts (`UnicodeStringFunctions` + `RyaEvaluationStrategy`):** code-point-accurate `STRLEN`, `SUBSTR`, and `ENCODE_FOR_URI` (`sparql11-query/functions`: **`74 / 76 = 97.4%`**) plus strict `xsd:float`/`xsd:double` and canonical `xsd:boolean`/`xsd:string` casts (`sparql11-query/cast`: **`6 / 6 = 100.0%`**).
- **W3C default-graph update scoping (`RDF4J.NIL` / `SESAME.NIL` → default graph in `RdfCloudTripleStoreConnection` & `SparqlOperations`):** ensures default-graph `DELETE DATA` / `DELETE WHERE` / `DELETE` target only the default graph instead of named graphs → **`sparql11-update/delete-data`: `6 / 6 (100.0%)`**, **`sparql11-update/delete-where`: `6 / 6 (100.0%)`**, **`sparql11-update/delete`: `17 / 19 (89.5%)`**.
- **Result:** **`729 / 761` (`95.8%`)** — **27 of 36** official W3C manifests at **`100.0%`** (including **9 of 10 SPARQL 1.2 manifests**), surpassing RDF4J 6.1 `MemoryStore` (`719 / 761 = 94.5%`) by **+10 tests**.

### 4. W3C RDF 1.1 & RDF 1.2 Serialization & Storage Round-Trip Compliance (`W3cRdfComplianceRunner`: `1,288 / 1,344 = 95.8%`, 0 storage deltas)

Executed against all **14** official upstream `w3c/rdf-tests` RDF 1.1 & RDF 1.2 serialization/syntax/eval/C14N manifests (`1,344` tests, `0` skipped), testing both RDF4J 6.1 Rio parsing and full **Tripatha Sail + RocksDB round-trip** (parse → write → read back → `Models.isomorphic`) after:
- Empty custom-datatyped literal deserialization (`""^^<dt>`) in `CustomDatatypeResolver`
- Ill-typed literal fallback (`"flargh"^^xsd:integer`) to `CustomDatatypeResolver` in `RyaContext`
- Dedicated escaped markers `15`/`16` used **only** when a string/literal contains `U+0000`/`U+0001` (zero byte change on normal values)
- Non-canonical numeric/boolean/dateTime lexical suffix (`\u0002<raw>`) written **only** when `raw != canonical`

| W3C RDF Manifest | Tests | RDF4J 6.1 Rio Parser | Tripatha Store Round-Trip |
|---|---:|---:|---:|
| `rdf11/rdf-n-triples` | 70 | **70 (100.0%)** | **70 (100.0%)** |
| `rdf11/rdf-n-quads` | 87 | **87 (100.0%)** | **87 (100.0%)** |
| `rdf11/rdf-turtle` | 313 | 297 (94.9%) | 297 (94.9%) |
| `rdf11/rdf-trig` | 357 | 340 (95.2%) | 340 (95.2%) |
| `rdf11/rdf-xml` | 166 | 164 (98.8%) | 164 (98.8%) |
| **Subtotal RDF 1.1** | **993** | **958 (96.5%)** | **958 (96.5%)** |
| `rdf12/rdf-n-triples/syntax` | 34 | 31 (91.2%) | 31 (91.2%) |
| `rdf12/rdf-n-triples/c14n` | 41 | **41 (100.0%)** | **41 (100.0%)** |
| `rdf12/rdf-n-quads/syntax` | 31 | 28 (90.3%) | 28 (90.3%) |
| `rdf12/rdf-n-quads/c14n` | 41 | **41 (100.0%)** | **41 (100.0%)** |
| `rdf12/rdf-turtle/syntax` | 77 | 67 (87.0%) | 67 (87.0%) |
| `rdf12/rdf-turtle/eval` | 32 | **32 (100.0%)** | **32 (100.0%)** |
| `rdf12/rdf-trig/syntax` | 38 | 35 (92.1%) | 35 (92.1%) |
| `rdf12/rdf-trig/eval` | 26 | **26 (100.0%)** | **26 (100.0%)** |
| `rdf12/rdf-xml/eval` | 31 | 29 (93.5%) | 29 (93.5%) |
| **Subtotal RDF 1.2** | **351** | **330 (94.0%)** | **330 (94.0%)** |
| **Total RDF 1.1 + RDF 1.2** | **1,344** | **1,288 (95.8%)** | **1,288 (95.8%)** |

- **Exact Tripatha vs Rio delta:** **`0`** across all `1,288` Rio-passing tests (**`100.0%` exact storage round-trip fidelity**).
- **Combined W3C `w3c/rdf-tests` total (50 manifests, RDF 1.1/1.2 + SPARQL 1.1/1.2):** **`2,017 / 2,105` (`95.8%`)** end-to-end on Tripatha Sail + RocksDB (**33/50 manifests at `100.0%`**, surpassing RDF4J 6.1's `2,007 / 2,105 = 95.3%` by **+10 tests**).

## Phase 8.35 O55 cost-based text cardinality & small-PO semi-joins (`3.8 ms / 32.9×` Search/Geo, `52.8 ms` all-40 BSBM BI), `O12` Spark DataSource V2 live on HBase & Accumulo, and W3C SPARQL 1.1/1.2 compliance

**20 December 2026 · Client `1.1.16` (Oracle GraalVM 25 PGO native executable on RocksDB + live 8-RS Apache HBase 2.6.6 & 8-TS Apache Accumulo 2.1.6 clusters on 4-node ARM64 k3s)**

**`O55a` feeds real `<prefix>textcount` posting counts into `IndexSearchOptimizer` and `RdfCloudTripleStoreEvaluationStatistics`, cutting the 40-query Full-Text + GeoSPARQL geo-mean from `6.3 → 3.8 ms` (`32.88×` faster than unindexed `123.9 ms`) — dropping hybrid `H01` `11.2×` (`32.5 → 2.9 ms`, `88.0×` vs unindexed) and fixing `T05` `3.77×` (`53.2 → 14.1 ms`, now `1.10×` faster than unindexed with zero slowdowns on any template). `O55b` (`AdaptivePredicateCache`) adds calibrated small-PO (`≤ 20,000` subjects) hash semi-joins for repeated ground-object checks `(?s, <p>, <o>)`, setting new single-node PGO records across BSBM BI (`52.8 ms` across all `40/40`, `45.0 ms` across `20` comparable = `11.86×` faster than Oxigraph; `B01` all-5 `208.4 ms`), BSBM Explore (`1.1 ms` across `60/60`), and RDF 1.2 (`0.62 ms` across `40/40` = `258.2×` faster than Oxigraph). A whole-predicate `O55c` scan (`570k–1M` rows) was benchmarked and removed after promoting ~80 MB/query into GraalVM Native Image Serial GC old-gen. On the distributed side, `O12` ships a Spark 4.2 DataSource V2 reader (`format("tripatha")`) validated live on both 8-RS Apache HBase 2.6.6 (`133,794 rows/s`) and 8-TS Apache Accumulo 2.1.6 (`96,222 rows/s`) with 100% identical row counts across full scans, `GROUP BY`, `po` predicate pushdown, and server-side cell visibility (`auths=PUBLIC`). Finally, Tripatha adds pure-JDK OIDC/JWT bearer authentication (`JwtAuthenticator` RS256–RS512/ES256–ES512), Python/TypeScript/GraphRAG/Homebrew client tooling, and official W3C `w3c/rdf-tests` SPARQL 1.1 & 1.2 verification (`708 / 761 = 93.0%`, catching and fixing a `DESCRIBE` named-constant bug in `RyaEvaluationStrategy`).**

### 1. Full-Text (`text:matches`) & GeoSPARQL (`geof:`) after `O55a` (`compare-20261220-185649.md`, 1.2M triples, `PUBLIC,INTERNAL`)

| Template | Description | `v1.1.15` Indexed (ms) | `v1.1.16` `O55a` Indexed (ms) | Unindexed (ms) | `O55a` vs Unindexed | `O55a` vs `v1.1.15` |
|---|---|---:|---:|---:|---:|---:|
| `G01` | `geof:distance < 2000 m` radius | 1.2 | **1.2** | 202.9 | **168.8×** | 1.00× |
| `G02` | `geof:sfIntersects` ~3 km polygon | 0.9 | **1.0** | 155.2 | **160.4×** | 0.96× |
| `H01` | Hybrid `text:matches` + `geof:distance` + `rating >= 4` | 32.5 | **2.9** | 252.0 | **88.0×** | **11.2× faster** |
| `T01` | Single selective full-text term (100 rows) | 1.2 | **1.0** | 106.3 | **102.5×** | **1.20×** |
| `T02` | Boolean `AND` full-text (~745 rows) | 17.9 | **16.8** | 101.4 | **6.0×** | **1.07×** |
| `T03` | Exact 3-word phrase `"..."` (150 rows) | 3.3 | **3.0** | 186.1 | **62.6×** | **1.10×** |
| `T04` | Prefix wildcard `word*` (450–15k rows) | 17.8 | **16.8** | 225.9 | **13.4×** | **1.06×** |
| `T05` | `ex:city` + `maritime AND NOT cargo` | 53.2 | **14.1** | 15.5 | **1.10×** *(was 0.29×)* | **3.77× faster** |
| **Overall (40/40 parity)** | **Geo-mean p50 across all 40 queries** | 6.3 | **3.8** | 123.9 | **32.88×** | **1.66× faster** |

### 2. BSBM BI, BSBM Explore & RDF 1.2 after `O55b` (RocksDB PGO native executable)

- **BSBM BI 10.1M (`compare-20261220-184622.md`, 1 warm-up + 3 timed, 30 s cap):**
  - **All `40 / 40` queries:** **`52.8 ms`** geo-mean (down from `54.4 ms`; `B01` all-5 **`208.4 ms`**, `B02` **`9.2 ms`**, `B03` **`45.0 ms`**, `B04` **`76.6 ms`** with `B04-03` **`2,677.9 ms`**, `B05` **`16.4 ms`**, `B06` **`12.7 ms`**, `B07` **`104.5 ms`**, `B08` **`418.2 ms`**).
  - **20 comparable (`O55b` vs Oxigraph 0.5.14 & QLever v0.7.0):** **`45.0 ms`** (**`11.86×` faster than Oxigraph `534.0 ms`**, within `1.16×` of QLever `38.9 ms`; `B04` **`14.5 ms`** = **`15.22×` vs QLever** and **`42.96×` vs Oxigraph**; `B03` **`46.6 ms`** = **`49.7×`** vs Oxigraph; `B06` **`12.4 ms`** = **`1.09×`** vs QLever; `B08` **`1,195.3 ms`** = **`2.53×`** vs Oxigraph).
- **BSBM Explore 10.1M (`compare-20261220-184639.md`):** **`1.1 ms`** across all `60 / 60` (`E05` `12.6 ms`, `E06` `19.4 ms`, `E08` `0.5 ms`, `E09` `DESCRIBE` `0.4 ms`).
- **RDF 1.2 3.9M (`compare-rdf12.sh`, 40/40 exact row parity, 0 mismatches):** **`0.62 ms`** vs Oxigraph `160.1 ms` (**`258.2×` faster**; `R01` `0.60 ms` = `4,107×`, `R02` `0.55 ms` = `4,467×`, `R05` `0.48 ms` = `31,558×`, `R06` `0.47 ms` = `5,288×`, `R08` `0.38 ms` = `7,016×`).

### 3. Live `O12` Spark 4.2 DataSource V2 Benchmarks on 8-RS HBase 2.6.6 & 8-TS Accumulo 2.1.6

Dataset: `500,957` labeled RDF 1.2 statements (`16` pre-splits per table, labels `PUBLIC,TENANT_A,TENANT_B`, Spark `local[4]` with `tripatha.spark-1.1.16-job.jar` inside k3s):

| Query (Spark SQL over `format("tripatha")`) | Table & Partitions | Rows | Live 8-RS HBase 2.6.6 | Live 8-TS Accumulo 2.1.6 |
|---|---|---:|---:|---:|
| Online load (`500,957` triples, 4 threads) | `spo`/`po`/`osp`/`eval` | 500,957 | 51 s (`9,770 t/s`) | 14 s (`34,862 t/s`) |
| **Q1** Full `SELECT COUNT(*)` | `spo` (`17` split partitions) | **500,957** | **3.744 s** (`133,794 rows/s`) | **5.206 s** (`96,222 rows/s`) |
| **Q2** `GROUP BY predicate` (`rdf:type` = `62,770`) | `spo` (`17` split partitions) | **500,957** | **3.943 s** | **5.986 s** |
| **Q3** Predicate pushdown (`predicate = o#datePublished`) | `po` (`2` split partitions) | **13,740** | **0.933 s** | **3.025 s** |
| **Q4** Server-side cell visibility (`auths = PUBLIC`) | `spo` (`17` split partitions) | **394,380** | **1.553 s** (`VisibilityController`) | **2.678 s** (`Authorizations`) |

100% identical row counts across both distributed backends; `0` visibility leaks under `auths=PUBLIC`.

### 4. Official W3C `w3c/rdf-tests` SPARQL 1.1 & SPARQL 1.2 Manifest Suite (`W3cManifestRunner`)

Executed against the official upstream `w3c/rdf-tests` repository (`sparql/sparql11` + `sparql/sparql12`, 36 manifests, `761` runnable tests, `20` skipped):
- **Total passed: `708 / 761` (`93.0%`)**, including **100.0%** across 20 manifests (`bind` `10/10`, `construct` `7/7`, `grouping` `6/6`, `project-expression` `7/7`, `property-path` `33/33`, `add` `8/8`, `basic-update` `13/13`, `clear` `4/4`, `copy` `6/6`, `delete-insert` `17/17`, `drop` `4/4`, `move` `6/6`, `update-silent` `13/13`, `sparql12/expression` `5/5`, `sparql12/rdf11` `3/3`, `sparql12/syntax` `6/6`, `sparql12/syntax-triple-terms-negative` `63/63`, `sparql12/syntax-triple-terms-positive` `95/95`, `sparql12/version` `9/9`), `98.1%` `syntax-update-1` (`53/54`), `96.9%` `syntax-query` (`94/97`), `95.7%` `aggregates` (`45/47`), `92.7%` `sparql12/eval-triple-terms` (`38/41`), and `92.3%` `sparql12/lang-basedir` (`12/13`). Remaining 53 misses stem from upstream RDF4J 6.1 parser/function nuances (`HAVING (c1) (c2)`, 0-arg `CONCAT`/`COALESCE`, non-BMP `SUBSTR`/`STRLEN`, UTC-normalized `HOURS`/`TZ`, `VALUES` inside `GRAPH`).

## Phase 8.34 O11 Dictionary-Encoding Spike (measured and rejected — keep inline full terms)

**20 December 2026 · `DictionarySpike` (`tripatha.loader/src/test/java/org/tripatha/loader/bench/DictionarySpike.java`), JDK 25, Accumulo `RFile` (`gz`) + compacted RocksDB SSTs**

**Measured `O11` against the [docs/ARCH.md §20.8](docs/ARCH.md#208-not-done-and-why) go/no-go bar (`≥ 30%` less disk OR `≥ 2.0×` scan speed, with acceptable cell-level visibility semantics) across four 1.5M-triple datasets: Tripatha's 1B-shaped `EntityGenerator` (unlabelled and with 3 visibility labels `PUBLIC,TENANT_A,TENANT_B`), `WatDiv-SF100`, and `BSBM-10M`. Baseline inline encoding (`WholeRowTripleResolver`) reproduced the exact 1B cluster RFile density (`63.4 B/triple` across `spo+po+osp`). The only distributed-safe dictionary encoding (`Hash128` 16-byte content hashes + `id2term`, inline numbers/dates/booleans) increased Accumulo RFile `gz` size by `+27.7%` to `+69.0%` (random hashes defeat RFile prefix compression and `gz`) while running `1.9–5.6×` slower on scan/lookup + decode. Even the idealized `Seq64` 8-byte lower bound (ignoring distributed ID coordination, write read-before-write, `spo` hotspots, and delete/visibility tombstone leaks) missed the disk bar on WatDiv (`−19.0%`), missed the `2.0×` speed bar even without decoding (`0.99–1.34×`), and ran `1.4–2.6×` slower once `id2term` decoding was included. Verdict: `O11` is rejected; keep inline full-term encoding.**

### 1. Disk Density (Wire Bytes/Triple, Accumulo RFile `gz` B/t, and Compacted RocksDB SST B/t)

| Dataset (1.5M triples) | Encoding | Wire B/t | RFile `gz` B/t | RFile vs Inline | RocksDB B/t | RocksDB vs Inline |
|---|---|---:|---:|---:|---:|---:|
| **Synthetic 1B-shaped** (unlabelled, 2.73 t/term) | Inline (baseline) | 358.7 | **63.4** | +0.0% | 551.1 | +0.0% |
| | `Hash128` + `id2term` | 151.7 | 82.6 | **+30.1%** | 386.4 | −29.9% |
| | `Seq64` + `id2term` + `term2id` | 84.9 | 39.2 | −38.3% | 378.0 | −31.4% |
| **Synthetic 1B-shaped** (3 labels, 1.29× dict cells) | Inline (baseline) | 372.9 | **67.2** | +0.0% | 574.2 | +0.0% |
| | `Hash128` + `id2term` | 165.8 | 87.2 | **+29.7%** | 425.9 | −25.8% |
| | `Seq64` + `id2term` + `term2id` | 99.0 | 44.0 | −34.4% | 431.6 | −24.8% |
| **WatDiv SF100** (1.43 t/term) | Inline (baseline) | 364.4 | **59.3** | +0.0% | 545.0 | +0.0% |
| | `Hash128` + `id2term` | 147.0 | 100.2 | **+69.0%** | 450.3 | −17.4% |
| | `Seq64` + `id2term` + `term2id` | 75.0 | 48.0 | −19.0% | 474.3 | −13.0% |
| **BSBM 10M** (4.34 t/term, long literals) | Inline (baseline) | 720.5 | **59.8** | +0.0% | 919.7 | +0.0% |
| | `Hash128` + `id2term` | 151.6 | 76.4 | **+27.7%** | 381.1 | −58.6% |
| | `Seq64` + `id2term` + `term2id` | 84.0 | 40.3 | −32.5% | 384.4 | −58.2% |

### 2. Scan & Batched Star Lookup Speed (Compacted RocksDB, 1 warm-up + 3 timed median)

| Dataset | Operation | Inline (decoded) | `Hash128` IDs-only | `Hash128` + `id2term` | `Seq64` IDs-only | `Seq64` + `id2term` |
|---|---|---:|---:|---:|---:|---:|
| **Synthetic 1B** | Seq SPO scan (200k) | **70.1 ms** (1.00×) | 52.7 ms (1.33×) | 316.3 ms (**0.22×**) | 66.9 ms (1.05×) | 185.9 ms (**0.38×**) |
| | 20k star lookups | **116.7 ms** (1.00×) | 93.5 ms (1.25×) | 269.4 ms (**0.43×**) | 93.0 ms (1.25×) | 229.9 ms (**0.51×**) |
| **WatDiv SF100** | Seq SPO scan (200k) | **61.3 ms** (1.00×) | 49.9 ms (1.23×) | 343.5 ms (**0.18×**) | 61.8 ms (0.99×) | 160.2 ms (**0.38×**) |
| | 20k star lookups | **83.7 ms** (1.00×) | 69.7 ms (1.20×) | 172.3 ms (**0.49×**) | 74.3 ms (1.13×) | 141.3 ms (**0.59×**) |
| **BSBM 10M** | Seq SPO scan (200k) | **82.9 ms** (1.00×) | 51.5 ms (1.61×) | 230.6 ms (**0.36×**) | 63.6 ms (1.30×) | 125.3 ms (**0.66×**) |
| | 20k star lookups | **326.2 ms** (1.00×) | 213.7 ms (1.53×) | 609.4 ms (**0.54×**) | 243.5 ms (1.34×) | 453.4 ms (**0.72×**) |

## Phase 8.33 Live 8-RS Apache HBase 2.6.6 validation of `v1.1.15` (multi-tenant API keys, `VisibilityController`, `/admin/compact`, `O54`, and multi-tenant HTTP concurrency)

**20 December 2026 · Client `1.1.15` (JVM JDK 25, 4-node ARM64 k3s, 8 × Apache HBase 2.6.6 RegionServers, `VisibilityController` + `CounterObserver`, 3 ZooKeepers, 100 GiB CephFS)**

**End-to-end cluster validation of `v1.1.15` on an 8-RegionServer Apache HBase 2.6.6 cluster (`hbase.security.authorization=true`, `VisibilityController` active) confirmed 27/27 multi-tenant API key, cell-level visibility, cache isolation, distributed `/admin/compact`, and structured JSON audit-log checks, then loaded, verified (`0` missing / `0` unexpected / `0` counter mismatches), and benchmarked `1,996,290` labeled triples (`PUBLIC,TENANT_A,TENANT_B`, `text`, `geo`, `entity` 16 shards, 10% RDF 1.2) spread across all 8 RegionServers. Under 32 concurrent multi-tenant HTTP clients (`ops-admin`, `tenant-a`, `tenant-b`), the 8-RS HBase cluster sustained `190.6 req/s` uncached (`0` errors, `128.4 ms` p50) and `5,950.8 req/s` with the authorization-isolated 64 MB result cache (`0` errors, `3.7 ms` p50, `16.1 ms` p95).**

### 1. Live Multi-Tenant API Keys & Admin Compaction (`mt_live_`, 27/27 PASS)
- Same subject `<urn:doc:shared>` annotated simultaneously by `ops-admin` (`PUBLIC`), `tenant-a` (`TENANT_A` auto-stamped via SPARQL Update + `POST /sparql/data`), and `tenant-b` (`TENANT_B` auto-stamped via W3C Graph Store `POST /sparql/graph-store`).
- Verified HBase `VisibilityController` cell isolation across plain triples, RDF 1.2 annotations, indexed `text:matches`, and indexed `geof:distance`; zero cross-tenant `QueryResultCache` bleed (`tenant-a` `MISS`→`HIT`, `tenant-b` `MISS`); `?visibility=` spoofing (`403`), `?auths=` widening (`403`) vs narrowing (`200`), `reader-ro` writes blocked (`403`) + Service Description omitting `SPARQL11Update`; non-admin `/admin/compact` blocked (`403`); `ops-admin` `POST /admin/compact?wait=true` compacted all 10 tables in `11.8 s`; 15 structured JSON audit lines under `org.tripatha.sparql.audit` with `0` leaked secrets.

### 2. 2M Labeled Store (`hb2m_`) — Load, Verify, Per-Tenant Isolation & Distributed Compaction
- **Load & verify:** pre-split (`31` splits for statement/eval/text, `15` geo, `16` entity shards) across 8 RegionServers; loaded `1,996,290` triples in `7m 30s` (`4,431 triples/s`, 8 writer threads). Verified `500` entities (`3,656` visible statements): `0` missing, `0` unexpected, `0` counter mismatches.
- **Per-tenant `VisibilityController` `COUNT(?s)` (`ont:Person` + `country/0`):** `ops-admin` (`PUBLIC,TENANT_A,TENANT_B`) = **`8,759`**, `tenant-a` (`PUBLIC,TENANT_A`) = **`8,576`**, `tenant-b` (`PUBLIC,TENANT_B`) = **`8,497`**.
- **Distributed compaction:** `POST /admin/compact?wait=true` compacted all 10 tables (`hb2m_spo..hb2m_entity`) across 8 RegionServers in **`16.1 s`**.

### 3. Single-Client Latencies on 2M Labeled 8-RS HBase (2 warm-up + 5 timed)

| Query | Uncached `All` p50 | Uncached `TenA` p50 | Uncached `TenB` p50 | Cached (`64 MB`) p50 |
|---|---:|---:|---:|---:|
| `Q1` `stats:approxInstances` (`O8`) | 70.6 ms | 80.5 ms | 80.6 ms | **8.5–9.1 ms** |
| `Q2` Person star + `OPTIONAL` (`O54c`) | 54.8 ms | 44.2 ms | 52.9 ms | **7.0–8.9 ms** |
| `Q3` 2-hop `ont:knows` | 72.3 ms | 66.7 ms | 61.1 ms | **6.6–7.5 ms** |
| `Q4` Entity-index star `COUNT` (`O23`) | 209.3 ms | 227.1 ms | 251.2 ms | **6.7–7.0 ms** |
| `Q5` `FILTER NOT EXISTS` (`O54a`, 100 rows) | 295.1 ms | 291.3 ms | 280.3 ms | **5.8–7.7 ms** |
| `Q6` `GROUP BY` country (`O54b`/`FastGroupStep`) | 2,820.1 ms | 2,668.6 ms | 2,699.5 ms | **6.1–8.9 ms** |
| `Q7` Indexed `text:matches` | **23.1 ms** | **24.9 ms** | **20.4 ms** | **5.9–6.8 ms** |
| `Q8` Indexed `geof:distance` (50 km) | **59.4 ms** | **66.0 ms** | **61.7 ms** | **5.8–6.5 ms** |
| `Q9` RDF 1.2 `rdf:reifies` triple terms (50 rows) | **47.9 ms** | **50.8 ms** | **49.3 ms** | **6.0–6.4 ms** |

### 4. Multi-Tenant HTTP Concurrency on 8-RS HBase (mixing `ops-admin`, `tenant-a`, `tenant-b`, 10 s timed/level)

| Clients | Uncached (`0 MB`) req/s | Uncached p50 / p95 / p99 | Cached (`64 MB`) req/s | Cached p50 / p95 / p99 | Errors |
|---:|---:|---:|---:|---:|---:|
| **1** | 21.4 | 44.1 / 83.6 / 105.8 ms | **275.9** | 3.2 / 6.6 / 10.9 ms | **0** |
| **8** | 128.3 | 53.1 / 134.7 / 183.2 ms | **3,211.3** | 1.3 / 7.2 / 30.1 ms | **0** |
| **16** | 157.9 | 83.4 / 244.3 / 315.2 ms | **5,454.8** | 2.0 / 6.9 / 27.0 ms | **0** |
| **32** | **190.6** | 128.4 / 434.0 / 515.9 ms | **5,950.8** | 3.7 / 16.1 / 36.5 ms | **0** |

## Phase 8.32 O54 adaptive hash `EXISTS` & eager partial `GROUP BY` (40/40 BSBM BI including `B04-03`, 45.2 ms / 11.82× vs Oxigraph), multi-tenant API keys, and Full-Text + GeoSPARQL benchmark

**20 December 2026 · Client `1.1.15-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O54 solves BSBM BI `B04-03` (previously a 30 s timeout on Tripatha, QLever, AND Oxigraph alike) in `2,681.9 ms` (`10 rows`) — making Tripatha the only engine of the three answering all `40 / 40` BSBM BI queries (`54.4 ms` geo-mean across all 40) — while cutting the 20-comparable BSBM BI geo-mean from `51.0 → 45.2 ms` (`11.82×` faster than Oxigraph `534.0 ms`, within `1.16×` of QLever `38.9 ms`) and dropping `B04` `3.07×` (`46.4 → 15.1 ms`, `14.60×` faster than QLever and `41.20×` faster than Oxigraph). Three mechanisms drive the gain: `O54a` adaptive PO/SPO hash anti-join/semi-join for single-pattern `FILTER [NOT] EXISTS` (`BatchedExistsFilterStep`), `O54b` Yan & Larson (VLDB '95) eager partial aggregation (`EagerPartialGroupStep` + `FastGroupStep.Acc.merge`) aggregating `Tail` once per distinct join key, and `O54c` direct prefetched chain nested-loop joins (`StoreStatementPatternStep.joinOver`). Alongside O54, Tripatha adds named multi-tenant API keys (`tripatha.sparql.api-keys.<name>.*` binding callers to cell-level visibility, write stamping, cache isolation, and `/admin/**` RBAC), on-demand `POST /admin/compact`, structured JSON audit logging (`tripatha.sparql.audit-log`), developer quickstart `examples/`, `docs/USER_MANUAL.md`, and a reproducible Full-Text + GeoSPARQL benchmark (`tripatha.loader/compare-search.sh`).**

### BSBM BI after O54 (`compare-20261220-130638.md`, 10.1M triples, 12-core macOS)

| Template | Comparable | Tripatha O53 (ms) | Tripatha O54 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 305.9 | **259.4** | 1,771.2 | **15.4** | **6.83×** vs Oxigraph |
| `B02` (shared features) | 3/3 | 8.6 | **8.8** | 13,774.6 | 91.8 | **1,565×** vs Oxigraph (**10.42×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 47.3 | **47.5** | 2,312.9 | **6.4** | **48.7×** vs Oxigraph |
| `B04` (feature price ratio) | 2/3 | 46.4 | **15.1** | 621.6 | 220.2 | **41.2×** vs Oxigraph (**14.60×** vs QLever) |
| `B04-03` (hard feature×product) | *only Tripatha* | timeout (30 s) | **2,681.9** | timeout (30 s) | timeout (30 s) | **Only engine solving 40/40** |
| `B05` (country ratings) | 3/3 | 9.9 | **10.2** | 16.1 | 25.1 | **1.57×** vs Oxigraph (**2.45×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 13.2 | **12.8** | **7.7** | 13.5 | **1.06×** vs QLever |
| `B08` (vendor price ratio) | 3/3 | 1,146.3 | **1,242.5** (all 5: **443.2**) | 3,019.2 | **354.2** | **2.43×** vs Oxigraph |
| **20-comparable geo-mean** | **20/24** | 51.0 | **45.2** | 534.0 | **38.9** | **11.82×** vs Oxigraph (`0.86×` of QLever) |
| **All 40/40 BSBM BI queries** | **40/40** | 39/40 (59.9) | **54.4** (40/40) | 20/24 | 23/24 | **100% completion** |

WatDiv 10M Complex (`C`) also reached a new record of **`46.6 ms`** (`C2` `35.7 ms`, `C3` `251.8 ms`), and BSBM Explore held **`1.1 ms`** across all `60/60` (`E05` `13.8 ms`).

### Full-Text (`text:matches`) & GeoSPARQL (`geof:`) Benchmark (`tripatha.loader/compare-search.sh`)

Dataset: `1,200,000` statements (`150,000` places across 25 cities with descriptions, categories, ratings, `geo:wktLiteral` points, and 80% `PUBLIC` / 20% `INTERNAL` cell-level visibility labels; `0.23 GB` compacted on disk with `text`, `textcount`, `geo`, and `entity` indexes). 8 templates × 5 instances (`40/40` exact row parity between indexed and unindexed on both authorization sets):

| Template | Description | `PUBLIC,INTERNAL` Indexed (ms) | `PUBLIC,INTERNAL` Unindexed (ms) | Speedup (`PUBLIC,INTERNAL`) | `PUBLIC`-only Indexed (ms) | `PUBLIC`-only Speedup |
|---|---|---:|---:|---:|---:|---:|
| `G01` | `geof:distance < 2000 m` radius (37–54 rows) | **1.2** | 203.8 | **168.6×** | **1.1** | **157.8×** (`206.9×` hidden) |
| `G02` | `geof:sfIntersects` ~3 km polygon (30–37 rows) | **0.9** | 153.8 | **160.2×** | **0.9** | **153.3×** (`214.8×` hidden) |
| `T01` | Single selective full-text term (100 rows) | **1.2** | 109.7 | **94.5×** | **0.4** | **221.8×** (visibility-pruned) |
| `T02` | Boolean `AND` full-text (~745 rows) | **17.9** | 102.4 | **5.7×** | **15.2** | **5.8×** |
| `T03` | Exact 3-word phrase `"..."` (150 rows) | **3.3** | 183.6 | **55.6×** (up to **95.8×**) | **2.9** | **53.5×** |
| `T04` | Prefix wildcard `word*` (450–15k rows) | **17.8** (`2.9` sel) | 222.0 | **12.5×** (**66.4×** sel) | **12.9** (`2.3` sel) | **14.5×** (**70.2×** sel) |
| `T05` | `ex:city` + `maritime AND NOT cargo` | 53.2 | **15.3** | 0.29× *(city anchor smaller)* | 22.9 | 0.45× |
| `H01` | Hybrid `text:matches` + `geof:distance` + `rating >= 4` | **32.5** | 252.5 | **7.8×** | **25.4** | **8.2×** |
| **Overall (40/40 exact parity)** | **Geo-mean p50 across all 40 queries** | **6.3** | **123.9** | **19.70×** | **4.3** | **23.46×** |

*Note on `T05`:* `ex:city` matches 6,000 places while `"maritime"` matches 14,600 postings; `IndexSearchOptimizer` currently prefers the text index over the smaller city anchor when both are present — recorded transparently for future cost-based text-vs-pattern comparison.

## Phase 8.31 O53 direct prefetched joins, fast decimal parser & IRI BatchLookup (1,170 req/s @ 32c, 2.0 ms WatDiv, 51.0 ms BSBM BI / 10.47× vs Oxigraph), SERVICE federation, and /docs

**20 December 2026 · Client `1.1.14-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O53 eliminates four hot-path bottlenecks surfaced by JFR profiles of `B01-02`, `B04-01`, and `B08-02`: replacing RDF4J 6's `StatementPatternQueryEvaluationStep` (`DirectLookupKey`) with a slot-compiled `StoreStatementPatternStep` and direct `LookupKey[]` matching in `BatchedJoinStep` (`O53a`), an exact bit-identical IEEE-754 fast ASCII decimal parser in `FastGroupStep` (`O53b`), `RyaIRI` `String` object keys (skipping `serializeType` + `ByteBuffer.hashCode`) and single-shape loop hoisting in `BatchLookup` (`O53c`), and `AtomicLong` key counters + zero-copy 100%-hit batch returns in `StoreTripleSource` (`O53d`, keeping the `2 × prefetchLimit` cap to avoid native Serial GC old-gen sweeps observed during a 2M-entry trial). Re-benchmarking all six suites on the Oracle GraalVM 25 PGO native binary sets new all-time records across the board: BSBM BI (20 comparable) breaks past `10× vs Oxigraph` at `50.98 ms` (`10.47×` faster than Oxigraph `534.0 ms`, `0.76×` of QLever `38.9 ms`; all 39 succeeded `59.9 ms`; `B04` `-33.6%` to `46.4 ms`, `B02` `8.6 ms`), 32-client HTTP concurrency jumps to `1,169.8 req/s` (`0` errors, `7.9 ms` p50 — `14.94×` QLever `78.3 req/s` and `4.78×` pre-O50), WatDiv 10M drops to `2.0 ms` (`2.10×` faster than Oxigraph, `4.81×` faster than QLever — winning all four shapes including complex at `47.9 ms`), RDF 1.2 drops to `0.65 ms` (`245.1×` faster than Oxigraph), and LUBM `I07` (300k inferred `COUNT`) drops to `139.5 ms`. Alongside O53, Tripatha adds opt-in SSRF-hardened SPARQL 1.1 `SERVICE` / `SERVICE SILENT` federation (`tripatha.sparql.allow-federation` + `federation-allowed-hosts`), a self-hosted interactive OpenAPI 3.1 explorer at `/docs`, YASGUI `X-Tripatha-Cache` badges + Backups dialog, and Node 24 GitHub Actions workflow modernization.**

### All-Suite Summary after O53 (Oracle GraalVM 25 PGO native binary, RocksDB, 12-core macOS)

| Suite | Metric | O52 | Tripatha O53 | Oxigraph 0.5.14 | QLever v0.7.0 | Speedup |
|---|---|---:|---:|---:|---:|---:|
| **HTTP Concurrency** (10.1M BSBM Explore) | 1c / 8c / 32c req/s (`0` err) | 230.8 / 854.6 / 1,050.1 | **241.2 / 937.4 / 1,169.8** (7.9 ms p50) | 57.8 / 286.2 / 85.3* | 47.6 / 102.9 / 78.3 | **14.9×** vs QLever, **4.1×** vs Oxigraph peak |
| **WatDiv 10M** (100/100) | Geo-mean p50 (L/S/F/C) | 2.2 ms (1.7/1.0/1.3/50.1) | **2.0 ms** (**1.6/0.9/1.2/47.9**) | 4.21 ms (2.3/2.0/1.4/397.7) | 9.61 ms (3.9/6.0/15.5/58.2) | **2.10×** vs Oxigraph, **4.81×** vs QLever |
| **BSBM BI** (10.1M, 20 comparable) | Geo-mean p50 | 56.0 ms (39q: 64.7 ms) | **51.0 ms** (39q: **59.9 ms**) | 534.0 ms | **38.9 ms** | **10.47×** vs Oxigraph |
| **BSBM Explore** (10.1M, 60/60) | Geo-mean p50 (55 comp) | 1.1 ms (1.15 ms) | **1.1 ms** (**1.25 ms**) | 1.63 ms | 13.44 ms | **1.31×** vs Oxigraph, **10.8×** vs QLever |
| **RDF 1.2** (3.9M, 40/40) | Geo-mean p50 | 0.81 ms | **0.65 ms** | 160.1 ms | — | **245.1×** vs Oxigraph |
| **LUBM OWL/RDFS** (2.91M, 40/40) | `I07` (300k inferred `COUNT`) | 148.4 ms | **139.5 ms** | — | — | Zero materialization |

### BSBM BI after O53 (`compare-20261220-122505.md`, 10.1M triples)

| Template | Comparable | Tripatha O52 (ms) | Tripatha O53 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Oxigraph / O53 |
|---|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 326.1 | **305.9** | 1,771.2 | **15.4** | **5.79×** |
| `B02` (shared features) | 3/3 | 10.4 | **8.6** | 13,774.6 | 91.8 | **1,602×** (**10.67×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 49.8 | **47.3** | 2,312.9 | **6.4** | **48.9×** |
| `B04` (feature price ratio) | 2/3 | 69.9 | **46.4** | 621.6 | 220.2 | **13.40×** (**4.75×** vs QLever) |
| `B05` (country ratings) | 3/3 | 10.8 | **9.9** | 16.1 | 25.1 | **1.63×** (**2.54×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 11.9 | **13.2** | **7.7** | 13.5 | 0.58× (**1.02×** vs QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,233.3 | **1,146.3** | 3,019.2 | **354.2** | **2.63×** |
| **Overall geo-mean p50** | **20/24** | 56.0 | **51.0** | 534.0 | **38.9** | **10.47×** |

## Phase 8.30 O52 in-place decoding, StatementMetadata fix & adaptive cache (1,050 req/s @ 32c, 2.2 ms WatDiv, 56.0 ms BSBM BI), result cache, and Grafana refresh

**20 December 2026 · Client `1.1.13-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O52 eliminates six remaining hot-path overheads across the entire engine: in-place `WholeRowTripleResolver` object decoding with a 256-entry custom-datatype IRI cache (`O52a`), zero-allocation `RocksCodec` timestamps/empty columns and single-escape prefix bounds (`O52b`), pre-sized `batchQuery` range sets (`O52c`), fixing `StatementMetadata`'s per-instance `TypeToken` reflection bug and skipping throwaway `StatementMetadata` allocation in `RyaStatement` (`O52d`), restricting `JoinSeedOptimizer` alternative seeds to 1-variable anchors (`O52e`, fixing WatDiv `F4` `69.99 → 3.0 ms`), and an adaptive single-block lookup cache gate (`O52f`, fixing WatDiv `C3` `396 → 298 ms`). Re-benchmarking all six suites shows all-time records across the board: 32-client HTTP concurrency jumped `4.29×` from `244.7` to `1,050.1 req/s` (`0` errors, `9.0 ms` p50, `1,663 MB` RSS — `13.4×` QLever and `3.0×` Oxigraph's peak), WatDiv 10M dropped from `2.9` to `2.2 ms` (`1.91×` faster than Oxigraph, `4.36×` faster than QLever — winning all four shapes including snowflake at `1.3 ms` and complex at `50.1 ms`), BSBM BI dropped to `56.0 ms` (`9.53×` faster than Oxigraph; all 39 succeeded `64.7 ms`), BSBM Explore dropped to `1.15 ms` (`E05` `13.6 ms`), and every LUBM reasoning shape improved (`I07` `148.4 ms`, `I03` `5.0 ms`). Alongside O52, Tripatha adds an opt-in write-invalidating SPARQL query result cache (`tripatha.sparql.result-cache-mb`) and Prometheus counters + Grafana dashboard panels for concurrency rejections, slow queries, cache hits/misses, and online backups.**

### All-Suite Summary after O52 (Oracle GraalVM 25 PGO native binary, RocksDB, 12-core macOS)

| Suite | Metric | Before O50–O52 | Tripatha O52 | Oxigraph 0.5.14 | QLever v0.7.0 | Speedup |
|---|---|---:|---:|---:|---:|---:|
| **HTTP Concurrency** (10.1M BSBM Explore) | 1c / 8c / 32c req/s (`0` err) | 100.9 / 270.3 / 244.7 | **230.8 / 854.6 / 1,050.1** (1,663 MB) | 57.8 / 286.2 / 85.3* | 47.6 / 102.9 / 78.3 | **4.29×** vs O46, **13.4×** vs QLever |
| **WatDiv 10M** (100/100) | Geo-mean p50 (L/S/F/C) | 2.9 ms (2.2/1.4/1.9/57.6) | **2.2 ms** (**1.7/1.0/1.3/50.1**) | 4.21 ms (2.3/2.0/1.4/397.7) | 9.61 ms (3.9/6.0/15.5/58.2) | **1.91×** vs Oxigraph, **4.36×** vs QLever |
| **BSBM BI** (10.1M, 20 comparable) | Geo-mean p50 | 71.8 ms (O49) | **56.0 ms** (39q: **64.7 ms**) | 534.0 ms | **38.9 ms** | **9.53×** vs Oxigraph |
| **BSBM Explore** (10.1M, 55 comparable) | Geo-mean p50 | 1.21 ms | **1.15 ms** (60q: **1.1 ms**) | 1.63 ms | 13.44 ms | **1.41×** vs Oxigraph, **11.7×** vs QLever |
| **LUBM OWL/RDFS** (2.91M, 40/40) | `I03` / `I07` (300k `COUNT`) | 5.6 / 152.8 ms | **5.0 / 148.4 ms** | — | — | Zero materialization |

### BSBM BI after O52 (`compare-20261220-110825.md`, 10.1M triples)

| Template | Comparable | Tripatha O51 (ms) | Tripatha O52 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Oxigraph / O52 |
|---|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 327.4 | **326.1** | 1,771.2 | **15.4** | **5.43×** |
| `B02` (shared features) | 3/3 | 11.3 | **10.4** | 13,774.6 | 91.8 | **1,328.3×** (**8.85×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 47.4 | **49.8** | 2,312.9 | **6.4** | **46.40×** |
| `B04` (feature price ratio) | 2/3 | 68.8 | **69.9** | 621.6 | 220.2 | **8.90×** (**3.15×** vs QLever) |
| `B05` (country ratings) | 3/3 | 10.7 | **10.8** | 16.1 | 25.1 | **1.49×** (**2.32×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 13.1 | **11.9** | **7.7** | 13.5 | 0.64× (**1.13×** vs QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,228.0 | **1,233.3** | 3,019.2 | **354.2** | **2.45×** |
| **Overall geo-mean p50** | **20/24** | 57.0 | **56.0** | 534.0 | **38.9** | **9.53×** |

## Phase 8.29 O51 ArrayBindingSet, SWAR escaping & zero-resize batch lookups (9.38× vs Oxigraph), explain, backup retention, health, and gzip

**20 December 2026 · Client `1.1.12-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O51 eliminates four general-purpose CPU bottlenecks identified in JFR profiles of `B08-02` and `B01-02`: activating RDF4J 6's `ArrayBindingBasedQueryEvaluationContext` by preserving `QueryRoot` in `strategy.precompile(...)` (plus O(1) slot-based `LookupExtractor` and cardinality preservation across `findAllVariablesUsedInQuery`, `O51d`), single-pass 64-bit SWAR zero-byte escaping in `RocksCodec` (`O51a`), cached `LookupKey.hashCode()` + direct `strategy.getLayout()` + pre-sized maps/zero-copy chunk merge in `BatchLookup` (`O51b`), and 2-key `GROUP BY` + `MIN`/`MAX` support in `FastGroupStep` (`O51c`). Across BSBM BI (`10.1M` triples), every comparable template improved (`0` row-count mismatches across all 39 succeeded queries), cutting overall geo-mean p50 from `67.3` to `57.0 ms` (`1.18×` faster than O50, now `9.38×` faster than Oxigraph's `534.0 ms` and within `1.47×` of QLever's `38.9 ms`; all 39 succeeded queries `77.7 → 67.0 ms`), with `B04` dropping `94.9 → 68.8 ms` (`3.20×` faster than QLever), `B02` `13.9 → 11.3 ms` (`8.11×` faster than QLever, `1,218×` vs Oxigraph), `B05` `13.7 → 10.7 ms` (`2.35×` faster than QLever), and `B08` `1,457.5 → 1,228.0 ms` (`2.46×` vs Oxigraph), while BSBM Explore `E05` improved `18.4 → 15.0 ms`. Alongside O51, Tripatha adds `GET`/`POST /sparql/explain` + YASGUI **Explain** dialog, `GET /admin/backups` + `tripatha.sparql.backup-retain` automatic pruning, lightweight `GET /health` & `GET /ready` probes (wired into the Helm `StatefulSet`), and HTTP `gzip` response compression.**

### BSBM BI after O51 (`compare-20261220-095720.md`, 10.1M triples)

| Template | Comparable | Tripatha O50 (ms) | Tripatha O51 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | O50 / O51 | Oxigraph / O51 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 388.5 | **327.4** | 1,771.2 | **15.4** | **1.19×** | **5.41×** |
| `B02` (shared features) | 3/3 | 13.9 | **11.3** | 13,774.6 | 91.8 | **1.23×** | **1,218.0×** (**8.11×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 52.4 | **47.4** | 2,312.9 | **6.4** | **1.11×** | **48.79×** |
| `B04` (feature price ratio) | 2/3 | 94.9 | **68.8** | 621.6 | 220.2 | **1.38×** | **9.04×** (**3.20×** vs QLever) |
| `B05` (country ratings) | 3/3 | 13.7 | **10.7** | 16.1 | 25.1 | **1.28×** | **1.51×** (**2.35×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 13.2 | **13.1** | **7.7** | 13.5 | 1.01× | 0.58× (**1.03×** vs QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,457.5 | **1,228.0** | 3,019.2 | **354.2** | **1.19×** | **2.46×** |
| **Overall geo-mean p50** | **20/24** | 67.3 | **57.0** | 534.0 | **38.9** | **1.18×** | **9.38×** |

## Phase 8.28 O50 top-K order heap & FastGroupStep (7.93× vs Oxigraph), Service Description, OpenAPI 3.1, guardrails, and UI polish

**20 December 2026 · Client `1.1.11-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O50 adds two lazy, cancellation-safe execution steps in `RyaEvaluationStrategy` — a bounded top-K max-heap (`TopKOrderStep`, `O50a`) for `ORDER BY ... LIMIT K [OFFSET M]` and a primitive single-key aggregation fast path (`FastGroupStep`, `O50b`) for non-distinct `COUNT`/`SUM`/`AVG` with fused `xsd:float(xsd:string(?v))`/`xsd:double(xsd:string(?v))` casts — cutting BSBM BI `B04` by `1.74×` (`164.9 → 94.9 ms`, now `2.32×` faster than QLever's `220.2 ms` and `6.55×` faster than Oxigraph's `621.6 ms`; all 4 completed `B04` instances `654.4 → 383.2 ms`), `B03` `56.3 → 52.4 ms`, `B07` `134.8 → 126.5 ms`, and `B08` `1,545.1 → 1,457.5 ms`, bringing overall BSBM BI (20 comparable) from `71.8` to `67.3 ms` (`7.93×` faster than Oxigraph's `534.0 ms`; all 39 succeeded queries `83.0 → 77.7 ms`, `0` row-count mismatches) while BSBM Explore holds `1.2 ms`. Alongside O50, Tripatha adds W3C SPARQL 1.1 Service Description (`GET /sparql` with RDF `Accept` & `GET /sparql/service-description`), an OpenAPI 3.1 specification (`GET /openapi.yaml`), production query guardrails (`max-concurrent-queries` returning `503` and `slow-query-threshold` warnings), a Helm scheduled backup `CronJob` + `existingApiKeySecret` wiring, and YASGUI's SHACL Validator dialog + session-scoped API-key header field.**

### BSBM BI after O50 (`compare-20261220-092106.md`, 10.1M triples)

| Template | Comparable | Tripatha O49 (ms) | Tripatha O50 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | O49 / O50 | Oxigraph / O50 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 387.7 | **388.5** | 1,771.2 | **15.4** | 1.00× | **4.56×** |
| `B02` (shared features) | 3/3 | 13.6 | **13.9** | 13,774.6 | 91.8 | 0.98× | **993.3×** (**6.62×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 56.3 | **52.4** | 2,312.9 | **6.4** | **1.07×** | **44.15×** |
| `B04` (feature price ratio) | 2/3 | 164.9 | **94.9** | 621.6 | 220.2 | **1.74×** | **6.55×** (**2.32×** vs QLever) |
| `B05` (country ratings) | 3/3 | 13.3 | **13.7** | 16.1 | 25.1 | 0.98× | **1.18×** (**1.84×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 12.9 | **13.2** | **7.7** | 13.5 | 0.98× | 0.58× (**1.03×** vs QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,545.1 | **1,457.5** | 3,019.2 | **354.2** | **1.06×** | **2.07×** |
| **Overall geo-mean p50** | **20/24** | 71.8 | **67.3** | 534.0 | **38.9** | **1.07×** | **7.93×** |

## Phase 8.27 O49 join-seed calibration (7.44× vs Oxigraph), SHACL validation, endpoint hardening, hot-backup, and OCI Helm

**20 December 2026 · Client `1.1.10-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O49 calibrated `JoinSeedOptimizer` (`MAX_SEED_RATIO = 25.0`, `0.05` check-selectivity floor, and skewed `rows^0.4 × card^0.6` reverse-lookup fan-out), cutting BSBM BI `B01-02` (`<...#US>`) by `2.14×` (`2,248.2 → 1,050.3 ms`) and `B01-04` by `1.47×` (`301.6 → 204.7 ms`) while keeping asymmetric `B01-03` (`US/CN`) at `221.0 ms` — lowering `B01` comparable p50 from `498.8` to `387.7 ms` (`4.57×` faster than Oxigraph) and overall BSBM BI (20 comparable) from `75.4` to `71.8 ms` (`7.44×` faster than Oxigraph's `534.0 ms`; all 39 succeeded queries `88.1 → 83.0 ms`). A parallel `O49b` trial caching full 570k-triple predicate hash indexes in `StoreTripleSource` was rejected after measuring only ~13% gain on `B08-02`/`B08-03` (`6,741 → 5,875 ms`) at the cost of `4×` RSS (`627 → 2,444 MB`). Alongside O49, Tripatha adds W3C SHACL validation (`POST /sparql/validate`), endpoint production hardening (`read-only`, constant-time `api-key` auth, configurable CORS), zero-downtime RocksDB hot-backup checkpoints (`POST /admin/backup`, `43 ms` natively), and automated OCI Helm chart publishing (`oci://ghcr.io/dgreco/tripatha/charts/tripatha`) in `release.yml`.**

### BSBM BI after O49 (`compare-20261220-075550.md`, 10.1M triples)

| Template | Comparable | Tripatha O48 (ms) | Tripatha O49 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | O48 / O49 | Oxigraph / O49 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 498.8 | **387.7** | 1,771.2 | **15.4** | **1.29×** | **4.57×** |
| `B02` (shared features) | 3/3 | 13.7 | **13.6** | 13,774.6 | 91.8 | 1.01× | **1,015.5×** (**6.75×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 55.3 | **56.3** | 2,312.9 | **6.4** | 0.98× | **41.10×** |
| `B04` (feature price ratio) | 2/3 | 165.9 | **164.9** | 621.6 | 220.2 | 1.01× | **3.77×** (**1.34×** vs QLever) |
| `B05` (country ratings) | 3/3 | 13.6 | **13.3** | 16.1 | 25.1 | 1.02× | **1.20×** (**1.89×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 13.4 | **12.9** | **7.7** | 13.5 | 1.04× | 0.60× (**1.05×** vs QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,579.8 | **1,545.1** | 3,019.2 | **354.2** | 1.02× | **1.95×** |
| **Overall geo-mean p50** | **20/24** | 75.4 | **71.8** | 534.0 | **38.9** | **1.05×** | **7.44×** |

## Phase 8.26 O48 BSBM BI analytics (1.53× speedup, 7.09× vs Oxigraph), W3C Graph Store Protocol, and deployment kit

**20 December 2026 · Client `1.1.9-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O48 combines four general query and storage improvements — monotonic sorted-range RocksDB batch scans/counts with non-overlapping skip-seek (`O48a`), bounded query-scoped lookup caching across windows and subqueries (`O48b`), multi-seed connected join ordering (`O48c`), and subquery-scoped `CountedPattern` detection — cutting BSBM BI (`10.1M` triples) from `115.1` to `75.4 ms` geometric mean p50 across the 20 comparable queries (`1.53×` faster than O46, now `7.09×` faster than Oxigraph's `534.0 ms`), with every single BI template improving (`B01` `4.36×`, `B04` `2.19×` — now `1.33×` faster than QLever — `B05` `1.49×`, `B08` `1.21×`) and BSBM Explore holding `1.0 ms` across all 60 queries. Alongside O48, Tripatha adds W3C SPARQL 1.1 Graph Store Protocol (`/sparql/graph-store`), a YASGUI "Load RDF" file-upload dialog, a Kubernetes Helm chart (`deploy/helm/tripatha/`), and a Prometheus + Grafana monitoring stack (`deploy/monitoring/`).**

### BSBM BI after O48 (`compare-20261220-042936.md`, 10.1M triples)

Re-measured on the rebuilt Oracle GraalVM 25 PGO native executable (`10,102,032` statements, 1 warm-up + 3 timed runs, 30 s cap, compared against the saved QLever v0.7.0 and Oxigraph 0.5.14 runs on the same 12-core macOS machine; 0 row-count mismatches across all 39 succeeded Tripatha queries):

| Template | Comparable | Tripatha O46 (ms) | Tripatha O48 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | O46 / O48 | Oxigraph / O48 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `B01` (multi-country reviews) | 3/3 | 2,177.0 | **498.8** | 1,771.2 | **15.4** | **4.36×** | **3.55×** |
| `B02` (shared features) | 3/3 | 14.5 | **13.7** | 13,774.6 | 91.8 | 1.06× | **1,006.0×** (**6.70×** vs QLever) |
| `B03` (bounded `xsd:date`) | 3/3 | 59.8 | **55.3** | 2,312.9 | **6.4** | 1.08× | **41.86×** |
| `B04` (feature price ratio) | 2/3 | 363.2 | **165.9** | 621.6 | 220.2 | **2.19×** | **3.75×** (**1.33×** vs QLever) |
| `B05` (country ratings) | 3/3 | 20.1 | **13.6** | 16.1 | 25.1 | **1.49×** | **1.18×** (**1.85×** vs QLever) |
| `B06` (reviewer avg ratio) | 3/3 | 14.9 | **13.4** | **7.7** | 13.5 | 1.11× | 0.57× (tied QLever) |
| `B08` (vendor price ratio) | 3/3 | 1,903.7 | **1,579.8** | 3,019.2 | **354.2** | **1.21×** | **1.91×** |
| **Overall geo-mean p50** | **20/24** | 115.1 | **75.4** | 534.0 | **38.9** | **1.53×** | **7.09×** |

- Across all 39 succeeded Tripatha BI queries (`B01`–`B08`, only `B04-03` timed out at 30 s across all 3 engines), geometric mean p50 dropped **`132.7 → 88.1 ms` (`1.51×`)**: `B01-01` `1,228.8 → 250.7 ms` (`4.90×`), `B01-03` `2,840.1 → 220.2 ms` (`12.90×`), `B04-01` `1,487.9 → 599.7 ms` (`2.48×`), `B04-04` `5,709.3 → 2,110.9 ms` (`2.70×`), `B04-05` `13,453.0 → 3,516.8 ms` (`3.83×`), and `B08-01` `149.6 → 85.2 ms` (`1.76×`).
- **BSBM Explore (`compare-20261220-043058.md`):** **`1.0 ms`** geometric mean p50 across all `60/60` queries (`0.3–19.7 ms` per template; zero regression).

## Phase 8.25 O47 inferred join ordering (40.7× LUBM speedup), streaming HTTP bulk ingest, and parallel HBase CI

**19 December 2026 · Client `1.1.8-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O47 (`RdfCloudTripleStoreEvaluationStatistics`: composite `PO`/`SP`/`SO` inference cardinality + single-batch planning prefetch + `0.9×` paired cardinality on inference `FixedStatementPattern`s) cut the 40-query LUBM 50-university OWL/RDFS benchmark (`2,909,377` statements, zero load-time materialization) by `40.7×` overall (`77.89 → 1.91 ms` geometric mean p50), with template speedups up to `2,168×` (`I06`: `1,075.1 → 0.5 ms`, `I02`: `1,761.6 → 1.5 ms`, `I03`: `1,801.7 → 5.6 ms`, `I01`: `83.4 → 0.8 ms`, `I08`: `94.0 → 1.2 ms`). Alongside O47, `POST /sparql/data` adds streaming gzipped RDF bulk ingest directly through `RyaDAO.add` (`CounterBatch` O35) at `120.8k statements/s` (`2,909,377` gzipped N-Triples in `24.1 s` on the native binary), and `.github/workflows/ci.yml` splits HBase ITs into a 3-way parallel matrix.**

### LUBM 50-university OWL/RDFS before vs after O47 (`compare-20261219-221702.md`, 2.91M triples)

Same loaded store (`2,909,377` statements, zero materialized closure triples, `--tripatha.inference=true --tripatha.entity-index=true`, 8 templates × 5 instances, 3 warm-up + 10 timed runs, 100% identical inferred row counts):

| Template | Reasoning exercised | Rows (base → inferred) | Before O47 (ms) | After O47 (ms) | Speedup |
|---|---|---:|---:|---:|---:|
| `I01` | `rdfs:subClassOf` (`Professor`) + `rdfs:subPropertyOf` (`worksFor`/`headOf`) + star | `0` → `17` | 83.4 | **0.8** | **101.9×** |
| `I02` | Multi-level `rdfs:subClassOf` (`Person`, 8 subclasses) + `rdfs:subPropertyOf` (`memberOf`, 4 subprops) | `0` → `420` | 1,761.6 | **1.5** | **1,159.3×** |
| `I03` | `owl:inverseOf` (`hasAlumnus` ↔ `degreeFrom`) + 3 degree subproperties + `Person` | `0` → `2,105–2,159` | 1,801.7 | **5.6** | **320.1×** |
| `I04` | `owl:TransitiveProperty` (`subOrganizationOf`: 2-hop ResearchGroup → Dept → University) | `0` → `45` | 0.7 | **0.7** | 1.0× |
| `I05` | `owl:SymmetricProperty` (`collaboratesWith`: incoming + outgoing) | `1` → `2` | 0.4 | **0.4** | 0.9× |
| `I06` | `rdfs:subClassOf` (`Student`) joined with a professor's courses | `0` → `32–41` | 1,075.1 | **0.5** | **2,167.9×** |
| `I07` | Whole-store inferred `COUNT(?x)` (`ub:Student` = `300,000` across 3 subclasses) | `0` → `300,000` | 198.2 | **152.8** | **1.30×** |
| `I08` | Combined `owl:inverseOf` (`member` ↔ `memberOf`) + `rdfs:subPropertyOf` + `rdfs:subClassOf` (`Faculty`) | `0` → `20` | 94.0 | **1.2** | **76.0×** |
| **All-40 geo-mean p50** | | | 77.89 | **1.91** | **40.7×** |

### Streaming HTTP bulk ingest (`POST /sparql/data`)

Measured on the rebuilt Oracle GraalVM 25 PGO native binary (`-Xmx4g -Xms4g`, embedded RocksDB):
- `curl -X POST -H 'Content-Type: application/n-triples' -H 'Content-Encoding: gzip' --data-binary @lubm-50/data.nt.gz http://127.0.0.1:7196/sparql/data`
- Result: **`2,909,377` statements in `24,087 ms` (`120,786 statements/s`)**, writing `spo`, `po`, `osp`, `eval` counters, and datatype markers online in 50,000-statement `CounterBatch` (O35) batches with bounded heap.

## Phase 8.24 O46 BSBM BI date ranges & batched EXISTS, LUBM OWL/RDFS inference, and observability

**19 December 2026 · Client `1.1.5-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB)**

**O46 cut BSBM BI `B03` by 37.8× (`2,153.6 → 56.9 ms` across all 5 instances; `2,165.0 → 59.8 ms` on the 3 comparable instances, `38.7×` faster than Oxigraph) and cut `B04-01`'s `FILTER NOT EXISTS` scans by 848× (`40,693 → 48` parallel batched scans, `33.3 ms` total), lowering Tripatha's overall BSBM BI geometric mean from `201.7` to `115.1 ms` (`1.75×` faster overall, now `4.64×` faster than Oxigraph's `534.0 ms`). In addition, a new LUBM-style OWL/RDFS inference benchmark (`compare-lubm.sh`, `2.91M` statements, zero load-time materialization) validates query-time `rdfs:subClassOf`, `rdfs:subPropertyOf`, `owl:TransitiveProperty` (`0.7 ms`), `owl:SymmetricProperty` (`0.4 ms`), `owl:inverseOf`, and inferred `COUNT` (`300,000` students in `198.2 ms`), while `tripatha.sparql` adds Prometheus `GET /metrics`, live `POST /sparql/cancel/{id}` + YASGUI Cancel button, and `HBaseBulkImport` enforces a 10-minute RPC timeout floor.**

### BSBM BI after O46 (`compare-20261219-201536.md`, 10.1M triples)

Re-measured on the rebuilt Oracle GraalVM 25 PGO native executable (`10,102,032` statements, 1 warm-up + 3 timed runs, 30 s cap, compared against the saved QLever v0.7.0 and Oxigraph 0.5.14 runs on the same 12-core macOS machine):

| Template | Comparable | Tripatha O45 (ms) | Tripatha O46 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `B01` | 3/3 | 2,603.3 | **2,177.0** | 1,771.2 | **15.4** | 0.81× |
| `B02` (shared features) | 3/3 | **14.2** | **14.5** | 13,774.6 | 91.8 | **947.91×** (**6.31×** vs QLever!) |
| `B03` (bounded `xsd:date`) | 3/3 | 2,165.0 | **59.8** (**36.2×**) | 2,312.9 | **6.4** | **38.70×** |
| `B04` (batched `NOT EXISTS`) | 2/3 | 406.5 | **363.2** | 621.6 | **220.2** | **1.71×** |
| `B05` (unbound `GROUP BY`) | 3/3 | **19.1** | **20.1** | **16.1** | 25.1 | 0.80× (**1.24×** vs QLever!) |
| `B06` | 3/3 | 15.1 | 14.9 | **7.7** | 13.5 | 0.51× |
| `B07` (`NOT EXISTS`) | 2/3* | 374.0 | 400.6 (`139–1,098`) | timeout (>30 s) | **18.1** | **>27×** |
| `B08` | 3/3 | 1,819.2 | **1,903.7** | 3,019.2 | **354.2** | **1.59×** |
| **Geo-mean p50 (20 comparable)** | **20** | 201.7 | **115.1** (**1.75×**) | 534.0 | **38.9** | **4.64×** |

- Across all 5 `B03` instances (`B03-01..05`), bounded `xsd:date` value ranges (O46a) cut p50 from **`2,153.6 ms` to `56.9 ms` (`37.8×` speedup)**: `29.8–103.9 ms` vs `2,059.3–2,308.8 ms`.
- On `B04-01`, `BatchedExistsFilterStep` (O46b) reduced the `FILTER NOT EXISTS { ?product bsbm:productFeature ?feature }` phase from **`40,693` unbatched scans to `48` parallel batched scans (`33.3 ms` total, `848×` fewer scans)**, cutting `B04-01` from `1,684.5` to `1,487.9 ms` (and avoiding tens of thousands of RPC round trips on Accumulo/HBase).

### LUBM-style OWL/RDFS zero-materialization inference benchmark (`compare-lubm.sh`, 2.91M triples)

Generated with `LubmGen` (`50` universities, `2,909,377` statements, loaded in `15 s`, `2.20 GB` on disk, `304 MB` RSS with `--tripatha.inference=true --tripatha.entity-index=true`, zero materialized closure triples; 8 templates × 5 instances, 3 warm-up + 10 timed runs):

| Template | Reasoning exercised | Rows (base → inferred) | p50 geo-mean (ms) |
|---|---|---:|---:|
| `I01` | `rdfs:subClassOf` (`Professor`) + `rdfs:subPropertyOf` (`worksFor`/`headOf`) + star | `0` → **`17`** | **83.5** |
| `I02` | Multi-level `rdfs:subClassOf` (`Person`, 8 subclasses) + `rdfs:subPropertyOf` (`memberOf`, 4 subprops) | `0` → **`420`** | **1,761.6** |
| `I03` | `owl:inverseOf` (`hasAlumnus` ↔ `degreeFrom`) + 3 degree subproperties + `Person` | `0` → **`2,105–2,159`** | **1,801.7** |
| `I04` | `owl:TransitiveProperty` (`subOrganizationOf`: 2-hop ResearchGroup → Dept → University) | `0` → **`45`** | **0.7** |
| `I05` | `owl:SymmetricProperty` (`collaboratesWith`: incoming + outgoing) | `1` → **`2`** | **0.4** |
| `I06` | `rdfs:subClassOf` (`Student`) joined with a professor's courses | `0` → **`32–41`** | **1,075.0** |
| `I07` | Whole-store inferred `COUNT(?x)` (`ub:Student` = `300,000` across 3 subclasses) | `0` → **`300,000`** | **198.2** |
| `I08` | Combined `owl:inverseOf` (`member` ↔ `memberOf`) + `rdfs:subPropertyOf` + `rdfs:subClassOf` (`Faculty`) | `0` → **`20`** | **94.0** |

*Diagnostic note:* `I02`, `I03`, and `I06` spend most of their time evaluating `FixedStatementPattern(?type rdfs:subClassOf :Person/:Student)` joined with `?x rdf:type ?type` ahead of probing from the smaller anchored pattern — an actionable future planner optimization (keeping `O41` star rewrites and adding probe-side type filtering for expanded `subClassOf` joins).

## Phase 8.23 BSBM O45 fixes & speedups, 100M labelled HBase Spark build, and live HBase 3.0.0 server-side endpoints

**19 December 2026 · Client `1.1.3-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB), 8-RS HBase 2.6.6 + 4-worker Spark 4.2.1 (`hb100m_`, 100M 50%-labelled triples), and live 4-RS Apache HBase 3.0.0 (`hb30_`, 10M triples, Java 25, `VisibilityController`)**

**Three major milestones landed for `v1.1.3`: (1) O45 planner and execution fixes (`CompatibleHashJoinIteration`, `IriEqualityOptimizer`, `SelectiveFilterOrderOptimizer`, and pre-`FilterOptimizer` `LeftDeepJoinOptimizer`) restored exact `B05` parity (`24 / 30 / 21` rows in `19.1 ms`, beating QLever), cut BSBM BI `B02` **408× (`5,800.8 → 14.2 ms`, `6.46×` faster than QLever and `969×` faster than Oxigraph)**, cut overall BSBM BI **4.56× (`919.6 → 201.7 ms`, `2.65×` faster than Oxigraph)**, cut BSBM Explore `E06` **3.25× (`67.0 → 20.6 ms`, beating both QLever and Oxigraph)**, and lowered overall BSBM Explore to **`1.2 ms` (`1.34×` vs Oxigraph, `11.09×` vs QLever, fastest or tied on 7/11 templates)**; (2) scaled distributed `tripatha.spark --backend hbase` to **100M 50%-labelled triples** (`99.98M` statements / `690.1M` cells, `21m 29s` Write, `15.07 GiB` / `161.8 B/triple` compacted, `0` verify errors for both `A,B,C` and `A`, `26.6 ms` lookup, **`224.7 req/s`** at 16 HTTP clients); and (3) validated `IntersectionEndpoint` (O23) and `RangeCountEndpoint` (O26) live on a 4-node Apache HBase 3.0.0 cluster on Java 25, delivering up to **`4.37×` faster star intersections/counts** and **`1.20×` faster unused-pattern chains** with 100% row/value parity and live SSE trace proof.**

### BSBM Explore & BI after O45 (`compare-20261219-173709.md` & `compare-20261219-174314.md`, 10.1M triples)

Re-measured on the rebuilt Oracle GraalVM 25 PGO native executable (`10,102,032` statements, one engine at a time on the same 12-core macOS machine):

**BSBM Explore (55/60 comparable, 3 warm-up + 10 timed runs):**

| Template | Tripatha before (ms) | Tripatha O45 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Oxigraph / Tripatha | QLever / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `E01` | 0.8 | **0.7** | 0.8 | 5.9 | **1.08×** | **7.85×** |
| `E02` | 1.0 | 0.9 | **0.7** | 8.9 | 0.78× | **9.40×** |
| `E03` | 0.8 | **0.8** | 1.5 | 7.5 | **2.00×** | **9.88×** |
| `E04` | 0.9 | **0.9** | 1.2 | 15.1 | **1.36×** | **17.08×** |
| `E05` | 23.6 | **18.3** | 37.2 | **10.1** | **2.03×** | 0.55× |
| `E06` (`REGEX`) | 67.0 | **20.6** (**3.25×**) | 134.8 | 31.3 | **6.54×** | **1.52×** |
| `E07` | 1.1 | 1.1 | **0.8** | 49.0 | 0.74× | **45.12×** |
| `E08` | 0.6 | **0.6** | **0.6** | 19.4 | 0.96× | **33.42×** |
| `E10` | 1.0 | **0.7** | **0.7** | 83.7 | **1.02×** | **127.92×** |
| `E11` | 0.3 | **0.3** | 0.4 | 2.7 | **1.40×** | **9.88×** |
| `E12` (`CONSTRUCT`) | 0.5 | 0.4 | **0.3** | 6.5 | 0.84× | **15.61×** |
| **Geo-mean p50 (55/60)** | 1.5 | **1.2** | 1.6 | 13.4 | **1.34×** | **11.09×** |

**BSBM BI (20/24 comparable, 1 warm-up + 3 timed runs, 30 s cap):**

| Template | Comparable | Tripatha before (ms) | Tripatha O45 (ms) | Oxigraph 0.5.14 (ms) | QLever v0.7.0 (ms) | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `B01` | 3/3 | 2,201.6 | 2,603.3 | 1,771.2 | **15.4** | 0.68× |
| `B02` (shared features) | 3/3 | 5,800.8 | **14.2** (**408×**) | 13,774.6 | 91.8 | **969.28×** (**6.46×** vs QLever!) |
| `B03` | 3/3 | 2,066.2 | **2,165.0** | 2,312.9 | **6.4** | **1.07×** |
| `B04` (`NOT EXISTS`) | 2/3 | 503.2 | **406.5** | 621.6 | **220.2** | **1.53×** |
| `B05` (unbound `GROUP BY`) | 3/3 (was 0/3) | 0 rows (bug) | **19.1** (`24/30/21` rows) | **16.1** | 25.1 | 0.84× (**1.31×** vs QLever!) |
| `B06` | 3/3 | 15.4 | 15.1 | **7.7** | 13.5 | 0.51× |
| `B07` (`NOT EXISTS`) | 2/3* | 398.6 | **374.0** (`131–1,007`) | timeout (>30 s) | **18.1** | **>30×** |
| `B08` | 3/3 | 2,424.0 | **1,819.2** | 3,019.2 | **354.2** | **1.66×** |
| **Geo-mean p50 (20 comparable)** | **20** | 919.6 (17/24) | **201.7** (**4.56×**) | 534.0 | **38.9** | **2.65×** |

### 100M 50%-labelled HBase 2.6.6 Spark 4.2.1 HFile bulk build & queries (`hb100m_`)

Loaded `13,357,823` entities (`99,979,596` statements, `690,113,054` cells, `--labels A,B,C --labelled-fraction 0.5 --text-index --geo-index --entity-index --entity-shards 16 --file-compression gz --hold-compactions`) across 4 Orange Pi nodes (8 HBase 2.6.6 RS + 4 Spark 4.2.1 workers × 2 cores / 2.5 GiB):

- **Prepare:** `272 s` (32 regions on `spo`/`po`/`osp`/`eval`/`text`, 16 on `geo`/`entity`, `gz` compression, O33 compactions held).
- **Spark Write phase:** **`21m 29s`** (plan `7.9 s`, Stage 0 map `8m 21s` across 256 tasks, Stage 1 sort + HFile write `13m 00s` across 550 tasks → `543` gzip HFiles, `0` task failures/retries, `77.6k` statements/s across 8 cores).
- **HBase Import phase (`BulkLoadHFiles`):** **`~10m 05s`** across all 9 data tables (note: raising `hbase.rpc.timeout=600000;hbase.client.operation.timeout=600000` is essential for multi-GB `file://`/CephFS bulk loads so HBase does not hit 60 s RPC retries mid-copy).
- **Verification (`LoaderMain verify --sample 1000`):**
  - `--auths A,B,C`: **`1,000` entities (`7,385` visible statements): `0` missing, `0` unexpected, `0` counter mismatches** (`26 s`).
  - `--auths A`: **`1,000` entities (`5,472` visible statements): `0` missing, `0` unexpected, `0` counter mismatches** (`14 s`).
- **Compacted disk footprint (all 10 tables, 50% cell-visibility labels):** **`15.07 GiB` (`161.8 B/triple`)** — `spo` `3.0G`, `po` `2.3G`, `osp` `2.5G`, `eval` `469M`, `text` `4.6G`, `geo` `101M`, `entity` `2.3G`, `textcount` `49M`, `graphs` `8K`, `ns` `6.5K`.
- **100M HTTP SPARQL queries (`tripatha.sparql` against 8-RS HBase 2.6.6):**
  - Single-client (`auths=A,B,C`): `lookup` **`26.6 ms`** (cold 18 anchors: **`30.0 ms`**), `lookup-2hop` **`62.9 ms`** (cold: **`49.2 ms`**), `approx-class` **`19.1 ms`**, `range-number` **`28.5 ms`**, `class-2` **`24.3 ms`**, `class-3` **`40.4 ms`**, `class-attrs` **`57.2 ms`**, `class-3-count` **`48.0 ms`**, `star-optional` **`64.5 ms`**, `chain-limit` **`67.1 ms`**, `geo-box` **`61.5 ms`**, `text-limit` **`159.8 ms`**, `type-limit` (100 rows) **`348.9 ms`**. Subset visibility (`auths=A`) enforced cleanly in `18.6–30.1 ms`.
  - **16-client HTTP concurrency** (15 s mixed lookup + 2-hop, alternating `auths=A,B,C` & `A`): **`3,380` queries = `224.7 req/s`**, **`0` errors**, `p50 = 62.3 ms`, `p95 = 161.8 ms`, `p99 = 220.3 ms`.

### Live 4-RS Apache HBase 3.0.0 server-side coprocessor validation (`hb30_`, 10M triples)

Paused Stackable HBase 2.6.6 and deployed a live 1-master + 4-RS Apache HBase 3.0.0 cluster on Java 25 (`eclipse-temurin:25-jre`, `VisibilityController` enabled, `hbase.security.authorization=true`, `tripatha.hbase.coprocessor-1.1.3-SNAPSHOT.jar` in `lib/`). Built, compacted (`110 s`), and verified (`500` entities / `3,701` statements: `0` missing, `0` unexpected, `0` counter mismatches) a 10M store `hb30_` (`9,998,249` statements, 16 entity shards), confirming native loading of `IntersectionEndpoint` (O23), `RangeCountEndpoint` (O26), and `CounterObserver` on every region. Measured back-to-back over HTTP SPARQL with endpoints **ON** (default) vs **OFF** (`--tripatha.entity-index-servers=false --tripatha.join-count-unused=false`):

| Query | Feature | Rows / Value | Endpoints OFF (ms) | Endpoints ON (ms) | Speedup |
|---|---|---:|---:|---:|---:|
| `class-2` | O23 `IntersectionEndpoint` | 21 | 249.3 | **58.3** | **4.28×** |
| `class-3` | O23 `IntersectionEndpoint` | 21 | 207.6 | **60.0** | **3.46×** |
| `class-attrs` | O23 `IntersectionEndpoint` | 23 | 171.9 | **142.0** | **1.21×** |
| `class-large` | O23 `IntersectionEndpoint` | 14,379 | 486.7 | **122.8** | **3.96×** |
| `class-count` | O23 `IntersectionEndpoint` | 14,379 | 428.9 | **98.2** | **4.37×** |
| `class-3-count` | O23 `IntersectionEndpoint` | 21 | 149.5 | **55.1** | **2.71×** |
| `count-sensor` | O23 / O26 server count | 53,431 | 133.3 | **62.2** | **2.14×** |
| `chain-unused` | O26 `RangeCountEndpoint` | 260 | 317.2 | **265.3** | **1.20×** |
| `star-unused` | O26 `RangeCountEndpoint` | 231 | **153.1** | 194.5 | 0.79× |

- 100% exact row and count parity across every query; live SSE traces confirmed `op:"Count"` on `hb30_spo` (`RangeCountEndpoint`) and server-side shard intersection/count on `hb30_entity` (`IntersectionEndpoint`), with zero RegionServer errors or warnings. HBase 3.0.0 and all temporary files were torn down and Stackable HBase 2.6.6 restored afterward.

## Phase 8.22 BSBM BI hotspots (O44), multi-client concurrency, RDF 1.2 benchmark, and live HBase Spark build

**19 December 2026 · Client `1.1.2-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB) and 8-RS HBase 2.6.6 + 4-worker Spark 4.2.1 cluster (`hbspark_`, 10M triples)**

**Four tracks landed for `v1.1.2`: (1) O44 planner fixes (`stats.pushEmptyRdfTypeDown=false` default + `ExistsJoinOptimizer`) eliminated BSBM BI `B01` and `B07` timeouts, lifting Tripatha ahead of Oxigraph overall on BSBM BI (`919.6` vs `991.0 ms`, `1.08×`) with the lowest RSS of all three engines (`312 MB`); (2) added `compare-concurrent.sh` (`ConcurrentCompareBench`) showing Tripatha sustaining `244.7 req/s` with `0` errors under 32 concurrent HTTP clients (`3.1×` QLever, while Oxigraph returned `240,942` HTTP 500s on macOS); (3) added `compare-rdf12.sh` (`Rdf12Gen`) and runtime-bound `TripleTermRangeSource` prefix narrowing (O44), cutting 2-hop provenance `R05` from `8,399 ms` to `0.5 ms` (**33,176× faster** than Oxigraph's `15.0 s`) and reaching **`0.6 ms` vs `160.1 ms` (271.7× faster)** across all 40 RDF 1.2 queries; and (4) validated distributed `tripatha.spark --backend hbase` on the live 8-RS HBase cluster (`6m 04s` for 10M triples, `149.8 B/triple`, `0` verification mismatches) while catching and fixing a Spark child-classloader `IllegalAccessError` in HBase HFile metrics (`NoOpHBaseMetricsFactory`).**

### BSBM BI after O44 fixes (`compare-20261219-145813.md`, 1 warm-up + 3 timed runs, 30 s cap, 17/24 comparable)

Changing `conf.stats.rdftype.down` (`stats.pushEmptyRdfTypeDown`) to `false` lets `?s rdf:type ?t` use its real `eval` predicate counter instead of `Double.MAX_VALUE` (eliminating the 877,500-row Cartesian product on `B01`), and `ExistsJoinOptimizer` propagates outer `Filter` assured bindings into `EXISTS`/`NOT EXISTS` subqueries via a `LeftJoin` wrapper around `QueryJoinOptimizer` (eliminating the `1.425M`-row `bsbm:offer` scan per product on `B07`). Re-measured on the rebuilt PGO native executable (`312 MB` post-run RSS vs QLever `414 MB`, Oxigraph `478 MB`):

| Template | Comparable | Tripatha before (ms) | Tripatha after (ms) | QLever v0.7.0 (ms) | Oxigraph 0.5.14 (ms) | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `B01` (top product types by country reviews) | 3/3 (was 1/3) | 14,612 / timeout | **2,201.6** | **15.4** | 1,771.2 | 0.80× |
| `B02` (products sharing most features) | 3/3 | 5,925.3 | **5,800.8** | **91.8** | 13,774.6 | **2.37×** |
| `B03` (month-over-month review ratio) | 3/3 | 2,143.4 | **2,066.2** | **6.4** | 2,312.9 | **1.12×** |
| `B04` (feature price-premium ratio, `NOT EXISTS`) | 2/3 | 581.3 | **503.2** | **220.2** | 621.6 | **1.24×** |
| `B06` (reviewers >1.5× avg, 4-way `UNION`) | 3/3 | 14.9 | 15.4 | 13.5 | **7.7** | 0.50× |
| `B07` (unreviewed products with offers, `NOT EXISTS`) | 2/3* | timeout (>30 s) | **398.6** (`145–1,073`) | **18.1** | timeout (>30 s) | **>30×** |
| `B08` (vendor cheap/expensive offer ratio) | 3/3 | 1,852.4 | **2,424.0** | **354.2** | 3,019.2 | **1.25×** |
| **Geo-mean p50 (17 comparable, all 3 engines)** | **17** | 901.8 (15/24) | **919.6** | **42.0 (0.05×)** | 991.0 (**1.08×**) | **1.08×** |

- `B01-01/02/03` all completed cleanly (`1,309.5 / 2,900.0 / 2,809.8 ms`, with `B01-02` and `B01-03` beating Oxigraph's `2,917.5 / 2,816.0 ms`).
- `*B07` is excluded from the 3-engine geo-mean because Oxigraph timed out (`>30 s`) on all 3 instances; Tripatha dropped from `>30 s` timeout to `1,072.6 / 405.7 / 145.5 ms` (`398.6 ms` geo-mean, up to >200× faster).

### Multi-client HTTP concurrency & peak RSS (`compare-concurrent.sh`, 10.1M BSBM Explore)

Measured with `ConcurrentCompareBench` (`tripatha.loader/target/compare/bsbm-28500/reports-concurrent/20261219-145914/`) over the 55 comparable BSBM Explore queries, 3 s warm-up + 12 s timed per concurrency level, one engine at a time (QLever configured with `-j 32 -c 0B -k 0`):

| Clients | Engine | Requests | Errors | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Peak RSS (MB) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| **1** | **Tripatha (RocksDB native, PGO)** | 1,211 | 0 | **100.9** | 1.0 | **69.3** | **73.4** | 1,679 |
| 1 | Oxigraph 0.5.14 | 694 | 0 | 57.8 | **0.9** | 126.3 | 131.3 | 153 |
| 1 | QLever v0.7.0 | 571 | 0 | 47.6 | 9.6 | 75.1 | 82.1 | **150** |
| **8** | **Tripatha (RocksDB native, PGO)** | 3,243 | 0 | 270.3 | **1.5** | 213.9 | 240.6 | 2,036 |
| 8 | Oxigraph 0.5.14 | 3,434 | 0 | **286.2** | **1.5** | **206.1** | **215.9** | 636 |
| 8 | QLever v0.7.0 | 1,235 | 0 | 102.9 | 31.1 | 419.4 | 458.0 | **473** |
| **32** | **Tripatha (RocksDB native, PGO)** | 2,936 | **0** | **244.7** | **19.5** | **759.7** | **1,007.5** | **1,807** |
| 32 | QLever v0.7.0 | 940 | **0** | 78.3 | 126.8 | 2,090.1 | 2,269.8 | 2,073 |
| 32 | Oxigraph 0.5.14 | 1,024 | **240,942** | 85.3* | 3.5* | 317.1* | 688.9* | 759 |

- `*` Under 32 concurrent HTTP clients on macOS, `oxigraph serve-read-only` emitted `240,942` HTTP 500 responses (`Internal server error: Resource temporarily unavailable (os error 35)`). Tripatha sustained **244.7 req/s with 0 errors** (**3.12×** QLever's `78.3 req/s` with lower peak RSS: `1,807` vs `2,073 MB`).

### RDF 1.2 / SPARQL 1.2 provenance benchmark (`compare-rdf12.sh`, 3.9M triples, 40/40 parity)

Generated with `Rdf12Gen` (`150,000` entities, `3,900,000` statements, `900,000` reified `<<( s p o )>>` claims, directional language strings `@ar--rtl` / `@en--ltr`, 8 templates × 5 instances; raw report `tripatha.loader/target/compare/rdf12-150000/reports/compare-20261219-160944.md`). Added runtime-bound triple-term prefix narrowing in `TripleTermRangeSource` (`refFor`, `prefixForValues`) + `RyaEvaluationStrategy` and subject-anchored triple-term cardinality estimation (`min(plain, max(10, cbrt(plain)))`) in `RdfCloudTripleStoreEvaluationStatistics`, verified by `TripleTermIT#runtimeBoundTripleTermSubjectNarrowsSecondHopScan`. QLever v0.7.0 does not support RDF 1.2 triple terms.

- **Load & footprint:** Tripatha loaded in `27 s` (**`0.32 GB` on disk**, `1,608 MB` RSS); Oxigraph 0.5.14 loaded in `6 s` (`0.59 GB` on disk, `124 MB` RSS).

| Template | Queries | Rows/q | Tripatha (ms) | Oxigraph 0.5.14 (ms) | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|
| `R01` (claims reifying `<<( :e ?p ?o )>>` + confidence) | 5 | 6 | **0.6** | 2,454.8 | **4,371×** |
| `R02` (claims reifying `<<( :e :cites ?o )>>` + source) | 5 | 5 | **0.5** | 2,457.9 | **4,766×** |
| `R03` (constant `<<( :e :cites :t )>>` point lookup) | 5 | 1 | 0.5 | **0.3** | 0.75× |
| `R04` (provenance source → triple-term unpack, `LIMIT 100`) | 5 | 100 | 1.6 | **1.5** | 0.93× |
| `R05` (2-hop `<<( :e :cites ?t )>>` → `<<( ?t ?p ?o )>>`; was `8,399 ms`) | 5 | 5 | **0.5** | 15,002.9 | **33,176×** |
| `R06` (filtered `<<( :e :cites ?o )>>` + `?conf >= 0.8`) | 5 | 1–3 | **0.4** | 2,507.7 | **6,160×** |
| `R07` (directional language string `LANGDIR(?title) = "rtl"`) | 5 | 0–300 | **1.1** | 1.4 | **1.24×** |
| `R08` (`COUNT(*)` + `AVG(?conf)` over `<<( :e ?p ?o )>>`) | 5 | 1 | **0.3** | 2,634.2 | **8,052×** |
| **Geo-mean p50 (40/40 exact parity)** | **40** | | **0.6** | **160.1** | **271.7×** |

### Live 8-RS HBase Spark 4.2.1 HFile bulk build (`hbspark_`, 10M triples)

Deployed a 4-worker Spark 4.2.1 standalone cluster (1 worker/node, `2` cores & `2.5 GiB` executor heap each, running as `uid=1000` to match HBase's `stackable` CephFS owner) alongside the 8 HBase 2.6.6 RegionServers:

- **Real-cluster classloader bug caught & fixed:** Under `spark-submit`, Spark loads `tripatha.spark-job.jar` in a child `MutableURLClassLoader` while Hadoop's package-private `org.apache.hadoop.metrics2.lib.MetricsInfoImpl` lives in Spark's parent classloader. On the first HFile block write, `hbase-hadoop2-compat`'s `org.apache.hadoop.metrics2.lib.DynamicMetricsRegistry` threw `IllegalAccessError`, and `Tasks.write`'s `finally { file[0].close(); }` re-entered `MetricsIO.getInstance()`, masking it with `MetricsException: Metrics source RegionServer,sub=IO already exists!`. Fixed by registering `NoOpHBaseMetricsFactory` via `IncludeResourceTransformer` only in the shaded job jar (`tripatha.spark/pom.xml`, `NoOpHBaseMetricsFactoryTest`) and preserving primary exceptions via `addSuppressed` in `Tasks.write`.
- **End-to-end 10M build (`hbspark_`, `9,998,249` statements + text, geo, entity indexes + `gz` HFiles):**
  - `prepare` (atomic pre-splits + `gz` compression + `1,834` reference statements): `190 s`.
  - **Spark Write phase:** **`2m 51s`** (plan `7.9 s`, Stage 0 map `82.6 s` across 32 tasks, Stage 1 sort + HFile write `79.8 s` across 194 partitions → `193` HFiles, `66,685,305` cells).
  - **HBase Import phase (`BulkLoadHFiles`):** **`3m 02s`** (`193` HFiles natively bulk-loaded across 8 RS).
  - **Total Spark HBase build:** **`6m 04s` (`364 s`)** — **2.2× faster** than single-node `HBaseBulkImport` (`13m 20s`) and **4.4× faster** than 16-thread online load (`26m 38s`).
- **Verification & disk footprint:** `LoaderMain verify --sample 1000` (`7,429` visible statements) passed with **0 missing, 0 unexpected, 0 counter mismatches**. Total disk across all 10 tables was **`1,428.6 MB` (`149.8 B/triple`)**: `spo` `279 MB`, `po` `216 MB`, `osp` `231 MB`, `entity` `231 MB`, `text` `425 MB`, `eval` `34 MB`, `geo` `8.7 MB`, `textcount` `6.2 MB`, `graphs` `6 KB`, `ns` `1 KB`. All `hbspark_*` tables, CephFS scratch directories, and Spark pods were dropped afterward, leaving only `tripatha_labels`.

## Phase 8.21 BSBM 10M Explore + BI comparison and stale `UNION` `Filter` scope cleanup

**19 December 2026 · Client `1.1.2-SNAPSHOT` / `1.2.0-SNAPSHOT` (Oracle GraalVM 25 PGO native executable, RocksDB) · BSBM v0.2 (`-pc 28500`, `10,102,032` statements, seed `808080`) vs QLever v0.7.0 and Oxigraph 0.5.14**

**Added [compare-bsbm.sh](tripatha.loader/compare-bsbm.sh) (plus `CONSTRUCT`/`DESCRIBE` N-Triples support and per-template summaries in `CompareBench`) to compare Tripatha's single-node RocksDB native binary against QLever v0.7.0 and Oxigraph 0.5.14 on the Berlin SPARQL Benchmark (BSBM v0.2), exercising range `FILTER`s, deep `OPTIONAL`s, `UNION`, `ORDER BY`/`LIMIT`, `CONSTRUCT`, and `GROUP BY` BI analytics. Profiling BSBM Explore `E04` uncovered and fixed a stale `Filter.variableScopeChange` flag left by RDF4J's `FilterOptimizer` inside `UNION` arms (`LeftDeepJoinOptimizer.ScopeCleaner`), cutting `E04` **30.4× (`27.4 → 0.9 ms`, `44,307 → 35` cells)** and making Tripatha #1 overall on BSBM Explore (`1.5 ms` vs Oxigraph `1.6 ms` and QLever `13.4 ms`, **8.97× faster than QLever**).**

### Load & storage footprint (10,102,032 BSBM statements)

| Engine | Load / index time | Disk footprint | Explore post-run RSS | BI post-run RSS |
|---|---:|---:|---:|---:|
| **Tripatha (RocksDB native, PGO)** | 125 s (`122.6k` stmts/s + compact) | 3.44 GB (spo/po/osp + entity + eval + histograms) | 1,658 MB | **334 MB** |
| **QLever v0.7.0** | 8 s | 0.39 GB | 189 MB | 414 MB |
| **Oxigraph 0.5.14** | 13 s | 1.75 GB | 155 MB | 478 MB |

### BSBM Explore (`compare-20261219-140630.md`, 3 warm-up + 10 timed runs, 55/60 comparable)

| Template | Queries | Tripatha (ms) | QLever v0.7.0 (ms) | Oxigraph 0.5.14 (ms) | QLever / Tripatha | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `E01` (star + range `FILTER` + `ORDER BY LIMIT 10`) | 5 | **0.8** | 5.9 | **0.8** | 7.65× | 1.06× |
| `E02` (15-triple star + 3 `OPTIONAL`) | 5 | 1.0 | 8.9 | **0.7** | 8.69× | 0.72× |
| `E03` (2 range `FILTER`s + `OPTIONAL !BOUND`) | 5 | **0.8** | 7.5 | 1.5 | 9.45× | 1.91× |
| `E04` (`UNION` of two E01-like stars; `27.4 → 0.9 ms`) | 5 | **0.9** | 15.1 | 1.2 | 16.10× | 1.28× |
| `E05` (similarity join + 2 arithmetic filters) | 5 | 23.6 | **10.1** | 37.2 | 0.43× | 1.58× |
| `E06` (`REGEX` over 28,500 product labels) | 5 | 67.0 | **31.3** | 134.8 | 0.47× | 2.01× |
| `E07` (nested `OPTIONAL`s + date `FILTER`) | 5 | 1.1 | 49.0 | **0.8** | 45.08× | 0.74× |
| `E08` (4 `OPTIONAL`s + `langMatches` + `LIMIT 20`) | 5 | **0.6** | 19.4 | **0.6** | 31.83× | 0.91× |
| `E10` (`deliveryDays` + date `FILTER` + `ORDER BY`) | 5 | 1.0 | 83.7 | **0.7** | 87.89× | 0.70× |
| `E11` (unbound predicate `UNION`) | 5 | **0.3** | 2.7 | 0.4 | 8.44× | 1.19× |
| `E12` (`CONSTRUCT` product export) | 5 | 0.5 | 6.5 | **0.3** | 14.01× | 0.75× |
| **Geo-mean p50 (55 comparable)** | **55** | **1.5** | **13.4 (8.97×)** | **1.6 (1.09×)** | | |

- `E09` (`DESCRIBE`) is excluded from the geo-mean because RDF4J returns symmetric CBD (`16–43` triples) while QLever and Oxigraph return outgoing-only CBD (`6` triples); latencies were Tripatha `0.5 ms`, Oxigraph `0.3 ms`, QLever `2.6 ms`.
- Before `LeftDeepJoinOptimizer.ScopeCleaner` (`compare-20261219-132300.md`), `E04` took `27.4 ms` (`44,307` cells scanned via `HashJoinIteration` due to stale `Filter.variableScopeChange=true` copied from the `UNION` arm), giving `1.8 ms` overall. Clearing the stale scope flag for self-contained `Filter(StatementPattern)` nodes dropped `E04` to **`0.9 ms`** (`35` cells) and overall Explore to **`1.5 ms`**.

### BSBM Business Intelligence (`compare-20261219-135652.md`, 1 warm-up + 3 timed runs, 30 s cap, 15/24 comparable)

| Template | Comparable | Tripatha (ms) | QLever v0.7.0 (ms) | Oxigraph 0.5.14 (ms) | QLever / Tripatha | Oxigraph / Tripatha |
|---|---:|---:|---:|---:|---:|---:|
| `B01` (top product types by country reviews) | 1/3 | 14,612.0 | **11.6** | 676.3 | 0.00× | 0.05× |
| `B02` (products sharing most features) | 3/3 | 5,925.3 | **91.8** | 13,774.6 | 0.02× | **2.32×** |
| `B03` (month-over-month review ratio) | 3/3 | 2,143.4 | **6.4** | 2,312.9 | 0.00× | **1.08×** |
| `B04` (feature price-premium ratio, `NOT EXISTS`) | 2/3 | 581.3 | **220.2** | 621.6 | 0.38× | **1.07×** |
| `B06` (reviewers >1.5× avg, 4-way `UNION`) | 3/3 | 14.9 | 13.5 | **7.7** | 0.91× | 0.51× |
| `B08` (vendor cheap/expensive offer ratio) | 3/3 | 1,852.4 | **354.2** | 3,019.2 | 0.19× | **1.63×** |
| **Geo-mean p50 (15 comparable)** | **15** | **901.8** | **47.2 (0.05×)** | **860.1 (0.95×)** | | |

- QLever's columnar, vectorized engine dominates full-graph BI aggregations (`47.2 ms`). Between the two RocksDB stores, Tripatha and Oxigraph are closely matched (`901.8` vs `860.1 ms`), with Tripatha ahead on `B02` (**2.32×**), `B08` (**1.63×**), `B03` (**1.08×**), and `B04` (**1.07×**) while using less resident memory (`334` vs `478 MB`). `B07` timed out at 30 s on both Tripatha and Oxigraph (`17–19 ms` on QLever), `B04-03` timed out on all three, and `B05` differed on RDF4J's `HashJoinIteration` handling of unbound `GROUP BY ?country`.

## Phase 8.20 Atomic table pre-splitting on HBase/Accumulo, Accumulo `SummingCombiner` creation fix, and broad text/geo search optimizations (O43)

**19 December 2026 · Client `1.1.1-SNAPSHOT` / `1.2.0-SNAPSHOT` · 8-RS HBase 2.6.6 cluster (`hbfast_` & `hbo43_`, 10M / 176 regions) and 10M local RocksDB (`JoinBench`)**

**Four engineering tracks landed toward `v1.1.1` / `1.2.0`: (1) attaching `SummingCombiner` atomically at Accumulo table creation eliminated an intermittent `SparkBuildIT` multi-write counter race; (2) creating freshly prepared tables with their planned splits atomically (`TableAdmin.create(table, kind, splits)`) cut 10M HBase `prepare` time 2.8× (`315–333 s → 114 s`) with immediate uniform region distribution across all 8 region servers; (3) O43 broad full-text and geospatial search optimizations cut 10M RocksDB `text-and` 3.1× (`114.9 → 37.0 ms`) and `geo` 2.1× (`133.1 → 63.2 ms`), and on the live 8-RS HBase cluster cut 10M `geo` **5.8× (`3,085.5 → 535.7 ms`, 15.2× less query CPU)** and `text-and` **3.2× (`2,135.7 → 666.1 ms`, with 2.05× from sorted merge alone: `1,335.2 → 649.8 ms`)**; and (4) `tripatha.spark` now writes and bulk-loads HBase HFiles (`HBaseHFiles`, `--backend hbase`) with visibility tags and coprocessor counters (`SparkBuildHBaseIT`).**

### Atomic fast pre-splitting (`hbfast_`, 8-RS HBase 2.6.6)

- **Mechanism:** Added `TableAdmin.create(table, kind, splits)` using `Admin.createTable(desc, splitKeys)` on HBase and `NewTableConfiguration.withSplits(...)` on Accumulo, wired into `RyaStoreDAO.setInitialSplits(...)`, `IndexManager`, and `Prepare` (pre-planning splits before `dao.init()` on fresh non-RocksDB stores).
- **Live 8-RS HBase validation (`hbfast_`, 10M target, `--splits 31 --entity-shards 16`, 176 regions total):** `prepare` dropped from `315–333 s` (`hb10m_` / `hbl10m_` iterative `splitRegionAsync` rounds) to **`114 s`** (**2.8× faster**), landing immediately balanced at `4` regions/RS on 32-region tables (`spo`, `po`, `osp`, `eval`, `text`, `textcount`) and `2` shards/RS on `entity` across all 8 servers before dropping `hbfast_` cleanly.
- **HBase 3.0.0 cluster check:** Stackable's HBase operator (`26.11.0`) currently ships `2.6.6-stackable26.11.0` (not HBase 3.0.0 yet), so server-side protobuf endpoints (`IntersectionEndpoint` / `RangeCountEndpoint`) remain validated on `MiniHBaseCluster` 3.0.0.

### Broad text and geo search optimizations (O43, 10M RocksDB)

Raw outputs under `tripatha.loader/target/phase8/o43-before/` and `o43-after2/`:

| Query | Rows | Before p50 (ms) | After p50 (ms) | Delta | Query CPU before → after (ms) |
|---|---:|---:|---:|---:|---:|
| `text` | 78 | 2.3 | **2.1** | **−10 %** | 2.3 → 2.1 |
| `text-and` | 7,028 | 114.9 | **37.0** | **−68 % (3.1×)** | 112.5 → **12.9** (−89 %) |
| `geo` | 13,432 | 133.1 | **63.2** | **−53 % (2.1×)** | 131.9 → **14.4** (−89 %) |

- **Where the gains came from:** (1) `TextAnalyzer` ASCII fast path + `cp < 0x3000` script-lookup guard and allocation-free `TextQuery` ASCII matcher (previously 77% of `text-and` CPU); (2) `PreparedGeoFunction` preparing constant WKT geometries once per query with JTS `PreparedGeometryFactory` + fast `POINT(lon lat)` parsing (previously ~50% of `geo` CPU); (3) `IndexSearcher` sorted merge intersection (`mergeSorted`) for comparable `AND` words within `query.join.mergeratio` (`14,447 → 7,035` ranges with zero point probes at Accumulo's `lookupCost=35` and HBase's `lookupCost=20`), plus subject-sorted `spo` resolution in growing batches (`256 → 16,384`) parallelized across `query.join.lookupthreads` with reused `SHA-256` digests and async prefetch-ahead.

### Broad text and geo search (O43) on live 8-RS HBase 2.6.6 (`hbo43_`, 10M triples)

Built 10M unlabelled `hbo43_` with atomic pre-split + `--file-compression gz` + O10 `HBaseBulkImport` in `8m 22s` (sort `4m 43s`, merge `2m 01s` for 192 HFiles / `66.69M` cells, import `1m 32s`; `verify --sample 1000` passed with `0` missing, `0` unexpected, `0` counter mismatches). Raw outputs under `tripatha.loader/target/phase8/hbase-o43/`:

| Query | Rows | Baseline / Variant | O43 `default` p50 (ms) | Speedup | Query CPU (ms) | Ranges |
|---|---:|---|---:|---:|---:|---:|
| `text` | 78 | `82.8 ms` (Phase 8.19) / `87.5 ms` (`single`) | **72.0** | **1.15×** (−13 %) | 3.9 | 80 |
| `text-and` | 7,028 | `2,135.7 ms` (`single`) / `1,335.2 ms` (`probe4t`) | **649.8–666.1** | **3.21×** vs `single` / **2.05×** vs `probe4t` | **12.6–13.4** | **7,035** (vs 14,447) |
| `geo` | 13,432 | `3,085.5 ms` (Phase 8.19) / `1,291.4 ms` (`single`) | **535.7** | **5.76×** vs Phase 8.19 / **2.41×** vs `single` | **15.3** (vs 232.4) | 14,814 |

### Spark HBase HFile output (`tripatha.spark` + `tripatha.hbase.bulk`)

- Added `HBaseHFiles` (`tableProperties`, `labelOrdinals`, executor-side `open`) and wired `--backend hbase` into `SparkBuild`, `Tasks`, and `Smoke`, capturing column-family settings and visibility-label ordinals once on the driver so executors write tagged HFiles without connecting to HBase.
- Verified with `SparkBuildHBaseIT` on `MiniHBaseCluster` (`smoke`, `generate` matching `LoaderMain build` cell-for-cell across all 9 tables and 3 visibility levels `A,B`/`A`/`NONE`, `files` `.nq` with `--visibility`, `--distinct`, `--append`, and increment-mode counter refusal) plus `SparkBuildIT` smoke on Accumulo, and added `tripatha.spark` to CI's HBase job.

### PGO native executable and WatDiv SF100 re-check (`tripatha.standalone`, RocksDB)

- Rebuilt `tripatha.standalone/target/tripatha` on Oracle GraalVM 25 with PGO (`build-optimized.sh`, trained on the 1M join benchmark) at commit `ee5e7f3`; all `53/53` `smoke-test.sh` checks passed (including `text`, `geo` with `PreparedGeoFunction`, inference, RDF 1.2, auths, trace, and UI assets).
- WatDiv v0.6 SF100 (`10,890,631` statements, `100/100` comparable queries, 3 warm-up + 10 timed HTTP runs, raw report `tripatha.loader/target/compare/compare-20261219-120725.md`): **Tripatha `2.9 ms`** geometric-mean p50 vs **QLever v0.7.0 `9.6 ms` (3.28×)** and **Oxigraph 0.5.14 `4.3 ms` (1.45×)** — by shape: Linear **`2.2`** vs `3.9` / `2.3`, Star **`1.4`** vs `6.0` / `2.0`, Snowflake `1.9` vs `15.5` / **`1.4`**, Complex **`57.6`** vs `58.2` / `397.7` ms (disk footprint `0.99 GB` with entity index + counters vs QLever `0.28 GB` / Oxigraph `1.22 GB`).

## Phase 8.19 HBase 2.6.6 10M validation, `HBaseBulkImport` (O10), `VisibilityController` overhead, O5 live `rebuild`, and writer/region-spread fixes

**19 December 2026 · Client `580571d` + HBase fixes · 10M unlabelled (`hb10m_`) and 10M 50%-labelled (`hbl10m_`, `--labels A,B,C --labelled-fraction 0.5`) · Eight HBase 2.6.6 region servers (2/node, 2.5 GiB limit, CephFS, `VisibilityController` + Java 11 `CounterObserver`) + k3s driver pod**

**Scaling HBase validation to 10M triples uncovered and fixed two more real-cluster issues — `HBaseCellWriter` allocating the full `maxMemoryBytes` buffer per table (OOMing a 6 GiB JVM at 16 threads) and `HBaseStore.addSplits` leaving all newly split regions hot-spotted on a single server until HBase's balancer wakes up (which lifted 16-client HTTP throughput 3.6× from `6.0 → 21.5 req/s` and cut `class-value-wide` 8.9× from `28.9 → 3.25 s`) — then validated 10M lossless online ingest (`hb10m_`), 10M native `HBaseBulkImport` (O10, 2× faster than online load with 0 missing / 0 counter mismatches), `VisibilityController` label filtering (100% row-count parity with Accumulo Phase 8.16 and `28.3 req/s` under partial access `A`), and zero-error O5 live `rebuild` under 8 concurrent HTTP read clients (`2,421` requests, `0` errors).**

### Production fixes uncovered at 10M on real HBase

1. **Per-table write-buffer budgeting in `HBaseCellWriter`:** `HBaseCellWriter` opens one `BufferedMutator` per table (up to ~10 tables with all indexes enabled) and previously passed the full `WriterOptions.maxMemoryBytes()` (`32 MiB`) to every mutator (`16 × 10 × 32 MiB = 5.1 GiB` raw before Java/RPC overhead, OOMing a 6 GiB loader JVM after 69 s). Divided `writeBufferSize` by `PER_TABLE_BUFFER_DIVISOR = 8` (`HBaseCellWriter.perTableWriteBufferSize`, covered by `HBaseCellWriterTest`), matching Accumulo's and RocksDB's shared per-writer memory budget. The subsequent 16-thread 10M online load (`hb10m_`, `--durability flush`) completed `9,998,249` triples in `26m 38s` (`6,254` triples/s) with zero JVM OOMs and `verify --sample 1000` passed with **0 missing, 0 unexpected** (1 doubled counter `12` vs `6` from a retried `CounterObserver` batch during a region-server restart).
2. **Immediate region spreading in `HBaseStore.addSplits` (`spreadRegions` / `planRegionMoves`):** HBase keeps daughter regions on their parent's server after `splitRegionAsync`, leaving 100% of a freshly prepared table's 32 regions on a single region server until HBase's periodic balancer runs (which can wait minutes or be paused indefinitely by an unrelated Region-In-Transition). Adding `spreadRegions` at the end of `HBaseStore.addSplits` (unit-tested in `HBaseRegionSpreadTest`) immediately balanced every table across all 8 region servers (`4` regions/RS on 32-region tables, `2`/RS on 16-region tables), jumping `hbl10m_` (`A,B,C`) from `5.9 → 16.9 req/s` (**2.9×**) at 8 clients, `6.0 → 21.5 req/s` (**3.6×**, p95 `5,786 → 1,441 ms`) at 16 clients, and `class-value-wide` from `28,886 → 3,248 ms` (**8.9×**).

### 10M `JoinBench`, M3 selective, `ScanRates`, and O10 `HBaseBulkImport`

Raw outputs under `tripatha.loader/target/phase8/hbase-phase819/`:

- **10M `JoinBench` on `hb10m_` (defaults `lookupThreads=4, prefetchAhead=true, lookupCost=20`):**
  - **O22 merge (`default` vs `mr0`):** `class-2` **113.2 vs 304.3 ms (2.7×)**, `class-3` **250.3 vs 360.4 ms (1.4×)**, `class-attrs` **247.0 vs 370.4 ms (1.5×)**, `class-3-count` **199.6 vs 278.4 ms (1.4×)**; `lookup` `10.9 ms`, `star-optional` `333.4 ms`, `star-unused` `316.2 ms`, `text` `82.8 ms`, `geo` `3,085.5 ms`.
  - **O36 histograms (`default` vs `nohist`):** `class-value` `2,372` vs `2,992` cells (**−21%**), `class-value-int` `4,176` vs `6,697` cells (**−38%**), `class-value-mid` `49,467` vs `71,138` cells (**−31%**), `class-value-wide` `353,047` vs `408,939` cells (**−14%**, **3,047.8 vs 3,723.9 ms, −18%**).
  - **O41 inferred stars (`estimates` suite):** `member` `2,532` rows in **46.7 ms** (`4` ranges); `member-country` `312` rows in **115.9 ms** (`41` ranges, `2.4 ms` query CPU).
  - **M3 selective (100 anchors among `1,335,783` entities):** cold p50 **`66.4–291.9 ms`** (`sel-email` `66.4`, `sel-star` `107.2`, `sel-unused` `111.4`, `sel-lookup` `123.6`, `sel-class` `125.3`, `sel-friends` `258.3`, `sel-email-employer` `289.2`, `sel-chain` `291.9 ms`); warm p50 **`49.4–279.2 ms`**.
  - **`ScanRates` on `hb10m_spo` (32 regions, 8 RS):** long scan **`211,958 cells/s`** (`28.8 MB/s`); 1,000 single lookups **`2.91 ms` p50** (`4.44` p90 / `8.28` p99); 1,000-lookup batch `465.8 ms` (1t) → `93.4 ms` (4t) → **`58.0 ms`** (16t, `116,577 cells/s`).
- **10M native `HBaseBulkImport` (O10 `loader build`, `hbl10m_`, 50%-labelled `A,B,C`, 4-core k3s driver pod on CephFS):**
  - **Sort:** `9,998,249` triples in **`5m 07s`** (`32,479` triples/s, 672 runs).
  - **Merge:** `192` HFiles, `71,456,297` cells (with HBase visibility tags from `tripatha_labels` ordinals and O10 singleton-counter pruning) in **`3m 12s`**.
  - **Import:** `192` HFiles natively bulk-loaded in **`4m 54s`**; total **`13m 20s`** (**2.0× faster** than 16-thread online load, zero RS restarts).
  - **Verify (`--sample 1000`):** `auths=A,B,C` (`7,429` statements) and `auths=A` (`5,528` statements) both passed with **0 missing, 0 unexpected, 0 counter mismatches**.
  - **Steady-state disk footprint (10M, all 3 indexes):** uncompressed default (`Compression.Algorithm.NONE`, `FAST_DIFF`): `hb10m_` **`4,998 MB`** (`eval` `762 MB`) vs `hbl10m_` **`5,887 MB`** (`eval` **`247 MB`**, **−67.6%** from O10 singleton pruning; statement+index tables `+33.2%` uncompressed for 50% visibility tags). Enabling O34 `--file-compression gz` and compacting `hbl10m_` cut total footprint from **`5,887 → 2,365 MB` (−59.8%)**, with statement tables `spo+po+osp` shrinking **4.3×** (`3,490 → 807 MB`) and `eval` shrinking **4.7×** (`247 → 53 MB`).

### Cell-level visibility label overhead on balanced HBase (`hb10m_` vs `hbl10m_`)

All 12 queries matched Accumulo Phase 8.16 row counts identically under both `A,B,C` and `A` (`lookup 8`, `star-optional 3,005/2,218`, `star-unused 3,495/2,588`, `chain 2,813/1,459`, `chain-unused 1,918/1,002`, `class-2 312/235`, `class-3 312/235`, `class-attrs 361/273`, `class-3-count 1/1`, `class-value 218/155`, `class-value-wide 51,116/37,462`, `text 78/57`). Concurrent HTTP mix (`lookup,star-optional,star-unused,chain,class-2,class-3,class-3-count`, `requests=120`, 0 errors, all tables balanced 4 regions/RS):

| Clients | `hb10m_` (unlabelled) QPS / p95 (ms) / RS CPU | `hbl10m_` (`A,B,C`) QPS / p95 (ms) / RS CPU | `hbl10m_` (`A`) QPS / p95 (ms) / RS CPU |
| ---: | --- | --- | --- |
| 1 | 3.0 / 765 / 124.4 s | 3.4 / 676 / 114.6 s | **4.3** / **480** / **85.4 s** (−25% CPU) |
| 8 | 15.2 / 1,015 / 85.4 s | 16.9 / 857 / 75.5 s | **20.7** / **652** / **62.1 s** (−18% CPU) |
| 16 | 17.6 / 1,837 / 85.8 s | **21.5** / **1,441** / **73.3 s** | **28.3** / **916** / **57.8 s** (−21% CPU) |

Full-access `VisibilityController` enforcement added zero throughput penalty (`hbl10m_` edged ahead of `hb10m_` thanks to bulk-built HFiles and −68% smaller `eval`), while partial access (`A`) filtered hidden cells server-side for **+22–32% higher QPS** and **−18–25% RS CPU** vs `A,B,C` — exceeding Accumulo Phase 8.16 (`16.2` / `22.9 req/s` at 16 clients) on the same 4-node hardware.

### Live concurrent reads, writes, and O5 batch index `rebuild` (`hb10m_`)

- **O5 `loader rebuild` (`--threads 4 --spill-memory-mb 512` in k3s driver pod on CephFS):**
  - `--text-predicates rdfs:label`: sorted `10,000,083` statements from `hb10m_spo` in **`29.0 s`** (**`344,842` statements/s**, 64 runs), merged `33` HFiles (`3,399,317` cells) in **`8.2 s`**, bulk-imported and finished (`0.1 s`, `[TEXT] READY`) in `2m 02s`.
  - Live `--text-predicates rdfs:label,rdfs:comment` (5.4× more postings, while 8 HTTP clients read concurrently): sorted `10,000,084` statements in **`94 s`** (`105,933` statements/s, 128 runs), merged `33` HFiles (`18,383,735` cells) in **`24.3 s`**, imported and finished (`0.2 s`, `[TEXT] READY`) in `3m 59s`.
- **Concurrent HTTP reads (8 clients, 7-query mix):**
  - **Idle baseline (`30.6 s`):** `455` requests, **0 errors**, `14.89 req/s`, p50 `534.5 ms`, p95 `1,085.0 ms`.
  - **During live O5 `rebuild` (`245.7 s`):** **`2,421` requests, 0 errors**, `9.86 req/s`, p50 `671.9 ms`, p95 `1,376.6 ms`.
- **Stale-definition write guard:** Pre-rebuild SPARQL `INSERT DATA` succeeded (`HTTP 204`); after `rebuild` redefined `hb10m_text`, `IndexManager`'s background state refresh detected the change and `IndexManager.checkCurrent()` safely rejected stale writes (`The [text] index(es) of hb10m_spo were redefined by another process: restart with the store's new index settings`). Both `hb10m_` and `hbl10m_` and the driver pod were deleted after measurement.

## Phase 8.18 HBase 2.6.6 cluster validation, `HBaseCellWriter` / `CounterObserver` fixes, and default tuning

**18 December 2026 · Client `6de7560` + HBase fixes · Eight HBase 2.6.6 region servers (2/node, 2.5 GiB limit, CephFS, `VisibilityController` + Java 11 `CounterObserver`)**

**Running Tripatha's HBase backend on an 8-region-server cluster uncovered and fixed two critical production issues — silent mutation loss in `HBaseCellWriter` from HBase's `BufferedMutator` periodic-flush timer race, and Java 11 / HBase 2.6 compatibility in `CounterObserver` — then validated O22/O23/O36/O41 and raised HBase's conservative defaults from `lookupThreads=1, prefetchAhead=false` to `lookupThreads=4, prefetchAhead=true` (−33% latency on multi-window queries; +34% HTTP QPS and −39% p99 at 8 clients).**

### Fixes uncovered on real HBase 2.6.6

1. **Silent mutation loss in `HBaseCellWriter`:** `BufferedMutatorParams.setWriteBufferPeriodicFlushTimeoutMs(...)` raced with explicit `flush()`/`close()` under backpressure, silently dropping writes after `load` reported success (`verify` caught 618/1,475 missing statements on an initial 10M run). Removed periodic timer flush and attached an explicit `BufferedMutator.ExceptionListener` that surfaces any async `RetriesExhaustedWithDetailsException` on the next `write()`/`flush()`/`close()` (`HBaseCellWriterTest`). Re-verified on `hb1m_` (`1,000,222` triples loaded in `1m 54s` at `8,722` triples/s with `--durability flush`): **`verify --sample 500` passed with 0 missing, 0 unexpected, 0 counter mismatches**, and `mr20` vs `mr0` returned 100% identical row counts.
2. **`CounterObserver` Java 11 & HBase 2.6/3.0 compatibility:** Compiled `tripatha.hbase.coprocessor` to `<maven.compiler.release>11</maven.compiler.release>` (Stackable HBase 2.6.6 runs OpenJDK 11) and replaced `PrivateCellUtil.getTags(ExtendedCell)` (HBase 3.0-only signature) with the zero-copy byte-array `KeyValue` constructor, working on both HBase 2.6 and 3.0 and removing 4 allocations per folded counter cell. *(Note: optional protobuf endpoints `IntersectionEndpoint`/`RangeCountEndpoint` target HBase 3.0's shaded protobuf 4.x; on HBase 2.6.6 with `hbase.coprocessor.abortonerror=false`, `HBaseStore` falls back cleanly to client-side intersection/counting while `CounterObserver` and `VisibilityController` run server-side.)*

### Default tuning (`lookupThreads` × `prefetchAhead`) and O22/O36/O41 validation

Raw outputs under `tripatha.loader/target/phase8/hbase-10m/` and `tripatha.loader/target/phase8/hbase-verified/`:

- **Multi-window `JoinBench` (`hb10m_`, 8 RS):** `t4pa` (`lookupThreads=4, prefetchAhead=true`) cut `star-optional` from `317.0 → 211.4 ms` (**−33%**), `class-value-mid` from `2,569.1 → 1,727.6 ms` (**−33%**, p90 `2,978 → 1,738 ms`, **−42%**), and `chain` from `221.9 → 200.9 ms` (**−9%**), matching `t8pa` with half the scan fan-out (`68` vs `110` scans).
- **Merge joins & O41 (`hb1m_`, verified lossless):** `mr20` (default) vs `mr0`: `class-2` **20.1 vs 97.3 ms (4.8× faster)**, `class-3` **49.4 vs 106.6 ms (2.2×)**, `class-attrs` **61.1 vs 106.3 ms (1.7×)**, `class-3-count` **52.0 vs 112.4 ms (2.2×)**; O41 inferred `member-country` ran in **41.3 ms** (`17` ranges).
- **O36 histograms (`hb10m_` / `hb1m_`):** `class-value-wide` cut cells `330,286 → 287,281` (−13%, `3,442 → 3,114 ms`), `class-value-mid` cut cells `41,303 → 26,616` (−36%), `class-value-int` cut cells `4,247 → 2,562` (−40%).
- **Concurrent HTTP (`hb1m_`, `adaptive-lookups=true`, `requests=120`, 0 errors):**

| Clients | `t1` (`lookupThreads=1, pa=false`) QPS / p95 / p99 | `t4pa` (`lookupThreads=4, pa=true`) QPS / p95 / p99 | Improvement |
| ---: | --- | --- | --- |
| 1 | 11.73 req/s · 228.1 / 281.9 ms | **12.09 req/s** · **219.6** / 302.8 ms | +3% QPS · −4% p95 |
| 8 | 43.44 req/s · 480.3 / 649.6 ms | **58.39 req/s** · **328.6 / 394.8 ms** | **+34% QPS · −32% p95 · −39% p99** |
| 16 | 65.39 req/s · 585.1 / 817.6 ms | 64.22 req/s · **536.6 / 599.4 ms** | −8% p95 · **−27% p99** |

Updated `HBaseStore` defaults to `lookupThreads=4, prefetchAhead=true` (keeping `lookupCost=20`). Both temporary stores (`hb10m_`, `hb1m_`) were dropped after measurement.

## Phase 8.17 Live concurrent reads, writes, and O5 batch index `rebuild` (`rw10m_`)

**18 December 2026 · Client `347a130` + iterator JAR `2056a5bdc50c` · 10M store (`rw10m_`, all 3 indexes) · Eight Accumulo 2.1.6 tablet servers + k3s driver pod**

**Rebuilding the full-text index (`rw10m_text`, redefining `--text-predicates` to `rdfs:label`) over 10,000,084 statements via O5 batch `loader rebuild` completed in 92.0 s (`190.7k` statements/s sort, `3.40M` cells merged and bulk-imported) while 8 concurrent HTTP read clients sustained 819 requests with zero errors and flat tail latency (`p95 2,166 ms` vs `2,048 ms` idle baseline). Simultaneously, `IndexManager`'s background state refresh detected the index redefinition on an endpoint still running the old definition and safely rejected stale-definition writes rather than corrupting the rebuilt index.**

### Measurements (`rw10m_`, 10M triples loaded at `16,920` triples/s in `9m 50s` + compacted)

Raw outputs under `tripatha.loader/target/phase8/phase9-1b/rw10m-rebuild/`:

- **O5 `loader rebuild` (`--threads 4 --spill-memory-mb 512`, redefining `--text-predicates rdfs:label`):**
  - **Sort:** `10,000,084` statements from `rw10m_spo` in **52.4 s** (**190,717 statements/s**, 64 runs).
  - **Merge:** 33 RFiles, `3,399,323` cells in **10.9 s** (split `rw10m_text` at 31 rows).
  - **Bulk import:** 33 files in **10.0 s**.
  - **Finish:** `0.6 s` (`[TEXT] READY`); total pod wall time **92.0 s**.
- **Concurrent HTTP reads (8 clients, `lookup,star-optional,star-unused,chain,class-2,class-3,class-3-count`):**
  - **Idle baseline (30.2 s):** `196` requests, **0 errors**, `6.49 req/s`, `p50 226.5 ms`, `p95 2,047.5 ms`.
  - **During live O5 `rebuild` (92.8 s):** `819` requests, **0 errors**, `8.82 req/s`, `p50 183.2 ms`, `p95 2,166.0 ms`.
- **Stale-definition write guard:** Live SPARQL `INSERT`/`DELETE` updates ran cleanly until `IndexManager`'s background state refresh observed the redefined index (`text/1;max=64;preds=rdfs:label`), at which point `IndexManager.checkCurrent()` safely rejected further writes from the old-definition endpoint with `The [text] index(es) of rw10m_spo were redefined by another process: restart with the store's new index settings`. `rw10m_` and the driver pod were deleted after measurement.

## Phase 8.16 Cell-level visibility label overhead on Accumulo (`u10m_` vs `l10m_`)

**18 December 2026 · Client `46c80f7` + iterator JAR `2056a5bdc50c` · 10M unlabelled (`u10m_`) vs 10M 50%-labelled (`l10m_`, `--labels A,B,C --labelled-fraction 0.5`) · Eight Accumulo 2.1.6 tablet servers**

**Enforcing cell-level visibility labels on 50% of all statements across all 10 tables (`spo`, `po`, `osp`, `eval`, `text`, `textcount`, `geo`, `entity`) added only +6.2% compacted disk footprint (`1,503 → 1,596 MB`) and +0.4–3.4% tablet-server CPU under full access (`auths=A,B,C`, 100% identical row counts and flat HTTP throughput), while partial access (`auths=A`) filtered hidden cells server-side for +46% higher HTTP throughput (`15.7 → 22.9 req/s` at 16 clients) and −26% tserver CPU.**

### Compacted footprint and per-query latency (2 warm-ups + 5 timed HTTP POSTs)

Raw outputs under `tripatha.loader/target/phase8/phase9-1b/visibility/`:

- **Disk footprint (10M triples, all 3 indexes):** `u10m_` **1,503 MB** (150.3 B/triple) vs `l10m_` **1,596 MB** (159.6 B/triple, **+6.2%**: `spo` 206→209, `po` 203→214, `osp` 219→230, `eval` 239→268, `text` 405→425, `textcount` 8→16, `geo` 8→9, `entity` 213→223 MB).

| Query | `u10m_` rows / p50 (ms) | `l10m_` (`A,B,C`) rows / p50 (ms) | Full-access delta | `l10m_` (`A`) rows / p50 (ms) |
| --- | --- | --- | ---: | --- |
| `lookup` | 8 / 10.0 | 8 / 10.5 | +5.0% | 8 / 10.7 |
| `star-optional` | 3,005 / 457.3 | 3,005 / 448.7 | −1.9% | 2,218 / 324.9 |
| `star-unused` (`RangeCountingIterator`) | 3,495 / 696.9 | 3,495 / 638.4 | −8.4% | 2,588 / 496.7 |
| `chain` | 2,813 / 769.1 | 2,813 / 785.7 | +2.2% | 1,459 / 652.1 |
| `chain-unused` | 1,918 / 715.6 | 1,918 / 693.2 | −3.1% | 1,002 / 586.0 |
| `class-2` (`EntityIntersectingIterator`) | 312 / 38.5 | 312 / 43.3 | +12.5% | 235 / 33.1 |
| `class-3` (`EntityIntersectingIterator`) | 312 / 64.2 | 312 / 72.9 | +13.6% | 235 / 70.1 |
| `class-attrs` | 361 / 232.8 | 361 / 226.8 | −2.6% | 273 / 205.9 |
| `class-3-count` | 1 / 70.2 | 1 / 72.3 | +3.0% | 1 / 73.7 |
| `class-value` (O36) | 218 / 339.0 | 218 / 397.8 | +17.3% | 155 / 360.9 |
| `class-value-wide` | 51,116 / 3,885.8 | 51,116 / 4,088.6 | +5.2% | 37,462 / 3,407.8 |
| `text` (`text:matches`) | 78 / 53.7 | 78 / 52.8 | −1.7% | 57 / 44.6 |

### Concurrent HTTP mix (`lookup,star-optional,star-unused,chain,class-2,class-3,class-3-count`, `requests=120`)

| Clients | `u10m_` QPS / p95 (ms) / tserver CPU | `l10m_` (`A,B,C`) QPS / p95 (ms) / tserver CPU | `l10m_` (`A`) QPS / p95 (ms) / tserver CPU |
| ---: | --- | --- | --- |
| 1 | 2.41 / 778 / 159.2 s | 2.41 / 785 / 159.8 s (+0.4% CPU) | **2.77** / 647 / **117.5 s** (−26% CPU) |
| 8 | 13.60 / 1,354 / 152.4 s | 13.22 / 1,399 / 153.9 s (+1.0% CPU) | **17.48** / 1,007 / **112.2 s** (−26% CPU) |
| 16 | 15.71 / 2,125 / 160.7 s | 16.22 / 2,287 / 166.1 s (+3.4% CPU) | **22.88** / 1,792 / **118.6 s** (−26% CPU) |

Both `u10m_` and `l10m_` were dropped after measurement.

## Phase 8.15 Accumulo 2.1 ScanServers (`ConsistencyLevel.EVENTUAL`, O42) on 1B `b1b_`

**18 December 2026 · Client `8c0e457` + `tripatha.accumulo.scan-consistency=eventual` · 1B target (`b1b_`) · Eight Accumulo 2.1.6 tablet servers + four stateless ScanServers (`accumulo-sserver-0..3`, 1/node)**

**Enabling `tripatha.accumulo.scan-consistency=eventual` (`accumulo.scan-consistency=eventual` in `AccumuloStore`) offloaded >98% of tablet-server CPU onto 4 stateless Accumulo 2.1 ScanServers across both M3 selective queries (`67.9 → 80.9 req/s`, +19% at 32 clients; tserver CPU `53.9 s → 0.87 s`) and server-side star intersections running `EntityIntersectingIterator` natively on ScanServers (`1.02 → 1.42 req/s`, +39% at 16 clients; tserver CPU `366.5 s → 6.57 s`), with zero errors and 100% exact reference signature matches.**

### M3 selective HTTP mix (`b1b_`, 8 queries, `warmup=16`, `requests=160`)

Raw outputs under `tripatha.loader/target/phase8/phase9-1b/sserver/m3-{immediate,eventual}/`:

| Clients | `IMMEDIATE` QPS / p95 (ms) | `IMMEDIATE` tserver CPU (cores) | `EVENTUAL` QPS / p95 (ms) | `EVENTUAL` tserver CPU (cores) | `EVENTUAL` sserver CPU (cores) |
| ---: | --- | ---: | --- | ---: | ---: |
| 1 | 3.21 / 406.7 | 126.2 s (2.08c) | **5.33 / 361.3** | **7.28 s (0.16c)** | 108.9 s (2.42c) |
| 4 | 22.98 / 308.1 | 72.9 s (2.93c) | **27.57 / 268.8** | **2.68 s (0.15c)** | 54.3 s (2.95c) |
| 8 | 43.20 / 328.8 | 53.9 s (9.22c) | **51.33 / 287.4** | **0.95 s (0.19c)** | 44.1 s (8.75c) |
| 16 | 56.06 / 503.6 | 62.7 s (2.52c) | 10.19\* / **351.8** | **2.72 s (0.16c)** | 36.9 s (2.13c) |
| 32 | 67.91 / 822.6 | 53.9 s (12.58c) | **80.88 / 711.7** | **0.87 s (0.25c)** | 40.5 s (11.44c) |

*\*A single ~13 s outlier request lowered `c=16` wall QPS while p50 (`128.8` vs `195.2 ms`) and p95 (`351.8` vs `503.6 ms`) remained lower than `IMMEDIATE`.*

### Star-intersection HTTP mix (`b1b_`, `class-2,class-3,class-attrs,class-3-count`, `warmup=4`, `requests=24`)

Raw outputs under `tripatha.loader/target/phase8/phase9-1b/sserver/star-{immediate,eventual}/`:

| Clients | `IMMEDIATE` QPS / p95 / p99 (ms) | `IMMEDIATE` tserver CPU (cores) | `EVENTUAL` QPS / p95 / p99 (ms) | `EVENTUAL` tserver CPU (cores) | `EVENTUAL` sserver CPU (cores) |
| ---: | --- | ---: | --- | ---: | ---: |
| 1 | 0.30 / 13,353 / 22,352 | 370.4 s (3.01c) | **0.31** / 13,840 / **19,217** | **16.3 s (0.14c)** | 356.1 s (3.09c) |
| 4 | 0.85 / 15,071 / 17,973 | 353.4 s (6.49c) | 0.81 / **12,548** / 18,937 | **5.8 s (0.14c)** | 329.6 s (7.67c) |
| 16 | 1.02 / 16,300 / 23,422 | 366.5 s (10.50c) | **1.42 / 14,664 / 16,070** | **6.6 s (0.14c)** | 360.6 s (7.88c) |

### Findings

- **Stateless horizontal read scaling:** Even with 4 ScanServer JVMs vs 8 TabletServer JVMs (1/node vs 2/node, `-Xmx1g` each, mounting `tripatha-iterators-2056a5bdc50c`), `EVENTUAL` delivered **+19% QPS** at 32 clients on M3 selective queries and **+39% QPS** (`-31%` p99) at 16 clients on server-side star intersections while reducing tablet-server CPU by **95.6–98.4%**.
- **Default stays `IMMEDIATE`:** `tripatha.accumulo.scan-consistency` defaults to `immediate` so read-your-writes semantics are preserved by default; `BatchDeleter` always remains `IMMEDIATE`.

### O36 narrow value-range upper-bound shortcut on 1B `b1b_`

Skipping O25's `po` planning count whenever the histogram's strict upper bound (`maxCells`, 100% of overlapping buckets) is strictly below `cap` (`ValueHistograms.Estimate`) eliminated the redundant planning scan on below-cap ranges while keeping exact counting for boundary buckets that straddle `cap`:

| Query (1B `b1b_`) | Rows | `default` cells / p50 (ms) | `nohist` cells / p50 (ms) | Cells saved |
| --- | ---: | --- | --- | ---: |
| `class-value` | 22,202 | **207,793** / **10,855.7** | 300,204 / 11,490.2 | **−92,411 (−30.8%)** |
| `class-value-int` | 21,334 | **405,992** / 55,516.6 | 673,037 / 45,927.9 | **−267,045 (−39.7%)** |

Raw output under `tripatha.loader/target/phase8/phase9-1b/o36-narrow/`. On 10M RocksDB `--explain`, `class-value-mid` dropped from `planningScans=3 / planningEntries=22,283` to `planningScans=2 / planningEntries=308` (`71,442 → 49,467` total cells).

## Phase 8.14 1B full-text, geospatial, and RDFS/OWL inference (`b1b_`)

**17 December 2026 · Client `631526a` + iterator JAR `2056a5bdc50c` · 1B target (`b1b_`) · Eight Accumulo 2.1.6 tablet servers**

**On 1B triples, selective full-text search over the 39.7 GB `b1b_text` index returned 6,690 hits in 2.48 s (`17,083` cells) and single-pattern RDFS subproperty expansion (`member`) streamed 90,641 inferred rows in 504 ms. Distributing `SubjectMergeOptimizer` over `InferenceOptimizer`'s `FixedStatementPattern` expansions (O41) then cut inferred star join `member-country` (12,210 rows) from `17.63 s` (`90,649` ranges) down to `614.8 ms` (`40` ranges) — a 28.7× speedup and 70× query-CPU reduction.**

### Results (`JoinBench` on `b1b_`, 143.7 GB compacted)

Raw outputs under `tripatha.loader/target/phase8/phase9-1b/text-geo-infer/`:

| Query | Variant | Rows | p50 (ms) | p90 (ms) | Scans | Ranges | Cells |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `text` | `default` (`b1b_text` 39.7 GB) | 6,690 | **2,481.0** | — | — | 6,693 | 17,083 |
| `text` | `noTextCounts` | 6,690 | 2,494.2 | — | — | 6,693 | 17,083 |
| `text-and` | `default` (O6 on) | — | Timed out at 180 s | — | — | — | — |
| `geo` | `default` (`b1b_geo` 870 MB) | — | Timed out at 180 s | — | — | — | — |
| `member` | `explicit` | 0 | 7.2 | 7.9 | 2 | 2 | 0 |
| `member` | `inferred` (`query.infer=true`) | **90,641** | **504.2** | 563.2 | 4 | 4 | 90,642 |
| `member-country` | `explicit` | 0 | 28.9 | 34.0 | 5 | 18 | 1 |
| `member-country` | `inferred` (before O41) | 12,210 | 17,628.7 | 18,884.5 | 281 | 90,649 | 102,854 |
| `member-country` | `inferred` (**after O41**) | **12,210** | **614.8** (**28.7×**) | **625.9** | **15** | **40** | **12,214** |

### Findings

- **Full-text & geo at 1B:** Selective single-word `text:matches` resolved 6,690 candidates against `spo` in `2.48 s` (~0.37 ms/hit). Broad 1B `text-and` and `geo` queries from the default generator (whose candidate sets grow linearly with store size into hundreds of thousands of postings) exceeded the 180 s timeout during client-side candidate resolution against `spo`.
- **RDFS/OWL inference & O41 at 1B:** Subproperty expansion (`o:worksFor rdfs:subPropertyOf o:memberOf`) streamed `90,641` rows in `504 ms` (`4` ranges). Before O41, `member-country` fell back to `90,649` batch lookups (`17.63 s`, `590.5 ms` query CPU) because `QueryJoinOptimizer` flattened `InferJoin(FixedStatementPattern, DoNotExpandSP)` into the join chain where `SubjectMergeOptimizer` skipped it. With O41 recognizing both `InferJoin` and flattened `(FixedStatementPattern, DoNotExpandSP)` pairs and distributing them into a `Union` of `SubjectMergeJoin`s (capped at 16 branches), `member-country` dropped to **`614.8 ms`** (`40` ranges, `12,214` cells, `8.4 ms` query CPU — **28.7× faster**, **2,266× fewer ranges**).

## Phase 8.13 1T-shaped tablet and entity-shard fan-out (`s100m_`, 512 splits / 1,024 shards)

**17 December 2026 · Client `fdc12e8` + iterator JAR `2056a5bdc50c` · 100M fan-out target (`s100m_`, 3,705 tablets) · Eight Accumulo 2.1.6 tablet servers**

**Multiplying tablet count 16× (`32 → 512` tablets per statement table) produced zero latency penalty on M3 selective queries (`10.4–29.9 ms` 1-anchor; `83.9–674.0 ms` 100-anchor cold) or `BatchScanner` lookup rates (`144.6 ms` per 1,000-lookup batch on 16 threads), while multiplying entity shards 64× (`16 → 1,024` shards across 8 servers) completed 2- and 3-list server-side intersections in `480–767 ms` (~`0.47–0.75 ms`/shard across 8 servers).**

### Setup and Spark build (`s100m_`)

- **Shape:** Prepared `s100m_` (`13,357,823` entities, `99,979,596` generated statements, `13,305 MB` on disk) with `--splits 511 --entity-shards 1024 --hold-compactions`: `512` tablets each on `spo`, `po`, `osp`, `text`, `374` on `eval`, `256` on `geo`, and `1,024` shards on `entity` — **`3,705 / 3,705` tablets online** (~463 tablets per 1 GiB-heap tserver, keeping `b1b_` intact alongside it).
- **Spark bulk load (`--tasks 256 --file-size 512`):** `99,979,596` statements (`658.6M` cells in `3,697` RFiles) written in **40m 00s** (plan `8.5 s`) and natively bulk-imported in **37.7 s**, with zero pod restarts. Raw outputs are stored under `tripatha.loader/target/phase8/phase9-1b/s100m-fanout/`.

### 16× tablet fan-out: M3 selective suite (`512` vs `32` tablets/table)

Same M3 flags and 10M anchor range as Phases 8.6 and 8.9 (`--suite selective --warmup 2 --runs 30 --timeout 600`):

| Query | `b1b_` (32 tablets) → `s100m_` (512 tablets) Cold p50 (ms) | `b1b_` → `s100m_` Warm p50 (ms) | `b1b_` → `s100m_` 1-anchor p50 (ms) | Cold Ranges / Cells |
| --- | ---: | ---: | ---: | ---: |
| `sel-lookup` | 292.1 → **273.4** | 117.9 → **108.1** | 27.9 → **22.7** | 100 / 1,008 |
| `sel-email` | 190.2 → **83.9** | 61.2 → **71.6** | 13.1 → **10.4** | 101 / 101 |
| `sel-star` | 298.5 → **268.1** | 111.0 → **97.3** | 30.9 → **29.0** | 303 / 310 |
| `sel-friends` | 742.2 → **674.0** | 304.0 → **281.7** | 27.1 → **29.9** | 313 / 459 |
| `sel-chain` | 625.7 → **548.6** | 300.8 → **294.7** | 28.2 → **28.0** | 285 / 300 |
| `sel-email-employer` | 605.2 → **454.4** | 262.7 → **270.3** | 28.4 → **24.4** | 303 / 342 |
| `sel-unused` | 190.5 → **154.4** | 105.5 → **96.4** | 24.7 → **20.5** | 202 / 219 |
| `sel-class` | 235.6 → **172.4** | 108.2 → **105.2** | 20.7 → **20.8** | 202 / 114 |

- **`--scan-rates` on `s100m_spo` (512 tablets on 8 servers):** long scan `162,500 cells/s` (`22.0 MB/s`); 1,000 random single lookups `6.31 ms` p50 (`10.14 ms` p90); 1,000-lookup batch `1,765.2 ms` (1 thread), `424.1 ms` (4 threads), **`144.6 ms`** (16 threads, `48,146 cells/s`).

### 64× entity-shard fan-out (`1,024` shards on 8 servers, O39 enabled)

`JoinBench --only class-2,class-3,class-attrs,class-3-count --warmup 2 --runs 10 --timeout 600` (4 merge-slice threads × 256 shards/thread):

| Query | Rows | p50 (ms) | p90 (ms) | Ranges | Cells |
| --- | ---: | ---: | ---: | ---: | ---: |
| `class-2` | 2,041 | **479.6** | 505.4 | 1,026 | 2,043 |
| `class-3` | 2,041 | **767.4** | 795.5 | 1,027 | 2,044 |
| `class-attrs` | 2,446 | **1,091.8** | 1,186.4 | 5,111 | 6,333 |
| `class-3-count` | 1 | **733.9** | 780.2 | 1,027 | 880 |

- **10¹² implication:** Accumulo's `BatchScanner` absorbed 16× more tablets (`32 → 512`) with zero selective-query regression. Across 1,024 entity shards on just 8 servers (128 shards/server), server-side intersection added `~0.47–0.75 ms`/shard (`480–767 ms` total). On a 10¹² cluster with `5,000` shards across 250–500 tablet servers (10–20 shards/server — fewer shards per server than this test), per-server shard load is lower and client fan-out stays ~2–3 s on 4 slice threads (reducible via `query.join.mergeslices`). `s100m_` was dropped cleanly afterwards.

## Phase 8.12 500M → 1B scaling model and 10¹² extrapolation

**17 December 2026 · Fitted on `b500m_` (Phases 8.5–8.8) and `b1b_` (Phases 8.9–8.11) · Eight Accumulo 2.1.6 tablet servers**

**Every measured dimension from 500M to 1B followed its expected asymptotic law: storage density (`143.7 B/triple`), Spark bulk load (`~10k triples/s` per executor core), batch `rebuild` (`~267k triples/s` per 8-thread pod), and growing-answer star intersections scaled linearly with data or output rows, while all eight M3 selective queries, O36 histogram planning, and `stats:approxInstances` stayed flat (`O(1)`). The only untested 10¹² term is tablet/shard fan-out (`2,100` tablets/table and `5,000` entity shards), which is isolated for the 1T-shaped 500M run (`s500m_`).**

### Measured 500M → 1B → 10¹⁰ / 10¹² model

| Dimension | 500M (`b500m_`) | 1B (`b1b_`) | Fitted law | 10¹⁰ (10B) projection | 10¹² (1T) projection |
| --- | ---: | ---: | --- | --- | --- |
| **Compacted disk (1 copy, 3 indexes + O36)** | 72.9 GB (145.8 B/t) | 143.7 GB (143.7 B/t) | `O(N)` (`143.7 B/t`) | ~1.44 TB (~4.3 TB @ 3×) | ~143.7 TB (~431 TB @ 3×) |
| **Spark bulk load (`write` + `import`)** | 25.5 min / 100M (4 cores) | 6h 56m (40.1k t/s, 4 cores) | `O(N / C)` (~10k t/s/core) | ~7 h @ 40 cores | ~11.6 h @ 2,400 cores |
| **Online write path (`load`, 3 indexes)** | 14,368 t/s (1 client, 8 ts) | 15,027 t/s (4 clients, 8 ts) | `O(T)` (~1.88k t/s/tserver) | ~188k t/s @ 100 ts | ~940k t/s @ 500 ts |
| **Batch `rebuild` (O5, text index)** | — | 75 s / 20M (267k t/s/pod) | `O(N / P)` (8 threads/pod) | ~10.4 h @ 1 pod (~1 h @ 10) | ~10.4 h @ 100 pods |
| **M3 selective cold p50 (100 anchors)** | 205.6–885.5 ms | 190.2–742.2 ms | `O(anchors · log(tablet))` + fan-out | Flat (verify fan-out) | Flat + tablet fan-out (`1d`) |
| **M3 selective 1-anchor p50** | 17.1–35.7 ms | 13.1–30.9 ms | `O(log(tablet))` | ~15–35 ms | ~15–40 ms |
| **M3 HTTP open-loop (80 req/s, 8 ts)** | 70.9 req/s, 538.8 ms p95 | 74.3 req/s, 312.6 ms p95 | `O(T)` throughput, `O(1)` p95 | Scales linearly with `T` | Scales linearly with `T` |
| **Star intersection (`class-3`, 1c / 32c)** | 1.51 s / 16.7 s (7.1k rows) | 1.21 s / 13.3 s (12.2k rows, O39+O40) | `O(matches + short/shards)` + shard fan-out | Linear in matches + shards | Needs shard fan-out (`1d`) |
| **Value-range planning (O36, `class-value-mid`)** | 317 entries (1.98× faster) | 317 entries (vs 900 s timeout) | `O(1)` histogram cells | `~317` entries | `~317` entries |
| **`stats:approxInstances` (O8)** | 3.5 ms | 5.1–8.5 ms | `O(1)` (1 counter row) | <10 ms | <10 ms |
| **`stats:approxSize` (O8, cold / cached)** | 1.12 s / 32 ms | 21.25 s / 32–41 ms | `O(predicates)` cold / `O(1)` cached | Cold grows with cold seeks | Cache or incremental counters |

### Scaling conclusions and remaining risk

1. **Constant-answer selective queries stay flat as data doubles:** All eight M3 queries read the exact same ranges and cells at 1B as at 500M, with zero latency growth (`13.1–30.9 ms` for 1 anchor; `74.3 req/s` open-loop at `312.6 ms` p95 on 8 tablet servers). Because tablet size is bounded (~10 GB) via quantile splitting, RFile index depth remains 3–4 levels at 10¹².
2. **Star intersections scale linearly per output row and benefit sharply from O39 + O40:** Pre-O39/O40, doubling the store grew `class-2`/`class-3` output rows 1.71× and 1-client tserver CPU 1.58×. With O39 (shortest-first leapfrog short-circuit) and O40 (adaptive merge slices), 1B peak throughput reached `1.69 req/s` at 32 clients (`−44%` tserver CPU), exceeding the 500M baseline on twice the data. Interactive 10¹² workloads must still keep star results selective, `LIMIT`ed, or aggregated (`SubjectMergeCount`) because streaming millions of rows to one client (`class-value-wide`, 5.3M rows at 1B) is client-bandwidth bound.
3. **Ingestion and maintenance are horizontally parallel:** Spark bulk load (`~10k triples/s` per executor core) and O5 batch `rebuild` (`~267k triples/s` per 8-thread pod) partition cleanly across nodes with negligible import overhead (`11–15 s` per 100M part). Online writes saturate at `~1.88k triples/s` per 2 GiB tablet server with all three indexes enabled.
4. **What remains untested (isolated for step 1d):** Both `b500m_` and `b1b_` used 32 tablets per statement table and 16 entity shards. At 10¹², 10 GB tablets mean ~**2,100 tablets per statement table** and ~**5,000 entity shards** (~200M triples/shard). Measuring `s500m_` with `--splits 2100 --entity-shards 5000` isolates that tablet and shard fan-out cost on `BatchScanner`, `Store.intersect`, and `SubjectMergeCount`.

## Phase 8.11 Multi-client online ingest, batch rebuild (O5), and 1B intersection optimizations (O39, O40)

**17 December 2026 · Client `1.1.0-SNAPSHOT` + iterator JAR `2056a5bdc50c` · 20M (`w20m_`) and 1B (`b1b_`) · Eight Accumulo 2.1.6 tablet servers**

**Short-circuiting entity-index leapfrog back to the shortest list on any target advance (O39) and scaling `joinMergeSlices` alongside `joinLookupThreads` under `adaptive-lookups=true` (O40) lifted 1B concurrent star-intersection throughput by +69% at 32 clients (`1.00 → 1.69` req/s, exceeding the previous 500M peak on twice the data), cut p50/p95 latency nearly in half (`26.21 → 13.09 s` p50, `31.67 → 18.91 s` p95), and reduced tablet-server CPU by 44% (`927.0 → 517.8 s`). On the write/maintenance path, 4-client parallel online ingest confirmed the 8-tserver cluster's ~15k triples/s write ceiling (`15,027` vs `14,368` triples/s single-client), while a 5-phase batch `rebuild` (O5) rebuilt the full-text index of 20M triples in 75 s (~267k triples/s end-to-end).**

### 1B before/after: shortest-first leapfrog short-circuit (O39) + adaptive merge slices (O40)

Same `b1b_` store (194/194 tablets online), same four star queries (`class-2`, `class-3`, `class-attrs`, `class-3-count`), and exact SHA-256 signature verification against the Phase 8.10 `smoke-server` reference (`--warmup 8 --requests 32 --timeout 300`; raw outputs in `tripatha.loader/target/phase8/phase9-1b/intersection/server-default-opt/`):

| Clients | Before → After QPS | Before → After Wall p50 / p95 (s) | Before → After TServer CPU (s) | Before → After TServer Mem (MiB) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.22 → **0.38** (+73%) | 3.37 / 18.05 → **1.22 / 17.37** | 752.0 → **576.5** (−23%) | 1035–1286 → **920–1043** |
| 2 | 0.41 → **0.76** (+85%) | 3.33 / 20.02 → **1.69 / 14.13** | 763.7 → **467.6** (−39%) | 1040–1288 → **922–1044** |
| 4 | 0.73 → **1.19** (+63%) | 3.63 / 19.80 → **2.22 / 10.46** | 799.4 → **466.6** (−42%) | 1045–1288 → **925–1046** |
| 8 | 0.98 → **0.98** (0%) | 5.85 / 18.54 → **5.67 / 17.55** | 891.2 → **462.0** (−48%) | 1054–1289 → **928–1048** |
| 16 | 1.02 → **1.41** (+38%) | 13.04 / 27.25 → **6.93 / 22.27** | 923.4 → **504.7** (−45%) | 1063–1292 → **934–1065** |
| 32 | 1.00 → **1.69** (+69%) | 26.21 / 31.67 → **13.09 / 18.91** | 927.0 → **517.8** (−44%) | 1073–1293 → **948–1066** |

Per-template median wall latency (s), before → after:

| Clients | `class-2` | `class-3` | `class-attrs` | `class-3-count` |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.58 → **0.43** | 3.38 → **1.21** (**2.8×**) | 11.43 → **2.75** (**4.2×**) | 2.84 → **1.68** (**1.7×**) |
| 4 | 0.98 → **0.78** | 3.59 → **2.17** | 9.50 → **5.66** | 3.58 → **2.23** |
| 16 | 7.43 → **3.31** | 14.37 → **7.00** | 23.07 → **15.31** | 13.55 → **6.87** |
| 32 | 10.17 → **6.92** | 27.02 → **13.25** (**2.0×**) | 30.25 → **18.65** (**1.6×**) | 26.16 → **13.14** (**2.0×**) |

- **Why O39 helped so much on 3-list stars:** In `EntityIntersectingIterator`, `RocksIntersection`, and HBase `Leapfrog`, advancing `target` when list `i` missed did not restart the loop at `lists[0]`, so `lists[2]` (34.7M `a o:Person` postings) was sought on every `lists[1]` miss. Breaking back to `lists[0]` ensures later lists are only sought once all shorter lists agree.
- **Why O40 helped at 16–32 clients:** Scaling `joinMergeSlices` alongside `joinLookupThreads` in `SparqlOperations` prevented 32 concurrent star queries from opening 128 simultaneous shard-intersection threads, keeping tserver memory at `948–1,066 MiB` and sustaining `14.47` aggregate cores cleanly at 32 clients.

### Multi-client online ingest (`w20m_`) and 5-phase batch `rebuild` (O5)

- **Multi-client online ingest (`w20m_`, 20M triples, 4 concurrent k8s loader pods × `--threads 16` = 64 writer threads, text + geo + entity indexes + stats + histograms):**
  - `prepare` (quantile splits + 16 entity shards + reference data): **38 s**.
  - `load` (`--part 0..3 --parts 4`): **19,994,647 triples in 22m 11s (15,027 triples/s aggregate; `3,793–3,820` triples/s per pod)**, `6,689.5` tserver CPU-s (`5.03` avg cores), tserver memory pinned at `1,846–2,045 MiB` (2 GiB limit) under minor-compaction/flush backpressure. Adding 4× clients yielded only `+4.6%` over Phase 8.8's single-client 16-thread rate (`14,368 triples/s`), confirming one 16-thread client already saturates this 8-tserver cluster's online write ceiling.
- **Resumable 5-phase batch `rebuild` (O5) on `w20m_` (redefining `--text-predicates` to rebuild `w20m_text` + `w20m_textcount` from all 20M `w20m_spo` statements on 1 pod, `--threads 8`):**
  - **Sort:** `19,996,481` statements across 32 `spo` ranges in **56.7 s** (**352,410 statements/s**, 64 runs).
  - **Merge:** split `w20m_text` at 31 rows; merged 33 RFiles (`6,680,736` cells) in **15.8 s**.
  - **Import:** natively bulk-imported 33 RFiles in **1.9 s**.
  - **Finish:** replayed 0 concurrent deletes in **0.3 s** → `[TEXT] READY`.
  - **Total:** **~75 s** end-to-end (~267k triples/s on 1 pod; `w20m_` dropped cleanly afterwards).

## Phase 8.10 1B concurrent server-side intersection on Accumulo

**17 December 2026 · Client `bce5181` (`1.1.0-SNAPSHOT`) · 1B target (`b1b_`) · Eight Accumulo 2.1.6 tablet servers**

**At 1B triples, server-side entity intersection with the default `adaptive-lookups=true` held 1.00–1.02 req/s across 8–32 concurrent clients (p95 27.3–31.7 s) while scaling sub-linearly from 500M, whereas disabling `adaptive-lookups` collapsed throughput 4.6–5.6× at 16–32 clients (`0.18–0.22` req/s, p95 142.5–175.3 s) and disabling server-side intersection timed out at 900 s on a single client.**

### Setup and checks

- **Cluster & endpoint:** Same eight Accumulo 2.1.6 tablet servers on `k3s` (`b1b_`, 194/194 tablets online, Java 17 iterator JAR SHA-256 `d1c76e3aaead30f54b7ad67fc4f954137dfdf7808f96f17ecd40ee15d965257d`, zero pod restarts) and local endpoint JVM (`-Xms2g -Xmx2g -XX:+UseG1GC`, `tripatha.sparql-1.1.0-SNAPSHOT.jar`, `entity-index=true`, `entity-index-shards=16`, `adaptive-lookups=true` default).
- **Queries and validation:** Reused the four Phase 8.5 star templates (`class-2`, `class-3`, `class-attrs`, `class-3-count`) via `bench-http.py` (`--warmup 8 --requests 32 --timeout 300` for server runs; `--warmup 4 --requests 16 --timeout 900` for client-side). On `b1b_`, `class-2` and `class-3` returned `12,210` rows (1.71× the 500M count of `7,149`) with identical sorted-TSV SHA-256 digests, `class-attrs` returned `14,594` rows (1.70×), and `class-3-count` returned `1` row (`12210`). Every timed run validated exact result signatures against the 1-client smoke reference. Raw outputs are stored under `tripatha.loader/target/phase8/phase9-1b/intersection/`.

### Concurrent mixed-workload results (`b1b_`)

| Variant | Clients | QPS | Wall p50 / p95 / p99 (s) | First-row p50 / p95 (s) | Endpoint CPU (s) / RSS (MiB) / GC (n, ms) | TServer CPU (s) / Avg cores / Mem (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `server-default` | 1 | 0.22 | 3.37 / 18.05 / 22.91 | 1.13 / 11.25 | 12.72 / 541 / 2, 30.5 | 752.0 / 3.71 / 1035–1286 |
| `server-default` | 2 | 0.41 | 3.33 / 20.02 / 25.00 | 1.13 / 3.45 | 7.83 / 1330 / 3, 38.7 | 763.7 / 5.46 / 1040–1288 |
| `server-default` | 4 | 0.73 | 3.63 / 19.80 / 23.84 | 1.37 / 4.33 | 6.31 / 1415 / 2, 27.8 | 799.4 / 7.59 / 1045–1288 |
| `server-default` | 8 | 0.98 | 5.85 / 18.54 / 18.57 | 1.75 / 7.89 | 5.39 / 1444 / 1, 9.2 | 891.2 / 12.48 / 1054–1289 |
| `server-default` | 16 | **1.02** | **13.04 / 27.25 / 27.44** | 4.84 / 16.11 | 5.60 / 1467 / 2, 29.2 | 923.4 / 13.80 / 1063–1292 |
| `server-default` | 32 | **1.00** | **26.21 / 31.67 / 32.11** | 10.81 / 27.25 | 5.47 / 1498 / 2, 21.3 | 927.0 / 13.53 / 1073–1293 |
| `server-noadaptive` | 16 | 0.22 | 8.18 / 142.46 / 142.58 | 4.38 / 127.48 | 12.34 / 1093 / 19, 90.6 | 934.2 / 5.26 / 1688–1924 |
| `server-noadaptive` | 32 | 0.18 | 24.37 / 175.35 / 175.74 | 14.38 / 24.80 | 9.51 / 907 / 2, 22.2 | 961.1 / 4.65 / 1699–1928 |
| `client-default` | 1 | — | Timed out at 900 s (`class-attrs`) | — | — | — |

Per-template median / max wall latency (s):

| Variant | Clients | `class-2` | `class-3` | `class-attrs` | `class-3-count` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `server-default` | 1 | 0.58 / 0.61 | 3.38 / 3.42 | 11.43 / 22.91 | 2.84 / 3.38 |
| `server-default` | 4 | 0.98 / 4.77 | 3.59 / 4.52 | 9.50 / 23.84 | 3.58 / 4.33 |
| `server-default` | 8 | 2.17 / 5.39 | 6.23 / 7.62 | 16.76 / 18.57 | 5.46 / 8.23 |
| `server-default` | 16 | 7.43 / 9.35 | 14.37 / 15.52 | 23.07 / 27.44 | 13.55 / 16.75 |
| `server-default` | 32 | 10.17 / 13.62 | 27.02 / 27.63 | 30.25 / 32.11 | 26.16 / 27.42 |
| `server-noadaptive` | 16 | 5.97 / 7.99 | 131.38 / 139.81 | 79.50 / 142.58 | 14.19 / 135.62 |
| `server-noadaptive` | 32 | 16.88 / 18.14 | 24.46 / 24.75 | 107.21 / 175.74 | 24.37 / 25.16 |

### Findings

- **500M → 1B scaling:** Doubling the store from `b500m_` to `b1b_` grew output rows by 1.71× (`7,149 → 12,210`). `server-default` peak throughput moved from `1.50` to `1.02` req/s (0.68×, matching the 1.71× answer growth) and 1-client tserver CPU per 44 queries rose 1.58× (`475.6 → 752.0 s`), confirming linear scaling per output row.
- **`adaptive-lookups=true` default validated at 1B:** Without adaptive lookup-thread scaling (`server-noadaptive`), 16–32 concurrent clients saturated tserver memory (`1,688–1,928 MiB` vs `1,063–1,293 MiB`) and collapsed aggregate tserver utilization from `13.5–13.8` cores down to `4.65–5.26` cores, cutting throughput **4.6–5.6×** (`0.22 / 0.18` vs `1.02 / 1.00` req/s) and inflating p95 **5.2–5.5×** (`142.5 / 175.3 s` vs `27.3 / 31.7 s`).
- **Client-side execution unusable at 1B:** `client-default` (`entity-index-servers=false`) passed the 4-query reference signature check in ~14 min, then hit the 900 s query timeout mid-stream on `class-attrs` (`QueryInterruptedException`) during `c=1` after 37 min.

## Phase 8.9 1B Accumulo Spark load, M3 500M → 1B scaling, and O36 histograms

**16 December 2026 · Client `37c8ef4` · 1B target (`b1b_`) · Eight Accumulo 2.1.6 tablet servers**

**Doubling the compacted Accumulo store from 500M (72.9 GB) to 1B triples (143.7 GB, 143.7 bytes/triple with text, geo, entity indexes, and O36 histograms) left all eight M3 selective queries flat in both read volume and latency, while O36 value-range histograms were the difference between `class-value-mid` completing cleanly (532,897 rows, 317 planning entries) and timing out at 900 s without histograms.**

### 1B Spark bulk load and compaction (`b1b_`)

Loaded `b1b_` (133,578,227 entities, `999,723,777` generated statements + `1,834` reference statements, ~7.95B cells) on the 4-node k3s cluster (`1` Spark master + `4` Spark workers, 1 executor core / 2.5 GiB heap / 3 CPU limit per worker, `40 GiB` local shuffle `emptyDir`) in 10 sequential 100M parts (`--tasks 256 --file-size 512 --hold-compactions`):

- **`prepare`:** **18 s** (31 quantile splits on `spo`/`po`/`osp`/`eval`/`text`, 15 on `geo`, 16 entity shards, `--hold-compactions` O33).
- **Spark `generate` (10 × 100M parts):** **6h 56m** cumulative (`40m 49s`–`43m 40s` write + `11.2–15.5 s` bulk import per part, ~298 RFiles/part, zero task retries or pod restarts; paused cleanly after Part 1 and resumed from Part 2).
- **Post-load `compact` (O33 release + full compaction across 4 external compactors):** **4h 07m 39s** across all 10 `b1b_*` tables.
- **Compacted on-disk footprint:** **143,650 MB (143.7 bytes/triple, one copy)** — `spo` 21,454 MB (21.5 B/triple), `po` 19,571 MB (19.6 B), `osp` 21,190 MB (21.2 B), `eval` 19,498 MB (19.5 B, including O36 histograms), `text` 39,728 MB (39.7 B), `entity` 21,059 MB (21.1 B), `geo` 870 MB (0.9 B), `textcount` 281 MB (0.3 B). Peak CephFS usage during compaction stayed at 156 GiB / 400 GiB (39%).

### M3 selective suite: 500M → 1B scaling (`JoinBench`)

Same flags as Phase 8.6 (`--suite selective --warmup 2 --runs 30 --timeout 600`, 100 anchors among the first 10M entities, drawing the exact same anchors at both sizes; raw reports in `tripatha.loader/target/phase8/phase9-1b/m3-{cold,warm,1anchor}/`):

| Query | 500M → 1B Cold p50 (ms) | 1B Cold p90 (ms) | 500M → 1B Warm p50 (ms) | 1B Warm p90 (ms) | 500M → 1B 1-anchor p50 (ms) | 500M → 1B Cold Ranges / Cells |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `sel-lookup` | 358.1 → **292.1** | 344.1 | 134.3 → **117.9** | 131.1 | 20.9 → **27.9** | 100 / 1,008 → **100 / 1,008** |
| `sel-email` | 242.3 → **190.2** | 215.9 | 100.9 → **61.2** | 90.9 | 17.1 → **13.1** | 101 / 101 → **101 / 101** |
| `sel-star` | 336.9 → **298.5** | 387.4 | 116.6 → **111.0** | 133.6 | 32.8 → **30.9** | 303 / 310 → **303 / 310** |
| `sel-friends` | 885.5 → **742.2** | 821.1 | 291.8 → **304.0** | 358.6 | 28.1 → **27.1** | 314 / 468 → **313 / 455** |
| `sel-chain` | 708.7 → **625.7** | 683.9 | 300.8 → **300.8** | 332.5 | 33.9 → **28.2** | 285 / 309 → **291 / 315** |
| `sel-email-employer` | 635.2 → **605.2** | 700.0 | 322.5 → **262.7** | 306.7 | 35.7 → **28.4** | 303 / 336 → **303 / 341** |
| `sel-unused` | 205.6 → **190.5** | 215.3 | 117.3 → **105.5** | 121.5 | 23.2 → **24.7** | 202 / 219 → **202 / 219** |
| `sel-class` | 254.5 → **235.6** | 263.5 | 117.6 → **108.2** | 118.8 | 26.3 → **20.7** | 202 / 114 → **202 / 114** |

- **Scaling model:** Every selective query read the same ranges and cells at 1B as at 500M (`sel-class` stayed at 202 ranges / 114 cells cold, confirming the anchors drive at 1B). Latency did not grow from 500M to 1B (`190.2–742.2 ms` cold, `61.2–304.0 ms` warm, `13.1–30.9 ms` 1-anchor) because both stores use 32 tablets per statement table (~650 MB/tablet at 1B, keeping the same RFile index depth) and all eight queries perform `O(anchors)` point lookups.

### Value-range histograms (O36) on 1B (`--explain`, `--timeout 900`)

`b1b_` was built with O36 histograms inline during Spark generation (no backfill needed). Comparing `default` (`query.valueranges.histograms=true`) vs `nohist` (`false`) in `tripatha.loader/target/phase8/phase9-1b/o36-explain/`:

| Query | Rows | `nohist` planning entries | `default` planning entries | `default` histogram est. | Outcome (`nohist` → `default`) |
| --- | ---: | ---: | ---: | ---: | --- |
| `class-value` | 22,202 | 92,728 | 93,041 | 92,724 (≤ cap) | Unchanged (`ValueRangePattern` + prefetch, `300.2K → 300.5K` entries) |
| `class-value-int` | 21,334 | 267,296 | 267,543 | 264,085 (≤ cap) | Unchanged (`ValueRangePattern` + prefetch, `673.0K → 673.3K` entries) |
| `class-value-mid` | 532,897 | >1,000,000 (timed out) | **317** | **2,196,076** (> cap) | **`nohist` timed out at 900 s**; `default` skipped 1M `po` scan, drove from `ValueRangePattern`, completed (`4,922,794` entries) |
| `class-value-wide` | ~5.3M | — | — | — | Timed out at 900 s (streaming ~5.3M rows from one client) |

### 1B HTTP concurrency and approximate sizes (`tripatha.sparql`, `adaptive-lookups=true` default)

Same local endpoint shape as Phase 8.6 (`-Xms2g -Xmx2g -XX:+UseG1GC`, `entity-index=true`, `entity-index-shards=16`, `adaptive-lookups=true` default), cycling the same eight 100-anchor `sel-*.rq` templates (`tripatha.loader/target/phase8/phase9-1b/http-*/`):

- **Approximate sizes on 1B (`b1b_`):**
  - `stats:approxSize` (8 named graphs, ~799.85M triples in named graphs): **21.25 s** cold skip-scan of `po`, **31.6–41.3 ms** cached.
  - `stats:approxInstances` (`o:Person`, `34,730,339` instances): **8.5 ms** cold, **5.1–5.7 ms** cached.
- **Closed-loop HTTP (`--warmup 16 --requests 96`):**

| Clients | 1B QPS | 1B Wall p50 / p95 / p99 (ms) | 500M `adaptive` QPS / p95 (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 6.28 | 111.9 / 287.4 / 314.9 | 5.65 / 324.5 |
| 4 | 24.79 | 110.0 / 295.7 / 305.2 | 22.13 / 325.8 |
| 8 | 45.93 | 118.8 / 317.9 / 333.3 | 44.11 / 334.9 |
| 16 | **77.46** | **134.3 / 335.9 / 402.6** | 63.16 / 438.3 |
| 32 | **81.89** | **264.8 / 648.2 / 750.4** | 71.06 / 758.0 |

- **Open-loop HTTP (`--clients 32 --warmup 32 --requests 192`):**

| Target rate (req/s) | 1B QPS | 1B Wall p50 / p95 / p99 (ms) | 500M `adaptive` QPS / p95 (ms) |
| ---: | ---: | ---: | ---: |
| 30 | 29.19 | 122.7 / 307.1 / 340.0 | 28.73 / 329.8 |
| 50 | 47.22 | 116.8 / 294.2 / 333.3 | 46.85 / 330.9 |
| 65 | **61.38** | **123.0 / 301.4 / 336.6** | 60.19 / 346.4 |
| 80 | **74.31** | **119.4 / 312.6 / 350.8** | 70.85 / 538.8 |

At 1B triples, the 8-tserver cluster held **81.9 req/s** closed-loop (32 clients) and **74.3 req/s** open-loop with **312.6 ms p95** (`350.8 ms` p99) — matching and outperforming the 500M Phase 8.6 baseline across every level.

## Phase 8.8 adaptive-lookups default, online writes, and maintenance on Accumulo

**14 December 2026 · Client `5195145` + `adaptive-lookups=true` default · Eight Accumulo 2.1.6 tablet servers**

- **Endpoint default change:** Flipped `tripatha.adaptive-lookups` default from `false` to `true` (`RyaProperties`, `application.yaml`, `README.md`, `ARCH.md`), following the Phase 8.5 (mixed star) and Phase 8.6 (multi-anchor selective open-loop) concurrency wins.
- **Approximate sizes on 500M (`b500m_`):**
  - `stats:approxInstances` (`approx-class`): **3.5 ms p50** (4.6 ms p90; 1 range, 1 cell).
  - `stats:approxSize` (9 named graphs, ~399.9M triples in named graphs): **1,123.9 ms** cold skip-scan of `po`, **31.7–44.5 ms** cached.
- **Online write path (`w10m_`, 10M triples, `--threads 16`, text + geo + entity indexes + stats + histograms):**
  - `prepare` (quantile pre-splits + 16 entity shards + reference data): **22 s**.
  - `load`: **9,998,249 triples in 11m 35s (14,368 triples/s)** sustained from one local client process against the 8-tserver cluster (initial burst 37k triples/s before compaction/flush backpressure).
- **Maintenance (`DROP GRAPH` on `w10m_`):**
  - Dropping `<urn:tripatha-gen:g/0>` (~997,369 triples across `spo`, `po`, `osp`, `eval`, `text`, `geo`, `entity`, `textcount`, `graphs`): **74.39 s** (~13,407 triples/s). `w10m_` was dropped afterwards.

## Phase 8.7 value-range histograms (O36) on 500M Accumulo

**14 December 2026 · Client `b94c55f` · 500M target (`b500m_`) · Eight Accumulo 2.1.6 tablet servers**

**Value-range histograms (`query.valueranges.histograms=true`) cut `class-value-mid` wall time nearly in half (`222.2` vs `439.3` s, 1.98× faster) and cells by 2.77× (`2.46M` vs `6.81M`), while eliminating 1,000,000-cell `po` planning scans on both `class-value-mid` and `class-value-wide` (`planningEntries` `1,000,004 → 316`).** Backfilling `b500m_` via `RyaStoreDAO.backfillValueHistograms()` completed in **940.5 s** (15m 41s) without reloading data. Below-cap queries (`class-value`, `class-value-int`) kept identical plans and matched `nohist` within 1%.

### Backfill and plan comparison (`--explain`)

Before backfill, `b500m_` lacked the `valueranges.histograms` flag (`histogram unavailable`). Both `class-value-mid` (`?v > 40`, 265,142 rows) and `class-value-wide` (`?v > 0`, 2,643,166 rows) hit O25's 1,000,000-cell planning cap on `po`, fell back to the 12.02M predicate estimate, and planned a 2.91M × 12.02M `SubjectMergeJoin` + `RyaBatchedJoin` (6,814,932 total entries). After `backfillValueHistograms()`:

| Query | Rows | `nohist` planning entries | `default` planning entries | `default` histogram est. | Plan change | Total entries (`nohist → default`) |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| `class-value` | 11,155 | 46,198 | 46,510 | 46,194 (≤ cap) | Unchanged (`ValueRangePattern` + prefetch) | 149,648 → 149,960 |
| `class-value-int` | 10,678 | 133,707 | 133,944 | 132,105 (≤ cap) | Unchanged (`ValueRangePattern` + prefetch) | 336,780 → 337,017 |
| `class-value-mid` | 265,142 | 1,000,004 | **316** | **1,098,321** (> cap) | **Flipped** from `SubjectMergeJoin` to `ValueRangePattern` + prefetch | **6,814,932 → 2,460,814 (−63.9%)** |
| `class-value-wide` | 2,643,166 | 1,000,004 | **316** | **10,927,797** (> cap) | Kept `SubjectMergeJoin` (skipped 1M `po` scan) | **6,814,932 → 5,815,244 (−14.7%)** |

### Timed comparison (`default` vs `nohist`)

Alternating `default` and `nohist` (`query.valueranges.histograms=false`) in the same JVM (`--warmup 1 --runs 2 --timeout 900`, raw reports in `tripatha.loader/target/phase8/phase8.7/`):

| Query | Variant | Rows | p50 (ms) | p90 (ms) | vs `default` | Query CPU (ms) | Scans | Ranges | Cells |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `class-value` | `default` | 11,155 | 6,169.0 | 6,520.4 | — | 113.3 | 328 | 92,208 | 149,960 |
| `class-value` | `nohist` | 11,155 | 6,221.2 | 6,244.4 | +1% | 133.9 | 328 | 92,208 | 149,648 |
| `class-value-int` | `default` | 10,678 | 15,848.5 | 16,607.4 | — | 315.0 | 930 | 264,216 | 337,017 |
| `class-value-int` | `nohist` | 10,678 | 16,075.7 | 16,812.0 | +1% | 329.4 | 930 | 264,216 | 336,780 |
| `class-value-mid` | `default` | 265,142 | **222,244.4** | 224,284.8 | — | **3,397.2** | 7,684 | 2,194,075 | **2,460,814** |
| `class-value-mid` | `nohist` | 265,142 | **439,331.6** | 462,956.5 | **+98%** | **9,821.0** | 8,731 | 2,907,485 | **6,814,932** |

## Phase 8.6 selective suite (M3) and open-loop Accumulo concurrency

**14 December 2026 · Client `d6c71ec` + `--write-queries` `--suite` fix · 500M target (`b500m_`) · Eight Accumulo 2.1.6 tablet servers**

**500M M3 selective baseline recorded (cold, warm, single-anchor); `adaptive-lookups=true` beat `adaptive-lookups=false` across every open-loop arrival rate (`30–80` req/s) and closed-loop concurrency level `≥ 8`.** On the freshly restarted 8-tserver cluster (`b500m_`, 66.79M entities, 72.9 GB on disk), single-anchor queries completed in **17.1–35.7 ms p50**, 100-anchor warm queries in **100.9–322.5 ms p50**, and 100-anchor cold queries in **205.6–885.5 ms p50**. Over HTTP cycling all eight 100-anchor selective templates, the cluster peaked at **71.1 req/s** (`adaptive`) vs **66.3 req/s** (`default`) at 32 closed-loop clients, with `adaptive-lookups=true` cutting p95/p99 by **20% / 19%** (`758 / 948` ms vs `947 / 1,174` ms) and by **10.2% / 12.2%** at open-loop `--rate 65` (`346 / 415` ms vs `386 / 473` ms).

### M3 selective suite on `b500m_` (in-process `JoinBench`)

Run with `--suite selective --warmup 2 --runs 30 --timeout 600` (100 anchors among the first 10M entities, fresh per run for **cold**, `--same-anchors` for **warm**, `--anchors 1` for **1-anchor**). The cold pass ran first immediately after restarting all eight tablet servers. Raw reports are in `tripatha.loader/target/phase8/phase8.6/m3-{cold,warm,1anchor}/`.

| Query | Cold p50 / p90 (ms) | Warm p50 / p90 (ms) | 1-anchor p50 / p90 (ms) | Cold Rows (30 runs) | Cold Ranges / Cells |
| --- | ---: | ---: | ---: | ---: | ---: |
| `sel-lookup` | 358.1 / 438.4 | 134.3 / 154.2 | 20.9 / 52.2 | 30,300 | 100 / 1,008 |
| `sel-email` | 242.3 / 471.6 | 100.9 / 150.1 | 17.1 / 23.2 | 3,000 | 101 / 101 |
| `sel-star` | 336.9 / 370.4 | 116.6 / 137.9 | 32.8 / 50.0 | 3,599 | 303 / 310 |
| `sel-friends` | 885.5 / 984.3 | 291.8 / 334.0 | 28.1 / 40.5 | 7,792 | 314 / 468 |
| `sel-chain` | 708.7 / 745.4 | 300.8 / 343.2 | 33.9 / 44.6 | 3,819 | 285 / 309 |
| `sel-email-employer` | 635.2 / 742.9 | 322.5 / 358.1 | 35.7 / 44.9 | 4,217 | 303 / 336 |
| `sel-unused` | 205.6 / 234.9 | 117.3 / 125.2 | 23.2 / 28.6 | 7,879 | 202 / 219 |
| `sel-class` | 254.5 / 299.3 | 117.6 / 133.1 | 26.3 / 44.3 | 421 | 202 / 114 |

All eight queries stayed tightly anchored (`sel-class` read 114 cells cold and 111 warm, confirming neither the `o:Person` class list nor the nationality list drove the plan). Warm runs were 2.0–3.0× faster than cold runs.

### Multi-anchor selective HTTP concurrency (closed-loop and open-loop `--rate`)

Same local endpoint shape as Phase 8.5 (`-Xms2g -Xmx2g -XX:+UseG1GC`, `entity-index=true`, `entity-index-shards=16`), cycling all eight exported `sel-*.rq` templates (`100` anchors each) with `bench-http.py` and verifying exact result signatures against `default` at every level. Raw CSVs are in `tripatha.loader/target/phase8/phase8.6/http-*/`.

Closed-loop (`--warmup 16 --requests 96`):

| Clients | `default` QPS | `default` p50 / p95 / p99 (ms) | `adaptive` QPS | `adaptive` p50 / p95 / p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2.51* | 134.3 / 352.4 / 15,163.6* | 5.65 | 119.4 / 324.5 / 335.9 |
| 4 | 22.11 | 120.2 / 325.7 / 412.3 | 22.13 | 127.2 / 325.8 / 391.0 |
| 8 | 40.82 | 134.2 / 350.8 / 414.8 | 44.11 | 121.5 / 334.9 / 376.2 |
| 16 | 59.74 | 201.4 / 446.2 / 582.2 | 63.16 | 171.5 / 438.3 / 634.2 |
| 32 | 66.28 | 312.1 / 946.7 / 1,174.0 | 71.06 | 288.4 / 758.0 / 947.8 |

*\*Single-client `default` included one 15.1 s tail outlier during initial client/tserver warmup.*

Open-loop (`--clients 32 --warmup 32 --requests 192`):

| Target rate (req/s) | `default` QPS | `default` p50 / p95 / p99 (ms) | `adaptive` QPS | `adaptive` p50 / p95 / p99 (ms) | `adaptive` p95 / p99 delta |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 30 | 28.85 | 130.0 / 346.0 / 389.8 | 28.73 | 136.5 / 329.8 / 383.0 | −4.7% / −1.7% |
| 50 | 47.29 | 138.1 / 349.8 / 380.4 | 46.85 | 130.0 / 330.9 / 366.9 | −5.4% / −3.5% |
| 65 | 59.31 | 144.6 / 385.8 / 472.6 | 60.19 | 142.0 / 346.4 / 415.0 | −10.2% / −12.2% |
| 80 | 71.01 | 203.1 / 577.5 / 841.1 | 70.85 | 199.4 / 538.8 / 800.2 | −6.7% / −4.9% |

**Takeaway:** Combined with Phase 8.5's mixed star results, `adaptive-lookups=true` consistently protects tail latency under high lookup concurrency without hurting moderate-rate selective workloads (p95 improved at every open-loop rate from 30 to 80 req/s).

## Phase 8.5 concurrent Accumulo performance

**13 December 2026 · Client `2034bac` + `tripatha.entity-index-servers` toggle · 500M target (`b500m_`) · Eight Accumulo 2.1.6 tablet servers**

**Keep server-side intersection enabled and keep the current query defaults (`join-lookup-threads=16`, `adaptive-lookups=false`); opt in to `adaptive-lookups=true` on endpoints serving ≥16 concurrent lookup-heavy clients.** Over HTTP against the 500M `b500m_` store, server-side entity intersection delivered **12–13× the throughput** of client-side execution at 1–2 clients (`0.37` vs `0.03` req/s at 1 client; `0.78` vs `0.06` req/s at 2 clients) while cutting tablet-server CPU per query by **3.6–3.7×** (`10.8–11.0` vs `39.6–40.1` CPU-s/query) and endpoint CPU by **>10×**. Under higher concurrency, the 8-tserver cluster saturated on tablet-server CPU (13.6–18.6 aggregate cores) and pod memory (all eight pods reached their 2 GiB cgroup limit) while the endpoint JVM stayed largely idle. Enabling `adaptive-lookups=true` avoided the 16–32 client throughput dip (`1.50` vs `1.07` req/s at 32 clients; p99 `21.38` vs `30.01` s), whereas `server-default` remained fastest at 4–8 clients (`5.34` s p95 at 4 clients vs `7.85` s for adaptive).

### Setup and checks

- **Cluster shape:** k3s context `k3s`, namespace `accumulo`, four arm64 Ubuntu 22.04.5 nodes (8 CPUs, ~31 GiB RAM each). Eight tablet servers on StatefulSet revision `accumulo-tserver-b996d7f87` (request `500m` CPU / `2Gi` RAM, limit `2Gi` RAM), each verified with Java 17 iterator JAR SHA-256 `d1c76e3aaead30f54b7ad67fc4f954137dfdf7808f96f17ecd40ee15d965257d`. All 10 `b500m_` tables (194/194 tablets) were verified online before and after every concurrency level with zero pod restarts.
- **Endpoint host:** Single local Apple M4 Pro host (12 CPUs, 24 GiB RAM, macOS 27.2.1), Oracle GraalVM JDK 25.0.5.1, `tripatha.sparql-1.0.0-SNAPSHOT.jar` with `-Xms2g -Xmx2g -XX:+UseG1GC`, Tomcat `threads.max=200`, `max-connections=8192`, `max-keep-alive-requests=10000`, `tripatha.table-prefix=b500m_`, `text-index=true`, `geo-index=true`, `entity-index=true`, `entity-index-shards=16`, `rebuild-indexes=false`, `inference=false`. Credentials came from the local Accumulo client properties file only.
- **Queries and validation:** Reused the deterministic Phase 8.4.4 500M query texts (`class-2`, `class-3`, `class-attrs`, `class-3-count`, `star-in`). A 1-client smoke test verified identical sorted-TSV SHA-256 signatures and expected row counts across all five templates (`7,149`, `7,149`, `8,568`, `1`, `159,795`). Because `star-in` returned a 15.5 MB TSV response in 52.3 s (server) / 47.7 s (client) at 1 client, it was excluded from the 1–32 client HTTP mix. The concurrent mix cycled `class-2,class-3,class-attrs,class-3-count` using `bench-http.py` (`--warmup 8 --requests 32`, `--timeout 300` for server runs; `--warmup 4 --requests 16`, `--timeout 600` for client runs), validating exact result signatures against `server-default` at every level.
- **Code changes for testing:** Exposed `tripatha.entity-index-servers` (default `true`) in `RyaProperties` / `RyaStoreConfiguration` so server and client runs differed only in that flag, and added `--timeout` (default `90` s) to `tripatha.loader/bench-http.py`. No query defaults changed.
- **Telemetry and limitations:** Endpoint CPU (`ps cputime`), RSS, and G1GC pauses (`-Xlog:gc*`), plus exact per-tserver cgroup `cpu.stat` and `memory.current`, were collected per level (covering reference, warmup, and timed queries). Tablet-server JVM GC logs, HDFS DataNode disk I/O, block-cache hit rates, network interface bytes, and open-loop fixed-rate (`--rate`) trials were not collected. Raw CSV/JSON outputs are stored under `tripatha.loader/target/phase8/phase8.5/`.

### Concurrent mixed-workload results

| Variant | Clients | QPS | Wall p50 / p95 / p99 (s) | First-row p50 / p95 (s) | Endpoint CPU (s) / RSS (MiB) / GC (n, ms) | TServer CPU (s) / Avg cores / Mem (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `server-default` | 1 | 0.37 | 1.49 / 16.88 / 21.84 | 0.75 / 2.13 | 10.13 / 895 / 1, 8.1 | 475.2 / 3.81 / 1928–2046 |
| `server-default` | 2 | 0.78 | 1.91 / 12.00 / 16.78 | 0.73 / 2.20 | 3.28 / 1311 / 2, 25.8 | 486.2 / 6.82 / 1928–2046 |
| `server-default` | 4 | 1.34 | 2.60 / 5.34 / 8.41 | 0.88 / 2.83 | 2.59 / 1336 / 1, 7.6 | 542.9 / 10.38 / 1932–2046 |
| `server-default` | 8 | 1.54 | 3.50 / 13.99 / 15.77 | 1.63 / 5.83 | 2.25 / 1457 / 1, 8.7 | 611.8 / 14.45 / 1946–2046 |
| `server-default` | 16 | 0.93 | 8.84 / 19.51 / 24.51 | 4.03 / 11.14 | 2.06 / 1405 / 2, 19.0 | 642.0 / 9.93 / 2023–2046 |
| `server-default` | 32 | 1.07 | 17.55 / 22.11 / 30.01 | 10.12 / 17.86 | 2.83 / 1193 / 1, 23.8 | 650.1 / 15.17 / 2046–2046 |
| `server-adaptive` | 1 | 0.35 | 2.13 / 16.86 / 22.96 | 0.75 / 2.20 | 10.86 / 799 / 1, 9.0 | 475.6 / 3.66 / 2046–2046 |
| `server-adaptive` | 2 | 0.78 | 2.14 / 10.18 / 17.18 | 0.75 / 2.19 | 4.72 / 1192 / 2, 40.6 | 487.1 / 6.92 / 2046–2046 |
| `server-adaptive` | 4 | 1.27 | 2.33 / 7.85 / 8.38 | 0.86 / 4.20 | 3.41 / 648 / 1, 6.4 | 536.2 / 9.34 / 2043–2046 |
| `server-adaptive` | 8 | 1.31 | 4.39 / 13.35 / 14.90 | 1.35 / 7.35 | 2.65 / 508 / 1, 25.9 | 587.0 / 13.60 / 2046–2046 |
| `server-adaptive` | 16 | 1.34 | 10.73 / 20.80 / 21.64 | 4.21 / 11.67 | 2.38 / 779 / 2, 56.4 | 641.4 / 15.00 / 2044–2046 |
| `server-adaptive` | 32 | 1.50 | 17.65 / 21.21 / 21.38 | 9.35 / 18.77 | 3.90 / 688 / 1, 47.4 | 646.5 / 12.97 / 2046–2046 |
| `server-t4` | 1 | 0.37 | 2.11 / 17.20 / 18.27 | 0.75 / 2.16 | 12.11 / 1008 / 1, 23.6 | 473.8 / 3.75 / 2046–2046 |
| `server-t4` | 2 | 0.76 | 2.14 / 12.08 / 17.03 | 0.75 / 2.17 | 7.03 / 1203 / 2, 36.9 | 481.4 / 6.79 / 2046–2046 |
| `server-t4` | 4 | 1.13 | 2.44 / 9.84 / 10.63 | 0.98 / 6.53 | 6.27 / 1423 / 1, 13.2 | 530.7 / 8.44 / 2046–2046 |
| `server-t4` | 8 | 1.47 | 3.48 / 16.49 / 17.57 | 1.71 / 6.73 | 5.76 / 1517 / 1, 15.7 | 597.9 / 16.27 / 2046–2046 |
| `server-t4` | 16 | 1.58 | 8.41 / 19.51 / 19.53 | 3.34 / 9.69 | 4.94 / 1588 / 2, 34.1 | 637.5 / 18.62 / 2043–2046 |
| `server-t4` | 32 | 1.06 | 17.40 / 30.02 / 30.10 | 10.91 / 18.25 | 4.67 / 1503 / 1, 21.3 | 650.3 / 15.04 / 2046–2046 |
| `client-default` | 1 | 0.03 | 14.51 / 291.02 / 291.02 | 0.84 / 13.51 | 58.46 / 1466 / 20, 332.7 | 962.8 / 1.33 / 2046–2046 |
| `client-default` | 2 | 0.06 | 14.40 / 156.46 / 156.46 | 0.93 / 154.15 | 38.29 / 1554 / 20, 294.2 | 949.9 / 1.85 / 2046–2046 |

Per-template median / max wall latency (s) across concurrency levels:

| Variant | Clients | `class-2` | `class-3` | `class-attrs` | `class-3-count` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `server-default` | 1 | 0.41 / 0.42 | 1.51 / 2.18 | 3.04 / 21.84 | 1.47 / 2.15 |
| `server-default` | 4 | 0.68 / 0.94 | 2.50 / 3.11 | 4.22 / 8.41 | 2.60 / 3.10 |
| `server-default` | 8 | 1.34 / 1.74 | 3.50 / 5.74 | 8.55 / 15.77 | 3.28 / 6.02 |
| `server-default` | 16 | 4.46 / 5.59 | 9.27 / 12.51 | 16.02 / 24.51 | 9.85 / 12.67 |
| `server-default` | 32 | 11.41 / 14.06 | 17.55 / 19.34 | 20.32 / 30.01 | 16.80 / 19.22 |
| `server-adaptive` | 8 | 1.01 / 1.53 | 4.39 / 9.22 | 8.47 / 14.90 | 4.26 / 10.55 |
| `server-adaptive` | 16 | 3.71 / 6.65 | 11.61 / 13.11 | 15.31 / 21.64 | 10.73 / 12.66 |
| `server-adaptive` | 32 | 10.45 / 13.50 | 16.74 / 18.76 | 20.68 / 21.38 | 17.67 / 18.94 |
| `server-t4` | 16 | 4.96 / 5.66 | 9.00 / 13.89 | 14.28 / 19.53 | 8.88 / 11.42 |
| `server-t4` | 32 | 12.21 / 15.07 | 17.57 / 19.08 | 29.73 / 30.10 | 17.39 / 19.00 |
| `client-default` | 1 | 26.08 / 30.97 | 13.24 / 18.42 | 23.49 / 291.02 | 8.66 / 13.51 |
| `client-default` | 2 | 16.46 / 21.67 | 13.61 / 21.92 | 9.79 / 156.46 | 9.95 / 154.15 |

### Saturation and operational findings

- **Client-side failure modes:** In the initial 32-request 1-client `client-default` run, a `class-attrs` request hit the 300 s query timeout mid-stream (`QueryInterruptedException`), truncating the TSV response. With a 600 s timeout and 16 timed requests, `client-default` completed 1 and 2 clients with severe tail spikes (`291.0 s` on `class-attrs` at 1 client; `156.5 s` and `154.2 s` at 2 clients) and failed at 4 clients with `BrokenPipeError` when idle keep-alive sockets exceeded Tomcat's 60 s keep-alive timeout while waiting at the warmup barrier for slower workers.
- **Cluster saturation:** All three server-side variants saturated the eight tablet servers between 8 and 16 clients (~1.3–1.6 req/s aggregate). Total tserver CPU per 44 queries rose 37% from `475 s` (1 client) to `650 s` (32 clients) as scan-thread and cache contention increased.
- **Lookup thread tuning:** Because `class-attrs` is the only template in the mix that performs post-intersection batch lookups (`14,319` ranges), lowering fixed lookup threads to 4 (`server-t4`) helped at 16 clients (`1.58` vs `0.93` req/s) but still degraded at 32 clients (`1.06` req/s, `class-attrs` p50 `29.73 s`). `adaptive-lookups=true` scaled lookup threads down smoothly as active queries grew, holding `1.50` req/s and `20.68 s` `class-attrs` p50 at 32 clients with half the endpoint RSS (`688` vs `1,193–1,503` MiB). Keep the default off until validated on multi-anchor open-loop traffic, and recommend `--tripatha.adaptive-lookups=true` for high-concurrency Accumulo deployments.

## Phase 8.4.4 server-side intersection

**13 December 2026 · Client [`f746416`](https://github.com/dgreco/tripatha/commit/f746416fc75ffd8ee7f5aa47117dc31e8ae17ee6) · 500M target · Eight Accumulo 2.1.6 tablet servers**

**Keep server intersection enabled and leave the merge ratio at 35.** With the iterators installed, the four multi-list queries ran 3.6–25.4 times as fast as the standard client plan. The server plan also beat the two-list client merge at ratio 46 in every timed run of those queries. All four queries use the same selective employer and nationality conditions. These results establish the benefit for that workload. They do not establish an optimal ratio for stores without the iterator.

- **Two lists.** On `class-2` the planner estimated 52,489 employer postings and 2,362,857 nationality postings. Server intersection admitted both lists. The tablet servers sent 7,149 matches. Including two planning entries, the client received 7,151 cells, compared with 59,640 for the standard plan and 2,414,680 for the client merge.
- **Three lists and follow-up lookups.** The server also intersected the full Person list on `class-3` and `class-attrs`. On `class-attrs`, only the label and optional birth date remained to fetch. The result retained all 8,568 rows, with 14,319 ranges in place of 209,977.
- **Counting.** `class-3-count` used `SubjectMergeCount`, returning one count per shard and three planning entries. All three result signatures matched the expected RDF integer 7,149, derived from the number of `class-3` bindings. The timing ranges for counting and listing those bindings overlapped. The count saved transfers, with 19 cells versus 7,152.
- **Single-list control.** `star-in` had only one eligible list. Grouping 16 shard scans into four saved 12 scans overall. Both strategies still prefetched two properties and read 551,264 cells across 380,015 ranges. The latency ranges overlapped, with medians of 28.14 and 28.18 s.

### Deployment and checks

The tablet servers run Java 17. The previous JAR targeted Java 25 and was absent from the servers. The [iterator module](tripatha.accumulo.iterators/README.md) now targets Java 17 using JDK 25. Both classes loaded on Java 17.0.21 in the same server image. The single read-only mount at `/opt/accumulo/lib/tripatha-iterators.jar` uses immutable ConfigMap `tripatha-iterators-d1c76e3aaead` with JAR SHA-256 `d1c76e3aaead30f54b7ad67fc4f954137dfdf7808f96f17ecd40ee15d965257d`.

The live StatefulSet rolled one server at a time starting at ordinal 7. After each step the new checksum matched, all eight tablet servers registered and all 194 benchmark tablets were online in two successive checks. The cluster source manifests are maintained separately. Preserve the ConfigMap and mount there when rebuilding. Reopen existing stores that cached a failed capability check.

A fresh client without the iterator JAR checked `EntityIntersectingIterator` on `b500m_entity`. Eight exact row counts with `RangeCountingIterator` on `b500m_spo` matched direct reads. The local build passed 11 iterator unit tests and 28 MiniAccumulo tests across `EntityIndexIT`, `SubjectMergeIT` and `CountedPatternIT`. No table settings, dataset, index definitions or query defaults changed.

### Same-run measurements

The [reproduction commands](tripatha.loader/README.md#verifying-server-side-intersection) use the Phase 8.4.3 store and its 16 entity shards. `server` uses the defaults. `client` disables server intersection. `client46` also raises the ratio to 46. Other settings, including range counting, stayed fixed. Changes below use `client` in the same JVM as the reference.

Each template ran in a fresh Java 25 JVM with three CPUs and a 1,280 MiB heap. Each strategy warmed up once. The starting strategy rotated over six rounds for the first three queries, three for the count and four for `star-in`. Nearest-rank p50 uses the lower middle sample for even counts. The p90 is the slowest sample. CPU is the median for the entire client JVM. Scans, ranges and cells include planning and come from a separate trace.

| Query | Strategy | p50 (s) | p90 (s) | p50 change | JVM CPU (s) | Scans | Ranges | Cells |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `class-2` | `server` | 0.474 | 0.502 | -96.1% | 0.070 | 5 | 18 | 7,151 |
| `class-2` | `client` | 12.032 | 12.801 | — | 1.760 | 177 | 52,507 | 59,640 |
| `class-2` | `client46` | 3.995 | 4.253 | -66.8% | 4.280 | 33 | 34 | 2,414,680 |
| `class-3` | `server` | 1.568 | 2.201 | -82.8% | 0.100 | 5 | 19 | 7,152 |
| `class-3` | `client` | 9.100 | 9.629 | — | 3.580 | 386 | 104,997 | 112,130 |
| `class-3` | `client46` | 5.607 | 5.794 | -38.4% | 4.690 | 57 | 7,184 | 2,421,830 |
| `class-attrs` | `server` | 2.574 | 3.228 | -72.5% | 0.690 | 56 | 14,319 | 22,140 |
| `class-attrs` | `client` | 9.357 | 9.639 | — | 6.210 | 805 | 209,977 | 222,254 |
| `class-attrs` | `client46` | 4.866 | 5.040 | -48.0% | 5.560 | 112 | 21,484 | 2,436,818 |
| `class-3-count` | `server` | 2.153 | 2.182 | -76.8% | 0.070 | 5 | 19 | 19 |
| `class-3-count` | `client` | 9.259 | 9.268 | — | 3.800 | 386 | 104,997 | 112,130 |
| `class-3-count` | `client46` | 5.275 | 5.328 | -43.0% | 5.260 | 57 | 7,184 | 2,421,830 |
| `star-in` | `server` | 28.137 | 29.367 | -0.2% | 10.850 | 1,337 | 380,015 | 551,264 |
| `star-in` | `client` | 28.182 | 30.482 | — | 10.270 | 1,349 | 380,015 | 551,264 |

All 14 comparisons of traced and untimed results passed. The four repeat queries also matched the Phase 8.4.3 query texts and result signatures, including duplicate bindings. All 71 timed runs returned the expected row counts. Recomputing the percentiles and CPU medians from the samples reproduced the reports. This single-client trial did not measure physical reads, server CPU or throughput under concurrency. Measure those costs and tail latency under simultaneous requests before tuning parallelism.

## Phase 8.4.3 lookup parallelism and merge selection

**13 December 2026 · [`f746416`](https://github.com/dgreco/tripatha/commit/f746416fc75ffd8ee7f5aa47117dc31e8ae17ee6) · 500M target · Eight Accumulo tablet servers**

**The two-list merge was fastest for all three class queries.** Raising the merge ratio from 35 to 46 cut median latency by 71% on `class-2`, 41% on `class-3` and 50% on `class-attrs`. Even the slowest merge run beat the fastest default run on each query. The client read 11–40 times as many cells. Keep the existing defaults until a concurrent workload measures how much of that extra traffic the cluster can sustain.

### What changed

- **Merge selection.** At ratio 46 the cutoff was 2,414,494 entries, just above the country list's 2,362,857. The plans merged country with employer and excluded the 17,365,170-entry Person list. In `class-2` this replaced 52,507 ranges with 34. Median client CPU rose from 1.75 to 4.27 s even as latency fell from 11.97 to 3.50 s. In `class-attrs` only the 7,149 survivors needed the remaining lookups and client CPU fell from 5.48 to 4.73 s.
- **Lookup chunks.** With 1,000 input rows and one lookup per subject, `class-2` can use 3, 7 or 15 chunks as the keys-per-thread setting falls from 256 to 128 to 64. Cell and range counts stayed constant. Median latency fell from 11.97 to 8.03 to 7.58 s, while scans rose from 177 to 386 to 805. For `class-attrs` the default already permits 15 chunks at a full window. The 64-key setting permitted 16, and the timing ranges overlapped.
- **Cost-based prefetch.** Holding the early nationality check fixed, 64 keys instead of 256 cut median latency from 13.20 to 8.59 s on `class-3` and 12.46 to 8.38 s on `class-attrs`. The cell and range counts stayed the same for each query. At a fixed 64 keys, enabling the check slowed `class-3` by 7.8% but reduced its client CPU by 24%. On `class-attrs` the check reduced median time by 4.4% and client CPU by 46%, with overlapping latency ranges. This trade-off depends on the work that remains after the check.
- **Fetching ahead.** Turning off the next-window fetch changed median latency by +2.9% on `class-3` and +0.6% on `class-attrs`. Both timing ranges overlapped the defaults. The query thread itself did more work, while whole-client CPU changed little.
- **Thread cap on `star-in`.** The default can use seven chunks for the 2,000 keys in a full window, despite its cap of 16. Capping it at four increased p50 by 10.0% and reduced client CPU by 7.2%. With 64 keys per thread, the full window reached the 16-chunk cap and p50 fell by 5.9%, at 15.0% more client CPU. Disabling prefetch ahead raised p50 by 2.4% with overlapping timing ranges. All four strategies used 380,015 ranges and read 551,264 cells.

**Server capability matters.** A separate untimed `class-2` plan confirmed that Accumulo could not load `EntityIntersectingIterator` for `b500m_entity`. The client intersected the two lists across 16 shards. The `server_intersection` column in `strategies.csv` records the requested setting. The actual path depends on the store's capability check. If server intersection is available, the planner can ignore the ratio and the amount of data sent to the client can change substantially. Confirm iterator deployment and retest that path before tuning the global merge threshold.

### Trial design and results

The [reproduction commands](tripatha.loader/README.md#separating-lookup-parallelism-from-merge-selection) show the settings for each strategy. The trial reused the `b500m_` store, 16 entity shards and client limits from Phase 8.4.2. The generator fingerprint matched the previous run. A single three-CPU client with a 1,280 MiB heap ran one query at a time. Each template started a new Java 25 JVM. Server caches were left intact.

Each strategy had one warm-up, then four timed runs for `class-2` and `star-in` or six for `class-3` and `class-attrs`. Every strategy ran once in each position. The nearest-rank p50 is the lower middle sample and p90 is the maximum. Changes use the default in the same JVM. JVM CPU covers the client process. Scans, ranges and cells come from an untimed trace and describe work visible to the client. The trial did not measure physical disk reads or server CPU.

| Query | Strategy | p50 (s) | p90 (s) | p50 change | JVM CPU (s) | Scans | Ranges | Cells |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `class-2` | `default` | 11.97 | 12.15 | — | 1.75 | 177 | 52,507 | 59,640 |
| `class-2` | `keys128` | 8.03 | 8.53 | -33.0% | 2.28 | 386 | 52,507 | 59,640 |
| `class-2` | `keys64` | 7.58 | 7.65 | -36.7% | 2.64 | 805 | 52,507 | 59,640 |
| `class-2` | `merge46` | 3.50 | 3.82 | -70.8% | 4.27 | 33 | 34 | 2,414,680 |
| `class-3` | `default` | 8.64 | 8.99 | — | 2.98 | 386 | 104,997 | 112,130 |
| `class-3` | `keys64` | 7.97 | 8.21 | -7.8% | 3.46 | 879 | 104,997 | 112,130 |
| `class-3` | `noAhead` | 8.89 | 9.21 | +2.9% | 2.97 | 386 | 104,997 | 112,130 |
| `class-3` | `merge46` | 5.06 | 5.42 | -41.5% | 4.30 | 57 | 7,184 | 2,421,830 |
| `class-3` | `cost` | 13.20 | 13.68 | +52.8% | 1.89 | 201 | 59,657 | 66,790 |
| `class-3` | `cost64` | 8.59 | 9.66 | -0.6% | 2.62 | 912 | 59,657 | 66,790 |
| `class-attrs` | `default` | 8.84 | 9.11 | — | 5.48 | 805 | 209,977 | 222,254 |
| `class-attrs` | `keys64` | 8.77 | 9.25 | -0.8% | 5.63 | 893 | 209,977 | 222,254 |
| `class-attrs` | `noAhead` | 8.89 | 8.96 | +0.6% | 5.35 | 805 | 209,977 | 222,254 |
| `class-attrs` | `merge46` | 4.42 | 4.72 | -50.0% | 4.73 | 112 | 21,484 | 2,436,818 |
| `class-attrs` | `cost` | 12.46 | 12.73 | +40.9% | 2.20 | 256 | 73,957 | 81,778 |
| `class-attrs` | `cost64` | 8.38 | 8.94 | -5.2% | 3.02 | 946 | 73,957 | 81,778 |
| `star-in` | `default` | 27.71 | 28.42 | — | 9.88 | 1,349 | 380,015 | 551,264 |
| `star-in` | `keys64` | 26.07 | 26.18 | -5.9% | 11.36 | 3,072 | 380,015 | 551,264 |
| `star-in` | `threads4` | 30.48 | 30.85 | +10.0% | 9.17 | 782 | 380,015 | 551,264 |
| `star-in` | `noAhead` | 28.37 | 28.53 | +2.4% | 9.88 | 1,349 | 380,015 | 551,264 |

All 20 comparisons matched Phase 8.4.2 on query text and the signature of projected columns and unordered bindings, including duplicates. All 104 timed executions returned their expected row counts. The individual samples reproduced the reported percentiles and CPU medians. The [lookup chunk calculation](tripatha.sail/src/main/java/org/tripatha/rdftriplestore/evaluation/BatchLookup.java) reproduced every scan count for the single-list plans. All three `merge46` plans showed a two-list merge.

## Phase 8.4.2 distributed Accumulo join trial

**13 December 2026 · [`f746416`](https://github.com/dgreco/tripatha/commit/f746416fc75ffd8ee7f5aa47117dc31e8ae17ee6) · 500M target · Eight Accumulo tablet servers**

**Keep cost-based prefetch opt-in.** On this store, testing nationality first increased p50 by 45% on `class-3` and 36% on `class-attrs`. It reduced client JVM CPU time and the number of cells read. For both templates, even the fastest timed run with the early check was slower than the slowest default run. A lower lookup count alone cannot predict distributed latency.

### Method

The [four-strategy trial](tripatha.loader/README.md#automated-join-regression-checks) used the existing `b500m_` store with 66,789,114 generated entities, 16 entity shards and ready text, geo and entity indexes. The generator fingerprint matched the 500M configuration. The store reported version 1.2.0, datatype markers and no stored value histograms. No tables were loaded, rebuilt or compacted for the trial.

One client ran each template in a fresh Temurin 25.0.5.1 JVM with a 1,280 MiB heap and a three-CPU limit. Server caches were left intact. Each strategy ran one warm-up, then four timed repetitions with the first strategy rotating each round. The timeout was 600 seconds per execution. Each strategy also ran once with tracing and once without tracing to compare result signatures outside the timings.

The default uses a merge ratio of 35. `cost` enables `query.join.costbasedprefetch`, `noMerge` sets `query.join.mergeratio=0`, and `noMergeCost` applies both. All four keep the 1,000-row maximum window, 16 lookup threads and prefetch ahead. The zero ratio also disables single-list slicing.

### Measured results

The pairs below are p50 / p90 in seconds. With four observations, the benchmark's nearest-rank p50 is the second-fastest observation and p90 is the maximum. Use these results for a within-run comparison. They do not establish production tail latency or concurrent throughput.

| Query | Rows | Default | Cost-based | Merge off | Merge off + cost |
| --- | ---: | ---: | ---: | ---: | ---: |
| `class-2` | 7,149 | 11.22 / 11.38 | 11.21 / 11.40 | 11.30 / 11.69 | 11.31 / 11.63 |
| `class-3` | 7,149 | 8.72 / 8.98 | 12.65 / 12.97 | 8.83 / 9.01 | 12.99 / 13.24 |
| `class-attrs` | 8,568 | 9.09 / 9.28 | 12.34 / 12.56 | 8.91 / 9.14 | 12.65 / 12.74 |
| `star-in` | 159,795 | 27.95 / 28.65 | 27.91 / 28.25 | 27.97 / 28.62 | 28.30 / 28.72 |

The next table shows default → cost-based prefetch at a merge ratio of 35. Scans, ranges and cells come from an untimed trace. JVM CPU is median CPU time in the client process, excluding the tablet servers.

| Query | Scans | Ranges | Cells | Client JVM CPU (s) |
| --- | ---: | ---: | ---: | ---: |
| `class-2` | 177 → 177 | 52,507 → 52,507 | 59,640 → 59,640 | 1.92 → 1.91 |
| `class-3` | 386 → 201 | 104,997 → 59,657 | 112,130 → 66,790 | 3.64 → 2.50 |
| `class-attrs` | 805 → 256 | 209,977 → 73,957 | 222,254 → 81,778 | 5.87 → 2.68 |
| `star-in` | 1,349 → 1,349 | 380,015 → 380,015 | 551,264 → 551,264 | 10.82 → 11.02 |

All 16 input and strategy checks matched the reference, including projected names, values and duplicates. All 64 timed executions returned the expected row count for their query. The two queries projecting just `?p` also had identical result digests. The measured `class-3` and `class-attrs` splits cut client JVM CPU by 31% and 54% respectively. The trial did not measure server CPU.

### What the plans explain

- **Why `class-2` skipped the merge.** The employer list had 52,489 entries. The country list had 2,362,857, above the cutoff of 35 × 52,489 = 1,837,115. The additional Person list in `class-3` had 17,365,170 entries. Both queries skipped the multi-list merge. The default sliced the employer list and `noMerge` read it in one scan. This comparison therefore cannot establish whether forcing a two-list merge would help.
- **Why a shorter query can take longer.** `class-2` used a batched nationality lookup and took 11.22 s. The default `class-3` fetched nationality and Person together with prefetch ahead and took 8.72 s. The old 78 s and 29 s timings were not reproduced. The current plans show the same ordering, with a much smaller gap.
- **What the cost estimate got right.** It predicted 7,143 of the 52,489 employees would survive the nationality check. The query retained 7,149. The `class-3` plan then used two sequential batched joins. For `class-attrs`, only survivors needed the Person, label and optional birth date lookups. The estimate was close even though the split increased latency.
- **How the split affects parallelism.** For these disjoint ranges, [`BatchLookup`](tripatha.sail/src/main/java/org/tripatha/rdftriplestore/evaluation/BatchLookup.java) assigns one chunk per 256 keys, rounded down, with a minimum of one and a cap of 16. A full window with one, two or four keys per subject can use 3, 7 or 15 chunks respectively. The separate nationality check uses three chunks at that full window size. This changes how much work can overlap as well as how many keys are read. A controlled test of chunk size and prefetch ahead would separate their effects.
- **What changed on `star-in`.** The earlier 96 s result did not repeat. All four strategies used entity prefetch for the label and employer. Only the `knows` pattern had a constant object. That left no second list to merge or required constant to check first. All four read 551,264 cells and returned 159,795 rows, with p50 between 27.91 and 28.30 s. The trace summary includes the scans beyond the 1,000-event detail limit. This trial kept the thread limit fixed, so the earlier lack of improvement from 4 to 16 threads remains an open question.

The trace counts agree with the chunk calculation. Windows of 64, 128, 256, 512 and then up to 1,000 rows over 52,489 subjects yield 160, 369 or 788 lookup scans for one, two or four keys per subject. The 7,149 survivors need another 24 scans for one key or 79 for three. Adding one planning scan and 16 driver scans gives 177 for `class-2`, 386 → 201 for `class-3` and 805 → 256 for `class-attrs`. With slicing disabled each count falls by 15.

## Phase 8.4.1 join regression suite

**13 December 2026 · Java 25 · Local validation**

[`bench.sh --regression`](tripatha.loader/README.md#automated-join-regression-checks) compared four strategies on a copy of the 10M RocksDB dataset. Each of six queries ran four warm-ups and 12 timed repetitions per strategy, rotating the first strategy. A second run used the first as its baseline. All 24 pairs matched on projected columns, unordered bindings with duplicates, and storage counts (scans, ranges and cells). The first input for each strategy also produced the same answer with tracing enabled.

| Query | Default p50, first / replay (ms) | Cost-based p50, first / replay (ms) | Cells, default → cost-based |
| --- | ---: | ---: | ---: |
| `class-3` | 10.27 / 8.48 | 8.27 / 7.03 | 5,379 → 3,159 |
| `class-attrs` | 16.41 / 13.11 | 9.53 / 8.22 | 10,690 → 3,806 |
| `class-3-count` | 9.64 / 9.03 | 7.99 / 7.86 | 5,379 → 3,159 |
| `class-2` | 7.43 / 6.29 | 7.30 / 6.26 | 2,846 → 2,846 |
| `star-in` | 36.60 / 30.11 | 37.18 / 31.25 | 25,445 → 25,445 |
| `star-optional` | 11.51 / 9.68 | 11.42 / 9.99 | 9,345 → 9,345 |

Both runs recorded the early nationality check on the first three queries only. The other strategies were merge ratio 35 and disabled entity prefetch. On `class-attrs` the higher merge ratio read 50,657 cells and disabling prefetch required 379 scans, versus 3,806 cells and 15 scans with cost-based prefetch. The variation in latency between runs with identical storage work is a reason to compare strategies within a run and set any latency limit for the target environment.

The full RocksDB sweep passed 90 input and strategy checks across 37 templates, including two sets of anchors per selective query. Accumulo and HBase mini-clusters each passed eight checks on 100k triples. Deliberately changing inference, altering a saved answer digest at the same row count and lowering a saved time below the allowed budget each produced a failing report. The [distributed 500M trial](#phase-842-distributed-accumulo-join-trial) followed with the same benchmark.

## Phase 8.3 cost-based prefetch

**13 December 2026 · Phase 8.2 working tree · Java 25 · 10M generated triples on RocksDB**

The [new prefetch policy](docs/ARCH.md#2029-checking-a-required-pattern-before-prefetch-o38) is opt-in. The existing merge rule gets the first choice. If a star still needs separate lookups, the planner can check one required condition before fetching the remaining attributes. The [benchmark commands](tripatha.loader/README.md#comparing-prefetch-strategies) compare the four strategies on the same store.

### Results

Two passes each alternated four variants for five warm-ups and 18 timed executions per query and variant. The second pass reversed variant order. Each pair below gives the two medians in milliseconds. Storage totals come from a separate traced execution.

| Query | Existing default | Cost-based prefetch | Merge ratio 35 | Entity prefetch off |
| --- | ---: | ---: | ---: | ---: |
| `class-3` | 8.86 / 8.68 | 7.65 / 7.14 | 7.08 / 6.68 | 7.47 / 7.11 |
| `class-attrs` | 13.57 / 13.34 | 9.07 / 8.64 | 8.50 / 8.36 | 9.50 / 9.19 |
| `class-3-count` | 10.81 / 10.91 | 9.27 / 9.92 | 7.44 / 7.08 | 8.85 / 10.05 |
| `class-2` | 6.72 / 6.49 | 6.67 / 6.66 | 6.36 / 6.08 | 7.00 / 6.42 |
| `star-in` | 33.20 / 32.48 | 33.11 / 32.35 | 33.07 / 31.30 | 40.13 / 38.30 |
| `star-optional` | 10.43 / 9.66 | 10.04 / 9.60 | 10.11 / 9.83 | 25.98 / 25.80 |

| Query | Result rows | Scans, default → cost-based | Ranges, default → cost-based | Cells, default → cost-based |
| --- | ---: | ---: | ---: | ---: |
| `class-3` | 312 | 18 → 15 | 5,068 → 2,848 | 5,379 → 3,159 |
| `class-attrs` | 361 | 21 → 15 | 10,134 → 3,474 | 10,690 → 3,806 |
| `class-3-count` | 1 | 18 → 15 | 5,068 → 2,848 | 5,379 → 3,159 |

The country check was expected to retain 345 employees and retained 312. The estimate for `class-attrs` fell from 10,128 to 3,567 lookup keys. The first batched join checks nationality. The remaining chain prefetches type, labels and optional birth dates together, saving 6,660 ranges. With entity prefetch disabled entirely, that query needed 379 scans. For `class-3` there is only one lookup left, so both lookups use batched joins.

Raising the merge ratio to 35 was the fastest local option for all three affected queries. It read 50,657 cells for `class-attrs` and 50,010 for each of the other two. Choosing this globally would also change `class-2`, which has no later attributes to defer. The new policy leaves that query and the existing merge cutoff alone.

### Scope and checks

Across the 29 default and eight selective templates, the opt-in policy changed storage work for just the three queries above. All 37 retained their row counts, planning scan counts and planning entries. Additional traces confirmed that a 20,000-row batch kept the original chain, an existing two-list merge took precedence, and a sliced single driver could still use the check.

A separate comparison matched projected column order, row counts and sorted row digests, including duplicates, against the pre-change build. It covered all 29 default queries with the setting off and on, plus each of the three affected queries with a sliced driver, two-row windows, a higher merge ratio and disabled entity prefetch. All 70 cases matched with tracing off and on.

The standalone Spring Boot endpoint returned identical result digests for `class-2`, `class-3`, `class-attrs`, `class-3-count`, `star-optional` and `class-large` before and after enabling `tripatha.cost-based-prefetch`. The server-sent events reported the split for the three affected queries, including the join prepared under `COUNT`. The scan and cell totals matched the in-process runs.

The RocksDB build for standalone, loader and their dependencies passed 817 tests and skipped 24. The local Accumulo and HBase clusters each passed 19 targeted tests covering prefetch, merge selection, planning reads and query tracing. Rebuilding with `bench.sh --build` reproduced the same six benchmark plans and storage counts.

Keep the setting off by default. The cost estimate assumes independent membership within a class. A correlated population can pass the first check more often than expected, making the extra batch unnecessary. A distributed trial should include both high and low overlap, request concurrency, cold and warm caches, and the backend's normal merge ratio.

## Phase 8 optimizer diagnostics and cardinality estimates

**13 December 2026 · baseline `ed22cae` · Java 25 · RocksDB · 10M generated triples**

Keep the current defaults. The largest error was in a subproperty inference estimate. For constant stars, exact input counts still left a choice between reading a long list and doing many point lookups. The [explanation commands](tripatha.loader/README.md#explaining-join-plans) reproduce these measurements. The distributed cluster was outside this local run.

### Comparing the same quantities

The 22 queries in `--suite estimates` include independent SELECTs for the inputs to each join. A counter describes a pattern before other variables are bound. A range estimate describes candidate cells before the final filter. The planner's join cost uses the larger input, so it cannot predict the overlap of two lists.

| Input | Planner estimate | Matching rows from independent SELECT |
| --- | ---: | ---: |
| `employer` | 2,532 | 2,532 |
| `country` | 47,218 | 47,218 |
| `people` | 347,303 | 347,303 |
| `incoming` | 8,795 | 8,795 |
| `observations` | 240,441 | 240,441 |
| `property` | 56,173 | 56,173 |
| `results` | 240,441 | 240,441 |
| `member`, explicit only | 1 | 0 |
| `member`, inference enabled | 242,875 | 2,532 |

**Inference.** The ontology makes `worksFor` a subproperty of `memberOf`. For one bound employer, the inferred pattern sums the entire `worksFor` predicate (242,874) and one for the missing `memberOf` counter, overestimating by 95.9×. The explicit employer counter already gives 2,532.

An experimental build outside the repository summed predicate-object counters for the bound employer with the same missing-counter rule. This reduced the estimate to 2,533. The inferred country join still started with the two fixed ontology statements and returned 312 people in 17 scans and 2,847 entries, including five planning scans and three planning entries. The improved estimate left the join order and storage work unchanged, so the experimental rule remains out of production. Look for an inference query whose order actually changes before revisiting it.

**Correlation.** Only 312 of 2,532 employees matched the country (12.3%). Assuming independence within Person would predict 344 from 2,532 × 47,218 / 347,303. Adding Person in `class-3` retains all 312. The global Person count says little about the cost of checking it before the country eliminates 2,220 employees.

**OPTIONAL.** Requiring email returned 1,500 rows. Making email optional preserved all 2,532 employees. Joining the labels alone produced 3,005 rows, exactly the output size of `star-optional` with both optional attributes. Multiple labels explain the extra rows. The global email counter of 208,600 cannot estimate the number of matches among these employees.

### Join choices

On a disposable copy of the same store, each timing comparison alternated variants after three warm-ups and took the median of nine runs. Each variant had a separate traced execution for storage totals. Times are local observations.

| Query | Default p50 | Merge ratio 35 | Entity prefetch off | Scans, default → prefetch off |
| --- | ---: | ---: | ---: | ---: |
| `class-2` | 6.69 ms | 7.39 ms | 6.85 ms | 12 → 12 |
| `class-3` | 9.97 ms | 6.85 ms | 7.21 ms | 18 → 15 |
| `star-in` | 34.69 ms | 36.60 ms | 38.88 ms | 42 → 52 |
| `star-optional` | 11.16 ms | 10.87 ms | 32.62 ms | 19 → 6,022 |

RocksDB's merge ratio of 8 admits up to 20,256 entries here. It rejects the country list. `class-2` then batches one lookup and `class-3` prefetches two. At ratio 35 the cutoff is 88,620. Both queries merge employer and country, leaving Person for the 312 survivors in `class-3`. Its range count falls from 5,068 to 323 while entries read rise from 5,379 to 50,010. For `class-2`, the same merge reads 49,697 entries instead of 2,846. A second comparison produced a small change in the opposite direction for `class-2`. Neither result justifies raising the global ratio.

The benchmark previously counted individual trace events, which stop at 1,000. For `star-optional` without prefetch this missed 5,022 scans. The updated benchmark reads the summary for all 6,022 scans, 8,547 ranges and 10,067 cells. Recheck older runs at the detail limit before relying on their storage totals.

### Range selection

All three joins have a cap of 56,173 from the observed property. The filtered inputs come from `range-double`, `range-mid` and `range-wide`. The final joined rows add the property and class restrictions.

| Filter | Estimate used in join | Filtered input rows | Joined rows | Planning entries, default / histogram off | p50 ms, default / histogram off / count disabled |
| --- | ---: | ---: | ---: | ---: | ---: |
| `?v > 60` | 924 counted | 922 | 218 | 1,232 / 928 | 9.02 / 8.21 / 7.68 |
| `?v > 40` | 21,975 counted | 21,951 | 5,233 | 22,283 / 21,979 | 92.18 / 91.98 / 83.76 |
| `?v > 0` | 218,566 histogram | 218,548 | 51,116 | 308 / 56,177 | 139.97 / 157.02 / 734.54 |

The histogram adds 304 entries for the two narrower ranges, which still need a count. On the wide range it avoids a capped count and saves 55,869 planning entries net. With counting disabled, the 10% heuristic gives 24,044.1 for every range, chooses the wide range as driver and raises the range count from 56,185 to 437,101. Retain the histogram path. Any cheaper selection rule needs to preserve this wide-range decision.

### Verification

Against the baseline, the revised build matched rows, scans, ranges and cells on 11 queries with two warm-ups and five timed repetitions. They covered `lookup`, `star-in`, `star-optional`, `chain-limit`, `prefix`, `class-2`, `class-3` and all four `class-value` queries. Only storage work was compared across builds.

A separate check compared the baseline, the revised build and the revised build with tracing. All 29 default SELECTs and 15 additional cases matched on projected column order, row count and SHA-256 of sorted row hashes, preserving duplicates and ignoring row order. The extra cases covered the inferred equivalent of `class-2`, the four star queries under both join variants, and the three numeric filters under both range variants.

The RocksDB Maven build for standalone and loader with their dependencies passed 813 tests and skipped 24. The local Accumulo and HBase clusters each passed 63 targeted tests covering tracing, inference, planning reads, join strategies, range estimation and the HTTP event stream. The benchmark script also reproduced the explicit and inferred counts after rebuilding the modules.

## Phase 7 regression checks

**13 December 2026 · baseline `8cf352f` · Java 25 · RocksDB**

After extracting counter selection into `PatternConstants`, I compared both builds on a disposable copy of the same 10M generated store. Each build ran the 11 queries below with two warm-ups and four repetitions. JoinBench collected a separate trace for each query. **All four counts matched across both builds** for every query. The test suites ran on the same host, so this comparison covers storage work only.

| Query | Rows | Scans | Ranges | Cells read |
| --- | ---: | ---: | ---: | ---: |
| `lookup` | 8 | 2 | 2 | 9 |
| `star-in` | 7,281 | 42 | 17,594 | 25,445 |
| `star-optional` | 3,005 | 19 | 7,601 | 9,345 |
| `chain` | 2,813 | 20 | 4,822 | 6,940 |
| `chain-limit` | 10 | 3 | 13 | 35 |
| `range-number` | 387 | 3 | 3 | 390 |
| `prefix` | 521 | 2 | 2 | 522 |
| `class-value` | 218 | 11 | 1,850 | 3,296 |
| `class-value-int` | 201 | 20 | 5,296 | 6,850 |
| `class-value-mid` | 5,233 | 96 | 43,908 | 71,442 |
| `class-value-wide` | 51,116 | 181 | 56,185 | 353,095 |

The [HTTP driver](tripatha.loader/README.md#http-concurrency) compared the JVM endpoint with the saved Phase 6 signatures for all 29 JoinBench SELECT templates and eight additional queries. Both fixed and adaptive lookups preserved column order, row counts and the digest of sorted rows, including duplicates. This check ignores row order. The extra queries also passed with tracing enabled.

The [automated regression checks](docs/ARCH.md#19-test-infrastructure) use smaller fixtures on each backend. They verify query results and storage work independently of machine speed. For a trace to count as complete, every scan must have a matching end event and no scan may still be open when the query finishes.

### Phase 7 local verification

| Java 25 run | Passed | Skipped | Failures or errors |
| --- | ---: | ---: | ---: |
| RocksDB, standalone and loader with upstream modules | 807 | 24 | 0 |
| Accumulo, selected integration tests | 99 | 0 | 0 |
| HBase with coprocessor counters, same selection | 99 | 0 | 0 |
| HBase with increment counters, storage metadata and entity index | 15 | 0 | 0 |

The selected integration tests cover store metadata, the entity index, inference, join planning, value ranges, the HTTP endpoint and tracing. The HBase coprocessor run included the stricter scan checks. After adding them, I repeated `BatchedJoinIT` and `ValueRangeIT` on RocksDB and Accumulo together with the two new `ReadTraceTest` cases. Each follow-up run passed all 20 tests. Those runs overlap the table. The five Python benchmark tests also passed.

## Phase 6 experiments

**13 December 2026 · baseline `86454bc` · Java 25 · RocksDB**

The [HTTP harness](tripatha.loader/README.md#http-concurrency) is now in the repository. The tests used disposable copies of the same 10M generated dataset, with text and geo indexes. The load generator and endpoint shared a 12-processor macOS arm64 host. Timings are local measurements and varied between passes. These results do not set a capacity target for a cluster.

### Lookup parallelism

Keep the fixed default. The opt-in `tripatha.adaptive-lookups=true` setting helped throughput under high concurrency in these trials, at a cost to some latency percentiles. It limits each new query to at most the available processors divided by active queries, rounded down, with a minimum of one and the existing per-query maximum. The active count includes streaming until completion or failure. Slow consumers can therefore reduce parallelism for other requests.

The same build ran with four threads, adaptive lookups capped at four and one thread, in that order and then in reverse. Each process used a 2 GiB heap and 64 warm-up requests per level. Each client had at most one outstanding query. These are pooled results from two 512-request trials per level. Request rates are total responses divided by total elapsed time. The mix cycled through `lookup`, `star-optional`, `prefix` and `star-in`, using TSV as in the [Phase 5 HTTP test](#http-concurrency-on-the-10m-store).

| Clients | Four threads, requests/s | Adaptive, requests/s | One thread, requests/s | Four threads p95 ms | Adaptive p95 ms | One thread p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 83.7 | 75.9 | 42.6 | 32.6 | 36.3 | 66.8 |
| 4 | 221.9 | 211.6 | 154.5 | 53.0 | 57.6 | 74.5 |
| 8 | 266.3 | 272.2 | 263.5 | 94.3 | 94.4 | 87.9 |
| 16 | 281.5 | 297.6 | 295.5 | 211.9 | 188.3 | 201.7 |
| 32 | 278.2 | 306.4 | 272.6 | 419.2 | 380.5 | 463.7 |
| 64 | 243.9 | 285.1 | 263.0 | 851.4 | 743.3 | 792.1 |

The original build with four threads reached 283.4 requests/s at 32 clients and 253.2 at 64. The fixed setting in the candidate was slightly slower at both levels. The experiment does not establish a general HTTP speedup. At 64 clients the candidate's four-thread passes differed substantially (314 and 199 requests/s). Adaptive throughput also varied (335 and 248). At one client both policies allow four threads. Differences there illustrate run-to-run noise.

Two more trials per configuration scheduled 1,200 requests each at 155 requests/s with 32 clients. All sustained about 154 requests/s. Completion p95 / p99 was 38.7 / 40.5 ms for four threads, 44.0 / 77.8 ms for adaptive and 81.2 / 92.4 ms for one thread. Repeat the comparison with representative traffic on separate hosts before changing a deployment.

### Query and allocation costs

The in-process tests used eight warm-ups and 28 timed runs per pass. The control ran first and last. Each cell count comes from a separate trace.

- **Growing windows.** `chain-limit` took 0.461 and 0.500 ms before the change, then 0.310 and 0.269 ms with slice-aware sizing. Reads fell from 209 to 35 cells. A small limit guides the initial batch only. The join can grow the window as needed.
- **Histograms.** A temporary JoinBench query, `SELECT ?co ?n WHERE { ?co rdfs:label ?l ; o:numberOfEmployees ?n FILTER(?n >= 10000) }` using the benchmark's prefixes, returned six rows in both builds. Reads fell from 171 to 18 cells in five scans. Medians were 0.726 and 0.734 ms before, 0.589 and 0.587 ms after. A histogram still helps when an estimate can exceed the cap. The narrow `class-value` query still read 3,296 cells in all four trials because its whole predicate did not fit the cap. The wide observation query read the same 353,095 cells in each pass. Its time varied from 136 to 147 ms.
- **Hashing.** A Java 25 probe hashed 50,000 closed ranges with 80-byte bounds. It alternated builds across four JVMs in the same order as the query comparison, with 20 warm-ups and 32 measured iterations per process. Median allocation per hash measured by the thread management bean fell from 80 bytes to zero. Time fell from 26.2 to 8.9 ns. Full join timings were mixed. For example, `chain-unused` took 8.61 ms in both control passes and 10.86 and 9.11 ms with the changes. The isolated gain does not predict end-to-end speedup.
- **Result writing.** On 50,000 three-binding rows the same probe measured 60 → 13 ns and 320 → 0 bytes per row in the blank node adapter when there was nothing to convert. At 1% converted rows it measured 58 → 16 ns and 321 → 4 bytes. At 100% it measured 41 → 74 ns and 384 → 336 bytes. The fast path favors ordinary rows. Conversion-heavy workloads should check the cost of the extra traversal.

### Tracing experiment

A prototype grouped up to 32 queued SSE events into a single flush. Two 1,024-request trials per mode at 16 clients gave 155.4 requests/s with individual sends and 130.5 with grouped sends. Response p95 improved from 232 to 190 ms, but first-row time and throughput varied substantially. Individual sends were faster in both comparisons. The prototype was removed. The test for late subscribers now checks repeated events and ordering as well as overflow and the terminal status.

### Verification

The performance trials above included 40,832 timed HTTP requests. All returned the expected HTTP status, TSV content type and row count. The 6,656 traced requests also passed the trace checks. Each comparison checked the full result signatures before timing. A pilot that encountered a connection reset during warm-up was excluded. The harness now opens the keep-alive connections before starting the workers.

After removing the prototype, the final JVM build matched the original for all 29 JoinBench SELECT templates with both fixed and adaptive lookups. The comparison includes column order, row counts and the SHA-256 digest of sorted TSV rows, preserving duplicates. Each setting also passed 64 additional timed requests with tracing and eight clients. A delayed trace reader, a one-second timeout (HTTP 503) and a client disconnect each left zero unclosed scans and zero dropped events. The next lookup returned HTTP 200 in all six cases.

All eight extra result comparisons also matched with both settings. They covered two employee-count filters (including the six-row case above), limits of zero and one, an offset, a filtered OPTIONAL, duplicate projections and an ordered slice. Their 96 traced requests ran as separate correctness checks. The signature comparison checks the multiset of rows, so it cannot detect an ordering difference.

| Local Java 25 verification | Passed | Skipped | Failures or errors |
| --- | ---: | ---: | ---: |
| RocksDB, standalone and loader with upstream modules | 793 | 24 | 0 |
| Accumulo, eight integration test classes | 62 | 0 | 0 |
| HBase with coprocessor counters, the same classes | 62 | 0 | 0 |

Counts represent test executions across the three runs. The selected suites were `BatchedJoinIT`, `EntityPrefetchIT`, `ValueRangeIT`, `PlanningReadsIT`, `CountedPatternIT`, `QueryTimeoutIT`, `SparqlEndpointIT` and `SparqlTraceIT`. Five Python harness tests also passed. This phase did not repeat the full distributed-backend suites, HBase increment mode, native builds or the Spark job.

## Phase 5 performance review

**12 December 2026 · Tripatha b400107 · Java 25**

Keep the current defaults. The biggest wins came from avoiding unnecessary reads and choosing a good join order. Some choices trade CPU or write cost for lower query latency. The strongest candidates for a follow-up are lookup concurrency under load, the first batch for a small `LIMIT`, and the cost of collecting histogram data for narrow ranges. Each needs its own experiment before changing production behavior.

### Regression checks

[CI run 48997422501](https://github.com/dgreco/tripatha/actions/runs/48997422501) passed all five jobs on [b400107](https://github.com/dgreco/tripatha/commit/b400107e7d38f94e0fd9469ebb81741ccb06236e). The next revision, `5076a2b`, changed only `website/index.html`. The table counts test executions. Some tests ran against multiple backends.

| Run | Passed | Skipped | Failures or errors |
| --- | ---: | ---: | ---: |
| Reactor with Accumulo and coverage, including six SparkBuildIT cases | 820 | 15 | 0 |
| RocksDB | 496 | 24 | 0 |
| HBase with coprocessor counters | 494 | 9 | 0 |
| HBase with increment counters, store suite | 104 | 5 | 0 |

The native executable job passed. The local profile-guided executable also passed 53 smoke checks on a fresh store. JaCoCo covered 77.45% of lines, 80.77% of instructions and 70.50% of branches in the Accumulo reactor run. The separate backend jobs do not contribute to those percentages.

A separate JDK 25 run of the integration suites with HBase increment counters passed 332 tests and skipped 10, with no failures or errors in 31 min 50 s. That includes 104 passes in the store tests, 183 in Sail, 11 in the loader and 34 in the endpoint. The skips include backend-specific cases and bulk import with increment counters. This overlaps the CI store suite.

### Query plans on RocksDB

The main comparison used an isolated copy of the generated 10M dataset with text and geo indexes on macOS arm64, 12 available processors, Oracle GraalVM JDK 25.0.5.1 and a 2–4 GiB JVM heap. Each query alternated its configurations in one JVM, with five warm-ups and 16 measured runs per configuration. Each table row compares results from the same run. Latencies are warm medians in milliseconds. Scan and cell counts come from a separate trace. The smaller differences are leads for further tests.

Separate correctness checks compared full RDF4J binding sets, including duplicate counts. All 82 comparisons with 34 reference results passed across eight suites and 23 distinct query templates. All 29 templates also matched between the existing 10M store without an entity index and a freshly built 10M store with one. Twelve more checks matched the client and index-disabled variants against that same reference. Agreement across configurations does not prove that the shared evaluation code is correct.

| Optimization | Query | Comparison → enabled (ms) | Decision |
| --- | --- | ---: | --- |
| Prefix bounds O13 | `prefix` | 60.10 → 1.05 | Keep. The scan read 522 cells instead of 133,579. |
| Value bounds O14 | `range-date` | 104.23 → 1.71 | Keep. The scan read seven cells instead of 240,442. Numeric and double ranges also improved. |
| Text posting counts O6 | `text-and` | 295.98 → 112.91 | Keep. Counts cut reads from 161,061 to 23,476 cells. |
| Batched joins O15 | `star-in` | 78.18 → 30.93 | Keep. A batch size of one did win on `chain-limit` at 0.18 vs 0.36 ms, reading 18 vs 209 cells. |
| Entity prefetch | `star-optional` | 25.22 → 9.92 | Keep for multi-link joins. It read 9,345 cells vs 3,820, so measure early exits separately. |
| Lookup threads O16 | `star-in` | 63.98 → 30.93 | Four threads beat one for a single query. JVM CPU rose from 70 to 81 ms. |
| Prefetch ahead O16 | `star-in` | 33.97 → 30.93 | Modest gain. On `chain-unused` both were about 8.5 ms. |
| Subject ranges O21 | `star-in` | 30.93 → 108.50 | Leave off by default. Reads rose from 25,445 to 103,265 cells. |
| Count unused objects O26 | `star-unused` | 9.39 → 6.67 | Keep where the backend can count efficiently. `chain-unused` improved from 9.34 to 8.53 ms. |
| Prefetch statistics O27 | `class-attrs` | 17.56 → 16.80 | Keep. Scans fell from 25 to 21. Local timings were mixed across queries. |
| Merge joins O22 with slicing O24 | `class-large` | 77.43 → 29.12 | Keep the planner threshold. A single slice took 86.45 ms, two took 47.50 ms and four took 29.12 ms. |
| Capped counts O25 and histograms O36 | `class-value-wide` | 727.98 → 132.35 | Keep. Capped counting alone took 151.67 ms. The histogram avoided 55,869 reads relative to that case. |

**Where the benefit stops.** On `class-large`, four slices used 114 ms of JVM CPU vs 90 ms for one. The small `class-2` took 5.2–5.4 ms across settings. The narrow `class-value` took 6.24 ms with count estimates disabled, 6.61 ms with capped counts and 7.17 ms with histograms enabled. Reading the histogram added 304 cells there. A test of cheaper metadata reads should also include the wide query to catch join-order regressions.

**Skipping redundant deduplication (O17).** A temporary test build forced the deduplication path on disjoint ranges. At one lookup thread with prefetch ahead disabled, six warm-ups and 20 timed runs, skipping that work reduced `star-in` from 69.51 to 66.05 ms and `chain` from 19.59 to 17.91 ms. All five medians favored the existing guard. JVM CPU was mixed and HBase tests were running, so the exact size of the gain is uncertain.

#### Entity index and scale

Keep the entity index (O23) optional. It helped star queries at both sizes. On the 10M store, `class-large` read 14,382 cells through the native intersection vs 247,667 with indexes disabled. The entity table alone occupied 464 MB. `class-value` took about 5 ms either way.

| Query | 1M without index → native (ms) | 10M without index → native (ms) | 10M client intersection setting (ms) |
| --- | ---: | ---: | ---: |
| `class-3` | 4.31 → 1.28 | 11.68 → 3.20 | 13.75 |
| `class-attrs` | 5.76 → 1.85 | 16.98 → 5.38 | 18.26 |
| `class-large` | 9.02 → 2.22 | 27.51 → 11.20 | 24.85 |
| `class-count` | 9.09 → 1.79 | 26.55 → 10.73 | 23.76 |

The control used `query.useindex=false` on the same store. The client setting used `query.entityindex.servers=false`, which also allows the planner to choose another path. Compare variants within each size. The 1M JVM saw 12 processors and the 10M JVM saw six. The latter store was bulk-built in 106 s, 124 s including compaction, from 9,998,249 generated triples.

**Selective reads.** With six processors at both sizes, two passes ran in the order 1M, 10M, 10M, 1M. Each run drew 100 anchors from the same first 130,000 entities. The eight queries had similar read counts across sizes. For example, `sel-star` read 315 cells at each size and `sel-class` read 113. The two 1M `sel-star` medians differed substantially (7.20 and 3.00 ms) while the 10M medians were 2.98 and 3.05 ms. This supports bounded reads for these inputs. It does not show that bigger stores are faster. In a separate scan test, batches of 1,000 lookups at four threads took 6.19 ms at 1M and 7.37 ms at 10M. The long scans returned 2.09M and 2.42M cells/s respectively.

### HTTP concurrency on the 10M store

The local client used keep-alive connections, one outstanding request per client, and equal numbers of `lookup`, `prefix`, `star-optional` and `star-in` SELECT requests. The latter returned 7,281 rows and dominated the tail. The requests used the same warmed inputs and TSV output. The load generator and endpoint shared a host. Each process checked ten complete results against the pilot using sorted rows, including duplicates. All 14,592 timed responses passed status and row-count checks, including 384 traced requests.

Each main row pools two 384-request trials with opposite concurrency order. Throughput divides total requests by total elapsed time. Latencies are nearest-rank percentiles in milliseconds. First row means the first received buffer containing a complete data row. CPU is server process CPU time per request. RSS is the larger end-of-trial sample in MiB. Both JVM configurations used G1 with a fixed 2 GiB heap. Only `tripatha.join-lookup-threads` changed.

| Lookup threads | Clients | Requests/s | Complete p50 / p95 / p99 | First row p50 / p95 / p99 | CPU ms | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 72.8 | 2.80 / 38.05 / 41.81 | 2.10 / 3.35 / 3.79 | 35.2 | 2109 |
| 4 | 4 | 179.5 | 5.48 / 66.69 / 75.88 | 2.65 / 5.45 / 7.53 | 39.9 | 1940 |
| 4 | 8 | 201.2 | 11.26 / 130.42 / 166.98 | 2.83 / 7.44 / 10.07 | 38.0 | 1894 |
| 4 | 16 | 210.0 | 30.74 / 272.13 / 379.15 | 4.61 / 29.26 / 43.95 | 37.0 | 1905 |
| 4 | 32 | 233.3 | 54.93 / 455.59 / 639.84 | 12.37 / 62.00 / 138.76 | 36.3 | 1931 |
| 4 | 64 | 221.1 | 221.08 / 749.94 / 1008.53 | 44.48 / 303.10 / 325.95 | 37.3 | 1876 |
| 1 | 1 | 40.5 | 2.86 / 70.75 / 75.60 | 2.14 / 3.18 / 3.56 | 29.1 | 1973 |
| 1 | 4 | 143.6 | 3.26 / 83.13 / 87.86 | 1.86 / 3.73 / 4.95 | 30.5 | 1972 |
| 1 | 8 | 221.6 | 10.19 / 106.97 / 129.34 | 2.58 / 6.11 / 7.92 | 34.5 | 1908 |
| 1 | 16 | 246.2 | 20.94 / 232.99 / 290.83 | 3.01 / 10.47 / 14.23 | 33.9 | 1866 |
| 1 | 32 | 248.1 | 36.73 / 448.10 / 614.26 | 4.81 / 38.09 / 71.33 | 33.4 | 1846 |
| 1 | 64 | 240.7 | 134.82 / 781.93 / 1158.91 | 36.18 / 193.09 / 250.41 | 34.9 | 1904 |

The default delivered 72.8 requests/s at one client vs 40.5 for one lookup thread. At 16 clients the single-thread setting delivered 246.2 vs 210.0 requests/s and improved p95 from 272 to 233 ms. At 64 clients it still delivered more throughput but had worse p99. With either setting, increasing concurrency from 32 to 64 reduced throughput and made the tail much longer. These short trials indicate where to test a busy deployment. They cannot establish a capacity limit.

**Tracing and cancellation.** Two additional matched pairs at 16 clients used 192 queries per condition per pass. Following every query over SSE reduced throughput from 211.5 to 153.0 requests/s, raised response p95 from 270 to 324 ms and increased server CPU from 38.3 to 52.9 ms per request. Throughput includes opening and draining the trace connection. Response latency ends with the query body. No trace reported a dropped event or an unclosed scan. Use tracing selectively.

In three diagnostic runs, a one-second timeout returned HTTP 503 after 1.01 s and ended all 340–359 observed scans per run. Disconnecting after the first response buffer closed all three scans each time. The next lookup returned HTTP 200 within 3 ms after each diagnostic. Delaying the SSE reader by one second did not stall the query, though loopback buffering limits what this proves about slow consumers.

**JVM profile.** All four JVM process logs reported zero full collections. The longest logged GC pause was 17.4 ms including warm-up and diagnostics. A separate four-second JFR recording covered 832 extra requests at 16 and 64 clients. It recorded up to 258 active JVM threads, 20 GC pauses totaling 168 ms and 15 monitor-entry events. Of 462 Java execution samples, the nearest Tripatha frame was `SparqlResults.write` in 56 and `KeyRange.hashCode` in 55. RocksDB seeks accounted for 70 of 133 native method samples. Byte arrays led weighted allocation samples both before and after excluding the first sample on each thread. The weights were sensitive to that exclusion, so they support investigating allocation sites rather than estimating bytes per request. A longer profile should examine range construction, hashing and result writing.

#### Native executable

Both native executables used a fixed 2 GiB heap and the same 10M store. The profile-guided build trained on the same benchmark family at 1M. Its result here should be checked on unrelated workloads.

| Build | Clients | Requests/s | Complete p50 / p95 / p99 | First row p50 / p95 / p99 | CPU ms | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Plain | 1 | 73.5 | 2.02 / 38.47 / 40.31 | 0.90 / 2.67 / 2.85 | 32.4 | 860 |
| Plain | 16 | 166.6 | 39.18 / 314.20 / 429.67 | 4.55 / 34.75 / 57.18 | 36.8 | 886 |
| Plain | 64 | 137.1 | 289.73 / 1173.56 / 1514.73 | 115.03 / 306.94 / 509.53 | 36.4 | 948 |
| Profile-guided | 1 | 85.1 | 2.16 / 33.43 / 36.48 | 1.27 / 2.31 / 2.77 | 28.6 | 907 |
| Profile-guided | 16 | 195.6 | 33.87 / 266.00 / 341.54 | 4.59 / 31.29 / 73.42 | 32.0 | 932 |
| Profile-guided | 64 | 166.4 | 229.29 / 978.95 / 1187.20 | 84.40 / 245.19 / 393.50 | 31.4 | 972 |

Profile guidance raised native throughput by roughly 16–21% at the three measured loads. The JVM with default lookups still delivered more throughput at 16 and 64 clients. Native end-of-trial RSS samples stayed below 1 GiB. From process launch to the Tomcat startup log, the four JVM processes took 1.56–1.97 s, the plain native processes 0.53–0.64 s and the profile-guided ones 0.43–0.52 s. Polling resolution was about 0.1 s.

### Loading and Spark

Six fresh RocksDB stores used four workers, blocks of 1,000 entities and 1,000,222 generated statements plus reference data. Each configuration ran twice in reverse order on the second pass. These are averages of elapsed times for separate CLI processes, including JVM startup. Disk size is allocated space for the database directory. Temporary sort files are excluded.

| Path with text and geo indexes | Load or build (s) | Compact (s) | Combined (s) | CPU for load or build (s) | Before → after compact (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| DAO without entity index | 11.33 | 6.11 | 17.44 | 29.62 | 1,337 → 281 |
| DAO with entity index | 13.07 | 6.76 | 19.83 | 32.46 | 1,546 → 328 |
| Bulk with entity index | 15.02 | 3.41 | 18.44 | 59.76 | 297 → 284 |

Bulk import reduced compaction time but spent more CPU building files. Keep both paths. At this size the case for bulk import is a smaller database before compaction and fewer stored counters. The two-run timing difference is too small to choose a universal winner.

Each store passed verification on 2,000 entities and 14,943 visible statements. Ordered SHA-256 digests matched across all shared statement and secondary index tables, including timestamps. Each statement table had 1,002,056 cells. The bulk build stored 588,420 `eval` cells vs 2,113,846 for the DAO. For the logical comparison, marker presence counted once, eligible explicit singleton statistics were ignored, histogram counts were retained and graph and namespace metadata timestamps were excluded. All six stores agreed on the resulting statistics. Namespace metadata differed with the index configuration as expected.

#### Spark on local Accumulo

A fresh MiniAccumulo cluster received a Spark `local[4]` build with a 3 GiB heap, 12 generator tasks, 32 MB target files and `spark.shuffle.sort.bypassMergeThreshold=1`. Two writes of 1,000,222 statements each produced 6,868,850 cells in 44 files, with 9,359,176 shuffle records and no reported spills. The first write took 12.4 s and the repeat took 9.1 s, including planning. One import took 2.7 s and the same 2,000-entity verification passed. The difference between the two writes includes JVM warm-up.

Keep page sorting (O30). This run exercised the current sorter. The comparative evidence is the earlier 10M experiment in [ARCH §20.6.8](docs/ARCH.md#2068-the-spark-builds-sort-keys-as-bytes-sorted-in-sparks-memory-pages-o30), where reduce-stage GC fell from 72–166 s to 5–9 s. The local run cannot establish distributed throughput or spill performance.

#### What the counter implementations save

The isolated trials alternated implementations for 12 warm-ups and 24 timed repetitions per implementation. The generated inputs included named graphs, labels and RDF 1.2 terms. Checks compared all output keys and deltas. Allocation numbers are per-thread medians from the JVM, excluding generation of inputs.

| Operation | Baseline → current median (ms) | Allocated MB per operation |
| --- | ---: | ---: |
| DAO O35, all counters, 9,015 statements | 11.44 → 4.12 | 24.66 → 9.91 |
| DAO O35, skip eligible subject ones | 10.95 → 4.00 | 20.48 → 8.22 |
| Spark O32, new single table | 6.17 → 7.08 | 6.32 → 3.12 |
| Spark O32, reused call and task tables | 11.10 → 5.52 | 7.89 → 0 measured |

O35 used the project's `ReferenceCounterBatch` as its baseline. O32 compared a `HashMap<ByteBuffer, Long>` with `CounterSums` on 67,867 already encoded deltas, yielding 59,993 keys. The reuse case merged ten calls into a task table. Zero measured allocation covers only the warmed aggregation loop. Encoding, output objects and the rest of the Spark job still allocate. Keep the reusable tables. A fresh table for every operation would lose much of the benefit.

### Scope and next decisions

HBase integration tests overlapped the scale, ingestion and isolated counter measurements. Use those timings as directional evidence. The initial 10M query comparisons and the HTTP trials ran separately from the HBase suite. This review used synthetic data on one machine. It did not measure cold disks, a remote network or a sustained production workload.

No distributed 100M, 500M or 1B run was made. No dedicated cluster was supplied and the machine had about 35 GiB free. For capacity planning only, the earlier compacted 500M cluster result in [ARCH §20.1](docs/ARCH.md#201-words-measurements-and-where-tripatha-stands) gives 145.8 bytes per triple with all three indexes. At that density, one copy of a trillion triples would take about 146 TB before replication, compaction headroom and temporary files. It gives no latency or throughput guarantee.

Recommended follow-up experiments, in order of priority, are below. Phase 5 made no code or default changes.

1. Repeat the one-thread and four-thread comparison with longer traffic runs, varied inputs, real response sizes and a separate load generator. Compare p95 and p99 at the same offered rate before proposing a different setting for busy endpoints.
2. Test a smaller first lookup window for low limits. Include filters, duplicate bindings and OPTIONAL joins so a smaller window cannot truncate valid answers. Check full-result throughput as well as time to first row.
3. Investigate when a narrow value range can avoid histogram reads without an extra round trip. Retain the wide and medium cases and repeat on both distributed backends.
4. On dedicated clusters, measure 100M, 500M and 1B with the same seeds and common anchors. Track cold and warm reads, per-server CPU, bytes transferred, Spark spill and GC, compaction debt and disk headroom. Recheck correctness at each size before extrapolating.
