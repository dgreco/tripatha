# AGENTS.md

Guidance for coding agents (Antigravity, Claude Code, Codex, OpenCode) working in this repository.

## Project

Tripatha is an RDF triple store on Accumulo, HBase, or embedded RocksDB, derived from Apache Rya (`NOTICE`). Maven build: 14 modules (+ `tripatha.coverage` under `-Pcoverage`), `org.tripatha`, `1.0.0-SNAPSHOT`.
- Module roles: `README.md`. Storage/HBase design: `BACKENDS-STUDY.md`.
- Optimizations (toward 10^12 triples): `docs/ARCH.md` §20 (`O…` entries with gain/cost; §20.8 lists unimplemented). Any change adding/modifying an optimization must update its §20 entry (with measured figures) and mechanism section.

| Component | Version | Notes |
|---|---|---|
| Java | 25 | |
| RDF4J | 6.1 | Jakarta-based |
| Accumulo | 2.1.6 | Client API only (`AccumuloClient`, never `Connector`/`Instance`) |
| HBase | 3.0.0 | Plain `hbase-client` (not shaded), `VisibilityController` for labels |
| RocksDB | 11.8.1 | `rocksdbjni` (JNI): test JVMs pass `--enable-native-access=ALL-UNNAMED` |
| Spring Boot | 4.1 | `tripatha.sparql` only |
| JUnit | 6 | |

## Build and test

Set `JAVA_HOME` to JDK 25 (local overrides belong in git-ignored `AGENTS.override.md` or `CLAUDE.local.md`).

```bash
mvn clean verify                      # *Test (surefire) + *IT on MiniAccumuloCluster (failsafe), ~15 min
mvn test                              # unit tests only
mvn -pl tripatha.sail -am install -DskipTests -DskipITs    # failsafe ignores -DskipTests alone

# HBase ITs (add -Dtripatha.test.hbaseCounters=increment for non-coprocessor counters)
mvn verify -pl tripatha.test,tripatha.sail,tripatha.loader,tripatha.sparql -Dtripatha.test.backend=hbase

# RocksDB ITs (~2 min, fastest above storage SPI; run Accumulo + HBase before a PR)
mvn verify -pl tripatha.rocksdb,tripatha.test,tripatha.sail,tripatha.loader,tripatha.sparql -Dtripatha.test.backend=rocksdb

# Single test (install upstream first, run one module without -am)
mvn -pl tripatha.api test -Dtest=TypeEncodingDelimiterTest
mvn -pl tripatha.sail verify -Dit.test=InferenceIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false

# Spark build ITs (Accumulo only) and job jar
mvn -pl tripatha.spark verify -Dit.test=SparkBuildIT
mvn -pl tripatha.spark -am package -DskipTests -DskipITs    # tripatha.spark/target/tripatha.spark-<version>-job.jar
```

- **Naming & CI:** `*Test` = unit, `*IT` = cluster IT (`verify` runs both). `-Pcoverage` attaches JaCoCo and aggregates in `tripatha.coverage`; always keep `@{argLine}` in surefire/failsafe `argLine`s. `.github/workflows/ci.yml` runs Accumulo (`-Pcoverage`), HBase (both counter modes), and RocksDB; `main` publishes coverage/badges via `.github/scripts/ci_summary.py`.
- **IT bases (`tripatha.test`):** `StoreITBase` gives a `Store` for `-Dtripatha.test.backend` (`accumulo` default) with a cleaned-up prefix; visibility tests must call `grantAuthorizations(...)`; `assumeBackend(...)` scopes backend-only tests. `TestBackend` manages the shared cluster (`openStore`, `grantLabels`, `compact`, `storeSettings`/`endpointProperties`). `AccumuloITBase` gives root `AccumuloClient`; `RyaSailITBase` adds `newConf`/`newDao`/`newStore`.
- **Test clusters:** `MiniAccumuloSingleton` (loopback `rpc.bind.addr`, 60 s ZK timeout, ~5 s/test); `MiniHBaseSingleton` (local FS — HDFS clashes with Accumulo Jersey 3 — loopback, `VisibilityController` + `hbase.security.authorization=true`, runs as non-superuser `tripathatest`, cleans `target/test-data/<id>`); `RocksDBTestBackend` (temp dir per JVM or `-Dtripatha.test.rocksdbPath`, no accounts).
- **Build constraints:** Root POM forces Hadoop 3.5.0 (3.3.x fails on JDK 23+ `getSubject`). `hbase-client` uses `hadoop-client-api`/`-runtime` (excluding `hadoop-common`/`hadoop-auth`). `metrics-core` is required at test scope for MAC ZK. Non-Boot modules bind `slf4j-simple` in tests; never add it to `tripatha.sparql` (Boot requires Logback only).
- **Benchmarks (`tripatha.loader`, `docs/ARCH.md` §20.1, `tripatha.loader/README.md`):**
  - **Join (`JoinBench`):** `tripatha.loader/bench.sh [--build] [--backend rocksdb|accumulo|hbase] [--profile] [--baseline FILE.csv]`. Loads 10M triples (RocksDB reused in `target/bench/rocksdb` via `bench_loaded` fingerprint). Key flags: `--variant NAME:k=v,…` (prefer over cross-day runs), `--entity-index`, `--bulk`, `--fixed-cost` (`FixedCost`), `--suite selective|all` (M3), `--scan-rates` (`ScanRates`), `--write-queries DIR` (PGO training). Existing clusters: connection flags + `--table-prefix` (`StoreCheck.forLoad` verifies, never modifies). Report query optimizations as before/after or variants.
  - **Comparison (`CompareBench`):** `tripatha.loader/compare.sh [--check] [--build] [--scale 100] [--per-template 5] [--engines tripatha,qlever,oxigraph] [--only a,b]`. Uses WatDiv v0.6 (never commit WatDiv files — no license). Serves Tripatha native executable (`tripatha.standalone/target/tripatha`, Oracle GraalVM PGO unless `TRIPATHA_PGO=false`) on an APFS/reflink clone, one engine at a time, 3 warm-up + 10 timed POST runs. `QueryProfile` profiles one `.rq` file in-process with JFR.

## Architecture

Data flow: `tripatha.api` → `tripatha.store` → `tripatha.sail` → `tripatha.sparql`, with a backend (`tripatha.accumulo`, `tripatha.hbase`, `tripatha.rocksdb`) under `tripatha.store`. `tripatha.loader` writes through `tripatha.store` only.

### Storage (`tripatha.store`)

Cell-shaped SPI (`store.spi`): `Store` (`scan`, `batchScan`, `deleteVisible`, `newWriter`, `counterValue`, `countRanges`, `intersect`, `canIntersect`, `countIntersection`), `RowMutation`, `KeyRange`, `ScanSpec` (object type check as row suffix: RocksDB compares bytes, Accumulo/HBase use `ScanSpec.rowFilterRegex()`), `TableAdmin`, `StoreAccess`, `Capabilities`. Backends load via `ServiceLoader` (`StoreProvider`, `Stores.open`). Everything above SPI (`RyaStoreDAO`, `RyaStoreQueryEngine`, `RyaStoreEvalStatsDAO`, `GraphSizes`, indexes, trace) is backend-agnostic.

Tables (`RyaStoreDAO.add` is `synchronized`; `setFlush(false)` + `setWriterOptions(...)` before `init()` for bulk; U+0000 forbidden in graph IRIs/qualifiers):
- `<prefix>spo`, `<prefix>po`, `<prefix>osp`: every statement once/table (`TABLE_LAYOUT`, `TriplePatternStrategy`); cf = named graph, visibility = cell visibility.
- `<prefix>eval`: +1/−1 cardinality counters (`s`, `p`, `o`, `sp`, `po`, `so`) summed server-side (`EvalStatsMutations`).
  - **Datatype markers (`DatatypeMarkers`, O14) & value histograms (`ValueHistograms`, O36):** cf `t` (`pred`, `datatype`, +1 on `add` before rows; only `purge` removes) and cf `h` (`pred`, `datatype 01 bucket`, +1/−1 with stats; `valueranges.histograms` flag in `ns`; `RyaStoreDAO.backfillValueHistograms()` for old stores). Readers scanning `eval` must select families.
  - **Batched adds & 1-counters:** `add(Iterator)` sums counters in open-addressing byte-keyed `CounterBatch` (O35, drained every 50k keys; tested vs `ReferenceCounterBatch`). Missing counter reads as 1, so a 1 can be omitted **only** when it is the counter's sole cell (`EvalStatsMutations.Counter`, `BulkBuild.CounterGroup`). `CounterPolicy.SKIP_SUBJECT_ONES` omits `s`/`sp`/`so` 1s without early drain (call must include all statements of its subjects).
- `<prefix>graphs`: named-graph markers for `getContextIDs()` (prunes empty graphs).
- `<prefix>ns`: namespaces, storage version (row `tripatha`, cf `version`), and `datatypes` flag (written only on fresh v1.1.0+ init; `purge` preserves existing version/flag). DAO refuses writes to newer store versions (`RyaStoreDAO.isNewer`, reads work). Bump `RdfCloudTripleStoreConstants.VERSION` when stores rely on writes older code doesn't make.
- `<prefix>text`, `<prefix>geo`: optional secondary indexes (`IndexManager`), state (`READY`/`BUILDING` + definition) in `ns` refreshed every `index.state.refresh` ms (60s) on a daemon thread (never query thread). `IndexKeys`: row = `term-or-cell 00 pred 00 subj 00 hex(objHash)`, cf = graph, cq = spo qualifier. Terms from `TextAnalyzer` (JDK only); geo cells from `GeoCells` (RDF4J `SpatialSupport`).
- `<prefix>textcount` (O6): text posting counts (`word 00 pred`, cf `n`), flushed by `IndexManager.flushCounts` (never via `SecondaryIndex.puts`/`deletes`, or O5 replay doubles counts). Read by `IndexSearcher` when `ns` `text.counts` matches definition (`query.textcounts=false` disables). Counts below postings are bugs (`IndexVerifier.verifyTextCounts`).
- `<prefix>entity` (O23, `docs/ARCH.md` §13.7): optional entity index (`index.entity`, raises store to v1.2.0): row = shard (`murmur3(subj) mod index.entity.shards`, ~1/200M triples), cf = `pred 01 obj` (po encoding), cq = `subj 01 graph 01 qual`. Matches are **answers, not candidates** (`dropGraph` deletes by graph in qualifier). Server/native intersection (`Store.intersect`/`countIntersection`): Accumulo `EntityIntersectingIterator`, HBase `IntersectionEndpoint`, RocksDB `RocksIntersection`. `SubjectMergeCountOptimizer` handles star `COUNT`/`COUNT(DISTINCT)` in parallel; `SubjectMergeStep` run-sorts hash-partitioned matches when a join/OPTIONAL follows. Keep iterator/coprocessor modules minimal (`accumulo-core`/`hbase-server` provided only).

### Backends

- **Accumulo (`tripatha.accumulo`):** 1:1 SPI mapping, iterators `riq`/`fi`/`ri` (priorities 8/9/11), `SummingCombiner` on counter tables. `AccumuloRdfConfiguration` holds Accumulo-only settings.
- **HBase (`tripatha.hbase`, `BACKENDS-STUDY.md` §3–4):**
  - `HBaseCodec`: row = Tripatha row (empty → `00`), cf `c`, cq = `family 00 qualifier 00 visibility` (Accumulo sort order, `QualifierOrderTest`), plus HBase cell visibility. Rows > 32,767 B refused.
  - Labels: empty auths → `tripatha.none` (HBase empty = all held); `Auths.ALL_HELD` → empty. Register via `HBaseLabels`; refuses to open if empty auths can read canary `tripatha_labels`.
  - Reads/writes: exact row → `Get`, range → `Scan`, batch → `HBaseBatchScan` (multi-get + parallel per-region `MultiRowRangeFilter`). Writes via `BufferedMutator`.
  - Counters: `coprocessor` (default, `CounterObserver` atomic timestamps + sum on read/flush/compaction) vs `increment` (drop zeros instead of deleting). Table descriptor decides mode.
  - Endpoints: `IntersectionEndpoint` (O23) on `INDEX` tables, `RangeCountEndpoint` (O26) on `STATEMENTS` tables, with capability probes and client fallback. Endpoints call region `preScannerOpen` so `VisibilityController` applies. Paged `Leapfrog` (`tripatha.intersect.page.*`, `-Dtripatha.test.hbaseIntersectPage=1`). Protobuf (`entity_intersection.proto`) checked in via `generate-protos.sh` (`--check`) for HBase shaded protobuf 4.34.0.
- **RocksDB (`tripatha.rocksdb`, `BACKENDS-STUDY.md` §10):** Single-process local DB (`RocksDatabase` ref-counted per dir/JVM; always close native scanners).
  - `RocksCodec`: key = `esc(row) 00 01 family 00 qualifier 00 visibility` (`00` → `00 FF`, native byte order = Accumulo order; never use Java comparator). Value = 8-byte BE timestamp + payload; last write wins.
  - Tables = column families (`TableKind` in default CF); `deleteRows` drops/recreates CF. Labels enforced in `RocksScan`/`RocksIntersection`. Counters use `uint64add` (8-byte LE; counter tables refuse PUTs, others refuse deltas). `RocksCount` (O26) parses graph/label from key end natively. Writes use atomic `WriteBatch`.
- **Bulk imports (`docs/ARCH.md` §20.6.4):** Spike tests (`AccumuloBulkSpikeIT`, `HBaseBulkSpikeIT`, `RocksBulkSpikeTest`) pin native import + counter semantics (Accumulo/RocksDB add; HBase coprocessor adds with unique import timestamp, increment refuses counters).
- **Tracing (`StoreTrace`):** Neutral `ThreadLocal` scope; all reads through `TracedScans.open`, deletes through `TracedScans.started`, writes via `trace.wrote`/`flushed`. Direct `AccumuloStore.client()` calls are untraced.

### Loader (`tripatha.loader`) & Spark build (`tripatha.spark`)

- **`LoaderMain`** (`tripatha.loader/run.sh`): `dry-run`, `prepare`, `load`, `build`, `rebuild`, `compact`, `verify`, `drop`, `check`, `labels`.
  - **Generator (`gen/`):** Deterministic `EntityGenerator.generate(i)` (`SplitMix64`); `GenConfig.fingerprint()` identifies dataset; `--rdf12-fraction` adds triple terms + `rdf:dirLangString`. Subjects never span entities (`EntityGeneratorTest`), making default `--stats-ones skip` exact.
  - **`prepare`:** Single-process init (READY indexes), `SplitPlanner` quantile splits (O2, `TableAdmin.setTargetSize`; HBase splits in log2(n) rounds), optional `--file-compression` (O34, default `gz`) and `--hold-compactions` (O33, released by `compact`), and `ReferenceData`.
  - **`load`:** `StoreCheck.forLoad` verifies store; parallel DAO workers claim entity blocks; watermark `Progress` supports `--resume`.
  - **`build` (O3, O10):** Sort via `CapturingStore` → sorted RFile `Spills` → fixed-range merge (`merge-plan.properties`, omitting eligible 1-counters except `p`/markers/reference counters) → native import (`AccumuloBulkImport`, RocksDB SST, or `tripatha.hbase.bulk` `HBaseBulkImport` via `ServiceLoader`, reading label ordinals from canaries; refused in HBase increment mode).
  - **`rebuild` (O5, `IndexRebuild`):** Resumable batch rebuild (`start,sort,merge,import,finish`), raises store to v1.3.0 (`VERSION_WITH_REBUILD_JOBS`). While `BUILDING`, `deleteMatches` logs deleted `spo` cells in `ns` (`RebuildLog`) for `finish` replay, and `dropGraph`/`purge`/`rebuildIndexes` are refused.
  - **Connections & scripts:** `StoreFactory` (`--backend`, `--rocksdb-path`/`TRIPATHA_ROCKSDB_PATH`, Accumulo props + `TRIPATHA_ACCUMULO_PASSWORD`, HBase layered `TRIPATHA_HBASE_*` / `--hbase-properties` / `--hbase-site` / `--hbase-conf` / `--hbase-user`). `configure.sh` must stay bash-3.2 compatible with Java `\uXXXX` escaping.
- **Spark build (`tripatha.spark`, O28, `docs/ARCH.md` §20.6.6):** Accumulo bulk build on Spark 4.2 + Java 25 (`SparkBuild`: `generate`, `files`, `smoke`), shaded `job` jar (`tripatha.loader` `lib` jar; Thrift/Guava/Gson/Protobuf/Caffeine relocated to `org.tripatha.shaded`; Spark/Scala/Hadoop/ZK/Netty/Jackson2/logging provided).
  - `CellMaker` runs `RyaStoreDAO` over `CapturingStore(EmptyStore)`. `Shuffle.Layout`: 1 partition/file, entity shards bucketed by column hash.
  - **Shuffle (O30, O32):** Task `CounterSums` (open-addressing, removes 30% counter cells) + `partitionBy` + `FileSort` (`UnsafeExternalSorter`, recheck on Spark upgrades, 8-byte post-prefix compare) + deterministic `Tasks.write` combine. Never reintroduce `repartitionAndSortWithinPartitions` or `ShuffledRDD` aggregator.
  - Kryo types must be plain classes with no-arg constructors (no records/`List.of`). WorkDir must be on an Accumulo volume (`job.properties`, `manifest.properties`; refuse leftover `loadmap.json`). `tripatha.spark/k8s/` runs standalone Spark on `eclipse-temurin:25-jre`.

### Row encoding (`tripatha.api` `resolver`)

- Row = `s 00 p 00 objData 01 marker` (order varies by table), encoded via mango `LexiTypeEncoders` (`xsd:int`=13, `xsd:integer`=5).
- **RDF 1.2:** `RyaTripleTerm` (marker 14, `TripleTermResolver`): `02 esc(s) 02 esc(p) 02 esc(o+marker)`, objects only, nestable. `rdf:dirLangString` stores `lang--dir` via `CustomDatatypeResolver`.
- **Invariants:** `EncodingCompatibilityTest` pins wire bytes. Encoded values must **never** contain `0x00`/`0x01` (`TypeEncodingDelimiterTest`; never use Accumulo lexicoders). `tbl.hashprefix` (`WholeRowHashedTripleResolver`) is deprecated (O9) — keep working, don't add features for it.

### Query path (`tripatha.sail`)

- `RdfCloudTripleStoreConnection` uses `RyaEvaluationStrategy` (subclass of RDF4J `DefaultEvaluationStrategy`) over `StoreTripleSource`, wired by `RyaSailFactory`.
- **Pipeline (`RyaQueryOptimizerPipeline`):** RDF4J standard pipeline + `ApproxCountOptimizer` (O8: `stats:approxSize`/`approxInstances`/`approxTriples` via `GraphSizes`, skip-scanning `po` cached 5 min; never scan `eval` by cf) → `InferenceOptimizer` (15 visitors; `InferenceEngine` caches ontology in `ValueGraph`, reload via `refreshGraph()`; `FixedStatementPattern`/`TransitivePropertySP`) → `IndexSearchOptimizer` → `RdfCloudTripleStoreEvaluationStatistics.prefetch` (O27: batch counter reads via shared `counterRead`, tested by `PlanningReadsIT`) → `ValueRangeOptimizer` → `QueryJoinOptimizer` → `TripleTermOptimizer.order` → `LeftDeepJoinOptimizer` → `SubjectMergeOptimizer` / `SubjectMergeCountOptimizer` / `CountedPatternOptimizer`.
- **Batched joins & entity prefetch:** `LeftDeepJoinOptimizer` rotates joins left-deep. `EntityPrefetchStep` (`query.join.entityprefetch`, default on) batches multi-link/OPTIONAL `EntityChain`s in doubling windows (64 → `query.join.batchsize` 1000) with `query.join.prefetchahead` (O16, async next-window fetch on Accumulo/RocksDB), using RDF4J `JoinIterator`/`LeftJoinQueryEvaluationStep` directly (never `super.prepare(Join)`). `BatchedJoinStep` batches single right-side patterns via `BatchLookup` (dedup skipped for disjoint ranges, O17; parallel chunks on `query.join.lookupthreads` [RocksDB 4, Accumulo 16, HBase 1], O16). `query.join.subjectranges` is off by default. Never register a partial prefetch.
- **Counted patterns (O26, `query.join.countunused`):** Right-side join/OPTIONAL patterns with unused object var count via `Store.countRanges` instead of decoding when `Store.countsWithoutReading` is true (RocksDB `RocksCount`, Accumulo `RangeCountingIterator`, HBase `RangeCountEndpoint`); else fetched in the window scan. New AST nodes with variables must visit them in `visitChildren`.
- **Merge joins (O22, O24, O7a, O7b):** `SubjectMergeOptimizer` merges constant-pred/obj stars on `?x` when `po` counter ≤ `query.join.mergeratio` × shortest (defaults from `Capabilities.lookupCost()`: Accumulo 35, HBase 20, RocksDB 8; 0 disables; never without counters, with dataset/`query.limit`, or hashed layout). `SubjectMergeStep` compares unsigned UTF-8 subject bytes (not `String.compareTo`), sliced on `spo` splits (O24; open scans on query thread, close on reader thread; ordered if lookups follow, `FanIn` else). Single star patterns ≥ `query.join.mergesingle` (10,000) also merge (O7a), and whole-predicate patterns `?s <p> ?o` ≥ `mergesingle` slice on `po` splits via `PredicateSlicePattern`/`PredicateSliceStep` (O7b).
- **Search, triple terms, prefix & value ranges:** `text:matches`/`geof:` evaluate exactly (`IndexSearcher` resolves hits against `spo`). `TripleTermOptimizer.fold` turns constant `TripleRef`s into `BindingSetAssignment`; `TripleRefStep` + `TripleTermRangeSource` evaluate/narrow. `ObjectPrefixSource` turns `STRSTARTS(?o, "const")` into `RyaAnyTypeRange` (`query.prefixranges`; never extend to `STR(?o)`). `ValueRangeOptimizer` (O14, O25, O36, `query.valueranges`, `query.valueranges.histograms`) narrows numeric/`xsd:dateTime` comparisons using `DatatypeMarkers` (superset bounds in `ValueRanges`, excluding `xsd:byte`), reading `t`+`h` in one scan for joined patterns: uses `ValueHistograms` above `cap` (`query.valueranges.count`, 1M) without scanning `po`, and O25's capped count at/below `cap`.
- **Test switches:** `-Dtripatha.test.joinBatchSize=2`, `-Dtripatha.test.lookupThreads=3`, `-Dtripatha.test.prefetchAhead=true`, `-Dtripatha.test.indexes=true` (`IndexVerifier`), `-Dtripatha.test.mergeRatio=1000000`, `-Dtripatha.test.mergeSingle=1`, `-Dtripatha.test.countUnused=false`.

### Endpoint (`tripatha.sparql`) & Standalone (`tripatha.standalone`)

- `SparqlController` serves `/sparql` (SPARQL 1.1/1.2, `ContentNegotiation`, `SparqlExceptionHandler`, `timeout=` up to `max-query-timeout`). `BlankNodeOutput` maps bnode IRIs back (recursing into triple terms); `DirectionJsonWriter` writes `"its:dir"`.
- **No backend imports:** `RyaStoreConfiguration` opens stores via `Stores.open` (`RyaProperties` `tripatha.*`) so `tripatha.sparql` compiles with no backend imports (required by `tripatha.standalone`). HBase checks `StoreAccess.unreadableLabels` at startup.
- **SSE Tracing:** `trace=<id>` streams on `/sparql/trace/<id>`. Wrap new reads in `StoreTrace.reason(...)`, close scopes in `finally`, never enable RDF4J result-size/time tracking (`QueryTraceIT`).
- **Query UI (`static/`):** YASGUI + `ui/tripatha-sparql12.js` (must load before `tripatha-ui.js`), `tripatha-map.js`, `tripatha-trace.js`. Vendor assets SHA-512-verified via `maven-antrun-plugin` (`SparqlUiIT`; check JS in browser). `configure.sh` (bash 3.2) emits `--tripatha.*` args and reads `TRIPATHA_ACCUMULO_PASSWORD` from env.
- **Standalone & native (`tripatha.standalone`):** Endpoint + RocksDB; `-Pnative` builds `target/tripatha`. Put reachability metadata in `META-INF/native-image/org.tripatha/traced/` (never `org.tripatha/tripatha.standalone`, which Spring overwrites); refresh with tracing agent + `smoke-test.sh` after RDF4J/Boot/RocksDB upgrades. Run native binary with `-Xms` = `-Xmx` (Serial GC young-gen sizing). `build-optimized.sh` runs Oracle GraalVM PGO trained on 1M join-benchmark (never train on WatDiv; don't ship `-march=native`).
- **`DevServer`:** `mvn -pl tripatha.sparql spring-boot:test-run -Dspring-boot.run.main-class=org.tripatha.sparql.DevServer` (add `-Dspring-boot.run.jvmArguments=-Dtripatha.test.backend=hbase|rocksdb`).

## Gotchas

- **RDF4J 6 `Var` single-parent (`-ea`):** Clone reused `Var`s (`AbstractInferVisitor.c(var)`). Never put a triple term as a constant `Var` in a `StatementPattern` (bind via `BindingSetAssignment`).
- **Eval counters ignore datatype:** A triple term and string with identical data share a counter.
- **`null` context:** *Any graph* in `RyaStatement`, *default graph* in RDF4J. Use `StoreTripleSource` / `RyaDAO.delete(pattern, filter, conf)` for default-graph ops; `dropGraph(null)` = default graph, empty = all.
- **Blank nodes:** Stored/returned by Sail as IRIs in `RyaSchema.BNODE_NAMESPACE` (inference casts to `IRI`); mapped back only in endpoint output.
- **Per-connection conf:** Set per-request auths/visibility (`conf.cv`) on `RdfCloudTripleStoreConnection.getConf()`, never on shared store conf.
- **Exceptions & transactions:** `RyaDAOException` is unchecked; RDF4J 6 iterations have no checked exception. With `tx.enabled=false` (default), writes are non-transactional (commit = flush, rollback = no-op); with `tx.enabled=true` (requires immediate scan consistency), L1/L2/L3 ACID transactions apply (`TransactionBuffer` rollback + read-your-own-writes, `<prefix>txlog` WAL/recovery, `TxLockManager` OCC/leases).
- **Cross-thread scan close:** Timeouts close iterations from a timer thread while a reader is active. Every read must open via `TracedScans.open` (`GuardedScanner`, tested by `ScanCloseIT`).
- **`tripatha.sparql` build quirks:** Failsafe targets `target/classes` (Boot repackage hides classes); `jcl-over-slf4j` excluded (Spring 7 bundles commons-logging).
- **Index invariants:** Terms must depend only on `spo` (`deleteMatches` recomputes them); use statement timestamp; bump `TextAnalyzer.VERSION` / `GeoCells.DEFINITION` on rule changes; never add a `wktLiteral` resolver; never use RDF4J `LuceneSail` (ignores visibility).
- **DAO init & permissions:** `init()` must not write if already set up; read-only endpoint accounts must open stores (`ensureSettings` skips combiner check without `ALTER_TABLE`).
- **HBase specifics (`BACKENDS-STUDY.md` §4.2):** Superusers see all cells; empty auths = all held; unheld labels dropped silently; never use `getAuths` (use `Auths.ALL_HELD`). Coprocessor counters keep versions until compaction (readers must sum all cells).
- **License & attribution:** Keep original ASF headers on Apache Rya-derived files; new files use Apache 2.0 header (`Copyright 2026 David Greco`) from `LICENSE`. Keep `NOTICE` and "derived from Apache Rya"; never call the project "Apache Rya".

## Contribution conventions

PRs describe the change and the tests that cover it.
Never add `Co-Authored-By:` or AI attribution trailers (such as Claude / Anthropic) to commits or PRs.
