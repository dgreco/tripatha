<!--
Copyright 2026 David Greco

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Tripatha architecture

This document explains how Tripatha works inside. It covers:
- how an RDF statement becomes Accumulo keys;
- how a SPARQL query becomes a handful of range scans;
- how statistics, inference, batched joins and the search indexes fit around that.

It assumes you know Java, but little or nothing about Accumulo or RDF4J. Sections 2 to 4 introduce what you need of RDF, Accumulo and RDF4J. If you already know them, skip to [section 5](#5-modules).

To use Tripatha rather than change it, start with the [README](../README.md) and the [User Manual](USER_MANUAL.md). [AGENTS.md](../AGENTS.md) has the build commands and the short list of rules for contributors.

## Contents

1. [The big picture](#1-the-big-picture)
2. [Primer: RDF and SPARQL](#2-primer-rdf-and-sparql)
3. [Primer: Accumulo](#3-primer-accumulo)
4. [Primer: RDF4J](#4-primer-rdf4j)
5. [Modules](#5-modules)
6. [The data model](#6-the-data-model)
7. [Storage layout](#7-storage-layout)
8. [From a triple pattern to a range scan](#8-from-a-triple-pattern-to-a-range-scan)
9. [The write path](#9-the-write-path)
10. [Deletes, graph drops and purges](#10-deletes-graph-drops-and-purges)
11. [Statistics and join ordering](#11-statistics-and-join-ordering)
12. [The query path](#12-the-query-path)
13. [Batched joins](#13-batched-joins)
14. [Inference](#14-inference)
15. [Text and geo search](#15-text-and-geo-search)
16. [Security: visibility labels and authorizations](#16-security-visibility-labels-and-authorizations)
17. [The SPARQL endpoint](#17-the-sparql-endpoint)
18. [The synthetic-data loader](#18-the-synthetic-data-loader)
19. [Test infrastructure](#19-test-infrastructure)
20. [Speed and scale: the optimizations](#20-speed-and-scale-the-optimizations)
21. [Invariants](#21-invariants)
22. [Glossary](#22-glossary)
23. [Transactions and ACIDity across backends](#23-transactions-and-acidity-across-backends)

---

## 1. The big picture

Tripatha stores RDF graph data in [Apache Accumulo](https://accumulo.apache.org/), a distributed sorted key-value store, and answers [SPARQL](https://www.w3.org/TR/sparql11-query/) queries over it. It is derived from Apache Rya and keeps Rya's storage model.

The core idea fits in one sentence:

> **Every statement is written three times, into three tables whose row keys start with its subject, its predicate and its object respectively.** Whatever parts of a statement a query knows, one of the three tables keeps all the matching statements next to each other, so they come back from a single range scan.

Everything else is built around that idea:
- **Statistics** choose a good join order.
- **Inference** widens patterns using an ontology.
- **Batched joins** cut round trips.
- **Search indexes** narrow text and geo filters.

```mermaid
flowchart TB
    client["SPARQL client<br/>(curl, browser, application)"]
    embed["Java application<br/>(embedded Sail)"]
    subgraph sparql["tripatha.sparql: Spring Boot endpoint"]
        ctrl["SparqlController<br/>HTTP /sparql"]
    end
    subgraph sail["tripatha.sail: RDF4J Sail"]
        conn["RdfCloudTripleStoreConnection"]
        opt["Optimizer pipeline<br/>(inference, index search, join order)"]
        eval["RyaEvaluationStrategy<br/>(batched joins, inference nodes)"]
        inf["InferenceEngine<br/>(ontology held in memory)"]
    end
    subgraph store["tripatha.store: backend-agnostic storage"]
        dao["RyaStoreDAO<br/>(writes, deletes)"]
        qe["RyaStoreQueryEngine<br/>(range scans)"]
        idx["IndexManager / IndexSearcher<br/>(text, geo, entity indexes)"]
        stats["RyaStoreEvalStatsDAO<br/>(cardinality counters)"]
        spi["Store SPI<br/>(Accumulo, HBase, RocksDB)"]
    end
    api["tripatha.api<br/>RyaStatement, row and value encoding"]
    loader["tripatha.loader<br/>(parallel synthetic-data loader)"]
    subgraph cluster["Storage backend tables"]
        t1[("prefix_spo<br/>prefix_po<br/>prefix_osp")]
        t2[("prefix_eval")]
        t3[("prefix_graphs<br/>prefix_ns")]
        t4[("prefix_text / prefix_geo<br/>prefix_entity / prefix_textcount")]
    end
    client -- "HTTP" --> ctrl --> conn
    embed --> conn
    conn --> opt --> eval
    opt -. "ontology" .-> inf
    opt -. "cardinalities" .-> stats
    eval --> qe
    eval --> idx
    conn --> dao
    loader --> dao
    dao --> spi
    qe --> spi
    idx --> spi
    stats --> spi
    spi --> t1
    spi --> t2
    spi --> t3
    spi --> t4
    idx -- "resolve hits" --> qe
    inf -. "reads ontology" .-> qe
    dao -. "encodes with" .-> api
    qe -. "decodes with" .-> api
```

Two ways in:
- **The SPARQL endpoint** (`tripatha.sparql`): a Spring Boot server that speaks the SPARQL 1.1 Protocol over HTTP.
- **The embedded Sail** (`tripatha.sail`): a Java application builds the same RDF4J repository itself with `RyaSailFactory` and calls it directly.

Both paths end in the same objects: an `RdfCloudTripleStoreConnection` on top of an `RyaStoreDAO`.

---

## 2. Primer: RDF and SPARQL

### 2.1 Statements

RDF describes data as **statements** (also called *triples*): `subject predicate object`.

| Part | Can be | Example |
|---|---|---|
| subject | an IRI or a blank node | `<http://ex.org/alice>` |
| predicate | an IRI | `<http://ex.org/age>` |
| object | an IRI, a blank node, or a literal | `42`, `"Alice"@en`, `<http://ex.org/bob>` |

- An **IRI** is a global identifier that looks like a URL.
- A **blank node** is an anonymous node, only meaningful inside one dataset.
- A **literal** is a value: a *lexical form* (the text `"42"`) plus either a *datatype* IRI (`xsd:integer`, `xsd:string`, `xsd:dateTime`, `geo:wktLiteral`, …) or a *language tag* (`"ciao"@it`, whose datatype is `rdf:langString`).

A statement can also belong to a **named graph** (a *context*), identified by an IRI. Statements without one are in the **default graph**. With its graph, a statement is sometimes called a *quad*.

### 2.2 Queries

A SPARQL query is mostly a set of **triple patterns**: triples in which some positions are variables (`?x`). The engine finds every assignment of values to variables (a *binding set*) under which all patterns match stored statements. Two patterns that share a variable are **joined** on it. On top of that come `FILTER`, `OPTIONAL`, `UNION`, `GRAPH`, aggregates and so on.

### 2.3 The running example

This dataset and query are used throughout the document:

```turtle
PREFIX ex:  <http://ex.org/>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>

GRAPH ex:g1 {
  ex:alice  ex:age    42 .          # 42 is "42"^^xsd:integer
  ex:alice  ex:knows  ex:bob .
  ex:bob    ex:age    37 .
}
```

```sparql
PREFIX ex: <http://ex.org/>
SELECT ?friend ?age WHERE {
  ex:alice ex:knows ?friend .
  ?friend  ex:age   ?age .
}
```

The two patterns share `?friend`, so this query is one join. The answer is `?friend = ex:bob, ?age = 37`.

---

## 3. Primer: Accumulo

### 3.1 A sorted map with a five-part key

An Accumulo **table** is a sorted map from **keys** to **values**. A key has five parts:

```
┌───────────┬───────────────┬──────────────────┬───────────────────┬───────────┐     ┌────────┐
│    row    │ column family │ column qualifier │ column visibility │ timestamp │ ──▶ │ value  │
└───────────┴───────────────┴──────────────────┴───────────────────┴───────────┘     └────────┘
   bytes        bytes            bytes            label expression     long            bytes
```

**Sort order:**
- Keys are sorted by row, then column family, then column qualifier, then visibility, comparing bytes one by one (unsigned).
- Then by timestamp, newest first.

So all the keys whose row starts with the same bytes are stored next to each other. *"Give me everything whose row starts with X"* is one sequential read, called a **range scan**. Tripatha is built on that property.

A **row** is all the keys that share the same row bytes. One row can hold many cells (one per column family / qualifier / visibility / timestamp combination).

### 3.2 Tablets and tablet servers

A table is cut by row ranges into **tablets**. Each tablet is served by one **tablet server**, and tablets split as they grow and are spread across the servers. ZooKeeper coordinates the cluster; clients find which server holds which tablet through Accumulo's metadata and talk to the servers directly.

```mermaid
flowchart LR
    subgraph table["table tripatha_spo, sorted by row"]
        direction TB
        a["tablet 1<br/>rows from the start up to ex:m"]
        b["tablet 2<br/>rows from ex:m up to urn:"]
        c["tablet 3<br/>rows from urn: to the end"]
    end
    a --> ts1["tablet server A"]
    b --> ts2["tablet server B"]
    c --> ts1
```

A new table has a single tablet, so at first every write goes to one server. The loader pre-splits tables for that reason ([section 18](#18-the-synthetic-data-loader)).

### 3.3 Reading: Scanner and BatchScanner

| Reader | Ranges | Order of results | Used for |
|---|---|---|---|
| `Scanner` | one range at a time | sorted | single statement-pattern lookups |
| `BatchScanner` | many ranges at once, several threads | unordered | batched join lookups, index searches, full-table work |

Both can:
- restrict the columns they return (`fetchColumnFamily`);
- carry a set of **authorizations** (see 3.6);
- attach scan-time iterators (see 3.5).

A **Range** runs from a start key to an end key. Tripatha mostly builds ranges of the form *from `prefix` to `prefix` followed by byte `0xFF`*, which covers every row that starts with `prefix`.

### 3.4 Writing: Mutation and BatchWriter

- **Mutation:** a set of changes to *one row* (puts and deletes of cells). A mutation is applied atomically. There are no transactions across rows or tables.
- **BatchWriter:** buffers mutations in memory and sends them to the tablet servers in the background. `flush()` blocks until everything buffered so far is written. A **MultiTableBatchWriter** shares one buffer between writers for several tables.
- **Delete:** a delete is a *marker* for an exact key, including its visibility and timestamp. It hides the cells with that key whose timestamp is not newer than the marker's. To delete a cell you must know its exact visibility, which is why Tripatha reads a statement before deleting it ([section 10](#10-deletes-graph-drops-and-purges)).

### 3.5 Iterators

**Iterators** are code that runs *inside* the tablet servers, on the sorted stream of cells:
- **When:** at scan time, and when files are compacted.
- **Order:** they are stacked by priority.

Tripatha uses three kinds:

| Iterator | What it does | Where Tripatha uses it |
|---|---|---|
| `VersioningIterator` | keeps only the newest version of each key (Accumulo attaches it to new tables by default, at priority 20) | every table, implicitly |
| `SummingCombiner` | merges all the cells of a key by adding their values | the `eval` table: the statistics counters |
| `RegExFilter`, `TimestampFilter` | drop cells that don't match | object-type checks, the optional TTL |

### 3.6 Visibility labels and authorizations

**On write:** every cell carries a **visibility** expression such as `A`, `A&B` or `A&(B|C)`. Empty means visible to everyone.

**On read:**
- An administrator grants each Accumulo user a set of **authorizations** (labels).
- Every scan passes a set of authorizations, which must be a subset of the user's.
- The scan returns only the cells whose expression those authorizations satisfy.

The visibility is **part of the key**. The same row, family and qualifier under two different labels are two separate cells, and both are returned to a reader holding both labels.

---

## 4. Primer: RDF4J

[RDF4J](https://rdf4j.org/) is a Java framework for RDF. Tripatha uses its SPARQL parser, query algebra, optimizers and evaluation engine, and plugs its own storage underneath.

### 4.1 Repository and Sail

```mermaid
flowchart TB
    app["Application code<br/>prepareQuery, add, remove"]
    repo["Repository / RepositoryConnection<br/>(user-facing API)"]
    sailrepo["SailRepository<br/>(adapter)"]
    sail["Sail / SailConnection<br/>(storage plug-in API)"]
    tripatha["RdfCloudTripleStore /<br/>RdfCloudTripleStoreConnection"]
    app --> repo --> sailrepo --> sail
    tripatha -- "implements" --> sail
```

- **Repository API:** what applications call.
- **Sail API** ("Storage And Inference Layer"): what storage back ends implement.
- **SailRepository:** turns any Sail into a Repository.
- **Base classes:** `AbstractSail` and `AbstractSailConnection`. A subclass fills in the `…Internal` methods:
  - `addStatementInternal`, `removeStatementsInternal`, `clearInternal` for writes;
  - `getStatementsInternal` and `evaluateInternal` for reads;
  - `commitInternal` and the namespace methods for the rest.

Tripatha's Sail is `RdfCloudTripleStore`. Its connection is `RdfCloudTripleStoreConnection`.

### 4.2 From SPARQL text to an algebra tree

RDF4J parses a query into a tree of **TupleExpr** nodes. Each node produces a stream of binding sets. The running example parses to:

```
Projection (?friend, ?age)
└── Join
    ├── StatementPattern   ex:alice  ex:knows  ?friend
    └── StatementPattern   ?friend   ex:age    ?age
```

Each position of a `StatementPattern` is a **Var**: either a variable (no value) or a constant (a Var with a value). A `GRAPH` clause adds a fourth Var, the context. Other nodes include `Filter`, `LeftJoin` (OPTIONAL), `Union`, `Extension` (BIND), `Difference` (MINUS) and `Slice` (LIMIT/OFFSET).

### 4.3 Optimizers

A **QueryOptimizer** rewrites the tree in place. A **QueryOptimizerPipeline** lists the optimizers to run, in order. The important one here is **`QueryJoinOptimizer`**: it asks an `EvaluationStatistics` object how many results each pattern will produce (its *cardinality*), and reorders the joins so the most selective patterns run first.

### 4.4 Evaluation

The **EvaluationStrategy** turns each node into a **QueryEvaluationStep** (`prepare(node)`). Calling `evaluate(bindings)` on a step returns a lazy `CloseableIteration<BindingSet>`.

RDF4J's default join is a **nested loop**: for each binding set from the left side, evaluate the right side with those bindings filled in. For the running example, the left pattern is `ex:alice ex:knows ?friend` and the right one `?friend ex:age ?age`:

```mermaid
sequenceDiagram
    participant J as Join step
    participant L as Left pattern
    participant R as Right pattern
    participant TS as TripleSource
    J->>L: evaluate({})
    L->>TS: getStatements(ex:alice, ex:knows, null)
    TS-->>L: (ex:alice ex:knows ex:bob)
    L-->>J: {friend=ex:bob}
    J->>R: evaluate({friend=ex:bob})
    R->>TS: getStatements(ex:bob, ex:age, null)
    TS-->>R: (ex:bob ex:age 37)
    R-->>J: {friend=ex:bob, age=37}
```

A statement-pattern step reads data only through a **TripleSource**: `getStatements(subject, predicate, object, contexts...)`.
- **Bound positions:** a position that is bound is passed as a value; `null` is a wildcard.
- **Contexts:**
  - none: any graph;
  - a list of graphs: only those graphs;
  - a `null` element: the default graph.

**Updates:** a SPARQL Update runs its `WHERE` part with the same machinery, then calls the connection's add and remove methods.

---
## 5. Modules

```mermaid
flowchart LR
    api["tripatha.api"] --> store["tripatha.store"]
    store --> accumulo["tripatha.accumulo"]
    store --> hbase["tripatha.hbase"]
    store --> rocksdb["tripatha.rocksdb"]
    store --> sail["tripatha.sail"]
    sail --> sparql["tripatha.sparql"]
    accumulo --> sparql
    hbase --> sparql
    rocksdb --> sparql
    accumulo --> loader["tripatha.loader"]
    hbase --> loader
    rocksdb --> loader
    test["tripatha.test<br/>(test scope only)"] -.-> sail
    test -.-> sparql
    test -.-> loader
```

An arrow `A → B` means *B depends on A*. `tripatha.coverage` only exists under `-Pcoverage` and merges the coverage reports. `tripatha.hbase.coprocessor` is installed on HBase region servers, and `tripatha.accumulo.iterators` on Accumulo tablet servers; nothing depends on them but the test clusters (the code names the iterator's class, without linking it).

| Module | Role | Main classes |
|---|---|---|
| `tripatha.api` | Storage-independent model, DAO interfaces, how statements and values become bytes, which table answers which pattern | `RyaStatement`, `RyaType`, `RyaIRI`, `RyaContext`, `WholeRowTripleResolver`, `*TriplePatternStrategy`, `RdfCloudTripleStoreConfiguration` |
| `tripatha.store` | The storage SPI (labelled cells, ranges, batched reads, writers, counters), and everything written once on top of it: writes, scans, statistics, graph markers, namespaces, the text and geo indexes, the trace | `Store`, `RyaStoreDAO`, `RyaStoreQueryEngine`, `EvalStatsMutations`, `RyaStoreEvalStatsDAO`, `IndexManager`, `IndexSearcher`, `StoreTrace` |
| `tripatha.accumulo` | The Accumulo backend: each SPI call is one Accumulo call | `AccumuloStore`, `AccumuloCellWriter`, `AccumuloClients` |
| `tripatha.accumulo.iterators` | Iterators for the tablet servers; depends only on Accumulo | `EntityIntersectingIterator` |
| `tripatha.hbase` | The HBase backend: the cell mapping, labels, batched reads, counters | `HBaseStore`, `HBaseCodec`, `HBaseBatchScan`, `HBaseLabels` |
| `tripatha.rocksdb` | The RocksDB backend: a store in a local directory, in the caller's process | `RocksStore`, `RocksCodec`, `RocksScan`, `RocksCellWriter`, `RocksDatabase` |
| `tripatha.sail` | The RDF4J Sail: connection, optimizer pipeline, evaluation strategy, batched joins, inference, index-search rewrite | `RdfCloudTripleStore`, `RdfCloudTripleStoreConnection`, `RyaEvaluationStrategy`, `BatchedJoinStep`, `InferenceEngine`, `IndexSearchOptimizer`, `RyaSailFactory` |
| `tripatha.sparql` | Spring Boot SPARQL 1.1 Protocol endpoint and query page | `SparqlController`, `RyaStoreConfiguration`, `RyaProperties`, `BlankNodeOutput` |
| `tripatha.loader` | Command-line generator and parallel loader of synthetic data | `LoaderMain`, `Prepare`, `Loader`, `Verify`, `EntityGenerator` |
| `tripatha.standalone` | The endpoint with the RocksDB backend only, as an executable jar and a native executable | (no classes: packaging, native-image metadata, `smoke-test.sh`) |
| `tripatha.test` | One in-process cluster per backend per test JVM, and the store-level integration tests | `StoreITBase`, `TestBackends`, `MiniAccumuloSingleton`, `MiniHBaseSingleton`, `RocksDBTestBackend` |

`tripatha.loader` writes through `tripatha.store` only. It uses `tripatha.sail` in its tests.

This document describes Tripatha on Accumulo, the backend it was built for. [BACKENDS-STUDY.md](../BACKENDS-STUDY.md) describes how the same cells, ranges, labels and counters map onto HBase, and onto an embedded RocksDB database (its section 10).

### 5.1 From Sail to storage backends (UML class diagram)

Everything above `org.tripatha.store.spi` is written once and has zero backend imports. Backends register through Java `ServiceLoader` (`StoreProvider` opened by `Stores.open`), and `RyaSailFactory` wires `RdfCloudTripleStore` directly onto a backend-agnostic `RyaStoreDAO`, `RyaStoreQueryEngine`, `RyaStoreEvalStatsDAO`, and `IndexManager` / `IndexSearcher`:

```mermaid
classDiagram
    direction TB

    namespace tripatha_sail {
        class RyaSailFactory {
            +createRepository(Store, conf)
        }
        class RdfCloudTripleStore {
            +getConnection()
        }
        class RdfCloudTripleStoreConnection {
            +evaluateInternal()
            +addStatementInternal()
            +removeStatementsInternal()
        }
        class RyaEvaluationStrategy {
            +prepare(Join)
            +prepare(SubjectMergeJoin)
            +prepare(CountedPattern)
        }
        class StoreTripleSource {
            +getStatements()
            +getStatementsInValueRanges()
            +intersect()
        }
        class BatchLookup {
            +fetch()
            +count()
        }
    }

    namespace tripatha_store {
        class RyaStoreDAO {
            +add()
            +delete()
            +dropGraph()
            +getQueryEngine()
        }
        class RyaStoreQueryEngine {
            +query()
            +batchQuery()
            +countRanges()
            +intersect()
        }
        class RyaStoreEvalStatsDAO {
            +getCardinality()
            +getCardinalities()
        }
        class IndexSearcher {
            +searchText()
            +searchGeo()
        }
        class Stores {
            +open(backend, settings)
        }
        class Store {
            <<interface>>
            +scan()
            +batchScan()
            +newWriter()
            +countRanges()
            +intersect()
            +countIntersection()
            +counterValue()
            +tables()
            +bulk()
        }
        class StoreProvider {
            <<interface>>
            +backend()
            +open()
        }
        class CellWriter {
            <<interface>>
            +table()
            +flush()
        }
        class TableAdmin {
            <<interface>>
            +create()
            +addSplits()
            +compact()
        }
        class BulkImport {
            <<interface>>
            +newFile()
            +importFiles()
        }
    }

    namespace tripatha_accumulo {
        class AccumuloStoreProvider
        class AccumuloStore {
            -AccumuloClient client
        }
        class AccumuloCellWriter
        class AccumuloBulkImport
        class AccumuloIterators {
            <<tablet servers>>
            EntityIntersectingIterator
            RangeCountingIterator
        }
    }

    namespace tripatha_hbase {
        class HBaseStoreProvider
        class HBaseStore {
            -Connection connection
            -HBaseCodec codec
            -HBaseBatchScan batchScan
            -HBaseIntersection intersection
            -HBaseRangeCount rangeCount
        }
        class HBaseCellWriter
        class HBaseBulkImport {
            <<tripatha.hbase.bulk>>
        }
        class HBaseCoprocessors {
            <<region servers>>
            CounterObserver
            IntersectionEndpoint
            RangeCountEndpoint
        }
    }

    namespace tripatha_rocksdb {
        class RocksStoreProvider
        class RocksStore {
            -RocksDatabase db
            -RocksCodec codec
            -RocksScan scan
            -RocksIntersection intersection
            -RocksCount count
        }
        class RocksCellWriter
        class RocksBulkImport
    }

    RyaSailFactory --> RdfCloudTripleStore : creates
    RyaSailFactory --> RyaStoreDAO : wires
    RdfCloudTripleStore --> RdfCloudTripleStoreConnection : opens
    RdfCloudTripleStoreConnection --> RyaEvaluationStrategy : evaluates
    RdfCloudTripleStoreConnection --> StoreTripleSource : reads
    RdfCloudTripleStoreConnection --> RyaStoreDAO : writes
    RyaEvaluationStrategy --> StoreTripleSource : scans & merges
    RyaEvaluationStrategy --> BatchLookup : batches
    StoreTripleSource --> RyaStoreQueryEngine : scans
    StoreTripleSource --> IndexSearcher : text & geo
    BatchLookup --> RyaStoreQueryEngine : batch / count

    RyaStoreDAO --> Store : writes & admin
    RyaStoreQueryEngine --> Store : scan / intersect
    RyaStoreEvalStatsDAO --> Store : counters
    IndexSearcher --> Store : index & spo
    Stores ..> StoreProvider : ServiceLoader
    Store --> CellWriter : newWriter()
    Store --> TableAdmin : tables()
    Store --> BulkImport : bulk()

    StoreProvider <|.. AccumuloStoreProvider
    Store <|.. AccumuloStore
    CellWriter <|.. AccumuloCellWriter
    BulkImport <|.. AccumuloBulkImport
    AccumuloStoreProvider ..> AccumuloStore : opens
    AccumuloStore --> AccumuloCellWriter
    AccumuloStore --> AccumuloBulkImport
    AccumuloStore ..> AccumuloIterators : scan iterators

    StoreProvider <|.. HBaseStoreProvider
    Store <|.. HBaseStore
    CellWriter <|.. HBaseCellWriter
    BulkImport <|.. HBaseBulkImport
    HBaseStoreProvider ..> HBaseStore : opens
    HBaseStore --> HBaseCellWriter
    HBaseStore ..> HBaseBulkImport : ServiceLoader
    HBaseStore ..> HBaseCoprocessors : RPC & observer

    StoreProvider <|.. RocksStoreProvider
    Store <|.. RocksStore
    CellWriter <|.. RocksCellWriter
    BulkImport <|.. RocksBulkImport
    RocksStoreProvider ..> RocksStore : opens
    RocksStore --> RocksCellWriter
    RocksStore --> RocksBulkImport
```

**Code navigation quick reference (generic Sail/Store operation → backend implementation):**

| Sail / Store entry point | `tripatha.store` (`spi`) | `tripatha.accumulo` | `tripatha.hbase` | `tripatha.rocksdb` |
|---|---|---|---|---|
| Open store (`RyaStoreConfiguration`, `StoreFactory`) | `Stores.open` → `StoreProvider` | `AccumuloStoreProvider` → `AccumuloStore` | `HBaseStoreProvider` → `HBaseStore` | `RocksStoreProvider` → `RocksStore` → `RocksDatabase` |
| Single-range scan (`StoreTripleSource.getStatements`) | `RyaStoreQueryEngine` → `Store.scan` | `AccumuloStore.scan` (`Scanner`) | `HBaseStore.scan` (`Get` / `Scan` + `HBaseCodec`) | `RocksStore.scan` → `RocksScan` + `RocksCodec` |
| Batched join & index lookup (`BatchLookup`, `EntityPrefetchStep`) | `RyaStoreQueryEngine.batchQuery` → `Store.batchScan` | `AccumuloStore.batchScan` (`BatchScanner`) | `HBaseStore.batchScan` → `HBaseBatchScan` (`MultiRowRangeFilter`) | `RocksStore.batchScan` → `RocksScan` |
| Writes, deletes & counters (`RdfCloudTripleStoreConnection.add/remove`) | `RyaStoreDAO` + `EvalStatsMutations` → `Store.newWriter` | `AccumuloCellWriter` (`MultiTableBatchWriter` + `SummingCombiner`) | `HBaseCellWriter` (`BufferedMutator` + `CounterObserver`) | `RocksCellWriter` (`WriteBatch` + `uint64add`) |
| Star intersection & counts (`SubjectMergeStep`, `SubjectMergeCountStep`) | `Store.intersect` / `countIntersection` | `AccumuloStore` + `EntityIntersectingIterator` | `HBaseIntersection` + `IntersectionEndpoint` | `RocksIntersection` (native leapfrog) |
| Counted unused patterns (`CountedPatternStep`, O26) | `Store.countRanges` | `AccumuloStore` + `RangeCountingIterator` | `HBaseRangeCount` + `RangeCountEndpoint` | `RocksCount` (native key-end parser) |
| Native bulk files (`BulkBuild`, `SparkBuild`) | `Store.bulk` → `BulkImport` | `AccumuloBulkImport` (`AccumuloRFiles`) | `HBaseBulkImport` (`tripatha.hbase.bulk`, `HBaseHFiles`) | `RocksBulkImport` (`SstFileWriter`) |
| Table lifecycle & splits (`Prepare`, `LoaderMain`) | `Store.tables` → `TableAdmin` | `AccumuloStore.Admin` | `HBaseStore.Admin_` | `RocksStore.Tables` (column families) |

---

## 6. The data model

Inside Tripatha, a statement is a `RyaStatement` (`tripatha.api`):

| Field | Type | Meaning |
|---|---|---|
| `subject` | `RyaIRI` | subject IRI (blank nodes are turned into IRIs, see below) |
| `predicate` | `RyaIRI` | predicate IRI |
| `object` | `RyaType` | object: `RyaIRI` for an IRI, plain `RyaType` for a literal, `RyaTripleTerm` for an RDF 1.2 triple term |
| `context` | `RyaIRI` or `null` | named graph; `null` is the default graph |
| `qualifier` | `String` | an extra column qualifier inherited from Apache Rya; normally `null` |
| `columnVisibility` | `byte[]` | the Accumulo visibility label of the statement |
| `value` | `byte[]` | serialized `StatementMetadata`; empty in practice |
| `timestamp` | `Long` | defaults to the creation time |

A `RyaType` holds three strings: the data (the lexical form), the datatype IRI, and the language tag. `RyaIRI` is a `RyaType` with datatype `xsd:anyURI`.

`RyaTerm` exposes the read-only view used in RDF4J conversion. Mutable `RyaType` values and immutable triple terms implement it. The original `convertValue(RyaType)` entry point remains available to compiled callers. `RyaStatement.builder(existing)` edits that statement in place and returns the same instance. Use the no-argument builder for a fresh statement.

`RdfToRyaConversions` and `RyaToRdfConversions` translate between RDF4J values and Tripatha types.

**RDF 1.2 values.**
- A **triple term** (`<<( s p o )>>`) is a `RyaTripleTerm`: a `RyaType` with the reserved datatype `RyaSchema.TRIPLE_TERM`, whose data is the term's encoded form ([section 7.3](#73-value-encoding)). It can only be an object. It snapshots mutable components and returns defensive copies so the RDF value stays consistent with its encoded bytes. Its own object can be another triple term. A literal that claims the reserved datatype is refused.
- A **literal with a base direction** (`"..."@ar--rtl`) has the datatype `rdf:dirLangString`, and its language field holds the tag with the direction (`ar--rtl`).

**Blank nodes become IRIs.** `_:b1` is stored as the IRI `urn:tripatha/bnode/2012/07#b1` (`RyaSchema.BNODE_NAMESPACE`), and the Sail returns it as that IRI. The inference engine relies on this: it casts these values to `IRI` throughout. Only the endpoint turns them back into blank nodes, and only in its output (`BlankNodeOutput`, [section 17](#17-the-sparql-endpoint)).

**`null` context: two meanings.**

| Where | `null` context means |
|---|---|
| a `RyaStatement` used as a **pattern** for the DAO | any graph |
| an RDF4J `getStatements(..., contexts)` call, as an element of `contexts` | the default graph only |

The Sail translates between the two. To look up or delete *only* default-graph statements, it asks the DAO for "any graph" and keeps the results whose context is `null` (`StoreTripleSource.lookup`, `RdfCloudTripleStoreConnection.removeStatementsInternal`).

---

## 7. Storage layout

### 7.1 The tables

All tables are named `<prefix><suffix>`. The default prefix is `tripatha_`.

| Table | Row | Column family | Column qualifier | Visibility | Value | Purpose |
|---|---|---|---|---|---|---|
| `spo` | subject `00` predicate `00` object `01` type | graph IRI, empty for the default graph | qualifier, normally empty | statement's label | metadata, normally empty | patterns with a known subject |
| `po` | predicate `00` object `00` subject `01` type | same | same | same | same | patterns with a known predicate |
| `osp` | object `00` subject `00` predicate `01` type | same | same | same | same | patterns with a known object |
| `eval` | one value, or two joined by `00` | which counter: `s`, `p`, `o`, `sp`, `po`, `so`; `t` (datatype marker); or `h` (value histogram bucket, O36) | empty (all graphs) or a graph IRI; for `t`, the object's datatype IRI; for `h`, `datatype 01 bucket` | statement's label | a count, summed server side (encoding per backend in [section 7.7](#77-physical-layout-per-storage-backend-accumulo-hbase-rocksdb)) | cardinality statistics ([section 11](#11-statistics-and-join-ordering)), datatype markers ([section 12.9](#129-comparisons-as-value-ranges)), and value histograms ([section 20.3.10](#20310-value-range-histograms-o36)) |
| `graphs` | graph IRI | `g` | empty | statement's label | empty | named-graph markers |
| `ns` | a prefix, or `tripatha` | `namespace`, `version`, `datatypes` or `index` | empty, or the index id | none | namespace IRI, `1.1.0`, `1`, or index state | namespaces, storage version, whether the datatype markers are complete, index state |
| `text` | word `00` predicate `00` subject `00` object hash | graph IRI | qualifier | statement's label | empty | full-text index (optional, [section 15](#15-text-and-geo-search)) |
| `textcount` | word `00` predicate | `n` | empty | statement's label | a count, summed server side | the text index's posting counts, which plan an `AND` ([section 15.4](#154-text-queries-and-their-candidates)) |
| `geo` | S2 Hilbert cell `00` predicate `00` subject `00` object hash | graph IRI | qualifier | statement's label | empty | geospatial index (optional) |
| `entity` | shard: `murmur3(subject) mod shards`, zero-padded decimal | the term: predicate `01` object (as `po` encodes it) | subject `01` graph `01` qualifier | statement's label | empty | entity index (optional, [section 13.7](#137-the-entity-index-stars-shard-by-shard)) |

`RyaStoreDAO.init()` creates the first six tables if they are missing and attaches the summing combiner to `eval`. `IndexManager` creates `text` and `geo` when their index is enabled.

### 7.2 Row keys of the statement tables

`WholeRowTripleResolver` builds the three rows. For `ex:alice ex:age 42` in graph `ex:g1`, these are the exact bytes. Printable bytes are shown as text, the others in hex:

```
spo  row  http://ex.org/alice 00 http://ex.org/age 00 800000012a 01 05
po   row  http://ex.org/age 00 800000012a 00 http://ex.org/alice 01 05
osp  row  800000012a 00 http://ex.org/alice 00 http://ex.org/age 01 05

     column family     http://ex.org/g1
     column qualifier  (empty)
     visibility        the statement's label, or empty
     value             (empty)
```

Broken into parts, the `spo` row is:

```
┌─────────────────────┬────┬───────────────────┬────┬──────────────┬────┬────────┐
│ http://ex.org/alice │ 00 │ http://ex.org/age │ 00 │  800000012a  │ 01 │   05   │
└─────────────────────┴────┴───────────────────┴────┴──────────────┴────┴────────┘
  subject, UTF-8       sep   predicate, UTF-8   sep   object value   type  marker:
                                                      (encoded 42)   sep   xsd:integer
```

**The type suffix always comes last.** It is `01` plus a marker byte, and it sits after the third element in all three layouts. When a row is read back, `WholeRowTripleResolver.deserialize` splits it:
1. at the **first** `00` (end of the first part);
2. at the **last** `00` (start of the third part);
3. at the **first** `01` (start of the type).

The type is put back on the object, wherever the object sits in the row.

### 7.3 Value encoding

The object's bytes come from a **type resolver** (`RyaContext` picks one by datatype). Each resolver encodes the lexical form and appends `01` plus a **marker byte** that says how to decode it. Numbers and dates use [Calrissian mango](https://github.com/calrissian/mango)'s `LexiTypeEncoders`: hexadecimal strings whose text order is the numeric order.

| Datatype | Resolver | Marker | Example: value → encoded data part |
|---|---|---|---|
| IRI (`xsd:anyURI`) | `RyaIRIResolver` | 2 | `http://ex.org/bob` → `http://ex.org/bob` |
| `xsd:string` | `RyaTypeResolverImpl` | 3 | `"Alice"` → `Alice` |
| `xsd:long` | `LongRyaTypeResolver` | 4 | |
| `xsd:integer` | `IntegerRyaTypeResolver` | 5 | `-7` → `7ffffffff9`, `42` → `800000012a`, `1000` → `8000000203e8` |
| `xsd:double` | `DoubleRyaTypeResolver` | 6 | `3.5` → `c00c000000000000` |
| `xsd:dateTime` | `DateTimeRyaTypeResolver` | 7 | `2024-05-01T10:00:00+02:00` → `8000018f332ae400` (milliseconds, UTC) |
| any other datatype | `CustomDatatypeResolver` | 8 | data, then `01` + datatype IRI + `01 08` |
| `xsd:byte` | `ByteRyaTypeResolver` | 9 | |
| `xsd:boolean` | `BooleanRyaTypeResolver` | 10 | `true` → `1` |
| `xsd:float` | `FloatRyaTypeResolver` | 11 | |
| `xsd:short` | `ShortRyaTypeResolver` | 12 | |
| `xsd:int` | `IntRyaTypeResolver` | 13 | `42` → `8000002a` |
| triple term | `TripleTermResolver` | 14 | `<<( <urn:a> <urn:b> <urn:c> )>>` → `02 urn:a 02 urn:b 02 urn:c 03 05 03 06` |

A few consequences:
- **Language-tagged literals** go through the custom resolver: `"ciao"@it` is stored as `ciao@it 01 http://www.w3.org/1999/02/22-rdf-syntax-ns#langString 01 08`. `geo:wktLiteral` values are stored the same way, with their own datatype IRI.
- **Literals with a base direction** are stored the same way, with the direction in the tag: `"x"@ar--rtl` is `x@ar--rtl 01 http://www.w3.org/1999/02/22-rdf-syntax-ns#dirLangString 01 08`.
- **Triple terms** are `02 esc(subject) 02 esc(predicate) 02 esc(object)`, where the object is its own full encoding, marker included, so a nested term is the same layout applied again.
  - `esc` replaces the four bytes that must not appear raw: `00` → `03 04`, `01` → `03 05`, `02` → `03 06`, `03` → `03 03`. IRIs and ordinary text contain none of them, so in practice only the inner object's `01` and marker are escaped (`03 05 03 06` in the example above). Each level of nesting doubles the escape bytes of the innermost object.
  - The leading `02` keeps all triple terms together in the object order, and the inner subject comes first. The terms about one subject, or one subject and predicate, are therefore one range of `po` ([section 12.7](#127-triple-terms)).
  - `EncodingCompatibilityTest` pins the exact bytes of every resolver and row layout, these included.
- **`xsd:int` and `xsd:integer` are different values** with different markers (13 and 5), as they are in RDF.
- **Ordering:** `-7 < 42 < 1000` and `7ffffffff9 < 800000012a < 8000000203e8` compare the same way, so values of one numeric type are sorted by value inside the tables.
- **Time zones:** `xsd:dateTime` keeps the instant but not its offset. It reads back in UTC.
- **Old constants:** `RdfCloudTripleStoreConstants` still declares `URI_MARKER = 7`, `DATATYPE_LITERAL_MARKER = 11` and so on, from Apache Rya. They are not the bytes written. The resolvers' constants above are.

### 7.4 Why `00` and `01` are reserved

Rows are split at `00` and `01` when they are read back, so a value containing either byte would make its row unreadable. `RyaTypeResolverImpl.checkNoReservedBytes` rejects such values when they are written. That means literals containing U+0000 or U+0001, and custom datatype IRIs containing them. `TypeEncodingDelimiterTest` checks that no resolver ever emits those bytes.

For the same reason, Accumulo's own lexicoders must not replace mango's encoders: they emit raw binary, which can contain both bytes.

### 7.5 The other key parts

- **Column family = graph.** Restricting a scan to a graph is one `fetchColumnFamily(graph)` call. Dropping a graph is a delete restricted to that column family, in every table that uses it ([section 10](#10-deletes-graph-drops-and-purges)).
- **Visibility = the statement's label.** The three statement cells, the statistics counters, the graph marker and the index entries of a statement all carry the same label.
- **Timestamp = the statement's timestamp.** All tables and index entries get the same one, so a delete computed from the stored statement hits every copy.
- **Writing a statement again** produces the same keys with a newer timestamp. Accumulo's versioning keeps only the newest, so the statement is still stored once (but its statistics are counted twice, see [section 11](#11-statistics-and-join-ordering)).
- **The same statement under two labels** is two cells per table. A reader holding both labels gets it twice: nothing deduplicates them.

### 7.6 Alternative hashed layout

`RyaTripleContext` can also use `WholeRowHashedTripleResolver`, which prefixes the `spo` and `po` rows with a hash. This option (`tbl.hashprefix`) comes from Apache Rya and is off by default. The rest of this document describes the default layout.

**It is deprecated** (O9, [section 20.8](#208-not-done-and-why)):
- **It doesn't do what it is kept for:** every row of one predicate gets the same prefix, so a hot predicate stays one range, while sorted IRIs and `prepare`'s quantile splits already spread different subjects and predicates.
- **It costs:** 33 bytes more per `spo` and `po` row.
- **Features refuse it:** graph sizes and merge joins.

Stores on it keep working, and a DAO opening one logs a warning. Its setter and resolver are marked `@Deprecated`; leave it off for a new store.

### 7.7 Physical layout per storage backend (Accumulo, HBase, RocksDB)

Sections 7.1–7.5 define Tripatha's **logical cell model** (`table`, `row`, `family`, `qualifier`, `visibility`, `timestamp`, `value`) above the `Store` SPI (`tripatha.store`). Each backend maps that logical cell onto its native key-value engine so that unsigned byte sort order `(row, family, qualifier, visibility)`, visibility filtering, and server-side counter summation have the exact same semantics on all three backends:

```mermaid
flowchart TB
    cell["Logical Tripatha Cell<br/>table, row, family (graph), qualifier, visibility, timestamp, value"]

    cell --> acc["Accumulo (tripatha.accumulo)<br/>Native 5-part key in 1 table per logical table<br/>row | cf=family | cq=qualifier | cv=visibility | ts -> value<br/>Counters: decimal text + SummingCombiner<br/>Bulk files: RFile"]

    cell --> hb["HBase (tripatha.hbase / HBaseCodec)<br/>1 HBase table per logical table, single CF 'c'<br/>row (empty -> 00, max 32,767 B) | cf='c' | cq=family 00 qual 00 vis | ts -> value<br/>Visibility: HBase CellVisibility tag (VisibilityController)<br/>Counters: 8-byte BE + CounterObserver (or Increment)<br/>Bulk files: HFile (tripatha.hbase.bulk)"]

    cell --> rdb["RocksDB (tripatha.rocksdb / RocksCodec)<br/>1 column family per logical table in one local DB<br/>key = esc(row) 00 01 family 00 qual 00 vis (00 -> 00 FF)<br/>value = 8-byte BE ts + payload (last write wins)<br/>Counters: 8-byte LE + uint64add merge operator<br/>Bulk files: RocksDB SST"]
```

| Aspect | Accumulo (`tripatha.accumulo`) | HBase (`tripatha.hbase`) | RocksDB (`tripatha.rocksdb`) |
|---|---|---|---|
| **Table container** | One Accumulo table per logical table (`<prefix>spo`, …) | One HBase table per logical table, each with a single column family `c` | One RocksDB **column family** per logical table inside one database directory (`TableKind` stored in default CF) |
| **Row bytes** | Logical row verbatim | Logical row verbatim; empty row encoded as single byte `00`; rows `> 32,767` bytes refused (`HBaseCodec.MAX_ROW_BYTES`) | Escaped row (`00` → `00 FF`) terminated by `00 01`, so native unsigned byte order matches Accumulo row-prefix order without a Java comparator (`RocksCodec`) |
| **Column family & qualifier** | Native `ColumnFamily` and `ColumnQualifier` | Single HBase family `c`; HBase qualifier = `family 00 qualifier 00 visibility` (`00` forbidden in family/qualifier/visibility, preserving Accumulo sort order) | Appended directly to key after `00 01`: `family 00 qualifier 00 visibility` (`00` forbidden in family/qualifier/visibility) |
| **Visibility labels** | Native `ColumnVisibility` part of the key; enforced by tablet servers | Stored **twice**: in the qualifier (so identical triples under two labels stay distinct cells and labels read back to clients) **and** as HBase `CellVisibility` tags enforced by `VisibilityController`. Empty auths map to reserved label `tripatha.none` (`HBaseLabels` + `tripatha_labels` canary) | Suffix of the key (`RocksCodec`); evaluated natively per key on every scan/count/intersection in `RocksScan`, `RocksCount`, and `RocksIntersection` via `VisibilityExpression` |
| **Timestamp & versioning** | Native `long` timestamp (newest first); `VersioningIterator` keeps newest | Native HBase cell timestamp (`Long`); `VERSIONS = 1` on data tables (all versions kept until compaction on coprocessor counter tables) | 8-byte big-endian timestamp prefixed to the value (`value = ts_BE8 || payload`); single version per key (last write wins) |
| **Counter tables (`eval`, `textcount`)** | Decimal UTF-8 string deltas summed by `SummingCombiner` on scan and compaction | **Coprocessor mode (default):** 8-byte big-endian `long` deltas stamped with atomic unique timestamps, summed on read/flush/compaction by `CounterObserver`. **Increment mode:** native HBase `Increment` (zero-value cells dropped; bulk counter import refused) | 8-byte little-endian `uint64` deltas merged natively by RocksDB's built-in `uint64add` merge operator (counter CFs refuse plain `PUT`s; non-counter CFs refuse deltas) |
| **Object-type row suffix check (O20)** | Server-side `RegExFilter` (`ri`, priority 11, linear `[\s\S]*` + quoted suffix) | Server-side `RowFilter` with `RegexStringComparator` (same linear pattern) | Direct trailing byte comparison in `RocksScan` (no regex) |
| **Batched lookups** | Native `BatchScanner` | `HBaseBatchScan`: exact rows via multi-`Get`; ranges split per region with parallel `MultiRowRangeFilter` scans | Parallel chunked `RocksScan` across `query.join.lookupthreads` |
| **Server-side star intersection (O23) & range counts (O26)** | `EntityIntersectingIterator` and `RangeCountingIterator` (`tripatha.accumulo.iterators`) | Paged RPC coprocessor endpoints `IntersectionEndpoint` and `RangeCountEndpoint` (`tripatha.hbase.coprocessor`, invoking `preScannerOpen` for `VisibilityController`) | Native in-process leapfrog (`RocksIntersection`) and key-end counter (`RocksCount`) |
| **Native bulk-load files (O3, O10, O28)** | RFiles (`AccumuloBulkImport`, `AccumuloRFiles`, `tripatha.spark`) | HFiles (`HBaseBulkImport`, `HBaseHFiles` in `tripatha.hbase.bulk`, `tripatha.spark --backend hbase`, reading label ordinals from `tripatha_labels` canaries) | SST files (`RocksBulkImport`, `SstFileWriter` + `ingestExternalFile`) |

**Concrete byte layout for `ex:alice ex:age 42` (`spo`, graph `ex:g1`, visibility `A`, timestamp `T`):**

```
Logical cell:
  row        = http://ex.org/alice 00 http://ex.org/age 00 800000012a 01 05
  family     = http://ex.org/g1
  qualifier  = (empty)
  visibility = A
  timestamp  = T
  value      = (empty)

Accumulo (table <prefix>spo):
  Key   = (row, cf="http://ex.org/g1", cq="", cv="A", ts=T)
  Value = ""

HBase (table <prefix>spo):
  Row   = http://ex.org/alice 00 http://ex.org/age 00 800000012a 01 05
  CF    = c
  CQ    = http://ex.org/g1 00 00 A
  TS    = T
  Tags  = CellVisibility("A")   [label ordinals enforced by VisibilityController]
  Value = ""

RocksDB (column family <prefix>spo):
  Key   = http://ex.org/alice 00 FF http://ex.org/age 00 FF 800000012a 01 05 00 01 http://ex.org/g1 00 00 A
  Value = <8-byte BE T>
```

For full HBase and RocksDB design rationale (split planning, coprocessor counter timestamps, visibility canaries, compaction holds, and bulk-import spike invariants), see [BACKENDS-STUDY.md](../BACKENDS-STUDY.md) (§3–§4 for HBase and §10 for RocksDB).

---

## 8. From a triple pattern to a range scan

### 8.1 Choosing the table

`RyaTripleContext` holds four `TriplePatternStrategy` objects and asks them in this order:
1. `SpoWholeRowTriplePatternStrategy`
2. `PoWholeRowTriplePatternStrategy`
3. `NullRowTriplePatternStrategy`
4. `OspWholeRowTriplePatternStrategy`

The first whose `handles(...)` returns true builds the range. For the eight combinations of bound (✓) and unbound (·) positions:

| s | p | o | Table | Scan range (start; the end is the start followed by `FF`) |
|---|---|---|---|---|
| ✓ | ✓ | ✓ | `spo` | `s 00 p 00 o 01` |
| ✓ | ✓ | · | `spo` | `s 00 p 00` |
| ✓ | · | ✓ | `osp` | `o 00 s 00` |
| ✓ | · | · | `spo` | `s 00` |
| · | ✓ | ✓ | `po` | `p 00 o 00` |
| · | ✓ | · | `po` | `p 00` |
| · | · | ✓ | `osp` | `o 00` |
| · | · | · | `spo` | everything (empty start, end `FF`) |

Here `o` means the object's encoded value **without** its type suffix. A known graph does not change the table: it becomes a column-family restriction.

```mermaid
flowchart TD
    start["Pattern (s, p, o)"] --> q1{"subject bound?"}
    q1 -- "yes" --> q2{"predicate bound,<br/>or object unbound?"}
    q2 -- "yes" --> spo["spo table<br/>row prefix: s, then p, then o"]
    q2 -- "no: s ? o" --> osp1["osp table<br/>row prefix: o 00 s"]
    q1 -- "no" --> q3{"predicate bound?"}
    q3 -- "yes" --> po["po table<br/>row prefix: p, then o"]
    q3 -- "no" --> q4{"object bound?"}
    q4 -- "yes" --> osp2["osp table<br/>row prefix: o"]
    q4 -- "no" --> full["spo table<br/>full scan"]
```

### 8.2 What the scan adds on top of the range

`RyaStoreQueryEngine.query(pattern, conf)` builds one `Scanner` over the chosen table, with the reader's authorizations, and adds:

| Addition | When | How |
|---|---|---|
| object-type check | the object is bound | The range ignores the type suffix, so values of different types with the same data bytes fall in the same range: the string `"800000012a"` and the integer `42` both encode to `800000012a`. So the scan keeps only rows ending in the object's own type suffix (`01` and the marker, or `01` datatype IRI `01 08`). It is a row suffix in the `ScanSpec`:<br>• **RocksDB** compares the bytes.<br>• **Accumulo and HBase** filter on the server with an equivalent linear expression, `[\s\S]*` and the quoted suffix. On Accumulo this is a `RegExFilter` at priority 11, named `ri`.<br>A row regex from the configuration (`query.regex.*`), or the hashed layout, still uses `AbstractTriplePatternStrategy.buildRegex`'s full expression. |
| graph restriction | the pattern has a context | `fetchColumnFamily(graph)` |
| qualifier | the pattern has a qualifier | `fetchColumn`, or a `RegExFilter` on the qualifier (priority 8) |
| time to live | `query.ttl` is set | a `TimestampFilter` (priority 9) keeping cells newer than now minus the TTL |
| result cap | `query.limit` is set | the iterator stops after that many statements |

`RyaStatementCellIterator` turns each returned Accumulo key back into a `RyaStatement`, including its graph, visibility and timestamp.

### 8.3 The running example, scan by scan

| Lookup | Table | Range start |
|---|---|---|
| `ex:alice ex:knows ?friend` | `spo` | `http://ex.org/alice 00 http://ex.org/knows 00` |
| `?friend ex:age ?age`, `?friend` unbound | `po` | `http://ex.org/age 00` |
| `?friend ex:age ?age` with `?friend = ex:bob` | `spo` | `http://ex.org/bob 00 http://ex.org/age 00` |

### 8.4 Many patterns at once: `batchQuery`

`RyaStoreQueryEngine.batchQuery(patterns, conf)` returns the union of the matches of many patterns. They must all resolve to the same table and share one context.
- **Readers:** with more than `getMaxRangesForScanner()` ranges (default 2) it uses one `BatchScanner` over all the ranges. Otherwise it uses one `Scanner` per range, read one after the other.
- **No type check:** it adds no object-type regex, because the patterns have different objects. Callers must match results to patterns exactly. `BatchLookup` does ([section 13](#13-batched-joins)), and so does `IndexSearcher` ([section 15](#15-text-and-geo-search)).

---

## 9. The write path

### 9.1 From an INSERT to Accumulo

```mermaid
sequenceDiagram
    autonumber
    participant C as HTTP client
    participant SC as SparqlController
    participant U as RDF4J update executor
    participant CN as RdfCloudTripleStoreConnection
    participant DAO as RyaStoreDAO
    participant MF as RyaTableMutationsFactory
    participant IM as IndexManager
    participant W as MultiTableBatchWriter
    participant A as Accumulo tablet servers
    C->>SC: POST /sparql (INSERT DATA ...)
    SC->>CN: open connection (clones the configuration)<br/>apply auths and visibility parameters
    SC->>U: prepareUpdate + execute
    U->>CN: addStatement(s, p, o, graph)
    CN->>CN: convert to RyaStatement<br/>(one per graph, label = conf.cv)
    CN->>DAO: add(iterator of statements)
    loop each statement
        DAO->>MF: serialize(statement)
        MF-->>DAO: 3 mutations (spo, po, osp)
        DAO->>W: spo, po, osp mutations
        DAO->>W: graph marker (once per call, graph and label)
        DAO->>DAO: CounterBatch.add (+1 on 6 or 12 counters)
        DAO->>IM: add(statement)
        IM->>W: text and geo entries (if enabled)
    end
    DAO->>W: summed counter cells (eval)
    DAO->>W: flush() (default: after every add call)
    W->>A: mutations, grouped by tablet server
    SC-->>C: 204 No Content
```

`RdfCloudTripleStoreConnection.addStatementInternal` builds one `RyaStatement` per target graph (just the default graph when none is given). It gives each the connection's visibility label (`conf.cv`) and hands them to the DAO in one `add` call.

### 9.2 What one statement writes

For `ex:alice ex:age 42` in graph `ex:g1`, with statistics and both indexes on:

| Table | Cells | Notes |
|---|---|---|
| `spo`, `po`, `osp` | 1 each | the rows of [section 7.2](#72-row-keys-of-the-statement-tables) |
| `graphs` | 1 | row `http://ex.org/g1`, family `g`. Written once per `add` call for each graph and label, not once per statement. |
| `eval` | 13 | 6 counters (`s`, `p`, `o`, `sp`, `po`, `so`) for all graphs, 6 more for graph `ex:g1`, and the datatype marker of `ex:age` for `xsd:integer`. The marker is written once per `add` call for each predicate, datatype and label, whether or not statistics are on. |
| `text` | 0 | `42` is not a string, so the text index ignores it |
| `geo` | 0 | not a `geo:wktLiteral` |

A label such as `"Colosseo di Roma"@it` adds one `text` entry per distinct word. A WKT point adds one `geo` entry, and a polygon up to 32.

### 9.3 Counters are summed before they are written

`EvalStatsMutations.CounterBatch` adds up the counter deltas of a whole `add` call in memory: one entry per distinct counter key (row, family, graph, label). It writes one cell per key, holding the sum. The combiner on the server adds cells up the same way, so writing `+3` once equals writing `+1` three times.

It keys the entries by the bytes it writes, in arrays, with no object per counter (O35, [section 20.6.10](#20610-the-daos-counter-sums-keyed-by-bytes-o35)). Each DAO keeps one batch and empties it at the end of every call, so a bulk writer reuses its capacity. Texts that encode to the same bytes add to one cell, as the store would add them.

The batch is written early once it holds 50,000 keys (`MAX_PENDING_COUNTERS`), so memory stays bounded. The Sail adds statements one call at a time, so this summing pays off only for bulk callers, such as the loader, that pass thousands of statements per call.

**Leaving counters of 1 out.** The planner reads a missing counter as 1 ([section 11.2](#112-how-a-patterns-cardinality-is-estimated)), so a counter whose total is 1 changes no estimate. Most subject counters are such: a subject rarely has two statements with the same object (`so`) or the same predicate (`sp`).

`add(statements, CounterPolicy.SKIP_SUBJECT_ONES)` leaves out the `s`, `sp` and `so` cells whose sum for the call is 1 and which are their counter's only cell. A counter has one cell per label, and a reader adds up the ones it can see: a 1 left out next to another label's cell would read one too low.
- **When it is exact:** only when the call holds every statement of its subjects. So with this policy the whole call's counters are summed before any is written, without the early write at 50,000 keys.
- **Who uses it:** the loader passes whole blocks of entities, which meet that condition ([section 18.3](#183-load)).
- **What it saves:** about half of the counter cells it sends.

### 9.4 Flushing, threads and transactions

- **Flushing:** by default (configuration key `ac.dao.flush`, read by `flushEachUpdate()`) the DAO flushes after every `add`, so a write is on the tablet servers when the call returns. Bulk writers call `setFlush(false)` and flush themselves.
- **Writer buffer:** set it with `setBatchWriterConfig(...)` before `init()`. The default buffer is 10,000,000 bytes, with a 60-second timeout and 4 write threads.
- **Threads:** `add` is `synchronized`, so one DAO serves one writer thread at a time. Parallel writers each need their own DAO, as the loader does.
- **Transactional mode (`tx.enabled`, v1.2.0):** Accumulo and HBase provide single-row atomicity, not distributed multi-table transactions. By default (`tx.enabled=false`) Sail writes stream directly to the DAO (best for bulk ingest, where a commit is a flush and rollback is a no-op). When `tx.enabled=true`, Tripatha layers four opt-in ACIDity levels above the backend-agnostic `Store` SPI (`org.tripatha.store.tx`) with **zero read-path overhead** on Accumulo and HBase:
  1. **Level 1 — Connection-scoped write buffering (`TransactionBuffer`, `BufferedTripleSource`):** `add`, `remove`, and `clear` stay buffered in memory (up to `tx.maxbuffer`, default `100,000`) until `commit()`. `rollback()` discards the buffer with zero writes reaching the store. Queries, `getStatements`, `size`, and `getContextIDs` inside an open transaction overlay uncommitted adds and filter uncommitted deletes/clears (`O(|pendingAdds|)` streaming memory; zero overhead when a transaction has no staged writes).
  2. **Level 2 — Commit journal & serialized crash recovery (`<prefix>txlog`, `TxJournal`, `TxSerializer`):** before applying mutations, `TxCoordinator` validates the full batch pre-journal (rejecting invalid IRIs/values with `400` before touching `txlog`), performs a lease-ownership fencing check, and atomically writes a single `COMMITTED` record via `Store.compareAndSet` (claiming one of 32 bounded reusable `tx:s:00`..`tx:s:31` slots reset to `EMPTY` via ABA-safe CAS on completion so LSM stores never accumulate `tx:` tombstones, overflowing to `tx:<txId>` above 32 concurrent commits, while remaining backwards-compatible with legacy `tx:<txId>` rows). Format v2 records the concrete ordered adds (fixed timestamps strictly above any deleted statement in the same batch), resolved deletes, and graph clears (preserving full RDF 1.2 triple terms, directional language strings, escaped control bytes, and visibility labels) together with `lockScopes`, `bumpScopes`, and `preCommitVersions` (v1 records remain readable with inferred graph scopes). While a commit or recovery replay runs, a background heartbeat renews both `lock:<scope>` and `(j, lease)` (encoding `expiresAtMs + txId`) every `leaseMs / 3` so large commits (such as multi-million-triple graph drops) never lose their lease, and `TxLeaseFence` checks lease ownership before every flush, graph drop, batch delete, version bump, and journal completion (discarding local `CellWriter` buffers on every apply failure) so a stalled writer whose lock was stolen stops without overwriting a later commit. Recovery — whether triggered on startup, periodically (`tx.recoveryintervalms`, default `60,000` ms), via `POST /admin/tx/recover`, or **on-demand before a new transaction can take over an expired lock or commit to an overlapping scope** — replays surviving expired records oldest-first while holding exclusive recovery leases, re-checks the slot under lock (eliminating TOCTOU double-replays), advances optimistic version counters, refuses to replay any superseded record, and quarantines only strictly permanent encoding failures into `failed:<txId>` (preserving full raw entry bytes and leaving unexpired or unknown-format entries untouched).
  3. **Level 3 — Optimistic concurrency control & lease locking (`TxLockManager`, `Store.compareAndSet`):** backed by native single-row CAS on every backend (`ConditionalWriter` on Accumulo, `Table.checkAndMutate` on HBase, synchronized CAS on RocksDB). Configurable via `tx.locking=none|graph|subject` (default `graph`, `tx.maxsubjectlocks=1000`). Scope keys link each connection's readable authorizations so shared-auth writers using different labels serialize cleanly while disjoint tenants touching only their own labelled triples never collide; deletes of shared/unlabelled cells dynamically escalate locks to the deleted cell's visibility and clears lock/bump all readable labels including unlabelled `""`. Active commits register in a Dekker-ordered 32-slot `act:00`..`act:31` registry (with `RocksScan` `setIterateUpperBound`) so cross-graph/wildcard live-commit checks stay `O(1)` (`0.23 ms` after 100,000 distinct graphs). Commits acquire deadlock-free sorted-key leases (`lock:<scope>`, TTL `tx.lockleasems=30000`), recover any expired overlapping journal entry before stealing a stale lease, verify observed optimistic versions (`ver:<scope>` recorded for reads, queries including `GRAPH <g>`/`GRAPH ?g`, `size()`, and `getContextIDs()`) to prevent lost updates (`TxConflictException` → `SailConflictException` → HTTP `409 Conflict`, with automatic endpoint retries via `tripatha.tx.conflict-retries=3`), bump versions, and release leases via CAS (deleted on RocksDB; reset to `EMPTY` on Accumulo/HBase to avoid same-millisecond MVCC `Delete`-masks-`Put` shadowing). Once the commit is journaled or apply begins (including when `tx.journal=false`), any subsequent lease loss or write failure throws non-retryable `TxOutcomeUnknownException` (HTTP `503 Service Unavailable`, never retried by `runWithConflictRetry`) so non-idempotent updates cannot run twice. On Accumulo, transactional `deleteVisible` runs in 10,000-cell exact-timestamp chunks with lease fencing before every flush so a stalled writer cannot delete newer commits partway through a graph drop.
  4. **Level 4a — Native RocksDB Snapshot Isolation & Cluster Seqlock Consistent Reads (`StoreSnapshot`, `RocksSnapshot`, `TxCoordinator.executeConsistentRead`):** on backends where `Store.supportsSnapshots()` is true (RocksDB), `startTransactionInternal()` opens a ref-counted native `org.rocksdb.Snapshot` passed via `StoreRdfConfiguration.getReadSnapshot()` → `ScanSpec.snapshot()` into `RocksScan`, `RocksCount`, and `RocksIntersection`, and `RocksCellWriter` keeps multi-table `DELETE`/`INSERT` batches inside a single atomic `WriteBatch`. Concurrent commits from other connections stay completely invisible for the lifetime of the transaction (`IsolationLevels.SNAPSHOT`), with automatic cleanup on `commit()`, `rollback()`, or `close()`. On Accumulo and HBase (`!supportsSnapshots()`), `tx.consistentreads=true` (default) wraps Sail reads (`evaluateInternal`, `getStatementsInternal`, `hasStatementInternal` stopping at the first match, `sizeInternal`, `getContextIDsInternal`) in a pre-read batched `txlog` scan plus two ordered post-read `txlog` scans (locks/active-slots/journal first, then versions strictly second so parallel `batchScan` reordering can never miss a finishing commit), re-verifying all previously pinned scopes across multi-graph read-only transactions (including on read-only `commit()`), waiting up to `tx.consistentreadwaitms=5000` (`TxReadBusyException` → HTTP `503` + `Retry-After`), and enforcing `tx.consistentreadmaxrows=100000` (`TxConsistentReadLimitException` → HTTP `413`). See [section 23](#23-transactions-and-acidity-across-backends) for the full design across all three backends.

  On the SPARQL endpoint (`SparqlOperations`), enabling `tripatha.tx.enabled=true` wraps SPARQL `UPDATE`, Graph Store `DELETE`, and Graph Store `PUT` (`replaceGraph`, parsing before clearing up to `tx.max-buffer`) in atomic transactions with automatic OCC conflict retries, while bulk tools (`tripatha.loader`, `tripatha.spark`, and large streaming `POST /sparql/data`) bypass the transaction buffer for full ingest speed.

### 9.5 Opening a store

`RyaStoreDAO.init()`:
1. creates any missing tables;
2. checks that the summing combiner is attached to `eval`, and attaches it if not. Listing a table's iterators needs `ALTER_TABLE`, so for a user without it the check is skipped;
3. opens the batch writers and the query engine;
4. reads the storage version (`ns` row `tripatha`, family `version`):
   - **on a store it has just created,** it writes version `1.1.0` (`1.2.0` with the entity index on) and the `datatypes` flag, which says that every statement of the store has its datatype markers ([section 12.9](#129-comparisons-as-value-ranges));
   - **when a loader rebuild job starts,** it raises the store to `1.3.0`: older code neither records its deletes while an index is BUILDING nor refuses graph drops during a job ([section 18.6](#186-rebuild));
   - **with the entity index on,** it raises an older store to `1.2.0`, so that code from before the index, which would add statements without their postings, refuses to write to it ([section 13.7](#137-the-entity-index-stars-shard-by-shard));
   - **on any other store,** it writes neither. A store created before the markers keeps its version (`1.0.0`, or none) and has no flag, so comparisons there read whole predicates;
   - **on a store whose version is newer than its own,** it opens read-only: every write method (`add`, `delete`, `dropGraph`, `purge`, namespaces, index rebuilds) throws. A newer store may rely on writes this code doesn't make, as a 1.1.0 store relies on the markers. Versions compare number by number between the dots;
5. creates the `IndexManager`, which opens, creates or validates the index tables ([section 15.6](#156-index-lifecycle)).

`StoreMetadata` reads and writes the format row. A purge saves the version, datatype marker flag and histogram definition together and restores only the fields that were present. The DAO controls the flush. A version with an empty, signed, nonnumeric or overflowing component makes the store read-only, even when an earlier component looks older. A missing version still means a legacy store.

`init()` writes nothing when the store is already set up, so a read-only account (such as an endpoint user) can open it.

The version check came with the markers, so a build from before it isn't stopped from writing to a 1.1.0 store, and its statements would have no markers. No such build is deployed: the project is a pre-release snapshot.

---

## 10. Deletes, graph drops and purges

### 10.1 Deleting statements

Deleting cannot just write delete markers for a pattern: a marker needs the exact key, including the visibility label and timestamp, which the caller doesn't know. So `deleteMatches` reads first:

```mermaid
sequenceDiagram
    participant CN as Connection
    participant DAO as RyaStoreDAO
    participant QE as RyaStoreQueryEngine
    participant W as BatchWriters
    CN->>DAO: delete(pattern, filter, conf)
    DAO->>QE: query(pattern, conf), with the caller's auths
    QE-->>DAO: stored statements (graph, label, timestamp)
    loop each match that passes the filter
        DAO->>W: putDelete in spo, po and osp (exact key, stored timestamp)
        DAO->>W: -1 on each of its counters
        DAO->>W: index deletes, recomputed from the stored statement
    end
    DAO->>W: flush (if flushEachUpdate)
```

- **Only visible statements are deleted.** A user can only delete what its authorizations let it see.
- **Graph scope**, as `removeStatementsInternal` maps it:
  - no contexts: every graph;
  - a `null` context: the default graph only, via the filter `st.getContext() == null`;
  - a named context: that graph.
- **Index deletes** are computed from the stored statement. This is why an index's terms may depend only on what `spo` stores ([section 21](#21-invariants)).

### 10.2 Dropping graphs: `dropGraph`

SPARQL `CLEAR` and `DROP` call `clearInternal`, which calls `dropGraph(conf, graphs...)`. Nothing is read first: it deletes with Accumulo `BatchDeleter`s, with the caller's authorizations.

1. **Statement and index tables.** In `spo`, `po`, `osp` and the active index tables, it deletes the whole range, restricted to the column families of the given graphs. A `null` graph means the default graph (empty family). No graphs at all means everything. The index tables use the graph as column family too, so the same delete clears them.
2. **Graph markers.** It deletes the markers of the named graphs, or all of them.
3. **Counters.** Only when dropping everything, it also deletes the visible `eval` counters, family by family. A single-graph drop leaves the all-graphs counters too high, which only affects join ordering.
4. **The entity index** files its postings under their term, not their graph: for each dropped graph, the postings whose qualifier names it are deleted (`EntityIndex.graphQualifierRegex`), a filtered pass over the table like the statement tables'.
5. **Not the datatype markers.** A writer adding statements meanwhile may have written its marker before this delete reached it, and a deleted marker would hide its statements from comparisons. A marker for a type with no values left only narrows less.

### 10.3 Listing graphs: the `graphs` table

`getContextIDs()` reads the visible markers. For each graph it checks that `spo` still holds at least one visible statement in it. Markers of graphs that turn out empty are deleted, so the list stays accurate after deletes. Markers are never cached across `add` calls, for the same reason.

### 10.4 Purge and destroy

- **`purge(conf)`** deletes everything visible from every table, then writes back the storage version and the `datatypes` flag it found, and the index state records. Exactly what it found: statements under labels the purger lacks stay, so a store without complete markers mustn't come out of a purge with the flag.
- **`dropAndDestroy()`** deletes the tables.

---

## 11. Statistics and join ordering

### 11.1 What is counted

Every insert adds `+1`, and every delete `-1`, to six counters:

| Counter | Column family | Row (for `ex:alice ex:age 42`) |
|---|---|---|
| subject | `s` | `http://ex.org/alice` |
| predicate | `p` | `http://ex.org/age` |
| object | `o` | `42` |
| subject + predicate | `sp` | `http://ex.org/alice 00 http://ex.org/age` |
| predicate + object | `po` | `http://ex.org/age 00 42` |
| subject + object | `so` | `http://ex.org/alice 00 42` |

- **Rows** use the *lexical* values, not the type-encoded ones. `"42"^^xsd:int` and `"42"^^xsd:integer` therefore share a counter.
- **Column qualifier:** empty for the all-graphs counter. A named-graph statement adds a second set of six cells whose qualifier is the graph IRI.
- **Visibility:** each cell carries the statement's label, so a reader only counts what it may see.

The combiner setting (`EvalStatsMutations.combinerSetting()`) is a `SummingCombiner`:
- **Name and priority:** `ryaStatsSum`, at priority 10, so it runs before the default versioning iterator at 20.
- **Encoding:** values are decimal text (`STRING`).
- **Scope:** it applies to all columns, at scan time and at both compaction scopes.

Accumulo sums the cells when they are read and when files are compacted, so the table converges to one cell per counter and label.

### 11.2 How a pattern's cardinality is estimated

`RyaStoreEvalStatsDAO.getCardinality` builds the row from the values' string forms joined by `00`. It reads the cell of the requested family, and qualifier (graph or empty), and adds up every visible cell (one per label). It returns `-1` if there is none.

`PatternConstants` extracts and validates the bound positions for both prefetch and individual estimates. A literal in subject, predicate or graph position makes a pattern impossible and the planner estimates zero without reading a counter. For valid bindings, `RdfCloudTripleStoreEvaluationStatistics` follows this decision tree.

```mermaid
flowchart TD
    sp["StatementPattern"] --> type{"rdf:type with<br/>subject and object unbound<br/>and conf.stats.rdftype.down?"}
    type -- "yes" --> max["Double.MAX_VALUE<br/>(run it last)"]
    type -- "no" --> fixed{"FixedStatementPattern?<br/>(from inference)"}
    fixed -- "yes" --> nf["number of ontology statements it holds"]
    fixed -- "no" --> s{"subject bound?"}
    s -- "yes" --> sx["counter sp if predicate bound,<br/>so if object bound, else s"]
    s -- "no" --> p{"predicate bound?"}
    p -- "yes" --> px["counter po if object bound, else p"]
    p -- "no" --> o{"object bound?"}
    o -- "yes" --> ox["counter o"]
    o -- "no" --> none["Double.MAX_VALUE - 1<br/>(full scan)"]
    sx --> miss{"counter found?"}
    px --> miss
    ox --> miss
    miss -- "no (-1)" --> one["1"]
    miss -- "yes" --> val["the visible total"]
```

The two-value counters (`sp`, `po`, `so`) are used because `query.usecompositecard` is on by default; with it off, only the single-value counters are read. The `rdf:type` push-down rule (`conf.stats.rdftype.down`) is **off by default**: using the real `p` counter for `?s rdf:type ?t` lets `QueryJoinOptimizer` keep small-class type lookups ahead of large Cartesian joins (such as BSBM BI `B01`, [section 20.3.12](#20312-exists-subqueries-real-rdftype-cardinality-and-runtime-bound-triple-terms-o44)).

More rules:
- **Indexed patterns:** an `IndexedStatementPattern` ([section 15](#15-text-and-geo-search)) gets its plain estimate times 0.001 (`SELECTIVITY`), but at least 1.
- **Subject-anchored triple terms:** a `StatementPattern` whose object variable is bound by a sibling `TripleRef` with a constant subject (narrowed by `TripleTermRangeSource`, [section 12.7](#127-triple-terms)) is estimated at `min(plain, max(10, cbrt(plain)))` instead of the full predicate count, so large stores anchor on the narrowed `po`/`osp` prefix rather than scanning another predicate first.
- **Value ranges**. A `ValueRangePattern` ([section 12.9](#129-comparisons-as-value-ranges)) in a join uses the shortest other pattern's estimate, capped at `query.valueranges.count` (1,000,000), as its counting budget. An available histogram estimate above that cap replaces the count. Otherwise the planner counts cells up to the cap. A count that reaches the cap gives only a lower bound, so the estimate becomes the larger of the cap and the plain estimate. With no join to order or counting disabled the estimate is a tenth of the plain estimate, with a minimum of one. Empty ranges also get one.
- **Filters:** a `Filter` node is estimated at a tenth of its argument.
- **Joins:** a `Join` is estimated at the larger of its two sides.

RDF4J's `QueryJoinOptimizer` uses these estimates to order joins, running the cheapest patterns first. For the running example:

| Pattern | Counter read | Estimate |
|---|---|---|
| `ex:alice ex:knows ?friend` | `sp` on row `http://ex.org/alice 00 http://ex.org/knows` | 1 |
| `?friend ex:age ?age` | `p` on row `http://ex.org/age` | 2 |

So the `knows` pattern runs first, and the `age` lookup runs once, with `?friend` bound.

**Read together** (O27, [section 20.2.6](#2026-plannings-counter-reads-together-o27)). Each estimate reads one counter, and on Accumulo or HBase a read is a round trip (0.4 to 0.65 ms on the Accumulo test cluster). So before the optimizers that estimate, `RdfCloudTripleStoreEvaluationStatistics.prefetch` works out every pattern's counter, through the method the estimates use, and reads them in one batch scan (`RyaStoreEvalStatsDAO.getCardinalities`). The estimates read that per-query map first. `query.stats.prefetch=false` reads them one by one.

### 11.3 Approximate by design

The counters only influence join order, never results, so some drift is accepted:
- **Re-inserts:** re-inserting an existing statement counts it twice, although Accumulo stores it once.
- **Graph drops:** dropping one graph doesn't adjust the all-graphs counters.
- **Failed loads:** a load that fails part way may have written counters for blocks it writes again on resume.
- **Left-out counters of 1** ([section 9.3](#93-counters-are-summed-before-they-are-written)):
  - Re-adding such a statement online reads 1 instead of 2.
  - A subject with one statement under label `A` and more under other labels reads the others only, one less.

**Switches:**
- `query.usestats=false` makes queries use RDF4J's own heuristic, with Tripatha's adjustments for inference and indexed patterns (`RyaDefaultStatistics`).
- `ac.stats.maintain=false` (`setMaintainStats(false)`) stops counting on writes.
- The endpoint's `tripatha.stats` sets both.

### 11.4 Graph sizes from the counters

*How many statements does each named graph hold?* `COUNT(*)` grouped by graph answers it exactly, but it reads every statement: minutes on a store of hundreds of millions. The counters answer it approximately with a handful of reads, and queries reach that answer through the predicate `stats:approxSize` (namespace `urn:tripatha:stats#`):

```sparql
PREFIX stats: <urn:tripatha:stats#>
SELECT ?graph ?statements WHERE { ?graph stats:approxSize ?statements }
```

**Where the number comes from.** Every statement in a named graph adds 1 to the counter of its predicate *for that graph*: family `p`, qualifier = the graph IRI ([section 11.1](#111-what-is-counted)). A graph's size is therefore the sum of its `p` counters over all predicates. There are few predicates (55 in the loader's dataset), so that is a few dozen small rows.

`GraphSizes` (`tripatha.store`, used through `RyaStoreEvalStatsDAO.graphSizes(conf)`) computes it in three steps, all with the reader's authorizations:

```mermaid
flowchart TD
    g["Step 1: graphs table — graphs with a visible marker"] --> p["Step 2: po table — distinct predicates,<br/>one seek each (skip scan), reused for 5 minutes"]
    p --> e["Step 3: eval table — one exact row per predicate, family p,<br/>summed per qualifier (graph)"]
    e --> out["graph IRI to approximate size,<br/>graphs without a marker or with a total of 0 left out"]
```

1. **Graphs.** The visible markers in the `graphs` table. A dropped graph keeps its counters ([section 10.2](#102-dropping-graphs-dropgraph)) but loses its marker, so it isn't listed.
2. **Predicates.** A skip scan of `po`:
   - read the first row, whose first part is a predicate;
   - seek to the predicate followed by byte `01`, the first possible row of the next predicate;
   - repeat until the table ends.

   That is one seek per predicate, not a read of the whole table. Seeks are usually milliseconds, but can take seconds while a bulk load keeps the tablet servers busy, so the list is kept for 5 minutes (`PREDICATES_TTL_MS`) per set of authorizations. A predicate used for the first time within that window isn't counted until the list is read again.
3. **Counters.** One `BatchScanner` over the exact `eval` rows of those predicates, family `p`. The values are added up per qualifier, keeping the graphs from step 1.

Scanning `eval` for family `p` directly would be simpler but much slower. A column-family restriction still reads the whole table unless the family has its own locality group, and `eval` holds about 50 bytes per statement.

**How the query uses it.** `ApproxCountOptimizer` (`tripatha.sail`, which also answers the predicates of [section 11.5](#115-class-and-predicate-sizes)) runs just before the inference rewrite ([section 12.3](#123-the-optimizer-pipeline)). It replaces every pattern whose predicate is `stats:approxSize` with a `FixedStatementPattern` holding one statement per graph (`<graph> stats:approxSize "n"^^xsd:long`), the same in-memory node inference uses ([section 14.3](#143-example-rdfssubclassof)). The rest of the query, such as filters, joins, bound subjects and `ORDER BY`, works as for any pattern. The sizes are read only if the query contains such a pattern, and fail with an explanation when the store was opened without statistics.

**Approximate**, like every counter: re-inserted statements and resumed load blocks count twice, and a new predicate shows up only after the predicate list is read again.

---

### 11.5 Class and predicate sizes

The same counters give two more sizes (O8, [section 20.3.9](#2039-approximate-counts-from-the-counters-o8)), answered by the same optimizer:

```sparql
PREFIX stats: <urn:tripatha:stats#>
SELECT ?class ?members WHERE { ?class stats:approxInstances ?members } ORDER BY DESC(?members)
SELECT ?predicate ?statements WHERE { ?predicate stats:approxTriples ?statements }
```

- **`stats:approxInstances`:** a class's `rdf:type` statements, its all-graphs `po` counter (row `rdf:type 00 class`, family `po`, empty qualifier). With the class constant, that one row is read; with a variable, one scan of `rdf:type`'s counter rows, one per class.
- **`stats:approxTriples`:** a predicate's statements, its all-graphs `p` counter. With a variable, the predicates come from the list graph sizes keep (step 2 above).
- **Counted as stored:** no inference, so a subclass's members aren't a class's. The `po` and `p` families never leave out counters of 1, so the counts drift only as every counter does ([section 11.3](#113-approximate-by-design)).
- **Labels:** read under the query's labels, and HBase's unfolded deltas added up.

A class's size costs one counter cell where `COUNT(*)` reads every member: on the join benchmark 0.4 against 12.4 ms on RocksDB at 10M.

## 12. The query path

### 12.1 End to end

```mermaid
sequenceDiagram
    autonumber
    participant C as HTTP client
    participant SC as SparqlController
    participant CN as RdfCloudTripleStoreConnection
    participant P as RyaQueryOptimizerPipeline
    participant ES as RyaEvaluationStrategy
    participant TS as StoreTripleSource
    participant QE as RyaStoreQueryEngine
    participant A as Accumulo
    C->>SC: GET /sparql?query=SELECT ...
    SC->>CN: getConnection() (configuration cloned)<br/>auths= narrows the authorizations
    SC->>CN: prepareQuery, evaluate (RDF4J parses the query into a tree)
    CN->>CN: evaluateInternal: clone the configuration again,<br/>apply per-query bindings, wrap the tree in QueryRoot
    CN->>ES: new RyaEvaluationStrategy(StoreTripleSource, statistics, inference engine)
    CN->>P: optimize(tree)
    P->>P: inference rewrite, index rewrite,<br/>join ordering with Tripatha statistics
    CN->>ES: evaluate(optimized tree)
    loop rows pulled by the result writer
        ES->>TS: getStatements(s, p, o, contexts)
        TS->>QE: query(pattern, conf) or batchQuery(...)
        QE->>A: Scanner or BatchScanner, with the request's auths
        A-->>QE: cells
        QE-->>TS: RyaStatements
        TS-->>ES: RDF4J Statements
    end
    ES-->>SC: binding sets, streamed
    SC-->>C: SPARQL JSON / XML / CSV / TSV
```

Results are lazy: Accumulo is scanned as the result writer asks for rows, so `LIMIT` and `ASK` stop the scans early.

### 12.2 `evaluateInternal` step by step

`RdfCloudTripleStoreConnection.evaluateInternal(tupleExpr, dataset, bindings, includeInferred)`:

1. **Per-query configuration.** It clones the connection's configuration, then applies overrides passed as query bindings named after configuration keys:

   | Binding | Effect |
   |---|---|
   | `query.auth` | authorizations for this query (comma-separated) |
   | `query.infer` | inference on or off |
   | `query.usestats` | statistics-based join ordering on or off |
   | `query.useindex` | text and geo index on or off |
   | `query.ttl`, `query.startTime` | only statements written in a time window |
   | `query.printqueryplan` | log the optimized plan |

   If RDF4J asks for no inferred statements (`includeInferred = false`), inference is turned off.
2. **Tree.** It clones the tree, so the caller's copy is never modified, and wraps it in a `QueryRoot`.
3. **Collaborators.** It builds:
   - a `StoreTripleSource` over the DAO, with the per-query configuration;
   - an `EvaluationStatistics`: `RdfCloudTripleStoreEvaluationStatistics` when statistics are on, `RyaDefaultStatistics` otherwise;
   - a `RyaEvaluationStrategy`;
   - a `RyaQueryOptimizerPipeline`.
4. **Optimize, then evaluate.** `strategy.optimize(...)`, then `strategy.evaluate(...)`.

### 12.3 The optimizer pipeline

`RyaQueryOptimizerPipeline` is RDF4J 6.1's standard pipeline with twelve Tripatha steps added (marked ★):

```mermaid
flowchart TD
    o1["BindingAssigner<br/>BindingSetAssignmentInliner"] --> o2["★ TextQueryValidator<br/>rejects malformed constant text:matches queries"]
    o2 --> o3["ConstantOptimizer, RegexAsStringFunctionOptimizer,<br/>CompareOptimizer, ConjunctiveConstraintSplitter,<br/>DisjunctiveConstraintOptimizer, ★ IriEqualityOptimizer,<br/>SameTermFilterOptimizer, UnionScopeChangeOptimizer,<br/>QueryModelNormalizer, ProjectionRemovalOptimizer"]
    o3 --> o3a["★ TripleTermOptimizer.fold<br/>constant triple terms become values (section 12.7)"]
    o3a --> o3b["★ ApproxCountOptimizer<br/>stats: patterns from the counters (sections 11.4, 11.5)"]
    o3b --> o4["★ InferenceOptimizer<br/>15 OWL/RDFS rewrites (section 14)"]
    o4 --> o5["★ IndexSearchOptimizer<br/>text and geo patterns (section 15)<br/>only when the store has indexes"]
    o5 --> o5b["★ ValueRangeOptimizer<br/>comparisons narrow patterns to value ranges (section 12.9)"]
    o5b --> o5c["★ SelectiveFilterOrderOptimizer<br/>attaches selective string filters before join ordering (section 20.3.13)"]
    o5c --> o6["QueryJoinOptimizer<br/>join order from Tripatha statistics (section 11)"]
    o6 --> o6a["★ ExistsJoinOptimizer<br/>reorders EXISTS/NOT EXISTS with outer Filter bindings (section 20.3.12)"]
    o6a --> o6b["★ TripleTermOptimizer.order<br/>each triple-term pattern right after what binds its term (section 12.7)"]
    o6b --> o7["IterativeEvaluationOptimizer, ★ LeftDeepJoinOptimizer,<br/>FilterOptimizer, FilterInValuesOptimizer,<br/>FilterOptimizer, OrderLimitOptimizer"]
    o7 --> o8["★ LeftDeepJoinOptimizer<br/>right-nested joins become left-deep (section 13)<br/>and cleans stale UNION Filter scope flags"]
    o8 --> o9["★ SubjectMergeOptimizer<br/>a star's constant patterns become one merge join (section 13.6)"]
    o9 --> o10["★ SubjectMergeCountOptimizer<br/>a star's COUNT asked of the store (section 13.7)<br/>only when the store intersects"]
    o10 --> o11["★ CountedPatternOptimizer<br/>lookups of unused objects counted (section 13.8)"]
```

**Where the Tripatha steps sit:**
- **Graph sizes** are filled in before inference, which leaves the in-memory pattern they produce alone.
- **Inference** runs after the tree is normalized and before join ordering. Join ordering therefore runs once, on the final tree, and sees the patterns inference created.
- **The index rewrite** runs after inference, so sub-properties added by inference are searched too. It runs before join ordering, which then sees the much smaller indexed patterns.
- **The value-range rewrite** runs after it: a pattern an index already narrows is left alone. Join ordering then sees the narrowed estimate.

### 12.4 The evaluation strategy

`RyaEvaluationStrategy` extends RDF4J's `DefaultEvaluationStrategy` and changes four `prepare` methods (`Join`, `LeftJoin`, `StatementPattern`, `TripleRef`). It also overrides `precompile`, for its own node types, `SubjectMergeJoin` and `SubjectMergeCount`, which RDF4J's dispatch would refuse:

| Node | Step used |
|---|---|
| `SubjectMergeJoin` (a star's constant patterns) | `SubjectMergeStep`, which intersects their subject-sorted lists ([section 13.6](#136-merge-joins-a-stars-constant-patterns-intersected)) |
| `SubjectMergeCount` (a star's or a class's `COUNT`) | `SubjectMergeCountStep`, which asks the store for the count of each group of shards ([section 13.7](#137-the-entity-index-stars-shard-by-shard)) |
| `CountedPattern` (a pattern whose object nothing else uses) | `CountedPatternStep`: each row repeated as many times as the store counts, or RDF4J's own step for a row it can't count ([section 13.8](#138-counted-patterns-a-matchs-number-not-its-statements)) |
| `Join` or `LeftJoin` topping a chain of attribute lookups | the chain's own steps over an `EntityPrefetchStep` ([section 13.5](#135-entity-prefetch-a-chain-of-joins-at-once)) |
| `Join` whose right side is a plain statement pattern (optionally under filters) | `BatchedJoinStep` ([section 13](#13-batched-joins)); otherwise RDF4J's own join |
| `IndexedStatementPattern` | RDF4J's `StatementPatternQueryEvaluationStep`, reading through an `IndexTripleSource` ([section 15](#15-text-and-geo-search)) |
| `FixedStatementPattern` | matched against its in-memory list of ontology statements ([section 14](#14-inference)) |
| `TripleRef` (a triple-term pattern) | `TripleRefStep` ([section 12.7](#127-triple-terms)) |
| a `StatementPattern` whose object is a triple term with a constant or runtime-bound subject | RDF4J's `StatementPatternQueryEvaluationStep`, reading through a `TripleTermRangeSource` ([section 12.7](#127-triple-terms)) |
| a `StatementPattern` whose object a `STRSTARTS` filter constrains | RDF4J's `StatementPatternQueryEvaluationStep`, reading through an `ObjectPrefixSource` ([section 12.8](#128-strstarts-as-a-prefix-range)) |
| `ValueRangePattern` (a pattern whose object comparisons bound) | RDF4J's `StatementPatternQueryEvaluationStep`, reading through a `ValueRangeSource` ([section 12.9](#129-comparisons-as-value-ranges)) |
| `TransitivePropertySP` | the closure computed by `InferenceEngine.findTransitiveProperty` when one end is bound; otherwise a plain lookup |
| any other node | RDF4J's default |

### 12.5 `StoreTripleSource`: RDF4J lookups on top of Tripatha

`StoreTripleSource` (an inner class of the connection) is the only way the evaluation reads statements. `getStatements(s, p, o, contexts)`:
1. **Prefetched batches first.** It looks the lookup up in the batches a batched join or an entity prefetch fetched ahead. If the lookup is there, it is answered from memory.
2. **Otherwise one scan per graph.** It converts the lookup to a `RyaStatement` pattern and calls `RyaStoreQueryEngine.query`, applying RDF4J's context semantics:
   - no contexts: one lookup over every graph;
   - one graph: a lookup restricted to its column family;
   - `null`: an "any graph" lookup, keeping only results without a context (the default graph);
   - several graphs: one lookup per graph, read one after the other.
3. **Conversion.** It converts each `RyaStatement` to an RDF4J `Statement`.

### 12.6 The running example, optimized

```
QueryRoot
└── Projection (?friend, ?age)
    └── Join                                     algorithm: RyaBatchedJoin
        ├── StatementPattern  ex:alice ex:knows ?friend      estimate 1 → spo scan
        └── StatementPattern  ?friend  ex:age   ?age         estimate 2 → spo lookup per friend
```

The join is set up as a batched join. With only one left row (`ex:bob`) there is nothing to batch, so that row's lookup goes straight to the store. With thousands of friends, the lookups would be fetched 1000 at a time.

`query.printqueryplan=true` logs a plan like this.

### 12.7 Triple terms

RDF4J's parser turns a triple term in a pattern into a `TripleRef(s, p, o, ?t)` node, joined with the statement pattern that uses `?t` as its object. Annotations (`{| |}`) and reified triples (`<< >>`) are the same thing plus an `rdf:reifies` pattern. So `?claim rdf:reifies <<( ex:alice ?p ?o )>>` is:

```
Join
├── TripleRef         ex:alice ?p ?o  →  ?t
└── StatementPattern  ?claim rdf:reifies ?t
```

RDF4J's own step for `TripleRef` lists every triple term in the store. Tripatha replaces it:

1. **Constant terms are folded** (`TripleTermOptimizer.fold`). A `TripleRef` whose parts are all constants becomes a one-row binding of `?t` to that term, which the statement pattern then looks up like any other object. Nested terms fold from the inside out. The term is bound through a row, not written into the pattern: RDF4J reuses a pattern's constant `Var` in a way that breaks its one-parent rule for triple terms.
2. **The others are ordered** (`TripleTermOptimizer.order`, right after join ordering). Each `TripleRef` is moved to just after the first pattern that binds its `?t`. A `TripleRef` nothing else binds stays first.
3. **A bound term is matched in memory** (`TripleRefStep`). With `?t` bound, the step unifies the term's parts with the pattern's, without reading anything.
4. **A range replaces the full read** (`TripleTermRangeSource`). When the `TripleRef` has a constant subject — or a variable subject (and optional predicate) bound at evaluation time from an outer join, as in 2-hop provenance queries — and its statement pattern has no subject or object bound, that pattern reads only the objects that start with the term's encoded prefix: `02 esc(subject) 02`, plus `esc(predicate) 02` when the predicate is constant or runtime-bound too. This is a range of `po`, or of `osp` when the pattern's predicate is unbound. The `TripleRef` after it still checks every result, so the range can only save reads. In a batched join such a pattern is batched only once its subject or object is bound, like an indexed pattern.
5. **Otherwise the store is asked** (`StoreTripleSource.tripleTerms`): the terms that are objects of some statement, read as the range of all triple terms, deduplicated, and descended into for nested patterns.

The statistics count a triple term like any other object, and estimate a `TripleRef` high, so join ordering starts from the other patterns. Inference ignores triple terms.

### 12.8 `STRSTARTS` as a prefix range

`?p :sku ?s FILTER(STRSTARTS(?s, "SKU-AB"))` would read every `:sku` statement for the filter to keep a few. `ObjectPrefixSource` reads only the statements whose object starts with the prefix instead.

**When it applies** (`ObjectPrefixSource.prefixFor`):
- **The pattern:** its subject and object are variables, and its predicate is an IRI (a range of `po`) or a variable (a range of `osp`).
- **The filter:** a `Filter` above the pattern, reached through joins and filters only, so it applies to every row the pattern contributes to. Not across an `OPTIONAL`, a `UNION` or a subquery.
- **The condition:** it has a conjunct `STRSTARTS(?o, "constant")` on the pattern's object, with a non-empty constant.
- **The settings:** `query.prefixranges` is on, which is the default.

**Why the answers can't change:**
- **The filter stays** and decides every row; the range only skips rows it would reject.
- **Every match is inside the range.** `STRSTARTS(?o, "abc")` is true only for a string or language-tagged string starting with `abc`. Both are stored as their text first: `abc-1`, or `abc-2@en` for a language-tagged one.
- **Everything else fails anyway.** For numbers, dates, booleans, IRIs and triple terms the function is an error, which a filter treats as false.
- **No type check.** The range is a `RyaAnyTypeRange`, for which `RyaStoreQueryEngine` adds none, so both kinds of string are read in one scan.

**Not `STRSTARTS(STR(?o), …)`.** `STR` of the number 42 is `"42"`, but numbers, dates and booleans are stored in encodings of their own, outside that range.

**At run time,** when the pattern's subject or object is bound (in a join, for example), the lookup is already narrow and goes to the store as usual. In a batched join such a pattern is batched only once its subject or object is bound, like an indexed pattern.

**Precedence.** Before wrapping a pattern for whole-predicate slicing, `SubjectMergeOptimizer` checks for the prefix while the original filter and join parents are still visible. A slice wrapper would otherwise hide the filter even when execution fell back to one scan. `ObjectPrefixIT` compares result multisets with prefix ranges on and off, forces the single-pattern threshold to one and checks the trace with and without explicit predicate splits.

### 12.9 Comparisons as value ranges

`?obs :hasResult ?v FILTER(?v > 60)` would read every `:hasResult` statement for the filter to keep a few. A `ValueRangePattern` reads only the results above 60 instead, a little widened (O14, [section 20.3.5](#2035-comparisons-as-value-ranges-o14)).

**Why a range is possible:**
- Within one predicate, `po` rows sort by the object's data bytes.
- For `xsd:int`, `xsd:short`, `xsd:long`, `xsd:integer`, `xsd:double`, `xsd:float` and `xsd:dateTime`, mango's encodings sort like the values ([section 7.3](#73-value-encoding)): negatives first, `-INF` to `INF` and then NaN for doubles, UTC milliseconds for date-times.
- Not the others:
  - `xsd:decimal`, `xsd:date` and other custom datatypes store their lexical text;
  - `xsd:byte` stores the two hex digits of its unsigned byte, so its negative values sort after the positive ones.

**What has to be known: the datatypes of the predicate's objects.** The type is the last part of a `po` row, after the subject, so nothing in the row layout groups them. The counters can be turned off. So every `add` writes a **datatype marker**: an `eval` counter cell per predicate, datatype and label, in family `t` (`DatatypeMarkers`).
- **When written:** once per call and key, as graph markers are, whether or not statistics are on, and before the rows it stands for.
- **When removed:** only by a purge. Deletes and `dropGraph` leave them ([section 10.2](#102-dropping-graphs-dropgraph)).
- **Who sees them:** a reader sees a marker under the same labels as the statements it stands for, so it learns only the types of statements it may see. A type is present when any of its visible cells holds more than zero: markers only receive +1 deltas, and HBase's increment mode resets a purged counter to zero instead of deleting it.
- **Trusted only when complete:** that is, in a store created by code that writes them, which `init()` flags in `ns` ([section 9.5](#95-opening-a-store)). A store without the flag is never narrowed.
- **Not atomic:** an `add` whose flush fails can leave rows without their marker, until they are added again (the loader's resume does). Like every partial write, it isn't transactional.

**When it applies** (`ValueRangeOptimizer`, after the index search and before join ordering):
- **The pattern:** a plain `StatementPattern` (not one inference or an index built) with a variable subject, an IRI predicate, and the compared variable as its object, used nowhere else in it.
- **The filter:** above the pattern, reached through joins, unions, the left side of an `OPTIONAL` or a `MINUS`, and extensions that don't bind the variable, as with the indexes ([section 15.7](#157-the-query-side-step-by-step)).
- **The conditions:** conjuncts `<`, `<=`, `>`, `>=` or `=` between the variable and a constant number or `xsd:dateTime`, on either side.
- **The datatypes:** read once per query and predicate, under the query's labels. Every one of them must sort like its values and be comparable with the constants (numbers with numbers, date-times with date-times). Otherwise the pattern is left as it is.
- **The settings:** `query.valueranges` is on, which is the default. There is no result limit (`query.limit`), no hashed row layout and no row regular expression.

**When the whole predicate fits.** For a joined range, the planner checks the all-graph predicate count already prefetched for this query. If it is greater than one and at most the counting cap, the planner asks for datatype markers alone and runs the capped count. It makes no extra statistics request for this check. A graph-specific count, a missing statistic or a one cannot establish this bound. This decision changes cost estimates only. The original filter still checks the values.

**The ranges** (`ValueRanges`): one per datatype, each a scan of `po` from `p 00 start` to `p 00 stop 00 FF`, keeping the rows of that type with the type check of [section 8.2](#82-what-the-scan-adds-on-top-of-the-range). A range only has to hold every value the filter can keep, so its bounds are widened on purpose:
- **Numbers.** RDF4J compares two numbers in a common type, rounding both to a float or a double when either is one. So the long 2^60 + 100 equals the double 2^60. Each bound is widened by 2^-20 of the constant plus 2^-120, more than that rounding, then floored or ceiled into the type's own values and clamped to its range.
- **NaN.** RDF4J orders doubles with `Double.compare`, which puts NaN above every number, so `?v > 60` keeps a NaN. A double or float range without an upper bound runs past `INF` to the type's last data.
- **Date-times** are stored as UTC milliseconds and read back with a `Z`. A constant without a time zone is read as UTC: XSD compares a value with a zone and one without only beyond 14 hours, on the side that reading gives, and in between the comparison is an error, which the filter rejects. The bounds are widened by a second.
- **What bounds nothing:** a constant that is NaN, infinite, ill-typed, or a date-time outside the years 1 to 9999, and `!=`. Leaving a condition out only widens the ranges.
- **What reads nothing:** contradictory bounds (`?v > 10 && ?v < 5`), or a type no value of which can match (a byte above 200) gets no range.
- **When there are no ranges at all:** when a type's range would be open at both ends, as a byte's always is. The types share the predicate's rows, so each range also reads, and drops, the other types' rows whose data falls in it, and a range open at both ends costs a whole scan.

**Why the answers can't change:** the filter stays and decides every row, and each range is a superset of the values the filter keeps. `ValueRangesTest` checks this against RDF4J's own comparisons, in strict and standard mode, for every narrowed type and every kind of constant, edges included.

**At run time,** a `ValueRangeSource` reads the ranges one after the other, through `StoreTripleSource` with the usual graph semantics. When the pattern's subject or object is bound (in a join, say), the lookup is already narrow and goes to the store as usual. In a batched join such a pattern is batched only once its subject or object is bound, like an indexed pattern.

**The estimate** decides whether the range drives a star, so it is counted (O25, [section 20.3.6](#2036-a-counted-estimate-for-a-value-range-o25)):
- **When:** the pattern is in a join (looking up through filters and the left side of `OPTIONAL`s), and the statistics are the store's. A pattern on its own needs no estimate, so it isn't counted.
- **How:** `RyaStoreQueryEngine.countValueRanges` counts the cells of the ranges without decoding them, through the same scan specification as the lookup (labels, TTL, server iterators), in every graph. The types share the cap, and each range is one round trip. A count is made once per query, predicate, ranges and cap, never kept across queries.
- **The cap:** the estimate of the shortest other statement pattern of the join (through joins, filters and the left side of `OPTIONAL`s), and at most `query.valueranges.count` (1,000,000).
  - Ranges holding that many cells are at least as long as that pattern, so they wouldn't drive the join, and counting further would only cost time.
  - The ceiling bounds what a count reads: the cells cross to the client. Without the entity index, the merge plan reads lists at least that long anyway. With it, a star's lists don't reach the client, so a long count can cost more than the star.
  - It was a fixed 10,000 until 2026-11-18. At 100M triples, `class-value-int`'s range of tens of thousands of cells reached it, was estimated as its whole predicate, and lost the plan: 510 ms against 224 with the relative cap ([section 20.3.6](#2036-a-counted-estimate-for-a-value-range-o25)).
- **What it gives:**
  - a range shorter than the cap is estimated at its count, so a selective condition drives its star;
  - one that reaches the cap is estimated as if it weren't narrowed (at least the cap), so a condition most values pass leaves the star to its constant patterns.
- **At 10^12** even the ceiling is too few for ranges of billions: an estimate the store makes (a count in the servers, or a sample) is needed there.
- **Without a count** (`query.valueranges.count=0`), the estimate is a tenth of the predicate's count ([section 11.2](#112-how-a-patterns-cardinality-is-estimated)).
- **In plans:** the pattern's signature shows the count, or "at least N cells", N being the cap.

**Tests:**
- `ValueRangeIT` compares every query with the setting on and off, with and without a label and with inference.
- `DatatypeMarkersIT` checks the markers, the flag, the version check and what a range reads, on each backend.

---

## 13. Batched joins

### 13.1 The problem

With a nested-loop join, every row from the left side costs one Accumulo round trip for the right side. A left side of 100,000 rows means 100,000 small scans, one after the other.

RDF4J's join optimizer makes this worse for three patterns or more. It nests the ordered joins to the right, `Join(a, Join(b, c))`, so the inner join is evaluated once per row of `a`, with a single row on its left: there is nothing to batch. `LeftDeepJoinOptimizer`, the last step of the pipeline, rotates them to `Join(Join(a, b), c)`. RDF4J evaluates both shapes as the same nested loops, so the results and their order are the same, but now every join has all the rows on its left and a statement pattern on its right. It leaves alone what RDF4J doesn't evaluate as a nested loop over the left bindings: merge joins, scope changes, subqueries, and the join subclasses inference builds.

### 13.2 The idea

`BatchedJoinStep` keeps the nested-loop semantics but fetches the right-hand lookups in batches:

```mermaid
sequenceDiagram
    participant BJ as BatchedJoinStep
    participant L as Left step
    participant TS as StoreTripleSource
    participant BL as BatchLookup
    participant QE as RyaStoreQueryEngine
    participant R as Right step (RDF4J's own)
    loop until the left side is exhausted
        BJ->>L: read a window of left rows<br/>(up to 64, then doubling to 1000)
        BJ->>BJ: for each row, the lookup the right side will make<br/>(LookupKey: s, p, o, contexts)
        BJ->>TS: prefetch(keys)
        TS->>BL: fetch(dao, conf, keys, limit)
        BL->>BL: group keys by (table, named graph)
        BL->>QE: batchQuery(patterns of one group)
        QE-->>BL: stored statements (one BatchScanner)
        BL->>BL: give each statement to the keys it matches exactly
        BL-->>TS: Map of LookupKey to statements
        TS->>TS: push onto the prefetch stack
        loop each of the left rows, in order
            BJ->>R: evaluate(row)
            R->>TS: getStatements(...) answered from the prefetched map
            R-->>BJ: joined rows
        end
        BJ->>TS: release the prefetched batch
    end
```

The right side is still RDF4J's own statement-pattern step, run once per left row. Only where its statements come from changes, so join semantics (optional variables, repeated variables, graph scopes) stay RDF4J's.

**Window sizes.** `JoinWindow` starts with up to 64 left rows. A smaller positive SPARQL `LIMIT` plus `OFFSET` reduces that first fetch. Only a projection, extension or filter may intervene between the join and the slice. An order, aggregate or another join can require the entire input. The window doubles up to `query.join.batchsize` even if the first fetch produced no matches. Only RDF4J applies the slice to the output.

### 13.3 When a join is batched

`RyaEvaluationStrategy.batchableRightPattern` allows batching only when all of these hold:
- **The store:** the triple source is a `StoreTripleSource`.
- **Settings:** `query.join.batchsize` is above 1 (default 1000), and `query.limit` is not set.
- **The query:** it has no `FROM` / `FROM NAMED` dataset.
- **The join:** it is not a merge join, and RDF4J is not tracking result sizes or times.
- **The right side:**
  - it is a statement pattern, possibly under filters, with no variable-scope change and no subquery;
  - it is not a `FixedStatementPattern` or a `TransitivePropertySP`;
  - if it is an `IndexedStatementPattern`, the left side binds its subject or its object (so the lookup is a plain store lookup).

The join then shows `algorithm: RyaBatchedJoin` in the plan. A chunk with a single left row skips the prefetch: its one lookup goes straight to the store.

### 13.4 Keeping the answers identical

`BatchLookup` is where correctness is decided:
1. **Grouping.** Keys are grouped by the table their pattern resolves to and by the named graph they ask for. Each group is one `batchQuery`.
2. **Exact matching.** The scan ranges are looser than the keys: they ignore the object's type, and they may overlap. So every stored statement is matched to each key on the key's bound positions:
   - same subject and predicate;
   - the same encoded object, data **and** type;
   - for default-graph keys, no context.

   A key's answer is exactly what a single lookup would have returned.
3. **No double counting.** Within a group, a stored cell counts once, identified by its statement, graph, qualifier, label and timestamp.
   - **Disjoint groups skip it** (O17, [section 20.2.5](#2025-less-work-per-looked-up-row-o17)). A key's range is its bound parts in the table's order, each followed by a delimiter: on `spo`, `s 00 p 00` for `(s, p, ?)` and `s 00 p 00 o 01` for `(s, p, o)`. On `po` it is `p 00 o 00`, on `osp` `o 00 s 00`. Stored terms hold no delimiter byte.
     - So two ranges overlap only when one key's parts are a strict prefix of another's, as `(s, p, ?)` and `(s, p, o)` with the same subject and predicate are. Equal parts give the same range, which a scan reads once.
     - A group with no such pair is disjoint, whatever its shapes: no cell comes twice, and the scan doesn't record the cells it has seen. It still encodes each cell's object when a key binds one, to match the type exactly.
     - Only groups whose keys bind different numbers of parts are checked pattern by pattern.
   - Subject ranges (step 4) overlap the keys they stand for, so a group read that way keeps the check.
   - **Such a group is also read on several threads** (O16, [section 20.2.4](#2024-more-lookups-in-flight-o16); `query.join.lookupthreads`; unset, `Capabilities.lookupThreads()`: 4 on RocksDB, 16 on Accumulo, 1 on HBase). Each key's cells come from its own range, so the patterns can be cut into chunks of at least `query.join.lookupthreadkeys` (256). A group keeps one pattern per range, its bound parts in the table's order, so no range is read by two chunks: keys of one range may differ in an object's type, in their graph condition (any graph, the default graph) or only in the creation time a `RyaStatement` keeps. A key asked for twice is answered once, and a chunk left empty is dropped.
     - With the endpoint's `tripatha.adaptive-lookups` (default `true`), `SparqlOperations` counts concurrent query evaluations through response streaming. At the start of each evaluation it caps this connection's lookup threads at the integer number of available processors divided by active queries, with a minimum of one. It releases the count on success, failure and cancellation. The setting does not resize a running query, change the shared store configuration or bound all JVM threads.
     - **Within each batch scanner** (O70, [section 20.2.10](#20210-adaptive-accumulo-batch-scanner-threads-o70)), `RyaStoreQueryEngine` marks ordinary and counted statement lookups in `ScanSpec` when `query.numthreads` is unset. Accumulo chooses the worker count after filtering ranges. Fewer than four ranges retain two threads. Four or more target four threads, rising to eight for at least 32 subject-first (`spo`) ranges. Other backends keep their previous thread counts. Adding the range-count iterator preserves the hint.
     - Each `AccumuloStore` shares 48 extra workers across open adaptive scanners, enough for eight simultaneous batches to grow from two to eight. Each scanner tries to reserve the extra workers without waiting, falling back from eight to four to two as needed. Failed opens return the reservation immediately. A guarded close releases it even on cancellation or a close error. This bounds only the extra workers. An explicit `query.numthreads` (endpoint `tripatha.accumulo.scanner-threads`) skips adaptation and keeps its existing scope, including entity scans. Use `2` for the previous default. For endpoints, compare fixed and adaptive settings at the expected concurrency with the O70b response checks in [section 20.2.10](#20210-adaptive-accumulo-batch-scanner-threads-o70).
     - The query thread reads the first chunk; pool threads read the others, each reading, decoding and matching into a map of its own, under the query's trace.
     - The query thread waits for every chunk before it returns or throws, so no scan outlives the call. It then merges the maps: each key's list comes from one chunk, in a single scan's order.
     - The size cap of step 5 counts every chunk's statements together.
     - A thread that joins another's trace keeps its reasons to itself, since the trace's reason stack is the query thread's.
4. **One range per subject, when switched on** (`query.join.subjectranges`, off by default). In `spo`, a subject asked for by two or more keys of a group (the links of an entity chain, for example) is read as its whole range, `s 00`, instead of one range per key.
   - **The idea:** the subject's statements are neighbouring rows, so one seek reads them all.
   - **Why the answers don't change:** the exact matching of step 2 keeps only what each key asks for.
   - **Large subjects:** if the group's subject ranges return more than 64 cells per subject read whole, plus 1,024, a subject with many statements is among them. The group is then read again one range per key, and the trace notes it.
   - **Why it is off:** on the warm join benchmark it halved the ranges but read about four times the cells. Accumulo was no faster, and RocksDB was 49 to 64 % slower (O21, [section 20.2.8](#2028-one-range-per-subject-built-off-by-default-o21)). It may pay where a seek is a block read, on a cold cache, and that is still to be measured.
5. **A size cap.** If more than `query.join.prefetchlimit` statements (default 100,000) would be held in memory, `fetch` returns `null`. Nothing is cached, and every key is looked up on its own.
6. **Never a partial batch.** A key missing from the cache must mean "ask the store", never "no results". So a batch is registered whole or not at all.

Batches form a stack in `StoreTripleSource`, so nested batched joins each keep their own until they release it.

**Testing:** the ITs can push every join through chunk boundaries with `-Dtripatha.test.joinBatchSize=2`, and the endpoint tests with `-Dtripatha.join-batch-size=2`.

### 13.5 Entity prefetch: a chain of joins at once

A query that reads several attributes of each entity has one join, or one `OPTIONAL`, per attribute. A batched join only covers its own join:
- each required attribute is a batched join of its own: one batch scan per attribute for every 1000 rows;
- an `OPTIONAL` is RDF4J's left join, which isn't batched at all: one lookup per row.

`EntityChain` finds such runs, and `EntityPrefetchStep` fetches all their lookups together:

```
LeftJoin                    OPTIONAL { ?s ex:email ?e }     link
└── Join                    ?s ex:name ?n                   link
    └── StatementPattern    ?s a ex:Person                  driver: binds ?s on every row
```

1. **Finding the chain.** `RyaEvaluationStrategy.prepare(Join)` (before trying a batched join) and `prepare(LeftJoin)` call `EntityChain.find`. It walks down left arguments while each node is a join or `OPTIONAL` whose right side is one statement pattern (a *link*). Where it stops is the *driver*.
2. **Which links qualify:**
   - the pattern's subject or object is bound on every driver row (`getAssuredBindingNames`), so each lookup is a range on one subject or object;
   - the pattern uses no variable that a link below it binds, unless the driver binds it on every row; otherwise the lookup would depend on that link's results. When the lowest links fail this, they become part of the driver (an inferred type, for example);
   - a join whose pattern is under a filter is not a link: it stays in the driver, so the links above it are fetched only for the rows that pass;
   - a chain needs two links, or one `OPTIONAL`. A single join is left to `BatchedJoinStep`.
3. **The fetch.** `EntityPrefetchStep` reads the driver's rows in windows. For each row it works out every link's lookup (`BatchedJoinStep.lookupFor`), then fetches them all with one `StoreTripleSource.prefetch`. `BatchLookup` groups them by table and graph, so a window usually costs one `batchQuery`.
4. **The links** are RDF4J's own nested loops over those rows: `JoinIterator` for joins, `LeftJoinQueryEvaluationStep` for `OPTIONAL`s. Their pattern steps call `getStatements`, which finds the answers in memory. Results, and their order, are those of the plan without the prefetch.
5. **Release.** The loops ask for the next driver row only after the current row's lookups are done, so a window's statements are released when the next window is read. A lookup that misses goes to the store: it costs time, never a wrong answer.
6. **Window sizes.** Entity prefetch uses the same `JoinWindow` as a batched join ([section 13.2](#132-the-idea)). A window that would hold more than `query.join.prefetchlimit` statements is halved and fetched again. A single row still over the limit goes to the store.
7. **The next window, fetched ahead** (O16, [section 20.2.4](#2024-more-lookups-in-flight-o16); `query.join.prefetchahead`; on by default where lookups are read on several threads, that is RocksDB and Accumulo). From the second window on:
   - the next window's rows are read from the driver as soon as the current window is handed on;
   - their keys are built and their lookups fetched on another thread, under the query's trace, while the current window is joined.
   - **Only the query thread holds a batch,** so `StoreTripleSource`'s batches stay its own: it takes the next window's statements when the current one is used up (`StoreTripleSource.fetch`, then `hold`). A fetch too large to hold falls back to the halving of step 6.
   - **Memory:** at most two windows are in memory.
   - **Early stops:** a query that stops in its first window fetches no more than before.
   - **Closing:** closing the step waits for a fetch still running, so none outlives the query.

It is on by default: `query.join.entityprefetch`, or `tripatha.entity-prefetch` on the endpoint. Joins in a chain show `algorithm: RyaEntityPrefetch` in the plan, and the trace reason is `entity prefetch: N lookups for M rows fetched together`.

**Optional cost check (O38).** After merge selection, `StarPrefetchCost` considers a chain beginning with a constant star driver, a second required constant predicate and object on the same subject, and a required class on that subject. A sliced single list also qualifies as a driver. It needs cached composite cardinalities above one for all three patterns. An absent estimate, a missing counter, a multi-list merge, or an enclosing `LIMIT` leaves the chain unchanged.

For driver length D, first lookup list length F, class size C and L links, fetching together asks for about D × L keys. Checking the first link before prefetching predicts D + ceil(D × min(1, F / C)) × (L − 1) keys. This assumes independent membership within the class. The estimates use the counts already on the plan. The split must save more than `query.join.batchsize` keys to justify another batch. The trace records both costs and the decision.

When the check wins, `BatchedJoinStep` evaluates the first required lookup. One remaining required pattern uses a second batched join. A longer tail keeps `EntityPrefetchStep`, including its OPTIONALs and window limits. The first lookup binds no new variables. The original order and join semantics stay intact even if correlation makes the estimate inaccurate. See [section 20.2.9](#2029-checking-a-required-pattern-before-prefetch-o38).

**Limits.** Patterns rewritten by inference (subPropertyOf, inverseOf, symmetric and so on) are not single statement patterns any more, so they end the chain. Lookups are shared only within a window: an entity met in two windows is fetched twice.

**Testing:** `EntityChainTest` covers which nodes form a chain; `EntityPrefetchIT` checks results and order against the plan without it, the store lookups it saves, halved windows, labels and inference.

### 13.6 Merge joins: a star's constant patterns, intersected

"All entities matching X", the workload chosen as the target at 10^12 ([section 20.4](#204-stars-merged-then-intersected-in-the-servers)), is often a star whose objects are constants: `?x a :Person ; :worksFor :Acme ; :nationality :IT`. Join ordering drives it with the shortest pattern and looks the others up, one lookup per driver row and pattern. But each pattern is already a sorted list: in `po`, the rows of one predicate and object are `p 00 o 00 s 01 type`, in subject order. Reading the lists side by side and keeping the subjects found in all of them reads each list once, in sequence.

```
Join                                       ?x :name ?n            looked up per row, as before
└── SubjectMergeJoin (?x, 2 lists)         read in subject order and intersected
    ├── StatementPattern  ?x :worksFor :Acme      2,532 subjects
    └── StatementPattern  ?x :nationality :IT    47,218 subjects
Join … ?x a :Person                       347,303 subjects: looked up for the merge's rows instead
```

1. **Finding the star.** `SubjectMergeOptimizer` runs last, after `LeftDeepJoinOptimizer`. In each left-deep chain of plain joins it looks at the driver, the first argument join ordering chose. If that is a star pattern on `?x`, every star pattern on `?x` in the chain is a candidate. A star pattern is a plain `StatementPattern` in the default scope, with a variable subject, a constant IRI predicate and a constant IRI or literal object. The chain stops at filters, OPTIONALs and joins with a scope of their own.
2. **Merge or look up.** A candidate's length is its `po` counter. Reading a list costs its length in cells read in sequence; looking up the shortest list's subjects in it costs that many lookups. So a candidate is merged if it is at most `query.join.mergeratio` times the shortest: about what a lookup costs in sequential cells. The rest stay joins after the merge, looked up for the merge's rows only. Inner joins commute, so moving them doesn't change the answers.
3. **The ratio** is unset by default. `RyaSailFactory` then sets it to the store's `Capabilities.lookupCost()`: 35 on Accumulo and 20 on HBase, where a lookup is a server round trip; 8 on RocksDB, where it is a seek. Each was measured on the join benchmark ([section 20.4.1](#2041-merge-joins-o22)). 0 turns merges off; the endpoint's setting is `tripatha.join-merge-ratio`.
4. **The merge.** `SubjectMergeStep` opens one range per list (`StoreTripleSource.subjectsInOrder`: a `po` range with the object's type as a row suffix, read with the query's labels) and advances them together.
   - **Subjects only** (O24, [section 20.4.2](#2042-slices-and-subjects-only-o24)): `RyaStoreQueryEngine.subjects` gives each cell's subject as its UTF-8 bytes, cut from the row between the known `p 00 o 00` and the type suffix, without decoding the statement. Only matching subjects become values.
   - Subjects are compared as unsigned bytes, which is code point order and so the order of the rows. `String.compareTo` compares UTF-16 units, which puts characters above U+FFFF before U+E000 to U+FFFF.
   - A subject with `n1` statements in one list and `n2` in the other (the same triple in several graphs, or under several labels) gives `n1 × n2` rows, as the nested loop does.
   - Rows come out in subject order instead of the driver's (in chunks of each slice's order when the merge is sliced and no lookups follow, item 5). SPARQL fixes no order without `ORDER BY`, so a `LIMIT` without one may return other rows of the same answer.
   - When the subject is already bound, as on the right of an OPTIONAL evaluated per row, the step runs the patterns' plain nested loop.
5. **Slices** (O24, [section 20.4.2](#2042-slices-and-subjects-only-o24)): the lists can be read in slices of the subject space, each slice intersected on a thread of its own.
   - **The boundaries** are `spo`'s split points cut to their subjects (`RyaStoreDAO.subjectBoundaries`, kept a minute), through the SPI's `TableAdmin.splitRows`:
     - Accumulo: `listSplits`;
     - HBase: the region start keys;
     - RocksDB: the split points given to the table in this process, or else the first rows of the SST files on its fullest level.

     They are only a hint for balance: any boundaries give the same answers.
   - **A slice** reads every list as the range of its subjects in `[b_i, b_i+1)`: `p 00 o 00 b_i` up to `p 00 o 00 b_i+1`, excluded. A row is in a slice exactly when its subject is, since subjects hold no `00` or `01`.
   - **Threads:** the scans are all opened on the query thread, so the trace reports them under the merge's reason. Each slice is intersected on a daemon thread, and its matches come back in chunks, each in subject order, through a bounded queue.
   - **Order:** when lookups follow the merge (it is a join's or an OPTIONAL's left side, maybe under filters and `BIND`s), each slice has a queue of its own and the slices are emitted in subject order: the rows and their order are those of one slice, and the lookups read nearby rows. Otherwise every slice feeds one queue and the chunks come as they are ready. Emitted in order, a later slice gets only its queue's chunks (about 4,000 matches) ahead of the query thread, and nothing slow drains the first: at 100M triples 4 slices were 11 % faster than one, against 3 times at 10M ([section 20.4.2](#2042-slices-and-subjects-only-o24)). With lookups, they are the slow part, so in-order emission costs nothing there.
   - **Closing:** a slice's thread reads and closes its own scans (RocksDB's native scanners must not be closed while another thread reads them). A slice that hasn't started when the merge is closed (a `LIMIT`) is closed by the query thread instead, and running workers retain ownership of their scans. Closing cancels all `SliceQueue` instances before waiting up to five seconds in total for merge workers. Cancellation or worker failure wakes a blocked reader even before the first chunk. Workers check for cancellation while a queue is full. A failure propagates to the reader.
   - **The setting:** `query.join.mergeslices` caps the slices; 1 reads every list whole on the query thread.
6. **Above the merge,** `SubjectMergeJoin` binds the subject on every row (`getAssuredBindingNames`), so the attribute patterns form a `BatchedJoinStep` or an entity chain over it, as over any driver.
7. **A pattern on its own** (O7a, [section 20.4.3](#2043-a-large-pattern-on-its-own-read-as-a-merge-o7a)): a star pattern that no other list joins, such as `SELECT ?x { ?x a :C }`, its count without the entity index, or a class that drives a chain of lookups, is one subject-sorted list too. Read as a statement pattern, its cells are decoded into statements on the query thread, one after another. Read as a merge of one list, it gets items 4 and 5: subjects only, in slices on threads of their own, in order when lookups follow.
   - **When:** after the chains, `SubjectMergeOptimizer` wraps each star pattern evaluated once per query whose `po` counter is at least `query.join.mergesingle` (10,000; 0 never) in a `SubjectMergeJoin` of one list. Evaluated once means only unary operators (projection, filter, `BIND`, `DISTINCT`, `ORDER BY`, `LIMIT`, a group), unions and the left sides of joins, OPTIONALs and MINUS lie between the pattern and the root. On a right side it is evaluated per row, and inside `EXISTS` too.
   - **Not under a `LIMIT`** (plus its offset) shorter than the setting: one scan returns those rows sooner than slices are opened.
   - **Its rows** are the pattern's: a subject with `n` statements (graphs, labels) gives `n` rows. A pattern with a scope of its own (a `UNION`'s arm, a group) passes it on to the merge.
   - With the entity index READY, the list is read from its shards like a star's, and a count of it stays the store's (section 13.7).

8. **A whole predicate** (O7b, section 20.4.6). For `?s :p ?o` with distinct unbound variables, the same size, scope and evaluation rules apply. Object-prefix and triple-term range scans take precedence. Merge workers read through `SubjectMergeSource`, which provides ordered subjects and entity-index matches without exposing the connection or DAO. `PredicateSlicePattern` retains the ordinary pattern for fallback. `RyaStoreDAO.predicateBoundaries` selects internal `po` split rows. `PredicateSliceStep` uses `PredicateSliceSource` to call `RyaStoreQueryEngine.predicateSlice` for adjacent half-open intervals on the query thread, and workers decode the statements into a shared `SliceQueue`. Bound variables or no internal split means one ordinary lookup.

**Not merged:** without counters (the choice needs them), with a dataset or `query.limit`, under RDF4J's result-size or time tracking, and with the hashed row layout, whose `po` rows are not in subject order. Patterns built by inference or for an index, named-graph patterns and value conditions are left alone. A prefix or value range of `po` is sorted by value, so it can't be intersected as it streams.

**Measured** (10M triples, [section 20.4.1](#2041-merge-joins-o22)): on the Accumulo test cluster, `class-large` (three lists of 20k, 93k and 134k subjects) went from 1,446 ms and 41,284 lookups to 137 ms and 6 ranges, and `class-2` from 267 to 47 ms; on the HBase test cluster `class-large` went from 506 to 149 ms. Merging a whole class of 347k subjects into a star whose other lists are short is slower than looking it up (+20 %), which is what the ratio prevents. On RocksDB only stars of similar lengths gain (`class-large` −28 %), so its ratio is 8.

**Testing:** `SubjectMergeIT` runs a set of stars with merges off and forced, with and without a label, over data with duplicates in graphs and labels, values of other types with the same data, and subjects whose UTF-16 and UTF-8 orders differ. It checks through the trace that the lists are read in order, that the attributes above are still an entity chain, and that a long list is looked up instead. Patterns on their own (item 7) are compared the same way, on 1 and 8 slices, with the trace showing which became merges, and none on the right of a MINUS, under a shorter `LIMIT`, or with the setting at 0. Its `spo` is split at five subjects, among them ones whose UTF-16 and UTF-8 orders differ: sliced merges must give the rows of one slice, in the same order, and a `LIMIT` must close them early. `-Dtripatha.test.mergeRatio=1000000` forces merges in every IT, and `-Dtripatha.test.mergeSingle=1` makes every star pattern on its own a merge.

### 13.7 The entity index: stars shard by shard

A merge join (13.6) reads a star's lists from the client: at 10^12 they hold billions of subjects each, and all of them cross to one process. The entity index (O23, [section 20.4.4](#2044-the-entity-index-stars-intersected-by-the-store-o23)) keeps a second copy of those lists, sharded by subject, so that each shard can be intersected on its own, and in the servers.

**Layout** (`EntityIndex`, table `<prefix>entity`, optional: `index.entity`, endpoint `tripatha.entity-index`):

```
row         0003                                  shard: murmur3(subject) mod shards
family      urn:worksFor 01 urn:acme 01 02        the term: predicate 01 object, as po encodes it
qualifier   urn:alice 01 urn:g1 01                subject 01 graph 01 qualifier
visibility  the statement's label, timestamp the statement's
```

- **One posting per stored statement,** as in `spo`. The graph and the statement's qualifier are in the key, so the same triple in two graphs, or under two labels, is two postings, and a star counts it as the nested loop does.
- **Within a shard,** a term's postings are sorted by subject, and all of a subject's postings are in one shard. So the intersection of a star is the union of the shards' intersections.
- **`01` separates** the term's predicate from its object (no backend takes `00` in a family, and no predicate holds `01`), and the qualifier's parts. With the index on, a graph IRI or a statement qualifier holding U+0001 is refused.

**The shard count** is fixed when the index is built (`index.entity.shards`, part of its definition: changing it means a rebuild). A shard is one row, which neither Accumulo nor HBase splits between servers, so it must grow with the store: about one per 200 M triples of its expected size, 16 at least. The loader's `prepare` chooses it from `--triples` (`--entity-shards`) and splits the table at every shard. A reader that doesn't set it takes the count the index was built with.

**Its matches are answers.** The text and geo indexes give candidates that are checked against `spo` ([section 15.1](#151-filters-are-exact-indexes-only-narrow)); this one gives the subjects of the answer. So a posting must exist exactly when its statement does:
- `add` and the deletes write and remove postings with the statement's timestamp, as for the other indexes, and `rebuildAll` builds them from `spo`;
- `dropGraph` deletes them by the graph in their qualifier ([section 10.2](#102-dropping-graphs-dropgraph)), since their family is the term;
- enabling the index raises the store's version to `1.2.0`, so that older code refuses to write to it ([section 9.5](#95-opening-a-store));
- `IndexVerifier` checks it against `spo`, as it does the other indexes.

**In a merge join,** when the index is READY and `query.useindex` is on, `SubjectMergeStep` reads each pattern's list shard by shard from it instead of from `po`:
- the shards are cut into contiguous groups, one per thread (up to `query.join.mergeslices`);
- each thread opens a shard's scans, intersects them, closes them and moves to the next, reporting to the query's trace through `StoreTrace.join`;
- rows come in shard order, and in subject order within a shard: SPARQL fixes no order without `ORDER BY`.

**By the store** (`Store.intersect`: in each row, the subjects found under every family, as one cell each with its count). Each backend does it:
- **Accumulo, in its servers:** `EntityIntersectingIterator`, in the `tripatha.accumulo.iterators` jar on every tablet server, intersects a star's terms inside each shard row.
- **RocksDB, with native seeks:** `RocksIntersection` runs the same leapfrog over one RocksDB iterator per term, applying labels and the time range to each cell as `RocksScan` does.
- **HBase, in its region servers:** `IntersectionEndpoint`, a coprocessor endpoint in the `tripatha.hbase.coprocessor` jar, which the store attaches to the index tables it creates ([section 20.4.4](#2044-the-entity-index-stars-intersected-by-the-store-o23)).
  - **One call per shard row and page.** A page ends after a number of matches, cells read or milliseconds, always between two subjects, and says where the next one starts, so a 200M-posting shard never holds a call past `hbase.rpc.timeout`. Every cell the scanner examines counts, hidden ones included, which is why the endpoint applies the time range itself.
  - **Labels:** a scanner an endpoint opens skips the region's coprocessor hooks, and with them `VisibilityController`'s filter. So each of its scans goes through the region's `preScannerOpen`, on the call's own thread, and the caller's labels apply as on a client scan.
  - **Seeks inside a row** go through a filter whose hint is the target column (`SEEK_NEXT_USING_HINT`), one region scanner per term. After a seek a list reads one cell, doubling while it is read in order.
  - **The protocol** is a `.proto` compiled once with protoc 34.0, which matches HBase 3.0's shaded protobuf, and checked in (`generate-protos.sh`).
  - **When it can:** the store asks each table once, by calling the endpoint. A table created before it, or regions without the jar, answer no, and the stars are intersected on the client.

On Accumulo:
- **The leapfrog:** it seeks each term's list to the largest subject the lists are at, until they all agree, so a long list costs about as many seeks as the shortest has postings, not its length.
- **What comes back:** one key per match, `(shard, empty family, subject)`, with the product of the subject's postings per term as value. Labels are applied below user iterators, so only visible postings count. Resumed after a key, it resumes after that subject.
- **The query:** a batch scan over the shard rows with the iterator (priority 50, above Accumulo's TTL and regular-expression filters), traced as any scan.
- **Availability.** The [iterator JAR](../tripatha.accumulo.iterators/README.md) targets Java 17 and must be on every tablet server's classpath. The application still targets Java 25. `Store.canIntersect` uses Accumulo's `testClassLoad` and caches the result for each existing table. Reopen long-lived stores after installing the JAR so they check again. With server intersection enabled and available, the planner can combine eligible lists even when their lengths exceed the client merge ratio.

**In a merge join** (`RyaStoreQueryEngine.entityMatches`), when the index is READY, `query.useindex` and `query.entityindex.servers` are on and the store can intersect, each thread's group of shards is one `Store.intersect` call, under the query's trace. Otherwise the shards are intersected on the client as above: same answers, more data moved.
- **One queue:** the threads, one per group of shards (`query.join.mergeslices`), all feed one queue, since shards are hash partitions and their order doesn't matter.
- **Sorted runs:** when lookups follow the merge (it is the left side of a join or an OPTIONAL, maybe under filters and BINDs), its matches are sorted by subject in runs: a first run of 1,024, so a `LIMIT`'s first rows come early, then runs of up to 262,144. Lookups in hash order each read a block of their own; on the benchmark's Accumulo store that made a value star 2.6 times slower ([section 20.4.4](#2044-the-entity-index-stars-intersected-by-the-store-o23)).
- **Every constant pattern joins the intersection** when the store intersects: `SubjectMergeOptimizer` then merges each star pattern on the subject, whatever its length (the merge ratio of 13.6 is for reading whole lists on the client).

**Counts by the store.** `SELECT (COUNT(*) AS ?n) WHERE { ?x a :P ; :worksFor :Acme }` needs no match on the client, and nor does a class's size, `SELECT (COUNT(*) AS ?n) WHERE { ?x a :P }`.
- **Which:** a group with no `GROUP BY` over a whole star (`SubjectMergeJoin`) or over one star pattern, each element `COUNT(*)` or `COUNT(?x)` (the rows) or `COUNT(DISTINCT ?x)` or `COUNT(DISTINCT *)` (the subjects): the star binds only ?x, and on every row.
- **One pattern** is never a merge (a merge needs two), so the optimizer checks a merge's conditions itself, but for counters and the ratio, which only choose what to merge: no dataset, since the index holds every graph; no `query.limit`, which caps the pattern's rows and so its count; not the hashed row layout; no result-size or time tracking. Its matches are its postings: one list, which the store reads without intersecting anything.
- **How:** `SubjectMergeCountOptimizer`, after `SubjectMergeOptimizer` and only when the store intersects, wraps such a group in a `SubjectMergeCount`. `SubjectMergeCountStep` asks `Store.countIntersection` for each group of shards, on a thread each (`query.join.mergeslices`, as a merge reads them; one call for every shard ran on one thread, 3 times slower), adds the counts up, and builds the group's one row as RDF4J's `GroupIterator` does: the parent bindings, each count an `xsd:integer`, 0 for no match.
- **On Accumulo** the iterator's `count` option makes it return one cell per shard row, family `count`, valued `subjects,rows`; a scan resumed after it goes on at the next row. **On HBase** the endpoint's count mode returns the same, one cell per shard row and page. The client also sums per-subject cells, so servers with an older jar still give the right count. Elsewhere the default sums `Store.intersect`'s cells, which on RocksDB stay in the process anyway.
- **Otherwise** (the subject already bound, a filter or another aggregate in the group, a `GROUP BY`) RDF4J's own group runs over the merge.

The client intersection, the fallback where the servers can't, reads every posting of the star's terms, as the merge of 13.6 does: correct everywhere, not faster.

**Testing:** `EntityIndexIT` checks the postings against `spo` after adds, deletes, graph drops, a purge and a rebuild, the version raise and the shard count. `SubjectMergeIT` reads its stars from the index too, in the servers and on the client; the test Accumulo cluster's servers run with the test classpath, which holds the iterator. `EntityIntersectingIteratorTest` checks the iterator alone: counts, subjects that start others, one term and three, and resuming. `EntityIndexIT` compares `Store.intersect` and `Store.countIntersection` with an intersection of the raw postings, for two terms and for each alone, with and without a label, on each backend that intersects. `-Dtripatha.test.indexes=true` keeps the index in every IT, checked after each test by `verifyIndexes`.

### 13.8 Counted patterns: a match's number, not its statements

In `SELECT ?p WHERE { ?p a :Person ; :knows ?f }`, the variable `?f` is named nowhere else. The pattern `?p :knows ?f` doesn't choose any value the query returns: it only decides how many times each person's row comes back, once per statement. So its lookups don't need the statements. They need how many there are (O26, [section 20.2.7](#2027-counted-patterns-how-many-not-which-o26)). WatDiv's C3 has five such patterns out of six.

**Which patterns** (`CountedPatternOptimizer`, the last step of the pipeline, on the final joins). It marks a pattern when:
- it is a plain store pattern (not inferred, indexed or read as a range) on the right of a join or an OPTIONAL, alone or under filters, so its rows come from the left;
- its object is a variable no other part of the query names. Variables have names in more places than `Var` nodes, and all of them count: a projection (`SELECT *` lists every variable), an `ExtensionElem` (`BIND`), a group's names and its aggregates, a `VALUES` block, an order, a subquery, an outside binding;
- the query doesn't count distinct whole rows (`COUNT(DISTINCT *)` tells rows apart by every variable), describe resources or call a service, and has no dataset or `query.limit`.

Names are counted over the whole query, every scope included: a name used in a subquery keeps a pattern outside it from being counted, which is only ever conservative.

**The rows** (`CountedPattern`, a `StatementPattern` subclass, and `CountedPatternStep`):
- A row whose subject, predicate and graph (when the pattern has one) are bound and whose object isn't is counted: the step gets the number `n` and returns the same row `n` times. RDF4J's own step would return `n` rows that differ only in `?f`, which nothing reads. The row object can be shared, since RDF4J's steps copy a row before adding to it.
- Other rows are looked up by RDF4J's step as before: a graph to be bound by each statement (`GRAPH ?g`), the default graph alone (which the store can't narrow a count to), an object bound from outside.
- An OPTIONAL with a count of 0 keeps its row once, as `LeftJoinIterator` does for an empty right side.

**The batches.** `BatchedJoinStep` and `EntityPrefetchStep` build each row's lookups as before, and put a counted pattern's keys in the same batch as the others' (`StoreTripleSource.Batch` holds the statements of some keys and the counts of others). So the window's release rule of [section 13.4](#134-keeping-the-answers-identical) and the entity prefetch's fetching ahead cover counts unchanged.
- `BatchLookup.count` groups the keys by table, graph and how many parts they bind, so the ranges of one call can't overlap.
- A large group is counted in chunks on the lookup threads, as a disjoint group of statements is read.
- A count left out of the batch is asked of the store when its row comes.
- **Only a store that counts without reading counts apart** (`Store.countsWithoutReading`). On the others, a window's counted keys are read with its other keys, in the same scans, and their lists' sizes are the counts. A count of its own would be a second round trip for the same cells: on the join benchmark it made a chain of two counted links 91 % slower on Accumulo and 53 % on HBase. The rows are still repeated, not built per statement.

**The store counts** (`RyaQueryEngine.countBatch`, then `Store.countRanges`): the ranges and the spec a lookup would read, under its labels, graph, time range and row filters, with one number back per range. The ranges must not overlap.
- **The SPI's default** batch-scans them and counts each cell in the range holding its row (`RangeCounts`). Nothing is decoded into statements, which is most of a lookup's cost ([section 20.2.4](#2024-more-lookups-in-flight-o16)), but every cell still reaches the client.
- **RocksDB** counts with native iteration (`RocksCount`): it reads each key once, finds its graph and label from the key's end, and reads the value only when a time range needs the timestamp.
- **Accumulo counts in its tablet servers** (`RangeCountingIterator`, in the `tripatha.accumulo.iterators` jar): a batch scan of the ranges with the iterator above every other one, which returns one entry per range and tablet instead of its cells.
  - **The entry is the range's last key**, valued its count. When a batch fills, a tablet server resumes from just after the last key it returned, and that key closes the range, so nothing is counted twice. Emitted at the first key, the rest of the range would be.
  - **A range across tablets** gives one partial count per tablet. The client adds each count to the range holding its row (`RangeCounts.Locator`), which is why the ranges must not overlap: Accumulo's batch scanner would also merge overlapping ones.
  - **When it can:** the store asks once per table whether the servers load the class (`Store.countsWithoutReading`), as it does for the intersecting iterator; without the jar the client counts.
- **A window's count runs alongside its reads** (`BatchLookup.fetchAndCount`): on a lookup thread, under the query's trace, while the window's statements are read. One after the other, the count's extra round trip made a chain of two counted links 91 % slower on the Accumulo test cluster; at the same time it is within 1 %.
- **HBase counts in its region servers** (`RangeCountEndpoint`, in the coprocessor jar, which the store attaches to its statement tables).
  - **One call per region and page.** The client (`HBaseRangeCount`) groups the ranges by the region holding their start and asks the regions at once. Each counts its ranges with one region scanner: a `MultiRowRangeFilter` over them, the graphs as column prefixes, the time range, and the region's `preScannerOpen` for the caller's labels, as the intersection endpoint does.
  - **Region bounds:** each range is counted inside the region only, and the response gives the region's bounds. The client queues every part it didn't count for the next round: past the region's end, before its start (a stale location), or after the page. A split or a move costs a round, never a count.
  - **Pages** end between two rows once a number of rows or milliseconds is spent. A filter that sees every row the scan reads, hidden ones included, ends the scan, and the response says where to go on.
  - **When it can:** the store asks each table once by calling the count method, so a table created before it, or regions with an older jar, answer no, and the client counts.

**Measured** (WatDiv C3-01 in-process on RocksDB, [section 20.2.7](#2027-counted-patterns-how-many-not-which-o26)): reading every row went from 536 to 337 ms, and reading and writing TSV from 556 to 283 ms. The 444,070 rows were the same.

**Testing:**
- `CountedPatternIT` runs every query with counts on and off, with and without a label, and checks through the trace which ones counted. The data has a statement in two graphs and under two labels, subjects without a match, and statements outside a time-to-live.
- `CountedPatternOptimizerTest` covers the ways a query names a variable.
- `CountRangesIT` (`tripatha.test`) compares counts with scans on each backend.
- `-Dtripatha.test.countUnused=false` runs every sail test without counts.

---

## 14. Inference

Inference makes queries also return statements that follow from an **ontology** (RDFS/OWL statements such as `ex:Dog rdfs:subClassOf ex:Animal`), without storing them. Tripatha does it at **query time**: it rewrites the query tree so the extra matches are found by the same scans. It is off by default (`query.infer`, or `tripatha.inference` on the endpoint).

### 14.1 The InferenceEngine: the ontology in memory

`InferenceEngine` reads the ontology from the store when it starts, and again on a timer (every 5 minutes by default; `tripatha.inference-refresh` on the endpoint). It keeps:

| What | Built from |
|---|---|
| subclass graph (`ValueGraph`) | `rdfs:subClassOf`, `owl:equivalentClass` (both ways), `owl:unionOf` |
| subproperty graph | `rdfs:subPropertyOf`, `owl:equivalentProperty` (both ways) |
| property sets | members of `owl:SymmetricProperty`, `owl:TransitiveProperty`, `owl:ReflexiveProperty` |
| property maps | `owl:inverseOf`, `owl:propertyChainAxiom`, `rdfs:domain`, `rdfs:range` |
| class expressions | `owl:intersectionOf`, `owl:oneOf`, and restrictions with `owl:hasValue`, `owl:someValuesFrom`, `owl:allValuesFrom`, `owl:hasSelf` |

`OntologyRestrictions` keeps the restriction maps and class and property graphs of one generation together. The loader records `someValuesFrom` by restriction and expands the value class. For `allValuesFrom` it records the reverse direction and expands the restriction class. Lookups include subproperties and return separate result sets so a visitor can change them without changing the ontology.

Changes to the ontology are invisible until the next refresh. Tests call `refreshGraph()` explicitly. A scheduled refresh that fails is logged and retried on the next tick. `OntologyLoader` builds a separate ontology for each refresh. After every stage succeeds, `InferenceEngine` publishes that generation with a single volatile assignment. A query pins one generation for both planning and lazy evaluation. A failed refresh leaves the previous generation intact. Older generations stay live while queries use them.

Two kinds of reasoning still read the store at query time:
- **Transitive closures**, followed one hop at a time from the bound end.
- **`owl:sameAs` sets**, read when the query is rewritten.

### 14.2 The rewrite

`InferenceOptimizer` runs 15 tree visitors in a fixed order. Later visitors expand what earlier ones produced. Each one can be switched off with its own flag:

| # | Visitor | Flag (`infer.include.…`) | `?x rdf:type :C` or `?x :p ?y` also matches… |
|---|---|---|---|
| 1 | `DomainRangeVisitor` | `domainrange` | subjects of properties with `rdfs:domain :C`, objects of properties with `rdfs:range :C` |
| 2 | `SomeValuesFromVisitor` | `somevaluesfrom` | members of a `someValuesFrom` restriction, through its property and class |
| 3 | `AllValuesFromVisitor` | `allvaluesfrom` | values of a property whose subject is in an `allValuesFrom` restriction |
| 4 | `HasValueVisitor` | `hasvalue` | resources with the restriction's value, and the value for members of the restriction |
| 5 | `IntersectionOfVisitor` | `intersectionof` | resources of every class of an intersection that implies `:C` |
| 6 | `ReflexivePropertyVisitor` | `reflexiveprop` | `?x = ?y`, for a reflexive `:p` |
| 7 | `PropertyChainVisitor` | `propertychain` | the chain of properties `:p` is defined as |
| 8 | `TransitivePropertyVisitor` | `transprop` | the transitive closure of `:p` (becomes a `TransitivePropertySP`) |
| 9 | `SymmetricPropertyVisitor` | `symmprop` | `?y :p ?x`, for a symmetric `:p` |
| 10 | `InverseOfVisitor` | `inverseof` | `?y :q ?x`, for `:p owl:inverseOf :q` |
| 11 | `SubPropertyOfVisitor` | `subpropof` | `?x :sub ?y` for every subproperty `:sub` of `:p` |
| 12 | `SubClassOfVisitor` | `subclassof` | instances of every subclass of `:C` |
| 13 | `SameAsVisitor` | `sameas` | the same pattern with a constant subject or object replaced by each resource `owl:sameAs` it |
| 14 | `OneOfVisitor` | `oneof` | the enumerated members of `:C` (`owl:oneOf`) |
| 15 | `HasSelfVisitor` | `hasself` | `?x :p ?x` for a `hasSelf` restriction on `:p` |

Visitors only touch patterns whose predicate is a constant, except `SameAsVisitor`, which also expands patterns with a variable predicate. They skip the nodes inference itself created.

### 14.3 Example: `rdfs:subClassOf`

Ontology and data:

```turtle
ex:Dog rdfs:subClassOf ex:Animal .
ex:Cat rdfs:subClassOf ex:Animal .
ex:rex rdf:type ex:Dog .
```

Query: `SELECT ?x WHERE { ?x rdf:type ex:Animal }`.

Before the rewrite:

```
Projection (?x)
└── StatementPattern  ?x rdf:type ex:Animal
```

After `SubClassOfVisitor` (`?t` stands for a fresh variable with a random name):

```
Projection (?x)
└── InferJoin
    ├── FixedStatementPattern  ?t rdfs:subClassOf ex:Animal
    │      in-memory statements:  ex:Dog    rdfs:subClassOf ex:Animal
    │                             ex:Cat    rdfs:subClassOf ex:Animal
    │                             ex:Animal rdfs:subClassOf ex:Animal   (the class itself)
    └── DoNotExpandSP          ?x rdf:type ?t
```

- **`FixedStatementPattern`** never touches the store. `RyaEvaluationStrategy` matches it against its list, so `?t` becomes `ex:Dog`, `ex:Cat` and `ex:Animal` in turn. Its estimated cardinality is the length of the list, so join ordering runs it first.
- **`DoNotExpandSP`** is an ordinary lookup (`?x rdf:type ex:Dog`, on the `po` table) that later visitors must not expand again. It is a plain statement pattern on the right of a join, so the three lookups are fetched in one batched scan ([section 13](#13-batched-joins)).
- **`InferJoin` / `InferUnion`** are plain `Join` / `Union` nodes marked as produced by inference, which later visitors skip.

Result: `?x = ex:rex`.

### 14.4 Transitive properties

If `ex:partOf` is an `owl:TransitiveProperty`, `ex:wheel ex:partOf ?x` becomes a `TransitivePropertySP`. At evaluation time, `InferenceEngine.findTransitiveProperty` starts from the bound end and follows `ex:partOf` one hop at a time, one store lookup per hop. It returns a statement from the start to every node it reaches. If neither end is bound, the pattern is evaluated as a plain lookup, without the closure.

### 14.5 Caveats

- **RDF4J 6 `Var` nodes have one parent.** A visitor that reuses a variable in a new node must clone it (`AbstractInferVisitor.c(var)`). Tests run with `-ea`, so a violation fails an assertion.
- **Blank nodes** are IRIs to the engine ([section 6](#6-the-data-model)), which casts values to `IRI` throughout.
- **`getStatements` with inference** (the Repository API, with `includeInferred`) is evaluated as a one-pattern query through this same rewrite, but only across all graphs. A lookup restricted to graphs returns stored statements only.

---

## 15. Text and geo search

### 15.1 Filters are exact; indexes only narrow

Two kinds of filter can search literal values:
- **Text:** `text:matches(?literal, "query")` (`TextMatchesFunction`, registered through `META-INF/services`).
- **Geo:** RDF4J's GeoSPARQL functions (`geof:sfWithin`, `geof:distance`, …).

Both are always **evaluated exactly**, row by row, with or without an index.

Without an index, a filter has to check every candidate: `?doc rdfs:label ?label FILTER(text:matches(?label, "colosseo"))` reads every `rdfs:label` in the store. The optional **text** and **geo** indexes (`index.text`, `index.geo`) let the query start from the few statements that *could* pass the filter:

```mermaid
flowchart LR
    q["?doc rdfs:label ?label<br/>FILTER text:matches(?label, 'colosseo')"]
    q --> opt["IndexSearchOptimizer:<br/>the pattern becomes an IndexedStatementPattern,<br/>the FILTER stays"]
    opt --> idx["text table: rows starting with<br/>'colosseo' 00 rdfs:label 00"]
    idx --> cand["candidates: (predicate, subject,<br/>object hash, graph, qualifier)"]
    cand --> spo["resolve each candidate in spo,<br/>with the query's auths"]
    spo --> filt["FILTER text:matches<br/>checks the real literal"]
    filt --> res["results"]
```

The index can only cost time, never change results:
- **Every hit is resolved:** each index hit is read back from `spo` with the query's own configuration (authorizations, TTL).
- **The filter still runs:** it makes the exact check on what comes back.

So an index entry that is too broad, or left behind by a failure, costs a lookup and returns nothing.

### 15.2 Index key layout

Both index tables use the same key layout (`IndexKeys`):

```
row        term-or-cell 00 predicate 00 subject 00 objectHash
family     graph IRI (empty for the default graph), as in spo
qualifier  the spo qualifier (normally empty)
visibility the statement's label
timestamp  the statement's timestamp
value      empty
```

- **`term-or-cell`** is a word (text index) or a Google S2 Hilbert cell token (geo index).
- **`objectHash`** is the first 8 bytes of SHA-256 over the object's Tripatha encoding (value and type), as 16 hex digits. The literal itself is never copied into the index.
- **Why the subject is in the row:** no row grows without bound, so tablets can still split under a very common word.

Real examples, from the running code:

```
ex:rome rdfs:label "Colosseo di Roma"@it          (text index: one entry per distinct word)
  colosseo 00 http://www.w3.org/2000/01/rdf-schema#label 00 http://ex.org/rome 00 ab142638208bc3bb
  di       00 http://www.w3.org/2000/01/rdf-schema#label 00 http://ex.org/rome 00 ab142638208bc3bb
  roma     00 http://www.w3.org/2000/01/rdf-schema#label 00 http://ex.org/rome 00 ab142638208bc3bb

ex:colosseo geo:asWKT "POINT(12.4922 41.8902)"^^geo:wktLiteral      (geo index: one cell)
  sr2yk3bs1772 00 http://www.opengis.net/ont/geosparql#asWKT 00 http://ex.org/colosseo 00 <hash>
```

### 15.3 Text analysis

`TextAnalyzer` splits text into the words that the index, the query parser and `text:matches` all use, so a word is spelled the same way everywhere:
1. **Normalize:** Unicode decomposition, lower case, combining marks (accents) removed, a few letters folded (`ß`→`ss`, `æ`→`ae`, `ø`→`o`, …).
2. **Split:** a word is a run of letters and digits. Each Han ideograph or Hiragana character is a word on its own.
3. **Cut:** words longer than 64 code points (`MAX_TERM`) are cut.

`"Colosseo di Roma — Café Ærø"` → `colosseo`, `di`, `roma`, `cafe`, `aero`.

Only `xsd:string` and language-tagged literals are text. `index.text.predicates` can restrict the index to some predicates (empty means all).

### 15.4 Text queries and their candidates

`TextQuery` parses the query language: words, `"phrases"`, `prefix*`, `AND` (or a space), `OR`, `NOT` and parentheses, with `NOT` binding tighter than `AND`, and `AND` tighter than `OR`.

`TextCandidates` turns a query into what the index can look up: a boolean expression of words and word prefixes, matched by every text that satisfies the query (and maybe more):
- **Phrases** become the AND of their words.
- **`NOT` parts** are dropped. The filter applies them later.
- **No lookup possible:** a query with no word that every match must contain cannot use the index. That covers a pure `NOT`, an `OR` with such a branch, and a prefix shorter than 3 characters (`MIN_PREFIX`).

```
alice AND (bob OR caro*) AND NOT "old draft"
  → AllOf[ Word alice, AnyOf[ Word bob, Start caro ] ]
```

`IndexSearcher` evaluates the candidate expression lazily:
- **Word or prefix:** a range over its rows, restricted to the predicate and graphs when known. Reading at most 1000 entries (`PROBE_LIMIT`) tells whether it is *small*. Small ones are kept in memory.
- **A word past the probe** is sized by its posting count (O6, [section 20.3.8](#2038-text-planning-from-posting-counts-o6)), when the store's counts are complete; otherwise every large operand looks alike.
  - **The counts:** `<prefix>textcount` holds one counter per word, predicate and label, +1 per posting written and −1 per posting deleted, by every write path (writes, the bulk build, a rebuild).
  - **Complete:** they are, when the `ns` record `text.counts` holds the index's definition. A store created with the index has it; a redefinition drops it until a rebuild counts again.
  - **Drift:** a re-inserted statement counts twice, a graph drop doesn't adjust them, and a delete made while a rebuild's sort runs may leave one low. So they only order operands, never below the probe's limit. `query.textcounts=false` turns them off.
  - **Read rights:** an account that may not read `textcount` (Accumulo grants each table) still searches, and plans as without the counts.
- **AND:** the operand with the smallest estimate *drives*. When the driver and one or more other large `Word` operands have finite posting counts within `query.join.mergeratio` (from `Capabilities.lookupCost()`), they are intersected by a streaming sorted merge in `DocKey` key order with zero point probes (O43, [section 20.3.11](#20311-broad-text-and-geo-search-o43)). Any remaining operands are verified in chunks growing from 1000 (`VERIFY_CHUNK`) to 4000 (`MAX_VERIFY_CHUNK`), using an in-memory lookup when small or exact-key probes (parallelized across `query.join.lookupthreads`) when large. A large prefix lets everything through, since the filter checks it anyway.
  - For a broad query on a known predicate, O66a divides each posting list at the same subject boundaries from `spo`. Client workers intersect the lists within each slice and send matches to a shared queue. O66c can skip fetching the original literal when the index fully answers the filter and the query only needs the subject. Both input posting lists still travel to the JVM running the merge. With adaptive lookups enabled, `SparqlOperations` sets an explicit per-query slice count based on the configured limit, available processors and active queries. This overrides `IndexSearcher`'s automatic use of the larger of the slice count and lookup thread count. See the [transfer and placement measurements](#20311-broad-text-and-geo-search-o43).
- **OR:** the union of its operands, without repeats.
- **Resolve:** candidates are resolved in chunks growing 4× from 256 (`FIRST_RESOLVE_CHUNK`) to 16,384 (`MAX_RESOLVE_CHUNK`), sorted by `(subject, predicate)` for `spo` locality, split into contiguous slices across `query.join.lookupthreads`, and prefetched ahead of filter evaluation when `query.join.prefetchahead` is on (O43). Each slice reuses one `SHA-256` digest per thread and keeps only the `spo` cells whose graph, qualifier and object hash match a candidate.

### 15.5 Geo cells

Tripatha's geo index (`geo/2;s2`) uses **Google S2 spherical Hilbert-curve cells** encoded as prefix-closed ASCII tokens (`[0-5][0-3]*`): character 0 is the S2 cube face (`0..5`), and each extra character (`0..3`) is the Hilbert-curve child position at level `1..L`. Lexicographical byte order equals S2 Hilbert order, so **a cell's token is a prefix of every finer cell inside it** and adjacent cells along the Hilbert curve are contiguous on disk with no antimeridian or polar distortion.

`GeoCells` covers a shape with S2 cells (`S2RegionCoverer`):
- **A point** gets one cell at S2 level 20 (`MAX_LEVEL = 20`, 21 characters): ~0.88 cm edge length.
- **A circle** (`geof:distance`) uses an exact spherical `S2Cap`.
- **A line, rectangle, or polygon** gets up to 32 cells (`K_STORE`), padded by 10⁻⁹ degrees (`EPS`) before covering and pruning disjoint cells against JTS, so shapes that touch along a cell edge still share a cell.

At query time, `GeoRegion` turns a filter into scans:

```mermaid
flowchart TD
    f["FILTER geof:sfWithin(?wkt, region)<br/>or another relation that implies intersection"] --> cover["cover the region with up to 64 cells (K_QUERY)"]
    cover --> pre["prefix scan of each cover cell:<br/>geometries stored in it or in finer cells inside it"]
    cover --> anc["exact scan of each ancestor cell:<br/>large geometries stored at a coarser level that contains it"]
    pre --> merge["one BatchScanner over the merged ranges,<br/>candidates without repeats"]
    anc --> merge
    merge --> resolve["resolve in spo, then the exact geof: filter"]
```

For the polygon above used as a query region: 54 prefix cells, plus the exact rows of the 11 ancestor cells `s`, `sr`, `sr2`, `sr2y`, `sr2y7`, `sr2y7b`, `sr2y7c`, `sr2y7f`, `sr2y7g`, `sr2yk` and `sr2yk0`.

Which filters can use the geo index:
- **Relations that imply intersection:** `sfEquals`, `sfIntersects`, `sfTouches`, `sfCrosses`, `sfWithin`, `sfContains`, `sfOverlaps`, their `eh*` and `rcc8*` equivalents, and `geof:relate` with a DE-9IM pattern that requires interiors or boundaries to meet.
- **Distances:** `geof:distance(?g, point, unit) < d` (or `<=`, or the reverse comparison). The circle is covered with cells and only points are looked up, since `geof:distance` rejects other geometries.

WKT is parsed with RDF4J's `SpatialSupport`. WKT that doesn't parse is stored but not indexed, and never matches.

### 15.6 Index lifecycle

An index is only usable if it covers every statement. `IndexManager` records each index's state in the `ns` table (row `tripatha`, family `index`, qualifier `text`, `geo` or `entity`): `READY` or `BUILDING`, plus its **definition**. Qualifier `job` names a running rebuild job. The definition is a string that captures the indexing rules (`text/1;max=64;preds=…`, `geo/1;k=32;lvl=12;eps=1.0E-9`).

```mermaid
flowchart TD
    open["store opens (DAO init)"] --> en{"index enabled?"}
    en -- "no" --> ex1{"index table exists?"}
    ex1 -- "yes" --> refuse["refuse to start:<br/>writes would stop reaching it"]
    ex1 -- "no" --> skip["no index"]
    en -- "yes" --> ex2{"index table exists?"}
    ex2 -- "no" --> created{"store created<br/>just now?"}
    created -- "yes" --> ready["READY"]
    created -- "no" --> building["BUILDING"]
    ex2 -- "yes" --> rec{"stored definition"}
    rec -- "missing" --> building
    rec -- "same" --> keep["keep the stored state"]
    rec -- "different" --> rb{"index.rebuild set,<br/>or a rebuild job?"}
    rb -- "no" --> refuse2["refuse to start"]
    rb -- "yes" --> clear["clear the table"] --> building
    building --> rb2{"built how?"}
    rb2 -- "index.rebuild,<br/>no job running" --> rebuild["scan all of spo with the user's<br/>full authorizations, write entries"] --> ready
    rb2 -- "the loader's rebuild job" --> job["sort spo by range, import files,<br/>replay the deletes (18.6)"] --> ready
    rb2 -- "neither" --> warn["warn: queries won't use it,<br/>writes keep it up to date"]
```

- **Writes:** while an index is enabled, every add and delete maintains it, whatever its state. While it is BUILDING, each delete is also recorded first (`RebuildLog`), for a rebuild job to replay ([section 18.6](#186-rebuild)).
- **States seen by other processes:** a store re-reads the states every minute (`index.state.refresh`) on a daemon thread, while it is used: readers start using an index a job made READY, and a writer whose index another process redefined refuses to write.
- **Queries:** queries use only `READY` indexes.
- **Versioned rules:** changing the analysis rules means bumping `TextAnalyzer.VERSION` or `GeoCells.DEFINITION`, so existing indexes are detected as different and must be rebuilt.

### 15.7 The query side, step by step

1. **`TextQueryValidator`** (always on) rejects a malformed constant `text:matches` query with a `MalformedQueryException`, which the endpoint maps to `400`.
2. **`IndexSearchOptimizer`** runs only when:
   - `query.useindex` is not false;
   - `query.limit` is not set;
   - at least one index is `READY`.

   For each chain of filters, it collects the conjuncts that can use an index, per variable. Text wins over geo on the same variable. It then looks for the statement patterns every filtered row must have come through: through joins, unions, nested filters, the left side of OPTIONAL and MINUS, and BINDs that don't rebind the variable. It replaces a pattern with an `IndexedStatementPattern` when:
   - its object is the filtered variable, unbound;
   - its subject is a variable;
   - the variable appears nowhere else in it;
   - for text, the index covers its predicate.
3. **`QueryJoinOptimizer`** sees the indexed pattern at a thousandth of the plain pattern's estimate (`SELECTIVITY`), so it usually runs first.
4. **At evaluation**, `RyaEvaluationStrategy` runs the pattern with RDF4J's own statement-pattern step over an `IndexTripleSource`:
   - neither subject nor object is bound: `IndexSearcher` searches the index;
   - otherwise (the pattern sits on the right of a join): a plain store lookup, which is cheaper and goes through the batched-join cache.
   For `geof:sfWithin`, `sfContains`, `sfIntersects` and `sfDisjoint` with one constant `geo:wktLiteral`, `RyaEvaluationStrategy.prepare(FunctionCall)` wraps the constant shape in JTS `PreparedGeometry` once per query (`PreparedGeoFunction`, O43) so the exact filter does not re-parse the constant WKT or rebuild a JTS `RelateOp` graph per row.

The index is **not** used when:
- the query sets Tripatha's `query.limit` (SPARQL `LIMIT` is fine);
- an embedded query sets the binding `query.useindex` to `false`;
- the plan starts elsewhere and reaches the pattern with its subject already bound.

**Testing:** with `-Dtripatha.test.indexes=true` every IT maintains both indexes, and `RyaSailITBase` checks each test's index tables against `spo` with `IndexVerifier`.

---

## 16. Security: visibility labels and authorizations

Tripatha passes Accumulo's cell-level security through to RDF statements: each statement has a visibility label, and each read uses a set of authorizations.

```mermaid
flowchart LR
    user["Accumulo user's authorizations<br/>(granted by an admin)"] --> cfg["endpoint: tripatha.sparql.authorizations<br/>(must be a subset)"]
    cfg --> req["request: auths=A,B<br/>(must be a subset, else 403)"]
    req --> conn["connection configuration:<br/>setAuths"]
    conn --> scans["every scan: statements, counters,<br/>graph markers, index entries"]
```

**Writing:**
- **The label:** a statement's label is the connection's `conf.cv`. On the endpoint that is `tripatha.sparql.default-visibility`. An update may set its own with `visibility=` when `tripatha.sparql.allow-request-visibility` is on, and the expression is checked first.
- **Where it goes:** the label is written on everything derived from the statement: the three statement cells, its counters, its graph marker and its index entries.

**Reading:** every scan uses the connection's authorizations. Readers therefore:
- see only the statements they may see;
- count only those in the statistics;
- list only graphs that have visible data;
- get index candidates only from visible entries, and resolve them against visible cells.

**Per-connection configuration.** Each connection clones the store's configuration, and each query clones the connection's. Per-request auths and labels must be set on `RdfCloudTripleStoreConnection.getConf()`, never on the store's shared configuration, which would leak them to every other request.

**Exceptions:**
- **Namespaces and state records:** the `ns` table (namespaces, storage version, index state) is read with empty authorizations and written without labels.
- **Index rebuilds** read `spo` with *all* of the Accumulo user's authorizations. Statements under labels the user lacks are not indexed, so the user that rebuilds must hold every label in the store.

**No HTTP authentication.** The endpoint does not authenticate users. Run it behind a proxy that does, or add Spring Security.

---

## 17. The SPARQL endpoint

### 17.1 Startup

`RyaSparqlApplication` is a Spring Boot application. `RyaStoreConfiguration` builds three beans:

1. **`Store`**, for `tripatha.backend`:
   - **Accumulo:** an `AccumuloStore` on a client built from `tripatha.accumulo.client-properties` (an `accumulo-client.properties` file, read with `AccumuloClients.fromFile`; if the file uses password authentication without a stored password, it comes from `tripatha.accumulo.password`, i.e. the `TRIPATHA_ACCUMULO_PASSWORD` environment variable), or from `tripatha.accumulo.instance`, `zookeepers`, `user` and `password`;
   - **HBase:** an `HBaseStore` from `tripatha.hbase.*`. It refuses to start when the account can't read a label of `tripatha.sparql.authorizations` (their canaries; see BACKENDS-STUDY.md 4.2).
   - **RocksDB:** a `RocksStore` on the directory `tripatha.rocksdb.path`, which this process alone can open.
2. **`StoreRdfConfiguration`**, from `RyaProperties` (`tripatha.*` in `application.yaml` or on the command line):

   | Setting | Configuration call |
   |---|---|
   | `tripatha.table-prefix` | `setTablePrefix` |
   | `tripatha.inference` | `setInfer` |
   | `tripatha.stats` | `setUseStats` and `setMaintainStats` |
   | `tripatha.join-batch-size` | `setJoinBatchSize` |
   | `tripatha.text-index`, `tripatha.text-index-predicates`, `tripatha.geo-index`, `tripatha.rebuild-indexes` | `setTextIndex`, `setTextIndexPredicates`, `setGeoIndex`, `setRebuildIndexes` |
   | `tripatha.sparql.authorizations` | `setAuths` (the most any request may read with) |
   | `tripatha.sparql.default-visibility` | `setCv` (the label written on inserts) |
   | `tripatha.inference-refresh` | the inference engine's refresh period |
3. **`SailRepository`**, built by `RyaSailFactory.createSail` and initialized at startup. Initialization:
   - opens the DAO: tables, combiner, version, index states, and an optional index rebuild;
   - opens the statistics reader;
   - loads the ontology when inference is on.

   It shuts down with the application.

During binding, `RyaProperties` checks the selected backend's connection settings, positive thread, batch, slice and shard counts, finite nonnegative merge ratios and nonnegative single-pattern thresholds. Unset tuning options keep their backend defaults. Refresh periods must be positive whole milliseconds. Query limits take whole seconds from 0 to 2,147,483,647. The override ceiling is independent of the default.

The endpoint validates `tripatha.sparql.default-visibility` with the same expression parser used for update requests. An invalid expression stops startup before the store opens.

After opening the store, the factory checks the configured labels before handing the store to Spring. Failure closes the store and preserves the original error. Spring closes an accepted store and its client after the repository.

### 17.2 Handling a request

```mermaid
flowchart TD
    req["HTTP request to /sparql"] --> kind{"method and body"}
    kind -- "GET ?query=" --> q["query"]
    kind -- "POST form: query=" --> q
    kind -- "POST application/sparql-query" --> q
    kind -- "POST form: update=" --> u["update"]
    kind -- "POST application/sparql-update" --> u
    kind -- "GET ?update=" --> e400["400: updates need POST"]
    q --> sec["SparqlRequest validates query options and graph IRIs"]
    u --> secu["SparqlRequest validates update options and graph IRIs"]
    sec --> ds["SparqlOperations opens a connection and prepares the query"]
    secu --> dsu["SparqlOperations opens a connection and prepares the update"]
    ds --> form{"SparqlResults selects the writer"}
    form -- "SELECT" --> t["JSON (default), XML, CSV, TSV"]
    form -- "ASK" --> b["JSON (default), XML"]
    form -- "CONSTRUCT / DESCRIBE" --> g["Turtle (default), N-Triples, N-Quads,<br/>JSON-LD, RDF/XML, TriG"]
    t --> bn["BlankNodeOutput: bnode IRIs back to blank nodes"]
    g --> bn
    dsu --> exec["execute, then 204 No Content"]
```

`SparqlController` maps HTTP operations and scopes tracing. `SparqlRequest` captures validated immutable options before acquiring a connection. Graph parameters can repeat. The scalar `auths`, `visibility`, `timeout` and `trace` options accept one value each. `SparqlOperations` applies the options to each new connection and operation. It closes the connection after writing the last result or on failure.

- **Tracing:** `trace=<id>` streams the request's storage operations to `/sparql/trace/<id>` ([section 17.5](#175-tracing-a-query)).
- **Formats:** `ContentNegotiation` finds the most specific applicable `Accept` range for each representation, including exclusions with `q=0`. It then compares quality, client order and server order. Wildcards select primary media types. Explicitly requested aliases are emitted under their own media type. The first format of each list is the default. If nothing supported is acceptable, the answer is `406`.
- **Time limit:** every query and update gets RDF4J's maximum execution time:
  - by default `tripatha.sparql.query-timeout` (120 s);
  - or the request's `timeout=` parameter, in whole seconds, up to `tripatha.sparql.max-query-timeout` (30 min by default; `0s` for no limit). The query page sends it from its **Timeout** field.
- **RDF 1.2 output:** `BlankNodeOutput` restores blank nodes inside triple terms too. `DirectionJsonWriter` writes a literal's direction in SPARQL JSON as `"its:dir": "rtl"`, where RDF4J 6.1 writes `"--rtl"`.
- **Unchanged results.** `BlankNodeOutput` passes the original binding set or graph statement to the writer when no stored blank-node IRI needs conversion. On the first replacement it copies the row and applies all conversions to that copy, including those inside triple terms.
- **Errors.** HTTP responses and trace status use the same `SparqlFailure` classification, including wrapped timeouts. Before the response is committed, `SparqlExceptionHandler` discards unfinished output and writes a plain-text error. After commitment it logs the failure and leaves the partial stream untouched.

  | Status | Cause |
  |---|---|
  | `400` | missing request body, malformed query, or a bad parameter (including a `timeout=` that isn't a positive whole number) |
  | `403` | `auths=` beyond the configured auths, `visibility=` while it is disabled, or `timeout=` above the maximum |
  | `405` | unsupported method, with the `Allow` header |
  | `406` | no acceptable result format |
  | `409` | trace id already in use |
  | `415` | unsupported request media type, with the supported types in `Accept` |
  | `503` | timeout |
  | `500` | anything else |

### 17.3 The query page

`src/main/resources/static/index.html` and `ui/` hold the browser page:
- **`tripatha-ui.js`** sets up YASGUI on `/sparql`, with header fields the browser remembers: **Authorizations** (sent as `auths=`), **Timeout** (sent as `timeout=`) and the **Trace** switch.
- **`tripatha-trace.js`** is the resizable trace panel on the right ([section 17.5](#175-tracing-a-query)).
- **`tripatha-sparql12.js`** adds RDF 1.2 to YASGUI 4, which knows SPARQL 1.1 only, by replacing a few of its methods at load time (YASGUI's files are not changed):
  - `Yasqe.checkSyntax`: a small tokenizer of our own looks for SPARQL 1.2 syntax. A query that has some loses YASGUI's error marker, is highlighted by that tokenizer (a CodeMirror overlay), and gets its query-or-update kind from it. Other queries are left to YASGUI.
  - YASR's response parser: triple terms in SPARQL JSON are turned into bindings the table can hold, and N-Triples is read by our own N-Triples 1.2 reader. `tripatha-ui.js` asks for graph results in Turtle, and in N-Triples when the query uses SPARQL 1.2 syntax. When a Turtle result holds RDF 1.2 values (RDF4J starts it with `@version "1.2"`, and only then), it remembers the query and runs it once more in N-Triples.
  - The table plugin's cell renderer: triple terms as `<<( s p o )>>`, and the direction of directional literals.
- **`tripatha-map.js`** draws `geo:wktLiteral` results on a map.
- **`tripatha-graph.js`** adds a zero-dependency interactive SVG **Graph** YASR plugin supporting the full RDF 1.2 data model (IRIs, blank nodes, typed/language/directional literals with native BiDi, nested triple terms `<<( s p o )>>` with asserted vs. quoted-only indicators and constituent links, `rdf:reifies` reifiers, and `{| ... |}` annotations reconstructed from `CONSTRUCT`/`DESCRIBE`, triple-shaped `SELECT`, or BGP-aware general `SELECT` queries). Right-clicking any node or edge runs live SPARQL 1.2 exploration queries against `/sparql` (respecting `auths`, `timeout`, and `X-API-Key`, including blank-node reifier expansion via `urn:tripatha/bnode/2012/07#`), with Force / Radial / Hierarchical layouts, live search, inspector drawer, undo/reset, and SVG / PNG / N-Triples 1.2 export.
- **`wkt.js`** turns WKT into GeoJSON.

The third-party files (YASGUI, the map library, …) are not in the repository. At build time, `maven-antrun-plugin` downloads pinned npm tarballs into `~/.m2/repository/.cache/tripatha-ui`, checks their SHA-512, and unpacks them into `static/vendor`. `SparqlUiIT` checks that every asset is served.

### 17.4 Running it

- **`tripatha.sparql/configure.sh`** (bash 3.2 compatible) asks for the settings and writes a launch script that passes them as `--tripatha.*` arguments. Only the password travels in the environment (`TRIPATHA_ACCUMULO_PASSWORD`), and the script never stores it.
- **`DevServer`** (test sources) runs the endpoint on a throwaway MiniAccumuloCluster.
- **The native executable** (`tripatha.standalone`, `-Pnative`): the endpoint with the RocksDB backend only, compiled ahead of time by GraalVM's native-image into `target/tripatha`.
  - **Its heap:** run it with `-Xms` as well as `-Xmx`. Native-image's Serial collector sizes its young generation from the minimum heap, so without `-Xms` it stays at about 100 MB, and a large query collects every few tens of milliseconds: 38 % of WatDiv C3's time ([section 20.5.3](#2053-the-native-executables-heap)). The image has no fixed minimum, so small containers still start.
  - **The profile-guided build** (`build-optimized.sh`, Oracle GraalVM only): an instrumented build answers the join benchmark's queries over a 1M-triple store of its own, never WatDiv, and a second build optimizes for the code that ran hot ([section 20.5.4](#2054-the-profile-guided-build)). GraalVM Community, used by CI and the Docker image, has no such build.

### 17.5 Tracing a query

A trace answers *what does this query do in the store?* while it runs. It covers the plan RDF4J builds, every scan with its ranges, columns, iterators, entries and time, every flush of writes, and the reason Tripatha had for each.

**Recording (`tripatha.store`, package `trace`).**
- **Every backend reports the same way.** A store opens each read through `TracedScans.open(...)`, which reports the table, the ranges, the columns, the server-side filters and the labels, then counts the cells returned and the time spent in `hasNext()` and `next()`. A visible-cell delete is reported with `TracedScans.started(...)`. Writers call `trace.wrote(...)` for each row mutation and `trace.flushed(...)` when the writes are sent.
  - **What stays particular to a backend** is the name of the operation and the list of filters. Accumulo reports `Scanner`, `BatchScanner` and `BatchDeleter`, and lists the scan iterators it attaches, each with its priority, name, class and options (`AccumuloStore.describe`): `8 riq`, `9 fi`, `11 ri`, and any iterator a caller added. HBase reports `Get`, `Scan` and `BatchScan` with its filters, RocksDB `Scan` and `BatchScan` with the checks its scanner makes.
  - Without a trace, a read costs one thread-local lookup.
- **Reasons come from the call sites.** Code that is about to scan opens `StoreTrace.reason(() -> "…")` around creating the scanner. Reasons nest, so a scan can read `batched join: 5 right-hand lookups fetched together › batched lookup of 5 patterns on SPO`. Reasons are recorded by: the query engine (lookups, batched lookups), the statistics reader, graph sizes, the index searcher, the DAO (deletes, graph drops, graph list, size, namespaces), the batched join, inference (transitive closures, `owl:sameAs`), and query planning.
- **Plans.** `RdfCloudTripleStoreConnection.evaluateInternal` reports the tree as parsed and as optimized. When traced, it prepares the optimized tree exactly as `evaluate` would and then reports it, so the plan shows which joins became `RyaBatchedJoin`. Tracing doesn't turn on RDF4J's own result-size or time tracking, which would turn batched joins off.
- **Planner decisions** appear as ordinary `note` events. The `estimate` notes show the pattern, its estimate and the source. The `range` notes explain counting and histogram choices. The `merge` notes show eligibility, the shortest list and the cutoff when a ratio applies. The `join` notes explain batching, entity prefetch or fallback to RDF4J. Some joins under a group are prepared lazily and their notes follow the optimized tree. These notes reuse planning data without reading more counters or executing alternatives. A separate limit of 100 planner notes per trace produces one omission notice when exceeded. The scan budget is independent.
- **Progress of long scans.** A scan's counters live in its iterator: entries, time inside Accumulo calls, the call in progress (if any) and the last key read. A daemon thread (`tripatha-trace-progress`) asks every running trace once a second for a `progress` event. The event lists each scan that has run for at least a second: its entries so far, the time spent, how long the current call has been waiting for the tablet servers, and the last row it read. A long scan therefore shows where it is in the table instead of looking stuck. Progress is only read, never written, by that thread.
- **One trace per thread.** A trace lives in a `ThreadLocal` from `StoreTrace.start(listener)` until its `Scope` is closed, which reports the `summary`. Scans capture their trace when they are created, so closing one from another thread still reports to the right trace.
- **Caps.** Up to 1,000 scans and flushes are reported one by one, with at most 10 ranges each. Past that, only the totals grow, and the summary says how many were left out.

**Streaming (`tripatha.sparql`).**

```mermaid
sequenceDiagram
    participant B as Browser (Trace on)
    participant T as TraceController
    participant H as TraceHub / TraceChannel
    participant S as SparqlController
    participant R as Sail and DAO (wrapped client)
    B->>T: GET /sparql/trace/ID (EventSource)
    T->>H: subscribe(ID, SseEmitter)
    B->>S: query or update with trace=ID
    S->>H: forRequest(ID): 409 if already used
    S->>R: StoreTrace.start(channel) and run the request
    R-->>H: note, plan, scan, progress, scan-end, flush events
    H-->>B: the same events, as Server-Sent Events
    S->>H: summary, then end (ok, error or timeout)
    H-->>B: end, then the stream closes
```

- **Pairing:** the page chooses a random id and opens the stream before sending the request. `TraceHub` pairs the two, whichever arrives first. A late subscriber receives up to 5,000 buffered events plus a reserved final `end` event carrying the status and the number of dropped events.
- **Expiry:** a channel whose other half never shows up is dropped after 2 minutes.
- **Delivery.** A virtual thread per attached stream sends events in order outside the channel lock. Query threads enqueue at most 5,000 pending data events. A slow reader can lose data events, counted in `end`, while the query continues. Disconnect and shutdown wake waiting readers.
- **Clean-up:** the request always closes the trace in a `finally`, so a pooled server thread is never left traced. Otherwise it could report another user's next request.
- **Live cancellation:** `POST /sparql/cancel/{id}` cancels an in-flight traced query by closing its `SailRepositoryConnection` and interrupting its execution thread (`202 Accepted` if active, `404 Not Found` if not found or already finished, `400 Bad Request` on malformed id, `403 Forbidden` when tracing is disabled). The trace stream ends with `status: "cancelled"`.
- **Turning it off:** `tripatha.sparql.allow-trace=false` refuses both sides with `403`.

**The panel (`ui/tripatha-trace.js`)** is an `aside` to the right of the editor and results, as tall as the window, with its own scroll.
- **Contents:** the notes (the query and its authorizations), the two plans, one card per scan or flush, and a per-table summary.
- **While the query runs:** the header shows a running clock and a **Cancel** button (`POST /sparql/cancel/{id}`), and each running scan's card shows its entries so far, the row it has reached, and any wait for the tablet servers.
- **Resizing:** the divider before it resizes it by dragging or with the arrow keys.
- **Folding:** the **⟩** button folds it into a vertical tab, which blinks while the selected tab's traced query runs.
- **One trace per query tab:** the panel shows the selected tab's trace and switches with the tab. A tab keeps its stream open until `end` arrives, its next query starts, or it closes, so a query in a tab that isn't selected keeps being traced. A query run with Trace off clears its tab's trace.
- **Memory and narrow screens:** the width and the folded state are kept in `localStorage`. Below 900 pixels the panel goes under the results. It writes everything as text, and shows the separator bytes as small badges.

### 17.6 Prometheus metrics (`/metrics`)

`GET /metrics` (`MetricsController` + `MetricsCollector`) exposes Prometheus 0.0.4 text format (`text/plain; version=0.0.4; charset=utf-8`) with zero external dependencies so it works identically in the GraalVM native standalone binary:

- `tripatha_backend_info{backend="..."}`: configured storage backend (`accumulo`, `hbase`, `rocksdb`).
- `tripatha_active_queries`: currently executing SPARQL queries.
- `tripatha_queries_total{status="ok|error|timeout|cancelled"}` and `tripatha_updates_total{status="ok|error|timeout|cancelled"}`: monotonic request counters across all traced and untraced requests.
- `tripatha_query_duration_seconds` (`_bucket`, `_sum`, `_count`): 11-bucket latency histogram (`1 ms` to `30 s`, plus `+Inf`).
- `tripatha_jvm_memory_used_bytes`, `tripatha_jvm_memory_max_bytes`, `tripatha_process_uptime_seconds`: heap and uptime gauges.

### 17.7 Streaming bulk RDF ingest (`POST /sparql/data`)

`POST /sparql/data` (`DataIngestController` + `SparqlOperations.ingest`) streams RDF payloads directly into `RyaDAO.add(Iterator<RyaStatement>)` in 50,000-statement batches (reusing `CounterBatch` O35) with bounded heap and no SPARQL `INSERT DATA` AST overhead:

- **Formats:** `application/n-triples`, `application/n-quads`, `text/turtle`, `application/trig`, `application/rdf+xml`, and `application/ld+json` (`415` on unsupported media types, `400` on parse errors).
- **Compression:** optional `Content-Encoding: gzip` streams through `GZIPInputStream` directly from the HTTP body.
- **Options:** `graph=<iri>` (default target graph for triple formats or default-graph quads), `base=<iri>` (defaults to `http://tripatha.org/ingest/`), and `visibility=<expr>` (validated with `VisibilityExpression.parse`, `403` when `tripatha.sparql.allow-request-visibility` is false).
- **Response:** `200 OK` JSON `{"statements": N, "elapsedMs": M}`. On the RocksDB PGO native binary, streaming `2,909,377` gzipped N-Triples (`lubm-50/data.nt.gz`) completed in **`24.1 s` (`120.8k statements/s`)** writing all three statement tables (`spo`, `po`, `osp`), `eval` counters, and datatype markers online.

### 17.8 W3C Graph Store Protocol (`/sparql/graph-store`) and UI upload

`GraphStoreController` implements the W3C SPARQL 1.1 Graph Store HTTP Protocol over `/sparql/graph-store` with mutually exclusive `?default` or `?graph=<iri>` indirect graph identification (`400` if neither or both):

- **`GET` / `HEAD`**: negotiates Turtle, N-Triples, N-Quads, JSON-LD, RDF/XML, or TriG (`406` otherwise), honours `auths=`, maps blank nodes via `BlankNodeOutput`, and returns `404` when a named graph has no visible statements (`200` for `?default`).
- **`POST` / `PUT`**: streams plain or `Content-Encoding: gzip` RDF payloads through `SparqlOperations.ingest` (forcing the target graph; `PUT` clears the target graph first) with optional `visibility=` and `base=`, returning `200 OK` JSON `{"statements": N, "elapsedMs": M}`.
- **`DELETE`**: clears the target graph under the request's authorizations (`204 No Content`, or `404` if a named graph has no visible statements).
- **YASGUI upload dialog:** the query page header (`index.html`, `ui/tripatha-ui.js`) adds a **Load RDF** dialog with file-extension format/gzip detection and Append (`POST /sparql/data`) or Replace (`PUT /sparql/graph-store`) modes.
- **Production deployment kit:** `deploy/helm/tripatha/` provides a Kubernetes Helm chart (RocksDB `StatefulSet` + PVC, or stateless Accumulo/HBase replicas, with optional Prometheus `ServiceMonitor`, published to `oci://ghcr.io/dgreco/tripatha/charts/tripatha` on release tags), and `deploy/monitoring/` provides a ready-to-run Docker Compose stack with Prometheus and a pre-provisioned Grafana dashboard.

### 17.9 SHACL validation, production hardening, and online RocksDB hot-backup

- **SHACL validation (`POST /sparql/validate`, `ShaclValidationController`):** accepts a SHACL shapes graph (Turtle, N-Triples, N-Quads, TriG, RDF/XML, or JSON-LD; plain or `gzip`) and validates visible store statements (all graphs by default, or scoped with `?default` / `?graph=<iri>`, honouring `auths=`) in an isolated in-memory RDF4J `ShaclSail`, returning the W3C `sh:ValidationReport` in the negotiated RDF format with header `X-SHACL-Conforms: true|false` (capped at 1M statements per request).
- **Endpoint production hardening (`EndpointSecurityConfig`, `RyaProperties.Sparql`):**
  - `tripatha.sparql.read-only=true`: rejects SPARQL updates, `/sparql/data`, and `/sparql/graph-store` writes/deletes with `403 Forbidden`.
  - `tripatha.sparql.api-key=<secret>`: enforces constant-time `Authorization: Bearer <key>` or `X-API-Key: <key>` checks on `/sparql/**` and `/admin/**` (`401 Unauthorized` otherwise), leaving static UI assets and `/metrics` open for Prometheus scraping.
  - `tripatha.sparql.cors-allowed-origins=...`: enables CORS for `/sparql/**` and `/metrics` (exposing `X-SHACL-Conforms`).
- **Online hot-backup (`POST /admin/backup`, `AdminBackupController`, `Store.checkpoint`):** disabled by default until `tripatha.sparql.backup-dir` is configured (`403` when unset). Validates safe snapshot names (`[A-Za-z0-9._-]{1,64}`, no `..`), flushes pending writes, and creates a zero-downtime hard-linked RocksDB `Checkpoint` (`43 ms` on the native binary; returns `501` on distributed backends without local snapshots).

### 17.10 Service Description, OpenAPI 3.1, query guardrails, Helm backup CronJob, and YASGUI SHACL/API-key UI

- **W3C SPARQL 1.1 Service Description (`ServiceDescriptionController`):** `GET /sparql` without `query=` when `Accept` explicitly prefers an RDF media type (and `GET /sparql/service-description` unconditionally) emits an `sd:Service` graph describing the endpoint URL, supported SPARQL 1.1/1.2 languages, result/RDF formats, live named graphs (`SparqlOperations.namedGraphs`), and enabled Tripatha extensions (`text:matches`, `geof:*`, `stats:approx*`). Bare `GET /sparql` without an RDF `Accept` still returns `400 Bad Request`.
- **OpenAPI 3.1 specification:** served statically at `GET /openapi.yaml` (`tripatha.sparql/src/main/resources/static/openapi.yaml`, included in GraalVM reachability metadata) covering `/sparql`, `/sparql/data`, `/sparql/graph-store`, `/sparql/validate`, `/sparql/service-description`, `/sparql/trace/{id}`, `/sparql/cancel/{id}`, `/admin/backup`, and `/metrics`.
- **Production query guardrails (`RyaProperties.Sparql`, `SparqlOperations`, `SparqlController`):**
  - `tripatha.sparql.max-concurrent-queries` (default `0`, unlimited): enforces a non-blocking `Semaphore` around query execution, immediately returning `503 Service Unavailable` when saturated.
  - `tripatha.sparql.slow-query-threshold` (default `0`, disabled): logs a structured `WARN` with query kind, elapsed milliseconds, status, and a truncated query preview whenever a request meets or exceeds the threshold.
- **Helm backup CronJob & API-key Secret (`deploy/helm/tripatha/`):** optional `backup.cronjob` renders a Kubernetes `CronJob` (`templates/backup-cronjob.yaml`) invoking `POST /admin/backup?name=scheduled-<timestamp>` against the headless service; `security.existingApiKeySecret` wires `TRIPATHA_SPARQL_API_KEY` into both the `StatefulSet` and `CronJob` without storing keys in Helm values.
- **YASGUI UI (`static/index.html`, `ui/tripatha-ui.js`, `ui/tripatha-ui.css`):** adds a **Validate SHACL** dialog calling `POST /sparql/validate` (displaying `Conforms: true|false` and the Turtle report), a session-scoped (`sessionStorage`) **API Key** input that attaches `X-API-Key` to YASGUI queries, Load RDF uploads, and SHACL validation calls, and an **API** link to `/openapi.yaml`.

### 17.11 Query plan explain, backup lifecycle, Kubernetes health probes, and HTTP compression

- **Query plan explain (`GET` / `POST /sparql/explain`, `ExplainController`, `RdfCloudTripleStoreConnection.explain`):** runs Tripatha's full optimizer pipeline and precompiler (annotating cardinality estimates and join algorithms such as `RyaBatchedJoin`, `RyaEntityPrefetch`, `SubjectMergeJoin`, and `CountedPattern`) without scanning any statement tables, returning `text/plain` or `application/json`. Exposed in YASGUI via the **Explain** toolbar button and modal dialog (with copy-to-clipboard).
- **Backup listing & retention (`GET /admin/backups`, `tripatha.sparql.backup-retain`, `AdminBackupController`):** lists existing checkpoint subdirectories (newest-first, with creation timestamp and total byte size) and optionally prunes the oldest checkpoints beyond `backup-retain` after each `POST /admin/backup` (returning `"pruned": K`), wired with default `backupRetain: 7` in `deploy/helm/tripatha/`.
- **Kubernetes health/readiness probes (`GET /health`, `GET /ready`, `HealthController`):** return instant JSON (`status`, `backend`, `tablePrefix`, `activeQueries`, `readOnly`, enabled `indexes`) without store scans or API-key auth, wired into the Helm `StatefulSet` probes so API-key-protected deployments pass probes reliably.
- **HTTP response compression (`application.yaml`):** enables Tomcat `gzip` compression for SPARQL JSON/XML/TSV/CSV and RDF responses ≥ 2 KB.

### 17.12 Write-invalidating SPARQL query result cache & guardrail/backup observability

- **Opt-in SPARQL query result cache (`QueryResultCache`, `tripatha.sparql.result-cache-mb`, default `0` = disabled):** bounded LRU cache keyed by `(query, Accept, authorizations, defaultGraphs, namedGraphs)` that tee-streams responses up to `min(maxBytes/4, 4 MiB)` without delaying streaming (`X-Tripatha-Cache: HIT|MISS`). Automatically bypasses traced requests, federated `SERVICE` queries, and non-deterministic functions (`NOW()`, `RAND()`, `UUID()`, `STRUUID()`, `BNODE(`). Every mutation (`update`, `ingest`, `dropGraph`, `replaceGraph`) advances an atomic generation counter and clears the cache so concurrent queries cannot repopulate stale data.
- **Prometheus guardrail, cache & backup metrics (`MetricsCollector`, `deploy/monitoring/grafana/dashboards/tripatha.json`):** exposes `tripatha_queries_rejected_total`, `tripatha_slow_queries_total`, `tripatha_backups_total{status="ok|error"}`, and `tripatha_result_cache_requests_total{outcome="hit|miss"}` with matching panels in the bundled Grafana dashboard.

### 17.13 SPARQL 1.1 Federated Query (`SERVICE` / `SERVICE SILENT`), interactive `/docs`, and YASGUI cache/backup UI

- **SSRF-hardened `SERVICE` federation (`SafeFederatedServiceResolver`, `RdfCloudTripleStore` implementing `FederatedServiceResolverClient`):** disabled by default (`tripatha.sparql.allow-federation=false`). When enabled, uses JDK `HttpClient` (`Redirect.NEVER`) and RDF4J's JSON result parsers (zero extra runtime dependencies, GraalVM native friendly) with batched `VALUES` bound joins (50 rows/batch). Rejects non-`http(s)` schemes and blocks loopback, link-local (`169.254.169.254`, `fe80::/10`), RFC-1918 private, CGNAT, ULA, and multicast addresses unless explicitly permitted in `tripatha.sparql.federation-allowed-hosts` (exact or `*.suffix`). `SERVICE SILENT` preserves outer bindings on blocked or failing remote endpoints; Service Description advertises `sd:BasicFederatedQuery` when enabled.
- **Self-hosted interactive API reference (`GET /docs` → `static/docs.html`):** zero-external-CDN OpenAPI 3.1 explorer parsing `/openapi.yaml` live with endpoint search, method badges, session `X-API-Key` support, and interactive `GET`/`HEAD` "Try it" execution (registered in `reachability-metadata.json`).
- **YASGUI cache badge & Backups dialog (`static/index.html`, `ui/tripatha-ui.js`):** surfaces live `X-Tripatha-Cache: HIT|MISS` pills on query responses and adds a **Backups** modal calling `GET /admin/backups` and `POST /admin/backup`.

### 17.14 Multi-tenant API keys, on-demand compaction (`POST /admin/compact`), and structured JSON audit logging

- **Named multi-tenant API keys (`RyaProperties.ApiKey`, `ApiKeyPrincipal`, `EndpointSecurityConfig`):** configured under `tripatha.sparql.api-keys.<name>.*` (`secret`, `authorizations`, `default-visibility`, `read-only`, `allow-request-visibility`, `allow-admin`). Startup validation (`RyaProperties.Sparql` / `ApiKey` compact constructors) rejects blank secrets, invalid visibility expressions, and any tenant authorization outside the top-level `tripatha.sparql.authorizations` ceiling before opening the store. `EndpointSecurityConfig` scans all configured keys in constant time (`MessageDigest.isEqual`, no early short-circuit) across `Authorization: Bearer` and `X-API-Key`, attaches `ApiKeyPrincipal` as a request attribute, and rejects `/admin/**` with HTTP 403 unless `allowAdmin == true` (default `false`). Every controller narrows base settings via `ApiKeyPrincipal.effectiveSettings(request, settings)` (never relaxing global `read-only=true` and stripping `apiKeys` from the per-request narrowed record):
  - **Reads & `?auths=` narrowing:** requests inherit the tenant's `authorizations` list and may only narrow it; requesting an unheld label returns 403 before acquiring a Sail connection.
  - **Automatic write visibility stamping:** `SparqlRequest.parse(...)` (SPARQL Update) and `DataIngestController.parseVisibility(...)` (`/sparql/data` and `/sparql/graph-store` `POST`/`PUT`) fall back to the tenant's `default-visibility` whenever `?visibility=` is omitted, stamping every written statement across `spo`, `po`, `osp`, `text`, `geo`, and `entity`.
  - **Cache & Service Description isolation:** `QueryResultCache.CacheKey` includes the canonical effective `authorizations` list, preventing cross-tenant cache bleed on identical SPARQL queries; `ServiceDescriptionController` uses effective settings so read-only keys omit `sd:SPARQL11Update` and see only visible named graphs.
  - **Kubernetes secret mounting:** Helm `values.yaml` exposes `tripatha.sparql.existingApiKeysConfigSecret`, mounting a Secret read-only at `/etc/tripatha/apikeys/application.yaml` via `--spring.config.additional-location=optional:file:...`.
- **On-demand table compaction (`RyaStoreDAO.compact(boolean wait)`, `AdminBackupController.compact`):** `POST /admin/compact?wait=true|false` flushes buffered writes and invokes `TableAdmin.compact` on every existing prefix table (`spo`, `po`, `osp`, `eval`, `graphs`, `ns`, and active secondary indexes) across RocksDB, Accumulo, and HBase, returning `{"tables":[...],"wait":...,"elapsedMs":...}`. Gated by `readOnly` and `allowAdmin`.
- **Structured JSON audit logging (`AuditLogger`, `tripatha.sparql.audit-log=true`):** emits one single-line JSON record per completed operation under logger `org.tripatha.sparql.audit` (`ts`, `principal`, `op`, `method`, `path`, `remote`, `auths`, `status`, optional `cache`, `elapsedMs`, and compact escaped `detail`), never logging API key secrets.
- **Live cluster validation ([Phase 8.33](../PERFORMANCE-REVIEW.md#phase-833-live-8-rs-apache-hbase-266-validation-of-v1115-multi-tenant-api-keys-visibilitycontroller-admincompact-o54-and-multi-tenant-http-concurrency)):** validated end-to-end on an 8-RegionServer Apache HBase 2.6.6 cluster (`VisibilityController` + `CounterObserver`, 27/27 multi-tenant/compact/audit checks, `2M` labeled triples with `0` verify mismatches, `16.1 s` distributed 10-table compaction, and `190.6 req/s` uncached / `5,950.8 req/s` cached at 32 multi-tenant clients with `0` errors).

### 17.15 Enterprise OIDC / JWT Bearer Authentication (`JwtAuthenticator`)

- **Pure-JDK cryptography & zero extra dependencies (`JwtAuthenticator`, `RyaProperties.Jwt`):** verifies `RS256`/`RS384`/`RS512` (RSA JWK `n`/`e`) and `ES256`/`ES384`/`ES512` (EC JWK `P-256`/`P-384`/`P-521` with IEEE P1363 → ASN.1 DER conversion) using standard JDK `Signature` + `KeyFactory` and a minimal zero-reflection RFC 8259 JSON parser (100% GraalVM Native Image compatible). Explicitly rejects `alg=none` and symmetric `HS*` tokens.
- **Cached JWKS with live key rotation:** fetches keys from HTTP/HTTPS (`java.net.http.HttpClient`) or `file://` URIs, caches them for `tripatha.sparql.jwt.jwks-cache-ttl` (default `10m`), and triggers a rate-limited (10 s cooldown) refresh on unknown `kid` so IdP key rotation succeeds seamlessly without restarts.
- **Claim-to-visibility clamping & RBAC:** maps `principal-claim` (`sub` → `jwt:<sub>`), `authorizations-claim` (`tripatha_auths`, string array or CSV), `default-visibility-claim` (`tripatha_visibility`, validated by `VisibilityExpression.parse`), and `roles-claim` (`roles` → `read-only-roles` / `admin-roles` / `allow-request-visibility-roles`) directly into `ApiKeyPrincipal`. Claimed authorizations are **always clamped to the intersection with `tripatha.sparql.authorizations`**, guaranteeing zero privilege escalation from misconfigured IdP tokens.
- **Coexistence with static API keys:** `EndpointSecurityConfig` routes 3-segment Bearer JWTs to `JwtAuthenticator` when `tripatha.sparql.jwt.enabled=true` and falls through to constant-time matching against `api-key` / `api-keys.*`. Verified end-to-end in `JwtAuthIT` (RS256, ES256, clamping, RBAC, 401 rejections, live JWKS key rotation, and static API-key coexistence).

---

## 18. The synthetic-data loader

`tripatha.loader` generates a synthetic dataset (people, organizations, cities, landmarks, events, products, reviews, articles, sensors, observations…) and writes it through the normal DAO, in parallel, for stress tests of up to billions of triples. It is a Spring Boot executable jar run with `tripatha.loader/run.sh`.

```mermaid
flowchart LR
    check["check<br/>connection, servers, rights"] --> dry["dry-run<br/>no cluster: speed, bytes per triple"]
    dry --> prep["prepare<br/>once per dataset"]
    prep --> load["load<br/>N threads, P processes"]
    prep --> build["build (18.5), instead of load<br/>sorted files, imported"]
    load -- "stopped or failed" --> resume["load --resume"]
    resume --> load
    load --> verify["verify<br/>regenerate a sample, compare"]
    build --> verify
    verify --> drop["drop<br/>delete the tables"]
```

`rebuild` (18.6) builds a store's indexes, whatever loaded it, and `tripatha.spark` (18.7) is `build` as a Spark job.

### 18.1 Deterministic generation

`EntityGenerator.generate(i)` returns the statements of entity `i`, about 7.5 on average. The result depends only on the dataset seed and `i`:
- **Randomness:** each entity uses its own `SplitMix64` random streams (graph and label, anchor, geometry, text). `SplitMix64` is implemented in the project, so the data never changes with the Java version.
- **Classes:** `ClassLayout` deals entity numbers into 1000 slots by weighted round robin, so classes interleave evenly and the `r`-th member of a class is found in O(1). Links can then point at random members of a class without generating them.
- **One timestamp:** each dataset uses one fixed timestamp, so writing an entity again produces exactly the same keys.

So any process can generate any range of entities, and a rerun after a failure overwrites what was there with identical cells. `GenConfig.fingerprint()` identifies a dataset.

### 18.2 `prepare`

`prepare` runs once, from one process, before any `load`:
1. **One DAO `init`** creates the tables. The index tables are created together with the store, so the indexes start `READY` ([section 15.6](#156-index-lifecycle)). Several processes initializing at once could race, which is why only `prepare` does it.
2. **`SplitPlanner` pre-splits every table**, so that writes spread over all servers from the first second ([section 20.6.3](#2063-tablet-sizing-and-hot-ranges-o2-o68a-o71)):
   - **The rows:** it samples 5,000 entities, serializes their rows with the same code as the DAO, takes quantiles of the rows each table would receive, and shortens each split point to the shortest prefix that still separates it from the previous row.
   - **How many:** each table's estimated size on disk (the sample's cell bytes, scaled to the dataset, over `--compression`, 7 by default) over `--tablet-size` (10 GB), and at least 4 tablets per server. `--splits N` asks for N everywhere. At 10^12 that is about 2,100 tablets per statement table.
   - **Hot ranges (O71)**. Both the generator and Spark file input call `SplitPlanner.tableSplits`. In unhashed tables with at least four requested splits, it groups adjacent sample rows by predicate in `po` and by word and predicate in `text`. It keeps runs with at least four rows and at least 1% or 0.5% of the respective sample, skips prefixes containing a split, and spends the O68a budget largest first. The scan uses byte prefixes and retains only qualifying runs. Within-tablet file boundaries still use plain quantiles.
   - **Existing generated Accumulo stores** can use [`split-hot`](../tripatha.loader/README.md#splitting-a-busy-range-in-an-existing-accumulo-store) to target one unsplit prefix, including less frequent terms selected from workload measurements. It verifies the dataset and indexes, regenerates keys locally and previews up to three cuts. Only explicit confirmation with the matching prefix enables `addSplits`. It checks live boundaries again before applying. No row format changes or reload are required.
   - **The backend's own threshold:** `TableAdmin.setTargetSize` makes `--tablet-size` the size at which the backend splits a tablet or region itself (Accumulo's `table.split.threshold`, HBase's `MAX_FILESIZE`), so tables don't split smaller as they grow. RocksDB doesn't split, and gets no split points.
   - **HBase splits in rounds:** each round splits every region holding planned points at its middle one, all at once, so n points take about log2(n) waits.
   - **The entity index** gets a tablet per shard.
3. **Optional compaction hold** (O33). `--hold-compactions` persists ownership with each changed table, including across retries and process restarts. On Accumulo one `modifyProperties` call saves the previous explicit ratio (or inheritance) in `table.custom.tripatha.previous.major.ratio` and sets the ratio to 100. Release restores it only if the held value is unchanged. On HBase a single descriptor change disables compaction and marks `tripatha.compaction.hold` only if compaction was enabled. RocksDB ignores holds.
4. **`ReferenceData`** writes the ontology, 200 countries and a description of the dataset that includes its fingerprint.

After the last import, `compact` releases only recorded holds and requests a full compaction. `--no-wait` returns after submission. On HBase a table disabled independently stays disabled and refuses the request. HBase reports table activity asynchronously, so the loader waits for four consecutive idle polls 250 ms apart and reports a timeout after ten minutes. Idle polling cannot prove completion of a delayed request. Holds created before the ownership markers require manual review and release.

### 18.3 `load`

```mermaid
sequenceDiagram
    participant M as Loader
    participant Wk as Worker thread (one DAO each)
    participant G as EntityGenerator
    participant D as RyaStoreDAO (flush off)
    participant P as Progress file
    M->>M: StoreCheck.forLoad (same dataset, same index settings)
    M->>Wk: start --threads workers
    loop until no blocks are left
        Wk->>M: claim the next block from the shared cursor
        Wk->>G: generate each entity of the block
        Wk->>D: add(all statements of the block), counters summed once
        alt the commit interval has passed
            Wk->>D: flush()
            Wk->>P: record the blocks written since the last flush
        end
    end
    Wk->>D: flush()
    Wk->>P: record the remaining blocks
```

- **Workers:** each worker thread has its own DAO, because `add` is synchronized per DAO. Its batch-writer settings come from the options (buffer, writer threads, latency, timeout, durability).
- **Blocks:** blocks of entities (`--block-size`, default 1000) are claimed from a shared counter. Each block is written with one `add`, so its statistics counters are summed before they are sent ([section 9.3](#93-counters-are-summed-before-they-are-written)).
- **Counters of 1:** a subject's statements all come from its own entity, so a block's `s`, `sp` and `so` sums are final totals. By default the block's add leaves out those equal to 1 (`--stats-ones skip`; `keep` writes them).
  - `prepare` writes the reference data the same way, in one call.
  - `SplitPlanner` and `dry-run` count as the load writes.
  - `verify` expects no cell where a label's count is 1.
  - `EntityGeneratorTest` checks that no subject spans two entities.
- **Progress:** a block is recorded in the progress file only after a flush that followed it. The file is written atomically (temporary file, then rename) and carries a fingerprint of the options, so `--resume` never mixes two loads. `--resume` skips recorded blocks and writes the others again. That is harmless for the statement tables (identical keys), but the counters of blocks in flight during a failure may be counted twice.
  - **Its size:** blocks are claimed in increasing order, so the file holds a watermark and the few blocks done above it: a few bytes at any size, where one bit per block was 17 MB at 10^12.
  - **The earlier form** (one bit per block) is read and rewritten in the new one, under another key, so an older loader refuses the file instead of loading everything again and counting the counters twice.
- **Parallelism:** `--part K --parts N` divides the entities between processes, on one or several machines.

### 18.4 `verify`

`verify` regenerates a random sample of entities. It checks, under the reader's authorizations, that:
- every statement the reader may see is in `spo`, and nothing else is;
- each subject's counter equals its number of visible statements.

---

### 18.5 `build`: the bulk build

`build` writes a dataset as the store's own sorted files and imports them, instead of sending its cells through the write path ([section 20.6.4](#2064-the-bulk-build-o3-o10) says why). It needs a backend whose `Store.bulk()` is present: RocksDB, Accumulo, and HBase in its coprocessor counter mode. Like `load`, it follows `prepare` with the same dataset and index options, which `StoreCheck.forLoad` checks. It runs in three phases, each resumable (`--resume`, `--phase`), and everything above the storage SPI is written once for every backend:

```mermaid
flowchart LR
    sort["sort: each worker writes its blocks<br/>with its own DAO, captured;<br/>sorted runs per table"] --> merge["merge: per table and row range,<br/>the runs into one file<br/>in the backend's format"]
    merge --> imp["import: each file once,<br/>recorded"]
```

1. **Sort.** Each worker thread claims blocks of entities, as `load` does, and writes them with a DAO of its own over a `CapturingStore`.
   - **The capture:** the writes to the tables that go into files (`spo`, `po`, `osp`, `eval`, and `text`, `geo`, `entity` and `textcount` when they exist) go to a `SpillBuffer`; the rest (`ns`, `graphs`) go to the store. So every cell is, by construction, the one `load` writes: the same serializers, the same checks, the dataset's one timestamp.
   - **In memory,** captured cells are combined: counter deltas added up, a put's newest version kept.
   - **Spills** are sorted runs per table, written as RFiles (`Spills`), used here only as a sorted, indexed, compressed format. A run is recorded with the blocks it holds in one `Progress` commit, so a resume repeats no block and loses none; runs left unlisted by a crash are deleted on resume.
   - **Fan-in:** a worker merges its runs of a table once it has 64 (`FAN_IN`), which bounds the files the next phase reads.
2. **Merge.** For each table and each row range between its split points, the runs of every worker and part are merged into one file in the backend's format (`BulkFiles`, shared with `rebuild`).
   - **The ranges** are fixed in `merge-plan.properties` the first time: split rows change as files are imported, and a range merged twice would be imported twice.
   - **Counters of 1:** a counter whose total is 1 is left out in the six counter families, but never in `p` (graph sizes add it up) and never for a datatype marker (a missing one is a wrong answer). Only when it is its counter's only cell, and only for a counter `prepare`'s reference data doesn't count: `prepare` has already written those (`BulkBuild.referenceCounters`, regenerated from the dataset, so a resume decides alike).
3. **Import.** Each file once, and recorded. RocksDB and Accumulo move what they import, so a file that is gone after a failure was imported.

**Per backend:**
- **RocksDB:** SST files from `SstFileWriter` with the store's own codec, counters as `merge` entries, ingested with `ingestExternalFile`.
- **Accumulo** (`AccumuloBulkImport`): RFiles written with each table's own configuration (its compression and block sizes), counters as decimal text for the table's combiner, imported per table with a `LoadPlan` that names each file's first and last rows, so Accumulo places the files without reading them. An Accumulo split point is the last row of its tablet, so a file covers `(previous, point]` there and `[previous, point)` elsewhere (`BulkImport.splitPointEndsTablet`): either way, each file falls in one tablet.
- **HBase** (`tripatha.hbase.bulk`, `HBaseBulkImport`): HFiles in Tripatha's cell layout (`HBaseCodec`), with the column family's settings, loaded with `BulkLoadHFiles` as the store's user.
  - **Labels:** an HBase cell's visibility tag holds label ordinals from `hbase:labels`, which HBase shows to superusers only. So the `labels` command (run as a superuser) stores each label's ordinal in its canary, and the build reads those of the labels its account holds. A label without one stops the build.
  - **Counters** get the build's own timestamp: two imports of one counter cell with the same timestamp would collapse into one. A work directory left by another build is refused, so the timestamp isn't reused.
  - **Increment mode** is refused: an imported counter there replaces or hides the stored one.
  - **The module** needs `hbase-server`, with Hadoop and the web stack excluded, so the shaded Hadoop client stays the only one. `HBaseStore.bulk()` finds it with `ServiceLoader`, and the endpoint never loads it.

**Checks:** the DAO's own checks run in the capture, and the file writers apply the backends' limits (HBase's empty row and row length, Accumulo's 1 MB key size), since no backend checks imported files.

**Tests:** `LoaderIT`'s `aBuild*` tests compare a build with a `load` of the same dataset, cell by cell, on every backend with `bulk()`, and cover a crash between a spill and its record. `aBuildIsRefusedWhereCountersCantBeImported` covers HBase's increment mode.

### 18.6 `rebuild`

`rebuild` builds a store's indexes that aren't READY (O5, [section 20.6.5](#2065-index-rebuilds-as-a-batch-job-o5)) as a batch job, for any store, loaded by this tool or not. The options name the indexes as the endpoint has them (`--text-index`, `--geo-index`, `--entity-index`); every phase resumes (`--resume`):

1. **start:** the store, opened with the job's id, marks those indexes BUILDING for the job (clearing a redefined one) and records the job in `ns`.
2. **sort:** `spo` read by split range on threads (and processes, `--part`/`--parts`) with every label the account holds; each statement's index cells spilled to sorted runs, recorded with their range and a sample of its rows.
3. **merge:** the index tables split from the samples, as `prepare` splits a store; then each table's runs merged per row range into files in the backend's format (`BulkFiles`, shared with `build`).
4. **import:** every file once.
5. **finish,** once every part has imported: the deletes recorded during the job replayed, then the indexes READY.

**Writes go on.** The endpoint may write meanwhile, with the same index settings:
- **Adds** are indexed by their writers, as for any BUILDING index.
- **Deletes** are recorded in `ns` before they are made (`RebuildLog`), because an imported file would bring back the index cells of a statement deleted after the sort read it. The finish deletes those of every recorded cell no longer in `spo`, at its own timestamp, and writes again those of one added back. A second pass covers the deletes made during the first.
- **Graph drops and `purge` are refused** until the job finishes: they delete by column filter, with nothing to replay. So is a store opened with other settings for an index the job builds: it would clear the table.
- **Version:** the job's start raises the store to `1.3.0`, so older code, which records nothing, refuses to write to it.
- **Restarts:** to change an index's definition, stop the writers, run `rebuild --phase start`, then start them with the new settings; readers pick up READY by themselves.

On RocksDB only one process opens the store, so nothing else writes during the job.

### 18.7 The Spark build

`tripatha.spark` is the bulk build as a Spark job, for Accumulo (RFiles) and HBase (HFiles) (O28, [section 20.6.6](#2066-the-bulk-build-as-a-spark-job-o28)). It reads the generator's entities (into a store `prepare` made) or N-Triples and N-Quads files (into a new store, or one that holds statements with `--append`). It runs as `spark-submit --class org.tripatha.spark.SparkBuild` with the module's job jar, in two recorded phases, `write` and `import`:

```mermaid
flowchart LR
    plan["driver: sample, split points,<br/>file boundaries"] --> cells["tasks: statements → the DAO's cells<br/>(empty store, nothing connects)"]
    cells --> shuffle["shuffle: one partition per file,<br/>keys as bytes in Accumulo's key order"]
    shuffle --> rfiles["tasks: sort in memory pages,<br/>one RFile each, on Accumulo's volume (S3, HDFS)"]
    rfiles --> import["driver: import per table<br/>with load plans"]
```

- **The same cells as `load`:** each task writes through a `RyaStoreDAO` over a `CapturingStore` of an `EmptyStore` holding the real store's tables. Counters are added up by the DAO within each write call, by the task across its calls (`CounterSums`, O32, [section 20.6.9](#2069-the-spark-builds-counters-added-up-across-calls-without-objects-o32)), and after the sort by each file's writer.
- **The sort** (O30, [section 20.6.8](#2068-the-spark-builds-sort-keys-as-bytes-sorted-in-sparks-memory-pages-o30)): a cell's key is one array, `Shuffle.Key`: the partition, then row, family and qualifier with `00` written as `00 FF` and closed by `00 01`, then the label, so its unsigned bytes sort in Accumulo's key order. The shuffle only moves the cells to their file's partition, and each reduce task sorts them with `FileSort`: as bytes in Spark's memory pages (`UnsafeExternalSorter`), comparing first an 8-byte prefix taken after the bytes its range's bounds share. A key outside its range stops the task. Totals of 1 are left out by `BulkBuild.leftOut`, and only where the totals are the store's, decided per counter: a 1 stays when it isn't its counter's only cell, and when the reference data `prepare` wrote counts that counter too.
- **Files:** each table's tablets, cut further at sampled rows into files of about `--file-size` (at most the table's `table.file.max` per tablet, 15 by default). The entity index's shard rows are spread by column hash. The RFiles must be on one of Accumulo's volumes, since Accumulo imports only from those.
- **Once each:** one timestamp per job, files named after their table and range, no speculation. Once an import starts, the files are never written again; a file that is gone was imported, and a directory that still holds Accumulo's `loadmap.json` is not imported again.
- **Files as input:** read by line in parallel; each blank node label is prefixed with its file's id, so every split of a file agrees on it; bad lines are counted and left out up to a limit; `--distinct` drops repeats; `--visibility` labels the job's statements.
- **`smoke`** checks a cluster before a build: executors write an RFile each under the work directory, and the driver imports and reads them back.
- **On a small cluster** where Spark shares the nodes with the storage, three settings matter: executors large enough that tasks don't spill, a worker CPU limit above its task slots, and major compactions held while the parts of a load are imported ([section 20.6.7](#2067-spark-beside-a-small-cluster-cpu-limits-and-held-compactions-o29-o33); the runbook is in [tripatha.spark/README.md](../tripatha.spark/README.md)).

## 19. Test infrastructure

- **Architecture.** `ArchitectureTest` in the endpoint module uses ArchUnit on production bytecode. It checks dependency direction from the endpoint through Sail and the store to the API, isolates the providers, keeps the SPI independent of other libraries and leaves repository access to the service. ArchUnit is a test dependency only.
- **Read costs.** `PlanningReadsIT` compares plans and results with and without counter prefetch. `BatchedJoinIT` sums lookup ranges across worker threads for small limits and offsets. `ValueRangeIT` checks scan counts, closures, cells and result multiplicity against queries without narrowing or histogram reads. These checks use the same fixtures on each backend and have no latency threshold.
- **Benchmark driver.** CI runs `python3 -B tripatha.loader/test_bench_http.py` without an endpoint. See the [loader guide](../tripatha.loader/README.md#http-concurrency) for the separate live benchmark.
- **Naming:** `*Test` classes are pure unit tests (surefire, `mvn test`). `*IT` classes need a cluster (failsafe, `mvn verify`).
- **`MiniAccumuloSingleton`** and **`MiniHBaseSingleton`** start one in-process cluster per test JVM, on first use, and stop it with a shutdown hook. The HBase one runs `VisibilityController` with authorization on, and tests use it as a normal account, since the process user is a superuser who sees every cell.
- **`RocksDBTestBackend`** opens one RocksDB database per test JVM in a temporary directory, deleted when the JVM exits. It needs no cluster, so the ITs run on it in seconds.
- **`StoreITBase`** gives each test, on the backend of `-Dtripatha.test.backend` (`accumulo` by default, `hbase` or `rocksdb`):
  - a `Store`;
  - a unique table prefix, whose tables are deleted afterwards;
  - `grantAuthorizations(...)`. Accumulo rejects scans with labels the user doesn't hold and HBase ignores them, so visibility tests must call it.
- **`AccumuloITBase`** gives Accumulo-only tests a root `AccumuloClient`.
- **`RyaSailITBase`** (`tripatha.sail`) adds `newConf()`, `newDao(conf)` and `newStore(conf, inference)`.
- **System properties that widen coverage:**

  | Property | Effect |
  |---|---|
  | `-Dtripatha.test.joinBatchSize=2` | every batched join crosses chunk boundaries |
  | `-Dtripatha.join-batch-size=2` | the same, for the endpoint tests |
  | `-Dtripatha.test.indexes=true` | every test maintains both indexes, then `IndexVerifier` checks that each index table holds exactly the entries its statements call for |
  | `-Dtripatha.test.backend=hbase` | the ITs run on the HBase mini cluster |
  | `-Dtripatha.test.hbaseCounters=increment` | HBase counter tables use increments instead of the coprocessor |
  | `-Dtripatha.test.backend=rocksdb` | the ITs run on an embedded RocksDB database |
  | `-Dtripatha.test.lookupThreads=3` | every batch of disjoint lookups is read, or counted, on three threads |
  | `-Dtripatha.test.prefetchAhead=true` | every entity prefetch fetches its next window on another thread |
  | `-Dtripatha.test.countUnused=false` | no lookup is counted (section 13.8): the whole suite reads statements |
  | `-Dtripatha.test.hbaseIntersectPage=1` | HBase's intersection endpoint ends every page after one match and one cell (section 13.7) |

- **Coverage:** `-Pcoverage` adds JaCoCo to both test phases and merges the reports in `tripatha.coverage`.

## 20. Speed and scale: the optimizations

Tripatha's design has two performance goals, and every optimization below serves at least one of them:
- **One machine, against single-instance engines:** a RocksDB store served by the native executable, measured against QLever and Oxigraph on WatDiv. WatDiv is a standard benchmark that none of the three was tuned for, and the only one used to compare Tripatha with other engines.
- **10^12 triples (a trillion) on a cluster** of Accumulo or HBase servers. At that size:
  - **no step may funnel a large share of the data through one client.** One client reads about 150,000 cells a second from a scan (20.1), so a billion cells take about two hours however the store is sharded;
  - **loads must go in bulk.** Through the normal write path, 10^12 triples at a million a second take 11.6 days, and every cell is written several times on the way (20.6);
  - **tables must be sized for thousands of tablets or regions**, about 2,100 per statement table (20.6.3).

**The rule for all of them:**
- **Every backend:** an optimization must hold on Accumulo, HBase and RocksDB, at 10^12 triples. A gain shown only on the local RocksDB store doesn't count.
- **The same answers:** each one either reads a superset that the query's own filter then trims, or is checked against the plain plan by tests that run every query both ways, on every backend.
- **A fallback for server code:** where a step runs inside the storage servers (an Accumulo iterator, an HBase coprocessor), the client does the same work when that code isn't deployed. The answers are the same; only more data moves.

**How each entry reads.** Section 20.1 explains the words and the measurements the entries use. Sections 20.2 to 20.7 then take the optimizations one by one:
- the problem, in plain words;
- the idea, then how it works;
- where it runs on each backend, and when it applies;
- its setting and default;
- what it gained, as measured, and what it costs;
- where its mechanism and code are described in full.

Each optimization has a short tag, such as `O26`, by which the code, the commit history and [AGENTS.md](../AGENTS.md) name it. The tags have gaps: those ideas weren't built, and section 20.8 says why.

| | Optimization | Tag | In depth |
|---|---|---|---|
| **20.2** | **Joins: fewer round trips** | | |
| 20.2.1 | Batched joins, in growing windows | O15 | [13.1–13.4](#13-batched-joins) |
| 20.2.2 | Left-deep joins | | [13.1](#131-the-problem) |
| 20.2.3 | Entity prefetch: a chain of joins at once | | [13.5](#135-entity-prefetch-a-chain-of-joins-at-once) |
| 20.2.4 | More lookups in flight | O16 | [13.4](#134-keeping-the-answers-identical), [13.5](#135-entity-prefetch-a-chain-of-joins-at-once) |
| 20.2.5 | Less work per looked-up row | O17 | [13.4](#134-keeping-the-answers-identical) |
| 20.2.6 | Planning's counter reads together | O27 | [11.2](#112-how-a-patterns-cardinality-is-estimated) |
| 20.2.7 | Counted patterns: how many, not which | O26 | [13.8](#138-counted-patterns-a-matchs-number-not-its-statements) |
| 20.2.8 | One range per subject (built, off) | O21 | [13.4](#134-keeping-the-answers-identical) |
| 20.2.9 | Checking a required pattern before prefetch (off) | O38 | [13.5](#135-entity-prefetch-a-chain-of-joins-at-once) |
| 20.2.10 | Adaptive Accumulo batch scanner threads | O70, O70b | [13.4](#134-keeping-the-answers-identical) |
| **20.3** | **Reading only what the query needs** | | |
| 20.3.1 | One table per pattern | | [7](#7-storage-layout), [8](#8-from-a-triple-pattern-to-a-range-scan) |
| 20.3.2 | Statistics for the join order | | [11](#11-statistics-and-join-ordering) |
| 20.3.3 | The object's type as a row suffix | O20 | [8.2](#82-what-the-scan-adds-on-top-of-the-range) |
| 20.3.4 | `STRSTARTS` as a prefix range | O13 | [12.8](#128-strstarts-as-a-prefix-range) |
| 20.3.5 | Comparisons as value ranges | O14 | [12.9](#129-comparisons-as-value-ranges) |
| 20.3.6 | A counted estimate for a value range | O25 | [12.9](#129-comparisons-as-value-ranges) |
| 20.3.7 | Text and geo indexes | | [15](#15-text-and-geo-search) |
| 20.3.8 | Text planning from posting counts | O6 | [15.4](#154-text-queries-and-their-candidates) |
| 20.3.9 | Approximate counts from the counters | O8 | [11.4](#114-graph-sizes-from-the-counters), [11.5](#115-class-and-predicate-sizes) |
| 20.3.10 | Value-range histograms | O36 | [12.9](#129-comparisons-as-value-ranges) |
| 20.3.11 | Broad text and geo search | O43 | [15.4](#154-text-queries-and-their-candidates), [15.7](#157-the-query-side-step-by-step) |
| 20.3.12 | `EXISTS` subqueries, real `rdf:type` cardinality, and runtime-bound triple terms | O44 | [11.2](#112-how-a-patterns-cardinality-is-estimated), [12.3](#123-the-optimizer-pipeline), [12.7](#127-triple-terms) |
| 20.3.13 | Scoped-subquery compatible joins, IRI equality folding, and selective filter pushdown | O45 | [12.3](#123-the-optimizer-pipeline), [13.2](#132-batched-joins) |
| 20.3.14 | Bounded `xsd:date` value ranges and batched correlated `EXISTS` filters | O46 | [12.9](#129-comparisons-as-value-ranges), [13.2](#132-batched-joins) |
| 20.3.15 | Composite inferred cardinality and inference-aware join ordering | O47 | [11.2](#112-how-a-patterns-cardinality-is-estimated), [12.3](#123-the-optimizer-pipeline) |
| 20.3.16 | Sorted RocksDB multi-range scans, query-scoped lookup caching, multi-seed join ordering, and subquery-scoped counted patterns | O48 | [12.3](#123-the-optimizer-pipeline), [13.2](#132-batched-joins), [20.5.1](#2051-the-rocksdb-backend) |
| 20.3.17 | Calibrated multi-seed join selectivity and skewed reverse-lookup fan-out | O49 | [12.3](#123-the-optimizer-pipeline) |
| 20.3.18 | Bounded top-K `ORDER BY ... LIMIT` heap and low-allocation single-key `GROUP BY` | O50 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.19 | Array-backed bindings, SWAR key escaping, zero-resize batch lookups, and multi-key/MIN/MAX `FastGroupStep` | O51 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.20 | In-place row decoding, zero-alloc RocksDB cells/prefix bounds, `StatementMetadata` fix, 1-var join seeds, and adaptive lookup cache | O52 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.21 | Direct prefetched join & `StoreStatementPatternStep`, exact fast decimal parser, IRI `BatchLookup` keys, and zero-copy cache hits | O53 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.22 | Adaptive PO/SPO hash anti-join/semi-join (`BatchedExistsFilterStep`), Yan & Larson eager partial `GROUP BY`, and direct chain join | O54 | [12.4](#124-evaluation-of-the-plan), [13.5](#135-entity-prefetch-a-chain-of-joins-at-once) |
| 20.3.23 | Cost-based text cardinality (`TextCounts`) and calibrated small-PO / predicate-only adaptive caches (`AdaptivePredicateCache`) | O55 | [11.2](#112-how-a-patterns-cardinality-is-estimated), [12.3](#123-the-optimizer-pipeline), [16.4](#164-how-a-search-query-runs) |
| 20.3.24 | Parallel bushy hash join + build-side reverse-probe (`BushyHashJoinOptimizer`, `BushyHashJoinStep`) | O58, O58b | [12.3](#123-the-optimizer-pipeline) |
| 20.3.25 | Adaptive two-stage selective inner-filter prefetch (`EntityPrefetchStep`) | O59 | [13.5](#135-entity-prefetch-a-chain-of-joins-at-once) |
| 20.3.26 | Streaming sorted-order `PO` group-count (`SortedPoGroupCountStep`) | O60 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.27 | Level-synchronous batched BFS property paths (`BatchedArbitraryLengthPathStep`) | O61 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.28 | Raw UTF-8 subject-bytes open-addressing `AdaptivePredicateCache` (`RawSubjectSet`) | O62 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.29 | Bounded-memory streaming `PO` hash-join fallback for high-probe large predicates (`BatchedJoinStep`, `RyaStoreQueryEngine.scanPredicateForSubjects`) | O63, O63b | [12.4](#124-evaluation-of-the-plan) |
| 20.3.30 | Adjacent-range SST fast-stepping in `RocksScan` (`O64`) and 0-key / N-key / `SAMPLE` `FastGroupStep` (`O65`) | O64, O65 | [12.4](#124-evaluation-of-the-plan) |
| 20.3.31 | Parallel value-range × entity-index star hash join (`SubjectMergeOptimizer`, `BushyHashJoinStep`) | O67 | [12.3](#123-the-optimizer-pipeline), [13.7](#137-the-entity-index) |
| **20.4** | **Stars: merged, then intersected in the servers** | | |
| 20.4.1 | Merge joins | O22 | [13.6](#136-merge-joins-a-stars-constant-patterns-intersected) |
| 20.4.2 | Slices, and subjects only | O24 | [13.6](#136-merge-joins-a-stars-constant-patterns-intersected) |
| 20.4.3 | A large pattern on its own, read as a merge | O7a | [13.6](#136-merge-joins-a-stars-constant-patterns-intersected) |
| 20.4.4 | The entity index: stars intersected by the store | O23 | [13.7](#137-the-entity-index-stars-shard-by-shard) |
| 20.4.5 | Counts by the store | O23 | [13.7](#137-the-entity-index-stars-shard-by-shard) |
| 20.4.6 | Whole-predicate slices | O7b | [13.6](#136-merge-joins-a-stars-constant-patterns-intersected) |
| **20.5** | **One machine: RocksDB and the native executable** | | |
| 20.5.1 | The RocksDB backend | | [BACKENDS-STUDY.md 10](../BACKENDS-STUDY.md#10-rocksdb-as-a-third-backend) |
| 20.5.2 | Key decoding in runs | O19 | |
| 20.5.3 | The native executable's heap | | [17.4](#174-running-it) |
| 20.5.4 | The profile-guided build | | [17.4](#174-running-it) |
| 20.5.5 | Converting blank nodes on output | O37 | [17.2](#172-handling-a-request) |
| **20.6** | **10^12 triples: loading** | | |
| 20.6.1 | Counters summed before they are written; subject counters of 1 left out | O1 | [9.3](#93-counters-are-summed-before-they-are-written), [18.3](#183-load) |
| 20.6.2 | HBase's counters summed by a coprocessor | | [BACKENDS-STUDY.md 3.8](../BACKENDS-STUDY.md#38-statistics-counters) |
| 20.6.3 | Tablet sizing and hot predicate and term ranges (`SplitPlanner`) | O2, O68a, O71 | [18.2](#182-prepare) |
| 20.6.4 | The bulk build | O3, O10 | [18.5](#185-build-the-bulk-build) |
| 20.6.5 | Index rebuilds as a batch job | O5 | [18.6](#186-rebuild) |
| 20.6.6 | The bulk build as a Spark job | O28 | [18.7](#187-the-spark-build) |
| 20.6.7 | Spark beside a small cluster: CPU limits and held compactions | O29, O33 | [tripatha.spark/README.md](../tripatha.spark/README.md) |
| 20.6.8 | The Spark build's sort: keys as bytes, sorted in Spark's memory pages | O30 | [18.7](#187-the-spark-build) |
| 20.6.9 | The Spark build's counters added up across calls without objects | O32 | [18.7](#187-the-spark-build) |
| 20.6.10 | The DAO's counter sums keyed by bytes | O35 | [9.3](#93-counters-are-summed-before-they-are-written) |
| 20.6.11 | File compression | O34 | `TableAdmin.setCompression` |
| 20.6.12 | Single-instance RocksDB parallel SST bulk loader & live parallel WAL ingestion (`RocksBulkFileLoader`, `RocksLiveIngest`, `FastNTriplesParser`) | O56 | [18.5](#185-build-the-bulk-build) |
| 20.6.13 | Compact RocksDB storage: bottommost/bulk ZSTD + 16 KB trained dictionary on 4 KB blocks, 256 MB LRU block cache, `o`/`po` singleton counter omission, and compact 0-byte values | O57 | [BACKENDS-STUDY.md 10](../BACKENDS-STUDY.md#10-rocksdb-as-a-third-backend) |
| **20.7** | **10^12 triples: the work goes to the servers** (a summary across the entries) | | |
| **20.8** | **Not done, and why** *(plus `O12` Spark DataSource V2, implemented in `v1.1.16`)* | O4, O9, O11, O12, O18, O31 | |

### 20.1 Words, measurements, and where Tripatha stands

**Words the entries use:**
- **The client** is the process that runs the query: the SPARQL endpoint's JVM, or an application that embeds the Sail. On Accumulo and HBase the data lives in other processes, usually on other machines. On RocksDB it lives in the client's own process.
- **A round trip** is one request from the client to a server and its answer. It costs the network's latency and the server's work to set the request up, whatever the request asks for. So a thousand small requests cost far more than one request for the same thousand things.
- **A lookup** reads one small range, such as "the statements whose subject is X and whose predicate is P". The store has to find where the range starts in its sorted files (a *seek*), which may mean reading a block from disk.
- **A cell read in sequence** is the next key of a range that is already open, which is much cheaper than a seek.
  - On the Accumulo test cluster a lookup inside a batch cost about 59 µs, and a cell read in sequence about 1.7 µs.
  - On RocksDB the two cost about 4.7 µs and 1.3 µs.
  - That ratio decides several of the choices below: when reading a long list beats looking things up in it, and by how much.
- **A batch scan** reads many ranges with one request per server, on several threads: Accumulo's `BatchScanner` ([section 3.3](#33-reading-scanner-and-batchscanner)), HBase's `HBaseBatchScan` (20.7), one iterator re-seeked per range on RocksDB.
- **Tablets and regions** are the row ranges a table is cut into, each served by one server: tablets on Accumulo ([section 3.2](#32-tablets-and-tablet-servers)), regions on HBase. The rows where a table is cut are its **split points**.
- **Server-side code** runs inside the storage servers, next to the data, so that only its result crosses the network:
  - **Accumulo's iterators** ([section 3.5](#35-iterators)): Tripatha's own are in the jar `tripatha.accumulo.iterators`, installed on every tablet server.
  - **HBase's coprocessors**, in the jar `tripatha.hbase.coprocessor`. An *observer* hooks into the region server's own reads and writes; an *endpoint* is a call of its own that the client makes on a region.
  - **RocksDB has no servers.** What the others do there, it does in the client's process, with RocksDB's native code.
- **The counters** are the statistics of [section 11](#11-statistics-and-join-ordering): how many statements have a given subject, predicate, object, or pair of them. They drive the join order, and several optimizations read them.
- **A cache miss:** the store keeps recently read blocks in memory. At 10^12 a cluster holds only a few percent of its data there, so most lookups read their block from disk. At 100M triples on a local NVMe disk, a lookup that missed the cache cost about 4 times one that hit it (19 against 4.8 µs).
- **Labels:** every statement carries a visibility label, and every read presents the labels its user holds ([section 16](#16-security-visibility-labels-and-authorizations)). "Under the query's labels" means a step sees, counts or returns only what the query's reader may see, as a plain read would.

**Words for loading** (20.6):
- **The write path:** how Accumulo and HBase take a write. Each cell is appended to a *write-ahead log* (so it survives a crash), kept in a sorted *memory table*, *flushed* to a new sorted file when that fills, and later merged with other files by *compactions* (a *major* compaction rewrites all of a tablet's files into one). With three replicas on the file system, every cell is written many times over.
- **Sorted files and imports:** each backend stores its data as sorted, indexed, compressed files: *RFiles* on Accumulo, *HFiles* on HBase, *SST files* on RocksDB. A *bulk import* hands the store files that are already written and sorted; the store only records where they belong, so the write path is skipped.
- **Spark** spreads a job over a cluster: a *driver* plans it and hands *tasks* to *executors*, processes on the cluster's machines, each running as many tasks at once as it has *task slots*. A *shuffle* moves every record to the task that handles its key: the *map stage* before it makes the records, the *reduce stage* after it receives them, sorted. A task that runs out of memory *spills* part of its data to local disk and reads it back later.
- **ZooKeeper** is the small coordination service Accumulo and HBase depend on. Each change it records is *synced* to disk, and a sync stalled for long makes the cluster stop its servers.
- **A CPU limit** caps a container's CPU per scheduling period of the Linux kernel; a process that uses its share early is *throttled*, made to wait, until the next period.

**Words for the native executable** (20.5):
- **Garbage collection:** a Java program's memory is freed by a collector, which pauses the program to find what is still in use. Most objects die young, so the heap keeps new objects in a *young generation*, collected often and cheaply; the larger it is, the less often it is collected.

**Statistics:** **p50** is the median of a query's timed runs: half were faster. A **geometric mean** multiplies N figures and takes the N-th root, so a 2-millisecond query and a 2-second one weigh the same in it, and a change of 10 % on any query moves it alike.

**How the gains were measured:**
- **The join benchmark** (`tripatha.loader/bench.sh`, `JoinBench`; [tripatha.loader/README.md](../tripatha.loader/README.md)):
  - a fixed suite of queries over a generated store of 10M triples, in-process, on any backend: stars, chains, OPTIONALs, `LIMIT`s, value and prefix filters, text and geo searches, class stars, counts;
  - it reports each query's median latency (p50), CPU time and storage work. Scan counts, ranges, cells and storage time come from the complete trace summary. With entity prefetch off on the local 10M store, `star-optional` made 6,022 scans, of which only 1,000 had individual events. Older reports based on these events undercounted long runs.
  - [`--explain --suite estimates`](../tripatha.loader/README.md#explaining-join-plans) records decisions and independently counts the inputs to selected joins. See the [Phase 8 measurements](../PERFORMANCE-REVIEW.md#phase-8-optimizer-diagnostics-and-cardinality-estimates).
  - [`--regression`](../tripatha.loader/README.md#automated-join-regression-checks) rotates the first strategy per timed run. It replays the inputs outside timing to compare projected columns and unordered bindings, including duplicates. A passing directory stores the signatures, query texts, plans, effective settings, samples and summary for a later baseline comparison.
  - the query names in the entries (`star-in`, `class-large`, `range-date`, …) are its queries;
  - it measures Tripatha's own optimizations only, never other engines.
- **The test clusters:** the Accumulo and HBase figures come from the in-process test clusters of one development machine (12 cores, 24 GB, an NVMe disk), with one server and no network. A lookup there costs much less than on a real cluster, so the gains that save round trips are larger on a cluster.
- **Variants:** two settings compared in one run, query by query, in turn. Runs on different days differed by up to 40 % on the Accumulo test cluster, so most figures below are variants. The scans and cells, which are exact, are checked alongside the times.
- **100M triples:** the same benchmark on a store larger than the machine's memory, to see what a size step changes.
- **WatDiv** (`tripatha.loader/compare.sh`, `CompareBench`): the Waterloo SPARQL Diversity Test Suite at scale factor 100.
  - 10,867,277 statements, and 100 queries from its 20 templates: linear (L1 to L5), star (S1 to S7), snowflake (F1 to F5) and complex (C1 to C3).
  - Each engine runs alone on the machine and answers over HTTP; the whole result is read.
  - `QueryProfile` runs one of its queries in-process and shows where the time goes.
- **BSBM v0.2** (`tripatha.loader/compare-bsbm.sh`, `CompareBench`): the Berlin SPARQL Benchmark at `-pc 28500` (10,102,032 statements), adding numeric/date range `FILTER`s, deep `OPTIONAL` chains, `UNION`, `ORDER BY`/`LIMIT`, `CONSTRUCT`, and heavy `GROUP BY` BI analytics against QLever v0.7.0 and Oxigraph 0.5.14 ([Phase 8.21](../PERFORMANCE-REVIEW.md#phase-821-bsbm-10m-explore--bi-comparison-and-stale-union-filter-scope-cleanup), [Phase 8.22](../PERFORMANCE-REVIEW.md#phase-822-bsbm-bi-hotspots-o44-multi-client-concurrency-rdf-12-benchmark-and-live-hbase-spark-build)). Multi-client HTTP concurrency (`1 / 8 / 32` clients) and peak RSS are measured with `tripatha.loader/compare-concurrent.sh` (`ConcurrentCompareBench`).
- **RDF 1.2 / SPARQL 1.2** (`tripatha.loader/compare-rdf12.sh`, `Rdf12Gen` + `CompareBench`): 3,900,000 statements (`150,000` entities, `900,000` reified `<<( s p o )>>` triple terms + directional language strings `@ar--rtl`/`@en--ltr`, 8 templates × 5 instances) comparing Tripatha and Oxigraph 0.5.14 ([Phase 8.22](../PERFORMANCE-REVIEW.md#phase-822-bsbm-bi-hotspots-o44-multi-client-concurrency-rdf-12-benchmark-and-live-hbase-spark-build)).
- **The user's cluster:** four arm64 nodes (8 cores and 32 GB each) on 1 GbE, Accumulo 2.1.6 with its files on CephFS, holding a 500M-triple store built with the Spark build (20.6.6). It holds 1B triples at most, so 10^10 and 10^12 are reached by extrapolation (20.8).

**Where Tripatha stands on WatDiv** (the README's [Benchmarks](../README.md#benchmarks), on one machine, 2026-11-21, commit `c1e1968`). p50, geometric means:

| | Tripatha | QLever 0.6.0 | Oxigraph 0.5.13 |
|---|---|---|---|
| All 100 queries | **2.3 ms** | 9.5 ms | 3.8 ms |
| Complex (C1 to C3) | **54.7 ms** | 65.0 ms | 398.7 ms |
| Small (S, L, F) | **1.28 ms** | 6.79 ms | 1.66 ms |
| Templates where it's the fastest | **13** (5 tied) | 3 | 9 |

On 2026-11-19, before the work of 20.2.4, 20.2.5, 20.2.7 and 20.5, the same comparison gave Tripatha 3.8 ms over all 100 queries and 263.6 ms on the complex ones, where QLever took 64.8 ms. C3 alone took 3,872 ms against QLever's 346. QLever's lead there was the client's work per lookup and per cell, which those entries cut.

**What the store weighs at scale.** Compacted on the user's 8-tserver Accumulo cluster with text, geo, and entity indexes:
- **On disk:** 145.8 bytes per triple at 500M (`b500m_`), **143.7 bytes per triple at 1B (`b1b_`, 143,650 MB total including O36 histograms, [Phase 8.9](../PERFORMANCE-REVIEW.md#phase-89-1b-accumulo-spark-load-m3-500m--1b-scaling-and-o36-histograms))**, one copy, so about **144 TB at 10^12**. Per triple at 1B: `spo` 21.5 B, `po` 19.6, `osp` 21.2, `eval` 19.5, `text` 39.7, `entity` 21.1, `geo` 0.9, `textcount` 0.3.
- **One client's reads (500M):** a long scan of `spo` ran at 147,000 cells a second cold and 160,000 warm. A lookup alone took 12.2 ms cold and 9.1 ms warm (p50). 1,000 lookups in one batch took 2.9 s on one thread and 0.28 s on 16.
- **500M → 1B selective scaling (M3):** doubling the store from 500M to 1B kept ranges and cells invariant across all eight selective queries and latency flat (100-anchor cold `190.2–742.2 ms`, warm `61.2–304.0 ms`, 1-anchor `13.1–30.9 ms`). Over HTTP (`adaptive-lookups=true` default), the 8-tserver cluster sustained **81.9 req/s** at 32 closed-loop clients (`648.2 ms` p95) and **74.3 req/s** at 80 req/s open-loop (`312.6 ms` p95 / `350.8 ms` p99); `stats:approxInstances` took `5.1–8.5 ms` and `stats:approxSize` `21.25 s` cold / `31.6–41.3 ms` cached.

#### 20.1.1 Local validation on 12 December 2026

The [phase 5 review](../PERFORMANCE-REVIEW.md#phase-5-performance-review) records the queries, controls, costs and limits of the measurements on `b400107`. The main 10M RocksDB comparisons alternated configurations on the same store, with five warm-ups and 16 timed runs per query and configuration.

- **Read less.** Prefix bounds (O13) cut the median for `prefix` from 60.10 to 1.05 ms. On `class-value-wide`, disabling count estimates gave 727.98 ms, capped counts alone (O25) gave 151.67 ms and adding histograms (O36) gave 132.35 ms. The histogram read cost 304 extra cells on the narrower `class-value`.
- **Pay for parallelism where it helps.** On `class-large` without the entity index, four merge slices (O24) cut the median from 86.45 to 29.12 ms and raised JVM CPU from 90 to 114 ms. In a separate mixed HTTP test, four lookup threads (O16) beat one at one client (72.8 vs 40.5 requests/s). At 16 clients one thread won (246.2 vs 210.0 requests/s).
- **Budget for the optional index.** On a separate 10M store the entity table (O23) occupied 464 MB. Native intersection cut `class-large` from 27.51 to 11.20 ms against the index-disabled control. `class-value` took about 5 ms either way. At 1M the index added 46 MiB to the compacted DAO-loaded store and 1.74 s to the load.

These figures describe one warm local workload. Use the cluster measurements above for distributed capacity estimates.

### 20.2 Joins: fewer round trips

RDF4J joins by nested loop ([section 4.4](#44-evaluation)): for each row of the left side, it evaluates the right side with that row's values filled in. On Tripatha that is one lookup per row, and on a cluster each lookup is a round trip. A join of 100,000 rows is then 100,000 round trips, one after the other. On the Accumulo test cluster the join benchmark's joins spent 94 to 97 % of their time waiting for the store, and the client's own CPU was 2 to 3 % of it.

The entries of this section make a join's lookups few and large, then keep the client's own work per lookup small.

#### 20.2.1 Batched joins, in growing windows (O15)

**The problem.** One lookup per left row, each a round trip: a thousand left rows cost a thousand round trips.

**The idea.** Keep RDF4J's nested loop, which defines what a join returns, but fetch the right side's lookups for many left rows at once, before the loop needs them.

**How it works** (`BatchedJoinStep`):
1. It reads a window of left rows, and works out the lookup each one will make: the right-hand pattern with the row's values filled in.
2. `BatchLookup` groups those lookups by table and graph, and reads each group with one batch scan: one request per server, instead of one per row.
3. The cells that come back are matched to their lookups exactly. A batch scan's ranges are looser than the lookups (they ignore the object's type, and may overlap), so each cell goes to the lookups whose bound parts it really matches.
4. RDF4J's own statement-pattern step then runs once per left row, as without batching, and finds its answers in memory. So the join's meaning (optional variables, repeated variables, graph scopes) stays RDF4J's.

**Windows that grow** (O15). The first fetch is at most 64 rows, reduced for a small slice as described in section 13.2. The following windows double up to `query.join.batchsize` (1,000).

**Measured on 13 December 2026.** On the warm 10M RocksDB store, `chain-limit` returned the same ten rows with 13 ranges and 35 cells, down from 67 ranges and 209 cells. The two median pairs were 0.461 → 0.310 ms and 0.500 → 0.269 ms. Unlimited joins retain the original growth schedule. On 17 December 2026, `JoinWindow.forJoin` was extended to walk through `Distinct`, `Reduced`, and `MultiProjection` (still stopping at outer `Join`/`LeftJoin` to avoid extra round trips on selective inner joins): on 1B Accumulo (`b1b_`), `SELECT DISTINCT … LIMIT 10` dropped from `89.8 → 34.1 ms` p50 (2.6× faster) with zero regression on 3-hop (`38.1 → 37.4 ms`) and `OPTIONAL` (`42.6 → 35.3 ms`) `LIMIT 10` queries.

**When it applies:** a join whose right side is a plain statement pattern, maybe under filters, with no `FROM` dataset, no merge join, no change of variable scope and no `query.limit` ([section 13.3](#133-when-a-join-is-batched)). Otherwise RDF4J's own join runs.

**Earlier measurements with a 64-row first window** (join benchmark, 10M)
- `chain-limit` (10 rows): 1,003 lookups became 67; 114 → 19 ms on the Accumulo test cluster, 6.9 → 0.7 ms on RocksDB.
- `type-limit` (100 rows): 2,004 lookups became 260; 164 → 40 ms and 22.6 → 1.6 ms.
- A large join lost nothing: `chain` was 7 % faster, with 16 batch scans instead of 13.

**Cost:** memory for one window's statements, capped by `query.join.prefetchlimit` (100,000 statements). A window over the cap is looked up row by row.

#### 20.2.2 Left-deep joins

**The problem.** RDF4J's join optimizer nests a chain of joins to the right: `Join(a, Join(b, c))`. The inner join is then evaluated once for each row of `a`, each time with a single row on its left. There is nothing to batch: every row of `a` costs a lookup of `b`, and every match of `b` a lookup of `c`.

**The idea.** The same joins nested to the left, `Join(Join(a, b), c)`, give the same rows in the same order: RDF4J evaluates both shapes as the same nested loops. But now every join has all of its rows on the left and one statement pattern on the right, which is the shape batched joins (20.2.1) and entity chains (20.2.3) need.

**How it works:** `LeftDeepJoinOptimizer`, near the end of the optimizer pipeline ([section 12.3](#123-the-optimizer-pipeline)), first runs `ScopeCleaner` and then rotates right-nested joins, keeping the order of their arguments. It leaves alone what RDF4J doesn't evaluate as a nested loop over the left rows: merge joins, changes of variable scope, subqueries, and the join subclasses inference builds.

**Clearing stale `Filter` scope flags (`ScopeCleaner`):** RDF4J's `UnionScopeChangeOptimizer` marks the top of each `UNION` arm (often a `Filter`) as `variableScopeChange=true`, and `FilterOptimizer` preserves that flag when pushing the `Filter` down onto a single `StatementPattern` inside a `Join`. That forced RDF4J's `HashJoinIteration` (and blocked `BatchedJoinStep`), scanning the entire filtered predicate instead of looking up the left rows. When a `Filter` inside a `Join` wraps a non-scope-changing `StatementPattern`, contains no `TupleExpr` (`EXISTS`/`NOT EXISTS`), and references only variables assuredly bound by that `StatementPattern`, bottom-up and top-down evaluation are identical, so `ScopeCleaner` clears `variableScopeChange` before rotating joins.

**Gain:** for every query of three patterns or more, left-deep rotation is what makes the other join optimizations possible. **Measured (10M BSBM Explore `E04`, 19 December 2026, [Phase 8.21](../PERFORMANCE-REVIEW.md#phase-821-bsbm-10m-explore--bi-comparison-and-stale-union-filter-scope-cleanup)):** clearing stale `Filter` scope cut `E04-01` storage reads from `44,307` cells (`bsbm_po` range scans via `HashJoinIteration`) to `35` cells (`bsbm_spo` batched lookups, **1,266× fewer cells**) and dropped PGO native `E04` p50 **30.4× (`27.4 → 0.9 ms`)**, bringing overall BSBM Explore geo-mean from `1.8 → 1.5 ms` (ahead of Oxigraph `1.6 ms` and QLever `13.4 ms`). **Verified:** `LeftDeepJoinOptimizerTest` (self-contained `Filter(SP)` cleared, outer-variable and `EXISTS` filters preserved) + full `tripatha.sail` RocksDB suite (`102` unit + `186` ITs).

#### 20.2.3 Entity prefetch: a chain of joins at once

**The problem.** A query that reads several attributes of each entity has one join, or one OPTIONAL, per attribute:

```sparql
SELECT * WHERE { ?s a ex:Person ; ex:name ?n OPTIONAL { ?s ex:email ?e } }
```

- Batched, each required attribute is one batch scan per window, and the attributes' scans run one after another.
- An OPTIONAL is RDF4J's left join, which isn't batched at all: one lookup per row.

**The idea.** Every one of those lookups depends only on the entity, which the first pattern (the *driver*) binds. So a window's lookups for every attribute can be fetched in one go.

**How it works** (`EntityChain`, `EntityPrefetchStep`):
1. Walking down the left sides of the joins and OPTIONALs, it collects the *links*: each one statement pattern whose subject or object the driver binds on every row, and which uses no variable a link below it binds.
2. For each window of driver rows (up to 64 initially, doubling up to the batch size), it works out every link's lookup for every row, and fetches them all with one prefetch, usually a single batch scan.
3. The links then run as RDF4J's own nested loops over those rows and find their answers in memory. So the rows, and their order, are those of the plan without the prefetch.
4. A window's statements are released when the next window is read. A window over the memory cap is halved and fetched again.

**When it applies:** a chain of two links or more, or a single OPTIONAL; a single join is left to the batched join. A pattern rewritten by inference ends the chain. On by default: `query.join.entityprefetch`, endpoint `tripatha.entity-prefetch`.

**Gain:** one batch per window for the whole chain instead of one per link, and OPTIONALs batched at all.

#### 20.2.4 More lookups in flight (O16)

**The problem.** A batch was read, decoded and matched on the query's own thread, one batch at a time.
- **On one machine,** that thread was the limit. On WatDiv's C3, its CPU was 95 to 99 % of the query's time: matching cells to lookups took about 30 % of it, turning RocksDB's keys back into rows 22 %, decoding statements 11 to 13 %. RocksDB itself took 1 %.
- **On a cluster,** one thread's lookups keep only a fraction of the servers busy. At 500M on the user's cluster, 1,000 lookups in a batch took 2.9 s on one thread and 0.28 s on 16.

**The idea,** in two parts:
1. **Read a batch on several threads.** A batch whose ranges can't overlap (20.2.5 says when) can be cut into chunks, and each chunk read, decoded and matched on a thread of its own: no cell can belong to two chunks.
2. **Fetch the next window ahead.** In an entity chain, while the query thread joins one window, another thread reads the next window's driver rows and fetches their lookups.

**How it works:**
- **Chunks** have at least `query.join.lookupthreadkeys` (256) lookups, so a batch under 512 lookups stays on the query thread. The query thread reads the first chunk, and pool threads read the others, each into a map of its own. The maps are merged once every chunk is done, so no scan outlives the call, even when one fails.
- **One pattern per range:** two lookups of one range can differ only in the object's type or in their graph condition. Read by two chunks, they would return the range's cells twice, so a group keeps one pattern per range.
- **Fetching ahead** keeps the rule that only the query thread holds a batch: it takes the next window's statements when it moves to that window. So at most two windows are in memory, a query that stops in its first window fetches nothing ahead, and closing the query waits for a fetch still running.
- **The trace:** every thread reports to the query's trace.

**Defaults, per backend** (`Capabilities.lookupThreads()`):
- **RocksDB: 4 threads.** 8 gained another 27 % on C3, but one query would then take 8 cores of a server that runs several at once.
- **Accumulo: 16 threads,** measured on the user's cluster.
- **HBase: 1 thread** until measured on a cluster.
- **Fetching ahead** is on wherever there is more than one thread.

**Settings:** `query.join.lookupthreads` (endpoint `tripatha.join-lookup-threads`) and `query.join.prefetchahead` (endpoint `tripatha.join-prefetch-ahead`). The threads come from one shared pool without a bound, so concurrent queries each take theirs, and each adds load to the servers: an endpoint serving many queries at once may want fewer.

**Adaptive lookup sharing on the endpoint (13–14 December 2026).** With `tripatha.adaptive-lookups=true` (section 13.4), the 10M RocksDB mix at 32 clients rose from 278 to 306 requests/s compared with a fixed maximum of four (at 155 requests/s, p99 went from 41 to 78 ms on one host; see [Phase 6](../PERFORMANCE-REVIEW.md#phase-6-experiments)). On the 500M Accumulo cluster (8 tablet servers), it avoided the 16–32 client throughput dip on mixed stars (`1.50` vs `1.07` req/s at 32 clients, half the endpoint RSS, [Phase 8.5](../PERFORMANCE-REVIEW.md#phase-85-concurrent-accumulo-performance)) and improved p95/p99 across every open-loop selective arrival rate (`30–80` req/s, −4.7% to −10.2% p95, and −20% p95 at 32 closed-loop clients, [Phase 8.6](../PERFORMANCE-REVIEW.md#phase-86-selective-suite-m3-and-open-loop-accumulo-concurrency)), so it is enabled by default.

**Measured:**
- **Threads, on one machine:** WatDiv C3 2,371 → 1,189 ms on the native executable (−50 %), C1 −36 %, the complex queries' mean 213.1 → 150.9 ms. On the join benchmark, the lookup-bound queries `star-in`, `class-label` and `class-value-wide` took 41 to 44 % less time.
- **Fetching ahead, on one machine:** C3 987 → 893 ms (−10 %), the complex queries 112.2 → 97.7 ms (−13 %). The query thread's CPU fell most: on `class-value-mid` from 86.9 to 31.0 ms.
- **Accumulo at 500M, on the user's cluster** (1 thread against the new default, 16 threads with fetching ahead): `star-optional` 29.6 → 8.9 s (−70 %), `chain` 31.2 → 11.9 s (−62 %), `star-unused` 29.7 → 15.7 s (−47 %), `chain-unused` 25.0 → 11.9 s (−52 %).
  - 4 threads gave most of that; 16 gained more where a window holds many lookups, as in an entity chain with several links.
  - Fetching ahead changed no time there, but took most of the query thread's CPU off it (`star-optional`: 858 → 319 ms).
  - An earlier run of `star-in` stayed at about 96 s with a limit of 4 or 16 threads. In the [13 December 2026 trial](../PERFORMANCE-REVIEW.md#phase-843-lookup-parallelism-and-merge-selection) the limits gave 30.48 and 27.71 s respectively. The default 256 keys per thread split a full 2,000-key window into seven chunks. At 64 keys per thread it reached the 16-thread cap and ran in 26.07 s, using 15% more client CPU than the default. Turning off prefetch ahead alone gave 28.37 s.

**Cost:** more CPU in total (C3's JVM CPU rose from 1,392 to 1,804 ms while its time halved), and more load on the servers at once.

#### 20.2.5 Less work per looked-up row (O17)

**Hashing a range (13 December 2026).** The store puts the ranges for a batch into a `LinkedHashSet`. `KeyRange.hashCode` combines the byte-array and flag hashes directly in the same order as before, computing a shared row's hash once. It cannot safely cache the result because its byte arrays are exposed. A Java 25 probe of 50,000 closed ranges with 80-byte bounds measured 26.2 → 8.9 ns per hash and 80 → 0 allocated bytes per hash. Full join timings varied across runs.

**The problem.** The profile of C3 (20.2.4) showed the client's work per cell:
- **Deduplication:** every cell read was recorded in a set (statement, graph, qualifier, label, timestamp), so that a cell two overlapping ranges both return counts once.
- **Re-encoding:** to match a cell to its lookup exactly, the object of every cell was encoded again, though the row it came from already held those bytes.
- **Decoding:** a row was scanned several times to find its parts.

**The idea.** Most batches can't hold the same cell twice, so they need no set; and a row can be decoded in one pass.

**How it works:**
- **When ranges can't overlap.** A lookup's range is its bound parts in the table's order, each followed by a delimiter: on `spo`, `s 00 p 00` for `(s, p, ?)` and `s 00 p 00 o 01` for `(s, p, o)`. Stored terms never contain the delimiter bytes. So two ranges overlap only when one lookup's parts are a strict prefix of the other's, as `(s, p, ?)` and `(s, p, o)` with the same subject and predicate are.
  - A group without such a pair is *disjoint*, whatever its lookups' shapes, and skips the set.
  - When no lookup of the group binds an object, it also skips the objects' re-encoding. An entity chain's links, `(s, p, ?)`, are such.
  - Only a group whose lookups bind different numbers of parts is checked pair by pair.
  - A disjoint group is also what can be read on several threads (20.2.4).
- **Rows decoded in one pass.** `WholeRowTripleResolver` finds a row's delimiters in one pass and reads its parts in place: an `spo` row's object and type are already one run. RocksDB's key decoder remembers where a key's escaped bytes are, and doesn't scan it twice (20.5.2).
- **Tried and dropped,** as no faster: escaping a prefix range's start once for both of its ends, and hashing ranges without `Objects.hash`.

**Measured** (WatDiv):
- **The three changes:** C3-01 in-process 2,042 → 1,378 ms (−33 %); on the native executable C3 3,872 → 2,268 ms (−41 %), the complex queries −24 % (263.6 → 200.9 ms), all 100 queries −11 % (3.8 → 3.4 ms). 19 of the 20 templates were 2 to 41 % faster.
- **Batches of several shapes:** C2's batches mix `(s, p, ?)` and `(s, p, Country5)`, and kept the set until the strict-prefix rule above made them disjoint. C2 then went from 126.7 to 79.1 ms (−38 %), L2 from 19.0 to 12.5 ms, the complex queries from 150.9 to 119.0 ms, and all 100 from 3.6 to 2.9 ms.
- **The join benchmark** didn't move beyond noise: on Accumulo its joins wait for the servers, not for the client.

#### 20.2.6 Planning's counter reads together (O27)

**The problem.** To order a query's joins, the planner estimates each pattern's size from one counter ([section 11.2](#112-how-a-patterns-cardinality-is-estimated)), one read per pattern, one after another.
- On RocksDB a read is microseconds.
- On Accumulo and HBase each read is a round trip: 0.4 to 0.65 ms on the Accumulo test cluster, 0.15 to 0.3 ms on HBase's. The median plan took 1.69 ms on Accumulo: 46 % of a single `lookup` query (0.46 of 1.08 ms), and 54 % of `range-number`.

**How it was found.** `FixedCost` (the loader's test sources, and `bench.sh --fixed-cost`) splits a query's time into opening, parsing, preparing, planning with its scans, running and closing.
- **Everything but planning is small:** a request's fixed cost is about 0.13 ms on the native executable and 0.14 ms on the JVM, against Oxigraph's 0.08. The difference is Java's HTTP stack (Tomcat and Spring) against Oxigraph's own server, and nothing there is worth replacing.
- **Small queries, measured the same way,** with 50 warm-up and 500 timed runs, are faster on Tripatha than on Oxigraph: a geometric mean of 1.0 against 1.2 ms. Where Oxigraph is faster (F3, F4, S3, S6) it is the query's own work: building, escaping and hashing the keys of thousands of lookups, where Oxigraph joins integer IDs (the dictionary question of 20.8).
- **So on Accumulo and HBase, planning's reads are the fixed cost.**

**The idea.** Every counter the plan will need is known before ordering starts: read them all in one batch scan.

**How it works:**
1. `RdfCloudTripleStoreEvaluationStatistics.prefetch` runs after the rewrites that change patterns (inference, index search) and before the optimizers that estimate them.
2. Both prefetch and individual estimates use `PatternConstants.counter` to choose the counter and retain its graph. Impossible bindings, unbound `rdf:type` with the push-down rule enabled, and fixed inference patterns need no prefetch.
3. It reads them with one batch scan (`RyaStoreEvalStatsDAO.getCardinalities`).
4. The estimates then read that per-query map. A counter it didn't foresee is read when asked for.

**Setting:** `query.stats.prefetch` (on).

**Regression check on 13 December 2026.** On the same generated 10M RocksDB store, the original planner (`8cf352f`) and the refactored counter selection matched in rows, scans, ranges and cells on all 11 queries tested. For example, `chain-limit` took 3 scans over 13 ranges and read 35 cells. `class-value-wide` took 181 scans over 56,185 ranges and read 353,095 cells. The check compared work done, with no speedup claim.

**Measured:** the median plan went from 1.69 to 1.23 ms on the Accumulo test cluster (−27 %), and from 0.50 to 0.37 ms on HBase's (−26 %), with the same plans and rows. A batch scan costs more than a plain one on the test clusters, so three reads became about one and a half; across a network the saving is larger. RocksDB is unchanged.

#### 20.2.7 Counted patterns: how many, not which (O26)

**The problem.** In `SELECT ?p WHERE { ?p a :Person ; :knows ?f }`, the variable `?f` appears nowhere else. The pattern `?p :knows ?f` chooses nothing the query returns: it only decides how many times each person's row comes back, once per acquaintance. Yet every acquaintance statement was read, sent to the client, decoded and turned into a row. WatDiv's C3 (`SELECT ?v0` over six patterns `?v0 :p ?vN`) has five such patterns.

**The idea.** Ask the store how many statements match each lookup, and repeat the row that many times.

**How it works:**
1. **Which patterns** (`CountedPatternOptimizer`, the last optimizer): a plain pattern on the right of a join or OPTIONAL whose object variable no other part of the query names.
   - "Names" includes every pattern, filter, `BIND`, `VALUES`, projection (`SELECT *` names everything), grouping, ordering, subquery and outside binding.
   - No pattern is counted in a query with `COUNT(DISTINCT *)`, `DESCRIBE`, a `SERVICE`, a dataset or `query.limit`.
2. **Which rows:** a row is counted when its subject, predicate and graph (if the pattern has one) are bound and its object isn't. Other rows are looked up as before: a graph the statements should bind (`GRAPH ?g`), the default graph alone, an object bound from outside. An OPTIONAL whose count is 0 keeps its row once, as without counts.
3. **The batches:** batched joins and entity chains put the counted lookups in the same batches as the others, so counts are held and released like statements.
4. **The store counts** each range (`Store.countRanges`), under the query's labels, graph and time range:
   - **RocksDB,** with native iteration: each key read once, its graph and label found from the key's end, no cell built.
   - **Accumulo,** in its tablet servers: `RangeCountingIterator` returns one entry per range and tablet, the range's last key valued its count. A tablet server that resumes a scan does so after the last key it returned, so nothing is counted twice.
   - **HBase,** in its region servers: `RangeCountEndpoint`, a coprocessor endpoint on every statement table, one call per region and page.
   - **Where that code isn't deployed,** the client counts the cells of a scan, decoding none.
5. **Counted apart only where it saves the read.** Where the store must read the cells to count them, a count of its own is one more round trip for the same cells. So there the counted lookups are read in the same scans as the window's other lookups, and counted from their lists. Where the servers count, the count runs on a lookup thread alongside the window's reads, so it costs no wait.

**Three faults the first measurement found,** all fixed: C3-01 took 1,413 ms with counts against 536 without.
- RocksDB parsed every key from its start to find its graph and label: 62 % of the CPU, on `spo`'s long rows. They are now read from the key's end.
- A window's counts ran on one thread, while the reads they replace ran on four. Large groups are now counted in chunks on the lookup threads.
- Counts made apart where the store reads to count: `star-unused` was 91 % slower on the Accumulo test cluster and 53 % on HBase's (rule 5).

**Why not the counters of section 11:** they leave out counters of 1 and can drift ([section 11.3](#113-approximate-by-design)), and a count that repeats rows must be exact.

**Setting:** `query.join.countunused` (on), endpoint `tripatha.join-count-unused`.

**Measured:**
- **WatDiv C3-01, in-process on RocksDB:** reading every row 536 → 337 ms (−37 %), reading and writing TSV 556 → 283 ms (−49 %), the JVM's CPU 1,833 → 1,005 ms, the same 444,070 rows.
- **WatDiv C3 on the native executable:** 533 → 268 ms, where QLever takes 350. Tripatha has led on C3, and on the complex queries, since.
- **The join benchmark:** within noise on RocksDB, whose counted links have one to three statements per lookup. On Accumulo `star-unused` sends 23 % fewer cells to the client (12,057 → 9,343); on HBase 12 % fewer, and `chain-unused` is 20 % faster (20.7 → 16.6 ms).
- **Live 4-RS Apache HBase 3.0.0 cluster (`hb30_`, 10M triples, Java 25, `VisibilityController`, [Phase 8.23](../PERFORMANCE-REVIEW.md#phase-823-bsbm-o45-fixes--speedups-100m-labelled-hbase-spark-build-and-live-hbase-300-server-side-endpoints)):** `RangeCountEndpoint` loaded natively on `hb30_spo`/`po`/`osp` and executed server-side `Count` RPCs (confirmed via SSE trace), cutting `chain-unused` (260 rows) by **1.20×** (`317.2 → 265.3 ms`) with exact parity; on small low-fanout stars (`star-unused`, 187 driver rows, 231 output rows) the separate `Count` RPC slightly trailed the combined client window scan (`194.5` vs `153.1 ms`).
- **The gain grows with the matches per lookup:** at 10^12 a subject with many statements sends one number instead of all of them.

#### 20.2.8 One range per subject: built, off by default (O21)

**The idea.** A star asks for each of a subject's links as a range of its own (`s 00 p1 00`, `s 00 p2 00`): neighbouring rows of `spo`, yet each one a seek. `star-in` made 2.4 lookups per driver row. Reading the subject's whole range, `s 00`, once would halve the seeks, and the exact matching of 20.2.1 keeps only what each lookup asks for.

**How it works** (`query.join.subjectranges`): in `spo`, a subject asked for by two or more lookups of a batch is read whole. A subject with a million statements would then be read whole for two lookups. So if the batch's subject ranges return more than 64 cells per subject plus 1,024, the batch is read again one range per lookup.

**Why it is off:** it halved the ranges and read about four times the cells.
- **The join benchmark, warm:** `star-in` read 8,799 ranges instead of 17,594, but 103,265 cells instead of 25,445. The Accumulo test cluster was no faster, and RocksDB was 49 to 64 % slower.
- **WatDiv:** C3 doubled. WatDiv's users have more than 64 statements each, so most subjects were read twice.
- **At 500M on the user's cluster, warm:** 2 % faster to 5 % slower, with `star-in` reading 2,234,952 cells instead of 551,264.

**Still open:** on a cold cache a seek is a block read, and a subject's other statements come in the same block. That is untried (20.8).

#### 20.2.9 Checking a required pattern before prefetch (O38)

**Setting.** `query.join.costbasedprefetch` or `tripatha.cost-based-prefetch` on the endpoint. Both default to false. This requires batching, entity prefetch and store statistics with composite counts. The merge thresholds keep their existing meaning.

**Local measurements (2026-12-13).** On RocksDB with 10M generated triples, 312 of 2,532 employees matched the country. [The cost check](#135-entity-prefetch-a-chain-of-joins-at-once) predicted 345 survivors using the class and country counts. With `class-attrs` it deferred the type, label and optional birth date until the country matched. The number of cells read fell from 10,690 to 3,806, and median latency from 13.57 to 9.07 ms. Reversing variant order gave 13.34 to 8.64 ms. Raising the merge ratio to 35 ran slightly faster at 8.50 and 8.36 ms but read 50,657 cells. These costs depend on the backend, data distribution and network. See the [Phase 8.3 results](../PERFORMANCE-REVIEW.md#phase-83-cost-based-prefetch).

**Distributed measurements (2026-12-13).** On [Accumulo at 500M](../PERFORMANCE-REVIEW.md#phase-842-distributed-accumulo-join-trial), the check predicted 7,143 survivors and retained 7,149. It reduced cells read by 40% for `class-3` and 63% for `class-attrs`, but p50 rose from 8.72 to 12.65 s and 9.09 to 12.34 s respectively. The split changes how many keys can be fetched in parallel. Keep the check opt-in pending a test of lookup concurrency and prefetch ahead under load.

**Lookup parallelism at 500M.** In a [separate comparison](../PERFORMANCE-REVIEW.md#phase-843-lookup-parallelism-and-merge-selection) with the check enabled, reducing the keys per thread from 256 to 64 took `class-3` from 13.20 to 8.59 s and `class-attrs` from 12.46 to 8.38 s. The scan counts rose from 201 to 912 and 256 to 946 respectively. Whether that extra concurrency helps with several clients remains open.

#### 20.2.10 Adaptive Accumulo batch scanner threads (O70)

A 100-subject lookup typically runs in windows of 64 and 36, both too small to split into O16 chunks. Within each window, Accumulo's two scanner threads used to contact up to eight tablet servers in successive waves. [Section 13.4](#134-keeping-the-answers-identical) describes how O70 adjusts each scanner using range count, layout and available workers. The layout is a proxy for how many servers a batch can reach. It costs no extra metadata reads. A single predicate such as `o:email` can occupy just two tablets even when subjects span all eight servers.

**Measured on 29 December 2026.** The `b2b_` dataset held 1,999,471,319 triples on eight Accumulo 2.1.6 tablet servers. Java 25 JoinBench rotated four strategies across eight selective query types with 100 anchors, two warm-ups and eight timed runs per type. The anchors varied between runs. All 256 result checks matched, including duplicate bindings. The table shows p50 milliseconds for one reader.

| Query | Fixed 2 (previous) | Fixed 4 | Fixed 8 | Adaptive |
|---|---:|---:|---:|---:|
| `sel-lookup` | 130.2 | 80.7 | 53.1 | 51.1 |
| `sel-email` | 67.6 | 63.7 | 66.1 | 63.2 |
| `sel-star` | 167.6 | 95.5 | 71.9 | 66.7 |
| `sel-friends` | 353.4 | 199.9 | 144.8 | 145.8 |
| `sel-chain` | 309.1 | 195.6 | 154.7 | 159.9 |
| `sel-email-employer` | 260.3 | 212.6 | 168.8 | 162.5 |
| `sel-unused` | 189.9 | 119.2 | 105.0 | 79.0 |
| `sel-class` | 112.8 | 77.8 | 53.6 | 59.6 |
| **Geometric mean** | **175.5** | **118.1** | **92.5** | **88.7** |

A separate replay with eight concurrent Sail readers sharing one store used the same 64 inputs. After 16 warm-ups per strategy, four rounds shuffled the inputs and rotated the strategy order. All 1,024 timed requests matched the reference signatures. Timing included signature computation.

| Scanner threads | Queries/s | p50 ms | p95 ms |
|---|---:|---:|---:|
| Fixed 2 | 43.1 | 134.3 | 302.1 |
| Fixed 4 | 54.6 | 110.3 | 276.0 |
| Fixed 8 | 60.8 | 105.1 | 236.8 |
| Adaptive | 63.9 | 100.6 | 226.9 |

Against fixed two, adaptive reduced the geometric mean by 49% and raised throughput by 48%. The cost is up to 48 extra client workers per store. The short trials do not establish a consistent advantage over fixed eight or predict HTTP performance at higher concurrency. An earlier attempt timed out during reference verification and was excluded.

To repeat the single-reader comparison on this prepared store, use the loader's usual Accumulo client properties and password environment variable.

```bash
tripatha.loader/bench.sh --build --backend accumulo --accumulo-properties "$CLIENT_PROPERTIES" \
  --table-prefix b2b_ --triples 2B --entity-index --entity-shards 16 \
  --suite selective --regression --warmup 2 --runs 8 --timeout 45 \
  --variant previous:query.numthreads=2 --variant four:query.numthreads=4 \
  --variant eight:query.numthreads=8 --variant adaptive:
```

**HTTP concurrency (O70b).** Three local read-only Spring Boot JVMs (12 active processors and 2,500 MiB heap each, result cache disabled) queried the same eight-server store. We ran one setting at a time, rotating both setting and client order over three rounds. Each trial used 64 warm-ups and 192 closed-loop requests, cycling through the first generated selective lookup, email, star, friends, chain, email-employer, unused and class queries. The `bench-http.py` driver checked columns and sorted TSV rows including duplicates against a common reference on every response (`--verify-results`). All 5,184 timed responses matched. Each cell gives total requests per second and pooled p95 latency in milliseconds.

| Clients | Fixed 2 | Adaptive | Fixed 4 |
|---:|---:|---:|---:|
| 16 | 84.84 / 327 | 92.62 / 313 | 100.05 / 286 |
| 32 | 102.70 / 542 | 105.21 / 544 | 106.80 / 568 |
| 64 | 107.12 / 989 | 108.91 / 1,036 | 107.80 / 1,017 |

At 16 clients, fixed four led in all three rounds. At 64 clients the throughput spread was under 2% and fixed two had the lowest pooled p95. An earlier two-round comparison at 64 gave 106 vs 112 requests/s for fixed two vs adaptive, both near 990 ms p95. Keep the existing worker budget. For this mix, moving from 32 to 64 clients nearly doubled p95 for little additional throughput. Test a concurrency limit near 32 before increasing scanner threads.

### 20.3 Reading only what the query needs

A filter, an index or a counter can tell, before anything is read, which statements a query could keep. The entries of this section read only those, or nothing at all, and leave the exact decision to the query.

#### 20.3.1 One table per pattern

The base of the design ([sections 7](#7-storage-layout) and [8](#8-from-a-triple-pattern-to-a-range-scan)):
- **Three copies:** every statement is written three times, into `spo`, `po` and `osp`, whose rows begin with its subject, its predicate and its object respectively.
- **One range per pattern:** whatever parts a pattern knows, one of the three tables keeps all its matches next to each other. So a pattern is one seek and a sequential read, never a filtered scan of the store.
- **Cost:** the three copies, about 21 bytes per triple each on disk after compression (at 500M).

#### 20.3.2 Statistics for the join order

Also part of the base ([section 11](#11-statistics-and-join-ordering)):
- **The counters:** every write adds 1, and every delete −1, to counters per subject, predicate, object and pair. The store sums them itself: Accumulo's `SummingCombiner`, HBase's coprocessor (20.6.2), RocksDB's merge operator.
- **Their use:** RDF4J's join optimizer reads them to run the most selective patterns first. Each pattern's estimate is one exact counter read, whatever the store's size.
- **A missing counter reads as 1,** which the loading optimizations of 20.6 rely on.
- **Cost:** the `eval` table, 19 bytes per triple at 500M, after 20.6.1 and 20.6.4.

#### 20.3.3 The object's type as a row suffix (O20)

**The problem.** A lookup with a bound object scans a range that ignores the object's type: the string `"800000012a"` and the integer `42` have the same data bytes ([section 8.2](#82-what-the-scan-adds-on-top-of-the-range)). So the scan must keep only the rows that end in the object's type suffix.
- That check was a regular expression with three open groups (`.*`), matched against a new `String` per cell. It was 44 % of `count-class`'s CPU on RocksDB, and work on the tablet servers on Accumulo.
- Datatype IRIs were also pasted into the expression unquoted, so a `.` in a custom datatype's IRI matched any character: a bug.

**The idea.** The type is always the end of the row, so the check is only "the row ends with these bytes".

**How it works:** the query engine sets `ScanSpec.rowSuffix` when the type is the only condition on the row.
- **RocksDB** compares the bytes.
- **Accumulo and HBase,** whose server-side filters take an expression, get the linear `[\s\S]*` followed by the quoted suffix, which the server matches without backtracking. On Accumulo it is a `RegExFilter` at priority 11, named `ri`.

**Measured** with 20.5.2, on RocksDB: range scans 23 to 31 % faster, joins 13 to 19 %, `count-class` 71 → 25 ms. On Accumulo it saves tablet-server CPU per checked cell, which wasn't measured on its own.

#### 20.3.4 `STRSTARTS` as a prefix range (O13)

**The problem.** `?p :sku ?s FILTER(STRSTARTS(?s, "SKU-AB"))` read every `:sku` statement for the filter to keep a few.

**The idea.** Within one predicate, `po` sorts the statements by their object. Strings, plain or language-tagged, are stored as their text first. So every string that starts with `SKU-AB` is in one range.

**How it works** (`ObjectPrefixSource`):
- **The pattern:** a variable subject and object, with an IRI predicate (a range of `po`) or a variable one (a range of `osp`).
- **The filter:** above the pattern, reached through joins and filters only, with a conjunct `STRSTARTS(?o, "constant")`.
- **The read:** only the objects that start with the prefix, with no type check, so both kinds of string come in one scan. The filter stays, and decides every row.

**Why the answers can't change:** every match is inside the range. Every other value (numbers, dates, IRIs, triple terms) makes `STRSTARTS` an error, which a filter reads as false. Not `STRSTARTS(STR(?o), …)`: `STR(42)` is `"42"`, but numbers are stored in an encoding of their own, outside the range.

**Setting:** `query.prefixranges` (on).

**Measured** (join benchmark, 10M): `prefix` read 522 cells instead of 133,579; 92 → 0.7 ms on RocksDB and 72 → 2.2 ms on the Accumulo test cluster.

**Interaction with O7b** (2026-12-12, RocksDB 10M, Java 25, 4 warm-ups and 12 timed runs). At `0afa3c1` the default plan hid the prefix and took 57.75 ms for 521 rows, reading 133,579 cells. With prefix precedence restored, the default took 0.75 ms for those 521 rows, reading 522 cells. In the same run, turning both prefix ranges and single-pattern rewriting off took 56.04 ms and 133,579 cells. Timings are local medians and background tests were running.

#### 20.3.5 Comparisons as value ranges (O14)

**The problem.** `?obs :hasResult ?v FILTER(?v > 60)` read every `:hasResult` statement for the filter to keep a few. `range-date`, a one-hour window of dates, read 240,443 cells for 5 rows, and RDF4J parsing every date for the filter took 27 to 32 % of its CPU.

**The idea.** For seven datatypes (`xsd:int`, `short`, `long`, `integer`, `double`, `float` and `dateTime`) the stored encoding sorts like the values ([section 7.3](#73-value-encoding)). So within one predicate and one datatype, the values above 60 are one range of `po`.

**What it needs: the datatypes a predicate's objects use.** SPARQL compares numbers across datatypes, so the scan needs one range per datatype the predicate uses, and a missed datatype would lose answers. Nothing told them apart: the type ends the `po` row, after the subject, and the counters can be turned off. So:
- **Datatype markers:** every `add` writes one `eval` cell per predicate, datatype and label (family `t`), whether statistics are on or not. Only a purge removes them, and a reader sees only the markers of statements it may see.
- **Trusted only when complete:** a store created by code that writes them is flagged in `ns`, with storage version 1.1.0, and a DAO refuses to write to a store newer than itself, so older code can't add statements without their markers ([section 9.5](#95-opening-a-store)). An older store is never narrowed. This was decided on 2026-11-16: the target workload's value conditions need it.

**How it works** (`ValueRangeOptimizer`, before join ordering):
- **The pattern:** a plain pattern with a variable subject, an IRI predicate and the compared variable as its object.
- **The conditions:** `<`, `<=`, `>`, `>=` or `=` with a constant number or `xsd:dateTime`, in a filter above the pattern (through joins, unions, and the left side of OPTIONAL and MINUS).
- **The datatypes:** every one the markers report must sort like its values and be comparable with the constants.
- **The read:** one range per datatype, from `p 00 start` to `p 00 stop`, with the type check of 20.3.3. The filter stays.
- **Bounds are supersets on purpose:**
  - widened past RDF4J's rounding when it compares across numeric types (the long 2^60 + 100 equals the double 2^60);
  - open past `INF`, to keep NaN, which RDF4J puts above every number;
  - a second wider either side for date-times;
  - no narrowing at all for `xsd:byte`, which doesn't sort like its values, or for a range open at both ends, which would cost a whole scan;
  - never for `xsd:decimal`, `xsd:date` or other datatypes stored as text.

**Setting:** `query.valueranges` (on). Never with `query.limit`, the hashed row layout or row regular expressions.

**Measured** (10M, ranges off and on):

| Query | RocksDB | Accumulo | HBase | Cells |
|---|---|---|---|---|
| `range-number` (`xsd:long`, 387 of about 26,900 values) | 22.7 → 1.1 ms | 27.7 → 5.4 ms | 37.3 → 4.5 ms | 26,917 → 390 |
| `range-date` (a one-hour window, 5 of 240,441) | 293 → 1.1 ms | 196 → 5.4 ms | 242 → 3.3 ms | 240,443 → 8 |
| `class-value` (a star with `hasResult > 60`) | 606 → 12.5 ms | 3,964 → 151 ms | 1,268 → 26.9 ms | 352,790 → 2,068 |

A selective condition now drives its star: `class-value` reads the results above 60 (about 925 cells) and looks up their property and type, 1,849 lookups instead of 56,178, 26 times faster on Accumulo. Range queries are 5 to 36 times faster on Accumulo.

**Disjoint-datatype pruning (2026-12-25):** `ValueRanges.Bounds.ranges` now skips datatypes provably non-comparable with the filter's family (e.g. `xsd:string`, `rdf:langString`, `xsd:boolean`, `xsd:anyURI`, and cross-family temporal/numeric XSD types, while staying conservative on unknown types, `xsd:decimal`, `""` fallback markers, and `xsd:date` vs `xsd:dateTime`). Mixed string+numeric predicates now narrow their numeric ranges instead of falling back to a full scan, and predicates whose objects hold only disjoint types produce an empty `ValueRangePattern` (driving the join first with zero storage scans). Measured on WatDiv SF1000 (`109.1M` statements, `A09-range-sort` filtering `gr:price` strings with numeric bounds): **`159.6 → 0.9 ms` (177× faster)**, verified by `ValueRangesTest` and `ValueRangeIT`.

**Cost:** one more `eval` cell per single-statement insert, and nearly nothing in bulk (about 45 predicates times one or two datatypes per call on the loader's data); one marker read per predicate and query.

#### 20.3.6 A counted estimate for a value range (O25)

**The problem.** The planner needs a value range's size to decide whether it drives its join. A fixed tenth of the predicate suited a selective condition, and misled a condition most values pass. `class-value-wide` (`hasResult > 0`, which 91 % of the values pass) was driven by its range: 437,101 lookups, 8.2 times slower than without ranges on Accumulo, 4.1 times on RocksDB and 3.6 on HBase.

**The idea.** Count the range's cells, which is cheap without decoding, when its pattern is in a join. A range at least as long as the join's shortest other pattern won't drive it, so the count can stop there.

**How it works** (`RyaStoreQueryEngine.countValueRanges`):
- **The count:** the range's cells under the query's labels, up to the estimate of the shortest other pattern of the join, and at most `query.valueranges.count` (1,000,000).
- **The estimate:** below the cap, the count; at the cap, as if the pattern weren't narrowed (at least the cap).
- **Not counted:** a pattern on its own, which has no join order to decide. A cap of 0 gives back the fixed tenth.

**A fixed cap of 10,000** was used until 2026-11-18. At 100M, `class-value-int`'s range held tens of thousands of cells, passed it, and lost its plan: 510 ms against 224 with the relative cap. At 10M the relative cap also gave `class-value-mid` (`hasResult > 40`) its range plan, 39 % faster on RocksDB and 12 % on Accumulo.

**Measured:** `class-value-wide` is back within 1 to 6 % of the plan without ranges, and the selective stars keep their gains. A condition most values pass pays 1 to 7.5 % for the longer count.

**At scale:** the cap of a million cells misplans `class-value-mid` from 500M on, and a count that reaches it streams a million cells to the client. Histograms can avoid that scan (O36, section 20.3.10).

**At 10^12** a ceiling of a million cells is too few for ranges of billions (20.8).

#### 20.3.7 Text and geo indexes

([section 15](#15-text-and-geo-search).) Without an index, `FILTER(text:matches(?label, "colosseo"))` reads every label of the store.
- **The indexes:** the optional text index holds one entry per word of each string, and the geo index the geohash cells that cover each shape (`index.text`, `index.geo`).
- **The search:** a search filter reads its candidates from the index and resolves each against `spo` under the query's labels. The filter stays, and decides.
- **Cost:** the text index is the largest table, 40.6 bytes per triple at 500M, nearly twice a statement table.

#### 20.3.8 Text planning from posting counts (O6)

**The problem.** An `AND` of words is driven by its rarest word: its entries are streamed and checked against the others. The planner sized a word by reading up to 1,000 of its entries, so every word with more looked the same. An `AND` of a common word and a rarer one, both above 1,000, was driven by whichever came first. At 10^12, a list of billions would be streamed to check a few thousand.

**The idea.** Keep a count of each word's entries (its *postings*), as a counter.

**How it works:**
- **The table:** `textcount`, one counter per word, predicate and label, +1 per posting written and −1 per posting deleted.
- **Kept by every write path:** the DAO's writes (summed per call), the bulk build and the rebuild job (summed in their files). They are kept apart from the postings: a rebuild's replay re-applies postings, and counts made with them would double.
- **The planner** still reads up to 1,000 entries first. A word past them is sized by its count, and at least 1,000, so a stale low count never beats a small word.
- **Read only when complete:** an `ns` record holds the text index's definition when the counts cover it (a store created with the index, or a rebuild that counted). A redefinition drops it.
- **Drift is tolerated,** as for every counter: the counts only steer the plan.
- **No storage-version raise:** older code writing to the store leaves the counts low, which the floor of 1,000 bounds.
- **An account without read access** to the table plans as before.

**Setting:** `query.textcounts` (on).

**Measured** on `text-and` (the most common word of the comments, and one about 20 times rarer, both above 1,000):
- RocksDB 10M: 291.5 → 112.3 ms, 161,061 → 23,476 cells;
- Accumulo test cluster 3M: 270.6 → 212.5 ms, 49,846 → 8,337 cells.

**Cost:** the load 8 % slower (RocksDB 10M, one run each), and a table of 0.4 % of the store.

#### 20.3.9 Approximate counts from the counters (O8)

**The problem.** An exact count reads what it counts. A class of 53,000 members counted in the store takes 12 ms; a class of billions at 10^12 reads billions of keys, however parallel.

**The idea.** The counters already hold the answer, approximately.

**How it works** (namespace `urn:tripatha:stats#`):
- `?g stats:approxSize ?n`: each named graph's statements, the sum of its per-graph predicate counters.
- `?c stats:approxInstances ?n`: each class's `rdf:type` statements, its predicate-object counter.
- `?p stats:approxTriples ?n`: each predicate's statements, its predicate counter.
- `ApproxCountOptimizer` replaces such a pattern with an in-memory pattern of the answers, before inference. With a constant subject, one counter row is read.
- **Approximate:** the counts drift as every counter does ([section 11.3](#113-approximate-by-design)), but these families never leave out counters of 1. Read under the query's labels, without inference.

**Measured** (`count-class`, exact and counted in the store, against `approx-class`):
- RocksDB 10M: 12.4 ms and 53,432 cells → 0.4 ms and 1 cell;
- Accumulo test cluster 3M: 12.7 → 1.2 ms; HBase 3M: 14.1 → 0.9 ms;
- Accumulo at 500M, the user's cluster: 5.1 s and 2,671,566 cells → 28 ms.

The exact count grows with the class and the counter read doesn't, so at 10^12 the gap is the size of the class.

#### 20.3.10 Value-range estimates from histograms (O36)

**The problem.** O25 (20.3.6) counts a value range's cells up to the shortest other pattern and at most `query.valueranges.count` (1,000,000). At 500M–10^12 triples that cap misplans ranges between 1M and the shortest peer (`class-value-mid` from 500M on, `class-value` and `class-value-int` at 1T), and reaching the cap streams a million cells to the client.

**The idea.** Keep per-predicate, per-datatype histograms in `eval`, read in the same scan as the datatype markers, and use them above the counting cap.

**How it works:**
- **Cells** (`ValueHistograms`): in `eval`, row = predicate IRI, family `h`, qualifier = `<datatypeIRI> 0x01 <sortableBucketKey>` (uses `0x01` because HBase and RocksDB forbid `0x00` inside column qualifiers), the statement's visibility label, and a counter delta (+1 on add, −1 on delete).
- **Buckets** (definition `v1:double16,datetime-day`), computed from the stored value alone so deletes recompute the exact bucket:
  - numeric types (`xsd:int`, `short`, `long`, `integer`, `double`, `float`): top 16 bits of the order-preserving IEEE 754 double bits (sign + exponent + 4 mantissa bits = 16 buckets/octave; `-INF`, `+INF` and `NaN` get dedicated end buckets `000f`, `fff0`, `fff8`). Within a partial bucket, integer types spread over whole numbers (exact on point masses like `rating` 1..5); floats/doubles interpolate linearly.
  - `xsd:dateTime`: UTC epoch day (`day ^ Integer.MIN_VALUE` as 8 hex digits).
- **Writing:** `RyaStoreDAO` sums deltas per call in `add` and `deleteMatches` (when statistics are on) and clears `h` on `dropGraph()` of all graphs. The bulk build and Spark build capture them through the DAO; `BulkBuild.leftOut` never drops `h` 1-counters.
- **Reading:** `DatatypeMarkers.read` fetches family `t` and (only for joined patterns, when the store's `ns` record `valueranges.histograms` matches `ValueHistograms.DEFINITION` and `query.valueranges.histograms` is on) family `h` in one scan of `eval` — zero extra round trips (`PlanningReadsIT`).
- **Planning reads.** `RangePlanningReads` caches metadata per predicate for a single query. A marker-only read may be upgraded once to include a histogram. The cache remembers an unavailable histogram. A count key comprises the predicate, ordered ranges and cap.
- **Whole-predicate shortcut (13 December 2026).** When the prefetched predicate count fits the cap (section 12.9), skip the histogram and use the capped count. On the 10M RocksDB store a narrow employee-count filter joined to labels read 18 cells instead of 171 in the same five scans. The two median pairs were 0.726 → 0.589 ms and 0.734 → 0.587 ms. The wide observation query still read 353,095 cells in all four trials.
- **Two-stage estimate.** `ValueRangeOptimizer` plans a replacement before editing the tree. `RangeEstimate` records exactly one of three alternatives for `ValueRangePattern` (uncounted, capped count or histogram). For eligible joins, compute the histogram estimate together with its strict upper bound (`maxCells`, counting 100 % of every overlapping bucket). Above `cap` (`cells > cap`), or when the worst-case upper bound is strictly below `cap` (`maxCells < cap`, added 2026-12-18), use the histogram estimate directly without scanning `po` (skipping redundant planning counts on narrow ranges: on 10M RocksDB `class-value-mid` planning entries fell `22,283 → 308`; on 1B `b1b_` total cells fell `300,204 → 207,793` (-30.8 %, `11.49 → 10.86 s` p50) on `class-value` and `673,037 → 405,992` (-39.7 %) on `class-value-int`). Only when an overlapping boundary bucket straddles `cap` (`cells <= cap <= maxCells`, such as a burst inside a single day bucket) does O25's capped count run.
- **Old stores & backfill:** no storage-version bump; stores without `valueranges.histograms` fall back to O25's capped count. `RyaStoreDAO.backfillValueHistograms()` coordinates the flush and completion marker. `HistogramBackfill` rebuilds `h` by scanning `po` for predicates with tracked datatype markers.

**Setting:** `query.valueranges.histograms` (on).

**Planning cost on the 10M RocksDB store (2026-12-13).** The [Phase 8 probes](../PERFORMANCE-REVIEW.md#range-selection) show when this read pays for itself. For `class-value` the planner read 304 histogram entries and still counted 924 candidate cells. For `class-value-wide` the estimate of 218,566 exceeded the 56,173 cap and saved 55,869 planning entries after the histogram read. The separate filter returned 218,548 rows.

**Planner refactor measurements (2026-12-12).** On RocksDB 10M, Java 25, `JoinBench` alternated defaults and `query.valueranges.histograms=false` for four warm-ups and twelve timed runs per variant. All twelve before/after comparisons had identical row, scan, range and cell counts. Medians in milliseconds follow.

| Query | Default before | Default after | Histograms off after |
|---|---:|---:|---:|
| `range-number` | 1.27 | 1.31 | 1.20 |
| `range-date` | 1.23 | 1.21 | 1.24 |
| `class-value` | 7.15 | 7.24 | 6.80 |
| `class-value-int` | 10.68 | 10.78 | 10.64 |
| `class-value-mid` | 79.39 | 79.21 | 79.89 |
| `class-value-wide` | 126.83 | 128.87 | 148.12 |

These measurements show similar times across the refactor. The broad range read 353,095 cells with histograms and 408,964 without them. The narrower `class-value` lookup read 304 extra cells for the histogram. `RangePlanningReadsTest` verifies that two histogram requests following a marker-only read perform two metadata reads total even when the histogram is unavailable. The previous condition performed three.

**Planning overhead.** A separate Java 25 probe built and optimized two joined patterns on the same integer predicate with no histogram, using an in-memory test double. Each run built a fresh query tree and optimizer. Across two JVMs per version, with 300,000 warm-up iterations and seven timed batches of 40,000 per JVM, the median per plan went from 10,212 to 10,232 allocated bytes, 977 to 999 ns of query-thread CPU and 1,001 to 1,039 ns of wall time. These small differences vary between JVMs. The measurable change in work was two metadata calls falling to one, with one capped count in both cases. This probe excludes network and storage costs.

**500M and 1B Accumulo cluster measurements (2026-12-14 & 2026-12-16, [Phase 8.7](../PERFORMANCE-REVIEW.md#phase-87-value-range-histograms-o36-on-500m-accumulo), [Phase 8.9](../PERFORMANCE-REVIEW.md#phase-89-1b-accumulo-spark-load-m3-500m--1b-scaling-and-o36-histograms)).** Backfilling `b500m_` (8 tablet servers) via `backfillValueHistograms()` took 940.5 s. On `class-value-mid` (`?v > 40`, 265,142 rows), planning entries dropped from 1,000,004 to 316, the histogram estimate (1,098,321 < 2.91M `observedProperty`) flipped the plan from `SubjectMergeJoin` to driving from `ValueRangePattern` + prefetch, and total work dropped from 6,814,932 to 2,460,814 cells (**222.2 s vs 439.3 s p50, 1.98× faster**). On `class-value-wide`, planning entries dropped from 1,000,004 to 316 while keeping `SubjectMergeJoin` (5,815,244 vs 6,814,932 cells). Below-cap `class-value` (6.17 vs 6.22 s) and `class-value-int` (15.85 vs 16.08 s) were unchanged. At **1B** (`b1b_`, histograms built inline by Spark), `class-value-mid` (532,897 rows) again dropped planning entries to **317** (histogram estimate `2,196,076` < `5.83M` `observedProperty`) and completed cleanly (`4.92M` entries), whereas `nohist` timed out at 900 s; below-cap `class-value` (22,202 rows) and `class-value-int` (21,334 rows) remained unchanged.

**Verified:** `ValueHistogramsTest` (ordering, accuracy within 1.5% on continuous ranges, exact integer point masses, NaN/Inf, dateTime windows), `ValueRangeIT` (with/without histograms, visibility labels, backfill on RocksDB and Accumulo), `PlanningReadsIT`, `BulkBuildLeftOutTest`, `LoaderIT` (bulk vs load cell-by-cell), and `SparkBuildIT` (Spark build vs load cell-by-cell, `h` included). Cluster measurements at 1B remain under open questions below.

#### 20.3.11 Broad text and geo search (O43)

**The problem.** Selective index searches (`text`, 78 rows) return in milliseconds, but broad full-text `AND` (`text-and`, 7,028 rows at 10M / ~700K at 1B) and bounding-box geo queries (`geo`, 13,432 rows at 10M / ~1.34M at 1B) hit four compounding bottlenecks:
1. `IndexSearcher.intersect` always verified other large `Word` operands with fixed 1,000-key point probes on 4 threads (omitting the graph column-family filter), firing hundreds of thousands of random point lookups on `b1b_text`.
2. `IndexSearcher.resolveChunk` fetched `spo` in synchronous 1,000-candidate batches on `conf.getNumThreads()` (default 2, single-threaded on RocksDB), in raw geohash order for `geo` (scattering lookups across all tablets/regions), and called `MessageDigest.getInstance("SHA-256")` on every statement.
3. Exact filter verification on every candidate spent 77% of `text-and` CPU in `TextAnalyzer` (`Character.UnicodeScript.of` binary-searching the script table for every ASCII character, plus three `Normalizer.normalize` passes and per-row `HashSet` construction in `TextQuery.matches`).
4. RDF4J's stock `GeometricRelationFunction` re-parsed the constant WKT polygon and built a fresh JTS `RelateOp` `GeometryGraph` on every candidate row (~50% of `geo` CPU).

**How it works:**
- **Sorted merge for comparable `AND` words (`IndexSearcher.mergeSorted` & `O66a` parallel subject-sliced merge):** every single-word `termRange` scan returns `DocKey`s in strict ascending unsigned UTF-8 key order `(predicate, subject, objectHash, graph, qualifier)`. When the driver and peer large `Word` operands have finite posting counts (`TextCounts`, O6) within `query.join.mergeratio` (`Capabilities.lookupCost()`: 8 RocksDB, 20 HBase, 35 Accumulo), `IndexSearcher` intersects them in a streaming sorted merge with zero point lookups. When the predicate is known, rows are unhashed, and the driver estimate reaches `query.join.mergesingle`, `O66a` slices every merged word at `spo`'s split points (`IndexKeys.termSubjectRange`, up to `max(query.join.mergeslices, lookupThreads)` unless `query.join.mergeslices` is set explicitly), opens all slice scanners on the query thread for tracing/cancellation, runs `mergeSorted` per slice on `LOOKUP_THREADS`, and feeds one shared bounded queue so every tserver stays busy concurrently during both the text merge and `spo` resolution. More skewed operands still probe, with `spec()` graph filters, `lookupThreads` parallelism (chunked on RocksDB), and chunks growing `1,000 → 4,000`.
- **Subject-sorted parallel `spo` resolution with prefetch-ahead (`IndexSearcher`):** candidate chunks grow 4× from `256` (preserving low `LIMIT` latency) to `16,384`, sort unique `(subject, predicate)` patterns for `spo` locality, split across `query.join.lookupthreads` (reusing one `SHA-256` `MessageDigest` per slice), and resolve chunk *k+1* asynchronously ahead of filter evaluation when `query.join.prefetchahead` is on. All open scanners are tracked for immediate cross-thread cancellation on timeout or early close.
- **ASCII fast paths in `TextAnalyzer` & `TextQuery`:** `isSingleCharacterWord` skips `UnicodeScript.of` below `U+3000`; `TextAnalyzer.tokens` uses a single-pass ASCII path; `TextQuery.matches` evaluates flat `Term` / `And(Term…)` / `Or(Term…)` over pure ASCII without allocating token lists or `HashSet`s, falling back to the full Unicode path on any code unit `>= 0x80` (`TextAnalyzer.VERSION` unchanged).
- **Covering unused-object text search (`O66c`):** when a `text:matches` query is exact in the text index (`TextCandidates.isExact` — only `Term`/`And`/`Or`, no phrases, prefixes, or `NOT`) and the object variable is bounded by a `Projection` and unused anywhere outside the pattern and its exact `text:matches` filter(s), `IndexSearchOptimizer` attaches a `syntheticMatch` string containing every word in `candidates`. Whenever `conf.getTtl() == null` (both unlabelled and labelled queries), `IndexSearcher.textCovering` emits synthetic statements directly from the text index's `DocKey` stream with zero `spo` point lookups — carrying each cell's visibility in `DocKey` (compared last in `IndexKeys.compareDocKey`, matching Accumulo/HBase/RocksDB key order) so multi-visibility `AND` merges and probes preserve exact per-visibility bag multiplicity (while keeping the `Filter` intact for bound-subject fallbacks and TTL queries).
- **Covering geo index (`O66b`, `geo/3;s2;covering`):** `GeoIndex.puts` stores the UTF-8 WKT literal inline in the geo index cell value up to `GeoIndex.MAX_INLINE_WKT_BYTES = 1024` (leaving huge polygons with an empty value). When `conf.getTtl() == null`, `IndexSearcher.geoCovering` emits inline-WKT cells directly as `RyaStatement`s without `spo` point lookups, skips the deduplication `HashSet` for single-cell level-20 `POINT` literals (`isSingleCellPoint`), deduplicates multi-cell geometries by `(DocKey, visibility)` to preserve bag semantics across visibilities, and falls back to batched `spo` resolution for any empty-value cell (huge polygons or legacy entries).
- **Prepared constant-shape GeoSPARQL filters (`PreparedGeoFunction`, `RyaEvaluationStrategy.prepare(FunctionCall)`):** for `geof:sfWithin`, `sfContains`, `sfIntersects`, and `sfDisjoint` with one constant `geo:wktLiteral`, compiles the constant geometry once per query with JTS `PreparedGeometryFactory.prepare` and fast-parses plain `POINT(lon lat)` literals strictly inside `(-180, 180) × [-90, 90]`, falling back to Spatial4j's `WKTReader` for all other shapes and dateline boundaries.

**Measured (10M RocksDB, Java 25, 3 warm-ups + 10 timed runs, identical row/range/cell counts):**

| Query | Rows | Before p50 (ms) | After p50 (ms) | Delta | Query CPU before → after (ms) |
|---|---:|---:|---:|---:|---:|
| `text` | 78 | 2.3 | **2.1** | **−10 %** | 2.3 → 2.1 |
| `text-and` | 7,028 | 114.9 | **37.0** | **−68 % (3.1×)** | 112.5 → **12.9** (−89 %) |
| `geo` | 13,432 | 133.1 | **63.2** | **−53 % (2.1×)** | 131.9 → **14.4** (−89 %) |

With `query.join.mergeratio=35` (Accumulo's default `lookupCost`) on 10M RocksDB, `text-and` switches to sorted merge (`14,447 → 7,035` ranges, zero point probes), while at RocksDB's `lookupCost=8` the 20:1 ratio stays on parallel probing (`37.0` vs `91.2 ms`). Adding `O66b` (covering `geo/3;s2`) and `O66c` (covering unused-object text) on 10M RocksDB further cut `geo` (`13,432` rows) **`63.2 → 24.0 ms`** (**2.63×**, `2` scans, `92` ranges) and `text-and` (`7,028` rows) **`37.0 → 22.1 ms`** (**1.67×**).

**Measured (10M 8-RS HBase 2.6.6 cluster `hbo43_`, 2 warm-ups + 5 timed runs, [Phase 8.20](../PERFORMANCE-REVIEW.md#phase-820-atomic-table-pre-splitting-on-hbaseaccumulo-accumulo-summingcombiner-creation-fix-and-broad-textgeo-search-optimizations-o43)):**
- `geo` (13,432 rows): **`3,085.5 ms` (Phase 8.19) → `535.7 ms` (−82.6 %, 5.8× faster)**; query CPU **`232.4 → 15.3 ms` (15.2× less)**; JVM CPU `685.8 → 259.7 ms`. Even against the `single` variant (`1,291.4 ms`, already carrying `PreparedGeoFunction` + 16K sorted batches), parallel chunks + prefetch-ahead cut latency 2.4×.
- `text-and` (7,028 rows): at HBase's `lookupCost=20`, sorted merge activates automatically (`14,447 → 7,035` ranges, zero point probes), cutting latency from `2,135.7 ms` (`single`, 3.2×) and `1,335.2 ms` (`probe4t` with `mergeratio=0`, **2.05× from sorted merge alone**) down to **`649.8–666.1 ms`** (`12.6–13.4 ms` query CPU).
- `text` (78 rows): `82.8 ms` (Phase 8.19) → **`72.0 ms`** (−13 %).

**Measured (10M 4-RS Stackable HBase 2.6.6 vs Stackable HBase 3.0.0 on the exact same `hb68_` store, `VisibilityController` active, `gz`, `O66a/b/c` + `O68a`, 2 warm-ups + 5 timed runs; `2.06 GB` total on disk, `hb68_geo` `25 MB`, `hb68_po` `25` regions, `500`-entity verify `0` missing / `0` unexpected / `0` counter mismatches):**
- `geo` (`13,432` rows, `O66b` covering `geo/3;s2;covering`): **`128.6 ms` p50** (`2` scans, `92` ranges, `27,669` cells, zero `spo` lookups) — **4.17× faster than `O43` on 8 RS (`535.7 ms`)** and **24.0× faster than Phase 8.19 (`3,085.5 ms`)** on half the RegionServers.
- `text-and` (`7,028` rows, `O66a + O66c` covering unused-object text): **`543.9–558.3 ms` p50** (**`9` scans**, **`9` ranges**, `154,405` cells, zero `spo` lookups) vs **`1,202.5 ms`** (`7,421` ranges) in `probe` mode (**2.21× faster**, **824× fewer ranges**), and faster than `O43` on 8 RS (`649.8 ms`, `7,035` ranges) on half the RegionServers.
- Upgrading the same 4-RS cluster from HBase 2.6.6 (client fallback) to **Stackable HBase 3.0.0** (server-side `IntersectionEndpoint` `O23` + `RangeCountEndpoint` `O26`) cut `class-3-count` **`277.0 → 36.0 ms` (7.69×)**, `class-3` **`248.6 → 50.8 ms` (4.89×)**, `class-count` **`372.9 → 89.0 ms` (4.19×)**, `class-large` **`332.4 → 103.8 ms` (3.20×)**, `count-class` **`128.8 → 50.5 ms` (2.55×)**, and `sel-unused` **`133.5 → 89.4 ms` (1.49×)**.

**Measured (100M 50%-labelled `A,B,C` 4-RS Stackable HBase 3.0.0 cluster `hb30_100m_`, `VisibilityController` active, `gz`, `15.6 GB` total on disk, `hb30_100m_geo` `134 MB`; `500`-entity `A,B,C` and `200`-entity `A` verify both `0` missing / `0` unexpected / `0` counter mismatches; 1 warm-up + 3 timed runs):**
- **`O23` `IntersectionEndpoint` (`all-on` vs `no-endpoints` client fallback vs `probe`, `auths=A,B,C`):** `class-3` (`2,041` rows) **`74.8 ms`** vs `993.5 ms` (**13.3× faster**) vs `1,028.1 ms` (**13.7×**); `class-3-count` **`90.0 ms`** vs `969.1 ms` (**10.8×**); `class-large` (`143,823` rows) **`595.9 ms`** vs `2,895.1 ms` (**4.86×**) vs `32,264.1 ms` (**54.1×**); `class-count` **`520.0 ms`** vs `2,830.6 ms` (**5.44×**) vs `29,257.6 ms` (**56.3×**).
- **`O66a/b/c` labelled covering search (`auths=A,B,C` / partial tenant `auths=A`):** `geo` (`114,433` / `84,077` rows) **`1,071.6–1,156.0 ms`** / **`997.3 ms`** (`2` scans, `92` ranges, zero `spo` lookups); `text-and` (`69,805` / `51,388` rows, `1.53M` / `1.12M` postings) **`2,190.5 ms`** / **`1,968.1 ms`** (**`15` ranges**, zero `spo` lookups) vs **`3,828.8 ms`** (`73,455` ranges) in `probe` mode (**1.75× faster**, **4,897× fewer ranges**).
- **`O67`, `O67b`, & `O26`:** `class-value-mid` (`52,537` rows) fired `O67` (`7` scans, `21` ranges, zero `spo` lookups) in **`2,006.5–2,508.6 ms`**; `class-value-wide` (`521,619` rows) fired **`O67b`** (`BushyHashJoin` streaming `ValueRangePattern` over the `O23` star hash map), dropping latency **`60.11 s → 14.16 s`** (**4.25× faster**, `671 → 7` scans, **`218,986 → 21` ranges [10,428× fewer]**, `7.35M → 2.76M` cells, `31.8 → 12.4 s` JVM CPU); `sel-unused` (`751` rows, `O26` `RangeCountEndpoint`) ran in **`92.2 ms`**; `class-scan` streamed `534,313` rows in **`271.9 ms`** (`1.96M rows/s`); `approx-class` **`5.5 ms`**, `lookup` **`17.2 ms`**.
- **Live HTTP multi-tenant concurrency (`tripatha.sparql` against 100M `hb30_100m_`, mixed `A,B,C` / `A` / `B` auths, 15 s each):** uncached (`cache=0 MB`) sustained **`45.5 → 48.4 req/s`** at 16c (`p50` `82.6 → 57.4 ms`, `0` errors) and with **`O66d`** (`LIMIT`-aware `O66a` text slicing: skips 16-slice fan-out for `LIMIT + OFFSET <= query.join.mergesingle`, opening 2 scanners instead of 32) lifted 32c uncached throughput **`42.8 → 56.0 req/s` (+31%)** while cutting p95 **`3,092 → 2,096 ms` (−32%)** and p99 **`4,065 → 2,744 ms` (−33%)**; with the auth-isolated `64 MB` result cache, **`2,069.5 req/s`** at 16c (`4.4 ms` p50) and **`4,271.9 req/s`** at 32c (`64,099` reqs, `0` errors, `7.2 ms` p50, `12.4 ms` p95).
- **`HBaseBatchScan` `PREAD` + tightened `stopRow` + O(ranges log regions) routing + `O68b` distributed batch ceiling:** on 100M `hb30_100m_`, cut `star-in` (`44,734` rows) **`3,633.4 → 3,057.7 ms`** (−16% wall, −37% JVM CPU `4,400 → 2,790 ms`) and with `O68b` (default `query.join.batchsize` ceiling raised to `4,000` on distributed backends with `lookupCost >= 20`, keeping first window at `64` for `LIMIT`) to **`1,961.0 ms`** (**1.85× faster**, **2.65× less JVM CPU**) and cut `class-label` JVM CPU **`13,850 → 9,970 ms`** (−28%).
- **Per-part `BulkBuild` merge/import manifests (`O69`):** when `--parts > 1`, `BulkFiles` writes per-part `merge-pXofY.properties` and `import-pXofY.properties` (with `Files.createTempFile` atomic renames), allowing `N` parallel merge+import workers to run concurrently without manifest races.
- **Single-instance Search (`compare-search.sh`, 1.2M labelled statements `PUBLIC,INTERNAL`, covering `geo/3;s2`, 40/40 parity):** **`4.0 ms`** geometric mean vs `136.7 ms` unindexed (**34.09×**; `G01` `0.9–1.1 ms` [265–319×], `G02` `0.8–1.0 ms` [204–281×], `H01` `2.4–3.0 ms` [91–120×]).

**Measured (2B 8-tserver Accumulo 2.1.6 cluster `b2b_`, CephFS, 1 warm-up + 3 timed runs, 180 s timeout):**
- `text-and` (`gaick` `29.05M` postings ∩ `jimoord` `1.47M` postings, `1,397,501` rows returned): single-threaded `mergeSorted` timed out at `>180 s`; `O66a` parallel 16-slice sorted merge completed in `171.2 s` p50 (`1,420` scans, `1,397,540` ranges); adding `O66c` covering unused-object text search eliminated all `b2b_spo` lookups and dropped latency to **`35.8 s` p50** (`37.2 s` p90, `1.7 s` query CPU, `88.5 s` JVM CPU, **`39` scans**, **`39` ranges**, `30.52M` cells — **4.8× faster than `O66a`**, zero schema changes, zero extra disk). Emitting slices through a single shared queue outperformed per-slice subject-ordered queues (`>180 s` timeout under `O66a`) because ordered emission serialized `b2b_spo` resolution onto 1–2 tservers at a time.
- `text` (`13,308` rows): **`1,240.2 ms` p50** (`89.9 ms` query CPU, `40` scans, `32,978` cells).
- `geo` (2°×2° box over Zipf rank-1 country, `1,936,277` rows returned): non-covering `geo/2;s2` scanned `4,058,114` cells / `2,022,070` distinct docs in `40.5 s` and timed out at `>180 s` resolving `2.02M` random subjects against `42.9 GB` `b2b_spo` (`query.useindex=false` also timed out at `>180 s` on single-tablet `b2b_po`). With `O66b` covering `geo/3;s2;covering`, `geo` completed in **`35.4 s` p50** (`35.7 s` p90, `9.2 s` query CPU, `29.7 s` JVM CPU, **`2` scans**, **`92` ranges**, `4.06M` cells, zero `spo` lookups — **>16× faster**, `54.7k rows/s`), at a disk cost of `b2b_geo` `1,393 → 3,229 MB` (`+1.84 GB`, `+0.64%` of the `288.5 GB` store).

**Client transfer after the O71 splits (29 December 2026).** We repeated the [two-word query in section 20.6.3](#2063-tablet-sizing-and-hot-ranges-o2-o68a-o71) through Sail on the same store. The client ran Java 25 with 12 active processors, a 3 GiB heap, inference disabled and a 1 Gbit/s Ethernet link. The `gaick` range spanned four tablets on three tablet servers. `jimoord` remained on one tablet.

Each row below averages two warm runs without recording. CPU is total process CPU time across threads. Allocation is cumulative JVM thread allocation per run, so objects reclaimed during a query still count.

| Client work, 16 slices | Wall time | CPU time | Allocated |
|---|---:|---:|---:|
| Drain both posting lists as cells | 35.017 s | 14.87 s | 18.07 GiB |
| Evaluate the SPARQL query and consume every binding | 35.087 s | 23.45 s | 28.53 GiB |
| Also retain each subject as a string | 35.139 s | 26.97 s | 28.55 GiB |

The scan control used `Store.scan` on `IndexKeys.termSubjectRange` with the same 15 subject boundaries, one worker per slice and two scanners per worker. It read up to 20 common postings per rare posting, draining both lists completely. It counted 29,050,374 and 1,471,320 entries. This approximates the merge's read pattern. The SPARQL runs alternated discarding and retaining results, timing preparation through iterator close. Every run returned 1,397,501 bindings. We compared retained subjects to the pre-split reference after sorting, including duplicates, outside the timer.

A separate warm run with Java Flight Recorder took 35.267 s. Socket reads totaled 4,068,720,625 bytes, or 923 Mbit/s of application traffic. At 1 Gbit/s the payload alone needs at least 32.55 s. During follow-up queries the host interface received 956 Mbit/s on average over 20 seconds, including protocol overhead and other host traffic. The main thread spent 34.70 s waiting for matches. Merge workers spent 533.30 aggregate seconds waiting for scanner batches, about 95% of the 16 workers' available time. These overlapping waits cannot be added to wall time. Accumulo, Hadoop and Thrift accounted for 684 of 969 Java execution samples. `IndexKeys.docKey` accounted for 32% of sampled allocation weight. Reducing this allocation could save client resources, but the scan control shows little scope for a latency gain on this link.

For the recording we enabled socket reads without a time threshold, thread parks of at least 1 ms, execution samples every 10 ms and sampled allocations. CPU and allocation attribution uses the first application or library frame outside the JDK. We excluded recording, startup and reference checks from the warm averages. In a separate JVM with `query.join.mergeslices=8`, collecting the same subjects took 36.507 and 36.913 s, compared with 35.241 and 35.036 s at the default 16.

The first 16-slice search returned its first binding in 835 ms but took 133.015 s to finish. A thread dump about 66 s into this run showed two merge workers waiting in `SocketChannelImpl.finishTimedConnect` while opening Accumulo RPC connections. The first eight-slice search took 36.776 s. One fresh JVM per setting cannot establish whether the slice count affects this intermittent delay.

**HTTP endpoint placement on the same 2B store (2026-12-29).** We repeated the `gaick jimoord` search with the same read-only SPARQL jar locally and in a k3s pod on a node hosting two of the four `gaick` tablets. Both JVMs used Java 25, `-XX:ActiveProcessorCount=4 -Xmx2500m` and no result cache. The pod had a four-CPU limit and 4 GiB of memory. For one active query the default endpoint used four slices. The second pair used `--tripatha.adaptive-lookups=false --tripatha.join-merge-slices=16`.

The same HTTP client timed each POST after connecting, including the port-forward for k3s and the full uncompressed TSV response. After one warm-up per case we alternated which endpoint ran first across three timed pairs per setting. All 16 responses matched the reference after sorting with duplicates preserved (1,397,501 rows, 53,105,041 bytes each).

| Endpoint | Slices | Median first row | Total times (s) | Median total |
|---|---:|---:|---|---:|
| Local | 4 | 130 ms | 48.79, 49.38, 49.81 | 49.38 s |
| k3s | 4 | 193 ms | 50.36, 50.22, 50.65 | 50.36 s |
| Local | 16 | 152 ms | 35.10, 130.93, 35.14 | 35.14 s |
| k3s | 16 | 189 ms | 29.64, 28.34, 29.75 | 29.64 s |

At 16 slices the pod's median completion time was 15.6% lower than the local endpoint's and 41.1% lower than the pod's four-slice default. Moving the default endpoint gave no speedup. First rows arrived later over the tunnel in both comparisons. The pod received about 4.08 GB per timed 16-slice search (aggregate network interface counters), keeping most of the transfer inside the cluster. The local 16-slice warm-up and second timed request both stalled opening Accumulo connections. We retained the slow timed request in the median. These results cover one broad search at a time. Test concurrent workloads before disabling adaptive lookups on a shared endpoint.

**Verified:** `TextAnalyzerTest` (exhaustive `U+0000..U+2FFF` script guard + ASCII/Unicode parity), `TextQueryTest`, `IndexKeysTest`, `IndexSearcherTest` (including `termSubjectRangePartitionsSubjectsWithoutGapsOrOverlap` and `mergeSortedPreservesDistinctVisibilitiesForSameDocument`), `PreparedGeoFunctionTest` (exact parity with stock RDF4J across relations, argument orders, dateline, invalid WKT), and `TextPlanningIT` (including `sortedMergeSlicesAcrossSpoSplits` on MiniAccumuloCluster), `TextSearchIT`, `IndexVisibilityIT` (verifying zero `spo` lookups and exact per-visibility bag counts on labelled covering text), `GeoSearchIT` (including `coveringGeoSkipsSpoAndFallsBackForLargeWkt` on RocksDB and MiniAccumuloCluster) across RocksDB, Accumulo, and HBase.

#### 20.3.12 `EXISTS` subqueries, real `rdf:type` cardinality, and runtime-bound triple terms (O44)

**The problem.** Three planner and execution gaps surfaced on BSBM v0.2 and the RDF 1.2 provenance benchmark:
1. **Stale `Filter` scope flags inside `UNION` arms (`LeftDeepJoinOptimizer.ScopeCleaner`):** RDF4J's `FilterOptimizer` leaves `variableScopeChange=true` on pushed filters inside `UNION` branches, blocking `LeftDeepJoinOptimizer` and `SubjectMergeOptimizer` from batching or merging star joins underneath them (BSBM Explore `E04` read 44,307 cells in 27.4 ms).
2. **`stats.pushEmptyRdfTypeDown` default and unanchored `EXISTS` subqueries:** forcing `?s rdf:type ?t` to `Double.MAX_VALUE` pushed a 37,500-row type lookup behind an unrelated 877,500-row review pattern in BSBM BI `B01`, causing a Cartesian explosion (`14.6 s` / `>30 s` timeout). Meanwhile, RDF4J's `QueryJoinOptimizer` optimizes `EXISTS` / `NOT EXISTS` subqueries in isolation without knowing which variables the outer `Filter` already binds, so BSBM BI `B07` scanned all `1,425,000` `bsbm:offer` rows for every product and timed out (`>30 s`).
3. **Runtime-bound triple-term joins (`TripleTermRangeSource`):** `TripleTermRangeSource` previously narrowed `po`/`osp` only when the `TripleRef`'s inner subject was a compile-time constant. In a 2-hop provenance query (`?r1 rdf:reifies <<( :e0 :cites ?target )>> . ?r2 rdf:reifies <<( ?target ?p ?o )>>`), `?target` is a variable bound by hop 1, so hop 2 scanned all `900,000` `rdf:reifies` rows for every `?target` (`8,398.9 ms` on 3.9M triples).

**How it works:**
- **`LeftDeepJoinOptimizer.ScopeCleaner`:** resets redundant `variableScopeChange` flags on `Filter` nodes whose subtrees contain no sub-projection or scoping operator, restoring batched joins and merge joins inside `UNION` arms.
- **Real `rdf:type` cardinality:** `conf.stats.rdftype.down` (`stats.pushEmptyRdfTypeDown`) defaults to `false`, so `?s rdf:type ?t` uses its real `eval` predicate counter (still configurable to `true`).
- **`ExistsJoinOptimizer`** (wired right after `QueryJoinOptimizer` in `RyaQueryOptimizerPipeline`): visits every `Exists` inside a `Filter`, collects the outer argument's assured binding names, wraps a synthetic `BindingSetAssignment` of those names in a `LeftJoin` with the `EXISTS` subquery, runs RDF4J's `QueryJoinOptimizer` so outer-bound patterns anchor the subquery first, and unwraps the reordered subquery back into `Exists`.
- **Runtime-bound `TripleTermRangeSource` + cardinality estimate:** `TripleTermRangeSource` captures the sibling `TripleRef` even when its inner subject is a variable (`refFor`), builds the `02 esc(subject) 02 [esc(predicate) 02]` prefix per evaluation-time binding in `RyaEvaluationStrategy` (`prefixForValues`), and `RdfCloudTripleStoreEvaluationStatistics` estimates constant-subject triple-term patterns at `min(plain, max(10, cbrt(plain)))` so large stores anchor on the narrowed prefix scan.

**Measured (RocksDB PGO native executable, single 12-core macOS host, exact row-count parity, [Phase 8.21](../PERFORMANCE-REVIEW.md#phase-821-bsbm-10m-explore--bi-comparison-and-stale-union-filter-scope-cleanup), [Phase 8.22](../PERFORMANCE-REVIEW.md#phase-822-bsbm-bi-hotspots-o44-multi-client-concurrency-rdf-12-benchmark-and-live-hbase-spark-build)):**
- **BSBM Explore `E04` (10.1M):** `27.4 ms` (`44,307` cells) → **`0.9 ms`** (`35` cells, **30.4× faster**), lifting overall BSBM Explore to **`1.5 ms`** (#1 vs Oxigraph `1.6 ms` and QLever `13.4 ms`).
- **BSBM BI `B01` (10.1M):** `14,612 ms / timeout (>30 s)` → **`1,309.5 / 2,900.0 / 2,809.8 ms`** (`2,201.6 ms` geo-mean).
- **BSBM BI `B07` (10.1M):** `timeout (>30 s)` on all 3 instances → **`1,072.6 / 405.7 / 145.5 ms`** (`398.6 ms` geo-mean, up to **>200× faster**; Oxigraph timed out `>30 s` on all 3). Overall BI geo-mean (17/24 comparable) improved to **`919.6 ms`** (**`312 MB` RSS**), beating Oxigraph (`991.0 ms`, `478 MB` RSS).
- **RDF 1.2 2-hop `R05` (3.9M, 900k reified claims):** `8,398.9 ms` → **`0.5 ms`** (**~16,800× faster**, and **33,176× faster** than Oxigraph 0.5.14's `15,002.9 ms`), bringing the 40-query RDF 1.2 geo-mean to **`0.6 ms`** vs Oxigraph's `160.1 ms` (**271.7× faster**).

**Verified:** `LeftDeepJoinOptimizerTest`, `ExistsJoinOptimizerTest`, `TripleTermIT#runtimeBoundTripleTermSubjectNarrowsSecondHopScan`, and full `tripatha.sail` unit + RocksDB IT suite (`103/103` unit, `186/186` ITs).

#### 20.3.13 Scoped-subquery compatible joins, IRI equality folding, and selective filter pushdown (O45)

**The problem.** Four remaining gaps surfaced in BSBM v0.2 Explore and BI:
1. **Unbound `GROUP BY` join keys in scoped subqueries (`B05`):** RDF4J 6.1's `HashJoinIteration` treats unbound join keys on one side as non-matching when joining a scoped subquery (`VariableScopeChange`) with outer bindings. In BSBM BI `B05`, the inner `GROUP BY ?country ?product` subquery projects `?country` unbound on products with no reviews, so `HashJoinIteration` dropped every row (`0` instead of `24 / 30 / 21`).
2. **Value equality (`=`) blocking join-key unification on IRI variables (`B02`):** BSBM BI `B02` filters `FILTER(?otherProduct != ?product && ?feature1 = ?feature2)` across two product-feature stars. RDF4J's `SameTermFilterOptimizer` only folds `sameTerm(?a, ?b)`, not `=`, because `=` can equate distinct literal datatypes (`1` vs `1.0`). When either operand is guaranteed to be an IRI or blank node (subject/predicate position, or object of an IRI predicate whose `DatatypeMarkers` report exclusively `xsd:anyURI`), `=` and `sameTerm` are identical — without folding, `B02` scanned `10.88M` cells (`5,800.8 ms`).
3. **Unpushed selective string filters (`E06`) and right-nested join filters (`E05`, `B08`):** `QueryJoinOptimizer` ordered `E06` (`?product rdfs:label ?label . ?product a bsbm:Product . FILTER regex(?label, "word")`) without seeing the `REGEX` selectivity on `?label`, scanning all `28,500` products before filtering (`67.0 ms`). Likewise, right-nested joins blocked RDF4J's `FilterOptimizer` from pushing cross-join filters below trailing attribute prefetches (`E05`, `B08`).

**How it works:**
- **`CompatibleHashJoinIteration`** (wired in `RyaEvaluationStrategy.prepare(Join)` when `right instanceof VariableScopeChange scoped && scoped.isVariableScopeChange()` and shared variables include non-assured bindings): implements SPARQL-compatible hash join over the right-side assured keys while checking full binding compatibility on the remaining shared variables, preserving unbound-compatible matches.
- **`IriEqualityOptimizer`** (wired right before `SAME_TERM_FILTER_OPTIMIZER` in `RyaQueryOptimizerPipeline`): rewrites positive top-level `Filter(Compare(=, ?a, ?b))` into `SameTerm(?a, ?b)` whenever either variable is proven IRI/bnode via subject/predicate position or `DatatypeMarkers` (`ValueRangeOptimizer.Store.datatypes(pred)` containing only `xsd:anyURI`), letting `SameTermFilterOptimizer` unify the join variables before cardinality estimation and join ordering.
- **`SelectiveFilterOrderOptimizer` + pre-`FilterOptimizer` `LeftDeepJoinOptimizer`:** attaches single-pattern selective string filters (`Regex`, `fn:contains`, `fn:starts-with`, `fn:ends-with`) onto their target `StatementPattern` before `QueryJoinOptimizer` (so the filtered pattern drives `E06`), and rotates right-nested joins left-deep before `FilterOptimizer` as well as after so cross-join filters push down before attribute prefetch (`E05`, `B08`).

**Measured (RocksDB PGO native executable, 10.1M BSBM v0.2, 12-core macOS, exact row-count parity, [Phase 8.23](../PERFORMANCE-REVIEW.md#phase-823-bsbm-o45-fixes--speedups-100m-labelled-hbase-spark-build-and-live-hbase-300-server-side-endpoints)):**
- **BSBM Explore (55/60 comparable):** overall geo-mean p50 **`1.5 → 1.2 ms`** (**`1.34×` faster than Oxigraph `1.6 ms`**, **`11.09×` faster than QLever `13.4 ms`**), fastest or tied on **7 of 11** templates; `E06` dropped **`67.0 → 20.6 ms`** (**`3.25×`**, beating both QLever `31.3 ms` and Oxigraph `134.8 ms`); `E05` dropped **`23.6 → 18.3 ms`** (**`2.03×`** vs Oxigraph `37.2 ms`).
- **BSBM BI (20/24 comparable — `B05` restored to exact parity):** overall geo-mean p50 **`919.6 → 201.7 ms`** (**`4.56×` faster overall**, **`2.65×` faster than Oxigraph `534.0 ms`**); **`B02` dropped `5,800.8 → 14.2 ms` (`10.88M → 7,400` cells, `408×` speedup, `6.46×` faster than QLever `91.8 ms` and `969×` faster than Oxigraph `13,774.6 ms`!)**; **`B05`** went from `0` rows to **`24 / 30 / 21` exact rows in `19.1 ms` (`1.31×` faster than QLever `25.1 ms`)**; `B04` improved `503.2 → 406.5 ms` (`1.53×` vs Oxigraph); `B08` improved `2,424.0 → 1,819.2 ms` (`1.66×` vs Oxigraph).

**Verified:** `CompatibleHashJoinIterationTest`, `IriEqualityOptimizerTest`, `SelectiveFilterOrderOptimizerTest`, and full `tripatha.sail` unit (`108/108`) + RocksDB IT suite (`186/186`).

#### 20.3.14 Bounded `xsd:date` value ranges and batched correlated `EXISTS` filters (O46)

**The problem.** Two analytical bottlenecks remained in BSBM v0.2 BI (`10.1M` triples):
1. **Unnarrowed `xsd:date` range windows (`B03`):** `xsd:date` is stored via `CustomDatatypeResolver` (marker `8`) as verbatim `YYYY-MM-DD[tz]` text followed by `01 <datatype-iri> 01 08`. Because `ValueRanges` previously rejected `xsd:date` (negative and ≥5-digit years do not sort monotonically in UTF-8), `B03` scanned all `570,000` `bsbm:reviewFor` rows and probed `570,000` `dc:date` values only to discard ~97% outside a 28-day date window (`2,153.6 ms` across 5 instances).
2. **Unbatched per-row correlated `FILTER [NOT] EXISTS` lookups (`B04`, `B07`):** RDF4J's `FilterIterator` evaluates `EXISTS` / `NOT EXISTS` one outer row at a time. On `B04-01`, `FILTER NOT EXISTS { ?product bsbm:productFeature ?feature }` issued `40,693` individual single-row `spo` scans (each opening/closing its own RocksDB snapshot and iterator, or an RPC round trip on Accumulo/HBase).

**How it works:**
- **Bounded `xsd:date` value ranges (`ValueRanges` + `RyaStoreQueryEngine.valueRangeScan`):** adds `Family.DATE` / `Kind.DATE` (`CustomDatatypeResolver` for `xsd:date`). Whenever comparisons specify a *two-sided* bounded interval `[low, high]` whose widened bounds `[low − 2 days, high + 3 days]` stay inside four-digit non-negative years `0001-01-01 .. 9999-12-31`, UTF-8 byte order is exact chronological order — no negative year can satisfy `>= low`, no ≥5-digit year can satisfy `<= high`, and the −2/+3 day margin covers opposing ±14:00 timezone offsets plus any timezone suffix on the upper day while the SPARQL `FILTER` stays to decide exact boundaries. Single-sided date bounds remain unnarrowed. `RyaStoreQueryEngine.valueRangeScan` matches the full `01 <datatype-iri> 01 08` suffix for custom datatypes so O25's capped count and the scan exclude unrelated custom-datatype rows.
- **`BatchedExistsFilterStep` (wired in `RyaEvaluationStrategy.prepare(Filter)`):** when batching is enabled and a `Filter` condition is `Exists` or `Not(Exists)` whose subquery's leftmost plain `StatementPattern` is correlated with the outer rows, buffers outer rows in doubling windows (`64 → query.join.batchsize`), deduplicates anchored `LookupKey`s (`s != null || o != null`), prefetches them in parallel via `StoreTripleSource.prefetch` (`query.join.lookupthreads`), and evaluates the standard RDF4J condition against the held prefetch cache (preserving exact SPARQL semantics and row order, with safe fallback on overflow).

**Measured (RocksDB PGO native executable, 10.1M BSBM v0.2 BI, 12-core macOS, exact row-count parity, [Phase 8.24](../PERFORMANCE-REVIEW.md#phase-824-o46-bsbm-bi-date-ranges--batched-exists-lubm-owlrdfs-inference-and-observability)):**
- **`B03` (all 5 instances):** `2,153.6 ms` → **`56.9 ms`** (**`37.8×` faster**; 3 comparable instances `2,165.1 → 59.8 ms`, **`36.2×` faster** than O45 and **`38.7×` faster than Oxigraph `2,312.9 ms`**).
- **`B04-01` (`NOT EXISTS` phase):** `40,693` unbatched scans → **`48` batched parallel scans** (`33.3 ms` total scan time, **`848×` fewer scans**); template `B04` (2 comparable) improved `406.5 → 363.2 ms` (**`1.71×` faster than Oxigraph `621.6 ms`**).
- **Overall BSBM BI (20 comparable queries):** geo-mean p50 dropped **`201.7 → 115.1 ms`** (**`1.75×` faster overall**, now **`4.64×` faster than Oxigraph `534.0 ms`**).

**Verified:** `ValueRangesTest#everyBoundedDateAFilterKeepsIsInItsRange`, `ValueRangeIT#boundedDateRangeNarrowsAndExcludesUnmatchedDates`, `BatchedExistsFilterIT`, `CountedPatternIT`, and full `tripatha.sail` RocksDB suite.

#### 20.3.15 Composite inferred cardinality and inference-aware join ordering (O47)

**The problem.** The LUBM 50-university OWL/RDFS benchmark (`2.91M` statements, zero materialization) exposed two planner weaknesses on `rdfs:subClassOf` and `rdfs:subPropertyOf` expansions:
1. **Whole-predicate / whole-object overestimates on `DoNotExpandSP`:** `RdfCloudTripleStoreCardinalityCalculator.inferredCardinality` summed whole-predicate `PREDICATE` counters for `(?x, ?subProp, <dept>)` (`315,000` instead of `420` `PO` matches) and read each subclass/subproperty counter one by one instead of prefetching them in one batch `eval` scan.
2. **Flattened `FixedStatementPattern` hijacking `QueryJoinOptimizer`:** `SubClassOfVisitor` rewrites `?s a ub:Student` into `InferJoin(FixedStatementPattern(?t rdfs:subClassOf ub:Student), DoNotExpandSP(?s rdf:type ?t))`. Because `InferJoin` extends `Join`, RDF4J's `QueryJoinOptimizer` flattened the `FixedStatementPattern` (estimated at `4`–`12` ontology rows) as an independent join operand, causing it to be scheduled *ahead* of selective anchored joins (even as a Cartesian product in `I06`), followed by scanning all `300,000`–`315,000` class instances (`I01`, `I02`, `I03`, `I06`, `I08`).

**How it works (`RdfCloudTripleStoreEvaluationStatistics`):**
- `prefetch(TupleExpr)` indexes every inference `FixedStatementPattern` (`rdfs:subClassOf`, `rdfs:subPropertyOf`, `owl:sameAs`) together with its consuming `DoNotExpandSP`, and includes all of its composite `PO`/`SP`/`SO` `CounterRead`s in the single planning batch scan (`eval`).
- `inferredCounterReads(...)` selects `PREDICATEOBJECT(p, o)`, `SUBJECTPREDICATE(s, p)`, or `SUBJECTOBJECT(s, o)` whenever the non-inferred positions are bound constants (`useCompositeCardinalities` on), falling back to single-term counters otherwise.
- During query planning (when `inferredOwners` was populated by `prefetch`), an inference `FixedStatementPattern` is estimated at `max(statements.size(), 0.9 × paired DoNotExpandSP cardinality)`: strictly cheaper than its paired `DoNotExpandSP` (so standalone `?x a ub:Student` still drives from the subclass list), yet accurately reflecting the full class/property expansion size so anchored joins and smaller subproperty lookups drive first and probe `DoNotExpandSP(?s rdf:type ?t)` in one batched `spo` scan with in-memory subclass filtering.

**Measured (RocksDB PGO native executable, LUBM 50 universities / `2,909,377` statements, 8 templates × 5 instances, 12-core macOS, exact inferred row-count parity, [Phase 8.25](../PERFORMANCE-REVIEW.md#phase-825-o47-inferred-join-ordering-407-lubm-speedup-streaming-http-bulk-ingest-and-parallel-hbase-ci)):**
- **All 40 LUBM queries geo-mean p50:** **`77.89 ms` → `1.91 ms`** (**`40.7×` faster overall**; full 40-query × 14-run benchmark dropped from `6m 13s` to `26 s`).
- **`I06`** (`Student` ⋈ professor's courses): `1,075.1 ms` → **`0.5 ms`** (**`2,168×` faster**).
- **`I02`** (8-subclass `Person` ⋈ 4-subproperty `memberOf`): `1,761.6 ms` → **`1.5 ms`** (**`1,159×` faster**).
- **`I03`** (`owl:inverseOf` `hasAlumnus` + 3 subproperties + `Person`): `1,801.7 ms` → **`5.6 ms`** (**`320×` faster**).
- **`I01`** (`Professor` + `worksFor`/`headOf` star): `83.4 ms` → **`0.8 ms`** (**`102×` faster**).
- **`I08`** (`owl:inverseOf` `member` + `Faculty` star): `94.0 ms` → **`1.2 ms`** (**`76×` faster**).
- **`I07`** (300k-student whole-store inferred `COUNT`): `198.2 ms` → **`152.8 ms`** (**`1.30×` faster**).

**Verified:** `InferredJoinOrderIT`, `RdfCloudTripleStoreEvaluationStatisticsTest`, `InferenceIT`, `PlanningReadsIT`, `EntityIndexIT`, `SubjectMergeIT`, and full `tripatha.sail` RocksDB suite.

#### 20.3.16 Sorted RocksDB multi-range scans, query-scoped lookup caching, multi-seed join ordering, and subquery-scoped counted patterns (O48)

**The problem.** After O46, three BSBM BI analytical templates (`10.1M` triples) remained dominated by avoidable storage and planner work:
1. **Unsorted RocksDB batch scans (`RocksScan`, `RocksCount`):** `BatchLookup` feeds ranges in arrival/stream order. `RocksScan` and `RocksCount` sought them in that unsorted order, jumping randomly across SST blocks and calling `iterator.seek` even when adjacent non-overlapping ranges landed on the current iterator key.
2. **Repeated lookups across windows and subqueries (`B04`):** `B04`'s `withoutFeaturePrice` subquery evaluates a Cartesian product of `distinct(?feature)` × `?product a ProductType` followed by `?offer bsbm:product ?product` and `?offer bsbm:price ?price`. Because `StoreTripleSource` discarded prefetched batches after every 1,000-row window, the same `129` products (`B04-01`) and `2,680` offers were re-scanned across hundreds of windows (`301k+` redundant `spo` lookups).
3. **1-step greedy join seed on low-selectivity hub anchors (`B01`):** `QueryJoinOptimizer` always started from `?productType a bsbm:ProductType` (`585` rows), whose only connected edge is `?product a ?productType` (`1,000,000` `rdf:type` triples, expanding to `114,000` rows before filtering `?producer bsbm:country <JP>`), rather than starting from `?producer bsbm:country <JP>` (`1,529` rows → `2,914` products).
4. **Global variable counting in `CountedPatternOptimizer` (`B08`):** an unused object variable private to a `Projection` subquery (such as `?offer bsbm:vendor ?vendor` inside `B08`'s `avgPrice` subquery) was not marked `CountedPattern` when the outer query reused the variable name `?vendor`.

**How it works:**
- **O48a (`RocksScan`, `RocksCount`):** Sort multi-range batch bounds in unsigned byte order (`Store.batchScan` already permits arbitrary cell order; `RocksCount` sorts an index array and restores original output order). When consecutive sorted ranges are non-overlapping (`prevUpper <= lower`), skip `iterator.seek(lower)` whenever the iterator is already at or past `lower` (and terminate early if past the end of the column family).
- **O48b (`StoreTripleSource`):** Maintain a bounded, thread-safe query-scoped lookup cache (`queryStatements`, `queryCounts`, capped at `2 × query.join.prefetchlimit`, default `200,000` statements) consulted before `BatchLookup` in `fetch(...)` and before store fallback in `getStatements(...)`/`count(...)`. Preserves per-batch overflow semantics and window halving.
- **O48c (`JoinSeedOptimizer`):** After `QueryJoinOptimizer`, for each maximal connected conjunctive join of 3–12 plain `StatementPattern`s with no outer bindings, simulate connected left-deep greedy orderings from every selective anchor (`card <= 10 × minCard`) under a lookup-aware cost model (`LOOKUP_COST = 8`), replacing the join order only when an alternate seed beats the current order by at least `30%`.
- **Subquery-scoped `CountedPatternOptimizer`:** Mark an unused object variable inside a `Projection` with `isVariableScopeChange()` when it is not exported in `ProjectionElemList` and occurs once within that subquery scope.

**Measured (RocksDB PGO native executable, BSBM BI `10,102,032` triples, 1 warm-up + 3 timed runs, 30 s cap, 12-core macOS, exact row-count parity across all 39 succeeded queries, [Phase 8.26](../PERFORMANCE-REVIEW.md#phase-826-o48-bsbm-bi-analytics-153-speedup-709-vs-oxigraph-w3c-graph-store-protocol-and-deployment-kit)):**
- **Overall BSBM BI (20 comparable queries):** **`115.1 ms` → `75.4 ms`** (**`1.53×` faster than O46**, now **`7.09×` faster than Oxigraph `534.0 ms`**; all 39 succeeded Tripatha queries **`132.7 → 88.1 ms`**, `1.51×`).
- **`B01` (3 comparable):** **`2,177.0 ms` → `498.8 ms`** (**`4.36×` faster**, flipping from `0.81×` to **`3.55×` faster than Oxigraph `1,771.2 ms`**; `B01-01`: `1,228.8 → 250.7 ms`, `B01-03`: `2,840.1 → 220.2 ms` `12.9×`).
- **`B04` (2 comparable):** **`363.2 ms` → `165.9 ms`** (**`2.19×` faster**, now **`1.33×` faster than QLever `220.2 ms`** and **`3.75×` faster than Oxigraph `621.6 ms`**; `B04-01`: `1,487.9 → 599.7 ms`, `B04-04`: `5,709.3 → 2,110.9 ms`, `B04-05`: `13,453.0 → 3,516.8 ms` `3.83×`).
- **`B05`:** **`20.1 → 13.6 ms`** (`1.49×` faster; **`1.85×` vs QLever**, **`1.18×` vs Oxigraph**).
- **`B08`:** **`1,903.7 → 1,579.8 ms`** (`1.21×` faster; **`1.91×` vs Oxigraph**; `B08-01`: `149.6 → 85.2 ms`).
- **BSBM Explore (60/60 queries):** **`1.0 ms`** geo-mean p50 (zero regression).

**Verified:** `JoinSeedOptimizerTest`, `RocksStoreTest`, full `tripatha.rocksdb`, `tripatha.sail`, and `tripatha.sparql` RocksDB suites, plus native `smoke-test.sh` (`63/63`).

#### 20.3.17 Calibrated multi-seed join selectivity and skewed reverse-lookup fan-out (O49)

**The problem.** Under O48 (`MAX_SEED_RATIO = 10.0`), BSBM BI `B01-02` (`<...#US>`, `6,080` rows vs `585` `ProductType`s, ratio `10.39×`) missed the seed cutoff and stayed at `2,248.2 ms`. Simply raising `MAX_SEED_RATIO` to `25.0` fixed `B01-02` but regressed asymmetric two-country `B01-03` (`US` producer `6,080` + `CN` reviewer `1,500`) from `220.2` to `1,063.3 ms`, because `JoinSeedOptimizer`'s unbounded check selectivity (`585 / 1,000,000 = 0.000585`) let `?pt a bsbm:ProductType` pretend to eliminate 99.94% of rows after `US`.

**How it works (`JoinSeedOptimizer`):**
- Raise `MAX_SEED_RATIO` from `10.0` to `25.0`.
- Floor single-variable check selectivity at `0.05` so schema-hierarchy checks cannot collapse estimated cardinality to near-zero.
- Model skewed reverse (object-bound) lookup fan-out as `rows^0.4 × card^0.6` (capped at `card`), matching real Zipfian degree skew (`585` `ProductType`s → `50.9k` estimated vs `114k` actual; `6,080` `US` → `15.3k` estimated vs `11.4k` actual).

**Measured (RocksDB PGO native executable, BSBM BI `10,102,032` triples, 1 warm-up + 3 timed runs, 30 s cap, 12-core macOS, exact row-count parity, [Phase 8.27](../PERFORMANCE-REVIEW.md#phase-827-o49-join-seed-calibration-744-vs-oxigraph-shacl-validation-endpoint-hardening-hot-backup-and-oci-helm)):**
- **`B01` (3 comparable):** **`498.8 → 387.7 ms`** (`1.29×` faster than O48, **`5.62×` faster than O46**, **`4.57×` faster than Oxigraph `1,771.2 ms`**; `B01-02` `2,248.2 → 1,050.3 ms` `2.14×`, `B01-03` held at `221.0 ms`, `B01-04` `301.6 → 204.7 ms`; 5-instance `B01` geomean `411.6 → 326.6 ms`).
- **Overall BSBM BI (20 comparable):** **`75.4 → 71.8 ms`** (**`7.44×` faster than Oxigraph `534.0 ms`**; all 39 succeeded Tripatha queries **`88.1 → 83.0 ms`**).

**Verified:** `JoinSeedOptimizerTest` (including asymmetric two-country and `25×` anchor tests), full `tripatha.sail` RocksDB suite, and native `smoke-test.sh` (`65/65`).

#### 20.3.18 Bounded top-K `ORDER BY ... LIMIT` heap and low-allocation single-key `GROUP BY` (O50)

**The problem.** On analytical BI queries such as BSBM `B04` and `B08`, hundreds of thousands of rows stream into single-key `GROUP BY` aggregates (`AVG(xsd:float(xsd:string(?price)))`, `COUNT(?x)`, `SUM(?x)`) followed by `ORDER BY ... LIMIT 10`. Stock RDF4J `GroupIterator` wraps each row in a `Key` object, allocates intermediate `xsd:string` and `xsd:float` literals per row, and boxes every addition through `MathUtil.compute`; stock `OrderIterator` buffers and sorts all `N` rows (`O(N log N)`) even when `LIMIT 10` needs only the top `K`.

**How it works (`RyaEvaluationStrategy`, `TopKOrderStep`, `FastGroupStep`):**
- **`TopKOrderStep` (`O50a`):** intercepts `Slice(Order)` and `Slice(Projection(Order))` when `offset + limit <= 10,000` (and result-size/time tracking is off), retaining at most `offset + limit` rows in a bounded max-heap (`O(N log K)` time, `O(K)` memory) with a single-key fast path that compares against `heap.peek()` before allocating a `Row`.
- **`FastGroupStep` (`O50b`):** intercepts single-key `GROUP BY ?g` with non-distinct `COUNT`/`SUM`/`AVG` aggregates (including fused `xsd:float(xsd:string(?v))` and `xsd:double(xsd:string(?v))` casts, plus fused casts in `prepare(FunctionCall)`), accumulating primitive `long`/`float`/`double` totals directly in a `LinkedHashMap` (single-aggregate fast path avoids `Acc[]` wrappers) while preserving exact SPARQL 1.1 numeric promotion, empty-group, unbound-key, and cast-error-skip semantics.
- **Lazy materialization & cross-thread cancellation:** both steps return lazy `CloseableIteration`s that materialize on first `hasNext()`, check `volatile boolean closed` and `Thread.isInterrupted()` inside the loop, and immediately close their active input iteration on `close()`, so outer `TimeLimitIteration` timeouts cancel cleanly without leaking work.

**Measured (RocksDB PGO native executable, BSBM BI `10,102,032` triples, 1 warm-up + 3 timed runs, 30 s cap, 12-core macOS, 0 row-count mismatches across all 39 succeeded queries, [Phase 8.28](../PERFORMANCE-REVIEW.md#phase-828-o50-top-k-order-heap--fastgroupstep-793-vs-oxigraph-service-description-openapi-31-guardrails-and-ui-polish)):**
- **`B04` (2 comparable):** **`164.9 → 94.9 ms`** (`1.74×` faster than O49, **`6.55×` faster than Oxigraph `621.6 ms`**, **`2.32×` faster than QLever `220.2 ms`**; all 4 succeeded `B04` instances **`654.4 → 383.2 ms`**, `1.71×`: `B04-01` `592.0 → 346.3 ms`, `B04-02` `45.9 → 26.0 ms`, `B04-04` `2,026.0 → 1,160.6 ms`, `B04-05` `3,342.7 → 2,063.4 ms`).
- **`B03` / `B07` / `B08`:** `B03` `56.3 → 52.4 ms` (`1.07×`), `B07` (5 instances) `134.8 → 126.5 ms` (`1.07×`), `B08` `1,545.1 → 1,457.5 ms` (`1.06×`; `B08-02` `6,416.8 → 5,866.0 ms`, `B08-03` `6,796.4 → 6,201.7 ms`, `B08-04` `1,793.7 → 1,575.6 ms`).
- **Overall BSBM BI (20 comparable):** **`71.8 → 67.3 ms`** (**`7.93×` faster than Oxigraph `534.0 ms`**; all 39 succeeded Tripatha queries **`83.0 → 77.7 ms`**). BSBM Explore (60/60) held at **`1.2 ms`**.

**Verified:** `TopKAndFastGroupTest` (exact parity against stock `DefaultEvaluationStrategy`, cast-error handling, and lazy `close()` cancellation), full `tripatha.sail` & `tripatha.sparql` RocksDB suites, and native `smoke-test.sh` (`68/68`).

#### 20.3.19 Array-backed bindings, SWAR key escaping, zero-resize batch lookups, and multi-key/`MIN`/`MAX` `FastGroupStep` (O51)

**The problem.** JFR profiles of BSBM `B08-02` and `B01-02` under O50 revealed four general-purpose CPU hotspots across every batched-join query:
1. `DefaultEvaluationStrategy.evaluate(QueryRoot, bindings)` unwraps `QueryRoot` before calling `precompile()`, which prevented RDF4J 6's `ArrayBindingBasedQueryEvaluationContext` from ever activating — leaving every intermediate row on `LinkedHashMap`-backed `QueryBindingSet` (`20–25%` of total CPU in `QueryBindingSet.addAll`/`getValue`/`hasBinding`).
2. `RocksCodec` ran two full byte-by-byte passes over every row (`escapedLength` + `escape`) and allocated a varargs `int[]` on every range bound (`13%` of total CPU on `B08-02`, `8%` on `B01-02`).
3. `BatchLookup` called `strategy.defineRange(...).getKey()` just to discover the `TABLE_LAYOUT` (encoding and discarding UTF-8 ranges on every lookup key), copied `Set<LookupKey>` inputs into a fresh default-sized `LinkedHashSet`, re-hashed `LookupKey` components across 5–7 maps, resized default-cap `HashMap`/`ArrayList` containers on every 1,000-row window, and copied matched chunk lists into fresh `ArrayList`s in `scanInChunks`.
4. `FastGroupStep` handled only single-key `COUNT`/`SUM`/`AVG`, leaving multi-key `GROUP BY` and `MIN`/`MAX` (e.g. `B05`, `B06`) on stock `GroupIterator`.

**How it works (`O51a`–`O51d`):**
- **`O51a` (`RocksCodec`):** single-pass 64-bit SWAR (`VarHandle` little-endian `long`) zero-byte scanning (`escapeWithTail`) remembering up to 4 zero offsets (`z0..z3`) and verifying `row[pos] == 0` on hits (eliminating borrow false positives on `00 01`), plus allocation-free `escaped(row)` / `escaped(row, s0, s1)`.
- **`O51b` (`LookupKey`, `BatchLookup`, `BatchedJoinStep`, `EntityPrefetchStep`, `RdfCloudTripleStoreConnection`):** cache `LookupKey.hashCode()` at construction without varargs allocation; use `strategy.getLayout()` in `BatchLookup.layoutOf()`; skip redundant `LinkedHashSet` copy for `Set` inputs; pre-size all per-window maps/sets/lists and replace `Object[3] + ArrayList(3)` path keys with a 3-field `PathKey` record; move chunk `ArrayList<Statement>`s directly into `results` (`putIfAbsent` + `List.of()` for misses); fast-path empty query cache in `StoreTripleSource.fetch`.
- **`O51c` (`FastGroupStep`):** extend to 1- and 2-key `GROUP BY` and `MIN`/`MAX` (via `ValueComparator`), using `QueryEvaluationContext` slot getters/setters and `context.createBindingSet`.
- **`O51d` (`RdfCloudTripleStoreConnection`, `RyaEvaluationStrategy`, `BatchedJoinStep`, `EntityPrefetchStep`):** keep `QueryRoot` intact in `strategy.precompile(root)` so RDF4J 6 activates `ArrayBindingBasedQueryEvaluationContext` (preserving `StatementPattern.getCardinality()` estimates across `findAllVariablesUsedInQuery`), and precompile O(1) slot getters (`LookupExtractor`) for batched joins and entity prefetch.

**Measured (RocksDB PGO native executable, BSBM BI `10,102,032` triples, 1 warm-up + 3 timed runs, 30 s cap, 12-core macOS, 0 row-count mismatches across all 39 succeeded queries, [Phase 8.29](../PERFORMANCE-REVIEW.md#phase-829-o51-arraybindingset-swar-escaping--zero-resize-batch-lookups-938-vs-oxigraph-explain-backup-retention-health-and-gzip)):**
- **Overall BSBM BI (20 comparable):** **`67.3 → 57.0 ms`** (**`1.18×` faster than O50**, **`9.38×` faster than Oxigraph `534.0 ms`**, `0.68×` of QLever `38.9 ms`; all 39 succeeded Tripatha queries **`77.7 → 67.0 ms`**, `1.16×`).
- **Every comparable BI template improved:** `B01` `388.5 → 327.4 ms` (`1.19×`, `5.41×` vs Oxigraph), `B02` `13.9 → 11.3 ms` (`1.23×`, **`8.11×` vs QLever**, **`1,218×` vs Oxigraph**), `B03` `52.4 → 47.4 ms` (`1.11×`, `48.8×` vs Oxigraph), `B04` `94.9 → 68.8 ms` (`1.38×`, **`3.20×` vs QLever**, **`9.04×` vs Oxigraph**; all 4 completed `B04` instances `383.2 → 281.3 ms`), `B05` `13.7 → 10.7 ms` (`1.28×`, **`2.35×` vs QLever**), `B06` `13.2 → 13.1 ms`, `B08` `1,457.5 → 1,228.0 ms` (`1.19×`, `2.46×` vs Oxigraph).
- **BSBM Explore (60/60):** held at **`1.2 ms`** (`E05` improved `18.4 → 15.0 ms`, `1.23×`; `E06` `21.2 → 20.1 ms`).

**Verified:** `RocksCodecTest`, `TopKAndFastGroupTest` (including 2-key & `MIN`/`MAX` parity), `EntityPrefetchIT`, full `tripatha.rocksdb`, `tripatha.sail`, and `tripatha.sparql` RocksDB suites, and native `smoke-test.sh` (`73/73`).

#### 20.3.20 In-place row decoding, zero-alloc RocksDB cells/prefix bounds, `StatementMetadata` fix, 1-var join seeds, and adaptive lookup cache (O52)

**The problem.** Re-profiling BSBM `B08-02` and WatDiv `C3-01` / `F4-01` under O51 uncovered six more hotspots affecting every backend or RocksDB query:
1. `WholeRowTripleResolver.deserialize()` copied object bytes into a fresh `byte[]` and dispatched through `RyaContext` for every IRI, plain literal, and custom datatype literal (parsing datatype IRIs repeatedly via `SimpleValueFactory.createIRI`).
2. `RocksCodec.cell()` allocated `ByteBuffer.wrap(stored)` for timestamps and three fresh `byte[0]` arrays per unlabeled default-graph statement cell; `RocksScan`/`RocksCount` escaped both `start` and `end` separately on prefix ranges `[start, start + 0xFF]`.
3. `RyaStatement(s, p, o, c, q)` constructed a throwaway `new StatementMetadata()` on every lookup pattern, and `StatementMetadata.type` was a non-static `new TypeToken<Map<RyaIRI, RyaType>>(){}.getType()` field — invoking Java reflection (`ParameterizedTypeImpl.getActualTypeArguments`) on every `RyaStatement` lookup (`8%` of `C3-01` CPU and severe lock contention under 32 concurrent threads).
4. `JoinSeedOptimizer` allowed 2-variable predicate scans (`?v0 foaf:homepage ?v1`, `11.2k` rows) to supersede a 614-row 1-variable anchor on WatDiv `F4` (`4.48 → 69.99 ms`).
5. `StoreTripleSource` stuffed up to 200k unique `CountedPattern` keys into `queryCounts` on single-block star queries like WatDiv `C3` with 0% hit rate (`25%` of `C3-01` CPU).

**How it works (`O52a`–`O52f`):**
- **`O52a` (`WholeRowTripleResolver`):** decode `URI_MARKER` (2), `PLAIN_LITERAL_MARKER` (3), and non-language `DT_LITERAL_MARKER` (8, with a 256-entry `ConcurrentHashMap<String, IRI>` datatype cache) directly from `row` without copying `byte[]`.
- **`O52b` (`RocksCodec`, `RocksScan`, `RocksCount`):** `VarHandle` big-endian/little-endian timestamp & counter reads, `EMPTY` reuse for empty column family/qualifier/visibility, and `RocksCodec.bounds(range)` escaping prefix ranges `[s, s+suffix]` once instead of twice.
- **`O52c` (`RyaStoreQueryEngine`):** pre-size `batchQuery` range sets (`LinkedHashSet.newLinkedHashSet(stmts.size())`).
- **`O52d` (`StatementMetadata`, `RyaStatement`):** make `TYPE` `private static final` and construct empty-metadata `RyaStatement`s with `null` value bytes directly (zero reflection, zero `HashMap`).
- **`O52e` (`JoinSeedOptimizer`):** restrict alternative seeds to 1-variable anchors (`candidate.vars.size() == 1`).
- **`O52f` (`RdfCloudTripleStoreConnection.StoreTripleSource`):** keep full query-scoped lookup caching for multi-block queries (subqueries, `UNION`, `EXISTS`, `MINUS`), and adaptively abandon single-block statement/count caches after `4,096` probes with zero hits.

**Measured (RocksDB PGO native executable, 12-core macOS, 0 row-count mismatches across all suites, [Phase 8.30](../PERFORMANCE-REVIEW.md#phase-830-o52-in-place-decoding-statementmetadata-fix--adaptive-cache-1050-reqs-32c-22-ms-watdiv-560-ms-bsbm-bi-result-cache-and-grafana-refresh)):**
- **HTTP Concurrency (10.1M BSBM Explore, 0 errors):** `1c` **`100.9 → 230.8 req/s`** (`2.29×`), `8c` **`270.3 → 854.6 req/s`** (`3.16×`, `2.99×` Oxigraph, `8.31×` QLever), `32c` **`244.7 → 1,050.1 req/s`** (**`4.29×` faster**, **`13.41×` QLever `78.3 req/s`**, p50 `9.0 ms`, peak RSS `1,807 → 1,663 MB`).
- **WatDiv 10M (100/100):** **`2.9 → 2.2 ms`** (**`1.91×` faster than Oxigraph `4.21 ms`**, **`4.36×` faster than QLever `9.61 ms`**), winning all four shapes — linear **`1.7 ms`**, star **`1.0 ms`**, snowflake **`1.3 ms`** (beats Oxigraph `1.4 ms`; `F4` `69.99 → 3.0 ms`), complex **`50.1 ms`** (`1.16×` vs QLever `58.2 ms`, `7.94×` vs Oxigraph `397.7 ms`; `C3` `396 → 298 ms`).
- **BSBM BI (10.1M, 20 comparable):** **`57.0 → 56.0 ms`** (**`9.53×` faster than Oxigraph `534.0 ms`**, `0.69×` of QLever `38.9 ms`; all 39 succeeded **`64.7 ms`**; `B02` **`10.4 ms`** `1,328×` vs Oxigraph / `8.85×` vs QLever, `B04` **`69.9 ms`** `3.15×` vs QLever, `B06` **`11.9 ms`** `1.13×` vs QLever).
- **BSBM Explore (10.1M, 55 comparable / 60/60):** **`1.15 ms`** (`1.1 ms` across 60/60; `1.41×` vs Oxigraph, `11.66×` vs QLever; `E05` `18.3 → 13.6 ms`, `E06` `20.6 → 18.6 ms`).
- **LUBM 2.91M OWL/RDFS (40/40):** all 8 reasoning shapes improved (`I07` `152.8 → 148.4 ms`, `I03` `5.6 → 5.0 ms`, `I02` `1.5 → 1.4 ms`, `I08` `1.4 → 1.2 ms`).

**Verified:** full `tripatha.api`, `tripatha.store`, `tripatha.rocksdb`, `tripatha.sail`, and `tripatha.sparql` suites, `ServiceDescriptionAndGuardrailsIT` (result cache HIT/MISS/invalidation/`NOW()` bypass + Prometheus metrics), and native `smoke-test.sh` (`73/73`).

#### 20.3.21 Direct prefetched join & `StoreStatementPatternStep`, exact fast decimal parser, IRI `BatchLookup` keys, and zero-copy cache hits (O53)

**The problem.** JFR profiles of BSBM `B01-02`, `B04-01`, and `B08-02` under O52 showed four remaining hot-path costs:
1. RDF4J 6's `StatementPatternQueryEvaluationStep` allocated a `DirectLookupKey` and probed its own internal map on every right-hand row (`11%` of `B01-02` CPU, `9%` of `B04-01` CPU), while `BatchedJoinStep` discarded each window's `LookupKey`s and let `StatementPatternQueryEvaluationStep` rebuild and re-hash them on every row.
2. `FastGroupStep.parseXsdFloat`/`parseXsdDouble` routed every short ASCII decimal literal (e.g. `"4512.34"`) through `jdk.internal.math.FloatingDecimal.readJavaFormatString` (`13%` of `B04-01` CPU).
3. `BatchLookup.scan`/`scanPart` called `RyaContext.serializeType(stored.getObject())` + `ByteBuffer.wrap` + `ByteBuffer.hashCode` on every cell of object-bound lookups like `?offer bsbm:product ?product`, even when the object was a plain `RyaIRI` (`6%` of `B08-02` CPU).
4. `StoreTripleSource.cacheFetched` called `ConcurrentHashMap.size()` inside its per-entry insert loop (summing striped counters on every cell), and `fetch` copied 100%-cached windows into a fresh `HashMap`.

**How it works (`O53a`–`O53d`):**
- **`O53a` (`StoreStatementPatternStep`, `BatchedJoinStep`, `RyaEvaluationStrategy`):** replace RDF4J's `StatementPatternQueryEvaluationStep` for plain default-graph `StatementPattern`s with a lightweight slot-compiled `StoreStatementPatternStep` that reads `StoreTripleSource.getCachedStatements` directly (reusing the input `BindingSet` without allocation when all terms are bound). `BatchedJoinStep` keeps each window's `LookupKey[]` and binds matching statements straight out of `fetchDirect` without per-row iterations or key re-hashing.
- **`O53b` (`FastGroupStep`):** exact IEEE-754 fast path for short ASCII decimals (≤ 7 significant digits / scale ≤ 7 for `float`, ≤ 15 / 15 for `double`, where both mantissa and `10^scale` are exact in IEEE-754 so one division is bit-identical to `Float.parseFloat`/`Double.parseDouble`), verified on 20,000 random decimals + edge cases in `TopKAndFastGroupTest`.
- **`O53c` (`BatchLookup`):** use `RyaIRI.getData()` (`String`, JVM-cached `hashCode`) directly in `Projection`/`CellId` instead of serializing IRIs to `ByteBuffer`, and hoist the single-shape fast path out of the cell loop.
- **`O53d` (`RdfCloudTripleStoreConnection.StoreTripleSource`):** track cache key counts in `AtomicLong` (eliminating `ConcurrentHashMap.size()` in hot loops) and return `queryStatements` directly without copying on 100%-cached windows (safe once `stmtCacheHits > 0`, keeping the `2 × prefetchLimit` cap to avoid native Serial GC old-gen pressure).

**Measured (RocksDB PGO native executable, 12-core macOS, 0 row-count mismatches across all suites, [Phase 8.31](../PERFORMANCE-REVIEW.md#phase-831-o53-direct-prefetched-joins-fast-decimal-parser--iri-batchlookup-1170-reqs-32c-20-ms-watdiv-510-ms-bsbm-bi-1047-vs-oxigraph-service-federation-and-docs)):**
- **BSBM BI (10.1M, 20 comparable):** **`56.0 → 50.98 ms`** (**`10.47×` faster than Oxigraph `534.0 ms`**, `0.76×` of QLever `38.9 ms`; all 39 succeeded **`64.7 → 59.9 ms`**). `B04` dropped **`69.9 → 46.4 ms`** (**`-33.6%`**, `4.75×` vs QLever, `13.40×` vs Oxigraph), `B02` **`10.4 → 8.6 ms`** (**`10.67×` vs QLever**, **`1,602×` vs Oxigraph**), `B05` **`10.8 → 9.9 ms`** (`2.54×` vs QLever), `B01` **`326.1 → 305.9 ms`**, `B03` **`49.8 → 47.3 ms`**, `B08` **`1,233.3 → 1,146.3 ms`**.
- **HTTP Concurrency (10.1M BSBM Explore, 0 errors):** `1c` **`230.8 → 241.2 req/s`**, `8c` **`854.6 → 937.4 req/s`** (`+9.7%`, `3.28×` Oxigraph peak), `32c` **`1,050.1 → 1,169.8 req/s`** (**`+11.4%`**, `7.9 ms` p50, `0` errors, **`14.94×` QLever `78.3 req/s`**).
- **WatDiv 10M (100/100):** **`2.2 → 2.0 ms`** (**`2.10×` faster than Oxigraph `4.21 ms`**, **`4.81×` faster than QLever `9.61 ms`**), winning all four shapes — linear **`1.6 ms`**, star **`0.9 ms`**, snowflake **`1.2 ms`**, complex **`47.9 ms`** (`1.22×` vs QLever `58.2 ms`, `8.30×` vs Oxigraph `397.7 ms`; `C3` `298 → 287 ms`).
- **RDF 1.2 (3.9M, 40/40):** **`0.81 → 0.65 ms`** (**`245.1×` faster than Oxigraph `160.1 ms`**).
- **LUBM 2.91M OWL/RDFS (40/40):** `I07` 300k-student inferred `COUNT` **`148.4 → 139.5 ms`**.

**Verified:** `TopKAndFastGroupTest`, full `tripatha.sail` (194 ITs) & `tripatha.sparql` (46 ITs including `FederatedQueryIT` & `SparqlUiIT`) on RocksDB, and native `smoke-test.sh` (`74/74`).

#### 20.3.22 Adaptive hash `EXISTS`, Yan & Larson eager partial aggregation, and direct prefetched chains (O54)

**The problem.** BSBM BI `B04-03` (`ProductType4`, 30 s timeout on Tripatha, QLever, and Oxigraph alike) and `B04-01` (`46.4 ms` template geo-mean under O53) joined `~1,500` features × `~3,500` products (`5.25M` feature-product pairs), then ran `FILTER NOT EXISTS { ?product bsbm:productFeature ?feature }` per pair and joined `20` offers/product (`105M` offer rows) before aggregating `AVG(?price)` by `?feature`:
1. Probing `FILTER NOT EXISTS` pair-by-pair issued `5.25M` SPO point seeks, even though each `?feature` has a small `PO` posting list (`~300` products) or each `?product` has a small `SPO` list.
2. Joining offers after the feature×product cross-product re-scanned and re-aggregated the same `?product`'s `20` offers up to `1,500` times — `1,500×` redundant work!
3. Multi-link `EntityPrefetchStep` chains still instantiated RDF4J's `JoinIterator` + `StatementPatternQueryEvaluationStep` wrapper around already-prefetched `StoreStatementPatternStep` leaves.

**How it works (`O54a`–`O54c`):**
- **`O54a` (`BatchedExistsFilterStep`):** for single-pattern `FILTER [NOT] EXISTS { ?s <p> ?o }` where both variables are bound on the left, adaptively loads the smaller side's posting lists into a bounded per-key `HashSet<Value>` (`PO` when distinct objects < distinct subjects, `SPO` otherwise; capped at `query.join.prefetchlimit`, falling back cleanly to batched point lookups when exceeded).
- **`O54b` (`EagerPartialGroupStep`, `FastGroupStep.Acc.merge`):** implements Yan & Larson (VLDB '95) eager partial aggregation for decomposable aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `SAMPLE`) over `GROUP BY` atop `Join(Base, Tail)` sharing a single non-group join key `?k`. Evaluates `Tail` and aggregates `Tail`'s local `Acc[]` **once per distinct `?k`** (memoized up to `MAX_PARTIAL_CACHE = 65,536` keys, lazy and cancellation-safe), then merges the partial `Acc[]` into each group in `O(1)` via `Acc.merge(...)` while preserving full numeric promotion (`integer → decimal → float → double`).
- **`O54c` (`StoreStatementPatternStep.joinOver`, `RyaEvaluationStrategy`):** evaluates prefetched `EntityPrefetchStep` chains via direct nested-loop binding over `StoreTripleSource.getCachedStatements`, bypassing per-row `JoinIterator` allocations.

**Measured (RocksDB PGO native executable, 12-core macOS, 0 row-count mismatches, [Phase 8.32](../PERFORMANCE-REVIEW.md#phase-832-o54-adaptive-hash-exists--eager-partial-group-by-4040-bsbm-bi-including-b04-03-452-ms--1182-vs-oxigraph-multi-tenant-api-keys-and-full-text--geosparql-benchmark)):**
- **BSBM BI `B04-03` (30 s timeout on Tripatha, QLever, AND Oxigraph previously):** **SOLVED in `2,681.9 ms`** (`10` rows) — Tripatha is the **only** engine of the three answering all **40 / 40** BSBM BI queries (`54.4 ms` geo-mean across all 40)!
- **BSBM BI (20 comparable):** **`51.0 → 45.2 ms`** (**`11.82×` faster than Oxigraph `534.0 ms`**, within `1.16×` of QLever `38.9 ms`):
  - `B04`: **`46.4 → 15.1 ms`** (**`3.07×` faster**, **`14.60×` faster than QLever `220.2 ms`**, **`41.20×` faster than Oxigraph `621.6 ms`**; `B04-01` `20.2 ms` vs QLever `743.4 ms` = **`36.8×`**, Oxigraph `2,016.7 ms` = **`99.8×`**).
  - `B01`: **`305.9 → 259.4 ms`** (`-15.2%`, `6.83×` vs Oxigraph).
  - `B08` (all 5): **`443.2 ms`** (`B02` `8.8 ms` = `10.42×` vs QLever / `1,565×` vs Oxigraph; `B03` `47.5 ms` = `48.7×` vs Oxigraph; `B05` `10.2 ms` = `2.45×` vs QLever; `B06` `12.8 ms` = `1.06×` vs QLever).
- **WatDiv 10M Complex (`C`):** **`47.9 → 46.6 ms`** (new record: `C2` `35.7 ms`, `C3` `251.8 ms`). **BSBM Explore:** **`1.1 ms`** across all `60/60`.

**Verified:** `TopKAndFastGroupTest`, `BatchedExistsFilterIT` (including `GROUP BY` over `FILTER NOT EXISTS` parity test), `BatchedJoinIT`, `EntityPrefetchIT`, full 5-module RocksDB verification, and native `smoke-test.sh`.

#### 20.3.23 Cost-based text cardinality (`TextCounts`) and calibrated small-PO semi-joins (O55)

**The problem.** Two remaining planning and join-execution overheads surfaced in Phase 8.32:
1. `IndexSearchOptimizer` emitted `IndexedStatementPattern` with no real cardinality estimate, causing `QueryJoinOptimizer` to anchor on `text:matches` even when a sibling pattern was far smaller (e.g., Search/Geo `T05`: `"maritime"` had `14,600` postings while `ex:city` had `6,000`, making indexed `T05` `3.5×` slower than unindexed; hybrid `H01` ran the broad `text:matches` before the `~30`-row `geof:distance` filter).
2. Repeated ground-object checks `(?s, <p>, <o>)` inside nested queries (e.g., BSBM BI `B01`'s `bsbm:country` with `~6,000` subjects and `rdf:type ProductType` with `585` subjects) issued thousands of per-subject `SPO` point lookups even when the entire `PO` posting list was tiny.

**How it works (`O55a`–`O55b`):**
- **`O55a` (`IndexedStatementPattern`, `IndexSearchOptimizer.TextCounter`, `RdfCloudTripleStoreEvaluationStatistics`):** passes `TextCounts.count(...)` into `IndexSearchOptimizer` to populate `IndexedStatementPattern.estimatedCardinality()` from real `<prefix>textcount` posting counts (`Word` exact count, `AllOf` `min(counts)`, `AnyOf` `sum(counts)`). `RdfCloudTripleStoreEvaluationStatistics` uses `indexed.estimate(plain)` so `QueryJoinOptimizer` compares text-index selectivity honestly against sibling triple patterns and GeoSPARQL filters — choosing the geo or property anchor whenever it is smaller, and still falling back gracefully when `<prefix>textcount` is unavailable.
- **`O55b` (`AdaptivePredicateCache`, `StoreStatementPatternStep`, `BatchedJoinStep`, `RdfCloudTripleStoreConnection`):** tracks per-query probe counts for ground-object `(?s, <p>, <o>)` patterns whose `PO` counter is `<= 500,000` (`MAX_SEMIJOIN_CARD`, raised from `250,000` on 2026-12-26 to cover 1B-scale `L2`/`L5` semi-joins up to ~460k triples). Small patterns (`<= 20,000`) trigger once probes exceed `max(256, poCard / lookupCost)`; larger patterns (`20,001..500,000`) require `poCard / 2` probes so medium-fanout queries (`F1`, `S4`, `L2-02`) do not pay a full `PO` scan for only ~15k probes while high-probe joins (`L2-01`: `120k` probes on `83k` triples) still trigger and drop `495.9 → 95.1 ms` (`5.2×` faster, `7.7×` less JVM CPU `1,303 → 170 ms` on WatDiv SF2300 `251.0M`). A single sequential `PO` scan builds a compact `HashSet<Resource>` (preserving multi-graph multiplicity when needed, aborting cleanly above `MAX_SEMIJOIN_SCAN = 600,000`), turning remaining probes into `O(1)` hash checks with a volatile `anyActive` fast path so non-qualifying queries pay zero overhead. Also fixes `hasMultiBlockReuse` to count only pattern-owning `Projection` scopes (excluding linear nested projections) and fixes `RyaEvaluationStrategy` so top-level SPARQL 1.1 `DESCRIBE` named constant `Var`s are never swallowed by `StoreStatementPatternStep`.
- **`O55c` (Calibrated predicate-only counted semi-joins & variable-object maps in `AdaptivePredicateCache`):** extends `AdaptivePredicateCache` to predicate-only lookups `(?s, <p>, ?o)` using the already-prefetched `cachedPredicateCount(p)` (zero extra planning I/O):
  - `CountedPattern` `(?s, <p>, ?unused)` builds a subject-only `SemiJoinSet` (zero object values stored) with threshold `max(256, pCard / lookupCost)` for `pCard <= 10,000` and `max(512, pCard)` above `10,000` (so native `RocksCount` stays untouched on broad OPTIONALs like WatDiv `C3`'s `age`/`gender`).
  - Variable-object `(?s, <p>, ?o)` (e.g. `L5`'s `?v0 <jobTitle> ?v1`) builds a compact `Map<Resource, Object>` (`Value` for single-valued subjects, `List<Value>` for multi-valued) only once cumulative probes reach `max(512, pCard / 2)`, consumed directly by `BatchedJoinStep`'s zero-allocation `adaptiveStreaming` path without `Statement` or `LookupKey` boxing.
- **`O55d` (In-memory inner-join pre-filter in `EntityPrefetchStep`):** when an `EntityChain` has `>= 2` patterns and `source.hasAdaptiveTables()` is active, `EntityPrefetchStep.keysFor(...)` checks inner-join (`!(link instanceof LeftJoin)`) patterns against `AdaptivePredicateCache` in RAM (`isAdaptiveNoMatch`) before collecting disk prefetch keys — skipping all wasted sibling `SPO` lookups (e.g. `S3` skipping `caption`/`hasGenre` after `type=ProductCategory11` misses; `C2` skipping `includes`/`homepage` after `eligibleRegion`/`jobTitle` miss).
- **Measured (`O55c` + `O55d`, native PGO `-Xmx6g -Xms6g`, 100/100 exact parity with QLever):**
  - **WatDiv SF100 (`10.9M`):** overall 100/100 geo-mean **`1.8 ms`** vs QLever `8.6 ms` (**`4.91×` faster**), now beating QLever on **every shape including Complex (`46.1 vs 53.6 ms`)** — `C2` `32.0 → 27.2–27.8 ms` (`-15%`, `1.28×` faster than QLever `34.8 ms`), `C1` `13.8–14.0 ms` (`1.5×` faster), `L5-02/03` `6.7 → 6.2 ms` (`L5-04` `1.7 ms`, zero regression), `S3` `2.8–3.1 ms` (`1.7–1.9×` faster than QLever `5.2 ms`).
  - **WatDiv SF1000 (`109.1M`, `4.00 GB`, loaded in `195 s` at `563k stmts/s`):** overall 100/100 geo-mean **`8.7 ms`** vs QLever `11.9 ms` (**`1.37×` faster** — Star `2.8 vs 6.5 ms`, Snowflake `6.6 vs 15.7 ms`, Linear `4.5 vs 4.2 ms`); `L5` `79–80 ms` (`L5-03` `4.0 ms`), `S3-02/03/05` `23.7–24.0 ms`, `C1` `85–88 ms`, `C3` (`4.29M` rows) `3.11 s` (down from `3.25 s`).

**Measured (RocksDB PGO native executable, 12-core macOS, 0 row-count mismatches, [Phase 8.35](../PERFORMANCE-REVIEW.md#phase-835-o55-cost-based-text-cardinality--small-po-semi-joins-38-ms--329-searchgeo-528-ms-all-40-bsbm-bi-o12-spark-datasource-v2-live-on-hbase--accumulo-and-w3c-sparql-1112-compliance)):**
- **Full-Text + GeoSPARQL (`compare-search.sh`, 1.2M triples, 40/40 parity):**
  - Overall geo-mean: **`6.3 → 3.8 ms`** (**`32.88×` faster** than unindexed `123.9 ms`, up from `19.70×`).
  - `H01` (hybrid text + geo + rating): **`32.5 → 2.9 ms`** (**`11.2×` faster** than `v1.1.15`, **`88.0×` faster** than unindexed `252.0 ms`).
  - `T05` (`ex:city` + `maritime AND NOT cargo`): **`53.2 → 14.1 ms`** (**`3.77×` faster** than `v1.1.15`, now **`1.10×` faster** than unindexed `15.5 ms` — zero slowdowns on any template).
- **BSBM BI 10.1M:** all `40/40` geo-mean **`54.4 → 52.8 ms`** (`B01` all-5 **`208.4 ms`**, `B03` all-5 **`45.0 ms`**, `B04-03` **`2,677.9 ms`**, `B08` all-5 **`418.2 ms`**); `20`-comparable **`45.2 → 45.0 ms`** (**`11.86×` faster than Oxigraph `534.0 ms`**, `B04` **`14.5 ms`** = **`15.22×` vs QLever** / **`42.96×` vs Oxigraph**).
- **BSBM Explore 10.1M:** **`1.1 ms`** across all `60/60` (`E05` `12.6 ms`, `E06` `19.4 ms`, `E09` `DESCRIBE` `0.4 ms`).
- **RDF 1.2 3.9M:** **`0.62 ms`** across all `40/40` (**`258.2×` faster than Oxigraph `160.1 ms`**, `R05` **`0.48 ms`** = `31,558×`).

**Verified:** `IndexSearchOptimizerTest`, `AdaptivePredicateCacheTest`, `W3cSparqlComplianceIT`, official W3C `w3c/rdf-tests` SPARQL 1.1 & 1.2 runner (`708 / 761` = `93.0%`), full 5-module RocksDB verification, and native `smoke-test.sh` (`75/75`).

#### 20.3.24 Parallel bushy hash join and build-side reverse-probe (O58, O58b)

**The problem.** In multi-star bridge queries such as WatDiv `C2` (10 patterns across `Retailer → Offer → Product ?v3`, `User → Purchase → Product ?v3`, and `Product ?v3 → Review`), any left-deep plan starts from one star's tiny anchor (`?v0 legalName ?v1`, 128–12k rows), expands through its hub (`offers`), and must then traverse the *other* star backwards from the bridge variable `?v3` through high-fanout hub edges (`purchaseFor`, `makesPurchase`) before reaching its selective filters (`jobTitle`, `homepage`).

**How it works (`BushyHashJoin`, `BushyHashJoinOptimizer`, `BushyHashJoinStep`):**
- Runs in `RyaQueryOptimizerPipeline` after `LeftDeepJoinOptimizer` and before `SubjectMergeOptimizer` / `CountedPatternOptimizer` on connected conjunctive `Join` trees of 6–16 plain `StatementPattern`s with no outer bindings and no enclosing `LIMIT`.
- Finds cut variables `v` separating at least two branches (`>= 3` patterns each) whose selective internal anchor is at least `15×` smaller than the bridge edge touching `v` (`bridgeCard >= 15 * anchorCard`) and at least 2 hops away from `v` (`Collections.disjoint(anchorPat.vars, bridgeVars)` — leaving 1-hop stars like `C1` left-deep).
- Orders each branch left-deep from its own anchor (preserving `EntityPrefetchStep`, `BatchedJoinStep`, `CountedPattern`, and `AdaptivePredicateCache` independently inside both branches), wraps them in `BushyHashJoin(left, right, v)`, and attaches any remaining components (`C2`'s `hasReview` + `totalVotes`) above the hash join as normal left-deep lookups on the tiny surviving set of `v`.
- **O58b build-side reverse-probe:** When the right (build) branch finishes with a bounded number of distinct bridge keys (`<= 100,000`, e.g., `C2`'s surviving `?v3` products from the selective `User → Purchase` star), `BushyHashJoinStep` switches from scanning the full left branch (`120k+` offers on SF100) to probing a pre-compiled reverse-ordered left plan (`orderPatternsFromBound(leftPatterns, v)`) seeded with those distinct `v` keys via `EagerPartialGroupStep.KeyBatchPlaceholder`. If the build side exceeds `100,000` distinct keys, it falls back seamlessly to the concurrent full left-branch probe.
- `BushyHashJoinStep` executes the right (build) branch on a daemon worker thread (joined to `StoreTrace.current()`, cancelled & awaited cleanly in `handleClose()`), building a compact `HashMap<Value, Object>` (`BindingSet` or `List<BindingSet>`) on `v` and streaming merged rows.

**Measured (native PGO `-Xmx6g -Xms6g`, 12-core macOS NVMe, 100/100 exact parity with QLever):**
- **WatDiv SF100 (`10.9M`):** overall 100/100 geo-mean **`1.7 ms`** vs QLever `8.6 ms` (**`5.12×` faster**); **Complex `34.6 vs 53.0 ms` (`1.53×` faster — sweeping ALL Complex templates!)**: `C1` **`13.9–14.1 vs 20.0 ms`** (`1.43×` faster), **`C2` `15.3–15.7 vs 34.8 ms`** (**`2.24×` faster than QLever**, down from `32.0 ms` baseline and `23.6 ms` O58), `C3` **`184.7–197.5 vs 214.4 ms`** (`1.12×` faster).
- **WatDiv SF1000 (`109.1M`, `4.00 GB`, loaded in `197 s`):** overall 100/100 geo-mean **`8.0 ms`** vs QLever `12.3 ms` (**`1.55×` faster** — Linear `3.7 vs 4.6 ms`, Star `2.5 vs 6.7 ms`, Snowflake `7.0 vs 16.0 ms`); **`C2` dropped `818–890 ms → 612–653 ms` (O58) → `362.7–392.9 ms` (O58b, `2.3×` faster than baseline)**, `C3` (`4.29M` rows) in **`3.13 s`** (`1.37M rows/s`).

**Verified:** `BushyHashJoinOptimizerTest` (including reverse-probe unit test), all `128/128` `tripatha.sail` unit tests, all `258/258` `tripatha.sail` RocksDB ITs, and 100/100 WatDiv SF100 & SF1000 exact parity.

#### 20.3.25 Adaptive two-stage selective inner-filter prefetch (O59)

**The problem.** In selective star queries (`WatDiv S3`, `C1`, `C2`'s inner `User → Purchase` star, `BSBM B01`), `EntityPrefetchStep` batches all patterns of an `EntityChain` in one round-trip for every driver row in the window. When a leading inner-join filter — a `CountedPattern` (`?s <p> ?unused`, e.g., `C1`'s `text` and `contentRating`, ~9% survival) or a ground-object check (`?s <p> <o>`, e.g., `S3`'s `rdf:type ProductCategory11`, 0% survival; `B01`'s `country = JP`, ~9% survival) — eliminates most rows, fetching sibling `StatementPattern`s (`hasReview`, `caption`, `hasGenre`, `rdf:type ?productType`) in the same batch wastes 80–100% of those `SPO` lookups and cell decodings before `AdaptivePredicateCache` even triggers.

**How it works (`EntityPrefetchStep`, `BatchedJoinStep.LookupExtractor`, `StoreTripleSource.Batch`):**
- Computes `stagePrefix`: the leading prefix of inner-join extractors in the `EntityChain` that are cheap selective filters (`CountedPattern` or ground-object `StatementPattern` without context vars) followed by at least one non-filter pattern.
- For windows of `>= 16` rows while `stagingEnabled` is true:
  1. **Stage 1:** Fetches only `extractors[0 .. stagePrefix - 1]` (updating `AdaptivePredicateCache` probe counts and materializing `O55b`/`O55c` tables before sibling keys are ever built).
  2. Filters the window's rows against Stage 1's results (`StoreTripleSource.matchesStageBatch`, checking `AdaptivePredicateCache`, `stageBatch`, and `O48b` query caches).
  3. **Adaptive self-disabling:** If `>= 75%` of rows survive Stage 1, sets `stagingEnabled = false` so high-survival chains pay zero extra round-trip on subsequent windows.
  4. **Stage 2:** Fetches `extractors[stagePrefix .. n - 1]` only for surviving rows (skipping Stage 2 completely when 0 rows survive, as in `S3`), and merges both into a single `StoreTripleSource.Batch` (`Batch.merge`, zero-copy when one side's map is empty).
- Because `JoinIterator` evaluates `extractors[0 .. stagePrefix - 1]` first, eliminated rows short-circuit on the cached Stage-1 miss and never trigger unbatched fallback lookups for skipped Stage-2 patterns.

**Measured (native PGO `-Xmx6g -Xms6g`, 12-core macOS NVMe, 100/100 exact parity with QLever):**
- **WatDiv SF100 (`10.9M`):** overall 100/100 geo-mean dropped **`1.8 → 1.6 ms`** vs QLever `8.7 ms` (**`5.48×` faster** — new all-time record!); **Star `0.7 vs 5.5 ms`** (`S3` cut **`3.2 → 1.8–2.9 ms`**, up to **`3.04×` faster than QLever**), **Complex `33.0 vs 54.1 ms` (`1.64×` faster)** — `C1` **`12.1–12.3 ms`** (`1.64×` vs QLever), **`C2` `11.1–11.4 ms`** (**`3.14×` faster than QLever**, down from `15.6 ms`!).
- **WatDiv SF1000 (`109.1M`, `4.00 GB`, 100/100 exact parity):** overall 100-query geo-mean dropped **`8.0 → 7.7 ms`** vs QLever `12.6 ms` (**`1.64×` faster than QLever at 109.1M** — Linear `3.2 vs 4.3 ms`, Star `2.5 vs 6.9 ms`, Snowflake `7.6 vs 17.8 ms`); **`S3` cut `60.5 → 18.7–20.7 ms` (`3.1×` faster)**, **`C1` cut `130–152 → 84.4–105.9 ms` (`1.6×` faster)**, **`C2` cut `363 → 330.4–338.1 ms` (`2.7×` faster than baseline)**.
- **BSBM BI (`10.1M`, 37 comparable queries vs QLever):** **`38.8 vs 36.5 ms`** (`B01` cut `162.4 → 139.4 ms`, `B04` `29.8 vs 754.7 ms` = `25.3×` faster, `B02` `8.6 vs 87.2 ms` = `10.2×` faster, `40/40` solved while QLever OOMs on `B04-03`).

- **Multi-filter chains & selective ordering (`O59b`):** `RyaEvaluationStrategy.entityChain` sorts leading contiguous inner-join ground-object / `CountedPattern` links by ascending `resultSizeEstimate` so the most selective filter always runs first (e.g., `o:observedProperty` before `rdf:type`). On local stores (`lookupCost <= 10`, i.e., RocksDB), `EntityPrefetchStep` also stages the first filter when *every* pattern in a multi-pattern chain is a filter (`stagePrefix = 1`). On distributed stores (`lookupCost > 10`), multi-filter staging stays off: measured on 2B Accumulo (`b2b_`, `class-value`, `45,199` rows), staging cut scans `1,298 → 748` (−42%), ranges `369,483 → 229,943` (−38%), cells `415,361 → 275,821` (−34%), and client JVM CPU `13.4 → 10.4 s` (−23%), but increased wall p50 `26.7 → 47.4 s` (+77%) because same-subject keys share one RFile block and a second sequential RPC doubled round trips while shrinking Stage 2 below `lookupthreadkeys=256`.

**Verified:** `EntityPrefetchIT.twoStageSelectiveFilterPrefetchSkipsDeadSiblingLookups`, `StreamingHashJoinIT.entityPrefetchStagesMultiFilterChains`, all `128/128` `tripatha.sail` unit tests, all `265/265` `tripatha.sail` RocksDB ITs, and 100/100 WatDiv SF100, SF1000 & BSBM BI parity.

#### 20.3.26 Streaming sorted-order `PO` group-count (O60)

**The problem.** Single-predicate object histograms (`SELECT ?o (COUNT(?s) AS ?n) WHERE { ?s <p> ?o } GROUP BY ?o`, such as `rdf:type` class counts on real-world knowledge graphs) previously decoded every subject IRI, allocated a `RyaStatement` and `BindingSet` per triple, and hashed every object into `FastGroupStep` — even though `po` rows (`p 00 o 00 s 01 type`) are already physically sorted by object bytes `o`.

**How it works (`RyaStoreQueryEngine.groupCountByObject`, `SortedPoGroupCountStep`):**
- Triggers in `RyaEvaluationStrategy.prepare(Group, context)` on single-key `COUNT(*)` / `COUNT(?s)` / `COUNT(DISTINCT ?s)` over `?s <p> ?o` with no dataset, no context variable, and non-hashed row layout.
- Scans `po` directly through `Store.scan` (preserving visibility, TTL, and cross-thread cancellation across RocksDB, Accumulo, and HBase), comparing raw `(o, type)` byte slices (`Arrays.equals`) without decoding subjects or allocating statements per triple, spilling only rare same-bytes mixed-type collisions into a tiny per-group map, and decoding each distinct object once via `WholeRowTripleResolver.deserializeObject`.

**Measured (native PGO `-Xmx6g -Xms6g`, YAGO 4.5 16.48M unique Wikidata + Schema.org triples):**
- `Y01-top-classes` (`SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s rdf:type ?c } GROUP BY ?c ORDER BY DESC(?n) LIMIT 15`): **`62.2 → 44.2 ms` (`1.41×` faster)**, exact `15 == 15` parity with QLever.

#### 20.3.27 Level-synchronous batched BFS for transitive property paths (O61)

**The problem.** RDF4J's default `ArbitraryLengthPathIteration` issues one individual store lookup per visited node during `p+` / `p*` traversal (e.g., 11,975 sequential lookups for `rdfs:subClassOf+ <schema:Organization>` on YAGO 4.5).

**How it works (`BatchedArbitraryLengthPathStep`):**
- Triggers in `RyaEvaluationStrategy.prepare(ArbitraryLengthPath, context)` on single-predicate `p+` / `p*` paths (`minLength <= 1`, no context var, no dataset) when exactly one endpoint is bound (forward on `SPO` or reverse on `PO`).
- Expands one full BFS frontier level at a time via `StoreTripleSource.fetch` (`BatchLookup`, chunked to 1,000 keys/batch), keeping separate `emitted` and `expanded` sets to preserve exact SPARQL 1.1 cycle and self-loop semantics (`a p a` emits `a` for `p+`).

**Measured (native PGO `-Xmx6g -Xms6g`, YAGO 4.5 16.48M unique Wikidata + Schema.org triples):**
- `Y02-subclass-path` (`?sub rdfs:subClassOf+ <schema:Organization>`, `11,974` rows): **`53.0 → 20.5 ms` (`2.59×` faster)**, exact `11,974 == 11,974` parity with QLever.

**Verified (`O60` & `O61`):** `SortedPoGroupCountAndPathIT` (mixed types, `COUNT` vs `COUNT(DISTINCT)`, visibility labels, forward/reverse/cyclic/self-loop/`p*` paths), `ArbitraryLengthQueryIT`, `W3cSparqlComplianceIT`, and full `tripatha.sail` RocksDB ITs.

#### 20.3.28 Raw UTF-8 subject-bytes open-addressing `AdaptivePredicateCache` (O62)

**The problem.** Ground-object adaptive semi-joins (`O55b`, e.g., `(?s, <p>, <o>)` on `WatDiv L2`, `S3`, `F4`, `BSBM B01`) previously materialized `HashSet<Resource>` by scanning full `RyaStatement` objects through `queryEngine.query()`, allocating a `RyaStatement`, `RyaIRI`, `SimpleStatement`, `SimpleIRI`, and `HashMap.Node` per subject, and capped the low-threshold tier at `20,000` rows.

**How it works (`AdaptivePredicateCache.RawSubjectSet`, `SubjectBytesScanner`):**
- Uses `RyaStoreQueryEngine.subjects(predicate, object, null, null, conf)` directly on non-hashed layouts to stream raw UTF-8 `byte[]` subjects from `po` without decoding predicates, objects, or RDF4J statements.
- Stores subjects + multiplicities in a compact power-of-2 open-addressing `byte[][]` / `int[]` table (`RawSubjectSet`, FNV-1a hash), probing ASCII `IRI`s directly from `String.charAt` with zero allocation per lookup (falling back to UTF-8 bytes for non-ASCII IRIs and `BNode`s), and raises `SMALL_SEMIJOIN_CARD` from `20,000` to `60,000`.

**Measured (native PGO `-Xmx6g -Xms6g`, 12-core macOS NVMe):**
- **WatDiv SF100 (`10.9M`, 100/100 exact parity with QLever):** **`1.6 ms`** vs QLever `8.6 ms` (**`5.35×` faster**; `F4` **`1.8–2.1 ms`** = `25.7×` faster than QLever, `C2` **`11.3 ms`** = `3.07×` faster).
- **BSBM 100M (`100,061,705` triples, `-pc 285000`, all 5 engines on Explore + Tripatha vs QLever on Explore+BI):**
  - **5-engine 100M Explore (33 comparable queries):** **Tripatha `2.1 ms`** vs Virtuoso `1.5 ms`, **Oxigraph `3.1 ms` (`1.43×` faster)**, **Fuseki `5.7 ms` (`2.67×` faster)**, **QLever `23.1 ms` (`10.73×` faster)** — `#1` of all 5 on `E06` (`119.1 ms`, `1.98×` vs Fuseki, `3.01×` vs Virtuoso, `3.09×` vs QLever, `26.1×` vs Oxigraph).
  - **100M Explore + BI (55 comparable, 60/60 solved by Tripatha):** **Tripatha `13.9 ms`** vs QLever `47.3 ms` (**`3.41×` faster**; QLever OOM'd on `B04-03` while Tripatha solved all `60/60` with zero timeouts/OOMs).

**Verified:** `AdaptivePredicateCacheTest.rawSubjectBytesSemiJoinHandlesAsciiNonAsciiAndMultiplicity`, `BulkLoadAndAdminCliTest`, expanded `tripatha.standalone/smoke-test.sh` (77/77 checks on native PGO), WatDiv SF100 (100/100), and 100M BSBM (all 5 engines).

#### 20.3.29 Bounded-memory streaming `PO` hash-join fallback for high-probe large predicates (O63)

**The problem.** `AdaptivePredicateCache` (`O55c`) caps in-memory right-side predicate maps at `500,000` triples so large predicates (`> 500k` rows) never promote tens of megabytes into GraalVM Native Image Serial GC old-gen. When a `BatchedJoinStep` probes a predicate larger than `500k` triples hundreds of thousands of times (especially on distributed backends Accumulo/HBase where remote point-lookup RPCs cost `20–35×` a sequential scan), random `SPO` point lookups dominate wall-clock time.

**How it works (`BatchedJoinStep.DirectBatchedJoinIteration`, `RyaStoreQueryEngine.scanPredicateForSubjects`):**
- Tracks cumulative unique probes per `DirectBatchedJoinIteration` against constant-predicate patterns `(?s, <p>, ?o)` whose prefetched cardinality exceeds `MAX_SEMIJOIN_CARD` (`500,000`, up to `500M` for multi-billion-triple stores).
- **Value-range pushdown (`O63c`):** When the right side of an inner `BatchedJoinStep` is `Filter+(ValueRangePattern)` (no context var, non-empty ranges), `RyaEvaluationStrategy.batchedJoin` lifts the `Filter`(s) above `BatchedJoinStep` so `DirectBatchedJoinIteration` handles the `ValueRangePattern`, sizes `scanCard` from `ValueRangePattern.estimate(pCard)`, and streams only the bounded `po` value ranges via `RyaStoreQueryEngine.scanValueRangesForSubjects` (sliced across `po` splits via `O63b`, skipping out-of-range slices).
- Once cumulative probes exceed `max(32_768, scanCard / ratio)` (`ratio = 2` on local multi-threaded RocksDB so hot in-cache parallel `BatchScan` is never regressed, and `max(2, lookupCost / 2)` on distributed Accumulo/HBase), buffers bounded left-side chunks (`131,072` rows, ~15 MB transient heap) into a compact open-addressing raw UTF-8 subject-bytes map (`RawSubjectLeftMap`) instead of materializing the right predicate.
- Streams `po` once per chunk through `RyaStoreQueryEngine.scanPredicateForSubjects`, probing raw UTF-8 subject slices with zero allocation and decoding only matched objects via `WholeRowTripleResolver.deserializeObject` while preserving cell visibility, TTL, and read snapshots. Small remainders (`< minChunk`) finish via normal batched lookup.
- **Parallel `po` slicing (`O60b` & `O63b`):** When `query.join.mergeslices > 1` and `predicateBoundaries` returns split points for `<p>`, both `SortedPoGroupCountStep` (`O60b`) and `BatchedJoinStep` (`O63b`) open all slice scans on the query thread and scan them in parallel on `SubjectMergeStep.SLICE_THREADS` (summing per-object counts for `O60b`; lock-free concurrent probing of `RawSubjectLeftMap` into a bounded `SliceQueue` for `O63b`).

**Measured & verified:**
- On 10M BSBM (`bsbm-28500`), calibrating `STREAM_MIN_PRED_CARD = 500,001` avoids over-scanning `285k`-row predicates (`B01-01` stays `119.3 ms` vs `242.0 ms` when triggered early at `8,906` probes; `B03-01` stays `50.8 ms`), keeping hot local parallel `BatchScan` at full speed while protecting large high-probe joins (`> 500k`) with bounded memory.
- Verified by `StreamingHashJoinIT` (exact bag-semantics parity across single/multi-valued objects, duplicate left subjects, missing subjects, typed literals, and strict multi-tenant visibility isolation) and `MultiTenantVisibilityAuditIT` (concurrent multi-tenant zero-leak audit across `O58`–`O63` with `TENANT_A`, `TENANT_B`, `TENANT_A|TENANT_B`, and `TENANT_A&SECRET`).

#### 20.3.30 Adjacent-range SST fast-stepping (`O64`) and 0-key / N-key / `SAMPLE` `FastGroupStep` (`O65`)

- **`RocksScan` adjacent-range fast-stepping (`O64`):** When `RocksScan` advances monotonically between sorted non-overlapping ranges (e.g. `EntityPrefetchStep` chains probing multiple predicates of the same subject in `spo`), it steps up to `NEXT_BEFORE_SEEK = 4` `iterator.next()` calls inside the current 4 KB SST data block before falling back to a full LSM-tree `iterator.seek(lower)`, and uses a single-boolean `hasSimpleFilterCheck` fast path in `accepts()` when no family/column/timestamp/regex/suffix filters are active.
- **`FastGroupStep` 0-key, N-key, and `SAMPLE` (`O65`):** Extends `FastGroupStep` beyond 1–2 keys to handle `0`-key global aggregates (`SUM`/`AVG`/`MIN`/`MAX`/`COUNT` without `GROUP BY`, zero `HashMap` lookups, exact SPARQL 1.1 empty-input semantics), `3+`-key `GROUP BY` via `ArrayKey`, and `SAMPLE(?v)`. Verified by `TopKAndFastGroupTest.fastGroupZeroKeyMultiKeyAndSampleParity`, `W3cSparqlComplianceIT`, `BatchedJoinIT`, `EntityPrefetchIT`, and `tripatha.rocksdb` (27/27).

#### 20.3.31 Parallel value-range × entity-index star hash join (O67)

**The problem.** When a large `ValueRangePattern` (`50K–2M` rows, e.g. 2B `class-value-int` `?co o:numberOfEmployees ?n FILTER(?n >= 100)` with `528,203` rows) drives a left-deep join followed by 2+ constant-predicate/constant-object star patterns on the same subject (`?co a o:Company ; o:industry <industry/0>`), `SubjectMergeOptimizer` previously skipped the join because its driver was not a constant star. `EntityPrefetchStep` then issued `2 × 528,203 = 1.05M` random `spo` point lookups into `42.9 GB` `b2b_spo`, timing out at `>180 s`.

**How it works (`SubjectMergeOptimizer.maybeRewriteValueRangeStar`):** on distributed stores with server-side entity intersection (`everyStarPattern`, `ratio >= 15`) and no enclosing `LIMIT`, when a default-scope `ValueRangePattern` (or `Filter+(ValueRangePattern)`) with `50,000 <= vrCard <= 2,000,000` is followed by `>= 2` constant star patterns on the same subject whose shortest star satisfies `shortestStar <= ratio * vrCard`, `SubjectMergeOptimizer` rewrites the subtree into `BushyHashJoin(left = SubjectMergeJoin(subject, stars), right = valueRangeArg, subject)`. `BushyHashJoinStep` builds the hash map from the sequential `po` value-range scan concurrently while `SubjectMergeJoin` streams the server-side `b2b_entity` intersection, eliminating all `spo` point lookups. When `shortestStar > ratio * vrCard` (e.g. 2B `class-value`, where `shortestStar = 11.7M > 35 × 185K`), the guard keeps `EntityPrefetchStep` (`30.5 s` vs `35.2 s`).

**Measured (2B 8-tserver Accumulo 2.1.6 cluster `b2b_`, 1 warm-up + 3 timed runs):**
- `class-value-int` (`42,522` rows): **`>180 s` timeout (`>1.05M` `spo` ranges) → `11.5 s` p50** (`11.6 s` p90, `1.4 s` query CPU, **`7` scans**, **`21` ranges**, `2.49M` cells, zero `spo` lookups — **>16× faster**).
- **Verified:** `SubjectMergeOptimizerTest.hashJoinsLargeValueRangeWithEntityIndexStar`, `StreamingHashJoinIT` across RocksDB, Accumulo, and HBase.

### 20.4 Stars: merged, then intersected in the servers

The workload chosen as the target at 10^12 (on 2026-11-16) is "all entities matching X": entities of large classes selected by several properties and values, such as the people of one nationality who work for one company:

```sparql
SELECT ?x WHERE { ?x a :Person ; :worksFor :Acme ; :nationality :IT }
```

Such a star is the shape that grows worst. Each pattern's list of subjects grows with the store, and at 10^12 the lists of large classes and common values hold billions. Planned as joins, the star is driven by its shortest pattern, and the others are looked up once per driver row. `class-large` asked for 41,284 lookups to return 14,379 rows, and on Accumulo the lookups were 96 to 99 % of its time.

#### 20.4.1 Merge joins (O22)

**The idea.** In `po`, the rows of one predicate and object are `p 00 o 00 s`: the pattern's subjects, sorted. Read the star's lists side by side, keep the subjects found in all of them, and each list is read once, in sequence.

**Merge or look up.** Reading a list costs its length in cells read in sequence. Looking up the shortest list's subjects in it costs that many lookups. A lookup costs as much as about 35 cells read in sequence on Accumulo, 20 on HBase and 8 on RocksDB (measured on the join benchmark). So:
- a pattern at most that many times as long as the shortest is merged;
- the others are looked up, for the merge's rows only;
- the counters give the lengths.

**How it works** ([section 13.6](#136-merge-joins-a-stars-constant-patterns-intersected)):
- `SubjectMergeOptimizer` finds the star's constant patterns in a left-deep chain of joins.
- `SubjectMergeStep` opens one range per list and advances them together, comparing subjects as unsigned bytes. That is the UTF-8 order the rows are stored in; Java's `String.compareTo` isn't.
- A subject with n1 statements in one list and n2 in the other gives n1 × n2 rows, as the nested loop does.
- The merge becomes the chain's driver, so batched joins and entity chains run above it as over any driver.

**Threshold check on the 10M RocksDB store (2026-12-13).** In [the Phase 8 comparison](../PERFORMANCE-REVIEW.md#join-choices), `class-3` had a shortest list of 2,532 and a country list of 47,218. Raising the ratio from 8 to 35 admitted that list and cut the range count from 5,068 to 323, while the number of cells read grew from 5,379 to 50,010. Both plans returned the same 312 people. The default stays at 8.

**Threshold check on the 500M Accumulo store (2026-12-13).** Raising the ratio from 35 to 46 admitted the country list for the [three class queries](../PERFORMANCE-REVIEW.md#phase-843-lookup-parallelism-and-merge-selection). The client intersected the lists across 16 entity shards because the tablet servers could not load `EntityIntersectingIterator`. On `class-2` p50 fell from 11.97 to 3.50 s, ranges from 52,507 to 34 and cells read rose from 59,640 to 2,414,680. With server intersection, the planner can admit both lists at the default ratio (20.4.4).

**When it doesn't apply:** without counters, with a dataset or `query.limit`, with the hashed row layout, and for value conditions, whose ranges are sorted by value and then by subject.

**Why not RDF4J's own merge join:** it joins two inputs at a time, decides with a fixed factor of 10, relies on its comparator matching the stored order, and turns off the batched joins above it.

**Why not a leapfrog on the client** (seeking each list to the next candidate): a seek inside an open scan is a new range, that is a lookup. Seeking belongs in the servers (20.4.4).

**Setting:** `query.join.mergeratio`; unset, the store's `Capabilities.lookupCost()`. Endpoint `tripatha.join-merge-ratio`, 0 for off.

**Measured** (10M):

| Query | Accumulo, off → on | HBase, off → on | RocksDB, off → on |
|---|---|---|---|
| `class-large` (lists of 20,640, 93,492 and 133,578) | 1,446 → 137 ms (41,284 lookups → 6 ranges) | 506 → 149 ms | 141 → 101 ms |
| `class-2` (2,532 and 47,218) | 267 → 47 ms | 57.6 → 52.2 ms | not merged: 18.6 times the shortest |

Merging a list 137 times the shortest, the whole Person class, was 20 % slower than looking it up on Accumulo and 5.5 times slower on HBase: the ratio prevents it.

#### 20.4.2 Slices, and subjects only (O24)

**The problem.** Profiled on `class-large`'s merge of 247,677 cells:
- **RocksDB,** 172 ms, all of it on the query thread: 44 % decoding cells into statements, 40 % decoding RocksDB's keys, 7 % comparing subjects as strings.
- **Accumulo,** 176 ms, of which 55 ms was the query thread's CPU (42 % decoding, 41 % the network client). The rest was waiting for the servers.

**The ideas:**
1. **Subjects only.** The merge needs each cell's subject, nothing else. It is cut from the row as bytes, between the known `p 00 o 00` and the type suffix. No statement is decoded, and only matches become values.
2. **Slices.** Cut the subject space at `spo`'s split points, the same cut for every list, and intersect each slice on a thread of its own. RocksDB has no split points, so it uses the ones planned for it, or the first rows of its files.

**How it works** ([section 13.6](#136-merge-joins-a-stars-constant-patterns-intersected), items 4 and 5):
- **Scans** are opened on the query thread, since the trace belongs to it, and each slice's thread reads and closes its own (RocksDB's native scanners must not be closed while another thread reads them).
- **Matches** are handed over in chunks of 32, doubling to 1,024. Handed over one at a time, they cost 45 % more CPU.
- **When lookups follow the merge,** the slices are emitted in subject order, so the lookups read nearby rows.
- **Otherwise every slice feeds one queue.** Emitted in order, a later slice got only a few thousand matches ahead of the query thread, and at 100M 4 slices were barely faster than 1.

**Setting:** `query.join.mergeslices` (4). 8 gained up to 4.3 times on RocksDB, but one query would take 8 threads.

**Measured:**
- **4 slices against 1,** at 10M: 1.6 to 2 times faster on Accumulo and HBase, 3 times on RocksDB (`class-large` 93.5 → 29.9 ms).
- **At 100M, after the shared queue:** `class-large` 943 → 258 ms (3.7 times), where it had been 11 % faster.

**At 10^12** this divides the time by a constant: every list still crosses to one client. That is what 20.4.4 is for.

**Cancellation check** (2026-12-12). Both blocked-reader tests in `SliceCancellationTest` exceeded two seconds before the change. Both now finish within that bound. With the shared queue implementation on RocksDB 10M, `class-large` took 29.36 ms with four slices and 85.75 ms with one, returning 14,379 rows either way (4 warm-ups and 12 timed runs).

#### 20.4.3 A large pattern on its own, read as a merge (O7a)

**The problem.** A star pattern that no other list joins was read as one `po` range through one scanner, every cell decoded into a statement on the query thread:
- a whole class (`SELECT ?s { ?s a o:Sensor }`);
- its count, without the entity index;
- a class driving a chain of lookups.

At 100M a class of 534,313 members took 270 ms, all of it CPU on that thread.

**The idea.** It is one subject-sorted list: read it as a merge of one list, and it gets 20.4.2's subjects and slices.

**When:** the pattern is evaluated once per query, with only unary operators, unions and the left sides of joins, OPTIONALs and MINUS above it. Its `po` counter is at least `query.join.mergesingle` (10,000; endpoint `tripatha.join-merge-single`), and no shorter `LIMIT` caps it.

**Measured:**

| Query | RocksDB 10M | RocksDB 100M | Accumulo 10M |
|---|---|---|---|
| `class-scan` (the class's members) | 27.5 → 9.9 ms (2.8×) | 279.5 → 57.4 ms (4.9×) | 39.2 → 17.1 ms (2.3×) |
| `count-class` (their count) | 27.2 → 12.7 ms | 260.9 → 60.9 ms | 38.9 → 17.4 ms |
| `class-label` (a lookup per member) | −13 % | −16 % | unchanged: the lookups are the time |

At 500M on the user's cluster, `class-scan` returned 2.67M rows in 4.2 s.

Whole-predicate scans use the separate path in section 20.4.6.

#### 20.4.4 The entity index: stars intersected by the store (O23)

**The problem.** A merge reads every list on the client. At 10^12 `class-large`'s merge would read about 25 billion cells, some 4 hours on one thread, every cell crossing to one client; and its count, `class-count`, would read the same to return one number. On 2026-11-17 it was decided that the intersection had to move into the servers.

**The idea.** A second copy of the `po` lists, sharded by subject. A subject's postings are all in one shard, so a star's answer is the union of each shard's own intersection, which each server computes for its shards, in parallel, sending back only the matches.

**The table** (`entity`, optional: `index.entity`, endpoint `tripatha.entity-index`):
- **Row:** a shard, `murmur3(subject) mod shards`.
- **Family:** the term, `predicate 01 object`.
- **Qualifier:** `subject 01 graph 01 qualifier`, so there is one posting per stored statement. A first design keyed on the subject alone would have merged a triple's graphs into one posting, and miscounted the rows.
- **Shards:** a shard is one row, which no backend splits between servers, so the count grows with the store: about one per 200M triples, at least 16 (16 at 10M, about 5,000 at 10^12). It is part of the index's definition, so changing it means a rebuild, and `prepare` chooses it from `--triples`.

**Its matches are answers,** where the text and geo indexes give candidates that are checked again. So a posting must exist exactly when its statement does:
- `dropGraph` deletes postings by the graph in their qualifier;
- turning the index on raises the store to version 1.2.0, so older code refuses to write to it;
- queries use it only when it is READY, and `IndexVerifier` checks it against `spo`.

**The intersection, a leapfrog (O23, O39):** lists are ordered shortest-first, and each list is sought to the largest subject any earlier list is at; whenever a list advances the target, the loop restarts from the shortest list (`break`), so long lists (e.g., `rdf:type`) are never sought until all shorter lists already agree (O39). A long list costs at most as many seeks as the earlier lists' intersection has matches, not its own length.
- **Accumulo:** `EntityIntersectingIterator`, in the tablet servers, returns one key per match, valued the product of the subject's postings per term.
- **HBase:** `IntersectionEndpoint`, a coprocessor endpoint in the region servers (decided 2026-11-19). An HBase filter can't do it: it sees a row's cells as one stream ordered by term, so it can't jump between the terms' lists. A semi-join would move the shortest list whole, which is the problem at 10^12. Four findings shaped the endpoint:
  - an endpoint's scanners skip the region's label filter, so it runs the region's own `preScannerOpen` on each scan, and the caller's labels apply as on a client scan;
  - a shard row is too big for one call, so the endpoint answers in pages (16,384 matches, 4M cells or 2 s), each ending between two subjects and saying where the next one starts;
  - a seek inside a row goes through a filter whose hint names the target column;
  - reading 256 cells after each seek cost more than it saved, so a list reads one cell after a seek, doubling while it is read in order.

  Its protocol is compiled once with protoc 34.0, since HBase 3.0's shaded protobuf refuses newer generated code, and checked in.
- **RocksDB:** the same leapfrog with native seeks, on local threads (`RocksIntersection`).
- **Without the server code** the client intersects the shards: the same answers, every posting read.

**Order:** shards are hash partitions, so matches come in no useful order. When lookups follow, the matches are sorted by subject in runs (the first of 1,024, so a `LIMIT`'s first rows come early, then up to 262,144). Before that, on Accumulo, `class-value-mid`'s lookups in hash order each read and decompressed a block of their own: 6.3 s instead of 2.4.

**Settings:** `index.entity` (off), `index.entity.shards`, `query.entityindex.servers` (on) and `query.useindex`.

**Measured** (10M on Accumulo and RocksDB, 3M on HBase; 16 shards):

| Query | RocksDB, `po` → index | Accumulo, `po` → index | HBase, `po` → index | Cells to the client |
|---|---|---|---|---|
| `class-2` | 8.6 → 3.5 ms | 19.6 → 7.8 ms | 10.8 → 4.3 ms | 49,686 → 314 (Accumulo) |
| `class-large` | 29.8 → 24.3 ms | 62.4 → 24.5 ms | 35.3 → 9.7 ms | 247,657 → 14,382 (Accumulo) |

- **Stars** are 2.3 to 4 times faster on Accumulo and RocksDB, and 39 to 81 % faster on HBase, with 15 to 160 times fewer cells reaching the client.
- **Value stars** are 5 to 10 % slower: their matches are each looked up for their value, and that is most of their time.
- **The client's own intersection** reads the same postings as the `po` lists. It gained little at 10M.

**Distributed Accumulo at 500M (2026-12-13).** With the [iterators installed on eight tablet servers](../PERFORMANCE-REVIEW.md#phase-844-server-side-intersection), the planner intersected two or three lists across 16 shards. At the default ratio of 35, enabling server intersection cut median latency from 12.03 to 0.47 s on `class-2`, 9.10 to 1.57 s on `class-3` and 9.36 to 2.57 s on `class-attrs`. The two-list client merge at ratio 46 also beat the standard client plan, but transferred over 2.4M cells per query. With server intersection, the traces recorded 7,151, 7,152 and 22,140 cells respectively, including planning. These are client-visible cells. The trial used one client and did not measure tablet-server CPU.

**Distributed Accumulo at 1B (2026-12-17, O39 + O40 + O41).** On `b1b_` across eight tablet servers ([Phase 8.11](../PERFORMANCE-REVIEW.md#phase-811-multi-client-online-ingest-batch-rebuild-o5-and-1b-intersection-optimizations-o39-o40)), adding the shortest-first leapfrog short-circuit (O39) across `EntityIntersectingIterator`, `RocksIntersection`, and HBase `Leapfrog` together with adaptive `joinMergeSlices` scaling in `SparqlOperations` (O40) cut 1-client median latency from `3.38 → 1.21 s` on `class-3` (2.8×), `11.43 → 2.75 s` on `class-attrs` (4.2×), and `2.84 → 1.68 s` on `class-3-count` (1.7×). Under concurrency at 32 clients, aggregate throughput rose **+69%** (`1.00 → 1.69` req/s), p50/p95 latency fell from `26.21 / 31.67 s` to `13.09 / 18.91 s`, and tablet-server CPU per 44 queries dropped **44%** (`927.0 → 517.8 s`). Distributing `SubjectMergeOptimizer` over inferred `FixedStatementPattern` subproperty/subclass expansions (O41, up to 16 branches, [Phase 8.14](../PERFORMANCE-REVIEW.md#phase-814-1b-full-text-geospatial-and-rdfsowl-inference-b1b_)) cut 1B inferred `member-country` (12,210 rows) from `17.63 s` (`90,649` ranges) to **`614.8 ms`** (`40` ranges, **28.7× faster**, **70× less query CPU**).

**Live 4-RS Apache HBase 3.0.0 cluster (2026-12-19, `hb30_`, 10M triples, Java 25, `VisibilityController`, [Phase 8.23](../PERFORMANCE-REVIEW.md#phase-823-bsbm-o45-fixes--speedups-100m-labelled-hbase-spark-build-and-live-hbase-300-server-side-endpoints)).** Deploying `tripatha.hbase.coprocessor` onto a live 4-RS Apache HBase 3.0.0 cluster (16 entity shards, `VisibilityController` active) validated `IntersectionEndpoint` end-to-end with 100% row/value parity against client fallback (`tripatha.entity-index-servers=false`): `class-2` **`249.3 → 58.3 ms` (4.28×)**, `class-3` **`207.6 → 60.0 ms` (3.46×)**, `class-attrs` **`171.9 → 142.0 ms` (1.21×)**, `class-large` (14,379 rows) **`486.7 → 122.8 ms` (3.96×)**, `class-count` (14,379) **`428.9 → 98.2 ms` (4.37×)**, `class-3-count` (21) **`149.5 → 55.1 ms` (2.71×)**, and `count-sensor` (53,431) **`133.3 → 62.2 ms` (2.14×)**.

**Cost:** about another copy of `po` (17 % more disk; 22.1 bytes per triple at 500M), a load 17 % slower on RocksDB and 21 % on Accumulo, and a server jar to deploy. Built on a loaded store, it took 18 s on RocksDB at 10M.

#### 20.4.5 Counts by the store (O23)

**The problem.** `SELECT (COUNT(*) AS ?n) WHERE { ?x a :P ; :worksFor :Acme }` needs no match on the client, and nor does a class's size. Yet the client received every match, or every member, to count it.

**How it works** ([section 13.7](#137-the-entity-index-stars-shard-by-shard)):
- `SubjectMergeCountOptimizer` wraps a group with no `GROUP BY` whose elements are all `COUNT(*)`, `COUNT(?x)` or `COUNT(DISTINCT ?x)` over a whole star, or over one star pattern.
- `SubjectMergeCountStep` asks the store for each group of shards' count, in parallel, and adds them up.
  - Accumulo: the intersecting iterator's count mode, one cell per shard.
  - HBase: the endpoint's count mode, one cell per shard and page.
  - RocksDB: the matches summed in the process.
- **The first version** asked for every shard in one call on one thread, and was slower than the merge. Counting the groups of shards in parallel fixed it.

**Measured** (Accumulo 10M unless noted):
- `class-count`: 51.8 → 18.9 ms, 247,657 → 19 cells;
- `class-3-count` (a selective intersection of long lists): 61.1 → 14.7 ms; on HBase at 3M 24.8 → 4.6 ms (−81 %);
- `count-class` (a class's size): 45.9 → 11.6 ms (−75 %), on RocksDB 26.3 → 4.4 ms (−83 %).

On [distributed Accumulo at 500M](../PERFORMANCE-REVIEW.md#phase-844-server-side-intersection), `class-3-count` took 9.26 s with client execution and 2.15 s with server intersection at the same ratio of 35. The server plan returned 16 shard counts plus three planning cells, down from 112,130 cells. All strategies counted 7,149 matches. The server count transferred fewer cells than listing the matches, but the latency ranges overlapped.

At 10^12 a count returns one cell per shard instead of one per matching entity.

#### 20.4.6 Whole-predicate slices (O7b)

A large scan with both subject and object unbound can decode statements on several threads. Section 13.6 describes eligibility and cancellation. The trace shows how many slices actually ran. `SubjectMergeIT` checks four scans, row equality and early close.

On RocksDB 10M, `QueryProfile` read all 1,153,585 `rdfs:label` rows in each run. Four slices were requested and the trace showed two scans. These are separate JVMs with two warm-ups and five timed runs each.

| Version | One scan, wall / JVM CPU | Two scans, wall / JVM CPU |
|---|---:|---:|
| Before the cancellation fix | 738.6 / 749.2 ms | 422.4 / 825.2 ms |
| With `SliceQueue` | 758.2 / 797.1 ms | 433.0 / 841.5 ms |

The second pair ran alongside integration tests. Both pairs show a wall-time gain at higher CPU cost. Differences between versions are too small to separate from machine load here. The same store had no internal split for `rdf:type`, so both configurations used one scan. See section 20.3.4 for the measured cost of losing a selective prefix.

### 20.5 One machine: RocksDB and the native executable

#### 20.5.1 The RocksDB backend

([BACKENDS-STUDY.md section 10](../BACKENDS-STUDY.md#10-rocksdb-as-a-third-backend).) A store in a local directory, inside the query's own process:
- **No network:** a lookup is a seek, with no round trip, about 8 cells read in sequence against Accumulo's 35.
- **Accumulo's order without a comparator:** keys are encoded so that RocksDB's own byte order is Accumulo's key order (a `00` byte in a row written as `00 FF`, the row ended by `00 01`). A comparator written in Java would cost a call from native code per comparison.
- **Counters:** RocksDB's built-in `uint64add` merge operator, summed on reads and compactions.
- **Writes:** a flush is one atomic write batch.
- **Labels:** enforced in the scanner.

#### 20.5.2 Key decoding in runs (O19)

**The problem.** `RocksCodec` rebuilt every key a byte at a time, through `ByteArrayOutputStream.write`, a synchronized method. It took 40 to 63 % of the CPU of `prefix`, `range-date`, `count-class` and `type-limit` on RocksDB.

**The idea.** Copy the runs of bytes between escapes in bulk, and remember where the escapes are, so that a key isn't scanned twice (with 20.2.5).

**Measured** with 20.3.3, on RocksDB: `count-class` 71 → 25 ms, range scans 23 to 31 % faster, joins 13 to 19 %.

#### 20.5.3 The native executable's heap

**The problem.** The endpoint compiled ahead of time by GraalVM's native-image took 893 to 1,100 ms on C3-01, where the JVM took 496 ms on the same store. The gap was the runtime, not the query:
- native-image's Serial garbage collector (the only one on macOS, and GraalVM Community's on Linux) sizes its young generation from the minimum heap;
- without `-Xms`, the young generation stayed at about 100 MB, however large `-Xmx` was;
- C3 filled it every 30 to 40 ms, and each collection copied 15 to 25 MB of live windows. Over 13 runs that was 458 pauses and 6.4 s of collection in 15 s: about 38 % of the time.

**The fix:** run a server with `-Xms` as well as `-Xmx`. With `-Xms6g` the young generation grows to about 1.2 GB: 25 pauses and 0.4 s. Raising the young generation's maximum (`-Xmn`, `-XX:MaxNewSize`) and the other collection policies didn't help: the minimum heap is what the policy sizes from.

**Measured** (WatDiv): the complex queries about 21 % faster, C3 38 % (1,001–1,109 → 645 ms); the small queries unchanged.

**Cost:** memory peaks at 1.7 GB instead of about 0.4 GB. So `compare.sh` passes `-Xms` equal to `-Xmx` (`TRIPATHA_MIN_HEAP`), and the README tells servers to do the same. The Docker image keeps no fixed minimum, so small containers still start.

**High concurrency at 100M+ triples (2026-12-25, WatDiv SF1000, `109.1M` statements, 95 comparable queries, `-Xmx6g -Xms6g`):** under heavy multi-client load, native-image's stop-the-world Serial GC caps scaling (`1c 13.6 → 8c 22.7 → 32c 24.9 req/s`, `p50 592 ms`, `p95 4,368 ms`, `0` errors). Running the same `tripatha.standalone` JAR on the JVM with G1GC (`-XX:+UseG1GC`) more than doubled 32-client throughput to **`51.0 req/s`** (`+105%`, `8c 37.3 req/s`), cutting `p50` `3.2×` (`184.5 ms`) and `p95` `2.1×` (`2,124 ms`, ahead of QLever `2,259 ms`, Fuseki `10,702 ms`, and Oxigraph `16,742 ms`). Use the native executable for instant startup / low-memory / low-concurrency deployments, and the JVM with G1GC for high-concurrency (`≥8` clients) single-instance serving.

Details: [section 17.4](#174-running-it).

#### 20.5.4 The profile-guided build

**The idea.** A native executable has no just-in-time compiler to learn which code is hot while it runs. Profile-guided optimization gives it that knowledge in advance: an instrumented build runs a training workload and records which code is hot, and a second build optimizes for it.

**How it works** (`tripatha.standalone/build-optimized.sh`):
1. It builds the instrumented executable.
2. It loads a 1M-triple join-benchmark store (kept in `target/pgo`), and runs the join benchmark's queries against the executable through `CompareBench`.
3. It builds again with `--pgo`.
- **Never trained on WatDiv,** which `compare.sh` measures.
- **Trained at 1M triples** instead of 10M, the profile did about as well (all 100 queries 2.48 ms, against 2.34, within the runs' noise), so the script loads 1M, in 15 s.

**Measured** (WatDiv, two series): all 100 queries 11 to 16 % faster, the complex ones 10 to 19 %.
- `-O3` alone gained less: 2.55 ms over all 100, against the default build's 2.69 to 2.85.
- `-march=native` gained nothing alone. On top of the profile it took C3 from 599 to 503 ms, but it builds for the build machine's CPU only, while QLever and Oxigraph run generic builds, so it isn't used.

**Cost:** Oracle GraalVM only. GraalVM Community, which CI and the Docker image use, has no profile-guided optimization, and its `-O3` is its `-O2`.

Details: [section 17.4](#174-running-it).

#### 20.5.5 Converting blank nodes on output (O37)

**Mechanism.** See section 17.2. Previously each tuple was copied to a new map and each graph statement rebuilt. Rows without blank-node conversions now pass through.

**Measured on 13 December 2026.** A Java 25 probe of the tuple adapter on 50,000 three-binding rows measured 320 → 0 allocated bytes per unchanged row and 60 → 13 ns per row. With a conversion in every row, allocation fell from 384 to 336 bytes but time rose from 41 to 74 ns. The adapter can walk a changed row twice. These are isolated costs, excluding serialization and network time.

### 20.6 10^12 triples: loading

What a load sends, measured with the loader's `dry-run` at 10^12 with statistics and both search indexes, before the work of this section:
- **Per triple:** 1,065 bytes and 11.6 cells, of which 348 bytes and 6.6 cells were counters. That is 1.07 PB to the servers in all.
- **The link:** one 940 Mbit/s link carries about 110,000 triples a second of it.
- **The write path:** at a million triples a second, 10^12 takes 11.6 days. Every cell is written to the write-ahead log, then flushed, then rewritten by compactions, each time on three replicas. No cluster has shown that rate.

#### 20.6.1 Counters summed before they are written; subject counters of 1 left out (O1)

**Summing.** A statement adds 1 to six counters, and to six more in a named graph: 10.8 increments per triple on the loader's data. `CounterBatch` adds up a whole `add` call's increments in memory and writes one cell per counter key, holding the sum ([section 9.3](#93-counters-are-summed-before-they-are-written)). The servers add cells up the same way, so `+3` once equals `+1` three times. Summed per block of 1,000 entities, the loader sends 6.48 counter cells per triple.

**The problem that remained.** Fully summed, a store holds 5.36 counter cells per triple, and 89.5 % of them hold the value 1. The planner reads a missing counter as 1, so those cells tell it nothing. In the subject families most counters are such: a subject rarely has two statements with the same object (`so`, 99.9 % ones) or the same predicate (`sp`, 94 %).

**The idea.** Don't write a counter whose total is 1, when the writer knows it is the total.

**How it works:**
- **Why the loader knows:** the generator writes every statement of a subject inside that subject's entity, and an entity never spans two blocks. Checked over 1.5M triples: none of the 5.6M subject counter keys appeared in two blocks. So a block's sums for `s`, `sp` and `so` are final, and `EntityGeneratorTest` guards that.
- **The policy:** `add(statements, CounterPolicy.SKIP_SUBJECT_ONES)` sums the whole call before writing anything, then leaves out the `s`, `sp` and `so` cells whose sum is 1.
  - **The whole call:** the normal policy writes early once it holds 50,000 keys, and a 1,000-entity block averages about 48,500, so an early write would split some subjects in two, and each half would look like a 1.
  - **Only as its counter's only cell:** a counter has one cell per label, and a reader adds up the ones it can see. A 1 under label A next to an unlabelled cell of the same counter must stay, or a reader holding A reads one too low. That was found on 2026-11-22.
- **The planner's inference branch,** which summed raw counters and read a missing one as −1, now reads it as 1, like the others.
- **The loader option:** `--stats-ones skip|keep` (skip by default), part of the dataset's fingerprint.

**Measured** (`dry-run` at 10^12, both indexes): 8.2 cells sent per triple instead of 11.6 (−29 %), 871 bytes instead of 1,065 (−18 %), `eval` 154 bytes instead of 348. A 940 Mbit/s link carries about 135,000 triples a second instead of 110,000.

**Cost:** a statement whose counter was left out reads 1 instead of 2 if it is added again online, which is within the counters' approximation ([section 11.3](#113-approximate-by-design)).

#### 20.6.2 HBase's counters summed by a coprocessor

**The problem.** HBase has no combiner. Its `Increment` takes the row's exclusive lock, reads the current value, writes the sum, and syncs the write-ahead log, each one on its own even inside a batch. Published measurements put increments 5 to 9 times slower than puts. `eval` receives 6 to 12 counter updates per statement, the largest share of a load's writes, and a hot counter row such as `rdf:type`'s would serialize on its lock.

**The idea:** write each delta as a plain put, never read first, and let a coprocessor add them up, as Accumulo's combiner does.

**How it works** (`CounterObserver`, [BACKENDS-STUDY.md 3.8](../BACKENDS-STUDY.md#38-statistics-counters)):
- **Unique timestamps:** `prePut` gives each delta a timestamp unique for its cell. Otherwise two deltas of one millisecond would have the same key, and one would be lost.
- **Summed reads:** every read of the table asks for all versions, and the observer replaces them with their sum.
- **Folding:** flushes and major compactions fold the versions the same way.
- **Locks:** puts take only shared row locks, and are batched like every other write.

**Modes:** `coprocessor` (the default) or `increment`, HBase's own increments, as a fallback. A table's descriptor decides, so every writer must be configured alike.

#### 20.6.3 Tablet sizing and hot ranges (O2, O68a, O71)

**The problem.** A new table has one tablet, so `prepare` pre-splits the tables before a load. It planned 4 tablets per server:
- at 10^12 on 100 servers, tablets of about 50 GB, which Accumulo would then split during the load, at its 1 GB default, into some 160,000;
- `--triples 1T` was refused (sizes knew K, M and B);
- the progress file held one bit per block and was rewritten whole at every commit: 133.6 million blocks, 17 MB;
- HBase added split points one at a time, waiting for each.

**How it works** ([section 18.2](#182-prepare)):
- **Splits by size:** each table's split points are planned from its estimated size on disk over `--tablet-size` (10 GB). The estimate is the cell bytes a 5,000-entity sample writes, scaled to the dataset, over `--compression` (7, what the statement tables measured). There are at least 4 tablets per server; `--splits N` still asks for N.
- **The same size as the backend's own threshold** (`TableAdmin.setTargetSize`): Accumulo's `table.split.threshold`, HBase's `MAX_FILESIZE`. So tables don't split smaller as they grow. RocksDB doesn't split.
- **HBase splits in rounds:** each round splits every region holding planned points at its middle one, all at once, so n points take about log2(n) waits: 40 points took 9 s on the test cluster.
- **The progress file:** blocks are claimed in order, so it holds a watermark and the few blocks done above it, a few bytes at any size.
- **Hot-predicate `po` sub-splitting (`O68a`):** global quantiles over `po` can leave an entire multi-million-row predicate (e.g. `geo:asWKT` at ~1.85% of 2B triples, `37M` rows) inside a single tablet, serializing `PredicateSliceStep` (`O7b`), `O63b`, and `IndexRebuild` `po`-scans onto one server. For unhashed `po` with `wanted >= 4`, `SplitPlanner.tableSplits` adds up to `min(3, max(1, baseSplits / 8))` internal splits for each predicate holding `>= 1%` of `po` rows that received no global split, capped at `max(4, baseSplits / 2)` total extra splits (verified by `SplitPlannerTest.hotPredicatesInPoGetInternalSplits`).
- **Sizes** take `T`, and `dry-run` reports the counter cells a load and a bulk build would store, per family.

**Hot predicate and text ranges (O71).** On the 1,999,471,319-triple Accumulo store, each range below occupied one tablet. Both `b2b_po` and `b2b_text` had 32 tablets. The [existing-store preview](#182-prepare) chose three internal cuts per selected range using 20,000 generated entities and evaluated them on the next 20,000 random draws. Both terms use `rdfs:comment`. Explicit selection allows targeting a term such as `jimoord` below the automatic 0.5% threshold.

| Range | Planning rows | Validation rows in one tablet | Projected rows across four tablets | Largest share |
|---|---:|---:|---|---:|
| `o:hasResult` | 3,589 | 3,552 | 942 / 903 / 860 / 847 | 26.5% |
| `geo:asWKT` | 2,803 | 2,712 | 687 / 771 / 655 / 599 | 28.4% |
| `gaick` | 2,173 | 2,159 | 559 / 533 / 562 / 505 | 26.0% |
| `jimoord` | 110 | 115 | 37 / 27 / 27 / 24 | 32.2% |

The preview left the live tables unchanged. These figures estimate matching rows per tablet. They exclude other prefixes on the same tablets and give no guarantee of separate server placement or latency gains. Adding tablets costs metadata, balancing and scan setup. The small `jimoord` sample makes it the least certain estimate. On MiniAccumulo with 2,000 entities, the confirmed command split both `rdfs:label` and the `gaick` comment range across four tablets each. No tablet held more than 35% of either range. A repeat added no splits and the loader verified 300 entities. Measure a representative parallel scan before and after a single change once tablets have balanced.

**Live follow-up on 29 December 2026 (O71).** We first applied the three previewed `o:hasResult` boundaries. The full `b2b_po` split list gained exactly those keys, taking the table from 32 to 35 online tablets with 1,999,471,319 entries. The predicate moved from one tablet to four on three tablet servers across two hosts. Counting just this predicate in key order gave 11,916,581, 12,246,575, 12,425,067 and 11,499,939 rows. The largest share was 25.84%, close to the preview's 26.5%. The other three ranges remained unsplit during this trial.

| Operation on 48,088,162 matching rows | One tablet | Four tablets | Speedup |
|---|---:|---:|---:|
| Server-side `Store.countRanges` over the predicate prefix, median | 51.380 s | 25.630 s | 2.00× |
| SPARQL through Sail, one completed run per layout | 255.974 s | 69.763 s | 3.67× |

```sparql
SELECT ?v (COUNT(*) AS ?n) WHERE {
  ?s <urn:tripatha-gen:o#hasResult> ?v
} GROUP BY ?v
```

The counter used four batch scanner threads, one warm-up and three timed runs per layout. Before the split the timed runs took 51.380, 51.356 and 51.674 seconds. Afterward they took 25.618, 25.630 and 25.643 seconds. The SPARQL client used four merge slices, inference disabled and no HTTP layer. The first baseline attempt hit the 240-second client timeout. Both completed runs used a 480-second limit and included reading all results. All 13,439 object and count pairs matched after sorting. The SPARQL comparison is a single pair with uncontrolled cache state. Other query shapes and server placements may see different gains.

**Separate geometry and text trials (O71).** On the same store, we measured `geo:asWKT` before and after splitting it, then repeated the process for `gaick` under `rdfs:comment`. Each table gained exactly its three previewed boundaries. Each range went from one tablet to four on three tablet servers across two hosts. We kept `jimoord` unchanged. The counts below cover only the selected prefix on each tablet.

| Range | Entries in key order | Largest share | Table size before and after |
|---|---|---:|---:|
| `geo:asWKT` | 9,248,856 / 9,837,153 / 9,239,331 / 8,701,749 | 26.57% | 1,999,471,319 entries in `b2b_po` |
| `gaick` | 7,125,136 / 7,378,193 / 7,509,926 / 7,037,119 | 25.85% | 3,955,213,954 entries in `b2b_text` |

| Operation | One tablet | Four tablets | Speedup |
|---|---:|---:|---:|
| `asWKT` server-side count, 37,027,089 rows | 60.057 s | 27.589 s | 2.18× |
| SPARQL geometry type counts | 246.360 s | 79.825 s | 3.09× |
| `gaick` server-side count, 29,050,374 postings | 36.223 s | 18.016 s | 2.01× |
| SPARQL two-word search | 36.178 s | 35.019 s | 1.03× |

```sparql
SELECT ?shape (COUNT(*) AS ?n) WHERE {
  ?s <http://www.opengis.net/ont/geosparql#asWKT> ?v .
  BIND(STRBEFORE(STR(?v), "(") AS ?shape)
} GROUP BY ?shape
```

```sparql
SELECT ?d WHERE {
  ?d <http://www.w3.org/2000/01/rdf-schema#comment> ?c
  FILTER(<urn:tripatha:text#matches>(?c, "gaick jimoord"))
}
```

The geometry query grouped the full predicate by the leading WKT type. Both runs returned 33,684,188 points and 3,342,901 polygons. This is one pair of measurements with uncontrolled cache state. It measures a predicate scan and grouping, so it does not predict the speed of spatial filters on the geo index. The server-side counts and two-word search used one warm-up followed by three timed runs per layout, reported as medians. The same Sail client settings applied on both sides. Timings include consuming all bindings and exclude sorting and comparing them.

All eight text searches in the paired trials, including warm-ups, returned the same 1,397,501 subject bindings with identical duplicate counts. The query took 36.006, 36.508 and 36.178 seconds before the split and 35.363, 34.972 and 35.019 seconds afterward. The warm-ups took 37.246 and 130.527 seconds respectively. During the second warm-up a thread dump showed a text merge worker waiting for an Accumulo RPC connection. A separate check from a fresh JVM returned identical bindings in 35.238 seconds. The median for the timed runs fell by only 3.2% even though the posting count time halved. The [follow-up profile](#20311-broad-text-and-geo-search-o43) isolated the cost of transferring the two posting lists.

**The plan at 10^12** (both indexes, 50 servers): `spo`, `po` and `osp` 19 TB and 1,898 splits each; `eval` 49 TB and 4,911 (an upper bound); `text` 33 TB and 3,293; `geo` 1 TB and 101. That is about 2,100 tablets of 10 GB per statement table.

#### 20.6.4 The bulk build (O3, O10)

**The problem.** Through the write path, every cell goes through the write-ahead log, a memory table, a flush and compactions, on three replicas, at a rate no cluster here has shown at 10^12.

**The idea.** Write the store's files directly, sorted, in each backend's own format, and import them. An import is a metadata operation, so the whole cost becomes one sort.

**How it works** (the loader's `build`, [section 18.5](#185-build-the-bulk-build)):
1. **Sort:** each worker writes its blocks with a DAO of its own, over a store that captures the cells. So every cell is, by construction, the one `load` writes. The cells go to sorted runs, one per table, each recorded with its blocks in one commit, so a resume repeats no block and loses none.
2. **Merge:** per table and per range between split points, the runs are merged into one file. Counter totals of 1 are left out in every counter family, but never in the predicate family (graph sizes add it up) and never for the datatype markers (a missing marker is a wrong answer); and only as their counter's only cell (20.6.1).
3. **Import:** each file once, recorded. A file that is gone after a failure was imported.

**Before building it,** each backend's import was tried on its own (tests that stay: `AccumuloBulkSpikeIT`, `HBaseBulkSpikeIT`, `RocksBulkSpikeTest`). Files written from Tripatha's JVM were imported into tables already holding data, and read back under labels:
- labels and timestamps were kept everywhere;
- imported counters added to the counters already there on Accumulo and RocksDB, and on HBase's coprocessor mode only with a timestamp per import;
- the same counter file imported twice counted twice (Accumulo, RocksDB) or once (HBase, same timestamp). So imports are recorded per table and file.

**Per backend:**
- **RocksDB:** SST files whose counters are `merge` entries, ingested into the table's column family.
- **Accumulo:** RFiles written with each table's own configuration, imported with a load plan naming each file's first and last rows, so that Accumulo places the files without reading them.
- **HBase:** HFiles in Tripatha's cell layout, loaded as the store's user. Three findings shaped it:
  - **Label ordinals:** an HBase cell's visibility tag holds label ordinals, which HBase shows only to superusers, and the loader's account isn't one. So the `labels` command, which runs as a superuser, stores each label's ordinal in that label's canary, readable by the label's holders.
  - **Counters** are stamped with the build's own timestamp, and a work directory left by another build is refused, so two builds' counters never collapse.
  - **Increment mode is refused:** there an imported counter replaces or hides the one already stored (decided on 2026-11-20).

**Measured** (with the text, geo and entity indexes):

| Store | `load` | `build` |
|---|---|---|
| RocksDB, 10M | 96 s | 64 s: sort 41.3, merge 20.6, import 0.2; the store compacted as imported (2.7 GB) |
| Accumulo test cluster, 10M | 906 s writing, then 76 s of compaction | 70 s writing (13 times faster), then 61 s; `eval` 251 → 26 MB (−90 %) |
| HBase test cluster, 3M | 45 s | 31 s (in-process, where the write path is cheapest) |

Counters stored per triple: 5.36 → 0.56.

**Cost:**
- **Disk:** a work directory about the size of the store until the import (1.6 GB at 10M, about 160 TB at 10^12).
- **Drift:** a counter whose total in the new data is 1, but which the store already held, is left out and reads one low. The reference data `prepare` writes is the exception: its counters are regenerated and kept.

#### 20.6.5 Index rebuilds as a batch job (O5)

**The problem.** An index turned on for a store that holds data, or redefined, was built by the store's start-up. One client thread read all of `spo` and wrote every index cell as a mutation, and the endpoint wasn't up until it ended. At the 181,000 statements a second measured on the Accumulo test cluster, 10^12 statements would take 64 days.

**The idea.** Build the index like a bulk build whose input is `spo`.

**How it works** (the loader's `rebuild`, [section 18.6](#186-rebuild)):
1. **Start:** the indexes are marked BUILDING for the job, which is recorded in `ns`, and the store is raised to version 1.3.0.
2. **Sort:** `spo` is read by split range, on threads and processes, and each statement's index cells go to sorted runs. For `GEO`-only rebuilds on non-hashed stores with complete datatype markers (`DatatypeMarkers.isComplete` / `predicatesWithDatatype`, which skip-scans `po` for distinct predicates and probes only those rows in `eval` without ever scanning `eval` by column family), and for predicate-restricted `TEXT`-only rebuilds, `IndexRebuild` scans only the matching split-aligned predicate ranges of `po` instead of all of `spo` (`RebuildLog` delete replay in `finish` stays on `spo`). When the number of ranges is smaller than `--threads` (e.g. a single-tablet `po` predicate or RocksDB), `sortRangeParallel` decouples the scan from `threads / rangeWorkers` parallel indexer threads (`GeoCells.store` / `TextAnalyzer`) with per-thread spill buffers and merged reservoir samples.
3. **Merge** and **import,** as the bulk build. The index tables are split first, from samples of the rows.
4. **Finish:** the deletes recorded during the job are replayed, then the indexes become READY.

**Writes go on meanwhile:**
- **Adds** maintain a BUILDING index, as always.
- **Deletes** are the danger: the sort reads a statement, a writer deletes it, and the import brings its index cells back. So while an index is BUILDING each delete is recorded in `ns` before it is made, and the finish replays the record, in two passes.
- **Refused during a job:** graph drops and `purge`, which delete by column with nothing to replay, and stores opened with another definition of the index.

**Measured** (the job on 8 threads, against the start-up rebuild):
- Accumulo test cluster, 3M: 16.6 → 5.8 s (2.9 times);
- RocksDB, 10M: 18.5 → 9.3 s (2 times). The first run took 17.0 s: an index table on RocksDB has no split points, so the merge was one file on one thread, until hints planned from the samples cut it in 16.

At 10^12 the gain is in the structure, not these ratios: one client thread making mutations becomes a job spread over the machines given to it, with imports instead of mutations.

#### 20.6.6 The bulk build as a Spark job (O28)

**The problem.** The loader's `build` sorts on one machine's threads; processes on several machines share the sort only through a work directory on a shared disk. The user's cluster runs Spark 4.2 on Kubernetes, on Java 25, with Accumulo's volumes on S3 (Ceph), and its loads start at 500M triples. So on 2026-11-21 the bulk build became a Spark job, for Accumulo.

**How it works** (`tripatha.spark`, [section 18.7](#187-the-spark-build)):
- **The DAO's cells:** each task writes its statements through a DAO over a capturing, empty store with the real store's tables, which connects nowhere. So every cell is the one `load` writes, and the executors need no Accumulo access.
- **Files fixed first:** the driver samples the input. Each table's file boundaries are its tablets' split rows, plus sample quantiles within each tablet, for files of about `--file-size`, and never more files per tablet than Accumulo compacts at.
- **The shuffle only moves:** each task adds up its counters across write calls, the shuffle sends each cell to its file's partition, each reduce task sorts its partition in Accumulo's key order (20.6.8), and each file's writer adds up the cells of one key.
- **The files** go to the store's shared file system (an Accumulo volume, or HBase's root FS such as HDFS/CephFS), and the driver imports them natively (`AccumuloBulkImport` load plans, or `HBaseBulkImport` via `BulkLoadHFiles`). On HBase (`--backend hbase`, coprocessor counter mode only), the driver captures each table's column-family settings and the visibility-label ordinals from `tripatha_labels` once (`HBaseHFiles`), so executors write tagged HFiles without connecting to HBase (`SparkBuildHBaseIT`). In the shaded job jar, `NoOpHBaseMetricsFactory` replaces `hbase-hadoop2-compat`'s `MetricsRegionServerSourceFactory` service entry so Spark's child `MutableURLClassLoader` does not hit an `IllegalAccessError` when `DynamicMetricsRegistry` references Hadoop's package-private `MetricsInfoImpl` in the parent classloader (`NoOpHBaseMetricsFactoryTest`). The write phase can run again and writes the same cells; once an import starts, nothing is written again.
- **Input:** the generator, or N-Triples and N-Quads files read by line in parallel. A blank node's label is prefixed with its file's identity, so every split of a file agrees on it, and bad lines are counted and left out up to a limit.

**Two changes made it fast:**
- Spark's own combining hashed every cell before sorting it. Only counters need adding up, so the tasks add them and the shuffle only sorts: the reduce stage went from 68.3 to 43.8 s at 10M.
- RDF4J's parser set up once per line cost more than the parsing. Called once per 1,000 lines, the files' map stage went from 59.7 to 14.2 s.

**Measured:**
- **One machine, 10M:** 63.5 s against the loader's `build` 50.8 s (1.25 times), and WatDiv's 10.95M triples from N-Triples in 52.3 s.
- **The user's cluster (Accumulo):** 500M triples as five parts of 100M, 499,864,147 statements, `verify` clean. 25 min 31 s per part with 20.6.7's settings, 35 min 37 s before.
- **The user's cluster (HBase 2.6.6, 8 RS, 4 Spark 4.2.1 workers × 2 cores / 2.5 GiB, CephFS, 10M triples `hbspark_` with text, geo, entity indexes and `gz` HFiles, [Phase 8.22](../PERFORMANCE-REVIEW.md#phase-822-bsbm-bi-hotspots-o44-multi-client-concurrency-rdf-12-benchmark-and-live-hbase-spark-build)):** `9,998,249` statements / `66,685,305` cells in `193` HFiles completed end-to-end in **`6m 04s`** (plan `7.9 s`, Stage 0 map `82.6 s`, Stage 1 sort+HFile write `79.8 s`, total write `2m 51s`, native `BulkLoadHFiles` import `3m 02s`) — **2.2× faster** than single-node `HBaseBulkImport` (`13m 20s`) and **4.4× faster** than 16-thread online load (`26m 38s`). Disk footprint across all 10 tables was **`1,428.6 MB` (`149.8 B/triple`)**; `verify --sample 1000` (`7,429` statements) passed with **0 missing, 0 unexpected, 0 counter mismatches**.
- **The user's cluster (HBase 2.6.6, 100M 50%-labelled triples `hb100m_`, `--labels A,B,C --labelled-fraction 0.5 --hold-compactions`, [Phase 8.23](../PERFORMANCE-REVIEW.md#phase-823-bsbm-o45-fixes--speedups-100m-labelled-hbase-spark-build-and-live-hbase-300-server-side-endpoints)):** `99,979,596` statements / `690,113,054` cells in `543` gzip HFiles wrote in **`21m 29s`** (`0` task retries across 256 map + 550 reduce tasks, `77.6k` statements/s on 8 Spark cores) and imported in **`~10m 05s`** (set `hbase.rpc.timeout=600000;hbase.client.operation.timeout=600000` when bulk-loading multi-GB tables over `file://`/CephFS to avoid 60 s `BulkLoadHFile` RPC timeout retries). Post-compaction disk across all 10 tables was **`15.07 GiB` (`161.8 B/triple`)**; `verify --sample 1000` passed with **0 missing, 0 unexpected, 0 counter mismatches** for both `A,B,C` (`7,385` statements) and `A` (`5,472` statements); HTTP SPARQL queries ran in **`26.6 ms`** (`lookup`, cold `30.0 ms`) and sustained **`224.7 req/s`** (`0` errors, `62.3 ms` p50) under 16 concurrent clients.

#### 20.6.7 Spark beside a small cluster: CPU limits and held compactions (O29, O33)

On the user's cluster, Spark shares four nodes with Ceph, ZooKeeper and Accumulo. Two settings took a 100M part from 35:37 to 25:31, and a third kept ZooKeeper from stalling. The runbook is in [tripatha.spark/README.md](../tripatha.spark/README.md).
- **Executors that don't spill:** a 3 GB executor gave each of its two tasks about 840 MB, while a map task of 1.56M statements held 2.4 GB of output. So every record was spilled once: 41 GB written to the local disks for a 20.6 GB shuffle. With 5 GB executors and 256 map tasks, the spills fell from 33.6 to 1.2 GB, the part took 29:59, and ZooKeeper stalled 7 times instead of 30.
- **A CPU limit above the task slots** (O29): with a pod's limit equal to its two task slots, the workers were throttled in 78 to 87 % of the scheduler's periods while each node had 4 to 5 cores idle. The JVM's own threads (garbage collection, the compiler, the shuffle's network and compression) need CPU besides the tasks. `WORKER_CPU_LIMIT`, set to 3 apart from `WORKER_CORES` (2), took the part to 25:31 (the reduce stage −20 %).
- **Compactions held** (O33): after the fourth import most tablets held four files, and Accumulo's default `table.compaction.major.ratio` of 3 queued about 140 major compactions. Next to the fifth part, one ZooKeeper sync took 54 s and the job's guard stopped it. With the ratio at 100 on the six large tables, the longest sync was 3.1 s; the ratio goes back afterwards, and the store compacts once, after the load. Wired into `TableAdmin` (`setCompactionsHeld`, `isCompactionsHeld`, `compact` — Accumulo `table.compaction.major.ratio=100`, HBase `setCompactionEnabled(false)`), `prepare`/`SparkBuild` (`--hold-compactions`), and the loader's `compact` command (releases held compactions and triggers a full compaction; `--no-wait` returns without waiting).

The hold is reversible across processes (section 18.2). `TableAdminIT` checks repeated holds, restoration of a custom ratio, intervening edits and pre-disabled HBase tables. The cluster sync times above measure the hold itself. The ownership change affects administrative operations only.

#### 20.6.8 The Spark build's sort: keys as bytes, sorted in Spark's memory pages (O30)

**The problem.** At 500M on the user's cluster, sorting took about two thirds of the reduce stage's CPU: Java's sort for objects (TimSort, which Spark's shuffle uses to sort by key) 43 % in its merge loops, and the comparisons 17 %. Each cell's key was an object holding four arrays (row, family, qualifier, label), so a reduce task held millions of small objects, and every comparison followed references to them across the heap.

**How it works** (`Shuffle.Key`, `FileSort`, [section 18.7](#187-the-spark-build)):
- **One array per key:** the partition (4 bytes), then the row, family and qualifier, each with its `00` bytes written as `00 FF` and closed by `00 01`, then the label. Its unsigned byte order is Accumulo's key order, a field that is a prefix of another sorting first, and two keys are equal exactly when their cells' keys are. The writer decodes each distinct key once, finding the `00` bytes eight at a time.
- **The shuffle only moves cells** (`partitionBy`), and each reduce task sorts its own, as Spark SQL sorts rows: each cell is copied as bytes into Spark's memory pages, and an array of pointers, each with an 8-byte prefix of its key, is sorted. Records are compared only when their prefixes are equal. The rows of a range share the bytes its bounds share, so the prefix starts after them, where the keys of one file differ.
- **Memory:** the pages are the task's execution memory, so the sorter spills to the local disk when they run out and merges back, as Spark's own sort does, and reports its peak to the task's metrics.

**Measured** at 10M on one machine (`local[10]`, a 12 GB heap, the write phase only, the cluster's shuffle writer forced with `spark.shuffle.sort.bypassMergeThreshold=1`, `--file-size 256`: 73 files and no spills). The runs alternated on a machine whose load average went from 9 to 65, so each figure is the range over its runs, CPU summed over the stage's tasks:

| | Runs | Reduce CPU | Reduce GC | Reduce stage | Whole JVM, user CPU | Largest reduce task's memory |
|---|---|---|---|---|---|---|
| Before | 8 | 289–368 s | 72–166 s | 45–137 s | 572–658 s | 842–917 MB |
| One array per key, Spark's sort | 6 | 257–315 s | 64–183 s | 42–104 s | 505–582 s | 690 MB |
| One array per key, sorted in pages | 6 | 264–306 s | 5–9 s | 43–60 s | 440–485 s | 576 MB |

- **Where the gain is:** the key as one array cut the tasks' CPU by about 15 %, and sorting in pages didn't cut it further. What sorting in pages removed is the garbage collection, 96 % of it, which runs on threads of its own: the whole JVM's CPU fell about 23 % (13 % with the array alone), and the reduce stage's time no longer grew with the machine's load as much (43–60 s against 45–137 s; on a lightly loaded machine both took about 44 s).
- **Memory and spills:** a reduce task's peak fell by about a third. At `--file-size 512` the reduce tasks spilled 1.8–1.9 GB before, 310 MB with the array, and 144 MB sorted in pages (largest task 704 MB).
- **Cost:** the shuffle grew from 3,295 to 3,422 MB (+4 %), the escapes and terminators the keys now carry. `UnsafeExternalSorter` is an internal class of Spark whose constructor changed in 4.2.0, so upgrading Spark means checking `FileSort.sorter` again. `FileSortTest` sorts on local Spark with and without spills, and `SparkBuildIT` compares every cell with the loader's build.
- **On the cluster:** not measured yet; the next cluster load does it. There the reduce stage was the larger one (940 s against the map's 580 s per 100M part, with every worker CPU-limited), but garbage collection was a smaller share of it (7 % of part 2's reduce time, against about 16 % here), so the gain may be smaller.

#### 20.6.9 The Spark build's counters added up across calls without objects (O32)

**The problem.** At 500M, counters took about 22 % of the map stage's CPU. A task's counter deltas are added up twice: by the DAO within each write call (`CounterBatch`, keyed by strings), and by the task across its calls, so that one task sends each counter once. The task's pass built a `Tuple2` and a `Shuffle.Value` per delta into the buffer the shuffle reads, then scanned that buffer, wrapped each key in a `ByteBuffer` (hashed one byte at a time) and built a tuple again for each sum. At 10M that pass was 9 % of the map stage's samples, and the DAO's 13 %.

**Both passes are kept.** In one map task at 10M (247,000 statements), the task's pass leaves 30 % fewer counter cells for the shuffle (1.06M to 740,000: predicate counters, datatype markers and text counts, which recur across calls). Without the DAO's pass, a task would add 2.66M raw deltas, 3.45 times the cells the DAO hands over, each one escaped, allocated and hashed as bytes: so its cost stays.

**How it works** (`CounterSums`, `Tasks.CellIterator`): a delta goes straight from the cell maker into the call's `CounterSums`, an open-addressing table of encoded keys and `long` sums that hashes eight bytes at a time. When the call succeeds its sums are added to the task's; when it fails they are dropped, as its cells in the buffer are. So no object is made per delta, and the buffer holds only puts until the counters are drained.

**Measured** at 10M as in 20.6.8 (alternating runs against `main` with O30, two runs disturbed by the machine's load left out):

| | Runs | Map CPU | Map GC | Map stage | Reduce CPU | Whole JVM, user CPU |
|---|---|---|---|---|---|---|
| Before | 4 | 210–230 s | 45–60 s | 38–47 s | 260–289 s | 435–500 s |
| After | 4 | 184–205 s | 24–32 s | 26–36 s | 257–298 s | 418–473 s |

- The map stage's CPU fell about 12 %, its garbage collection about half, and its time about a quarter; the task's counter work went from 9 % of the map stage's samples to 4 %. The reduce stage and the shuffle (92.5M records) didn't change, and the whole JVM's CPU fell by a few percent, within the noise.
- `CounterSumsTest` checks the table against a map of keys compared by content, through growth, merges and clears, and that keys differing past their first word spread over a small table. `SparkBuildIT`'s bad-line case drops a failed call's counters.
- **Left:** the DAO's own pass, 13 % of the map stage's samples by their innermost Tripatha method, 15 % with everything it calls (`CounterBatch.add` and `drain`, its keys built as strings). Making it cheaper is a change to the online write path too, so it is an item of its own: O35 (20.6.10).

#### 20.6.10 The DAO's counter sums keyed by bytes (O35)

**The problem.** Every write path sums its counters in the DAO's `CounterBatch` first ([section 9.3](#93-counters-are-summed-before-they-are-written)): the endpoint's one statement per call, the loader's blocks of 1,000 entities, the Spark build's batches of 20,000 statements. The batch built six or twelve keys per statement as records of four strings (the pair rows by string concatenation), summed them in a `HashMap` of boxed sums, and at the end grouped the cells by row in a second map, encoding each string to bytes. In the Spark build at 10M after O32, that was 15 % of the map stage's CPU samples, counting everything under the batch: most of it hashing and comparing the records, growing the map, and the policy's family check by string.

**How it works** (`EvalStatsMutations.CounterBatch`):
- **Cells as the bytes they are written with:** row, family index, graph and label, in parallel arrays in the order they first came, with an open-addressing table of indexes over them. A key is hashed eight bytes at a time, as `CounterSums` does (O32), and compared by content. Each statement encodes its object once and joins its three pair rows once (with `00`, straight into one array each), shared by its all-graphs and graph cells; adding to a pending cell then creates no key, map entry or boxed sum.
- **Shared bytes:** the last subject, predicate, graph and label are kept encoded, and consecutive statements, an entity's, share them. The label is copied once when it changes, so a caller that reuses its array can't change a pending cell.
- **The drain** groups the cells by row through a second small table, and the policy decides by family index; the cells-per-counter count for `SKIP_SUBJECT_ONES`, needed only with several labels, is a table of indexes too.
- **One batch per DAO,** drained at the end of every call, so a bulk writer reuses its capacity and the endpoint's batch stays small. The cost is that a DAO keeps the capacity of its largest call until it is closed: about 6 MB for a Spark task's call of 20,000 statements (128,000 cells).
- **The same cells:** two texts that encode to the same bytes (a lone surrogate becomes `?`) now add to one cell. The string-keyed batch kept them apart: the store added the two deltas up anyway, but under `SKIP_SUBJECT_ONES` two 1s of one counter were both left out, where the store's total was 2. `EvalStatsMutationsTest` runs random calls through it and through the batch it replaced (`ReferenceCounterBatch`, in the test sources): the same cells and sums, rows grouped one mutation each, the same size after every statement, and the same cells left out under either policy, with one label or several, early drains included. On the generator's data (60 blocks of 1,000 entities, 480,000 statements, without labels and with 30 % of the entities labelled and 10 % RDF 1.2), one batch reused across the blocks drained the same 2,433,376 cells as the old one, byte for byte. The ITs on every backend then compare the bulk build, the Spark build and `load` with one another, which all go through the new batch.

**Measured:**
- **The batch alone** (the generator's statements, one JVM, after warm-up): 1,000 → 430 ns per statement on blocks of 1,000 entities, 360 ns with the batch reused as the DAO does; one statement per call (the endpoint's case) 770 → 360 ns.
- **The Spark build** at 10M as in 20.6.8 (alternating runs against `main`, the same 66,664,080 cells in 73 files every time; one "before" run with 4.4 times the others' context switches left out):

  | | Runs | Map CPU | Map GC | Reduce CPU | Whole JVM, user CPU | `CounterBatch` in the map stage's samples |
  |---|---|---|---|---|---|---|
  | Before | 3 | 168–180 s | 18–20 s | 230–243 s | 428–454 s | 15.1 % |
  | After | 4 | 153–165 s | 16–17 s | 218–267 s | 411–442 s | 5.5 % |

  The map stage's CPU fell about 9 %, and its profile's samples 11 %; the reduce stage didn't change beyond the noise.
- **A load through the DAO** (`load` into a new RocksDB store, 10M triples, text, geo and entity indexes, 10 threads, three alternating pairs): the JVM's user CPU went from 294–305 s to 281–284 s (−6 %). In a profile of each, `CounterBatch` fell from 25 % of the loader threads' samples to 10 %. The load's time moved with the machine's load (1:43 to 2:09 either way), so it isn't a measure of this.
- **Not measured:** the endpoint's writes. Each is one statement per call, where the batch alone takes half the time (above), and each call is flushed to the store before it returns (section 9.4), which is likely the larger cost.

#### 20.6.11 File compression (O34)

The loader's `prepare` and `SparkBuild` accept `--file-compression CODEC` through `TableAdmin.setCompression`. The default remains `gz`. In the Spark build measurements, gzip took 6 to 12 % of reduce CPU. Compactions also pay that cost. Snappy wrote files 3 to 4 times faster and made them 47 to 76 % larger. Check storage capacity and read performance before changing the codec.

#### 20.6.12 Single-instance RocksDB parallel SST bulk loader & live parallel WAL ingestion (O56)

**The problem.** On single-instance RocksDB, `RdfFileLoad` (used by `compare.sh`) previously streamed N-Triples through the live online `RyaStoreDAO` WAL/memtable/compaction path and compacted sequentially afterwards — taking **82–86 s** (`1.00 GB`) on WatDiv SF100 (`10,974,325` statements) where QLever (`qlever-index`, `9 s`), Oxigraph (`oxigraph load` + `optimize`, `11 s`), and Apache Jena Fuseki (`tdb2.tdbloader --loader=parallel` + `tdb2.tdbstats`, `19 s`) all used offline parallel bulk loaders. Similarly, live HTTP `POST /sparql/data` ran single-threaded through `RyaStoreDAO.add()`, taking `10.99 s` (`91k triples/s`) on 1M WatDiv triples vs Oxigraph's `6.11 s` and Fuseki's `6.82 s`.

**How it works (`O56a`–`O56c`):**
- **`O56a` (`FastNTriplesParser` + `RocksBulkFileLoader`, offline parallel SST bulk load):** Samples the first 2 MB of the input stream to estimate 64–512 quantile range splits per table (truncating `spo` splits at subject boundaries so no subject ever crosses a bucket), parses line-aligned 4 MB UTF-8 chunks in parallel via zero-allocation `FastNTriplesParser.parseChunkRaw` (falling back to Rio only for blank nodes, escapes, typed/lang literals, or RDF 1.2 triple terms), encodes `RocksCodec` keys directly into reusable scratch buffers (zero intermediate row/escape allocations), adaptively re-splits heavily skewed buckets (`> 128 MB`) in parallel multi-pass 64-way `parallelSkewSplit` (targeting `96 MB` sub-buckets, recursing up to depth 3 until every bucket fits in RAM `<= 192 MB` with zero external merge-sort spills), sorts in parallel using pooled reusable arenas (`FileChannel.read`, eliminating humongous G1GC allocations) with a single-pass SIMD `Arrays.mismatch` LCP-skipping MSD radix + 3-way radix quicksort, writes ZSTD-dictionary SST files via direct `ByteBuffer` `SstFileWriter.put` (deriving exact `s`/`sp`/`so` counters directly from sorted `spo` streams and omitting eligible sole-cell 1-counters when empty, eliminating ~85% of `eval` I/O), and ingests all disjoint SSTs directly to bottommost levels via serialized `INGEST_LOCK`-guarded `ingestExternalFile(moveFiles=true, allowGlobalSeqNo=true)` (preventing concurrent multi-CF `MANIFEST` `VersionEdit` races at 1B+ scale). `RocksDatabase` bounds `max_open_files` to `4096` so multi-thousand-SST stores (500M–1B+ triples) never hit OS `EMFILE` limits.
- **`O56b` (`FastStreamIngester` + `RocksLiveIngest`, live HTTP `POST /sparql/data` & GSP):** Exposed through the backend-agnostic `FastStreamIngester` SPI so `tripatha.sparql` retains zero backend imports. Small payloads (≤ 2 MB) run inline; larger streams fan out line-aligned 2 MB chunks across a bounded daemon worker pool (8 threads), encoding `spo`/`po`/`osp`/`entity` keys directly into per-thread off-heap `ByteBuffer`s for `WriteBatch.put(cf, ByteBuffer, ByteBuffer)` (`putDirect`) alongside thread-local `EvalStatsMutations.CounterBatch.addAllRaw` counters, datatype markers, histograms, and graph markers, committing WAL-backed `WriteBatch`es concurrently via RocksDB's `allowConcurrentMemtableWrite` + `enablePipelinedWrite`.
- **`O56c` (Layer 1 RocksDB write-path tuning):** Tuned `RocksDatabase` (`maxBackgroundJobs`, `increaseParallelism`, `allowConcurrentMemtableWrite`, `enablePipelinedWrite`, `writeBufferSize = 64 MB`, `maxWriteBufferNumber = 4`), `RocksCellWriter` (cached CF handles + counter flags per `familyGeneration`, cached validated visibility, Java-side `approxBytes` tracking, cached timestamp per `write()`), and `RocksCodec.value` (`LONG_BE` direct write).

**Measured (12-core Apple Silicon, NVMe, exact parity verified by `RocksBulkFileLoaderTest`, `RocksLiveIngestTest`, `IndexVerifier`, and all 100 WatDiv queries):**
- **Offline bulk load — WatDiv SF100 (`10,974,325` statements, all 4 engines using offline bulk loaders in `compare.sh`):**
  - Tripatha `RocksBulkFileLoader` (`spo`/`po`/`osp` + 16-shard `entity` + full stats/histograms): **`12.38 s`** (`886,203 statements/s`; `parse/partition = 2.76 s`, `sort/sst = 9.62 s`; **`769 MB` / `0.75 GB`** on disk) — **6.6× faster** than the 82 s baseline (`7.0×` vs prior 86 s), **23% smaller** than 1.00 GB (**37% smaller** than Oxigraph's 1.22 GB), **1.5× faster than Fuseki (`19 s`)**, and within `1.4 s` of Oxigraph (`11 s`) / `3.4 s` of QLever (`9 s`).
  - Online DAO baseline (`RdfFileLoad --mode online` with O56c): `82 → 76 s` (load `63 → 61 s`, compact `19 → 15 s`).
- **Live HTTP `POST` (`application/n-triples`, `1,000,000` WatDiv triples, `tripatha.loader/live-ingest-bench.sh`, same HTTP mechanism across all 3 live-writable engines, full WAL durability):**
  - `1×1M` single POST: **Tripatha (`entity=true`) `5.42 s` (`184,472 triples/s`)** — **2.03× faster** than `v1.2.1` (`10.99 s`), **1.13× faster than Oxigraph (`6.11 s`)**, and **1.26× faster than Fuseki (`6.82 s`)**. With `entity=false` (3 indexes, matching Oxigraph/Fuseki): **`4.21 s` (`237,665 triples/s`)**.
  - `10×100k` batched POSTs: **Tripatha (`entity=true`) `6.01 s` (`166,511 triples/s`)** (vs `11.08 s` baseline, **1.84× faster**), matching Oxigraph (`6.00 s`) and beating Fuseki (`7.95 s`, **1.32× faster**).

#### 20.6.13 Compact RocksDB storage: bottommost ZSTD + trained dictionary, LRU block cache, and `o`/`po` singleton pruning (O57)

**The problem.** Under LZ4 4 KB SSTs, WatDiv SF100 (`10,974,325` statements) occupied `1,011 MB` (`v1.2.1`) / `767 MB` (`v1.2.2`, after omitting subject 1-counters). Meanwhile, `watdiv_eval` still held `3.07M` singleton `o`/`po` counters (`92 MB`) even though `RdfCloudTripleStoreEvaluationStatistics` already treats missing counters as `1`, and LZ4 left repeating IRI prefixes compressed at ~17 B/entry vs ZSTD's ~8–9 B/entry.

**How it works (`O57a`–`O57c`):**
- **`O57a` (Tiered LZ4/ZSTD + 16 KB dictionary + LRU block cache in `RocksDatabase`):** Keeps fast `LZ4_COMPRESSION` on upper memtable/L0/L1 levels so live writes stay at full speed, and enables `ZSTD_COMPRESSION` with a 16 KB per-SST trained dictionary (`maxDictBytes=16 KB`, `zstdMaxTrainBytes=256 KB`) on bottommost compactions (level 3) and bulk-ingested SSTs (`sstOptions()`, level 1, with `setNoBlockCache(true)` so parallel `SstFileWriter`s never pollute the DB's shared LRU cache with `CompressionDictionaryBuildingBuffer` entries at 500M+ scale). Retains 4 KB SST blocks (`formatVersion=5`) paired with a shared LRU block cache (`32–256 MB`, scaled to `maxMemory / 16`) — avoiding the 2.5–3.2× point-lookup regression measured in an initial 16 KB block / 32 MB cache trial.
- **`O57b` (`o` and non-`rdf:type` `po` singleton counter omission in `RocksBulkFileLoader`):** Matches `BulkBuild` by omitting sole-cell `1`-counters for `o` and non-`rdf:type` `po` when loading an empty store, while retaining all `p`, `rdf:type` `po` (required by `GraphSizes.classSizes`), `t` datatype markers, and `h` value histograms.
- **`O57c` (Compact 0-byte value in `RocksCodec`):** Stores a 0-byte value when `timestamp == 0 && value.length == 0` (100% backwards-compatible with 8-byte timestamped cells).

**Measured (WatDiv SF100, `10,974,325` statements, 12-core Apple Silicon NVMe, 100/100 exact WatDiv query parity):**
- **Store size:** `1,011 MB` (`v1.2.1`) / `767 MB` (`v1.2.2`) → **`402 MB` (`0.39 GB`, −60% / `2.52×` smaller)** across all 5 tables including the 16-shard entity index (`~300 MB` / `0.29 GB` without entity index — matching QLever's `288 MB` read-only integer-dictionary index, and **3.1× smaller than Oxigraph `1.22 GB`**, **3.5× smaller than Fuseki `1.38 GB`**). `watdiv_eval` shrank `263.5 MB → 4.2 MB` (−98.4%, 63× smaller).
- **Offline bulk load:** **`13.71 s`** (`800,576 statements/s`), still **1.4× faster than Fuseki (`19 s`)** and **6.3× faster than `v1.2.1` (`86 s`)**.
- **Live HTTP `POST` (`1M` WatDiv N-Triples, `entity=true`, WAL):** improved further to **`5.10 s`** (`196,208 triples/s`) on `1×1M` and **`5.63 s`** (`177,577 triples/s`) on `10×100k` — beating both Oxigraph (`6.11 s` / `6.00 s`) and Fuseki (`6.82 s` / `7.95 s`) on both single-shot and batched HTTP ingestion.
- **WatDiv query latency (100/100 exact rows):** 4 KB blocks + 256 MB LRU block cache sped up complex queries on JVM (`Complex` `57.6 → 44.6 ms`, `C3` `286 → 186 ms` −35%, `C2` `48.8 → 35.5 ms` −27%, `L2` `10.5 → 7.0 ms` −33%).

- **Single-instance scale progression (`10.9M → 1.005B` unique triples on 12-core, 26 GB macOS NVMe, native PGO `-Xmx6g -Xms6g`, +entity index & stats):**
  - Storage scales strictly linearly at **37–39 B/triple**: `0.39 GB` (SF100, `10.9M`) → `4.00 GB` (SF1000, `109.1M`) → `9.45 GB` (SF2300, `251.0M`) → `19.39 GB` (SF4600, `501.9M`) → **`37.95 GB`** (SF9200, **`1,004,518,524` unique / `1,011,015,502` input statements**).
  - **WatDiv SF9200 (`1.005B` unique statements, true out-of-RAM `37.95 GB` store on `26 GB` RAM, `tripatha.loader/compare.sh --scale 9200 --engines tripatha,qlever --timeout 600`):**
    - Offline bulk load: **`2,191 s`** (`461,860 statements/s`, `parse/partition=382.9 s`, `sort/sst=1,806.1 s`, `ingest=173.4 s`, peak RSS `<5 GB`, 0 external merge spills) vs QLever `640 s` (`29.85 GB`).
    - Query latency (`100 / 100` exact row parity with QLever, 3 warm-ups + 10 timed runs): **Tripatha `60.3 ms`** geo-mean p50 vs QLever `34.6 ms` (Linear `16.1 vs 11.8 ms`, Star `16.0 vs 13.9 ms`, Snowflake `75.1 vs 45.1 ms`, Complex `8,420.9 vs 1,113.6 ms`). Selective patterns remain sub-millisecond at 1B triples: `S7 0.2–0.3 ms` (`11–18×` faster than QLever), `L3 0.4–0.5 ms` (`8–11×`), `L1 0.5 ms` (`9–11×`), `S1 0.9–1.1 ms` (**`85–107×` faster** than QLever `96.5–99.4 ms`), `F5 0.9–1.4 ms` (**`17–22×` faster** than QLever `19.1–26.7 ms`); `C3` streams **`39,271,967` rows** in **`34.2–34.3 s`** (`1.15M rows/s`, `3.9 GB` RSS, `0` errors) vs QLever `20.8–20.9 s`.
    - **1B HTAP mixed soak + `SIGKILL` crash-recovery (`tripatha.loader/stress-soak.py`, 60 s, `16R / 2W / 2Chaos` + 3× `kill -9`):** `2,537` reads (`38.8 req/s`, **`p50 4.0 ms`**, `0` errors), `264` live write batches (~`1.32M` triples) + `66` graph deletes (`990,050 == 990,050` exact), `34` timeout kills + `101` mid-stream `C3` disconnects (`0` unexpected), `35/35` exact baseline parity, and `2.61 s` / **`0.65 s`** / **`0.65 s`** WAL crash-recovery (`10/10` parity + post-crash ingest on every cycle).

### 20.7 10^12 triples: the work goes to the servers

At 10^12 what must not happen is a client reading billions of cells to keep a few. So work moves to where the data is, and only what the answer needs comes back. This is a summary across the entries above:
- **Filters in the servers:** Accumulo's scan iterators apply the row and qualifier expressions and the time range, and `SummingCombiner` adds up counters ([3.5](#35-iterators), [8.2](#82-what-the-scan-adds-on-top-of-the-range)). HBase does the same with its filters and `CounterObserver` (20.6.2).
- **One read per region on HBase:** HBase has no batch scanner. `HBaseBatchScan` splits the ranges at region boundaries and reads each region's share with one scan, filtered by a `MultiRowRangeFilter` that seeks from one range to the next in the server; exact rows go as one multi-get per server. Every region is read at once, so a batch takes as long as its slowest region, not the sum of them ([BACKENDS-STUDY.md 3.5](../BACKENDS-STUDY.md#35-multi-range-reads-batchscanner)).
- **Intersections in the servers:** the entity index's shards, intersected by Accumulo's iterator and HBase's endpoint. Only matches or counts come back (20.4.4, 20.4.5).
  - HBase's endpoint answers in pages, so a 200M-posting shard never holds a call past its timeout.
  - It applies the caller's labels through the region's own `preScannerOpen`.
- **Parallel by split:** merges and single large patterns are cut at `spo`'s split points, one thread per slice (20.4.2, 20.4.3).
- **Counts instead of matches:** a star's `COUNT` (20.4.5), and the lookups of a pattern whose object nothing else uses (20.2.7), counted in Accumulo's tablet servers by `RangeCountingIterator` and in HBase's region servers by `RangeCountEndpoint`: one number per range comes back.
- **Stateless read scaling on Accumulo 2.1 ScanServers (O42):** setting `accumulo.scan-consistency=eventual` (`tripatha.accumulo.scan-consistency=eventual`, default `immediate`) applies `ScannerBase.ConsistencyLevel.EVENTUAL` to read `Scanner` and `BatchScanner` calls in `AccumuloStore` (leaving `BatchDeleter` `IMMEDIATE`). Measured on 1B `b1b_` with 4 ScanServers (1/node, mounting `tripatha-iterators.jar`) alongside 8 tablet servers: tablet-server CPU dropped by **95.6–98.4%**, M3 selective 32-client throughput rose `67.9 → 80.9 req/s` (+19%), and 16-client server-side star-intersection throughput rose `1.02 → 1.42 req/s` (+39%, p99 `-31%`) with 0 errors.

### 20.8 Not done, and why

**Built, then undone:**
- **The hashed row layout is deprecated** (O9, [section 7.6](#76-alternative-hashed-layout)). It prefixes `spo` rows with the MD5 of the subject and `po` rows with that of the predicate. So every row of a hot predicate such as `rdf:type` gets the same prefix and stays one range: it spreads nothing that sorted IRIs and quantile splits don't spread already. It costs 33 bytes per `spo` and `po` row, and graph sizes and merge joins refuse it. Its setter and resolver are deprecated, and a store on it logs a warning and keeps working.

**Decided against:**
- **In-memory per-query predicate hash index (`O49b` trial, 2026-12-20, rejected).** Materializing full `po` predicate scans (`bsbm:vendor`, `bsbm:price`, `bsbm:product`, 570k triples each) into query-scoped `HashMap`s once batched lookups crossed `card / (3 × lookupCost)` shaved only ~13% off `B08-02`/`B08-03` (`6,741 → 5,875 ms` — the remaining ~5.1 s is RDF4J `GroupIterator` + `xsd:float` CPU, not RocksDB I/O) while quadrupling native RSS (`627 → 2,444 MB`) and hurting cached queries (`B04-02` `45.9 → 564.6 ms`). Reverted; keep `O48b`'s bounded query-scoped lookup cache and `O49`'s zero-memory join-seed calibration.
- **Short-jump `next()` before `seek()` in `EntityIntersectingIterator`** (tried on 2026-12-17 and rejected). Stepping up to 16 `next()` calls before calling `seekList()` (plus passing the term CF in `seekList`) was measured on 1B `b1b_` across 1–32 clients (`server-default-opt2` vs `server-default-opt`): tablet-server CPU increased by **+7–12%** at every concurrency level (`462–577 s → 515–627 s`) and 32-client throughput dropped from `1.69 → 1.08 req/s`. On sparse-vs-dense star intersections (`~2.5k` vs `~218k` vs `~2.17M` postings/shard), average jumps are ~87 and ~2,840 postings (`≫ 16`), so the 16 `next()` steps rarely land on the target and add pure overhead before the inevitable RFile `seek()`. Keep direct `seekList()` with O39's shortest-first short-circuit.
- **Graph drops in time proportional to the graph** (O4). A drop deletes by column from every table, so at 10^12 dropping even a small graph reads about 5 trillion cells: about a day at 50M cells a second across a cluster. Two designs were weighed:
  - a graph-first table, `gspo`, optional like the indexes: a drop would read only its graph, for 21 more bytes per triple on disk (13 %) and one more cell per write;
  - graph tombstones, hidden by scan and compaction filters: constant time, but code on every read path of every backend.

  On 2026-11-20 the full scan per drop was kept.
- **`purge` by recreating the tables** when its caller sees everything: it has no production caller, so it stays as it is.

- **The Spark build's CPU,** from profiles of the 500M load:
  - Kryo (the library Spark turns records into bytes with) without reference tracking (O31), tried on 2026-11-27 and rejected. At 500M its reference resolver looked like 17 % of the map stage's CPU; after O30 it was about 2 % of the reduce stage's. With `spark.kryo.referenceTracking=false` at 10M on one machine (as in 20.6.8, alternating with runs that kept it, the same 66,664,080 cells in 73 files every time):
    - the map stage didn't change (CPU 182–224 s against 191–218 s, GC 29–43 s against 28–37 s): the profile's figure had also counted Kryo's class lookups, which run either way;
    - the reduce stage took 3 to 4 times the CPU (1,021–1,135 s against 259–318 s), most of it system time (608–700 s against about 100 s for the whole job), with 28 million involuntary context switches against 3 million. It happened in every run without tracking, also with the code unchanged and only the setting given, and went away when the setting was turned back on.

    The cause wasn't found: garbage collection stayed short (13 collections), and the files' writes went through the same buffering either way. That was one macOS machine with endpoint protection running; it hasn't been tried on the cluster. Tracking turned off for the shuffle's classes alone, or serializers of their own, weren't tried: the map stage they would help showed no gain.

**Measured, and deferred:**
- **IRI prefix codes** (O18): short codes for common IRI prefixes, measured offline on 1.5M triples written as RFiles both ways:

  | Per triple, per statement table | Full IRIs | Prefix codes |
  |---|---|---|
  | Key bytes a writer sends (short / long IRIs) | 143.6 / 191.1 | 80.8 / 81.4 (−44 / −57 %) |
  | Block-cache size | 82.3 / 95.1 | 61.8 / 62.0 (−25 / −35 %) |
  | On disk, gz | 22.5 / 22.8 | 21.6 / 21.6 (−4 / −5 %) |

  Scanning and decoding didn't change beyond noise. The files already store each key's shared prefix with the previous key once, and compress the rest, so the disk barely moves. The bar was 20 % on disk or 1.5 times the scan speed, so they aren't built. They would be worth another look if a cluster shows lookups bound by cache misses. On HBase, its `FAST_DIFF` block encoding keeps cached blocks prefix-encoded without a format change.
- **Dictionary encoding** (O11, **measured and rejected**, 2026-12-20, `DictionarySpike`, [Phase 8.34](../PERFORMANCE-REVIEW.md#phase-834-o11-dictionary-encoding-spike-measured-and-rejected--keep-inline-full-terms)): replacing IRIs and string literals with integer IDs (keeping numbers, dates, booleans, and triple terms inline for range scans), tested head-to-head against current inline `WholeRowTripleResolver` on four 1.5M-triple datasets (Tripatha's 1B-shaped `EntityGenerator` unlabelled and with 3 visibility labels, `WatDiv-SF100`, and `BSBM-10M`) using real Accumulo `RFile` (`gz`) and compacted RocksDB SSTs:
  - **Bar:** go only for `≥ 30%` less disk OR `≥ 2.0×` scan speed, with the label design accepted.
  - **Measured (Accumulo RFile `gz` B/triple, `spo+po+osp` + dictionary tables):**

    | Dataset (1.5M triples) | Inline (baseline) | `Hash128` + `id2term` (distributed-safe) | `Seq64` + `id2term` + `term2id` (idealized lower bound) |
    |---|---:|---:|---:|
    | Synthetic 1B-shaped (unlabelled) | **63.4 B/t** | 82.6 B/t (**+30.1% larger**) | 39.2 B/t (−38.3%) |
    | Synthetic 1B-shaped (3 labels) | **67.2 B/t** | 87.2 B/t (**+29.7% larger**) | 44.0 B/t (−34.4%) |
    | WatDiv SF100 (1.43 triples/term) | **59.3 B/t** | 100.2 B/t (**+69.0% larger**) | 48.0 B/t (−19.0%) |
    | BSBM 10M (4.34 triples/term) | **59.8 B/t** | 76.4 B/t (**+27.7% larger**) | 40.3 B/t (−32.5%) |

  - **Why `Hash128` loses on RFile disk:** 128-bit content hashes (required to avoid both 64-bit birthday collisions at `4.5×10¹¹` terms and central ID-allocator hotspots) are maximum-entropy random bytes that defeat RFile prefix compression and `gz`, whereas full inline IRIs compress 6–12×; adding `id2term` (`20.8–33.2 B/t`) makes `Hash128` **+28% to +69% larger** on disk than inline terms.
  - **Measured scan & lookup speed (compacted RocksDB, warm cache):** even **without** `id2term` decoding (pure ID-only intermediate scan/lookup), speedups were only `1.20–1.61×` (`Hash128`) and `0.99–1.34×` (`Seq64`) — missing the `2.0×` bar. Once `id2term` decoding is included to materialize output terms, both variants ran **1.4–5.6× slower** than inline (`Hash128`: `0.18–0.54×`; `Seq64`: `0.38–0.72×`), and distributed clusters would additionally pay a cold network round trip to `id2term`.
  - **Label & write-path cost:** under 3 visibility labels, `id2term` grew **+29%** (`1.29×` cells) to guard shared terms per label, and deleting statements cannot safely purge dictionary entries without global reference counting (risking lingering secret strings). `Seq64` also requires a distributed read-before-write allocator and creates an append hotspot at the end of `spo`.
  - **Decision:** **Rejected.** Keep Tripatha's inline full-term encoding (`WholeRowTripleResolver` + RFile prefix/`gz` compression + `O52a` in-place decoding + `O53` direct prefetched joins).

**Implemented in `v1.1.16`–`v1.1.18` (moved out of "Not started"):**
- **Distributed analytics engine — Spark 4.2 DataSource V2 reader & writer (O12 / O12b, `org.tripatha.spark.sql.TripathaDataSource`, `TripathaWrite`):** registered via `DataSourceRegister` (`shortName = "tripatha"`) in `tripatha.spark-<version>-job.jar`. Exposes a fixed 7-column RDF quad + visibility schema `(subject, predicate, object, datatype, language, graph, visibility)` directly over the backend-agnostic `Store` SPI (`hbase`, `accumulo`, and `rocksdb`):
  - **Predicate pushdown (`SupportsPushDownFilters`):** pushes `EqualTo` on `subject`, `predicate`, `object`+`datatype`, and `graph` directly into `RyaTripleContext` index selection (`spo`/`po`/`osp` range bounds + `ScanSpec.family`).
  - **Column projection pruning (`SupportsPushDownRequiredColumns`):** skips triple decoding or visibility extraction when not requested.
  - **Split-aligned parallel partitions (`TripathaScan.sliceRange`):** intersects the pushed `KeyRange` with `TableAdmin.splitRows(tableName, maxPartitions)` in unsigned byte order, assigning one Spark partition per HBase region or Accumulo tablet covering the range.
  - **Native cell-level visibility (`auths`):** enforces HBase `VisibilityController`, Accumulo `Authorizations`, and RocksDB visibility evaluation inside every partition scanner before rows reach Spark.
  - **Bidirectional writes (`O12b`, `SupportsWrite` / `TripathaWrite`):** writes (`writeMode=add`) or deletes (`writeMode=delete`) DataFrames containing at least `(subject, predicate, object)` plus optional `(datatype, language, graph, visibility)` — including RDF 1.2 `RyaTripleTerm` round-trips, `defaultGraph`, `defaultVisibility`, and per-partition batched `RyaStoreDAO` flushes (`batchSize`, default `4096`) across HBase, Accumulo, and RocksDB. See `examples/python/pyspark_graph_analytics.py`.
  - **Measured live across BOTH 8-server clusters (`500K` labeled RDF 1.2 triples, 16 pre-splits, `PUBLIC`/`TENANT_A`/`TENANT_B`, 100% identical row counts):**

    | Spark SQL Query (`format("tripatha")`, 8 threads) | Live 8-RS Apache HBase 2.6.6 | Live 8-TS Apache Accumulo 2.1.6 | Exact Rows |
    |---|---:|---:|---:|
    | **Q1 Full-store `COUNT(*)` (`17` split-aligned `spo` partitions)** | **3.744 s** (`133,794 rows/s`) | **5.206 s** (`96,222 rows/s`) | **500,957** |
    | **Q2 Full-store `GROUP BY predicate ORDER BY cnt DESC LIMIT 10`** | **3.943 s** | **5.986 s** | Top: `rdf:type` (`62,770`) |
    | **Q3 Predicate pushdown (`WHERE predicate = o#datePublished`, `2` `po` partitions)** | **0.933 s** | **3.025 s** | **13,740** |
    | **Q4 Server-side visibility filtering (`auths=PUBLIC`)** | **1.553 s** (`VisibilityController`) | **2.678 s** (native `Authorizations`) | **394,380** |

  - **Verified:** `TripathaDataSourceV2Test` (local Spark 4.2.1 SQL unit/integration tests on RocksDB covering pushdown plan verification, split slicing, SQL self-joins, and visibility isolation) + live `TripathaSparkSqlBench` runs on 8-RS HBase 2.6.6 and 8-TS Accumulo 2.1.6.


**Open questions, for the cluster:**
- **HBase's defaults and scale validation:** measured on an 8-region-server HBase 2.6.6 cluster (2026-12-18/19, [Phase 8.18](../PERFORMANCE-REVIEW.md#phase-818-hbase-266-cluster-validation-hbasecellwriter--counterobserver-fixes-and-default-tuning) and [Phase 8.19](../PERFORMANCE-REVIEW.md#phase-819-hbase-266-10m-validation-hbasebulkimport-o10-visibilitycontroller-overhead-o5-live-rebuild-and-writerregion-spread-fixes)): raised `HBaseStore` defaults from `lookupThreads=1, prefetchAhead=false` to `lookupThreads=4, prefetchAhead=true` (keeping `lookupCost=20`), divided `HBaseCellWriter`'s per-table `BufferedMutator` buffer by 8 to keep multi-threaded loads within `WriterOptions.maxMemoryBytes()`, and added immediate region spreading (`spreadRegions`) to `HBaseStore.addSplits` (lifting balanced 10M 16-client HTTP throughput 3.6× to `21.5 req/s` full / `28.3 req/s` partial access `A`). Validated 10M O10 `HBaseBulkImport` (`13m 20s`, 0 missing / 0 counter mismatches, 4.3× statement-table shrinkage under O34 `gz`), `VisibilityController` filtering (100% row-count parity with Accumulo), and zero-error O5 live `rebuild` (`2,421` concurrent HTTP reads, 0 errors). Optional protobuf endpoints (`IntersectionEndpoint`/`RangeCountEndpoint`) target HBase 3.0's shaded protobuf 4.x and remain to be measured on an HBase 3.0.0 cluster.
- **One range per subject on a cold cache** (20.2.8): measured at 500M on `b500m_` (2026-12-14, fresh anchors in both variant orders + warm): `sel-star` cold `223.2` vs `217.8 ms` (−2.4%, 3.2× more cells) and warm `120.9` vs `122.9 ms`; `sel-class` cold `218.0` vs `210.3 ms` (−3.5%, 8.5× more cells) and warm `109.6` vs `105.0 ms`. Because a subject's predicates share one RFile block, per-predicate ranges avoid transferring 3–9× unused cells at the same latency — keep `query.join.subjectranges=false`.
- **Hash or subject-range shards for the entity index:** at 100M, while lookups missed the cache, `class-value-mid` from the index was 50 % slower than from `po` (16.6 against 10.9 s), its 560,000 matches exceeding one sorted run. Shards cut at subject boundaries would give a merge global subject order, at the cost of balance as the data grows.
- **Join parallelism at 500M and 1B:** extended the [server intersection trial](../PERFORMANCE-REVIEW.md#phase-844-server-side-intersection) to concurrent clients at 500M ([Phase 8.5](../PERFORMANCE-REVIEW.md#phase-85-concurrent-accumulo-performance): 12–13× throughput and 3.6–3.7× less tserver CPU vs client-side) and 1B ([Phase 8.10](../PERFORMANCE-REVIEW.md#phase-810-1b-concurrent-server-side-intersection-on-accumulo): `server-default` with `adaptive-lookups=true` held `1.00–1.02` req/s across 8–32 clients vs `0.18–0.22` req/s without adaptive lookups, while client-side timed out at 900 s on 1 client). Keep the merge ratio and `adaptive-lookups=true` default as-is.
- **Value-range histograms at 1B** (O36, 20.3.10): measured at 500M ([Phase 8.7](../PERFORMANCE-REVIEW.md#phase-87-value-range-histograms-o36-on-500m-accumulo): 1.98× faster on `class-value-mid`, −99.97% planning entries) and **1B** ([Phase 8.9](../PERFORMANCE-REVIEW.md#phase-89-1b-accumulo-spark-load-m3-500m--1b-scaling-and-o36-histograms): `class-value-mid` `317` planning entries and completed with 532,897 rows vs 900 s timeout without histograms; below-cap `class-value`/`class-value-int` unchanged).
- **The online write path and maintenance at scale:** measured on the 8-tserver Accumulo cluster ([Phase 8.8](../PERFORMANCE-REVIEW.md#phase-88-adaptive-lookups-default-online-writes-and-maintenance-on-accumulo), [Phase 8.11](../PERFORMANCE-REVIEW.md#phase-811-multi-client-online-ingest-batch-rebuild-o5-and-1b-intersection-optimizations-o39-o40)): `stats:approxSize` took 1.12 s cold / 32 ms cached at 500M (`approx-class` 3.5 ms); single-client 16-thread online ingest with all three indexes sustained 14,368 triples/s over 10M triples, and 4 parallel 16-thread pods sustained 15,027 triples/s over 20M triples (+4.6%, flush/memory-bound at the 2 GiB tserver limit); `DROP GRAPH` of ~1M triples in a 10M store took 74.4 s; 5-phase batch `rebuild` (O5) rebuilt the full-text index of 20M triples in ~75 s (`352k` statements/s sort, `15.8 s` merge, `1.9 s` import, `0.3 s` finish).

**The 10^10 and 10^12 milestones:** the user's cluster holds 1B triples at most, so neither can run on the hardware available. The evidence for 10^12 is:
- measurements at 500M and 1B, with a time and capacity model fitted on the two ([Phase 8.12](../PERFORMANCE-REVIEW.md#phase-812-500m--1b-scaling-model-and-1012-extrapolation): linear disk at `143.7 B/triple`, linear Spark bulk load at `~10k triples/s/core`, linear O5 rebuild at `~267k triples/s/pod`, flat M3 selective queries and O36/O8 planning, and linear-in-output-rows star intersections);
- high-fan-out tablet and entity-shard runs ([Phase 8.13](../PERFORMANCE-REVIEW.md#phase-813-1t-shaped-tablet-and-entity-shard-fan-out-s100m-512-splits--1024-shards)): `s100m_` loaded with `512` tablets per statement table (16× `b1b_`) and `1,024` entity shards (64× `b1b_`, `3,705` online tablets across 8 servers) showed zero M3 selective latency penalty (`10.4–29.9 ms` 1-anchor, `144.6 ms` per 1,000-lookup batch) and `480–767 ms` server-side star intersections (~`0.47–0.75 ms`/shard across 8 servers);
- **the selective suite** (M3; `bench.sh --suite selective`, `JoinBench.selective`), whose answers don't grow with the store, so the growth of its times from 500M to 1B is the cost of reaching the same answer in a larger store.
  - **Why it's needed:** the default suite's constants are popular entities, classes, value ranges, words and boxes, and its answers grow with the store. Each of those grows with the generator's data by design, and so do incoming links: a popular entity gets more of them as linkers are added.
  - **What stays constant:** a person's, a review's or a product's own statements depend only on the seed and its index, whatever the dataset's size, and so does the number of its links; only their targets move. `EntityGeneratorTest` checks this at 1M, 500M and 1B. Other classes' geometries, and what an observation measures, come from a city picked among all cities, so they move too.
  - **The queries:** eight, each from 100 anchors (`--anchors`) among the dataset's first 10M entities (`--anchor-range`). Every size from about 75M triples up holds them, so 500M and 1B draw the same ones, and a cold pass reads about 1 % of them. An entity's IRI is a hash of its index, so they lie anywhere in the key space. Each follows only outgoing links:
    - a whole subject;
    - a person by e-mail address;
    - a star with an OPTIONAL;
    - one and two outgoing hops;
    - an e-mail address, then the employer;
    - a counted pattern (O26);
    - `sel-class`, the anchored persons of the most common nationality, whose answer is constant only if the anchors drive: if the class or country list drives, its cells grow with the store.
  - **Cold or warm:** each run draws its own anchors from its number and the number of anchors, so it reads keys no earlier run read (cold, as far as the caches go, on a command's first pass). `--same-anchors` reuses one set on every run (warm). The same `--warmup`, `--runs` and `--anchors` draw the same anchors at every size that holds the range, and Rows are the total over the timed runs.
  - **Checked locally,** at 1M and 10M triples on RocksDB, with `--anchor-range 100000` (which both hold) and 5 runs:
    - **the rows:** the same where no link is followed (`sel-email` 500 and 500, `sel-star` 595 and 595, `sel-class` 60 and 60, `sel-lookup` 5,010 and 5,010), `sel-unused` 1,315 and 1,317, and within 4 % past a link;
    - **the reads:** the same cells where no link is followed (1,009, 101, 317, 214, 121), within 5 % past one, so no query reads a class or value list at either size;
    - **the time:** p50 0.9 to 7 times the 1M figure at 10M, but 5 runs on one loaded machine aren't a measurement (`sel-class` took 9.0 ms at 10M in one pass and 18.9 ms in the next); the cluster runs are.

  The runbook is in [tripatha.loader/README.md](../tripatha.loader/README.md#measuring-on-a-cluster).

---

## 21. Invariants

Breaking any of these loses data or results, or makes the store refuse to start:

1. **No `00` or `01` in encoded values.** They split rows. Use mango's encoders, never Accumulo lexicoders ([section 7.4](#74-why-00-and-01-are-reserved)).
2. **Don't change existing encodings.** Every stored row and every range depends on them. For example, adding a `wktLiteral` type resolver would change how the existing objects are stored.
3. **Index terms depend only on what `spo` stores.** Deletes recompute them from the stored statement.
4. **Index puts and deletes use the statement's timestamp**, like the statement tables.
5. **Changing the text or geo rules means bumping `TextAnalyzer.VERSION` or `GeoCells.DEFINITION`**, so existing indexes are rebuilt.
6. **An index table never exists while its index is off.** It would silently stop receiving writes.
7. **A batched-join prefetch is complete or absent.** A key missing from it must mean "ask the store".
8. **Blank nodes are IRIs in `RyaSchema.BNODE_NAMESPACE`** everywhere inside the Sail. The inference engine relies on it.
9. **`null` context:** any graph in a Tripatha pattern, the default graph in RDF4J.
10. **Per-request settings go on the connection's configuration**, never on the store's.
11. **New query nodes clone their `Var`s.** RDF4J 6 allows one parent per `Var`.
12. **`init()` must not write to an existing store.** Read-only users must be able to open it.
13. **One DAO, one writer thread.** Parallel writers use separate DAOs.
14. **A triple term is never a constant `Var` of a statement pattern.** It is bound through a row (`TripleTermOptimizer.fold`); RDF4J's statement-pattern step would otherwise give one `Var` two parents.
15. **A triple-term range only narrows.** The `TripleRef` that follows checks every result, as index searches are checked against `spo`.
16. **Every statement of a flagged store has its datatype marker.** Every `add` writes them, only a purge removes them, and a DAO never writes to a store newer than itself. A missing marker would hide the statements of its type from comparisons.
17. **A value range only narrows.** The filter stays and decides every row ([section 12.9](#129-comparisons-as-value-ranges)).
18. **Every stored statement has exactly one entity posting** when the entity index is on. Its matches are answers, not candidates: a missing posting loses rows, a stale one adds them ([section 13.7](#137-the-entity-index-stars-shard-by-shard)).
19. **A store with the entity index has storage version 1.2.0,** so code that doesn't keep the index never writes to it.
20. **A statement deleted during a rebuild stays out of the index.** While an index is BUILDING, each delete is recorded before it is made, and a job's finish replays the record after its import; graph drops wait for the job. A store that has had a job is at version 1.3.0, so code that records nothing never writes to it ([section 18.6](#186-rebuild)).
21. **The Spark build's keys sort as the cells do.** A `Shuffle.Key`'s unsigned bytes must order as the cell's partition, row, family, qualifier and label, compared one after another, and every key of a partition must start with the bytes its range's bounds share. Otherwise a file's cells reach its writer out of order, and equal keys aren't combined ([section 18.7](#187-the-spark-build)).

---

## 22. Glossary

| Term | Meaning |
|---|---|
| **Authorizations** | The labels a scan presents. A cell is returned only if its visibility expression is satisfied by them. |
| **BatchScanner** | Accumulo reader that scans many ranges in parallel and returns results unordered. |
| **BatchWriter** | Accumulo writer that buffers mutations and sends them in the background. `flush()` waits for them. |
| **Binding set** | One solution of a query: values for some variables. |
| **Cardinality** | Estimated number of results of a pattern, used to order joins. |
| **Column family / qualifier** | Second and third parts of an Accumulo key. Tripatha puts the graph IRI in the family. |
| **Combiner** | Accumulo iterator that merges all cells of a key into one, for example by adding them up. |
| **Context** | RDF4J's name for a named graph. |
| **DAO** | Data access object: `RyaStoreDAO`, the class that reads and writes the tables. |
| **Default graph** | The statements without a named graph. Their column family is empty. |
| **Geohash** | Base-32 name of a rectangle on Earth. A longer name is a smaller cell inside the shorter one. |
| **Index (secondary)** | The optional `text` and `geo` tables that list candidate statements for search filters. |
| **Iterator (Accumulo)** | Code running inside tablet servers on the sorted stream of cells (filters, combiners, versioning). |
| **Marker byte** | Last byte of a stored object, telling which resolver decodes it. |
| **Mutation** | A set of changes to one Accumulo row, applied atomically. |
| **Named graph** | A set of statements identified by an IRI. The fourth element of a quad. |
| **Range scan** | Reading every key between a start and an end key, which is fast because keys are sorted. |
| **Resolver** | `RyaTypeResolver`: turns one datatype into bytes and back. |
| **Row** | First part of an Accumulo key. Keys are sorted by it first. |
| **Sail** | RDF4J's storage plug-in API ("Storage And Inference Layer"). |
| **Scanner** | Accumulo reader for one range, with results in sorted order. |
| **Statement pattern** | A triple with variables. A leaf of the query tree. |
| **Tablet / tablet server** | A row range of a table, and the server that holds it. |
| **Trace** | A record of what one request does in Accumulo: its plan, scans and writes, each with a reason ([section 17.5](#175-tracing-a-query)). |
| **TripleSource** | The RDF4J interface the evaluation reads statements through: `getStatements(s, p, o, contexts)`. |
| **TupleExpr** | A node of RDF4J's query algebra tree. |
| **Visibility** | A label expression on an Accumulo cell, such as `A&(B\|C)`. Tripatha gives every cell of a statement the statement's label. |

---

## 23. Transactions and ACIDity across backends

Apache Accumulo and Apache HBase guarantee **single-row atomicity**, not distributed multi-table transactions, while Tripatha spreads every RDF statement across three statement tables (`spo`, `po`, `osp`), named-graph markers (`graphs`), cardinality counters (`eval`), and optional secondary indexes (`text`, `textcount`, `geo`, `entity`). By default (`tx.enabled=false`), writes stream directly to the DAO for maximum bulk ingest throughput (where `commit()` flushes and `rollback()` is a no-op).

When `tx.enabled=true`, Tripatha layers a backend-agnostic transactional subsystem (`org.tripatha.store.tx` + `TransactionBuffer` in `tripatha.sail`) entirely above the `Store` SPI using each backend's native single-row compare-and-set (`Store.compareAndSet`), combined with native multi-table snapshots on RocksDB and ordered seqlock verification on Accumulo and HBase.

### 23.1 Layered ACIDity model & backend matrix

Tripatha decomposes transactional guarantees into four composable levels:

1. **Level 1 — Connection-scoped write buffering (`TransactionBuffer`, `BufferedTripleSource`):** `add`, `remove`, and `clear` stay buffered in memory up to `tx.maxbuffer` (`100,000` operations) until `commit()`. `rollback()` discards the buffer with zero writes reaching storage. Reads inside an open transaction (`evaluate`, `getStatements`, `hasStatement`, `size`, `getContextIDs`) overlay uncommitted adds and hide uncommitted deletes/clears.
2. **Level 2 — Durable commit journal & serialized crash recovery (`TxJournal`, `TxSerializer`):** before mutating any data table, a committing transaction validates the entire batch (failing invalid IRIs/values with `400` pre-journal) and durably writes a single `COMMITTED` record into `<prefix>txlog`. Crashed commits are recovered oldest-first under exclusive recovery leases before any later commit or consistent read can act on overlapping scopes.
3. **Level 3 — Visibility-scoped Optimistic Concurrency Control & lease fencing (`TxLockManager`, `TxCoordinator`, `TxLeaseFence`):** commits acquire deadlock-free sorted-key leases, renew both locks and journal entries in the background (`leaseMs / 3`), verify observed optimistic version counters, fence every flush/delete/drop against lease loss, advance version counters, and release leases.
4. **Level 4a — Read isolation (`RocksSnapshot` on RocksDB; ordered seqlock `TxCoordinator.executeConsistentRead` on Accumulo/HBase):** prevents readers from observing half-applied commits across tables and prevents multi-graph read-only transactions from mixing snapshots.

| Guarantee (`tx.enabled=true`, `journal=true`, `locking=graph\|subject`) | RocksDB (single-node) | Accumulo (distributed) | HBase (distributed) |
|---|---|---|---|
| **Atomic rollback & read-your-own-writes** | Yes (`TransactionBuffer`) | Yes (`TransactionBuffer`) | Yes (`TransactionBuffer`) |
| **Crash durability & serialized recovery** | Yes (`<prefix>txlog` WAL) | Yes (`<prefix>txlog` WAL) | Yes (`<prefix>txlog` WAL) |
| **Single-batch atomic multi-table apply** | Yes (single `WriteBatch`) | Staged 10k-cell fenced flushes | Staged 10k-cell fenced flushes |
| **Mid-apply lease fencing & buffer discard** | Yes (`TxLeaseFence` + `discard()`) | Yes (`TxLeaseFence` + staged `discard()`) | Yes (`TxLeaseFence` + staged `discard()`) |
| **Non-retryable post-commit failure (`503`)** | Yes (`TxOutcomeUnknownException`) | Yes (`TxOutcomeUnknownException`) | Yes (`TxOutcomeUnknownException`) |
| **Lost-update OCC & multi-tenant labels** | Yes (synchronized CAS) | Yes (`ConditionalWriter`) | Yes (`Table.checkAndMutate`) |
| **Single-query read isolation** | Native `org.rocksdb.Snapshot` (zero extra scans) | Ordered seqlock (`tx.consistentreads=true`, 3 batched `txlog` RPCs) | Ordered seqlock (`tx.consistentreads=true`, 3 batched `txlog` RPCs) |
| **Multi-graph read-only transactions** | Native frozen snapshot (`IsolationLevels.SNAPSHOT`) | Re-verifies all pinned scopes on every read & read-only `commit()` | Re-verifies all pinned scopes on every read & read-only `commit()` |
| **Non-blocking reads during long writes** | Yes (readers use historical snapshot) | Unrelated graphs non-blocking; overlapping graphs wait up to `consistent-read-wait` → `503` + `Retry-After` | Unrelated graphs non-blocking; overlapping graphs wait up to `consistent-read-wait` → `503` + `Retry-After` |

### 23.2 `<prefix>txlog` table layout & bounded O(1) slots

All transaction metadata lives in one `TableKind.METADATA` table (`<prefix>txlog`). These key prefixes share the table without colliding:

| Prefix | CF / CQ | Value encoding | Purpose & lifecycle |
|---|---|---|---|
| `lock:<scopeKey>` | `l` / `lease` | `expiresAtMs (8B BE) + txId` | Per-scope exclusive commit lease (`g\u0001<vis>\u0001<graph>`, `s\u0001<vis>\u0001<subj>`, or `all\u0001<vis>`). Point-read / CAS only — **never prefix-scanned**. Deleted on release on RocksDB; reset to `EMPTY` on Accumulo & HBase (see §23.7). |
| `act:00`..`act:31` (overflow `act:x:<txId>`) | `a` / `slot` | `expiresAtMs (8B) + txIdLen (4B) + txId + visCount (4B) + [vis...]` | Bounded 32-slot active-commit registry scanned for wildcard `CLEAR ALL` and cross-graph reads (`GRAPH ?g`, unscoped queries, `size()`, `getContextIDs()`). Fixed slots reset to `EMPTY` via CAS (zero LSM tombstones); overflow rows (`> 32` concurrent commits) use unique UUID keys and are deleted on release. |
| `ver:<scopeKey>` | `v` / `ver` | `version (8B BE)` | Monotonically increasing optimistic version counter for each graph/subject/`all`/`any` scope. Point-read / CAS only. |
| `tx:s:00`..`tx:s:31` (overflow/legacy `tx:<txId>`) | `j` / `entry`, `j` / `lease` | `entry`: `status(1B) + createdAt(8B) + leaseExpiry(8B) + TxSerializer(v2)`, or for an entry above 16 KiB its head, `TxSerializer(v3)`: id, labels, scopes, versions and the number of operations; `lease`: `renewedExpiry(8B) + txId` | Bounded 32-slot durable commit journal. Fixed slots are claimed via `CAS(EMPTY\|null, payload)` and cleared via ABA-safe `CAS(payload, EMPTY)` on completion — eliminating uncompacted `tx:<uuid>` tombstones on LSM stores. Embedding `txId` in `(j, lease)` prevents stale lease renewals from leaking across reused slots. Legacy `tx:<txId>` rows remain readable and are deleted on completion. |
| `txb:<txId>` | `j` / `entry`, `j` / `created` | `entry`: `TxSerializer(v2)`, the whole entry; `created`: `writtenAtMs (8B BE)` | The body of a large journal entry (above 16 KiB serialized, about a hundred statements), whose `tx:` slot holds only its head. Every consistent read and every commit reads the entries of all running commits to learn their scopes; with the operations there, each such read took megabytes while a commit of thousands of statements ran (2.2 MB and 106 ms a check against 56 ms, measured on HBase with 4,000-row commits). Written durably **before** the head and deleted **after** the head is cleared, so a head always has its body and still marks the commit as started. Read only to replay the entry (`TxJournal.getPending`). A crash between the two writes leaves a body that no entry refers to: `TxJournal.recover` deletes those older than one hour (`deleteOrphanBodies`, looked for every 10 minutes, by the `created` column, without reading the bodies). Not under `tx:`, so journal scans don't cross its deleted rows. |
| `del:g:<graph>`, `del:default`, `del:all` | `d` / `ts` | `timestamp (8B BE)`, stamped with that same timestamp | Accumulo and HBase only: the highest cell timestamp that commits have deleted in a graph (`del:all`: by `CLEAR ALL`). The highest one wins without a CAS. A commit reads it under its locks and stamps new cells above it, so a delete of a cell written by a server whose clock is ahead can't hide a later insert. |
| `failed:<txId>` | `f` / `entry`, `f` / `error` | Raw original `entry` bytes + UTF-8 error message | Quarantine area for expired entries that failed with a strictly permanent encoding rejection (`UnsupportedValueException` / `RyaTypeResolverException`). |

**Why bounded slots matter:** early prototypes wrote one `EMPTY` `lock:<scope>` row per graph and deleted one `tx:<uuid>` row per commit. After 100,000 distinct graphs, scanning `lock:` (or skipping 100,000 uncompacted RocksDB tombstones in `tx:`) degraded commit latency after an all-graph read from `0.3 ms` to `68 ms`. With fixed `act:00..act:31` and `tx:s:00..tx:s:31` slots plus `ReadOptions.setIterateUpperBound` in `RocksScan`, all-graph-read commit latency stays flat at **`0.23 ms` after 100,000 distinct graphs**.

### 23.3 Commit protocol, Dekker ordering, lock escalation & lease fencing

```mermaid
sequenceDiagram
    participant C as Sail Connection
    participant Co as TxCoordinator
    participant L as txlog (act/lock/ver/tx)
    participant D as Data Tables (spo/po/osp/eval/idx)

    C->>Co: commit(txId, lockScopes, expectedVersions, bumpScopes)
    Co->>L: 1. Claim act:slot (Dekker: BEFORE lock:all check)
    Co->>L: 2. Check lock:all + CAS sorted lock:<scope>
    Note over Co,L: If expired lock has pending tx, recover it FIRST and retry
    Co->>L: 3. Check overlapping act:/lock:/tx: + verify expectedVersions
    Co->>D: 4. Resolve concrete deletes & timestamps + validateTxBatch (400 if invalid)
    Note over Co,L: If concrete delete hits unlocked visibility (e.g. unlabelled ""),<br/>release locks, escalate lockScopes, and loop to Step 1
    Co->>L: 5. Fence check (assertHeld) + CAS COMMITTED into tx:s:slot
    Note over Co,L: Background heartbeat renews lock:*, act:slot, and (j,lease) every leaseMs/3
    Co->>D: 6. applyTxBatch under TxLeaseFence (assertHeld before every flush/delete/drop)
    Note over Co,D: On any failure/lease loss: writer.discard() + throw TxOutcomeUnknownException (503)
    Co->>L: 7. assertHeld + bump ver:<scope> & ver:any:<vis>
    Co->>L: 8. assertHeld + clear tx:s:slot (CAS -> EMPTY)
    Co->>L: 9. Release lock:<scope> + clear act:slot (finally)
```

Key safety invariants in this protocol:

1. **Dekker ordering between `act:` and `lock:all:`:** Every writer publishes its `act:<slot>` *before* checking `lock:all:<vis>`, while a wildcard `CLEAR ALL` acquires `lock:all:<vis>` *before* scanning `act:`. Neither can miss the other.
2. **Pre-journal validation:** `RyaStoreDAO.validateTxBatch` checks every statement (graph IRIs, qualifiers, resolvers, row sizes) *before* writing `COMMITTED` to `txlog`, so malformed updates return `400 Bad Request` and can never poison the journal.
3. **Dynamic lock escalation for shared/unlabelled deletes:** When a tenant with `cv=A` deletes a shared unlabelled (`""`) triple, `TxCoordinator` inspects the resolved `TxBatch.Delete` cells' stored column visibilities. Any visibility token not covered by `currentLockScopes` triggers a clean lock release, scope expansion, and retry — serializing concurrent tenants modifying the same unlabelled triple without blocking tenants that touch only their own labelled data.
4. **Universal `discard()` & non-retryable `TxOutcomeUnknownException`:** `applyTxBatch` runs under `TxLeaseFence` and calls `writer.discard()` + `indexes.discardCounts()` on *every* `Throwable` so abandoned mutations never leak into the next commit's buffer. Once `tx:s:<slot>` is written OR `applyTxBatch` begins (even when `tx.journal=false`), any subsequent error throws `TxOutcomeUnknownException` (HTTP `503`), which `SparqlOperations` never retries automatically so non-idempotent updates (such as counter increments) cannot execute twice.

### 23.4 Crash recovery & poison-pill quarantine

Crash recovery runs automatically on startup, periodically (`tx.recoveryintervalms`, default `60 s`), on demand via `POST /admin/tx/recover`, and **synchronously before any later transaction can steal an expired lock or commit/read on an overlapping scope**:

1. **Exclusive recovery leases & TOCTOU barrier:** `TxJournal.recoverEntry` acquires recovery leases on `effectiveLockScopes ∪ effectiveBumpScopes` (deferring safely if any overlapping scope is held by a live writer), then re-reads the journal slot under lock to eliminate double-replay races.
2. **Pre-commit version inspection (`TxSerializer` v2):** Each v2 journal entry records `preCommitVersions` captured under lock right before apply:
   - `SUPERSEDED` (any scope advanced past `pre + 1`): refuses to replay so a delayed recovery can never clobber newer commits.
   - `ALREADY_APPLIED` (some scope already at `pre + 1`): finishes remaining version bumps (`bumpVersionsAtLeast`) and clears the slot without re-applying.
   - `NEEDS_REPLAY`: replays concrete adds/deletes/clears via `RyaStoreDAO.replayTxBatch` (idempotently, without re-bumping `eval` stats) under `TxLeaseFence`, advances versions to `pre + 1`, and clears the slot before releasing locks.
3. **Safe quarantine:** Only an *expired*, known-format entry that fails replay with a strictly permanent encoding rejection (`UnsupportedValueException` / `RyaTypeResolverException`) is quarantined — copying the full raw entry bytes to `failed:<txId>` before clearing `tx:`. Unexpired entries, unknown/newer format versions (rolling upgrades), and transient runtime errors (including `IllegalArgumentException`) are never quarantined or discarded.

### 23.5 Visibility-scoped OCC & multi-tenant isolation

To prevent lost updates across overlapping authorizations while keeping disjoint tenants completely isolated (zero lock contention and zero timing side-channel):

- **`txReadLabels()`** = `{""} ∪ conf.getAuths() ∪ visibilityTokens(conf.getCv())`: every version read/observed covers all labels the connection is permitted to read.
- **`txWriteLabels()`** = `visibilityTokens(conf.getCv())`: normal `ADD`s bump only the writer's own label scopes (plus `any:<vis>`).
- **`txLockLabels()`** = `txWriteLabels() ∪ conf.getAuths()`: writers sharing authorizations (e.g., both authorized for `[A, B]`, one writing `A` and one writing `B`) serialize on their shared labels, while disjoint tenants (`auths=[A], cv=A` vs. `auths=[B], cv=B`) lock completely disjoint keys.
- **`CLEAR` of a graph on Accumulo & HBase:** no table is ordered by graph, so finding a graph's cells means reading a whole table. `TransactionBuffer.statementsToClear` does that once for all the `CLEAR`s of the commit, with all regions or tablets read in parallel (`RyaStoreQueryEngine.queryGraphs`), while the batch is resolved, before the journal entry is written and readers start to wait, and turns the `CLEAR` into single `TxBatch.Delete`s (step 4 of §23.3). `CLEAR ALL`, the default graph, `tx.locking=subject`, and clears of more than 20,000 statements stay a `TxBatch.Clear`, for which the DAO reads every table while readers wait.
- **`StagedClear` & shared deletes:** `StagedClear` locks and bumps all `txReadLabels()` (including unlabelled `""`) because clearing a graph deletes every visible triple in it; `StagedDelete` dynamically escalates locks/bumps to every deleted cell's stored visibility tokens (§23.3).
- **Read scope tracking:** `evaluateInternal` walks the full RDF4J query AST (`StatementPattern`, `ArbitraryLengthPath`, `ZeroLengthPath`, `Dataset` `FROM`/`FROM NAMED`) so `GRAPH <g>` observes `g:<vis>:<g>`, while `GRAPH ?g` and unscoped patterns observe version-only `any:<vis>` (bumped on every commit without introducing lock contention between disjoint graphs). `getStatements`, `hasStatement`, `size`, and `getContextIDs` observe the exact matching scopes.

### 23.6 Read isolation: RocksDB Snapshots vs. Cluster Seqlock Consistent Reads

- **RocksDB (`Store.supportsSnapshots() == true`):** `startTransactionInternal()` opens a ref-counted `org.rocksdb.Snapshot` (`RocksSnapshot`) attached to `StoreRdfConfiguration.getReadSnapshot()` and passed through `ScanSpec.snapshot()` to `RocksScan`, `RocksCount`, and `RocksIntersection`. `RocksCellWriter` stages multi-table deletes and puts into a single atomic `WriteBatch`. Concurrent commits remain completely invisible until `commit()`/`rollback()` with zero metadata-scan overhead.
- **Accumulo & HBase (`Store.supportsSnapshots() == false`, `tx.consistentreads=true`):** `TxCoordinator.executeConsistentRead` wraps `evaluateInternal`, `getStatementsInternal`, `hasStatementInternal` (stopping at the first match in `O(1)` memory), `sizeInternal`, and `getContextIDsInternal` in an ordered seqlock barrier:
  1. **Pre-read (`1 batchScan` on `<prefix>txlog`):** reads `ver:*`, `lock:*`, `act:*` (only for cross-graph reads), and `tx:*` in one RPC. Recovers expired pending entries, backs off if a live overlapping commit is writing, and checks that any previously pinned scopes in `observedVersions` have not drifted.
  2. **Execute & materialize:** runs the scan/query (stopping at first match for `hasStatement`; buffering up to `tx.consistentreadmaxrows`, default `100,000`, and failing with `TxConsistentReadLimitException` → HTTP `413` if exceeded).
  3. **Ordered post-read (`2 sequential batchScans` on `<prefix>txlog`):**
     - **Call 1:** scans ONLY `lock:*`, `act:*`, and `tx:*` first.
     - **Call 2:** scans ONLY `ver:*` strictly *after* Call 1 completes.
     Because writers bump `ver:*` *before* clearing `tx:*` and releasing `lock:*`/`act:*`, splitting Call 1 → Call 2 proves that a reader can **never** observe both an unchanged `ver:*` and cleared locks/journal even when `Store.batchScan` evaluates ranges in parallel or arbitrary order.
     A live `lock:`/`act:` entry whose holder has no `tx:` entry does not make a reader wait: with the journal, a commit writes that entry before its first change, and removes it only after bumping `ver:*`. So the reads before Call 1 saw none of the changes, or Call 2 shows whether they may have missed some. The exceptions are locks held by a recovery (`recover:…`), which writes for an entry of another transaction, any entry this version cannot read, and `tx.journal=false`; there readers wait as long as the lock is held.
  4. **Multi-graph read-only transactions:** every subsequent read inside `begin()` includes *all* previously pinned scopes in `observedVersions` in both pre-read and post-read checks, and read-only `commit()` runs `verifyReadOnlyTransaction` (Call 1 → Call 2) so two queries across `G1` and `G2` in one transaction can never return a torn cross-graph transfer.
  5. **Wait budget & unrelated graphs:** reads targeting a specific `GRAPH <g>` never wait on commits to other graphs. Reads overlapping an active commit wait with capped exponential backoff (`5 → 250 ms`) up to `tx.consistentreadwaitms` (default `5 s`), throwing `TxReadBusyException` (HTTP `503` + `Retry-After`) if the commit is still active.

### 23.7 Backend-specific mechanics

- **RocksDB (`tripatha.rocksdb`):**
  - `compareAndSet` synchronizes on `RocksDatabase.casLock()` and performs atomic read-compare-write/delete directly against the `txlog` column family.
  - Because RocksDB orders keys by monotonic sequence numbers (no same-millisecond `Delete`-masks-`Put` rule), released `lock:<scope>` rows are deleted outright (`CAS(val, null)`), so re-acquiring a graph lock succeeds in 1 CAS and dead lock rows never accumulate on disk.
  - `RocksScan` sets `ReadOptions.setIterateUpperBound` from the scan's maximum upper bound so bounded `act:` prefix scans stop immediately at `acu` without scanning past deleted `lock:` tombstones.
  - Native `org.rocksdb.Snapshot` + atomic `WriteBatch` provide full Level 4a Snapshot Isolation without entering the seqlock path.
    - **One batch per commit (`CellWriter.beginAtomic` / `endAtomic`):** `applyTxBatch` puts the whole commit in one `WriteBatch`, including the deletes of a `CLEAR` or `DROP` (`CellWriter.deleteVisible`), its counters and its index entries. Where a commit deletes cells it wrote itself, the writer looks them up in its own list, as they are not stored yet.
    - **Commits over 256 MB (`RocksCellWriter.ATOMIC_BYTES`):** a batch is held in memory, so dropping a graph of millions of statements is stored in several batches. Meanwhile `RocksDatabase.openSnapshot()` hands out a snapshot taken before the first one, so readers go on seeing the state before the commit. If such a commit fails or the process dies halfway, a part of it is visible until the journal replays it.
    - **Queries outside a transaction** open a snapshot of their own, released with their results: every scan of a join, `size()`, `getContextIDs()` and `getStatements()` reads the same state.
- **Accumulo (`tripatha.accumulo`):**
  - `compareAndSet` uses `ConditionalWriter` (`Condition` + `ConditionalMutation`) on `<prefix>txlog`.
  - Released `lock:<scope>` rows reset to `EMPTY` (`new byte[0]`) rather than `putDelete` so rapid `release → re-acquire` within the same millisecond is never shadowed by Accumulo's same-timestamp `Delete`-before-`Put` ordering.
  - `AccumuloCellWriter` buffers mutations locally while `TxLeaseFence.current() != null`, flushes in 10,000-cell chunks with a lease-ownership check before every flush, and drops the staging buffer cleanly on `discard()`.
  - An Accumulo `MultiTableBatchWriter` that failed once, for example because no tablet server answered within its timeout, refuses every later write. `AccumuloCellWriter` closes it after a failure and opens another for the next write, so a server recovers with its cluster. The writes the failed one held are lost, and `LostWrites` sees to it that every thread that had some is told: the one that saw the failure at once, the others by an exception from their next write or flush.
  - Transactional `deleteVisibleReturningMaxTimestamp` runs via `deleteVisibleFenced`, issuing exact-timestamp `putDelete` batches of 10,000 cells with `TxLeaseFence.check()` before every flush and returning the highest deleted cell timestamp so subsequent `Add` entries (and `graphs` markers) in `applyTxBatch` or crash recovery are stamped strictly newer (`maxDeletedTs + 1`), while `TxJournal` persists a monotonic per-`txId` `j:mints` floor across retries so even consecutive crashes between `CLEAR` and `INSERT` or clock-skewed endpoints can never have a `Delete(T)` shadow a re-inserted `Put(T)`.
- **HBase (`tripatha.hbase`):**
  - `compareAndSet` uses `Table.checkAndMutate`. A replacement carries no timestamp: the region server gives it one that is not below the cell it replaces, so a client whose clock is behind can't write a lock or version that stays hidden under the old one. An insert does the same, because HBase takes an empty value for none: stamped by the client, a lock or journal entry could land under the `EMPTY` that freed its slot while the call was under way, and be reported as written though no reader sees it. Only a cell that this store deleted before gets a client timestamp, above the delete's; a delete uses the stored cell's own timestamp.
  - Released `lock:<scope>` rows reset to `EMPTY` so rapid release/re-acquire across region servers with minor clock skew is never shadowed by an HBase `DeleteColumn` tombstone.
  - `HBaseCellWriter` mirrors `AccumuloCellWriter`: local transactional staging while fenced, 10,000-cell lease-checked flushes to `BufferedMutator`, and clean `discard()` on any error or lease loss. After a failed write or flush it goes on with new `BufferedMutator`s, so neither the rows that a failed commit left buffered nor its error reach a later one; `LostWrites` works as on Accumulo.
  - `HBaseStore.deleteVisibleReturningMaxTimestamp` returns the highest deleted cell timestamp alongside `TxJournal`'s durable `j:mints` floor so re-inserted statements and `graphs` markers strictly outrank `DeleteColumn` tombstones after `CLEAR`/`DROP` crash recovery or clock skew.
  - `HBaseBatchScan` executes the coalesced pre-read and ordered post-read `txlog` scans via multi-get + `MultiRowRangeFilter`.

### 23.8 HTTP semantics, configuration & explicit boundaries

| Condition | Exception | HTTP status | Endpoint retry? |
|---|---|---|---|
| Invalid IRI / control byte / row limit (pre-journal) | `UnsupportedValueException` | `400 Bad Request` | No |
| Write OCC conflict / multi-query read-only tx drift | `TxConflictException` / `SailConflictException` | `409 Conflict` | Yes for writes (`conflict-retries`); No for reads |
| Consistent read row cap exceeded | `TxConsistentReadLimitException` | `413 Content Too Large` | No |
| Consistent read wait budget exhausted | `TxReadBusyException` | `503 Service Unavailable` + `Retry-After` | Client retries after `Retry-After` |
| Failure / lease loss after journaling or apply start | `TxOutcomeUnknownException` | `503 Service Unavailable` | **Never** (client must verify store state first) |

**Explicit operational boundaries:**
- **One `tx.journal` setting per store:** every server of a transactional store must use the same value. A reader with `tx.journal=true` takes a lock without a journal entry for a commit that has not written yet, which is wrong for a writer with `tx.journal=false`.
- **`tx.journal=false`:** disables `<prefix>txlog` WAL durability; a writer crashing mid-apply cannot be recovered and may leave a half-applied commit visible to readers. Keep `journal=true` (default) whenever ACIDity is required.
- **Bulk & large streaming writes:** `tripatha.loader`, `tripatha.spark`, streaming `POST /sparql/data`, and `PUT /sparql/data` payloads reaching `tx.max-buffer` (`100,000` triples by default) bypass the transaction buffer for bulk throughput, so concurrent readers can observe those bulk loads in progress.
- **Accumulo scan consistency:** `tripatha.tx.enabled=true` cannot be combined with `tripatha.accumulo.scan-consistency=eventual` (rejected in both `RyaProperties` and `RyaStoreDAO.init()`, and `AccumuloStore` always forces `IMMEDIATE` on `<prefix>txlog` scans).
- **Mixed-version upgrades:** servers running `<= 1.2.5` do not read `act:` slots or clear `tx:s:` journal slots, so `<= 1.2.5` and `1.2.6+` servers must not share a transactional store (stop all servers before upgrading). Servers before `1.2.17` don't know the head of a large journal entry (`txb:` above): they leave it alone and treat every lock holder as busy while one is there, but they neither replay such an entry after a crash nor wait for its replay once its locks have expired. Upgrade every server of a transactional store before relying on commits above 16 KiB.
