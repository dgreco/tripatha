# Benchmarks

Three tools measure Tripatha's query performance on a laptop or a cluster.

- **The HTTP benchmark** ([`bench-http.py`](#http-concurrency)) measures a running endpoint under concurrent traffic, with optional fixed request rates, result comparisons and tracing.
- **The join benchmark** (`bench.sh`, `JoinBench`) runs a fixed suite of 29 queries over a generated store of 10M triples, in-process, on RocksDB, Accumulo or HBase. It was written to measure Tripatha's own optimizations ([ARCH.md section 20](../docs/ARCH.md#20-speed-and-scale-the-optimizations)), so it is not used to compare Tripatha with other engines.
- **The engine comparison** (`compare.sh`, `CompareBench`) runs a standard benchmark, [WatDiv](https://dsg.uwaterloo.ca/watdiv/) (the Waterloo SPARQL Diversity Test Suite), against Tripatha's SPARQL endpoint, as its native executable with RocksDB inside, and against four other open-source engines loaded with the same data, one after the other, over HTTP (ARCH.md 20.1):
  - [QLever](https://github.com/ad-freiburg/qlever) (Apache 2.0), a fast single-machine engine;
  - [Oxigraph](https://github.com/oxigraph/oxigraph) (MIT or Apache 2.0), an embedded store that, like Tripatha here, stores its data in RocksDB;
  - [Apache Jena Fuseki](https://jena.apache.org/documentation/fuseki2/) (Apache 2.0), backed by TDB2;
  - [OpenLink Virtuoso](https://vos.openlinksw.com/owiki/wiki/VOS) (GPLv2), a column-store RDF engine.

WatDiv has its own data generator and 20 query templates of four shapes (linear, star, snowflake, complex), designed by others and tuned for by no engine here.

## Quick start: the engine comparison

1. Install what it needs on your system (next section). `tripatha.loader/compare.sh --check` lists whatever is still missing, with the command that installs it.
2. Run `tripatha.loader/compare.sh --build`, from the repository's root.
3. Read the report it prints at the end, also saved as `tripatha.loader/target/compare/compare-<date>.md`.

The first run, at the default scale (about 10M triples), takes 35 to 40 minutes:
- building Tripatha and its native executable: 5 to 10 minutes;
- generating WatDiv's data and loading the three engines: about 3 minutes;
- measuring them one after the other: about 25 minutes, most of it Oxigraph's runs of the largest query (C3, 17 s each).

It needs about 3 GB of disk, plus Maven's downloads on a first build, and 8 GB of free memory. Later runs reuse the data and the stores; leave out `--build` unless the code changed.

## HTTP concurrency

`bench-http.py` runs the Phase 5 SELECT mix against an already running endpoint. It needs Python 3.10 or later and only uses the standard library. The generator can run on a separate host. Use a disposable store and a dedicated endpoint, since the trials can occupy all of its workers.

From the repository root, prepare the same generated data and templates for each build. Use a fresh directory for this experiment. JoinBench can replace tables in its own test database.

```bash
work=$(mktemp -d)
export BENCH_ROCKSDB_PATH="$work/rocksdb"
tripatha.loader/bench.sh --build --backend rocksdb --load-only
tripatha.loader/bench.sh --backend rocksdb --write-queries "$work/queries"
mvn -pl tripatha.standalone -am package -DskipTests -DskipITs
java -Xms2g -Xmx2g --enable-native-access=ALL-UNNAMED \
  -jar tripatha.standalone/target/tripatha-1.0.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --server.port=8080 --server.tomcat.max-keep-alive-requests=10000 \
  --tripatha.backend=rocksdb \
  --tripatha.rocksdb.path="$BENCH_ROCKSDB_PATH" --tripatha.table-prefix=bench_ \
  --tripatha.text-index=true --tripatha.geo-index=true
```

In another terminal set `work` to the same directory. To compare lookup policies, restart the endpoint on the same closed store for each trial, once with `--tripatha.join-lookup-threads=4`, once with `--tripatha.adaptive-lookups=true` and once with `--tripatha.join-lookup-threads=1`. Reuse the generated queries and give every run a new output directory.

```bash
python3 tripatha.loader/bench-http.py --endpoint http://127.0.0.1:8080/sparql \
  --queries "$work/queries" --clients 1,4,8,16,32,64 --warmup 64 --requests 512 \
  --out "$work/baseline"

# Compare the same set of result bindings at a fixed offered rate.
python3 tripatha.loader/bench-http.py --endpoint http://127.0.0.1:8080/sparql \
  --queries "$work/queries" --clients 32 --rate 155 --warmup 64 --requests 1200 \
  --against "$work/baseline" --out "$work/rate"
```

Use `python3 -B tripatha.loader/test_bench_http.py` to check the driver without starting a server.

- `--mix lookup,star-optional,prefix,star-in` is the default. Each name selects a `.rq` file. The driver cycles through them in order. Use deterministic SELECT queries that produce TSV. Queries with unstable blank node identifiers, unordered limits or time-dependent values can change between runs.
- Before timing, the driver saves the column header, number of rows and SHA-256 digest of sorted TSV rows in `reference.json`. This preserves duplicate counts. `--against` checks that all signatures match the previous run. Every timed response must have HTTP 200, TSV content and the expected row count. Add `--verify-results` to compare the full signature on every warm-up and timed response. Sorting and hashing consume client CPU and count toward elapsed trial time. Individual response times end before verification.
- By default each client issues its next request after reading the previous response. With `--rate`, each request has a scheduled arrival time. Latency includes any delay waiting for a client to become free. Compare both configurations at the same rate and check the generator has CPU headroom.
- `--trace` opens an SSE subscriber per request. A missing terminal event, dropped events or unclosed scans fail the run. Throughput includes draining the trace. Query latency ends with the response body.
- `summary.csv` gives requests per second and nearest-rank p50, p95 and p99 in milliseconds. `latencies.csv` contains per-request first-row and completion times. The first-row time measures receipt of a buffer containing the first complete data row, or the end of an empty response. Reverse the client order for the next trial to check for drift.

## Installing what they need

Both platforms need **GraalVM for JDK 25** ([Oracle GraalVM or GraalVM Community](https://www.graalvm.org/downloads/)) with `JAVA_HOME` pointing at it. It is the JDK of the build, and its `native-image` builds Tripatha's native executable.
- **With Oracle GraalVM,** `compare.sh` builds the profile-guided executable (`tripatha.standalone/build-optimized.sh`, about 5 minutes). It trains on the join benchmark's queries over a small store of its own, never on WatDiv.
- **With GraalVM Community,** which has no profile-guided optimization, it builds the default one.
- The report says which it measured. Oracle GraalVM is free to use and to redistribute at no charge under the [GraalVM Free Terms and Conditions](https://www.oracle.com/downloads/licenses/graal-free-license.html), but it isn't open source. They also need Maven, bash, curl and git, as for the rest of the build. The join benchmark needs nothing else. Oxigraph needs nothing either: `compare.sh` downloads a pinned release from GitHub, checks its SHA-256 and keeps it in `~/.m2/repository/.cache/tripatha-compare`.

### macOS

```bash
# QLever (Apple Silicon only): its official Homebrew tap. Recent Homebrew versions also ask you to trust a third-party tap.
brew tap qlever-dev/qlever
brew trust qlever-dev/qlever
brew install qlever

# A C compiler for native-image, and a C++ compiler and Boost for WatDiv, which is built from source.
# The word list WatDiv reads, /usr/share/dict/words, comes with macOS.
xcode-select --install          # if the command line tools aren't installed yet
brew install boost fuseki virtuoso
```

Check with `qlever-server --version`. If Homebrew answers `Refusing to load formula qlever-dev/qlever/qlever from untrusted tap`, the trust step didn't take and nothing was installed: run `brew trust qlever-dev/qlever` (or `brew trust --formula qlever-dev/qlever/qlever`), then `brew install qlever` again.

On an Intel Mac there is no QLever package: leave QLever out with `--engines tripatha,oxigraph`, or build it from source and set `QLEVER_BIN` to the directory holding `qlever-index` and `qlever-server`.

### Linux

These steps follow QLever's and the distributions' documentation. The Linux side of `compare.sh` (the reflink copy, `sha256sum`, these packages) has not been run on a Linux machine yet: report what differs.

On Debian and Ubuntu (amd64), QLever has an official package repository. Its `qlever-bin` package installs `qlever-index` and `qlever-server` in `/usr/bin`:

```bash
sudo apt update && sudo apt install -y wget gpg ca-certificates
wget -qO - https://packages.qlever.dev/pub.asc | gpg --dearmor | sudo tee /usr/share/keyrings/qlever.gpg > /dev/null
echo "deb [arch=amd64 signed-by=/usr/share/keyrings/qlever.gpg] https://packages.qlever.dev/ $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}") main" \
  | sudo tee /etc/apt/sources.list.d/qlever.list
sudo apt update
sudo apt install qlever

# native-image: a C compiler and zlib's headers. WatDiv: a C++ compiler, Boost's date_time library and a word
# list for /usr/share/dict/words.
sudo apt install build-essential zlib1g-dev libboost-date-time-dev wamerican
```

On Fedora and other RPM-based distributions: `sudo dnf install gcc gcc-c++ glibc-devel zlib-devel boost-devel words`. QLever has no package there, nor for arm64: build it from source and set `QLEVER_BIN`, or leave it out with `--engines tripatha,oxigraph`.

Check with `qlever-server --version`, and see [QLever's quickstart](https://docs.qlever.dev/quickstart/) for updates.

## Running them

```bash
# the join benchmark, in-process on RocksDB (loads its 10M-triple store the first time)
tripatha.loader/bench.sh --build

# the engine comparison on WatDiv, at scale factor 100 (about 10M triples), 5 queries per template
tripatha.loader/compare.sh --build

# only check that everything it needs is installed
tripatha.loader/compare.sh --check
```

Use `--build` after changing code, so the benchmarks run the change. For the comparison it rebuilds the modules and Tripatha's native executable, `tripatha.standalone/target/tripatha` (the `-Pnative` build, as in CI); without it, the executable is built only if it is missing. The first comparison run at a scale prepares its data and the engines' stores; later runs reuse them:

- `compare.sh` downloads WatDiv's source from the University of Waterloo, checks it against its SHA-256 and builds it in `~/.m2/repository/.cache/tripatha-compare`. WatDiv writes the data and the queries.
- Tripatha loads the data into a RocksDB store of its own (`RdfFileLoad`, through the same DAO as a live store, with its statistics counters and the entity index). QLever builds its index and Oxigraph loads and optimizes its store, from the same file.
- Tripatha's endpoint serves a copy of its store, so nothing it writes reaches the original. On macOS the copy is an APFS clone: instant, and sharing the store's blocks. On Linux it is a reflink copy where the file system has them (Btrfs, XFS), and otherwise a full copy, which needs as much free disk as the store.

Then the engines are measured one at a time: each one's server is started, measured alone on the machine, and stopped before the next starts. A last step compares their results and writes the report.

Everything goes under `tripatha.loader/target/compare` (`COMPARE_DIR` names another directory): one directory per scale factor (`watdiv-sf100`) holding the data, the queries and every engine's store, each engine's results of a run (`runs/<date>`), the logs and the reports. Delete a scale's directory to start it afresh.

| Option | Default | |
|---|---|---|
| `--scale N` | `100` | WatDiv's scale factor: about 105,000 triples each |
| `--per-template N` | `5` | queries generated from each of the 20 templates |
| `--engines a,b` | `tripatha,qlever,oxigraph,fuseki,virtuoso` | which engines; Tripatha is always one of them |
| `--only a,b` | all | run only these queries (`S1-01,C3-02`) |
| `--warmup N`, `--runs N` | 3, 10 | runs per query and engine, before and while timing |
| `--timeout S` | 120 | seconds per query run |
| `--out DIR` | `target/compare` | where the reports go |

| Environment variable | |
|---|---|
| `TRIPATHA_HEAP` | the heap of Tripatha's native executable (`-Xmx`, `6g`) |
| `TRIPATHA_MIN_HEAP` | its minimum heap (`-Xms`), the heap by default: its collector sizes the young generation from it. Set it empty to leave `-Xms` out |
| `TRIPATHA_PGO` | `false` builds the default executable even with Oracle GraalVM |
| `TRIPATHA_NATIVE` | another executable to serve instead of the one built here, never built itself: for comparing builds |
| `TRIPATHA_ARGS` | more endpoint settings for Tripatha, for example `--tripatha.join-lookup-threads=1` |
| `QLEVER_MEMORY` | QLever's memory for queries (`6G`) |
| `QLEVER_SERVER_ARGS` | more options for `qlever-server`, for example `--enable-prefilter-on-index-scans false` |
| `QLEVER_BIN` | the directory of `qlever-index` and `qlever-server`, if they aren't on the `PATH` |
| `OXIGRAPH` | another Oxigraph binary than the pinned release |
| `FUSEKI_JAR` | path to `fuseki-server.jar` if not in Homebrew's default location |
| `VIRTUOSO_BIN` | directory containing `virtuoso-t` and `isql` if not on `PATH` or in Homebrew's default location |
| `VIRTUOSO_MEMORY_GB` | Virtuoso's buffer-pool memory budget in GiB (`6`, or `4` in `live-ingest-bench.sh`) |
| `BOOST_HOME` | Boost's prefix, for building WatDiv (on macOS, Homebrew's by default) |

The servers listen on 127.0.0.1 only, on ports 7101 (Tripatha), 7102 (QLever), 7103 (Oxigraph), 7104 (Fuseki) and 7105 / SQL 17105 (Virtuoso), and only one runs at a time.

## Reading the comparison

The report (Markdown and CSV, `compare-<date>`) starts with each engine's version, settings, load time and size on disk.

- **The engines must hold the same data.** The report first compares their statement counts.
- **They must return the same rows.** A query whose row count differs between engines, or that fails on one, is marked and left out of the summary.
- **How a query is timed:** a SPARQL protocol POST, its whole result read as TSV, uncompressed, to the last byte. QLever keeps a cache of results, which would answer the timed runs from the warm-up, so it is emptied before each of its runs.
- **One engine at a time:** the engine being measured is the only one running, so the others take none of its processors, memory or disk. It first runs every query once, so it starts warm (a JVM's compiler, say), then each query's warm-up and timed runs.
- **The summary** is the geometric mean of the p50s over the queries every engine answered with the same rows, overall and per query shape.
- **Warm cache only:** a cold-cache run needs the operating system's caches dropped (`sudo purge` on macOS), which the script doesn't do.
- Tripatha runs as its native executable, which has no JIT compiler and, as built, the Serial garbage collector: it starts at full speed but is slower than on the JVM on queries with large results.
- Tripatha's store size includes its statistics counters and its entity index, which the other engines don't build.
- The engines run one after the other, so anything else busy on the machine moves one engine's figures and not the others': keep other heavy programs closed while it runs.

## WatDiv

WatDiv is the work of G. Aluç, O. Hartig, M. T. Özsu and K. Daudjee. When reporting results, cite their paper, as they ask: G. Aluç, O. Hartig, M. T. Özsu, and K. Daudjee. [Diversified stress testing of RDF data management systems](https://doi.org/10.1007/978-3-319-11964-9_13). In *Proc. 13th Int. Semantic Web Conference*, Part I, pages 197–212, 2014.

- **It is not part of this repository.** WatDiv publishes no license, so its source, data model and templates can't be redistributed under this project's license. `compare.sh` downloads version 0.6 from its publisher, checks it, and builds it on your machine.
- **Each generation is a new dataset.** WatDiv seeds its random numbers from the clock, and builds strings from the system's word list, so two generations differ, also between machines. The script generates the data and the queries once per scale factor and keeps them, so every engine and every later run use the same files. Compare numbers only within one generated dataset.
- **Some queries find nothing.** WatDiv picks a query's constants from its model's distributions, so some combinations don't occur in the data: at scale factor 100, every query of S3, S5 and S7 came back empty, on every engine.
- It is built as C++14: its code uses `std::random_shuffle`, which C++17 removed.

## Splitting a busy range in an existing Accumulo store

Use `split-hot` for stores prepared with the Tripatha generator. Repeat the original dataset and index options so the loader can verify the fingerprint and index definitions. Choose a predicate for `po` or add a single word for `text`. Both examples only preview changes.

```bash
dataset=(--accumulo-properties "$CLIENT_PROPERTIES" --table-prefix b2b_ --triples 2B
         --text-index --geo-index --entity-index --entity-shards 16)
tripatha.loader/run.sh split-hot "${dataset[@]}" --hot-predicate o:hasResult
tripatha.loader/run.sh split-hot "${dataset[@]}" --hot-predicate rdfs:comment --hot-term gaick
```

The preview shows the proposed split keys in hex and the projected distribution of matching rows. It reads store metadata and regenerates sample keys locally. Check that the dataset still reflects the workload. Concurrent updates and partial loads can make estimates inaccurate. For stores larger than 40,000 entities, the planner draws 20,000 entities for planning and another 20,000 for validation. Smaller stores use every generated entity. A plan needs at least 32 matching planning rows and a nonempty validation bucket for each proposed tablet.

To apply a reviewed plan, repeat the command with `--confirm` followed by the exact table prefix. Use `--splits 1`, `2` or `3` (default) in both commands to set the maximum number of new boundaries. The command recomputes the plan, rechecks the live boundaries and skips ranges that already contain a split. An interrupted apply can leave a partial split. Inspect the tablets before doing further maintenance. Added splits persist and require no data reload. Check placement and compare representative queries after balancing, since several tablets can still share one server.

## Holding compactions during multi-part loads

Add `--hold-compactions` to `prepare` on Accumulo or HBase. After the last import, run `tripatha.loader/run.sh compact` with the same connection options and `--table-prefix`. It releases Tripatha's holds and requests a major compaction on each table. Use `--no-wait` for submission only. HBase reports table activity, so an idle result cannot confirm that a particular request finished.

Accumulo restores the previous ratio or inheritance if the held ratio is unchanged. HBase leaves tables disabled by an administrator alone and refuses to compact them. A hold from a version that did not record ownership needs manual review. Check the original settings before restoring those tables. RocksDB ignores holds.

## Explaining join plans

Use `--explain` to execute each selected query once per variant. It drains the result and writes
`*-plans.txt` under `--out` (default `tripatha.loader/target/bench`). Each section shows the final
row count, scan totals, planner decisions and the optimized RDF4J tree. This run uses the first
set of anchors for selective queries. Use a separate run without `--explain` for timings.

```bash
# Start with the generated 10M RocksDB benchmark store. Rebuild after changing code.
tripatha.loader/bench.sh --build --explain --suite estimates
tripatha.loader/bench.sh --explain --suite estimates --only member,member-country,employer,class-2 \
  --variant explicit: --variant inferred:query.infer=true
tripatha.loader/bench.sh --explain --only class-2,class-3,star-optional \
  --variant default: --variant merge35:query.join.mergeratio=35 --variant noPrefetch:query.join.entityprefetch=false
tripatha.loader/bench.sh --explain --only class-value,class-value-mid,class-value-wide \
  --variant default: --variant nohist:query.valueranges.histograms=false --variant uncounted:query.valueranges.count=0
```

`--suite estimates` adds independent SELECTs to a subset of the default suite. The default,
selective and all suites keep their usual queries. Compare estimates with the matching input.

| Joined query | Independent probes |
| --- | --- |
| `class-2`, `class-3` | `employer`, `country`, `people` |
| `star-in` | `incoming` |
| `star-optional` | `employer`, `employer-label`, `with-email`, `optional-email` |
| `member-country` | `member` for the inferred predicate, `employer` for the explicit subproperty |
| `class-value`, `class-value-mid`, `class-value-wide` | `observations`, `property`, `results` and the filtered `range-double`, `range-mid`, `range-wide` |

An estimate describes one pattern at planning time. The `rows` count includes all joins, filters
and duplicates. A range can admit extra cells that the SPARQL filter removes. Planning counts
cover the detailed scans before the optimized plan. The trace summary supplies full scan and
entry totals even when individual scans are omitted. Use `--only` on a large cluster because
the independent probes can return entire classes or predicates.

### Comparing prefetch strategies

The [O38 experiment](../docs/ARCH.md#2029-checking-a-required-pattern-before-prefetch-o38) uses the existing
merge selection first. When a star still needs lookups, `query.join.costbasedprefetch=true`
can check a required pattern before reading the rest of the attributes. Run the plans and
timings separately on the same store. The flag defaults to false.

```bash
queries=class-2,class-3,class-attrs,class-3-count,star-in,star-optional
tripatha.loader/bench.sh --build --explain --only "$queries" \
  --variant default: --variant cost:query.join.costbasedprefetch=true
tripatha.loader/bench.sh --only "$queries" --warmup 5 --runs 18 \
  --variant default: --variant cost:query.join.costbasedprefetch=true \
  --variant merge35:query.join.mergeratio=35 --variant noPrefetch:query.join.entityprefetch=false
```

In the plan report, `Check first` means the planner expects to save more than one batch of lookups.
`Prefetch together` means it considered the split and kept the chain intact. A group such as
`COUNT` can prepare joins lazily, so the join notes can include decisions made after the tree was printed.
Compare rows, ranges, cells and median latency. A lower range count can still mean more cells read.

## Automated join regression checks

`--regression` times each strategy, verifies the answers and saves the planner's decisions in
one run. Start with the generated 10M dataset on RocksDB. The normal local benchmark can load
or replace its own test tables. Use an existing store's connection options for a checked store
that should never be loaded by this command.

```bash
tripatha.loader/bench.sh --build --regression --warmup 4 --runs 12 --out runs

# Copy the directory printed after "Regression artifacts" above.
previous=runs/rocksdb-REPLACE-WITH-RUN-ID
tripatha.loader/bench.sh --regression --warmup 4 --runs 12 --out runs --baseline "$previous"
```

By default this compares the normal configuration with `query.join.costbasedprefetch=true`
on `class-2`, `class-3`, `class-attrs`, `class-3-count`, `star-in` and `star-optional`.
Use `--only` to select other queries or `--suite all` for all 29 default and eight selective
templates. Explicit `--variant` arguments replace the pair. The first is the reference.
Give at least two distinct names, or one if comparing with a saved baseline. Use `query.*`
settings in `--conf` and `--variant`. Store selection belongs in the connection options.

To repeat the [500M Accumulo trial](../PERFORMANCE-REVIEW.md#phase-842-distributed-accumulo-join-trial),
run from a machine that reaches the cluster. Use the actual prefix, size and index options of
the prepared store. `StoreCheck.forLoad` checks the dataset before any query runs. Start a
fresh JVM for each query and keep all four strategies in that JVM. The trial used a
1,280 MiB heap and a client limited to three CPUs.

```bash
(
  set -e
  tripatha.loader/bench.sh --build --help
  for query in class-2 class-3 class-attrs star-in; do
    BENCH_HEAP=1280m tripatha.loader/bench.sh --regression --out "runs/$query" \
      --accumulo-properties "$PWD/accumulo-client.properties" --table-prefix b500m_ \
      --triples 500M --entity-index --timeout 600 --warmup 1 --runs 4 --only "$query" \
      --variant default: --variant cost:query.join.costbasedprefetch=true \
      --variant noMerge:query.join.mergeratio=0 \
      --variant noMergeCost:query.join.mergeratio=0,query.join.costbasedprefetch=true
  done
)
```

In the packaged Kubernetes driver, use `bench` with `--accumulo-properties "$A"` and
`TRIPATHA_HEAP=1280m`. Reuse each query's own passing directory for a baseline comparison.
A zero merge ratio also disables slicing a single large list. Check `plans.txt` to see
whether a multi-list merge was eligible in the first place.

The order rotates by one position for each timed repetition. Choose a multiple of the
number of variants to give each the same number of first runs. Keep the store unchanged
throughout the measurement. Run a separate cold pass and warm pass if cache state matters.
Each fixed query also has **two untimed executions per variant**, one traced and one plain.
For varying anchors, the first timed input is traced and each timed input is replayed once.
Account for these extra executions when planning a large run.

| File in the new run directory | Contents |
| --- | --- |
| `report.md`, `results.csv` | Check outcome in Markdown, p50 and p90 latency, CPU, scans, ranges and cells in both formats |
| `strategies.csv` | Settings after applying backend defaults, including merge ratio, lookup threads and prefetch. The `scanner_threads` column records an explicit `query.numthreads` value or `backend` for the backend policy (adaptive on Accumulo statement lookups). |
| `samples.csv` | Wall time, CPU, row count and execution position of every timed sample |
| `plans.txt` | Estimates, strategy decisions, optimized trees and storage counts for the first timed input |
| `checks.csv`, `*.rq` | Replayed query texts, input and answer digests, row counts, trace digests and pass/fail status |
| `dataset.txt`, `PASS` | Generator fingerprint and a completion marker written only after all checks pass |

The signature covers projected names in order and the full multiset of RDF bindings,
including unbound columns, datatypes and duplicates. It sums SHA-256 row hashes modulo
2²⁵⁶, then hashes that sum with the column names and row count. The verifier retains no
result rows. Hashing and tracing run outside the timed samples. Review differences for
unordered `LIMIT` queries carefully, since a different plan can legally return a different
subset. This comparison targets the benchmark's generated data with stable term identifiers.

Use the entire passing directory as `--baseline` for another regression run. It must match
the dataset fingerprint, query texts, input indices and variant names being compared.
The ordinary timing mode still accepts a CSV baseline. Median latency changes are reported
without a threshold by default. To enforce a team-defined limit, add e.g.
`--max-slowdown-pct 15` to the regression baseline command. A p50 increase above that
percentage for any query and variant fails the run. Compare timings under similar load
and cache conditions.

An answer mismatch, a changed timed row count, or a breached timing limit returns a
nonzero exit code and leaves the completed comparison available for diagnosis. A timeout
or interrupted run may leave partial files. Only a directory with `PASS` can serve as a baseline.

### Separating lookup parallelism from merge selection

The [Phase 8.4.3 trial](../PERFORMANCE-REVIEW.md#phase-843-lookup-parallelism-and-merge-selection)
compares strategies on the same prepared 500M Accumulo store. Run the Bash example once
per client configuration. Each query gets a fresh JVM and one timed round per strategy,
so each strategy runs first once. The complete trial has 104 timed executions, plus 20
warm-ups and 40 untimed replays.

- `keys128` and `keys64` lower the number of lookup keys per thread from 256. The join
  window still holds up to 1,000 input rows. `threads4` changes the thread cap alone.
- `noAhead` turns off fetching the next window while consuming the current one. Entity
  prefetch within a window stays enabled.
- `merge46` admits a second list for these class queries at this scale. Check the
  `Merge 2 lists` decision in `plans.txt` before using this comparison on another store.
- Compare `cost64` with `cost` for the effect of chunk size after the required check,
  and with `keys64` for the effect of enabling the check at the smaller chunk size.

```bash
(
  set -e
  tripatha.loader/bench.sh --build --help
  for query in class-2 class-3 class-attrs star-in; do
    case "$query" in
      class-2) strategies=(default: keys128:query.join.lookupthreadkeys=128
        keys64:query.join.lookupthreadkeys=64 merge46:query.join.mergeratio=46) ;;
      class-3|class-attrs) strategies=(default: keys64:query.join.lookupthreadkeys=64
        noAhead:query.join.prefetchahead=false merge46:query.join.mergeratio=46
        cost:query.join.costbasedprefetch=true
        cost64:query.join.costbasedprefetch=true,query.join.lookupthreadkeys=64) ;;
      star-in) strategies=(default: keys64:query.join.lookupthreadkeys=64
        threads4:query.join.lookupthreads=4 noAhead:query.join.prefetchahead=false) ;;
    esac
    args=()
    for strategy in "${strategies[@]}"; do args+=(--variant "$strategy"); done
    BENCH_HEAP=1280m tripatha.loader/bench.sh --regression --out "runs/$query" \
      --accumulo-properties "$PWD/accumulo-client.properties" --table-prefix b500m_ \
      --triples 500M --entity-index --timeout 600 --warmup 1 --only "$query" \
      --runs "${#strategies[@]}" "${args[@]}"
  done
)
```

The previous four-strategy baseline does not contain all these variant names. Compare
its query hashes and result signatures with `checks.csv` first. Once this trial passes,
use each new query directory as `--baseline` for a repeat of the same strategies.

### Verifying server-side intersection

The [Phase 8.4.4 comparison](../PERFORMANCE-REVIEW.md#phase-844-server-side-intersection)
uses the same 500M dataset after [installing the Accumulo iterators](../tripatha.accumulo.iterators/README.md).
Start a fresh client so it checks the tablet servers again. Compare the default
(`server`) with server intersection disabled at the normal merge ratio of 35
(`client`) and at 46 (`client46`). All three strategies keep range counting enabled.
The single-list control `star-in` only needs the first two strategies.

```bash
(
  set -e
  tripatha.loader/bench.sh --build --help
  for query in class-2 class-3 class-attrs class-3-count star-in; do
    runs=6
    args=(--variant server: --variant client:query.entityindex.servers=false)
    if [[ "$query" == star-in ]]; then
      runs=4
    else
      args+=(--variant client46:query.entityindex.servers=false,query.join.mergeratio=46)
      if [[ "$query" == class-3-count ]]; then runs=3; fi
    fi
    BENCH_HEAP=1280m tripatha.loader/bench.sh --regression --out "runs/$query" \
      --accumulo-properties "$PWD/accumulo-client.properties" --table-prefix b500m_ \
      --triples 500M --entity-index --timeout 600 --warmup 1 --only "$query" \
      --runs "$runs" "${args[@]}"
  done
)
```

In `plans.txt`, check the number of merged lists and look for `entity intersection ignores ratio`.
On `star-in` the planner reports this rule but skips the merge because only one list qualifies.
The `server_intersection` column records the request, even if the store falls back to the client.
Compare signatures in `checks.csv` and entries in `results.csv`. For `class-3-count`, check
the aggregate against the number of `class-3` results. A single result row alone cannot
verify the count.

## Measuring on a cluster

The cluster measurements behind [ARCH.md section 20](../docs/ARCH.md#20-speed-and-scale-the-optimizations) (bytes on disk, the load's rates, one client's scan rates, the query suite, maintenance) run the same tools against a store loaded on the cluster. Run `bench.sh` with the loader's connection options and it reads that store instead of a test cluster: it checks that the store holds the benchmark's dataset, and never loads or deletes anything. It needs this repository, JDK 25 and Maven on a machine that reaches the cluster's ZooKeeper and tablet servers, the same access the loader needs.

The benchmark's dataset is the loader's generator with `--text-index --geo-index`, plus `--entity-index` if you want to measure stars in the servers (O23). Load it with exactly those options, the size and a prefix of your own. At 500M triples on Accumulo, with the Spark build ([tripatha.spark/README.md](../tripatha.spark/README.md)):

```bash
P=accumulo-client.properties          # the loader's connection file; the password can come from TRIPATHA_ACCUMULO_PASSWORD
DS="--table-prefix b500m_ --triples 500M --text-index --geo-index --entity-index"   # the loader's and the Spark job's
B="--accumulo-properties $P --table-prefix b500m_ --triples 500M --entity-index"     # bench.sh's (it adds both indexes itself)

# 0. The cluster check, then the load (the bulk build's rate: the job prints its write and import times)
spark-submit ... tripatha.spark-1.0.0-SNAPSHOT-job.jar smoke --table-prefix b500m_ --accumulo-properties ... --work-dir s3a://...
tripatha.loader/run.sh prepare --accumulo-properties $P $DS
spark-submit ... tripatha.spark-1.0.0-SNAPSHOT-job.jar generate --accumulo-properties ... $DS --work-dir s3a://...

# 1. Bytes on disk per table: once Accumulo's monitor shows no compactions running or queued
tripatha.loader/bench.sh $B --load-only

# 2. One client's scan rates: run it first right after the tablet servers restart (a cold cache), then again (warm)
tripatha.loader/bench.sh $B --scan-rates

# 3. The query suite: latencies, CPU, and the scans and cells of each query from the trace. A short first pass:
tripatha.loader/bench.sh $B --warmup 1 --runs 3 --timeout 600
#    then settings as variants of one run, on the queries whose lookups they decide. `default:` is the store's defaults
#    (on Accumulo 16 lookup threads and fetching ahead since O16's cluster figures, ARCH.md 20.2.4)
tripatha.loader/bench.sh $B --warmup 1 --runs 3 --timeout 600 --only star-in,star-optional,chain,star-unused,chain-unused \
  --variant default: --variant old:query.join.lookupthreads=1,query.join.prefetchahead=false \
  --variant noahead:query.join.prefetchahead=false --variant subjects:query.join.subjectranges=true

# 4. The selective suite (ARCH.md 20.8): queries whose answers don't grow with the store, from 100 anchors each among
#    the first 10M entities. Cold (each run its own anchors), warm (the same on every run), and 1 anchor for one entity's
#    latency. Keep --warmup, --runs and --anchors the same at both sizes: they draw the anchors, so the two sizes answer the
#    same queries. A cold figure is cold only on a command's first pass after the tablet servers restart: a second pass
#    rereads its anchors.
tripatha.loader/bench.sh $B --suite selective --warmup 2 --runs 30 --timeout 600
tripatha.loader/bench.sh $B --suite selective --warmup 2 --runs 30 --timeout 600 --same-anchors
tripatha.loader/bench.sh $B --suite selective --warmup 2 --runs 30 --timeout 600 --anchors 1
```

- **Then 1B,** the cluster's ceiling: the same steps with `--triples 1B` under another prefix. Two sizes give each cost's growth with the store, from which the study extrapolates to 1T: there is no larger run. The default suite's answers grow with the store (its constants are popular entities, classes and value ranges); the selective suite's don't, so its times compare directly: compare the two reports' Rows first (exact for `sel-email`, `sel-star` and `sel-class`; within a few rows for `sel-lookup` and `sel-unused`, which count links, since the smaller store drops a link that meets a target twice; about the same past a link), then the times, and the Cells (about the same reads, or a plan changed).
- **1T's shapes at 500M:** a load with 1T's tablets per statement table and entity shards. It reproduces 1T's fan-out over tablets and shards per query, though not its data per tablet:
  ```bash
  DS="--table-prefix s500m_ --triples 500M --text-index --geo-index --entity-index --entity-shards 5000"
  tripatha.loader/run.sh prepare --accumulo-properties $P $DS --splits 2100
  spark-submit ... generate --accumulo-properties ... $DS --work-dir s3a://...
  tripatha.loader/bench.sh --accumulo-properties $P --table-prefix s500m_ --triples 500M --entity-index --entity-shards 5000 --scan-rates
  tripatha.loader/bench.sh --accumulo-properties $P --table-prefix s500m_ --triples 500M --entity-index --entity-shards 5000 \
    --warmup 1 --runs 3 --timeout 600
  ```
  Two 500M stores, or one at 1B, fill the cluster: drop one (`run.sh drop`) before loading the next.
- **What to send back:** the Markdown reports in `tripatha.loader/target/bench` (`--out` names another directory), the Spark job's output, and the cluster's shape: tablet servers, their cores, memory and disks, and where Accumulo stores its files.
- **The suite's results grow with the store:** `star-in` returns 1,208 rows at 1M triples, 2,897 at 3M and 7,281 at 10M, about 1 s on the Accumulo test cluster. At 500M expect results around 50 times larger. So the first pass runs each query 4 times, with 10 minutes each at most, and a report shows a timeout as a failed run. The default settings (`--warmup 3 --runs 10`, 2 minutes) are for the 10M store.
- **Cold and warm:** the scan rates draw new entities for every measurement, but the servers' block caches and the S3 store keep what earlier runs read. The first run after the tablet servers restart is the cold one.
- **The write path** (the load's other rate): `run.sh load` of a slice into a prefix of its own, say `--triples 10M --threads 16`, gives triples per second through Accumulo's write path. Run it on one, then several machines with `--part K --parts N`, and watch the compaction backlog.
- **Maintenance,** at this size: through the endpoint, `DROP GRAPH` of a small and of a large graph and `stats:approxSize`; with the loader, `rebuild` of an index under a prefix of its own.
- **HBase and RocksDB** work the same way: `--hbase-properties FILE` or `--rocksdb-path DIR` instead of `--accumulo-properties`.

## W3C RDF & SPARQL compliance

`tripatha.loader/compliance.sh` runs the official W3C [`w3c/rdf-tests`](https://github.com/w3c/rdf-tests) suites against Tripatha on RocksDB:

- **RDF 1.1 & RDF 1.2** (`W3cRdfComplianceRunner`): parses every syntax, eval, and c14n manifest with strict Rio settings, round-trips through Tripatha Sail + RocksDB, and fails if any Rio-passing test diverges (`--fail-on-store-delta`).
- **SPARQL 1.0, 1.1 & 1.2** (`W3cManifestRunner`): runs every query, update, and syntax manifest against both Tripatha and RDF4J's `MemoryStore`, failing if any test passes on `MemoryStore` but fails on Tripatha (`--compare-memory --fail-on-delta`), across three store modes:
  1. **default** (`tx.enabled=false`, `entityIndex=false`),
  2. **active-tx** (`--tx`, `tx.enabled=true` with queries running against uncommitted staged writes),
  3. **entity-index** (`--entity-index`).

```bash
# Run all four checks (clones w3c/rdf-tests at the pinned commit into /tmp/w3c-rdf-tests if absent)
tripatha.loader/compliance.sh --build

# Run a single suite or manifest prefix with detailed failure/win output
tripatha.loader/compliance.sh --suite sparql-default --only sparql10-eval/open-world --verbose
tripatha.loader/compliance.sh --suite rdf
```

To run the in-repo compliance and differential-parity integration tests across RocksDB, Accumulo, or HBase:

```bash
mvn -pl tripatha.sail -am verify \
  -Dtripatha.test.backend=rocksdb \
  -Dit.test=W3cSparqlComplianceIT,MemoryStoreParityIT,RdfTermRoundTripIT \
  -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false
```
