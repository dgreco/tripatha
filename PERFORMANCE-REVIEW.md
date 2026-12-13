# Tripatha performance review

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

The full RocksDB sweep passed 90 input and strategy checks across 37 templates, including two sets of anchors per selective query. Accumulo and HBase mini-clusters each passed eight checks on 100k triples. Deliberately changing inference, altering a saved answer digest at the same row count and lowering a saved time below the allowed budget each produced a failing report. These local runs leave the distributed 500M trial and any change to planner defaults open.

## Phase 8.3 cost-based prefetch

**13 December 2026 · Phase 8.2 working tree · Java 25 · 10M generated triples on RocksDB**

The [new prefetch policy](ARCH.md#2029-checking-a-required-pattern-before-prefetch-o38) is opt-in. The existing merge rule gets the first choice. If a star still needs separate lookups, the planner can check one required condition before fetching the remaining attributes. The [benchmark commands](tripatha.loader/README.md#comparing-prefetch-strategies) compare the four strategies on the same store.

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

The [automated regression checks](ARCH.md#19-test-infrastructure) use smaller fixtures on each backend. They verify query results and storage work independently of machine speed. For a trace to count as complete, every scan must have a matching end event and no scan may still be open when the query finishes.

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

Keep page sorting (O30). This run exercised the current sorter. The comparative evidence is the earlier 10M experiment in [ARCH §20.6.8](ARCH.md#2068-the-spark-builds-sort-keys-as-bytes-sorted-in-sparks-memory-pages-o30), where reduce-stage GC fell from 72–166 s to 5–9 s. The local run cannot establish distributed throughput or spill performance.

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

No distributed 100M, 500M or 1B run was made. No dedicated cluster was supplied and the machine had about 35 GiB free. For capacity planning only, the earlier compacted 500M cluster result in [ARCH §20.1](ARCH.md#201-words-measurements-and-where-tripatha-stands) gives 145.8 bytes per triple with all three indexes. At that density, one copy of a trillion triples would take about 146 TB before replication, compaction headroom and temporary files. It gives no latency or throughput guarantee.

Recommended follow-up experiments, in order of priority, are below. Phase 5 made no code or default changes.

1. Repeat the one-thread and four-thread comparison with longer traffic runs, varied inputs, real response sizes and a separate load generator. Compare p95 and p99 at the same offered rate before proposing a different setting for busy endpoints.
2. Test a smaller first lookup window for low limits. Include filters, duplicate bindings and OPTIONAL joins so a smaller window cannot truncate valid answers. Check full-result throughput as well as time to first row.
3. Investigate when a narrow value range can avoid histogram reads without an extra round trip. Retain the wide and medium cases and repeat on both distributed backends.
4. On dedicated clusters, measure 100M, 500M and 1B with the same seeds and common anchors. Track cold and warm reads, per-server CPU, bytes transferred, Spark spill and GC, compaction debt and disk headroom. Recheck correctness at each size before extrapolating.
