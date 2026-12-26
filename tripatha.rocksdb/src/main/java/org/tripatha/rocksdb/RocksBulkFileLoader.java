/*
 * Copyright 2026 David Greco
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.tripatha.rocksdb;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.zip.GZIPInputStream;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.rocksdb.EnvOptions;
import org.rocksdb.IngestExternalFileOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDBException;
import org.rocksdb.SstFileWriter;
import org.tripatha.api.RdfCloudTripleStoreConstants;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.layout.TableLayoutStrategy;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.resolver.RyaContext;
import org.tripatha.api.resolver.RyaTypeResolver;
import org.tripatha.api.resolver.RyaTypeResolverException;
import org.tripatha.api.resolver.impl.RyaIRIResolver;
import org.tripatha.api.resolver.impl.RyaTypeResolverImpl;
import org.tripatha.store.DatatypeMarkers;
import org.tripatha.store.EvalStatsMutations;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.ValueHistograms;
import org.tripatha.store.bulk.FastNTriplesParser;
import org.tripatha.store.index.EntityIndex;
import org.tripatha.store.visibility.VisibilityExpression;

import com.google.common.hash.Hashing;

/**
 * High-throughput parallel SST bulk loader for single-instance RocksDB stores (O56).
 *
 * <p>Instead of streaming individual {@code WriteBatch} mutations through RocksDB's WAL, memtable,
 * and multi-level background compaction, this loader:
 * <ol>
 *   <li>Samples the first 2 MB of the input stream to estimate quantile range-partition splits
 *       across {@value #DEFAULT_BUCKETS} buckets per table (with subject-aligned {@code spo}
 *       splits so no subject ever crosses a bucket boundary, and precomputed common-prefix skip
 *       for fast binary search).</li>
 *   <li>Parses N-Triples / N-Quads (plain or {@code .gz}) in parallel across worker threads using
 *       {@link FastNTriplesParser#parseChunkRaw}, encoding {@link RocksCodec} keys directly into
 *       reusable scratch buffers (zero intermediate row or escape arrays on the fast path) and
 *       accumulating only {@code p}/{@code o}/{@code po} counters in thread-local
 *       {@link EvalStatsMutations.CounterBatch}es.</li>
 *   <li>Adaptively re-splits any heavily skewed bucket above {@value #SKEW_SPLIT_THRESHOLD_BYTES}
 *       bytes in parallel so all cores stay balanced with zero external merge spills.</li>
 *   <li>Pipelines sorting, LZ4 SST generation (using pooled reusable arenas + off-heap
 *       {@link ByteBuffer}s to avoid humongous GC allocations), zero-allocation {@code spo}-derived
 *       {@code s}/{@code sp}/{@code so} counter emission, and overlapped {@code ingestExternalFile}
 *       calls on one shared thread pool without inter-table barriers.</li>
 * </ol>
 */
public final class RocksBulkFileLoader {
    private static final int SAMPLE_CHUNK_BYTES = 2 << 20;
    private static final int SAMPLE_MAX_STATEMENTS = 20_000;
    private static final int STREAM_CHUNK_BYTES = 4 << 20;
    private static final int DEFAULT_BUCKETS = 64;
    private static final int MAX_AUTO_BUCKETS = 512;
    private static final int WORKER_BUCKET_BUF_BYTES = 32 << 10;
    private static final int COUNTER_FLUSH_THRESHOLD = 400_000;
    private static final long SKEW_SPLIT_THRESHOLD_BYTES = 128L << 20;
    private static final long SKEW_TARGET_SUBBUCKET_BYTES = 96L << 20;
    private static final long MAX_IN_MEMORY_BUCKET_BYTES = 192L << 20;

    private static final VarHandle INT_BE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG_BE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private static final byte[] EMPTY = new byte[0];
    private static final byte[] END_CHUNK = new byte[0];
    private static final byte SEP_ZERO = 0;
    private static final byte SEP_ONE = 1;
    private static final byte ESC_FF = (byte) 0xFF;
    private static final byte[] TYPE_MARKER_IRI = { 1, (byte) RyaIRIResolver.URI_MARKER };
    private static final byte[] TYPE_MARKER_STR = { 1, (byte) RyaTypeResolverImpl.PLAIN_LITERAL_MARKER };
    private static final String IRI_DT_STR = XMLSchema.ANYURI.stringValue();
    private static final String STR_DT_STR = XMLSchema.STRING.stringValue();
    private static final byte[] GRAPH_CF = EvalStatsMutations.GRAPH_CF.getBytes(StandardCharsets.UTF_8);
    private static final byte[] DATATYPE_CF = DatatypeMarkers.FAMILY.getBytes(StandardCharsets.UTF_8);
    private static final byte[] HISTOGRAM_CF = ValueHistograms.FAMILY.getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF_S = RdfCloudTripleStoreConstants.SUBJECT_CF.getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF_SP = RdfCloudTripleStoreConstants.SUBJECTPRED_CF.getBytes(StandardCharsets.UTF_8);
    private static final byte[] CF_SO = RdfCloudTripleStoreConstants.SUBJECTOBJECT_CF.getBytes(StandardCharsets.UTF_8);
    /** Encoded {@code rdf:type 00 FF} row prefix in {@code RocksCodec.key}; never omitted so {@code GraphSizes} stays exact. */
    private static final byte[] RDF_TYPE_ROW_PREFIX = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type\u0000\u00ff"
            .getBytes(StandardCharsets.ISO_8859_1);

    private RocksBulkFileLoader() {
    }

    /** Summary of a completed bulk load. */
    public record LoadStats(long statements, double parseAndPartitionSeconds, double sortAndSstSeconds,
            double ingestSeconds, double totalSeconds) {
        public double statementsPerSecond() {
            return totalSeconds > 0.0 ? statements / totalSeconds : 0.0;
        }
    }

    /**
     * Scales range-partition buckets from input file size so 10M-triple loads keep 64 buckets
     * while 100M–500M+ loads spread across 256–512 buckets and avoid unnecessary skew-splits.
     */
    static int chooseBuckets(final Path file) throws IOException {
        final long fileBytes = Files.size(file);
        final boolean gzipped = file.getFileName() != null && file.getFileName().toString().endsWith(".gz");
        return chooseBucketsForBytes(fileBytes, gzipped);
    }

    static int chooseBucketsForBytes(final long fileBytes, final boolean gzipped) {
        // RDF N-Triples / N-Quads gzip typically compresses 10x–15x; use 12x to avoid undersizing buckets.
        final long estimatedBytes = gzipped && fileBytes <= Long.MAX_VALUE / 12L ? fileBytes * 12L : fileBytes;
        if (estimatedBytes <= 2L << 30) {
            return DEFAULT_BUCKETS;
        }
        if (estimatedBytes <= 8L << 30) {
            return 128;
        }
        if (estimatedBytes <= 24L << 30) {
            return 256;
        }
        return MAX_AUTO_BUCKETS;
    }

    /**
     * Bulk-loads an N-Triples or N-Quads file (plain or {@code .gz}) into {@code store}.
     */
    public static LoadStats load(final RocksStore store, final StoreRdfConfiguration conf, final Path file,
            final RyaIRI defaultGraph, final boolean forceGraph, final String visibility, final int threads,
            final Function<String, RyaStatement> fallback) throws Exception {
        return load(store, conf, file, defaultGraph, forceGraph, visibility, threads, null, 0, fallback);
    }

    /**
     * Bulk-loads an N-Triples or N-Quads file (plain or {@code .gz}) into {@code store} with
     * optional scratch directory and range-partition bucket count.
     *
     * @param tempDirParent optional directory under which temporary bucket/SST scratch files are
     *        created ({@code null} creates them inside {@code store.directory()})
     * @param requestedBuckets number of range-partition buckets per table ({@code <= 0} auto-scales
     *        from {@code 64} up to {@value #MAX_AUTO_BUCKETS} based on estimated uncompressed size)
     */
    public static LoadStats load(final RocksStore store, final StoreRdfConfiguration conf, final Path file,
            final RyaIRI defaultGraph, final boolean forceGraph, final String visibility, final int threads,
            final Path tempDirParent, final int requestedBuckets,
            final Function<String, RyaStatement> fallback) throws Exception {
        final int buckets = requestedBuckets > 0 ? requestedBuckets : chooseBuckets(file);
        try (InputStream raw = new BufferedInputStream(Files.newInputStream(file), 1 << 20);
                InputStream in = file.getFileName().toString().endsWith(".gz")
                        ? new GZIPInputStream(raw, 1 << 18) : raw) {
            return loadStream(store, conf, in, 0L, defaultGraph, forceGraph, visibility, threads,
                    tempDirParent, buckets, fallback);
        }
    }

    /**
     * Bulk-loads an uncompressed N-Triples or N-Quads stream into {@code store}.
     */
    public static LoadStats loadStream(final RocksStore store, final StoreRdfConfiguration conf,
            final InputStream in, final long estimatedBytes, final RyaIRI defaultGraph, final boolean forceGraph,
            final String visibility, final int threads, final Path tempDirParent, final int requestedBuckets,
            final Function<String, RyaStatement> fallback) throws Exception {
        if (conf.isTextIndex() || conf.isGeoIndex()) {
            throw new UnsupportedOperationException(
                    "RocksBulkFileLoader currently supports spo, po, osp, entity, eval, and graphs; "
                            + "disable text/geo indexes or rebuild them after loading");
        }
        final long tStart = System.nanoTime();
        final byte[] visBytes = visibility == null || visibility.isEmpty()
                ? EMPTY : visibility.getBytes(StandardCharsets.UTF_8);
        if (visBytes.length > 0) {
            VisibilityExpression.parse(visBytes);
        }
        final byte[] defaultGraphBytes = defaultGraph == null
                ? EMPTY : defaultGraph.getData().getBytes(StandardCharsets.UTF_8);
        final int workers = threads > 0 ? threads : Math.max(2, Math.min(12, Runtime.getRuntime().availableProcessors()));
        final int buckets = requestedBuckets > 0 ? requestedBuckets : chooseBucketsForBytes(Math.max(0L, estimatedBytes), false);
        final long commitTs = System.currentTimeMillis();

        // Ensure all tables + metadata + READY index definitions exist before ingesting SSTs.
        final RyaStoreDAO initDao = new RyaStoreDAO(store, new StoreRdfConfiguration(conf));
        initDao.init();
        initDao.destroy();
        final TableLayoutStrategy tables = conf.getTableLayoutStrategy();
        final RocksDatabase database = store.database();
        final boolean storeWasEmpty = database.diskUsage(tables.getEval()) == 0L
                && !hasAnyKey(database, tables.getEval());

        final boolean entityOn = conf.isEntityIndex();
        final boolean statsOn = conf.isMaintainStats();
        final int entityShards = entityOn ? conf.getEntityIndexShards() : 0;
        final EntityIndex entityIndex = entityOn ? new EntityIndex(entityShards) : null;
        final byte[][] shardRows = entityOn ? entityIndex.shardRows().toArray(new byte[0][]) : null;
        final boolean skipSubjectOnes = storeWasEmpty && statsOn;

        final Path tempRoot = tempDirParent != null ? tempDirParent : store.directory();
        Files.createDirectories(tempRoot);
        final Path tempDir = Files.createTempDirectory(tempRoot, ".bulk-load-");
        try {
            // ---- Step 1: Read first 2 MB chunk & sample split keys ----
            final long totalStatements;

            {
                final byte[] firstChunk = readSingleChunk(in, SAMPLE_CHUNK_BYTES);
                if (firstChunk == null || firstChunk.length == 0) {
                    return new LoadStats(0L, 0.0, 0.0, 0.0, (System.nanoTime() - tStart) / 1e9);
                }

                final SampleSplits splits = computeSplits(firstChunk, defaultGraph, defaultGraphBytes, forceGraph,
                        visBytes, buckets, statsOn, fallback);
                final SplitIndex spoSplits = new SplitIndex(splits.spo);
                final SplitIndex poSplits = new SplitIndex(splits.po);
                final SplitIndex ospSplits = new SplitIndex(splits.osp);
                final SplitIndex evalSplits = new SplitIndex(splits.eval);

                // ---- Step 2: Parallel parse + direct RocksCodec encode + bucket partition ----
                final BucketFiles spoBuckets = new BucketFiles(tempDir, "spo", buckets);
                final BucketFiles poBuckets = new BucketFiles(tempDir, "po", buckets);
                final BucketFiles ospBuckets = new BucketFiles(tempDir, "osp", buckets);
                final BucketFiles entityBuckets = entityOn ? new BucketFiles(tempDir, "entity", entityShards) : null;
                final BucketFiles evalBuckets = new BucketFiles(tempDir, "eval", statsOn ? buckets : 1);

                final Set<String> allGraphs = ConcurrentHashMap.newKeySet();
                final Set<DatatypeKey> allDatatypes = ConcurrentHashMap.newKeySet();
                final ConcurrentHashMap<HistogramKey, AtomicLong> allHistograms = new ConcurrentHashMap<>();
                final AtomicLong stmtCount = new AtomicLong();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final BlockingQueue<byte[]> queue = new ArrayBlockingQueue<>(workers * 3);

                final List<Thread> workerThreads = new ArrayList<>(workers);
                for (int w = 0; w < workers; w++) {
                    final Thread t = new Thread(() -> runPartitionWorker(queue, failure, defaultGraph,
                            defaultGraphBytes, forceGraph, visBytes, fallback,
                            spoSplits, poSplits, ospSplits, evalSplits,
                            spoBuckets, poBuckets, ospBuckets, entityBuckets, evalBuckets,
                            entityOn, entityShards, shardRows, statsOn,
                            allGraphs, allDatatypes, allHistograms, stmtCount), "bulk-parse-" + w);
                    t.start();
                    workerThreads.add(t);
                }

                try {
                    enqueue(queue, firstChunk, failure);
                    FastNTriplesParser.readLineChunks(in, STREAM_CHUNK_BYTES, chunk -> enqueue(queue, chunk, failure));
                } finally {
                    for (int w = 0; w < workers; w++) {
                        queue.put(END_CHUNK);
                    }
                    for (final Thread t : workerThreads) {
                        t.join();
                    }
                }
                if (failure.get() != null) {
                    throw new RyaDAOException("Bulk parse/partition failed", failure.get());
                }

                writeEvalMetadata(evalBuckets, evalSplits, allDatatypes, allHistograms, visBytes);
                spoBuckets.closeAll();
                poBuckets.closeAll();
                ospBuckets.closeAll();
                if (entityBuckets != null) {
                    entityBuckets.closeAll();
                }
                totalStatements = stmtCount.get();
                final long tAfterParse = System.nanoTime();

                // ---- Step 3 + 4: Pipelined skew-split + pooled-arena sort + overlapped SST ingestion ----
                final Path sstDir = tempDir.resolve("sst");
                Files.createDirectories(sstDir);
                final byte[] emptyCellVal = RocksCodec.value(commitTs, EMPTY);

                final long maxHeap = Runtime.getRuntime().maxMemory();
                final int concurrentSorts = Math.max(2,
                        Math.min(workers, (int) Math.max(2, (maxHeap / 2) / (256L << 20))));
                final ArrayBlockingQueue<SortScratch> scratchPool = new ArrayBlockingQueue<>(concurrentSorts);
                for (int i = 0; i < concurrentSorts; i++) {
                    scratchPool.add(new SortScratch(emptyCellVal));
                }

                final ConcurrentHashMap<Path, Long> uncompressedSizes = new ConcurrentHashMap<>();
                spoBuckets.recordSizes(uncompressedSizes);
                poBuckets.recordSizes(uncompressedSizes);
                ospBuckets.recordSizes(uncompressedSizes);
                if (entityBuckets != null) {
                    entityBuckets.recordSizes(uncompressedSizes);
                }

                final AtomicLong ingestNanos = new AtomicLong();
                try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
                    // Skew-split oversized spo/po/osp/entity buckets in parallel passes (up to 64 ways/pass)
                    // until every bucket fits in memory (<= MAX_IN_MEMORY_BUCKET_BYTES).
                    final List<Path> spoBins = parallelSkewSplit(pool, spoBuckets.paths, tempDir, "spo", false, true,
                            SKEW_SPLIT_THRESHOLD_BYTES, uncompressedSizes);
                    final List<Path> poBins = parallelSkewSplit(pool, poBuckets.paths, tempDir, "po", false, false,
                            SKEW_SPLIT_THRESHOLD_BYTES, uncompressedSizes);
                    final List<Path> ospBins = parallelSkewSplit(pool, ospBuckets.paths, tempDir, "osp", false, false,
                            SKEW_SPLIT_THRESHOLD_BYTES, uncompressedSizes);
                    final List<Path> entityBins = entityOn
                            ? parallelSkewSplit(pool, entityBuckets.paths, tempDir, "entity", false, false,
                                    MAX_IN_MEMORY_BUCKET_BYTES, uncompressedSizes)
                            : new ArrayList<>();

                    // Sort largest buckets first within each table so no single big bucket creates a tail straggler.
                    sortLargestFirst(spoBins, uncompressedSizes);
                    sortLargestFirst(poBins, uncompressedSizes);
                    sortLargestFirst(ospBins, uncompressedSizes);
                    sortLargestFirst(entityBins, uncompressedSizes);

                    final List<CompletableFuture<Void>> allDone = Collections.synchronizedList(new ArrayList<>());
                    final CompletableFuture<Void> evalDone = new CompletableFuture<>();
                    allDone.add(evalDone);

                    // Submit spo FIRST (with callback to close/sort/ingest eval AND ingest spo as soon as spo finishes).
                    final List<Path> spoSsts = Collections.synchronizedList(new ArrayList<>());
                    final AtomicInteger spoRemaining = new AtomicInteger(spoBins.size());
                    final Runnable onSpoAllDone = () -> {
                        // Trigger spo ingestion immediately while eval sorts!
                        allDone.add(CompletableFuture.runAsync(
                                () -> timedIngest(database, tables.getSpo(), spoSsts, ingestNanos), pool));
                        // Close evalBuckets, skew-split any huge eval bucket, and enqueue eval sort+ingest on SAME pool.
                        try {
                            evalBuckets.closeAll();
                            evalBuckets.recordSizes(uncompressedSizes);
                            final List<Path> evalBins = Collections.synchronizedList(new ArrayList<>());
                            final List<Callable<Void>> evalSplitsTasks = new ArrayList<>();
                            collectSkewSplitTasks(evalSplitsTasks, evalBuckets.paths, evalBins, tempDir, "eval", true,
                                    false, SKEW_SPLIT_THRESHOLD_BYTES, uncompressedSizes);
                            final Runnable submitEvalSort = () -> {
                                try {
                                    sortLargestFirst(evalBins, uncompressedSizes);
                                    if (evalBins.isEmpty()) {
                                        evalDone.complete(null);
                                        return;
                                    }
                                    final List<Path> evalSsts = Collections.synchronizedList(new ArrayList<>());
                                    final AtomicInteger evalRem = new AtomicInteger(evalBins.size());
                                    for (int i = 0; i < evalBins.size(); i++) {
                                        final int idx = i;
                                        final Path bin = evalBins.get(i);
                                        final Path sst = sstDir.resolve("eval-" + idx + ".sst");
                                        pool.execute(() -> {
                                            try {
                                                if (sortBucket(database, bin, sst, tempDir, "eval-" + idx, true,
                                                        skipSubjectOnes, emptyCellVal, scratchPool, uncompressedSizes)) {
                                                    evalSsts.add(sst);
                                                }
                                                if (evalRem.decrementAndGet() == 0) {
                                                    timedIngest(database, tables.getEval(), evalSsts, ingestNanos);
                                                    evalDone.complete(null);
                                                }
                                            } catch (final Throwable t) {
                                                evalDone.completeExceptionally(t);
                                            }
                                        });
                                    }
                                } catch (final Throwable t) {
                                    evalDone.completeExceptionally(t);
                                }
                            };
                            if (evalSplitsTasks.isEmpty()) {
                                submitEvalSort.run();
                            } else {
                                final List<CompletableFuture<Void>> sf = new ArrayList<>(evalSplitsTasks.size());
                                for (final Callable<Void> c : evalSplitsTasks) {
                                    sf.add(CompletableFuture.runAsync(() -> runUnchecked(c), pool));
                                }
                                CompletableFuture.allOf(sf.toArray(CompletableFuture[]::new))
                                        .whenCompleteAsync((ok, err) -> {
                                            if (err != null) {
                                                evalDone.completeExceptionally(err);
                                            } else {
                                                submitEvalSort.run();
                                            }
                                        }, pool);
                            }
                        } catch (final Throwable t) {
                            evalDone.completeExceptionally(t);
                        }
                    };

                    if (spoBins.isEmpty()) {
                        pool.execute(onSpoAllDone);
                    } else {
                        for (int i = 0; i < spoBins.size(); i++) {
                            final int idx = i;
                            final Path bin = spoBins.get(i);
                            final Path sst = sstDir.resolve("spo-" + idx + ".sst");
                            allDone.add(CompletableFuture.runAsync(() -> {
                                try {
                                    final SortScratch sc = scratchPool.take();
                                    try {
                                        if (sortSpoAndEmitSubjectCounters(database, bin, sst, tempDir, "spo-" + idx,
                                                emptyCellVal, statsOn, skipSubjectOnes, visBytes,
                                                evalBuckets, evalSplits, sc, uncompressedSizes)) {
                                            spoSsts.add(sst);
                                        }
                                    } finally {
                                        scratchPool.put(sc);
                                        Files.deleteIfExists(bin);
                                        uncompressedSizes.remove(bin);
                                    }
                                } catch (final Exception e) {
                                    evalDone.completeExceptionally(e);
                                    throw new RyaDAOException(e);
                                }
                                if (spoRemaining.decrementAndGet() == 0) {
                                    pool.execute(onSpoAllDone);
                                }
                            }, pool));
                        }
                    }

                    // Submit po, osp, entity immediately into the SAME pool (zero barrier wait!).
                    submitTablePipeline(pool, database, tables.getPo(), poBins, sstDir, "po", emptyCellVal,
                            scratchPool, tempDir, ingestNanos, allDone, uncompressedSizes);
                    submitTablePipeline(pool, database, tables.getOsp(), ospBins, sstDir, "osp", emptyCellVal,
                            scratchPool, tempDir, ingestNanos, allDone, uncompressedSizes);
                    if (entityOn) {
                        submitTablePipeline(pool, database, tables.getEntity(), entityBins, sstDir, "entity",
                                emptyCellVal, scratchPool, tempDir, ingestNanos, allDone, uncompressedSizes);
                    }
                    if (!allGraphs.isEmpty()) {
                        allDone.add(CompletableFuture.runAsync(() -> {
                            try {
                                final Path graphsSst = writeGraphsSst(database, sstDir.resolve("graphs.sst"),
                                        allGraphs, visBytes, emptyCellVal);
                                timedIngest(database, tables.getGraphs(), List.of(graphsSst), ingestNanos);
                            } catch (final Exception e) {
                                throw new RyaDAOException(e);
                            }
                        }, pool));
                    }

                    // Wait for evalDone + all dynamically added futures.
                    evalDone.join();
                    final List<CompletableFuture<Void>> snapshot;
                    synchronized (allDone) {
                        snapshot = new ArrayList<>(allDone);
                    }
                    CompletableFuture.allOf(snapshot.toArray(CompletableFuture[]::new)).join();

                    final long tEnd = System.nanoTime();
                    final double totalS = (tEnd - tStart) / 1e9;
                    final double parseS = (tAfterParse - tStart) / 1e9;
                    final double ingestS = ingestNanos.get() / 1e9;
                    final double sortS = Math.max(0.0, (tEnd - tAfterParse) / 1e9);
                    return new LoadStats(totalStatements, parseS, sortS, ingestS, totalS);
                }
            }
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static void submitTablePipeline(final ExecutorService pool, final RocksDatabase database,
            final String tableName, final List<Path> bins, final Path sstDir, final String prefix,
            final byte[] emptyCellVal, final ArrayBlockingQueue<SortScratch> scratchPool, final Path tempDir,
            final AtomicLong ingestNanos, final List<CompletableFuture<Void>> allDone,
            final Map<Path, Long> uncompressedSizes) {
        if (bins.isEmpty()) {
            return;
        }
        final List<Path> ssts = Collections.synchronizedList(new ArrayList<>(bins.size()));
        final AtomicInteger remaining = new AtomicInteger(bins.size());
        final CompletableFuture<Void> tableIngested = new CompletableFuture<>();
        allDone.add(tableIngested);
        for (int i = 0; i < bins.size(); i++) {
            final int idx = i;
            final Path bin = bins.get(i);
            final Path sst = sstDir.resolve(prefix + "-" + idx + ".sst");
            pool.execute(() -> {
                try {
                    if (sortBucket(database, bin, sst, tempDir, prefix + "-" + idx, false, false,
                            emptyCellVal, scratchPool, uncompressedSizes)) {
                        ssts.add(sst);
                    }
                    if (remaining.decrementAndGet() == 0) {
                        timedIngest(database, tableName, ssts, ingestNanos);
                        tableIngested.complete(null);
                    }
                } catch (final Throwable t) {
                    tableIngested.completeExceptionally(t);
                }
            });
        }
    }

    private static boolean sortBucket(final RocksDatabase database, final Path bin, final Path sst,
            final Path tempDir, final String runPrefix, final boolean isCounter, final boolean skipSubjectOnes,
            final byte[] emptyCellVal, final ArrayBlockingQueue<SortScratch> scratchPool,
            final Map<Path, Long> uncompressedSizes) throws Exception {
        final long fileSize = uncompressedSize(bin, uncompressedSizes);
        if (fileSize == 0L) {
            Files.deleteIfExists(bin);
            uncompressedSizes.remove(bin);
            return false;
        }
        final SortScratch sc = scratchPool.take();
        try {
            if (fileSize <= MAX_IN_MEMORY_BUCKET_BYTES) {
                return sortInMemoryAndWriteSst(database, bin, (int) fileSize, sst, isCounter, skipSubjectOnes,
                        emptyCellVal, sc);
            } else {
                return sortExternalAndWriteSst(database, bin, sst, tempDir, runPrefix, isCounter, skipSubjectOnes,
                        emptyCellVal, sc);
            }
        } finally {
            scratchPool.put(sc);
            Files.deleteIfExists(bin);
            uncompressedSizes.remove(bin);
        }
    }

    private static long uncompressedSize(final Path bin, final Map<Path, Long> uncompressedSizes) throws IOException {
        final Long known = uncompressedSizes.get(bin);
        if (known != null) {
            return known;
        }
        return Files.exists(bin) ? Files.size(bin) : 0L;
    }

    private static void timedIngest(final RocksDatabase database, final String table, final List<Path> ssts,
            final AtomicLong ingestNanos) {
        final long t0 = System.nanoTime();
        try {
            ingestTable(database, table, ssts);
        } catch (final RocksDBException e) {
            throw new RyaDAOException(e);
        } finally {
            ingestNanos.addAndGet(System.nanoTime() - t0);
        }
    }

    private static void sortLargestFirst(final List<Path> bins, final Map<Path, Long> uncompressedSizes) {
        if (bins.size() <= 1) {
            return;
        }
        final Map<Path, Long> sizes = new HashMap<>(bins.size() * 2);
        for (final Path p : bins) {
            try {
                sizes.put(p, uncompressedSize(p, uncompressedSizes));
            } catch (final IOException e) {
                sizes.put(p, 0L);
            }
        }
        bins.sort((a, b) -> Long.compare(sizes.getOrDefault(b, 0L), sizes.getOrDefault(a, 0L)));
    }

    private static void runUnchecked(final Callable<Void> c) {
        try {
            c.call();
        } catch (final Exception e) {
            throw new RyaDAOException(e);
        }
    }

    private static void awaitAll(final List<Future<Void>> futures) throws Exception {
        for (final Future<Void> f : futures) {
            f.get();
        }
    }

    // ------------------------------------------------------------------ Pooled sort buffers (zero humongous GC)

    private static final class SortScratch {
        byte[] arena = new byte[1 << 20];
        int[] offsets = new int[1 << 16];
        int[] scratch = new int[1 << 16];
        final int[][] countPool = new int[64][];
        ByteBuffer keyBuf = ByteBuffer.allocateDirect(64 * 1024);
        final ByteBuffer valBuf;

        SortScratch(final byte[] emptyCellVal) {
            this.valBuf = ByteBuffer.allocateDirect(emptyCellVal.length);
            this.valBuf.put(emptyCellVal).flip();
        }

        byte[] readIntoArena(final Path bin, final int size) throws IOException {
            if (arena.length < size) {
                arena = new byte[Math.max(size, arena.length + (arena.length >>> 1))];
            }
            byte[] compBuf = null;
            final byte[] hdr = new byte[FastLz4.FRAME_HEADER_BYTES];
            final ByteBuffer hdrBb = ByteBuffer.wrap(hdr);
            int off = 0;
            try (FileChannel ch = FileChannel.open(bin, StandardOpenOption.READ)) {
                while (off < size) {
                    hdrBb.clear();
                    while (hdrBb.hasRemaining()) {
                        if (ch.read(hdrBb) < 0) {
                            throw new EOFException("Unexpected EOF reading frame header in " + bin);
                        }
                    }
                    final int rawLen = (int) INT_BE.get(hdr, 0);
                    final int compLen = (int) INT_BE.get(hdr, 4);
                    if (rawLen < 0 || off + rawLen > size) {
                        throw new IOException("Invalid frame rawLen=" + rawLen + " at offset " + off + " in " + bin);
                    }
                    if (compLen == 0) {
                        final ByteBuffer bb = ByteBuffer.wrap(arena, off, rawLen);
                        while (bb.hasRemaining()) {
                            if (ch.read(bb) < 0) {
                                throw new EOFException("Unexpected EOF reading raw frame in " + bin);
                            }
                        }
                    } else {
                        if (compBuf == null || compBuf.length < compLen) {
                            compBuf = new byte[Math.max(compLen, 64 << 10)];
                        }
                        final ByteBuffer bb = ByteBuffer.wrap(compBuf, 0, compLen);
                        while (bb.hasRemaining()) {
                            if (ch.read(bb) < 0) {
                                throw new EOFException("Unexpected EOF reading compressed frame in " + bin);
                            }
                        }
                        FastLz4.decompress(compBuf, 0, compLen, arena, off, rawLen);
                    }
                    off += rawLen;
                }
            }
            return arena;
        }

        int indexArena(final int arenaLen, final int headerBytes) {
            int n = 0;
            int p = 0;
            while (p < arenaLen) {
                if (n == offsets.length) {
                    offsets = Arrays.copyOf(offsets, offsets.length * 2);
                }
                offsets[n++] = p;
                final int klen = (int) INT_BE.get(arena, p);
                p += headerBytes + klen;
            }
            if (scratch.length < n) {
                scratch = new int[Math.max(n, scratch.length * 2)];
            }
            return n;
        }

        ByteBuffer prepareKeyBuf(final int klen) {
            if (klen > keyBuf.capacity()) {
                keyBuf = ByteBuffer.allocateDirect(Math.max(klen, keyBuf.capacity() * 2));
            }
            keyBuf.clear();
            return keyBuf;
        }
    }

    // ------------------------------------------------------------------ Prefix-skipping SplitIndex

    private static final class SplitIndex {
        final byte[][] splits;
        final byte[] first;
        final int prefixLen;

        SplitIndex(final byte[][] splits) {
            this.splits = splits;
            if (splits.length >= 2) {
                this.first = splits[0];
                final byte[] last = splits[splits.length - 1];
                final int m = Arrays.mismatch(first, 0, first.length, last, 0, last.length);
                this.prefixLen = m < 0 ? Math.min(first.length, last.length) : m;
            } else {
                this.first = null;
                this.prefixLen = 0;
            }
        }

        int bucketOf(final byte[] key, final int len) {
            final byte[][] sp = this.splits;
            final int n = sp.length;
            if (n == 0) {
                return 0;
            }
            final int pref = this.prefixLen;
            int startOff = 0;
            if (pref > 0) {
                final int check = Math.min(len, pref);
                final int m = Arrays.mismatch(key, 0, check, first, 0, check);
                if (m >= 0) {
                    return (key[m] & 0xFF) < (first[m] & 0xFF) ? 0 : n;
                }
                if (len < pref) {
                    return 0;
                }
                startOff = pref;
            }
            int lo = 0;
            int hi = n;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final byte[] s = sp[mid];
                if (Arrays.compareUnsigned(key, startOff, len, s, startOff, s.length) < 0) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            return lo;
        }

        int bucketOf(final byte[] key) {
            return bucketOf(key, key.length);
        }
    }

    // ------------------------------------------------------------------ Step 1: sampling

    private record SampleSplits(byte[][] spo, byte[][] po, byte[][] osp, byte[][] eval) {
    }

    private static byte[] readSingleChunk(final InputStream in, final int targetBytes) throws IOException {
        byte[] buf = new byte[targetBytes + 65_536];
        int filled = 0;
        while (filled < targetBytes) {
            final int n = in.read(buf, filled, targetBytes - filled);
            if (n < 0) {
                return filled == 0 ? null : Arrays.copyOf(buf, filled);
            }
            filled += n;
        }
        while (true) {
            final int b = in.read();
            if (b < 0) {
                break;
            }
            if (filled == buf.length) {
                buf = Arrays.copyOf(buf, buf.length * 2);
            }
            buf[filled++] = (byte) b;
            if (b == '\n') {
                break;
            }
        }
        return Arrays.copyOf(buf, filled);
    }

    private static SampleSplits computeSplits(final byte[] sampleChunk, final RyaIRI defaultGraph,
            final byte[] defaultGraphBytes, final boolean forceGraph, final byte[] vis, final int buckets,
            final boolean statsOn, final Function<String, RyaStatement> fallback) {
        final List<byte[]> spo = new ArrayList<>(SAMPLE_MAX_STATEMENTS);
        final List<byte[]> po = new ArrayList<>(SAMPLE_MAX_STATEMENTS);
        final List<byte[]> osp = new ArrayList<>(SAMPLE_MAX_STATEMENTS);
        final List<byte[]> eval = statsOn ? new ArrayList<>(SAMPLE_MAX_STATEMENTS * 4) : List.of();
        final EvalStatsMutations.CounterBatch sampleCounters = statsOn ? new EvalStatsMutations.CounterBatch() : null;
        final int[] count = { 0 };
        final ScratchEncoder enc = new ScratchEncoder();

        FastNTriplesParser.parseChunkRaw(sampleChunk, defaultGraph, forceGraph, vis, fallback,
                (buf, sOff, sLen, pOff, pLen, oOff, oLen, objIsIri, gOff, gLen) -> {
                    if (count[0] >= SAMPLE_MAX_STATEMENTS) {
                        return;
                    }
                    count[0]++;
                    final byte[] gBuf = gLen > 0 ? buf : defaultGraphBytes;
                    final int gStart = gLen > 0 ? gOff : 0;
                    final int gLength = gLen > 0 ? gLen : defaultGraphBytes.length;
                    final byte[] marker = objIsIri ? TYPE_MARKER_IRI : TYPE_MARKER_STR;
                    spo.add(enc.spoKeyCopy(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen, marker, gBuf, gStart, gLength, vis));
                    po.add(enc.poKeyCopy(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen, marker, gBuf, gStart, gLength, vis));
                    osp.add(enc.ospKeyCopy(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen, marker, gBuf, gStart, gLength, vis));
                    if (sampleCounters != null) {
                        final byte[] gArr = gLength == 0 ? EMPTY : Arrays.copyOfRange(gBuf, gStart, gStart + gLength);
                        sampleCounters.addPoOnly(buf, pOff, pLen, buf, oOff, oLen, gArr, vis, 1L);
                    }
                },
                st -> {
                    if (count[0] >= SAMPLE_MAX_STATEMENTS) {
                        return;
                    }
                    count[0]++;
                    final EncodedSlow e = encodeSlow(st, vis);
                    spo.add(e.spoKey);
                    po.add(e.poKey);
                    osp.add(e.ospKey);
                    if (sampleCounters != null) {
                        sampleCounters.add(st, 1L);
                    }
                });

        if (sampleCounters != null) {
            sampleCounters.drainRaw((row, fam, g, v, sum) -> eval.add(RocksCodec.key(row, fam, g, v)));
        }
        return new SampleSplits(
                pickSubjectAlignedSplits(spo, buckets),
                pickSplits(po, buckets),
                pickSplits(osp, buckets),
                statsOn ? pickSplits(eval, buckets) : new byte[0][]);
    }

    /** Truncates each split key right after the first {@code 00 FF} so no subject ever crosses a bucket boundary. */
    private static byte[][] pickSubjectAlignedSplits(final List<byte[]> sample, final int buckets) {
        if (sample.size() < buckets) {
            return new byte[0][];
        }
        sample.sort(Arrays::compareUnsigned);
        final List<byte[]> splits = new ArrayList<>(buckets - 1);
        byte[] prev = null;
        for (int i = 1; i < buckets; i++) {
            final byte[] raw = sample.get((int) (((long) i * sample.size()) / buckets));
            final byte[] cut = truncateAfterSubject(raw);
            if (cut != null && (prev == null || Arrays.compareUnsigned(cut, prev) > 0)) {
                splits.add(cut);
                prev = cut;
            }
        }
        return splits.toArray(new byte[0][]);
    }

    private static byte[] truncateAfterSubject(final byte[] spoKey) {
        for (int i = 0; i + 1 < spoKey.length; i++) {
            if (spoKey[i] == SEP_ZERO && spoKey[i + 1] == ESC_FF) {
                return Arrays.copyOf(spoKey, i + 2);
            }
        }
        return null;
    }

    private static byte[][] pickSplits(final List<byte[]> sample, final int buckets) {
        if (sample.size() < buckets) {
            return new byte[0][];
        }
        sample.sort(Arrays::compareUnsigned);
        final List<byte[]> splits = new ArrayList<>(buckets - 1);
        byte[] prev = null;
        for (int i = 1; i < buckets; i++) {
            final byte[] candidate = sample.get((int) (((long) i * sample.size()) / buckets));
            if (prev == null || Arrays.compareUnsigned(candidate, prev) > 0) {
                splits.add(candidate);
                prev = candidate;
            }
        }
        return splits.toArray(new byte[0][]);
    }

    // ------------------------------------------------------------------ Step 2: parallel partition

    private static void enqueue(final BlockingQueue<byte[]> queue, final byte[] chunk,
            final AtomicReference<Throwable> failure) {
        if (failure.get() != null) {
            throw new RyaDAOException("Worker failed", failure.get());
        }
        try {
            queue.put(chunk);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RyaDAOException(e);
        }
    }

    private record DatatypeKey(String predicate, String datatype) {
    }

    private record HistogramKey(String predicate, String qualifier) {
    }

    private record EncodedSlow(byte[] subj, byte[] pred, byte[] rawObjBytes, byte[] objData, byte[] objMarker,
            byte[] graph, byte[] spoKey, byte[] poKey, byte[] ospKey) {
    }

    private static void runPartitionWorker(final BlockingQueue<byte[]> queue,
            final AtomicReference<Throwable> failure,
            final RyaIRI defaultGraph, final byte[] defaultGraphBytes, final boolean forceGraph, final byte[] vis,
            final Function<String, RyaStatement> fallback,
            final SplitIndex spoSplits, final SplitIndex poSplits, final SplitIndex ospSplits,
            final SplitIndex evalSplits,
            final BucketFiles spoBuckets, final BucketFiles poBuckets, final BucketFiles ospBuckets,
            final BucketFiles entityBuckets, final BucketFiles evalBuckets,
            final boolean entityOn, final int entityShards, final byte[][] shardRows, final boolean statsOn,
            final Set<String> allGraphs, final Set<DatatypeKey> allDatatypes,
            final ConcurrentHashMap<HistogramKey, AtomicLong> allHistograms,
            final AtomicLong totalCount) {
        final LocalBuffers spoBuf = new LocalBuffers(spoBuckets);
        final LocalBuffers poBuf = new LocalBuffers(poBuckets);
        final LocalBuffers ospBuf = new LocalBuffers(ospBuckets);
        final LocalBuffers entBuf = entityOn ? new LocalBuffers(entityBuckets) : null;
        final LocalBuffers evalBuf = statsOn ? new LocalBuffers(evalBuckets) : null;
        final EvalStatsMutations.CounterBatch localCounters = statsOn ? new EvalStatsMutations.CounterBatch() : null;
        final ScratchEncoder enc = new ScratchEncoder();
        final Set<String> localGraphs = new HashSet<>();
        final Set<DatatypeKey> localDatatypes = new HashSet<>();
        final Map<HistogramKey, Long> localHistograms = new HashMap<>();
        final byte[][] lastPredCache = { null };
        final String[] lastPredStr = { null };
        final boolean[] sawDefaultGraph = { false };
        long localCount = 0L;
        try {
            for (byte[] chunk; (chunk = queue.take()) != END_CHUNK;) {
                if (failure.get() != null) {
                    continue;
                }
                final long[] chunkCount = { 0L };
                FastNTriplesParser.parseChunkRaw(chunk, defaultGraph, forceGraph, vis, fallback,
                        (buf, sOff, sLen, pOff, pLen, oOff, oLen, objIsIri, gOff, gLen) -> {
                            chunkCount[0]++;
                            final byte[] gBuf;
                            final int gStart;
                            final int gLength;
                            final byte[] gArrForStats;
                            if (gLen > 0) {
                                gBuf = buf;
                                gStart = gOff;
                                gLength = gLen;
                                localGraphs.add(new String(buf, gOff, gLen, StandardCharsets.UTF_8));
                                gArrForStats = Arrays.copyOfRange(buf, gOff, gOff + gLen);
                            } else {
                                gBuf = defaultGraphBytes;
                                gStart = 0;
                                gLength = defaultGraphBytes.length;
                                if (gLength > 0 && !sawDefaultGraph[0]) {
                                    sawDefaultGraph[0] = true;
                                    localGraphs.add(defaultGraph.getData());
                                }
                                gArrForStats = defaultGraphBytes;
                            }
                            final byte[] marker = objIsIri ? TYPE_MARKER_IRI : TYPE_MARKER_STR;

                            final int spoLen = enc.encodeSpo(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, vis);
                            spoBuf.putKey(spoSplits.bucketOf(enc.buf, spoLen), enc.buf, spoLen);

                            final int poLen = enc.encodePo(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, vis);
                            poBuf.putKey(poSplits.bucketOf(enc.buf, poLen), enc.buf, poLen);

                            final int ospLen = enc.encodeOsp(buf, sOff, sLen, buf, pOff, pLen, buf, oOff, oLen,
                                    marker, gBuf, gStart, gLength, vis);
                            ospBuf.putKey(ospSplits.bucketOf(enc.buf, ospLen), enc.buf, ospLen);

                            if (entityOn) {
                                final int shard = (Hashing.murmur3_32_fixed().hashBytes(buf, sOff, sLen).asInt()
                                        & 0x7fffffff) % entityShards;
                                final int entLen = enc.encodeEntity(shardRows[shard], buf, sOff, sLen,
                                        buf, pOff, pLen, buf, oOff, oLen, marker, gBuf, gStart, gLength, vis);
                                entBuf.putKey(shard, enc.buf, entLen);
                            }

                            final String pStr;
                            if (lastPredCache[0] != null && lastPredCache[0].length == pLen
                                    && Arrays.equals(lastPredCache[0], 0, pLen, buf, pOff, pOff + pLen)) {
                                pStr = lastPredStr[0];
                            } else {
                                lastPredCache[0] = Arrays.copyOfRange(buf, pOff, pOff + pLen);
                                pStr = new String(buf, pOff, pLen, StandardCharsets.UTF_8);
                                lastPredStr[0] = pStr;
                            }
                            localDatatypes.add(new DatatypeKey(pStr, objIsIri ? IRI_DT_STR : STR_DT_STR));

                            if (statsOn) {
                                localCounters.addPoOnly(buf, pOff, pLen, buf, oOff, oLen, gArrForStats, vis, 1L);
                                if (localCounters.size() >= COUNTER_FLUSH_THRESHOLD) {
                                    flushCounters(localCounters, evalBuf, evalSplits);
                                }
                            }
                        },
                        st -> {
                            chunkCount[0]++;
                            if (entityOn) {
                                EntityIndex.checkIndexable(st);
                            }
                            final EncodedSlow e = encodeSlow(st, vis);
                            spoBuf.putKey(spoSplits.bucketOf(e.spoKey), e.spoKey, e.spoKey.length);
                            poBuf.putKey(poSplits.bucketOf(e.poKey), e.poKey, e.poKey.length);
                            ospBuf.putKey(ospSplits.bucketOf(e.ospKey), e.ospKey, e.ospKey.length);
                            if (entityOn) {
                                final int shard = (Hashing.murmur3_32_fixed().hashBytes(e.subj).asInt() & 0x7fffffff)
                                        % entityShards;
                                final int entLen = enc.encodeEntity(shardRows[shard], e.subj, 0, e.subj.length,
                                        e.pred, 0, e.pred.length, e.objData, 0, e.objData.length, e.objMarker,
                                        e.graph, 0, e.graph.length, vis);
                                entBuf.putKey(shard, enc.buf, entLen);
                            }
                            if (st.getContext() != null) {
                                localGraphs.add(st.getContext().getData());
                            }
                            final String dtStr = datatypeForMarker(st.getObject(),
                                    e.objMarker[e.objMarker.length - 1]);
                            localDatatypes.add(new DatatypeKey(st.getPredicate().getData(), dtStr));
                            if (statsOn) {
                                final String hq = ValueHistograms.qualifier(st.getObject());
                                if (hq != null) {
                                    localHistograms.merge(
                                            new HistogramKey(st.getPredicate().getData(), hq), 1L, Long::sum);
                                }
                                localCounters.addPoOnly(e.pred, 0, e.pred.length,
                                        e.rawObjBytes, 0, e.rawObjBytes.length, e.graph, vis, 1L);
                                if (localCounters.size() >= COUNTER_FLUSH_THRESHOLD) {
                                    flushCounters(localCounters, evalBuf, evalSplits);
                                }
                            }
                        });
                localCount += chunkCount[0];
            }
            if (statsOn && localCounters.size() > 0) {
                flushCounters(localCounters, evalBuf, evalSplits);
            }
            spoBuf.flushAll();
            poBuf.flushAll();
            ospBuf.flushAll();
            if (entBuf != null) {
                entBuf.flushAll();
            }
            if (evalBuf != null) {
                evalBuf.flushAll();
            }
            allGraphs.addAll(localGraphs);
            allDatatypes.addAll(localDatatypes);
            for (final Map.Entry<HistogramKey, Long> e : localHistograms.entrySet()) {
                allHistograms.computeIfAbsent(e.getKey(), k -> new AtomicLong()).addAndGet(e.getValue());
            }
            totalCount.addAndGet(localCount);
        } catch (final Throwable t) {
            failure.compareAndSet(null, t);
            try {
                while (queue.take() != END_CHUNK) {
                    // drain so reader never blocks
                }
            } catch (final InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void flushCounters(final EvalStatsMutations.CounterBatch batch, final LocalBuffers evalBuf,
            final SplitIndex evalSplits) {
        batch.drainRaw((row, fam, g, v, sum) -> {
            final byte[] key = RocksCodec.key(row, fam, g, v);
            evalBuf.putCounter(evalSplits.bucketOf(key), key, key.length, sum);
        });
    }

    private static void writeEvalMetadata(final BucketFiles evalBuckets, final SplitIndex evalSplits,
            final Set<DatatypeKey> datatypes, final Map<HistogramKey, AtomicLong> histograms,
            final byte[] vis) throws IOException {
        final LocalBuffers buf = new LocalBuffers(evalBuckets);
        for (final DatatypeKey dk : datatypes) {
            final byte[] key = RocksCodec.key(dk.predicate().getBytes(StandardCharsets.UTF_8), DATATYPE_CF,
                    dk.datatype().getBytes(StandardCharsets.UTF_8), vis);
            buf.putCounter(evalSplits.bucketOf(key), key, key.length, 1L);
        }
        for (final Map.Entry<HistogramKey, AtomicLong> e : histograms.entrySet()) {
            final long count = e.getValue().get();
            if (count > 0L) {
                final byte[] key = RocksCodec.key(e.getKey().predicate().getBytes(StandardCharsets.UTF_8),
                        HISTOGRAM_CF, e.getKey().qualifier().getBytes(StandardCharsets.UTF_8), vis);
                buf.putCounter(evalSplits.bucketOf(key), key, key.length, count);
            }
        }
        buf.flushAll();
    }

    private static String datatypeForMarker(final RyaType obj, final byte actualMarker) {
        final IRI dt = obj.getDataType();
        if (dt == null) {
            return "";
        }
        final RyaTypeResolver expected = RyaContext.getInstance().retrieveResolver(dt);
        if (expected != null && actualMarker != expected.getMarkerByte()) {
            return "";
        }
        return dt.stringValue();
    }

    /** Zero-allocation reusable RocksCodec key encoder. */
    private static final class ScratchEncoder {
        byte[] buf = new byte[4096];

        private void ensure(final int need) {
            if (buf.length < need) {
                buf = new byte[Math.max(need, buf.length * 2)];
            }
        }

        int encodeSpo(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = sLen + 2 + pLen + 2 + oLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodePo(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = pLen + 2 + oLen + 2 + sLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodeOsp(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = oLen + 2 + sLen + 2 + pLen + marker.length + 2 + gLen + 2 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            return appendTail(out, pos, g, gOff, gLen, vis);
        }

        int encodeEntity(final byte[] shardRow, final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int total = shardRow.length + 2 + pLen + 1 + oLen + marker.length + 1
                    + sLen + 1 + gLen + 1 + 1 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(shardRow, 0, out, pos, shardRow.length);
            pos += shardRow.length;
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            System.arraycopy(p, pOff, out, pos, pLen);
            pos += pLen;
            out[pos++] = SEP_ONE;
            System.arraycopy(o, oOff, out, pos, oLen);
            pos += oLen;
            System.arraycopy(marker, 0, out, pos, marker.length);
            pos += marker.length;
            out[pos++] = SEP_ZERO;
            System.arraycopy(s, sOff, out, pos, sLen);
            pos += sLen;
            out[pos++] = SEP_ONE;
            if (gLen > 0) {
                System.arraycopy(g, gOff, out, pos, gLen);
                pos += gLen;
            }
            out[pos++] = SEP_ONE;
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }

        /** Encodes a clean single-row counter key: {@code row 00 01 fam 00 graph 00 vis}. */
        int encodeCounterSingle(final byte[] row, final int rOff, final int rLen,
                final byte[] fam, final byte[] graph, final byte[] vis) {
            final int total = rLen + 2 + fam.length + 1 + graph.length + 1 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(row, rOff, out, pos, rLen);
            pos += rLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            System.arraycopy(fam, 0, out, pos, fam.length);
            pos += fam.length;
            out[pos++] = SEP_ZERO;
            if (graph.length > 0) {
                System.arraycopy(graph, 0, out, pos, graph.length);
                pos += graph.length;
            }
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }

        /** Encodes a pair counter key ({@code a 00 b}): escapes the separator as {@code 00 FF} and any 00 in b. */
        int encodeCounterPair(final byte[] a, final int aOff, final int aLen,
                final byte[] b, final int bOff, final int bLen,
                final byte[] fam, final byte[] graph, final byte[] vis) {
            int bZeros = 0;
            for (int i = 0; i < bLen; i++) {
                if (b[bOff + i] == SEP_ZERO) {
                    bZeros++;
                }
            }
            final int total = aLen + 2 + bLen + bZeros + 2 + fam.length + 1 + graph.length + 1 + vis.length;
            ensure(total);
            final byte[] out = buf;
            int pos = 0;
            System.arraycopy(a, aOff, out, pos, aLen);
            pos += aLen;
            out[pos++] = SEP_ZERO;
            out[pos++] = ESC_FF;
            if (bZeros == 0) {
                System.arraycopy(b, bOff, out, pos, bLen);
                pos += bLen;
            } else {
                for (int i = 0; i < bLen; i++) {
                    final byte c = b[bOff + i];
                    out[pos++] = c;
                    if (c == SEP_ZERO) {
                        out[pos++] = ESC_FF;
                    }
                }
            }
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            System.arraycopy(fam, 0, out, pos, fam.length);
            pos += fam.length;
            out[pos++] = SEP_ZERO;
            if (graph.length > 0) {
                System.arraycopy(graph, 0, out, pos, graph.length);
                pos += graph.length;
            }
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }

        byte[] spoKeyCopy(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int n = encodeSpo(s, sOff, sLen, p, pOff, pLen, o, oOff, oLen, marker, g, gOff, gLen, vis);
            return Arrays.copyOf(buf, n);
        }

        byte[] poKeyCopy(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int n = encodePo(s, sOff, sLen, p, pOff, pLen, o, oOff, oLen, marker, g, gOff, gLen, vis);
            return Arrays.copyOf(buf, n);
        }

        byte[] ospKeyCopy(final byte[] s, final int sOff, final int sLen,
                final byte[] p, final int pOff, final int pLen,
                final byte[] o, final int oOff, final int oLen, final byte[] marker,
                final byte[] g, final int gOff, final int gLen, final byte[] vis) {
            final int n = encodeOsp(s, sOff, sLen, p, pOff, pLen, o, oOff, oLen, marker, g, gOff, gLen, vis);
            return Arrays.copyOf(buf, n);
        }

        private static int appendTail(final byte[] out, int pos, final byte[] g, final int gOff, final int gLen,
                final byte[] vis) {
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ONE;
            if (gLen > 0) {
                System.arraycopy(g, gOff, out, pos, gLen);
                pos += gLen;
            }
            out[pos++] = SEP_ZERO;
            out[pos++] = SEP_ZERO;
            if (vis.length > 0) {
                System.arraycopy(vis, 0, out, pos, vis.length);
                pos += vis.length;
            }
            return pos;
        }
    }

    private static EncodedSlow encodeSlow(final RyaStatement st, final byte[] vis) {
        final byte[] s = st.getSubject().getData().getBytes(StandardCharsets.UTF_8);
        final byte[] p = st.getPredicate().getData().getBytes(StandardCharsets.UTF_8);
        final byte[] g = st.getContext() == null ? EMPTY : st.getContext().getData().getBytes(StandardCharsets.UTF_8);
        final RyaType obj = st.getObject();
        final byte[] rawObj = obj.getData().getBytes(StandardCharsets.UTF_8);
        final byte[] objData;
        final byte[] objMarker;
        if (obj instanceof RyaIRI && !hasControlByte(rawObj)) {
            objData = rawObj;
            objMarker = TYPE_MARKER_IRI;
        } else if (XMLSchema.STRING.equals(obj.getDataType()) && !hasControlByte(rawObj)) {
            objData = rawObj;
            objMarker = TYPE_MARKER_STR;
        } else {
            final byte[][] parts = serializeObj(obj);
            objData = parts[0];
            objMarker = parts[1];
        }
        final int totalRowLen = s.length + 1 + p.length + 1 + objData.length + objMarker.length;

        final byte[] spoRow = new byte[totalRowLen];
        int pos = 0;
        System.arraycopy(s, 0, spoRow, pos, s.length);
        pos += s.length;
        spoRow[pos++] = SEP_ZERO;
        System.arraycopy(p, 0, spoRow, pos, p.length);
        pos += p.length;
        spoRow[pos++] = SEP_ZERO;
        System.arraycopy(objData, 0, spoRow, pos, objData.length);
        pos += objData.length;
        System.arraycopy(objMarker, 0, spoRow, pos, objMarker.length);

        final byte[] poRow = new byte[totalRowLen];
        pos = 0;
        System.arraycopy(p, 0, poRow, pos, p.length);
        pos += p.length;
        poRow[pos++] = SEP_ZERO;
        System.arraycopy(objData, 0, poRow, pos, objData.length);
        pos += objData.length;
        poRow[pos++] = SEP_ZERO;
        System.arraycopy(s, 0, poRow, pos, s.length);
        pos += s.length;
        System.arraycopy(objMarker, 0, poRow, pos, objMarker.length);

        final byte[] ospRow = new byte[totalRowLen];
        pos = 0;
        System.arraycopy(objData, 0, ospRow, pos, objData.length);
        pos += objData.length;
        ospRow[pos++] = SEP_ZERO;
        System.arraycopy(s, 0, ospRow, pos, s.length);
        pos += s.length;
        ospRow[pos++] = SEP_ZERO;
        System.arraycopy(p, 0, ospRow, pos, p.length);
        pos += p.length;
        System.arraycopy(objMarker, 0, ospRow, pos, objMarker.length);

        return new EncodedSlow(s, p, rawObj, objData, objMarker, g,
                RocksCodec.key(spoRow, g, EMPTY, vis),
                RocksCodec.key(poRow, g, EMPTY, vis),
                RocksCodec.key(ospRow, g, EMPTY, vis));
    }

    private static byte[][] serializeObj(final RyaType obj) {
        try {
            return RyaContext.getInstance().serializeType(obj);
        } catch (final RyaTypeResolverException e) {
            throw new RyaDAOException(e);
        }
    }

    private static boolean hasControlByte(final byte[] bytes) {
        for (final byte b : bytes) {
            if (b == 0 || b == 1) {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------------------ Bucket spill I/O (LZ4-framed)

    private static final class BucketFiles {
        final Path[] paths;
        final BufferedOutputStream[] streams;
        final AtomicLong[] uncompressedBytes;

        BucketFiles(final Path dir, final String prefix, final int count) throws IOException {
            this.paths = new Path[count];
            this.streams = new BufferedOutputStream[count];
            this.uncompressedBytes = new AtomicLong[count];
            for (int i = 0; i < count; i++) {
                paths[i] = dir.resolve(prefix + "-" + i + ".bin");
                streams[i] = new BufferedOutputStream(Files.newOutputStream(paths[i]), 1 << 16);
                uncompressedBytes[i] = new AtomicLong();
            }
        }

        void append(final int bucket, final byte[] data, final int len) throws IOException {
            if (len <= 0) {
                return;
            }
            final byte[] frame = new byte[FastLz4.FRAME_HEADER_BYTES + Math.max(len, FastLz4.maxCompressedLength(len))];
            final int frameLen = FastLz4.encodeFrame(data, len, frame, new int[FastLz4.HASH_SIZE]);
            appendFrame(bucket, len, frame, frameLen);
        }

        void appendFrame(final int bucket, final int rawLen, final byte[] frame, final int frameLen) throws IOException {
            uncompressedBytes[bucket].addAndGet(rawLen);
            final BufferedOutputStream out = streams[bucket];
            synchronized (out) {
                out.write(frame, 0, frameLen);
            }
        }

        void recordSizes(final Map<Path, Long> sizes) {
            for (int i = 0; i < paths.length; i++) {
                sizes.put(paths[i], uncompressedBytes[i].get());
            }
        }

        void closeAll() throws IOException {
            for (final BufferedOutputStream s : streams) {
                s.close();
            }
        }
    }

    private static final class LocalBuffers {
        private final BucketFiles files;
        private final byte[][] bufs;
        private final int[] pos;
        private final int[] lz4Hash = new int[FastLz4.HASH_SIZE];
        private byte[] frameBuf = new byte[FastLz4.FRAME_HEADER_BYTES + FastLz4.maxCompressedLength(WORKER_BUCKET_BUF_BYTES)];

        LocalBuffers(final BucketFiles files) {
            this.files = files;
            final int n = files.paths.length;
            this.bufs = new byte[n][WORKER_BUCKET_BUF_BYTES];
            this.pos = new int[n];
        }

        void putKey(final int bucket, final byte[] key, final int keyLen) {
            final int need = 4 + keyLen;
            ensureSpace(bucket, need);
            final byte[] b = bufs[bucket];
            int p = pos[bucket];
            INT_BE.set(b, p, keyLen);
            p += 4;
            System.arraycopy(key, 0, b, p, keyLen);
            pos[bucket] = p + keyLen;
        }

        void putCounter(final int bucket, final byte[] key, final int keyLen, final long delta) {
            final int need = 12 + keyLen;
            ensureSpace(bucket, need);
            final byte[] b = bufs[bucket];
            int p = pos[bucket];
            INT_BE.set(b, p, keyLen);
            p += 4;
            LONG_BE.set(b, p, delta);
            p += 8;
            System.arraycopy(key, 0, b, p, keyLen);
            pos[bucket] = p + keyLen;
        }

        private void ensureSpace(final int bucket, final int need) {
            if (pos[bucket] + need > bufs[bucket].length) {
                flush(bucket);
                if (need > bufs[bucket].length) {
                    bufs[bucket] = new byte[Math.max(need, bufs[bucket].length * 2)];
                }
            }
        }

        private void flush(final int bucket) {
            final int len = pos[bucket];
            if (len > 0) {
                final int maxFrame = FastLz4.FRAME_HEADER_BYTES + Math.max(len, FastLz4.maxCompressedLength(len));
                if (frameBuf.length < maxFrame) {
                    frameBuf = new byte[maxFrame];
                }
                final int frameLen = FastLz4.encodeFrame(bufs[bucket], len, frameBuf, lz4Hash);
                try {
                    files.appendFrame(bucket, len, frameBuf, frameLen);
                } catch (final IOException e) {
                    throw new RyaDAOException(e);
                }
                pos[bucket] = 0;
            }
        }

        void flushAll() {
            for (int i = 0; i < bufs.length; i++) {
                flush(i);
            }
        }
    }

    // ------------------------------------------------------------------ Adaptive skew splitting

    private static List<Path> parallelSkewSplit(final ExecutorService pool, final Path[] rawBuckets,
            final Path tempDir, final String prefix, final boolean isCounter, final boolean subjectAligned,
            final long firstPassThreshold, final Map<Path, Long> uncompressedSizes) throws Exception {
        List<Path> current = Arrays.asList(rawBuckets);
        for (int pass = 0; pass < MAX_SKEW_SPLIT_DEPTH; pass++) {
            final long threshold = pass == 0 ? firstPassThreshold : MAX_IN_MEMORY_BUCKET_BYTES;
            final List<Path> next = Collections.synchronizedList(new ArrayList<>(current.size()));
            final List<Callable<Void>> tasks = new ArrayList<>();
            final int passNum = pass;
            for (int i = 0; i < current.size(); i++) {
                final int idx = i;
                final Path bin = current.get(i);
                final long size = uncompressedSize(bin, uncompressedSizes);
                if (size == 0L) {
                    Files.deleteIfExists(bin);
                    uncompressedSizes.remove(bin);
                } else if (size <= threshold) {
                    next.add(bin);
                } else {
                    tasks.add(() -> {
                        final int ways = (int) Math.min(MAX_SKEW_SPLIT_WAYS,
                                Math.max(2L, (size + SKEW_TARGET_SUBBUCKET_BYTES - 1) / SKEW_TARGET_SUBBUCKET_BYTES));
                        final List<Path> sub = splitSingleBucket(bin, size, tempDir,
                                prefix + "-p" + passNum + "-" + idx + "-sub",
                                ways, isCounter, subjectAligned, uncompressedSizes);
                        next.addAll(sub);
                        return null;
                    });
                }
            }
            if (tasks.isEmpty()) {
                return next;
            }
            awaitAll(pool.invokeAll(tasks));
            if (next.size() <= current.size()) {
                return next;
            }
            current = next;
        }
        return current;
    }

    private static void collectSkewSplitTasks(final List<Callable<Void>> tasks, final Path[] rawBuckets,
            final List<Path> outBins, final Path tempDir, final String prefix, final boolean isCounter,
            final boolean subjectAligned, final long thresholdBytes,
            final Map<Path, Long> uncompressedSizes) throws IOException {
        for (int i = 0; i < rawBuckets.length; i++) {
            final int idx = i;
            final Path bin = rawBuckets[i];
            final long size = uncompressedSize(bin, uncompressedSizes);
            if (size == 0L) {
                Files.deleteIfExists(bin);
                uncompressedSizes.remove(bin);
            } else if (size <= thresholdBytes) {
                outBins.add(bin);
            } else {
                tasks.add(() -> {
                    final List<Path> sub = splitBucketRecursive(bin, size, tempDir, prefix + "-" + idx + "-sub",
                            isCounter, subjectAligned, uncompressedSizes, 0);
                    outBins.addAll(sub);
                    return null;
                });
            }
        }
    }

    private static final int MAX_SKEW_SPLIT_WAYS = 64;
    private static final int MAX_SKEW_SPLIT_DEPTH = 3;

    /**
     * Recursively range-splits an oversized bucket up to {@value #MAX_SKEW_SPLIT_WAYS} ways per
     * pass until every resulting sub-bucket fits in memory ({@code <= MAX_IN_MEMORY_BUCKET_BYTES}),
     * or until {@value #MAX_SKEW_SPLIT_DEPTH} passes / unsplittable keys are reached.
     *
     * <p>At 1B+ triples a single skewed initial bucket (e.g. a dominant {@code po} predicate) can
     * exceed 50 GB uncompressed; a single 32-way split still leaves multi-GB sub-buckets that
     * spill to external merge-sort runs and thrash the OS page cache. Recursing 64-way splits each
     * child in-place (deleting the parent immediately) so peak scratch disk stays bounded and
     * every sub-bucket sorts in RAM via MSD radix sort.
     */
    private static List<Path> splitBucketRecursive(final Path bin, final long size, final Path tempDir,
            final String subPrefix, final boolean isCounter, final boolean subjectAligned,
            final Map<Path, Long> uncompressedSizes, final int depth) throws IOException {
        final int ways = (int) Math.min(MAX_SKEW_SPLIT_WAYS,
                Math.max(2L, (size + SKEW_TARGET_SUBBUCKET_BYTES - 1) / SKEW_TARGET_SUBBUCKET_BYTES));
        final List<Path> sub = splitSingleBucket(bin, size, tempDir, subPrefix, ways, isCounter, subjectAligned,
                uncompressedSizes);
        if (sub.size() <= 1 || depth + 1 >= MAX_SKEW_SPLIT_DEPTH) {
            return sub;
        }
        final List<Path> out = new ArrayList<>(sub.size());
        for (int i = 0; i < sub.size(); i++) {
            final Path child = sub.get(i);
            final long childSize = uncompressedSize(child, uncompressedSizes);
            if (childSize > MAX_IN_MEMORY_BUCKET_BYTES && childSize < size) {
                out.addAll(splitBucketRecursive(child, childSize, tempDir, subPrefix + "-" + i,
                        isCounter, subjectAligned, uncompressedSizes, depth + 1));
            } else {
                out.add(child);
            }
        }
        return out;
    }

    /** Fast LZ4-frame-decompressing reader for bucket skew-splitting and external merge runs. */
    private static final class FastBinReader implements AutoCloseable {
        private final FileChannel ch;
        private final byte[] hdr = new byte[FastLz4.FRAME_HEADER_BYTES];
        private final ByteBuffer hdrBb = ByteBuffer.wrap(hdr);
        private byte[] compBuf = new byte[64 << 10];
        private byte[] buf = new byte[1 << 20];
        private int pos;
        private int limit;
        private boolean eof;

        FastBinReader(final Path path) throws IOException {
            this.ch = FileChannel.open(path, StandardOpenOption.READ);
        }

        boolean ensure(final int need) throws IOException {
            if (limit - pos >= need) {
                return true;
            }
            final int rem = limit - pos;
            if (buf.length < need) {
                final byte[] next = new byte[Math.max(need, buf.length * 2)];
                System.arraycopy(buf, pos, next, 0, rem);
                buf = next;
            } else if (rem > 0) {
                System.arraycopy(buf, pos, buf, 0, rem);
            }
            pos = 0;
            limit = rem;
            while (limit < need && !eof) {
                if (!readNextFrame()) {
                    return false;
                }
            }
            return limit >= need;
        }

        private boolean readNextFrame() throws IOException {
            hdrBb.clear();
            final int first = ch.read(hdrBb);
            if (first < 0) {
                eof = true;
                return false;
            }
            while (hdrBb.hasRemaining()) {
                if (ch.read(hdrBb) < 0) {
                    throw new EOFException("Truncated LZ4 frame header");
                }
            }
            final int rawLen = (int) INT_BE.get(hdr, 0);
            final int compLen = (int) INT_BE.get(hdr, 4);
            if (limit + rawLen > buf.length) {
                final byte[] next = new byte[Math.max(limit + rawLen, buf.length * 2)];
                System.arraycopy(buf, 0, next, 0, limit);
                buf = next;
            }
            if (compLen == 0) {
                final ByteBuffer bb = ByteBuffer.wrap(buf, limit, rawLen);
                while (bb.hasRemaining()) {
                    if (ch.read(bb) < 0) {
                        throw new EOFException("Truncated raw frame");
                    }
                }
            } else {
                if (compBuf.length < compLen) {
                    compBuf = new byte[Math.max(compLen, compBuf.length * 2)];
                }
                final ByteBuffer bb = ByteBuffer.wrap(compBuf, 0, compLen);
                while (bb.hasRemaining()) {
                    if (ch.read(bb) < 0) {
                        throw new EOFException("Truncated compressed frame");
                    }
                }
                FastLz4.decompress(compBuf, 0, compLen, buf, limit, rawLen);
            }
            limit += rawLen;
            return true;
        }

        int readInt() {
            final int v = (int) INT_BE.get(buf, pos);
            pos += 4;
            return v;
        }

        long readLong() {
            final long v = (long) LONG_BE.get(buf, pos);
            pos += 8;
            return v;
        }

        void skip(final int n) {
            pos += n;
        }

        byte[] buf() {
            return buf;
        }

        int pos() {
            return pos;
        }

        @Override
        public void close() throws IOException {
            ch.close();
        }
    }

    private static List<Path> splitSingleBucket(final Path bin, final long size, final Path tempDir,
            final String subPrefix, final int ways, final boolean isCounter, final boolean subjectAligned,
            final Map<Path, Long> uncompressedSizes) throws IOException {
        final int targetSamples = Math.min(4096, ways * 128);
        final long stride = Math.max(1L, size / targetSamples);
        final List<byte[]> sample = new ArrayList<>(targetSamples);
        final int headerBytes = isCounter ? 12 : 4;

        try (FastBinReader r = new FastBinReader(bin)) {
            long filePos = 0L;
            long nextSample = 0L;
            while (r.ensure(headerBytes)) {
                final int klen = r.readInt();
                if (isCounter) {
                    r.readLong();
                }
                if (!r.ensure(klen)) {
                    throw new EOFException("Truncated bucket file " + bin);
                }
                if (filePos >= nextSample) {
                    sample.add(Arrays.copyOfRange(r.buf(), r.pos(), r.pos() + klen));
                    nextSample = filePos + stride;
                }
                r.skip(klen);
                filePos += headerBytes + klen;
            }
        }
        final byte[][] splitsArr = subjectAligned
                ? pickSubjectAlignedSplits(sample, ways)
                : pickSplits(sample, ways);
        if (splitsArr.length == 0) {
            return List.of(bin);
        }
        final SplitIndex splits = new SplitIndex(splitsArr);

        final int actualWays = splitsArr.length + 1;
        final Path[] subPaths = new Path[actualWays];
        final BufferedOutputStream[] outs = new BufferedOutputStream[actualWays];
        final byte[][] outBufs = new byte[actualWays][32 << 10];
        final int[] outPos = new int[actualWays];
        final long[] subUncompressed = new long[actualWays];
        final int[] lz4Hash = new int[FastLz4.HASH_SIZE];
        byte[] frameBuf = new byte[FastLz4.FRAME_HEADER_BYTES + FastLz4.maxCompressedLength(32 << 10)];
        for (int i = 0; i < actualWays; i++) {
            subPaths[i] = tempDir.resolve(subPrefix + "-" + i + ".bin");
            outs[i] = new BufferedOutputStream(Files.newOutputStream(subPaths[i]), 1 << 16);
        }
        try (FastBinReader r = new FastBinReader(bin)) {
            byte[] keyScratch = new byte[4096];
            while (r.ensure(headerBytes)) {
                final int klen = r.readInt();
                final long delta = isCounter ? r.readLong() : 0L;
                if (!r.ensure(klen)) {
                    throw new EOFException("Truncated bucket file " + bin);
                }
                if (klen > keyScratch.length) {
                    keyScratch = new byte[Math.max(klen, keyScratch.length * 2)];
                }
                System.arraycopy(r.buf(), r.pos(), keyScratch, 0, klen);
                r.skip(klen);
                final int b = splits.bucketOf(keyScratch, klen);
                final int need = headerBytes + klen;
                if (outPos[b] + need > outBufs[b].length) {
                    final int flushLen = outPos[b];
                    final int maxFrame = FastLz4.FRAME_HEADER_BYTES + Math.max(flushLen, FastLz4.maxCompressedLength(flushLen));
                    if (frameBuf.length < maxFrame) {
                        frameBuf = new byte[maxFrame];
                    }
                    final int frameLen = FastLz4.encodeFrame(outBufs[b], flushLen, frameBuf, lz4Hash);
                    outs[b].write(frameBuf, 0, frameLen);
                    subUncompressed[b] += flushLen;
                    outPos[b] = 0;
                    if (need > outBufs[b].length) {
                        outBufs[b] = new byte[Math.max(need, outBufs[b].length * 2)];
                    }
                }
                int p = outPos[b];
                INT_BE.set(outBufs[b], p, klen);
                p += 4;
                if (isCounter) {
                    LONG_BE.set(outBufs[b], p, delta);
                    p += 8;
                }
                System.arraycopy(keyScratch, 0, outBufs[b], p, klen);
                outPos[b] = p + klen;
            }
        } finally {
            for (int i = 0; i < actualWays; i++) {
                if (outPos[i] > 0) {
                    final int flushLen = outPos[i];
                    final int maxFrame = FastLz4.FRAME_HEADER_BYTES + Math.max(flushLen, FastLz4.maxCompressedLength(flushLen));
                    if (frameBuf.length < maxFrame) {
                        frameBuf = new byte[maxFrame];
                    }
                    final int frameLen = FastLz4.encodeFrame(outBufs[i], flushLen, frameBuf, lz4Hash);
                    outs[i].write(frameBuf, 0, frameLen);
                    subUncompressed[i] += flushLen;
                }
                outs[i].close();
            }
            Files.deleteIfExists(bin);
            uncompressedSizes.remove(bin);
        }
        final List<Path> nonEmpty = new ArrayList<>(actualWays);
        for (int i = 0; i < actualWays; i++) {
            if (subUncompressed[i] > 0L) {
                uncompressedSizes.put(subPaths[i], subUncompressed[i]);
                nonEmpty.add(subPaths[i]);
            } else {
                Files.deleteIfExists(subPaths[i]);
            }
        }
        return nonEmpty;
    }

    // ------------------------------------------------------------------ Step 3a: spo sort + s/sp/so emission

    private static boolean sortSpoAndEmitSubjectCounters(final RocksDatabase database, final Path bin, final Path sst,
            final Path tempDir, final String runPrefix, final byte[] emptyCellVal, final boolean statsOn,
            final boolean skipSubjectOnes, final byte[] visBytes, final BucketFiles evalBuckets,
            final SplitIndex evalSplits, final SortScratch sc,
            final Map<Path, Long> uncompressedSizes) throws IOException, RocksDBException {
        final long fileSize = uncompressedSize(bin, uncompressedSizes);
        if (fileSize == 0L) {
            return false;
        }
        if (fileSize > MAX_IN_MEMORY_BUCKET_BYTES) {
            return sortSpoExternalAndEmitSubjectCounters(database, bin, sst, tempDir, runPrefix, emptyCellVal,
                    statsOn, skipSubjectOnes, visBytes, evalBuckets, evalSplits, sc);
        }
        final byte[] arena = sc.readIntoArena(bin, (int) fileSize);
        final int n = sc.indexArena((int) fileSize, 4);
        if (n == 0) {
            return false;
        }
        final int[] offsets = sc.offsets;
        msdRadixSort(arena, offsets, sc.scratch, sc.countPool, 0, 0, n, 0, 4);

        final LocalBuffers evalBuf = statsOn ? new LocalBuffers(evalBuckets) : null;
        final SubjectCounterEmitter emitter = statsOn
                ? new SubjectCounterEmitter(skipSubjectOnes, visBytes, evalBuf, evalSplits) : null;

        long written = 0L;
        final ByteBuffer valBuf = sc.valBuf;
        try (EnvOptions env = new EnvOptions();
                Options opts = database.sstOptions();
                SstFileWriter writer = new SstFileWriter(env, opts)) {
            writer.open(sst.toString());
            int i = 0;
            while (i < n) {
                final int off = offsets[i];
                final int klen = (int) INT_BE.get(arena, off);
                final int kStart = off + 4;
                long dupCount = 1L;
                i++;
                while (i < n && keyEquals(arena, offsets[i], 4, kStart, klen)) {
                    dupCount++;
                    i++;
                }
                if (emitter != null) {
                    emitter.observe(arena, kStart, klen, dupCount);
                }
                final ByteBuffer keyBuf = sc.prepareKeyBuf(klen);
                keyBuf.put(arena, kStart, klen).flip();
                valBuf.position(0).limit(emptyCellVal.length);
                writer.put(keyBuf, valBuf);
                written++;
            }
            if (emitter != null) {
                emitter.finish();
                evalBuf.flushAll();
            }
            if (written > 0L) {
                writer.finish();
            }
        }
        if (written == 0L) {
            Files.deleteIfExists(sst);
            return false;
        }
        return true;
    }

    /**
     * Zero-allocation (for the 99.5% fast path) emitter of {@code s}, {@code sp}, and {@code so}
     * counters directly from a sorted {@code spo} arena.
     */
    private static final class SubjectCounterEmitter {
        private final boolean skipOnes;
        private final byte[] vis;
        private final LocalBuffers evalBuf;
        private final SplitIndex evalSplits;
        private final ScratchEncoder enc = new ScratchEncoder();

        private byte[] curS;
        private int curSLen;
        private long sAllCount;
        private Map<ByteSlice, Long> sGraphCounts;

        private byte[] curP;
        private int curPLen;
        private long spAllCount;
        private Map<ByteSlice, Long> spGraphCounts;

        // Per-subject raw object references pointing directly into arena (or decoded byte[] for typed literals).
        private byte[][] objBufs = new byte[64][];
        private int[] objOffs = new int[64];
        private int[] objLens = new int[64];
        private long[] objCounts = new long[64];
        private long[] objHashes = new long[64];
        private int objN;
        private boolean anyObjDupCount;
        private Map<ObjGraphKey, Long> subjObjGraphCounts;
        private boolean subjHasGraph;

        SubjectCounterEmitter(final boolean skipOnes, final byte[] vis, final LocalBuffers evalBuf,
                final SplitIndex evalSplits) {
            this.skipOnes = skipOnes;
            this.vis = vis;
            this.evalBuf = evalBuf;
            this.evalSplits = evalSplits;
        }

        void observe(final byte[] arena, final int kStart, final int kLen, final long count) {
            final int kEnd = kStart + kLen;
            final int sep1 = findSep00FF(arena, kStart, kEnd);
            final int pStart = sep1 + 2;
            final int sep2 = findSep00FF(arena, pStart, kEnd);
            final int oStart = sep2 + 2;
            final int rowEnd = findRowEnd0001(arena, oStart, kEnd);
            final int gStart = rowEnd + 2;
            int gEnd = gStart;
            while (gEnd < kEnd && arena[gEnd] != SEP_ZERO) {
                gEnd++;
            }
            final int sLen = sep1 - kStart;
            final int pLen = sep2 - pStart;
            final int gLen = gEnd - gStart;

            final boolean sameS = curS != null && curSLen == sLen
                    && Arrays.equals(curS, 0, curSLen, arena, kStart, kStart + sLen);
            if (!sameS) {
                flushSubject();
                curS = copyInto(curS, arena, kStart, sLen);
                curSLen = sLen;
                curP = copyInto(curP, arena, pStart, pLen);
                curPLen = pLen;
            } else {
                final boolean sameP = curPLen == pLen
                        && Arrays.equals(curP, 0, curPLen, arena, pStart, pStart + pLen);
                if (!sameP) {
                    flushPred();
                    curP = copyInto(curP, arena, pStart, pLen);
                    curPLen = pLen;
                }
            }

            sAllCount += count;
            spAllCount += count;
            if (gLen > 0) {
                subjHasGraph = true;
                final ByteSlice gSlice = new ByteSlice(Arrays.copyOfRange(arena, gStart, gEnd));
                if (sGraphCounts == null) {
                    sGraphCounts = new HashMap<>(4);
                }
                sGraphCounts.merge(gSlice, count, Long::sum);
                if (spGraphCounts == null) {
                    spGraphCounts = new HashMap<>(4);
                }
                spGraphCounts.merge(gSlice, count, Long::sum);
            }

            // Record object reference (zero copy into arena for IRI/plain string; decoded copy for typed literals).
            final byte[] oBuf;
            final int oOff;
            final int oLen;
            if (rowEnd - oStart >= 2 && arena[rowEnd - 2] == SEP_ONE
                    && (arena[rowEnd - 1] == (byte) RyaIRIResolver.URI_MARKER
                            || arena[rowEnd - 1] == (byte) RyaTypeResolverImpl.PLAIN_LITERAL_MARKER)
                    && !hasZero(arena, oStart, rowEnd - 2)) {
                oBuf = arena;
                oOff = oStart;
                oLen = (rowEnd - 2) - oStart;
            } else {
                oBuf = decodeObjectBytes(arena, oStart, rowEnd);
                oOff = 0;
                oLen = oBuf.length;
            }

            if (objN == objBufs.length) {
                final int next = objBufs.length * 2;
                objBufs = Arrays.copyOf(objBufs, next);
                objOffs = Arrays.copyOf(objOffs, next);
                objLens = Arrays.copyOf(objLens, next);
                objCounts = Arrays.copyOf(objCounts, next);
                objHashes = Arrays.copyOf(objHashes, next);
            }
            objBufs[objN] = oBuf;
            objOffs[objN] = oOff;
            objLens[objN] = oLen;
            objCounts[objN] = count;
            objHashes[objN] = EvalStatsMutations.hash(oBuf, oOff, oLen);
            objN++;
            if (count > 1L) {
                anyObjDupCount = true;
            }

            if (gLen > 0) {
                if (subjObjGraphCounts == null) {
                    subjObjGraphCounts = new HashMap<>(8);
                }
                final byte[] oCopy = oBuf == arena ? Arrays.copyOfRange(oBuf, oOff, oOff + oLen) : oBuf;
                subjObjGraphCounts.merge(
                        new ObjGraphKey(oCopy, Arrays.copyOfRange(arena, gStart, gEnd)), count, Long::sum);
            }
        }

        void finish() {
            flushSubject();
        }

        private void flushPred() {
            if (curS == null || spAllCount == 0L) {
                return;
            }
            if (!skipOnes || spAllCount > 1L) {
                emitPair(curS, 0, curSLen, curP, 0, curPLen, CF_SP, EMPTY, spAllCount);
            }
            if (spGraphCounts != null && !spGraphCounts.isEmpty()) {
                for (final Map.Entry<ByteSlice, Long> e : spGraphCounts.entrySet()) {
                    final long c = e.getValue();
                    if (!skipOnes || c > 1L) {
                        emitPair(curS, 0, curSLen, curP, 0, curPLen, CF_SP, e.getKey().bytes, c);
                    }
                }
                spGraphCounts.clear();
            }
            spAllCount = 0L;
        }

        private void flushSubject() {
            if (curS == null) {
                return;
            }
            flushPred();
            if (!skipOnes || sAllCount > 1L) {
                emitSingle(curS, curSLen, CF_S, EMPTY, sAllCount);
            }
            if (sGraphCounts != null && !sGraphCounts.isEmpty()) {
                for (final Map.Entry<ByteSlice, Long> e : sGraphCounts.entrySet()) {
                    final long c = e.getValue();
                    if (!skipOnes || c > 1L) {
                        emitSingle(curS, curSLen, CF_S, e.getKey().bytes, c);
                    }
                }
                sGraphCounts.clear();
            }

            // Emit so counters (zero-allocation fast path when skipOnes && all objects distinct).
            if (objN == 1) {
                if (!skipOnes || objCounts[0] > 1L) {
                    emitPair(curS, 0, curSLen, objBufs[0], objOffs[0], objLens[0], CF_SO, EMPTY, objCounts[0]);
                }
            } else if (objN > 1) {
                if (skipOnes && !anyObjDupCount && objN <= 32 && !hasHashCollision(objHashes, objN)) {
                    // All objects of this subject have distinct 64-bit hashes and count == 1 -> zero so emits!
                } else {
                    emitGroupedSo();
                }
            }
            if (subjHasGraph && subjObjGraphCounts != null && !subjObjGraphCounts.isEmpty()) {
                for (final Map.Entry<ObjGraphKey, Long> e : subjObjGraphCounts.entrySet()) {
                    final long c = e.getValue();
                    if (!skipOnes || c > 1L) {
                        final byte[] o = e.getKey().obj;
                        emitPair(curS, 0, curSLen, o, 0, o.length, CF_SO, e.getKey().graph, c);
                    }
                }
                subjObjGraphCounts.clear();
            }
            sAllCount = 0L;
            objN = 0;
            anyObjDupCount = false;
            subjHasGraph = false;
        }

        private static boolean hasHashCollision(final long[] hashes, final int n) {
            for (int i = 0; i < n; i++) {
                final long h = hashes[i];
                for (int j = i + 1; j < n; j++) {
                    if (hashes[j] == h) {
                        return true;
                    }
                }
            }
            return false;
        }

        private void emitGroupedSo() {
            // Group objects in [0..objN) using an open-addressing index table over objHashes (zero byte[] copies).
            int tableLen = 16;
            while (tableLen < objN * 2) {
                tableLen <<= 1;
            }
            final int mask = tableLen - 1;
            final int[] slots = new int[tableLen];
            final long[] mergedCounts = new long[objN];
            for (int idx = 0; idx < objN; idx++) {
                final long h = objHashes[idx];
                int pos = (int) h & mask;
                while (true) {
                    final int slot = slots[pos];
                    if (slot == 0) {
                        slots[pos] = idx + 1;
                        mergedCounts[idx] = objCounts[idx];
                        break;
                    }
                    final int rep = slot - 1;
                    if (objHashes[rep] == h && objLens[rep] == objLens[idx]
                            && Arrays.equals(objBufs[rep], objOffs[rep], objOffs[rep] + objLens[rep],
                                    objBufs[idx], objOffs[idx], objOffs[idx] + objLens[idx])) {
                        mergedCounts[rep] += objCounts[idx];
                        break;
                    }
                    pos = (pos + 1) & mask;
                }
            }
            for (int idx = 0; idx < objN; idx++) {
                final long c = mergedCounts[idx];
                if (c > 0L && (!skipOnes || c > 1L)) {
                    emitPair(curS, 0, curSLen, objBufs[idx], objOffs[idx], objLens[idx], CF_SO, EMPTY, c);
                }
            }
        }

        private void emitSingle(final byte[] rowBuf, final int rowLen, final byte[] family, final byte[] graph,
                final long sum) {
            final int len = enc.encodeCounterSingle(rowBuf, 0, rowLen, family, graph, vis);
            evalBuf.putCounter(evalSplits.bucketOf(enc.buf, len), enc.buf, len, sum);
        }

        private void emitPair(final byte[] a, final int aOff, final int aLen,
                final byte[] b, final int bOff, final int bLen,
                final byte[] family, final byte[] graph, final long sum) {
            final int len = enc.encodeCounterPair(a, aOff, aLen, b, bOff, bLen, family, graph, vis);
            evalBuf.putCounter(evalSplits.bucketOf(enc.buf, len), enc.buf, len, sum);
        }

        private static boolean hasZero(final byte[] a, final int from, final int to) {
            for (int i = from; i < to; i++) {
                if (a[i] == SEP_ZERO) {
                    return true;
                }
            }
            return false;
        }

        private static byte[] decodeObjectBytes(final byte[] arena, final int oStart, final int rowEnd) {
            final byte[] raw = unescape(arena, oStart, rowEnd);
            try {
                final RyaType rt = RyaContext.getInstance().deserialize(raw);
                return rt.getData().getBytes(StandardCharsets.UTF_8);
            } catch (final RyaTypeResolverException e) {
                throw new RyaDAOException(e);
            }
        }

        private static byte[] unescape(final byte[] arena, final int start, final int end) {
            int zeros = 0;
            for (int i = start; i < end; i++) {
                if (arena[i] == SEP_ZERO && i + 1 < end && arena[i + 1] == ESC_FF) {
                    zeros++;
                    i++;
                }
            }
            if (zeros == 0) {
                return Arrays.copyOfRange(arena, start, end);
            }
            final byte[] out = new byte[(end - start) - zeros];
            int p = 0;
            for (int i = start; i < end; i++) {
                if (arena[i] == SEP_ZERO && i + 1 < end && arena[i + 1] == ESC_FF) {
                    out[p++] = SEP_ZERO;
                    i++;
                } else {
                    out[p++] = arena[i];
                }
            }
            return out;
        }

        private static int findSep00FF(final byte[] a, final int from, final int end) {
            for (int i = from; i + 1 < end; i++) {
                if (a[i] == SEP_ZERO && a[i + 1] == ESC_FF) {
                    return i;
                }
            }
            throw new IllegalStateException("Malformed RocksCodec spo key: missing 00 FF delimiter");
        }

        private static int findRowEnd0001(final byte[] a, final int from, final int end) {
            for (int i = from; i + 1 < end; i++) {
                if (a[i] == SEP_ZERO && a[i + 1] == SEP_ONE) {
                    return i;
                }
            }
            throw new IllegalStateException("Malformed RocksCodec spo key: missing 00 01 row terminator");
        }

        private static byte[] copyInto(byte[] dst, final byte[] src, final int off, final int len) {
            if (dst == null || dst.length < len) {
                dst = new byte[Math.max(len, 64)];
            }
            System.arraycopy(src, off, dst, 0, len);
            return dst;
        }
    }

    private static final class ByteSlice {
        final byte[] bytes;
        final int hash;

        ByteSlice(final byte[] bytes) {
            this.bytes = bytes;
            this.hash = Arrays.hashCode(bytes);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof ByteSlice bs && Arrays.equals(bytes, bs.bytes);
        }
    }

    private static final class ObjGraphKey {
        final byte[] obj;
        final byte[] graph;
        final int hash;

        ObjGraphKey(final byte[] obj, final byte[] graph) {
            this.obj = obj;
            this.graph = graph;
            this.hash = 31 * Arrays.hashCode(obj) + Arrays.hashCode(graph);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof ObjGraphKey k && Arrays.equals(obj, k.obj) && Arrays.equals(graph, k.graph);
        }
    }

    // ------------------------------------------------------------------ Step 3b: in-memory & external sort + SST

    private static boolean sortInMemoryAndWriteSst(final RocksDatabase database, final Path bin, final int fileSize,
            final Path sst, final boolean isCounter, final boolean skipSubjectOnes, final byte[] emptyCellVal,
            final SortScratch sc) throws IOException, RocksDBException {
        final byte[] arena = sc.readIntoArena(bin, fileSize);
        final int headerBytes = isCounter ? 12 : 4;
        final int n = sc.indexArena(fileSize, headerBytes);
        if (n == 0) {
            return false;
        }
        final int[] offsets = sc.offsets;
        msdRadixSort(arena, offsets, sc.scratch, sc.countPool, 0, 0, n, 0, headerBytes);

        long written = 0L;
        final ByteBuffer valBuf = sc.valBuf;
        try (EnvOptions env = new EnvOptions();
                Options opts = database.sstOptions();
                SstFileWriter writer = new SstFileWriter(env, opts)) {
            writer.open(sst.toString());
            int i = 0;
            while (i < n) {
                final int off = offsets[i];
                final int klen = (int) INT_BE.get(arena, off);
                final int kStart = off + headerBytes;
                if (!isCounter) {
                    final ByteBuffer keyBuf = sc.prepareKeyBuf(klen);
                    keyBuf.put(arena, kStart, klen).flip();
                    valBuf.position(0).limit(emptyCellVal.length);
                    writer.put(keyBuf, valBuf);
                    written++;
                    i++;
                    while (i < n && keyEquals(arena, offsets[i], headerBytes, kStart, klen)) {
                        i++;
                    }
                } else {
                    long sum = (long) LONG_BE.get(arena, off + 4);
                    i++;
                    while (i < n && keyEquals(arena, offsets[i], headerBytes, kStart, klen)) {
                        sum += (long) LONG_BE.get(arena, offsets[i] + 4);
                        i++;
                    }
                    if (sum != 0L && !(skipSubjectOnes && sum == 1L && isSubjectCounterKey(arena, kStart, klen))) {
                        final byte[] key = Arrays.copyOfRange(arena, kStart, kStart + klen);
                        writer.merge(key, RocksCodec.counter(sum));
                        written++;
                    }
                }
            }
            if (written > 0L) {
                writer.finish();
            }
        }
        if (written == 0L) {
            Files.deleteIfExists(sst);
            return false;
        }
        return true;
    }

    private static boolean sortSpoExternalAndEmitSubjectCounters(final RocksDatabase database, final Path bin,
            final Path sst, final Path tempDir, final String runPrefix, final byte[] emptyCellVal,
            final boolean statsOn, final boolean skipSubjectOnes, final byte[] visBytes,
            final BucketFiles evalBuckets, final SplitIndex evalSplits, final SortScratch sc)
            throws IOException, RocksDBException {
        final List<Path> runs = buildSortedRuns(bin, tempDir, runPrefix, false, sc);
        if (runs.isEmpty()) {
            return false;
        }
        final List<RunReader> readers = new ArrayList<>(runs.size());
        final PriorityQueue<RunReader> heap = new PriorityQueue<>(
                Comparator.comparing(r -> r.key, Arrays::compareUnsigned));
        final LocalBuffers evalBuf = statsOn ? new LocalBuffers(evalBuckets) : null;
        final SubjectCounterEmitter emitter = statsOn
                ? new SubjectCounterEmitter(skipSubjectOnes, visBytes, evalBuf, evalSplits) : null;
        long written = 0L;
        try {
            for (final Path run : runs) {
                final RunReader r = new RunReader(run);
                readers.add(r);
                if (r.advance()) {
                    heap.add(r);
                }
            }
            try (EnvOptions env = new EnvOptions();
                    Options opts = database.sstOptions();
                    SstFileWriter writer = new SstFileWriter(env, opts)) {
                writer.open(sst.toString());
                while (!heap.isEmpty()) {
                    final RunReader head = heap.poll();
                    final byte[] key = head.key;
                    long count = head.delta;
                    if (head.advance()) {
                        heap.add(head);
                    }
                    while (!heap.isEmpty() && Arrays.equals(heap.peek().key, key)) {
                        final RunReader dup = heap.poll();
                        count += dup.delta;
                        if (dup.advance()) {
                            heap.add(dup);
                        }
                    }
                    if (emitter != null) {
                        emitter.observe(key, 0, key.length, count);
                    }
                    writer.put(key, emptyCellVal);
                    written++;
                }
                if (emitter != null) {
                    emitter.finish();
                    evalBuf.flushAll();
                }
                if (written > 0L) {
                    writer.finish();
                }
            }
        } finally {
            for (final RunReader r : readers) {
                r.close();
            }
            for (final Path run : runs) {
                Files.deleteIfExists(run);
            }
        }
        if (written == 0L) {
            Files.deleteIfExists(sst);
            return false;
        }
        return true;
    }

    private static boolean sortExternalAndWriteSst(final RocksDatabase database, final Path bin, final Path sst,
            final Path tempDir, final String runPrefix, final boolean isCounter, final boolean skipSubjectOnes,
            final byte[] emptyCellVal, final SortScratch sc) throws IOException, RocksDBException {
        final List<Path> runs = buildSortedRuns(bin, tempDir, runPrefix, isCounter, sc);
        if (runs.isEmpty()) {
            return false;
        }
        final List<RunReader> readers = new ArrayList<>(runs.size());
        final PriorityQueue<RunReader> heap = new PriorityQueue<>(
                Comparator.comparing(r -> r.key, Arrays::compareUnsigned));
        long written = 0L;
        try {
            for (final Path run : runs) {
                final RunReader r = new RunReader(run);
                readers.add(r);
                if (r.advance()) {
                    heap.add(r);
                }
            }
            try (EnvOptions env = new EnvOptions();
                    Options opts = database.sstOptions();
                    SstFileWriter writer = new SstFileWriter(env, opts)) {
                writer.open(sst.toString());
                while (!heap.isEmpty()) {
                    final RunReader head = heap.poll();
                    final byte[] key = head.key;
                    long sum = head.delta;
                    if (head.advance()) {
                        heap.add(head);
                    }
                    while (!heap.isEmpty() && Arrays.equals(heap.peek().key, key)) {
                        final RunReader dup = heap.poll();
                        sum += dup.delta;
                        if (dup.advance()) {
                            heap.add(dup);
                        }
                    }
                    if (!isCounter) {
                        writer.put(key, emptyCellVal);
                        written++;
                    } else if (sum != 0L && !(skipSubjectOnes && sum == 1L && isSubjectCounterKey(key, 0, key.length))) {
                        writer.merge(key, RocksCodec.counter(sum));
                        written++;
                    }
                }
                if (written > 0L) {
                    writer.finish();
                }
            }
        } finally {
            for (final RunReader r : readers) {
                r.close();
            }
            for (final Path run : runs) {
                Files.deleteIfExists(run);
            }
        }
        if (written == 0L) {
            Files.deleteIfExists(sst);
            return false;
        }
        return true;
    }

    private static List<Path> buildSortedRuns(final Path bin, final Path tempDir, final String runPrefix,
            final boolean isCounter, final SortScratch sc) throws IOException {
        final int headerBytes = isCounter ? 12 : 4;
        final List<Path> runs = new ArrayList<>();
        try (FastBinReader r = new FastBinReader(bin)) {
            final int chunkCap = (int) Math.min(128L << 20, MAX_IN_MEMORY_BUCKET_BYTES);
            if (sc.arena.length < chunkCap) {
                sc.arena = new byte[chunkCap];
            }
            int runIdx = 0;
            boolean eof = false;
            while (!eof) {
                int used = 0;
                int n = 0;
                while (used < chunkCap - (1 << 20)) {
                    if (!r.ensure(headerBytes)) {
                        eof = true;
                        break;
                    }
                    final int klen = r.readInt();
                    final long delta = isCounter ? r.readLong() : 0L;
                    if (!r.ensure(klen)) {
                        throw new EOFException("Truncated bucket file " + bin);
                    }
                    final int need = headerBytes + klen;
                    if (used + need > sc.arena.length) {
                        sc.arena = Arrays.copyOf(sc.arena, Math.max(sc.arena.length * 2, used + need));
                    }
                    if (n == sc.offsets.length) {
                        sc.offsets = Arrays.copyOf(sc.offsets, sc.offsets.length * 2);
                    }
                    sc.offsets[n++] = used;
                    INT_BE.set(sc.arena, used, klen);
                    if (isCounter) {
                        LONG_BE.set(sc.arena, used + 4, delta);
                    }
                    System.arraycopy(r.buf(), r.pos(), sc.arena, used + headerBytes, klen);
                    r.skip(klen);
                    used += need;
                }
                if (n == 0) {
                    break;
                }
                if (sc.scratch.length < n) {
                    sc.scratch = new int[Math.max(n, sc.scratch.length * 2)];
                }
                msdRadixSort(sc.arena, sc.offsets, sc.scratch, sc.countPool, 0, 0, n, 0, headerBytes);
                final Path runPath = tempDir.resolve(runPrefix + "-run-" + (runIdx++) + ".bin");
                try (DataOutputStream out = new DataOutputStream(
                        new BufferedOutputStream(Files.newOutputStream(runPath), 1 << 18))) {
                    int i = 0;
                    while (i < n) {
                        final int off = sc.offsets[i];
                        final int klen = (int) INT_BE.get(sc.arena, off);
                        final int kStart = off + headerBytes;
                        if (!isCounter) {
                            long dupCount = 1L;
                            i++;
                            while (i < n && keyEquals(sc.arena, sc.offsets[i], headerBytes, kStart, klen)) {
                                dupCount++;
                                i++;
                            }
                            out.writeInt(klen);
                            out.writeLong(dupCount);
                            out.write(sc.arena, kStart, klen);
                        } else {
                            long sum = (long) LONG_BE.get(sc.arena, off + 4);
                            i++;
                            while (i < n && keyEquals(sc.arena, sc.offsets[i], headerBytes, kStart, klen)) {
                                sum += (long) LONG_BE.get(sc.arena, sc.offsets[i] + 4);
                                i++;
                            }
                            if (sum != 0L) {
                                out.writeInt(klen);
                                out.writeLong(sum);
                                out.write(sc.arena, kStart, klen);
                            }
                        }
                    }
                }
                runs.add(runPath);
            }
        }
        return runs;
    }

    private static final class RunReader implements AutoCloseable {
        private final DataInputStream in;
        byte[] key;
        long delta;

        RunReader(final Path path) throws IOException {
            this.in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path), 1 << 16));
        }

        boolean advance() throws IOException {
            final int klen;
            try {
                klen = in.readInt();
            } catch (final EOFException e) {
                key = null;
                return false;
            }
            delta = in.readLong();
            key = in.readNBytes(klen);
            return true;
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /**
     * Whether a {@link RocksCodec}-encoded {@code eval} counter key with final global sum {@code 1}
     * can be omitted when loading into an empty store (O57). The planner treats any missing counter
     * as {@code 1}, so omitting sole-cell 1-counters for {@code s}, {@code sp}, {@code so},
     * {@code o}, and non-{@code rdf:type} {@code po} shrinks {@code eval} by ~75-85% with zero
     * query-plan change. {@code p}, {@code rdf:type} {@code po} (used by {@code GraphSizes}),
     * {@code t} (datatype markers), and {@code h} (value histograms) are always retained.
     */
    private static boolean isSubjectCounterKey(final byte[] buf, final int start, final int len) {
        int i = start + len - 1;
        while (i >= start && buf[i] != 0) {
            i--;
        }
        i--;
        while (i >= start && buf[i] != 0) {
            i--;
        }
        final int famEnd = i;
        i--;
        while (i >= start && buf[i] != 0) {
            i--;
        }
        final int famStart = i + 2;
        final int famLen = famEnd - famStart;
        if (famLen == 1) {
            final byte f = buf[famStart];
            return f == 's' || f == 'o';
        }
        if (famLen == 2) {
            final byte f0 = buf[famStart];
            final byte f1 = buf[famStart + 1];
            if (f0 == 's' && (f1 == 'p' || f1 == 'o')) {
                return true;
            }
            if (f0 == 'p' && f1 == 'o') {
                // Keep all rdf:type po counters so GraphSizes.classSizes remains exact even for singleton classes.
                final int rowLen = i - start;
                if (rowLen >= RDF_TYPE_ROW_PREFIX.length
                        && Arrays.equals(buf, start, start + RDF_TYPE_ROW_PREFIX.length,
                                RDF_TYPE_ROW_PREFIX, 0, RDF_TYPE_ROW_PREFIX.length)) {
                    return false;
                }
                return true;
            }
        }
        return false;
    }

    private static Path writeGraphsSst(final RocksDatabase database, final Path sst, final Set<String> graphs,
            final byte[] vis, final byte[] emptyCellVal) throws RocksDBException {
        final List<byte[]> keys = new ArrayList<>(graphs.size());
        for (final String g : graphs) {
            keys.add(RocksCodec.key(g.getBytes(StandardCharsets.UTF_8), GRAPH_CF, EMPTY, vis));
        }
        keys.sort(Arrays::compareUnsigned);
        try (EnvOptions env = new EnvOptions();
                Options opts = database.sstOptions();
                SstFileWriter writer = new SstFileWriter(env, opts)) {
            writer.open(sst.toString());
            for (final byte[] key : keys) {
                writer.put(key, emptyCellVal);
            }
            writer.finish();
        }
        return sst;
    }

    private static final Object INGEST_LOCK = new Object();

    private static void ingestTable(final RocksDatabase database, final String table, final List<Path> ssts)
            throws RocksDBException {
        final List<String> paths = new ArrayList<>(ssts.size());
        for (final Path p : ssts) {
            if (p != null && Files.exists(p)) {
                paths.add(p.toString());
            }
        }
        if (paths.isEmpty()) {
            return;
        }
        // Serialize ingestExternalFile across column families: at 1B+ scale, concurrent multi-CF
        // ingestions with thousands of SSTs can race inside RocksDB's MANIFEST VersionEdit commit.
        synchronized (INGEST_LOCK) {
            try (IngestExternalFileOptions opts = new IngestExternalFileOptions()
                    .setMoveFiles(true)
                    .setAllowGlobalSeqNo(true)) {
                database.db().ingestExternalFile(database.family(table), paths, opts);
            }
        }
    }

    // ------------------------------------------------------------------ Hybrid SIMD LCP + MSD radix + 3-way quicksort

    private static void msdRadixSort(final byte[] arena, final int[] offsets, final int[] scratch,
            final int[][] countPool, final int level, final int from, final int to, int depth, final int headerBytes) {
        final int n = to - from;
        if (n <= 48) {
            insertionSort(arena, offsets, from, to, depth, headerBytes);
            return;
        }
        if (n <= 384 || level >= countPool.length) {
            threeWayQuicksort(arena, offsets, from, to - 1, depth, headerBytes);
            return;
        }
        final int firstOff = offsets[from];
        final int firstStart = firstOff + headerBytes;
        int lcp = (int) INT_BE.get(arena, firstOff) - depth;
        if (lcp > 0) {
            final int lastOff = offsets[to - 1];
            final int midOff = offsets[from + (n >>> 1)];
            lcp = commonPrefix(arena, firstStart + depth, lcp,
                    midOff + headerBytes + depth, (int) INT_BE.get(arena, midOff) - depth);
            if (lcp > 0) {
                lcp = commonPrefix(arena, firstStart + depth, lcp,
                        lastOff + headerBytes + depth, (int) INT_BE.get(arena, lastOff) - depth);
            }
            for (int i = from + 1; i < to && lcp > 0; i++) {
                final int off = offsets[i];
                lcp = commonPrefix(arena, firstStart + depth, lcp,
                        off + headerBytes + depth, (int) INT_BE.get(arena, off) - depth);
            }
            depth += lcp;
        }

        int[] count = countPool[level];
        if (count == null) {
            count = new int[258];
            countPool[level] = count;
        } else {
            Arrays.fill(count, 0);
        }
        for (int i = from; i < to; i++) {
            final int off = offsets[i];
            final int klen = (int) INT_BE.get(arena, off);
            final int c = depth < klen ? (arena[off + headerBytes + depth] & 0xFF) + 1 : 0;
            count[c + 1]++;
        }
        for (int r = 0; r < 257; r++) {
            count[r + 1] += count[r];
        }
        for (int i = from; i < to; i++) {
            final int off = offsets[i];
            final int klen = (int) INT_BE.get(arena, off);
            final int c = depth < klen ? (arena[off + headerBytes + depth] & 0xFF) + 1 : 0;
            scratch[from + count[c]++] = off;
        }
        System.arraycopy(scratch, from, offsets, from, n);

        for (int r = 1; r <= 256; r++) {
            final int subFrom = from + count[r - 1];
            final int subTo = from + count[r];
            if (subTo - subFrom > 1) {
                msdRadixSort(arena, offsets, scratch, countPool, level + 1, subFrom, subTo, depth + 1, headerBytes);
            }
        }
    }

    private static int commonPrefix(final byte[] arena, final int aStart, final int aLen,
            final int bStart, final int bLen) {
        if (bLen <= 0) {
            return 0;
        }
        final int avail = Math.min(aLen, bLen);
        final int m = Arrays.mismatch(arena, aStart, aStart + avail, arena, bStart, bStart + avail);
        return m < 0 ? avail : m;
    }

    private static void threeWayQuicksort(final byte[] arena, final int[] offsets, int lo, int hi,
            int depth, final int headerBytes) {
        while (hi - lo >= 32) {
            final int mid = (lo + hi) >>> 1;
            final int cLo = charAt(arena, offsets[lo], depth, headerBytes);
            final int cMid = charAt(arena, offsets[mid], depth, headerBytes);
            final int cHi = charAt(arena, offsets[hi], depth, headerBytes);
            if ((cMid < cLo) ^ (cMid < cHi)) {
                swap(offsets, lo, mid);
            } else if ((cHi < cLo) ^ (cHi < cMid)) {
                swap(offsets, lo, hi);
            }
            final int v = charAt(arena, offsets[lo], depth, headerBytes);
            int lt = lo;
            int gt = hi;
            int i = lo + 1;
            while (i <= gt) {
                final int t = charAt(arena, offsets[i], depth, headerBytes);
                if (t < v) {
                    swap(offsets, lt++, i++);
                } else if (t > v) {
                    swap(offsets, i, gt--);
                } else {
                    i++;
                }
            }
            if (lt - 1 > lo) {
                threeWayQuicksort(arena, offsets, lo, lt - 1, depth, headerBytes);
            }
            if (hi > gt + 1) {
                threeWayQuicksort(arena, offsets, gt + 1, hi, depth, headerBytes);
            }
            if (v < 0) {
                return;
            }
            lo = lt;
            hi = gt;
            depth++;
        }
        if (hi > lo) {
            insertionSort(arena, offsets, lo, hi + 1, depth, headerBytes);
        }
    }

    private static int charAt(final byte[] arena, final int off, final int depth, final int headerBytes) {
        final int klen = (int) INT_BE.get(arena, off);
        return depth < klen ? (arena[off + headerBytes + depth] & 0xFF) : -1;
    }

    private static void swap(final int[] a, final int i, final int j) {
        final int tmp = a[i];
        a[i] = a[j];
        a[j] = tmp;
    }

    private static void insertionSort(final byte[] arena, final int[] offsets, final int from, final int to,
            final int depth, final int headerBytes) {
        for (int i = from + 1; i < to; i++) {
            final int cur = offsets[i];
            final int curLen = (int) INT_BE.get(arena, cur);
            final int curStart = cur + headerBytes;
            final int curSkip = Math.min(depth, curLen);
            int j = i - 1;
            while (j >= from) {
                final int prev = offsets[j];
                final int prevLen = (int) INT_BE.get(arena, prev);
                final int prevStart = prev + headerBytes;
                final int prevSkip = Math.min(depth, prevLen);
                final int cmp = Arrays.compareUnsigned(
                        arena, prevStart + prevSkip, prevStart + prevLen,
                        arena, curStart + curSkip, curStart + curLen);
                if (cmp <= 0) {
                    break;
                }
                offsets[j + 1] = prev;
                j--;
            }
            offsets[j + 1] = cur;
        }
    }

    private static boolean keyEquals(final byte[] arena, final int offB, final int headerBytes,
            final int startA, final int lenA) {
        final int lenB = (int) INT_BE.get(arena, offB);
        if (lenA != lenB) {
            return false;
        }
        return Arrays.equals(arena, startA, startA + lenA, arena, offB + headerBytes, offB + headerBytes + lenB);
    }

    private static boolean hasAnyKey(final RocksDatabase database, final String table) {
        try (var it = database.db().newIterator(database.family(table))) {
            it.seekToFirst();
            return it.isValid();
        }
    }

    private static void deleteRecursively(final Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (final Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (final IOException ignored) {
        }
    }
}
