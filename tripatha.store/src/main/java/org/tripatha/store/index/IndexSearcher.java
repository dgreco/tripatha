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
package org.tripatha.store.index;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.vocabulary.GEO;

import org.slf4j.LoggerFactory;

import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.index.geo.GeoCells;
import org.tripatha.store.index.geo.GeoRegion;
import org.tripatha.store.index.text.TextCandidates;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * Runs an {@link IndexQuery} and returns the stored statements it points to.
 * <p>
 * Index entries are only candidates. Each one is resolved by reading the statement tables with
 * the query's own configuration (authorizations, TTL, …), so results are exactly the stored
 * cells the user can see, once each, as a plain statement lookup would return them. An index
 * entry left behind by a failure costs a lookup and returns nothing.
 * <p>
 * Text queries: operand sizes are estimated by reading up to {@value #PROBE_LIMIT} entries; a
 * word with more is sized by its posting count when the store's counts are complete
 * ({@link TextCounts}, ARCH.md 20.3.8, O6), so the rarer of two common words drives. Large
 * {@code AND} words within the backend's merge ratio ({@code query.join.mergeratio} /
 * {@code Capabilities.lookupCost()}) are intersected by a streaming sorted merge with zero
 * point lookups (ARCH.md 20.3.11, O43); more skewed operands are verified in growing chunks.
 * Candidate resolution sorts each batch by {@code (subject, predicate)} for table locality,
 * grows batch size from {@value #FIRST_RESOLVE_CHUNK} to {@value #MAX_RESOLVE_CHUNK}, spreads
 * large batches across {@code query.join.lookupthreads}, and overlaps the next batch ahead of
 * evaluation when {@code query.join.prefetchahead} is on. Results are produced lazily, so
 * {@code LIMIT} and {@code ASK} stop early.
 */
public final class IndexSearcher {
    /** Entries read per operand to estimate its size; smaller operands are kept in memory. */
    static final int PROBE_LIMIT = 1000;
    /** Candidates checked against the other operands of an AND on the first batch, doubling to {@value #MAX_VERIFY_CHUNK}. */
    static final int VERIFY_CHUNK = 1000;
    static final int MAX_VERIFY_CHUNK = 4000;
    /** Candidates resolved against spo on the first batch, growing 4× up to {@value #MAX_RESOLVE_CHUNK}. */
    static final int FIRST_RESOLVE_CHUNK = 256;
    static final int MAX_RESOLVE_CHUNK = 16384;
    private static final AtomicLong SEARCHES = new AtomicLong();

    private static final ExecutorService LOOKUP_THREADS = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "tripatha-index-lookup");
        t.setDaemon(true);
        return t;
    });
    private static final ExecutorService AHEAD_THREADS = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "tripatha-index-prefetch");
        t.setDaemon(true);
        return t;
    });

    private static final Comparator<RyaStatement> BY_SUBJECT_PREDICATE = (a, b) -> {
        final int c = a.getSubject().getData().compareTo(b.getSubject().getData());
        return c != 0 ? c : a.getPredicate().getData().compareTo(b.getPredicate().getData());
    };

    private final RyaStoreDAO dao;

    public IndexSearcher(final RyaStoreDAO dao) {
        this.dao = dao;
    }

    /** How many index searches have run in this JVM (lets tests check that the index was used). */
    public static long getSearchCount() {
        return SEARCHES.get();
    }

    /**
     * Stored statements whose object the index lists as a candidate for {@code query}.
     *
     * @param predicate only statements with this predicate; null for any
     * @param graphs only these graphs ({@code ""} is the default graph); null for every graph
     * @param conf the query's configuration (its authorizations are used for every read)
     */
    public CloseableIteration<RyaStatement> search(final IndexQuery query, final String predicate,
            final Collection<String> graphs, final StoreRdfConfiguration conf) {
        SEARCHES.incrementAndGet();
        return new Search(query, predicate, graphs, conf);
    }

    /** One search: owns its scanners and closes them when the results are closed. */
    private final class Search extends LookAheadIteration<RyaStatement> {
        private final Store store = dao.getStore();
        private final String table;
        private final Auths auths;
        private final String predicate;
        private final Collection<String> graphs;
        private final StoreRdfConfiguration conf;
        private final int lookupThreads;
        private final int lookupThreadKeys;
        private final boolean prefetchAhead;
        private final double mergeRatio;
        private final int mergeSlices;
        private final Set<AutoCloseable> openScanners = ConcurrentHashMap.newKeySet();
        private final Map<TextCandidates, Leaf> leaves = new HashMap<>();
        private final boolean preserveVisibility;
        private final long textLimit;
        private final Iterator<DocKey> candidates;
        private final Iterator<RyaStatement> covering;
        private volatile boolean closed;
        private int resolveChunkSize = FIRST_RESOLVE_CHUNK;
        private boolean exhausted;
        private final AtomicReference<FutureTask<List<RyaStatement>>> ahead = new AtomicReference<>();
        private Iterator<RyaStatement> resolved = Collections.emptyIterator();

        Search(final IndexQuery query, final String predicate, final Collection<String> graphs,
                final StoreRdfConfiguration conf) {
            this.table = dao.getIndexCatalog().table(query.type());
            this.auths = conf.getStoreAuths();
            this.predicate = predicate;
            this.graphs = graphs;
            this.conf = conf;
            this.lookupThreads = conf.get(RdfCloudTripleStoreConfiguration.CONF_JOIN_LOOKUP_THREADS) != null
                    ? conf.getJoinLookupThreads() : Math.max(1, store.capabilities().lookupThreads());
            this.lookupThreadKeys = conf.getJoinLookupThreadKeys();
            this.prefetchAhead = conf.get(RdfCloudTripleStoreConfiguration.CONF_JOIN_PREFETCH_AHEAD) != null
                    ? conf.isJoinPrefetchAhead() : store.capabilities().lookupThreads() > 1;
            this.mergeRatio = conf.get(RdfCloudTripleStoreConfiguration.CONF_JOIN_MERGE_RATIO) != null
                    ? conf.getJoinMergeRatio() : store.capabilities().lookupCost();
            this.mergeSlices = conf.get(RdfCloudTripleStoreConfiguration.CONF_JOIN_MERGE_SLICES) != null
                    ? conf.getJoinMergeSlices() : Math.max(conf.getJoinMergeSlices(), lookupThreads);
            this.textLimit = query instanceof IndexQuery.Text t ? t.limit() : -1L;
            if (graphs != null && graphs.isEmpty()) {
                this.preserveVisibility = false;
                this.candidates = Collections.emptyIterator();
                this.covering = null;
                this.exhausted = true;
            } else if (query instanceof IndexQuery.Geo g && conf.getTtl() == null) {
                this.preserveVisibility = false;
                this.candidates = Collections.emptyIterator();
                this.covering = geoCovering(g.region());
                this.exhausted = true;
            } else if (query instanceof IndexQuery.Text t && t.syntheticMatch() != null
                    && conf.getTtl() == null) {
                this.preserveVisibility = !Auths.NONE.equals(auths);
                this.candidates = Collections.emptyIterator();
                this.covering = textCovering(t.candidates(), t.syntheticMatch());
                this.exhausted = true;
            } else {
                this.preserveVisibility = false;
                this.covering = null;
                this.candidates = switch (query) {
                    case IndexQuery.Text t -> stream(t.candidates());
                    case IndexQuery.Geo g -> geo(g.region());
                };
            }
        }

        @Override
        protected RyaStatement getNextElement() {
            if (covering != null) {
                return !closed && covering.hasNext() ? covering.next() : null;
            }
            while (!resolved.hasNext()) {
                if (closed) {
                    return null;
                }
                final List<RyaStatement> batch;
                final FutureTask<List<RyaStatement>> nextTask = ahead.getAndSet(null);
                if (nextTask != null) {
                    batch = awaitAhead(nextTask);
                } else {
                    if (exhausted || !candidates.hasNext()) {
                        exhausted = true;
                        return null;
                    }
                    batch = resolveNextChunk();
                }
                if (batch == null) {
                    return null;
                }
                resolved = batch.iterator();
                if (prefetchAhead && !exhausted && !closed) {
                    startAhead();
                }
            }
            return resolved.next();
        }

        private void startAhead() {
            final Trace trace = StoreTrace.current();
            final FutureTask<List<RyaStatement>> task = new FutureTask<>(() -> {
                try (StoreTrace.Scope joined = StoreTrace.join(trace, "index prefetch ahead")) {
                    if (closed || !candidates.hasNext()) {
                        exhausted = true;
                        return null;
                    }
                    return resolveNextChunk();
                }
            });
            ahead.set(task);
            if (closed) {
                ahead.compareAndSet(task, null);
                task.cancel(false);
                return;
            }
            try {
                AHEAD_THREADS.execute(task);
            } catch (final RuntimeException e) {
                ahead.compareAndSet(task, null);
                task.cancel(false);
                throw e;
            }
        }

        private List<RyaStatement> awaitAhead(final FutureTask<List<RyaStatement>> task) {
            boolean interrupted = false;
            try {
                while (true) {
                    try {
                        return task.get();
                    } catch (final InterruptedException e) {
                        interrupted = true;
                    } catch (final ExecutionException e) {
                        final Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException r) {
                            throw r;
                        }
                        if (cause instanceof Error err) {
                            throw err;
                        }
                        throw new RyaDAOException(cause);
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        protected void handleClose() {
            closed = true;
            closeTracked();
            final FutureTask<List<RyaStatement>> task = ahead.getAndSet(null);
            if (task != null) {
                boolean interrupted = false;
                try {
                    while (true) {
                        try {
                            task.get();
                            break;
                        } catch (final InterruptedException e) {
                            interrupted = true;
                        } catch (final ExecutionException | CancellationException ignored) {
                            break;
                        }
                    }
                } finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            closeTracked();
        }

        private void closeTracked() {
            for (final AutoCloseable s : List.copyOf(openScanners)) {
                if (openScanners.remove(s)) {
                    try {
                        s.close();
                    } catch (final Exception ignored) {
                    }
                }
            }
        }

        private <T extends AutoCloseable> T track(final T scanner) {
            openScanners.add(scanner);
            if (closed && openScanners.remove(scanner)) {
                try {
                    scanner.close();
                } catch (final Exception ignored) {
                }
            }
            return scanner;
        }

        private void untrackAndClose(final AutoCloseable scanner) {
            openScanners.remove(scanner);
            try {
                scanner.close();
            } catch (final Exception ignored) {
            }
        }

        /**
         * Reads the stored cells for the next chunk of candidates and keeps the ones they point to.
         * Patterns are sorted by {@code (subject, predicate)} for {@code spo} locality and resolved
         * in parallel slices when the batch is large enough.
         */
        private List<RyaStatement> resolveNextChunk() {
            final int target = resolveChunkSize;
            final Set<DocKey> wanted = new HashSet<>(Math.min(target * 2, 32768));
            final Set<String> seenPairs = new HashSet<>(Math.min(target * 2, 32768));
            final List<RyaStatement> patterns = new ArrayList<>(Math.min(target, 16384));
            while (wanted.size() < target && !closed && candidates.hasNext()) {
                final DocKey doc = candidates.next();
                if (wanted.add(doc) && seenPairs.add(doc.subject() + IndexKeys.SEP + doc.predicate())) {
                    patterns.add(new RyaStatement(new RyaIRI(doc.subject()), new RyaIRI(doc.predicate()), null));
                }
            }
            if (wanted.size() < target) {
                exhausted = true;
            } else {
                resolveChunkSize = Math.min(MAX_RESOLVE_CHUNK, target * 4);
            }
            if (patterns.isEmpty() || closed) {
                return List.of();
            }
            if (patterns.size() > 1) {
                patterns.sort(BY_SUBJECT_PREDICATE);
            }
            final int count = wanted.size();
            final int chunks = Math.min(lookupThreads, Math.max(1, patterns.size() / lookupThreadKeys));
            if (chunks <= 1) {
                return resolveSlice(patterns, wanted, count);
            }
            return resolveInChunks(patterns, wanted, chunks);
        }

        private List<RyaStatement> resolveSlice(final List<RyaStatement> patterns, final Set<DocKey> wanted,
                final int candidateCount) {
            final List<RyaStatement> found = new ArrayList<>(Math.min(candidateCount, patterns.size()));
            final MessageDigest sha = IndexKeys.sha256();
            final StoreTrace.Reason why = StoreTrace.reason(() -> "index hits: read " + candidateCount + " candidate"
                    + (candidateCount == 1 ? "" : "s") + " from spo");
            CloseableIteration<RyaStatement> cells = null;
            try (why) {
                cells = track(dao.getQueryEngine().batchQuery(patterns, conf));
                while (!closed && cells.hasNext()) {
                    final RyaStatement st = cells.next();
                    if (wanted.contains(IndexKeys.docKey(st, sha))) {
                        found.add(st);
                    }
                }
            } finally {
                if (cells != null) {
                    untrackAndClose(cells);
                }
            }
            return found;
        }

        private List<RyaStatement> resolveInChunks(final List<RyaStatement> patterns, final Set<DocKey> wanted,
                final int chunks) {
            @SuppressWarnings("unchecked")
            final List<RyaStatement>[] parts = new List[chunks];
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch done = new CountDownLatch(chunks - 1);
            final Trace trace = StoreTrace.current();
            final String why = trace == null ? "" : trace.reason();
            for (int c = 1; c < chunks; c++) {
                final int part = c;
                final List<RyaStatement> slice = patterns.subList(c * patterns.size() / chunks,
                        (c + 1) * patterns.size() / chunks);
                final String reason = (why.isEmpty() ? "" : why + " › ") + "index hits part " + (c + 1) + " of " + chunks;
                try {
                    LOOKUP_THREADS.execute(() -> {
                        try (StoreTrace.Scope joined = StoreTrace.join(trace, reason)) {
                            if (!closed) {
                                parts[part] = resolveSlice(slice, wanted, slice.size());
                            }
                        } catch (final Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            done.countDown();
                        }
                    });
                } catch (final RuntimeException e) {
                    failure.compareAndSet(null, e);
                    done.countDown();
                }
            }
            try {
                final List<RyaStatement> first = patterns.subList(0, patterns.size() / chunks);
                if (!closed) {
                    parts[0] = resolveSlice(first, wanted, first.size());
                }
            } catch (final Throwable t) {
                failure.compareAndSet(null, t);
            } finally {
                awaitUninterruptibly(done);
            }
            rethrow(failure.get());
            int total = 0;
            for (final List<RyaStatement> part : parts) {
                if (part != null) {
                    total += part.size();
                }
            }
            final List<RyaStatement> merged = new ArrayList<>(total);
            for (final List<RyaStatement> part : parts) {
                if (part != null) {
                    merged.addAll(part);
                }
            }
            return merged;
        }

        // ---- geo ----

        private Iterator<DocKey> geo(final GeoRegion region) {
            final CellScanner scanner = openGeoScanner(region);
            return scanner == null ? Collections.emptyIterator() : distinct(docKeys(scanner, true));
        }

        /**
         * Covering geo scan (ARCH.md 20.3.11, O66b): cells carrying an inline WKT literal value are
         * returned directly without {@code spo} point lookups. Plain {@code POINT} geometries live
         * in a single level-{@value GeoCells#MAX_LEVEL} cell so they need no deduplication set;
         * multi-cell geometries deduplicate by {@code (DocKey, visibility)}. Any cell with an empty
         * value (WKT above {@link GeoIndex#MAX_INLINE_WKT_BYTES} or a legacy entry) falls back to
         * batched {@code spo} resolution once the geo scan finishes.
         */
        private Iterator<RyaStatement> geoCovering(final GeoRegion region) {
            final CellScanner scanner = openGeoScanner(region);
            if (scanner == null) {
                return Collections.emptyIterator();
            }
            final Set<VisibleDoc> seenMulti = new HashSet<>();
            final Set<DocKey> fallbackWanted = new LinkedHashSet<>();
            return new Iterator<>() {
                private RyaStatement next;
                private Iterator<RyaStatement> fallbackResolved;

                @Override
                public boolean hasNext() {
                    if (next != null) {
                        return true;
                    }
                    while (!closed && fallbackResolved == null && scanner.hasNext()) {
                        final Cell cell = scanner.next();
                        final DocKey doc = IndexKeys.docKey(cell, null);
                        if (predicate != null && !predicate.equals(doc.predicate())) {
                            continue;
                        }
                        final byte[] val = cell.value();
                        if (val.length == 0) {
                            fallbackWanted.add(doc);
                            continue;
                        }
                        if (!isSingleCellPoint(cell.row(), val)
                                && !seenMulti.add(new VisibleDoc(doc, cell.visibility()))) {
                            continue;
                        }
                        final String wkt = new String(val, StandardCharsets.UTF_8);
                        final RyaStatement st = new RyaStatement(
                                new RyaIRI(doc.subject()),
                                new RyaIRI(doc.predicate()),
                                new RyaType(GEO.WKT_LITERAL, wkt),
                                doc.graph().isEmpty() ? null : new RyaIRI(doc.graph()));
                        if (!doc.qualifier().isEmpty()) {
                            st.setQualifer(doc.qualifier());
                        }
                        st.setColumnVisibility(cell.visibility());
                        st.setTimestamp(cell.timestamp());
                        next = st;
                        return true;
                    }
                    if (fallbackResolved == null) {
                        untrackAndClose(scanner);
                        if (closed || fallbackWanted.isEmpty()) {
                            fallbackResolved = Collections.emptyIterator();
                        } else {
                            fallbackResolved = resolveAll(fallbackWanted).iterator();
                            fallbackWanted.clear();
                        }
                    }
                    if (!closed && fallbackResolved.hasNext()) {
                        next = fallbackResolved.next();
                        return true;
                    }
                    return false;
                }

                @Override
                public RyaStatement next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    final RyaStatement st = next;
                    next = null;
                    return st;
                }
            };
        }

        private CellScanner openGeoScanner(final GeoRegion region) {
            final List<KeyRange> ranges = new ArrayList<>();
            for (final String cell : region.prefixes()) {
                ranges.add(IndexKeys.prefixRange(cell));
            }
            for (final String cell : region.exactCells()) {
                ranges.add(IndexKeys.termRange(cell, predicate));
            }
            if (ranges.isEmpty()) {
                return null;
            }
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "geo index: " + region.prefixes().size()
                    + " cells covering the region, " + region.exactCells().size() + " coarser cells")) {
                return batchScanner(KeyRange.mergeOverlapping(ranges));
            }
        }

        private List<RyaStatement> resolveAll(final Set<DocKey> wanted) {
            final Set<String> seenPairs = new HashSet<>(wanted.size() * 2);
            final List<RyaStatement> patterns = new ArrayList<>(wanted.size());
            for (final DocKey doc : wanted) {
                if (seenPairs.add(doc.subject() + IndexKeys.SEP + doc.predicate())) {
                    patterns.add(new RyaStatement(new RyaIRI(doc.subject()), new RyaIRI(doc.predicate()), null));
                }
            }
            if (patterns.isEmpty() || closed) {
                return List.of();
            }
            if (patterns.size() > 1) {
                patterns.sort(BY_SUBJECT_PREDICATE);
            }
            final int chunks = Math.min(lookupThreads, Math.max(1, patterns.size() / lookupThreadKeys));
            return chunks <= 1 ? resolveSlice(patterns, wanted, wanted.size()) : resolveInChunks(patterns, wanted, chunks);
        }

        // ---- text ----

        /**
         * Covering text scan for exact queries whose object variable is unused outside
         * {@code text:matches} (ARCH.md 20.3.11, O66c): emits synthetic statements directly from
         * the index's {@link DocKey} stream with zero {@code spo} point lookups.
         */
        private Iterator<RyaStatement> textCovering(final TextCandidates root, final String syntheticMatch) {
            final Iterator<DocKey> docs = stream(root);
            final RyaType syntheticObj = new RyaType(syntheticMatch);
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return !closed && docs.hasNext();
                }

                @Override
                public RyaStatement next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    final DocKey doc = docs.next();
                    final RyaStatement st = new RyaStatement(
                            new RyaIRI(doc.subject()),
                            new RyaIRI(doc.predicate()),
                            syntheticObj,
                            doc.graph().isEmpty() ? null : new RyaIRI(doc.graph()));
                    if (!doc.qualifier().isEmpty()) {
                        st.setQualifer(doc.qualifier());
                    }
                    if (!doc.visibility().isEmpty()) {
                        st.setColumnVisibility(doc.visibility().getBytes(StandardCharsets.ISO_8859_1));
                    }
                    return st;
                }
            };
        }

        private Iterator<DocKey> stream(final TextCandidates node) {
            return switch (node) {
                case TextCandidates.Word w -> leaf(w).stream();
                case TextCandidates.Start s -> leaf(s).stream();
                case TextCandidates.AnyOf o -> distinct(concat(o.operands().stream().map(this::stream).toList()));
                case TextCandidates.AllOf a -> intersect(a);
            };
        }

        private double estimate(final TextCandidates node) {
            return switch (node) {
                case TextCandidates.Word w -> leaf(w).estimate();
                case TextCandidates.Start s -> leaf(s).estimate();
                case TextCandidates.AnyOf o -> o.operands().stream().mapToDouble(this::estimate).sum();
                case TextCandidates.AllOf a -> a.operands().stream().mapToDouble(this::estimate).min().orElse(0);
            };
        }

        private static int rank(final TextCandidates node) {
            return switch (node) {
                case TextCandidates.Word w -> 0;
                case TextCandidates.AllOf a -> 1;
                case TextCandidates.AnyOf o -> 2;
                case TextCandidates.Start s -> 3;
            };
        }

        private Iterator<DocKey> intersect(final TextCandidates.AllOf and) {
            final List<TextCandidates> operands = new ArrayList<>(and.operands());
            operands.sort(Comparator.comparingDouble(this::estimate).thenComparingInt(Search::rank));
            final TextCandidates first = operands.get(0);
            final List<TextCandidates.Word> merged = new ArrayList<>();
            final List<TextCandidates> others = new ArrayList<>();
            double driverEst = Double.NaN;
            if (first instanceof TextCandidates.Word driverWord && !leaf(driverWord).isSmall() && mergeRatio > 0) {
                driverEst = leaf(driverWord).estimate();
                for (int i = 1; i < operands.size(); i++) {
                    final TextCandidates op = operands.get(i);
                    if (op instanceof TextCandidates.Word w && !leaf(w).isSmall()) {
                        final double otherEst = leaf(w).estimate();
                        if (Double.isFinite(driverEst) && Double.isFinite(otherEst)
                                && otherEst <= mergeRatio * driverEst) {
                            merged.add(w);
                            continue;
                        }
                    }
                    others.add(op);
                }
            } else {
                others.addAll(operands.subList(1, operands.size()));
            }
            final Iterator<DocKey> driver;
            if (merged.isEmpty()) {
                driver = stream(first);
            } else {
                // O66d: for small enclosing LIMITs, a single sorted-merge stream stops at the exact
                // LIMIT match instead of opening 16 parallel slice scanners across all servers.
                final boolean sliceForLimit = textLimit < 0 || textLimit > conf.getJoinMergeSingle();
                final List<byte[]> bounds = predicate != null
                        && !Boolean.TRUE.equals(conf.isPrefixRowsWithHash())
                        && mergeSlices > 1
                        && sliceForLimit
                        && driverEst >= conf.getJoinMergeSingle()
                        ? dao.subjectBoundaries(mergeSlices) : List.of();
                if (!bounds.isEmpty()) {
                    final List<String> words = new ArrayList<>(merged.size() + 1);
                    words.add(((TextCandidates.Word) first).word());
                    for (final TextCandidates.Word w : merged) {
                        words.add(w.word());
                    }
                    driver = mergeSortedSliced(words, bounds);
                } else {
                    final List<Iterator<DocKey>> streams = new ArrayList<>(merged.size() + 1);
                    streams.add(leaf(first).stream());
                    for (final TextCandidates.Word w : merged) {
                        streams.add(leaf(w).stream());
                    }
                    StoreTrace.note("text index", () -> "sorted merge of " + streams.size() + " words (ratio <= " + mergeRatio + ")");
                    driver = mergeSorted(streams);
                }
            }
            if (others.isEmpty()) {
                return driver;
            }
            return new Iterator<>() {
                private Iterator<DocKey> chunk = Collections.emptyIterator();
                private int chunkSize = VERIFY_CHUNK;

                @Override
                public boolean hasNext() {
                    while (!chunk.hasNext() && !closed && driver.hasNext()) {
                        final int limit = chunkSize;
                        Set<DocKey> keep = new LinkedHashSet<>();
                        while (keep.size() < limit && !closed && driver.hasNext()) {
                            keep.add(driver.next());
                        }
                        if (keep.size() >= limit) {
                            chunkSize = Math.min(MAX_VERIFY_CHUNK, limit * 2);
                        }
                        for (final TextCandidates other : others) {
                            if (keep.isEmpty() || closed) {
                                break;
                            }
                            keep = verify(other, keep);
                        }
                        chunk = keep.iterator();
                    }
                    return chunk.hasNext();
                }

                @Override
                public DocKey next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    return chunk.next();
                }
            };
        }

        /** The documents of {@code docs} that satisfy {@code node} (or may: large prefixes pass). */
        private Set<DocKey> verify(final TextCandidates node, final Set<DocKey> docs) {
            return switch (node) {
                case TextCandidates.Word w -> {
                    final Leaf leaf = leaf(w);
                    yield leaf.isSmall() ? retain(docs, leaf.entries) : probe(w.word(), docs);
                }
                case TextCandidates.Start s -> {
                    final Leaf leaf = leaf(s);
                    yield leaf.isSmall() ? retain(docs, leaf.entries) : docs;
                }
                case TextCandidates.AllOf a -> {
                    Set<DocKey> keep = docs;
                    for (final TextCandidates operand : a.operands()) {
                        if (keep.isEmpty()) {
                            break;
                        }
                        keep = verify(operand, keep);
                    }
                    yield keep;
                }
                case TextCandidates.AnyOf o -> {
                    final Set<DocKey> any = new LinkedHashSet<>();
                    for (final TextCandidates operand : o.operands()) {
                        any.addAll(verify(operand, docs));
                        if (any.size() == docs.size()) {
                            break;
                        }
                    }
                    yield any;
                }
            };
        }

        private static Set<DocKey> retain(final Set<DocKey> docs, final Set<DocKey> allowed) {
            final Set<DocKey> keep = new LinkedHashSet<>();
            for (final DocKey d : docs) {
                if (allowed.contains(d)) {
                    keep.add(d);
                }
            }
            return keep;
        }

        /** Which of {@code docs} have an entry for {@code word}: one exact-key lookup each. */
        private Set<DocKey> probe(final String word, final Set<DocKey> docs) {
            final List<KeyRange> ranges = new ArrayList<>(docs.size());
            for (final DocKey d : docs) {
                ranges.add(IndexKeys.entryRange(word, d));
            }
            // Accumulo and HBase parallelize batchScan internally using spec.threads(); RocksDB
            // runs one native iterator per batchScan, so split ranges across lookupThreads there.
            final int chunks = "rocksdb".equals(store.backend())
                    ? Math.min(lookupThreads, Math.max(1, ranges.size() / lookupThreadKeys)) : 1;
            if (chunks <= 1) {
                return retain(docs, probeSlice(word, ranges));
            }
            final Set<DocKey> present = ConcurrentHashMap.newKeySet(docs.size());
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch done = new CountDownLatch(chunks - 1);
            final Trace trace = StoreTrace.current();
            final String why = trace == null ? "" : trace.reason();
            for (int c = 1; c < chunks; c++) {
                final List<KeyRange> slice = ranges.subList(c * ranges.size() / chunks,
                        (c + 1) * ranges.size() / chunks);
                final String reason = (why.isEmpty() ? "" : why + " › ") + "text probe part " + (c + 1) + " of " + chunks;
                try {
                    LOOKUP_THREADS.execute(() -> {
                        try (StoreTrace.Scope joined = StoreTrace.join(trace, reason)) {
                            if (!closed) {
                                present.addAll(probeSlice(word, slice));
                            }
                        } catch (final Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            done.countDown();
                        }
                    });
                } catch (final RuntimeException e) {
                    failure.compareAndSet(null, e);
                    done.countDown();
                }
            }
            try {
                if (!closed) {
                    present.addAll(probeSlice(word, ranges.subList(0, ranges.size() / chunks)));
                }
            } catch (final Throwable t) {
                failure.compareAndSet(null, t);
            } finally {
                awaitUninterruptibly(done);
            }
            rethrow(failure.get());
            return retain(docs, present);
        }

        /**
         * Parallel subject-sliced sorted merge of {@code words} over {@code spo}'s split points
         * (ARCH.md 20.3.11, O66a). Every slice's scanners are opened on the query thread so
         * {@link StoreTrace} records them and {@link #handleClose()} can close them safely from any
         * thread; each slice runs {@link #mergeSorted} on a worker thread and feeds chunks to a
         * shared bounded queue.
         */
        private Iterator<DocKey> mergeSortedSliced(final List<String> words, final List<byte[]> bounds) {
            final int sliceCount = bounds.size() + 1;
            final List<List<CellScanner>> sliceScanners = new ArrayList<>(sliceCount);
            boolean opened = false;
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "text index: sorted merge of " + words.size()
                    + " words in " + sliceCount + " slices (ratio <= " + mergeRatio + ")")) {
                for (int i = 0; i < sliceCount; i++) {
                    final byte[] from = i == 0 ? null : bounds.get(i - 1);
                    final byte[] to = i == bounds.size() ? null : bounds.get(i);
                    final List<CellScanner> scanners = new ArrayList<>(words.size());
                    sliceScanners.add(scanners);
                    for (final String w : words) {
                        scanners.add(scanner(IndexKeys.termSubjectRange(w, predicate, from, to)));
                    }
                }
                opened = true;
            } finally {
                if (!opened) {
                    for (final List<CellScanner> scanners : sliceScanners) {
                        for (final CellScanner sc : scanners) {
                            untrackAndClose(sc);
                        }
                    }
                }
            }
            // All slices feed one shared bounded queue so every tserver stays busy concurrently
            // during both the text merge and the spo resolution chunks that follow.
            final ArrayBlockingQueue<List<DocKey>> queue = new ArrayBlockingQueue<>(8 * sliceCount);
            final AtomicBoolean stopped = new AtomicBoolean();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Runnable stopQueue = () -> {
                if (stopped.compareAndSet(false, true)) {
                    queue.clear();
                    queue.offer(List.of());
                }
            };
            track(stopQueue::run);
            for (final List<CellScanner> scanners : sliceScanners) {
                try {
                    LOOKUP_THREADS.execute(() -> runMergeSlice(scanners, queue, stopped, failure, stopQueue));
                } catch (final RuntimeException e) {
                    for (final CellScanner sc : scanners) {
                        untrackAndClose(sc);
                    }
                    failure.compareAndSet(null, e);
                    stopQueue.run();
                }
            }
            return new Iterator<>() {
                private int remaining = sliceCount;
                private List<DocKey> chunk = List.of();
                private int index;
                private DocKey next;

                @Override
                public boolean hasNext() {
                    if (next != null) {
                        return true;
                    }
                    while (!closed && !stopped.get()) {
                        if (index < chunk.size()) {
                            next = chunk.get(index++);
                            return true;
                        }
                        if (remaining == 0) {
                            return false;
                        }
                        try {
                            chunk = queue.take();
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            stopQueue.run();
                            throw new RyaDAOException("Interrupted waiting for text merge slice", e);
                        }
                        index = 0;
                        if (chunk.isEmpty()) {
                            remaining--;
                        }
                    }
                    rethrow(failure.get());
                    return false;
                }

                @Override
                public DocKey next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    final DocKey d = next;
                    next = null;
                    return d;
                }
            };
        }

        private void runMergeSlice(final List<CellScanner> scanners, final ArrayBlockingQueue<List<DocKey>> queue,
                final AtomicBoolean stopped, final AtomicReference<Throwable> failure, final Runnable stopQueue) {
            try {
                final List<Iterator<DocKey>> streams = new ArrayList<>(scanners.size());
                for (final CellScanner sc : scanners) {
                    streams.add(withoutAdjacentRepeats(docKeys(sc, false)));
                }
                final Iterator<DocKey> merged = mergeSorted(streams);
                int chunkSize = 32;
                List<DocKey> batch = new ArrayList<>(chunkSize);
                while (!closed && !stopped.get() && merged.hasNext()) {
                    batch.add(merged.next());
                    if (batch.size() >= chunkSize) {
                        offerChunk(queue, stopped, batch);
                        chunkSize = Math.min(1024, chunkSize * 2);
                        batch = new ArrayList<>(chunkSize);
                    }
                }
                if (!batch.isEmpty() && !closed && !stopped.get()) {
                    offerChunk(queue, stopped, batch);
                }
                offerChunk(queue, stopped, List.of());
            } catch (final Throwable t) {
                if (!closed && !stopped.get()) {
                    failure.compareAndSet(null, t);
                    stopQueue.run();
                }
            } finally {
                for (final CellScanner sc : scanners) {
                    untrackAndClose(sc);
                }
            }
        }

        private void offerChunk(final ArrayBlockingQueue<List<DocKey>> queue, final AtomicBoolean stopped,
                final List<DocKey> batch) throws InterruptedException {
            while (!closed && !stopped.get() && !queue.offer(batch, 50, TimeUnit.MILLISECONDS)) {
                // Keep checking closed/stopped so a full queue never traps a worker after close.
            }
        }

        private Set<DocKey> probeSlice(final String word, final List<KeyRange> ranges) {
            final Set<DocKey> present = new HashSet<>(ranges.size());
            final StoreTrace.Reason why = StoreTrace.reason(() -> "text index: check " + ranges.size() + " candidate"
                    + (ranges.size() == 1 ? "" : "s") + " for the word '" + word + "'");
            CellScanner scanner = null;
            try (why) {
                scanner = track(store.batchScan(table, ranges, spec().threads(lookupThreads).build()));
                while (!closed && scanner.hasNext()) {
                    present.add(IndexKeys.docKey(scanner.next(), null, preserveVisibility));
                }
            } catch (final RyaDAOException e) {
                throw e;
            } catch (final Exception e) {
                throw new RyaDAOException(e);
            } finally {
                if (scanner != null) {
                    untrackAndClose(scanner);
                }
            }
            return present;
        }

        private Leaf leaf(final TextCandidates node) {
            return leaves.computeIfAbsent(node, Leaf::new);
        }

        /** One word or prefix: its entries, kept in memory when there are few of them. */
        private final class Leaf {
            private final KeyRange range;
            private final boolean prefix;
            private final String label;
            /** The word, or null for a prefix. */
            private final String word;
            private Set<DocKey> entries;
            private boolean probed;
            private double counted = Double.NaN;

            Leaf(final TextCandidates node) {
                if (node instanceof TextCandidates.Word w) {
                    this.range = IndexKeys.termRange(w.word(), predicate);
                    this.label = "the word '" + w.word() + "'";
                    this.prefix = false;
                    this.word = w.word();
                } else {
                    this.range = IndexKeys.prefixRange(((TextCandidates.Start) node).prefix());
                    this.label = "words starting with '" + ((TextCandidates.Start) node).prefix() + "'";
                    this.prefix = true;
                    this.word = null;
                }
            }

            boolean isSmall() {
                probe();
                return entries != null;
            }

            /**
             * The entries a probe found; past the probe's limit the word's posting count when the
             * counts are complete, or else infinity (every large operand alike).
             */
            double estimate() {
                if (isSmall()) {
                    return entries.size();
                }
                if (Double.isNaN(counted)) {
                    final String counts = word == null || !conf.isTextCounts() ? null : dao.getIndexCatalog().textCounts();
                    if (counts == null) {
                        counted = Double.POSITIVE_INFINITY;
                    } else {
                        try (StoreTrace.Reason why = StoreTrace.reason(() -> "text index: count " + label + " (its counter)")) {
                            // At least past the probe: counts drift, and a stale low one must not beat a small operand.
                            counted = Math.max(PROBE_LIMIT + 1, TextCounts.count(store, counts, word, predicate, auths));
                        } catch (final RuntimeException e) {
                            // A planning hint must not fail the query: an account that may not read the counts
                            // (an Accumulo grant per table) plans as without them.
                            LoggerFactory.getLogger(IndexSearcher.class).debug("Could not read the counts of {}", label, e);
                            counted = Double.POSITIVE_INFINITY;
                        }
                    }
                }
                return counted;
            }

            Iterator<DocKey> stream() {
                return isSmall() ? entries.iterator() : scan();
            }

            private void probe() {
                if (probed) {
                    return;
                }
                probed = true;
                final Set<DocKey> seen = new LinkedHashSet<>();
                CellScanner scanner = null;
                try (StoreTrace.Reason why = StoreTrace.reason(() -> "text index: size up " + label
                        + " (read at most " + (PROBE_LIMIT + 1) + " entries)")) {
                    scanner = track(store.scan(table, range, spec().build()));
                    final Iterator<DocKey> it = docKeys(scanner, prefix);
                    while (!closed && it.hasNext() && seen.size() <= PROBE_LIMIT) {
                        seen.add(it.next());
                    }
                    if (!closed && seen.size() <= PROBE_LIMIT) {
                        entries = seen;
                    }
                } catch (final RyaDAOException e) {
                    throw e;
                } catch (final Exception e) {
                    throw new RyaDAOException(e);
                } finally {
                    if (scanner != null) {
                        untrackAndClose(scanner);
                    }
                }
            }

            private Iterator<DocKey> scan() {
                final CellScanner scanner;
                try (StoreTrace.Reason why = StoreTrace.reason(() -> "text index: stream " + label)) {
                    scanner = scanner(range);
                }
                final Iterator<DocKey> keys = docKeys(scanner, prefix);
                // Entries of one word that differ only in visibility are adjacent; a prefix spans words.
                return prefix ? distinct(keys) : withoutAdjacentRepeats(keys);
            }
        }

        // ---- plumbing ----

        private CellScanner scanner(final KeyRange range) {
            return track(store.scan(table, range, spec().build()));
        }

        private CellScanner batchScanner(final List<KeyRange> ranges) {
            return track(store.batchScan(table, ranges, spec().threads(lookupThreads).build()));
        }

        /** The query's labels, and only the asked-for graphs (column families). */
        private ScanSpec.Builder spec() {
            final ScanSpec.Builder spec = ScanSpec.builder(auths).snapshot(conf.getReadSnapshot());
            if (graphs != null) {
                for (final String g : graphs) {
                    spec.family(g.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
            }
            return spec;
        }

        /** Index entries as document keys, dropping other predicates when the range can't. */
        private Iterator<DocKey> docKeys(final Iterator<Cell> entries, final boolean checkPredicate) {
            final String known = !checkPredicate ? predicate : null;
            return new Iterator<>() {
                private DocKey next;

                @Override
                public boolean hasNext() {
                    while (next == null && !closed && entries.hasNext()) {
                        final DocKey d = IndexKeys.docKey(entries.next(), known, preserveVisibility);
                        if (!checkPredicate || predicate == null || predicate.equals(d.predicate())) {
                            next = d;
                        }
                    }
                    return next != null;
                }

                @Override
                public DocKey next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    final DocKey d = next;
                    next = null;
                    return d;
                }
            };
        }
    }

    /**
     * Streaming sorted intersection of {@code DocKey} iterators that are each in strict ascending
     * {@link IndexKeys#compareDocKey} order (as every single-word {@link IndexKeys#termRange} scan
     * wrapped in {@link #withoutAdjacentRepeats} is).
     */
    static Iterator<DocKey> mergeSorted(final List<Iterator<DocKey>> streams) {
        if (streams.isEmpty()) {
            return Collections.emptyIterator();
        }
        if (streams.size() == 1) {
            return streams.get(0);
        }
        final int n = streams.size();
        final DocKey[] heads = new DocKey[n];
        for (int i = 0; i < n; i++) {
            if (!streams.get(i).hasNext()) {
                return Collections.emptyIterator();
            }
            heads[i] = streams.get(i).next();
        }
        return new Iterator<>() {
            private DocKey next;
            private boolean done;

            @Override
            public boolean hasNext() {
                if (next != null) {
                    return true;
                }
                if (done) {
                    return false;
                }
                DocKey target = heads[0];
                int i = 1;
                while (i < n) {
                    final int cmp = IndexKeys.compareDocKey(heads[i], target);
                    if (cmp == 0) {
                        i++;
                    } else if (cmp < 0) {
                        final Iterator<DocKey> it = streams.get(i);
                        while (true) {
                            if (!it.hasNext()) {
                                done = true;
                                return false;
                            }
                            heads[i] = it.next();
                            final int c = IndexKeys.compareDocKey(heads[i], target);
                            if (c == 0) {
                                i++;
                                break;
                            }
                            if (c > 0) {
                                target = heads[i];
                                i = 0;
                                break;
                            }
                        }
                    } else {
                        target = heads[i];
                        i = 0;
                    }
                }
                next = target;
                for (int k = 0; k < n; k++) {
                    if (streams.get(k).hasNext()) {
                        heads[k] = streams.get(k).next();
                    } else {
                        done = true;
                    }
                }
                return true;
            }

            @Override
            public DocKey next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                final DocKey d = next;
                next = null;
                return d;
            }
        };
    }

    private static boolean isSingleCellPoint(final byte[] row, final byte[] wkt) {
        final int pointTokenLen = 1 + GeoCells.MAX_LEVEL;
        if (row.length <= pointTokenLen || row[pointTokenLen] != 0 || wkt.length < 6) {
            return false;
        }
        return (wkt[0] | 32) == 'p' && (wkt[1] | 32) == 'o' && (wkt[2] | 32) == 'i'
                && (wkt[3] | 32) == 'n' && (wkt[4] | 32) == 't'
                && (wkt[5] == '(' || wkt[5] == ' ');
    }

    private static final class VisibleDoc {
        private final DocKey doc;
        private final byte[] visibility;
        private final int hash;

        VisibleDoc(final DocKey doc, final byte[] visibility) {
            this.doc = doc;
            this.visibility = visibility;
            this.hash = 31 * doc.hashCode() + Arrays.hashCode(visibility);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(final Object o) {
            return this == o || o instanceof VisibleDoc other
                    && hash == other.hash && doc.equals(other.doc) && Arrays.equals(visibility, other.visibility);
        }
    }

    private static void awaitUninterruptibly(final CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    latch.await();
                    return;
                } catch (final InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void rethrow(final Throwable failed) {
        if (failed instanceof RuntimeException e) {
            throw e;
        }
        if (failed instanceof Error e) {
            throw e;
        }
        if (failed != null) {
            throw new RyaDAOException(failed);
        }
    }

    private static Iterator<DocKey> distinct(final Iterator<DocKey> in) {
        final Set<DocKey> seen = new HashSet<>();
        return filter(in, seen::add);
    }

    private static Iterator<DocKey> withoutAdjacentRepeats(final Iterator<DocKey> in) {
        final DocKey[] last = new DocKey[1];
        return filter(in, d -> {
            final boolean fresh = !d.equals(last[0]);
            last[0] = d;
            return fresh;
        });
    }

    private static Iterator<DocKey> filter(final Iterator<DocKey> in, final java.util.function.Predicate<DocKey> keep) {
        return new Iterator<>() {
            private DocKey next;

            @Override
            public boolean hasNext() {
                while (next == null && in.hasNext()) {
                    final DocKey d = in.next();
                    if (keep.test(d)) {
                        next = d;
                    }
                }
                return next != null;
            }

            @Override
            public DocKey next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                final DocKey d = next;
                next = null;
                return d;
            }
        };
    }

    private static Iterator<DocKey> concat(final List<Iterator<DocKey>> parts) {
        final Iterator<Iterator<DocKey>> outer = parts.iterator();
        return new Iterator<>() {
            private Iterator<DocKey> current = Collections.emptyIterator();

            @Override
            public boolean hasNext() {
                while (!current.hasNext() && outer.hasNext()) {
                    current = outer.next();
                }
                return current.hasNext();
            }

            @Override
            public DocKey next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return current.next();
            }
        };
    }
}
