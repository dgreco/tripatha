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
package org.tripatha.rdftriplestore.evaluation;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * Feeds the driver rows of an {@link EntityChain}: before handing on a window of rows, it
 * fetches every lookup the chain's patterns will make for them in one batch, so the joins and
 * OPTIONALs above find their statements in memory.
 *
 * <p>A window's statements are released when the next window is read. The links above are
 * nested loops ({@code JoinIterator}, {@code LeftJoinIterator}) that ask for the next driver row
 * only once they are done with the current one, so by then every lookup for the window has been
 * made. A lookup that is not in memory goes to the store: prefetching can cost time, never
 * change results.
 *
 * <p>Windows start small, so a query that stops early fetches little, and double up to the join
 * batch size. A window whose statements would pass {@code query.join.prefetchlimit} is halved
 * and fetched again; a single row that is still too large is left to the store.
 *
 * <p>With {@code query.join.prefetchahead} (ARCH.md 20.2.4, O16), from the second window on, the
 * next window's rows are read from the driver as soon as the current window is handed on, and
 * their keys are built and their lookups fetched on another thread while the current window is
 * joined. Only the query thread holds a batch: it takes the next window's statements when the
 * current one is used up, and a fetch too large to hold falls back to the halving above. A query
 * that stops in its first window fetches no more than before; at most two windows are in memory.
 * Closing the step waits for a fetch still running, so none outlives the query.
 */
final class EntityPrefetchStep implements QueryEvaluationStep {
    /** Threads fetching windows ahead: daemons, kept a minute when idle. */
    private static final ExecutorService AHEAD_THREADS = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "tripatha-prefetch-ahead");
        t.setDaemon(true);
        return t;
    });

    private final QueryEvaluationStep driver;
    private final List<StatementPattern> patterns;
    private final BatchedJoinStep.LookupExtractor[] extractors;
    private final boolean[] innerJoin;
    /** Leading prefix of cheap selective inner-join filters eligible for two-stage prefetch (O59). */
    private final int stagePrefix;
    private final StoreTripleSource<?> source;
    private final JoinWindow sizes;

    EntityPrefetchStep(final QueryEvaluationStep driver, final List<StatementPattern> patterns,
            final boolean[] innerJoin, final StoreTripleSource<?> source, final JoinWindow sizes,
            final QueryEvaluationContext context) {
        this.driver = driver;
        this.patterns = patterns;
        this.extractors = new BatchedJoinStep.LookupExtractor[patterns.size()];
        for (int i = 0; i < patterns.size(); i++) {
            this.extractors[i] = new BatchedJoinStep.LookupExtractor(patterns.get(i), context);
        }
        this.innerJoin = innerJoin;
        int prefix = 0;
        while (prefix < extractors.length && innerJoin[prefix] && extractors[prefix].isStageFilter()) {
            prefix++;
        }
        // When every pattern in a multi-pattern chain is an inner-join filter (e.g. observedProperty
        // + rdf:type), stage the first selective filter ahead of the remaining filters on local
        // stores (O59b). On distributed stores (lookupCost > 10), same-subject keys share one
        // RFile/HFile block, so a second sequential round trip hurts wall latency.
        this.stagePrefix = prefix < extractors.length ? prefix
                : (extractors.length > 1 && source.lookupCost() <= 10 ? 1 : 0);
        this.source = source;
        this.sizes = sizes;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        return new PrefetchingIteration(driver.evaluate(bindings));
    }

    private final class PrefetchingIteration extends LookAheadIteration<BindingSet> {
        private final CloseableIteration<BindingSet> rows;
        /** Rows read from the driver and not fetched for yet. */
        private final Deque<BindingSet> pending = new ArrayDeque<>();
        /** Rows whose lookups are in memory, to hand on. */
        private final Deque<BindingSet> ready = new ArrayDeque<>();
        private int window = sizes.first();
        private final AtomicReference<StoreTripleSource<?>.Prefetch> prefetch = new AtomicReference<>();
        private final boolean fetchAheadOn = source.getConf().isJoinPrefetchAhead();
        /** Windows handed on so far: fetching ahead starts once the first one is used up. */
        private int windows;
        /** The next window, being fetched on another thread; null when none is. */
        private final AtomicReference<Ahead> ahead = new AtomicReference<>();
        /** Adaptive two-stage selective filter prefetch (O59); self-disables when survival >= 75%. */
        private volatile boolean stagingEnabled = stagePrefix > 0;
        private volatile boolean closed;

        PrefetchingIteration(final CloseableIteration<BindingSet> rows) {
            this.rows = rows;
        }

        @Override
        protected BindingSet getNextElement() {
            if (closed) {
                return null;
            }
            if (ready.isEmpty()) {
                release();
                if (closed) {
                    return null;
                }
                final Ahead nextAhead = ahead.getAndSet(null);
                if (nextAhead != null) {
                    takeAhead(nextAhead);
                } else {
                    while (pending.size() < window && !closed && rows.hasNext()) {
                        pending.add(rows.next());
                    }
                    if (closed || pending.isEmpty()) {
                        return null;
                    }
                    fetchAhead();
                }
                windows++;
                if (fetchAheadOn && windows >= 2 && pending.isEmpty() && !closed) {
                    startAhead();
                }
            }
            return closed ? null : ready.poll();
        }

        /**
         * Reads the next window's rows from the driver, here, and fetches their lookups on another
         * thread, under this query's trace. Its result is held only when this window is used up.
         */
        private void startAhead() {
            final List<BindingSet> next = new ArrayList<>(window);
            while (next.size() < window && !closed && rows.hasNext()) {
                next.add(rows.next());
            }
            if (closed || next.isEmpty()) {
                return;
            }
            final Trace trace = StoreTrace.current();
            final String why = trace == null ? "" : trace.reason();
            final String reason = (why.isEmpty() ? "" : why + " › ") + "the next window, fetched on a thread of its own";
            final FutureTask<Fetched> task = new FutureTask<>(() -> {
                try (StoreTrace.Scope joined = StoreTrace.join(trace, reason)) {
                    if (closed) {
                        return new Fetched(null, false);
                    }
                    return fetchWindow(next);
                }
            });
            final Ahead created = new Ahead(next, task);
            ahead.set(created);
            if (closed) {
                ahead.compareAndSet(created, null);
                task.cancel(false);
                return;
            }
            try {
                AHEAD_THREADS.execute(task);
            } catch (final RuntimeException e) {
                ahead.compareAndSet(created, null);
                task.cancel(false);
                throw e;
            }
        }

        /** Hands on the next window fetched ahead: its statements held, or its rows fetched here if they were too many to hold. */
        private void takeAhead(final Ahead a) {
            final Fetched result = a.await();
            if (closed) {
                return;
            }
            if (result.overflow()) {
                pending.addAll(a.rows());
                fetchAhead();
                return;
            }
            setPrefetch(result.batch() == null ? null : source.hold(result.batch()));
            ready.addAll(a.rows());
            window = sizes.grow(a.rows().size());
        }

        /** Fetches for all pending rows, or for as large a first part of them as fits, and readies those rows. */
        private void fetchAhead() {
            int n = pending.size();
            while (!closed) {
                final List<BindingSet> head = head(n);
                final Fetched res = fetchWindow(head);
                final StoreTripleSource<?>.Prefetch fetched = res.overflow() ? source.hold(null)
                        : (res.batch() == null ? null : source.hold(res.batch()));
                if (fetched == null || !fetched.isOverflow() || n == 1) {
                    setPrefetch(fetched);
                    for (int i = 0; i < n; i++) {
                        ready.add(pending.poll());
                    }
                    window = fetched != null && fetched.isOverflow() ? 1 : sizes.grow(n);
                    return;
                }
                n /= 2;
            }
        }

        /**
         * Fetches lookups for {@code rows}, staging leading selective inner-join filters
         * ({@link #stagePrefix}) ahead of sibling patterns when they prune at least 25% of rows (O59).
         */
        private Fetched fetchWindow(final List<BindingSet> rows) {
            if (stagingEnabled && rows.size() >= 16) {
                final Set<LookupKey> stageKeys = LinkedHashSet.newLinkedHashSet(rows.size() * stagePrefix);
                final Set<LookupKey> stageCounted = LinkedHashSet.newLinkedHashSet(rows.size() * stagePrefix);
                final boolean filterAdaptive = source.hasAdaptiveTables();
                for (final BindingSet row : rows) {
                    if (filterAdaptive && failsInnerAdaptive(row)) {
                        continue;
                    }
                    for (int i = 0; i < stagePrefix; i++) {
                        extractors[i].addKey(row, stageKeys, stageCounted, true);
                    }
                }
                final StoreTripleSource.Batch stageBatch;
                if (stageKeys.isEmpty() && stageCounted.isEmpty()) {
                    stageBatch = new StoreTripleSource.Batch(java.util.Map.of(), java.util.Map.of());
                } else {
                    stageBatch = source.fetch(stageKeys, stageCounted, () -> "entity prefetch (stage 1 filter): "
                            + (stageKeys.size() + stageCounted.size()) + " lookups for " + rows.size() + " rows");
                    if (stageBatch == null) {
                        return new Fetched(null, true);
                    }
                }
                final List<BindingSet> survivors = new ArrayList<>(rows.size());
                for (final BindingSet row : rows) {
                    if (survivesStage(row, stageBatch)) {
                        survivors.add(row);
                    }
                }
                if (survivors.size() * 4 >= rows.size() * 3) {
                    stagingEnabled = false;
                }
                if (survivors.isEmpty()) {
                    return new Fetched(stageBatch, false);
                }
                final int restPatterns = extractors.length - stagePrefix;
                final Set<LookupKey> restKeys = LinkedHashSet.newLinkedHashSet(survivors.size() * restPatterns);
                final Set<LookupKey> restCounted = LinkedHashSet.newLinkedHashSet(survivors.size());
                final boolean filterAdaptiveRest = source.hasAdaptiveTables();
                for (final BindingSet row : survivors) {
                    if (filterAdaptiveRest && failsInnerAdaptive(row)) {
                        continue;
                    }
                    for (int i = stagePrefix; i < extractors.length; i++) {
                        extractors[i].addKey(row, restKeys, restCounted, true);
                    }
                }
                if (restKeys.isEmpty() && restCounted.isEmpty()) {
                    return new Fetched(stageBatch, false);
                }
                final StoreTripleSource.Batch restBatch = source.fetch(restKeys, restCounted,
                        () -> "entity prefetch (stage 2): " + (restKeys.size() + restCounted.size())
                                + " lookups for " + survivors.size() + "/" + rows.size() + " surviving rows");
                if (restBatch == null) {
                    return new Fetched(null, true);
                }
                return new Fetched(stageBatch.merge(restBatch), false);
            }
            final Set<LookupKey> keys = LinkedHashSet.newLinkedHashSet(rows.size() * patterns.size());
            final Set<LookupKey> counted = LinkedHashSet.newLinkedHashSet(rows.size());
            keysFor(rows, keys, counted);
            if (keys.size() + counted.size() < 2) {
                return new Fetched(null, false);
            }
            final StoreTripleSource.Batch fetched = source.fetch(keys, counted, () -> "entity prefetch: "
                    + (keys.size() + counted.size()) + " lookups for " + rows.size() + " row" + (rows.size() == 1 ? "" : "s")
                    + " fetched together");
            return new Fetched(fetched, fetched == null);
        }

        private boolean survivesStage(final BindingSet row, final StoreTripleSource.Batch stageBatch) {
            for (int i = 0; i < stagePrefix; i++) {
                if (!extractors[i].matchesStageBatch(row, stageBatch, source)) {
                    return false;
                }
            }
            return true;
        }

        private void setPrefetch(final StoreTripleSource<?>.Prefetch next) {
            final StoreTripleSource<?>.Prefetch prev = prefetch.getAndSet(next);
            if (prev != null) {
                prev.close();
            }
            if (closed) {
                release();
            }
        }

        private List<BindingSet> head(final int n) {
            final List<BindingSet> head = new ArrayList<>(n);
            final Iterator<BindingSet> it = pending.iterator();
            while (head.size() < n) {
                head.add(it.next());
            }
            return head;
        }

        /**
         * The lookups the rows will make: those that read statements into {@code keys}, those
         * counted instead into {@code counted} ({@link CountedPattern}, ARCH.md 20.2.7, O26).
         */
        private void keysFor(final List<BindingSet> head, final Set<LookupKey> keys, final Set<LookupKey> counted) {
            final boolean filterAdaptive = extractors.length >= 2 && source.hasAdaptiveTables();
            for (final BindingSet row : head) {
                if (filterAdaptive && failsInnerAdaptive(row)) {
                    continue;
                }
                for (final BatchedJoinStep.LookupExtractor extractor : extractors) {
                    extractor.addKey(row, keys, counted, true);
                }
            }
        }

        private boolean failsInnerAdaptive(final BindingSet row) {
            for (int i = 0; i < extractors.length; i++) {
                if (innerJoin[i] && extractors[i].isAdaptiveNoMatch(row, source)) {
                    return true;
                }
            }
            return false;
        }

        private void release() {
            final StoreTripleSource<?>.Prefetch p = prefetch.getAndSet(null);
            if (p != null) {
                p.close();
            }
        }

        @Override
        protected void handleClose() {
            closed = true;
            try {
                final Ahead a = ahead.getAndSet(null);
                if (a != null) {
                    // Its scans must end before the query does, and with it the connection's store.
                    a.awaitQuietly();
                }
                release();
            } finally {
                rows.close();
            }
        }
    }

    /** What a fetch ahead found: the statements and counts per lookup (null when the window had one lookup or none), or that they were too many to hold. */
    private record Fetched(StoreTripleSource.Batch batch, boolean overflow) {
    }

    /** A window's rows and their fetch, running on another thread. */
    private record Ahead(List<BindingSet> rows, FutureTask<Fetched> task) {
        /** The fetch's result, waited for even if this thread is interrupted (the interrupt is kept); its failure, rethrown. */
        Fetched await() {
            boolean interrupted = false;
            try {
                while (true) {
                    try {
                        return task.get();
                    } catch (final InterruptedException e) {
                        interrupted = true;
                    } catch (final ExecutionException e) {
                        final Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException re) {
                            throw re;
                        }
                        if (cause instanceof Error err) {
                            throw err;
                        }
                        throw new QueryEvaluationException(cause);
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        /** Waits for the fetch to end, whatever its result. */
        void awaitQuietly() {
            try {
                await();
            } catch (final RuntimeException | Error e) {
                // Closing: the query no longer wants its statements.
            }
        }
    }
}
