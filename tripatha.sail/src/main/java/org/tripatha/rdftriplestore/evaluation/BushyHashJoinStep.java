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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

/**
 * Executes a {@link BushyHashJoin} by evaluating the right (build) branch concurrently on a daemon
 * thread while opening the left (probe) branch, then streaming left rows through a compact
 * {@code Value -> BindingSet | List<BindingSet>} hash map on {@code joinVar} (ARCH.md 20.3.24, O58).
 *
 * <p>Closing the iteration sets {@code closed}, cancels/closes any in-flight build scan, and waits
 * for the worker thread to exit so no store scan outlives the query (tested by {@code ScanCloseIT}).
 */
final class BushyHashJoinStep implements QueryEvaluationStep {
    private static final ExecutorService BUILD_THREADS = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "tripatha-bushy-hash-build");
        t.setDaemon(true);
        return t;
    });

    /** Maximum distinct build-side keys for {@code O58b} reverse-probe into the left branch. */
    private static final int REVERSE_PROBE_MAX_KEYS = 100_000;

    private final QueryEvaluationStep left;
    private final QueryEvaluationStep right;
    private final QueryEvaluationStep leftReverse;
    private final ThreadLocal<List<BindingSet>> reverseKeys;
    private final String joinVar;
    private final QueryEvaluationContext context;

    BushyHashJoinStep(final QueryEvaluationStep left, final QueryEvaluationStep right,
            final String joinVar, final QueryEvaluationContext context) {
        this(left, right, null, null, joinVar, context);
    }

    BushyHashJoinStep(final QueryEvaluationStep left, final QueryEvaluationStep right,
            final QueryEvaluationStep leftReverse, final ThreadLocal<List<BindingSet>> reverseKeys,
            final String joinVar, final QueryEvaluationContext context) {
        this.left = left;
        this.right = right;
        this.leftReverse = leftReverse;
        this.reverseKeys = reverseKeys;
        this.joinVar = joinVar;
        this.context = context;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        return new HashJoinIteration(bindings);
    }

    private final class HashJoinIteration extends LookAheadIteration<BindingSet> {
        private final BindingSet initialBindings;
        private final AtomicReference<CloseableIteration<BindingSet>> rightIter = new AtomicReference<>();
        private final AtomicReference<FutureTask<Map<Value, Object>>> buildTask = new AtomicReference<>();
        private CloseableIteration<BindingSet> leftIter;
        private Map<Value, Object> buildMap;
        private BindingSet currentLeft;
        private List<BindingSet> currentMatches;
        private int matchIdx;
        private volatile boolean closed;

        HashJoinIteration(final BindingSet initialBindings) {
            this.initialBindings = initialBindings;
        }

        @SuppressWarnings("unchecked")
        @Override
        protected BindingSet getNextElement() {
            if (closed) {
                return null;
            }
            if (buildMap == null) {
                startAndAwaitBuild();
                if (closed || buildMap == null || buildMap.isEmpty()) {
                    return null;
                }
            }
            while (!closed) {
                if (currentMatches != null) {
                    if (matchIdx < currentMatches.size()) {
                        return merge(currentLeft, currentMatches.get(matchIdx++));
                    }
                    currentMatches = null;
                    currentLeft = null;
                }
                if (leftIter == null || !leftIter.hasNext()) {
                    return null;
                }
                final BindingSet l = leftIter.next();
                final Value key = l.getValue(joinVar);
                if (key == null) {
                    continue;
                }
                final Object hit = buildMap.get(key);
                if (hit == null) {
                    continue;
                }
                if (hit instanceof BindingSet r) {
                    return merge(l, r);
                }
                currentLeft = l;
                currentMatches = (List<BindingSet>) hit;
                matchIdx = 0;
            }
            return null;
        }

        @SuppressWarnings("unchecked")
        private void startAndAwaitBuild() {
            if (leftReverse != null && reverseKeys != null) {
                // O58b: build the selective right side directly first. When its distinct key set is
                // bounded (<= REVERSE_PROBE_MAX_KEYS), reverse-probe the left branch using only
                // those keys so the left branch's hub scan is bypassed completely.
                final Map<Value, Object> map = buildRightInline();
                buildMap = map;
                if (closed || map.isEmpty()) {
                    return;
                }
                if (map.size() <= REVERSE_PROBE_MAX_KEYS) {
                    final List<BindingSet> keyRows = new ArrayList<>(map.size());
                    for (final Value k : map.keySet()) {
                        final MutableBindingSet bs = context.createBindingSet(initialBindings);
                        bs.setBinding(joinVar, k);
                        keyRows.add(bs);
                    }
                    reverseKeys.set(keyRows);
                    try {
                        leftIter = leftReverse.evaluate(initialBindings);
                    } finally {
                        reverseKeys.remove();
                    }
                    return;
                }
                leftIter = left.evaluate(initialBindings);
                return;
            }
            final Trace trace = StoreTrace.current();
            final String why = trace == null ? "" : trace.reason();
            final String reason = (why.isEmpty() ? "" : why + " › ") + "bushy hash join (O58): build side on ?" + joinVar;
            final FutureTask<Map<Value, Object>> task = new FutureTask<>(() -> {
                try (StoreTrace.Scope joined = StoreTrace.join(trace, reason)) {
                    if (closed) {
                        return Map.of();
                    }
                    return buildRightInline();
                }
            });
            buildTask.set(task);
            if (closed) {
                buildTask.compareAndSet(task, null);
                task.cancel(false);
                return;
            }
            BUILD_THREADS.execute(task);
            leftIter = left.evaluate(initialBindings);
            if (!closed) {
                final boolean leftHasRows = leftIter.hasNext();
                if (!leftHasRows) {
                    cancelBuild();
                    buildMap = Map.of();
                    return;
                }
            }
            buildMap = awaitBuild(task);
        }

        @SuppressWarnings("unchecked")
        private Map<Value, Object> buildRightInline() {
            final CloseableIteration<BindingSet> it = right.evaluate(initialBindings);
            rightIter.set(it);
            if (closed) {
                it.close();
                return Map.of();
            }
            final Map<Value, Object> map = new HashMap<>(256);
            long seen = 0L;
            try {
                while (!closed && it.hasNext()) {
                    if ((++seen & 0x3FFL) == 0L && Thread.currentThread().isInterrupted()) {
                        throw new QueryInterruptedException("Query interrupted during bushy hash build");
                    }
                    final BindingSet r = it.next();
                    final Value k = r.getValue(joinVar);
                    if (k == null) {
                        continue;
                    }
                    final Object prev = map.putIfAbsent(k, r);
                    if (prev != null) {
                        if (prev instanceof List<?> list) {
                            ((List<BindingSet>) list).add(r);
                        } else {
                            final List<BindingSet> multi = new ArrayList<>(4);
                            multi.add((BindingSet) prev);
                            multi.add(r);
                            map.put(k, multi);
                        }
                    }
                }
            } finally {
                rightIter.compareAndSet(it, null);
                it.close();
            }
            return map;
        }

        private Map<Value, Object> awaitBuild(final FutureTask<Map<Value, Object>> task) {
            boolean interrupted = false;
            try {
                while (true) {
                    try {
                        return task.get();
                    } catch (final InterruptedException e) {
                        interrupted = true;
                        cancelBuild();
                        throw new QueryInterruptedException("Query interrupted waiting for bushy hash build");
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

        private void cancelBuild() {
            final CloseableIteration<BindingSet> ri = rightIter.getAndSet(null);
            if (ri != null) {
                try {
                    ri.close();
                } catch (final RuntimeException ignored) {
                }
            }
            final FutureTask<Map<Value, Object>> task = buildTask.getAndSet(null);
            if (task != null) {
                task.cancel(true);
                try {
                    task.get();
                } catch (final Exception ignored) {
                }
            }
        }

        private BindingSet merge(final BindingSet l, final BindingSet r) {
            final MutableBindingSet out = context.createBindingSet(l);
            for (final Binding b : r) {
                if (!out.hasBinding(b.getName())) {
                    out.addBinding(b);
                }
            }
            return out;
        }

        @Override
        protected void handleClose() {
            closed = true;
            try {
                cancelBuild();
            } finally {
                if (leftIter != null) {
                    leftIter.close();
                }
            }
        }
    }
}
