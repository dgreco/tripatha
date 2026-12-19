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
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.util.QueryEvaluationUtil;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;

/**
 * Evaluates a correlated {@code FILTER [NOT] EXISTS} in doubling windows (ARCH.md 20.x, O46):
 * collects the window's unique lookups for the subquery's driver pattern, prefetches (or counts)
 * them in one parallel batch scan across {@code query.join.lookupthreads}, and then evaluates the
 * filter condition against the prefetched window.
 *
 * <p>Preserves exact SPARQL filter semantics and input row order. When a window overflows
 * {@code query.join.prefetchlimit}, nothing is held and the condition evaluates against the store
 * as usual.
 */
final class BatchedExistsFilterStep implements QueryEvaluationStep {
    private final QueryEvaluationStep arg;
    private final QueryValueEvaluationStep condition;
    private final StatementPattern driver;
    private final StoreTripleSource<?> source;
    private final JoinWindow windows;

    BatchedExistsFilterStep(final QueryEvaluationStep arg, final QueryValueEvaluationStep condition,
            final StatementPattern driver, final StoreTripleSource<?> source, final JoinWindow windows) {
        this.arg = arg;
        this.condition = condition;
        this.driver = driver;
        this.source = source;
        this.windows = windows;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        return new BatchedExistsIteration(arg.evaluate(bindings));
    }

    private final class BatchedExistsIteration extends LookAheadIteration<BindingSet> {
        private final CloseableIteration<BindingSet> argRows;
        private int window = windows.first();
        private Iterator<BindingSet> chunk;
        private final AtomicReference<AutoCloseable> prefetch = new AtomicReference<>();
        private volatile boolean closed;

        BatchedExistsIteration(final CloseableIteration<BindingSet> argRows) {
            this.argRows = argRows;
        }

        @Override
        protected BindingSet getNextElement() {
            while (!closed) {
                while (chunk != null && chunk.hasNext() && !closed) {
                    final BindingSet row = chunk.next();
                    if (passes(row)) {
                        return row;
                    }
                }
                if (closed) {
                    return null;
                }
                releasePrefetch();
                if (closed || !argRows.hasNext()) {
                    return null;
                }
                final List<BindingSet> rows = new ArrayList<>(window);
                final Set<LookupKey> keys = new LinkedHashSet<>();
                while (rows.size() < window && !closed && argRows.hasNext()) {
                    final BindingSet row = argRows.next();
                    rows.add(row);
                    final LookupKey key = BatchedJoinStep.lookupFor(driver, row);
                    if (key != null && (key.subject() != null || key.object() != null)) {
                        keys.add(key);
                    }
                }
                if (closed) {
                    return null;
                }
                final int total = keys.size();
                if (total > 0 && rows.size() > 1) {
                    final StoreTripleSource.Prefetch held = source.prefetch(keys, List.of(),
                            () -> "batched exists: " + total + " lookup" + (total == 1 ? "" : "s") + " fetched together");
                    if (held.isHeld()) {
                        prefetch.set(held);
                    }
                    if (closed) {
                        releasePrefetch();
                        return null;
                    }
                }
                window = windows.grow(window);
                chunk = rows.iterator();
            }
            return null;
        }

        private boolean passes(final BindingSet row) {
            try {
                return QueryEvaluationUtil.getEffectiveBooleanValue(condition.evaluate(row));
            } catch (final ValueExprEvaluationException e) {
                return false;
            }
        }

        private void releasePrefetch() {
            final AutoCloseable p = prefetch.getAndSet(null);
            if (p != null) {
                try {
                    p.close();
                } catch (final Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }

        @Override
        protected void handleClose() {
            closed = true;
            try {
                releasePrefetch();
            } finally {
                argRows.close();
            }
        }
    }
}
