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
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.resolver.RyaToRdfConversions;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;

/**
 * Evaluates a {@link PredicateSlicePattern}: cuts {@code ?s <p> ?o} at {@code po}'s split points
 * into up to {@code query.join.mergeslices} slices, opens every slice's scan on the query thread
 * (so {@code StoreTrace} records them), and decodes statements on slice threads in parallel
 * (ARCH.md 20.8, O7b). Falls back to the plain step when either variable is bound or the predicate
 * has no split points inside its range.
 */
final class PredicateSliceStep implements QueryEvaluationStep {
    private static final int QUEUE_CAPACITY = 16;
    private static final int FIRST_CHUNK = 32;
    private static final int MAX_CHUNK = 1024;
    private static final Object DONE = new Object();

    private final IRI predicate;
    private final StoreTripleSource<?> source;
    private final QueryEvaluationStep fallback;
    private final QueryEvaluationContext context;
    private final Predicate<BindingSet> subjectBound;
    private final Predicate<BindingSet> objectBound;
    private final BiConsumer<Value, MutableBindingSet> setSubject;
    private final BiConsumer<Value, MutableBindingSet> setObject;

    PredicateSliceStep(final PredicateSlicePattern node, final StoreTripleSource<?> source,
            final QueryEvaluationStep fallback, final QueryEvaluationContext context) {
        final StatementPattern sp = node.getPattern();
        this.predicate = (IRI) sp.getPredicateVar().getValue();
        this.source = source;
        this.fallback = fallback;
        this.context = context;
        this.subjectBound = context.hasBinding(sp.getSubjectVar().getName());
        this.objectBound = context.hasBinding(sp.getObjectVar().getName());
        this.setSubject = context.setBinding(sp.getSubjectVar().getName());
        this.setObject = context.setBinding(sp.getObjectVar().getName());
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        if (subjectBound.test(bindings) || objectBound.test(bindings)) {
            return fallback.evaluate(bindings);
        }
        final int wanted = Math.max(1, source.getConf().getJoinMergeSlices());
        final List<byte[]> bounds = wanted > 1 ? source.predicateBoundaries(predicate, wanted) : List.of();
        if (bounds.isEmpty()) {
            return fallback.evaluate(bindings);
        }
        return new SlicedIteration(bindings, bounds);
    }

    private final class SlicedIteration extends LookAheadIteration<BindingSet> {
        private final BindingSet bindings;
        private final List<CloseableIteration<RyaStatement>> scans;
        private final BlockingQueue<Object> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        private final AtomicInteger remaining;
        private volatile boolean closed;
        private List<Statement> chunk;
        private int index;

        SlicedIteration(final BindingSet bindings, final List<byte[]> bounds) {
            this.bindings = bindings;
            final int count = bounds.size() + 1;
            this.scans = new ArrayList<>(count);
            this.remaining = new AtomicInteger(count);
            // Open every slice's scan on the query thread so StoreTrace records them.
            boolean ok = false;
            try {
                for (int i = 0; i < count; i++) {
                    final byte[] from = i == 0 ? null : bounds.get(i - 1);
                    final byte[] to = i == count - 1 ? null : bounds.get(i);
                    scans.add(source.predicateSlice(predicate, from, to));
                }
                ok = true;
            } finally {
                if (!ok) {
                    closeScans();
                }
            }
            for (final CloseableIteration<RyaStatement> scan : scans) {
                SubjectMergeStep.SLICE_THREADS.execute(() -> runSlice(scan));
            }
        }

        private void runSlice(final CloseableIteration<RyaStatement> scan) {
            int chunkSize = FIRST_CHUNK;
            try (scan) {
                List<Statement> batch = new ArrayList<>(chunkSize);
                while (!closed && scan.hasNext()) {
                    batch.add(RyaToRdfConversions.convertStatement(scan.next()));
                    if (batch.size() >= chunkSize) {
                        if (!offer(batch)) {
                            return;
                        }
                        chunkSize = Math.min(MAX_CHUNK, chunkSize * 2);
                        batch = new ArrayList<>(chunkSize);
                    }
                }
                if (!closed && !batch.isEmpty()) {
                    offer(batch);
                }
            } catch (final Throwable t) {
                if (!closed) {
                    offer(t);
                }
            } finally {
                if (remaining.decrementAndGet() == 0) {
                    offer(DONE);
                }
            }
        }

        private boolean offer(final Object item) {
            while (!closed) {
                try {
                    if (queue.offer(item, 50, TimeUnit.MILLISECONDS)) {
                        return true;
                    }
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return false;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected BindingSet getNextElement() {
            while (true) {
                if (chunk != null && index < chunk.size()) {
                    final Statement st = chunk.get(index++);
                    final MutableBindingSet row = context.createBindingSet(bindings);
                    setSubject.accept(st.getSubject(), row);
                    setObject.accept(st.getObject(), row);
                    return row;
                }
                chunk = null;
                index = 0;
                if (closed) {
                    return null;
                }
                final Object next;
                try {
                    next = queue.take();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
                if (next == DONE) {
                    return null;
                }
                if (next instanceof Throwable t) {
                    if (t instanceof RuntimeException re) {
                        throw re;
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                    throw new RuntimeException(t);
                }
                chunk = (List<Statement>) next;
            }
        }

        @Override
        protected void handleClose() {
            closed = true;
            queue.clear();
            closeScans();
        }

        private void closeScans() {
            for (final CloseableIteration<RyaStatement> scan : scans) {
                try {
                    scan.close();
                } catch (final RuntimeException ignored) {
                }
            }
        }
    }
}
