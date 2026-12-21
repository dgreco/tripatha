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

import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.algebra.Order;
import org.eclipse.rdf4j.query.algebra.OrderElem;
import org.eclipse.rdf4j.query.algebra.ValueExpr;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.util.ValueComparator;

/**
 * Bounded top-K heap for {@code ORDER BY ... LIMIT K [OFFSET M]} (ARCH.md 20.3.18, O50a).
 *
 * <p>Evaluates each {@link OrderElem} expression once per input row and retains at most
 * {@code offset + limit} rows in a max-heap, cutting sort work from {@code O(N log N)} and
 * {@code O(N)} memory to {@code O(N log K)} and {@code O(K)} memory while preserving exact SPARQL
 * {@link ValueComparator} ordering. Materialization is lazy so outer {@code TimeLimitIteration}
 * wrappers and cross-thread {@link CloseableIteration#close()} abort execution immediately.
 */
final class TopKOrderStep implements QueryEvaluationStep {
    static final long MAX_K = 10_000L;

    private final QueryEvaluationStep input;
    private final QueryValueEvaluationStep[] keySteps;
    private final boolean[] ascending;
    private final int offset;
    private final int k;

    TopKOrderStep(final QueryEvaluationStep input, final Order order,
            final Function<ValueExpr, QueryValueEvaluationStep> precompile,
            final int offset, final int limit) {
        this.input = input;
        final List<OrderElem> elems = order.getElements();
        this.keySteps = new QueryValueEvaluationStep[elems.size()];
        this.ascending = new boolean[elems.size()];
        for (int i = 0; i < elems.size(); i++) {
            this.keySteps[i] = precompile.apply(elems.get(i).getExpr());
            this.ascending[i] = elems.get(i).isAscending();
        }
        this.offset = offset;
        this.k = offset + limit;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) throws QueryEvaluationException {
        if (k <= 0) {
            return new EmptyIteration<>();
        }
        return new LazyTopKIteration(bindings);
    }

    private Value[] evalKeys(final BindingSet bs) {
        final Value[] keys = new Value[keySteps.length];
        for (int i = 0; i < keySteps.length; i++) {
            try {
                keys[i] = keySteps[i].evaluate(bs);
            } catch (final ValueExprEvaluationException e) {
                keys[i] = null; // SPARQL treats evaluation errors in ORDER BY as unbound (lowest).
            }
        }
        return keys;
    }

    private Value evalSingleKey(final BindingSet bs) {
        try {
            return keySteps[0].evaluate(bs);
        } catch (final ValueExprEvaluationException e) {
            return null;
        }
    }

    private int compareKeys(final ValueComparator vc, final Value[] a, final Value[] b) {
        for (int i = 0; i < ascending.length; i++) {
            final int c = vc.compare(a[i], b[i]);
            if (c != 0) {
                return ascending[i] ? c : -c;
            }
        }
        return 0;
    }

    private final class LazyTopKIteration implements CloseableIteration<BindingSet> {
        private final BindingSet bindings;
        private volatile boolean closed;
        private volatile CloseableIteration<BindingSet> activeInput;
        private Iterator<BindingSet> results;

        LazyTopKIteration(final BindingSet bindings) {
            this.bindings = bindings;
        }

        private void ensureMaterialized() throws QueryEvaluationException {
            if (results != null) {
                return;
            }
            if (closed) {
                results = Collections.emptyIterator();
                return;
            }
            final CloseableIteration<BindingSet> it = input.evaluate(bindings);
            activeInput = it;
            if (closed) {
                activeInput = null;
                it.close();
                results = Collections.emptyIterator();
                return;
            }
            try {
                results = materialize(it);
            } finally {
                activeInput = null;
                it.close();
            }
        }

        private Iterator<BindingSet> materialize(final CloseableIteration<BindingSet> it) {
            final ValueComparator vc = new TripathaValueComparator();
            final Comparator<Row> asc = (a, b) -> {
                final int c = compareKeys(vc, a.keys, b.keys);
                return c != 0 ? c : Long.compare(a.seq, b.seq);
            };
            // Max-heap: head is the largest (worst) element currently retained among the smallest k rows.
            final PriorityQueue<Row> heap = new PriorityQueue<>(Math.min(k, 256) + 1, asc.reversed());
            long seq = 0;
            int checks = 0;
            final boolean singleKey = keySteps.length == 1;
            final boolean singleAsc = singleKey && ascending[0];
            while (!closed && it.hasNext()) {
                if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during ORDER BY");
                }
                final BindingSet bs = it.next();
                if (singleKey) {
                    final Value key = evalSingleKey(bs);
                    if (heap.size() < k) {
                        heap.add(new Row(bs, new Value[]{key}, seq++));
                    } else {
                        final int c = vc.compare(key, heap.peek().keys[0]);
                        if ((singleAsc ? c : -c) < 0) {
                            heap.poll();
                            heap.add(new Row(bs, new Value[]{key}, seq++));
                        } else {
                            seq++;
                        }
                    }
                } else {
                    final Value[] keys = evalKeys(bs);
                    if (heap.size() < k) {
                        heap.add(new Row(bs, keys, seq++));
                    } else if (compareKeys(vc, keys, heap.peek().keys) < 0) {
                        heap.poll();
                        heap.add(new Row(bs, keys, seq++));
                    } else {
                        seq++;
                    }
                }
            }
            if (closed) {
                return Collections.emptyIterator();
            }
            final int total = heap.size();
            if (total <= offset) {
                return Collections.emptyIterator();
            }
            final Row[] sorted = heap.toArray(new Row[total]);
            Arrays.sort(sorted, asc);
            final BindingSet[] out = new BindingSet[total - offset];
            for (int i = offset; i < total; i++) {
                out[i - offset] = sorted[i].bs;
            }
            return Arrays.asList(out).iterator();
        }

        @Override
        public boolean hasNext() throws QueryEvaluationException {
            if (closed) {
                return false;
            }
            ensureMaterialized();
            return !closed && results.hasNext();
        }

        @Override
        public BindingSet next() throws QueryEvaluationException {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return results.next();
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws QueryEvaluationException {
            closed = true;
            final CloseableIteration<BindingSet> in = activeInput;
            if (in != null) {
                in.close();
            }
        }
    }

    private record Row(BindingSet bs, Value[] keys, long seq) {
    }
}
