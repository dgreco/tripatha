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
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.algebra.ArbitraryLengthPath;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;

/**
 * Level-synchronous batched BFS evaluator for single-predicate transitive property paths
 * ({@code p+} and {@code p*}) when one endpoint is bound (ARCH.md 20.3.27, O61).
 *
 * <p>Replaces RDF4J's per-node sequential store lookups with one {@link StoreTripleSource#fetch}
 * batch per BFS frontier level (chunked to {@value #BATCH_LIMIT} keys per call), preserving exact
 * SPARQL 1.1 {@code p+}/{@code p*} cycle and self-loop semantics.
 */
final class BatchedArbitraryLengthPathStep implements QueryEvaluationStep {
    private static final int BATCH_LIMIT = 1000;

    private final IRI predicate;
    private final long minLength;
    private final Value sConst;
    private final Value oConst;
    private final Function<BindingSet, Value> sGet;
    private final Function<BindingSet, Value> oGet;
    private final BiConsumer<Value, MutableBindingSet> setSubject;
    private final BiConsumer<Value, MutableBindingSet> setObject;
    private final StoreTripleSource<?> source;
    private final QueryEvaluationContext context;
    private final QueryEvaluationStep fallback;

    private BatchedArbitraryLengthPathStep(final IRI predicate, final long minLength, final Var sv, final Var ov,
            final StoreTripleSource<?> source, final QueryEvaluationContext context, final QueryEvaluationStep fallback) {
        this.predicate = predicate;
        this.minLength = minLength;
        this.sConst = sv.hasValue() ? sv.getValue() : null;
        this.oConst = ov.hasValue() ? ov.getValue() : null;
        this.sGet = !sv.hasValue() ? context.getValue(sv.getName()) : null;
        this.oGet = !ov.hasValue() ? context.getValue(ov.getName()) : null;
        this.setSubject = !sv.hasValue() ? context.setBinding(sv.getName()) : null;
        this.setObject = !ov.hasValue() ? context.setBinding(ov.getName()) : null;
        this.source = source;
        this.context = context;
        this.fallback = fallback;
    }

    static BatchedArbitraryLengthPathStep tryCreate(final ArbitraryLengthPath path,
            final StoreTripleSource<?> source, final QueryEvaluationContext context, final QueryEvaluationStep fallback) {
        if (path.getContextVar() != null || path.getMinLength() > 1
                || !(path.getPathExpression() instanceof StatementPattern sp)
                || sp.getContextVar() != null) {
            return null;
        }
        final Var sv = path.getSubjectVar();
        final Var ov = path.getObjectVar();
        final Var spS = sp.getSubjectVar();
        final Var spP = sp.getPredicateVar();
        final Var spO = sp.getObjectVar();
        if (sv == null || ov == null || spS == null || spP == null || spO == null
                || !spP.hasValue() || !(spP.getValue() instanceof IRI pred)) {
            return null;
        }
        // Only handle standard forward-oriented single-predicate paths where path's subject/object
        // correspond directly to the inner StatementPattern's subject/object.
        if (!sameVar(sv, spS) || !sameVar(ov, spO)) {
            return null;
        }
        return new BatchedArbitraryLengthPathStep(pred, path.getMinLength(), sv, ov, source, context, fallback);
    }

    private static boolean sameVar(final Var a, final Var b) {
        if (a.hasValue() != b.hasValue()) {
            return false;
        }
        return a.hasValue() ? a.getValue().equals(b.getValue()) : a.getName().equals(b.getName());
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        final Value s = sConst != null ? sConst : sGet.apply(bindings);
        final Value o = oConst != null ? oConst : oGet.apply(bindings);
        if (s != null && o == null) {
            if (!(s instanceof Resource)) {
                return minLength == 0 ? singleBinding(bindings, setObject, s) : new EmptyIteration<>();
            }
            return new BatchedBfsIteration(bindings, s, true);
        }
        if (o != null && s == null) {
            return new BatchedBfsIteration(bindings, o, false);
        }
        // Both bound or both unbound: delegate to RDF4J's standard step.
        return fallback.evaluate(bindings);
    }

    private CloseableIteration<BindingSet> singleBinding(final BindingSet base,
            final BiConsumer<Value, MutableBindingSet> setter, final Value val) {
        return new LookAheadIteration<>() {
            private boolean done;

            @Override
            protected BindingSet getNextElement() {
                if (done) {
                    return null;
                }
                done = true;
                final MutableBindingSet bs = context.createBindingSet(base);
                setter.accept(val, bs);
                return bs;
            }

            @Override
            protected void handleClose() {
                done = true;
            }
        };
    }

    private final class BatchedBfsIteration extends LookAheadIteration<BindingSet> {
        private final BindingSet base;
        private final boolean forward;
        private final BiConsumer<Value, MutableBindingSet> setter;
        private final Set<Value> emitted = new HashSet<>();
        private final Set<Value> expanded = new HashSet<>();
        private final Deque<Value> ready = new ArrayDeque<>();
        private List<Value> frontier = new ArrayList<>();

        BatchedBfsIteration(final BindingSet base, final Value start, final boolean forward) {
            this.base = base;
            this.forward = forward;
            this.setter = forward ? setObject : setSubject;
            if (minLength == 0) {
                emitted.add(start);
                ready.add(start);
            }
            expanded.add(start);
            frontier.add(start);
        }

        @Override
        protected BindingSet getNextElement() {
            while (ready.isEmpty() && !frontier.isEmpty()) {
                expandFrontier();
            }
            final Value next = ready.poll();
            if (next == null) {
                return null;
            }
            final MutableBindingSet bs = context.createBindingSet(base);
            setter.accept(next, bs);
            return bs;
        }

        private void expandFrontier() {
            final List<Value> current = frontier;
            frontier = new ArrayList<>();
            for (int off = 0; off < current.size(); off += BATCH_LIMIT) {
                final int end = Math.min(current.size(), off + BATCH_LIMIT);
                final Set<LookupKey> keys = LinkedHashSet.newLinkedHashSet(end - off);
                for (int i = off; i < end; i++) {
                    final Value v = current.get(i);
                    if (forward) {
                        if (v instanceof Resource r) {
                            keys.add(LookupKey.of(r, predicate, null));
                        }
                    } else {
                        keys.add(LookupKey.of(null, predicate, v));
                    }
                }
                if (keys.isEmpty()) {
                    continue;
                }
                final int n = keys.size();
                final StoreTripleSource.Batch batch = source.fetch(keys, List.of(),
                        () -> "batched BFS path: " + n + " frontier lookup" + (n == 1 ? "" : "s")
                                + (forward ? " on SPO" : " on PO"));
                if (batch != null) {
                    for (final LookupKey key : keys) {
                        final List<Statement> stmts = batch.statements().get(key);
                        if (stmts != null) {
                            collectTargets(stmts);
                        } else {
                            // Served from query-scoped or adaptive cache.
                            try (CloseableIteration<? extends Statement> it = source.getStatements(
                                    key.subject(), key.predicate(), key.object())) {
                                while (it.hasNext()) {
                                    collectTarget(it.next());
                                }
                            }
                        }
                    }
                } else {
                    // Overflow fallback: iterate individually.
                    for (final LookupKey key : keys) {
                        try (CloseableIteration<? extends Statement> it = source.getStatements(
                                key.subject(), key.predicate(), key.object())) {
                            while (it.hasNext()) {
                                collectTarget(it.next());
                            }
                        }
                    }
                }
            }
        }

        private void collectTargets(final List<Statement> stmts) {
            for (int i = 0; i < stmts.size(); i++) {
                collectTarget(stmts.get(i));
            }
        }

        private void collectTarget(final Statement st) {
            final Value target = forward ? st.getObject() : st.getSubject();
            if (emitted.add(target)) {
                ready.add(target);
            }
            if (expanded.add(target)) {
                frontier.add(target);
            }
        }

        @Override
        protected void handleClose() {
            ready.clear();
            frontier.clear();
        }
    }
}
