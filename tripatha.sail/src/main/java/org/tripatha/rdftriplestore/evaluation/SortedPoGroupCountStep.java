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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.algebra.Count;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.GroupElem;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.api.resolver.RyaToRdfConversions;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.tripatha.store.query.RyaStoreQueryEngine.ObjectCount;

/**
 * Evaluates {@code SELECT ?o (COUNT(?s) AS ?n) WHERE { ?s <p> ?o } GROUP BY ?o} (and
 * {@code COUNT(*)}, {@code COUNT(DISTINCT ?s)}) by streaming {@code po} in physical object order
 * without decoding subjects or allocating statements per triple (ARCH.md 20.3.26, O60).
 */
final class SortedPoGroupCountStep implements QueryEvaluationStep {
    private final IRI predicate;
    private final boolean distinctSubjects;
    private final StoreTripleSource<?> source;
    private final ValueFactory vf;
    private final QueryEvaluationContext context;
    private final QueryEvaluationStep fallback;
    private final Predicate<BindingSet> subjectBound;
    private final Predicate<BindingSet> objectBound;
    private final BiConsumer<Value, MutableBindingSet> setGroup;
    private final BiConsumer<Value, MutableBindingSet> setCount;

    private SortedPoGroupCountStep(final IRI predicate, final boolean distinctSubjects,
            final StoreTripleSource<?> source, final ValueFactory vf, final QueryEvaluationContext context,
            final QueryEvaluationStep fallback, final String subjectVar, final String groupVar,
            final String countVar) {
        this.predicate = predicate;
        this.distinctSubjects = distinctSubjects;
        this.source = source;
        this.vf = vf;
        this.context = context;
        this.fallback = fallback;
        this.subjectBound = context.hasBinding(subjectVar);
        this.objectBound = context.hasBinding(groupVar);
        this.setGroup = context.setBinding(groupVar);
        this.setCount = context.setBinding(countVar);
    }

    static SortedPoGroupCountStep tryCreate(final Group group, final StoreTripleSource<?> source,
            final ValueFactory vf, final QueryEvaluationContext context, final QueryEvaluationStep fallback) {
        if (Boolean.TRUE.equals(source.getConf().isPrefixRowsWithHash())
                || group.getGroupBindingNames().size() != 1
                || group.getGroupElements().size() != 1) {
            return null;
        }
        final String groupVar = group.getGroupBindingNames().iterator().next();
        final GroupElem elem = group.getGroupElements().get(0);
        if (!(elem.getOperator() instanceof Count count)) {
            return null;
        }
        final StatementPattern sp = unwrapPattern(group.getArg());
        if (sp == null || sp.getContextVar() != null) {
            return null;
        }
        final Var sv = sp.getSubjectVar();
        final Var pv = sp.getPredicateVar();
        final Var ov = sp.getObjectVar();
        if (sv == null || sv.hasValue() || pv == null || !pv.hasValue() || !(pv.getValue() instanceof IRI pred)
                || ov == null || ov.hasValue() || !groupVar.equals(ov.getName())
                || groupVar.equals(sv.getName())) {
            return null;
        }
        final boolean distinct;
        if (count.getArg() == null) {
            if (count.isDistinct()) {
                return null; // COUNT(DISTINCT *) is over whole rows (including graphs); let fallback handle
            }
            distinct = false;
        } else if (count.getArg() instanceof Var argVar && !argVar.hasValue()) {
            if (sv.getName().equals(argVar.getName())) {
                distinct = count.isDistinct();
            } else if (ov.getName().equals(argVar.getName())) {
                if (count.isDistinct()) {
                    return null; // COUNT(DISTINCT ?o) is always 1 per group; let FastGroupStep handle
                }
                distinct = false;
            } else {
                return null;
            }
        } else {
            return null;
        }
        return new SortedPoGroupCountStep(pred, distinct, source, vf, context, fallback,
                sv.getName(), groupVar, elem.getName());
    }

    private static StatementPattern unwrapPattern(final TupleExpr expr) {
        if (expr instanceof StatementPattern sp && !(sp instanceof CountedPattern)) {
            return sp;
        }
        if (expr instanceof PredicateSlicePattern psp) {
            return psp.getPattern();
        }
        return null;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        if (subjectBound.test(bindings) || objectBound.test(bindings)) {
            return fallback.evaluate(bindings);
        }
        final int wanted = Math.max(1, source.mergeSlices());
        final List<byte[]> bounds = wanted > 1 ? source.predicateBoundaries(predicate, wanted) : List.of();
        if (!bounds.isEmpty()) {
            return evaluateSliced(bindings, bounds);
        }
        final CloseableIteration<ObjectCount> raw = source.groupCountByObject(predicate, distinctSubjects);
        if (raw == null) {
            return fallback.evaluate(bindings);
        }
        return new LookAheadIteration<>() {
            @Override
            protected BindingSet getNextElement() {
                if (!raw.hasNext()) {
                    return null;
                }
                final ObjectCount oc = raw.next();
                final Value obj = RyaToRdfConversions.convertValue(oc.object());
                final MutableBindingSet bs = context.createBindingSet(bindings);
                setGroup.accept(obj, bs);
                setCount.accept(vf.createLiteral(BigInteger.valueOf(oc.count())), bs);
                return bs;
            }

            @Override
            protected void handleClose() {
                raw.close();
            }
        };
    }

    /**
     * Parallel {@code po}-sliced group-count (O60b): opens all slice scans on the query thread,
     * counts each slice on {@link SubjectMergeStep#SLICE_THREADS}, and sums per-object counts
     * (exact for both {@code COUNT} and {@code COUNT(DISTINCT ?s)} since {@code po} rows are
     * whole {@code (p, o, s)} keys and never split across row boundaries).
     */
    private CloseableIteration<BindingSet> evaluateSliced(final BindingSet bindings, final List<byte[]> bounds) {
        final int count = bounds.size() + 1;
        final List<CloseableIteration<ObjectCount>> scans = new ArrayList<>(count);
        boolean ok = false;
        try {
            for (int i = 0; i < count; i++) {
                final byte[] from = i == 0 ? null : bounds.get(i - 1);
                final byte[] to = i == count - 1 ? null : bounds.get(i);
                final CloseableIteration<ObjectCount> slice = source.groupCountByObject(predicate, distinctSubjects, from, to);
                if (slice == null) {
                    return fallback.evaluate(bindings);
                }
                scans.add(slice);
            }
            ok = true;
        } finally {
            if (!ok) {
                for (final CloseableIteration<ObjectCount> s : scans) {
                    try {
                        s.close();
                    } catch (final RuntimeException ignored) {
                    }
                }
            }
        }
        final List<CompletableFuture<Map<Value, Long>>> futures = new ArrayList<>(count);
        for (final CloseableIteration<ObjectCount> scan : scans) {
            futures.add(CompletableFuture.supplyAsync(() -> {
                final Map<Value, Long> local = new LinkedHashMap<>();
                try (scan) {
                    while (scan.hasNext()) {
                        final ObjectCount oc = scan.next();
                        final Value obj = RyaToRdfConversions.convertValue(oc.object());
                        local.merge(obj, oc.count(), Long::sum);
                    }
                }
                return local;
            }, SubjectMergeStep.SLICE_THREADS));
        }
        return new LookAheadIteration<>() {
            private Iterator<Map.Entry<Value, Long>> merged;

            @Override
            protected BindingSet getNextElement() {
                if (merged == null) {
                    final Map<Value, Long> total = new LinkedHashMap<>();
                    for (final CompletableFuture<Map<Value, Long>> f : futures) {
                        final Map<Value, Long> part;
                        try {
                            part = f.join();
                        } catch (final CompletionException e) {
                            if (e.getCause() instanceof RuntimeException re) {
                                throw re;
                            }
                            throw new RuntimeException(e.getCause());
                        }
                        for (final Map.Entry<Value, Long> e : part.entrySet()) {
                            total.merge(e.getKey(), e.getValue(), Long::sum);
                        }
                    }
                    merged = total.entrySet().iterator();
                }
                if (!merged.hasNext()) {
                    return null;
                }
                final Map.Entry<Value, Long> entry = merged.next();
                final MutableBindingSet bs = context.createBindingSet(bindings);
                setGroup.accept(entry.getKey(), bs);
                setCount.accept(vf.createLiteral(BigInteger.valueOf(entry.getValue())), bs);
                return bs;
            }

            @Override
            protected void handleClose() {
                for (final CloseableIteration<ObjectCount> s : scans) {
                    try {
                        s.close();
                    } catch (final RuntimeException ignored) {
                    }
                }
                for (final CompletableFuture<Map<Value, Long>> f : futures) {
                    f.cancel(true);
                }
            }
        };
    }
}
