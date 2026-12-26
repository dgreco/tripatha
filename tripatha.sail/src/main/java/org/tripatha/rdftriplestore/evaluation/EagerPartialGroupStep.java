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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.algebra.AbstractQueryModelNode;
import org.eclipse.rdf4j.query.algebra.Group;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.QueryModelVisitor;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.evaluation.util.ValueComparator;
import org.tripatha.rdftriplestore.evaluation.FastGroupStep.Acc;
import org.tripatha.rdftriplestore.evaluation.FastGroupStep.AggSpec;
import org.tripatha.rdftriplestore.evaluation.FastGroupStep.Kind;
import org.tripatha.rdftriplestore.evaluation.FastGroupStep.PairKey;

/**
 * Eager partial aggregation for decomposable {@code GROUP BY} over a left-deep join split
 * {@code Join(Base, Tail)} sharing a single non-group key {@code ?k} (Yan &amp; Larson, VLDB '95;
 * ARCH.md 20.3.22, O54b).
 *
 * <p>When {@code Base} produces repeated values of {@code ?k} across group keys (for example
 * BSBM BI {@code B04}'s {@code feature × product} anti-join or {@code B01}'s multi-type
 * {@code product × productType} fan-out), evaluates {@code Tail} once per distinct {@code ?k}
 * (preserving {@code BatchedJoinStep} and {@code EntityPrefetchStep} parallelism), caches each
 * key's partial aggregate state in a bounded map, and merges it into every matching group in O(1).
 * Lazy and cross-thread cancellation-safe.
 */
final class EagerPartialGroupStep implements QueryEvaluationStep {
    private static final Object UNBOUND_KEY = new Object();
    private static final int BASE_CHUNK_SIZE = 4096;
    private static final int MAX_PARTIAL_CACHE = 65_536;

    private final QueryEvaluationStep baseStep;
    private final QueryEvaluationStep tailStep;
    private final ThreadLocal<List<BindingSet>> activeKeyBatch;
    private final Function<BindingSet, Value> keyGet;
    private final BiConsumer<Value, MutableBindingSet> keySet;
    private final Function<BindingSet, Value> group1Get;
    private final BiConsumer<Value, MutableBindingSet> group1Set;
    private final Function<BindingSet, Value> group2Get;
    private final BiConsumer<Value, MutableBindingSet> group2Set;
    private final AggSpec[] specs;
    private final ValueFactory vf;
    private final QueryEvaluationContext context;

    private EagerPartialGroupStep(final QueryEvaluationStep baseStep, final QueryEvaluationStep tailStep,
            final ThreadLocal<List<BindingSet>> activeKeyBatch, final String keyVar, final String g1, final String g2,
            final AggSpec[] specs, final ValueFactory vf, final QueryEvaluationContext context) {
        this.baseStep = baseStep;
        this.tailStep = tailStep;
        this.activeKeyBatch = activeKeyBatch;
        this.keyGet = context.getValue(keyVar);
        this.keySet = context.setBinding(keyVar);
        this.group1Get = context.getValue(g1);
        this.group1Set = context.setBinding(g1);
        this.group2Get = g2 != null ? context.getValue(g2) : null;
        this.group2Set = g2 != null ? context.setBinding(g2) : null;
        this.specs = specs;
        this.vf = vf;
        this.context = context;
    }

    /**
     * Attempts to build an {@link EagerPartialGroupStep} for {@code group}. Returns {@code null}
     * if {@code group} does not have a valid {@code Join(Base, Tail)} single-key split.
     */
    static EagerPartialGroupStep tryCreate(final Group group, final RyaEvaluationStrategy strategy,
            final ValueFactory vf, final QueryEvaluationContext context) {
        final AggSpec[] specs = FastGroupStep.parseSpecs(group, context);
        if (specs == null) {
            return null;
        }
        for (final AggSpec spec : specs) {
            if (spec.kind() == Kind.COUNT_DISTINCT_VAR) {
                return null;
            }
        }
        final Set<String> groupNames = group.getGroupBindingNames();
        if (groupNames.isEmpty() || groupNames.size() > 2) {
            return null;
        }
        final Set<String> aggVars = new HashSet<>();
        for (final AggSpec spec : specs) {
            if (spec.argVar() != null) {
                aggVars.add(spec.argVar());
            }
        }
        final Split split = findSplit(group.getArg(), groupNames, aggVars);
        if (split == null) {
            return null;
        }
        final ThreadLocal<List<BindingSet>> keyBatch = new ThreadLocal<>();
        TupleExpr tailExpr = new KeyBatchPlaceholder(split.keyVar(), keyBatch);
        for (final StatementPattern sp : split.tailPatterns()) {
            tailExpr = new Join(tailExpr, sp.clone());
        }
        final QueryEvaluationStep baseStep = strategy.precompile(split.base(), context);
        final QueryEvaluationStep tailStep = strategy.precompile(tailExpr, context);
        final Iterator<String> names = groupNames.iterator();
        final String g1 = names.next();
        final String g2 = names.hasNext() ? names.next() : null;
        return new EagerPartialGroupStep(baseStep, tailStep, keyBatch, split.keyVar(), g1, g2, specs, vf, context);
    }

    private record Split(TupleExpr base, List<StatementPattern> tailPatterns, String keyVar) {
    }

    private static Split findSplit(final TupleExpr root, final Set<String> groupNames, final Set<String> aggVars) {
        final List<StatementPattern> reversedTail = new ArrayList<>();
        final Set<String> tailVars = new HashSet<>();
        Split best = null;
        TupleExpr cur = root;
        while (cur instanceof Join join && !join.isVariableScopeChange() && !join.isMergeJoin()) {
            final TupleExpr right = join.getRightArg();
            if (!(right instanceof StatementPattern sp)
                    || (sp.getClass() != StatementPattern.class && !(sp instanceof CountedPattern))
                    || sp.isVariableScopeChange()
                    || TripleTermRangeSource.refFor(sp) != null
                    || ObjectPrefixSource.prefixFor(sp) != null) {
                break;
            }
            reversedTail.add(sp);
            addVars(sp, tailVars);
            cur = join.getLeftArg();

            final Set<String> baseNames = cur.getBindingNames();
            if (!baseNames.containsAll(groupNames)) {
                continue;
            }
            String sharedKey = null;
            int sharedCount = 0;
            for (final String v : tailVars) {
                if (baseNames.contains(v)) {
                    sharedKey = v;
                    sharedCount++;
                    if (sharedCount > 1) {
                        break;
                    }
                }
            }
            if (sharedCount != 1 || groupNames.contains(sharedKey) || !cur.getAssuredBindingNames().contains(sharedKey)) {
                continue;
            }
            boolean aggOk = true;
            for (final String av : aggVars) {
                if (!tailVars.contains(av) || baseNames.contains(av)) {
                    aggOk = false;
                    break;
                }
            }
            if (!aggOk) {
                continue;
            }
            final List<StatementPattern> forward = new ArrayList<>(reversedTail.size());
            for (int i = reversedTail.size() - 1; i >= 0; i--) {
                forward.add(reversedTail.get(i));
            }
            best = new Split(cur, forward, sharedKey);
        }
        return best;
    }

    private static void addVars(final StatementPattern sp, final Set<String> out) {
        addVar(sp.getSubjectVar(), out);
        addVar(sp.getPredicateVar(), out);
        addVar(sp.getObjectVar(), out);
        addVar(sp.getContextVar(), out);
    }

    private static void addVar(final Var v, final Set<String> out) {
        if (v != null && !v.hasValue()) {
            out.add(v.getName());
        }
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) throws QueryEvaluationException {
        return new LazyEagerGroupIteration(bindings);
    }

    private final class LazyEagerGroupIteration implements CloseableIteration<BindingSet> {
        private final BindingSet outerBindings;
        private volatile boolean closed;
        private volatile CloseableIteration<BindingSet> activeIter;
        private Iterator<BindingSet> results;

        LazyEagerGroupIteration(final BindingSet outerBindings) {
            this.outerBindings = outerBindings;
        }

        private void ensureMaterialized() throws QueryEvaluationException {
            if (results != null) {
                return;
            }
            if (closed) {
                results = Collections.emptyIterator();
                return;
            }
            final CloseableIteration<BindingSet> baseIt = baseStep.evaluate(outerBindings);
            activeIter = baseIt;
            if (closed) {
                activeIter = null;
                baseIt.close();
                results = Collections.emptyIterator();
                return;
            }
            ValueComparator vc = null;
            for (final AggSpec spec : specs) {
                if (spec.kind() == Kind.MIN || spec.kind() == Kind.MAX) {
                    vc = new TripathaValueComparator();
                    break;
                }
            }
            final Map<Object, Acc[]> groups = new LinkedHashMap<>();
            final Map<Value, PartialState> partialCache = new HashMap<>(4096);
            final List<BindingSet> chunk = new ArrayList<>(BASE_CHUNK_SIZE);
            try {
                while (!closed && baseIt.hasNext()) {
                    chunk.clear();
                    while (chunk.size() < BASE_CHUNK_SIZE && !closed && baseIt.hasNext()) {
                        chunk.add(baseIt.next());
                    }
                    if (closed || chunk.isEmpty()) {
                        break;
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new QueryInterruptedException("Query interrupted during eager aggregation");
                    }
                    if (partialCache.size() >= MAX_PARTIAL_CACHE) {
                        partialCache.clear();
                    }
                    final Set<Value> unseen = new LinkedHashSet<>();
                    for (int i = 0, n = chunk.size(); i < n; i++) {
                        final Value kv = keyGet.apply(chunk.get(i));
                        if (kv != null && !partialCache.containsKey(kv)) {
                            unseen.add(kv);
                        }
                    }
                    if (!unseen.isEmpty()) {
                        computePartials(unseen, partialCache, vc);
                        if (closed) {
                            break;
                        }
                    }
                    for (int i = 0, n = chunk.size(); i < n; i++) {
                        final BindingSet row = chunk.get(i);
                        final Value kv = keyGet.apply(row);
                        if (kv == null) {
                            continue;
                        }
                        final PartialState ps = partialCache.get(kv);
                        if (ps == null || ps.rowCount == 0) {
                            continue;
                        }
                        final Object gKey = groupKeyOf(row);
                        Acc[] gAccs = groups.get(gKey);
                        if (gAccs == null) {
                            gAccs = new Acc[specs.length];
                            for (int s = 0; s < specs.length; s++) {
                                gAccs[s] = new Acc(specs[s]);
                            }
                            groups.put(gKey, gAccs);
                        }
                        for (int s = 0; s < specs.length; s++) {
                            gAccs[s].merge(ps.accs[s], vc);
                        }
                    }
                }
            } finally {
                activeIter = null;
                baseIt.close();
            }
            if (closed) {
                results = Collections.emptyIterator();
                return;
            }
            final List<BindingSet> out = new ArrayList<>(groups.size());
            for (final Map.Entry<Object, Acc[]> entry : groups.entrySet()) {
                final MutableBindingSet row = outerBindings.isEmpty()
                        ? context.createBindingSet() : context.createBindingSet(outerBindings);
                bindGroupKey(row, entry.getKey());
                final Acc[] accs = entry.getValue();
                for (int i = 0; i < specs.length; i++) {
                    final Value val = accs[i].finish(vf);
                    if (val != null) {
                        specs[i].outSet().accept(val, row);
                    }
                }
                out.add(row);
            }
            results = out.iterator();
        }

        private void computePartials(final Set<Value> unseen, final Map<Value, PartialState> partialCache,
                final ValueComparator vc) {
            final List<BindingSet> keyRows = new ArrayList<>(unseen.size());
            for (final Value kv : unseen) {
                final MutableBindingSet bs = outerBindings.isEmpty()
                        ? context.createBindingSet() : context.createBindingSet(outerBindings);
                keySet.accept(kv, bs);
                keyRows.add(bs);
            }
            activeKeyBatch.set(keyRows);
            final CloseableIteration<BindingSet> tailIt;
            try {
                tailIt = tailStep.evaluate(outerBindings);
            } finally {
                activeKeyBatch.remove();
            }
            final CloseableIteration<BindingSet> prev = activeIter;
            activeIter = tailIt;
            int checks = 0;
            try {
                while (!closed && tailIt.hasNext()) {
                    if ((++checks & 0x3FF) == 0 && Thread.currentThread().isInterrupted()) {
                        throw new QueryInterruptedException("Query interrupted during eager tail evaluation");
                    }
                    final BindingSet row = tailIt.next();
                    final Value kv = keyGet.apply(row);
                    if (kv == null) {
                        continue;
                    }
                    PartialState ps = partialCache.get(kv);
                    if (ps == null) {
                        final Acc[] accs = new Acc[specs.length];
                        for (int s = 0; s < specs.length; s++) {
                            accs[s] = new Acc(specs[s]);
                        }
                        ps = new PartialState(accs);
                        partialCache.put(kv, ps);
                    }
                    ps.rowCount++;
                    for (int s = 0; s < specs.length; s++) {
                        ps.accs[s].add(row, vc);
                    }
                }
            } finally {
                activeIter = prev;
                tailIt.close();
            }
            for (final Value kv : unseen) {
                partialCache.putIfAbsent(kv, PartialState.EMPTY);
            }
        }

        private Object groupKeyOf(final BindingSet bs) {
            final Value g1 = group1Get.apply(bs);
            final Object k1 = g1 != null ? g1 : UNBOUND_KEY;
            if (group2Get == null) {
                return k1;
            }
            final Value g2 = group2Get.apply(bs);
            return new PairKey(k1, g2 != null ? g2 : UNBOUND_KEY);
        }

        private void bindGroupKey(final MutableBindingSet row, final Object key) {
            if (group2Set == null) {
                if (key != UNBOUND_KEY) {
                    group1Set.accept((Value) key, row);
                }
            } else {
                final PairKey pk = (PairKey) key;
                if (pk.k1() != UNBOUND_KEY) {
                    group1Set.accept((Value) pk.k1(), row);
                }
                if (pk.k2() != UNBOUND_KEY) {
                    group2Set.accept((Value) pk.k2(), row);
                }
            }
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
            final CloseableIteration<BindingSet> it = activeIter;
            if (it != null) {
                it.close();
            }
        }
    }

    private static final class PartialState {
        static final PartialState EMPTY = new PartialState(null);
        final Acc[] accs;
        long rowCount;

        PartialState(final Acc[] accs) {
            this.accs = accs;
        }
    }

    /** Synthetic driver node for precompiling the deduplicated {@code Tail} join spine. */
    static final class KeyBatchPlaceholder extends AbstractQueryModelNode implements TupleExpr {
        private final String keyVar;
        private final Set<String> names;
        private final ThreadLocal<List<BindingSet>> batchRef;

        KeyBatchPlaceholder(final String keyVar, final ThreadLocal<List<BindingSet>> batchRef) {
            this.keyVar = keyVar;
            this.names = Set.of(keyVar);
            this.batchRef = batchRef;
        }

        QueryEvaluationStep step() {
            return bindings -> {
                final List<BindingSet> rows = batchRef.get();
                return new CloseableIteratorIteration<>(rows == null ? Collections.emptyIterator() : rows.iterator());
            };
        }

        @Override
        public Set<String> getBindingNames() {
            return names;
        }

        @Override
        public Set<String> getAssuredBindingNames() {
            return names;
        }

        @Override
        public <X extends Exception> void visit(final QueryModelVisitor<X> visitor) throws X {
            visitor.meetOther(this);
        }

        @Override
        public <X extends Exception> void visitChildren(final QueryModelVisitor<X> visitor) throws X {
        }

        @Override
        public void replaceChildNode(final org.eclipse.rdf4j.query.algebra.QueryModelNode current,
                final org.eclipse.rdf4j.query.algebra.QueryModelNode replacement) {
        }

        @Override
        public KeyBatchPlaceholder clone() {
            return new KeyBatchPlaceholder(keyVar, batchRef);
        }
    }
}
