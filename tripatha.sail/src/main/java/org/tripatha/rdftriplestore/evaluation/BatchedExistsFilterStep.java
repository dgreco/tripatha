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
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryValueEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.ValueExprEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.eclipse.rdf4j.query.algebra.evaluation.util.QueryEvaluationUtil;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;

/**
 * Evaluates a correlated {@code FILTER [NOT] EXISTS} in doubling windows (ARCH.md 20.x, O46) with
 * an adaptive in-memory hash anti-join/semi-join for single-pattern default-graph filters
 * {@code FILTER [NOT] EXISTS { ?s <p> ?o }} (ARCH.md 20.3.22, O54a).
 *
 * <p>When one endpoint of {@code (?s, <p>, ?o)} repeats across many rows (such as Cartesian
 * feature-by-product checks in BSBM BI {@code B04}), fetches {@code (null, <p>, o)} or
 * {@code (s, <p>, null)} once per distinct key into a bounded {@code Map<Value, Set<Value>>}
 * (capped by {@code query.join.prefetchlimit}) and answers each row in O(1) memory instead of
 * issuing millions of point seeks. Falls back cleanly to windowed point lookups on overflow or
 * non-repeating keys, preserving exact SPARQL semantics and input row order.
 */
final class BatchedExistsFilterStep implements QueryEvaluationStep {
    private final QueryEvaluationStep arg;
    private final QueryValueEvaluationStep condition;
    private final StatementPattern driver;
    private final StoreTripleSource<?> source;
    private final JoinWindow windows;
    private final boolean hashEligible;
    private final boolean negated;
    private final IRI predIri;
    private final Function<BindingSet, Value> sGet;
    private final Function<BindingSet, Value> oGet;

    BatchedExistsFilterStep(final QueryEvaluationStep arg, final QueryValueEvaluationStep condition,
            final StatementPattern driver, final StoreTripleSource<?> source, final JoinWindow windows,
            final boolean singlePattern, final boolean negated, final QueryEvaluationContext context) {
        this.arg = arg;
        this.condition = condition;
        this.driver = driver;
        this.source = source;
        this.windows = windows;
        this.negated = negated;
        final Var sv = driver.getSubjectVar();
        final Var pv = driver.getPredicateVar();
        final Var ov = driver.getObjectVar();
        if (singlePattern
                && driver.getContextVar() == null
                && driver.getScope() == StatementPattern.Scope.DEFAULT_CONTEXTS
                && pv != null && pv.hasValue() && pv.getValue() instanceof IRI iri
                && sv != null && !sv.hasValue()
                && ov != null && !ov.hasValue()
                && !sv.getName().equals(ov.getName())) {
            this.hashEligible = true;
            this.predIri = iri;
            this.sGet = context.getValue(sv.getName());
            this.oGet = context.getValue(ov.getName());
        } else {
            this.hashEligible = false;
            this.predIri = null;
            this.sGet = null;
            this.oGet = null;
        }
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        return new BatchedExistsIteration(arg.evaluate(bindings));
    }

    private final class BatchedExistsIteration extends LookAheadIteration<BindingSet> {
        private final CloseableIteration<BindingSet> argRows;
        private int window = windows.first();
        private Iterator<BindingSet> chunk;
        private List<BindingSet> passedChunk;
        private int passedIdx;
        private final AtomicReference<AutoCloseable> prefetch = new AtomicReference<>();
        private volatile boolean closed;

        // O54a adaptive hash anti-join / semi-join state (strictly bounded by prefetchLimit)
        private final long hashCap = source.getConf().getJoinPrefetchLimit();
        private int hashAxis; // 0 = undecided, 1 = byObj (PO), 2 = bySubj (SPO), -1 = disabled
        private long cachedEntries;
        private Map<Value, Set<Value>> hashSets;

        BatchedExistsIteration(final CloseableIteration<BindingSet> argRows) {
            this.argRows = argRows;
        }

        @Override
        protected BindingSet getNextElement() {
            while (!closed) {
                if (passedChunk != null) {
                    if (passedIdx < passedChunk.size()) {
                        return passedChunk.get(passedIdx++);
                    }
                    passedChunk = null;
                }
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
                while (rows.size() < window && !closed && argRows.hasNext()) {
                    rows.add(argRows.next());
                }
                if (closed) {
                    return null;
                }
                if (hashEligible && hashAxis >= 0 && rows.size() >= 16 && tryFilterWithHash(rows)) {
                    window = windows.grow(window);
                    continue;
                }
                final Set<LookupKey> keys = LinkedHashSet.newLinkedHashSet(rows.size());
                for (final BindingSet row : rows) {
                    final LookupKey key = BatchedJoinStep.lookupFor(driver, row);
                    if (key != null && (key.subject() != null || key.object() != null)) {
                        keys.add(key);
                    }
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

        private boolean tryFilterWithHash(final List<BindingSet> rows) {
            final int n = rows.size();
            if (hashAxis == 0) {
                final Set<Value> distinctS = HashSet.newHashSet(n);
                final Set<Value> distinctO = HashSet.newHashSet(n);
                int boundBoth = 0;
                for (int i = 0; i < n; i++) {
                    final BindingSet r = rows.get(i);
                    final Value s = sGet.apply(r);
                    final Value o = oGet.apply(r);
                    if (s instanceof Resource && o != null) {
                        boundBoth++;
                        distinctS.add(s);
                        distinctO.add(o);
                    }
                }
                if (boundBoth < 16) {
                    hashAxis = -1;
                    return false;
                }
                if (distinctO.size() * 2 <= boundBoth && distinctO.size() <= distinctS.size()) {
                    hashAxis = 1;
                    hashSets = new HashMap<>();
                } else if (distinctS.size() * 2 <= boundBoth) {
                    hashAxis = 2;
                    hashSets = new HashMap<>();
                } else {
                    hashAxis = -1;
                    return false;
                }
            }
            final boolean byObj = hashAxis == 1;
            final Set<LookupKey> missingKeys = new LinkedHashSet<>();
            final List<Value> missingVals = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                final BindingSet r = rows.get(i);
                final Value keyVal = byObj ? oGet.apply(r) : sGet.apply(r);
                if (keyVal == null || (!byObj && !(keyVal instanceof Resource))) {
                    continue;
                }
                if (!hashSets.containsKey(keyVal)) {
                    final LookupKey lk = byObj
                            ? LookupKey.of(null, predIri, keyVal)
                            : LookupKey.of((Resource) keyVal, predIri, null);
                    if (missingKeys.add(lk)) {
                        missingVals.add(keyVal);
                    }
                }
            }
            if (!missingKeys.isEmpty()) {
                final StoreTripleSource.Batch fetched = source.fetch(missingKeys, List.of(),
                        () -> "batched exists: " + missingKeys.size() + " " + (byObj ? "PO" : "SPO") + " hash lookup"
                                + (missingKeys.size() == 1 ? "" : "s"));
                if (closed) {
                    return true;
                }
                if (fetched == null) {
                    disableHash();
                    return false;
                }
                final Map<LookupKey, List<Statement>> stmtsMap = fetched.statements();
                int idx = 0;
                for (final LookupKey lk : missingKeys) {
                    final Value val = missingVals.get(idx++);
                    final List<Statement> list = stmtsMap.get(lk);
                    if (list == null) {
                        disableHash();
                        return false;
                    }
                    final int sz = list.size();
                    if (cachedEntries + sz > hashCap) {
                        disableHash();
                        return false;
                    }
                    if (sz == 0) {
                        hashSets.put(val, Set.of());
                    } else {
                        final Set<Value> set = HashSet.newHashSet(sz);
                        for (int j = 0; j < sz; j++) {
                            set.add(byObj ? list.get(j).getSubject() : list.get(j).getObject());
                        }
                        hashSets.put(val, set);
                        cachedEntries += sz;
                    }
                }
            }
            final List<BindingSet> passed = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                final BindingSet r = rows.get(i);
                final Value s = sGet.apply(r);
                final Value o = oGet.apply(r);
                final boolean rowPasses;
                if (s != null && !(s instanceof Resource)) {
                    rowPasses = negated;
                } else if (byObj && o != null) {
                    final Set<Value> set = hashSets.get(o);
                    final boolean exists = s == null ? !set.isEmpty() : set.contains(s);
                    rowPasses = negated ? !exists : exists;
                } else if (!byObj && s instanceof Resource) {
                    final Set<Value> set = hashSets.get(s);
                    final boolean exists = o == null ? !set.isEmpty() : set.contains(o);
                    rowPasses = negated ? !exists : exists;
                } else {
                    rowPasses = passes(r);
                }
                if (rowPasses) {
                    passed.add(r);
                }
            }
            if (!passed.isEmpty()) {
                passedChunk = passed;
                passedIdx = 0;
            }
            return true;
        }

        private void disableHash() {
            hashAxis = -1;
            hashSets = null;
            cachedEntries = 0L;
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
            passedChunk = null;
            hashSets = null;
            try {
                releasePrefetch();
            } finally {
                argRows.close();
            }
        }
    }
}
