package org.tripatha.rdftriplestore.evaluation;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDF4J;
import org.eclipse.rdf4j.model.vocabulary.SESAME;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.DefaultEvaluationStrategy;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;

/**
 * A nested-loop join (same results and order as RDF4J's {@code JoinIterator}) whose right-hand
 * statement lookups are fetched in batches: it reads a window of left rows, works out the lookup
 * each of them will make, fetches them all with one batch scan per table, and then runs RDF4J's
 * own right-hand step for each row against those prefetched statements.
 *
 * <p>Uses the same growing windows as {@link EntityPrefetchStep}. A small {@code LIMIT}
 * can reduce the first window without changing how many rows the join can produce.
 */
final class BatchedJoinStep implements QueryEvaluationStep {
    private final QueryEvaluationStep left;
    private final QueryEvaluationStep right;
    private final StoreStatementPatternStep directRight;
    private final StatementPattern rightPattern;
    private final LookupExtractor extractor;
    private final StoreTripleSource<?> source;
    private final JoinWindow windows;

    BatchedJoinStep(final QueryEvaluationStep left, final QueryEvaluationStep right,
            final StatementPattern rightPattern, final StoreTripleSource<?> source, final JoinWindow windows,
            final QueryEvaluationContext context) {
        this.left = left;
        this.right = right;
        this.directRight = right instanceof StoreStatementPatternStep direct ? direct : null;
        this.rightPattern = rightPattern;
        this.extractor = new LookupExtractor(rightPattern, context);
        this.source = source;
        this.windows = windows;
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) {
        return directRight != null
                ? new DirectBatchedJoinIteration(left.evaluate(bindings))
                : new BatchedJoinIteration(left.evaluate(bindings));
    }

    /** @return the lookup RDF4J's statement-pattern step will make for these bindings, or null for none. */
    static LookupKey lookupFor(final StatementPattern sp, final BindingSet bindings) {
        final Value s = value(sp.getSubjectVar(), bindings);
        final Value p = value(sp.getPredicateVar(), bindings);
        final Value o = value(sp.getObjectVar(), bindings);
        if ((s != null && !(s instanceof Resource)) || (p != null && !(p instanceof IRI)) || isLangLiteral(o)) {
            return null;
        }
        final Value c = value(sp.getContextVar(), bindings);
        if (c == null) {
            return LookupKey.of((Resource) s, (IRI) p, o);
        }
        if (RDF4J.NIL.equals(c) || SESAME.NIL.equals(c)) {
            return LookupKey.of((Resource) s, (IRI) p, o, (Resource) null);
        }
        if (!(c instanceof Resource)) {
            return null;
        }
        return LookupKey.of((Resource) s, (IRI) p, o, (Resource) c);
    }

    /**
     * Adds the lookup a row will make for a pattern: to {@code counted} when the pattern's object
     * is used nowhere else and the row can be counted ({@link CountedPattern}, ARCH.md 20.2.7, O26),
     * else to {@code keys}.
     */
    static void addKey(final StatementPattern sp, final BindingSet row, final Set<LookupKey> keys, final Set<LookupKey> counted) {
        final LookupKey count = sp instanceof CountedPattern ? CountedPattern.countKey(sp, row) : null;
        if (count != null) {
            counted.add(count);
            return;
        }
        final LookupKey key = lookupFor(sp, row);
        if (key != null) {
            keys.add(key);
        }
    }

    /**
     * Precompiled slot-based {@link LookupKey} extractor for one {@link StatementPattern}: uses
     * {@link QueryEvaluationContext#getValue(String)} so {@code ArrayBindingSet} rows are read by
     * integer slot instead of linear variable-name lookup (ARCH.md 20.3.19, O51d).
     */
    static final class LookupExtractor {
        private final boolean countedPattern;
        private final Value sConst;
        private final Value pConst;
        private final Value oConst;
        private final Value cConst;
        private final boolean hasContextVar;
        private final Function<BindingSet, Value> sGet;
        private final Function<BindingSet, Value> pGet;
        private final Function<BindingSet, Value> oGet;
        private final Function<BindingSet, Value> cGet;

        LookupExtractor(final StatementPattern sp, final QueryEvaluationContext context) {
            this.countedPattern = sp instanceof CountedPattern;
            final Var sv = sp.getSubjectVar();
            final Var pv = sp.getPredicateVar();
            final Var ov = sp.getObjectVar();
            final Var cv = sp.getContextVar();
            this.sConst = sv != null && sv.hasValue() ? sv.getValue() : null;
            this.pConst = pv != null && pv.hasValue() ? pv.getValue() : null;
            this.oConst = ov != null && ov.hasValue() ? ov.getValue() : null;
            this.cConst = cv != null && cv.hasValue() ? cv.getValue() : null;
            this.hasContextVar = cv != null;
            this.sGet = sv != null && !sv.hasValue() ? getter(sv, context) : null;
            this.pGet = pv != null && !pv.hasValue() ? getter(pv, context) : null;
            this.oGet = ov != null && !ov.hasValue() ? getter(ov, context) : null;
            this.cGet = cv != null && !cv.hasValue() ? getter(cv, context) : null;
        }

        private static Function<BindingSet, Value> getter(final Var var, final QueryEvaluationContext context) {
            return context != null ? context.getValue(var.getName()) : bs -> bs.getValue(var.getName());
        }

        /**
         * True when this pattern is a cheap selective filter suitable for stage-1 prefetching
         * ahead of sibling patterns in {@link EntityPrefetchStep} (O59): either a counted
         * predicate-existence check ({@code ?s <p> ?unused}) or a ground-object check
         * ({@code ?s <p> <o>}).
         */
        boolean isStageFilter() {
            if (hasContextVar || !(pConst instanceof IRI)) {
                return false;
            }
            return (countedPattern && oConst == null) || (!countedPattern && oConst != null);
        }

        /**
         * True when this stage-1 filter matched at least one statement for {@code row} in
         * {@code stageBatch} or the query's caches (O59).
         */
        boolean matchesStageBatch(final BindingSet row, final StoreTripleSource.Batch stageBatch,
                final StoreTripleSource<?> source) {
            final Value s = sConst != null ? sConst : (sGet != null ? sGet.apply(row) : null);
            final Value p = pConst != null ? pConst : (pGet != null ? pGet.apply(row) : null);
            final Value o = oConst != null ? oConst : (oGet != null ? oGet.apply(row) : null);
            if (!(s instanceof Resource r) || !(p instanceof IRI pred) || isLangLiteral(o)) {
                return true;
            }
            final LookupKey key = LookupKey.of(r, pred, o);
            return source.matchesStageBatch(key, countedPattern && o == null, stageBatch);
        }

        /**
         * True when this pattern is already covered by an active {@link AdaptivePredicateCache}
         * table in RAM and returns zero matches for {@code row} (O55d).
         */
        boolean isAdaptiveNoMatch(final BindingSet row, final StoreTripleSource<?> source) {
            if (hasContextVar) {
                return false;
            }
            final Value s = sConst != null ? sConst : (sGet != null ? sGet.apply(row) : null);
            final Value p = pConst != null ? pConst : (pGet != null ? pGet.apply(row) : null);
            final Value o = oConst != null ? oConst : (oGet != null ? oGet.apply(row) : null);
            if (!(s instanceof Resource r) || !(p instanceof IRI pred)) {
                return false;
            }
            if (countedPattern && o == null) {
                return source.lookupAdaptiveCount(r, pred) == 0L;
            }
            return source.lookupAdaptiveRaw(r, pred, o) == AdaptivePredicateCache.NO_MATCH;
        }

        void addKey(final BindingSet row, final Set<LookupKey> keys, final Set<LookupKey> counted,
                final boolean requireSubjectOrObject) {
            final Value s = sConst != null ? sConst : (sGet != null ? sGet.apply(row) : null);
            final Value p = pConst != null ? pConst : (pGet != null ? pGet.apply(row) : null);
            final Value o = oConst != null ? oConst : (oGet != null ? oGet.apply(row) : null);
            if ((s != null && !(s instanceof Resource)) || (p != null && !(p instanceof IRI)) || isLangLiteral(o)) {
                return;
            }
            final Value c = cConst != null ? cConst : (cGet != null ? cGet.apply(row) : null);
            final LookupKey key;
            final boolean defaultGraphOnly;
            if (c == null) {
                key = LookupKey.of((Resource) s, (IRI) p, o);
                defaultGraphOnly = false;
            } else if (RDF4J.NIL.equals(c) || SESAME.NIL.equals(c)) {
                key = LookupKey.of((Resource) s, (IRI) p, o, (Resource) null);
                defaultGraphOnly = true;
            } else if (c instanceof Resource r) {
                key = LookupKey.of((Resource) s, (IRI) p, o, r);
                defaultGraphOnly = false;
            } else {
                return;
            }
            if (countedPattern && o == null && s != null && p != null && (!hasContextVar || c != null) && !defaultGraphOnly) {
                counted.add(key);
                return;
            }
            if (!requireSubjectOrObject || s != null || o != null) {
                keys.add(key);
            }
        }
    }

    private static boolean isLangLiteral(final Value v) {
        if (v instanceof Literal lit) {
            final IRI dt = lit.getDatatype();
            return RDF.LANGSTRING.equals(dt) || RDF.DIRLANGSTRING.equals(dt);
        }
        return false;
    }

    private static Value value(final Var var, final BindingSet bindings) {
        return var == null ? null : DefaultEvaluationStrategy.getVarValue(var, bindings);
    }

    private final class BatchedJoinIteration extends LookAheadIteration<BindingSet> {
        private final CloseableIteration<BindingSet> leftRows;
        private int window = windows.first();
        private Iterator<BindingSet> chunk;
        private final AtomicReference<AutoCloseable> prefetch = new AtomicReference<>();
        private final AtomicReference<CloseableIteration<BindingSet>> current = new AtomicReference<>();
        private volatile boolean closed;

        BatchedJoinIteration(final CloseableIteration<BindingSet> leftRows) {
            this.leftRows = leftRows;
        }

        @Override
        protected BindingSet getNextElement() {
            while (!closed) {
                final CloseableIteration<BindingSet> cur = current.get();
                if (cur != null) {
                    if (cur.hasNext()) {
                        return cur.next();
                    }
                    closeCurrent();
                }
                if (closed) {
                    return null;
                }
                if (chunk != null && chunk.hasNext()) {
                    final CloseableIteration<BindingSet> nextRight = right.evaluate(chunk.next());
                    current.set(nextRight);
                    if (closed) {
                        closeCurrent();
                        return null;
                    }
                    continue;
                }
                releasePrefetch();
                if (closed || !leftRows.hasNext()) {
                    return null;
                }
                final List<BindingSet> rows = new ArrayList<>(window);
                final boolean isCounted = rightPattern instanceof CountedPattern;
                final Set<LookupKey> keys = isCounted ? LinkedHashSet.newLinkedHashSet(1) : LinkedHashSet.newLinkedHashSet(window);
                final Set<LookupKey> counted = isCounted ? LinkedHashSet.newLinkedHashSet(window) : LinkedHashSet.newLinkedHashSet(1);
                while (rows.size() < window && !closed && leftRows.hasNext()) {
                    final BindingSet row = leftRows.next();
                    rows.add(row);
                    extractor.addKey(row, keys, counted, false);
                }
                if (closed) {
                    return null;
                }
                if (keys.size() + counted.size() > 0 && rows.size() > 1) {
                    prefetch.set(source.prefetch(keys, counted));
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

        private void closeCurrent() {
            final CloseableIteration<BindingSet> cur = current.getAndSet(null);
            if (cur != null) {
                cur.close();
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
                try {
                    closeCurrent();
                } finally {
                    releasePrefetch();
                }
            } finally {
                leftRows.close();
            }
        }
    }

    /**
     * Direct batched join for a plain default-graph {@link StoreStatementPatternStep} right-hand
     * side (ARCH.md 20.3.21, O53a): keeps each row's {@link LookupKey} alongside the window and
     * binds statements straight out of the fetched batch map without re-hashing keys or wrapping
     * per-row iterations. Falls back to {@code directRight.evaluate(row)} on batch overflow,
     * single-row windows, or unbatched keys (e.g. full scans).
     */
    private final class DirectBatchedJoinIteration extends LookAheadIteration<BindingSet> {
        private final CloseableIteration<BindingSet> leftRows;
        private int window = windows.first();
        private List<BindingSet> rows;
        private LookupKey[] rowKeys;
        private Map<LookupKey, List<Statement>> batchMap;
        private int rowIdx;
        private BindingSet currentLeft;
        private LookupKey currentKey;
        private List<Statement> currentStmts;
        private int stmtIdx;
        private List<Value> rawValueList;
        private int rawValueIdx;
        private int rawSemiJoinLeft;
        private Resource rawSubj;
        private IRI rawPred;
        private Value rawObj;
        private boolean rawSFree;
        private boolean rawOFree;
        private final Value[] spoBuf = new Value[3];
        private boolean adaptiveStreaming;
        private final AtomicReference<CloseableIteration<BindingSet>> fallback = new AtomicReference<>();
        private volatile boolean closed;

        DirectBatchedJoinIteration(final CloseableIteration<BindingSet> leftRows) {
            this.leftRows = leftRows;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected BindingSet getNextElement() {
            while (!closed) {
                final CloseableIteration<BindingSet> fb = fallback.get();
                if (fb != null) {
                    if (fb.hasNext()) {
                        return fb.next();
                    }
                    closeFallback();
                }
                if (rawSemiJoinLeft > 0) {
                    rawSemiJoinLeft--;
                    final BindingSet bound = directRight.bindRawValue(currentLeft, false, false, null, rawSubj, rawPred, rawObj);
                    if (bound != null) {
                        return bound;
                    }
                    continue;
                }
                if (rawValueList != null) {
                    final int size = rawValueList.size();
                    while (rawValueIdx < size) {
                        final BindingSet bound = directRight.bindRawValue(currentLeft, rawSFree, rawOFree,
                                rawValueList.get(rawValueIdx++), rawSubj, rawPred, rawObj);
                        if (bound != null) {
                            return bound;
                        }
                    }
                    rawValueList = null;
                }
                if (currentStmts != null) {
                    final int size = currentStmts.size();
                    while (stmtIdx < size) {
                        final BindingSet bound = directRight.bindForKey(currentLeft, currentKey, currentStmts.get(stmtIdx++));
                        if (bound != null) {
                            return bound;
                        }
                    }
                    currentStmts = null;
                }
                if (closed) {
                    return null;
                }
                if (rows != null && rowIdx < rows.size()) {
                    final BindingSet leftRow = rows.get(rowIdx);
                    final LookupKey key = rowKeys[rowIdx++];
                    if (key == null) {
                        continue; // incompatible term kind (e.g. literal in subject position)
                    }
                    final Object adaptive = source.lookupAdaptiveRaw(key.subject(), key.predicate(), key.object());
                    if (adaptive != null) {
                        adaptiveStreaming = true;
                        if (adaptive == AdaptivePredicateCache.NO_MATCH) {
                            continue;
                        }
                        currentLeft = leftRow;
                        rawSubj = key.subject();
                        rawPred = key.predicate();
                        rawObj = key.object();
                        rawSFree = rawSubj == null;
                        rawOFree = rawObj == null;
                        if (adaptive instanceof Integer mult) {
                            rawSemiJoinLeft = mult.intValue();
                            continue;
                        }
                        if (adaptive instanceof Value v) {
                            final BindingSet bound = directRight.bindRawValue(currentLeft, rawSFree, rawOFree, v, rawSubj, rawPred, rawObj);
                            if (bound != null) {
                                return bound;
                            }
                            continue;
                        }
                        rawValueList = (List<Value>) adaptive;
                        rawValueIdx = 0;
                        continue;
                    }
                    if (batchMap != null) {
                        final List<Statement> stmts = batchMap.get(key);
                        if (stmts != null) {
                            source.recordCacheHit();
                            if (stmts.isEmpty()) {
                                continue;
                            }
                            currentLeft = leftRow;
                            currentKey = key;
                            currentStmts = stmts;
                            stmtIdx = 0;
                            continue;
                        }
                    }
                    final CloseableIteration<BindingSet> nextRight = directRight.evaluate(leftRow);
                    fallback.set(nextRight);
                    if (closed) {
                        closeFallback();
                        return null;
                    }
                    continue;
                }
                rows = null;
                rowKeys = null;
                batchMap = null;
                if (closed || !leftRows.hasNext()) {
                    return null;
                }
                // Once an adaptive semi-join or predicate table covers this join, stream left rows
                // directly through the hash map with zero window buffering or LookupKey boxing (O55b/c).
                if (adaptiveStreaming) {
                    final BindingSet leftRow = leftRows.next();
                    final Object adaptive = directRight.lookupAdaptiveForRow(leftRow, spoBuf);
                    if (adaptive != null) {
                        if (adaptive == AdaptivePredicateCache.NO_MATCH) {
                            continue;
                        }
                        currentLeft = leftRow;
                        rawSubj = (Resource) spoBuf[0];
                        rawPred = (IRI) spoBuf[1];
                        rawObj = spoBuf[2];
                        rawSFree = rawSubj == null;
                        rawOFree = rawObj == null;
                        if (adaptive instanceof Integer mult) {
                            rawSemiJoinLeft = mult.intValue();
                            continue;
                        }
                        if (adaptive instanceof Value v) {
                            final BindingSet bound = directRight.bindRawValue(currentLeft, rawSFree, rawOFree, v, rawSubj, rawPred, rawObj);
                            if (bound != null) {
                                return bound;
                            }
                            continue;
                        }
                        rawValueList = (List<Value>) adaptive;
                        rawValueIdx = 0;
                        continue;
                    }
                    // Shape changed (e.g. a previously bound variable became unbound): fall back to batching.
                    adaptiveStreaming = false;
                    final CloseableIteration<BindingSet> nextRight = directRight.evaluate(leftRow);
                    fallback.set(nextRight);
                    if (closed) {
                        closeFallback();
                        return null;
                    }
                    continue;
                }
                final List<BindingSet> nextRows = new ArrayList<>(window);
                final LookupKey[] nextKeys = new LookupKey[window];
                final Set<LookupKey> uniqueKeys = LinkedHashSet.newLinkedHashSet(window);
                int count = 0;
                while (count < window && !closed && leftRows.hasNext()) {
                    final BindingSet row = leftRows.next();
                    nextRows.add(row);
                    final LookupKey key = directRight.lookupKey(row);
                    nextKeys[count++] = key;
                    if (key != null) {
                        uniqueKeys.add(key);
                    }
                }
                if (closed) {
                    return null;
                }
                if (!uniqueKeys.isEmpty() && count > 1) {
                    final StoreTripleSource.Batch fetched = source.fetchDirect(uniqueKeys);
                    if (closed) {
                        return null;
                    }
                    batchMap = fetched == null ? null : fetched.statements();
                }
                window = windows.grow(window);
                rows = nextRows;
                rowKeys = nextKeys;
                rowIdx = 0;
            }
            return null;
        }

        private void closeFallback() {
            final CloseableIteration<BindingSet> fb = fallback.getAndSet(null);
            if (fb != null) {
                fb.close();
            }
        }

        @Override
        protected void handleClose() {
            closed = true;
            currentStmts = null;
            rawValueList = null;
            rawSemiJoinLeft = 0;
            rows = null;
            rowKeys = null;
            batchMap = null;
            try {
                closeFallback();
            } finally {
                leftRows.close();
            }
        }
    }
}
