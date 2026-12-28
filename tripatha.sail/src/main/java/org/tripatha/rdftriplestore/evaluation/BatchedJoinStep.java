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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.api.resolver.RyaToRdfConversions;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.tripatha.store.query.RyaStoreQueryEngine;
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
    private final ValueRangePattern rangedRight;
    private final StatementPattern rightPattern;
    private final LookupExtractor extractor;
    private final StoreTripleSource<?> source;
    private final JoinWindow windows;

    BatchedJoinStep(final QueryEvaluationStep left, final QueryEvaluationStep right,
            final StatementPattern rightPattern, final StoreTripleSource<?> source, final JoinWindow windows,
            final QueryEvaluationContext context) {
        this.left = left;
        this.right = right;
        if (right instanceof StoreStatementPatternStep direct) {
            this.directRight = direct;
            this.rangedRight = null;
        } else if (rightPattern instanceof ValueRangePattern ranged
                && right instanceof org.eclipse.rdf4j.query.algebra.evaluation.impl.evaluationsteps.StatementPatternQueryEvaluationStep
                && ranged.getContextVar() == null
                && !ranged.getRanges().isEmpty()) {
            this.directRight = new StoreStatementPatternStep(ranged, source, context);
            this.rangedRight = ranged;
        } else {
            this.directRight = null;
            this.rangedRight = null;
        }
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
     *
     * <p>When cumulative probes against a large constant predicate {@code (?s, <p>, ?o)} exceed
     * the sequential-scan break-even point ({@code O63}), buffers bounded left-side chunks into
     * a raw UTF-8 subject-bytes hash map and streams {@code po} once per chunk without decoding
     * non-matching objects.
     */
    private final class DirectBatchedJoinIteration extends LookAheadIteration<BindingSet> {
        private static final long STREAM_MIN_PROBES = 32_768L;
        private static final long STREAM_MIN_PRED_CARD = AdaptivePredicateCache.MAX_SEMIJOIN_CARD + 1L;
        private static final long STREAM_MAX_PRED_CARD = 500_000_000L;
        private static final int STREAM_CHUNK_ROWS = 131_072;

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
        private long cumulativeProbes;
        private long streamTrigger = -1L;
        private final AtomicReference<CloseableIteration<RyaStoreQueryEngine.MatchedObject>> streamScan = new AtomicReference<>();
        private Resource streamSubj;
        private IRI streamPred;
        private Value streamObj;
        private List<BindingSet> streamLeftList;
        private int streamLeftIdx;
        private List<BindingSet> deferredRows;
        private int deferredIdx;
        private final AtomicReference<CloseableIteration<BindingSet>> fallback = new AtomicReference<>();
        private volatile boolean closed;

        DirectBatchedJoinIteration(final CloseableIteration<BindingSet> leftRows) {
            this.leftRows = leftRows;
        }

        private boolean hasMoreLeft() {
            return (deferredRows != null && deferredIdx < deferredRows.size()) || leftRows.hasNext();
        }

        private BindingSet nextLeft() {
            if (deferredRows != null) {
                if (deferredIdx < deferredRows.size()) {
                    final BindingSet row = deferredRows.get(deferredIdx++);
                    if (deferredIdx >= deferredRows.size()) {
                        deferredRows = null;
                        deferredIdx = 0;
                    }
                    return row;
                }
                deferredRows = null;
                deferredIdx = 0;
            }
            return leftRows.next();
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
                if (streamLeftList != null) {
                    final int size = streamLeftList.size();
                    while (streamLeftIdx < size) {
                        final BindingSet bound = directRight.bindRawValue(streamLeftList.get(streamLeftIdx++),
                                false, true, streamObj, streamSubj, streamPred, null);
                        if (bound != null) {
                            return bound;
                        }
                    }
                    streamLeftList = null;
                }
                final CloseableIteration<RyaStoreQueryEngine.MatchedObject> ss = streamScan.get();
                if (ss != null) {
                    while (!closed && ss.hasNext()) {
                        final RyaStoreQueryEngine.MatchedObject hit = ss.next();
                        final SubjectEntry entry = (SubjectEntry) hit.leftPayload();
                        final Value objVal = RyaToRdfConversions.convertValue(hit.object());
                        if (entry.left instanceof BindingSet single) {
                            final BindingSet bound = directRight.bindRawValue(single, false, true, objVal,
                                    entry.subject, streamPred, null);
                            if (bound != null) {
                                return bound;
                            }
                        } else {
                            streamSubj = entry.subject;
                            streamObj = objVal;
                            streamLeftList = (List<BindingSet>) entry.left;
                            streamLeftIdx = 0;
                            break;
                        }
                    }
                    if (streamLeftList != null) {
                        continue;
                    }
                    closeStreamScan();
                    continue;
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
                    final CloseableIteration<BindingSet> nextRight = right.evaluate(leftRow);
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
                if (closed || !hasMoreLeft()) {
                    return null;
                }
                // Once an adaptive semi-join or predicate table covers this join, stream left rows
                // directly through the hash map with zero window buffering or LookupKey boxing (O55b/c).
                if (adaptiveStreaming) {
                    final BindingSet leftRow = nextLeft();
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
                    final CloseableIteration<BindingSet> nextRight = right.evaluate(leftRow);
                    fallback.set(nextRight);
                    if (closed) {
                        closeFallback();
                        return null;
                    }
                    continue;
                }
                if (deferredRows == null && maybeStartStreamingHashJoin()) {
                    continue;
                }
                final List<BindingSet> nextRows = new ArrayList<>(window);
                final LookupKey[] nextKeys = new LookupKey[window];
                final Set<LookupKey> uniqueKeys = LinkedHashSet.newLinkedHashSet(window);
                int count = 0;
                while (count < window && !closed && hasMoreLeft()) {
                    final BindingSet row = nextLeft();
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
                cumulativeProbes += uniqueKeys.size();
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

        private boolean maybeStartStreamingHashJoin() {
            if (streamTrigger == Long.MAX_VALUE || !leftRows.hasNext()) {
                return false;
            }
            final long testTrigger = Long.getLong("tripatha.test.streamHashTrigger", 0L);
            final long minCheck = testTrigger > 0L ? testTrigger : STREAM_MIN_PROBES;
            if (cumulativeProbes < minCheck) {
                return false;
            }
            final IRI constPred = directRight.constantPredicate();
            if (constPred == null || directRight.constantObject() != null || directRight.isSubjectConstant()) {
                streamTrigger = Long.MAX_VALUE;
                return false;
            }
            if (streamTrigger < 0L) {
                if (testTrigger > 0L) {
                    streamTrigger = testTrigger;
                } else {
                    final long pCard = source.predicateCount(constPred);
                    final long scanCard;
                    if (rangedRight != null) {
                        final double est = rangedRight.estimate(pCard > 0L ? pCard : 1_000_000L);
                        scanCard = pCard > 0L ? Math.min(pCard, Math.max(1L, Math.round(est)))
                                : Math.max(1L, Math.round(est));
                    } else {
                        scanCard = pCard;
                    }
                    if (scanCard < STREAM_MIN_PRED_CARD || scanCard > STREAM_MAX_PRED_CARD) {
                        streamTrigger = Long.MAX_VALUE;
                        return false;
                    }
                    final int cost = Math.max(4, source.lookupCost());
                    final long ratio = cost <= 10 ? 2L : Math.max(2L, cost / 2L);
                    streamTrigger = Math.max(STREAM_MIN_PROBES, scanCard / ratio);
                }
            }
            if (cumulativeProbes < streamTrigger) {
                return false;
            }
            final int minChunk = testTrigger > 0L
                    ? Math.max(1, (int) Math.min(testTrigger, 1024L))
                    : Math.max(2_048, (int) Math.min(streamTrigger / 2L, 16_384L));
            final List<BindingSet> buffered = new ArrayList<>(Math.min(STREAM_CHUNK_ROWS, Math.max(minChunk, 4096)));
            final List<BindingSet> otherRows = new ArrayList<>(0);
            int eligibleCount = 0;
            while (buffered.size() < STREAM_CHUNK_ROWS && !closed && leftRows.hasNext()) {
                final BindingSet row = leftRows.next();
                final LookupKey key = directRight.lookupKey(row);
                if (key == null) {
                    continue;
                }
                if (key.subject() != null && key.object() == null && constPred.equals(key.predicate())) {
                    buffered.add(row);
                    eligibleCount++;
                } else {
                    otherRows.add(row);
                }
            }
            if (closed) {
                return false;
            }
            if (eligibleCount < minChunk) {
                // Remaining left stream is small: finish via normal batched lookup instead of scanning po.
                streamTrigger = Long.MAX_VALUE;
                if (!otherRows.isEmpty()) {
                    buffered.addAll(otherRows);
                }
                if (!buffered.isEmpty()) {
                    deferredRows = buffered;
                    deferredIdx = 0;
                }
                return false;
            }
            final RawSubjectLeftMap leftMap = new RawSubjectLeftMap(eligibleCount);
            for (int i = 0; i < buffered.size(); i++) {
                final BindingSet row = buffered.get(i);
                final LookupKey key = directRight.lookupKey(row);
                if (key != null && key.subject() != null) {
                    leftMap.put(key.subject(), row);
                }
            }
            final CloseableIteration<RyaStoreQueryEngine.MatchedObject> scan = openStreamScan(constPred, leftMap);
            if (scan == null) {
                streamTrigger = Long.MAX_VALUE;
                if (!otherRows.isEmpty()) {
                    buffered.addAll(otherRows);
                }
                deferredRows = buffered;
                deferredIdx = 0;
                return false;
            }
            streamPred = constPred;
            streamScan.set(scan);
            if (closed) {
                closeStreamScan();
                return false;
            }
            if (!otherRows.isEmpty()) {
                deferredRows = otherRows;
                deferredIdx = 0;
            }
            return true;
        }

        /**
         * Opens a single or {@code po}-sliced parallel streaming hash-join scan (O63/O63b):
         * {@link RawSubjectLeftMap#get} is lock-free and read-only, so slice threads probe
         * concurrently into a bounded {@link SliceQueue}.
         */
        private CloseableIteration<RyaStoreQueryEngine.MatchedObject> openStreamScan(final IRI pred,
                final RawSubjectLeftMap leftMap) {
            final int wanted = Math.max(1, source.mergeSlices());
            final List<byte[]> bounds = wanted > 1 ? source.predicateBoundaries(pred, wanted) : List.of();
            if (bounds.isEmpty()) {
                return rangedRight != null
                        ? source.scanValueRangesForSubjects(pred, rangedRight.getRanges(), leftMap::get, null, null)
                        : source.scanPredicateForSubjects(pred, leftMap::get);
            }
            final int count = bounds.size() + 1;
            final List<CloseableIteration<RyaStoreQueryEngine.MatchedObject>> scans = new ArrayList<>(count);
            boolean ok = false;
            try {
                for (int i = 0; i < count; i++) {
                    final byte[] from = i == 0 ? null : bounds.get(i - 1);
                    final byte[] to = i == count - 1 ? null : bounds.get(i);
                    final CloseableIteration<RyaStoreQueryEngine.MatchedObject> slice = rangedRight != null
                            ? source.scanValueRangesForSubjects(pred, rangedRight.getRanges(), leftMap::get, from, to)
                            : source.scanPredicateForSubjects(pred, leftMap::get, from, to);
                    if (slice == null) {
                        return null;
                    }
                    scans.add(slice);
                }
                ok = true;
            } finally {
                if (!ok) {
                    for (final CloseableIteration<RyaStoreQueryEngine.MatchedObject> s : scans) {
                        try {
                            s.close();
                        } catch (final RuntimeException ignored) {
                        }
                    }
                }
            }
            final SliceQueue<RyaStoreQueryEngine.MatchedObject> queue = new SliceQueue<>(16, count);
            for (final CloseableIteration<RyaStoreQueryEngine.MatchedObject> slice : scans) {
                SubjectMergeStep.SLICE_THREADS.execute(() -> {
                    int chunkSize = 32;
                    try (slice) {
                        List<RyaStoreQueryEngine.MatchedObject> batch = new ArrayList<>(chunkSize);
                        while (!queue.stopped() && slice.hasNext()) {
                            batch.add(slice.next());
                            if (batch.size() >= chunkSize) {
                                queue.put(batch);
                                chunkSize = Math.min(1024, chunkSize * 2);
                                batch = new ArrayList<>(chunkSize);
                            }
                        }
                        if (!batch.isEmpty()) {
                            queue.put(batch);
                        }
                    } catch (final Throwable t) {
                        queue.fail(t);
                        return;
                    }
                    queue.finish();
                });
            }
            return new LookAheadIteration<>() {
                @Override
                protected RyaStoreQueryEngine.MatchedObject getNextElement() {
                    return queue.take();
                }

                @Override
                protected void handleClose() {
                    queue.cancel();
                    for (final CloseableIteration<RyaStoreQueryEngine.MatchedObject> s : scans) {
                        try {
                            s.close();
                        } catch (final RuntimeException ignored) {
                        }
                    }
                }
            };
        }

        private void closeStreamScan() {
            final CloseableIteration<RyaStoreQueryEngine.MatchedObject> ss = streamScan.getAndSet(null);
            if (ss != null) {
                ss.close();
            }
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
            streamLeftList = null;
            deferredRows = null;
            rows = null;
            rowKeys = null;
            batchMap = null;
            try {
                try {
                    closeStreamScan();
                } finally {
                    closeFallback();
                }
            } finally {
                leftRows.close();
            }
        }
    }

    /** Left-side hash-table entry pairing one distinct subject with its matching left row(s) (O63). */
    private static final class SubjectEntry {
        final Resource subject;
        Object left; // BindingSet for 1 row, or List<BindingSet> for duplicates

        SubjectEntry(final Resource subject, final BindingSet first) {
            this.subject = subject;
            this.left = first;
        }

        @SuppressWarnings("unchecked")
        void add(final BindingSet row) {
            if (left instanceof List<?> list) {
                ((List<BindingSet>) list).add(row);
            } else {
                final List<BindingSet> multi = new ArrayList<>(2);
                multi.add((BindingSet) left);
                multi.add(row);
                left = multi;
            }
        }
    }

    /**
     * Compact open-addressing hash map keyed by raw UTF-8 subject bytes for {@code O63} streaming
     * {@code po} hash-joins: probes {@code (row, subjStart, subjEnd)} directly with zero allocation.
     */
    private static final class RawSubjectLeftMap {
        private byte[][] keys;
        private SubjectEntry[] values;
        private int mask;
        private int size;
        private int resizeAt;

        RawSubjectLeftMap(final int expectedEntries) {
            int cap = 64;
            final long wanted = Math.max(64L, ((long) expectedEntries * 10L) / 7L + 1L);
            while (cap < wanted && cap < (1 << 22)) {
                cap <<= 1;
            }
            this.keys = new byte[cap][];
            this.values = new SubjectEntry[cap];
            this.mask = cap - 1;
            this.resizeAt = (cap * 7) / 10;
        }

        void put(final Resource subject, final BindingSet row) {
            if (size >= resizeAt) {
                rehash();
            }
            final String s = subject instanceof IRI ? subject.stringValue()
                    : RdfToRyaConversions.convertResource(subject).getData();
            final byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            int slot = hashSlice(utf8, 0, utf8.length) & mask;
            while (true) {
                final byte[] existing = keys[slot];
                if (existing == null) {
                    keys[slot] = utf8;
                    values[slot] = new SubjectEntry(subject, row);
                    size++;
                    return;
                }
                if (Arrays.equals(existing, utf8)) {
                    values[slot].add(row);
                    return;
                }
                slot = (slot + 1) & mask;
            }
        }

        SubjectEntry get(final byte[] row, final int subjStart, final int subjEnd) {
            final int len = subjEnd - subjStart;
            int slot = hashSlice(row, subjStart, subjEnd) & mask;
            while (true) {
                final byte[] existing = keys[slot];
                if (existing == null) {
                    return null;
                }
                if (existing.length == len && Arrays.equals(existing, 0, len, row, subjStart, subjEnd)) {
                    return values[slot];
                }
                slot = (slot + 1) & mask;
            }
        }

        private void rehash() {
            final byte[][] oldKeys = keys;
            final SubjectEntry[] oldVals = values;
            final int newCap = oldKeys.length << 1;
            final byte[][] newKeys = new byte[newCap][];
            final SubjectEntry[] newVals = new SubjectEntry[newCap];
            final int newMask = newCap - 1;
            for (int i = 0; i < oldKeys.length; i++) {
                final byte[] k = oldKeys[i];
                if (k == null) {
                    continue;
                }
                int slot = hashSlice(k, 0, k.length) & newMask;
                while (newKeys[slot] != null) {
                    slot = (slot + 1) & newMask;
                }
                newKeys[slot] = k;
                newVals[slot] = oldVals[i];
            }
            this.keys = newKeys;
            this.values = newVals;
            this.mask = newMask;
            this.resizeAt = (newCap * 7) / 10;
        }

        private static int hashSlice(final byte[] b, final int start, final int end) {
            int h = 0x811c9dc5;
            for (int i = start; i < end; i++) {
                h = (h ^ (b[i] & 0xFF)) * 0x01000193;
            }
            return h;
        }
    }
}
