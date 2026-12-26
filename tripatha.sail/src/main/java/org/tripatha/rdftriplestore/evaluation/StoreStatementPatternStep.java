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

import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.MutableBindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryEvaluationStep;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.QueryEvaluationContext;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;

/**
 * Lightweight {@link QueryEvaluationStep} for plain default-graph {@link StatementPattern}s backed
 * by {@link StoreTripleSource} (ARCH.md 20.3.21, O53a).
 *
 * <p>Avoids RDF4J 6's per-row {@code StatementPatternQueryEvaluationStep$DirectLookupKey}
 * allocation, redundant {@code LookupKey} construction, and {@code CloseableIteratorIteration}
 * wrapping on prefetched/cached hits, and reuses the input {@link BindingSet} directly when all
 * pattern terms are already bound.
 */
final class StoreStatementPatternStep implements QueryEvaluationStep {
    private static final CloseableIteration<BindingSet> EMPTY = new EmptyIteration<>();

    private final StoreTripleSource<?> source;
    private final QueryEvaluationContext context;
    private final Value sConst;
    private final Value pConst;
    private final Value oConst;
    private final Function<BindingSet, Value> sGet;
    private final Function<BindingSet, Value> pGet;
    private final Function<BindingSet, Value> oGet;
    private final BiConsumer<Value, MutableBindingSet> sSet;
    private final BiConsumer<Value, MutableBindingSet> pSet;
    private final BiConsumer<Value, MutableBindingSet> oSet;
    private final boolean spSame;
    private final boolean soSame;
    private final boolean poSame;
    private final boolean hasSameVar;

    StoreStatementPatternStep(final StatementPattern node, final StoreTripleSource<?> source,
            final QueryEvaluationContext context) {
        this.source = source;
        this.context = context;
        final Var sv = node.getSubjectVar();
        final Var pv = node.getPredicateVar();
        final Var ov = node.getObjectVar();
        this.sConst = sv != null && sv.hasValue() ? sv.getValue() : null;
        this.pConst = pv != null && pv.hasValue() ? pv.getValue() : null;
        this.oConst = ov != null && ov.hasValue() ? ov.getValue() : null;
        final boolean sVarFree = sv != null && !sv.hasValue();
        final boolean pVarFree = pv != null && !pv.hasValue();
        final boolean oVarFree = ov != null && !ov.hasValue();
        this.sGet = sVarFree ? context.getValue(sv.getName()) : null;
        this.pGet = pVarFree ? context.getValue(pv.getName()) : null;
        this.oGet = oVarFree ? context.getValue(ov.getName()) : null;
        this.spSame = sVarFree && pVarFree && sv.getName().equals(pv.getName());
        this.soSame = sVarFree && oVarFree && sv.getName().equals(ov.getName());
        this.poSame = pVarFree && oVarFree && pv.getName().equals(ov.getName());
        this.hasSameVar = spSame || soSame || poSame;
        this.sSet = sVarFree ? context.setBinding(sv.getName()) : null;
        this.pSet = pVarFree && !spSame ? context.setBinding(pv.getName()) : null;
        this.oSet = oVarFree && !soSame && !poSame ? context.setBinding(ov.getName()) : null;
    }

    /**
     * Extracts the lookup key for {@code row}, or {@code null} when a bound value has an
     * incompatible RDF term kind (e.g. a literal in subject position) so no statement can match.
     */
    LookupKey lookupKey(final BindingSet row) {
        final Value sv = sConst != null ? sConst : (sGet != null ? sGet.apply(row) : null);
        if (sv != null && !(sv instanceof Resource)) {
            return null;
        }
        final Value pv = pConst != null ? pConst : (pGet != null ? pGet.apply(row) : null);
        if (pv != null && !(pv instanceof IRI)) {
            return null;
        }
        final Value ov = oConst != null ? oConst : (oGet != null ? oGet.apply(row) : null);
        return LookupKey.of((Resource) sv, (IRI) pv, ov);
    }

    /**
     * Binds {@code st} onto {@code left} for a known {@link LookupKey} from a direct batched join,
     * returning {@code null} only if a repeated-variable equality check rejects the statement.
     */
    BindingSet bindForKey(final BindingSet left, final LookupKey key, final Statement st) {
        return bind(left, key.subject() == null, key.predicate() == null, key.object() == null, st);
    }

    @Override
    public CloseableIteration<BindingSet> evaluate(final BindingSet bindings) throws QueryEvaluationException {
        final Value sv = sConst != null ? sConst : (sGet != null ? sGet.apply(bindings) : null);
        if (sv != null && !(sv instanceof Resource)) {
            return EMPTY;
        }
        final Value pv = pConst != null ? pConst : (pGet != null ? pGet.apply(bindings) : null);
        if (pv != null && !(pv instanceof IRI)) {
            return EMPTY;
        }
        final Value ov = oConst != null ? oConst : (oGet != null ? oGet.apply(bindings) : null);
        final boolean sFree = sv == null;
        final boolean pFree = pv == null;
        final boolean oFree = ov == null;
        final List<Statement> cached = source.getCachedStatements((Resource) sv, (IRI) pv, ov);
        if (cached != null) {
            final int size = cached.size();
            if (size == 0) {
                return EMPTY;
            }
            if (size == 1) {
                final BindingSet single = bind(bindings, sFree, pFree, oFree, cached.get(0));
                return single == null ? EMPTY : new SingletonBindingIteration(single);
            }
            return new ListBindingIteration(cached, bindings, sFree, pFree, oFree);
        }
        final CloseableIteration<? extends Statement> raw = source.getStatements((Resource) sv, (IRI) pv, ov);
        return new StoreBindingIteration(raw, bindings, sFree, pFree, oFree);
    }

    private BindingSet bind(final BindingSet bindings, final boolean sFree, final boolean pFree,
            final boolean oFree, final Statement st) {
        if (hasSameVar) {
            if (spSame && sFree && !st.getSubject().equals(st.getPredicate())) {
                return null;
            }
            if (soSame && sFree && !st.getSubject().equals(st.getObject())) {
                return null;
            }
            if (poSame && pFree && !st.getPredicate().equals(st.getObject())) {
                return null;
            }
        }
        if (!sFree && !pFree && !oFree) {
            return bindings;
        }
        final MutableBindingSet out = context.createBindingSet(bindings);
        if (sFree && sSet != null) {
            sSet.accept(st.getSubject(), out);
        }
        if (pFree && pSet != null) {
            pSet.accept(st.getPredicate(), out);
        }
        if (oFree && oSet != null) {
            oSet.accept(st.getObject(), out);
        }
        return out;
    }

    /**
     * Binds one raw value from {@link AdaptivePredicateCache} onto {@code left} without allocating
     * a {@link Statement} or {@link LookupKey} (O55b/c).
     */
    BindingSet bindRawValue(final BindingSet left, final boolean sFree, final boolean oFree, final Value boundVal,
            final Resource subj, final IRI pred, final Value obj) {
        final Resource s = sFree ? (Resource) boundVal : subj;
        final Value o = oFree ? boundVal : obj;
        if (hasSameVar) {
            if (spSame && sFree && !s.equals(pred)) {
                return null;
            }
            if (soSame && !s.equals(o)) {
                return null;
            }
            if (poSame && oFree && !pred.equals(o)) {
                return null;
            }
        }
        if (!sFree && !oFree) {
            return left;
        }
        final MutableBindingSet out = context.createBindingSet(left);
        if (sFree && sSet != null) {
            sSet.accept(s, out);
        }
        if (oFree && oSet != null) {
            oSet.accept(o, out);
        }
        return out;
    }

    /** True when the subject term is a constant value. */
    boolean isSubjectConstant() {
        return sConst != null;
    }

    /** Constant predicate IRI of this pattern, or {@code null} if predicate is a variable. */
    IRI constantPredicate() {
        return pConst instanceof IRI iri ? iri : null;
    }

    /** Constant object value of this pattern, or {@code null} if object is a variable. */
    Value constantObject() {
        return oConst;
    }

    /** Extracts {@code (s, p, o)} values for {@code row} into raw adaptive lookup without {@link LookupKey} boxing. */
    Object lookupAdaptiveForRow(final BindingSet row, final Value[] outSpo) {
        final Value sv = sConst != null ? sConst : (sGet != null ? sGet.apply(row) : null);
        if (sv != null && !(sv instanceof Resource)) {
            return AdaptivePredicateCache.NO_MATCH;
        }
        final Value pv = pConst != null ? pConst : (pGet != null ? pGet.apply(row) : null);
        if (pv != null && !(pv instanceof IRI)) {
            return AdaptivePredicateCache.NO_MATCH;
        }
        final Value ov = oConst != null ? oConst : (oGet != null ? oGet.apply(row) : null);
        outSpo[0] = sv;
        outSpo[1] = pv;
        outSpo[2] = ov;
        return source.lookupAdaptiveRaw((Resource) sv, (IRI) pv, ov);
    }

    /**
     * Creates a direct nested-loop join step over a prefetched left driver (used by
     * {@code EntityPrefetchStep} chains, ARCH.md 20.3.22, O54c) that binds matching cached
     * statements without allocating per-row {@code JoinIterator} or {@code SingletonBindingIteration}
     * wrappers.
     */
    QueryEvaluationStep joinOver(final QueryEvaluationStep left) {
        return bindings -> new DirectNestedJoinIteration(left.evaluate(bindings));
    }

    private final class DirectNestedJoinIteration implements CloseableIteration<BindingSet> {
        private final CloseableIteration<BindingSet> leftRows;
        private BindingSet currentLeft;
        private boolean curSFree;
        private boolean curPFree;
        private boolean curOFree;
        private Resource curSubj;
        private IRI curPred;
        private Value curObj;
        private List<Value> rawValueList;
        private int rawValueIdx;
        private int rawSemiJoinLeft;
        private List<Statement> cachedList;
        private int cachedIdx;
        private CloseableIteration<? extends Statement> rawIter;
        private BindingSet next;
        private volatile boolean closed;

        DirectNestedJoinIteration(final CloseableIteration<BindingSet> leftRows) {
            this.leftRows = leftRows;
        }

        @Override
        @SuppressWarnings("unchecked")
        public boolean hasNext() throws QueryEvaluationException {
            if (closed) {
                return false;
            }
            if (next != null) {
                return true;
            }
            while (!closed) {
                if (rawSemiJoinLeft > 0) {
                    rawSemiJoinLeft--;
                    final BindingSet bound = bindRawValue(currentLeft, false, false, null, curSubj, curPred, curObj);
                    if (bound != null) {
                        next = bound;
                        return true;
                    }
                    continue;
                }
                if (rawValueList != null) {
                    final int sz = rawValueList.size();
                    while (rawValueIdx < sz) {
                        final BindingSet bound = bindRawValue(currentLeft, curSFree, curOFree,
                                rawValueList.get(rawValueIdx++), curSubj, curPred, curObj);
                        if (bound != null) {
                            next = bound;
                            return true;
                        }
                    }
                    rawValueList = null;
                }
                if (cachedList != null) {
                    final int sz = cachedList.size();
                    while (cachedIdx < sz) {
                        final BindingSet bound = bind(currentLeft, curSFree, curPFree, curOFree, cachedList.get(cachedIdx++));
                        if (bound != null) {
                            next = bound;
                            return true;
                        }
                    }
                    cachedList = null;
                }
                if (rawIter != null) {
                    while (!closed && rawIter.hasNext()) {
                        final BindingSet bound = bind(currentLeft, curSFree, curPFree, curOFree, rawIter.next());
                        if (bound != null) {
                            next = bound;
                            return true;
                        }
                    }
                    final CloseableIteration<? extends Statement> toClose = rawIter;
                    rawIter = null;
                    toClose.close();
                }
                if (closed || !leftRows.hasNext()) {
                    return false;
                }
                final BindingSet leftRow = leftRows.next();
                final Value sv = sConst != null ? sConst : (sGet != null ? sGet.apply(leftRow) : null);
                if (sv != null && !(sv instanceof Resource)) {
                    continue;
                }
                final Value pv = pConst != null ? pConst : (pGet != null ? pGet.apply(leftRow) : null);
                if (pv != null && !(pv instanceof IRI)) {
                    continue;
                }
                final Value ov = oConst != null ? oConst : (oGet != null ? oGet.apply(leftRow) : null);
                currentLeft = leftRow;
                curSFree = sv == null;
                curPFree = pv == null;
                curOFree = ov == null;
                curSubj = (Resource) sv;
                curPred = (IRI) pv;
                curObj = ov;
                final Object adaptive = source.lookupAdaptiveRaw(curSubj, curPred, curObj);
                if (adaptive != null) {
                    if (adaptive == AdaptivePredicateCache.NO_MATCH) {
                        continue;
                    }
                    if (adaptive instanceof Integer mult) {
                        rawSemiJoinLeft = mult.intValue();
                        continue;
                    }
                    if (adaptive instanceof Value v) {
                        final BindingSet bound = bindRawValue(currentLeft, curSFree, curOFree, v, curSubj, curPred, curObj);
                        if (bound != null) {
                            next = bound;
                            return true;
                        }
                        continue;
                    }
                    rawValueList = (List<Value>) adaptive;
                    rawValueIdx = 0;
                    continue;
                }
                final List<Statement> cached = source.getCachedStatements(curSubj, curPred, curObj);
                if (cached != null) {
                    if (!cached.isEmpty()) {
                        cachedList = cached;
                        cachedIdx = 0;
                    }
                } else {
                    rawIter = source.getStatements(curSubj, curPred, curObj);
                }
            }
            return false;
        }

        @Override
        public BindingSet next() throws QueryEvaluationException {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final BindingSet out = next;
            next = null;
            return out;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws QueryEvaluationException {
            if (!closed) {
                closed = true;
                next = null;
                rawValueList = null;
                rawSemiJoinLeft = 0;
                cachedList = null;
                try {
                    final CloseableIteration<? extends Statement> r = rawIter;
                    rawIter = null;
                    if (r != null) {
                        r.close();
                    }
                } finally {
                    leftRows.close();
                }
            }
        }
    }

    private static final class SingletonBindingIteration implements CloseableIteration<BindingSet> {
        private BindingSet value;

        SingletonBindingIteration(final BindingSet value) {
            this.value = value;
        }

        @Override
        public boolean hasNext() {
            return value != null;
        }

        @Override
        public BindingSet next() {
            final BindingSet v = value;
            if (v == null) {
                throw new NoSuchElementException();
            }
            value = null;
            return v;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            value = null;
        }
    }

    private final class ListBindingIteration implements CloseableIteration<BindingSet> {
        private final List<Statement> statements;
        private final BindingSet bindings;
        private final boolean sFree;
        private final boolean pFree;
        private final boolean oFree;
        private int idx;
        private BindingSet next;
        private boolean closed;

        ListBindingIteration(final List<Statement> statements, final BindingSet bindings,
                final boolean sFree, final boolean pFree, final boolean oFree) {
            this.statements = statements;
            this.bindings = bindings;
            this.sFree = sFree;
            this.pFree = pFree;
            this.oFree = oFree;
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            while (next == null && idx < statements.size()) {
                next = bind(bindings, sFree, pFree, oFree, statements.get(idx++));
            }
            return next != null;
        }

        @Override
        public BindingSet next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final BindingSet out = next;
            next = null;
            return out;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            closed = true;
            next = null;
            idx = statements.size();
        }
    }

    private final class StoreBindingIteration implements CloseableIteration<BindingSet> {
        private final CloseableIteration<? extends Statement> raw;
        private final BindingSet bindings;
        private final boolean sFree;
        private final boolean pFree;
        private final boolean oFree;
        private BindingSet next;
        private boolean closed;

        StoreBindingIteration(final CloseableIteration<? extends Statement> raw, final BindingSet bindings,
                final boolean sFree, final boolean pFree, final boolean oFree) {
            this.raw = raw;
            this.bindings = bindings;
            this.sFree = sFree;
            this.pFree = pFree;
            this.oFree = oFree;
        }

        @Override
        public boolean hasNext() throws QueryEvaluationException {
            if (closed) {
                return false;
            }
            while (next == null && raw.hasNext()) {
                next = bind(bindings, sFree, pFree, oFree, raw.next());
            }
            return next != null;
        }

        @Override
        public BindingSet next() throws QueryEvaluationException {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final BindingSet out = next;
            next = null;
            return out;
        }

        @Override
        public void remove() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() throws QueryEvaluationException {
            if (!closed) {
                closed = true;
                next = null;
                raw.close();
            }
        }
    }
}
