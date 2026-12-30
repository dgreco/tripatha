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
package org.tripatha.rdftriplestore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.common.iteration.EmptyIteration;
import org.eclipse.rdf4j.common.iteration.LookAheadIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.TripleTerm;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.NativeTripleTermSource;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.sail.SailException;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.resolver.RdfToRyaConversions;
import org.tripatha.api.resolver.RyaToRdfConversions;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.tx.TxBatch;
import org.tripatha.store.tx.TxLockManager;
import org.tripatha.store.tx.TxLockMode;

/**
 * Connection-scoped in-memory write buffer for Sail transactions (Level 1): provides real
 * {@code rollback()}, read-your-own-writes over {@link TripleSource}, and deterministic resolution
 * into a concrete {@link TxBatch} for Level 2 journaling and Level 3 optimistic locking.
 */
final class TransactionBuffer {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    sealed interface StagedOp permits StagedAdd, StagedDelete, StagedClear {
    }

    record StagedAdd(Statement rdfStatement, RyaStatement ryaStatement) implements StagedOp {
    }

    /** {@code contexts} is empty for "any graph", or contains normalized contexts ({@code null} = default graph). */
    record StagedDelete(Resource subject, IRI predicate, Value object, Resource[] contexts) implements StagedOp {
    }

    /** {@code contexts} is empty for "all graphs", or contains normalized contexts ({@code null} = default graph). */
    record StagedClear(Resource[] contexts) implements StagedOp {
    }

    /** The most statements a transaction's {@code CLEAR}s may delete one by one (see {@link #statementsToClear}). */
    private static final int MAX_CLEARED_STATEMENTS = 20_000;

    private final int maxOperations;
    private final List<StagedOp> ops = new ArrayList<>();
    /** Net statements added in this transaction that have not been cancelled by a later delete/clear. */
    private final LinkedHashSet<Statement> survivingAdds = new LinkedHashSet<>();
    /** Matchers for staged deletes/clears that hide matching statements from the underlying store. */
    private final List<Predicate<Statement>> baseRemovals = new ArrayList<>();

    TransactionBuffer(final int maxOperations) {
        this.maxOperations = maxOperations;
    }

    boolean isEmpty() {
        return ops.isEmpty();
    }

    int size() {
        return ops.size();
    }

    void clear() {
        ops.clear();
        survivingAdds.clear();
        baseRemovals.clear();
    }

    private void checkCapacity() {
        if (ops.size() >= maxOperations) {
            throw new SailException("Transaction buffer exceeded tx.maxbuffer (" + maxOperations
                    + " operations); commit in smaller batches or use the bulk loader with tx.enabled=false");
        }
    }

    void stageAdd(final RyaStatement ryaStmt) {
        checkCapacity();
        final Statement rdfStmt = toRdfStatement(ryaStmt);
        ops.add(new StagedAdd(rdfStmt, ryaStmt));
        survivingAdds.add(rdfStmt);
    }

    void stageDelete(final Resource subject, final IRI predicate, final Value object, final Resource[] contexts) {
        checkCapacity();
        final Resource[] copy = contexts == null ? new Resource[0] : Arrays.copyOf(contexts, contexts.length);
        final Resource normalizedSubj = subject == null ? null : normalizeResource(subject);
        final Value normalizedObj = object == null ? null : normalizeValue(object);
        final Resource[] normalizedCtx = normalizeContexts(copy);
        ops.add(new StagedDelete(normalizedSubj, predicate, normalizedObj, normalizedCtx));
        final Predicate<Statement> matcher = st -> matches(st, normalizedSubj, predicate, normalizedObj, normalizedCtx);
        survivingAdds.removeIf(matcher);
        baseRemovals.add(matcher);
    }

    void stageClear(final Resource[] contexts) {
        checkCapacity();
        final Resource[] copy = contexts == null ? new Resource[0] : Arrays.copyOf(contexts, contexts.length);
        final Resource[] normalizedCtx = normalizeContexts(copy);
        ops.add(new StagedClear(normalizedCtx));
        final Predicate<Statement> matcher = st -> matchesContext(st.getContext(), normalizedCtx);
        survivingAdds.removeIf(matcher);
        baseRemovals.add(matcher);
    }

    /** Wraps an underlying statement iteration with read-your-own-writes from this buffer. */
    CloseableIteration<? extends Statement> overlay(final CloseableIteration<? extends Statement> base,
            final Resource subject, final IRI predicate, final Value object, final Resource... contexts) {
        final Resource normSubj = subject == null ? null : normalizeResource(subject);
        final Value normObj = object == null ? null : normalizeValue(object);
        final Resource[] normCtx = contexts == null ? new Resource[0] : normalizeContexts(contexts);
        final LinkedHashSet<Statement> pendingAdds = new LinkedHashSet<>();
        for (final Statement st : survivingAdds) {
            if (matches(st, normSubj, predicate, normObj, normCtx)) {
                pendingAdds.add(st);
            }
        }
        return new LookAheadIteration<>() {
            private Iterator<Statement> addsIter;

            @Override
            protected Statement getNextElement() {
                while (addsIter == null && base.hasNext()) {
                    final Statement st = base.next();
                    if (isRemovedFromBase(st)) {
                        continue;
                    }
                    pendingAdds.remove(st);
                    return st;
                }
                if (addsIter == null) {
                    addsIter = pendingAdds.iterator();
                }
                return addsIter.hasNext() ? addsIter.next() : null;
            }

            @Override
            protected void handleClose() {
                base.close();
            }
        };
    }

    /** Applies buffered clears and adds to the store's existing named-graph list. */
    Set<Resource> overlayContextIDs(final Iterable<Resource> baseGraphs) {
        final LinkedHashSet<Resource> out = new LinkedHashSet<>();
        for (final Resource g : baseGraphs) {
            if (!isGraphCleared(g)) {
                out.add(g);
            }
        }
        for (final Statement st : survivingAdds) {
            if (st.getContext() != null) {
                out.add(st.getContext());
            }
        }
        return out;
    }

    /**
     * Collects the Level 3 lock scopes required for all staged operations, and the scopes whose
     * optimistic versions should be bumped upon commit.
     */
    record LockPlan(Set<String> lockScopes, Set<String> bumpScopes) {
    }

    LockPlan planLocks(final TxLockMode mode, final String visibility, final int maxSubjectLocks) {
        final Set<String> tokens = TxLockManager.visibilityTokens(visibility);
        return planLocks(mode, tokens, tokens, tokens, maxSubjectLocks);
    }

    LockPlan planLocks(final TxLockMode mode, final Collection<String> lockLabels,
            final Collection<String> bumpLabels, final int maxSubjectLocks) {
        return planLocks(mode, lockLabels, bumpLabels, lockLabels, maxSubjectLocks);
    }

    /**
     * Plans exclusive commit locks across {@code lockLabels} (all labels this client is allowed
     * to read/link so shared-auth writers using different labels serialize cleanly, while disjoint
     * tenants with disjoint authorizations never collide), version bumps across {@code bumpLabels}
     * (the writer's own label tokens), and locks/bumps across {@code clearLabels} (including
     * unlabelled {@code ""}) for clears since a clear deletes every visible triple in the graph.
     */
    LockPlan planLocks(final TxLockMode mode, final Collection<String> lockLabels,
            final Collection<String> bumpLabels, final Collection<String> clearLabels,
            final int maxSubjectLocks) {
        if (mode == TxLockMode.NONE) {
            return new LockPlan(Set.of(), Set.of());
        }
        final LinkedHashSet<String> locks = new LinkedHashSet<>();
        final LinkedHashSet<String> bumps = new LinkedHashSet<>();
        final LinkedHashSet<String> anyBumpVisibilities = new LinkedHashSet<>();
        final LinkedHashSet<String> subjectsSeen = new LinkedHashSet<>();
        for (final StagedOp op : ops) {
            switch (op) {
                case StagedAdd add -> {
                    if (mode == TxLockMode.GRAPH) {
                        for (final String vis : lockLabels) {
                            locks.add(TxLockManager.graphScope(add.ryaStatement().getContext(), vis));
                        }
                        for (final String vis : bumpLabels) {
                            bumps.add(TxLockManager.graphScope(add.ryaStatement().getContext(), vis));
                        }
                    } else {
                        final RyaIRI subj = add.ryaStatement().getSubject();
                        if (subjectsSeen.add(subj.getData()) && subjectsSeen.size() > maxSubjectLocks) {
                            throw new SailException("Transaction touched more than tx.maxsubjectlocks ("
                                    + maxSubjectLocks + ") subjects in subject locking mode");
                        }
                        for (final String vis : lockLabels) {
                            locks.add(TxLockManager.subjectScope(subj, vis));
                        }
                        for (final String vis : bumpLabels) {
                            bumps.add(TxLockManager.subjectScope(subj, vis));
                        }
                    }
                    anyBumpVisibilities.addAll(bumpLabels);
                }
                case StagedDelete del -> {
                    if (mode == TxLockMode.SUBJECT && del.subject() != null) {
                        final RyaIRI subj = RdfToRyaConversions.convertResource(del.subject());
                        if (subjectsSeen.add(subj.getData()) && subjectsSeen.size() > maxSubjectLocks) {
                            throw new SailException("Transaction touched more than tx.maxsubjectlocks ("
                                    + maxSubjectLocks + ") subjects in subject locking mode");
                        }
                        for (final String vis : lockLabels) {
                            locks.add(TxLockManager.subjectScope(subj, vis));
                        }
                        for (final String vis : bumpLabels) {
                            bumps.add(TxLockManager.subjectScope(subj, vis));
                        }
                        anyBumpVisibilities.addAll(bumpLabels);
                    } else if (del.contexts().length == 0) {
                        for (final String vis : lockLabels) {
                            locks.add(TxLockManager.allGraphsScope(vis));
                            bumps.add(TxLockManager.allGraphsScope(vis));
                        }
                        anyBumpVisibilities.addAll(lockLabels);
                    } else {
                        for (final Resource ctx : del.contexts()) {
                            final RyaIRI g = ctx == null ? null : RdfToRyaConversions.convertResource(ctx);
                            for (final String vis : lockLabels) {
                                locks.add(TxLockManager.graphScope(g, vis));
                            }
                            for (final String vis : bumpLabels) {
                                bumps.add(TxLockManager.graphScope(g, vis));
                            }
                        }
                        anyBumpVisibilities.addAll(bumpLabels);
                    }
                }
                case StagedClear clear -> {
                    // Clearing a graph removes every triple visible to the caller, including
                    // unlabelled triples, so lock and bump all readable labels (clearLabels).
                    if (clear.contexts().length == 0 || mode == TxLockMode.SUBJECT) {
                        for (final String vis : clearLabels) {
                            locks.add(TxLockManager.allGraphsScope(vis));
                            bumps.add(TxLockManager.allGraphsScope(vis));
                        }
                    } else {
                        for (final Resource ctx : clear.contexts()) {
                            final RyaIRI g = ctx == null ? null : RdfToRyaConversions.convertResource(ctx);
                            for (final String vis : clearLabels) {
                                locks.add(TxLockManager.graphScope(g, vis));
                                bumps.add(TxLockManager.graphScope(g, vis));
                            }
                        }
                    }
                    anyBumpVisibilities.addAll(clearLabels);
                }
            }
        }
        if (!bumps.isEmpty()) {
            // Bump the per-visibility write-generation counter (version-only, never locked) so
            // transactions that ran variable-graph or unscoped queries detect this commit.
            for (final String vis : anyBumpVisibilities) {
                bumps.add(TxLockManager.anyWriteScope(vis));
            }
        }
        return new LockPlan(locks, bumps);
    }

    /**
     * Resolves staged operations into a concrete {@link TxBatch} while commit locks are held:
     * pattern deletes are evaluated against the current store to capture exact cell timestamps,
     * cancelled intra-transaction adds are omitted, and surviving adds receive deterministic
     * timestamps strictly greater than any deleted statement in the same transaction.
     */
    TxBatch resolveConcreteBatch(final String txId, final RyaStoreDAO dao, final StoreRdfConfiguration conf) {
        final List<TxBatch.Entry> entries = new ArrayList<>(ops.size());
        long maxDeletedTs = 0L;
        final List<Integer> addEntryIndices = new ArrayList<>();
        final List<StagedClear> clears = new ArrayList<>();
        for (final StagedOp op : ops) {
            if (op instanceof StagedClear clear && canResolve(dao, conf, clear)) {
                clears.add(clear);
            }
        }
        final Map<String, List<RyaStatement>> stored = clears.isEmpty() ? null : readClearedGraphs(dao, conf, clears);
        // Too many statements in all: with several clears, the small ones are still worth finding alone.
        final boolean resolveClears = stored != null || clears.size() > 1;
        for (int i = 0; i < ops.size(); i++) {
            final StagedOp op = ops.get(i);
            switch (op) {
                case StagedAdd add -> {
                    if (isCancelledAfter(add.rdfStatement(), i)) {
                        continue;
                    }
                    addEntryIndices.add(entries.size());
                    entries.add(new TxBatch.Add(add.ryaStatement()));
                }
                case StagedDelete del -> {
                    final List<RyaStatement> matches = resolveDeletes(dao, conf, del);
                    for (final RyaStatement match : matches) {
                        if (match.getTimestamp() != null && match.getTimestamp() > maxDeletedTs) {
                            maxDeletedTs = match.getTimestamp();
                        }
                        entries.add(new TxBatch.Delete(match));
                    }
                }
                case StagedClear clear -> {
                    final List<RyaStatement> cleared = resolveClears && canResolve(dao, conf, clear)
                            ? statementsToClear(dao, conf, clear, i, entries.size(), stored) : null;
                    if (cleared != null) {
                        for (final RyaStatement match : cleared) {
                            if (match.getTimestamp() != null && match.getTimestamp() > maxDeletedTs) {
                                maxDeletedTs = match.getTimestamp();
                            }
                            entries.add(new TxBatch.Delete(match));
                        }
                        continue;
                    }
                    final List<RyaIRI> graphs = new ArrayList<>(clear.contexts().length);
                    for (final Resource ctx : clear.contexts()) {
                        graphs.add(ctx == null ? null : RdfToRyaConversions.convertResource(ctx));
                    }
                    entries.add(new TxBatch.Clear(graphs));
                }
            }
        }
        // Above everything deleted there, also by earlier commits of servers whose clocks are ahead:
        // on Accumulo and HBase a delete hides a cell written later with a lower timestamp.
        final Set<RyaIRI> addedGraphs = new LinkedHashSet<>();
        for (final int idx : addEntryIndices) {
            addedGraphs.add(((TxBatch.Add) entries.get(idx)).statement().getContext());
        }
        final long commitTs = Math.max(System.currentTimeMillis(),
                Math.max(maxDeletedTs, dao.txCoordinator().journal().maxDeletedTimestamp(addedGraphs)) + 1L);
        for (final int idx : addEntryIndices) {
            final TxBatch.Add add = (TxBatch.Add) entries.get(idx);
            add.statement().setTimestamp(commitTs);
        }
        final String[] authsArr = conf.getAuths();
        final String auths = authsArr == null ? "" : String.join(",", authsArr);
        return new TxBatch(txId, auths, entries);
    }

    /**
     * The stored statements that a {@code CLEAR} removes, or {@code null} to leave it to the DAO.
     * No store can look up a graph's cells: they are found by reading a whole table. Doing it here,
     * once for all the {@code CLEAR}s of the commit, keeps that out of the time in which the commit
     * writes and consistent reads must wait; the DAO would read every table then. Not where
     * {@link #canResolve} says so, nor for more statements than a journal entry should hold.
     *
     * @param stored what {@link #readClearedGraphs} found, or {@code null} to read this one's graphs alone
     */
    private List<RyaStatement> statementsToClear(final RyaStoreDAO dao, final StoreRdfConfiguration conf,
            final StagedClear clear, final int index, final int entriesSoFar,
            final Map<String, List<RyaStatement>> stored) {
        // What an earlier operation deletes must not be deleted, and counted, twice.
        final List<StagedOp> earlier = new ArrayList<>();
        for (final StagedOp op : ops.subList(0, index)) {
            if (!(op instanceof StagedAdd)) {
                earlier.add(op);
            }
        }
        final int limit = MAX_CLEARED_STATEMENTS - entriesSoFar;
        if (limit <= 0 || earlier.size() > 100) {
            return null;
        }
        final List<RyaStatement> out = new ArrayList<>();
        if (stored != null) {
            for (final RyaIRI graph : graphsOf(List.of(clear))) {
                for (final RyaStatement st : stored.getOrDefault(graph.getData(), List.of())) {
                    if (!isRemovedBy(earlier, st)) {
                        out.add(st);
                    }
                }
            }
            return out.size() > limit ? null : out;
        }
        try (CloseableIteration<RyaStatement> found = dao.getQueryEngine().queryGraphs(graphsOf(List.of(clear)), conf)) {
            while (found.hasNext()) {
                final RyaStatement st = found.next();
                if (isRemovedBy(earlier, st)) {
                    continue;
                }
                if (out.size() == limit) {
                    return null;
                }
                out.add(st);
            }
        }
        return out;
    }

    /**
     * Whether a {@code CLEAR} may be resolved to the statements it removes. Not where readers have
     * snapshots and never wait; nor for the default graph, which only a read of all graphs finds
     * here; nor with subject locks, where each deleted subject would need a version of its own.
     */
    private static boolean canResolve(final RyaStoreDAO dao, final StoreRdfConfiguration conf, final StagedClear clear) {
        return clear.contexts().length > 0 && !Arrays.asList(clear.contexts()).contains(null)
                && !dao.getStore().supportsSnapshots()
                && TxLockMode.parse(conf.getTxLocking()) != TxLockMode.SUBJECT;
    }

    private static Set<RyaIRI> graphsOf(final List<StagedClear> clears) {
        final Set<RyaIRI> graphs = new LinkedHashSet<>();
        for (final StagedClear clear : clears) {
            for (final Resource ctx : clear.contexts()) {
                graphs.add(RdfToRyaConversions.convertResource(ctx));
            }
        }
        return graphs;
    }

    /**
     * The stored statements of every graph that these {@code CLEAR}s remove, by graph, from one read;
     * {@code null} if there are more than {@link #MAX_CLEARED_STATEMENTS}.
     */
    private static Map<String, List<RyaStatement>> readClearedGraphs(final RyaStoreDAO dao,
            final StoreRdfConfiguration conf, final List<StagedClear> clears) {
        final Map<String, List<RyaStatement>> byGraph = new HashMap<>();
        int n = 0;
        try (CloseableIteration<RyaStatement> found = dao.getQueryEngine().queryGraphs(graphsOf(clears), conf)) {
            while (found.hasNext()) {
                final RyaStatement st = found.next();
                if (++n > MAX_CLEARED_STATEMENTS) {
                    return null;
                }
                byGraph.computeIfAbsent(st.getContext().getData(), g -> new ArrayList<>()).add(st);
            }
        }
        return byGraph;
    }

    private static boolean isRemovedBy(final List<StagedOp> removals, final RyaStatement stored) {
        if (removals.isEmpty()) {
            return false;
        }
        final Statement st = toRdfStatement(stored);
        for (final StagedOp op : removals) {
            if (op instanceof StagedDelete del
                    ? matches(st, del.subject(), del.predicate(), del.object(), del.contexts())
                    : matchesContext(st.getContext(), ((StagedClear) op).contexts())) {
                return true;
            }
        }
        return false;
    }

    private boolean isCancelledAfter(final Statement stmt, final int addIndex) {
        for (int j = addIndex + 1; j < ops.size(); j++) {
            final StagedOp later = ops.get(j);
            if (later instanceof StagedDelete del
                    && matches(stmt, del.subject(), del.predicate(), del.object(), del.contexts())) {
                return true;
            }
            if (later instanceof StagedClear clear && matchesContext(stmt.getContext(), clear.contexts())) {
                return true;
            }
        }
        return false;
    }

    private static List<RyaStatement> resolveDeletes(final RyaStoreDAO dao, final StoreRdfConfiguration conf,
            final StagedDelete del) {
        final List<RyaStatement> out = new ArrayList<>();
        if (del.contexts().length == 0) {
            collectMatches(dao, conf, pattern(del.subject(), del.predicate(), del.object(), null), st -> true, out);
            return out;
        }
        for (final Resource ctx : del.contexts()) {
            if (ctx == null) {
                collectMatches(dao, conf, pattern(del.subject(), del.predicate(), del.object(), null),
                        st -> st.getContext() == null, out);
            } else {
                collectMatches(dao, conf, pattern(del.subject(), del.predicate(), del.object(), ctx),
                        st -> true, out);
            }
        }
        return out;
    }

    private static void collectMatches(final RyaStoreDAO dao, final StoreRdfConfiguration conf,
            final RyaStatement pattern, final Predicate<RyaStatement> filter, final List<RyaStatement> out) {
        try (CloseableIteration<RyaStatement> found = dao.getQueryEngine().query(pattern, conf)) {
            while (found.hasNext()) {
                final RyaStatement st = found.next();
                if (filter.test(st)) {
                    out.add(st);
                }
            }
        }
    }

    private static RyaStatement pattern(final Resource s, final IRI p, final Value o, final Resource c) {
        return new RyaStatement(
                s == null ? null : RdfToRyaConversions.convertResource(s),
                p == null ? null : RdfToRyaConversions.convertIRI(p),
                o == null ? null : RdfToRyaConversions.convertValue(o),
                c == null ? null : RdfToRyaConversions.convertResource(c));
    }

    private boolean isRemovedFromBase(final Statement st) {
        for (final Predicate<Statement> p : baseRemovals) {
            if (p.test(st)) {
                return true;
            }
        }
        return false;
    }

    private boolean isGraphCleared(final Resource graph) {
        for (final StagedOp op : ops) {
            if (op instanceof StagedClear clear && matchesContext(graph, clear.contexts())) {
                return true;
            }
        }
        return false;
    }

    private static Statement toRdfStatement(final RyaStatement rs) {
        final Resource s = RyaToRdfConversions.convertResource(rs.getSubject());
        final IRI p = RyaToRdfConversions.convertIRI(rs.getPredicate());
        final Value o = RyaToRdfConversions.convertValue(rs.getObject());
        final Resource c = rs.getContext() == null ? null : RyaToRdfConversions.convertResource(rs.getContext());
        return c == null ? VF.createStatement(s, p, o) : VF.createStatement(s, p, o, c);
    }

    private static Resource normalizeResource(final Resource r) {
        return RyaToRdfConversions.convertResource(RdfToRyaConversions.convertResource(r));
    }

    private static Value normalizeValue(final Value v) {
        return RyaToRdfConversions.convertValue(RdfToRyaConversions.convertValue(v));
    }

    private static Resource[] normalizeContexts(final Resource[] contexts) {
        if (contexts == null || contexts.length == 0) {
            return new Resource[0];
        }
        final Resource[] out = new Resource[contexts.length];
        for (int i = 0; i < contexts.length; i++) {
            final Resource c = contexts[i];
            if (c == null || org.eclipse.rdf4j.model.vocabulary.RDF4J.NIL.equals(c)
                    || org.eclipse.rdf4j.model.vocabulary.SESAME.NIL.equals(c)) {
                out[i] = null;
            } else {
                out[i] = normalizeResource(c);
            }
        }
        return out;
    }

    private static boolean matches(final Statement st, final Resource s, final IRI p, final Value o,
            final Resource[] contexts) {
        if (s != null && !Objects.equals(st.getSubject(), s)) {
            return false;
        }
        if (p != null && !Objects.equals(st.getPredicate(), p)) {
            return false;
        }
        if (o != null && !Objects.equals(st.getObject(), o)) {
            return false;
        }
        return matchesContext(st.getContext(), contexts);
    }

    private static boolean matchesContext(final Resource stmtCtx, final Resource[] contexts) {
        if (contexts == null || contexts.length == 0) {
            return true;
        }
        for (final Resource c : contexts) {
            if (Objects.equals(stmtCtx, c)) {
                return true;
            }
        }
        return false;
    }

    CloseableIteration<TripleTerm> overlayTripleTerms(final CloseableIteration<? extends TripleTerm> base,
            final Resource subj, final IRI pred, final Value obj, final Predicate<TripleTerm> isVisibleInOverlay) {
        final Resource normSubj = subj == null ? null : normalizeResource(subj);
        final Value normObj = obj == null ? null : normalizeValue(obj);
        final List<TripleTerm> stagedTerms = new ArrayList<>();
        for (final Statement st : survivingAdds) {
            Value cur = st.getObject();
            while (cur instanceof TripleTerm tt) {
                if (matchesTripleTerm(tt, normSubj, pred, normObj)) {
                    stagedTerms.add(tt);
                }
                cur = tt.getObject();
            }
        }
        final boolean filterRemoved = !baseRemovals.isEmpty();
        final Iterator<TripleTerm> stagedIter = stagedTerms.iterator();
        return new LookAheadIteration<>() {
            private final Set<TripleTerm> seen = new HashSet<>();

            @Override
            protected TripleTerm getNextElement() {
                while (base.hasNext()) {
                    final TripleTerm tt = base.next();
                    if (seen.contains(tt)) {
                        continue;
                    }
                    if (filterRemoved && !isVisibleInOverlay.test(tt)) {
                        continue;
                    }
                    seen.add(tt);
                    return tt;
                }
                while (stagedIter.hasNext()) {
                    final TripleTerm tt = stagedIter.next();
                    if (seen.add(tt)) {
                        return tt;
                    }
                }
                return null;
            }

            @Override
            protected void handleClose() {
                base.close();
            }
        };
    }

    private static boolean matchesTripleTerm(final TripleTerm tt, final Resource s, final IRI p, final Value o) {
        if (s != null && !Objects.equals(tt.getSubject(), s)) {
            return false;
        }
        if (p != null && !Objects.equals(tt.getPredicate(), p)) {
            return false;
        }
        if (o != null && !Objects.equals(tt.getObject(), o)) {
            return false;
        }
        return true;
    }

    /**
     * {@link TripleSource} overlay used only while a transaction has staged writes: merges
     * uncommitted adds and filters uncommitted deletes/clears so SPARQL queries and
     * {@code DELETE/INSERT WHERE} inside an open transaction see exact read-your-own-writes.
     * Deliberately does not extend {@code StoreTripleSource} so storage-bypass optimizations fall
     * back cleanly to {@link #getStatements}, while implementing {@link NativeTripleTermSource}
     * so RDF 1.2 triple terms are evaluated natively rather than via RDF4J's encoded reification
     * fallback.
     */
    static final class BufferedTripleSource implements NativeTripleTermSource {
        private final TripleSource delegate;
        private final TransactionBuffer buffer;

        BufferedTripleSource(final TripleSource delegate, final TransactionBuffer buffer) {
            this.delegate = delegate;
            this.buffer = buffer;
        }

        @Override
        public CloseableIteration<? extends Statement> getStatements(final Resource subj, final IRI pred,
                final Value obj, final Resource... contexts) {
            return buffer.overlay(delegate.getStatements(subj, pred, obj, contexts), subj, pred, obj, contexts);
        }

        @Override
        public CloseableIteration<? extends TripleTerm> getTripleTerms(final Resource subj, final IRI pred,
                final Value obj) throws QueryEvaluationException {
            final CloseableIteration<? extends TripleTerm> base = delegate instanceof NativeTripleTermSource nts
                    ? nts.getTripleTerms(subj, pred, obj)
                    : new EmptyIteration<>();
            return buffer.overlayTripleTerms(base, subj, pred, obj, this::hasVisibleStatementForTripleTerm);
        }

        private boolean hasVisibleStatementForTripleTerm(final TripleTerm term) {
            try (CloseableIteration<? extends Statement> it = getStatements(null, null, term)) {
                return it.hasNext();
            }
        }

        @Override
        public ValueFactory getValueFactory() {
            return delegate.getValueFactory();
        }
    }
}
