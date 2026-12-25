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

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.tripatha.store.trace.StoreTrace;

/**
 * Per-query adaptive small-PO semi-join cache (ARCH.md 20.3.23, O55b).
 *
 * <p>For ground-object membership checks {@code (?s, <p>, <o>)} whose {@code PO} cardinality is
 * bounded ({@code <= 20,000}, e.g. {@code ?reviewer bsbm:country :US} [6,080] in BSBM {@code B01}),
 * lazily scans {@code (?, <p>, <o>)} once into a compact {@link Set} of matching subjects
 * (preserving multi-graph multiplicity) only after cumulative probes reach
 * {@code max(256, poCard / lookupCost)}. This replaces tens of thousands of {@code SPO} point
 * seeks with O(1) hash lookups while never triggering on small or {@code LIMIT} queries and
 * staying well within GraalVM Native Image Serial GC young-gen budgets.
 */
public final class AdaptivePredicateCache {
    /** Small {@code PO} cardinality threshold using {@code poCard / lookupCost} trigger (O55b). */
    static final long SMALL_SEMIJOIN_CARD = 20_000L;
    /** Maximum {@code PO} cardinality eligible for a semi-join hash set (requires {@code poCard / 2} probes above {@value #SMALL_SEMIJOIN_CARD}). */
    static final long MAX_SEMIJOIN_CARD = 250_000L;
    /** Hard scan cap if drifted stats underestimate a semi-join. */
    static final long MAX_SEMIJOIN_SCAN = 350_000L;
    /** Sentinel returned by {@link #lookupRaw} when a pattern is covered but has zero matches. */
    public static final Object NO_MATCH = new Object();

    /** Zero-I/O access to prefetched planner cardinalities. */
    public interface Stats {
        long predicateObjectCount(IRI predicate, Value object);
    }

    /** Direct uncached statement scan against the store (all graphs, enforcing query auths/TTL). */
    @FunctionalInterface
    public interface DirectScanner {
        CloseableIteration<? extends Statement> scan(IRI predicate, Value object);
    }

    private record PoKey(IRI predicate, Value object) {
    }

    private static final class SemiJoinSet {
        static final SemiJoinSet ABORTED = new SemiJoinSet(Set.of(), null);
        final Set<Resource> subjects;
        final Map<Resource, Integer> extraCounts; // non-null only when a subject repeats across graphs

        SemiJoinSet(final Set<Resource> subjects, final Map<Resource, Integer> extraCounts) {
            this.subjects = subjects;
            this.extraCounts = extraCounts;
        }

        int multiplicity(final Resource subject) {
            if (!subjects.contains(subject)) {
                return 0;
            }
            if (extraCounts == null) {
                return 1;
            }
            final Integer extra = extraCounts.get(subject);
            return extra == null ? 1 : 1 + extra;
        }
    }

    private final Stats stats;
    private final DirectScanner scanner;
    private final ValueFactory vf;
    private final int lookupCost;

    private final ConcurrentHashMap<PoKey, SemiJoinSet> semiJoins = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<PoKey, AtomicInteger> semiJoinProbes = new ConcurrentHashMap<>();
    private volatile boolean anyActive;

    public AdaptivePredicateCache(final Stats stats, final DirectScanner scanner, final ValueFactory vf,
            final int lookupCost) {
        this.stats = stats;
        this.scanner = scanner;
        this.vf = vf;
        this.lookupCost = Math.max(4, lookupCost);
    }

    /** Fast volatile check for whether any small-PO semi-join set has been materialized yet. */
    public boolean hasTables() {
        return anyActive;
    }

    /** True when {@code key} is a ground {@code (s, p, o)} lookup covered by an active semi-join set. */
    public boolean isCovered(final LookupKey key) {
        if (!anyActive || !key.contexts().isEmpty()
                || key.subject() == null || key.predicate() == null || key.object() == null) {
            return false;
        }
        final SemiJoinSet set = semiJoins.get(new PoKey(key.predicate(), key.object()));
        return set != null && set != SemiJoinSet.ABORTED;
    }

    /**
     * Zero-allocation raw lookup: returns {@code null} if uncovered, {@link #NO_MATCH} if absent,
     * or {@link Integer} multiplicity ({@code >= 1}) if present.
     */
    public Object lookupRaw(final Resource subject, final IRI predicate, final Value object) {
        if (!anyActive || subject == null || predicate == null || object == null) {
            return null;
        }
        final SemiJoinSet set = semiJoins.get(new PoKey(predicate, object));
        if (set == null || set == SemiJoinSet.ABORTED) {
            return null;
        }
        final int mult = set.multiplicity(subject);
        return mult <= 0 ? NO_MATCH : Integer.valueOf(mult);
    }

    /** Looks up {@code (s, p, o)} in an active semi-join set, or returns {@code null} on miss. */
    public List<Statement> lookupExisting(final Resource subject, final IRI predicate, final Value object) {
        if (!anyActive || subject == null || predicate == null || object == null) {
            return null;
        }
        final SemiJoinSet set = semiJoins.get(new PoKey(predicate, object));
        if (set == null || set == SemiJoinSet.ABORTED) {
            return null;
        }
        final int count = set.multiplicity(subject);
        if (count <= 0) {
            return List.of();
        }
        final Statement st = vf.createStatement(subject, predicate, object);
        return count == 1 ? List.of(st) : Collections.nCopies(count, st);
    }

    /** Records a batch of keys, lazily building a small-PO semi-join set once probes justify the scan. */
    public void observeKeys(final Collection<LookupKey> keys) {
        if (stats == null || keys.isEmpty()) {
            return;
        }
        Map<PoKey, Integer> poCounts = null;
        for (final LookupKey key : keys) {
            if (!key.contexts().isEmpty()
                    || key.subject() == null || key.predicate() == null || key.object() == null) {
                continue;
            }
            final PoKey pk = new PoKey(key.predicate(), key.object());
            if (!semiJoins.containsKey(pk)) {
                if (poCounts == null) {
                    poCounts = new HashMap<>(4);
                }
                poCounts.merge(pk, 1, Integer::sum);
            }
        }
        if (poCounts != null) {
            for (final Map.Entry<PoKey, Integer> e : poCounts.entrySet()) {
                maybeBuildSemiJoin(e.getKey(), e.getValue());
            }
        }
    }

    private void maybeBuildSemiJoin(final PoKey pk, final int deltaProbes) {
        if (semiJoins.containsKey(pk)) {
            return;
        }
        final long poCard = stats.predicateObjectCount(pk.predicate(), pk.object());
        if (poCard <= 0L || poCard > MAX_SEMIJOIN_CARD) {
            semiJoins.putIfAbsent(pk, SemiJoinSet.ABORTED);
            return;
        }
        final int probes = semiJoinProbes.computeIfAbsent(pk, k -> new AtomicInteger()).addAndGet(deltaProbes);
        final long threshold = poCard <= SMALL_SEMIJOIN_CARD
                ? Math.max(256L, poCard / lookupCost)
                : Math.max(256L, poCard / 2L);
        if (probes < threshold) {
            return;
        }
        final SemiJoinSet built = semiJoins.computeIfAbsent(pk, key -> buildSemiJoin(key, poCard));
        if (built != SemiJoinSet.ABORTED) {
            anyActive = true;
        }
    }

    private SemiJoinSet buildSemiJoin(final PoKey pk, final long poCard) {
        final int initCap = (int) Math.min(MAX_SEMIJOIN_SCAN, Math.max(64L, poCard));
        final Set<Resource> subjects = HashSet.newHashSet(initCap);
        Map<Resource, Integer> extra = null;
        long seen = 0L;
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "adaptive semi-join (O55b): PO scan of "
                + pk.predicate().getLocalName() + " = " + pk.object() + " (est. " + poCard + ")");
                CloseableIteration<? extends Statement> it = scanner.scan(pk.predicate(), pk.object())) {
            while (it.hasNext()) {
                if ((++seen & 0x3FFL) == 0L && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during adaptive semi-join scan");
                }
                if (seen > MAX_SEMIJOIN_SCAN) {
                    return SemiJoinSet.ABORTED;
                }
                final Resource s = it.next().getSubject();
                if (!subjects.add(s)) {
                    if (extra == null) {
                        extra = new HashMap<>(16);
                    }
                    extra.merge(s, 1, Integer::sum);
                }
            }
        }
        return new SemiJoinSet(subjects, extra);
    }
}
