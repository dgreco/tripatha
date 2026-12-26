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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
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
 * Per-query adaptive semi-join &amp; predicate lookup cache (ARCH.md 20.3.23, O55b/O55c).
 *
 * <p>Lazily materializes bounded {@code PO} scans in RAM once cumulative probes justify replacing
 * random {@code SPO} point seeks with O(1) hash lookups:
 * <ul>
 *   <li><b>Ground-object semi-join ({@code O55b}):</b> {@code (?s, <p>, <o>)} into a compact
 *       {@link SemiJoinSet} (subject &rarr; multiplicity).</li>
 *   <li><b>Predicate-only counted semi-join ({@code O55c}):</b> {@link CountedPattern}
 *       {@code (?s, <p>, ?unused)} into a compact {@link SemiJoinSet} (zero object values stored).</li>
 *   <li><b>Predicate-only variable-object map ({@code O55c}):</b> {@code (?s, <p>, ?o)} into a
 *       compact {@code Map<Resource, Object>} ({@link Value} for single-valued subjects,
 *       {@link List} for multi-valued subjects), consumed directly by {@link BatchedJoinStep}
 *       and {@link StoreStatementPatternStep} without {@link Statement} allocation.</li>
 * </ul>
 * Below {@value #SMALL_SEMIJOIN_CARD} triples, triggers after {@code max(256, card / lookupCost)}
 * probes; between {@value #SMALL_SEMIJOIN_CARD} and {@value #MAX_SEMIJOIN_CARD}, requires
 * {@code card / 2} probes so medium-probe queries never over-scan.
 */
public final class AdaptivePredicateCache {
    /** Small cardinality threshold using {@code card / lookupCost} trigger (O55b/O55c/O62). */
    static final long SMALL_SEMIJOIN_CARD = 60_000L;
    /** Maximum cardinality eligible for an adaptive table (requires {@code card / 2} probes above {@value #SMALL_SEMIJOIN_CARD}). */
    static final long MAX_SEMIJOIN_CARD = 500_000L;
    /** Hard scan cap if drifted stats underestimate cardinality. */
    static final long MAX_SEMIJOIN_SCAN = 600_000L;
    /** Sentinel returned by {@link #lookupRaw} when a pattern is covered but has zero matches. */
    public static final Object NO_MATCH = new Object();

    /** Zero-I/O access to prefetched planner cardinalities. */
    public interface Stats {
        long predicateObjectCount(IRI predicate, Value object);

        default long predicateCount(final IRI predicate) {
            return -1L;
        }
    }

    /** Direct uncached statement scan against the store (all graphs, enforcing query auths/TTL). */
    @FunctionalInterface
    public interface DirectScanner {
        CloseableIteration<? extends Statement> scan(IRI predicate, Value object);
    }

    /** Optional raw UTF-8 subject-bytes scan on {@code po} for ground-object semi-joins (O62). */
    @FunctionalInterface
    public interface SubjectBytesScanner {
        CloseableIteration<byte[]> scanSubjects(IRI predicate, Value object);
    }

    private record PoKey(IRI predicate, Value object) {
    }

    /**
     * Compact open-addressing UTF-8 subject-bytes set with multiplicity counts (O62), eliminating
     * {@code RyaStatement}, {@code RyaIRI}, {@code SimpleIRI}, and {@code HashMap.Node} allocation
     * on both build and ASCII probe.
     */
    private static final class RawSubjectSet {
        private byte[][] keys;
        private int[] counts;
        private int mask;
        private int size;
        private int resizeAt;

        RawSubjectSet(final int expectedEntries) {
            int cap = 64;
            final long wanted = Math.max(64L, ((long) expectedEntries * 10L) / 7L + 1L);
            while (cap < wanted && cap < (1 << 24)) {
                cap <<= 1;
            }
            this.keys = new byte[cap][];
            this.counts = new int[cap];
            this.mask = cap - 1;
            this.resizeAt = (cap * 7) / 10;
        }

        void add(final byte[] key) {
            if (size >= resizeAt) {
                rehash();
            }
            final int h = hashBytes(key);
            int slot = h & mask;
            while (true) {
                final byte[] existing = keys[slot];
                if (existing == null) {
                    keys[slot] = key;
                    counts[slot] = 1;
                    size++;
                    return;
                }
                if (Arrays.equals(existing, key)) {
                    counts[slot]++;
                    return;
                }
                slot = (slot + 1) & mask;
            }
        }

        int multiplicity(final Resource subject) {
            final String s = subject instanceof IRI ? subject.stringValue()
                    : org.tripatha.api.resolver.RdfToRyaConversions.convertResource(subject).getData();
            final int len = s.length();
            int h = 0x811c9dc5;
            boolean ascii = true;
            for (int i = 0; i < len; i++) {
                final char c = s.charAt(i);
                if (c >= 0x80) {
                    ascii = false;
                    break;
                }
                h = (h ^ c) * 0x01000193;
            }
            if (ascii) {
                int slot = h & mask;
                while (true) {
                    final byte[] existing = keys[slot];
                    if (existing == null) {
                        return 0;
                    }
                    if (equalsAscii(existing, s, len)) {
                        return counts[slot];
                    }
                    slot = (slot + 1) & mask;
                }
            }
            final byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            int slot = hashBytes(utf8) & mask;
            while (true) {
                final byte[] existing = keys[slot];
                if (existing == null) {
                    return 0;
                }
                if (Arrays.equals(existing, utf8)) {
                    return counts[slot];
                }
                slot = (slot + 1) & mask;
            }
        }

        private void rehash() {
            final byte[][] oldKeys = keys;
            final int[] oldCounts = counts;
            final int newCap = oldKeys.length << 1;
            final byte[][] newKeys = new byte[newCap][];
            final int[] newCounts = new int[newCap];
            final int newMask = newCap - 1;
            for (int i = 0; i < oldKeys.length; i++) {
                final byte[] k = oldKeys[i];
                if (k == null) {
                    continue;
                }
                int slot = hashBytes(k) & newMask;
                while (newKeys[slot] != null) {
                    slot = (slot + 1) & newMask;
                }
                newKeys[slot] = k;
                newCounts[slot] = oldCounts[i];
            }
            this.keys = newKeys;
            this.counts = newCounts;
            this.mask = newMask;
            this.resizeAt = (newCap * 7) / 10;
        }

        private static int hashBytes(final byte[] b) {
            int h = 0x811c9dc5;
            for (int i = 0; i < b.length; i++) {
                h = (h ^ (b[i] & 0xFF)) * 0x01000193;
            }
            return h;
        }

        private static boolean equalsAscii(final byte[] b, final String s, final int len) {
            if (b.length != len) {
                return false;
            }
            for (int i = 0; i < len; i++) {
                if ((b[i] & 0xFF) != s.charAt(i)) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final class SemiJoinSet {
        static final SemiJoinSet ABORTED = new SemiJoinSet(Set.of(), null, null);
        final Set<Resource> subjects;
        final Map<Resource, Integer> extraCounts; // non-null only when a subject repeats across graphs
        final RawSubjectSet rawSubjects; // non-null for O62 raw-byte PO semi-joins

        SemiJoinSet(final Set<Resource> subjects, final Map<Resource, Integer> extraCounts,
                final RawSubjectSet rawSubjects) {
            this.subjects = subjects;
            this.extraCounts = extraCounts;
            this.rawSubjects = rawSubjects;
        }

        int multiplicity(final Resource subject) {
            if (rawSubjects != null) {
                return rawSubjects.multiplicity(subject);
            }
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

    private static final class PredicateMap {
        static final PredicateMap ABORTED = new PredicateMap(Map.of());
        /** Maps subject &rarr; single {@link Value} or {@link List}&lt;{@link Value}&gt; (preserving multiplicity). */
        final Map<Resource, Object> bySubject;

        PredicateMap(final Map<Resource, Object> bySubject) {
            this.bySubject = bySubject;
        }

        Object getRaw(final Resource subject) {
            final Object v = bySubject.get(subject);
            return v == null ? NO_MATCH : v;
        }

        int multiplicity(final Resource subject) {
            final Object v = bySubject.get(subject);
            if (v == null) {
                return 0;
            }
            return v instanceof List<?> list ? list.size() : 1;
        }
    }

    private final Stats stats;
    private final DirectScanner scanner;
    private final SubjectBytesScanner rawSubjectScanner;
    private final ValueFactory vf;
    private final int lookupCost;

    private final ConcurrentHashMap<PoKey, SemiJoinSet> semiJoins = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<PoKey, AtomicInteger> semiJoinProbes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<IRI, SemiJoinSet> countedPredicates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<IRI, AtomicInteger> countedPredProbes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<IRI, PredicateMap> predicateMaps = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<IRI, AtomicInteger> predMapProbes = new ConcurrentHashMap<>();
    private volatile boolean anyActive;

    public AdaptivePredicateCache(final Stats stats, final DirectScanner scanner, final ValueFactory vf,
            final int lookupCost) {
        this(stats, scanner, null, vf, lookupCost);
    }

    public AdaptivePredicateCache(final Stats stats, final DirectScanner scanner,
            final SubjectBytesScanner rawSubjectScanner, final ValueFactory vf, final int lookupCost) {
        this.stats = stats;
        this.scanner = scanner;
        this.rawSubjectScanner = rawSubjectScanner;
        this.vf = vf;
        this.lookupCost = Math.max(4, lookupCost);
    }

    /** Fast volatile check for whether any adaptive semi-join or predicate table has been materialized yet. */
    public boolean hasTables() {
        return anyActive;
    }

    /** Prefetched predicate cardinality from planner stats, or {@code -1} if unavailable. */
    public long predicateCount(final IRI predicate) {
        return stats == null || predicate == null ? -1L : stats.predicateCount(predicate);
    }

    /** Backend random-lookup cost factor used to trade off point seeks against sequential scans. */
    public int lookupCost() {
        return lookupCost;
    }

    /** True when {@code key} is covered by an active semi-join set or predicate map. */
    public boolean isCovered(final LookupKey key) {
        if (!anyActive || !key.contexts().isEmpty()
                || key.subject() == null || key.predicate() == null) {
            return false;
        }
        if (key.object() != null) {
            final SemiJoinSet set = semiJoins.get(new PoKey(key.predicate(), key.object()));
            return set != null && set != SemiJoinSet.ABORTED;
        }
        final PredicateMap map = predicateMaps.get(key.predicate());
        return map != null && map != PredicateMap.ABORTED;
    }

    /**
     * Zero-allocation raw lookup: returns {@code null} if uncovered, {@link #NO_MATCH} if absent,
     * {@link Integer} multiplicity for ground {@code (s, p, o)}, or {@link Value}/{@link List}
     * of {@link Value}s for variable-object {@code (s, p, null)}.
     */
    public Object lookupRaw(final Resource subject, final IRI predicate, final Value object) {
        if (!anyActive || subject == null || predicate == null) {
            return null;
        }
        if (object != null) {
            final SemiJoinSet set = semiJoins.get(new PoKey(predicate, object));
            if (set == null || set == SemiJoinSet.ABORTED) {
                return null;
            }
            final int mult = set.multiplicity(subject);
            return mult <= 0 ? NO_MATCH : Integer.valueOf(mult);
        }
        final PredicateMap map = predicateMaps.get(predicate);
        if (map == null || map == PredicateMap.ABORTED) {
            return null;
        }
        return map.getRaw(subject);
    }

    /**
     * Zero-allocation count lookup for {@code (s, p, null)} against active counted-predicate sets
     * or predicate maps (O55c). Returns {@code >= 0} when covered, or {@code -1} on miss.
     */
    public long lookupCount(final Resource subject, final IRI predicate) {
        if (!anyActive || subject == null || predicate == null) {
            return -1L;
        }
        final SemiJoinSet counted = countedPredicates.get(predicate);
        if (counted != null && counted != SemiJoinSet.ABORTED) {
            return counted.multiplicity(subject);
        }
        final PredicateMap map = predicateMaps.get(predicate);
        if (map != null && map != PredicateMap.ABORTED) {
            return map.multiplicity(subject);
        }
        return -1L;
    }

    /** Looks up {@code (s, p, o)} or {@code (s, p, null)} in an active table, or returns {@code null} on miss. */
    @SuppressWarnings("unchecked")
    public List<Statement> lookupExisting(final Resource subject, final IRI predicate, final Value object) {
        if (!anyActive || subject == null || predicate == null) {
            return null;
        }
        if (object != null) {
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
        final PredicateMap map = predicateMaps.get(predicate);
        if (map == null || map == PredicateMap.ABORTED) {
            return null;
        }
        final Object raw = map.bySubject.get(subject);
        if (raw == null) {
            return List.of();
        }
        if (raw instanceof Value v) {
            return List.of(vf.createStatement(subject, predicate, v));
        }
        final List<Value> vals = (List<Value>) raw;
        final List<Statement> out = new java.util.ArrayList<>(vals.size());
        for (final Value v : vals) {
            out.add(vf.createStatement(subject, predicate, v));
        }
        return out;
    }

    /** Records a batch of lookup keys, lazily building semi-join sets or predicate maps once probes justify the scan. */
    public void observeKeys(final Collection<LookupKey> keys) {
        if (stats == null || keys.isEmpty()) {
            return;
        }
        Map<PoKey, Integer> poCounts = null;
        Map<IRI, Integer> pCounts = null;
        for (final LookupKey key : keys) {
            if (!key.contexts().isEmpty() || key.subject() == null || key.predicate() == null) {
                continue;
            }
            if (key.object() != null) {
                final PoKey pk = new PoKey(key.predicate(), key.object());
                if (!semiJoins.containsKey(pk)) {
                    if (poCounts == null) {
                        poCounts = new HashMap<>(4);
                    }
                    poCounts.merge(pk, 1, Integer::sum);
                }
            } else {
                final IRI pred = key.predicate();
                if (!predicateMaps.containsKey(pred)) {
                    if (pCounts == null) {
                        pCounts = new HashMap<>(4);
                    }
                    pCounts.merge(pred, 1, Integer::sum);
                }
            }
        }
        if (poCounts != null) {
            for (final Map.Entry<PoKey, Integer> e : poCounts.entrySet()) {
                maybeBuildSemiJoin(e.getKey(), e.getValue());
            }
        }
        if (pCounts != null) {
            for (final Map.Entry<IRI, Integer> e : pCounts.entrySet()) {
                maybeBuildPredicateMap(e.getKey(), e.getValue());
            }
        }
    }

    /** Records a batch of {@link CountedPattern} keys {@code (s, p, null)}, lazily building compact count sets (O55c). */
    public void observeCountedKeys(final Collection<LookupKey> counted) {
        if (stats == null || counted.isEmpty()) {
            return;
        }
        Map<IRI, Integer> pCounts = null;
        for (final LookupKey key : counted) {
            if (!key.contexts().isEmpty() || key.subject() == null || key.predicate() == null || key.object() != null) {
                continue;
            }
            final IRI pred = key.predicate();
            if (!countedPredicates.containsKey(pred) && !isActivePredicateMap(pred)) {
                if (pCounts == null) {
                    pCounts = new HashMap<>(4);
                }
                pCounts.merge(pred, 1, Integer::sum);
            }
        }
        if (pCounts != null) {
            for (final Map.Entry<IRI, Integer> e : pCounts.entrySet()) {
                maybeBuildCountedPredicate(e.getKey(), e.getValue());
            }
        }
    }

    private boolean isActivePredicateMap(final IRI pred) {
        final PredicateMap map = predicateMaps.get(pred);
        return map != null && map != PredicateMap.ABORTED;
    }

    private long probeThreshold(final long card) {
        return card <= SMALL_SEMIJOIN_CARD
                ? Math.max(256L, card / lookupCost)
                : Math.max(256L, card / 2L);
    }

    /**
     * Counted-predicate threshold: {@code RocksCount} counts keys natively without decoding values,
     * so above 10k rows a full {@code PO} decode only wins when probes reach {@code pCard} (e.g.
     * repeated subjects or high-fanout filters), avoiding over-scanning OPTIONALs like WatDiv C3.
     */
    private long countedThreshold(final long pCard) {
        return pCard <= 10_000L
                ? Math.max(256L, pCard / lookupCost)
                : Math.max(512L, pCard);
    }

    /**
     * Variable-object predicate-map threshold: decoding both subject and object values is ~2× heavier
     * than a subject-only semi-join, so require {@code max(512, pCard / 2)} probes before scanning.
     */
    private long predicateMapThreshold(final long pCard) {
        return Math.max(512L, pCard / 2L);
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
        if (probes < probeThreshold(poCard)) {
            return;
        }
        final SemiJoinSet built = semiJoins.computeIfAbsent(pk, key -> buildSemiJoin(key.predicate(), key.object(), poCard));
        if (built != SemiJoinSet.ABORTED) {
            anyActive = true;
        }
    }

    private void maybeBuildCountedPredicate(final IRI pred, final int deltaProbes) {
        if (countedPredicates.containsKey(pred) || isActivePredicateMap(pred)) {
            return;
        }
        final long pCard = stats.predicateCount(pred);
        if (pCard <= 0L || pCard > MAX_SEMIJOIN_CARD) {
            countedPredicates.putIfAbsent(pred, SemiJoinSet.ABORTED);
            return;
        }
        final int probes = countedPredProbes.computeIfAbsent(pred, k -> new AtomicInteger()).addAndGet(deltaProbes);
        if (probes < countedThreshold(pCard)) {
            return;
        }
        final SemiJoinSet built = countedPredicates.computeIfAbsent(pred, key -> buildSemiJoin(key, null, pCard));
        if (built != SemiJoinSet.ABORTED) {
            anyActive = true;
        }
    }

    private void maybeBuildPredicateMap(final IRI pred, final int deltaProbes) {
        if (predicateMaps.containsKey(pred)) {
            return;
        }
        final long pCard = stats.predicateCount(pred);
        if (pCard <= 0L || pCard > MAX_SEMIJOIN_CARD) {
            predicateMaps.putIfAbsent(pred, PredicateMap.ABORTED);
            return;
        }
        final int probes = predMapProbes.computeIfAbsent(pred, k -> new AtomicInteger()).addAndGet(deltaProbes);
        if (probes < predicateMapThreshold(pCard)) {
            return;
        }
        final PredicateMap built = predicateMaps.computeIfAbsent(pred, key -> buildPredicateMap(key, pCard));
        if (built != PredicateMap.ABORTED) {
            anyActive = true;
        }
    }

    private SemiJoinSet buildSemiJoin(final IRI predicate, final Value object, final long estCard) {
        final int initCap = (int) Math.min(MAX_SEMIJOIN_SCAN, Math.max(64L, estCard));
        final String label = object != null
                ? "adaptive semi-join (O62): raw PO subject scan of " + predicate.getLocalName() + " = " + object + " (est. " + estCard + ")"
                : "adaptive counted semi-join (O55c): PO scan of " + predicate.getLocalName() + " (est. " + estCard + ")";
        if (object != null && rawSubjectScanner != null) {
            final CloseableIteration<byte[]> rawIt = rawSubjectScanner.scanSubjects(predicate, object);
            if (rawIt != null) {
                final RawSubjectSet rawSet = new RawSubjectSet(initCap);
                long seen = 0L;
                try (StoreTrace.Reason why = StoreTrace.reason(() -> label); rawIt) {
                    while (rawIt.hasNext()) {
                        if ((++seen & 0x3FFL) == 0L && Thread.currentThread().isInterrupted()) {
                            throw new QueryInterruptedException("Query interrupted during adaptive semi-join scan");
                        }
                        if (seen > MAX_SEMIJOIN_SCAN) {
                            return SemiJoinSet.ABORTED;
                        }
                        rawSet.add(rawIt.next());
                    }
                }
                return new SemiJoinSet(null, null, rawSet);
            }
        }
        final Set<Resource> subjects = HashSet.newHashSet(initCap);
        Map<Resource, Integer> extra = null;
        long seen = 0L;
        try (StoreTrace.Reason why = StoreTrace.reason(() -> label);
                CloseableIteration<? extends Statement> it = scanner.scan(predicate, object)) {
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
        return new SemiJoinSet(subjects, extra, null);
    }

    @SuppressWarnings("unchecked")
    private PredicateMap buildPredicateMap(final IRI predicate, final long estCard) {
        final int initCap = (int) Math.min(MAX_SEMIJOIN_SCAN, Math.max(64L, estCard));
        final Map<Resource, Object> bySubject = HashMap.newHashMap(initCap);
        long seen = 0L;
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "adaptive predicate map (O55c): PO scan of "
                + predicate.getLocalName() + " (est. " + estCard + ")");
                CloseableIteration<? extends Statement> it = scanner.scan(predicate, null)) {
            while (it.hasNext()) {
                if ((++seen & 0x3FFL) == 0L && Thread.currentThread().isInterrupted()) {
                    throw new QueryInterruptedException("Query interrupted during adaptive predicate map scan");
                }
                if (seen > MAX_SEMIJOIN_SCAN) {
                    return PredicateMap.ABORTED;
                }
                final Statement st = it.next();
                final Resource s = st.getSubject();
                final Value o = st.getObject();
                final Object prev = bySubject.putIfAbsent(s, o);
                if (prev != null) {
                    if (prev instanceof List<?> list) {
                        ((List<Value>) list).add(o);
                    } else {
                        final List<Value> multi = new java.util.ArrayList<>(2);
                        multi.add((Value) prev);
                        multi.add(o);
                        bySubject.put(s, multi);
                    }
                }
            }
        }
        return new PredicateMap(bySubject);
    }
}
