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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.rdf4j.common.iteration.CloseableIteratorIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link AdaptivePredicateCache} (O55b calibrated small-PO semi-join). */
class AdaptivePredicateCacheTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI P_COUNTRY = VF.createIRI("urn:test:country");
    private static final IRI O_US = VF.createIRI("urn:test:US");
    private static final IRI O_BIG = VF.createIRI("urn:test:BIG");

    @Test
    void smallPoSemiJoinTriggersAtCalibratedThresholdAndPreservesMultiGraphMultiplicity() {
        final IRI s1 = VF.createIRI("urn:test:r1");
        final IRI s2 = VF.createIRI("urn:test:r2");
        final IRI s3 = VF.createIRI("urn:test:r3");
        final List<Statement> stored = List.of(
                VF.createStatement(s1, P_COUNTRY, O_US),
                VF.createStatement(s1, P_COUNTRY, O_US), // duplicate across two graphs
                VF.createStatement(s2, P_COUNTRY, O_US));
        final AtomicInteger scans = new AtomicInteger();
        final AdaptivePredicateCache.Stats stats = (predicate, object) -> {
            if (P_COUNTRY.equals(predicate) && O_US.equals(object)) {
                return 4_000L; // threshold = max(256, 4000 / 8) = 500
            }
            if (P_COUNTRY.equals(predicate) && O_BIG.equals(object)) {
                return 600_000L; // exceeds MAX_SEMIJOIN_CARD (500,000) -> never scanned
            }
            return -1L;
        };
        final AdaptivePredicateCache cache = new AdaptivePredicateCache(stats,
                (p, o) -> {
                    scans.incrementAndGet();
                    return new CloseableIteratorIteration<>(stored.iterator());
                }, VF, 8);

        // Below calibrated threshold (500): must not scan eagerly (protects selective / LIMIT queries).
        final List<LookupKey> firstBatch = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            firstBatch.add(LookupKey.of(VF.createIRI("urn:test:x" + i), P_COUNTRY, O_US));
            firstBatch.add(LookupKey.of(VF.createIRI("urn:test:x" + i), P_COUNTRY, O_BIG));
        }
        cache.observeKeys(firstBatch);
        assertEquals(0, scans.get());
        assertFalse(cache.hasTables());

        // Crossing calibrated threshold triggers exactly one PO scan for O_US and none for O_BIG.
        final List<LookupKey> secondBatch = new ArrayList<>();
        for (int i = 400; i < 600; i++) {
            secondBatch.add(LookupKey.of(VF.createIRI("urn:test:x" + i), P_COUNTRY, O_US));
            secondBatch.add(LookupKey.of(VF.createIRI("urn:test:x" + i), P_COUNTRY, O_BIG));
        }
        cache.observeKeys(secondBatch);
        assertEquals(1, scans.get());
        assertTrue(cache.isCovered(LookupKey.of(s1, P_COUNTRY, O_US)));
        assertFalse(cache.isCovered(LookupKey.of(s1, P_COUNTRY, O_BIG)));
        assertEquals(2, cache.lookupExisting(s1, P_COUNTRY, O_US).size());
        assertEquals(1, cache.lookupExisting(s2, P_COUNTRY, O_US).size());
        assertEquals(0, cache.lookupExisting(s3, P_COUNTRY, O_US).size());
        assertEquals(Integer.valueOf(2), cache.lookupRaw(s1, P_COUNTRY, O_US));
        assertSame(AdaptivePredicateCache.NO_MATCH, cache.lookupRaw(s3, P_COUNTRY, O_US));
        assertNull(cache.lookupRaw(s1, P_COUNTRY, O_BIG));
        assertEquals(1, scans.get());
    }

    @Test
    void largeSemiJoinRequiresHalfCardinalityProbesBeforeScanning() {
        final IRI pLikes = VF.createIRI("urn:likes");
        final IRI oProd = VF.createIRI("urn:prod0");
        final IRI s1 = VF.createIRI("urn:u1");
        final AtomicInteger scans = new AtomicInteger();

        final AdaptivePredicateCache.Stats stats = (p, o) -> 80_000L; // > SMALL_SEMIJOIN_CARD (20k), <= 250k
        final AdaptivePredicateCache cache = new AdaptivePredicateCache(stats,
                (p, o) -> {
                    scans.incrementAndGet();
                    return new CloseableIteratorIteration<>(List.of(VF.createStatement(s1, pLikes, oProd)).iterator());
                },
                VF, 8);

        final LookupKey k = LookupKey.of(s1, pLikes, oProd);
        // 15,000 probes (> 80k / 8 = 10k, but < 80k / 2 = 40k) must NOT trigger a full PO scan.
        cache.observeKeys(java.util.Collections.nCopies(15_000, k));
        assertEquals(0, scans.get(), "large PO semi-join must not trigger at low probe count");

        // Reaching 40,000 probes triggers the single PO scan.
        cache.observeKeys(java.util.Collections.nCopies(25_000, k));
        assertEquals(1, scans.get(), "large PO semi-join triggers once probes reach poCard / 2");
        assertEquals(Integer.valueOf(1), cache.lookupRaw(s1, pLikes, oProd));
    }

    @Test
    void predicateMapMaterializesVariableObjectLookupsAndPreservesMultiValues() {
        final IRI pJob = VF.createIRI("urn:test:jobTitle");
        final IRI s1 = VF.createIRI("urn:test:u1");
        final IRI s2 = VF.createIRI("urn:test:u2");
        final IRI s3 = VF.createIRI("urn:test:u3");
        final var v1 = VF.createLiteral("Engineer");
        final var v2a = VF.createLiteral("Manager");
        final var v2b = VF.createLiteral("Director");
        final List<Statement> stored = List.of(
                VF.createStatement(s1, pJob, v1),
                VF.createStatement(s2, pJob, v2a),
                VF.createStatement(s2, pJob, v2b));
        final AtomicInteger scans = new AtomicInteger();
        final AdaptivePredicateCache.Stats stats = new AdaptivePredicateCache.Stats() {
            @Override
            public long predicateObjectCount(final IRI predicate, final org.eclipse.rdf4j.model.Value object) {
                return -1L;
            }

            @Override
            public long predicateCount(final IRI predicate) {
                return pJob.equals(predicate) ? 4_000L : -1L; // threshold = max(512, 4000 / 2) = 2000
            }
        };
        final AdaptivePredicateCache cache = new AdaptivePredicateCache(stats,
                (p, o) -> {
                    scans.incrementAndGet();
                    assertNull(o);
                    return new CloseableIteratorIteration<>(stored.iterator());
                }, VF, 8);

        cache.observeKeys(java.util.Collections.nCopies(1_500, LookupKey.of(s1, pJob, null)));
        assertEquals(0, scans.get());
        cache.observeKeys(java.util.Collections.nCopies(600, LookupKey.of(s1, pJob, null)));
        assertEquals(1, scans.get());
        assertTrue(cache.isCovered(LookupKey.of(s1, pJob, null)));
        assertEquals(v1, cache.lookupRaw(s1, pJob, null));
        assertEquals(List.of(v2a, v2b), cache.lookupRaw(s2, pJob, null));
        assertSame(AdaptivePredicateCache.NO_MATCH, cache.lookupRaw(s3, pJob, null));
        assertEquals(1L, cache.lookupCount(s1, pJob));
        assertEquals(2L, cache.lookupCount(s2, pJob));
        assertEquals(0L, cache.lookupCount(s3, pJob));
        assertEquals(2, cache.lookupExisting(s2, pJob, null).size());
    }

    @Test
    void countedPredicateSemiJoinTriggersAndCountsWithoutObjectValues() {
        final IRI pVotes = VF.createIRI("urn:test:totalVotes");
        final IRI s1 = VF.createIRI("urn:test:rev1");
        final IRI s2 = VF.createIRI("urn:test:rev2");
        final List<Statement> stored = List.of(
                VF.createStatement(s1, pVotes, VF.createLiteral(10)),
                VF.createStatement(s1, pVotes, VF.createLiteral(20)));
        final AtomicInteger scans = new AtomicInteger();
        final AdaptivePredicateCache.Stats stats = new AdaptivePredicateCache.Stats() {
            @Override
            public long predicateObjectCount(final IRI predicate, final org.eclipse.rdf4j.model.Value object) {
                return -1L;
            }

            @Override
            public long predicateCount(final IRI predicate) {
                return pVotes.equals(predicate) ? 3_200L : -1L; // threshold = 400
            }
        };
        final AdaptivePredicateCache cache = new AdaptivePredicateCache(stats,
                (p, o) -> {
                    scans.incrementAndGet();
                    return new CloseableIteratorIteration<>(stored.iterator());
                }, VF, 8);

        cache.observeCountedKeys(java.util.Collections.nCopies(300, LookupKey.of(s1, pVotes, null)));
        assertEquals(0, scans.get());
        cache.observeCountedKeys(java.util.Collections.nCopies(150, LookupKey.of(s1, pVotes, null)));
        assertEquals(1, scans.get());
        assertEquals(2L, cache.lookupCount(s1, pVotes));
        assertEquals(0L, cache.lookupCount(s2, pVotes));
        // Counted set does not materialize object values, so lookupRaw remains uncovered.
        assertNull(cache.lookupRaw(s1, pVotes, null));
    }

    @Test
    void rawSubjectBytesSemiJoinHandlesAsciiNonAsciiAndMultiplicity() {
        final IRI pLikes = VF.createIRI("urn:test:likes");
        final IRI oProd = VF.createIRI("urn:test:Product0");
        final IRI sAscii = VF.createIRI("urn:test:user1");
        final IRI sUnicode = VF.createIRI("urn:test:用户_é");
        final IRI sMiss = VF.createIRI("urn:test:nobody");
        final List<byte[]> rawSubjects = List.of(
                sAscii.stringValue().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                sAscii.stringValue().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                sUnicode.stringValue().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        final AtomicInteger rawScans = new AtomicInteger();
        final AdaptivePredicateCache.Stats stats = (p, o) -> pLikes.equals(p) && oProd.equals(o) ? 1_000L : -1L;
        final AdaptivePredicateCache cache = new AdaptivePredicateCache(
                stats,
                (p, o) -> {
                    throw new AssertionError("Statement scanner should not be used when rawSubjectScanner is available");
                },
                (p, o) -> {
                    rawScans.incrementAndGet();
                    return new CloseableIteratorIteration<>(rawSubjects.iterator());
                },
                VF, 8);

        cache.observeKeys(java.util.Collections.nCopies(300, LookupKey.of(sAscii, pLikes, oProd)));
        assertEquals(1, rawScans.get());
        assertTrue(cache.isCovered(LookupKey.of(sAscii, pLikes, oProd)));
        assertEquals(2, cache.lookupExisting(sAscii, pLikes, oProd).size());
        assertEquals(1, cache.lookupExisting(sUnicode, pLikes, oProd).size());
        assertEquals(0, cache.lookupExisting(sMiss, pLikes, oProd).size());
        assertSame(AdaptivePredicateCache.NO_MATCH, cache.lookupRaw(sMiss, pLikes, oProd));
        assertEquals(1, cache.lookupRaw(sUnicode, pLikes, oProd));
        assertEquals(2, cache.lookupRaw(sAscii, pLikes, oProd));
    }
}
