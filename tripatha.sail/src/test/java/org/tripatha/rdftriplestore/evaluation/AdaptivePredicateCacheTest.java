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
                return 300_000L; // exceeds MAX_SEMIJOIN_CARD (250,000) -> never scanned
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
}
