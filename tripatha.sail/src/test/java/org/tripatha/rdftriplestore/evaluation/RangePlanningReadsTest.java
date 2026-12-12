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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.tripatha.store.DatatypeMarkers.PredicateData;

class RangePlanningReadsTest {
    private final IRI predicate = SimpleValueFactory.getInstance().createIRI("urn:p");
    private final ValueRangeOptimizer.Store store = mock(ValueRangeOptimizer.Store.class);
    private final RangePlanningReads reads = new RangePlanningReads(store);

    @Test
    void markerLookupUpgradesOnceEvenWhenTheStoreHasNoHistogram() {
        final var data = Optional.of(new PredicateData(Set.of("urn:type"), null));
        when(store.predicateData(predicate, false)).thenReturn(data);
        when(store.predicateData(predicate, true)).thenReturn(data);
        for (final boolean needHistogram : List.of(false, false, true, true, false)) {
            assertEquals(data, reads.metadata(predicate, needHistogram));
        }
        verify(store).predicateData(predicate, false);
        verify(store).predicateData(predicate, true);
        verifyNoMoreInteractions(store);
    }

    @Test
    void aDifferentCapRequiresAnotherCount() {
        when(store.count(predicate, List.of(), 10)).thenReturn(10L);
        when(store.count(predicate, List.of(), 20)).thenReturn(15L);
        assertEquals(10, reads.count(predicate, List.of(), 10));
        assertEquals(10, reads.count(predicate, List.of(), 10));
        assertEquals(15, reads.count(predicate, List.of(), 20));
        verify(store).count(predicate, List.of(), 10);
        verify(store).count(predicate, List.of(), 20);
        verifyNoMoreInteractions(store);
    }

    @Test
    void reachedCapIsOnlyALowerBound() {
        assertEquals(10, new RangeEstimate.Uncounted(50).estimate(100));
        assertEquals(25, new RangeEstimate.Counted(25, 50).estimate(100));
        assertEquals(100, new RangeEstimate.Counted(50, 50).estimate(100));
        assertEquals(50, new RangeEstimate.Counted(50, 50).estimate(5));
        assertEquals(83, new RangeEstimate.Histogram(83, 50).estimate(100));
    }
}
