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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.eclipse.rdf4j.model.IRI;
import org.tripatha.api.domain.RyaValueRange;
import org.tripatha.store.DatatypeMarkers.PredicateData;

/** Query-local reads under one set of authorizations. Never shared across queries. */
final class RangePlanningReads {
    private record CountKey(IRI predicate, List<RyaValueRange> ranges, long cap) {
        CountKey {
            ranges = List.copyOf(ranges);
        }
    }

    private record Lookup(Optional<PredicateData> data, boolean askedForHistogram) {
        boolean covers(final boolean needHistogram) {
            return !needHistogram || askedForHistogram || data.isEmpty() || data.get().histogram() != null;
        }
    }

    private final ValueRangeOptimizer.Store store;
    private final Map<IRI, Lookup> metadata = new HashMap<>();
    private final Map<CountKey, Long> counts = new HashMap<>();

    RangePlanningReads(final ValueRangeOptimizer.Store store) {
        this.store = store;
    }

    Optional<PredicateData> metadata(final IRI predicate, final boolean needHistogram) {
        final Lookup cached = metadata.get(predicate);
        if (cached != null && cached.covers(needHistogram)) {
            return cached.data();
        }
        final var data = store.predicateData(predicate, needHistogram);
        metadata.put(predicate, new Lookup(data, needHistogram));
        return data;
    }

    long count(final IRI predicate, final List<RyaValueRange> ranges, final long cap) {
        return counts.computeIfAbsent(new CountKey(predicate, ranges, cap),
                key -> store.count(key.predicate(), key.ranges(), key.cap()));
    }
}
