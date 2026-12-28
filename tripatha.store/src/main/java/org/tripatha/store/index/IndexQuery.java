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
package org.tripatha.store.index;

import org.tripatha.store.index.geo.GeoRegion;
import org.tripatha.store.index.text.TextCandidates;

/** A lookup in one secondary index. Its results are candidates: the query's filter checks them. */
public sealed interface IndexQuery {

    IndexType type();

    /**
     * Text literals that may satisfy a text query. When {@code syntheticMatch} is non-null, the
     * query is exact in the text index and the object variable is unused outside {@code text:matches},
     * so covering searches may return synthetic statements directly from the index without
     * {@code spo} point lookups (ARCH.md 20.3.11, O66c). When {@code limit >= 0}, an enclosing
     * {@code LIMIT + OFFSET} bounds the query so {@code O66d} avoids fan-out slicing for small limits.
     */
    record Text(TextCandidates candidates, String syntheticMatch, long limit) implements IndexQuery {
        public Text(final TextCandidates candidates) {
            this(candidates, null, -1L);
        }

        public Text(final TextCandidates candidates, final String syntheticMatch) {
            this(candidates, syntheticMatch, -1L);
        }

        @Override
        public IndexType type() {
            return IndexType.TEXT;
        }
    }

    /** Geometries that may lie in a region. */
    record Geo(GeoRegion region) implements IndexQuery {
        @Override
        public IndexType type() {
            return IndexType.GEO;
        }
    }
}
