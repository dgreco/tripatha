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

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;

import org.tripatha.store.index.geo.GeoCells;
import org.tripatha.store.index.geo.GeoSupport;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;

/**
 * Files each {@code geo:wktLiteral} under the Google S2 Hilbert cells covering its geometry,
 * storing WKT literals up to {@value #MAX_INLINE_WKT_BYTES} bytes inline in the cell value so
 * geo searches can avoid {@code spo} point lookups (ARCH.md 20.3.11, O66b).
 */
public final class GeoIndex implements SecondaryIndex {
    /** Largest WKT literal (UTF-8 bytes) stored inline in the index cell; larger ones resolve against {@code spo}. */
    public static final int MAX_INLINE_WKT_BYTES = 1024;

    @Override
    public IndexType type() {
        return IndexType.GEO;
    }

    @Override
    public String definition() {
        return GeoCells.DEFINITION;
    }

    @Override
    public Collection<String> terms(final RyaStatement st) {
        if (st.getObject() instanceof RyaIRI || !GeoSupport.isWkt(st.getObject().getDataType())
                || st.getObject().getData() == null) {
            return List.of();
        }
        // WKT that doesn't parse is stored but not indexed; geof: functions reject it too.
        return GeoSupport.parse(st.getObject().getData()).map(GeoCells::store).orElse(List.of());
    }

    @Override
    public List<RowMutation> puts(final RyaStatement st) {
        final Collection<String> cells = terms(st);
        if (cells.isEmpty()) {
            return List.of();
        }
        final byte[] wkt = st.getObject().getData().getBytes(StandardCharsets.UTF_8);
        return IndexKeys.mutations(cells, st, false, wkt.length <= MAX_INLINE_WKT_BYTES ? wkt : null);
    }
}
