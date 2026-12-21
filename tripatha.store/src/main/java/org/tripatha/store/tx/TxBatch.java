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
package org.tripatha.store.tx;

import java.util.List;
import java.util.Objects;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;

/**
 * An ordered, concrete set of mutations ready to be journaled in {@code <prefix>txlog} and applied
 * to the store. Every {@link Add} carries a fixed timestamp and every {@link Delete} carries the
 * exact stored statement (timestamp and visibility included), so replaying a batch after a crash
 * is deterministic and idempotent across {@code spo}, {@code po}, {@code osp}, {@code graphs}, and
 * secondary indexes.
 */
public record TxBatch(String txId, String auths, List<Entry> entries) {

    public TxBatch {
        Objects.requireNonNull(txId, "txId");
        auths = auths == null ? "" : auths;
        entries = List.copyOf(entries);
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /** One ordered mutation inside a committed batch. */
    public sealed interface Entry permits Add, Delete, Clear {
    }

    /** Insert one concrete statement (timestamp fixed before journaling). */
    public record Add(RyaStatement statement) implements Entry {
        public Add {
            Objects.requireNonNull(statement, "statement");
        }
    }

    /** Delete one concrete stored statement (exact timestamp and visibility). */
    public record Delete(RyaStatement statement) implements Entry {
        public Delete {
            Objects.requireNonNull(statement, "statement");
        }
    }

    /**
     * Clear graphs: empty {@code graphs} clears all visible graphs; a {@code null} element clears
     * the default graph; non-null elements clear those named graphs.
     */
    public record Clear(List<RyaIRI> graphs) implements Entry {
        public Clear {
            // Preserve null elements (default graph) by copying into an unmodifiable ArrayList.
            graphs = java.util.Collections.unmodifiableList(new java.util.ArrayList<>(graphs));
        }
    }
}
