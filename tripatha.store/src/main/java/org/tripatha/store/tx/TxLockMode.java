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

import java.util.Locale;

/** Optimistic concurrency lock granularity for transactional commits (Level 3). */
public enum TxLockMode {
    /** No optimistic locks; relies on Level 1 buffering and optional Level 2 commit journal only. */
    NONE,
    /** One optimistic version/lease lock per touched named graph (or default graph), scoped by visibility. */
    GRAPH,
    /** One optimistic version/lease lock per touched subject IRI (capped by {@code tx.maxsubjectlocks}), scoped by visibility. */
    SUBJECT;

    /** Parses {@code none}, {@code graph} (default when null/blank), or {@code subject}. */
    public static TxLockMode parse(final String value) {
        if (value == null || value.isBlank()) {
            return GRAPH;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "none" -> NONE;
            case "graph" -> GRAPH;
            case "subject" -> SUBJECT;
            default -> throw new IllegalArgumentException(
                    "tx.locking must be none, graph, or subject, not: " + value);
        };
    }
}
