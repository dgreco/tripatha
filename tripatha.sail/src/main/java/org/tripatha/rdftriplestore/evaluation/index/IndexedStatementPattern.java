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
package org.tripatha.rdftriplestore.evaluation.index;

import java.util.Objects;

import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;

import org.tripatha.store.index.IndexQuery;

/**
 * A statement pattern whose object is filtered by a text or geo function, so its matches can be
 * looked up in a secondary index instead of scanned. It matches the same statements as the
 * pattern it replaces would once the filter is applied: the filter stays in the query and makes
 * the exact check.
 */
public class IndexedStatementPattern extends StatementPattern {
    /** How much an index lookup is assumed to narrow a pattern down, for join ordering. */
    public static final double SELECTIVITY = 0.001;

    private final IndexQuery indexQuery;
    private final long estimatedCardinality;

    public IndexedStatementPattern(final StatementPattern original, final IndexQuery indexQuery) {
        this(original, indexQuery, -1L);
    }

    public IndexedStatementPattern(final StatementPattern original, final IndexQuery indexQuery,
            final long estimatedCardinality) {
        super(original.getScope(), clone(original.getSubjectVar()), clone(original.getPredicateVar()),
                clone(original.getObjectVar()), clone(original.getContextVar()));
        this.indexQuery = indexQuery;
        this.estimatedCardinality = estimatedCardinality;
    }

    private static Var clone(final Var var) {
        return var == null ? null : var.clone();
    }

    public IndexQuery getIndexQuery() {
        return indexQuery;
    }

    /** Posting-count estimate from {@code TextCounts}, or {@code -1} when unavailable (geo, prefix, or no counts). */
    public long getEstimatedCardinality() {
        return estimatedCardinality;
    }

    /** Estimated cardinality for join ordering: real posting count when available (O55a), else {@link #SELECTIVITY}. */
    public double estimate(final double plain) {
        if (estimatedCardinality >= 0L) {
            return Math.min(plain, Math.max(1d, estimatedCardinality));
        }
        return Math.max(1d, plain * SELECTIVITY);
    }

    @Override
    public IndexedStatementPattern clone() {
        return (IndexedStatementPattern) super.clone();
    }

    @Override
    public String getSignature() {
        return super.getSignature() + " [" + indexQuery.type().id() + " index]";
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof IndexedStatementPattern o && super.equals(o) && indexQuery.equals(o.indexQuery);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), indexQuery);
    }
}
