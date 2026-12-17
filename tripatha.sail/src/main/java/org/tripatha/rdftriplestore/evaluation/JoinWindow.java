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

import org.eclipse.rdf4j.query.algebra.Distinct;
import org.eclipse.rdf4j.query.algebra.Extension;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.MultiProjection;
import org.eclipse.rdf4j.query.algebra.Projection;
import org.eclipse.rdf4j.query.algebra.QueryModelNode;
import org.eclipse.rdf4j.query.algebra.Reduced;
import org.eclipse.rdf4j.query.algebra.Slice;

/** A LIMIT sizes only the first fetch. A join or filter may need many more input rows. */
record JoinWindow(int first, int maximum) {
    private static final int INITIAL = 64;

    static JoinWindow forJoin(final QueryModelNode join, final int batchSize) {
        final int first = Math.min(INITIAL, batchSize);
        // Only look through streaming unary operators. An ORDER BY, aggregate or another join
        // between this join and a slice can consume the whole input or trigger extra round trips.
        QueryModelNode parent = join.getParentNode();
        while (parent instanceof Projection || parent instanceof MultiProjection
                || parent instanceof Extension || parent instanceof Filter
                || parent instanceof Distinct || parent instanceof Reduced) {
            parent = parent.getParentNode();
        }
        if (parent instanceof Slice slice && slice.hasLimit() && slice.getLimit() > 0) {
            final long offset = Math.max(0, slice.getOffset());
            if (offset < first && slice.getLimit() < first - offset) {
                return new JoinWindow((int) (offset + slice.getLimit()), batchSize);
            }
        }
        return new JoinWindow(first, batchSize);
    }

    int grow(final int rows) {
        return (int) Math.min(2L * rows, maximum);
    }
}
