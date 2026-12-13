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

import java.util.Optional;

import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.QueryModelNode;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TupleExpr;

/**
 * Expected lookup keys for a star that survived merge selection. Approximate the fraction of
 * driver subjects passing the first required lookup by its frequency in a required class.
 * This assumes independence within the class. It affects batching only, never which rows match.
 */
record StarPrefetchCost(double together, double staged) {
    static Optional<StarPrefetchCost> estimate(final EntityChain chain) {
        if (chain.links().size() < 2 || !(chain.links().getFirst() instanceof Join)
                || !(chain.links().get(1) instanceof Join)) {
            return Optional.empty();
        }
        final TupleExpr driver = chain.driver();
        final StatementPattern start = switch (driver) {
            case StatementPattern sp -> sp;
            case SubjectMergeJoin merge when merge.getPatterns().size() == 1 -> merge.getPatterns().getFirst();
            default -> null;
        };
        final StatementPattern check = chain.patterns().getFirst();
        final StatementPattern type = chain.patterns().get(1);
        if (!knownStar(start) || !knownStar(check) || !knownStar(type)
                || !RDF.TYPE.equals(type.getPredicateVar().getValue())
                || !start.getSubjectVar().getName().equals(check.getSubjectVar().getName())
                || !start.getSubjectVar().getName().equals(type.getSubjectVar().getName())) {
            return Optional.empty();
        }
        // A LIMIT may stop the driver after a handful of rows. Its full count isn't a cost estimate then.
        for (QueryModelNode parent = chain.links().getLast().getParentNode(); parent != null; parent = parent.getParentNode()) {
            if (parent instanceof Slice slice && slice.hasLimit()) {
                return Optional.empty();
            }
        }
        final double rows = start.getCardinality();
        final double fraction = Math.min(1, check.getCardinality() / type.getCardinality());
        final int links = chain.links().size();
        return Optional.of(new StarPrefetchCost(rows * links, rows + Math.ceil(rows * fraction) * (links - 1)));
    }

    /** Use only existing estimates. A missing counter can be reported as one. */
    private static boolean knownStar(final StatementPattern sp) {
        return sp != null && SubjectMergeOptimizer.isStarPattern(sp) && sp.isCardinalitySet()
                && sp.getCardinality() > 1 && sp.getCardinality() < Double.MAX_VALUE;
    }

    /** Charge a full lookup batch for starting another pipeline, retaining prefetch on a tie. */
    boolean stageFirst(final int batchSize) {
        return together - staged > batchSize;
    }
}
