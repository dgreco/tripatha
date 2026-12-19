package org.tripatha.rdftriplestore.evaluation;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import static com.google.common.base.Preconditions.checkNotNull;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.persist.RdfEvalStatsDAO;
import org.tripatha.api.persist.RdfEvalStatsDAO.CARDINALITY_OF;
import org.tripatha.api.persist.RdfEvalStatsDAO.CounterRead;
import org.tripatha.rdftriplestore.inference.DoNotExpandSP;
import org.tripatha.rdftriplestore.evaluation.index.IndexedStatementPattern;
import org.tripatha.rdftriplestore.utils.FixedStatementPattern;
import org.tripatha.store.trace.StoreTrace;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.algebra.BinaryTupleOperator;
import org.eclipse.rdf4j.query.algebra.Filter;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.Projection;
import org.eclipse.rdf4j.query.algebra.Slice;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.TripleRef;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.UnaryTupleOperator;
import org.eclipse.rdf4j.query.algebra.Var;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractSimpleQueryModelVisitor;

/**
 * Class RdfCloudTripleStoreEvaluationStatistics
 * Date: Apr 12, 2011
 * Time: 1:31:05 PM
 */
public class RdfCloudTripleStoreEvaluationStatistics<C extends RdfCloudTripleStoreConfiguration> extends EvaluationStatistics {

    private final C conf;
    private RdfEvalStatsDAO<C> rdfEvalStatsDAO;
    protected boolean pushEmptyRdfTypeDown = false;
    protected boolean useCompositeCardinalities = true;
    private static final double TRIPLE_REF_CARDINALITY = 1_000_000_000d;
    /** The counters this query has read, by read: filled by {@link #prefetch}, and read first by every estimate. */
    private final Map<CounterRead, Double> counters = new HashMap<>();

    public RdfCloudTripleStoreEvaluationStatistics(final C conf, final RdfEvalStatsDAO<C> rdfEvalStatsDAO) {
        this.conf = checkNotNull(conf);
        this.rdfEvalStatsDAO = checkNotNull(rdfEvalStatsDAO);
        pushEmptyRdfTypeDown = conf.isStatsPushEmptyRdftypeDown();
        useCompositeCardinalities = conf.isUseCompositeCardinality();
    }

    @Override
    public double getCardinality(final TupleExpr expr) {
        if (expr instanceof Filter f) {
            // filters must make sets smaller
            return super.getCardinality(f.getArg()) / 10;
        }
        return super.getCardinality(expr);
    }

    @Override
    protected CardinalityCalculator createCardinalityCalculator() {
        return new RdfCloudTripleStoreCardinalityCalculator(this);
    }

    /**
     * Reads, together, the counter every statement pattern of the query will be estimated by
     * (ARCH.md 20.2.6): one round trip, where the estimates would make one each (a counter
     * read cost 0.4 to 0.65 ms on the Accumulo test cluster, and planning half of a small query's
     * time). Run before the optimizers that estimate. A read it doesn't foresee is made when it
     * is asked for; {@code query.stats.prefetch=false} turns this off.
     */
    public void prefetch(final TupleExpr expr) {
        if (!conf.isStatsPrefetch()) {
            return;
        }
        final Set<CounterRead> reads = new LinkedHashSet<>();
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern sp) {
                final CounterRead read = counterRead(sp);
                if (read != null && !counters.containsKey(read)) {
                    reads.add(read);
                }
            }
        });
        if (reads.size() >= 2) {
            counters.putAll(rdfEvalStatsDAO.getCardinalities(conf, reads));
        }
    }

    /** The counter a pattern's estimate reads, or null when it reads none. */
    CounterRead counterRead(final StatementPattern sp) {
        if (sp instanceof FixedStatementPattern) {
            return null;
        }
        final PatternConstants constants = PatternConstants.from(sp, RdfCloudTripleStoreEvaluationStatistics::value);
        if (constants == null || (pushEmptyRdfTypeDown && constants.unboundType())) {
            return null;
        }
        return constants.counter(useCompositeCardinalities);
    }

    private static Value value(final Var var) {
        return var == null ? null : var.getValue();
    }

    /**
     * A histogram covers all graphs, so only a cached whole-predicate count can rule it out.
     * A missing counter may read as one. In that case retain the normal histogram path.
     */
    boolean predicateFits(final IRI predicate, final long cap) {
        final Double total = counters.get(new CounterRead(CARDINALITY_OF.PREDICATE, List.of(predicate), null));
        return total != null && total > 1 && total <= cap;
    }

    /** A counter's value, -1 when it has none: read once per query. */
    double cardinality(final CounterRead read) {
        final Double known = counters.get(read);
        if (known != null) {
            return known;
        }
        final double value = rdfEvalStatsDAO.getCardinality(conf, read.card(), read.values(), read.context());
        counters.put(read, value);
        return value;
    }

    public RdfEvalStatsDAO<C> getRdfEvalStatsDAO() {
        return rdfEvalStatsDAO;
    }

    public void setRdfEvalStatsDAO(final RdfEvalStatsDAO<C> rdfEvalStatsDAO) {
        this.rdfEvalStatsDAO = rdfEvalStatsDAO;
    }

    public class RdfCloudTripleStoreCardinalityCalculator extends CardinalityCalculator {
        private final RdfCloudTripleStoreEvaluationStatistics<C> statistics;
        protected Map<Var, Collection<Statement>> fspMap;

        public RdfCloudTripleStoreCardinalityCalculator(final RdfCloudTripleStoreEvaluationStatistics<C> statistics) {
            this.statistics = statistics;
        }


        private double estimated(final StatementPattern sp, final double plain, final String source) {
            final double result;
            if (sp instanceof ValueRangePattern ranged) {
                result = ranged.estimate(plain);
            } else if (sp instanceof IndexedStatementPattern) {
                result = Math.max(1, plain * IndexedStatementPattern.SELECTIVITY);
            } else if (TripleTermRangeSource.prefixFor(sp) != null) {
                // Narrowed to one constant subject (and optionally predicate) inside the triple term;
                // never shrink below 10 so tiny predicates (e.g. 2 rows) still drive over small stores.
                result = Math.min(plain, Math.max(10, Math.cbrt(plain)));
            } else {
                result = plain;
            }
            if (StoreTrace.isActive()) {
                PlannerTrace.estimate(sp, plain, result, source);
            }
            return result;
        }

        /**
         * Without a store to count them, a triple term reference is taken to be large, so join
         * ordering starts from a pattern. {@link TripleTermOptimizer} then places it.
         */
        @Override
        protected double getCardinality(final TripleRef tripleRef) {
            return TRIPLE_REF_CARDINALITY;
        }

        @Override
        protected double getCardinality(final StatementPattern sp) {
            final PatternConstants constants = PatternConstants.from(sp, this::getConstantValue);
            if (constants == null) {
                return estimated(sp, 0, "invalid constants");
            }
            if (statistics.pushEmptyRdfTypeDown && constants.unboundType()) {
                return estimated(sp, Double.MAX_VALUE, "defer unbound type");
            }
            if (sp instanceof FixedStatementPattern fixed) {
                final Var subject = fixed.getSubjectVar();
                if (subject != null && !subject.hasValue()) {
                    if (fspMap == null) {
                        fspMap = new HashMap<>();
                    }
                    fspMap.put(subject, fixed.statements);
                }
                return estimated(sp, fixed.statements.size(), "fixed statements");
            }
            if (fspMap != null && sp instanceof DoNotExpandSP) {
                final Double inferred = inferredCardinality(sp, constants.context());
                if (inferred != null) {
                    return estimated(sp, inferred, "sum of inference counters");
                }
            }
            final CounterRead read = constants.counter(statistics.useCompositeCardinalities);
            if (read == null) {
                return estimated(sp, Double.MAX_VALUE - 1, "no applicable counter");
            }
            final double count = statistics.cardinality(read);
            return estimated(sp, Math.min(Double.MAX_VALUE - 1, estimate(count)),
                    count >= 0 ? read.card().name() : "missing counter, assume one");
        }

        /** Inference can bind a variable to the subjects of a preceding fixed pattern. */
        private Double inferredCardinality(final StatementPattern sp, final Resource context) {
            final var objects = fixedValues(sp.getObjectVar());
            if (objects != null) {
                return sum(objects, CARDINALITY_OF.OBJECT, context);
            }
            final var predicates = fixedValues(sp.getPredicateVar());
            if (predicates != null) {
                return sum(predicates, CARDINALITY_OF.PREDICATE, context);
            }
            final var subjects = fixedValues(sp.getSubjectVar());
            return subjects == null ? null : sum(subjects, CARDINALITY_OF.SUBJECT, context);
        }

        private Collection<Statement> fixedValues(final Var var) {
            return var == null || var.hasValue() ? null : fspMap.get(var);
        }

        private double sum(final Collection<Statement> statements, final CARDINALITY_OF card, final Resource context) {
            double total = 0;
            for (final Statement statement : statements) {
                total += estimate(statistics.cardinality(new CounterRead(card, List.of(statement.getSubject()), context)));
            }
            return total;
        }

        private static double estimate(final double count) {
            // A missing counter can be an omitted one, including in an inference sum.
            return count >= 0 ? count : 1;
        }

        @Override
        protected void meetUnaryTupleOperator(final UnaryTupleOperator node) {
            if (node instanceof Projection) {
                cardinality += -1.0;
            }
            super.meetUnaryTupleOperator(node);
        }

        @Override
        protected void meetBinaryTupleOperator(final BinaryTupleOperator node) {
            node.getLeftArg().visit(this);
            final double leftArgCost = cardinality;
            node.getRightArg().visit(this);
            cardinality += leftArgCost;
        }

        // TODO Is this sufficient for add capability of slice node?
        @Override
        public void meet(final Slice node) {
            cardinality = node.getLimit();
        }


        @Override
        public void meet(final Join node) {
            node.getLeftArg().visit(this);
            final double leftArgCost = cardinality;
            node.getRightArg().visit(this);
            cardinality = Math.max(leftArgCost, cardinality);
        }

        protected Value getConstantValue(final Var var) {
            return value(var);
        }
    }

}
