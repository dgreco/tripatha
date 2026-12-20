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
import org.eclipse.rdf4j.model.vocabulary.OWL;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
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
    /** Discount factor for an inference {@link FixedStatementPattern} relative to its paired {@link DoNotExpandSP}. */
    private static final double INFERRED_FSP_FACTOR = 0.9d;
    /** The counters this query has read, by read: filled by {@link #prefetch}, and read first by every estimate. */
    private final Map<CounterRead, Double> counters = new HashMap<>();
    /** Synthetic variable name → statements of its inference {@link FixedStatementPattern} (O47). */
    private final Map<String, Collection<Statement>> inferredBindings = new HashMap<>();
    /** Synthetic variable name → paired {@link DoNotExpandSP} consuming that inference expansion (O47). */
    private final Map<String, DoNotExpandSP> inferredOwners = new HashMap<>();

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
        indexInferredPairs(expr);
        if (!conf.isStatsPrefetch()) {
            return;
        }
        final Set<CounterRead> reads = new LinkedHashSet<>();
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern sp) {
                if (sp instanceof DoNotExpandSP dne) {
                    final List<CounterRead> inferred = inferredCounterReads(dne, contextOf(dne));
                    if (inferred != null) {
                        for (final CounterRead r : inferred) {
                            if (!counters.containsKey(r)) {
                                reads.add(r);
                            }
                        }
                        return;
                    }
                }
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

    /** Records inference {@link FixedStatementPattern} ↔ {@link DoNotExpandSP} pairs across the query (O47). */
    private void indexInferredPairs(final TupleExpr expr) {
        inferredBindings.clear();
        inferredOwners.clear();
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern sp) {
                if (sp instanceof FixedStatementPattern fixed && isInferenceExpansion(fixed)) {
                    final Var subject = fixed.getSubjectVar();
                    if (subject != null && !subject.hasValue()) {
                        inferredBindings.put(subject.getName(), fixed.statements);
                    }
                }
            }
        });
        if (inferredBindings.isEmpty()) {
            return;
        }
        expr.visit(new AbstractSimpleQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(final StatementPattern sp) {
                if (sp instanceof DoNotExpandSP dne) {
                    for (final Var v : new Var[] { dne.getObjectVar(), dne.getPredicateVar(), dne.getSubjectVar() }) {
                        if (v != null && !v.hasValue() && inferredBindings.containsKey(v.getName())) {
                            inferredOwners.putIfAbsent(v.getName(), dne);
                        }
                    }
                }
            }
        });
    }

    private static boolean isInferenceExpansion(final FixedStatementPattern fixed) {
        final Value pred = value(fixed.getPredicateVar());
        return RDFS.SUBCLASSOF.equals(pred) || RDFS.SUBPROPERTYOF.equals(pred) || OWL.SAMEAS.equals(pred);
    }

    private static Resource contextOf(final StatementPattern sp) {
        final Value ctx = value(sp.getContextVar());
        return ctx instanceof Resource r ? r : null;
    }

    /**
     * Exact counter reads for an inference-expanded {@link DoNotExpandSP}, using composite
     * {@code PO}/{@code SP}/{@code SO} counters whenever the other positions are bound constants
     * (ARCH.md 20.3.15, O47).
     */
    private List<CounterRead> inferredCounterReads(final StatementPattern sp, final Resource context) {
        final Collection<Statement> objects = inferredValues(sp.getObjectVar());
        if (objects != null) {
            final Value subj = value(sp.getSubjectVar());
            final Value pred = value(sp.getPredicateVar());
            if (useCompositeCardinalities && subj != null && pred != null) {
                return List.of(new CounterRead(CARDINALITY_OF.SUBJECTPREDICATE, List.of(subj, pred), context));
            }
            final List<CounterRead> out = new java.util.ArrayList<>(objects.size());
            for (final Statement st : objects) {
                final Value o = st.getSubject();
                if (useCompositeCardinalities && pred != null) {
                    out.add(new CounterRead(CARDINALITY_OF.PREDICATEOBJECT, List.of(pred, o), context));
                } else if (useCompositeCardinalities && subj != null) {
                    out.add(new CounterRead(CARDINALITY_OF.SUBJECTOBJECT, List.of(subj, o), context));
                } else {
                    out.add(new CounterRead(CARDINALITY_OF.OBJECT, List.of(o), context));
                }
            }
            return out;
        }
        final Collection<Statement> predicates = inferredValues(sp.getPredicateVar());
        if (predicates != null) {
            final Value subj = value(sp.getSubjectVar());
            final Value obj = value(sp.getObjectVar());
            if (useCompositeCardinalities && subj != null && obj != null) {
                return List.of(new CounterRead(CARDINALITY_OF.SUBJECTOBJECT, List.of(subj, obj), context));
            }
            final List<CounterRead> out = new java.util.ArrayList<>(predicates.size());
            for (final Statement st : predicates) {
                final Value p = st.getSubject();
                if (useCompositeCardinalities && obj != null) {
                    out.add(new CounterRead(CARDINALITY_OF.PREDICATEOBJECT, List.of(p, obj), context));
                } else if (useCompositeCardinalities && subj != null) {
                    out.add(new CounterRead(CARDINALITY_OF.SUBJECTPREDICATE, List.of(subj, p), context));
                } else {
                    out.add(new CounterRead(CARDINALITY_OF.PREDICATE, List.of(p), context));
                }
            }
            return out;
        }
        final Collection<Statement> subjects = inferredValues(sp.getSubjectVar());
        if (subjects != null) {
            final Value pred = value(sp.getPredicateVar());
            final Value obj = value(sp.getObjectVar());
            final List<CounterRead> out = new java.util.ArrayList<>(subjects.size());
            for (final Statement st : subjects) {
                final Value s = st.getSubject();
                if (useCompositeCardinalities && pred != null) {
                    out.add(new CounterRead(CARDINALITY_OF.SUBJECTPREDICATE, List.of(s, pred), context));
                } else if (useCompositeCardinalities && obj != null) {
                    out.add(new CounterRead(CARDINALITY_OF.SUBJECTOBJECT, List.of(s, obj), context));
                } else {
                    out.add(new CounterRead(CARDINALITY_OF.SUBJECT, List.of(s), context));
                }
            }
            return out;
        }
        return null;
    }

    private Collection<Statement> inferredValues(final Var var) {
        return var == null || var.hasValue() ? null : inferredBindings.get(var.getName());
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

    /** Cached whole-predicate count from {@link #prefetch} (zero I/O), or {@code -1} when absent (O55c). */
    public long cachedPredicateCount(final IRI predicate) {
        final Double count = counters.get(new CounterRead(CARDINALITY_OF.PREDICATE, List.of(predicate), null));
        return count != null && count >= 0 ? count.longValue() : -1L;
    }

    /** Cached {@code (predicate, object)} count from {@link #prefetch} (zero I/O), or {@code -1} when absent (O55b). */
    public long cachedPredicateObjectCount(final IRI predicate, final Value object) {
        final Double count = counters.get(new CounterRead(CARDINALITY_OF.PREDICATEOBJECT, List.of(predicate, object), null));
        return count != null && count >= 0 ? count.longValue() : -1L;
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
            } else if (sp instanceof IndexedStatementPattern indexed) {
                result = indexed.estimate(plain);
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
                    if (isInferenceExpansion(fixed)) {
                        statistics.inferredBindings.putIfAbsent(subject.getName(), fixed.statements);
                        final DoNotExpandSP owner = pairedOwner(fixed, subject.getName());
                        if (owner != null) {
                            final Double paired = inferredCardinality(owner, contextOf(owner));
                            if (paired != null) {
                                final double cost = Math.max(fixed.statements.size(), paired * INFERRED_FSP_FACTOR);
                                return estimated(sp, cost, "inferred fixed statements");
                            }
                        }
                    }
                }
                return estimated(sp, fixed.statements.size(), "fixed statements");
            }
            if (sp instanceof DoNotExpandSP) {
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
            final List<CounterRead> reads = statistics.inferredCounterReads(sp, context);
            if (reads != null) {
                double total = 0;
                for (final CounterRead r : reads) {
                    total += estimate(statistics.cardinality(r));
                }
                return total;
            }
            if (fspMap == null) {
                return null;
            }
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

        private DoNotExpandSP pairedOwner(final FixedStatementPattern fixed, final String varName) {
            return statistics.inferredOwners.get(varName);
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
