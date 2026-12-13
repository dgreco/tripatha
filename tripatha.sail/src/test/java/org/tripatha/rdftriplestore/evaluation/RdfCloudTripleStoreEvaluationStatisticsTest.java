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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.query.algebra.Join;
import org.eclipse.rdf4j.query.algebra.StatementPattern;
import org.eclipse.rdf4j.query.algebra.Var;
import org.junit.jupiter.api.Test;
import org.tripatha.api.persist.RdfDAOException;
import org.tripatha.api.persist.RdfEvalStatsDAO;
import org.tripatha.api.persist.RdfEvalStatsDAO.CARDINALITY_OF;
import org.tripatha.api.persist.RdfEvalStatsDAO.CounterRead;
import org.tripatha.rdftriplestore.inference.DoNotExpandSP;
import org.tripatha.rdftriplestore.utils.FixedStatementPattern;
import org.tripatha.store.StoreRdfConfiguration;

/**
 * Cardinality estimates read a missing counter as 1. A store may leave counters of 1 out (the
 * loader does, for subjects), so a missing counter and a counter of 1 must give one estimate.
 */
public class RdfCloudTripleStoreEvaluationStatisticsTest {
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI KNOWS = VF.createIRI("urn:knows");
    private static final IRI FRIEND_OF = VF.createIRI("urn:friendOf");
    private static final IRI COLLEAGUE_OF = VF.createIRI("urn:colleagueOf");

    @Test
    void prefetchAndIndividualEstimatesAgreeOnImpossibleBindingsAndUnboundType() {
        final var stats = statistics(Map.of(RDF.TYPE, 7.0));
        final Value invalid = VF.createLiteral("literal");
        for (final StatementPattern impossible : List.of(
                new StatementPattern(Var.of("s", invalid), Var.of("p", KNOWS), Var.of("o")),
                new StatementPattern(Var.of("s"), Var.of("p", invalid), Var.of("o")),
                new StatementPattern(Var.of("s"), Var.of("p", KNOWS), Var.of("o"), Var.of("g", invalid)))) {
            assertNull(stats.counterRead(impossible));
            assertEquals(0, stats.getCardinality(impossible));
        }
        final var type = new StatementPattern(Var.of("s"), Var.of("p", RDF.TYPE), Var.of("o"));
        stats.pushEmptyRdfTypeDown = true;
        assertNull(stats.counterRead(type));
        assertEquals(Double.MAX_VALUE, stats.getCardinality(type));
        stats.pushEmptyRdfTypeDown = false;
        final var counted = new StatementPattern(Var.of("s"), Var.of("p", RDF.TYPE), Var.of("o"));
        assertEquals(CARDINALITY_OF.PREDICATE, stats.counterRead(counted).card());
        assertEquals(7, stats.getCardinality(counted));
    }

    @Test
    void compositeCountersKeepTheirPriorityAndGraph() {
        final IRI graph = VF.createIRI("urn:g");
        final var all = new PatternConstants(FRIEND_OF, KNOWS, COLLEAGUE_OF, graph);
        assertEquals(new CounterRead(CARDINALITY_OF.SUBJECTPREDICATE, List.of(FRIEND_OF, KNOWS), graph), all.counter(true));
        assertEquals(new CounterRead(CARDINALITY_OF.SUBJECT, List.of(FRIEND_OF), graph), all.counter(false));
        assertEquals(CARDINALITY_OF.SUBJECTOBJECT, new PatternConstants(FRIEND_OF, null, KNOWS, graph).counter(true).card());
        assertEquals(CARDINALITY_OF.PREDICATEOBJECT, new PatternConstants(null, KNOWS, FRIEND_OF, graph).counter(true).card());
        assertEquals(CARDINALITY_OF.OBJECT, new PatternConstants(null, null, FRIEND_OF, graph).counter(true).card());
        assertNull(new PatternConstants(null, null, null, graph).counter(true));
    }

    @Test
    public void onlyAKnownWholePredicateCanRuleOutTheHistogram() {
        final var stats = statistics(Map.of(FRIEND_OF, 5.0, KNOWS, 1.0));
        assertFalse(stats.predicateFits(FRIEND_OF, 5), "no reading ahead for this check");
        stats.getCardinality(new StatementPattern(new Var("s"), constant("p", FRIEND_OF), new Var("o"),
                constant("g", VF.createIRI("urn:g"))));
        assertFalse(stats.predicateFits(FRIEND_OF, 5), "a graph count is too small");
        stats.getCardinality(new StatementPattern(new Var("s"), constant("p", FRIEND_OF), new Var("o")));
        assertFalse(stats.predicateFits(FRIEND_OF, 4));
        assertTrue(stats.predicateFits(FRIEND_OF, 5));
        stats.getCardinality(new StatementPattern(new Var("s"), constant("p", KNOWS), new Var("o")));
        assertFalse(stats.predicateFits(KNOWS, 5), "one may stand for a missing counter");
    }

    @Test
    public void aMissingCounterCountsAsOneForASinglePattern() {
        final StatementPattern counted = new StatementPattern(new Var("s"), constant("c-p", FRIEND_OF), new Var("o"));
        final StatementPattern missing = new StatementPattern(new Var("s"), constant("c-p", COLLEAGUE_OF), new Var("o"));
        final RdfCloudTripleStoreEvaluationStatistics<StoreRdfConfiguration> stats = statistics(Map.of(FRIEND_OF, 5.0));
        assertEquals(5.0, stats.getCardinality(counted));
        assertEquals(1.0, stats.getCardinality(missing));
    }

    /**
     * The inference rewrite of a sub-property: the fixed pattern lists the sub-properties, and the
     * pattern after it adds up their counters. A sub-property without a counter adds 1, not -1.
     */
    @Test
    public void aMissingCounterCountsAsOneInASubPropertySum() {
        final FixedStatementPattern subProperties = new FixedStatementPattern(new Var("p"),
                constant("c-sub", RDFS.SUBPROPERTYOF), constant("c-knows", KNOWS));
        subProperties.statements.add(VF.createStatement(FRIEND_OF, RDFS.SUBPROPERTYOF, KNOWS));
        subProperties.statements.add(VF.createStatement(COLLEAGUE_OF, RDFS.SUBPROPERTYOF, KNOWS));
        final DoNotExpandSP uses = new DoNotExpandSP(new Var("s"), new Var("p"), new Var("o"));

        final var stats = statistics(Map.of(FRIEND_OF, 5.0));
        final var trace = ReadTrace.capture(() -> stats.getCardinality(new Join(subProperties, uses)));

        assertEquals(2.0, subProperties.getCardinality());
        assertEquals(5.0 + 1.0, uses.getCardinality());
        assertTrue(trace.notes().stream().anyMatch(n -> n.kind().equals("estimate")
                && n.text().contains("= 6 (sum of inference counters)")), trace.notes()::toString);
    }

    private static Var constant(final String name, final Value value) {
        return new Var(name, value);
    }

    /** Statistics over predicate counters; any other counter is missing. */
    private static RdfCloudTripleStoreEvaluationStatistics<StoreRdfConfiguration> statistics(final Map<IRI, Double> predicates) {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        return new RdfCloudTripleStoreEvaluationStatistics<>(conf, new RdfEvalStatsDAO<>() {
            @Override
            public void init() {
            }

            @Override
            public boolean isInitialized() {
                return true;
            }

            @Override
            public void destroy() {
            }

            @Override
            public double getCardinality(final StoreRdfConfiguration c, final CARDINALITY_OF card, final List<Value> val)
                    throws RdfDAOException {
                return getCardinality(c, card, val, null);
            }

            @Override
            public double getCardinality(final StoreRdfConfiguration c, final CARDINALITY_OF card, final List<Value> val,
                    final Resource context) throws RdfDAOException {
                if (card == CARDINALITY_OF.PREDICATE && val.size() == 1) {
                    return predicates.getOrDefault(val.get(0), -1.0);
                }
                return -1;
            }

            @Override
            public void setConf(final StoreRdfConfiguration c) {
            }

            @Override
            public StoreRdfConfiguration getConf() {
                return conf;
            }
        });
    }
}
