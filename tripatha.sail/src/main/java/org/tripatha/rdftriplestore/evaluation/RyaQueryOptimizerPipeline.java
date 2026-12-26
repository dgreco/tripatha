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

import java.util.List;

import java.util.ArrayList;


import org.slf4j.LoggerFactory;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.index.IndexCatalog;
import org.tripatha.store.index.TextCounts;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource;
import org.tripatha.rdftriplestore.evaluation.index.IndexSearchOptimizer;
import org.tripatha.rdftriplestore.evaluation.index.TextQueryValidator;
import org.tripatha.rdftriplestore.inference.InferenceOptimizer;
import org.tripatha.rdftriplestore.stats.ApproxCountOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.EvaluationStrategy;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.QueryOptimizerPipeline;
import org.eclipse.rdf4j.query.algebra.evaluation.TripleSource;
import org.eclipse.rdf4j.query.algebra.evaluation.impl.EvaluationStatistics;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.ConstantOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.FilterOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.QueryJoinOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.RegexAsStringFunctionOptimizer;
import org.eclipse.rdf4j.query.algebra.evaluation.optimizer.StandardQueryOptimizerPipeline;

/**
 * RDF4J's standard optimizer pipeline (as of 6.1), with Tripatha's graph-size, inference, index
 * and value-range rewrites inserted after the tree is normalized and before join ordering. Join ordering
 * therefore runs once, on the final tree, using Tripatha's cardinality statistics.
 */
public class RyaQueryOptimizerPipeline implements QueryOptimizerPipeline {
    private final EvaluationStrategy strategy;
    private final TripleSource tripleSource;
    private final EvaluationStatistics statistics;
    private final InferenceOptimizer inference;
    private final IndexSearchOptimizer indexSearch;
    private final ApproxCountOptimizer graphSizes;
    private final RdfCloudTripleStoreConfiguration conf;
    private final ValueRangeOptimizer valueRanges;
    private final ValueRangeOptimizer.Store valueRangeStore;

    /** Without secondary indexes. */
    public RyaQueryOptimizerPipeline(final EvaluationStrategy strategy, final TripleSource tripleSource,
            final EvaluationStatistics statistics, final InferenceOptimizer inference) {
        this(strategy, tripleSource, statistics, inference, IndexCatalog.NONE, null);
    }

    /**
     * @param indexes the secondary indexes queries may use
     * @param conf the query's configuration (whether to use the indexes, merge joins); null for neither
     */
    public RyaQueryOptimizerPipeline(final EvaluationStrategy strategy, final TripleSource tripleSource,
            final EvaluationStatistics statistics, final InferenceOptimizer inference, final IndexCatalog indexes,
            final RdfCloudTripleStoreConfiguration conf) {
        this(strategy, tripleSource, statistics, inference, indexes, conf, null);
    }

    /**
     * @param graphSizes answers the {@code stats:} patterns (graph, class and predicate sizes) from the statistics; null
     *        leaves them as ordinary patterns
     */
    public RyaQueryOptimizerPipeline(final EvaluationStrategy strategy, final TripleSource tripleSource,
            final EvaluationStatistics statistics, final InferenceOptimizer inference, final IndexCatalog indexes,
            final RdfCloudTripleStoreConfiguration conf, final ApproxCountOptimizer graphSizes) {
        this(strategy, tripleSource, statistics, inference, indexes, conf, graphSizes, null);
    }

    /**
     * @param valueRangeStore the store's datatype markers and range counts, under the query's
     *        labels; null narrows no comparison to value ranges
     */
    public RyaQueryOptimizerPipeline(final EvaluationStrategy strategy, final TripleSource tripleSource,
            final EvaluationStatistics statistics, final InferenceOptimizer inference, final IndexCatalog indexes,
            final RdfCloudTripleStoreConfiguration conf, final ApproxCountOptimizer graphSizes,
            final ValueRangeOptimizer.Store valueRangeStore) {
        this.valueRanges = valueRangeStore == null || conf == null ? null
                : new ValueRangeOptimizer(conf, valueRangeStore, statistics);
        this.valueRangeStore = valueRangeStore;
        this.strategy = strategy;
        this.tripleSource = tripleSource;
        this.statistics = statistics;
        this.inference = inference;
        this.indexSearch = indexes == IndexCatalog.NONE || conf == null ? null
                : new IndexSearchOptimizer(indexes, conf, textCounter(indexes, conf, tripleSource));
        this.graphSizes = graphSizes;
        this.conf = conf;
    }

    private static IndexSearchOptimizer.TextCounter textCounter(final IndexCatalog indexes,
            final RdfCloudTripleStoreConfiguration conf, final TripleSource tripleSource) {
        final String countsTable = indexes.textCounts();
        if (countsTable == null || !conf.isTextCounts()
                || !(tripleSource instanceof StoreTripleSource<?> source)
                || !(source.getRyaDAO() instanceof RyaStoreDAO dao)
                || !(conf instanceof StoreRdfConfiguration storeConf)) {
            return null;
        }
        final Auths auths = storeConf.getStoreAuths();
        return (word, predicate) -> {
            try (StoreTrace.Reason why = StoreTrace.reason(
                    () -> "text index: posting count for \"" + word + "\" for join ordering")) {
                return TextCounts.count(dao.getStore(), countsTable, word, predicate, auths);
            } catch (final RuntimeException e) {
                // A planning hint must not fail the query: an account that may not read the counts
                // (an Accumulo grant per table) plans as without them.
                LoggerFactory.getLogger(RyaQueryOptimizerPipeline.class)
                        .debug("Could not read text counts for \"{}\" during planning", word, e);
                return -1L;
            }
        };
    }

    @Override
    public Iterable<QueryOptimizer> getOptimizers() {
        // The store intersects the entity index's shards (ARCH.md 20.4.4, O23).
        final boolean storeIntersects = tripleSource instanceof org.tripatha.rdftriplestore.RdfCloudTripleStoreConnection.StoreTripleSource<?> store
                && store.entityIntersectsInServers();
        final boolean untracked = !strategy.isTrackResultSize() && !strategy.isTrackTime();
        final List<QueryOptimizer> optimizers = new ArrayList<>(List.of(
                StandardQueryOptimizerPipeline.BINDING_ASSIGNER,
                StandardQueryOptimizerPipeline.BINDING_SET_ASSIGNMENT_INLINER,
                // Rejects malformed constant text queries whether or not an index will be used.
                new TextQueryValidator(),
                new ConstantOptimizer(strategy),
                new RegexAsStringFunctionOptimizer(tripleSource.getValueFactory()),
                StandardQueryOptimizerPipeline.COMPARE_OPTIMIZER,
                StandardQueryOptimizerPipeline.CONJUNCTIVE_CONSTRAINT_SPLITTER,
                StandardQueryOptimizerPipeline.DISJUNCTIVE_CONSTRAINT_OPTIMIZER,
                new IriEqualityOptimizer(valueRangeStore),
                StandardQueryOptimizerPipeline.SAME_TERM_FILTER_OPTIMIZER,
                StandardQueryOptimizerPipeline.UNION_SCOPE_CHANGE_OPTIMIZER,
                StandardQueryOptimizerPipeline.QUERY_MODEL_NORMALIZER,
                StandardQueryOptimizerPipeline.PROJECTION_REMOVAL_OPTIMIZER,
                // Before inference and join ordering, which then see exact lookups.
                TripleTermOptimizer.fold(tripleSource.getValueFactory())));
        if (graphSizes != null) {
            // Before inference, which leaves the fixed patterns it produces alone.
            optimizers.add(graphSizes);
        }
        optimizers.add(inference);
        if (indexSearch != null) {
            // After inference, so inferred sub-properties are searched too; before join ordering,
            // which then sees the much smaller indexed patterns.
            optimizers.add(indexSearch);
        }
        // The counters the estimates below need, in one round trip (O27, ARCH.md 20.2.6), now that the patterns are final.
        if (statistics instanceof RdfCloudTripleStoreEvaluationStatistics<?> counted) {
            optimizers.add((expr, dataset, bindings) -> counted.prefetch(expr));
        }
        if (valueRanges != null) {
            // After the index search, which has its own way of narrowing a filtered pattern;
            // before join ordering, which then sees the narrowed estimate.
            optimizers.add(valueRanges);
        }
        optimizers.addAll(List.of(
                new SelectiveFilterOrderOptimizer(),
                new QueryJoinOptimizer(statistics, strategy.isTrackResultSize(), tripleSource),
                new JoinSeedOptimizer(statistics),
                new ExistsJoinOptimizer(statistics, strategy.isTrackResultSize(), tripleSource),
                TripleTermOptimizer.order(),
                StandardQueryOptimizerPipeline.ITERATIVE_EVALUATION_OPTIMIZER,
                new LeftDeepJoinOptimizer(),
                new FilterOptimizer(statistics, false, true),
                StandardQueryOptimizerPipeline.FILTER_IN_VALUES_OPTIMIZER,
                new FilterOptimizer(statistics),
                StandardQueryOptimizerPipeline.ORDER_LIMIT_OPTIMIZER,
                // Gives every join of a chain a statement pattern on its right, which is what the
                // batched join and the entity prefetch work on.
                new LeftDeepJoinOptimizer(),
                // Splits multi-star bridge queries (e.g. C2) into parallel bushy hash joins (O58).
                new BushyHashJoinOptimizer(statistics),
                // Last: a star's merge becomes the driver of the left-deep chain.
                new SubjectMergeOptimizer(statistics, conf, untracked, storeIntersects)));
        if (storeIntersects) {
            // The counts of a whole star, or of one pattern, done by the store too.
            optimizers.add(new SubjectMergeCountOptimizer(conf, untracked));
        }
        // Lookups whose object nothing else uses ask for counts (ARCH.md 20.2.7, O26): on the final joins.
        optimizers.add(new CountedPatternOptimizer(conf));
        return optimizers;
    }
}
