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
package org.tripatha.spark.sql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaTripleTerm;
import org.tripatha.api.domain.RyaType;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.KeyRange;

/**
 * Spark 4.2 DataSource V2 ({@code format("tripatha")}) tests covering schema, predicate pushdown,
 * projection pruning, split-aligned range slicing, SQL joins/aggregations, and cell-level
 * visibility enforcement (O12).
 */
class TripathaDataSourceV2Test {

    @Test
    void slicesRangesAlongSplitBoundaries() {
        final List<byte[]> splits = List.of(
                "b".getBytes(StandardCharsets.UTF_8),
                "d".getBytes(StandardCharsets.UTF_8),
                "f".getBytes(StandardCharsets.UTF_8));

        final List<TripathaScan.Slice> full = TripathaScan.sliceRange(KeyRange.all(), splits);
        assertEquals(4, full.size());
        assertNull(full.get(0).start());
        assertArrayEquals("b".getBytes(StandardCharsets.UTF_8), full.get(0).end());
        assertEquals(false, full.get(0).endInclusive());
        assertArrayEquals("b".getBytes(StandardCharsets.UTF_8), full.get(1).start());
        assertEquals(true, full.get(1).startInclusive());
        assertArrayEquals("d".getBytes(StandardCharsets.UTF_8), full.get(1).end());
        assertArrayEquals("f".getBytes(StandardCharsets.UTF_8), full.get(3).start());
        assertNull(full.get(3).end());

        // Narrow range [c, e] intersects only split "d" -> 2 slices: [c, d) and [d, e]
        final List<TripathaScan.Slice> narrow = TripathaScan.sliceRange(
                KeyRange.closed("c".getBytes(StandardCharsets.UTF_8), "e".getBytes(StandardCharsets.UTF_8)), splits);
        assertEquals(2, narrow.size());
        assertArrayEquals("c".getBytes(StandardCharsets.UTF_8), narrow.get(0).start());
        assertArrayEquals("d".getBytes(StandardCharsets.UTF_8), narrow.get(0).end());
        assertArrayEquals("d".getBytes(StandardCharsets.UTF_8), narrow.get(1).start());
        assertArrayEquals("e".getBytes(StandardCharsets.UTF_8), narrow.get(1).end());
    }

    @Test
    void readsFiltersJoinsAndEnforcesVisibilityInSparkSql(@TempDir final Path dir) throws Exception {
        final Path dbDir = dir.resolve("rocks");
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix("sp_");
        conf.setMaintainStats(true);
        try (RocksStore store = RocksStore.open(dbDir)) {
            final RyaStoreDAO dao = new RyaStoreDAO(store, conf);
            dao.init();
            try {
                dao.add(List.of(
                        stmt("urn:e:1", RDF.TYPE.stringValue(), new RyaIRI("urn:t:Person"), null, "PUBLIC"),
                        stmt("urn:e:1", "urn:p:name", new RyaType("Alice"), null, "PUBLIC"),
                        stmt("urn:e:1", "urn:p:dept", new RyaIRI("urn:d:eng"), "urn:g:hr", "PUBLIC"),
                        stmt("urn:e:1", "urn:p:salary", new RyaType(XMLSchema.INTEGER, "120000"), "urn:g:hr", "TENANT_A"),
                        stmt("urn:e:2", RDF.TYPE.stringValue(), new RyaIRI("urn:t:Person"), null, "PUBLIC"),
                        stmt("urn:e:2", "urn:p:name", new RyaType("Bob"), null, "PUBLIC"),
                        stmt("urn:e:2", "urn:p:dept", new RyaIRI("urn:d:eng"), "urn:g:hr", "PUBLIC"),
                        stmt("urn:e:2", "urn:p:salary", new RyaType(XMLSchema.INTEGER, "115000"), "urn:g:hr", "TENANT_B"),
                        stmt("urn:e:3", "urn:p:greeting", new RyaType(RDF.LANGSTRING, "Ciao", "it"), null, "PUBLIC")
                ).iterator());
            } finally {
                dao.destroy();
            }
        }

        final SparkSession spark = SparkSession.builder()
                .master("local[2]")
                .appName("tripatha-ds-v2-test")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();
        try {
            // 1. Visibility isolation: PUBLIC sees 7 triples, PUBLIC+TENANT_A sees 8, PUBLIC+TENANT_B sees 8
            final Dataset<Row> pubDf = spark.read().format("tripatha")
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "sp_")
                    .option("auths", "PUBLIC")
                    .option("rocksdb.path", dbDir.toString())
                    .load();
            assertEquals(7L, pubDf.count());

            final Dataset<Row> tenantADf = spark.read().format("tripatha")
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "sp_")
                    .option("auths", "PUBLIC,TENANT_A")
                    .option("rocksdb.path", dbDir.toString())
                    .load();
            assertEquals(8L, tenantADf.count());
            final List<Row> aSalaries = tenantADf.filter("predicate = 'urn:p:salary'")
                    .select("subject", "object", "visibility").collectAsList();
            assertEquals(1, aSalaries.size());
            assertEquals("urn:e:1", aSalaries.get(0).getString(0));
            assertEquals("120000", aSalaries.get(0).getString(1));
            assertEquals("TENANT_A", aSalaries.get(0).getString(2));

            // 2. Predicate + graph pushdown + Spark SQL self-join + aggregation
            tenantADf.createOrReplaceTempView("triples");
            final List<Row> joined = spark.sql("""
                    SELECT n.object AS name, CAST(s.object AS LONG) AS salary
                    FROM triples n
                    JOIN triples s ON n.subject = s.subject
                    WHERE n.predicate = 'urn:p:name'
                      AND s.predicate = 'urn:p:salary'
                      AND s.graph = 'urn:g:hr'
                    """).collectAsList();
            assertEquals(1, joined.size());
            assertEquals("Alice", joined.get(0).getString(0));
            assertEquals(120000L, joined.get(0).getLong(1));

            // 3. Language tag + projection pruning
            final List<Row> langs = pubDf.filter("subject = 'urn:e:3' AND predicate = 'urn:p:greeting'")
                    .select("object", "language").collectAsList();
            assertEquals(1, langs.size());
            assertEquals("Ciao", langs.get(0).getString(0));
            assertEquals("it", langs.get(0).getString(1));

            // 4. Verify predicate pushdown actually appears in Spark physical plan
            final String plan = pubDf.filter("predicate = 'urn:p:name'").queryExecution().executedPlan().toString();
            assertTrue(plan.contains("p=urn:p:name"), "Expected predicate pushdown in plan: " + plan);
        } finally {
            spark.stop();
        }
    }

    @Test
    void writesReadsDeletesAndRoundTripsRdf12InSparkSql(@TempDir final Path dir) throws Exception {
        final Path dbDir = dir.resolve("rocks-rw");
        final SparkSession spark = SparkSession.builder()
                .master("local[2]")
                .appName("tripatha-ds-v2-write-test")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();
        try {
            // 1. Write full 7-column quads including IRI, typed literal, langString, RDF 1.2 triple term,
            //    named graph, and per-row visibility labels across 2 parallel Spark partitions.
            final RyaTripleTerm claim = new RyaTripleTerm(
                    new RyaIRI("urn:e:alice"), new RyaIRI("urn:p:role"), new RyaType("Principal"));
            final List<Row> quads = List.of(
                    RowFactory.create("urn:e:alice", RDF.TYPE.stringValue(), "urn:t:Person",
                            XMLSchema.ANYURI.stringValue(), null, "urn:g:org", "PUBLIC"),
                    RowFactory.create("urn:e:alice", "urn:p:score", "98",
                            XMLSchema.INTEGER.stringValue(), null, "urn:g:org", "TENANT_A"),
                    RowFactory.create("urn:e:alice", "urn:p:bio", "Ciao",
                            RDF.LANGSTRING.stringValue(), "it", null, "PUBLIC"),
                    RowFactory.create("urn:reifier:1", RDF.REIFIES.stringValue(), claim.getData(),
                            RyaSchema.TRIPLE_TERM.stringValue(), null, "urn:g:prov", "PUBLIC"));
            spark.createDataFrame(quads, TripathaDataSource.SCHEMA).repartition(2)
                    .write().format("tripatha").mode(SaveMode.Append)
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "rw_")
                    .option("rocksdb.path", dbDir.toString())
                    .option("batchSize", "2")
                    .save();

            // 2. Write minimal 3-column (subject, predicate, object) DataFrame using defaultGraph & defaultVisibility.
            final StructType minimalSchema = new StructType(new StructField[] {
                    new StructField("subject", DataTypes.StringType, false, Metadata.empty()),
                    new StructField("predicate", DataTypes.StringType, false, Metadata.empty()),
                    new StructField("object", DataTypes.StringType, false, Metadata.empty())
            });
            final List<Row> derived = List.of(
                    RowFactory.create("urn:e:alice", "urn:p:rank", "top-1"));
            spark.createDataFrame(derived, minimalSchema)
                    .write().format("tripatha").mode(SaveMode.Append)
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "rw_")
                    .option("rocksdb.path", dbDir.toString())
                    .option("defaultGraph", "urn:g:analytics")
                    .option("defaultVisibility", "TENANT_A")
                    .save();

            // 3. Read back under PUBLIC (3 rows) and PUBLIC,TENANT_A (5 rows)
            final Dataset<Row> pubDf = spark.read().format("tripatha")
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "rw_")
                    .option("auths", "PUBLIC")
                    .option("rocksdb.path", dbDir.toString())
                    .load();
            assertEquals(3L, pubDf.count());

            final Dataset<Row> fullDf = spark.read().format("tripatha")
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "rw_")
                    .option("auths", "PUBLIC,TENANT_A")
                    .option("rocksdb.path", dbDir.toString())
                    .load();
            assertEquals(5L, fullDf.count());

            // Verify RDF 1.2 triple term & defaultGraph/defaultVisibility round-tripped intact
            final List<Row> reified = fullDf.filter("predicate = '" + RDF.REIFIES.stringValue() + "'")
                    .select("object", "datatype", "graph").collectAsList();
            assertEquals(1, reified.size());
            assertEquals(claim.getData(), reified.get(0).getString(0));
            assertEquals(RyaSchema.TRIPLE_TERM.stringValue(), reified.get(0).getString(1));
            assertEquals("urn:g:prov", reified.get(0).getString(2));

            final List<Row> rankRows = fullDf.filter("predicate = 'urn:p:rank'")
                    .select("object", "datatype", "graph", "visibility").collectAsList();
            assertEquals(1, rankRows.size());
            assertEquals("top-1", rankRows.get(0).getString(0));
            assertEquals(XMLSchema.STRING.stringValue(), rankRows.get(0).getString(1));
            assertEquals("urn:g:analytics", rankRows.get(0).getString(2));
            assertEquals("TENANT_A", rankRows.get(0).getString(3));

            // 4. Delete derived rows via writeMode=delete and confirm removal
            fullDf.filter("graph = 'urn:g:analytics'")
                    .write().format("tripatha").mode(SaveMode.Append)
                    .option("backend", "rocksdb")
                    .option("tablePrefix", "rw_")
                    .option("rocksdb.path", dbDir.toString())
                    .option("writeMode", "delete")
                    .option("auths", "PUBLIC,TENANT_A")
                    .save();
            assertEquals(4L, fullDf.count());
        } finally {
            spark.stop();
        }
    }

    private static RyaStatement stmt(final String s, final String p, final RyaType o,
            final String g, final String vis) {
        final RyaStatement st = new RyaStatement(
                new RyaIRI(s), new RyaIRI(p), o, g == null ? null : new RyaIRI(g));
        if (vis != null) {
            st.setColumnVisibility(vis.getBytes(StandardCharsets.UTF_8));
        }
        return st;
    }
}
