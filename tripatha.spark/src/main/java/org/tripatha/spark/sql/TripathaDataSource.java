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

import java.util.Map;

import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.sources.DataSourceRegister;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Spark DataSource V2 read/write provider for Tripatha RDF stores (ARCH.md §20.8, O12).
 *
 * <p>Reads directly from HBase, Accumulo, or RocksDB {@code spo}/{@code po}/{@code osp} tables
 * with region/tablet split-aligned partitions, predicate pushdown ({@code subject},
 * {@code predicate}, {@code object}+{@code datatype}, {@code graph}), column projection pruning,
 * and native cell-level visibility {@code auths} enforcement, and writes (or deletes) RDF 1.1/1.2
 * quads + visibility labels directly back via {@code df.write().format("tripatha").mode("append").save()}:
 *
 * <pre>{@code
 * Dataset<Row> df = spark.read().format("tripatha")
 *     .option("backend", "hbase")
 *     .option("tablePrefix", "tripatha_")
 *     .option("auths", "PUBLIC,TENANT_A")
 *     .option("hbase.conf.hbase.zookeeper.quorum", "zk:2181")
 *     .load();
 * }</pre>
 */
public final class TripathaDataSource implements TableProvider, DataSourceRegister {

    public static final String COL_SUBJECT = "subject";
    public static final String COL_PREDICATE = "predicate";
    public static final String COL_OBJECT = "object";
    public static final String COL_DATATYPE = "datatype";
    public static final String COL_LANGUAGE = "language";
    public static final String COL_GRAPH = "graph";
    public static final String COL_VISIBILITY = "visibility";

    public static final StructType SCHEMA = new StructType(new StructField[] {
            new StructField(COL_SUBJECT, DataTypes.StringType, false, Metadata.empty()),
            new StructField(COL_PREDICATE, DataTypes.StringType, false, Metadata.empty()),
            new StructField(COL_OBJECT, DataTypes.StringType, false, Metadata.empty()),
            new StructField(COL_DATATYPE, DataTypes.StringType, false, Metadata.empty()),
            new StructField(COL_LANGUAGE, DataTypes.StringType, true, Metadata.empty()),
            new StructField(COL_GRAPH, DataTypes.StringType, true, Metadata.empty()),
            new StructField(COL_VISIBILITY, DataTypes.StringType, true, Metadata.empty())
    });

    @Override
    public String shortName() {
        return "tripatha";
    }

    @Override
    public StructType inferSchema(final CaseInsensitiveStringMap options) {
        return SCHEMA;
    }

    @Override
    public Table getTable(final StructType schema, final Transform[] partitioning, final Map<String, String> properties) {
        return new TripathaTable(schema, properties);
    }
}
