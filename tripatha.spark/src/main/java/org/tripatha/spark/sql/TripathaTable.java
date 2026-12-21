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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.SupportsWrite;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Spark DataSource V2 {@link Table} supporting batch reads and writes over a Tripatha RDF store (O12). */
final class TripathaTable implements Table, SupportsRead, SupportsWrite {
    private static final Set<TableCapability> CAPABILITIES = Set.of(
            TableCapability.BATCH_READ,
            TableCapability.BATCH_WRITE,
            TableCapability.ACCEPT_ANY_SCHEMA);

    private final StructType schema;
    private final Map<String, String> tableProperties;

    TripathaTable(final StructType schema, final Map<String, String> tableProperties) {
        this.schema = schema;
        this.tableProperties = Map.copyOf(tableProperties);
    }

    @Override
    public String name() {
        final String backend = tableProperties.getOrDefault("backend", "tripatha");
        final String prefix = tableProperties.getOrDefault("tablePrefix",
                tableProperties.getOrDefault("tableprefix", "tripatha_"));
        return "tripatha:" + backend + ":" + prefix;
    }

    @Override
    public StructType schema() {
        return schema;
    }

    @Override
    public Set<TableCapability> capabilities() {
        return CAPABILITIES;
    }

    @Override
    public ScanBuilder newScanBuilder(final CaseInsensitiveStringMap options) {
        final Map<String, String> merged = new LinkedHashMap<>(tableProperties);
        merged.putAll(options.asCaseSensitiveMap());
        return new TripathaScanBuilder(schema, merged);
    }

    @Override
    public WriteBuilder newWriteBuilder(final LogicalWriteInfo info) {
        return TripathaWrite.builder(info, tableProperties);
    }
}
