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
package org.tripatha.hbase;

import java.io.IOException;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.encoding.DataBlockEncoding;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.security.visibility.VisibilityLabelOrdinalProvider;
import org.apache.hadoop.hbase.util.Bytes;

import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.store.spi.BulkImport;

/**
 * HBase's bulk files for a process with no connection to HBase, such as a Spark executor
 * ({@code tripatha.spark}): the driver reads each table's column-family settings and the needed
 * visibility-label ordinals once, and the executors write HFiles with them, matching
 * {@link HBaseBulkImport}.
 */
public final class HBaseHFiles {
    private static final String PROP_TABLE = "hbase.table";
    private static final String PROP_COMPRESSION = "hbase.compression";
    private static final String PROP_BLOCK_SIZE = "hbase.blockSize";
    private static final String PROP_DATA_BLOCK_ENCODING = "hbase.dataBlockEncoding";

    private HBaseHFiles() {
    }

    /** A table's column-family settings (compression, block size, block encoding), captured once on the driver. */
    public static Map<String, String> tableProperties(final HBaseStore store, final String table) {
        try (Admin admin = store.connection().getAdmin()) {
            final ColumnFamilyDescriptor family = admin.getDescriptor(TableName.valueOf(table))
                    .getColumnFamily(HBaseCodec.FAMILY);
            final Map<String, String> props = new LinkedHashMap<>();
            props.put(PROP_TABLE, table);
            props.put(PROP_COMPRESSION, family.getCompressionType().getName());
            props.put(PROP_BLOCK_SIZE, Integer.toString(family.getBlocksize()));
            props.put(PROP_DATA_BLOCK_ENCODING, family.getDataBlockEncoding().name());
            return props;
        } catch (final IOException e) {
            throw new RyaDAOException("Could not read the descriptor of " + table, e);
        }
    }

    /**
     * Resolves label ordinals once on the driver from the label canaries ({@link HBaseLabels#ordinals}),
     * so executors can encode HBase visibility tags without connecting to HBase.
     */
    public static Map<String, Integer> labelOrdinals(final HBaseStore store, final Collection<String> labels) {
        if (labels == null || labels.isEmpty()) {
            return Map.of();
        }
        return HBaseLabels.ordinals(store, labels);
    }

    /**
     * Opens an HFile {@code dir/c/name} on the file system of {@code dir}, for one table and one
     * partition: puts or coprocessor-mode counter deltas (stamped with {@code counterTimestamp}),
     * in key order.
     */
    public static BulkImport.BulkFile open(final Map<String, String> tableProperties,
            final Map<String, Integer> labelOrdinals, final Configuration conf, final String dir,
            final String name, final long counterTimestamp) {
        final String table = tableProperties.get(PROP_TABLE);
        if (table == null || table.isEmpty()) {
            throw new IllegalArgumentException("Missing " + PROP_TABLE + " in HBase table properties");
        }
        final Compression.Algorithm compression = Compression.getCompressionAlgorithmByName(
                tableProperties.getOrDefault(PROP_COMPRESSION, Compression.Algorithm.NONE.getName()));
        final int blockSize = Integer.parseInt(tableProperties.getOrDefault(PROP_BLOCK_SIZE, "65536"));
        final DataBlockEncoding encoding = DataBlockEncoding.valueOf(
                tableProperties.getOrDefault(PROP_DATA_BLOCK_ENCODING, DataBlockEncoding.FAST_DIFF.name()));
        final HFileContext context = new HFileContextBuilder()
                .withIncludesTags(true)
                .withCompression(compression)
                .withBlockSize(blockSize)
                .withDataBlockEncoding(encoding)
                .withColumnFamily(HBaseCodec.FAMILY)
                .withTableName(Bytes.toBytes(table))
                .build();
        final Path path = new Path(new Path(dir, Bytes.toString(HBaseCodec.FAMILY)), name);
        final Map<String, Integer> ordinals = labelOrdinals == null ? Map.of() : labelOrdinals;
        final VisibilityLabelOrdinalProvider provider = new VisibilityLabelOrdinalProvider() {
            @Override
            public int getLabelOrdinal(final String label) {
                final Integer ord = ordinals.get(label);
                if (ord == null) {
                    throw new RyaDAOException("No HBase label ordinal for '" + label
                            + "': register it with the labels command and pass all labels to the job");
                }
                return ord;
            }

            @Override
            public String getLabel(final int ordinal) {
                for (final Map.Entry<String, Integer> e : ordinals.entrySet()) {
                    if (e.getValue() == ordinal) {
                        return e.getKey();
                    }
                }
                return null;
            }
        };
        try {
            final FileSystem fs = path.getFileSystem(conf);
            fs.mkdirs(path.getParent());
            fs.delete(path, false);
            final HFile.Writer writer = HFile.getWriterFactory(conf, new CacheConfig(conf))
                    .withPath(fs, path)
                    .withFileContext(context)
                    .create();
            return new HBaseBulkImport.HFileBulkFile(fs, path, writer, counterTimestamp, provider);
        } catch (final IOException e) {
            throw new RyaDAOException("Could not open an HFile for " + table + " at " + path, e);
        }
    }
}
