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
package org.tripatha.store.spi;

import java.util.List;
import java.util.SortedSet;

/** Tables of a store. */
public interface TableAdmin {

    boolean exists(String table);

    /**
     * Creates a table with the settings its kind needs, unless it exists. Safe when several
     * clients race to create it.
     *
     * @return true if this call created the table
     */
    boolean create(String table, TableKind kind);

    /**
     * Creates a table with initial split points when absent. Backends that support pre-splitting at
     * creation time (HBase {@code createTable(desc, splitKeys)}, Accumulo
     * {@code NewTableConfiguration.withSplits}) create all initial regions or tablets in one call
     * and spread them across servers; others create the table and fall back to {@link #addSplits}.
     *
     * @return true if this call created the table
     */
    default boolean create(final String table, final TableKind kind, final SortedSet<byte[]> splits) {
        final boolean created = create(table, kind);
        if (created && splits != null && !splits.isEmpty()) {
            addSplits(table, splits);
        }
        return created;
    }

    /**
     * Makes sure an existing table has the settings its kind needs (the counter combiner, for
     * {@link TableKind#COUNTERS}). An account that may not read table settings assumes they are
     * there: whoever created the table set them.
     */
    void ensureSettings(String table, TableKind kind);

    /** Deletes a table; does nothing if it doesn't exist. */
    void delete(String table);

    /** Deletes every row of a table, whatever its labels, and keeps the table. */
    void deleteRows(String table);

    /** Every table name. */
    List<String> list();

    /** Adds split points (rows where a table is divided between servers). */
    void addSplits(String table, SortedSet<byte[]> splits);

    /** The number of split points a table has. */
    int splitCount(String table);

    /**
     * Makes {@code bytes} the size on disk at which the backend splits a table's tablets or regions
     * on its own: Accumulo's {@code table.split.threshold}, HBase's maximum region file size. A
     * no-op where the backend doesn't split (RocksDB). A table is split ahead of a load for that
     * size (the loader's prepare); this keeps the backend from splitting it smaller as it grows.
     */
    default void setTargetSize(final String table, final long bytes) {
    }

    /** The size at which the backend splits a table on its own; -1 when it doesn't split or uses its default. */
    default long targetSize(final String table) {
        return -1;
    }

    /**
     * Holds or releases automatic major compactions on {@code table} (ARCH.md 20.6.7, O33):
     * Accumulo saves and restores the previous table override,
     * HBase re-enables compaction only if Tripatha disabled it. RocksDB ignores holds.
     */
    default void setCompactionsHeld(final String table, final boolean held) {
    }

    /** Whether Tripatha owns a hold to release on {@code table}. */
    default boolean isCompactionsHeld(final String table) {
        return false;
    }

    /**
     * Requests a full compaction of {@code table}. With {@code wait}, Accumulo waits for completion
     * and HBase waits for sustained table idleness. HBase cannot confirm an individual request.
     */
    default void compact(final String table, final boolean wait) {
    }

    /**
     * Sets the on-disk file compression codec for {@code table} (ARCH.md 20.6.11, O34): e.g.
     * {@code gz} (Accumulo default), {@code snappy}, {@code zstd}, {@code none}. A no-op where
     * the backend fixes its own codec (RocksDB).
     */
    default void setCompression(final String table, final String codec) {
    }

    /** The configured file compression codec of {@code table}, or null if unspecified/unsupported. */
    default String compression(final String table) {
        return null;
    }

    /**
     * Rows that divide a table into parts of similar size, sorted: its split points, or what the
     * backend knows instead. For reading one range in slices on several threads (ARCH.md
     * 20.4.2, O24). A hint only: any rows are correct, they only balance the slices better or worse.
     *
     * @param max the most rows returned, spread evenly over all of them
     * @return the rows, or none when the backend can't tell (one slice)
     */
    default List<byte[]> splitRows(final String table, final int max) {
        return List.of();
    }

    /**
     * The bytes a table's files take, one copy, compressed as stored; -1 when the store can't tell.
     * Data not yet flushed to files isn't counted.
     */
    default long diskUsage(final String table) {
        return -1;
    }

    /**
     * Whether the servers holding a table can run a server-side iterator class (Accumulo), as
     * Tripatha's own iterators need their jar on every server. False for backends without such
     * iterators, or when the class can't be loaded.
     */
    default boolean canLoadIterator(final String table, final String className) {
        return false;
    }

    /** At most {@code max} of {@code sorted}, spread evenly over it. */
    static List<byte[]> spread(final List<byte[]> sorted, final int max) {
        if (max <= 0) {
            return List.of();
        }
        if (sorted.size() <= max) {
            return List.copyOf(sorted);
        }
        final List<byte[]> out = new java.util.ArrayList<>(max);
        for (int i = 1; i <= max; i++) {
            out.add(sorted.get((int) ((long) i * sorted.size() / (max + 1))));
        }
        return out;
    }

    /** The number of servers holding data. */
    int serverCount();
}
