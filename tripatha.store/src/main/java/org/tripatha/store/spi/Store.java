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

import java.util.Collection;
import java.util.List;

/**
 * A storage backend, as Tripatha uses it: sorted tables of labelled cells. Each cell has a row,
 * a family, a qualifier, a visibility label, a timestamp and a value, and cells sort by row,
 * family, qualifier and label, newest first (Accumulo's key order).
 * <p>
 * Every operation maps to one native operation of the backend, so this layer adds no round
 * trips. A store may wrap a client its caller owns; {@link #close()} then leaves the client open.
 */
public interface Store extends AutoCloseable {

    /** The backend's id: {@code accumulo}, {@code hbase}, {@code rocksdb}. */
    String backend();

    /** What the backend does natively. */
    Capabilities capabilities();

    /** Creating, listing and deleting tables. */
    TableAdmin tables();

    /**
     * The backend's import of sorted files (the bulk build, ARCH.md 20.6.4, O3), or empty when it
     * has none.
     */
    default java.util.Optional<BulkImport> bulk() {
        return java.util.Optional.empty();
    }

    /** The account and its labels. */
    StoreAccess access();

    /**
     * A writer for every table. Writes are buffered until {@link CellWriter#flush()}, which sends
     * those of every table. Not thread-safe: use one per writing thread.
     */
    CellWriter newWriter(WriterOptions options);

    /** The cells of one range, in key order. Close the scanner when done. */
    CellScanner scan(String table, KeyRange range, ScanSpec spec);

    /**
     * The cells of several ranges, read in parallel, in no particular order. A cell in two
     * overlapping ranges may be returned twice.
     */
    CellScanner batchScan(String table, Collection<KeyRange> ranges, ScanSpec spec);

    /**
     * Deletes every cell of the ranges that the spec's labels can see (and that its columns
     * select), each with its own label and timestamp.
     */
    void deleteVisible(String table, Collection<KeyRange> ranges, ScanSpec spec, WriterOptions options);

    /**
     * Same as {@link #deleteVisible}, returning the highest cell timestamp deleted across all
     * selected cells (or {@link Long#MIN_VALUE} if no cells were deleted). Used by transactional
     * {@code CLEAR}/{@code DROP} so any subsequent {@code INSERT} in the same commit or crash
     * recovery replay stamps cells strictly newer than the delete tombstones (preventing
     * same-timestamp {@code Delete}-beats-{@code Put} shadowing on Accumulo and HBase).
     */
    default long deleteVisibleReturningMaxTimestamp(final String table, final Collection<KeyRange> ranges,
            final ScanSpec spec, final WriterOptions options) {
        deleteVisible(table, ranges, spec, options);
        return Long.MIN_VALUE;
    }

    /**
     * The value of a counter cell as read back: the backend has added up its deltas (see
     * {@link RowMutation#addToCounter}).
     */
    long counterValue(byte[] value);

    /**
     * Whether this store does {@link #intersect} on this table: in its servers (Accumulo, with
     * Tripatha's iterator jar on them) or with native seeks (RocksDB).
     */
    default boolean canIntersect(final String table) {
        return false;
    }

    /**
     * The entity index's intersection, done by the store (ARCH.md 20.4.4, O23): in each row, the
     * subjects (a cell's qualifier up to its first {@code 01} byte) found under every one of the
     * families. Each comes as one cell: the row, an empty family, the subject as qualifier, an
     * empty visibility, and as value the product of its cells under each family, in decimal. Only
     * the cells the spec's labels and time range show count. Subjects come in order within a row;
     * rows in any order. Only where {@link #canIntersect} says so.
     */
    default CellScanner intersect(final String table, final List<byte[]> rows, final List<byte[]> families,
            final ScanSpec spec) {
        throw new UnsupportedOperationException(backend() + " does not intersect");
    }

    /**
     * How many subjects {@link #intersect} would return, and the sum of their values, without
     * returning them. This default adds them up as they come; a store whose servers intersect
     * counts there instead, so only a count per row comes back.
     */
    default IntersectionCount countIntersection(final String table, final List<byte[]> rows, final List<byte[]> families,
            final ScanSpec spec) {
        long subjects = 0;
        long matches = 0;
        try (CellScanner cells = intersect(table, rows, families, spec)) {
            while (cells.hasNext()) {
                subjects++;
                matches = Math.addExact(matches, IntersectionCount.parse(cells.next().value()));
            }
        }
        return new IntersectionCount(subjects, matches);
    }

    /**
     * How many cells a scan of each range with this spec would return, without returning them
     * (ARCH.md 20.2.7, O26): the cells its labels, families, columns, time range and row and
     * qualifier filters show. The ranges must not overlap, and the counts come in their order.
     * This default reads the ranges with one {@link #batchScan} and counts each cell in the range
     * holding its row; a store that counts in its servers, or without decoding cells, overrides it.
     */
    default long[] countRanges(final String table, final List<KeyRange> ranges, final ScanSpec spec) {
        return RangeCounts.byScanning(this, table, ranges, spec);
    }

    /**
     * Whether {@link #countRanges} counts without sending the cells to the client: in the store's
     * servers, or in its own process. When it doesn't, a count costs what a read does, and a caller
     * that reads other ranges at the same time is better off reading these with them.
     */
    default boolean countsWithoutReading(final String table) {
        return false;
    }

    /**
     * Atomically checks that the unlabelled cell {@code (row, family, qualifier)} in {@code table}
     * currently holds {@code expectedValue} ({@code null} means the cell must be absent), and if so
     * sets it to {@code newValue} ({@code null} deletes the cell). Backed by native single-row CAS
     * ({@code ConditionalWriter} on Accumulo, {@code checkAndMutate} on HBase, synchronized write on
     * RocksDB) for transaction journals and optimistic concurrency control.
     *
     * @return {@code true} if the condition held and the mutation was applied; {@code false} otherwise
     */
    default boolean compareAndSet(final String table, final byte[] row, final byte[] family, final byte[] qualifier,
            final byte[] expectedValue, final byte[] newValue) {
        throw new UnsupportedOperationException(backend() + " does not support compareAndSet");
    }

    /**
     * Whether scans on this store may serve eventually-consistent (stale) data, such as Accumulo
     * {@code accumulo.scan-consistency=eventual} scan servers. Transactional mode
     * ({@code tx.enabled=true}) requires immediate consistency and refuses to initialize when true.
     */
    default boolean eventualScans() {
        return false;
    }

    /**
     * Whether this backend supports consistent point-in-time read snapshots via
     * {@link #openSnapshot()} (Level 4a Snapshot Isolation, e.g. native RocksDB {@code Snapshot}).
     */
    default boolean supportsSnapshots() {
        return false;
    }

    /**
     * Opens a consistent point-in-time read snapshot. Only called when {@link #supportsSnapshots()}
     * returns {@code true}. Callers must close the returned snapshot when the transaction finishes.
     */
    default StoreSnapshot openSnapshot() {
        throw new UnsupportedOperationException(backend() + " does not support read snapshots");
    }

    /**
     * Creates an online point-in-time checkpoint at {@code target} when the backend supports local
     * snapshots (such as RocksDB {@code Checkpoint}), without pausing reads or writes.
     *
     * @return {@code true} if the checkpoint was created, or {@code false} when unsupported.
     */
    default boolean checkpoint(final java.nio.file.Path target) {
        return false;
    }

    /** Releases what the store opened itself. A client supplied by the caller stays open. */
    @Override
    void close();
}
