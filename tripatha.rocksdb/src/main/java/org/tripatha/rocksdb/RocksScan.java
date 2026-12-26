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
package org.tripatha.rocksdb;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.regex.Pattern;

import org.rocksdb.ReadOptions;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.Snapshot;

import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.visibility.VisibilityExpression;

/**
 * Reads the cells of some ranges, one range after the other, each in key order, from one snapshot
 * of the database. This is where labels are enforced: a cell whose visibility the spec's labels
 * don't satisfy is never returned.
 *
 * <p>Closes itself when it has returned its last cell; a scanner abandoned earlier must be closed.
 */
final class RocksScan implements CellScanner {
    /**
     * When advancing monotonically between non-overlapping sorted ranges (e.g. entity-prefetch links
     * on the same subject), step up to this many {@code iterator.next()} calls before issuing a
     * full LSM-tree {@code iterator.seek(lower)} (ARCH.md 20.5, O64).
     */
    private static final int NEXT_BEFORE_SEEK = 4;

    private final RocksDatabase database;
    private final boolean counters;
    private final ScanSpec spec;
    private final boolean hasSimpleFilterCheck;
    private final List<byte[][]> bounds;
    private final Pattern rowRegex;
    private final byte[] rowSuffix;
    private final Pattern qualifierRegex;
    /** Whether each distinct visibility seen so far is visible. */
    private final Map<ByteBuffer, Boolean> visible = new HashMap<>();
    private final RocksSnapshot borrowedSnapshot;
    private final Snapshot snapshot;
    private final Slice upperBoundSlice;
    private final ReadOptions options;
    private final RocksIterator iterator;
    private int range = -1;
    private byte[] upper;
    private Cell next;
    private boolean closed;

    RocksScan(final RocksDatabase database, final String table, final List<KeyRange> ranges, final ScanSpec spec) {
        this.database = database;
        this.counters = database.isCounters(table);
        this.spec = spec;
        this.bounds = new ArrayList<>(ranges.size());
        // One row and one family: seek to that family's keys instead of reading the row's every cell.
        final byte[] onlyFamily = spec.families().size() == 1 && spec.columns().isEmpty() ? spec.families().get(0) : null;
        for (final KeyRange r : ranges) {
            if (onlyFamily != null && r.kind() == KeyRange.Kind.ROW) {
                final byte[] lower = RocksCodec.familyPrefix(r.start(), onlyFamily);
                final byte[] upper = lower.clone();
                upper[upper.length - 1] = 1; // esc(row) 00 01 family 01: above every key of the family
                bounds.add(new byte[][] {lower, upper});
            } else {
                bounds.add(RocksCodec.bounds(r));
            }
        }
        // Store.batchScan returns cells in no particular order: sorting ranges monotonically improves
        // SST/block-cache locality and allows skipping redundant seeks across adjacent non-overlapping ranges (O48a).
        if (bounds.size() > 1) {
            bounds.sort((a, b) -> {
                final int cmp = Arrays.compareUnsigned(a[0], b[0]);
                if (cmp != 0) {
                    return cmp;
                }
                if (a[1] == null) {
                    return b[1] == null ? 0 : 1;
                }
                return b[1] == null ? -1 : Arrays.compareUnsigned(a[1], b[1]);
            });
        }
        this.rowRegex = spec.rowRegex() == null ? null : Pattern.compile(spec.rowRegex());
        this.rowSuffix = spec.rowSuffix();
        this.qualifierRegex = spec.qualifierRegex() == null ? null : Pattern.compile(spec.qualifierRegex());
        this.hasSimpleFilterCheck = spec.families().isEmpty() && spec.columns().isEmpty()
                && spec.minTimestamp() == null && spec.maxTimestamp() == null
                && this.rowSuffix == null && this.rowRegex == null && this.qualifierRegex == null;
        database.retain();
        if (spec.snapshot() instanceof RocksSnapshot shared && shared.belongsTo(database) && shared.retain()) {
            this.borrowedSnapshot = shared;
            this.snapshot = shared.snapshot();
        } else {
            this.borrowedSnapshot = null;
            this.snapshot = database.db().getSnapshot();
        }
        this.options = new ReadOptions().setSnapshot(snapshot);
        final byte[] maxUpper = maxUpperBound(bounds);
        if (maxUpper != null) {
            this.upperBoundSlice = new Slice(maxUpper);
            this.options.setIterateUpperBound(upperBoundSlice);
        } else {
            this.upperBoundSlice = null;
        }
        this.iterator = database.db().newIterator(database.family(table), options);
    }

    @Override
    public boolean hasNext() {
        if (next == null && !closed) {
            next = advance();
            if (next == null) {
                close();
            }
        }
        return next != null;
    }

    @Override
    public Cell next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        final Cell cell = next;
        next = null;
        return cell;
    }

    private Cell advance() {
        byte[] currentKey = null;
        while (true) {
            if (range >= 0 && iterator.isValid()) {
                final byte[] key = currentKey != null ? currentKey : iterator.key();
                currentKey = null;
                if (upper == null || Arrays.compareUnsigned(key, upper) < 0) {
                    final Cell cell = RocksCodec.cell(key, iterator.value(), counters);
                    iterator.next();
                    if (accepts(cell)) {
                        return cell;
                    }
                    continue;
                }
                currentKey = key;
            }
            final byte[] prevUpper = range >= 0 ? upper : null;
            final boolean hadRange = range >= 0;
            if (++range >= bounds.size()) {
                return null;
            }
            final byte[] lower = bounds.get(range)[0];
            upper = bounds.get(range)[1];
            final boolean nonOverlapping = hadRange && prevUpper != null && Arrays.compareUnsigned(prevUpper, lower) <= 0;
            if (nonOverlapping) {
                if (!iterator.isValid()) {
                    // Monotonic sorted ranges: past the end of the column family means no later range can match.
                    range = bounds.size();
                    return null;
                }
                if (currentKey == null) {
                    currentKey = iterator.key();
                }
                if (Arrays.compareUnsigned(currentKey, lower) >= 0) {
                    // Iterator is already at or past lower; no seek needed.
                    continue;
                }
                // Fast-step across adjacent keys in the same SST data block before paying an LSM seek (O64).
                boolean reached = false;
                for (int step = 0; step < NEXT_BEFORE_SEEK; step++) {
                    iterator.next();
                    if (!iterator.isValid()) {
                        range = bounds.size();
                        return null;
                    }
                    currentKey = iterator.key();
                    if (Arrays.compareUnsigned(currentKey, lower) >= 0) {
                        reached = true;
                        break;
                    }
                }
                if (reached) {
                    continue;
                }
            }
            currentKey = null;
            if (lower.length == 0) {
                iterator.seekToFirst();
            } else {
                iterator.seek(lower);
            }
        }
    }

    /** Whether this scan would return a cell with this key and value, stored or not. */
    boolean selects(final byte[] key, final byte[] value) {
        for (final byte[][] b : bounds) {
            if (Arrays.compareUnsigned(key, b[0]) >= 0 && (b[1] == null || Arrays.compareUnsigned(key, b[1]) < 0)) {
                return accepts(RocksCodec.cell(key, value, counters));
            }
        }
        return false;
    }

    private boolean accepts(final Cell cell) {
        if (hasSimpleFilterCheck) {
            return spec.auths().isAllHeld() || cell.visibility().length == 0
                    || visible.computeIfAbsent(ByteBuffer.wrap(cell.visibility()),
                            v -> VisibilityExpression.parse(cell.visibility()).isVisibleTo(spec.auths().labels()));
        }
        if (!spec.families().isEmpty() || !spec.columns().isEmpty()) {
            boolean selected = false;
            for (final byte[] family : spec.families()) {
                selected |= Arrays.equals(family, cell.family());
            }
            for (final ScanSpec.Column column : spec.columns()) {
                selected |= Arrays.equals(column.family(), cell.family()) && Arrays.equals(column.qualifier(), cell.qualifier());
            }
            if (!selected) {
                return false;
            }
        }
        if (!spec.auths().isAllHeld() && cell.visibility().length > 0 && !visible.computeIfAbsent(
                ByteBuffer.wrap(cell.visibility()),
                v -> VisibilityExpression.parse(cell.visibility()).isVisibleTo(spec.auths().labels()))) {
            return false;
        }
        if ((spec.minTimestamp() != null && cell.timestamp() < spec.minTimestamp())
                || (spec.maxTimestamp() != null && cell.timestamp() > spec.maxTimestamp())) {
            return false;
        }
        if (rowSuffix != null && !endsWith(cell.row(), rowSuffix)) {
            return false;
        }
        if (rowRegex != null && !rowRegex.matcher(new String(cell.row(), StandardCharsets.UTF_8)).matches()) {
            return false;
        }
        return qualifierRegex == null || qualifierRegex.matcher(new String(cell.qualifier(), StandardCharsets.UTF_8)).matches();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        next = null;
        iterator.close();
        options.close();
        if (upperBoundSlice != null) {
            upperBoundSlice.close();
        }
        if (borrowedSnapshot != null) {
            borrowedSnapshot.release();
        } else {
            database.db().releaseSnapshot(snapshot);
            snapshot.close();
        }
        database.release();
    }

    private static byte[] maxUpperBound(final List<byte[][]> bounds) {
        if (bounds.isEmpty()) {
            return null;
        }
        byte[] max = null;
        for (final byte[][] b : bounds) {
            if (b[1] == null) {
                return null;
            }
            if (max == null || Arrays.compareUnsigned(b[1], max) > 0) {
                max = b[1];
            }
        }
        return max;
    }

    private static boolean endsWith(final byte[] row, final byte[] suffix) {
        final int from = row.length - suffix.length;
        return from >= 0 && Arrays.equals(row, from, row.length, suffix, 0, suffix.length);
    }
}
