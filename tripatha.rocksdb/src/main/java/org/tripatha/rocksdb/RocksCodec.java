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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.KeyRange;

/**
 * How a cell becomes a RocksDB key and value, so that RocksDB's own byte order is Accumulo's key
 * order (row, family, qualifier, visibility).
 *
 * <pre>
 * key   = esc(row) 00 01 family 00 qualifier 00 visibility
 * value = timestamp (8 bytes, big-endian) value          statement, index and metadata tables
 *       = sum (8 bytes, little-endian)                   counter tables
 * </pre>
 *
 * <p>A row may hold any byte and may be empty, so it is escaped: {@code esc} writes a {@code 00}
 * byte as {@code 00 FF}, and {@code 00 01} ends the row. A row then sorts before every row it is
 * a prefix of ({@code 00 01} is below {@code 00 FF} and below any other byte), and the cells of
 * one row are together. The family and the qualifier may not hold a {@code 00} byte (as on HBase);
 * a visibility expression never does.
 *
 * <p>There is one version per cell: the timestamp is in the value, not in the key.
 */
final class RocksCodec {
    private static final byte[] EMPTY = new byte[0];
    private static final int TIMESTAMP_BYTES = Long.BYTES;
    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_BE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final long LO_BITS = 0x0101010101010101L;
    private static final long HI_BITS = 0x8080808080808080L;

    private RocksCodec() {
    }

    /** The key of a cell. */
    static byte[] key(final byte[] row, final byte[] family, final byte[] qualifier, final byte[] visibility) {
        checkNoZero(family, "column family");
        checkNoZero(qualifier, "column qualifier");
        checkNoZero(visibility, "visibility");
        final int tail = 2 + family.length + 1 + qualifier.length + 1 + visibility.length;
        final byte[] out = escapeWithTail(row, tail);
        int pos = out.length - tail;
        out[pos++] = 0;
        out[pos++] = 1;
        pos = append(family, out, pos);
        out[pos++] = 0;
        pos = append(qualifier, out, pos);
        out[pos++] = 0;
        append(visibility, out, pos);
        return out;
    }

    /** The start of every key of one row and family: {@code esc(row) 00 01 family 00}, the qualifier next. */
    static byte[] familyPrefix(final byte[] row, final byte[] family) {
        checkNoZero(family, "column family");
        final int tail = 2 + family.length + 1;
        final byte[] out = escapeWithTail(row, tail);
        int pos = out.length - tail;
        out[pos++] = 0;
        out[pos++] = 1;
        pos = append(family, out, pos);
        out[pos] = 0;
        return out;
    }

    private static void checkNoZero(final byte[] part, final String what) {
        final int len = part.length;
        int i = 0;
        for (; i + Long.BYTES <= len; i += Long.BYTES) {
            final long w = (long) LONG_LE.get(part, i);
            long mask = (w - LO_BITS) & ~w & HI_BITS;
            while (mask != 0L) {
                if (part[i + (Long.numberOfTrailingZeros(mask) >>> 3)] == 0) {
                    throw new IllegalArgumentException("A " + what + " can't hold the byte 00 on RocksDB");
                }
                mask &= mask - 1L;
            }
        }
        for (; i < len; i++) {
            if (part[i] == 0) {
                throw new IllegalArgumentException("A " + what + " can't hold the byte 00 on RocksDB");
            }
        }
    }

    /**
     * Escapes {@code row} ({@code 00} -> {@code 00 FF}) in a single SWAR pass and allocates {@code tail}
     * trailing bytes for the caller to fill (ARCH.md 20.3.19, O51a).
     */
    private static byte[] escapeWithTail(final byte[] row, final int tail) {
        final int len = row.length;
        int zeros = 0;
        int z0 = 0;
        int z1 = 0;
        int z2 = 0;
        int z3 = 0;
        int i = 0;
        for (; i + Long.BYTES <= len; i += Long.BYTES) {
            final long w = (long) LONG_LE.get(row, i);
            long mask = (w - LO_BITS) & ~w & HI_BITS;
            while (mask != 0L) {
                final int pos = i + (Long.numberOfTrailingZeros(mask) >>> 3);
                if (row[pos] == 0) {
                    switch (zeros) {
                        case 0 -> z0 = pos;
                        case 1 -> z1 = pos;
                        case 2 -> z2 = pos;
                        case 3 -> z3 = pos;
                        default -> {
                        }
                    }
                    zeros++;
                }
                mask &= mask - 1L;
            }
        }
        for (; i < len; i++) {
            if (row[i] == 0) {
                switch (zeros) {
                    case 0 -> z0 = i;
                    case 1 -> z1 = i;
                    case 2 -> z2 = i;
                    case 3 -> z3 = i;
                    default -> {
                    }
                }
                zeros++;
            }
        }
        final byte[] out = new byte[len + zeros + tail];
        if (zeros == 0) {
            System.arraycopy(row, 0, out, 0, len);
        } else if (zeros <= 4) {
            int dst = 0;
            int from = 0;
            for (int k = 0; k < zeros; k++) {
                final int z = k == 0 ? z0 : k == 1 ? z1 : k == 2 ? z2 : z3;
                dst = copy(row, from, z + 1, out, dst);
                out[dst++] = (byte) 0xff;
                from = z + 1;
            }
            copy(row, from, len, out, dst);
        } else {
            escapeSlow(row, out, 0);
        }
        return out;
    }

    /** Fallback for rows with more than four {@code 00} bytes. */
    private static int escapeSlow(final byte[] row, final byte[] out, int pos) {
        int from = 0;
        for (int i = 0; i < row.length; i++) {
            if (row[i] == 0) {
                pos = copy(row, from, i + 1, out, pos);
                out[pos++] = (byte) 0xff;
                from = i + 1;
            }
        }
        return copy(row, from, row.length, out, pos);
    }

    private static int append(final byte[] part, final byte[] out, final int pos) {
        System.arraycopy(part, 0, out, pos, part.length);
        return pos + part.length;
    }

    private static int copy(final byte[] from, final int start, final int end, final byte[] out, final int pos) {
        System.arraycopy(from, start, out, pos, end - start);
        return pos + end - start;
    }

    private static byte[] escaped(final byte[] row) {
        return escapeWithTail(row, 0);
    }

    private static byte[] escaped(final byte[] row, final int s0, final int s1) {
        final byte[] out = escapeWithTail(row, 2);
        out[out.length - 2] = (byte) s0;
        out[out.length - 1] = (byte) s1;
        return out;
    }

    /** The value of a statement, index or metadata cell (0-byte compact form when timestamp==0 and value is empty). */
    static byte[] value(final long timestamp, final byte[] value) {
        if (timestamp == 0L && value.length == 0) {
            return EMPTY;
        }
        final byte[] out = new byte[TIMESTAMP_BYTES + value.length];
        LONG_BE.set(out, 0, timestamp);
        if (value.length > 0) {
            System.arraycopy(value, 0, out, TIMESTAMP_BYTES, value.length);
        }
        return out;
    }

    /** The timestamp in a stored value (0 for compact 0-byte values). */
    static long timestamp(final byte[] stored) {
        return stored.length == 0 ? 0L : (long) LONG_BE.get(stored, 0);
    }

    /** A counter delta, and a counter's sum, as RocksDB's 64-bit add operator reads and writes them. */
    static byte[] counter(final long value) {
        final byte[] out = new byte[Long.BYTES];
        LONG_LE.set(out, 0, value);
        return out;
    }

    static long counter(final byte[] stored) {
        if (stored.length != Long.BYTES) {
            throw new IllegalArgumentException("Not a RocksDB counter value: " + stored.length + " bytes");
        }
        return (long) LONG_LE.get(stored, 0);
    }

    /**
     * The cell of a stored key and value.
     *
     * @param counter whether the value is a counter's sum: such a cell has no timestamp (0), and
     *        its value is the sum as stored
     */
    static Cell cell(final byte[] key, final byte[] stored, final boolean counter) {
        // The row ends at 00 01; before that, a 00 and the byte after it (FF) stand for one 00.
        // The first four 00s are remembered (a statement row has two), so the row is copied
        // run by run without a second pass over the key.
        int end = 0;
        int zeros = 0;
        int z0 = 0;
        int z1 = 0;
        int z2 = 0;
        int z3 = 0;
        while (key[end] != 0 || key[end + 1] != 1) {
            if (key[end] == 0) {
                switch (zeros) {
                    case 0 -> z0 = end;
                    case 1 -> z1 = end;
                    case 2 -> z2 = end;
                    case 3 -> z3 = end;
                    default -> {
                    }
                }
                zeros++;
                end += 2;
            } else {
                end++;
            }
        }
        final byte[] row = zeros == 0 ? Arrays.copyOf(key, end)
                : zeros <= 4 ? unescape(key, end, zeros, z0, z1, z2, z3) : unescape(key, end, zeros);
        final int i = end + 2;
        final int familyEnd = indexOfZero(key, i);
        final int qualifierEnd = indexOfZero(key, familyEnd + 1);
        final byte[] family = familyEnd == i ? EMPTY : Arrays.copyOfRange(key, i, familyEnd);
        final byte[] qualifier = qualifierEnd == familyEnd + 1 ? EMPTY : Arrays.copyOfRange(key, familyEnd + 1, qualifierEnd);
        final byte[] visibility = qualifierEnd + 1 == key.length ? EMPTY : Arrays.copyOfRange(key, qualifierEnd + 1, key.length);
        if (counter) {
            return new Cell(row, family, qualifier, visibility, 0, stored);
        }
        return new Cell(row, family, qualifier, visibility, timestamp(stored),
                stored.length <= TIMESTAMP_BYTES ? EMPTY : Arrays.copyOfRange(stored, TIMESTAMP_BYTES, stored.length));
    }

    /** The row of a stored key: up to {@code 00 01}, with escaped {@code 00} bytes restored. */
    static byte[] row(final byte[] key) {
        int end = 0;
        int zeros = 0;
        while (end + 1 < key.length && (key[end] != 0 || key[end + 1] != 1)) {
            if (key[end] == 0) {
                zeros++;
                end += 2;
            } else {
                end++;
            }
        }
        end = Math.min(end, key.length);
        return zeros == 0 ? Arrays.copyOf(key, end) : unescape(key, end, zeros);
    }

    /** The row in {@code key[0, end)}, whose escaped {@code 00} bytes, at most four, are at {@code z0} to {@code z3}. */
    private static byte[] unescape(final byte[] key, final int end, final int zeros, final int z0, final int z1, final int z2,
            final int z3) {
        final byte[] row = new byte[end - zeros];
        int pos = 0;
        int from = 0;
        for (int k = 0; k < zeros; k++) {
            final int z = k == 0 ? z0 : k == 1 ? z1 : k == 2 ? z2 : z3;
            pos = copy(key, from, z + 1, row, pos);
            from = z + 2; // past the escape byte
        }
        copy(key, from, end, row, pos);
        return row;
    }

    /** The row in {@code key[0, end)}, which holds {@code zeros} escaped {@code 00} bytes, copied run by run. */
    private static byte[] unescape(final byte[] key, final int end, final int zeros) {
        final byte[] row = new byte[end - zeros];
        int pos = 0;
        int from = 0;
        for (int i = 0; i < end; i++) {
            if (key[i] == 0) {
                pos = copy(key, from, i + 1, row, pos);
                i++; // the escape byte
                from = i + 1;
            }
        }
        copy(key, from, end, row, pos);
        return row;
    }

    private static int indexOfZero(final byte[] key, final int from) {
        for (int i = from; i < key.length; i++) {
            if (key[i] == 0) {
                return i;
            }
        }
        throw new IllegalArgumentException("Not a Tripatha key: " + key.length + " bytes");
    }

    /**
     * Computes {@code {lowerBound, upperBound}} for {@code range}, escaping the shared prefix only
     * once for the common prefix-range shapes {@code [start, start + suffixByte]} and
     * {@code [start, start + suffixByte)} (ARCH.md 20.3.20, O52b).
     */
    static byte[][] bounds(final KeyRange range) {
        if (range.kind() == KeyRange.Kind.ROWS && range.start() != null && range.end() != null
                && range.startInclusive()) {
            final byte[] s = range.start();
            final byte[] e = range.end();
            if (e.length == s.length + 1 && e[s.length] != 0
                    && Arrays.equals(s, 0, s.length, e, 0, s.length)) {
                final byte[] lower = escaped(s);
                final byte last = e[s.length];
                final byte[] upper;
                if (range.endInclusive()) {
                    upper = Arrays.copyOf(lower, lower.length + 3);
                    upper[lower.length] = last;
                    upper[lower.length + 1] = 0;
                    upper[lower.length + 2] = 2;
                } else {
                    upper = Arrays.copyOf(lower, lower.length + 1);
                    upper[lower.length] = last;
                }
                return new byte[][] {lower, upper};
            }
        }
        return new byte[][] {lowerBound(range), upperBound(range)};
    }

    /** The first key of a range, included; empty for the first key of the table. */
    static byte[] lowerBound(final KeyRange range) {
        if (range.kind() == KeyRange.Kind.CELL) {
            return cellPrefix(range, 0);
        }
        if (range.start() == null) {
            return EMPTY;
        }
        // 00 02 is above every cell of the row (00 01 …) and below every longer row.
        return range.startInclusive() ? escaped(range.start()) : escaped(range.start(), 0, 2);
    }

    /** The key a range ends before; null when it runs to the end of the table. */
    static byte[] upperBound(final KeyRange range) {
        if (range.kind() == KeyRange.Kind.CELL) {
            return cellPrefix(range, 1);
        }
        if (range.end() == null) {
            return null;
        }
        return range.endInclusive() ? escaped(range.end(), 0, 2) : escaped(range.end());
    }

    /** The keys of one row, family and qualifier start with this and {@code 00}; they end before it and {@code 01}. */
    private static byte[] cellPrefix(final KeyRange range, final int last) {
        checkNoZero(range.family(), "column family");
        checkNoZero(range.qualifier(), "column qualifier");
        final int tail = 2 + range.family().length + 1 + range.qualifier().length + 1;
        final byte[] out = escapeWithTail(range.start(), tail);
        int pos = out.length - tail;
        out[pos++] = 0;
        out[pos++] = 1;
        pos = append(range.family(), out, pos);
        out[pos++] = 0;
        pos = append(range.qualifier(), out, pos);
        out[pos] = (byte) last;
        return out;
    }
}
