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
package org.tripatha.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.TableKind;
import org.tripatha.test.StoreITBase;

/** Verifies {@link Store#compareAndSet} semantics and linearizability on the active backend. */
public class StoreCompareAndSetIT extends StoreITBase {
    private static final byte[] CF = "l".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CQ = "v".getBytes(StandardCharsets.UTF_8);
    private static final ScanSpec SPEC = ScanSpec.builder(Auths.NONE).column(CF, CQ).build();

    @Test
    public void insertUpdateDeleteAndMismatchBehavior() {
        final Store store = getStore();
        final String table = getTablePrefix() + "txlog";
        store.tables().create(table, TableKind.METADATA);
        final byte[] row = "row1".getBytes(StandardCharsets.UTF_8);
        final byte[] v1 = "v1".getBytes(StandardCharsets.UTF_8);
        final byte[] v2 = "v2".getBytes(StandardCharsets.UTF_8);
        final byte[] v3 = "v3".getBytes(StandardCharsets.UTF_8);

        assertFalse(store.compareAndSet(table, row, CF, CQ, v1, v2), "absent cell must reject non-null expected");
        assertTrue(store.compareAndSet(table, row, CF, CQ, null, v1), "insert-if-absent must succeed");
        assertArrayEquals(v1, read(store, table, row));

        assertFalse(store.compareAndSet(table, row, CF, CQ, null, v2), "second insert-if-absent must fail");
        assertFalse(store.compareAndSet(table, row, CF, CQ, v2, v3), "wrong expected value must fail");
        assertTrue(store.compareAndSet(table, row, CF, CQ, v1, v2), "matching expected value must update");
        assertArrayEquals(v2, read(store, table, row));

        assertFalse(store.compareAndSet(table, row, CF, CQ, v1, null), "delete with stale expected must fail");
        assertTrue(store.compareAndSet(table, row, CF, CQ, v2, null), "delete with matching expected must succeed");
        assertNull(read(store, table, row));

        assertTrue(store.compareAndSet(table, row, CF, CQ, null, v3), "re-insert after delete must succeed");
        assertArrayEquals(v3, read(store, table, row));
    }

    @Test
    public void concurrentCasIncrementsAreLinearizable() throws Exception {
        final Store store = getStore();
        final String table = getTablePrefix() + "txlog";
        store.tables().create(table, TableKind.METADATA);
        final byte[] row = "counter".getBytes(StandardCharsets.UTF_8);
        final int threads = 8;
        final int incrementsPerThread = 25;

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            final List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                tasks.add(() -> {
                    for (int i = 0; i < incrementsPerThread; i++) {
                        while (true) {
                            final byte[] cur = read(store, table, row);
                            final long val = cur == null ? 0L : ByteBuffer.wrap(cur).getLong();
                            final byte[] next = ByteBuffer.allocate(Long.BYTES).putLong(val + 1L).array();
                            if (store.compareAndSet(table, row, CF, CQ, cur, next)) {
                                break;
                            }
                        }
                    }
                    return null;
                });
            }
            for (final Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        }
        final byte[] finalBytes = read(store, table, row);
        assertEquals((long) threads * incrementsPerThread, ByteBuffer.wrap(finalBytes).getLong());
    }

    private static byte[] read(final Store store, final String table, final byte[] row) {
        try (CellScanner cells = store.scan(table, KeyRange.row(row), SPEC)) {
            return cells.hasNext() ? cells.next().value() : null;
        }
    }
}
