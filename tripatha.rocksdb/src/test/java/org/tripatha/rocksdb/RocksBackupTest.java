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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.Cell;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;

/** Verifies online RocksDB {@link RocksStore#checkpoint(Path)} snapshots. */
class RocksBackupTest {

    @Test
    void checkpointCapturesConsistentPointInTimeSnapshot(@TempDir final Path dir) {
        final Path liveDir = dir.resolve("live");
        final Path backupDir = dir.resolve("backup");
        final byte[] empty = new byte[0];

        try (RocksStore live = RocksStore.open(liveDir)) {
            live.tables().create("t_spo", TableKind.STATEMENTS);
            try (CellWriter w = live.newWriter(WriterOptions.DEFAULT)) {
                w.table("t_spo").write(new RowMutation(utf8("s1")).put(empty, empty, empty, 1L, utf8("v1")));
                w.flush();
            }

            assertTrue(live.checkpoint(backupDir));

            // Subsequent mutation on live store must NOT affect the checkpoint
            try (CellWriter w = live.newWriter(WriterOptions.DEFAULT)) {
                w.table("t_spo").write(new RowMutation(utf8("s2")).put(empty, empty, empty, 2L, utf8("v2")));
                w.flush();
            }
        }

        try (RocksStore restored = RocksStore.open(backupDir);
                CellScanner cells = restored.scan("t_spo", KeyRange.all(), ScanSpec.of(Auths.ALL_HELD))) {
            final List<String> rows = new ArrayList<>();
            while (cells.hasNext()) {
                final Cell c = cells.next();
                rows.add(new String(c.row(), StandardCharsets.UTF_8));
            }
            assertEquals(List.of("s1"), rows);
        }
    }

    private static byte[] utf8(final String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
