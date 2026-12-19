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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutatorParams;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;
import org.junit.jupiter.api.Test;
import org.tripatha.store.spi.WriterOptions;

/** Verifies {@link HBaseCellWriter} avoids periodic timer flushes that can drop mutations. */
public class HBaseCellWriterTest {

    @Test
    public void paramsDisablesPeriodicFlushAndAttachesListener() {
        final AtomicReference<RetriesExhaustedWithDetailsException> err = new AtomicReference<>();
        final BufferedMutatorParams p = HBaseCellWriter.params(TableName.valueOf("t"), WriterOptions.DEFAULT, err);
        assertTrue(p.getWriteBufferPeriodicFlushTimeoutMs() <= 0,
                "periodic flush must be disabled, was " + p.getWriteBufferPeriodicFlushTimeoutMs());
        assertEquals(HBaseCellWriter.perTableWriteBufferSize(WriterOptions.DEFAULT), p.getWriteBufferSize());
        assertEquals(WriterOptions.DEFAULT.maxMemoryBytes() / HBaseCellWriter.PER_TABLE_BUFFER_DIVISOR, p.getWriteBufferSize());
        assertNotNull(p.getListener());
    }
}
