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
package org.tripatha.spark;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hadoop.hbase.io.MetricsIOSource;
import org.junit.jupiter.api.Test;

class NoOpHBaseMetricsFactoryTest {

    @Test
    void createIoReturnsUsableNoOpSource() {
        final NoOpHBaseMetricsFactory factory = new NoOpHBaseMetricsFactory();
        final MetricsIOSource io = factory.createIO(null);
        assertNotNull(io);
        assertEquals(MetricsIOSource.METRICS_NAME, io.getMetricsName());
        assertEquals(MetricsIOSource.METRICS_CONTEXT, io.getMetricsContext());
        assertDoesNotThrow(() -> {
            io.init();
            io.updateFsWriteTime(42L);
            io.updateFsReadTime(10L);
            io.updateFsPReadTime(5L);
            io.incrSlowFsRead();
            io.setGauge("g", 1L);
            io.incGauge("g", 1L);
            io.decGauge("g", 1L);
            io.incCounters("c", 1L);
            io.updateHistogram("h", 1L);
            io.removeMetric("g");
        });
    }

    @Test
    void serverMetricsMethodsAreUnsupportedOnExecutors() {
        final NoOpHBaseMetricsFactory factory = new NoOpHBaseMetricsFactory();
        assertThrows(UnsupportedOperationException.class, () -> factory.createServer(null));
        assertThrows(UnsupportedOperationException.class, () -> factory.createRegion(null));
    }
}
