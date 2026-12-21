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
package org.tripatha.sparql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

class MetricsCollectorTest {
    private static RyaProperties rocksProps() {
        return new RyaProperties("rocksdb", null, new RyaProperties.HBase(List.of(), Map.of(), "tripatha_labels", "coprocessor", null, null),
                new RyaProperties.RocksDB("/tmp/tripatha-test"), "tripatha_", false, Duration.ofMinutes(5), true, 1000, true, false,
                null, null, null, null, true, null, true, false, List.of(), false, false, null, true, false,
                RyaProperties.Tx.defaults(),
                new RyaProperties.Sparql(List.of(), "", false, Duration.ofSeconds(120), Duration.ofMinutes(30), true,
                        false, "", Map.of(), List.of(), "", 0, 0, Duration.ZERO, 0, false, List.of(), false, false, null));
    }

    @Test
    void rendersPrometheusCountersHistogramAndGauges() {
        final MetricsCollector metrics = new MetricsCollector(rocksProps());
        metrics.queryStarted();
        assertEquals(1, metrics.activeQueries());
        metrics.queryFinished("ok", 2_500_000L);
        assertEquals(0, metrics.activeQueries());

        metrics.queryStarted();
        metrics.queryFinished("cancelled", 250_000_000L);
        metrics.updateFinished("ok");

        final String text = metrics.renderPrometheus();
        assertTrue(text.contains("tripatha_backend_info{backend=\"rocksdb\"} 1"));
        assertTrue(text.contains("tripatha_active_queries 0"));
        assertTrue(text.contains("tripatha_queries_total{status=\"ok\"} 1"));
        assertTrue(text.contains("tripatha_queries_total{status=\"cancelled\"} 1"));
        assertTrue(text.contains("tripatha_updates_total{status=\"ok\"} 1"));
        assertTrue(text.contains("tripatha_query_duration_seconds_bucket{le=\"0.005\"} 1"));
        assertTrue(text.contains("tripatha_query_duration_seconds_bucket{le=\"0.5\"} 2"));
        assertTrue(text.contains("tripatha_query_duration_seconds_bucket{le=\"+Inf\"} 2"));
        assertTrue(text.contains("tripatha_query_duration_seconds_count 2"));
        assertTrue(text.contains("tripatha_jvm_memory_used_bytes "));
        assertTrue(text.contains("tripatha_process_uptime_seconds "));
    }

    @Test
    void traceChannelCancelRunsHookAndMarksCancelled() {
        final TraceChannel channel = new TraceChannel();
        assertFalse(channel.cancel(), "unclaimed channel cannot be cancelled");
        assertTrue(channel.claimRequest());

        final AtomicBoolean hooked = new AtomicBoolean();
        channel.setCancelHook(() -> hooked.set(true));
        assertTrue(channel.cancel());
        assertTrue(hooked.get());
        assertTrue(channel.isCancelled());

        channel.finish("cancelled");
        assertFalse(channel.cancel(), "finished channel cannot be cancelled");
    }
}
