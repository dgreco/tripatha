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
package org.tripatha.loader.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.Trace;

class BenchmarkTraceTest {
    @Test
    void countsAllScansAndKeepsPlanningSeparateFromExecution() {
        final BenchmarkTrace trace = new BenchmarkTrace();
        final int scans = Trace.MAX_DETAILED_EVENTS + 7;
        try (var scope = StoreTrace.start(trace)) {
            StoreTrace.plan("parsed", () -> "original");
            scan("eval");
            StoreTrace.planningNote("estimate", () -> "predicted 42");
            StoreTrace.plan("optimized", () -> "optimized tree");
            StoreTrace.planningNote("join", () -> "lazy join under COUNT");
            StoreTrace.note("batched lookup", () -> "execution detail");
            for (int i = 1; i < scans; i++) {
                scan("spo");
            }
        }
        assertEquals(new JoinBench.Traced(scans, 2L * scans, 3L * scans, scans, 123), trace.totals(123));
        final String report = trace.render(17);
        assertTrue(report.contains("rows=17 scans=" + scans + " entries=" + 3 * scans), report);
        assertTrue(report.contains("planningScans=1 planningEntries=3"), report);
        assertTrue(report.contains("estimate  predicted 42\njoin  lazy join under COUNT\noptimized tree"), report);
    }

    private static void scan(final String table) {
        final Trace trace = StoreTrace.current();
        final int id = trace.scanStarted("scan", table, List.of(), 2, List.of(), List.of(), "", "");
        trace.scanEnded(id, 3, 1_000_000, "done");
    }

    @Test
    void explainIsOptInAndSeparateFromTiming() {
        final var settings = JoinBench.Settings.parse(new String[] {"--suite", "estimates", "--explain"});
        assertTrue(settings.explain());
        assertEquals("estimates", settings.suite());
        assertThrows(IllegalArgumentException.class,
                () -> JoinBench.Settings.parse(new String[] {"--explain", "--profile"}));
    }
}
