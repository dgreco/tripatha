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
package org.tripatha.rdftriplestore.evaluation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.tripatha.store.trace.StoreTrace;
import org.tripatha.store.trace.TraceEvent;

/** Collect a small query's results and storage work in the same execution. */
record ReadTrace<T>(T rows, String plan, List<Scan> scans, long cells, List<TraceEvent.Note> notes) {
    record Scan(TraceEvent.ScanStart start, long cells) {
        boolean forReason(final String reason) {
            return start.reason() != null && start.reason().contains(reason);
        }
    }

    boolean hasScan(final String reason) {
        return scans.stream().anyMatch(scan -> scan.forReason(reason));
    }

    static <T> ReadTrace<T> capture(final Supplier<T> query) {
        final List<TraceEvent> events = Collections.synchronizedList(new ArrayList<>());
        final T rows;
        try (var scope = StoreTrace.start(events::add)) {
            rows = query.get();
        }
        // Check after closing the scope. A trace listener must never interrupt the operation.
        final Map<Integer, TraceEvent.ScanStart> open = new HashMap<>();
        final List<Scan> scans = new ArrayList<>();
        final List<TraceEvent.Note> notes = new ArrayList<>();
        final StringBuilder plan = new StringBuilder();
        TraceEvent.Summary summary = null;
        for (final TraceEvent event : List.copyOf(events)) {
            switch (event) {
                case TraceEvent.ScanStart start -> assertNull(open.put(start.id(), start));
                case TraceEvent.ScanEnd end -> {
                    final var start = open.remove(end.id());
                    assertNotNull(start, end::toString);
                    // Trace.finish emits a synthetic end for each leaked scanner.
                    assertNotEquals("open", end.how(), start::toString);
                    scans.add(new Scan(start, end.entries()));
                }
                case TraceEvent.Plan p when p.stage().equals("optimized") -> plan.append(p.tree());
                case TraceEvent.Note note -> notes.add(note);
                case TraceEvent.Summary totals -> summary = totals;
                default -> { }
            }
        }
        assertTrue(open.isEmpty(), open::toString);
        assertNotNull(summary);
        assertEquals(summary.scans(), scans.size(), "incomplete scan trace");
        return new ReadTrace<>(rows, plan.toString(), List.copyOf(scans), summary.entries(), List.copyOf(notes));
    }
}
