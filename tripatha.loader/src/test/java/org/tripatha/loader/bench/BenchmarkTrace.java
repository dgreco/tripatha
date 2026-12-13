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

import org.tripatha.store.trace.TraceEvent;
import org.tripatha.store.trace.TraceListener;

/** Retains planner notes and the optimized tree, never the individual scans or query results. */
final class BenchmarkTrace implements TraceListener {
    private final StringBuilder notes = new StringBuilder();
    private String optimized;
    private long planningScans;
    private long planningEntries;
    private TraceEvent.Summary summary;

    @Override
    public void event(final TraceEvent event) {
        switch (event) {
            // RDF4J can prepare a group's joins lazily, after emitting the optimized tree.
            case TraceEvent.Note note when optimized == null || note.kind().equals("join") || note.kind().equals("planning") ->
                    notes.append(note.kind()).append("  ").append(note.text()).append('\n');
            case TraceEvent.Plan plan when plan.stage().equals("optimized") -> optimized = plan.tree();
            case TraceEvent.ScanStart ignored when optimized == null -> planningScans++;
            case TraceEvent.ScanEnd end when optimized == null -> planningEntries += Math.max(0, end.entries());
            case TraceEvent.Summary totals -> summary = totals;
            default -> { }
        }
    }

    /** Scan details stop after 1,000 events. The summary includes all scans, even on a large cluster. */
    JoinBench.Traced totals(final double wallMs) {
        if (summary == null) {
            throw new IllegalStateException("Missing trace summary");
        }
        final long ranges = summary.tables().stream().mapToLong(TraceEvent.TableTotals::ranges).sum();
        return new JoinBench.Traced(summary.scans(), ranges, summary.entries(), summary.scanMs(), wallMs);
    }

    String render(final long rows) {
        if (summary == null || optimized == null) {
            throw new IllegalStateException("Incomplete query trace");
        }
        // The summary includes omitted scans. Only the detailed events distinguish the planning phase.
        return "rows=" + rows + " scans=" + summary.scans() + " entries=" + summary.entries()
                + " planningScans=" + planningScans + " planningEntries=" + planningEntries
                + (summary.omitted() == 0 ? "" : " (planning details may be partial, omitted=" + summary.omitted() + ")")
                + "\n" + notes + optimized + "\n";
    }
}
