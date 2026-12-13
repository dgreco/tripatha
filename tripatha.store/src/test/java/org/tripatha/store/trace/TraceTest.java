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
package org.tripatha.store.trace;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Test;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.store.spi.KeyRange;

public class TraceTest {

    @Test
    void planningNotesAreLazyAndHaveTheirOwnLimit() {
        final List<TraceEvent> events = new ArrayList<>();
        final int[] computed = {0};
        StoreTrace.planningNote("estimate", () -> Integer.toString(++computed[0]));
        try (var scope = StoreTrace.start(events::add)) {
            for (int i = 0; i < Trace.MAX_PLANNING_NOTES + 10; i++) {
                StoreTrace.planningNote("estimate", () -> Integer.toString(++computed[0]));
            }
            StoreTrace.note("query", () -> "unaffected");
        }
        assertEquals(Trace.MAX_PLANNING_NOTES, computed[0]);
        assertEquals(Trace.MAX_PLANNING_NOTES + 3, events.size());
        assertEquals("planning", ((TraceEvent.Note) events.get(Trace.MAX_PLANNING_NOTES)).kind());
        assertEquals("unaffected", ((TraceEvent.Note) events.get(Trace.MAX_PLANNING_NOTES + 1)).text());
        assertEquals(0, ((TraceEvent.Summary) events.getLast()).omitted());
    }

    @Test
    public void bytesShowSeparatorsAndKeepText() {
        final byte[] row = {'a', 0, 'b', 1, 5, (byte) 0xff};
        assertEquals("a⟨00⟩b⟨01⟩⟨05⟩⟨ff⟩", TraceText.bytes(row));
        assertEquals("café ⟨00⟩ 東京", TraceText.bytes("café \u0000 東京".getBytes(StandardCharsets.UTF_8)));
        assertEquals("⟨c3⟩(", TraceText.bytes(new byte[] {(byte) 0xc3, '('}));
    }

    @Test
    public void keyRangesAreReadable() {
        final byte[] a = {'a'};
        final byte[] b = {'b'};
        assertEquals("[a, b)", TraceText.range(KeyRange.rows(a, true, b, false)));
        assertEquals("[a, b]", TraceText.range(KeyRange.closed(a, b)));
        assertEquals("[a, a]", TraceText.range(KeyRange.row(a)));
        assertEquals("[a, b)", TraceText.range(KeyRange.prefix(a)));
        assertEquals("[-∞, +∞]", TraceText.range(KeyRange.all()));
        assertEquals("[a · g:q, a · g:q]", TraceText.range(KeyRange.cell(a, new byte[] {'g'}, new byte[] {'q'})));
    }

    @Test
    public void patternsShowOpenPositionsAndTypes() {
        assertEquals("<urn:a> ? \"42\"^^xsd:integer in <urn:g>",
                TraceText.pattern(new RyaStatement(new RyaIRI("urn:a"), null, new RyaType(XSD.INTEGER, "42"), new RyaIRI("urn:g"))));
        assertEquals("? <urn:p> ?", TraceText.pattern(new RyaStatement(null, new RyaIRI("urn:p"), null)));
        assertEquals("? ? [\"a\"^^xsd:string … \"b\"^^xsd:string]", TraceText.pattern(new RyaStatement(null, null,
                new org.tripatha.api.domain.RyaTypeRange(new RyaType("a"), new RyaType("b")))));
        assertEquals("<urn:r> ? <<( <urn:a> <urn:b> <<( <urn:c> <urn:d> \"e\"@en )>> )>>", TraceText.pattern(new RyaStatement(
                new RyaIRI("urn:r"), null, new org.tripatha.api.domain.RyaTripleTerm(new RyaIRI("urn:a"), new RyaIRI("urn:b"),
                        new org.tripatha.api.domain.RyaTripleTerm(new RyaIRI("urn:c"), new RyaIRI("urn:d"),
                                new RyaType(org.eclipse.rdf4j.model.vocabulary.RDF.LANGSTRING, "e", "en"))))));
    }

    @Test
    public void longTracesKeepTheirTotals() {
        final List<TraceEvent> events = new ArrayList<>();
        final Trace trace = new Trace(events::add);
        final int scans = Trace.MAX_DETAILED_EVENTS + 5;
        for (int i = 0; i < scans; i++) {
            final int id = trace.scanStarted("Scanner", "t", List.of(), 1, List.of(), List.of(), "none", "");
            trace.scanEnded(id, 2, 1_000, "exhausted");
        }
        trace.finish();
        assertEquals(Trace.MAX_DETAILED_EVENTS, events.stream().filter(e -> e instanceof TraceEvent.ScanStart).count());
        assertEquals(Trace.MAX_DETAILED_EVENTS, events.stream().filter(e -> e instanceof TraceEvent.ScanEnd).count());
        final TraceEvent.Summary summary = (TraceEvent.Summary) events.get(events.size() - 1);
        assertEquals(scans, summary.scans());
        assertEquals(2L * scans, summary.entries());
        assertEquals(5, summary.omitted());
    }

    @Test
    public void runningScansReportTheirProgress() {
        final List<TraceEvent> events = new ArrayList<>();
        final Trace trace = new Trace(events::add);
        final int id = trace.scanStarted("Scanner", "t", List.of(), 1, List.of(), List.of(), "none", "");
        final long t0 = System.nanoTime();
        trace.track(id, new Trace.Live() {
            @Override
            public long entries() {
                return 42;
            }

            @Override
            public long nanos(final long now) {
                return 5_000_000;
            }

            @Override
            public long waitingNanos(final long now) {
                return 3_000_000;
            }

            @Override
            public String position() {
                return "row⟨00⟩x";
            }
        });
        trace.tick(t0);
        assertFalse(events.stream().anyMatch(e -> e instanceof TraceEvent.Progress), "a scan reports once it ran for a while");

        trace.tick(t0 + 2_000_000_000L);
        final TraceEvent.Progress progress = (TraceEvent.Progress) events.get(events.size() - 1);
        assertEquals(List.of(new TraceEvent.ScanProgress(id, 42, 5.0, 3.0, "row⟨00⟩x")), progress.scans());
        assertEquals(1, progress.openScans());
        assertEquals(1, progress.scansSoFar());
        assertEquals(42, progress.entriesSoFar());

        trace.scanEnded(id, 42, 5_000_000, "exhausted");
        final int before = events.size();
        trace.tick(t0 + 4_000_000_000L);
        trace.finish();
        trace.tick(t0 + 6_000_000_000L);
        assertEquals(before + 1, events.size(), "no progress once nothing runs or the trace ended: " + events);
    }

    @Test
    public void aScopeAlwaysLeavesTheThreadUntraced() {
        final List<TraceEvent> events = new ArrayList<>();
        try {
            try (StoreTrace.Scope scope = StoreTrace.start(events::add)) {
                assertTrue(StoreTrace.isActive());
                throw new IllegalStateException("boom");
            }
        } catch (final IllegalStateException expected) {
            // the scope closed anyway
        }
        assertFalse(StoreTrace.isActive());
        assertTrue(events.get(events.size() - 1) instanceof TraceEvent.Summary);
        StoreTrace.note("ignored", () -> "no trace");
        assertEquals(1, events.size());
    }

    @Test
    public void aBrokenListenerDoesNotBreakTheWork() {
        try (StoreTrace.Scope scope = StoreTrace.start(e -> {
            throw new IllegalStateException("listener");
        })) {
            StoreTrace.note("query", () -> "SELECT");
        }
        assertFalse(StoreTrace.isActive());
    }
}
