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
package org.tripatha.accumulo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchDeleter;
import org.apache.accumulo.core.client.BatchScanner;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.ScannerBase;
import org.apache.accumulo.core.client.admin.TableOperations;
import org.junit.jupiter.api.Test;

import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.query.RyaStoreQueryEngine;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;

/** What the store asks Accumulo to run on its servers, and how a trace shows it. */
public class AccumuloStoreTest {

    @Test
    public void aSpecsFiltersBecomeScanIteratorsThatATraceCanShow() {
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).rowRegex("x\u0000y").qualifierRegex("q.*").timestamps(5L, null)
                .build();
        final List<String> shown = AccumuloStore.describe(AccumuloStore.iterators(spec));
        // In the order Accumulo runs them: by priority.
        assertEquals(3, shown.size(), shown.toString());
        assertTrue(shown.get(0).startsWith("8 riq (RegExFilter) colqRegex=q.*"), shown.get(0));
        assertTrue(shown.get(1).startsWith("9 fi (TimestampFilter) "), shown.get(1));
        assertTrue(shown.get(2).startsWith("11 ri (RegExFilter) ") && shown.get(2).endsWith("rowRegex=x⟨00⟩y"), shown.get(2));
        assertEquals(List.of(), AccumuloStore.describe(AccumuloStore.iterators(ScanSpec.of(Auths.NONE))));
    }

    @Test
    public void parseConsistencyLevelAcceptsImmediateAndEventual() {
        assertEquals(ScannerBase.ConsistencyLevel.IMMEDIATE, AccumuloStore.parseConsistencyLevel(null));
        assertEquals(ScannerBase.ConsistencyLevel.IMMEDIATE, AccumuloStore.parseConsistencyLevel("  "));
        assertEquals(ScannerBase.ConsistencyLevel.IMMEDIATE, AccumuloStore.parseConsistencyLevel("immediate"));
        assertEquals(ScannerBase.ConsistencyLevel.EVENTUAL, AccumuloStore.parseConsistencyLevel("EVENTUAL"));
        assertThrows(IllegalArgumentException.class, () -> AccumuloStore.parseConsistencyLevel("strong"));
    }

    @Test
    public void eventualConsistencyAppliesToReadScannersOnly() {
        final List<String> calls = new ArrayList<>();
        final Scanner scanner = (Scanner) Proxy.newProxyInstance(
                Scanner.class.getClassLoader(), new Class<?>[] {Scanner.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setConsistencyLevel" -> {
                        calls.add("Scanner:" + args[0]);
                        yield null;
                    }
                    case "iterator" -> Collections.emptyIterator();
                    default -> null;
                });
        final BatchScanner batchScanner = (BatchScanner) Proxy.newProxyInstance(
                BatchScanner.class.getClassLoader(), new Class<?>[] {BatchScanner.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setConsistencyLevel" -> {
                        calls.add("BatchScanner:" + args[0]);
                        yield null;
                    }
                    case "iterator" -> Collections.emptyIterator();
                    default -> null;
                });
        final BatchDeleter batchDeleter = (BatchDeleter) Proxy.newProxyInstance(
                BatchDeleter.class.getClassLoader(), new Class<?>[] {BatchDeleter.class},
                (proxy, method, args) -> {
                    if ("setConsistencyLevel".equals(method.getName())) {
                        calls.add("BatchDeleter:" + args[0]);
                    }
                    return null;
                });
        final AccumuloClient client = (AccumuloClient) Proxy.newProxyInstance(
                AccumuloClient.class.getClassLoader(), new Class<?>[] {AccumuloClient.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createScanner" -> scanner;
                    case "createBatchScanner" -> batchScanner;
                    case "createBatchDeleter" -> batchDeleter;
                    default -> null;
                });

        final AccumuloStore immediate = AccumuloStore.wrap(client);
        assertEquals(ScannerBase.ConsistencyLevel.IMMEDIATE, immediate.consistencyLevel());
        assertEquals(false, immediate.eventualScans());
        immediate.scan("t", KeyRange.all(), ScanSpec.of(Auths.NONE)).close();
        immediate.batchScan("t", List.of(KeyRange.all()), ScanSpec.of(Auths.NONE)).close();
        assertEquals(List.of(), calls);

        final AccumuloStore eventual = AccumuloStore.wrap(client, ScannerBase.ConsistencyLevel.EVENTUAL);
        assertEquals(ScannerBase.ConsistencyLevel.EVENTUAL, eventual.consistencyLevel());
        assertEquals(true, eventual.eventualScans());
        eventual.scan("t", KeyRange.all(), ScanSpec.of(Auths.NONE)).close();
        eventual.batchScan("t", List.of(KeyRange.all()), ScanSpec.of(Auths.NONE)).close();
        eventual.intersect("t", List.of(new byte[] {'0'}), List.of(new byte[] {'a'}), ScanSpec.of(Auths.NONE)).close();
        eventual.deleteVisible("t", List.of(KeyRange.all()), ScanSpec.of(Auths.NONE), WriterOptions.DEFAULT);
        // Transaction log tables must always scan with IMMEDIATE consistency even on an EVENTUAL store.
        eventual.scan("rya_txlog", KeyRange.all(), ScanSpec.of(Auths.NONE)).close();
        eventual.batchScan("rya_txlog", List.of(KeyRange.all()), ScanSpec.of(Auths.NONE)).close();
        assertEquals(List.of("Scanner:EVENTUAL", "BatchScanner:EVENTUAL", "BatchScanner:EVENTUAL"), calls);
    }

    /** Capture the thread count at the client boundary, including the counted lookup path. */
    private static final class Scanners {
        final List<Integer> threads = new ArrayList<>();
        boolean failOpen;
        boolean failClose;

        final AccumuloStore store = AccumuloStore.wrap((AccumuloClient) Proxy.newProxyInstance(
                AccumuloClient.class.getClassLoader(), new Class<?>[] {AccumuloClient.class},
                (client, method, args) -> {
                    if (method.getName().equals("tableOperations")) {
                        return Proxy.newProxyInstance(TableOperations.class.getClassLoader(), new Class<?>[] {TableOperations.class},
                                (ops, call, params) -> switch (call.getName()) {
                                    case "exists", "testClassLoad" -> true;
                                    default -> throw new AssertionError(call);
                                });
                    }
                    if (!method.getName().equals("createBatchScanner")) {
                        throw new AssertionError(method);
                    }
                    threads.add((Integer) args[2]);
                    return Proxy.newProxyInstance(BatchScanner.class.getClassLoader(), new Class<?>[] {BatchScanner.class},
                            (scanner, op, params) -> {
                                if (op.getName().equals("iterator")) {
                                    if (failOpen) {
                                        throw new IllegalStateException("iterator failed");
                                    }
                                    return Collections.emptyIterator();
                                }
                                if (op.getName().equals("close") && failClose) {
                                    throw new IllegalStateException("close failed");
                                }
                                return null;
                            });
                }));
    }

    @Test
    public void lookupBatchesAdaptByLayoutAndSizeUnlessPinned() {
        final Scanners scanners = new Scanners();
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        final RyaStoreQueryEngine engine = new RyaStoreQueryEngine(scanners.store, conf);
        final var pred = new RyaIRI("urn:p");
        final var subjects = IntStream.range(0, 32)
                .mapToObj(i -> new RyaStatement(new RyaIRI("urn:s" + i), pred, null)).toList();
        final var objects = IntStream.range(0, 32)
                .mapToObj(i -> new RyaStatement(null, pred, new RyaIRI("urn:o" + i))).toList();
        engine.batchQuery(subjects.subList(0, 3), conf).close();
        engine.batchQuery(subjects.subList(0, 4), conf).close();
        engine.batchQuery(subjects.subList(0, 31), conf).close();
        engine.batchQuery(subjects, conf).close();
        engine.batchQuery(objects, conf).close();
        engine.countBatch(subjects, conf);
        conf.setNumThreads(2);
        engine.batchQuery(subjects, conf).close();
        engine.countBatch(subjects, conf);
        conf.setNumThreads(7);
        engine.batchQuery(objects, conf).close();
        assertEquals(List.of(2, 4, 4, 8, 4, 8, 2, 2, 7), scanners.threads);
    }

    @Test
    public void extraLookupWorkersAreBoundedAndReleasedOnFailuresAndRepeatedClose() {
        final Scanners scanners = new Scanners();
        final var ranges = IntStream.range(0, 32).mapToObj(i -> KeyRange.row(new byte[] {(byte) i})).toList();
        final ScanSpec lookup = ScanSpec.builder(Auths.NONE).lookupThreads(2, true).build();
        final var open = new ArrayList<CellScanner>();
        try {
            for (int i = 0; i < 7; i++) {
                open.add(scanners.store.batchScan("t", ranges, lookup));
            }
            scanners.failOpen = true;
            assertThrows(IllegalStateException.class, () -> scanners.store.batchScan("t", ranges, lookup));
            scanners.failOpen = false;
            final CellScanner broken = scanners.store.batchScan("t", ranges, lookup);
            scanners.failClose = true;
            assertThrows(IllegalStateException.class, broken::close);
            scanners.failClose = false;
            final CellScanner last = scanners.store.batchScan("t", ranges, lookup);
            scanners.store.batchScan("t", ranges, lookup).close();
            scanners.store.batchScan("t", ranges, lookup.toBuilder().threads(5).build()).close();
            last.close();
            last.close();
            open.add(scanners.store.batchScan("t", ranges, lookup));
            scanners.store.batchScan("t", ranges, lookup).close();
            assertEquals(Collections.nCopies(10, 8), scanners.threads.subList(0, 10));
            assertEquals(List.of(2, 5, 8, 2), scanners.threads.subList(10, 14));
        } finally {
            open.forEach(CellScanner::close);
        }
    }

    @Test
    public void counterTablesAttachCombinerAtomicallyAtCreation() {
        final var counterProps = AccumuloStore.newTableConfiguration(TableKind.COUNTERS).getProperties();
        assertTrue(counterProps.keySet().stream().anyMatch(k -> k.contains("scan." + AccumuloStore.COMBINER_NAME)),
                counterProps.toString());
        assertTrue(counterProps.keySet().stream().anyMatch(k -> k.contains("minc." + AccumuloStore.COMBINER_NAME)),
                counterProps.toString());
        assertTrue(counterProps.keySet().stream().anyMatch(k -> k.contains("majc." + AccumuloStore.COMBINER_NAME)),
                counterProps.toString());
        final var stmtProps = AccumuloStore.newTableConfiguration(TableKind.STATEMENTS).getProperties();
        assertTrue(stmtProps.keySet().stream().noneMatch(k -> k.contains(AccumuloStore.COMBINER_NAME)),
                stmtProps.toString());
        final java.util.SortedSet<byte[]> splits = new java.util.TreeSet<>(java.util.Arrays::compareUnsigned);
        splits.add("a".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        splits.add("m".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        final var withSplits = AccumuloStore.newTableConfiguration(TableKind.STATEMENTS, splits);
        assertEquals(2, withSplits.getSplits().size());
    }
}
