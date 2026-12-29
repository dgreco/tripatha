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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tripatha.loader.bench.JoinBench.Query;
import org.tripatha.loader.bench.JoinBench.Result;
import org.tripatha.loader.bench.JoinBench.Settings;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.trace.StoreTrace;

class RegressionRunTest {
    private static final Query QUERY = new Query("test", "test query", "SELECT * WHERE {}");
    private static final Settings PAIR = Settings.parse(new String[] {"--regression", "--warmup", "1", "--runs", "2"});

    @TempDir
    Path root;

    @Test
    void settingsAreExplicitAndRejectAmbiguousComparisons() {
        assertFalse(Settings.parse(new String[0]).regression());
        assertEquals(2, PAIR.variants().size());
        assertEquals(6, PAIR.only().size());
        for (final String[] args : List.of(
                new String[] {"--regression", "--explain"},
                new String[] {"--regression", "--load-only"},
                new String[] {"--regression", "--variant", "same:", "--variant", "same:query.infer=true"},
                new String[] {"--regression", "--variant", "one:"},
                new String[] {"--regression", "--conf", "table.prefix=other"},
                new String[] {"--regression", "--max-slowdown-pct", "10"},
                new String[] {"--regression", "--baseline", "one", "--max-slowdown-pct", "NaN"})) {
            assertThrows(IllegalArgumentException.class, () -> Settings.parse(args));
        }
    }

    @Test
    void strategiesDistinguishBackendPolicyFromExplicitTwoThreads() throws IOException {
        final var run = new RegressionRun(PAIR, root, "dataset");
        final var conf = new StoreRdfConfiguration();
        run.strategy(PAIR.variants().getFirst(), conf);
        conf.setNumThreads(2);
        run.strategy(PAIR.variants().getLast(), conf);
        final var lines = Files.readAllLines(root.resolve("strategies.csv"));
        assertTrue(lines.get(0).endsWith(",scanner_threads"));
        assertTrue(lines.get(1).endsWith(",backend"));
        assertTrue(lines.get(2).endsWith(",2"));
    }

    @Test
    void catchesEqualCountsWithDifferentBindingsAndRetainsEvidence() throws IOException {
        final var run = new RegressionRun(PAIR, root, "dataset");
        run.verify(QUERY, PAIR.variants().getFirst(), new long[] {1, 1}, q -> result("original"));
        run.verify(QUERY, PAIR.variants().getLast(), new long[] {1, 1}, q -> result("changed"));
        assertTrue(run.summary().contains("differs from default"));
        assertTrue(Files.readString(root.resolve("checks.csv")).contains(",FAIL"));
        assertTrue(Files.readString(root.resolve("plans.txt")).contains("test [cost]"));
        assertThrows(IllegalStateException.class, run::finish);
        assertFalse(Files.exists(root.resolve("PASS")));
    }

    @Test
    void checksTimedRowCountsAndTraceParity() throws IOException {
        final var run = new RegressionRun(PAIR, root, "dataset");
        run.verify(QUERY, PAIR.variants().getFirst(), new long[] {0, 1},
                q -> result(StoreTrace.isActive() ? "traced" : "untraced"));
        assertTrue(run.summary().contains("traced result differs"));
        assertTrue(run.summary().contains("row count changed in timed run 1"));
        assertFalse(StoreTrace.isActive());
    }

    @Test
    void verifiesEachTimedAnchorAndRecordsTheFirstPlan() throws IOException {
        final var run = new RegressionRun(PAIR, root, "dataset");
        final var query = new Query("varying", "anchors", "q0", i -> "q" + i);
        final List<String> seen = new ArrayList<>();
        for (final var variant : PAIR.variants()) {
            run.verify(query, variant, new long[] {1, 1}, text -> {
                seen.add(text);
                return result(text);
            });
        }
        run.finish();
        assertEquals(List.of("q1", "q1", "q2", "q1", "q1", "q2"), seen);
        assertEquals("q2", Files.readString(root.resolve("varying-1.rq")));
        assertEquals(5, Files.readAllLines(root.resolve("checks.csv")).size());
        assertTrue(Files.exists(root.resolve("PASS")));
    }

    @Test
    void baselineChecksDatasetInputsResultsAndOptionalTimeBudget() throws IOException {
        final Path previous = Files.createDirectory(root.resolve("before"));
        final var original = new RegressionRun(PAIR, previous, "dataset");
        original.verify(QUERY, PAIR.variants().getFirst(), new long[] {1, 1}, q -> result("original"));
        Files.writeString(previous.resolve("results.csv"), "query,variant,rows,p50_ms\ntest,default,1,100\n");
        final Settings options = Settings.parse(new String[] {"--regression", "--variant", "default:",
                "--baseline", previous.toString(), "--max-slowdown-pct", "10"});
        assertThrows(IllegalArgumentException.class, () -> new RegressionRun(options, root, "dataset"));
        original.finish();
        assertThrows(IllegalArgumentException.class, () -> new RegressionRun(options, root, "other"));

        final var fast = new RegressionRun(options, Files.createDirectory(root.resolve("fast")), "dataset");
        sample(fast, options, 110);
        fast.finish();
        final var slow = new RegressionRun(options, Files.createDirectory(root.resolve("slow")), "dataset");
        sample(slow, options, 111);
        assertTrue(slow.summary().contains("p50 grew 11.0%"));
        assertThrows(IllegalStateException.class, slow::finish);

        final var changed = new RegressionRun(options, root, "dataset");
        changed.verify(QUERY, options.variants().getFirst(), new long[] {1}, q -> result("different"));
        assertTrue(changed.summary().contains("baseline result differs"));
        changed.verify(new Query("test", "test", "different query"), options.variants().getFirst(),
                new long[] {1}, q -> result("original"));
        assertTrue(changed.summary().contains("no matching baseline input"));
    }

    private static void sample(final RegressionRun run, final Settings settings, final double ms) throws IOException {
        final var variant = settings.variants().getFirst();
        final var trace = run.verify(QUERY, variant, new long[] {1}, q -> result("original"));
        run.samples(new Result(QUERY, variant, 1, false, new double[] {ms}, new double[] {1}, new double[] {1}, trace, null),
                0, new long[] {1});
    }

    private static ResultSignature result(final String value) {
        StoreTrace.plan("optimized", () -> "test plan");
        return new ResultSignature(1, ResultSignature.queryDigest(value));
    }
}
