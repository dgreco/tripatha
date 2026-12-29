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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.loader.bench.JoinBench.Query;
import org.tripatha.loader.bench.JoinBench.Result;
import org.tripatha.loader.bench.JoinBench.Settings;
import org.tripatha.loader.bench.JoinBench.Traced;
import org.tripatha.loader.bench.JoinBench.Variant;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.trace.StoreTrace;

/** Untimed checks and artifacts for one run. A completed report is required before it can serve as a baseline. */
final class RegressionRun {
    private static final String CHECKS = "query,variant,input,query_sha256,rows,result_digest,trace_digest,status";
    private record Input(String query, String variant, int index, String hash) { }

    private final Settings settings;
    private final Path directory;
    private final String dataset;
    private final Map<Input, ResultSignature> previous;
    private final Map<String, Double> baselineTimes;
    private final Map<Input, ResultSignature> reference = new HashMap<>();
    private final List<String> failures = new ArrayList<>();
    private final List<String> timingFailures = new ArrayList<>();
    private int checks;

    static void validate(final List<Variant> variants, final Map<String, String> common, final Path baseline) {
        if (variants.size() < 2 && baseline == null) {
            throw new IllegalArgumentException("Give two or more --variant settings or a regression --baseline directory");
        }
        if (variants.stream().map(Variant::name).distinct().count() != variants.size()) {
            throw new IllegalArgumentException("Regression variants need distinct names");
        }
        checkSettings(common);
        for (final Variant variant : variants) {
            if (!variant.name().matches("[A-Za-z0-9._-]+")) {
                throw new IllegalArgumentException("Use letters, digits, dot, underscore or dash in regression variant names");
            }
            checkSettings(variant.conf());
        }
    }

    /** A strategy may tune a query, never change the store that was checked or its connection. */
    private static void checkSettings(final Map<String, String> settings) {
        if (settings.keySet().stream().anyMatch(key -> !key.startsWith("query."))) {
            throw new IllegalArgumentException("Use query.* settings for regression strategies");
        }
    }

    RegressionRun(final Settings settings, final Path directory, final String dataset) throws IOException {
        this.settings = settings;
        this.directory = directory;
        this.dataset = dataset;
        previous = settings.baseline() == null ? Map.of() : baseline(settings.baseline(), dataset);
        baselineTimes = settings.baseline() == null ? Map.of() : JoinBench.readBaseline(settings.baseline().resolve("results.csv"));
        Files.writeString(directory.resolve("dataset.txt"), dataset + "\n");
        Files.writeString(directory.resolve("checks.csv"), CHECKS + "\n");
        Files.writeString(directory.resolve("samples.csv"), "query,variant,run,position,rows,wall_ms,cpu_ms,jvm_cpu_ms\n");
        Files.writeString(directory.resolve("strategies.csv"), "variant,batch_size,entity_prefetch,cost_based_prefetch,"
                + "merge_ratio,merge_single,merge_slices,lookup_threads,prefetch_ahead,entity_index,entity_shards,"
                + "server_intersection,statistics,histograms,range_count_cap,scanner_threads\n");
    }

    /** Capture the effective backend defaults after RyaSailFactory has applied them. */
    void strategy(final Variant variant, final StoreRdfConfiguration conf) throws IOException {
        Files.writeString(directory.resolve("strategies.csv"), String.format(Locale.ROOT,
                "%s,%d,%b,%b,%s,%d,%d,%d,%b,%b,%d,%b,%b,%b,%d,%s%n", variant.name(), conf.getJoinBatchSize(),
                conf.isJoinEntityPrefetch(), conf.isJoinCostBasedPrefetch(), conf.getJoinMergeRatio(),
                conf.getJoinMergeSingle(), conf.getJoinMergeSlices(), conf.getJoinLookupThreads(),
                conf.isJoinPrefetchAhead(), conf.isEntityIndex(), conf.getEntityIndexShards(), conf.isEntityIndexServers(),
                conf.isUseStats(), conf.isValueRangeHistograms(), conf.getValueRangeCount(),
                conf.get(RdfCloudTripleStoreConfiguration.CONF_NUM_THREADS) == null ? "backend" : conf.getNumThreads()),
                StandardOpenOption.APPEND);
    }

    Map<String, Double> baselineTimes() {
        return baselineTimes;
    }

    /** Only the first variant is the reference, even when timing order rotates. */
    Traced verify(final Query query, final Variant variant, final long[] timedRows,
            final Function<String, ResultSignature> execute) throws IOException {
        final String text = query.text(settings.warmup());
        final BenchmarkTrace trace = new BenchmarkTrace();
        final ResultSignature traced;
        final long start = System.nanoTime();
        try (var scope = StoreTrace.start(trace)) {
            traced = execute.apply(text);
        }
        final Traced totals = trace.totals((System.nanoTime() - start) / 1e6);
        final String label = query.name() + " [" + variant.name() + "]";
        Files.writeString(directory.resolve("plans.txt"), "\n## " + label + "\n" + trace.render(traced.rows()),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);

        // A fixed query needs just one replay. Varying anchors need each timed input separately.
        final int inputs = query.varies() ? timedRows.length : 1;
        for (int i = 0; i < inputs; i++) {
            final String sparql = i == 0 ? text : query.text(settings.warmup() + i);
            final ResultSignature actual = execute.apply(sparql);
            final String hash = ResultSignature.queryDigest(sparql);
            final Input key = new Input(query.name(), variant.name(), i, hash);
            final Variant first = settings.variants().getFirst();
            final Input control = new Input(query.name(), first.name(), i, hash);
            if (variant.equals(first)) {
                reference.put(control, actual);
                Files.writeString(directory.resolve(query.name() + "-" + i + ".rq"), sparql);
            }
            final List<String> issues = new ArrayList<>();
            if (!actual.equals(reference.get(control))) {
                issues.add("differs from " + first.name());
            }
            if (i == 0 && !actual.equals(traced)) {
                issues.add("traced result differs");
            }
            if (settings.baseline() != null && !actual.equals(previous.get(key))) {
                issues.add(previous.containsKey(key) ? "baseline result differs" : "no matching baseline input");
            }
            final int end = query.varies() ? i + 1 : timedRows.length;
            for (int run = i; run < end; run++) {
                if (timedRows[run] != actual.rows()) {
                    issues.add("row count changed in timed run " + (run + 1));
                }
            }
            if (!issues.isEmpty()) {
                failures.add(label + " input " + i + " — " + String.join(", ", issues));
            }
            checks++;
            Files.writeString(directory.resolve("checks.csv"), String.join(",", query.name(), variant.name(),
                    Integer.toString(i), hash, Long.toString(actual.rows()), actual.digest(), i == 0 ? traced.digest() : "",
                    issues.isEmpty() ? "PASS" : "FAIL") + "\n", StandardOpenOption.APPEND);
        }
        return totals;
    }

    void samples(final Result result, final int variant, final long[] rows) throws IOException {
        if (settings.baseline() != null) {
            final String key = result.query().name() + "|" + result.variant().name();
            final Double previousMs = baselineTimes.get(key);
            if (previousMs == null || !Double.isFinite(previousMs) || previousMs <= 0) {
                timingFailures.add(key + " has no usable baseline median");
            } else if (settings.maxSlowdownPct() != null && result.p50() > previousMs * (1 + settings.maxSlowdownPct() / 100)) {
                timingFailures.add(String.format(Locale.ROOT, "%s p50 grew %.1f%% (%.3f to %.3f ms)",
                        key, 100 * (result.p50() / previousMs - 1), previousMs, result.p50()));
            }
        }
        final StringBuilder data = new StringBuilder();
        for (int i = 0; i < rows.length; i++) {
            final int position = Math.floorMod(variant - i, settings.variants().size()) + 1;
            data.append(String.format(Locale.ROOT, "%s,%s,%d,%d,%d,%.6f,%.6f,%.6f%n", result.query().name(),
                    result.variant().name(), i + 1, position, rows[i], result.ms()[i], result.cpuMs()[i], result.jvmCpuMs()[i]));
        }
        Files.writeString(directory.resolve("samples.csv"), data, StandardOpenOption.APPEND);
    }

    String summary() {
        final StringBuilder md = new StringBuilder("## Regression checks\n\n");
        md.append("**").append(passed() ? "PASS" : "FAIL").append("** — ")
                .append(checks - failures.size()).append(" of ").append(checks).append(" inputs matched `")
                .append(settings.variants().getFirst().name()).append("`")
                .append(settings.baseline() == null ? "" : " and the saved baseline").append(".\n");
        if (settings.maxSlowdownPct() != null) {
            md.append("The maximum allowed p50 increase is ").append(settings.maxSlowdownPct()).append("% per query and variant.\n");
        }
        if (!failures.isEmpty() || !timingFailures.isEmpty()) {
            md.append('\n');
        }
        for (final String failure : failures) {
            md.append("- ").append(failure).append('\n');
        }
        for (final String failure : timingFailures) {
            md.append("- ").append(failure).append('\n');
        }
        return md.append("\nDataset `").append(dataset).append("`, prefix `").append(settings.prefix())
                .append("`, entity index ").append(settings.entityIndex()).append(", timeout ")
                .append(settings.timeoutSeconds()).append(" seconds.\n\n")
                .append("The first variant rotates during timing. Each distinct timed input is replayed outside timing. ")
                .append("The first input is also traced. Its wall time includes hashing. ")
                .append("Checks preserve columns and duplicates and ignore row order.\n\n")
                .append("[Strategies](strategies.csv) · [Decisions and plans](plans.txt) · [Signatures](checks.csv) · ")
                .append("[Samples](samples.csv) · [Results](results.csv)\n\n")
                .toString();
    }

    private boolean passed() {
        return checks > 0 && failures.isEmpty() && timingFailures.isEmpty();
    }

    void finish() throws IOException {
        if (!passed()) {
            throw new IllegalStateException("Regression checks failed. See " + directory.resolve("report.md"));
        }
        Files.writeString(directory.resolve("PASS"), "All " + checks + " inputs matched.\n");
    }

    private static Map<Input, ResultSignature> baseline(final Path directory, final String dataset) throws IOException {
        if (!Files.isRegularFile(directory.resolve("PASS"))
                || !Files.readString(directory.resolve("dataset.txt")).strip().equals(dataset)) {
            throw new IllegalArgumentException("--baseline needs a passing regression directory for this dataset");
        }
        final List<String> lines = Files.readAllLines(directory.resolve("checks.csv"));
        if (lines.isEmpty() || !CHECKS.equals(lines.getFirst())) {
            throw new IllegalArgumentException("Unrecognized baseline checks.csv");
        }
        final Map<Input, ResultSignature> signatures = new HashMap<>();
        for (final String line : lines.subList(1, lines.size())) {
            final String[] f = line.split(",", -1);
            if (f.length != 8 || !"PASS".equals(f[7])) {
                throw new IllegalArgumentException("Invalid baseline check");
            }
            final Input key = new Input(f[0], f[1], Integer.parseInt(f[2]), f[3]);
            if (signatures.put(key, new ResultSignature(Long.parseLong(f[4]), f[5])) != null) {
                throw new IllegalArgumentException("Duplicate baseline input " + key);
            }
        }
        return signatures;
    }
}
