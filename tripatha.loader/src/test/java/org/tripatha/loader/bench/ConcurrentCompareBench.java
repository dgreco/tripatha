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
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-client HTTP concurrency benchmark against a single running SPARQL endpoint (Tripatha,
 * QLever, Oxigraph, Fuseki, or Virtuoso). Runs closed-loop workers at each concurrency level
 * (e.g. 1, 8, 32) over a directory of {@code .rq} files and reports QPS, p50/p95/p99 latency,
 * errors, and peak RSS.
 */
public final class ConcurrentCompareBench {
    private record Query(String name, String sparql, boolean graph) {
    }

    private record WorkerResult(List<Double> latenciesMs, long errors) {
    }

    public static void main(final String[] args) throws Exception {
        String engine = null;
        URI endpoint = null;
        Path queriesDir = null;
        Path outTsv = null;
        List<Integer> levels = List.of(1, 8, 32);
        int warmupSec = 3;
        int durationSec = 12;
        int timeoutSec = 30;
        long serverPid = -1;
        List<String> excludePrefixes = List.of();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--engine" -> engine = args[++i];
                case "--endpoint" -> endpoint = URI.create(args[++i]);
                case "--queries" -> queriesDir = Path.of(args[++i]);
                case "--out" -> outTsv = Path.of(args[++i]);
                case "--clients" -> {
                    final List<Integer> parsed = new ArrayList<>();
                    for (final String s : args[++i].split(",")) {
                        parsed.add(Integer.parseInt(s.trim()));
                    }
                    levels = parsed;
                }
                case "--warmup-sec" -> warmupSec = Integer.parseInt(args[++i]);
                case "--duration-sec" -> durationSec = Integer.parseInt(args[++i]);
                case "--timeout" -> timeoutSec = Integer.parseInt(args[++i]);
                case "--pid" -> serverPid = Long.parseLong(args[++i]);
                case "--exclude-prefix" -> excludePrefixes = List.of(args[++i].split(","));
                default -> throw new IllegalArgumentException("Unknown arg: " + args[i]);
            }
        }
        if (engine == null || endpoint == null || queriesDir == null || outTsv == null) {
            throw new IllegalArgumentException("--engine, --endpoint, --queries, and --out are required");
        }

        final List<String> excludes = excludePrefixes;
        final List<Query> queries = new ArrayList<>();
        for (final CompareBench.Query q : CompareBench.readQueries(queriesDir)) {
            if (excludes.stream().anyMatch(p -> !p.isEmpty() && q.name().startsWith(p))) {
                continue;
            }
            queries.add(new Query(q.name(), q.sparql(), CompareBench.isGraphQuery(q.sparql())));
        }
        if (queries.isEmpty()) {
            throw new IllegalStateException("No queries in " + queriesDir);
        }

        final HttpClient http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        final StringBuilder tsv = new StringBuilder("engine\tclients\trequests\terrors\tqps\tp50_ms\tp95_ms\tp99_ms\tpeak_rss_mb\n");
        for (final int clients : levels) {
            final AtomicLong peakRssKb = new AtomicLong(0);
            final AtomicBoolean sampling = new AtomicBoolean(true);
            final long pidToWatch = serverPid;
            final Thread sampler = new Thread(() -> {
                while (sampling.get()) {
                    final long rss = sampleRssKb(pidToWatch);
                    peakRssKb.accumulateAndGet(rss, Math::max);
                    try {
                        Thread.sleep(200);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }, "rss-sampler");
            sampler.setDaemon(true);
            if (pidToWatch > 0) {
                sampler.start();
            }

            final URI ep = endpoint;
            final int toSec = timeoutSec;
            final long warmupEnd = System.nanoTime() + Duration.ofSeconds(warmupSec).toNanos();
            final long measureEnd = warmupEnd + Duration.ofSeconds(durationSec).toNanos();

            final ExecutorService pool = Executors.newFixedThreadPool(clients);
            final List<Callable<WorkerResult>> tasks = new ArrayList<>(clients);
            for (int w = 0; w < clients; w++) {
                final int workerId = w;
                tasks.add(() -> {
                    final List<Query> order = new ArrayList<>(queries);
                    Collections.shuffle(order, new Random(1000L + workerId));
                    final List<Double> times = new ArrayList<>(512);
                    long errs = 0;
                    int idx = 0;
                    final byte[] sink = new byte[16384];
                    while (true) {
                        final long now = System.nanoTime();
                        if (now >= measureEnd) {
                            break;
                        }
                        final boolean recording = now >= warmupEnd;
                        final Query q = order.get(idx++ % order.size());
                        final long t0 = System.nanoTime();
                        try {
                            final HttpRequest req = HttpRequest.newBuilder(ep)
                                    .timeout(Duration.ofSeconds(toSec))
                                    .header("Content-Type", "application/sparql-query; charset=utf-8")
                                    .header("Accept", q.graph()
                                            ? "application/n-triples, */*;q=0.1"
                                            : "text/tab-separated-values, */*;q=0.1")
                                    .POST(HttpRequest.BodyPublishers.ofString(q.sparql(), StandardCharsets.UTF_8))
                                    .build();
                            final HttpResponse<InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
                            try (InputStream in = resp.body()) {
                                while (in.read(sink) != -1) {
                                    // drain body
                                }
                            }
                            if (resp.statusCode() != 200) {
                                if (recording) {
                                    errs++;
                                }
                            } else if (recording) {
                                times.add((System.nanoTime() - t0) / 1e6);
                            }
                        } catch (final Exception ex) {
                            if (recording) {
                                errs++;
                            }
                        }
                    }
                    return new WorkerResult(times, errs);
                });
            }

            final List<Future<WorkerResult>> futures = pool.invokeAll(tasks);
            pool.shutdown();
            sampling.set(false);
            if (pidToWatch > 0) {
                sampler.join(2000);
            }

            final List<Double> allLatencies = new ArrayList<>();
            long totalErrors = 0;
            for (final Future<WorkerResult> f : futures) {
                final WorkerResult r = f.get();
                allLatencies.addAll(r.latenciesMs());
                totalErrors += r.errors();
            }
            Collections.sort(allLatencies);
            final double qps = allLatencies.size() / (double) durationSec;
            final double p50 = pct(allLatencies, 0.50);
            final double p95 = pct(allLatencies, 0.95);
            final double p99 = pct(allLatencies, 0.99);
            final double peakMb = peakRssKb.get() / 1024.0;
            final String line = String.format(Locale.ROOT, "%s\t%d\t%d\t%d\t%.1f\t%.1f\t%.1f\t%.1f\t%.0f%n",
                    engine, clients, allLatencies.size(), totalErrors, qps, p50, p95, p99, peakMb);
            tsv.append(line);
            System.out.printf(Locale.ROOT, "%-10s %2dc: %6.1f req/s | p50 %6.1f ms | p95 %6.1f ms | p99 %6.1f ms | err %d | peak RSS %.0f MB%n",
                    engine, clients, qps, p50, p95, p99, totalErrors, peakMb);
        }
        Files.createDirectories(outTsv.toAbsolutePath().getParent());
        Files.writeString(outTsv, tsv.toString(), StandardCharsets.UTF_8);
    }

    private static double pct(final List<Double> sorted, final double p) {
        if (sorted.isEmpty()) {
            return Double.NaN;
        }
        return sorted.get((int) Math.min(sorted.size() - 1, Math.floor(p * sorted.size())));
    }

    private static long sampleRssKb(final long pid) {
        if (pid <= 0) {
            return 0;
        }
        try {
            final Process proc = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(pid)).start();
            final String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            proc.waitFor();
            return out.isEmpty() ? 0 : Long.parseLong(out);
        } catch (final IOException | NumberFormatException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }
    }
}
