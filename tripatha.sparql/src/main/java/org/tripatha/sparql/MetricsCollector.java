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

import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.springframework.stereotype.Component;

/**
 * Lightweight, allocation-free, GraalVM native-image-friendly metrics registry rendered in
 * Prometheus text exposition format at {@code GET /metrics}.
 */
@Component
public class MetricsCollector {
    static final double[] BUCKETS_SECONDS = {0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0};
    private static final String[] STATUSES = {"ok", "error", "timeout", "cancelled"};

    private final String backend;
    private final long startedNanos = System.nanoTime();
    private final AtomicInteger activeQueries = new AtomicInteger();
    private final LongAdder[] queryByStatus = newAdderArray(STATUSES.length);
    private final LongAdder[] updateByStatus = newAdderArray(STATUSES.length);
    private final LongAdder[] durationBuckets = newAdderArray(BUCKETS_SECONDS.length + 1);
    private final LongAdder durationSumMicros = new LongAdder();
    private final LongAdder durationCount = new LongAdder();
    private final LongAdder queriesRejected = new LongAdder();
    private final LongAdder slowQueries = new LongAdder();
    private final LongAdder backupsOk = new LongAdder();
    private final LongAdder backupsError = new LongAdder();
    private final LongAdder cacheHits = new LongAdder();
    private final LongAdder cacheMisses = new LongAdder();

    public MetricsCollector(final RyaProperties props) {
        this.backend = escapeLabel(props.backend());
    }

    private static LongAdder[] newAdderArray(final int n) {
        final LongAdder[] a = new LongAdder[n];
        for (int i = 0; i < n; i++) {
            a[i] = new LongAdder();
        }
        return a;
    }

    public void queryStarted() {
        activeQueries.incrementAndGet();
    }

    public void queryFinished(final String status, final long elapsedNanos) {
        activeQueries.decrementAndGet();
        queryByStatus[statusIndex(status)].increment();
        final double seconds = Math.max(0L, elapsedNanos) / 1_000_000_000.0;
        durationCount.increment();
        durationSumMicros.add(Math.max(0L, elapsedNanos) / 1_000L);
        for (int i = 0; i < BUCKETS_SECONDS.length; i++) {
            if (seconds <= BUCKETS_SECONDS[i]) {
                durationBuckets[i].increment();
            }
        }
        durationBuckets[BUCKETS_SECONDS.length].increment();
    }

    public void updateFinished(final String status) {
        updateByStatus[statusIndex(status)].increment();
    }

    public void queryRejected() {
        queriesRejected.increment();
    }

    public void slowQuery() {
        slowQueries.increment();
    }

    public void backupFinished(final boolean ok) {
        if (ok) {
            backupsOk.increment();
        } else {
            backupsError.increment();
        }
    }

    public void cacheHit() {
        cacheHits.increment();
    }

    public void cacheMiss() {
        cacheMisses.increment();
    }

    public int activeQueries() {
        return activeQueries.get();
    }

    /** Formats all collected metrics in Prometheus text exposition format (0.0.4). */
    public String renderPrometheus() {
        final StringBuilder sb = new StringBuilder(2048);

        sb.append("# HELP tripatha_backend_info Configured Tripatha storage backend.\n");
        sb.append("# TYPE tripatha_backend_info gauge\n");
        sb.append("tripatha_backend_info{backend=\"").append(backend).append("\"} 1\n\n");

        sb.append("# HELP tripatha_active_queries Number of SPARQL queries currently executing.\n");
        sb.append("# TYPE tripatha_active_queries gauge\n");
        sb.append("tripatha_active_queries ").append(activeQueries.get()).append('\n').append('\n');

        sb.append("# HELP tripatha_queries_total Total SPARQL queries completed by status.\n");
        sb.append("# TYPE tripatha_queries_total counter\n");
        for (int i = 0; i < STATUSES.length; i++) {
            sb.append("tripatha_queries_total{status=\"").append(STATUSES[i]).append("\"} ")
                    .append(queryByStatus[i].sum()).append('\n');
        }
        sb.append('\n');

        sb.append("# HELP tripatha_updates_total Total SPARQL updates completed by status.\n");
        sb.append("# TYPE tripatha_updates_total counter\n");
        for (int i = 0; i < STATUSES.length; i++) {
            sb.append("tripatha_updates_total{status=\"").append(STATUSES[i]).append("\"} ")
                    .append(updateByStatus[i].sum()).append('\n');
        }
        sb.append('\n');

        sb.append("# HELP tripatha_queries_rejected_total Total SPARQL queries rejected by concurrency guardrail (HTTP 503).\n");
        sb.append("# TYPE tripatha_queries_rejected_total counter\n");
        sb.append("tripatha_queries_rejected_total ").append(queriesRejected.sum()).append('\n').append('\n');

        sb.append("# HELP tripatha_slow_queries_total Total SPARQL queries exceeding slow-query-threshold.\n");
        sb.append("# TYPE tripatha_slow_queries_total counter\n");
        sb.append("tripatha_slow_queries_total ").append(slowQueries.sum()).append('\n').append('\n');

        sb.append("# HELP tripatha_backups_total Total online checkpoint backups by status.\n");
        sb.append("# TYPE tripatha_backups_total counter\n");
        sb.append("tripatha_backups_total{status=\"ok\"} ").append(backupsOk.sum()).append('\n');
        sb.append("tripatha_backups_total{status=\"error\"} ").append(backupsError.sum()).append('\n').append('\n');

        sb.append("# HELP tripatha_result_cache_requests_total Total SPARQL result-cache lookups by outcome.\n");
        sb.append("# TYPE tripatha_result_cache_requests_total counter\n");
        sb.append("tripatha_result_cache_requests_total{outcome=\"hit\"} ").append(cacheHits.sum()).append('\n');
        sb.append("tripatha_result_cache_requests_total{outcome=\"miss\"} ").append(cacheMisses.sum()).append('\n').append('\n');

        sb.append("# HELP tripatha_query_duration_seconds SPARQL query wall-clock duration in seconds.\n");
        sb.append("# TYPE tripatha_query_duration_seconds histogram\n");
        for (int i = 0; i < BUCKETS_SECONDS.length; i++) {
            sb.append("tripatha_query_duration_seconds_bucket{le=\"")
                    .append(formatBound(BUCKETS_SECONDS[i])).append("\"} ")
                    .append(durationBuckets[i].sum()).append('\n');
        }
        sb.append("tripatha_query_duration_seconds_bucket{le=\"+Inf\"} ")
                .append(durationBuckets[BUCKETS_SECONDS.length].sum()).append('\n');
        sb.append(String.format(Locale.ROOT, "tripatha_query_duration_seconds_sum %.6f%n",
                durationSumMicros.sum() / 1_000_000.0));
        sb.append("tripatha_query_duration_seconds_count ").append(durationCount.sum()).append('\n').append('\n');

        final Runtime rt = Runtime.getRuntime();
        final long used = rt.totalMemory() - rt.freeMemory();
        final long max = rt.maxMemory();
        final double uptime = Math.max(0L, System.nanoTime() - startedNanos) / 1_000_000_000.0;

        sb.append("# HELP tripatha_jvm_memory_used_bytes Used heap memory in bytes.\n");
        sb.append("# TYPE tripatha_jvm_memory_used_bytes gauge\n");
        sb.append("tripatha_jvm_memory_used_bytes ").append(used).append('\n').append('\n');

        sb.append("# HELP tripatha_jvm_memory_max_bytes Maximum heap memory in bytes.\n");
        sb.append("# TYPE tripatha_jvm_memory_max_bytes gauge\n");
        sb.append("tripatha_jvm_memory_max_bytes ").append(max).append('\n').append('\n');

        sb.append("# HELP tripatha_process_uptime_seconds Endpoint uptime in seconds.\n");
        sb.append("# TYPE tripatha_process_uptime_seconds gauge\n");
        sb.append(String.format(Locale.ROOT, "tripatha_process_uptime_seconds %.3f%n", uptime));

        return sb.toString();
    }

    private static int statusIndex(final String status) {
        if ("ok".equals(status)) {
            return 0;
        }
        if ("timeout".equals(status)) {
            return 2;
        }
        if ("cancelled".equals(status)) {
            return 3;
        }
        return 1;
    }

    private static String formatBound(final double b) {
        if (b == (long) b) {
            return Long.toString((long) b);
        }
        return Double.toString(b);
    }

    private static String escapeLabel(final String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
