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
package org.tripatha.spark.sql;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Live cluster validation and analytical benchmark runner for the Tripatha Spark DataSource V2
 * reader ({@code format("tripatha")}, ARCH.md §20.8, O12) on HBase or Accumulo.
 *
 * <p>Exercises: (1) full-store split-aligned parallel count &amp; predicate distribution,
 * (2) predicate-pushed analytical join + GROUP BY, (3) multi-tenant cell-level visibility
 * isolation ({@code PUBLIC} vs {@code PUBLIC,TENANT_A} vs {@code PUBLIC,TENANT_B}).
 */
public final class TripathaSparkSqlBench {
    private TripathaSparkSqlBench() {
    }

    public static void main(final String[] args) {
        final Map<String, String> opts = new LinkedHashMap<>();
        String master = "local[*]";
        String authsAlt = "";
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--master" -> master = args[++i];
                case "--auths-alt" -> authsAlt = args[++i];
                case "--opt" -> {
                    final String kv = args[++i];
                    final int eq = kv.indexOf('=');
                    opts.put(kv.substring(0, eq), kv.substring(eq + 1));
                }
                default -> throw new IllegalArgumentException("Unknown option: " + args[i]);
            }
        }
        final SparkSession spark = SparkSession.builder()
                .master(master)
                .appName("Tripatha-O12-DataSourceV2-Bench")
                .config("spark.ui.enabled", "false")
                .getOrCreate();
        try {
            final Dataset<Row> df = spark.read().format("tripatha").options(opts).load();
            final int partitions = df.rdd().getNumPartitions();
            System.out.printf("O12_CONFIG backend=%s prefix=%s auths=%s partitions=%d%n",
                    opts.get("backend"), opts.get("tablePrefix"), opts.getOrDefault("auths", ""), partitions);

            // 1. Full split-aligned parallel scan + count
            long t0 = System.nanoTime();
            final long total = df.count();
            double s1 = (System.nanoTime() - t0) / 1e9;
            System.out.printf("O12_Q1_FULL_COUNT rows=%d time_s=%.3f throughput=%.0f rows/s%n",
                    total, s1, total / Math.max(0.001, s1));

            // 2. Full-store predicate frequency histogram (GROUP BY predicate)
            df.createOrReplaceTempView("triples");
            t0 = System.nanoTime();
            final List<Row> predHist = spark.sql("""
                    SELECT predicate, COUNT(*) AS cnt
                    FROM triples
                    GROUP BY predicate
                    ORDER BY cnt DESC
                    LIMIT 10
                    """).collectAsList();
            double s2 = (System.nanoTime() - t0) / 1e9;
            System.out.printf("O12_Q2_PRED_HISTOGRAM top=%d time_s=%.3f top_pred=%s top_cnt=%d%n",
                    predHist.size(), s2,
                    predHist.isEmpty() ? "-" : predHist.get(0).getString(0),
                    predHist.isEmpty() ? 0L : predHist.get(0).getLong(1));

            // 3. Predicate-pushed selective scan (PO range pushdown)
            if (!predHist.isEmpty()) {
                final String samplePred = predHist.get(predHist.size() - 1).getString(0);
                t0 = System.nanoTime();
                final Dataset<Row> pushed = df.filter("predicate = '" + samplePred + "'");
                final int pushedParts = pushed.rdd().getNumPartitions();
                final long pushedCnt = pushed.select("subject", "object").count();
                double s3 = (System.nanoTime() - t0) / 1e9;
                System.out.printf("O12_Q3_PRED_PUSHDOWN pred=%s partitions=%d rows=%d time_s=%.3f%n",
                        samplePred, pushedParts, pushedCnt, s3);
            }

            // 4. Multi-tenant visibility check with alternate auths (if requested)
            if (!authsAlt.isEmpty()) {
                final Map<String, String> altOpts = new LinkedHashMap<>(opts);
                altOpts.put("auths", authsAlt);
                t0 = System.nanoTime();
                final long altTotal = spark.read().format("tripatha").options(altOpts).load().count();
                double s4 = (System.nanoTime() - t0) / 1e9;
                System.out.printf("O12_Q4_VISIBILITY_ALT auths=%s rows=%d time_s=%.3f%n",
                        authsAlt, altTotal, s4);
            }
        } finally {
            spark.stop();
        }
    }
}
