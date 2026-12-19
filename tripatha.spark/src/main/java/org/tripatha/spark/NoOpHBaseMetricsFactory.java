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
package org.tripatha.spark;

import org.apache.hadoop.hbase.io.MetricsIOSource;
import org.apache.hadoop.hbase.io.MetricsIOWrapper;
import org.apache.hadoop.hbase.regionserver.MetricsHeapMemoryManagerSource;
import org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource;
import org.apache.hadoop.hbase.regionserver.MetricsRegionServerSourceFactory;
import org.apache.hadoop.hbase.regionserver.MetricsRegionServerWrapper;
import org.apache.hadoop.hbase.regionserver.MetricsRegionSource;
import org.apache.hadoop.hbase.regionserver.MetricsRegionWrapper;
import org.apache.hadoop.hbase.regionserver.MetricsTableAggregateSource;
import org.apache.hadoop.hbase.regionserver.MetricsTableSource;
import org.apache.hadoop.hbase.regionserver.MetricsTableWrapperAggregate;
import org.apache.hadoop.hbase.regionserver.MetricsUserAggregateSource;
import org.apache.hadoop.hbase.regionserver.MetricsUserSource;

/**
 * No-op {@link MetricsRegionServerSourceFactory} registered in the shaded {@code tripatha.spark}
 * job jar so HBase's {@code HFile} writer does not load {@code hbase-hadoop2-compat}'s
 * {@code DynamicMetricsRegistry} on Spark executors.
 *
 * <p>Spark loads the job jar in a child {@code MutableURLClassLoader}, while Hadoop's
 * {@code org.apache.hadoop.metrics2.lib.MetricsInfoImpl} (package-private) lives in Spark's parent
 * classloader. {@code hbase-hadoop2-compat}'s {@code org.apache.hadoop.metrics2.lib.DynamicMetricsRegistry}
 * fails with {@link IllegalAccessError} across that split package boundary on the first HFile
 * block write. Spark executors only write offline HFiles and never expose RegionServer JMX metrics.
 */
public final class NoOpHBaseMetricsFactory implements MetricsRegionServerSourceFactory {
    private static final MetricsIOSource NO_OP_IO = new MetricsIOSource() {
        @Override
        public void init() {
        }

        @Override
        public void setGauge(final String gaugeName, final long value) {
        }

        @Override
        public void incGauge(final String gaugeName, final long delta) {
        }

        @Override
        public void decGauge(final String gaugeName, final long delta) {
        }

        @Override
        public void removeMetric(final String key) {
        }

        @Override
        public void incCounters(final String counterName, final long delta) {
        }

        @Override
        public void updateHistogram(final String name, final long value) {
        }

        @Override
        public String getMetricsContext() {
            return METRICS_CONTEXT;
        }

        @Override
        public String getMetricsDescription() {
            return METRICS_DESCRIPTION;
        }

        @Override
        public String getMetricsJmxContext() {
            return METRICS_JMX_CONTEXT;
        }

        @Override
        public String getMetricsName() {
            return METRICS_NAME;
        }

        @Override
        public void updateFsReadTime(final long t) {
        }

        @Override
        public void updateFsPReadTime(final long t) {
        }

        @Override
        public void updateFsWriteTime(final long t) {
        }

        @Override
        public void incrSlowFsRead() {
        }
    };

    @Override
    public MetricsIOSource createIO(final MetricsIOWrapper wrapper) {
        return NO_OP_IO;
    }

    @Override
    public MetricsRegionServerSource createServer(final MetricsRegionServerWrapper regionServerWrapper) {
        throw new UnsupportedOperationException("RegionServer metrics are not used on Spark executors");
    }

    @Override
    public MetricsRegionSource createRegion(final MetricsRegionWrapper wrapper) {
        throw new UnsupportedOperationException("Region metrics are not used on Spark executors");
    }

    @Override
    public MetricsUserSource createUser(final String shortUserName) {
        throw new UnsupportedOperationException("User metrics are not used on Spark executors");
    }

    @Override
    public MetricsUserAggregateSource getUserAggregate() {
        throw new UnsupportedOperationException("User aggregate metrics are not used on Spark executors");
    }

    @Override
    public MetricsTableSource createTable(final String table, final MetricsTableWrapperAggregate wrapper) {
        throw new UnsupportedOperationException("Table metrics are not used on Spark executors");
    }

    @Override
    public MetricsTableAggregateSource getTableAggregate() {
        throw new UnsupportedOperationException("Table aggregate metrics are not used on Spark executors");
    }

    @Override
    public MetricsHeapMemoryManagerSource getHeapMemoryManager() {
        throw new UnsupportedOperationException("Heap memory manager metrics are not used on Spark executors");
    }
}
