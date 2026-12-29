package org.tripatha.sparql;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import org.tripatha.rdftriplestore.RdfCloudTripleStore;
import org.tripatha.rdftriplestore.RyaSailFactory;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.Stores;

/** Wires the store of the configured backend ({@code tripatha.backend}) and the Tripatha repository on it. */
@Configuration(proxyBeanMethods = false)
public class RyaStoreConfiguration {

    /**
     * The store, opened through the backend's {@link org.tripatha.store.spi.StoreProvider}: the
     * endpoint itself depends on no backend, so one can be left out of a build. Its operations
     * report to the request's trace, if any.
     */
    @Bean(destroyMethod = "close")
    Store ryaStore(final RyaProperties props) {
        final String backend = props.backend();
        final Properties settings = switch (backend) {
            case "accumulo" -> accumuloSettings(props);
            case "hbase" -> hbaseSettings(props);
            case "rocksdb" -> rocksdbSettings(props);
            default -> throw new IllegalStateException("tripatha.backend must be accumulo, hbase or rocksdb, not " + props.backend());
        };
        final Store store;
        try {
            store = Stores.open(backend, settings);
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException("Can't open the " + backend + " store: " + e.getMessage(), e);
        }
        return checkAccess(store, backend, props.sparql().authorizations());
    }

    /** Spring only takes ownership once the bean factory method returns successfully. */
    static Store checkAccess(final Store store, final String backend, final List<String> authorizations) {
        try {
            final var access = store.access();
            final List<String> unreadable = access.unreadableLabels(authorizations);
            if (!unreadable.isEmpty()) {
                throw new IllegalStateException("tripatha.sparql.authorizations names labels that " + access.whoami()
                        + " can't read on " + backend + ": " + unreadable + ". Register and grant them with the loader's labels "
                        + "command (it also writes the canaries this check reads).");
            }
            return store;
        } catch (final RuntimeException | Error failure) {
            try {
                store.close();
            } catch (final RuntimeException | Error closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    // The keys below are those of each backend's StoreProvider. They are spelled out here, not
    // taken from the providers' constants, so that this class compiles without the backends.

    static Properties accumuloSettings(final RyaProperties props) {
        final RyaProperties.Accumulo acc = props.accumulo();
        final Properties settings = new Properties();
        // The file may leave the password out; tripatha.accumulo.password (TRIPATHA_ACCUMULO_PASSWORD) fills it in.
        set(settings, "accumulo.password", acc.password());
        set(settings, "accumulo.scan-consistency", acc.scanConsistency());
        if (StringUtils.hasText(acc.clientProperties())) {
            settings.setProperty("accumulo.client-properties", acc.clientProperties());
            return settings;
        }
        settings.setProperty("accumulo.instance", acc.instance());
        settings.setProperty("accumulo.zookeepers", acc.zookeepers());
        settings.setProperty("accumulo.user", acc.user());
        return settings;
    }

    private static Properties hbaseSettings(final RyaProperties props) {
        final RyaProperties.HBase hb = props.hbase();
        final Properties settings = new Properties();
        settings.setProperty("hbase.site", String.join(",", hb.site()));
        for (final Map.Entry<String, String> e : hb.conf().entrySet()) {
            settings.setProperty("hbase.conf." + e.getKey(), e.getValue());
        }
        settings.setProperty("hbase.labels-table", hb.labelsTable());
        settings.setProperty("hbase.counters", hb.counters());
        set(settings, "hbase.counters.jar", hb.countersJar());
        set(settings, "hbase.user", hb.user());
        return settings;
    }

    static Properties rocksdbSettings(final RyaProperties props) {
        final Properties settings = new Properties();
        settings.setProperty("rocksdb.path", props.rocksdb().path());
        if (props.rocksdb().blockCacheMb() != null) {
            settings.setProperty("rocksdb.block-cache-mb", Integer.toString(props.rocksdb().blockCacheMb()));
        }
        return settings;
    }

    private static void set(final Properties settings, final String key, final String value) {
        if (StringUtils.hasText(value)) {
            settings.setProperty(key, value);
        }
    }

    @Bean
    StoreRdfConfiguration ryaConfiguration(final RyaProperties props) {
        final StoreRdfConfiguration conf = new StoreRdfConfiguration();
        conf.setTablePrefix(props.tablePrefix());
        conf.setInfer(props.inference());
        conf.setUseStats(props.stats());
        conf.setMaintainStats(props.stats());
        if ("accumulo".equals(props.backend()) && props.accumulo().scannerThreads() != null) {
            conf.setNumThreads(props.accumulo().scannerThreads());
        }
        conf.setJoinBatchSize(props.joinBatchSize());
        conf.setJoinEntityPrefetch(props.entityPrefetch());
        conf.setJoinCostBasedPrefetch(props.costBasedPrefetch());
        conf.setJoinCountUnused(props.joinCountUnused());
        if (props.joinMergeRatio() != null) {
            conf.setJoinMergeRatio(props.joinMergeRatio());
        }
        if (props.joinMergeSlices() != null) {
            conf.setJoinMergeSlices(props.joinMergeSlices());
        }
        if (props.joinLookupThreads() != null) {
            conf.setJoinLookupThreads(props.joinLookupThreads());
        }
        if (props.joinPrefetchAhead() != null) {
            conf.setJoinPrefetchAhead(props.joinPrefetchAhead());
        }
        if (props.joinMergeSingle() != null) {
            conf.setJoinMergeSingle(props.joinMergeSingle());
        }
        conf.setTextIndex(props.textIndex());
        conf.setTextIndexPredicates(props.textIndexPredicates());
        conf.setGeoIndex(props.geoIndex());
        conf.setEntityIndex(props.entityIndex());
        if (props.entityIndexShards() != null) {
            conf.setEntityIndexShards(props.entityIndexShards());
        }
        conf.setEntityIndexServers(props.entityIndexServers());
        conf.setRebuildIndexes(props.rebuildIndexes());
        if (props.tx() != null) {
            conf.setTxEnabled(props.tx().enabled());
            conf.setTxJournal(props.tx().journal());
            conf.setTxLocking(props.tx().locking());
            conf.setTxMaxBuffer(props.tx().maxBuffer());
            conf.setTxLockLeaseMs(props.tx().lockLease().toMillis());
            conf.setTxMaxSubjectLocks(props.tx().maxSubjectLocks());
            conf.setTxRecoveryIntervalMs(props.tx().recoveryInterval().toMillis());
            conf.setTxConsistentReads(props.tx().consistentReads());
            conf.setTxConsistentReadRetries(props.tx().consistentReadRetries());
            conf.setTxConsistentReadWaitMs(props.tx().consistentReadWait().toMillis());
            conf.setTxConsistentReadMaxRows(props.tx().consistentReadMaxRows());
        }
        conf.setAuths(props.sparql().authorizations().toArray(new String[0]));
        if (StringUtils.hasText(props.sparql().defaultVisibility())) {
            conf.setCv(props.sparql().defaultVisibility());
        }
        return conf;
    }

    @Bean(initMethod = "init", destroyMethod = "shutDown")
    SailRepository ryaRepository(final Store store, final StoreRdfConfiguration conf, final RyaProperties props) {
        final RdfCloudTripleStore<StoreRdfConfiguration> sail = RyaSailFactory.createSail(store, conf);
        sail.setFederatedServiceResolver(new SafeFederatedServiceResolver(props.sparql()));
        if (sail.getInferenceEngine() != null) {
            sail.getInferenceEngine().setRefreshGraphSchedule(props.inferenceRefresh().toMillis());
        }
        return new SailRepository(sail);
    }
}
