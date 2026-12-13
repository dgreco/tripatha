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
package org.tripatha.test.accumulo;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;

import org.tripatha.accumulo.AccumuloStore;
import org.tripatha.store.spi.Store;
import org.tripatha.test.TestBackend;

/** The shared {@link MiniAccumuloSingleton} cluster; tests run as its root user. */
public final class AccumuloTestBackend implements TestBackend {

    @Override
    public String id() {
        return "accumulo";
    }

    @Override
    public void stopCluster() {
        MiniAccumuloSingleton.stop();
    }

    /** A new root client on the shared cluster; the caller closes it. */
    public static AccumuloClient newClient() {
        return Accumulo.newClient().from(MiniAccumuloSingleton.getClientProperties()).build();
    }

    @Override
    public Store openStore() {
        return AccumuloStore.owning(newClient());
    }

    @Override
    public void grantLabels(final String... labels) {
        try (AccumuloClient client = newClient()) {
            AccumuloStore.wrap(client).access().grantLabels(MiniAccumuloSingleton.ROOT_USER, Arrays.asList(labels));
        }
    }

    @Override
    public List<String> labels() {
        try (AccumuloClient client = newClient()) {
            final List<String> out = new ArrayList<>();
            for (final byte[] a : client.securityOperations().getUserAuthorizations(MiniAccumuloSingleton.ROOT_USER)
                    .getAuthorizations()) {
                out.add(new String(a, StandardCharsets.UTF_8));
            }
            return out;
        } catch (final Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public Properties storeSettings() {
        try {
            final java.nio.file.Path file = java.nio.file.Files.createTempFile("tripatha-accumulo-client", ".properties");
            file.toFile().deleteOnExit();
            try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(file)) {
                MiniAccumuloSingleton.getClientProperties().store(out, null);
            }
            final Properties settings = new Properties();
            settings.setProperty(org.tripatha.accumulo.AccumuloStoreProvider.CLIENT_PROPERTIES, file.toString());
            return settings;
        } catch (final java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public Map<String, String> endpointProperties() {
        final var cluster = MiniAccumuloSingleton.getCluster();
        return Map.of("tripatha.backend", "accumulo",
                "tripatha.accumulo.instance", cluster.getInstanceName(),
                "tripatha.accumulo.zookeepers", cluster.getZooKeepers(),
                "tripatha.accumulo.user", MiniAccumuloSingleton.ROOT_USER,
                "tripatha.accumulo.password", MiniAccumuloSingleton.ROOT_PASSWORD);
    }

    @Override
    public void compact(final String table) {
        try (AccumuloClient client = newClient()) {
            client.tableOperations().compact(table, null, null, true, true);
        } catch (final Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void deleteTables(final String prefix) {
        try (AccumuloClient client = newClient()) {
            for (final String table : client.tableOperations().list()) {
                if (table.startsWith(prefix)) {
                    client.tableOperations().delete(table);
                }
            }
        } catch (final Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
