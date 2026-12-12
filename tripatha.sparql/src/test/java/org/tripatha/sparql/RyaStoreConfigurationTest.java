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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.tripatha.store.spi.Store;
import org.tripatha.store.spi.StoreAccess;

class RyaStoreConfigurationTest {
    private final Store store = mock(Store.class);
    private final StoreAccess access = mock(StoreAccess.class);
    private final List<String> labels = List.of("A");

    RyaStoreConfigurationTest() {
        when(store.access()).thenReturn(access);
    }

    @Test
    void readsIdentityBeforeClosingARefusedStore() {
        when(access.unreadableLabels(labels)).thenReturn(labels);
        when(access.whoami()).thenReturn("operator");
        final var error = assertThrows(IllegalStateException.class, () -> RyaStoreConfiguration.checkAccess(store, "hbase", labels));
        assertTrue(error.getMessage().contains("operator"));
        final var order = inOrder(access, store);
        order.verify(access).whoami();
        order.verify(store).close();
    }

    @Test
    void keepsTheOriginalFailureIfClosingAlsoFails() {
        final var probe = new IllegalStateException("probe");
        when(access.unreadableLabels(labels)).thenThrow(probe);
        doThrow(new IllegalStateException("close")).when(store).close();
        assertSame(probe, assertThrows(IllegalStateException.class, () -> RyaStoreConfiguration.checkAccess(store, "hbase", labels)));
        assertEquals("close", probe.getSuppressed()[0].getMessage());
        verify(store).close();
    }

    @Test
    void handsAnAcceptedStoreToSpring() {
        assertSame(store, RyaStoreConfiguration.checkAccess(store, "hbase", labels));
        verify(store, never()).close();
    }
}
