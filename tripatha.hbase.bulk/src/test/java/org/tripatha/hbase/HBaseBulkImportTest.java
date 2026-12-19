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
package org.tripatha.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

class HBaseBulkImportTest {
    @Test
    void raisesLowOrDefaultTimeoutsToBulkFloorWithoutMutatingBase() {
        final Configuration base = new Configuration(false);
        base.setLong("hbase.rpc.timeout", 60_000L);
        final Configuration bulk = HBaseBulkImport.bulkLoadConfiguration(base);

        assertEquals(HBaseBulkImport.MIN_BULK_TIMEOUT_MS, bulk.getLong("hbase.rpc.timeout", 0L));
        assertEquals(HBaseBulkImport.MIN_BULK_TIMEOUT_MS, bulk.getLong("hbase.client.operation.timeout", 0L));
        assertEquals(60_000L, base.getLong("hbase.rpc.timeout", 0L));
        assertEquals(0L, base.getLong("hbase.client.operation.timeout", 0L));
    }

    @Test
    void preservesCallerConfiguredHigherTimeouts() {
        final Configuration base = new Configuration(false);
        base.setLong("hbase.rpc.timeout", 1_200_000L);
        base.setLong("hbase.client.operation.timeout", 900_000L);
        final Configuration bulk = HBaseBulkImport.bulkLoadConfiguration(base);

        assertEquals(1_200_000L, bulk.getLong("hbase.rpc.timeout", 0L));
        assertEquals(900_000L, bulk.getLong("hbase.client.operation.timeout", 0L));
    }
}
