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

import java.util.List;
import java.util.stream.Stream;

import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

/** Verifies that a batch scan covers every row once, whatever the list of regions looks like. */
public class HBaseBatchScanTest {

    private static HRegionLocation region(final String start, final String end) {
        return new HRegionLocation(RegionInfoBuilder.newBuilder(TableName.valueOf("t"))
                .setStartKey(Bytes.toBytes(start)).setEndKey(Bytes.toBytes(end)).build(),
                ServerName.valueOf("rs", 16020, 1L));
    }

    private static List<String> keys(final HRegionLocation... regions) {
        return HBaseBatchScan.startKeys(List.of(regions)).stream().map(Bytes::toString).toList();
    }

    @Test
    public void dividesTheTableAtItsRegions() {
        assertEquals(List.of("", "g", "p"), keys(region("", "g"), region("g", "p"), region("p", "")));
    }

    @Test
    public void leavesOutNoRowsWhenARegionIsMissing() {
        // Each part runs to the next key, so the one before a missing region holds its rows too.
        assertEquals(List.of("", "p"), keys(region("", "g"), region("p", "")));
        assertEquals(List.of("", "g"), keys(region("g", "p")));
        assertEquals(List.of(""), keys());
    }

    @Test
    public void readsNoRowTwiceWhenARegionIsListedWithItsDaughters() {
        assertEquals(List.of("", "g", "k", "p"),
                keys(region("", "g"), region("g", "p"), region("g", "k"), region("k", "p"), region("p", "")));
    }

    @Test
    public void ordersKeysAsUnsignedBytes() {
        final byte[] high = { (byte) 0xC3 };
        final List<byte[]> keys = HBaseBatchScan.startKeys(Stream.of(high, Bytes.toBytes("a"))
                .map(k -> new HRegionLocation(RegionInfoBuilder.newBuilder(TableName.valueOf("t")).setStartKey(k).build(), null))
                .toList());
        assertEquals("a", Bytes.toString(keys.get(1)));
        assertEquals(high[0], keys.get(2)[0]);
    }
}
