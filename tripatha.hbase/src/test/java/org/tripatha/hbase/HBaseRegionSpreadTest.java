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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

/** Verifies {@link HBaseStore#planRegionMoves} spreads newly split regions across servers. */
public class HBaseRegionSpreadTest {

    private static List<ServerName> servers(final int n) {
        final List<ServerName> out = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            out.add(ServerName.valueOf("rs-" + i, 16020, 1000L + i));
        }
        return out;
    }

    private static HRegionLocation loc(final int idx, final ServerName server) {
        final RegionInfo info = RegionInfoBuilder.newBuilder(TableName.valueOf("t"))
                .setStartKey(idx == 0 ? new byte[0] : Bytes.toBytes(String.format("%04d", idx)))
                .setEndKey(Bytes.toBytes(String.format("%04d", idx + 1)))
                .setRegionId(100L + idx)
                .build();
        return new HRegionLocation(info, server);
    }

    @Test
    public void spreadsAllRegionsOffSingleServer() {
        final List<ServerName> servers = servers(8);
        final List<HRegionLocation> locations = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            locations.add(loc(i, servers.get(0)));
        }
        final List<HBaseStore.RegionMove> moves = HBaseStore.planRegionMoves(locations, servers);
        assertEquals(28, moves.size());
        final Map<ServerName, Integer> counts = new HashMap<>();
        counts.put(servers.get(0), 4);
        for (final HBaseStore.RegionMove m : moves) {
            counts.merge(m.destination(), 1, Integer::sum);
        }
        for (final ServerName s : servers) {
            assertEquals(4, counts.get(s), "server " + s);
        }
    }

    @Test
    public void noMovesWhenAlreadyBalancedOrSingleServer() {
        final List<ServerName> servers = servers(4);
        final List<HRegionLocation> balanced = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            balanced.add(loc(i, servers.get(i % 4)));
        }
        assertTrue(HBaseStore.planRegionMoves(balanced, servers).isEmpty());
        assertTrue(HBaseStore.planRegionMoves(balanced, servers.subList(0, 1)).isEmpty());
    }

    @Test
    public void encodeSplitKeysFiltersEmptyAndSorts() {
        final java.util.SortedSet<byte[]> splits = new java.util.TreeSet<>(java.util.Arrays::compareUnsigned);
        splits.add(new byte[0]);
        splits.add(Bytes.toBytes("b"));
        splits.add(Bytes.toBytes("a"));
        final byte[][] encoded = HBaseStore.encodeSplitKeys(splits);
        assertEquals(2, encoded.length);
        assertEquals("a", Bytes.toString(encoded[0]));
        assertEquals("b", Bytes.toString(encoded[1]));
    }
}
