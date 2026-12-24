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
package org.tripatha.rocksdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.junit.jupiter.api.Test;

class FastLz4Test {

    @Test
    void compressesAndRoundTripsRepetitiveRdfKeys() throws Exception {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 600; i++) {
            sb.append("http://db.uwaterloo.ca/~galuc/wsdbm/Product").append(i)
                    .append("\u0000http://schema.org/description\u0000")
                    .append("Sample product description number ").append(i).append('\n');
        }
        final byte[] raw = sb.toString().getBytes(StandardCharsets.UTF_8);
        final byte[] frame = new byte[FastLz4.FRAME_HEADER_BYTES + FastLz4.maxCompressedLength(raw.length)];
        final int[] hash = new int[FastLz4.HASH_SIZE];

        final int frameLen = FastLz4.encodeFrame(raw, raw.length, frame, hash);
        assertTrue(frameLen < raw.length / 2, "expected >2x compression, got " + frameLen + " vs " + raw.length);

        final int compLen = ((frame[4] & 0xFF) << 24) | ((frame[5] & 0xFF) << 16)
                | ((frame[6] & 0xFF) << 8) | (frame[7] & 0xFF);
        assertTrue(compLen > 0);
        final byte[] out = new byte[raw.length];
        FastLz4.decompress(frame, FastLz4.FRAME_HEADER_BYTES, compLen, out, 0, raw.length);
        assertArrayEquals(raw, out);
    }

    @Test
    void fallsBackToRawFrameForIncompressibleAndTinyInputs() throws Exception {
        final Random rng = new Random(42L);
        final byte[] random = new byte[4096];
        rng.nextBytes(random);
        final byte[] frame = new byte[FastLz4.FRAME_HEADER_BYTES + FastLz4.maxCompressedLength(random.length)];
        final int[] hash = new int[FastLz4.HASH_SIZE];

        final int frameLen = FastLz4.encodeFrame(random, random.length, frame, hash);
        final int compLen = ((frame[4] & 0xFF) << 24) | ((frame[5] & 0xFF) << 16)
                | ((frame[6] & 0xFF) << 8) | (frame[7] & 0xFF);
        if (compLen == 0) {
            final byte[] out = new byte[random.length];
            System.arraycopy(frame, FastLz4.FRAME_HEADER_BYTES, out, 0, random.length);
            assertArrayEquals(random, out);
        } else {
            final byte[] out = new byte[random.length];
            FastLz4.decompress(frame, FastLz4.FRAME_HEADER_BYTES, compLen, out, 0, random.length);
            assertArrayEquals(random, out);
        }

        // Tiny input
        final byte[] tiny = "abc".getBytes(StandardCharsets.UTF_8);
        final int tinyLen = FastLz4.encodeFrame(tiny, tiny.length, frame, hash);
        assertTrue(tinyLen == FastLz4.FRAME_HEADER_BYTES + tiny.length);
    }
}
