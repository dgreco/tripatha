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

import java.io.EOFException;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Dependency-free LZ4 block codec for temporary spill/bucket frames in {@link RocksBulkFileLoader}.
 *
 * <p>Frame wire layout:
 * <pre>
 *   [4-byte BE rawLen] [4-byte BE compLen] [payload bytes]
 * </pre>
 * When {@code compLen == 0}, the payload is stored uncompressed ({@code rawLen} bytes).
 * Otherwise, the payload is {@code compLen} bytes of standard LZ4 block data that decompresses
 * to {@code rawLen} bytes.
 */
final class FastLz4 {
    static final int HASH_LOG = 12;
    static final int HASH_SIZE = 1 << HASH_LOG;
    static final int FRAME_HEADER_BYTES = 8;

    private static final int MIN_MATCH = 4;
    private static final int LAST_LITERALS = 5;
    private static final int MF_LIMIT = 12;
    private static final int MAX_DISTANCE = 65535;
    private static final int HASH_MULT = -1640531535; // 2654435761U

    private static final VarHandle INT_BE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);

    private FastLz4() {
    }

    static int maxCompressedLength(final int rawLen) {
        return rawLen + (rawLen >>> 8) + 16;
    }

    /**
     * Encodes {@code raw[0..rawLen)} as a length-prefixed frame into {@code dst[0..]} (which must
     * be at least {@code FRAME_HEADER_BYTES + Math.max(rawLen, maxCompressedLength(rawLen))} bytes).
     *
     * @return total frame length in bytes written to {@code dst}
     */
    static int encodeFrame(final byte[] raw, final int rawLen, final byte[] dst, final int[] hashTable) {
        INT_BE.set(dst, 0, rawLen);
        if (rawLen <= 0) {
            INT_BE.set(dst, 4, 0);
            return FRAME_HEADER_BYTES;
        }
        final int compLen = compress(raw, rawLen, dst, FRAME_HEADER_BYTES, rawLen, hashTable);
        if (compLen > 0 && compLen < rawLen) {
            INT_BE.set(dst, 4, compLen);
            return FRAME_HEADER_BYTES + compLen;
        }
        INT_BE.set(dst, 4, 0);
        System.arraycopy(raw, 0, dst, FRAME_HEADER_BYTES, rawLen);
        return FRAME_HEADER_BYTES + rawLen;
    }

    /**
     * Compresses {@code src[0..srcLen)} into {@code dst[dstOff..dstOff + maxDstLen)} using LZ4
     * block encoding. Returns compressed length, or {@code -1} if output would reach {@code maxDstLen}.
     */
    static int compress(final byte[] src, final int srcLen, final byte[] dst, final int dstOff,
            final int maxDstLen, final int[] hashTable) {
        if (srcLen < MF_LIMIT) {
            return -1;
        }
        Arrays.fill(hashTable, -1);
        final int dstEnd = dstOff + maxDstLen;
        final int mflimit = srcLen - MF_LIMIT;
        final int matchLimit = srcLen - LAST_LITERALS;

        int s = 0;
        int anchor = 0;
        int d = dstOff;

        hashTable[hash4(src, 0)] = 0;
        s = 1;

        while (true) {
            int ref;
            int step = 1;
            int searchMatchNb = 1 << 6;
            while (true) {
                final int nextS = s + step;
                if (s > mflimit) {
                    return emitLastLiterals(src, anchor, srcLen - anchor, dst, d, dstEnd) - dstOff;
                }
                final int h = hash4(src, s);
                ref = hashTable[h];
                hashTable[h] = s;
                if (ref >= 0 && (s - ref) <= MAX_DISTANCE && readInt(src, ref) == readInt(src, s)) {
                    break;
                }
                s = nextS;
                step = (searchMatchNb++) >>> 6;
            }

            // Catch up backwards if possible
            while (s > anchor && ref > 0 && src[s - 1] == src[ref - 1]) {
                s--;
                ref--;
            }

            // Emit literals
            final int litLen = s - anchor;
            int tokenPos = d++;
            if (d + litLen + (litLen >>> 8) + 8 >= dstEnd) {
                return -1;
            }
            int token;
            if (litLen >= 15) {
                token = 15 << 4;
                int rem = litLen - 15;
                while (rem >= 255) {
                    dst[d++] = (byte) 255;
                    rem -= 255;
                }
                dst[d++] = (byte) rem;
            } else {
                token = litLen << 4;
            }
            if (litLen > 0) {
                System.arraycopy(src, anchor, dst, d, litLen);
                d += litLen;
            }

            // Encode match(es)
            while (true) {
                final int offset = s - ref;
                dst[d++] = (byte) offset;
                dst[d++] = (byte) (offset >>> 8);

                s += MIN_MATCH;
                ref += MIN_MATCH;
                final int matchStart = s;
                while (s < matchLimit && src[s] == src[ref]) {
                    s++;
                    ref++;
                }
                final int matchLen = s - matchStart;
                if (d + (matchLen >>> 8) + 6 >= dstEnd) {
                    return -1;
                }
                if (matchLen >= 15) {
                    dst[tokenPos] = (byte) (token | 15);
                    int rem = matchLen - 15;
                    while (rem >= 255) {
                        dst[d++] = (byte) 255;
                        rem -= 255;
                    }
                    dst[d++] = (byte) rem;
                } else {
                    dst[tokenPos] = (byte) (token | matchLen);
                }

                anchor = s;
                if (s > mflimit) {
                    final int end = emitLastLiterals(src, anchor, srcLen - anchor, dst, d, dstEnd);
                    return end < 0 ? -1 : end - dstOff;
                }
                hashTable[hash4(src, s - 2)] = s - 2;
                final int h = hash4(src, s);
                ref = hashTable[h];
                hashTable[h] = s;
                if (ref >= 0 && (s - ref) <= MAX_DISTANCE && readInt(src, ref) == readInt(src, s)) {
                    // Immediate next match with 0 literals
                    tokenPos = d++;
                    if (d + 8 >= dstEnd) {
                        return -1;
                    }
                    token = 0;
                    continue;
                }
                s++;
                break;
            }
        }
    }

    private static int emitLastLiterals(final byte[] src, final int anchor, final int litLen,
            final byte[] dst, int d, final int dstEnd) {
        if (d + 1 + (litLen >>> 8) + litLen >= dstEnd) {
            return -1;
        }
        if (litLen >= 15) {
            dst[d++] = (byte) (15 << 4);
            int rem = litLen - 15;
            while (rem >= 255) {
                dst[d++] = (byte) 255;
                rem -= 255;
            }
            dst[d++] = (byte) rem;
        } else {
            dst[d++] = (byte) (litLen << 4);
        }
        if (litLen > 0) {
            System.arraycopy(src, anchor, dst, d, litLen);
            d += litLen;
        }
        return d;
    }

    /**
     * Decompresses an LZ4 block from {@code src[srcOff..srcOff + srcLen)} into
     * {@code dst[dstOff..dstOff + expectedDstLen)}.
     */
    static void decompress(final byte[] src, final int srcOff, final int srcLen,
            final byte[] dst, final int dstOff, final int expectedDstLen) throws IOException {
        int s = srcOff;
        final int sEnd = srcOff + srcLen;
        int d = dstOff;
        final int dEnd = dstOff + expectedDstLen;

        while (s < sEnd) {
            final int token = src[s++] & 0xFF;
            int litLen = token >>> 4;
            if (litLen == 15) {
                int add;
                do {
                    if (s >= sEnd) {
                        throw new EOFException("Truncated LZ4 literal length");
                    }
                    add = src[s++] & 0xFF;
                    litLen += add;
                } while (add == 255);
            }
            if (s + litLen > sEnd || d + litLen > dEnd) {
                throw new IOException("Corrupt LZ4 literal run");
            }
            if (litLen > 0) {
                System.arraycopy(src, s, dst, d, litLen);
                s += litLen;
                d += litLen;
            }
            if (s >= sEnd) {
                break;
            }
            if (s + 2 > sEnd) {
                throw new EOFException("Truncated LZ4 match offset");
            }
            final int offset = (src[s++] & 0xFF) | ((src[s++] & 0xFF) << 8);
            if (offset <= 0 || d - offset < dstOff) {
                throw new IOException("Invalid LZ4 match offset: " + offset);
            }
            int matchLen = (token & 0x0F) + MIN_MATCH;
            if ((token & 0x0F) == 15) {
                int add;
                do {
                    if (s >= sEnd) {
                        throw new EOFException("Truncated LZ4 match length");
                    }
                    add = src[s++] & 0xFF;
                    matchLen += add;
                } while (add == 255);
            }
            if (d + matchLen > dEnd) {
                throw new IOException("Corrupt LZ4 match run");
            }
            int ref = d - offset;
            if (offset >= matchLen) {
                System.arraycopy(dst, ref, dst, d, matchLen);
                d += matchLen;
            } else {
                for (int i = 0; i < matchLen; i++) {
                    dst[d++] = dst[ref++];
                }
            }
        }
        if (d != dEnd) {
            throw new IOException("LZ4 decompressed length mismatch: expected " + expectedDstLen + ", got " + (d - dstOff));
        }
    }

    private static int readInt(final byte[] b, final int off) {
        return (int) INT_BE.get(b, off);
    }

    private static int hash4(final byte[] b, final int off) {
        return (readInt(b, off) * HASH_MULT) >>> (32 - HASH_LOG);
    }
}
