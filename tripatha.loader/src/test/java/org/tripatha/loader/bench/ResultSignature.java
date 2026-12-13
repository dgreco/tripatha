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
package org.tripatha.loader.bench;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.rio.helpers.NTriplesUtil;

/** A streaming multiset fingerprint for the generated SELECTs. Keep no rows, even at cluster scale. */
record ResultSignature(long rows, String digest) {
    static ResultSignature read(final TupleQueryResult result) {
        final List<String> names = result.getBindingNames();
        final MessageDigest row = sha256();
        final byte[] sum = new byte[row.getDigestLength()];
        long rows = 0;
        while (result.hasNext()) {
            final BindingSet bindings = result.next();
            for (final String name : names) {
                final Value value = bindings.getValue(name);
                // No RDF term has an empty N-Triples representation, including the empty literal.
                field(row, value == null ? "" : NTriplesUtil.toNTriplesString(value));
            }
            add(sum, row.digest());
            rows++;
        }
        final MessageDigest whole = sha256();
        for (final String name : names) {
            field(whole, name);
        }
        field(whole, Long.toString(rows));
        return new ResultSignature(rows, HexFormat.of().formatHex(whole.digest(sum)));
    }

    static String queryDigest(final String text) {
        return HexFormat.of().formatHex(sha256().digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    /** Sum row hashes modulo 2^256. Order is immaterial and repeated rows contribute repeatedly. */
    private static void add(final byte[] sum, final byte[] hash) {
        int carry = 0;
        for (int i = sum.length - 1; i >= 0; i--) {
            final int value = Byte.toUnsignedInt(sum[i]) + Byte.toUnsignedInt(hash[i]) + carry;
            sum[i] = (byte) value;
            carry = value >>> 8;
        }
    }

    private static void field(final MessageDigest digest, final String text) {
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        for (int shift = 24; shift >= 0; shift -= 8) {
            digest.update((byte) (bytes.length >>> shift));
        }
        digest.update(bytes);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
