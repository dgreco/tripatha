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
package org.tripatha.store.tx;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Test;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaTripleTerm;
import org.tripatha.api.domain.RyaType;

class TxSerializerTest {

    @Test
    void roundTripsAddsDeletesClearsAndRdf12Values() {
        final RyaIRI s = new RyaIRI("urn:s1");
        final RyaIRI p = new RyaIRI("urn:p1");
        final RyaIRI g = new RyaIRI("urn:g1");
        final RyaTripleTerm tt = new RyaTripleTerm(new RyaIRI("urn:a"), new RyaIRI("urn:b"),
                new RyaType(XSD.DATETIME, "2026-01-01T00:00:00+02:00"));
        final RyaStatement add1 = new RyaStatement(s, p, tt, g, "q1",
                "PUBLIC&TENANT_A".getBytes(StandardCharsets.UTF_8), new byte[] {1, 2, 3}, 123456789L);
        final RyaStatement add2 = new RyaStatement(s, p,
                new RyaType(XSD.STRING, "hello\u0000world\u0001!"), null, null, null, null, 123456790L);
        final RyaStatement del1 = new RyaStatement(s, p,
                new RyaType(RDF.DIRLANGSTRING, "مرحبا\u0003ar--rtl"), g, null,
                "PUBLIC".getBytes(StandardCharsets.UTF_8), new byte[0], 111L);

        final TxBatch original = new TxBatch("tx-42", "PUBLIC,TENANT_A", List.of(
                new TxBatch.Clear(Arrays.asList(null, g)),
                new TxBatch.Add(add1),
                new TxBatch.Add(add2),
                new TxBatch.Delete(del1),
                new TxBatch.Clear(List.of())));

        final byte[] encoded = TxSerializer.serialize(original);
        final TxBatch decoded = TxSerializer.deserialize(encoded);

        assertEquals("tx-42", decoded.txId());
        assertEquals("PUBLIC,TENANT_A", decoded.auths());
        assertEquals(5, decoded.entries().size());

        final TxBatch.Clear c1 = (TxBatch.Clear) decoded.entries().get(0);
        assertEquals(2, c1.graphs().size());
        assertNull(c1.graphs().get(0));
        assertEquals(g, c1.graphs().get(1));

        final RyaStatement decAdd1 = ((TxBatch.Add) decoded.entries().get(1)).statement();
        assertEquals(s, decAdd1.getSubject());
        assertEquals(p, decAdd1.getPredicate());
        assertEquals(tt, decAdd1.getObject());
        assertEquals(g, decAdd1.getContext());
        assertEquals("q1", decAdd1.getQualifer());
        assertArrayEquals("PUBLIC&TENANT_A".getBytes(StandardCharsets.UTF_8), decAdd1.getColumnVisibility());
        assertArrayEquals(new byte[] {1, 2, 3}, decAdd1.getValue());
        assertEquals(123456789L, decAdd1.getTimestamp());

        final RyaStatement decAdd2 = ((TxBatch.Add) decoded.entries().get(2)).statement();
        assertEquals("hello\u0000world\u0001!", decAdd2.getObject().getData());
        assertNull(decAdd2.getContext());
        assertNull(decAdd2.getColumnVisibility());
        assertEquals(123456790L, decAdd2.getTimestamp());

        final RyaStatement decDel1 = ((TxBatch.Delete) decoded.entries().get(3)).statement();
        assertEquals(del1.getObject(), decDel1.getObject());
        assertEquals(111L, decDel1.getTimestamp());

        final TxBatch.Clear c2 = (TxBatch.Clear) decoded.entries().get(4);
        assertEquals(0, c2.graphs().size());
    }
}
