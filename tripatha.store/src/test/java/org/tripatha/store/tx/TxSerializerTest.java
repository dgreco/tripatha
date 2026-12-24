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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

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

    @Test
    void roundTripsV2CoordinationMetadataAndDecodesLegacyV1() throws Exception {
        final RyaIRI g1 = new RyaIRI("urn:g1");
        final RyaStatement add = new RyaStatement(new RyaIRI("urn:s"), new RyaIRI("urn:p"),
                new RyaType(XSD.STRING, "v"), g1, null, null, null, 77L);
        final String scopeG1 = TxLockManager.graphScope(g1, "");
        final TxBatch v2 = new TxBatch("tx-v2", "PUBLIC", List.of(new TxBatch.Add(add)))
                .withCoordination(List.of(scopeG1), List.of(scopeG1), Map.of(scopeG1, 3L));

        final TxBatch decoded = TxSerializer.deserialize(TxSerializer.serialize(v2));
        assertEquals(List.of(scopeG1), decoded.lockScopes());
        assertEquals(List.of(scopeG1), decoded.bumpScopes());
        assertEquals(Map.of(scopeG1, 3L), decoded.preCommitVersions());
        assertEquals(Set.of(scopeG1), decoded.effectiveLockScopes());
        assertEquals(Set.of(scopeG1), decoded.effectiveBumpScopes());

        // Construct a legacy v1 payload (no trailing scope/version sections) and verify fallback inference.
        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(baos)) {
            out.writeByte(1); // FORMAT_VERSION_V1
            final byte[] idBytes = "tx-v1".getBytes(StandardCharsets.UTF_8);
            out.writeInt(idBytes.length);
            out.write(idBytes);
            out.writeInt(0); // auths ""
            out.writeInt(1); // 1 Clear entry on g1
            out.writeByte(3); // TAG_CLEAR
            out.writeInt(1);
            final byte[] gBytes = g1.getData().getBytes(StandardCharsets.UTF_8);
            out.writeInt(gBytes.length);
            out.write(gBytes);
        }
        final TxBatch decodedV1 = TxSerializer.deserialize(baos.toByteArray());
        assertEquals("tx-v1", decodedV1.txId());
        assertTrue(decodedV1.lockScopes().isEmpty());
        assertTrue(decodedV1.preCommitVersions().isEmpty());
        assertEquals(Set.of(scopeG1), decodedV1.effectiveLockScopes());
        assertEquals(Set.of(scopeG1, TxLockManager.anyWriteScope("")), decodedV1.effectiveBumpScopes());
    }

    @Test
    void scopeOverlapRespectsWildcardsModesAndVisibilities() {
        final String g1 = TxLockManager.graphScope(new RyaIRI("urn:g1"), "");
        final String g2 = TxLockManager.graphScope(new RyaIRI("urn:g2"), "");
        final String s1 = TxLockManager.subjectScope(new RyaIRI("urn:alice"), "");
        final String s2 = TxLockManager.subjectScope(new RyaIRI("urn:bob"), "");
        final String all = TxLockManager.allGraphsScope("");
        final String g1TenantA = TxLockManager.graphScope(new RyaIRI("urn:g1"), "TENANT_A");
        final String allTenantA = TxLockManager.allGraphsScope("TENANT_A");

        assertTrue(TxLockManager.scopesOverlap(g1, g1));
        assertFalse(TxLockManager.scopesOverlap(g1, g2));
        assertFalse(TxLockManager.scopesOverlap(s1, s2));
        assertTrue(TxLockManager.scopesOverlap(all, g1));
        assertTrue(TxLockManager.scopesOverlap(g1, all));
        assertTrue(TxLockManager.scopesOverlap(all, s1));
        assertTrue(TxLockManager.scopesOverlap(g1, s1));
        assertFalse(TxLockManager.scopesOverlap(g1, g1TenantA));
        assertFalse(TxLockManager.scopesOverlap(all, g1TenantA));
        assertTrue(TxLockManager.scopesOverlap(allTenantA, g1TenantA));
    }

    @Test
    void aHeadKeepsEverythingButTheOperations() {
        final RyaStatement add = new RyaStatement(new RyaIRI("urn:s1"), new RyaIRI("urn:p1"),
                new RyaType(XSD.STRING, "v"), new RyaIRI("urn:g1"), null, null, null, 5L);
        final TxBatch batch = new TxBatch("tx-head", "A,B",
                List.of(new TxBatch.Clear(List.of(new RyaIRI("urn:g1"))), new TxBatch.Add(add)),
                List.of("g:\u0001urn:g1"), List.of("g:\u0001urn:g1", "any:"), java.util.Map.of("g:\u0001urn:g1", 7L));

        final byte[] encoded = TxSerializer.serializeHead(batch);
        assertTrue(TxSerializer.isKnownFormatVersion(encoded));
        assertTrue(TxSerializer.isHead(encoded));
        assertFalse(TxSerializer.isHead(TxSerializer.serialize(batch)));
        assertTrue(encoded.length < TxSerializer.serialize(batch).length);

        final TxSerializer.Head head = TxSerializer.deserializeHead(encoded);
        assertEquals(2, head.operations());
        assertEquals("tx-head", head.batch().txId());
        assertEquals("A,B", head.batch().auths());
        assertTrue(head.batch().entries().isEmpty());
        assertEquals(batch.lockScopes(), head.batch().lockScopes());
        assertEquals(batch.bumpScopes(), head.batch().bumpScopes());
        assertEquals(batch.preCommitVersions(), head.batch().preCommitVersions());

        // Never read as a batch: it would be a commit that changes nothing.
        assertThrows(org.tripatha.api.persist.RyaDAOException.class, () -> TxSerializer.deserialize(encoded));
        assertThrows(org.tripatha.api.persist.RyaDAOException.class,
                () -> TxSerializer.deserializeHead(TxSerializer.serialize(batch)));
    }
}
