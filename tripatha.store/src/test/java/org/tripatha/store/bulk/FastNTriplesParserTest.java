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
package org.tripatha.store.bulk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XMLSchema;
import org.junit.jupiter.api.Test;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaSchema;
import org.tripatha.api.domain.RyaStatement;

class FastNTriplesParserTest {

    @Test
    void parsesIrisLiteralsLanguagesDirectionsDatatypesBnodesAndQuads() throws Exception {
        final String data = """
                # comment line

                <urn:s1> <urn:p1> <urn:o1> .
                _:b1 <urn:p2> "hello\\nworld\\t\\u0041\\U0001F600" .
                <urn:s2> <urn:p3> "42"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:g1> .
                <urn:s3> <urn:p4> "bonjour"@fr .
                <urn:s4> <urn:p5> "مرحبا"@ar--rtl <urn:g2> .
                """;
        final List<RyaStatement> parsed = new ArrayList<>();
        FastNTriplesParser.readLineChunks(new ByteArrayInputStream(data.getBytes(StandardCharsets.UTF_8)), 64,
                chunk -> FastNTriplesParser.parseChunk(chunk, null, false, null, null, parsed::add));

        assertEquals(5, parsed.size());
        assertEquals(new RyaIRI("urn:s1"), parsed.get(0).getSubject());
        assertEquals(new RyaIRI("urn:o1"), parsed.get(0).getObject());
        assertNull(parsed.get(0).getContext());

        assertEquals(RyaSchema.BNODE_NAMESPACE + "b1", parsed.get(1).getSubject().getData());
        assertEquals("hello\nworld\tA\uD83D\uDE00", parsed.get(1).getObject().getData());
        assertEquals(XMLSchema.STRING, parsed.get(1).getObject().getDataType());

        assertEquals(XMLSchema.INTEGER, parsed.get(2).getObject().getDataType());
        assertEquals("42", parsed.get(2).getObject().getData());
        assertEquals(new RyaIRI("urn:g1"), parsed.get(2).getContext());

        assertEquals(RDF.LANGSTRING, parsed.get(3).getObject().getDataType());
        assertEquals("fr", parsed.get(3).getObject().getLanguage());

        assertEquals(RDF.DIRLANGSTRING, parsed.get(4).getObject().getDataType());
        assertEquals("ar--rtl", parsed.get(4).getObject().getLanguage());
        assertEquals(new RyaIRI("urn:g2"), parsed.get(4).getContext());
    }
}
