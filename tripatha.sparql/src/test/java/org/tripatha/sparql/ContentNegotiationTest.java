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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.eclipse.rdf4j.query.resultio.TupleQueryResultFormat;
import org.junit.jupiter.api.Test;

class ContentNegotiationTest {
    private static final String JSON = "application/sparql-results+json";
    private final ContentNegotiation<TupleQueryResultFormat> formats = new ContentNegotiation<>(
            List.of(TupleQueryResultFormat.JSON, TupleQueryResultFormat.SPARQL, TupleQueryResultFormat.CSV));

    @Test
    void specificQualityWinsBeforeComparingCandidates() {
        assertEquals(TupleQueryResultFormat.SPARQL, formats.choose(JSON + ";q=0.1, application/*;q=0.7, text/csv;q=0.4").format());
        assertEquals(TupleQueryResultFormat.CSV, formats.choose("application/*;q=0, */*;q=0.2").format());
        assertThrows(SparqlRequestException.class, () -> formats.choose("*/*;q=0"));
        assertThrows(SparqlRequestException.class, () -> formats.choose("text/csv;charset=iso-8859-1"));
    }

    @Test
    void equalWeightsUseClientOrderThenServerOrder() {
        assertEquals(TupleQueryResultFormat.CSV, formats.choose("text/csv, " + JSON).format());
        assertEquals(TupleQueryResultFormat.JSON, formats.choose("application/*").format());
        assertEquals(TupleQueryResultFormat.JSON, formats.choose(null).format());
        assertEquals(TupleQueryResultFormat.JSON, formats.choose("invalid").format());
    }
}
