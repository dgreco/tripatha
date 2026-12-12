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

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.resultio.BooleanQueryResultFormat;
import org.eclipse.rdf4j.query.resultio.QueryResultIO;
import org.eclipse.rdf4j.query.resultio.TupleQueryResultFormat;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.springframework.http.HttpStatus;

import jakarta.servlet.http.HttpServletResponse;

/** Negotiates and streams a query while the caller owns the open repository connection. */
record SparqlResults(String accept, HttpServletResponse response) {
    private static final ContentNegotiation<TupleQueryResultFormat> TUPLE = new ContentNegotiation<>(List.of(
            TupleQueryResultFormat.JSON, TupleQueryResultFormat.SPARQL, TupleQueryResultFormat.CSV, TupleQueryResultFormat.TSV));
    private static final ContentNegotiation<BooleanQueryResultFormat> BOOLEAN = new ContentNegotiation<>(List.of(
            BooleanQueryResultFormat.JSON, BooleanQueryResultFormat.SPARQL));
    private static final ContentNegotiation<RDFFormat> GRAPH = new ContentNegotiation<>(List.of(
            RDFFormat.TURTLE, RDFFormat.NTRIPLES, RDFFormat.NQUADS, RDFFormat.JSONLD, RDFFormat.RDFXML, RDFFormat.TRIG));

    void write(final Query query) throws IOException {
        switch (query) {
            case TupleQuery tuple -> {
                final var selected = TUPLE.choose(accept);
                final OutputStream out = stream(selected);
                tuple.evaluate(BlankNodeOutput.wrap(TupleQueryResultFormat.JSON.equals(selected.format())
                        ? new DirectionJsonWriter(out) : QueryResultIO.createTupleWriter(selected.format(), out)));
            }
            case BooleanQuery ask -> {
                final var selected = BOOLEAN.choose(accept);
                QueryResultIO.writeBoolean(ask.evaluate(), selected.format(), stream(selected));
            }
            case GraphQuery graph -> {
                final var selected = GRAPH.choose(accept);
                graph.evaluate(BlankNodeOutput.wrap(Rio.createWriter(selected.format(), stream(selected))));
            }
            default -> throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Unsupported query form");
        }
        response.flushBuffer();
    }

    private OutputStream stream(final ContentNegotiation.Representation<?> selected) throws IOException {
        response.setContentType(selected.type().toString());
        return response.getOutputStream();
    }
}
