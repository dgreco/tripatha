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

import java.io.ByteArrayOutputStream;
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

/**
 * Negotiates and streams a query while the caller owns the open repository connection.
 *
 * <p>When {@code captureLimit > 0} (opt-in result caching), mirrors written bytes into a bounded
 * buffer up to {@code captureLimit} bytes without delaying streaming to the client; responses
 * larger than {@code captureLimit} drop the buffer and stream normally.
 */
final class SparqlResults {
    private static final ContentNegotiation<TupleQueryResultFormat> TUPLE = new ContentNegotiation<>(List.of(
            TupleQueryResultFormat.JSON, TupleQueryResultFormat.SPARQL, TupleQueryResultFormat.CSV, TupleQueryResultFormat.TSV));
    private static final ContentNegotiation<BooleanQueryResultFormat> BOOLEAN = new ContentNegotiation<>(List.of(
            BooleanQueryResultFormat.JSON, BooleanQueryResultFormat.SPARQL));
    private static final ContentNegotiation<RDFFormat> GRAPH = new ContentNegotiation<>(List.of(
            RDFFormat.TURTLE, RDFFormat.NTRIPLES, RDFFormat.NQUADS, RDFFormat.JSONLD, RDFFormat.RDFXML, RDFFormat.TRIG));

    private final String accept;
    private final HttpServletResponse response;
    private final int captureLimit;
    private String capturedContentType;
    private BoundedTeeStream tee;

    SparqlResults(final String accept, final HttpServletResponse response) {
        this(accept, response, 0);
    }

    SparqlResults(final String accept, final HttpServletResponse response, final int captureLimit) {
        this.accept = accept;
        this.response = response;
        this.captureLimit = captureLimit;
    }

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

    String capturedContentType() {
        return capturedContentType;
    }

    byte[] capturedBytes() {
        return tee == null ? null : tee.capturedBytes();
    }

    private OutputStream stream(final ContentNegotiation.Representation<?> selected) throws IOException {
        final String ct = selected.type().toString();
        response.setContentType(ct);
        final OutputStream out = response.getOutputStream();
        if (captureLimit > 0) {
            capturedContentType = ct;
            tee = new BoundedTeeStream(out, captureLimit);
            return tee;
        }
        return out;
    }

    private static final class BoundedTeeStream extends OutputStream {
        private final OutputStream delegate;
        private final int limit;
        private ByteArrayOutputStream buffer = new ByteArrayOutputStream(1024);

        BoundedTeeStream(final OutputStream delegate, final int limit) {
            this.delegate = delegate;
            this.limit = limit;
        }

        @Override
        public void write(final int b) throws IOException {
            delegate.write(b);
            if (buffer != null) {
                if (buffer.size() + 1 > limit) {
                    buffer = null;
                } else {
                    buffer.write(b);
                }
            }
        }

        @Override
        public void write(final byte[] b, final int off, final int len) throws IOException {
            delegate.write(b, off, len);
            if (buffer != null) {
                if (buffer.size() + len > limit) {
                    buffer = null;
                } else {
                    buffer.write(b, off, len);
                }
            }
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
        }

        byte[] capturedBytes() {
            return buffer == null ? null : buffer.toByteArray();
        }
    }
}
