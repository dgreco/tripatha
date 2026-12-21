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

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import org.eclipse.rdf4j.query.MalformedQueryException;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.sail.SailConflictException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.tripatha.api.resolver.UnsupportedValueException;
import org.tripatha.store.tx.TxConflictException;
import org.tripatha.store.tx.TxConsistentReadLimitException;
import org.tripatha.store.tx.TxOutcomeUnknownException;
import org.tripatha.store.tx.TxReadBusyException;

/** One interpretation of a failure for the HTTP response and the end of a trace. */
record SparqlFailure(HttpStatusCode status, String message, HttpHeaders headers, String traceStatus) {
    private SparqlFailure(final HttpStatus status, final String message) {
        this(status, message, HttpHeaders.EMPTY, "error");
    }

    static SparqlFailure classify(final Throwable failure) {
        // Check more-specific transactional causes first even when wrapped in SailConflictException / SailException.
        final TxReadBusyException busy = findCause(failure, TxReadBusyException.class);
        if (busy != null) {
            final HttpHeaders headers = new HttpHeaders();
            headers.set(HttpHeaders.RETRY_AFTER, Integer.toString(busy.retryAfterSeconds()));
            return new SparqlFailure(HttpStatus.SERVICE_UNAVAILABLE, busy.getMessage(), headers, "error");
        }
        final TxConsistentReadLimitException readLimit = findCause(failure, TxConsistentReadLimitException.class);
        if (readLimit != null) {
            return new SparqlFailure(HttpStatus.valueOf(413), readLimit.getMessage(), HttpHeaders.EMPTY, "error");
        }
        // A wrapper can link back to a previous cause. Still complete the HTTP response and trace.
        final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
            switch (cause) {
                case QueryInterruptedException interrupted -> {
                    return new SparqlFailure(HttpStatus.SERVICE_UNAVAILABLE, "Query timed out: " + interrupted.getMessage(),
                            HttpHeaders.EMPTY, "timeout");
                }
                case SparqlRequestException refused -> {
                    return new SparqlFailure(refused.getStatus(), refused.getMessage());
                }
                case MalformedQueryException malformed -> {
                    return new SparqlFailure(HttpStatus.BAD_REQUEST, "Malformed query: " + malformed.getMessage());
                }
                case UnsupportedValueException unsupported -> {
                    return new SparqlFailure(HttpStatus.BAD_REQUEST, unsupported.getMessage());
                }
                case TxOutcomeUnknownException unknown -> {
                    return new SparqlFailure(HttpStatus.SERVICE_UNAVAILABLE, unknown.getMessage());
                }
                case SailConflictException conflict -> {
                    return new SparqlFailure(HttpStatus.CONFLICT, conflict.getMessage());
                }
                case TxConflictException conflict -> {
                    return new SparqlFailure(HttpStatus.CONFLICT, conflict.getMessage());
                }
                case HttpMessageNotReadableException unreadable -> {
                    return new SparqlFailure(HttpStatus.BAD_REQUEST, "Missing or unreadable request body");
                }
                case ErrorResponse mvc -> {
                    return new SparqlFailure(mvc.getStatusCode(), mvc.getBody().getDetail(), mvc.getHeaders(), "error");
                }
                default -> { /* RDF4J can wrap a store or query exception. */ }
            }
        }
        return new SparqlFailure(HttpStatus.INTERNAL_SERVER_ERROR, "Request failed");
    }

    private static <T extends Throwable> T findCause(final Throwable failure, final Class<T> type) {
        final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }
}
