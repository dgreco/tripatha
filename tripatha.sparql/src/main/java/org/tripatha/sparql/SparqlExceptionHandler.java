package org.tripatha.sparql;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import jakarta.servlet.http.HttpServletResponse;

/** Turns failures into plain-text error responses with the right status. */
@RestControllerAdvice
public class SparqlExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(SparqlExceptionHandler.class);

    @ExceptionHandler(Exception.class)
    ResponseEntity<String> failed(final Exception error, final HttpServletResponse response) {
        if (response.isCommitted()) {
            // Appending a second representation would corrupt a partial RDF or result stream.
            log.warn("SPARQL request failed after the response was committed", error);
            return null;
        }
        final SparqlFailure failure = SparqlFailure.classify(error);
        if (failure.status() == HttpStatus.INTERNAL_SERVER_ERROR) {
            log.error("SPARQL request failed", error);
        }
        response.resetBuffer();
        return ResponseEntity.status(failure.status()).headers(failure.headers())
                .contentType(MediaType.TEXT_PLAIN).body(failure.message() + "\n");
    }
}
