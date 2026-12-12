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

import java.util.List;
import java.util.stream.Collectors;

import org.eclipse.rdf4j.common.lang.FileFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;

/** The supported representations, in server preference order, parsed once per result kind. */
final class ContentNegotiation<F extends FileFormat> {
    record Representation<F>(F format, MediaType type, boolean primary) {
    }

    private final List<Representation<F>> supported;
    private final String available;

    ContentNegotiation(final List<F> formats) {
        supported = formats.stream().flatMap(format -> format.getMIMETypes().stream().map(mime -> {
            final String charset = format.hasCharset() ? ";charset=" + format.getCharset().name() : "";
            return new Representation<>(format, MediaType.parseMediaType(mime + charset),
                    format.getDefaultMIMEType().equalsIgnoreCase(mime));
        })).toList();
        available = formats.stream().map(FileFormat::getDefaultMIMEType).collect(Collectors.joining(" "));
    }

    Representation<F> choose(final String accept) {
        if (accept == null || accept.isBlank()) {
            return supported.getFirst();
        }
        final List<MediaType> ranges;
        try {
            ranges = MediaType.parseMediaTypes(accept);
        } catch (final InvalidMediaTypeException e) {
            return supported.getFirst();
        }
        Representation<F> best = null;
        double quality = 0;
        int position = Integer.MAX_VALUE;
        for (final Representation<F> candidate : supported) {
            final int index = governingRange(candidate, ranges);
            if (index >= 0) {
                final double q = ranges.get(index).getQualityValue();
                if (q > 0 && (q > quality || q == quality && index < position)) {
                    best = candidate;
                    quality = q;
                    position = index;
                }
            }
        }
        if (best == null) {
            throw new SparqlRequestException(HttpStatus.NOT_ACCEPTABLE,
                    "None of the requested media types is available. Supported: " + available);
        }
        return best;
    }

    // A concrete exclusion wins over a broader wildcard. Offer an alias only when explicitly
    // requested, and emit the alias itself so it cannot bypass an exclusion of the primary type.
    private static int governingRange(final Representation<?> candidate, final List<MediaType> ranges) {
        int selected = -1;
        int specificity = -1;
        for (int i = 0; i < ranges.size(); i++) {
            final MediaType range = ranges.get(i);
            if ((!candidate.primary() && range.isWildcardSubtype()) || !range.includes(candidate.type())) {
                continue;
            }
            if (range.getCharset() != null && !range.getCharset().equals(candidate.type().getCharset())) {
                continue;
            }
            final int rank = range.isWildcardType() ? 0 : "*".equals(range.getSubtype()) ? 1
                    : range.isWildcardSubtype() ? 2 : 3;
            final int score = 2 * rank + (range.getCharset() == null ? 0 : 1);
            if (score > specificity) {
                selected = i;
                specificity = score;
            }
        }
        return selected;
    }
}
