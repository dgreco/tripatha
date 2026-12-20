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
package org.tripatha.spark.sql;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownFilters;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.sources.EqualTo;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.StructType;

/**
 * Spark DataSource V2 {@link ScanBuilder} with predicate pushdown ({@code subject},
 * {@code predicate}, {@code object}+{@code datatype}, {@code graph}) and column pruning (O12).
 */
final class TripathaScanBuilder implements ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns {
    private static final Filter[] NO_FILTERS = new Filter[0];

    private StructType requiredSchema;
    private final Map<String, String> options;

    private String subjectFilter;
    private String predicateFilter;
    private String objectFilter;
    private String datatypeFilter;
    private String graphFilter;
    private Filter[] pushed = NO_FILTERS;

    TripathaScanBuilder(final StructType schema, final Map<String, String> options) {
        this.requiredSchema = schema;
        this.options = new LinkedHashMap<>(options);
    }

    @Override
    public void pruneColumns(final StructType requiredSchema) {
        this.requiredSchema = requiredSchema;
    }

    @Override
    public Filter[] pushFilters(final Filter[] filters) {
        final List<Filter> accepted = new ArrayList<>();
        final List<Filter> residual = new ArrayList<>();
        for (final Filter f : filters) {
            if (f instanceof EqualTo eq && eq.value() instanceof String val) {
                switch (eq.attribute().toLowerCase(Locale.ROOT)) {
                    case TripathaDataSource.COL_SUBJECT -> {
                        if (subjectFilter == null) {
                            subjectFilter = val;
                            accepted.add(f);
                        } else {
                            residual.add(f);
                        }
                    }
                    case TripathaDataSource.COL_PREDICATE -> {
                        if (predicateFilter == null) {
                            predicateFilter = val;
                            accepted.add(f);
                        } else {
                            residual.add(f);
                        }
                    }
                    case TripathaDataSource.COL_OBJECT -> {
                        if (objectFilter == null) {
                            objectFilter = val;
                            // Keep object as residual unless datatype is also pinned; row ranges ignore datatype alone.
                            residual.add(f);
                        } else {
                            residual.add(f);
                        }
                    }
                    case TripathaDataSource.COL_DATATYPE -> {
                        if (datatypeFilter == null) {
                            datatypeFilter = val;
                            residual.add(f);
                        } else {
                            residual.add(f);
                        }
                    }
                    case TripathaDataSource.COL_GRAPH -> {
                        if (graphFilter == null && !val.isEmpty()) {
                            graphFilter = val;
                            accepted.add(f);
                        } else {
                            residual.add(f);
                        }
                    }
                    default -> residual.add(f);
                }
            } else {
                residual.add(f);
            }
        }
        this.pushed = accepted.toArray(Filter[]::new);
        return residual.toArray(Filter[]::new);
    }

    @Override
    public Filter[] pushedFilters() {
        return pushed;
    }

    @Override
    public Scan build() {
        return new TripathaScan(requiredSchema, options, subjectFilter, predicateFilter,
                objectFilter, datatypeFilter, graphFilter);
    }
}
