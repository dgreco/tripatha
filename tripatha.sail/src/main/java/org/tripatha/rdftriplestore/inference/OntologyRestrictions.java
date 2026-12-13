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
package org.tripatha.rdftriplestore.inference;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;

/**
 * OWL restrictions for one ontology generation. The loader populates both directions
 * together. Queries expand the hierarchy of this generation and return independent sets.
 */
final class OntologyRestrictions {
    private final ValueGraph classes;
    private final ValueGraph properties;
    private final Map<Resource, Set<IRI>> selfByType = new HashMap<>();
    private final Map<IRI, Set<Resource>> selfByProperty = new HashMap<>();
    private final Map<Resource, Map<IRI, Value>> valuesByType = new HashMap<>();
    private final Map<IRI, Map<Resource, Value>> valuesByProperty = new HashMap<>();
    private final Map<Resource, Map<Resource, IRI>> someByRestriction = new HashMap<>();
    private final Map<Resource, Map<Resource, IRI>> allByValue = new HashMap<>();

    OntologyRestrictions(final ValueGraph classes, final ValueGraph properties) {
        this.classes = classes;
        this.properties = properties;
    }

    void addSelf(final Resource type, final IRI property) {
        selfByType.computeIfAbsent(type, ignored -> new HashSet<>()).add(property);
        selfByProperty.computeIfAbsent(property, ignored -> new HashSet<>()).add(type);
    }

    void addValue(final Resource type, final IRI property, final Value value) {
        valuesByType.computeIfAbsent(type, ignored -> new HashMap<>()).put(property, value);
        valuesByProperty.computeIfAbsent(property, ignored -> new HashMap<>()).put(type, value);
    }

    void addSomeValuesFrom(final Resource restriction, final IRI property, final Resource valueType) {
        final var byValue = someByRestriction.computeIfAbsent(restriction, ignored -> new HashMap<>());
        for (final Resource type : includingSubtypes(valueType)) {
            byValue.put(type, property);
        }
    }

    void addAllValuesFrom(final Resource restriction, final IRI property, final Resource valueType) {
        final var byRestriction = allByValue.computeIfAbsent(valueType, ignored -> new HashMap<>());
        for (final Resource type : includingSubtypes(restriction)) {
            byRestriction.put(type, property);
        }
    }

    Set<IRI> selfProperties(final Resource type) {
        final Set<IRI> result = new HashSet<>();
        for (final Resource candidate : includingSubtypes(type)) {
            result.addAll(selfByType.getOrDefault(candidate, Set.of()));
        }
        return result;
    }

    Set<Resource> selfTypes(final IRI property) {
        final Set<Resource> result = new HashSet<>();
        for (final Resource type : selfByProperty.getOrDefault(property, Set.of())) {
            result.addAll(includingSubtypes(type));
        }
        return result;
    }

    Map<IRI, Set<Value>> valuesForType(final Resource type) {
        final Map<IRI, Set<Value>> result = new HashMap<>();
        for (final Resource candidate : includingSubtypes(type)) {
            valuesByType.getOrDefault(candidate, Map.of()).forEach((property, value) ->
                    result.computeIfAbsent(property, ignored -> new HashSet<>()).add(value));
        }
        return result;
    }

    Map<Resource, Set<Value>> valuesForProperty(final IRI property) {
        final Map<Resource, Set<Value>> result = new HashMap<>();
        valuesByProperty.getOrDefault(property, Map.of()).forEach((type, value) -> {
            for (final Resource candidate : includingSubtypes(type)) {
                result.computeIfAbsent(candidate, ignored -> new HashSet<>()).add(value);
            }
        });
        return result;
    }

    Map<Resource, Set<IRI>> someValuesFrom(final Resource restriction) {
        return implications(restriction, someByRestriction);
    }

    Map<Resource, Set<IRI>> allValuesFrom(final Resource valueType) {
        return implications(valueType, allByValue);
    }

    private Map<Resource, Set<IRI>> implications(final Resource type, final Map<Resource, Map<Resource, IRI>> schema) {
        final Map<Resource, Set<IRI>> result = new HashMap<>();
        for (final Resource candidate : includingSubtypes(type)) {
            schema.getOrDefault(candidate, Map.of()).forEach((other, property) -> {
                final Set<IRI> matches = result.computeIfAbsent(other, ignored -> new HashSet<>());
                matches.add(property);
                matches.addAll(properties.reachable(property, false, true));
            });
        }
        return result;
    }

    private Set<Resource> includingSubtypes(final Resource type) {
        if (type == null) {
            return Set.of();
        }
        final Set<Resource> types = new HashSet<>();
        types.add(type);
        if (type instanceof IRI iri) {
            types.addAll(classes.reachable(iri, false, true));
        }
        return types;
    }
}
