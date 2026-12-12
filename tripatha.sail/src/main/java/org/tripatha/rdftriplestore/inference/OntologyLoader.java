/*
 * Copyright 2026 David Greco
 *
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
package org.tripatha.rdftriplestore.inference;

import static org.tripatha.rdftriplestore.inference.InferenceEngine.findChildren;
import static org.tripatha.rdftriplestore.inference.InferenceEngine.findParents;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.Stack;
import java.util.TreeMap;

import org.apache.commons.lang3.mutable.MutableObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.rdftriplestore.inference.InferenceEngine.Ontology;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.persist.utils.RyaDAOHelper;
import org.tripatha.api.persist.utils.RyaDaoQueryWrapper;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.OWL;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.rio.RDFHandlerException;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;

import com.google.common.collect.Sets;


/** Loads one candidate ontology. No query can observe it before the complete load succeeds. */
final class OntologyLoader {
    private static final Logger log = LoggerFactory.getLogger(OntologyLoader.class);
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI HAS_SELF = VF.createIRI(OWL.NAMESPACE, "hasSelf");
    private static final IRI REFLEXIVE_PROPERTY = VF.createIRI(OWL.NAMESPACE, "ReflexiveProperty");

    private final RyaDAO<?> ryaDAO;
    private final RdfCloudTripleStoreConfiguration conf;
    private final RyaDaoQueryWrapper ryaDaoQueryWrapper;

    OntologyLoader(final RyaDAO<?> ryaDAO, final RdfCloudTripleStoreConfiguration conf) {
        this.ryaDAO = ryaDAO;
        this.conf = conf;
        this.ryaDaoQueryWrapper = new RyaDaoQueryWrapper(ryaDAO, conf);
    }

    Ontology load() {
        final Ontology next = new Ontology();
        addPredicateEdges(RDFS.SUBCLASSOF, false, next.subClassOfGraph);
        addPredicateEdges(OWL.EQUIVALENTCLASS, true, next.subClassOfGraph);
        addUnions(next.subClassOfGraph);
        addPredicateEdges(RDFS.SUBPROPERTYOF, false, next.subPropertyOfGraph);
        addPredicateEdges(OWL.EQUIVALENTPROPERTY, true, next.subPropertyOfGraph);
        refreshIntersectionOf(next);
        refreshOneOf(next);
        next.symmetricPropertySet.addAll(fetchInstances(OWL.SYMMETRICPROPERTY));
        next.transitivePropertySet.addAll(fetchInstances(OWL.TRANSITIVEPROPERTY));
        next.reflexivePropertySet.addAll(fetchInstances(REFLEXIVE_PROPERTY));
        refreshInverseOf(next);
        refreshPropertyChainPropertyToChain(next);
        refreshDomainRange(next);
        refreshPropertyRestrictions(next);
        next.freeze();
        return next;
    }

    /**
     * Query for and collect all instances of a given type. Should only be called for types expected
     * to have few members, such as ontology vocabulary terms, as instances will be collected in
     * memory.
     */
    private Set<IRI> fetchInstances(final IRI type) throws QueryEvaluationException {
        final Set<IRI> instances = new HashSet<>();
        ryaDaoQueryWrapper.queryAll(null, RDF.TYPE, type, new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement st) throws RDFHandlerException {
                if (st.getSubject() instanceof IRI) {
                    instances.add((IRI) st.getSubject());
                }
            }
        });
        return instances;
    }

    /**
     * Adds an edge subject -> object for every triple with the given predicate, and also
     * object -> subject when {@code bothWays} (for equivalence predicates).
     */
    private void addPredicateEdges(final IRI predicate, final boolean bothWays, final ValueGraph graph)
            throws QueryEvaluationException {
        try (CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, predicate, null, conf)) {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                graph.addEdge(st.getSubject(), st.getObject());
                if (bothWays) {
                    graph.addEdge(st.getObject(), st.getSubject());
                }
            }
        }
    }

    /**
     * Add unions to the subclass graph: if c owl:unionOf LIST(c1, c2, ... cn),
     * then any instances of c1, c2, ... or cn are also instances of c, meaning
     * c is a superclass of all the rest.
     * (In principle, an instance of c is likewise implied to be at least one of
     * the other types, but this fact is ignored for now to avoid
     * nondeterministic reasoning.)
     * @param graph the {@link ValueGraph} to add to.
     * @throws QueryEvaluationException
     */
    private void addUnions(final ValueGraph graph) throws QueryEvaluationException {
        final CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, OWL.UNIONOF, null, conf);
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                final Value unionType = st.getSubject();
                // Traverse the list of types constituting the union
                Value current = st.getObject();
                while (current instanceof Resource && !RDF.NIL.equals(current)) {
                    final Resource listNode = (Resource) current;
                    CloseableIteration<Statement> listIter = RyaDAOHelper.query(ryaDAO,
                            listNode, RDF.FIRST, null, conf);
                    try {
                        if (listIter.hasNext()) {
                            final Statement firstStatement = listIter.next();
                            if (firstStatement.getObject() instanceof Resource) {
                                final Resource subclass = (Resource) firstStatement.getObject();
                                graph.addEdge(subclass, unionType);
                            }
                        }
                    } finally {
                        listIter.close();
                    }
                    listIter = RyaDAOHelper.query(ryaDAO, listNode, RDF.REST, null, conf);
                    try {
                        if (listIter.hasNext()) {
                            current = listIter.next().getObject();
                        }
                        else {
                            current = RDF.NIL;
                        }
                    } finally {
                        listIter.close();
                    }
                }
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
    }

    private void refreshInverseOf(final Ontology next) throws QueryEvaluationException {
        final CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, OWL.INVERSEOF, null, conf);
        final Map<IRI, IRI> invProp = new HashMap<>();
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                invProp.put((IRI) st.getSubject(), (IRI) st.getObject());
                invProp.put((IRI) st.getObject(), (IRI) st.getSubject());
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
        next.inverseOfMap.putAll(invProp);
    }

    private void refreshPropertyChainPropertyToChain(final Ontology next) throws QueryEvaluationException {
        CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null,
                VF.createIRI("http://www.w3.org/2002/07/owl#propertyChainAxiom"),
                null, conf);
        final Map<IRI, IRI> propertyChainPropertiesToBNodes = new HashMap<>();
        final Map<IRI, List<IRI>> tempPropertyChainPropertyToChain = new HashMap<>();
        try {
            while (iter.hasNext()){
                final Statement st = iter.next();
                propertyChainPropertiesToBNodes.put((IRI)st.getSubject(), (IRI)st.getObject());
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
        // now for each property chain bNode, get the indexed list of properties associated with that chain
        for (final IRI propertyChainProperty : propertyChainPropertiesToBNodes.keySet()){
            final IRI bNode = propertyChainPropertiesToBNodes.get(propertyChainProperty);
            // query for the list of indexed properties
            iter = RyaDAOHelper.query(ryaDAO, bNode, VF.createIRI("http://www.w3.org/2000/10/swap/list#index"),
                    null, conf);
            final TreeMap<Integer, IRI> orderedProperties = new TreeMap<>();
            // TODO refactor this.  Wish I could execute sparql
            try {
                while (iter.hasNext()){
                    final Statement st = iter.next();
                    final String indexedElement = st.getObject().stringValue();
                    log.info(indexedElement);
                    CloseableIteration<Statement>  iter2 = RyaDAOHelper.query(ryaDAO, VF.createIRI(st.getObject().stringValue()), RDF.FIRST,
                            null, conf);
                    String integerValue = "";
                    Value anonPropNode = null;
                    Value propIRI = null;
                    if (iter2 != null){
                        while (iter2.hasNext()){
                            final Statement iter2Statement = iter2.next();
                            integerValue = iter2Statement.getObject().stringValue();
                            break;
                        }
                        iter2.close();
                    }
                    iter2 = RyaDAOHelper.query(ryaDAO, VF.createIRI(st.getObject().stringValue()), RDF.REST,
                            null, conf);
                    if (iter2 != null){
                        while (iter2.hasNext()){
                            final Statement iter2Statement = iter2.next();
                            anonPropNode = iter2Statement.getObject();
                            break;
                        }
                        iter2.close();
                        if (anonPropNode != null){
                            iter2 = RyaDAOHelper.query(ryaDAO, VF.createIRI(anonPropNode.stringValue()), RDF.FIRST,
                                    null, conf);
                            while (iter2.hasNext()){
                                final Statement iter2Statement = iter2.next();
                                propIRI = iter2Statement.getObject();
                                break;
                            }
                            iter2.close();
                        }
                    }
                    if (!integerValue.isEmpty() && propIRI!=null) {
                        try {
                            final int indexValue = Integer.parseInt(integerValue);
                            final IRI chainPropIRI = VF.createIRI(propIRI.stringValue());
                            orderedProperties.put(indexValue, chainPropIRI);
                        }
                        catch (final Exception e){
                            log.error("Error adding chain property to ordered properties", e);
                        }
                    }
                }
            } finally{
                if (iter != null){
                    iter.close();
                }
            }
            final List<IRI> properties = new ArrayList<>();
            for (final Map.Entry<Integer, IRI> entry : orderedProperties.entrySet()){
                properties.add(entry.getValue());
            }
            tempPropertyChainPropertyToChain.put(propertyChainProperty, properties);
        }

        // could also be represented as a list of properties (some of which may be blank nodes)
        for (final IRI propertyChainProperty : propertyChainPropertiesToBNodes.keySet()){
            final List<IRI> existingChain = tempPropertyChainPropertyToChain.get(propertyChainProperty);
            // if we didn't get a chain, try to get it through following the collection
            if ((existingChain == null) || existingChain.isEmpty()) {

                CloseableIteration<Statement>  iter2 = RyaDAOHelper.query(ryaDAO, propertyChainPropertiesToBNodes.get(propertyChainProperty), RDF.FIRST,
                        null, conf);
                final List<IRI> properties = new ArrayList<>();
                IRI previousBNode = propertyChainPropertiesToBNodes.get(propertyChainProperty);
                if (iter2.hasNext()) {
                    Statement iter2Statement = iter2.next();
                    Value currentPropValue = iter2Statement.getObject();
                    while ((currentPropValue != null) && (!currentPropValue.stringValue().equalsIgnoreCase(RDF.NIL.stringValue()))){
                        if (currentPropValue instanceof IRI){
                            iter2 = RyaDAOHelper.query(ryaDAO, VF.createIRI(currentPropValue.stringValue()), RDF.FIRST,
                                    null, conf);
                            if (iter2.hasNext()){
                                iter2Statement = iter2.next();
                                if (iter2Statement.getObject() instanceof IRI){
                                    properties.add((IRI)iter2Statement.getObject());
                                }
                            }
                            // otherwise see if there is an inverse declaration
                            else {
                                iter2 = RyaDAOHelper.query(ryaDAO, VF.createIRI(currentPropValue.stringValue()), OWL.INVERSEOF,
                                        null, conf);
                                if (iter2.hasNext()){
                                    iter2Statement = iter2.next();
                                    if (iter2Statement.getObject() instanceof IRI){
                                        properties.add(new InverseIRI((IRI)iter2Statement.getObject()));
                                    }
                                }
                            }
                            // get the next prop pointer
                            iter2 = RyaDAOHelper.query(ryaDAO, previousBNode, RDF.REST,
                                    null, conf);
                            if (iter2.hasNext()){
                                iter2Statement = iter2.next();
                                previousBNode = (IRI)currentPropValue;
                                currentPropValue = iter2Statement.getObject();
                            }
                            else {
                                currentPropValue = null;
                            }
                        }
                        else {
                            currentPropValue = null;
                        }

                    }
                    tempPropertyChainPropertyToChain.put(propertyChainProperty, properties);
                }
            }
        }

        next.propertyChainPropertyToChain.putAll(tempPropertyChainPropertyToChain);
    }

    /**
     * Queries domain and range information, then populates the inference engine with direct
     * domain/range relations and any that can be inferred from the subclass graph, subproperty
     * graph, and inverse property map. Should be called after that class and property information
     * has been refreshed.
     *
     * Computes indirect domain/range:
     *  - If p1 has domain c, and p2 is a subproperty of p1, then p2 also has domain c.
     *  - If p1 has range c, and p2 is a subproperty of p1, then p2 also has range c.
     *  - If p1 has domain c, and p2 is the inverse of p1, then p2 has range c.
     *  - If p1 has range c, and p2 is the inverse of p1, then p2 has domain c.
     *  - If p has domain c1, and c1 is a subclass of c2, then p also has domain c2.
     *  - If p has range c1, and c1 is a subclass of c2, then p also has range c2.
     * @throws QueryEvaluationException
     */
    private void refreshDomainRange(final Ontology next) throws QueryEvaluationException {
        final Map<IRI, Set<IRI>> domainByTypePartial = new HashMap<>();
        final Map<IRI, Set<IRI>> rangeByTypePartial = new HashMap<>();
        // First, populate domain and range based on direct domain/range triples.
        CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, RDFS.DOMAIN, null, conf);
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                final Resource property = st.getSubject();
                final Value domainType = st.getObject();
                if (domainType instanceof IRI && property instanceof IRI) {
                    if (!domainByTypePartial.containsKey(domainType)) {
                        domainByTypePartial.put((IRI) domainType, new HashSet<>());
                    }
                    domainByTypePartial.get(domainType).add((IRI) property);
                }
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
        iter = RyaDAOHelper.query(ryaDAO, null, RDFS.RANGE, null, conf);
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                final Resource property = st.getSubject();
                final Value rangeType = st.getObject();
                if (rangeType instanceof IRI && property instanceof IRI) {
                    if (!rangeByTypePartial.containsKey(rangeType)) {
                        rangeByTypePartial.put((IRI) rangeType, new HashSet<>());
                    }
                    rangeByTypePartial.get(rangeType).add((IRI) property);
                }
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
        // Then combine with the subclass/subproperty graphs and the inverse property map to compute
        // the closure of domain and range per class.
        final Set<IRI> domainRangeTypeSet = new HashSet<>(domainByTypePartial.keySet());
        domainRangeTypeSet.addAll(rangeByTypePartial.keySet());
        // Extend to subproperties: make sure that using a more specific form of a property
        // still triggers its domain/range inferences.
        // Mirror for inverse properties: make sure that using the inverse form of a property
        // triggers the inverse domain/range inferences.
        // These two rules can recursively trigger one another.
        for (final IRI domainRangeType : domainRangeTypeSet) {
            final Set<IRI> propertiesWithDomain = domainByTypePartial.getOrDefault(domainRangeType, new HashSet<>());
            final Set<IRI> propertiesWithRange = rangeByTypePartial.getOrDefault(domainRangeType, new HashSet<>());
            // Since findParents will traverse the subproperty graph and find all indirect
            // subproperties, the subproperty rule does not need to trigger itself directly.
            // And since no more than one inverseOf relationship is stored for any property, the
            // inverse property rule does not need to trigger itself directly. However, each rule
            // can trigger the other, so keep track of how the inferred domains/ranges were
            // discovered so we can apply only those rules that might yield new information.
            final Stack<IRI> domainViaSuperProperty  = new Stack<>();
            final Stack<IRI> rangeViaSuperProperty  = new Stack<>();
            final Stack<IRI> domainViaInverseProperty  = new Stack<>();
            final Stack<IRI> rangeViaInverseProperty  = new Stack<>();
            // Start with the direct domain/range assertions, which can trigger any rule.
            domainViaSuperProperty.addAll(propertiesWithDomain);
            domainViaInverseProperty.addAll(propertiesWithDomain);
            rangeViaSuperProperty.addAll(propertiesWithRange);
            rangeViaInverseProperty.addAll(propertiesWithRange);
            // Repeatedly infer domain/range from subproperties/inverse properties until no new
            // information can be generated.
            while (!(domainViaSuperProperty.isEmpty() && rangeViaSuperProperty.isEmpty()
                    && domainViaInverseProperty.isEmpty() && rangeViaInverseProperty.isEmpty())) {
                // For a type c and property p, if c is a domain of p, then c is the range of any
                // inverse of p. Would be redundant for properties discovered via inverseOf.
                while (!domainViaSuperProperty.isEmpty()) {
                    final IRI property = domainViaSuperProperty.pop();
                    final IRI inverseProperty = next.inverseOfMap.get(property);
                    if (inverseProperty != null && propertiesWithRange.add(inverseProperty)) {
                        rangeViaInverseProperty.push(inverseProperty);
                    }
                }
                // For a type c and property p, if c is a range of p, then c is the domain of any
                // inverse of p. Would be redundant for properties discovered via inverseOf.
                while (!rangeViaSuperProperty.isEmpty()) {
                    final IRI property = rangeViaSuperProperty.pop();
                    final IRI inverseProperty = next.inverseOfMap.get(property);
                    if (inverseProperty != null && propertiesWithDomain.add(inverseProperty)) {
                        domainViaInverseProperty.push(inverseProperty);
                    }
                }
                // For a type c and property p, if c is a domain of p, then c is also a domain of
                // p's subproperties. Would be redundant for properties discovered via this rule.
                while (!domainViaInverseProperty.isEmpty()) {
                    final IRI property = domainViaInverseProperty.pop();
                    final Set<IRI> subProperties = findParents(next.subPropertyOfGraph, property);
                    subProperties.removeAll(propertiesWithDomain);
                    propertiesWithDomain.addAll(subProperties);
                    domainViaSuperProperty.addAll(subProperties);
                }
                // For a type c and property p, if c is a range of p, then c is also a range of
                // p's subproperties. Would be redundant for properties discovered via this rule.
                while (!rangeViaInverseProperty.isEmpty()) {
                    final IRI property = rangeViaInverseProperty.pop();
                    final Set<IRI> subProperties = findParents(next.subPropertyOfGraph, property);
                    subProperties.removeAll(propertiesWithRange);
                    propertiesWithRange.addAll(subProperties);
                    rangeViaSuperProperty.addAll(subProperties);
                }
            }
            if (!propertiesWithDomain.isEmpty()) {
                domainByTypePartial.put(domainRangeType, propertiesWithDomain);
            }
            if (!propertiesWithRange.isEmpty()) {
                rangeByTypePartial.put(domainRangeType, propertiesWithRange);
            }
        }
        // Once all properties have been found for each domain/range class, extend to superclasses:
        // make sure that the consequent of a domain/range inference goes on to apply any more
        // general classes as well.
        for (final IRI subtype : domainRangeTypeSet) {
            final Set<IRI> supertypes = findChildren(next.subClassOfGraph, subtype);
            final Set<IRI> propertiesWithDomain = domainByTypePartial.getOrDefault(subtype, new HashSet<>());
            final Set<IRI> propertiesWithRange = rangeByTypePartial.getOrDefault(subtype, new HashSet<>());
            for (final IRI supertype : supertypes) {
                // For a property p and its domain c: all of c's superclasses are also domains of p.
                if (!propertiesWithDomain.isEmpty() && !domainByTypePartial.containsKey(supertype)) {
                    domainByTypePartial.put(supertype, new HashSet<>());
                }
                for (final IRI property : propertiesWithDomain) {
                    domainByTypePartial.get(supertype).add(property);
                }
                // For a property p and its range c: all of c's superclasses are also ranges of p.
                if (!propertiesWithRange.isEmpty() && !rangeByTypePartial.containsKey(supertype)) {
                    rangeByTypePartial.put(supertype, new HashSet<>());
                }
                for (final IRI property : propertiesWithRange) {
                    rangeByTypePartial.get(supertype).add(property);
                }
            }
        }
        next.domainByType.putAll(domainByTypePartial);
        next.rangeByType.putAll(rangeByTypePartial);
    }

    private void refreshPropertyRestrictions(final Ontology next) throws QueryEvaluationException {
        // Get a set of all property restrictions of any type
        final CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, OWL.ONPROPERTY, null, conf);
        final Map<Resource, IRI> restrictions = new HashMap<>();
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                restrictions.put(st.getSubject(), (IRI) st.getObject());
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
        // Query for specific types of restriction and add their details to the schema
        refreshHasValueRestrictions(next, restrictions);
        refreshSomeValuesFromRestrictions(next, restrictions);
        refreshAllValuesFromRestrictions(next, restrictions);
        refreshHasSelfRestrictions(next, restrictions);
    }

    private void refreshHasValueRestrictions(final Ontology next, final Map<Resource, IRI> restrictions) throws QueryEvaluationException {
        final CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, null, OWL.HASVALUE, null, conf);
        try {
            while (iter.hasNext()) {
                final Statement st = iter.next();
                final Resource restrictionClass = st.getSubject();
                if (restrictions.containsKey(restrictionClass)) {
                    final IRI property = restrictions.get(restrictionClass);
                    final Value value = st.getObject();
                    if (!next.hasValueByType.containsKey(restrictionClass)) {
                        next.hasValueByType.put(restrictionClass, new HashMap<>());
                    }
                    if (!next.hasValueByProperty.containsKey(property)) {
                        next.hasValueByProperty.put(property, new HashMap<>());
                    }
                    next.hasValueByType.get(restrictionClass).put(property, value);
                    next.hasValueByProperty.get(property).put(restrictionClass, value);
                }
            }
        } finally {
            if (iter != null) {
                iter.close();
            }
        }
    }

    private void refreshSomeValuesFromRestrictions(final Ontology next, final Map<Resource, IRI> restrictions) throws QueryEvaluationException {
        ryaDaoQueryWrapper.queryAll(null, OWL.SOMEVALUESFROM, null, new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement statement) throws RDFHandlerException {
                final Resource restrictionClass = statement.getSubject();
                if (restrictions.containsKey(restrictionClass) && statement.getObject() instanceof Resource) {
                    final IRI property = restrictions.get(restrictionClass);
                    final Resource valueClass = (Resource) statement.getObject();
                    // Should also be triggered by subclasses of the value class
                    final Set<Resource> valueClasses = new HashSet<>();
                    valueClasses.add(valueClass);
                    if (valueClass instanceof IRI) {
                        valueClasses.addAll(findParents(next.subClassOfGraph, (IRI) valueClass));
                    }
                    for (final Resource valueSubClass : valueClasses) {
                        if (!next.someValuesFromByRestrictionType.containsKey(restrictionClass)) {
                            next.someValuesFromByRestrictionType.put(restrictionClass, new HashMap<>());
                        }
                        next.someValuesFromByRestrictionType.get(restrictionClass).put(valueSubClass, property);
                    }
                }
            }
        });
    }

    private void refreshAllValuesFromRestrictions(final Ontology next, final Map<Resource, IRI> restrictions) throws QueryEvaluationException {
        ryaDaoQueryWrapper.queryAll(null, OWL.ALLVALUESFROM, null, new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement statement) throws RDFHandlerException {
                final Resource directRestrictionClass = statement.getSubject();
                if (restrictions.containsKey(directRestrictionClass) && statement.getObject() instanceof Resource) {
                    final IRI property = restrictions.get(directRestrictionClass);
                    final Resource valueClass = (Resource) statement.getObject();
                    // Should also be triggered by subclasses of the property restriction
                    final Set<Resource> restrictionClasses = new HashSet<>();
                    restrictionClasses.add(directRestrictionClass);
                    if (directRestrictionClass instanceof IRI) {
                        restrictionClasses.addAll(findParents(next.subClassOfGraph, (IRI) directRestrictionClass));
                    }
                    for (final Resource restrictionClass : restrictionClasses) {
                        if (!next.allValuesFromByValueType.containsKey(valueClass)) {
                            next.allValuesFromByValueType.put(valueClass, new HashMap<>());
                        }
                        next.allValuesFromByValueType.get(valueClass).put(restrictionClass, property);
                    }
                }
            }
        });
    }

    private void refreshHasSelfRestrictions(final Ontology next, final Map<Resource, IRI> restrictions) throws QueryEvaluationException {

        for(final Resource type : restrictions.keySet()) {
            final IRI property = restrictions.get(type);
            final CloseableIteration<Statement> iter = RyaDAOHelper.query(ryaDAO, type, HAS_SELF, null, conf);
            try {
                if (iter.hasNext()) {
                    Set<IRI> typeSet = next.hasSelfByType.get(type);
                    Set<Resource> propSet = next.hasSelfByProperty.get(property);

                    if (typeSet == null) {
                        typeSet = new HashSet<>();
                    }
                    if (propSet == null) {
                        propSet = new HashSet<>();
                    }

                    typeSet.add(property);
                    propSet.add(type);

                    next.hasSelfByType.put(type, typeSet);
                    next.hasSelfByProperty.put(property, propSet);
                }
            } finally {
                if (iter != null) {
                    iter.close();
                }
            }
        }
    }

    private void refreshIntersectionOf(final Ontology next) throws QueryEvaluationException {
        final Map<Resource, List<Set<Resource>>> intersectionsProp = new HashMap<>();

        // First query for all the owl:intersectionOf's.
        // If we have the following intersectionOf:
        // :A owl:intersectionOf[:B, :C]
        // It will be represented by triples following a pattern similar to:
        // <:A> owl:intersectionOf _:bnode1 .
        //  _:bnode1 rdf:first <:B> .
        //  _:bnode1 rdf:rest _:bnode2 .
        // _:bnode2 rdf:first <:C> .
        // _:bnode2 rdf:rest rdf:nil .
        ryaDaoQueryWrapper.queryAll(null, OWL.INTERSECTIONOF, null, new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement statement) throws RDFHandlerException {
                final Resource type = statement.getSubject();
                // head will point to a type that is part of the intersection.
                final IRI head = (IRI) statement.getObject();
                if (!intersectionsProp.containsKey(type)) {
                    intersectionsProp.put(type, new ArrayList<Set<Resource>>());
                }

                // head should point to a list of items that forms the
                // intersection.
                try {
                    final Set<Resource> intersection = new LinkedHashSet<>(getList(head));
                    if (!intersection.isEmpty()) {
                        // Add this intersection for this type. There may be more
                        // intersections for this type so each type has a list of
                        // intersection sets.
                        intersectionsProp.get(type).add(intersection);
                    }
                } catch (final QueryEvaluationException e) {
                    throw new RDFHandlerException("Error getting intersection list.", e);
                }
            }
        });

        for (final Entry<Resource, List<Set<Resource>>> entry : intersectionsProp.entrySet()) {
            final Resource type = entry.getKey();
            final List<Set<Resource>> intersectionList = entry.getValue();
            final Set<Resource> otherTypes = new HashSet<>();
            // Combine all of a type's intersections together.
            for (final Set<Resource> intersection : intersectionList) {
                otherTypes.addAll(intersection);
            }
            for (final Resource other : otherTypes) {
                // :A intersectionOf[:B, :C] implies that
                // :A subclassOf :B
                // :A subclassOf :C
                // So add each type that's part of the intersection to the
                // subClassOf graph.
                next.subClassOfGraph.addEdge(type, other);
                for (final Set<Resource> intersection : intersectionList) {
                    if (!intersection.contains(other)) {
                        addIntersection(next, intersection, other);
                    }
                }
            }
            for (final Set<Resource> intersection : intersectionList) {
                addIntersection(next, intersection, type);
            }
        }
        for (final Entry<Resource, List<Set<Resource>>> entry : intersectionsProp.entrySet()) {
            final Resource type = entry.getKey();
            final List<Set<Resource>> intersectionList = entry.getValue();

            final Set<IRI> superClasses = findChildren(next.subClassOfGraph, (IRI) type);
            for (final IRI superClass : superClasses) {
                // Add intersections to super classes if applicable.
                // IF:
                // :A intersectionOf[:B, :C]
                // AND
                // :A subclassOf :D
                // Then we can infer:
                // intersectionOf[:B, :C] subclassOf :D
                for (final Set<Resource> intersection : intersectionList) {
                    addIntersection(next, intersection, superClass);
                }
            }
            // Check if other keys have any of the same intersections and infer
            // the same subclass logic to them that we know from the current
            // type. Propagating up through all the superclasses.
            for (final Set<Resource> intersection : intersectionList) {
                final Set<Resource> otherKeys = Sets.newHashSet(intersectionsProp.keySet());
                otherKeys.remove(type);
                for (final Resource otherKey : otherKeys) {
                    if (intersectionsProp.get(otherKey).contains(intersection)) {
                        next.subClassOfGraph.addEdge(otherKey, type);
                        next.subClassOfGraph.addEdge(type, otherKey);
                    }
                }
            }
        }
    }

    private void refreshOneOf(final Ontology next) throws QueryEvaluationException {
        final Map<Resource, Set<Resource>> enumTypes = new HashMap<>();

        // First query for all the owl:oneOf's.
        // If we have the following oneOf:
        // :A owl:oneOf (:B, :C)
        // It will be represented by triples following a pattern similar to:
        // <:A> owl:oneOf _:bnode1 .
        //  _:bnode1 rdf:first <:B> .
        //  _:bnode1 rdf:rest _:bnode2 .
        // _:bnode2 rdf:first <:C> .
        // _:bnode2 rdf:rest rdf:nil .
        ryaDaoQueryWrapper.queryAll(null, OWL.ONEOF, null, new AbstractRDFHandler() {
            @Override
            public void handleStatement(final Statement statement) throws RDFHandlerException {
                final Resource enumType = statement.getSubject();
                // listHead will point to a type class of the enumeration.
                final IRI listHead = (IRI) statement.getObject();
                if (!enumTypes.containsKey(enumType)) {
                    enumTypes.put(enumType, new LinkedHashSet<Resource>());
                }

                // listHead should point to a list of items that forms the
                // enumeration.
                try {
                    final Set<Resource> enumeration = new LinkedHashSet<>(getList(listHead));
                    if (!enumeration.isEmpty()) {
                        // Add this enumeration for this type.
                        enumTypes.get(enumType).addAll(enumeration);
                    }
                } catch (final QueryEvaluationException e) {
                    throw new RDFHandlerException("Error getting enumeration list.", e);
                }
            }
        });

        next.enumerations.putAll(enumTypes);
    }

    /**
     * Queries for all items that are in a list of the form:
     * <pre>
     *     <:A> ?x _:bnode1 .
     *     _:bnode1 rdf:first <:B> .
     *     _:bnode1 rdf:rest _:bnode2 .
     *     _:bnode2 rdf:first <:C> .
     *     _:bnode2 rdf:rest rdf:nil .
     * </pre>
     * Where {@code :_bnode1} represents the first item in the list and
     * {@code ?x} is some restriction on {@code <:A>}. This will return the
     * list of resources, {@code [<:B>, <:C>]}.
     * @param firstItem the first item in the list.
     * @return the {@link List} of {@link Resource}s.
     * @throws QueryEvaluationException
     */
    private List<Resource> getList(final IRI firstItem) throws QueryEvaluationException {
        IRI head = firstItem;
        final List<Resource> list = new ArrayList<>();
        // Go through and find all bnodes that are part of the defined list.
        while (!RDF.NIL.equals(head)) {
            // rdf.first will point to a type item that is in the list.
            ryaDaoQueryWrapper.queryFirst(head, RDF.FIRST, null, new AbstractRDFHandler() {
                @Override
                public void handleStatement(final Statement statement) throws RDFHandlerException {
                    // The object found in the query represents a type
                    // that should be included in the list.
                    final IRI object = (IRI) statement.getObject();
                    list.add(object);
                }
            });
            final MutableObject<IRI> headHolder = new MutableObject<>();
            // rdf.rest will point to the next bnode that's part of the list.
            ryaDaoQueryWrapper.queryFirst(head, RDF.REST, null, new AbstractRDFHandler() {
                @Override
                public void handleStatement(final Statement statement) throws RDFHandlerException {
                    // This object is the next bnode head to look for.
                    final IRI object = (IRI) statement.getObject();
                    headHolder.setValue(object);
                }
            });
            // As long as we get a new head there are more bnodes that are part
            // of the list. Keep going until we reach rdf.nil.
            if (headHolder.getValue() != null) {
                head = headHolder.getValue();
            } else {
                head = RDF.NIL;
            }
        }
        return list;
    }

    private static void addIntersection(final Ontology next, final Set<Resource> intersection, final Resource type) {
        if (type != null && intersection != null && !intersection.isEmpty()) {
            List<Set<Resource>> intersectionList = next.intersections.get(type);
            if (intersectionList == null) {
                intersectionList = new ArrayList<>();
            }
            if (!intersectionList.contains(intersection)) {
                intersectionList.add(intersection);
            }
            next.intersections.put(type, intersectionList);
        }
    }
}
