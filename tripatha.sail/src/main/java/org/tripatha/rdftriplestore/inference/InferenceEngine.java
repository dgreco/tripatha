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
package org.tripatha.rdftriplestore.inference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tripatha.store.trace.StoreTrace;
import org.tripatha.api.RdfCloudTripleStoreConfiguration;
import org.tripatha.api.persist.RyaDAO;
import org.tripatha.api.persist.RyaDAOException;
import org.tripatha.api.persist.utils.RyaDAOHelper;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.OWL;
import org.eclipse.rdf4j.query.QueryEvaluationException;


/**
 * Publishes complete ontology generations and answers inference queries. A query can pin
 * its generation with {@link #snapshot()} while a background refresh loads the next one.
 */
public class InferenceEngine {
    private static final Logger log = LoggerFactory.getLogger(InferenceEngine.class);
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    public static final String URI_PROP = "uri";

    private final ReentrantLock refreshLock = new ReentrantLock();

    /** Built on one thread. Only a completed generation is ever handed to readers. */
    static final class Ontology {
        final ValueGraph subClassOfGraph = new ValueGraph();
        final ValueGraph subPropertyOfGraph = new ValueGraph();

        final Set<IRI> symmetricPropertySet = new HashSet<>();
        final Map<IRI, IRI> inverseOfMap = new HashMap<>();
        final Set<IRI> transitivePropertySet = new HashSet<>();
        final Set<IRI> reflexivePropertySet = new HashSet<>();
        final Map<IRI, Set<IRI>> domainByType = new HashMap<>();
        final Map<IRI, Set<IRI>> rangeByType = new HashMap<>();
        final Map<Resource, Map<IRI, Value>> hasValueByType = new HashMap<>();
        final Map<IRI, Map<Resource, Value>> hasValueByProperty = new HashMap<>();
        final Map<Resource, Map<Resource, IRI>> someValuesFromByRestrictionType = new HashMap<>();
        final Map<Resource, Map<Resource, IRI>> allValuesFromByValueType = new HashMap<>();
        final Map<Resource, List<Set<Resource>>> intersections = new HashMap<>();
        final Map<Resource, Set<Resource>> enumerations = new HashMap<>();
        final Map<IRI, List<IRI>> propertyChainPropertyToChain = new HashMap<>();
        // hasSelf maps.
        final Map<IRI, Set<Resource>> hasSelfByProperty = new HashMap<>();
        final Map<Resource, Set<IRI>> hasSelfByType = new HashMap<>();

        void freeze() {
            subClassOfGraph.freeze();
            subPropertyOfGraph.freeze();
            propertyChainPropertyToChain.replaceAll((key, chain) -> List.copyOf(chain));
            intersections.replaceAll((key, groups) -> groups.stream().map(Collections::unmodifiableSet).toList());
            enumerations.replaceAll((key, values) -> Collections.unmodifiableSet(values));
        }
    }

    private volatile Ontology ontology;

    public InferenceEngine() {
        ontology = new Ontology();
    }

    private InferenceEngine(final InferenceEngine source) {
        ontology = source.ontology;
        ryaDAO = source.ryaDAO;
        conf = source.conf;
    }

    /** Pin the same ontology for a query's rewrites and lazy transitive-property evaluation. */
    public InferenceEngine snapshot() {
        return new InferenceEngine(this);
    }

    private RyaDAO<?> ryaDAO;
    private RdfCloudTripleStoreConfiguration conf;
    private final AtomicBoolean isInitialized = new AtomicBoolean();
    private final AtomicBoolean schedule = new AtomicBoolean(true);

    private final AtomicLong refreshGraphSchedule = new AtomicLong(5 * 60 * 1000); //5 min
    private ScheduledExecutorService refresher;

    public void init() throws InferenceEngineException {
        try {
            if (isInitialized()) {
                return;
            }

            checkNotNull(conf, "Configuration is null");
            checkNotNull(ryaDAO, "RdfDao is null");
            checkArgument(ryaDAO.isInitialized(), "RdfDao is not initialized");

            refreshGraph();

            if (schedule.get()) {
                refresher = Executors.newSingleThreadScheduledExecutor(r -> {
                    final Thread t = new Thread(r, InferenceEngine.class.getName());
                    t.setDaemon(true);
                    return t;
                });
                refresher.scheduleAtFixedRate(() -> {
                    try {
                        refreshGraph();
                    } catch (final Exception e) {
                        // Keep the last good ontology; try again on the next tick.
                        log.warn("Could not refresh the inference ontology", e);
                    }
                }, refreshGraphSchedule.get(), refreshGraphSchedule.get(), TimeUnit.MILLISECONDS);
            }

            setInitialized(true);
        } catch (final RyaDAOException e) {
            throw new InferenceEngineException(e);
        }
    }

    public void destroy() throws InferenceEngineException {
        setInitialized(false);
        if (refresher != null) {
            refresher.shutdownNow();
            refresher = null;
        }
    }

    public void refreshGraph() throws InferenceEngineException {
        refreshLock.lock();
        try {
            if (conf == null) {
                conf = ryaDAO.getConf();
            }
            ontology = new OntologyLoader(ryaDAO, conf).load();
        } catch (final QueryEvaluationException e) {
            throw new InferenceEngineException(e);
        } finally {
            refreshLock.unlock();
        }
    }

    /**
     * For a given type, return any properties such that some owl:hasSelf
     * restrictions implies that properties of this type have the value of
     * themselves for this type.
     *
     * This takes into account type hierarchy, where children of a type that
     * have this property are also assumed to have the property.
     *
     * @param type
     *            The type (IRI or bnode) to check against the known
     *            restrictions
     * @return For each relevant property, a set of values such that whenever a
     *         resource has that value for that property, it is implied to
     *         belong to the type.
     */
    public Set<IRI> getHasSelfImplyingType(final Resource type){
        final Ontology state = ontology;
        // return properties that imply this type if reflexive
        final Set<IRI> properties = new HashSet<>();
        Set<IRI> tempProperties = state.hasSelfByType.get(type);

        if (tempProperties != null) {
            properties.addAll(tempProperties);
        }
        //findParent gets all subclasses, add self.
        if (type instanceof IRI) {
            for (final IRI subtype : findParents(state.subClassOfGraph, (IRI) type)) {
                tempProperties = state.hasSelfByType.get(subtype);
                if (tempProperties != null) {
                    properties.addAll(tempProperties);
                }
            }
        }

        // make map hasSelfByType[]
        return properties;
    }

    /**
     * For a given property, return any types such that some owl:hasSelf restriction implies that members
     * of the type have the value of themselves for this property.
     *
     * This takes into account type hierarchy, where children of a type that have
     * this property are also assumed to have the property.
     * @param property The property whose owl:hasSelf restrictions to return
     * @return A set of types that possess the implied property.
     */
    public Set<Resource> getHasSelfImplyingProperty(final IRI property) {
        final Ontology state = ontology;
        // return types that imply this type if reflexive
        final Set<Resource> types = new HashSet<>();
        final Set<Resource> baseTypes = state.hasSelfByProperty.get(property);

        if (baseTypes != null) {
            types.addAll(baseTypes);
            // findParent gets all subclasses, add self.
            for (final Resource baseType : baseTypes) {
                if (baseType instanceof IRI) {
                    types.addAll(findParents(state.subClassOfGraph, (IRI) baseType));
                }
            }
        }

        // make map hasSelfByProperty[]
        return types;
    }

    /**
     * Returns all super class types of the specified type based on the
     * internal subclass graph.
     * @param type the type {@link IRI} to find super classes for.
     * @return the {@link Set} of {@link IRI} types that are super classes types
     * of the specified {@code type}. Returns an empty set if nothing was found,
     * or if either type or the subclass graph is {@code null}.
     */
    public Set<IRI> getSuperClasses(final IRI type) {
        return findChildren(ontology.subClassOfGraph, type);
    }

    /**
     * Returns all sub class types of the specified type based on the
     * internal subclass graph.
     * @param type the type {@link IRI} to find sub classes for.
     * @return the {@link Set} of {@link IRI} types that are sub classes types
     * of the specified {@code type}. Returns an empty set if nothing was found,
     * or if either type or the subclass graph is {@code null}.
     */
    public Set<IRI> getSubClasses(final IRI type) {
        return findParents(ontology.subClassOfGraph, type);
    }

    /**
     * Returns all superproperties of the specified property based on the
     * internal subproperty graph.
     * @param property the property {@link IRI} to find superproperties for.
     * @return the {@link Set} of {@link IRI} properties that are superproperties
     * of the specified {@code property}. Returns an empty set if nothing was found,
     * or if either property or the subproperty graph is {@code null}.
     */
    public Set<IRI> getSuperProperties(final IRI property) {
        return findChildren(ontology.subPropertyOfGraph, property);
    }

    /**
     * Returns all subproperties of the specified property based on the
     * internal subproperty graph.
     * @param property the property {@link IRI} to find subproperties for.
     * @return the {@link Set} of {@link IRI} properties that are subproperties
     * of the specified {@code property}. Returns an empty set if nothing was found,
     * or if either property or the subproperty graph is {@code null}.
     */
    public Set<IRI> getSubProperties(final IRI property) {
        return findParents(ontology.subPropertyOfGraph, property);
    }

    /**
     * @return every node with a path into {@code vertexId} (for subClassOf: all subclasses),
     *         or an empty set if either argument is {@code null}.
     */
    public static Set<IRI> findParents(final ValueGraph graph, final IRI vertexId) {
        return findParents(graph, vertexId, true);
    }

    /**
     * @param isRecursive false to return only direct predecessors.
     */
    public static Set<IRI> findParents(final ValueGraph graph, final IRI vertexId, final boolean isRecursive) {
        return graph == null ? new HashSet<>() : graph.reachable(vertexId, false, isRecursive);
    }

    /**
     * @return every node reachable from {@code vertexId} (for subClassOf: all superclasses),
     *         or an empty set if either argument is {@code null}.
     */
    public static Set<IRI> findChildren(final ValueGraph graph, final IRI vertexId) {
        return findChildren(graph, vertexId, true);
    }

    /**
     * @param isRecursive false to return only direct successors.
     */
    public static Set<IRI> findChildren(final ValueGraph graph, final IRI vertexId, final boolean isRecursive) {
        return graph == null ? new HashSet<>() : graph.reachable(vertexId, true, isRecursive);
    }

    public boolean isSymmetricProperty(final IRI prop) {
        return ontology.symmetricPropertySet.contains(prop);
    }

    public IRI findInverseOf(final IRI prop) {
        return ontology.inverseOfMap.get(prop);
    }

    public boolean isTransitiveProperty(final IRI prop) {
        return ontology.transitivePropertySet.contains(prop);
    }

    /**
     * Return whether a given property is known to be reflexive.
     * @param prop A IRI
     * @return True if the given IRI corresponds to an owl:ReflexiveProperty
     */
    public boolean isReflexiveProperty(final IRI prop) {
        return ontology.reflexivePropertySet.contains(prop);
    }

    /**
     * TODO: This chaining can be slow at query execution. the other option is to perform this in the query itself, but that will be constrained to how many levels we decide to go
     */
    public Set<Statement> findTransitiveProperty(final Resource subj, final IRI prop, final Value obj, final Resource... contxts) throws InferenceEngineException {
        if (ontology.transitivePropertySet.contains(prop)) {
            final Set<Statement> sts = new HashSet<>();
            final boolean goUp = subj == null;
            try (StoreTrace.Reason why = StoreTrace.reason(() -> "inference: transitive closure of <" + prop + "> "
                    + (goUp ? "up to " + obj : "from " + subj) + ", one lookup per hop")) {
                chainTransitiveProperty(subj, prop, obj, (goUp) ? (obj) : (subj), sts, goUp, contxts);
            }
            return sts;
        } else {
            return null;
        }
    }

    /**
     * TODO: This chaining can be slow at query execution. the other option is to perform this in the query itself, but that will be constrained to how many levels we decide to go
     */
    public Set<Resource> findSameAs(final Resource value, final Resource... contxts) throws InferenceEngineException{
        final Set<Resource> sameAs = new HashSet<>();
        sameAs.add(value);
        try (StoreTrace.Reason why = StoreTrace.reason(() -> "inference: resources owl:sameAs " + value)) {
            findSameAsChaining(value, sameAs, contxts);
        }
        return sameAs;
    }

    public CloseableIteration<Statement> queryDao(final Resource subject, final IRI predicate, final Value object, final Resource... contexts) throws QueryEvaluationException {
        return RyaDAOHelper.query(ryaDAO, subject, predicate, object, conf, contexts);
    }

    /**
     * TODO: This chaining can be slow at query execution. the other option is to perform this in the query itself, but that will be constrained to how many levels we decide to go
     */
    public void findSameAsChaining(final Resource subj, final Set<Resource> currentSameAs, final Resource[] contxts) throws InferenceEngineException{
        CloseableIteration<Statement> subjIter = null;
        CloseableIteration<Statement> objIter = null;
        try {
            subjIter = queryDao(subj, OWL.SAMEAS, null, contxts);
            while (subjIter.hasNext()){
                final Statement st = subjIter.next();
                // A literal or a triple term can be the object of owl:sameAs, and is the same as nothing here.
                if (st.getObject() instanceof Resource && !currentSameAs.contains(st.getObject())){
                    final Resource castedObj = (Resource) st.getObject();
                    currentSameAs.add(castedObj);
                    findSameAsChaining(castedObj, currentSameAs, contxts);
                }
            }
            objIter = queryDao(null, OWL.SAMEAS, subj, contxts);
            while (objIter.hasNext()){
                final Statement st = objIter.next();
                if (!currentSameAs.contains(st.getSubject())){
                    final Resource sameAsSubj = st.getSubject();
                    currentSameAs.add(sameAsSubj);
                    findSameAsChaining(sameAsSubj, currentSameAs, contxts);
                }
            }
        } catch (final QueryEvaluationException e) {
            throw new InferenceEngineException(e);
        } finally {
            if (subjIter != null) {
                try {
                    subjIter.close();
                } catch (final QueryEvaluationException e) {
                    throw new InferenceEngineException("Error while closing \"same as chaining\" statement subject iterator.", e);
                }
            }
            if (objIter != null) {
                try {
                    objIter.close();
                } catch (final QueryEvaluationException e) {
                    throw new InferenceEngineException("Error while closing \"same as chaining\" statement object iterator.", e);
                }
            }
        }
    }

    protected void chainTransitiveProperty(final Resource subj, final IRI prop, final Value obj, final Value core, final Set<Statement> sts, final boolean goUp, final Resource[] contxts) throws InferenceEngineException {
        CloseableIteration<Statement> iter = null;
        try {
            iter = queryDao(subj, prop, obj, contxts);
            while (iter.hasNext()) {
                final Statement st = iter.next();
                sts.add(VF.createStatement((goUp) ? (st.getSubject()) : (Resource) (core), prop, (!goUp) ? (st.getObject()) : (core)));
                if (goUp) {
                    chainTransitiveProperty(null, prop, st.getSubject(), core, sts, goUp, contxts);
                } else if (st.getObject() instanceof Resource) {
                    // Only a resource can be the subject of a further step.
                    chainTransitiveProperty((Resource) st.getObject(), prop, null, core, sts, goUp, contxts);
                }
            }
        } catch (final QueryEvaluationException e) {
            throw new InferenceEngineException(e);
        } finally {
            if (iter != null) {
                try {
                    iter.close();
                } catch (final QueryEvaluationException e) {
                    throw new InferenceEngineException("Error while closing \"chain transitive\" property statement iterator.", e);
                }
            }
        }
    }

    public boolean isInitialized() {
        return isInitialized.get();
    }

    public void setInitialized(final boolean isInitialized) {
        this.isInitialized.set(isInitialized);
    }

    public synchronized RyaDAO<?> getRyaDAO() {
        return ryaDAO;
    }

    public synchronized void setRyaDAO(final RyaDAO<?> ryaDAO) {
        this.ryaDAO = ryaDAO;
    }

    public synchronized RdfCloudTripleStoreConfiguration getConf() {
        return conf;
    }

    public synchronized void setConf(final RdfCloudTripleStoreConfiguration conf) {
        this.conf = conf;
    }

    public ValueGraph getSubClassOfGraph() {
        return ontology.subClassOfGraph;
    }

    public Map<IRI, List<IRI>> getPropertyChainMap() {
        return Collections.unmodifiableMap(ontology.propertyChainPropertyToChain);
    }

    public List<IRI> getPropertyChain(final IRI chainProp) {
        return ontology.propertyChainPropertyToChain.getOrDefault(chainProp, List.of());
    }

    public ValueGraph getSubPropertyOfGraph() {
        return ontology.subPropertyOfGraph;
    }

    public long getRefreshGraphSchedule() {
        return refreshGraphSchedule.get();
    }

    public void setRefreshGraphSchedule(final long refreshGraphSchedule) {
        this.refreshGraphSchedule.set(refreshGraphSchedule);
    }

    public Set<IRI> getSymmetricPropertySet() {
        return Collections.unmodifiableSet(ontology.symmetricPropertySet);
    }

    public Map<IRI, IRI> getInverseOfMap() {
        return Collections.unmodifiableMap(ontology.inverseOfMap);
    }

    public Set<IRI> getTransitivePropertySet() {
        return Collections.unmodifiableSet(ontology.transitivePropertySet);
    }

    public boolean isSchedule() {
        return schedule.get();
    }

    public void setSchedule(final boolean schedule) {
        this.schedule.set(schedule);
    }

    /**
     * For a given type, return any properties and values such that owl:hasValue restrictions on
     * those properties could imply this type. No matter how many restrictions are returned, each
     * one is considered individually sufficient: if a resource has the property and the value, then
     * it belongs to the provided type. Takes type hierarchy into account, so the value may imply a
     * subtype which in turn implies the provided type.
     * @param type The type (IRI or bnode) to check against the known restrictions
     * @return For each relevant property, a set of values such that whenever a resource has that
     *      value for that property, it is implied to belong to the type.
     */
    public Map<IRI, Set<Value>> getHasValueByType(final Resource type) {
        final Ontology state = ontology;
        final Map<IRI, Set<Value>> implications = new HashMap<>();
        if (state.hasValueByType != null) {
            final Set<Resource> types = new HashSet<>();
            types.add(type);
            if (type instanceof IRI) {
                types.addAll(findParents(state.subClassOfGraph, (IRI) type));
            }
            for (final Resource relevantType : types) {
                if (state.hasValueByType.containsKey(relevantType)) {
                    for (final Map.Entry<IRI, Value> propertyToValue : state.hasValueByType.get(relevantType).entrySet()) {
                        if (!implications.containsKey(propertyToValue.getKey())) {
                            implications.put(propertyToValue.getKey(), new HashSet<>());
                        }
                        implications.get(propertyToValue.getKey()).add(propertyToValue.getValue());
                    }
                }
            }
        }
        return implications;
    }

    /**
     * For a given property, return any types and values such that some owl:hasValue restriction
     * states that members of the type are implied to have the associated specific value(s) for
     * this property. Takes class hierarchy into account, which means one type may imply multiple
     * values by way of supertypes with their own restrictions. Does not consider the property
     * hierarchy, so only restrictions that directly reference the given property (using
     * owl:onProperty) are relevant.
     * @param property The property whose owl:hasValue restrictions to return
     * @return A mapping from type (URIs or bnodes) to the set of any values that belonging to that
     *      type implies.
     */
    public Map<Resource, Set<Value>> getHasValueByProperty(final IRI property) {
        final Ontology state = ontology;
        final Map<Resource, Set<Value>> implications = new HashMap<>();
        if (state.hasValueByProperty.containsKey(property)) {
            for (final Map.Entry<Resource, Value> typeToValue : state.hasValueByProperty.get(property).entrySet()) {
                final Resource type = typeToValue.getKey();
                if (!implications.containsKey(type)) {
                    implications.put(type, new HashSet<>());
                }
                implications.get(type).add(typeToValue.getValue());
                if (type instanceof IRI) {
                    for (final IRI subtype : findParents(state.subClassOfGraph, (IRI) type)) {
                        if (!implications.containsKey(subtype)) {
                            implications.put(subtype, new HashSet<>());
                        }
                        implications.get(subtype).add(typeToValue.getValue());
                    }
                }
            }
        }
        return implications;
    }

    /**
     * For a given type, get all properties which have that type as a domain. That type can be
     * inferred for any resource which is a subject of any triple involving one of these properties.
     * Accounts for class and property hierarchy, for example that a subproperty implicitly has its
     * superproperty's domain, as well as inverse properties, where a property's range is its
     * inverse property's domain.
     * @param domainType The type to check against the known domains
     * @return The set of properties with domain of that type, meaning that any triple whose
     *      predicate belongs to that set implies that the triple's subject belongs to the type.
     */
    public Set<IRI> getPropertiesWithDomain(final IRI domainType) {
        final Ontology state = ontology;
        final Set<IRI> properties = new HashSet<>();
        if (state.domainByType.containsKey(domainType)) {
            properties.addAll(state.domainByType.get(domainType));
        }
        return properties;
    }

    /**
     * For a given type, get all properties which have that type as a range. That type can be
     * inferred for any resource which is an object of any triple involving one of these properties.
     * Accounts for class and property hierarchy, for example that a subproperty implicitly has its
     * superproperty's range, as well as inverse properties, where a property's domain is its
     * inverse property's range.
     * @param rangeType The type to check against the known ranges
     * @return The set of properties with range of that type, meaning that any triple whose
     *      predicate belongs to that set implies that the triple's object belongs to the type.
     */
    public Set<IRI> getPropertiesWithRange(final IRI rangeType) {
        final Ontology state = ontology;
        final Set<IRI> properties = new HashSet<>();
        if (state.rangeByType.containsKey(rangeType)) {
            properties.addAll(state.rangeByType.get(rangeType));
        }
        return properties;
    }

    /**
     * Given some schema mapping types to (type, property) pairs that somehow imply the key type,
     * and given a particular type being queried for, expand the combinations of types and
     * properties that can imply the query type by including any pairs that could imply subtypes of
     * the query type (using the subclass graph), and by expanding each property into a set of all
     * subproperties that imply it (using the subproperty graph). Does not consider subtypes of
     * potential triggering types.
     * @param queryType The type whose possible derivations are needed
     * @param schemaMap Map of schema information such that each key represents a type that can
     *      somehow be derived from (other type x property) combinations, and the value provides
     *      those combinations that can be used for the implication.
     * @return Combinations of types and properties that can directly or indirectly imply the query
     *      type according to the schema provided and the subclass/superproperty graphs. Any
     *      individual type/property combination is sufficient. Returns an empty map if either
     *      parameter is {@code null}.
     */
    private Map<Resource, Set<IRI>> getTypePropertyImplyingType(final Ontology state, final Resource queryType, final Map<Resource, Map<Resource, IRI>> schemaMap) {
        final Map<Resource, Set<IRI>> implications = new HashMap<>();
        if (schemaMap != null && queryType != null) {
            // Check for any subtypes which would in turn imply the type being queried for
            final HashSet<Resource> queryTypes = new HashSet<>();
            queryTypes.add(queryType);
            if (queryType instanceof IRI) {
                queryTypes.addAll(findParents(state.subClassOfGraph, (IRI) queryType));
            }
            for (final Resource querySubType : queryTypes) {
                if (schemaMap.containsKey(querySubType)) {
                    final Map<Resource, IRI> otherTypeToProperty = schemaMap.get(querySubType);
                    for (final Resource otherType : otherTypeToProperty.keySet()) {
                        if (!implications.containsKey(otherType)) {
                            implications.put(otherType, new HashSet<>());
                        }
                        final IRI property = otherTypeToProperty.get(otherType);
                        if (property != null) {
                            implications.get(otherType).add(property);
                            // Also add subproperties that would in turn imply the property
                            implications.get(otherType).addAll(findParents(state.subPropertyOfGraph, property));
                        }
                    }
                }
            }
        }
        return implications;
    }

    /**
     * For a given type, return information about any owl:someValuesFrom restriction that could
     * imply an individual's membership in that type: When a property restriction R applies to
     * property p and states "R owl:someValuesFrom T", then whenever the object of a triple belongs
     * to T, and the predicate is p, then the subject of the triple is implied to have the type R
     * (it belongs to the class defined by the restriction).
     * @param restrictionType The type to be inferred, which is the type of the subject of the
     *      triple, or the type for which all members are stated to have some value of the
     *      appropriate type. Takes class hierarchy into account, so possible inferences include
     *      any ways of inferring subtypes of the restriction type, and object types that trigger
     *      inference include any subtypes of relevant value types. Also considers property
     *      hierarchy, so properties that trigger inference will include subproperties of those
     *      referenced by relevant restrictions.
     * @return A map from object type (the object of the someValuesFrom condition or the subtype of
     *      such a type) to the set of properties (including any property referenced by such a
     *      restriction and all of its subproperties) such that for any individual which belongs to
     *      the object type, any subject which has some value of that type for that property belongs
     *      to the restriction type. Empty map if the parameter is {@code null} or if the
     *      someValuesFrom schema has not been populated.
     */
    public Map<Resource, Set<IRI>> getSomeValuesFromByRestrictionType(final Resource restrictionType) {
        final Ontology state = ontology;
        return getTypePropertyImplyingType(state, restrictionType, state.someValuesFromByRestrictionType);
    }

    /**
     * For a given type, return information about any owl:allValuesFrom restriction that could imply
     * an individual's membership in that type: If the subject of a triple belongs to the type
     * associated with the restriction itself, and the predicate is the one referenced by the
     * restriction, then the object of the triple is implied to have the value type.
     * @param valueType The type to be inferred, which is the type of the object of the triple, or
     *      the type from which all values are stated to belong. Takes class hierarchy into account,
     *      so possible inferences include any ways of inferring subtypes of the value type, and
     *      subject types that trigger inference include any subtypes of relevant restrictions.
     *      Also considers property hierarchy, so properties that trigger inference will include
     *      subproperties of those referenced by relevant restrictions.
     * @return A map from subject type (a property restriction type or a subtype of one) to the set
     *      of properties (including any property referenced by such a restriction and all of its
     *      subproperties) such that for any individual which belongs to the subject type, all
     *      values it has for any of those properties belong to the value type. Empty map if the
     *      parameter is {@code null} or if the allValuesFrom schema has not been populated.
     */
    public Map<Resource, Set<IRI>> getAllValuesFromByValueType(final Resource valueType) {
        final Ontology state = ontology;
        return getTypePropertyImplyingType(state, valueType, state.allValuesFromByValueType);
    }

    /**
     * For a given type, return all sets of types such that owl:intersectionOf
     * restrictions on those properties could imply this type.  A type can have
     * multiple intersections and each intersection is a set of types so a list
     * of all the type sets is returned.
     * @param type The type (IRI or bnode) to check against the known
     * intersections.
     * @return A {@link List} of {@link Resource} type {@link Set}s that
     * represents all the known intersections that imply the specified type.
     * {@code null} is returned if no intersections were found for the specified
     * type.
     */
    public List<Set<Resource>> getIntersectionsImplying(final Resource type) {
        return ontology.intersections.get(type);
    }

    /**
     * For a given type, return all sets of types such that owl:oneOf
     * restrictions on those properties could imply this type. A enumeration
     * of all the types that are part of the specified class type.
     * @param type The type (IRI or bnode) to check against the known oneOf
     * sets.
     * @return A {@link Set} of {@link Resource} types that represents the
     * enumeration of resources that belong to the class type.
     * An empty set is returned if no enumerations were found for the specified
     * type.
     */
    public Set<Resource> getEnumeration(final Resource type) {
        return ontology.enumerations.getOrDefault(type, Set.of());

    }

    /**
     * Checks if the specified type is an enumerated type.
     * @param type The type (IRI or bnode) to check against the known oneOf
     * sets.
     * @return {@code true} if the type is an enumerated type. {@code false}
     * otherwise.
     */
    public boolean isEnumeratedType(final Resource type) {
        return ontology.enumerations.containsKey(type);
    }
}
