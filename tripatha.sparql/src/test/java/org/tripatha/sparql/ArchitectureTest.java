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

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.ArchConfiguration;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

/** The endpoint's test classpath contains all three providers and the complete query path. */
class ArchitectureTest {
    private static final String API = "org.tripatha.api..";
    private static final String STORE = "org.tripatha.store..";
    private static final String SAIL = "org.tripatha.rdftriplestore..";
    private static final String ENDPOINT = "org.tripatha.sparql..";
    private static final String ACCUMULO = "org.tripatha.accumulo..";
    private static final String HBASE = "org.tripatha.hbase..";
    private static final String ROCKS = "org.tripatha.rocksdb..";

    // Only the names of dependencies outside Tripatha matter. Avoid resolving the entire
    // Hadoop, Spring and RDF4J classpaths, without changing settings for other tests.
    private static final JavaClasses PRODUCTION = ArchConfiguration.withThreadLocalScope(config -> {
        config.setResolveMissingDependenciesFromClassPath(false);
        return new ClassFileImporter().withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("org.tripatha.api", "org.tripatha.store", "org.tripatha.rdftriplestore",
                        "org.tripatha.sparql", "org.tripatha.accumulo", "org.tripatha.hbase", "org.tripatha.rocksdb");
    });

    @Test
    void dependenciesPointFromTheEndpointTowardsTheApi() {
        forbid(API, STORE, SAIL, ENDPOINT);
        forbid(STORE, SAIL, ENDPOINT);
        forbid(SAIL, ENDPOINT);
        noClasses().that().resideInAnyPackage(API, STORE, SAIL, ACCUMULO, HBASE, ROCKS)
                .should().dependOnClassesThat().resideInAPackage("org.springframework..").check(PRODUCTION);
    }

    @Test
    void queryAndStorageCodeUseTheSpiWithoutBindingToProviders() {
        noClasses().that().resideInAnyPackage(API, STORE, SAIL, ENDPOINT)
                .should().dependOnClassesThat().resideInAnyPackage(ACCUMULO, HBASE, ROCKS,
                        "org.apache.accumulo..", "org.apache.hadoop.hbase..", "org.rocksdb..")
                .check(PRODUCTION);
    }

    @Test
    void storageSpiNeedsOnlyTheJdk() {
        classes().that().resideInAPackage("org.tripatha.store.spi..")
                .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "org.tripatha.store.spi..")
                .check(PRODUCTION);
    }

    @Test
    void backendsAreIndependentOfOneAnotherAndOfTheQueryLayer() {
        forbid(ACCUMULO, HBASE, ROCKS, SAIL, ENDPOINT);
        forbid(HBASE, ACCUMULO, ROCKS, SAIL, ENDPOINT);
        forbid(ROCKS, ACCUMULO, HBASE, SAIL, ENDPOINT);
    }

    @Test
    void controllerLeavesRepositoryAccessToTheService() {
        noClasses().that().haveSimpleName("SparqlController").should().dependOnClassesThat()
                .resideInAnyPackage("org.eclipse.rdf4j.repository..", SAIL, "org.tripatha.store.spi..")
                .check(PRODUCTION);
    }

    private static void forbid(final String source, final String... targets) {
        noClasses().that().resideInAPackage(source).should().dependOnClassesThat()
                .resideInAnyPackage(targets).check(PRODUCTION);
    }
}
