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
package org.tripatha.loader.bench;

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

/**
 * Generates a deterministic LUBM-style university ontology + synthetic dataset and 8 OWL/RDFS
 * inference query templates ({@code I01..I08}) exercising {@code rdfs:subClassOf},
 * {@code rdfs:subPropertyOf}, {@code owl:TransitiveProperty}, {@code owl:inverseOf}, and
 * {@code owl:SymmetricProperty} with zero load-time materialization.
 */
public final class LubmGen {
    private static final String UB = "http://example.org/lubm#";
    private static final String INST = "http://example.org/lubm/inst/";
    private static final String RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    private static final String RDFS_SUBCLASS = "http://www.w3.org/2000/01/rdf-schema#subClassOf";
    private static final String RDFS_SUBPROP = "http://www.w3.org/2000/01/rdf-schema#subPropertyOf";
    private static final String OWL_TRANSITIVE = "http://www.w3.org/2002/07/owl#TransitiveProperty";
    private static final String OWL_SYMMETRIC = "http://www.w3.org/2002/07/owl#SymmetricProperty";
    private static final String OWL_INVERSE = "http://www.w3.org/2002/07/owl#inverseOf";

    public static void main(final String[] args) throws Exception {
        final Path outDir = Path.of(args[0]);
        final int universities = args.length > 1 ? Integer.parseInt(args[1]) : 50;
        final int perTemplate = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        final int deptsPerUni = 15;
        final int groupsPerDept = 3;
        final int facultyPerDept = 20;
        final int coursesPerFaculty = 2;
        final int studentsPerDept = 400;
        final int pubsPerDept = 250;

        Files.createDirectories(outDir);
        final Path dataFile = outDir.resolve("data.nt.gz");
        final Path queriesDir = outDir.resolve("queries");
        Files.createDirectories(queriesDir);

        final Random rng = new Random(20261220L);
        long statements = 0;

        try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(
                new GZIPOutputStream(new BufferedOutputStream(Files.newOutputStream(dataFile), 1 << 16)),
                StandardCharsets.UTF_8), 1 << 16)) {
            // TBox: OWL/RDFS ontology axioms
            statements += writeTBox(w);

            // ABox: Universities, departments, research groups, faculty, courses, students, publications
            for (int u = 0; u < universities; u++) {
                final String uni = iri("u" + u);
                statements += triple(w, uni, RDF_TYPE, ub("University"));
                statements += lit(w, uni, ub("name"), "University" + u);

                for (int d = 0; d < deptsPerUni; d++) {
                    final String dept = iri("u" + u + "/d" + d);
                    statements += triple(w, dept, RDF_TYPE, ub("Department"));
                    statements += triple(w, dept, ub("subOrganizationOf"), uni);
                    statements += lit(w, dept, ub("name"), "Department" + d);

                    for (int g = 0; g < groupsPerDept; g++) {
                        final String grp = iri("u" + u + "/d" + d + "/g" + g);
                        statements += triple(w, grp, RDF_TYPE, ub("ResearchGroup"));
                        statements += triple(w, grp, ub("subOrganizationOf"), dept);
                    }

                    // Faculty: 5 FullProfessor, 6 AssociateProfessor, 6 AssistantProfessor, 3 Lecturer
                    for (int f = 0; f < facultyPerDept; f++) {
                        final String fac = iri("u" + u + "/d" + d + "/f" + f);
                        final String cls = f < 5 ? "FullProfessor"
                                : f < 11 ? "AssociateProfessor"
                                : f < 17 ? "AssistantProfessor" : "Lecturer";
                        statements += triple(w, fac, RDF_TYPE, ub(cls));
                        statements += lit(w, fac, ub("name"), "Faculty_" + u + "_" + d + "_" + f);
                        statements += lit(w, fac, ub("emailAddress"), "f" + f + "@d" + d + ".u" + u + ".edu");
                        statements += triple(w, fac, f == 0 ? ub("headOf") : ub("worksFor"), dept);
                        statements += triple(w, fac, ub("doctoralDegreeFrom"), iri("u" + rng.nextInt(universities)));

                        // Asymmetric stored collaboration edge (f -> same f in next dept) to test owl:SymmetricProperty
                        final String peer = iri("u" + u + "/d" + ((d + 1) % deptsPerUni) + "/f" + f);
                        statements += triple(w, fac, ub("collaboratesWith"), peer);

                        for (int c = 0; c < coursesPerFaculty; c++) {
                            final String course = iri("u" + u + "/d" + d + "/c" + (f * coursesPerFaculty + c));
                            statements += triple(w, course, RDF_TYPE, c == 0 ? ub("Course") : ub("GraduateCourse"));
                            statements += triple(w, fac, ub("teacherOf"), course);
                        }
                    }

                    // Students: 280 UndergraduateStudent, 100 GraduateStudent, 20 ResearchAssistant
                    final int totalCourses = facultyPerDept * coursesPerFaculty;
                    for (int s = 0; s < studentsPerDept; s++) {
                        final String stu = iri("u" + u + "/d" + d + "/s" + s);
                        final String cls = s < 280 ? "UndergraduateStudent"
                                : s < 380 ? "GraduateStudent" : "ResearchAssistant";
                        statements += triple(w, stu, RDF_TYPE, ub(cls));
                        statements += lit(w, stu, ub("name"), "Student_" + u + "_" + d + "_" + s);
                        statements += lit(w, stu, ub("emailAddress"), "s" + s + "@d" + d + ".u" + u + ".edu");
                        if (s >= 380) {
                            statements += triple(w, stu, ub("teachingAssistantOf"), dept);
                        } else {
                            statements += triple(w, stu, ub("memberOf"), dept);
                        }
                        statements += triple(w, stu, ub("advisor"), iri("u" + u + "/d" + d + "/f" + (s % 17)));
                        final int c1 = rng.nextInt(totalCourses);
                        final int c2 = (c1 + 1 + rng.nextInt(totalCourses - 1)) % totalCourses;
                        statements += triple(w, stu, ub("takesCourse"), iri("u" + u + "/d" + d + "/c" + c1));
                        statements += triple(w, stu, ub("takesCourse"), iri("u" + u + "/d" + d + "/c" + c2));
                        if (s >= 280) {
                            statements += triple(w, stu, ub("undergraduateDegreeFrom"), iri("u" + rng.nextInt(universities)));
                        }
                    }

                    // Publications
                    for (int p = 0; p < pubsPerDept; p++) {
                        final String pub = iri("u" + u + "/d" + d + "/p" + p);
                        statements += triple(w, pub, RDF_TYPE, ub("Publication"));
                        statements += triple(w, pub, ub("publicationAuthor"), iri("u" + u + "/d" + d + "/f" + (p % facultyPerDept)));
                        statements += triple(w, pub, ub("publicationAuthor"), iri("u" + u + "/d" + d + "/s" + (280 + (p % 120))));
                    }
                }
            }
        }

        Files.writeString(outDir.resolve("statements"), Long.toString(statements) + "\n", StandardCharsets.UTF_8);

        final String prefixes = "PREFIX ub: <" + UB + ">\n"
                + "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n\n";
        final Random qrng = new Random(777777L);
        for (int i = 1; i <= perTemplate; i++) {
            final int u = qrng.nextInt(universities);
            final int d = qrng.nextInt(deptsPerUni);
            final int f = qrng.nextInt(17); // guaranteed Professor subclass
            final String uni = iri("u" + u);
            final String dept = iri("u" + u + "/d" + d);
            final String prof = iri("u" + u + "/d" + d + "/f" + f);

            // I01: rdfs:subClassOf (Full/Associate/AssistantProfessor -> Professor) + star join
            writeQuery(queriesDir, "I01", i, prefixes +
                    "SELECT ?x ?name ?email WHERE {\n" +
                    "  ?x a ub:Professor ;\n" +
                    "     ub:worksFor " + dept + " ;\n" +
                    "     ub:name ?name ;\n" +
                    "     ub:emailAddress ?email .\n" +
                    "}\n");

            // I02: Multi-level rdfs:subClassOf (Person) + rdfs:subPropertyOf (memberOf)
            writeQuery(queriesDir, "I02", i, prefixes +
                    "SELECT ?x WHERE {\n" +
                    "  ?x a ub:Person ;\n" +
                    "     ub:memberOf " + dept + " .\n" +
                    "}\n");

            // I03: owl:inverseOf (hasAlumnus <-> degreeFrom) + rdfs:subPropertyOf (undergrad/doctoralDegreeFrom)
            writeQuery(queriesDir, "I03", i, prefixes +
                    "SELECT ?x WHERE {\n" +
                    "  " + uni + " ub:hasAlumnus ?x .\n" +
                    "  ?x a ub:Person .\n" +
                    "}\n");

            // I04: owl:TransitiveProperty (subOrganizationOf: ResearchGroup -> Department -> University)
            writeQuery(queriesDir, "I04", i, prefixes +
                    "SELECT ?x WHERE {\n" +
                    "  ?x a ub:ResearchGroup ;\n" +
                    "     ub:subOrganizationOf " + uni + " .\n" +
                    "}\n");

            // I05: owl:SymmetricProperty (collaboratesWith: finds both outgoing and incoming peers)
            writeQuery(queriesDir, "I05", i, prefixes +
                    "SELECT ?peer ?name WHERE {\n" +
                    "  " + prof + " ub:collaboratesWith ?peer .\n" +
                    "  ?peer ub:name ?name .\n" +
                    "}\n");

            // I06: Class hierarchy join (Student taking a specific professor's courses)
            writeQuery(queriesDir, "I06", i, prefixes +
                    "SELECT ?s ?c WHERE {\n" +
                    "  " + prof + " ub:teacherOf ?c .\n" +
                    "  ?s ub:takesCourse ?c ;\n" +
                    "     a ub:Student .\n" +
                    "}\n");

            // I07: Whole-store inferred class COUNT (Student = Undergrad U Grad U RA)
            writeQuery(queriesDir, "I07", i, prefixes +
                    "SELECT (COUNT(?x) AS ?n) WHERE {\n" +
                    "  ?x a ub:Student .\n" +
                    "}\n");

            // I08: Combined owl:inverseOf(member <-> memberOf) + subPropertyOf + subClassOf(Faculty)
            writeQuery(queriesDir, "I08", i, prefixes +
                    "SELECT ?x ?name WHERE {\n" +
                    "  " + dept + " ub:member ?x .\n" +
                    "  ?x a ub:Faculty ;\n" +
                    "     ub:name ?name .\n" +
                    "}\n");
        }
        System.out.printf(Locale.ROOT, "Generated %,d LUBM OWL/RDFS statements (%d universities) in %s%n",
                statements, universities, dataFile);
    }

    private static int writeTBox(final BufferedWriter w) throws Exception {
        int n = 0;
        // Class hierarchy
        n += triple(w, ub("Student"), RDFS_SUBCLASS, ub("Person"));
        n += triple(w, ub("UndergraduateStudent"), RDFS_SUBCLASS, ub("Student"));
        n += triple(w, ub("GraduateStudent"), RDFS_SUBCLASS, ub("Student"));
        n += triple(w, ub("ResearchAssistant"), RDFS_SUBCLASS, ub("Student"));
        n += triple(w, ub("Employee"), RDFS_SUBCLASS, ub("Person"));
        n += triple(w, ub("Faculty"), RDFS_SUBCLASS, ub("Employee"));
        n += triple(w, ub("Professor"), RDFS_SUBCLASS, ub("Faculty"));
        n += triple(w, ub("FullProfessor"), RDFS_SUBCLASS, ub("Professor"));
        n += triple(w, ub("AssociateProfessor"), RDFS_SUBCLASS, ub("Professor"));
        n += triple(w, ub("AssistantProfessor"), RDFS_SUBCLASS, ub("Professor"));
        n += triple(w, ub("Lecturer"), RDFS_SUBCLASS, ub("Faculty"));
        n += triple(w, ub("Department"), RDFS_SUBCLASS, ub("Organization"));
        n += triple(w, ub("ResearchGroup"), RDFS_SUBCLASS, ub("Organization"));
        n += triple(w, ub("University"), RDFS_SUBCLASS, ub("Organization"));
        n += triple(w, ub("Course"), RDFS_SUBCLASS, ub("Work"));
        n += triple(w, ub("GraduateCourse"), RDFS_SUBCLASS, ub("Course"));
        n += triple(w, ub("Publication"), RDFS_SUBCLASS, ub("Work"));
        // Property hierarchy
        n += triple(w, ub("worksFor"), RDFS_SUBPROP, ub("memberOf"));
        n += triple(w, ub("headOf"), RDFS_SUBPROP, ub("worksFor"));
        n += triple(w, ub("teachingAssistantOf"), RDFS_SUBPROP, ub("memberOf"));
        n += triple(w, ub("undergraduateDegreeFrom"), RDFS_SUBPROP, ub("degreeFrom"));
        n += triple(w, ub("mastersDegreeFrom"), RDFS_SUBPROP, ub("degreeFrom"));
        n += triple(w, ub("doctoralDegreeFrom"), RDFS_SUBPROP, ub("degreeFrom"));
        // OWL property characteristics
        n += triple(w, ub("subOrganizationOf"), RDF_TYPE, OWL_TRANSITIVE);
        n += triple(w, ub("collaboratesWith"), RDF_TYPE, OWL_SYMMETRIC);
        n += triple(w, ub("member"), OWL_INVERSE, ub("memberOf"));
        n += triple(w, ub("hasAlumnus"), OWL_INVERSE, ub("degreeFrom"));
        return n;
    }

    private static String ub(final String local) {
        return UB + local;
    }

    private static String iri(final String path) {
        return "<" + INST + path + ">";
    }

    private static int triple(final BufferedWriter w, final String s, final String p, final String o) throws Exception {
        final String sf = s.startsWith("<") ? s : "<" + s + ">";
        final String of = o.startsWith("<") ? o : "<" + o + ">";
        w.write(sf + " <" + p + "> " + of + " .\n");
        return 1;
    }

    private static int lit(final BufferedWriter w, final String s, final String p, final String val) throws Exception {
        w.write(s + " <" + p + "> \"" + val + "\" .\n");
        return 1;
    }

    private static void writeQuery(final Path dir, final String tpl, final int idx, final String sparql) throws Exception {
        Files.writeString(dir.resolve(String.format(Locale.ROOT, "%s-%02d.rq", tpl, idx)), sparql, StandardCharsets.UTF_8);
    }
}
