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
 * Generates a deterministic RDF 1.2 N-Triples dataset (reified triple terms {@code <<( s p o )>>}
 * with provenance/confidence/date annotations and {@code rdf:dirLangString} titles) plus 8 SPARQL
 * 1.2 query templates ({@code R01..R08}) for comparing Tripatha against Oxigraph.
 */
public final class Rdf12Gen {
    private static final String EX = "http://example.org/rdf12/";
    private static final String RDF_REIFIES = "http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies";
    private static final String XSD_DOUBLE = "http://www.w3.org/2001/XMLSchema#double";
    private static final String XSD_DATE = "http://www.w3.org/2001/XMLSchema#date";

    public static void main(final String[] args) throws Exception {
        final Path outDir = Path.of(args[0]);
        final int entities = args.length > 1 ? Integer.parseInt(args[1]) : 150_000;
        final int perTemplate = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        final int orgs = 500;
        final int sources = 200;

        Files.createDirectories(outDir);
        final Path dataFile = outDir.resolve("data.nt.gz");
        final Path queriesDir = outDir.resolve("queries");
        Files.createDirectories(queriesDir);

        final Random rng = new Random(20261219L);
        long statements = 0;
        long claimId = 0;

        try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(
                new GZIPOutputStream(new BufferedOutputStream(Files.newOutputStream(dataFile), 1 << 16)),
                StandardCharsets.UTF_8), 1 << 16)) {
            for (int e = 0; e < entities; e++) {
                final String subj = "<" + EX + "e/" + e + ">";
                final String org = "<" + EX + "org/" + (e % orgs) + ">";

                // Base org link + reified worksAt claim with 3 annotations
                w.write(subj + " <" + EX + "worksAt> " + org + " .\n");
                statements++;
                statements += writeClaim(w, ++claimId, subj + " <" + EX + "worksAt> " + org,
                        e % sources, 0.50 + 0.01 * (rng.nextInt(50)), 2015 + (e % 11), 1 + (e % 12), 1 + (e % 28));

                // Directional language string title (half ltr, half rtl)
                if ((e & 1) == 0) {
                    w.write(subj + " <" + EX + "title> \"Engineer " + e + "\"@en--ltr .\n");
                } else {
                    w.write(subj + " <" + EX + "title> \"مهندس " + e + "\"@ar--rtl .\n");
                }
                statements++;

                // 5 reified :knows claims per entity
                for (int k = 0; k < 5; k++) {
                    final int target = (e + 1 + k * 7 + rng.nextInt(97)) % entities;
                    final String obj = "<" + EX + "e/" + target + ">";
                    final double conf = 0.50 + 0.01 * rng.nextInt(50);
                    final int src = rng.nextInt(sources);
                    statements += writeClaim(w, ++claimId, subj + " <" + EX + "knows> " + obj,
                            src, conf, 2018 + rng.nextInt(8), 1 + rng.nextInt(12), 1 + rng.nextInt(28));
                }
            }
        }

        Files.writeString(outDir.resolve("statements"), Long.toString(statements) + "\n", StandardCharsets.UTF_8);

        // Generate 8 SPARQL 1.2 templates × perTemplate instances (deterministic picks)
        final String prefixes = "PREFIX ex: <" + EX + ">\n"
                + "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n\n";
        final Random qrng = new Random(424242L);
        for (int i = 1; i <= perTemplate; i++) {
            final int e = qrng.nextInt(entities);
            final int org = qrng.nextInt(orgs);
            final int src = qrng.nextInt(sources);
            // Recompute first :knows target for exact lookup (or use worksAt exact lookup which is deterministic: e % orgs)
            final String eIri = "<" + EX + "e/" + e + ">";
            final String eOrg = "<" + EX + "org/" + (e % orgs) + ">";
            final String qOrg = "<" + EX + "org/" + org + ">";
            final String qSrc = "<" + EX + "src/" + src + ">";

            writeQuery(queriesDir, "R01", i, prefixes +
                    "SELECT ?c ?p ?o ?conf ?src WHERE {\n" +
                    "  ?c rdf:reifies <<( " + eIri + " ?p ?o )>> .\n" +
                    "  ?c ex:confidence ?conf .\n" +
                    "  ?c ex:source ?src .\n" +
                    "}\n");

            writeQuery(queriesDir, "R02", i, prefixes +
                    "SELECT ?c ?other ?since ?conf WHERE {\n" +
                    "  ?c rdf:reifies <<( " + eIri + " ex:knows ?other )>> .\n" +
                    "  ?c ex:since ?since .\n" +
                    "  ?c ex:confidence ?conf .\n" +
                    "}\n");

            writeQuery(queriesDir, "R03", i, prefixes +
                    "SELECT ?c ?src ?conf ?since WHERE {\n" +
                    "  ?c rdf:reifies <<( " + eIri + " ex:worksAt " + eOrg + " )>> .\n" +
                    "  ?c ex:source ?src .\n" +
                    "  ?c ex:confidence ?conf .\n" +
                    "  ?c ex:since ?since .\n" +
                    "}\n");

            writeQuery(queriesDir, "R04", i, prefixes +
                    "SELECT ?c ?s ?o WHERE {\n" +
                    "  ?c ex:source " + qSrc + " ;\n" +
                    "     rdf:reifies ?t .\n" +
                    "  FILTER(isTRIPLE(?t))\n" +
                    "  BIND(SUBJECT(?t) AS ?s)\n" +
                    "  BIND(OBJECT(?t) AS ?o)\n" +
                    "} LIMIT 100\n");

            writeQuery(queriesDir, "R05", i, prefixes +
                    "SELECT ?mid ?org ?conf WHERE {\n" +
                    "  ?c1 rdf:reifies <<( " + eIri + " ex:knows ?mid )>> .\n" +
                    "  ?c2 rdf:reifies <<( ?mid ex:worksAt ?org )>> .\n" +
                    "  ?c2 ex:confidence ?conf .\n" +
                    "}\n");

            writeQuery(queriesDir, "R06", i, prefixes +
                    "SELECT ?c ?p ?o ?conf WHERE {\n" +
                    "  ?c rdf:reifies <<( " + eIri + " ?p ?o )>> .\n" +
                    "  ?c ex:confidence ?conf .\n" +
                    "  FILTER(?conf >= 0.85)\n" +
                    "}\n");

            writeQuery(queriesDir, "R07", i, prefixes +
                    "SELECT ?e ?t WHERE {\n" +
                    "  ?e ex:worksAt " + qOrg + " ;\n" +
                    "     ex:title ?t .\n" +
                    "  FILTER(hasLANGDIR(?t) && LANGDIR(?t) = \"rtl\")\n" +
                    "}\n");

            writeQuery(queriesDir, "R08", i, prefixes +
                    "SELECT (COUNT(?c) AS ?n) WHERE {\n" +
                    "  ?c rdf:reifies <<( " + eIri + " ?p ?o )>> .\n" +
                    "}\n");
        }
        System.out.printf(Locale.ROOT, "Generated %,d RDF 1.2 statements (%d entities, %d claims) in %s%n",
                statements, entities, claimId, dataFile);
    }

    private static int writeClaim(final BufferedWriter w, final long id, final String tripleTerm,
            final int src, final double conf, final int year, final int month, final int day) throws Exception {
        final String claim = "<" + EX + "c/" + id + ">";
        w.write(claim + " <" + RDF_REIFIES + "> <<( " + tripleTerm + " )>> .\n");
        w.write(claim + " <" + EX + "source> <" + EX + "src/" + src + "> .\n");
        w.write(claim + String.format(Locale.ROOT, " <" + EX + "confidence> \"%.2f\"^^<" + XSD_DOUBLE + "> .\n", conf));
        w.write(claim + String.format(Locale.ROOT, " <" + EX + "since> \"%04d-%02d-%02d\"^^<" + XSD_DATE + "> .\n", year, month, day));
        return 4;
    }

    private static void writeQuery(final Path dir, final String tpl, final int idx, final String sparql) throws Exception {
        Files.writeString(dir.resolve(String.format(Locale.ROOT, "%s-%02d.rq", tpl, idx)), sparql, StandardCharsets.UTF_8);
    }
}
