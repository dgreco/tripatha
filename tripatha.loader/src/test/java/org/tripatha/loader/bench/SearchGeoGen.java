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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import org.eclipse.rdf4j.model.vocabulary.GEO;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.tripatha.api.domain.RyaIRI;
import org.tripatha.api.domain.RyaStatement;
import org.tripatha.api.domain.RyaType;
import org.tripatha.api.domain.StatementMetadata;
import org.tripatha.rocksdb.RocksStore;
import org.tripatha.store.RyaStoreDAO;
import org.tripatha.store.StoreRdfConfiguration;
import org.tripatha.store.spi.Auths;
import org.tripatha.store.spi.CellScanner;
import org.tripatha.store.spi.CellWriter;
import org.tripatha.store.spi.KeyRange;
import org.tripatha.store.spi.RowMutation;
import org.tripatha.store.spi.ScanSpec;
import org.tripatha.store.spi.TableKind;
import org.tripatha.store.spi.WriterOptions;

/**
 * Generates and loads a deterministic 1.2M-statement full-text + GeoSPARQL + visibility benchmark
 * dataset directly into RocksDB (with text, geo, and entity indexes enabled) along with 8 query
 * templates ({@code T01..T05}, {@code G01..G02}, {@code H01}) for {@code compare-search.sh}.
 */
public final class SearchGeoGen {
    private static final String EX = "http://example.org/geo/";
    private static final RyaIRI P_TYPE = new RyaIRI(RDF.TYPE.stringValue());
    private static final RyaIRI P_LABEL = new RyaIRI(RDFS.LABEL.stringValue());
    private static final RyaIRI P_DESC = new RyaIRI(EX + "description");
    private static final RyaIRI P_CAT = new RyaIRI(EX + "category");
    private static final RyaIRI P_CITY = new RyaIRI(EX + "city");
    private static final RyaIRI P_RATING = new RyaIRI(EX + "rating");
    private static final RyaIRI P_HAS_GEOM = new RyaIRI(GEO.hasGeometry.stringValue());
    private static final RyaIRI P_AS_WKT = new RyaIRI(GEO.AS_WKT.stringValue());
    private static final RyaIRI C_PLACE = new RyaIRI(EX + "Place");

    private static final byte[] CV_PUBLIC = "PUBLIC".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CV_INTERNAL = "INTERNAL".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOADED_ROW = "loaded".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LOADED_COL = "id".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EMPTY = new byte[0];

    private record City(String name, double lon, double lat) {
    }

    private static final City[] CITIES = {
        new City("Rome", 12.4964, 41.9028),
        new City("Milan", 9.1900, 45.4642),
        new City("Paris", 2.3522, 48.8566),
        new City("London", -0.1276, 51.5072),
        new City("Berlin", 13.4050, 52.5200),
        new City("Madrid", -3.7038, 40.4168),
        new City("Vienna", 16.3738, 48.2082),
        new City("Zurich", 8.5417, 47.3769),
        new City("Munich", 11.5820, 48.1351),
        new City("Amsterdam", 4.9041, 52.3676),
        new City("Prague", 14.4378, 50.0755),
        new City("Lisbon", -9.1393, 38.7223),
        new City("Dublin", -6.2603, 53.3498),
        new City("Stockholm", 18.0686, 59.3293),
        new City("Athens", 23.7275, 37.9838),
        new City("Tokyo", 139.6917, 35.6895),
        new City("Kyoto", 135.7681, 35.0116),
        new City("Sydney", 151.2093, -33.8688),
        new City("Melbourne", 144.9631, -37.8136),
        new City("NewYork", -74.0060, 40.7128),
        new City("Boston", -71.0589, 42.3601),
        new City("SanFrancisco", -122.4194, 37.7749),
        new City("Seattle", -122.3321, 47.6062),
        new City("Toronto", -79.3832, 43.6532),
        new City("Vancouver", -123.1207, 49.2827)
    };

    private static final String[] ADJECTIVES = {
        "historic", "modern", "coastal", "alpine", "urban", "quiet", "scenic", "central",
        "northern", "southern", "eastern", "western", "restored", "panoramic", "grand", "classic",
        "civic", "public", "royal", "national", "regional", "cultural", "harbor", "riverside"
    };

    private static final String[] NOUNS = {
        "museum", "library", "gallery", "observatory", "conservatory", "planetarium", "pavilion",
        "cathedral", "citadel", "monument", "theater", "auditorium", "stadium", "aquarium",
        "arboretum", "lighthouse", "viaduct", "academy", "institute", "archive", "courtyard", "plaza"
    };

    private static final String[] TOPICS = {
        "astronomy", "botany", "cartography", "ceramics", "horology", "metallurgy", "oceanography",
        "paleontology", "photonics", "acoustics", "cryptography", "glaciology", "heraldry",
        "lithography", "mineralogy", "seismology", "typography", "hydrology", "aviation", "maritime"
    };

    private static final String[] DETAILS = {
        "featuring permanent exhibitions and archival collections",
        "with public workshops and seasonal guided tours",
        "hosting research seminars and open community lectures",
        "known for vaulted ceilings and limestone facades",
        "surrounded by terraced gardens and stone pathways",
        "connected to pedestrian promenades and transit lines",
        "built with timber trusses and cantilevered steel beams",
        "housing restored instruments and rare manuscripts"
    };

    private static final String[] RARE_TAGS = {
        "heliophysics", "astrolabe", "bioluminescence", "chronometer", "dendrochronology",
        "epigraphy", "frescoes", "geodesy", "ichthyology", "kaleidoscope",
        "labyrinth", "magnetometry", "numismatics", "ornithology", "papyrology"
    };

    private static final String[] PHRASES = {
        "alpine botanical garden",
        "maritime heritage pavilion",
        "celestial navigation gallery",
        "baroque acoustic chamber",
        "solar observatory dome"
    };

    private static final String[] PREFIX_FAMILIES = {
        "architectural", "architecture", "architects",
        "archaeological", "archaeology", "archaeologists",
        "cartographic", "cartography", "cartographers",
        "metallurgical", "metallurgy", "metallurgist",
        "oceanographic", "oceanography", "oceanographer"
    };

    private SearchGeoGen() {
    }

    public static void main(final String[] args) throws Exception {
        if (args.length >= 2 && "--drop-search-indexes".equals(args[0])) {
            final Path storeDir = Path.of(args[1]);
            final String prefix = args.length >= 3 ? args[2] : "search_";
            try (RocksStore store = RocksStore.open(storeDir)) {
                for (final String suffix : List.of("text", "textcount", "geo")) {
                    final String table = prefix + suffix;
                    if (store.tables().exists(table)) {
                        store.tables().delete(table);
                    }
                }
            }
            return;
        }
        final Path outDir = Path.of(args[0]);
        final int places = args.length > 1 ? Integer.parseInt(args[1]) : 150_000;
        final int perTemplate = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        final String prefix = "search_";
        final String fingerprint = "searchgeo-v1-" + places + "-" + perTemplate;

        Files.createDirectories(outDir);
        final Path storeDir = outDir.resolve("tripatha");
        final Path queriesDir = outDir.resolve("queries");
        Files.createDirectories(storeDir);
        Files.createDirectories(queriesDir);

        writeQueries(queriesDir, perTemplate);

        try (RocksStore store = RocksStore.open(storeDir)) {
            final String loadedTable = prefix + "loaded";
            if (fingerprint.equals(readLoaded(store, loadedTable))) {
                System.out.println("Search/Geo store already loaded (" + fingerprint + "); reusing.");
                return;
            }
            for (final String t : store.tables().list()) {
                if (t.startsWith(prefix)) {
                    store.tables().delete(t);
                }
            }
            final StoreRdfConfiguration conf = new StoreRdfConfiguration();
            conf.setTablePrefix(prefix);
            conf.setEntityIndex(true);
            conf.setTextIndex(true);
            conf.setGeoIndex(true);
            conf.setMaintainStats(true);
            conf.setUseStats(true);
            conf.setFlush(false);

            final long t0 = System.nanoTime();
            long statements = 0;
            final RyaStoreDAO dao = new RyaStoreDAO(store, conf);
            dao.init();
            try {
                final Random rng = new Random(20261220L);
                final List<RyaStatement> batch = new ArrayList<>(40_000);
                for (int i = 0; i < places; i++) {
                    final City city = CITIES[i % CITIES.length];
                    // Spread places within ~25 km around each city (~0.25 deg)
                    final double dLon = (rng.nextDouble() - 0.5) * 0.50;
                    final double dLat = (rng.nextDouble() - 0.5) * 0.45;
                    final double lon = city.lon() + dLon;
                    final double lat = city.lat() + dLat;

                    final String adj = ADJECTIVES[rng.nextInt(ADJECTIVES.length)];
                    final String noun = NOUNS[rng.nextInt(NOUNS.length)];
                    final String topic1 = TOPICS[rng.nextInt(TOPICS.length)];
                    final String topic2 = TOPICS[rng.nextInt(TOPICS.length)];
                    final String detail = DETAILS[rng.nextInt(DETAILS.length)];

                    final StringBuilder desc = new StringBuilder(160);
                    desc.append("The ").append(adj).append(' ').append(city.name()).append(' ').append(noun)
                            .append(" explores ").append(topic1).append(" and ").append(topic2)
                            .append(", ").append(detail);
                    // Rare tag on ~1% of places (~100 hits per rare tag out of 150k)
                    if (i % 100 == 0) {
                        desc.append(" including ").append(RARE_TAGS[(i / 100) % RARE_TAGS.length]);
                    }
                    // Exact phrase on ~0.5% of places (~150 hits per phrase out of 150k)
                    if (i % 200 == 7) {
                        desc.append(" at the ").append(PHRASES[(i / 200) % PHRASES.length]);
                    }
                    // Prefix family word on ~1.5% of places (~450 hits per prefix root out of 150k)
                    if (i % 67 == 3) {
                        desc.append(" with ").append(PREFIX_FAMILIES[(i / 67) % PREFIX_FAMILIES.length])
                                .append(" heritage");
                    }
                    // Add "cargo" to ~40% of maritime records for AND NOT selectivity
                    if (("maritime".equals(topic1) || "maritime".equals(topic2)) && (i % 5 < 2)) {
                        desc.append(" and cargo terminal docks");
                    }
                    desc.append('.');

                    final byte[] cv = (i % 5 == 0) ? CV_INTERNAL : CV_PUBLIC;
                    final RyaIRI subj = new RyaIRI(EX + "place/" + i);
                    final RyaIRI geom = new RyaIRI(EX + "geom/" + i);
                    final double rating = Math.round((2.5 + rng.nextDouble() * 2.5) * 10.0) / 10.0;
                    final String wkt = String.format(Locale.ROOT, "POINT(%.5f %.5f)", lon, lat);

                    add(batch, subj, P_TYPE, C_PLACE, cv);
                    add(batch, subj, P_LABEL, new RyaType(city.name() + " " + noun + " #" + i), cv);
                    add(batch, subj, P_DESC, new RyaType(desc.toString()), cv);
                    add(batch, subj, P_CAT, new RyaIRI(EX + "cat/" + noun), cv);
                    add(batch, subj, P_CITY, new RyaIRI(EX + "city/" + city.name()), cv);
                    add(batch, subj, P_RATING, new RyaType(XSD.DECIMAL, String.format(Locale.ROOT, "%.1f", rating)), cv);
                    add(batch, subj, P_HAS_GEOM, geom, cv);
                    add(batch, geom, P_AS_WKT, new RyaType(GEO.WKT_LITERAL, wkt), cv);
                    statements += 8;

                    if (batch.size() >= 32_000) {
                        dao.add(batch.iterator());
                        batch.clear();
                    }
                }
                if (!batch.isEmpty()) {
                    dao.add(batch.iterator());
                    batch.clear();
                }
                dao.flush();
                dao.compact(true);
            } finally {
                dao.destroy();
            }

            if (!store.tables().exists(loadedTable)) {
                store.tables().create(loadedTable, TableKind.METADATA);
            }
            try (CellWriter w = store.newWriter(WriterOptions.DEFAULT)) {
                w.table(loadedTable).write(new RowMutation(LOADED_ROW).put(
                        LOADED_COL, EMPTY, EMPTY, fingerprint.getBytes(StandardCharsets.UTF_8)));
                w.flush();
            }
            final double sec = (System.nanoTime() - t0) / 1e9;
            Files.writeString(outDir.resolve("statements"), statements + "\n", StandardCharsets.UTF_8);
            Files.writeString(outDir.resolve("tripatha-load-seconds"), Math.round(sec) + "\n", StandardCharsets.UTF_8);
            System.out.printf(Locale.ROOT, "Loaded %,d statements (%d places) with text+geo+entity indexes in %.1fs%n",
                    statements, places, sec);
        }
    }

    private static void add(final List<RyaStatement> batch, final RyaIRI s, final RyaIRI p, final RyaType o,
            final byte[] cv) {
        batch.add(new RyaStatement(s, p, o, null, null, new StatementMetadata(), cv));
    }

    private static String readLoaded(final RocksStore store, final String table) {
        if (!store.tables().exists(table)) {
            return null;
        }
        final ScanSpec spec = ScanSpec.builder(Auths.NONE).column(LOADED_COL, EMPTY).build();
        try (CellScanner sc = store.scan(table, KeyRange.row(LOADED_ROW), spec)) {
            return sc.hasNext() ? new String(sc.next().value(), StandardCharsets.UTF_8) : null;
        }
    }

    private static void writeQueries(final Path dir, final int perTemplate) throws Exception {
        final String prefixes = "PREFIX ex: <" + EX + ">\n"
                + "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n"
                + "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\n"
                + "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>\n"
                + "PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>\n"
                + "PREFIX text: <urn:tripatha:text#>\n\n";

        final String[] prefixRoots = { "architect*", "archaeolog*", "cartograph*", "metallurg*", "oceanograph*" };
        final String[][] andPairs = {
            { "astronomy", "photonics" },
            { "botany", "glaciology" },
            { "cartography", "oceanography" },
            { "acoustics", "horology" },
            { "mineralogy", "seismology" }
        };

        for (int i = 1; i <= perTemplate; i++) {
            final int idx = i - 1;
            final City c = CITIES[idx % CITIES.length];
            final String rare = RARE_TAGS[idx % RARE_TAGS.length];
            final String phrase = PHRASES[idx % PHRASES.length];
            final String pfx = prefixRoots[idx % prefixRoots.length];
            final String[] pair = andPairs[idx % andPairs.length];

            // T01: Single selective full-text term + label/rating projection
            write(dir, "T01", i, prefixes +
                    "SELECT ?s ?label ?rating WHERE {\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  ?s ex:rating ?rating .\n" +
                    "  FILTER(text:matches(?d, \"" + rare + "\"))\n" +
                    "}\n");

            // T02: Boolean AND full-text search
            write(dir, "T02", i, prefixes +
                    "SELECT ?s ?label WHERE {\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  FILTER(text:matches(?d, \"" + pair[0] + " AND " + pair[1] + "\"))\n" +
                    "}\n");

            // T03: Exact multi-word phrase full-text search
            write(dir, "T03", i, prefixes +
                    "SELECT ?s ?label ?city WHERE {\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  ?s ex:city ?city .\n" +
                    "  FILTER(text:matches(?d, \"\\\"" + phrase + "\\\"\"))\n" +
                    "}\n");

            // T04: Prefix wildcard full-text search
            write(dir, "T04", i, prefixes +
                    "SELECT ?s ?label WHERE {\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  FILTER(text:matches(?d, \"" + pfx + "\"))\n" +
                    "}\n");

            // T05: Boolean AND NOT full-text search joined with city
            write(dir, "T05", i, prefixes +
                    "SELECT ?s ?label ?rating WHERE {\n" +
                    "  ?s ex:city <" + EX + "city/" + c.name() + "> .\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  ?s ex:rating ?rating .\n" +
                    "  FILTER(text:matches(?d, \"maritime AND NOT cargo\"))\n" +
                    "}\n");

            // G01: GeoSPARQL 2 km radius distance search around city center
            final String pt = String.format(Locale.ROOT, "POINT(%.4f %.4f)", c.lon(), c.lat());
            write(dir, "G01", i, prefixes +
                    "SELECT ?s ?label ?wkt WHERE {\n" +
                    "  ?s geo:hasGeometry ?g .\n" +
                    "  ?g geo:asWKT ?wkt .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  FILTER(geof:distance(?wkt, \"" + pt + "\"^^geo:wktLiteral, uom:metre) < 2000)\n" +
                    "}\n");

            // G02: GeoSPARQL bounding polygon intersection (~3 km x 3 km box)
            final double d = 0.018;
            final String poly = String.format(Locale.ROOT,
                    "POLYGON((%.4f %.4f, %.4f %.4f, %.4f %.4f, %.4f %.4f, %.4f %.4f))",
                    c.lon() - d, c.lat() - d,
                    c.lon() + d, c.lat() - d,
                    c.lon() + d, c.lat() + d,
                    c.lon() - d, c.lat() + d,
                    c.lon() - d, c.lat() - d);
            write(dir, "G02", i, prefixes +
                    "SELECT ?s ?label WHERE {\n" +
                    "  ?s geo:hasGeometry ?g .\n" +
                    "  ?g geo:asWKT ?wkt .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  FILTER(geof:sfIntersects(?wkt, \"" + poly + "\"^^geo:wktLiteral))\n" +
                    "}\n");

            // H01: Hybrid full-text + GeoSPARQL radius + numeric rating filter
            write(dir, "H01", i, prefixes +
                    "SELECT ?s ?label ?rating WHERE {\n" +
                    "  ?s ex:description ?d .\n" +
                    "  ?s geo:hasGeometry ?g .\n" +
                    "  ?g geo:asWKT ?wkt .\n" +
                    "  ?s rdfs:label ?label .\n" +
                    "  ?s ex:rating ?rating .\n" +
                    "  FILTER(text:matches(?d, \"museum\") && geof:distance(?wkt, \"" + pt
                    + "\"^^geo:wktLiteral, uom:metre) < 5000 && ?rating >= 4.0)\n" +
                    "}\n");
        }
    }

    private static void write(final Path dir, final String tmpl, final int idx, final String body) throws Exception {
        Files.writeString(dir.resolve(String.format(Locale.ROOT, "%s-%02d.rq", tmpl, idx)), body,
                StandardCharsets.UTF_8);
    }
}
