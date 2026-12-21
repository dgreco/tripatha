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

/*
 * The "Graph" result tab: an interactive, full RDF 1.2 graph explorer for SPARQL query results
 * (SELECT, CONSTRUCT, and DESCRIBE).
 *
 * Represents every RDF 1.2 concept distinctly:
 *   - IRIs (CURIE-shortened, type-colored, optional rdfs:label display)
 *   - Blank nodes (dashed pill; expandable via Tripatha's skolemized bnode IRI)
 *   - Plain, typed, language-tagged, and directional language-tagged literals (rdf:dirLangString
 *     with native Unicode BiDi isolation and @lang--rtl / @lang--ltr badges)
 *   - First-class RDF 1.2 triple terms <<( s p o )>> at arbitrary nesting depth, with asserted vs
 *     unasserted (quoted-only) indicators and toggleable structural links to their constituents
 *   - Reifiers (rdf:reifies) and statement annotations ({| ... |})
 *   - Named graphs (quad provenance)
 *
 * Right-click any node or edge to navigate connected nodes live against /sparql (outgoing,
 * incoming, by specific predicate with counts, RDF 1.2 annotations/reifiers, referencing
 * statements, or ASK asserted check).
 *
 * Load after yasgui.min.js and tripatha-sparql12.js, and before tripatha-ui.js.
 */
(function () {
    "use strict";

    const SVG_NS = "http://www.w3.org/2000/svg";
    const RDF_NS = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
    const RDFS_NS = "http://www.w3.org/2000/01/rdf-schema#";
    const XSD_NS = "http://www.w3.org/2001/XMLSchema#";
    const RDF_TYPE = RDF_NS + "type";
    const RDF_REIFIES = RDF_NS + "reifies";
    const RDFS_LABEL = RDFS_NS + "label";
    const XSD_STRING = XSD_NS + "string";
    const BNODE_NS = "urn:tripatha/bnode/2012/07#";

    const LABEL_PREDICATES = new Set([
        RDFS_LABEL,
        "http://schema.org/name",
        "https://schema.org/name",
        "http://xmlns.com/foaf/0.1/name",
        "http://purl.org/dc/terms/title",
        "http://purl.org/dc/elements/1.1/title",
        "http://www.w3.org/2004/02/skos/core#prefLabel",
    ]);

    const BUILTIN_PREFIXES = {
        rdf: RDF_NS,
        rdfs: RDFS_NS,
        xsd: XSD_NS,
        owl: "http://www.w3.org/2002/07/owl#",
        skos: "http://www.w3.org/2004/02/skos/core#",
        foaf: "http://xmlns.com/foaf/0.1/",
        dc: "http://purl.org/dc/elements/1.1/",
        dcterms: "http://purl.org/dc/terms/",
        schema: "http://schema.org/",
        geo: "http://www.opengis.net/ont/geosparql#",
        geof: "http://www.opengis.net/def/function/geosparql/",
        uom: "http://www.opengis.net/def/uom/OGC/1.0/",
        prov: "http://www.w3.org/ns/prov#",
        sh: "http://www.w3.org/ns/shacl#",
        text: "urn:tripatha:text#",
        stats: "urn:tripatha:stats#",
    };

    const TYPE_PALETTE = [
        { fill: "#ecfeff", stroke: "#0e7490", text: "#164e63" },
        { fill: "#eff6ff", stroke: "#1d4ed8", text: "#1e3a8a" },
        { fill: "#f0fdfa", stroke: "#0f766e", text: "#134e4a" },
        { fill: "#fdf4ff", stroke: "#a21caf", text: "#701a75" },
        { fill: "#fff7ed", stroke: "#c2410c", text: "#7c2d12" },
        { fill: "#fefce8", stroke: "#a16207", text: "#713f12" },
        { fill: "#fdf2f8", stroke: "#be185d", text: "#831843" },
        { fill: "#ecfdf5", stroke: "#047857", text: "#064e3b" },
    ];

    const MAX_INITIAL_ROWS = 400;
    const MAX_RENDER_NODES = 600;
    const MAX_RENDER_EDGES = 1200;

    // ---- Pure RDF 1.2 term helpers ----

    function normaliseBinding(b) {
        if (!b || typeof b !== "object") {
            return null;
        }
        if (window.RyaSparql12 && typeof window.RyaSparql12.normalise === "function") {
            return window.RyaSparql12.normalise(b);
        }
        if (b.type === "triple" && !b.term && b.value && typeof b.value === "object") {
            const term = {
                subject: normaliseBinding(b.value.subject),
                predicate: normaliseBinding(b.value.predicate),
                object: normaliseBinding(b.value.object),
            };
            const out = { type: "triple", term: term };
            out.value = termText(out);
            return out;
        }
        return b;
    }

    function directionOf(b) {
        if (!b) {
            return null;
        }
        const dir = b["its:dir"];
        return dir === "rtl" || dir === "ltr" ? dir : null;
    }

    function languageTag(b) {
        if (!b || !b["xml:lang"]) {
            return "";
        }
        const dir = directionOf(b);
        return b["xml:lang"] + (dir ? "--" + dir : "");
    }

    function escapeString(s) {
        return String(s)
            .replace(/\\/g, "\\\\")
            .replace(/"/g, "\\\"")
            .replace(/\n/g, "\\n")
            .replace(/\r/g, "\\r")
            .replace(/\t/g, "\\t");
    }

    function termText(b) {
        if (!b) {
            return "";
        }
        if (window.RyaSparql12 && typeof window.RyaSparql12.termText === "function") {
            return window.RyaSparql12.termText(b);
        }
        switch (b.type) {
            case "uri":
                return "<" + b.value + ">";
            case "bnode":
                return "_:" + b.value;
            case "triple":
                return b.term
                    ? "<<( " + termText(b.term.subject) + " " + termText(b.term.predicate) + " " + termText(b.term.object) + " )>>"
                    : String(b.value || "");
            default: {
                const text = "\"" + escapeString(b.value || "") + "\"";
                if (b["xml:lang"]) {
                    return text + "@" + languageTag(b);
                }
                return b.datatype && b.datatype !== XSD_STRING ? text + "^^<" + b.datatype + ">" : text;
            }
        }
    }

    function termKey(b) {
        if (!b) {
            return "";
        }
        switch (b.type) {
            case "uri":
                return "U:" + b.value;
            case "bnode":
                return "B:" + b.value;
            case "triple": {
                const t = b.term;
                if (!t) {
                    return "T:" + String(b.value || "");
                }
                return "T:(" + termKey(t.subject) + "|" + termKey(t.predicate) + "|" + termKey(t.object) + ")";
            }
            default:
                return "L:" + JSON.stringify(String(b.value || ""))
                    + "|" + (b["xml:lang"] || "")
                    + "|" + (directionOf(b) || "")
                    + "|" + (b.datatype && b.datatype !== XSD_STRING ? b.datatype : "");
        }
    }

    function tripleDepth(b) {
        if (!b || b.type !== "triple" || !b.term) {
            return 0;
        }
        return 1 + Math.max(tripleDepth(b.term.subject), tripleDepth(b.term.object));
    }

    /**
     * Converts a normalized RDF 1.2 binding into a valid SPARQL 1.2 term expression for live
     * exploration queries against Tripatha. Blank nodes use Tripatha's internal skolem IRI
     * (urn:tripatha/bnode/2012/07#<id>) so anonymous nodes and anonymous RDF 1.2 reifiers can
     * be expanded across requests.
     */
    function termToSparql(b) {
        if (!b) {
            return null;
        }
        switch (b.type) {
            case "uri": {
                const iri = String(b.value || "");
                if (!iri || /[\s<>"{}|^`\\]/.test(iri)) {
                    return null;
                }
                return "<" + iri + ">";
            }
            case "bnode": {
                const id = String(b.value || "");
                if (!id || /[\s<>"{}|^`\\]/.test(id)) {
                    return null;
                }
                return "<" + BNODE_NS + id + ">";
            }
            case "triple": {
                if (!b.term) {
                    return null;
                }
                const s = termToSparql(b.term.subject);
                const p = termToSparql(b.term.predicate);
                const o = termToSparql(b.term.object);
                return s && p && o ? "<<( " + s + " " + p + " " + o + " )>>" : null;
            }
            default: {
                const lit = "\"" + escapeString(b.value || "") + "\"";
                if (b["xml:lang"]) {
                    return lit + "@" + languageTag(b);
                }
                if (b.datatype && b.datatype !== XSD_STRING) {
                    if (/[\s<>"{}|^`\\]/.test(b.datatype)) {
                        return null;
                    }
                    return lit + "^^<" + b.datatype + ">";
                }
                return lit;
            }
        }
    }

    function hashString(str) {
        let h = 2166136261;
        for (let i = 0; i < str.length; i++) {
            h ^= str.charCodeAt(i);
            h = Math.imul(h, 16777619);
        }
        return Math.abs(h);
    }

    function truncate(str, max) {
        const s = String(str || "");
        return s.length <= max ? s : s.slice(0, Math.max(1, max - 1)) + "…";
    }

    // ---- Prefix management ----

    function parseQueryPrefixes(queryText) {
        const map = Object.assign({}, BUILTIN_PREFIXES);
        if (window.Yasgui && window.Yasgui.Yasr && window.Yasgui.Yasr.defaults && window.Yasgui.Yasr.defaults.prefixes) {
            Object.assign(map, window.Yasgui.Yasr.defaults.prefixes);
        }
        if (typeof queryText === "string") {
            const re = /\bPREFIX\s+([A-Za-z_][\w.-]*)?:\s*<([^<>\s]+)>/gi;
            let m;
            while ((m = re.exec(queryText)) !== null) {
                map[m[1] || ""] = m[2];
            }
        }
        return map;
    }

    function shortenIri(iri, prefixes) {
        const value = String(iri || "");
        let bestPrefix = null;
        let bestNs = "";
        for (const p in prefixes) {
            const ns = prefixes[p];
            if (ns && value.startsWith(ns) && ns.length > bestNs.length && value.length > ns.length) {
                bestPrefix = p;
                bestNs = ns;
            }
        }
        if (bestPrefix !== null) {
            return bestPrefix + ":" + value.slice(bestNs.length);
        }
        // Fallback: shorten long http(s) or urn IRIs cleanly
        if (value.startsWith("urn:")) {
            const parts = value.split(":");
            if (parts.length >= 3) {
                return parts.slice(-2).join(":");
            }
            return value;
        }
        const hash = value.lastIndexOf("#");
        const slash = value.lastIndexOf("/");
        const cut = Math.max(hash, slash);
        if (cut > 0 && cut < value.length - 1) {
            return value.slice(cut + 1);
        }
        return value;
    }

    function shortTermLabel(b, prefixes, maxLen) {
        const lim = maxLen || 32;
        if (!b) {
            return "";
        }
        switch (b.type) {
            case "uri":
                return truncate(shortenIri(b.value, prefixes), lim);
            case "bnode":
                return truncate("_:" + b.value, lim);
            case "triple":
                if (!b.term) {
                    return truncate(b.value || "<<( )>>", lim);
                }
                return "<<( " + shortTermLabel(b.term.subject, prefixes, 16) + " "
                    + shortTermLabel(b.term.predicate, prefixes, 14) + " "
                    + shortTermLabel(b.term.object, prefixes, 16) + " )>>";
            default: {
                const body = truncate(String(b.value || ""), Math.max(12, lim - 6));
                if (b["xml:lang"]) {
                    return "\"" + body + "\"@" + languageTag(b);
                }
                if (b.datatype && b.datatype !== XSD_STRING) {
                    return body + " (" + shortenIri(b.datatype, prefixes) + ")";
                }
                return "\"" + body + "\"";
            }
        }
    }

    // ---- Lightweight SPARQL 1.2 BGP extractor for general SELECT queries ----

    /**
     * Tokenizes a SPARQL 1.2 query (dropping comments) and extracts simple triple patterns,
     * RDF 1.2 annotation blocks ({| ... |}), reified triple patterns (<< s p o >> ...), and
     * triple-term patterns (<<( s p o )>>) so non-(?s,?p,?o) SELECT results still render with
     * their true semantic predicates and RDF 1.2 annotations.
     */
    function extractQueryPatterns(queryText, prefixes) {
        if (typeof queryText !== "string" || !queryText.trim()) {
            return [];
        }
        const tokens = [];
        let i = 0;
        const n = queryText.length;
        while (i < n) {
            const c = queryText[i];
            if (/\s/.test(c)) {
                i++;
                continue;
            }
            if (c === "#") {
                while (i < n && queryText[i] !== "\n") {
                    i++;
                }
                continue;
            }
            if (c === "\"" || c === "'") {
                const quote = queryText.slice(i, i + 3) === c + c + c ? c + c + c : c;
                let end = i + quote.length;
                while (end < n) {
                    if (quote.length === 1 && queryText[end] === "\\") {
                        end += 2;
                        continue;
                    }
                    if (queryText.startsWith(quote, end)) {
                        end += quote.length;
                        break;
                    }
                    end++;
                }
                // Consume optional @lang(--dir)? or ^^<iri>
                let raw = queryText.slice(i, end);
                const langM = /^@[a-zA-Z]+(?:-[a-zA-Z0-9]+)*(?:--(?:ltr|rtl))?/.exec(queryText.slice(end));
                if (langM) {
                    raw += langM[0];
                    end += langM[0].length;
                } else if (queryText.startsWith("^^<", end)) {
                    const gt = queryText.indexOf(">", end + 3);
                    if (gt > 0) {
                        raw += queryText.slice(end, gt + 1);
                        end = gt + 1;
                    }
                }
                tokens.push({ kind: "lit", text: raw });
                i = end;
                continue;
            }
            let matched = false;
            for (const sym of ["<<(", ")>>", "<<", ">>", "{|", "|}"]) {
                if (queryText.startsWith(sym, i)) {
                    tokens.push({ kind: "sym", text: sym });
                    i += sym.length;
                    matched = true;
                    break;
                }
            }
            if (matched) {
                continue;
            }
            if (c === "<") {
                const gt = queryText.indexOf(">", i + 1);
                if (gt > i && !/[\s<]/.test(queryText.slice(i + 1, gt))) {
                    tokens.push({ kind: "iri", text: queryText.slice(i + 1, gt) });
                    i = gt + 1;
                    continue;
                }
            }
            if ((c === "?" || c === "$") && /^\w+/.test(queryText.slice(i + 1))) {
                const m = /^\w+/.exec(queryText.slice(i + 1));
                tokens.push({ kind: "var", text: m[0] });
                i += 1 + m[0].length;
                continue;
            }
            const pn = /^(?:[A-Za-z_][\w.-]*)?:(?:[\w%:-]|\\.)*/.exec(queryText.slice(i));
            if (pn && pn[0] !== ":") {
                const clean = pn[0].replace(/\.+$/, "");
                if (clean.length) {
                    tokens.push({ kind: "pname", text: clean });
                    i += clean.length;
                    continue;
                }
            }
            const word = /^[A-Za-z_]\w*/.exec(queryText.slice(i));
            if (word) {
                tokens.push({ kind: "word", text: word[0] });
                i += word[0].length;
                continue;
            }
            const num = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/.exec(queryText.slice(i));
            if (num && num[0].length) {
                tokens.push({ kind: "num", text: num[0] });
                i += num[0].length;
                continue;
            }
            tokens.push({ kind: "punc", text: c });
            i++;
        }

        const whereIdx = tokens.findIndex((t) => t.kind === "word" && t.text.toUpperCase() === "WHERE");
        if (whereIdx < 0) {
            return [];
        }

        function resolvePname(pn) {
            const colon = pn.indexOf(":");
            const pref = pn.slice(0, colon);
            const local = pn.slice(colon + 1);
            if (Object.prototype.hasOwnProperty.call(prefixes, pref)) {
                return prefixes[pref] + local;
            }
            return null;
        }

        function parseAtom(pos) {
            const t = tokens[pos];
            if (!t) {
                return null;
            }
            if (t.kind === "var") {
                return { node: { kind: "var", name: t.text }, next: pos + 1 };
            }
            if (t.kind === "iri") {
                return { node: { kind: "binding", binding: { type: "uri", value: t.text } }, next: pos + 1 };
            }
            if (t.kind === "pname") {
                const iri = resolvePname(t.text);
                if (iri) {
                    return { node: { kind: "binding", binding: { type: "uri", value: iri } }, next: pos + 1 };
                }
                return null;
            }
            if (t.kind === "sym" && t.text === "<<(") {
                const s = parseAtom(pos + 1);
                const p = s && parsePred(s.next);
                const o = p && parseAtom(p.next);
                if (o && tokens[o.next] && tokens[o.next].text === ")>>") {
                    return {
                        node: { kind: "tripleTerm", subject: s.node, predicate: p.node, object: o.node },
                        next: o.next + 1,
                    };
                }
                return null;
            }
            return null;
        }

        function parsePred(pos) {
            const t = tokens[pos];
            if (!t) {
                return null;
            }
            if (t.kind === "word" && t.text === "a") {
                return { node: { kind: "binding", binding: { type: "uri", value: RDF_TYPE } }, next: pos + 1 };
            }
            return parseAtom(pos);
        }

        const patterns = [];
        const BOUNDARY = new Set(["FILTER", "BIND", "VALUES", "OPTIONAL", "UNION", "MINUS", "GRAPH", "SERVICE", "SELECT"]);
        let pos = whereIdx + 1;
        while (pos < tokens.length) {
            const t = tokens[pos];
            if (t.kind === "word" && BOUNDARY.has(t.text.toUpperCase())) {
                // Skip FILTER(...) / BIND(...) parenthesized expressions completely
                if (t.text.toUpperCase() === "FILTER" || t.text.toUpperCase() === "BIND") {
                    pos++;
                    if (tokens[pos] && tokens[pos].text === "(") {
                        let depth = 1;
                        pos++;
                        while (pos < tokens.length && depth > 0) {
                            if (tokens[pos].text === "(") depth++;
                            else if (tokens[pos].text === ")") depth--;
                            pos++;
                        }
                    }
                    continue;
                }
                pos++;
                continue;
            }
            if (t.text === "{" || t.text === "}" || t.text === "." || t.text === ";") {
                pos++;
                continue;
            }
            // Reified triple pattern: << s p o (~ r)? >> ap ao
            if (t.kind === "sym" && t.text === "<<") {
                const s = parseAtom(pos + 1);
                const p = s && parsePred(s.next);
                const o = p && parseAtom(p.next);
                if (o) {
                    let cur = o.next;
                    let reifier = null;
                    if (tokens[cur] && tokens[cur].text === "~") {
                        const r = parseAtom(cur + 1);
                        if (r) {
                            reifier = r.node;
                            cur = r.next;
                        }
                    }
                    if (tokens[cur] && tokens[cur].text === ">>") {
                        cur++;
                        const tt = { kind: "tripleTerm", subject: s.node, predicate: p.node, object: o.node };
                        while (cur < tokens.length) {
                            const ap = parsePred(cur);
                            const ao = ap && parseAtom(ap.next);
                            if (!ao) {
                                break;
                            }
                            patterns.push({
                                kind: "annotation",
                                triple: tt,
                                reifier: reifier,
                                predicate: ap.node,
                                object: ao.node,
                            });
                            cur = ao.next;
                            if (tokens[cur] && tokens[cur].text === ";") {
                                cur++;
                                continue;
                            }
                            break;
                        }
                        pos = cur;
                        continue;
                    }
                }
                pos++;
                continue;
            }

            // Standard triple (with ; predicate-object list, , object list, and optional ~ r / {| ... |})
            const subj = parseAtom(pos);
            if (!subj) {
                pos++;
                continue;
            }
            let cur = subj.next;
            let matchedAny = false;
            while (cur < tokens.length) {
                const pred = parsePred(cur);
                if (!pred) {
                    break;
                }
                let oCur = pred.next;
                while (oCur < tokens.length) {
                    const obj = parseAtom(oCur);
                    if (!obj) {
                        break;
                    }
                    matchedAny = true;
                    patterns.push({ kind: "triple", subject: subj.node, predicate: pred.node, object: obj.node });
                    oCur = obj.next;
                    let reifier = null;
                    if (tokens[oCur] && tokens[oCur].text === "~") {
                        const r = parseAtom(oCur + 1);
                        if (r) {
                            reifier = r.node;
                            oCur = r.next;
                        }
                    }
                    if (tokens[oCur] && tokens[oCur].text === "{|") {
                        oCur++;
                        const tt = { kind: "tripleTerm", subject: subj.node, predicate: pred.node, object: obj.node };
                        while (oCur < tokens.length && tokens[oCur].text !== "|}") {
                            const ap = parsePred(oCur);
                            const ao = ap && parseAtom(ap.next);
                            if (!ao) {
                                break;
                            }
                            patterns.push({
                                kind: "annotation",
                                triple: tt,
                                reifier: reifier,
                                predicate: ap.node,
                                object: ao.node,
                            });
                            oCur = ao.next;
                            if (tokens[oCur] && tokens[oCur].text === ";") {
                                oCur++;
                            }
                        }
                        if (tokens[oCur] && tokens[oCur].text === "|}") {
                            oCur++;
                        }
                    }
                    if (tokens[oCur] && tokens[oCur].text === ",") {
                        oCur++;
                        continue;
                    }
                    break;
                }
                cur = oCur;
                if (tokens[cur] && tokens[cur].text === ";") {
                    cur++;
                    if (tokens[cur] && (tokens[cur].text === "." || tokens[cur].text === "}")) {
                        break;
                    }
                    continue;
                }
                break;
            }
            pos = matchedAny ? cur : pos + 1;
        }
        return patterns;
    }

    function resolvePatternNode(node, row) {
        if (!node) {
            return null;
        }
        if (node.kind === "binding") {
            return node.binding;
        }
        if (node.kind === "var") {
            return row[node.name] ? normaliseBinding(row[node.name]) : null;
        }
        if (node.kind === "tripleTerm") {
            const s = resolvePatternNode(node.subject, row);
            const p = resolvePatternNode(node.predicate, row);
            const o = resolvePatternNode(node.object, row);
            if (!s || !p || !o || p.type !== "uri") {
                return null;
            }
            const tt = { type: "triple", term: { subject: s, predicate: p, object: o } };
            tt.value = termText(tt);
            return tt;
        }
        return null;
    }

    // ---- RDF 1.2 Graph Model ----

    class RdfGraphModel {
        constructor(prefixes) {
            this.prefixes = prefixes || Object.assign({}, BUILTIN_PREFIXES);
            this.nodes = new Map();
            this.edges = new Map();
            this.assertedTriples = new Set(); // tripleKey(s, p, o)
            this.history = []; // undo stack of snapshots of added node/edge ids
        }

        ensureNode(rawBinding, origin) {
            const binding = normaliseBinding(rawBinding);
            if (!binding) {
                return null;
            }
            const id = termKey(binding);
            let node = this.nodes.get(id);
            if (!node) {
                node = {
                    id: id,
                    binding: binding,
                    kind: binding.type === "triple" ? "triple"
                        : binding.type === "bnode" ? "bnode"
                        : binding.type === "uri" ? "uri" : "literal",
                    isReifier: false,
                    isAsserted: false,
                    depth: tripleDepth(binding),
                    types: new Set(),
                    labels: [],
                    literalProps: [],
                    origin: origin || "query",
                    expanded: { out: false, in: false, ann: false },
                    x: 0,
                    y: 0,
                    vx: 0,
                    vy: 0,
                    pinned: false,
                    hidden: false,
                };
                this.nodes.set(id, node);

                // For a triple term <<( s p o )>>, recursively materialize constituent nodes & structural links
                if (binding.type === "triple" && binding.term) {
                    const sNode = this.ensureNode(binding.term.subject, origin);
                    const oNode = this.ensureNode(binding.term.object, origin);
                    if (sNode) {
                        this.addEdge(node.id, { type: "uri", value: RDF_NS + "subject" }, sNode.id, "constituent", origin, null, "subject");
                    }
                    if (oNode) {
                        this.addEdge(node.id, { type: "uri", value: RDF_NS + "object" }, oNode.id, "constituent", origin, null, "object");
                    }
                    const tk = this.tripleSignature(binding.term.subject, binding.term.predicate, binding.term.object);
                    if (this.assertedTriples.has(tk)) {
                        node.isAsserted = true;
                    }
                }
            } else {
                node.hidden = false;
            }
            return node;
        }

        tripleSignature(s, p, o) {
            return termKey(s) + "|" + termKey(p) + "|" + termKey(o);
        }

        addEdge(sourceId, predicate, targetId, kind, origin, graphIri, customLabel) {
            if (!sourceId || !targetId || !predicate) {
                return null;
            }
            const predKey = predicate.type === "uri" ? predicate.value : String(predicate.value || "");
            const edgeId = kind + "|" + sourceId + "|" + predKey + "|" + targetId;
            let edge = this.edges.get(edgeId);
            if (!edge) {
                edge = {
                    id: edgeId,
                    source: sourceId,
                    target: targetId,
                    predicate: predicate,
                    kind: kind,
                    labelOverride: customLabel || null,
                    graphs: new Set(),
                    origin: origin || "query",
                };
                this.edges.set(edgeId, edge);
            }
            if (graphIri) {
                edge.graphs.add(graphIri);
            }
            return edge;
        }

        addTriple(rawS, rawP, rawO, origin, graphIri) {
            const s = normaliseBinding(rawS);
            const p = normaliseBinding(rawP);
            const o = normaliseBinding(rawO);
            if (!s || !p || !o) {
                return null;
            }
            const sNode = this.ensureNode(s, origin);
            const oNode = this.ensureNode(o, origin);
            if (!sNode || !oNode) {
                return null;
            }

            const pIri = p.type === "uri" ? p.value : "";
            if (pIri === RDF_TYPE && o.type === "uri") {
                sNode.types.add(o.value);
            }
            if (LABEL_PREDICATES.has(pIri) && o.type === "literal") {
                const key = termKey(o);
                if (!sNode.labels.some((l) => termKey(l) === key)) {
                    sNode.labels.push(o);
                }
            }
            if (o.type === "literal") {
                const propKey = pIri + "|" + termKey(o);
                if (!sNode.literalProps.some((lp) => lp.key === propKey)) {
                    sNode.literalProps.push({ key: propKey, predicate: p, value: o, graph: graphIri || null });
                }
            }

            let kind = "asserted";
            if (pIri === RDF_REIFIES && o.type === "triple") {
                kind = "reifies";
                sNode.isReifier = true;
            } else if (sNode.isReifier) {
                kind = "annotation";
            }

            const sig = this.tripleSignature(s, p, o);
            if (kind === "asserted") {
                this.assertedTriples.add(sig);
                // If an existing triple-term node matches this asserted triple, mark it asserted
                const ttId = "T:(" + sig + ")";
                const ttNode = this.nodes.get(ttId);
                if (ttNode) {
                    ttNode.isAsserted = true;
                }
            }

            // Re-classify existing outgoing asserted edges of a newly discovered reifier as annotations
            if (kind === "reifies") {
                for (const e of this.edges.values()) {
                    if (e.source === sNode.id && e.kind === "asserted") {
                        e.kind = "annotation";
                    }
                }
            }

            return this.addEdge(sNode.id, p, oNode.id, kind, origin, graphIri);
        }

        /** Exports all asserted, reifying, and annotation edges as N-Triples 1.2 text. */
        toNTriples12() {
            const lines = [];
            let modern = false;
            for (const edge of this.edges.values()) {
                if (edge.kind === "constituent" || edge.kind === "projected") {
                    continue;
                }
                const s = this.nodes.get(edge.source);
                const t = this.nodes.get(edge.target);
                if (!s || !t || edge.predicate.type !== "uri") {
                    continue;
                }
                if (s.binding.type === "triple" || t.binding.type === "triple"
                        || directionOf(t.binding) || directionOf(s.binding)) {
                    modern = true;
                }
                lines.push(termText(s.binding) + " " + termText(edge.predicate) + " " + termText(t.binding) + " .");
            }
            if (modern) {
                lines.unshift('VERSION "1.2"');
            }
            return lines.join("\n") + (lines.length ? "\n" : "");
        }
    }

    /**
     * Populates a fresh RdfGraphModel from YASR bindings + optional active SPARQL query text.
     */
    function buildModelFromResults(vars, rows, queryText) {
        const prefixes = parseQueryPrefixes(queryText);
        const model = new RdfGraphModel(prefixes);
        const limitedRows = rows.slice(0, MAX_INITIAL_ROWS);
        const truncated = rows.length > MAX_INITIAL_ROWS;

        const lowerVars = vars.map((v) => v.toLowerCase());
        const findCol = (names) => {
            for (const name of names) {
                const idx = lowerVars.indexOf(name);
                if (idx >= 0) {
                    return vars[idx];
                }
            }
            return null;
        };

        const sCol = findCol(["subject", "s", "subj"]);
        const pCol = findCol(["predicate", "p", "pred"]);
        const oCol = findCol(["object", "o", "obj"]);
        const gCol = findCol(["graph", "g", "ctx", "context"]);

        let extractedTriples = 0;

        // Mode 1: Direct triple/quad columns (CONSTRUCT, DESCRIBE, SELECT ?s ?p ?o [?g])
        if (sCol && pCol && oCol) {
            for (const row of limitedRows) {
                if (row[sCol] && row[pCol] && row[oCol]) {
                    const g = gCol && row[gCol] && row[gCol].type === "uri" ? row[gCol].value : null;
                    if (model.addTriple(row[sCol], row[pCol], row[oCol], "query", g)) {
                        extractedTriples++;
                    }
                }
            }
        }

        // Mode 2: Semantic BGP reconstruction from the active SPARQL 1.2 query
        if (extractedTriples === 0 && queryText) {
            const patterns = extractQueryPatterns(queryText, prefixes);
            let syntheticIdx = 0;
            const syntheticReifiers = new Map();
            for (const row of limitedRows) {
                for (const pat of patterns) {
                    if (pat.kind === "triple") {
                        const s = resolvePatternNode(pat.subject, row);
                        const p = resolvePatternNode(pat.predicate, row);
                        const o = resolvePatternNode(pat.object, row);
                        if (s && p && o && p.type === "uri") {
                            if (model.addTriple(s, p, o, "query", null)) {
                                extractedTriples++;
                            }
                        }
                    } else if (pat.kind === "annotation") {
                        const tt = resolvePatternNode(pat.triple, row);
                        const ap = resolvePatternNode(pat.predicate, row);
                        const ao = resolvePatternNode(pat.object, row);
                        if (tt && ap && ao && ap.type === "uri") {
                            let reifier = pat.reifier ? resolvePatternNode(pat.reifier, row) : null;
                            if (!reifier) {
                                const rk = termKey(tt);
                                if (!syntheticReifiers.has(rk)) {
                                    syntheticIdx++;
                                    syntheticReifiers.set(rk, { type: "bnode", value: "ann" + syntheticIdx });
                                }
                                reifier = syntheticReifiers.get(rk);
                            }
                            model.addTriple(reifier, { type: "uri", value: RDF_REIFIES }, tt, "query", null);
                            model.addTriple(reifier, ap, ao, "query", null);
                            extractedTriples++;
                        }
                    }
                }
            }
        }

        // Mode 3: Ensure every bound value (and any triple term!) is represented; connect unmatched columns cleanly
        for (const row of limitedRows) {
            const boundCols = [];
            for (const v of vars) {
                if (row[v]) {
                    const nb = normaliseBinding(row[v]);
                    const node = model.ensureNode(nb, "query");
                    if (node) {
                        boundCols.push({ name: v, node: node });
                    }
                }
            }
            if (extractedTriples === 0 && boundCols.length >= 2) {
                // Pick the first IRI / BNode / Triple column as pivot for row projection links
                const pivot = boundCols.find((c) => c.node.kind !== "literal") || boundCols[0];
                for (const col of boundCols) {
                    if (col.node.id !== pivot.node.id) {
                        model.addEdge(pivot.node.id, { type: "var", value: "?" + col.name }, col.node.id, "projected", "query");
                    }
                }
            }
        }

        return { model: model, truncated: truncated, totalRows: rows.length };
    }

    // ---- SPARQL 1.2 Live Exploration Query Builders ----

    function buildExpandOutgoingQuery(binding, limit) {
        const term = termToSparql(binding);
        if (!term) return null;
        return "SELECT ?p ?o WHERE {\n  " + term + " ?p ?o\n} LIMIT " + limit;
    }

    function buildExpandIncomingQuery(binding, limit) {
        const term = termToSparql(binding);
        if (!term) return null;
        return "SELECT ?s ?p WHERE {\n  ?s ?p " + term + "\n} LIMIT " + limit;
    }

    function buildExpandPredicateSummaryQuery(binding) {
        const term = termToSparql(binding);
        if (!term) return null;
        return "SELECT ?dir ?p (COUNT(*) AS ?count) WHERE {\n"
            + "  { " + term + " ?p ?o . BIND(\"out\" AS ?dir) }\n"
            + "  UNION\n"
            + "  { ?s ?p " + term + " . BIND(\"in\" AS ?dir) }\n"
            + "} GROUP BY ?dir ?p ORDER BY DESC(?count) LIMIT 30";
    }

    function buildExpandByPredicateQuery(binding, predIri, dir, limit) {
        const term = termToSparql(binding);
        const pred = termToSparql({ type: "uri", value: predIri });
        if (!term || !pred) return null;
        if (dir === "in") {
            return "SELECT ?s WHERE { ?s " + pred + " " + term + " } LIMIT " + limit;
        }
        return "SELECT ?o WHERE { " + term + " " + pred + " ?o } LIMIT " + limit;
    }

    function buildExpandAnnotationsForNodeQuery(binding, limit) {
        const term = termToSparql(binding);
        if (!term) return null;
        if (binding.type === "triple") {
            return "SELECT ?r ?ap ?ao WHERE {\n"
                + "  ?r <" + RDF_REIFIES + "> " + term + " .\n"
                + "  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <" + RDF_REIFIES + ">) }\n"
                + "} LIMIT " + limit;
        }
        if (binding.type === "literal") {
            return "SELECT ?r ?t ?ap ?ao WHERE {\n"
                + "  ?r <" + RDF_REIFIES + "> <<( ?s ?p " + term + " )>> .\n"
                + "  BIND(TRIPLE(?s, ?p, " + term + ") AS ?t)\n"
                + "  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <" + RDF_REIFIES + ">) }\n"
                + "} LIMIT " + limit;
        }
        return "SELECT ?r ?t ?ap ?ao WHERE {\n"
            + "  {\n"
            + "    ?r <" + RDF_REIFIES + "> <<( " + term + " ?p1 ?o1 )>> .\n"
            + "    BIND(TRIPLE(" + term + ", ?p1, ?o1) AS ?t)\n"
            + "  } UNION {\n"
            + "    ?r <" + RDF_REIFIES + "> <<( ?s2 ?p2 " + term + " )>> .\n"
            + "    BIND(TRIPLE(?s2, ?p2, " + term + ") AS ?t)\n"
            + "  } UNION {\n"
            + "    " + term + " <" + RDF_REIFIES + "> ?t .\n"
            + "    BIND(" + term + " AS ?r)\n"
            + "  }\n"
            + "  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <" + RDF_REIFIES + ">) }\n"
            + "} LIMIT " + limit;
    }

    function buildExpandAnnotationsForEdgeQuery(sBinding, pBinding, oBinding, limit) {
        const s = termToSparql(sBinding);
        const p = termToSparql(pBinding);
        const o = termToSparql(oBinding);
        if (!s || !p || !o) return null;
        return "SELECT ?r ?ap ?ao WHERE {\n"
            + "  ?r <" + RDF_REIFIES + "> <<( " + s + " " + p + " " + o + " )>> .\n"
            + "  OPTIONAL { ?r ?ap ?ao . FILTER(?ap != <" + RDF_REIFIES + ">) }\n"
            + "} LIMIT " + limit;
    }

    function buildAskAssertedQuery(tripleBinding) {
        if (!tripleBinding || tripleBinding.type !== "triple" || !tripleBinding.term) {
            return null;
        }
        const s = termToSparql(tripleBinding.term.subject);
        const p = termToSparql(tripleBinding.term.predicate);
        const o = termToSparql(tripleBinding.term.object);
        return s && p && o ? "ASK { " + s + " " + p + " " + o + " }" : null;
    }

    function buildExploreTabQuery(binding) {
        const term = termToSparql(binding);
        if (!term) return "";
        if (binding.type === "triple") {
            return "PREFIX rdf: <" + RDF_NS + ">\n\n"
                + "SELECT ?reifier ?prop ?val WHERE {\n"
                + "  ?reifier rdf:reifies " + term + " .\n"
                + "  OPTIONAL { ?reifier ?prop ?val }\n"
                + "} LIMIT 100\n";
        }
        if (binding.type === "literal") {
            return "SELECT ?s ?p WHERE {\n  ?s ?p " + term + "\n} LIMIT 100\n";
        }
        return "PREFIX rdf: <" + RDF_NS + ">\n\n"
            + "SELECT ?s ?p ?o WHERE {\n"
            + "  { BIND(" + term + " AS ?s) " + term + " ?p ?o }\n"
            + "  UNION\n"
            + "  { ?s ?p " + term + " . BIND(" + term + " AS ?o) }\n"
            + "} LIMIT 100\n";
    }

    // ---- Endpoint helper (reads auths / timeout / API key from Tripatha header) ----

    async function executeSparql(query) {
        const url = new URL("sparql", window.location.href);
        const authsEl = document.getElementById("tripatha-auths");
        const timeoutEl = document.getElementById("tripatha-timeout");
        const apiKeyEl = document.getElementById("tripatha-apikey");
        if (authsEl && authsEl.value.trim()) {
            const labels = authsEl.value.split(",").map((s) => s.trim()).filter(Boolean);
            if (labels.length) {
                url.searchParams.set("auths", labels.join(","));
            }
        }
        if (timeoutEl && /^[1-9][0-9]*$/.test(timeoutEl.value.trim())) {
            url.searchParams.set("timeout", timeoutEl.value.trim());
        }
        const headers = {
            "Content-Type": "application/sparql-query",
            "Accept": "application/sparql-results+json",
        };
        if (apiKeyEl && apiKeyEl.value.trim()) {
            headers["X-API-Key"] = apiKeyEl.value.trim();
        }
        const t0 = performance.now();
        const resp = await window.fetch(url.href, { method: "POST", headers: headers, body: query });
        const text = await resp.text();
        if (!resp.ok) {
            throw new Error("HTTP " + resp.status + ": " + text.trim().slice(0, 200));
        }
        const json = JSON.parse(text);
        if (window.RyaSparql12 && typeof window.RyaSparql12.normaliseResults === "function") {
            window.RyaSparql12.normaliseResults(json);
        }
        return { json: json, elapsedMs: Math.round(performance.now() - t0) };
    }

    // ---- Layout algorithms ----

    function nodeDimensions(node, prefs, prefixes) {
        const display = nodeDisplayInfo(node, prefs, prefixes);
        const charW = 6.7;
        let w = Math.max(88, Math.min(240, Math.round(display.primary.length * charW + 30)));
        let h = 34;
        if (node.kind === "triple") {
            w = Math.max(150, Math.min(290, Math.round(display.primary.length * 6.3 + 42)));
            h = display.secondary ? 48 : 40;
        } else if (display.secondary) {
            w = Math.max(w, Math.min(240, Math.round(display.secondary.length * 5.8 + 26)));
            h = 44;
        }
        return { w: w, h: h, display: display };
    }

    function nodeDisplayInfo(node, prefs, prefixes) {
        const b = node.binding;
        if (node.kind === "triple") {
            const label = shortTermLabel(b, prefixes, 40);
            const badge = (node.isAsserted ? "asserted" : "quoted")
                + (node.depth > 1 ? " · depth " + node.depth : "");
            return { primary: label, secondary: badge, dir: null };
        }
        if (node.kind === "bnode") {
            const prefix = node.isReifier ? "~ " : "";
            return {
                primary: prefix + truncate("_:" + b.value, 24),
                secondary: node.isReifier ? "reifier" : (node.types.size ? shortenIri([...node.types][0], prefixes) : null),
                dir: null,
            };
        }
        if (node.kind === "literal") {
            const dir = directionOf(b);
            const text = truncate(String(b.value || ""), 30);
            let sub = null;
            if (b["xml:lang"]) {
                sub = "@" + b["xml:lang"] + (dir === "rtl" ? " ◀RTL" : dir === "ltr" ? " ▶LTR" : "");
            } else if (b.datatype && b.datatype !== XSD_STRING) {
                sub = "^^" + shortenIri(b.datatype, prefixes);
            }
            return { primary: text, secondary: sub, dir: dir };
        }
        // IRI
        const curie = truncate(shortenIri(b.value, prefixes), 30);
        const prefix = node.isReifier ? "~ " : "";
        if (prefs.preferLabels && node.labels.length > 0) {
            const lbl = node.labels[0];
            return {
                primary: prefix + truncate(lbl.value, 28),
                secondary: curie,
                dir: directionOf(lbl),
            };
        }
        const sub = node.isReifier
            ? "reifier"
            : (node.types.size ? "a " + truncate(shortenIri([...node.types][0], prefixes), 26) : null);
        return { primary: prefix + curie, secondary: sub, dir: null };
    }

    function colorForNode(node) {
        if (node.kind === "triple") {
            return node.isAsserted
                ? { fill: "#eef2ff", stroke: "#4f46e5", text: "#312e81", badgeBg: "#dcfce7", badgeText: "#166534" }
                : { fill: "#f5f3ff", stroke: "#7c3aed", text: "#4c1d95", badgeBg: "#ede9fe", badgeText: "#5b21b6" };
        }
        if (node.isReifier) {
            return { fill: "#f5f3ff", stroke: "#7c3aed", text: "#4c1d95" };
        }
        if (node.kind === "bnode") {
            return { fill: "#fffbeb", stroke: "#d97706", text: "#78350f" };
        }
        if (node.kind === "literal") {
            if (directionOf(node.binding)) {
                return { fill: "#f0fdf4", stroke: "#059669", text: "#064e3b" };
            }
            return { fill: "#f8fafc", stroke: "#64748b", text: "#1e293b" };
        }
        if (node.types.size > 0) {
            const firstType = [...node.types][0];
            return TYPE_PALETTE[hashString(firstType) % TYPE_PALETTE.length];
        }
        return TYPE_PALETTE[0];
    }

    function applyInitialCircle(nodes, cx, cy) {
        const unplaced = nodes.filter((n) => !n.pinned && n.x === 0 && n.y === 0);
        if (!unplaced.length) return;
        const radius = Math.max(120, Math.min(460, unplaced.length * 26));
        unplaced.forEach((n, idx) => {
            const angle = (2 * Math.PI * idx) / Math.max(1, unplaced.length) - Math.PI / 2;
            n.x = cx + Math.cos(angle) * radius;
            n.y = cy + Math.sin(angle) * radius;
        });
    }

    function placeNewNodesAround(anchor, newNodes) {
        if (!newNodes.length) return;
        const radius = Math.max(150, Math.min(280, 120 + newNodes.length * 14));
        const baseAngle = Math.random() * Math.PI * 2;
        newNodes.forEach((n, idx) => {
            if (n.x === 0 && n.y === 0) {
                const a = baseAngle + (2 * Math.PI * idx) / newNodes.length;
                n.x = anchor.x + Math.cos(a) * radius;
                n.y = anchor.y + Math.sin(a) * radius;
            }
        });
    }

    function applyRadialLayout(nodes, edges, centerNode) {
        if (!nodes.length) return;
        const root = centerNode || nodes.find((n) => n.kind === "uri") || nodes[0];
        const adj = new Map();
        nodes.forEach((n) => adj.set(n.id, []));
        edges.forEach((e) => {
            if (adj.has(e.source) && adj.has(e.target)) {
                adj.get(e.source).push(e.target);
                adj.get(e.target).push(e.source);
            }
        });
        const dist = new Map([[root.id, 0]]);
        const queue = [root.id];
        while (queue.length) {
            const id = queue.shift();
            const d = dist.get(id);
            for (const nxt of adj.get(id) || []) {
                if (!dist.has(nxt)) {
                    dist.set(nxt, d + 1);
                    queue.push(nxt);
                }
            }
        }
        const rings = new Map();
        for (const n of nodes) {
            const d = dist.has(n.id) ? dist.get(n.id) : 3;
            if (!rings.has(d)) rings.set(d, []);
            rings.get(d).push(n);
        }
        for (const [ring, list] of rings.entries()) {
            if (ring === 0) {
                list[0].x = 0;
                list[0].y = 0;
                list[0].vx = 0;
                list[0].vy = 0;
                continue;
            }
            const r = Math.max(ring * 195, (list.length * 140) / (2 * Math.PI));
            list.forEach((n, i) => {
                const a = (2 * Math.PI * i) / list.length - Math.PI / 2;
                n.x = Math.cos(a) * r;
                n.y = Math.sin(a) * r;
                n.vx = 0;
                n.vy = 0;
            });
        }
    }

    function applyHierarchicalLayout(nodes, edges) {
        if (!nodes.length) return;
        const inDeg = new Map();
        const out = new Map();
        nodes.forEach((n) => {
            inDeg.set(n.id, 0);
            out.set(n.id, []);
        });
        edges.forEach((e) => {
            if (out.has(e.source) && inDeg.has(e.target) && e.source !== e.target) {
                out.get(e.source).push(e.target);
                inDeg.set(e.target, inDeg.get(e.target) + 1);
            }
        });
        const layer = new Map();
        const queue = [];
        nodes.forEach((n) => {
            if (inDeg.get(n.id) === 0) {
                layer.set(n.id, 0);
                queue.push(n.id);
            }
        });
        if (!queue.length) {
            layer.set(nodes[0].id, 0);
            queue.push(nodes[0].id);
        }
        while (queue.length) {
            const id = queue.shift();
            const l = layer.get(id);
            for (const nxt of out.get(id) || []) {
                if (!layer.has(nxt)) {
                    layer.set(nxt, l + 1);
                    queue.push(nxt);
                }
            }
        }
        const cols = new Map();
        nodes.forEach((n) => {
            const l = layer.has(n.id) ? layer.get(n.id) : 0;
            if (!cols.has(l)) cols.set(l, []);
            cols.get(l).push(n);
        });
        const colSpacing = 270;
        const rowSpacing = 84;
        const maxCol = Math.max(...cols.keys());
        for (const [c, list] of cols.entries()) {
            const x = (c - maxCol / 2) * colSpacing;
            list.forEach((n, idx) => {
                n.x = x;
                n.y = (idx - (list.length - 1) / 2) * rowSpacing;
                n.vx = 0;
                n.vy = 0;
            });
        }
    }

    // ---- SVG Interactive Renderer & YASR Plugin ----

    function svgEl(tag, attrs) {
        const el = document.createElementNS(SVG_NS, tag);
        if (attrs) {
            for (const k in attrs) {
                el.setAttribute(k, String(attrs[k]));
            }
        }
        return el;
    }

    function yasrBindings(yasr) {
        const results = yasr && yasr.results;
        if (!results || typeof results.getBindings !== "function" || typeof results.getVariables !== "function") {
            return null;
        }
        try {
            const vars = results.getVariables() || [];
            const rows = results.getBindings() || [];
            return { vars: vars, rows: rows };
        } catch (e) {
            return null;
        }
    }

    function activeQueryText(yasr) {
        try {
            if (window.ryaYasgui && typeof window.ryaYasgui.getTab === "function") {
                const tab = window.ryaYasgui.getTab();
                if (tab && tab.getYasqe && tab.getYasqe()) {
                    return tab.getYasqe().getValue() || "";
                }
            }
        } catch (e) {
            // Ignored.
        }
        return "";
    }

    class RyaGraphPlugin {
        constructor(yasr) {
            this.yasr = yasr;
            this.priority = 12;
            this.label = "Graph";
            this.model = null;
            this.raf = null;
            this.simTicks = 0;
            this.view = { x: 0, y: 0, scale: 1 };
            this.prefs = {
                layout: "force",
                showLiterals: true,
                showConstituents: true,
                preferLabels: true,
                limit: 50,
            };
            this.selected = null; // { kind: "node"|"edge", id }
            this.hoveredNodeId = null;
            this.searchTerm = "";
            this.cleanupFns = [];
            this.rootEl = null;
            this.svg = null;
            this.viewportG = null;
            this.edgesG = null;
            this.nodesG = null;
            this.menuEl = null;
            this.inspectorEl = null;
            this.statusEl = null;
            this.statsEl = null;
            this.nodeDom = new Map();
            this.edgeDom = new Map();
            this.nodeDims = new Map();
            this.initialSnapshot = null;
        }

        canHandleResults() {
            const data = yasrBindings(this.yasr);
            return !!data && data.rows.length > 0 && data.vars.length > 0;
        }

        draw() {
            this.destroy();
            const data = yasrBindings(this.yasr);
            if (!data || !data.rows.length) {
                return;
            }
            const queryText = activeQueryText(this.yasr);
            this.initialSnapshot = { vars: data.vars, rows: data.rows, queryText: queryText };
            const built = buildModelFromResults(data.vars, data.rows, queryText);
            this.model = built.model;
            this.selected = null;
            this.hoveredNodeId = null;
            this.searchTerm = "";
            this.view = { x: 0, y: 0, scale: 1 };

            const root = document.createElement("div");
            root.className = "tripatha-graph";
            this.rootEl = root;
            this.yasr.resultsEl.appendChild(root);

            this.buildToolbar(root);

            const stage = document.createElement("div");
            stage.className = "tripatha-graph-stage";
            root.appendChild(stage);

            const svg = svgEl("svg", { class: "tripatha-graph-svg", role: "img", "aria-label": "Interactive RDF 1.2 Graph" });
            this.svg = svg;
            this.buildSvgDefs(svg);
            const viewportG = svgEl("g", { class: "tripatha-graph-viewport" });
            const edgesG = svgEl("g", { class: "tripatha-graph-edges" });
            const nodesG = svgEl("g", { class: "tripatha-graph-nodes" });
            viewportG.appendChild(edgesG);
            viewportG.appendChild(nodesG);
            svg.appendChild(viewportG);
            stage.appendChild(svg);
            this.viewportG = viewportG;
            this.edgesG = edgesG;
            this.nodesG = nodesG;

            const inspector = document.createElement("aside");
            inspector.className = "tripatha-graph-inspector";
            inspector.hidden = true;
            stage.appendChild(inspector);
            this.inspectorEl = inspector;

            const menu = document.createElement("div");
            menu.className = "tripatha-graph-menu";
            menu.setAttribute("role", "menu");
            menu.hidden = true;
            stage.appendChild(menu);
            this.menuEl = menu;

            this.buildFooter(root);
            this.wireStageInteractions(stage, svg);

            const vis = this.visibleGraph();
            applyInitialCircle(vis.nodes, 0, 0);
            this.rebuildScene();
            this.runLayout(true);

            const hint = built.truncated
                ? "Showing first " + MAX_INITIAL_ROWS + " of " + built.totalRows + " rows · Right-click any node or edge to explore connected nodes."
                : "Right-click any node or edge to expand connected nodes and RDF 1.2 annotations.";
            this.setStatus(hint, "info");
        }

        buildToolbar(root) {
            const bar = document.createElement("div");
            bar.className = "tripatha-graph-bar";

            const addBtn = (text, title, onClick) => {
                const b = document.createElement("button");
                b.type = "button";
                b.className = "tripatha-graph-btn";
                b.textContent = text;
                if (title) b.title = title;
                b.addEventListener("click", onClick);
                bar.appendChild(b);
                return b;
            };

            const layoutSel = document.createElement("select");
            layoutSel.className = "tripatha-graph-select";
            layoutSel.title = "Graph layout algorithm";
            [["force", "Force layout"], ["radial", "Radial layout"], ["hierarchical", "Hierarchical"]].forEach(([v, l]) => {
                const opt = document.createElement("option");
                opt.value = v;
                opt.textContent = l;
                if (this.prefs.layout === v) opt.selected = true;
                layoutSel.appendChild(opt);
            });
            layoutSel.addEventListener("change", () => {
                this.prefs.layout = layoutSel.value;
                this.runLayout(true);
            });
            bar.appendChild(layoutSel);

            addBtn("Fit", "Fit entire graph into view", () => this.fitToView());
            addBtn("+", "Zoom in", () => this.zoomBy(1.25));
            addBtn("−", "Zoom out", () => this.zoomBy(0.8));
            addBtn("Relayout", "Re-run layout", () => {
                for (const n of this.model.nodes.values()) n.pinned = false;
                this.runLayout(true);
            });
            addBtn("Undo", "Undo last right-click expansion", () => this.undoLastExpansion());
            addBtn("Reset", "Reset back to initial query results", () => this.resetToQueryResults());

            const addToggle = (label, checked, title, onChange) => {
                const wrap = document.createElement("label");
                wrap.className = "tripatha-graph-toggle";
                if (title) wrap.title = title;
                const inp = document.createElement("input");
                inp.type = "checkbox";
                inp.checked = checked;
                inp.addEventListener("change", () => onChange(inp.checked));
                const sp = document.createElement("span");
                sp.textContent = label;
                wrap.append(inp, sp);
                bar.appendChild(wrap);
            };

            addToggle("Literals", this.prefs.showLiterals, "Show literals as nodes (when off, inspect them in the node drawer)", (v) => {
                this.prefs.showLiterals = v;
                this.rebuildScene();
                this.runLayout(false);
            });
            addToggle("Triple links", this.prefs.showConstituents, "Show structural subject/object links from <<( s p o )>> triple terms", (v) => {
                this.prefs.showConstituents = v;
                this.rebuildScene();
                this.updatePositions();
            });
            addToggle("Labels", this.prefs.preferLabels, "Display rdfs:label values on IRI nodes when available", (v) => {
                this.prefs.preferLabels = v;
                this.rebuildScene();
                this.updatePositions();
            });

            const limitWrap = document.createElement("label");
            limitWrap.className = "tripatha-graph-limit";
            limitWrap.title = "Max triples fetched per right-click expansion";
            const limitSpan = document.createElement("span");
            limitSpan.textContent = "Expand:";
            const limitSel = document.createElement("select");
            limitSel.className = "tripatha-graph-select";
            [25, 50, 100, 250].forEach((n) => {
                const opt = document.createElement("option");
                opt.value = String(n);
                opt.textContent = String(n);
                if (this.prefs.limit === n) opt.selected = true;
                limitSel.appendChild(opt);
            });
            limitSel.addEventListener("change", () => {
                this.prefs.limit = Number(limitSel.value) || 50;
            });
            limitWrap.append(limitSpan, limitSel);
            bar.appendChild(limitWrap);

            const search = document.createElement("input");
            search.type = "search";
            search.className = "tripatha-graph-search";
            search.placeholder = "Filter / find node…";
            search.setAttribute("aria-label", "Filter or find node in graph");
            search.addEventListener("input", () => {
                this.searchTerm = search.value.trim().toLowerCase();
                this.applyHighlights();
            });
            search.addEventListener("keydown", (ev) => {
                if (ev.key === "Enter" && this.searchTerm) {
                    const match = this.findMatchingNode(this.searchTerm);
                    if (match) {
                        this.centerOnNode(match);
                        this.selectItem("node", match.id);
                    }
                }
            });
            bar.appendChild(search);

            addBtn("SVG", "Download graph as SVG", () => this.exportSvg());
            addBtn("PNG", "Download graph as PNG", () => this.exportPng());

            root.appendChild(bar);
        }

        buildFooter(root) {
            const footer = document.createElement("div");
            footer.className = "tripatha-graph-footer";

            const status = document.createElement("div");
            status.className = "tripatha-graph-status";
            status.setAttribute("role", "status");
            status.setAttribute("aria-live", "polite");
            this.statusEl = status;

            const stats = document.createElement("div");
            stats.className = "tripatha-graph-stats";
            this.statsEl = stats;

            const legend = document.createElement("div");
            legend.className = "tripatha-graph-legend";
            const items = [
                ["iri", "IRI"],
                ["bnode", "Blank node"],
                ["literal", "Literal"],
                ["dirlit", "Dir literal (@rtl/@ltr)"],
                ["triple", "Triple term <<( )>>"],
                ["reifier", "Reifier (~)"],
            ];
            for (const [cls, text] of items) {
                const chip = document.createElement("span");
                chip.className = "tripatha-graph-leg-item";
                const dot = document.createElement("span");
                dot.className = "tripatha-graph-leg-dot tripatha-graph-leg-" + cls;
                const lbl = document.createElement("span");
                lbl.textContent = text;
                chip.append(dot, lbl);
                legend.appendChild(chip);
            }

            footer.append(status, stats, legend);
            root.appendChild(footer);
        }

        buildSvgDefs(svg) {
            const defs = svgEl("defs");
            const markers = [
                ["tripatha-arr-asserted", "#0e7490"],
                ["tripatha-arr-reifies", "#7c3aed"],
                ["tripatha-arr-annotation", "#9333ea"],
                ["tripatha-arr-constituent", "#6366f1"],
                ["tripatha-arr-projected", "#94a3b8"],
            ];
            for (const [id, color] of markers) {
                const m = svgEl("marker", {
                    id: id,
                    viewBox: "0 -5 10 10",
                    refX: "9",
                    refY: "0",
                    markerWidth: "7",
                    markerHeight: "7",
                    orient: "auto",
                });
                m.appendChild(svgEl("path", { d: "M0,-4.5 L9.5,0 L0,4.5 Z", fill: color }));
                defs.appendChild(m);
            }
            svg.appendChild(defs);
        }

        wireStageInteractions(stage, svg) {
            let panning = false;
            let panStart = { x: 0, y: 0, vx: 0, vy: 0 };

            const onSvgMouseDown = (ev) => {
                this.hideMenu();
                if (ev.button !== 0) return;
                if (ev.target === svg || ev.target.classList.contains("tripatha-graph-viewport")) {
                    panning = true;
                    panStart = { x: ev.clientX, y: ev.clientY, vx: this.view.x, vy: this.view.y };
                    svg.classList.add("is-panning");
                }
            };
            const onWinMouseMove = (ev) => {
                if (!panning) return;
                this.view.x = panStart.vx + (ev.clientX - panStart.x);
                this.view.y = panStart.vy + (ev.clientY - panStart.y);
                this.applyTransform();
            };
            const onWinMouseUp = () => {
                if (panning) {
                    panning = false;
                    svg.classList.remove("is-panning");
                }
            };
            const onWheel = (ev) => {
                ev.preventDefault();
                const rect = svg.getBoundingClientRect();
                const mx = ev.clientX - rect.left;
                const my = ev.clientY - rect.top;
                const factor = ev.deltaY < 0 ? 1.12 : 0.89;
                const nextScale = Math.max(0.12, Math.min(4, this.view.scale * factor));
                const ratio = nextScale / this.view.scale;
                this.view.x = mx - (mx - this.view.x) * ratio;
                this.view.y = my - (my - this.view.y) * ratio;
                this.view.scale = nextScale;
                this.applyTransform();
            };
            const onBgClick = (ev) => {
                if (ev.target === svg) {
                    this.selected = null;
                    this.inspectorEl.hidden = true;
                    this.applyHighlights();
                }
            };
            const onBgContext = (ev) => {
                if (ev.target === svg) {
                    ev.preventDefault();
                    this.hideMenu();
                }
            };
            const onKeyDown = (ev) => {
                if (ev.key === "Escape") {
                    this.hideMenu();
                }
            };
            const onDocClick = (ev) => {
                if (this.menuEl && !this.menuEl.hidden && !this.menuEl.contains(ev.target)) {
                    this.hideMenu();
                }
            };

            svg.addEventListener("mousedown", onSvgMouseDown);
            svg.addEventListener("wheel", onWheel, { passive: false });
            svg.addEventListener("click", onBgClick);
            svg.addEventListener("contextmenu", onBgContext);
            window.addEventListener("mousemove", onWinMouseMove);
            window.addEventListener("mouseup", onWinMouseUp);
            document.addEventListener("keydown", onKeyDown);
            document.addEventListener("mousedown", onDocClick);

            this.cleanupFns.push(() => {
                window.removeEventListener("mousemove", onWinMouseMove);
                window.removeEventListener("mouseup", onWinMouseUp);
                document.removeEventListener("keydown", onKeyDown);
                document.removeEventListener("mousedown", onDocClick);
            });
        }

        visibleGraph() {
            const nodes = [];
            const visibleIds = new Set();
            for (const n of this.model.nodes.values()) {
                if (n.hidden) continue;
                if (!this.prefs.showLiterals && n.kind === "literal") continue;
                if (nodes.length >= MAX_RENDER_NODES) break;
                nodes.push(n);
                visibleIds.add(n.id);
            }
            const edges = [];
            for (const e of this.model.edges.values()) {
                if (!visibleIds.has(e.source) || !visibleIds.has(e.target)) continue;
                if (!this.prefs.showConstituents && e.kind === "constituent") continue;
                if (edges.length >= MAX_RENDER_EDGES) break;
                edges.push(e);
            }
            return { nodes: nodes, edges: edges };
        }

        rebuildScene() {
            const vis = this.visibleGraph();
            this.edgesG.textContent = "";
            this.nodesG.textContent = "";
            this.nodeDom.clear();
            this.edgeDom.clear();
            this.nodeDims.clear();

            // Precompute node dimensions
            for (const node of vis.nodes) {
                this.nodeDims.set(node.id, nodeDimensions(node, this.prefs, this.model.prefixes));
            }

            // Group parallel edges between the same unordered pair for smooth curve fan-out
            const pairGroups = new Map();
            for (const edge of vis.edges) {
                const a = edge.source < edge.target ? edge.source : edge.target;
                const b = edge.source < edge.target ? edge.target : edge.source;
                const key = a + "||" + b;
                if (!pairGroups.has(key)) pairGroups.set(key, []);
                pairGroups.get(key).push(edge);
            }
            const edgeCurve = new Map();
            for (const list of pairGroups.values()) {
                const count = list.length;
                list.forEach((edge, idx) => {
                    const offset = count === 1 ? 0 : (idx - (count - 1) / 2) * 34;
                    const sign = edge.source <= edge.target ? 1 : -1;
                    edgeCurve.set(edge.id, offset * sign);
                });
            }

            // Render edges
            for (const edge of vis.edges) {
                const g = svgEl("g", { class: "tripatha-edge tripatha-edge-" + edge.kind, "data-id": edge.id });
                const hit = svgEl("path", { class: "tripatha-edge-hit" });
                const path = svgEl("path", {
                    class: "tripatha-edge-path",
                    "marker-end": "url(#tripatha-arr-" + edge.kind + ")",
                });
                const lblBg = svgEl("rect", { class: "tripatha-edge-label-bg", rx: "4", ry: "4" });
                const lbl = svgEl("text", { class: "tripatha-edge-label", "text-anchor": "middle", "dominant-baseline": "central" });
                lbl.textContent = this.edgeLabel(edge);

                g.append(hit, path, lblBg, lbl);
                g.addEventListener("click", (ev) => {
                    ev.stopPropagation();
                    this.hideMenu();
                    this.selectItem("edge", edge.id);
                });
                g.addEventListener("contextmenu", (ev) => {
                    ev.preventDefault();
                    ev.stopPropagation();
                    this.selectItem("edge", edge.id);
                    this.openEdgeMenu(edge, ev);
                });

                this.edgesG.appendChild(g);
                this.edgeDom.set(edge.id, { g: g, hit: hit, path: path, lblBg: lblBg, lbl: lbl, curve: edgeCurve.get(edge.id) || 0, edge: edge });
            }

            // Render nodes
            for (const node of vis.nodes) {
                const dim = this.nodeDims.get(node.id);
                const colors = colorForNode(node);
                const g = svgEl("g", {
                    class: "tripatha-node tripatha-node-" + node.kind
                        + (node.isReifier ? " is-reifier" : "")
                        + (node.origin === "expanded" ? " is-expanded" : "")
                        + (node.pinned ? " is-pinned" : ""),
                    "data-id": node.id,
                });

                const halfW = dim.w / 2;
                const halfH = dim.h / 2;

                if (node.kind === "triple") {
                    // Double-bordered compound card for RDF 1.2 triple terms <<( s p o )>>
                    const outer = svgEl("rect", {
                        x: -halfW, y: -halfH, width: dim.w, height: dim.h, rx: 10, ry: 10,
                        fill: colors.fill, stroke: colors.stroke, "stroke-width": 2,
                        class: "tripatha-node-shape",
                    });
                    const inner = svgEl("rect", {
                        x: -halfW + 3.5, y: -halfH + 3.5, width: dim.w - 7, height: dim.h - 7, rx: 7, ry: 7,
                        fill: "none", stroke: colors.stroke, "stroke-width": 1,
                        "stroke-dasharray": node.isAsserted ? "none" : "4 3",
                        opacity: "0.75",
                    });
                    g.append(outer, inner);
                } else if (node.isReifier) {
                    // Chamfered / hexagonal reifier pill
                    const c = 10;
                    const pts = [
                        (-halfW + c) + "," + (-halfH),
                        (halfW - c) + "," + (-halfH),
                        halfW + ",0",
                        (halfW - c) + "," + halfH,
                        (-halfW + c) + "," + halfH,
                        (-halfW) + ",0",
                    ].join(" ");
                    const poly = svgEl("polygon", {
                        points: pts,
                        fill: colors.fill, stroke: colors.stroke, "stroke-width": 2,
                        "stroke-dasharray": node.kind === "bnode" ? "5 3" : "none",
                        class: "tripatha-node-shape",
                    });
                    g.appendChild(poly);
                } else {
                    const rx = node.kind === "literal" ? 5 : 17;
                    const rect = svgEl("rect", {
                        x: -halfW, y: -halfH, width: dim.w, height: dim.h, rx: rx, ry: rx,
                        fill: colors.fill, stroke: colors.stroke, "stroke-width": 1.8,
                        "stroke-dasharray": node.kind === "bnode" ? "5 3" : "none",
                        class: "tripatha-node-shape",
                    });
                    g.appendChild(rect);
                }

                // Primary text (with native SVG BiDi direction for RDF 1.2 rtl/ltr strings!)
                const textAttrs = {
                    x: 0,
                    y: dim.display.secondary ? -6 : 1,
                    "text-anchor": "middle",
                    "dominant-baseline": "central",
                    fill: colors.text,
                    class: "tripatha-node-title",
                };
                if (dim.display.dir) {
                    textAttrs.direction = dim.display.dir;
                    textAttrs["unicode-bidi"] = "isolate";
                }
                const titleEl = svgEl("text", textAttrs);
                titleEl.textContent = dim.display.primary;
                g.appendChild(titleEl);

                if (dim.display.secondary) {
                    const subEl = svgEl("text", {
                        x: 0,
                        y: 11,
                        "text-anchor": "middle",
                        "dominant-baseline": "central",
                        fill: colors.stroke,
                        class: "tripatha-node-sub",
                    });
                    subEl.textContent = dim.display.secondary;
                    g.appendChild(subEl);
                }

                // Asserted vs quoted dot on triple-term nodes
                if (node.kind === "triple") {
                    const dot = svgEl("circle", {
                        cx: -halfW + 12,
                        cy: -halfH + 12,
                        r: 4,
                        fill: node.isAsserted ? "#16a34a" : "#ffffff",
                        stroke: node.isAsserted ? "#16a34a" : "#7c3aed",
                        "stroke-width": 1.5,
                    });
                    g.appendChild(dot);
                }

                // Pin dot
                const pinDot = svgEl("circle", {
                    cx: halfW - 8,
                    cy: -halfH + 8,
                    r: 3.5,
                    class: "tripatha-node-pin-dot",
                });
                g.appendChild(pinDot);

                this.wireNodeEvents(g, node);
                this.nodesG.appendChild(g);
                this.nodeDom.set(node.id, { g: g, node: node, dim: dim });
            }

            this.updateStats(vis);
            this.applyHighlights();
        }

        edgeLabel(edge) {
            if (edge.labelOverride) {
                return edge.labelOverride;
            }
            if (edge.kind === "reifies") {
                return "«reifies»";
            }
            if (edge.predicate.type === "uri") {
                if (edge.predicate.value === RDF_TYPE) {
                    return "a";
                }
                return truncate(shortenIri(edge.predicate.value, this.model.prefixes), 26);
            }
            return truncate(String(edge.predicate.value || ""), 24);
        }

        wireNodeEvents(g, node) {
            let dragging = false;
            let moved = false;
            let startClient = { x: 0, y: 0 };
            let startNode = { x: 0, y: 0 };

            const onMouseMove = (ev) => {
                if (!dragging) return;
                const dx = (ev.clientX - startClient.x) / this.view.scale;
                const dy = (ev.clientY - startClient.y) / this.view.scale;
                if (Math.hypot(dx, dy) > 3) {
                    moved = true;
                }
                node.x = startNode.x + dx;
                node.y = startNode.y + dy;
                node.vx = 0;
                node.vy = 0;
                node.pinned = true;
                g.classList.add("is-pinned");
                this.updatePositions();
            };

            const onMouseUp = () => {
                if (!dragging) return;
                dragging = false;
                window.removeEventListener("mousemove", onMouseMove);
                window.removeEventListener("mouseup", onMouseUp);
                if (!moved) {
                    this.selectItem("node", node.id);
                }
            };

            g.addEventListener("mousedown", (ev) => {
                if (ev.button !== 0) return;
                ev.stopPropagation();
                this.hideMenu();
                dragging = true;
                moved = false;
                startClient = { x: ev.clientX, y: ev.clientY };
                startNode = { x: node.x, y: node.y };
                window.addEventListener("mousemove", onMouseMove);
                window.addEventListener("mouseup", onMouseUp);
            });

            g.addEventListener("dblclick", (ev) => {
                ev.stopPropagation();
                this.hideMenu();
                this.expandNodeAll(node);
            });

            g.addEventListener("contextmenu", (ev) => {
                ev.preventDefault();
                ev.stopPropagation();
                this.selectItem("node", node.id);
                this.openNodeMenu(node, ev);
            });

            g.addEventListener("mouseenter", () => {
                this.hoveredNodeId = node.id;
                this.applyHighlights();
            });
            g.addEventListener("mouseleave", () => {
                if (this.hoveredNodeId === node.id) {
                    this.hoveredNodeId = null;
                    this.applyHighlights();
                }
            });
        }

        // ---- Physics & Positions ----

        runLayout(fitAfter) {
            this.stopSim();
            const vis = this.visibleGraph();
            if (!vis.nodes.length) return;

            if (this.prefs.layout === "radial") {
                const center = this.selected && this.selected.kind === "node"
                    ? this.model.nodes.get(this.selected.id) : null;
                applyRadialLayout(vis.nodes, vis.edges, center);
                this.updatePositions();
                if (fitAfter) this.fitToView();
                return;
            }
            if (this.prefs.layout === "hierarchical") {
                applyHierarchicalLayout(vis.nodes, vis.edges);
                this.updatePositions();
                if (fitAfter) this.fitToView();
                return;
            }

            // Force-directed simulation (pre-warm synchronously for crisp initial frame, then animate briefly)
            applyInitialCircle(vis.nodes, 0, 0);
            const preTicks = vis.nodes.length > 150 ? 45 : 80;
            for (let t = 0; t < preTicks; t++) {
                this.stepForce(vis.nodes, vis.edges, 0.85);
            }
            this.updatePositions();
            if (fitAfter) {
                this.fitToView();
            }

            this.simTicks = 90;
            const tick = () => {
                if (!this.model || this.simTicks <= 0) {
                    this.raf = null;
                    return;
                }
                const cur = this.visibleGraph();
                const energy = this.stepForce(cur.nodes, cur.edges, 0.78);
                this.updatePositions();
                this.simTicks--;
                if (energy < 0.08) {
                    this.simTicks = 0;
                    this.raf = null;
                    return;
                }
                this.raf = window.requestAnimationFrame(tick);
            };
            this.raf = window.requestAnimationFrame(tick);
        }

        stepForce(nodes, edges, damping) {
            const count = nodes.length;
            const repulsion = count > 120 ? 22000 : 34000;
            const springLen = 190;
            const springK = 0.028;
            const gravity = 0.012;

            const byId = new Map();
            for (const n of nodes) byId.set(n.id, n);

            // Repulsion + collision avoidance
            for (let i = 0; i < count; i++) {
                const a = nodes[i];
                const da = this.nodeDims.get(a.id) || { w: 120, h: 36 };
                for (let j = i + 1; j < count; j++) {
                    const b = nodes[j];
                    const db = this.nodeDims.get(b.id) || { w: 120, h: 36 };
                    let dx = b.x - a.x;
                    let dy = b.y - a.y;
                    let distSq = dx * dx + dy * dy;
                    if (distSq < 1) {
                        dx = (Math.random() - 0.5) * 4;
                        dy = (Math.random() - 0.5) * 4;
                        distSq = dx * dx + dy * dy + 1;
                    }
                    const dist = Math.sqrt(distSq);
                    let f = repulsion / distSq;
                    // Box collision push
                    const minX = (da.w + db.w) * 0.5 + 24;
                    const minY = (da.h + db.h) * 0.5 + 22;
                    if (Math.abs(dx) < minX && Math.abs(dy) < minY) {
                        f += 14;
                    }
                    const fx = (dx / dist) * f;
                    const fy = (dy / dist) * f;
                    if (!a.pinned) { a.vx -= fx; a.vy -= fy; }
                    if (!b.pinned) { b.vx += fx; b.vy += fy; }
                }
            }

            // Link springs
            for (const e of edges) {
                const s = byId.get(e.source);
                const t = byId.get(e.target);
                if (!s || !t || s === t) continue;
                const dx = t.x - s.x;
                const dy = t.y - s.y;
                const dist = Math.hypot(dx, dy) || 1;
                const ideal = e.kind === "constituent" ? 155 : springLen;
                const f = (dist - ideal) * springK;
                const fx = (dx / dist) * f;
                const fy = (dy / dist) * f;
                if (!s.pinned) { s.vx += fx; s.vy += fy; }
                if (!t.pinned) { t.vx -= fx; t.vy -= fy; }
            }

            // Centering + integrate
            let totalMove = 0;
            for (const n of nodes) {
                if (n.pinned) continue;
                n.vx = (n.vx - n.x * gravity) * damping;
                n.vy = (n.vy - n.y * gravity) * damping;
                const speed = Math.hypot(n.vx, n.vy);
                if (speed > 26) {
                    n.vx = (n.vx / speed) * 26;
                    n.vy = (n.vy / speed) * 26;
                }
                n.x += n.vx;
                n.y += n.vy;
                totalMove += Math.abs(n.vx) + Math.abs(n.vy);
            }
            return totalMove / Math.max(1, count);
        }

        stopSim() {
            if (this.raf !== null) {
                window.cancelAnimationFrame(this.raf);
                this.raf = null;
            }
        }

        /** Computes where a ray from center (cx, cy) toward (tx, ty) exits a rectangle (w, h). */
        rectEdgePoint(cx, cy, w, h, tx, ty) {
            const dx = tx - cx;
            const dy = ty - cy;
            if (dx === 0 && dy === 0) return { x: cx, y: cy };
            const hw = w / 2 + 4;
            const hh = h / 2 + 4;
            const sx = dx !== 0 ? hw / Math.abs(dx) : Infinity;
            const sy = dy !== 0 ? hh / Math.abs(dy) : Infinity;
            const t = Math.min(sx, sy);
            return { x: cx + dx * t, y: cy + dy * t };
        }

        updatePositions() {
            for (const entry of this.nodeDom.values()) {
                entry.g.setAttribute("transform", "translate(" + entry.node.x.toFixed(1) + "," + entry.node.y.toFixed(1) + ")");
            }

            for (const item of this.edgeDom.values()) {
                const sEntry = this.nodeDom.get(item.edge.source);
                const tEntry = this.nodeDom.get(item.edge.target);
                if (!sEntry || !tEntry) continue;
                const s = sEntry.node;
                const t = tEntry.node;
                let d;
                let lx;
                let ly;

                if (s.id === t.id) {
                    // Self-loop above the node
                    const r = sEntry.dim.h / 2;
                    const x0 = s.x - 16;
                    const y0 = s.y - r;
                    const x1 = s.x + 16;
                    const y1 = s.y - r;
                    const cy = s.y - r - 68;
                    d = "M" + x0.toFixed(1) + "," + y0.toFixed(1)
                        + " C" + (s.x - 52).toFixed(1) + "," + cy.toFixed(1)
                        + " " + (s.x + 52).toFixed(1) + "," + cy.toFixed(1)
                        + " " + x1.toFixed(1) + "," + y1.toFixed(1);
                    lx = s.x;
                    ly = cy + 8;
                } else {
                    const mx = (s.x + t.x) / 2;
                    const my = (s.y + t.y) / 2;
                    const dx = t.x - s.x;
                    const dy = t.y - s.y;
                    const dist = Math.hypot(dx, dy) || 1;
                    const nx = -dy / dist;
                    const ny = dx / dist;
                    const cx = mx + nx * item.curve;
                    const cy = my + ny * item.curve;

                    const p0 = this.rectEdgePoint(s.x, s.y, sEntry.dim.w, sEntry.dim.h, cx, cy);
                    const p1 = this.rectEdgePoint(t.x, t.y, tEntry.dim.w, tEntry.dim.h, cx, cy);

                    d = "M" + p0.x.toFixed(1) + "," + p0.y.toFixed(1)
                        + " Q" + cx.toFixed(1) + "," + cy.toFixed(1)
                        + " " + p1.x.toFixed(1) + "," + p1.y.toFixed(1);

                    // Quadratic Bezier midpoint at t=0.5
                    lx = 0.25 * p0.x + 0.5 * cx + 0.25 * p1.x;
                    ly = 0.25 * p0.y + 0.5 * cy + 0.25 * p1.y;
                }

                item.path.setAttribute("d", d);
                item.hit.setAttribute("d", d);
                item.lbl.setAttribute("x", lx.toFixed(1));
                item.lbl.setAttribute("y", ly.toFixed(1));

                const lw = Math.max(24, item.lbl.textContent.length * 5.9 + 10);
                item.lblBg.setAttribute("x", (lx - lw / 2).toFixed(1));
                item.lblBg.setAttribute("y", (ly - 8).toFixed(1));
                item.lblBg.setAttribute("width", lw.toFixed(1));
                item.lblBg.setAttribute("height", "16");
            }
        }

        applyTransform() {
            if (!this.viewportG) return;
            this.viewportG.setAttribute(
                "transform",
                "translate(" + this.view.x.toFixed(1) + "," + this.view.y.toFixed(1) + ") scale(" + this.view.scale.toFixed(3) + ")"
            );
        }

        fitToView() {
            if (!this.svg || !this.nodeDom.size) return;
            const rect = this.svg.getBoundingClientRect();
            const width = rect.width || 800;
            const height = rect.height || 520;
            let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
            for (const entry of this.nodeDom.values()) {
                minX = Math.min(minX, entry.node.x - entry.dim.w / 2);
                maxX = Math.max(maxX, entry.node.x + entry.dim.w / 2);
                minY = Math.min(minY, entry.node.y - entry.dim.h / 2);
                maxY = Math.max(maxY, entry.node.y + entry.dim.h / 2);
            }
            const pad = 48;
            const gw = Math.max(100, maxX - minX);
            const gh = Math.max(100, maxY - minY);
            const scale = Math.max(0.2, Math.min(1.4, Math.min((width - pad * 2) / gw, (height - pad * 2) / gh)));
            this.view.scale = scale;
            this.view.x = width / 2 - ((minX + maxX) / 2) * scale;
            this.view.y = height / 2 - ((minY + maxY) / 2) * scale;
            this.applyTransform();
        }

        zoomBy(factor) {
            if (!this.svg) return;
            const rect = this.svg.getBoundingClientRect();
            const cx = (rect.width || 800) / 2;
            const cy = (rect.height || 520) / 2;
            const next = Math.max(0.12, Math.min(4, this.view.scale * factor));
            const ratio = next / this.view.scale;
            this.view.x = cx - (cx - this.view.x) * ratio;
            this.view.y = cy - (cy - this.view.y) * ratio;
            this.view.scale = next;
            this.applyTransform();
        }

        centerOnNode(node) {
            if (!this.svg || !node) return;
            const rect = this.svg.getBoundingClientRect();
            const cx = (rect.width || 800) / 2;
            const cy = (rect.height || 520) / 2;
            this.view.x = cx - node.x * this.view.scale;
            this.view.y = cy - node.y * this.view.scale;
            this.applyTransform();
        }

        // ---- Highlighting & Selection ----

        findMatchingNode(term) {
            for (const entry of this.nodeDom.values()) {
                if (this.nodeMatchesSearch(entry.node, term)) {
                    return entry.node;
                }
            }
            return null;
        }

        nodeMatchesSearch(node, term) {
            if (!term) return true;
            if (termText(node.binding).toLowerCase().includes(term)) return true;
            if (node.binding.type === "uri" && shortenIri(node.binding.value, this.model.prefixes).toLowerCase().includes(term)) {
                return true;
            }
            for (const l of node.labels) {
                if (String(l.value || "").toLowerCase().includes(term)) return true;
            }
            return false;
        }

        applyHighlights() {
            const focusId = this.hoveredNodeId || (this.selected && this.selected.kind === "node" ? this.selected.id : null);
            const neighbors = new Set();
            if (focusId) {
                neighbors.add(focusId);
                for (const item of this.edgeDom.values()) {
                    if (item.edge.source === focusId) neighbors.add(item.edge.target);
                    if (item.edge.target === focusId) neighbors.add(item.edge.source);
                }
            }

            for (const [id, entry] of this.nodeDom.entries()) {
                const isSel = this.selected && this.selected.kind === "node" && this.selected.id === id;
                const matchSearch = this.nodeMatchesSearch(entry.node, this.searchTerm);
                const dimmed = (this.searchTerm && !matchSearch)
                    || (!this.searchTerm && focusId && !neighbors.has(id));
                entry.g.classList.toggle("is-selected", !!isSel);
                entry.g.classList.toggle("is-search-hit", !!(this.searchTerm && matchSearch));
                entry.g.classList.toggle("is-dimmed", !!dimmed);
            }

            for (const [id, item] of this.edgeDom.entries()) {
                const isSel = this.selected && this.selected.kind === "edge" && this.selected.id === id;
                const connected = focusId && (item.edge.source === focusId || item.edge.target === focusId);
                const dimmed = (this.searchTerm && (!this.nodeMatchesSearch(this.model.nodes.get(item.edge.source), this.searchTerm)
                    && !this.nodeMatchesSearch(this.model.nodes.get(item.edge.target), this.searchTerm)))
                    || (!this.searchTerm && focusId && !connected);
                item.g.classList.toggle("is-selected", !!isSel);
                item.g.classList.toggle("is-dimmed", !!dimmed);
            }
        }

        selectItem(kind, id) {
            this.selected = { kind: kind, id: id };
            this.applyHighlights();
            this.renderInspector();
        }

        // ---- Inspector Drawer ----

        renderInspector() {
            const el = this.inspectorEl;
            if (!el || !this.selected) {
                if (el) el.hidden = true;
                return;
            }
            el.textContent = "";
            el.hidden = false;

            const head = document.createElement("div");
            head.className = "tripatha-graph-insp-head";
            const title = document.createElement("strong");
            const closeBtn = document.createElement("button");
            closeBtn.type = "button";
            closeBtn.className = "tripatha-graph-insp-close";
            closeBtn.textContent = "×";
            closeBtn.setAttribute("aria-label", "Close inspector");
            closeBtn.addEventListener("click", () => {
                this.selected = null;
                el.hidden = true;
                this.applyHighlights();
            });
            head.append(title, closeBtn);
            el.appendChild(head);

            const body = document.createElement("div");
            body.className = "tripatha-graph-insp-body";
            el.appendChild(body);

            const addRow = (k, vNodeOrText) => {
                const row = document.createElement("div");
                row.className = "tripatha-graph-insp-row";
                const lbl = document.createElement("div");
                lbl.className = "tripatha-graph-insp-k";
                lbl.textContent = k;
                const val = document.createElement("div");
                val.className = "tripatha-graph-insp-v";
                if (typeof vNodeOrText === "string") {
                    val.textContent = vNodeOrText;
                } else {
                    val.appendChild(vNodeOrText);
                }
                row.append(lbl, val);
                body.appendChild(row);
            };

            if (this.selected.kind === "node") {
                const node = this.model.nodes.get(this.selected.id);
                if (!node) {
                    el.hidden = true;
                    return;
                }
                const kindLabel = node.kind === "triple" ? "RDF 1.2 Triple Term"
                    : node.isReifier ? (node.kind === "bnode" ? "RDF 1.2 Reifier (Blank Node)" : "RDF 1.2 Reifier (IRI)")
                    : node.kind === "uri" ? "IRI"
                    : node.kind === "bnode" ? "Blank Node"
                    : directionOf(node.binding) ? "RDF 1.2 Directional Literal" : "Literal";
                title.textContent = kindLabel;

                const b = node.binding;
                if (b.type === "uri") {
                    addRow("CURIE", shortenIri(b.value, this.model.prefixes));
                    addRow("Full IRI", b.value);
                } else if (b.type === "bnode") {
                    addRow("Blank Node", "_:" + b.value);
                } else if (b.type === "literal") {
                    const bdi = document.createElement("bdi");
                    const dir = directionOf(b);
                    if (dir) bdi.dir = dir;
                    bdi.textContent = b.value;
                    addRow("Value", bdi);
                    if (b["xml:lang"]) {
                        addRow("Language", b["xml:lang"] + (dir ? " (direction: " + dir.toUpperCase() + ")" : ""));
                    }
                    if (b.datatype) {
                        addRow("Datatype", shortenIri(b.datatype, this.model.prefixes) + " (" + b.datatype + ")");
                    }
                } else if (b.type === "triple" && b.term) {
                    addRow("Status", node.isAsserted ? "Asserted in graph (and quoted)" : "Quoted triple term (unasserted in view)");
                    addRow("Nesting depth", String(node.depth));
                    addRow("N-Triples 1.2", termText(b));
                    const parts = document.createElement("div");
                    parts.className = "tripatha-graph-tt-parts";
                    [
                        ["Subject", b.term.subject],
                        ["Predicate", b.term.predicate],
                        ["Object", b.term.object],
                    ].forEach(([label, part]) => {
                        const line = document.createElement("div");
                        line.className = "tripatha-graph-tt-part";
                        const k = document.createElement("span");
                        k.className = "tripatha-graph-tt-k";
                        k.textContent = label + ": ";
                        const v = document.createElement("button");
                        v.type = "button";
                        v.className = "tripatha-graph-link-btn";
                        v.textContent = shortTermLabel(part, this.model.prefixes, 42);
                        v.addEventListener("click", () => {
                            const target = this.model.nodes.get(termKey(part));
                            if (target) {
                                this.centerOnNode(target);
                                this.selectItem("node", target.id);
                            }
                        });
                        line.append(k, v);
                        parts.appendChild(line);
                    });
                    addRow("Constituents", parts);
                }

                if (node.types.size > 0) {
                    addRow("rdf:type", [...node.types].map((t) => shortenIri(t, this.model.prefixes)).join(", "));
                }

                if (node.literalProps.length > 0) {
                    const list = document.createElement("div");
                    list.className = "tripatha-graph-prop-list";
                    for (const lp of node.literalProps.slice(0, 20)) {
                        const item = document.createElement("div");
                        item.className = "tripatha-graph-prop-item";
                        const pk = document.createElement("span");
                        pk.className = "tripatha-graph-prop-k";
                        pk.textContent = shortenIri(lp.predicate.value, this.model.prefixes) + ": ";
                        const pv = document.createElement("bdi");
                        const dir = directionOf(lp.value);
                        if (dir) pv.dir = dir;
                        pv.textContent = lp.value.value;
                        item.append(pk, pv);
                        if (lp.value["xml:lang"]) {
                            const tag = document.createElement("span");
                            tag.className = "tripatha-graph-lang-chip";
                            tag.textContent = "@" + languageTag(lp.value);
                            item.appendChild(tag);
                        }
                        list.appendChild(item);
                    }
                    addRow("Literal Properties (" + node.literalProps.length + ")", list);
                }

                // Quick exploration action buttons (mirrors right-click menu for convenience)
                const actions = document.createElement("div");
                actions.className = "tripatha-graph-insp-actions";
                const addAct = (label, fn) => {
                    const btn = document.createElement("button");
                    btn.type = "button";
                    btn.className = "tripatha-graph-btn";
                    btn.textContent = label;
                    btn.addEventListener("click", fn);
                    actions.appendChild(btn);
                };
                if (node.kind === "triple") {
                    addAct("Find Reifiers & Annotations", () => this.expandNodeAnnotations(node));
                    addAct("Find Referencing", () => this.expandNodeIncoming(node));
                    addAct("Check Asserted", () => this.checkTripleAsserted(node));
                } else if (node.kind === "literal") {
                    addAct("Find Subjects", () => this.expandNodeIncoming(node));
                    addAct("RDF 1.2 Quotes", () => this.expandNodeAnnotations(node));
                } else {
                    addAct("Expand All", () => this.expandNodeAll(node));
                    addAct("Outgoing →", () => this.expandNodeOutgoing(node));
                    addAct("← Incoming", () => this.expandNodeIncoming(node));
                    addAct("RDF 1.2 Annotations", () => this.expandNodeAnnotations(node));
                }
                addAct("Copy N-Triples", () => this.copyText(termText(node.binding), "Copied term to clipboard."));
                body.appendChild(actions);
            } else {
                const edge = this.model.edges.get(this.selected.id);
                if (!edge) {
                    el.hidden = true;
                    return;
                }
                const sNode = this.model.nodes.get(edge.source);
                const tNode = this.model.nodes.get(edge.target);
                title.textContent = edge.kind === "reifies" ? "RDF 1.2 Reification Edge"
                    : edge.kind === "annotation" ? "RDF 1.2 Annotation Edge"
                    : edge.kind === "constituent" ? "Triple-Term Constituent Link"
                    : edge.kind === "projected" ? "Query Projection Link"
                    : "Asserted RDF Triple";
                if (sNode) addRow("Subject", termText(sNode.binding));
                addRow("Predicate", edge.predicate.type === "uri" ? edge.predicate.value : edge.predicate.value);
                if (tNode) addRow("Object", termText(tNode.binding));
                if (edge.graphs.size > 0) {
                    addRow("Named Graph(s)", [...edge.graphs].join(", "));
                }

                if (sNode && tNode && edge.predicate.type === "uri" && edge.kind !== "constituent" && edge.kind !== "projected") {
                    const actions = document.createElement("div");
                    actions.className = "tripatha-graph-insp-actions";
                    const btnAnn = document.createElement("button");
                    btnAnn.type = "button";
                    btnAnn.className = "tripatha-graph-btn";
                    btnAnn.textContent = "Find RDF 1.2 Annotations";
                    btnAnn.addEventListener("click", () => this.expandEdgeAnnotations(edge));
                    const btnCopy = document.createElement("button");
                    btnCopy.type = "button";
                    btnCopy.className = "tripatha-graph-btn";
                    btnCopy.textContent = "Copy N-Triples 1.2";
                    btnCopy.addEventListener("click", () => {
                        this.copyText(
                            termText(sNode.binding) + " " + termText(edge.predicate) + " " + termText(tNode.binding) + " .",
                            "Copied statement to clipboard."
                        );
                    });
                    actions.append(btnAnn, btnCopy);
                    body.appendChild(actions);
                }
            }
        }

        // ---- Right-Click Context Menus ----

        positionMenu(ev) {
            const stage = this.svg.parentElement;
            const rect = stage.getBoundingClientRect();
            const menu = this.menuEl;
            menu.hidden = false;
            const mw = menu.offsetWidth || 240;
            const mh = menu.offsetHeight || 260;
            let left = ev.clientX - rect.left + 4;
            let top = ev.clientY - rect.top + 4;
            if (left + mw > rect.width - 8) left = Math.max(8, rect.width - mw - 8);
            if (top + mh > rect.height - 8) top = Math.max(8, rect.height - mh - 8);
            menu.style.left = left + "px";
            menu.style.top = top + "px";
        }

        hideMenu() {
            if (this.menuEl) {
                this.menuEl.hidden = true;
                this.menuEl.textContent = "";
            }
        }

        openNodeMenu(node, ev) {
            const menu = this.menuEl;
            menu.textContent = "";

            const header = document.createElement("div");
            header.className = "tripatha-graph-menu-head";
            header.textContent = shortTermLabel(node.binding, this.model.prefixes, 34);
            menu.appendChild(header);

            const addItem = (label, hint, fn) => {
                const btn = document.createElement("button");
                btn.type = "button";
                btn.className = "tripatha-graph-menu-item";
                btn.setAttribute("role", "menuitem");
                const sp = document.createElement("span");
                sp.textContent = label;
                btn.appendChild(sp);
                if (hint) {
                    const h = document.createElement("span");
                    h.className = "tripatha-graph-menu-hint";
                    h.textContent = hint;
                    btn.appendChild(h);
                }
                btn.addEventListener("click", () => {
                    this.hideMenu();
                    fn();
                });
                menu.appendChild(btn);
            };
            const addSep = () => {
                const hr = document.createElement("div");
                hr.className = "tripatha-graph-menu-sep";
                menu.appendChild(hr);
            };

            if (node.kind === "triple") {
                addItem("Find RDF 1.2 reifiers & annotations", "rdf:reifies", () => this.expandNodeAnnotations(node));
                addItem("Find statements referencing this triple", "?s ?p <<( )>>", () => this.expandNodeIncoming(node));
                addItem("Check if asserted in store", "ASK", () => this.checkTripleAsserted(node));
                if (node.binding.term) {
                    const sNode = this.model.nodes.get(termKey(node.binding.term.subject));
                    const oNode = this.model.nodes.get(termKey(node.binding.term.object));
                    if (sNode) addItem("Expand subject", shortTermLabel(sNode.binding, this.model.prefixes, 18), () => this.expandNodeAll(sNode));
                    if (oNode && oNode.kind !== "literal") addItem("Expand object", shortTermLabel(oNode.binding, this.model.prefixes, 18), () => this.expandNodeAll(oNode));
                }
            } else if (node.kind === "literal") {
                addItem("Find subjects with this literal", "?s ?p lit", () => this.expandNodeIncoming(node));
                addItem("Find RDF 1.2 annotations quoting literal", "rdf:reifies", () => this.expandNodeAnnotations(node));
            } else {
                addItem("Expand all connected nodes", "out + in + 1.2", () => this.expandNodeAll(node));
                addItem("Expand outgoing triples", "node → ?p → ?o", () => this.expandNodeOutgoing(node));
                addItem("Expand incoming triples", "?s → ?p → node", () => this.expandNodeIncoming(node));
                addItem("Expand RDF 1.2 annotations & reifiers", "rdf:reifies", () => this.expandNodeAnnotations(node));

                // Live predicate-picker submenu section
                addSep();
                const predHeader = document.createElement("div");
                predHeader.className = "tripatha-graph-menu-subhead";
                predHeader.textContent = "Expand by predicate…";
                menu.appendChild(predHeader);
                const predBox = document.createElement("div");
                predBox.className = "tripatha-graph-menu-preds";
                predBox.textContent = "Loading predicates…";
                menu.appendChild(predBox);
                this.populatePredicatePicker(node, predBox);
            }

            addSep();
            addItem(node.pinned ? "Unpin position" : "Pin position", "", () => {
                node.pinned = !node.pinned;
                const dom = this.nodeDom.get(node.id);
                if (dom) dom.g.classList.toggle("is-pinned", node.pinned);
            });
            addItem("Focus & center node", "", () => this.centerOnNode(node));
            addItem("Hide node from canvas", "", () => {
                node.hidden = true;
                if (this.selected && this.selected.id === node.id) {
                    this.selected = null;
                    this.inspectorEl.hidden = true;
                }
                this.rebuildScene();
                this.updatePositions();
            });
            addItem("Copy as N-Triples 1.2", "", () => this.copyText(termText(node.binding), "Copied term to clipboard."));
            addItem("Open explore query in new tab", "", () => this.openQueryInNewTab(node.binding));

            this.positionMenu(ev);
        }

        openEdgeMenu(edge, ev) {
            const sNode = this.model.nodes.get(edge.source);
            const tNode = this.model.nodes.get(edge.target);
            if (!sNode || !tNode || edge.predicate.type !== "uri" || edge.kind === "constituent" || edge.kind === "projected") {
                return;
            }
            const menu = this.menuEl;
            menu.textContent = "";

            const header = document.createElement("div");
            header.className = "tripatha-graph-menu-head";
            header.textContent = shortTermLabel(sNode.binding, this.model.prefixes, 14) + " "
                + this.edgeLabel(edge) + " " + shortTermLabel(tNode.binding, this.model.prefixes, 14);
            menu.appendChild(header);

            const addItem = (label, hint, fn) => {
                const btn = document.createElement("button");
                btn.type = "button";
                btn.className = "tripatha-graph-menu-item";
                btn.setAttribute("role", "menuitem");
                const sp = document.createElement("span");
                sp.textContent = label;
                btn.appendChild(sp);
                if (hint) {
                    const h = document.createElement("span");
                    h.className = "tripatha-graph-menu-hint";
                    h.textContent = hint;
                    btn.appendChild(h);
                }
                btn.addEventListener("click", () => {
                    this.hideMenu();
                    fn();
                });
                menu.appendChild(btn);
            };

            addItem("Find RDF 1.2 annotations on this statement", "rdf:reifies", () => this.expandEdgeAnnotations(edge));
            addItem("Copy statement (N-Triples 1.2)", "", () => {
                this.copyText(
                    termText(sNode.binding) + " " + termText(edge.predicate) + " " + termText(tNode.binding) + " .",
                    "Copied statement to clipboard."
                );
            });
            addItem("Open annotation query in new tab", "", () => {
                const q = buildExpandAnnotationsForEdgeQuery(sNode.binding, edge.predicate, tNode.binding, 100);
                if (q && window.ryaYasgui) {
                    window.ryaYasgui.addTab(true, { name: "Annotations: " + this.edgeLabel(edge), yasqe: { value: q } });
                }
            });

            this.positionMenu(ev);
        }

        async populatePredicatePicker(node, container) {
            const q = buildExpandPredicateSummaryQuery(node.binding);
            if (!q) {
                container.textContent = "Not expandable.";
                return;
            }
            try {
                const res = await executeSparql(q);
                if (!container.isConnected) return;
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                container.textContent = "";
                if (!rows.length) {
                    container.textContent = "No connected predicates.";
                    return;
                }
                for (const row of rows.slice(0, 12)) {
                    if (!row.p || row.p.type !== "uri") continue;
                    const dir = row.dir && row.dir.value === "in" ? "in" : "out";
                    const cnt = row.count ? row.count.value : "";
                    const btn = document.createElement("button");
                    btn.type = "button";
                    btn.className = "tripatha-graph-menu-item tripatha-graph-menu-pred";
                    const left = document.createElement("span");
                    left.textContent = (dir === "in" ? "← " : "→ ") + truncate(shortenIri(row.p.value, this.model.prefixes), 22);
                    const right = document.createElement("span");
                    right.className = "tripatha-graph-menu-hint";
                    right.textContent = cnt;
                    btn.append(left, right);
                    btn.addEventListener("click", () => {
                        this.hideMenu();
                        this.expandNodeByPredicate(node, row.p.value, dir);
                    });
                    container.appendChild(btn);
                }
            } catch (err) {
                if (container.isConnected) {
                    container.textContent = "Could not load predicates.";
                }
            }
        }

        // ---- Live Right-Click Expansion Operations ----

        beginDelta() {
            return {
                prevNodes: new Set(this.model.nodes.keys()),
                prevEdges: new Set(this.model.edges.keys()),
            };
        }

        commitDelta(delta, anchorNode, label, elapsedMs) {
            const addedNodes = [];
            const addedEdgeIds = [];
            for (const [id, n] of this.model.nodes.entries()) {
                if (!delta.prevNodes.has(id)) {
                    addedNodes.push(n);
                }
            }
            for (const id of this.model.edges.keys()) {
                if (!delta.prevEdges.has(id)) {
                    addedEdgeIds.push(id);
                }
            }
            if (addedNodes.length || addedEdgeIds.length) {
                this.model.history.push({
                    nodeIds: addedNodes.map((n) => n.id),
                    edgeIds: addedEdgeIds,
                });
                if (anchorNode) {
                    placeNewNodesAround(anchorNode, addedNodes);
                }
                this.rebuildScene();
                this.runLayout(false);
                this.renderInspector();
                this.setStatus(
                    label + ": +" + addedNodes.length + " node" + (addedNodes.length === 1 ? "" : "s")
                    + ", +" + addedEdgeIds.length + " edge" + (addedEdgeIds.length === 1 ? "" : "s")
                    + " (" + elapsedMs + " ms)",
                    "ok"
                );
            } else {
                this.setStatus(label + ": no new connections found (" + elapsedMs + " ms)", "info");
            }
        }

        async expandNodeOutgoing(node) {
            const q = buildExpandOutgoingQuery(node.binding, this.prefs.limit);
            if (!q) return;
            this.setStatus("Expanding outgoing from " + shortTermLabel(node.binding, this.model.prefixes, 28) + "…", "busy");
            try {
                const res = await executeSparql(q);
                const delta = this.beginDelta();
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                for (const row of rows) {
                    if (row.p && row.o) {
                        this.model.addTriple(node.binding, row.p, row.o, "expanded", null);
                    }
                }
                node.expanded.out = true;
                this.commitDelta(delta, node, "Outgoing " + shortTermLabel(node.binding, this.model.prefixes, 22), res.elapsedMs);
            } catch (err) {
                this.setStatus("Expansion failed: " + (err.message || err), "error");
            }
        }

        async expandNodeIncoming(node) {
            const q = buildExpandIncomingQuery(node.binding, this.prefs.limit);
            if (!q) return;
            this.setStatus("Expanding incoming to " + shortTermLabel(node.binding, this.model.prefixes, 28) + "…", "busy");
            try {
                const res = await executeSparql(q);
                const delta = this.beginDelta();
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                for (const row of rows) {
                    if (row.s && row.p) {
                        this.model.addTriple(row.s, row.p, node.binding, "expanded", null);
                    }
                }
                node.expanded.in = true;
                this.commitDelta(delta, node, "Incoming " + shortTermLabel(node.binding, this.model.prefixes, 22), res.elapsedMs);
            } catch (err) {
                this.setStatus("Expansion failed: " + (err.message || err), "error");
            }
        }

        async expandNodeByPredicate(node, predIri, dir) {
            const q = buildExpandByPredicateQuery(node.binding, predIri, dir, this.prefs.limit);
            if (!q) return;
            const pLbl = shortenIri(predIri, this.model.prefixes);
            this.setStatus("Expanding " + (dir === "in" ? "← " : "→ ") + pLbl + "…", "busy");
            try {
                const res = await executeSparql(q);
                const delta = this.beginDelta();
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                const predBinding = { type: "uri", value: predIri };
                for (const row of rows) {
                    if (dir === "in" && row.s) {
                        this.model.addTriple(row.s, predBinding, node.binding, "expanded", null);
                    } else if (dir === "out" && row.o) {
                        this.model.addTriple(node.binding, predBinding, row.o, "expanded", null);
                    }
                }
                this.commitDelta(delta, node, (dir === "in" ? "← " : "→ ") + pLbl, res.elapsedMs);
            } catch (err) {
                this.setStatus("Expansion failed: " + (err.message || err), "error");
            }
        }

        async expandNodeAnnotations(node) {
            const q = buildExpandAnnotationsForNodeQuery(node.binding, this.prefs.limit);
            if (!q) return;
            this.setStatus("Finding RDF 1.2 annotations for " + shortTermLabel(node.binding, this.model.prefixes, 26) + "…", "busy");
            try {
                const res = await executeSparql(q);
                const delta = this.beginDelta();
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                const reifiesPred = { type: "uri", value: RDF_REIFIES };
                for (const row of rows) {
                    const tt = node.kind === "triple" ? node.binding : row.t;
                    if (row.r && tt) {
                        this.model.addTriple(row.r, reifiesPred, tt, "expanded", null);
                        if (row.ap && row.ao) {
                            this.model.addTriple(row.r, row.ap, row.ao, "expanded", null);
                        }
                    }
                }
                node.expanded.ann = true;
                this.commitDelta(delta, node, "RDF 1.2 annotations", res.elapsedMs);
            } catch (err) {
                this.setStatus("Annotation lookup failed: " + (err.message || err), "error");
            }
        }

        async expandNodeAll(node) {
            if (node.kind === "literal") {
                return this.expandNodeIncoming(node);
            }
            if (node.kind === "triple") {
                return this.expandNodeAnnotations(node);
            }
            const qOut = buildExpandOutgoingQuery(node.binding, this.prefs.limit);
            const qIn = buildExpandIncomingQuery(node.binding, this.prefs.limit);
            const qAnn = buildExpandAnnotationsForNodeQuery(node.binding, this.prefs.limit);
            this.setStatus("Expanding all connections for " + shortTermLabel(node.binding, this.model.prefixes, 26) + "…", "busy");
            const t0 = performance.now();
            try {
                const [rOut, rIn, rAnn] = await Promise.all([
                    qOut ? executeSparql(qOut) : Promise.resolve({ json: null }),
                    qIn ? executeSparql(qIn) : Promise.resolve({ json: null }),
                    qAnn ? executeSparql(qAnn).catch(() => ({ json: null })) : Promise.resolve({ json: null }),
                ]);
                const delta = this.beginDelta();
                for (const row of (rOut.json && rOut.json.results && rOut.json.results.bindings) || []) {
                    if (row.p && row.o) this.model.addTriple(node.binding, row.p, row.o, "expanded", null);
                }
                for (const row of (rIn.json && rIn.json.results && rIn.json.results.bindings) || []) {
                    if (row.s && row.p) this.model.addTriple(row.s, row.p, node.binding, "expanded", null);
                }
                const reifiesPred = { type: "uri", value: RDF_REIFIES };
                for (const row of (rAnn.json && rAnn.json.results && rAnn.json.results.bindings) || []) {
                    if (row.r && row.t) {
                        this.model.addTriple(row.r, reifiesPred, row.t, "expanded", null);
                        if (row.ap && row.ao) this.model.addTriple(row.r, row.ap, row.ao, "expanded", null);
                    }
                }
                node.expanded.out = true;
                node.expanded.in = true;
                node.expanded.ann = true;
                this.commitDelta(delta, node, "Expanded " + shortTermLabel(node.binding, this.model.prefixes, 22), Math.round(performance.now() - t0));
            } catch (err) {
                this.setStatus("Expansion failed: " + (err.message || err), "error");
            }
        }

        async expandEdgeAnnotations(edge) {
            const sNode = this.model.nodes.get(edge.source);
            const tNode = this.model.nodes.get(edge.target);
            if (!sNode || !tNode || edge.predicate.type !== "uri") return;
            const q = buildExpandAnnotationsForEdgeQuery(sNode.binding, edge.predicate, tNode.binding, this.prefs.limit);
            if (!q) return;
            this.setStatus("Finding RDF 1.2 annotations on statement…", "busy");
            try {
                const res = await executeSparql(q);
                const delta = this.beginDelta();
                const rows = (res.json && res.json.results && res.json.results.bindings) || [];
                const tt = {
                    type: "triple",
                    term: { subject: sNode.binding, predicate: edge.predicate, object: tNode.binding },
                };
                tt.value = termText(tt);
                const reifiesPred = { type: "uri", value: RDF_REIFIES };
                for (const row of rows) {
                    if (row.r) {
                        this.model.addTriple(row.r, reifiesPred, tt, "expanded", null);
                        if (row.ap && row.ao) {
                            this.model.addTriple(row.r, row.ap, row.ao, "expanded", null);
                        }
                    }
                }
                this.commitDelta(delta, sNode, "Statement annotations", res.elapsedMs);
            } catch (err) {
                this.setStatus("Annotation lookup failed: " + (err.message || err), "error");
            }
        }

        async checkTripleAsserted(node) {
            const q = buildAskAssertedQuery(node.binding);
            if (!q) return;
            this.setStatus("Checking if triple term is asserted…", "busy");
            try {
                const res = await executeSparql(q);
                const asserted = !!(res.json && res.json.boolean);
                if (asserted) {
                    const delta = this.beginDelta();
                    const t = node.binding.term;
                    this.model.addTriple(t.subject, t.predicate, t.object, "expanded", null);
                    node.isAsserted = true;
                    this.commitDelta(delta, node, "Triple is asserted in store", res.elapsedMs);
                } else {
                    node.isAsserted = false;
                    this.rebuildScene();
                    this.updatePositions();
                    this.renderInspector();
                    this.setStatus("Triple term is unasserted (quoted only) (" + res.elapsedMs + " ms)", "info");
                }
            } catch (err) {
                this.setStatus("ASK check failed: " + (err.message || err), "error");
            }
        }

        undoLastExpansion() {
            if (!this.model || !this.model.history.length) {
                this.setStatus("Nothing to undo.", "info");
                return;
            }
            const last = this.model.history.pop();
            for (const eid of last.edgeIds) this.model.edges.delete(eid);
            for (const nid of last.nodeIds) this.model.nodes.delete(nid);
            if (this.selected && !this.model.nodes.has(this.selected.id) && !this.model.edges.has(this.selected.id)) {
                this.selected = null;
                this.inspectorEl.hidden = true;
            }
            this.rebuildScene();
            this.updatePositions();
            this.setStatus("Undid last expansion (-" + last.nodeIds.length + " nodes, -" + last.edgeIds.length + " edges).", "info");
        }

        resetToQueryResults() {
            if (!this.initialSnapshot) return;
            const built = buildModelFromResults(this.initialSnapshot.vars, this.initialSnapshot.rows, this.initialSnapshot.queryText);
            this.model = built.model;
            this.selected = null;
            this.inspectorEl.hidden = true;
            const vis = this.visibleGraph();
            applyInitialCircle(vis.nodes, 0, 0);
            this.rebuildScene();
            this.runLayout(true);
            this.setStatus("Reset graph to initial query results.", "info");
        }

        openQueryInNewTab(binding) {
            const q = buildExploreTabQuery(binding);
            if (q && window.ryaYasgui) {
                window.ryaYasgui.addTab(true, {
                    name: "Explore: " + shortTermLabel(binding, this.model.prefixes, 18),
                    yasqe: { value: q },
                });
            }
        }

        copyText(text, okMsg) {
            if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
                navigator.clipboard.writeText(text).then(() => this.setStatus(okMsg, "ok")).catch(() => {});
            }
        }

        // ---- Status & Export ----

        setStatus(msg, level) {
            if (!this.statusEl) return;
            this.statusEl.textContent = msg;
            this.statusEl.className = "tripatha-graph-status tripatha-graph-status-" + (level || "info");
        }

        updateStats(vis) {
            if (!this.statsEl) return;
            let triples = 0;
            let reifiers = 0;
            let dirLits = 0;
            for (const n of vis.nodes) {
                if (n.kind === "triple") triples++;
                if (n.isReifier) reifiers++;
                if (n.kind === "literal" && directionOf(n.binding)) dirLits++;
            }
            const parts = [
                vis.nodes.length + " node" + (vis.nodes.length === 1 ? "" : "s"),
                vis.edges.length + " edge" + (vis.edges.length === 1 ? "" : "s"),
            ];
            if (triples) parts.push(triples + " triple term" + (triples === 1 ? "" : "s"));
            if (reifiers) parts.push(reifiers + " reifier" + (reifiers === 1 ? "" : "s"));
            if (dirLits) parts.push(dirLits + " dir literal" + (dirLits === 1 ? "" : "s"));
            this.statsEl.textContent = parts.join(" · ");
        }

        buildStandaloneSvgString() {
            if (!this.svg || !this.nodeDom.size) return "";
            let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
            for (const entry of this.nodeDom.values()) {
                minX = Math.min(minX, entry.node.x - entry.dim.w / 2);
                maxX = Math.max(maxX, entry.node.x + entry.dim.w / 2);
                minY = Math.min(minY, entry.node.y - entry.dim.h / 2);
                maxY = Math.max(maxY, entry.node.y + entry.dim.h / 2);
            }
            const pad = 40;
            const w = Math.max(300, Math.ceil(maxX - minX + pad * 2));
            const h = Math.max(200, Math.ceil(maxY - minY + pad * 2));
            const clone = this.svg.cloneNode(true);
            clone.setAttribute("xmlns", SVG_NS);
            clone.setAttribute("width", String(w));
            clone.setAttribute("height", String(h));
            clone.setAttribute("viewBox", (minX - pad).toFixed(1) + " " + (minY - pad).toFixed(1) + " " + w + " " + h);
            const vp = clone.querySelector(".tripatha-graph-viewport");
            if (vp) vp.removeAttribute("transform");
            const bg = svgEl("rect", { x: minX - pad, y: minY - pad, width: w, height: h, fill: "#ffffff" });
            clone.insertBefore(bg, clone.firstChild);
            const style = svgEl("style");
            style.textContent = "text{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}"
                + ".tripatha-node-title{font-size:12px;font-weight:600}"
                + ".tripatha-node-sub{font-size:10px}"
                + ".tripatha-edge-path{fill:none;stroke-width:1.6}"
                + ".tripatha-edge-asserted .tripatha-edge-path{stroke:#0e7490}"
                + ".tripatha-edge-reifies .tripatha-edge-path{stroke:#7c3aed;stroke-width:2;stroke-dasharray:6 3}"
                + ".tripatha-edge-annotation .tripatha-edge-path{stroke:#9333ea}"
                + ".tripatha-edge-constituent .tripatha-edge-path{stroke:#6366f1;stroke-dasharray:3 3;opacity:.65}"
                + ".tripatha-edge-projected .tripatha-edge-path{stroke:#94a3b8;stroke-dasharray:4 4}"
                + ".tripatha-edge-label-bg{fill:#ffffff;opacity:.92}"
                + ".tripatha-edge-label{font-size:10.5px;fill:#334155}"
                + ".tripatha-edge-hit,.tripatha-node-pin-dot{display:none}";
            clone.insertBefore(style, clone.firstChild);
            return new XMLSerializer().serializeToString(clone);
        }

        triggerDownload(blob, filename) {
            const url = URL.createObjectURL(blob);
            const a = document.createElement("a");
            a.href = url;
            a.download = filename;
            document.body.appendChild(a);
            a.click();
            a.remove();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
        }

        exportSvg() {
            const svgStr = this.buildStandaloneSvgString();
            if (!svgStr) return;
            this.triggerDownload(new Blob([svgStr], { type: "image/svg+xml;charset=utf-8" }), "tripatha-graph.svg");
            this.setStatus("Downloaded tripatha-graph.svg", "ok");
        }

        exportPng() {
            const svgStr = this.buildStandaloneSvgString();
            if (!svgStr) return;
            const img = new Image();
            const url = URL.createObjectURL(new Blob([svgStr], { type: "image/svg+xml;charset=utf-8" }));
            img.onload = () => {
                const scale = 2;
                const canvas = document.createElement("canvas");
                canvas.width = img.width * scale;
                canvas.height = img.height * scale;
                const ctx = canvas.getContext("2d");
                ctx.scale(scale, scale);
                ctx.drawImage(img, 0, 0);
                URL.revokeObjectURL(url);
                canvas.toBlob((blob) => {
                    if (blob) {
                        this.triggerDownload(blob, "tripatha-graph.png");
                        this.setStatus("Downloaded tripatha-graph.png", "ok");
                    }
                }, "image/png");
            };
            img.onerror = () => URL.revokeObjectURL(url);
            img.src = url;
        }

        getIcon() {
            const icon = document.createElement("div");
            icon.className = "tripatha-graph-icon";
            icon.innerHTML = '<svg viewBox="0 0 24 24" width="16" height="16" aria-hidden="true">'
                + '<circle cx="5" cy="12" r="2.7" fill="currentColor"/>'
                + '<circle cx="18" cy="5.5" r="2.7" fill="currentColor"/>'
                + '<circle cx="18" cy="18.5" r="2.7" fill="currentColor"/>'
                + '<path d="M7.4 10.8L15.6 6.7M7.4 13.2L15.6 17.3M18 8.2V15.8" stroke="currentColor" stroke-width="1.8" fill="none" stroke-linecap="round"/>'
                + '</svg>';
            return icon;
        }

        download() {
            if (!this.model) return undefined;
            return {
                contentType: "application/n-triples",
                getData: () => this.model.toNTriples12(),
                filename: "tripatha-graph.nt",
                title: "Download explored graph as N-Triples 1.2",
            };
        }

        destroy() {
            this.stopSim();
            for (const fn of this.cleanupFns) {
                try { fn(); } catch (e) { /* ignored */ }
            }
            this.cleanupFns = [];
            this.nodeDom.clear();
            this.edgeDom.clear();
            this.nodeDims.clear();
            this.svg = null;
            this.rootEl = null;
        }
    }

    window.RyaGraph = {
        RdfGraphModel: RdfGraphModel,
        buildModelFromResults: buildModelFromResults,
        extractQueryPatterns: extractQueryPatterns,
        parseQueryPrefixes: parseQueryPrefixes,
        shortenIri: shortenIri,
        termKey: termKey,
        termToSparql: termToSparql,
        buildExpandOutgoingQuery: buildExpandOutgoingQuery,
        buildExpandIncomingQuery: buildExpandIncomingQuery,
        buildExpandPredicateSummaryQuery: buildExpandPredicateSummaryQuery,
        buildExpandByPredicateQuery: buildExpandByPredicateQuery,
        buildExpandAnnotationsForNodeQuery: buildExpandAnnotationsForNodeQuery,
        buildExpandAnnotationsForEdgeQuery: buildExpandAnnotationsForEdgeQuery,
        buildAskAssertedQuery: buildAskAssertedQuery,
        buildExploreTabQuery: buildExploreTabQuery,
    };

    if (window.Yasgui && window.Yasgui.Yasr) {
        window.Yasgui.Yasr.registerPlugin("Graph", RyaGraphPlugin);
    }
})();
