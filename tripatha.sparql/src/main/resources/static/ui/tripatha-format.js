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

/* Tokenizer-based SPARQL 1.1 / 1.2 pretty-printer for the Tripatha Web UI. */
(function (root) {
    "use strict";

    const KEYWORDS = new Set([
        "BASE", "PREFIX", "SELECT", "DISTINCT", "REDUCED", "CONSTRUCT", "DESCRIBE", "ASK",
        "FROM", "NAMED", "WHERE", "ORDER", "BY", "ASC", "DESC", "LIMIT", "OFFSET",
        "VALUES", "OPTIONAL", "GRAPH", "UNION", "MINUS", "SERVICE", "SILENT", "FILTER",
        "BIND", "AS", "GROUP", "HAVING", "EXISTS", "NOT", "IN", "UNDEF",
        "INSERT", "DELETE", "DATA", "WITH", "USING", "DEFAULT", "ALL", "CLEAR", "DROP",
        "CREATE", "LOAD", "INTO", "COPY", "MOVE", "ADD", "TO",
        "COUNT", "SUM", "MIN", "MAX", "AVG", "SAMPLE", "GROUP_CONCAT", "SEPARATOR",
        "STR", "LANG", "LANGMATCHES", "LANGDIR", "DATATYPE", "BOUND", "IRI", "URI", "BNODE",
        "RAND", "ABS", "CEIL", "FLOOR", "ROUND", "CONCAT", "STRLEN", "UCASE", "LCASE",
        "ENCODE_FOR_URI", "CONTAINS", "STRSTARTS", "STRENDS", "STRBEFORE", "STRAFTER",
        "YEAR", "MONTH", "DAY", "HOURS", "MINUTES", "SECONDS", "TIMEZONE", "TZ", "NOW",
        "UUID", "STRUUID", "MD5", "SHA1", "SHA256", "SHA384", "SHA512", "COALESCE", "IF",
        "STRLANG", "STRLANGDIR", "STRDT", "SAMETERM", "ISIRI", "ISURI", "ISBLANK",
        "ISLITERAL", "ISNUMERIC", "REGEX", "SUBSTR", "REPLACE", "TRIPLE", "SUBJECT",
        "PREDICATE", "OBJECT", "ISTRIPLE", "TRUE", "FALSE"
    ]);

    const CLAUSE_BREAK = new Set([
        "SELECT", "CONSTRUCT", "DESCRIBE", "ASK", "FROM", "WHERE",
        "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "VALUES",
        "INSERT", "DELETE", "WITH", "USING", "CLEAR", "DROP", "CREATE", "LOAD", "COPY", "MOVE", "ADD"
    ]);

    const BLOCK_CLAUSE = new Set([
        "OPTIONAL", "UNION", "MINUS", "GRAPH", "SERVICE", "FILTER", "BIND", "VALUES"
    ]);

    const NO_SPACE_BEFORE = new Set([")", "]", ",", ";", ".", ">>", ")>>", "^^"]);
    const NO_SPACE_AFTER = new Set(["(", "[", "<<", "<<(", "^^", "!"]);

    function tokenize(src) {
        const tokens = [];
        const len = src.length;
        let i = 0;
        while (i < len) {
            const wsStart = i;
            while (i < len && (src[i] === " " || src[i] === "\t" || src[i] === "\r" || src[i] === "\n")) {
                i++;
            }
            if (i >= len) break;
            const spaceBefore = i > wsStart;
            const c = src[i];
            // Comment
            if (c === "#") {
                const start = i;
                while (i < len && src[i] !== "\n") i++;
                tokens.push({ type: "comment", value: src.slice(start, i).trimEnd() });
                continue;
            }
            // Triple term delimiters <<( )>> << >>
            if (src.startsWith("<<(", i)) {
                tokens.push({ type: "punct", value: "<<(" });
                i += 3;
                continue;
            }
            if (src.startsWith(")>>", i)) {
                tokens.push({ type: "punct", value: ")>>" });
                i += 3;
                continue;
            }
            if (src.startsWith("<<", i)) {
                tokens.push({ type: "punct", value: "<<" });
                i += 2;
                continue;
            }
            if (src.startsWith(">>", i)) {
                tokens.push({ type: "punct", value: ">>" });
                i += 2;
                continue;
            }
            // IRI <...> (distinguish from < or <= comparison operators)
            if (c === "<") {
                let j = i + 1;
                let isIri = false;
                while (j < len) {
                    const ch = src[j];
                    if (ch === ">") {
                        isIri = j > i + 1;
                        j++;
                        break;
                    }
                    if (ch <= " " || ch === "<" || ch === '"' || ch === "{" || ch === "}" || ch === "|" || ch === "^" || ch === "`") {
                        break;
                    }
                    j++;
                }
                if (isIri) {
                    tokens.push({ type: "iri", value: src.slice(i, j) });
                    i = j;
                    continue;
                }
                if (src[i + 1] === "=") {
                    tokens.push({ type: "op", value: "<=" });
                    i += 2;
                    continue;
                }
                tokens.push({ type: "op", value: "<" });
                i++;
                continue;
            }
            // Quoted string literal (long or short) + optional @lang(--dir)
            if (c === '"' || c === "'") {
                const start = i;
                const triple = src.startsWith(c + c + c, i);
                const delim = triple ? c + c + c : c;
                i += delim.length;
                while (i < len) {
                    if (src[i] === "\\") {
                        i += 2;
                        continue;
                    }
                    if (src.startsWith(delim, i)) {
                        i += delim.length;
                        break;
                    }
                    i++;
                }
                if (i < len && src[i] === "@") {
                    i++;
                    while (i < len && /[A-Za-z0-9-]/.test(src[i])) i++;
                }
                tokens.push({ type: "string", value: src.slice(start, i) });
                continue;
            }
            // Two-char operators
            const two = src.slice(i, i + 2);
            if (two === "^^" || two === ">=" || two === "!=" || two === "&&" || two === "||") {
                tokens.push({ type: two === "^^" ? "punct" : "op", value: two });
                i += 2;
                continue;
            }
            // Single-char punctuation
            if ("{}()[];,.".includes(c)) {
                // Keep decimal numbers like .5 or 1.5 intact if digit follows '.'
                if (c === "." && i + 1 < len && /[0-9]/.test(src[i + 1])) {
                    const start = i++;
                    while (i < len && /[0-9eE+\-.]/.test(src[i])) i++;
                    tokens.push({ type: "atom", value: src.slice(start, i) });
                    continue;
                }
                tokens.push({ type: "punct", value: c });
                i++;
                continue;
            }
            if ("=<>!+-*/".includes(c)) {
                tokens.push({ type: "op", value: c, spaceBefore: spaceBefore });
                i++;
                continue;
            }
            // Variables ?var / $var
            if (c === "?" || c === "$") {
                const start = i++;
                while (i < len && /[\w]/.test(src[i])) i++;
                tokens.push({ type: "var", value: src.slice(start, i) });
                continue;
            }
            // Words, prefixed names, numbers, blank nodes (_:b0)
            const start = i;
            while (i < len) {
                const ch = src[i];
                if (ch <= " " || "{}()[];,#\"'<>!+-*/=".includes(ch)) break;
                if (ch === "^" && src[i + 1] === "^") break;
                // Stop before a trailing dot that terminates a triple pattern
                if (ch === "." && (i + 1 >= len || /[\s{}()\[\];,#]/.test(src[i + 1]))) break;
                i++;
            }
            const raw = src.slice(start, i);
            const upper = raw.toUpperCase();
            if (raw.indexOf(":") === -1 && KEYWORDS.has(upper)) {
                tokens.push({ type: "kw", value: upper });
            } else {
                tokens.push({ type: "atom", value: raw });
            }
        }
        return tokens;
    }

    function formatSparql(source) {
        if (!source || !source.trim()) {
            return source || "";
        }
        const tokens = tokenize(source);
        if (tokens.length === 0) {
            return source;
        }
        const out = [];
        let indent = 0;
        let parenDepth = 0;
        let semiIndent = false;
        let inPrologue = false;
        let lineStart = true;

        function nl() {
            while (out.length > 0 && out[out.length - 1] === " ") out.pop();
            if (out.length > 0 && out[out.length - 1] !== "\n") {
                out.push("\n");
            }
            lineStart = true;
        }

        function writeIndent(extra) {
            const spaces = Math.max(0, indent + (extra || 0)) * 2;
            if (spaces > 0) out.push(" ".repeat(spaces));
            lineStart = false;
        }

        function emit(text, prevTok, tok) {
            if (lineStart) {
                writeIndent(semiIndent ? 1 : 0);
            } else if (prevTok) {
                const isPathQuantifier = tok.type === "op" && (tok.value === "+" || tok.value === "*")
                    && !tok.spaceBefore && (prevTok.type === "atom" || prevTok.type === "iri" || prevTok.value === ")");
                const noBefore = isPathQuantifier || NO_SPACE_BEFORE.has(tok.value)
                    || (tok.value === "(" && prevTok.type === "kw" && !CLAUSE_BREAK.has(prevTok.value)
                        && !BLOCK_CLAUSE.has(prevTok.value) && prevTok.value !== "AS" && prevTok.value !== "IN"
                        && prevTok.value !== "NOT" && prevTok.value !== "EXISTS");
                const noAfter = NO_SPACE_AFTER.has(prevTok.value)
                    || (prevTok.type === "op" && prevTok.value === "/" )
                    || (tok.type === "op" && tok.value === "/" );
                if (!noBefore && !noAfter && out[out.length - 1] !== " " && out[out.length - 1] !== "\n") {
                    out.push(" ");
                }
            }
            out.push(text);
            lineStart = false;
        }

        let prev = null;
        for (let idx = 0; idx < tokens.length; idx++) {
            const tok = tokens[idx];
            const next = idx + 1 < tokens.length ? tokens[idx + 1] : null;

            if (tok.type === "comment") {
                if (!lineStart) out.push(" ");
                else writeIndent(semiIndent ? 1 : 0);
                out.push(tok.value);
                nl();
                prev = null;
                continue;
            }

            // Prologue: PREFIX / BASE on own lines, blank line after prologue
            if (tok.type === "kw" && (tok.value === "PREFIX" || tok.value === "BASE")) {
                if (out.length > 0) nl();
                inPrologue = true;
                semiIndent = false;
                emit(tok.value, null, tok);
                prev = tok;
                continue;
            }
            if (inPrologue && indent === 0 && parenDepth === 0 && tok.type === "kw" && CLAUSE_BREAK.has(tok.value)) {
                nl();
                out.push("\n");
                inPrologue = false;
            }

            if (tok.value === "{") {
                semiIndent = false;
                if (lineStart) {
                    writeIndent(0);
                } else if (out[out.length - 1] !== " ") {
                    out.push(" ");
                }
                out.push("{");
                indent++;
                nl();
                prev = null;
                continue;
            }

            if (tok.value === "}") {
                semiIndent = false;
                indent = Math.max(0, indent - 1);
                nl();
                writeIndent(0);
                out.push("}");
                if (next && next.type === "kw" && next.value === "UNION") {
                    prev = tok;
                } else if (next && (next.value === "." || next.value === ")" || next.value === ";")) {
                    prev = tok;
                } else {
                    nl();
                    prev = null;
                }
                continue;
            }

            if (tok.value === "(") {
                emit("(", prev, tok);
                parenDepth++;
                prev = tok;
                continue;
            }
            if (tok.value === ")") {
                parenDepth = Math.max(0, parenDepth - 1);
                emit(")", prev, tok);
                prev = tok;
                continue;
            }

            // Statement terminators inside graph patterns
            if (tok.value === "." && parenDepth === 0) {
                semiIndent = false;
                if (!lineStart && out[out.length - 1] !== " ") out.push(" ");
                out.push(".");
                nl();
                prev = null;
                continue;
            }
            if (tok.value === ";" && parenDepth === 0) {
                if (!lineStart && out[out.length - 1] !== " ") out.push(" ");
                out.push(";");
                nl();
                semiIndent = !(next && (next.value === "}" || next.value === "."));
                prev = null;
                continue;
            }

            // Top-level clause breaks (GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET, etc.)
            if (parenDepth === 0 && tok.type === "kw") {
                if (CLAUSE_BREAK.has(tok.value) && !(tok.value === "WHERE" && prev && prev.type === "kw" && (prev.value === "SELECT" || prev.value === "ASK" || prev.value === "CONSTRUCT" || prev.value === "DESCRIBE"))) {
                    if (tok.value !== "WHERE" && out.length > 0 && !lineStart) {
                        semiIndent = false;
                        nl();
                        prev = null;
                    }
                } else if (BLOCK_CLAUSE.has(tok.value) && tok.value !== "UNION" && !lineStart) {
                    semiIndent = false;
                    nl();
                    prev = null;
                }
            }

            emit(tok.value, prev, tok);
            prev = tok;
        }

        return out.join("").replace(/[ \t]+\n/g, "\n").replace(/\n{3,}/g, "\n\n").trimEnd() + "\n";
    }

    root.TripathaFormat = { formatSparql: formatSparql };
})(typeof window !== "undefined" ? window : globalThis);
