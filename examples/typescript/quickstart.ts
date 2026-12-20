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

/**
 * Tripatha TypeScript Quickstart (Node 22+ native fetch, zero runtime dependencies).
 *
 * Demonstrates SPARQL 1.1/1.2 query, update, RDF 1.2 annotations, Bearer JWT/API-key auth,
 * cell-level visibility narrowing, and inspecting the X-Tripatha-Cache response header.
 */

export interface SparqlTerm {
  type: "uri" | "literal" | "bnode" | "triple";
  value: string;
  datatype?: string;
  "xml:lang"?: string;
  "its:dir"?: "ltr" | "rtl";
}

export type SparqlBinding = Record<string, SparqlTerm>;

export interface SparqlQueryResponse {
  bindings: SparqlBinding[];
  cacheStatus: string | null;
}

export class TripathaClient {
  constructor(
    private readonly baseUrl: string,
    private readonly bearerToken?: string,
  ) {}

  private headers(extra: Record<string, string> = {}): Record<string, string> {
    const h: Record<string, string> = { ...extra };
    if (this.bearerToken) {
      h["Authorization"] = `Bearer ${this.bearerToken}`;
    }
    return h;
  }

  async update(sparqlUpdate: string, visibility?: string): Promise<void> {
    const url = new URL("/sparql", this.baseUrl);
    if (visibility) url.searchParams.set("visibility", visibility);
    const resp = await fetch(url, {
      method: "POST",
      headers: this.headers({ "Content-Type": "application/sparql-update" }),
      body: sparqlUpdate,
    });
    if (!resp.ok) {
      throw new Error(`SPARQL UPDATE failed (${resp.status}): ${await resp.text()}`);
    }
  }

  async query(sparql: string, opts?: { auths?: string; timeoutSec?: number }): Promise<SparqlQueryResponse> {
    const url = new URL("/sparql", this.baseUrl);
    url.searchParams.set("query", sparql);
    if (opts?.auths) url.searchParams.set("auths", opts.auths);
    if (opts?.timeoutSec) url.searchParams.set("timeout", String(opts.timeoutSec));
    const resp = await fetch(url, {
      method: "GET",
      headers: this.headers({ Accept: "application/sparql-results+json" }),
    });
    if (!resp.ok) {
      throw new Error(`SPARQL SELECT failed (${resp.status}): ${await resp.text()}`);
    }
    const json = (await resp.json()) as { results?: { bindings?: SparqlBinding[] } };
    return {
      bindings: json.results?.bindings ?? [],
      cacheStatus: resp.headers.get("X-Tripatha-Cache"),
    };
  }
}

async function main(): Promise<void> {
  const client = new TripathaClient(
    process.env.TRIPATHA_URL ?? "http://localhost:8080",
    process.env.TRIPATHA_TOKEN,
  );

  await client.update(`
    PREFIX ex: <http://example.org/ts/>
    INSERT DATA {
      ex:app ex:uses ex:tripatha {| ex:env "production" ; ex:rating 5 |} .
      ex:app ex:greeting "مرحبا"@ar--rtl .
    }
  `);

  const res = await client.query(`
    PREFIX ex: <http://example.org/ts/>
    SELECT ?db ?env ?greeting WHERE {
      ex:app ex:uses ?db {| ex:env ?env |} ;
             ex:greeting ?greeting .
    }
  `);

  console.log(`Rows=${res.bindings.length} Cache=${res.cacheStatus ?? "disabled"}`);
  for (const row of res.bindings) {
    console.log(
      `  db=${row.db.value} env=${row.env.value} greeting="${row.greeting.value}" dir=${row.greeting["its:dir"] ?? "none"}`,
    );
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
