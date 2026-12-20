# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""
GraphRAG Provenance & Confidence Filtering with RDF 1.2 / SPARQL 1.2 in Tripatha.

Demonstrates how an LLM extraction pipeline stores facts with first-class RDF 1.2
reifier annotations ({| ... |}) — attaching source document, chunk ID, extraction model,
confidence score, and cell-level visibility — and retrieves high-confidence, auditable
context for RAG grounding in one SPARQL 1.2 query.

Usage:
  export TRIPATHA_URL=http://localhost:8080
  python3 graphrag_provenance.py
"""

from __future__ import annotations

import os
from tripatha_quickstart import TripathaClient


def main() -> None:
    client = TripathaClient(
        os.environ.get("TRIPATHA_URL", "http://localhost:8080"),
        os.environ.get("TRIPATHA_TOKEN"),
    )

    # 1. Store LLM-extracted claims as RDF 1.2 annotated triples (no reification boilerplate!)
    client.update("""
        PREFIX kg:   <http://example.org/graphrag/>
        PREFIX prov: <http://www.w3.org/ns/prov#>
        PREFIX xsd:  <http://www.w3.org/2001/XMLSchema#>

        INSERT DATA {
          kg:Tripatha kg:supportsBackend kg:ApacheHBase {|
            prov:wasDerivedFrom kg:doc_arch_v11 ;
            kg:chunkId "chunk-042" ;
            kg:extractor "gemini-2.5-pro" ;
            kg:confidence "0.97"^^xsd:decimal
          |} .

          kg:Tripatha kg:supportsBackend kg:ApacheAccumulo {|
            prov:wasDerivedFrom kg:doc_arch_v11 ;
            kg:chunkId "chunk-019" ;
            kg:extractor "gemini-2.5-pro" ;
            kg:confidence "0.99"^^xsd:decimal
          |} .

          kg:Tripatha kg:supportsBackend kg:UnverifiedClaim {|
            prov:wasDerivedFrom kg:blog_rumor ;
            kg:chunkId "chunk-003" ;
            kg:extractor "draft-extractor" ;
            kg:confidence "0.41"^^xsd:decimal
          |} .
        }
    """)

    # 2. GraphRAG retrieval: only surface facts with confidence >= 0.90 along with full citation provenance
    rows = client.query("""
        PREFIX kg:   <http://example.org/graphrag/>
        PREFIX prov: <http://www.w3.org/ns/prov#>

        SELECT ?entity ?backend ?source ?chunk ?confidence WHERE {
          ?entity kg:supportsBackend ?backend {|
            prov:wasDerivedFrom ?source ;
            kg:chunkId ?chunk ;
            kg:confidence ?confidence
          |} .
          FILTER(?confidence >= 0.90)
        }
        ORDER BY DESC(?confidence)
    """)

    print("High-confidence GraphRAG context with RDF 1.2 citations:")
    for r in rows:
        print(
            f"  - {r['entity']['value'].rsplit('/', 1)[-1]} supports "
            f"{r['backend']['value'].rsplit('/', 1)[-1]} "
            f"(confidence={r['confidence']['value']}, source={r['source']['value'].rsplit('/', 1)[-1]}#{r['chunk']['value']})"
        )


if __name__ == "__main__":
    main()
