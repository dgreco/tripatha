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
Tripatha Python Quickstart (zero external dependencies — uses Python 3 stdlib only).

Demonstrates:
  - SPARQL 1.1/1.2 UPDATE and SELECT over HTTP
  - Streaming bulk Turtle ingest (POST /sparql/data)
  - Multi-tenant API key or OIDC/JWT Bearer authentication
  - Cell-level visibility labels (?visibility= / ?auths=)

Usage:
  export TRIPATHA_URL=http://localhost:8080
  export TRIPATHA_TOKEN=optional-api-key-or-jwt
  python3 tripatha_quickstart.py
"""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from typing import Any


class TripathaClient:
    """Minimal zero-dependency Python client for Tripatha's SPARQL 1.1/1.2 HTTP API."""

    def __init__(self, base_url: str, token: str | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = dict(extra or {})
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def query(self, sparql: str, *, auths: str | None = None, timeout: int | None = None) -> list[dict[str, Any]]:
        params: dict[str, str] = {"query": sparql}
        if auths:
            params["auths"] = auths
        if timeout is not None:
            params["timeout"] = str(timeout)
        url = f"{self.base_url}/sparql?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(
            url,
            headers=self._headers({"Accept": "application/sparql-results+json"}),
            method="GET",
        )
        with urllib.request.urlopen(req) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return payload.get("results", {}).get("bindings", [])

    def update(self, sparql_update: str, *, visibility: str | None = None) -> None:
        url = f"{self.base_url}/sparql"
        if visibility:
            url += f"?{urllib.parse.urlencode({'visibility': visibility})}"
        req = urllib.request.Request(
            url,
            data=sparql_update.encode("utf-8"),
            headers=self._headers({"Content-Type": "application/sparql-update"}),
            method="POST",
        )
        with urllib.request.urlopen(req):
            pass

    def ingest(self, rdf_payload: str, *, content_type: str = "text/turtle",
               graph: str | None = None, visibility: str | None = None) -> dict[str, Any]:
        params: dict[str, str] = {}
        if graph:
            params["graph"] = graph
        if visibility:
            params["visibility"] = visibility
        url = f"{self.base_url}/sparql/data"
        if params:
            url += f"?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(
            url,
            data=rdf_payload.encode("utf-8"),
            headers=self._headers({"Content-Type": content_type, "Accept": "application/json"}),
            method="POST",
        )
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    client = TripathaClient(
        os.environ.get("TRIPATHA_URL", "http://localhost:8080"),
        os.environ.get("TRIPATHA_TOKEN"),
    )

    # 1. Bulk ingest Turtle triples
    ttl = """
    @prefix ex: <http://example.org/quickstart/> .
    ex:tripatha a ex:Database ;
        ex:name "Tripatha" ;
        ex:language "Java 25" ;
        ex:supports "SPARQL 1.2" .
    """
    ingested = client.ingest(ttl)
    print("Ingested:", ingested)

    # 2. Query with SPARQL 1.1/1.2
    rows = client.query("""
        PREFIX ex: <http://example.org/quickstart/>
        SELECT ?name ?lang ?spec WHERE {
            ?db a ex:Database ;
                ex:name ?name ;
                ex:language ?lang ;
                ex:supports ?spec .
        }
    """)
    for row in rows:
        print(f"DB={row['name']['value']} | Runtime={row['lang']['value']} | Spec={row['spec']['value']}")


if __name__ == "__main__":
    main()
