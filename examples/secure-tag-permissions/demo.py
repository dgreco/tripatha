#!/usr/bin/env python3
"""
End-to-end hardened tag-based (ABAC) security demonstration for Tripatha.

What this script does (zero third-party Python dependencies — uses Python 3 stdlib + openssl):
  1. Generates an ephemeral RSA-2048 signing keypair and writes an RFC 7517 JWKS file.
  2. Launches Tripatha with `tripatha-secure.yaml` pointed at a chmod-0700 RocksDB dir
     and `file://<tmp>/jwks.json`.
  3. Mints real RS256-signed JWTs for 5 distinct personas (ingester-admin, acme-writer,
     acme-exec, auditor, globex-analyst) plus attack tokens (expired, tampered, wrong aud/iss).
  4. Runs 19 security assertions proving:
     - Boolean cell-level visibility (`A`, `A&B`, `(A|B)&C`) on reads & full-text search
     - Mandatory write auto-tagging (`tripatha_visibility`) & anti-forgery (`?visibility=` -> 403)
     - Self-narrowing (`?auths=PUBLIC` -> 200) vs privilege escalation (`?auths=PUBLIC,GLOBEX` -> 403)
     - Server-side tag ceiling clamping (unlisted JWT tags silently stripped)
     - RBAC read-only enforcement (viewer write -> 403) & `/admin/**` protection (non-admin -> 403)
     - Cryptographic rejection of missing, tampered, expired, wrong-aud, wrong-iss tokens (-> 401)
     - Zero cross-tenant bleed in the SPARQL query result cache (`X-Tripatha-Cache`)

Usage:
  python3 examples/secure-tag-permissions/demo.py
  TRIPATHA_BIN=/path/to/tripatha python3 examples/secure-tag-permissions/demo.py
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ISSUER = "https://idp.demo.tripatha.local"
AUDIENCE = "tripatha-sparql"
KID = "demo-rsa-2026-01"


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def generate_rsa_jwks(work_dir: Path) -> tuple[Path, Path]:
    """Generate an ephemeral RSA-2048 private key and RFC 7517 JWKS JSON using openssl."""
    priv_pem = work_dir / "idp-private.pem"
    jwks_path = work_dir / "jwks.json"

    subprocess.run(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", str(priv_pem)],
        check=True,
        capture_output=True,
    )
    os.chmod(priv_pem, 0o600)

    # Extract modulus (hex) and public exponent via openssl rsa -text
    mod_out = subprocess.run(
        ["openssl", "rsa", "-in", str(priv_pem), "-noout", "-modulus"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert mod_out.startswith("Modulus="), f"Unexpected openssl modulus output: {mod_out}"
    n_bytes = bytes.fromhex(mod_out.split("=", 1)[1])
    e_bytes = (65537).to_bytes(3, "big")

    jwks = {
        "keys": [
            {
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": KID,
                "n": b64url(n_bytes),
                "e": b64url(e_bytes),
            }
        ]
    }
    jwks_path.write_text(json.dumps(jwks, indent=2), encoding="utf-8")
    return priv_pem, jwks_path


def sign_jwt(priv_pem: Path, payload: dict) -> str:
    """Sign a compact RS256 JWS using openssl dgst."""
    header = {"alg": "RS256", "typ": "JWT", "kid": KID}
    signing_input = f"{b64url(json.dumps(header, separators=(',', ':')).encode())}." \
                    f"{b64url(json.dumps(payload, separators=(',', ':')).encode())}"
    sig = subprocess.run(
        ["openssl", "dgst", "-sha256", "-sign", str(priv_pem)],
        input=signing_input.encode("ascii"),
        check=True,
        capture_output=True,
    ).stdout
    return f"{signing_input}.{b64url(sig)}"


def mint_persona_token(
    priv_pem: Path,
    sub: str,
    auths: list[str],
    roles: list[str],
    default_visibility: str = "",
    *,
    iss: str = ISSUER,
    aud: str = AUDIENCE,
    ttl_seconds: int = 300,
) -> str:
    now = int(time.time())
    claims: dict = {
        "iss": iss,
        "aud": aud,
        "sub": sub,
        "iat": now,
        "nbf": now - 5,
        "exp": now + ttl_seconds,
        "tripatha_auths": auths,
        "roles": roles,
    }
    if default_visibility:
        claims["tripatha_visibility"] = default_visibility
    return sign_jwt(priv_pem, claims)


def http_call(
    method: str,
    url: str,
    *,
    token: str | None = None,
    body: bytes | None = None,
    content_type: str | None = None,
    accept: str | None = None,
) -> tuple[int, dict[str, str], str]:
    headers: dict[str, str] = {}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if content_type is not None:
        headers["Content-Type"] = content_type
    if accept is not None:
        headers["Accept"] = accept
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read().decode("utf-8", "replace")


def sparql_select_ids(base_url: str, token: str, query: str, extra_params: dict[str, str] | None = None) -> tuple[int, dict[str, str], set[str]]:
    params = {"query": query}
    if extra_params:
        params.update(extra_params)
    url = f"{base_url}/sparql?{urllib.parse.urlencode(params)}"
    status, headers, body = http_call("GET", url, token=token, accept="application/sparql-results+json")
    if status != 200:
        return status, headers, set()
    data = json.loads(body)
    out = set()
    for row in data.get("results", {}).get("bindings", []):
        val = row.get("doc", {}).get("value")
        if val:
            out.add(val.rsplit("/", 1)[-1])
    return status, headers, out


def locate_tripatha_command(repo_root: Path) -> list[str]:
    env_bin = os.environ.get("TRIPATHA_BIN")
    if env_bin:
        return [env_bin, "-Xms128m", "-Xmx256m"]
    native_bin = repo_root / "tripatha.standalone" / "target" / "tripatha"
    if native_bin.is_file() and os.access(native_bin, os.X_OK):
        return [str(native_bin), "-Xms128m", "-Xmx256m"]
    jars = sorted((repo_root / "tripatha.standalone" / "target").glob("tripatha-*.jar"))
    jars = [j for j in jars if not j.name.endswith("-sources.jar")]
    if jars:
        return ["java", "--enable-native-access=ALL-UNNAMED", "-Xms128m", "-Xmx256m", "-jar", str(jars[-1])]
    raise FileNotFoundError(
        "Could not find Tripatha executable. Build it first with:\n"
        "  mvn -pl tripatha.standalone -am package -DskipTests -DskipITs\n"
        "or set TRIPATHA_BIN=/path/to/tripatha"
    )


def wait_for_health(base_url: str, proc: subprocess.Popen, log_path: Path, timeout_s: float = 30.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if proc.poll() is not None:
            logs = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
            raise RuntimeError(f"Tripatha exited prematurely (code {proc.returncode}):\n{logs[-2000:]}")
        try:
            status, _, _ = http_call("GET", f"{base_url}/health")
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise TimeoutError(f"Tripatha did not become healthy at {base_url}/health within {timeout_s}s")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run hardened tag-based security demo against Tripatha")
    parser.add_argument("--keep-tmp", action="store_true", help="Keep temporary RocksDB/JWKS/log directory after exit")
    args = parser.parse_args()

    script_dir = Path(__file__).resolve().parent
    repo_root = script_dir.parent.parent
    config_yaml = script_dir / "tripatha-secure.yaml"

    if not shutil.which("openssl"):
        print("ERROR: openssl CLI is required to generate the ephemeral RS256 keypair.", file=sys.stderr)
        return 2

    work_dir = Path(tempfile.mkdtemp(prefix="tripatha-secure-tags-"))
    db_dir = work_dir / "rocksdb"
    db_dir.mkdir(mode=0o700)
    log_path = work_dir / "tripatha.log"
    proc: subprocess.Popen | None = None

    try:
        priv_pem, jwks_path = generate_rsa_jwks(work_dir)
        port = find_free_port()
        base_url = f"http://127.0.0.1:{port}"
        cmd = locate_tripatha_command(repo_root) + [
            f"--spring.config.additional-location=file:{config_yaml}",
            f"--server.port={port}",
            f"--tripatha.rocksdb.path={db_dir}",
            f"--tripatha.sparql.jwt.issuer={ISSUER}",
            f"--tripatha.sparql.jwt.jwks-uri={jwks_path.as_uri()}",
            f"--tripatha.sparql.jwt.audience={AUDIENCE}",
        ]

        print(f"Starting Tripatha with hardened tag-based JWT security on {base_url} ...")
        with log_path.open("w", encoding="utf-8") as log_file:
            proc = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
            wait_for_health(base_url, proc, log_path)

        # Mint real RS256 JWTs for 5 personas
        tok_admin = mint_persona_token(
            priv_pem,
            sub="svc-ingester",
            auths=["PUBLIC", "ACME", "GLOBEX", "CONFIDENTIAL", "PII", "AUDIT"],
            roles=["tripatha-admin"],
        )
        tok_acme_writer = mint_persona_token(
            priv_pem,
            sub="alice.writer@acme.example",
            auths=["PUBLIC", "ACME"],
            roles=["writer"],
            default_visibility="ACME",
        )
        tok_acme_exec = mint_persona_token(
            priv_pem,
            sub="bob.exec@acme.example",
            auths=["PUBLIC", "ACME", "CONFIDENTIAL"],
            roles=["viewer"],
        )
        tok_auditor = mint_persona_token(
            priv_pem,
            sub="carol.audit@regulator.example",
            auths=["PUBLIC", "ACME", "AUDIT"],
            roles=["viewer"],
        )
        tok_globex_analyst = mint_persona_token(
            priv_pem,
            sub="dave.analyst@globex.example",
            # Includes FORGED_UNLISTED_TAG to verify server-side ceiling clamping
            auths=["PUBLIC", "GLOBEX", "PII", "FORGED_UNLISTED_TAG"],
            roles=["viewer"],
        )

        # Attack tokens
        tok_expired = mint_persona_token(
            priv_pem, sub="expired-user", auths=["PUBLIC"], roles=["viewer"], ttl_seconds=-120
        )
        tok_wrong_aud = mint_persona_token(
            priv_pem, sub="wrong-aud", auths=["PUBLIC"], roles=["viewer"], aud="other-service"
        )
        tok_wrong_iss = mint_persona_token(
            priv_pem, sub="wrong-iss", auths=["PUBLIC"], roles=["viewer"], iss="https://evil.idp"
        )
        # Tamper with payload without re-signing (tries to add GLOBEX to acme-exec)
        h_b64, p_b64, s_b64 = tok_acme_exec.split(".")
        tampered_claims = json.loads(base64.urlsafe_b64decode(p_b64 + "==").decode())
        tampered_claims["tripatha_auths"].append("GLOBEX")
        tok_tampered = f"{h_b64}.{b64url(json.dumps(tampered_claims, separators=(',', ':')).encode())}.{s_b64}"

        passed = 0
        failed = 0

        def check(name: str, condition: bool, detail: str = "") -> None:
            nonlocal passed, failed
            if condition:
                passed += 1
                print(f"  [PASS] {name}" + (f" ({detail})" if detail else ""))
            else:
                failed += 1
                print(f"  [FAIL] {name}" + (f" ({detail})" if detail else ""))

        # --- Phase 1: Admin ingests multi-classification dataset with boolean tag expressions ---
        print("\n1. Ingesting multi-classification RDF with boolean cell-level visibility tags:")
        batches = [
            ("PUBLIC", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:pub-1 a ex:Document ; rdfs:label "Public project roadmap" .
            """),
            ("ACME", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:acme-1 a ex:Document ; rdfs:label "Acme project alpha specs" .
            """),
            ("ACME&CONFIDENTIAL", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:acme-secret a ex:Document ; rdfs:label "Acme confidential M&A project" .
            """),
            ("GLOBEX", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:globex-1 a ex:Document ; rdfs:label "Globex project beta budget" .
            """),
            ("GLOBEX&PII", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:globex-pii a ex:Document ; rdfs:label "Globex customer SSN project" .
            """),
            ("(ACME|GLOBEX)&AUDIT", """
                @prefix ex: <http://example.org/doc/> .
                @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
                ex:audit-1 a ex:Document ; rdfs:label "Cross-tenant audit project trail" .
            """),
        ]
        all_ingest_ok = True
        for vis, ttl in batches:
            url = f"{base_url}/sparql/data?{urllib.parse.urlencode({'visibility': vis})}"
            status, _, body = http_call("POST", url, token=tok_admin, body=ttl.encode("utf-8"), content_type="text/turtle")
            if status != 200:
                all_ingest_ok = False
                print(f"    ingest visibility={vis} failed: HTTP {status} {body}")
        check("Admin bulk-ingests 6 visibility levels (simple, AND, OR+AND)", all_ingest_ok)

        # --- Phase 2: Unprivileged writer auto-tagging & anti-forgery ---
        print("\n2. Testing mandatory write auto-tagging & visibility anti-forgery:")
        insert_acme_doc = (
            "PREFIX ex: <http://example.org/doc/> "
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> "
            'INSERT DATA { ex:acme-2 a ex:Document ; rdfs:label "Acme auto-tagged project note" . }'
        )
        st, _, _ = http_call(
            "POST",
            f"{base_url}/sparql",
            token=tok_acme_writer,
            body=insert_acme_doc.encode("utf-8"),
            content_type="application/sparql-update",
        )
        check("acme-writer INSERT DATA succeeds and auto-stamps tripatha_visibility=ACME", st in (200, 204), f"HTTP {st}")

        st_forge, _, _ = http_call(
            "POST",
            f"{base_url}/sparql?visibility=PUBLIC",
            token=tok_acme_writer,
            body=insert_acme_doc.encode("utf-8"),
            content_type="application/sparql-update",
        )
        check("acme-writer attempting to forge ?visibility=PUBLIC is rejected", st_forge == 403, f"HTTP {st_forge}")

        # --- Phase 3: Persona visibility isolation ---
        print("\n3. Verifying boolean cell-level visibility across all personas:")
        all_docs_q = "PREFIX ex: <http://example.org/doc/> SELECT ?doc WHERE { ?doc a ex:Document }"

        st, _, docs = sparql_select_ids(base_url, tok_acme_exec, all_docs_q)
        check(
            "acme-exec [PUBLIC,ACME,CONFIDENTIAL] sees PUBLIC + ACME + ACME&CONFIDENTIAL only",
            st == 200 and docs == {"pub-1", "acme-1", "acme-2", "acme-secret"},
            f"got {sorted(docs)}",
        )

        st, _, docs = sparql_select_ids(base_url, tok_auditor, all_docs_q)
        check(
            "auditor [PUBLIC,ACME,AUDIT] sees (ACME|GLOBEX)&AUDIT, not ACME&CONFIDENTIAL or GLOBEX",
            st == 200 and docs == {"pub-1", "acme-1", "acme-2", "audit-1"},
            f"got {sorted(docs)}",
        )

        st, _, docs = sparql_select_ids(base_url, tok_globex_analyst, all_docs_q)
        check(
            "globex-analyst [PUBLIC,GLOBEX,PII,FORGED] clamped & sees GLOBEX + GLOBEX&PII only",
            st == 200 and docs == {"pub-1", "globex-1", "globex-pii"},
            f"got {sorted(docs)}",
        )

        # --- Phase 4: Self-narrowing vs privilege escalation ---
        print("\n4. Testing ?auths= self-narrowing vs privilege escalation:")
        st, _, docs = sparql_select_ids(base_url, tok_acme_exec, all_docs_q, {"auths": "PUBLIC"})
        check(
            "acme-exec self-narrowing ?auths=PUBLIC succeeds with PUBLIC only",
            st == 200 and docs == {"pub-1"},
            f"got {sorted(docs)}",
        )

        st, _, _ = sparql_select_ids(base_url, tok_acme_exec, all_docs_q, {"auths": "PUBLIC,GLOBEX"})
        check("acme-exec escalating ?auths=PUBLIC,GLOBEX is rejected", st == 403, f"HTTP {st}")

        # --- Phase 5: Result cache tenant isolation ---
        print("\n5. Verifying SPARQL result-cache partitioning (zero cross-tenant bleed):")
        st1, hdr1, docs1 = sparql_select_ids(base_url, tok_acme_exec, all_docs_q)
        st2, hdr2, docs2 = sparql_select_ids(base_url, tok_globex_analyst, all_docs_q)
        check(
            "Identical query from acme-exec vs globex-analyst returns strictly isolated cached results",
            st1 == 200 and st2 == 200 and docs1 == {"pub-1", "acme-1", "acme-2", "acme-secret"}
            and docs2 == {"pub-1", "globex-1", "globex-pii"},
            f"cache headers: acme={hdr1.get('x-tripatha-cache')}, globex={hdr2.get('x-tripatha-cache')}",
        )

        # --- Phase 6: Full-text index tag enforcement ---
        print("\n6. Verifying full-text index (text:matches) honors cell-level visibility:")
        ft_q = (
            "PREFIX text: <urn:tripatha:text#> "
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> "
            'SELECT ?doc WHERE { ?doc rdfs:label ?lbl . FILTER(text:matches(?lbl, "project")) }'
        )
        st_a, _, ft_acme = sparql_select_ids(base_url, tok_acme_exec, ft_q)
        st_g, _, ft_globex = sparql_select_ids(base_url, tok_globex_analyst, ft_q)
        check(
            "Full-text search for 'project' leaks zero cross-tenant hits",
            st_a == 200 and st_g == 200
            and ft_acme == {"pub-1", "acme-1", "acme-2", "acme-secret"}
            and ft_globex == {"pub-1", "globex-1", "globex-pii"},
            f"acme={sorted(ft_acme)}, globex={sorted(ft_globex)}",
        )

        # --- Phase 7: RBAC & cryptographic attack rejection ---
        print("\n7. Verifying RBAC and cryptographic JWT attack rejection:")
        st_ro, _, _ = http_call(
            "POST",
            f"{base_url}/sparql",
            token=tok_acme_exec,
            body=b"INSERT DATA { <http://example.org/x> <http://example.org/p> 'no' }",
            content_type="application/sparql-update",
        )
        check("Read-only viewer role blocked from SPARQL UPDATE", st_ro == 403, f"HTTP {st_ro}")

        st_adm_deny, _, _ = http_call("POST", f"{base_url}/admin/compact", token=tok_acme_writer)
        check("Non-admin blocked from /admin/compact", st_adm_deny == 403, f"HTTP {st_adm_deny}")

        st_adm_ok, _, _ = http_call("POST", f"{base_url}/admin/compact", token=tok_admin)
        check("Admin role permitted on /admin/compact", st_adm_ok == 200, f"HTTP {st_adm_ok}")

        st_trace, _, _ = http_call(
            "GET",
            f"{base_url}/sparql?{urllib.parse.urlencode({'query': all_docs_q, 'trace': 'probe-1'})}",
            token=tok_acme_exec,
            accept="application/sparql-results+json",
        )
        check("Trace side-channel disabled (allow-trace: false)", st_trace == 403, f"HTTP {st_trace}")

        st_noauth, _, _ = http_call("GET", f"{base_url}/sparql?{urllib.parse.urlencode({'query': all_docs_q})}")
        check("Unauthenticated request rejected", st_noauth == 401, f"HTTP {st_noauth}")

        st_tamp, _, _ = sparql_select_ids(base_url, tok_tampered, all_docs_q)
        check("Tampered JWT payload (invalid signature) rejected", st_tamp == 401, f"HTTP {st_tamp}")

        st_exp, _, _ = sparql_select_ids(base_url, tok_expired, all_docs_q)
        check("Expired JWT rejected", st_exp == 401, f"HTTP {st_exp}")

        st_aud, _, _ = sparql_select_ids(base_url, tok_wrong_aud, all_docs_q)
        check("Wrong audience (aud) JWT rejected", st_aud == 401, f"HTTP {st_aud}")

        st_iss, _, _ = sparql_select_ids(base_url, tok_wrong_iss, all_docs_q)
        check("Wrong issuer (iss) JWT rejected", st_iss == 401, f"HTTP {st_iss}")

        print(f"\nSummary: {passed}/{passed + failed} security assertions passed.")
        return 0 if failed == 0 else 1

    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        if args.keep_tmp:
            print(f"Kept temporary directory: {work_dir}")
        else:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
