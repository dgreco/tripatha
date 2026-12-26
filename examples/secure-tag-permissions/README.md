# Hardened Tag-Based (ABAC) Permissions with Tripatha

This directory provides a complete, runnable example of **production-hardened, cell-level tag permissions** (Attribute-Based Access Control) in Tripatha using **asymmetric OIDC/JWT Bearer tokens (`RS256`/`ES256`) + JWKS** and boolean visibility expressions.

Every RDF triple in Tripatha carries a visibility expression (e.g. `PUBLIC`, `ACME`, `ACME&CONFIDENTIAL`, `(ACME|GLOBEX)&AUDIT`) evaluated **at the storage cell level** across every table and index (`spo`, `po`, `osp`, `entity`, `text`, `geo`), with identical semantics on **RocksDB**, **Accumulo**, and **HBase**.

---

## Security Architecture (Defense-in-Depth)

```
Client / App ──(HTTPS + short-lived RS256/ES256 JWT)──▶ Reverse Proxy / Ingress (TLS)
                                                               │
                                                               ▼
                                                    Tripatha SPARQL Endpoint
                                                      ├─ 1. Verifies JWT signature vs cached JWKS
                                                      ├─ 2. Verifies iss, aud, exp, nbf
                                                      ├─ 3. Clamps tripatha_auths ∩ server ceiling
                                                      ├─ 4. Locks writes to tripatha_visibility (no forgery)
                                                      ├─ 5. Enforces RBAC (viewer / writer / admin)
                                                      ├─ 6. Partitions QueryResultCache by auth set
                                                      ├─ 7. Emits structured JSON audit log
                                                      └─ 8. Evaluates boolean tag expressions per cell
```

### Why this setup is secure

| Threat | Mitigation in [`tripatha-secure.yaml`](tripatha-secure.yaml) |
|---|---|
| **Leaked long-lived API keys** | Uses short-lived asymmetric OIDC/JWT tokens (`RS256`–`RS512`, `ES256`–`ES512`) verified against a cached JWKS endpoint with automatic `kid` key rotation. |
| **Compromised IdP issuing rogue tags** | `tripatha.sparql.authorizations` acts as a **hard server-side tag ceiling**. Any JWT tag outside that list is silently stripped (`clampedAuths = jwtAuths ∩ serverCeiling`). |
| **Client privilege escalation via `?auths=`** | Callers may only **narrow** their own token's tags (e.g. `?auths=PUBLIC`). Requesting any tag not in the verified JWT returns **HTTP 403**. |
| **Writer forging `?visibility=PUBLIC`** | `allow-request-visibility: false` blocks `?visibility=` for normal writers; every triple they write is forcibly stamped with their JWT `tripatha_visibility` claim. |
| **Read-only user mutating data** | `read-only-roles: [viewer]` rejects SPARQL `UPDATE`, `/sparql/data`, and Graph Store writes with **HTTP 403**. |
| **Non-admin calling `/admin/**`** | Only `admin-roles: [tripatha-admin]` may call `/admin/compact`, `/admin/backup`, or `/admin/tx/*`. |
| **Cross-tenant query cache bleed** | `QueryResultCache` keys every cached response by the caller's effective authorization set. |
| **Secondary index leakage** | Full-text (`text:matches`) and GeoSPARQL (`geof:`) indexes store the exact cell visibility expression and filter before returning hits. |
| **Side-channel / SSRF** | `allow-trace: false` hides storage scan counts; `allow-federation: false` blocks outbound `SERVICE` calls. |
| **Cross-tenant lock contention** | `tripatha.tx.enabled: true` uses visibility-scoped OCC locks so tenants writing to the same graph never block or infer each other's writes. |

---

## Boolean Tag Expression Syntax

Visibility expressions support AND (`&`), OR (`|`), and parentheses:

| Expression | Who can see the triple? |
|---|---|
| `PUBLIC` | Anyone holding `PUBLIC` |
| `ACME` | Anyone holding `ACME` |
| `ACME&CONFIDENTIAL` | Only principals holding **both** `ACME` **and** `CONFIDENTIAL` |
| `(ACME\|GLOBEX)&AUDIT` | Principals holding `AUDIT` **and** at least one of `ACME` or `GLOBEX` |

---

## Run the Self-Contained Verification Demo

The demo script generates an ephemeral RSA-2048 keypair + RFC 7517 `jwks.json`, starts Tripatha with [`tripatha-secure.yaml`](tripatha-secure.yaml), mints real `RS256` JWTs for 5 personas (`svc-ingester`, `acme-writer`, `acme-exec`, `auditor`, `globex-analyst`), and runs **19 automated security assertions** (including tampered, expired, wrong-`aud`, and wrong-`iss` attacks).

### Prerequisites
- Built Tripatha standalone binary (`tripatha.standalone/target/tripatha`) or JAR (`mvn -pl tripatha.standalone -am package -DskipTests -DskipITs`)
- Python 3 + `openssl` CLI (both pre-installed on macOS and Linux; zero `pip` packages needed)

### Run

```bash
python3 examples/secure-tag-permissions/demo.py
```

If your binary is in another location:

```bash
TRIPATHA_BIN=/usr/local/bin/tripatha python3 examples/secure-tag-permissions/demo.py
```

---

## Production Hardening Checklist

1. **Always terminate TLS** in front of Tripatha (Nginx, Envoy, or Kubernetes Ingress/Gateway) so Bearer JWTs never traverse plaintext networks.
2. **Use short-lived access tokens** (`exp` 5–15 minutes) from your OIDC provider (Keycloak, Auth0, Okta, Microsoft Entra ID) and configure a real `https://...` `jwks-uri`, `issuer`, and `audience`.
3. **Backend storage permissions:**
   - **RocksDB:** `chmod 0700` on the data directory (owned by the `tripatha` OS user). Anyone who can read the raw SST files on disk can bypass Tripatha's process-level check.
   - **HBase:** Run Tripatha as a **non-superuser** account, enable `VisibilityController` + `hbase.security.authorization=true`, and pre-register all labels + canaries via `tripatha.loader/run.sh labels --backend hbase --labels PUBLIC,ACME,GLOBEX,CONFIDENTIAL,PII,AUDIT --grant-to tripatha`.
   - **Accumulo:** Grant the Accumulo service account only the exact ceiling authorizations configured in `tripatha.sparql.authorizations`.
4. **Ship JSON audit logs** (`org.tripatha.sparql.audit`) to your SIEM (Loki, Splunk, OpenSearch) for tamper-evident access tracking.
