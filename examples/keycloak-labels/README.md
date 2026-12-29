<!-- Copyright 2026 David Greco. Licensed under the Apache License, Version 2.0. -->
# Protect individual RDF facts with Keycloak and Tripatha

A project has a name, a status, a prototype revision, a budget and a contingency reserve.
Finance can see the budget. Only someone with both `FINANCE` and `RESTRICTED` can see
the reserve. Engineering can see the prototype but neither financial figure.

This example stores all five facts on **one subject in the same graph**. A Java 25 client
sends the same SPARQL query with different Keycloak access tokens. Tripatha filters the
triples before returning the results.

## Run the demo

You need Docker with Compose v2. The [Compose file](compose.yaml) starts Keycloak
and Tripatha 1.3.8 with embedded RocksDB. The [Dockerfile](Dockerfile) builds the Java
client with Maven. No local JDK, Keycloak setup or host ports are required.

From the repository root, run

```sh
cd examples/keycloak-labels
docker compose run --build --rm demo
```

The first run downloads the images and imports the realm. The client writes five facts,
checks the complete result set for each account, then checks the HTTP status of four
denied requests. A mismatch exits with a nonzero status. Success ends with
`All label authorization checks passed.`

The two servers stay up. Compare the results yourself without writing more data.

```sh
docker compose run --rm demo finance
docker compose run --rm demo controller
```

```text
finance                  [budget=50000 EUR, name=Orion, status=Approved]
controller               [budget=50000 EUR, name=Orion, reserve=8000 EUR, status=Approved]
```

You can also pass `engineering` or `publisher`. Running a single account before seeding
the store returns an empty list.

When finished, remove the demo containers and their disposable data.

```sh
docker compose down -v
```

## What each label protects

Each column shows whether the corresponding service account can read that fact.

| Fact | Visibility stored with the triple | Publisher | Engineering | Finance | Controller |
|---|---|:---:|:---:|:---:|:---:|
| name | `PUBLIC` | Yes | Yes | Yes | Yes |
| status | `ENGINEERING\|FINANCE` | Yes | Yes | Yes | Yes |
| prototype | `ENGINEERING` | Yes | Yes | — | — |
| budget | `FINANCE` | Yes | — | Yes | Yes |
| reserve | `FINANCE&RESTRICTED` | Yes | — | — | Yes |

`PUBLIC` is an ordinary label. An anonymous request still gets HTTP 401.
The controller repeats the query with `?auths=PUBLIC` and sees only the name.
This also checks that a reader with neither department label cannot see the status.

## Follow one request

1. [LabelDemo.java](src/main/java/org/example/LabelDemo.java) requests a token from
   Keycloak using the OAuth 2.0 client credentials grant. These identities represent
   applications. There is no interactive login.
2. In [labels-realm.json](labels-realm.json), the shared `tripatha` client scope adds
   the `tripatha-sparql` audience. Each client's protocol mappers put the following
   claims into its access token.

   | Client | `tripatha_auths` | `roles` | `tripatha_visibility` |
   |---|---|---|---|
   | publisher | PUBLIC ENGINEERING FINANCE RESTRICTED | publisher | — |
   | engineering | PUBLIC ENGINEERING | writer | ENGINEERING |
   | finance | PUBLIC FINANCE | viewer | — |
   | controller | PUBLIC FINANCE RESTRICTED | viewer | — |

3. Java sends the access token in the `Authorization: Bearer` header. Tripatha uses
   [tripatha.yaml](tripatha.yaml) to verify the signature against the realm's public
   keys, check issuer, audience and expiry, and intersect `tripatha_auths` with its
   configured label list. The effective labels determine which triples are visible.
4. The publisher chooses a visibility for each SPARQL update. For example, the
   reserve is written with `?visibility=FINANCE%26RESTRICTED`. Java URL-encodes the
   expression so the ampersand stays part of the value. Engineering omits that
   parameter and Tripatha stamps the prototype using the signed `tripatha_visibility`
   claim. If a write has neither, the server uses `QUARANTINE`, which no demo reader holds.
5. Every account sends this query. The Java client checks the returned bindings
   without adding any label filters.

   ```sparql
   SELECT ?field ?value WHERE {
     <urn:project:orion> ?field ?value .
   } ORDER BY ?field
   ```

**Read labels and write permissions are separate.** A caller may narrow its labels.
Finance gets HTTP 403 if it requests `RESTRICTED` or tries an update as a viewer.
Engineering can write, but its attempt to override the label with
`?visibility=PUBLIC` also gets HTTP 403. Only the publisher has the role configured
in `allow-request-visibility-roles`. None of the four clients is an administrator.

## Change the policy

To see how a grant changes existing results, add `RESTRICTED` to the finance client's
`tripatha_auths` value in the realm file. After the initial demo, recreate only Keycloak
and query the existing store again.

```sh
docker compose up -d --force-recreate --wait keycloak
docker compose run --rm demo finance
```

Finance now sees the reserve. Restore the original claim and recreate Keycloak again
before rerunning the full checks, which expect the original grants. A restart alone
skips an existing realm during [Keycloak startup import](https://www.keycloak.org/server/importExport).
If a service fails to start, check `docker compose logs keycloak tripatha`.

## Scope of the example

This is a local exercise. It uses Keycloak development mode, HTTP, public fixture
secrets and a test driver that can act as all four accounts. For a deployment, use
TLS, dedicated credentials per application, a managed secret store and a restricted
audience. Keep write access explicit in your identity policy. With this Tripatha
configuration, a token without the `viewer` role can write by default. The `writer`
claim documents the engineering role. It is not a required grant. Restrict which
clients can receive this audience and assign the viewer role to every read-only client.
