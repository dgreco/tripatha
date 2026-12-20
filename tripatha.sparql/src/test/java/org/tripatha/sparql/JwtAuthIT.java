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
package org.tripatha.sparql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.tripatha.test.TestBackends;

import com.sun.net.httpserver.HttpServer;

/**
 * End-to-end integration test for OIDC / JWT Bearer authentication ({@code tripatha.sparql.jwt.*}):
 * RS256 + ES256 JWKS verification, claim-to-visibility mapping with strict clamping, RBAC
 * ({@code read-only-roles}, {@code admin-roles}), token validation rejections (401), live JWKS
 * key rotation on unknown {@code kid}, and coexistence with API keys.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class JwtAuthIT {
    private static final String PREFIX = "jwtit" + UUID.randomUUID().toString().substring(0, 8) + "_";
    private static final String ISSUER = "https://idp.tripatha.test";
    private static final String AUDIENCE = "tripatha-sparql";
    private static final String COEXIST_API_KEY = "coexist-static-key";
    private static final Base64.Encoder B64URL = Base64.getUrlEncoder().withoutPadding();

    private static HttpServer jwksServer;
    private static KeyPair rsaKey1;
    private static KeyPair rsaKey2;
    private static KeyPair ecKey1;
    private static final AtomicReference<String> JWKS_JSON = new AtomicReference<>();

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void storeAndJwks(final DynamicPropertyRegistry registry) throws Exception {
        final KeyPairGenerator rsaGen = KeyPairGenerator.getInstance("RSA");
        rsaGen.initialize(2048);
        rsaKey1 = rsaGen.generateKeyPair();
        rsaKey2 = rsaGen.generateKeyPair();

        final KeyPairGenerator ecGen = KeyPairGenerator.getInstance("EC");
        ecGen.initialize(new ECGenParameterSpec("secp256r1"));
        ecKey1 = ecGen.generateKeyPair();

        JWKS_JSON.set(buildJwks(
                rsaJwk("rsa-1", (RSAPublicKey) rsaKey1.getPublic()),
                ecJwk("ec-1", (ECPublicKey) ecKey1.getPublic())));

        jwksServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jwksServer.createContext("/.well-known/jwks.json", ex -> {
            final byte[] bytes = JWKS_JSON.get().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });
        jwksServer.start();
        final String jwksUrl = "http://127.0.0.1:" + jwksServer.getAddress().getPort() + "/.well-known/jwks.json";

        TestBackends.current().grantLabels("PUBLIC", "TENANT_A", "TENANT_B");
        TestBackends.current().endpointProperties().forEach((key, value) -> registry.add(key, () -> value));
        registry.add("tripatha.table-prefix", () -> PREFIX);
        registry.add("tripatha.sparql.authorizations", () -> "PUBLIC,TENANT_A,TENANT_B");
        registry.add("tripatha.sparql.audit-log", () -> "true");

        registry.add("tripatha.sparql.jwt.enabled", () -> "true");
        registry.add("tripatha.sparql.jwt.issuer", () -> ISSUER);
        registry.add("tripatha.sparql.jwt.audience", () -> AUDIENCE);
        registry.add("tripatha.sparql.jwt.jwks-uri", () -> jwksUrl);
        registry.add("tripatha.sparql.jwt.read-only-roles", () -> "viewer");
        registry.add("tripatha.sparql.jwt.admin-roles", () -> "ops-admin");

        // Coexisting static API key for service accounts
        registry.add("tripatha.sparql.api-keys.svc.secret", () -> COEXIST_API_KEY);
        registry.add("tripatha.sparql.api-keys.svc.authorizations", () -> "PUBLIC");
        registry.add("tripatha.sparql.api-keys.svc.default-visibility", () -> "PUBLIC");
    }

    @AfterAll
    static void stopJwks() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void verifiesRs256Es256VisibilityClampingRbacKeyRotationAndApiKeyCoexistence() throws Exception {
        final String base = "http://localhost:" + port;
        final long future = Instant.now().getEpochSecond() + 600;
        final long past = Instant.now().getEpochSecond() - 600;

        // 1. Reject missing, expired, wrong issuer, wrong audience, and alg=none tokens with 401
        assertEquals(401, get(base + "/sparql?query=ASK%20%7B%7D", null).statusCode());

        final String expiredJwt = signRsa("rsa-1", rsaKey1,
                claims("alice", ISSUER, AUDIENCE, past, "[\"PUBLIC\"]", "", "[]"));
        assertEquals(401, get(base + "/sparql?query=ASK%20%7B%7D", expiredJwt).statusCode());

        final String wrongIss = signRsa("rsa-1", rsaKey1,
                claims("alice", "https://evil.test", AUDIENCE, future, "[\"PUBLIC\"]", "", "[]"));
        assertEquals(401, get(base + "/sparql?query=ASK%20%7B%7D", wrongIss).statusCode());

        final String wrongAud = signRsa("rsa-1", rsaKey1,
                claims("alice", ISSUER, "other-service", future, "[\"PUBLIC\"]", "", "[]"));
        assertEquals(401, get(base + "/sparql?query=ASK%20%7B%7D", wrongAud).statusCode());

        final String algNone = B64URL.encodeToString("{\"alg\":\"none\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8))
                + "." + B64URL.encodeToString(claims("alice", ISSUER, AUDIENCE, future, "[\"PUBLIC\"]", "", "[]").getBytes(StandardCharsets.UTF_8))
                + ".sig";
        assertEquals(401, get(base + "/sparql?query=ASK%20%7B%7D", algNone).statusCode());

        // 2. Write PUBLIC via coexisting API key, TENANT_A via RS256 JWT, TENANT_B via ES256 JWT
        final String jwtTenantA = signRsa("rsa-1", rsaKey1,
                claims("alice", ISSUER, AUDIENCE, future, "[\"PUBLIC\",\"TENANT_A\",\"UNGRANTED_SECRET\"]", "TENANT_A", "[\"writer\"]"));
        final String jwtTenantB = signEc("ec-1", ecKey1,
                claims("bob", ISSUER, AUDIENCE, future, "\"PUBLIC,TENANT_B\"", "TENANT_B", "[\"writer\"]"));
        final String jwtViewer = signRsa("rsa-1", rsaKey1,
                claims("carol", ISSUER, AUDIENCE, future, "[\"PUBLIC\"]", "", "[\"viewer\"]"));
        final String jwtAdmin = signRsa("rsa-1", rsaKey1,
                claims("dave", ISSUER, AUDIENCE, future, "[\"PUBLIC\",\"TENANT_A\",\"TENANT_B\"]", "PUBLIC", "[\"ops-admin\"]"));

        assertEquals(204, update(base + "/sparql", COEXIST_API_KEY,
                "INSERT DATA { <urn:doc:pub> <urn:p> \"public-info\" }").statusCode());
        assertEquals(204, update(base + "/sparql", jwtTenantA,
                "INSERT DATA { <urn:doc:a> <urn:p> \"secret-a\" }").statusCode());
        assertEquals(204, update(base + "/sparql", jwtTenantB,
                "INSERT DATA { <urn:doc:b> <urn:p> \"secret-b\" }").statusCode());

        // 3. Cell-level visibility isolation: alice sees pub + a (not b), bob sees pub + b (not a), viewer sees pub only
        final String q = URLEncoder.encode("SELECT ?v WHERE { ?s <urn:p> ?v }", StandardCharsets.UTF_8);
        final HttpResponse<String> resA = get(base + "/sparql?query=" + q, jwtTenantA);
        assertEquals(200, resA.statusCode());
        assertTrue(resA.body().contains("public-info"));
        assertTrue(resA.body().contains("secret-a"));
        assertFalse(resA.body().contains("secret-b"));

        final HttpResponse<String> resB = get(base + "/sparql?query=" + q, jwtTenantB);
        assertEquals(200, resB.statusCode());
        assertTrue(resB.body().contains("public-info"));
        assertTrue(resB.body().contains("secret-b"));
        assertFalse(resB.body().contains("secret-a"));

        // 4. RBAC: viewer cannot write (403); non-admin cannot compact (403); ops-admin can compact (200)
        assertEquals(403, update(base + "/sparql", jwtViewer,
                "INSERT DATA { <urn:doc:bad> <urn:p> \"nope\" }").statusCode());
        assertEquals(403, postEmpty(base + "/admin/compact", jwtTenantA).statusCode());
        assertEquals(200, postEmpty(base + "/admin/compact", jwtAdmin).statusCode());

        // 5. Key rotation: publish rsa-2 in JWKS, immediately accept a token signed with unknown kid "rsa-2"
        JWKS_JSON.set(buildJwks(
                rsaJwk("rsa-1", (RSAPublicKey) rsaKey1.getPublic()),
                rsaJwk("rsa-2", (RSAPublicKey) rsaKey2.getPublic()),
                ecJwk("ec-1", (ECPublicKey) ecKey1.getPublic())));
        final String rotatedJwt = signRsa("rsa-2", rsaKey2,
                claims("erin", ISSUER, AUDIENCE, future, "[\"PUBLIC\"]", "", "[\"viewer\"]"));
        final HttpResponse<String> resRotated = get(base + "/sparql?query=" + q, rotatedJwt);
        assertEquals(200, resRotated.statusCode());
        assertTrue(resRotated.body().contains("public-info"));
        assertFalse(resRotated.body().contains("secret-a"));
    }

    private HttpResponse<String> get(final String url, final String bearer) throws Exception {
        final HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url))
                .header("Accept", "application/sparql-results+json")
                .GET();
        if (bearer != null) {
            b.header("Authorization", "Bearer " + bearer);
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> update(final String url, final String bearer, final String sparqlUpdate) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer " + bearer)
                .header("Content-Type", "application/sparql-update")
                .POST(HttpRequest.BodyPublishers.ofString(sparqlUpdate))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postEmpty(final String url, final String bearer) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer " + bearer)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String claims(final String sub, final String iss, final String aud, final long exp,
            final String authsJson, final String vis, final String rolesJson) {
        return "{\"sub\":\"" + sub + "\",\"iss\":\"" + iss + "\",\"aud\":\"" + aud + "\",\"exp\":" + exp
                + ",\"tripatha_auths\":" + authsJson
                + (vis.isEmpty() ? "" : ",\"tripatha_visibility\":\"" + vis + "\"")
                + ",\"roles\":" + rolesJson + "}";
    }

    private static String signRsa(final String kid, final KeyPair kp, final String payloadJson) throws Exception {
        final String header = "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}";
        final String signingInput = B64URL.encodeToString(header.getBytes(StandardCharsets.UTF_8))
                + "." + B64URL.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        final Signature sig = Signature.getInstance("SHA256withRSA");
        sig.initSign(kp.getPrivate());
        sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
        return signingInput + "." + B64URL.encodeToString(sig.sign());
    }

    private static String signEc(final String kid, final KeyPair kp, final String payloadJson) throws Exception {
        final String header = "{\"alg\":\"ES256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}";
        final String signingInput = B64URL.encodeToString(header.getBytes(StandardCharsets.UTF_8))
                + "." + B64URL.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        final Signature sig = Signature.getInstance("SHA256withECDSA");
        sig.initSign(kp.getPrivate());
        sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
        final byte[] der = sig.sign();
        return signingInput + "." + B64URL.encodeToString(derToP1363(der, 32));
    }

    private static byte[] derToP1363(final byte[] der, final int partLen) {
        int pos = 2;
        if ((der[1] & 0x80) != 0) {
            pos += (der[1] & 0x7F);
        }
        final int rLen = der[pos + 1] & 0xFF;
        final byte[] rBytes = Arrays.copyOfRange(der, pos + 2, pos + 2 + rLen);
        pos = pos + 2 + rLen;
        final int sLen = der[pos + 1] & 0xFF;
        final byte[] sBytes = Arrays.copyOfRange(der, pos + 2, pos + 2 + sLen);
        final byte[] out = new byte[partLen * 2];
        copyUnsigned(rBytes, out, 0, partLen);
        copyUnsigned(sBytes, out, partLen, partLen);
        return out;
    }

    private static void copyUnsigned(final byte[] src, final byte[] dst, final int dstOff, final int partLen) {
        int srcOff = 0;
        int len = src.length;
        while (len > partLen && src[srcOff] == 0) {
            srcOff++;
            len--;
        }
        System.arraycopy(src, srcOff, dst, dstOff + (partLen - len), len);
    }

    private static String buildJwks(final String... keys) {
        return "{\"keys\":[" + String.join(",", keys) + "]}";
    }

    private static String rsaJwk(final String kid, final RSAPublicKey key) {
        return "{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"" + kid
                + "\",\"n\":\"" + B64URL.encodeToString(unsignedBytes(key.getModulus()))
                + "\",\"e\":\"" + B64URL.encodeToString(unsignedBytes(key.getPublicExponent())) + "\"}";
    }

    private static String ecJwk(final String kid, final ECPublicKey key) {
        return "{\"kty\":\"EC\",\"use\":\"sig\",\"alg\":\"ES256\",\"crv\":\"P-256\",\"kid\":\"" + kid
                + "\",\"x\":\"" + B64URL.encodeToString(fixedUnsigned(key.getW().getAffineX(), 32))
                + "\",\"y\":\"" + B64URL.encodeToString(fixedUnsigned(key.getW().getAffineY(), 32)) + "\"}";
    }

    private static byte[] unsignedBytes(final BigInteger bi) {
        final byte[] raw = bi.toByteArray();
        return raw.length > 1 && raw[0] == 0 ? Arrays.copyOfRange(raw, 1, raw.length) : raw;
    }

    private static byte[] fixedUnsigned(final BigInteger bi, final int len) {
        final byte[] src = unsignedBytes(bi);
        final byte[] out = new byte[len];
        System.arraycopy(src, 0, out, len - src.length, src.length);
        return out;
    }
}
