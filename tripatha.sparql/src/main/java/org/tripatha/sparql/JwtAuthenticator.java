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

import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;
import org.tripatha.store.visibility.VisibilityExpression;

/**
 * Pure-JDK OIDC / JWT Bearer token verifier (RS256/RS384/RS512 and ES256/ES384/ES512) backed by a
 * cached HTTP/HTTPS or {@code file://} JWKS endpoint with automatic key-rotation refresh.
 *
 * <p>Uses only standard JDK cryptography and HTTP APIs (zero extra dependencies, GraalVM Native
 * Image compatible) and maps verified JWT claims into an {@link ApiKeyPrincipal} whose cell-level
 * visibility authorizations are strictly clamped to {@code tripatha.sparql.authorizations}.
 */
final class JwtAuthenticator {
    private static final Logger log = LoggerFactory.getLogger(JwtAuthenticator.class);
    private static final Duration FORCED_REFRESH_COOLDOWN = Duration.ofSeconds(10);
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(10);
    private static final Base64.Decoder B64URL = Base64.getUrlDecoder();

    private final RyaProperties.Jwt config;
    private final Set<String> allowedAuthorizations;
    private final HttpClient httpClient;
    private final URI jwksUri;

    private volatile CachedJwks cachedJwks;
    private volatile long lastForcedRefreshNanos;

    JwtAuthenticator(final RyaProperties.Jwt config, final List<String> baseAuthorizations) {
        this.config = config;
        this.allowedAuthorizations = Set.copyOf(baseAuthorizations);
        this.jwksUri = URI.create(config.jwksUri());
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(HTTP_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    /** Returns {@code true} if {@code token} has the 3-segment compact JWS syntax ({@code h.p.s}). */
    static boolean looksLikeJwt(final String token) {
        if (token == null || token.isEmpty()) {
            return false;
        }
        final int firstDot = token.indexOf('.');
        if (firstDot <= 0) {
            return false;
        }
        final int secondDot = token.indexOf('.', firstDot + 1);
        return secondDot > firstDot + 1
                && secondDot < token.length() - 1
                && token.indexOf('.', secondDot + 1) < 0;
    }

    /**
     * Verifies {@code token} and maps its claims to an {@link ApiKeyPrincipal}, or returns
     * {@code null} if signature, algorithm, expiration, issuer, audience, or claims are invalid.
     */
    ApiKeyPrincipal authenticate(final String token) {
        if (!looksLikeJwt(token)) {
            return null;
        }
        final int dot1 = token.indexOf('.');
        final int dot2 = token.indexOf('.', dot1 + 1);
        final String headerB64 = token.substring(0, dot1);
        final String payloadB64 = token.substring(dot1 + 1, dot2);
        final String sigB64 = token.substring(dot2 + 1);

        final Map<String, Object> header;
        final Map<String, Object> claims;
        final byte[] signatureBytes;
        try {
            header = parseJsonObject(new String(B64URL.decode(headerB64), StandardCharsets.UTF_8));
            claims = parseJsonObject(new String(B64URL.decode(payloadB64), StandardCharsets.UTF_8));
            signatureBytes = B64URL.decode(sigB64);
        } catch (final IllegalArgumentException e) {
            log.debug("Rejected malformed JWT: {}", e.getMessage());
            return null;
        }

        final String alg = asString(header.get("alg"));
        final AlgSpec spec = AlgSpec.of(alg);
        if (spec == null) {
            log.debug("Rejected JWT with unsupported alg={}", alg);
            return null;
        }

        final String kid = asString(header.get("kid"));
        final byte[] signingInput = (headerB64 + "." + payloadB64).getBytes(StandardCharsets.US_ASCII);
        if (!verifySignature(spec, kid, signingInput, signatureBytes)) {
            return null;
        }

        if (!validateStandardClaims(claims)) {
            return null;
        }
        return toPrincipal(claims);
    }

    private boolean verifySignature(final AlgSpec spec, final String kid, final byte[] signingInput,
            final byte[] rawSig) {
        CachedJwks jwks = getJwks(false);
        if (jwks == null) {
            return false;
        }
        List<JwkEntry> candidates = jwks.candidates(kid, spec);
        if (candidates.isEmpty() && kid != null) {
            final CachedJwks refreshed = getJwks(true);
            if (refreshed != null) {
                jwks = refreshed;
                candidates = jwks.candidates(kid, spec);
            }
        }
        for (final JwkEntry entry : candidates) {
            if (verifyWithKey(spec, entry.key(), signingInput, rawSig)) {
                return true;
            }
        }
        // Key rotation without kid change: try one rate-limited refresh before rejecting.
        if (kid == null) {
            final CachedJwks refreshed = getJwks(true);
            if (refreshed != null && refreshed != jwks) {
                for (final JwkEntry entry : refreshed.candidates(null, spec)) {
                    if (verifyWithKey(spec, entry.key(), signingInput, rawSig)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean verifyWithKey(final AlgSpec spec, final PublicKey key, final byte[] signingInput,
            final byte[] rawSig) {
        try {
            final byte[] jcaSig = spec.ecdsaPartLength > 0 ? p1363ToDer(rawSig, spec.ecdsaPartLength) : rawSig;
            if (jcaSig == null) {
                return false;
            }
            final Signature sig = Signature.getInstance(spec.jcaAlgorithm);
            sig.initVerify(key);
            sig.update(signingInput);
            return sig.verify(jcaSig);
        } catch (final GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }

    private boolean validateStandardClaims(final Map<String, Object> claims) {
        final long now = Instant.now().getEpochSecond();
        final long skew = config.clockSkew().toSeconds();

        final Long exp = asEpochSeconds(claims.get("exp"));
        if (exp == null || now > exp + skew) {
            log.debug("Rejected JWT: missing or expired exp={}", exp);
            return false;
        }
        final Object rawNbf = claims.get("nbf");
        if (rawNbf != null) {
            final Long nbf = asEpochSeconds(rawNbf);
            if (nbf == null || now + skew < nbf) {
                log.debug("Rejected JWT: nbf={} is in the future", rawNbf);
                return false;
            }
        }
        if (StringUtils.hasText(config.issuer())) {
            final String iss = asString(claims.get("iss"));
            if (!config.issuer().equals(iss)) {
                log.debug("Rejected JWT: issuer mismatch expected={} actual={}", config.issuer(), iss);
                return false;
            }
        }
        if (StringUtils.hasText(config.audience())) {
            final Object aud = claims.get("aud");
            if (!matchesAudience(aud, config.audience())) {
                log.debug("Rejected JWT: audience mismatch expected={}", config.audience());
                return false;
            }
        }
        return true;
    }

    private static boolean matchesAudience(final Object aud, final String expected) {
        if (aud instanceof String s) {
            return expected.equals(s);
        }
        if (aud instanceof List<?> list) {
            for (final Object item : list) {
                if (expected.equals(asString(item))) {
                    return true;
                }
            }
        }
        return false;
    }

    private ApiKeyPrincipal toPrincipal(final Map<String, Object> claims) {
        final String rawSub = asString(claims.get(config.principalClaim()));
        final String principalName = StringUtils.hasText(rawSub) ? "jwt:" + rawSub.trim() : "jwt:unknown";

        final List<String> claimedAuths = extractStringList(claims.get(config.authorizationsClaim()));
        final Set<String> clampedAuths = new LinkedHashSet<>();
        for (final String label : claimedAuths) {
            if (allowedAuthorizations.contains(label)) {
                clampedAuths.add(label);
            }
        }

        String defaultVis = "";
        if (StringUtils.hasText(config.defaultVisibilityClaim())) {
            final String rawVis = asString(claims.get(config.defaultVisibilityClaim()));
            if (StringUtils.hasText(rawVis)) {
                defaultVis = rawVis.trim();
                try {
                    VisibilityExpression.parse(defaultVis);
                } catch (final IllegalArgumentException e) {
                    log.debug("Rejected JWT: invalid visibility expression in claim {}", config.defaultVisibilityClaim());
                    return null;
                }
            }
        }

        final Set<String> roles = new LinkedHashSet<>(extractStringList(claims.get(config.rolesClaim())));
        final boolean isAdmin = containsAny(roles, config.adminRoles());
        final boolean isReadOnlyRole = containsAny(roles, config.readOnlyRoles());
        final boolean readOnly = isReadOnlyRole || (config.defaultReadOnly() && !isAdmin);
        final boolean allowReqVis = isAdmin || containsAny(roles, config.allowRequestVisibilityRoles());

        return new ApiKeyPrincipal(
                principalName,
                List.copyOf(clampedAuths),
                defaultVis,
                readOnly,
                allowReqVis,
                isAdmin,
                false);
    }

    private static boolean containsAny(final Collection<String> held, final List<String> target) {
        if (held.isEmpty() || target.isEmpty()) {
            return false;
        }
        for (final String r : target) {
            if (held.contains(r)) {
                return true;
            }
        }
        return false;
    }

    private static List<String> extractStringList(final Object raw) {
        if (raw == null) {
            return List.of();
        }
        final List<String> out = new ArrayList<>();
        if (raw instanceof String s) {
            for (final String part : s.split("[,\\s]+")) {
                final String trimmed = part.trim();
                if (!trimmed.isEmpty()) {
                    out.add(trimmed);
                }
            }
        } else if (raw instanceof List<?> list) {
            for (final Object item : list) {
                final String s = asString(item);
                if (StringUtils.hasText(s)) {
                    out.add(s.trim());
                }
            }
        }
        return out;
    }

    private CachedJwks getJwks(final boolean forceRefresh) {
        final CachedJwks current = this.cachedJwks;
        final long now = System.nanoTime();
        if (!forceRefresh && current != null && now < current.expiresAtNanos()) {
            return current;
        }
        if (forceRefresh && current != null && (now - lastForcedRefreshNanos) < FORCED_REFRESH_COOLDOWN.toNanos()) {
            return current;
        }
        synchronized (this) {
            final CachedJwks again = this.cachedJwks;
            final long checkNow = System.nanoTime();
            if (!forceRefresh && again != null && checkNow < again.expiresAtNanos()) {
                return again;
            }
            if (forceRefresh && again != null && (checkNow - lastForcedRefreshNanos) < FORCED_REFRESH_COOLDOWN.toNanos()) {
                return again;
            }
            if (forceRefresh) {
                lastForcedRefreshNanos = checkNow;
            }
            try {
                final String body = fetchJwksBody();
                final List<JwkEntry> parsed = parseJwks(body);
                final long ttlNanos = config.jwksCacheTtl().toNanos();
                final CachedJwks fresh = new CachedJwks(parsed, checkNow + ttlNanos);
                this.cachedJwks = fresh;
                return fresh;
            } catch (final Exception e) {
                log.warn("Failed to load JWKS from {}: {}", jwksUri, e.getMessage());
                return again;
            }
        }
    }

    private String fetchJwksBody() throws IOException, InterruptedException {
        if ("file".equalsIgnoreCase(jwksUri.getScheme())) {
            return Files.readString(Path.of(jwksUri), StandardCharsets.UTF_8);
        }
        final HttpRequest req = HttpRequest.newBuilder(jwksUri)
                .timeout(HTTP_TIMEOUT)
                .header("Accept", "application/json")
                .GET()
                .build();
        final HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IOException("JWKS HTTP " + resp.statusCode());
        }
        return resp.body();
    }

    private static List<JwkEntry> parseJwks(final String json) {
        final Map<String, Object> root = parseJsonObject(json);
        final Object rawKeys = root.get("keys");
        if (!(rawKeys instanceof List<?> keysList)) {
            throw new IllegalArgumentException("JWKS document missing 'keys' array");
        }
        final List<JwkEntry> out = new ArrayList<>();
        for (final Object item : keysList) {
            if (!(item instanceof Map<?, ?> rawMap)) {
                continue;
            }
            @SuppressWarnings("unchecked")
            final Map<String, Object> jwk = (Map<String, Object>) rawMap;
            final String use = asString(jwk.get("use"));
            if (use != null && !"sig".equals(use)) {
                continue;
            }
            final String kty = asString(jwk.get("kty"));
            final String kid = asString(jwk.get("kid"));
            final String alg = asString(jwk.get("alg"));
            try {
                if ("RSA".equals(kty)) {
                    final PublicKey key = buildRsaKey(jwk);
                    if (key != null) {
                        out.add(new JwkEntry(kid, kty, alg, key));
                    }
                } else if ("EC".equals(kty)) {
                    final PublicKey key = buildEcKey(jwk);
                    if (key != null) {
                        out.add(new JwkEntry(kid, kty, alg, key));
                    }
                }
            } catch (final GeneralSecurityException | IllegalArgumentException e) {
                log.debug("Skipping unusable JWK kid={}: {}", kid, e.getMessage());
            }
        }
        return List.copyOf(out);
    }

    private static RSAPublicKey buildRsaKey(final Map<String, Object> jwk) throws GeneralSecurityException {
        final String nStr = asString(jwk.get("n"));
        final String eStr = asString(jwk.get("e"));
        if (nStr == null || eStr == null) {
            return null;
        }
        final BigInteger modulus = new BigInteger(1, B64URL.decode(nStr));
        final BigInteger exponent = new BigInteger(1, B64URL.decode(eStr));
        return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new RSAPublicKeySpec(modulus, exponent));
    }

    private static ECPublicKey buildEcKey(final Map<String, Object> jwk) throws GeneralSecurityException {
        final String crv = asString(jwk.get("crv"));
        final String xStr = asString(jwk.get("x"));
        final String yStr = asString(jwk.get("y"));
        if (crv == null || xStr == null || yStr == null) {
            return null;
        }
        final String stdCurve = switch (crv) {
            case "P-256" -> "secp256r1";
            case "P-384" -> "secp384r1";
            case "P-521" -> "secp521r1";
            default -> null;
        };
        if (stdCurve == null) {
            return null;
        }
        final AlgorithmParameters params = AlgorithmParameters.getInstance("EC");
        params.init(new ECGenParameterSpec(stdCurve));
        final ECParameterSpec ecSpec = params.getParameterSpec(ECParameterSpec.class);
        final ECPoint point = new ECPoint(new BigInteger(1, B64URL.decode(xStr)), new BigInteger(1, B64URL.decode(yStr)));
        return (ECPublicKey) KeyFactory.getInstance("EC").generatePublic(new ECPublicKeySpec(point, ecSpec));
    }

    /** Converts a JWS IEEE P1363 concatenated {@code r || s} ECDSA signature to ASN.1 DER for JCA. */
    static byte[] p1363ToDer(final byte[] raw, final int partLen) {
        if (raw == null || raw.length != partLen * 2) {
            return null;
        }
        final byte[] r = new BigInteger(1, raw, 0, partLen).toByteArray();
        final byte[] s = new BigInteger(1, raw, partLen, partLen).toByteArray();
        final int seqLen = 2 + r.length + 2 + s.length;
        final int headerLen = seqLen < 128 ? 2 : 3;
        final byte[] der = new byte[headerLen + seqLen];
        int p = 0;
        der[p++] = 0x30;
        if (seqLen < 128) {
            der[p++] = (byte) seqLen;
        } else {
            der[p++] = (byte) 0x81;
            der[p++] = (byte) seqLen;
        }
        der[p++] = 0x02;
        der[p++] = (byte) r.length;
        System.arraycopy(r, 0, der, p, r.length);
        p += r.length;
        der[p++] = 0x02;
        der[p++] = (byte) s.length;
        System.arraycopy(s, 0, der, p, s.length);
        return der;
    }

    private enum AlgSpec {
        RS256("RS256", "RSA", "SHA256withRSA", 0),
        RS384("RS384", "RSA", "SHA384withRSA", 0),
        RS512("RS512", "RSA", "SHA512withRSA", 0),
        ES256("ES256", "EC", "SHA256withECDSA", 32),
        ES384("ES384", "EC", "SHA384withECDSA", 48),
        ES512("ES512", "EC", "SHA512withECDSA", 66);

        final String jwsAlg;
        final String kty;
        final String jcaAlgorithm;
        final int ecdsaPartLength;

        AlgSpec(final String jwsAlg, final String kty, final String jcaAlgorithm, final int ecdsaPartLength) {
            this.jwsAlg = jwsAlg;
            this.kty = kty;
            this.jcaAlgorithm = jcaAlgorithm;
            this.ecdsaPartLength = ecdsaPartLength;
        }

        static AlgSpec of(final String alg) {
            if (alg == null) {
                return null;
            }
            return switch (alg) {
                case "RS256" -> RS256;
                case "RS384" -> RS384;
                case "RS512" -> RS512;
                case "ES256" -> ES256;
                case "ES384" -> ES384;
                case "ES512" -> ES512;
                default -> null;
            };
        }
    }

    private record JwkEntry(String kid, String kty, String alg, PublicKey key) {
        boolean matches(final String requestedKid, final AlgSpec spec) {
            if (!spec.kty.equals(kty)) {
                return false;
            }
            if (alg != null && !alg.equals(spec.jwsAlg)) {
                return false;
            }
            return requestedKid == null || requestedKid.equals(kid);
        }
    }

    private record CachedJwks(List<JwkEntry> keys, long expiresAtNanos) {
        List<JwkEntry> candidates(final String kid, final AlgSpec spec) {
            final List<JwkEntry> out = new ArrayList<>();
            for (final JwkEntry entry : keys) {
                if (entry.matches(kid, spec)) {
                    out.add(entry);
                }
            }
            return out;
        }
    }

    private static String asString(final Object v) {
        return v instanceof String s ? s : null;
    }

    private static Long asEpochSeconds(final Object v) {
        if (v instanceof Number n) {
            return n.longValue();
        }
        return null;
    }

    // ---- Minimal zero-reflection RFC 8259 JSON parser (GraalVM Native Image friendly) ----

    @SuppressWarnings("unchecked")
    static Map<String, Object> parseJsonObject(final String json) {
        final JsonParser p = new JsonParser(json);
        final Object parsed = p.parseValue();
        p.skipWs();
        if (p.pos != p.len || !(parsed instanceof Map<?, ?>)) {
            throw new IllegalArgumentException("Expected JSON object");
        }
        return (Map<String, Object>) parsed;
    }

    private static final class JsonParser {
        private final String s;
        private final int len;
        private int pos;

        JsonParser(final String s) {
            this.s = s;
            this.len = s.length();
        }

        void skipWs() {
            while (pos < len) {
                final char c = s.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        Object parseValue() {
            skipWs();
            if (pos >= len) {
                throw new IllegalArgumentException("Unexpected end of JSON");
            }
            return switch (s.charAt(pos)) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> parseLiteral("true", Boolean.TRUE);
                case 'f' -> parseLiteral("false", Boolean.FALSE);
                case 'n' -> parseLiteral("null", null);
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() {
            pos++; // '{'
            final Map<String, Object> map = new LinkedHashMap<>();
            skipWs();
            if (pos < len && s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWs();
                if (pos >= len || s.charAt(pos) != '"') {
                    throw new IllegalArgumentException("Expected JSON string key");
                }
                final String key = parseString();
                skipWs();
                if (pos >= len || s.charAt(pos) != ':') {
                    throw new IllegalArgumentException("Expected ':'");
                }
                pos++;
                map.put(key, parseValue());
                skipWs();
                if (pos >= len) {
                    throw new IllegalArgumentException("Unterminated JSON object");
                }
                final char sep = s.charAt(pos++);
                if (sep == '}') {
                    return map;
                }
                if (sep != ',') {
                    throw new IllegalArgumentException("Expected ',' or '}'");
                }
            }
        }

        private List<Object> parseArray() {
            pos++; // '['
            final List<Object> list = new ArrayList<>();
            skipWs();
            if (pos < len && s.charAt(pos) == ']') {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWs();
                if (pos >= len) {
                    throw new IllegalArgumentException("Unterminated JSON array");
                }
                final char sep = s.charAt(pos++);
                if (sep == ']') {
                    return list;
                }
                if (sep != ',') {
                    throw new IllegalArgumentException("Expected ',' or ']'");
                }
            }
        }

        private String parseString() {
            pos++; // opening '"'
            final StringBuilder sb = new StringBuilder();
            while (pos < len) {
                final char c = s.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= len) {
                        throw new IllegalArgumentException("Unterminated escape");
                    }
                    final char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > len) {
                                throw new IllegalArgumentException("Truncated unicode escape");
                            }
                            sb.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Invalid JSON escape: \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Object parseLiteral(final String literal, final Object value) {
            if (!s.regionMatches(pos, literal, 0, literal.length())) {
                throw new IllegalArgumentException("Invalid JSON token");
            }
            pos += literal.length();
            return value;
        }

        private Number parseNumber() {
            final int start = pos;
            if (pos < len && s.charAt(pos) == '-') {
                pos++;
            }
            boolean isFloat = false;
            while (pos < len) {
                final char c = s.charAt(pos);
                if (c >= '0' && c <= '9') {
                    pos++;
                } else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') {
                    isFloat = true;
                    pos++;
                } else {
                    break;
                }
            }
            if (pos == start) {
                throw new IllegalArgumentException("Invalid JSON number");
            }
            final String num = s.substring(start, pos);
            return isFloat ? Double.valueOf(num) : Long.valueOf(num);
        }
    }
}
