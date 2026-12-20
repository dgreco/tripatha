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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.ViewControllerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Production endpoint security &amp; CORS configuration:
 * <ul>
 *   <li>Optional API-key authentication ({@code tripatha.sparql.api-key}) enforcing
 *       {@code Authorization: Bearer <key>} or {@code X-API-Key: <key>} on {@code /sparql/**} and
 *       {@code /admin/**} with constant-time comparison.</li>
 *   <li>Optional CORS allowed origins ({@code tripatha.sparql.cors-allowed-origins}) for
 *       {@code /sparql/**} and {@code /metrics}.</li>
 * </ul>
 */
@Configuration
public class EndpointSecurityConfig {

    @Bean
    WebMvcConfigurer tripathaCorsConfigurer(final RyaProperties props) {
        final List<String> origins = props.sparql().corsAllowedOrigins();
        return new WebMvcConfigurer() {
            @Override
            public void addCorsMappings(final CorsRegistry registry) {
                if (!origins.isEmpty()) {
                    final String[] allowed = origins.toArray(String[]::new);
                    registry.addMapping("/sparql/**")
                            .allowedOrigins(allowed)
                            .allowedMethods("GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS")
                            .allowedHeaders("*")
                            .exposedHeaders("X-SHACL-Conforms", "X-Tripatha-Cache");
                    registry.addMapping("/metrics")
                            .allowedOrigins(allowed)
                            .allowedMethods("GET", "OPTIONS");
                }
            }

            @Override
            public void addViewControllers(final ViewControllerRegistry registry) {
                registry.addViewController("/docs").setViewName("forward:/docs.html");
            }
        };
    }

    @Bean
    OncePerRequestFilter tripathaApiKeyFilter(final RyaProperties props) {
        final List<KeyEntry> keys = new ArrayList<>();
        final String single = props.sparql().apiKey();
        if (StringUtils.hasText(single)) {
            keys.add(new KeyEntry(single.trim().getBytes(StandardCharsets.UTF_8), ApiKeyPrincipal.legacyKey()));
        }
        for (final Map.Entry<String, RyaProperties.ApiKey> e : props.sparql().apiKeys().entrySet()) {
            keys.add(new KeyEntry(
                    e.getValue().secret().trim().getBytes(StandardCharsets.UTF_8),
                    ApiKeyPrincipal.forTenant(e.getKey(), e.getValue())));
        }
        final RyaProperties.Jwt jwtCfg = props.sparql().jwt();
        final JwtAuthenticator jwtAuth = jwtCfg != null && jwtCfg.enabled()
                ? new JwtAuthenticator(jwtCfg, props.sparql().authorizations()) : null;
        return new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(final HttpServletRequest request, final HttpServletResponse response,
                    final FilterChain chain) throws ServletException, IOException {
                if ((keys.isEmpty() && jwtAuth == null) || "OPTIONS".equalsIgnoreCase(request.getMethod())) {
                    chain.doFilter(request, response);
                    return;
                }
                final String path = request.getRequestURI();
                final boolean isAdmin = path.startsWith("/admin/");
                if (!path.equals("/sparql") && !path.startsWith("/sparql/") && !isAdmin) {
                    chain.doFilter(request, response);
                    return;
                }
                final String provided = extractKey(request);
                ApiKeyPrincipal matched = null;
                if (provided != null) {
                    if (jwtAuth != null && JwtAuthenticator.looksLikeJwt(provided)) {
                        matched = jwtAuth.authenticate(provided);
                    }
                    if (matched == null && !keys.isEmpty()) {
                        final byte[] candidate = provided.getBytes(StandardCharsets.UTF_8);
                        // Always compare against every configured key in constant time to avoid timing leaks.
                        for (final KeyEntry entry : keys) {
                            if (MessageDigest.isEqual(entry.secretBytes(), candidate) && matched == null) {
                                matched = entry.principal();
                            }
                        }
                    }
                }
                if (matched == null) {
                    response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"Tripatha\"");
                    response.sendError(HttpServletResponse.SC_UNAUTHORIZED, "Missing or invalid credentials");
                    return;
                }
                if (isAdmin && !matched.allowAdmin()) {
                    response.sendError(HttpServletResponse.SC_FORBIDDEN,
                            "Principal '" + matched.name() + "' is not authorized for /admin/** operations");
                    return;
                }
                request.setAttribute(ApiKeyPrincipal.REQUEST_ATTR, matched);
                chain.doFilter(request, response);
            }
        };
    }

    private record KeyEntry(byte[] secretBytes, ApiKeyPrincipal principal) {
    }

    private static String extractKey(final HttpServletRequest request) {
        final String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return auth.substring(7).trim();
        }
        final String header = request.getHeader("X-API-Key");
        return header == null ? null : header.trim();
    }
}
