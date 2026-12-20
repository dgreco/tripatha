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
import java.util.List;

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
        final String key = props.sparql().apiKey();
        final byte[] expected = StringUtils.hasText(key) ? key.trim().getBytes(StandardCharsets.UTF_8) : null;
        return new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(final HttpServletRequest request, final HttpServletResponse response,
                    final FilterChain chain) throws ServletException, IOException {
                if (expected == null || "OPTIONS".equalsIgnoreCase(request.getMethod())) {
                    chain.doFilter(request, response);
                    return;
                }
                final String path = request.getRequestURI();
                if (!path.equals("/sparql") && !path.startsWith("/sparql/") && !path.startsWith("/admin/")) {
                    chain.doFilter(request, response);
                    return;
                }
                final String provided = extractKey(request);
                if (provided == null || !MessageDigest.isEqual(expected, provided.getBytes(StandardCharsets.UTF_8))) {
                    response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"Tripatha\"");
                    response.sendError(HttpServletResponse.SC_UNAUTHORIZED, "Missing or invalid API key");
                    return;
                }
                chain.doFilter(request, response);
            }
        };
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
