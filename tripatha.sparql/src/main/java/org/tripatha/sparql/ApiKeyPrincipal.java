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

import java.util.List;

import org.springframework.util.StringUtils;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Authenticated caller identity resolved by {@link EndpointSecurityConfig} when
 * {@code tripatha.sparql.api-key} or multi-tenant {@code tripatha.sparql.api-keys.*} is configured.
 *
 * <p>Narrows the endpoint's base {@link RyaProperties.Sparql} settings to the tenant's cell-level
 * visibility authorizations, default write visibility label, read-only role, and admin permission.
 */
public record ApiKeyPrincipal(
        String name,
        List<String> authorizations,
        String defaultVisibility,
        boolean readOnly,
        boolean allowRequestVisibility,
        boolean allowAdmin,
        boolean inheritBaseSettings) {

    static final String REQUEST_ATTR = ApiKeyPrincipal.class.getName();

    public ApiKeyPrincipal {
        authorizations = authorizations == null ? List.of() : List.copyOf(authorizations);
        defaultVisibility = defaultVisibility == null ? "" : defaultVisibility;
    }

    /** Legacy single-key principal: inherits all base endpoint settings including admin access. */
    static ApiKeyPrincipal legacyKey() {
        return new ApiKeyPrincipal("default", List.of(), "", false, false, true, true);
    }

    /** Named multi-tenant API key principal with explicit per-tenant authorization and role bounds. */
    static ApiKeyPrincipal forTenant(final String name, final RyaProperties.ApiKey spec) {
        return new ApiKeyPrincipal(
                name,
                spec.authorizations(),
                spec.defaultVisibility(),
                spec.readOnly(),
                spec.allowRequestVisibility(),
                spec.allowAdmin(),
                false);
    }

    /** Returns the principal resolved for {@code request}, or {@code null} when unauthenticated mode is active. */
    static ApiKeyPrincipal from(final HttpServletRequest request) {
        if (request == null) {
            return null;
        }
        final Object attr = request.getAttribute(REQUEST_ATTR);
        return attr instanceof ApiKeyPrincipal p ? p : null;
    }

    /** Returns the caller name for audit logs ({@code "anonymous"} when API keys are disabled). */
    static String principalName(final HttpServletRequest request) {
        final ApiKeyPrincipal p = from(request);
        return p == null ? "anonymous" : p.name();
    }

    /**
     * Computes effective SPARQL settings for this request by narrowing {@code base} with the
     * authenticated tenant principal (if any). Global {@code read-only=true} is never relaxed.
     */
    static RyaProperties.Sparql effectiveSettings(final HttpServletRequest request,
            final RyaProperties.Sparql base) {
        final ApiKeyPrincipal p = from(request);
        if (p == null || p.inheritBaseSettings()) {
            return base;
        }
        final String effectiveVisibility = StringUtils.hasText(p.defaultVisibility())
                ? p.defaultVisibility()
                : base.defaultVisibility();
        return new RyaProperties.Sparql(
                p.authorizations(),
                effectiveVisibility,
                p.allowRequestVisibility(),
                base.queryTimeout(),
                base.maxQueryTimeout(),
                base.allowTrace(),
                base.readOnly() || p.readOnly(),
                "",
                java.util.Map.of(),
                base.corsAllowedOrigins(),
                base.backupDir(),
                base.backupRetain(),
                base.maxConcurrentQueries(),
                base.slowQueryThreshold(),
                base.resultCacheMb(),
                base.allowFederation(),
                base.federationAllowedHosts(),
                base.auditLog(),
                base.uiExamples(),
                base.jwt());
    }
}
