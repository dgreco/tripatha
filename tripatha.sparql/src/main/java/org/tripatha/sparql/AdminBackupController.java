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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Operational administration endpoints:
 * <ul>
 *   <li>{@code GET /admin/backups} and {@code POST /admin/backup}: online RocksDB hot-backup
 *       checkpoints with retention pruning (requires {@code tripatha.sparql.backup-dir}).</li>
 *   <li>{@code POST /admin/compact?wait=true|false}: triggers flush + major compaction across
 *       every existing store table via {@code TableAdmin.compact} (RocksDB, Accumulo, HBase).</li>
 * </ul>
 */
@RestController
public class AdminBackupController {
    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final MetricsCollector metrics;
    private final AuditLogger audit;

    public AdminBackupController(final SparqlOperations operations, final RyaProperties props,
            final MetricsCollector metrics, final AuditLogger audit) {
        this.operations = operations;
        this.settings = props.sparql();
        this.metrics = metrics;
        this.audit = audit;
    }

    @GetMapping(path = "/admin/backups", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> listBackups() throws IOException {
        final Path baseDir = configuredBaseDir();
        final List<BackupEntry> entries = collectBackups(baseDir);
        final StringBuilder json = new StringBuilder();
        json.append("{\"backupDir\":\"").append(jsonEscape(baseDir.toString()))
                .append("\",\"retain\":").append(settings.backupRetain())
                .append(",\"backups\":[");
        for (int i = 0; i < entries.size(); i++) {
            final BackupEntry e = entries.get(i);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"name\":\"").append(jsonEscape(e.name()))
                    .append("\",\"created\":\"").append(e.created().toString())
                    .append("\",\"sizeBytes\":").append(e.sizeBytes()).append('}');
        }
        json.append("]}\n");
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(json.toString());
    }

    @PostMapping(path = "/admin/backup", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> backup(final HttpServletRequest request,
            @RequestParam(value = "name", required = false) final String name) throws IOException {
        final Path baseDir = configuredBaseDir();
        final String snapshotName = StringUtils.hasText(name) ? name.trim() : "backup-" + TS.format(Instant.now());
        if (!SAFE_NAME.matcher(snapshotName).matches() || snapshotName.contains("..")) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                    "Backup name must match [A-Za-z0-9._-]{1,64} and must not contain '..'");
        }
        final Path target = baseDir.resolve(snapshotName).normalize();
        if (!target.startsWith(baseDir) || target.equals(baseDir)) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid backup target path");
        }
        final long t0 = System.nanoTime();
        final boolean supported;
        String status = "error";
        try {
            supported = operations.backup(target);
            if (!supported) {
                metrics.backupFinished(false);
                status = "unsupported";
                return ResponseEntity.status(HttpStatus.NOT_IMPLEMENTED)
                        .contentType(MediaType.TEXT_PLAIN)
                        .body("Online checkpoint backup is not supported by this storage backend");
            }
            final int pruned = pruneOldBackups(baseDir, target);
            metrics.backupFinished(true);
            status = "ok";
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"path\":\"" + jsonEscape(target.toString()) + "\",\"elapsedMs\":" + elapsedMs
                            + ",\"pruned\":" + pruned + "}\n");
        } catch (final IllegalArgumentException e) {
            metrics.backupFinished(false);
            throw new SparqlRequestException(HttpStatus.CONFLICT, e.getMessage());
        } catch (final RuntimeException e) {
            metrics.backupFinished(false);
            throw e;
        } finally {
            audit.record(request, "admin_backup", List.of(), status, null,
                    (System.nanoTime() - t0) / 1_000_000L, snapshotName);
        }
    }

    @PostMapping(path = "/admin/compact", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> compact(final HttpServletRequest request,
            @RequestParam(value = "wait", defaultValue = "true") final boolean wait) {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, settings);
        if (eff.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    settings.readOnly()
                            ? "This endpoint is configured as read-only (tripatha.sparql.read-only=true)"
                            : "This API key is configured as read-only");
        }
        final long t0 = System.nanoTime();
        String status = "error";
        List<String> tables = List.of();
        try {
            tables = operations.compact(wait);
            status = "ok";
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            final StringBuilder json = new StringBuilder();
            json.append("{\"tables\":[");
            for (int i = 0; i < tables.size(); i++) {
                if (i > 0) {
                    json.append(',');
                }
                json.append('"').append(jsonEscape(tables.get(i))).append('"');
            }
            json.append("],\"wait\":").append(wait).append(",\"elapsedMs\":").append(elapsedMs).append("}\n");
            return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(json.toString());
        } finally {
            audit.record(request, "admin_compact", List.of(), status, null,
                    (System.nanoTime() - t0) / 1_000_000L, "tables=" + tables.size() + " wait=" + wait);
        }
    }

    @GetMapping(path = "/admin/tx/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> txStatus() {
        final SparqlOperations.TxStatus st = operations.txStatus();
        final StringBuilder json = new StringBuilder();
        json.append("{\"enabled\":").append(st.enabled())
                .append(",\"journal\":").append(st.journal())
                .append(",\"locking\":\"").append(jsonEscape(st.locking()))
                .append("\",\"snapshots\":").append(st.snapshots())
                .append(",\"pending\":").append(st.pending())
                .append(",\"expired\":").append(st.expired())
                .append(",\"entries\":[");
        for (int i = 0; i < st.entries().size(); i++) {
            final var e = st.entries().get(i);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"txId\":\"").append(jsonEscape(e.txId()))
                    .append("\",\"createdAt\":\"").append(Instant.ofEpochMilli(e.createdAtMs()))
                    .append("\",\"leaseExpiresAt\":\"").append(Instant.ofEpochMilli(e.leaseExpiresAtMs()))
                    .append("\",\"operations\":").append(e.batch().entries().size()).append('}');
        }
        json.append("]}\n");
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(json.toString());
    }

    @PostMapping(path = "/admin/tx/recover", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> recoverTx(final HttpServletRequest request,
            @RequestParam(value = "expiredOnly", defaultValue = "true") final boolean expiredOnly) {
        final RyaProperties.Sparql eff = ApiKeyPrincipal.effectiveSettings(request, settings);
        if (eff.readOnly()) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    settings.readOnly()
                            ? "This endpoint is configured as read-only (tripatha.sparql.read-only=true)"
                            : "This API key is configured as read-only");
        }
        final long t0 = System.nanoTime();
        String status = "error";
        int recovered = 0;
        try {
            recovered = operations.recoverTransactions(expiredOnly);
            status = "ok";
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"recovered\":" + recovered + ",\"expiredOnly\":" + expiredOnly
                            + ",\"elapsedMs\":" + elapsedMs + "}\n");
        } finally {
            audit.record(request, "admin_tx_recover", List.of(), status, null,
                    (System.nanoTime() - t0) / 1_000_000L,
                    "recovered=" + recovered + " expiredOnly=" + expiredOnly);
        }
    }

    private Path configuredBaseDir() {
        if (!StringUtils.hasText(settings.backupDir())) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "Online backup is disabled (configure tripatha.sparql.backup-dir)");
        }
        return Path.of(settings.backupDir()).toAbsolutePath().normalize();
    }

    private int pruneOldBackups(final Path baseDir, final Path justCreated) throws IOException {
        final int retain = settings.backupRetain();
        if (retain <= 0 || !Files.isDirectory(baseDir)) {
            return 0;
        }
        final List<BackupEntry> entries = collectBackups(baseDir);
        if (entries.size() <= retain) {
            return 0;
        }
        int pruned = 0;
        for (int i = retain; i < entries.size(); i++) {
            final Path victim = entries.get(i).path();
            if (victim.equals(justCreated)) {
                continue;
            }
            deleteRecursively(victim);
            pruned++;
        }
        return pruned;
    }

    private static List<BackupEntry> collectBackups(final Path baseDir) throws IOException {
        if (!Files.isDirectory(baseDir)) {
            return List.of();
        }
        final List<BackupEntry> entries = new ArrayList<>();
        try (Stream<Path> children = Files.list(baseDir)) {
            for (final Path child : children.toList()) {
                if (!Files.isDirectory(child)) {
                    continue;
                }
                final Instant modified = Files.getLastModifiedTime(child).toInstant();
                entries.add(new BackupEntry(child.getFileName().toString(), child, modified, directorySize(child)));
            }
        }
        entries.sort(Comparator.comparing(BackupEntry::created).thenComparing(BackupEntry::name).reversed());
        return entries;
    }

    private static long directorySize(final Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            return walk.filter(Files::isRegularFile).mapToLong(p -> {
                try {
                    return Files.size(p);
                } catch (final IOException e) {
                    return 0L;
                }
            }).sum();
        }
    }

    private static void deleteRecursively(final Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            for (final Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    private static String jsonEscape(final String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private record BackupEntry(String name, Path path, Instant created, long sizeBytes) {
    }
}
