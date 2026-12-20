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

/**
 * Online hot-backup and backup-lifecycle endpoints ({@code POST /admin/backup} and
 * {@code GET /admin/backups}).
 *
 * <p>Disabled by default until {@code tripatha.sparql.backup-dir} is configured. Creates a
 * zero-downtime RocksDB {@code Checkpoint} directory under {@code backup-dir}, optionally prunes
 * oldest checkpoints beyond {@code tripatha.sparql.backup-retain}, and returns
 * {@code {"path":"...","elapsedMs":M,"pruned":K}}. Backends without local checkpoints return
 * {@code 501}.
 */
@RestController
public class AdminBackupController {
    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;
    private final MetricsCollector metrics;

    public AdminBackupController(final SparqlOperations operations, final RyaProperties props,
            final MetricsCollector metrics) {
        this.operations = operations;
        this.settings = props.sparql();
        this.metrics = metrics;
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
    public ResponseEntity<String> backup(@RequestParam(value = "name", required = false) final String name) throws IOException {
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
        try {
            supported = operations.backup(target);
        } catch (final IllegalArgumentException e) {
            metrics.backupFinished(false);
            throw new SparqlRequestException(HttpStatus.CONFLICT, e.getMessage());
        } catch (final RuntimeException e) {
            metrics.backupFinished(false);
            throw e;
        }
        if (!supported) {
            metrics.backupFinished(false);
            return ResponseEntity.status(HttpStatus.NOT_IMPLEMENTED)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Online checkpoint backup is not supported by this storage backend");
        }
        final int pruned = pruneOldBackups(baseDir, target);
        metrics.backupFinished(true);
        final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"path\":\"" + jsonEscape(target.toString()) + "\",\"elapsedMs\":" + elapsedMs
                        + ",\"pruned\":" + pruned + "}\n");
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
