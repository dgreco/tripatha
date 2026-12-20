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

import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.regex.Pattern;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Online hot-backup endpoint ({@code POST /admin/backup}).
 *
 * <p>Disabled by default until {@code tripatha.sparql.backup-dir} is configured. Creates a
 * zero-downtime RocksDB {@code Checkpoint} directory under {@code backup-dir} and returns
 * {@code {"path":"...","elapsedMs":M}}. Backends without local checkpoints return {@code 501}.
 */
@RestController
public class AdminBackupController {
    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);

    private final SparqlOperations operations;
    private final RyaProperties.Sparql settings;

    public AdminBackupController(final SparqlOperations operations, final RyaProperties props) {
        this.operations = operations;
        this.settings = props.sparql();
    }

    @PostMapping(path = "/admin/backup", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> backup(@RequestParam(value = "name", required = false) final String name) {
        if (!StringUtils.hasText(settings.backupDir())) {
            throw new SparqlRequestException(HttpStatus.FORBIDDEN,
                    "Online backup is disabled (configure tripatha.sparql.backup-dir)");
        }
        final String snapshotName = StringUtils.hasText(name) ? name.trim() : "backup-" + TS.format(Instant.now());
        if (!SAFE_NAME.matcher(snapshotName).matches() || snapshotName.contains("..")) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST,
                    "Backup name must match [A-Za-z0-9._-]{1,64} and must not contain '..'");
        }
        final Path baseDir = Path.of(settings.backupDir()).toAbsolutePath().normalize();
        final Path target = baseDir.resolve(snapshotName).normalize();
        if (!target.startsWith(baseDir) || target.equals(baseDir)) {
            throw new SparqlRequestException(HttpStatus.BAD_REQUEST, "Invalid backup target path");
        }
        final long t0 = System.nanoTime();
        final boolean supported;
        try {
            supported = operations.backup(target);
        } catch (final IllegalArgumentException e) {
            throw new SparqlRequestException(HttpStatus.CONFLICT, e.getMessage());
        }
        if (!supported) {
            return ResponseEntity.status(HttpStatus.NOT_IMPLEMENTED)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Online checkpoint backup is not supported by this storage backend");
        }
        final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
        final String escaped = target.toString().replace("\\", "\\\\").replace("\"", "\\\"");
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"path\":\"" + escaped + "\",\"elapsedMs\":" + elapsedMs + "}\n");
    }
}
