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

/* The Tripatha query page: YASGUI on this server's /sparql endpoint, with authorizations. */
(function () {
    "use strict";

    const PREFIXES = [
        "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>",
        "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>",
        "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>",
        "PREFIX text: <urn:tripatha:text#>",
        "PREFIX geo: <http://www.opengis.net/ont/geosparql#>",
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>",
        "PREFIX uom: <http://www.opengis.net/def/uom/OGC/1.0/>",
        "PREFIX stats: <urn:tripatha:stats#>",
    ].join("\n") + "\n\n";

    const FIRST_QUERY = "SELECT * WHERE {\n  ?s ?p ?o\n}\nLIMIT 100\n";

    // ---- request settings, remembered by the browser ----
    // Authorizations are sent as auths=, which can only narrow what the server allows.
    // The timeout is sent as timeout= (seconds), which the server caps.

    function rememberedInput(id, key) {
        const input = document.getElementById(id);
        try {
            input.value = window.localStorage.getItem(key) || "";
        } catch (e) {
            // Storage can be unavailable (private windows); the field simply starts empty.
        }
        input.addEventListener("change", () => {
            try {
                window.localStorage.setItem(key, input.value.trim());
            } catch (e) {
                // Not remembered, but still used for this page.
            }
        });
        return input;
    }

    const authsInput = rememberedInput("tripatha-auths", "tripatha.auths");
    const timeoutInput = rememberedInput("tripatha-timeout", "tripatha.timeout");
    const apiKeyInput = document.getElementById("tripatha-apikey");
    if (apiKeyInput) {
        try {
            const savedKey = window.sessionStorage.getItem("tripatha.apikey");
            if (savedKey) {
                apiKeyInput.value = savedKey;
            }
        } catch (e) {
            // Session storage unavailable.
        }
        apiKeyInput.addEventListener("change", () => {
            try {
                const v = apiKeyInput.value.trim();
                if (v) {
                    window.sessionStorage.setItem("tripatha.apikey", v);
                } else {
                    window.sessionStorage.removeItem("tripatha.apikey");
                }
            } catch (e) {
                // Ignored.
            }
        });
    }
    function currentApiKey() {
        return apiKeyInput ? apiKeyInput.value.trim() : "";
    }

    // The Trace switch: when on, the trace panel (or its tab) is shown on the right, and each
    // query streams its storage operations to it.
    const traceInput = document.getElementById("tripatha-trace-on");
    try {
        traceInput.checked = window.localStorage.getItem("tripatha.trace") === "on";
    } catch (e) {
        // Starts off.
    }
    window.RyaTrace.setEnabled(traceInput.checked);
    traceInput.addEventListener("change", () => {
        try {
            window.localStorage.setItem("tripatha.trace", traceInput.checked ? "on" : "off");
        } catch (e) {
            // Not remembered.
        }
        window.RyaTrace.setEnabled(traceInput.checked);
    });

    function requestArgs() {
        const args = [];
        const labels = authsInput.value.split(",").map((s) => s.trim()).filter(Boolean);
        if (labels.length) {
            args.push({ name: "auths", value: labels.join(",") });
        }
        const timeout = timeoutInput.value.trim();
        if (/^[1-9][0-9]*$/.test(timeout)) {
            args.push({ name: "timeout", value: timeout });
        }
        return args;
    }

    // ---- YASGUI ----

    Yasgui.Yasr.defaults.pluginOrder = ["table", "Graph", "Map", "Chart", "response"];
    Yasgui.Yasr.defaults.prefixes = {
        rdf: "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
        rdfs: "http://www.w3.org/2000/01/rdf-schema#",
        xsd: "http://www.w3.org/2001/XMLSchema#",
        geo: "http://www.opengis.net/ont/geosparql#",
    };

    const endpoint = new URL("sparql", window.location.href).href;
    const yasgui = new Yasgui(document.getElementById("yasgui"), {
        requestConfig: { endpoint: endpoint, method: "POST" },
        copyEndpointOnNewTab: false,
        persistenceId: "Tripatha",
        yasqe: { value: PREFIXES + FIRST_QUERY },
    });
    window.ryaYasgui = yasgui;

    /** Queries whose graph results turned out to hold RDF 1.2 values. */
    const modernGraphQueries = new Set();

    // Fired synchronously before the request is built: put the current authorizations, timeout
    // and trace id on the tab, keeping any other request arguments set in the tab's settings.
    // A query run without the trace drops the tab's old trace, which no longer matches its results.
    yasgui.on("queryBefore", (instance, tab) => {
        const current = tab.getRequestConfig().args;
        const others = (Array.isArray(current) ? current : [])
            .filter((a) => a.name !== "auths" && a.name !== "timeout" && a.name !== "trace");
        const args = others.concat(requestArgs());
        if (traceInput.checked) {
            args.push({ name: "trace", value: window.RyaTrace.begin(tab.getId()) });
        } else {
            window.RyaTrace.drop(tab.getId());
        }
        // Graph results are asked in Turtle, unless they hold RDF 1.2 values: those the page reads
        // itself, from N-Triples (see tripatha-sparql12.js). Set on every request, so that tabs
        // remembered from an earlier version follow too.
        const query = tab.getYasqe() ? tab.getYasqe().getValue() : "";
        const modern = modernGraphQueries.has(query) || window.RyaSparql12.scan(query).modern;
        const headers = Object.assign({}, tab.getRequestConfig().headers || {});
        const apiKey = currentApiKey();
        if (apiKey) {
            headers["X-API-Key"] = apiKey;
        } else {
            delete headers["X-API-Key"];
        }
        tab.setRequestConfig({
            args: args,
            headers: headers,
            acceptHeaderGraph: modern ? window.RyaSparql12.GRAPH_RESULTS : "text/turtle",
        });
    });

    // A SPARQL 1.1 query can still return RDF 1.2 values. Its Turtle can't be shown, so the query
    // is remembered and run once more, in N-Triples. Fired before the tab holds the response.
    const cacheBadge = document.getElementById("tripatha-cache-badge");
    function updateCacheBadge(tab) {
        if (!cacheBadge) return;
        let hdr = null;
        try {
            const res = tab && tab.getYasr && tab.getYasr() && tab.getYasr().results;
            const raw = res && res.getResponse ? res.getResponse() : (res && res.response);
            const headers = raw && raw.headers;
            if (headers) {
                hdr = typeof headers.get === "function"
                    ? headers.get("x-tripatha-cache")
                    : (headers["x-tripatha-cache"] || headers["X-Tripatha-Cache"]);
            }
        } catch (e) {
            // Ignored.
        }
        if (hdr === "HIT" || hdr === "MISS") {
            cacheBadge.hidden = false;
            cacheBadge.textContent = "Cache: " + hdr;
            cacheBadge.className = "tripatha-cache-badge " + (hdr === "HIT" ? "tripatha-cache-hit" : "tripatha-cache-miss");
        } else {
            cacheBadge.hidden = true;
        }
    }

    yasgui.on("queryResponse", (instance, tab) => {
        window.setTimeout(() => {
            updateCacheBadge(tab);
            const results = tab.getYasr() && tab.getYasr().results;
            const query = tab.getYasqe() ? tab.getYasqe().getValue() : "";
            if (results && !modernGraphQueries.has(query)
                    && window.RyaSparql12.isModernTurtle(results.getContentType(), results.getData())) {
                modernGraphQueries.add(query);
                tab.query().catch(() => {});
            }
        }, 0);
    });

    // Each tab keeps its own trace, and the panel shows the selected tab's. YASGUI fires
    // "tabSelect" before it records the new selection, and a tab opened by addTab (the
    // + button) is selected after "tabAdd" without any "tabSelect", so the panel
    // catches up once YASGUI is done.
    function showSelectedTrace() {
        const tab = yasgui.getTab();
        window.RyaTrace.show(tab ? tab.getId() : null);
    }
    function showSelectedTraceSoon() {
        window.setTimeout(showSelectedTrace, 0);
    }
    yasgui.on("tabSelect", showSelectedTraceSoon);
    yasgui.on("tabAdd", showSelectedTraceSoon);
    yasgui.on("tabClose", (instance, tab) => {
        window.RyaTrace.drop(tab.getId());
        showSelectedTraceSoon();
    });
    showSelectedTrace();

    // ---- Load RDF dialog ----

    const uploadDialog = document.getElementById("tripatha-upload-dialog");
    const uploadOpen = document.getElementById("tripatha-load-open");
    const uploadClose = document.getElementById("tripatha-upload-close");
    const uploadCancel = document.getElementById("tripatha-upload-cancel");
    const uploadForm = document.getElementById("tripatha-upload-form");
    const uploadFile = document.getElementById("tripatha-upload-file");
    const uploadFormat = document.getElementById("tripatha-upload-format");
    const uploadGraph = document.getElementById("tripatha-upload-graph");
    const uploadMode = document.getElementById("tripatha-upload-mode");
    const uploadSubmit = document.getElementById("tripatha-upload-submit");
    const uploadStatus = document.getElementById("tripatha-upload-status");

    const EXT_MIME = {
        ".nt": "application/n-triples",
        ".nq": "application/n-quads",
        ".ttl": "text/turtle",
        ".trig": "application/trig",
        ".rdf": "application/rdf+xml",
        ".xml": "application/rdf+xml",
        ".jsonld": "application/ld+json",
    };

    function detectFormat(filename) {
        const lower = (filename || "").toLowerCase();
        const gzip = lower.endsWith(".gz");
        const base = gzip ? lower.slice(0, -3) : lower;
        const dot = base.lastIndexOf(".");
        const ext = dot >= 0 ? base.slice(dot) : "";
        return { mime: EXT_MIME[ext] || null, gzip: gzip };
    }

    if (uploadDialog && uploadOpen) {
        const closeDialog = () => uploadDialog.close();
        uploadOpen.addEventListener("click", () => {
            uploadStatus.textContent = "";
            uploadStatus.className = "tripatha-upload-status";
            uploadDialog.showModal();
        });
        uploadClose.addEventListener("click", closeDialog);
        uploadCancel.addEventListener("click", closeDialog);
        uploadFile.addEventListener("change", () => {
            const file = uploadFile.files && uploadFile.files[0];
            if (!file) return;
            const info = detectFormat(file.name);
            if (info.mime) {
                uploadFormat.value = info.mime;
            }
        });
        uploadForm.addEventListener("submit", async (ev) => {
            ev.preventDefault();
            const file = uploadFile.files && uploadFile.files[0];
            if (!file) return;
            const info = detectFormat(file.name);
            const mime = uploadFormat.value;
            const graph = uploadGraph.value.trim();
            const replace = uploadMode.value === "replace";
            let url;
            let method;
            if (replace) {
                method = "PUT";
                url = new URL("sparql/graph-store", window.location.href);
                if (graph) {
                    url.searchParams.set("graph", graph);
                } else {
                    url.searchParams.set("default", "");
                }
            } else {
                method = "POST";
                url = new URL("sparql/data", window.location.href);
                if (graph) {
                    url.searchParams.set("graph", graph);
                }
            }
            const headers = { "Content-Type": mime };
            if (info.gzip) {
                headers["Content-Encoding"] = "gzip";
            }
            const apiKey = currentApiKey();
            if (apiKey) {
                headers["X-API-Key"] = apiKey;
            }
            uploadSubmit.disabled = true;
            uploadStatus.className = "tripatha-upload-status";
            uploadStatus.textContent = "Uploading " + file.name + "…";
            try {
                const resp = await window.fetch(url.href, { method: method, headers: headers, body: file });
                const text = await resp.text();
                if (!resp.ok) {
                    uploadStatus.className = "tripatha-upload-status tripatha-upload-error";
                    uploadStatus.textContent = "HTTP " + resp.status + ": " + text.trim();
                    return;
                }
                const data = JSON.parse(text);
                const count = Number(data.statements || 0).toLocaleString();
                const ms = Number(data.elapsedMs || 0).toLocaleString();
                uploadStatus.className = "tripatha-upload-status tripatha-upload-ok";
                uploadStatus.textContent = "Loaded " + count + " statements in " + ms + " ms.";
            } catch (err) {
                uploadStatus.className = "tripatha-upload-status tripatha-upload-error";
                uploadStatus.textContent = "Upload failed: " + (err && err.message ? err.message : String(err));
            } finally {
                uploadSubmit.disabled = false;
            }
        });
    }

    // ---- Validate SHACL dialog ----

    const shaclDialog = document.getElementById("tripatha-shacl-dialog");
    const shaclOpen = document.getElementById("tripatha-shacl-open");
    const shaclClose = document.getElementById("tripatha-shacl-close");
    const shaclCancel = document.getElementById("tripatha-shacl-cancel");
    const shaclForm = document.getElementById("tripatha-shacl-form");
    const shaclShapes = document.getElementById("tripatha-shacl-shapes");
    const shaclFormat = document.getElementById("tripatha-shacl-format");
    const shaclGraph = document.getElementById("tripatha-shacl-graph");
    const shaclSubmit = document.getElementById("tripatha-shacl-submit");
    const shaclStatus = document.getElementById("tripatha-shacl-status");
    const shaclReport = document.getElementById("tripatha-shacl-report");

    if (shaclDialog && shaclOpen) {
        const closeShacl = () => shaclDialog.close();
        shaclOpen.addEventListener("click", () => {
            shaclStatus.textContent = "";
            shaclStatus.className = "tripatha-upload-status";
            shaclReport.hidden = true;
            shaclReport.textContent = "";
            shaclDialog.showModal();
        });
        shaclClose.addEventListener("click", closeShacl);
        shaclCancel.addEventListener("click", closeShacl);
        shaclForm.addEventListener("submit", async (ev) => {
            ev.preventDefault();
            const shapes = shaclShapes.value.trim();
            if (!shapes) {
                shaclStatus.className = "tripatha-upload-status tripatha-upload-error";
                shaclStatus.textContent = "Paste a SHACL shapes graph first.";
                return;
            }
            const url = new URL("sparql/validate", window.location.href);
            const graph = shaclGraph.value.trim();
            if (graph) {
                url.searchParams.set("graph", graph);
            }
            const labels = authsInput.value.split(",").map((s) => s.trim()).filter(Boolean);
            if (labels.length) {
                url.searchParams.set("auths", labels.join(","));
            }
            const headers = {
                "Content-Type": shaclFormat.value,
                "Accept": "text/turtle",
            };
            const apiKey = currentApiKey();
            if (apiKey) {
                headers["X-API-Key"] = apiKey;
            }
            shaclSubmit.disabled = true;
            shaclStatus.className = "tripatha-upload-status";
            shaclStatus.textContent = "Validating…";
            shaclReport.hidden = true;
            try {
                const resp = await window.fetch(url.href, { method: "POST", headers: headers, body: shapes });
                const text = await resp.text();
                if (!resp.ok) {
                    shaclStatus.className = "tripatha-upload-status tripatha-upload-error";
                    shaclStatus.textContent = "HTTP " + resp.status + ": " + text.trim();
                    return;
                }
                const conforms = resp.headers.get("X-SHACL-Conforms") === "true";
                shaclStatus.className = "tripatha-upload-status " + (conforms ? "tripatha-upload-ok" : "tripatha-upload-error");
                shaclStatus.textContent = conforms ? "Conforms: true (no violations)." : "Conforms: false (violations found).";
                shaclReport.textContent = text.trim();
                shaclReport.hidden = false;
            } catch (err) {
                shaclStatus.className = "tripatha-upload-status tripatha-upload-error";
                shaclStatus.textContent = "Validation failed: " + (err && err.message ? err.message : String(err));
            } finally {
                shaclSubmit.disabled = false;
            }
        });
    }

    // ---- Query Plan Explain dialog (POST /sparql/explain) ----

    const explainDialog = document.getElementById("tripatha-explain-dialog");
    const explainOpen = document.getElementById("tripatha-explain-open");
    const explainClose = document.getElementById("tripatha-explain-close");
    const explainCancel = document.getElementById("tripatha-explain-cancel");
    const explainCopy = document.getElementById("tripatha-explain-copy");
    const explainStatus = document.getElementById("tripatha-explain-status");
    const explainPlan = document.getElementById("tripatha-explain-plan");

    if (explainDialog && explainOpen) {
        const closeExplain = () => {
            if (explainDialog.open) {
                explainDialog.close();
            }
        };
        explainClose.addEventListener("click", closeExplain);
        explainCancel.addEventListener("click", closeExplain);
        explainCopy.addEventListener("click", () => {
            if (explainPlan.textContent && navigator.clipboard) {
                navigator.clipboard.writeText(explainPlan.textContent).then(() => {
                    explainStatus.textContent = "Plan copied to clipboard.";
                }).catch(() => {});
            }
        });
        explainOpen.addEventListener("click", async () => {
            const tab = yasgui.getTab();
            const query = tab && tab.getYasqe() ? tab.getYasqe().getValue().trim() : "";
            explainPlan.hidden = true;
            explainPlan.textContent = "";
            if (!query) {
                explainStatus.className = "tripatha-upload-status tripatha-upload-error";
                explainStatus.textContent = "Enter a SPARQL query in the active tab first.";
                explainDialog.showModal();
                return;
            }
            explainStatus.className = "tripatha-upload-status";
            explainStatus.textContent = "Planning query…";
            explainDialog.showModal();
            const url = new URL("sparql/explain", window.location.href);
            const labels = authsInput.value.split(",").map((s) => s.trim()).filter(Boolean);
            if (labels.length) {
                url.searchParams.set("auths", labels.join(","));
            }
            const headers = {
                "Content-Type": "application/sparql-query",
                "Accept": "text/plain",
            };
            const apiKey = currentApiKey();
            if (apiKey) {
                headers["X-API-Key"] = apiKey;
            }
            try {
                const t0 = performance.now();
                const resp = await window.fetch(url.href, { method: "POST", headers: headers, body: query });
                const text = await resp.text();
                if (!resp.ok) {
                    explainStatus.className = "tripatha-upload-status tripatha-upload-error";
                    explainStatus.textContent = "HTTP " + resp.status + ": " + text.trim();
                    return;
                }
                const ms = Math.round(performance.now() - t0);
                explainStatus.className = "tripatha-upload-status tripatha-upload-ok";
                explainStatus.textContent = "Optimized plan computed in " + ms + " ms (no data scanned).";
                explainPlan.textContent = text.trim();
                explainPlan.hidden = false;
            } catch (err) {
                explainStatus.className = "tripatha-upload-status tripatha-upload-error";
                explainStatus.textContent = "Explain failed: " + (err && err.message ? err.message : String(err));
            }
        });
    }

    // ---- Online Backups dialog (GET /admin/backups & POST /admin/backup) ----

    const backupDialog = document.getElementById("tripatha-backup-dialog");
    const backupOpen = document.getElementById("tripatha-backup-open");
    const backupClose = document.getElementById("tripatha-backup-close");
    const backupCancel = document.getElementById("tripatha-backup-cancel");
    const backupRefresh = document.getElementById("tripatha-backup-refresh");
    const backupForm = document.getElementById("tripatha-backup-form");
    const backupName = document.getElementById("tripatha-backup-name");
    const backupMeta = document.getElementById("tripatha-backup-meta");
    const backupStatus = document.getElementById("tripatha-backup-status");
    const backupTable = document.getElementById("tripatha-backup-table");
    const backupRows = document.getElementById("tripatha-backup-rows");
    const backupSubmit = document.getElementById("tripatha-backup-submit");

    function formatBytes(n) {
        const bytes = Number(n || 0);
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KiB";
        if (bytes < 1024 * 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(1) + " MiB";
        return (bytes / (1024 * 1024 * 1024)).toFixed(2) + " GiB";
    }

    if (backupDialog && backupOpen) {
        const closeBackup = () => {
            if (backupDialog.open) backupDialog.close();
        };
        async function loadBackups() {
            backupStatus.className = "tripatha-upload-status";
            backupStatus.textContent = "Loading checkpoints…";
            backupTable.hidden = true;
            backupRows.textContent = "";
            const headers = { "Accept": "application/json" };
            const apiKey = currentApiKey();
            if (apiKey) headers["X-API-Key"] = apiKey;
            try {
                const resp = await window.fetch(new URL("admin/backups", window.location.href).href, { headers });
                const text = await resp.text();
                if (!resp.ok) {
                    backupMeta.textContent = "Unavailable";
                    backupStatus.className = "tripatha-upload-status tripatha-upload-error";
                    backupStatus.textContent = "HTTP " + resp.status + ": " + text.trim();
                    return;
                }
                const data = JSON.parse(text);
                const retain = Number(data.retain || 0);
                backupMeta.textContent = (data.backupDir || "") + " (retain: " + (retain > 0 ? retain : "all") + ")";
                const list = Array.isArray(data.backups) ? data.backups : [];
                if (list.length === 0) {
                    backupStatus.className = "tripatha-upload-status";
                    backupStatus.textContent = "No checkpoints created yet.";
                    return;
                }
                list.forEach((entry) => {
                    const tr = document.createElement("tr");
                    const tdName = document.createElement("td");
                    tdName.textContent = entry.name || "";
                    const tdCreated = document.createElement("td");
                    tdCreated.textContent = entry.created || "";
                    const tdSize = document.createElement("td");
                    tdSize.textContent = formatBytes(entry.sizeBytes);
                    tr.append(tdName, tdCreated, tdSize);
                    backupRows.appendChild(tr);
                });
                backupTable.hidden = false;
                backupStatus.className = "tripatha-upload-status tripatha-upload-ok";
                backupStatus.textContent = list.length + " checkpoint" + (list.length === 1 ? "" : "s") + " available.";
            } catch (err) {
                backupStatus.className = "tripatha-upload-status tripatha-upload-error";
                backupStatus.textContent = "Failed to list backups: " + (err && err.message ? err.message : String(err));
            }
        }
        backupOpen.addEventListener("click", () => {
            backupName.value = "";
            backupDialog.showModal();
            loadBackups();
        });
        backupClose.addEventListener("click", closeBackup);
        backupCancel.addEventListener("click", closeBackup);
        backupRefresh.addEventListener("click", loadBackups);
        backupForm.addEventListener("submit", async (ev) => {
            ev.preventDefault();
            const url = new URL("admin/backup", window.location.href);
            const name = backupName.value.trim();
            if (name) url.searchParams.set("name", name);
            const headers = { "Accept": "application/json" };
            const apiKey = currentApiKey();
            if (apiKey) headers["X-API-Key"] = apiKey;
            backupSubmit.disabled = true;
            backupStatus.className = "tripatha-upload-status";
            backupStatus.textContent = "Creating online checkpoint…";
            try {
                const resp = await window.fetch(url.href, { method: "POST", headers });
                const text = await resp.text();
                if (!resp.ok) {
                    backupStatus.className = "tripatha-upload-status tripatha-upload-error";
                    backupStatus.textContent = "HTTP " + resp.status + ": " + text.trim();
                    return;
                }
                const data = JSON.parse(text);
                backupName.value = "";
                await loadBackups();
                backupStatus.className = "tripatha-upload-status tripatha-upload-ok";
                backupStatus.textContent = "Checkpoint created in " + Number(data.elapsedMs || 0) + " ms"
                    + (data.pruned ? " (pruned " + data.pruned + " old)." : ".");
            } catch (err) {
                backupStatus.className = "tripatha-upload-status tripatha-upload-error";
                backupStatus.textContent = "Backup failed: " + (err && err.message ? err.message : String(err));
            } finally {
                backupSubmit.disabled = false;
            }
        });
    }

    // ---- Server version badge (GET /ui/config) ----

    const versionBadge = document.getElementById("tripatha-version");
    if (versionBadge) {
        window.fetch(new URL("ui/config", window.location.href).href, { headers: { "Accept": "application/json" } })
            .then((r) => (r.ok ? r.json() : null))
            .then((cfg) => {
                if (cfg && cfg.version) {
                    versionBadge.textContent = "v" + cfg.version;
                    versionBadge.hidden = false;
                }
            })
            .catch(() => {});
    }

    // ---- SPARQL Formatter (button + Ctrl/Cmd+Shift+F) ----

    const formatBtn = document.getElementById("tripatha-format-btn");
    function formatActiveTab() {
        const tab = yasgui.getTab();
        if (!tab || !tab.yasqe || !window.TripathaFormat) return;
        const raw = tab.yasqe.getValue();
        const formatted = window.TripathaFormat.formatSparql(raw);
        if (formatted !== raw) {
            tab.yasqe.setValue(formatted);
        }
    }
    if (formatBtn) {
        formatBtn.addEventListener("click", formatActiveTab);
    }
    document.addEventListener("keydown", (ev) => {
        if ((ev.metaKey || ev.ctrlKey) && ev.shiftKey && (ev.key === "F" || ev.key === "f")) {
            ev.preventDefault();
            formatActiveTab();
        }
    });

    // ---- Built-in Sample Dataset Loader ----

    const sampleBtn = document.getElementById("tripatha-sample-load");
    const SAMPLE_TTL = [
        "@prefix ex: <http://example.org/kg/> .",
        "@prefix schema: <https://schema.org/> .",
        "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .",
        "@prefix geo: <http://www.opengis.net/ont/geosparql#> .",
        "",
        'ex:Sector a rdfs:Class ; rdfs:label "Sector" .',
        'ex:Sector_Software rdfs:subClassOf ex:Sector ; rdfs:label "Software" .',
        'ex:Sector_AI rdfs:subClassOf ex:Sector_Software ; rdfs:label "AI" .',
        'ex:Sector_Databases rdfs:subClassOf ex:Sector_Software ; rdfs:label "Databases" .',
        'ex:Sector_Energy rdfs:subClassOf ex:Sector ; rdfs:label "Energy" .',
        'ex:Sector_Solar rdfs:subClassOf ex:Sector_Energy ; rdfs:label "Solar" .',
        "",
        'ex:City_Rome a schema:City ; rdfs:label "Rome" ; schema:addressCountry "Italy" ; geo:asWKT "POINT(12.4964 41.9028)"^^geo:wktLiteral .',
        'ex:City_London a schema:City ; rdfs:label "London" ; schema:addressCountry "UK" ; geo:asWKT "POINT(-0.1276 51.5072)"^^geo:wktLiteral .',
        'ex:City_Paris a schema:City ; rdfs:label "Paris" ; schema:addressCountry "France" ; geo:asWKT "POINT(2.3522 48.8566)"^^geo:wktLiteral .',
        'ex:City_Berlin a schema:City ; rdfs:label "Berlin" ; schema:addressCountry "Germany" ; geo:asWKT "POINT(13.4050 52.5200)"^^geo:wktLiteral .',
        'ex:City_SanFrancisco a schema:City ; rdfs:label "San Francisco" ; schema:addressCountry "USA" ; geo:asWKT "POINT(-122.4194 37.7749)"^^geo:wktLiteral .',
        'ex:City_Tokyo a schema:City ; rdfs:label "Tokyo" ; schema:addressCountry "Japan" ; geo:asWKT "POINT(139.6917 35.6895)"^^geo:wktLiteral .',
        "",
        'ex:Company_1 a schema:Organization ; rdfs:label "Tripatha Labs" ; ex:sector ex:Sector_Databases ; schema:location ex:City_Rome ; ex:revenueMillions "120"^^xsd:integer .',
        'ex:Company_2 a schema:Organization ; rdfs:label "NeuralGraph AI" ; ex:sector ex:Sector_AI ; schema:location ex:City_London ; ex:revenueMillions "340"^^xsd:integer .',
        'ex:Company_3 a schema:Organization ; rdfs:label "Helios Solar" ; ex:sector ex:Sector_Solar ; schema:location ex:City_Berlin ; ex:revenueMillions "510"^^xsd:integer .',
        'ex:Company_4 a schema:Organization ; rdfs:label "Lumiere Systems" ; ex:sector ex:Sector_AI ; schema:location ex:City_Paris ; ex:revenueMillions "210"^^xsd:integer .',
        'ex:Company_5 a schema:Organization ; rdfs:label "BayScale DB" ; ex:sector ex:Sector_Databases ; schema:location ex:City_SanFrancisco ; ex:revenueMillions "890"^^xsd:integer .',
        'ex:Company_6 a schema:Organization ; rdfs:label "Kibo Robotics" ; ex:sector ex:Sector_AI ; schema:location ex:City_Tokyo ; ex:revenueMillions "430"^^xsd:integer .'
    ].join("\n") + "\n";

    const SAMPLE_QUERY = [
        "PREFIX schema: <https://schema.org/>",
        "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>",
        "PREFIX geo: <http://www.opengis.net/ont/geosparql#>",
        "PREFIX ex: <http://example.org/kg/>",
        "",
        "SELECT ?city ?label ?wkt (COUNT(?c) AS ?companies) (SUM(?rev) AS ?totalRevenueM) WHERE {",
        "  ?city a schema:City ;",
        "    rdfs:label ?label ;",
        "    geo:asWKT ?wkt .",
        "  ?c schema:location ?city ;",
        "    ex:revenueMillions ?rev .",
        "}",
        "GROUP BY ?city ?label ?wkt",
        "ORDER BY DESC(?totalRevenueM)",
        ""
    ].join("\n");

    if (sampleBtn) {
        sampleBtn.addEventListener("click", async () => {
            const status = document.getElementById("tripatha-upload-status");
            const dialog = document.getElementById("tripatha-upload-dialog");
            sampleBtn.disabled = true;
            if (status) {
                status.className = "tripatha-upload-status";
                status.textContent = "Loading sample dataset…";
            }
            const headers = { "Content-Type": "text/turtle", "Accept": "application/json" };
            const apiKey = currentApiKey();
            if (apiKey) headers["X-API-Key"] = apiKey;
            try {
                const resp = await window.fetch(new URL("sparql/data", window.location.href).href, {
                    method: "POST",
                    headers: headers,
                    body: SAMPLE_TTL
                });
                const text = await resp.text();
                if (!resp.ok) {
                    if (status) {
                        status.className = "tripatha-upload-status tripatha-upload-error";
                        status.textContent = "HTTP " + resp.status + ": " + text.trim();
                    }
                    return;
                }
                const data = JSON.parse(text);
                if (status) {
                    status.className = "tripatha-upload-status tripatha-upload-ok";
                    status.textContent = "Loaded " + Number(data.statements || 0) + " sample triples in "
                        + Number(data.elapsedMs || 0) + " ms.";
                }
                const tab = yasgui.getTab();
                if (tab && tab.yasqe) {
                    tab.yasqe.setValue(SAMPLE_QUERY);
                }
                if (dialog && dialog.open) {
                    setTimeout(() => dialog.close(), 700);
                }
            } catch (err) {
                if (status) {
                    status.className = "tripatha-upload-status tripatha-upload-error";
                    status.textContent = "Sample load failed: " + (err && err.message ? err.message : String(err));
                }
            } finally {
                sampleBtn.disabled = false;
            }
        });
    }
})();
