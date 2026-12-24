
/* =========================================
   CONFIGURATION
========================================= */

const API_BASE = window.location.origin;
const REFRESH_MS = 10000;

const PAGE_CONFIG = {
    dashboard: {
        file: "dashboard.html",
        title: "Dashboard Overview",
        description: "Monitor your data pipeline execution and database."
    },
    "data-sources": {
        file: "data_sources.html",
        title: "Data Sources",
        description: "Monitor connected data sources."
    },
    "pipeline-runs": {
        file: "pipeline_runs.html",
        title: "Pipeline Runs",
        description: "View and manage pipeline executions."
    },
    "kafka-monitoring": {
        file: "kafka_monitoring.html",
        title: "Kafka Monitoring",
        description: "Monitor Kafka brokers, consumers, throughput, and errors."
    },
    "quality-checks": {
        file: "quality_checks.html",
        title: "Quality Checks",
        description: "Monitor data quality issues."
    },
    analytics: {
        file: "analytics.html",
        title: "Analytics & Reports",
        description: "Analyze pipeline performance and data quality."
    },
    "anomaly-detection": {
        file: "anomaly_detection.html",
        title: "Anomaly Detection",
        description: "Review detected data anomalies."
    },
    alerts: {
        file: "alerts.html",
        title: "Alerts",
        description: "Review data quality alerts."
    }
};


/* =========================================
   GLOBAL VARIABLES
========================================= */

let activeRoute = null;

let allHistory = [];
let filteredHistory = [];

let trendChart = null;
let statusChart = null;

let executionChart = null;
let qualityChart = null;
let analyticsStreamingChart = null;
let analyticsVolumeChart = null;
let analyticsErrorsChart = null;
let analyticsRequestId = 0;

let dashboardRefreshTimer = null;
let kafkaRefreshTimer = null;
let qualityRefreshTimer = null;
let qualityRefreshInProgress = false;
let currentPageRequest = null;

const $ = id => document.getElementById(id);


/* =========================================
   GENERAL HELPERS
========================================= */

function fmt(v) {
    if (!v) return "—";

    const d = new Date(v);

    return Number.isNaN(d.getTime())
        ? String(v).replace("T", " ")
        : d.toLocaleString();
}


function day(v) {
    const d = new Date(v);

    return Number.isNaN(d.getTime())
        ? ""
        : `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}


function esc(v) {
    return String(v).replace(/[&<>"']/g, c => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    }[c]));
}


function type(s) {
    s = String(s || "").toLowerCase();

    return ["success", "completed"].includes(s)
        ? "success"
        : ["failed", "failure", "error"].includes(s)
        ? "failed"
        : "other";
}


async function get(path) {
    const response = await fetch(API_BASE + path, {
        headers: {
            Accept: "application/json"
        }
    });

    if (!response.ok) {
        throw Error(`${path} returned HTTP ${response.status}`);
    }

    return response.json();
}


/* =========================================
   SPA ROUTER
========================================= */

function getCurrentRoute() {
    const route = window.location.hash
        .replace(/^#\/?/, "")
        .trim();

    return PAGE_CONFIG[route] ? route : "dashboard";
}


function updateNavigation(route) {
    document.querySelectorAll(".nav-link").forEach(link => {
        link.classList.toggle(
            "active",
            link.dataset.section === route
        );
    });
}


function updatePageHeading(route) {
    const config = PAGE_CONFIG[route];

    $("page-title").textContent = config.title;
    $("page-description").textContent = config.description;
}


function stopDashboardRefresh() {
    if (dashboardRefreshTimer) {
        clearInterval(dashboardRefreshTimer);
        dashboardRefreshTimer = null;
    }

    if (kafkaRefreshTimer) {
        clearInterval(kafkaRefreshTimer);
        kafkaRefreshTimer = null;
    }

    if (qualityRefreshTimer) {
        clearInterval(qualityRefreshTimer);
        qualityRefreshTimer = null;
    }
}


function destroyDashboardCharts() {
    if (trendChart) {
        trendChart.destroy();
        trendChart = null;
    }

    if (statusChart) {
        statusChart.destroy();
        statusChart = null;
    }

    if (executionChart) {
        executionChart.destroy();
        executionChart = null;
    }

    if (qualityChart) {
        qualityChart.destroy();
        qualityChart = null;
    }

    if (analyticsStreamingChart) {
        analyticsStreamingChart.destroy();
        analyticsStreamingChart = null;
    }

    if (analyticsVolumeChart) {
        analyticsVolumeChart.destroy();
        analyticsVolumeChart = null;
    }

    if (analyticsErrorsChart) {
        analyticsErrorsChart.destroy();
        analyticsErrorsChart = null;
    }
}


async function navigateToPage() {
    const route = getCurrentRoute();

    if (route === activeRoute) return;

    checkApiConnection();
    stopDashboardRefresh();
    destroyDashboardCharts();

    if (currentPageRequest) {
        currentPageRequest.abort();
    }

    currentPageRequest = new AbortController();

    const requestSignal = currentPageRequest.signal;

    activeRoute = route;

    updateNavigation(route);
    updatePageHeading(route);

    $("sidebar").classList.remove("open");

    const content = $("page-content");

    content.innerHTML = `
        <div class="panel">
            <p>Loading ${esc(PAGE_CONFIG[route].title)}...</p>
        </div>
    `;

    try {
        const config = PAGE_CONFIG[route];

        const response = await fetch(
            `/dashboard-static/pages/${config.file}`,
            { signal: requestSignal }
        );

        if (!response.ok) {
            throw Error(`Page returned HTTP ${response.status}`);
        }

        const html = await response.text();

        if (route !== activeRoute) return;

        content.innerHTML = html;

        initializePage(route);

    } catch (error) {
        if (error.name === "AbortError") return;

        console.error("Page loading error:", error);

        content.innerHTML = `
            <section class="panel">
                <h2>Unable to load page</h2>
                <p>${esc(error.message)}</p>
                <p>
                    Check whether the page fragment exists inside
                    the static/pages folder.
                </p>
            </section>
        `;
    }
}


/* =========================================
   PAGE INITIALIZATION
========================================= */

function initializePage(route) {
    switch (route) {
        case "dashboard":
            initDashboardPage();
            break;

        case "data-sources":
            initDataSourcesPage();
            break;

        case "pipeline-runs":
            initPipelineRunsPage();
            break;

        case "kafka-monitoring":
            initKafkaMonitoringPage();
            break;

        case "quality-checks":
            initQualityChecksPage();
            break;

        case "analytics":
            initAnalyticsPage();
            break;

        case "anomaly-detection":
            initAnomalyDetectionPage();
            break;

        case "alerts":
            initAlertsPage();
            break;
    }
}


/* =========================================
   SHARED REFRESH BUTTON
========================================= */

function refreshCurrentPage() {
    if (activeRoute === "dashboard") {
        load();

    } else if (activeRoute === "data-sources") {
        loadSourceStatus();

    } else if (activeRoute === "pipeline-runs") {
        loadPipelineRuns();

    } else if (activeRoute === "kafka-monitoring") {
        loadKafkaMonitoring();

    } else if (activeRoute === "quality-checks") {
        loadQualityChecks();

    } else if (activeRoute === "analytics") {
        loadAnalytics();

    } else if (activeRoute === "anomaly-detection") {
        loadAnomalyDetection();

    } else if (activeRoute === "alerts") {
        loadAlerts();
    }
}


/* =========================================
   DASHBOARD CONNECTION STATUS
========================================= */

function connection(ok, msg = "") {
    const apiStatus = $("api-status");
    const apiHint = $("api-hint");
    const sidebarConnection = $("sidebar-connection");
    const sidebarDot = $("sidebar-dot");
    const lastUpdated = $("last-updated");

    if (apiStatus) apiStatus.textContent = ok ? "Running" : "Offline";
    if (apiHint) {
        apiHint.textContent = ok ? "FastAPI is reachable" : msg;
    }

    if (sidebarConnection) {
        sidebarConnection.textContent =
            ok ? "API Connected" : "API Disconnected";
        sidebarConnection.parentElement.classList.toggle(
            "offline",
            !ok
        );
    }
    if (sidebarDot) sidebarDot.style.background = ok ? "#20c879" : "#ef4444";
    if (lastUpdated) lastUpdated.textContent = new Date().toLocaleString();
}


async function checkApiConnection() {
    try {
        await get("/status");
        connection(true);
    } catch (error) {
        connection(false, error.message);
    }
}


/* =========================================
   HISTORY DATA
========================================= */

function rowsOf(data) {
    return Array.isArray(data)
        ? data
        : (
            data["Execution history"] ||
            data.execution_history ||
            data.history ||
            []
        );
}


/* =========================================
   RENDER DASHBOARD HISTORY
========================================= */

function render(rows) {
    const body = $("history-body");

    if (!body) return;

    if (!rows.length) {
        body.innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    No execution records found for this filter.
                </td>
            </tr>
        `;

        $("history-count").textContent = "0 records";
        return;
    }

    body.innerHTML = rows.map(r => {
        const statusType = type(r.status);

        const err = r.error_message &&
            r.error_message !== "None"
            ? r.error_message
            : "—";

        return `
            <tr>
                <td>#${esc(r.run_id ?? "—")}</td>
                <td>${esc(fmt(r.start_time))}</td>
                <td>${esc(fmt(r.end_time))}</td>
                <td>
                    <span class="status-badge ${statusType === "success" ? "" : statusType}">
                        ${esc(r.status || "Unknown")}
                    </span>
                </td>
                <td title="${esc(err)}">
                    ${esc(
                        err.length > 42
                            ? err.slice(0, 39) + "..."
                            : err
                    )}
                </td>
            </tr>
        `;
    }).join("");

    $("history-count").textContent =
        `${rows.length} record${rows.length === 1 ? "" : "s"}`;
}


/* =========================================
   DASHBOARD CHARTS
========================================= */

function charts(success, failed, other, rows) {
    $("legend-success").textContent = success;
    $("legend-failed").textContent = failed;
    $("legend-other").textContent = other;

    $("success-percent").textContent =
        (
            rows.length
                ? Math.round(success / rows.length * 100)
                : 0
        ) + "%";

    if (statusChart) statusChart.destroy();

    statusChart = new Chart($("status-chart"), {
        type: "doughnut",
        data: {
            labels: ["Success", "Failed", "Other"],
            datasets: [{
                data: [success, failed, other],
                backgroundColor: [
                    "#19a967",
                    "#ef4444",
                    "#8a5be8"
                ],
                borderWidth: 0
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            cutout: "72%",
            plugins: {
                legend: { display: false }
            }
        }
    });

    const range = $("trend-range").value;

    const cut = range === "all"
        ? null
        : new Date(Date.now() - Number(range) * 86400000);

    const map = new Map();

    rows.forEach(r => {
        const d = new Date(r.start_time);

        if (!Number.isNaN(d.getTime()) && (!cut || d >= cut)) {
            const key = day(d);
            map.set(key, (map.get(key) || 0) + 1);
        }
    });

    const labels = [...map.keys()].sort();

    if (trendChart) trendChart.destroy();

    trendChart = new Chart($("trend-chart"), {
        type: "bar",
        data: {
            labels,
            datasets: [{
                label: "Pipeline Runs",
                data: labels.map(key => map.get(key)),
                backgroundColor: "#347ff0",
                borderRadius: 5,
                maxBarThickness: 28
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: {
                        font: { size: 9 },
                        maxRotation: 0
                    }
                },
                y: {
                    beginAtZero: true,
                    ticks: {
                        precision: 0,
                        font: { size: 9 }
                    },
                    grid: { color: "#edf1f6" }
                }
            }
        }
    });
}


/* =========================================
   FILTER DASHBOARD HISTORY
========================================= */

function filter() {
    const s = $("start-date").value;
    const e = $("end-date").value;

    if (s && e && s > e) {
        $("run-message").textContent =
            "Start date must be before end date.";

        $("run-message").classList.add("error");
        return;
    }

    filteredHistory = allHistory.filter(r => {
        const d = day(r.start_time);
        return (!s || d >= s) && (!e || d <= e);
    });

    render(filteredHistory);

    const success = filteredHistory.filter(
        r => type(r.status) === "success"
    ).length;

    const failed = filteredHistory.filter(
        r => type(r.status) === "failed"
    ).length;

    const other = filteredHistory.length - success - failed;

    charts(success, failed, other, filteredHistory);

    $("successful-runs").textContent = success;
    $("failed-runs").textContent = failed;
    $("total-runs").textContent = filteredHistory.length;

    $("alert-count").textContent = failed;
    $("alert-count").style.display =
        failed ? "inline-block" : "none";

    const last = [...filteredHistory].sort(
        (a, b) => new Date(b.start_time) - new Date(a.start_time)
    )[0];

    $("last-run").textContent =
        last ? fmt(last.start_time) : "No runs yet";

    $("run-message").classList.remove("error");
}


/* =========================================
   DATA QUALITY REPORT - DASHBOARD
========================================= */

async function loadQualityReport() {
    const status = $("quality-status");

    try {
        const report = await get("/quality-report");

        if (activeRoute !== "dashboard") return;

        if (report.message) {
            status.textContent = report.message;
            return;
        }

        $("quality-total").textContent = report.total_records ?? 0;
        $("quality-clean").textContent = report.clean_records ?? 0;
        $("quality-affected").textContent = report.affected_records ?? 0;
        $("quality-score").textContent =
            `${report.data_quality_score ?? 0}%`;

        $("missing-count").textContent =
            report.total_missing_values ?? 0;

        $("duplicate-count").textContent =
            report.duplicate_records ?? 0;

        $("duplicate-id-count").textContent =
            report.duplicate_ids ?? 0;

        const formats = report.invalid_formats || {};

        const totalInvalidFormats = Object.values(formats).reduce(
            (sum, value) => sum + Number(value || 0),
            0
        );

        $("invalid-format-count").textContent = totalInvalidFormats;
        $("invalid-price-count").textContent = report.invalid_prices ?? 0;
        $("invalid-stock-count").textContent = report.invalid_stock ?? 0;

        status.textContent = "Report Loaded";

    } catch (error) {
        if (activeRoute !== "dashboard") return;

        status.textContent = "Unable to load quality report";
        console.error("Quality report error:", error);
    }
}


/* =========================================
   DETAILED QUALITY ISSUES - DASHBOARD
========================================= */

async function loadQualityIssues() {
    const body = $("quality-issues-body");
    const total = $("total-quality-issues");

    if (!body || !total) return;

    try {
        const data = await get("/quality-issues");

        if (activeRoute !== "dashboard") return;

        const issues = Array.isArray(data.issues) ? data.issues : [];

        total.textContent = data.total_issues ?? issues.length;

        if (!issues.length) {
            body.innerHTML = `
                <tr>
                    <td colspan="5" class="empty-state">
                        No data quality issues found.
                    </td>
                </tr>
            `;
            return;
        }

        body.innerHTML = "";

        issues.forEach(issue => {
            const tr = document.createElement("tr");

            const values = [
                issue.product_id ?? "—",
                issue.issue_type ?? "—",
                issue.column ?? "—",
                issue.original_value ?? "—",
                issue.description ?? "—"
            ];

            values.forEach(value => {
                const td = document.createElement("td");
                td.textContent = String(value);
                tr.appendChild(td);
            });

            body.appendChild(tr);
        });

    } catch (error) {
        if (activeRoute !== "dashboard") return;

        total.textContent = "—";

        body.innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    Unable to load quality issues.
                </td>
            </tr>
        `;

        console.error("Quality issues error:", error);
    }
}


/* =========================================
   LOAD DASHBOARD
========================================= */

async function load() {
    if (activeRoute !== "dashboard") return;

    try {
        const [status, history] = await Promise.all([
            get("/pipeline/status"),
            get("/pipeline/history")
        ]);

        if (activeRoute !== "dashboard") return;

        connection(true);

        $("total-products").textContent = status.total_products ?? 0;
        $("database-status").textContent =
            status.database_status || "Connected";

        allHistory = rowsOf(history).sort(
            (a, b) => new Date(b.start_time) - new Date(a.start_time)
        );

        filter();

    } catch (error) {
        if (activeRoute !== "dashboard") return;

        connection(false, error.message);
        $("database-status").textContent = "Unavailable";

        $("history-body").innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    ${esc(error.message)}. Start FastAPI and refresh.
                </td>
            </tr>
        `;
    }

    if (activeRoute !== "dashboard") return;

    await Promise.all([
        loadQualityReport(),
        loadQualityIssues(),
        loadKafkaMonitoring()
    ]);
}


/* =========================================
   RUN PIPELINE - DASHBOARD
========================================= */

async function run() {
    if (activeRoute !== "dashboard") return;

    const button = $("run-button");
    const message = $("run-message");

    button.disabled = true;
    button.textContent = "Running pipeline...";

    $("run-state").innerHTML = "<i></i> Running";
    $("run-state").classList.add("busy");

    message.textContent =
        "Pipeline execution started. Please wait...";

    message.classList.remove("error");

    try {
        const response = await fetch(API_BASE + "/pipeline/run", {
            method: "POST",
            headers: { Accept: "application/json" }
        });

        const data = await response.json().catch(() => ({}));

        if (!response.ok) {
            throw Error(data.detail || `HTTP ${response.status}`);
        }

        if (activeRoute !== "dashboard") return;

        message.textContent =
            data.message || "Pipeline execution completed!";

        await load();

    } catch (error) {
        if (activeRoute !== "dashboard") return;

        message.textContent = "Pipeline failed: " + error.message;
        message.classList.add("error");

    } finally {
        if (activeRoute === "dashboard" && $("run-button")) {
            button.disabled = false;
            button.innerHTML = "<span>▶</span> Run Pipeline";

            $("run-state").innerHTML = "<i></i> Ready to Run";
            $("run-state").classList.remove("busy");
        }
    }
}


/* =========================================
   DOWNLOAD CSV
========================================= */

function csv() {
    if (!filteredHistory.length) {
        $("run-message").textContent =
            "There are no records to download.";
        return;
    }

    const columns = [
        "run_id",
        "start_time",
        "end_time",
        "status",
        "error_message"
    ];

    const cell = value =>
        '"' + String(value ?? "").replace(/"/g, '""') + '"';

    const data = [
        columns.join(","),
        ...filteredHistory.map(row =>
            columns.map(column => cell(row[column])).join(",")
        )
    ].join("\r\n");

    const url = URL.createObjectURL(
        new Blob([data], { type: "text/csv;charset=utf-8" })
    );

    const a = document.createElement("a");
    a.href = url;
    a.download = "pipeline_execution_history.csv";
    a.click();

    URL.revokeObjectURL(url);
}


/* =========================================
   INITIALIZE DASHBOARD PAGE
========================================= */

function initDashboardPage() {
    $("run-button").addEventListener("click", run);
    $("apply-filter").addEventListener("click", filter);

    $("clear-filter").addEventListener("click", () => {
        $("start-date").value = "";
        $("end-date").value = "";
        filter();
    });

    $("download-button").addEventListener("click", csv);
    $("trend-range").addEventListener("change", filter);

    load();

    dashboardRefreshTimer = setInterval(load, REFRESH_MS);
}


/* =========================================
   KAFKA MONITORING
========================================= */

function initKafkaMonitoringPage() {
    loadKafkaMonitoring();
    kafkaRefreshTimer = setInterval(
        loadKafkaMonitoring,
        REFRESH_MS
    );
}


function setKafkaHealthStatus(id, value) {
    const element = $(id);
    const status = String(value || "unknown").toLowerCase();

    element.textContent = value || "Unknown";
    element.classList.remove(
        "kafka-status--healthy",
        "kafka-status--failed",
        "kafka-status--unavailable",
        "kafka-status--neutral"
    );

    if (["available", "running", "daily_limit_reached"].includes(status)) {
        element.classList.add("kafka-status--healthy");
    } else if (["failed", "stopped", "error"].includes(status)) {
        element.classList.add("kafka-status--failed");
    } else if (["unavailable", "unknown"].includes(status)) {
        element.classList.add("kafka-status--unavailable");
    } else {
        element.classList.add("kafka-status--neutral");
    }
}


function isKafkaMonitoringVisible() {
    return ["dashboard", "kafka-monitoring"].includes(activeRoute);
}


async function loadKafkaMonitoring() {
    if (!isKafkaMonitoringVisible()) return;

    try {
        const data = await get("/kafka/monitoring");

        if (!isKafkaMonitoringVisible()) return;

        const health = data.health || {};
        const metrics = data.metrics || {};
        const lag = data.lag || {};
        const recentErrors = data.recent_errors || {};
        const dailyGeneration = data.daily_generation || {};

        setKafkaHealthStatus(
            "kafka-broker-status",
            health.broker_status
        );
        setKafkaHealthStatus(
            "kafka-consumer-status",
            health.consumer_status
        );
        setKafkaHealthStatus(
            "kafka-database-status",
            health.database_status
        );
        $("kafka-consumer-group").textContent =
            health.consumer_group || "—";
        $("kafka-consumer-group-state").textContent =
            health.consumer_group_state || "Unknown";
        $("kafka-consumer-members").textContent =
            health.consumer_members ?? 0;

        const healthErrors = Array.isArray(health.errors)
            ? health.errors
            : [];
        const message = $("kafka-monitoring-message");
        message.textContent = healthErrors.length
            ? healthErrors.join(" | ")
            : "Kafka monitoring is refreshing automatically every 10 seconds.";
        message.classList.toggle("error", healthErrors.length > 0);

        $("kafka-total-processed").textContent =
            metrics.total_messages_processed ?? 0;
        $("kafka-successful").textContent =
            metrics.successful_messages ?? 0;
        $("kafka-failed").textContent =
            metrics.failed_messages ?? 0;
        $("kafka-invalid").textContent =
            metrics.invalid_messages ?? 0;
        $("kafka-retries").textContent =
            metrics.database_retries ?? 0;
        $("kafka-throughput").textContent =
            `${Number(metrics.messages_per_second || 0).toFixed(3)} msg/s`;
        $("kafka-average-latency").textContent =
            `${Number(metrics.average_latency_ms || 0).toFixed(3)} ms`;
        $("kafka-p95-latency").textContent =
            `${Number(metrics.p95_latency_ms || 0).toFixed(3)} ms`;
        $("kafka-last-processed").textContent =
            metrics.last_processed_at
                ? fmt(metrics.last_processed_at)
                : "No messages processed yet";
        $("daily-generation-target").textContent =
            dailyGeneration.daily_target ?? "—";
        $("daily-generation-date").textContent =
            dailyGeneration.date && dailyGeneration.timezone
                ? `${dailyGeneration.date} (${dailyGeneration.timezone})`
                : "—";
        $("daily-generation-count").textContent =
            dailyGeneration.records_generated_today ?? "—";
        $("daily-generation-remaining").textContent =
            dailyGeneration.records_remaining ?? "—";
        $("daily-generation-percent").textContent =
            typeof dailyGeneration.completion_percentage === "number"
                ? `${dailyGeneration.completion_percentage.toFixed(1)}%`
                : "—";
        setKafkaHealthStatus(
            "daily-generation-status",
            dailyGeneration.generation_status
        );
        $("daily-generation-last").textContent =
            dailyGeneration.last_successful_generation_time
                ? new Date(
                    dailyGeneration.last_successful_generation_time
                ).toLocaleString(undefined, {
                    timeZone: dailyGeneration.timezone
                })
                : "No events published today";

        const availableTopics = (lag.topics || [])
            .filter(topic =>
                topic.status === "available"
                && topic.consumer_group_subscribed !== false
            );
        const totalLag = availableTopics.reduce(
            (sum, topic) => sum + Number(topic.total_lag || 0),
            0
        );
        $("kafka-consumer-lag").textContent =
            lag.broker_status === "available" && availableTopics.length
                ? totalLag
                : "Unavailable";

        const partitions = (lag.topics || []).flatMap(topic =>
            (topic.partitions || []).map(partition => ({
                topic: topic.topic,
                ...partition
            }))
        );
        const partitionRows = partitions.map(partition => `
                <tr>
                    <td>${esc(partition.topic)}</td>
                    <td>${esc(partition.partition ?? "—")}</td>
                    <td>${esc(partition.current_offset ?? "—")}</td>
                    <td>${esc(partition.log_end_offset ?? "—")}</td>
                    <td>${esc(partition.lag ?? "—")}</td>
                </tr>
            `).join("");
        const missingTopicRows = (lag.topics || [])
            .filter(topic => topic.status === "missing")
            .map(topic => `
                <tr>
                    <td>${esc(topic.topic)}</td>
                    <td colspan="4">
                        <span class="status-badge failed">Topic unavailable</span>
                    </td>
                </tr>
            `).join("");
        $("kafka-partitions-body").innerHTML =
            partitionRows + missingTopicRows
            || `<tr><td colspan="5" class="empty-state">
                ${esc(lag.error || "No topic partitions available.")}
            </td></tr>`;

        const errors = Array.isArray(recentErrors.errors)
            ? recentErrors.errors
            : [];
        $("kafka-errors-body").innerHTML = errors.length
            ? errors.map(error => `
                <tr>
                    <td>${esc(error.source_topic || "—")}</td>
                    <td>${esc(error.product_id ?? "—")}</td>
                    <td>${esc(error.error_category || "—")}</td>
                    <td>${esc(error.error_message || "—")}</td>
                    <td>${esc(fmt(error.occurred_at))}</td>
                </tr>
            `).join("")
            : `<tr><td colspan="5" class="empty-state">
                No Kafka processing errors recorded.
            </td></tr>`;

        $("kafka-last-updated").textContent =
            `Updated ${new Date().toLocaleString()}`;
    } catch (error) {
        if (!isKafkaMonitoringVisible()) return;

        setKafkaHealthStatus("kafka-broker-status", "Unknown");
        setKafkaHealthStatus("kafka-consumer-status", "Unknown");
        setKafkaHealthStatus("kafka-database-status", "Unavailable");
        $("kafka-consumer-group").textContent = "—";
        $("kafka-consumer-group-state").textContent = "Unknown";
        $("kafka-consumer-members").textContent = "—";
        [
            "daily-generation-target",
            "daily-generation-date",
            "daily-generation-count",
            "daily-generation-remaining",
            "daily-generation-percent",
            "daily-generation-last",
        ].forEach(id => {
            $(id).textContent = "Unavailable";
        });
        setKafkaHealthStatus("daily-generation-status", "Unavailable");
        $("kafka-monitoring-message").textContent =
            `Kafka monitoring data is unavailable: ${error.message}`;
        $("kafka-monitoring-message").classList.add("error");
        $("kafka-partitions-body").innerHTML = `
            <tr><td colspan="5" class="empty-state">
                ${esc(error.message)}
            </td></tr>
        `;
        $("kafka-errors-body").innerHTML = `
            <tr><td colspan="5" class="empty-state">
                Unable to load Kafka errors.
            </td></tr>
        `;
        console.error("Kafka monitoring error:", error);
    }
}


/* =========================================
   DATA SOURCES
========================================= */

async function loadSourceStatus() {
    if (activeRoute !== "data-sources") return;

    const databaseStatus = $("database-status");
    const totalProducts = $("total-products");
    const apiStatus = $("api-status");
    const databaseDetail = $("database-detail");
    const productDetail = $("product-detail");
    const connectionBadge = $("connection-badge");
    const connectionMessage = $("connection-message");
    const lastUpdated = $("source-last-updated");

    try {
        const response = await fetch(API_BASE + "/pipeline/status", {
            headers: { Accept: "application/json" }
        });

        if (!response.ok) throw Error("Backend request failed");

        const data = await response.json();

        if (activeRoute !== "data-sources") return;

        const dbConnected = data.database_status === "connected";

        databaseStatus.textContent =
            dbConnected ? "Connected" : "Disconnected";

        databaseDetail.textContent =
            dbConnected ? "Connected" : "Disconnected";

        const count = Number(data.total_products);

        totalProducts.textContent =
            Number.isFinite(count) ? count.toLocaleString() : "--";

        productDetail.textContent =
            Number.isFinite(count) ? count.toLocaleString() : "--";

        apiStatus.textContent = data.api_status || "Unknown";

        if (dbConnected) {
            connectionBadge.innerHTML = "<i></i> Backend Connected";
            connectionMessage.textContent =
                "FastAPI responded successfully and MySQL is connected.";
        } else {
            connectionBadge.innerHTML = "<i></i> Database Disconnected";
            connectionMessage.textContent =
                "FastAPI responded, but the database connection is not confirmed.";
        }

        lastUpdated.textContent =
            "Last updated: " + new Date().toLocaleString();

    } catch (error) {
        if (activeRoute !== "data-sources") return;

        databaseStatus.textContent = "Unavailable";
        databaseDetail.textContent = "Unavailable";
        totalProducts.textContent = "--";
        productDetail.textContent = "--";
        apiStatus.textContent = "Unavailable";

        connectionBadge.innerHTML = "<i></i> Backend Unavailable";
        connectionMessage.textContent =
            "Unable to retrieve backend status. Check whether FastAPI and MySQL are running.";

        lastUpdated.textContent = "Last updated: Connection failed";

        console.error("Data source status error:", error);
    }
}


function initDataSourcesPage() {
    const refreshButton = $("source-refresh-button");

    if (refreshButton) {
        refreshButton.addEventListener("click", loadSourceStatus);
    }

    loadSourceStatus();
}


/* =========================================
   PIPELINE RUNS
========================================= */

async function loadPipelineHistory() {
    if (activeRoute !== "pipeline-runs") return;

    const historyBody = $("pipeline-history-body");
    if (!historyBody) return;

    historyBody.innerHTML = `
        <tr>
            <td colspan="5" class="empty-state">
                Loading pipeline history...
            </td>
        </tr>
    `;

    try {
        const data = await get("/pipeline/history");

        if (activeRoute !== "pipeline-runs") return;

        const runs = Array.isArray(data["Execution history"])
            ? data["Execution history"]
            : [];

        let successful = 0;
        let failed = 0;

        historyBody.innerHTML = "";

        if (runs.length === 0) {
            historyBody.innerHTML = `
                <tr>
                    <td colspan="5" class="empty-state">
                        No pipeline runs found.
                    </td>
                </tr>
            `;
        }

        runs.forEach(run => {
            const status = String(run.status || "Unknown");
            const normalized = status.toLowerCase();

            if (normalized === "success") successful++;
            if (normalized === "failed") failed++;

            const row = document.createElement("tr");

            const idCell = document.createElement("td");
            idCell.textContent = run.run_id ?? "--";

            const statusCell = document.createElement("td");
            const badge = document.createElement("span");

            badge.className = "status-badge";

            if (normalized === "failed") {
                badge.classList.add("failed");
            } else if (normalized !== "success") {
                badge.classList.add("other");
            }

            badge.textContent = status;
            statusCell.appendChild(badge);

            const startedCell = document.createElement("td");
            startedCell.textContent = fmt(run.start_time);

            const completedCell = document.createElement("td");
            completedCell.textContent = fmt(run.end_time);

            const detailsCell = document.createElement("td");

            detailsCell.textContent = run.error_message || (
                normalized === "success"
                    ? "Pipeline completed successfully"
                    : normalized === "running"
                        ? "Pipeline is executing"
                        : "--"
            );

            row.append(
                idCell,
                statusCell,
                startedCell,
                completedCell,
                detailsCell
            );

            historyBody.appendChild(row);
        });

        $("total-runs").textContent = data.total_runs ?? runs.length;
        $("successful-runs").textContent = successful;
        $("failed-runs").textContent = failed;

        $("pipeline-history-count").textContent =
            `Showing ${runs.length} pipeline runs`;

    } catch (error) {
        if (activeRoute !== "pipeline-runs") return;

        console.error("Pipeline history error:", error);

        historyBody.innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    Unable to load pipeline history.
                </td>
            </tr>
        `;

        $("total-runs").textContent = "--";
        $("successful-runs").textContent = "--";
        $("failed-runs").textContent = "--";
        $("pipeline-history-count").textContent = "Error loading history";
    }
}


async function loadPipelineStatus() {
    if (activeRoute !== "pipeline-runs") return;

    const statusElement = $("pipeline-status");
    if (!statusElement) return;

    try {
        const data = await get("/pipeline/status");

        if (activeRoute !== "pipeline-runs") return;

        statusElement.textContent =
            data.api_status === "running" ? "Running" : "Unavailable";

    } catch (error) {
        if (activeRoute !== "pipeline-runs") return;

        console.error("Pipeline status error:", error);
        statusElement.textContent = "Unavailable";
    }
}


async function loadPipelineRuns() {
    if (activeRoute !== "pipeline-runs") return;

    await Promise.all([
        loadPipelineHistory(),
        loadPipelineStatus()
    ]);
}


async function executePipelineFromRunsPage() {
    if (activeRoute !== "pipeline-runs") return;

    const button = $("pipeline-run-button");
    const message = $("pipeline-run-message");

    if (!button || !message || button.disabled) return;

    button.disabled = true;

    message.classList.remove("error");
    message.textContent = "Pipeline execution started. Please wait...";

    try {
        const response = await fetch(API_BASE + "/pipeline/run", {
            method: "POST",
            headers: { Accept: "application/json" }
        });

        const result = await response.json().catch(() => ({}));

        if (!response.ok) {
            throw Error(result.detail || "Pipeline execution failed");
        }

        if (activeRoute !== "pipeline-runs") return;

        message.textContent =
            `${result.message || "Pipeline executed successfully"} (Run ID: ${result.run_id ?? "--"})`;

        await loadPipelineRuns();

    } catch (error) {
        if (activeRoute !== "pipeline-runs") return;

        message.textContent = "Error: " + error.message;
        message.classList.add("error");

        await loadPipelineRuns();

    } finally {
        button.disabled = false;
    }
}


function initPipelineRunsPage() {
    const runButton = $("pipeline-run-button");
    const refreshButton = $("pipeline-refresh-button");

    if (runButton) {
        runButton.addEventListener("click", executePipelineFromRunsPage);
    }

    if (refreshButton) {
        refreshButton.addEventListener("click", loadPipelineRuns);
    }

    loadPipelineRuns();
}


/* =========================================
   QUALITY CHECKS
========================================= */

async function loadQualityChecks() {
    if (activeRoute !== "quality-checks") return;
    if (qualityRefreshInProgress) return;

    const refreshButton = $("quality-refresh-button");
    const statusElement = $("quality-status");
    const lastUpdatedElement = $("quality-last-updated");
    const summaryElement = $("quality-summary");
    const tableBody = $("quality-issues-body");
    const issueCount = $("issue-count");

    if (
        !statusElement || !lastUpdatedElement || !summaryElement ||
        !tableBody || !issueCount
    ) return;

    qualityRefreshInProgress = true;
    if (refreshButton) refreshButton.disabled = true;
    statusElement.textContent = "Loading current product quality from MySQL...";
    statusElement.classList.remove("error");

    try {
        const report = await get("/quality-report");

        if (activeRoute !== "quality-checks") return;

        const details = report.issue_details || {};
        const issues = Array.isArray(details.quality_issues)
            ? details.quality_issues
            : [];
        const issueCounts = report.issue_counts || {};
        const countType = issueType => Number(
            issueCounts[issueType]
            ?? issues.filter(issue => issue.issue_type === issueType).length
        );
        const totalIssues = Number(report.total_issues ?? issues.length);
        const duplicateIssues =
            countType("Duplicate Record") + countType("Duplicate ID");
        const invalidIssues = [
            "Invalid Format",
            "Invalid ID",
            "Invalid Price",
            "Invalid Stock"
        ].reduce((total, issueType) => total + countType(issueType), 0);

        $("total-records").textContent = report.total_records ?? 0;
        $("clean-records").textContent = report.clean_records ?? 0;
        $("affected-records").textContent = report.affected_records ?? 0;
        $("quality-score").textContent =
            `${Number(report.data_quality_score ?? 100).toFixed(2)}%`;
        $("total-issues").textContent = totalIssues;
        $("missing-values").textContent =
            report.total_missing_values ?? countType("Missing Value");
        $("duplicates").textContent = duplicateIssues;
        $("invalid-records").textContent = invalidIssues;

        $("quality-count-missing").textContent =
            countType("Missing Value");
        $("quality-count-duplicate-record").textContent =
            countType("Duplicate Record");
        $("quality-count-duplicate-id").textContent =
            countType("Duplicate ID");
        $("quality-count-invalid-format").textContent =
            countType("Invalid Format");
        $("quality-count-invalid-id").textContent =
            countType("Invalid ID");
        $("quality-count-invalid-price").textContent =
            countType("Invalid Price");
        $("quality-count-invalid-stock").textContent =
            countType("Invalid Stock");

        summaryElement.innerHTML = `
            <p><strong>${esc(report.clean_records ?? 0)}</strong> clean of
                <strong>${esc(report.total_records ?? 0)}</strong> records;
                <strong>${esc(report.affected_records ?? 0)}</strong> distinct
                records affected by
                <strong>${esc(totalIssues)}</strong> issue entries.</p>
        `;

        if (issues.length === 0) {
            tableBody.innerHTML = `
                <tr>
                    <td colspan="5" class="empty-state">
                        No quality issues detected.
                    </td>
                </tr>
            `;
        } else {
            tableBody.innerHTML = "";

            issues.forEach(issue => {
                const row = document.createElement("tr");

                const values = [
                    issue.product_id ?? issue.id ?? "-",
                    issue.issue_type ?? issue.type ?? issue.issue ?? "Quality issue",
                    issue.column ?? issue.field ?? "-",
                    issue.original_value == null
                        ? "—"
                        : typeof issue.original_value === "object"
                            ? JSON.stringify(issue.original_value)
                            : issue.original_value,
                    issue.description ?? issue.message ?? "-"
                ];

                values.forEach(value => {
                    const cell = document.createElement("td");
                    cell.textContent = String(value);
                    row.appendChild(cell);
                });

                tableBody.appendChild(row);
            });
        }

        issueCount.textContent =
            `${totalIssues} issues across ${report.affected_records ?? 0} affected records`;
        statusElement.textContent = "Current quality data loaded from MySQL.";
        lastUpdatedElement.textContent =
            `Last updated ${new Date().toLocaleString()}`;

    } catch (error) {
        if (activeRoute !== "quality-checks") return;

        console.error("Quality Checks error:", error);

        [
            "total-records",
            "clean-records",
            "affected-records",
            "quality-score",
            "total-issues",
            "missing-values",
            "duplicates",
            "invalid-records",
            "quality-count-missing",
            "quality-count-duplicate-record",
            "quality-count-duplicate-id",
            "quality-count-invalid-format",
            "quality-count-invalid-id",
            "quality-count-invalid-price",
            "quality-count-invalid-stock"
        ].forEach(id => {
            const element = $(id);
            if (element) element.textContent = "--";
        });

        statusElement.textContent =
            `Quality data unavailable: ${error.message}`;
        statusElement.classList.add("error");
        lastUpdatedElement.textContent = "Last update failed";
        summaryElement.textContent = "Unable to load current quality metrics.";
        tableBody.innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    Failed to load quality issues.
                </td>
            </tr>
        `;

        issueCount.textContent = "Unable to load";
    } finally {
        qualityRefreshInProgress = false;
        if (refreshButton) refreshButton.disabled = false;
    }
}


function initQualityChecksPage() {
    const refreshButton = $("quality-refresh-button");

    if (refreshButton) {
        refreshButton.addEventListener("click", loadQualityChecks);
    }

    loadQualityChecks();
    qualityRefreshTimer = setInterval(loadQualityChecks, REFRESH_MS);
}


/* =========================================
   ANALYTICS
========================================= */

async function loadAnalytics() {
    if (activeRoute !== "analytics") return;

    const requestId = ++analyticsRequestId;
    const summary = $("analytics-summary");
    const rangeStatus = $("analytics-range-status");
    const rangeSelect = $("analytics-range");
    const startInput = $("analytics-start");
    const endInput = $("analytics-end");
    if (!summary || !rangeStatus || !rangeSelect || !startInput || !endInput) {
        return;
    }

    const start = new Date(startInput.value);
    const end = new Date(endInput.value);
    if (
        Number.isNaN(start.getTime()) || Number.isNaN(end.getTime()) ||
        start >= end
    ) {
        rangeStatus.textContent = "Choose a valid start and end time.";
        return;
    }

    summary.textContent = "Loading historical analytics...";
    rangeStatus.textContent = "Refreshing...";
    const query = new URLSearchParams({
        start: start.toISOString(),
        end: end.toISOString()
    });

    try {
        const [analyticsResult, qualityResult, generationResult] =
            await Promise.allSettled([
                get(`/analytics/summary?${query}`),
                get("/quality-report"),
                get("/kafka/generation")
            ]);

        if (activeRoute !== "analytics" || requestId !== analyticsRequestId) {
            return;
        }
        if (analyticsResult.status === "rejected") {
            throw analyticsResult.reason;
        }

        const data = analyticsResult.value;
        const totals = data.totals;
        $("analytics-total-runs").textContent = totals.pipeline_runs;
        $("analytics-success-rate").textContent =
            totals.success_rate === null
                ? "—"
                : `${totals.success_rate}%`;
        $("analytics-total-messages").textContent = totals.messages_processed;
        $("analytics-error-count").textContent = totals.error_events;
        $("analytics-success-hint").textContent =
            `${totals.successful_runs} successful · ${totals.failed_runs} failed`;

        const quality = qualityResult.status === "fulfilled"
            ? qualityResult.value
            : null;
        $("analytics-current-quality").textContent = quality
            ? `${Number(quality.data_quality_score).toFixed(2)}%`
            : "Unavailable";
        if (quality) {
            const issueCounts = quality.issue_counts || {};
            const missing = Number(issueCounts["Missing Value"] || 0);
            const duplicates = Number(issueCounts["Duplicate Record"] || 0) +
                Number(issueCounts["Duplicate ID"] || 0);
            const invalid = Object.entries(issueCounts)
                .filter(([name]) => name.startsWith("Invalid"))
                .reduce((total, [, count]) => total + Number(count || 0), 0);
            $("analytics-quality-detail").textContent =
                `${quality.clean_records} clean · ${quality.affected_records} affected of ${quality.total_records} rows; ` +
                `${missing} missing, ${duplicates} duplicate, ${invalid} invalid issues`;
        } else {
            $("analytics-quality-detail").textContent =
                "The current quality report could not be loaded.";
        }

        const generation = generationResult.status === "fulfilled"
            ? generationResult.value
            : null;
        $("analytics-generation-count").textContent = generation
            ? `${generation.records_generated_today} / ${generation.daily_target}`
            : "Unavailable";
        $("analytics-generation-detail").textContent = generation
            ? `${generation.completion_percentage}% of today's target · ${generation.generation_status}`
            : "The current generation state could not be loaded.";

        renderAnalyticsCharts(data);
        renderTopValidationIssues(data.top_validation_issues);
        renderAnalyticsLimitations(data.limitations);
        const startLabel = start.toLocaleString();
        const endLabel = end.toLocaleString();
        rangeStatus.textContent =
            `${startLabel} to ${endLabel} · ${data.granularity} buckets`;
        summary.textContent =
            `Showing ${totals.pipeline_runs} pipeline runs, ` +
            `${totals.messages_processed} Kafka messages, ` +
            `${totals.error_events} recorded error events, and ` +
            `${totals.retries} database retries for the selected period.`;
    } catch (error) {
        if (activeRoute !== "analytics" || requestId !== analyticsRequestId) {
            return;
        }
        console.error("Analytics error:", error);
        destroyAnalyticsCharts();
        summary.textContent = `Unable to load analytics: ${error.message}`;
        rangeStatus.textContent = "Refresh failed.";
    }
}


function destroyAnalyticsCharts() {
    [
        executionChart,
        qualityChart,
        analyticsStreamingChart,
        analyticsVolumeChart,
        analyticsErrorsChart
    ].forEach(chart => {
        if (chart) chart.destroy();
    });
    executionChart = null;
    qualityChart = null;
    analyticsStreamingChart = null;
    analyticsVolumeChart = null;
    analyticsErrorsChart = null;
}


function analyticsLabels(points, granularity) {
    return points.map(point => {
        const bucket = granularity === "hour"
            ? point.bucket.replace(" ", "T")
            : `${point.bucket}T00:00:00`;
        const value = new Date(`${bucket}Z`);
        return Number.isNaN(value.getTime())
            ? point.bucket
            : value.toLocaleString([], granularity === "hour"
                ? { month: "short", day: "numeric", hour: "numeric" }
                : { month: "short", day: "numeric" });
    });
}


function renderAnalyticsCharts(data) {
    destroyAnalyticsCharts();
    const labels = analyticsLabels(data.pipeline, data.granularity);
    const commonOptions = {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
            legend: {
                labels: { color: "#b9c7d9", usePointStyle: true, boxWidth: 8 }
            },
            tooltip: { enabled: true }
        },
        scales: {
            x: {
                ticks: { color: "#8293aa", maxRotation: 0, autoSkip: true },
                grid: { color: "#263449" }
            },
            y: {
                beginAtZero: true,
                ticks: { color: "#8293aa", precision: 0 },
                grid: { color: "#263449" }
            }
        }
    };

    executionChart = new Chart($("execution-chart"), {
        type: "bar",
        data: {
            labels,
            datasets: [
                {
                    type: "bar",
                    label: "Successful runs",
                    data: data.pipeline.map(point => point.successful),
                    backgroundColor: "#22c55e",
                    stack: "runs",
                    borderRadius: 3
                },
                {
                    type: "bar",
                    label: "Failed runs",
                    data: data.pipeline.map(point => point.failed),
                    backgroundColor: "#ef4444",
                    stack: "runs",
                    borderRadius: 3
                },
                {
                    type: "line",
                    label: "Success rate (%)",
                    data: data.pipeline.map(point => point.success_rate),
                    yAxisID: "rate",
                    borderColor: "#60a5fa",
                    backgroundColor: "#60a5fa",
                    pointRadius: 2,
                    tension: 0.25
                },
                {
                    type: "line",
                    label: "Average duration (ms)",
                    data: data.pipeline.map(point => point.average_duration_ms),
                    yAxisID: "duration",
                    borderColor: "#c084fc",
                    backgroundColor: "#c084fc",
                    pointRadius: 2,
                    tension: 0.25
                }
            ]
        },
        options: {
            ...commonOptions,
            scales: {
                ...commonOptions.scales,
                y: { ...commonOptions.scales.y, stacked: true, title: {
                    display: true, text: "Executions", color: "#94a3b8"
                } },
                rate: {
                    position: "right",
                    min: 0,
                    max: 100,
                    ticks: { color: "#60a5fa" },
                    grid: { drawOnChartArea: false },
                    title: { display: true, text: "Success rate (%)", color: "#60a5fa" }
                },
                duration: {
                    position: "right",
                    offset: true,
                    beginAtZero: true,
                    ticks: { color: "#c084fc" },
                    grid: { drawOnChartArea: false },
                    title: { display: true, text: "Duration (ms)", color: "#c084fc" }
                }
            }
        }
    });

    qualityChart = new Chart($("quality-chart"), {
        type: "bar",
        data: {
            labels: analyticsLabels(data.quality, data.granularity),
            datasets: [
                {
                    label: "Clean messages",
                    data: data.quality.map(point => point.clean_messages),
                    backgroundColor: "#22c55e",
                    stack: "quality",
                    borderRadius: 3
                },
                {
                    label: "Affected messages",
                    data: data.quality.map(point => point.affected_messages),
                    backgroundColor: "#f59e0b",
                    stack: "quality",
                    borderRadius: 3
                }
            ]
        },
        options: {
            ...commonOptions,
            scales: {
                ...commonOptions.scales,
                y: { ...commonOptions.scales.y, stacked: true, title: {
                    display: true, text: "Kafka messages", color: "#94a3b8"
                } }
            }
        }
    });

    analyticsStreamingChart = new Chart($("analytics-streaming-chart"), {
        type: "bar",
        data: {
            labels: analyticsLabels(data.streaming, data.granularity),
            datasets: [
                {
                    type: "bar",
                    label: "Messages / second",
                    data: data.streaming.map(point => point.throughput_per_second),
                    backgroundColor: "#3b82f6",
                    yAxisID: "throughput"
                },
                {
                    type: "line",
                    label: "Average latency (ms)",
                    data: data.streaming.map(point => point.average_latency_ms),
                    borderColor: "#f59e0b",
                    backgroundColor: "#f59e0b",
                    pointRadius: 2,
                    tension: 0.25,
                    yAxisID: "latency"
                },
                {
                    type: "line",
                    label: "P95 latency (ms)",
                    data: data.streaming.map(point => point.p95_latency_ms),
                    borderColor: "#f87171",
                    backgroundColor: "#f87171",
                    pointRadius: 2,
                    tension: 0.25,
                    yAxisID: "latency"
                },
                {
                    type: "line",
                    label: "Database retries",
                    data: data.streaming.map(point => point.retries),
                    borderColor: "#c084fc",
                    backgroundColor: "#c084fc",
                    borderDash: [4, 3],
                    pointRadius: 2,
                    tension: 0.25,
                    yAxisID: "retries"
                }
            ]
        },
        options: {
            ...commonOptions,
            scales: {
                x: commonOptions.scales.x,
                throughput: {
                    type: "linear",
                    position: "left",
                    beginAtZero: true,
                    ticks: { color: "#60a5fa" },
                    grid: { color: "#263449" },
                    title: { display: true, text: "Messages / second", color: "#60a5fa" }
                },
                latency: {
                    type: "linear",
                    position: "right",
                    beginAtZero: true,
                    ticks: { color: "#f59e0b" },
                    grid: { drawOnChartArea: false },
                    title: { display: true, text: "Latency (ms)", color: "#f59e0b" }
                },
                retries: {
                    type: "linear",
                    position: "right",
                    offset: true,
                    beginAtZero: true,
                    ticks: { color: "#c084fc", precision: 0 },
                    grid: { drawOnChartArea: false },
                    title: { display: true, text: "Retries", color: "#c084fc" }
                }
            }
        }
    });

    analyticsVolumeChart = new Chart($("analytics-volume-chart"), {
        type: "line",
        data: {
            labels,
            datasets: [
                {
                    label: "Pipeline executions",
                    data: data.pipeline.map(point =>
                        point.successful + point.failed + point.other
                    ),
                    borderColor: "#60a5fa",
                    backgroundColor: "#60a5fa",
                    pointRadius: 2,
                    tension: 0.25
                },
                {
                    label: "Kafka messages",
                    data: data.streaming.map(point => point.total_messages),
                    borderColor: "#a78bfa",
                    backgroundColor: "#a78bfa",
                    pointRadius: 2,
                    tension: 0.25
                },
                {
                    label: "Simulated-topic messages",
                    data: data.streaming.map(point => point.simulated_messages),
                    borderColor: "#34d399",
                    backgroundColor: "#34d399",
                    pointRadius: 2,
                    tension: 0.25
                }
            ]
        },
        options: commonOptions
    });

    const errorColors = [
        "#f87171", "#fbbf24", "#c084fc", "#60a5fa", "#34d399", "#fb7185"
    ];
    analyticsErrorsChart = new Chart($("analytics-errors-chart"), {
        type: "line",
        data: {
            labels: analyticsLabels(data.errors, data.granularity),
            datasets: data.error_categories.map((category, index) => ({
                label: category,
                data: data.errors.map(point =>
                    Number(point.categories[category] || 0)
                ),
                borderColor: errorColors[index % errorColors.length],
                backgroundColor: errorColors[index % errorColors.length],
                pointRadius: 2,
                tension: 0.2
            }))
        },
        options: commonOptions
    });
}


function renderTopValidationIssues(issues) {
    const list = $("analytics-top-issues");
    list.replaceChildren();
    if (!issues.length) {
        const empty = document.createElement("li");
        empty.className = "analytics-empty";
        empty.textContent = "No validation issues in this period.";
        list.appendChild(empty);
        return;
    }
    issues.forEach(item => {
        const row = document.createElement("li");
        row.append(document.createTextNode(item.issue));
        const count = document.createElement("strong");
        count.textContent = `${item.occurrences}`;
        row.appendChild(count);
        list.appendChild(row);
    });
}


function renderAnalyticsLimitations(limitations) {
    const list = $("analytics-limitations");
    list.replaceChildren();
    limitations.forEach(limitation => {
        const item = document.createElement("li");
        item.textContent = limitation;
        list.appendChild(item);
    });
}


function localDateTimeValue(value) {
    const local = new Date(value.getTime() - value.getTimezoneOffset() * 60000);
    return local.toISOString().slice(0, 16);
}


function setAnalyticsRange(hours) {
    const end = new Date();
    const start = new Date(end.getTime() - hours * 60 * 60 * 1000);
    $("analytics-start").value = localDateTimeValue(start);
    $("analytics-end").value = localDateTimeValue(end);
}


function initAnalyticsPage() {
    const refreshButton = $("analytics-refresh-button");
    const applyButton = $("analytics-apply-button");
    const rangeSelect = $("analytics-range");
    const startInput = $("analytics-start");
    const endInput = $("analytics-end");

    if (refreshButton) {
        refreshButton.addEventListener("click", loadAnalytics);
    }
    if (applyButton) {
        applyButton.addEventListener("click", loadAnalytics);
    }
    if (rangeSelect) {
        rangeSelect.addEventListener("change", () => {
            const hoursByRange = { "24h": 24, "7d": 168, "30d": 720 };
            const hours = hoursByRange[rangeSelect.value];
            if (hours) {
                setAnalyticsRange(hours);
                loadAnalytics();
            }
        });
    }
    [startInput, endInput].forEach(input => {
        if (input) {
            input.addEventListener("change", () => {
                rangeSelect.value = "custom";
            });
        }
    });

    setAnalyticsRange(168);
    loadAnalytics();
}


/* =========================================
   ANOMALY DETECTION - LOAD DATA
========================================= */

async function loadAnomalyDetection() {
    if (activeRoute !== "anomaly-detection") return;

    const statusElement = $("detection-status");
    const tableBody = $("anomaly-table-body");
    const countElement = $("anomaly-count");

    if (!statusElement || !tableBody || !countElement) return;

    statusElement.textContent = "Loading detection status...";

    tableBody.innerHTML = `
        <tr>
            <td colspan="4" class="empty-state">
                Loading anomaly records...
            </td>
        </tr>
    `;

    countElement.textContent = "Loading...";

    try {
        const data = await get("/quality-issues");

        if (activeRoute !== "anomaly-detection") return;

        if (data.message) {
            throw Error(data.message);
        }

        const issues = Array.isArray(data.issues)
            ? data.issues
            : [];

        const categories = {
            missing: 0,
            duplicate: 0,
            invalid: 0
        };

        issues.forEach(issue => {
            const issueType = String(
                issue.issue_type ??
                issue.type ??
                issue.issue ??
                ""
            ).toLowerCase();

            if (
                issueType.includes("missing") ||
                issueType.includes("null")
            ) {
                categories.missing++;

            } else if (issueType.includes("duplicate")) {
                categories.duplicate++;

            } else if (
                issueType.includes("invalid") ||
                issueType.includes("format") ||
                issueType.includes("outlier") ||
                issueType.includes("negative")
            ) {
                categories.invalid++;
            }
        });

        $("total-anomalies").textContent =
            data.total_issues ?? issues.length;

        $("missing-anomalies").textContent =
            categories.missing;

        $("duplicate-anomalies").textContent =
            categories.duplicate;

        $("invalid-anomalies").textContent =
            categories.invalid;

        statusElement.innerHTML = `
            <p><strong>Quality Analyzer:</strong> Available</p>
            <p><strong>Records Reviewed:</strong> ${issues.length}</p>
            <p><strong>Reported Issues:</strong>
                ${esc(data.total_issues ?? issues.length)}</p>
            <p><strong>Detection Method:</strong>
                Existing rule-based quality checks</p>
            <p><strong>ML Anomaly Detection:</strong>
                Not implemented yet</p>
        `;

        tableBody.innerHTML = "";

        if (issues.length === 0) {
            tableBody.innerHTML = `
                <tr>
                    <td colspan="4" class="empty-state">
                        No issues detected.
                    </td>
                </tr>
            `;
        } else {
            issues.forEach(issue => {
                const row = document.createElement("tr");

                const values = [
                    issue.product_id ?? issue.id ?? "-",

                    issue.issue_type ??
                    issue.type ??
                    issue.issue ??
                    "Quality issue",

                    issue.field ??
                    issue.column ??
                    "-",

                    issue.description ??
                    issue.message ??
                    "-"
                ];

                values.forEach(value => {
                    const cell = document.createElement("td");
                    cell.textContent = String(value);
                    row.appendChild(cell);
                });

                tableBody.appendChild(row);
            });
        }

        countElement.textContent =
            `${issues.length} records found`;

    } catch (error) {
        if (activeRoute !== "anomaly-detection") return;

        console.error("Anomaly Detection error:", error);

        $("total-anomalies").textContent = "--";
        $("missing-anomalies").textContent = "--";
        $("duplicate-anomalies").textContent = "--";
        $("invalid-anomalies").textContent = "--";

        statusElement.textContent =
            "Unable to load detection information: " + error.message;

        tableBody.innerHTML = `
            <tr>
                <td colspan="4" class="empty-state">
                    Unable to load anomaly records.
                </td>
            </tr>
        `;

        countElement.textContent = "Unable to load";
    }
}


/* =========================================
   INITIALIZE ANOMALY DETECTION PAGE
========================================= */

function initAnomalyDetectionPage() {
    const refreshButton = $("anomaly-refresh-button");

    if (refreshButton) {
        refreshButton.addEventListener(
            "click",
            loadAnomalyDetection
        );
    }

    loadAnomalyDetection();
}


/* =========================================
   ALERTS - LOAD DATA
========================================= */

async function loadAlerts() {
    if (activeRoute !== "alerts") return;

    const overview = $("alert-overview");
    const tableBody = $("alerts-table-body");
    const alertCount = $("alert-count");

    if (!overview || !tableBody || !alertCount) return;

    overview.textContent = "Loading alerts...";

    tableBody.innerHTML = `
        <tr>
            <td colspan="5" class="empty-state">
                Loading alerts...
            </td>
        </tr>
    `;

    alertCount.textContent = "Loading...";

    try {
        const data = await get("/quality-issues");

        if (activeRoute !== "alerts") return;

        if (data.message) {
            throw Error(data.message);
        }

        const issues = Array.isArray(data.issues)
            ? data.issues
            : [];

        let high = 0;
        let medium = 0;
        let low = 0;
        let unclassified = 0;

        const alertRecords = issues.map(issue => {
            const issueType = String(
                issue.issue_type ??
                issue.type ??
                issue.issue ??
                "Quality issue"
            );

            const normalized = issueType.toLowerCase();

            let priority;

            if (
                normalized.includes("invalid") ||
                normalized.includes("format") ||
                normalized.includes("outlier") ||
                normalized.includes("negative")
            ) {
                priority = "High";
                high++;

            } else if (
                normalized.includes("missing") ||
                normalized.includes("null")
            ) {
                priority = "Medium";
                medium++;

            } else if (normalized.includes("duplicate")) {
                priority = "Low";
                low++;

            } else {
                priority = "Unclassified";
                unclassified++;
            }

            return {
                id: issue.product_id ?? issue.id ?? "-",
                type: issueType,
                field: issue.field ?? issue.column ?? "-",
                description:
                    issue.description ??
                    issue.message ??
                    "-",
                priority
            };
        });

        // Update metric cards.
        $("total-alerts").textContent =
            data.total_issues ?? issues.length;

        $("high-alerts").textContent = high;
        $("medium-alerts").textContent = medium;
        $("low-alerts").textContent = low;

        // Alert overview.
        overview.innerHTML = `
            <p><strong>Total Detected Issues:</strong>
                ${issues.length}</p>

            <p><strong>High Priority:</strong> ${high}</p>

            <p><strong>Medium Priority:</strong> ${medium}</p>

            <p><strong>Low Priority:</strong> ${low}</p>

            <p><strong>Unclassified:</strong> ${unclassified}</p>

            <p><strong>Source:</strong>
                Existing quality-issues API</p>

            <p><strong>Notification System:</strong>
                Not implemented yet</p>
        `;

        // Alert details table.
        tableBody.innerHTML = "";

        if (alertRecords.length === 0) {
            tableBody.innerHTML = `
                <tr>
                    <td colspan="5" class="empty-state">
                        No alerts found.
                    </td>
                </tr>
            `;
        } else {
            alertRecords.forEach(alert => {
                const row = document.createElement("tr");

                const values = [
                    alert.id,
                    alert.type,
                    alert.field,
                    alert.priority,
                    alert.description
                ];

                values.forEach((value, index) => {
                    const cell = document.createElement("td");

                    if (index === 3) {
                        const badge = document.createElement("span");
                        badge.className = "status-badge";
                        badge.textContent = String(value);
                        cell.appendChild(badge);
                    } else {
                        cell.textContent = String(value);
                    }

                    row.appendChild(cell);
                });

                tableBody.appendChild(row);
            });
        }

        alertCount.textContent =
            `${alertRecords.length} alerts found`;

    } catch (error) {
        if (activeRoute !== "alerts") return;

        console.error("Alerts loading error:", error);

        $("total-alerts").textContent = "--";
        $("high-alerts").textContent = "--";
        $("medium-alerts").textContent = "--";
        $("low-alerts").textContent = "--";

        overview.textContent =
            "Unable to load alerts: " + error.message;

        tableBody.innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    Unable to load alerts.
                </td>
            </tr>
        `;

        alertCount.textContent = "Unable to load";
    }
}


/* =========================================
   INITIALIZE ALERTS PAGE
========================================= */

function initAlertsPage() {
    const refreshButton = $("alerts-refresh-button");

    if (refreshButton) {
        refreshButton.addEventListener("click", loadAlerts);
    }

    loadAlerts();
}


/* =========================================
   SHARED EVENT LISTENERS
========================================= */

// Mobile sidebar toggle.
$("menu-toggle").addEventListener("click", () => {
    $("sidebar").classList.toggle("open");
});


// Shared topbar refresh button.
$("refresh-button").addEventListener(
    "click",
    refreshCurrentPage
);


// Close sidebar when clicking navigation links.
document.querySelectorAll(".nav-link").forEach(link => {
    link.addEventListener("click", () => {
        $("sidebar").classList.remove("open");
    });
});


// Browser Back / Forward navigation.
window.addEventListener("hashchange", navigateToPage);


/* =========================================
   INITIALIZE APPLICATION
========================================= */

if (!window.location.hash) {
    window.location.hash = "#/dashboard";
} else {
    navigateToPage();
}
