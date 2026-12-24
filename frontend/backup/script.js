
const API_BASE = window.location.origin;
const REFRESH_MS = 10000;

let allHistory = [];
let filteredHistory = [];
let trendChart = null;
let statusChart = null;

const $ = id => document.getElementById(id);


// FORMAT DATE
function fmt(v) {
    if (!v) return "—";

    const d = new Date(v);

    return Number.isNaN(d.getTime())
        ? String(v).replace("T", " ")
        : d.toLocaleString();
}


// FORMAT DAY
function day(v) {
    const d = new Date(v);

    return Number.isNaN(d.getTime())
        ? ""
        : `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,"0")}-${String(d.getDate()).padStart(2,"0")}`;
}


// HTML ESCAPE
function esc(v) {
    return String(v).replace(/[&<>"']/g, c => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    }[c]));
}


// STATUS TYPE
function type(s) {
    s = String(s || "").toLowerCase();

    return ["success", "completed"].includes(s)
        ? "success"
        : ["failed", "failure", "error"].includes(s)
        ? "failed"
        : "other";
}


// API REQUEST
async function get(path) {
    const r = await fetch(API_BASE + path, {
        headers: { Accept: "application/json" }
    });

    if (!r.ok) {
        throw Error(`${path} returned HTTP ${r.status}`);
    }

    return r.json();
}


// CONNECTION STATUS
function connection(ok, msg = "") {

    $("api-status").textContent = ok ? "Running" : "Offline";

    $("api-hint").textContent = ok
        ? "FastAPI is reachable"
        : msg;

    $("sidebar-connection").textContent = ok
        ? "API Connected"
        : "API Disconnected";

    $("sidebar-dot").style.background = ok
        ? "#20c879"
        : "#ef4444";

    $("sidebar-connection").parentElement.classList.toggle(
        "offline", !ok
    );

    $("last-updated").textContent =
        new Date().toLocaleString();
}


// HISTORY DATA
function rowsOf(p) {
    return Array.isArray(p)
        ? p
        : (p["Execution history"] ||
           p.execution_history ||
           p.history || []);
}


// RENDER HISTORY
function render(rows) {

    const body = $("history-body");

    if (!rows.length) {
        body.innerHTML =
            '<tr><td colspan="5" class="empty-state">No execution records found for this filter.</td></tr>';

        $("history-count").textContent = "0 records";
        return;
    }

    body.innerHTML = rows.map(r => {

        const t = type(r.status);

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
                <span class="status-badge ${t === "success" ? "" : t}">
                    ${esc(r.status || "Unknown")}
                </span>
            </td>
            <td title="${esc(err)}">
                ${esc(err.length > 42 ? err.slice(0,39) + "..." : err)}
            </td>
        </tr>
        `;

    }).join("");

    $("history-count").textContent =
        `${rows.length} record${rows.length === 1 ? "" : "s"}`;
}


// CHARTS
function charts(success, failed, other, rows) {

    $("legend-success").textContent = success;
    $("legend-failed").textContent = failed;
    $("legend-other").textContent = other;

    $("success-percent").textContent =
        (rows.length ? Math.round(success / rows.length * 100) : 0) + "%";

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

            const k = day(d);

            map.set(k, (map.get(k) || 0) + 1);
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
                data: labels.map(k => map.get(k)),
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
                    grid: {
                        color: "#edf1f6"
                    }
                }
            }
        }
    });
}


// FILTER HISTORY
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

    const ok = filteredHistory.filter(
        r => type(r.status) === "success"
    ).length;

    const fail = filteredHistory.filter(
        r => type(r.status) === "failed"
    ).length;

    charts(
        ok,
        fail,
        filteredHistory.length - ok - fail,
        filteredHistory
    );

    $("successful-runs").textContent = ok;
    $("failed-runs").textContent = fail;
    $("total-runs").textContent = filteredHistory.length;

    $("alert-count").textContent = fail;

    $("alert-count").style.display =
        fail ? "inline-block" : "none";

    const last = [...filteredHistory].sort(
        (a, b) => new Date(b.start_time) - new Date(a.start_time)
    )[0];

    $("last-run").textContent =
        last ? fmt(last.start_time) : "No runs yet";

    $("run-message").classList.remove("error");
}


// DATA QUALITY REPORT
async function loadQualityReport() {

    const status = $("quality-status");

    try {

        const report = await get("/quality-report");

        if (report.message) {
            status.textContent = report.message;
            return;
        }

        // SUMMARY METRICS

        $("quality-total").textContent =
            report.total_records ?? 0;

        $("quality-clean").textContent =
            report.clean_records ?? 0;

        $("quality-affected").textContent =
            report.affected_records ?? 0;

        $("quality-score").textContent =
            `${report.data_quality_score ?? 0}%`;


        // MISSING VALUES

        $("missing-count").textContent =
            report.total_missing_values ?? 0;


        // DUPLICATES

        $("duplicate-count").textContent =
            report.duplicate_records ?? 0;

        $("duplicate-id-count").textContent =
            report.duplicate_ids ?? 0;


        // INVALID FORMATS

        const formats = report.invalid_formats || {};

        const totalInvalidFormats = Object.values(formats)
            .reduce((sum, value) => sum + Number(value || 0), 0);

        $("invalid-format-count").textContent =
            totalInvalidFormats;


        // INVALID PRICES AND STOCK

        $("invalid-price-count").textContent =
            report.invalid_prices ?? 0;

        $("invalid-stock-count").textContent =
            report.invalid_stock ?? 0;


        status.textContent = "Report Loaded";

    } catch (error) {

        status.textContent = "Unable to load quality report";

        console.error("Quality report error:", error);
    }
}


// DETAILED DATA QUALITY ISSUES
async function loadQualityIssues() {

    const body = $("quality-issues-body");
    const total = $("total-quality-issues");

    if (!body || !total) {
        console.warn("Quality issues table elements not found.");
        return;
    }

    try {

        const data = await get("/quality-issues");

        const issues = Array.isArray(data.issues)
            ? data.issues
            : [];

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


// LOAD DASHBOARD
async function load() {

    try {

        const [s, h] = await Promise.all([
            get("/pipeline/status"),
            get("/pipeline/history")
        ]);

        connection(true);

        $("total-products").textContent =
            s.total_products ?? 0;

        $("database-status").textContent =
            s.db_status || s.database_status || "Connected";

        allHistory = rowsOf(h).sort(
            (a, b) => new Date(b.start_time) - new Date(a.start_time)
        );

        filter();

    } catch (e) {

        connection(false, e.message);

        $("database-status").textContent = "Unavailable";

        $("history-body").innerHTML = `
            <tr>
                <td colspan="5" class="empty-state">
                    ${esc(e.message)}. Start FastAPI and refresh.
                </td>
            </tr>
        `;
    }

    // Load quality information independently
    await Promise.all([
        loadQualityReport(),
        loadQualityIssues()
    ]);
}


// RUN PIPELINE
async function run() {

    const b = $("run-button");
    const m = $("run-message");

    b.disabled = true;
    b.textContent = "Running pipeline...";

    $("run-state").innerHTML = "<i></i> Running";
    $("run-state").classList.add("busy");

    m.textContent =
        "Pipeline execution started. Please wait...";

    m.classList.remove("error");

    try {

        const r = await fetch(API_BASE + "/pipeline/run", {
            method: "POST",
            headers: { Accept: "application/json" }
        });

        const data = await r.json().catch(() => ({}));

        if (!r.ok) {
            throw Error(data.detail || `HTTP ${r.status}`);
        }

        m.textContent =
            data.message || "Pipeline execution completed!";

        await load();

    } catch (e) {

        m.textContent = "Pipeline failed: " + e.message;
        m.classList.add("error");

    } finally {

        b.disabled = false;
        b.innerHTML = "<span>▶</span> Run Pipeline";

        $("run-state").innerHTML = "<i></i> Ready to Run";
        $("run-state").classList.remove("busy");
    }
}


// DOWNLOAD CSV
function csv() {

    if (!filteredHistory.length) {

        $("run-message").textContent =
            "There are no records to download.";

        return;
    }

    const cols = [
        "run_id",
        "start_time",
        "end_time",
        "status",
        "error_message"
    ];

    const cell = v =>
        '"' + String(v ?? "").replace(/"/g, '""') + '"';

    const data = [
        cols.join(","),
        ...filteredHistory.map(
            r => cols.map(c => cell(r[c])).join(",")
        )
    ].join("\r\n");

    const url = URL.createObjectURL(
        new Blob([data], {
            type: "text/csv;charset=utf-8"
        })
    );

    const a = document.createElement("a");

    a.href = url;
    a.download = "pipeline_execution_history.csv";
    a.click();

    URL.revokeObjectURL(url);
}


// EVENT LISTENERS

$("run-button").addEventListener("click", run);

$("refresh-button").addEventListener("click", load);

$("apply-filter").addEventListener("click", filter);

$("clear-filter").addEventListener("click", () => {

    $("start-date").value = "";
    $("end-date").value = "";

    filter();
});

$("download-button").addEventListener("click", csv);

$("trend-range").addEventListener("change", filter);

$("menu-toggle").addEventListener("click", () =>
    $("sidebar").classList.toggle("open")
);


// NAVIGATION

document.querySelectorAll(".nav-link").forEach(a => {

    a.addEventListener("click", e => {

        e.preventDefault();

        document.querySelectorAll(".nav-link").forEach(n =>
            n.classList.remove("active")
        );

        a.classList.add("active");

        $("sidebar").classList.remove("open");

        const s = a.dataset.section;
        const n = $("module-notice");

        if ([
            "dashboard",
            "pipeline-runs",
            "analytics",
            "data-sources",
            "quality-checks"
        ].includes(s)) {

            n.hidden = true;

            const target =
                s === "pipeline-runs"
                    ? "execution-history"
                    : s === "analytics"
                    ? "analytics"
                    : s === "data-sources"
                    ? "data-sources"
                    : s === "quality-checks"
                    ? "quality-checks"
                    : "dashboard";

            $(target).scrollIntoView({
                behavior: "smooth"
            });

        } else {

            n.hidden = false;
            $("notice-title").textContent = a.textContent.trim();

            n.scrollIntoView({
                behavior: "smooth"
            });
        }
    });
});


// INITIAL LOAD
load();

// AUTOMATIC REFRESH
setInterval(load, REFRESH_MS);
