#include "api_server.hpp"
#include "httplib.h"
#include "json.hpp"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>

using json = nlohmann::json;

namespace {

double safe_stod(const char* s, double fallback = 0.0) {
    if (s == nullptr || *s == '\0') return fallback;
    try {
        return std::stod(s);
    } catch (...) {
        return fallback;
    }
}

int safe_stoi(const char* s, int fallback = 0) {
    if (s == nullptr || *s == '\0') return fallback;
    try {
        return std::stoi(s);
    } catch (...) {
        return fallback;
    }
}

std::string current_iso_timestamp() {
    auto now = std::chrono::system_clock::now();
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    std::tm tm_buf{};
    localtime_r(&t, &tm_buf);
    std::ostringstream oss;
    oss << std::put_time(&tm_buf, "%Y-%m-%d %H:%M:%S");
    return oss.str();
}

}  // namespace

ApiServer::ApiServer(std::string bind_host,
                     int bind_port,
                     std::vector<ProbeTarget> targets,
                     std::string redis_host,
                     int redis_port,
                     std::string pg_conninfo)
    : bind_host_(std::move(bind_host)),
      bind_port_(bind_port),
      targets_(std::move(targets)),
      redis_host_(std::move(redis_host)),
      redis_port_(redis_port),
      pg_conninfo_(std::move(pg_conninfo)),
      svr_(std::make_unique<httplib::Server>()) {
    svr_->Get("/", [this](const httplib::Request&, httplib::Response& res) {
        res.set_content(build_dashboard_html(), "text/html; charset=utf-8");
    });

    svr_->Get("/health", [](const httplib::Request&, httplib::Response& res) {
        json body = {{"status", "ok"}, {"service", "netpulse"}};
        res.set_content(body.dump(), "application/json");
    });

    auto status_handler = [this](const httplib::Request&, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_content(build_status_json(), "application/json");
    };
    svr_->Get("/status", status_handler);
    svr_->Get("/api/status", status_handler);

    auto history_handler = [this](const httplib::Request& req, httplib::Response& res) {
        int limit = 40;
        if (req.has_param("limit")) {
            limit = std::clamp(safe_stoi(req.get_param_value("limit").c_str(), 40), 1, 200);
        }
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_content(build_history_json(limit), "application/json");
    };
    svr_->Get("/history", history_handler);
    svr_->Get("/api/history", history_handler);

    server_thread_ = std::thread([this]() {
        if (!svr_->listen(bind_host_, bind_port_)) {
            std::cerr << "[API Error] Failed to bind HTTP server on "
                      << bind_host_ << ":" << bind_port_ << "\n";
        }
    });
}

ApiServer::~ApiServer() {
    if (svr_) {
        svr_->stop();
    }
    if (server_thread_.joinable()) {
        server_thread_.join();
    }
    {
        std::lock_guard<std::mutex> lock(redis_mutex_);
        if (redis_ctx_ != nullptr) {
            redisFree(redis_ctx_);
            redis_ctx_ = nullptr;
        }
    }
    {
        std::lock_guard<std::mutex> lock(pg_mutex_);
        if (pg_conn_ != nullptr) {
            PQfinish(pg_conn_);
            pg_conn_ = nullptr;
        }
    }
}

bool ApiServer::ensure_redis() {
    if (redis_ctx_ != nullptr && redis_ctx_->err == 0) {
        return true;
    }
    if (redis_ctx_ != nullptr) {
        redisFree(redis_ctx_);
        redis_ctx_ = nullptr;
    }
    timeval tv{1, 500000};
    redis_ctx_ = redisConnectWithTimeout(redis_host_.c_str(), redis_port_, tv);
    return (redis_ctx_ != nullptr && redis_ctx_->err == 0);
}

bool ApiServer::ensure_pg() {
    if (pg_conn_ != nullptr && PQstatus(pg_conn_) == CONNECTION_OK) {
        return true;
    }
    if (pg_conn_ != nullptr) {
        PQfinish(pg_conn_);
        pg_conn_ = nullptr;
    }
    pg_conn_ = PQconnectdb(pg_conninfo_.c_str());
    if (PQstatus(pg_conn_) != CONNECTION_OK) {
        PQfinish(pg_conn_);
        pg_conn_ = nullptr;
        return false;
    }
    return true;
}

std::string ApiServer::build_status_json() {
    std::lock_guard<std::mutex> lock(redis_mutex_);

    json root;
    root["timestamp"] = current_iso_timestamp();
    root["targets"] = json::array();

    int healthy = 0, degraded = 0, suspect = 0, down = 0;

    if (!ensure_redis()) {
        root["error"] = "Redis unavailable";
        return root.dump(2);
    }

    for (const auto& t : targets_) {
        std::string status_key = "netpulse:status:" + t.name;
        std::string window_key = "netpulse:window:" + t.name;

        json item;
        item["name"] = t.name;
        item["host"] = t.host;
        item["port"] = t.port;
        item["threshold_ms"] = t.latency_threshold_ms;
        item["state"] = "UNKNOWN";
        item["connect_ms"] = 0.0;
        item["kernel_rtt_ms"] = 0.0;
        item["retrans"] = 0;
        item["failures"] = 0;
        item["window"] = json::array();

        auto* hreply = static_cast<redisReply*>(
            redisCommand(redis_ctx_, "HGETALL %s", status_key.c_str()));
        if (hreply != nullptr) {
            if (hreply->type == REDIS_REPLY_ARRAY) {
                for (size_t i = 0; i + 1 < hreply->elements; i += 2) {
                    std::string field = hreply->element[i]->str ? hreply->element[i]->str : "";
                    const char* val = hreply->element[i + 1]->str ? hreply->element[i + 1]->str : "";
                    if (field == "state") item["state"] = val;
                    else if (field == "connect_ms") item["connect_ms"] = safe_stod(val);
                    else if (field == "kernel_rtt_ms") item["kernel_rtt_ms"] = safe_stod(val);
                    else if (field == "retrans") item["retrans"] = safe_stoi(val);
                    else if (field == "failures") item["failures"] = safe_stoi(val);
                }
            }
            freeReplyObject(hreply);
        }

        auto* lreply = static_cast<redisReply*>(
            redisCommand(redis_ctx_, "LRANGE %s 0 -1", window_key.c_str()));
        if (lreply != nullptr) {
            if (lreply->type == REDIS_REPLY_ARRAY) {
                for (size_t i = 0; i < lreply->elements; ++i) {
                    if (lreply->element[i]->str != nullptr) {
                        item["window"].push_back(std::string(lreply->element[i]->str));
                    }
                }
            }
            freeReplyObject(lreply);
        }

        std::string st = item["state"].get<std::string>();
        if (st == "HEALTHY") ++healthy;
        else if (st == "DEGRADED") ++degraded;
        else if (st == "SUSPECT") ++suspect;
        else if (st == "DOWN") ++down;

        root["targets"].push_back(std::move(item));
    }

    root["summary"] = {
        {"total", static_cast<int>(targets_.size())},
        {"healthy", healthy},
        {"degraded", degraded},
        {"suspect", suspect},
        {"down", down}
    };

    return root.dump(2);
}

std::string ApiServer::build_history_json(int limit) {
    std::lock_guard<std::mutex> lock(pg_mutex_);

    json root;
    root["probes"] = json::array();
    root["transitions"] = json::array();
    root["aggregates"] = json::array();

    if (!ensure_pg()) {
        root["error"] = "PostgreSQL unavailable";
        return root.dump(2);
    }

    // 1. Recent probe_history rows
    std::string limit_str = std::to_string(limit);
    const char* params[1] = {limit_str.c_str()};
    const char* history_sql =
        "SELECT id, cycle, target_name, probe_status, alert_state, "
        "ROUND(connect_latency_ms::numeric, 2), ROUND(kernel_rtt_ms::numeric, 2), "
        "retransmits, COALESCE(error_detail, ''), "
        "TO_CHAR(recorded_at, 'YYYY-MM-DD HH24:MI:SS') "
        "FROM probe_history ORDER BY id DESC LIMIT $1::int;";

    PGresult* res = PQexecParams(pg_conn_, history_sql, 1, nullptr, params, nullptr, nullptr, 0);
    if (PQresultStatus(res) == PGRES_TUPLES_OK) {
        int rows = PQntuples(res);
        for (int r = 0; r < rows; ++r) {
            root["probes"].push_back({
                {"id", safe_stoi(PQgetvalue(res, r, 0))},
                {"cycle", safe_stoi(PQgetvalue(res, r, 1))},
                {"target_name", PQgetvalue(res, r, 2)},
                {"probe_status", PQgetvalue(res, r, 3)},
                {"alert_state", PQgetvalue(res, r, 4)},
                {"connect_ms", safe_stod(PQgetvalue(res, r, 5))},
                {"kernel_rtt_ms", safe_stod(PQgetvalue(res, r, 6))},
                {"retransmits", safe_stoi(PQgetvalue(res, r, 7))},
                {"error_detail", PQgetvalue(res, r, 8)},
                {"recorded_at", PQgetvalue(res, r, 9)}
            });
        }
    }
    PQclear(res);

    // 2. Recent state_transitions rows
    const char* tr_sql =
        "SELECT id, cycle, target_name, from_state, to_state, consecutive_failures, "
        "TO_CHAR(transitioned_at, 'YYYY-MM-DD HH24:MI:SS') "
        "FROM state_transitions ORDER BY id DESC LIMIT 15;";

    PGresult* tr_res = PQexec(pg_conn_, tr_sql);
    if (PQresultStatus(tr_res) == PGRES_TUPLES_OK) {
        int rows = PQntuples(tr_res);
        for (int r = 0; r < rows; ++r) {
            root["transitions"].push_back({
                {"id", safe_stoi(PQgetvalue(tr_res, r, 0))},
                {"cycle", safe_stoi(PQgetvalue(tr_res, r, 1))},
                {"target_name", PQgetvalue(tr_res, r, 2)},
                {"from_state", PQgetvalue(tr_res, r, 3)},
                {"to_state", PQgetvalue(tr_res, r, 4)},
                {"consecutive_failures", safe_stoi(PQgetvalue(tr_res, r, 5))},
                {"transitioned_at", PQgetvalue(tr_res, r, 6)}
            });
        }
    }
    PQclear(tr_res);

    // 3. Per-target aggregate stats
    const char* agg_sql =
        "SELECT target_name, "
        "COUNT(*), "
        "ROUND(AVG(connect_latency_ms)::numeric, 2), "
        "ROUND(AVG(kernel_rtt_ms)::numeric, 2), "
        "ROUND(100.0 * SUM(CASE WHEN probe_status <> 'DOWN' THEN 1 ELSE 0 END) / COUNT(*), 1) "
        "FROM probe_history GROUP BY target_name ORDER BY target_name;";

    PGresult* agg_res = PQexec(pg_conn_, agg_sql);
    if (PQresultStatus(agg_res) == PGRES_TUPLES_OK) {
        int rows = PQntuples(agg_res);
        for (int r = 0; r < rows; ++r) {
            root["aggregates"].push_back({
                {"target_name", PQgetvalue(agg_res, r, 0)},
                {"total_probes", safe_stoi(PQgetvalue(agg_res, r, 1))},
                {"avg_connect_ms", safe_stod(PQgetvalue(agg_res, r, 2))},
                {"avg_rtt_ms", safe_stod(PQgetvalue(agg_res, r, 3))},
                {"availability_pct", safe_stod(PQgetvalue(agg_res, r, 4))}
            });
        }
    }
    PQclear(agg_res);

    return root.dump(2);
}

std::string ApiServer::build_dashboard_html() const {
    return R"HTML(<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NetPulse Synthetic Monitoring</title>
  <style>
    :root {
      --bg: #0b0f19;
      --card: #111827;
      --border: #1f2937;
      --text: #f3f4f6;
      --muted: #9ca3af;
      --green: #10b981;
      --amber: #f59e0b;
      --orange: #f97316;
      --red: #ef4444;
      --blue: #3b82f6;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 24px;
      line-height: 1.5;
    }
    .container { max-width: 1200px; margin: 0 auto; }
    header {
      display: flex; justify-content: space-between; align-items: center;
      margin-bottom: 24px; padding-bottom: 16px; border-bottom: 1px solid var(--border);
    }
    .title { display: flex; align-items: center; gap: 12px; }
    .pulse-dot {
      width: 12px; height: 12px; border-radius: 50%; background: var(--green);
      box-shadow: 0 0 12px var(--green); animation: pulse 2s infinite;
    }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.4; } }
    .meta { color: var(--muted); font-size: 0.875rem; display: flex; gap: 16px; align-items: center; }
    button {
      background: #1f2937; color: var(--text); border: 1px solid #374151;
      padding: 6px 14px; border-radius: 6px; cursor: pointer; font-size: 0.85rem;
    }
    button:hover { background: #374151; }
    .kpis {
      display: grid; grid-template-columns: repeat(5, 1fr); gap: 16px; margin-bottom: 24px;
    }
    .kpi {
      background: var(--card); border: 1px solid var(--border);
      border-radius: 10px; padding: 16px;
    }
    .kpi-label { color: var(--muted); font-size: 0.75rem; text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi-value { font-size: 1.75rem; font-weight: 700; margin-top: 4px; }
    .grid-2 { display: grid; grid-template-columns: 1.4fr 1fr; gap: 20px; margin-bottom: 24px; }
    .card {
      background: var(--card); border: 1px solid var(--border);
      border-radius: 10px; padding: 20px; margin-bottom: 24px;
    }
    .card h2 { font-size: 1rem; margin-bottom: 14px; color: #e5e7eb; }
    table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); }
    th { color: var(--muted); font-weight: 600; font-size: 0.78rem; text-transform: uppercase; }
    .badge {
      display: inline-block; padding: 2px 10px; border-radius: 999px;
      font-size: 0.75rem; font-weight: 700; letter-spacing: 0.03em;
    }
    .HEALTHY  { background: rgba(16,185,129,0.15); color: var(--green); }
    .DEGRADED { background: rgba(245,158,11,0.15); color: var(--amber); }
    .SUSPECT  { background: rgba(249,115,22,0.15); color: var(--orange); }
    .DOWN     { background: rgba(239,68,68,0.15);  color: var(--red); }
    .UNKNOWN  { background: rgba(156,163,175,0.15); color: var(--muted); }
    .win-box {
      display: inline-block; width: 18px; height: 18px; line-height: 18px;
      text-align: center; border-radius: 4px; font-size: 0.72rem; font-weight: 700; margin-right: 4px;
    }
    .win-1 { background: rgba(16,185,129,0.2); color: var(--green); }
    .win-0 { background: rgba(239,68,68,0.2); color: var(--red); }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    canvas { width: 100%; height: 220px; display: block; }
    @media (max-width: 900px) {
      .kpis { grid-template-columns: repeat(2, 1fr); }
      .grid-2 { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="title">
        <div class="pulse-dot"></div>
        <h1>NetPulse Telemetry</h1>
      </div>
      <div class="meta">
        <span id="last-updated">Connecting...</span>
        <button onclick="refreshAll()">Refresh Now</button>
      </div>
    </header>

    <div class="kpis">
      <div class="kpi"><div class="kpi-label">Targets</div><div class="kpi-value" id="kpi-total">-</div></div>
      <div class="kpi"><div class="kpi-label">Healthy</div><div class="kpi-value" style="color:var(--green)" id="kpi-healthy">-</div></div>
      <div class="kpi"><div class="kpi-label">Degraded</div><div class="kpi-value" style="color:var(--amber)" id="kpi-degraded">-</div></div>
      <div class="kpi"><div class="kpi-label">Suspect</div><div class="kpi-value" style="color:var(--orange)" id="kpi-suspect">-</div></div>
      <div class="kpi"><div class="kpi-label">Down</div><div class="kpi-value" style="color:var(--red)" id="kpi-down">-</div></div>
    </div>

    <div class="card">
      <h2>Live Probe Targets (Redis Sliding-Window State)</h2>
      <table>
        <thead>
          <tr>
            <th>Target</th>
            <th>Endpoint</th>
            <th>State</th>
            <th>Connect Latency</th>
            <th>Kernel RTT</th>
            <th>Retransmits</th>
            <th>Window (Newest &rarr; Oldest)</th>
          </tr>
        </thead>
        <tbody id="targets-body"></tbody>
      </table>
    </div>

    <div class="grid-2">
      <div class="card">
        <h2>Recent Connect Latency Trend (ms)</h2>
        <canvas id="latency-chart" width="640" height="220"></canvas>
      </div>
      <div class="card">
        <h2>State Transitions Audit Log (PostgreSQL)</h2>
        <table>
          <thead>
            <tr>
              <th>Target</th>
              <th>Transition</th>
              <th>Cycle</th>
              <th>Time</th>
            </tr>
          </thead>
          <tbody id="transitions-body"></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h2>Historical Availability &amp; Averages (PostgreSQL)</h2>
      <table>
        <thead>
          <tr>
            <th>Target</th>
            <th>Total Probes</th>
            <th>Availability</th>
            <th>Avg Connect (ms)</th>
            <th>Avg Kernel RTT (ms)</th>
          </tr>
        </thead>
        <tbody id="aggregates-body"></tbody>
      </table>
    </div>
  </div>

  <script>
    const COLORS = ['#3b82f6', '#10b981', '#f59e0b', '#a855f7', '#ec4899'];

    function drawChart(probes) {
      const canvas = document.getElementById('latency-chart');
      const ctx = canvas.getContext('2d');
      const W = canvas.width, H = canvas.height;
      ctx.clearRect(0, 0, W, H);

      const byTarget = {};
      [...probes].reverse().forEach(p => {
        if (!byTarget[p.target_name]) byTarget[p.target_name] = [];
        byTarget[p.target_name].push(p.connect_ms);
      });

      const names = Object.keys(byTarget);
      if (names.length === 0) return;

      let maxVal = 100;
      names.forEach(n => byTarget[n].forEach(v => { if (v > maxVal) maxVal = v; }));
      maxVal = Math.ceil(maxVal * 1.15);

      const padL = 48, padR = 16, padT = 26, padB = 24;
      const plotW = W - padL - padR, plotH = H - padT - padB;

      ctx.strokeStyle = '#1f2937';
      ctx.fillStyle = '#9ca3af';
      ctx.font = '11px monospace';
      for (let i = 0; i <= 4; i++) {
        const y = padT + (plotH * i / 4);
        const val = Math.round(maxVal * (1 - i / 4));
        ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(W - padR, y); ctx.stroke();
        ctx.fillText(val + 'ms', 4, y + 4);
      }

      names.forEach((name, idx) => {
        const pts = byTarget[name];
        const color = COLORS[idx % COLORS.length];
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.beginPath();
        pts.forEach((v, i) => {
          const x = padL + (pts.length === 1 ? plotW / 2 : (plotW * i / (pts.length - 1)));
          const y = padT + plotH - (v / maxVal) * plotH;
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();

        ctx.fillStyle = color;
        ctx.fillRect(padL + idx * 115, 6, 10, 10);
        ctx.fillStyle = '#e5e7eb';
        ctx.fillText(name, padL + idx * 115 + 14, 15);
      });
    }

    async function refreshAll() {
      try {
        const [stRes, histRes] = await Promise.all([
          fetch('/api/status'),
          fetch('/api/history?limit=40')
        ]);
        const st = await stRes.json();
        const hist = await histRes.json();

        document.getElementById('last-updated').textContent = 'Updated: ' + st.timestamp;
        if (st.summary) {
          document.getElementById('kpi-total').textContent = st.summary.total;
          document.getElementById('kpi-healthy').textContent = st.summary.healthy;
          document.getElementById('kpi-degraded').textContent = st.summary.degraded;
          document.getElementById('kpi-suspect').textContent = st.summary.suspect;
          document.getElementById('kpi-down').textContent = st.summary.down;
        }

        const tbody = document.getElementById('targets-body');
        tbody.innerHTML = (st.targets || []).map(t => {
          const pills = (t.window || []).map(w =>
            `<span class="win-box win-${w}">${w}</span>`
          ).join('');
          return `<tr>
            <td><strong>${t.name}</strong></td>
            <td class="mono">${t.host}:${t.port}</td>
            <td><span class="badge ${t.state}">${t.state}</span></td>
            <td class="mono">${t.connect_ms.toFixed(2)} ms</td>
            <td class="mono">${t.kernel_rtt_ms.toFixed(2)} ms</td>
            <td class="mono">${t.retrans}</td>
            <td>${pills || '-'}</td>
          </tr>`;
        }).join('');

        const trBody = document.getElementById('transitions-body');
        trBody.innerHTML = (hist.transitions || []).length === 0
          ? '<tr><td colspan="4" style="color:var(--muted)">No transitions recorded yet</td></tr>'
          : hist.transitions.map(tr => `<tr>
              <td><strong>${tr.target_name}</strong></td>
              <td><span class="badge ${tr.from_state}">${tr.from_state}</span> &rarr; <span class="badge ${tr.to_state}">${tr.to_state}</span></td>
              <td class="mono">#${tr.cycle}</td>
              <td class="mono">${tr.transitioned_at}</td>
            </tr>`).join('');

        const aggBody = document.getElementById('aggregates-body');
        aggBody.innerHTML = (hist.aggregates || []).map(a => `<tr>
          <td><strong>${a.target_name}</strong></td>
          <td class="mono">${a.total_probes}</td>
          <td class="mono">${a.availability_pct}%</td>
          <td class="mono">${a.avg_connect_ms.toFixed(2)} ms</td>
          <td class="mono">${a.avg_rtt_ms.toFixed(2)} ms</td>
        </tr>`).join('');

        drawChart(hist.probes || []);
      } catch (err) {
        document.getElementById('last-updated').textContent = 'Disconnected (retrying...)';
      }
    }

    refreshAll();
    setInterval(refreshAll, 3000);
  </script>
</body>
</html>)HTML";
}
