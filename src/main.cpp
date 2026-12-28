#include "api_server.hpp"
#include "json.hpp"
#include "postgres_logger.hpp"
#include "state_manager.hpp"
#include "tcp_prober.hpp"
#include "thread_pool.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using json = nlohmann::json;

namespace {

std::mutex cout_mutex;
std::atomic<bool> g_running{true};

void handle_sigint(int) {
    g_running = false;
}

std::string get_env_or(const char* key, const std::string& fallback) {
    const char* val = std::getenv(key);
    if (val == nullptr || *val == '\0') {
        return fallback;
    }
    return std::string(val);
}

std::string get_env_required(const char* key) {
    const char* val = std::getenv(key);
    if (val == nullptr || *val == '\0') {
        throw std::runtime_error(std::string("Missing required environment variable: ") + key);
    }
    return std::string(val);
}

int get_env_int(const char* key, int fallback, int min_val, int max_val) {
    const char* val = std::getenv(key);
    if (val == nullptr || *val == '\0') {
        return fallback;
    }
    const std::string raw(val);
    int parsed = 0;
    try {
        std::size_t idx = 0;
        parsed = std::stoi(raw, &idx);
        if (idx != raw.size()) {
            throw std::invalid_argument("trailing characters");
        }
    } catch (...) {
        throw std::runtime_error(std::string("Invalid integer for ") + key + ": " + raw);
    }
    if (parsed < min_val || parsed > max_val) {
        throw std::runtime_error(std::string("Out-of-range value for ") + key + ": " + raw);
    }
    return parsed;
}

std::string escape_pg_value(const std::string& value) {
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('\'');
    for (char ch : value) {
        if (ch == '\\' || ch == '\'') {
            out.push_back('\\');
        }
        out.push_back(ch);
    }
    out.push_back('\'');
    return out;
}

std::vector<ProbeTarget> load_targets(const std::string& path) {
    std::ifstream file(path);
    if (!file.is_open()) {
        throw std::runtime_error("Cannot open targets config file: " + path);
    }

    json doc = json::parse(file);
    if (!doc.contains("targets") || !doc["targets"].is_array() || doc["targets"].empty()) {
        throw std::runtime_error("Targets config must contain a non-empty 'targets' array");
    }

    std::vector<ProbeTarget> targets;
    targets.reserve(doc["targets"].size());
    for (const auto& item : doc["targets"]) {
        const std::string name = item.at("name").get<std::string>();
        const std::string host = item.at("host").get<std::string>();
        const int port = item.at("port").get<int>();
        const int threshold_ms = item.at("latency_threshold_ms").get<int>();
        const int timeout_ms = item.value("hard_timeout_ms", 2000);

        if (name.empty() || host.empty()) {
            throw std::runtime_error("Target name and host must be non-empty");
        }
        if (port < 1 || port > 65535) {
            throw std::runtime_error("Invalid port for target '" + name + "': " + std::to_string(port));
        }
        if (threshold_ms <= 0 || timeout_ms <= 0) {
            throw std::runtime_error("Thresholds/timeouts must be positive for target '" + name + "'");
        }

        targets.emplace_back(name, host, port, threshold_ms, timeout_ms);
    }
    return targets;
}

}  // namespace

int main() {
    std::signal(SIGINT, handle_sigint);
    std::signal(SIGTERM, handle_sigint);

    try {
        const std::string targets_file = get_env_or("TARGETS_FILE", "config/targets.json");
        const std::string redis_host = get_env_or("REDIS_HOST", "127.0.0.1");
        const int redis_port = get_env_int("REDIS_PORT", 6379, 1, 65535);

        const std::string pg_host = get_env_or("PG_HOST", "127.0.0.1");
        const int pg_port = get_env_int("PG_PORT", 5432, 1, 65535);
        const std::string pg_db = get_env_or("PG_DB", "netpulse");
        const std::string pg_user = get_env_or("PG_USER", "netpulse");
        const std::string pg_password = get_env_required("PG_PASSWORD");

        const std::string api_host = get_env_or("API_HOST", "0.0.0.0");
        const int api_port = get_env_int("API_PORT", 8080, 1, 65535);

        const int probe_interval_ms = get_env_int("PROBE_INTERVAL_MS", 3000, 500, 300000);
        const int window_size = get_env_int("WINDOW_SIZE", 3, 1, 20);

        const std::vector<ProbeTarget> targets = load_targets(targets_file);
        const int default_workers = std::clamp(static_cast<int>(targets.size()), 1, 32);
        const int worker_threads = get_env_int("WORKER_THREADS", default_workers, 1, 64);

        const std::string pg_conninfo =
            "host=" + escape_pg_value(pg_host) +
            " port=" + escape_pg_value(std::to_string(pg_port)) +
            " dbname=" + escape_pg_value(pg_db) +
            " user=" + escape_pg_value(pg_user) +
            " password=" + escape_pg_value(pg_password);

        StateManager state_mgr(redis_host, redis_port, window_size);
        PostgresLogger pg_logger(pg_conninfo);
        ApiServer api_server(api_host, api_port, targets, redis_host, redis_port, pg_conninfo);
        ThreadPool pool(worker_threads);

        std::cout << "NetPulse Engine started (" << targets.size() << " targets, "
                  << worker_threads << " workers, interval " << probe_interval_ms << "ms).\n"
                  << "Config: " << targets_file
                  << " | Redis: " << redis_host << ":" << redis_port
                  << " | PG: " << pg_host << ":" << pg_port << "/" << pg_db << "\n"
                  << "Dashboard & API: http://localhost:" << api_port << "\n"
                  << "Press Ctrl+C to stop.\n\n";

        int cycle = 0;
        const int sleep_ticks = std::max(1, probe_interval_ms / 100);
        while (g_running.load()) {
            ++cycle;
            {
                std::lock_guard<std::mutex> lock(cout_mutex);
                std::cout << "=== Probe Cycle " << cycle << " ===\n";
            }

            for (const auto& target : targets) {
                pool.enqueue([target, cycle, window_size, &state_mgr, &pg_logger]() {
                    ProbeResult res = probe_tcp(target);
                    StateTransition tr = state_mgr.record_probe(res);
                    pg_logger.enqueue(cycle, res, tr);

                    std::lock_guard<std::mutex> lock(cout_mutex);
                    std::cout << std::fixed << std::setprecision(2)
                              << "[C" << cycle << "] "
                              << "[" << std::left << std::setw(8) << alert_state_to_string(tr.current) << "] "
                              << std::setw(15) << res.target_name
                              << " | Connect: " << std::setw(6) << res.connect_latency_ms << " ms"
                              << " | RTT: " << std::setw(6) << res.kernel_rtt_ms << " ms"
                              << " | Fails: " << tr.consecutive_failures << "/" << window_size;

                    if (tr.changed) {
                        std::cout << "  <-- STATE CHANGE: "
                                  << alert_state_to_string(tr.previous)
                                  << " -> "
                                  << alert_state_to_string(tr.current);
                    }
                    std::cout << "\n";
                });
            }

            for (int i = 0; i < sleep_ticks && g_running.load(); ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }

        std::cout << "\nStopping HTTP server, flushing PostgreSQL queue, and shutting down...\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "[Config Error] " << ex.what() << "\n";
        return 1;
    }
}
