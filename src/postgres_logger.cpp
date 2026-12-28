#include "postgres_logger.hpp"

#include <iostream>

PostgresLogger::PostgresLogger(std::string conninfo)
    : conninfo_(std::move(conninfo)) {
    ensure_connected();
    writer_thread_ = std::thread(&PostgresLogger::writer_loop, this);
}

PostgresLogger::~PostgresLogger() {
    stop_.store(true);
    cv_.notify_all();
    if (writer_thread_.joinable()) {
        writer_thread_.join();
    }
    if (conn_ != nullptr) {
        PQfinish(conn_);
        conn_ = nullptr;
    }
}

bool PostgresLogger::ensure_connected() {
    if (conn_ != nullptr && PQstatus(conn_) == CONNECTION_OK) {
        return true;
    }
    if (conn_ != nullptr) {
        PQfinish(conn_);
        conn_ = nullptr;
    }

    conn_ = PQconnectdb(conninfo_.c_str());
    if (PQstatus(conn_) != CONNECTION_OK) {
        std::cerr << "[Postgres Error] Connection failed: "
                  << PQerrorMessage(conn_) << "\n";
        PQfinish(conn_);
        conn_ = nullptr;
        return false;
    }
    return true;
}

void PostgresLogger::enqueue(int cycle, const ProbeResult& result, const StateTransition& transition) {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        queue_.push(LogRecord{cycle, result, transition});
    }
    cv_.notify_one();
}

void PostgresLogger::writer_loop() {
    while (true) {
        std::queue<LogRecord> batch;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            cv_.wait(lock, [this]() {
                return stop_.load() || !queue_.empty();
            });

            if (stop_.load() && queue_.empty()) {
                break;
            }
            std::swap(batch, queue_);
        }

        while (!batch.empty()) {
            insert_record(batch.front());
            batch.pop();
        }
    }
}

void PostgresLogger::insert_record(const LogRecord& rec) {
    if (!ensure_connected()) {
        return;
    }

    std::string cycle_str = std::to_string(rec.cycle);
    std::string probe_status_str = status_to_string(rec.result.status);
    std::string alert_state_str = alert_state_to_string(rec.transition.current);
    std::string connect_str = std::to_string(rec.result.connect_latency_ms);
    std::string rtt_str = std::to_string(rec.result.kernel_rtt_ms);
    std::string retrans_str = std::to_string(rec.result.retransmits);

    const char* paramValues[8] = {
        cycle_str.c_str(),
        rec.result.target_name.c_str(),
        probe_status_str.c_str(),
        alert_state_str.c_str(),
        connect_str.c_str(),
        rtt_str.c_str(),
        retrans_str.c_str(),
        rec.result.error_detail.empty() ? nullptr : rec.result.error_detail.c_str()
    };

    const char* insert_history_sql =
        "INSERT INTO probe_history "
        "(cycle, target_name, probe_status, alert_state, connect_latency_ms, kernel_rtt_ms, retransmits, error_detail) "
        "VALUES ($1::int, $2, $3, $4, $5::float8, $6::float8, $7::int, $8);";

    PGresult* res = PQexecParams(
        conn_, insert_history_sql, 8, nullptr, paramValues, nullptr, nullptr, 0);
    if (PQresultStatus(res) != PGRES_COMMAND_OK) {
        std::cerr << "[Postgres Error] probe_history insert failed: "
                  << PQerrorMessage(conn_) << "\n";
    }
    PQclear(res);

    if (rec.transition.changed) {
        std::string from_str = alert_state_to_string(rec.transition.previous);
        std::string to_str = alert_state_to_string(rec.transition.current);
        std::string fails_str = std::to_string(rec.transition.consecutive_failures);

        const char* trValues[5] = {
            cycle_str.c_str(),
            rec.result.target_name.c_str(),
            from_str.c_str(),
            to_str.c_str(),
            fails_str.c_str()
        };

        const char* insert_tr_sql =
            "INSERT INTO state_transitions "
            "(cycle, target_name, from_state, to_state, consecutive_failures) "
            "VALUES ($1::int, $2, $3, $4, $5::int);";

        PGresult* tr_res = PQexecParams(
            conn_, insert_tr_sql, 5, nullptr, trValues, nullptr, nullptr, 0);
        if (PQresultStatus(tr_res) != PGRES_COMMAND_OK) {
            std::cerr << "[Postgres Error] state_transitions insert failed: "
                      << PQerrorMessage(conn_) << "\n";
        }
        PQclear(tr_res);
    }
}
