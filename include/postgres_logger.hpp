#pragma once

#include "state_manager.hpp"
#include "tcp_prober.hpp"

#include <atomic>
#include <condition_variable>
#include <libpq-fe.h>
#include <mutex>
#include <queue>
#include <string>
#include <thread>

struct LogRecord {
    int cycle;
    ProbeResult result;
    StateTransition transition;
};

class PostgresLogger {
public:
    explicit PostgresLogger(std::string conninfo);
    ~PostgresLogger();

    void enqueue(int cycle, const ProbeResult& result, const StateTransition& transition);

    PostgresLogger(const PostgresLogger&) = delete;
    PostgresLogger& operator=(const PostgresLogger&) = delete;

private:
    bool ensure_connected();
    void writer_loop();
    void insert_record(const LogRecord& rec);

    std::string conninfo_;
    PGconn* conn_ = nullptr;

    std::queue<LogRecord> queue_;
    std::mutex queue_mutex_;
    std::condition_variable cv_;
    std::atomic<bool> stop_{false};
    std::thread writer_thread_;
};
