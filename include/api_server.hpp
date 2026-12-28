#pragma once

#include "tcp_prober.hpp"

#include <hiredis/hiredis.h>
#include <libpq-fe.h>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace httplib {
class Server;
}

class ApiServer {
public:
    ApiServer(std::string bind_host,
              int bind_port,
              std::vector<ProbeTarget> targets,
              std::string redis_host,
              int redis_port,
              std::string pg_conninfo);
    ~ApiServer();

    ApiServer(const ApiServer&) = delete;
    ApiServer& operator=(const ApiServer&) = delete;

private:
    bool ensure_redis();
    bool ensure_pg();

    std::string build_status_json();
    std::string build_history_json(int limit);
    std::string build_dashboard_html() const;

    std::string bind_host_;
    int bind_port_;
    std::vector<ProbeTarget> targets_;

    std::string redis_host_;
    int redis_port_;
    redisContext* redis_ctx_ = nullptr;
    std::mutex redis_mutex_;

    std::string pg_conninfo_;
    PGconn* pg_conn_ = nullptr;
    std::mutex pg_mutex_;

    std::unique_ptr<httplib::Server> svr_;
    std::thread server_thread_;
};
