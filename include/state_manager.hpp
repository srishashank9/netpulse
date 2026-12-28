#pragma once

#include "tcp_prober.hpp"
#include <hiredis/hiredis.h>
#include <mutex>
#include <string>

enum class AlertState {
    HEALTHY,
    DEGRADED,
    SUSPECT,
    DOWN
};

struct StateTransition {
    AlertState previous = AlertState::HEALTHY;
    AlertState current = AlertState::HEALTHY;
    bool changed = false;
    int consecutive_failures = 0;
};

std::string alert_state_to_string(AlertState state);

class StateManager {
public:
    StateManager(std::string redis_host = "127.0.0.1", int redis_port = 6379, int window_size = 3);
    ~StateManager();

    StateTransition record_probe(const ProbeResult& result);

    StateManager(const StateManager&) = delete;
    StateManager& operator=(const StateManager&) = delete;

private:
    bool ensure_connected();
    AlertState parse_state(const std::string& str) const;

    std::string host_;
    int port_;
    int window_size_;
    redisContext* ctx_ = nullptr;
    std::mutex redis_mutex_;
};
