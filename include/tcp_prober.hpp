#pragma once

#include <cstdint>
#include <string>

enum class ProbeStatus {
    HEALTHY,
    DEGRADED,
    DOWN
};

struct ProbeTarget {
    std::string name;
    std::string host;
    int port;
    int latency_threshold_ms = 200; // Degraded SLA limit
    int hard_timeout_ms = 2000;     // Hard socket cutoff
};

struct ProbeResult {
    std::string target_name;
    ProbeStatus status = ProbeStatus::DOWN;
    double connect_latency_ms = 0.0;
    double kernel_rtt_ms = 0.0;
    uint32_t retransmits = 0;
    std::string error_detail;
};

ProbeResult probe_tcp(const ProbeTarget& target);
std::string status_to_string(ProbeStatus status);
