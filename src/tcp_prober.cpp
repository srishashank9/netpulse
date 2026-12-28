#include "tcp_prober.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

std::string status_to_string(ProbeStatus status) {
    switch (status) {
        case ProbeStatus::HEALTHY:  return "HEALTHY";
        case ProbeStatus::DEGRADED: return "DEGRADED";
        case ProbeStatus::DOWN:     return "DOWN";
    }
    return "UNKNOWN";
}

ProbeResult probe_tcp(const ProbeTarget& target) {
    ProbeResult result;
    result.target_name = target.name;

    // 1. Resolve hostname to IP address
    addrinfo hints{};
    hints.ai_family = AF_INET;     // Support IPv4 and IPv6
    hints.ai_socktype = SOCK_STREAM; // TCP

    addrinfo* res = nullptr;
    std::string port_str = std::to_string(target.port);
    int gai_rc = getaddrinfo(target.host.c_str(), port_str.c_str(), &hints, &res);
    if (gai_rc != 0 || res == nullptr) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = std::string("DNS error: ") + gai_strerror(gai_rc);
        return result;
    }

    // 2. Create non-blocking Linux socket
    int sock = socket(res->ai_family, res->ai_socktype | SOCK_NONBLOCK, res->ai_protocol);
    if (sock < 0) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = std::string("Socket error: ") + std::strerror(errno);
        freeaddrinfo(res);
        return result;
    }

    // 3. Start timer and initiate non-blocking TCP handshake
    auto start_time = std::chrono::steady_clock::now();
    int conn_rc = connect(sock, res->ai_addr, res->ai_addrlen);
    freeaddrinfo(res);

    if (conn_rc < 0 && errno != EINPROGRESS) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = std::strerror(errno);
        close(sock);
        return result;
    }

    // 4. Wait up to hard_timeout_ms (2000ms) for handshake completion
    pollfd pfd{};
    pfd.fd = sock;
    pfd.events = POLLOUT;

    int poll_rc = poll(&pfd, 1, target.hard_timeout_ms);
    auto end_time = std::chrono::steady_clock::now();
    result.connect_latency_ms =
        std::chrono::duration<double, std::milli>(end_time - start_time).count();

    if (poll_rc == 0) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = "Timeout (ETIMEDOUT)";
        close(sock);
        return result;
    }
    if (poll_rc < 0) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = std::string("poll error: ") + std::strerror(errno);
        close(sock);
        return result;
    }

    // 5. Verify handshake succeeded without asynchronous socket error
    int so_error = 0;
    socklen_t so_len = sizeof(so_error);
    if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_error, &so_len) < 0 || so_error != 0) {
        result.status = ProbeStatus::DOWN;
        result.error_detail = (so_error != 0) ? std::strerror(so_error) : std::strerror(errno);
        close(sock);
        return result;
    }

    // 6. Extract kernel-level TCP diagnostics via TCP_INFO
    tcp_info info{};
    socklen_t info_len = sizeof(info);
    if (getsockopt(sock, IPPROTO_TCP, TCP_INFO, &info, &info_len) == 0) {
        result.kernel_rtt_ms = info.tcpi_rtt / 1000.0; // Kernel reports microseconds
        result.retransmits = info.tcpi_total_retrans;
    }

    close(sock);

    // 7. Apply two-tier SLA threshold check
    if (result.connect_latency_ms > target.latency_threshold_ms) {
        result.status = ProbeStatus::DEGRADED;
        result.error_detail = "Exceeded latency threshold";
    } else {
        result.status = ProbeStatus::HEALTHY;
    }

    return result;
}
