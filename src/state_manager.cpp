#include "state_manager.hpp"

#include <iostream>

std::string alert_state_to_string(AlertState state) {
    switch (state) {
        case AlertState::HEALTHY:  return "HEALTHY";
        case AlertState::DEGRADED: return "DEGRADED";
        case AlertState::SUSPECT:  return "SUSPECT";
        case AlertState::DOWN:     return "DOWN";
    }
    return "UNKNOWN";
}

StateManager::StateManager(std::string redis_host, int redis_port, int window_size)
    : host_(std::move(redis_host)), port_(redis_port), window_size_(window_size) {
    std::lock_guard<std::mutex> lock(redis_mutex_);
    ensure_connected();
}

StateManager::~StateManager() {
    std::lock_guard<std::mutex> lock(redis_mutex_);
    if (ctx_ != nullptr) {
        redisFree(ctx_);
        ctx_ = nullptr;
    }
}

bool StateManager::ensure_connected() {
    if (ctx_ != nullptr && ctx_->err == 0) {
        return true;
    }
    if (ctx_ != nullptr) {
        redisFree(ctx_);
        ctx_ = nullptr;
    }

    timeval timeout{1, 500000};
    ctx_ = redisConnectWithTimeout(host_.c_str(), port_, timeout);
    if (ctx_ == nullptr || ctx_->err != 0) {
        std::cerr << "[Redis Error] Connection failed: "
                  << (ctx_ ? ctx_->errstr : "out of memory") << "\n";
        return false;
    }
    return true;
}

AlertState StateManager::parse_state(const std::string& str) const {
    if (str == "HEALTHY")  return AlertState::HEALTHY;
    if (str == "DEGRADED") return AlertState::DEGRADED;
    if (str == "SUSPECT")  return AlertState::SUSPECT;
    return AlertState::DOWN;
}

StateTransition StateManager::record_probe(const ProbeResult& result) {
    std::lock_guard<std::mutex> lock(redis_mutex_);

    StateTransition transition;
    bool passed = (result.status != ProbeStatus::DOWN);

    if (!ensure_connected()) {
        transition.current = passed
            ? (result.status == ProbeStatus::DEGRADED ? AlertState::DEGRADED : AlertState::HEALTHY)
            : AlertState::DOWN;
        return transition;
    }

    std::string window_key = "netpulse:window:" + result.target_name;
    std::string status_key = "netpulse:status:" + result.target_name;

    auto* prev_reply = static_cast<redisReply*>(
        redisCommand(ctx_, "HGET %s state", status_key.c_str()));
    if (prev_reply != nullptr) {
        if (prev_reply->type == REDIS_REPLY_STRING && prev_reply->str != nullptr) {
            transition.previous = parse_state(prev_reply->str);
        }
        freeReplyObject(prev_reply);
    }

    const char* outcome = passed ? "1" : "0";
    auto* push_reply = static_cast<redisReply*>(
        redisCommand(ctx_, "LPUSH %s %s", window_key.c_str(), outcome));
    if (push_reply != nullptr) freeReplyObject(push_reply);

    auto* trim_reply = static_cast<redisReply*>(
        redisCommand(ctx_, "LTRIM %s 0 %d", window_key.c_str(), window_size_ - 1));
    if (trim_reply != nullptr) freeReplyObject(trim_reply);

    int consecutive_failures = 0;
    auto* range_reply = static_cast<redisReply*>(
        redisCommand(ctx_, "LRANGE %s 0 %d", window_key.c_str(), window_size_ - 1));
    if (range_reply != nullptr) {
        if (range_reply->type == REDIS_REPLY_ARRAY) {
            for (size_t i = 0; i < range_reply->elements; ++i) {
                redisReply* elem = range_reply->element[i];
                if (elem != nullptr && elem->str != nullptr && std::string(elem->str) == "0") {
                    ++consecutive_failures;
                } else {
                    break;
                }
            }
        }
        freeReplyObject(range_reply);
    }

    transition.consecutive_failures = consecutive_failures;

    if (consecutive_failures >= window_size_) {
        transition.current = AlertState::DOWN;
    } else if (consecutive_failures > 0) {
        transition.current = AlertState::SUSPECT;
    } else if (result.status == ProbeStatus::DEGRADED) {
        transition.current = AlertState::DEGRADED;
    } else {
        transition.current = AlertState::HEALTHY;
    }

    transition.changed = (transition.previous != transition.current);

    std::string state_str = alert_state_to_string(transition.current);
    auto* hset_reply = static_cast<redisReply*>(
        redisCommand(ctx_,
                     "HSET %s state %s connect_ms %.2f kernel_rtt_ms %.2f retrans %u failures %d",
                     status_key.c_str(),
                     state_str.c_str(),
                     result.connect_latency_ms,
                     result.kernel_rtt_ms,
                     result.retransmits,
                     consecutive_failures));
    if (hset_reply != nullptr) freeReplyObject(hset_reply);

    return transition;
}
