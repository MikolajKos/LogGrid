#ifndef SESSION_METRICS_HPP
#define SESSION_METRICS_HPP

#include "engine/ISessionObserver.hpp"

#include <chrono>
#include <optional>

struct SessionMetrics {
    SessionClock::time_point startedAt{};
    std::optional<SessionClock::time_point> finishedAt{};

    std::optional<std::chrono::milliseconds> Duration() const {
        if (!finishedAt) return std::nullopt;
        return std::chrono::duration_cast<std::chrono::milliseconds>(*finishedAt - startedAt);
    }
};

#endif // SESSION_METRICS_HPP