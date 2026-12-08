#ifndef SESSION_METRICS_HPP
#define SESSION_METRICS_HPP

#include "engine/ISessionObserver.hpp"

#include <chrono>
#include <optional>

/**
 * @brief Timing of one session, as recorded by SessionMetricsObserver.
 */
struct SessionMetrics {
    SessionClock::time_point startedAt{};                   /**< Moment the search request reached the Master. */
    std::optional<SessionClock::time_point> finishedAt{};   /**< Moment the last chunk was counted; empty while the session runs. */

    /**
     * @brief Time from the request to the last chunk, including waiting in the task queue.
     * @return Duration in milliseconds, or std::nullopt while the session runs.
     */
    std::optional<std::chrono::milliseconds> Duration() const {
        if (!finishedAt) return std::nullopt;
        return std::chrono::duration_cast<std::chrono::milliseconds>(*finishedAt - startedAt);
    }
};

#endif // SESSION_METRICS_HPP
