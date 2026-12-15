#ifndef SESSION_METRICS_HPP
#define SESSION_METRICS_HPP

#include "engine/ISessionObserver.hpp"
#include "metrics/FailureMetrics.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <vector>

/**
 * @brief Timing of one session, as recorded by SessionMetricsObserver.
 */
struct SessionMetrics {
    SessionClock::time_point startedAt{};                   /**< Moment the search request reached the Master. */
    std::optional<SessionClock::time_point> finishedAt{};   /**< Moment the last chunk was counted; empty while the session runs. */
    uint64_t inputBytes{};                                  /**< Total size of all chunks of the session. */
    std::vector<FailureMetrics> failures{};                 /**< Worker failures that took tasks of this session, in the order they were reported. */

    /**
     * @brief Time from the request to the last chunk, including waiting in the task queue.
     * @return Duration in milliseconds, or std::nullopt while the session runs.
     */
    std::optional<std::chrono::milliseconds> Duration() const {
        if (!finishedAt) return std::nullopt;
        return std::chrono::duration_cast<std::chrono::milliseconds>(*finishedAt - startedAt);
    }

    /**
     * @brief Input processed per second, from the request to the last chunk.
     *
     * Uses the full clock precision, not the truncated Duration(), so short sessions
     * are not overstated.
     *
     * @return Throughput in MiB/s (1 MiB = 1024 * 1024 bytes), or std::nullopt while
     *         the session runs or if it took no measurable time.
     */
    std::optional<double> Throughput() const {
        if (!finishedAt) return std::nullopt;

        const std::chrono::duration<double> seconds = *finishedAt - startedAt;
        if (seconds.count() <= 0.0) return std::nullopt;

        constexpr double kBytesPerMiB = 1024.0 * 1024.0;
        return static_cast<double>(inputBytes) / kBytesPerMiB / seconds.count();
    }
};

#endif // SESSION_METRICS_HPP
