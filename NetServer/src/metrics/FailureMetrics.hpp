#ifndef FAILURE_METRICS_HPP
#define FAILURE_METRICS_HPP

#include <chrono>
#include <cstdint>
#include <optional>

/**
 * @brief One Worker failure as seen by one session, recorded by SessionMetricsObserver.
 */
struct FailureMetrics {
    uint64_t failureId{};                                   /**< ID of the failure; sessions hit by the same failure share it. */
    std::chrono::system_clock::time_point detectedAt{};     /**< Moment the Master started handling the disconnect. */
    uint64_t reclaimedTasks{};                              /**< Number of tasks of this session returned to the queue. */
    uint64_t recoveredTasks{};                              /**< How many of reclaimedTasks have been completed since. */
    std::optional<std::chrono::system_clock::time_point> resumedAt{};   /**< Moment the first reclaimed task was sent again; empty until then. */
    std::optional<std::chrono::system_clock::time_point> recoveredAt{}; /**< Moment the last reclaimed task was completed; empty until then. */
};

#endif // FAILURE_METRICS_HPP
