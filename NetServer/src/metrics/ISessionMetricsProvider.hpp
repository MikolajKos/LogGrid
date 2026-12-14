#ifndef I_SESSION_METRICS_PROVIDER_HPP
#define I_SESSION_METRICS_PROVIDER_HPP

#include "metrics/SessionMetrics.hpp"

#include <cstdint>
#include <optional>

/**
 * @brief Read-only access to session metrics, e.g. for the HTTP API.
 *
 * Kept apart from ISessionObserver, so a reader cannot record events and the
 * Master does not depend on the code that reads the metrics.
 */
class ISessionMetricsProvider {
public:
    /**
     * @brief Returns a copy of the metrics of one session.
     * @param searchId ID of the session.
     * @return The metrics, or std::nullopt if no start was recorded for this session.
     */
    virtual std::optional<SessionMetrics> GetMetrics(const uint64_t searchId) const = 0;

    virtual ~ISessionMetricsProvider() = default;
};

#endif // I_SESSION_METRICS_PROVIDER_HPP
