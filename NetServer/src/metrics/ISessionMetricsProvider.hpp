#ifndef I_SESSION_METRICS_PROVIDER_HPP
#define I_SESSION_METRICS_PROVIDER_HPP

#include "metrics/SessionMetrics.hpp"

#include <optional>

class ISessionMetricsProvider {
public:
    virtual std::optional<SessionMetrics> GetMetrics(const uint64_t searchId) const = 0;

    virtual ~ISessionMetricsProvider() = default;
};

#endif // I_SESSION_METRICS_PROVIDER_HPP