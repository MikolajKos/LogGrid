#ifndef SESSION_METRICS_OBSERVER_HPP
#define SESSION_METRICS_OBSERVER_HPP

#include "engine/ISessionObserver.hpp"
#include "metrics/SessionMetrics.hpp"
#include "metrics/ISessionMetricsProvider.hpp"

#include <mutex>
#include <unordered_map>

class SessionMetricsObserver : public ISessionObserver, public ISessionMetricsProvider {
public:
    void OnSessionStarted(const uint64_t sessionId, const SessionClock::time_point at) override;
    void OnSessionFinished(const uint64_t sessionId, const SessionClock::time_point at) override;

    std::optional<SessionMetrics> GetMetrics(const uint64_t searchId) const override;

    ~SessionMetricsObserver() = default;

private:
    std::unordered_map<uint64_t, SessionMetrics> m_metrics;
    mutable std::mutex m_mutex;
};

#endif // SESSION_METRICS_OBSERVER_HPP