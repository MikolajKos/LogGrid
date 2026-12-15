#include "metrics/SessionMetricsObserver.hpp"

#include <algorithm>
#include <stdexcept>
#include <string>

void SessionMetricsObserver::OnSessionStarted(const uint64_t sessionId, const SessionClock::time_point at, const uint64_t inputBytes) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // Inserts a new record only if the session is not in the map yet;
    // inserted is false when the session already exists
    const auto [it, inserted] = m_metrics.try_emplace(sessionId, SessionMetrics{at, std::nullopt, inputBytes});
    if (!inserted)
        throw std::invalid_argument("Session already exists: " + std::to_string(sessionId));
}

void SessionMetricsObserver::OnSessionFinished(const uint64_t sessionId, const SessionClock::time_point at) {
    std::lock_guard<std::mutex> lock(m_mutex);

    auto it = m_metrics.find(sessionId);
    if (it == m_metrics.end())
        throw std::invalid_argument("Session ID was not found in observers metrics. Session ID: " + std::to_string(sessionId));

    it->second.finishedAt = at;
}

void SessionMetricsObserver::OnTasksReclaimed(const TasksReclaimedEvent& event) {
    std::lock_guard<std::mutex> lock(m_mutex);

    auto it = m_metrics.find(event.sessionId);
    if (it == m_metrics.end())
        throw std::invalid_argument("Session ID was not found in observers metrics. Session ID: " + std::to_string(event.sessionId));

    it->second.failures.push_back({
            .failureId = event.failureId,
            .detectedAt = event.at,
            .reclaimedTasks = event.taskCount
    });
}

void SessionMetricsObserver::OnTaskResumed(const TaskResumedEvent& event) {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto& failure = FindFailure(event.sessionId, event.failureId);

    // Keep the earliest moment; events from different threads can come out of order
    if (!failure.resumedAt || event.at < *failure.resumedAt)
        failure.resumedAt = event.at;
}

void SessionMetricsObserver::OnTaskRecovered(const TaskRecoveredEvent& event) {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto& failure = FindFailure(event.sessionId, event.failureId);

    ++failure.recoveredTasks;
    if (failure.recoveredTasks == failure.reclaimedTasks)
        failure.recoveredAt = event.at;
}

FailureMetrics& SessionMetricsObserver::FindFailure(const uint64_t sessionId, const uint64_t failureId) {
    const auto session = m_metrics.find(sessionId);
    if (session == m_metrics.end())
        throw std::invalid_argument("Session ID was not found in observers metrics. Session ID: " + std::to_string(sessionId));

    auto& failures = session->second.failures;
    const auto failure = std::find_if(failures.begin(), failures.end(),
        [failureId](const FailureMetrics& f) { return f.failureId == failureId; });
    if (failure == failures.end())
        throw std::invalid_argument("Failure ID was not found in session " + std::to_string(sessionId)
            + ". Failure ID: " + std::to_string(failureId));

    return *failure;
}

std::optional<SessionMetrics> SessionMetricsObserver::GetMetrics(const uint64_t searchId) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    const auto it = m_metrics.find(searchId);

    if (it == m_metrics.end()) return std::nullopt;

    return it->second;
}