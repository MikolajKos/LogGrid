#ifndef SESSION_METRICS_OBSERVER_HPP
#define SESSION_METRICS_OBSERVER_HPP

#include "engine/ISessionObserver.hpp"
#include "metrics/ISessionMetricsProvider.hpp"
#include "metrics/SessionMetrics.hpp"

#include <cstdint>
#include <mutex>
#include <unordered_map>

/**
 * @brief Records the start and finish time of every session and serves them to readers.
 *
 * The Master writes through ISessionObserver and the API reads through
 * ISessionMetricsProvider; both use the same object, wired in main.cpp. All methods
 * are thread-safe. Entries are never removed, so the map grows with every session.
 */
class SessionMetricsObserver : public ISessionObserver, public ISessionMetricsProvider {
public:
    /**
     * @brief Records the start of a session.
     * @param sessionId ID of the new session.
     * @param at Moment the search request reached the Master.
     * @param inputBytes Total size of all chunks of the session, in bytes.
     * @throws std::invalid_argument if a start was already recorded for this session.
     */
    void OnSessionStarted(const uint64_t sessionId, const SessionClock::time_point at, const uint64_t inputBytes) override;

    /**
     * @brief Records the finish of a session.
     * @param sessionId ID of the finished session.
     * @param at Moment the Master counted the last chunk.
     * @throws std::invalid_argument if no start was recorded for this session.
     */
    void OnSessionFinished(const uint64_t sessionId, const SessionClock::time_point at) override;

    /**
     * @brief Adds a Worker failure to the metrics of the affected session.
     * @param event Affected session, the failure and the number of reclaimed tasks.
     * @throws std::invalid_argument if no start was recorded for this session.
     */
    void OnTasksReclaimed(const TasksReclaimedEvent& event) override;

    /**
     * @brief Records when the first reclaimed task of a failure was sent again.
     * @param event Session, failure and the moment the task was sent.
     * @throws std::invalid_argument if the session or the failure was not recorded.
     */
    void OnTaskResumed(const TaskResumedEvent& event) override;

    /**
     * @brief Counts a recovered task and records when the last one of a failure was completed.
     * @param event Session, failure and the moment the result was merged.
     * @throws std::invalid_argument if the session or the failure was not recorded.
     */
    void OnTaskRecovered(const TaskRecoveredEvent& event) override;

    /**
     * @brief Returns a copy of the metrics of one session.
     * @param searchId ID of the session.
     * @return The metrics, or std::nullopt if no start was recorded for this session.
     */
    std::optional<SessionMetrics> GetMetrics(const uint64_t searchId) const override;

private:
    /**
     * @brief Finds the record of one failure in one session. The caller must hold m_mutex.
     * @param sessionId ID of the session.
     * @param failureId ID of the failure.
     * @return Reference to the record inside m_metrics.
     * @throws std::invalid_argument if the session or the failure was not recorded.
     */
    FailureMetrics& FindFailure(uint64_t sessionId, uint64_t failureId);

private:
    std::unordered_map<uint64_t, SessionMetrics> m_metrics;
    mutable std::mutex m_mutex;
};

#endif // SESSION_METRICS_OBSERVER_HPP
