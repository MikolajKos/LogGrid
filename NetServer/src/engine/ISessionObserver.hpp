#ifndef I_SESSION_OBSERVER_HPP
#define I_SESSION_OBSERVER_HPP

#include <chrono>
#include <cstdint>

/**
 * @brief Clock for all session events; monotonic, so durations are not affected
 *        by system time changes. Its time points are not calendar dates.
 */
using SessionClock = std::chrono::steady_clock;

/**
 * @brief Receives session lifecycle events from the MasterServer (Observer pattern).
 *
 * Every method has an empty default body, so a new event does not break existing
 * observers. The Master calls the methods from different threads (the HTTP thread
 * for a start, the message loop for a finish) without holding its own locks, so
 * an implementation must be thread-safe.
 */
class ISessionObserver {
public:
    /**
     * @brief Called once a session has passed validation and its tasks are about to be queued.
     * @param sessionId ID of the new session.
     * @param at Moment the search request reached the Master.
     * @param inputBytes Total size of all chunks of the session, in bytes.
     */
    virtual void OnSessionStarted(uint64_t sessionId, SessionClock::time_point at, uint64_t inputBytes) {}

    /**
     * @brief Called once the last chunk of the session has been aggregated.
     * @param sessionId ID of the finished session.
     * @param at Moment the Master counted the last chunk.
     */
    virtual void OnSessionFinished(uint64_t sessionId, SessionClock::time_point at) {}

    virtual ~ISessionObserver() = default;
};

#endif // I_SESSION_OBSERVER_HPP
