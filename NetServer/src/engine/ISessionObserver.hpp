#ifndef I_SESSION_OBSERVER_HPP
#define I_SESSION_OBSERVER_HPP

#include <chrono>
#include <cstdint>

/**
 * @brief Clock for all session events; monotonic, so durations are not affected
 *        by system time changes. Its time points are not calendar dates.
 */
using SessionClock = std::chrono::steady_clock;

/** @brief Clock for timestamps compared with other processes, e.g. the kill time in kill_worker.py. */
using WallClock = std::chrono::system_clock;

/**
 * @brief Tasks of one session taken back from a lost Worker.
 *
 * A Worker can hold tasks of several sessions, so one failure gives one event per
 * affected session, all with the same failureId.
 */
struct TasksReclaimedEvent {
    uint64_t sessionId{};           /**< ID of the affected session. */
    uint64_t failureId{};           /**< ID of the Worker failure, unique within the Master, starting from 1. */
    uint64_t taskCount{};           /**< Number of tasks of this session returned to the queue. */
    WallClock::time_point at{};     /**< Moment the Master started handling the disconnect. */
};

/**
 * @brief One reclaimed task sent to a Worker again.
 *
 * A task that lost several Workers gives one event per failure it went through.
 */
struct TaskResumedEvent {
    uint64_t sessionId{};           /**< ID of the session the task belongs to. */
    uint64_t failureId{};           /**< Failure after which the task was reclaimed. */
    WallClock::time_point at{};     /**< Moment the task was sent. */
};

/**
 * @brief One reclaimed task completed by a Worker.
 *
 * A task that lost several Workers gives one event per failure it went through.
 */
struct TaskRecoveredEvent {
    uint64_t sessionId{};           /**< ID of the session the task belongs to. */
    uint64_t failureId{};           /**< Failure after which the task was reclaimed. */
    WallClock::time_point at{};     /**< Moment the result of the task was merged. */
};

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

    /**
     * @brief Called when the Master has taken back the tasks of a lost Worker.
     *
     * Called before these tasks can be sent again, so it always comes before OnTaskResumed()
     * and OnTaskRecovered() of the same failure. Not called for a Worker that had no tasks
     * in progress.
     *
     * @param event Affected session, the failure and the number of reclaimed tasks.
     */
    virtual void OnTasksReclaimed(const TasksReclaimedEvent& event) {}

    /**
     * @brief Called after each reclaimed task has been sent to a Worker again.
     *
     * Tasks can be sent from different threads, so the calls may come in a different order
     * than their event.at.
     *
     * @param event Session, failure and the moment the task was sent.
     */
    virtual void OnTaskResumed(const TaskResumedEvent& event) {}

    /**
     * @brief Called after the result of each reclaimed task has been merged.
     *
     * Called before the chunk is counted as done, so a finished session already has all its
     * recovered tasks reported.
     *
     * @param event Session, failure and the moment the result was merged.
     */
    virtual void OnTaskRecovered(const TaskRecoveredEvent& event) {}

    virtual ~ISessionObserver() = default;
};

#endif // I_SESSION_OBSERVER_HPP
