#ifndef I_SESSION_OBSERVER_HPP
#define I_SESSION_OBSERVER_HPP

#include <chrono>

using SessionClock = std::chrono::steady_clock;

class ISessionObserver {
public:
    virtual void OnSessionStarted(uint64_t sessionId, SessionClock::time_point at) {}
    virtual void OnSessionFinished(uint64_t sessionId, SessionClock::time_point at) {}

    virtual ~ISessionObserver() = default;
};

#endif // I_SESSION_OBSERVER_HPP